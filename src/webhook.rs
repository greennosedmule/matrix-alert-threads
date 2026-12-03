//! The HTTP side: receives Alertmanager's webhook, runs the state machine and
//! carries out what it decided.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::config::Secret;
use crate::episodes::{self, Action, Notification, Outcome};
use crate::matrix::{Matrix, MatrixError};
use crate::render::{self, MessageTypes};
use crate::store::{Store, StoreError, Stored};

pub const WEBHOOK_PATH: &str = "/webhook/alertmanager";

pub struct App {
    pub store: Store,
    pub matrix: Matrix,
    pub room: String,
    pub webhook_token: Secret,
    pub messages: MessageTypes,
    /// Notifications are handled one at a time. Two copies of one
    /// notification arriving together (two Alertmanager replicas) would
    /// otherwise both find no episode and both open a thread.
    serial: Mutex<()>,
}

impl App {
    pub fn new(
        store: Store,
        matrix: Matrix,
        room: String,
        webhook_token: Secret,
        messages: MessageTypes,
    ) -> Self {
        Self {
            store,
            matrix,
            room,
            webhook_token,
            messages,
            serial: Mutex::new(()),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProcessError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Matrix(#[from] MatrixError),
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route(WEBHOOK_PATH, post(receive))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(app)
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Compares digests instead of the tokens, so the time taken says nothing
/// about how much of a guessed token was right.
fn token_matches(expected: &Secret, given: &str) -> bool {
    let a = Sha256::digest(expected.expose().as_bytes());
    let b = Sha256::digest(given.as_bytes());
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

fn answer(status: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({"status": message})))
}

/// Alertmanager retries a 5xx and gives up on a 4xx (docs/reference.md). So
/// a failure that a retry can fix answers 5xx, and the webhook is answered
/// 200 only once the messages are sent and the episode is saved.
async fn receive(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    if !bearer(&headers).is_some_and(|t| token_matches(&app.webhook_token, t)) {
        return answer(StatusCode::UNAUTHORIZED, "missing or wrong bearer token");
    }
    // Off unless asked for: the body is alert content, which can be large
    // and is nobody's business in a normal log. It never holds a token.
    tracing::trace!(body = %String::from_utf8_lossy(&body), "webhook body");
    let notification: Notification = match serde_json::from_slice(&body) {
        Ok(n) => n,
        Err(e) => {
            tracing::warn!(error = %e, "webhook body is not an Alertmanager notification");
            return answer(StatusCode::BAD_REQUEST, "not an Alertmanager notification");
        }
    };
    match process(&app, &notification, unix_now()).await {
        Ok(()) => answer(StatusCode::OK, "ok"),
        Err(e @ ProcessError::Matrix(_)) => {
            tracing::error!(error = %e, group_key = %notification.group_key, "send to Matrix failed");
            answer(StatusCode::BAD_GATEWAY, "send to Matrix failed")
        }
        Err(e @ ProcessError::Store(_)) => {
            tracing::error!(error = %e, group_key = %notification.group_key, "state store failed");
            answer(StatusCode::INTERNAL_SERVER_ERROR, "state store failed")
        }
    }
}

/// Runs one notification through the state machine and sends what it asks
/// for. The episode is saved only after every send succeeded: if anything
/// fails, the retry starts from the old state, decides the same actions, and
/// `send_once` skips the ones that already went out.
pub async fn process(app: &App, n: &Notification, now: i64) -> Result<(), ProcessError> {
    let _one_at_a_time = app.serial.lock().await;

    let latest = app.store.latest(&n.group_key).await?;
    let (episode, actions) = match episodes::step(latest.as_ref().map(|s| &s.episode), n, now) {
        Outcome::Ignored(why) => {
            tracing::info!(group_key = %n.group_key, ?why, "notification ignored");
            return Ok(());
        }
        Outcome::Update { episode, actions } => (episode, actions),
    };

    if let Some(reason) = &n.notification_reason
        && episodes::reason_agrees(reason, &actions) == Some(false)
    {
        tracing::warn!(
            episode = %episode.id,
            group_key = %n.group_key,
            reason,
            ?actions,
            "Alertmanager's notification_reason disagrees with the fingerprint comparison"
        );
    }

    // An episode keeps the room its thread was opened in.
    let current = latest.filter(|s| s.episode.id == episode.id);
    let room = current
        .as_ref()
        .map_or_else(|| app.room.clone(), |s| s.room.clone());
    let mut root = current.map(|s| s.root_event_id);

    for action in &actions {
        match action {
            Action::PostRoot => {
                let content = render::root(&episode, n, app.messages.root);
                // Keyed on the episode alone: there is one root per episode
                // whatever a later copy of the notification contains.
                let txn = txn_id(&episode.id, "root", None);
                root = Some(send_once(app, &room, &episode.id, &txn, &content, now).await?);
            }
            Action::Reply(reply) => {
                let Some(root) = &root else { continue };
                let msgtype = app.messages.for_reply(reply);
                let content = render::reply(&episode, n, reply, root, msgtype);
                let txn = txn_id(&episode.id, "reply", Some(&content));
                send_once(app, &room, &episode.id, &txn, &content, now).await?;
            }
            Action::EditRoot => {
                let Some(root) = &root else { continue };
                let content = render::edit(&episode, n, root, app.messages.root, now);
                let txn = txn_id(&episode.id, "edit", Some(&content));
                send_once(app, &room, &episode.id, &txn, &content, now).await?;
            }
        }
    }

    let Some(root_event_id) = root else {
        // The state machine opens every episode with a root, so this cannot
        // happen; saving without one would lose the thread.
        tracing::error!(episode = %episode.id, "episode has no root event, not saved");
        return Ok(());
    };
    tracing::info!(
        episode = %episode.id,
        group_key = %n.group_key,
        open = episode.is_open(),
        firing = episode.firing.len(),
        ?actions,
        "notification handled"
    );
    app.store
        .save(&Stored {
            episode,
            room,
            root_event_id,
        })
        .await?;
    Ok(())
}

/// The transaction ID is the idempotency key: a hash of the episode, the kind
/// of message and its content. The same message is therefore never sent
/// twice, by the store's record first and by the homeserver's own
/// transaction check if the record was lost.
fn txn_id(episode_id: &str, kind: &str, content: Option<&Value>) -> String {
    let mut h = Sha256::new();
    h.update(episode_id.as_bytes());
    h.update([0]);
    h.update(kind.as_bytes());
    h.update([0]);
    if let Some(content) = content {
        // serde_json keeps object keys sorted, so equal content gives equal
        // bytes.
        h.update(content.to_string().as_bytes());
    }
    format!("mat-{}", hex(&h.finalize()[..16]))
}

async fn send_once(
    app: &App,
    room: &str,
    episode_id: &str,
    txn: &str,
    content: &Value,
    now: i64,
) -> Result<String, ProcessError> {
    if let Some(event_id) = app.store.sent(txn).await? {
        return Ok(event_id);
    }
    let event_id = app.matrix.send(room, txn, content).await?;
    app.store
        .record_send(txn, episode_id, &event_id, now)
        .await?;
    Ok(event_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_check() {
        let secret = Secret::new("s3cret");
        assert!(token_matches(&secret, "s3cret"));
        assert!(!token_matches(&secret, "s3cre"));
        assert!(!token_matches(&secret, ""));
    }

    #[test]
    fn bearer_header_parsing() {
        let mut h = HeaderMap::new();
        assert_eq!(bearer(&h), None);
        h.insert(header::AUTHORIZATION, "Basic abc".parse().unwrap());
        assert_eq!(bearer(&h), None);
        h.insert(header::AUTHORIZATION, "bearer abc".parse().unwrap());
        assert_eq!(bearer(&h), Some("abc"));
    }

    #[test]
    fn txn_ids_follow_content() {
        let a = json!({"body": "a"});
        let b = json!({"body": "b"});
        assert_eq!(
            txn_id("e", "reply", Some(&a)),
            txn_id("e", "reply", Some(&a))
        );
        assert_ne!(
            txn_id("e", "reply", Some(&a)),
            txn_id("e", "reply", Some(&b))
        );
        assert_ne!(
            txn_id("e", "reply", Some(&a)),
            txn_id("e", "edit", Some(&a))
        );
        assert_ne!(txn_id("e", "root", None), txn_id("f", "root", None));
    }
}
