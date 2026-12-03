//! Reconciling with Alertmanager's API.
//!
//! Alertmanager never replays a notification it failed to deliver, so after
//! an outage the service's threads can be wrong in two ways: a group fires
//! with no thread, or a thread stays open for a group that resolved. This
//! reads the groups Alertmanager says are firing and repairs both. It only
//! reads: nothing is ever written to Alertmanager.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use serde::Deserialize;

use crate::config::{AlertmanagerConfig, Secret};
use crate::episodes::{self, Alert, Finding, Labels, Notification, Origin, Outcome, Status};
use crate::store::Stored;
use crate::webhook::{self, App, ProcessError};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, thiserror::Error)]
pub enum ReconcileError {
    #[error("request to Alertmanager failed: {0}")]
    Transport(String),
    #[error("Alertmanager answered {0}")]
    Status(u16),
    #[error("Alertmanager's answer was not the expected JSON: {0}")]
    Body(String),
    #[error(transparent)]
    Process(#[from] ProcessError),
}

#[derive(Deserialize)]
struct ApiGroup {
    #[serde(default)]
    labels: Labels,
    receiver: ApiReceiver,
    #[serde(default)]
    alerts: Vec<ApiAlert>,
}

#[derive(Deserialize)]
struct ApiReceiver {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiAlert {
    fingerprint: String,
    #[serde(default)]
    labels: Labels,
    #[serde(default)]
    annotations: Labels,
    #[serde(default)]
    starts_at: String,
    #[serde(default)]
    ends_at: String,
    #[serde(default, rename = "generatorURL")]
    generator_url: String,
    status: ApiStatus,
}

#[derive(Deserialize)]
struct ApiStatus {
    state: String,
}

#[derive(Debug, Clone)]
pub struct Alertmanager {
    http: Client,
    base: String,
    token: Option<Secret>,
}

impl Alertmanager {
    pub fn new(url: &str, token: Option<Secret>) -> Result<Self, ReconcileError> {
        let http = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("matrix-alert-threads/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| ReconcileError::Transport(e.without_url().to_string()))?;
        Ok(Self {
            http,
            base: url.trim_end_matches('/').to_string(),
            token,
        })
    }

    /// The groups of one receiver that have an alert Alertmanager would
    /// notify about, each as the notification that should have arrived.
    /// Silenced and inhibited alerts are left out: no notification is sent
    /// for them, so no thread is owed.
    pub async fn firing_groups(&self, receiver: &str) -> Result<Vec<Notification>, ReconcileError> {
        // `receiver` is a regular expression in this API.
        let pattern = format!("^(?:{})$", regex_escape(receiver));
        let url = format!(
            "{}/api/v2/alerts/groups?receiver={}&active=true&silenced=false&inhibited=false",
            self.base,
            percent_encode(&pattern)
        );
        let mut req = self.http.get(url);
        if let Some(token) = &self.token {
            req = req.bearer_auth(token.expose());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| ReconcileError::Transport(e.without_url().to_string()))?;
        if !resp.status().is_success() {
            return Err(ReconcileError::Status(resp.status().as_u16()));
        }
        let groups: Vec<ApiGroup> = resp
            .json()
            .await
            .map_err(|e| ReconcileError::Body(e.without_url().to_string()))?;
        Ok(groups
            .into_iter()
            // The filter is a pattern on the server; make sure of the name.
            .filter(|g| g.receiver.name == receiver)
            .filter_map(|g| self.as_notification(g))
            .collect())
    }

    fn as_notification(&self, group: ApiGroup) -> Option<Notification> {
        let alerts: Vec<Alert> = group
            .alerts
            .into_iter()
            .filter(|a| a.status.state == "active")
            .map(|a| Alert {
                status: Status::Firing,
                fingerprint: a.fingerprint,
                labels: a.labels,
                annotations: a.annotations,
                starts_at: a.starts_at,
                ends_at: a.ends_at,
                generator_url: a.generator_url,
            })
            .collect();
        if alerts.is_empty() {
            return None;
        }
        Some(Notification {
            // The API does not give one. The first webhook notification for
            // the group supplies it (see `episodes::step`).
            group_key: String::new(),
            status: Status::Firing,
            receiver: group.receiver.name,
            group_labels: group.labels,
            common_labels: common(alerts.iter().map(|a| &a.labels)),
            common_annotations: common(alerts.iter().map(|a| &a.annotations)),
            external_url: self.base.clone(),
            truncated_alerts: 0,
            notification_reason: None,
            alerts,
            origin: Origin::Reconcile,
        })
    }

    /// Stands in for the resolve notification that never came. It has no
    /// alerts: Alertmanager's API no longer lists resolved ones.
    fn resolve_for(&self, stored: &Stored) -> Notification {
        let e = &stored.episode;
        Notification {
            group_key: e.group_key.clone(),
            status: Status::Resolved,
            receiver: e.receiver.clone(),
            group_labels: e.group_labels.clone(),
            common_labels: e.group_labels.clone(),
            common_annotations: Labels::new(),
            external_url: self.base.clone(),
            truncated_alerts: 0,
            notification_reason: None,
            alerts: Vec::new(),
            origin: Origin::Reconcile,
        }
    }
}

/// The entries every map has with the same value, as Alertmanager computes
/// `commonLabels` and `commonAnnotations`.
fn common<'a>(mut maps: impl Iterator<Item = &'a Labels>) -> Labels {
    let Some(first) = maps.next() else {
        return Labels::new();
    };
    let mut out = first.clone();
    for m in maps {
        out.retain(|k, v| m.get(k) == Some(v));
    }
    out
}

fn regex_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if r"\.+*?()|[]{}^$".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// One pass. `pending` carries the findings still inside their grace period
/// from one pass to the next. Returns how many findings were acted on.
///
/// If any receiver's groups cannot be read the whole pass is abandoned:
/// acting on half an answer would close threads whose groups still fire.
pub async fn pass(
    app: &App,
    am: &Alertmanager,
    receivers: &[String],
    pending: &mut BTreeMap<Finding, i64>,
    grace_secs: i64,
    now: i64,
) -> Result<usize, ReconcileError> {
    let mut groups = Vec::new();
    for receiver in receivers {
        groups.extend(am.firing_groups(receiver).await?);
    }
    let firing: Vec<(String, Labels)> = groups
        .iter()
        .map(|n| (n.receiver.clone(), n.group_labels.clone()))
        .collect();

    let open = app
        .store
        .open_episodes()
        .await
        .map_err(ProcessError::from)?;
    let episodes: Vec<_> = open.iter().map(|s| s.episode.clone()).collect();
    let findings = episodes::reconcile(&episodes, receivers, &firing);
    let (act, wait) = episodes::confirmed(findings, pending, now, grace_secs);
    *pending = wait;

    let mut acted = 0;
    for finding in act {
        match finding {
            Finding::MissingThread {
                receiver,
                group_labels,
            } => {
                let Some(n) = groups
                    .iter()
                    .find(|n| n.receiver == receiver && n.group_labels == group_labels)
                else {
                    continue;
                };
                if open_missing(app, n, now).await? {
                    app.metrics
                        .reconcile_findings
                        .with_label_values(&["missing_thread"])
                        .inc();
                    acted += 1;
                }
            }
            Finding::UnseenResolve { episode_id } => {
                if close_unseen(app, am, &episode_id, now).await? {
                    app.metrics
                        .reconcile_findings
                        .with_label_values(&["unseen_resolve"])
                        .inc();
                    acted += 1;
                }
            }
        }
    }
    Ok(acted)
}

/// Opens a thread for a firing group that has none. Checks again under the
/// lock: the webhook may have opened it since the pass read the store.
async fn open_missing(app: &App, n: &Notification, now: i64) -> Result<bool, ProcessError> {
    let _one_at_a_time = app.serial.lock().await;
    let open = app.store.open_episodes().await?;
    if open
        .iter()
        .any(|s| s.episode.receiver == n.receiver && s.episode.group_labels == n.group_labels)
    {
        return Ok(false);
    }
    let Outcome::Update { episode, actions } = episodes::step(None, n, now) else {
        return Ok(false);
    };
    tracing::warn!(receiver = %n.receiver, group_labels = ?n.group_labels, "reconcile: firing group had no thread");
    webhook::execute(app, episode, &actions, n, None, now).await?;
    Ok(true)
}

/// Closes an episode whose group is gone, unless a resolve notification
/// closed it since the pass read the store.
async fn close_unseen(
    app: &App,
    am: &Alertmanager,
    episode_id: &str,
    now: i64,
) -> Result<bool, ProcessError> {
    let _one_at_a_time = app.serial.lock().await;
    let open = app.store.open_episodes().await?;
    let Some(stored) = open.into_iter().find(|s| s.episode.id == episode_id) else {
        return Ok(false);
    };
    let n = am.resolve_for(&stored);
    let (episode, actions) = episodes::close_unseen(&stored.episode, now);
    tracing::warn!(episode = %episode.id, group_key = %episode.group_key, "reconcile: open thread's group is gone");
    webhook::execute(app, episode, &actions, &n, Some(stored), now).await?;
    Ok(true)
}

/// How often, and how far apart, the first pass is retried before a failure
/// is reported like any other.
const STARTUP_RETRIES: u32 = 5;
const STARTUP_RETRY_DELAY: Duration = Duration::from_secs(2);

/// Runs passes for as long as the process lives: one at start, then every
/// `interval_secs`, and sooner while a finding waits out its grace period.
pub async fn run(app: Arc<App>, am: Alertmanager, config: AlertmanagerConfig) {
    let mut pending = BTreeMap::new();
    let grace = config.grace_secs as i64;
    // Right after a start the network may not carry the process's traffic
    // yet (a Kubernetes network policy is applied to a new pod a moment
    // after it starts), so the first read is retried quietly. Without this
    // every start logs a failure and the first repair waits a whole interval.
    let mut early_retries = STARTUP_RETRIES;
    loop {
        let now = webhook::unix_now();
        match pass(&app, &am, &config.receivers, &mut pending, grace, now).await {
            Ok(0) => early_retries = 0,
            Ok(acted) => {
                early_retries = 0;
                tracing::info!(acted, "reconcile pass repaired threads");
            }
            Err(e) if early_retries > 0 => {
                early_retries -= 1;
                tracing::debug!(error = %e, "first reconcile pass failed; retrying");
                tokio::time::sleep(STARTUP_RETRY_DELAY).await;
                continue;
            }
            Err(e) => {
                app.metrics.reconcile_errors.inc();
                tracing::warn!(error = %e, "reconcile pass failed");
            }
        }
        let wait = if pending.is_empty() {
            config.interval_secs
        } else {
            config.grace_secs.clamp(1, config.interval_secs.max(1))
        };
        tokio::time::sleep(Duration::from_secs(wait)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn common_keeps_only_entries_all_share() {
        let a = labels(&[("alertname", "X"), ("pod", "a"), ("team", "db")]);
        let b = labels(&[("alertname", "X"), ("pod", "b"), ("team", "db")]);
        let c = labels(&[("alertname", "X"), ("pod", "c")]);
        assert_eq!(
            common([&a, &b].into_iter()),
            labels(&[("alertname", "X"), ("team", "db")])
        );
        assert_eq!(
            common([&a, &b, &c].into_iter()),
            labels(&[("alertname", "X")])
        );
        assert_eq!(common(std::iter::empty()), Labels::new());
    }

    #[test]
    fn receiver_names_are_matched_literally() {
        assert_eq!(regex_escape("ns-config-pager"), "ns-config-pager");
        assert_eq!(regex_escape("a.b|c"), r"a\.b\|c");
        assert_eq!(percent_encode("^(?:a)$"), "%5E%28%3F%3Aa%29%24");
    }
}
