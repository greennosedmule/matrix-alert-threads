//! The Matrix client-server calls this service makes. It only sends: there is
//! no `/sync`, no device state and no SDK (see docs/reference.md).

use std::time::Duration;

use reqwest::{Client, Method, StatusCode};
use serde_json::Value;

use crate::config::Secret;

/// A rate-limited send is retried this many times before the failure is
/// handed back, so that the webhook answers while Alertmanager still waits.
const MAX_RATE_LIMIT_RETRIES: u32 = 3;
const MAX_RATE_LIMIT_WAIT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, thiserror::Error)]
pub enum MatrixError {
    #[error("request to the homeserver failed: {0}")]
    Transport(String),
    #[error("homeserver answered {status} {errcode}: {message}")]
    Api {
        status: u16,
        errcode: String,
        message: String,
    },
    #[error("homeserver answered {0} without the expected body")]
    BadResponse(u16),
    #[error("room {0} is encrypted; this service only sends to unencrypted rooms")]
    Encrypted(String),
}

#[derive(Debug, Clone)]
pub struct Matrix {
    http: Client,
    base: String,
    token: Secret,
    user_id: Option<String>,
}

impl Matrix {
    /// `user_id` is set only for an appservice token, which must say on
    /// every call which of its users it acts as.
    pub fn new(
        homeserver: &str,
        token: Secret,
        user_id: Option<String>,
    ) -> Result<Self, MatrixError> {
        let http = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("matrix-alert-threads/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(transport)?;
        Ok(Self {
            http,
            base: homeserver.trim_end_matches('/').to_string(),
            token,
            user_id,
        })
    }

    fn url(&self, path: &str) -> String {
        let mut url = format!("{}/_matrix/client/v3/{path}", self.base);
        if let Some(user) = &self.user_id {
            url.push_str("?user_id=");
            url.push_str(&encode(user));
        }
        url
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(StatusCode, Value), MatrixError> {
        let mut req = self
            .http
            .request(method, self.url(path))
            .bearer_auth(self.token.expose());
        if let Some(body) = body {
            req = req.json(body);
        }
        let resp = req.send().await.map_err(transport)?;
        let status = resp.status();
        // Error bodies are JSON by specification, but a proxy in front of the
        // homeserver may answer with something else.
        let body = resp.json().await.unwrap_or(Value::Null);
        Ok((status, body))
    }

    /// The user ID the token belongs to. Also proves the token works.
    pub async fn whoami(&self) -> Result<String, MatrixError> {
        let (status, body) = self.request(Method::GET, "account/whoami", None).await?;
        if !status.is_success() {
            return Err(api_error(status, &body));
        }
        body["user_id"]
            .as_str()
            .map(str::to_string)
            .ok_or(MatrixError::BadResponse(status.as_u16()))
    }

    /// Joins a room the bot has been invited to. Joining a room it is
    /// already in succeeds, so this runs on every start.
    pub async fn join(&self, room: &str) -> Result<(), MatrixError> {
        let path = format!("join/{}", encode(room));
        let (status, body) = self
            .request(
                Method::POST,
                &path,
                Some(&Value::Object(Default::default())),
            )
            .await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(api_error(status, &body))
        }
    }

    pub async fn is_encrypted(&self, room: &str) -> Result<bool, MatrixError> {
        let path = format!("rooms/{}/state/m.room.encryption/", encode(room));
        let (status, body) = self.request(Method::GET, &path, None).await?;
        match status {
            s if s.is_success() => Ok(true),
            StatusCode::NOT_FOUND if body["errcode"] == "M_NOT_FOUND" => Ok(false),
            // Anything else leaves the answer unknown, and unknown must not
            // be taken for "unencrypted".
            _ => Err(api_error(status, &body)),
        }
    }

    /// Checks done once at start: the token works, the bot is in the room,
    /// and the room is not encrypted. Returns the bot's user ID.
    pub async fn prepare(&self, room: &str) -> Result<String, MatrixError> {
        let user = self.whoami().await?;
        self.join(room).await?;
        if self.is_encrypted(room).await? {
            return Err(MatrixError::Encrypted(room.to_string()));
        }
        Ok(user)
    }

    /// Says whether `user` is online. A homeserver forgets "online" within
    /// a minute or two unless it is said again, because it expects a client
    /// that syncs; this service does not, so the caller repeats it.
    pub async fn set_presence(&self, user: &str, online: bool) -> Result<(), MatrixError> {
        let path = format!("presence/{}/status", encode(user));
        let presence = if online { "online" } else { "offline" };
        let body = serde_json::json!({ "presence": presence });
        let (status, body) = self.request(Method::PUT, &path, Some(&body)).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(api_error(status, &body))
        }
    }

    /// Sends an `m.room.message` and returns its event ID. The homeserver
    /// treats a repeated `txn_id` as the same send.
    pub async fn send(
        &self,
        room: &str,
        txn_id: &str,
        content: &Value,
    ) -> Result<String, MatrixError> {
        let path = format!(
            "rooms/{}/send/m.room.message/{}",
            encode(room),
            encode(txn_id)
        );
        let mut attempt = 0;
        loop {
            let (status, body) = self.request(Method::PUT, &path, Some(content)).await?;
            if status.is_success() {
                return body["event_id"]
                    .as_str()
                    .map(str::to_string)
                    .ok_or(MatrixError::BadResponse(status.as_u16()));
            }
            if status == StatusCode::TOO_MANY_REQUESTS && attempt < MAX_RATE_LIMIT_RETRIES {
                attempt += 1;
                let wait = body["retry_after_ms"]
                    .as_u64()
                    .map(Duration::from_millis)
                    .unwrap_or(Duration::from_secs(1))
                    .min(MAX_RATE_LIMIT_WAIT);
                tracing::warn!(?wait, attempt, "rate limited by the homeserver, waiting");
                tokio::time::sleep(wait).await;
                continue;
            }
            return Err(api_error(status, &body));
        }
    }
}

/// reqwest's error text can include the request URL. It holds no token (that
/// travels in a header), but drop it anyway and keep the cause.
fn transport(e: reqwest::Error) -> MatrixError {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(s) = source {
        text.push_str(": ");
        text.push_str(&s.to_string());
        source = s.source();
    }
    MatrixError::Transport(text)
}

fn api_error(status: StatusCode, body: &Value) -> MatrixError {
    MatrixError::Api {
        status: status.as_u16(),
        errcode: body["errcode"].as_str().unwrap_or("(no errcode)").into(),
        message: body["error"].as_str().unwrap_or("").into(),
    }
}

/// Percent-encodes everything but unreserved characters, for one path
/// segment or query value. Room and event IDs contain `!`, `$`, `:` and
/// sometimes `/`.
fn encode(s: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_percent_encoded() {
        assert_eq!(encode("!room:example.com"), "%21room%3Aexample.com");
        assert_eq!(encode("$ev/ent"), "%24ev%2Fent");
    }

    #[test]
    fn debug_output_has_no_token() {
        let m = Matrix::new(
            "https://matrix.example.com/",
            Secret::new("syt_very_secret"),
            Some("@bot:example.com".into()),
        )
        .unwrap();
        let debug = format!("{m:?}");
        assert!(!debug.contains("syt_very_secret"), "{debug}");
        assert_eq!(
            m.url("account/whoami"),
            "https://matrix.example.com/_matrix/client/v3/account/whoami?user_id=%40bot%3Aexample.com"
        );
    }
}
