//! The config file and the secrets.
//!
//! Secrets never come from the config file or the command line, where they
//! end up in version control and process listings: each is read from an
//! environment variable, or from the file named by that variable with `_FILE`
//! appended.

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::episodes::Route;
use crate::render::MessageTypes;

pub const WEBHOOK_TOKEN_VAR: &str = "MATRIX_ALERT_THREADS_WEBHOOK_TOKEN";
pub const MATRIX_TOKEN_VAR: &str = "MATRIX_ALERT_THREADS_MATRIX_TOKEN";
/// Optional: only when Alertmanager's API requires a bearer token.
pub const ALERTMANAGER_TOKEN_VAR: &str = "MATRIX_ALERT_THREADS_ALERTMANAGER_TOKEN";
/// Required with an `[irm]` section: a Grafana service account token.
pub const IRM_TOKEN_VAR: &str = "MATRIX_ALERT_THREADS_IRM_TOKEN";

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{path}: {message}")]
    Parse { path: PathBuf, message: String },
    #[error("{0}")]
    Invalid(String),
}

/// A token. `Debug` prints a placeholder, so a token cannot reach a log or an
/// error message through a derived `Debug`.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

/// Unknown keys are an error, so a typo is caught at start and a token
/// pasted into the file is refused instead of silently ignored.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    pub database: PathBuf,
    pub matrix: MatrixConfig,
    #[serde(default)]
    pub messages: MessageTypes,
    /// Rooms for alert groups with particular labels; first match wins.
    #[serde(default)]
    pub routes: Vec<Route>,
    /// Enables reconcile. Without it the service is webhook-only.
    pub alertmanager: Option<AlertmanagerConfig>,
    /// Enables the Grafana Cloud IRM relay.
    pub irm: Option<IrmConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IrmConfig {
    /// The OnCall API URL shown in IRM's settings. Not the stack URL.
    pub oncall_url: String,
    /// The Grafana stack URL, `https://<stack>.grafana.net`.
    pub grafana_url: String,
    /// IDs of the IRM integrations that receive the same notifications as
    /// this service.
    pub integrations: Vec<String>,
    #[serde(default = "default_irm_interval")]
    pub interval_secs: u64,
    /// Relay incident declarations and resolutions too.
    #[serde(default = "default_true")]
    pub incidents: bool,
    #[serde(default)]
    pub include_drills: bool,
}

fn default_irm_interval() -> u64 {
    30
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertmanagerConfig {
    /// Base URL of Alertmanager's API.
    pub url: String,
    /// The receivers this service is a webhook of, named as Alertmanager's
    /// API reports them.
    pub receivers: Vec<String>,
    #[serde(default = "default_interval")]
    pub interval_secs: u64,
    /// How long a difference must stand before reconcile acts on it. Keep it
    /// longer than the route's `group_wait`, or a group that has just
    /// started firing is taken for one whose notification was lost.
    #[serde(default = "default_grace")]
    pub grace_secs: u64,
}

fn default_interval() -> u64 {
    300
}

fn default_grace() -> u64 {
    120
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixConfig {
    /// Base URL of the homeserver's client-server API.
    pub homeserver: String,
    /// Room ID (`!…`), not an alias.
    pub room: String,
    /// Set only when the token is an appservice `as_token`: the user to act
    /// as.
    pub user_id: Option<String>,
    /// Show the bot as online while the service runs. Off by default: it
    /// costs a request every half minute, and a homeserver with presence
    /// turned off ignores it.
    #[serde(default)]
    pub presence: bool,
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 8080))
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&text).map_err(|e| match e {
            ConfigError::Invalid(message) => ConfigError::Parse {
                path: path.to_path_buf(),
                message,
            },
            other => other,
        })
    }

    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let config: Config =
            toml::from_str(text).map_err(|e| ConfigError::Invalid(e.to_string()))?;
        let m = &config.matrix;
        if !(m.homeserver.starts_with("https://") || m.homeserver.starts_with("http://")) {
            return Err(ConfigError::Invalid(
                "matrix.homeserver must be an http(s) URL".into(),
            ));
        }
        if !m.room.starts_with('!') {
            return Err(ConfigError::Invalid(
                "matrix.room must be a room ID starting with '!', not an alias".into(),
            ));
        }
        if m.user_id.as_ref().is_some_and(|u| !u.starts_with('@')) {
            return Err(ConfigError::Invalid(
                "matrix.user_id must be a user ID starting with '@'".into(),
            ));
        }
        for route in &config.routes {
            if !route.room.starts_with('!') {
                return Err(ConfigError::Invalid(
                    "routes: room must be a room ID starting with '!'".into(),
                ));
            }
            // An empty match would take every group, silently replacing
            // matrix.room.
            if route.matchers.is_empty() {
                return Err(ConfigError::Invalid(
                    "routes: match needs at least one label".into(),
                ));
            }
        }
        if let Some(am) = &config.alertmanager {
            if !(am.url.starts_with("https://") || am.url.starts_with("http://")) {
                return Err(ConfigError::Invalid(
                    "alertmanager.url must be an http(s) URL".into(),
                ));
            }
            if am.receivers.is_empty() || am.interval_secs == 0 {
                return Err(ConfigError::Invalid(
                    "alertmanager needs at least one receiver and a positive interval_secs".into(),
                ));
            }
        }
        if let Some(irm) = &config.irm {
            // The token is sent to both, so neither may be plain http.
            if !(irm.oncall_url.starts_with("https://") && irm.grafana_url.starts_with("https://"))
            {
                return Err(ConfigError::Invalid(
                    "irm.oncall_url and irm.grafana_url must be https URLs".into(),
                ));
            }
            let ids_ok = !irm.integrations.is_empty()
                && irm
                    .integrations
                    .iter()
                    .all(|i| !i.is_empty() && i.chars().all(|c| c.is_ascii_alphanumeric()));
            if !ids_ok || irm.interval_secs == 0 {
                return Err(ConfigError::Invalid(
                    "irm needs at least one integration ID (letters and digits) and a positive interval_secs".into(),
                ));
            }
        }
        Ok(config)
    }

    /// Every room the service may post to, without repeats.
    pub fn rooms(&self) -> Vec<&str> {
        let mut rooms = vec![self.matrix.room.as_str()];
        for route in &self.routes {
            if !rooms.contains(&route.room.as_str()) {
                rooms.push(&route.room);
            }
        }
        rooms
    }
}

/// Like `secret`, for one that may be left unset.
pub fn optional_secret(name: &str) -> Result<Option<Secret>, ConfigError> {
    let unset =
        std::env::var_os(name).is_none() && std::env::var_os(format!("{name}_FILE")).is_none();
    if unset {
        Ok(None)
    } else {
        secret(name).map(Some)
    }
}

/// Reads a secret from `$NAME`, or from the file named by `$NAME_FILE`.
pub fn secret(name: &str) -> Result<Secret, ConfigError> {
    let file_var = format!("{name}_FILE");
    let value = match (std::env::var(name), std::env::var(&file_var)) {
        (Ok(_), Ok(_)) => {
            return Err(ConfigError::Invalid(format!(
                "set only one of {name} and {file_var}"
            )));
        }
        (Ok(v), _) => v,
        (_, Ok(path)) => {
            let path = PathBuf::from(path);
            std::fs::read_to_string(&path).map_err(|source| ConfigError::Read { path, source })?
        }
        _ => {
            return Err(ConfigError::Invalid(format!(
                "set {name} or {file_var} in the environment"
            )));
        }
    };
    let value = value.trim();
    if value.is_empty() {
        return Err(ConfigError::Invalid(format!("{name} is empty")));
    }
    Ok(Secret::new(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::render::MsgType;

    const MINIMAL: &str = r#"
        database = "state.db"
        [matrix]
        homeserver = "https://matrix.example.com"
        room = "!alerts:example.com"
    "#;

    #[test]
    fn minimal_config_gets_defaults() {
        let c = Config::parse(MINIMAL).unwrap();
        assert_eq!(c.listen.port(), 8080);
        assert_eq!(c.messages.root, MsgType::Text);
        assert!(c.matrix.user_id.is_none());
        assert!(!c.matrix.presence);
    }

    #[test]
    fn message_types_are_configurable() {
        let c = Config::parse(&format!("{MINIMAL}\n[messages]\njoined = \"m.notice\"\n")).unwrap();
        assert_eq!(c.messages.joined, MsgType::Notice);
        assert_eq!(c.messages.resolved, MsgType::Text);
        assert!(Config::parse(&format!("{MINIMAL}\n[messages]\njoined = \"m.emote\"\n")).is_err());
    }

    #[test]
    fn unknown_keys_and_tokens_in_the_file_are_refused() {
        assert!(Config::parse(&format!("{MINIMAL}\naccess_token = \"x\"\n")).is_err());
        assert!(Config::parse(&format!("webhook_token = \"x\"\n{MINIMAL}")).is_err());
    }

    #[test]
    fn routes_and_reconcile_are_optional_and_checked() {
        let c = Config::parse(MINIMAL).unwrap();
        assert!(c.routes.is_empty() && c.alertmanager.is_none());
        assert_eq!(c.rooms(), ["!alerts:example.com"]);

        let full = format!(
            "{MINIMAL}
            [[routes]]
            room = \"!db:example.com\"
            match = {{ team = \"database\" }}
            [[routes]]
            room = \"!alerts:example.com\"
            match = {{ severity = \"info\" }}
            [alertmanager]
            url = \"http://alertmanager.example.com:9093\"
            receivers = [\"pager\"]
            "
        );
        let c = Config::parse(&full).unwrap();
        assert_eq!(c.rooms(), ["!alerts:example.com", "!db:example.com"]);
        let am = c.alertmanager.unwrap();
        assert_eq!((am.interval_secs, am.grace_secs), (300, 120));

        let empty_match =
            format!("{MINIMAL}\n[[routes]]\nroom = \"!db:example.com\"\nmatch = {{}}\n");
        assert!(Config::parse(&empty_match).is_err());
        let alias =
            format!("{MINIMAL}\n[[routes]]\nroom = \"#db:example.com\"\nmatch = {{ a = \"b\" }}\n");
        assert!(Config::parse(&alias).is_err());
        let irm = format!(
            "{MINIMAL}
            [irm]
            oncall_url = \"https://oncall.example.com/oncall\"
            grafana_url = \"https://stack.example.com\"
            integrations = [\"CABC123\"]
            "
        );
        let c = Config::parse(&irm).unwrap().irm.unwrap();
        assert_eq!(
            (c.interval_secs, c.incidents, c.include_drills),
            (30, true, false)
        );
        assert!(Config::parse(&irm.replace("https://oncall", "http://oncall")).is_err());
        assert!(Config::parse(&irm.replace("CABC123", "C/../x")).is_err());
        assert!(Config::parse(&irm.replace("[\"CABC123\"]", "[]")).is_err());

        let no_receivers =
            format!("{MINIMAL}\n[alertmanager]\nurl = \"http://a.example.com\"\nreceivers = []\n");
        assert!(Config::parse(&no_receivers).is_err());
    }

    #[test]
    fn room_must_be_an_id() {
        let text = MINIMAL.replace("!alerts:example.com", "#alerts:example.com");
        assert!(Config::parse(&text).is_err());
    }

    #[test]
    fn secret_debug_is_redacted() {
        let s = Secret::new("syt_very_secret");
        assert_eq!(format!("{s:?}"), "[redacted]");
        assert_eq!(format!("{:?}", Some(&s)), "Some([redacted])");
    }
}
