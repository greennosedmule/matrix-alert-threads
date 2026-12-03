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

use crate::render::MessageTypes;

pub const WEBHOOK_TOKEN_VAR: &str = "MATRIX_ALERT_THREADS_WEBHOOK_TOKEN";
pub const MATRIX_TOKEN_VAR: &str = "MATRIX_ALERT_THREADS_MATRIX_TOKEN";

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
        Ok(config)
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
