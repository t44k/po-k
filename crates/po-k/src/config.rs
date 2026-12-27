//! `po-k.yaml`, see `config_skeleton.yaml` for the keys.
//!
//! A missing or empty file means defaults. Unknown keys are tolerated so an
//! old v1 file (`xpok:`, `cc:`, `projects:` …) still loads. Everything about a
//! *session* comes from the create request; fixed fallbacks live in
//! [`crate::defaults`].

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use crate::defaults;

pub const DEFAULT_CONFIG_PATH: &str = "~/.config/po-k/po-k.yaml";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Config {
    pub auth: Auth,
    pub server: Server,
    pub client: Client,
}

/// Settings of the client role.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Client {
    pub server_url: String,
    pub name: String,
    pub claude: String,
    pub grok: String,
}

impl Default for Client {
    fn default() -> Self {
        Self { server_url: String::new(), name: String::new(), claude: "claude".into(), grok: "grok".into() }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Auth {
    pub bearer_token_file: String,
}

impl Default for Auth {
    fn default() -> Self {
        Self {
            bearer_token_file: defaults::TOKEN_FILE.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Server {
    /// Address the server listens on. Everything but health, help and docs
    /// needs the token, but outside a private network put TLS in front.
    pub bind: String,
    /// An ntfy topic that hears about every session that stops. Empty = none.
    pub notify_url: String,
}

impl Default for Server {
    fn default() -> Self {
        Self {
            bind: defaults::BIND.to_string(),
            notify_url: String::new(),
        }
    }
}

impl Server {
    pub fn socket_addr(&self) -> Result<SocketAddr> {
        SocketAddr::from_str(&self.bind).with_context(|| format!("parsing server.bind {:?}", self.bind))
    }
}

/// Load a config file. Missing or blank → defaults.
pub fn load_from(path: &Path) -> Result<Config> {
    if !path.exists() {
        return Ok(Config::default());
    }
    let raw = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    if raw.trim().is_empty() {
        return Ok(Config::default());
    }
    serde_yaml::from_str(&raw).with_context(|| format!("parsing {}", path.display()))
}

/// The token for this process: `given` (written to the token file) or the
/// file's. A server without either makes one up.
pub fn token(cfg: &Config, given: Option<&str>, generate: bool) -> Result<crate::auth::Token> {
    use crate::auth;
    let path = expand_path(&cfg.auth.bearer_token_file);
    if let Some(t) = given.map(str::trim).filter(|t| !t.is_empty()) {
        auth::write_token_file(&path, t)?;
        tracing::info!(path = %path.display(), "token file seeded from POK_TOKEN");
    } else if !path.exists() && generate {
        auth::write_token_file(&path, &auth::generate_hex_token())?;
        tracing::warn!(path = %path.display(), "no token file, so I generated one; the clients and the dashboard login need it");
    }
    auth::Token::from_file(&path).with_context(|| format!("loading the token from {}", path.display()))
}

pub fn default_config_path() -> PathBuf {
    std::env::var("POK_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| expand_path(DEFAULT_CONFIG_PATH))
}

/// Expand a leading `~/` using `$HOME`.
pub fn expand_path(p: impl AsRef<str>) -> PathBuf {
    let p = p.as_ref();
    if let Some(rest) = p.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(p)
}

pub fn skeleton_yaml() -> &'static str {
    include_str!("config_skeleton.yaml")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_skeleton() {
        let cfg: Config = serde_yaml::from_str(skeleton_yaml()).unwrap();
        assert_eq!(cfg.server.bind, "0.0.0.0:13658");
        assert_eq!(cfg.auth.bearer_token_file, "~/.config/po-k/auth.token");
        assert_eq!((cfg.client.server_url.as_str(), cfg.client.claude.as_str(), cfg.client.grok.as_str()), ("", "claude", "grok"));
    }

    #[test]
    fn missing_or_blank_file_is_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope.yaml");
        let cfg = load_from(&missing).unwrap();
        assert_eq!(cfg.server.bind, defaults::BIND);
        let blank = dir.path().join("blank.yaml");
        std::fs::write(&blank, "\n  \n").unwrap();
        assert_eq!(load_from(&blank).unwrap().server.bind, defaults::BIND);
    }

    #[test]
    fn tolerates_v1_keys() {
        let cfg: Config = serde_yaml::from_str(
            "auth:\n  bearer_token_file: /t\nxpok:\n  url: ws://x\ncc:\n  model: fable\nprojects: []\n",
        )
        .unwrap();
        assert_eq!(cfg.auth.bearer_token_file, "/t");
        assert_eq!(cfg.server.bind, defaults::BIND);
    }

    #[test]
    fn expand_tilde() {
        let home = PathBuf::from(std::env::var_os("HOME").unwrap());
        assert_eq!(expand_path("~/a/b"), home.join("a/b"));
        assert_eq!(expand_path("/abs"), PathBuf::from("/abs"));
    }
}
