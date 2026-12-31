//! Bare `po-k` / `po-k connect` — the client: connect this box to a server and
//! run the Claude Code and Grok Build sessions it asks for.

use anyhow::{Context, Result};
use clap::Args as ClapArgs;
use std::path::PathBuf;

use crate::client::{link, Client, Options};
use crate::config;
use crate::defaults;

#[derive(Debug, Clone, Default, ClapArgs)]
pub struct Args {
    /// Where `po-k serve` runs, e.g. `ws://myserver:13658` or `wss://pok.example.com`.
    #[arg(long, env = "POK_SERVER")]
    pub server: Option<String>,
    /// Name of this box in the fleet (default: the host name).
    #[arg(long, env = "POK_NAME")]
    pub name: Option<String>,
    /// The Claude Code executable (default `claude`).
    #[arg(long, env = "POK_CLAUDE")]
    pub claude: Option<String>,
    /// The Grok Build executable (default `grok`).
    #[arg(long, env = "POK_GROK")]
    pub grok: Option<String>,
    /// Config file (default ~/.config/po-k/po-k.yaml; missing = defaults).
    #[arg(long, env = "POK_CONFIG")]
    pub config: Option<PathBuf>,
    /// Bearer token file override.
    #[arg(long, env = "POK_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,
    /// Bearer token value: written to the token file (0600) at startup.
    #[arg(long, env = "POK_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    /// Where sessions are kept (default ~/.local/state/po-k).
    #[arg(long, env = "POK_STATE_DIR")]
    pub state_dir: Option<PathBuf>,
    /// Install + enable a systemd user unit for the client, then exit.
    #[arg(long)]
    pub install_systemd: bool,
    /// With --install-systemd: a system unit instead (requires root).
    #[arg(long)]
    pub system: bool,
}

/// This box's name as the server knows it: lower case, first label only.
fn host_name(given: Option<&str>, configured: &str) -> Result<String> {
    if let Some(n) = given.or(Some(configured)).map(str::trim).filter(|n| !n.is_empty()) {
        return Ok(n.to_lowercase());
    }
    let full = nix::unistd::gethostname().context("reading the host name; pass --name")?;
    let full = full.to_string_lossy().to_lowercase();
    Ok(full.split('.').next().unwrap_or_default().to_string())
}

pub async fn run(args: Args) -> Result<()> {
    let cfg_path = args.config.clone().unwrap_or_else(config::default_config_path);
    let mut cfg = config::load_from(&cfg_path).with_context(|| format!("loading {}", cfg_path.display()))?;
    if args.install_systemd {
        // The unit runs plain `po-k connect`: flags and variables given now
        // would be lost, and the service could only fail.
        if cfg.client.server_url.trim().is_empty() {
            anyhow::bail!(
                "the service reads its settings from the config file. Set client.server_url in {} first.",
                config::default_config_path().display()
            );
        }
        return crate::systemd_install::install(crate::systemd_install::Role::Client, !args.system);
    }
    if let Some(tf) = &args.token_file {
        cfg.auth.bearer_token_file = tf.to_string_lossy().into_owned();
    }
    let server = args.server.clone().unwrap_or_else(|| cfg.client.server_url.clone());
    if server.trim().is_empty() {
        anyhow::bail!(
            "which server? Pass --server ws://<host>:{}, set POK_SERVER, or set client.server_url in {}.\nTo run the server itself: po-k serve",
            defaults::PORT,
            cfg_path.display()
        );
    }
    let url = link::ws_url(&server)?;
    let token = config::token(&cfg, args.token.as_deref(), false).context("the client needs the server's token (copy its token file, or set POK_TOKEN)")?;
    let host = host_name(args.name.as_deref(), &cfg.client.name)?;
    let claude = args.claude.clone().unwrap_or_else(|| cfg.client.claude.clone());
    let grok = args.grok.clone().unwrap_or_else(|| cfg.client.grok.clone());
    let state_dir = args.state_dir.clone().unwrap_or_else(|| config::expand_path(defaults::STATE_DIR));

    if std::env::var("ANTHROPIC_API_KEY").is_ok_and(|v| !v.is_empty()) {
        tracing::warn!("ANTHROPIC_API_KEY is set: `claude -p` bills that key instead of a subscription login. Unset it if that is not intended.");
    }
    let client = Client::open(Options { host: host.clone(), state_dir, claude: config::expand_path(&claude), grok: config::expand_path(&grok) })?;
    tracing::info!(%host, server = %url, version = crate::version::VERSION, sessions = client.sessions().len(), "po-k client starting");
    let probe = client.clone();
    tokio::spawn(async move { probe.probe().await });
    tokio::select! {
        _ = link::run(client.clone(), url, token.raw().to_string()) => {}
        _ = super::signalled() => {}
    }
    tracing::info!("stopping; sessions can be resumed after the next start");
    client.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(host_name(Some("Box-1"), "cfg").unwrap(), "box-1");
        assert_eq!(host_name(None, "Cfg").unwrap(), "cfg");
        let own = host_name(None, "").unwrap();
        assert!(!own.is_empty() && !own.contains('.'));
    }
}
