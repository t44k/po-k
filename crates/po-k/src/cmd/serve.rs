//! `po-k serve` — dashboard, HTTP API, and the place clients connect to.

use anyhow::{Context, Result};
use clap::Args as ClapArgs;
use std::path::PathBuf;

use crate::config;
use crate::defaults;
use crate::server::{db, http, notify, AppState};

#[derive(Debug, ClapArgs)]
pub struct Args {
    /// Config file (default ~/.config/po-k/po-k.yaml; missing = defaults).
    #[arg(long, env = "POK_CONFIG")]
    pub config: Option<PathBuf>,
    /// Bind override, e.g. `127.0.0.1:7071`.
    #[arg(long, env = "POK_BIND")]
    pub bind: Option<String>,
    /// ntfy topic that gets a notification whenever a session stops, e.g.
    /// `https://ntfy.sh/<a name nobody can guess>`.
    #[arg(long, env = "POK_NOTIFY_URL", hide_env_values = true)]
    pub notify_url: Option<String>,
    /// Bearer token file override.
    #[arg(long, env = "POK_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,
    /// Database (default ~/.config/po-k/server.db).
    #[arg(long, env = "POK_DB")]
    pub db: Option<PathBuf>,
    /// Bearer token value: written to the token file (0600) at startup.
    #[arg(long, env = "POK_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    /// Kept for symmetry — `po-k serve` always runs in the foreground.
    #[arg(long)]
    pub foreground: bool,
    /// Install + enable a systemd unit (user unit by default), then exit.
    #[arg(long)]
    pub install_systemd: bool,
    /// Write a system unit at /etc/systemd/system/po-k.service (requires root).
    #[arg(long)]
    pub system: bool,
}

pub async fn run(args: Args) -> Result<()> {
    if args.install_systemd || args.system {
        return crate::systemd_install::install(crate::systemd_install::Role::Server, !args.system);
    }

    let cfg_path = args.config.clone().unwrap_or_else(config::default_config_path);
    let mut cfg = config::load_from(&cfg_path).with_context(|| format!("loading {}", cfg_path.display()))?;
    if let Some(b) = &args.bind {
        cfg.server.bind = b.clone();
    }
    if let Some(n) = &args.notify_url {
        cfg.server.notify_url = n.clone();
    }
    if let Some(tf) = &args.token_file {
        cfg.auth.bearer_token_file = tf.to_string_lossy().into_owned();
    }
    let token = config::token(&cfg, args.token.as_deref(), true)?;

    let addr = cfg.server.socket_addr()?;
    let db_path = args.db.clone().unwrap_or_else(|| config::expand_path(defaults::SERVER_DB));
    let db = db::open(&db_path).await?;
    let state = AppState::new(token, cfg, db).await?;
    state.start_background().await;
    if !state.config.server.notify_url.trim().is_empty() {
        notify::spawn(state.fleet.clone(), state.config.server.notify_url.trim())?;
    }

    let listener = tokio::net::TcpListener::bind(&addr).await.with_context(|| format!("binding {addr}"))?;
    tracing::info!(%addr, version = crate::version::VERSION, db = %db_path.display(), "po-k serve listening; dashboard at http://<this host>:{}/", addr.port());
    axum::serve(listener, http::router(state).into_make_service_with_connect_info::<std::net::SocketAddr>())
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("axum serve")?;
    Ok(())
}

/// How long in-flight requests get after SIGTERM/SIGINT before the process
/// exits regardless. Long-polls (`/wait`, `/events?wait=`) are cheap for the
/// caller to retry; a restart must not wait minutes for them.
const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(3);

async fn shutdown_signal() {
    super::signalled().await;
    tracing::info!(grace = ?SHUTDOWN_GRACE, "shutdown signal received; draining");
    tokio::spawn(async {
        tokio::time::sleep(SHUTDOWN_GRACE).await;
        tracing::warn!("shutdown grace elapsed; exiting with connections still open");
        std::process::exit(0);
    });
}
