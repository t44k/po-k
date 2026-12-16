//! Subcommands.

pub mod config_cmd;
pub mod connect;
pub mod export_profile;
pub mod init;
pub mod mcp;
pub mod serve;
pub mod status;

/// Resolves on SIGINT or SIGTERM.
pub async fn signalled() {
    use tokio::signal::unix::{signal, SignalKind};
    let term = async {
        match signal(SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term => {}
    }
}
