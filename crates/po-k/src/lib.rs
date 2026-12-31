//! `po-k` — run Claude Code sessions on any of your machines from one place.
//!
//!   - [`server`]: `po-k serve`, the dashboard, the HTTP API and the database;
//!   - [`client`]: bare `po-k`, which connects a box to the server and drives
//!     `claude -p` over its stream-json protocol;
//!   - [`cmd`]: the command line, including `po-k mcp` for agents.

pub mod auth;
pub mod client;
pub mod cmd;
pub mod config;
pub mod defaults;
mod mcp_stdio;

/// The tools of `po-k mcp`, for a program that serves them itself: over
/// another transport, or beside tools of its own.
pub mod mcp {
    pub use crate::cmd::mcp::{AgentOptions, AgentTools};
    pub use crate::mcp_stdio::{text_result, ToolError, PROTOCOL_VERSION};
}
mod profile;
pub mod server;
mod systemd_install;
pub mod util;
pub mod version;
