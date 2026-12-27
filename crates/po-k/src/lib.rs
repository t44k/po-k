//! `po-k` — run Claude Code and Grok Build sessions on any of your machines from one place.
//!
//!   - [`server`]: `po-k serve`, the dashboard, the HTTP API and the database;
//!   - [`client`]: bare `po-k`, which connects a box to the server and drives
//!     `claude -p` over its stream-json protocol, or `grok agent stdio` over ACP;
//!   - [`cmd`]: the command line, including `po-k mcp` for agents.

pub mod auth;
pub mod client;
pub mod cmd;
pub mod config;
pub mod defaults;
mod mcp_stdio;
mod profile;
pub mod server;
mod systemd_install;
pub mod util;
pub mod version;
