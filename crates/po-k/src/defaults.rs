//! Fixed defaults. A session is described completely by its create request;
//! these constants fill in what the request leaves out. `GET /docs` advertises
//! them, so an agent can see what it gets when it omits a field.

use std::time::Duration;

/// `--model` when the create request has none.
pub const MODEL: &str = "fable";
/// `--effort` when the create request has none.
pub const EFFORT: &str = "xhigh";
/// `--permission-mode` when the create request has none.
pub const PERMISSION_MODE: &str = "bypassPermissions";

/// Default `server.bind`.
pub const BIND: &str = "0.0.0.0:13658";
/// Port a client dials when the server address has none.
pub const PORT: u16 = 13658;
/// Default `auth.bearer_token_file`.
pub const TOKEN_FILE: &str = "~/.config/po-k/auth.token";
/// The server's database. (`events.db` next to it belongs to po-k before 0.14
/// and is left alone.)
pub const SERVER_DB: &str = "~/.config/po-k/server.db";
/// Where a client keeps its sessions.
pub const STATE_DIR: &str = "~/.local/state/po-k";

/// A box gone for this long makes watches send `connection_lost`.
pub const CONNECTION_LOST_AFTER: Duration = Duration::from_secs(30);
/// Upper bound on `meta` JSON attached to hosts / watches (bytes).
pub const META_MAX_BYTES: usize = 2048;
/// A delivered notification that Hermes has not acknowledged within this time
/// is sent again (per-watch override: `ack_timeout_secs`).
pub const ACK_TIMEOUT: Duration = Duration::from_secs(900);
/// Replay interval doubles per attempt up to this cap.
pub const REPLAY_MAX_INTERVAL: Duration = Duration::from_secs(3600);
/// Deliveries + replays before a notification is parked as `failed`.
pub const REPLAY_MAX_ATTEMPTS: i64 = 24;
/// How often the deliverer looks for due work when nothing wakes it.
pub const DELIVERY_TICK: Duration = Duration::from_secs(15);
/// Bounds for a per-watch `ack_timeout_secs`.
pub const ACK_TIMEOUT_MIN_SECS: i64 = 30;
pub const ACK_TIMEOUT_MAX_SECS: i64 = 86_400;
