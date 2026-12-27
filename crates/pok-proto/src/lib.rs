//! Wire types shared by `po-k serve`, the `po-k` client and the web dashboard.
//!
//! Serde only — this crate also compiles to WebAssembly. Three links use it:
//!
//!   - client ↔ server over the WebSocket at `/client` ([`ClientFrame`],
//!     [`ServerFrame`]): the client dials out, reports its sessions and their
//!     events, and executes [`Command`]s;
//!   - browser ↔ server over the WebSocket at `/ui/ws` ([`UiRequest`],
//!     [`UiFrame`]);
//!   - everyone who needs a session's status folds its events with
//!     [`StatusFold`].

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

mod create;
pub mod kinds;
mod status;
mod stopped;

pub use create::{slugify, AutopilotConfig, CreateRequest, McpServer, DEFAULT_CONTINUE_PROMPT};
pub use create::{
    BACKENDS, BACKEND_CLAUDE, BACKEND_GROK, DEFAULT_EFFORT, DEFAULT_GROK_MODEL, DEFAULT_MODEL, DEFAULT_PERMISSION_MODE, EFFORTS,
    GROK_EFFORTS, PERMISSION_MODES,
};
pub use status::{Status, StatusFold};
pub use stopped::{one_line, Reason, Stopped};

/// Bumped whenever a frame changes incompatibly. A client with another number
/// is refused at connection time.
pub const PROTO_VERSION: u32 = 2;
/// Path of the client WebSocket on the server.
pub const CLIENT_WS_PATH: &str = "/client";
/// Path of the dashboard WebSocket on the server.
pub const UI_WS_PATH: &str = "/ui/ws";
/// Files of one message may have this many bytes together.
pub const MAX_FILES_BYTES: usize = 20 * 1024 * 1024;
/// Largest frame on any of the WebSockets: the files above as base64, and room.
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Pictures in a conversation are kept up to this size; larger ones are left
/// out of it.
pub const MAX_IMAGE_BYTES: usize = MAX_FILES_BYTES;
/// A picture goes from a box to the server in parts of this size, so no frame
/// takes long on a slow line.
pub const IMAGE_PART_BYTES: usize = 768 * 1024;

/// The image formats the API takes, told by their first bytes: names and
/// browsers lie.
pub fn image_type(b: &[u8]) -> Option<&'static str> {
    match b {
        [0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1a, b'\n', ..] => Some("image/png"),
        [0xff, 0xd8, 0xff, ..] => Some("image/jpeg"),
        [b'G', b'I', b'F', b'8', b'7' | b'9', b'a', ..] => Some("image/gif"),
        [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P', ..] => Some("image/webp"),
        _ => None,
    }
}

/// Events refer to a picture by its `image_id`: the SHA-256 of its bytes, in
/// 64 lowercase hex digits.
pub fn is_image_id(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// One entry of a session's ordered event log. `seq` starts at 1 and is
/// assigned by the client that runs the session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: i64,
    pub ts: String,
    pub kind: String,
    #[serde(default)]
    pub payload: Value,
}

/// A file that goes with a prompt.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    /// Bare file name (no `/` or `\`). Saved to `<cwd>/.po-k-inbox/`, under
    /// another name if this one is taken.
    pub filename: String,
    /// File content, base64. A PNG, JPEG, GIF or WebP is also shown to Claude
    /// directly; everything else it reads from the box.
    pub content_base64: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    #[default]
    Running,
    Completed,
    Failed,
    Stopped,
}

/// Something Claude Code runs in the background of a session.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Task {
    pub id: String,
    /// Claude Code's name for it: `local_bash`, `local_agent`, ...
    pub kind: String,
    /// Which agent, if it is one.
    pub agent: Option<String>,
    pub description: String,
    pub state: TaskState,
    pub started_at: String,
    pub ended_at: Option<String>,
    /// What Claude Code said when it was over.
    pub summary: Option<String>,
    /// Where its output is, on the box.
    pub output_file: Option<String>,
}

impl Task {
    pub fn running(&self) -> bool {
        self.state == TaskState::Running
    }
    pub fn is_agent(&self) -> bool {
        self.kind.contains("agent")
    }
}

/// Answer to [`Command::PeekTask`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Peek {
    pub task: Task,
    /// What a command printed.
    pub text: String,
    /// What an agent did, in the shape of a session's events.
    pub events: Vec<Event>,
    /// This is the output between these two byte positions; pass `to` as the
    /// next `from` to go on.
    pub from: u64,
    pub to: u64,
    /// More is there already.
    pub more: bool,
}

/// Everything about a session that is not in its event log.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionInfo {
    pub session_id: String,
    /// The agent's own session id: what `claude --resume` or `grok --resume`
    /// takes. Changes on `clear`; po-k's `session_id` does not.
    pub cc_session_id: String,
    pub name: String,
    pub cwd: String,
    /// `claude` or `grok`.
    pub backend: String,
    pub model: String,
    pub effort: String,
    pub permission_mode: String,
    pub agent: Option<String>,
    pub plugins: Vec<String>,
    /// Names of the extra MCP servers the create request supplied.
    pub mcp_servers: Vec<String>,
    pub profile: Option<String>,
    pub autopilot: Option<AutopilotConfig>,
    pub started_at: String,
    pub ended_at: Option<String>,
    /// Is the agent process running right now? An idle session without one is
    /// resumed by its next prompt.
    pub running: bool,
    pub pid: Option<u32>,
    pub last_seq: i64,
    /// Background tasks, oldest first: all that run, and the latest that did.
    pub tasks: Vec<Task>,
}

impl SessionInfo {
    pub fn running_tasks(&self) -> usize {
        self.tasks.iter().filter(|t| t.running()).count()
    }
}

/// A model the box's Claude Code offers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ModelInfo {
    pub value: String,
    pub name: String,
    pub description: String,
    pub efforts: Vec<String>,
}

/// A named session preset available on a box.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProfileInfo {
    pub name: String,
    pub source: String,
    pub description: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub permission_mode: Option<String>,
    pub autopilot: Option<AutopilotConfig>,
    pub error: Option<String>,
}

/// What a client says about its box.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HostInfo {
    pub host: String,
    pub version: String,
    pub os: String,
    pub home: String,
    /// `claude --version`, or `None` while unknown.
    pub claude_version: Option<String>,
    /// Why Claude Code cannot be used on this box, if it cannot.
    pub claude_error: Option<String>,
    /// How Claude Code authenticates: `api_key`, or the subscription's name.
    pub auth: Option<String>,
    pub models: Vec<ModelInfo>,
    /// `grok version`, or `None` while unknown.
    pub grok_version: Option<String>,
    /// Why Grok Build cannot be used on this box, if it cannot.
    pub grok_error: Option<String>,
    /// How Grok Build authenticates: `api_key`, or `login`.
    pub grok_auth: Option<String>,
    pub grok_models: Vec<ModelInfo>,
    pub profiles: Vec<ProfileInfo>,
}

/// Live output that is never stored; the finished text follows as an event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Delta {
    /// A new assistant message begins: drop any live text.
    Start,
    Text { text: String },
    Thinking { text: String },
    /// Claude is writing a tool call.
    Tool { name: String },
    /// The API is being retried, or similar; shown until the next delta.
    Note { text: String },
}

/// An answer to a `permission_request` or `user_question` event.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Answer {
    /// `allow` or `deny`. For a question: `allow` with `answers`, or `deny` to
    /// decline it.
    pub behavior: String,
    /// Reason shown to Claude when denying.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// For a `user_question`: question text → chosen label, free text, or an
    /// array of labels for a multi-select question.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answers: Option<Map<String, Value>>,
    /// Also apply the permission changes Claude Code suggested with the
    /// request (e.g. stop asking about this for the rest of the session).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub remember: bool,
}

/// Something the server asks a client to do. Every command is answered with a
/// [`Reply`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum Command {
    Create { request: Box<CreateRequest> },
    Send {
        sid: String,
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        files: Vec<Attachment>,
    },
    Interrupt { sid: String },
    Clear { sid: String },
    SetModel { sid: String, model: String },
    SetPermissionMode { sid: String, mode: String },
    Answer { sid: String, request_id: String, answer: Answer },
    Upload { sid: String, filename: String, content_base64: String },
    /// Output of a background task. `from: None` = the latest part.
    PeekTask { sid: String, task_id: String, from: Option<u64> },
    /// Sub-directories of `path`, to pick a working directory.
    ListDir { path: String },
    Delete { sid: String },
}

impl Command {
    /// The session a command is about, if any.
    pub fn sid(&self) -> Option<&str> {
        match self {
            Command::Create { .. } | Command::ListDir { .. } => None,
            Command::Send { sid, .. }
            | Command::Interrupt { sid }
            | Command::Clear { sid }
            | Command::SetModel { sid, .. }
            | Command::SetPermissionMode { sid, .. }
            | Command::Answer { sid, .. }
            | Command::Upload { sid, .. }
            | Command::PeekTask { sid, .. }
            | Command::Delete { sid } => Some(sid),
        }
    }
}

/// Outcome of a command: an HTTP status plus the JSON body the HTTP API
/// returns for it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Reply {
    pub status: u16,
    #[serde(default)]
    pub body: Value,
}

impl Reply {
    pub fn ok(body: Value) -> Self {
        Reply { status: 200, body }
    }
    pub fn error(status: u16, message: impl Into<String>) -> Self {
        Reply { status, body: serde_json::json!({ "error": message.into() }) }
    }
    pub fn is_ok(&self) -> bool {
        (200..300).contains(&self.status)
    }
    /// The `error` text of a failed reply.
    pub fn error_text(&self) -> String {
        self.body
            .get("error")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("HTTP {}", self.status))
    }
}

/// First frame a client sends.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Hello {
    pub proto: u32,
    /// Random id persisted on the box. A reconnect with the same id replaces
    /// the previous connection; another id may not take over the host name.
    pub instance: String,
    pub info: HostInfo,
    /// Live sessions, plus ended ones whose events the server may still lack.
    pub sessions: Vec<SessionInfo>,
}

/// Client → server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    Hello(Box<Hello>),
    /// The box's details changed (e.g. the model list arrived).
    Host { info: Box<HostInfo> },
    Session { session: Box<SessionInfo> },
    Events { sid: String, events: Vec<Event> },
    /// Part of a picture that events of this session refer to by `image_id`,
    /// sent before the first of them. The parts of one picture come one after
    /// the other: `offset` counts bytes, `last` completes it.
    Image {
        sid: String,
        id: String,
        offset: u64,
        /// Base64.
        data: String,
        last: bool,
    },
    Delta { sid: String, delta: Delta },
    Reply { id: u64, reply: Reply },
}

/// Server → client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    /// Accepted. `have` is the last event the server stored per session; the
    /// client sends everything after it.
    Welcome { have: BTreeMap<String, i64> },
    /// Refused for good (protocol mismatch, host name taken).
    Refused { error: String },
    /// Events up to `seq` are stored.
    Ack { sid: String, seq: i64 },
    /// Is anybody looking at this session? Deltas are only sent while true.
    Watch { sid: String, on: bool },
    Command { id: u64, command: Command },
}

/// A session as the server knows it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionView {
    pub host: String,
    pub status: Status,
    /// While working: when this stretch of work began. Otherwise: since when
    /// the status is what it is.
    #[serde(default)]
    pub since: Option<String>,
    /// Why it is not working; `None` while it is, and before the first prompt.
    #[serde(default)]
    pub stopped: Option<Stopped>,
    /// `seq` of the event that decides `status`; what `/wait?since=` takes.
    pub boundary_cursor: i64,
    /// `last_event_seq`, the tail of the log.
    pub cursor: i64,
    pub cost_usd: f64,
    #[serde(flatten)]
    pub info: SessionInfo,
}

/// A box as the server knows it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostView {
    pub connected: bool,
    pub last_seen_at: Option<String>,
    /// Whose box it is, where the server knows owners (an embedding program
    /// says so when the box connects).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(flatten)]
    pub info: HostInfo,
}

/// Browser → server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UiRequest {
    /// Follow one session. `since: None` = start with the latest page.
    Open { sid: String, since: Option<i64> },
    Close { sid: String },
    /// Events before `before`, oldest first.
    Older { sid: String, before: i64 },
    Command { id: u64, host: String, command: Command },
    /// Delete an ended session with its transcript.
    Purge { id: u64, sid: String },
    /// Forget a box that is gone.
    ForgetHost { id: u64, host: String },
}

/// Server → browser.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UiFrame {
    Snapshot { version: String, hosts: Vec<HostView>, sessions: Vec<SessionView> },
    Host { host: Box<HostView> },
    HostRemoved { host: String },
    Session { session: Box<SessionView> },
    SessionRemoved { sid: String },
    /// Answer to `Open`: the latest events. Replaces what the browser had.
    Page { sid: String, events: Vec<Event>, more: bool },
    /// New events, in order. May repeat some the browser already has.
    Events { sid: String, events: Vec<Event> },
    /// Answer to `Older`. `more: false` = the start of the log is reached.
    Older { sid: String, events: Vec<Event>, more: bool },
    Delta { sid: String, delta: Delta },
    Reply { id: u64, reply: Reply },
    /// The browser fell behind; it must reopen its session.
    Resync,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn frames_are_tagged_and_round_trip() {
        let f = ClientFrame::Events {
            sid: "s".into(),
            events: vec![Event { seq: 1, ts: "t".into(), kind: "stop".into(), payload: json!({}) }],
        };
        let v = serde_json::to_value(&f).unwrap();
        assert_eq!(v["type"], "events");
        assert_eq!(serde_json::from_value::<ClientFrame>(v).unwrap(), f);

        let f = ServerFrame::Command { id: 7, command: Command::Send { sid: "s".into(), text: "hi".into(), files: vec![] } };
        let v = serde_json::to_value(&f).unwrap();
        assert_eq!(v, json!({ "type": "command", "id": 7, "command": { "cmd": "send", "sid": "s", "text": "hi" } }));
        assert_eq!(serde_json::from_value::<ServerFrame>(v).unwrap(), f);
    }

    #[test]
    fn session_view_is_flat() {
        let v = serde_json::to_value(SessionView {
            host: "box".into(),
            status: Status::Idle,
            since: None,
            stopped: None,
            boundary_cursor: 3,
            cursor: 4,
            cost_usd: 0.5,
            info: SessionInfo { session_id: "s".into(), ..Default::default() },
        })
        .unwrap();
        assert_eq!(v["session_id"], "s");
        assert_eq!(v["status"], "idle");
        assert_eq!(v["host"], "box");
    }

    #[test]
    fn images_are_told_by_content_and_ids_are_hashes() {
        assert_eq!(image_type(b"\x89PNG\r\n\x1a\nrest"), Some("image/png"));
        assert_eq!(image_type(b"RIFF1234WEBPVP8 "), Some("image/webp"));
        assert_eq!(image_type(b"<svg xmlns="), None);
        assert_eq!(image_type(b""), None);
        assert!(is_image_id(&"0a".repeat(32)));
        for bad in [String::new(), "../etc/passwd".into(), "0A".repeat(32), "0a".repeat(33), format!("{}/x", "0".repeat(62))] {
            assert!(!is_image_id(&bad), "{bad:?}");
        }
    }

    #[test]
    fn a_newer_client_may_add_fields() {
        let i: HostInfo = serde_json::from_value(json!({ "host": "a", "shiny": true })).unwrap();
        assert_eq!(i.host, "a");
    }
}
