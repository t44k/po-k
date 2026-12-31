//! The create-session request and the checks that need no access to the box.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::Attachment;

#[cfg(feature = "schema")]
use schemars::JsonSchema;

/// What a create request gets when it leaves these fields out.
pub const DEFAULT_MODEL: &str = "fable";
pub const DEFAULT_GROK_MODEL: &str = "grok-4.7";
pub const DEFAULT_EFFORT: &str = "xhigh";
pub const DEFAULT_PERMISSION_MODE: &str = "bypassPermissions";
/// Claude Code, unless the create request asks for Grok Build.
pub const BACKEND_CLAUDE: &str = "claude";
pub const BACKEND_GROK: &str = "grok";
pub const BACKENDS: &[&str] = &[BACKEND_CLAUDE, BACKEND_GROK];

/// `--effort` values Claude Code accepts.
pub const EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];
/// `--effort` values Grok Build accepts.
pub const GROK_EFFORTS: &[&str] = &["none", "minimal", "low", "medium", "high", "xhigh", "max"];
/// `--permission-mode` values Claude Code accepts.
pub const PERMISSION_MODES: &[&str] =
    &["default", "acceptEdits", "plan", "bypassPermissions", "dontAsk", "auto", "manual"];

/// `POST /hosts/{host}/sessions` body. Everything a session needs; nothing is
/// configured on the box. Unknown fields are rejected so a typo cannot
/// silently fall back to a default.
#[derive(Debug, Default, Clone, PartialEq, Deserialize, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Absolute working directory for Claude Code. Created if missing.
    pub cwd: String,
    /// Session name. Defaults to a slug of the directory's basename; only one
    /// live session per name and box (409).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// `--model` (alias or full id). Default: `fable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// `--effort`. Default: `xhigh`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// `--permission-mode`. Default: `bypassPermissions`. Anything Claude Code
    /// still asks becomes a `permission_request` event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<String>,
    /// Claude Code plugins: absolute directory or `.zip` paths on the box
    /// (`--plugin-dir`) or `http(s)://` URLs (`--plugin-url`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plugins: Vec<String>,
    /// Extra MCP servers, keyed by name, in `.mcp.json` entry shape.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub mcp_servers: IndexMap<String, McpServer>,
    /// `--agent`: main agent to run (must exist in a loaded plugin).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Extra `--add-dir` entries (absolute). `cwd` is always included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub add_dirs: Vec<String>,
    /// Appended to Claude Code's system prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    /// Named preset of the box (see `GET /hosts/{host}/profiles`): fills every
    /// field this request leaves unset; a `system_prompt` given here is
    /// appended after the preset's. Built-in: `research`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Multi-round autonomy: after each turn po-k sends the next round's
    /// prompt itself until Claude's final message carries `done_marker`, or
    /// the round / time budget is spent. `{}` = defaults (24 rounds, 8 h).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autopilot: Option<AutopilotConfig>,
    /// Allow skills and slash commands (`/compact`, plugin skills). Off by
    /// default: an agent driving the session rarely wants them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub slash_commands: bool,
    /// Deny a permission request nobody answered within this many seconds.
    /// Default: wait until somebody does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_timeout_secs: Option<u64>,
    /// First prompt, sent as soon as the session is up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Files that go with the first prompt.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<Attachment>,
    /// Which agent runs the session: `claude` (default) or `grok`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
}

impl CreateRequest {
    /// `claude` or `grok`. Unknown values are caught by [`Self::check`].
    pub fn backend(&self) -> &str {
        match self.backend.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(BACKEND_GROK) => BACKEND_GROK,
            _ => BACKEND_CLAUDE,
        }
    }

    pub fn is_grok(&self) -> bool {
        self.backend() == BACKEND_GROK
    }
}

impl CreateRequest {
    /// Field-level validation that needs no access to the box. The message
    /// names the offending field.
    pub fn check(&self) -> Result<(), String> {
        if self.cwd.is_empty() {
            return Err("cwd is required".into());
        }
        if !self.cwd.starts_with('/') {
            return Err(format!("cwd must be an absolute path, got {:?}", self.cwd));
        }
        if let Some(name) = &self.name {
            if !valid_name(name) {
                return Err(format!("name must match [A-Za-z0-9._-]+, got {name:?}"));
            }
        }
        // These become argv values: a leading dash would be read as a flag.
        for (field, v) in [("model", &self.model), ("agent", &self.agent)] {
            if let Some(v) = v {
                if v.trim().is_empty() || v.starts_with('-') {
                    return Err(format!("{field} {v:?} is not valid"));
                }
            }
        }
        if let Some(backend) = &self.backend {
            if !BACKENDS.contains(&backend.as_str()) {
                return Err(format!("backend {backend:?} is not one of {BACKENDS:?}"));
            }
        }
        if self.is_grok() && !self.plugins.is_empty() {
            return Err("plugins are for Claude Code sessions".into());
        }
        if let Some(effort) = &self.effort {
            let allowed = if self.is_grok() { GROK_EFFORTS } else { EFFORTS };
            if !allowed.contains(&effort.as_str()) {
                return Err(format!("effort {effort:?} is not one of {allowed:?}"));
            }
        }
        if let Some(pm) = &self.permission_mode {
            if !PERMISSION_MODES.contains(&pm.as_str()) {
                return Err(format!("permission_mode {pm:?} is not one of {PERMISSION_MODES:?}"));
            }
        }
        if let Some(d) = self.add_dirs.iter().find(|d| !d.starts_with('/')) {
            return Err(format!("add_dirs entries must be absolute paths, got {d:?}"));
        }
        if let Some(p) = self.plugins.iter().find(|p| !p.starts_with('/') && !is_url(p)) {
            return Err(format!("plugins entries must be absolute paths or http(s) URLs, got {p:?}"));
        }
        for (name, s) in &self.mcp_servers {
            if s.command.is_none() && s.url.is_none() {
                return Err(format!("mcp_servers.{name} needs a command or a url"));
            }
            if !matches!(s.kind.as_str(), "stdio" | "http" | "sse") {
                return Err(format!("mcp_servers.{name}.type must be stdio, http or sse"));
            }
        }
        if self.permission_timeout_secs == Some(0) {
            return Err("permission_timeout_secs must be at least 1".into());
        }
        if let Some(ap) = &self.autopilot {
            ap.check()?;
        }
        Ok(())
    }

    /// The name this session gets: the explicit one, or the directory's.
    pub fn session_name(&self) -> String {
        match self.name.as_deref() {
            Some(n) if !n.is_empty() => n.to_string(),
            _ => slugify(self.cwd.trim_end_matches('/').rsplit('/').next().unwrap_or_default()),
        }
    }
}

pub(crate) fn is_url(s: &str) -> bool {
    s.starts_with("http://") || s.starts_with("https://")
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Directory basename → session name (`[A-Za-z0-9_-]`, else `-`).
pub fn slugify(raw: &str) -> String {
    let s: String =
        raw.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' }).collect();
    match s.trim_matches('-') {
        "" => "session".to_string(),
        t => t.to_string(),
    }
}

fn default_stdio() -> String {
    "stdio".to_string()
}

/// One MCP server in the shape of a `.mcp.json` entry: a stdio server
/// (`command` + `args` + `env`) or a remote one (`url` + `headers`, with
/// `type` = `http` or `sse`).
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct McpServer {
    /// Executable for a stdio server (e.g. `npx`, `node`, `/usr/bin/foo`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    /// Environment for a stdio server. `${VAR}` values are expanded by Claude Code.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub env: IndexMap<String, String>,
    /// URL of a remote (`http` / `sse`) server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Extra headers for a remote server (e.g. `Authorization`).
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub headers: IndexMap<String, String>,
    /// `stdio` (default), `http` or `sse`.
    #[serde(default = "default_stdio", rename = "type")]
    pub kind: String,
}

impl Default for McpServer {
    fn default() -> Self {
        McpServer {
            command: None,
            args: Vec::new(),
            env: IndexMap::new(),
            url: None,
            headers: IndexMap::new(),
            kind: default_stdio(),
        }
    }
}

/// Sent at the start of every round after the first. Placeholders are filled
/// in by the client.
pub const DEFAULT_CONTINUE_PROMPT: &str = "Round {round} of {max_rounds} ({elapsed_hours} h of {max_hours} h used). \
Read research/NOTEBOOK.md first, then run the next single-variable experiment: state the hypothesis and its \
acceptance threshold, change exactly one thing, run the same measurement, record the result and your keep/revert \
decision in the notebook. If the question is answered, three consecutive rounds showed no improvement beyond noise, \
or the remaining budget cannot fit another round, write the Final summary and end your reply with the line {done_marker}.";

/// `autopilot` on a create request. All fields optional; `{}` enables the
/// defaults (24 rounds, 8 hours, research continuation prompt).
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields, default)]
pub struct AutopilotConfig {
    /// Rounds (turns) in the whole run, counting the first prompt. Default 24.
    pub max_rounds: u32,
    /// Wall-clock budget in hours, measured from the first prompt. Default 8.
    pub max_hours: f64,
    /// Prompt that starts every round after the first. Placeholders: {round},
    /// {max_rounds}, {elapsed_hours}, {max_hours}, {done_marker}. Default: the
    /// research continuation prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continue_prompt: Option<String>,
    /// Claude ends the run early by putting this text in its final message.
    /// Default "RESEARCH COMPLETE".
    pub done_marker: String,
    /// Seconds between a turn's end and the next prompt. Default 5.
    pub pause_secs: u64,
}

impl Default for AutopilotConfig {
    fn default() -> Self {
        Self {
            max_rounds: 24,
            max_hours: 8.0,
            continue_prompt: None,
            done_marker: "RESEARCH COMPLETE".into(),
            pause_secs: 5,
        }
    }
}

impl AutopilotConfig {
    pub fn check(&self) -> Result<(), String> {
        if self.max_rounds == 0 {
            return Err("autopilot.max_rounds must be at least 1".into());
        }
        if !self.max_hours.is_finite() || self.max_hours <= 0.0 {
            return Err("autopilot.max_hours must be a positive number".into());
        }
        if self.pause_secs > 3600 {
            return Err("autopilot.pause_secs must be at most 3600".into());
        }
        if self.done_marker.trim().is_empty() {
            return Err("autopilot.done_marker must not be empty".into());
        }
        if self.continue_prompt.as_deref().is_some_and(|p| p.trim().is_empty()) {
            return Err("autopilot.continue_prompt must not be empty (omit it for the default)".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(json: &str) -> CreateRequest {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn unknown_field_is_a_deserialize_error() {
        let e = serde_json::from_str::<CreateRequest>(r#"{"cwd":"/x","project":"p"}"#).unwrap_err();
        assert!(e.to_string().contains("project"), "{e}");
    }

    #[test]
    fn check_names_the_offending_field() {
        assert!(req(r#"{"cwd":"/tmp"}"#).check().is_ok());
        assert!(req(r#"{"cwd":"/tmp","plugins":["https://example.com/p.zip"]}"#).check().is_ok());
        for (body, field) in [
            (r#"{"cwd":""}"#, "cwd"),
            (r#"{"cwd":"relative"}"#, "cwd"),
            (r#"{"cwd":"/t","name":"has space"}"#, "name"),
            (r#"{"cwd":"/t","model":"--dangerously"}"#, "model"),
            (r#"{"cwd":"/t","agent":"-x"}"#, "agent"),
            (r#"{"cwd":"/t","effort":"extreme"}"#, "effort"),
            (r#"{"cwd":"/t","backend":"gemini"}"#, "backend"),
            (r#"{"cwd":"/t","backend":"grok","plugins":["/p"]}"#, "plugins"),
            (r#"{"cwd":"/t","permission_mode":"yolo"}"#, "permission_mode"),
            (r#"{"cwd":"/t","add_dirs":["rel"]}"#, "add_dirs"),
            (r#"{"cwd":"/t","plugins":["rel/plugin"]}"#, "plugins"),
            (r#"{"cwd":"/t","mcp_servers":{"db":{}}}"#, "command or a url"),
            (r#"{"cwd":"/t","mcp_servers":{"db":{"url":"http://x","type":"ws"}}}"#, "type"),
            (r#"{"cwd":"/t","autopilot":{"max_rounds":0}}"#, "max_rounds"),
            (r#"{"cwd":"/t","autopilot":{"max_hours":-1}}"#, "max_hours"),
            (r#"{"cwd":"/t","permission_timeout_secs":0}"#, "permission_timeout_secs"),
        ] {
            let e = req(body).check().unwrap_err();
            assert!(e.contains(field), "{body}: {e}");
        }
    }

    #[test]
    fn names_come_from_the_directory() {
        assert_eq!(slugify("My Project.v2"), "My-Project-v2");
        assert_eq!(slugify("///"), "session");
        assert_eq!(req(r#"{"cwd":"/a/b/src/"}"#).session_name(), "src");
        assert_eq!(req(r#"{"cwd":"/"}"#).session_name(), "session");
        assert_eq!(req(r#"{"cwd":"/a","name":"api"}"#).session_name(), "api");
    }

    #[test]
    fn autopilot_fields_default_individually() {
        let a: AutopilotConfig = serde_json::from_str(r#"{"max_rounds":3}"#).unwrap();
        assert_eq!(a, AutopilotConfig { max_rounds: 3, ..Default::default() });
    }

    #[cfg(feature = "schema")]
    #[test]
    fn schema_requires_cwd_and_forbids_unknown_fields() {
        let s = serde_json::to_value(schemars::schema_for!(CreateRequest)).unwrap();
        assert_eq!(s["required"], serde_json::json!(["cwd"]));
        assert_eq!(s["additionalProperties"], false);
        assert!(s["properties"].as_object().unwrap().contains_key("autopilot"));
    }
}
