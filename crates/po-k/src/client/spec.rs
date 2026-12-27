//! What the client remembers about a session between restarts:
//! `<state>/sessions/<sid>/session.json`.

use anyhow::{Context, Result};
use pok_proto::{CreateRequest, McpServer, SessionInfo, Task};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

use super::autopilot::AutopilotRun;
use super::process::Files;
use crate::defaults;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionSpec {
    pub session_id: String,
    pub cc_session_id: String,
    pub name: String,
    /// The create request with its profile already applied. Model and
    /// permission mode follow later changes.
    pub request: CreateRequest,
    pub started_at: String,
    #[serde(default)]
    pub ended_at: Option<String>,
    /// Claude Code has written a transcript for `cc_session_id`, so the next
    /// process must `--resume` it.
    #[serde(default)]
    pub has_transcript: bool,
    #[serde(default)]
    pub pid: Option<u32>,
    #[serde(default)]
    pub autopilot: Option<AutopilotRun>,
    #[serde(default)]
    pub tasks: Vec<Task>,
}

impl SessionSpec {
    pub fn new(request: CreateRequest) -> Self {
        let id = uuid::Uuid::new_v4().to_string();
        Self {
            cc_session_id: id.clone(),
            session_id: id,
            name: request.session_name(),
            autopilot: request.autopilot.as_ref().map(|_| AutopilotRun::default()),
            request,
            started_at: crate::util::now_iso(),
            ended_at: None,
            has_transcript: false,
            pid: None,
            tasks: Vec::new(),
        }
    }

    pub fn backend(&self) -> &str {
        self.request.backend()
    }
    pub fn is_grok(&self) -> bool {
        self.request.is_grok()
    }
    pub fn model(&self) -> &str {
        self.request.model.as_deref().unwrap_or(if self.is_grok() { pok_proto::DEFAULT_GROK_MODEL } else { defaults::MODEL })
    }
    pub fn effort(&self) -> &str {
        self.request.effort.as_deref().unwrap_or(defaults::EFFORT)
    }
    pub fn permission_mode(&self) -> &str {
        self.request.permission_mode.as_deref().unwrap_or(defaults::PERMISSION_MODE)
    }

    pub fn info(&self, last_seq: i64) -> SessionInfo {
        SessionInfo {
            session_id: self.session_id.clone(),
            cc_session_id: self.cc_session_id.clone(),
            name: self.name.clone(),
            cwd: self.request.cwd.clone(),
            backend: self.backend().into(),
            model: self.model().into(),
            effort: self.effort().into(),
            permission_mode: self.permission_mode().into(),
            agent: self.request.agent.clone(),
            plugins: self.request.plugins.clone(),
            mcp_servers: self.request.mcp_servers.keys().cloned().collect(),
            profile: self.request.profile.clone(),
            autopilot: self.request.autopilot.clone(),
            started_at: self.started_at.clone(),
            ended_at: self.ended_at.clone(),
            running: self.pid.is_some(),
            pid: self.pid,
            last_seq,
            tasks: self.tasks.clone(),
        }
    }

    pub fn load(dir: &Path) -> Result<Self> {
        let p = dir.join("session.json");
        let raw = std::fs::read(&p).with_context(|| format!("reading {}", p.display()))?;
        serde_json::from_slice(&raw).with_context(|| format!("parsing {}", p.display()))
    }

    /// Replace the file in one step: a crash leaves the old or the new one.
    pub fn save(&self, dir: &Path) -> Result<()> {
        let tmp = dir.join("session.json.tmp");
        write_private(&tmp, &serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(&tmp, dir.join("session.json")).context("replacing session.json")
    }

    /// Write the files the command line refers to.
    pub fn write_files(&self, dir: &Path) -> Result<Files> {
        let mcp_config = if self.request.mcp_servers.is_empty() {
            None
        } else {
            let servers: serde_json::Map<String, Value> =
                self.request.mcp_servers.iter().map(|(n, s)| (n.clone(), mcp_server_json(s))).collect();
            let p = dir.join("mcp.json");
            write_private(&p, &serde_json::to_vec_pretty(&json!({ "mcpServers": servers }))?)?;
            Some(p)
        };
        let system_prompt = match self.request.system_prompt.as_deref().filter(|s| !s.trim().is_empty()) {
            None => None,
            Some(text) => {
                let p = dir.join("system_prompt.md");
                write_private(&p, text.as_bytes())?;
                Some(p)
            }
        };
        Ok(Files { mcp_config, system_prompt })
    }
}

fn mcp_server_json(s: &McpServer) -> Value {
    serde_json::to_value(s).expect("mcp server serialises")
}

/// Create or replace a file only its owner can read: MCP servers carry
/// credentials.
fn write_private(path: &Path, content: &[u8]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("writing {}", path.display()))?;
    f.write_all(content).with_context(|| format!("writing {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn saves_privately_and_loads_back() {
        let dir = tempfile::tempdir().unwrap();
        let spec = SessionSpec::new(serde_json::from_str(r#"{"cwd":"/a/api","model":"haiku","autopilot":{},"mcp_servers":{"db":{"command":"x","env":{"TOKEN":"s"}}},"system_prompt":"be brief"}"#).unwrap());
        assert_eq!(spec.name, "api");
        assert!(spec.autopilot.is_some());
        spec.save(dir.path()).unwrap();
        let back = SessionSpec::load(dir.path()).unwrap();
        assert_eq!(back.session_id, spec.session_id);
        assert_eq!((back.model(), back.effort()), ("haiku", defaults::EFFORT));

        let files = spec.write_files(dir.path()).unwrap();
        let mcp: Value = serde_json::from_slice(&std::fs::read(files.mcp_config.unwrap()).unwrap()).unwrap();
        assert_eq!(mcp["mcpServers"]["db"], json!({ "command": "x", "env": { "TOKEN": "s" }, "type": "stdio" }));
        assert_eq!(std::fs::read_to_string(files.system_prompt.unwrap()).unwrap(), "be brief");
        for f in ["session.json", "mcp.json", "system_prompt.md"] {
            let mode = std::fs::metadata(dir.path().join(f)).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "{f}");
        }
    }
}
