//! The `claude` child process: command line, environment, pipes, signals.

use anyhow::{Context, Result};
use serde_json::Value;
use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;

use super::spec::SessionSpec;

/// Variables a surrounding Claude Code session sets for its children. A client
/// started from inside one must not pass them on: the new process would take
/// itself for a part of that session.
const NESTED_ENV: &[&str] = &[
    "AI_AGENT",
    "CLAUDECODE",
    "CLAUDE_CODE_BRIDGE_SESSION_ID",
    "CLAUDE_CODE_CHILD_NOTES_DIR",
    "CLAUDE_CODE_CHILD_SESSION",
    "CLAUDE_CODE_ENTRYPOINT",
    "CLAUDE_CODE_EXECPATH",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CLAUDE_CODE_MESSAGING_TOKEN",
    "CLAUDE_CODE_SESSION_ATTENDED",
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_STARTER_READS_FOLDER_SETTINGS",
    "CLAUDE_EFFORT",
    "CLAUDE_PID",
    "GROK_SESSION_ID",
    "CURSOR_AGENT",
    "CURSOR_CONVERSATION_ID",
    // The fleet token opens every box; sessions have no business with it.
    "POK_TOKEN",
];

/// Stderr lines kept for error messages.
const STDERR_LINES: usize = 20;

pub struct Files {
    pub mcp_config: Option<PathBuf>,
    pub system_prompt: Option<PathBuf>,
}

/// The command line. Values come from a request, but nothing goes through a
/// shell and `CreateRequest::check` refuses values that look like flags.
pub fn args(spec: &SessionSpec, files: &Files) -> Vec<OsString> {
    let mut a: Vec<OsString> = [
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--replay-user-messages",
        // Permission prompts and questions arrive as `can_use_tool` control
        // requests on stdout. What the official SDKs pass.
        "--permission-prompt-tool",
        "stdio",
    ]
    .into_iter()
    .map(Into::into)
    .collect();
    let mut flag = |name: &str, value: &std::ffi::OsStr| {
        a.push(name.into());
        a.push(value.into());
    };
    let r = &spec.request;
    flag(if spec.has_transcript { "--resume" } else { "--session-id" }, spec.cc_session_id.as_ref());
    flag("--model", spec.model().as_ref());
    flag("--effort", spec.effort().as_ref());
    flag("--permission-mode", spec.permission_mode().as_ref());
    flag("--add-dir", r.cwd.as_ref());
    for d in r.add_dirs.iter().filter(|d| **d != r.cwd) {
        flag("--add-dir", d.as_ref());
    }
    for p in &r.plugins {
        let url = p.starts_with("http://") || p.starts_with("https://");
        flag(if url { "--plugin-url" } else { "--plugin-dir" }, p.as_ref());
    }
    if let Some(p) = &files.mcp_config {
        flag("--mcp-config", p.as_os_str());
    }
    if let Some(p) = &files.system_prompt {
        flag("--append-system-prompt-file", p.as_os_str());
    }
    if let Some(agent) = &r.agent {
        flag("--agent", agent.as_ref());
    }
    if !r.slash_commands {
        a.push("--disable-slash-commands".into());
    }
    // Lets `set_permission_mode` switch to bypassPermissions later. Claude
    // Code refuses it for root.
    if !nix::unistd::geteuid().is_root() {
        a.push("--allow-dangerously-skip-permissions".into());
    }
    a
}

/// `grok agent stdio`, with the session's model, effort and permission mode.
pub fn grok_args(spec: &SessionSpec, files: &Files) -> Vec<OsString> {
    let mut a: Vec<OsString> = ["--no-auto-update"].into_iter().map(Into::into).collect();
    let mut flag = |name: &str, value: &std::ffi::OsStr| {
        a.push(name.into());
        a.push(value.into());
    };
    flag("--model", spec.model().as_ref());
    flag("--effort", spec.effort().as_ref());
    flag("--permission-mode", spec.permission_mode().as_ref());
    flag("--cwd", spec.request.cwd.as_ref());
    if matches!(spec.permission_mode(), "bypassPermissions" | "dontAsk") {
        a.push("--always-approve".into());
    }
    if let Some(p) = &files.system_prompt {
        if let Ok(text) = std::fs::read_to_string(p) {
            if !text.trim().is_empty() {
                a.push("--rules".into());
                a.push(text.into());
            }
        }
    }
    a.push("agent".into());
    a.push("stdio".into());
    a
}

pub enum FromClaude {
    Message(Value),
    /// Stdout closed: the process is gone or going.
    Closed,
}

pub struct Process {
    child: Child,
    pub pid: u32,
    stdin: Option<mpsc::UnboundedSender<Vec<u8>>>,
    pub out: mpsc::Receiver<FromClaude>,
    stderr: Arc<Mutex<VecDeque<String>>>,
}

pub struct Exit {
    pub code: Option<i32>,
    pub stderr: String,
}

impl Exit {
    /// The reason in a sentence, e.g. for a failed create.
    pub fn describe(&self) -> String {
        let code = self.code.map(|c| format!("exit code {c}")).unwrap_or_else(|| "killed by a signal".into());
        match self.stderr.trim() {
            "" => format!("the agent exited ({code})"),
            e => format!("the agent exited ({code}): {e}"),
        }
    }
}

impl Process {
    pub fn spawn(claude: &Path, cwd: &str, args: &[OsString]) -> Result<Self> {
        let mut cmd = Command::new(claude);
        cmd.args(args)
            .current_dir(cwd)
            .env("CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Ctrl-C in the client's terminal is the client's to handle.
            .process_group(0)
            .kill_on_drop(true);
        for k in NESTED_ENV {
            cmd.env_remove(k);
        }
        let mut child = cmd.spawn().with_context(|| format!("starting {} in {cwd}", claude.display()))?;
        let pid = child.id().context("claude exited at once")?;

        let mut stdin = child.stdin.take().expect("piped");
        let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(async move {
            while let Some(line) = rx.recv().await {
                if stdin.write_all(&line).await.is_err() || stdin.flush().await.is_err() {
                    break;
                }
            }
        });

        let stdout = child.stdout.take().expect("piped");
        let (otx, out) = mpsc::channel(256);
        tokio::spawn(async move {
            let mut r = BufReader::with_capacity(64 * 1024, stdout);
            let mut line = Vec::new();
            loop {
                line.clear();
                match r.read_until(b'\n', &mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                match serde_json::from_slice(&line) {
                    Ok(v) => {
                        if otx.send(FromClaude::Message(v)).await.is_err() {
                            return;
                        }
                    }
                    Err(_) if line.iter().all(u8::is_ascii_whitespace) => {}
                    Err(e) => tracing::debug!(pid, error = %e, "claude printed a line that is not JSON"),
                }
            }
            let _ = otx.send(FromClaude::Closed).await;
        });

        let stderr = Arc::new(Mutex::new(VecDeque::new()));
        let keep = stderr.clone();
        let err = child.stderr.take().expect("piped");
        tokio::spawn(async move {
            let mut lines = BufReader::new(err).lines();
            while let Ok(Some(l)) = lines.next_line().await {
                tracing::debug!(pid, line = %l, "claude stderr");
                let mut k = keep.lock().unwrap();
                if k.len() == STDERR_LINES {
                    k.pop_front();
                }
                k.push_back(l);
            }
        });

        Ok(Self { child, pid, stdin: Some(tx), out, stderr })
    }

    pub fn write(&self, m: &Value) {
        let mut line = serde_json::to_vec(m).expect("json");
        line.push(b'\n');
        if let Some(tx) = &self.stdin {
            let _ = tx.send(line);
        }
    }

    /// Reap the process after its stdout closed.
    pub async fn exited(mut self) -> Exit {
        self.stdin = None;
        let code = match tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await {
            Ok(Ok(s)) => s.code(),
            _ => {
                let _ = self.child.kill().await;
                None
            }
        };
        // Let the stderr reader finish its last lines.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stderr = self.stderr.lock().unwrap().iter().cloned().collect::<Vec<_>>().join("\n");
        Exit { code, stderr }
    }

    /// Stop the process: SIGTERM lets Claude Code end its running commands;
    /// SIGKILL follows if it does not go.
    pub async fn terminate(mut self) {
        self.stdin = None;
        // Nobody reads the output any more; a full pipe must not keep it alive.
        self.out.close();
        signal(self.pid, nix::sys::signal::Signal::SIGTERM);
        if tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await.is_err() {
            tracing::warn!(pid = self.pid, "claude ignored SIGTERM; killing it");
            let _ = nix::sys::signal::killpg(nix::unistd::Pid::from_raw(self.pid as i32), nix::sys::signal::Signal::SIGKILL);
            let _ = self.child.kill().await;
        }
    }
}

fn signal(pid: u32, sig: nix::sys::signal::Signal) {
    let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), sig);
}

/// Stop a `claude` a previous client left behind. The pid may belong to
/// something else by now, so its command line must name our session.
pub async fn reap_leftover(pid: u32, cc_session_id: &str) {
    reap_if(pid, cc_session_id, false).await;
}

/// Same as [`reap_leftover`], for a Grok Build `agent stdio` process whose
/// command line does not carry the session id.
pub async fn reap_grok_leftover(pid: u32) {
    reap_if(pid, "", true).await;
}

async fn reap_if(pid: u32, cc_session_id: &str, grok: bool) {
    if !is_ours(pid, cc_session_id, grok).await {
        return;
    }
    tracing::warn!(pid, cc_session_id, grok, "stopping an agent process left over from a previous client");
    signal(pid, nix::sys::signal::Signal::SIGTERM);
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if !is_ours(pid, cc_session_id, grok).await {
            return;
        }
    }
    signal(pid, nix::sys::signal::Signal::SIGKILL);
}

async fn is_ours(pid: u32, cc_session_id: &str, grok: bool) -> bool {
    let out = Command::new("ps").args(["-ww", "-o", "args=", "-p", &pid.to_string()]).output().await;
    out.is_ok_and(|o| {
        let args = String::from_utf8_lossy(&o.stdout);
        if grok {
            args.contains("stdio") && (args.contains("agent") || args.contains("fake-grok"))
        } else {
            args.contains(cc_session_id)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use pok_proto::CreateRequest;

    fn strings(spec: &SessionSpec, files: &Files) -> Vec<String> {
        args(spec, files).into_iter().map(|a| a.into_string().unwrap()).collect()
    }

    fn has(a: &[String], pair: [&str; 2]) -> bool {
        a.windows(2).any(|w| w[0] == pair[0] && w[1] == pair[1])
    }

    #[test]
    fn new_and_resumed_command_lines() {
        let mut spec = SessionSpec::new(CreateRequest {
            cwd: "/work dir".into(),
            plugins: vec!["/p/a".into(), "https://x/p.zip".into()],
            add_dirs: vec!["/work dir".into(), "/other".into()],
            agent: Some("lead".into()),
            ..Default::default()
        });
        let files = Files { mcp_config: Some("/s/mcp.json".into()), system_prompt: Some("/s/sp.md".into()) };
        let a = strings(&spec, &files);
        assert_eq!(a[0], "-p");
        let id = spec.cc_session_id.clone();
        for pair in [
            ["--input-format", "stream-json"],
            ["--output-format", "stream-json"],
            ["--permission-prompt-tool", "stdio"],
            ["--session-id", &id],
            ["--model", "fable"],
            ["--effort", "xhigh"],
            ["--permission-mode", "bypassPermissions"],
            ["--add-dir", "/work dir"],
            ["--add-dir", "/other"],
            ["--plugin-dir", "/p/a"],
            ["--plugin-url", "https://x/p.zip"],
            ["--mcp-config", "/s/mcp.json"],
            ["--append-system-prompt-file", "/s/sp.md"],
            ["--agent", "lead"],
        ] {
            assert!(has(&a, pair), "{pair:?} in {a:?}");
        }
        assert_eq!(a.iter().filter(|x| *x == "--add-dir").count(), 2);
        assert!(a.contains(&"--disable-slash-commands".to_string()));

        spec.has_transcript = true;
        spec.request.slash_commands = true;
        let a = strings(&spec, &Files { mcp_config: None, system_prompt: None });
        assert!(has(&a, ["--resume", &id]));
        for absent in ["--session-id", "--mcp-config", "--append-system-prompt-file", "--disable-slash-commands"] {
            assert!(!a.contains(&absent.to_string()), "{absent}");
        }
    }

    #[tokio::test]
    async fn exit_reports_code_and_stderr() {
        let mut p = Process::spawn(Path::new("/bin/sh"), "/", &["-c".into(), "echo '{\"a\":1}'; echo nope; echo broken >&2; exit 3".into()]).unwrap();
        assert!(matches!(p.out.recv().await, Some(FromClaude::Message(m)) if m["a"] == 1));
        assert!(matches!(p.out.recv().await, Some(FromClaude::Closed)));
        let e = p.exited().await;
        assert_eq!(e.code, Some(3));
        assert_eq!(e.describe(), "the agent exited (exit code 3): broken");
    }

    #[tokio::test]
    async fn leftovers_are_only_stopped_when_they_are_ours() {
        let mut other = Command::new("sleep").arg("30").spawn().unwrap();
        reap_leftover(other.id().unwrap(), "some-session").await;
        assert!(other.try_wait().unwrap().is_none(), "an unrelated process was killed");
        other.kill().await.unwrap();

        // `sh -c … <id>`: the id shows up in the arguments.
        let mut ours = Command::new("sh").args(["-c", "sleep 30; true", "some-session"]).spawn().unwrap();
        let pid = ours.id().unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (_, status) = tokio::join!(reap_leftover(pid, "some-session"), ours.wait());
        assert!(!status.unwrap().success());
    }
}
