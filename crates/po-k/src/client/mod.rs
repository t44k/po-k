//! The client: runs Claude Code and Grok Build sessions on this box for one `po-k serve`.
//!
//! It dials out ([`link`]) and waits for commands. Sessions live in
//! `<state>/sessions/<sid>/` and belong to the box: without a server they keep
//! working, and after a restart they can be resumed.

use anyhow::{Context, Result};
use pok_proto::{Command, CreateRequest, HostInfo, ModelInfo, Reply, SessionInfo};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub mod autopilot;
pub mod files;
pub mod grok;
pub mod images;
pub mod link;
pub mod log;
pub mod presets;
pub mod process;
pub mod session;
pub mod spec;
pub mod stream;
pub mod tasks;
pub mod uplink;

use session::{Handle, Shared};
use spec::SessionSpec;
use uplink::Uplink;

/// How long Claude Code may take to answer after it was started.
const START_TIMEOUT: Duration = Duration::from_secs(60);
/// Entries a directory listing returns at most.
const MAX_DIRS: usize = 1000;

#[derive(Debug, Clone)]
pub struct Options {
    /// Name of this box in the fleet.
    pub host: String,
    pub state_dir: PathBuf,
    /// The `claude` executable.
    pub claude: PathBuf,
    /// The `grok` executable.
    pub grok: PathBuf,
}

pub struct Client {
    opts: Options,
    /// Random id of this state directory; tells the server a reconnect from a
    /// second box with the same name.
    pub instance: String,
    pub uplink: Uplink,
    info: Mutex<HostInfo>,
    sessions: Mutex<BTreeMap<String, Entry>>,
    /// Held while the client runs; see [`Client::open`].
    _lock: std::fs::File,
}

struct Entry {
    name: String,
    /// `None` once the session ended and only its log waits to be delivered.
    handle: Option<Handle>,
    shared: Arc<Shared>,
    /// Claude Code answered; until then the session is nobody's business.
    ready: bool,
}

impl Client {
    /// Load the state directory and bring its sessions back (without starting
    /// any process).
    pub fn open(opts: Options) -> Result<Arc<Self>> {
        let sessions_dir = opts.state_dir.join("sessions");
        create_private_dir(&sessions_dir)?;
        let lock = std::fs::File::create(opts.state_dir.join("client.lock")).context("creating client.lock")?;
        if lock.try_lock().is_err() {
            anyhow::bail!("another po-k client is already running with {}", opts.state_dir.display());
        }
        let instance = instance_id(&opts.state_dir)?;
        let home = std::env::var("HOME").unwrap_or_else(|_| "/".into());
        let info = HostInfo {
            host: opts.host.clone(),
            version: crate::version::VERSION.into(),
            os: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
            home,
            auth: api_key_set().then(|| "api_key".into()),
            profiles: presets::list(),
            ..Default::default()
        };
        let client = Arc::new(Self {
            opts,
            instance,
            uplink: Uplink::default(),
            info: Mutex::new(info),
            sessions: Mutex::new(BTreeMap::new()),
            _lock: lock,
        });
        for e in std::fs::read_dir(&sessions_dir).with_context(|| format!("reading {}", sessions_dir.display()))?.flatten() {
            if let Err(e) = client.load(&e.path()) {
                tracing::warn!(error = %format!("{e:#}"), "skipping a session directory");
            }
        }
        Ok(client)
    }

    fn load(&self, dir: &Path) -> Result<()> {
        let spec = SessionSpec::load(dir)?;
        let ended = spec.ended_at.is_some();
        let sid = spec.session_id.clone();
        let name = spec.name.clone();
        tracing::info!(%sid, %name, ended, "session found on disk");
        let (handle, shared) = if ended {
            let log = log::EventLog::open(&dir.join("events.jsonl"))?;
            (None, Arc::new(Shared { info: Mutex::new(spec.info(0)), log: Mutex::new(log), dir: dir.into() }))
        } else {
            let h = session::open(spec, dir.into(), self.opts.claude.clone(), self.opts.grok.clone(), self.uplink.clone())?;
            let shared = h.shared.clone();
            (Some(h), shared)
        };
        self.sessions.lock().unwrap().insert(sid, Entry { name, handle, shared, ready: true });
        Ok(())
    }

    pub fn info(&self) -> HostInfo {
        let mut i = self.info.lock().unwrap();
        i.profiles = presets::list();
        i.clone()
    }

    /// Every session the server should know about.
    pub fn sessions(&self) -> Vec<SessionInfo> {
        self.sessions.lock().unwrap().values().filter(|e| e.ready).map(|e| e.shared.info()).collect()
    }

    pub fn shared(&self, sid: &str) -> Option<Arc<Shared>> {
        self.sessions.lock().unwrap().get(sid).filter(|e| e.ready).map(|e| e.shared.clone())
    }

    /// Ask Claude Code and Grok Build for version, models and login, without a prompt.
    pub async fn probe(&self) {
        let claude = probe(&self.opts.claude).await;
        {
            let mut i = self.info.lock().unwrap();
            match claude {
                Ok(v) => {
                    i.claude_version = v.get("claude_code_version").and_then(Value::as_str).map(str::to_string);
                    i.models = models(&v);
                    i.claude_error = None;
                    if !api_key_set() {
                        // Only the kind of login; never who it belongs to.
                        i.auth = v["account"].get("subscriptionType").and_then(Value::as_str).map(str::to_string);
                    }
                    tracing::info!(version = i.claude_version, auth = i.auth, "Claude Code is ready");
                }
                Err(e) => {
                    let e = format!("{e:#}");
                    tracing::error!(error = %e, "Claude Code cannot be used on this box");
                    i.claude_error = Some(e);
                }
            }
        }
        match probe_grok(&self.opts.grok).await {
            Ok(v) => {
                let mut i = self.info.lock().unwrap();
                i.grok_version = grok::version_from_init(&v).or_else(|| v.get("version").and_then(Value::as_str).map(str::to_string));
                i.grok_models = grok::models_from_init(&v);
                i.grok_error = None;
                i.grok_auth = Some(if std::env::var("XAI_API_KEY").is_ok_and(|k| !k.is_empty()) { "api_key" } else { "login" }.into());
                tracing::info!(version = i.grok_version, "Grok Build is ready");
            }
            Err(e) => {
                let e = format!("{e:#}");
                tracing::error!(error = %e, "Grok Build cannot be used on this box");
                self.info.lock().unwrap().grok_error = Some(e);
            }
        }
        self.uplink.host();
    }

    /// Run a command. Commands for one session are queued before this returns,
    /// so they run in the order they came in.
    pub fn execute(self: &Arc<Self>, cmd: Command) -> impl std::future::Future<Output = Reply> + Send + 'static {
        let me = self.clone();
        let routed = cmd.sid().map(|sid| {
            let sid = sid.to_string();
            let handle = self.sessions.lock().unwrap().get(&sid).filter(|e| e.ready).map(|e| e.handle.clone());
            let delete = matches!(cmd, Command::Delete { .. });
            let answer = match handle {
                None => Err(Reply::error(404, format!("session {sid} is unknown on {}", self.opts.host))),
                Some(None) => Err(Reply::error(404, format!("session {sid} has ended"))),
                Some(Some(h)) => Ok(h.command(cmd.clone())),
            };
            (sid, delete, answer)
        });
        async move {
            match routed {
                Some((_, _, Err(reply))) => reply,
                Some((sid, delete, Ok(answer))) => {
                    let reply = answer.await;
                    if delete && reply.is_ok() {
                        if let Some(e) = me.sessions.lock().unwrap().get_mut(&sid) {
                            e.handle = None;
                        }
                    }
                    reply
                }
                None => match cmd {
                    Command::Create { request } => me.create(*request).await,
                    Command::ListDir { path } => list_dir(&path),
                    _ => Reply::error(500, "unroutable command"),
                },
            }
        }
    }

    async fn create(self: &Arc<Self>, mut req: CreateRequest) -> Reply {
        if let Some(name) = req.profile.clone().filter(|n| !n.is_empty()) {
            match presets::load(&name) {
                Err(e) => return Reply::error(400, format!("{e:#}")),
                Ok(None) => return Reply::error(400, format!("profile {name:?} does not exist on {}", self.opts.host)),
                Ok(Some(l)) => presets::apply(&l.preset, &mut req),
            }
        }
        if let Err(e) = req.check() {
            return Reply::error(400, e);
        }
        if let Some(p) = req.plugins.iter().find(|p| p.starts_with('/') && !Path::new(p).exists()) {
            return Reply::error(400, format!("plugin {p:?} does not exist on {}", self.opts.host));
        }
        if let Err(e) = std::fs::create_dir_all(&req.cwd) {
            return Reply::error(400, format!("cwd {:?}: {e}", req.cwd));
        }
        let prompt = req.prompt.take().unwrap_or_default();
        let files = std::mem::take(&mut req.files);
        let spec = SessionSpec::new(req);
        let (sid, name) = (spec.session_id.clone(), spec.name.clone());
        let dir = self.opts.state_dir.join("sessions").join(&sid);

        let handle = {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some((sid, _)) = sessions.iter().find(|(_, e)| e.handle.is_some() && e.name == name) {
                let error = format!("a session named {name} is already running on {}", self.opts.host);
                return Reply { status: 409, body: json!({ "error": error, "session_id": sid }) };
            }
            let opened = create_private_dir(&dir)
                .and_then(|_| spec.save(&dir))
                .and_then(|_| session::open(spec, dir.clone(), self.opts.claude.clone(), self.opts.grok.clone(), self.uplink.clone()));
            let handle = match opened {
                Ok(h) => h,
                Err(e) => return Reply::error(500, format!("{e:#}")),
            };
            let entry = Entry { name, handle: Some(handle.clone()), shared: handle.shared.clone(), ready: false };
            sessions.insert(sid.clone(), entry);
            handle
        };

        let started = tokio::time::timeout(START_TIMEOUT, handle.start())
            .await
            .unwrap_or_else(|_| Reply::error(504, format!("the agent did not answer within {} s", START_TIMEOUT.as_secs())));
        if !started.is_ok() {
            handle.shutdown().await;
            self.sessions.lock().unwrap().remove(&sid);
            let _ = std::fs::remove_dir_all(&dir);
            return started;
        }
        if let Some(e) = self.sessions.lock().unwrap().get_mut(&sid) {
            e.ready = true;
        }
        self.uplink.session(&sid);
        self.uplink.events(&sid);
        let mut cursor = None;
        if !prompt.trim().is_empty() || !files.is_empty() {
            let sent = handle.command(Command::Send { sid: sid.clone(), text: prompt, files }).await;
            if !sent.is_ok() {
                return sent;
            }
            cursor = sent.body.get("cursor").cloned();
        }
        let mut body = serde_json::to_value(handle.shared.info()).unwrap_or_default();
        body["cursor"] = cursor.unwrap_or_else(|| body["last_seq"].clone());
        body["host"] = json!(self.opts.host);
        Reply { status: 201, body }
    }

    /// The server has everything up to `seq`. Ended sessions are kept only
    /// until then.
    pub fn acked(&self, sid: &str, seq: i64) {
        let mut sessions = self.sessions.lock().unwrap();
        let done = sessions.get(sid).is_some_and(|e| e.handle.is_none() && e.shared.info().last_seq <= seq);
        if done {
            if let Some(e) = sessions.remove(sid) {
                if let Err(e) = std::fs::remove_dir_all(&e.shared.dir) {
                    tracing::warn!(sid, error = %e, "cannot remove the directory of an ended session");
                }
            }
        }
    }

    /// Stop every agent process; the sessions stay on disk.
    pub async fn shutdown(&self) {
        let handles: Vec<Handle> = self.sessions.lock().unwrap().values().filter_map(|e| e.handle.clone()).collect();
        futures::future::join_all(handles.iter().map(Handle::shutdown)).await;
    }
}

fn api_key_set() -> bool {
    std::env::var("ANTHROPIC_API_KEY").is_ok_and(|v| !v.is_empty())
}

fn create_private_dir(dir: &Path) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new().recursive(true).mode(0o700).create(dir).with_context(|| format!("creating {}", dir.display()))
}

fn instance_id(state_dir: &Path) -> Result<String> {
    let p = state_dir.join("instance");
    if let Ok(id) = std::fs::read_to_string(&p) {
        if !id.trim().is_empty() {
            return Ok(id.trim().to_string());
        }
    }
    let id = uuid::Uuid::new_v4().to_string();
    std::fs::write(&p, &id).with_context(|| format!("writing {}", p.display()))?;
    Ok(id)
}

async fn probe(claude: &Path) -> Result<Value> {
    use process::{FromClaude, Process};
    let args = ["-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--no-session-persistence"];
    let mut p = Process::spawn(claude, "/", &args.map(Into::into))?;
    p.write(&json!({ "type": "control_request", "request_id": "probe", "request": { "subtype": "initialize", "hooks": null } }));
    let answer = tokio::time::timeout(START_TIMEOUT, async {
        loop {
            match p.out.recv().await {
                Some(FromClaude::Message(m)) if m["type"] == "control_response" => return Some(m),
                Some(FromClaude::Message(_)) => {}
                _ => return None,
            }
        }
    })
    .await;
    match answer {
        Err(_) => {
            p.terminate().await;
            anyhow::bail!("claude did not answer within {} s", START_TIMEOUT.as_secs())
        }
        Ok(None) => anyhow::bail!("{}", p.exited().await.describe()),
        Ok(Some(m)) => {
            p.terminate().await;
            match m["response"]["subtype"].as_str() {
                Some("success") => Ok(m["response"]["response"].clone()),
                _ => anyhow::bail!("{}", m["response"]["error"].as_str().unwrap_or("claude refused to initialize")),
            }
        }
    }
}

async fn probe_grok(grok: &Path) -> Result<Value> {
    use process::{FromClaude, Process};
    let args = ["--no-auto-update", "agent", "stdio"].map(Into::into);
    let mut p = Process::spawn(grok, "/", &args)?;
    p.write(&grok::request(1, "initialize", grok::initialize_params()));
    let answer = tokio::time::timeout(START_TIMEOUT, async {
        loop {
            match p.out.recv().await {
                Some(FromClaude::Message(m)) if m.get("id") == Some(&json!(1)) => return Some(m),
                Some(FromClaude::Message(_)) => {}
                _ => return None,
            }
        }
    })
    .await;
    match answer {
        Err(_) => {
            p.terminate().await;
            anyhow::bail!("grok did not answer within {} s", START_TIMEOUT.as_secs())
        }
        Ok(None) => anyhow::bail!("{}", p.exited().await.describe()),
        Ok(Some(m)) => {
            if let Some(e) = grok::rpc_error(&m) {
                p.terminate().await;
                anyhow::bail!("{e}");
            }
            let mut init = m.get("result").cloned().unwrap_or(json!({}));
            if let Some(method) = grok::auth_method(&init) {
                p.write(&grok::request(2, "authenticate", json!({ "methodId": method, "_meta": { "headless": true } })));
                let auth = tokio::time::timeout(START_TIMEOUT, async {
                    loop {
                        match p.out.recv().await {
                            Some(FromClaude::Message(m)) if m.get("id") == Some(&json!(2)) => return Some(m),
                            Some(FromClaude::Message(_)) => {}
                            _ => return None,
                        }
                    }
                })
                .await;
                match auth {
                    Ok(Some(a)) if grok::rpc_error(&a).is_none() => {}
                    Ok(Some(a)) => {
                        p.terminate().await;
                        anyhow::bail!("{}", grok::rpc_error(&a).unwrap_or_else(|| "grok refused to authenticate".into()));
                    }
                    _ => {
                        p.terminate().await;
                        anyhow::bail!("grok did not authenticate");
                    }
                }
            }
            p.terminate().await;
            if init.get("models").is_none() && init.pointer("/_meta/models").is_none() {
                init["models"] = json!([{ "id": pok_proto::DEFAULT_GROK_MODEL, "name": "Grok 4.7" }]);
            }
            Ok(init)
        }
    }
}

fn models(v: &Value) -> Vec<ModelInfo> {
    let text = |m: &Value, k: &str| m.get(k).and_then(Value::as_str).unwrap_or_default().to_string();
    v.get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|m| ModelInfo {
            value: text(m, "value"),
            name: text(m, "displayName"),
            description: text(m, "description"),
            efforts: m
                .get("supportedEffortLevels")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
                .unwrap_or_default(),
        })
        .collect()
}

/// Sub-directories of `path`, `~` allowed.
fn list_dir(path: &str) -> Reply {
    let path = crate::config::expand_path(if path.is_empty() || path == "~" { "~/" } else { path });
    if !path.is_absolute() {
        return Reply::error(400, "path must be absolute or start with ~/");
    }
    let entries = match std::fs::read_dir(&path) {
        Ok(e) => e,
        Err(e) => return Reply::error(404, format!("{}: {e}", path.display())),
    };
    let mut dirs: Vec<String> = entries
        .flatten()
        .filter(|e| e.path().is_dir())
        .filter_map(|e| e.file_name().into_string().ok())
        .collect();
    dirs.sort_by_key(|d| (d.starts_with('.'), d.to_lowercase()));
    let truncated = dirs.len() > MAX_DIRS;
    dirs.truncate(MAX_DIRS);
    Reply::ok(json!({ "path": path, "parent": path.parent(), "dirs": dirs, "truncated": truncated }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_directories_only_hidden_last() {
        let d = tempfile::tempdir().unwrap();
        for n in [".git", "src", "Docs"] {
            std::fs::create_dir(d.path().join(n)).unwrap();
        }
        std::fs::write(d.path().join("file"), "").unwrap();
        let r = list_dir(d.path().to_str().unwrap());
        assert_eq!(r.body["dirs"], json!(["Docs", "src", ".git"]));
        assert_eq!(list_dir("relative").status, 400);
        assert_eq!(list_dir("/definitely/not/here").status, 404);
    }

    #[tokio::test]
    async fn one_client_per_state_dir_and_a_stable_instance() {
        let d = tempfile::tempdir().unwrap();
        let opts = Options { host: "a".into(), state_dir: d.path().into(), claude: "/nonexistent".into(), grok: "/nonexistent".into() };
        let a = Client::open(opts.clone()).unwrap();
        assert!(Client::open(opts.clone()).is_err_and(|e| e.to_string().contains("already running")));
        let id = a.instance.clone();
        drop(a);
        let b = Client::open(opts).unwrap();
        assert_eq!(b.instance, id);
        b.probe().await;
        assert!(b.info().claude_error.unwrap().contains("/nonexistent"));
        assert!(b.info().grok_error.unwrap().contains("/nonexistent"));
        let r = b.execute(Command::Send { sid: "x".into(), text: "hi".into(), files: vec![] }).await;
        assert_eq!(r.status, 404);
        let cwd = d.path().join("work").display().to_string();
        let r = b.execute(Command::Create { request: Box::new(CreateRequest { cwd, ..Default::default() }) }).await;
        assert_eq!(r.status, 500, "{:?}", r.body);
        assert!(b.sessions().is_empty());
        assert_eq!(std::fs::read_dir(d.path().join("sessions")).unwrap().count(), 0, "a failed create leaves nothing behind");
    }
}
