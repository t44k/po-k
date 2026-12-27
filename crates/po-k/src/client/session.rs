//! One session: an actor that owns the `claude` process, the event log and
//! everything waiting for an answer.
//!
//! All state changes happen in [`Actor::run`]'s loop, so there is nothing to
//! lock and events are numbered in the order things happened.

use anyhow::Result;
use pok_proto::{kinds, Answer, Attachment, Command, Reply, SessionInfo};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::autopilot::Decision;
use super::grok::{self, Projector as GrokProjector};
use super::log::EventLog;
use super::process::{self, FromClaude, Process};
use super::spec::SessionSpec;
use super::stream::{self, Out, Projector, TurnSummary};
use super::uplink::Uplink;
use super::{files, images, tasks};
use std::collections::VecDeque;
use crate::util::now_epoch;

pub type ReplyTx = oneshot::Sender<Reply>;

/// What the rest of the client sees of a session.
#[derive(Clone)]
pub struct Handle {
    tx: mpsc::UnboundedSender<Msg>,
    pub shared: Arc<Shared>,
}

pub struct Shared {
    pub info: Mutex<SessionInfo>,
    pub log: Mutex<EventLog>,
    pub dir: PathBuf,
}

impl Shared {
    pub fn info(&self) -> SessionInfo {
        let mut i = self.info.lock().unwrap().clone();
        i.last_seq = self.log.lock().unwrap().last_seq();
        i
    }
}

enum Msg {
    Command(Command, ReplyTx),
    /// Start the first process; the reply is the create's.
    Start(ReplyTx),
    /// The client is going away: stop Claude, keep the session.
    Shutdown(oneshot::Sender<()>),
}

impl Handle {
    /// Queue a command. It is in the session's mailbox when this returns, so
    /// commands run in the order of these calls; the future is the answer.
    pub fn command(&self, cmd: Command) -> impl std::future::Future<Output = Reply> + Send + 'static {
        self.ask(|tx| Msg::Command(cmd, tx))
    }

    pub fn start(&self) -> impl std::future::Future<Output = Reply> + Send + 'static {
        self.ask(Msg::Start)
    }

    fn ask(&self, msg: impl FnOnce(ReplyTx) -> Msg) -> impl std::future::Future<Output = Reply> + Send + 'static {
        let (tx, rx) = oneshot::channel();
        let sent = self.tx.send(msg(tx)).is_ok();
        async move {
            match sent {
                false => Reply::error(404, "session has ended"),
                true => rx.await.unwrap_or_else(|_| Reply::error(500, "session went away")),
            }
        }
    }

    pub async fn shutdown(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Msg::Shutdown(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}

/// An open permission request or question.
struct Pending {
    input: Value,
    suggestions: Value,
    question: bool,
    deadline: Option<Instant>,
}

/// What to do when Claude answers one of our control requests.
enum Control {
    Initialize(Option<ReplyTx>),
    Interrupt(ReplyTx),
    SetModel(String, ReplyTx),
    SetMode(String, ReplyTx),
}

struct Queued {
    text: String,
    files: Vec<files::Saved>,
    source: Option<String>,
}

struct Actor {
    spec: SessionSpec,
    shared: Arc<Shared>,
    uplink: Uplink,
    claude: PathBuf,
    grok: PathBuf,
    proc: Option<Process>,
    proj: Projector,
    gproj: GrokProjector,
    pending: HashMap<String, Pending>,
    controls: HashMap<String, Control>,
    /// Autopilot's next prompt and when to send it.
    next_round: Option<(Instant, String)>,
    rpc: u64,
    prompt_rpc: Option<u64>,
    grok_queue: VecDeque<Queued>,
    /// po-k request id → JSON-RPC id of `session/request_permission`.
    grok_perm: HashMap<String, Value>,
    grok_perm_params: HashMap<String, Value>,
}

/// Wrap a session directory into a running actor. `spec` was just created or
/// loaded from disk.
pub fn open(spec: SessionSpec, dir: PathBuf, claude: PathBuf, grok: PathBuf, uplink: Uplink) -> Result<Handle> {
    let log = EventLog::open(&dir.join("events.jsonl"))?;
    let shared = Arc::new(Shared { info: Mutex::new(spec.info(0)), log: Mutex::new(log), dir });
    let (tx, rx) = mpsc::unbounded_channel();
    let actor = Actor {
        spec,
        shared: shared.clone(),
        uplink,
        claude,
        grok,
        proc: None,
        proj: Projector::default(),
        gproj: GrokProjector::default(),
        pending: HashMap::new(),
        controls: HashMap::new(),
        next_round: None,
        rpc: 0,
        prompt_rpc: None,
        grok_queue: VecDeque::new(),
        grok_perm: HashMap::new(),
        grok_perm_params: HashMap::new(),
    };
    tokio::spawn(actor.run(rx));
    Ok(Handle { tx, shared })
}

impl Actor {
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Msg>) {
        self.recover().await;
        loop {
            let deadline = self.deadline();
            tokio::select! {
                msg = rx.recv() => match msg {
                    None => break,
                    Some(Msg::Start(reply)) => self.start(Some(reply)).await,
                    Some(Msg::Command(Command::Delete { .. }, reply)) => {
                        self.delete().await;
                        let _ = reply.send(Reply::ok(json!({ "ok": true, "session_id": self.spec.session_id })));
                        return;
                    }
                    Some(Msg::Command(cmd, reply)) => self.command(cmd, reply).await,
                    Some(Msg::Shutdown(done)) => {
                        self.shutdown().await;
                        let _ = done.send(());
                        return;
                    }
                },
                m = next_output(&mut self.proc) => match m {
                    FromClaude::Message(m) => self.message(&m).await,
                    FromClaude::Closed => self.closed().await,
                },
                _ = sleep_until(deadline) => self.timers().await,
            }
        }
    }

    // ---- bookkeeping ----

    fn record(&mut self, kind: &str, payload: Value) -> i64 {
        let seq = self.shared.log.lock().unwrap().append(kind, payload);
        let seq = seq.unwrap_or_else(|e| {
            tracing::error!(sid = %self.spec.session_id, error = %format!("{e:#}"), "cannot write the event log");
            0
        });
        self.uplink.events(&self.spec.session_id);
        seq
    }

    /// Persist the spec and publish what others see of it.
    fn publish(&mut self) {
        self.spec.pid = self.proc.as_ref().map(|p| p.pid);
        if let Err(e) = self.spec.save(&self.shared.dir) {
            tracing::error!(sid = %self.spec.session_id, error = %format!("{e:#}"), "cannot save the session");
        }
        let info = self.spec.info(0);
        let mut cur = self.shared.info.lock().unwrap();
        if *cur != info {
            *cur = info;
            drop(cur);
            self.uplink.session(&self.spec.session_id);
        }
    }

    // ---- process ----

    /// After a client restart: clean up what the previous one left.
    async fn recover(&mut self) {
        if let Some(pid) = self.spec.pid.take() {
            if self.spec.is_grok() {
                process::reap_grok_leftover(pid).await;
            } else {
                process::reap_leftover(pid, &self.spec.cc_session_id).await;
            }
        }
        tasks::all_stopped(&mut self.spec.tasks);
        let (was_busy, open) = {
            let log = self.shared.log.lock().unwrap();
            (log.status().in_turn(), log.status().open_requests())
        };
        self.cancelled(open);
        let autopilot = self.spec.request.autopilot.clone().zip(self.spec.autopilot.clone()).filter(|(_, r)| r.active());
        if let Some((cfg, run)) = autopilot {
            // Nobody watches an autopilot run; it carries on by itself.
            let prompt = run.prompt(&cfg, now_epoch());
            self.next_round = Some((Instant::now() + Duration::from_secs(cfg.pause_secs), prompt));
        } else if was_busy {
            self.record(kinds::TURN_INTERRUPTED, json!({ "reason": "the po-k client was restarted during this turn" }));
        }
        self.publish();
    }

    /// Make sure a process runs. `reply` is answered once the agent is up.
    async fn start(&mut self, reply: Option<ReplyTx>) {
        if self.spec.is_grok() {
            self.start_grok(reply).await;
            return;
        }
        let spawned = self.spec.write_files(&self.shared.dir).and_then(|files| {
            let args = process::args(&self.spec, &files);
            Process::spawn(&self.claude, &self.spec.request.cwd, &args)
        });
        match spawned {
            Err(e) => {
                let error = format!("{e:#}");
                tracing::warn!(sid = %self.spec.session_id, %error, "cannot start claude");
                if let Some(r) = reply {
                    let _ = r.send(Reply::error(500, error));
                }
            }
            Ok(p) => {
                tracing::info!(sid = %self.spec.session_id, pid = p.pid, cwd = %self.spec.request.cwd, resume = self.spec.has_transcript, "claude started");
                self.proc = Some(p);
                self.proj = Projector::default();
                self.control(json!({ "subtype": "initialize", "hooks": null }), Control::Initialize(reply));
                self.publish();
            }
        }
    }

    async fn start_grok(&mut self, reply: Option<ReplyTx>) {
        let files = match self.spec.write_files(&self.shared.dir) {
            Ok(f) => f,
            Err(e) => {
                if let Some(r) = reply {
                    let _ = r.send(Reply::error(500, format!("{e:#}")));
                }
                return;
            }
        };
        let args = process::grok_args(&self.spec, &files);
        match Process::spawn(&self.grok, &self.spec.request.cwd, &args) {
            Err(e) => {
                let error = format!("{e:#}");
                tracing::warn!(sid = %self.spec.session_id, %error, "cannot start grok");
                if let Some(r) = reply {
                    let _ = r.send(Reply::error(500, error));
                }
            }
            Ok(p) => {
                tracing::info!(sid = %self.spec.session_id, pid = p.pid, cwd = %self.spec.request.cwd, resume = self.spec.has_transcript, "grok started");
                self.proc = Some(p);
                self.gproj = GrokProjector::default();
                self.rpc = 0;
                self.prompt_rpc = None;
                match self.handshake_grok().await {
                    Ok(init) => {
                        let first = self.shared.log.lock().unwrap().last_seq() == 0;
                        let i = self.spec.info(0);
                        let mut p = json!({
                            "name": i.name, "cwd": i.cwd, "model": i.model, "effort": i.effort,
                            "permission_mode": i.permission_mode, "cc_session_id": i.cc_session_id,
                            "backend": "grok", "grok_version": grok::version_from_init(&init),
                        });
                        if first {
                            p["plugins"] = json!(i.plugins);
                            p["mcp_servers"] = json!(i.mcp_servers);
                            p["agent"] = json!(i.agent);
                            p["profile"] = json!(i.profile);
                        }
                        self.record(if first { kinds::CC_STARTED } else { kinds::CC_RECOVERED }, p);
                        if let Some(Out::Event(kind, payload)) = self.gproj.init_event(&self.spec.cc_session_id, self.spec.model(), self.spec.permission_mode(), &init) {
                            self.record(kind, payload);
                        }
                        self.publish();
                        if let Some(r) = reply {
                            let _ = r.send(Reply { status: 201, body: serde_json::to_value(self.info_now()).unwrap_or_default() });
                        }
                    }
                    Err(e) => {
                        self.stop_process().await;
                        if let Some(r) = reply {
                            let _ = r.send(Reply::error(500, format!("grok refused to start: {e}")));
                        }
                    }
                }
            }
        }
    }

    async fn handshake_grok(&mut self) -> Result<Value, String> {
        let init = self.rpc_grok("initialize", grok::initialize_params()).await?;
        if let Some(method) = grok::auth_method(&init) {
            self.rpc_grok("authenticate", json!({ "methodId": method, "_meta": { "headless": true } })).await?;
        }
        let load = self.spec.has_transcript && init.get("agentCapabilities").and_then(|c| c.get("loadSession")).and_then(Value::as_bool) == Some(true);
        let resume = self.spec.has_transcript && init.pointer("/agentCapabilities/sessionCapabilities/resume").is_some();
        let result = if load {
            self.gproj.loading = true;
            let r = self.rpc_grok("session/load", grok::session_params(&self.spec.request, Some(&self.spec.cc_session_id))).await;
            self.gproj.loading = false;
            r?
        } else if resume {
            self.rpc_grok("session/resume", grok::session_params(&self.spec.request, Some(&self.spec.cc_session_id))).await?
        } else if self.spec.has_transcript {
            return Err("this Grok Build cannot resume a session".into());
        } else {
            self.rpc_grok("session/new", grok::session_params(&self.spec.request, None)).await?
        };
        if let Some(id) = result.get("sessionId").and_then(Value::as_str) {
            self.spec.cc_session_id = id.to_string();
        }
        Ok(init)
    }

    async fn rpc_grok(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.rpc += 1;
        let id = self.rpc;
        if let Some(p) = &self.proc {
            p.write(&grok::request(id, method, params));
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if Instant::now() > deadline {
                return Err(format!("{method} timed out"));
            }
            let msg = match &mut self.proc {
                Some(p) => match tokio::time::timeout(Duration::from_secs(60), p.out.recv()).await {
                    Ok(Some(FromClaude::Message(m))) => m,
                    Ok(Some(FromClaude::Closed)) | Ok(None) => return Err("grok exited during startup".into()),
                    Err(_) => return Err(format!("{method} timed out")),
                },
                None => return Err("grok is not running".into()),
            };
            if grok::rpc_id(&msg).as_deref() == Some(&id.to_string()) && msg.get("method").is_none() {
                if let Some(e) = grok::rpc_error(&msg) {
                    return Err(e);
                }
                return Ok(msg.get("result").cloned().unwrap_or(json!({})));
            }
            self.grok_message(&msg).await;
        }
    }

    fn next_rpc(&mut self) -> u64 {
        self.rpc += 1;
        self.rpc
    }

    fn control(&mut self, request: Value, then: Control) {
        let id = format!("pok-{}", uuid::Uuid::new_v4().simple());
        if let Some(p) = &self.proc {
            p.write(&json!({ "type": "control_request", "request_id": id, "request": request }));
            self.controls.insert(id, then);
        }
    }

    /// Stop the process on purpose. The session stays.
    async fn stop_process(&mut self) {
        if let Some(p) = self.proc.take() {
            p.terminate().await;
        }
        tasks::all_stopped(&mut self.spec.tasks);
        self.fail_waiting("the agent was stopped");
        self.cancel_pending();
    }

    /// Close requests nobody can answer any more.
    fn cancel_pending(&mut self) {
        let open = self.pending.drain().map(|(id, _)| id).collect();
        self.cancelled(open);
    }

    fn cancelled(&mut self, ids: Vec<String>) {
        for id in ids {
            self.record(kinds::PERMISSION_DECISION, json!({ "request_id": id, "behavior": "cancelled" }));
        }
    }

    fn fail_waiting(&mut self, why: &str) {
        for (_, c) in self.controls.drain() {
            let reply = match c {
                Control::Initialize(r) => r,
                Control::Interrupt(r) | Control::SetModel(_, r) | Control::SetMode(_, r) => Some(r),
            };
            if let Some(r) = reply {
                let _ = r.send(Reply::error(500, why));
            }
        }
    }

    /// Stdout closed without us asking for it.
    async fn closed(&mut self) {
        let Some(p) = self.proc.take() else { return };
        let exit = p.exited().await;
        let why = exit.describe();
        tracing::warn!(sid = %self.spec.session_id, %why, "the agent is gone");
        let busy = if self.spec.is_grok() { self.gproj.busy() || self.prompt_rpc.is_some() } else { self.proj.busy() };
        let undelivered = self.proj.undelivered();
        self.proj = Projector::default();
        self.gproj = GrokProjector::default();
        self.prompt_rpc = None;
        tasks::all_stopped(&mut self.spec.tasks);
        self.cancel_pending();
        self.fail_waiting(&why);
        // The previous client died between Claude taking the first prompt and
        // po-k noting it: the next process has to resume.
        if exit.stderr.contains("already in use") {
            self.spec.has_transcript = true;
        }
        self.record(kinds::CC_STOPPED, json!({ "exit_code": exit.code, "stderr": exit.stderr }));
        if busy {
            let mut p = json!({ "reason": why });
            if !undelivered.is_empty() {
                p["undelivered"] = json!(undelivered);
            }
            self.end_autopilot("agent_exited");
            self.record(kinds::TURN_INTERRUPTED, p);
        }
        self.publish();
    }

    async fn shutdown(&mut self) {
        // The log ends inside the turn this cuts off, which is how the next
        // client knows to report it (or, on autopilot, to carry on).
        if let Some(p) = self.proc.take() {
            p.terminate().await;
        }
        self.spec.pid = None;
        let _ = self.spec.save(&self.shared.dir);
    }

    async fn delete(&mut self) {
        self.stop_process().await;
        self.proj = Projector::default();
        self.record(kinds::CC_EXITED, json!({}));
        self.spec.ended_at = Some(crate::util::now_iso());
        self.publish();
    }

    // ---- output ----

    async fn message(&mut self, m: &Value) {
        if self.spec.is_grok() {
            self.grok_message(m).await;
            return;
        }
        let mut publish = tasks::follow(&mut self.spec.tasks, m);
        for out in self.proj.on_message(m) {
            match out {
                Out::Delta(d) => self.uplink.delta(&self.spec.session_id, d),
                Out::Event(kind, p) => {
                    let dir = &self.shared.dir;
                    let p = stream::pictures(p, &mut |bytes| images::keep(dir, bytes));
                    match kind {
                        kinds::USER_PROMPT if !self.spec.has_transcript => {
                            self.spec.has_transcript = true;
                            publish = true;
                        }
                        kinds::TURN_START => publish = true,
                        _ => {}
                    }
                    self.record(kind, p);
                }
                Out::Request { id, input, suggestions, question } => {
                    let deadline = self.spec.request.permission_timeout_secs.map(|s| Instant::now() + Duration::from_secs(s));
                    self.pending.insert(id, Pending { input, suggestions, question, deadline });
                }
                Out::Cancelled(id) => {
                    self.pending.remove(&id);
                }
                Out::Control { id, result } => {
                    if let Some(c) = self.controls.remove(&id) {
                        self.control_done(c, result);
                        publish = true;
                    }
                }
                Out::Idle(turn) => {
                    self.cancel_pending();
                    self.idle(turn);
                    publish = true;
                }
            }
        }
        if publish {
            self.publish();
        }
    }

    async fn grok_message(&mut self, m: &Value) {
        if m.get("method").and_then(Value::as_str) == Some("session/update") {
            let update = &m["params"]["update"];
            let outs = self.gproj.on_update(update);
            self.apply_grok(outs);
            return;
        }
        if m.get("method").and_then(Value::as_str) == Some("session/request_permission") {
            let id = grok::rpc_id(m).unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            self.grok_perm.insert(id.clone(), m.get("id").cloned().unwrap_or(Value::Null));
            self.grok_perm_params.insert(id.clone(), m.get("params").cloned().unwrap_or(json!({})));
            let outs = self.gproj.on_permission(&id, &m["params"]);
            self.apply_grok(outs);
            self.publish();
            return;
        }
        if m.get("method").is_some() && m.get("id").is_some() {
            // File, terminal or elicitation: we did not advertise those.
            if let Some(p) = &self.proc {
                p.write(&grok::error(m.get("id").unwrap_or(&Value::Null), -32601, "po-k does not provide this"));
            }
            return;
        }
        if let Some(id) = grok::rpc_id(m).and_then(|s| s.parse::<u64>().ok()) {
            if self.prompt_rpc == Some(id) {
                self.prompt_rpc = None;
                let finished = match grok::rpc_error(m) {
                    Some(e) => self.gproj.finish_turn(Err(&e)),
                    None => self.gproj.finish_turn(Ok(m.get("result").unwrap_or(&Value::Null))),
                };
                self.apply_grok(finished);
                if let Some(next) = self.grok_queue.pop_front() {
                    let _ = self.send_grok_now(&next.text, &next.files, next.source.as_deref());
                }
                self.publish();
            }
        }
    }

    fn apply_grok(&mut self, outs: Vec<Out>) {
        for out in outs {
            match out {
                Out::Delta(d) => self.uplink.delta(&self.spec.session_id, d),
                Out::Event(kind, p) => {
                    let dir = &self.shared.dir;
                    let p = stream::pictures(p, &mut |bytes| images::keep(dir, bytes));
                    if kind == kinds::USER_PROMPT && !self.spec.has_transcript {
                        self.spec.has_transcript = true;
                    }
                    self.record(kind, p);
                }
                Out::Request { id, input, suggestions, question } => {
                    let deadline = self.spec.request.permission_timeout_secs.map(|s| Instant::now() + Duration::from_secs(s));
                    self.pending.insert(id, Pending { input, suggestions, question, deadline });
                }
                Out::Cancelled(id) => {
                    self.pending.remove(&id);
                }
                Out::Control { .. } => {}
                Out::Idle(turn) => {
                    self.cancel_pending();
                    self.idle(turn);
                }
            }
        }
    }

    fn control_done(&mut self, c: Control, result: Result<Value, String>) {
        let respond = |reply: ReplyTx, result: Result<Value, String>| {
            let _ = reply.send(match result {
                Ok(body) => Reply::ok(body),
                Err(e) => Reply::error(400, e),
            });
        };
        match (c, result) {
            (Control::Initialize(reply), Ok(v)) => {
                let first = self.shared.log.lock().unwrap().last_seq() == 0;
                let i = self.spec.info(0);
                let mut p = json!({
                    "name": i.name, "cwd": i.cwd, "model": i.model, "effort": i.effort,
                    "permission_mode": i.permission_mode, "cc_session_id": i.cc_session_id,
                    "claude_version": v.get("claude_code_version"),
                });
                if first {
                    p["plugins"] = json!(i.plugins);
                    p["mcp_servers"] = json!(i.mcp_servers);
                    p["agent"] = json!(i.agent);
                    p["profile"] = json!(i.profile);
                }
                self.record(if first { kinds::CC_STARTED } else { kinds::CC_RECOVERED }, p);
                if let Some(r) = reply {
                    let _ = r.send(Reply { status: 201, body: serde_json::to_value(self.info_now()).unwrap_or_default() });
                }
            }
            (Control::Initialize(reply), Err(e)) => {
                if let Some(r) = reply {
                    let _ = r.send(Reply::error(500, format!("claude refused to start: {e}")));
                }
            }
            (Control::Interrupt(reply), r) => respond(reply, r.map(|_| json!({ "ok": true }))),
            (Control::SetModel(model, reply), r) => {
                if r.is_ok() {
                    self.change(Some(model.clone()), None);
                }
                respond(reply, r.map(|_| json!({ "ok": true, "model": model })));
            }
            (Control::SetMode(mode, reply), r) => {
                if r.is_ok() {
                    self.change(None, Some(mode.clone()));
                }
                respond(reply, r.map(|_| json!({ "ok": true, "permission_mode": mode })));
            }
        }
    }

    fn info_now(&self) -> SessionInfo {
        let mut i = self.spec.info(self.shared.log.lock().unwrap().last_seq());
        i.pid = self.proc.as_ref().map(|p| p.pid);
        i.running = i.pid.is_some();
        i
    }

    fn change(&mut self, model: Option<String>, mode: Option<String>) {
        self.record(kinds::SETTINGS_CHANGED, json!({ "model": model, "permission_mode": mode }));
        if model.is_some() {
            self.spec.request.model = model;
        }
        if mode.is_some() {
            self.spec.request.permission_mode = mode;
        }
    }

    // ---- turns ----

    /// Claude waits for input: the end of the turn, or the next autopilot round.
    fn idle(&mut self, turn: TurnSummary) {
        let mut payload = turn.stop_payload();
        let now = now_epoch();
        if let (Some(cfg), Some(run)) = (self.spec.request.autopilot.clone(), self.spec.autopilot.as_mut().filter(|r| r.active())) {
            let decision = run.on_idle(&cfg, &turn, now);
            let mut summary = run.summary(&cfg, now);
            match decision {
                Decision::Continue { round, prompt, pause_secs } => {
                    summary["round"] = json!(round);
                    payload["autopilot"] = summary;
                    self.record(kinds::AUTOPILOT_ROUND, payload);
                    self.next_round = Some((Instant::now() + Duration::from_secs(pause_secs), prompt));
                    return;
                }
                Decision::Done { reason } => {
                    tracing::info!(sid = %self.spec.session_id, reason, "autopilot run finished");
                    summary["reason"] = json!(reason);
                    self.record(kinds::AUTOPILOT_DONE, summary.clone());
                    payload["autopilot"] = summary;
                }
            }
        }
        self.record(kinds::STOP, payload);
    }

    fn end_autopilot(&mut self, reason: &str) {
        self.next_round = None;
        if let (Some(cfg), Some(run)) = (&self.spec.request.autopilot, self.spec.autopilot.as_mut().filter(|r| r.active())) {
            run.done = true;
            let mut summary = run.summary(cfg, now_epoch());
            summary["reason"] = json!(reason);
            self.record(kinds::AUTOPILOT_DONE, summary);
        }
    }

    /// Hand a prompt to Claude, starting or resuming the process if needed.
    /// Returns the cursor to arm `/wait` with.
    async fn send(&mut self, text: &str, files: &[files::Saved], source: Option<&str>) -> Result<i64, String> {
        if self.proc.is_none() {
            let (tx, mut rx) = oneshot::channel();
            self.start(Some(tx)).await;
            if self.proc.is_none() {
                return Err(rx.try_recv().map(|r| r.error_text()).unwrap_or_else(|_| "cannot start the agent".into()));
            }
        }
        // Somebody's prompt takes the place of the round that was due.
        self.next_round = None;
        if let Some(run) = &mut self.spec.autopilot {
            run.prompt_sent(now_epoch());
        }
        if self.spec.is_grok() {
            return self.send_grok(text, files, source);
        }
        let cursor = self.shared.log.lock().unwrap().last_seq();
        let uuid = uuid::Uuid::new_v4().to_string();
        let mut p = json!({ "text": text, "uuid": uuid });
        if let Some(s) = source {
            p["source"] = json!(s);
        }
        if !files.is_empty() {
            p["files"] = files::for_event(files);
        }
        self.record(kinds::PROMPT_QUEUED, p.clone());
        self.proj.sent(p);
        if let Some(proc) = &self.proc {
            proc.write(&json!({
                "type": "user",
                "uuid": uuid,
                "message": { "role": "user", "content": files::content(text, files) },
                "parent_tool_use_id": null,
            }));
        }
        self.publish();
        Ok(cursor)
    }

    fn send_grok(&mut self, text: &str, files: &[files::Saved], source: Option<&str>) -> Result<i64, String> {
        if self.prompt_rpc.is_some() || self.gproj.busy() {
            let cursor = self.shared.log.lock().unwrap().last_seq();
            let mut p = json!({ "text": text });
            if let Some(s) = source {
                p["source"] = json!(s);
            }
            if !files.is_empty() {
                p["files"] = files::for_event(files);
            }
            self.record(kinds::PROMPT_QUEUED, p);
            self.grok_queue.push_back(Queued { text: text.into(), files: files.to_vec(), source: source.map(str::to_string) });
            self.publish();
            return Ok(cursor);
        }
        self.send_grok_now(text, files, source)
    }

    fn send_grok_now(&mut self, text: &str, files: &[files::Saved], source: Option<&str>) -> Result<i64, String> {
        let cursor = self.shared.log.lock().unwrap().last_seq();
        let mut p = json!({ "text": text });
        if let Some(s) = source {
            p["source"] = json!(s);
        }
        if !files.is_empty() {
            p["files"] = files::for_event(files);
        }
        self.record(kinds::PROMPT_QUEUED, p.clone());
        self.record(kinds::USER_PROMPT, p);
        if !self.spec.has_transcript {
            self.spec.has_transcript = true;
        }
        self.gproj.begin_turn();
        let id = self.next_rpc();
        self.prompt_rpc = Some(id);
        if let Some(proc) = &self.proc {
            proc.write(&grok::request(
                id,
                "session/prompt",
                json!({ "sessionId": self.spec.cc_session_id, "prompt": grok::prompt_blocks(text, files) }),
            ));
        }
        self.publish();
        Ok(cursor)
    }

    async fn command(&mut self, cmd: Command, reply: ReplyTx) {
        let answer = match cmd {
            Command::Send { text, files, .. } => self.prompt(text, files).await,
            Command::Interrupt { .. } => {
                if self.next_round.is_some() {
                    // Between two rounds nothing runs; ending the run is what
                    // an interrupt means here.
                    self.end_autopilot("interrupted");
                    self.record(kinds::STOP, json!({ "interrupted": true }));
                    self.publish();
                    Reply::ok(json!({ "ok": true }))
                } else if self.spec.is_grok() && self.proc.is_some() && (self.gproj.busy() || self.prompt_rpc.is_some()) {
                    self.interrupt_grok();
                    Reply::ok(json!({ "ok": true }))
                } else if self.proc.is_some() && self.proj.busy() {
                    return self.control(json!({ "subtype": "interrupt" }), Control::Interrupt(reply));
                } else {
                    Reply::ok(json!({ "ok": true, "note": "nothing was running" }))
                }
            }
            Command::Clear { .. } => {
                let busy = self.proj.busy() || self.gproj.busy() || self.prompt_rpc.is_some() || self.next_round.is_some();
                self.stop_process().await;
                self.proj = Projector::default();
                self.gproj = GrokProjector::default();
                self.prompt_rpc = None;
                self.grok_queue.clear();
                self.end_autopilot("cleared");
                self.spec.cc_session_id = uuid::Uuid::new_v4().to_string();
                self.spec.has_transcript = false;
                self.record(kinds::CLEARED, json!({ "cc_session_id": self.spec.cc_session_id }));
                if busy {
                    self.record(kinds::STOP, json!({ "interrupted": true }));
                }
                self.publish();
                Reply::ok(json!({ "ok": true }))
            }
            Command::SetModel { model, .. } => {
                if model.trim().is_empty() || model.starts_with('-') {
                    Reply::error(400, format!("model {model:?} is not valid"))
                } else if self.spec.is_grok() {
                    if self.gproj.busy() || self.prompt_rpc.is_some() {
                        Reply::error(409, "wait until the turn ends to change the model")
                    } else {
                        if self.proc.is_some() {
                            self.stop_process().await;
                        }
                        self.change(Some(model.clone()), None);
                        self.publish();
                        Reply::ok(json!({ "ok": true, "model": model }))
                    }
                } else if self.proc.is_some() {
                    return self.control(json!({ "subtype": "set_model", "model": model }), Control::SetModel(model, reply));
                } else {
                    self.change(Some(model.clone()), None);
                    self.publish();
                    Reply::ok(json!({ "ok": true, "model": model }))
                }
            }
            Command::SetPermissionMode { mode, .. } => {
                if !pok_proto::PERMISSION_MODES.contains(&mode.as_str()) {
                    Reply::error(400, format!("mode {mode:?} is not one of {:?}", pok_proto::PERMISSION_MODES))
                } else if self.spec.is_grok() {
                    if self.gproj.busy() || self.prompt_rpc.is_some() {
                        Reply::error(409, "wait until the turn ends to change the permission mode")
                    } else {
                        if self.proc.is_some() {
                            self.stop_process().await;
                        }
                        self.change(None, Some(mode.clone()));
                        self.publish();
                        Reply::ok(json!({ "ok": true, "permission_mode": mode }))
                    }
                } else if self.proc.is_some() {
                    return self.control(json!({ "subtype": "set_permission_mode", "mode": mode }), Control::SetMode(mode, reply));
                } else {
                    self.change(None, Some(mode.clone()));
                    self.publish();
                    Reply::ok(json!({ "ok": true, "permission_mode": mode }))
                }
            }
            Command::Answer { request_id, answer, .. } => self.answer(&request_id, answer),
            Command::Upload { filename, content_base64, .. } => match files::upload(&self.spec.request.cwd, &filename, &content_base64) {
                Ok((path, bytes)) => Reply::ok(json!({ "ok": true, "path": path, "bytes": bytes })),
                Err((status, e)) => Reply::error(status, e),
            },
            Command::PeekTask { task_id, from, .. } => match self.spec.tasks.iter().find(|t| t.id == task_id).cloned() {
                None => Reply::error(404, format!("task {task_id:?} is unknown")),
                Some(task) => {
                    // Reading must not hold up the conversation.
                    tokio::task::spawn_blocking(move || reply.send(tasks::peek(task, from)));
                    return;
                }
            },
            Command::Create { .. } | Command::ListDir { .. } | Command::Delete { .. } => Reply::error(500, "not a session command"),
        };
        let _ = reply.send(answer);
    }

    async fn prompt(&mut self, text: String, attached: Vec<Attachment>) -> Reply {
        if text.trim().is_empty() && attached.is_empty() {
            return Reply::error(400, "text is empty");
        }
        let dir = &self.shared.dir;
        let saved = match files::save(&self.spec.request.cwd, attached, |bytes| images::keep(dir, bytes)) {
            Ok(s) => s,
            Err((status, e)) => return Reply::error(status, e),
        };
        // An answer is text only, so it says where the files are.
        let words = [text.trim(), &if saved.is_empty() { String::new() } else { files::list(&saved) }].join("\n\n");
        let mut reply = match self.answer_question_with(words.trim()) {
            Some(reply) => reply,
            None => match self.send(&text, &saved, None).await {
                Ok(cursor) => Reply::ok(json!({ "ok": true, "bytes": text.len(), "cursor": cursor })),
                Err(e) => Reply::error(503, e),
            },
        };
        if reply.is_ok() && !saved.is_empty() {
            reply.body["files"] = saved.iter().map(|f| json!(f.path)).collect();
        }
        reply
    }

    // ---- questions ----

    fn answer(&mut self, request_id: &str, a: Answer) -> Reply {
        let allow = match a.behavior.as_str() {
            "allow" => true,
            "deny" => false,
            _ => return Reply::error(400, "behavior must be \"allow\" or \"deny\""),
        };
        let Some(p) = self.pending.get(request_id) else {
            return Reply::error(404, format!("request {request_id} is unknown or already answered"));
        };
        if p.question && allow && a.answers.as_ref().is_none_or(|m| m.is_empty()) {
            return Reply::error(400, "a question needs `answers`: {\"<question text>\": \"<label or free text>\"}");
        }
        let p = self.pending.remove(request_id).expect("checked");
        let response = if allow {
            let mut input = p.input;
            if let (true, Some(answers), Some(o)) = (p.question, &a.answers, input.as_object_mut()) {
                o.insert("answers".into(), json!(answers));
            }
            let mut r = json!({ "behavior": "allow", "updatedInput": input });
            if a.remember && p.suggestions.is_array() {
                r["updatedPermissions"] = p.suggestions;
            }
            r
        } else {
            let message = a.message.clone().filter(|m| !m.trim().is_empty());
            let default = if p.question { "The user declined to answer." } else { "The user denied this." };
            json!({ "behavior": "deny", "message": message.unwrap_or_else(|| default.into()) })
        };
        if self.spec.is_grok() {
            self.respond_grok(request_id, allow, a.remember);
        } else {
            self.respond(request_id, response);
        }
        let mut e = json!({ "request_id": request_id, "behavior": a.behavior });
        if let Some(m) = a.message {
            e["message"] = json!(m);
        }
        if let (true, Some(x)) = (allow, a.answers) {
            e["answers"] = json!(x);
        }
        self.record(kinds::PERMISSION_DECISION, e);
        Reply::ok(json!({ "ok": true, "request_id": request_id }))
    }

    /// A message sent while Claude waits for an answer is that answer. As a
    /// prompt it would wait behind the very question it replies to.
    fn answer_question_with(&mut self, text: &str) -> Option<Reply> {
        let (id, questions) = self.pending.iter().find(|(_, p)| p.question).map(|(id, p)| (id.clone(), p.input["questions"].clone()))?;
        let answer = match questions.as_array().map(Vec::as_slice) {
            Some([only]) => {
                let question = only["question"].as_str().unwrap_or_default().to_string();
                let answers = [(question, json!(text))].into_iter().collect();
                Answer { behavior: "allow".into(), answers: Some(answers), ..Default::default() }
            }
            // One text cannot be matched to several questions; Claude can.
            _ => Answer { behavior: "deny".into(), message: Some(format!("The user answered in their own words: {text}")), ..Default::default() },
        };
        let cursor = self.shared.log.lock().unwrap().last_seq();
        let mut reply = self.answer(&id, answer);
        if reply.is_ok() {
            reply.body["answered_question"] = json!(id);
            reply.body["cursor"] = json!(cursor);
        }
        Some(reply)
    }

    fn respond(&mut self, request_id: &str, response: Value) {
        self.proj.answered(request_id);
        if let Some(proc) = &self.proc {
            proc.write(&json!({
                "type": "control_response",
                "response": { "subtype": "success", "request_id": request_id, "response": response },
            }));
        }
    }

    fn respond_grok(&mut self, request_id: &str, allow: bool, remember: bool) {
        self.gproj.answered(request_id);
        let rpc_id = self.grok_perm.remove(request_id).unwrap_or(Value::Null);
        let params = self.grok_perm_params.remove(request_id).unwrap_or(json!({}));
        if let Some(proc) = &self.proc {
            proc.write(&grok::result(&rpc_id, grok::permission_result(&params, allow, remember)));
        }
    }

    fn interrupt_grok(&mut self) {
        if let Some(proc) = &self.proc {
            proc.write(&grok::notify("session/cancel", json!({ "sessionId": self.spec.cc_session_id })));
        }
        let ids: Vec<String> = self.grok_perm.keys().cloned().collect();
        for id in ids {
            let rpc_id = self.grok_perm.remove(&id).unwrap_or(Value::Null);
            self.grok_perm_params.remove(&id);
            self.pending.remove(&id);
            self.gproj.answered(&id);
            if let Some(proc) = &self.proc {
                proc.write(&grok::result(&rpc_id, json!({ "outcome": { "outcome": "cancelled" } })));
            }
            self.record(kinds::PERMISSION_DECISION, json!({ "request_id": id, "behavior": "cancelled" }));
        }
        self.grok_queue.clear();
    }

    // ---- timers ----

    fn deadline(&self) -> Option<Instant> {
        let round = self.next_round.as_ref().map(|(t, _)| *t);
        self.pending.values().filter_map(|p| p.deadline).chain(round).min()
    }

    async fn timers(&mut self) {
        let now = Instant::now();
        let expired: Vec<String> =
            self.pending.iter().filter(|(_, p)| p.deadline.is_some_and(|d| d <= now)).map(|(id, _)| id.clone()).collect();
        for id in expired {
            self.answer(
                &id,
                Answer { behavior: "deny".into(), message: Some("Nobody answered this request in time.".into()), ..Default::default() },
            );
        }
        if let Some((_, prompt)) = self.next_round.take_if(|(t, _)| *t <= now) {
            if let Err(e) = self.send(&prompt, &[], Some("autopilot")).await {
                self.end_autopilot("agent_exited");
                self.record(kinds::TURN_INTERRUPTED, json!({ "reason": e }));
                self.publish();
            }
        }
    }
}

async fn next_output(p: &mut Option<Process>) -> FromClaude {
    match p {
        Some(p) => p.out.recv().await.unwrap_or(FromClaude::Closed),
        None => std::future::pending().await,
    }
}

async fn sleep_until(t: Option<Instant>) {
    match t {
        Some(t) => tokio::time::sleep_until(t).await,
        None => std::future::pending().await,
    }
}
