//! `GET /agent`: the job socket, version 1. An agent runtime (Synoo) keeps it
//! open to follow the sessions it started, with no webhook into it and no
//! polling. A job is a session; its id is the `session_id`.
//!
//! The server sends states, not events: each watched job's state right after
//! the `watch`, and again whenever it changes. After any interruption the
//! client connects again, watches again, and has the truth, so nothing is
//! stored for it. `cursor` is the seq of the event that decides the state
//! (the boundary cursor): it grows with every new outcome and survives a
//! restart, because it comes from the database.
//!
//! It logs in like the API ([`crate::auth::Auth::api`]), owner-limited logins
//! included: a session the login may not see is `unknown`, as is one nobody
//! has. The login is asked again every [`AppState::client_recheck`].

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use futures::stream::SplitSink;
use futures::{SinkExt, StreamExt};
use indexmap::IndexMap;
use pok_proto::{Command, Status};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use super::fleet::Row;
use super::hub::watcher::deciding_summary;
use super::{query, AppState};
use crate::auth::Principal;

pub const PATH: &str = "/agent";
/// The job socket protocol this server speaks.
pub const PROTO: u64 = 1;
/// Jobs one connection may watch.
pub const MAX_JOBS: usize = 1000;
/// Largest frame either way.
const MAX_FRAME: usize = 1024 * 1024;
/// Session ids are UUIDs; anything much longer is nobody's.
const MAX_ID: usize = 256;
const HELLO_TIMEOUT: Duration = Duration::from_secs(15);
const PING_EVERY: Duration = Duration::from_secs(15);
/// The client pings too: this much silence means it is gone.
const DEAD_AFTER: Duration = Duration::from_secs(45);
/// A frame the client has not taken in this long: it does not read.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// Every job is looked at this often even without a wake-up.
const LOOK_AGAIN: Duration = Duration::from_secs(30);
/// Cancels under way at once on one connection.
const MAX_CANCELS: usize = 32;
/// Answers waiting to be sent; more, and the client does not read.
const MAX_ANSWERS: usize = 256;

/// How many job sockets are open, and how many jobs they watch together.
#[derive(Clone, Default)]
pub struct Agents {
    connections: Arc<AtomicUsize>,
    jobs: Arc<AtomicUsize>,
}

impl Agents {
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::Relaxed)
    }

    pub fn jobs(&self) -> usize {
        self.jobs.load(Ordering::Relaxed)
    }
}

/// The login is decided before the WebSocket is accepted; the request head
/// is kept to ask again later.
pub async fn handler(State(state): State<AppState>, req: Request) -> Response {
    let (mut head, _) = req.into_parts();
    let who = match state.auth.api(&head) {
        Ok(p) => p,
        Err(denied) => return denied.into_response(),
    };
    let ws = match WebSocketUpgrade::from_request_parts(&mut head, &state).await {
        Ok(ws) => ws,
        Err(e) => return e.into_response(),
    };
    ws.max_message_size(MAX_FRAME).max_frame_size(MAX_FRAME).on_upgrade(move |ws| run(state, ws, who, head))
}

fn text(v: &Value) -> Message {
    Message::Text(v.to_string().into())
}

fn refused(error: &str) -> Value {
    json!({ "type": "refused", "error": error })
}

async fn run(state: AppState, mut ws: WebSocket, who: Principal, head: Parts) {
    let client = match hello(&mut ws).await {
        Ok(c) => c,
        Err(Some(error)) => {
            tracing::info!(who = %who.label, %error, "job socket refused");
            let refuse = async {
                ws.send(text(&refused(&error))).await?;
                ws.send(Message::Close(None)).await
            };
            let _ = tokio::time::timeout(SEND_TIMEOUT, refuse).await;
            return;
        }
        Err(None) => return,
    };
    let hello = json!({ "type": "hello", "proto": PROTO, "server": format!("po-k {}", crate::version::VERSION) });
    if !matches!(tokio::time::timeout(SEND_TIMEOUT, ws.send(text(&hello))).await, Ok(Ok(()))) {
        return;
    }
    tracing::info!(who = %who.label, %client, "job socket opened");
    state.agents.connections.fetch_add(1, Ordering::Relaxed);

    // Writing has its own task, so a client that reads slowly holds up only
    // itself; what waits for it is one state per job at most.
    let (sink, mut stream) = ws.split();
    let outbox = Arc::new(Outbox::default());
    let mut writer = tokio::spawn(write(sink, outbox.clone()));
    let mut writer_ended = false;
    let mut jobs = Jobs { state: state.clone(), who: who.clone(), outbox: outbox.clone(), follow: HashMap::new(), watches: 0 };
    let mut cancels = JoinSet::new();
    let mut recheck = tokio::time::interval(state.client_recheck);
    recheck.tick().await;
    let mut heard = Instant::now();

    let why: String = 'conn: loop {
        let m = tokio::select! {
            _ = &mut writer => {
                writer_ended = true;
                break "cannot write to it: gone, or it does not read".into();
            }
            _ = recheck.tick() => {
                if state.auth.api(&head).ok().as_ref() != Some(&who) {
                    outbox.finish(refused("this login is no longer valid"));
                    break "no longer let in".into();
                }
                continue;
            }
            _ = tokio::time::sleep_until(heard + DEAD_AFTER) => break format!("silent for {} s", DEAD_AFTER.as_secs()),
            m = stream.next() => m,
        };
        heard = Instant::now();
        let t = match m {
            None | Some(Ok(Message::Close(_))) => break "closed".into(),
            Some(Err(e)) => break e.to_string(),
            Some(Ok(Message::Text(t))) => t,
            Some(Ok(_)) => continue, // pings and pongs: it is there
        };
        let Ok(frame) = serde_json::from_str::<Value>(&t) else {
            tracing::debug!(who = %who.label, "job socket: a frame that is not JSON; ignored");
            continue;
        };
        match frame["type"].as_str() {
            Some("watch") => {
                for job in ids(&frame["jobs"]) {
                    if job.len() > MAX_ID {
                        let _ = outbox.answer(unknown(job));
                    } else if !jobs.watch(job) {
                        outbox.finish(refused(&format!("at most {MAX_JOBS} jobs per connection")));
                        break 'conn format!("more than {MAX_JOBS} jobs");
                    }
                }
            }
            Some("unwatch") => ids(&frame["jobs"]).for_each(|job| jobs.unwatch(job)),
            Some("cancel") => {
                let id = frame.get("id").cloned().unwrap_or(Value::Null);
                let job = frame["job"].as_str().unwrap_or_default().to_string();
                while cancels.try_join_next().is_some() {}
                if visible(&state, &who, &job).is_none() {
                    let _ = outbox.answer(json!({ "type": "result", "id": id, "ok": false, "error": format!("job {job:?} is unknown") }));
                } else if cancels.len() >= MAX_CANCELS {
                    let _ = outbox.answer(json!({ "type": "result", "id": id, "ok": false, "error": "too many cancels under way; try again" }));
                } else {
                    let (state, outbox) = (state.clone(), outbox.clone());
                    cancels.spawn(async move {
                        // What `POST /sessions/{id}/interrupt` does.
                        let reply = state.fleet.session_command(&job, Command::Interrupt { sid: job.clone() }).await;
                        let result = match reply.is_ok() {
                            true => json!({ "type": "result", "id": id, "ok": true }),
                            false => json!({ "type": "result", "id": id, "ok": false, "error": reply.error_text() }),
                        };
                        let _ = outbox.answer(result);
                    });
                }
            }
            // A second hello, and whatever a newer client may send.
            _ => {}
        }
    };

    let watched = jobs.follow.len();
    drop(jobs);
    cancels.abort_all();
    // A last word (refused) goes out if the client takes it, then the close.
    outbox.close();
    if !writer_ended {
        let _ = tokio::time::timeout(Duration::from_secs(2), &mut writer).await;
    }
    writer.abort();
    state.agents.connections.fetch_sub(1, Ordering::Relaxed);
    tracing::info!(who = %who.label, %client, %why, jobs = watched, "job socket closed");
}

/// The client's hello: `Ok(its name)`, `Err(Some(why))` to refuse it,
/// `Err(None)` when it went away.
async fn hello(ws: &mut WebSocket) -> Result<String, Option<String>> {
    let deadline = Instant::now() + HELLO_TIMEOUT;
    loop {
        let t = match tokio::time::timeout_at(deadline, ws.recv()).await {
            Err(_) => return Err(Some(format!("no hello within {} s", HELLO_TIMEOUT.as_secs()))),
            Ok(None | Some(Err(_)) | Some(Ok(Message::Close(_)))) => return Err(None),
            Ok(Some(Ok(Message::Text(t)))) => t,
            Ok(Some(Ok(_))) => continue,
        };
        let v: Value = serde_json::from_str(&t).unwrap_or_default();
        if v["type"] != "hello" {
            return Err(Some("hello comes first".into()));
        }
        if v["proto"].as_u64() != Some(PROTO) {
            return Err(Some(format!("protocol {} is not supported; this server speaks {PROTO}", v["proto"])));
        }
        return Ok(v["client"].as_str().unwrap_or("?").chars().take(100).collect());
    }
}

/// The strings in a `jobs` array.
fn ids(v: &Value) -> impl Iterator<Item = &str> {
    v.as_array().into_iter().flatten().filter_map(Value::as_str)
}

/// Is the session there for this login? One the box no longer has is lost.
fn open_to(who: &Principal, row: &Row) -> bool {
    row.lost_at.is_none() && who.permits(row.owner.as_deref())
}

fn visible(state: &AppState, who: &Principal, job: &str) -> Option<Row> {
    state.fleet.session(job).filter(|r| open_to(who, r))
}

fn unknown(job: &str) -> Value {
    json!({ "type": "job", "job": job, "state": "unknown", "cursor": 0, "online": false })
}

fn state_name(s: Status) -> &'static str {
    match s {
        Status::Working => "working",
        Status::AwaitingInput => "needs_input",
        Status::Idle => "finished",
        Status::Ended => "ended",
    }
}

/// What an agent needs to decide: the question or request behind
/// `needs_input`, the error of a failed turn. Never what Claude wrote.
#[derive(Default)]
struct Detail {
    /// The cursor it is for, and what it is.
    cached: Option<(i64, Value)>,
}

impl Detail {
    async fn of(&mut self, state: &AppState, job: &str, cursor: i64) -> Option<Value> {
        if let Some((c, d)) = &self.cached {
            if *c == cursor {
                return Some(d.clone());
            }
        }
        let Value::Object(mut d) = deciding_summary(&query::deciding_event(state, job, Some(cursor)).await) else { return None };
        d.retain(|_, v| !v.is_null());
        let d = Value::Object(d);
        self.cached = Some((cursor, d.clone()));
        Some(d)
    }
}

/// The `job` frame for the job as it is now.
async fn describe(state: &AppState, who: &Principal, job: &str, row: Option<Row>, detail: &mut Detail) -> Value {
    let Some(row) = row.filter(|r| open_to(who, r)) else { return unknown(job) };
    let (status, seq) = row.status();
    let offline_since = state.fleet.offline_since(&row.host);
    let mut f = json!({
        "type": "job",
        "job": job,
        "state": state_name(status),
        // Nothing has happened in it yet: no boundary.
        "cursor": seq.unwrap_or(0),
        "online": offline_since.is_none(),
        "host": row.host,
        "name": row.info.name,
    });
    if let Some(since) = offline_since {
        f["offline_since"] = json!(since);
    }
    if let Some(seq) = seq.filter(|_| status != Status::Working) {
        if let Some(d) = detail.of(state, job, seq).await {
            f["detail"] = d;
        }
    }
    if f.to_string().len() > MAX_FRAME - 1024 {
        // A request to write a large file, say: too much for a frame.
        if let Some(d) = f.get_mut("detail").and_then(Value::as_object_mut) {
            d.retain(|k, _| matches!(k.as_str(), "kind" | "seq" | "ts"));
            d.insert("omitted".into(), json!("too large for a frame; GET /sessions/{id}/status has it"));
        }
    }
    f
}

/// Follow one job: its state now, and again after every change.
async fn follow(state: AppState, who: Principal, job: String, watch: u64, outbox: Arc<Outbox>) {
    let mut detail = Detail::default();
    // The bus keeps an entry for every id it is asked about: only for
    // sessions that exist.
    let mut bus: Option<Arc<Notify>> = None;
    loop {
        // Listen before looking, or a change in between is missed.
        let current = bus.clone();
        let notified = current.as_deref().map(Notify::notified);
        tokio::pin!(notified);
        if let Some(n) = notified.as_mut().as_pin_mut() {
            n.enable();
        }
        let row = state.fleet.session(&job);
        match (&row, &bus) {
            (Some(_), None) => {
                bus = Some(state.fleet.bus.subscribe(&job).await);
                continue;
            }
            // Gone; should it come back, it has a new entry.
            (None, Some(_)) => bus = None,
            _ => {}
        }
        let frame = describe(&state, &who, &job, row, &mut detail).await;
        if !outbox.state(&job, watch, frame) {
            return;
        }
        let changed = async {
            match notified.as_mut().as_pin_mut() {
                Some(n) => n.await,
                None => std::future::pending().await,
            }
        };
        let _ = tokio::time::timeout(LOOK_AGAIN, changed).await;
    }
}

/// The jobs of one connection, a task each. Dropping it stops them all.
struct Jobs {
    state: AppState,
    who: Principal,
    outbox: Arc<Outbox>,
    follow: HashMap<String, JoinHandle<()>>,
    /// Numbers the watches, so that a task of an earlier one is not heard.
    watches: u64,
}

impl Jobs {
    /// Watch a job, or watch it again: its state is sent anew. `false`: that
    /// would be more than [`MAX_JOBS`].
    fn watch(&mut self, job: &str) -> bool {
        match self.follow.remove(job) {
            Some(task) => task.abort(),
            None if self.follow.len() >= MAX_JOBS => return false,
            None => {
                self.state.agents.jobs.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.watches += 1;
        self.outbox.watch(job, self.watches);
        let task = follow(self.state.clone(), self.who.clone(), job.to_string(), self.watches, self.outbox.clone());
        self.follow.insert(job.to_string(), tokio::spawn(task));
        true
    }

    fn unwatch(&mut self, job: &str) {
        if let Some(task) = self.follow.remove(job) {
            task.abort();
            self.state.agents.jobs.fetch_sub(1, Ordering::Relaxed);
        }
        self.outbox.unwatch(job);
    }
}

impl Drop for Jobs {
    fn drop(&mut self) {
        for task in self.follow.values() {
            task.abort();
        }
        self.state.agents.jobs.fetch_sub(self.follow.len(), Ordering::Relaxed);
    }
}

/// What waits to be sent. A job's newer state replaces its older one that
/// has not gone out yet, so this never holds more than a state per job.
#[derive(Default)]
struct Outbox {
    queue: Mutex<Queue>,
    ready: Notify,
}

#[derive(Default)]
struct Queue {
    /// The jobs watched, with the number of their watch.
    watched: HashMap<String, u64>,
    /// The newest state of each job that has not been sent, oldest first.
    states: IndexMap<String, Value>,
    /// What the client was last sent about each job.
    sent: HashMap<String, Value>,
    /// Answers to `cancel`, and the last word before closing.
    answers: VecDeque<Value>,
    closing: bool,
}

enum Next {
    Frame(Value),
    Close,
}

impl Outbox {
    fn watch(&self, job: &str, watch: u64) {
        let mut q = self.queue.lock().unwrap();
        q.watched.insert(job.to_string(), watch);
        q.sent.remove(job);
    }

    fn unwatch(&self, job: &str) {
        let mut q = self.queue.lock().unwrap();
        q.watched.remove(job);
        q.states.shift_remove(job);
        q.sent.remove(job);
    }

    /// A job's state as it is now; sent unless the client has it already.
    /// `false`: that watch is over.
    fn state(&self, job: &str, watch: u64, frame: Value) -> bool {
        let mut q = self.queue.lock().unwrap();
        if q.watched.get(job) != Some(&watch) {
            return false;
        }
        if q.sent.get(job) == Some(&frame) {
            q.states.shift_remove(job);
        } else if !q.closing {
            q.states.insert(job.to_string(), frame);
            self.ready.notify_one();
        }
        true
    }

    /// `false`: too many wait already; the connection closes.
    fn answer(&self, frame: Value) -> bool {
        let mut q = self.queue.lock().unwrap();
        if q.closing {
            return true;
        }
        if q.answers.len() >= MAX_ANSWERS {
            q.closing = true;
        } else {
            q.answers.push_back(frame);
        }
        self.ready.notify_one();
        !q.closing
    }

    /// Send what is answered, and close.
    fn close(&self) {
        self.queue.lock().unwrap().closing = true;
        self.ready.notify_one();
    }

    /// Send what is answered, this last, and close.
    fn finish(&self, last: Value) {
        let mut q = self.queue.lock().unwrap();
        if !q.closing {
            q.answers.push_back(last);
            q.closing = true;
        }
        self.ready.notify_one();
    }

    async fn next(&self) -> Next {
        loop {
            {
                let mut q = self.queue.lock().unwrap();
                if let Some(a) = q.answers.pop_front() {
                    return Next::Frame(a);
                }
                if q.closing {
                    return Next::Close;
                }
                if let Some((job, frame)) = q.states.shift_remove_index(0) {
                    q.sent.insert(job, frame.clone());
                    return Next::Frame(frame);
                }
            }
            self.ready.notified().await;
        }
    }
}

async fn write(mut sink: SplitSink<WebSocket, Message>, outbox: Arc<Outbox>) {
    let mut ping = tokio::time::interval_at(Instant::now() + PING_EVERY, PING_EVERY);
    loop {
        let msg = tokio::select! {
            next = outbox.next() => match next {
                Next::Frame(f) => text(&f),
                Next::Close => break,
            },
            _ = ping.tick() => Message::Ping(Default::default()),
        };
        if !matches!(tokio::time::timeout(SEND_TIMEOUT, sink.send(msg)).await, Ok(Ok(()))) {
            return;
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), sink.close()).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(state: &str) -> Value {
        json!({ "type": "job", "job": "j", "state": state })
    }

    async fn now(o: &Outbox) -> Option<Value> {
        match tokio::time::timeout(Duration::from_millis(20), o.next()).await {
            Ok(Next::Frame(f)) => Some(f),
            Ok(Next::Close) => Some(json!("close")),
            Err(_) => None,
        }
    }

    #[tokio::test]
    async fn only_the_latest_state_waits_and_nothing_goes_twice() {
        let o = Outbox::default();
        o.watch("j", 1);
        assert!(o.state("j", 1, job("working")));
        assert!(o.state("j", 1, job("needs_input")));
        assert!(o.state("j", 1, job("finished")));
        assert_eq!(now(&o).await, Some(job("finished")), "the client is told the latest");
        assert_eq!(now(&o).await, None);
        assert!(o.state("j", 1, job("finished")));
        assert_eq!(now(&o).await, None, "it has that already");
        // Changed and changed back before it went out: nothing to say.
        assert!(o.state("j", 1, job("working")));
        assert!(o.state("j", 1, job("finished")));
        assert_eq!(now(&o).await, None);
        // Watched again: said again.
        o.watch("j", 2);
        assert!(!o.state("j", 1, job("finished")), "the earlier watch is over");
        assert!(o.state("j", 2, job("finished")));
        assert_eq!(now(&o).await, Some(job("finished")));
        o.unwatch("j");
        assert!(!o.state("j", 2, job("ended")));
        assert_eq!(now(&o).await, None);
    }

    #[tokio::test]
    async fn answers_go_first_and_a_client_that_does_not_read_is_let_go() {
        let o = Outbox::default();
        o.watch("j", 1);
        o.state("j", 1, job("working"));
        assert!(o.answer(json!(1)));
        assert_eq!(now(&o).await, Some(json!(1)));
        assert_eq!(now(&o).await, Some(job("working")));
        for i in 0..MAX_ANSWERS {
            assert!(o.answer(json!(i)));
        }
        assert!(!o.answer(json!("one too many")));
        for i in 0..MAX_ANSWERS {
            assert_eq!(now(&o).await, Some(json!(i)));
        }
        assert_eq!(now(&o).await, Some(json!("close")));

        let o = Outbox::default();
        o.watch("j", 1);
        o.state("j", 1, job("working"));
        o.finish(json!("bye"));
        assert_eq!((now(&o).await, now(&o).await), (Some(json!("bye")), Some(json!("close"))), "no more states");
    }
}
