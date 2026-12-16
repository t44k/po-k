//! The fleet: which boxes are connected, which sessions they run, and the way
//! to send them commands.
//!
//! Everything a client reports passes through here: it is stored first, then
//! announced to long-polls ([`super::event_bus`]), dashboards (`ui`) and — as
//! an `Ack` — to the client itself.

use anyhow::Result;
use pok_proto::{kinds, Command, Delta, Event, Hello, HostInfo, HostView, Reason, Reply, ServerFrame, SessionInfo, SessionView, Status, StatusFold, Stopped, UiFrame};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, oneshot};

use super::db::{self, Db};
use super::event_bus::EventBus;
use crate::util::now_iso;

/// Frames a slow dashboard may lag behind before it has to start over.
const UI_BACKLOG: usize = 4096;

/// What the server derives from a session's events.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Fold {
    pub status: StatusFold,
    pub cost: Cost,
    /// Progress of an autopilot run, from its latest event.
    pub autopilot: Option<serde_json::Value>,
    /// When the current stretch of work began: answering a question in the
    /// middle does not start it over.
    work_since: Option<String>,
    /// When the status last changed.
    status_since: Option<String>,
    /// Why the session stopped, for each event that may decide the status.
    stops: BTreeMap<i64, Stopped>,
}

/// `total_cost_usd` in a result is a running total of the Claude conversation.
/// It starts over when the context is cleared, so finished conversations are
/// added up in `earlier`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Cost {
    earlier: f64,
    current: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_creation_input_tokens: u64,
    pub cache_read_input_tokens: u64,
}

impl Cost {
    pub fn total(&self) -> f64 {
        self.earlier + self.current
    }
}

impl Fold {
    pub fn apply(&mut self, e: &Event) {
        let (was, was_busy) = (self.status.status().0, self.status.in_turn());
        self.status.apply(e.seq, &e.kind, &e.payload);
        if self.status.in_turn() && !was_busy {
            self.work_since = Some(e.ts.clone());
        }
        if self.status.status().0 != was || self.status_since.is_none() {
            self.status_since = Some(e.ts.clone());
        }
        if let Some(s) = Stopped::by(e) {
            self.stops.insert(e.seq, s);
        }
        self.stops.retain(|seq, _| self.status.may_decide(*seq));
        if e.kind == kinds::TURN_END {
            let c = &mut self.cost;
            if let Some(total) = e.payload["total_cost_usd"].as_f64() {
                if total < c.current {
                    c.earlier += c.current;
                }
                c.current = total;
            }
            let n = |k: &str| e.payload["usage"][k].as_u64().unwrap_or(0);
            c.input_tokens += n("input_tokens");
            c.output_tokens += n("output_tokens");
            c.cache_creation_input_tokens += n("cache_creation_input_tokens");
            c.cache_read_input_tokens += n("cache_read_input_tokens");
        }
        if e.kind == kinds::CLEARED {
            self.cost.earlier += std::mem::take(&mut self.cost.current);
        }
        match e.kind.as_str() {
            kinds::AUTOPILOT_ROUND => self.autopilot = e.payload.get("autopilot").cloned(),
            kinds::AUTOPILOT_DONE => self.autopilot = Some(e.payload.clone()),
            _ => {}
        }
    }
}

#[derive(Debug, Clone)]
pub struct Row {
    pub host: String,
    pub info: SessionInfo,
    pub fold: Fold,
    pub last_seq: i64,
    /// The box came back without this session, or was forgotten.
    pub lost_at: Option<String>,
}

impl Row {
    /// Status plus the event that decides it. A lost session has ended.
    pub fn status(&self) -> (Status, Option<i64>) {
        match (self.fold.status.status(), &self.lost_at) {
            ((Status::Ended, seq), _) => (Status::Ended, seq),
            (_, Some(_)) => (Status::Ended, None),
            (s, None) => s,
        }
    }

    pub fn view(&self) -> SessionView {
        let (status, boundary) = self.status();
        let mut info = self.info.clone();
        info.last_seq = self.last_seq;
        if status == Status::Ended {
            info.running = false;
            info.pid = None;
            info.ended_at = info.ended_at.or_else(|| self.lost_at.clone());
        }
        let since = if status == Status::Working { &self.fold.work_since } else { &self.fold.status_since };
        let stopped = match (status, boundary) {
            (Status::Working, _) => None,
            (Status::Ended, None) => Some(Stopped { reason: Reason::Ended, text: "the box no longer knows it".into() }),
            (_, seq) => seq.and_then(|s| self.fold.stops.get(&s).cloned()),
        };
        SessionView {
            host: self.host.clone(),
            status,
            since: self.lost_at.clone().or_else(|| since.clone()),
            stopped,
            boundary_cursor: boundary.unwrap_or(0),
            cursor: self.last_seq,
            cost_usd: self.fold.cost.total(),
            info,
        }
    }
}

/// Something dashboards may want to hear about.
#[derive(Debug, Clone)]
pub struct Broadcast {
    /// Only for dashboards that have this session open.
    pub sid: Option<String>,
    pub frame: Arc<UiFrame>,
}

struct Conn {
    /// Tells a replaced connection from its successor.
    id: u64,
    instance: String,
    tx: mpsc::UnboundedSender<ServerFrame>,
    pending: HashMap<u64, oneshot::Sender<Reply>>,
}

struct HostState {
    info: HostInfo,
    last_seen_at: Option<String>,
    conn: Option<Conn>,
    /// When the connection went away, or the server started without one.
    offline_since: Instant,
}

#[derive(Default)]
struct State {
    hosts: BTreeMap<String, HostState>,
    sessions: BTreeMap<String, Row>,
    /// Dashboards per open session.
    watched: HashMap<String, usize>,
    next_id: u64,
}

#[derive(Clone)]
pub struct Fleet {
    db: Db,
    pub bus: EventBus,
    state: Arc<Mutex<State>>,
    /// One writer at a time, so memory and database change in the same order.
    write: Arc<tokio::sync::Mutex<()>>,
    ui: broadcast::Sender<Broadcast>,
}

/// An accepted client.
pub struct Accepted {
    pub conn: u64,
    pub have: BTreeMap<String, i64>,
    pub frames: mpsc::UnboundedReceiver<ServerFrame>,
}

impl Fleet {
    pub async fn load(db: Db) -> Result<Self> {
        let mut state = State::default();
        for (info, seen) in db::load_clients(&db).await? {
            let h = HostState { info: info.clone(), last_seen_at: Some(seen), conn: None, offline_since: Instant::now() };
            state.hosts.insert(info.host.clone(), h);
        }
        for row in db::load_sessions(&db).await? {
            state.sessions.insert(row.info.session_id.clone(), row);
        }
        Ok(Self {
            db,
            bus: EventBus::default(),
            state: Arc::new(Mutex::new(state)),
            write: Default::default(),
            ui: broadcast::channel(UI_BACKLOG).0,
        })
    }

    // ---- reading ----

    pub fn hosts(&self) -> Vec<HostView> {
        self.state.lock().unwrap().hosts.values().map(host_view).collect()
    }

    pub fn host(&self, name: &str) -> Option<HostView> {
        self.state.lock().unwrap().hosts.get(name).map(host_view)
    }

    /// How long a box has been away; `None` while it is connected (or unknown).
    pub fn offline_for(&self, name: &str) -> Option<Duration> {
        let s = self.state.lock().unwrap();
        s.hosts.get(name).filter(|h| h.conn.is_none()).map(|h| h.offline_since.elapsed())
    }

    pub fn sessions(&self, host: Option<&str>) -> Vec<SessionView> {
        let s = self.state.lock().unwrap();
        s.sessions.values().filter(|r| host.is_none_or(|h| r.host == h)).map(Row::view).collect()
    }

    pub fn session(&self, sid: &str) -> Option<Row> {
        self.state.lock().unwrap().sessions.get(sid).cloned()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Broadcast> {
        self.ui.subscribe()
    }

    fn announce(&self, sid: Option<&str>, frame: UiFrame) {
        let _ = self.ui.send(Broadcast { sid: sid.map(str::to_string), frame: Arc::new(frame) });
    }

    // ---- clients ----

    /// Register a client. `Err` = refused, with the reason to tell it.
    pub async fn connect(&self, hello: Hello) -> Result<Accepted, String> {
        let host = hello.info.host.clone();
        if !valid_host(&host) {
            return Err(format!("host name {host:?} is not valid; use letters, digits, '-', '_' and '.' (po-k --name <name>)"));
        }
        let _w = self.write.lock().await;
        let now = now_iso();
        let (tx, frames) = mpsc::unbounded_channel();
        let conn = {
            let mut s = self.state.lock().unwrap();
            if let Some(c) = s.hosts.get(&host).and_then(|h| h.conn.as_ref()) {
                if c.instance != hello.instance {
                    return Err(format!("another box is already connected as {host:?}; start this client with --name <other name>"));
                }
            }
            s.next_id += 1;
            let id = s.next_id;
            // Replacing the old connection drops its channel, which ends it.
            let c = Conn { id, instance: hello.instance, tx: tx.clone(), pending: HashMap::new() };
            s.hosts.insert(
                host.clone(),
                HostState { info: hello.info.clone(), last_seen_at: Some(now.clone()), conn: Some(c), offline_since: Instant::now() },
            );
            id
        };
        log_db(db::save_client(&self.db, &hello.info, &now).await);

        // Reconcile: learn new sessions, note the ones the box no longer has.
        let mut have = BTreeMap::new();
        for info in hello.sessions {
            let sid = info.session_id.clone();
            match self.put_session(&host, info).await {
                Some(last) => have.insert(sid, last),
                None => continue,
            };
        }
        let gone: Vec<String> = {
            let s = self.state.lock().unwrap();
            let of_host = s.sessions.iter().filter(|(_, r)| r.host == host);
            of_host.filter(|(sid, r)| r.status().0 != Status::Ended && !have.contains_key(*sid)).map(|(sid, _)| sid.clone()).collect()
        };
        for sid in gone {
            self.lose(&sid).await;
        }
        let watched: Vec<String> = {
            let s = self.state.lock().unwrap();
            s.watched.keys().filter(|sid| s.sessions.get(*sid).is_some_and(|r| r.host == host)).cloned().collect()
        };
        let _ = tx.send(ServerFrame::Welcome { have: have.clone() });
        for sid in watched {
            let _ = tx.send(ServerFrame::Watch { sid, on: true });
        }
        self.announce_host(&host);
        Ok(Accepted { conn, have, frames })
    }

    pub async fn disconnected(&self, host: &str, conn: u64) {
        let info = {
            let mut s = self.state.lock().unwrap();
            let Some(h) = s.hosts.get_mut(host).filter(|h| h.conn.as_ref().is_some_and(|c| c.id == conn)) else { return };
            h.conn = None; // also answers pending commands: their senders drop
            h.offline_since = Instant::now();
            h.last_seen_at = Some(now_iso());
            h.info.clone()
        };
        log_db(db::save_client(&self.db, &info, &now_iso()).await);
        self.announce_host(host);
    }

    /// Is this still the connection that speaks for the box?
    fn speaks_for(&self, host: &str, conn: u64) -> bool {
        let s = self.state.lock().unwrap();
        s.hosts.get(host).and_then(|h| h.conn.as_ref()).is_some_and(|c| c.id == conn)
    }

    pub async fn host_changed(&self, host: &str, conn: u64, mut info: HostInfo) {
        if !self.speaks_for(host, conn) {
            return;
        }
        info.host = host.to_string();
        if let Some(h) = self.state.lock().unwrap().hosts.get_mut(host) {
            h.info = info.clone();
        }
        log_db(db::save_client(&self.db, &info, &now_iso()).await);
        self.announce_host(host);
    }

    fn announce_host(&self, host: &str) {
        if let Some(h) = self.host(host) {
            self.announce(None, UiFrame::Host { host: Box::new(h) });
        }
    }

    /// Forget an offline box. Its sessions count as ended; transcripts stay.
    pub async fn forget_host(&self, host: &str) -> bool {
        let _w = self.write.lock().await;
        let sids: Vec<String> = {
            let mut s = self.state.lock().unwrap();
            if s.hosts.get(host).is_none_or(|h| h.conn.is_some()) {
                return false;
            }
            s.hosts.remove(host);
            s.sessions.iter().filter(|(_, r)| r.host == host && r.status().0 != Status::Ended).map(|(sid, _)| sid.clone()).collect()
        };
        log_db(db::delete_client(&self.db, host).await);
        for sid in sids {
            self.lose(&sid).await;
        }
        self.announce(None, UiFrame::HostRemoved { host: host.to_string() });
        true
    }

    // ---- what clients report ----

    /// Create or update a session. Returns its last stored seq, or `None` if
    /// the id belongs to another box that is connected (somebody copied a
    /// state directory). When that one is gone, the box was renamed, and its
    /// sessions come along. Call with `write` held.
    async fn put_session(&self, host: &str, info: SessionInfo) -> Option<i64> {
        let sid = info.session_id.clone();
        let row = {
            let mut s = self.state.lock().unwrap();
            let owner = s.sessions.get(&sid).and_then(|r| s.hosts.get(&r.host));
            let owner_is_here = owner.is_some_and(|h| h.conn.is_some());
            match s.sessions.get_mut(&sid) {
                Some(r) if r.host != host && owner_is_here => {
                    tracing::warn!(host, %sid, owner = %r.host, "client reported a session of another box; ignored");
                    return None;
                }
                Some(r) => {
                    r.host = host.into();
                    r.info = info;
                    r.lost_at = None;
                    r.clone()
                }
                None => {
                    let r = Row { host: host.into(), info, fold: Fold::default(), last_seq: 0, lost_at: None };
                    s.sessions.insert(sid.clone(), r.clone());
                    r
                }
            }
        };
        log_db(db::save_session(&self.db, &row, &[]).await);
        self.announce(None, UiFrame::Session { session: Box::new(row.view()) });
        Some(row.last_seq)
    }

    pub async fn session_changed(&self, host: &str, conn: u64, info: SessionInfo) {
        let _w = self.write.lock().await;
        if self.speaks_for(host, conn) {
            let sid = info.session_id.clone();
            self.put_session(host, info).await;
            self.bus.notify(&sid).await;
        }
    }

    /// The box no longer knows a session. Call with `write` held.
    async fn lose(&self, sid: &str) {
        let row = {
            let mut s = self.state.lock().unwrap();
            let Some(r) = s.sessions.get_mut(sid) else { return };
            r.lost_at = Some(now_iso());
            r.clone()
        };
        tracing::warn!(sid, host = %row.host, "the box no longer knows this session");
        log_db(db::save_session(&self.db, &row, &[]).await);
        self.announce(None, UiFrame::Session { session: Box::new(row.view()) });
        self.bus.notify(sid).await;
    }

    /// Store events. Returns the last stored seq for the `Ack`, or `None` for
    /// another box's session; an error means nothing was stored and the client
    /// has to send them again.
    pub async fn ingest(&self, host: &str, conn: u64, sid: &str, events: Vec<Event>) -> Result<Option<i64>> {
        let _w = self.write.lock().await;
        if !self.speaks_for(host, conn) {
            anyhow::bail!("connection was replaced");
        }
        let Some(mut row) = self.session(sid) else {
            anyhow::bail!("events for unknown session {sid}");
        };
        if row.host != host {
            return Ok(None);
        }
        let before = row.view();
        let fresh: Vec<Event> = events.into_iter().filter(|e| e.seq > row.last_seq).collect();
        if fresh.is_empty() {
            return Ok(Some(row.last_seq));
        }
        for e in &fresh {
            row.fold.apply(e);
            row.last_seq = e.seq;
        }
        db::save_session(&self.db, &row, &fresh).await?;
        let last = row.last_seq;
        let view = row.view();
        self.state.lock().unwrap().sessions.insert(sid.to_string(), row);
        self.announce(Some(sid), UiFrame::Events { sid: sid.into(), events: fresh });
        // The tail moves with every event; that alone is not news.
        if (before.status, before.boundary_cursor, before.cost_usd) != (view.status, view.boundary_cursor, view.cost_usd) {
            self.announce(None, UiFrame::Session { session: Box::new(view) });
        }
        self.bus.notify(sid).await;
        Ok(Some(last))
    }

    pub fn delta(&self, host: &str, sid: String, delta: Delta) {
        let ours = self.state.lock().unwrap().sessions.get(&sid).is_some_and(|r| r.host == host);
        if ours {
            self.announce(Some(&sid.clone()), UiFrame::Delta { sid, delta });
        }
    }

    /// Delete an ended session and its transcript.
    pub async fn purge(&self, sid: &str) -> Reply {
        let _w = self.write.lock().await;
        match self.session(sid) {
            None => return Reply::error(404, format!("session {sid} not found")),
            Some(r) if r.status().0 != Status::Ended => return Reply::error(409, "session is still live; end it first"),
            Some(_) => {}
        }
        if let Err(e) = db::delete_session(&self.db, sid).await {
            return Reply::error(500, format!("{e:#}"));
        }
        self.state.lock().unwrap().sessions.remove(sid);
        self.announce(None, UiFrame::SessionRemoved { sid: sid.into() });
        self.bus.notify(sid).await;
        self.bus.drop_session(sid).await;
        Reply::ok(serde_json::json!({ "ok": true, "session_id": sid, "purged": true }))
    }

    // ---- commands ----

    pub async fn command(&self, host: &str, command: Command) -> Reply {
        // Files take their time on a slow line.
        let timeout = Duration::from_secs(match &command {
            Command::Create { request } if request.files.is_empty() => 90,
            Command::Send { files, .. } if files.is_empty() => 30,
            Command::Create { .. } | Command::Send { .. } | Command::Upload { .. } => 180,
            _ => 30,
        });
        let (rx, conn, id) = {
            let mut s = self.state.lock().unwrap();
            s.next_id += 1;
            let id = s.next_id;
            let Some(h) = s.hosts.get_mut(host) else {
                let known: Vec<&String> = s.hosts.keys().collect();
                return Reply::error(404, format!("host {host:?} is unknown; known hosts: {known:?}"));
            };
            let Some(c) = h.conn.as_mut() else {
                let seen = h.last_seen_at.clone().unwrap_or_else(|| "never".into());
                return Reply::error(502, format!("host {host:?} is not connected (last seen {seen})"));
            };
            let (tx, rx) = oneshot::channel();
            c.pending.insert(id, tx);
            let _ = c.tx.send(ServerFrame::Command { id, command });
            (rx, c.id, id)
        };
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => Reply::error(502, format!("lost the connection to {host:?} before it answered; the command may have been carried out")),
            Err(_) => {
                if let Some(c) = self.state.lock().unwrap().hosts.get_mut(host).and_then(|h| h.conn.as_mut()).filter(|c| c.id == conn) {
                    c.pending.remove(&id);
                }
                Reply::error(504, format!("{host:?} did not answer within {} s", timeout.as_secs()))
            }
        }
    }

    /// Send a command to the box a session lives on.
    pub async fn session_command(&self, sid: &str, command: Command) -> Reply {
        match self.session(sid) {
            None => Reply::error(404, format!("session {sid} not found")),
            Some(r) if r.status().0 == Status::Ended => Reply::error(410, format!("session {sid} has ended")),
            Some(r) => self.command(&r.host, command).await,
        }
    }

    pub fn replied(&self, host: &str, conn: u64, id: u64, reply: Reply) {
        let mut s = self.state.lock().unwrap();
        let c = s.hosts.get_mut(host).and_then(|h| h.conn.as_mut()).filter(|c| c.id == conn);
        if let Some(tx) = c.and_then(|c| c.pending.remove(&id)) {
            let _ = tx.send(reply);
        }
    }

    // ---- live view ----

    /// A dashboard opened (`on`) or left a session. The box only streams live
    /// text while somebody is looking.
    pub fn watch(&self, sid: &str, on: bool) {
        let mut s = self.state.lock().unwrap();
        let n = s.watched.entry(sid.to_string()).or_insert(0);
        let before = *n;
        *n = if on { before + 1 } else { before.saturating_sub(1) };
        let now = *n;
        if now == 0 {
            s.watched.remove(sid);
        }
        if (before == 0) != (now == 0) {
            let host = s.sessions.get(sid).map(|r| r.host.clone());
            if let Some(c) = host.and_then(|h| s.hosts.get(&h)).and_then(|h| h.conn.as_ref()) {
                let _ = c.tx.send(ServerFrame::Watch { sid: sid.into(), on });
            }
        }
    }
}

fn host_view(h: &HostState) -> HostView {
    HostView { connected: h.conn.is_some(), last_seen_at: h.last_seen_at.clone(), info: h.info.clone() }
}

/// Host names are URL path segments and keys in other people's scripts.
pub fn valid_host(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 253
        && !name.starts_with('.')
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.'))
}

fn log_db(r: Result<()>) {
    if let Err(e) = r {
        tracing::error!(error = %format!("{e:#}"), "database write failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ev(seq: i64, kind: &str, payload: serde_json::Value) -> Event {
        Event { seq, ts: "2026-01-01T00:00:00Z".into(), kind: kind.into(), payload }
    }

    async fn fleet() -> (Fleet, Db) {
        let path = std::env::temp_dir().join(format!("po-k-fleet-{}.db", uuid::Uuid::new_v4()));
        let db = db::open(&path).await.unwrap();
        (Fleet::load(db.clone()).await.unwrap(), db)
    }

    fn hello(instance: &str, sids: &[&str]) -> Hello {
        Hello {
            proto: pok_proto::PROTO_VERSION,
            instance: instance.into(),
            info: HostInfo { host: "box".into(), ..Default::default() },
            sessions: sids.iter().map(|s| SessionInfo { session_id: s.to_string(), name: s.to_string(), ..Default::default() }).collect(),
        }
    }

    #[test]
    fn cost_is_a_running_total_that_restarts_after_clear() {
        let mut f = Fold::default();
        let end = |seq, usd: f64| ev(seq, "turn_end", json!({ "total_cost_usd": usd, "usage": { "input_tokens": 10, "output_tokens": 1 } }));
        f.apply(&end(1, 0.10));
        f.apply(&end(2, 0.25));
        assert!((f.cost.total() - 0.25).abs() < 1e-9);
        f.apply(&ev(3, "cleared", json!({})));
        f.apply(&end(4, 0.05));
        assert!((f.cost.total() - 0.30).abs() < 1e-9);
        assert_eq!((f.cost.input_tokens, f.cost.output_tokens), (30, 3));
    }

    #[test]
    fn time_and_reason_follow_the_work() {
        let mut row = Row { host: "box".into(), info: SessionInfo::default(), fold: Fold::default(), last_seq: 0, lost_at: None };
        let step = |row: &mut Row, kind: &str| {
            row.last_seq += 1;
            let ts = format!("T{}", row.last_seq);
            row.fold.apply(&Event { seq: row.last_seq, ts, kind: kind.into(), payload: json!({ "request_id": "r", "tool": "Bash" }) });
            // What the database keeps must be enough to go on.
            row.fold = serde_json::from_str(&serde_json::to_string(&row.fold).unwrap()).unwrap();
            let v = row.view();
            (v.since.unwrap_or_default(), v.stopped.map(|s| s.reason))
        };
        assert_eq!(step(&mut row, "cc_started"), ("T1".into(), None));
        assert_eq!(step(&mut row, "prompt_queued"), ("T2".into(), None));
        assert_eq!(step(&mut row, "user_prompt"), ("T2".into(), None));
        assert_eq!(step(&mut row, "permission_request"), ("T4".into(), Some(Reason::Permission)));
        assert_eq!(step(&mut row, "permission_decision"), ("T2".into(), None), "still the same work");
        assert_eq!(step(&mut row, "autopilot_round"), ("T2".into(), None));
        assert_eq!(step(&mut row, "stop"), ("T7".into(), Some(Reason::Finished)));
        assert_eq!(step(&mut row, "turn_start"), ("T8".into(), None));
        assert_eq!(step(&mut row, "turn_interrupted"), ("T9".into(), Some(Reason::CutOff)));
        assert_eq!(row.fold.stops.len(), 2, "only what may still decide is kept");
        row.lost_at = Some("L".into());
        assert_eq!((row.view().since.as_deref(), row.view().stopped.unwrap().reason), (Some("L"), Reason::Ended));
    }

    #[tokio::test]
    async fn replayed_events_are_stored_once_and_survive_a_restart() {
        let (f, db) = fleet().await;
        let a = f.connect(hello("i1", &["s1"])).await.ok().unwrap();
        assert_eq!(a.have["s1"], 0);
        assert_eq!(f.ingest("box", a.conn, "s1", vec![ev(1, "cc_started", json!({})), ev(2, "user_prompt", json!({}))]).await.unwrap(), Some(2));
        // The ack got lost; the client sends 2 again with 3.
        assert_eq!(f.ingest("box", a.conn, "s1", vec![ev(2, "user_prompt", json!({})), ev(3, "stop", json!({}))]).await.unwrap(), Some(3));
        let seqs: Vec<i64> = db::events_after(&db, "s1", db::View::All, 0, 100).await.unwrap().iter().map(|e| e.seq).collect();
        assert_eq!(seqs, [1, 2, 3]);
        assert_eq!(f.session("s1").unwrap().status(), (Status::Idle, Some(3)));

        let f = Fleet::load(db).await.unwrap();
        assert_eq!(f.session("s1").unwrap().status(), (Status::Idle, Some(3)));
        assert!(!f.host("box").unwrap().connected);
        let a = f.connect(hello("i1", &["s1"])).await.ok().unwrap();
        assert_eq!(a.have["s1"], 3);
    }

    #[tokio::test]
    async fn one_box_per_name_but_reconnects_replace() {
        let (f, _db) = fleet().await;
        let a = f.connect(hello("i1", &[])).await.ok().unwrap();
        assert!(f.connect(hello("i2", &[])).await.is_err_and(|e| e.contains("already connected")));
        let b = f.connect(hello("i1", &[])).await.ok().unwrap();
        assert!(f.ingest("box", a.conn, "s", vec![]).await.is_err(), "the replaced connection must not speak");
        f.disconnected("box", a.conn).await;
        assert!(f.host("box").unwrap().connected, "the old connection's end is not the new one's");
        f.disconnected("box", b.conn).await;
        assert!(!f.host("box").unwrap().connected);
        assert!(f.connect(hello("i2", &[])).await.is_ok(), "a reinstalled box may take its name back");
        let mut bad = hello("i3", &[]);
        bad.info.host = "a/b".into();
        assert!(f.connect(bad).await.is_err());
    }

    #[tokio::test]
    async fn sessions_the_box_lost_end_and_come_back() {
        let (f, _db) = fleet().await;
        f.connect(hello("i1", &["s1", "s2"])).await.ok().unwrap();
        f.connect(hello("i1", &["s2"])).await.ok().unwrap();
        let v = f.session("s1").unwrap().view();
        assert_eq!(v.status, Status::Ended);
        assert!(v.info.ended_at.is_some());
        assert_eq!(f.session("s2").unwrap().view().status, Status::Idle);
        f.connect(hello("i1", &["s1", "s2"])).await.ok().unwrap();
        assert_eq!(f.session("s1").unwrap().view().status, Status::Idle);
    }

    #[tokio::test]
    async fn a_box_cannot_write_another_boxs_session() {
        let (f, _db) = fleet().await;
        let a = f.connect(hello("i1", &["s1"])).await.ok().unwrap();
        let mut other = hello("i2", &["s1"]);
        other.info.host = "other".into();
        let b = f.connect(other.clone()).await.ok().unwrap();
        assert!(b.have.is_empty());
        assert_eq!(f.ingest("other", b.conn, "s1", vec![ev(1, "stop", json!({}))]).await.unwrap(), None);
        let s1 = f.session("s1").unwrap();
        assert_eq!((s1.host.as_str(), s1.last_seq), ("box", 0));

        // Once the owner is gone it counts as renamed, and the session moves.
        f.disconnected("box", a.conn).await;
        let b = f.connect(other).await.ok().unwrap();
        assert_eq!(f.ingest("other", b.conn, "s1", vec![ev(1, "stop", json!({}))]).await.unwrap(), Some(1));
        assert_eq!(f.session("s1").unwrap().host, "other");
    }

    #[tokio::test]
    async fn commands_reach_the_box_and_fail_clearly_without_it() {
        let (f, _db) = fleet().await;
        assert_eq!(f.command("nope", Command::ListDir { path: "/".into() }).await.status, 404);
        let mut a = f.connect(hello("i1", &["s1"])).await.ok().unwrap();
        assert!(matches!(a.frames.recv().await, Some(ServerFrame::Welcome { .. })));
        let f2 = f.clone();
        let call = tokio::spawn(async move { f2.session_command("s1", Command::Interrupt { sid: "s1".into() }).await });
        let Some(ServerFrame::Command { id, .. }) = a.frames.recv().await else { panic!() };
        f.replied("box", a.conn, id, Reply::ok(json!({ "ok": true })));
        assert!(call.await.unwrap().is_ok());

        let f2 = f.clone();
        let call = tokio::spawn(async move { f2.session_command("s1", Command::Interrupt { sid: "s1".into() }).await });
        a.frames.recv().await;
        f.disconnected("box", a.conn).await;
        assert_eq!(call.await.unwrap().status, 502);
        assert_eq!(f.session_command("s1", Command::Interrupt { sid: "s1".into() }).await.status, 502);
    }

    #[tokio::test]
    async fn live_text_is_requested_only_while_someone_looks() {
        let (f, _db) = fleet().await;
        f.watch("s1", true); // opened before the box is back
        let mut a = f.connect(hello("i1", &["s1"])).await.ok().unwrap();
        a.frames.recv().await;
        assert_eq!(a.frames.recv().await, None.or(Some(ServerFrame::Watch { sid: "s1".into(), on: true })));
        f.watch("s1", true);
        f.watch("s1", false);
        assert!(a.frames.try_recv().is_err(), "a second viewer changes nothing");
        f.watch("s1", false);
        assert_eq!(a.frames.recv().await, Some(ServerFrame::Watch { sid: "s1".into(), on: false }));
    }

    #[tokio::test]
    async fn only_ended_sessions_can_be_purged() {
        let (f, db) = fleet().await;
        let a = f.connect(hello("i1", &["s1"])).await.ok().unwrap();
        assert_eq!(f.purge("s1").await.status, 409);
        f.ingest("box", a.conn, "s1", vec![ev(1, "cc_exited", json!({}))]).await.unwrap();
        assert!(f.purge("s1").await.is_ok());
        assert!(f.session("s1").is_none());
        assert!(db::events_after(&db, "s1", db::View::All, 0, 10).await.unwrap().is_empty());
    }
}
