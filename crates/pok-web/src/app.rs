//! What the page knows, and the connection that keeps it up to date.

use futures::channel::{mpsc, oneshot};
use futures::{FutureExt, SinkExt, StreamExt};
use gloo_net::http::Request;
use gloo_net::websocket::{futures::WebSocket, Message};
use gloo_timers::future::TimeoutFuture;
use leptos::ev;
use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{kinds, Command, Delta, Event, HostView, Reply, SessionView, Status, UiFrame, UiRequest, UI_WS_PATH};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::notify::Notifier;
use crate::transcript::Events;
use crate::util::{base_path, setting};
use crate::view::files::{ignore_stray_drops, Picked};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    Connecting,
    /// The server wants the token first.
    LoggedOut,
    Live,
    /// Was live; trying to get back.
    Lost,
}

/// What the address bar says after `#`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    Home,
    /// Box and directory to start with.
    New { host: Option<String>, cwd: Option<String> },
    Session(String),
    Host(String),
}

impl Route {
    pub fn parse(hash: &str) -> Route {
        let path = hash.trim_start_matches('#').trim_start_matches('/');
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        let param = |key: &str| {
            let v = query.split('&').filter_map(|p| p.split_once('=')).find(|(k, _)| *k == key)?.1;
            decode(v).filter(|v| !v.is_empty())
        };
        match path.split_once('/') {
            Some(("session", sid)) if !sid.is_empty() => Route::Session(sid.into()),
            Some(("box", host)) if !host.is_empty() => Route::Host(decode(host).unwrap_or_default()),
            _ if path == "new" => Route::New { host: param("box"), cwd: param("dir") },
            _ => Route::Home,
        }
    }

    pub fn href(&self) -> String {
        let enc = |s: &str| String::from(js_sys::encode_uri_component(s));
        match self {
            Route::Home => "#/".into(),
            Route::Session(sid) => format!("#/session/{sid}"),
            Route::Host(h) => format!("#/box/{}", enc(h)),
            Route::New { host, cwd } => {
                let q: Vec<String> = [("box", host), ("dir", cwd)].into_iter().filter_map(|(k, v)| Some(format!("{k}={}", enc(v.as_ref()?)))).collect();
                if q.is_empty() { "#/new".into() } else { format!("#/new?{}", q.join("&")) }
            }
        }
    }
}

fn decode(s: &str) -> Option<String> {
    if !s.contains('%') {
        return Some(s.into());
    }
    js_sys::decode_uri_component(s).ok().map(String::from)
}

/// The event log of the session on screen.
#[derive(Debug, Clone, Default)]
pub struct Log {
    pub sid: String,
    pub events: Events,
    /// Older events exist on the server.
    pub more: bool,
    /// The first page has arrived.
    pub loaded: bool,
    pub loading_older: bool,
}

impl Log {
    fn add(&mut self, events: Vec<Event>) {
        for e in events {
            self.events.entry(e.seq).or_insert_with(|| Arc::new(e));
        }
    }
}

/// Text that is being written right now.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Live {
    pub text: String,
    pub thinking: String,
    pub tool: Option<String>,
    pub note: Option<String>,
}

impl Live {
    fn delta(&mut self, d: Delta) {
        if !matches!(d, Delta::Note { .. }) {
            self.note = None;
        }
        match d {
            Delta::Start => *self = Live::default(),
            Delta::Text { text } => self.text.push_str(&text),
            Delta::Thinking { text } => self.thinking.push_str(&text),
            Delta::Tool { name } => self.tool = Some(name),
            Delta::Note { text } => self.note = Some(text),
        }
    }

    /// The finished thing arrived as an event; stop showing the draft.
    fn event(&mut self, e: &Event) {
        // Subagents write in parallel; their messages end no draft of ours.
        if e.payload.get("parent_tool_use_id").is_some() {
            return;
        }
        match e.kind.as_str() {
            kinds::ASSISTANT_MESSAGE => self.text.clear(),
            kinds::THINKING => self.thinking.clear(),
            kinds::TOOL_USE | kinds::USER_QUESTION | kinds::PERMISSION_REQUEST => self.tool = None,
            kinds::STOP | kinds::TURN_INTERRUPTED | kinds::CC_STOPPED | kinds::CC_EXITED | kinds::CLEARED | kinds::AUTOPILOT_ROUND => {
                *self = Live::default()
            }
            _ => {}
        }
    }
}

/// A message that has not been sent.
#[derive(Debug, Clone, Default)]
pub struct Draft {
    pub text: String,
    pub files: Vec<Arc<Picked>>,
}

#[derive(Clone, Copy)]
pub struct App {
    pub link: RwSignal<Link>,
    pub version: RwSignal<String>,
    pub hosts: RwSignal<BTreeMap<String, HostView>>,
    pub sessions: RwSignal<BTreeMap<String, SessionView>>,
    /// The first snapshot has arrived.
    pub ready: RwSignal<bool>,
    pub route: RwSignal<Route>,
    pub log: RwSignal<Log>,
    pub live: RwSignal<Live>,
    pub drafts: StoredValue<HashMap<String, Draft>>,
    /// The time, once per second.
    pub tick: RwSignal<f64>,
    pub notifier: Notifier,
    /// Show the background tasks next to the conversation, and this one open
    /// (if the session has it).
    pub panel: RwSignal<bool>,
    pub task: RwSignal<Option<String>>,
    out: StoredValue<Option<mpsc::UnboundedSender<UiRequest>>>,
    waiting: StoredValue<HashMap<u64, oneshot::Sender<Reply>>>,
    next_id: StoredValue<u64>,
    /// Ends the current connection or the pause before the next one.
    kick: StoredValue<Option<oneshot::Sender<()>>>,
}

pub fn app() -> App {
    expect_context()
}

pub fn now() -> f64 {
    js_sys::Date::now()
}

impl App {
    /// Create the state, follow the address bar and connect.
    pub fn start() -> App {
        let me = App {
            link: RwSignal::new(Link::Connecting),
            version: RwSignal::new(String::new()),
            hosts: RwSignal::default(),
            sessions: RwSignal::default(),
            ready: RwSignal::new(false),
            route: RwSignal::new(Route::parse(&window().location().hash().unwrap_or_default())),
            log: RwSignal::default(),
            live: RwSignal::default(),
            drafts: StoredValue::default(),
            tick: RwSignal::new(now()),
            notifier: Notifier::new(),
            panel: RwSignal::new(false),
            task: RwSignal::new(None),
            out: StoredValue::new(None),
            waiting: StoredValue::default(),
            next_id: StoredValue::new(1),
            kick: StoredValue::new(None),
        };
        window_event_listener(ev::hashchange, move |_| {
            me.route.set(Route::parse(&window().location().hash().unwrap_or_default()));
        });
        // After a laptop wakes up the old connection may look alive for a
        // long time without being it.
        let hidden_at = StoredValue::new(None::<f64>);
        document_event_listener("visibilitychange", move || {
            if document().visibility_state() == web_sys::VisibilityState::Hidden {
                hidden_at.set_value(Some(now()));
            } else if hidden_at.get_value().is_some_and(|t| now() - t > 60_000.0) {
                me.reconnect();
            }
        });
        window_event_listener(ev::online, move |_| me.reconnect());
        ignore_stray_drops();
        set_interval(move || me.tick.set(now()), std::time::Duration::from_secs(1));

        Effect::new(move |before: Option<Option<String>>| {
            let sid = match me.route.get() {
                Route::Session(sid) => Some(sid),
                _ => None,
            };
            if before.as_ref() != Some(&sid) {
                if let Some(old) = before.flatten() {
                    me.send(UiRequest::Close { sid: old });
                }
                me.log.set(Log { sid: sid.clone().unwrap_or_default(), ..Default::default() });
                me.live.set(Live::default());
                if let Some(sid) = &sid {
                    me.notifier.close(sid);
                    me.send(UiRequest::Open { sid: sid.clone(), since: None });
                }
            }
            sid
        });
        // Whoever waits for you shows in the browser tab, in front of the
        // name the page came with (po-k's, or an embedding program's).
        let title = match document().title() {
            t if t.trim().is_empty() => "po-k".to_string(),
            t => t,
        };
        Effect::new(move |_| {
            let n = me.sessions.with(|s| s.values().filter(|s| s.status == Status::AwaitingInput).count());
            document().set_title(&if n > 0 { format!("({n}) {title}") } else { title.clone() });
        });
        me.connect();
        me
    }

    pub fn go(&self, r: Route) {
        let _ = window().location().set_hash(&r.href());
    }

    /// Show a background task of a session.
    pub fn open_task(&self, sid: String, task: String) {
        self.task.set(Some(task));
        self.panel.set(true);
        self.go(Route::Session(sid));
    }

    // ---- notifications ----

    /// Tell about a session that has stopped, unless you are looking at it.
    fn news(&self, before: Option<&SessionView>, now: &SessionView) {
        let sid = &now.info.session_id;
        match before.and_then(|b| now.stopped_since(b)) {
            Some(why) => {
                let here = self.route.with_untracked(|r| matches!(r, Route::Session(s) if s == sid));
                if !(here && document().has_focus().unwrap_or(false)) {
                    self.notifier.stopped(now, why);
                }
            }
            // Somebody has answered, maybe on another device.
            None if now.status == Status::Working => self.notifier.close(sid),
            None => {}
        }
    }

    /// A box that stays away takes the work on it along.
    fn host_gone(self, host: HostView) {
        spawn_local(async move {
            TimeoutFuture::new(30_000).await;
            let name = &host.info.host;
            let still = self.hosts.with_untracked(|h| h.get(name).is_some_and(|h| !h.connected && h.last_seen_at == host.last_seen_at));
            let working: Vec<String> = self.sessions.with_untracked(|s| {
                s.values().filter(|s| s.host == *name && s.status == Status::Working).map(|s| s.info.name.clone()).collect()
            });
            if still && !working.is_empty() && self.link.get_untracked() == Link::Live {
                self.notifier.host_gone(name, &working);
            }
        });
    }

    // ---- asking the server ----

    fn send(&self, r: UiRequest) {
        self.out.with_value(|o| {
            if let Some(o) = o {
                let _ = o.unbounded_send(r);
            }
        });
    }

    async fn ask(self, request: impl FnOnce(u64) -> UiRequest) -> Result<Value, String> {
        if self.link.get_untracked() != Link::Live {
            return Err("Not connected to the server right now".into());
        }
        let id = self.next_id.get_value();
        self.next_id.set_value(id + 1);
        let (tx, rx) = oneshot::channel();
        self.waiting.update_value(|w| {
            w.insert(id, tx);
        });
        self.send(request(id));
        match rx.await {
            Ok(r) if r.is_ok() => Ok(r.body),
            Ok(r) => Err(r.error_text()),
            Err(_) => Err("The connection was lost before an answer came".into()),
        }
    }

    /// Run a command on a box (the session's box, if it is about a session).
    pub async fn command(self, host: &str, command: Command) -> Result<Value, String> {
        let host = host.to_string();
        self.ask(|id| UiRequest::Command { id, host, command }).await
    }

    pub async fn purge(self, sid: String) -> Result<Value, String> {
        self.ask(|id| UiRequest::Purge { id, sid }).await
    }

    pub async fn forget_host(self, host: String) -> Result<Value, String> {
        self.ask(|id| UiRequest::ForgetHost { id, host }).await
    }

    pub fn load_older(&self) {
        let before = self.log.with_untracked(|l| (l.more && !l.loading_older).then(|| l.events.keys().next().copied()).flatten());
        if let Some(before) = before {
            self.log.update(|l| l.loading_older = true);
            self.send(UiRequest::Older { sid: self.log.with_untracked(|l| l.sid.clone()), before });
        }
    }

    // ---- login ----

    pub async fn login(self, token: String) -> Result<(), String> {
        let req = Request::post("ui/login").json(&json!({ "token": token })).map_err(|e| e.to_string())?;
        let resp = req.send().await.map_err(|_| "The server does not answer".to_string())?;
        if !resp.ok() {
            let body: Value = resp.json().await.unwrap_or_default();
            return Err(match resp.status() {
                401 => "That is not the token of this server".into(),
                s => body["error"].as_str().map(str::to_string).unwrap_or(format!("HTTP {s}")),
            });
        }
        self.connect();
        Ok(())
    }

    pub async fn logout(self) {
        let _ = Request::post("ui/logout").send().await;
        let _ = window().location().reload();
    }

    // ---- connection ----

    fn reconnect(&self) {
        if let Some(k) = self.kick.try_update_value(Option::take).flatten() {
            let _ = k.send(());
        }
    }

    fn connect(self) {
        self.link.set(Link::Connecting);
        spawn_local(async move {
            let mut pause = 500;
            loop {
                // A refused WebSocket tells a page nothing, so ask first.
                let who: Option<Value> = match Request::get("ui/session").send().await {
                    Ok(r) if r.ok() => r.json().await.ok(),
                    // A program that embeds po-k may answer for it.
                    Ok(r) if r.status() == 401 => Some(json!({ "logged_in": false })),
                    _ => None,
                };
                if let Some(who) = who.as_ref().filter(|w| w["logged_in"] == false) {
                    // Signing in happens elsewhere: go there.
                    if let Some(url) = setting("pok-login").or_else(|| who["login_url"].as_str().map(str::to_string)) {
                        let _ = window().location().assign(&url);
                        return;
                    }
                    self.link.set(Link::LoggedOut);
                    return;
                }
                let (kick, kicked) = oneshot::channel();
                self.kick.set_value(Some(kick));
                let mut kicked = kicked.fuse();
                if who.is_some() && self.session(&mut kicked).await {
                    pause = 500;
                }
                self.out.set_value(None);
                self.waiting.update_value(HashMap::clear);
                self.link.set(if self.ready.get_untracked() { Link::Lost } else { Link::Connecting });
                futures::select! {
                    _ = kicked => {}
                    _ = TimeoutFuture::new(pause).fuse() => {}
                }
                pause = (pause * 2).min(10_000);
            }
        });
    }

    /// One connection, until it ends. Returns whether it ever worked.
    async fn session(self, mut kicked: &mut futures::future::Fuse<oneshot::Receiver<()>>) -> bool {
        let loc = window().location();
        let scheme = if loc.protocol().as_deref() == Ok("https:") { "wss" } else { "ws" };
        let url = format!("{scheme}://{}{}{}", loc.host().unwrap_or_default(), base_path(), UI_WS_PATH.trim_start_matches('/'));
        let Ok(ws) = WebSocket::open(&url) else { return false };
        let (mut sink, stream) = ws.split();
        let mut stream = stream.fuse();
        let (tx, mut requests) = mpsc::unbounded::<UiRequest>();
        let mut worked = false;
        loop {
            futures::select! {
                _ = kicked => return worked,
                r = requests.next() => {
                    let Some(r) = r else { return worked };
                    let text = serde_json::to_string(&r).expect("request");
                    if sink.send(Message::Text(text)).await.is_err() {
                        return worked;
                    }
                }
                m = stream.next() => {
                    let Some(Ok(Message::Text(t))) = m else { return worked };
                    let frame = match serde_json::from_str(&t) {
                        Ok(f) => f,
                        Err(e) => {
                            leptos::logging::error!("unreadable frame from the server: {e}");
                            return worked;
                        }
                    };
                    match frame {
                        UiFrame::Resync => return worked,
                        UiFrame::Snapshot { version, hosts, sessions } => {
                            worked = true;
                            self.out.set_value(Some(tx.clone()));
                            self.snapshot(version, hosts, sessions);
                        }
                        f => self.frame(f),
                    }
                }
            }
        }
    }

    fn snapshot(&self, version: String, hosts: Vec<HostView>, sessions: Vec<SessionView>) {
        let old = self.version.get_untracked();
        if !old.is_empty() && old != version {
            // The server was upgraded; this page is the old one.
            let _ = window().location().reload();
            return;
        }
        self.version.set(version);
        // What happened while the connection was down.
        self.sessions.with_untracked(|old| sessions.iter().for_each(|s| self.news(old.get(&s.info.session_id), s)));
        self.hosts.set(hosts.into_iter().map(|h| (h.info.host.clone(), h)).collect());
        self.sessions.set(sessions.into_iter().map(|s| (s.info.session_id.clone(), s)).collect());
        let (sid, since) = self.log.with_untracked(|l| (l.sid.clone(), l.events.keys().last().copied().filter(|_| l.loaded)));
        if !sid.is_empty() {
            self.live.set(Live::default());
            self.log.update(|l| l.loading_older = false);
            self.send(UiRequest::Open { sid, since });
        }
        self.link.set(Link::Live);
        self.ready.set(true);
    }

    fn frame(&self, f: UiFrame) {
        let on_screen = |sid: &str| self.log.with_untracked(|l| l.sid == sid);
        match f {
            UiFrame::Host { host } => {
                let name = host.info.host.clone();
                if host.connected {
                    self.notifier.close(&format!("box {name}"));
                } else if self.hosts.with_untracked(|h| h.get(&name).is_some_and(|h| h.connected)) {
                    self.host_gone((*host).clone());
                }
                self.hosts.update(|h| {
                    h.insert(name, *host);
                });
            }
            UiFrame::HostRemoved { host } => self.hosts.update(|h| {
                h.remove(&host);
            }),
            UiFrame::Session { session } => {
                self.sessions.with_untracked(|s| self.news(s.get(&session.info.session_id), &session));
                self.sessions.update(|s| {
                    s.insert(session.info.session_id.clone(), *session);
                });
            }
            UiFrame::SessionRemoved { sid } => {
                self.sessions.update(|s| {
                    s.remove(&sid);
                });
                if on_screen(&sid) {
                    self.go(Route::Home);
                }
            }
            UiFrame::Page { sid, events, more } if on_screen(&sid) => self.log.update(|l| {
                l.events.clear();
                l.add(events);
                l.more = more;
                l.loaded = true;
            }),
            UiFrame::Events { sid, events } if on_screen(&sid) => {
                self.live.update(|l| events.iter().for_each(|e| l.event(e)));
                // Events before the page they follow would leave a gap.
                if self.log.with_untracked(|l| l.loaded) && !events.is_empty() {
                    self.log.update(|l| l.add(events));
                }
            }
            UiFrame::Older { sid, events, more } if on_screen(&sid) => self.log.update(|l| {
                l.add(events);
                l.more = more;
                l.loading_older = false;
            }),
            UiFrame::Delta { sid, delta } if on_screen(&sid) => self.live.update(|l| l.delta(delta)),
            UiFrame::Reply { id, reply } => {
                if let Some(tx) = self.waiting.try_update_value(|w| w.remove(&id)).flatten() {
                    let _ = tx.send(reply);
                }
            }
            _ => {}
        }
    }
}

fn document_event_listener(name: &'static str, f: impl Fn() + 'static) {
    use wasm_bindgen::{closure::Closure, JsCast};
    let c = Closure::<dyn Fn()>::new(f);
    let _ = document().add_event_listener_with_callback(name, c.as_ref().unchecked_ref());
    c.forget(); // lives as long as the page
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses() {
        assert_eq!(Route::parse(""), Route::Home);
        assert_eq!(Route::parse("#/session/ab-1"), Route::Session("ab-1".into()));
        assert_eq!(Route::parse("#/box/dev"), Route::Host("dev".into()));
        assert_eq!(Route::parse("#/new?box=dev&dir=/w"), Route::New { host: Some("dev".into()), cwd: Some("/w".into()) });
        assert_eq!(Route::parse("#/new"), Route::New { host: None, cwd: None });
        assert_eq!(Route::parse("#/nonsense/x"), Route::Home);
    }

    #[test]
    fn a_draft_disappears_when_the_message_is_there() {
        let ev = |kind: &str, payload: Value| Event { seq: 1, ts: String::new(), kind: kind.into(), payload };
        let mut l = Live::default();
        l.delta(Delta::Text { text: "Hel".into() });
        l.delta(Delta::Text { text: "lo".into() });
        l.event(&ev("assistant_message", json!({ "parent_tool_use_id": "t" })));
        assert_eq!(l.text, "Hello");
        l.event(&ev("assistant_message", json!({})));
        assert_eq!(l.text, "");
        l.delta(Delta::Tool { name: "Bash".into() });
        l.event(&ev("stop", json!({})));
        assert_eq!(l, Live::default());
    }
}
