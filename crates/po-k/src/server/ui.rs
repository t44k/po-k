//! The web dashboard: its files, its login, its WebSocket.
//!
//! Whoever gets in here can run commands on boxes, so:
//!   - standalone, the fleet token is exchanged for a cookie scripts cannot
//!     read and other sites cannot send (`HttpOnly`, `SameSite=Strict`,
//!     limited to `<prefix>/ui`); an embedding program signs people in its
//!     own way ([`crate::auth::Auth::dashboard`]);
//!   - the WebSocket also checks `Origin`, because browsers let any page open
//!     one;
//!   - the page runs under a Content-Security-Policy without inline script
//!     beyond the one loader the build produced.
//!
//! Every link of the page is relative, so it works under any path prefix.

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, OriginalUri, Path, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use pok_proto::{Reply, UiFrame, UiRequest, MAX_FRAME_BYTES};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;

use super::db::{self, View};
use super::http::body::PokJson;
use super::AppState;
use crate::auth::{Principal, COOKIE, LOGIN_DAYS};

/// Events sent when a session is opened, and per "load older".
const PAGE: i64 = 200;
const PING_EVERY: Duration = Duration::from_secs(20);
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

// ---- login ----

/// `Path=<prefix>/ui`, from where the login was posted to.
fn set_cookie(headers: &HeaderMap, original: &Uri, value: &str, max_age: u64) -> HeaderValue {
    // Behind a TLS proxy the cookie must never travel in the clear.
    let https = headers.get("x-forwarded-proto").is_some_and(|v| v == "https");
    let secure = if https { "; Secure" } else { "" };
    let path = original.path().rsplit_once("/ui/").map(|(prefix, _)| format!("{prefix}/ui")).unwrap_or_else(|| "/ui".into());
    format!("{COOKIE}={value}; Path={path}; Max-Age={max_age}; HttpOnly; SameSite=Strict{secure}").parse().expect("cookie")
}

/// `POST /ui/login`
#[derive(Deserialize, JsonSchema)]
pub struct LoginBody {
    /// The fleet token.
    pub token: String,
}

pub async fn login(State(state): State<AppState>, OriginalUri(original): OriginalUri, headers: HeaderMap, PokJson(body): PokJson<LoginBody>) -> Response {
    if !same_origin(&headers) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "cross-origin request" }))).into_response();
    }
    match state.auth.login(&body.token) {
        Ok(value) => {
            let cookie = set_cookie(&headers, &original, &value, LOGIN_DAYS * 86_400);
            ([(header::SET_COOKIE, cookie)], Json(json!({ "ok": true }))).into_response()
        }
        Err(denied) => {
            if denied.status == StatusCode::UNAUTHORIZED {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            denied.into_response()
        }
    }
}

pub async fn logout(OriginalUri(original): OriginalUri, headers: HeaderMap) -> Response {
    ([(header::SET_COOKIE, set_cookie(&headers, &original, "", 0))], Json(json!({ "ok": true }))).into_response()
}

/// `GET /ui/session`: is this browser logged in? Answers 200 either way, so
/// the page can ask without an error in the console.
pub async fn whoami(State(state): State<AppState>, req: Request) -> Json<Value> {
    let (parts, _) = req.into_parts();
    Json(json!({
        "logged_in": state.auth.dashboard(&parts).is_ok(),
        "login_url": state.auth.login_url(),
        "version": crate::version::VERSION,
    }))
}

/// `GET /ui/images/{sid}/{image_id}`: a picture of a conversation this browser
/// may see. Under `/ui`, so the login cookie comes along.
pub async fn image(State(state): State<AppState>, Path((sid, id)): Path<(String, String)>, req: Request) -> Response {
    let (parts, _) = req.into_parts();
    match state.auth.dashboard(&parts) {
        Err(denied) => denied.into_response(),
        Ok(who) if !state.fleet.sees_session(&who, &sid) => (StatusCode::NOT_FOUND, Json(json!({ "error": "not found" }))).into_response(),
        Ok(_) => super::http::sessions::image_response(&state, &sid, &id).await,
    }
}

/// Does the request come from our own page? Browsers always send `Origin` on
/// WebSockets and POSTs, and pages cannot forge it.
fn same_origin(headers: &HeaderMap) -> bool {
    let get = |k: &str| headers.get(k).and_then(|v| v.to_str().ok());
    let Some(origin) = get("origin").and_then(|o| o.split_once("://")).map(|(_, h)| h) else { return false };
    [get("host"), get("x-forwarded-host")].into_iter().flatten().any(|h| h.eq_ignore_ascii_case(origin))
}

// ---- files ----

/// `crates/pok-web/dist`, or wherever `POK_WEB_DIST` said (see `build.rs`).
#[derive(rust_embed::RustEmbed)]
#[folder = "$POK_WEB_DIST"]
#[allow_missing = true]
struct Dist;

const NOT_BUILT: &str = "<!doctype html><meta charset=utf-8><title>po-k</title><p>This po-k was built without the dashboard. \
Build it with <code>mise run build</code>. The HTTP API works: see <a href=\"help\">help</a>.</p>";

/// Serves the dashboard for everything that is not an API route.
pub async fn asset(state: &AppState, uri: &Uri, headers: &HeaderMap) -> Option<Response> {
    let path = uri.path().trim_start_matches('/');
    if path.is_empty() || path == "index.html" {
        return Some(index(state));
    }
    let file = Dist::get(path)?;
    let etag = format!("\"{}\"", file.metadata.sha256_hash()[..16].iter().map(|b| format!("{b:02x}")).collect::<String>());
    if headers.get(header::IF_NONE_MATCH).is_some_and(|v| v.as_bytes() == etag.as_bytes()) {
        return Some(StatusCode::NOT_MODIFIED.into_response());
    }
    let kind = match path.rsplit('.').next() {
        Some("js") => "text/javascript",
        Some("wasm") => "application/wasm",
        Some("css") => "text/css",
        Some("svg") => "image/svg+xml",
        Some("html") => "text/html; charset=utf-8",
        _ => "application/octet-stream",
    };
    // Trunk puts a content hash into the names, so a name never changes meaning.
    let cache = "public, max-age=31536000, immutable";
    Some(
        Response::builder()
            .header(header::CONTENT_TYPE, kind)
            .header(header::CACHE_CONTROL, cache)
            .header(header::ETAG, etag)
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .body(Body::from(file.data.into_owned()))
            .expect("response"),
    )
}

fn index(state: &AppState) -> Response {
    let html = Dist::get("index.html").map(|f| String::from_utf8_lossy(&f.data).into_owned());
    let html = html.map(|h| with_settings(state, h)).unwrap_or_else(|| NOT_BUILT.to_string());
    let csp = csp(&html);
    Response::builder()
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::CONTENT_SECURITY_POLICY, csp)
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::REFERRER_POLICY, "no-referrer")
        .body(Body::from(html))
        .expect("response")
}

/// What the page cannot know by itself, as `<meta>` tags: where people sign
/// in when it is not here, and what to tell them about connecting boxes.
fn with_settings(state: &AppState, html: String) -> String {
    let mut tags = String::new();
    for (name, value) in [("pok-login", state.auth.login_url()), ("pok-client-hint", state.client_hint.as_deref().map(str::to_string))] {
        if let Some(v) = value {
            tags.push_str(&format!("<meta name=\"{name}\" content=\"{}\" />", attribute(&v)));
        }
    }
    match html.find("</head>") {
        Some(i) if !tags.is_empty() => format!("{}{tags}{}", &html[..i], &html[i..]),
        _ => html,
    }
}

fn attribute(v: &str) -> String {
    v.replace('&', "&amp;").replace('"', "&quot;").replace('<', "&lt;").replace('>', "&gt;")
}

/// Scripts: our own files, WebAssembly, and exactly the inline loader in this
/// index.html. Images and fonts: nothing from elsewhere, so a transcript
/// cannot make the browser call home.
fn csp(html: &str) -> String {
    let mut hashes = String::new();
    let mut rest = html;
    while let Some(i) = rest.find("<script") {
        rest = &rest[i..];
        let (Some(open), Some(close)) = (rest.find('>'), rest.find("</script>")) else { break };
        if close > open + 1 && !rest[..open].contains(" src=") {
            hashes.push_str(&format!(" 'sha256-{}'", STANDARD.encode(Sha256::digest(&rest[open + 1..close]))));
        }
        rest = &rest[close + 1..];
    }
    format!(
        "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'{hashes}; style-src 'self' 'unsafe-inline'; img-src 'self' data:; \
         connect-src 'self'; font-src 'self'; manifest-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    )
}

// ---- live connection ----

pub async fn ws(State(state): State<AppState>, req: Request) -> Response {
    let (mut parts, _) = req.into_parts();
    if !same_origin(&parts.headers) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "cross-origin WebSocket" }))).into_response();
    }
    let who = match state.auth.dashboard(&parts) {
        Ok(p) => p,
        Err(denied) => return denied.into_response(),
    };
    let ws = match WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
        Ok(ws) => ws,
        Err(e) => return e.into_response(),
    };
    ws.max_message_size(MAX_FRAME_BYTES).max_frame_size(MAX_FRAME_BYTES).on_upgrade(move |ws| run(state, ws, who))
}

async fn run(state: AppState, ws: WebSocket, who: Principal) {
    let mut opened = Opened { state: state.clone(), sids: HashSet::new() };
    // Subscribe before the snapshot: whatever changes in between arrives twice
    // rather than never.
    let mut news = state.fleet.subscribe();
    let (mut sink, mut stream) = ws.split();
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<UiFrame>();
    let snapshot =
        UiFrame::Snapshot { version: crate::version::VERSION.into(), hosts: state.fleet.hosts_for(&who), sessions: state.fleet.sessions_for(None, &who) };
    if send(&mut sink, &snapshot).await.is_err() {
        return;
    }
    let mut ping = tokio::time::interval(PING_EVERY);
    loop {
        let sent = tokio::select! {
            m = stream.next() => {
                let t = match m {
                    Some(Ok(Message::Text(t))) => t,
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                    Some(Ok(_)) => continue,
                };
                let Ok(req) = serde_json::from_str::<UiRequest>(&t) else {
                    tracing::debug!("unreadable frame from a dashboard");
                    return;
                };
                match request(&state, &who, &mut opened, &reply_tx, req).await {
                    Some(f) => send(&mut sink, &f).await,
                    None => Ok(()),
                }
            }
            n = news.recv() => match n {
                Ok(b) if who.permits(b.owner.as_deref()) && b.sid.as_ref().is_none_or(|s| opened.sids.contains(s)) => send(&mut sink, &b.frame).await,
                Ok(_) => Ok(()),
                Err(RecvError::Lagged(_)) => send(&mut sink, &UiFrame::Resync).await,
                Err(RecvError::Closed) => return,
            },
            Some(f) = replies.recv() => send(&mut sink, &f).await,
            _ = ping.tick() => {
                match tokio::time::timeout(SEND_TIMEOUT, sink.send(Message::Ping(Default::default()))).await {
                    Ok(Ok(())) => Ok(()),
                    _ => Err(()),
                }
            }
        };
        if sent.is_err() {
            return;
        }
    }
}

type Sink = futures::stream::SplitSink<WebSocket, Message>;

async fn send(sink: &mut Sink, frame: &UiFrame) -> Result<(), ()> {
    let text = serde_json::to_string(frame).map_err(|_| ())?;
    match tokio::time::timeout(SEND_TIMEOUT, sink.send(Message::Text(text.into()))).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(()),
    }
}

/// Sessions this dashboard looks at; releases them however the connection ends.
struct Opened {
    state: AppState,
    sids: HashSet<String>,
}

impl Drop for Opened {
    fn drop(&mut self) {
        for sid in &self.sids {
            self.state.fleet.watch(sid, false);
        }
    }
}

fn unknown(id: u64, what: &str) -> Option<UiFrame> {
    Some(UiFrame::Reply { id, reply: Reply::error(404, format!("{what} not found")) })
}

async fn request(state: &AppState, who: &Principal, opened: &mut Opened, replies: &mpsc::UnboundedSender<UiFrame>, req: UiRequest) -> Option<UiFrame> {
    // What this dashboard may not see does not exist for it.
    match &req {
        UiRequest::Open { sid, .. } | UiRequest::Older { sid, .. } if !state.fleet.sees_session(who, sid) => return None,
        UiRequest::Purge { id, sid } if !state.fleet.sees_session(who, sid) => return unknown(*id, &format!("session {sid}")),
        UiRequest::ForgetHost { id, host } if !state.fleet.sees_host(who, host) => return unknown(*id, &format!("host {host:?}")),
        UiRequest::Command { id, host, command } => match command.sid() {
            Some(sid) if !state.fleet.sees_session(who, sid) => return unknown(*id, &format!("session {sid}")),
            None if !state.fleet.sees_host(who, host) => return unknown(*id, &format!("host {host:?}")),
            _ => {}
        },
        _ => {}
    }
    match req {
        UiRequest::Open { sid, since } => {
            if opened.sids.insert(sid.clone()) {
                state.fleet.watch(&sid, true);
            }
            let latest = async |sid: &str| db::events_before(&state.db, sid, View::All, i64::MAX, PAGE).await.unwrap_or_default();
            let frame = match since {
                // Back after a lost connection: the rest, unless it is long.
                Some(seq) => {
                    let events = db::events_after(&state.db, &sid, View::All, seq, PAGE + 1).await.unwrap_or_default();
                    if events.len() as i64 <= PAGE {
                        return Some(UiFrame::Events { sid, events });
                    }
                    latest(&sid).await
                }
                None => latest(&sid).await,
            };
            let more = frame.first().is_some_and(|e| e.seq > 1);
            Some(UiFrame::Page { sid, events: frame, more })
        }
        UiRequest::Close { sid } => {
            if opened.sids.remove(&sid) {
                state.fleet.watch(&sid, false);
            }
            None
        }
        UiRequest::Older { sid, before } => {
            let events = db::events_before(&state.db, &sid, View::All, before, PAGE).await.unwrap_or_default();
            let more = events.len() as i64 == PAGE;
            Some(UiFrame::Older { sid, events, more })
        }
        UiRequest::Command { id, host, command } => {
            // Not awaited here: a slow box must not freeze the page.
            let (fleet, replies) = (state.fleet.clone(), replies.clone());
            tokio::spawn(async move {
                let reply = match command.sid().map(str::to_string) {
                    Some(sid) => fleet.session_command(&sid, command).await,
                    None => fleet.command(&host, command).await,
                };
                let _ = replies.send(UiFrame::Reply { id, reply });
            });
            None
        }
        UiRequest::Purge { id, sid } => Some(UiFrame::Reply { id, reply: state.fleet.purge(&sid).await }),
        UiRequest::ForgetHost { id, host } => {
            let reply = match state.fleet.forget_host(&host).await {
                true => Reply::ok(json!({ "ok": true })),
                false => Reply::error(409, "only a known host that is offline can be forgotten"),
            };
            Some(UiFrame::Reply { id, reply })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origin_must_be_ours() {
        let h = |pairs: &[(&'static str, &str)]| {
            let mut m = HeaderMap::new();
            for (k, v) in pairs {
                m.insert(*k, v.parse().unwrap());
            }
            m
        };
        assert!(same_origin(&h(&[("origin", "http://box:13658"), ("host", "box:13658")])));
        assert!(same_origin(&h(&[("origin", "https://pok.example.com"), ("host", "127.0.0.1:13658"), ("x-forwarded-host", "pok.example.com")])));
        assert!(!same_origin(&h(&[("origin", "https://evil.example"), ("host", "box:13658")])));
        assert!(!same_origin(&h(&[("origin", "null"), ("host", "box:13658")])));
        assert!(!same_origin(&h(&[("host", "box:13658")])));
    }

    #[tokio::test]
    async fn the_page_is_there_and_unknown_files_are_not() {
        let h = HeaderMap::new();
        let state = crate::server::http::test_support::test_state().await;
        let page = asset(&state, &Uri::from_static("/"), &h).await.unwrap();
        assert!(page.headers()[header::CONTENT_SECURITY_POLICY].to_str().unwrap().starts_with("default-src 'none'"));
        for path in ["/nope.js", "/../Cargo.toml", "/%2e%2e/Cargo.toml", "/../src/main.rs"] {
            assert!(asset(&state, &Uri::try_from(path).unwrap(), &h).await.is_none(), "{path}");
        }
    }

    #[tokio::test]
    async fn settings_go_into_the_head_escaped() {
        let mut state = crate::server::http::test_support::test_state().await;
        let html = "<html><head><title>x</title></head><body></body></html>".to_string();
        assert_eq!(with_settings(&state, html.clone()), html, "nothing to say: unchanged");
        state.client_hint = Some("<b>\"x\"</b> & co".into());
        let out = with_settings(&state, html);
        assert!(out.contains("<meta name=\"pok-client-hint\" content=\"&lt;b&gt;&quot;x&quot;&lt;/b&gt; &amp; co\" /></head>"), "{out}");
    }

    #[test]
    fn the_cookie_lives_under_the_prefix() {
        let h = HeaderMap::new();
        let at = |p: &'static str| set_cookie(&h, &Uri::from_static(p), "v", 1).to_str().unwrap().to_string();
        assert!(at("/ui/login").contains("Path=/ui;"));
        assert!(at("/pok/ui/login").contains("Path=/pok/ui;"));
    }

    #[test]
    fn csp_allows_exactly_the_inline_loader() {
        let html = r#"<head><script type="module">import x from '/a.js';</script><script src="/b.js"></script></head>"#;
        let p = csp(html);
        let hash = STANDARD.encode(Sha256::digest("import x from '/a.js';"));
        assert!(p.contains(&format!("'sha256-{hash}'")), "{p}");
        assert_eq!(p.matches("sha256-").count(), 1);
        assert!(!p.split(';').find(|d| d.contains("script-src")).unwrap().contains("unsafe-inline"));
    }
}
