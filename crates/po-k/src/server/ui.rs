//! The web dashboard: its files, its login, its WebSocket.
//!
//! Whoever gets in here can run commands on every box, so:
//!   - the fleet token is exchanged for a cookie scripts cannot read and other
//!     sites cannot send (`HttpOnly`, `SameSite=Strict`, limited to `/ui`);
//!   - the WebSocket also checks `Origin`, because browsers let any page open
//!     one;
//!   - the page runs under a Content-Security-Policy without inline script
//!     beyond the one loader the build produced.

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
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
use crate::auth::Token;
use crate::util::now_epoch;

const COOKIE: &str = "pok_ui";
const LOGIN_DAYS: u64 = 30;
/// Events sent when a session is opened, and per "load older".
const PAGE: i64 = 200;
const PING_EVERY: Duration = Duration::from_secs(20);
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

// ---- login ----

fn mac(token: &Token, expires: u64) -> Hmac<Sha256> {
    let mut m = Hmac::<Sha256>::new_from_slice(token.raw().as_bytes()).expect("any key length");
    m.update(format!("po-k dashboard login {expires}").as_bytes());
    m
}

/// `<expiry>.<hmac>`: nothing to store, and a new fleet token logs everybody out.
fn cookie_value(token: &Token, expires: u64) -> String {
    let tag: String = mac(token, expires).finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect();
    format!("{expires}.{tag}")
}

fn cookie_valid(token: &Token, value: &str, now: u64) -> bool {
    let Some((expires, tag)) = value.split_once('.') else { return false };
    let Ok(expires) = expires.parse::<u64>() else { return false };
    if expires <= now || tag.len() != 64 {
        return false;
    }
    let bytes: Option<Vec<u8>> = (0..32).map(|i| u8::from_str_radix(tag.get(i * 2..i * 2 + 2)?, 16).ok()).collect();
    bytes.is_some_and(|b| mac(token, expires).verify_slice(&b).is_ok())
}

fn logged_in(state: &AppState, headers: &HeaderMap) -> bool {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|c| c.trim().split_once('='))
        .any(|(k, v)| k == COOKIE && cookie_valid(&state.token, v, now_epoch()))
}

fn set_cookie(headers: &HeaderMap, value: &str, max_age: u64) -> HeaderValue {
    // Behind a TLS proxy the cookie must never travel in the clear.
    let https = headers.get("x-forwarded-proto").is_some_and(|v| v == "https");
    let secure = if https { "; Secure" } else { "" };
    format!("{COOKIE}={value}; Path=/ui; Max-Age={max_age}; HttpOnly; SameSite=Strict{secure}").parse().expect("cookie")
}

/// `POST /ui/login`
#[derive(Deserialize, JsonSchema)]
pub struct LoginBody {
    /// The fleet token.
    pub token: String,
}

pub async fn login(State(state): State<AppState>, headers: HeaderMap, PokJson(body): PokJson<LoginBody>) -> Response {
    if !same_origin(&headers) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "cross-origin request" }))).into_response();
    }
    if !state.token.matches(body.token.trim()) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "invalid token" }))).into_response();
    }
    let max_age = LOGIN_DAYS * 86_400;
    let cookie = set_cookie(&headers, &cookie_value(&state.token, now_epoch() + max_age), max_age);
    ([(header::SET_COOKIE, cookie)], Json(json!({ "ok": true }))).into_response()
}

pub async fn logout(headers: HeaderMap) -> Response {
    ([(header::SET_COOKIE, set_cookie(&headers, "", 0))], Json(json!({ "ok": true }))).into_response()
}

/// `GET /ui/session`: is this browser logged in? Answers 200 either way, so
/// the page can ask without an error in the console.
pub async fn whoami(State(state): State<AppState>, headers: HeaderMap) -> Json<Value> {
    Json(json!({ "logged_in": logged_in(&state, &headers), "version": crate::version::VERSION }))
}

/// Does the request come from our own page? Browsers always send `Origin` on
/// WebSockets and POSTs, and pages cannot forge it.
fn same_origin(headers: &HeaderMap) -> bool {
    let get = |k: &str| headers.get(k).and_then(|v| v.to_str().ok());
    let Some(origin) = get("origin").and_then(|o| o.split_once("://")).map(|(_, h)| h) else { return false };
    [get("host"), get("x-forwarded-host")].into_iter().flatten().any(|h| h.eq_ignore_ascii_case(origin))
}

// ---- files ----

#[derive(rust_embed::RustEmbed)]
#[folder = "../pok-web/dist"]
#[allow_missing = true]
struct Dist;

const NOT_BUILT: &str = "<!doctype html><meta charset=utf-8><title>po-k</title><p>This po-k was built without the dashboard. \
Build it with <code>mise run build</code>. The HTTP API works: see <a href=\"/help\">/help</a>.</p>";

/// Serves the dashboard for everything that is not an API route.
pub async fn asset(uri: &Uri, headers: &HeaderMap) -> Option<Response> {
    let path = uri.path().trim_start_matches('/');
    if path.is_empty() || path == "index.html" {
        return Some(index());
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

fn index() -> Response {
    let html = Dist::get("index.html").map(|f| String::from_utf8_lossy(&f.data).into_owned());
    let html = html.unwrap_or_else(|| NOT_BUILT.to_string());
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

pub async fn ws(State(state): State<AppState>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    if !same_origin(&headers) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "cross-origin WebSocket" }))).into_response();
    }
    if !logged_in(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "log in first" }))).into_response();
    }
    ws.max_message_size(MAX_FRAME_BYTES).max_frame_size(MAX_FRAME_BYTES).on_upgrade(move |ws| run(state, ws))
}

async fn run(state: AppState, ws: WebSocket) {
    let mut opened = Opened { state: state.clone(), sids: HashSet::new() };
    // Subscribe before the snapshot: whatever changes in between arrives twice
    // rather than never.
    let mut news = state.fleet.subscribe();
    let (mut sink, mut stream) = ws.split();
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<UiFrame>();
    let snapshot = UiFrame::Snapshot { version: crate::version::VERSION.into(), hosts: state.fleet.hosts(), sessions: state.fleet.sessions(None) };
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
                match request(&state, &mut opened, &reply_tx, req).await {
                    Some(f) => send(&mut sink, &f).await,
                    None => Ok(()),
                }
            }
            n = news.recv() => match n {
                Ok(b) if b.sid.as_ref().is_none_or(|s| opened.sids.contains(s)) => send(&mut sink, &b.frame).await,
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

async fn request(state: &AppState, opened: &mut Opened, replies: &mpsc::UnboundedSender<UiFrame>, req: UiRequest) -> Option<UiFrame> {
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
    fn login_cookies_expire_and_depend_on_the_token() {
        let t = Token::new("secret");
        let v = cookie_value(&t, 1000);
        assert!(cookie_valid(&t, &v, 999));
        assert!(!cookie_valid(&t, &v, 1000));
        assert!(!cookie_valid(&Token::new("other"), &v, 999));
        assert!(!cookie_valid(&t, &v.replacen("1000", "9999", 1), 999), "the expiry is signed");
        for junk in ["", ".", "1000.", "x.y", "9999.zz", &format!("9999.{}", "é".repeat(32))] {
            assert!(!cookie_valid(&t, junk, 1), "{junk:?}");
        }
    }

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
        let page = asset(&Uri::from_static("/"), &h).await.unwrap();
        assert!(page.headers()[header::CONTENT_SECURITY_POLICY].to_str().unwrap().starts_with("default-src 'none'"));
        for path in ["/nope.js", "/../Cargo.toml", "/%2e%2e/Cargo.toml", "/../src/main.rs"] {
            assert!(asset(&Uri::try_from(path).unwrap(), &h).await.is_none(), "{path}");
        }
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
