//! Boxes, creating sessions on them, watches and notifications.

use axum::body::Bytes;
use axum::extract::{Path, Query, RawQuery, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use pok_proto::{Command, CreateRequest, Reply};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::OnceLock;
use tower::ServiceExt;

use super::body::PokJson;
use super::{adapt, sessions, Resp};
use crate::auth::Principal;
use crate::defaults;
use crate::server::hub::store::{self, HostDefaults, WebhookTarget};
use crate::server::hub::{watcher, webhook};
use crate::server::{query, AppState};

fn err(code: StatusCode, msg: impl Into<String>) -> Resp {
    (code, Json(json!({ "error": msg.into() })))
}

fn internal(e: anyhow::Error) -> Resp {
    err(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}"))
}

/// Where the hub POSTs notifications. The secret is referenced, never sent.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WebhookSpec {
    /// http(s) URL of the orchestrator's webhook receiver.
    pub url: String,
    /// Name of an env var of the `po-k serve` process holding the HMAC secret.
    #[serde(default)]
    pub secret_env: Option<String>,
    /// Path of a file holding the HMAC secret (alternative to secret_env).
    #[serde(default)]
    pub secret_file: Option<String>,
}

impl From<WebhookSpec> for WebhookTarget {
    fn from(w: WebhookSpec) -> Self {
        WebhookTarget { url: w.url, secret_env: w.secret_env, secret_file: w.secret_file }
    }
}

/// `POST /hosts`
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConnectBody {
    /// Name of a box, as its po-k client reports it (see `GET /hosts`).
    pub host: String,
    /// Default webhook for watches on this host.
    #[serde(default)]
    pub webhook: Option<WebhookSpec>,
    /// Small JSON object echoed in every webhook (e.g. chat routing ids). ≤ 2 KB.
    #[serde(default)]
    pub meta: Value,
}

/// `POST /watches`
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchBody {
    /// Name of the box the session runs on.
    pub host: String,
    pub session_id: String,
    /// Overrides the host's default webhook.
    #[serde(default)]
    pub webhook: Option<WebhookSpec>,
    /// Routing metadata overlaid on the host's: `platform`, `chat_id`, `thread_id`
    /// (for Zulip: `{"platform":"zulip","chat_id":"stream:<stream>","thread_id":"<topic>"}`).
    #[serde(default)]
    pub meta: Value,
    /// Replay a delivered-but-unacknowledged notification after this many
    /// seconds (default 900, range 30..86400).
    #[serde(default)]
    pub ack_timeout_secs: Option<i64>,
}

fn check_meta(meta: &Value) -> Result<(), Resp> {
    if meta.is_null() {
        return Ok(());
    }
    if !meta.is_object() {
        return Err(err(StatusCode::BAD_REQUEST, "meta must be a JSON object"));
    }
    let len = meta.to_string().len();
    if len > defaults::META_MAX_BYTES {
        return Err(err(StatusCode::BAD_REQUEST, format!("meta is {len} bytes; max {}", defaults::META_MAX_BYTES)));
    }
    Ok(())
}

/// Host meta overlaid with the explicit meta (explicit keys win).
fn merge_meta(base: &Value, over: &Value) -> Value {
    match (base, over) {
        (Value::Object(b), Value::Object(o)) => {
            let mut m = b.clone();
            for (k, v) in o {
                m.insert(k.clone(), v.clone());
            }
            Value::Object(m)
        }
        (_, Value::Object(_)) => over.clone(),
        (Value::Object(_), _) => base.clone(),
        _ => Value::Null,
    }
}

pub const ROUTING_KEYS: &[&str] = &["platform", "chat_id", "thread_id"];

/// A watch's meta must say where the wake-up goes. Every wake-up lands in a
/// fresh Hermes turn that only knows what the envelope tells it; without
/// routing the report falls back to the platform's home channel.
fn require_routing(meta: &Value) -> Result<(), Resp> {
    if meta.get("unrouted").and_then(Value::as_bool) == Some(true) {
        return Ok(());
    }
    let missing: Vec<&str> = ROUTING_KEYS
        .iter()
        .copied()
        .filter(|k| !meta.get(*k).and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty()))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(err(
        StatusCode::BAD_REQUEST,
        format!(
            "wake requested but routing metadata is missing ({}): pass meta {{\"platform\":\"zulip\",\"chat_id\":\"stream:<stream>\",\"thread_id\":\"<topic>\"}} (from your Current Session Context) or connect the host with it; use meta {{\"unrouted\":true}} to deliberately deliver to the home channel",
            missing.join(", ")
        ),
    ))
}

fn ack_timeout(explicit: Option<i64>) -> Result<i64, Resp> {
    match explicit {
        None => Ok(defaults::ACK_TIMEOUT.as_secs() as i64),
        Some(v) if (defaults::ACK_TIMEOUT_MIN_SECS..=defaults::ACK_TIMEOUT_MAX_SECS).contains(&v) => Ok(v),
        Some(v) => Err(err(
            StatusCode::BAD_REQUEST,
            format!("ack_timeout_secs {v} is outside {}..={}", defaults::ACK_TIMEOUT_MIN_SECS, defaults::ACK_TIMEOUT_MAX_SECS),
        )),
    }
}

fn validate_webhook(spec: Option<WebhookSpec>) -> Result<Option<WebhookTarget>, Resp> {
    match spec {
        None => Ok(None),
        Some(s) => {
            let t: WebhookTarget = s.into();
            webhook::validate_target(&t).map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
            Ok(Some(t))
        }
    }
}

fn unknown_host(state: &AppState, host: &str) -> Resp {
    let known: Vec<String> = state.fleet.hosts().into_iter().map(|h| h.info.host).collect();
    err(StatusCode::NOT_FOUND, format!("host {host:?} is unknown; start `po-k` on it first. Known hosts: {known:?}"))
}

async fn host_json(state: &AppState, host: &str) -> Result<Value, Resp> {
    let Some(view) = state.fleet.host(host) else { return Err(unknown_host(state, host)) };
    let defaults = store::get_host(&state.db, host).await.map_err(internal)?;
    let watches = store::list_watches(&state.db, Some(host), Some("active")).await.map_err(internal)?;
    let mut v = serde_json::to_value(view).unwrap_or_default();
    v["webhook"] = json!(defaults.webhook);
    v["meta"] = defaults.meta;
    v["active_watches"] = json!(watches.len());
    Ok(v)
}

pub async fn list_hosts(State(state): State<AppState>, Extension(who): Extension<Principal>) -> Resp {
    let mut out = Vec::new();
    for h in state.fleet.hosts_for(&who) {
        match host_json(&state, &h.info.host).await {
            Ok(v) => out.push(v),
            Err(e) => return e,
        }
    }
    (StatusCode::OK, Json(json!(out)))
}

pub async fn get_host(State(state): State<AppState>, Extension(who): Extension<Principal>, Path(host): Path<String>) -> Resp {
    match host_json(&state, &host).await {
        Ok(mut v) => {
            v["sessions"] = sessions::list_body(&state, &who, Some(&host), None);
            (StatusCode::OK, Json(v))
        }
        Err(e) => e,
    }
}

/// Check that a box is there and remember what watches on it should use.
/// Boxes connect by themselves; this does not dial anything.
pub async fn connect(State(state): State<AppState>, Extension(who): Extension<Principal>, PokJson(body): PokJson<ConnectBody>) -> Resp {
    let webhook = match validate_webhook(body.webhook) {
        Ok(w) => w,
        Err(e) => return e,
    };
    if let Err(e) = check_meta(&body.meta) {
        return e;
    }
    let host = body.host.trim().to_lowercase();
    match state.fleet.host(&host) {
        None => return unknown_host(&state, &host),
        Some(h) if !h.connected => {
            let seen = h.last_seen_at.unwrap_or_else(|| "never".into());
            return err(StatusCode::BAD_GATEWAY, format!("host {host:?} is not connected (last seen {seen})"));
        }
        Some(_) => {}
    }
    if let Err(e) = store::set_host(&state.db, &host, webhook.as_ref(), &body.meta).await {
        return internal(e);
    }
    get_host(State(state), Extension(who), Path(host)).await
}

/// Forget a box's defaults and stop its watches. If it is offline, forget the
/// box itself too.
pub async fn delete_host(State(state): State<AppState>, Path(host): Path<String>) -> Resp {
    if state.fleet.host(&host).is_none() {
        return unknown_host(&state, &host);
    }
    let active = store::list_watches(&state.db, Some(&host), Some("active")).await.unwrap_or_default();
    for w in &active {
        state.hub.abort_task(&w.id).await;
        let _ = store::set_state(&state.db, &w.id, "stopped", None, Some("host was removed")).await;
        let _ = store::cancel_for_watch(&state.db, &w.id).await;
    }
    if let Err(e) = store::delete_host(&state.db, &host).await {
        return internal(e);
    }
    let forgotten = state.fleet.forget_host(&host).await;
    (StatusCode::OK, Json(json!({ "ok": true, "host": host, "watches_stopped": active.len(), "forgotten": forgotten })))
}

pub async fn profiles(State(state): State<AppState>, Path(host): Path<String>) -> Resp {
    match state.fleet.host(&host) {
        Some(h) => (StatusCode::OK, Json(json!({ "host": host, "profiles": h.info.profiles }))),
        None => unknown_host(&state, &host),
    }
}

pub async fn dirs(State(state): State<AppState>, Path(host): Path<String>, Query(q): Query<HashMap<String, String>>) -> Resp {
    let path = q.get("path").cloned().unwrap_or_default();
    adapt(state.fleet.command(&host, Command::ListDir { path }).await)
}

pub async fn list_sessions(State(state): State<AppState>, Extension(who): Extension<Principal>, Path(host): Path<String>, RawQuery(q): RawQuery) -> Resp {
    if state.fleet.host(&host).is_none() {
        return unknown_host(&state, &host);
    }
    (StatusCode::OK, Json(sessions::list_body(&state, &who, Some(&host), q.as_deref())))
}

/// Any `/sessions/{id}/...` route, addressed through the box it runs on.
pub async fn scoped(State(state): State<AppState>, Path((host, rest)): Path<(String, String)>, mut req: Request) -> Response {
    let sid = rest.split('/').next().unwrap_or_default();
    if state.fleet.host(&host).is_none() {
        return unknown_host(&state, &host).into_response();
    }
    if state.fleet.session(sid).is_none_or(|r| r.host != host) {
        return err(StatusCode::NOT_FOUND, format!("session {sid} not found on host {host}")).into_response();
    }
    // The path as it was sent, so nothing is decoded twice.
    let raw = req.uri().path_and_query().map(|p| p.as_str()).unwrap_or_default().splitn(4, '/').nth(3).unwrap_or_default();
    match format!("/{raw}").parse() {
        Ok(uri) => *req.uri_mut() = uri,
        Err(e) => return err(StatusCode::BAD_REQUEST, format!("bad path: {e}")).into_response(),
    }
    // The outer route's path parameters would be added to the inner ones.
    let who = req.extensions().get::<Principal>().cloned();
    req.extensions_mut().clear();
    if let Some(who) = who {
        req.extensions_mut().insert(who);
    }
    static SESSIONS: OnceLock<axum::Router<AppState>> = OnceLock::new();
    let router = SESSIONS.get_or_init(|| super::routes_where(|r| r.path.starts_with("/sessions/"))).clone();
    router.fallback(super::not_found).with_state(state).oneshot(req).await.into_response()
}

/// `wake` / `webhook` / `meta` / `ack_timeout_secs` stripped from a create
/// body, when the caller asked for a watch.
struct WakeRequest {
    target: WebhookTarget,
    meta: Value,
    ack_timeout_secs: i64,
}

fn extract_wake(body: &mut Bytes, host: &str, defaults_: &HostDefaults) -> Result<Option<WakeRequest>, Resp> {
    if body.is_empty() {
        return Ok(None);
    }
    let Ok(Value::Object(mut obj)) = serde_json::from_slice::<Value>(body) else {
        return Ok(None); // rejected with the create request
    };
    let wake = obj.remove("wake");
    let webhook_v = obj.remove("webhook");
    let meta_v = obj.remove("meta");
    let ack_v = obj.remove("ack_timeout_secs");
    let wants = match &wake {
        Some(Value::Bool(b)) => *b,
        None => webhook_v.is_some(),
        Some(_) => return Err(err(StatusCode::BAD_REQUEST, "wake must be a boolean")),
    };
    let out = if wants {
        let explicit: Option<WebhookSpec> = match webhook_v {
            Some(v) => Some(serde_json::from_value(v).map_err(|e| err(StatusCode::BAD_REQUEST, format!("webhook: {e}")))?),
            None => None,
        };
        let target = match validate_webhook(explicit)? {
            Some(t) => t,
            None => defaults_.webhook.clone().ok_or_else(|| {
                err(StatusCode::BAD_REQUEST, format!("wake requested but host {host:?} has no default webhook — pass `webhook` or set one with POST /hosts"))
            })?,
        };
        let explicit_meta = meta_v.unwrap_or(Value::Null);
        check_meta(&explicit_meta)?;
        let meta = merge_meta(&defaults_.meta, &explicit_meta);
        check_meta(&meta)?;
        require_routing(&meta)?;
        let ack_timeout_secs = match ack_v {
            None | Some(Value::Null) => ack_timeout(None)?,
            Some(Value::Number(n)) => ack_timeout(n.as_i64())?,
            Some(_) => return Err(err(StatusCode::BAD_REQUEST, "ack_timeout_secs must be an integer")),
        };
        Some(WakeRequest { target, meta, ack_timeout_secs })
    } else {
        None
    };
    *body = Bytes::from(serde_json::to_vec(&Value::Object(obj)).unwrap_or_default());
    Ok(out)
}

/// Create a session on a box. `wake` / `webhook` / `meta` also start a watch.
pub async fn create(State(state): State<AppState>, Extension(who): Extension<Principal>, Path(host): Path<String>, mut body: Bytes) -> Resp {
    if state.fleet.host(&host).is_none() {
        return unknown_host(&state, &host);
    }
    // A watch is a webhook the server calls with a secret it reads itself:
    // not for somebody who sees only their own boxes.
    if !who.sees_all() {
        let asks = serde_json::from_slice::<Value>(&body).ok().and_then(|v| {
            let o = v.as_object()?;
            ["wake", "webhook", "meta", "ack_timeout_secs"].into_iter().find(|k| o.get(*k).is_some_and(|v| !v.is_null() && *v != json!(false)))
        });
        if let Some(key) = asks {
            return err(StatusCode::FORBIDDEN, format!("`{key}` starts a watch, and watches are not available to you here; use /sessions/{{id}}/wait"));
        }
    }
    let host_defaults = match store::get_host(&state.db, &host).await {
        Ok(d) => d,
        Err(e) => return internal(e),
    };
    let wake = match extract_wake(&mut body, &host, &host_defaults) {
        Ok(w) => w,
        Err(e) => return e,
    };
    let request: CreateRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return err(StatusCode::BAD_REQUEST, format!("bad body: {e}")),
    };
    if let Err(e) = request.check() {
        return err(StatusCode::BAD_REQUEST, e);
    }
    let mut reply = state.fleet.command(&host, Command::Create { request: Box::new(request) }).await;
    if let (Some(w), true) = (wake, reply.status == 201) {
        let sid = reply.body["session_id"].as_str().unwrap_or_default().to_string();
        reply.body["watch"] = match store::insert_watch(&state.db, &host, &sid, &w.target, &w.meta, 0, w.ack_timeout_secs).await {
            Ok(watch) => {
                watcher::spawn(&state, watch.clone());
                json!(watch)
            }
            Err(e) => json!({ "error": format!("{e:#}") }),
        };
    }
    adapt(reply)
}

pub async fn create_watch(State(state): State<AppState>, PokJson(body): PokJson<WatchBody>) -> Resp {
    let host_defaults = match store::get_host(&state.db, &body.host).await {
        Ok(d) => d,
        Err(e) => return internal(e),
    };
    if state.fleet.host(&body.host).is_none() {
        return unknown_host(&state, &body.host);
    }
    let target = match validate_webhook(body.webhook) {
        Ok(t) => match t.or(host_defaults.webhook) {
            Some(t) => t,
            None => return err(StatusCode::BAD_REQUEST, format!("host {:?} has no default webhook — pass `webhook`", body.host)),
        },
        Err(e) => return e,
    };
    if let Err(e) = check_meta(&body.meta) {
        return e;
    }
    let meta = merge_meta(&host_defaults.meta, &body.meta);
    if let Err(e) = check_meta(&meta).and_then(|_| require_routing(&meta)) {
        return e;
    }
    let ack_timeout_secs = match ack_timeout(body.ack_timeout_secs) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let Some(row) = state.fleet.session(&body.session_id).filter(|r| r.host == body.host) else {
        return adapt(query::not_found(&body.session_id));
    };
    if let Ok(Some(existing)) = store::find_active_watch(&state.db, &body.host, &body.session_id).await {
        return adapt(Reply { status: 409, body: json!({ "error": "session is already watched", "watch_id": existing.id }) });
    }
    // Start at the session's current boundary so a stale stop does not fire.
    let since = row.status().1.unwrap_or(0);
    match store::insert_watch(&state.db, &body.host, &body.session_id, &target, &meta, since, ack_timeout_secs).await {
        Ok(watch) => {
            watcher::spawn(&state, watch.clone());
            (StatusCode::CREATED, Json(json!(watch)))
        }
        Err(e) => internal(e),
    }
}

pub async fn list_watches(State(state): State<AppState>, Query(q): Query<HashMap<String, String>>) -> Resp {
    match store::list_watches(&state.db, q.get("host").map(String::as_str), q.get("state").map(String::as_str)).await {
        Ok(rows) => (StatusCode::OK, Json(serde_json::to_value(&rows).unwrap_or(json!([])))),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")),
    }
}

pub async fn get_watch(State(state): State<AppState>, Path(id): Path<String>) -> Resp {
    match store::get_watch(&state.db, &id).await {
        Ok(Some(w)) => {
            let mut v = serde_json::to_value(&w).unwrap_or(json!({}));
            v["task_running"] = json!(state.hub.running_task_ids().await.contains(&w.id));
            (StatusCode::OK, Json(v))
        }
        Ok(None) => err(StatusCode::NOT_FOUND, format!("watch {id:?} not found")),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")),
    }
}

pub async fn delete_watch(State(state): State<AppState>, Path(id): Path<String>) -> Resp {
    match store::get_watch(&state.db, &id).await {
        Ok(Some(_)) => {
            state.hub.abort_task(&id).await;
            let _ = store::set_state(&state.db, &id, "stopped", None, None).await;
            let cancelled = store::cancel_for_watch(&state.db, &id).await.unwrap_or(0);
            (StatusCode::OK, Json(json!({ "ok": true, "watch_id": id, "notifications_cancelled": cancelled })))
        }
        Ok(None) => err(StatusCode::NOT_FOUND, format!("watch {id:?} not found")),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")),
    }
}

/// `GET /notifications?state=&host=&session_id=&limit=`
pub async fn list_notifications(State(state): State<AppState>, Query(q): Query<HashMap<String, String>>) -> Resp {
    let st = q.get("state").map(String::as_str).unwrap_or("unacked");
    if !["unacked", "pending", "delivered", "acked", "failed", "cancelled", "all"].contains(&st) {
        return err(StatusCode::BAD_REQUEST, "state must be one of unacked, pending, delivered, acked, failed, cancelled, all");
    }
    let limit = q.get("limit").and_then(|l| l.parse::<i64>().ok()).unwrap_or(50).clamp(1, 500);
    match store::list_notifications(&state.db, st, q.get("host").map(String::as_str), q.get("session_id").map(String::as_str), limit).await {
        Ok(rows) => (StatusCode::OK, Json(serde_json::to_value(&rows).unwrap_or(json!([])))),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")),
    }
}

/// `GET /notifications/{id}`
pub async fn get_notification(State(state): State<AppState>, Path(id): Path<String>) -> Resp {
    match store::get_notification(&state.db, &id).await {
        Ok(Some(n)) => (StatusCode::OK, Json(serde_json::to_value(&n).unwrap_or(json!({})))),
        Ok(None) => err(StatusCode::NOT_FOUND, format!("notification {id:?} not found")),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")),
    }
}

/// `POST /notifications/{id}/ack` — the orchestrator handled it; stop replaying.
pub async fn ack_notification(State(state): State<AppState>, Path(id): Path<String>) -> Resp {
    match store::ack(&state.db, &id).await {
        Ok(Some(fresh)) => (StatusCode::OK, Json(json!({ "ok": true, "notification_id": id, "already_acked": !fresh }))),
        Ok(None) => err(StatusCode::NOT_FOUND, format!("notification {id:?} not found")),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::http::router;
    use crate::server::http::test_support::{call, connect, get, test_state};

    #[test]
    fn extract_wake_strips_hub_fields_needs_a_webhook_and_routing_meta() {
        let mut host = HostDefaults::default();
        let routing = r#"{"platform":"zulip","chat_id":"stream:eng","thread_id":"t"}"#;
        // No wake → body untouched, no watch.
        let mut b = Bytes::from(r#"{"cwd":"/w"}"#);
        assert!(extract_wake(&mut b, "box", &host).unwrap().is_none());
        // wake without any webhook → 400.
        let mut b = Bytes::from(format!(r#"{{"cwd":"/w","wake":true,"meta":{routing}}}"#));
        assert!(extract_wake(&mut b, "box", &host).is_err());
        // Explicit webhook but empty meta → 400 naming the missing routing keys.
        let mut b = Bytes::from(r#"{"cwd":"/w","wake":true,"webhook":{"url":"http://h/w","secret_env":"S"},"meta":{}}"#);
        let e = extract_wake(&mut b, "box", &host).err().unwrap();
        assert_eq!(e.0, StatusCode::BAD_REQUEST);
        assert!(e.1 .0["error"].as_str().unwrap().contains("platform, chat_id, thread_id"), "{}", e.1 .0);
        // Explicit webhook + full routing: fields are stripped from the forwarded body.
        let mut b = Bytes::from(format!(r#"{{"cwd":"/w","wake":true,"webhook":{{"url":"http://h/w","secret_env":"S"}},"meta":{routing},"ack_timeout_secs":120}}"#));
        let w = extract_wake(&mut b, "box", &host).unwrap().unwrap();
        assert_eq!(w.target.url, "http://h/w");
        assert_eq!(w.meta["chat_id"], "stream:eng");
        assert_eq!(w.ack_timeout_secs, 120);
        let forwarded: Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(forwarded, serde_json::json!({ "cwd": "/w" }));
        // Host default webhook + meta apply when only wake=true is given; the
        // explicit meta overlays the host meta.
        host.webhook = Some(WebhookTarget { url: "http://h/d".into(), secret_env: Some("S".into()), secret_file: None });
        host.meta = serde_json::json!({ "platform": "zulip", "chat_id": "stream:eng", "thread_id": "default" });
        let mut b = Bytes::from(r#"{"cwd":"/w","wake":true,"meta":{"thread_id":"specific"}}"#);
        let w = extract_wake(&mut b, "box", &host).unwrap().unwrap();
        assert_eq!(w.target.url, "http://h/d");
        assert_eq!(w.meta["chat_id"], "stream:eng");
        assert_eq!(w.meta["thread_id"], "specific");
        assert_eq!(w.ack_timeout_secs, defaults::ACK_TIMEOUT.as_secs() as i64);
        // `webhook` alone implies wake; `unrouted` is the deliberate escape hatch.
        host.meta = Value::Null;
        let mut b = Bytes::from(r#"{"cwd":"/w","webhook":{"url":"http://h/x","secret_file":"/s"},"meta":{"unrouted":true}}"#);
        assert!(extract_wake(&mut b, "box", &host).unwrap().is_some());
        // Out-of-range ack timeout → 400.
        let mut b = Bytes::from(format!(r#"{{"cwd":"/w","wake":true,"meta":{routing},"ack_timeout_secs":5}}"#));
        assert!(extract_wake(&mut b, "box", &host).is_err());
    }

    #[tokio::test]
    async fn notifications_endpoints_list_get_and_ack() {
        let st = test_state().await;
        let wh = WebhookTarget { url: "http://h/w".into(), secret_env: Some("S".into()), secret_file: None };
        let w = store::insert_watch(&st.db, "box", "sid-1", &wh, &serde_json::json!({ "chat_id": "c" }), 0, 900).await.unwrap();
        let n = store::enqueue(&st.db, &w, "finished", Some("idle"), 4, &Value::Null, None, &serde_json::json!({})).await.unwrap().unwrap();
        let app = router(st.clone());
        let (s, v) = get(app.clone(), "/notifications").await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(v[0]["id"], n.id);
        assert_eq!(v[0]["state"], "pending");
        let (s, v) = get(app.clone(), &format!("/notifications/{}", n.id)).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(v["event"], "finished");
        let (s, _) = get(app.clone(), "/notifications?state=bogus").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        let (s, v) = call(app.clone(), "POST", &format!("/notifications/{}/ack", n.id), None).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(v["already_acked"], false);
        let (_, v) = call(app.clone(), "POST", &format!("/notifications/{}/ack", n.id), None).await;
        assert_eq!(v["already_acked"], true);
        let (s, _) = call(app.clone(), "POST", "/notifications/n-nope/ack", None).await;
        assert_eq!(s, StatusCode::NOT_FOUND);
        let (_, v) = get(app.clone(), "/notifications").await;
        assert_eq!(v, serde_json::json!([]));
        let (_, v) = get(app, "/notifications?state=acked&host=box").await;
        assert_eq!(v[0]["id"], n.id);
    }

    #[tokio::test]
    async fn unknown_and_offline_hosts_say_so() {
        let st = test_state().await;
        let app = router(st.clone());
        for (method, uri, body) in [
            ("GET", "/hosts/nope/sessions", None),
            ("GET", "/hosts/nope/sessions/x/status", None),
            ("GET", "/hosts/nope/profiles", None),
            ("POST", "/hosts/nope/sessions", Some(r#"{"cwd":"/w"}"#)),
            ("POST", "/hosts", Some(r#"{"host":"nope"}"#)),
            ("POST", "/watches", Some(r#"{"host":"nope","session_id":"x"}"#)),
        ] {
            let (s, v) = call(app.clone(), method, uri, body).await;
            assert_eq!(s, StatusCode::NOT_FOUND, "{method} {uri}");
            assert!(v["error"].as_str().unwrap().contains("unknown"), "{v}");
        }
        let c = connect(&st, "box", &[]).await;
        st.fleet.disconnected("box", c.conn).await;
        for (method, uri, body) in [
            ("POST", "/hosts", Some(r#"{"host":"box"}"#)),
            ("POST", "/hosts/box/sessions", Some(r#"{"cwd":"/w"}"#)),
            ("GET", "/hosts/box/dirs?path=/", None),
        ] {
            let (s, v) = call(app.clone(), method, uri, body).await;
            assert_eq!(s, StatusCode::BAD_GATEWAY, "{method} {uri}");
            assert!(v["error"].as_str().unwrap().contains("not connected"), "{v}");
        }
    }

    #[tokio::test]
    async fn connect_validates_and_remembers_defaults() {
        let st = test_state().await;
        let _c = connect(&st, "box", &["s1"]).await;
        let app = router(st);
        let (s, v) = call(app.clone(), "POST", "/hosts", Some(r#"{"host":"box","webhook":{"url":"http://h/w"}}"#)).await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert!(v["error"].as_str().unwrap().contains("secret"));
        let (s, v) = call(app.clone(), "POST", "/hosts", Some(r#"{"host":"box","meta":"nope"}"#)).await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert!(v["error"].as_str().unwrap().contains("meta"));
        let body = r#"{"host":"BOX","webhook":{"url":"http://h/w","secret_env":"S"},"meta":{"unrouted":true}}"#;
        let (s, v) = call(app.clone(), "POST", "/hosts", Some(body)).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        assert_eq!(v["sessions"][0]["session_id"], "s1");
        let (_, v) = get(app, "/hosts").await;
        assert_eq!(v[0]["webhook"]["url"], "http://h/w");
        assert_eq!(v[0]["connected"], true);
    }

    #[tokio::test]
    async fn watches_need_a_session_a_webhook_and_routing() {
        let st = test_state().await;
        let _c = connect(&st, "box", &["s1"]).await;
        let app = router(st);
        assert_eq!(get(app.clone(), "/watches").await, (StatusCode::OK, serde_json::json!([])));
        assert_eq!(get(app.clone(), "/watches/w-nope").await.0, StatusCode::NOT_FOUND);
        let post = |body: &'static str| call(app.clone(), "POST", "/watches", Some(body));
        let (s, v) = post(r#"{"host":"box","session_id":"s1"}"#).await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert!(v["error"].as_str().unwrap().contains("webhook"));
        let (s, v) = post(r#"{"host":"box","session_id":"s1","webhook":{"url":"http://h/w","secret_env":"S"}}"#).await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert!(v["error"].as_str().unwrap().contains("routing metadata"), "{v}");
        let (s, _) = post(r#"{"host":"box","session_id":"nope","webhook":{"url":"http://h/w","secret_env":"S"},"meta":{"unrouted":true}}"#).await;
        assert_eq!(s, StatusCode::NOT_FOUND);
        let ok = r#"{"host":"box","session_id":"s1","webhook":{"url":"http://h/w","secret_env":"S"},"meta":{"unrouted":true}}"#;
        assert_eq!(post(ok).await.0, StatusCode::CREATED);
        assert_eq!(post(ok).await.0, StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn session_routes_work_through_their_own_host_only() {
        let st = test_state().await;
        let _a = connect(&st, "box", &["s1"]).await;
        let _b = connect(&st, "other", &["s2"]).await;
        let app = router(st);
        for uri in ["/hosts/box/sessions/s1", "/hosts/box/sessions/s1/status", "/hosts/box/sessions/s1/events?offset=-1&size=5&wait=0", "/sessions/s2/status"] {
            let (s, v) = get(app.clone(), uri).await;
            assert_eq!(s, StatusCode::OK, "{uri}: {v}");
        }
        assert_eq!(get(app.clone(), "/hosts/box/sessions/s2/status").await.0, StatusCode::NOT_FOUND);
        let (s, v) = get(app.clone(), "/hosts/box/sessions/s1/nothing").await;
        assert_eq!(s, StatusCode::NOT_FOUND);
        assert!(v["hint"].is_string());
        let (_, v) = get(app, "/hosts/box/sessions").await;
        assert_eq!(v.as_array().unwrap().len(), 1);
    }
}
