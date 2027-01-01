//! HTTP router assembly.
//!
//! `/health`, `/help` and `/docs` are public, the dashboard has its own login
//! ([`super::ui`]), boxes their own door ([`super::client_ws`]); everything
//! else asks [`crate::auth::Auth::api`], the job socket ([`super::agent_ws`])
//! in its handler, which needs the request itself. The API route list lives in
//! [`routes::ROUTES`], which also feeds `GET /docs`, so the two cannot drift.
//!
//! Somebody who sees only some boxes ([`crate::auth::Scope::Owner`]) gets 404
//! for the others and their sessions, as if they did not exist, and 403 for
//! watches and notifications, which are not about one box ([`scope_guard`]).

use axum::extract::{DefaultBodyLimit, OriginalUri, Path, Request, State};
use axum::http::{Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post, MethodRouter};
use axum::{Extension, Json, Router};
use pok_proto::Reply;
use serde_json::{json, Value};
use std::collections::HashMap;

use super::{agent_ws, client_ws, ui, AppState};
use crate::auth::{require_api, Principal};

pub mod body;
pub mod docs;
pub mod health;
pub mod help;
pub mod hub;
pub mod params;
pub mod reqlog;
pub mod routes;
pub mod sessions;

/// Largest request body: the files of one message as base64, and room.
const MAX_BODY: usize = pok_proto::MAX_FILES_BYTES / 3 * 4 + 1024 * 1024;

pub(crate) type Resp = (StatusCode, Json<Value>);

pub(crate) fn adapt(r: Reply) -> Resp {
    (StatusCode::from_u16(r.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR), Json(r.body))
}

/// Mount the rows of the route table that `want` picks.
pub(crate) fn routes_where(want: fn(&routes::RouteDoc) -> bool) -> Router<AppState> {
    routes::ROUTES.iter().filter(|r| want(r)).fold(Router::new(), |router, r| {
        let mount: MethodRouter<AppState> = (r.mount)();
        router.route(r.path, mount)
    })
}

pub fn router(state: AppState) -> Router {
    let protected = routes_where(|r| r.auth)
        // Files come as base64 inside JSON; axum's default is 2 MB.
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .route_layer(middleware::from_fn_with_state(state.clone(), scope_guard))
        .route_layer(middleware::from_fn_with_state(state.auth.clone(), require_api));
    // The dashboard authenticates with its own cookie, see `ui`; boxes in
    // `client_ws`; the job socket as the API does, but in `agent_ws`, which
    // keeps the request head to ask again.
    let own_doors = Router::new()
        .route(pok_proto::CLIENT_WS_PATH, get(client_ws::handler))
        .route(agent_ws::PATH, get(agent_ws::handler))
        .route(pok_proto::UI_WS_PATH, get(ui::ws))
        .route("/ui/login", post(ui::login))
        .route("/ui/logout", post(ui::logout))
        .route("/ui/session", get(ui::whoami))
        .route("/ui/images/{sid}/{image_id}", get(ui::image));
    routes_where(|r| !r.auth)
        .merge(protected)
        .merge(own_doors)
        .fallback(fallback)
        .layer(middleware::from_fn(crate::version::enforce))
        .layer(middleware::from_fn(reqlog::log))
        .with_state(state)
}

/// Keeps a principal that sees only some boxes to those boxes. Runs after
/// routing, so it knows the route and its parameters.
async fn scope_guard(
    State(state): State<AppState>,
    Extension(who): Extension<Principal>,
    params: Option<Path<HashMap<String, String>>>,
    req: Request,
    next: Next,
) -> Response {
    if who.sees_all() {
        return next.run(req).await;
    }
    // The path below any prefix this router is mounted under. (`MatchedPath`
    // would include the prefix.)
    let path = req.uri().path();
    let under = |root: &str| path == root || path.starts_with(&format!("{root}/"));
    let whole_fleet = under("/watches") || under("/notifications") || (path == "/hosts" && req.method() == Method::POST);
    if whole_fleet {
        let error = "watches, webhooks and notifications are not available to you here; `wait` and the event streams are";
        return (StatusCode::FORBIDDEN, Json(json!({ "error": error }))).into_response();
    }
    let params = params.map(|Path(p)| p).unwrap_or_default();
    if let Some(host) = params.get("host") {
        if !state.fleet.sees_host(&who, host) {
            return (StatusCode::NOT_FOUND, Json(json!({ "error": format!("host {host:?} is unknown") }))).into_response();
        }
    }
    let sid = params.get("id").cloned().or_else(|| params.get("rest").and_then(|r| r.split('/').next()).map(str::to_string));
    if let Some(sid) = sid {
        if !state.fleet.sees_session(&who, &sid) {
            return (StatusCode::NOT_FOUND, Json(super::query::not_found(&sid).body)).into_response();
        }
    }
    next.run(req).await
}

/// Dashboard files, else a 404 that helps.
async fn fallback(State(state): State<AppState>, OriginalUri(original): OriginalUri, req: Request) -> Response {
    let (parts, _) = req.into_parts();
    let (method, uri) = (parts.method.clone(), parts.uri.clone());
    if matches!(method, Method::GET | Method::HEAD) {
        // Mounted under a prefix and asked for the prefix itself: the page's
        // relative links need the slash.
        let asked = original.path();
        if uri.path() == "/" && !asked.ends_with('/') {
            let to = match original.query() {
                Some(q) => format!("{asked}/?{q}"),
                None => format!("{asked}/"),
            };
            return Redirect::permanent(&to).into_response();
        }
        if let Some(r) = ui::asset(&state, &uri, &parts).await {
            return r;
        }
    }
    not_found(method, uri).await.into_response()
}

/// JSON 404 for unmatched routes (axum's default is an empty body, which is
/// indistinguishable on the client from "endpoint returned nothing").
pub(crate) async fn not_found(method: Method, uri: Uri) -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "error": format!("no route for {method} {}", uri.path()),
            "hint": "GET /docs (JSON) or GET /help (markdown) list every endpoint",
        })),
    )
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::auth::Token;
    use crate::config::Config;
    use crate::server::{db, fleet::Accepted};
    use axum::body::Body;
    use axum::http::{header, Request};
    use http_body_util::BodyExt;
    use pok_proto::{Event, Hello, HostInfo, SessionInfo};
    use tower::ServiceExt;

    pub const TOKEN: &str = "t";

    pub async fn test_state() -> AppState {
        let path = std::env::temp_dir().join(format!("po-k-http-test-{}.db", uuid::Uuid::new_v4()));
        AppState::new(Token::new(TOKEN), Config::default(), db::open(&path).await.unwrap()).await.unwrap()
    }

    /// A box with sessions, as if its client had connected.
    pub async fn connect(state: &AppState, host: &str, sids: &[&str]) -> Accepted {
        let hello = Hello {
            proto: pok_proto::PROTO_VERSION,
            instance: format!("instance-of-{host}"),
            info: HostInfo { host: host.into(), ..Default::default() },
            sessions: sids.iter().map(|s| SessionInfo { session_id: s.to_string(), name: s.to_string(), ..Default::default() }).collect(),
        };
        state.fleet.connect(hello).await.unwrap_or_else(|e| panic!("refused: {e}"))
    }

    /// Report events of the given kinds, numbered on from what is stored.
    pub async fn report(state: &AppState, c: &Accepted, host: &str, sid: &str, kinds: &[&str]) -> i64 {
        let last = state.fleet.session(sid).unwrap().last_seq;
        let events = kinds
            .iter()
            .enumerate()
            .map(|(i, k)| Event { seq: last + 1 + i as i64, ts: crate::util::now_iso(), kind: k.to_string(), payload: json!({ "request_id": "r" }) })
            .collect();
        state.fleet.ingest(host, c.conn, sid, events).await.unwrap().unwrap()
    }

    pub async fn body_json(resp: axum::http::Response<Body>) -> Value {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        if bytes.is_empty() {
            return Value::Null;
        }
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }))
    }

    /// Authenticated request; returns (status, json body).
    pub async fn call(app: Router, method: &str, uri: &str, body: Option<&str>) -> (StatusCode, Value) {
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
            .body(body.map(|b| Body::from(b.to_string())).unwrap_or_else(Body::empty))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        (status, body_json(resp).await)
    }

    pub async fn get(app: Router, uri: &str) -> (StatusCode, Value) {
        call(app, "GET", uri, None).await
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{body_json, call, connect, get, report, test_state};
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Request};
    use std::time::{Duration, Instant};
    use tower::ServiceExt;

    async fn plain(app: Router, uri: &str, headers: &[(&str, &str)]) -> axum::http::Response<Body> {
        let mut req = Request::builder().uri(uri);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap()
    }

    #[tokio::test]
    async fn everything_but_the_public_routes_needs_the_token() {
        let app = router(test_state().await);
        for uri in ["/health", "/help", "/docs", "/"] {
            assert_eq!(plain(app.clone(), uri, &[]).await.status(), StatusCode::OK, "{uri}");
        }
        for uri in ["/sessions", "/hosts", "/client", "/agent"] {
            let resp = plain(app.clone(), uri, &[]).await;
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{uri}");
            assert!(body_json(resp).await["error"].as_str().unwrap().contains("Authorization"));
        }
        let resp = plain(app.clone(), "/sessions", &[("authorization", "Bearer nope")]).await;
        assert_eq!(body_json(resp).await["error"], "invalid bearer token");
        assert_eq!(plain(app, "/sessions", &[("authorization", "bearer t")]).await.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn the_dashboard_cookie_opens_the_dashboard_only() {
        let app = router(test_state().await);
        let login = |origin: &'static str, token: &'static str| {
            let req = Request::builder()
                .method("POST")
                .uri("/ui/login")
                .header("host", "box:1")
                .header("origin", origin)
                .body(Body::from(format!(r#"{{"token":"{token}"}}"#)))
                .unwrap();
            app.clone().oneshot(req)
        };
        assert_eq!(login("http://evil", "t").await.unwrap().status(), StatusCode::FORBIDDEN);
        assert_eq!(login("http://box:1", "wrong").await.unwrap().status(), StatusCode::UNAUTHORIZED);
        let resp = login("http://box:1", "t").await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let cookie = resp.headers()[header::SET_COOKIE].to_str().unwrap().to_string();
        for part in ["HttpOnly", "SameSite=Strict", "Path=/ui"] {
            assert!(cookie.contains(part), "{cookie}");
        }
        let pair = cookie.split(';').next().unwrap();
        let v = body_json(plain(app.clone(), "/ui/session", &[("cookie", pair)]).await).await;
        assert_eq!(v["logged_in"], true);
        let v = body_json(plain(app.clone(), "/ui/session", &[]).await).await;
        assert_eq!(v["logged_in"], false);
        assert_eq!(plain(app, "/sessions", &[("cookie", pair)]).await.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn version_header_is_enforced_and_echoed() {
        let app = router(test_state().await);
        // No header (a human with curl) → fine, and we announce our version.
        let resp = plain(app.clone(), "/health", &[]).await;
        assert_eq!(resp.headers()["x-pok-version"], crate::version::VERSION);
        let same = [("authorization", "Bearer t"), ("x-pok-version", crate::version::VERSION)];
        assert_eq!(plain(app.clone(), "/sessions", &same).await.status(), StatusCode::OK);
        // Different version → 409 before auth even runs, naming both versions.
        let resp = plain(app, "/client", &[("x-pok-version", "0.11.0")]).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let v = body_json(resp).await;
        assert!(v["error"].as_str().unwrap().contains("version mismatch"), "{v}");
        assert_eq!((v["client_version"].as_str(), v["server_version"].as_str()), (Some("0.11.0"), Some(crate::version::VERSION)));
    }

    #[tokio::test]
    async fn unknown_route_returns_json_404_with_hint() {
        let (status, v) = get(router(test_state().await), "/no-such-endpoint").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(v["error"].as_str().unwrap().contains("no route"));
        assert!(v["hint"].as_str().unwrap().contains("/docs"));
    }

    #[tokio::test]
    async fn create_400s_name_the_field() {
        let st = test_state().await;
        let _c = connect(&st, "box", &[]).await;
        let app = router(st);
        for (body, needle) in [
            (r#"{"cwd": "relative"}"#, "cwd"),
            (r#"{"cwd": "/tmp", "project": "x"}"#, "project"),
            (r#"{"cwd": "/tmp", "permission_mode": "yolo"}"#, "permission_mode"),
            ("not json", "bad body"),
        ] {
            let (s, v) = call(app.clone(), "POST", "/hosts/box/sessions", Some(body)).await;
            assert_eq!(s, StatusCode::BAD_REQUEST, "{body}");
            assert!(v["error"].as_str().unwrap().contains(needle), "{v}");
        }
    }

    #[tokio::test]
    async fn status_of_fresh_and_unknown_sessions() {
        let st = test_state().await;
        let _c = connect(&st, "box", &["s1"]).await;
        let app = router(st);
        assert_eq!(get(app.clone(), "/sessions/nope/status").await.0, StatusCode::NOT_FOUND);
        let (s, b) = get(app, "/sessions/s1/status").await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!((b["status"].as_str(), b["cursor"].as_i64()), (Some("idle"), Some(0)));
        assert!(b["deciding_event"].is_null());
        assert_eq!(b["host_connected"], true);
    }

    #[tokio::test]
    async fn wait_compares_with_the_boundary_not_the_tail() {
        let st = test_state().await;
        let c = connect(&st, "box", &["s1"]).await;
        report(&st, &c, "box", "s1", &["prompt_queued", "user_prompt", "stop", "rate_limit"]).await;
        let app = router(st.clone());
        let (_, b) = get(app.clone(), "/sessions/s1/wait?since=0&timeout=5").await;
        assert_eq!((b["status"].as_str(), b["boundary_cursor"].as_i64(), b["cursor"].as_i64()), (Some("idle"), Some(3), Some(4)));
        // Re-armed with the boundary: nothing new yet.
        let (_, b) = get(app.clone(), "/sessions/s1/wait?since=3&timeout=0").await;
        assert_eq!(b["timed_out"], true);
        // Wakes up for the next boundary.
        let waiting = tokio::spawn(get(app, "/sessions/s1/wait?since=3&timeout=20"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        report(&st, &c, "box", "s1", &["user_prompt", "permission_request"]).await;
        let (_, b) = waiting.await.unwrap();
        assert_eq!((b["status"].as_str(), b["boundary_cursor"].as_i64()), (Some("awaiting_input"), Some(6)));
        assert_eq!(b["deciding_event"]["payload"]["request_id"], "r");
        assert_eq!(b["open_requests"], json!(["r"]));
    }

    #[tokio::test]
    async fn pages_filter_tail_and_follow() {
        let st = test_state().await;
        let c = connect(&st, "box", &["s1"]).await;
        report(&st, &c, "box", "s1", &["user_prompt", "cc_init", "assistant_message", "permission_request", "turn_end"]).await;
        let app = router(st.clone());
        let seqs = |v: &Value, key: &str| v[key].as_array().unwrap().iter().map(|e| e["seq"].as_i64().unwrap()).collect::<Vec<_>>();
        let (_, b) = get(app.clone(), "/sessions/s1/messages?offset=0&size=500&wait=0").await;
        assert_eq!(seqs(&b, "messages"), [1, 3, 5]);
        let (_, b) = get(app.clone(), "/sessions/s1/events?offset=-1&size=2").await;
        assert_eq!((seqs(&b, "events"), b["next_cursor"].as_i64()), (vec![4, 5], Some(5)));
        let (_, b) = get(app.clone(), "/sessions/s1/events?offset=5&size=10&wait=0").await;
        assert_eq!((seqs(&b, "events"), b["next_cursor"].as_i64()), (vec![], Some(5)));
        assert_eq!(get(app.clone(), "/sessions/s1/events?size=10").await.0, StatusCode::BAD_REQUEST);

        // A transcript reader keeps waiting through events it did not ask for.
        let started = Instant::now();
        let waiting = tokio::spawn(get(app, "/sessions/s1/messages?offset=-1&size=10&follow=1&wait=20"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        report(&st, &c, "box", "s1", &["rate_limit"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        report(&st, &c, "box", "s1", &["assistant_message"]).await;
        let (_, b) = waiting.await.unwrap();
        assert_eq!(seqs(&b, "messages"), [7]);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn delete_keeps_an_ended_transcript_unless_purged() {
        let st = test_state().await;
        let c = connect(&st, "box", &["s1"]).await;
        report(&st, &c, "box", "s1", &["user_prompt", "cc_exited"]).await;
        let app = router(st);
        assert_eq!(get(app.clone(), "/sessions").await.1, json!([]));
        assert_eq!(get(app.clone(), "/sessions?all=1").await.1[0]["status"], "ended");
        assert_eq!(call(app.clone(), "DELETE", "/sessions/s1", None).await.0, StatusCode::OK);
        assert_eq!(get(app.clone(), "/sessions/s1/events?offset=0&size=9&wait=0").await.1["events"].as_array().unwrap().len(), 2);
        assert_eq!(call(app.clone(), "POST", "/sessions/s1/messages", Some(r#"{"text":"hi"}"#)).await.0, StatusCode::GONE);
        assert_eq!(call(app.clone(), "DELETE", "/sessions/s1?purge=1", None).await.1["purged"], true);
        assert_eq!(get(app, "/sessions/s1").await.0, StatusCode::NOT_FOUND);
    }
}
