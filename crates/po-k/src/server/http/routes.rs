//! The route table: the single source of truth for the axum router *and* for
//! `GET /docs`. Adding an endpoint means adding one row here; the tests below
//! check every row resolves and is described in `help.md`.

use axum::routing::{any, delete, get, post, MethodRouter};

use super::{docs, health, help, hub, sessions};
use crate::server::AppState;

pub struct ParamDoc {
    pub name: &'static str,
    pub kind: &'static str,
    pub required: bool,
    pub doc: &'static str,
}

pub struct RouteDoc {
    /// `GET`, `POST`, `DELETE`, or `ANY`.
    pub method: &'static str,
    pub path: &'static str,
    /// Requires `Authorization: Bearer <token>`.
    pub auth: bool,
    pub summary: &'static str,
    pub query: &'static [ParamDoc],
    /// Key into `/docs` `schemas` for the request body.
    pub body: Option<&'static str>,
    pub response: &'static str,
    pub mount: fn() -> MethodRouter<AppState>,
}

const PAGE_QUERY: &[ParamDoc] = &[
    ParamDoc { name: "offset", kind: "integer", required: true, doc: "return rows with seq > offset; -1 = the latest `size` rows (tail)" },
    ParamDoc { name: "size", kind: "integer", required: true, doc: "max rows, 1..=1000" },
    ParamDoc { name: "wait", kind: "integer", required: false, doc: "long-poll seconds when the page is empty (default 30, max 60)" },
    ParamDoc { name: "follow", kind: "0|1", required: false, doc: "with offset=-1: pin to the current cursor and long-poll for NEW rows only" },
];
const LIST_QUERY: &[ParamDoc] = &[ParamDoc { name: "all", kind: "0|1", required: false, doc: "include ended sessions" }];
const PURGE_QUERY: &[ParamDoc] = &[ParamDoc { name: "purge", kind: "0|1", required: false, doc: "delete an already ended session with its transcript" }];
const DIRS_QUERY: &[ParamDoc] = &[ParamDoc { name: "path", kind: "string", required: false, doc: "absolute or ~/...; default the home directory" }];
const FROM_QUERY: &[ParamDoc] = &[ParamDoc { name: "from", kind: "integer", required: false, doc: "go on from here: the `to` of the previous answer. Default: the latest part" }];
const SINCE_QUERY: &[ParamDoc] = &[ParamDoc { name: "since", kind: "integer", required: false, doc: "resume after this seq (default 0)" }];
const WAIT_QUERY: &[ParamDoc] = &[
    ParamDoc { name: "since", kind: "integer", required: false, doc: "the BOUNDARY cursor to wait past: `cursor` from POST /messages or `boundary_cursor` from /status. Default 0 = any past boundary satisfies" },
    ParamDoc { name: "timeout", kind: "integer", required: false, doc: "seconds (default 60, max 600); on expiry returns 200 with timed_out=true" },
];
const NOTIF_QUERY: &[ParamDoc] = &[
    ParamDoc { name: "state", kind: "string", required: false, doc: "unacked (default) | pending | delivered | acked | failed | cancelled | all" },
    ParamDoc { name: "host", kind: "string", required: false, doc: "filter by host key" },
    ParamDoc { name: "session_id", kind: "string", required: false, doc: "filter by session" },
    ParamDoc { name: "limit", kind: "integer", required: false, doc: "max rows (default 50, max 500)" },
];
const WATCH_QUERY: &[ParamDoc] = &[
    ParamDoc { name: "host", kind: "string", required: false, doc: "filter by host key" },
    ParamDoc { name: "state", kind: "string", required: false, doc: "active | done | failed | stopped" },
];

pub static ROUTES: &[RouteDoc] = &[
    // ---- public ----
    RouteDoc { method: "GET", path: "/health", auth: false, summary: "liveness: version + counts", query: &[], body: None, response: "{ok, version, sessions, hosts, watches}", mount: || get(health::handler) },
    RouteDoc { method: "GET", path: "/help", auth: false, summary: "this API reference as Markdown (JSON wrapper with Accept: application/json)", query: &[], body: None, response: "text/plain markdown | {format, version, content}", mount: || get(help::handler) },
    RouteDoc { method: "GET", path: "/docs", auth: false, summary: "machine-readable API description: routes, JSON Schemas, defaults, webhook contract", query: &[], body: None, response: "{service, version, auth, defaults, routes[], schemas{}, ...}", mount: || get(docs::handler) },
    // ---- sessions, fleet-wide ----
    RouteDoc { method: "GET", path: "/sessions", auth: true, summary: "live sessions of every box", query: LIST_QUERY, body: None, response: "[session]", mount: || get(sessions::list) },
    RouteDoc { method: "GET", path: "/sessions/{id}", auth: true, summary: "one session: settings, status, cost, cursors", query: &[], body: None, response: "session | 404", mount: || get(sessions::detail) },
    RouteDoc { method: "DELETE", path: "/sessions/{id}", auth: true, summary: "stop Claude and end the session; its transcript stays readable", query: PURGE_QUERY, body: None, response: "{ok, session_id}", mount: || delete(sessions::delete) },
    RouteDoc { method: "POST", path: "/sessions/{id}/messages", auth: true, summary: "send a prompt, with files if you like (resumes a stopped session); returns the boundary cursor to arm /wait with", query: &[], body: Some("send_message"), response: "{ok, bytes, cursor, files?}", mount: || post(sessions::message) },
    RouteDoc { method: "GET", path: "/sessions/{id}/messages", auth: true, summary: "transcript page (user_prompt, assistant_message, tool_use, tool_result, turn_end)", query: PAGE_QUERY, body: None, response: "{messages[], next_cursor}", mount: || get(sessions::messages) },
    RouteDoc { method: "GET", path: "/sessions/{id}/messages/stream", auth: true, summary: "transcript as Server-Sent Events", query: SINCE_QUERY, body: None, response: "text/event-stream", mount: || get(sessions::messages_stream) },
    RouteDoc { method: "POST", path: "/sessions/{id}/interrupt", auth: true, summary: "interrupt the current turn (ends an autopilot run)", query: &[], body: None, response: "{ok}", mount: || post(sessions::interrupt) },
    RouteDoc { method: "POST", path: "/sessions/{id}/clear", auth: true, summary: "start over with an empty context; the session id stays", query: &[], body: None, response: "{ok}", mount: || post(sessions::clear) },
    RouteDoc { method: "POST", path: "/sessions/{id}/model", auth: true, summary: "switch the model, from the next turn on", query: &[], body: Some("set_model"), response: "{ok, model}", mount: || post(sessions::set_model) },
    RouteDoc { method: "POST", path: "/sessions/{id}/permission_mode", auth: true, summary: "switch the permission mode", query: &[], body: Some("set_permission_mode"), response: "{ok, permission_mode}", mount: || post(sessions::set_permission_mode) },
    RouteDoc { method: "POST", path: "/sessions/{id}/permission_requests/{req_id}", auth: true, summary: "answer a permission_request or user_question event", query: &[], body: Some("answer"), response: "{ok, request_id} | 404", mount: || post(sessions::answer) },
    RouteDoc { method: "POST", path: "/sessions/{id}/files", auth: true, summary: "drop a file into <cwd>/.po-k-inbox/ without telling Claude", query: &[], body: Some("upload_file"), response: "{ok, path, bytes}", mount: || post(sessions::upload) },
    RouteDoc { method: "GET", path: "/sessions/{id}/images/{image_id}", auth: true, summary: "a picture of the conversation, by the `image_id` an event names: what a tool showed Claude, or a picture sent with a prompt", query: &[], body: None, response: "the image (image/png, image/jpeg, image/gif or image/webp) | 404", mount: || get(sessions::image) },
    RouteDoc { method: "GET", path: "/sessions/{id}/tasks/{task_id}", auth: true, summary: "look into a background task (the session lists them as `tasks`): what a command printed, or what an agent did", query: FROM_QUERY, body: None, response: "{task, text, events[], from, to, more}", mount: || get(sessions::task_output) },
    RouteDoc { method: "GET", path: "/sessions/{id}/events", auth: true, summary: "all events page (lifecycle, transcript, permissions, autopilot)", query: PAGE_QUERY, body: None, response: "{events[], next_cursor}", mount: || get(sessions::events) },
    RouteDoc { method: "GET", path: "/sessions/{id}/events/stream", auth: true, summary: "all events as Server-Sent Events", query: SINCE_QUERY, body: None, response: "text/event-stream", mount: || get(sessions::events_stream) },
    RouteDoc { method: "GET", path: "/sessions/{id}/cost", auth: true, summary: "token and cost totals (estimates by Claude Code)", query: &[], body: None, response: "{session_id, total_cost_usd, input_tokens, output_tokens, ...}", mount: || get(sessions::cost) },
    RouteDoc { method: "GET", path: "/sessions/{id}/status", auth: true, summary: "status, tail cursor, boundary cursor, open requests", query: &[], body: None, response: "{session_id, status, cursor, boundary_cursor, deciding_event, open_requests[], ended_at, autopilot, host_connected}", mount: || get(sessions::status) },
    RouteDoc { method: "GET", path: "/sessions/{id}/wait", auth: true, summary: "block until Claude reaches a turn boundary newer than `since`", query: WAIT_QUERY, body: None, response: "like /status, plus timed_out", mount: || get(sessions::wait) },
    RouteDoc { method: "GET", path: "/sessions/{id}/capabilities", auth: true, summary: "what the session has, as Claude Code reported it: tools, MCP servers, plugins, agents, skills", query: &[], body: None, response: "{session_id, name, reported_by_claude, requested_plugins[], capabilities{}, api_key_source}", mount: || get(sessions::capabilities) },
    // ---- boxes ----
    RouteDoc { method: "GET", path: "/hosts", auth: true, summary: "every box that ever connected", query: &[], body: None, response: "[{host, connected, last_seen_at, version, claude_version, claude_error, auth, models[], profiles[], webhook, meta, active_watches}]", mount: || get(hub::list_hosts) },
    RouteDoc { method: "POST", path: "/hosts", auth: true, summary: "check that a box is connected and set the default webhook + meta for watches on it", query: &[], body: Some("connect_host"), response: "host + sessions[] | 404 unknown | 502 offline", mount: || post(hub::connect) },
    RouteDoc { method: "GET", path: "/hosts/{host}", auth: true, summary: "one box with its live sessions", query: &[], body: None, response: "host + sessions[]", mount: || get(hub::get_host) },
    RouteDoc { method: "DELETE", path: "/hosts/{host}", auth: true, summary: "stop the box's watches and forget its defaults; an offline box is forgotten entirely", query: &[], body: None, response: "{ok, host, watches_stopped, forgotten}", mount: || delete(hub::delete_host) },
    RouteDoc { method: "GET", path: "/hosts/{host}/profiles", auth: true, summary: "session profiles of a box: named create presets (built-in `research`)", query: &[], body: None, response: "{host, profiles: [{name, source, description, model, effort, permission_mode, autopilot}]}", mount: || get(hub::profiles) },
    RouteDoc { method: "GET", path: "/hosts/{host}/dirs", auth: true, summary: "sub-directories on a box, to pick a cwd", query: DIRS_QUERY, body: None, response: "{path, parent, dirs[], truncated}", mount: || get(hub::dirs) },
    RouteDoc { method: "POST", path: "/hosts/{host}/sessions", auth: true, summary: "start a Claude Code session in a directory. `wake`, `webhook`, `meta` also start a watch", query: &[], body: Some("create_session"), response: "201 session (+ `cursor`, `watch`) | 400 {error} | 409 name taken | 502 offline", mount: || post(hub::create) },
    RouteDoc { method: "GET", path: "/hosts/{host}/sessions", auth: true, summary: "live sessions of one box", query: LIST_QUERY, body: None, response: "[session]", mount: || get(hub::list_sessions) },
    RouteDoc { method: "ANY", path: "/hosts/{host}/sessions/{*rest}", auth: true, summary: "any /sessions/{id}/... route, through the box the session runs on", query: &[], body: None, response: "as the route itself | 404 when the session is on another box", mount: || any(hub::scoped) },
    // ---- watches ----
    RouteDoc { method: "POST", path: "/watches", auth: true, summary: "watch a session: webhook on finished / needs_input / ended / connection_lost", query: &[], body: Some("create_watch"), response: "201 watch | 409 {error, watch_id}", mount: || post(hub::create_watch) },
    RouteDoc { method: "GET", path: "/watches", auth: true, summary: "list watches", query: WATCH_QUERY, body: None, response: "[watch]", mount: || get(hub::list_watches) },
    RouteDoc { method: "GET", path: "/watches/{id}", auth: true, summary: "one watch", query: &[], body: None, response: "watch | 404", mount: || get(hub::get_watch) },
    RouteDoc { method: "DELETE", path: "/watches/{id}", auth: true, summary: "stop a watch and cancel its outstanding notifications", query: &[], body: None, response: "{ok, watch_id, notifications_cancelled}", mount: || delete(hub::delete_watch) },
    RouteDoc { method: "GET", path: "/notifications", auth: true, summary: "notification log: what was recorded, delivered, acknowledged; `unacked` = still owed an ack", query: NOTIF_QUERY, body: None, response: "[notification]", mount: || get(hub::list_notifications) },
    RouteDoc { method: "GET", path: "/notifications/{id}", auth: true, summary: "one notification with its delivery state", query: &[], body: None, response: "notification | 404", mount: || get(hub::get_notification) },
    RouteDoc { method: "POST", path: "/notifications/{id}/ack", auth: true, summary: "acknowledge: the orchestrator handled it; replays stop", query: &[], body: None, response: "{ok, notification_id, already_acked}", mount: || post(hub::ack_notification) },
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::http::test_support::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn concrete(path: &str) -> String {
        path.replace("{id}", "x")
            .replace("{req_id}", "r")
            .replace("{task_id}", "t")
            .replace("{image_id}", "i")
            .replace("{host}", "h")
            .replace("{*rest}", "x/status")
    }

    #[tokio::test]
    async fn every_route_resolves_with_the_right_auth() {
        let app = crate::server::http::router(test_state().await);
        for r in ROUTES {
            let method = if r.method == "ANY" { "GET" } else { r.method };
            let uri = concrete(r.path);
            let resp = app
                .clone()
                .oneshot(Request::builder().method(method).uri(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = resp.status();
            let v = body_json(resp).await;
            assert!(v.get("hint").is_none(), "{method} {uri} hit the 404 fallback: {v}");
            if r.auth {
                assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
            } else {
                assert_eq!(status, StatusCode::OK, "{method} {uri}");
            }
        }
    }

    #[test]
    fn help_mentions_every_route() {
        for r in ROUTES {
            let needle = format!("{} {}", r.method, r.path);
            assert!(crate::server::http::help::HELP_MD.contains(&needle), "help.md lacks {needle:?}");
        }
        assert!(crate::server::http::help::HELP_MD.contains("# po-k HTTP API"));
        // Mounted beside the table, as the upgrade needs the request itself.
        assert!(crate::server::http::help::HELP_MD.contains(&format!("GET {}", crate::server::agent_ws::PATH)));
    }

    #[test]
    fn paths_are_unique_per_method() {
        let mut seen = std::collections::HashSet::new();
        for r in ROUTES {
            assert!(seen.insert((r.method, r.path)), "duplicate {} {}", r.method, r.path);
        }
    }
}
