//! `GET /docs` — the machine-readable API description an agent reads before
//! it creates sessions: every route (from the same table the router is built
//! from), JSON Schemas for every request body, the defaults po-k fills in,
//! the cursor rules and the webhook contract.

use axum::extract::State;
use axum::Json;
use serde_json::{json, Value};

use super::routes::ROUTES;
use super::sessions;
use crate::defaults;
use crate::server::AppState;

pub async fn handler(State(state): State<AppState>) -> Json<Value> {
    Json(build(&state))
}

fn schema<T: schemars::JsonSchema>() -> Value {
    serde_json::to_value(schemars::schema_for!(T)).unwrap_or(json!({}))
}

pub fn build(state: &AppState) -> Value {
    let routes: Vec<Value> = ROUTES
        .iter()
        .map(|r| {
            json!({
                "method": r.method,
                "path": r.path,
                "auth": r.auth,
                "summary": r.summary,
                "query": r.query.iter().map(|q| json!({ "name": q.name, "type": q.kind, "required": q.required, "doc": q.doc })).collect::<Vec<_>>(),
                "body": r.body,
                "response": r.response,
            })
        })
        .collect();
    json!({
        "service": "po-k",
        "version": env!("CARGO_PKG_VERSION"),
        "bind": state.config.server.bind,
        "auth": {
            "scheme": "bearer",
            "header": "Authorization: Bearer <token>",
            "public_routes": ["/health", "/help", "/docs"],
            "note": "one fleet-wide token, shared by the server, the clients on the boxes, agents, and the dashboard login",
        },
        "version_handshake": {
            "header": crate::version::HEADER,
            "rule": "every request from a po-k carries this header; a different version is refused with 409 {error, server_version, client_version}. Deploy server and clients together.",
        },
        "topology": "po-k serve runs no Claude itself. Each box runs `po-k` (the client), which connects to the server and executes its commands. A session keeps working while the connection is down; its events arrive when it is back. When the client stops, its sessions stop too and resume with their next prompt.",
        "defaults": {
            "model": defaults::MODEL,
            "effort": defaults::EFFORT,
            "permission_mode": defaults::PERMISSION_MODE,
            "permission_modes": pok_proto::PERMISSION_MODES,
            "efforts": pok_proto::EFFORTS,
            "slash_commands": false,
            "permission_timeout_secs": null,
        },
        "websockets": {
            "/client": "po-k clients (bearer token)",
            "/ui/ws": "the dashboard (login cookie)",
            "/agent": "the job socket, for agent runtimes that follow sessions without webhooks (bearer token, as the API); see job_socket",
        },
        "job_socket": job_socket(),
        "routes": routes,
        "schemas": {
            "create_session": schema::<pok_proto::CreateRequest>(),
            "send_message": schema::<sessions::MessageBody>(),
            "upload_file": schema::<sessions::FileBody>(),
            "answer": schema::<sessions::AnswerBody>(),
            "set_model": schema::<sessions::ModelBody>(),
            "set_permission_mode": schema::<sessions::ModeBody>(),
            "connect_host": schema::<super::hub::ConnectBody>(),
            "create_watch": schema::<super::hub::WatchBody>(),
            "webhook_event": webhook_event_schema(),
            "notification": notification_schema(),
        },
        "session_status_values": ["working", "awaiting_input", "idle", "ended"],
        "event_kinds": {
            "lifecycle": ["cc_started", "cc_init", "cc_stopped", "cc_recovered", "cleared", "settings_changed", "cc_exited"],
            "turns": ["prompt_queued", "user_prompt", "turn_start", "turn_end", "stop", "interrupted", "turn_interrupted"],
            "transcript": ["assistant_message", "thinking", "tool_use", "tool_result", "task_notification", "compacted"],
            "questions": ["permission_request", "user_question", "permission_decision", "permission_denied"],
            "autopilot": ["autopilot_round", "autopilot_done"],
            "other": ["rate_limit"],
        },
        "event_notes": {
            "prompt_queued": "handed to Claude Code; `user_prompt` follows when Claude picks it up, possibly in the middle of the running turn",
            "turn_start": "Claude started a turn by itself, because a background task finished",
            "turn_end": "one turn's result with its cost. With queued prompts the next turn follows at once; only `stop` means Claude is waiting",
            "stop": "Claude waits for input; carries last_assistant_message, and is_error/error when the turn failed",
            "turn_interrupted": "the claude process went away in the middle of a turn (client restart, crash); status is awaiting_input until the next prompt resumes the session",
        },
        "cursor_rules": [
            "tail cursor = `cursor` on /status and /wait, `next_cursor` on /events: the highest seq stored; use it to page forward",
            "boundary cursor = `boundary_cursor` on /status and /wait, `cursor` from POST /messages: ONLY this is valid as /wait?since=",
            "never re-arm /wait with next_cursor from /events: the tail can be higher than the boundary and the wait would block until the NEXT turn",
        ],
        "input_recipes": {
            "permission_request": "POST /sessions/{id}/permission_requests/{request_id} {behavior: allow|deny, message?, remember?}",
            "user_question": "POST /sessions/{id}/permission_requests/{request_id} {behavior: allow, answers: {question: label}} — or just POST /sessions/{id}/messages {text}",
            "turn_interrupted": "POST /sessions/{id}/messages {text: \"continue\"}",
        },
        "routing_meta": {
            "rule": "a watch (wake / webhook / POST /watches) needs routing metadata: platform, chat_id, thread_id (non-empty strings) in meta, or inherited from the host's meta (explicit keys overlay the host's); otherwise 400",
            "zulip": { "platform": "zulip", "chat_id": "stream:<stream>", "thread_id": "<topic>" },
            "escape_hatch": { "unrouted": true },
            "max_bytes": defaults::META_MAX_BYTES,
        },
        "webhook": {
            "events": ["finished", "needs_input", "ended", "connection_lost", "connection_restored", "session_lost"],
            "headers": { "x-webhook-signature": "hex HMAC-SHA256 of the exact body under the secret", "x-request-id": "<notification_id>:<attempt> (fresh per attempt, so a replay is not deduped away)", "x-pok-event": "pok_notification" },
            "body_is_metadata_only": true,
            "secret": "referenced by env var name (`secret_env`, read from the `po-k serve` environment) or file path (`secret_file`); never stored or echoed",
            "loop": "boundary → notification row (exactly one per watch/event/boundary_cursor) → POST → receiver acts → POST /notifications/{id}/ack",
            "ack_rule": "finished, needs_input, ended, session_lost require an ack (`requires_ack: true`); ack AFTER acting on it (reply posted / follow-up prompt sent / permission answered). Connectivity events auto-ack on 2xx.",
            "replay": format!("an unacked notification is POSTed again after ack_timeout_secs (default {}, per watch), then with doubling intervals up to {} s, at most {} attempts, then state=failed; `attempt` in the body increases, `notification_id` stays", defaults::ACK_TIMEOUT.as_secs(), defaults::REPLAY_MAX_INTERVAL.as_secs(), defaults::REPLAY_MAX_ATTEMPTS),
            "transport_failure": "connection refused / 5xx / 429 → retried with backoff 30 s → 15 m (state stays pending); other 4xx → state=failed with last_error (fix the route or secret)",
            "on_receipt": "if first_delivered_at is set (a replay), GET /notifications/{id} first and stop if already acked; the body lists `unacked_previous` (older notifications of the same watch still owed an ack)",
            "restart": "pending and overdue rows are delivered after `po-k serve` restarts; DELETE /watches/{id} and DELETE /hosts/{host} cancel outstanding rows",
        },
        "quickstart": [
            "GET /hosts  → the boxes that are connected",
            "POST /hosts {\"host\": \"<box>\", \"webhook\": {\"url\": \"http://127.0.0.1:8644/webhooks/pok\", \"secret_env\": \"POK_WEBHOOK_SECRET\"}}",
            "POST /hosts/<box>/sessions {\"cwd\": \"/workspace\", \"model\": \"fable\", \"plugins\": [\"/zirzen/base/plugins/sapi\"], \"wake\": true}  → 201 {session_id, watch}",
            "POST /hosts/<box>/sessions/<sid>/messages {\"text\": \"...\"}  → {cursor}",
            "the webhook fires with {notification_id, event, boundary_cursor, origin}; GET /hosts/<box>/sessions/<sid>/messages?offset=-1&size=10 to read the reply",
            "act on it, then POST /notifications/<notification_id>/ack (otherwise it is re-sent after ack_timeout_secs)",
            "short tasks only: GET /hosts/<box>/sessions/<sid>/wait?since=<cursor>&timeout=120",
            "DELETE /hosts/<box>/sessions/<sid>",
        ],
    })
}

fn job_socket() -> Value {
    use crate::server::agent_ws;
    json!({
        "path": agent_ws::PATH,
        "proto": agent_ws::PROTO,
        "auth": "Authorization: Bearer <token>, as the API; 401 before the upgrade. Owner-limited logins are welcome: other owners' sessions are `unknown`. Asked again every minute; when no longer valid: `refused`, then close",
        "frames": "text, one JSON object each, at most 1 MB; unknown fields and types are ignored",
        "heartbeat": "both sides ping every 15 s; the server drops a client it has heard nothing from for 45 s, and its watches",
        "max_jobs": agent_ws::MAX_JOBS,
        "client": {
            "hello": { "type": "hello", "proto": 1, "client": "<name and version>" },
            "watch": { "type": "watch", "jobs": ["<session_id>"] },
            "unwatch": { "type": "unwatch", "jobs": ["<session_id>"] },
            "cancel": { "type": "cancel", "id": "<any, echoed>", "job": "<session_id>" },
        },
        "server": {
            "hello": { "type": "hello", "proto": 1, "server": format!("po-k {}", crate::version::VERSION) },
            "job": { "type": "job", "job": "<session_id>", "state": "working | needs_input | finished | ended | unknown", "cursor": "boundary cursor; 0 for unknown or before the first boundary", "online": "is its box connected", "offline_since": "while offline", "host": "", "name": "", "detail": "needs_input / finished / ended: {kind, seq, ts, payload?, error?, autopilot?}; never what Claude wrote" },
            "result": { "type": "result", "id": "<the cancel's id>", "ok": "bool", "error": "when not ok" },
            "refused": { "type": "refused", "error": "", "then": "the server closes" },
        },
        "states": { "working": "working", "needs_input": "awaiting_input", "finished": "idle", "ended": "ended", "unknown": "no such session, its box no longer has it, or this login may not see it" },
        "rules": [
            "hello first: anything else, or another proto, gets refused and the connection closes",
            "the state of a job is sent right after it is watched (again after a watch of it again), then whenever a field changes; only the latest state of a quickly changing job goes out",
            "cursor grows with every new needs_input, finished or ended and survives restarts: remember the last one acted on",
            "online: false is sent at once, with offline_since; the state stays the last known one",
            "cancel = POST /sessions/{id}/interrupt",
            "create sessions with wake: false; after any interruption connect again and watch again",
        ],
    })
}

fn webhook_event_schema() -> Value {
    json!({
        "type": "object",
        "description": "POSTed to the watch's webhook URL on every turn boundary and connectivity change, and again while unacknowledged. Metadata only — fetch content with GET .../events.",
        "properties": {
            "event_type": { "const": "pok_notification" },
            "notification_id": { "type": "string", "description": "stable across replays; POST /notifications/{id}/ack when handled" },
            "attempt": { "type": "integer", "description": "POST attempts so far including this one; when first_delivered_at is set this is a replay of a still-unacked notification — check GET /notifications/{id} before acting" },
            "first_delivered_at": { "type": ["string", "null"] },
            "requires_ack": { "type": "boolean" },
            "unacked_previous": { "type": "array", "items": { "type": "string" }, "description": "older notifications of the same watch still owed an ack" },
            "event": { "enum": ["finished", "needs_input", "ended", "connection_lost", "connection_restored", "session_lost"] },
            "host": { "type": "string" },
            "session_id": { "type": "string" },
            "watch_id": { "type": "string" },
            "status": { "type": ["string", "null"], "enum": ["working", "awaiting_input", "idle", "ended", null] },
            "boundary_cursor": { "type": "integer", "description": "arm the next /wait with this" },
            "deciding_event": { "type": ["object", "null"], "properties": { "kind": {}, "seq": {}, "ts": {}, "payload": { "description": "present for user_question, permission_request and turn_interrupted" } } },
            "message": { "type": ["string", "null"], "description": "human-readable detail for connection events" },
            "origin": { "type": "object", "description": "templating-safe projection of the watch's meta: platform, chat_id, chat_name, thread_id, user_id, user_name, session_key, hint — always present, empty string when unknown" },
            "ts": { "type": "string" }
        },
        "required": ["event_type", "notification_id", "attempt", "event", "host", "session_id", "watch_id", "boundary_cursor", "requires_ack", "ts"]
    })
}

fn notification_schema() -> Value {
    json!({
        "type": "object",
        "description": "A row of the notification log (GET /notifications). One per watch/event/boundary_cursor.",
        "properties": {
            "id": { "type": "string" },
            "watch_id": { "type": "string" },
            "host": { "type": "string" },
            "session_id": { "type": "string" },
            "event": { "type": "string" },
            "boundary_cursor": { "type": "integer" },
            "status": { "type": ["string", "null"] },
            "deciding_event": { "type": ["object", "null"] },
            "message": { "type": ["string", "null"] },
            "origin": { "type": ["object", "null"] },
            "requires_ack": { "type": "boolean" },
            "state": { "enum": ["pending", "delivered", "acked", "failed", "cancelled"], "description": "pending = not yet accepted by the receiver; delivered = accepted, ack outstanding (replayed after ack_timeout); acked = done; failed = gave up (4xx or too many replays); cancelled = watch stopped" },
            "attempts": { "type": "integer" },
            "next_attempt_at": { "type": ["string", "null"] },
            "first_delivered_at": { "type": ["string", "null"] },
            "delivered_at": { "type": ["string", "null"] },
            "acked_at": { "type": ["string", "null"] },
            "last_error": { "type": ["string", "null"] },
            "created_at": { "type": "string" },
            "updated_at": { "type": "string" }
        }
    })
}

#[cfg(test)]
mod tests {
    use crate::server::http::test_support::*;

    #[tokio::test]
    async fn docs_list_every_route_and_carry_schemas() {
        let st = test_state().await;
        let v = super::build(&st);
        let paths: Vec<String> = v["routes"].as_array().unwrap().iter().map(|r| format!("{} {}", r["method"].as_str().unwrap(), r["path"].as_str().unwrap())).collect();
        assert_eq!(paths.len(), super::ROUTES.len());
        assert!(paths.contains(&"POST /hosts/{host}/sessions".to_string()));
        assert!(paths.contains(&"ANY /hosts/{host}/sessions/{*rest}".to_string()));
        let schemas = v["schemas"].as_object().unwrap();
        for key in ["create_session", "send_message", "upload_file", "answer", "set_model", "connect_host", "create_watch", "webhook_event", "notification"] {
            assert!(schemas.contains_key(key), "missing schema {key}");
        }
        assert_eq!(v["schemas"]["create_session"]["required"], serde_json::json!(["cwd"]));
        assert_eq!(v["defaults"]["model"], "fable");
        assert_eq!((v["websockets"]["/agent"].is_string(), v["job_socket"]["path"].as_str(), v["job_socket"]["proto"].as_u64()), (true, Some("/agent"), Some(1)));
        // Every route body key refers to an existing schema.
        for r in super::ROUTES {
            if let Some(b) = r.body {
                assert!(schemas.contains_key(b), "route {} {} references unknown schema {b}", r.method, r.path);
            }
        }
    }
}
