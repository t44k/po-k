//! Questions about one session: pages of events, status, waiting for a turn to
//! end, cost, capabilities. Answers come from the server's own copy, so they
//! work while the box is offline.

use futures::stream::Stream;
use pok_proto::{kinds, Event, Reply, Status};
use serde_json::{json, Value};
use std::time::Duration;

use super::db::{self, View};
use super::fleet::Row;
use super::AppState;

pub const DEFAULT_WAIT: u64 = 30;
pub const MAX_WAIT: u64 = 60;
/// Upper bound on `size` of one page.
pub const MAX_SIZE: i64 = 1000;
const STREAM_BATCH: i64 = 500;
pub const BOUNDARY_WAIT_DEFAULT: u64 = 60;
const BOUNDARY_WAIT_MAX: u64 = 600;

pub fn not_found(sid: &str) -> Reply {
    Reply::error(404, format!("session {sid} not found"))
}

fn failed(e: anyhow::Error) -> Reply {
    Reply::error(500, format!("{e:#}"))
}

/// One long-poll page. `offset >= 0` returns events with `seq > offset`;
/// `-1` the latest `size` events. `follow` with `-1` waits for events that
/// arrive after the call.
pub async fn page(state: &AppState, sid: &str, view: View, offset: i64, size: i64, wait: u64, follow: bool) -> Reply {
    let Some(row) = state.fleet.session(sid) else { return not_found(sid) };
    let size = size.clamp(1, MAX_SIZE);
    let offset = if follow && offset < 0 { row.last_seq } else { offset };
    let select = || async {
        if offset < 0 {
            db::events_before(&state.db, sid, view, i64::MAX, size).await
        } else {
            db::events_after(&state.db, sid, view, offset, size).await
        }
    };
    // Register before the first look, or an event stored in between would be
    // missed until the timeout.
    let notify = state.fleet.bus.subscribe(sid).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(wait.min(MAX_WAIT));
    let events = loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match select().await {
            Err(e) => return failed(e),
            Ok(events) if !events.is_empty() => break events,
            Ok(events) => {
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    break events;
                }
            }
        }
    };
    let next = events.last().map(|e| e.seq).unwrap_or(offset.max(0));
    let key = if view == View::Transcript { "messages" } else { "events" };
    Reply::ok(json!({ key: events.iter().map(render).collect::<Vec<_>>(), "next_cursor": next }))
}

/// `{seq, ts, kind, ...payload}`
pub fn render(e: &Event) -> Value {
    let mut out = json!({ "seq": e.seq, "ts": e.ts, "kind": e.kind });
    let map = out.as_object_mut().expect("object");
    match &e.payload {
        Value::Object(p) => {
            for (k, v) in p {
                map.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
        other => {
            map.insert("payload".into(), other.clone());
        }
    }
    out
}

/// Endless stream of events after `since`; dropping it ends it.
pub fn stream(state: AppState, sid: String, view: View, since: i64) -> impl Stream<Item = Event> {
    async_stream::stream! {
        let notify = state.fleet.bus.subscribe(&sid).await;
        let mut cursor = since;
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let events = match db::events_after(&state.db, &sid, view, cursor, STREAM_BATCH).await {
                Ok(e) => e,
                Err(e) => {
                    tracing::warn!(sid, error = %e, "event stream query failed");
                    break;
                }
            };
            let full = events.len() as i64 == STREAM_BATCH;
            for e in events {
                cursor = e.seq;
                yield e;
            }
            if !full {
                let _ = tokio::time::timeout(Duration::from_secs(30), notified).await;
            }
        }
    }
}

/// The event behind a status: its payload only where an answer needs it, and
/// never what Claude wrote.
pub async fn deciding_event(state: &AppState, sid: &str, seq: Option<i64>) -> Value {
    let Some(seq) = seq else { return Value::Null };
    let Ok(Some(e)) = db::event(&state.db, sid, seq).await else { return Value::Null };
    let mut out = json!({ "kind": e.kind, "seq": e.seq, "ts": e.ts });
    if matches!(e.kind.as_str(), kinds::USER_QUESTION | kinds::PERMISSION_REQUEST | kinds::TURN_INTERRUPTED) {
        out["payload"] = e.payload.clone();
    }
    for k in ["autopilot", "is_error", "error", "interrupted"] {
        if let Some(v) = e.payload.get(k).filter(|_| e.kind == kinds::STOP) {
            out[k] = v.clone();
        }
    }
    out
}

async fn status_body(state: &AppState, row: &Row) -> Value {
    let (status, seq) = row.status();
    let v = row.view();
    json!({
        "session_id": v.info.session_id,
        "status": status,
        "cursor": row.last_seq,
        "boundary_cursor": seq.unwrap_or(0),
        "deciding_event": deciding_event(state, &v.info.session_id, seq).await,
        "open_requests": row.fold.status.open_requests(),
        "ended_at": v.info.ended_at,
        "autopilot": row.fold.autopilot,
        "host_connected": state.fleet.offline_for(&row.host).is_none(),
    })
}

pub async fn status(state: &AppState, sid: &str) -> Reply {
    match state.fleet.session(sid) {
        Some(row) => Reply::ok(status_body(state, &row).await),
        None => not_found(sid),
    }
}

/// Block until the session reaches a boundary (idle, awaiting input, ended)
/// newer than `since`.
///
/// `since` is compared with the *boundary* cursor, not the tail: other events
/// may follow a `stop`, so re-arming with the tail would miss the turn that
/// just ended. Use `boundary_cursor` from here or from `status`, or the
/// `cursor` that sending a prompt returned.
pub async fn wait(state: &AppState, sid: &str, since: i64, timeout: u64) -> Reply {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout.min(BOUNDARY_WAIT_MAX));
    let notify = state.fleet.bus.subscribe(sid).await;
    let mut timed_out = false;
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let Some(row) = state.fleet.session(sid) else { return not_found(sid) };
        let (status, seq) = row.status();
        let reached = match status {
            Status::Ended => true,
            Status::Idle | Status::AwaitingInput => seq.is_some_and(|s| s > since),
            Status::Working => false,
        };
        if reached || timed_out {
            let mut body = status_body(state, &row).await;
            body["boundary_cursor"] = json!(seq.unwrap_or(since));
            if !reached {
                body["timed_out"] = json!(true);
            }
            return Reply::ok(body);
        }
        timed_out = tokio::time::timeout_at(deadline, notified).await.is_err();
    }
}

pub fn cost(state: &AppState, sid: &str) -> Reply {
    let Some(row) = state.fleet.session(sid) else { return not_found(sid) };
    let c = &row.fold.cost;
    Reply::ok(json!({
        "session_id": sid,
        "total_cost_usd": c.total(),
        "input_tokens": c.input_tokens,
        "output_tokens": c.output_tokens,
        "cache_creation_input_tokens": c.cache_creation_input_tokens,
        "cache_read_input_tokens": c.cache_read_input_tokens,
    }))
}

/// What the session can do, as Claude Code itself reported it. That report
/// comes with the first prompt; before it only the request is known.
pub async fn capabilities(state: &AppState, sid: &str) -> Reply {
    let Some(row) = state.fleet.session(sid) else { return not_found(sid) };
    let init = match db::latest_of_kind(&state.db, sid, kinds::CC_INIT).await {
        Ok(e) => e.map(|e| e.payload),
        Err(e) => return failed(e),
    };
    let i = &row.info;
    let get = |k: &str| init.as_ref().and_then(|p| p.get(k)).cloned().unwrap_or(json!([]));
    let mcp = match &init {
        Some(p) => p.get("mcp_servers").cloned().unwrap_or(json!([])),
        None => i.mcp_servers.iter().map(|n| json!({ "name": n, "status": "configured" })).collect(),
    };
    Reply::ok(json!({
        "session_id": sid,
        "name": i.name,
        "reported_by_claude": init.is_some(),
        "requested_plugins": i.plugins,
        "capabilities": {
            "tools": get("tools"),
            "mcp_servers": mcp,
            "plugins": get("plugins"),
            "agents": get("agents"),
            "skills": get("skills"),
            "slash_commands": get("slash_commands"),
            "settings": { "model": i.model, "effort": i.effort, "permission_mode": i.permission_mode, "agent": i.agent },
        },
        "api_key_source": init.as_ref().and_then(|p| p.get("api_key_source")),
        "claude_version": init.as_ref().and_then(|p| p.get("claude_version")),
    }))
}
