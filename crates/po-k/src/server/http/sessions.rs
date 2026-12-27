//! Session endpoints: thin adapters between HTTP and the fleet. The same
//! routes work for the whole fleet (`/sessions/...`) and under the box a
//! session lives on (`/hosts/{host}/sessions/...`, see `hub::scoped`).

use axum::body::Body;
use axum::extract::{Path, RawQuery, State};
use axum::Extension;
use axum::http::{header, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::StreamExt;
use pok_proto::{Answer, Attachment, Command, Reply, Status};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::convert::Infallible;
use std::time::Duration;

use super::body::PokJson;
use super::{adapt, params, Resp};
use crate::auth::Principal;
use crate::server::db::{self, View};
use crate::server::{query, AppState};

/// `POST /sessions/{id}/messages`
#[derive(Debug, Deserialize, JsonSchema)]
pub struct MessageBody {
    /// The prompt. While a `user_question` is open this answers it instead.
    #[serde(default)]
    pub text: String,
    /// Files that go with it, 20 MB together. They are saved to
    /// `<cwd>/.po-k-inbox/`; images are also shown to Claude directly.
    #[serde(default)]
    pub files: Vec<Attachment>,
}

/// `POST /sessions/{id}/files`
#[derive(Debug, Deserialize, JsonSchema)]
pub struct FileBody {
    /// Bare file name (no `/`, `\` or `..`). Written to `<cwd>/.po-k-inbox/`.
    pub filename: String,
    /// File content, base64.
    pub content_base64: String,
}

/// `POST /sessions/{id}/permission_requests/{req_id}`
#[derive(Debug, Deserialize, JsonSchema)]
pub struct AnswerBody {
    /// `allow` or `deny`.
    pub behavior: String,
    /// Reason shown to Claude when denying.
    #[serde(default)]
    pub message: Option<String>,
    /// For a `user_question`: question text → chosen label, free text, or an
    /// array of labels when the question is multi-select.
    #[serde(default)]
    pub answers: Option<Map<String, Value>>,
    /// Also apply the permission changes listed in the request's `suggestions`.
    #[serde(default)]
    pub remember: bool,
}

/// `POST /sessions/{id}/model`
#[derive(Debug, Deserialize, JsonSchema)]
pub struct ModelBody {
    /// Alias (`fable`, `opus`, `sonnet`, `haiku`) or full model id.
    pub model: String,
}

/// `POST /sessions/{id}/permission_mode`
#[derive(Debug, Deserialize, JsonSchema)]
pub struct ModeBody {
    /// `default`, `acceptEdits`, `plan`, `bypassPermissions`, `dontAsk`, `auto` or `manual`.
    pub mode: String,
}

/// Live sessions this principal may see; `all=1` includes ended ones.
pub fn list_body(state: &AppState, who: &Principal, host: Option<&str>, q: Option<&str>) -> Value {
    let all = params::flag(q.unwrap_or(""), "all");
    let rows: Vec<_> = state.fleet.sessions_for(host, who).into_iter().filter(|s| all || s.status != Status::Ended).collect();
    json!(rows)
}

pub async fn list(State(state): State<AppState>, Extension(who): Extension<Principal>, RawQuery(q): RawQuery) -> Resp {
    adapt(Reply::ok(list_body(&state, &who, None, q.as_deref())))
}

pub async fn detail(State(state): State<AppState>, Path(sid): Path<String>) -> Resp {
    adapt(match state.fleet.session(&sid) {
        Some(r) => Reply::ok(serde_json::to_value(r.view()).unwrap_or_default()),
        None => query::not_found(&sid),
    })
}

/// End a live session. An ended one is only removed with `purge=1`, so a
/// retried DELETE never destroys a transcript.
pub async fn delete(State(state): State<AppState>, Path(sid): Path<String>, RawQuery(q): RawQuery) -> Resp {
    let Some(row) = state.fleet.session(&sid) else { return adapt(query::not_found(&sid)) };
    if row.status().0 != Status::Ended {
        return adapt(state.fleet.session_command(&sid, Command::Delete { sid: sid.clone() }).await);
    }
    if params::flag(q.as_deref().unwrap_or(""), "purge") {
        return adapt(state.fleet.purge(&sid).await);
    }
    adapt(Reply::ok(json!({ "ok": true, "session_id": sid, "note": "already ended; purge=1 deletes its transcript" })))
}

async fn command(state: &AppState, sid: &str, c: Command) -> Resp {
    adapt(state.fleet.session_command(sid, c).await)
}

pub async fn message(State(state): State<AppState>, Path(sid): Path<String>, PokJson(b): PokJson<MessageBody>) -> Resp {
    command(&state, &sid.clone(), Command::Send { sid, text: b.text, files: b.files }).await
}

pub async fn interrupt(State(state): State<AppState>, Path(sid): Path<String>) -> Resp {
    command(&state, &sid.clone(), Command::Interrupt { sid }).await
}

pub async fn clear(State(state): State<AppState>, Path(sid): Path<String>) -> Resp {
    command(&state, &sid.clone(), Command::Clear { sid }).await
}

pub async fn upload(State(state): State<AppState>, Path(sid): Path<String>, PokJson(b): PokJson<FileBody>) -> Resp {
    command(&state, &sid.clone(), Command::Upload { sid, filename: b.filename, content_base64: b.content_base64 }).await
}

/// `GET /sessions/{id}/images/{image_id}`
pub async fn image(State(state): State<AppState>, Path((sid, id)): Path<(String, String)>) -> Response {
    image_response(&state, &sid, &id).await
}

/// A picture of a conversation, as itself. Its id is its hash, so it never
/// changes.
pub async fn image_response(state: &AppState, sid: &str, id: &str) -> Response {
    let found = match pok_proto::is_image_id(id) {
        true => db::image(&state.db, sid, id).await,
        false => Ok(None),
    };
    match found {
        Ok(Some((media_type, data))) => Response::builder()
            .header(header::CONTENT_TYPE, media_type)
            .header(header::CACHE_CONTROL, "private, max-age=31536000, immutable")
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .header(header::CONTENT_SECURITY_POLICY, "default-src 'none'")
            .body(Body::from(data))
            .expect("response"),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": format!("image {id} not found in session {sid}") }))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("{e:#}") }))).into_response(),
    }
}

/// `GET /sessions/{id}/tasks/{task_id}?from=`
pub async fn task_output(State(state): State<AppState>, Path((sid, task_id)): Path<(String, String)>, RawQuery(q): RawQuery) -> Resp {
    let from = match params::qget(q.as_deref().unwrap_or(""), "from").map(|v| v.parse()) {
        None => None,
        Some(Ok(n)) => Some(n),
        Some(Err(_)) => return adapt(Reply::error(400, "from must be a position: the `to` of the previous answer")),
    };
    command(&state, &sid.clone(), Command::PeekTask { sid, task_id, from }).await
}

pub async fn set_model(State(state): State<AppState>, Path(sid): Path<String>, PokJson(b): PokJson<ModelBody>) -> Resp {
    command(&state, &sid.clone(), Command::SetModel { sid, model: b.model }).await
}

pub async fn set_permission_mode(State(state): State<AppState>, Path(sid): Path<String>, PokJson(b): PokJson<ModeBody>) -> Resp {
    command(&state, &sid.clone(), Command::SetPermissionMode { sid, mode: b.mode }).await
}

pub async fn answer(State(state): State<AppState>, Path((sid, request_id)): Path<(String, String)>, PokJson(b): PokJson<AnswerBody>) -> Resp {
    let answer = Answer { behavior: b.behavior, message: b.message, answers: b.answers, remember: b.remember };
    command(&state, &sid.clone(), Command::Answer { sid, request_id, answer }).await
}

pub async fn status(State(state): State<AppState>, Path(sid): Path<String>) -> Resp {
    adapt(query::status(&state, &sid).await)
}

pub async fn wait(State(state): State<AppState>, Path(sid): Path<String>, RawQuery(q): RawQuery) -> Resp {
    let (since, timeout) = params::wait(q.as_deref().unwrap_or(""));
    adapt(query::wait(&state, &sid, since, timeout).await)
}

pub async fn cost(State(state): State<AppState>, Path(sid): Path<String>) -> Resp {
    adapt(query::cost(&state, &sid))
}

pub async fn capabilities(State(state): State<AppState>, Path(sid): Path<String>) -> Resp {
    adapt(query::capabilities(&state, &sid).await)
}

async fn page(state: AppState, sid: String, q: Option<String>, view: View) -> Resp {
    match params::page(q.as_deref().unwrap_or("")) {
        Ok(p) => adapt(query::page(&state, &sid, view, p.offset, p.size, p.wait, p.follow).await),
        Err(e) => adapt(Reply::error(400, e)),
    }
}

pub async fn events(State(state): State<AppState>, Path(sid): Path<String>, RawQuery(q): RawQuery) -> Resp {
    page(state, sid, q, View::All).await
}

pub async fn messages(State(state): State<AppState>, Path(sid): Path<String>, RawQuery(q): RawQuery) -> Resp {
    page(state, sid, q, View::Transcript).await
}

pub async fn events_stream(State(state): State<AppState>, Path(sid): Path<String>, RawQuery(q): RawQuery) -> Response {
    sse(state, sid, q, View::All)
}

pub async fn messages_stream(State(state): State<AppState>, Path(sid): Path<String>, RawQuery(q): RawQuery) -> Response {
    sse(state, sid, q, View::Transcript)
}

fn sse(state: AppState, sid: String, q: Option<String>, view: View) -> Response {
    if state.fleet.session(&sid).is_none() {
        return (StatusCode::NOT_FOUND, Json(query::not_found(&sid).body)).into_response();
    }
    let since = params::since(q.as_deref().unwrap_or(""));
    let rows = query::stream(state, sid, view, since).map(|e| {
        let data = query::render(&e).to_string();
        Ok::<_, Infallible>(SseEvent::default().event(&e.kind).data(data).id(e.seq.to_string()))
    });
    Sse::new(rows).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keepalive")).into_response()
}
