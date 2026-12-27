//! Claude Code's stream-json output → po-k events.
//!
//! [`Projector`] is a pure state machine: one parsed stdout line in, a list of
//! [`Out`] out. It knows nothing about processes, files or the server, so it is
//! tested against recorded traffic (`tests/fixtures/stream/`).
//!
//! What the recordings show and this module relies on:
//!
//!   - `system/session_state_changed` (`running` / `requires_action` / `idle`,
//!     enabled by `CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS=1`) is the exact turn
//!     boundary. A `result` is not: with a queued prompt, Claude goes straight
//!     from one result into the next turn.
//!   - With `--replay-user-messages` a prompt comes back, with the `uuid` po-k
//!     gave it, at the moment Claude picks it up — possibly in the middle of
//!     the running turn.
//!   - A finished background task starts a turn nobody prompted.
//!   - Local commands (`set_model`) also replay a user message; its uuid is not
//!     one of ours.
//!
//! Pictures leave here whole; whoever stores an event passes it through
//! [`pictures`] first.

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use pok_proto::{image_type, kinds, Delta};
use serde_json::{json, Map, Value};
use std::collections::HashSet;

/// Strings longer than this are cut before an event is stored.
const MAX_TEXT: usize = 256 * 1024;

#[derive(Debug, Clone, PartialEq)]
pub enum Out {
    Event(&'static str, Value),
    Delta(Delta),
    /// Claude asks; the event has been emitted already.
    Request { id: String, input: Value, suggestions: Value, question: bool },
    /// Claude no longer waits for this answer.
    Cancelled(String),
    /// Answer to one of our control requests.
    Control { id: String, result: Result<Value, String> },
    /// Claude waits for input and nothing is queued.
    Idle(TurnSummary),
}

/// How the last turn before an idle ended.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TurnSummary {
    pub last_message: Option<String>,
    pub is_error: bool,
    /// The user interrupted the turn.
    pub aborted: bool,
    pub error: Option<String>,
}

impl TurnSummary {
    pub fn stop_payload(&self) -> Value {
        let mut p = Map::new();
        p.insert("last_assistant_message".into(), json!(self.last_message));
        if self.is_error {
            p.insert("is_error".into(), json!(true));
        }
        if self.aborted {
            p.insert("interrupted".into(), json!(true));
        }
        if let Some(e) = &self.error {
            p.insert("error".into(), json!(e));
        }
        Value::Object(p)
    }
}

#[derive(Debug, Default)]
pub struct Projector {
    /// Prompts sent but not picked up yet, in order: the payloads of their
    /// events, with `uuid` and `text`.
    queued: Vec<Value>,
    /// Tasks that are part of the conversation: Claude waits for them.
    foreground: HashSet<String>,
    /// Has this process ever reported its state? Older builds do not.
    has_state: bool,
    /// Something happened since the last idle.
    turn_open: bool,
    last_turn: TurnSummary,
    task_summary: Option<String>,
    rate_status: Option<String>,
    init: Option<Value>,
    /// Open `can_use_tool` requests.
    open: Vec<String>,
}

impl Projector {
    /// Register a prompt written to stdin.
    pub fn sent(&mut self, prompt: Value) {
        self.queued.push(prompt);
    }

    /// Is Claude busy, or about to be?
    pub fn busy(&self) -> bool {
        self.turn_open || !self.queued.is_empty()
    }

    /// Prompts Claude never picked up.
    pub fn undelivered(&self) -> Vec<String> {
        self.queued.iter().map(|p| str_at(p, "text").to_string()).collect()
    }

    pub fn on_message(&mut self, m: &Value) -> Vec<Out> {
        let mut out = Vec::new();
        match str_at(m, "type") {
            "system" => self.system(m, &mut out),
            "user" => self.user(m, &mut out),
            "assistant" => self.assistant(m, &mut out),
            "stream_event" => stream_event(&m["event"], &mut out),
            "result" => self.result(m, &mut out),
            "control_request" => self.control_request(m, &mut out),
            "control_cancel_request" => {
                let id = str_at(m, "request_id").to_string();
                if let Some(i) = self.open.iter().position(|o| *o == id) {
                    self.open.remove(i);
                    out.push(Out::Event(kinds::PERMISSION_DECISION, json!({ "request_id": id, "behavior": "cancelled" })));
                    out.push(Out::Cancelled(id));
                }
            }
            "control_response" => {
                let r = &m["response"];
                let result = match str_at(r, "subtype") {
                    "success" => Ok(r.get("response").cloned().unwrap_or(Value::Null)),
                    _ => Err(r.get("error").and_then(Value::as_str).unwrap_or("control request failed").to_string()),
                };
                out.push(Out::Control { id: str_at(r, "request_id").into(), result });
            }
            "rate_limit_event" => {
                let info = &m["rate_limit_info"];
                let status = str_at(info, "status").to_string();
                let changed = self.rate_status.as_deref().unwrap_or("allowed") != status;
                if changed && !status.is_empty() {
                    out.push(Out::Event(
                        kinds::RATE_LIMIT,
                        json!({ "status": status, "type": info.get("rateLimitType"), "resets_at": info.get("resetsAt") }),
                    ));
                    self.rate_status = Some(status);
                }
            }
            _ => {}
        }
        out
    }

    /// The answer to a request was sent.
    pub fn answered(&mut self, request_id: &str) {
        self.open.retain(|o| o != request_id);
    }

    fn system(&mut self, m: &Value, out: &mut Vec<Out>) {
        match str_at(m, "subtype") {
            "init" => {
                let names = |key: &str| -> Value {
                    m.get(key)
                        .and_then(Value::as_array)
                        .map(|a| a.iter().map(|p| p.get("name").cloned().unwrap_or_else(|| p.clone())).collect())
                        .unwrap_or(json!([]))
                };
                let init = json!({
                    "cc_session_id": m.get("session_id"),
                    "model": m.get("model"),
                    "permission_mode": m.get("permissionMode"),
                    "api_key_source": m.get("apiKeySource"),
                    "claude_version": m.get("claude_code_version"),
                    "tools": names("tools"),
                    "mcp_servers": m.get("mcp_servers").cloned().unwrap_or(json!([])),
                    "plugins": names("plugins"),
                    "agents": names("agents"),
                    "skills": names("skills"),
                    "slash_commands": names("slash_commands"),
                });
                // Repeated at every turn; only news is worth an event.
                if self.init.as_ref() != Some(&init) {
                    self.init = Some(init.clone());
                    out.push(Out::Event(kinds::CC_INIT, init));
                }
            }
            "session_state_changed" => {
                self.has_state = true;
                match str_at(m, "state") {
                    "running" if !self.turn_open && self.queued.is_empty() => {
                        self.turn_open = true;
                        out.push(Out::Event(kinds::TURN_START, json!({ "reason": self.task_summary.take() })));
                    }
                    "idle" => self.idle(out),
                    _ => {}
                }
            }
            "task_started" if m["is_backgrounded"] == false => {
                self.foreground.insert(str_at(m, "task_id").into());
            }
            // Something that takes long can be moved to the background.
            "background_tasks_changed" => {
                for t in m.get("tasks").and_then(Value::as_array).into_iter().flatten() {
                    self.foreground.remove(str_at(t, "task_id"));
                }
            }
            "task_notification" if self.foreground.remove(str_at(m, "task_id")) => {}
            "task_notification" => {
                let summary = m.get("summary").and_then(Value::as_str).map(str::to_string);
                out.push(Out::Event(
                    kinds::TASK_NOTIFICATION,
                    json!({ "task_id": m.get("task_id"), "tool_use_id": m.get("tool_use_id"), "status": m.get("status"), "summary": summary }),
                ));
                self.task_summary = summary;
            }
            "compact_boundary" => {
                out.push(Out::Event(kinds::COMPACTED, m.get("compact_metadata").cloned().unwrap_or(json!({}))))
            }
            "permission_denied" => out.push(Out::Event(
                kinds::PERMISSION_DENIED,
                json!({ "tool": m.get("tool_name"), "tool_use_id": m.get("tool_use_id"), "message": m.get("message") }),
            )),
            "api_retry" => {
                let text = format!(
                    "API error ({}), retry {} of {}",
                    m.get("error").and_then(Value::as_str).unwrap_or("unknown"),
                    m.get("attempt").and_then(Value::as_i64).unwrap_or(0),
                    m.get("max_retries").and_then(Value::as_i64).unwrap_or(0),
                );
                out.push(Out::Delta(Delta::Note { text }));
            }
            _ => {}
        }
    }

    fn idle(&mut self, out: &mut Vec<Out>) {
        // A prompt that is already on its way starts the next turn at once, so
        // this is not the end of the work.
        if !self.queued.is_empty() {
            return;
        }
        if std::mem::take(&mut self.turn_open) {
            self.open.clear();
            out.push(Out::Idle(std::mem::take(&mut self.last_turn)));
        }
    }

    fn picked_up(&mut self, uuid: &str, out: &mut Vec<Out>) -> bool {
        let Some(i) = self.queued.iter().position(|p| str_at(p, "uuid") == uuid) else { return false };
        self.turn_open = true;
        out.push(Out::Event(kinds::USER_PROMPT, self.queued.remove(i)));
        true
    }

    fn user(&mut self, m: &Value, out: &mut Vec<Out>) {
        if m.get("isReplay").and_then(Value::as_bool) == Some(true) {
            self.picked_up(str_at(m, "uuid"), out);
            return;
        }
        let parent = m.get("parent_tool_use_id").filter(|p| !p.is_null());
        let Some(blocks) = m["message"]["content"].as_array() else { return };
        for b in blocks {
            match str_at(b, "type") {
                "tool_result" => {
                    let mut p = json!({
                        "tool_use_id": b.get("tool_use_id"),
                        "content": clip(b.get("content").cloned().unwrap_or(Value::Null)),
                        "is_error": b.get("is_error").and_then(Value::as_bool).unwrap_or(false),
                    });
                    if let Some(parent) = parent {
                        p["parent_tool_use_id"] = parent.clone();
                    }
                    out.push(Out::Event(kinds::TOOL_RESULT, p));
                }
                "text" if parent.is_none() && str_at(b, "text").starts_with("[Request interrupted") => {
                    self.last_turn.aborted = true;
                    out.push(Out::Event(kinds::INTERRUPTED, json!({ "text": b["text"] })));
                }
                _ => {}
            }
        }
    }

    fn assistant(&mut self, m: &Value, out: &mut Vec<Out>) {
        let parent = m.get("parent_tool_use_id").filter(|p| !p.is_null());
        let Some(blocks) = m["message"]["content"].as_array() else { return };
        for b in blocks {
            let (kind, mut p) = match str_at(b, "type") {
                "text" if !str_at(b, "text").trim().is_empty() => (
                    kinds::ASSISTANT_MESSAGE,
                    json!({ "text": clip(b["text"].clone()), "stop_reason": m["message"].get("stop_reason") }),
                ),
                "thinking" if !str_at(b, "thinking").trim().is_empty() => {
                    (kinds::THINKING, json!({ "text": clip(b["thinking"].clone()) }))
                }
                // The question arrives as a `can_use_tool` request with the id
                // that an answer needs.
                "tool_use" if parent.is_none() && str_at(b, "name") == "AskUserQuestion" => continue,
                "tool_use" => (
                    kinds::TOOL_USE,
                    json!({ "id": b.get("id"), "name": b.get("name"), "input": clip(b.get("input").cloned().unwrap_or(Value::Null)) }),
                ),
                _ => continue,
            };
            if let Some(parent) = parent {
                p["parent_tool_use_id"] = parent.clone();
            }
            out.push(Out::Event(kind, p));
        }
    }

    fn result(&mut self, m: &Value, out: &mut Vec<Out>) {
        // A prompt a hook blocked is never replayed, only named here.
        if let Some(uuids) = m.get("user_message_uuids").and_then(Value::as_array) {
            for u in uuids.iter().filter_map(Value::as_str) {
                self.picked_up(u, out);
            }
        }
        let text = m.get("result").and_then(Value::as_str).filter(|t| !t.is_empty());
        let is_error = m.get("is_error").and_then(Value::as_bool).unwrap_or(false);
        let aborted = str_at(m, "terminal_reason").starts_with("aborted") || self.last_turn.aborted;
        let error = (is_error && !aborted).then(|| {
            text.map(str::to_string)
                .or_else(|| m.get("errors").and_then(Value::as_array).and_then(|e| e.first()).and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| str_at(m, "subtype").to_string())
        });
        self.last_turn = TurnSummary {
            last_message: text.filter(|_| !is_error).map(|t| clip_str(t).to_string()),
            is_error: is_error && !aborted,
            aborted,
            error: error.clone(),
        };
        out.push(Out::Event(
            kinds::TURN_END,
            json!({
                "subtype": m.get("subtype"),
                "is_error": is_error && !aborted,
                "error": error,
                "stop_reason": m.get("stop_reason"),
                "terminal_reason": m.get("terminal_reason"),
                "num_turns": m.get("num_turns"),
                "duration_ms": m.get("duration_ms"),
                // Running total of the conversation, not of this turn.
                "total_cost_usd": m.get("total_cost_usd"),
                "usage": usage(&m["usage"]),
            }),
        ));
        self.turn_open = true;
        if !self.has_state {
            self.idle(out);
        }
    }

    fn control_request(&mut self, m: &Value, out: &mut Vec<Out>) {
        let r = &m["request"];
        if str_at(r, "subtype") != "can_use_tool" {
            return;
        }
        let id = str_at(m, "request_id").to_string();
        let input = r.get("input").cloned().unwrap_or(json!({}));
        let suggestions = r.get("permission_suggestions").cloned().unwrap_or(Value::Null);
        let question = str_at(r, "tool_name") == "AskUserQuestion";
        let payload = if question {
            json!({
                "request_id": id,
                "id": r.get("tool_use_id"),
                "name": "AskUserQuestion",
                "questions": input.get("questions"),
            })
        } else {
            let mut p = json!({
                "request_id": id,
                "tool": r.get("tool_name"),
                "input": clip(input.clone()),
                "tool_use_id": r.get("tool_use_id"),
            });
            for key in ["title", "description", "decision_reason", "blocked_path", "agent_id"] {
                if let Some(v) = r.get(key).filter(|v| !v.is_null()) {
                    p[key] = v.clone();
                }
            }
            if suggestions.as_array().is_some_and(|s| !s.is_empty()) {
                p["suggestions"] = suggestions.clone();
            }
            p
        };
        self.turn_open = true;
        self.open.push(id.clone());
        out.push(Out::Event(if question { kinds::USER_QUESTION } else { kinds::PERMISSION_REQUEST }, payload));
        out.push(Out::Request { id, input, suggestions, question });
    }
}

fn str_at<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn stream_event(e: &Value, out: &mut Vec<Out>) {
    match str_at(e, "type") {
        "message_start" => out.push(Out::Delta(Delta::Start)),
        "content_block_start" if str_at(&e["content_block"], "type") == "tool_use" => {
            out.push(Out::Delta(Delta::Tool { name: str_at(&e["content_block"], "name").into() }))
        }
        "content_block_delta" => {
            let d = &e["delta"];
            match str_at(d, "type") {
                "text_delta" => out.push(Out::Delta(Delta::Text { text: str_at(d, "text").into() })),
                "thinking_delta" if !str_at(d, "thinking").is_empty() => {
                    out.push(Out::Delta(Delta::Thinking { text: str_at(d, "thinking").into() }))
                }
                _ => {}
            }
        }
        _ => {}
    }
}

fn usage(u: &Value) -> Value {
    let mut out = Map::new();
    for k in ["input_tokens", "output_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"] {
        if let Some(v) = u.get(k) {
            out.insert(k.into(), v.clone());
        }
    }
    Value::Object(out)
}

fn clip_str(s: &str) -> std::borrow::Cow<'_, str> {
    if s.len() <= MAX_TEXT {
        return s.into();
    }
    let mut end = MAX_TEXT;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n[… {} more bytes not stored by po-k]", &s[..end], s.len() - end).into()
}

/// Cut long strings and drop embedded documents, at any depth. Pictures stay
/// whole, for [`pictures`].
fn clip(v: Value) -> Value {
    match v {
        Value::String(s) if s.len() > MAX_TEXT => Value::String(clip_str(&s).into_owned()),
        Value::Array(a) => Value::Array(a.into_iter().map(clip).collect()),
        Value::Object(o) if picture(&o).is_some() => Value::Object(o),
        Value::Object(o) if matches!(o.get("type").and_then(Value::as_str), Some("image" | "document")) && o.contains_key("source") => omitted(&o),
        Value::Object(o) => Value::Object(o.into_iter().map(|(k, v)| (k, clip(v))).collect()),
        other => other,
    }
}

fn omitted(o: &Map<String, Value>) -> Value {
    json!({ "type": o["type"], "omitted": true, "media_type": o["source"].get("media_type") })
}

/// The base64 of a picture as the API carries it:
/// `{type: image, source: {type: base64, media_type, data}}`.
fn picture(o: &Map<String, Value>) -> Option<&str> {
    let source = o.get("source")?;
    (o.get("type")? == "image" && source.get("type")? == "base64").then(|| source.get("data")?.as_str()).flatten()
}

/// Replace every picture in an event, at any depth. `keep` stores its bytes
/// and says under which id; a picture it keeps becomes
/// `{type: image, media_type, image_id, bytes}`, any other
/// `{type: image, omitted: true, media_type}`.
pub fn pictures(v: Value, keep: &mut dyn FnMut(&[u8]) -> Option<String>) -> Value {
    match v {
        Value::Array(a) => Value::Array(a.into_iter().map(|v| pictures(v, keep)).collect()),
        Value::Object(o) => match picture(&o) {
            Some(data) => {
                let bytes = STANDARD.decode(data).ok().filter(|b| image_type(b).is_some());
                match bytes.and_then(|b| keep(&b).map(|id| (id, b))) {
                    Some((id, b)) => json!({ "type": "image", "media_type": image_type(&b), "image_id": id, "bytes": b.len() }),
                    None => omitted(&o),
                }
            }
            None => Value::Object(o.into_iter().map(|(k, v)| (k, pictures(v, keep))).collect()),
        },
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Replay a recording: prompts register as `sent`, output goes through the
    /// projector. Returns everything it produced.
    fn replay(name: &str) -> Vec<Out> {
        let path = format!("{}/tests/fixtures/stream/{name}.jsonl", env!("CARGO_MANIFEST_DIR"));
        let text = std::fs::read_to_string(&path).unwrap();
        let mut p = Projector::default();
        let mut out = Vec::new();
        for line in text.lines() {
            let rec: Value = serde_json::from_str(line).unwrap();
            let m = &rec["msg"];
            if rec["dir"] == "in" {
                if m["type"] == "user" {
                    p.sent(json!({ "uuid": m["uuid"], "text": m["message"]["content"] }));
                }
                if m["type"] == "control_response" {
                    p.answered(m["response"]["request_id"].as_str().unwrap());
                }
                continue;
            }
            out.extend(p.on_message(m));
        }
        out
    }

    /// Event kinds, `idle` markers included, deltas and control answers left out.
    fn shape(out: &[Out]) -> Vec<&'static str> {
        out.iter()
            .filter_map(|o| match o {
                Out::Event(k, _) => Some(*k),
                Out::Idle(_) => Some("<idle>"),
                _ => None,
            })
            .collect()
    }

    fn payload<'a>(out: &'a [Out], kind: &str, nth: usize) -> &'a Value {
        out.iter()
            .filter_map(|o| match o {
                Out::Event(k, p) if *k == kind => Some(p),
                _ => None,
            })
            .nth(nth)
            .unwrap_or_else(|| panic!("no {kind} #{nth}"))
    }

    #[test]
    fn parallel_tool_calls_are_all_recorded() {
        let out = replay("basic");
        // The second prompt was written before Claude reported idle, so the
        // two turns read as one stretch of work with a single idle.
        assert_eq!(
            shape(&out),
            [
                "cc_init", "user_prompt", "tool_use", "tool_use", "tool_result", "tool_result", "assistant_message", "turn_end",
                "cc_init", "user_prompt", "assistant_message", "turn_end", "<idle>"
            ]
            .into_iter()
            .enumerate()
            .filter(|(i, _)| *i != 8) // the repeated init is not news
            .map(|(_, k)| k)
            .collect::<Vec<_>>()
        );
        assert_eq!(payload(&out, "tool_use", 0)["input"]["command"], "echo one");
        assert_eq!(payload(&out, "tool_use", 1)["input"]["command"], "echo two");
        let Some(Out::Idle(s)) = out.last() else { panic!() };
        assert_eq!(s.last_message.as_deref(), Some("second"));
        assert_eq!(s.stop_payload(), json!({ "last_assistant_message": "second" }));
        assert!(out.iter().any(|o| matches!(o, Out::Delta(Delta::Text { text }) if text == "done")));
    }

    #[test]
    fn cost_is_the_running_total() {
        let out = replay("basic");
        let (a, b) = (payload(&out, "turn_end", 0), payload(&out, "turn_end", 1));
        assert!(b["total_cost_usd"].as_f64().unwrap() > a["total_cost_usd"].as_f64().unwrap());
        assert!(a["usage"]["output_tokens"].as_i64().unwrap() > 0);
    }

    #[test]
    fn a_prompt_sent_mid_turn_lands_where_claude_picked_it_up() {
        let out = replay("queue");
        let s = shape(&out);
        // "Also say bravo" joined the running turn, between tool and answer.
        assert_eq!(s[..6], ["cc_init", "user_prompt", "tool_use", "tool_result", "user_prompt", "assistant_message"]);
        assert_eq!(payload(&out, "user_prompt", 1)["text"], "Also say the word bravo.");
        // "charlie" waited for the rivers turn and then ran without an idle in between.
        assert_eq!(s.iter().filter(|k| **k == "<idle>").count(), 1);
        assert_eq!(s.last(), Some(&"<idle>"));
        assert_eq!(s.iter().filter(|k| **k == "user_prompt").count(), 4);
        assert!(!s.contains(&"turn_start"));
    }

    #[test]
    fn permission_requests_carry_what_an_answer_needs() {
        let out = replay("permission");
        let req = payload(&out, "permission_request", 0);
        assert_eq!(req["tool"], "Write");
        assert_eq!(req["suggestions"][0]["mode"], "acceptEdits");
        let ids: Vec<_> = out.iter().filter_map(|o| if let Out::Request { id, question, .. } = o { Some((id.clone(), *question)) } else { None }).collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0].0, req["request_id"].as_str().unwrap());
        assert!(!ids[0].1);
        assert_eq!(payload(&out, "tool_result", 1)["is_error"], true);
        assert!(shape(&out).contains(&"thinking") || !shape(&out).contains(&"turn_start"));
    }

    #[test]
    fn a_question_is_one_event_with_its_request_id() {
        let out = replay("question");
        let q = payload(&out, "user_question", 0);
        assert_eq!(q["questions"][0]["options"][0]["label"], "Tea");
        assert!(q["request_id"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(!shape(&out).contains(&"tool_use"), "AskUserQuestion must not show up twice");
        assert!(out.iter().any(|o| matches!(o, Out::Request { question: true, .. })));
    }

    #[test]
    fn an_interrupt_is_not_an_error() {
        let out = replay("interrupt");
        assert_eq!(payload(&out, "turn_end", 0)["is_error"], false);
        assert_eq!(payload(&out, "turn_end", 0)["terminal_reason"], "aborted_tools");
        assert!(shape(&out).contains(&"interrupted"));
        let idles: Vec<_> = out.iter().filter_map(|o| if let Out::Idle(s) = o { Some(s) } else { None }).collect();
        assert_eq!(idles.len(), 2);
        assert!(idles[0].aborted && !idles[0].is_error);
        assert!(!idles[1].aborted);
        // `set_model` replays a local command; that is not a prompt.
        assert_eq!(shape(&out).iter().filter(|k| **k == "user_prompt").count(), 2);
        let controls = out.iter().filter(|o| matches!(o, Out::Control { result: Ok(_), .. })).count();
        assert_eq!(controls, 4);
    }

    #[test]
    fn a_finished_background_task_opens_a_turn() {
        let s = shape(&replay("background"));
        let at = s.iter().position(|k| *k == "turn_start").expect("turn_start");
        assert_eq!(s[at - 2..at], ["<idle>", "task_notification"]);
        assert_eq!(s.iter().filter(|k| **k == "<idle>").count(), 2);
    }

    #[test]
    fn only_background_tasks_are_announced() {
        let mut p = Projector::default();
        let mut told = |subtype: &str, mut m: Value| {
            m["type"] = json!("system");
            m["subtype"] = json!(subtype);
            !p.on_message(&m).is_empty()
        };
        for id in ["waited", "moved"] {
            told("task_started", json!({ "task_id": id, "is_backgrounded": false }));
        }
        told("background_tasks_changed", json!({ "tasks": [{ "task_id": "moved" }] }));
        assert!(!told("task_notification", json!({ "task_id": "waited", "status": "completed" })));
        assert!(told("task_notification", json!({ "task_id": "moved", "status": "completed" })));
        assert!(told("task_notification", json!({ "task_id": "other", "status": "completed" })));
    }

    #[test]
    fn a_killed_process_leaves_the_turn_open() {
        let mut p = Projector::default();
        let path = format!("{}/tests/fixtures/stream/resume-1.jsonl", env!("CARGO_MANIFEST_DIR"));
        for line in std::fs::read_to_string(path).unwrap().lines() {
            let rec: Value = serde_json::from_str(line).unwrap();
            if rec["dir"] == "in" {
                p.sent(json!({ "uuid": rec["msg"]["uuid"], "text": "x" }));
            } else {
                p.on_message(&rec["msg"]);
            }
        }
        assert!(p.busy());
        assert!(p.undelivered().is_empty());
    }

    #[test]
    fn without_state_events_a_result_is_the_boundary() {
        let mut p = Projector::default();
        p.sent(json!({ "uuid": "u1", "text": "a" }));
        p.sent(json!({ "uuid": "u2", "text": "b", "source": "autopilot" }));
        let replay = |u: &str| json!({ "type": "user", "isReplay": true, "uuid": u, "message": { "content": "x" } });
        let result = json!({ "type": "result", "subtype": "success", "is_error": false, "result": "ok" });
        assert_eq!(shape(&p.on_message(&replay("u1"))), ["user_prompt"]);
        assert_eq!(shape(&p.on_message(&result)), ["turn_end"], "u2 is still queued");
        let out = p.on_message(&replay("u2"));
        assert_eq!(payload(&out, "user_prompt", 0)["source"], "autopilot");
        assert_eq!(shape(&p.on_message(&result)), ["turn_end", "<idle>"]);
    }

    #[test]
    fn a_blocked_prompt_is_still_accounted_for() {
        let mut p = Projector::default();
        p.sent(json!({ "uuid": "u1", "text": "a" }));
        let out = p.on_message(&json!({ "type": "result", "subtype": "success", "num_turns": 0, "user_message_uuids": ["u1"] }));
        assert_eq!(shape(&out), ["user_prompt", "turn_end", "<idle>"]);
    }

    #[test]
    fn api_failures_surface_as_errors() {
        let mut p = Projector::default();
        p.sent(json!({ "uuid": "u1", "text": "a" }));
        let out = p.on_message(&json!({ "type": "result", "subtype": "success", "is_error": true, "result": "Credit balance is too low", "user_message_uuids": ["u1"] }));
        let Some(Out::Idle(s)) = out.last() else { panic!() };
        assert!(s.is_error);
        assert_eq!(s.error.as_deref(), Some("Credit balance is too low"));
        assert_eq!(s.last_message, None);
    }

    #[test]
    fn cancelled_requests_close_once() {
        let mut p = Projector::default();
        p.on_message(&json!({ "type": "control_request", "request_id": "r", "request": { "subtype": "can_use_tool", "tool_name": "Bash", "input": {} } }));
        let cancel = json!({ "type": "control_cancel_request", "request_id": "r" });
        assert_eq!(shape(&p.on_message(&cancel)), ["permission_decision"]);
        assert!(p.on_message(&cancel).is_empty());
    }

    #[test]
    fn big_output_is_cut_and_documents_are_dropped() {
        let long = "é".repeat(MAX_TEXT);
        let big = "A".repeat(MAX_TEXT * 2);
        let image = json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": big } });
        let v = clip(json!([
            { "type": "text", "text": long },
            image,
            { "type": "document", "source": { "type": "base64", "media_type": "application/pdf", "data": "AAAA" } },
            { "type": "image", "source": { "type": "url", "url": "https://example.com/a.png" } },
        ]));
        assert!(v[0]["text"].as_str().unwrap().len() < MAX_TEXT + 100);
        assert_eq!(v[1], image, "a picture stays whole, however large");
        assert_eq!(v[2], json!({ "type": "document", "omitted": true, "media_type": "application/pdf" }));
        assert_eq!(v[3], json!({ "type": "image", "omitted": true, "media_type": null }));
    }

    #[test]
    fn pictures_become_references() {
        let png = b"\x89PNG\r\n\x1a\nrest";
        let block = |data: &str| json!({ "type": "image", "source": { "type": "base64", "media_type": "image/jpeg", "data": data } });
        let event = json!({ "content": [
            { "type": "text", "text": "a screenshot" },
            block(&STANDARD.encode(png)),
            { "type": "tool_result", "content": [block(&STANDARD.encode(png))] },
            block(&STANDARD.encode("<svg/>")),
            block("%%%"),
        ] });
        let mut kept = Vec::new();
        let v = pictures(event, &mut |b| {
            kept.push(b.to_vec());
            Some("abc".into())
        });
        let c = &v["content"];
        assert_eq!(c[0]["text"], "a screenshot");
        // The bytes decide what it is, not what the block said.
        assert_eq!(c[1], json!({ "type": "image", "media_type": "image/png", "image_id": "abc", "bytes": png.len() }));
        assert_eq!(c[2]["content"][0], c[1], "at any depth");
        assert_eq!(c[3], json!({ "type": "image", "omitted": true, "media_type": "image/jpeg" }));
        assert_eq!(c[4], c[3]);
        assert_eq!(kept, [png.to_vec(), png.to_vec()]);
        // Nowhere to keep them: left out, as before.
        let v = pictures(json!([block(&STANDARD.encode(png))]), &mut |_| None);
        assert_eq!(v[0]["omitted"], true);
    }
}
