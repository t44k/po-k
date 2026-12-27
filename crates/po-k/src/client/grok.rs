//! Grok Build's ACP traffic → po-k events.
//!
//! Grok is driven as `grok agent stdio`: JSON-RPC on stdin and stdout. This
//! module is the projector and the small helpers the session actor uses to
//! speak that protocol. Handshake, prompts and answers live in [`super::session`].

use pok_proto::{kinds, CreateRequest, Delta, McpServer};
use serde_json::{json, Value};
use std::collections::HashMap;

use super::files::Saved;
use super::stream::{Out, TurnSummary};

/// Strings longer than this are cut before an event is stored.
const MAX_TEXT: usize = 256 * 1024;

#[derive(Debug, Default)]
pub struct Projector {
    pub loading: bool,
    turn_open: bool,
    last_turn: TurnSummary,
    assistant: String,
    thought: String,
    message_id: Option<String>,
    tools: HashMap<String, Tool>,
    init: Option<Value>,
    open: Vec<String>,
}

#[derive(Debug, Default)]
struct Tool {
    name: String,
    input: Value,
    started: bool,
}

impl Projector {
    pub fn busy(&self) -> bool {
        self.turn_open
    }

    pub fn begin_turn(&mut self) {
        self.turn_open = true;
        self.assistant.clear();
        self.thought.clear();
        self.message_id = None;
    }

    pub fn on_update(&mut self, update: &Value) -> Vec<Out> {
        if self.loading {
            return Vec::new();
        }
        let mut out = Vec::new();
        match str_at(update, "sessionUpdate") {
            "agent_message_chunk" => self.chunk(update, false, &mut out),
            "agent_thought_chunk" => self.chunk(update, true, &mut out),
            "tool_call" => self.tool_call(update, &mut out),
            "tool_call_update" => self.tool_update(update, &mut out),
            "user_message_chunk" => {}
            _ => {}
        }
        out
    }

    pub fn on_permission(&mut self, id: &str, params: &Value) -> Vec<Out> {
        let mut out = Vec::new();
        self.flush_into(&mut out);
        let tool = &params["toolCall"];
        let name = tool.get("name").or(tool.get("title")).and_then(Value::as_str).unwrap_or("tool");
        let input = tool.get("rawInput").cloned().unwrap_or_else(|| tool.clone());
        let payload = json!({
            "request_id": id,
            "tool": name,
            "input": clip(input),
            "tool_use_id": tool.get("toolCallId"),
            "title": tool.get("title"),
            "options": params.get("options"),
        });
        self.open.push(id.to_string());
        out.push(Out::Event(kinds::PERMISSION_REQUEST, payload.clone()));
        out.push(Out::Request { id: id.to_string(), input: payload, suggestions: params.get("options").cloned().unwrap_or(Value::Null), question: false });
        out
    }

    pub fn answered(&mut self, request_id: &str) {
        self.open.retain(|o| o != request_id);
    }

    pub fn finish_turn(&mut self, result: Result<&Value, &str>) -> Vec<Out> {
        let mut out = Vec::new();
        let last = (!self.assistant.trim().is_empty()).then(|| clip_str(&self.assistant).to_string());
        self.flush_into(&mut out);
        let (stop, error, aborted) = match result {
            Ok(v) => {
                let stop = v.get("stopReason").and_then(Value::as_str).unwrap_or("end_turn");
                (stop.to_string(), None, stop == "cancelled")
            }
            Err(e) => ("error".into(), Some(e.to_string()), false),
        };
        if aborted {
            self.last_turn.aborted = true;
            out.push(Out::Event(kinds::INTERRUPTED, json!({ "text": "cancelled" })));
        }
        self.last_turn = TurnSummary {
            last_message: last.filter(|_| error.is_none() && !aborted),
            is_error: error.is_some(),
            aborted,
            error: error.clone(),
        };
        out.push(Out::Event(
            kinds::TURN_END,
            json!({
                "subtype": if error.is_some() { "error_during_execution" } else { "success" },
                "is_error": error.is_some(),
                "error": error,
                "stop_reason": stop,
                "terminal_reason": if aborted { "aborted_tools" } else { "completed" },
            }),
        ));
        self.turn_open = false;
        self.open.clear();
        out.push(Out::Idle(std::mem::take(&mut self.last_turn)));
        out
    }

    pub fn init_event(&mut self, session_id: &str, spec_model: &str, spec_mode: &str, agent: &Value) -> Option<Out> {
        let init = json!({
            "cc_session_id": session_id,
            "model": spec_model,
            "permission_mode": spec_mode,
            "backend": "grok",
            "grok_version": agent.pointer("/agentInfo/version").or(agent.get("protocolVersion")),
            "tools": agent.pointer("/agentCapabilities").cloned().unwrap_or(json!({})),
        });
        if self.init.as_ref() == Some(&init) {
            return None;
        }
        self.init = Some(init.clone());
        Some(Out::Event(kinds::CC_INIT, init))
    }

    fn chunk(&mut self, update: &Value, thought: bool, out: &mut Vec<Out>) {
        let text = content_text(&update["content"]);
        if text.is_empty() {
            return;
        }
        let id = update.get("messageId").and_then(Value::as_str).map(str::to_string);
        if id.is_some() && id != self.message_id && (!self.assistant.is_empty() || !self.thought.is_empty()) {
            self.flush_into(out);
        }
        if id.is_some() {
            self.message_id = id;
        }
        if thought {
            if self.thought.is_empty() {
                out.push(Out::Delta(Delta::Start));
            }
            self.thought.push_str(&text);
            out.push(Out::Delta(Delta::Thinking { text }));
        } else {
            if self.assistant.is_empty() {
                out.push(Out::Delta(Delta::Start));
            }
            self.assistant.push_str(&text);
            out.push(Out::Delta(Delta::Text { text }));
        }
    }

    fn tool_call(&mut self, update: &Value, out: &mut Vec<Out>) {
        self.flush_into(out);
        let id = str_at(update, "toolCallId").to_string();
        let name = update.get("name").or(update.get("title")).and_then(Value::as_str).unwrap_or("tool").to_string();
        let input = update.get("rawInput").cloned().unwrap_or(json!({}));
        out.push(Out::Delta(Delta::Tool { name: name.clone() }));
        out.push(Out::Event(kinds::TOOL_USE, json!({ "id": id, "name": name, "input": clip(input.clone()) })));
        self.tools.insert(id, Tool { name, input, started: true });
        if matches!(str_at(update, "status"), "completed" | "failed") {
            self.tool_update(update, out);
        }
    }

    fn tool_update(&mut self, update: &Value, out: &mut Vec<Out>) {
        let id = str_at(update, "toolCallId").to_string();
        {
            let tool = self.tools.entry(id.clone()).or_default();
            if let Some(name) = update.get("name").and_then(Value::as_str) {
                tool.name = name.into();
            }
            if let Some(input) = update.get("rawInput") {
                tool.input = input.clone();
            }
        }
        let started = self.tools.get(&id).is_some_and(|t| t.started);
        if !started {
            self.flush_into(out);
            let (name, input) = self.tools.get(&id).map(|t| (t.name.clone(), t.input.clone())).unwrap_or_default();
            out.push(Out::Event(kinds::TOOL_USE, json!({ "id": id, "name": name, "input": clip(input) })));
            if let Some(tool) = self.tools.get_mut(&id) {
                tool.started = true;
            }
        }
        let status = str_at(update, "status");
        if matches!(status, "completed" | "failed") {
            let content = update.get("rawOutput").cloned().or_else(|| update.get("content").cloned()).unwrap_or(Value::Null);
            out.push(Out::Event(
                kinds::TOOL_RESULT,
                json!({ "tool_use_id": id, "content": clip(content), "is_error": status == "failed" }),
            ));
            self.tools.remove(&id);
        }
    }

    fn flush_into(&mut self, out: &mut Vec<Out>) {
        if !self.thought.trim().is_empty() {
            out.push(Out::Event(kinds::THINKING, json!({ "text": clip_str(&self.thought) })));
        }
        if !self.assistant.trim().is_empty() {
            out.push(Out::Event(kinds::ASSISTANT_MESSAGE, json!({ "text": clip_str(&self.assistant) })));
        }
        self.thought.clear();
        self.assistant.clear();
        self.message_id = None;
    }
}

/// JSON-RPC request.
pub fn request(id: u64, method: &str, params: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
}

/// JSON-RPC notification.
pub fn notify(method: &str, params: Value) -> Value {
    json!({ "jsonrpc": "2.0", "method": method, "params": params })
}

/// JSON-RPC success.
pub fn result(id: &Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

/// JSON-RPC error.
pub fn error(id: &Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

pub fn initialize_params() -> Value {
    json!({
        "protocolVersion": 1,
        "clientCapabilities": {
            "fs": { "readTextFile": false, "writeTextFile": false },
            "terminal": false,
        },
        "clientInfo": { "name": "po-k", "version": env!("CARGO_PKG_VERSION") },
    })
}

pub fn auth_method(init: &Value) -> Option<String> {
    let methods: Vec<&str> = init
        .get("authMethods")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|m| m.get("id").and_then(Value::as_str))
        .collect();
    if methods.is_empty() {
        return None;
    }
    let key = std::env::var("XAI_API_KEY").is_ok_and(|v| !v.is_empty());
    if key {
        if let Some(id) = methods.iter().copied().find(|m| *m == "xai.api_key") {
            return Some(id.into());
        }
    }
    methods.iter().copied().find(|m| *m == "cached_token").or(methods.first().copied()).map(str::to_string)
}

pub fn session_params(req: &CreateRequest, session_id: Option<&str>) -> Value {
    let mut p = json!({
        "cwd": req.cwd,
        "mcpServers": req.mcp_servers.iter().map(|(n, s)| mcp_server(n, s)).collect::<Vec<_>>(),
    });
    if let Some(id) = session_id {
        p["sessionId"] = json!(id);
    }
    let extra: Vec<&String> = req.add_dirs.iter().filter(|d| **d != req.cwd).collect();
    if !extra.is_empty() {
        p["additionalDirectories"] = json!(extra);
    }
    if let Some(text) = req.system_prompt.as_deref().filter(|s| !s.trim().is_empty()) {
        p["systemPrompt"] = json!({ "mode": "append", "content": [{ "type": "text", "text": text }] });
    }
    p
}

pub fn prompt_blocks(text: &str, files: &[Saved]) -> Value {
    let mut blocks = Vec::new();
    for f in files {
        if let Some((media, data)) = f.image_for_grok() {
            blocks.push(json!({ "type": "image", "mimeType": media, "data": data }));
        }
    }
    let words = [text, &if files.is_empty() { String::new() } else { super::files::list(files) }]
        .into_iter()
        .filter(|t| !t.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    if !words.is_empty() {
        blocks.push(json!({ "type": "text", "text": words }));
    }
    json!(blocks)
}

pub fn permission_result(params: &Value, allow: bool, remember: bool) -> Value {
    let options = params.get("options").and_then(Value::as_array).cloned().unwrap_or_default();
    let want: &[&str] = match (allow, remember) {
        (true, true) => &["allow_always", "allow_once"],
        (true, false) => &["allow_once", "allow_always"],
        (false, true) => &["reject_always", "reject_once"],
        (false, false) => &["reject_once", "reject_always"],
    };
    let option = want.iter().find_map(|kind| options.iter().find(|o| o.get("kind").and_then(Value::as_str) == Some(*kind)));
    match option.and_then(|o| o.get("optionId").cloned()) {
        Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
        None if allow => json!({ "outcome": { "outcome": "selected", "optionId": options.first().and_then(|o| o.get("optionId")).cloned().unwrap_or(json!("allow")) } }),
        None => json!({ "outcome": { "outcome": "cancelled" } }),
    }
}

pub fn rpc_id(m: &Value) -> Option<String> {
    match m.get("id") {
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    }
}

pub fn rpc_error(m: &Value) -> Option<String> {
    m.get("error").map(|e| e.get("message").and_then(Value::as_str).unwrap_or("request failed").to_string())
}

fn mcp_server(name: &str, s: &McpServer) -> Value {
    if let Some(url) = &s.url {
        let headers: Vec<Value> = s.headers.iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
        json!({ "type": s.kind, "name": name, "url": url, "headers": headers })
    } else {
        let env: Vec<Value> = s.env.iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
        json!({ "name": name, "command": s.command, "args": s.args, "env": env })
    }
}

fn content_text(content: &Value) -> String {
    if let Some(t) = content.get("text").and_then(Value::as_str) {
        return t.to_string();
    }
    if let Some(t) = content.as_str() {
        return t.to_string();
    }
    String::new()
}

fn str_at<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}

fn clip(v: Value) -> Value {
    match v {
        Value::String(s) => Value::String(clip_str(&s).to_string()),
        other => other,
    }
}

fn clip_str(s: &str) -> &str {
    match s.char_indices().nth(MAX_TEXT) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}

/// Models listed on initialize, if Grok put them there.
pub fn models_from_init(init: &Value) -> Vec<pok_proto::ModelInfo> {
    let list = init
        .pointer("/_meta/models")
        .or_else(|| init.get("models"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    list.into_iter()
        .filter_map(|m| {
            let value = m.get("id").or(m.get("value")).or(m.get("modelId")).and_then(Value::as_str)?.to_string();
            Some(pok_proto::ModelInfo {
                name: m.get("name").or(m.get("displayName")).and_then(Value::as_str).unwrap_or(&value).to_string(),
                description: m.get("description").and_then(Value::as_str).unwrap_or("").to_string(),
                efforts: m
                    .get("efforts")
                    .or(m.get("supportedEffortLevels"))
                    .and_then(Value::as_array)
                    .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
                    .unwrap_or_else(|| pok_proto::GROK_EFFORTS.iter().map(|s| (*s).to_string()).collect()),
                value,
            })
        })
        .collect()
}

pub fn version_from_init(init: &Value) -> Option<String> {
    init.pointer("/agentInfo/version").and_then(Value::as_str).map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streams_text_and_tools_into_po_k_events() {
        let mut p = Projector::default();
        p.begin_turn();
        let mut kinds: Vec<&str> = Vec::new();
        for u in [
            json!({ "sessionUpdate": "agent_thought_chunk", "content": { "type": "text", "text": "hmm" } }),
            json!({ "sessionUpdate": "agent_message_chunk", "messageId": "m1", "content": { "type": "text", "text": "Hi" } }),
            json!({ "sessionUpdate": "tool_call", "toolCallId": "c1", "title": "Read", "name": "read_file", "status": "in_progress", "rawInput": { "path": "a.rs" } }),
            json!({ "sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed", "rawOutput": { "ok": true } }),
            json!({ "sessionUpdate": "agent_message_chunk", "messageId": "m2", "content": { "type": "text", "text": "done" } }),
        ] {
            for o in p.on_update(&u) {
                if let Out::Event(k, _) = o {
                    kinds.push(k);
                }
            }
        }
        for o in p.finish_turn(Ok(&json!({ "stopReason": "end_turn" }))) {
            match o {
                Out::Event(k, _) => kinds.push(k),
                Out::Idle(t) => assert_eq!(t.last_message.as_deref(), Some("done")),
                _ => {}
            }
        }
        assert_eq!(kinds, [kinds::THINKING, kinds::ASSISTANT_MESSAGE, kinds::TOOL_USE, kinds::TOOL_RESULT, kinds::ASSISTANT_MESSAGE, kinds::TURN_END]);
        assert!(!p.busy());
    }

    #[test]
    fn permission_picks_allow_once() {
        let params = json!({ "options": [
            { "optionId": "yes", "kind": "allow_once" },
            { "optionId": "always", "kind": "allow_always" },
            { "optionId": "no", "kind": "reject_once" },
        ]});
        assert_eq!(permission_result(&params, true, false)["outcome"]["optionId"], "yes");
        assert_eq!(permission_result(&params, true, true)["outcome"]["optionId"], "always");
        assert_eq!(permission_result(&params, false, false)["outcome"]["optionId"], "no");
    }
}
