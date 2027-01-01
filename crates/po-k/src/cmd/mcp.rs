//! `po-k mcp` — the MCP server an agent (Hermes) runs over stdio.
//!
//! It talks to `po-k serve` (`POK_URL`, default `http://127.0.0.1:13658`),
//! which knows every box and runs the watchers. Every session tool takes the
//! `host` the session runs on.

use anyhow::{Context, Result};
use clap::Args as ClapArgs;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;

use pok_proto::CreateRequest;

use crate::mcp_stdio::{self, text_result, McpTools, ToolError};

#[derive(Debug, ClapArgs)]
pub struct Args {
    /// Base URL of `po-k serve`.
    #[arg(long, env = "POK_URL", default_value = "http://127.0.0.1:13658")]
    pub url: String,
    /// Bearer token file (the fleet key).
    #[arg(long, env = "POK_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,
    /// Bearer token value (overrides the file).
    #[arg(long, env = "POK_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    /// Default webhook URL for `wake`/`watch` when the call has none.
    #[arg(long, env = "POK_WEBHOOK_URL")]
    pub webhook_url: Option<String>,
    /// Env var name (of the `po-k serve` process) holding the webhook secret.
    #[arg(long, env = "POK_WEBHOOK_SECRET_ENV", default_value = "POK_WEBHOOK_SECRET")]
    pub webhook_secret_env: String,
    /// File (readable by `po-k serve`) holding the webhook secret; takes
    /// precedence over the env var name.
    #[arg(long, env = "POK_WEBHOOK_SECRET_FILE")]
    pub webhook_secret_file: Option<PathBuf>,
    /// Default `meta` JSON object attached to connects/watches.
    #[arg(long, env = "POK_META")]
    pub meta: Option<String>,
}

/// The tools of `po-k mcp`. A program that serves MCP itself (over HTTP, or
/// beside tools of its own) builds them with [`AgentTools::new`] and asks
/// [`AgentTools::tool_list`] and [`AgentTools::call_tool`].
pub struct AgentTools {
    http: reqwest::Client,
    base: String,
    token: String,
    default_webhook: Option<Value>,
    default_meta: Value,
}

/// What [`AgentTools`] calls, and with what.
#[derive(Debug, Clone, Default)]
pub struct AgentOptions {
    /// Base URL of the server's API: `http://127.0.0.1:13658`, or the prefix
    /// an embedding program mounts it under (`https://me.example/pok`).
    pub base: String,
    /// The bearer token every call carries.
    pub token: String,
    /// The webhook (`{url, secret_env | secret_file}`) of `create` with
    /// `wake`, `watch` and `connect` when a call names none.
    pub default_webhook: Option<Value>,
    /// The routing meta of those calls when a call has none (`Value::Null`:
    /// none).
    pub default_meta: Value,
}

impl AgentTools {
    pub fn new(http: reqwest::Client, options: AgentOptions) -> Self {
        Self {
            http,
            base: options.base.trim_end_matches('/').to_string(),
            token: options.token,
            default_webhook: options.default_webhook,
            default_meta: options.default_meta,
        }
    }

    /// The MCP tool descriptors (`{name, description, inputSchema}`), as
    /// `tools/list` answers them.
    pub fn tool_list(&self) -> Vec<Value> {
        McpTools::tools(self)
    }

    /// One `tools/call`: the result object (`content`, `isError`,
    /// `structuredContent`). A failed HTTP call is a result with `isError`;
    /// `Err` is an unknown tool or arguments the call cannot use.
    pub async fn call_tool(&self, name: &str, args: Value) -> Result<Value, ToolError> {
        McpTools::call(self, name, args).await
    }
}

fn s(v: &Value, key: &str) -> Result<String, ToolError> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| ToolError::InvalidParams(format!("missing required parameter `{key}`")))
}

fn opt_s(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(Value::as_str).map(str::to_string)
}

fn host_prop() -> Value {
    json!({ "type": "string", "description": "Name of a box (see `hosts`)." })
}

fn sid_prop() -> Value {
    json!({ "type": "string", "description": "Session id (from `create` or `sessions`)." })
}

fn webhook_prop() -> Value {
    json!({ "type": "object", "description": "Override webhook: {url, secret_env | secret_file}. Defaults to POK_WEBHOOK_URL + POK_WEBHOOK_SECRET_ENV.",
        "properties": { "url": { "type": "string" }, "secret_env": { "type": "string" }, "secret_file": { "type": "string" } }, "required": ["url"] })
}

fn meta_prop() -> Value {
    json!({ "type": "object", "description": "Routing metadata for wake-ups: {\"platform\": \"zulip\", \"chat_id\": \"stream:<stream>\", \"thread_id\": \"<topic>\"} — take stream and topic from your Current Session Context (**Source:** line). Required for a watch unless the host was connected with it (explicit keys overlay the host's); {\"unrouted\": true} deliberately sends wake-ups to the home channel." })
}

fn obj(props: Value, required: &[&str]) -> Value {
    json!({ "type": "object", "properties": props, "required": required, "additionalProperties": false })
}

fn tool(name: &str, description: &str, schema: Value) -> Value {
    json!({ "name": name, "description": description, "inputSchema": schema })
}

impl AgentTools {
    /// One HTTP call to `po-k serve`. Every failure becomes a tool
    /// result with `isError: true` and a message that says what to do, so the
    /// model always sees why a call failed.
    async fn http(&self, method: reqwest::Method, path: &str, body: Option<Value>, timeout: Duration) -> Result<Value, ToolError> {
        let url = format!("{}{}", self.base, path);
        let mut req = crate::version::tag(self.http.request(method.clone(), &url)).bearer_auth(&self.token).timeout(timeout);
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = match req.send().await {
            Ok(r) => r,
            Err(e) => return Ok(text_result(transport_error_message(&e, &self.base, method.as_str(), path, timeout), true, None)),
        };
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap_or_default();
        let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
        if (200..300).contains(&status) {
            let pretty = serde_json::to_string_pretty(&parsed).unwrap_or_default();
            Ok(text_result(pretty, false, Some(parsed)))
        } else {
            Ok(text_result(http_error_message(status, method.as_str(), path, &parsed), true, Some(parsed)))
        }
    }

    fn get(&self, path: &str, timeout: u64) -> impl std::future::Future<Output = Result<Value, ToolError>> + '_ {
        let p = path.to_string();
        async move { self.http(reqwest::Method::GET, &p, None, Duration::from_secs(timeout)).await }
    }

    fn post(&self, path: &str, body: Value, timeout: u64) -> impl std::future::Future<Output = Result<Value, ToolError>> + '_ {
        let p = path.to_string();
        async move { self.http(reqwest::Method::POST, &p, Some(body), Duration::from_secs(timeout)).await }
    }

    fn delete(&self, path: &str) -> impl std::future::Future<Output = Result<Value, ToolError>> + '_ {
        let p = path.to_string();
        async move { self.http(reqwest::Method::DELETE, &p, None, Duration::from_secs(30)).await }
    }

    fn webhook_for(&self, args: &Value) -> Option<Value> {
        args.get("webhook").filter(|w| w.is_object()).cloned().or_else(|| self.default_webhook.clone())
    }

    fn meta_for(&self, args: &Value) -> Value {
        args.get("meta").filter(|m| m.is_object()).cloned().unwrap_or_else(|| self.default_meta.clone())
    }

    fn create_schema(&self) -> Value {
        let mut schema = serde_json::to_value(schemars::schema_for!(CreateRequest)).unwrap_or_default();
        if let Some(props) = schema.get_mut("properties").and_then(Value::as_object_mut) {
            props.insert("host".into(), host_prop());
            props.insert("files".into(), files_prop());
            props.insert("wake".into(), json!({ "type": "boolean", "description": "Start a watch so a webhook wakes you when the turn finishes / needs input / ends (default true when a webhook is configured). Each wake-up carries a notification_id you must `ack` after acting on it, or it is re-sent. false when your client follows the session over the job socket (`GET /agent`)." }));
            props.insert("webhook".into(), webhook_prop());
            props.insert("meta".into(), meta_prop());
            props.insert("ack_timeout_secs".into(), json!({ "type": "integer", "description": "Re-send an unacknowledged wake-up after this many seconds (default 900, 30..86400)." }));
        }
        if let Some(req) = schema.get_mut("required").and_then(Value::as_array_mut) {
            req.insert(0, json!("host"));
        }
        schema.as_object_mut().map(|o| o.remove("$schema"));
        schema
    }
}

/// The base64 of a file given as `content_base64` or as `file_path`.
fn file_content(v: &Value) -> Result<String, ToolError> {
    use base64::Engine;
    match (opt_s(v, "content_base64"), opt_s(v, "file_path")) {
        (Some(c), _) => Ok(c),
        (None, Some(p)) => {
            let bytes = std::fs::read(&p).map_err(|e| ToolError::InvalidParams(format!("reading {p}: {e}")))?;
            Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        (None, None) => Err(ToolError::InvalidParams("pass content_base64 or file_path".into())),
    }
}

/// `files` of a prompt, as the server wants them.
fn files(args: &Value) -> Result<Option<Value>, ToolError> {
    let Some(list) = args.get("files").filter(|f| !f.is_null()) else { return Ok(None) };
    let list = list.as_array().ok_or_else(|| ToolError::InvalidParams("files must be an array".into()))?;
    let one = |f: &Value| {
        let name = opt_s(f, "filename").or_else(|| Some(opt_s(f, "file_path")?.rsplit('/').next()?.to_string()));
        let name = name.ok_or_else(|| ToolError::InvalidParams("a file needs a filename".into()))?;
        Ok(json!({ "filename": name, "content_base64": file_content(f)? }))
    };
    Ok(Some(list.iter().map(one).collect::<Result<_, ToolError>>()?))
}

fn files_prop() -> Value {
    json!({ "type": "array", "description": "Files that go with the prompt (20 MB together): saved on the box, and images are shown to Claude directly.", "items": { "type": "object", "properties": {
        "file_path": { "type": "string", "description": "read on this machine" },
        "content_base64": { "type": "string", "description": "instead of file_path" },
        "filename": { "type": "string", "description": "default: the name in file_path" },
    } } })
}

const WAIT_TOOL_TIMEOUT: u64 = 660;
const WAIT_DEFAULT_SECS: u64 = 120;

/// Human-readable reason for a request that never got an HTTP answer.
fn transport_error_message(e: &reqwest::Error, base: &str, method: &str, path: &str, timeout: Duration) -> String {
    if e.is_timeout() {
        format!(
            "{method} {path} timed out after {}s waiting for the po-k server at {base}. The server may be blocked or overloaded; retry, or use `status` instead of a long `wait`.",
            timeout.as_secs()
        )
    } else if e.is_connect() {
        format!("cannot connect to the po-k server at {base} ({e}). Is `po-k serve` running there? Check POK_URL.")
    } else {
        format!("request {method} {path} to the po-k server at {base} failed: {e}")
    }
}

/// Human-readable reason for a non-2xx answer, leading with the server's own
/// `error` text when it has one.
fn http_error_message(status: u16, method: &str, path: &str, body: &Value) -> String {
    let detail = body.get("error").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| {
        body.get("raw")
            .and_then(Value::as_str)
            .map(|r| r.chars().take(300).collect())
            .unwrap_or_else(|| serde_json::to_string(body).unwrap_or_default())
    });
    let hint = match status {
        401 => " — the bearer token differs from the server's auth.token (check POK_TOKEN_FILE)",
        404 if detail.contains("Known hosts") => "",
        404 => " — check the session_id (use `sessions`) and the host",
        409 if detail.contains("version mismatch") => " — the two po-k builds differ; deploy the same build everywhere",
        409 => "",
        410 => " — start a new one with `create`",
        502 => " — the po-k client on that box is not connected to the server; its sessions can be resumed once it is back",
        _ => "",
    };
    let mut extra = Vec::new();
    for key in ["session_id", "watch_id", "host", "server_version", "client_version"] {
        if let Some(v) = body.get(key).filter(|v| !v.is_null()) {
            extra.push(format!("{key}={}", v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string())));
        }
    }
    let extra = if extra.is_empty() { String::new() } else { format!(" ({})", extra.join(", ")) };
    format!("{method} {path} failed with HTTP {status}: {detail}{hint}{extra}")
}

impl McpTools for AgentTools {
    fn server_name(&self) -> &str {
        "pok"
    }

    fn tools(&self) -> Vec<Value> {
        vec![
            tool("docs", "Read po-k's API description (routes, the create-session JSON Schema, defaults, cursor rules, webhook contract). Call once before your first `create`.", obj(json!({ "format": { "type": "string", "enum": ["json", "markdown"], "description": "default json" } }), &[])),
            tool("connect", "Check that a box is there and set the default webhook and routing meta for every watch on it. Boxes connect to the server by themselves (`po-k` running on them); see `hosts` for their names. Pass the routing meta of the conversation that owns the box.", obj(json!({ "host": host_prop(), "webhook": webhook_prop(), "meta": meta_prop() }), &["host"])),
            tool("hosts", "List every box: connected or not, last contact, Claude Code version, login, models, profiles, active watches.", obj(json!({}), &[])),
            tool("host", "One box with its live sessions.", obj(json!({ "host": host_prop() }), &["host"])),
            tool("disconnect", "Stop a box's watches and forget its defaults. An offline box is forgotten entirely.", obj(json!({ "host": host_prop() }), &["host"])),
            tool("create", "Start a Claude Code session on a box: directory, model, plugins, extra MCP servers, agent, system prompt. `profile` applies a named preset (see `profiles`; `research` = fable at max effort + research method + autopilot). `autopilot` makes po-k send the next round after every turn until the done marker / round / time budget — you are woken once, at the end. Returns the session (and a watch when `wake`). One live session per name; 409 tells you the existing session_id. A client that follows its sessions over the job socket (`GET /agent`) passes `wake: false`.", self.create_schema()),
            tool("profiles", "List a box's session profiles: named create presets. Built-in `research` runs fable at max effort with the one-variable-at-a-time research method and autopilot (24 rounds / 8 h); pass it as `profile` to `create` together with a task text via `prompt`. Explicit create fields override the preset.", obj(json!({ "host": host_prop() }), &["host"])),
            tool("sessions", "List live sessions, of one box or of all.", obj(json!({ "host": host_prop() }), &[])),
            tool("prompt", "Send a prompt to a session (a stopped one resumes). While a user_question is open, the text answers it. Returns `cursor`: the boundary cursor to pass to `wait`.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "text": { "type": "string" }, "files": files_prop() }), &["host", "session_id", "text"])),
            tool("status", "Derived status (working | awaiting_input | idle | ended) plus cursor and boundary_cursor.", obj(json!({ "host": host_prop(), "session_id": sid_prop() }), &["host", "session_id"])),
            tool("wait", "Block until the session reaches a turn boundary newer than `since` (default: its current boundary). Returns status; `timed_out: true` means call again. For short tasks only: a wake-up (`wake` on create / `watch`) is durable — if a wait is interrupted the completion is still delivered as a webhook and listed by `notifications`.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "since": { "type": "integer", "description": "boundary cursor from `prompt`/`status`/a webhook; default: current boundary" }, "timeout": { "type": "integer", "description": "seconds, max 600 (default 120)" } }), &["host", "session_id"])),
            tool("events", "Read session events. Default: the latest 10 (offset=-1). Use `transcript_only` for just prompts/replies/tool calls. Keep `size` small — a full transcript can be huge.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "offset": { "type": "integer", "description": "-1 = tail (default); or a cursor to page forward from" }, "size": { "type": "integer", "description": "default 10, max 1000" }, "wait": { "type": "integer", "description": "long-poll seconds when empty (default 2)" }, "follow": { "type": "boolean", "description": "with offset=-1: wait for NEW events only" }, "transcript_only": { "type": "boolean" } }), &["host", "session_id"])),
            tool("interrupt", "Interrupt the current turn. Ends an autopilot run.", obj(json!({ "host": host_prop(), "session_id": sid_prop() }), &["host", "session_id"])),
            tool("clear", "Start over with an empty context. The session_id stays.", obj(json!({ "host": host_prop(), "session_id": sid_prop() }), &["host", "session_id"])),
            tool("upload", "Drop a file into the session's <cwd>/.po-k-inbox/. Pass content_base64, or file_path (read on this machine).", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "filename": { "type": "string" }, "content_base64": { "type": "string" }, "file_path": { "type": "string" } }), &["host", "session_id", "filename"])),
            tool("task_output", "Look into a background task of a session: what a command has printed so far, or the steps of an agent. The session's `tasks` (see `host` and `sessions`) list them. Pass `to` of the answer as the next `from` to go on.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "task_id": { "type": "string" }, "from": { "type": "integer" } }), &["host", "session_id", "task_id"])),
            tool("cost", "Token and cost totals.", obj(json!({ "host": host_prop(), "session_id": sid_prop() }), &["host", "session_id"])),
            tool("capabilities", "What Claude Code loaded in the session: tools, MCP servers, plugins, agents, skills, settings.", obj(json!({ "host": host_prop(), "session_id": sid_prop() }), &["host", "session_id"])),
            tool("permission", "Allow or deny a permission_request (deciding_event.kind == permission_request, from status or a needs_input wake-up). `remember` also applies the request's `suggestions`, so the same thing is not asked again.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "request_id": { "type": "string" }, "behavior": { "type": "string", "enum": ["allow", "deny"] }, "message": { "type": "string", "description": "why, shown to Claude when denying" }, "remember": { "type": "boolean" } }), &["host", "session_id", "request_id", "behavior"])),
            tool("answer", "Answer a user_question (deciding_event.kind == user_question; the questions and their options are in its payload).", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "request_id": { "type": "string" }, "answers": { "type": "object", "description": "{\"<question text>\": \"<option label or free text>\"}; an array of labels for a multi-select question" } }), &["host", "session_id", "request_id", "answers"])),
            tool("set_model", "Switch the session's model from the next turn on.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "model": { "type": "string" } }), &["host", "session_id", "model"])),
            tool("set_permission_mode", "Switch the session's permission mode.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "mode": { "type": "string", "enum": pok_proto::PERMISSION_MODES } }), &["host", "session_id", "mode"])),
            tool("delete", "Stop Claude and end the session for good. Its transcript stays readable.", obj(json!({ "host": host_prop(), "session_id": sid_prop() }), &["host", "session_id"])),
            tool("watch", "Watch an existing session: a webhook wakes you on finished / needs_input / ended / connection_lost. Needs routing meta (or a host connected with it). Not for a client with a job socket (`GET /agent`): it passes `wake: false` on create and follows the session there.", obj(json!({ "host": host_prop(), "session_id": sid_prop(), "webhook": webhook_prop(), "meta": meta_prop(), "ack_timeout_secs": { "type": "integer", "description": "Re-send an unacknowledged wake-up after this many seconds (default 900, 30..86400)." } }), &["host", "session_id"])),
            tool("unwatch", "Stop a watch and cancel its outstanding notifications.", obj(json!({ "watch_id": { "type": "string" } }), &["watch_id"])),
            tool("watches", "List watches (optionally by host / state).", obj(json!({ "host": { "type": "string" }, "state": { "type": "string", "enum": ["active", "done", "failed", "stopped"] } }), &[])),
            tool("ack", "Acknowledge a wake-up notification: you handled it (report posted / follow-up sent / prompt answered), so it must not be re-sent. Call AFTER acting, never before. Idempotent.", obj(json!({ "notification_id": { "type": "string", "description": "`notification_id` from the webhook body" } }), &["notification_id"])),
            tool("notifications", "The notification log: what wake-ups exist and whether they were delivered / acknowledged. `unacked` (default) = still owed an ack — after an interrupted wait, or on a replay (`first_delivered_at` set in the webhook body), check here first.", obj(json!({ "state": { "type": "string", "enum": ["unacked", "pending", "delivered", "acked", "failed", "cancelled", "all"], "description": "default unacked" }, "host": { "type": "string" }, "session_id": { "type": "string" }, "notification_id": { "type": "string", "description": "fetch just this one" }, "limit": { "type": "integer", "description": "default 50" } }), &[])),
        ]
    }

    async fn call(&self, name: &str, args: Value) -> Result<Value, ToolError> {
        let sp = |host: &str, sid: &str, tail: &str| format!("/hosts/{host}/sessions/{sid}{tail}");
        match name {
            "docs" => {
                if opt_s(&args, "format").as_deref() == Some("markdown") {
                    self.get("/help", 30).await
                } else {
                    self.get("/docs", 30).await
                }
            }
            "connect" => {
                let mut body = json!({ "host": s(&args, "host")? });
                if let Some(w) = self.webhook_for(&args) {
                    body["webhook"] = w;
                }
                let meta = self.meta_for(&args);
                if !meta.is_null() {
                    body["meta"] = meta;
                }
                self.post("/hosts", body, 30).await
            }
            "hosts" => self.get("/hosts", 30).await,
            "host" => self.get(&format!("/hosts/{}", s(&args, "host")?), 30).await,
            "disconnect" => self.delete(&format!("/hosts/{}", s(&args, "host")?)).await,
            "create" => {
                let host = s(&args, "host")?;
                let mut body = args.clone();
                let obj = body.as_object_mut().ok_or_else(|| ToolError::InvalidParams("arguments must be an object".into()))?;
                obj.remove("host");
                let wake = match obj.remove("wake") {
                    Some(Value::Bool(b)) => b,
                    Some(_) => return Err(ToolError::InvalidParams("wake must be a boolean".into())),
                    None => self.default_webhook.is_some() || args.get("webhook").is_some(),
                };
                if let Some(f) = files(&args)? {
                    obj.insert("files".into(), f);
                }
                obj.remove("webhook");
                obj.remove("meta");
                let ack_timeout = obj.remove("ack_timeout_secs");
                if wake {
                    let Some(w) = self.webhook_for(&args) else {
                        return Ok(text_result("wake requested but no webhook is configured: pass `webhook` or set POK_WEBHOOK_URL for `po-k mcp`. Pass wake=false to create without a watch.", true, None));
                    };
                    obj.insert("wake".into(), json!(true));
                    obj.insert("webhook".into(), w);
                    let meta = self.meta_for(&args);
                    if !meta.is_null() {
                        obj.insert("meta".into(), meta);
                    }
                    if let Some(t) = ack_timeout.filter(|t| !t.is_null()) {
                        obj.insert("ack_timeout_secs".into(), t);
                    }
                }
                self.post(&format!("/hosts/{host}/sessions"), body, 200).await
            }
            "sessions" => match opt_s(&args, "host") {
                Some(h) => self.get(&format!("/hosts/{h}/sessions"), 30).await,
                None => self.get("/sessions", 30).await,
            },
            "profiles" => self.get(&format!("/hosts/{}/profiles", s(&args, "host")?), 30).await,
            "prompt" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                let mut body = json!({ "text": s(&args, "text")? });
                if let Some(f) = files(&args)? {
                    body["files"] = f;
                }
                self.post(&sp(&h, &sid, "/messages"), body, 200).await
            }
            "status" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                self.get(&sp(&h, &sid, "/status"), 30).await
            }
            "wait" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                let timeout = args.get("timeout").and_then(Value::as_u64).unwrap_or(WAIT_DEFAULT_SECS).min(600);
                let since = match args.get("since").and_then(Value::as_i64) {
                    Some(v) => v,
                    None => {
                        // Resolve the current boundary so a stale stop cannot satisfy the wait.
                        let st = self.get(&sp(&h, &sid, "/status"), 30).await?;
                        if st.get("isError") == Some(&json!(true)) {
                            return Ok(st);
                        }
                        st.get("structuredContent").and_then(|v| v.get("boundary_cursor")).and_then(Value::as_i64).unwrap_or(0)
                    }
                };
                let mut out = self.get(&sp(&h, &sid, &format!("/wait?since={since}&timeout={timeout}")), WAIT_TOOL_TIMEOUT).await?;
                if let Some(sc) = out.get_mut("structuredContent") {
                    sc["since_used"] = json!(since);
                }
                Ok(out)
            }
            "events" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                let offset = args.get("offset").and_then(Value::as_i64).unwrap_or(-1);
                let size = args.get("size").and_then(Value::as_i64).unwrap_or(10);
                let wait = args.get("wait").and_then(Value::as_u64).unwrap_or(2);
                let follow = args.get("follow").and_then(Value::as_bool).unwrap_or(false);
                let path = if args.get("transcript_only").and_then(Value::as_bool).unwrap_or(false) { "/messages" } else { "/events" };
                let q = format!("{path}?offset={offset}&size={size}&wait={wait}&follow={}", if follow { 1 } else { 0 });
                self.get(&sp(&h, &sid, &q), wait + 30).await
            }
            "task_output" => {
                let (h, sid, id) = (s(&args, "host")?, s(&args, "session_id")?, s(&args, "task_id")?);
                let from = args.get("from").and_then(Value::as_u64).map(|f| format!("?from={f}")).unwrap_or_default();
                self.get(&sp(&h, &sid, &format!("/tasks/{id}{from}")), 40).await
            }
            "cost" | "capabilities" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                self.get(&sp(&h, &sid, &format!("/{name}")), 30).await
            }
            "interrupt" | "clear" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                self.post(&sp(&h, &sid, &format!("/{name}")), json!({}), 130).await
            }
            "ack" => {
                let id = s(&args, "notification_id")?;
                self.post(&format!("/notifications/{id}/ack"), json!({}), 30).await
            }
            "notifications" => {
                if let Some(id) = opt_s(&args, "notification_id") {
                    return self.get(&format!("/notifications/{id}"), 30).await;
                }
                let mut q = vec![format!("state={}", opt_s(&args, "state").unwrap_or_else(|| "unacked".into()))];
                if let Some(h) = opt_s(&args, "host") {
                    q.push(format!("host={h}"));
                }
                if let Some(sid) = opt_s(&args, "session_id") {
                    q.push(format!("session_id={sid}"));
                }
                if let Some(l) = args.get("limit").and_then(Value::as_u64) {
                    q.push(format!("limit={l}"));
                }
                self.get(&format!("/notifications?{}", q.join("&")), 30).await
            }
            "upload" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                let filename = s(&args, "filename")?;
                let content = file_content(&args)?;
                self.post(&sp(&h, &sid, "/files"), json!({ "filename": filename, "content_base64": content }), 200).await
            }
            "permission" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                let rid = s(&args, "request_id")?;
                let mut body = json!({ "behavior": s(&args, "behavior")? });
                if let Some(m) = opt_s(&args, "message") {
                    body["message"] = json!(m);
                }
                if let Some(r) = args.get("remember").filter(|r| r.is_boolean()) {
                    body["remember"] = r.clone();
                }
                self.post(&sp(&h, &sid, &format!("/permission_requests/{rid}")), body, 30).await
            }
            "answer" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                let rid = s(&args, "request_id")?;
                let answers = args.get("answers").filter(|a| a.is_object()).ok_or_else(|| ToolError::InvalidParams("answers must be an object".into()))?;
                self.post(&sp(&h, &sid, &format!("/permission_requests/{rid}")), json!({ "behavior": "allow", "answers": answers }), 30).await
            }
            "set_model" | "set_permission_mode" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                let (path, key) = if name == "set_model" { ("/model", "model") } else { ("/permission_mode", "mode") };
                let mut body = json!({});
                body[key] = json!(s(&args, key)?);
                self.post(&sp(&h, &sid, path), body, 40).await
            }
            "delete" => {
                let (h, sid) = (s(&args, "host")?, s(&args, "session_id")?);
                self.delete(&sp(&h, &sid, "")).await
            }
            "watch" => {
                let mut body = json!({ "host": s(&args, "host")?, "session_id": s(&args, "session_id")? });
                if let Some(w) = self.webhook_for(&args) {
                    body["webhook"] = w;
                }
                let meta = self.meta_for(&args);
                if !meta.is_null() {
                    body["meta"] = meta;
                }
                if let Some(t) = args.get("ack_timeout_secs").and_then(Value::as_i64) {
                    body["ack_timeout_secs"] = json!(t);
                }
                self.post("/watches", body, 30).await
            }
            "unwatch" => self.delete(&format!("/watches/{}", s(&args, "watch_id")?)).await,
            "watches" => {
                let mut q = Vec::new();
                if let Some(h) = opt_s(&args, "host") {
                    q.push(format!("host={h}"));
                }
                if let Some(st) = opt_s(&args, "state") {
                    q.push(format!("state={st}"));
                }
                let qs = if q.is_empty() { String::new() } else { format!("?{}", q.join("&")) };
                self.get(&format!("/watches{qs}"), 30).await
            }
            other => Err(ToolError::UnknownTool(other.into())),
        }
    }
}

fn resolve_token(token: Option<String>, token_file: Option<PathBuf>) -> Result<String> {
    if let Some(t) = token.filter(|t| !t.trim().is_empty()) {
        return Ok(t.trim().to_string());
    }
    let path = token_file.unwrap_or_else(|| crate::config::expand_path(crate::defaults::TOKEN_FILE));
    Ok(crate::auth::Token::from_file(&path)?.raw().to_string())
}

pub async fn run(args: Args) -> Result<()> {
    let token = resolve_token(args.token, args.token_file)?;
    let default_webhook = args.webhook_url.filter(|u| !u.is_empty()).map(|url| match &args.webhook_secret_file {
        Some(f) => json!({ "url": url, "secret_file": f.to_string_lossy() }),
        None => json!({ "url": url, "secret_env": args.webhook_secret_env }),
    });
    let default_meta = match args.meta.as_deref().map(str::trim).filter(|m| !m.is_empty()) {
        Some(m) => serde_json::from_str(m).context("POK_META must be a JSON object")?,
        None => Value::Null,
    };
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .build()
        .context("building http client")?;
    let tools = AgentTools::new(http, AgentOptions { base: args.url, token, default_webhook, default_meta });
    eprintln!("po-k mcp: serving {} tools against {}", tools.tools().len(), tools.base);
    mcp_stdio::serve(tools).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tools() -> AgentTools {
        AgentTools {
            http: reqwest::Client::new(),
            base: "http://127.0.0.1:1".into(),
            token: "t".into(),
            default_webhook: Some(json!({ "url": "http://h/w", "secret_env": "S" })),
            default_meta: json!({ "chat_id": "c" }),
        }
    }

    #[test]
    fn create_schema_merges_hub_fields_into_the_session_schema() {
        let t = tools();
        let schema = t.create_schema();
        let props = schema["properties"].as_object().unwrap();
        for k in ["host", "wake", "webhook", "meta", "ack_timeout_secs", "cwd", "model", "plugins", "mcp_servers"] {
            assert!(props.contains_key(k), "missing {k}");
        }
        assert_eq!(schema["required"], json!(["host", "cwd"]));
        let all = t.tools();
        let names: Vec<&str> = all.iter().map(|x| x["name"].as_str().unwrap()).collect();
        for n in ["create", "wait", "docs", "ack", "notifications", "answer", "set_model", "profiles"] {
            assert!(names.contains(&n), "missing tool {n}");
        }
        assert!(props.contains_key("profile") && props.contains_key("autopilot"), "preset fields reach the create tool");
        assert!(!names.contains(&"pane") && !names.contains(&"keys"), "there is no terminal any more");
        assert_eq!(names.len(), 28);
    }

    #[tokio::test]
    async fn unreachable_server_is_a_tool_error_not_a_crash() {
        let out = tools().call("hosts", json!({})).await.unwrap();
        assert_eq!(out["isError"], true);
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("cannot connect") && text.contains("po-k serve"), "{text}");
        let missing = tools().call("status", json!({ "host": "x" })).await;
        assert!(matches!(missing, Err(ToolError::InvalidParams(m)) if m.contains("session_id")));
        assert!(matches!(tools().call("nope", json!({})).await, Err(ToolError::UnknownTool(_))));
    }

    #[test]
    fn http_error_messages_lead_with_the_server_error_and_a_hint() {
        let m = http_error_message(404, "GET", "/hosts/box/sessions", &json!({ "error": "host \"box\" is unknown; start `po-k` on it first. Known hosts: [\"a\"]" }));
        assert!(m.starts_with("GET /hosts/box/sessions failed with HTTP 404: host") && !m.contains("check the session_id"), "{m}");
        let m = http_error_message(409, "POST", "/hosts", &json!({ "error": "version mismatch: this po-k is 0.12.0, x runs 0.11.0", "server_version": "0.12.0", "client_version": "0.11.0" }));
        assert!(m.contains("deploy the same build") && m.contains("client_version=0.11.0"), "{m}");
        let m = http_error_message(409, "POST", "/hosts/b/sessions", &json!({ "error": "a session named \"api\" is already running", "session_id": "s-1" }));
        assert!(m.contains("session_id=s-1") && !m.contains("deploy"), "{m}");
        let m = http_error_message(502, "GET", "/hosts/b/sessions", &json!({ "error": "host \"b\" is not connected (last seen t)" }));
        assert!(m.contains("not connected to the server"), "{m}");
        let m = http_error_message(500, "GET", "/x", &json!({ "raw": "<html>boom</html>" }));
        assert!(m.contains("<html>boom</html>"), "{m}");
    }
}
