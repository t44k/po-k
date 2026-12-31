//! A stand-in for `grok agent stdio`, for tests.
//!
//!   `echo <text>`     answer with <text>
//!   `permission`      ask to run a command, then report the decision
//!   `sleep <ms>`      a tool call of that length; can be interrupted
//!   `remember <x>` / `recall`   memory across resume
//!   `args`            answer with the command line
//!   `fail`            end the turn with an error
//!   `crash`           print to stderr and exit 7

use serde_json::{json, Value};
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

fn say(v: Value) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{v}").expect("stdout");
    out.flush().expect("stdout");
}

fn flag<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).map(String::as_str)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !args.iter().any(|a| a == "stdio") {
        eprintln!("fake-grok: wants `agent stdio`");
        std::process::exit(2);
    }
    if std::env::var("POK_TOKEN").is_ok() {
        eprintln!("fake-grok: the environment was not cleaned");
        std::process::exit(2);
    }
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if tx.send(serde_json::from_str::<Value>(&line).expect("json on stdin")).is_err() {
                break;
            }
        }
    });
    let mut agent = Agent {
        rx,
        sid: None,
        memory: None,
        model: flag(&args, "--model").unwrap_or("grok-4.7").to_string(),
        cancelled: false,
        args,
    };
    agent.run();
}

struct Agent {
    rx: Receiver<Value>,
    sid: Option<String>,
    memory: Option<String>,
    model: String,
    cancelled: bool,
    args: Vec<String>,
}

impl Agent {
    fn run(&mut self) {
        while let Ok(m) = self.rx.recv() {
            let method = m.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => self.reply(&m, json!({
                    "protocolVersion": 1,
                    "agentCapabilities": { "loadSession": true, "sessionCapabilities": { "resume": {} } },
                    "agentInfo": { "name": "fake-grok", "version": "0.0.0-fake" },
                    "authMethods": [],
                    "models": [{ "id": "grok-4.7", "name": "Grok 4.7", "description": "fake" }],
                })),
                "authenticate" => self.reply(&m, json!({})),
                "session/new" => {
                    let id = format!("grok-{}", uuid());
                    self.sid = Some(id.clone());
                    self.save();
                    self.reply(&m, json!({ "sessionId": id }));
                }
                "session/load" | "session/resume" => {
                    let id = m["params"]["sessionId"].as_str().unwrap_or("").to_string();
                    self.load(&id);
                    self.sid = Some(id);
                    self.reply(&m, json!({}));
                }
                "session/prompt" => self.prompt(&m),
                "session/cancel" => self.cancelled = true,
                "" if m.get("result").is_some() || m.get("error").is_some() => {}
                other if m.get("id").is_some() => {
                    say(json!({ "jsonrpc": "2.0", "id": m["id"], "error": { "code": -32601, "message": format!("unknown {other}") } }));
                }
                _ => {}
            }
        }
    }

    fn prompt(&mut self, m: &Value) {
        self.cancelled = false;
        let sid = self.sid.clone().unwrap_or_default();
        let text = m["params"]["prompt"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|b| b.get("text").and_then(Value::as_str))
            .unwrap_or("")
            .to_string();
        let (cmd, rest) = text.split_once(' ').unwrap_or((text.as_str(), ""));
        let said;
        match cmd {
            "permission" => match self.ask(&sid) {
                Ok(allow) => said = if allow { "allowed".into() } else { "denied".into() },
                Err(()) => {
                    self.reply(m, json!({ "stopReason": "cancelled" }));
                    return;
                }
            },
            "sleep" => {
                self.update(&sid, json!({ "sessionUpdate": "tool_call", "toolCallId": "c1", "title": "sleep", "name": "sleep", "status": "in_progress", "rawInput": { "ms": rest } }));
                if self.wait_cancel(Duration::from_millis(rest.parse().unwrap_or(0))) {
                    self.reply(m, json!({ "stopReason": "cancelled" }));
                    return;
                }
                self.update(&sid, json!({ "sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed", "rawOutput": "slept" }));
                said = "slept".into();
            }
            "fail" => {
                say(json!({ "jsonrpc": "2.0", "id": m["id"], "error": { "code": -32000, "message": "API Error: 529 Overloaded" } }));
                return;
            }
            "crash" => {
                eprintln!("fake-grok: crashed on request");
                std::process::exit(7);
            }
            "args" => said = self.args.join(" "),
            "remember" => {
                self.memory = Some(rest.into());
                self.save();
                said = "ok".into();
            }
            "recall" => said = self.memory.clone().unwrap_or_else(|| "nothing".into()),
            "echo" => said = rest.into(),
            _ => said = format!("did: {text}"),
        }
        if self.cancelled {
            self.reply(m, json!({ "stopReason": "cancelled" }));
            return;
        }
        self.update(&sid, json!({ "sessionUpdate": "agent_message_chunk", "messageId": "a1", "content": { "type": "text", "text": said } }));
        self.reply(m, json!({ "stopReason": "end_turn" }));
    }

    fn ask(&mut self, sid: &str) -> Result<bool, ()> {
        let id = 9001;
        say(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "session/request_permission",
            "params": {
                "sessionId": sid,
                "toolCall": { "toolCallId": "p1", "title": "Run rm", "name": "run_terminal_cmd", "rawInput": { "command": "rm -rf build" } },
                "options": [
                    { "optionId": "allow", "name": "Allow", "kind": "allow_once" },
                    { "optionId": "deny", "name": "Deny", "kind": "reject_once" }
                ]
            }
        }));
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            match self.rx.recv_timeout(end.saturating_duration_since(Instant::now())) {
                Err(RecvTimeoutError::Timeout) | Err(RecvTimeoutError::Disconnected) => return Err(()),
                Ok(m) if m.get("method").and_then(Value::as_str) == Some("session/cancel") => {
                    self.cancelled = true;
                    return Err(());
                }
                Ok(m) if m.get("id") == Some(&json!(id)) => {
                    let option = m["result"]["outcome"]["optionId"].as_str().unwrap_or("");
                    return Ok(option == "allow" || option == "always");
                }
                Ok(_) => {}
            }
        }
    }

    fn wait_cancel(&mut self, timeout: Duration) -> bool {
        let end = Instant::now() + timeout;
        loop {
            match self.rx.recv_timeout(end.saturating_duration_since(Instant::now())) {
                Err(RecvTimeoutError::Timeout) => return self.cancelled,
                Err(RecvTimeoutError::Disconnected) => std::process::exit(0),
                Ok(m) if m.get("method").and_then(Value::as_str) == Some("session/cancel") => {
                    self.cancelled = true;
                    return true;
                }
                Ok(_) => {}
            }
        }
    }

    fn update(&self, sid: &str, update: Value) {
        say(json!({ "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": update } }));
    }

    fn reply(&self, m: &Value, result: Value) {
        say(json!({ "jsonrpc": "2.0", "id": m["id"], "result": result }));
    }

    fn file(&self, id: &str) -> PathBuf {
        PathBuf::from(".fake-grok").join(format!("{id}.json"))
    }

    fn save(&self) {
        if let Some(id) = &self.sid {
            let _ = std::fs::create_dir_all(".fake-grok");
            let _ = std::fs::write(self.file(id), json!({ "memory": self.memory, "model": self.model }).to_string());
        }
    }

    fn load(&mut self, id: &str) {
        if let Ok(raw) = std::fs::read(self.file(id)) {
            let v: Value = serde_json::from_slice(&raw).unwrap_or(json!({}));
            self.memory = v.get("memory").and_then(Value::as_str).map(str::to_string);
        }
    }
}

fn uuid() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    format!("{:x}", SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos())
}
