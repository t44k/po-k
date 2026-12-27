//! A stand-in for `claude -p --input-format stream-json`, for tests.
//!
//! It speaks the protocol the way the recordings in
//! `crates/po-k/tests/fixtures/stream/` show it, and takes its behaviour from
//! the prompt:
//!
//!   `echo <text>`     answer with <text>
//!   `permission`      ask to use Bash, then report the decision
//!   `question`        AskUserQuestion, then report the answer
//!   `sleep <ms>`      a tool call of that length; can be interrupted
//!   `background`      answer, go idle, then start a turn by itself
//!   `see`             say what the message consisted of
//!   `picture <n>`     a tool shows Claude a PNG: the signature and <n> bytes,
//!                     see [`picture`]
//!   `task <ms>`       a background command that prints a line every 50 ms
//!   `fail`            end the turn with an API error
//!   `crash`           print to stderr and exit 7
//!   `args`            answer with the command line
//!   `remember <x>` / `recall`   memory across `--resume`
//!
//! "Transcripts" live in `<cwd>/.fake-claude/<session id>.json`.

use base64::Engine;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

const COST: f64 = 0.01;

struct Fake {
    rx: Receiver<Value>,
    queue: VecDeque<Value>,
    sid: String,
    file: PathBuf,
    /// `{memory, cost}`
    transcript: Value,
    model: String,
    mode: String,
    n: u32,
}

fn flag(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned()
}

fn die(code: i32, msg: &str) -> ! {
    eprintln!("{msg}");
    std::process::exit(code)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    for want in ["-p", "--verbose"] {
        if !args.iter().any(|a| a == want) {
            die(2, &format!("fake-claude: missing {want}"));
        }
    }
    if flag(&args, "--input-format").as_deref() != Some("stream-json") || flag(&args, "--output-format").as_deref() != Some("stream-json") {
        die(2, "fake-claude: wants stream-json both ways");
    }
    if std::env::var("CLAUDECODE").is_ok() || std::env::var("POK_TOKEN").is_ok() {
        die(2, "fake-claude: the environment was not cleaned");
    }
    let resume = flag(&args, "--resume");
    let sid = resume.clone().or_else(|| flag(&args, "--session-id")).unwrap_or_else(|| "probe".into());
    let dir = PathBuf::from(".fake-claude");
    let file = dir.join(format!("{sid}.json"));
    let transcript = match (std::fs::read(&file), &resume) {
        (Ok(raw), Some(_)) => serde_json::from_slice(&raw).expect("transcript"),
        (Err(_), Some(_)) => die(1, &format!("No conversation found with session ID: {sid}")),
        (Ok(_), None) => die(1, &format!("Error: Session ID {sid} is already in use.")),
        (Err(_), None) => json!({ "memory": null, "cost": 0.0 }),
    };
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if tx.send(serde_json::from_str(&line).expect("json on stdin")).is_err() {
                break;
            }
        }
    });
    let mut f = Fake {
        rx,
        queue: VecDeque::new(),
        sid,
        file,
        transcript,
        model: flag(&args, "--model").unwrap_or_default(),
        mode: flag(&args, "--permission-mode").unwrap_or_default(),
        n: 0,
    };
    loop {
        let m = match f.queue.pop_front() {
            Some(m) => m,
            None => match f.rx.recv() {
                Ok(m) => m,
                Err(_) => return,
            },
        };
        match m["type"].as_str() {
            Some("control_request") => {
                f.control(&m);
            }
            Some("user") => f.turn(m, &args),
            _ => {}
        }
    }
}

/// What `picture <n>` shows Claude; the tests make the same.
fn picture(n: usize) -> Vec<u8> {
    b"\x89PNG\r\n\x1a\n".iter().copied().chain((0..n).map(|i| (i % 251) as u8)).collect()
}

fn say(v: Value) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{v}").expect("stdout");
    out.flush().expect("stdout");
}

fn state(s: &str) {
    say(json!({ "type": "system", "subtype": "session_state_changed", "state": s }));
}

fn text(t: &str) {
    say(json!({ "type": "stream_event", "event": { "type": "message_start" } }));
    for word in t.split_inclusive(' ') {
        say(json!({ "type": "stream_event", "event": { "type": "content_block_delta", "delta": { "type": "text_delta", "text": word } } }));
    }
    say(json!({ "type": "assistant", "message": { "content": [{ "type": "text", "text": t }] }, "parent_tool_use_id": null }));
}

impl Fake {
    /// Answer a control request; true = it was an interrupt.
    fn control(&mut self, m: &Value) -> bool {
        let r = &m["request"];
        let body = match r["subtype"].as_str() {
            Some("initialize") => json!({
                "models": [{ "value": "haiku", "displayName": "Haiku", "description": "fast", "supportedEffortLevels": ["low"] }],
                "account": { "email": "private@example.com", "subscriptionType": "Fake Max" },
                "claude_code_version": "0.0.0-fake",
            }),
            Some("set_model") => {
                self.model = r["model"].as_str().unwrap_or_default().into();
                json!({})
            }
            Some("set_permission_mode") => {
                self.mode = r["mode"].as_str().unwrap_or_default().into();
                json!({})
            }
            Some("interrupt") => json!({ "still_queued": [] }),
            other => panic!("unknown control request {other:?}"),
        };
        say(json!({ "type": "control_response", "response": { "subtype": "success", "request_id": m["request_id"], "response": body } }));
        r["subtype"] == "interrupt"
    }

    /// Wait for an answer to `request_id` (`Ok`), an interrupt or the timeout
    /// (`Err(interrupted)`). Prompts that arrive meanwhile are queued.
    fn wait(&mut self, request_id: Option<&str>, timeout: Duration) -> Result<Value, bool> {
        let end = Instant::now() + timeout;
        loop {
            match self.rx.recv_timeout(end.saturating_duration_since(Instant::now())) {
                Err(RecvTimeoutError::Timeout) => return Err(false),
                Err(RecvTimeoutError::Disconnected) => std::process::exit(0),
                Ok(m) => match m["type"].as_str() {
                    Some("control_request") if self.control(&m) => return Err(true),
                    Some("control_response") if m["response"]["request_id"].as_str() == request_id => return Ok(m["response"]["response"].clone()),
                    Some("user") => self.queue.push_back(m),
                    _ => {}
                },
            }
        }
    }

    fn ask(&mut self, tool: &str, input: Value, suggestions: Value) -> Result<Value, bool> {
        self.n += 1;
        let id = format!("{}-{}", std::process::id(), self.n);
        say(json!({ "type": "control_request", "request_id": id, "request": {
            "subtype": "can_use_tool", "tool_name": tool, "input": input, "tool_use_id": format!("toolu_{id}"), "permission_suggestions": suggestions,
        } }));
        state("requires_action");
        let answer = self.wait(Some(&id), Duration::from_secs(60));
        state("running");
        answer
    }

    fn turn(&mut self, m: Value, args: &[String]) {
        state("running");
        say(json!({ "type": "system", "subtype": "init", "session_id": self.sid, "model": self.model, "permissionMode": self.mode,
            "apiKeySource": "none", "claude_code_version": "0.0.0-fake", "tools": ["Bash"], "mcp_servers": [], "plugins": [] }));
        let uuid = m["uuid"].clone();
        say(json!({ "type": "user", "isReplay": true, "uuid": uuid, "message": m["message"], "parent_tool_use_id": null }));
        self.save();
        // A message with files is a list of blocks; the words come first.
        let blocks = m["message"]["content"].as_array().cloned().unwrap_or_default();
        let prompt = blocks.iter().find_map(|b| b["text"].as_str()).or(m["message"]["content"].as_str()).unwrap_or_default().to_string();
        let (cmd, rest) = prompt.split_once(' ').unwrap_or((&prompt, ""));
        let mut interrupted = false;
        let mut error = None;
        let mut said = String::new();
        match cmd {
            "permission" => {
                let input = json!({ "command": "rm -rf build" });
                let suggestions = json!([{ "type": "setMode", "mode": "acceptEdits", "destination": "session" }]);
                match self.ask("Bash", input, suggestions) {
                    Ok(a) => said = format!("{} {} updates={}", a["behavior"].as_str().unwrap(), a["message"].as_str().unwrap_or("-"), a["updatedPermissions"].is_array()),
                    Err(i) => interrupted = i,
                }
            }
            "question" => {
                let input = json!({ "questions": [{ "question": "Tea or coffee?", "header": "Drink", "options": [{ "label": "Tea" }, { "label": "Coffee" }], "multiSelect": false }] });
                match self.ask("AskUserQuestion", input, Value::Null) {
                    Ok(a) => said = format!("picked {}", a["updatedInput"]["answers"]["Tea or coffee?"].as_str().unwrap_or("nothing")),
                    Err(i) => interrupted = i,
                }
            }
            "sleep" => {
                say(json!({ "type": "assistant", "message": { "content": [{ "type": "tool_use", "id": "toolu_s", "name": "Bash", "input": { "command": prompt } }] }, "parent_tool_use_id": null }));
                interrupted = self.wait(None, Duration::from_millis(rest.parse().unwrap())).is_err_and(|i| i);
                say(json!({ "type": "user", "message": { "content": [{ "type": "tool_result", "tool_use_id": "toolu_s", "content": "slept", "is_error": interrupted }] }, "parent_tool_use_id": null }));
                said = "slept".into();
            }
            "picture" => {
                let data = base64::engine::general_purpose::STANDARD.encode(picture(rest.parse().unwrap()));
                say(json!({ "type": "assistant", "message": { "content": [{ "type": "tool_use", "id": "toolu_p", "name": "Read", "input": { "file_path": "shot.png" } }] }, "parent_tool_use_id": null }));
                let image = json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": data } });
                say(json!({ "type": "user", "message": { "content": [{ "type": "tool_result", "tool_use_id": "toolu_p", "content": [image] }] }, "parent_tool_use_id": null }));
                said = "looked".into();
            }
            "see" => said = blocks.iter().map(|b| b["source"]["media_type"].as_str().or(b["text"].as_str()).unwrap_or("?")).collect::<Vec<_>>().join(" | "),
            "task" => {
                self.task(rest.parse().unwrap());
                said = "started".into();
            }
            "fail" => error = Some("API Error: 529 Overloaded"),
            "crash" => die(7, "fake-claude: crashed on request"),
            "args" => said = args.join(" "),
            "remember" => {
                self.transcript["memory"] = json!(rest);
                said = "ok".into();
            }
            "recall" => said = self.transcript["memory"].as_str().unwrap_or("nothing").into(),
            "echo" => said = rest.into(),
            _ => said = format!("did: {prompt}"),
        }
        if interrupted {
            say(json!({ "type": "user", "message": { "content": [{ "type": "text", "text": "[Request interrupted by user]" }] }, "parent_tool_use_id": null }));
        } else if error.is_none() {
            text(&said);
        }
        self.finish(uuid, if interrupted { None } else { Some(said) }, error);
        if cmd == "background" && self.queue.is_empty() {
            std::thread::sleep(Duration::from_millis(100));
            say(json!({ "type": "system", "subtype": "task_notification", "task_id": "t1", "status": "completed", "summary": "build finished" }));
            state("running");
            text("the build is done");
            self.finish(Value::Null, Some("the build is done".into()), None);
        }
    }

    /// A command in the background. Its end does not start a turn here; the
    /// `background` prompt covers that.
    fn task(&mut self, ms: u64) {
        self.n += 1;
        let id = format!("b{}", self.n);
        let file = std::env::current_dir().unwrap().join(format!(".fake-claude/{id}.output"));
        let task = json!({ "task_id": id, "task_type": "local_bash", "description": "count", "start_time": std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 });
        say(json!({ "type": "system", "subtype": "background_tasks_changed", "tasks": [task] }));
        say(json!({ "type": "user", "message": { "content": [] }, "parent_tool_use_id": null, "tool_use_result": { "backgroundTaskId": id, "backgroundOutputPath": file } }));
        std::fs::write(&file, "").unwrap();
        std::thread::spawn(move || {
            let mut out = std::fs::OpenOptions::new().append(true).open(&file).unwrap();
            for i in 1..=ms / 50 {
                writeln!(out, "line {i}").unwrap();
                std::thread::sleep(Duration::from_millis(50));
            }
            say(json!({ "type": "system", "subtype": "task_notification", "task_id": id, "status": "completed", "summary": "counted", "output_file": file }));
            say(json!({ "type": "system", "subtype": "background_tasks_changed", "tasks": [] }));
        });
    }

    fn finish(&mut self, uuid: Value, said: Option<String>, error: Option<&str>) {
        self.transcript["cost"] = json!(self.transcript["cost"].as_f64().unwrap() + COST);
        self.save();
        let aborted = said.is_none() && error.is_none();
        say(json!({
            "type": "result",
            "subtype": if aborted { "error_during_execution" } else { "success" },
            "is_error": aborted || error.is_some(),
            "result": error.map(str::to_string).or(said),
            "terminal_reason": if aborted { "aborted_tools" } else { "completed" },
            "num_turns": 1, "duration_ms": 5, "stop_reason": "end_turn",
            "total_cost_usd": self.transcript["cost"],
            "usage": { "input_tokens": 10, "output_tokens": 2 },
            "user_message_uuids": if uuid.is_null() { Value::Null } else { json!([uuid]) },
        }));
        // Pick up what was typed at the last moment, like the real one.
        while let Ok(m) = self.rx.try_recv() {
            self.queue.push_back(m);
        }
        if !self.queue.iter().any(|m| m["type"] == "user") {
            state("idle");
        }
    }

    fn save(&self) {
        std::fs::create_dir_all(self.file.parent().unwrap()).unwrap();
        std::fs::write(&self.file, self.transcript.to_string()).unwrap();
    }
}
