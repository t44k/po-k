//! Background tasks: what Claude Code runs besides the conversation (shell
//! commands, agents), and a look at their output.
//!
//! Claude Code names every task and writes its output to a file: what a
//! command printed, or an agent's transcript. [`follow`] keeps the list from
//! the stream-json output; [`peek`] reads such a file on request. A path only
//! ever comes from Claude Code, never from a request.

use pok_proto::{one_line, Event, Peek, Reply, Task, TaskState};
use serde_json::{json, Value};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

use super::stream::{pictures, Out, Projector};
use crate::util::{iso, now_iso};

/// Finished tasks to remember per session.
const KEEP: usize = 50;
/// Text of a command per peek.
const TEXT_WINDOW: u64 = 64 * 1024;
/// An agent's file has bookkeeping between the messages, so look further.
const AGENT_WINDOW: u64 = 4 * 1024 * 1024;
/// Of an agent's steps per peek: this many events and bytes, roughly.
const AGENT_EVENTS: usize = 200;
const AGENT_BYTES: usize = 1024 * 1024;

fn s<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn state(status: &str) -> Option<TaskState> {
    Some(match status {
        "completed" => TaskState::Completed,
        "failed" | "error" => TaskState::Failed,
        "stopped" | "killed" | "cancelled" | "canceled" => TaskState::Stopped,
        _ => return None,
    })
}

fn end(t: &mut Task, state: TaskState) {
    t.state = state;
    if t.ended_at.is_none() {
        t.ended_at = Some(now_iso());
    }
}

/// Learn from one line of Claude Code's output. Returns whether the list
/// changed.
pub fn follow(tasks: &mut Vec<Task>, m: &Value) -> bool {
    let before = tasks.clone();
    match (s(m, "type"), s(m, "subtype")) {
        ("system", "background_tasks_changed") => {
            let Some(now) = m.get("tasks").and_then(Value::as_array) else { return false };
            for t in now {
                add(tasks, t);
            }
            // Normally it was reported as finished a moment ago.
            for t in tasks.iter_mut().filter(|t| t.running()) {
                if !now.iter().any(|n| s(n, "task_id") == t.id) {
                    end(t, TaskState::Stopped);
                }
            }
        }
        // Foreground commands are announced too; they are part of the
        // conversation.
        ("system", "task_started") if m["is_backgrounded"] == true => add(tasks, m),
        ("system", "task_updated") => {
            if let Some(t) = find(tasks, m) {
                if let Some(state) = state(s(&m["patch"], "status")) {
                    end(t, state);
                }
            }
        }
        ("system", "task_notification") => {
            if let Some(t) = find(tasks, m) {
                end(t, state(s(m, "status")).unwrap_or(TaskState::Completed));
                t.summary = Some(one_line(s(m, "summary"), 300)).filter(|s| !s.is_empty());
                locate(t, s(m, "output_file"));
            }
        }
        ("user", _) => {
            let r = &m["tool_use_result"];
            for (id, path) in [("backgroundTaskId", "backgroundOutputPath"), ("agentId", "outputFile")] {
                if let Some(t) = tasks.iter_mut().find(|t| t.id == s(r, id)) {
                    locate(t, s(r, path));
                }
            }
            // Inside an agent only the text says it.
            for b in m["message"]["content"].as_array().into_iter().flatten().filter(|b| s(b, "type") == "tool_result") {
                if let Some((id, path)) = announced(s(b, "content")) {
                    if let Some(t) = tasks.iter_mut().find(|t| t.id == id) {
                        locate(t, path);
                    }
                }
            }
        }
        _ => {}
    }
    let mut surplus = tasks.iter().filter(|t| !t.running()).count().saturating_sub(KEEP);
    tasks.retain(|t| t.running() || surplus == 0 || { surplus -= 1; false });
    *tasks != before
}

fn find<'a>(tasks: &'a mut [Task], m: &Value) -> Option<&'a mut Task> {
    tasks.iter_mut().find(|t| t.id == s(m, "task_id"))
}

fn add(tasks: &mut Vec<Task>, m: &Value) {
    if s(m, "task_id").is_empty() || find(tasks, m).is_some() {
        return;
    }
    tasks.push(Task {
        id: s(m, "task_id").into(),
        kind: s(m, "task_type").into(),
        agent: Some(s(m, "subagent_type").to_string()).filter(|a| !a.is_empty()),
        description: one_line(s(m, "description"), 200),
        started_at: m.get("start_time").and_then(Value::as_u64).map(|ms| iso(ms / 1000)).unwrap_or_else(now_iso),
        ..Default::default()
    });
}

fn locate(t: &mut Task, path: &str) {
    if t.output_file.is_none() && path.starts_with('/') {
        t.output_file = Some(path.into());
    }
}

/// `Command running in background with ID: x. Output is being written to: /….output. You will …`
fn announced(text: &str) -> Option<(&str, &str)> {
    let id = text.split_once("running in background with ID: ")?.1.split_once('.')?.0;
    let rest = text.split_once("Output is being written to: ")?.1;
    let path = &rest[..rest.find(".output")? + ".output".len()];
    path.ends_with(&format!("/{id}.output")).then_some((id, path))
}

/// The process is gone, and its tasks with it.
pub fn all_stopped(tasks: &mut [Task]) {
    tasks.iter_mut().filter(|t| t.running()).for_each(|t| end(t, TaskState::Stopped));
}

/// Read a task's output: from position `from`, or the latest part.
pub fn peek(task: Task, from: Option<u64>) -> Reply {
    let Some(path) = task.output_file.clone() else {
        return Reply::error(404, "Claude Code has not said where the output of this task is");
    };
    let window = if task.is_agent() { AGENT_WINDOW } else { TEXT_WINDOW };
    let (start, size, bytes) = match read(&path, from, window) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Reply::error(410, "the output of this task is no longer on the box"),
        Err(e) => return Reply::error(500, format!("{path}: {e}")),
    };
    let mut p = Peek { from: start, ..Default::default() };
    if task.is_agent() {
        steps(&mut p, &bytes, from.is_none(), window);
    } else {
        // Do not cut a character that is only half written, or half read.
        let skip = if from.is_none() && start > 0 { bytes.iter().take(4).take_while(|b| **b & 0xc0 == 0x80).count() } else { 0 };
        let mut end = bytes.len();
        if let Err(e) = std::str::from_utf8(&bytes[skip..]) {
            if e.error_len().is_none() && (task.running() || start + (end as u64) < size) {
                end = skip + e.valid_up_to();
            }
        }
        p.text = String::from_utf8_lossy(&bytes[skip..end]).into_owned();
        p.to = start + end as u64;
    }
    p.more = p.to < size && p.to > start;
    p.task = task;
    Reply::ok(serde_json::to_value(p).unwrap_or_default())
}

/// `(position, file size, bytes)`
fn read(path: &str, from: Option<u64>, window: u64) -> std::io::Result<(u64, u64, Vec<u8>)> {
    let mut f = File::open(path)?;
    let size = f.metadata()?.len();
    let start = from.unwrap_or(size.saturating_sub(window)).min(size);
    f.seek(SeekFrom::Start(start))?;
    let mut bytes = Vec::new();
    f.take(window).read_to_end(&mut bytes)?;
    Ok((start, size, bytes))
}

/// The messages in a piece of an agent's transcript (JSON lines).
fn steps(p: &mut Peek, bytes: &[u8], latest: bool, window: u64) {
    let mut at = 0;
    if latest && p.from > 0 {
        at = bytes.iter().position(|b| *b == b'\n').map_or(bytes.len(), |i| i + 1);
    }
    let mut proj = Projector::default();
    let mut used = 0;
    while let Some(len) = bytes[at..].iter().position(|b| *b == b'\n') {
        let line = &bytes[at..at + len];
        let pos = p.from + at as u64;
        at += len + 1;
        let Ok(m) = serde_json::from_slice::<Value>(line) else { continue };
        let events = message(&mut proj, &m);
        if events.is_empty() {
            continue;
        }
        used += line.len();
        // A line is longer than it has blocks, so these numbers are unique
        // and stay the same however the file is read.
        p.events.extend(events.into_iter().enumerate().map(|(i, (kind, payload))| Event {
            seq: pos as i64 + 1 + i as i64,
            ts: s(&m, "timestamp").into(),
            kind,
            payload,
        }));
        if !latest && (used > AGENT_BYTES || p.events.len() > AGENT_EVENTS) {
            break;
        }
    }
    if at == 0 && bytes.len() as u64 == window {
        at = bytes.len(); // one line larger than the window: nothing to show
    }
    if latest {
        let mut size = 0;
        let keep = p.events.iter().rev().take(AGENT_EVENTS).take_while(|e| { size += e.payload.to_string().len(); size <= AGENT_BYTES }).count();
        p.events.drain(..p.events.len() - keep.max(1).min(p.events.len()));
    }
    p.to = p.from + at as u64;
}

fn message(proj: &mut Projector, m: &Value) -> Vec<(String, Value)> {
    let content = &m["message"]["content"];
    match (s(m, "type"), content) {
        ("user", Value::String(text)) => vec![(pok_proto::kinds::USER_PROMPT.into(), json!({ "text": text }))],
        ("user" | "assistant", Value::Array(_)) => proj
            .on_message(&json!({ "type": m["type"], "message": { "content": content } }))
            .into_iter()
            // Only the conversation keeps pictures.
            .filter_map(|o| if let Out::Event(kind, p) = o { Some((kind.to_string(), pictures(p, &mut |_| None))) } else { None })
            .collect(),
        _ => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sys(subtype: &str, mut rest: Value) -> Value {
        rest["type"] = json!("system");
        rest["subtype"] = json!(subtype);
        rest
    }

    /// The messages real Claude Code sent for one shell and one agent.
    #[test]
    fn follows_tasks_from_start_to_end() {
        let mut t = Vec::new();
        let shell = json!({ "task_id": "b1", "task_type": "local_bash", "description": "Print ticks", "start_time": 1797451737963u64 });
        let agent = json!({ "task_id": "a1", "task_type": "local_agent", "subagent_type": "general-purpose", "description": "Look around", "start_time": 1797451738206u64 });
        assert!(follow(&mut t, &sys("background_tasks_changed", json!({ "tasks": [shell] }))));
        assert!(!follow(&mut t, &sys("task_started", json!({ "task_id": "b1", "is_backgrounded": true }))), "known already");
        assert!(!follow(&mut t, &sys("task_started", json!({ "task_id": "f", "is_backgrounded": false }))), "in the foreground");
        let result = |r: Value| json!({ "type": "user", "message": { "content": [] }, "tool_use_result": r });
        follow(&mut t, &result(json!({ "backgroundTaskId": "b1", "backgroundOutputPath": "/tmp/t/b1.output" })));
        follow(&mut t, &sys("background_tasks_changed", json!({ "tasks": [shell, agent] })));
        follow(&mut t, &result(json!({ "agentId": "a1", "outputFile": "/tmp/t/a1.output" })));
        assert_eq!(t.iter().map(|t| (t.id.as_str(), t.running(), t.is_agent())).collect::<Vec<_>>(), [("b1", true, false), ("a1", true, true)]);
        assert_eq!(t[0].started_at, "2026-12-16T20:08:57Z");
        assert_eq!(t[1].output_file.as_deref(), Some("/tmp/t/a1.output"));

        follow(&mut t, &sys("task_updated", json!({ "task_id": "a1", "patch": { "status": "completed" } })));
        follow(&mut t, &sys("task_notification", json!({ "task_id": "a1", "status": "completed", "summary": "It is\nfine", "output_file": "/x" })));
        follow(&mut t, &sys("background_tasks_changed", json!({ "tasks": [shell] })));
        assert_eq!((t[1].state, t[1].summary.as_deref()), (TaskState::Completed, Some("It is")));
        assert!(t[1].ended_at.is_some() && t[0].running());
        follow(&mut t, &sys("background_tasks_changed", json!({ "tasks": [] })));
        assert_eq!(t[0].state, TaskState::Stopped, "gone without a word");
        assert_eq!(t[1].state, TaskState::Completed);
    }

    #[test]
    fn a_shell_inside_an_agent_is_found_by_its_announcement() {
        let mut t = vec![Task { id: "b2".into(), ..Default::default() }];
        let text = "Command running in background with ID: b2. Output is being written to: /tmp/x y/tasks/b2.output. You will be notified when it completes.";
        let m = json!({ "type": "user", "parent_tool_use_id": "p", "message": { "content": [{ "type": "tool_result", "content": text }] } });
        assert!(follow(&mut t, &m));
        assert_eq!(t[0].output_file.as_deref(), Some("/tmp/x y/tasks/b2.output"));
        assert_eq!(announced("running in background with ID: b2. Output is being written to: /etc/x.output."), None);
    }

    #[test]
    fn old_tasks_are_forgotten_but_never_running_ones() {
        let mut t: Vec<Task> = (0..KEEP + 5).map(|i| Task { id: i.to_string(), state: if i == 0 { TaskState::Running } else { TaskState::Completed }, ..Default::default() }).collect();
        follow(&mut t, &json!({ "type": "assistant" }));
        assert_eq!((t.len(), t[0].id.as_str(), t[1].id.as_str()), (KEEP + 1, "0", "5"));
        all_stopped(&mut t);
        assert!(t.iter().all(|t| !t.running()));
    }

    fn task(dir: &tempfile::TempDir, kind: &str, content: &[u8]) -> Task {
        let path = dir.path().join("out");
        std::fs::write(&path, content).unwrap();
        Task { id: "t".into(), kind: kind.into(), output_file: Some(path.display().to_string()), ..Default::default() }
    }

    fn look(t: &Task, from: Option<u64>) -> Peek {
        let r = peek(t.clone(), from);
        assert!(r.is_ok(), "{:?}", r.body);
        serde_json::from_value(r.body).unwrap()
    }

    #[test]
    fn peeking_at_a_command_continues_where_it_left_off() {
        let dir = tempfile::tempdir().unwrap();
        let t = task(&dir, "local_bash", "one\ntwo é".as_bytes());
        let p = look(&t, None);
        assert_eq!((p.text.as_str(), p.from, p.to, p.more), ("one\ntwo é", 0, 10, false));
        // Half a character: wait for the rest.
        task(&dir, "local_bash", &"one\ntwo éé".as_bytes()[..11]);
        let p = look(&t, Some(10));
        assert_eq!((p.text.as_str(), p.to, p.more), ("", 10, false));
        task(&dir, "local_bash", "one\ntwo éé!".as_bytes());
        assert_eq!(look(&t, Some(10)).text, "é!");
        assert_eq!(look(&t, Some(999)).text, "", "a file that was cut short");

        let long = "é".repeat(TEXT_WINDOW as usize);
        let t = task(&dir, "local_bash", format!("x{long}").as_bytes());
        let p = look(&t, None);
        assert!(p.from > 0 && p.text.chars().all(|c| c == 'é'));
        let first = look(&t, Some(0));
        assert!(first.more && first.text.starts_with('x'));
        assert!(!look(&t, Some(first.to)).text.contains('\u{fffd}'));

        std::fs::remove_file(t.output_file.as_ref().unwrap()).unwrap();
        assert_eq!(peek(t, None).status, 410);
        assert_eq!(peek(Task::default(), None).status, 404);
    }

    #[test]
    fn peeking_at_an_agent_shows_its_steps() {
        let dir = tempfile::tempdir().unwrap();
        let line = |v: Value| format!("{v}\n");
        let mut file = line(json!({ "type": "user", "timestamp": "T1", "message": { "role": "user", "content": "look around" } }));
        file += &line(json!({ "type": "api-request-blob", "message": { "role": "system", "content": [{ "type": "text", "text": "SECRET SYSTEM PROMPT" }] } }));
        file += &line(json!({ "type": "assistant", "timestamp": "T2", "message": { "content": [{ "type": "text", "text": "ok" }, { "type": "tool_use", "id": "x", "name": "Bash", "input": { "command": "ls" } }] } }));
        let half = line(json!({ "type": "user", "timestamp": "T3", "message": { "content": [{ "type": "tool_result", "tool_use_id": "x", "content": "a b" }] } }));
        let t = task(&dir, "local_agent", (file.clone() + &half[..20]).as_bytes());
        let p = look(&t, None);
        assert_eq!(p.events.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(), ["user_prompt", "assistant_message", "tool_use"]);
        assert!(p.events.windows(2).all(|w| w[0].seq < w[1].seq));
        assert_eq!(p.events[2].ts, "T2");
        assert!(!serde_json::to_string(&p).unwrap().contains("SECRET"));
        assert_eq!(p.to, file.len() as u64, "a half written line is left for later");
        task(&dir, "local_agent", (file + &half).as_bytes());
        let p = look(&t, Some(p.to));
        assert_eq!(p.events.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(), ["tool_result"]);
    }

    #[test]
    fn a_long_agent_transcript_comes_in_pieces() {
        let dir = tempfile::tempdir().unwrap();
        let text = "x".repeat(10_000);
        let file: String = (0..600).map(|i| format!("{}\n", json!({ "type": "assistant", "message": { "content": [{ "type": "text", "text": format!("{i} {text}") }] } }))).collect();
        let t = task(&dir, "local_agent", file.as_bytes());
        let p = look(&t, None);
        assert!(p.events.len() <= AGENT_EVENTS && p.events.last().unwrap().payload["text"].as_str().unwrap().starts_with("599 "));
        let (mut from, mut seen) = (0, 0);
        loop {
            let p = look(&t, Some(from));
            seen += p.events.len();
            from = p.to;
            if !p.more {
                break;
            }
        }
        assert_eq!((seen, from), (600, file.len() as u64));
    }
}
