//! Events → what the transcript shows. Pure, so it is tested without a browser.

use pok_proto::{kinds, Event};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

pub type Events = BTreeMap<i64, Arc<Event>>;

#[derive(Debug, Clone, PartialEq)]
pub struct Item {
    /// Identity: the event it started with.
    pub seq: i64,
    /// The last event that changed it.
    pub rev: i64,
    pub ev: Arc<Event>,
    pub kind: Kind,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    Prompt(Prompt),
    Text,
    Thinking,
    Tool { result: Option<Arc<Event>>, children: Vec<Item> },
    Request(Answered),
    Notice(Tone, String),
    TurnEnd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prompt {
    /// Handed over; Claude has not looked at it yet.
    Queued,
    Seen,
    /// The process went away first.
    Lost,
}

/// What became of a permission request or question.
#[derive(Debug, Clone, PartialEq)]
pub enum Answered {
    Open,
    Decided(Arc<Event>),
    /// The process that asked is gone, or the turn ended without an answer.
    Void,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Quiet,
    Warn,
    Bad,
}

impl Item {
    pub fn str(&self, key: &str) -> &str {
        self.ev.payload.get(key).and_then(Value::as_str).unwrap_or_default()
    }
}

pub fn str_of<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

pub fn build(events: &Events) -> Vec<Item> {
    let mut items: Vec<Item> = Vec::new();
    // Index of the tool call an item belongs to (subagents).
    let mut parent: Vec<Option<usize>> = Vec::new();
    let mut tools: HashMap<&str, usize> = HashMap::new();
    let mut requests: HashMap<&str, usize> = HashMap::new();
    let mut queued: HashMap<&str, usize> = HashMap::new();

    for ev in events.values() {
        let p = &ev.payload;
        let kind = match ev.kind.as_str() {
            kinds::PROMPT_QUEUED => {
                queued.insert(str_of(p, "uuid"), items.len());
                Kind::Prompt(Prompt::Queued)
            }
            kinds::USER_PROMPT => {
                // It appears where Claude picked it up.
                if let Some(i) = queued.remove(str_of(p, "uuid")) {
                    items[i].seq = -1;
                }
                Kind::Prompt(Prompt::Seen)
            }
            kinds::ASSISTANT_MESSAGE => Kind::Text,
            kinds::THINKING => Kind::Thinking,
            kinds::TOOL_USE => {
                tools.insert(str_of(p, "id"), items.len());
                Kind::Tool { result: None, children: Vec::new() }
            }
            kinds::TOOL_RESULT => {
                if let Some(&i) = tools.get(str_of(p, "tool_use_id")) {
                    if let Kind::Tool { result, .. } = &mut items[i].kind {
                        *result = Some(ev.clone());
                        items[i].rev = ev.seq;
                    }
                }
                // Otherwise the call is on an older page, or it was a question,
                // whose answer is shown already.
                continue;
            }
            kinds::PERMISSION_REQUEST | kinds::USER_QUESTION => {
                requests.insert(str_of(p, "request_id"), items.len());
                Kind::Request(Answered::Open)
            }
            kinds::PERMISSION_DECISION => {
                if let Some(i) = requests.remove(str_of(p, "request_id")) {
                    let void = str_of(p, "behavior") == "cancelled";
                    items[i].kind = Kind::Request(if void { Answered::Void } else { Answered::Decided(ev.clone()) });
                    items[i].rev = ev.seq;
                }
                continue;
            }
            kinds::TURN_END => Kind::TurnEnd,
            other => {
                let ends_process = matches!(other, kinds::CC_STOPPED | kinds::CC_RECOVERED | kinds::CLEARED | kinds::CC_EXITED);
                if ends_process || matches!(other, kinds::STOP | kinds::TURN_INTERRUPTED) {
                    for (_, i) in requests.drain() {
                        items[i].kind = Kind::Request(Answered::Void);
                        items[i].rev = ev.seq;
                    }
                }
                // `cc_recovered` is the new process, which gets the prompts
                // queued just before it.
                if ends_process && other != kinds::CC_RECOVERED || other == kinds::TURN_INTERRUPTED {
                    for (_, i) in queued.drain() {
                        items[i].kind = Kind::Prompt(Prompt::Lost);
                        items[i].rev = ev.seq;
                    }
                }
                match notice(other, p) {
                    Some((tone, text)) => Kind::Notice(tone, text),
                    None => continue,
                }
            }
        };
        let belongs_to = p.get("parent_tool_use_id").and_then(Value::as_str).and_then(|id| tools.get(id)).copied();
        parent.push(belongs_to);
        items.push(Item { seq: ev.seq, rev: ev.seq, ev: ev.clone(), kind });
    }

    // Children come after their parent, so going backwards every item is
    // complete when it is moved.
    let mut slots: Vec<Option<Item>> = items.into_iter().map(Some).collect();
    let mut out = Vec::new();
    for i in (0..slots.len()).rev() {
        let Some(mut item) = slots[i].take().filter(|i| i.seq >= 0) else { continue };
        if let Kind::Tool { children, .. } = &mut item.kind {
            children.reverse();
        }
        match parent[i].and_then(|p| slots[p].as_mut()) {
            Some(Item { rev, kind: Kind::Tool { children, .. }, .. }) => {
                *rev = (*rev).max(item.rev);
                children.push(item);
            }
            _ => out.push(item),
        }
    }
    out.reverse();
    out
}

fn notice(kind: &str, p: &Value) -> Option<(Tone, String)> {
    use Tone::*;
    let s = |k: &str| str_of(p, k);
    let or = |k: &str, default: &str| Some(s(k)).filter(|t| !t.is_empty()).unwrap_or(default).to_string();
    Some(match kind {
        kinds::CC_STARTED => (Quiet, format!("Session started in {}", s("cwd"))),
        kinds::CC_RECOVERED => (Quiet, "Conversation resumed".into()),
        kinds::CC_STOPPED => match p.get("exit_code").and_then(Value::as_i64) {
            Some(0) | None => return None,
            Some(c) => (Warn, format!("Claude Code exited with code {c}. {}", s("stderr")).trim().to_string()),
        },
        kinds::CC_EXITED => (Quiet, "Session ended".into()),
        kinds::CLEARED => (Quiet, "Context cleared. Claude no longer knows what is above.".into()),
        kinds::SETTINGS_CHANGED => match (s("model"), s("permission_mode")) {
            ("", "") => return None,
            ("", mode) => (Quiet, format!("Permission mode is now “{}”", mode_name(mode))),
            (model, _) => (Quiet, format!("Model is now {model}")),
        },
        kinds::TURN_START => (Quiet, format!("Claude continues by itself: {}", or("reason", "a background task finished"))),
        kinds::STOP if p.get("is_error").and_then(Value::as_bool) == Some(true) => (Bad, format!("The turn failed: {}", or("error", "unknown error"))),
        kinds::INTERRUPTED => (Quiet, "Interrupted".into()),
        kinds::TURN_INTERRUPTED => (Warn, format!("This turn was cut off: {}. Send a message to go on.", or("reason", "Claude Code stopped"))),
        kinds::PERMISSION_DENIED => (Warn, format!("Claude Code refused {}. {}", or("tool", "a tool"), s("message")).trim().to_string()),
        // Claude Code's own sentence about a command says it all.
        kinds::TASK_NOTIFICATION if s("summary").starts_with("Background ") => (Quiet, s("summary").into()),
        kinds::TASK_NOTIFICATION => (Quiet, format!("Background task {}: {}", or("status", "finished"), or("summary", "no summary"))),
        kinds::COMPACTED => (Quiet, "Conversation compacted to make room".into()),
        kinds::RATE_LIMIT => match s("status") {
            "allowed" => (Quiet, "Usage is back within its limit".into()),
            "allowed_warning" => (Warn, "Close to the usage limit".into()),
            _ => (Bad, "Usage limit reached".into()),
        },
        kinds::AUTOPILOT_ROUND => {
            let a = &p["autopilot"];
            (Quiet, format!("Autopilot: {} of {} rounds done", a["rounds"], a["max_rounds"]))
        }
        kinds::AUTOPILOT_DONE => {
            let why = match s("reason") {
                "done_marker" => "Claude says it is done",
                "max_rounds" => "all rounds are used",
                "max_hours" => "the time is up",
                "interrupted" => "interrupted",
                "errors" => "too many failed turns",
                other => other,
            };
            (Quiet, format!("Autopilot finished after {} rounds: {why}", p["rounds"]))
        }
        _ => return None,
    })
}

/// Open permission requests and questions, oldest first.
pub fn open_requests(items: &[Item]) -> Vec<Item> {
    items.iter().filter(|i| i.kind == Kind::Request(Answered::Open)).cloned().collect()
}

/// `(done, of)` of the latest autopilot run, while it is running.
pub fn autopilot_rounds(events: &Events) -> Option<(i64, i64)> {
    let last = events.values().rev().find(|e| matches!(e.kind.as_str(), kinds::AUTOPILOT_ROUND | kinds::AUTOPILOT_DONE))?;
    let a = &last.payload["autopilot"];
    (last.kind == kinds::AUTOPILOT_ROUND).then(|| Some((a["rounds"].as_i64()?, a["max_rounds"].as_i64()?)))?
}

/// One line that says what a tool call does.
pub fn tool_summary(name: &str, input: &Value, cwd: &str) -> String {
    let first = |keys: &[&str]| keys.iter().map(|k| str_of(input, k)).find(|s| !s.is_empty()).unwrap_or_default().to_string();
    let text = match name {
        "Bash" => first(&["description", "command"]),
        "Read" | "Edit" | "Write" | "NotebookEdit" => {
            let path = first(&["file_path", "notebook_path"]);
            path.strip_prefix(cwd).and_then(|p| p.strip_prefix('/')).map(str::to_string).unwrap_or(path)
        }
        "Grep" | "Glob" => first(&["pattern"]),
        "Task" | "Agent" => first(&["description", "prompt"]),
        _ => first(&["description", "query", "url", "file_path", "path", "command", "prompt", "subject", "skill"]),
    };
    let text = if text.is_empty() {
        input.as_object().into_iter().flatten().find_map(|(_, v)| v.as_str()).unwrap_or_default().to_string()
    } else {
        text
    };
    let line = text.lines().next().unwrap_or_default();
    match line.char_indices().nth(160) {
        Some((i, _)) => format!("{}…", &line[..i]),
        None => line.to_string(),
    }
}

/// What a tool call or permission request shows when opened.
#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    Code(String),
    /// Removed and added lines.
    Diff { path: String, old: String, new: String },
    Markdown(String),
}

pub fn tool_body(name: &str, input: &Value) -> Body {
    match name {
        "Bash" if input.get("command").is_some() => Body::Code(str_of(input, "command").into()),
        "Edit" => Body::Diff { path: str_of(input, "file_path").into(), old: str_of(input, "old_string").into(), new: str_of(input, "new_string").into() },
        "Write" => Body::Diff { path: str_of(input, "file_path").into(), old: String::new(), new: str_of(input, "content").into() },
        "ExitPlanMode" if input.get("plan").is_some() => Body::Markdown(str_of(input, "plan").into()),
        "Task" | "Agent" if input.get("prompt").is_some() => Body::Markdown(str_of(input, "prompt").into()),
        _ => Body::Code(serde_json::to_string_pretty(input).unwrap_or_default()),
    }
}

/// The id of a picture po-k kept, if this block is one.
pub fn picture_id(block: &Value) -> Option<&str> {
    block.get("image_id").and_then(Value::as_str).filter(|id| str_of(block, "type") == "image" && pok_proto::is_image_id(id))
}

/// The pictures in a tool result, see `GET /sessions/{id}/images/{image_id}`.
pub fn pictures(content: &Value) -> Vec<String> {
    content.as_array().into_iter().flatten().filter_map(picture_id).map(str::to_string).collect()
}

/// The text of a tool result: a string, or a list of content blocks. Pictures
/// that are shown as such are not in it.
pub fn result_text(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(blocks) => blocks
            .iter()
            .filter(|b| picture_id(b).is_none())
            .map(|b| match str_of(b, "type") {
                "text" => str_of(b, "text").to_string(),
                "" => b.to_string(),
                other => format!("[{other}]"),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Null => String::new(),
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

/// Permission modes as a person would say them.
pub fn mode_name(mode: &str) -> &str {
    match mode {
        "default" => "Ask before changes",
        "acceptEdits" => "Accept edits",
        "plan" => "Plan only",
        "bypassPermissions" => "Allow everything",
        "dontAsk" => "Deny instead of asking",
        "auto" => "Auto",
        "manual" => "Ask for everything",
        other => other,
    }
}

/// What "don't ask again" would change, in words. `None` when Claude Code
/// suggested nothing.
pub fn describe_suggestions(suggestions: &Value) -> Option<String> {
    let parts: Vec<String> = suggestions
        .as_array()?
        .iter()
        .map(|s| {
            let scope = match str_of(s, "destination") {
                "session" => "for this session",
                "localSettings" | "projectSettings" => "in this project",
                "userSettings" => "everywhere on this box",
                _ => "from now on",
            };
            match str_of(s, "type") {
                "setMode" => format!("permission mode “{}” {scope}", mode_name(str_of(s, "mode"))),
                "addDirectories" => {
                    let dirs: Vec<&str> = s["directories"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
                    format!("allow access to {} {scope}", dirs.join(", "))
                }
                _ => {
                    let rules: Vec<String> = s["rules"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|r| match str_of(r, "ruleContent") {
                            "" => str_of(r, "toolName").to_string(),
                            c => format!("{}({c})", str_of(r, "toolName")),
                        })
                        .collect();
                    format!("always allow {} {scope}", rules.join(", "))
                }
            }
        })
        .collect();
    (!parts.is_empty()).then(|| parts.join("; "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn events(list: &[(&str, Value)]) -> Events {
        list.iter()
            .enumerate()
            .map(|(i, (kind, payload))| {
                let seq = i as i64 + 1;
                (seq, Arc::new(Event { seq, ts: String::new(), kind: kind.to_string(), payload: payload.clone() }))
            })
            .collect()
    }

    #[test]
    fn a_queued_prompt_moves_to_where_claude_picked_it_up() {
        let mut list = vec![
            ("prompt_queued", json!({ "uuid": "a", "text": "one" })),
            ("user_prompt", json!({ "uuid": "a", "text": "one" })),
            ("prompt_queued", json!({ "uuid": "b", "text": "two" })),
            ("assistant_message", json!({ "text": "answer to one" })),
        ];
        let shape = |items: &[Item]| items.iter().map(|i| (i.seq, i.kind.clone())).collect::<Vec<_>>();
        let items = build(&events(&list));
        assert_eq!(shape(&items), [(2, Kind::Prompt(Prompt::Seen)), (3, Kind::Prompt(Prompt::Queued)), (4, Kind::Text)]);
        list.push(("user_prompt", json!({ "uuid": "b", "text": "two" })));
        assert_eq!(shape(&build(&events(&list))), [(2, Kind::Prompt(Prompt::Seen)), (4, Kind::Text), (5, Kind::Prompt(Prompt::Seen))]);
        list.truncate(4);
        // A resume starts a new process, which then gets the prompt.
        list.push(("cc_recovered", json!({})));
        assert_eq!(build(&events(&list))[1].kind, Kind::Prompt(Prompt::Queued));
        list.push(("turn_interrupted", json!({})));
        assert_eq!(build(&events(&list))[1].kind, Kind::Prompt(Prompt::Lost));
    }

    #[test]
    fn results_and_subagent_steps_go_into_their_tool_call() {
        let items = build(&events(&[
            ("tool_use", json!({ "id": "t1", "name": "Agent", "input": {} })),
            ("tool_use", json!({ "id": "t2", "name": "Bash", "input": {}, "parent_tool_use_id": "t1" })),
            ("tool_result", json!({ "tool_use_id": "t2", "content": "x", "parent_tool_use_id": "t1" })),
            ("assistant_message", json!({ "text": "sub", "parent_tool_use_id": "t1" })),
            ("assistant_message", json!({ "text": "main" })),
            ("tool_result", json!({ "tool_use_id": "t1", "content": "done" })),
            ("tool_result", json!({ "tool_use_id": "older", "content": "?" })),
        ]));
        assert_eq!(items.len(), 2);
        assert_eq!((items[0].seq, items[0].rev), (1, 6));
        let Kind::Tool { result, children } = &items[0].kind else { panic!() };
        assert_eq!(result.as_ref().unwrap().payload["content"], "done");
        assert_eq!(children.iter().map(|c| c.seq).collect::<Vec<_>>(), [2, 4]);
        let Kind::Tool { result, .. } = &children[0].kind else { panic!() };
        assert_eq!(result.as_ref().unwrap().payload["content"], "x");
    }

    #[test]
    fn requests_are_open_until_decided_or_void() {
        let mut list = vec![
            ("permission_request", json!({ "request_id": "a" })),
            ("user_question", json!({ "request_id": "b" })),
        ];
        assert_eq!(open_requests(&build(&events(&list))).len(), 2);
        list.push(("permission_decision", json!({ "request_id": "a", "behavior": "allow" })));
        let items = build(&events(&list));
        assert_eq!(open_requests(&items).iter().map(|i| i.seq).collect::<Vec<_>>(), [2]);
        assert!(matches!(&items[0].kind, Kind::Request(Answered::Decided(d)) if d.seq == 3));
        list.push(("cc_stopped", json!({ "exit_code": 143, "stderr": "" })));
        assert!(open_requests(&build(&events(&list))).is_empty());
    }

    #[test]
    fn notices_say_what_happened_and_stay_silent_otherwise() {
        let items = build(&events(&[
            ("cc_init", json!({})),
            ("stop", json!({ "last_assistant_message": "fine" })),
            ("stop", json!({ "is_error": true, "error": "API Error: 529" })),
            ("autopilot_round", json!({ "autopilot": { "rounds": 2, "max_rounds": 24 } })),
        ]));
        let texts: Vec<_> = items.iter().map(|i| match &i.kind { Kind::Notice(t, s) => (*t, s.as_str()), _ => panic!() }).collect();
        assert_eq!(texts, [(Tone::Bad, "The turn failed: API Error: 529"), (Tone::Quiet, "Autopilot: 2 of 24 rounds done")]);
    }

    #[test]
    fn autopilot_progress_ends_with_the_run() {
        let mut list = vec![("autopilot_round", json!({ "autopilot": { "rounds": 2, "max_rounds": 24 } }))];
        assert_eq!(autopilot_rounds(&events(&list)), Some((2, 24)));
        list.push(("autopilot_done", json!({ "rounds": 3, "reason": "done_marker" })));
        assert_eq!(autopilot_rounds(&events(&list)), None);
    }

    #[test]
    fn tool_calls_in_one_line() {
        assert_eq!(tool_summary("Read", &json!({ "file_path": "/w/src/a.rs" }), "/w"), "src/a.rs");
        assert_eq!(tool_summary("Read", &json!({ "file_path": "/work/a.rs" }), "/w"), "/work/a.rs");
        assert_eq!(tool_summary("Bash", &json!({ "command": "ls\npwd" }), "/w"), "ls");
        assert_eq!(tool_summary("mcp__x__y", &json!({ "n": 1, "what": "é".repeat(200) }), "/w").chars().count(), 161);
        assert_eq!(result_text(&json!([{ "type": "text", "text": "a" }, { "type": "image" }])), "a\n[image]");
    }

    #[test]
    fn kept_pictures_are_shown_and_not_named() {
        let id = "c".repeat(64);
        let content = json!([
            { "type": "text", "text": "a screenshot" },
            { "type": "image", "media_type": "image/png", "image_id": id, "bytes": 10 },
            { "type": "image", "omitted": true, "media_type": "image/png" },
            { "type": "image", "image_id": "../../ui/logout" },
        ]);
        assert_eq!(pictures(&content), [id]);
        assert_eq!(result_text(&content), "a screenshot\n[image]\n[image]");
        assert!(pictures(&json!("text")).is_empty());
    }

    #[test]
    fn suggestions_in_words() {
        let s = json!([
            { "type": "addRules", "behavior": "allow", "destination": "localSettings", "rules": [{ "toolName": "Bash", "ruleContent": "npm test:*" }] },
            { "type": "setMode", "mode": "acceptEdits", "destination": "session" },
        ]);
        assert_eq!(describe_suggestions(&s).unwrap(), "always allow Bash(npm test:*) in this project; permission mode “Accept edits” for this session");
        assert_eq!(describe_suggestions(&json!([])), None);
        assert_eq!(describe_suggestions(&Value::Null), None);
    }
}
