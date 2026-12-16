//! Why a session is not working at the moment. Dashboards and the server's
//! push notifications say the same thing about the same event, so the rule
//! lives here.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{kinds, Event, SessionView, Status};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// Claude is done with the turn.
    Finished,
    /// The turn ended with an error, e.g. of the API.
    Failed,
    /// Somebody interrupted it.
    Interrupted,
    /// Claude asks to use a tool.
    Permission,
    /// Claude asks a question.
    Question,
    /// The process went away in the middle of the turn.
    CutOff,
    /// The session is over.
    Ended,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stopped {
    pub reason: Reason,
    /// One line: the question, the error, the start of Claude's answer.
    /// Empty when there is nothing to add.
    #[serde(default)]
    pub text: String,
}

impl Stopped {
    /// Does this event stop a session (or may it, once others are out of the
    /// way)? Events that do not are `None`.
    pub fn by(e: &Event) -> Option<Stopped> {
        let s = |k: &str| e.payload.get(k).and_then(Value::as_str).unwrap_or_default();
        let is = |k: &str| e.payload.get(k).and_then(Value::as_bool) == Some(true);
        let (reason, text) = match e.kind.as_str() {
            kinds::STOP if is("is_error") => (Reason::Failed, s("error")),
            kinds::STOP if is("interrupted") => (Reason::Interrupted, ""),
            kinds::STOP => (Reason::Finished, s("last_assistant_message")),
            kinds::TURN_INTERRUPTED => (Reason::CutOff, s("reason")),
            kinds::PERMISSION_REQUEST => (Reason::Permission, s("tool")),
            kinds::USER_QUESTION => {
                let first = e.payload.pointer("/questions/0/question").and_then(Value::as_str);
                (Reason::Question, first.unwrap_or_default())
            }
            kinds::CC_EXITED => (Reason::Ended, ""),
            _ => return None,
        };
        Some(Stopped { reason, text: one_line(text, 200) })
    }

    /// `api has a question`
    pub fn headline(&self, name: &str) -> String {
        match self.reason {
            Reason::Finished => format!("{name} is done"),
            Reason::Failed => format!("{name} failed"),
            Reason::Interrupted => format!("{name} was interrupted"),
            Reason::Permission => format!("{name} needs a permission"),
            Reason::Question => format!("{name} has a question"),
            Reason::CutOff => format!("{name} was cut off"),
            Reason::Ended => format!("{name} has ended"),
        }
    }
}

impl SessionView {
    /// Has the session stopped since it looked like `before`? What to notify
    /// people about; `None` when there is nothing new to say.
    pub fn stopped_since(&self, before: &SessionView) -> Option<&Stopped> {
        let news = match (before.status, self.status) {
            (Status::Ended, _) => false,
            (_, Status::Ended) => true,
            // Answering the newer of two requests moves the boundary back.
            _ => self.boundary_cursor > before.boundary_cursor,
        };
        self.stopped.as_ref().filter(|_| news)
    }
}

/// The first line with something in it, cut to `max` characters.
pub fn one_line(text: &str, max: usize) -> String {
    let line = text.lines().map(str::trim).find(|l| !l.is_empty()).unwrap_or_default();
    match line.char_indices().nth(max) {
        Some((i, _)) => format!("{}…", &line[..i]),
        None => line.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn by(kind: &str, payload: Value) -> Option<(Reason, String)> {
        Stopped::by(&Event { seq: 1, ts: String::new(), kind: kind.into(), payload }).map(|s| (s.reason, s.text))
    }

    #[test]
    fn every_way_to_stop_has_a_reason() {
        assert_eq!(by("stop", json!({ "last_assistant_message": "\n\nDone.\nDetails" })), Some((Reason::Finished, "Done.".into())));
        assert_eq!(by("stop", json!({ "is_error": true, "error": "529 Overloaded" })), Some((Reason::Failed, "529 Overloaded".into())));
        assert_eq!(by("stop", json!({ "interrupted": true })), Some((Reason::Interrupted, "".into())));
        assert_eq!(by("turn_interrupted", json!({ "reason": "exit code 7" })), Some((Reason::CutOff, "exit code 7".into())));
        assert_eq!(by("permission_request", json!({ "tool": "Bash" })), Some((Reason::Permission, "Bash".into())));
        assert_eq!(by("user_question", json!({ "questions": [{ "question": "Tea?" }] })), Some((Reason::Question, "Tea?".into())));
        assert_eq!(by("cc_exited", json!({})), Some((Reason::Ended, "".into())));
        for working in ["prompt_queued", "turn_end", "autopilot_round", "permission_decision", "cc_stopped"] {
            assert_eq!(by(working, json!({})), None, "{working}");
        }
    }

    #[test]
    fn only_a_newer_boundary_is_news() {
        let at = |status, boundary_cursor, reason: Option<Reason>| SessionView {
            host: "box".into(),
            status,
            since: None,
            stopped: reason.map(|reason| Stopped { reason, text: String::new() }),
            boundary_cursor,
            cursor: 9,
            cost_usd: 0.0,
            info: Default::default(),
        };
        let news = |a: &SessionView, b: &SessionView| b.stopped_since(a).map(|s| s.reason);
        let working = at(Status::Working, 1, None);
        let asks = at(Status::AwaitingInput, 4, Some(Reason::Question));
        let idle = at(Status::Idle, 6, Some(Reason::Finished));
        assert_eq!(news(&working, &asks), Some(Reason::Question));
        assert_eq!(news(&asks, &at(Status::AwaitingInput, 3, Some(Reason::Permission))), None, "an older request is still open");
        assert_eq!(news(&asks, &working), None);
        assert_eq!(news(&idle, &idle), None);
        assert_eq!(news(&idle, &at(Status::Idle, 9, Some(Reason::Failed))), Some(Reason::Failed), "a whole turn passed unseen");
        let ended = at(Status::Ended, 0, Some(Reason::Ended));
        assert_eq!(news(&idle, &ended), Some(Reason::Ended), "a lost session has no boundary");
        assert_eq!(news(&ended, &idle), None);
        assert_eq!(news(&at(Status::Idle, 0, None), &at(Status::Idle, 0, None)), None);
    }

    #[test]
    fn lines_are_cut_between_characters() {
        assert_eq!(one_line("  ééé\nb", 2), "éé…");
        assert_eq!(one_line("", 5), "");
    }
}
