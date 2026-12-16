//! A session's status is a fold over its event log.
//!
//! Earlier versions derived it from the latest `seq` of each event kind, which
//! cannot tell two parallel permission requests from one: answering either
//! looked like answering both. Folding in order keeps the set of open requests.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

use crate::kinds;

/// Coarse session status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Claude is working on a turn.
    Working,
    /// Somebody has to answer a permission request or question, or say how to
    /// continue after an interrupted turn.
    AwaitingInput,
    /// Ready for a prompt.
    Idle,
    /// The session was deleted.
    Ended,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Working => "working",
            Status::AwaitingInput => "awaiting_input",
            Status::Idle => "idle",
            Status::Ended => "ended",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct StatusFold {
    ended: Option<i64>,
    /// Latest event that (re)opened a turn; cleared when the turn stops.
    working: Option<i64>,
    stop: Option<i64>,
    attention: Option<i64>,
    /// Open permission requests and questions: request id → seq.
    pending: BTreeMap<String, i64>,
}

impl StatusFold {
    /// Feed the next event. Kinds outside [`kinds::STATUS_KINDS`] are ignored.
    pub fn apply(&mut self, seq: i64, kind: &str, payload: &Value) {
        let request_id = || payload.get("request_id").and_then(Value::as_str).unwrap_or_default().to_string();
        match kind {
            kinds::PROMPT_QUEUED | kinds::USER_PROMPT | kinds::TURN_START => {
                self.working = Some(seq);
                self.attention = None;
            }
            kinds::STOP => {
                self.stop = Some(seq);
                self.working = None;
                self.attention = None;
                self.pending.clear();
            }
            kinds::TURN_INTERRUPTED => {
                self.attention = Some(seq);
                self.working = None;
                self.pending.clear();
            }
            kinds::PERMISSION_REQUEST | kinds::USER_QUESTION => {
                self.pending.insert(request_id(), seq);
            }
            kinds::PERMISSION_DECISION => {
                self.pending.remove(&request_id());
            }
            // A new or stopped process has forgotten what it asked.
            kinds::CC_STOPPED | kinds::CC_RECOVERED | kinds::CLEARED => self.pending.clear(),
            kinds::CC_EXITED => self.ended = Some(seq),
            _ => {}
        }
    }

    /// The status and the `seq` of the event that decides it (`None` for a
    /// session nothing has happened in yet).
    pub fn status(&self) -> (Status, Option<i64>) {
        if self.ended.is_some() {
            return (Status::Ended, self.ended);
        }
        if let Some(seq) = self.pending.values().max() {
            return (Status::AwaitingInput, Some(*seq));
        }
        if self.attention.is_some() {
            return (Status::AwaitingInput, self.attention);
        }
        if self.working.is_some() {
            return (Status::Working, self.working);
        }
        (Status::Idle, self.stop)
    }

    /// Does the event `seq` decide the status, or will it once newer ones are
    /// out of the way?
    pub fn may_decide(&self, seq: i64) -> bool {
        [self.ended, self.attention, self.stop].contains(&Some(seq)) || self.pending.values().any(|s| *s == seq)
    }

    pub fn is_pending(&self, request_id: &str) -> bool {
        self.pending.contains_key(request_id)
    }

    /// Ids of the open permission requests and questions.
    pub fn open_requests(&self) -> Vec<String> {
        self.pending.keys().cloned().collect()
    }

    /// Is a turn running, possibly waiting for an answer?
    pub fn in_turn(&self) -> bool {
        self.ended.is_none() && self.attention.is_none() && (self.working.is_some() || !self.pending.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fold(events: &[(i64, &str)]) -> (Status, Option<i64>) {
        let mut f = StatusFold::default();
        for (seq, kind) in events {
            f.apply(*seq, kind, &json!({ "request_id": "r" }));
        }
        f.status()
    }

    #[test]
    fn fresh_session_is_idle() {
        assert_eq!(fold(&[]), (Status::Idle, None));
        assert_eq!(fold(&[(1, "cc_started"), (2, "cc_init")]), (Status::Idle, None));
    }

    #[test]
    fn a_turn_is_working_until_stop() {
        assert_eq!(fold(&[(1, "prompt_queued")]), (Status::Working, Some(1)));
        assert_eq!(fold(&[(1, "prompt_queued"), (2, "user_prompt"), (3, "tool_use")]), (Status::Working, Some(2)));
        // A turn's result does not idle the session; only `stop` does.
        assert_eq!(fold(&[(2, "user_prompt"), (4, "turn_end")]), (Status::Working, Some(2)));
        assert_eq!(fold(&[(2, "user_prompt"), (4, "turn_end"), (5, "stop")]), (Status::Idle, Some(5)));
        assert_eq!(fold(&[(5, "stop"), (6, "turn_start")]), (Status::Working, Some(6)));
    }

    #[test]
    fn late_transcript_after_stop_stays_idle() {
        assert_eq!(fold(&[(1, "user_prompt"), (2, "stop"), (3, "assistant_message")]), (Status::Idle, Some(2)));
    }

    #[test]
    fn requests_await_input_until_decided() {
        assert_eq!(fold(&[(1, "user_prompt"), (2, "permission_request")]), (Status::AwaitingInput, Some(2)));
        assert_eq!(fold(&[(1, "user_prompt"), (2, "user_question")]), (Status::AwaitingInput, Some(2)));
        assert_eq!(
            fold(&[(1, "user_prompt"), (2, "permission_request"), (3, "permission_decision")]),
            (Status::Working, Some(1))
        );
        // A turn that stops takes its open requests with it.
        assert_eq!(fold(&[(2, "permission_request"), (3, "stop")]), (Status::Idle, Some(3)));
    }

    #[test]
    fn answering_one_of_two_parallel_requests_leaves_the_other_open() {
        let mut f = StatusFold::default();
        f.apply(1, "user_prompt", &json!({}));
        f.apply(2, "permission_request", &json!({ "request_id": "a" }));
        f.apply(3, "permission_request", &json!({ "request_id": "b" }));
        f.apply(4, "permission_decision", &json!({ "request_id": "b" }));
        assert_eq!(f.status(), (Status::AwaitingInput, Some(2)));
        assert!(f.is_pending("a") && !f.is_pending("b"));
        f.apply(5, "permission_decision", &json!({ "request_id": "a" }));
        assert_eq!(f.status(), (Status::Working, Some(1)));
    }

    #[test]
    fn an_interrupted_turn_needs_attention_until_the_next_prompt() {
        assert_eq!(fold(&[(1, "user_prompt"), (2, "turn_interrupted")]), (Status::AwaitingInput, Some(2)));
        assert_eq!(fold(&[(2, "turn_interrupted"), (3, "prompt_queued")]), (Status::Working, Some(3)));
    }

    #[test]
    fn a_stopped_process_voids_its_requests() {
        assert_eq!(fold(&[(1, "user_prompt"), (2, "permission_request"), (3, "cc_stopped")]), (Status::Working, Some(1)));
        let mut f = StatusFold::default();
        f.apply(1, "user_prompt", &json!({}));
        assert!(f.in_turn());
        f.apply(2, "turn_interrupted", &json!({}));
        assert!(!f.in_turn());
    }

    #[test]
    fn ended_wins() {
        assert_eq!(fold(&[(1, "permission_request"), (2, "cc_exited")]), (Status::Ended, Some(2)));
    }

    #[test]
    fn survives_serialisation() {
        let mut f = StatusFold::default();
        f.apply(1, "user_prompt", &json!({}));
        f.apply(2, "permission_request", &json!({ "request_id": "a" }));
        let back: StatusFold = serde_json::from_str(&serde_json::to_string(&f).unwrap()).unwrap();
        assert_eq!(back, f);
        assert_eq!(serde_json::from_str::<StatusFold>("{}").unwrap(), StatusFold::default());
    }
}
