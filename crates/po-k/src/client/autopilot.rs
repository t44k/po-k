//! Autopilot: multi-round autonomy for one session.
//!
//! Claude works in turns: it answers a prompt, then waits. A task that must
//! run for hours needs someone to send "next round" after every turn.
//! Autopilot is that someone: when Claude goes idle in a session created with
//! `autopilot`, the client decides whether the run is over — done marker in
//! the final message, round budget, time budget, interrupted, failing — and
//! otherwise sends the next round's prompt after a short pause.
//!
//! A continued round is recorded as `autopilot_round` instead of `stop`, so
//! the session keeps reading as `working` and nobody is paged once per round.
//! The end of the run is an `autopilot_done` event followed by a normal `stop`.

use pok_proto::{AutopilotConfig, DEFAULT_CONTINUE_PROMPT};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::stream::TurnSummary;

/// Failed turns in a row that end a run.
const MAX_ERRORS: u32 = 3;

/// Progress of a run; persisted with the session.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AutopilotRun {
    /// Epoch seconds of the first prompt; `None` before it.
    pub started: Option<u64>,
    pub rounds_done: u32,
    pub errors: u32,
    pub done: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
    /// Send `prompt` after `pause_secs`; it starts round `round` (1-based).
    Continue { round: u32, prompt: String, pause_secs: u64 },
    Done { reason: &'static str },
}

impl AutopilotRun {
    pub fn active(&self) -> bool {
        self.started.is_some() && !self.done
    }

    pub fn prompt_sent(&mut self, now: u64) {
        self.started.get_or_insert(now);
    }

    fn elapsed(&self, now: u64) -> f64 {
        now.saturating_sub(self.started.unwrap_or(now)) as f64
    }

    /// Claude went idle: count the round and decide how to go on.
    pub fn on_idle(&mut self, cfg: &AutopilotConfig, turn: &TurnSummary, now: u64) -> Decision {
        self.rounds_done += 1;
        self.errors = if turn.is_error { self.errors + 1 } else { 0 };
        let elapsed = self.elapsed(now);
        let reason = if turn.aborted {
            Some("interrupted")
        } else if turn.last_message.as_deref().is_some_and(|m| m.contains(cfg.done_marker.trim())) {
            Some("done_marker")
        } else if self.errors >= MAX_ERRORS {
            Some("errors")
        } else if self.rounds_done >= cfg.max_rounds {
            Some("max_rounds")
        } else if elapsed >= cfg.max_hours * 3600.0 {
            Some("max_hours")
        } else {
            None
        };
        if let Some(reason) = reason {
            self.done = true;
            return Decision::Done { reason };
        }
        // Back off when the API fails: 1, 2 minutes.
        let pause_secs = cfg.pause_secs.max(u64::from(self.errors) * 60);
        Decision::Continue { round: self.rounds_done + 1, prompt: self.prompt(cfg, now), pause_secs }
    }

    /// The prompt for the round after the ones done so far.
    pub fn prompt(&self, cfg: &AutopilotConfig, now: u64) -> String {
        cfg.continue_prompt
            .as_deref()
            .unwrap_or(DEFAULT_CONTINUE_PROMPT)
            .replace("{round}", &(self.rounds_done + 1).to_string())
            .replace("{max_rounds}", &cfg.max_rounds.to_string())
            .replace("{elapsed_hours}", &format!("{:.1}", self.elapsed(now) / 3600.0))
            .replace("{max_hours}", &format!("{:.1}", cfg.max_hours))
            .replace("{done_marker}", cfg.done_marker.trim())
    }

    pub fn summary(&self, cfg: &AutopilotConfig, now: u64) -> Value {
        json!({
            "done": self.done,
            "rounds": self.rounds_done,
            "max_rounds": cfg.max_rounds,
            "elapsed_secs": self.elapsed(now),
            "max_hours": cfg.max_hours,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(text: &str) -> TurnSummary {
        TurnSummary { last_message: Some(text.into()), ..Default::default() }
    }

    fn run() -> AutopilotRun {
        AutopilotRun { started: Some(1000), ..Default::default() }
    }

    #[test]
    fn continues_until_the_round_budget_is_spent() {
        let cfg = AutopilotConfig { max_rounds: 2, ..Default::default() };
        let mut r = run();
        let Decision::Continue { round, prompt, pause_secs } = r.on_idle(&cfg, &said("more to do"), 1000 + 5400) else { panic!() };
        assert_eq!((round, pause_secs), (2, 5));
        assert!(prompt.starts_with("Round 2 of 2 (1.5 h of 8.0 h used)"), "{prompt}");
        assert!(prompt.contains("RESEARCH COMPLETE") && !prompt.contains('{'), "{prompt}");
        assert_eq!(r.on_idle(&cfg, &said("more"), 2000), Decision::Done { reason: "max_rounds" });
        assert!(!r.active());
    }

    #[test]
    fn stops_for_the_marker_the_clock_and_the_user() {
        let cfg = AutopilotConfig::default();
        assert_eq!(run().on_idle(&cfg, &said("all good\nRESEARCH COMPLETE"), 1001), Decision::Done { reason: "done_marker" });
        assert_eq!(run().on_idle(&cfg, &said("x"), 1000 + 8 * 3600), Decision::Done { reason: "max_hours" });
        let aborted = TurnSummary { aborted: true, ..Default::default() };
        assert_eq!(run().on_idle(&cfg, &aborted, 1001), Decision::Done { reason: "interrupted" });
    }

    #[test]
    fn repeated_failures_back_off_and_end_the_run() {
        let cfg = AutopilotConfig::default();
        let failed = TurnSummary { is_error: true, error: Some("overloaded".into()), ..Default::default() };
        let mut r = run();
        assert!(matches!(r.on_idle(&cfg, &failed, 1001), Decision::Continue { pause_secs: 60, .. }));
        assert!(matches!(r.on_idle(&cfg, &failed, 1001), Decision::Continue { pause_secs: 120, .. }));
        assert!(matches!(r.clone().on_idle(&cfg, &said("ok"), 1001), Decision::Continue { pause_secs: 5, .. }));
        assert_eq!(r.on_idle(&cfg, &failed, 1001), Decision::Done { reason: "errors" });
    }
}
