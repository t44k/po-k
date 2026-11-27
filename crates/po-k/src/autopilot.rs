//! Autopilot: multi-round autonomy for one session.
//!
//! CC works in turns: it answers a prompt, then stops at its `❯` prompt and
//! waits. A research task that must run for hours therefore needs someone to
//! type "next round" after every turn. Autopilot is that someone: when the
//! `stop` hook lands for a session created with `autopilot`, po-k decides
//! whether the run is over — done marker in CC's final message, round budget,
//! or time budget — and otherwise types the next round's prompt itself.
//!
//! Status semantics: a continued round boundary is recorded as
//! `autopilot_round` instead of `stop`, so `derive_status` keeps reporting
//! `working` and the hub does not page the orchestrator once per round. The
//! final boundary is a normal `stop` (its payload carries `autopilot` with the
//! reason) preceded by an `autopilot_done` event — one `finished` for the run.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

use crate::events_store;
use crate::state::AppState;

pub const DEFAULT_MAX_ROUNDS: u32 = 24;
pub const DEFAULT_MAX_HOURS: f64 = 8.0;
pub const DEFAULT_PAUSE_SECS: u64 = 5;
pub const DEFAULT_DONE_MARKER: &str = "RESEARCH COMPLETE";
/// Typed at the start of every round after the first. Placeholders are
/// substituted by [`render_continue_prompt`].
pub const DEFAULT_CONTINUE_PROMPT: &str = "Round {round} of {max_rounds} ({elapsed_hours} h of {max_hours} h used). \
Read research/NOTEBOOK.md first, then run the next single-variable experiment: state the hypothesis and its \
acceptance threshold, change exactly one thing, run the same measurement, record the result and your keep/revert \
decision in the notebook. If the question is answered, three consecutive rounds showed no improvement beyond noise, \
or the remaining budget cannot fit another round, write the Final summary and end your reply with the line {done_marker}.";

fn default_max_rounds() -> u32 {
    DEFAULT_MAX_ROUNDS
}
fn default_max_hours() -> f64 {
    DEFAULT_MAX_HOURS
}
fn default_pause_secs() -> u64 {
    DEFAULT_PAUSE_SECS
}
fn default_done_marker() -> String {
    DEFAULT_DONE_MARKER.to_string()
}

/// `autopilot` on a create request. All fields optional; `{}` enables the
/// defaults (24 rounds, 8 hours, research continuation prompt).
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AutopilotConfig {
    /// Rounds (CC turns) in the whole run, counting the first prompt. Default 24.
    #[serde(default = "default_max_rounds")]
    pub max_rounds: u32,
    /// Wall-clock budget in hours, measured from the first prompt. Default 8.
    #[serde(default = "default_max_hours")]
    pub max_hours: f64,
    /// Prompt po-k types to start every round after the first. Placeholders:
    /// {round}, {max_rounds}, {elapsed_hours}, {max_hours}, {done_marker}.
    /// Default: the research continuation prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continue_prompt: Option<String>,
    /// CC ends the run early by putting this text in its final message.
    /// Default "RESEARCH COMPLETE".
    #[serde(default = "default_done_marker")]
    pub done_marker: String,
    /// Seconds between a turn boundary and the next prompt. Default 5.
    #[serde(default = "default_pause_secs")]
    pub pause_secs: u64,
}

impl Default for AutopilotConfig {
    fn default() -> Self {
        Self {
            max_rounds: DEFAULT_MAX_ROUNDS,
            max_hours: DEFAULT_MAX_HOURS,
            continue_prompt: None,
            done_marker: default_done_marker(),
            pause_secs: DEFAULT_PAUSE_SECS,
        }
    }
}

/// Field-level validation; the first problem as a message naming the field.
pub fn validate(cfg: &AutopilotConfig) -> Result<(), String> {
    if cfg.max_rounds == 0 {
        return Err("autopilot.max_rounds must be at least 1".into());
    }
    if !(cfg.max_hours > 0.0) || !cfg.max_hours.is_finite() {
        return Err("autopilot.max_hours must be a positive number".into());
    }
    if cfg.pause_secs > 3600 {
        return Err("autopilot.pause_secs must be at most 3600".into());
    }
    if cfg.done_marker.trim().is_empty() {
        return Err("autopilot.done_marker must not be empty".into());
    }
    if let Some(p) = &cfg.continue_prompt {
        if p.trim().is_empty() {
            return Err("autopilot.continue_prompt must not be empty (omit it for the default)".into());
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Type the next prompt; `round` is the 1-based number of the round it starts.
    Continue { round: u32 },
    /// The run is over: `done_marker` | `max_rounds` | `max_hours`.
    Done { reason: &'static str },
}

/// Pure decision at a turn boundary. `rounds_done` counts the turn that just
/// ended (1 after the first prompt).
pub fn decide(
    cfg: &AutopilotConfig,
    rounds_done: u32,
    elapsed_secs: f64,
    last_assistant_message: Option<&str>,
) -> Decision {
    if let Some(msg) = last_assistant_message {
        if msg.contains(cfg.done_marker.trim()) {
            return Decision::Done { reason: "done_marker" };
        }
    }
    if rounds_done >= cfg.max_rounds {
        return Decision::Done { reason: "max_rounds" };
    }
    if elapsed_secs >= cfg.max_hours * 3600.0 {
        return Decision::Done { reason: "max_hours" };
    }
    Decision::Continue { round: rounds_done + 1 }
}

pub fn render_continue_prompt(cfg: &AutopilotConfig, round: u32, elapsed_secs: f64) -> String {
    cfg.continue_prompt
        .as_deref()
        .unwrap_or(DEFAULT_CONTINUE_PROMPT)
        .replace("{round}", &round.to_string())
        .replace("{max_rounds}", &cfg.max_rounds.to_string())
        .replace("{elapsed_hours}", &format!("{:.1}", elapsed_secs / 3600.0))
        .replace("{max_hours}", &format!("{:.1}", cfg.max_hours))
        .replace("{done_marker}", cfg.done_marker.trim())
}

/// Rounds completed so far: the first prompt plus every continuation typed.
pub async fn rounds_done(db: &events_store::Db, sid: &str) -> u32 {
    let continued = events_store::count_events_of_kind(db, sid, "autopilot_round")
        .await
        .unwrap_or(0);
    (1 + continued).max(1) as u32
}

/// Seconds since the first prompt (falls back to the session start).
pub async fn elapsed_secs(db: &events_store::Db, sid: &str, started_at: &str) -> f64 {
    let first = events_store::first_event_ts(db, sid, "user_prompt")
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| started_at.to_string());
    let start = events_store::parse_iso(&first).unwrap_or_else(events_store::now_epoch);
    events_store::now_epoch().saturating_sub(start) as f64
}

/// Progress snapshot for `/status` and the session view.
pub async fn progress(state: &AppState, sid: &str, cfg: &AutopilotConfig, started_at: &str) -> Value {
    let done = events_store::count_events_of_kind(&state.db, sid, "autopilot_done")
        .await
        .unwrap_or(0)
        > 0;
    json!({
        "rounds_done": rounds_done(&state.db, sid).await,
        "max_rounds": cfg.max_rounds,
        "elapsed_secs": elapsed_secs(&state.db, sid, started_at).await.round(),
        "max_hours": cfg.max_hours,
        "done_marker": cfg.done_marker,
        "done": done,
    })
}

/// Handle a `stop` hook for an autopilot session. Returns the event kind and
/// payload the caller should record: `autopilot_round` (the run continues and
/// the next prompt is scheduled) or `stop` (the run is over; an
/// `autopilot_done` event has already been appended).
pub async fn on_stop(
    state: &AppState,
    sid: &str,
    cfg: &AutopilotConfig,
    started_at: &str,
    mut payload: Value,
) -> (String, Value) {
    let rounds = rounds_done(&state.db, sid).await;
    let elapsed = elapsed_secs(&state.db, sid, started_at).await;
    let last = payload.get("last_assistant_message").and_then(Value::as_str);
    match decide(cfg, rounds, elapsed, last) {
        Decision::Done { reason } => {
            let summary = json!({
                "done": true,
                "reason": reason,
                "rounds": rounds,
                "max_rounds": cfg.max_rounds,
                "elapsed_secs": elapsed.round(),
                "max_hours": cfg.max_hours,
            });
            if let Err(e) = crate::core::events::record(state, sid, "autopilot_done", &summary).await {
                tracing::warn!(sid, error = %e, "could not record autopilot_done");
            }
            tracing::info!(sid, reason, rounds, "autopilot run finished");
            if let Value::Object(map) = &mut payload {
                map.insert("autopilot".into(), summary);
            }
            ("stop".to_string(), payload)
        }
        Decision::Continue { round } => {
            let prompt = render_continue_prompt(cfg, round, elapsed);
            let info = json!({
                "done": false,
                "round": round,
                "max_rounds": cfg.max_rounds,
                "elapsed_secs": elapsed.round(),
                "max_hours": cfg.max_hours,
                "next_prompt": prompt,
            });
            tracing::info!(sid, round, max_rounds = cfg.max_rounds, "autopilot: scheduling next round");
            let fallback_stop = payload.clone();
            if let Value::Object(map) = &mut payload {
                map.insert("autopilot".into(), info);
            }
            schedule_continue(state.clone(), sid.to_string(), prompt, cfg.pause_secs, fallback_stop);
            ("autopilot_round".to_string(), payload)
        }
    }
}

/// Type the next prompt after `pause` seconds. If CC cannot take it (exited,
/// picker open, still busy after the ready timeout), record `autopilot_error`
/// and then the original `stop`, so the session reads as idle and the
/// orchestrator is paged with the pane content in the preceding events.
fn schedule_continue(state: AppState, sid: String, prompt: String, pause: u64, fallback_stop: Value) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(pause)).await;
        if state.sessions.get(&sid).await.is_none() {
            return; // deleted meanwhile
        }
        match crate::core::messages::send(&state, &sid, &prompt).await {
            Ok(_) => {}
            Err(e) => {
                let body = e.body();
                tracing::warn!(sid, error = %e, "autopilot: could not type the next round");
                let _ = crate::core::events::record(
                    &state,
                    &sid,
                    "autopilot_error",
                    &json!({ "error": e.to_string(), "reason": body.get("reason").cloned().unwrap_or(Value::Null) }),
                )
                .await;
                if state.sessions.get(&sid).await.is_some() {
                    let mut stop = fallback_stop;
                    if let Value::Object(map) = &mut stop {
                        map.insert("autopilot".into(), json!({ "done": true, "reason": "error", "error": e.to_string() }));
                    }
                    let _ = crate::core::events::record(&state, &sid, "stop", &stop).await;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> AutopilotConfig {
        AutopilotConfig { max_rounds: 3, max_hours: 1.0, ..Default::default() }
    }

    #[test]
    fn defaults_parse_from_empty_object() {
        let c: AutopilotConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(c, AutopilotConfig::default());
        assert_eq!(c.max_rounds, 24);
        assert_eq!(c.done_marker, "RESEARCH COMPLETE");
        assert!(validate(&c).is_ok());
    }

    #[test]
    fn rejects_unknown_fields_and_bad_values() {
        assert!(serde_json::from_str::<AutopilotConfig>(r#"{"rounds": 3}"#).is_err());
        assert!(validate(&AutopilotConfig { max_rounds: 0, ..Default::default() }).is_err());
        assert!(validate(&AutopilotConfig { max_hours: 0.0, ..Default::default() }).is_err());
        assert!(validate(&AutopilotConfig { done_marker: "  ".into(), ..Default::default() }).is_err());
    }

    #[test]
    fn continues_until_a_budget_or_the_marker() {
        assert_eq!(decide(&cfg(), 1, 10.0, Some("round one done")), Decision::Continue { round: 2 });
        assert_eq!(decide(&cfg(), 2, 10.0, None), Decision::Continue { round: 3 });
        assert_eq!(decide(&cfg(), 3, 10.0, Some("more")), Decision::Done { reason: "max_rounds" });
        assert_eq!(decide(&cfg(), 1, 3600.0, None), Decision::Done { reason: "max_hours" });
        assert_eq!(
            decide(&cfg(), 1, 10.0, Some("Final summary…\nRESEARCH COMPLETE")),
            Decision::Done { reason: "done_marker" }
        );
    }

    #[test]
    fn renders_placeholders() {
        let p = render_continue_prompt(&cfg(), 2, 5400.0);
        assert!(p.starts_with("Round 2 of 3 (1.5 h of 1.0 h used)."), "{p}");
        assert!(p.ends_with("RESEARCH COMPLETE."), "{p}");
        let custom = AutopilotConfig { continue_prompt: Some("go {round}/{max_rounds} → {done_marker}".into()), ..cfg() };
        assert_eq!(render_continue_prompt(&custom, 2, 0.0), "go 2/3 → RESEARCH COMPLETE");
    }
}
