//! Event kinds. Names that existed before v3 keep their meaning, so agents
//! written against the old event stream keep working.

// ---- lifecycle ----
/// The session was created and its `claude` process answered.
pub const CC_STARTED: &str = "cc_started";
/// Claude Code described itself: tools, MCP servers, plugins, skills.
pub const CC_INIT: &str = "cc_init";
/// A new process took over the conversation (`claude --resume`).
pub const CC_RECOVERED: &str = "cc_recovered";
/// The process went away but the session can be resumed.
pub const CC_STOPPED: &str = "cc_stopped";
/// The session was deleted. Terminal.
pub const CC_EXITED: &str = "cc_exited";
/// Claude's context was reset.
pub const CLEARED: &str = "cleared";
pub const SETTINGS_CHANGED: &str = "settings_changed";

// ---- turns ----
/// A prompt was handed to Claude Code and waits for its turn.
pub const PROMPT_QUEUED: &str = "prompt_queued";
/// Claude picked the prompt up.
pub const USER_PROMPT: &str = "user_prompt";
/// Claude started a turn by itself (a background task finished).
pub const TURN_START: &str = "turn_start";
/// One turn's result with its cost. The session may still be busy.
pub const TURN_END: &str = "turn_end";
/// Claude is done and waits for input.
pub const STOP: &str = "stop";
pub const INTERRUPTED: &str = "interrupted";
/// The process died mid-turn; somebody has to say how to go on.
pub const TURN_INTERRUPTED: &str = "turn_interrupted";

// ---- transcript ----
pub const ASSISTANT_MESSAGE: &str = "assistant_message";
pub const THINKING: &str = "thinking";
pub const TOOL_USE: &str = "tool_use";
pub const TOOL_RESULT: &str = "tool_result";

// ---- questions ----
pub const PERMISSION_REQUEST: &str = "permission_request";
pub const USER_QUESTION: &str = "user_question";
pub const PERMISSION_DECISION: &str = "permission_decision";
pub const PERMISSION_DENIED: &str = "permission_denied";

// ---- other ----
pub const TASK_NOTIFICATION: &str = "task_notification";
pub const COMPACTED: &str = "compacted";
pub const RATE_LIMIT: &str = "rate_limit";
pub const AUTOPILOT_ROUND: &str = "autopilot_round";
pub const AUTOPILOT_DONE: &str = "autopilot_done";

/// Kinds that change a session's status; see [`crate::StatusFold`].
pub const STATUS_KINDS: &[&str] = &[
    PROMPT_QUEUED,
    USER_PROMPT,
    TURN_START,
    STOP,
    TURN_INTERRUPTED,
    PERMISSION_REQUEST,
    USER_QUESTION,
    PERMISSION_DECISION,
    CC_STOPPED,
    CC_RECOVERED,
    CLEARED,
    CC_EXITED,
];

/// Kinds served by `/messages`: the conversation without the bookkeeping.
pub const TRANSCRIPT_KINDS: &[&str] = &[USER_PROMPT, ASSISTANT_MESSAGE, TOOL_USE, TOOL_RESULT, TURN_END];
