//! Native subagent tracking and context-window contracts
//! (docs/subagent-tracking-design.md, sections 4 and 7).
//!
//! Public views expose the opaque `sa-…` handle assigned by the supervisor.
//! Native thread, session and tool-call identifiers stay internal.

use crate::{Result, domain::AgentId, error::invalid};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

/// Most subagent rows one attempt records; later ones are not tracked.
pub const MAX_ROWS: usize = 256;
/// Deepest tracked nesting; the root agent is depth zero.
pub const MAX_DEPTH: u8 = 16;
/// Largest stored task or final answer, in UTF-8 bytes.
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
/// Largest label, role or model text, in UTF-8 bytes.
pub const MAX_LABEL_BYTES: usize = 128;
/// Most `context_history` points returned per thread.
pub const HISTORY_POINTS: usize = 512;
/// Transcript journal cap per subagent: content bytes.
pub const MAX_TRANSCRIPT_BYTES: usize = 8 * 1024 * 1024;
/// Transcript journal cap per subagent: rows.
pub const MAX_TRANSCRIPT_ROWS: usize = 20_000;
/// Tracking label of the Codex app-server tracker.
pub const TRACKING_CODEX_V1: &str = "codex_v1";
/// Tracking label of the Claude Code stream tracker (per-profile opt-in).
pub const TRACKING_CLAUDE_V1: &str = "claude_v1";
/// Tracking label of executions without tracking evidence.
pub const TRACKING_UNAVAILABLE: &str = "unavailable";
/// Event kind that marks an attempt whose subagents are tracked.
pub const TRACKING_EVENT: &str = "subagent_tracking_v1";
/// Event kind that marks an attempt whose row limit was reached.
pub const TRUNCATED_EVENT: &str = "subagent_tracking_truncated_v1";

/// Native turn ID of a Codex notification.
pub fn codex_turn(params: &Value) -> Option<&str> {
    params["turnId"]
        .as_str()
        .or_else(|| params.pointer("/turn/id").and_then(Value::as_str))
        .filter(|id| !id.is_empty())
}

/// Occupied tokens from one Codex response's `tokenUsage.last` counters.
pub fn codex_context_used(last: &Value) -> Option<i64> {
    let count = |key: &str| last[key].as_i64().filter(|value| *value >= 0);
    count("totalTokens").or_else(|| count("inputTokens")?.checked_add(count("outputTokens")?))
}

/// Deduplicates the legacy notice and modern item completion for a compaction.
/// The legacy notice has only a turn identity. It can corroborate an item
/// in that turn, while distinct modern item IDs each identify a compaction.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CodexCompactions {
    turn: String,
    legacy: bool,
    items: BTreeSet<String>,
}

impl CodexCompactions {
    /// Returns true for a new compaction in an already attributed thread.
    pub fn observe(&mut self, method: &str, params: &Value) -> bool {
        let item = match method {
            "thread/compacted" => None,
            "item/completed"
                if params.pointer("/item/type").and_then(Value::as_str)
                    == Some("contextCompaction") =>
            {
                let Some(id) = params
                    .pointer("/item/id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                else {
                    return false;
                };
                Some(id)
            }
            _ => return false,
        };
        let turn = codex_turn(params).unwrap_or_default();
        if self.turn != turn {
            self.turn = turn.to_owned();
            self.legacy = false;
            self.items.clear();
        }
        match item {
            Some(id) => {
                let covered_by_legacy = self.legacy && self.items.is_empty();
                self.items.insert(id.to_owned()) && !covered_by_legacy
            }
            None => !std::mem::replace(&mut self.legacy, true) && self.items.is_empty(),
        }
    }
}

/// Whether `id` is a well-formed public subagent handle: `sa-` followed by
/// 1..=60 ASCII lowercase hex digits or hyphens.
pub fn valid_id(id: &str) -> bool {
    id.strip_prefix("sa-").is_some_and(|rest| {
        !rest.is_empty()
            && rest.len() <= 60
            && rest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
    })
}

/// Transcript row selection by subagent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SubagentSelector {
    /// Root rows only (no subagent and no Claude parent tool call): the default.
    #[default]
    Root,
    /// One subagent's rows.
    One(String),
    /// Every row, each tagged with its `subagent_id`.
    All,
}

impl SubagentSelector {
    /// Parses an optional public selector: absent is the root, `"*"` is
    /// every row and anything else must be a valid subagent id.
    pub fn parse(value: Option<&str>) -> Result<Self> {
        match value {
            None => Ok(Self::Root),
            Some("*") => Ok(Self::All),
            Some(id) if valid_id(id) => Ok(Self::One(id.to_owned())),
            Some(_) => Err(invalid("subagent_id must be \"*\" or a subagent id")),
        }
    }

    /// SQL predicate over `messages` columns. Ids are inlined only after
    /// [`valid_id`] accepted them (hex digits and hyphens only).
    pub fn sql(&self) -> String {
        match self {
            Self::Root => "subagent_id IS NULL AND parent_tool_ref IS NULL".into(),
            Self::One(id) if valid_id(id) => format!("subagent_id='{id}'"),
            Self::One(_) => "0".into(),
            Self::All => "1".into(),
        }
    }

    /// Whether rows are tagged with their subagent id.
    pub fn tags(&self) -> bool {
        !matches!(self, Self::Root)
    }
}

/// Request of the public `subagents` read tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentsRequest {
    /// Stable logical agent id.
    pub agent_id: AgentId,
    /// One-based execution sequence; the latest execution when absent.
    #[serde(default)]
    pub sequence: Option<u32>,
    /// Include `context_history` points per thread.
    #[serde(default)]
    pub include_history: bool,
    /// Include internal `review`/`compact` threads.
    #[serde(default)]
    pub include_hidden: bool,
    /// Maximum items, 1..=256 (default 256).
    #[serde(default)]
    pub limit: Option<usize>,
}

impl SubagentsRequest {
    /// Validates bounds before any read.
    pub fn validate(&self) -> Result<()> {
        if self.sequence == Some(0) {
            return Err(invalid("sequence must be positive"));
        }
        if self
            .limit
            .is_some_and(|limit| limit == 0 || limit > MAX_ROWS)
        {
            return Err(invalid("limit must be 1..256"));
        }
        Ok(())
    }
}

/// Current context-window use of one thread (newest observed sample).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextView {
    /// Tokens in the window at the last completed turn, when reported.
    pub used_tokens: Option<i64>,
    /// Model context window, when known; never guessed.
    pub window_tokens: Option<i64>,
    /// `used/window` in percent with two decimals, when both are known.
    pub used_pct: Option<f64>,
    /// `window - used`, floored at zero, when both are known.
    pub free_tokens: Option<i64>,
    /// Harness auto-compaction threshold, when known.
    pub compact_limit_tokens: Option<i64>,
    /// Compactions observed for the selected thread in its current attempt and session.
    pub compactions: u64,
    /// Harness observation source, such as `codex_token_usage` or `opencode_message_usage`.
    pub source: String,
    /// UTC epoch seconds of the sample.
    pub observed_at: f64,
}

/// One context-history point.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextPointView {
    /// UTC epoch seconds.
    pub at: f64,
    /// `turn` or `compaction`.
    pub kind: String,
    /// Tokens in use, when reported.
    pub used_tokens: Option<i64>,
    /// Model window, when known.
    pub window_tokens: Option<i64>,
    /// Tokens before a compaction, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_compaction_tokens: Option<i64>,
}

/// Summed subagent token usage.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentUsageView {
    /// Input tokens (Codex input includes cached input).
    pub input_tokens: Option<i64>,
    /// Output tokens.
    pub output_tokens: Option<i64>,
    /// Cached input tokens.
    pub cache_read_tokens: Option<i64>,
    /// Cache write tokens.
    pub cache_write_tokens: Option<i64>,
    /// Reasoning tokens.
    pub reasoning_tokens: Option<i64>,
    /// Total tokens.
    pub total_tokens: Option<i64>,
    /// False when any counted row has no usage.
    pub complete: bool,
}

/// Per-execution subagent summary on `list_agents`/`status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentSummaryView {
    /// Spawned subagents (hidden kinds excluded).
    pub total: u64,
    /// Spawned subagents still pending or running.
    pub active: u64,
    /// Subagents orphaned when the root stopped.
    pub orphaned: u64,
    /// Deepest spawned subagent; zero when none.
    pub max_depth: u64,
    /// Whether the row limit was reached and later subagents were not tracked.
    pub truncated: bool,
    /// `codex_v1`, or `unavailable` for executions without tracking.
    pub tracking: String,
    /// Summed usage of every tracked subagent (hidden kinds included); it is
    /// already part of the execution's combined `usage`.
    pub usage: SubagentUsageView,
}

/// Root-thread section of the `subagents` response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentRootView {
    /// Current root context use, when observed.
    pub context: Option<ContextView>,
    /// Root context history (only with `include_history`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_history: Option<Vec<ContextPointView>>,
}

/// One subagent row of the `subagents` response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentItemView {
    /// Opaque public handle.
    pub subagent_id: String,
    /// Parent subagent; `null` means the root agent.
    pub parent_subagent_id: Option<String>,
    /// Nesting depth, 1 for direct children of the root.
    pub depth: u8,
    /// `spawn`, `review`, `compact` or `other`.
    pub kind: String,
    /// Nickname, subagent type or description.
    pub label: Option<String>,
    /// Native role, when reported.
    pub role: Option<String>,
    /// Model, when reported.
    pub model: Option<String>,
    /// Reasoning effort, when reported.
    pub effort: Option<String>,
    /// `fresh`, `forked` or `unknown`.
    pub history: String,
    /// Requested history fork, when the harness reported it.
    pub fork_turns: Option<String>,
    /// Background flag (Claude), when reported.
    pub background: Option<bool>,
    /// Observed status.
    pub status: String,
    /// Closure reason of an orphaned or closed row.
    pub status_reason: Option<String>,
    /// UTC epoch seconds the subagent was first observed.
    pub started_at: f64,
    /// UTC epoch seconds the row closed; `null` while open.
    pub finished_at: Option<f64>,
    /// Wall time from start to close (or to the last activity while open).
    pub duration_seconds: f64,
    /// Sum of observed turn durations.
    pub active_seconds: Option<f64>,
    /// Completed native turns.
    pub turn_count: u32,
    /// Redacted task prompt, when observed.
    pub task: Option<String>,
    /// False when the task was truncated.
    pub task_complete: Option<bool>,
    /// Redacted final answer of the last completed turn.
    pub final_answer: Option<String>,
    /// False when the final answer was truncated.
    pub final_answer_complete: Option<bool>,
    /// Native usage of this subagent, when reported.
    pub usage: Option<SubagentUsageView>,
    /// Current context use, when observed.
    pub context: Option<ContextView>,
    /// Context history (only with `include_history`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_history: Option<Vec<ContextPointView>>,
    /// Journaled transcript rows.
    pub transcript_rows: u64,
    /// False when transcript rows were dropped at the cap.
    pub transcript_complete: Option<bool>,
    /// Same native subagent's row in an earlier execution of this lineage.
    pub continues_subagent_id: Option<String>,
}

/// Response of the public `subagents` read tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentsView {
    /// Contract version, currently 1.
    pub version: u32,
    /// Stable logical agent id.
    pub agent_id: AgentId,
    /// Selected execution sequence.
    pub sequence: u32,
    /// `codex_v1` or `unavailable`.
    pub tracking: String,
    /// Whether later subagents were not tracked.
    pub truncated: bool,
    /// Root thread context.
    pub root: SubagentRootView,
    /// Rows depth-first by start time.
    pub items: Vec<SubagentItemView>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_and_selectors_are_closed() {
        assert!(valid_id("sa-0123abcd-ef"));
        assert!(!valid_id("sa-"));
        assert!(!valid_id("sa-X"));
        assert!(!valid_id("sa-1' OR 1=1"));
        assert!(!valid_id("thread-1"));
        assert_eq!(
            SubagentSelector::parse(None).unwrap(),
            SubagentSelector::Root
        );
        assert_eq!(
            SubagentSelector::parse(Some("*")).unwrap(),
            SubagentSelector::All
        );
        assert!(SubagentSelector::parse(Some("x")).is_err());
        assert_eq!(
            SubagentSelector::parse(Some("sa-ab")).unwrap().sql(),
            "subagent_id='sa-ab'"
        );
    }
}
