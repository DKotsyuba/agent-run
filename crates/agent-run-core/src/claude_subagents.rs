//! Claude Code native subagent tracking (docs/subagent-tracking-design.md §5.2).
//!
//! Active only when the session's `system/init` tool list offers the native
//! `Agent` tool (alias `Task`), which Run passes solely for roles that opt in
//! with `subagents = true`. [`Tracker`] is a pure state machine over the
//! owned stream-json frames and returns [`Action`]s that [`apply`] persists
//! through the supervisor's producer lane.
//!
//! Frame shapes (Claude Code 2.1.322, live probe 2026-12-11):
//!
//! - A root or nested `assistant` `tool_use` named `Agent`/`Task` spawns a
//!   subagent; its id becomes the row's `native_ref`. Input carries
//!   `description`, `subagent_type`, `prompt` and optional `model` /
//!   `run_in_background`.
//! - Frames of a streamed subagent carry `parent_tool_use_id` = that id; their
//!   `message.usage` feeds the row's usage (deduplicated per message id).
//!   Grandchildren are not streamed; they are known from `system` frames only.
//! - `system` `task_started {task_id, tool_use_id, is_backgrounded,
//!   parent_task_id?, prompt, description, subagent_type}`, `task_progress`,
//!   `task_updated {task_id, patch.status}` and `task_notification {task_id,
//!   tool_use_id, status, summary, usage.total_tokens}`.
//! - A root `Agent` call normally runs in the background: its `tool_result` is
//!   an async-launch notice (`tool_use_result.isAsync`), and the final report
//!   arrives with `task_notification`. A synchronous call's `tool_result`
//!   carries the hand-back report.
//! - MCP calls from a subagent carry no agent identity in `_meta` (only
//!   `claudecode/toolUseId`), so a subagent's `finish` is refused by the
//!   broker because its own row is still running, not by `_meta`.
//!
//! Attribution is closed-world (D2): a nested spawn or system frame becomes a
//! row only when its parent tool call or parent task is already tracked.
//! Tracking never fails the root: a write error disables tracking for the
//! attempt with a fixed diagnostic.
//!
//! Root context sampling observes the owned stream independently of the
//! native subagent tool opt-in.

use crate::codex::subagents::{bounded, label, new_id};
use crate::{Result, domain::AgentId, persist::Persist};
use agent_run_adapters::io::Process;
use agent_run_domain::subagents::{
    MAX_DEPTH, MAX_LABEL_BYTES, MAX_ROWS, TRACKING_CLAUDE_V1, TRACKING_EVENT, TRUNCATED_EVENT,
};
use agent_run_store::subagents::{ContextSample, SubagentRecord, SubagentUsage};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};

/// Input, cache write, cache read and output fields of native message usage.
const USAGE_FIELDS: [&str; 4] = [
    "input_tokens",
    "cache_creation_input_tokens",
    "cache_read_input_tokens",
    "output_tokens",
];

/// Maximum number of recent root messages retained to match interleaved results.
const ROOT_PENDING_MESSAGES: usize = 64;

/// Context counters for one native root message or terminal message iteration.
#[derive(Debug, Clone, Copy)]
struct RootUsage {
    /// Uncached input, cache write, and cache read tokens.
    input: [i64; 3],
    /// Generated tokens. Assistant blocks can report a provisional count.
    output: i64,
}

impl RootUsage {
    /// Parses real message counts. Omitted cache fields denote no cached tokens.
    fn read(value: &Value) -> Option<Self> {
        let fields = value.as_object()?;
        let count = |key| fields.get(key)?.as_i64().filter(|count| *count >= 0);
        let cache = |key| {
            if fields.contains_key(key) {
                count(key)
            } else {
                Some(0)
            }
        };
        let [input, write, read, output] = USAGE_FIELDS;
        Some(Self {
            input: [count(input)?, cache(write)?, cache(read)?],
            output: count(output)?,
        })
    }

    /// Sums occupied tokens without rounding or saturating malformed counters.
    fn used(self) -> Option<i64> {
        self.input
            .into_iter()
            .try_fold(self.output, i64::checked_add)
    }
}

/// One pending root message. Native identifiers never leave the parser.
#[derive(Debug)]
struct RootMessage {
    id: Option<String>,
    model: Option<String>,
    usage: Option<RootUsage>,
}

/// Samples the root's context from one owned Claude Code session stream.
#[derive(Debug, Default)]
pub(crate) struct RootContext {
    pending: VecDeque<RootMessage>,
    /// Most recently confirmed window and its exact root model identifier.
    window: Option<(String, i64)>,
}

impl RootContext {
    /// Observes an identity-validated frame and returns any root turn or
    /// compaction sample ready for persistence.
    pub(crate) fn observe(&mut self, frame: &Value, at: f64) -> Option<ContextSample> {
        if !frame.get("parent_tool_use_id").is_none_or(Value::is_null) {
            return None;
        }
        match frame.get("type").and_then(Value::as_str) {
            Some("assistant") => {
                self.assistant(frame);
                None
            }
            Some("result") => self.result(frame, at),
            Some("system") if frame["subtype"] == "compact_boundary" => {
                self.pending.clear();
                Some(compaction_sample(frame, at))
            }
            _ => None,
        }
    }

    /// At EOF or finish grace expiry, samples the last root message if a
    /// result did not cover it. The output count then comes from the stream.
    pub(crate) fn flush(&mut self, at: f64) -> Option<ContextSample> {
        let latest = self.pending.pop_back()?;
        self.pending.clear();
        self.sample(latest, None, at)
    }

    /// Retains one observation per native message, including block revisions.
    fn assistant(&mut self, frame: &Value) {
        let message = frame.get("message").filter(|message| message.is_object());
        let Some(message) = message else { return };
        if frame["is_api_error_message"] == true || message["model"] == "<synthetic>" {
            return;
        }
        let id = native_ref(message.get("id"));
        let model = native_ref(message.get("model"));
        let usage = message.get("usage").and_then(RootUsage::read);
        if let Some(id) = id
            && let Some(previous) = self
                .pending
                .iter_mut()
                .rev()
                .find(|message| message.id.as_deref() == Some(id))
        {
            if let Some(model) = model {
                previous.model = Some(model.to_owned());
            }
            if let Some(mut usage) = usage {
                if let Some(old) = previous.usage
                    && old.input == usage.input
                {
                    usage.output = usage.output.max(old.output);
                }
                previous.usage = Some(usage);
            }
            return;
        }
        if self.pending.len() == ROOT_PENDING_MESSAGES {
            self.pending.pop_front();
        }
        self.pending.push_back(RootMessage {
            id: id.map(str::to_owned),
            model: model.map(str::to_owned),
            usage,
        });
    }

    /// Selects the terminal message by matching its input counters when the
    /// native result supplies per-iteration usage. Newer messages can arrive
    /// before an older result when a background task wakes the root, so a
    /// result without iteration evidence can consume only a sole candidate.
    fn result(&mut self, frame: &Value, at: f64) -> Option<ContextSample> {
        let iteration = frame
            .pointer("/usage/iterations")
            .and_then(Value::as_array)
            .and_then(|iterations| iterations.iter().rfind(|entry| entry["type"] == "message"))
            .and_then(RootUsage::read);
        let (position, final_usage) = if let Some(iteration) = iteration {
            let mut matching = self.pending.iter().enumerate().filter(|(_, message)| {
                message
                    .usage
                    .is_some_and(|usage| usage.input == iteration.input)
            });
            let (position, _) = matching.next()?;
            if matching.next().is_some() {
                return None;
            }
            (position, Some(iteration))
        } else if self.pending.len() == 1 {
            (0, None)
        } else {
            return None;
        };
        let mut message = self.pending.drain(..=position).next_back()?;
        if let Some(usage) = final_usage {
            message.usage = Some(usage);
        }
        self.sample(message, Some(frame), at)
    }

    /// Emits consumed context and a window only when observed for this model.
    fn sample(
        &mut self,
        message: RootMessage,
        result: Option<&Value>,
        at: f64,
    ) -> Option<ContextSample> {
        let model = message.model.as_deref();
        if let Some((model, window)) =
            model.and_then(|model| reported_window(result?, model).map(|window| (model, window)))
        {
            self.window = Some((model.to_owned(), window));
        }
        let window_tokens = self
            .window
            .as_ref()
            .filter(|(known_model, _)| Some(known_model.as_str()) == model)
            .map(|(_, window)| *window);
        Some(ContextSample {
            at,
            kind: "turn".into(),
            used_tokens: Some(message.usage?.used()?),
            window_tokens,
            compact_limit_tokens: None,
            pre_compaction_tokens: None,
            trigger: None,
            source: "claude_message_usage".into(),
        })
    }
}

/// Reads the exact model's window, accepting an unambiguous native canonical
/// alias when the provider keys its model map by an alternate identifier.
fn reported_window(result: &Value, model: &str) -> Option<i64> {
    let models = result.get("modelUsage")?.as_object()?;
    let window = |entry: &Value| entry.get("contextWindow")?.as_i64().filter(|v| *v > 0);
    if let Some(entry) = models.get(model) {
        return window(entry);
    }
    let mut aliases = models
        .values()
        .filter(|entry| entry["canonicalModel"].as_str() == Some(model));
    let first = window(aliases.next()?)?;
    aliases
        .all(|entry| window(entry) == Some(first))
        .then_some(first)
}

/// Metadata about a root context compaction; the post-compaction size is unknown.
fn compaction_sample(frame: &Value, at: f64) -> ContextSample {
    let metadata = &frame["compact_metadata"];
    ContextSample {
        at,
        kind: "compaction".into(),
        used_tokens: None,
        window_tokens: None,
        compact_limit_tokens: None,
        pre_compaction_tokens: metadata["pre_tokens"].as_i64().filter(|v| *v >= 0),
        trigger: metadata["trigger"]
            .as_str()
            .filter(|t| matches!(*t, "auto" | "manual"))
            .map(str::to_owned),
        source: "claude_compact_boundary".into(),
    }
}

/// One persistence step produced by the tracker.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Action {
    /// Write the complete row snapshot.
    Upsert(Box<SubagentRecord>),
    /// Attribute transcript rows nested under `parent_ref` to `subagent`.
    Map {
        /// Native `Agent` tool-use id.
        parent_ref: String,
        /// Public subagent handle.
        subagent: String,
    },
    /// Append one context sample of a subagent.
    Sample {
        /// Subagent handle.
        subagent: String,
        /// Sample.
        sample: ContextSample,
    },
    /// Record one fixed diagnostic event (no native payload).
    Event {
        /// Event kind.
        kind: &'static str,
        /// Bounded payload-free data.
        data: Value,
    },
}

/// Per-message usage counters: input, cache write, cache read, output.
type MessageUsage = [i64; 4];

/// State of one tracked subagent.
#[derive(Debug, Clone)]
struct Row {
    /// Row snapshot.
    record: SubagentRecord,
    /// Usage of each streamed message, by native message id.
    messages: BTreeMap<String, MessageUsage>,
    /// Context held after the newest streamed message.
    last_context: Option<i64>,
    /// `usage.total_tokens` of the newest task progress or notification.
    reported_total: Option<i64>,
    /// Native task id when the root launched it in the background.
    background_task: Option<String>,
}

/// Claude Code subagent tracker of one attempt.
#[derive(Debug, Default)]
pub(crate) struct Tracker {
    /// The session offers the native `Agent` tool.
    enabled: bool,
    /// Tracking disabled after a write failure.
    disabled: bool,
    /// Row limit reached.
    truncated: bool,
    /// Tracked rows by native `Agent` tool-use id.
    rows: BTreeMap<String, Row>,
    /// Native task id -> tool-use id.
    tasks: BTreeMap<String, String>,
}

/// Whether `name` is the native subagent tool (or its legacy alias).
fn spawn_tool(name: Option<&str>) -> bool {
    matches!(name, Some("Agent" | "Task"))
}

/// A bounded native reference: 1..=128 printable ASCII bytes.
fn native_ref(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|id| (1..=128).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_graphic()))
}

/// A bounded task-id token of ASCII letters, digits, `_` and `-`.
fn task_token(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|id| {
            (1..=64).contains(&id.len())
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        })
        .map(str::to_owned)
}

/// Row status of one native task status word.
fn task_status(status: &str) -> Option<&'static str> {
    Some(match status {
        "completed" | "success" => "completed",
        "failed" | "error" | "errored" => "errored",
        "killed" | "stopped" | "cancelled" | "interrupted" => "interrupted",
        "running" | "started" | "pending" | "in_progress" => "running",
        _ => return None,
    })
}

/// Context tokens of one message usage: every input class plus output.
fn message_usage(frame: &Value) -> Option<MessageUsage> {
    let usage = frame.pointer("/message/usage")?;
    let read = |key: &str| usage.get(key).and_then(Value::as_i64).filter(|v| *v >= 0);
    let values = USAGE_FIELDS.map(read);
    values
        .iter()
        .any(Option::is_some)
        .then(|| values.map(|v| v.unwrap_or(0)))
}

/// Text of a `tool_result` block (string or text-block array).
fn result_text(block: &Value) -> String {
    match block.get("content") {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// The subagent's own report from a synchronous hand-back: the text after
/// the harness preamble, without the trailing agent id and usage footer,
/// with the harness indentation removed.
fn handback_report(text: &str) -> String {
    let body = text
        .split_once("The report follows:\n")
        .map_or(text, |(_, body)| body);
    let body = body
        .rsplit_once("\nagentId:")
        .map_or(body, |(body, _)| body);
    body.lines()
        .map(|line| line.strip_prefix("  ").unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_owned()
}

impl Row {
    /// Combined usage: summed streamed messages, else the reported total.
    fn usage(&self) -> Option<SubagentUsage> {
        if !self.messages.is_empty() {
            let sum = |index: usize| self.messages.values().map(|m| m[index]).sum::<i64>();
            let (input, write, read, output) = (sum(0), sum(1), sum(2), sum(3));
            return Some(SubagentUsage {
                input_tokens: Some(input),
                output_tokens: Some(output),
                cache_read_tokens: Some(read),
                cache_write_tokens: Some(write),
                reasoning_tokens: None,
                total_tokens: Some(input + write + read + output),
                source: "claude_tool_result".into(),
            });
        }
        self.reported_total.map(|total| SubagentUsage {
            total_tokens: Some(total),
            source: "claude_tool_result".into(),
            ..SubagentUsage::default()
        })
    }

    /// Snapshot for one write at `now`.
    fn snapshot(&mut self, now: f64) -> Action {
        self.record.at = now;
        self.record.last_activity_at = self.record.last_activity_at.max(now);
        self.record.usage = self.usage();
        Action::Upsert(Box::new(self.record.clone()))
    }

    /// Whether the row still counts as pending or running.
    fn active(&self) -> bool {
        matches!(self.record.status.as_str(), "pending" | "running")
    }
}

impl Tracker {
    /// A tracker that stays idle until the session offers `Agent`.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Stops all tracking after a persistence failure.
    pub(crate) fn disable(&mut self) {
        self.disabled = true;
        self.rows.clear();
        self.tasks.clear();
    }

    /// Observes one owned stream-json frame; `parent_tool` is its non-empty
    /// `parent_tool_use_id`. Returns the persistence actions.
    pub(crate) fn observe(
        &mut self,
        frame: &Value,
        parent_tool: Option<&str>,
        now: f64,
    ) -> Vec<Action> {
        let mut actions = Vec::new();
        if self.disabled {
            return actions;
        }
        let kind = frame.get("type").and_then(Value::as_str);
        let subtype = frame.get("subtype").and_then(Value::as_str);
        if !self.enabled {
            if kind == Some("system")
                && subtype == Some("init")
                && frame
                    .get("tools")
                    .and_then(Value::as_array)
                    .is_some_and(|tools| tools.iter().any(|t| spawn_tool(t.as_str())))
            {
                self.enabled = true;
                actions.push(Action::Event {
                    kind: TRACKING_EVENT,
                    data: json!({"tracking": TRACKING_CLAUDE_V1}),
                });
            }
            return actions;
        }
        match (kind, subtype) {
            (Some("assistant"), _) => self.assistant(frame, parent_tool, now, &mut actions),
            (Some("user"), _) => self.user(frame, now, &mut actions),
            (Some("system"), Some("task_started")) => self.task_started(frame, now, &mut actions),
            (Some("system"), Some("task_progress")) => {
                if let Some(row) = self.row_of(frame) {
                    row.record.last_activity_at = now;
                    if let Some(total) = frame
                        .pointer("/usage/total_tokens")
                        .and_then(Value::as_i64)
                        .filter(|v| *v >= 0)
                    {
                        row.reported_total = Some(total);
                    }
                }
            }
            (Some("system"), Some("task_updated")) => {
                let status = frame
                    .pointer("/patch/status")
                    .and_then(Value::as_str)
                    .and_then(task_status);
                if let (Some(status), Some(row)) = (status, self.row_of(frame))
                    && status != "running"
                    && row.active()
                {
                    row.record.status = status.into();
                    actions.push(row.snapshot(now));
                }
            }
            (Some("system"), Some("task_notification")) => {
                self.task_notification(frame, now, &mut actions)
            }
            _ => {}
        }
        actions
    }

    /// The row a system frame names by `tool_use_id`, else by `task_id`.
    fn row_of(&mut self, frame: &Value) -> Option<&mut Row> {
        let tool = native_ref(frame.get("tool_use_id"))
            .filter(|id| self.rows.contains_key(*id))
            .map(str::to_owned)
            .or_else(|| {
                task_token(frame.get("task_id")).and_then(|task| self.tasks.get(&task).cloned())
            })?;
        self.rows.get_mut(&tool)
    }

    /// Registers one spawn; `None` when over a limit or already known.
    #[allow(clippy::too_many_arguments)]
    fn register(
        &mut self,
        tool: &str,
        parent: Option<&str>,
        input: &Value,
        background: Option<bool>,
        now: f64,
        actions: &mut Vec<Action>,
    ) -> Option<String> {
        if self.rows.contains_key(tool) {
            return None;
        }
        let (parent_id, depth) = match parent {
            None => (None, 1u8),
            Some(parent) => {
                let row = self.rows.get(parent)?;
                (
                    Some(row.record.id.clone()),
                    row.record.depth.saturating_add(1),
                )
            }
        };
        if depth > MAX_DEPTH || self.rows.len() >= MAX_ROWS {
            if !self.truncated {
                self.truncated = true;
                actions.push(Action::Event {
                    kind: TRUNCATED_EVENT,
                    data: json!({"limit": MAX_ROWS, "max_depth": MAX_DEPTH}),
                });
            }
            return None;
        }
        let task = input
            .get("prompt")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(bounded);
        let id = new_id();
        let record = SubagentRecord {
            id: id.clone(),
            harness: "claude".into(),
            native_ref: tool.to_owned(),
            parent: parent_id,
            depth,
            kind: "spawn".into(),
            spawn_ref: Some(tool.to_owned()),
            label: label(input.get("description"), MAX_LABEL_BYTES)
                .or_else(|| label(input.get("subagent_type"), MAX_LABEL_BYTES)),
            role: label(input.get("subagent_type"), MAX_LABEL_BYTES),
            model: label(input.get("model"), MAX_LABEL_BYTES),
            effort: None,
            history: "unknown".into(),
            fork_turns: None,
            background: background.or_else(|| input.get("run_in_background")?.as_bool()),
            task_complete: task.as_ref().map(|(_, complete)| *complete),
            task: task.map(|(text, _)| text),
            status: "running".into(),
            status_reason: None,
            started_at: now,
            last_activity_at: now,
            active_seconds: None,
            turn_count: 0,
            final_answer: None,
            final_answer_complete: None,
            usage: None,
            transcript_complete: None,
            at: now,
        };
        let mut row = Row {
            record,
            messages: BTreeMap::new(),
            last_context: None,
            reported_total: None,
            background_task: None,
        };
        actions.push(row.snapshot(now));
        actions.push(Action::Map {
            parent_ref: tool.to_owned(),
            subagent: id.clone(),
        });
        self.rows.insert(tool.to_owned(), row);
        Some(id)
    }

    /// Spawn calls and streamed subagent usage of one assistant frame.
    fn assistant(
        &mut self,
        frame: &Value,
        parent_tool: Option<&str>,
        now: f64,
        actions: &mut Vec<Action>,
    ) {
        if let Some(parent) = parent_tool {
            // Nested frames of an untracked parent stay unattributed (D2).
            let Some(row) = self.rows.get_mut(parent) else {
                return;
            };
            row.record.last_activity_at = now;
            if row.record.model.is_none() {
                row.record.model = label(frame.pointer("/message/model"), MAX_LABEL_BYTES);
            }
            let message = frame
                .pointer("/message/id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty() && id.len() <= 128);
            if let (Some(message), Some(usage)) = (message, message_usage(frame))
                && row.messages.get(message) != Some(&usage)
            {
                let fresh = !row.messages.contains_key(message);
                row.messages.insert(message.to_owned(), usage);
                row.last_context = Some(usage.iter().sum());
                if fresh {
                    actions.push(row.snapshot(now));
                }
            }
        }
        let Some(content) = frame.pointer("/message/content").and_then(Value::as_array) else {
            return;
        };
        for block in content {
            if block.get("type").and_then(Value::as_str) != Some("tool_use")
                || !spawn_tool(block.get("name").and_then(Value::as_str))
            {
                continue;
            }
            if let Some(tool) = native_ref(block.get("id")) {
                let input = block.get("input").cloned().unwrap_or(Value::Null);
                self.register(tool, parent_tool, &input, None, now, actions);
            }
        }
    }

    /// Async launch notices and synchronous hand-backs of tracked spawns.
    fn user(&mut self, frame: &Value, now: f64, actions: &mut Vec<Action>) {
        let Some(content) = frame.pointer("/message/content").and_then(Value::as_array) else {
            return;
        };
        let asynchronous = ["tool_use_result", "toolUseResult"].iter().any(|key| {
            frame[*key]["isAsync"].as_bool() == Some(true)
                || frame[*key]["status"].as_str() == Some("async_launched")
        });
        for block in content {
            if block.get("type").and_then(Value::as_str) != Some("tool_result") {
                continue;
            }
            let Some(tool) = native_ref(block.get("tool_use_id")) else {
                continue;
            };
            let Some(row) = self.rows.get_mut(tool) else {
                continue;
            };
            if asynchronous {
                row.record.background = Some(true);
                actions.push(row.snapshot(now));
                continue;
            }
            if !row.active() {
                continue;
            }
            let failed = block.get("is_error").and_then(Value::as_bool) == Some(true);
            let report = handback_report(&result_text(block));
            Self::complete(
                row,
                if failed { "errored" } else { "completed" },
                Some(report),
                now,
                actions,
            );
        }
    }

    /// Ends one row's run: status, final answer, timing and a context sample.
    fn complete(
        row: &mut Row,
        status: &str,
        answer: Option<String>,
        now: f64,
        actions: &mut Vec<Action>,
    ) {
        row.record.status = status.into();
        if row.record.final_answer.is_none()
            && let Some((text, complete)) = answer.filter(|a| !a.is_empty()).map(|a| bounded(&a))
        {
            row.record.final_answer = Some(text);
            row.record.final_answer_complete = Some(complete);
        }
        row.record.turn_count = row.record.turn_count.max(1);
        row.record.active_seconds = Some((now - row.record.started_at).max(0.0));
        row.record.transcript_complete = Some(!row.messages.is_empty());
        actions.push(row.snapshot(now));
        if let Some(used) = row.last_context {
            actions.push(Action::Sample {
                subagent: row.record.id.clone(),
                sample: ContextSample {
                    at: now,
                    kind: "turn".into(),
                    used_tokens: Some(used),
                    window_tokens: None,
                    compact_limit_tokens: None,
                    pre_compaction_tokens: None,
                    trigger: None,
                    source: "claude_message_usage".into(),
                },
            });
        }
    }

    /// Correlates a native task with its spawn, registering unseen nested
    /// spawns whose parent task is tracked.
    fn task_started(&mut self, frame: &Value, now: f64, actions: &mut Vec<Action>) {
        let (Some(tool), Some(task)) = (
            native_ref(frame.get("tool_use_id")).map(str::to_owned),
            task_token(frame.get("task_id")),
        ) else {
            return;
        };
        let background = frame.get("is_backgrounded").and_then(Value::as_bool);
        if !self.rows.contains_key(&tool) {
            let parent = match task_token(frame.get("parent_task_id")) {
                Some(parent_task) => match self.tasks.get(&parent_task) {
                    Some(parent) => Some(parent.clone()),
                    None => return,
                },
                None => None,
            };
            if self
                .register(&tool, parent.as_deref(), frame, background, now, actions)
                .is_none()
            {
                return;
            }
        }
        self.tasks.insert(task.clone(), tool.clone());
        let row = self.rows.get_mut(&tool).expect("registered row");
        let mut changed = false;
        if background.is_some() && row.record.background != background {
            row.record.background = background;
            changed = true;
        }
        if row.record.task.is_none()
            && let Some((text, complete)) = frame
                .get("prompt")
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty())
                .map(bounded)
        {
            row.record.task = Some(text);
            row.record.task_complete = Some(complete);
            changed = true;
        }
        if changed {
            actions.push(row.snapshot(now));
        }
        // A root-level background agent is a live wait source for idle health.
        if row.record.parent.is_none() && background == Some(true) {
            row.background_task = Some(task.clone());
            actions.push(Action::Event {
                kind: agent_run_store::worker_wait::BACKGROUND_EVENT,
                data: json!({"version":1,"task":task,"state":"started"}),
            });
        }
    }

    /// Final status, report and reported usage of one native task.
    fn task_notification(&mut self, frame: &Value, now: f64, actions: &mut Vec<Action>) {
        let status = frame
            .get("status")
            .and_then(Value::as_str)
            .and_then(task_status)
            .unwrap_or("completed");
        let Some(row) = self.row_of(frame) else {
            return;
        };
        if let Some(total) = frame
            .pointer("/usage/total_tokens")
            .and_then(Value::as_i64)
            .filter(|v| *v >= 0)
        {
            row.reported_total = Some(total);
        }
        if let Some(task) = row.background_task.take() {
            actions.push(Action::Event {
                kind: agent_run_store::worker_wait::BACKGROUND_EVENT,
                data: json!({"version":1,"task":task,"state":"finished","status":status}),
            });
        }
        if status == "running" {
            return;
        }
        let summary = frame
            .get("summary")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if row.active() {
            Self::complete(row, status, summary, now, actions);
        } else if row.record.final_answer.is_none() && summary.is_some() {
            // A task_updated frame ended the row first; keep its status.
            let status = row.record.status.clone();
            Self::complete(row, &status, summary, now, actions);
        }
    }
}

/// Persists tracker actions; a write failure disables tracking for the
/// attempt with a fixed diagnostic and never fails the root.
pub(crate) async fn apply(
    process: &mut Process,
    store: &mut Persist,
    id: &AgentId,
    tracker: &mut Tracker,
    actions: Vec<Action>,
) -> Result<()> {
    for action in actions {
        if tracker.disabled {
            return Ok(());
        }
        let outcome = match action {
            Action::Upsert(mut record) => {
                record.task = record.task.map(|text| bounded(&process.redact(&text)).0);
                record.final_answer = record
                    .final_answer
                    .map(|text| bounded(&process.redact(&text)).0);
                record.label = record.label.map(|text| process.redact(&text));
                record.role = record.role.map(|text| process.redact(&text));
                process
                    .observing(store.subagent_upsert(id, *record))
                    .await
                    .map(drop)
            }
            Action::Map {
                parent_ref,
                subagent,
            } => {
                store.map_subagent_parent(&parent_ref, &subagent);
                Ok(())
            }
            Action::Sample { subagent, sample } => process
                .observing(store.context_sample(id, Some(subagent), sample))
                .await
                .map(drop),
            Action::Event { kind, data } => process.observing(store.event(id, kind, &data)).await,
        };
        if outcome.is_err() {
            tracker.disable();
            let _ = process
                .observing(store.event(
                    id,
                    "subagent_tracking_disabled_v1",
                    &json!({"reason":"write_failed"}),
                ))
                .await;
            return Ok(());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Redacted frames of the 2026-12-11 live probe (Claude Code 2.1.322):
    /// a root background child that spawns a synchronous grandchild.
    const PROBE: &str = include_str!("../tests/fixtures/claude_subagents_probe.ndjson");

    /// Two results can follow the next turn's assistant frame. Each result
    /// supplies the finalized output count only for its own root message.
    #[test]
    fn root_context_matches_interleaved_probe_results() {
        let mut root = RootContext::default();
        let samples: Vec<_> = PROBE
            .lines()
            .enumerate()
            .filter_map(|(index, line)| {
                let frame = serde_json::from_str(line).unwrap();
                root.observe(&frame, index as f64)
            })
            .collect();
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].used_tokens, Some(8_165));
        assert_eq!(samples[1].used_tokens, Some(8_887));
        assert!(
            samples
                .iter()
                .all(|sample| sample.window_tokens == Some(1_000_000))
        );
        assert!(root.flush(30.0).is_none());
    }

    /// A result missing per-iteration usage cannot consume another turn's
    /// assistant message before the result that identifies it arrives.
    #[test]
    fn root_context_defers_ambiguous_interleaved_result_without_iterations() {
        let mut root = RootContext::default();
        let mut frames = PROBE
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap());
        for (index, frame) in frames.by_ref().take(26).enumerate() {
            assert!(root.observe(&frame, index as f64).is_none());
        }
        let mut first_result = frames.next().unwrap();
        first_result["usage"]
            .as_object_mut()
            .unwrap()
            .remove("iterations");
        assert!(root.observe(&first_result, 26.0).is_none());

        let second_result = frames.next().unwrap();
        let sample = root.observe(&second_result, 27.0).unwrap();
        assert_eq!(sample.at, 27.0);
        assert_eq!(sample.used_tokens, Some(8_887));
        assert_eq!(sample.window_tokens, Some(1_000_000));
        assert!(root.flush(28.0).is_none());
    }

    /// Builds one top-level assistant frame with cached input.
    fn root_assistant(id: &str, model: &str, output: i64) -> Value {
        json!({"type":"assistant","parent_tool_use_id":null,
            "message":{"id":id,"model":model,
                "usage":{"input_tokens":10,"cache_creation_input_tokens":200,
                    "cache_read_input_tokens":3000,"output_tokens":output}}})
    }

    /// A larger child window and session totals cannot affect root context.
    /// On finish without a result the parser reuses a reported same-model window.
    #[test]
    fn root_context_uses_only_the_root_model_window() {
        let mut root = RootContext::default();
        root.observe(&root_assistant("first", "root-model", 40), 1.0);
        let mut child = root_assistant("child", "child-model", 60);
        child["parent_tool_use_id"] = json!("agent-tool-call");
        root.observe(&child, 2.0);
        let result = json!({"type":"result","usage":{"input_tokens":99999,"output_tokens":500},
            "modelUsage":{"child-model":{"contextWindow":1000000},
                "provider-root-model":{"canonicalModel":"root-model","contextWindow":200000}}});
        let sample = root.observe(&result, 3.0).unwrap();
        assert_eq!(sample.used_tokens, Some(3_250));
        assert_eq!(sample.window_tokens, Some(200_000));
        assert_eq!(sample.source, "claude_message_usage");
        root.observe(&root_assistant("second", "root-model", 41), 4.0);
        let sample = root.flush(5.0).unwrap();
        assert_eq!(sample.used_tokens, Some(3_251));
        assert_eq!(sample.window_tokens, Some(200_000));

        root.observe(&root_assistant("third", "switched-model", 4), 6.0);
        let sample = root.observe(&result, 7.0).unwrap();
        assert_eq!(sample.used_tokens, Some(3_214));
        assert_eq!(sample.window_tokens, None);
        assert!(root.observe(&result, 8.0).is_none());
    }

    /// Rejects inconsistent model aliases, incomplete usage and integer overflow.
    #[test]
    fn root_context_preserves_unknown_and_rejects_bad_counts() {
        let mut root = RootContext::default();
        let result = json!({"type":"result","modelUsage":{
            "one":{"canonicalModel":"root","contextWindow":100000},
            "two":{"canonicalModel":"root","contextWindow":200000}}});
        root.observe(&root_assistant("m1", "root", 10), 1.0);
        assert_eq!(root.observe(&result, 2.0).unwrap().window_tokens, None);

        let mut frame = root_assistant("m2", "root", i64::MAX);
        root.observe(&frame, 3.0);
        assert!(root.observe(&result, 4.0).is_none());

        frame["message"]["usage"] = json!({"input_tokens":4,"output_tokens":12});
        root.observe(&frame, 5.0);
        frame["message"]["id"] = json!("m3");
        frame["message"]["usage"]["cache_read_input_tokens"] = json!(-1);
        root.observe(&frame, 6.0);
        assert!(root.observe(&result, 7.0).is_none());
    }

    /// Does not apply ambiguous iteration output to another turn or flush a
    /// measurement from before a root compaction.
    #[test]
    fn root_context_handles_ambiguous_iterations_and_compaction() {
        let mut root = RootContext::default();
        root.observe(&root_assistant("m1", "root", 10), 1.0);
        root.observe(&root_assistant("m2", "root", 20), 2.0);
        let result = json!({"type":"result","usage":{"iterations":[{"type":"message",
            "input_tokens":10,"cache_creation_input_tokens":200,
            "cache_read_input_tokens":3000,"output_tokens":500}]}});
        assert!(root.observe(&result, 3.0).is_none());
        let sample = root.flush(4.0).unwrap();
        assert_eq!(sample.used_tokens, Some(3_230));
        assert_eq!(sample.window_tokens, None);

        root.observe(&root_assistant("m3", "root", 30), 5.0);
        let boundary = json!({"type":"system","subtype":"compact_boundary",
            "compact_metadata":{"trigger":"auto","pre_tokens":180000}});
        let sample = root.observe(&boundary, 6.0).unwrap();
        assert_eq!(sample.kind, "compaction");
        assert_eq!(sample.pre_compaction_tokens, Some(180_000));
        assert_eq!(sample.trigger.as_deref(), Some("auto"));
        assert_eq!(sample.used_tokens, None);
        assert!(root.flush(7.0).is_none());
    }

    fn run(tracker: &mut Tracker, frames: &str) -> Vec<Action> {
        let mut actions = Vec::new();
        for (index, line) in frames.lines().enumerate() {
            let frame: Value = serde_json::from_str(line).unwrap();
            let parent = frame
                .get("parent_tool_use_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .map(str::to_owned);
            actions.extend(tracker.observe(&frame, parent.as_deref(), 100.0 + index as f64));
        }
        actions
    }

    fn last_rows(actions: &[Action]) -> BTreeMap<String, SubagentRecord> {
        let mut rows = BTreeMap::new();
        for action in actions {
            if let Action::Upsert(record) = action {
                rows.insert(record.native_ref.clone(), (**record).clone());
            }
        }
        rows
    }

    /// The probe yields a tracked child (background, streamed, summed usage)
    /// and its grandchild (from system frames), both completed with reports.
    #[test]
    fn probe_frames_track_child_and_grandchild() {
        let mut tracker = Tracker::new();
        let actions = run(&mut tracker, PROBE);
        assert!(matches!(&actions[0], Action::Event { kind, data }
            if *kind == TRACKING_EVENT && data["tracking"] == TRACKING_CLAUDE_V1));
        let rows = last_rows(&actions);
        assert_eq!(rows.len(), 2, "{rows:?}");
        let child = &rows["toolu_child"];
        assert_eq!(child.parent, None);
        assert_eq!(child.depth, 1);
        assert_eq!(child.harness, "claude");
        assert_eq!(child.label.as_deref(), Some("probe child"));
        assert_eq!(child.role.as_deref(), Some("general-purpose"));
        assert_eq!(child.model.as_deref(), Some("claude-haiku-5-5"));
        assert_eq!(child.background, Some(true));
        assert_eq!(child.status, "completed");
        assert_eq!(child.transcript_complete, Some(true));
        assert!(
            child
                .task
                .as_deref()
                .unwrap()
                .starts_with("Call mcp__probe__echo")
        );
        assert!(
            child
                .final_answer
                .as_deref()
                .unwrap()
                .starts_with("Child echo returned")
        );
        let usage = child.usage.as_ref().unwrap();
        // Three distinct streamed messages: 4445/0, 1029/4445, 392/5474 (+2 in, +out).
        assert_eq!(usage.cache_write_tokens, Some(4445 + 1029 + 392));
        assert_eq!(usage.cache_read_tokens, Some(4445 + 5474));
        assert_eq!(usage.input_tokens, Some(6));
        assert_eq!(usage.source, "claude_tool_result");
        let grandchild = &rows["toolu_grandchild"];
        assert_eq!(grandchild.parent.as_deref(), Some(child.id.as_str()));
        assert_eq!(grandchild.depth, 2);
        assert_eq!(grandchild.background, Some(false));
        assert_eq!(grandchild.status, "completed");
        assert_eq!(
            grandchild.final_answer.as_deref(),
            Some("echo: {\"text\": \"grandchild\"}")
        );
        assert_eq!(grandchild.transcript_complete, Some(false));
        assert_eq!(grandchild.usage.as_ref().unwrap().total_tokens, Some(5349));
        // Nested rows of the child are attributed; the background child is a wait source.
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, Action::Map { parent_ref, subagent }
            if parent_ref == "toolu_child" && *subagent == child.id))
        );
        let background: Vec<_> = actions
            .iter()
            .filter_map(|a| match a {
                Action::Event { kind, data }
                    if *kind == agent_run_store::worker_wait::BACKGROUND_EVENT =>
                {
                    Some(data["state"].as_str().unwrap().to_owned())
                }
                _ => None,
            })
            .collect();
        assert_eq!(background, ["started", "finished"]);
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, Action::Sample { subagent, sample }
            if *subagent == child.id && sample.used_tokens == Some(2 + 392 + 5474 + 2)))
        );
    }

    /// Without the `Agent` tool in `system/init` nothing is tracked, and
    /// nested spawns of unknown parents never create rows (closed world).
    #[test]
    fn opt_out_and_unknown_parents_stay_untracked() {
        let mut tracker = Tracker::new();
        let without = PROBE.replace("\"Task\",", "");
        assert!(run(&mut tracker, &without).is_empty());
        let mut tracker = Tracker::new();
        let init = json!({"type":"system","subtype":"init","tools":["Agent"]});
        assert_eq!(tracker.observe(&init, None, 1.0).len(), 1);
        let nested = json!({"type":"assistant","parent_tool_use_id":"toolu_foreign","message":{
            "id":"m","content":[{"type":"tool_use","id":"toolu_x","name":"Agent","input":{}}]}});
        assert!(
            tracker
                .observe(&nested, Some("toolu_foreign"), 2.0)
                .is_empty()
        );
        let orphan = json!({"type":"system","subtype":"task_started","task_id":"t1",
            "tool_use_id":"toolu_y","parent_task_id":"unknown"});
        assert!(tracker.observe(&orphan, None, 3.0).is_empty());
    }

    /// A synchronous root spawn completes from its hand-back; an error result
    /// marks it errored; the row limit truncates once.
    #[test]
    fn sync_handback_error_and_limits() {
        let mut tracker = Tracker::new();
        tracker.observe(
            &json!({"type":"system","subtype":"init","tools":["Task"]}),
            None,
            1.0,
        );
        let spawn = |id: &str| {
            json!({"type":"assistant","message":{"id":format!("m-{id}"),
            "content":[{"type":"tool_use","id":id,"name":"Task","input":{"description":"d","prompt":"p"}}]}})
        };
        let result = |id: &str, error: bool| {
            json!({"type":"user","message":{"content":[{
            "type":"tool_result","tool_use_id":id,"is_error":error,"content":[{"type":"text",
            "text":"[Subagent hand-back] preamble. The report follows:\n  line one\n  line two\nagentId: abc\n<usage>subagent_tokens: 9</usage>"}]}]}})
        };
        tracker.observe(&spawn("toolu_a"), None, 2.0);
        tracker.observe(&spawn("toolu_b"), None, 2.0);
        let rows = last_rows(&tracker.observe(&result("toolu_a", false), None, 5.0));
        assert_eq!(rows["toolu_a"].status, "completed");
        assert_eq!(
            rows["toolu_a"].final_answer.as_deref(),
            Some("line one\nline two")
        );
        assert_eq!(rows["toolu_a"].active_seconds, Some(3.0));
        let rows = last_rows(&tracker.observe(&result("toolu_b", true), None, 6.0));
        assert_eq!(rows["toolu_b"].status, "errored");
        for index in 2..MAX_ROWS {
            tracker.observe(&spawn(&format!("toolu_{index}")), None, 7.0);
        }
        let over = tracker.observe(&spawn("toolu_over"), None, 8.0);
        assert!(matches!(&over[..], [Action::Event { kind, .. }] if *kind == TRUNCATED_EVENT));
        assert!(tracker.observe(&spawn("toolu_over2"), None, 9.0).is_empty());
    }
}
