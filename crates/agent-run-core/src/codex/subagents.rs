//! Codex native subagent tracking (docs/subagent-tracking-design.md §5.1).
//!
//! [`Tracker`] is a pure state machine over app-server notifications. It
//! returns [`Action`]s that [`apply`] persists through the supervisor's
//! producer lane. Attribution is closed-world (D2): a thread becomes a
//! tracked subagent only when its `thread/started` names an already known
//! parent thread (the root included); every other foreign thread keeps the
//! sanitized diagnostic path. Tracking never fails the root: a write error
//! disables tracking for the attempt with a fixed diagnostic.

use crate::{Result, domain::AgentId, persist::Persist};
use agent_run_adapters::io::Process;
use agent_run_domain::subagents::{
    CodexCompactions, MAX_DEPTH, MAX_ROWS, MAX_TEXT_BYTES, MAX_TRANSCRIPT_BYTES,
    MAX_TRANSCRIPT_ROWS, TRUNCATED_EVENT, codex_context_used, codex_turn,
};
use agent_run_store::subagents::{ContextSample, SubagentRecord, SubagentUsage};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Pending spawn facts or early items kept for at most this many threads.
const MAX_PENDING_THREADS: usize = 256;
/// Early notifications buffered per not-yet-started thread.
const MAX_PENDING_ITEMS: usize = 64;

/// One persistence step produced by the tracker.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Action {
    /// Write the complete row snapshot.
    Upsert(Box<SubagentRecord>),
    /// Journal one transcript entry under the subagent.
    Journal {
        /// Public subagent handle.
        subagent: String,
        /// Entry to render.
        entry: Entry,
    },
    /// Append one context sample (`None` is the root thread).
    Sample {
        /// Subagent handle, `None` for the root.
        subagent: Option<String>,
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

/// A transcript entry; text is redacted by [`apply`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Entry {
    /// Assistant text of one agent message item.
    Assistant {
        /// Native item id.
        key: String,
        /// Raw text.
        text: String,
    },
    /// A tool invocation item at its start.
    ToolCall(Value),
    /// A tool item at its completion.
    ToolResult(Value),
}

/// Context-window usage of one thread, held until its turn completes.
#[derive(Debug, Clone, Default, PartialEq)]
struct Context {
    /// Tokens in the window after the last model response.
    used: Option<i64>,
    /// Model window.
    window: Option<i64>,
    compactions: CodexCompactions,
}

/// Spawn facts reported by the parent's `collabAgentToolCall`.
#[derive(Debug, Clone, Default)]
struct Spawn {
    /// Parent's native tool-call id.
    spawn_ref: Option<String>,
    /// Task prompt.
    prompt: Option<String>,
    /// Requested model.
    model: Option<String>,
    /// Requested effort.
    effort: Option<String>,
}

/// State of one tracked subagent thread.
#[derive(Debug, Clone)]
struct Thread {
    /// Row snapshot (task/final answer hold the full stored values).
    record: SubagentRecord,
    /// Whether the task changed since the last write.
    task_dirty: bool,
    /// Whether the final answer changed since the last write.
    answer_dirty: bool,
    /// Start of the running turn.
    turn_started: Option<f64>,
    /// Last agent message text of the running turn.
    last_message: Option<String>,
    /// Agent message items already journaled.
    journaled: BTreeSet<String>,
    /// Streamed agent message text not yet completed.
    streamed: BTreeMap<String, String>,
    /// Tool items whose call was journaled.
    tools: BTreeSet<String>,
    /// Held context usage.
    context: Context,
    /// Journaled content bytes.
    bytes: usize,
    /// Journaled rows.
    rows: usize,
}

/// Codex subagent tracker of one attempt.
#[derive(Debug)]
pub(crate) struct Tracker {
    /// Root native thread id.
    root: String,
    /// Tracked threads by native id.
    threads: BTreeMap<String, Thread>,
    /// Spawn facts by receiver thread id, awaiting `thread/started`.
    spawns: BTreeMap<String, Spawn>,
    /// Early notifications of not-yet-started threads.
    early: BTreeMap<String, Vec<(String, Value)>>,
    /// Root context usage held until its turn completes.
    root_context: Context,
    /// Root turn confirmed by the owning session.
    root_turn: Option<String>,
    /// Harness auto-compaction threshold, when configured.
    compact_limit: Option<i64>,
    /// Row limit reached.
    truncated: bool,
    /// Tracking disabled after a write failure.
    disabled: bool,
    /// Foreign threads that could not be attributed.
    unattributed: u64,
}

/// Generates one opaque public handle.
pub(crate) fn new_id() -> String {
    format!("sa-{}", uuid::Uuid::new_v4().simple())
}

/// Truncates `text` on a UTF-8 boundary to the stored text bound.
pub(crate) fn bounded(text: &str) -> (String, bool) {
    if text.len() <= MAX_TEXT_BYTES {
        return (text.to_owned(), true);
    }
    let mut end = MAX_TEXT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (text[..end].to_owned(), false)
}

/// A single-line, control-free label of at most `max` bytes.
pub(crate) fn label(value: Option<&Value>, max: usize) -> Option<String> {
    let text: String = value?
        .as_str()?
        .chars()
        .filter(|c| !c.is_control())
        .collect();
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Some(text[..end].to_owned())
}

/// Reads one nonnegative integer counter.
fn counter(value: &Value, key: &str) -> Option<i64> {
    value.get(key).and_then(Value::as_i64).filter(|v| *v >= 0)
}

/// Native `threadId` of a notification.
fn thread_id(params: &Value) -> Option<&str> {
    params
        .get("threadId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
}

/// Row kind from the thread's `SessionSource`; spawned children default.
fn kind_of(source: Option<&Value>) -> &'static str {
    let text = source
        .map(Value::to_string)
        .unwrap_or_default()
        .to_ascii_lowercase();
    if text.contains("review") {
        "review"
    } else if text.contains("compact") {
        "compact"
    } else if text.contains("spawn") || text.is_empty() || text.contains("subagent") {
        "spawn"
    } else {
        "other"
    }
}

/// Parent thread named by `thread/started`: `parentThreadId`, or a
/// `parent_thread_id` inside a sub-agent `source`.
fn parent_of(thread: &Value) -> Option<String> {
    thread
        .get("parentThreadId")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            find_key(
                thread.get("source")?,
                &["parent_thread_id", "parentThreadId"],
            )
        })
        .filter(|id| !id.is_empty())
}

/// Depth-first lookup of the first string under one of `keys`.
fn find_key(value: &Value, keys: &[&str]) -> Option<String> {
    match value {
        Value::Object(map) => keys
            .iter()
            .find_map(|key| map.get(*key).and_then(Value::as_str).map(str::to_owned))
            .or_else(|| map.values().find_map(|nested| find_key(nested, keys))),
        Value::Array(values) => values.iter().find_map(|nested| find_key(nested, keys)),
        _ => None,
    }
}

/// Whether a `SessionSource` names an internal sub-agent thread.
fn internal_source(source: Option<&Value>) -> bool {
    let text = source
        .map(Value::to_string)
        .unwrap_or_default()
        .to_ascii_lowercase();
    text.contains("subagent") || text.contains("sub_agent") || text.contains("review")
}

/// Status of a native `CollabAgentStatus`.
fn collab_status(status: &str) -> Option<(&'static str, Option<&'static str>)> {
    Some(match status {
        "pendingInit" => ("pending", None),
        "running" => ("running", None),
        "interrupted" => ("interrupted", None),
        "completed" => ("completed", None),
        "errored" => ("errored", None),
        "shutdown" => ("shutdown", Some("closed")),
        "notFound" => ("unknown", Some("not_found")),
        _ => return None,
    })
}

impl Tracker {
    /// A tracker for the root thread `root`.
    pub(crate) fn new(root: &str, compact_limit: Option<i64>) -> Self {
        Self {
            root: root.to_owned(),
            threads: BTreeMap::new(),
            spawns: BTreeMap::new(),
            early: BTreeMap::new(),
            root_context: Context::default(),
            root_turn: None,
            compact_limit: compact_limit.filter(|limit| *limit > 0),
            truncated: false,
            disabled: false,
            unattributed: 0,
        }
    }

    /// Stops all tracking after a persistence failure.
    pub(crate) fn disable(&mut self) {
        self.disabled = true;
        self.threads.clear();
        self.spawns.clear();
        self.early.clear();
    }

    /// Public handle of a tracked native thread.
    #[cfg(test)]
    pub(crate) fn handle(&self, native: &str) -> Option<&str> {
        self.threads.get(native).map(|t| t.record.id.as_str())
    }

    /// Observes one notification. Returns whether the tracker consumed it
    /// (a tracked subagent thread's event) and the persistence actions.
    /// Root collaboration events are inspected and never consumed. Root
    /// telemetry is observed separately after session and turn validation.
    pub(crate) fn observe(
        &mut self,
        method: &str,
        params: &Value,
        now: f64,
    ) -> (bool, Vec<Action>) {
        let mut actions = Vec::new();
        if self.disabled {
            return (false, actions);
        }
        if method == "thread/started" {
            let consumed = self.thread_started(params, now, &mut actions);
            return (consumed, actions);
        }
        let Some(thread) = thread_id(params).map(str::to_owned) else {
            return (false, actions);
        };
        if let Some(item) = params.get("item") {
            self.collab(item, now, &mut actions);
        }
        if thread == self.root {
            return (false, actions);
        }
        if !self.threads.contains_key(&thread) {
            // Possibly a child whose thread/started is still to come.
            if self.spawns.contains_key(&thread)
                && let Some(early) = self.early_slot(&thread)
                && early.len() < MAX_PENDING_ITEMS
            {
                early.push((method.to_owned(), params.clone()));
                return (true, actions);
            }
            return (false, actions);
        }
        self.child_event(&thread, method, params, now, &mut actions);
        (true, actions)
    }

    /// Bounded early-item slot of `thread`.
    fn early_slot(&mut self, thread: &str) -> Option<&mut Vec<(String, Value)>> {
        if !self.early.contains_key(thread) && self.early.len() >= MAX_PENDING_THREADS {
            return None;
        }
        Some(self.early.entry(thread.to_owned()).or_default())
    }

    /// Registers a child thread whose parent is known.
    fn thread_started(&mut self, params: &Value, now: f64, actions: &mut Vec<Action>) -> bool {
        let thread = params.get("thread").unwrap_or(&Value::Null);
        let Some(native) = thread
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty() && id.len() <= 128)
        else {
            return false;
        };
        if native == self.root || self.threads.contains_key(native) {
            return false;
        }
        let parent_native = parent_of(thread);
        let source = thread.get("source");
        let (parent, depth) = match parent_native.as_deref() {
            Some(parent) if parent == self.root => (None, 1u8),
            Some(parent) => match self.threads.get(parent) {
                Some(p) => (Some(p.record.id.clone()), p.record.depth + 1),
                None => {
                    self.unattributed(actions);
                    return false;
                }
            },
            // Internal review/compact threads of the owned root carry no parent.
            None if internal_source(source) => (None, 1u8),
            None => {
                self.unattributed(actions);
                return false;
            }
        };
        if depth > MAX_DEPTH || self.threads.len() >= MAX_ROWS {
            if !self.truncated {
                self.truncated = true;
                actions.push(Action::Event {
                    kind: TRUNCATED_EVENT,
                    data: json!({"max_rows": MAX_ROWS, "max_depth": MAX_DEPTH}),
                });
            }
            return false;
        }
        let spawn = self.spawns.remove(native).unwrap_or_default();
        let (task, task_complete) = match spawn.prompt.as_deref() {
            Some(prompt) => {
                let (task, complete) = bounded(prompt);
                (Some(task), Some(complete))
            }
            None => (None, None),
        };
        let record = SubagentRecord {
            id: new_id(),
            harness: "codex".into(),
            native_ref: native.to_owned(),
            parent,
            depth,
            kind: kind_of(source).into(),
            spawn_ref: spawn.spawn_ref,
            label: label(thread.get("agentNickname"), 128),
            role: label(thread.get("agentRole"), 128),
            model: label(thread.get("model"), 128).or(spawn.model),
            effort: label(thread.get("reasoningEffort"), 32).or(spawn.effort),
            history: if thread.get("forkedFromId").is_some_and(|v| !v.is_null()) {
                "forked"
            } else {
                "fresh"
            }
            .into(),
            fork_turns: None,
            background: None,
            task_complete,
            task,
            status: "running".into(),
            status_reason: None,
            started_at: now,
            last_activity_at: now,
            active_seconds: None,
            turn_count: 0,
            final_answer: None,
            final_answer_complete: None,
            usage: None,
            transcript_complete: Some(true),
            at: now,
        };
        self.threads.insert(
            native.to_owned(),
            Thread {
                record,
                task_dirty: true,
                answer_dirty: false,
                turn_started: None,
                last_message: None,
                journaled: BTreeSet::new(),
                streamed: BTreeMap::new(),
                tools: BTreeSet::new(),
                context: Context::default(),
                bytes: 0,
                rows: 0,
            },
        );
        self.write(native, now, actions);
        if let Some(early) = self.early.remove(native) {
            for (method, params) in early {
                self.child_event(native, &method, &params, now, actions);
            }
        }
        true
    }

    /// Spawn facts and status reports carried by `collabAgentToolCall` and
    /// `subAgentActivity` items of any known thread (the root included).
    fn collab(&mut self, item: &Value, now: f64, actions: &mut Vec<Action>) {
        match item.get("type").and_then(Value::as_str) {
            Some("collabAgentToolCall") => {
                let receivers: Vec<String> = item
                    .get("receiverThreadIds")
                    .and_then(Value::as_array)
                    .map(|ids| {
                        ids.iter()
                            .filter_map(Value::as_str)
                            .filter(|id| !id.is_empty() && id.len() <= 128)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                if item.get("tool").and_then(Value::as_str) == Some("spawnAgent") {
                    for receiver in &receivers {
                        let spawn = Spawn {
                            spawn_ref: label(item.get("id"), 128),
                            prompt: item
                                .get("prompt")
                                .and_then(Value::as_str)
                                .filter(|p| !p.trim().is_empty())
                                .map(str::to_owned),
                            model: label(item.get("model"), 128),
                            effort: label(item.get("reasoningEffort"), 32),
                        };
                        if let Some(thread) = self.threads.get_mut(receiver) {
                            if thread.record.task.is_none()
                                && let Some(prompt) = spawn.prompt.as_deref()
                            {
                                let (task, complete) = bounded(prompt);
                                thread.record.task = Some(task);
                                thread.record.task_complete = Some(complete);
                                thread.task_dirty = true;
                            }
                            if thread.record.spawn_ref.is_none() {
                                thread.record.spawn_ref = spawn.spawn_ref;
                            }
                            self.write(receiver, now, actions);
                        } else if self.spawns.len() < MAX_PENDING_THREADS
                            || self.spawns.contains_key(receiver)
                        {
                            self.spawns.insert(receiver.clone(), spawn);
                        }
                    }
                }
                if let Some(states) = item.get("agentsStates").and_then(Value::as_object) {
                    for (native, state) in states {
                        let Some((status, reason)) = state
                            .get("status")
                            .and_then(Value::as_str)
                            .and_then(collab_status)
                        else {
                            continue;
                        };
                        let message = state.get("message").and_then(Value::as_str);
                        let Some(thread) = self.threads.get_mut(native) else {
                            continue;
                        };
                        let mut changed = thread.record.status != status;
                        thread.record.status = status.into();
                        thread.record.status_reason = reason.map(str::to_owned);
                        if status == "completed"
                            && let Some(message) = message.filter(|m| !m.trim().is_empty())
                            && thread.record.final_answer.is_none()
                        {
                            let (answer, complete) = bounded(message);
                            thread.record.final_answer = Some(answer);
                            thread.record.final_answer_complete = Some(complete);
                            thread.answer_dirty = true;
                            changed = true;
                        }
                        if changed {
                            let native = native.clone();
                            self.write(&native, now, actions);
                        }
                    }
                }
            }
            Some("subAgentActivity") => {
                let Some(native) = item.get("agentThreadId").and_then(Value::as_str) else {
                    return;
                };
                let Some(thread) = self.threads.get_mut(native) else {
                    return;
                };
                if let Some(model) = label(item.get("model"), 128) {
                    thread.record.model = Some(model);
                }
                if let Some(effort) = label(item.get("reasoningEffort"), 32) {
                    thread.record.effort = Some(effort);
                }
                match item.get("kind").and_then(Value::as_str) {
                    Some("interrupted") => thread.record.status = "interrupted".into(),
                    Some("completed") if thread.record.status == "running" => {
                        thread.record.status = "completed".into()
                    }
                    _ => {}
                }
                let native = native.to_owned();
                self.write(&native, now, actions);
            }
            _ => {}
        }
    }

    /// Observes root context only in the owning session's current active turn.
    /// A fresh turn clears held usage, including when started by an RPC reply.
    pub(crate) fn observe_root_context(
        &mut self,
        active_turn: Option<&str>,
        method: &str,
        params: &Value,
        now: f64,
    ) -> Vec<Action> {
        let Some(active_turn) = active_turn else {
            return Vec::new();
        };
        if self.disabled
            || thread_id(params) != Some(self.root.as_str())
            || codex_turn(params) != Some(active_turn)
        {
            return Vec::new();
        }
        if self.root_turn.as_deref() != Some(active_turn) {
            self.root_turn = Some(active_turn.to_owned());
            self.root_context.used = None;
        }
        if self.root_context.compactions.observe(method, params) {
            self.root_context.used = None;
            return vec![Action::Sample {
                subagent: None,
                sample: self.compaction(now),
            }];
        }
        match method {
            "thread/tokenUsage/updated" => observe_usage(&mut self.root_context, params),
            "turn/completed" => {
                let sample = self.turn_sample(&self.root_context, now);
                self.root_context.used = None;
                if let Some(sample) = sample {
                    return vec![Action::Sample {
                        subagent: None,
                        sample,
                    }];
                }
            }
            _ => {}
        }
        Vec::new()
    }

    /// A turn sample from held usage, or `None` before any usage.
    fn turn_sample(&self, context: &Context, now: f64) -> Option<ContextSample> {
        context.used?;
        Some(ContextSample {
            at: now,
            kind: "turn".into(),
            used_tokens: context.used,
            window_tokens: context.window,
            compact_limit_tokens: self.compact_limit,
            pre_compaction_tokens: None,
            trigger: None,
            source: "codex_token_usage".into(),
        })
    }

    /// A compaction sample (Codex reports no token counts with it).
    fn compaction(&self, now: f64) -> ContextSample {
        ContextSample {
            at: now,
            kind: "compaction".into(),
            used_tokens: None,
            window_tokens: None,
            compact_limit_tokens: self.compact_limit,
            pre_compaction_tokens: None,
            trigger: None,
            source: "codex_compacted".into(),
        }
    }

    /// One event of a tracked child thread.
    fn child_event(
        &mut self,
        native: &str,
        method: &str,
        params: &Value,
        now: f64,
        actions: &mut Vec<Action>,
    ) {
        let compaction = self.compaction(now);
        let compact_limit = self.compact_limit;
        let Some(thread) = self.threads.get_mut(native) else {
            return;
        };
        let id = thread.record.id.clone();
        thread.record.last_activity_at = thread.record.last_activity_at.max(now);
        if thread.context.compactions.observe(method, params) {
            thread.context.used = None;
            actions.push(Action::Sample {
                subagent: Some(id),
                sample: compaction,
            });
            return;
        }
        let mut write = false;
        match method {
            "turn/started" => {
                thread.turn_started = Some(now);
                thread.last_message = None;
                write = thread.record.status != "running";
                thread.record.status = "running".into();
                thread.record.status_reason = None;
            }
            "turn/completed" => {
                let turn = params.get("turn").unwrap_or(&Value::Null);
                if let Some(items) = turn.get("items").and_then(Value::as_array) {
                    for item in items {
                        if item.get("type").and_then(Value::as_str) == Some("agentMessage") {
                            journal_message(thread, &id, item, actions);
                        }
                    }
                }
                for (key, text) in std::mem::take(&mut thread.streamed) {
                    if thread.journaled.insert(key.clone()) && !text.trim().is_empty() {
                        thread.last_message = Some(text.clone());
                        push_journal(thread, &id, Entry::Assistant { key, text }, actions);
                    }
                }
                thread.record.status = match turn.get("status").and_then(Value::as_str) {
                    Some("failed") => "errored",
                    Some("interrupted") => "interrupted",
                    _ => "completed",
                }
                .into();
                thread.record.turn_count += 1;
                if let Some(start) = thread.turn_started.take() {
                    thread.record.active_seconds =
                        Some(thread.record.active_seconds.unwrap_or(0.0) + (now - start).max(0.0));
                }
                if let Some(text) = thread.last_message.take() {
                    let (answer, complete) = bounded(&text);
                    thread.record.final_answer = Some(answer);
                    thread.record.final_answer_complete = Some(complete);
                    thread.answer_dirty = true;
                }
                if thread.context.used.is_some() {
                    actions.push(Action::Sample {
                        subagent: Some(id.clone()),
                        sample: ContextSample {
                            at: now,
                            kind: "turn".into(),
                            used_tokens: thread.context.used,
                            window_tokens: thread.context.window,
                            compact_limit_tokens: compact_limit,
                            pre_compaction_tokens: None,
                            trigger: None,
                            source: "codex_token_usage".into(),
                        },
                    });
                }
                write = true;
            }
            "thread/tokenUsage/updated" => {
                observe_usage(&mut thread.context, params);
                if let Some(total) = params.pointer("/tokenUsage/total") {
                    let usage = SubagentUsage {
                        input_tokens: counter(total, "inputTokens"),
                        output_tokens: counter(total, "outputTokens"),
                        cache_read_tokens: counter(total, "cachedInputTokens"),
                        cache_write_tokens: counter(total, "cacheWriteInputTokens"),
                        reasoning_tokens: counter(total, "reasoningOutputTokens"),
                        total_tokens: counter(total, "totalTokens"),
                        source: "token_usage_updated".into(),
                    };
                    write = thread.record.usage.as_ref() != Some(&usage);
                    thread.record.usage = Some(usage);
                }
            }
            "thread/status/changed" => {
                let status = params
                    .pointer("/status/type")
                    .or_else(|| params.get("status"))
                    .and_then(Value::as_str);
                match status {
                    Some("idle") if thread.record.status == "running" => {
                        thread.record.status = "idle".into();
                        write = true;
                    }
                    Some("active") if thread.record.status != "running" => {
                        thread.record.status = "running".into();
                        write = true;
                    }
                    Some("systemError") => {
                        thread.record.status = "errored".into();
                        write = true;
                    }
                    _ => {}
                }
            }
            "thread/closed" => {
                thread.record.status = "shutdown".into();
                thread.record.status_reason = Some("closed".into());
                write = true;
            }
            "item/agentMessage/delta" => {
                if let (Some(key), Some(delta)) = (
                    params.get("itemId").and_then(Value::as_str),
                    params.get("delta").and_then(Value::as_str),
                ) && !thread.journaled.contains(key)
                {
                    let text = thread.streamed.entry(key.to_owned()).or_default();
                    if text.len() + delta.len() <= MAX_TRANSCRIPT_BYTES {
                        text.push_str(delta);
                    }
                }
            }
            "item/started" => {
                let item = params.get("item").unwrap_or(&Value::Null);
                if super::tool_name(item).is_some()
                    && let Some(key) = item.get("id").and_then(Value::as_str)
                    && thread.tools.insert(key.to_owned())
                {
                    push_journal(thread, &id, Entry::ToolCall(item.clone()), actions);
                }
            }
            "item/completed" => {
                let item = params.get("item").unwrap_or(&Value::Null);
                if item.get("type").and_then(Value::as_str) == Some("agentMessage") {
                    journal_message(thread, &id, item, actions);
                } else if super::tool_name(item).is_some() {
                    let key = item.get("id").and_then(Value::as_str).unwrap_or_default();
                    if key.is_empty() || thread.tools.insert(key.to_owned()) {
                        push_journal(thread, &id, Entry::ToolCall(item.clone()), actions);
                    }
                    push_journal(thread, &id, Entry::ToolResult(item.clone()), actions);
                }
            }
            _ => {}
        }
        if write {
            self.write(native, now, actions);
        }
    }

    /// Queues the row snapshot, sending task and answer only when changed.
    fn write(&mut self, native: &str, now: f64, actions: &mut Vec<Action>) {
        let Some(thread) = self.threads.get_mut(native) else {
            return;
        };
        let mut record = thread.record.clone();
        record.at = now;
        if !thread.task_dirty {
            record.task = None;
        }
        if !thread.answer_dirty {
            record.final_answer = None;
        }
        thread.task_dirty = false;
        thread.answer_dirty = false;
        actions.push(Action::Upsert(Box::new(record)));
    }

    /// Counts one foreign thread; the first one records a payload-free
    /// diagnostic (its events keep the sanitized diagnostic path).
    fn unattributed(&mut self, actions: &mut Vec<Action>) {
        self.unattributed += 1;
        if self.unattributed == 1 {
            actions.push(Action::Event {
                kind: "subagent_unattributed_thread_v1",
                data: json!({}),
            });
        }
    }
}

/// Holds `tokenUsage.last` and the window of one thread.
fn observe_usage(context: &mut Context, params: &Value) {
    if let Some(used) = params
        .pointer("/tokenUsage/last")
        .and_then(codex_context_used)
    {
        context.used = Some(used);
    }
    if let Some(window) = params
        .pointer("/tokenUsage/modelContextWindow")
        .and_then(Value::as_i64)
        .filter(|w| *w > 0)
    {
        context.window = Some(window);
    }
}

/// Journals a completed agent message once and remembers it as the turn's
/// latest answer candidate.
fn journal_message(thread: &mut Thread, id: &str, item: &Value, actions: &mut Vec<Action>) {
    let Some(key) = item.get("id").and_then(Value::as_str) else {
        return;
    };
    let text = item
        .get("text")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| thread.streamed.get(key).cloned())
        .unwrap_or_default();
    thread.streamed.remove(key);
    if text.trim().is_empty() || !thread.journaled.insert(key.to_owned()) {
        return;
    }
    thread.last_message = Some(text.clone());
    push_journal(
        thread,
        id,
        Entry::Assistant {
            key: key.to_owned(),
            text,
        },
        actions,
    );
}

/// Queues one journal entry within the per-subagent transcript cap.
fn push_journal(thread: &mut Thread, id: &str, entry: Entry, actions: &mut Vec<Action>) {
    let size = match &entry {
        Entry::Assistant { text, .. } => text.len(),
        Entry::ToolCall(item) | Entry::ToolResult(item) => item.to_string().len().min(64 * 1024),
    };
    if thread.rows + 1 > MAX_TRANSCRIPT_ROWS || thread.bytes + size > MAX_TRANSCRIPT_BYTES {
        if thread.record.transcript_complete != Some(false) {
            thread.record.transcript_complete = Some(false);
            let mut record = thread.record.clone();
            record.task = None;
            record.final_answer = None;
            actions.push(Action::Upsert(Box::new(record)));
        }
        return;
    }
    thread.rows += 1;
    thread.bytes += size;
    actions.push(Action::Journal {
        subagent: id.to_owned(),
        entry,
    });
}

/// Persists tracker actions. Text is redacted with the attempt's redactor
/// first. A refused or unconfirmed write disables tracking for the attempt
/// with one fixed diagnostic and never fails the root.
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
            Action::Sample { subagent, sample } => process
                .observing(store.context_sample(id, subagent, sample))
                .await
                .map(drop),
            Action::Event { kind, data } => process.observing(store.event(id, kind, &data)).await,
            Action::Journal { subagent, entry } => {
                let (role, text, name, raw_ref, error) = match &entry {
                    Entry::Assistant { key, text } => (
                        "assistant",
                        process.redact(text),
                        None,
                        Some(key.clone()),
                        None,
                    ),
                    Entry::ToolCall(item) => (
                        "tool_call",
                        super::native_tool_input(process, item),
                        super::tool_name(item).map(|name| process.redact(&name)),
                        item.get("id").and_then(Value::as_str).map(str::to_owned),
                        None,
                    ),
                    Entry::ToolResult(item) => (
                        "tool_result",
                        process.redact(&super::native_item_output(item)),
                        super::tool_name(item).map(|name| process.redact(&name)),
                        item.get("id").and_then(Value::as_str).map(str::to_owned),
                        super::tool_error(item),
                    ),
                };
                let raw_ref = raw_ref.filter(|key| !key.is_empty() && key.len() <= 128);
                process
                    .observing(store.journal_subagent(
                        id,
                        &subagent,
                        role,
                        &text,
                        name.as_deref(),
                        raw_ref.as_deref(),
                        error,
                    ))
                    .await
            }
        };
        if outcome.is_err() {
            tracker.disable();
            // Best effort: the diagnostic itself may meet the same refusal.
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

    fn started(id: &str, parent: Option<&str>) -> Value {
        let mut thread = json!({"id": id, "model": "gpt-5.5", "reasoningEffort": "high",
            "agentNickname": "reviewer", "source": {"subagent": {"thread_spawn": {}}}});
        if let Some(parent) = parent {
            thread["parentThreadId"] = json!(parent);
        }
        json!({"thread": thread})
    }

    fn upserts(actions: &[Action]) -> Vec<&SubagentRecord> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Upsert(r) => Some(r.as_ref()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn registers_children_and_grandchildren_through_known_parents() {
        let mut t = Tracker::new("root", Some(200_000));
        let (consumed, actions) = t.observe("thread/started", &started("c1", Some("root")), 1.0);
        assert!(consumed);
        let child = upserts(&actions)[0].clone();
        assert_eq!((child.depth, child.parent.as_deref()), (1, None));
        assert_eq!(child.kind, "spawn");
        assert_eq!(child.history, "fresh");
        assert_eq!(child.label.as_deref(), Some("reviewer"));
        let (_, actions) = t.observe("thread/started", &started("g1", Some("c1")), 2.0);
        let grand = upserts(&actions)[0].clone();
        assert_eq!(grand.depth, 2);
        assert_eq!(grand.parent.as_deref(), Some(child.id.as_str()));
        // Unknown parent and parentless foreign threads stay unattributed.
        assert!(
            !t.observe("thread/started", &started("x", Some("other")), 3.0)
                .0
        );
        assert!(
            !t.observe("thread/started", &json!({"thread":{"id":"y"}}), 3.0)
                .0
        );
        assert_eq!(t.unattributed, 2);
        // Foreign thread events are not consumed.
        assert!(!t.observe("turn/started", &json!({"threadId":"x"}), 4.0).0);
    }

    #[test]
    fn spawn_task_arrives_before_or_after_thread_start() {
        let mut t = Tracker::new("root", None);
        let spawn = json!({"threadId":"root","item":{"type":"collabAgentToolCall","id":"call-1",
            "tool":"spawnAgent","receiverThreadIds":["c1"],"prompt":"review the diff"}});
        assert!(!t.observe("item/started", &spawn, 1.0).0);
        // An early child item is buffered and flushed after registration.
        assert!(
            t.observe(
                "turn/started",
                &json!({"threadId":"c1","turn":{"id":"t"}}),
                1.5
            )
            .0
        );
        let (_, actions) = t.observe("thread/started", &started("c1", Some("root")), 2.0);
        let record = upserts(&actions)[0];
        assert_eq!(record.task.as_deref(), Some("review the diff"));
        assert_eq!(record.spawn_ref.as_deref(), Some("call-1"));
        // Reverse order: thread first, spawn item later.
        t.observe("thread/started", &started("c2", Some("root")), 3.0);
        let spawn2 = json!({"threadId":"root","item":{"type":"collabAgentToolCall","id":"call-2",
            "tool":"spawnAgent","receiverThreadIds":["c2"],"prompt":"write tests"}});
        let (_, actions) = t.observe("item/completed", &spawn2, 4.0);
        assert_eq!(upserts(&actions)[0].task.as_deref(), Some("write tests"));
    }

    #[test]
    fn turns_set_status_answer_usage_and_one_sample_per_turn() {
        let mut t = Tracker::new("root", Some(244_800));
        t.observe("thread/started", &started("c1", Some("root")), 1.0);
        let id = t.handle("c1").unwrap().to_owned();
        t.observe(
            "turn/started",
            &json!({"threadId":"c1","turn":{"id":"t1"}}),
            10.0,
        );
        let (_, a) = t.observe(
            "item/completed",
            &json!({"threadId":"c1","item":{"type":"agentMessage","id":"m1","text":"draft"}}),
            11.0,
        );
        assert!(
            matches!(&a[0], Action::Journal{subagent, entry: Entry::Assistant{text,..}} if *subagent == id && text == "draft")
        );
        let usage = json!({"threadId":"c1","tokenUsage":{
            "total":{"inputTokens":100,"outputTokens":20,"totalTokens":120},
            "last":{"inputTokens":90,"outputTokens":10,"totalTokens":100},
            "modelContextWindow":272000}});
        let (_, a) = t.observe("thread/tokenUsage/updated", &usage, 12.0);
        assert_eq!(
            upserts(&a)[0].usage.as_ref().unwrap().total_tokens,
            Some(120)
        );
        // Same totals again: no write.
        assert!(
            t.observe("thread/tokenUsage/updated", &usage, 12.5)
                .1
                .is_empty()
        );
        let (_, a) = t.observe(
            "turn/completed",
            &json!({"threadId":"c1","turn":{"id":"t1","status":"completed","items":[
                {"type":"agentMessage","id":"m2","text":"final answer"}]}}),
            20.0,
        );
        let samples: Vec<_> = a
            .iter()
            .filter_map(|a| match a {
                Action::Sample { subagent, sample } => Some((subagent.clone(), sample.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].0.as_deref(), Some(id.as_str()));
        assert_eq!(samples[0].1.used_tokens, Some(100));
        assert_eq!(samples[0].1.window_tokens, Some(272_000));
        assert_eq!(samples[0].1.compact_limit_tokens, Some(244_800));
        let record = upserts(&a)[0];
        assert_eq!(record.status, "completed");
        assert_eq!(record.turn_count, 1);
        assert_eq!(record.final_answer.as_deref(), Some("final answer"));
        assert_eq!(record.active_seconds, Some(10.0));
        // Non-monotone: re-tasked child runs again, answer is not resent.
        let (_, a) = t.observe(
            "turn/started",
            &json!({"threadId":"c1","turn":{"id":"t2"}}),
            30.0,
        );
        let record = upserts(&a)[0];
        assert_eq!(record.status, "running");
        assert_eq!(record.final_answer, None);
    }

    /// Root samples require the owning turn. Both compaction forms clear usage
    /// and a second representation of the same compaction preserves fresh usage.
    #[test]
    fn root_context_sample_per_turn_and_compaction() {
        let mut tracker = Tracker::new("root", None);
        let usage = |turn| {
            json!({"threadId":"root","turnId":turn,"tokenUsage":{
                "last":{"inputTokens":5,"outputTokens":7},"modelContextWindow":1000
            }})
        };
        let completed = |turn| json!({"threadId":"root","turn":{"id":turn}});
        let legacy = json!({"threadId":"root","turnId":"t","unused":true});
        let modern =
            json!({"threadId":"root","turnId":"t","item":{"type":"contextCompaction","id":"c"}});
        assert!(
            tracker
                .observe_root_context(Some("t"), "turn/completed", &completed("t"), 1.0)
                .is_empty()
        );
        tracker.observe_root_context(Some("t"), "thread/tokenUsage/updated", &usage("t"), 2.0);
        let actions =
            tracker.observe_root_context(Some("t"), "turn/completed", &completed("t"), 3.0);
        assert!(
            matches!(&actions[..], [Action::Sample { subagent: None, sample }]
            if sample.used_tokens == Some(12) && sample.window_tokens == Some(1000))
        );

        for (first, duplicate) in [
            (("thread/compacted", &legacy), ("item/completed", &modern)),
            (("item/completed", &modern), ("thread/compacted", &legacy)),
        ] {
            let mut tracker = Tracker::new("root", None);
            tracker.observe_root_context(Some("t"), "thread/tokenUsage/updated", &usage("t"), 4.0);
            let actions = tracker.observe_root_context(Some("t"), first.0, first.1, 5.0);
            assert!(
                matches!(&actions[..], [Action::Sample { subagent: None, sample }]
                if sample.kind == "compaction" && sample.used_tokens.is_none())
            );
            assert!(
                tracker
                    .observe_root_context(Some("t"), "turn/completed", &completed("t"), 6.0)
                    .is_empty()
            );
            tracker.observe_root_context(Some("t"), "thread/tokenUsage/updated", &usage("t"), 7.0);
            assert!(
                tracker
                    .observe_root_context(Some("t"), duplicate.0, duplicate.1, 8.0)
                    .is_empty()
            );
            let actions =
                tracker.observe_root_context(Some("t"), "turn/completed", &completed("t"), 9.0);
            assert!(
                matches!(&actions[..], [Action::Sample { subagent: None, sample }]
                if sample.used_tokens == Some(12))
            );
        }
        tracker.observe_root_context(
            Some("old"),
            "thread/tokenUsage/updated",
            &usage("old"),
            10.0,
        );
        tracker.observe_root_context(Some("next"), "turn/started", &completed("next"), 11.0);
        tracker.observe_root_context(
            Some("next"),
            "thread/tokenUsage/updated",
            &usage("old"),
            12.0,
        );
        tracker.observe_root_context(None, "thread/tokenUsage/updated", &usage("next"), 13.0);
        assert!(
            tracker
                .observe_root_context(Some("next"), "turn/completed", &completed("next"), 14.0)
                .is_empty()
        );
    }

    /// Compaction clears only that child's held usage, so empty completion
    /// cannot revive the old count or disturb sibling tracking.
    #[test]
    fn child_compaction_clears_held_context_until_fresh_usage() {
        let mut tracker = Tracker::new("root", None);
        for id in ["child", "sibling"] {
            tracker.observe("thread/started", &started(id, Some("root")), 1.0);
            tracker.observe(
                "thread/tokenUsage/updated",
                &json!({"threadId":id,"turnId":"t",
                "tokenUsage":{"last":{"totalTokens":12}}}),
                2.0,
            );
        }
        let (_, actions) = tracker.observe(
            "item/completed",
            &json!({"threadId":"child","turnId":"t",
            "item":{"type":"contextCompaction","id":"c"}}),
            3.0,
        );
        assert!(
            actions
                .iter()
                .any(|action| matches!(action, Action::Sample { sample, .. }
            if sample.kind == "compaction"))
        );
        assert!(
            tracker
                .observe(
                    "thread/compacted",
                    &json!({"threadId":"child","turnId":"t"}),
                    4.0
                )
                .1
                .is_empty()
        );
        for (id, has_sample) in [("child", false), ("sibling", true)] {
            let (_, actions) = tracker.observe(
                "turn/completed",
                &json!({"threadId":id,"turn":{"id":"t"}}),
                5.0,
            );
            assert_eq!(
                actions
                    .iter()
                    .any(|action| matches!(action, Action::Sample { .. })),
                has_sample
            );
        }
    }

    #[test]
    fn agents_states_report_status_and_final_answer() {
        let mut t = Tracker::new("root", None);
        t.observe("thread/started", &started("c1", Some("root")), 1.0);
        let wait = json!({"threadId":"root","item":{"type":"collabAgentToolCall","id":"w",
            "tool":"wait","agentsStates":{"c1":{"status":"completed","message":"done: 3 bugs"}}}});
        let (_, a) = t.observe("item/completed", &wait, 5.0);
        let record = upserts(&a)[0];
        assert_eq!(record.status, "completed");
        assert_eq!(record.final_answer.as_deref(), Some("done: 3 bugs"));
        let gone = json!({"threadId":"root","item":{"type":"collabAgentToolCall","id":"w2",
            "tool":"closeAgent","agentsStates":{"c1":{"status":"shutdown"}}}});
        let (_, a) = t.observe("item/completed", &gone, 6.0);
        assert_eq!(upserts(&a)[0].status, "shutdown");
    }

    #[test]
    fn limits_truncate_without_errors() {
        let mut t = Tracker::new("root", None);
        let mut parent = "root".to_owned();
        for depth in 1..=17 {
            let id = format!("d{depth}");
            let (consumed, actions) =
                t.observe("thread/started", &started(&id, Some(&parent)), 1.0);
            if depth <= 16 {
                assert!(consumed, "depth {depth}");
            } else {
                assert!(!consumed);
                assert!(
                    actions
                        .iter()
                        .any(|a| matches!(a, Action::Event{kind, ..} if *kind == TRUNCATED_EVENT))
                );
            }
            parent = id;
        }
        let mut t = Tracker::new("root", None);
        for n in 0..MAX_ROWS {
            assert!(
                t.observe(
                    "thread/started",
                    &started(&format!("c{n}"), Some("root")),
                    1.0
                )
                .0
            );
        }
        assert!(
            !t.observe("thread/started", &started("extra", Some("root")), 1.0)
                .0
        );
    }

    #[test]
    fn transcript_cap_marks_incomplete_once() {
        let mut t = Tracker::new("root", None);
        t.observe("thread/started", &started("c1", Some("root")), 1.0);
        let big = "x".repeat(MAX_TRANSCRIPT_BYTES / 2 + 1);
        let mut incomplete = 0;
        for n in 0..3 {
            let (_, a) = t.observe(
                "item/completed",
                &json!({"threadId":"c1","item":{"type":"agentMessage","id":format!("m{n}"),"text":big}}),
                2.0,
            );
            incomplete += upserts(&a)
                .iter()
                .filter(|r| r.transcript_complete == Some(false))
                .count();
        }
        assert_eq!(incomplete, 1);
    }

    #[test]
    fn review_threads_without_parent_are_hidden_kinds() {
        let mut t = Tracker::new("root", None);
        let (consumed, a) = t.observe(
            "thread/started",
            &json!({"thread":{"id":"r1","source":{"subagent":"review"},"forkedFromId":"root"}}),
            1.0,
        );
        assert!(consumed);
        let record = upserts(&a)[0];
        assert_eq!(record.kind, "review");
        assert_eq!(record.history, "forked");
    }
}
