//! Work metrics v1 and tool timing of one execution's journal
//! (`docs/task-records.md` sections 5.2, 6 and 7).
//!
//! The input is the execution's transcript rows across all attempts. Tool
//! calls are normalized by `(attempt, native tool id)`, Run's own worker
//! protocol tools and Claude subagent rows are excluded, and every call is
//! mapped to a class through a per-harness tool table. Only counts and
//! durations leave this module; tool input never does.

pub mod shell;

use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

/// Result bytes at or above which a call output counts as huge.
pub const HUGE_OUTPUT_BYTES: u64 = 20_000;
/// Range length assumed for a read tool call that gives only `offset`.
pub const DEFAULT_READ_LINES: u64 = 2000;
/// Known range lengths below this count as short ranged reads.
pub const SHORT_RANGE_LINES: u64 = 400;

/// The harness that produced the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Harness {
    /// Claude Code (also GLM through Claude Code).
    ClaudeCode,
    /// The Codex app server.
    Codex,
    /// The OpenCode server.
    OpenCode,
}

impl Harness {
    /// Record spelling (section 3).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
            Self::OpenCode => "opencode",
        }
    }
}

/// One transcript row of the execution.
#[derive(Debug, Clone, Default)]
pub struct JournalRow {
    /// Journal order.
    pub seq: i64,
    /// Owning attempt.
    pub attempt: Option<String>,
    /// Unix seconds.
    pub at: f64,
    /// Transcript role.
    pub role: String,
    /// Tool name.
    pub name: Option<String>,
    /// Row content (tool rows only).
    pub content: Option<String>,
    /// Native tool id.
    pub raw_ref: Option<String>,
    /// Tool error flag.
    pub error: Option<bool>,
    /// Whether the row holds the complete body.
    pub content_complete: Option<bool>,
    /// Model-response reference.
    pub turn_ref: Option<String>,
    /// Parent tool of a Claude subagent row.
    pub parent_ref: Option<String>,
}

/// Execution facts the metrics depend on.
#[derive(Debug, Clone)]
pub struct Inputs {
    /// Harness of the execution.
    pub harness: Harness,
    /// Working directory used to resolve relative paths.
    pub workdir: PathBuf,
    /// Task-specific TMPDIR, when one was requested.
    pub tmpdir: Option<PathBuf>,
    /// `agents.started_at`.
    pub started_at: Option<f64>,
    /// `agents.finished_at`.
    pub finished_at: f64,
    /// Whether the execution journals `turn_ref` (section 7.1).
    pub turn_refs: bool,
}

/// The `work` object of a task record; every key is always present.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Work {
    pub tool_calls: Option<u64>,
    pub failed_tool_calls: Option<u64>,
    pub turns_with_tools: Option<u64>,
    pub batched_turns: Option<u64>,
    pub seq_single_reads: Option<u64>,
    pub reads: Option<u64>,
    pub ranged_reads: Option<u64>,
    pub short_ranged_reads: Option<u64>,
    pub median_range_lines: Option<f64>,
    pub rereads: Option<u64>,
    pub max_same_file_reads: Option<u64>,
    pub edits: Option<u64>,
    pub shell_calls: Option<u64>,
    pub shell_reads: Option<u64>,
    pub shell_log_reads: Option<u64>,
    pub shell_searches: Option<u64>,
    pub shell_edits: Option<u64>,
    pub shell_unparsed: Option<u64>,
    pub test_runs: Option<u64>,
    pub test_reruns_without_edit: Option<u64>,
    pub polls: Option<u64>,
    pub huge_outputs: Option<u64>,
}

/// Metrics plus the journal-derived timing inputs of the record.
#[derive(Debug, Clone, PartialEq)]
pub struct Measured {
    /// The `work` object.
    pub work: Work,
    /// Union of tool intervals in milliseconds, when the execution started.
    pub tool_ms: Option<f64>,
    /// `call_at` of the first edit event.
    pub first_edit_at: Option<f64>,
    /// Distinct model responses, when turn references are journaled.
    pub model_calls: Option<u64>,
}

/// Class of one tool call (section 6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToolClass {
    Read,
    Search,
    List,
    Edit,
    Shell,
    PollOutput,
    Other,
}

/// Maps a journaled tool name to its class.
fn tool_class(harness: Harness, name: &str) -> ToolClass {
    match harness {
        Harness::ClaudeCode => match name {
            "Read" | "NotebookRead" => ToolClass::Read,
            "Grep" => ToolClass::Search,
            "Glob" | "LS" => ToolClass::List,
            "Edit" | "MultiEdit" | "Write" | "NotebookEdit" => ToolClass::Edit,
            "Bash" => ToolClass::Shell,
            "BashOutput" | "TaskOutput" => ToolClass::PollOutput,
            _ => ToolClass::Other,
        },
        Harness::OpenCode => match name {
            "read" => ToolClass::Read,
            "grep" => ToolClass::Search,
            "glob" | "list" => ToolClass::List,
            "edit" | "write" | "patch" | "multiedit" => ToolClass::Edit,
            // OpenCode 2.x names its shell permission `shell`; both spellings
            // classify as shell until a live fixture confirms the tool name.
            "bash" | "shell" => ToolClass::Shell,
            _ => ToolClass::Other,
        },
        Harness::Codex => match name {
            "file_change" => ToolClass::Edit,
            "command" => ToolClass::Shell,
            _ => ToolClass::Other,
        },
    }
}

/// Whether a tool belongs to Run's own worker protocol (section 6.1).
pub fn is_worker_protocol(harness: Harness, name: &str) -> bool {
    match harness {
        Harness::ClaudeCode => name.starts_with("mcp__agent_run_worker__"),
        Harness::Codex => name.starts_with("agent_run_worker/"),
        Harness::OpenCode => name.starts_with("agent_run_worker_"),
    }
}

/// The result of one call.
#[derive(Debug, Clone)]
struct CallResult {
    at: f64,
    error: Option<bool>,
    bytes: u64,
    complete: bool,
}

/// One normalized tool call.
#[derive(Debug, Clone)]
struct Call {
    attempt: Option<String>,
    name: Option<String>,
    input: String,
    order: i64,
    call_at: f64,
    last_call_seq: i64,
    turn_ref: Option<String>,
    result: Option<CallResult>,
}

/// Concatenates the last run of consecutive non-empty chunks.
fn last_run(chunks: &[(i64, &str)]) -> String {
    let mut runs: Vec<Vec<&str>> = Vec::new();
    let mut previous: Option<i64> = None;
    for (seq, content) in chunks {
        if content.is_empty() {
            previous = None;
            continue;
        }
        match (previous, runs.last_mut()) {
            (Some(prior), Some(run)) if *seq == prior + 1 => run.push(content),
            _ => runs.push(vec![content]),
        }
        previous = Some(*seq);
    }
    runs.pop().map(|run| run.concat()).unwrap_or_default()
}

/// Normalizes tool rows into calls (section 6.1), keeping journal order.
fn normalize_calls(rows: &[JournalRow]) -> Vec<Call> {
    #[derive(Default)]
    struct Group<'a> {
        call_rows: Vec<&'a JournalRow>,
        result_rows: Vec<&'a JournalRow>,
    }
    let mut groups: BTreeMap<(Option<String>, String), Group<'_>> = BTreeMap::new();
    for row in rows {
        if !matches!(row.role.as_str(), "tool_call" | "tool_result") {
            continue;
        }
        let key = match row.raw_ref.as_deref().filter(|r| !r.is_empty()) {
            Some(raw) => (row.attempt.clone(), raw.to_owned()),
            None => (None, format!("\0row:{}", row.seq)),
        };
        let group = groups.entry(key).or_default();
        if row.role == "tool_call" {
            group.call_rows.push(row);
        } else {
            group.result_rows.push(row);
        }
    }
    let mut calls: Vec<Call> = groups
        .into_values()
        .filter(|group| !group.call_rows.is_empty())
        .map(|group| {
            let name = group
                .call_rows
                .iter()
                .chain(group.result_rows.iter())
                .filter(|row| row.role == "tool_call")
                .filter_map(|row| row.name.clone())
                .next_back()
                .or_else(|| group.result_rows.iter().find_map(|row| row.name.clone()));
            let chunks: Vec<(i64, &str)> = group
                .call_rows
                .iter()
                .map(|row| (row.seq, row.content.as_deref().unwrap_or("")))
                .collect();
            let order = group
                .call_rows
                .iter()
                .chain(group.result_rows.iter())
                .map(|row| row.seq)
                .min()
                .unwrap_or_default();
            let call_at = group
                .call_rows
                .iter()
                .map(|row| row.at)
                .fold(f64::NEG_INFINITY, f64::max);
            let last_call_seq = group
                .call_rows
                .iter()
                .map(|row| row.seq)
                .max()
                .unwrap_or(order);
            let turn_ref = group
                .call_rows
                .iter()
                .filter_map(|row| row.turn_ref.clone())
                .next_back();
            let result = group.result_rows.first().map(|first| {
                let mut bytes = 0u64;
                let mut complete = first.content_complete != Some(false);
                // Consecutive chunks of the first result form its body.
                let chunks = group.result_rows.iter().filter(|row| row.seq >= first.seq);
                for (expected, row) in (first.seq..).zip(chunks) {
                    if row.seq != expected {
                        break;
                    }
                    bytes += row.content.as_deref().map_or(0, |c| c.len() as u64);
                    complete &= row.content_complete != Some(false);
                }
                CallResult {
                    at: first.at,
                    error: first.error,
                    bytes,
                    complete,
                }
            });
            Call {
                attempt: group.call_rows[0].attempt.clone(),
                name,
                input: last_run(&chunks),
                order,
                call_at,
                last_call_seq,
                turn_ref,
                result,
            }
        })
        .collect();
    calls.sort_by_key(|call| call.order);
    calls
}

/// Whether a normalized path is scratch (section 6.4).
fn is_scratch(path: &str, tmpdir: Option<&Path>) -> bool {
    if path == shell::UNKNOWN {
        return false;
    }
    let under = |root: &str| {
        let root = root.trim_end_matches('/');
        path == root || path.starts_with(&format!("{root}/"))
    };
    tmpdir.is_some_and(|tmp| under(&tmp.to_string_lossy()))
        || ["/tmp", "/var/tmp", "/dev", "/proc"]
            .iter()
            .any(|root| under(root))
        || path.split('/').any(|component| component == ".scratch")
}

/// One event on the read/edit/test timeline.
#[derive(Debug, Clone)]
enum Event {
    Read {
        path: String,
        range: Option<Option<u64>>,
    },
    Edit {
        targets: Vec<String>,
        at: f64,
    },
    Test {
        key: String,
    },
}

/// Per-call classification outcome used by the counters.
#[derive(Default)]
struct CallFacts {
    read_like: bool,
}

/// String field of a JSON tool input.
fn field<'a>(input: &'a Value, names: &[&str]) -> Option<&'a str> {
    names
        .iter()
        .find_map(|name| input.get(*name).and_then(Value::as_str))
        .filter(|value| !value.is_empty())
}

/// Every string in a JSON value, for patch scanning.
fn strings(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(text) => out.push(text.clone()),
        Value::Array(items) => items.iter().for_each(|item| strings(item, out)),
        Value::Object(map) => map.values().for_each(|item| strings(item, out)),
        _ => {}
    }
}

/// A nonnegative integer JSON field, accepting numeric strings.
fn count_field(input: &Value, name: &str) -> Option<Option<u64>> {
    let value = input.get(name)?;
    if value.is_null() {
        return None;
    }
    Some(
        value
            .as_u64()
            .or_else(|| value.as_f64().filter(|v| *v >= 0.0).map(|v| v as u64))
            .or_else(|| value.as_str().and_then(|v| v.trim().parse().ok())),
    )
}

/// Computes the work metrics and journal timing of one execution.
pub fn measure(inputs: &Inputs, rows: &[JournalRow]) -> Measured {
    let own: Vec<JournalRow> = rows
        .iter()
        .filter(|row| row.parent_ref.is_none())
        .cloned()
        .collect();
    let model_calls = inputs.turn_refs.then(|| {
        own.iter()
            .filter(|row| matches!(row.role.as_str(), "assistant" | "tool_call"))
            .filter_map(|row| row.turn_ref.as_deref())
            .collect::<BTreeSet<_>>()
            .len() as u64
    });
    let tmpdir = inputs.tmpdir.as_deref();
    let scratch = |path: &str| is_scratch(path, tmpdir);
    let calls: Vec<Call> = normalize_calls(&own)
        .into_iter()
        .filter(|call| {
            !call
                .name
                .as_deref()
                .is_some_and(|name| is_worker_protocol(inputs.harness, name))
        })
        .collect();

    let mut work = Work::default();
    let mut failed = 0u64;
    let mut huge = 0u64;
    let mut shell_calls = 0u64;
    let mut shell_unparsed = 0u64;
    let mut shell_reads = 0u64;
    let mut shell_log_reads = 0u64;
    let mut shell_searches = 0u64;
    let mut shell_edits = 0u64;
    let mut test_runs = 0u64;
    let mut polls = 0u64;
    let mut polled_ids: BTreeSet<String> = BTreeSet::new();
    let mut timeline: Vec<Event> = Vec::new();
    let mut facts: Vec<CallFacts> = Vec::with_capacity(calls.len());

    for call in &calls {
        let mut fact = CallFacts::default();
        if let Some(result) = &call.result {
            if result.error == Some(true) {
                failed += 1;
            }
            if result.bytes >= HUGE_OUTPUT_BYTES || !result.complete {
                huge += 1;
            }
        }
        let class = tool_class(inputs.harness, call.name.as_deref().unwrap_or(""));
        let json: Value = if inputs.harness == Harness::Codex && class == ToolClass::Shell {
            Value::Null
        } else {
            serde_json::from_str(&call.input).unwrap_or(Value::Null)
        };
        let resolve = |path: &str| shell::normalize(path, &inputs.workdir);
        match class {
            ToolClass::Read => {
                fact.read_like = true;
                if let Some(path) = field(&json, &["file_path", "filePath", "notebook_path"]) {
                    let path = resolve(path);
                    if !scratch(&path) {
                        let offset = count_field(&json, "offset");
                        let limit = count_field(&json, "limit");
                        let range = match (offset, limit) {
                            (None, None) => None,
                            (_, Some(limit)) => Some(limit),
                            (Some(_), None) => Some(Some(DEFAULT_READ_LINES)),
                        };
                        timeline.push(Event::Read { path, range });
                    }
                }
            }
            ToolClass::Search | ToolClass::List => fact.read_like = true,
            ToolClass::Edit => {
                let mut targets: Vec<String> = Vec::new();
                if inputs.harness == Harness::Codex {
                    for change in json["changes"].as_array().into_iter().flatten() {
                        for key in ["path", "movePath"] {
                            if let Some(path) = change.get(key).and_then(Value::as_str) {
                                targets.push(resolve(path));
                            }
                        }
                    }
                } else if call.name.as_deref() == Some("patch") {
                    let mut texts = Vec::new();
                    strings(&json, &mut texts);
                    for text in texts {
                        targets.extend(shell::patch_targets(&text).iter().map(|p| resolve(p)));
                    }
                } else if let Some(path) = field(&json, &["file_path", "filePath", "notebook_path"])
                {
                    targets.push(resolve(path));
                }
                if targets.iter().any(|t| !scratch(t)) {
                    timeline.push(Event::Edit {
                        targets,
                        at: call.call_at,
                    });
                }
            }
            ToolClass::PollOutput => {
                if let Some(id) = field(&json, &["bash_id", "task_id", "shell_id"])
                    && !polled_ids.insert(id.to_owned())
                {
                    polls += 1;
                }
            }
            ToolClass::Shell => {
                shell_calls += 1;
                let command = if inputs.harness == Harness::Codex {
                    call.input.clone()
                } else {
                    field(&json, &["command"]).unwrap_or_default().to_owned()
                };
                match shell::classify(&command, &inputs.workdir, &scratch) {
                    shell::Analysis::Unparsed => shell_unparsed += 1,
                    shell::Analysis::Parsed(segments) => {
                        fact.read_like = !segments.is_empty()
                            && segments.iter().all(|s| {
                                matches!(s.class, shell::Class::Read | shell::Class::Search)
                            });
                        let mut tested = false;
                        let mut polled = false;
                        for segment in segments {
                            let any_live = segment
                                .targets
                                .iter()
                                .any(|t| t == shell::UNKNOWN || !scratch(t));
                            match segment.class {
                                shell::Class::Read => {
                                    if any_live {
                                        shell_reads += 1;
                                    } else if !segment.targets.is_empty() {
                                        shell_log_reads += 1;
                                    }
                                    for target in &segment.targets {
                                        if target == shell::UNKNOWN || !scratch(target) {
                                            timeline.push(Event::Read {
                                                path: target.clone(),
                                                range: segment.range.map(|r| r.lines),
                                            });
                                        }
                                    }
                                }
                                shell::Class::Search => {
                                    if segment.implicit_target
                                        || segment.targets.iter().any(|t| !scratch(t))
                                    {
                                        shell_searches += 1;
                                    } else if !segment.targets.is_empty() {
                                        shell_log_reads += 1;
                                    }
                                }
                                shell::Class::Edit => {
                                    if any_live {
                                        shell_edits += 1;
                                        timeline.push(Event::Edit {
                                            targets: segment.targets.clone(),
                                            at: call.call_at,
                                        });
                                    }
                                }
                                shell::Class::ApplyPatch => {
                                    if segment.targets.iter().any(|t| !scratch(t)) {
                                        timeline.push(Event::Edit {
                                            targets: segment.targets.clone(),
                                            at: call.call_at,
                                        });
                                    }
                                }
                                shell::Class::Test => {
                                    if !tested {
                                        tested = true;
                                        test_runs += 1;
                                        timeline.push(Event::Test { key: segment.key });
                                    }
                                }
                                shell::Class::Poll => polled = true,
                                shell::Class::Other => {}
                            }
                        }
                        if polled {
                            polls += 1;
                        }
                    }
                }
            }
            ToolClass::Other => {}
        }
        facts.push(fact);
    }

    // Reads, rereads and test reruns over the ordered timeline.
    let mut reads = 0u64;
    let mut ranged = 0u64;
    let mut short = 0u64;
    let mut lengths: Vec<u64> = Vec::new();
    let mut rereads = 0u64;
    let mut per_path: HashMap<String, u64> = HashMap::new();
    let mut last_read: HashMap<String, usize> = HashMap::new();
    let mut last_edit: HashMap<String, usize> = HashMap::new();
    let mut last_unknown_edit: Option<usize> = None;
    let mut last_any_edit: Option<usize> = None;
    let mut last_test: HashMap<String, usize> = HashMap::new();
    let mut reruns = 0u64;
    let mut edits = 0u64;
    let mut first_edit_at = None;
    for (index, event) in timeline.iter().enumerate() {
        match event {
            Event::Read { path, range } => {
                reads += 1;
                if let Some(length) = range {
                    ranged += 1;
                    if let Some(length) = length {
                        lengths.push(*length);
                        if *length < SHORT_RANGE_LINES {
                            short += 1;
                        }
                    }
                }
                if path != shell::UNKNOWN {
                    *per_path.entry(path.clone()).or_default() += 1;
                    if let Some(previous) = last_read.get(path) {
                        let blocked = last_edit
                            .get(path)
                            .copied()
                            .max(last_unknown_edit)
                            .is_some_and(|edit| edit > *previous);
                        if !blocked {
                            rereads += 1;
                        }
                    }
                    last_read.insert(path.clone(), index);
                }
            }
            Event::Edit { targets, at } => {
                edits += 1;
                first_edit_at.get_or_insert(*at);
                last_any_edit = Some(index);
                for target in targets {
                    if target == shell::UNKNOWN {
                        last_unknown_edit = Some(index);
                    } else {
                        last_edit.insert(target.clone(), index);
                    }
                }
            }
            Event::Test { key } => {
                if let Some(previous) = last_test.get(key)
                    && last_any_edit.is_none_or(|edit| edit < *previous)
                {
                    reruns += 1;
                }
                last_test.insert(key.clone(), index);
            }
        }
    }
    lengths.sort_unstable();
    let median = match lengths.len() {
        0 => None,
        n if n % 2 == 1 => Some(lengths[n / 2] as f64),
        n => Some((lengths[n / 2 - 1] as f64 + lengths[n / 2] as f64) / 2.0),
    };

    // Turns (section 7.1).
    let (turns_with_tools, batched_turns, seq_single_reads) = if inputs.turn_refs {
        let mut turns: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (index, call) in calls.iter().enumerate() {
            if let Some(turn) = call.turn_ref.as_deref() {
                turns.entry(turn).or_default().push(index);
            }
        }
        let mut ordered: Vec<&Vec<usize>> = turns.values().collect();
        ordered.sort_by_key(|members| members.iter().map(|i| calls[*i].order).min());
        let batched = ordered.iter().filter(|members| members.len() >= 2).count() as u64;
        let singles = ordered
            .windows(2)
            .filter(|pair| {
                pair[0].len() == 1
                    && pair[1].len() == 1
                    && facts[pair[0][0]].read_like
                    && facts[pair[1][0]].read_like
            })
            .count() as u64;
        (Some(turns.len() as u64), Some(batched), Some(singles))
    } else {
        (None, None, None)
    };

    let codex = inputs.harness == Harness::Codex;
    work.tool_calls = Some(calls.len() as u64);
    work.failed_tool_calls = Some(failed);
    work.turns_with_tools = turns_with_tools;
    work.batched_turns = batched_turns;
    work.seq_single_reads = seq_single_reads;
    work.reads = Some(reads);
    work.ranged_reads = Some(ranged);
    work.short_ranged_reads = Some(short);
    work.median_range_lines = median;
    work.rereads = Some(rereads);
    work.max_same_file_reads = Some(per_path.values().copied().max().unwrap_or(0));
    work.edits = Some(edits);
    work.shell_calls = Some(shell_calls);
    work.shell_reads = (!codex).then_some(shell_reads);
    work.shell_log_reads = (!codex).then_some(shell_log_reads);
    work.shell_searches = (!codex).then_some(shell_searches);
    work.shell_edits = Some(shell_edits);
    work.shell_unparsed = Some(shell_unparsed);
    work.test_runs = Some(test_runs);
    work.test_reruns_without_edit = Some(reruns);
    work.polls = Some(polls);
    work.huge_outputs = Some(huge);

    let tool_ms = inputs
        .started_at
        .map(|started| tool_union_ms(inputs, &own, &calls, started));
    Measured {
        work,
        tool_ms,
        first_edit_at,
        model_calls,
    }
}

/// Length of the union of tool intervals, clipped to the execution (section 5.2).
fn tool_union_ms(inputs: &Inputs, rows: &[JournalRow], calls: &[Call], started: f64) -> f64 {
    let finished = inputs.finished_at;
    let mut intervals: Vec<(f64, f64)> = calls
        .iter()
        .map(|call| {
            let end = match &call.result {
                Some(result) => result.at,
                None => rows
                    .iter()
                    .filter(|row| row.seq > call.last_call_seq && row.attempt == call.attempt)
                    .map(|row| row.at)
                    .next()
                    .map_or(finished, |at| at.min(finished)),
            };
            let start = call.call_at.max(started);
            (start, end.min(finished).max(start))
        })
        .filter(|(start, end)| end > start)
        .collect();
    intervals.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut total = 0.0;
    let mut current: Option<(f64, f64)> = None;
    for (start, end) in intervals {
        match current {
            Some((open, close)) if start <= close => current = Some((open, close.max(end))),
            Some((open, close)) => {
                total += close - open;
                current = Some((start, end));
            }
            None => current = Some((start, end)),
        }
    }
    if let Some((open, close)) = current {
        total += close - open;
    }
    total * 1000.0
}

#[cfg(test)]
mod tests;
