//! Native subagent rows, context-window samples and their read projections
//! (docs/subagent-tracking-design.md, sections 4, 6 and 7).
//!
//! Rows are written only by the supervisor's producer lane through the
//! typed writer operations `subagent_upsert` and `record_context_sample`.
//! Closure is a schema trigger: when an attempt or its execution ends, every
//! still-open row becomes terminal (pending/running ones `orphaned`).

use crate::{Record, Store};
use agent_run_domain::{
    Error, Result,
    domain::AgentId,
    error::invalid,
    subagents::{
        self as contract, ContextPointView, ContextView, SubagentItemView, SubagentRootView,
        SubagentSummaryView, SubagentUsageView, SubagentsRequest, SubagentsView,
    },
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Complete mutable state of one subagent row as the tracker observed it.
///
/// Immutable identity fields (`id`, `harness`, `native_ref`, parent, depth,
/// kind, start time) must match an existing row; the rest replaces it.
/// `task` and `final_answer` are kept when sent as `None`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentRecord {
    /// Opaque public handle (`sa-…`).
    pub id: String,
    /// `codex`, `claude` or `opencode`.
    pub harness: String,
    /// Native thread id / tool-use id; never public.
    pub native_ref: String,
    /// Parent row; `None` is the root agent.
    pub parent: Option<String>,
    /// Depth, 1..=16.
    pub depth: u8,
    /// `spawn`, `review`, `compact` or `other`.
    pub kind: String,
    /// Parent's native spawn tool-call id.
    pub spawn_ref: Option<String>,
    /// Single-line label.
    pub label: Option<String>,
    /// Single-line role.
    pub role: Option<String>,
    /// Model.
    pub model: Option<String>,
    /// Reasoning effort.
    pub effort: Option<String>,
    /// `fresh`, `forked` or `unknown`.
    pub history: String,
    /// Requested history fork.
    pub fork_turns: Option<String>,
    /// Background flag.
    pub background: Option<bool>,
    /// Redacted task; `None` keeps the stored one.
    pub task: Option<String>,
    /// Whether the task is complete.
    pub task_complete: Option<bool>,
    /// Observed status.
    pub status: String,
    /// Reason for a `shutdown`/`unknown` status (`closed`, `not_found`).
    pub status_reason: Option<String>,
    /// First observation.
    pub started_at: f64,
    /// Last observed activity.
    pub last_activity_at: f64,
    /// Sum of observed turn durations.
    pub active_seconds: Option<f64>,
    /// Completed turns.
    pub turn_count: u32,
    /// Redacted final answer; `None` keeps the stored one.
    pub final_answer: Option<String>,
    /// Whether the final answer is complete.
    pub final_answer_complete: Option<bool>,
    /// Usage counters.
    pub usage: Option<SubagentUsage>,
    /// Whether every transcript row was journaled.
    pub transcript_complete: Option<bool>,
    /// Observation time of this snapshot.
    pub at: f64,
}

/// Native cumulative usage counters of one subagent.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentUsage {
    /// Input tokens.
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
    /// `token_usage_updated` or `claude_tool_result`.
    pub source: String,
}

/// One context-window observation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextSample {
    /// Observation time.
    pub at: f64,
    /// `turn` or `compaction`.
    pub kind: String,
    /// Tokens in use.
    pub used_tokens: Option<i64>,
    /// Model window.
    pub window_tokens: Option<i64>,
    /// Auto-compaction threshold.
    pub compact_limit_tokens: Option<i64>,
    /// Tokens before a compaction.
    pub pre_compaction_tokens: Option<i64>,
    /// `auto` or `manual`.
    pub trigger: Option<String>,
    /// Source protocol.
    pub source: String,
}

/// Whether `text` is a bounded single-line label without controls.
fn single_line(text: &str, max: usize) -> bool {
    !text.is_empty() && text.len() <= max && !text.chars().any(char::is_control)
}

/// Validates every field bound before the write transaction.
fn validate_record(record: &SubagentRecord) -> Result<()> {
    let bad = |what: &str| Err(invalid(format!("invalid subagent {what}")));
    if !contract::valid_id(&record.id)
        || record
            .parent
            .as_deref()
            .is_some_and(|p| !contract::valid_id(p))
    {
        return bad("id");
    }
    if !matches!(record.harness.as_str(), "codex" | "claude" | "opencode") {
        return bad("harness");
    }
    if record.native_ref.is_empty() || record.native_ref.len() > 128 {
        return bad("native reference");
    }
    if record.depth == 0
        || record.depth > contract::MAX_DEPTH
        || (record.depth == 1) != record.parent.is_none()
    {
        return bad("depth");
    }
    if !matches!(
        record.kind.as_str(),
        "spawn" | "review" | "compact" | "other"
    ) {
        return bad("kind");
    }
    if !matches!(record.history.as_str(), "fresh" | "forked" | "unknown") {
        return bad("history");
    }
    if !matches!(
        record.status.as_str(),
        "pending"
            | "running"
            | "idle"
            | "completed"
            | "errored"
            | "interrupted"
            | "shutdown"
            | "unknown"
    ) {
        return bad("status");
    }
    if record
        .status_reason
        .as_deref()
        .is_some_and(|r| !matches!(r, "closed" | "not_found"))
    {
        return bad("status reason");
    }
    for (text, max) in [
        (&record.label, contract::MAX_LABEL_BYTES),
        (&record.role, contract::MAX_LABEL_BYTES),
        (&record.model, contract::MAX_LABEL_BYTES),
        (&record.effort, 32),
        (&record.spawn_ref, 128),
        (&record.fork_turns, 16),
    ] {
        if text.as_deref().is_some_and(|t| !single_line(t, max)) {
            return bad("label");
        }
    }
    if [&record.task, &record.final_answer].iter().any(|t| {
        t.as_ref()
            .is_some_and(|t| t.len() > contract::MAX_TEXT_BYTES)
    }) {
        return bad("text");
    }
    if !record.started_at.is_finite()
        || record.started_at < 0.0
        || !record.last_activity_at.is_finite()
        || !record.at.is_finite()
        || record
            .active_seconds
            .is_some_and(|s| !s.is_finite() || s < 0.0)
    {
        return bad("time");
    }
    if record.usage.as_ref().is_some_and(|u| {
        !matches!(
            u.source.as_str(),
            "token_usage_updated" | "claude_tool_result"
        ) || [
            u.input_tokens,
            u.output_tokens,
            u.cache_read_tokens,
            u.cache_write_tokens,
            u.reasoning_tokens,
            u.total_tokens,
        ]
        .iter()
        .any(|v| v.is_some_and(|v| v < 0))
    }) {
        return bad("usage");
    }
    Ok(())
}

/// Checks that `attempt` belongs to `execution`.
fn owned_attempt(conn: &Connection, execution: &AgentId, attempt: &str) -> Result<()> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agents WHERE id=?)",
        [execution.as_str()],
        |r| r.get(0),
    )?;
    if !exists {
        return Err(Error::NotFound(execution.to_string()));
    }
    let owned: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM attempts WHERE id=? AND agent_id=?)",
        params![attempt, execution.as_str()],
        |r| r.get(0),
    )?;
    if !owned {
        return Err(invalid("attempt is unknown or owned by another agent"));
    }
    Ok(())
}

impl Store<'_> {
    /// Inserts or updates one subagent row (writer unit of `subagent_upsert`).
    ///
    /// Returns `false` without a write when the row is already terminal (the
    /// attempt closed). A new row over the per-attempt limit, a parent from
    /// another attempt or a wrong depth are validation errors; changed
    /// immutable identity is a conflict.
    pub fn upsert_subagent(
        &mut self,
        execution: &AgentId,
        attempt: &str,
        record: &SubagentRecord,
    ) -> Result<bool> {
        validate_record(record)?;
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        owned_attempt(&tx, execution, attempt)?;
        let existing: Option<(String, String, Option<String>, u8, String, bool)> = tx
            .query_row(
                "SELECT id,harness,parent_subagent_id,depth,kind,terminal FROM subagents \
                 WHERE attempt_id=? AND native_ref=?",
                params![attempt, record.native_ref],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()?;
        let usage = record.usage.clone().unwrap_or_default();
        let source = record
            .usage
            .as_ref()
            .map_or("none", |usage| usage.source.as_str());
        let terminal = record.status == "shutdown";
        match existing {
            Some((id, harness, parent, depth, kind, closed)) => {
                if id != record.id
                    || harness != record.harness
                    || parent != record.parent
                    || depth != record.depth
                    || kind != record.kind
                {
                    return Err(Error::Conflict);
                }
                if closed {
                    tx.commit()?;
                    return Ok(false);
                }
                tx.execute(
                    "UPDATE subagents SET spawn_ref=COALESCE(?2,spawn_ref),label=?3,role=?4,model=?5,\
                     effort=?6,history=?7,fork_turns=?8,background=?9,task=COALESCE(?10,task),\
                     task_complete=COALESCE(?11,task_complete),status=?12,status_reason=?13,\
                     last_activity_at=MAX(last_activity_at,?14),active_seconds=?15,turn_count=?16,\
                     final_answer=COALESCE(?17,final_answer),\
                     final_answer_complete=COALESCE(?18,final_answer_complete),\
                     input_tokens=?19,output_tokens=?20,cache_read_tokens=?21,cache_write_tokens=?22,\
                     reasoning_tokens=?23,total_tokens=?24,usage_source=?25,transcript_complete=?26,\
                     terminal=?27,finished_at=CASE WHEN ?27 THEN MAX(?28,started_at) END,updated_at=?28 \
                     WHERE id=?1 AND terminal=0",
                    params![
                        record.id,
                        record.spawn_ref,
                        record.label,
                        record.role,
                        record.model,
                        record.effort,
                        record.history,
                        record.fork_turns,
                        record.background,
                        record.task,
                        record.task.as_ref().and(record.task_complete),
                        record.status,
                        record.status_reason,
                        record.last_activity_at,
                        record.active_seconds,
                        record.turn_count,
                        record.final_answer,
                        record.final_answer.as_ref().and(record.final_answer_complete),
                        usage.input_tokens,
                        usage.output_tokens,
                        usage.cache_read_tokens,
                        usage.cache_write_tokens,
                        usage.reasoning_tokens,
                        usage.total_tokens,
                        source,
                        record.transcript_complete,
                        terminal,
                        record.at,
                    ],
                )?;
            }
            None => {
                let count: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM subagents WHERE attempt_id=?",
                    [attempt],
                    |r| r.get(0),
                )?;
                if count as usize >= contract::MAX_ROWS {
                    return Err(invalid("subagent row limit reached"));
                }
                if let Some(parent) = &record.parent {
                    let depth: Option<u8> = tx
                        .query_row(
                            "SELECT depth FROM subagents WHERE id=? AND attempt_id=?",
                            params![parent, attempt],
                            |r| r.get(0),
                        )
                        .optional()?;
                    if depth.is_none_or(|depth| depth + 1 != record.depth) {
                        return Err(invalid("subagent parent is unknown or at another depth"));
                    }
                }
                let taken: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM subagents WHERE id=?)",
                    [&record.id],
                    |r| r.get(0),
                )?;
                if taken {
                    return Err(Error::Conflict);
                }
                tx.execute(
                    "INSERT INTO subagents(id,agent_id,attempt_id,harness,native_ref,parent_subagent_id,\
                     depth,kind,spawn_ref,label,role,model,effort,history,fork_turns,background,task,\
                     task_complete,status,status_reason,terminal,started_at,last_activity_at,finished_at,\
                     active_seconds,turn_count,final_answer,final_answer_complete,input_tokens,\
                     output_tokens,cache_read_tokens,cache_write_tokens,reasoning_tokens,total_tokens,\
                     usage_source,transcript_complete,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,\
                     ?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,MAX(?22,?23),\
                     CASE WHEN ?21 THEN MAX(?37,?22) END,?24,?25,?26,?27,?28,?29,?30,?31,?32,?33,?34,?35,?36)",
                    params![
                        record.id,
                        execution.as_str(),
                        attempt,
                        record.harness,
                        record.native_ref,
                        record.parent,
                        record.depth,
                        record.kind,
                        record.spawn_ref,
                        record.label,
                        record.role,
                        record.model,
                        record.effort,
                        record.history,
                        record.fork_turns,
                        record.background,
                        record.task,
                        record.task.as_ref().and(record.task_complete),
                        record.status,
                        record.status_reason,
                        terminal,
                        record.started_at,
                        record.last_activity_at,
                        record.active_seconds,
                        record.turn_count,
                        record.final_answer,
                        record.final_answer.as_ref().and(record.final_answer_complete),
                        usage.input_tokens,
                        usage.output_tokens,
                        usage.cache_read_tokens,
                        usage.cache_write_tokens,
                        usage.reasoning_tokens,
                        usage.total_tokens,
                        source,
                        record.transcript_complete,
                        record.at,
                        record.at,
                    ],
                )?;
            }
        }
        tx.commit()?;
        Ok(true)
    }

    /// Appends one context-window sample (writer unit of
    /// `record_context_sample`). `subagent` must be a row of the same attempt;
    /// a closed row's sample is dropped (`false`).
    pub fn record_context_sample(
        &mut self,
        execution: &AgentId,
        attempt: &str,
        subagent: Option<&str>,
        sample: &ContextSample,
    ) -> Result<bool> {
        let bad = || invalid("invalid context sample");
        if !sample.at.is_finite()
            || sample.at < 0.0
            || !matches!(sample.kind.as_str(), "turn" | "compaction")
            || !matches!(
                sample.source.as_str(),
                "codex_token_usage"
                    | "codex_compacted"
                    | "claude_message_usage"
                    | "claude_compact_boundary"
                    | "opencode_message_usage"
            )
            || (sample.source == "opencode_message_usage"
                && (subagent.is_some() || sample.kind != "turn"))
            || sample
                .trigger
                .as_deref()
                .is_some_and(|t| !matches!(t, "auto" | "manual"))
            || sample.used_tokens.is_some_and(|v| v < 0)
            || sample.pre_compaction_tokens.is_some_and(|v| v < 0)
            || sample.window_tokens.is_some_and(|v| v <= 0)
            || sample.compact_limit_tokens.is_some_and(|v| v <= 0)
            || subagent.is_some_and(|id| !contract::valid_id(id))
        {
            return Err(bad());
        }
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        owned_attempt(&tx, execution, attempt)?;
        if let Some(id) = subagent {
            let open: Option<bool> = tx
                .query_row(
                    "SELECT terminal=0 FROM subagents WHERE id=? AND attempt_id=?",
                    params![id, attempt],
                    |r| r.get(0),
                )
                .optional()?;
            match open {
                None => return Err(invalid("context sample names an unknown subagent")),
                Some(false) => {
                    tx.commit()?;
                    return Ok(false);
                }
                Some(true) => {}
            }
        }
        tx.execute(
            "INSERT INTO context_samples(agent_id,attempt_id,subagent_id,at,kind,used_tokens,\
             window_tokens,compact_limit_tokens,pre_compaction_tokens,trigger,source) \
             VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            params![
                execution.as_str(),
                attempt,
                subagent,
                sample.at,
                sample.kind,
                sample.used_tokens,
                sample.window_tokens,
                sample.compact_limit_tokens,
                sample.pre_compaction_tokens,
                sample.trigger,
                sample.source,
            ],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Subagent summary of one execution for `list_agents`/`status`.
    pub fn subagent_summary(&self, execution: &AgentId) -> Result<SubagentSummaryView> {
        summary(&self.conn, execution)
    }

    /// Root thread's current context use of one execution.
    pub fn root_context(&self, execution: &AgentId) -> Result<Option<ContextView>> {
        context(&self.conn, execution, None)
    }

    /// Root-only token usage: the combined `run_stats` row minus summed
    /// subagent usage, when any subagent usage was added to it.
    pub fn root_usage(&self, execution: &AgentId) -> Result<Option<SubagentUsageView>> {
        let added = added_usage(&self.conn, execution)?;
        let Some(added) = added else { return Ok(None) };
        let combined: Option<[Option<i64>; 6]> = self
            .conn
            .query_row(
                "SELECT input_tokens,output_tokens,cache_read_tokens,cache_write_tokens,\
                 reasoning_tokens,total_tokens FROM run_stats WHERE agent_id=?",
                [execution.as_str()],
                |r| {
                    Ok([
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ])
                },
            )
            .optional()?;
        let Some(combined) = combined else {
            return Ok(None);
        };
        let minus = |c: Option<i64>, s: Option<i64>| match (c, s) {
            (Some(c), Some(s)) if c >= s => Some(c - s),
            (Some(c), None) => Some(c),
            _ => None,
        };
        Ok(Some(SubagentUsageView {
            input_tokens: minus(combined[0], added[0]),
            output_tokens: minus(combined[1], added[1]),
            cache_read_tokens: minus(combined[2], added[2]),
            cache_write_tokens: minus(combined[3], added[3]),
            reasoning_tokens: minus(combined[4], added[4]),
            total_tokens: minus(combined[5], added[5]),
            complete: combined.iter().all(Option::is_some),
        }))
    }

    /// The public `subagents` read: one execution's tree, root context and
    /// optional history. Unknown agents or sequences are `NotFound`.
    pub fn subagents_view(&self, request: &SubagentsRequest) -> Result<SubagentsView> {
        request.validate()?;
        let record = match request.sequence {
            Some(sequence) => self
                .conn
                .query_row(
                    "SELECT * FROM agents WHERE (id=?1 OR root_agent_id=?1) AND sequence=?2",
                    params![request.agent_id.as_str(), sequence],
                    Record::read,
                )
                .optional()?,
            None => self
                .conn
                .query_row(
                    "SELECT * FROM agents WHERE id=?1 OR root_agent_id=?1 \
                     ORDER BY sequence DESC LIMIT 1",
                    [request.agent_id.as_str()],
                    Record::read,
                )
                .optional()?,
        }
        .ok_or_else(|| Error::NotFound(request.agent_id.to_string()))?;
        let summary = summary(&self.conn, &record.id)?;
        let history = |subagent: Option<&str>| -> Result<Option<Vec<ContextPointView>>> {
            request
                .include_history
                .then(|| context_history(&self.conn, &record.id, subagent))
                .transpose()
        };
        let root = SubagentRootView {
            context: context(&self.conn, &record.id, None)?,
            context_history: history(None)?,
        };
        let hidden = if request.include_hidden {
            ""
        } else {
            "AND kind NOT IN ('review','compact')"
        };
        let mut statement = self.conn.prepare(&format!(
            "SELECT id,parent_subagent_id,depth,kind,label,role,model,effort,history,fork_turns,\
             background,status,status_reason,started_at,finished_at,last_activity_at,active_seconds,\
             turn_count,task,task_complete,final_answer,final_answer_complete,input_tokens,\
             output_tokens,cache_read_tokens,cache_write_tokens,reasoning_tokens,total_tokens,\
             usage_source,transcript_complete,native_ref,\
             (SELECT COUNT(*) FROM messages m WHERE m.subagent_id=s.id) \
             FROM subagents s WHERE agent_id=? {hidden} ORDER BY started_at,id"
        ))?;
        let rows = statement
            .query_map([record.id.as_str()], |r| {
                let usage_source: String = r.get(28)?;
                let finished: Option<f64> = r.get(14)?;
                let started: f64 = r.get(13)?;
                let last: f64 = r.get(15)?;
                Ok((
                    SubagentItemView {
                        subagent_id: r.get(0)?,
                        parent_subagent_id: r.get(1)?,
                        depth: r.get(2)?,
                        kind: r.get(3)?,
                        label: r.get(4)?,
                        role: r.get(5)?,
                        model: r.get(6)?,
                        effort: r.get(7)?,
                        history: r.get(8)?,
                        fork_turns: r.get(9)?,
                        background: r.get(10)?,
                        status: r.get(11)?,
                        status_reason: r.get(12)?,
                        started_at: started,
                        finished_at: finished,
                        duration_seconds: (finished.unwrap_or(last) - started).max(0.0),
                        active_seconds: r.get(16)?,
                        turn_count: r.get(17)?,
                        task: r.get(18)?,
                        task_complete: r.get(19)?,
                        final_answer: r.get(20)?,
                        final_answer_complete: r.get(21)?,
                        usage: (usage_source != "none")
                            .then(|| -> rusqlite::Result<_> {
                                Ok(SubagentUsageView {
                                    input_tokens: r.get(22)?,
                                    output_tokens: r.get(23)?,
                                    cache_read_tokens: r.get(24)?,
                                    cache_write_tokens: r.get(25)?,
                                    reasoning_tokens: r.get(26)?,
                                    total_tokens: r.get(27)?,
                                    complete: true,
                                })
                            })
                            .transpose()?,
                        context: None,
                        context_history: None,
                        transcript_rows: r.get(31)?,
                        transcript_complete: r.get(29)?,
                        continues_subagent_id: None,
                    },
                    r.get::<_, String>(30)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut items = Vec::with_capacity(rows.len());
        for (mut item, native_ref) in rows {
            item.context = context(&self.conn, &record.id, Some(&item.subagent_id))?;
            item.context_history = history(Some(&item.subagent_id))?;
            item.continues_subagent_id = self
                .conn
                .query_row(
                    "SELECT s.id FROM subagents s JOIN agents a ON a.id=s.agent_id \
                     WHERE s.native_ref=?1 AND s.agent_id<>?2 AND a.sequence<?3 \
                     AND COALESCE(NULLIF(a.root_agent_id,''),a.id)=?4 \
                     ORDER BY a.sequence DESC LIMIT 1",
                    params![
                        native_ref,
                        record.id.as_str(),
                        record.sequence,
                        record.root_agent_id.as_str()
                    ],
                    |r| r.get(0),
                )
                .optional()?;
            items.push(item);
        }
        let mut ordered = depth_first(items);
        ordered.truncate(request.limit.unwrap_or(contract::MAX_ROWS));
        Ok(SubagentsView {
            version: 1,
            agent_id: request.agent_id.clone(),
            sequence: record.sequence,
            tracking: summary.tracking,
            truncated: summary.truncated,
            root,
            items: ordered,
        })
    }
}

/// Refusal text for a root `finish` while spawned subagents of `attempt`
/// are still pending or running (owner decision Q5), or `None`.
///
/// Names at most five subagents by label and public id; nothing is written.
pub fn running_refusal(conn: &Connection, attempt: &str) -> Result<Option<String>> {
    let mut statement = conn.prepare(
        "SELECT id,label FROM subagents WHERE attempt_id=? AND kind='spawn' AND terminal=0 \
         AND status IN ('pending','running') ORDER BY started_at,id",
    )?;
    let running = statement
        .query_map([attempt], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if running.is_empty() {
        return Ok(None);
    }
    let mut names: Vec<String> = running
        .iter()
        .take(5)
        .map(|(id, label)| match label {
            Some(label) => format!("{} ({id})", label.chars().take(40).collect::<String>()),
            None => id.clone(),
        })
        .collect();
    if running.len() > 5 {
        names.push(format!("and {} more", running.len() - 5));
    }
    Ok(Some(format!(
        "finish refused: {} spawned subagent(s) still running: {}. Wait for them to finish \
         (or close/interrupt them if your agent tools allow it), then call finish again; nothing \
         was recorded. A subagent cannot call finish: report to your parent agent instead.",
        running.len(),
        names.join(", ")
    )))
}

/// Orders rows depth-first, siblings by start time (input order).
fn depth_first(items: Vec<SubagentItemView>) -> Vec<SubagentItemView> {
    let ids: std::collections::BTreeSet<String> =
        items.iter().map(|i| i.subagent_id.clone()).collect();
    let mut children: std::collections::BTreeMap<Option<String>, Vec<SubagentItemView>> =
        std::collections::BTreeMap::new();
    for item in items {
        // A parent hidden by the kind filter promotes its children to roots.
        let parent = item
            .parent_subagent_id
            .clone()
            .filter(|parent| ids.contains(parent));
        children.entry(parent).or_default().push(item);
    }
    let mut out = Vec::new();
    let mut stack: Vec<SubagentItemView> = children.remove(&None).unwrap_or_default();
    stack.reverse();
    while let Some(item) = stack.pop() {
        if let Some(mut kids) = children.remove(&Some(item.subagent_id.clone())) {
            kids.reverse();
            stack.extend(kids);
        }
        out.push(item);
    }
    out
}

/// Summed usage of the rows whose usage is added into `run_stats` (Codex
/// `token_usage_updated` and Claude `claude_tool_result`), or `None` when
/// there are none. Both harnesses report root usage without subagents.
pub(crate) fn added_usage(
    conn: &Connection,
    execution: &AgentId,
) -> Result<Option<[Option<i64>; 6]>> {
    let row: (i64, [Option<i64>; 6]) = conn.query_row(
        "SELECT COUNT(*),SUM(input_tokens),SUM(output_tokens),SUM(cache_read_tokens),\
         SUM(cache_write_tokens),SUM(reasoning_tokens),SUM(total_tokens) FROM subagents \
         WHERE agent_id=? AND usage_source IN ('token_usage_updated','claude_tool_result')",
        [execution.as_str()],
        |r| {
            Ok((
                r.get(0)?,
                [
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ],
            ))
        },
    )?;
    Ok((row.0 > 0).then_some(row.1))
}

/// Builds the per-execution summary.
fn summary(conn: &Connection, execution: &AgentId) -> Result<SubagentSummaryView> {
    let (total, active, orphaned, max_depth, rows, missing): (u64, u64, u64, u64, u64, u64) = conn
        .query_row(
            "SELECT COALESCE(SUM(kind='spawn'),0),\
             COALESCE(SUM(kind='spawn' AND terminal=0 AND status IN ('pending','running')),0),\
             COALESCE(SUM(status='orphaned'),0),\
             COALESCE(MAX(CASE WHEN kind='spawn' THEN depth END),0),\
             COUNT(*),COALESCE(SUM(usage_source='none'),0) FROM subagents WHERE agent_id=?",
            [execution.as_str()],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )?;
    let (tracked, truncated): (bool, bool) = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE agent_id=?1 AND kind=?2),\
         EXISTS(SELECT 1 FROM events WHERE agent_id=?1 AND kind=?3)",
        params![
            execution.as_str(),
            contract::TRACKING_EVENT,
            contract::TRUNCATED_EVENT
        ],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    // The newest marker names its tracker; rows without one fall back to
    // their harness (Codex markers before 0.39.6 carry `codex_v1`).
    let label: Option<String> = conn
        .query_row(
            "SELECT COALESCE((SELECT json_extract(data_json,'$.tracking') FROM events \
             WHERE agent_id=?1 AND kind=?2 ORDER BY seq DESC LIMIT 1),\
             (SELECT CASE harness WHEN 'claude' THEN ?3 ELSE ?4 END FROM subagents \
             WHERE agent_id=?1 LIMIT 1))",
            params![
                execution.as_str(),
                contract::TRACKING_EVENT,
                contract::TRACKING_CLAUDE_V1,
                contract::TRACKING_CODEX_V1
            ],
            |r| r.get(0),
        )
        .optional()?
        .flatten()
        .filter(|label: &String| {
            label == contract::TRACKING_CODEX_V1 || label == contract::TRACKING_CLAUDE_V1
        });
    let sums: [Option<i64>; 6] = conn.query_row(
        "SELECT SUM(input_tokens),SUM(output_tokens),SUM(cache_read_tokens),\
         SUM(cache_write_tokens),SUM(reasoning_tokens),SUM(total_tokens) FROM subagents \
         WHERE agent_id=? AND usage_source<>'none'",
        [execution.as_str()],
        |r| {
            Ok([
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ])
        },
    )?;
    Ok(SubagentSummaryView {
        total,
        active,
        orphaned,
        max_depth,
        truncated,
        tracking: if tracked || rows > 0 {
            label.unwrap_or_else(|| contract::TRACKING_CODEX_V1.into())
        } else {
            contract::TRACKING_UNAVAILABLE.into()
        },
        usage: SubagentUsageView {
            input_tokens: sums[0].or(Some(0)).filter(|_| rows > 0 || tracked),
            output_tokens: sums[1].or(Some(0)).filter(|_| rows > 0 || tracked),
            cache_read_tokens: sums[2].or(Some(0)).filter(|_| rows > 0 || tracked),
            cache_write_tokens: sums[3].or(Some(0)).filter(|_| rows > 0 || tracked),
            reasoning_tokens: sums[4].or(Some(0)).filter(|_| rows > 0 || tracked),
            total_tokens: sums[5].or(Some(0)).filter(|_| rows > 0 || tracked),
            complete: missing == 0 && (rows > 0 || tracked),
        },
    })
}

/// SQL predicate for one thread of an execution.
fn thread(subagent: Option<&str>) -> &'static str {
    if subagent.is_some() {
        "agent_id=?1 AND subagent_id=?2"
    } else {
        "agent_id=?1 AND subagent_id IS NULL AND ?2 IS NULL"
    }
}

/// `(at, used, window, compact_limit, source)` of the newest usage sample.
type LatestSample = (f64, Option<i64>, Option<i64>, Option<i64>, String);

/// Current root ownership reconstructed from the execution's latest attempt
/// and its native session binding. The boundary stores the event sequence
/// and time because typed samples have their own sequence.
struct RootContextScope {
    attempt: Option<String>,
    unbound_events: bool,
    session: Option<String>,
    finished: bool,
    binding: Option<(i64, f64)>,
}

impl RootContextScope {
    /// Finds the first binding in the current contiguous session. Repeating
    /// the same binding keeps earlier samples, while A → B → A fences both
    /// earlier sessions. Unbound legacy events are usable for single attempts.
    fn read(conn: &Connection, execution: &AgentId) -> Result<Option<Self>> {
        let record = conn
            .query_row(
                "SELECT t.id,t.number,a.runtime_session_id,a.finished_at IS NOT NULL \
                 FROM agents a LEFT JOIN attempts t ON t.id=(SELECT id FROM attempts \
                   WHERE agent_id=a.id ORDER BY number DESC LIMIT 1) WHERE a.id=?1",
                [execution.as_str()],
                |r| Ok((r.get(0)?, r.get::<_, Option<i64>>(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((attempt, number, session, finished)) = record else {
            return Ok(None);
        };
        let mut scope = Self {
            attempt,
            unbound_events: number.is_none_or(|number| number == 1),
            session,
            finished,
            binding: None,
        };
        if let Some(session) = scope.session.as_deref() {
            let mut statement = conn.prepare(
                "SELECT seq,at,data_json FROM events WHERE agent_id=?1 AND kind='runtime_session' \
                 AND (attempt_id=?2 OR (?3 AND attempt_id IS NULL)) ORDER BY seq DESC",
            )?;
            let mut rows = statement.query(params![
                execution.as_str(),
                scope.attempt,
                scope.unbound_events
            ])?;
            while let Some(row) = rows.next()? {
                let raw: String = row.get(2)?;
                if serde_json::from_str::<Value>(&raw)
                    .ok()
                    .as_ref()
                    .and_then(|value| value["id"].as_str())
                    != Some(session)
                {
                    break;
                }
                scope.binding = Some((row.get(0)?, row.get(1)?));
            }
        }
        Ok(Some(scope))
    }
}

/// Recovers a completed Codex root's newest owned usage or compaction.
/// A root compaction invalidates pre-compaction usage. Cumulative usage and
/// other threads' observations cannot measure the root context.
fn retained_root_context(
    conn: &Connection,
    execution: &AgentId,
    scope: &RootContextScope,
) -> Result<(Option<LatestSample>, u64)> {
    let Some(session) = scope
        .session
        .as_deref()
        .filter(|id| scope.finished && !id.is_empty())
    else {
        return Ok((None, 0));
    };
    let mut statement = conn.prepare(
        "SELECT at,kind,data_json FROM events WHERE agent_id=?1 \
           AND kind IN ('native_turn_started','worker_turn_phase_v1','turn/completed', \
                        'thread/tokenUsage/updated','thread/compacted','item/completed') \
           AND (attempt_id=?2 OR (?3 AND attempt_id IS NULL)) AND seq>?4 ORDER BY seq",
    )?;
    let mut rows = statement.query(params![
        execution.as_str(),
        scope.attempt,
        scope.unbound_events,
        scope.binding.map_or(0, |(seq, _)| seq),
    ])?;
    let mut latest = None;
    let mut compactions = 0;
    let mut active_turn = None;
    let mut tracker = contract::CodexCompactions::default();
    while let Some(row) = rows.next()? {
        let at: f64 = row.get(0)?;
        let kind: String = row.get(1)?;
        let raw: String = row.get(2)?;
        let Ok(payload) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        match kind.as_str() {
            "native_turn_started" => {
                active_turn = payload["turn"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned);
                continue;
            }
            "worker_turn_phase_v1" if payload["phase"] == "idle" => {
                active_turn = None;
                continue;
            }
            _ => {}
        }
        if active_turn.is_none()
            || contract::codex_turn(&payload) != active_turn.as_deref()
            || payload["threadId"].as_str() != Some(session)
            || !at.is_finite()
            || at < 0.0
        {
            continue;
        }
        if kind == "turn/completed" {
            active_turn = None;
        } else if tracker.observe(&kind, &payload) {
            compactions += 1;
            latest = Some((at, None, None, None, "codex_compacted".into()));
        } else if kind == "thread/tokenUsage/updated" {
            let usage = &payload["tokenUsage"];
            if let Some(used) = contract::codex_context_used(&usage["last"]) {
                let window = usage["modelContextWindow"]
                    .as_i64()
                    .filter(|value| *value > 0);
                latest = Some((at, Some(used), window, None, "codex_token_usage".into()));
            }
        }
    }
    Ok((latest, compactions))
}

/// Newest context observation, including a compaction with unknown post-size.
/// Root observations are scoped to the current attempt and native binding.
/// Historical samples remain available independently through context_history.
fn context(
    conn: &Connection,
    execution: &AgentId,
    subagent: Option<&str>,
) -> Result<Option<ContextView>> {
    let predicate = thread(subagent);
    let scope = if subagent.is_none() {
        RootContextScope::read(conn, execution)?
    } else {
        None
    };
    let selection =
        format!("{predicate} AND (?3 IS NULL OR attempt_id=?3) AND (?4 IS NULL OR at>=?4)");
    let attempt = scope.as_ref().and_then(|scope| scope.attempt.as_deref());
    let bound_at = scope
        .as_ref()
        .and_then(|scope| scope.binding.map(|(_, at)| at));
    let typed: Option<LatestSample> = conn
        .query_row(
            &format!(
                "SELECT at,used_tokens,window_tokens,compact_limit_tokens,source FROM context_samples \
                 WHERE {selection} AND (kind='compaction' OR used_tokens IS NOT NULL) \
                 ORDER BY seq DESC LIMIT 1"
            ),
            params![execution.as_str(), subagent, attempt, bound_at],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?;
    let (latest, compactions) = match (typed, scope.as_ref()) {
        (None, Some(scope)) => retained_root_context(conn, execution, scope)?,
        (None, None) => return Ok(None),
        (Some(latest), _) => {
            let compactions = conn.query_row(
                &format!(
                    "SELECT COUNT(*) FROM context_samples WHERE {selection} AND kind='compaction'"
                ),
                params![execution.as_str(), subagent, attempt, bound_at],
                |r| r.get(0),
            )?;
            (Some(latest), compactions)
        }
    };
    let Some(latest) = latest else {
        return Ok(None);
    };
    let (at, used, window, limit, source) = latest;
    let both = used.zip(window);
    Ok(Some(ContextView {
        used_tokens: used,
        window_tokens: window,
        used_pct: both.map(|(u, w)| ((u as f64) * 10000.0 / (w as f64)).round() / 100.0),
        free_tokens: both.map(|(u, w)| (w - u).max(0)),
        compact_limit_tokens: limit,
        compactions,
        source,
        observed_at: at,
    }))
}

/// Context history of one thread, thinned evenly to
/// [`contract::HISTORY_POINTS`] with every compaction kept.
fn context_history(
    conn: &Connection,
    execution: &AgentId,
    subagent: Option<&str>,
) -> Result<Vec<ContextPointView>> {
    let predicate = thread(subagent);
    let mut statement = conn.prepare(&format!(
        "SELECT at,kind,used_tokens,window_tokens,pre_compaction_tokens FROM context_samples \
         WHERE {predicate} ORDER BY seq"
    ))?;
    let points = statement
        .query_map(params![execution.as_str(), subagent], |r| {
            Ok(ContextPointView {
                at: r.get(0)?,
                kind: r.get(1)?,
                used_tokens: r.get(2)?,
                window_tokens: r.get(3)?,
                pre_compaction_tokens: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(thin(points, contract::HISTORY_POINTS))
}

/// Keeps every compaction and an even selection of turn points (always the
/// last one) so at most `max` points remain.
pub fn thin(points: Vec<ContextPointView>, max: usize) -> Vec<ContextPointView> {
    if points.len() <= max {
        return points;
    }
    let compactions = points.iter().filter(|p| p.kind == "compaction").count();
    let turns = points.len() - compactions;
    let keep = max.saturating_sub(compactions).max(1).min(turns);
    let last_turn = points.iter().rposition(|p| p.kind != "compaction");
    let mut index = 0usize;
    let mut out = Vec::with_capacity(max);
    for (position, point) in points.into_iter().enumerate() {
        if point.kind == "compaction" {
            out.push(point);
            continue;
        }
        // Select turn `index` when it crosses the next even stride boundary.
        let selected =
            (index * keep) / turns != ((index + 1) * keep) / turns || Some(position) == last_turn;
        index += 1;
        if selected {
            out.push(point);
        }
    }
    if out.len() > max {
        let excess = out.len() - max;
        // Too many compactions alone: keep the newest ones.
        out.drain(..excess);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn point(kind: &str, at: f64) -> ContextPointView {
        ContextPointView {
            at,
            kind: kind.into(),
            used_tokens: Some(at as i64),
            window_tokens: Some(1000),
            pre_compaction_tokens: None,
        }
    }

    #[test]
    fn thinning_keeps_compactions_and_last_turn() {
        let mut points: Vec<_> = (0..2000).map(|i| point("turn", i as f64)).collect();
        points[700].kind = "compaction".into();
        let thinned = thin(points, 512);
        assert!(thinned.len() <= 512);
        assert!(
            thinned
                .iter()
                .any(|p| p.kind == "compaction" && p.at == 700.0)
        );
        assert_eq!(thinned.last().unwrap().at, 1999.0);
        assert!(thinned.windows(2).all(|w| w[0].at < w[1].at));
    }
}
