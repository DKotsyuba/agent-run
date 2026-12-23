//! Task-record v1 projection and bookkeeping (`docs/task-records.md`).
//!
//! A reader projects one record per terminal execution from Run's own tables,
//! the way [`crate::run_stats::project`] does, and the single writer stores it
//! with a revision that increases by exactly one whenever the projected bytes
//! change. Later facts (the next resume, a verdict, a replacement, a late
//! usage or finish fact) enqueue a re-projection through SQL triggers.
//! Records carry labels, enums, counts and durations only: task text, notes,
//! tool input and paths never leave this module.

use crate::{
    Store,
    task_metrics::{self, Harness, JournalRow},
};
use agent_run_domain::{
    Error, Result,
    domain::AgentId,
    error::invalid,
    task_record::{
        METRICS_VERSION, ModelFit, RECORD_VERSION, RateRequest, RateResult, ResumeReason, Verdict,
        VerdictReason, is_failure_kind, is_label,
    },
};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::PathBuf;

/// Terminal statuses in SQL list form.
const TERMINAL_SQL: &str = "('succeeded','failed','timed_out','cancelled','lost')";
/// Largest exact JSON integer.
const MAX_COUNT: f64 = 9_007_199_254_740_991.0;
/// Characters of `agents.task` searched for a `Tier:` line.
const TIER_SCAN_CHARS: usize = 512;

/// One projected record before the writer assigns its revision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Projection {
    /// Internal execution id; never exported.
    pub execution_id: AgentId,
    /// Public agent id.
    pub agent_id: String,
    /// Lineage position.
    pub sequence: u32,
    /// The record with `revision` set to 0.
    pub record: Value,
}

/// The `agent-run/<version>` producer label of this build.
pub fn producer() -> String {
    format!("agent-run/{}", env!("CARGO_PKG_VERSION"))
}

/// Parses the tier of a task text (section 5.1): the first line matching
/// `^\s*Tier:\s*([SABCDEF])\s*;` within the first 512 characters.
pub fn parse_tier(task: &str) -> Option<char> {
    let prefix: String = task.chars().take(TIER_SCAN_CHARS).collect();
    let chars: Vec<char> = prefix.chars().collect();
    let mut line_start = true;
    for index in 0..chars.len() {
        let at_start = line_start;
        line_start = chars[index] == '\n';
        if !at_start {
            continue;
        }
        let mut cursor = index;
        while cursor < chars.len() && chars[cursor].is_whitespace() {
            cursor += 1;
        }
        let rest: String = chars[cursor..].iter().take(5).collect();
        if rest != "Tier:" {
            continue;
        }
        cursor += 5;
        while cursor < chars.len() && chars[cursor].is_whitespace() {
            cursor += 1;
        }
        let Some(letter) = chars
            .get(cursor)
            .copied()
            .filter(|c| "SABCDEF".contains(*c))
        else {
            continue;
        };
        cursor += 1;
        while cursor < chars.len() && chars[cursor].is_whitespace() {
            cursor += 1;
        }
        if chars.get(cursor) == Some(&';') {
            return Some(letter);
        }
    }
    None
}

/// Tier of one execution of agent `root` (section 5.1): the stored choice of a
/// delegated start, else the `Tier:` line of this or the nearest earlier
/// execution.
fn lineage_tier(
    conn: &rusqlite::Connection,
    root: &str,
    sequence: u32,
    task: &str,
) -> Result<Option<char>> {
    let chosen: Option<String> = conn
        .query_row(
            "SELECT json_extract(selection_json,'$.tier') FROM model_choices WHERE agent_id=?",
            [root],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(tier) = chosen {
        return Ok(tier.chars().next());
    }
    let mut tier = parse_tier(task);
    let mut position = sequence;
    while tier.is_none() && position > 1 {
        position -= 1;
        let task: Option<String> = conn
            .query_row(
                "SELECT task FROM agents WHERE COALESCE(NULLIF(root_agent_id,''),id)=? AND sequence=?",
                params![root, position],
                |r| r.get(0),
            )
            .optional()?;
        match task {
            Some(task) => tier = parse_tier(&task),
            None => break,
        }
    }
    Ok(tier)
}

/// Unix seconds as a decimal nanosecond string (`round(seconds × 10^9)`).
pub fn unix_ns(seconds: f64) -> String {
    let nanos = (seconds.max(0.0) * 1e9).round();
    format!("{}", nanos as u128)
}

/// A nonnegative exact count, or unknown.
fn count(value: Option<f64>) -> Option<u64> {
    value
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(f64::round)
        .filter(|v| *v <= MAX_COUNT)
        .map(|v| v as u64)
}

/// Milliseconds rounded to microseconds, never negative.
fn ms(value: f64) -> f64 {
    (value.max(0.0) * 1000.0).round() / 1000.0
}

/// An optional label, or null when absent or outside the label syntax.
fn label(value: Option<&str>) -> Value {
    value
        .filter(|v| is_label(v))
        .map_or(Value::Null, |v| json!(v))
}

/// The harness of an execution: its frozen provider identity, otherwise the
/// legacy runtime mapping (section 3).
fn harness(identity: &Value, runtime: &str) -> Option<Harness> {
    match identity
        .pointer("/authority/harness")
        .and_then(Value::as_str)
    {
        Some("claude-code") => Some(Harness::ClaudeCode),
        Some("codex") => Some(Harness::Codex),
        Some("opencode") => Some(Harness::OpenCode),
        Some(_) => None,
        None => match runtime {
            "claude" | "glm" => Some(Harness::ClaudeCode),
            "codex" => Some(Harness::Codex),
            "opencode" => Some(Harness::OpenCode),
            _ => None,
        },
    }
}

/// Reads the execution's transcript rows in journal order.
pub fn load_journal(conn: &rusqlite::Connection, id: &AgentId) -> Result<Vec<JournalRow>> {
    let mut statement = conn.prepare(
        "SELECT seq,attempt_id,at,role,name,\
         CASE WHEN role IN ('tool_call','tool_result') THEN content END,\
         raw_ref,error,content_complete,turn_ref,parent_tool_ref \
         FROM messages WHERE agent_id=? AND subagent_id IS NULL ORDER BY seq",
    )?;
    let rows = statement
        .query_map([id.as_str()], |row| {
            Ok(JournalRow {
                seq: row.get(0)?,
                attempt: row.get(1)?,
                at: row.get(2)?,
                role: row.get(3)?,
                name: row.get(4)?,
                content: row.get(5)?,
                raw_ref: row.get(6)?,
                error: row.get(7)?,
                content_complete: row.get(8)?,
                turn_ref: row.get(9)?,
                parent_ref: row.get(10)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// The agents columns a projection reads.
struct Row {
    root: String,
    sequence: u32,
    runtime: String,
    model: String,
    profile: String,
    task: String,
    status: String,
    failure_kind: Option<String>,
    started_at: Option<f64>,
    finished_at: Option<f64>,
    identity: Value,
    request: Value,
    resume_reason: Option<String>,
    replaces: Option<String>,
    turn_refs: bool,
    workdir: String,
}

/// Projects the task record of one terminal execution, or `None` when the
/// execution is not terminal, is gone, or lacks a required label.
pub fn project(
    conn: &rusqlite::Connection,
    id: &AgentId,
    producer: &str,
) -> Result<Option<Projection>> {
    let row = conn
        .query_row(
            "SELECT root_agent_id,sequence,runtime,model,profile,task,status,failure_kind,\
             started_at,finished_at,identity_json,request_json,resume_reason,replaces_agent_id,\
             turn_ref_journal,workdir FROM agents WHERE id=?",
            [id.as_str()],
            |row| {
                Ok(Row {
                    root: row.get(0)?,
                    sequence: row.get(1)?,
                    runtime: row.get(2)?,
                    model: row.get(3)?,
                    profile: row.get(4)?,
                    task: row.get(5)?,
                    status: row.get(6)?,
                    failure_kind: row.get(7)?,
                    started_at: row.get(8)?,
                    finished_at: row.get(9)?,
                    identity: row
                        .get::<_, Option<String>>(10)?
                        .and_then(|raw| serde_json::from_str(&raw).ok())
                        .unwrap_or(Value::Null),
                    request: serde_json::from_str(&row.get::<_, String>(11)?)
                        .unwrap_or(Value::Null),
                    resume_reason: row.get(12)?,
                    replaces: row.get(13)?,
                    turn_refs: row.get::<_, Option<i64>>(14)? == Some(1),
                    workdir: row.get(15)?,
                })
            },
        )
        .optional()?;
    let Some(row) = row else { return Ok(None) };
    if !["succeeded", "failed", "timed_out", "cancelled", "lost"].contains(&row.status.as_str()) {
        return Ok(None);
    }
    let agent_id = if !row.root.is_empty() {
        row.root.clone()
    } else if row.sequence == 1 {
        id.to_string()
    } else {
        return Ok(None);
    };
    let Some(harness) = harness(&row.identity, &row.runtime) else {
        return Ok(None);
    };
    let finished_at = match row.finished_at {
        Some(at) => at,
        None => match conn
            .query_row(
                "SELECT finished_at FROM run_stats WHERE agent_id=?",
                [id.as_str()],
                |r| r.get::<_, Option<f64>>(0),
            )
            .optional()?
            .flatten()
        {
            Some(at) => at,
            None => return Ok(None),
        },
    };
    let producer = producer.to_owned();
    if ![
        agent_id.as_str(),
        row.model.as_str(),
        row.profile.as_str(),
        producer.as_str(),
    ]
    .iter()
    .all(|value| is_label(value))
    {
        return Ok(None);
    }
    let started_at = row.started_at.map(|at| at.min(finished_at));

    let tier = lineage_tier(conn, &agent_id, row.sequence, &row.task)?;

    // Attempts, account and quota keys.
    let attempts: Vec<(String, Option<String>)> = conn
        .prepare("SELECT id,selected_account_id FROM attempts WHERE agent_id=? ORDER BY number")?
        .query_map([id.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let account = label(attempts.last().and_then(|(_, account)| account.as_deref()));
    let mut quota_keys: Vec<String> = conn
        .prepare(
            "SELECT DISTINCT k.quota_key FROM attempt_quota_keys k JOIN attempts t ON t.id=k.attempt_id \
             WHERE t.agent_id=? ORDER BY k.quota_key",
        )?
        .query_map([id.as_str()], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|key| is_label(key))
        .collect();
    quota_keys.truncate(16);

    // Worker finish and idle time.
    let finish_status = attempts
        .last()
        .map(|(attempt, _)| {
            conn.query_row(
                "SELECT finish_json FROM worker_lifecycle WHERE attempt_id=?",
                [attempt],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()
        })
        .transpose()?
        .flatten()
        .flatten()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|finish| {
            finish
                .get("status")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .filter(|status| matches!(status.as_str(), "done" | "partial" | "blocked" | "failed"));
    let idle_seconds: f64 = conn
        .prepare(
            "SELECT w.phase,w.transition_at,w.idle_seconds FROM worker_lifecycle w \
             JOIN attempts t ON t.id=w.attempt_id WHERE t.agent_id=?",
        )?
        .query_map([id.as_str()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, f64>(1)?,
                r.get::<_, f64>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .map(|(phase, transition, idle)| {
            idle + if phase == "idle" {
                (finished_at - transition).max(0.0)
            } else {
                0.0
            }
        })
        .sum();

    // Lineage facts.
    let resume_reason = (row.sequence > 1).then(|| {
        row.resume_reason
            .clone()
            .filter(|reason| ResumeReason::parse(reason).is_some())
            .unwrap_or_else(|| "unknown".into())
    });
    let next: Option<(Option<String>, f64)> = conn
        .query_row(
            "SELECT resume_reason,created_at FROM agents \
             WHERE COALESCE(NULLIF(root_agent_id,''),id)=? AND sequence=?",
            params![agent_id, row.sequence + 1],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (next_reason, next_at) = match next {
        Some((reason, at)) => (
            Some(
                reason
                    .filter(|reason| ResumeReason::parse(reason).is_some())
                    .unwrap_or_else(|| "unknown".into()),
            ),
            Some(unix_ns(at)),
        ),
        None => (None, None),
    };
    let replaces = (row.sequence == 1)
        .then_some(row.replaces.as_deref())
        .flatten()
        .filter(|value| *value != agent_id && is_label(value));
    let replaced_by: Option<String> = conn
        .query_row(
            "SELECT COALESCE(NULLIF(r.root_agent_id,''),r.id) FROM agents r \
             WHERE r.replaces_agent_id=?1 AND ?2=(SELECT MAX(e.sequence) FROM agents e \
               WHERE COALESCE(NULLIF(e.root_agent_id,''),e.id)=?1 AND e.created_at<=r.created_at)",
            params![agent_id, row.sequence],
            |r| r.get(0),
        )
        .optional()?
        .filter(|value: &String| is_label(value));
    let verdict: Option<(String, Option<String>, f64)> = conn
        .query_row(
            "SELECT verdict,reason,at FROM agent_verdicts WHERE execution_id=?",
            [id.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;

    // Usage (section 4.1).
    #[derive(Default)]
    struct Usage {
        source: Option<String>,
        input: Option<f64>,
        output: Option<f64>,
        reasoning: Option<f64>,
        cache_read: Option<f64>,
        cache_write: Option<f64>,
        turns: Option<f64>,
        api_ms: Option<f64>,
        cost: Option<f64>,
    }
    let usage = conn
        .query_row(
            "SELECT usage_source,input_tokens,output_tokens,reasoning_tokens,cache_read_tokens,\
             cache_write_tokens,num_turns,api_duration_ms,cost_usd FROM run_stats WHERE agent_id=?",
            [id.as_str()],
            |r| {
                Ok(Usage {
                    source: r.get(0)?,
                    input: r.get(1)?,
                    output: r.get(2)?,
                    reasoning: r.get(3)?,
                    cache_read: r.get(4)?,
                    cache_write: r.get(5)?,
                    turns: r.get(6)?,
                    api_ms: r.get(7)?,
                    cost: r.get(8)?,
                })
            },
        )
        .optional()?
        .unwrap_or_default();
    let input_tokens = match harness {
        // Codex reports OpenAI-style input that includes cached tokens.
        Harness::Codex => match (count(usage.input), count(usage.cache_read)) {
            (Some(input), Some(cached)) => input.checked_sub(cached),
            _ => None,
        },
        _ => count(usage.input),
    };
    let claude = harness == Harness::ClaudeCode;
    let harness_cost = (harness != Harness::Codex)
        .then_some(usage.cost)
        .flatten()
        .filter(|cost| cost.is_finite() && *cost >= 0.0);

    // Journal metrics and timing (sections 5.2 and 7).
    let tmpdir = row
        .identity
        .pointer("/provider_request/tmpdir")
        .and_then(Value::as_str)
        .map(PathBuf::from);
    let turn_refs = row.turn_refs && harness != Harness::Codex;
    let measured = load_journal(conn, id).ok().map(|rows| {
        task_metrics::measure(
            &task_metrics::Inputs {
                harness,
                workdir: PathBuf::from(&row.workdir),
                tmpdir,
                started_at,
                finished_at,
                turn_refs,
            },
            &rows,
        )
    });
    let wall = started_at.map(|started| (finished_at - started) * 1000.0);
    let idle = started_at.map(|_| ms((idle_seconds * 1000.0).min(wall.unwrap_or(0.0))));
    let tool = started_at.and_then(|_| {
        measured
            .as_ref()
            .and_then(|m| m.tool_ms)
            .map(|tool| ms(tool.min(wall.unwrap_or(0.0))))
    });
    let model = match (wall, tool, idle) {
        (Some(wall), Some(tool), Some(idle)) => Some(ms((wall - tool - idle).max(0.0))),
        _ => None,
    };
    let first_edit = match (started_at, measured.as_ref().and_then(|m| m.first_edit_at)) {
        (Some(started), Some(at)) => {
            Some(ms(((at - started) * 1000.0).clamp(0.0, wall.unwrap_or(0.0))))
        }
        _ => None,
    };
    let failure_kind = (row.status != "succeeded")
        .then_some(row.failure_kind.as_deref())
        .flatten()
        .filter(|kind| is_failure_kind(kind));
    let mut record = json!({
        "record_version": RECORD_VERSION,
        "agent_id": agent_id,
        "sequence": row.sequence,
        "revision": 0,
        "metrics_version": METRICS_VERSION,
        "producer": producer,
        "harness": harness.as_str(),
        "provider": label(
            (row.identity["provider_identity_version"] == 2)
                .then(|| row.identity.pointer("/authority/provider").and_then(Value::as_str))
                .flatten()
        ),
        "model": row.model,
        "effort": label(row.request.get("effort").and_then(Value::as_str)),
        "profile": row.profile,
        "tier": tier.map(|letter| letter.to_string()),
        "account": account,
        "quota_keys": quota_keys,
        "status": row.status,
        "failure_kind": failure_kind,
        "finish_status": finish_status,
        "attempts": attempts.len(),
        "resume_reason": resume_reason,
        "next_resume_reason": next_reason,
        "next_resume_unix_ns": next_at,
        "replaces_agent_id": replaces,
        "replaced_by_agent_id": replaced_by,
        "verdict": verdict.as_ref().map(|(verdict, _, _)| verdict),
        "verdict_reason": verdict.as_ref().and_then(|(_, reason, _)| reason.as_ref()),
        "verdict_unix_ns": verdict.as_ref().map(|(_, _, at)| unix_ns(*at)),
    });
    let timing = json!({
        "started_unix_ns": started_at.map(unix_ns),
        "finished_unix_ns": unix_ns(finished_at),
        "wall_ms": wall.map(ms),
        "model_ms": model,
        "tool_ms": tool,
        "idle_ms": idle,
        "api_ms": claude.then_some(usage.api_ms).flatten().filter(|v| v.is_finite() && *v >= 0.0),
        "first_edit_ms": first_edit,
        "usage_source": usage.source.as_deref().filter(|source| {
            matches!(*source, "runtime_result" | "token_usage_updated" | "none")
        }).unwrap_or("none"),
        "input_tokens": input_tokens,
        "output_tokens": count(usage.output),
        "reasoning_tokens": count(usage.reasoning),
        "cache_read_tokens": count(usage.cache_read),
        "cache_write_tokens": count(usage.cache_write),
        "model_calls": measured.as_ref().and_then(|m| m.model_calls),
        "harness_turns": claude.then(|| count(usage.turns)).flatten(),
        "harness_cost_usd": harness_cost,
        "work": measured.map(|m| m.work),
    });
    if let (Some(record), Value::Object(timing)) = (record.as_object_mut(), timing) {
        record.extend(timing);
    }
    Ok(Some(Projection {
        execution_id: id.clone(),
        agent_id,
        sequence: row.sequence,
        record,
    }))
}

/// Executions whose record must be projected: queued re-projections first,
/// then retained terminal executions without a record (backfill). Each item
/// carries the queue generation it was read at.
pub fn projection_candidates(
    conn: &rusqlite::Connection,
    limit: usize,
) -> Result<Vec<(AgentId, Option<i64>)>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut out: Vec<(AgentId, Option<i64>)> = Vec::new();
    let mut queued = conn.prepare(
        "SELECT q.execution_id,q.generation FROM task_record_queue q ORDER BY q.rowid LIMIT ?",
    )?;
    for row in queued.query_map([limit], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
    })? {
        let (id, generation) = row?;
        out.push((id.parse()?, Some(generation)));
    }
    let remaining = limit - out.len() as i64;
    if remaining > 0 {
        let mut missing = conn.prepare(&format!(
            "SELECT a.id FROM agents a WHERE a.status IN {TERMINAL_SQL} \
             AND NOT EXISTS (SELECT 1 FROM task_records t WHERE t.execution_id=a.id) \
             AND NOT EXISTS (SELECT 1 FROM task_record_queue q WHERE q.execution_id=a.id) \
             ORDER BY a.finished_at,a.id LIMIT ?"
        ))?;
        for row in missing.query_map([remaining], |r| r.get::<_, String>(0))? {
            out.push((row?.parse()?, None));
        }
    }
    Ok(out)
}

/// One record awaiting export.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingExport {
    /// Internal execution id.
    pub execution_id: AgentId,
    /// Revision to send.
    pub revision: i64,
    /// Exact stored record bytes.
    pub record_json: String,
}

/// Up to `limit` records with an unexported revision and no permanent error
/// from this producer, oldest `updated_at` first.
pub fn pending_exports(
    conn: &rusqlite::Connection,
    producer: &str,
    limit: usize,
) -> Result<Vec<PendingExport>> {
    let mut statement = conn.prepare(
        "SELECT execution_id,revision,record_json FROM task_records \
         WHERE exported_revision<revision AND (export_error IS NULL OR export_error_producer IS NOT ?1) \
         ORDER BY updated_at,execution_id LIMIT ?2",
    )?;
    let rows = statement
        .query_map(
            params![producer, i64::try_from(limit).unwrap_or(i64::MAX)],
            |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(id, revision, record_json)| {
            Ok(PendingExport {
                execution_id: id.parse()?,
                revision,
                record_json,
            })
        })
        .collect()
}

/// One unrated agent named by the UserPromptSubmit reminder (section 8.5).
#[derive(Debug, Clone, PartialEq)]
pub struct Unrated {
    /// Latest execution.
    pub execution_id: AgentId,
    /// Public agent id.
    pub agent_id: String,
    /// Model label.
    pub model: String,
    /// Tier letter, when the task (or its lineage) names one.
    pub tier: Option<char>,
}

/// Reminder candidates of one orchestrator session at `now`: latest
/// executions that succeeded, carry no verdict, later execution or
/// replacement, finished 10 minutes to 48 hours ago and were never named.
/// Oldest `finished_at` first, ties by agent id; at most `limit`.
pub fn unrated_candidates(
    conn: &rusqlite::Connection,
    session: &str,
    now: f64,
    limit: usize,
) -> Result<Vec<Unrated>> {
    let mut statement = conn.prepare(
        "SELECT a.id,COALESCE(NULLIF(a.root_agent_id,''),a.id) AS root,a.model,a.sequence,a.task \
         FROM agents a WHERE a.orchestrator_session_id=?1 AND a.status='succeeded' \
         AND a.finished_at BETWEEN ?2-172800 AND ?2-600 AND a.rate_reminded_at IS NULL \
         AND NOT EXISTS (SELECT 1 FROM agent_verdicts v WHERE v.execution_id=a.id) \
         AND NOT EXISTS (SELECT 1 FROM agents n WHERE n.parent_agent_id=a.id \
            OR (COALESCE(NULLIF(n.root_agent_id,''),n.id)=COALESCE(NULLIF(a.root_agent_id,''),a.id) \
                AND n.sequence>a.sequence)) \
         AND NOT EXISTS (SELECT 1 FROM agents r WHERE r.replaces_agent_id=COALESCE(NULLIF(a.root_agent_id,''),a.id)) \
         ORDER BY a.finished_at,root LIMIT ?3",
    )?;
    let rows = statement
        .query_map(
            params![session, now, i64::try_from(limit).unwrap_or(i64::MAX)],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, u32>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut out = Vec::new();
    for (id, root, model, sequence, task) in rows {
        let tier = lineage_tier(conn, &root, sequence, &task)?;
        out.push(Unrated {
            execution_id: id.parse()?,
            agent_id: root,
            model,
            tier,
        });
    }
    Ok(out)
}

/// Renders the reminder line (section 8.5), at most 512 bytes; trailing
/// entries are dropped until it fits but at least one entry is kept.
pub fn reminder_line(candidates: &[Unrated]) -> Option<(String, usize)> {
    if candidates.is_empty() {
        return None;
    }
    let suffix = " — agent-run rate <id> accept|reject";
    let entry = |candidate: &Unrated| {
        format!(
            "{} ({}, {})",
            candidate.agent_id,
            candidate.model,
            candidate.tier.map_or("-".into(), |tier| tier.to_string())
        )
    };
    let mut count = candidates.len();
    loop {
        let line = format!(
            "Unrated: {}{suffix}",
            candidates[..count]
                .iter()
                .map(entry)
                .collect::<Vec<_>>()
                .join(", ")
        );
        if line.len() <= 512 || count == 1 {
            return Some((line, count));
        }
        count -= 1;
    }
}

/// One reader projection submitted to the writer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectedItem {
    /// Execution.
    pub execution_id: AgentId,
    /// Queue generation read with the facts; `None` for a backfill read.
    pub generation: Option<i64>,
    /// The projection, or `None` when the execution has no exportable record.
    pub projection: Option<Projection>,
}

/// Effect of one stored projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredRecord {
    /// A first revision was stored.
    Inserted,
    /// The revision increased by one.
    Revised,
    /// The projected bytes equal the stored record.
    Unchanged,
    /// No record was stored (not projectable or the execution is gone).
    Skipped,
}

/// Outcome of one export attempt reported back to the writer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ExportOutcome {
    /// Stats accepted the revision (`inserted`, `updated`, `unchanged`,
    /// `stale` or `expired`).
    Delivered,
    /// Stats refused the revision permanently with `code`.
    Refused {
        /// The Stats error code.
        code: String,
    },
}

impl Store<'_> {
    /// Stores reader projections: a new record gets revision 1, a changed
    /// one its stored revision plus one, an equal one nothing. A queue entry
    /// is cleared only when its generation is still the one that was read.
    pub fn store_task_records(
        &mut self,
        items: &[ProjectedItem],
        at: f64,
    ) -> Result<Vec<StoredRecord>> {
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let id = item.execution_id.as_str();
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agents WHERE id=?)",
                [id],
                |r| r.get(0),
            )?;
            let mut effect = StoredRecord::Skipped;
            if exists && let Some(projection) = &item.projection {
                if projection.execution_id != item.execution_id {
                    return Err(invalid("task record projection names another execution"));
                }
                let stored: Option<(i64, String)> = tx
                    .query_row(
                        "SELECT revision,record_json FROM task_records WHERE execution_id=?",
                        [id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                let mut record = projection.record.clone();
                effect = match stored {
                    None => {
                        record["revision"] = json!(1);
                        tx.execute(
                            "INSERT INTO task_records(execution_id,agent_id,sequence,revision,record_json,updated_at) \
                             VALUES(?,?,?,1,?,?)",
                            params![id, projection.agent_id, projection.sequence, record.to_string(), at],
                        )?;
                        StoredRecord::Inserted
                    }
                    Some((revision, stored)) => {
                        record["revision"] = json!(revision);
                        let encoded = record.to_string();
                        if encoded == stored {
                            StoredRecord::Unchanged
                        } else {
                            record["revision"] = json!(revision + 1);
                            tx.execute(
                                "UPDATE task_records SET revision=?,record_json=?,updated_at=?,\
                                 export_error=NULL,export_error_producer=NULL WHERE execution_id=?",
                                params![revision + 1, record.to_string(), at, id],
                            )?;
                            StoredRecord::Revised
                        }
                    }
                };
            }
            if let Some(generation) = item.generation {
                tx.execute(
                    "DELETE FROM task_record_queue WHERE execution_id=? AND generation=?",
                    params![id, generation],
                )?;
            }
            out.push(effect);
        }
        tx.commit()?;
        Ok(out)
    }

    /// Records export outcomes. A delivered revision advances
    /// `exported_revision` (a row revised meanwhile stays pending); a
    /// refusal of the current revision records the code for this producer.
    pub fn record_task_exports(
        &mut self,
        results: &[(AgentId, i64, ExportOutcome)],
        producer: &str,
    ) -> Result<()> {
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        for (id, revision, outcome) in results {
            match outcome {
                ExportOutcome::Delivered => {
                    tx.execute(
                        "UPDATE task_records SET exported_revision=MAX(exported_revision,?1),\
                         export_error=CASE WHEN revision=?1 THEN NULL ELSE export_error END \
                         WHERE execution_id=?2 AND revision>=?1",
                        params![revision, id.as_str()],
                    )?;
                }
                ExportOutcome::Refused { code } => {
                    tx.execute(
                        "UPDATE task_records SET export_error=?,export_error_producer=? \
                         WHERE execution_id=? AND revision=?",
                        params![code, producer, id.as_str(), revision],
                    )?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Marks retained records of executions finished at or after `since`
    /// for re-export (operator recovery of a lost Stats database).
    pub fn reset_task_exports(&mut self, since: f64) -> Result<u64> {
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let changed = tx.execute(
            "UPDATE task_records SET exported_revision=0,export_error=NULL,export_error_producer=NULL \
             WHERE execution_id IN (SELECT id FROM agents WHERE finished_at>=?)",
            [since],
        )?;
        tx.commit()?;
        Ok(changed as u64)
    }

    /// Records that the unrated-agent reminder named `executions` of
    /// `session` at `at`; an execution already named keeps its first time.
    pub fn mark_rate_reminded(
        &mut self,
        session: &str,
        executions: &[AgentId],
        at: f64,
    ) -> Result<()> {
        if executions.is_empty() {
            return Ok(());
        }
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        for id in executions {
            tx.execute(
                "UPDATE agents SET rate_reminded_at=? \
                 WHERE id=? AND orchestrator_session_id=? AND rate_reminded_at IS NULL",
                params![at, id.as_str(), session],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Stores the orchestrator's verdict on one terminal execution.
    ///
    /// `root` is the resolved public agent id. Repeating the same verdict,
    /// reason and note changes nothing; a different value replaces it.
    pub fn rate_execution(
        &mut self,
        root: &AgentId,
        request: &RateRequest,
        at: f64,
    ) -> Result<RateResult> {
        request.validate()?;
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let target: Option<(String, u32, String)> = match request.sequence {
            Some(sequence) => tx
                .query_row(
                    "SELECT id,sequence,status FROM agents \
                     WHERE COALESCE(NULLIF(root_agent_id,''),id)=? AND sequence=?",
                    params![root.as_str(), sequence.get()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?,
            None => tx
                .query_row(
                    "SELECT id,sequence,status FROM agents \
                     WHERE COALESCE(NULLIF(root_agent_id,''),id)=? ORDER BY sequence DESC LIMIT 1",
                    [root.as_str()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?,
        };
        let Some((execution, sequence, status)) = target else {
            return Err(match request.sequence {
                Some(sequence) => invalid(format!(
                    "sequence_not_found: agent {root} has no execution {sequence}"
                )),
                None => Error::NotFound(root.to_string()),
            });
        };
        if !["succeeded", "failed", "timed_out", "cancelled", "lost"].contains(&status.as_str()) {
            return Err(invalid(format!(
                "not_terminal: execution {sequence} of agent {root} is {status}"
            )));
        }
        let previous = tx
            .query_row(
                "SELECT verdict,reason,note,model_fit FROM agent_verdicts WHERE execution_id=?",
                [execution.as_str()],
                |r| {
                    Ok(StoredRating {
                        verdict: r.get(0)?,
                        reason: r.get(1)?,
                        note: r.get(2)?,
                        model_fit: r.get(3)?,
                    })
                },
            )
            .optional()?;
        let reason = request.reason.map(VerdictReason::as_str);
        let note = request.note.as_deref();
        let model_fit = request.model_fit.map(ModelFit::as_str);
        let same = previous.as_ref().is_some_and(|stored| {
            stored.verdict == request.verdict.as_str()
                && stored.reason.as_deref() == reason
                && stored.note.as_deref() == note
                && model_fit.is_none_or(|fit| stored.model_fit.as_deref() == Some(fit))
        });
        let rated_at = if same {
            tx.query_row(
                "SELECT at FROM agent_verdicts WHERE execution_id=?",
                [execution.as_str()],
                |r| r.get(0),
            )?
        } else {
            tx.execute(
                "INSERT INTO agent_verdicts(execution_id,verdict,reason,note,at,model_fit) \
                 VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(execution_id) DO UPDATE SET \
                 verdict=?2,reason=?3,note=?4,at=?5,model_fit=COALESCE(?6,model_fit)",
                params![
                    execution,
                    request.verdict.as_str(),
                    reason,
                    note,
                    at,
                    model_fit
                ],
            )?;
            // The agent's choice, if it has one, keeps the latest rating.
            tx.execute(
                "UPDATE model_choices SET verdict=?2,reason=?3,rated_at=?4,\
                 model_fit=COALESCE(?5,model_fit) WHERE agent_id=?1",
                params![
                    root.as_str(),
                    request.verdict.as_str(),
                    reason,
                    at,
                    model_fit
                ],
            )?;
            at
        };
        tx.commit()?;
        Ok(RateResult {
            agent_id: root.clone(),
            sequence,
            verdict: request.verdict,
            reason: request.reason,
            replaced: previous.is_some() && !same,
            rated_at,
        })
    }
}

/// The stored rating of one execution, compared to detect "nothing changed".
struct StoredRating {
    verdict: String,
    reason: Option<String>,
    note: Option<String>,
    model_fit: Option<String>,
}

/// Parses a stored verdict, for views.
pub fn verdict_of(value: &str) -> Option<Verdict> {
    Verdict::parse(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tier_lines_follow_the_contract() {
        assert_eq!(parse_tier("Tier: B; row: x"), Some('B'));
        assert_eq!(parse_tier("Intro\n  Tier:C ;\nmore"), Some('C'));
        assert_eq!(parse_tier("Tier: b;"), None);
        assert_eq!(parse_tier("x Tier: B;"), None);
        assert_eq!(parse_tier("Tier: G; Tier: A;"), None);
        assert_eq!(parse_tier("Tier: G;\nTier: A;"), Some('A'));
        let late = format!("{}\nTier: A;", "x".repeat(600));
        assert_eq!(parse_tier(&late), None);
    }

    #[test]
    fn nanoseconds_and_counts() {
        assert_eq!(unix_ns(1_796_311_000.0), "1796311000000000000");
        assert_eq!(unix_ns(1.5), "1500000000");
        assert_eq!(count(Some(-1.0)), None);
        assert_eq!(count(Some(2.4)), Some(2));
        assert_eq!(count(Some(f64::NAN)), None);
    }

    #[test]
    fn reminder_line_is_bounded_and_keeps_one_entry() {
        let candidate = |id: &str, tier| Unrated {
            execution_id: "ag-20261203-105322-cdd7329fb6".parse().unwrap(),
            agent_id: id.into(),
            model: "glm-5.4".into(),
            tier,
        };
        let (line, count) = reminder_line(&[
            candidate("ag-20261203-105322-cdd7329fb6", Some('C')),
            candidate("ag-20261203-111502-0a1b2c3d4e", None),
        ])
        .unwrap();
        assert_eq!(count, 2);
        assert_eq!(
            line,
            "Unrated: ag-20261203-105322-cdd7329fb6 (glm-5.4, C), ag-20261203-111502-0a1b2c3d4e (glm-5.4, -) — agent-run rate <id> accept|reject"
        );
        let long = "m".repeat(300);
        let mut many = vec![candidate("a", None), candidate("b", None)];
        for item in &mut many {
            item.model = long.clone();
        }
        let (line, count) = reminder_line(&many).unwrap();
        assert_eq!(count, 1);
        assert!(line.len() <= 512);
        assert!(reminder_line(&[]).is_none());
    }
}
