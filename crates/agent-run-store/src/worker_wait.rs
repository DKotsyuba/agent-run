//! Declared worker waits and harness background tasks, kept as attempt events.
//!
//! Neither fact owns a process, a lifetime or a schema row: both are append-only
//! events of the exact attempt. The idle health check reads them as wait
//! sources; the broker's wait sampler settles a declared wait into one native
//! wake. A new native turn clears a declared wait.

use crate::Store;
use crate::ops::DeclareWorkerWait;
use agent_run_domain::{Result, domain::AgentId, error::invalid};
use agent_run_platform::{fs::sha256, process::watch::WatchIdentity};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};

/// Event kind carrying `declared` and `ended` facts of one explicit wait.
pub const WAIT_EVENT: &str = "worker_wait_v1";
/// Event kind carrying `started` and `finished` facts of harness background tasks.
pub const BACKGROUND_EVENT: &str = "native_background_task_v1";
/// Most live background tasks one reader reports; the rest are only counted away.
const MAX_LIVE_TASKS: usize = 64;

/// The currently declared wait of one attempt.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ActiveWait {
    /// Opaque wait identity, unique per declaration.
    pub id: String,
    /// Worker-supplied reason, one bounded line; untrusted display text.
    pub reason: String,
    /// Watched process of the worker's own tree, if one was named.
    pub pid: Option<i32>,
    /// Declaration time in Unix seconds.
    pub declared_at: f64,
    /// Time at which the wait ends by timeout, in Unix seconds.
    pub deadline: f64,
    /// Exact kernel incarnation of `pid`, when watched.
    #[serde(skip)]
    pub identity: Option<WatchIdentity>,
}

impl ActiveWait {
    /// Public, content-bounded projection used by list/status views.
    pub fn view(&self) -> Value {
        json!({
            "id": self.id, "reason": self.reason, "pid": self.pid,
            "since": self.declared_at, "until": self.deadline,
        })
    }

    /// Decode a declared event payload; ended or malformed payloads are not waits.
    fn from_event(data: &str) -> Option<(Self, u64)> {
        let v: Value = serde_json::from_str(data).ok()?;
        if v["state"] != "declared" {
            return None;
        }
        Some((
            Self {
                id: v["id"].as_str()?.to_owned(),
                reason: v["reason"].as_str()?.to_owned(),
                pid: v["pid"].as_i64().and_then(|pid| i32::try_from(pid).ok()),
                declared_at: v["declared_at"].as_f64()?,
                deadline: v["deadline"].as_f64()?,
                identity: v
                    .get("identity")
                    .filter(|identity| !identity.is_null())
                    .and_then(|identity| serde_json::from_value(identity.clone()).ok()),
            },
            v["turn"].as_u64()?,
        ))
    }
}

/// An active wait together with the attempt that owns it.
#[derive(Debug, Clone)]
pub struct DueWait {
    /// Exact execution owning the wait.
    pub execution: AgentId,
    /// Exact attempt owning the wait.
    pub attempt: String,
    /// The wait to observe.
    pub wait: ActiveWait,
}

/// Why an observed wait ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitOutcome {
    /// The watched process is gone (or the host rebooted).
    Exited,
    /// The deadline passed.
    Timeout,
}

/// One broker observation to settle into a native wake.
#[derive(Debug, Clone, Serialize)]
pub struct WaitSettlement {
    /// Exact execution owning the wait.
    pub execution: AgentId,
    /// Exact attempt owning the wait.
    pub attempt: String,
    /// The wait that was observed ending.
    pub wait_id: String,
    /// How it ended.
    pub outcome: WaitOutcome,
}

/// Facts about harness background tasks of one attempt.
#[derive(Debug, Clone, Default)]
pub struct BackgroundTasks {
    /// Tasks started and not finished, younger than the allowance: id and start time.
    pub live: Vec<(String, f64)>,
    /// Latest finish time of any task of the attempt.
    pub finished_at: Option<f64>,
}

/// Authenticate the exact running attempt and return its captured leader. The
/// broker uses the leader as the root of the process tree a `wait` pid must
/// belong to; the writer repeats the capability check.
pub fn wait_authority(
    conn: &Connection,
    call: &agent_run_domain::worker::WorkerToolCall,
    at: f64,
) -> Result<agent_run_platform::process::Identity> {
    let running =
        crate::worker::authenticate_attempt(conn, &call.run_id, &call.attempt_id, &call.token, at)?
            .is_some_and(|auth| auth.running);
    if !running {
        return Err(invalid("worker attempt is not running"));
    }
    let leader: Option<String> = conn
        .query_row(
            "SELECT leader_json FROM process_ownership WHERE owner_kind='attempt' AND owner_id=?",
            [&call.attempt_id],
            |r| r.get(0),
        )
        .optional()?;
    let leader = leader.ok_or_else(|| invalid("worker process ownership is not recorded yet"))?;
    Ok(serde_json::from_str(&leader)?)
}

/// Insert one attempt-scoped event inside the caller's transaction.
fn insert_event(conn: &Connection, run: &str, attempt: &str, at: f64, data: &Value) -> Result<()> {
    conn.execute(
        "INSERT INTO events(agent_id,attempt_id,at,kind,data_json) VALUES(?,?,?,?,?)",
        params![run, attempt, at, WAIT_EVENT, data.to_string()],
    )?;
    Ok(())
}

/// The newest wait fact of an attempt together with the lifecycle turn counter.
fn latest_wait(conn: &Connection, run: &str, attempt: &str) -> Result<Option<(String, u64)>> {
    Ok(conn
        .query_row(
            "SELECT (SELECT data_json FROM events WHERE agent_id=?1 AND attempt_id=?2 AND kind=?3 \
                 ORDER BY seq DESC LIMIT 1),l.turn_count \
             FROM worker_lifecycle l WHERE l.attempt_id=?2",
            params![run, attempt, WAIT_EVENT],
            |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, u64>(1)?)),
        )
        .optional()?
        .and_then(|(data, turn)| data.map(|data| (data, turn))))
}

impl Store<'_> {
    /// Record one declared wait for the authenticated, running root attempt.
    ///
    /// The broker has already admitted `identity` for a named pid. An identical
    /// repeat within the same turn returns the original wait; a changed
    /// declaration supersedes it. Nothing here signals or owns the process.
    pub fn declare_worker_wait(&mut self, op: &DeclareWorkerWait) -> Result<Value> {
        let DeclareWorkerWait {
            execution: run,
            attempt,
            token,
            request,
            identity,
            max_wait_seconds,
            at,
        } = op;
        let (max_wait_seconds, at) = (*max_wait_seconds, *at);
        let identity = identity.as_ref();
        request.validate()?;
        if request.pid.is_some() != identity.is_some()
            || identity.is_some_and(|i| Some(i.pid) != request.pid)
            || max_wait_seconds == 0
            || !at.is_finite()
            || at < 0.0
        {
            return Err(invalid("invalid wait declaration"));
        }
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let auth = crate::worker::authenticate_attempt(&tx, run, attempt, token, at)?
            .filter(|auth| auth.running);
        if auth.is_none() {
            return Err(invalid("worker attempt is not running"));
        }
        let admissible: bool = tx.query_row(
            "SELECT l.finish_json IS NULL AND l.phase<>'closing' AND NOT EXISTS(SELECT 1 FROM commands c \
             WHERE c.agent_id=?1 AND c.kind='cancel' AND c.state IN ('pending','claimed')) \
             FROM worker_lifecycle l WHERE l.attempt_id=?2",
            params![run.as_str(), attempt],
            |r| r.get(0),
        )?;
        if !admissible {
            return Err(invalid("worker attempt is not running"));
        }
        let timeout = request.timeout_seconds.unwrap_or(max_wait_seconds);
        let latest = latest_wait(&tx, run.as_str(), attempt)?;
        let turn = latest.as_ref().map_or_else(
            || {
                tx.query_row(
                    "SELECT turn_count FROM worker_lifecycle WHERE attempt_id=?",
                    [attempt],
                    |r| r.get::<_, u64>(0),
                )
            },
            |(_, turn)| Ok(*turn),
        )?;
        if let Some((data, _)) = &latest
            && let Some((active, declared_turn)) = ActiveWait::from_event(data)
            && declared_turn == turn
        {
            let same = active.reason == request.reason
                && active.pid == request.pid
                && (active.deadline - active.declared_at - timeout as f64).abs() < 1.0;
            if same {
                tx.commit()?;
                return Ok(receipt(&active, true));
            }
            insert_event(
                &tx,
                run.as_str(),
                attempt,
                at,
                &json!({"version":1,"state":"ended","id":active.id,"outcome":"superseded"}),
            )?;
        }
        let active = ActiveWait {
            id: format!("wait_{}", uuid::Uuid::new_v4().simple()),
            reason: request.reason.trim().to_owned(),
            pid: request.pid,
            declared_at: at,
            deadline: at + timeout as f64,
            identity: identity.cloned(),
        };
        insert_event(
            &tx,
            run.as_str(),
            attempt,
            at,
            &json!({
                "version":1,"state":"declared","id":active.id,"turn":turn,
                "reason":active.reason,"pid":active.pid,"identity":active.identity,
                "declared_at":active.declared_at,"deadline":active.deadline,
            }),
        )?;
        tx.commit()?;
        Ok(receipt(&active, false))
    }

    /// The wait the latest attempt of `run` is currently under, if any. A wait
    /// ends with its turn: any later native turn makes it inactive.
    pub fn active_wait(&self, run: &AgentId) -> Result<Option<ActiveWait>> {
        let attempt: Option<String> = self
            .conn
            .query_row(
                "SELECT id FROM attempts WHERE agent_id=? ORDER BY number DESC LIMIT 1",
                [run.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        match attempt {
            Some(attempt) => self.active_wait_of(run, &attempt),
            None => Ok(None),
        }
    }

    /// Same as [`Self::active_wait`] for an exact attempt.
    pub fn active_wait_of(&self, run: &AgentId, attempt: &str) -> Result<Option<ActiveWait>> {
        let Some((data, turn)) = latest_wait(&self.conn, run.as_str(), attempt)? else {
            return Ok(None);
        };
        Ok(ActiveWait::from_event(&data)
            .filter(|(_, declared)| *declared == turn)
            .map(|(wait, _)| wait))
    }

    /// Every active declared wait of a running, non-closing, unfinished attempt.
    pub fn waits_due(&self) -> Result<Vec<DueWait>> {
        let mut stmt = self.conn.prepare(
            "SELECT a.id,t.id,e.data_json FROM agents a \
             JOIN attempts t ON t.agent_id=a.id JOIN worker_lifecycle l ON l.attempt_id=t.id \
             JOIN events e ON e.seq=(SELECT MAX(x.seq) FROM events x WHERE x.agent_id=a.id \
                 AND x.attempt_id=t.id AND x.kind=?1) \
             WHERE a.status='running' AND a.finished_at IS NULL AND t.ownership_active=1 \
               AND t.finished_at IS NULL AND l.finish_json IS NULL AND l.phase<>'closing' \
               AND json_extract(e.data_json,'$.state')='declared' \
               AND json_extract(e.data_json,'$.turn')=l.turn_count LIMIT 100",
        )?;
        let rows = stmt
            .query_map([WAIT_EVENT], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.into_iter()
            .filter_map(|(run, attempt, data)| {
                let (wait, _) = ActiveWait::from_event(&data)?;
                Some(run.parse().map(|execution| DueWait {
                    execution,
                    attempt,
                    wait,
                }))
            })
            .collect()
    }

    /// Turn observed wait endings into one native wake each. Every ending is
    /// rechecked against the current attempt, turn and finish fences; a wait
    /// that was meanwhile cleared, superseded or closed settles to nothing.
    /// Returns the number of wakes queued.
    pub fn settle_worker_waits(&mut self, settled: &[WaitSettlement], at: f64) -> Result<u64> {
        if !at.is_finite() || at < 0.0 || settled.len() > 100 {
            return Err(invalid("invalid wait settlement"));
        }
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let mut woken = 0;
        for item in settled {
            let run = item.execution.as_str();
            let eligible: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM attempts t JOIN agents a ON a.id=t.agent_id \
                 JOIN worker_lifecycle l ON l.attempt_id=t.id \
                 WHERE t.id=?1 AND t.agent_id=?2 AND t.ownership_active=1 AND t.finished_at IS NULL \
                   AND a.status='running' AND a.finished_at IS NULL AND l.finish_json IS NULL \
                   AND l.phase<>'closing' AND NOT EXISTS(SELECT 1 FROM commands c \
                       WHERE c.agent_id=a.id AND c.kind='cancel' AND c.state IN ('pending','claimed')))",
                params![item.attempt, run],
                |r| r.get(0),
            )?;
            let Some((data, turn)) = latest_wait(&tx, run, &item.attempt)? else {
                continue;
            };
            let Some((wait, declared_turn)) = ActiveWait::from_event(&data) else {
                continue;
            };
            if !eligible || wait.id != item.wait_id || declared_turn != turn {
                continue;
            }
            insert_event(
                &tx,
                run,
                &item.attempt,
                at,
                &json!({"version":1,"state":"ended","id":wait.id,"outcome":item.outcome}),
            )?;
            let text = wake_text(&wait, item.outcome, at);
            let digest = sha256(format!("wait:{}:{}", item.attempt, wait.id).as_bytes());
            woken += u64::from(crate::worker_finish::queue_native_wake(
                &tx,
                &item.execution,
                &item.attempt,
                &digest,
                &text,
                crate::worker_input::InputKind::Wait,
                at,
            )?);
        }
        tx.commit()?;
        Ok(woken)
    }

    /// Background tasks of one attempt: live ones younger than `max_wait`, and
    /// the latest finish. Reads only this attempt's bounded indexed events.
    pub fn background_tasks(
        &self,
        run: &AgentId,
        attempt: &str,
        at: f64,
        max_wait: f64,
    ) -> Result<BackgroundTasks> {
        let mut stmt = self.conn.prepare(
            "SELECT json_extract(s.data_json,'$.task'),s.at FROM events s \
             WHERE s.agent_id=?1 AND s.attempt_id=?2 AND s.kind=?3 \
               AND json_extract(s.data_json,'$.state')='started' AND s.at>?4 \
               AND NOT EXISTS(SELECT 1 FROM events f WHERE f.agent_id=?1 AND f.attempt_id=?2 \
                   AND f.kind=?3 AND json_extract(f.data_json,'$.state')='finished' \
                   AND json_extract(f.data_json,'$.task')=json_extract(s.data_json,'$.task')) \
             ORDER BY s.seq LIMIT ?5",
        )?;
        let live = stmt
            .query_map(
                params![
                    run.as_str(),
                    attempt,
                    BACKGROUND_EVENT,
                    at - max_wait,
                    MAX_LIVE_TASKS as i64
                ],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?)),
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let finished_at: Option<f64> = self.conn.query_row(
            "SELECT MAX(at) FROM events WHERE agent_id=?1 AND attempt_id=?2 AND kind=?3 \
               AND json_extract(data_json,'$.state')='finished'",
            params![run.as_str(), attempt, BACKGROUND_EVENT],
            |r| r.get(0),
        )?;
        Ok(BackgroundTasks { live, finished_at })
    }
}

/// Close a still-declared wait when a new native turn begins. Called from the
/// turn transition's transaction with the new turn already counted.
pub(crate) fn clear_on_new_turn(conn: &Connection, run: &str, at: f64) -> Result<()> {
    conn.execute(
        "INSERT INTO events(agent_id,attempt_id,at,kind,data_json) \
         SELECT ?1,t.id,?2,?3,json_object('version',1,'state','ended','id',json_extract(e.data_json,'$.id'),'outcome','new_turn') \
         FROM attempts t JOIN worker_lifecycle l ON l.attempt_id=t.id \
         JOIN events e ON e.seq=(SELECT MAX(x.seq) FROM events x WHERE x.agent_id=?1 AND x.attempt_id=t.id AND x.kind=?3) \
         WHERE t.agent_id=?1 AND t.ownership_active=1 AND t.finished_at IS NULL \
           AND json_extract(e.data_json,'$.state')='declared' AND json_extract(e.data_json,'$.turn')<l.turn_count",
        params![run, at, WAIT_EVENT],
    )?;
    Ok(())
}

/// Receipt returned to the worker; content-free beyond its own declaration.
fn receipt(wait: &ActiveWait, duplicate: bool) -> Value {
    json!({
        "wait_id": wait.id, "state": "waiting", "reason": wait.reason, "pid": wait.pid,
        "wake_by_seconds": (wait.deadline - wait.declared_at).round(), "duplicate": duplicate,
        "note": "Declared. End your turn now; Agent Run wakes you when the process exits or the wait times out. Any new turn clears it.",
    })
}

/// The short native message that wakes the worker.
fn wake_text(wait: &ActiveWait, outcome: WaitOutcome, at: f64) -> String {
    let reason: String = wait.reason.chars().take(200).collect();
    match (outcome, wait.pid) {
        (WaitOutcome::Exited, Some(pid)) => format!(
            "agent-run/wait-ended\nWait ended: pid {pid} exited (its exit status is not observable here). You were waiting for: {reason}"
        ),
        (WaitOutcome::Exited, None) => {
            format!("agent-run/wait-ended\nWait ended. You were waiting for: {reason}")
        }
        (WaitOutcome::Timeout, pid) => format!(
            "agent-run/wait-ended\nWait timed out after {}s{}. You were waiting for: {reason}",
            (at - wait.declared_at).round().max(0.0),
            pid.map(|pid| format!("; pid {pid} may still be running"))
                .unwrap_or_default(),
        ),
    }
}
