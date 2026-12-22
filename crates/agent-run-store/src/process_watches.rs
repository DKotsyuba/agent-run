//! Durable process-watch registration, observation and wake references.

use crate::Store;
use agent_run_domain::{
    Error, Result, canonical,
    error::invalid,
    process_watch::{OutputStatus, WatchReceipt, WatchRequest, WatchState, WatchTarget},
};
use agent_run_platform::process::watch::{Observation, WatchIdentity};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

/// Facts frozen in the exact attempt and its registered worker catalog.
struct AuthorityRow {
    identity: String,
    request: String,
    leader: String,
    account: String,
    digest: Option<String>,
    launch_uid: Option<u32>,
}

/// Reads the exact active attempt's immutable watch authority and harness proof.
/// The broker preflights before inspecting a PID and the writer repeats the fence.
pub fn watch_authority(
    conn: &Connection,
    call: &agent_run_domain::worker::WorkerToolCall,
    uid: u32,
    at: f64,
) -> Result<(String, agent_run_platform::process::Identity)> {
    let Some(auth) =
        crate::worker::authenticate_attempt(conn, &call.run_id, &call.attempt_id, &call.token, at)?
    else {
        return Err(invalid("invalid worker capability"));
    };
    let row: Option<AuthorityRow> = conn
        .query_row(
            "SELECT a.identity_json,a.request_json,p.leader_json,t.selected_account_id,c.pool_catalog_digest,l.uid
             FROM agents a JOIN attempts t ON t.agent_id=a.id
             JOIN worker_capabilities c ON c.attempt_id=t.id
             JOIN process_ownership p ON p.owner_kind='attempt' AND p.owner_id=t.id
             LEFT JOIN attempt_launches l ON l.attempt_id=t.id AND l.state='bound'
             WHERE a.id=? AND t.id=? AND t.selected_account_id IS NOT NULL AND a.identity_json IS NOT NULL
               AND c.pool_catalog_version=?",
            params![call.run_id.as_str(),call.attempt_id,agent_run_domain::worker::WATCH_CATALOG_VERSION],
            |r| Ok(AuthorityRow {
                identity:r.get(0)?,request:r.get(1)?,leader:r.get(2)?,
                account:r.get(3)?,digest:r.get(4)?,launch_uid:r.get(5)?,
            }),
        )
        .optional()?;
    let Some(AuthorityRow {
        identity,
        request,
        leader,
        account,
        digest,
        launch_uid,
    }) = row
    else {
        return Err(Error::Unsupported("unsupported_process_watch_role".into()));
    };
    let identity: Value = serde_json::from_str(&identity)?;
    let request: Value = serde_json::from_str(&request)?;
    let Some(role) = agent_run_config::role_plan::ResolvedRolePlan::from_payload(
        &identity["authority"]["role_payload"],
    )
    .ok() else {
        return Err(Error::Unsupported("unsupported_process_watch_role".into()));
    };
    let selector = &identity["provider_config"]["managed_attempt_binding"];
    let managed =
        selector["enabled"] == true && selector["role_name"].as_str() == Some(&role.role_name);
    if !role.worker_mcp || role.research_tools_only() {
        return Err(Error::Unsupported("unsupported_process_watch_role".into()));
    }

    if identity["authority"]["harness"] != "codex"
        || identity["provider_config"]["process_observation"]["watch_enabled"] != true
        || request["explicit_finish"] != true
        || !digest
            .as_deref()
            .is_some_and(|digest| agent_run_domain::worker::matches_watch_catalog(managed, digest))
        || if identity["system_route"].is_null() {
            launch_uid.is_some_and(|expected| uid != expected)
        } else {
            launch_uid != Some(uid)
        }
    {
        return Err(Error::Unsupported("unsupported_process_watch_role".into()));
    }
    // A closing attempt can replay its accepted key, but cannot create another watch.
    if !auth.running && !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM process_watch_requests WHERE attempt_id=? AND request_id=?)",
        params![call.attempt_id,call.input["request_id"].as_str()],
        |r| r.get::<_,bool>(0),
    )? {
        return Err(invalid("worker attempt is closing"));
    }
    Ok((
        canonical::sha256_hex(
            &json!({"uid":uid,"account":account,"route":identity["system_route"]["fingerprint"]}),
            true,
        ),
        serde_json::from_str(&leader)?,
    ))
}

/// Find the exact PID generation captured for this attempt by its supervisor.
pub fn captured_member(
    conn: &Connection,
    attempt: &str,
    pid: i32,
) -> Result<Option<agent_run_platform::process::Identity>> {
    let identity: Option<String> = conn.query_row(
        "SELECT identity_json FROM process_members WHERE owner_kind='attempt' AND owner_id=? AND pid=?
         ORDER BY rowid DESC LIMIT 1",
        params![attempt,pid], |r| r.get(0),
    ).optional()?;
    Ok(identity.map(|row| serde_json::from_str(&row)).transpose()?)
}

/// Resolve an accepted request before touching the current PID or file.
pub fn replay(
    conn: &Connection,
    attempt: &str,
    input: &WatchRequest,
) -> Result<Option<WatchReceipt>> {
    let row: Option<(String,String)> = conn.query_row(
        "SELECT request_digest,receipt_json FROM process_watch_requests WHERE attempt_id=? AND request_id=?",
        params![attempt,input.request_id], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let Some((digest, receipt)) = row else {
        return Ok(None);
    };
    if digest != canonical::sha256_hex(&serde_json::to_value(input)?, true) {
        return Err(Error::Conflict);
    }
    let mut receipt: WatchReceipt = serde_json::from_str(&receipt)?;
    receipt.duplicate = true;
    Ok(Some(receipt))
}

impl Store<'_> {
    /// Record a previously observed identity after repeating authorization and limits.
    pub(crate) fn register_process_watch(
        &mut self,
        op: &crate::ops::RegisterProcessWatch,
    ) -> Result<WatchReceipt> {
        let input = WatchRequest::decode(op.call.input.clone())?;
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let (route, leader) = watch_authority(&tx, &op.call, op.uid, op.at)?;
        if let Some(replay) = replay(&tx, &op.call.attempt_id, &input)? {
            return Ok(replay);
        }
        if let WatchTarget::Previous { previous_watch_id } = &input.target {
            let previous = predecessor(&tx, &op.call, &route, previous_watch_id, op.at)?;
            if previous.state != WatchState::Exited
                && op.observed.as_ref() != Some(&previous.identity)
            {
                return Err(invalid("stale_process_identity"));
            }
            if !eligible(&tx, op.call.run_id.as_str(), &op.call.attempt_id)? {
                return Err(invalid("worker attempt is closing"));
            }
            let available: bool = tx.query_row(
                "SELECT (SELECT count(*) FROM process_watches WHERE delivery_attempt_id=?1 AND state IN ('live','unavailable'))<8
                    AND (SELECT count(*) FROM process_watch_requests WHERE attempt_id=?1)<32",
                [&op.call.attempt_id], |r| r.get(0))?;
            if !available {
                return Err(Error::Unsupported("process_watch_capacity".into()));
            }
            if let Some(command) = previous.command {
                tx.execute(
                    "UPDATE commands SET state='completed',completed_at=?2,result_json=json_object('reason','watch_rebound')
                     WHERE id=?1 AND state='pending'",
                     params![command,op.at],
                )?;
            }
            tx.execute(
                "UPDATE process_watches SET delivery_attempt_id=?,command_id=NULL,disposition=NULL WHERE id=?",
                params![op.call.attempt_id,previous_watch_id],
            )?;
            if previous.state == WatchState::Exited {
                queue_completion(
                    &tx,
                    previous_watch_id,
                    &op.call.attempt_id,
                    op.call.run_id.as_str(),
                    op.at,
                )?;
            }
            let receipt = WatchReceipt {
                version: 1,
                watch_id: previous_watch_id.clone(),
                pid: previous.identity.pid,
                started_at_ms: previous.identity.started_at_ms,
                state: previous.state,
                duplicate: false,
                output_status: OutputStatus::Omitted,
            };
            record_receipt(&tx, &op.call.attempt_id, &input, &receipt)?;
            tx.commit()?;
            return Ok(receipt);
        }
        let WatchTarget::Process {
            pid, start_token, ..
        } = &input.target
        else {
            return Err(invalid("invalid_process_watch"));
        };
        let observed = op
            .observed
            .as_ref()
            .ok_or_else(|| invalid("observation_unavailable"))?;
        if observed.pid != *pid
            || observed.uid != op.uid
            || op.harness_token.as_deref() != Some(&leader.token)
            || start_token
                .as_ref()
                .is_some_and(|token| *token != observed.start_token)
        {
            return Err(invalid("stale_process_identity"));
        }
        if !eligible(&tx, op.call.run_id.as_str(), &op.call.attempt_id)? {
            return Err(invalid("worker attempt is closing"));
        }
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM process_members WHERE pid=?1 AND token=?2
             AND (owner_kind<>'attempt' OR owner_id<>?3))",
            params![pid, observed.start_token, op.call.attempt_id],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(Error::Conflict);
        }
        let available: bool = tx.query_row(
            "SELECT (SELECT count(*) FROM process_watches WHERE delivery_attempt_id=?1 AND state IN ('live','unavailable'))<8
                    AND (SELECT count(*) FROM process_watches WHERE state IN ('live','unavailable'))<256
                    AND (SELECT count(*) FROM process_watch_requests WHERE attempt_id=?1)<32",
            [&op.call.attempt_id], |r| r.get(0))?;
        if !available {
            return Err(Error::Unsupported("process_watch_capacity".into()));
        }
        let watch_id = op
            .source_ref
            .clone()
            .unwrap_or_else(|| format!("watch_{}", uuid::Uuid::new_v4().simple()));
        if !agent_run_domain::process_watch::valid_watch_id(&watch_id)
            || (op.has_log_source && (op.source_ref.is_none() || input.log_path.is_none()))
            || (!op.has_log_source && op.marker_digest.is_some())
        {
            return Err(invalid("invalid_process_source"));
        }
        let inserted = tx.execute(
            "INSERT INTO process_watches (id,origin_attempt_id,delivery_attempt_id,uid,route_digest,pid,
                   boot_id,namespace_inode,start_token,started_at_ms,registered_at,next_observation_at,state,source_ref,marker_digest)
             VALUES (?1,?2,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,'live',?11,?12)
             ON CONFLICT DO NOTHING",
            params![watch_id,op.call.attempt_id,op.uid,route,pid,observed.boot_id,observed.namespace_inode.to_string(),
                    observed.start_token,observed.started_at_ms,op.at,op.source_ref,op.marker_digest],
        )?;
        if inserted == 0 {
            return Err(Error::Conflict);
        }
        let receipt = WatchReceipt {
            version: 1,
            watch_id,
            pid: *pid,
            started_at_ms: observed.started_at_ms,
            state: WatchState::Live,
            duplicate: false,
            output_status: if op.has_log_source {
                OutputStatus::Admitted
            } else if input.log_path.is_some() {
                OutputStatus::Disabled
            } else {
                OutputStatus::Omitted
            },
        };
        record_receipt(&tx, &op.call.attempt_id, &input, &receipt)?;
        tx.commit()?;
        Ok(receipt)
    }

    /// Apply one bounded maintenance page. Recording a completion and making its
    /// queue entry visible happen in a single transaction.
    pub(crate) fn settle_process_watches(
        &mut self,
        op: &crate::ops::SettleProcessWatches,
    ) -> Result<()> {
        if op.observations.len() > 64 || !op.at.is_finite() {
            return Err(invalid("invalid process observation page"));
        }
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        for (watch, observation, marker_seen) in &op.observations {
            match observation {
                Observation::Live | Observation::Unavailable => {
                    let (state, delay) = if *observation == Observation::Live {
                        ("live", 2.0)
                    } else {
                        ("unavailable", 10.0)
                    };
                    tx.execute("UPDATE process_watches SET state=?,next_observation_at=? WHERE id=? AND state IN ('live','unavailable')",params![state,op.at+delay,watch])?;
                }
                Observation::Exited | Observation::HostReboot => {
                    let reason = if *observation == Observation::HostReboot {
                        "host_reboot"
                    } else {
                        "exited"
                    };
                    let target: Option<(String,String)> = tx.query_row(
                        "UPDATE process_watches SET state='exited',observed_exit_at=?2,exit_reason=?3,
                            marker_state=CASE WHEN marker_digest IS NULL THEN NULL WHEN ?4 THEN 'seen' ELSE 'unconfirmed' END
                         WHERE id=?1 AND state IN ('live','unavailable')
                         RETURNING delivery_attempt_id,(SELECT agent_id FROM attempts WHERE id=delivery_attempt_id)",
                         params![watch,op.at,reason,marker_seen], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
                    if let Some((attempt, execution)) = target {
                        queue_completion(&tx, watch, &attempt, &execution, op.at)?;
                    }
                }
            }
        }
        tx.execute(
            "UPDATE process_watches SET state='expired' WHERE state IN ('live','unavailable')
             AND EXISTS(SELECT 1 FROM attempts t JOIN agents a ON a.id=t.agent_id
                        WHERE t.id=delivery_attempt_id AND a.finished_at < ?)",
            [op.at - 86_400.0],
        )?;
        tx.commit()?;
        Ok(())
    }
}

/// Active exact attempt eligibility used at queue, claim and input.
pub(crate) fn eligible(conn: &Connection, execution: &str, attempt: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM attempts t JOIN agents a ON a.id=t.agent_id
          JOIN worker_lifecycle l ON l.attempt_id=t.id
          WHERE a.id=?1 AND t.id=?2 AND t.ownership_active=1 AND t.state='running' AND t.finished_at IS NULL
          AND a.status='running' AND a.finished_at IS NULL AND l.finish_json IS NULL AND l.phase<>'closing'
          AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.agent_id=a.id AND c.kind='cancel' AND c.state IN ('pending','claimed')))",
        params![execution,attempt], |r| r.get(0),
    )?)
}

/// Enqueue an opaque watch reference under the exact attempt fence.
fn queue_completion(
    conn: &Connection,
    watch: &str,
    attempt: &str,
    execution: &str,
    at: f64,
) -> Result<()> {
    if !eligible(conn, execution, attempt)? {
        conn.execute(
            "UPDATE process_watches SET disposition='suppressed' WHERE id=?",
            [watch],
        )?;
        return Ok(());
    }
    conn.execute(
        "INSERT INTO commands(agent_id,kind,payload_json,state,created_at) VALUES(?,'steer',?,'pending',?)",
        params![execution,json!({"native_completion":true,"process_watch_id":watch}).to_string(),at],
    )?;
    conn.execute(
        "UPDATE process_watches SET command_id=?,disposition='queued' WHERE id=?",
        params![conn.last_insert_rowid(), watch],
    )?;
    Ok(())
}

/// A stored watch and its exact origin, with an optional account-helper route.
pub struct DueWatch {
    pub id: String,
    pub identity: WatchIdentity,
    pub execution: String,
    pub attempt: String,
    pub route_json: Option<String>,
    pub source_ref: Option<String>,
    pub marker_digest: Option<String>,
}

/// Decodes only the exact persisted kernel facts required for observation.
fn read_identity(row: &rusqlite::Row<'_>, offset: usize) -> rusqlite::Result<WatchIdentity> {
    Ok(WatchIdentity {
        pid: row.get(offset)?,
        uid: row.get(offset + 1)?,
        boot_id: row.get(offset + 2)?,
        namespace_inode: row.get::<_, String>(offset + 3)?.parse().map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                offset + 3,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        start_token: row.get(offset + 4)?,
        started_at_ms: row.get(offset + 5)?,
    })
}

/// Resolve one durable watch in its origin attempt for an account-helper sample.
pub fn helper_identity(
    conn: &Connection,
    execution: &str,
    attempt: &str,
    id: &str,
    uid: u32,
) -> Result<WatchIdentity> {
    conn.query_row(
        "SELECT w.pid,w.uid,w.boot_id,w.namespace_inode,w.start_token,w.started_at_ms
         FROM process_watches w JOIN attempts t ON t.id=w.origin_attempt_id
         WHERE w.id=?1 AND w.origin_attempt_id=?2 AND t.agent_id=?3 AND w.uid=?4
           AND w.state IN ('live','unavailable')",
        params![id, attempt, execution, uid],
        |row| read_identity(row, 0),
    )
    .optional()?
    .ok_or_else(|| invalid("stale_process_watch"))
}

/// Resolve the marker source for one exact origin and UID.
pub fn helper_marker(
    conn: &Connection,
    attempt: &str,
    id: &str,
    uid: u32,
) -> Result<Option<(String, String)>> {
    Ok(conn.query_row(
        "SELECT source_ref,marker_digest FROM process_watches WHERE id=?1 AND origin_attempt_id=?2
           AND uid=?3 AND source_ref IS NOT NULL AND marker_digest IS NOT NULL",
        params![id,attempt,uid], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?)
}

/// Read a fair bounded page of identities due for observation.
pub fn due(conn: &Connection, at: f64) -> Result<Vec<DueWatch>> {
    let mut stmt = conn.prepare(
        "SELECT w.id,w.pid,w.uid,w.boot_id,w.namespace_inode,w.start_token,w.started_at_ms,
                a.id,t.id,json_extract(a.identity_json,'$.system_route'),w.source_ref,w.marker_digest
         FROM process_watches w JOIN attempts t ON t.id=w.origin_attempt_id JOIN agents a ON a.id=t.agent_id
         WHERE w.state IN ('live','unavailable') AND w.next_observation_at<=? ORDER BY w.next_observation_at,w.id LIMIT 64",
    )?;
    let mut page = Vec::new();
    for row in stmt.query_map([at], |row| {
        Ok(DueWatch {
            id: row.get(0)?,
            identity: read_identity(row, 1)?,
            execution: row.get(7)?,
            attempt: row.get(8)?,
            route_json: row.get(9)?,
            source_ref: row.get(10)?,
            marker_digest: row.get(11)?,
        })
    })? {
        page.push(row?);
    }
    Ok(page)
}

/// A referenced locator cannot be reclaimed while its durable watch exists.
pub fn locator_referenced(conn: &Connection, key: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM process_watches WHERE id=?1 AND source_ref=?1)",
        [key],
        |r| r.get(0),
    )?)
}

/// Whether the exact attempt still has a positively verified pending producer.
pub(crate) fn fresh_watch(conn: &Connection, attempt: &str, at: f64) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM process_watches WHERE delivery_attempt_id=?1 AND state='live' AND next_observation_at+2>?2)",
        params![attempt,at], |r|r.get(0),
    )?)
}

/// Outstanding keys bound the broker's pidfd cache.
pub fn outstanding_ids(conn: &Connection) -> Result<std::collections::BTreeSet<String>> {
    let mut statement =
        conn.prepare("SELECT id FROM process_watches WHERE state IN ('live','unavailable')")?;
    Ok(statement
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// Mark possible delivery before handing the claim to the supervisor. Stale
/// commands are consumed here and cannot reach any native session.
pub(crate) fn claim(
    conn: &Connection,
    run: &str,
    command: i64,
    claimant: Option<&str>,
) -> Result<bool> {
    let binding: Option<(String, String)> = conn.query_row(
        "SELECT id,delivery_attempt_id FROM process_watches WHERE command_id=? AND disposition='queued'",
        [command], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let Some((id, attempt)) = binding else {
        return Ok(true);
    };
    if !eligible(conn, run, &attempt)? {
        conn.execute(
            "UPDATE process_watches SET disposition='suppressed' WHERE id=?",
            [id],
        )?;
        conn.execute("UPDATE commands SET state='completed',completed_at=?,result_json='{\"accepted\":false,\"reason\":\"stale_process_watch\"}' WHERE id=?",
            params![agent_run_domain::domain::now(),command])?;
        return Ok(false);
    }
    if claimant.is_some_and(|claimant| claimant != attempt) {
        return Err(Error::Conflict);
    }
    conn.execute(
        "UPDATE process_watches SET disposition='delivery_unknown' WHERE id=?",
        [id],
    )?;
    Ok(true)
}

/// Record positive input acknowledgement or a fixed pre-input refusal.
pub(crate) fn record_input(conn: &Connection, command: i64, result: &Value) -> Result<()> {
    if result["reason"] == "backlog_pressure_unsent" {
        let binding: Option<(String, String)> = conn.query_row(
            "SELECT c.agent_id,w.delivery_attempt_id FROM process_watches w JOIN commands c ON c.id=w.command_id
             WHERE w.command_id=? AND w.disposition='delivery_unknown'",
            [command], |r| Ok((r.get(0)?,r.get(1)?)),
        ).optional()?;
        if let Some((run, attempt)) = binding {
            if eligible(conn, &run, &attempt)? {
                conn.execute("UPDATE commands SET state='pending',claimed_at=NULL,completed_at=NULL,result_json=NULL WHERE id=?", [command])?;
                conn.execute(
                    "UPDATE process_watches SET disposition='queued' WHERE command_id=?",
                    [command],
                )?;
            } else {
                conn.execute(
                    "UPDATE process_watches SET disposition='suppressed' WHERE command_id=?",
                    [command],
                )?;
            }
        }
        return Ok(());
    }
    let disposition = if result["accepted"] == true {
        "input_started"
    } else if result["reason"] == "stale_process_watch" {
        "suppressed"
    } else if result["reason"] == "native_rejected" {
        "input_rejected"
    } else if result["accepted"] == false && crate::worker_input::is_handed(conn, command)? {
        // Bridge never delivered it, so a continuing execution may take the watch over.
        "suppressed"
    } else {
        return Ok(());
    };
    conn.execute("UPDATE process_watches SET disposition=? WHERE command_id=? AND disposition='delivery_unknown'",
        params![disposition,command])?;
    Ok(())
}

/// Durable fixed facts and private locator reference for the supervisor input.
pub struct ClaimedCompletion {
    pub pid: i32,
    pub reason: String,
    pub source_ref: Option<String>,
    pub marker_state: Option<String>,
}

/// Read fixed completion facts only after revalidating the exact delivery
/// binding, current attempt and command claim.
pub fn claimed_completion(
    conn: &Connection,
    execution: &str,
    attempt: &str,
    command: i64,
    watch: &str,
) -> Result<Option<ClaimedCompletion>> {
    Ok(conn
        .query_row(
            "SELECT w.pid,w.exit_reason,CASE WHEN w.origin_attempt_id=w.delivery_attempt_id THEN w.source_ref END,w.marker_state
             FROM process_watches w JOIN commands c ON c.id=w.command_id
             JOIN attempts t ON t.id=w.delivery_attempt_id JOIN agents a ON a.id=t.agent_id
             JOIN worker_lifecycle l ON l.attempt_id=t.id
         WHERE w.id=?1 AND w.delivery_attempt_id=?2 AND w.command_id=?3 AND w.state='exited'
           AND w.disposition='delivery_unknown' AND c.agent_id=?4 AND c.state='claimed'
           AND a.id=?4 AND a.status='running' AND a.finished_at IS NULL
           AND t.ownership_active=1 AND t.state='running' AND t.finished_at IS NULL
           AND l.finish_json IS NULL AND l.phase<>'closing'
           AND NOT EXISTS(SELECT 1 FROM commands k WHERE k.agent_id=a.id AND k.kind='cancel' AND k.state IN ('pending','claimed'))",
            params![watch, attempt, command, execution],
            |r| Ok(ClaimedCompletion {
                pid: r.get(0)?,
                reason: r.get(1)?,
                source_ref: r.get(2)?,
                marker_state: r.get(3)?,
            }),
        )
        .optional()?)
}

/// Keep one immutable receipt per attempt and authenticated request key.
fn record_receipt(
    conn: &Connection,
    attempt: &str,
    input: &WatchRequest,
    receipt: &WatchReceipt,
) -> Result<()> {
    conn.execute(
        "INSERT INTO process_watch_requests VALUES(?,?,?,?,?)",
        params![
            attempt,
            input.request_id,
            canonical::sha256_hex(&serde_json::to_value(input)?, true),
            receipt.watch_id,
            serde_json::to_string(receipt)?
        ],
    )?;
    Ok(())
}

/// Previous watch with a transferable binding. The query proves lineage,
/// immediate predecessor, same account and no cancellation or attempted input.
pub struct PreviousWatch {
    pub identity: WatchIdentity,
    pub state: WatchState,
    pub command: Option<i64>,
}

/// Read the same rebind authority before observation and under the writer lock.
pub fn predecessor(
    conn: &Connection,
    call: &agent_run_domain::worker::WorkerToolCall,
    route: &str,
    id: &str,
    at: f64,
) -> Result<PreviousWatch> {
    conn.query_row(
        "SELECT w.pid,w.uid,w.boot_id,w.namespace_inode,w.start_token,w.started_at_ms,w.state,w.command_id
         FROM process_watches w JOIN attempts t ON t.id=w.delivery_attempt_id
         JOIN agents prev ON prev.id=t.agent_id JOIN agents next ON next.parent_agent_id=prev.id
         WHERE w.id=?1 AND w.route_digest=?2 AND next.id=?3 AND prev.finished_at>=?4
           AND prev.status<>'cancelled' AND next.sequence=prev.sequence+1
           AND next.root_agent_id=CASE WHEN prev.root_agent_id='' THEN prev.id ELSE prev.root_agent_id END
           AND w.state IN ('live','unavailable','exited')
           AND (w.source_ref IS NULL OR (
               next.workdir=prev.workdir AND json_extract(next.identity_json,'$.authority.role_payload')=
                                           json_extract(prev.identity_json,'$.authority.role_payload')
               AND json_extract(next.identity_json,'$.provider_config_sha256')=
                   json_extract(prev.identity_json,'$.provider_config_sha256')
           ))
           AND COALESCE(w.disposition,'queued') IN ('queued','suppressed')
           AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.agent_id=prev.id AND c.kind='cancel')",
        params![id,route,call.run_id.as_str(),at-86_400.0],
        |r| {
            let state: String = r.get(6)?;
            Ok(PreviousWatch {
                identity: WatchIdentity {
                    pid:r.get(0)?,uid:r.get(1)?,boot_id:r.get(2)?,namespace_inode:r.get::<_,String>(3)?.parse().unwrap_or_default(),
                    start_token:r.get(4)?,started_at_ms:r.get(5)?,
                },
                state: match state.as_str() {
                    "live"=>WatchState::Live,
                    "exited"=>WatchState::Exited,
                    _=>WatchState::Unavailable,
                },
                command:r.get(7)?,
            })
        },
    ).optional()?.ok_or_else(|| invalid("stale_process_watch"))
}

/// Retained watch evidence and its account-private locator reference.
pub struct OwnerWatch {
    pub id: String,
    pub identity: WatchIdentity,
    pub attempt: String,
    pub source_ref: Option<String>,
    pub state: String,
    pub observed_exit_at: Option<f64>,
    pub exit_reason: Option<String>,
}

/// Read exact-origin watches in bounded display order.
pub fn owner_watches(conn: &Connection, run: &str) -> Result<Vec<OwnerWatch>> {
    let mut statement = conn.prepare(
        "SELECT w.id,w.pid,w.uid,w.boot_id,w.namespace_inode,w.start_token,w.started_at_ms,
                t.id,w.source_ref,w.state,w.observed_exit_at,w.exit_reason
         FROM process_watches w JOIN attempts t ON t.id=w.origin_attempt_id
         WHERE t.agent_id=?1 AND w.state IN ('live','unavailable','exited')
         ORDER BY w.state='exited',w.observed_exit_at DESC,w.id LIMIT 65",
    )?;
    Ok(statement
        .query_map([run], |row| {
            Ok(OwnerWatch {
                id: row.get(0)?,
                identity: read_identity(row, 1)?,
                attempt: row.get(7)?,
                source_ref: row.get(8)?,
                state: row.get(9)?,
                observed_exit_at: row.get(10)?,
                exit_reason: row.get(11)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Resolve the same provider execution fence used by versioned status.
pub fn owner_execution_ref(
    conn: &Connection,
    run: &agent_run_domain::domain::AgentId,
) -> Result<Option<agent_run_domain::batch::ExecutionRef>> {
    if crate::status::verified_provider_request(conn, run)?.is_none() {
        return Ok(None);
    }
    let first: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT id,selected_account_id FROM attempts WHERE agent_id=? AND number=1",
            [run.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    Ok(first.and_then(|(id, account)| {
        account?
            .parse::<agent_run_domain::catalog::AccountId>()
            .ok()?;
        agent_run_domain::batch::ExecutionRef::from_first_provider_attempt(run, &id).ok()
    }))
}

/// Read bounded exact-attempt harness and captured descendant identities.
pub fn owner_members(
    conn: &Connection,
    run: &str,
) -> Result<Vec<(String, bool, agent_run_platform::process::Identity)>> {
    let mut stmt = conn.prepare(
        "SELECT t.id,1,p.leader_json FROM attempts t JOIN process_ownership p
           ON p.owner_kind='attempt' AND p.owner_id=t.id WHERE t.agent_id=?1
         UNION ALL
         SELECT t.id,0,p.identity_json FROM attempts t JOIN process_members p
           ON p.owner_kind='attempt' AND p.owner_id=t.id WHERE t.agent_id=?1
         LIMIT 4097",
    )?;
    let rows = stmt.query_map([run], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get::<_, String>(2)?))
    })?;
    rows.map(|row| {
        let (attempt, root, identity) = row?;
        Ok((attempt, root, serde_json::from_str(&identity)?))
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_run_domain::domain::AgentId;

    const RUN: &str = "ag-20261202-200000-0123456789";
    const WATCH: &str = "watch_00000000000000000000000000000001";

    /// Seed only the writer's queue/lifecycle inputs, independently of providers.
    fn start(store: &Store<'_>) {
        store.conn.execute(
            "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,config_revision)
             VALUES(?,'codex','model','profile','task','task','/tmp','{}','running',1,'config')",
            [RUN],
        ).unwrap();
        store.conn.execute(
            "INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active)
             VALUES('attempt',?,1,'running','{}',1,1)", [RUN],
        ).unwrap();
        store.conn.execute(
            "INSERT INTO worker_capabilities(attempt_id,token_sha256,created_at) VALUES('attempt',printf('%064d',0),1)", [],
        ).unwrap();
        store.conn.execute(
            "INSERT INTO worker_lifecycle(attempt_id,phase,transition_at) VALUES('attempt','running',1)", [],
        ).unwrap();
        store.conn.execute(
            "INSERT INTO process_watches(id,origin_attempt_id,delivery_attempt_id,uid,route_digest,pid,
                   boot_id,namespace_inode,start_token,started_at_ms,registered_at,next_observation_at,state)
             VALUES(?,'attempt','attempt',1000,'route',2,'boot','1','linux:boot:123',1000,1,1,'live')",
            [WATCH],
        ).unwrap();
    }

    /// The persisted exit is queued once, held through active turns and never
    /// replayed after the durable claim even if the broker connection is lost.
    #[test]
    fn process_watch_exit_survives_reopen_before_queue_and_claim() {
        let home = tempfile::tempdir().unwrap();
        let run: AgentId = RUN.parse().unwrap();
        {
            let store = crate::fixture::initialize(home.path()).unwrap();
            start(&store);
        }
        let exit = crate::ops::SettleProcessWatches {
            observations: vec![(WATCH.into(), Observation::Exited, false)],
            at: 2.0,
        };
        {
            let mut store = crate::fixture::initialize(home.path()).unwrap();
            assert_eq!(due(&store.conn, 2.0).unwrap().len(), 1);
            store.settle_process_watches(&exit).unwrap();
            assert!(store.claim_command_for_turn(&run, false).unwrap().is_none());
        }
        let command = {
            let mut store = crate::fixture::initialize(home.path()).unwrap();
            store.settle_process_watches(&exit).unwrap();
            let (command, kind, payload) =
                store.claim_command_for_turn(&run, true).unwrap().unwrap();
            assert_eq!(kind, "steer");
            assert_eq!(
                payload,
                json!({"process_watch_id":WATCH,"native_completion":true})
            );
            assert!(
                claimed_completion(&store.conn, RUN, "wrong", command, WATCH)
                    .unwrap()
                    .is_none()
            );
            assert!(
                claimed_completion(&store.conn, RUN, "attempt", command, WATCH)
                    .unwrap()
                    .is_some()
            );
            command
        };
        let mut store = crate::fixture::initialize(home.path()).unwrap();
        store.settle_process_watches(&exit).unwrap();
        assert!(store.claim_command_for_turn(&run, true).unwrap().is_none());
        assert_eq!(
            store
                .conn
                .query_row(
                    "SELECT disposition FROM process_watches WHERE id=?",
                    [WATCH],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
            "delivery_unknown"
        );
        store
            .complete_command(&run, command, &json!({"accepted":true}))
            .unwrap();
        assert_eq!(
            store
                .conn
                .query_row(
                    "SELECT disposition FROM process_watches WHERE id=?",
                    [WATCH],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
            "input_started"
        );
    }

    /// Cancellation is claimable during active turns and revokes an already
    /// claimed wake before native input.
    #[test]
    fn process_watch_cancel_revokes_claim() {
        let home = tempfile::tempdir().unwrap();
        let run: AgentId = RUN.parse().unwrap();
        let mut store = crate::fixture::initialize(home.path()).unwrap();
        start(&store);
        store
            .settle_process_watches(&crate::ops::SettleProcessWatches {
                observations: vec![(WATCH.into(), Observation::Exited, false)],
                at: 2.0,
            })
            .unwrap();
        let (command, _, _) = store.claim_command_for_turn(&run, true).unwrap().unwrap();
        store.conn.execute("INSERT INTO commands(agent_id,kind,payload_json,state,created_at) VALUES(?,'cancel','{}','pending',3)",[RUN]).unwrap();
        assert!(
            claimed_completion(&store.conn, RUN, "attempt", command, WATCH)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .claim_command_for_turn(&run, false)
                .unwrap()
                .unwrap()
                .1,
            "cancel"
        );
    }

    /// Finish suppresses a late queue, and only the immediate same-route
    /// successor can take the retained result under a fresh capability.
    #[test]
    fn process_watch_finish_and_explicit_rebind_fences() {
        let home = tempfile::tempdir().unwrap();
        let mut store = crate::fixture::initialize(home.path()).unwrap();
        start(&store);
        store.conn.execute(
            "UPDATE worker_lifecycle SET phase='closing',finish_json='{}',finish_sha256=printf('%064d',0),accepted_at=2 WHERE attempt_id='attempt'",
            [],
        ).unwrap();
        store
            .settle_process_watches(&crate::ops::SettleProcessWatches {
                observations: vec![(WATCH.into(), Observation::Exited, false)],
                at: 2.0,
            })
            .unwrap();
        assert_eq!(
            store
                .conn
                .query_row("SELECT count(*) FROM commands", [], |row| row
                    .get::<_, usize>(0))
                .unwrap(),
            0
        );
        const NEXT: &str = "ag-20261202-200001-0123456789";
        store
            .conn
            .execute(
                "UPDATE agents SET status='succeeded',finished_at=3 WHERE id=?",
                [RUN],
            )
            .unwrap();
        store.conn.execute(
            "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,
                                config_revision,parent_agent_id,root_agent_id,sequence)
             VALUES(?1,'codex','model','profile','task','task','/tmp','{}','running',4,'config',?2,?2,2)",
            params![NEXT,RUN],
        ).unwrap();
        let call = agent_run_domain::worker::WorkerToolCall {
            run_id: NEXT.parse().unwrap(),
            attempt_id: "successor".into(),
            token: "unused".into(),
            tool: "watch_process".into(),
            input: json!({"request_id":"rebind","target":{"previous_watch_id":WATCH}}),
        };
        assert_eq!(
            predecessor(&store.conn, &call, "route", WATCH, 4.0)
                .unwrap()
                .state,
            WatchState::Exited
        );
        assert!(predecessor(&store.conn, &call, "different-route", WATCH, 4.0).is_err());
        assert!(predecessor(&store.conn, &call, "route", WATCH, 86_404.0).is_err());
        store
            .conn
            .execute(
                "UPDATE process_watches SET disposition='delivery_unknown' WHERE id=?",
                [WATCH],
            )
            .unwrap();
        assert!(predecessor(&store.conn, &call, "route", WATCH, 4.0).is_err());
    }

    /// On the Bridge route the carrier checks the claim again before the write. A
    /// result Bridge never delivered stays available to a continuing execution.
    #[test]
    fn process_watch_through_bridge_is_rechecked_and_rebindable() {
        use crate::worker_input::{
            BridgeEnd, InputChange, InputKind, ROUTE_EVENT, WriteRefusal, WriteStart, event_id,
            scope, subject,
        };
        let home = tempfile::tempdir().unwrap();
        let run: AgentId = RUN.parse().unwrap();
        let mut store = crate::fixture::initialize(home.path()).unwrap();
        start(&store);
        store
            .event(&run, ROUTE_EVENT, &json!({"route":"bridge"}))
            .unwrap();
        store
            .settle_process_watches(&crate::ops::SettleProcessWatches {
                observations: vec![(WATCH.into(), Observation::Exited, false)],
                at: 2.0,
            })
            .unwrap();
        let (command, _, payload) = store.claim_command_for_turn(&run, true).unwrap().unwrap();
        assert_eq!(subject(&payload).unwrap(), (InputKind::Process, None));
        assert!(
            store
                .hand_over_command(&run, command, InputKind::Process, "exited", None)
                .unwrap()
        );
        let (event, scope) = (event_id(&run, command), scope(&run));
        let begin = |store: &mut Store<'_>, attempt| {
            store
                .begin_command_write(&run, attempt, &event, Some(&scope))
                .unwrap()
        };
        assert_eq!(
            begin(&mut store, "attempt"),
            WriteStart::Started {
                command_id: command
            }
        );
        store
            .complete_command(
                &run,
                command,
                &json!({"accepted":false,"reason":"native_rejected"}),
            )
            .unwrap();
        // The watch belongs to the attempt that saw the process.
        store
            .conn
            .execute_batch(&format!(
                "UPDATE attempts SET ownership_active=0,finished_at=3 WHERE id='attempt';
                 INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active)
                   VALUES('next','{RUN}',2,'running','{{}}',3,1);
                 INSERT INTO worker_capabilities(attempt_id,token_sha256,created_at) VALUES('next',printf('%064d',1),3);
                 INSERT INTO worker_lifecycle(attempt_id,phase,transition_at) VALUES('next','running',3);"
            ))
            .unwrap();
        assert_eq!(
            begin(&mut store, "next"),
            WriteStart::Refused {
                reason: WriteRefusal::Stale
            }
        );
        assert!(
            store
                .update_input(
                    &run,
                    command,
                    &InputChange::Settle {
                        end: BridgeEnd::NotDelivered,
                        ruled_out: false,
                    }
                )
                .unwrap()
        );
        assert_eq!(
            store
                .conn
                .query_row("SELECT disposition FROM process_watches", [], |row| row
                    .get::<_, String>(
                    0
                ))
                .unwrap(),
            "suppressed"
        );
    }

    /// A known pre-input failure requeues the original command, while a
    /// later uncertain write keeps that command terminal and suppresses retry.
    #[test]
    fn process_watch_unsent_retry_keeps_completion_key() {
        let home = tempfile::tempdir().unwrap();
        let run: AgentId = RUN.parse().unwrap();
        let mut store = crate::fixture::initialize(home.path()).unwrap();
        start(&store);
        store
            .settle_process_watches(&crate::ops::SettleProcessWatches {
                observations: vec![(WATCH.into(), Observation::Exited, false)],
                at: 2.0,
            })
            .unwrap();
        let command = store.claim_command_for_turn(&run, true).unwrap().unwrap().0;
        store
            .complete_command(
                &run,
                command,
                &json!({"accepted":false,"reason":"backlog_pressure_unsent"}),
            )
            .unwrap();
        assert_eq!(
            store.claim_command_for_turn(&run, true).unwrap().unwrap().0,
            command
        );
        store
            .complete_command(
                &run,
                command,
                &json!({"accepted":null,"reason":"reply_timeout"}),
            )
            .unwrap();
        assert!(store.claim_command_for_turn(&run, true).unwrap().is_none());
    }

    /// Request digests preserve the original receipt through process exit.
    #[test]
    fn process_watch_exact_replay_conflicts_with_changed_inputs() {
        let home = tempfile::tempdir().unwrap();
        let mut store = crate::fixture::initialize(home.path()).unwrap();
        start(&store);
        let input = WatchRequest::decode(json!({"request_id":"r","target":{"pid":2}})).unwrap();
        let receipt = WatchReceipt {
            version: 1,
            watch_id: WATCH.into(),
            pid: 2,
            started_at_ms: 1000,
            state: WatchState::Live,
            duplicate: false,
            output_status: OutputStatus::Omitted,
        };
        record_receipt(&store.conn, "attempt", &input, &receipt).unwrap();
        store
            .settle_process_watches(&crate::ops::SettleProcessWatches {
                observations: vec![(WATCH.into(), Observation::Exited, false)],
                at: 2.0,
            })
            .unwrap();
        let replayed = replay(&store.conn, "attempt", &input).unwrap().unwrap();
        assert_eq!(replayed.watch_id, WATCH);
        assert!(replayed.duplicate);
        assert_eq!(replayed.state, WatchState::Live);
        let changed = WatchRequest::decode(json!({"request_id":"r","target":{"pid":3}})).unwrap();
        assert!(matches!(
            replay(&store.conn, "attempt", &changed),
            Err(Error::Conflict)
        ));
    }
}
