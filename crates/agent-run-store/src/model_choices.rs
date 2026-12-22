//! Choices of delegated starts (`docs/delegated-start.md`): one row per agent,
//! written in its admission transaction, kept 90 days independently of agent
//! history, and the single replay rule of delegated requests.

use crate::{Result, Store, admission, provider_admission::ProviderAdmission, task_records};
use agent_run_domain::{
    Error,
    domain::{AgentId, StartRequest, now},
    selection::{ModelChoice, Selection, SelectionExample},
    task_record::ModelFit,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde_json::Value;

/// Lifetime of a stored choice after admission.
pub const CHOICE_SECONDS: f64 = 90.0 * 86_400.0;
/// Rows removed by one maintenance pass.
const PRUNE_BATCH: i64 = 500;
/// Characters of one selection example.
const EXAMPLE_CHARS: usize = 4000;
/// Encoded bytes of one page, well inside the 1 MiB socket frame.
const PAGE_BYTES: usize = 768 * 1024;

/// The delegated facts admitted together with a new agent.
#[derive(Debug, Clone, Serialize)]
pub struct Delegated {
    /// Verified UID of the calling peer.
    pub owner_uid: u32,
    /// Digest of the delegated request alone, never of choice or selection.
    pub digest: String,
    /// Validated classification, stored as given.
    pub selection: Selection,
    /// Earliest expiry of the pace evidence admission relied on.
    pub evidence_until: Option<f64>,
}

/// Refuses an admission whose pace evidence expired while it was queued.
pub(crate) fn check_evidence(
    delegated: &Delegated,
    provider: &agent_run_domain::catalog::ProviderId,
    model: &str,
) -> Result<()> {
    if delegated.evidence_until.is_some_and(|until| now() >= until) {
        return Err(
            agent_run_domain::catalog::QuotaAdmissionError::QuotaUnavailable {
                provider: provider.clone(),
                model: model.to_owned(),
            }
            .into(),
        );
    }
    Ok(())
}

/// The replay rule of a delegated request, run before and inside its admission.
///
/// The same owner, request id and digest return the committed start, or
/// [`Error::RequestExpired`] once its execution has left history. A different
/// digest, or a request id a plain start already used in the request's
/// namespace, is [`Error::Conflict`]. `None` means nothing was admitted.
pub(crate) fn replay(
    conn: &Connection,
    owner_uid: u32,
    effective: &StartRequest,
    digest: &str,
) -> Result<Option<ProviderAdmission>> {
    let Some(request_id) = effective.request_id.as_deref() else {
        return Ok(None);
    };
    let choice: Option<(String, String)> = conn
        .query_row(
            "SELECT agent_id,request_digest FROM model_choices WHERE owner_uid=? AND request_id=?",
            params![owner_uid, request_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((agent, stored)) = choice else {
        let session = admission::replay_session(conn, effective)?;
        if (effective.orchestrator.is_none() || session.is_some())
            && admission::replay_in_transaction(conn, effective, session.as_deref())?.is_some()
        {
            return Err(Error::Conflict);
        }
        return Ok(None);
    };
    if stored != digest {
        return Err(Error::Conflict);
    }
    let attempt: Option<(String, String)> = conn
        .query_row(
            "SELECT id,selected_account_id FROM attempts WHERE agent_id=? AND number=1",
            [&agent],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((attempt_id, account)) = attempt else {
        return Err(Error::RequestExpired);
    };
    Ok(Some(ProviderAdmission {
        agent_id: agent.parse()?,
        attempt_id,
        account_id: account.parse()?,
        created: false,
    }))
}

/// Whether `owner_uid` still has a stored choice under `request_id`.
pub(crate) fn holds_request(conn: &Connection, owner_uid: u32, request_id: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM model_choices WHERE owner_uid=? AND request_id=?)",
        params![owner_uid, request_id],
        |row| row.get(0),
    )?)
}

/// Writes the choice of a newly admitted agent inside its admission.
pub(crate) fn insert(
    tx: &Connection,
    agent: &AgentId,
    request: &agent_run_domain::ProviderStartRequest,
    delegated: &Delegated,
) -> Result<()> {
    tx.execute(
        "INSERT INTO model_choices(agent_id,owner_uid,request_id,request_digest,admitted_at,\
         profile,task,provider,model,effort,selection_json) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        params![
            agent.as_str(),
            delegated.owner_uid,
            request.request_id,
            delegated.digest,
            now(),
            request.profile,
            request.task,
            request.provider.as_str(),
            request.model,
            request.effort,
            serde_json::to_string(&delegated.selection)?,
        ],
    )?;
    Ok(())
}

/// Removes one bounded batch of choices admitted before `cutoff`.
pub(crate) fn delete_expired(tx: &Connection, cutoff: f64) -> Result<usize> {
    Ok(tx.execute(
        "DELETE FROM model_choices WHERE rowid IN \
         (SELECT rowid FROM model_choices WHERE admitted_at < ? ORDER BY admitted_at LIMIT ?)",
        params![cutoff, PRUNE_BATCH],
    )?)
}

/// Columns of one choice in [`read_choice`] order.
const COLUMNS: &str = "agent_id,owner_uid,request_id,request_digest,admitted_at,profile,task,\
    provider,model,effort,selection_json,verdict,reason,model_fit,rated_at";

/// Decodes one row selected with [`COLUMNS`].
fn read_choice(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, ModelChoice)> {
    let agent: String = row.get(0)?;
    let invalid = |index: usize| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Text,
            "invalid stored model choice".into(),
        )
    };
    let choice = ModelChoice {
        agent_id: agent.parse().map_err(|_| invalid(0))?,
        owner_uid: row.get(1)?,
        request_id: row.get(2)?,
        request_digest: row.get(3)?,
        admitted_at: row.get(4)?,
        profile: row.get(5)?,
        task: row.get(6)?,
        provider: row.get(7)?,
        model: row.get(8)?,
        effort: row.get(9)?,
        selection: serde_json::from_str::<Value>(&row.get::<_, String>(10)?)
            .map_err(|_| invalid(10))?,
        verdict: row.get(11)?,
        reason: row.get(12)?,
        model_fit: row
            .get::<_, Option<String>>(13)?
            .and_then(|value| ModelFit::parse(&value)),
        rated_at: row.get(14)?,
        task_truncated: false,
    };
    Ok((agent, choice))
}

/// Encoded size of one value as a frame carries it.
fn encoded<T: Serialize>(value: &T) -> Result<usize> {
    Ok(serde_json::to_vec(value)?.len())
}

impl Store<'_> {
    /// The delegated replay rule, read in one snapshot before an admission is
    /// prepared.
    pub fn replay_selected(
        &self,
        owner_uid: u32,
        effective: &StartRequest,
        digest: &str,
    ) -> Result<Option<ProviderAdmission>> {
        let read = self.conn.unchecked_transaction()?;
        replay(&read, owner_uid, effective, digest)
    }

    /// The stored choice of `agent`, if it was a delegated start.
    pub fn model_choice(&self, agent: &AgentId) -> Result<Option<ModelChoice>> {
        Ok(self
            .conn
            .query_row(
                &format!("SELECT {COLUMNS} FROM model_choices WHERE agent_id=?"),
                [agent.as_str()],
                read_choice,
            )
            .optional()?
            .map(|(_, choice)| choice))
    }

    /// One page of an owner's choices, oldest first, and the cursor of the next.
    ///
    /// A page ends at `limit` rows or when the next row would not fit a socket
    /// frame; a single oversized row is returned with its task shortened and
    /// `task_truncated` set.
    pub fn model_choices_page(
        &self,
        owner_uid: u32,
        since: Option<f64>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<ModelChoice>, Option<String>)> {
        let invalid = agent_run_domain::error::invalid;
        let (after_at, after_id) = match after {
            None => (-1.0, ""),
            Some(cursor) => cursor
                .split_once(':')
                .and_then(|(at, id)| Some((f64::from_bits(u64::from_str_radix(at, 16).ok()?), id)))
                .ok_or_else(|| invalid("invalid model choices cursor"))?,
        };
        let mut statement = self.conn.prepare(&format!(
            "SELECT {COLUMNS} FROM model_choices WHERE owner_uid=?1 AND admitted_at>=?2 \
             AND (admitted_at>?3 OR (admitted_at=?3 AND agent_id>?4)) \
             ORDER BY admitted_at,agent_id LIMIT ?5"
        ))?;
        let mut rows = statement.query_map(
            params![
                owner_uid,
                since.unwrap_or(0.0),
                after_at,
                after_id,
                i64::from(limit) + 1
            ],
            read_choice,
        )?;
        let mut page: Vec<ModelChoice> = Vec::new();
        let mut bytes = 0;
        let mut next = None;
        for row in &mut rows {
            let (_, mut choice) = row?;
            let mut size = encoded(&choice)?;
            if page.len() == limit as usize || (!page.is_empty() && bytes + size > PAGE_BYTES) {
                next = page
                    .last()
                    .map(|last| format!("{:016x}:{}", last.admitted_at.to_bits(), last.agent_id));
                break;
            }
            while size > PAGE_BYTES && !choice.task.is_empty() {
                let mut keep = choice.task.len() / 2;
                while !choice.task.is_char_boundary(keep) {
                    keep -= 1;
                }
                choice.task.truncate(keep);
                choice.task_truncated = true;
                size = encoded(&choice)?;
            }
            bytes += size;
            page.push(choice);
        }
        Ok((page, next))
    }

    /// Newest labelled examples of one owner, at most `limit` and one frame.
    ///
    /// Explicit starts come from history: a first execution with a `Tier:`
    /// line and verdict `accept`. Delegated starts are those rated `fits`.
    pub fn selection_examples(&self, owner_uid: u32, limit: u32) -> Result<Vec<SelectionExample>> {
        let read = self.conn.unchecked_transaction()?;
        let mut statement = read.prepare(
            "SELECT agent_id,task,tier,at FROM (\
               SELECT a.id AS agent_id,a.task AS task,NULL AS tier,a.created_at AS at \
                 FROM agents a \
                 JOIN agent_verdicts v ON v.execution_id=a.id AND v.verdict='accept' \
                 JOIN orchestrator_sessions s ON s.id=a.orchestrator_session_id \
                 WHERE s.owner_uid=?1 AND a.sequence=1 AND instr(a.task,'Tier:')>0 \
                 AND NOT EXISTS (SELECT 1 FROM model_choices c WHERE c.agent_id=a.id) \
               UNION ALL \
               SELECT agent_id,task,json_extract(selection_json,'$.tier'),admitted_at \
                 FROM model_choices WHERE owner_uid=?1 AND model_fit='fits'\
             ) ORDER BY at DESC,agent_id DESC",
        )?;
        let mut rows = statement.query(params![owner_uid])?;
        let mut examples = Vec::new();
        let mut bytes = 0;
        while examples.len() < limit as usize
            && let Some(row) = rows.next()?
        {
            let agent: String = row.get(0)?;
            let task: String = row.get(1)?;
            let tier = match row.get::<_, Option<String>>(2)? {
                Some(tier) => tier.chars().next(),
                None => task_records::parse_tier(&task),
            };
            let Some(tier) = tier else {
                continue;
            };
            let text: String = task
                .split_inclusive('\n')
                .filter(|line| !line.trim_start().starts_with("Tier:"))
                .collect::<String>()
                .chars()
                .take(EXAMPLE_CHARS)
                .collect();
            let example = SelectionExample {
                agent_id: agent.parse()?,
                tier,
                text,
            };
            bytes += encoded(&example)?;
            if bytes > PAGE_BYTES {
                break;
            }
            examples.push(example);
        }
        Ok(examples)
    }
}
