//! Bounded changed-only active-agent context for UserPromptSubmit hooks.
//!
//! Run injects only its own execution state. Provider capacity and quota
//! context belong to Agent Quota's own hook.

use crate::{
    Error, Result,
    config::Config,
    domain::{AgentId, OrchestratorRef, now},
    error::invalid,
    state::Store,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

/// Absolute ceiling for every host-injected context block.
pub const CONTEXT_HARD_LIMIT_CHARS: usize = 2500;
/// Reserved maximum allocation for the active-agent summary.
pub const ACTIVE_BLOCK_MAX_CHARS: usize = 600;
/// End-to-end cooperative budget for optional context, including SQL and persistence.
const HOOK_BUDGET: Duration = Duration::from_millis(750);
/// Local SQL allowance before persistence.
const READ_BUDGET: Duration = Duration::from_millis(250);
/// Existing maximum wait for the writer acknowledgement.
const WRITE_BUDGET: Duration = Duration::from_millis(500);
const MAX_LISTED_AGENTS: usize = 5;
/// Most unrated agents one reminder line names (task records v1, section 8.5).
const MAX_UNRATED: usize = 3;
const SILENCE_THRESHOLD_SECONDS: f64 = 60.0;
/// Visible notice when active-agent state cannot be read.
const ACTIVE_UNAVAILABLE: &str = "Active-agent state unavailable; do not start replacements for existing agents. Retry their stored ids when state is readable.";

/// The visible context outcome for one host turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ContextResult {
    /// Existing or newly recorded session id; absent for disabled or unrecorded context.
    pub orchestrator_session_id: Option<String>,
    /// Stable bounded digest of the currently visible component fingerprints.
    pub context_key: String,
    /// Changed components, or the full prepared snapshot after an advisory write failure.
    pub text: String,
    /// Whether `text` should be injected by the host hook response.
    pub injected: bool,
}

/// Builds strict changed-only context for an explicit operator request.
///
/// Uses the existing read and write allowances. Configuration, validation and
/// persistence failures propagate; no successful result claims an unconfirmed
/// write. `home` must contain a current store and validated configuration;
/// `reference` identifies the host session. `at` is finite nonnegative Unix
/// seconds or absent for the current clock. A zero budget makes no write.
pub async fn build(
    home: &Path,
    reference: &OrchestratorRef,
    at: Option<f64>,
) -> Result<ContextResult> {
    build_inner(home, reference, at, false).await
}

/// Builds optional host context without losing a prepared snapshot when its
/// deduplication write fails or becomes unknown. Local SQL has a 250 ms read
/// deadline; persistence uses the remainder of the 750 ms call budget, never
/// more than 500 ms. No SQL transaction spans an await.
///
/// Available components survive an independent component read failure. Failures
/// before any context can be prepared propagate for the CLI's nonblocking hook
/// boundary. No fallback confirms a session binding, write or completion.
/// `home`, `reference` and optional Unix timestamp `at` follow [`build`]. A zero
/// character budget performs no state read or mutation and returns no session.
pub async fn build_for_hook(
    home: &Path,
    reference: &OrchestratorRef,
    at: Option<f64>,
) -> Result<ContextResult> {
    build_inner(home, reference, at, true).await
}

/// Read-only active-agent context and unrated reminder for one Bridge pull.
///
/// Carries the visible components only; the Pull v1 producer owns their
/// cookie deduplication, so this view never claims any delivery.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullContext {
    /// Bounded active-agent text (or the unavailable notice) and its 32-hex
    /// component key; absent when nothing is active or the budget is zero.
    pub active: Option<PullComponent>,
    /// At most one reminder line naming unrated executions not yet named by
    /// the caller's cookie; absent when disabled, unavailable or not fitting.
    pub reminder: Option<PullReminder>,
    /// Every currently eligible unrated execution observed by the bounded
    /// query, including ones the caller already named, for cookie pruning.
    pub unrated: Vec<AgentId>,
    /// Whether `unrated` is every eligible execution of the session (the
    /// query returned fewer rows than its bound); only then may a caller
    /// forget a named execution that is absent from it.
    #[serde(default)]
    pub unrated_complete: bool,
}

/// One visible pull component with its stable change key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullComponent {
    /// Bounded text, at most [`ACTIVE_BLOCK_MAX_CHARS`] code points.
    pub text: String,
    /// Stable 32-hex digest of the component's semantic key and slot.
    pub key: String,
}

/// The unrated reminder line and the executions it names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullReminder {
    /// Exactly the legacy reminder line for the named executions.
    pub text: String,
    /// The executions named by `text`, in reminder order.
    pub named: Vec<AgentId>,
}

/// Most reminded executions a pull caller may exclude at once.
pub const MAX_PULL_REMINDED: usize = 32;
/// Bound of the pull reminder query: every excludable execution plus one
/// full reminder line.
const UNRATED_QUERY_LIMIT: usize = MAX_UNRATED + MAX_PULL_REMINDED;

/// Reads the Bridge pull context without any store mutation.
///
/// Uses the legacy hook's configuration, budget, 250 ms cooperative SQL read
/// deadline, snapshot transaction and component texts. Unrated candidates
/// already carrying the legacy once-only mark stay excluded; candidates in
/// `reminded` (at most [`MAX_PULL_REMINDED`], named by an earlier delivered
/// cookie, as execution id strings) are skipped instead of marked, so deliver and shadow read alike.
/// An active-state read failure yields the legacy unavailable notice; a
/// reminder read failure is logged and omits the reminder. Configuration,
/// open, deadline and validation failures propagate. `at` is finite
/// nonnegative Unix seconds or absent for the current clock.
pub fn read_for_pull(
    home: &Path,
    reference: &OrchestratorRef,
    reminded: &BTreeSet<String>,
    at: Option<f64>,
) -> Result<PullContext> {
    let started = Instant::now();
    reference.validate()?;
    if reminded.len() > MAX_PULL_REMINDED {
        return Err(invalid("too many reminded executions"));
    }
    let providers = agent_run_config::provider_config::ProviderConfig::load(home).ok();
    let max_chars = match &providers {
        Some((config, _)) => config.capacity.context_max_chars,
        None => Config::load(home)?.capacity.context_max_chars,
    };
    if at.is_some_and(|at| !at.is_finite() || at < 0.0) {
        return Err(invalid("now must be a finite nonnegative number"));
    }
    let budget = max_chars.min(CONTEXT_HARD_LIMIT_CHARS);
    let reminders = providers
        .as_ref()
        .is_some_and(|(config, _)| config.stats.enabled_socket().is_some());
    if budget == 0 {
        return Ok(PullContext::default());
    }
    let read_deadline = started + READ_BUDGET;
    let now = at.unwrap_or_else(now);
    let remaining = read_deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Error::Runtime("context read budget exhausted".into()));
    }
    let mut store = agent_run_store::writer::StoreReader::open_with(home, remaining)?.into_inner();
    store
        .conn
        .progress_handler(1000, Some(move || Instant::now() >= read_deadline))?;
    let snapshot = store.conn.unchecked_transaction()?;
    let active = (|| {
        let session = store.find_orchestrator_session(reference)?;
        let agents = match &session {
            Some(session) => store.active_context(session, now, 1000)?,
            None => Vec::new(),
        };
        Ok::<_, Error>((session, agents))
    })();
    // A failed or bound-limited reminder read is incomplete; an unreadable
    // session is unknown and a missing session has no candidates.
    let (candidates, unrated_complete) = match active.as_ref() {
        Ok((Some(session), _)) if reminders => {
            match agent_run_store::task_records::unrated_candidates(
                &store.conn,
                session,
                now,
                UNRATED_QUERY_LIMIT,
            ) {
                Ok(candidates) => {
                    let complete = candidates.len() < UNRATED_QUERY_LIMIT;
                    (candidates, complete)
                }
                Err(error) => {
                    log_failure(&error, None);
                    (Vec::new(), false)
                }
            }
        }
        Ok(_) => (Vec::new(), true),
        Err(_) => (Vec::new(), false),
    };
    drop(snapshot);
    drop(store);
    let (active_text, active_key) = match active {
        Ok((_, agents)) => active_block(&agents, now),
        Err(error) => {
            log_failure(&error, None);
            (ACTIVE_UNAVAILABLE.into(), "unavailable".into())
        }
    };
    let active_slot = ACTIVE_BLOCK_MAX_CHARS.min(budget);
    let active_text = truncate(&active_text, active_slot);
    let unrated = candidates
        .iter()
        .map(|candidate| candidate.execution_id.clone())
        .collect();
    let fresh: Vec<_> = candidates
        .into_iter()
        .filter(|candidate| !reminded.contains(candidate.execution_id.as_str()))
        .take(MAX_UNRATED)
        .collect();
    let reminder = match agent_run_store::task_records::reminder_line(&fresh) {
        Some((line, count)) if line.chars().count() + active_text.chars().count() < budget => {
            Some(PullReminder {
                text: line,
                named: fresh[..count]
                    .iter()
                    .map(|candidate| candidate.execution_id.clone())
                    .collect(),
            })
        }
        _ => None,
    };
    let active = (!active_text.is_empty()).then(|| PullComponent {
        key: combine_key("", &digest(&format!("{active_slot}:{active_key}"))),
        text: active_text,
    });
    Ok(PullContext {
        active,
        reminder,
        unrated,
        unrated_complete,
    })
}

/// Records a secret-safe optional-context failure in the existing bounded log.
/// `stored_schema` is an independently observed schema number, or absent when
/// unknown. With no configured sink, emits only closed metadata to stderr.
/// Never reads the database or exposes the raw error, prompt or config.
pub fn log_failure(error: &Error, stored_schema: Option<i64>) {
    let mut metadata = crate::supervisor::execution_error_metadata(error);
    metadata["stage"] = serde_json::json!("hook_context");
    metadata["supported_schema"] = serde_json::json!(agent_run_store::VERSION);
    if let Some(version) = stored_schema {
        metadata["stored_schema"] = serde_json::json!(version);
    }
    let message = format!("hook_context_unavailable {metadata}");
    if let Some(logger) = crate::logging::configured() {
        logger.log(crate::logging::Level::Warning, &message);
    } else {
        eprintln!("{message}");
    }
}

/// Shared strict/advisory implementation. Only the advisory caller may retain
/// read components after errors and bypass a failed deduplication write.
/// Store handles are dropped before awaiting the authenticated writer operation.
async fn build_inner(
    home: &Path,
    reference: &OrchestratorRef,
    at: Option<f64>,
    advisory: bool,
) -> Result<ContextResult> {
    let started = Instant::now();
    let deadline = started + HOOK_BUDGET;
    reference.validate()?;
    let providers = agent_run_config::provider_config::ProviderConfig::load(home).ok();
    let legacy = if providers.is_none() {
        Some(Config::load(home)?)
    } else {
        None
    };
    let max_chars = match &providers {
        Some((config, _)) => config.capacity.context_max_chars,
        None => {
            legacy
                .as_ref()
                .expect("loaded legacy config")
                .capacity
                .context_max_chars
        }
    };
    if at.is_some_and(|at| !at.is_finite() || at < 0.0) {
        return Err(invalid("now must be a finite nonnegative number"));
    }
    let budget = max_chars.min(CONTEXT_HARD_LIMIT_CHARS);
    // The unrated-agent reminder runs only with the Stats exporter enabled.
    let reminders = providers
        .as_ref()
        .is_some_and(|(config, _)| config.stats.enabled_socket().is_some());
    if budget == 0 && advisory {
        return Ok(ContextResult {
            orchestrator_session_id: None,
            context_key: combine_key("", "0:0"),
            text: String::new(),
            injected: false,
        });
    }
    let read_deadline = started + READ_BUDGET;
    let now = at.unwrap_or_else(now);
    let store = if advisory {
        let remaining = read_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Runtime("context read budget exhausted".into()));
        }
        let mut store =
            agent_run_store::writer::StoreReader::open_with(home, remaining)?.into_inner();
        store
            .conn
            .progress_handler(1000, Some(move || Instant::now() >= read_deadline))?;
        store
    } else {
        Store::open(home)?
    };
    let snapshot = store.conn.unchecked_transaction()?;
    let active = (|| {
        let session = store.find_orchestrator_session(reference)?;
        let agents = match &session {
            Some(session) => store.active_context(session, now, 1000)?,
            None => Vec::new(),
        };
        Ok::<_, Error>((session, agents))
    })();
    let unrated = match active
        .as_ref()
        .ok()
        .and_then(|(session, _)| session.as_ref())
    {
        Some(session) if reminders => {
            match agent_run_store::task_records::unrated_candidates(
                &store.conn,
                session,
                now,
                MAX_UNRATED,
            ) {
                Ok(candidates) => candidates,
                Err(error) if advisory => {
                    log_failure(&error, None);
                    Vec::new()
                }
                Err(error) => return Err(error),
            }
        }
        _ => Vec::new(),
    };
    let (prior_session, agents, active_unavailable) = match active {
        Ok((session, agents)) => (session, agents, false),
        Err(error) if advisory => {
            log_failure(&error, None);
            (None, Vec::new(), true)
        }
        Err(error) => return Err(error),
    };
    let (active_text, active_key) = if active_unavailable {
        (ACTIVE_UNAVAILABLE.into(), "unavailable".into())
    } else {
        active_block(&agents, now)
    };
    let active_slot = ACTIVE_BLOCK_MAX_CHARS.min(budget);
    let active_text = truncate(&active_text, active_slot);
    let mut components = BTreeMap::new();
    if !active_text.is_empty() {
        components.insert(
            "active".into(),
            digest(&format!("{active_slot}:{active_key}")),
        );
    }
    // At most one reminder line naming each unrated execution once; it is
    // shown only when it fits the remaining character budget.
    let (unrated_text, reminded) = match agent_run_store::task_records::reminder_line(&unrated) {
        Some((line, count)) if line.chars().count() + active_text.chars().count() < budget => {
            components.insert("unrated".into(), digest(&line));
            let reminded: Vec<_> = unrated[..count]
                .iter()
                .map(|candidate| candidate.execution_id.clone())
                .collect();
            (line, reminded)
        }
        _ => (String::new(), Vec::new()),
    };
    drop(snapshot);
    drop(store);
    let context_key = combine_key("", components.get("active").map_or("", String::as_str));
    if components.is_empty() {
        return Ok(ContextResult {
            orchestrator_session_id: prior_session,
            context_key: combine_key("", &active_key),
            text: String::new(),
            injected: false,
        });
    }
    let write_budget = if advisory {
        deadline
            .saturating_duration_since(Instant::now())
            .min(WRITE_BUDGET)
    } else {
        WRITE_BUDGET
    };
    let persisted = if write_budget.is_zero() {
        Err(Error::Runtime(
            "context persistence budget exhausted".into(),
        ))
    } else {
        crate::persist::operator_producer(home)
            .call(
                agent_run_store::ops::RecordContextComponents {
                    reference: reference.clone(),
                    components: components.clone(),
                    at: now,
                    reminded: reminded.clone(),
                },
                write_budget,
            )
            .await
    };
    let (session_id, changed, recorded) = match persisted {
        Ok((session_id, changed)) => (Some(session_id), changed, true),
        Err(error) if advisory => {
            log_failure(&error, None);
            (prior_session, components.keys().cloned().collect(), false)
        }
        Err(error) => return Err(error),
    };
    let mut text = if changed.iter().any(|name| name == "active") {
        active_text
    } else {
        String::new()
    };
    // The reminder names an execution only after its once-only mark committed.
    if recorded && !unrated_text.is_empty() && changed.iter().any(|name| name == "unrated") {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&unrated_text);
    }
    Ok(ContextResult {
        orchestrator_session_id: session_id,
        context_key,
        injected: !text.is_empty(),
        text,
    })
}

/// Creates the bounded active-agent summary and its semantic receipt key.
fn active_block(agents: &[Value], at: f64) -> (String, String) {
    if agents.is_empty() {
        return (String::new(), "0:0".into());
    }
    let total = agents.len();
    let mut key = vec![total.to_string()];
    let entries = agents
        .iter()
        .take(MAX_LISTED_AGENTS)
        .map(|agent| {
            let root = string(agent, "root_agent_id");
            let id = if root.is_empty() {
                string(agent, "id")
            } else {
                root
            };
            let runtime = string(agent, "runtime");
            let model = string(agent, "model");
            let profile = string(agent, "profile");
            let summary = safe_summary(&string(agent, "task_summary"));
            let status = string(agent, "status");
            let started = number(agent, "started_at")
                .or_else(|| number(agent, "created_at"))
                .unwrap_or(at);
            let elapsed = ((at - started).max(0.0) / 60.0).floor() as u64;
            let silent = number(agent, "silent_seconds")
                .is_some_and(|seconds| seconds >= SILENCE_THRESHOLD_SECONDS);
            key.push(format!("{id}:{status}:{silent}"));
            format!(
                "{id} {runtime}/{model} {profile} {summary} {status} {elapsed}m{}",
                if silent { " silent" } else { "" }
            )
        })
        .collect::<Vec<_>>();
    let suffix = if total > MAX_LISTED_AGENTS {
        format!("; +{} more", total - MAX_LISTED_AGENTS)
    } else {
        String::new()
    };
    let guidance =
        " Use agent-run list_agents/transcript; do not start replacements for existing ids.";
    let body = format!("Active agents ({total}): {}{suffix}.", entries.join("; "));
    (
        format!(
            "{}{}",
            truncate(
                &body,
                ACTIVE_BLOCK_MAX_CHARS.saturating_sub(guidance.chars().count())
            ),
            guidance
        ),
        key.join("|"),
    )
}

/// Gets a safe string field from an internal projection, treating malformed data as empty.
fn string(value: &Value, name: &str) -> String {
    value
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .into()
}

/// Gets one finite numeric field from an internal projection.
fn number(value: &Value, name: &str) -> Option<f64> {
    value
        .get(name)
        .and_then(Value::as_f64)
        .filter(|number| number.is_finite())
}

/// Normalizes whitespace/control characters and limits summaries to 48 code points.
fn safe_summary(value: &str) -> String {
    truncate(
        &value
            .chars()
            .map(|character| {
                if character.is_control() {
                    ' '
                } else {
                    character
                }
            })
            .collect::<String>()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" "),
        48,
    )
}

/// Truncates by Unicode code point and appends Python's ellipsis when possible.
fn truncate(value: &str, limit: usize) -> String {
    let count = value.chars().count();
    if count <= limit {
        return value.into();
    }
    if limit <= 1 {
        return value.chars().take(limit).collect();
    }
    let prefix = value.chars().take(limit - 1).collect::<String>();
    format!("{}…", prefix.trim_end())
}

/// Hashes a visible component into the receipt representation.
fn digest(value: &str) -> String {
    agent_run_platform::fs::sha256(value.as_bytes())
}

/// Combines component hashes into the Python-compatible 32-character context key.
fn combine_key(priority: &str, active: &str) -> String {
    digest(&format!("{priority}::{active}"))[..32].into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Reads one agent's legacy once-only reminder mark.
    fn mark(home: &Path, id: &AgentId) -> Option<f64> {
        agent_run_store::fixture::open(home)
            .unwrap()
            .conn
            .query_row(
                "SELECT rate_reminded_at FROM agents WHERE id=?",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// The pull read names the same unrated agent as the legacy hook without
    /// consuming its once-only mark, honours cookie exclusions, and stops once
    /// the legacy hook has marked it.
    #[tokio::test]
    async fn pull_read_keeps_the_reminder_without_marking_it() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        crate::fs::private_dir(&home).unwrap();
        let mock = toml::Value::String(home.join("mock").to_string_lossy().into_owned());
        std::fs::write(
            home.join("config.toml"),
            format!("schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary='/bin/true'\nhome={mock}\nmodels=['fixture']\nlimits_source='none'\n"),
        )
        .unwrap();
        let config = Config::load(&home).unwrap();
        agent_run_store::fixture::initialize(&home).unwrap();
        let reference = OrchestratorRef {
            transport: "codex_queue".into(),
            external_session_id: "session-rate".into(),
            external_turn_id: None,
        };
        let mut request: agent_run_domain::domain::StartRequest = serde_json::from_value(
            json!({"runtime":"mock","model":"fixture","profile":"review","task":"fixture task","workdir":home}),
        )
        .unwrap();
        request.orchestrator = Some(reference.clone());
        let mut store = agent_run_store::fixture::open(&home).unwrap();
        let (id, _) = store.admit(&request, &config, &json!({}), None).unwrap();
        let at = now();
        store
            .conn
            .execute(
                "UPDATE agents SET status='succeeded',started_at=?1,finished_at=?2,task='Tier: B; done' WHERE id=?3",
                rusqlite::params![at - 7200.0, at - 3600.0, id.as_str()],
            )
            .unwrap();
        let root: String = store
            .conn
            .query_row(
                "SELECT COALESCE(NULLIF(root_agent_id,''),id) FROM agents WHERE id=?",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap();
        drop(store);
        let none = BTreeSet::new();
        let quiet = read_for_pull(&home, &reference, &none, Some(at)).unwrap();
        assert_eq!(quiet.reminder, None, "reminders need the Stats exporter");
        std::fs::write(
            home.join("config.toml"),
            "schema_version=2\n[stats]\nsocket='/run/agent-stats/read.sock'\nexport=true\n",
        )
        .unwrap();
        let line = format!("Unrated: {root} (fixture, B) — agent-run rate <id> accept|reject");
        for _ in 0..2 {
            let read = read_for_pull(&home, &reference, &none, Some(at)).unwrap();
            assert_eq!(
                read.reminder,
                Some(PullReminder {
                    text: line.clone(),
                    named: vec![id.clone()],
                })
            );
            assert_eq!(read.unrated, vec![id.clone()]);
            assert_eq!(read.active, None);
            assert_eq!(mark(&home, &id), None, "a pull read never marks");
        }
        let excluded: BTreeSet<_> = [id.as_str().to_owned()].into();
        let read = read_for_pull(&home, &reference, &excluded, Some(at)).unwrap();
        assert_eq!((read.reminder, read.unrated), (None, vec![id.clone()]));
        let writer = crate::writer_test_harness::Harness::start(&home);
        let _socket = writer.serve_unix(&home);
        let legacy = build(&home, &reference, Some(at)).await.unwrap();
        assert_eq!(legacy.text, line, "legacy and pull name the same reminder");
        assert!(mark(&home, &id).is_some());
        let read = read_for_pull(&home, &reference, &none, Some(at)).unwrap();
        assert_eq!((read.reminder, read.unrated), (None, vec![]));
    }

    /// A zero budget reads nothing; a missing store is an error for the caller.
    #[test]
    fn pull_read_zero_budget_and_unavailable_store() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        crate::fs::private_dir(&home).unwrap();
        let reference = OrchestratorRef {
            transport: "claude_uds".into(),
            external_session_id: "session".into(),
            external_turn_id: None,
        };
        std::fs::write(
            home.join("config.toml"),
            "schema_version=2\n[capacity]\ncontext_max_chars=0\n",
        )
        .unwrap();
        let none = BTreeSet::new();
        assert_eq!(
            read_for_pull(&home, &reference, &none, None).unwrap(),
            PullContext::default()
        );
        std::fs::write(home.join("config.toml"), "schema_version=2\n").unwrap();
        assert!(read_for_pull(&home, &reference, &none, None).is_err());
        let many: BTreeSet<_> = (0..=MAX_PULL_REMINDED).map(|n| n.to_string()).collect();
        assert!(read_for_pull(&home, &reference, &many, None).is_err());
    }
}
