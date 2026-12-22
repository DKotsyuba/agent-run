//! Durable external-notice outbox; Bridge custody and native delivery stay distinct.
pub(crate) mod bridge;

use crate::{
    Result,
    config::Config,
    domain::{AgentId, Status, now},
    error::invalid,
    state::Store,
};
use agent_run_config::{config::Delivery, provider_config::ProviderConfig};
use agent_run_domain::worker::WorkerNotice;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fs::File, path::Path};

const LEASE_SECONDS: f64 = 30.0;
const MAX_TAIL_BYTES: usize = 4096;
const MAX_EVIDENCE_BYTES: usize = 16 * 1024;
const DEFAULT_MAX_BATCH: usize = 1000;
/// Version of the frozen completion-notice payload.
pub const NOTICE_VERSION: u32 = 1;

/// Most steers one completion notice names.
const NOTICE_STEERS: usize = 5;

/// A terminal lifecycle notification containing only trusted identifiers and selectors.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Notice {
    /// Stable idempotency key for this notice.
    pub notification_id: String,
    /// Durable agent identifier whose result the recipient should inspect.
    pub agent_id: AgentId,
    /// Exact execution being reported; absent only in legacy stored payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<AgentId>,
    /// Display name captured for this notice, absent in historical payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Execution profile displayed as the agent's role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Terminal status being reported.
    pub status: Status,
    /// Runtime selector captured at admission, when still displayable.
    pub runtime: Option<String>,
    /// Model selector captured at admission, when still displayable.
    pub model: Option<String>,
    /// Explicit effort selector, or absent when it was not specified.
    pub effort: Option<String>,
    /// Bounded classifier only; raw runtime failure prose is excluded.
    pub failure_kind: Option<String>,
    /// Who caused the failure: `provider`, `run`, `harness` or `worker`;
    /// absent in historical payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_source: Option<String>,
    /// Classified provider failure when the provider caused the failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_failure: Option<Box<agent_run_domain::provider_failure::ProviderFailure>>,
}

/// Backward-compatible public name for the completion notice.
pub type CompletionNotice = Notice;

/// Immutable, secret-safe facts recorded for one owned delivery attempt.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    /// Allowlisted result classifier, not a host response body.
    pub classifier: String,
    /// Fixed producer label; historical transport labels remain readable without execution.
    pub executable: String,
    /// Fixed argv roles only; never supplied argument values.
    pub argv_shape: Vec<String>,
    /// Wall-clock duration of the attempt in milliseconds.
    pub duration_ms: u64,
    /// Child exit status, if a child was successfully spawned.
    pub returncode: Option<i32>,
    /// Spawn errno, mutually exclusive with `returncode`.
    pub spawn_errno: Option<i32>,
    /// Bounded error class, if applicable.
    pub error_class: Option<String>,
    /// Redacted UTF-8 stdout suffix, capped to 4096 bytes.
    pub stdout_tail: String,
    /// Redacted UTF-8 stderr suffix, capped to 4096 bytes.
    pub stderr_tail: String,
    /// Original stdout byte count before bounding.
    pub stdout_bytes: u64,
    /// Original stderr byte count before bounding.
    pub stderr_bytes: u64,
    /// Whether stdout was shortened for persistence.
    pub stdout_truncated: bool,
    /// Whether stderr was shortened for persistence.
    pub stderr_truncated: bool,
    /// Whether a remote message identifier was observed, without storing it.
    pub message_id_present: bool,
}

impl Evidence {
    /// Creates a bounded, no-output Bridge observation without native acceptance claims.
    pub(crate) fn new(classifier: &str, accepted: bool, ambiguous: bool) -> Self {
        Self {
            classifier: classifier.into(),
            executable: "agent-bridge".into(),
            argv_shape: vec!["producer-v1".into(), "publish".into()],
            duration_ms: 0,
            returncode: None,
            spawn_errno: None,
            error_class: if accepted {
                None
            } else {
                Some(
                    if ambiguous {
                        "ambiguous"
                    } else {
                        "unavailable"
                    }
                    .into(),
                )
            },
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            stdout_bytes: 0,
            stderr_bytes: 0,
            stdout_truncated: false,
            stderr_truncated: false,
            message_id_present: false,
        }
    }

    /// Returns whether Bridge confirmed publication custody, without native-delivery proof.
    fn accepted(&self) -> bool {
        self.classifier == "bridge_custody_accepted"
    }

    /// Returns whether Bridge custody may have committed without an acknowledgement.
    fn ambiguous(&self) -> bool {
        self.classifier == "bridge_outcome_unknown"
    }

    /// Produces the only representation allowed into SQLite, redacting and bounding tails first.
    fn persisted(&self) -> Result<Self> {
        let mut value = self.clone();
        value.stdout_tail = redact_tail(&value.stdout_tail);
        value.stderr_tail = redact_tail(&value.stderr_tail);
        value.stdout_truncated |= value.stdout_tail.len() < self.stdout_tail.len();
        value.stderr_truncated |= value.stderr_tail.len() < self.stderr_tail.len();
        validate_evidence(&value)?;
        if serde_json::to_vec(&value)?.len() > MAX_EVIDENCE_BYTES {
            return Err(invalid("delivery evidence exceeds 16384 bytes"));
        }
        Ok(value)
    }
}

/// Validates a decoded evidence object and returns its persistence-safe form.
pub fn safe_evidence(raw: &Value) -> Option<Evidence> {
    let evidence: Evidence = serde_json::from_value(raw.clone()).ok()?;
    evidence.persisted().ok()
}

/// Converts untrusted diagnostic text into a redacted, valid UTF-8 suffix.
fn redact_tail(text: &str) -> String {
    let mut safe = text.to_owned();
    for marker in [
        "authorization",
        "api_key",
        "api-key",
        "token",
        "secret",
        "password",
        "bearer ",
    ] {
        let mut cursor = 0;
        while let Some(found) = safe[cursor..].to_ascii_lowercase().find(marker) {
            let start = cursor + found;
            let end = safe[start..]
                .find(['\n', '\r'])
                .map(|offset| start + offset)
                .unwrap_or(safe.len());
            safe.replace_range(start..end, "[redacted]");
            cursor = start + "[redacted]".len();
        }
    }
    while safe.len() > MAX_TAIL_BYTES {
        let mut drop = safe.len() - MAX_TAIL_BYTES;
        while !safe.is_char_boundary(drop) {
            drop += 1;
        }
        safe = safe[drop..].to_owned();
    }
    safe
}

/// Rejects evidence that is malformed, unsafe, or too large to be durable diagnostics.
fn validate_evidence(value: &Evidence) -> Result<()> {
    if value.classifier.trim().is_empty()
        || value.executable.trim().is_empty()
        || value.argv_shape.is_empty()
        || value
            .argv_shape
            .iter()
            .any(|part| part.trim().is_empty() || part.len() > 64)
        || (value.returncode.is_some() && value.spawn_errno.is_some())
        || value
            .error_class
            .as_deref()
            .is_some_and(|item| item.trim().is_empty() || item.len() > 128)
        || value.stdout_tail.len() > MAX_TAIL_BYTES
        || value.stderr_tail.len() > MAX_TAIL_BYTES
    {
        return Err(invalid("invalid delivery attempt evidence"));
    }
    Ok(())
}

/// Escapes metadata that could otherwise inject lines into the fixed notice template.
fn escaped(value: Option<&str>, missing: &str) -> String {
    let mut output = String::new();
    for character in value.unwrap_or(missing).chars() {
        let code = character as u32;
        let escape =
            code < 0x20 || (0x7f..=0x9f).contains(&code) || matches!(code, 0x2028 | 0x2029);
        if output.len() + if escape { 6 } else { character.len_utf8() } > 512 {
            break;
        }
        if escape {
            output.push_str(&format!("\\u{code:04x}"));
        } else {
            output.push(character);
        }
    }
    output
}

/// Loads the frozen package-owned notice guidance for a terminal status and classifier.
fn guidance(status: Status, kind: Option<&str>) -> Result<Option<(String, String, String)>> {
    if !matches!(status, Status::Failed | Status::TimedOut | Status::Lost) {
        return Ok(None);
    }
    /// One package-owned failure reason and recovery advice pair.
    #[derive(Deserialize)]
    struct Pair {
        reason: String,
        advice: String,
    }
    /// The subset of the frozen JSON contract used by the renderer.
    #[derive(Deserialize)]
    struct Contract {
        default_failure: Pair,
        status_guidance: std::collections::BTreeMap<String, Pair>,
        failure_guidance: std::collections::BTreeMap<String, Pair>,
    }
    let contract: Contract =
        serde_json::from_str(include_str!("../../../../assets/completion_notice.json"))?;
    let display = escaped(kind, "unknown");
    let pair = match kind {
        Some(kind) => contract.failure_guidance.get(kind),
        None => contract.status_guidance.get(status.as_str()),
    }
    .unwrap_or(&contract.default_failure);
    Ok(Some((display, pair.reason.clone(), pair.advice.clone())))
}

impl Notice {
    /// Constructs the legacy three-field completion notice.
    pub fn legacy(notification_id: impl Into<String>, agent_id: AgentId, status: Status) -> Self {
        Self {
            notification_id: notification_id.into(),
            agent_id,
            run_id: None,
            name: None,
            profile: None,
            status,
            runtime: None,
            model: None,
            effort: None,
            failure_kind: None,
            failure_source: None,
            provider_failure: None,
        }
    }

    /// Constructs a notice after checking the frozen payload version.
    pub fn with_version(
        notification_id: impl Into<String>,
        agent_id: AgentId,
        status: Status,
        version: u32,
    ) -> Result<Self> {
        if version != NOTICE_VERSION {
            return Err(invalid("unsupported completion notice version"));
        }
        Ok(Self::legacy(notification_id, agent_id, status))
    }

    /// Validates terminal notice facts while excluding tasks, answers, and failure prose.
    pub fn validate(&self) -> Result<()> {
        if !self.status.terminal()
            || self.notification_id.trim().is_empty()
            || self.notification_id.len() > 512
            || (matches!(self.status, Status::Succeeded | Status::Cancelled)
                && (self.failure_kind.is_some()
                    || self.failure_source.is_some()
                    || self.provider_failure.is_some()))
            || self
                .failure_source
                .as_deref()
                .is_some_and(|source| !matches!(source, "provider" | "run" | "harness" | "worker"))
            || self
                .provider_failure
                .as_ref()
                .is_some_and(|failure| !failure.validate())
        {
            return Err(invalid("invalid completion lifecycle fields"));
        }
        for value in [&self.runtime, &self.model, &self.effort, &self.failure_kind]
            .into_iter()
            .flatten()
        {
            if value.trim().is_empty() || value.chars().count() > 128 {
                return Err(invalid("invalid completion metadata"));
            }
        }
        Ok(())
    }

    /// Renders lifecycle text with the stable agent ID and optional display metadata.
    pub fn render(&self) -> Result<String> {
        self.render_with_result(None, &[])
    }

    /// Include a bounded excerpt only from an already verified answer artifact.
    /// A verified structured result adds one compact worker-result line after
    /// the status, and its excerpt is the result's summary. `steers` are the
    /// orchestrator's instructions that may not have reached the worker.
    fn render_with_result(
        &self,
        answer: Option<&VerifiedAnswer>,
        steers: &[(i64, Option<String>)],
    ) -> Result<String> {
        self.validate()?;
        let mut failure = guidance(self.status, self.failure_kind.as_deref())?
            .map(|(kind, reason, advice)| match &self.provider_failure {
                // The provider's specific recommendation replaces the
                // generic advice of the failure kind.
                Some(_) => format!("\n- Failure: {kind} — {reason}"),
                None => format!("\n- Failure: {kind} — {reason}\n- Advice: {advice}"),
            })
            .unwrap_or_default();
        if let Some(source) = &self.failure_source {
            failure.push_str(&format!("\n- Failure source: {source}"));
        }
        if let Some(provider) = &self.provider_failure {
            for line in provider.lines() {
                failure.push_str("\n- ");
                failure.push_str(&line);
            }
        }
        let agent = self
            .name
            .as_deref()
            .zip(self.profile.as_deref())
            .map_or_else(
                || format!("- ID: {}", self.agent_id),
                |(name, profile)| {
                    let name: String = name.chars().take(64).collect();
                    let profile: String = profile.chars().take(64).collect();
                    let label =
                        agent_run_domain::agent_label(&name, &profile, self.agent_id.as_str());
                    format!("- Agent: {label}")
                },
            );
        let worker_result = answer
            .and_then(|answer| answer.structured.as_ref())
            .and_then(agent_run_domain::worker::FinishRequest::notice_line)
            .map(|line| format!("\n- Worker result: {line}"))
            .unwrap_or_default();
        let steers = if steers.is_empty() {
            String::new()
        } else {
            let shown: Vec<_> = steers
                .iter()
                .take(NOTICE_STEERS)
                .map(|(command, reason)| {
                    let reason = reason.as_deref().unwrap_or("outcome not known yet");
                    format!("#{command} ({reason})")
                })
                .collect();
            let more = steers.len() - shown.len();
            let more = if more == 0 {
                String::new()
            } else {
                format!(" and {more} more")
            };
            format!(
                "\n- Steers without confirmed delivery: {}{more}",
                shown.join(", ")
            )
        };
        let mut text = format!(
            "agent-run/completion\n\n{agent}\n- Status: {}{worker_result}{}{steers}\n- Runtime/model: {}/{}:{}",
            self.status.as_str(),
            failure,
            escaped(self.runtime.as_deref(), "unknown"),
            escaped(self.model.as_deref(), "unknown"),
            escaped(self.effort.as_deref(), "unspecified"),
        );
        let excerpt = answer.map(|answer| {
            answer
                .structured
                .as_ref()
                .map_or(answer.text.as_str(), |result| result.summary.as_str())
        });
        if let Some(answer) = excerpt.filter(|answer| !answer.trim().is_empty()) {
            const LABEL: &str = "\n- Untrusted worker output (excerpt): ";
            let full = format!("\n- full: answer agent_id={}", self.agent_id);
            let limit = 4096usize.saturating_sub(text.len() + LABEL.len() + full.len() + 2) / 6; // Maximum encoded bytes per Unicode scalar, including escaped controls.
            if limit > 0 {
                let excerpt: String = answer.chars().take(limit.min(300)).collect();
                let quoted = agent_run_domain::worker::quote(&excerpt);
                text.push_str(LABEL);
                text.push_str(&quoted);
                text.push_str(&full);
            }
        }
        Ok(text)
    }
}

/// A claimed delivery and the private lease token that permits exactly one terminal update.
struct Claim {
    /// Existing outbox row identity; never replaced across retries.
    delivery_id: String,
    /// Ephemeral owner permitted to complete this live lease only.
    lease_owner: String,
    /// Monotonic local publication/transport attempt counter.
    attempt: u32,
    /// Historical binding transport used to resolve the known destination.
    transport: String,
    /// Bound native session ID; never inferred from cwd or process identity.
    session: String,
    /// Kernel-attested UID persisted by the binding, if available.
    owner_uid: Option<u32>,
    /// Frozen domain notice facts selected under the lease.
    payload: Payload,
    /// Retry policy captured before the lease was taken, so a config change
    /// during the send can never decide the outcome of an acknowledged attempt.
    policy: Delivery,
    /// Previously frozen Bridge ownership/content, independent of current configuration.
    bridge_intent: Option<agent_run_domain::bridge::BridgeIntent>,
    /// Sticky possible custody effect; a later refusal cannot erase it.
    bridge_unknown: bool,
    /// Frozen warning route for a paired restart result, if one was prepared.
    restart_before: Option<agent_run_domain::bridge::BridgeIntent>,
}

/// The one trusted delivery shape selected from the durable outbox row.
enum Payload {
    /// Existing terminal lifecycle notice.
    Completion(Notice),
    /// Untrusted worker report with no lifecycle effect.
    Worker(WorkerNotice),
    /// Broker-authored service restart notice, not tied to an agent.
    Restart(String),
}

/// Counts one bounded outbox drain and reports whether another process owns it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DispatchResult {
    /// Number of notices claimed by this drain.
    pub claimed: usize,
    /// Native-success counter retained for clients; Bridge-only dispatch leaves it zero.
    pub delivered: usize,
    /// Local publication intentions released after verified Bridge custody only.
    pub transferred: usize,
    /// Number of claims left scheduled for retry.
    pub retried: usize,
    /// Number of claims made terminally failed.
    pub failed: usize,
    /// Number of attempts whose acceptance was ambiguous.
    pub ambiguous: usize,
    /// Number of claims whose lease was lost before completion.
    pub claim_lost: usize,
    /// Whether another drain already holds the dispatcher lock.
    pub locked_out: bool,
}

/// The held home-wide dispatcher lock; dropping it releases the lock.
///
/// Release is an explicit `flock(LOCK_UN)` on this guard's own open file
/// description before the descriptor closes. Closing alone is not enough:
/// a child forked while the lock was held (another thread spawning a
/// process) inherits a descriptor to the same description and would keep
/// the lock alive, spuriously locking out the next drain. The unlock only
/// affects this guard's description, never an independent owner's lock.
struct DispatcherLock(File);

impl Drop for DispatcherLock {
    /// Unlocks, then lets the descriptor close; unlock failure is ignored
    /// because closing the last descriptor releases the lock anyway.
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

/// Opens the home-owned nonblocking dispatcher lock.
///
/// Returns `None` when another live owner holds it, and the held guard
/// otherwise; cross-process exclusion lasts exactly as long as the guard.
fn dispatcher_lock(home: &Path) -> Result<Option<DispatcherLock>> {
    let locks = home.join("locks");
    std::fs::create_dir_all(&locks)?;
    let file = File::options()
        .create(true)
        .append(true)
        .open(locks.join("delivery-dispatcher.lock"))?;
    match file.try_lock_exclusive() {
        Ok(()) => Ok(Some(DispatcherLock(file))),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Loads the delivery policy from either supported config schema.
///
/// Called only before a delivery is leased: a missing or malformed config then
/// leaves the row untouched and unsent instead of discarding evidence later.
fn delivery_policy(home: &Path) -> Result<Delivery> {
    Ok(match ProviderConfig::load(home) {
        Ok((config, _)) => config.delivery,
        Err(_) => Config::load(home)?.delivery,
    })
}

/// Lease one valid Bridge-owned notice; historical attempted native rows are held without replay.
/// Configuration is read before the writer claim; malformed config leaves the outbox untouched.
async fn claim(home: &Path, owner: &str) -> Result<Option<Claim>> {
    let at = now();
    if !pending(home, at).await? {
        return Ok(None);
    }
    let policy = delivery_policy(home)?;
    let claimed = crate::persist::operator_producer(home)
        .call(
            agent_run_store::ops::ClaimDelivery {
                owner: owner.to_owned(),
                at,
                policy: policy_spec(&policy),
            },
            crate::broker_writer::BROKER_BUDGET,
        )
        .await?;
    let Some(mut claimed) = claimed else {
        return Ok(None);
    };
    let restart_before = claimed["payload"]["before_intent"]
        .as_object()
        .map(|_| serde_json::from_value(claimed["payload"]["before_intent"].clone()))
        .transpose()?;
    let payload = &mut claimed["payload"];
    let notice = payload["notice"].take();
    let payload = match payload["kind"].as_str() {
        Some("completion") => Payload::Completion(serde_json::from_value(notice)?),
        Some("worker") => Payload::Worker(serde_json::from_value(notice)?),
        Some("restart") => Payload::Restart(
            notice
                .as_str()
                .filter(|text| !text.is_empty())
                .ok_or_else(|| invalid("invalid restart notice"))?
                .to_owned(),
        ),
        _ => return Err(invalid("invalid claimed delivery payload")),
    };
    Ok(Some(Claim {
        delivery_id: required(&claimed, "delivery_id")?,
        lease_owner: required(&claimed, "lease_owner")?,
        attempt: claimed["attempt"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| invalid("invalid claimed attempt"))?,
        transport: required(&claimed, "transport")?,
        session: required(&claimed, "session")?,
        owner_uid: serde_json::from_value(claimed["owner_uid"].clone())?,
        payload,
        policy,
        bridge_intent: claimed["bridge_intent"]
            .as_object()
            .map(|_| serde_json::from_value(claimed["bridge_intent"].clone()))
            .transpose()?,
        bridge_unknown: claimed["bridge_unknown"].as_bool().unwrap_or(false),
        restart_before,
    }))
}

/// Read-only schedule hint before a filesystem lease; the writer rechecks eligibility.
/// An empty hint defers any newly arriving notice until the next dispatch tick.
async fn pending(home: &Path, at: f64) -> Result<bool> {
    let reader_home = home.to_owned();
    tokio::task::spawn_blocking(move || {
        agent_run_store::writer::StoreReader::cached(
            &reader_home,
            std::time::Duration::from_secs(5),
            |reader| reader.delivery_pending(at),
        )
    })
    .await
    .map_err(|_| invalid("delivery preflight task failed"))?
}

/// Decode one trusted string field from the bounded writer claim result.
fn required(value: &Value, field: &str) -> Result<String> {
    value[field]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid("invalid claimed delivery field"))
}

/// Copy validated delivery policy for SQL; never load files in a transaction.
fn policy_spec(policy: &Delivery) -> agent_run_store::ops::DeliveryPolicySpec {
    agent_run_store::ops::DeliveryPolicySpec {
        retry_base_seconds: policy.retry_base_seconds,
        retry_cap_seconds: policy.retry_cap_seconds,
        max_attempts: policy.max_attempts,
        lease_seconds: LEASE_SECONDS,
    }
}

/// Commit one Bridge custody observation under the live lease with its captured retry policy.
/// Custody releases publication only; unknown effects retain their frozen owner and identity.
/// No configuration is read after sending, and cancellation or lease loss wins over a late receipt.
async fn complete(
    home: &Path,
    claim: &Claim,
    evidence: &Evidence,
    bridge_receipt: Option<Value>,
) -> Result<()> {
    crate::persist::operator_producer(home)
        .call(
            agent_run_store::ops::CompleteDelivery {
                completion: agent_run_store::ops::DeliveryCompletion {
                    delivery_id: claim.delivery_id.clone(),
                    owner: claim.lease_owner.clone(),
                    attempt: claim.attempt,
                    transport: "bridge".into(),
                    accepted: evidence.accepted(),
                    ambiguous: evidence.ambiguous(),
                    classifier: evidence.classifier.clone(),
                    evidence: Some(serde_json::to_value(evidence.persisted()?)?),
                    bridge_receipt,
                    policy: policy_spec(&claim.policy),
                    at: now(),
                },
            },
            crate::broker_writer::BROKER_BUDGET,
        )
        .await?;
    Ok(())
}

/// A verified answer and, when `answer.json` verifies against it, the
/// structured finish result it renders.
struct VerifiedAnswer {
    /// Exact verified `answer.md` text.
    text: String,
    /// Structured result whose digest the verified answer names.
    structured: Option<agent_run_domain::worker::FinishRequest>,
}

/// Read the exact terminal execution's sealed answer before freezing a publication.
/// Missing or invalid evidence leaves the notice usable without an excerpt; an
/// unverifiable `answer.json` only drops the structured line.
async fn verified_notice_answer(home: &Path, notice: &Notice) -> Option<VerifiedAnswer> {
    let home = home.to_owned();
    let id = notice.run_id.as_ref().unwrap_or(&notice.agent_id).clone();
    let root_agent_id = notice.agent_id.clone();
    tokio::task::spawn_blocking(move || {
        let row = Store::open(&home).ok()?.get(&id).ok()?;
        if !row.status.terminal() || row.root_agent_id != root_agent_id {
            return None;
        }
        let proof = crate::observation::answer_proof(&row).ok()?;
        let root = home.join("agents").join(id.as_str());
        let (_, answer) =
            agent_run_platform::verify::read(&root, &proof, agent_run_platform::verify::MAX_ANSWER)
                .ok()?;
        let text = answer?;
        let structured = crate::worker_finish::structured_answer(&root, &text)
            .ok()
            .flatten();
        Some(VerifiedAnswer { text, structured })
    })
    .await
    .ok()
    .flatten()
}

/// Reads the steers of a finished execution whose delivery is not confirmed. A
/// failed read only leaves the line out of the notice.
async fn notice_steers(home: &Path, notice: &Notice) -> Vec<(i64, Option<String>)> {
    let home = home.to_owned();
    let id = notice.run_id.as_ref().unwrap_or(&notice.agent_id).clone();
    tokio::task::spawn_blocking(move || {
        let store = Store::open(&home).ok()?;
        agent_run_store::worker_input::unconfirmed_steers(&store.conn, &id).ok()
    })
    .await
    .ok()
    .flatten()
    .unwrap_or_default()
}

/// Claims and attempts one completion delivery, using an ephemeral lease owner identity.
async fn dispatch_one(home: &Path) -> Result<Option<(String, bool)>> {
    let owner = format!(
        "disp-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    );
    let Some(claim) = claim(home, &owner).await? else {
        return Ok(None);
    };
    let started = std::time::Instant::now();
    let intent = if let Some(intent) = &claim.bridge_intent {
        Ok(intent.clone())
    } else if let Some(config) = &claim.policy.bridge {
        let (answer, steers) = match &claim.payload {
            Payload::Completion(notice) => (
                verified_notice_answer(home, notice).await,
                notice_steers(home, notice).await,
            ),
            _ => (None, Vec::new()),
        };
        bridge::intent(&claim, config, answer.as_ref(), &steers)
    } else {
        Err(invalid("Bridge owner remains unconfigured"))
    };
    // A capability read can only select the wire operation before the intent is frozen.
    let intent = match (intent, &claim.policy.bridge) {
        (Ok(intent), Some(config))
            if claim.bridge_intent.is_none() && bridge::requests_urgency(&claim.payload) =>
        {
            Ok(bridge::negotiate(config.clone(), intent).await)
        }
        (intent, _) => intent.map(Ok),
    };
    let (mut evidence, bridge_receipt) = match intent {
        Ok(Err(error)) => bridge::observation(Err(error), claim.bridge_unknown),
        Ok(Ok(intent)) => {
            let intent = crate::persist::operator_producer(home)
                .call(
                    agent_run_store::ops::PrepareBridgeDelivery {
                        delivery_id: claim.delivery_id.clone(),
                        owner: claim.lease_owner.clone(),
                        attempt: claim.attempt,
                        intent,
                        at: now(),
                    },
                    crate::broker_writer::BROKER_BUDGET,
                )
                .await?;
            bridge::send(claim.policy.bridge.clone(), intent, claim.bridge_unknown).await
        }
        Err(error) => (
            Evidence::new(
                if claim.bridge_unknown {
                    "bridge_outcome_unknown"
                } else if claim.policy.bridge.is_none()
                    || matches!(error, crate::Error::Validation(ref message) if message == "protected Bridge producer credential unavailable")
                {
                    "bridge_unconfigured"
                } else {
                    "bridge_unsupported"
                },
                false,
                claim.bridge_unknown,
            ),
            None,
        ),
    };
    evidence.duration_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
    complete(home, &claim, &evidence, bridge_receipt).await?;
    let result = Store::open(home)?.conn.query_row(
        "SELECT state,ambiguous_result FROM deliveries WHERE id=?",
        [&claim.delivery_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
    )?;
    let state = agent_run_store::delivery::public_state_on(
        &Store::open(home)?.conn,
        &claim.delivery_id,
        &result.0,
    )?;
    Ok(Some((state, result.1)))
}

/// Claims and attempts one completion delivery without draining the backlog.
pub async fn dispatch_once(home: &Path) -> Result<usize> {
    if !pending(home, now()).await? {
        return Ok(0);
    }
    let Some(_lock) = dispatcher_lock(home)? else {
        return Ok(0);
    };
    Ok(dispatch_one(home).await?.is_some() as usize)
}

/// Drains at most `max_batch` due notices while holding one nonblocking lock.
pub async fn dispatch_with_batch(home: &Path, max_batch: usize) -> Result<DispatchResult> {
    if max_batch == 0 {
        return Err(invalid("max_batch must be at least 1"));
    }
    if !pending(home, now()).await? {
        return Ok(DispatchResult::default());
    }
    let Some(_lock) = dispatcher_lock(home)? else {
        return Ok(DispatchResult {
            locked_out: true,
            ..DispatchResult::default()
        });
    };
    let mut result = DispatchResult::default();
    while result.claimed < max_batch {
        let Some((state, ambiguous)) = dispatch_one(home).await? else {
            break;
        };
        result.claimed += 1;
        result.ambiguous += ambiguous as usize;
        match state.as_str() {
            "delivered" => result.delivered += 1,
            "custody_accepted" => result.transferred += 1,
            "outcome_unknown" => result.retried += 1,
            "retry_wait" => result.retried += 1,
            "failed" => result.failed += 1,
            _ => result.claim_lost += 1,
        }
    }
    Ok(result)
}

/// Drains the due delivery outbox using the default bounded batch size.
pub async fn dispatch(home: &Path) -> Result<DispatchResult> {
    dispatch_with_batch(home, DEFAULT_MAX_BATCH).await
}

#[cfg(test)]
mod tests {
    use super::{Payload, claim, dispatcher_lock};
    use crate::domain::now;
    use rusqlite::params;
    use std::io::Write;
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    /// Billing failures name the provider issue without claiming a known balance.
    #[test]
    fn billing_guidance_does_not_report_an_unknown_failure() {
        let (_, reason, advice) =
            super::guidance(crate::domain::Status::Failed, Some("billing_unavailable"))
                .unwrap()
                .unwrap();
        assert!(reason.contains("billing problem") && reason.contains("not established"));
        assert!(advice.contains("fallback status"));
    }

    /// Known persistence categories must not fall back to an unknown failure
    /// or turn a failed checkpoint write into a claim of lost process ownership.
    #[test]
    fn persistence_guidance_distinguishes_storage_and_process_proof() {
        let (_, reason, advice) = super::guidance(
            crate::domain::Status::Failed,
            Some("runtime_storage_failed"),
        )
        .unwrap()
        .unwrap();
        assert!(reason.contains("database writer"));
        assert!(advice.contains("unknown write may have committed"));
        let (_, reason, advice) = super::guidance(
            crate::domain::Status::Failed,
            Some("runtime_ownership_checkpoint_failed"),
        )
        .unwrap()
        .unwrap();
        assert!(reason.contains("does not by itself prove"));
        assert!(advice.contains("process identity separately"));
    }

    /// Every documented Run classifier gets specific guidance, including for lost outcomes.
    #[test]
    fn stored_failure_kinds_have_specific_notice_guidance() {
        let kinds = "
            ambiguous_result answer_incomplete answer_present auth_error auth_failed
            billing_unavailable cancelled cancelled_before_spawn codex_badRequest
            codex_contextWindowExceeded codex_cyberPolicy codex_internalServerError
            codex_misalignmentPolicyViolation codex_other codex_rateLimitExceeded codex_sandboxError
            codex_sessionBudgetExceeded codex_threadRollbackFailed codex_unauthorized
            codex_usageLimitExceeded continuation_unavailable cut_off empty_result
            ended_without_finish engine_error engine_group_survived engine_transport_eof
            engine_transport_failure engine_vanished finish_secret_refused interrupted
            malformed_engine_json max_turns native_owner_input_uncertain no_answer nonzero_exit opencode_native_failed
            preparation_rejected prepare_failed prepare_runtime_failed provider_error
            provider_overloaded quota_exhausted rate_limited restart_resume_failed
            runtime_contract_rejected runtime_failed runtime_integrity_failed
            runtime_ownership_checkpoint_failed runtime_ownership_observation_failed
            runtime_protocol_failed runtime_storage_failed runtime_transport_failed
            snapshot_integrity_failed start_submit_failed supervision_failed
            supervisor_bootstrap_failed supervisor_dead supervisor_executable_missing
            supervisor_failed supervisor_identity_mismatch supervisor_spawn_failed
            supervisor_start_failed uncertain_input uncorrelated_result unowned_starting
            worker_blocked worker_failed
        ";
        for kind in kinds.split_whitespace() {
            let mut notice = super::Notice::legacy(
                "test-notice",
                "ag-20260925-000000-0000000001".parse().unwrap(),
                crate::domain::Status::Failed,
            );
            notice.failure_kind = Some(kind.into());
            let text = notice.render().unwrap();
            assert!(text.contains(&format!("Failure: {kind} — ")), "{text}");
            assert!(!text.contains("without a recognized"), "{text}");
        }
    }

    /// The z.ai incident report as the supervisor records it.
    fn zai_failure() -> agent_run_domain::provider_failure::ProviderFailure {
        serde_json::from_value(serde_json::json!({
            "class":"provider_server_error","persistence":"transient","provider":"glm",
            "provider_label":"z.ai","harness":"claude","http_status":500,"provider_code":"1234",
            "native_error":"claude.server_error","attempts":11,
            "first_at":1_796_729_600.0,"last_at":1_796_731_745.0,"early_stopped":false,
            "repeated_after_resume":true,"action":"fresh_start_with_summary",
            "advice":"Start fresh with a summary of the work so far or use another provider."
        }))
        .unwrap()
    }

    /// A provider failure is explicit in the notice: source, class, status,
    /// code, attempts, window, recommendation and the resume note; the
    /// generic advice of the failure kind gives way to it.
    #[test]
    fn provider_failure_renders_explicitly() {
        let mut notice = super::Notice::legacy(
            "n",
            "ag-20260925-000000-0000000001".parse().unwrap(),
            crate::domain::Status::Failed,
        );
        notice.failure_kind = Some("engine_error".into());
        notice.failure_source = Some("provider".into());
        notice.provider_failure = Some(Box::new(zai_failure()));
        let text = notice.render().unwrap();
        assert!(text.contains("\n- Failure: engine_error — "), "{text}");
        assert!(!text.contains("- Advice:"), "{text}");
        assert!(text.contains("\n- Failure source: provider\n"), "{text}");
        assert!(text.contains("\n- Provider failure: glm (z.ai) provider_server_error HTTP 500 code 1234, 11 attempts 11:33–12:09 UTC (transient); Run itself is healthy.\n"), "{text}");
        assert!(
            text.contains("\n- Recommended: Start fresh with a summary"),
            "{text}"
        );
        assert!(
            text.contains("resuming replays the same native context"),
            "{text}"
        );
        // A harness failure keeps its generic advice and names its source.
        notice.provider_failure = None;
        notice.failure_source = Some("harness".into());
        let text = notice.render().unwrap();
        assert!(text.contains("- Advice:") && text.contains("- Failure source: harness"));
        // Attribution on a success, an unknown source or an invalid report is refused.
        notice.failure_source = Some("moon".into());
        assert!(notice.render().is_err());
        notice.failure_source = Some("provider".into());
        let mut invalid = zai_failure();
        invalid.advice = "a\nb".into();
        notice.provider_failure = Some(Box::new(invalid));
        assert!(notice.render().is_err());
        notice.provider_failure = None;
        notice.status = crate::domain::Status::Succeeded;
        notice.failure_kind = None;
        assert!(notice.render().is_err());
    }

    /// Claiming a failed run's notice attaches its recorded provider failure
    /// and attribution; a worker verdict keeps the provider report out.
    #[tokio::test]
    async fn claimed_notice_carries_the_recorded_provider_failure() {
        let home = tempfile::tempdir().unwrap();
        let store = agent_run_store::fixture::initialize(home.path()).unwrap();
        std::fs::write(home.path().join("config.toml"), "schema_version = 2\n").unwrap();
        let request = serde_json::json!({"runtime":"mock","model":"fixture","profile":"review","task":"task","workdir":home.path()});
        let ids = [
            ("ag-20260925-000000-0000000001", "engine_error"),
            ("ag-20260925-000000-0000000002", "worker_failed"),
        ];
        store.conn.execute(
            "INSERT INTO orchestrator_sessions(id,transport,external_session_id,created_at,last_seen_at) \
             VALUES('session','fixture','external',?1,?1)", [now()],
        ).unwrap();
        for (index, (id, kind)) in ids.iter().enumerate() {
            store.conn.execute(
                "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,failure_kind,created_at,config_revision,root_agent_id) \
                 VALUES(?1,'mock','fixture','review','task','task','/tmp',?3,'failed',?4,?2,'fixture',?1)",
                params![id, now(), request.to_string(), kind],
            ).unwrap();
            store.conn.execute(
                "INSERT INTO events(agent_id,at,kind,data_json) VALUES(?1,?2,'provider_failure',?3)",
                params![id, now(), serde_json::to_string(&zai_failure()).unwrap()],
            ).unwrap();
            store.conn.execute(
                "INSERT INTO deliveries(id,agent_id,orchestrator_session_id,state,next_attempt_at) \
                 VALUES(?1,?2,'session','pending',?3)",
                params![format!("notice-{index}"), id, index as f64],
            ).unwrap();
        }
        let writer = crate::writer_test_harness::Harness::start(home.path());
        let _socket = writer.serve_unix(home.path());
        let mut seen = std::collections::BTreeMap::new();
        for _ in 0..2 {
            let claimed = claim(home.path(), "test-owner").await.unwrap().unwrap();
            let Payload::Completion(notice) = claimed.payload else {
                panic!("expected completion")
            };
            seen.insert(notice.agent_id.to_string(), notice);
        }
        let provider = &seen[ids[0].0];
        assert_eq!(provider.failure_source.as_deref(), Some("provider"));
        assert_eq!(provider.provider_failure.as_deref(), Some(&zai_failure()));
        let worker = &seen[ids[1].0];
        assert_eq!(worker.failure_source.as_deref(), Some("worker"));
        assert!(worker.provider_failure.is_none());
    }

    /// A resumed notice exposes stable identity without moving its delivery lease.
    #[tokio::test]
    async fn resumed_notice_keeps_exact_run_and_stable_agent() {
        let home = tempfile::tempdir().unwrap();
        let store = agent_run_store::fixture::initialize(home.path()).unwrap();
        // Claiming captures the delivery policy, so the home needs a valid config.
        std::fs::write(home.path().join("config.toml"), "schema_version = 2\n").unwrap();
        let root = "ag-20260925-000000-0000000001";
        let child = "ag-20260925-000000-0000000002";
        let request = serde_json::json!({"runtime":"mock","model":"fixture","profile":"review","task":"task","workdir":home.path()});
        for id in [root, child] {
            store.conn.execute(
                "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,config_revision,root_agent_id) \
                 VALUES(?1,'mock','fixture','review','task','task','/tmp',?4,'succeeded',?2,'fixture',?3)",
                params![id, now(), root, request.to_string()],
            ).unwrap();
        }
        let answer_root = home.path().join("agents").join(child);
        agent_run_platform::fs::private_dir(&answer_root).unwrap();
        let prefix = format!("{}\n", "💡".repeat(299));
        let proof = agent_run_platform::verify::seal(
            &answer_root,
            std::path::Path::new("answer.md"),
            &format!("{prefix}OMITTED"),
        )
        .unwrap();
        store
            .conn
            .execute(
                "UPDATE agents SET answer_path=?2,answer_bytes=?3,answer_sha256=?4 WHERE id=?1",
                params![
                    child,
                    proof.path.to_str().unwrap(),
                    proof.bytes,
                    proof.sha256
                ],
            )
            .unwrap();
        store.conn.execute(
            "INSERT INTO orchestrator_sessions(id,transport,external_session_id,created_at,last_seen_at) \
             VALUES('session','fixture','external',?1,?1)", [now()],
        ).unwrap();
        store
            .conn
            .execute(
                "INSERT INTO deliveries(id,agent_id,orchestrator_session_id,state,next_attempt_at) \
             VALUES('notice',?1,'session','pending',0)",
                [child],
            )
            .unwrap();
        let writer = crate::writer_test_harness::Harness::start(home.path());
        let _socket = writer.serve_unix(home.path());
        let claimed = claim(home.path(), "test-owner").await.unwrap().unwrap();
        let Payload::Completion(notice) = claimed.payload else {
            panic!("expected completion")
        };
        assert_eq!(notice.agent_id.as_str(), root);
        assert_eq!(notice.run_id.as_ref().unwrap().as_str(), child);
        let answer = super::verified_notice_answer(home.path(), &notice)
            .await
            .unwrap();
        let rendered = notice.render_with_result(Some(&answer), &[]).unwrap();
        let excerpt = rendered
            .lines()
            .find_map(|line| line.strip_prefix("- Untrusted worker output (excerpt): "))
            .unwrap();
        assert_eq!(serde_json::from_str::<String>(excerpt).unwrap(), prefix);
        assert!(rendered.contains(&format!("- full: answer agent_id={root}")));
        assert!(!rendered.contains("OMITTED") && !rendered.contains("[notification"));
        assert!(rendered.len() < 4096);
        std::fs::write(&proof.path, "tampered").unwrap();
        assert!(
            super::verified_notice_answer(home.path(), &notice)
                .await
                .is_none()
        );
        let name = agent_run_domain::agent_name(root);
        assert!(rendered.contains(&format!("- Agent: {name} (review) · {root}\n")));
        assert!(!rendered.contains(child));
        let stored_run: String = store
            .conn
            .query_row(
                "SELECT agent_id FROM deliveries WHERE id='notice'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored_run, child);
    }

    /// A child that inherited the held dispatcher descriptor (blocked on its
    /// stdin, so no timing is involved) must not keep the lock once the
    /// parent's guard drops; while the guard is alive a second opener is
    /// still excluded.
    #[test]
    fn dropped_guard_is_not_held_by_an_inherited_descriptor() {
        let home = tempfile::tempdir().unwrap();
        let guard = dispatcher_lock(home.path()).unwrap().expect("first owner");
        assert!(
            dispatcher_lock(home.path()).unwrap().is_none(),
            "exclusion while held"
        );
        let fd = guard.0.as_raw_fd();
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "read line"]).stdin(Stdio::piped());
        // SAFETY: dup2 is async-signal-safe; fd 9 has no close-on-exec, so
        // the child keeps the same open file description across exec.
        unsafe {
            command.pre_exec(move || {
                if libc::dup2(fd, 9) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn().unwrap();
        drop(guard);
        let next = dispatcher_lock(home.path()).unwrap();
        child.stdin.take().unwrap().write_all(b"\n").unwrap();
        assert!(child.wait().unwrap().success());
        assert!(
            next.is_some(),
            "an inherited descriptor kept the dropped lock"
        );
    }

    /// A verified structured result adds one compact worker-result line after
    /// the status and uses its summary as the excerpt; answer.json must match
    /// the digest the verified answer names, otherwise only the line is lost.
    #[test]
    fn structured_result_notice_line_and_answer_json_verification() {
        let intent = agent_run_domain::worker::FinishRequest::decode(serde_json::json!({
            "status":"partial","summary":"Parser fixed; docs remain.",
            "changes":[{"path":"a.rs","kind":"modified"},{"path":"b.rs","kind":"added"},
                {"path":"c.rs","kind":"deleted"}],
            "checks":[{"command":"cargo test","result":"passed"},
                {"command":"cargo xtask check","result":"not_run"}],
            "unverified":["docs","macOS"],"next":"commit and push"
        }))
        .unwrap();
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        crate::worker_finish::seal_structured(root, &intent, false).unwrap();
        let text = intent.answer_text().unwrap();
        let structured = crate::worker_finish::structured_answer(root, &text).unwrap();
        assert_eq!(structured.as_ref(), Some(&intent));
        assert_eq!(
            crate::worker_finish::structured_answer(root, &intent.summary).unwrap(),
            None
        );
        let mut notice = super::Notice::legacy(
            "test-notice",
            "ag-20260925-000000-0000000001".parse().unwrap(),
            crate::domain::Status::Failed,
        );
        notice.failure_kind = Some("worker_partial".into());
        let rendered = notice
            .render_with_result(
                Some(&super::VerifiedAnswer {
                    text: text.clone(),
                    structured,
                }),
                &[],
            )
            .unwrap();
        assert!(
            rendered.contains(
                "\n- Status: failed\n- Worker result: partial · 3 files · checks 1 passed, 1 not_run · 2 unverified · next: \"commit and push\"\n- Failure: worker_partial — "
            ),
            "{rendered}"
        );
        assert!(rendered.contains(
            "- Untrusted worker output (excerpt): \"Parser fixed; docs remain.\"\n- full: answer"
        ));
        let plain = notice
            .render_with_result(
                Some(&super::VerifiedAnswer {
                    text: text.clone(),
                    structured: None,
                }),
                &[(7, Some("finish_accepted".into())), (9, None)],
            )
            .unwrap();
        assert!(!plain.contains("Worker result") && !rendered.contains("Steers"));
        assert!(plain.contains(
            "\n- Steers without confirmed delivery: #7 (finish_accepted), #9 (outcome not known yet)\n"
        ));
        std::fs::write(root.join("answer.json"), "{}").unwrap();
        assert!(matches!(
            crate::worker_finish::structured_answer(root, &text),
            Err(crate::Error::AnswerIntegrity(_))
        ));
        std::fs::remove_file(root.join("answer.json")).unwrap();
        std::os::unix::fs::symlink(root.join("elsewhere"), root.join("answer.json")).unwrap();
        assert!(crate::worker_finish::structured_answer(root, &text).is_err());
    }
}
