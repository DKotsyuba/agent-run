//! Bounded, untrusted reports sent from a running worker to its orchestrator.

use crate::{Error, Result, domain::AgentId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

mod finish_report;
mod wait;
pub use finish_report::{
    ChangeKind, CheckResult, FileChange, FinishChanges, FinishCheck, MAX_STRUCTURED_BYTES,
    MAX_STRUCTURED_SUMMARY, NoChanges, STRUCTURED_FOOTER, quote,
};
pub use wait::{
    MAX_WAIT_REASON, MAX_WAIT_SECONDS, WAIT_CATALOG_VERSION, WaitRequest, wait_catalog_digest,
    wait_tool_json, wait_tools_json,
};

/// Private worker MCP server identity exposed only to launched subagents.
pub const SERVER_NAME: &str = "agent_run_worker";

/// Private native handshake; it is not an advertised operator or worker tool.
pub const CATALOG_METHOD: &str = "worker/catalog";

/// The reviewed version of the ordinary (legacy-completion) private worker
/// contract. Its digest pins the exact pool-free surface of this binary.
pub const WORKER_CATALOG_VERSION: u32 = 1;
/// Reviewed explicit-completion catalog; ordinary/research catalogs stay v1.
/// v5 adds the optional structured finish result; v4 stays recognized.
pub const FINISH_CATALOG_VERSION: u32 = 5;
/// Explicit Codex completion catalog with process observation.
pub const WATCH_CATALOG_VERSION: u32 = 6;
/// Selects the supervisor-frozen watch-capable catalog for the native MCP.
pub const WATCH_ENV: &str = "AGENT_RUN_WORKER_WATCH";

/// Catalog for an explicit worker with the process-observation opt-in.
pub fn watch_tools_json(managed: bool) -> Vec<Value> {
    let mut tools = if managed {
        managed_tools_json()
    } else {
        finish_tools_json(false)
    };
    tools.push(crate::process_watch::tool_json());
    tools
}

/// Fingerprint the v6 inventory including the role-specific watch schema.
pub fn watch_catalog_digest(managed: bool) -> String {
    crate::canonical::sha256_hex(&serde_json::json!(watch_tools_json(managed)), true)
}

/// Test whether a digest represents either exact watch-capable tool inventory.
pub fn known_watch_catalog(digest: &str) -> bool {
    [false, true]
        .into_iter()
        .any(|managed| matches_watch_catalog(managed, digest))
}
/// Accept frozen pre-namespace v6 inventories for the same role.
pub fn matches_watch_catalog(managed: bool, digest: &str) -> bool {
    if watch_catalog_digest(managed) == digest {
        return true;
    }
    let mut legacy = watch_tools_json(managed);
    if let Some(tool) = legacy.last_mut()
        && let Some(fields) =
            tool["inputSchema"]["properties"]["target"]["anyOf"][0]["properties"].as_object_mut()
    {
        fields.remove("pid_namespace_inode");
    }
    crate::canonical::sha256_hex(&serde_json::json!(legacy), true) == digest
}
/// Explicit-completion catalog versions that remain health-capable: the
/// current one and v4, registered by workers launched before the upgrade.
pub const HEALTH_CATALOG_VERSIONS: [u32; 2] = [4, FINISH_CATALOG_VERSION];

/// Fingerprints the actual embedded private catalog served by this binary.
/// The digest includes schemas/effect hints, not runtime capability material.
pub fn worker_catalog_digest() -> String {
    crate::canonical::sha256_hex(&serde_json::json!(crate::tools::worker_tools_json()), true)
}

/// Nonsecret launch marker selecting the report-capable research worker surface.
/// Only the supervisor sets it from frozen authority; the broker independently
/// checks authority before writing, so the marker itself grants no access.
pub const RESEARCH_ENV: &str = "AGENT_RUN_WORKER_RESEARCH";

/// Nonsecret supervisor-selected explicit completion catalog marker. The
/// broker checks frozen admission and capability independently of this flag.
pub const FINISH_ENV: &str = "AGENT_RUN_WORKER_FINISH";

/// Nonsecret supervisor-selected managed-role marker. With explicit finish it
/// narrows the worker surface to exactly `finish` and `health_reply`; the
/// broker's authority checks are unchanged and the marker grants nothing.
pub const MANAGED_ENV: &str = "AGENT_RUN_WORKER_MANAGED";
/// Supervisor-selected pooled discovery. The broker independently authorizes calls.
pub const POOL_CHAT_ENV: &str = "AGENT_RUN_WORKER_POOL_CHAT";

/// The private worker tools of the managed role, in served order.
pub const MANAGED_TOOLS: [&str; 2] = ["health_reply", "finish"];

/// The broker's pre-SQL verdict on one finish summary against the transient
/// launch-secret context its verified supervisor installed for that exact
/// attempt. Only a clean verdict may create a first finish intent; an exact
/// replay of an already accepted intent is answered whatever the verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinishGuard {
    /// No installed context for the attempt (supervisor not yet connected,
    /// reconnecting, gone, or a broker restart): refuse without intent; the
    /// worker may retry the same finish.
    Unavailable,
    /// The summary carries a known launch secret: refuse without intent.
    Secret,
    /// Checked against the installed context and free of launch secrets.
    Clean,
}

/// Trusted runtime boundary for a supervisor-admitted explicit continuation.
/// Earlier finishes stay immutable; this new execution uses its own callback.
pub const EXPLICIT_RESUME_BOUNDARY: &str = "Agent Run runtime execution boundary: this is a newly admitted explicit continuation in the retained native session, with a fresh execution and private finish binding. Earlier finish receipts and summaries belong to earlier executions and remain immutable there. They do not close this execution or forbid its newly assigned work. Complete this execution's task, then call its private finish with a NEW final summary; identical-payload retry applies only after this execution's own finish has been accepted. Keep all existing permissions and secret protections.";

/// Keep false completion flags absent from historical canonical request JSON.
pub fn legacy_completion(enabled: &bool) -> bool {
    !enabled
}

/// New provider admissions use callback completion. Historical storage and
/// restored provider requests explicitly keep their original legacy contract.
pub const fn default_explicit_finish() -> bool {
    true
}

/// Worker-declared terminal verdict; cleanup still determines public success.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FinishStatus {
    /// The assigned task is complete, subject to answer and cleanup verification.
    #[default]
    Done,
    /// Some of the task is complete; terminal but never successful.
    Partial,
    /// Progress requires external input; terminal but never successful.
    Blocked,
    /// The worker declares failure; terminal but never successful.
    Failed,
}

/// Exact final answer supplied by this attempt, not the last assistant text.
/// Retries are keyed by the attempt and complete canonical payload; no caller
/// agent identifier or optional authority is accepted. Every structured
/// field is optional and omitted from JSON when absent, so a plain finish
/// keeps its historical canonical bytes and receipt digest.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinishRequest {
    /// Nonblank final answer, at most 64 KiB UTF-8; only newline/tab controls.
    /// With structured fields: a 1–3 sentence summary of at most 4 KiB.
    pub summary: String,
    /// Defaults to done for a plain finish; required with structured fields.
    /// Partial/blocked/failed retain the answer with non-success.
    #[serde(default)]
    pub status: FinishStatus,
    /// Changed files, or the literal `"none"` / `"read_only"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<FinishChanges>,
    /// Commit SHAs produced by the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits: Option<Vec<String>>,
    /// Checks the worker ran or deliberately skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks: Option<Vec<FinishCheck>>,
    /// Claims the worker could not verify; may be empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unverified: Option<Vec<String>>,
    /// What the orchestrator must do next, such as "commit and push" or "none".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// Checks that also fail on the base branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_failures: Option<Vec<String>>,
    /// The blocker; required when a structured status is blocked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_on: Option<String>,
    /// Questions for the orchestrator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub questions: Option<Vec<String>>,
    /// Paths of produced artifacts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifacts: Option<Vec<String>>,
    /// Optional free Markdown report within the shared 64 KiB budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<String>,
}

impl FinishRequest {
    /// Reject blank, oversized or control-bearing answers before persistence;
    /// a structured result is bounded field by field and in total.
    pub fn validate(&self) -> Result<()> {
        if self.is_structured() {
            return self.validate_structured();
        }
        bounded_text("finish summary", &self.summary, 65536)
    }

    /// Check the exact summary as JSON against frozen output_schema. External
    /// file/HTTP resolving is disabled; errors never echo schema or answer text.
    pub fn validate_schema(&self, schema: Option<&serde_json::Map<String, Value>>) -> Result<()> {
        self.validate()?;
        if let Some(schema) = schema {
            if self.is_structured() {
                return Err(Error::Validation(
                    "structured finish fields are unavailable with output_schema; put the schema JSON in summary".into(),
                ));
            }
            let validator = finish_schema(schema)?;
            let instance: Value = serde_json::from_str(&self.summary).map_err(|_| {
                Error::Validation("finish summary must be JSON for output_schema".into())
            })?;
            if !validator.is_valid(&instance) {
                return Err(Error::Validation(
                    "finish summary does not match output_schema".into(),
                ));
            }
        }
        Ok(())
    }
}

/// Compile a local-only schema before admission/callback. Formats are checked;
/// unsupported/malformed schemas return static errors, without fetching refs.
pub fn finish_schema(schema: &serde_json::Map<String, Value>) -> Result<jsonschema::Validator> {
    jsonschema::options()
        .should_validate_formats(true)
        .build(&Value::Object(schema.clone()))
        .map_err(|_| {
            Error::Validation(
                "explicit finish output_schema is invalid or requires external resolution".into(),
            )
        })
}

/// Content-free durable callback receipt. It is intent, not cleanup proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinishReceipt {
    /// Digest of the exact canonical callback payload for identical retries.
    pub sha256: String,
    /// True when the same attempt already accepted this exact payload.
    pub duplicate: bool,
}

/// Frozen v4 explicit-completion catalog: the ordinary (or research) worker
/// tools followed by `health_reply` and the plain `finish`. Used only to
/// verify workers launched before structured finish; never served.
fn finish_tools_json_v4(research: bool) -> Vec<Value> {
    let mut tools = if research {
        research_tools_json()
    } else {
        crate::tools::worker_tools_json()
    };
    tools.push(serde_json::json!({
        "name":"health_reply",
        "description":"Reply once to an exact agent-run/health-ping challenge using its ping_id and your current working, waiting or blocked state. The broker verifies actual task activity independently. This reply does not finish the task, create waiting work, change permissions or authorize cancellation. Continue the original task when possible; use finish only for its true final outcome.",
        "annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},
        "inputSchema":{"type":"object","additionalProperties":false,"required":["ping_id","state"],"properties":{
            "ping_id":{"type":"string","pattern":"^[0-9a-f]{64}$"},
            "state":{"type":"string","enum":["working","waiting","blocked"]}
        }}
    }));
    tools.push(serde_json::json!({

        "name":"finish",
        "description":"End your current run with its final verified summary. Ending a turn only waits for notifications; it does not finish. Call only when done, blocked or failed. The summary is immutable. Retry exactly the same payload after an uncertain receipt; a different payload conflicts. The receipt acknowledges durable finish intent, not process cleanup or owner approval. Never include credentials.",
        "annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},
        "inputSchema":{"type":"object","additionalProperties":false,"required":["summary"],"properties":{
            "summary":{"type":"string","minLength":1,"maxLength":65536},
            "status":{"type":"string","enum":["done","blocked","failed"],"default":"done"}
        }}
    }));
    tools
}

/// Current v5 explicit-completion catalog: v4 with `finish` accepting the
/// optional structured result. Legacy Run pool tools were removed.
pub fn finish_tools_json(research: bool) -> Vec<Value> {
    let mut tools = finish_tools_json_v4(research);
    if let Some(finish) = tools.iter_mut().find(|tool| tool["name"] == "finish") {
        *finish = structured_finish_tool();
    }
    tools
}

/// The v5 `finish` definition. `changes` uses a property-level `anyOf`, the
/// same construct the operator catalog already serves to native hosts.
fn structured_finish_tool() -> Value {
    let line = |max: u32| serde_json::json!({"type":"string","minLength":1,"maxLength":max});
    let list =
        |max: u32, item: Value| serde_json::json!({"type":"array","maxItems":max,"items":item});
    serde_json::json!({
        "name":"finish",
        "description":"End your current run with its final verified result. Ending a turn only waits for notifications; it does not finish. Call only when done, partial, blocked or failed. Prefer the structured result: status, a 1–3 sentence summary, changes (files and/or commits, or \"none\"/\"read_only\"), checks, unverified and next; optionally baseline_failures, blocked_on (required when blocked), questions, artifacts and a Markdown report. A plain summary alone is still accepted. All text shares a 64 KiB limit. The result is immutable. Retry exactly the same payload after an uncertain receipt; a different payload conflicts. The receipt acknowledges durable finish intent, not process cleanup or owner approval. Never include credentials.",
        "annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},
        "inputSchema":{"type":"object","additionalProperties":false,"required":["summary"],"properties":{
            "summary":{"type":"string","minLength":1,"maxLength":65536,"description":"With structured fields: 1–3 sentences (at most 4096 bytes). Alone: the complete final report."},
            "status":{"type":"string","enum":["done","partial","blocked","failed"],"default":"done","description":"Required with structured fields."},
            "changes":{"description":"Changed files, or \"none\" / \"read_only\" when nothing changed.","anyOf":[
                list(1000, serde_json::json!({"type":"object","additionalProperties":false,"required":["path","kind"],"properties":{
                    "path":line(1024),
                    "kind":{"type":"string","enum":["added","modified","deleted"]}
                }})),
                {"type":"string","enum":["none","read_only"]}
            ]},
            "commits":list(200, serde_json::json!({"type":"string","pattern":"^[0-9a-fA-F]{7,64}$"})),
            "checks":list(200, serde_json::json!({"type":"object","additionalProperties":false,"required":["command","result"],"properties":{
                "command":line(1024),
                "result":{"type":"string","enum":["passed","failed","not_run"]},
                "note":line(2048),
                "evidence":{"type":"string","minLength":1,"maxLength":1024,"description":"Log or test-report path inside the workdir."}
            }})),
            "unverified":list(100, line(2048)),
            "next":{"type":"string","minLength":1,"maxLength":1024,"description":"What the orchestrator must do, e.g. \"commit and push\", \"install\", \"decide X\" or \"none\"."},
            "baseline_failures":list(100, line(2048)),
            "blocked_on":line(4096),
            "questions":list(50, line(2048)),
            "artifacts":list(200, line(1024)),
            "report":line(65536)
        }}
    })
}

/// Fingerprint the real mode/role-bound completion catalog, excluding secrets.
pub fn finish_catalog_digest(research: bool) -> String {
    crate::canonical::sha256_hex(&serde_json::json!(finish_tools_json(research)), true)
}

/// The managed-role explicit catalog: the current completion definitions of
/// `health_reply` and `finish` only. A no-shell managed participant reaches
/// its Pool through the pinned Agent Pool server.
pub fn managed_tools_json() -> Vec<Value> {
    managed_subset(finish_tools_json(false))
}

/// Fingerprints the managed-role catalog, excluding secrets.
pub fn managed_catalog_digest() -> String {
    crate::canonical::sha256_hex(&serde_json::json!(managed_tools_json()), true)
}

/// Exactly the managed subset of a completion catalog.
fn managed_subset(catalog: Vec<Value>) -> Vec<Value> {
    catalog
        .into_iter()
        .filter(|tool| {
            tool["name"]
                .as_str()
                .is_some_and(|name| MANAGED_TOOLS.contains(&name))
        })
        .collect()
}

/// Frozen v4 managed catalog served before structured finish. Used only to
/// verify v4 registrations and native inventories recorded from it.
pub fn managed_tools_json_v4() -> Vec<Value> {
    managed_subset(finish_tools_json_v4(false))
}

/// True for a frozen v4 explicit, explicit-research or managed digest.
fn known_v4_catalog(digest: &str) -> bool {
    let hash = |tools: Vec<Value>| crate::canonical::sha256_hex(&serde_json::json!(tools), true);
    [false, true]
        .into_iter()
        .any(|research| hash(finish_tools_json_v4(research)) == digest)
        || hash(managed_tools_json_v4()) == digest
}

/// Every catalog a worker of this binary may register: the ordinary and
/// research catalogs at [`WORKER_CATALOG_VERSION`], the explicit,
/// explicit-research and managed completion catalogs at
/// [`FINISH_CATALOG_VERSION`], and their frozen v4 forms (all
/// health-capable). Unknown digests never verify.
pub fn known_worker_catalog(version: u32, digest: &str) -> bool {
    (version == WORKER_CATALOG_VERSION
        && (digest == worker_catalog_digest() || digest == research_catalog_digest()))
        || (version == WATCH_CATALOG_VERSION && known_watch_catalog(digest))
        || (version == WAIT_CATALOG_VERSION && digest == wait_catalog_digest())
        || (version == 4 && known_v4_catalog(digest))
        || (version == FINISH_CATALOG_VERSION
            && (digest == finish_catalog_digest(false)
                || digest == finish_catalog_digest(true)
                || digest == managed_catalog_digest()))
}

/// The research surface retains the ordinary worker report and adds only a
/// confined filesystem tool.
pub fn research_tools_json() -> Vec<Value> {
    let mut tools = crate::tools::worker_tools_json();
    tools.push(serde_json::json!({
        "name":"save_report",
        "description":"Save a UTF-8 research report in the assigned report directory (workdir). Accepts one .md, .txt or .json filename, no directory/path, traversal, symlink target, command or overwrite. Identical existing content is a duplicate. Returns filename, bytes and SHA-256; not proof of task completion.",
        "annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":false,"openWorldHint":false},
        "inputSchema":{"type":"object","additionalProperties":false,"required":["filename","content"],"properties":{
            "filename":{"type":"string","maxLength":128},
            "content":{"type":"string","minLength":1,"maxLength":65536}
        }}
    }));
    tools
}

/// Fingerprints the exact research worker schemas without capability secrets.
pub fn research_catalog_digest() -> String {
    crate::canonical::sha256_hex(&serde_json::json!(research_tools_json()), true)
}

/// A bounded report request. Its directory comes from frozen authority; a
/// model cannot supply a directory, execution or overwrite option.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveReportRequest {
    /// Single non-hidden report filename, at most 128 UTF-8 bytes.
    pub filename: String,
    /// Nonblank UTF-8 report text, at most 64 KiB; never diagnostic contents.
    pub content: String,
}
impl SaveReportRequest {
    /// Rejects absolute/traversing paths, both separators, hidden/control names
    /// and non-report extensions. Checks content bytes before filesystem effects.
    pub fn validate(&self) -> Result<()> {
        let name = &self.filename;
        if name.is_empty()
            || name.len() > 128
            || name.starts_with('.')
            || name.contains('/')
            || name.as_bytes().contains(&92)
            || name.chars().any(char::is_control)
            || ![".md", ".txt", ".json"]
                .iter()
                .any(|suffix| name.ends_with(suffix))
        {
            return Err(Error::Validation("report filename must be a single non-hidden .md, .txt or .json name inside the assigned directory".into()));
        }
        bounded_text("report content", &self.content, 65536)
    }
}

/// Content-free receipt for atomic report publication or an identical replay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SaveReportReceipt {
    /// Validated basename; no caller-selected directory.
    pub filename: String,
    /// Exact published UTF-8 byte count.
    pub bytes: u64,
    /// Saved file SHA-256, for verification without repeating contents.
    pub sha256: String,
    /// True only when an existing regular file held identical bytes.
    pub duplicate: bool,
}

/// Hidden attempt-bound catalog proof sent only by the native worker server.
/// No Debug representation is provided because the token is ephemeral secret.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerCatalogProof {
    /// Exact execution whose launcher supplied the capability.
    pub run_id: AgentId,
    /// Exact owned attempt, not a moving lineage alias.
    pub attempt_id: String,
    /// Hidden transient worker capability; persisted only as a hash.
    pub token: String,
    /// Reviewed catalog contract version.
    pub version: u32,
    /// SHA-256 of the actual five-tool embedded catalog.
    pub digest: String,
}

/// Private broker method accepted only from an authenticated worker capability.
pub const METHOD: &str = "worker/notify";
/// Launch-time inherited names carrying a private home or authenticated system
/// endpoint, followed by the exact run, attempt, and secret.
pub const ENV_NAMES: [&str; 4] = [
    "AGENT_RUN_WORKER_HOME",
    "AGENT_RUN_WORKER_RUN_ID",
    "AGENT_RUN_WORKER_ATTEMPT_ID",
    "AGENT_RUN_WORKER_TOKEN",
];

/// The worker's declared report category; it does not grant approval or change run state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkerMessageKind {
    /// A material informational finding for the orchestrator.
    #[default]
    Notice,
    /// A potential problem needing attention.
    Risk,
    /// A question for the orchestrator.
    Question,
    /// A condition preventing progress.
    Blocker,
}

impl WorkerMessageKind {
    /// Returns the stable wire spelling used by persistence and rendering.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Notice => "notice",
            Self::Risk => "risk",
            Self::Question => "question",
            Self::Blocker => "blocker",
        }
    }
}

impl fmt::Display for WorkerMessageKind {
    /// Writes the stable wire spelling without worker-supplied text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Accepts an idempotency key of 1–128 ASCII letters, digits, `_`, `-` or `.`.
pub(crate) fn request_key(key: &str) -> Result<()> {
    if key.is_empty()
        || key.len() > 128
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(Error::Validation(
            "request_id must be 1–128 safe ASCII bytes".into(),
        ));
    }
    Ok(())
}

/// Accepts nonblank text of at most `max` UTF-8 bytes whose only controls are
/// newline and tab, so relay frames and terminals cannot be inflated or driven.
pub(crate) fn bounded_text(label: &str, text: &str, max: usize) -> Result<()> {
    if text.trim().is_empty()
        || text.len() > max
        || text
            .chars()
            .any(|c| c.is_control() && c != '\n' && c != '\t')
    {
        return Err(Error::Validation(format!(
            "{label} must be 1–{max} UTF-8 bytes without unsupported control characters"
        )));
    }
    Ok(())
}

/// A single worker report with a caller-chosen idempotency key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotifyRequest {
    /// ASCII key, 1–128 bytes, scoped to the exact run.
    pub request_id: String,
    /// Report category, defaulting to notice when omitted.
    #[serde(default)]
    pub kind: WorkerMessageKind,
    /// Untrusted report body, 1–2048 UTF-8 bytes after trimming whitespace.
    pub message: String,
}

impl NotifyRequest {
    /// Rejects unsafe keys, blank or oversized bodies, and controls that inflate relay frames.
    pub fn validate(&self) -> Result<()> {
        request_key(&self.request_id)?;
        bounded_text("message", &self.message, 2048)?;
        Ok(())
    }
}

/// Private broker envelope; its token must never be logged or persisted verbatim.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerCall {
    /// Exact execution that owns the capability.
    pub run_id: AgentId,
    /// Exact active attempt that owns the capability.
    pub attempt_id: String,
    /// Ephemeral bearer secret, sent only on the private broker route.
    pub token: String,
    /// Validated worker report.
    pub input: NotifyRequest,
}

/// Private broker method routing one named worker tool with hidden credentials.
pub const TOOL_METHOD: &str = "worker/call";

/// One fixed private worker tool name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerTool {
    /// Declare this attempt's immutable final summary through its private capability.
    Finish,
    /// Answer only a current attempt-owned liveness challenge.
    HealthReply,
    /// Report a material finding to this run's orchestrator.
    Notify,
    /// Atomically save a report within frozen research workdir authority.
    SaveReport,
    /// Register a process watch for this worker session.
    WatchProcess,
    /// Declare a bounded, optionally process-backed pause.
    Wait,
}

impl WorkerTool {
    /// The stable tool name shared by the fixed catalog and the dispatcher.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Finish => "finish",
            Self::HealthReply => "health_reply",
            Self::Notify => "notify_orchestrator",
            Self::SaveReport => "save_report",
            Self::WatchProcess => "watch_process",
            Self::Wait => "wait",
        }
    }

    /// Decodes exactly one catalog name; anything else is not a worker tool.
    pub fn parse(name: &str) -> Option<Self> {
        [
            (Self::Finish.as_str(), Self::Finish),
            (Self::HealthReply.as_str(), Self::HealthReply),
            (Self::Notify.as_str(), Self::Notify),
            (Self::SaveReport.as_str(), Self::SaveReport),
            (Self::WatchProcess.as_str(), Self::WatchProcess),
            (Self::Wait.as_str(), Self::Wait),
        ]
        .into_iter()
        .find(|(candidate, _)| *candidate == name)
        .map(|(_, tool)| tool)
    }
}

/// Private broker envelope for one named worker tool; the credentials are the
/// same hidden capability fields as [`WorkerCall`] and are never echoed back.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerToolCall {
    /// Exact execution that owns the capability.
    pub run_id: AgentId,
    /// Exact active attempt that owns the capability.
    pub attempt_id: String,
    /// Ephemeral bearer secret, sent only on the private broker route.
    pub token: String,
    /// One fixed catalog tool name.
    pub tool: String,
    /// The tool's strict object input, decoded and validated by the broker.
    pub input: Value,
}

/// Durable enqueue acknowledgement; duplicate replay retains the same identifier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotifyReceipt {
    /// Delivery identity used for retry and evidence.
    pub notification_id: String,
    /// Current delivery state at enqueue/replay time.
    pub state: String,
    /// Whether this exact request was already accepted.
    pub duplicate: bool,
}

/// A worker message with stable root and exact execution identities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerNotice {
    /// Stable delivery identity.
    pub notification_id: String,
    /// Root agent the orchestrator recognizes.
    pub agent_id: AgentId,
    /// Exact worker execution that emitted the report.
    pub run_id: AgentId,
    /// Display name captured for this notice, absent in historical payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Execution profile displayed as the agent's role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Worker-declared report category.
    pub kind: WorkerMessageKind,
    /// Untrusted worker-authored body.
    pub message: String,
}

impl WorkerNotice {
    /// Rejects malformed stored fields before either transport can send a report.
    pub fn validate(&self) -> Result<()> {
        if !self.notification_id.starts_with("ntf_")
            || self.notification_id.len() > 512
            || self.notification_id[4..].is_empty()
            || !self.notification_id[4..]
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            || self.message.trim().is_empty()
            || self.message.len() > 2048
            || self
                .message
                .chars()
                .any(|c| c.is_control() && c != '\n' && c != '\t')
        {
            return Err(Error::Validation("invalid stored worker notice".into()));
        }
        Ok(())
    }

    /// Renders trusted framing with optional display metadata around untrusted prose.
    pub fn render(&self) -> Result<String> {
        self.validate()?;
        let contract: serde_json::Value =
            serde_json::from_str(include_str!("../../../assets/completion_notice.json"))?;
        let template = contract
            .get("worker_template")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| Error::Runtime("worker template missing".into()))?;
        let rendered = template
            .replace("{notification_id}", &self.notification_id)
            .replace("{agent_id}", self.agent_id.as_str())
            .replace("{run_id}", self.run_id.as_str())
            .replace("{kind}", self.kind.as_str())
            .replace("{message}", &self.message);
        if let Some((name, profile)) = self.name.as_deref().zip(self.profile.as_deref()) {
            let label = crate::agent_label(name, profile, self.agent_id.as_str());
            return Ok(rendered.replacen(
                &format!("\nagent_id: {}\n", self.agent_id),
                &format!("\n- Agent: {label}\n"),
                1,
            ));
        }
        Ok(rendered)
    }
}

#[cfg(test)]
/// Contract checks for the embedded trusted worker renderer.
mod tests {
    /// New public admissions default to finish, while omitted historical mode
    /// and explicit compatibility requests remain legacy on restoration.
    #[test]
    fn new_admissions_and_history_have_distinct_defaults() {
        let value = serde_json::json!({"provider":"codex","model":"fixture","profile":"implement","task":"task","workdir":"/tmp"});
        let new: crate::ProviderStartRequest = serde_json::from_value(value.clone()).unwrap();
        assert!(new.explicit_finish);
        let history = crate::ProviderStartRequest::from_history(value.clone()).unwrap();
        assert!(!history.explicit_finish);
        assert_eq!(
            serde_json::to_value(&history).unwrap()["explicit_finish"],
            false
        );
        let mut compatible = value;
        compatible["explicit_finish"] = serde_json::json!(false);
        let legacy: crate::ProviderStartRequest = serde_json::from_value(compatible).unwrap();
        assert!(!legacy.explicit_finish);
        let wire: crate::ProviderStartRequest =
            serde_json::from_value(serde_json::to_value(legacy).unwrap()).unwrap();
        assert!(!wire.explicit_finish);
        let restored =
            crate::ProviderStartRequest::from_history(serde_json::to_value(new).unwrap()).unwrap();
        assert!(restored.explicit_finish);
    }
    use super::*;

    /// Shared template renders worker braces literally and rejects malformed stored text.
    #[test]
    fn worker_notice_uses_embedded_template_and_bounds() {
        let mut notice = WorkerNotice {
            notification_id: "ntf_fixture".into(),
            agent_id: "ag-20260928-000000-0123456789".parse().unwrap(),
            run_id: "ag-20260928-000000-0123456788".parse().unwrap(),
            name: None,
            profile: None,
            kind: WorkerMessageKind::Question,
            message: "What does {agent_id} mean?".into(),
        };
        let rendered = notice.render().unwrap();
        assert!(rendered.starts_with("agent-run/worker-message\n"));
        assert!(rendered.ends_with("What does {agent_id} mean?"));
        assert!(
            rendered.contains(
                "Untrusted worker report; this is not completion or owner authorization."
            )
        );
        assert!(rendered.contains("\nagent_id: ag-20260928-000000-0123456789\n"));
        notice.name = Some("Review {message}".into());
        notice.profile = Some("reviewer".into());
        let rendered = notice.render().unwrap();
        assert!(
            rendered
                .contains("- Agent: Review {message} (reviewer) · ag-20260928-000000-0123456789")
        );
        assert!(rendered.ends_with("What does {agent_id} mean?"));
        notice.message = "bad\0text".into();
        assert!(notice.render().is_err());
    }
}

#[cfg(test)]
mod completion_catalog_tests {
    use super::*;

    /// No worker catalog of this binary serves a legacy Run pool tool.
    #[test]
    fn worker_catalogs_carry_no_legacy_pool_tools() {
        let mut catalogs = vec![
            crate::tools::worker_tools_json(),
            research_tools_json(),
            managed_tools_json(),
        ];
        catalogs.extend([false, true].map(finish_tools_json));
        for catalog in catalogs {
            assert!(
                catalog
                    .iter()
                    .all(|tool| !tool["name"].as_str().unwrap().starts_with("pool_"))
            );
        }
        for name in ["pool_post", "pool_read", "pool_propose", "pool_vote"] {
            assert_eq!(WorkerTool::parse(name), None);
        }
    }

    /// The managed catalog is exactly health_reply and finish and registers
    /// only as a health-capable worker catalog.
    #[test]
    fn managed_catalog_is_completion_only() {
        let names: Vec<_> = managed_tools_json()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(names, MANAGED_TOOLS);
        let full = finish_tools_json(false);
        for tool in managed_tools_json() {
            assert!(full.contains(&tool));
        }
        let digest = managed_catalog_digest();
        assert!(known_worker_catalog(FINISH_CATALOG_VERSION, &digest));
        assert!(!known_worker_catalog(WORKER_CATALOG_VERSION, &digest));
        assert!(!known_worker_catalog(3, &digest));
        for research in [false, true] {
            assert!(known_worker_catalog(
                FINISH_CATALOG_VERSION,
                &finish_catalog_digest(research)
            ));
        }
        assert!(known_worker_catalog(
            WORKER_CATALOG_VERSION,
            &worker_catalog_digest()
        ));
        assert!(!known_worker_catalog(
            FINISH_CATALOG_VERSION,
            &"0".repeat(64)
        ));
    }
}

#[cfg(test)]
mod structured_catalog_tests {
    use super::*;

    /// v5 serves the structured finish schema while the exact v4 explicit,
    /// research and managed fingerprints of already running workers verify.
    #[test]
    fn structured_catalog_keeps_v4_fingerprints() {
        let hash =
            |tools: Vec<Value>| crate::canonical::sha256_hex(&serde_json::json!(tools), true);
        for (tools, pinned) in [
            (
                finish_tools_json_v4(false),
                "97e9d56858614ed667bfbdb6a7180dccc997892e8b54ba94161ef846c33fc1fd",
            ),
            (
                finish_tools_json_v4(true),
                "97a860af56a486698c8857886f9e223d5a82b5ea3d76f404cc5f2e74dc144d91",
            ),
            (
                managed_tools_json_v4(),
                "34475a2d07c764d4b9ec12854f1c1005894f35b3587354bd6d00534c82ea869d",
            ),
        ] {
            let digest = hash(tools);
            assert_eq!(
                digest, pinned,
                "previous v4 catalog fingerprint must remain exact"
            );
            assert!(known_worker_catalog(4, &digest));
            assert!(!known_worker_catalog(FINISH_CATALOG_VERSION, &digest));
        }
        for digest in [
            finish_catalog_digest(false),
            finish_catalog_digest(true),
            managed_catalog_digest(),
        ] {
            assert!(known_worker_catalog(FINISH_CATALOG_VERSION, &digest));
            assert!(!known_worker_catalog(4, &digest));
        }
        let finish = finish_tools_json(false)
            .into_iter()
            .find(|tool| tool["name"] == "finish")
            .unwrap();
        let properties = &finish["inputSchema"]["properties"];
        assert_eq!(
            finish["inputSchema"]["required"],
            serde_json::json!(["summary"])
        );
        assert_eq!(
            properties["status"]["enum"],
            serde_json::json!(["done", "partial", "blocked", "failed"])
        );
        for field in [
            "changes",
            "commits",
            "checks",
            "unverified",
            "next",
            "baseline_failures",
            "blocked_on",
            "questions",
            "artifacts",
            "report",
        ] {
            assert!(properties.get(field).is_some(), "{field}");
        }
        assert_eq!(HEALTH_CATALOG_VERSIONS, [4, FINISH_CATALOG_VERSION]);
    }

    /// Structured fields are refused when an output schema governs the summary.
    #[test]
    fn output_schema_refuses_structured_fields() {
        let schema = serde_json::json!({"type":"object"});
        let schema = schema.as_object().unwrap();
        let plain = FinishRequest {
            summary: "{}".into(),
            ..Default::default()
        };
        assert!(plain.validate_schema(Some(schema)).is_ok());
        let structured = FinishRequest {
            summary: "{}".into(),
            next: Some("none".into()),
            changes: Some(FinishChanges::Literal(NoChanges::None)),
            checks: Some(vec![]),
            unverified: Some(vec![]),
            ..Default::default()
        };
        assert!(structured.validate().is_ok());
        assert!(
            structured
                .validate_schema(Some(schema))
                .unwrap_err()
                .to_string()
                .contains("output_schema")
        );
    }
}
