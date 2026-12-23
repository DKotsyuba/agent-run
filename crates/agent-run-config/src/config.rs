//! Strict, credential-free configuration; legacy packaged adapter names remain accepted.
use agent_run_domain::{Result, domain, error::invalid};
use agent_run_platform::fs;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

/// Packaged runtime families implemented by the Rust service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Adapter {
    /// OpenAI Codex app-server runtime.
    Codex,
    /// Anthropic Claude stream runtime.
    Claude,
    /// GLM's Anthropic-compatible stream runtime.
    Glm,
    /// Owned OpenCode v2 server using the local HTTP API.
    OpenCode,
}
impl Adapter {
    /// Resolves a supported current or legacy adapter identifier.
    ///
    /// Removed Qwen identifiers return an actionable deprecation error; all
    /// other unknown identifiers return the closed packaged-adapter error.
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "codex"
            | "agent_run.adapters.codex:ADAPTER"
            | "agent_run.adapters.codex.adapter:ADAPTER" => Ok(Self::Codex),
            "claude"
            | "agent_run.adapters.claude:ADAPTER"
            | "agent_run.adapters.claude.adapter:ADAPTER" => Ok(Self::Claude),
            "glm" | "agent_run.adapters.glm:ADAPTER" | "agent_run.adapters.glm.adapter:ADAPTER" => {
                Ok(Self::Glm)
            }
            "opencode" => Ok(Self::OpenCode),
            "qwen"
            | "agent_run.adapters.qwen:ADAPTER"
            | "agent_run.adapters.qwen.adapter:ADAPTER" => Err(invalid(
                "qwen runtime is deprecated and unsupported; remove it from config.toml",
            )),
            _ => Err(invalid(
                "unknown adapter; Rust builds accept packaged codex/claude/glm adapters only",
            )),
        }
    }
    /// Returns the stable lowercase runtime-family name used in owned paths.
    pub fn name(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Glm => "glm",
            Self::OpenCode => "opencode",
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub schema_version: u32,
    #[serde(default)]
    pub core: Core,
    #[serde(default)]
    pub capacity: Capacity,
    #[serde(default)]
    pub delivery: Delivery,
    #[serde(default)]
    pub profiles: Catalog,
    #[serde(default)]
    pub skills: Catalog,
    #[serde(default)]
    pub mcp: BTreeMap<String, Mcp>,
    #[serde(default)]
    pub environments: BTreeMap<String, Environment>,
    #[serde(default)]
    pub runtimes: BTreeMap<String, Runtime>,
}

/// Projects verified historical configuration to current execution and Bridge-only policy.
/// Retired execution/warning keys, the obsolete queue executable, and a stored
/// default notice TTL are omitted from the projection.
/// The caller verifies the original snapshot before projection;
/// unknown fields remain available for strict decoding to reject. No bytes,
/// paths, grants or credentials are rewritten, and no live config is accepted
/// through this compatibility projection without explicit migration.
pub fn historical_config(mut document: serde_json::Value) -> serde_json::Value {
    if let Some(core) = document
        .get_mut("core")
        .and_then(serde_json::Value::as_object_mut)
    {
        for key in [
            "default_timeout_seconds",
            "timeout_multiplier",
            "warning_fraction",
            "stalled_after_seconds",
        ] {
            core.remove(key);
        }
    }
    if let Some(delivery) = document
        .get_mut("delivery")
        .and_then(serde_json::Value::as_object_mut)
    {
        delivery.remove("codex_queue_bin");
        if delivery
            .get("notice_ttl_seconds")
            .and_then(serde_json::Value::as_u64)
            == Some(u64::from(DEFAULT_NOTICE_TTL_SECONDS))
        {
            delivery.remove("notice_ttl_seconds");
        }
    }
    document
}

/// Supervisor concurrency controls. Executions have no wall-clock allowance,
/// expiry margin or near-deadline warning policy; cancellation and verified
/// native completion own their lifecycle. The validated active cap is 1..4096.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Core {
    /// Maximum concurrent admitted executions; defaults to six.
    pub max_active_agents: usize,
    /// Identical consecutive provider server errors (HTTP 5xx, z.ai 1234,
    /// Claude `server_error`) after which Run stops an attempt instead of
    /// waiting out the harness's own retry loop; 0 disables, at most 100.
    /// Applies where the harness exposes its retries (Claude Code).
    #[serde(skip_serializing_if = "is_default_early_stop")]
    pub provider_error_early_stop: u32,
}
/// Default for [`Core::provider_error_early_stop`].
pub const DEFAULT_PROVIDER_ERROR_EARLY_STOP: u32 = 3;
/// Keeps serialized documents unchanged while the default applies.
fn is_default_early_stop(value: &u32) -> bool {
    *value == DEFAULT_PROVIDER_ERROR_EARLY_STOP
}
impl Default for Core {
    fn default() -> Self {
        Self {
            max_active_agents: 6,
            provider_error_early_stop: DEFAULT_PROVIDER_ERROR_EARLY_STOP,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Capacity {
    pub collect_interval_seconds: u64,
    pub sample_retention: usize,
    /// Maximum host-injected context characters; zero disables context injection.
    pub context_max_chars: usize,
    /// Optional independent Quota service; absent keeps capacity unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<QuotaEndpoint>,
    /// Retired `codexbar_binary` spelling, kept only so historical schema-1
    /// files still parse for the one-time v1→v2 migration. Nothing invokes
    /// it; when present it must be absolute, schema 2 rejects it, and the
    /// migration drops it. Absent by default and then never serialized.
    #[serde(rename = "codexbar_binary", skip_serializing_if = "Option::is_none")]
    pub legacy_codexbar_binary: Option<PathBuf>,
}
impl Default for Capacity {
    fn default() -> Self {
        Self {
            collect_interval_seconds: 300,
            sample_retention: 1000,
            context_max_chars: 2500,
            quota: None,
            legacy_codexbar_binary: None,
        }
    }
}

/// Read-only local Quota endpoint; OS permissions still authorize the caller.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaEndpoint {
    /// Unix socket serving versioned Quota snapshots.
    pub socket: PathBuf,
    /// Expected service UID; absent means the current effective UID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_service_uid: Option<u32>,
}
const DEFAULT_NOTICE_TTL_SECONDS: u32 = 7 * 24 * 60 * 60;

/// Omits the implicit lifetime so older normalized configurations retain their bytes.
fn is_default_notice_ttl(value: &u32) -> bool {
    *value == DEFAULT_NOTICE_TTL_SECONDS
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// Bridge publication retry policy and optional deployment configuration; credentials stay outside TOML.
pub struct Delivery {
    /// Positive initial local retry delay in seconds.
    pub retry_base_seconds: f64,
    /// Positive retry-delay ceiling, at least the base delay.
    pub retry_cap_seconds: f64,
    /// Budgeted publication attempts; zero is unlimited and unconfigured holds do not count.
    pub max_attempts: u32,
    /// Bridge lifetime in seconds for completion and worker-report notices; zero disables expiry.
    #[serde(skip_serializing_if = "is_default_notice_ttl")]
    pub notice_ttl_seconds: u32,
    /// Bridge deployment; absent configuration retains new notices with bridge_unconfigured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bridge: Option<BridgeDelivery>,
}
impl Default for Delivery {
    /// Default to Bridge-only delivery; absent deployment configuration holds notices without sending.
    fn default() -> Self {
        Self {
            retry_base_seconds: 2.,
            retry_cap_seconds: 60.,
            max_attempts: 0,
            notice_ttl_seconds: DEFAULT_NOTICE_TTL_SECONDS,
            bridge: None,
        }
    }
}

/// Trusted deployment configuration for Bridge publication and an optional
/// first-party OpenCode lifecycle and protected MCP asset projection.
/// This creates no credential, native caller identity or job admission authority.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeDelivery {
    /// Absolute protected native endpoint used for authenticated capabilities.
    pub registration_socket: PathBuf,
    /// Absolute protected core endpoint used for publication and status.
    pub core_socket: PathBuf,
    /// Absolute owner-only regular credential file; its contents are never logged.
    pub token_file: PathBuf,
    /// Separate owner-only producer credential explicitly granted native observation.
    /// Absence disables integration reads; the delivery credential is never substituted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_token_file: Option<PathBuf>,
    /// Trusted Bridge host component, never inferred from a caller or working directory.
    pub host_id: String,
    /// Fallback Codex namespace when the binding has no matching UID entry.
    pub codex_store: Option<String>,
    /// Fallback Claude Code namespace when the binding has no matching UID entry.
    pub claude_store: Option<String>,
    /// Store overrides keyed by the canonical decimal Unix UID of the orchestrator.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub stores: BTreeMap<String, BridgeOwnerStores>,
    /// Explicit OpenCode namespace; absence never guesses a return destination.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opencode_store: Option<String>,
    /// Operator-selected first-party native-context ABI 2 component, sealed into each eligible home.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opencode_plugin: Option<OpenCodeBridgePlugin>,
    /// Who writes instructions into live workers: only `bridge`, which the
    /// provider configuration loader sets when the key is absent and
    /// `observation_token_file` is present. The type keeps the earlier default,
    /// read and not serialized, so that stored launch identities still verify.
    #[serde(default, skip_serializing_if = "WorkerInput::is_direct")]
    pub worker_input: WorkerInput,
}

/// The configured way launches receive instructions such as `steer`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerInput {
    /// No Bridge input. Earlier releases wrote to the harness themselves; the
    /// configuration loader refuses the explicit value.
    #[default]
    Direct,
    /// Agent Bridge delivers through the supervisor's owner socket.
    Bridge,
}

impl WorkerInput {
    /// Whether this is the default route.
    fn is_direct(&self) -> bool {
        *self == Self::Direct
    }
}

/// Per-harness destinations for one orchestrator UID.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeOwnerStores {
    /// Claude Code store namespace.
    #[serde(rename = "claude-code", skip_serializing_if = "Option::is_none")]
    pub claude_code: Option<String>,
    /// Codex store namespace.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub codex: Option<String>,
}

impl BridgeDelivery {
    /// Resolve one supported delivery transport to its Bridge harness and store.
    pub fn destination(
        &self,
        transport: &str,
        uid: Option<u32>,
    ) -> Option<(&'static str, Option<&str>)> {
        let stores = uid.and_then(|uid| self.stores.get(&uid.to_string()));
        match transport {
            "claude_uds" => Some((
                "claude-code",
                stores
                    .and_then(|stores| stores.claude_code.as_deref())
                    .or(self.claude_store.as_deref()),
            )),
            "codex_queue" => Some((
                "codex",
                stores
                    .and_then(|stores| stores.codex.as_deref())
                    .or(self.codex_store.as_deref()),
            )),
            _ => None,
        }
    }
}

/// First-party OpenCode lifecycle and protected MCP assets, independent of arbitrary runtime plugins.
/// These paths identify deployed Bridge code, never recipient admission authority.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenCodeBridgePlugin {
    /// Absolute source package containing the Bridge native-context ABI 2 manifest and index.js.
    pub package: PathBuf,
    /// Absolute credential-free bridge-hook executable, copied into the frozen home.
    pub hook_command: PathBuf,
    /// Lets Bridge add context to completed tool results and admitted prompts.
    /// Absence keeps the plugin observing only and is not serialized, which keeps
    /// earlier snapshot digests. Set it only when `hook_command` confirms the
    /// context reply: an earlier hook holds every completed tool call until
    /// `timeout_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inject: Option<OpenCodeBridgeInject>,
}

/// The Bridge OpenCode plugin's `inject` option.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenCodeBridgeInject {
    /// Native hook timeout, [`Self::TIMEOUT_MS`]; the plugin holds a tool result
    /// or prompt at most this long.
    pub timeout_ms: u32,
    /// Hook-set generation of the Bridge Pull configuration. Without it only
    /// messages that Bridge queued are added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_generation: Option<u64>,
}

impl OpenCodeBridgeInject {
    /// Accepted `timeout_ms`, the plugin's own bounds.
    pub const TIMEOUT_MS: std::ops::RangeInclusive<u32> = 1600..=600_000;
    /// Largest generation the plugin reads exactly (a JavaScript safe integer).
    pub const MAX_PULL_GENERATION: u64 = (1 << 53) - 1;

    /// Whether the plugin accepts both values; it refuses to load otherwise.
    fn is_valid(&self) -> bool {
        Self::TIMEOUT_MS.contains(&self.timeout_ms)
            && self
                .pull_generation
                .is_none_or(|generation| generation <= Self::MAX_PULL_GENERATION)
    }
}

impl BridgeDelivery {
    /// Validate explicit absolute deployment paths and address components without I/O.
    /// Empty, control-bearing or oversized components and missing namespaces refuse;
    /// an optional observer token must name a separate absolute credential file.
    /// `worker_input = "bridge"` needs that token to find worker sessions.
    /// Validation neither reads a credential nor grants recipient or native
    /// capabilities.
    pub fn validate(&self) -> Result<()> {
        if [
            &self.registration_socket,
            &self.core_socket,
            &self.token_file,
        ]
        .iter()
        .any(|path| !path.is_absolute())
            || self
                .observation_token_file
                .as_ref()
                .is_some_and(|path| !path.is_absolute() || path == &self.token_file)
            || self.codex_store.is_none()
                && self.claude_store.is_none()
                && self.opencode_store.is_none()
                && self.stores.is_empty()
            || self.stores.iter().any(|(uid, stores)| {
                uid.parse::<u32>()
                    .map_or(true, |parsed| parsed.to_string() != *uid)
                    || stores.claude_code.is_none() && stores.codex.is_none()
            })
            || self.opencode_plugin.as_ref().is_some_and(|component| {
                !component.package.is_absolute()
                    || !component.hook_command.is_absolute()
                    || component
                        .inject
                        .as_ref()
                        .is_some_and(|inject| !inject.is_valid())
            })
            || std::iter::once(&self.host_id)
                .chain(self.codex_store.iter())
                .chain(self.claude_store.iter())
                .chain(self.opencode_store.iter())
                .chain(
                    self.stores
                        .values()
                        .flat_map(|stores| stores.claude_code.iter().chain(&stores.codex)),
                )
                .any(|part| {
                    part.trim().is_empty() || part.len() > 256 || part.chars().any(char::is_control)
                })
        {
            return Err(invalid("invalid delivery.bridge deployment configuration"));
        }
        if self.worker_input == WorkerInput::Bridge && self.observation_token_file.is_none() {
            return Err(invalid(
                "delivery.bridge.worker_input = \"bridge\" needs observation_token_file",
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Catalog {
    pub directory: Option<PathBuf>,
}
/// One role-accessible MCP server declaration.
///
/// Both fields of the schema-2 tool controls are absent from historical
/// schema-1 files, and their serde defaults keep those files' serialization
/// and byte digests unchanged.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mcp {
    pub transport: String,
    pub command: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env_from: Vec<String>,
    #[serde(default = "auto")]
    pub approval_mode: String,
    /// Schema-2 only: selects this server for every canonical role, even
    /// when the role's profile does not name it. Schema-1 files must leave
    /// it unset because their launch path cannot honor the flag.
    #[serde(default, skip_serializing_if = "is_false")]
    pub global: bool,
    /// Schema-2 only: exact, case-sensitive native tool names this server
    /// may expose. `None` exposes the server's full surface, an empty list
    /// exposes nothing, and list entries are never wildcard patterns; the
    /// effective cap is the intersection with the role's own profile filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_tools: Option<Vec<String>>,
}
/// Returns whether a boolean is `false`, for skipping default serialization.
fn is_false(value: &bool) -> bool {
    !*value
}
fn auto() -> String {
    "auto".into()
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Auth {
    Environment { names: Vec<String> },
    FileLink { source: PathBuf, target: String },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hook {
    pub event: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub matcher: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RustRoots {
    pub rustup_home: PathBuf,
    pub cargo_bin: PathBuf,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Environment {
    pub path: Vec<PathBuf>,
    pub variables: BTreeMap<String, String>,
    pub required_commands: Vec<String>,
    pub denied_commands: Vec<String>,
    pub rust: Option<RustRoots>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Runtime {
    pub enabled: bool,
    pub adapter: String,
    pub binary: PathBuf,
    pub home: PathBuf,
    pub models: Vec<String>,
    #[serde(default)]
    pub skills: Vec<String>,
    #[serde(default)]
    pub mcp: Vec<String>,
    #[serde(default)]
    pub max_active_agents: Option<usize>,
    #[serde(default)]
    pub auth: Option<Auth>,
    #[serde(default)]
    pub hooks: Vec<Hook>,
    #[serde(default)]
    pub plugins: Vec<PathBuf>,
    /// Schema-1 quota source spelling. `codexbar` still parses so historical
    /// files stay migratable, but collection reports it as retired
    /// (migration required) and never invokes CodexBar.
    #[serde(default)]
    pub limits_source: Option<String>,
    #[serde(default)]
    pub accounts: Vec<String>,
    #[serde(default)]
    pub default_account: Option<String>,
    #[serde(default = "one")]
    pub priority_multiplier: f64,
    #[serde(default)]
    pub priority_account_multipliers: BTreeMap<String, f64>,
    #[serde(default)]
    pub priority_lane_multipliers: BTreeMap<String, f64>,
    #[serde(default)]
    pub rust: Option<RustRoots>,
    #[serde(default)]
    pub environment: Option<String>,
    #[serde(default)]
    pub plugin_snapshot_assets: BTreeMap<String, Vec<String>>,
    /// Operator-authorized Codex write roots, in declaration order.
    ///
    /// Configurations may declare the plural `workspace_roots` array or the
    /// legacy singular `workspace_root` path; both normalize to this one
    /// vector, and declaring both keys is a duplicate-field error. Every entry
    /// must be an absolute path after `~` expansion, is admitted only for the
    /// codex adapter, and admits a write-capable request when it contains the
    /// request workdir. An empty vector restores the workdir-only default.
    #[serde(
        default,
        alias = "workspace_root",
        deserialize_with = "workspace_roots"
    )]
    pub workspace_roots: Vec<PathBuf>,
    #[serde(default)]
    pub workspace_network: bool,
    #[serde(default)]
    pub native_settings: BTreeMap<String, toml::Value>,
    /// OpenCode plugin options keyed by declared plugin directory basename.
    /// Omitted when empty so earlier snapshot digests are unchanged.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub plugin_options: BTreeMap<String, toml::Table>,
}
/// Largest serialized JSON size accepted for one plugin's options table.
pub const MAX_PLUGIN_OPTIONS_BYTES: usize = 64 * 1024;

/// Validates OpenCode plugin roots and per-plugin options for one harness.
///
/// OpenCode loads a plugin directory as a package, so each declared root must
/// hold a regular (non-symlink) `package.json`, and basenames must be unique
/// because the generated home copies each plugin to `opencode-plugins/<basename>`.
/// `plugin_options` is accepted only for OpenCode; each key must name exactly
/// one declared plugin by basename, and values must be JSON-representable
/// (no TOML datetimes) within [`MAX_PLUGIN_OPTIONS_BYTES`].
pub fn validate_plugin_options(
    opencode: bool,
    plugins: &[PathBuf],
    options: &BTreeMap<String, toml::Table>,
) -> Result<()> {
    if !opencode {
        if !options.is_empty() {
            return Err(invalid("plugin_options requires the opencode harness"));
        }
        return Ok(());
    }
    let mut bases = BTreeSet::new();
    for plugin in plugins {
        let base = plugin
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("invalid plugin directory"))?;
        if !bases.insert(base) {
            return Err(invalid("OpenCode plugin directory names must be unique"));
        }
        if !std::fs::symlink_metadata(plugin.join("package.json"))
            .map(|metadata| metadata.is_file())
            .unwrap_or(false)
        {
            return Err(invalid(
                "OpenCode plugin must contain a regular package.json",
            ));
        }
    }
    fn json_safe(value: &toml::Value) -> bool {
        match value {
            toml::Value::Datetime(_) => false,
            toml::Value::Array(items) => items.iter().all(json_safe),
            toml::Value::Table(table) => table.values().all(json_safe),
            toml::Value::Float(number) => number.is_finite(),
            _ => true,
        }
    }
    for (base, table) in options {
        if !bases.contains(base.as_str()) {
            return Err(invalid(
                "plugin_options key must identify exactly one plugin",
            ));
        }
        if !table.values().all(json_safe)
            || serde_json::to_vec(table)
                .map_or(true, |bytes| bytes.len() > MAX_PLUGIN_OPTIONS_BYTES)
        {
            return Err(invalid("invalid plugin options"));
        }
    }
    Ok(())
}
fn one() -> f64 {
    1.0
}
/// Deserializes Codex workspace roots from the plural array or the legacy
/// singular path declaration, normalizing either shape to one vector.
///
/// Declaring both `workspace_roots` and its `workspace_root` alias is rejected
/// by serde as a duplicate field before this function runs, so ambiguous
/// configurations never reach validation.
fn workspace_roots<'de, D>(deserializer: D) -> std::result::Result<Vec<PathBuf>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Declared {
        One(PathBuf),
        Many(Vec<PathBuf>),
    }
    match Declared::deserialize(deserializer)? {
        Declared::One(path) => Ok(vec![path]),
        Declared::Many(roots) => Ok(roots),
    }
}
pub fn name(s: &str) -> bool {
    !s.is_empty()
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}
pub fn account(s: &str) -> bool {
    (1..=32).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b))
}
pub fn env_name(s: &str) -> bool {
    !s.is_empty()
        && (s.as_bytes()[0].is_ascii_uppercase() || s.starts_with('_'))
        && s.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}
fn unique(v: &[String], label: &str) -> Result<()> {
    let a: BTreeSet<_> = v.iter().collect();
    if a.len() != v.len() || v.iter().any(|s| s.trim().is_empty() || s.contains('\0')) {
        return Err(invalid(format!(
            "{label} contains duplicates or invalid strings"
        )));
    }
    Ok(())
}
fn commands(v: &[String], label: &str) -> Result<()> {
    unique(v, label)?;
    if v.iter().any(|s| {
        let bytes = s.as_bytes();
        !(bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_')
            || !bytes
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || b"_.+-".contains(b))
    }) {
        return Err(invalid(format!(
            "{label} must contain bare executable names"
        )));
    }
    Ok(())
}
fn names(v: &[String], label: &str) -> Result<()> {
    unique(v, label)?;
    if v.iter().any(|s| !name(s)) {
        return Err(invalid(format!("{label} must contain asset names")));
    }
    Ok(())
}
/// Upper bound on one MCP `allowed_tools` list, keeping a validated
/// declaration and every derived frozen role payload small.
const MAX_ALLOWED_TOOLS: usize = 1024;

/// Validates one exact native tool allowlist.
///
/// Entries use MCP's recommended 1–128 byte ASCII letters, digits, `_`, `-`,
/// or `.` spelling, with no wildcards, and must be unique. Declaration order is preserved here; the shared
/// role resolver sorts the effective intersection. An empty list is valid
/// and means the server exposes no tools.
pub fn validate_allowed_tools(label: &str, tools: &[String]) -> Result<()> {
    if tools.len() > MAX_ALLOWED_TOOLS {
        return Err(invalid(format!(
            "{label} exceeds {MAX_ALLOWED_TOOLS} entries"
        )));
    }
    unique(tools, label)?;
    if tools.iter().any(|tool| {
        !(1..=128).contains(&tool.len())
            || !tool
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    }) {
        return Err(invalid(format!(
            "{label} requires exact MCP tool names (1–128 ASCII letters, digits, _, -, .)"
        )));
    }
    Ok(())
}
fn positive(v: f64, label: &str) -> Result<()> {
    if !v.is_finite() || v <= 0. {
        return Err(invalid(format!("{label} must be positive and finite")));
    }
    Ok(())
}
fn expand(p: &mut PathBuf) -> Result<()> {
    *p = fs::expand(p)?;
    if p.exists() {
        *p = p.canonicalize()?;
    }
    Ok(())
}
impl Runtime {
    pub fn kind(&self) -> Result<Adapter> {
        Adapter::parse(&self.adapter)
    }
    pub fn selected_account(&self, requested: Option<&str>) -> Result<Option<String>> {
        // `default_account` remains readable for Python-era configurations but
        // must never turn an omitted selector into a labelled credential. The
        // native global Codex account is represented exclusively by `None`.
        let a = requested;
        if let Some(a) = a
            && !self.accounts.iter().any(|v| v == a)
        {
            return Err(invalid("account is not declared for this runtime"));
        }
        Ok(a.map(str::to_owned))
    }
    pub fn weight(&self, account: Option<&str>, lane: &str) -> f64 {
        account
            .and_then(|a| self.priority_account_multipliers.get(a))
            .or_else(|| self.priority_lane_multipliers.get(lane))
            .copied()
            .unwrap_or(self.priority_multiplier)
    }
}
impl Config {
    /// Reads, parses, and validates the home configuration.
    ///
    /// The file is opened through the symlink-safe platform directory API and
    /// is limited to one MiB. Missing, malformed, or invalid configuration is
    /// returned as a domain error.
    pub fn load(home: &Path) -> Result<Self> {
        Self::load_if_changed(home, None)?
            .map(|(config, _)| config)
            .ok_or_else(|| invalid("configuration unexpectedly matched an absent revision"))
    }

    /// Loads the configuration only when its SHA-256 differs from `revision`.
    ///
    /// The digest covers the exact `config.toml` bytes. `Ok(None)` means the
    /// file is unchanged and avoids TOML parsing; a changed file is parsed and
    /// validated before its configuration and new lowercase digest are
    /// returned. Invalid changes are never presented as a usable revision.
    pub fn load_if_changed(home: &Path, revision: Option<&str>) -> Result<Option<(Self, String)>> {
        let bytes = fs::Dir::open(home)?.read(Path::new("config.toml"), 1024 * 1024)?;
        let digest = fs::sha256(&bytes);
        if revision == Some(digest.as_str()) {
            return Ok(None);
        }
        let text = bytes.as_slice();
        let text = std::str::from_utf8(text).map_err(|_| invalid("config must be UTF-8"))?;
        // Remove only the explicitly retired runtime table before strict parsing.
        let mut raw: toml::Value =
            toml::from_str(text).map_err(|_| invalid("invalid config TOML"))?;
        if let Some(t) = raw.get_mut("runtimes").and_then(toml::Value::as_table_mut) {
            t.remove("opencode");
        }
        // Re-render to TOML text and re-parse from there rather than calling
        // `raw.try_into()` directly: converting a parsed `toml::Value` into
        // another type through serde's generic Value-to-Value path silently
        // decays `Datetime` values to plain strings (verified against the
        // `toml` crate actually in use), which would let a TOML date sneak
        // past every `toml::Value::Datetime` rejection in this module (most
        // importantly `native_settings`, whose Python counterpart rejects
        // dates explicitly because they cannot round-trip through JSON).
        // Re-parsing from text keeps the parser's own datetime handling.
        let rewritten = toml::to_string(&raw).map_err(|_| invalid("invalid config TOML"))?;
        let mut cfg: Self = toml::from_str(&rewritten)
            .map_err(|_| invalid("invalid config shape, type, or unknown field"))?;
        cfg.validate(home)?;
        Ok(Some((cfg, digest)))
    }
    pub fn profiles_dir(&self) -> &Path {
        self.profiles
            .directory
            .as_deref()
            .expect("validated config")
    }
    pub fn skills_dir(&self) -> &Path {
        self.skills.directory.as_deref().expect("validated config")
    }
    pub fn runtime(&self, name: &str) -> Result<&Runtime> {
        self.runtimes
            .get(name)
            .filter(|r| r.enabled)
            .ok_or_else(|| invalid("runtime is not enabled"))
    }
    /// Validate configuration bounds and expand existing optional paths relative to
    /// `home`. Bridge paths must already be absolute; no credential or socket is opened.
    /// Invalid schemas, bounds, selectors, unknown paths or Bridge fields refuse.
    pub fn validate(&mut self, home: &Path) -> Result<()> {
        if self.schema_version != 1 {
            return Err(invalid("unsupported config schema_version"));
        }
        if self.core.max_active_agents == 0 || self.core.max_active_agents > 4096 {
            return Err(invalid("max_active_agents must be 1..4096"));
        }
        if self.core.provider_error_early_stop > 100 {
            return Err(invalid("provider_error_early_stop must be 0..100"));
        }
        if self.capacity.collect_interval_seconds == 0
            || self.capacity.sample_retention == 0
            || self.capacity.context_max_chars > 2500
        {
            return Err(invalid("invalid capacity bounds"));
        }
        if let Some(path) = &mut self.capacity.legacy_codexbar_binary {
            expand(path)?;
        }
        positive(
            self.delivery.retry_base_seconds,
            "delivery.retry_base_seconds",
        )?;
        positive(
            self.delivery.retry_cap_seconds,
            "delivery.retry_cap_seconds",
        )?;
        if self.delivery.retry_cap_seconds < self.delivery.retry_base_seconds {
            return Err(invalid("retry cap is below base"));
        }
        if let Some(bridge) = &self.delivery.bridge {
            bridge.validate()?;
        }
        for (catalog, suffix) in [
            (&mut self.profiles, "profiles"),
            (&mut self.skills, "skills"),
        ] {
            let p = catalog.directory.get_or_insert_with(|| home.join(suffix));
            expand(p)?;
        }
        for (n, m) in &mut self.mcp {
            if !name(n)
                || m.transport != "stdio"
                || !["auto", "prompt", "writes", "approve"].contains(&m.approval_mode.as_str())
            {
                return Err(invalid("invalid MCP declaration"));
            }
            expand(&mut m.command)?;
            unique(&m.env_from, "MCP env_from")?;
            if m.env_from.iter().any(|name| name.starts_with("AGENT_RUN_")) {
                return Err(invalid(
                    "MCP env_from cannot forward private agent-run variables",
                ));
            }
            if m.env_from.iter().any(|s| !env_name(s)) || m.args.iter().any(|s| s.contains('\0')) {
                return Err(invalid("invalid MCP argument/environment declaration"));
            }
            // Tool controls are schema-2 features: a historical schema-1 file
            // declares them only by mistake, and the schema-1 launch path
            // could only silently ignore them, so they fail closed here.
            if m.global || m.allowed_tools.is_some() {
                return Err(invalid(
                    "MCP tool controls (global, allowed_tools) require config schema_version 2",
                ));
            }
            validate_allowed_tools(
                "MCP allowed_tools",
                m.allowed_tools.as_deref().unwrap_or(&[]),
            )?;
        }
        for (n, e) in &mut self.environments {
            if !name(n) {
                return Err(invalid("invalid environment name"));
            }
            for p in &mut e.path {
                expand(p)?;
            }
            commands(&e.required_commands, "required_commands")?;
            commands(&e.denied_commands, "denied_commands")?;
            if e.required_commands
                .iter()
                .any(|c| e.denied_commands.contains(c))
            {
                return Err(invalid("a command is both required and denied"));
            }
            for (k, v) in &e.variables {
                if !env_name(k) || v.contains('\0') {
                    return Err(invalid("invalid environment variable declaration"));
                }
                if [
                    "HOME",
                    "PATH",
                    "CODEX_HOME",
                    "CLAUDE_CONFIG_DIR",
                    "AGENT_RUN_HOME",
                ]
                .contains(&k.as_str())
                    || ["TOKEN", "SECRET", "PASSWORD", "API_KEY", "CREDENTIAL"]
                        .iter()
                        .any(|part| k.contains(part))
                {
                    return Err(invalid(
                        "developer environment variables must not override private homes or embed credentials",
                    ));
                }
            }
            if let Some(r) = &mut e.rust {
                expand(&mut r.rustup_home)?;
                r.cargo_bin = fs::expand(&r.cargo_bin)?;
            }
        }
        for (n, r) in &mut self.runtimes {
            if !name(n) {
                return Err(invalid("invalid runtime name"));
            }
            // Python's `_parse_runtimes` only checks the adapter string's
            // `module:attribute` shape at config-load time; a foreign (but
            // well-formed) adapter reference is accepted and every other
            // field is still validated normally. Only fail closed here on
            // features whose semantics are actually adapter-specific
            // (scoped accounts, Codex workspace controls, native settings).
            let kind = Adapter::parse(&r.adapter).ok();
            r.binary = fs::expand(&r.binary)?;
            expand(&mut r.home)?;
            unique(&r.models, "models")?;
            if r.models.is_empty() {
                return Err(invalid("runtime models must not be empty"));
            }
            names(&r.skills, "skills")?;
            names(&r.mcp, "mcp")?;
            if r.mcp.iter().any(|m| !self.mcp.contains_key(m)) {
                return Err(invalid("runtime references unknown MCP"));
            }
            unique(&r.accounts, "accounts")?;
            if r.accounts.iter().any(|a| !account(a))
                || (!r.accounts.is_empty()
                    && !matches!(kind, Some(Adapter::Codex) | Some(Adapter::Claude)))
            {
                return Err(invalid("invalid scoped accounts declaration"));
            }
            if let Some(a) = &r.default_account
                && !r.accounts.contains(a)
            {
                return Err(invalid("default_account must be declared in accounts"));
            }
            if r.max_active_agents == Some(0) {
                return Err(invalid("runtime max_active_agents must be positive"));
            }
            positive(r.priority_multiplier, "priority_multiplier")?;
            for (key, v) in r
                .priority_account_multipliers
                .iter()
                .chain(r.priority_lane_multipliers.iter())
            {
                domain::nonblank("priority key", key)?;
                positive(*v, "priority override")?;
            }
            if let Some(auth) = &mut r.auth {
                match auth {
                    Auth::Environment { names } => {
                        unique(names, "auth.names")?;
                        if names.is_empty() || names.iter().any(|s| !env_name(s)) {
                            return Err(invalid("auth.names must be environment variable names"));
                        }
                    }
                    Auth::FileLink { source, target } => {
                        expand(source)?;
                        fs::relative(Path::new(target))?;
                    }
                }
            }
            for h in &r.hooks {
                domain::nonblank("hook event", &h.event)?;
                if h.command.is_empty()
                    || h.command.iter().any(|s| s.is_empty() || s.contains('\0'))
                {
                    return Err(invalid("invalid hook command"));
                }
            }
            if let Some(env) = &r.environment
                && !self.environments.contains_key(env)
            {
                return Err(invalid("unknown environment"));
            }
            if !r.workspace_roots.is_empty() {
                if kind != Some(Adapter::Codex) {
                    return Err(invalid("workspace_roots requires codex"));
                }
                for p in &mut r.workspace_roots {
                    expand(p)?;
                }
            }
            if r.workspace_network && (kind != Some(Adapter::Codex) || r.workspace_roots.is_empty())
            {
                return Err(invalid("workspace_network requires codex workspace_roots"));
            }
            if let Some(roots) = &mut r.rust {
                expand(&mut roots.rustup_home)?;
                roots.cargo_bin = fs::expand(&roots.cargo_bin)?;
            }
            for p in &mut r.plugins {
                expand(p)?;
                if !p.is_dir() {
                    return Err(invalid("plugin must be an existing directory"));
                }
            }
            let unique_plugins: BTreeSet<_> = r.plugins.iter().collect();
            if unique_plugins.len() != r.plugins.len() {
                return Err(invalid("duplicate plugin directory"));
            }
            validate_plugin_options(
                kind == Some(Adapter::OpenCode),
                &r.plugins,
                &r.plugin_options,
            )?;
            for (base, assets) in &r.plugin_snapshot_assets {
                if r.plugins
                    .iter()
                    .filter(|p| p.file_name().and_then(|n| n.to_str()) == Some(base.as_str()))
                    .count()
                    != 1
                {
                    return Err(invalid(
                        "plugin snapshot key must identify exactly one plugin",
                    ));
                }
                unique(assets, "plugin assets")?;
                if assets.is_empty() {
                    return Err(invalid("empty plugin assets"));
                }
                for a in assets {
                    fs::relative(Path::new(a))?;
                    if a.chars().any(|c| "*?[]{}".contains(c)) {
                        return Err(invalid("plugin assets cannot contain glob syntax"));
                    }
                }
            }
            if let Some(source) = &r.limits_source
                && !["native", "codex_appserver", "codexbar", "omniroute", "none"]
                    .contains(&source.as_str())
            {
                return Err(invalid("unknown limits source"));
            }
            match kind {
                Some(k) => native_settings(k, &r.native_settings)?,
                // Mirrors Python's `ADAPTER_RESERVED_ROOTS.get(adapter) is
                // None` fail-closed path: an adapter Rust does not ship a
                // merge implementation for cannot accept tuning at all.
                None if !r.native_settings.is_empty() => {
                    return Err(invalid(
                        "native_settings is supported only by the codex, claude, and glm adapters",
                    ));
                }
                None => {}
            }
        }
        Ok(())
    }
}
/// Top-level Codex settings owned by the agent-run launch/security contract.
const CODEX_RESERVED: &str = "model model_provider model_providers model_reasoning_effort cli_auth_credentials_store mcp_oauth_credentials_store forced_login_method forced_chatgpt_workspace_id openai_base_url chatgpt_base_url openai_api_key approvals_reviewer approval_policy sandbox_mode sandbox_workspace_write shell_environment_policy notify features otel profile profiles projects default_permissions permissions plugins hooks mcp_servers skills tools agents apps web_search trust auth credentials env environment provider providers web";
const CLAUDE_RESERVED: &str = "model env environment permissions sandbox credentials auth hooks mcpServers apiKeyHelper agent autoMemoryDirectory forceLoginMethod forceLoginOrgUUID disableAllHooks statusLine enableAllProjectMcpServers enabledMcpjsonServers disabledMcpjsonServers awsAuthRefresh awsCredentialExport gcpAuthRefresh enabledPlugins extraKnownMarketplaces fileSuggestion providers";
/// Validates unowned native tuning settings for one packaged adapter.
///
/// Only identifier keys and TOML values that round-trip through the generated
/// TOML/JSON configuration are admitted. Runtime-owned roots (model, auth,
/// permissions, sandbox, hooks, and transport controls) always fail closed so
/// an owner's native table cannot weaken the delegated capability grant.
pub fn native_settings(kind: Adapter, settings: &BTreeMap<String, toml::Value>) -> Result<()> {
    if kind == Adapter::OpenCode && !settings.is_empty() {
        return Err(invalid("OpenCode native tuning is not yet supported"));
    }
    let reserved = match kind {
        Adapter::Codex => CODEX_RESERVED,
        Adapter::Claude | Adapter::Glm => CLAUDE_RESERVED,
        Adapter::OpenCode => "",
    };
    /// Returns whether a TOML key cannot splice another generated namespace.
    fn key(k: &str) -> bool {
        !k.is_empty()
            && k.bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
    }
    /// Rejects values that cannot safely round-trip through native renderers.
    fn value(v: &toml::Value) -> Result<()> {
        match v {
            toml::Value::Datetime(_) => return Err(invalid("native settings do not accept dates")),
            toml::Value::Float(v) if !v.is_finite() => {
                return Err(invalid("native settings floats must be finite"));
            }
            toml::Value::Table(t) => {
                for (k, v) in t {
                    if !key(k) {
                        return Err(invalid("native setting keys must be plain identifiers"));
                    }
                    value(v)?;
                }
            }
            toml::Value::Array(a) => {
                for v in a {
                    value(v)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    for (k, v) in settings {
        if !key(k) || reserved.split_whitespace().any(|s| s == k) {
            return Err(invalid("native setting is reserved or has an invalid key"));
        }
        value(v)?;
    }
    Ok(())
}

#[cfg(test)]
mod bridge_store_tests {
    use super::{BridgeDelivery, WorkerInput};

    /// The default stays direct and invisible in snapshots. Bridge input needs
    /// the token that looks up worker sessions.
    #[test]
    fn worker_input_defaults_to_direct_and_bridge_needs_an_observer() {
        let base = "
registration_socket = '/bridge/registration.sock'
core_socket = '/bridge/core.sock'
token_file = '/protected/delivery-token'
host_id = 'dobi'
codex_store = 'main'
";
        for text in ["", "worker_input = 'direct'"] {
            let bridge: BridgeDelivery = toml::from_str(&format!("{base}{text}")).unwrap();
            bridge.validate().unwrap();
            assert_eq!(bridge.worker_input, WorkerInput::Direct);
            let stored = serde_json::to_value(&bridge).unwrap();
            assert!(stored.get("worker_input").is_none());
        }
        let bridge: BridgeDelivery =
            toml::from_str(&format!("{base}worker_input = 'bridge'")).unwrap();
        let error = bridge.validate().unwrap_err().to_string();
        assert!(error.contains("observation_token_file"), "{error}");
        let text = "worker_input = 'bridge'\nobservation_token_file = '/protected/observer'";
        let bridge: BridgeDelivery = toml::from_str(&format!("{base}{text}")).unwrap();
        bridge.validate().unwrap();
        assert_eq!(bridge.worker_input, WorkerInput::Bridge);
        assert!(toml::from_str::<BridgeDelivery>(&format!("{base}worker_input = 'auto'")).is_err());
    }

    /// Context delivery is off and invisible in snapshots unless configured, and
    /// refuses the values the Bridge plugin would refuse to load with.
    #[test]
    fn opencode_inject_is_optional_and_bounded() {
        let base = "
registration_socket = '/bridge/registration.sock'
core_socket = '/bridge/core.sock'
token_file = '/protected/delivery-token'
host_id = 'dobi'
opencode_store = 'main'
[opencode_plugin]
package = '/bridge/plugins/opencode'
hook_command = '/bridge/bin/bridge-hook'
";
        let bridge: BridgeDelivery = toml::from_str(base).unwrap();
        bridge.validate().unwrap();
        let stored = serde_json::to_value(&bridge).unwrap();
        assert!(stored["opencode_plugin"].get("inject").is_none());

        for (inject, valid) in [
            ("{ timeout_ms = 1600 }", true),
            ("{ timeout_ms = 600000, pull_generation = 0 }", true),
            (
                "{ timeout_ms = 15000, pull_generation = 9007199254740991 }",
                true,
            ),
            ("{ timeout_ms = 1599 }", false),
            ("{ timeout_ms = 600001 }", false),
            (
                "{ timeout_ms = 15000, pull_generation = 9007199254740992 }",
                false,
            ),
            ("{ pull_generation = 2 }", false),
            ("{ timeout_ms = 15000, generation = 2 }", false),
        ] {
            let parsed = toml::from_str::<BridgeDelivery>(&format!("{base}inject = {inject}"));
            assert_eq!(
                parsed.is_ok_and(|bridge| bridge.validate().is_ok()),
                valid,
                "{inject}"
            );
        }
    }

    /// Accept the operator's TOML shape and apply existing namespace validation to overrides.
    #[test]
    fn bridge_store_overrides_parse_and_validate() {
        let prefix = "
registration_socket = '/bridge/registration.sock'
core_socket = '/bridge/core.sock'
token_file = '/protected/delivery-token'
host_id = 'dobi'
";
        let bridge: BridgeDelivery = toml::from_str(&format!(
            "{prefix}[stores]\n1000 = {{ claude-code = 'claude-pluto', codex = 'codex-pluto' }}"
        ))
        .unwrap();
        bridge.validate().unwrap();
        assert_eq!(
            bridge.destination("claude_uds", Some(1000)),
            Some(("claude-code", Some("claude-pluto")))
        );
        assert_eq!(
            bridge.destination("codex_queue", Some(1000)),
            Some(("codex", Some("codex-pluto")))
        );
        assert_eq!(
            bridge.destination("claude_uds", None),
            Some(("claude-code", None))
        );

        for entry in [
            "1000 = { claude-code = ' ' }",
            r#"1000 = { claude-code = "bad\tstore" }"#,
            "1000 = {}",
            "01000 = { codex = 'valid' }",
            "4294967296 = { codex = 'valid' }",
            "1000 = { claude = 'valid' }",
        ] {
            let parsed = toml::from_str::<BridgeDelivery>(&format!("{prefix}[stores]\n{entry}"));
            assert!(
                !parsed.is_ok_and(|bridge| bridge.validate().is_ok()),
                "{entry}"
            );
        }
        let oversized = format!(
            "{prefix}[stores]\n1000 = {{ codex = '{}' }}",
            "a".repeat(257)
        );
        assert!(
            toml::from_str::<BridgeDelivery>(&oversized)
                .unwrap()
                .validate()
                .is_err()
        );
    }
}
