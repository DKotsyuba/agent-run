//! Strict v2 provider configuration beside the still-running v1 consumer path.
//!
//! The loader owns no cache: callers retain their last valid value when
//! `load_if_changed` rejects a new file revision.

use crate::config::{
    self, Capacity, Catalog, Config, Core, Delivery, Environment, Hook, Mcp, RustRoots, WorkerInput,
};
use agent_run_domain::{
    Result, canonical,
    catalog::{
        AccountRecord, AuthFamily, CollectorBinding, HarnessId, LimitsSource, ProviderBinding,
        ProviderCatalog, ProviderConnection, ProviderDefinition, ProviderId, ProviderModel,
    },
    error::invalid,
    types::PositiveFinite,
};
use agent_run_platform::fs;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// Generic interpreters cannot identify their supplied program by executable hash.
pub fn forbidden_interpreter(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
        return true;
    };
    let name = name.to_ascii_lowercase();
    [
        "python",
        "pypy",
        "awk",
        "gawk",
        "mawk",
        "nawk",
        "expect",
        "rscript",
        "julia",
        "erl",
        "escript",
        "ld",
        "ld.so",
        "ld-linux",
        "ld-musl",
        "node",
        "nodejs",
        "deno",
        "bun",
        "bash",
        "dash",
        "zsh",
        "ksh",
        "fish",
        "sh",
        "csh",
        "tcsh",
        "pwsh",
        "powershell",
        "perl",
        "ruby",
        "lua",
        "php",
        "tclsh",
        "wish",
        "gjs",
        "qjs",
        "jsc",
        "wasmtime",
        "wasmer",
        "env",
        "busybox",
        "java",
        "dotnet",
    ]
    .iter()
    .any(|prefix| {
        name == *prefix
            || (name.starts_with(prefix)
                && name
                    .as_bytes()
                    .get(prefix.len())
                    .is_some_and(|b| b.is_ascii_digit() || matches!(b, b'.' | b'-' | b'_')))
    })
}

/// Entries one bounded scan may visit before it fails closed.
const SCAN_ENTRY_CAP: usize = 200_000;
/// A cached scan is rebuilt after this long even when no scanned directory changed.
const SCAN_TTL: std::time::Duration = std::time::Duration::from_secs(300);

/// Installed interpreters live in executable directories; their sibling data
/// trees (site-packages, toolchain caches) can hold millions of files.
fn executable_directory(directory: &Path) -> bool {
    matches!(
        directory.file_name().and_then(|name| name.to_str()),
        Some("bin" | "sbin" | "libexec")
    )
}

/// Interpreter-named regular files and the directories that were listed for
/// them. `None` means the bounded scan was exhausted, which callers treat as a
/// refusal.
struct InterpreterScan {
    files: Vec<(PathBuf, u64)>,
    directories: Vec<PathBuf>,
}

/// A root with depth 0 lists its own files; a deeper root descends at most that
/// many directory levels and lists files only inside `bin`/`sbin`/`libexec`.
fn scan_interpreters(roots: &[(PathBuf, usize)], cap: usize) -> Option<InterpreterScan> {
    let mut scan = InterpreterScan {
        files: Vec::new(),
        directories: Vec::new(),
    };
    let mut visited = 0usize;
    let mut pending: Vec<(PathBuf, usize, usize)> = roots
        .iter()
        .map(|(path, max_depth)| (path.clone(), *max_depth, 0))
        .collect();
    while let Some((directory, max_depth, depth)) = pending.pop() {
        let listed = max_depth == 0 || executable_directory(&directory);
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        if listed {
            scan.directories.push(directory.clone());
        }
        for entry in entries.flatten() {
            visited += 1;
            if visited > cap {
                return None;
            }
            let candidate = entry.path();
            if depth < max_depth && entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                pending.push((candidate.clone(), max_depth, depth + 1));
            }
            if !listed || !forbidden_interpreter(&candidate) {
                continue;
            }
            let Ok(metadata) = std::fs::metadata(&candidate) else {
                continue;
            };
            if metadata.is_file() && metadata.len() <= 512 * 1024 * 1024 {
                scan.files.push((candidate, metadata.len()));
            }
        }
    }
    Some(scan)
}

/// Whether any scanned interpreter has exactly this size and digest.
fn scan_matches(scan: &InterpreterScan, digest: &str, size: u64) -> bool {
    scan.files.iter().any(|(path, length)| {
        *length == size
            && std::fs::read(path)
                .ok()
                .is_some_and(|bytes| fs::sha256(&bytes) == digest)
    })
}

/// Identity and modification time of a scanned directory; `None` if unreadable.
type DirectoryStamp = Option<(u64, u64, i64, i64)>;

fn directory_stamp(path: &Path) -> DirectoryStamp {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(path).ok()?;
    Some((
        metadata.dev(),
        metadata.ino(),
        metadata.mtime(),
        metadata.mtime_nsec(),
    ))
}

struct CachedScan {
    roots: Vec<(PathBuf, usize)>,
    stamps: Vec<(PathBuf, DirectoryStamp)>,
    built: std::time::Instant,
    scan: Option<std::sync::Arc<InterpreterScan>>,
}

impl CachedScan {
    /// A scan stays valid while its roots and every listed directory keep the
    /// same identity and mtime and it is younger than `SCAN_TTL`.
    fn current(&self, roots: &[(PathBuf, usize)]) -> bool {
        self.roots == roots
            && self.built.elapsed() < SCAN_TTL
            && self
                .stamps
                .iter()
                .all(|(path, stamp)| directory_stamp(path) == *stamp)
    }
}

static SCAN_CACHE: std::sync::Mutex<Option<CachedScan>> = std::sync::Mutex::new(None);

/// The installed-interpreter index for `roots`, built once and reused until a
/// scanned directory changes. `None` is a cached exhausted scan (refusal).
fn cached_scan(roots: &[(PathBuf, usize)]) -> Option<std::sync::Arc<InterpreterScan>> {
    let mut cache = SCAN_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(cached) = cache.as_ref().filter(|cached| cached.current(roots)) {
        return cached.scan.clone();
    }
    let scan = scan_interpreters(roots, SCAN_ENTRY_CAP).map(std::sync::Arc::new);
    let mut stamps: Vec<(PathBuf, DirectoryStamp)> = roots
        .iter()
        .map(|(path, _)| (path.clone(), directory_stamp(path)))
        .collect();
    if let Some(scan) = &scan {
        stamps.extend(
            scan.directories
                .iter()
                .map(|path| (path.clone(), directory_stamp(path))),
        );
    }
    *cache = Some(CachedScan {
        roots: roots.to_vec(),
        stamps,
        built: std::time::Instant::now(),
        scan: scan.clone(),
    });
    scan
}

/// Installed-interpreter roots with the directory depth each one is scanned to.
fn interpreter_roots() -> Vec<(PathBuf, usize)> {
    // Depths cover /opt/<tool>/<name>/<version>/<arch>/bin toolchains,
    // /usr/lib/<jvm>/<home>/bin and ~/.nvm/versions/node/<version>/bin.
    let mut roots: Vec<(PathBuf, usize)> = ["/bin", "/usr/bin", "/usr/local/bin"]
        .into_iter()
        .map(|path| (path.into(), 0))
        .collect();
    roots.extend([("/opt".into(), 5), ("/usr/lib".into(), 3)]);
    if let Some(home) = std::env::var_os("HOME") {
        roots.push((PathBuf::from(home).join(".nvm"), 4));
    }
    roots
}

/// Build (or refresh) the installed-interpreter index now. A cold scan can take
/// seconds on a slow disk, so callers that bound peer verification by a
/// deadline run this first, outside that deadline.
pub fn warm_interpreter_index() {
    let _ = cached_scan(&interpreter_roots());
}

/// Reject renamed copies of installed common interpreters as well as their
/// ordinary names. The operator still pins and reviews the actual native build.
/// Interpreters are found in `bin`-style directories of the installed roots;
/// the index is cached because every peer verification asks this question.
pub fn forbidden_interpreter_build(path: &Path, digest: &str, size: u64) -> bool {
    if forbidden_interpreter(path) {
        return true;
    }
    match cached_scan(&interpreter_roots()) {
        Some(scan) => scan_matches(&scan, digest, size),
        None => true,
    }
}

/// Uncached scan of `roots` for an interpreter build with this size and digest;
/// an exhausted scan counts as a match so the caller refuses.
#[cfg(test)]
fn interpreter_in_roots(roots: Vec<(PathBuf, usize)>, digest: &str, size: u64) -> bool {
    match scan_interpreters(&roots, SCAN_ENTRY_CAP) {
        Some(scan) => scan_matches(&scan, digest, size),
        None => true,
    }
}

fn preload_file_safe(path: &Path) -> bool {
    use std::io::Read;
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
        Err(_) => return false,
    };
    let mut bytes = Vec::new();
    file.take(65_537).read_to_end(&mut bytes).is_ok()
        && bytes.len() <= 65_536
        && bytes.iter().all(u8::is_ascii_whitespace)
}

/// A global loader preload undermines executable-build identity; fail closed.
pub fn loader_preload_safe() -> bool {
    preload_file_safe(Path::new("/etc/ld.so.preload"))
}

/// Operator-owned Codex log export settings. Only the credential file path is
/// serialized into the Run configuration snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodexOtel {
    /// HTTP URL with a loopback IP address.
    pub endpoint: String,
    /// Codex OTLP/HTTP wire encoding, either `json` or `binary`.
    pub protocol: String,
    /// Absolute path to the service-owned header file.
    pub headers_file: PathBuf,
}

impl CodexOtel {
    /// Validates the exporter and reads up to 4 KiB of HTTP header declarations.
    /// Errors describe the failed check without exposing header contents.
    pub fn read_headers(&self) -> Result<BTreeMap<String, String>> {
        let endpoint = url::Url::parse(&self.endpoint)
            .map_err(|_| invalid("codex otel endpoint must be an HTTP URL with a loopback IP"))?;
        let loopback = match endpoint.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if !loopback
            || endpoint.scheme() != "http"
            || !self.endpoint.starts_with("http://")
            || self
                .endpoint
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control() || byte == b'\\')
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(invalid(
                "codex otel endpoint must use HTTP and a loopback IP, without credentials, query or fragment",
            ));
        }
        if !matches!(self.protocol.as_str(), "json" | "binary") {
            return Err(invalid("codex otel protocol must be json or binary"));
        }
        let path = &self.headers_file;
        if !path.is_absolute() {
            return Err(invalid("codex otel headers_file must be absolute"));
        }
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(invalid("codex otel headers_file must name a file"));
        };
        let bytes = fs::Dir::open(parent)
            .and_then(|directory| directory.read_private(Path::new(name), 4096))
            .map_err(|_| invalid("codex otel headers_file must be a readable service-owned regular file with mode 0600 and at most 4096 bytes"))?;
        let malformed = || {
            invalid("codex otel headers_file must contain distinct HTTP header name=value lines")
        };
        let text = std::str::from_utf8(&bytes).map_err(|_| malformed())?;
        let mut headers = BTreeMap::new();
        for line in text.lines().filter(|line| !line.is_empty()) {
            let (name, value) = line.split_once('=').ok_or_else(malformed)?;
            let value = value.trim_matches(' ');
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^`_|~".contains(&byte))
                || value.is_empty()
                || !value.bytes().all(|byte| matches!(byte, b' '..=b'~'))
                || headers
                    .insert(name.to_ascii_lowercase(), value.to_owned())
                    .is_some()
            {
                return Err(malformed());
            }
        }
        Ok(headers)
    }
}

/// Stable native launch settings for one supported harness, independent of
/// provider aliases, account selection, and canonical role grants.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessConfig {
    /// Existing native CLI executable.
    pub binary: PathBuf,
    /// Native state root; per-run homes are derived by the session consumer.
    pub home: PathBuf,
    /// Optional harness-wide active process cap.
    #[serde(default)]
    pub max_active_agents: Option<usize>,
    /// Forces Fast for new Codex executions across all models/providers and resumed executions.
    /// Omitted/false keeps per-request behavior; omitted serialization preserves old snapshot digests.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fast_mode: bool,
    /// Optional local OTLP/HTTP logs exporter owned by Run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub otel: Option<CodexOtel>,
    /// Unowned native settings subject to existing reserved-key checks.
    #[serde(default)]
    pub native_settings: BTreeMap<String, toml::Value>,
    /// Existing adapter hook declarations.
    #[serde(default)]
    pub hooks: Vec<Hook>,
    /// Existing plugin roots.
    #[serde(default)]
    pub plugins: Vec<PathBuf>,
    /// Explicit plugin asset allowlists.
    #[serde(default)]
    pub plugin_snapshot_assets: BTreeMap<String, Vec<String>>,
    /// OpenCode plugin options keyed by plugin directory basename; omitted
    /// serialization preserves earlier snapshot digests.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub plugin_options: BTreeMap<String, toml::Table>,
    /// Operator-authorized Codex workspace roots.
    #[serde(default)]
    pub workspace_roots: Vec<PathBuf>,
    /// Enables network only with Codex workspace roots.
    #[serde(default)]
    pub workspace_network: bool,
    /// Existing environment name, not an inline credential.
    #[serde(default)]
    pub environment: Option<String>,
    /// Existing Rust toolchain paths for materialization.
    #[serde(default)]
    pub rust: Option<RustRoots>,
}

/// One provider-level worker instruction source with an optional model filter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerInstructions {
    /// Absolute Markdown source, validated like `worker_instructions_file`.
    pub file: PathBuf,
    /// Model ids of the same provider receiving this file; absent means all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<String>>,
}

impl WorkerInstructions {
    /// Whether this entry applies to `model`.
    pub fn applies_to(&self, model: &str) -> bool {
        self.models
            .as_ref()
            .is_none_or(|models| models.iter().any(|id| id == model))
    }
}

impl ProviderSettings {
    /// Instruction sources for `model` in delivery order: the plain
    /// `worker_instructions_file`, then each matching `worker_instructions` entry.
    pub fn worker_instruction_files(&self, model: &str) -> Vec<&Path> {
        self.worker_instructions_file
            .iter()
            .map(PathBuf::as_path)
            .chain(
                self.worker_instructions
                    .iter()
                    .filter(|entry| entry.applies_to(model))
                    .map(|entry| entry.file.as_path()),
            )
            .collect()
    }
}

/// TOML-owned provider metadata; account identities are resolved separately.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderSettings {
    /// Exactly one configured execution harness.
    pub harness: HarnessId,
    /// Native login or explicit custom HTTP gateway.
    pub connection: ProviderConnection,
    /// Optional OpenCode provider ID, matching each native model reference.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opencode_provider: Option<String>,
    /// Absolute Markdown source for system instructions on Claude Code or OpenCode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_instructions_file: Option<PathBuf>,
    /// Further Markdown sources, each optionally limited to listed models;
    /// matching entries follow `worker_instructions_file` in declaration order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worker_instructions: Vec<WorkerInstructions>,
    /// Protocol credential family, matched against harness and accounts.
    pub auth_family: AuthFamily,
    /// Explicit model offerings and native model aliases.
    pub models: Vec<ProviderModel>,
    /// Provider-local labels referring to global account identities.
    pub bindings: Vec<ProviderBinding>,
    /// Select eligible account bindings in descending configured weight order.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ordered_accounts: bool,
    /// Plain-text provider advice, never a model classification.
    #[serde(default)]
    pub recommendations: Vec<String>,
    /// Positive provider ranking weight, default one.
    #[serde(default = "one")]
    pub priority_multiplier: PositiveFinite,
    /// Explicit collector selection for capacity observations.
    pub limits_source: LimitsSource,
    /// External command binding; required for the exec source.
    #[serde(default)]
    pub collector: Option<CollectorBinding>,
}

/// Opt-in selector for the dedicated no-shell managed role. No historical
/// configuration gains this field or a managed route when it is absent.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedAttemptBinding {
    #[serde(default)]
    pub enabled: bool,
    pub role_name: String,
    pub pool_server: String,
    pub pool_executable_sha256: String,
    pub bridge_hook_sha256: String,
    pub host_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_resident_executable: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_resident_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<ManagedAttemptTransport>,
    /// Digest of the `codex-code-mode-host` that the managed Codex harness
    /// resolves from its own package. Present: managed Codex launches enable
    /// the constrained Code Mode host. Absent: Code Mode stays disabled and a
    /// model that requires it is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex_code_mode_host_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bridge_receipt_readers: Vec<BridgeReceiptReader>,
    /// Separately scoped Bridge principals permitted effect recovery only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bridge_custody_readers: Vec<BridgeCustodyReader>,
}

/// Distinct, pinned Bridge principal permitted only the R2 receipt lookup.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeReceiptReader {
    pub reader_id: String,
    pub worker_uid: u32,
    pub executable: PathBuf,
    pub executable_sha256: String,
    pub run_route: agent_run_domain::attempt_binding::Route,
    pub pool_route: agent_run_domain::attempt_binding::Route,
}

/// One separately pinned Bridge effect custody principal and its scoped grants.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeCustodyReader {
    pub reader_id: String,
    pub worker_uid: u32,
    pub executable: PathBuf,
    pub executable_sha256: String,
    pub run_route: agent_run_domain::attempt_binding::Route,
    pub bridge_route: agent_run_domain::attempt_binding::Route,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub producer_scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub producer_scope_prefixes: Vec<String>,
}

fn valid_scope_prefix(prefix: &str) -> bool {
    prefix.len() < 256
        && agent_run_domain::attempt_binding::validate_id(prefix).is_ok()
        && prefix.strip_suffix('/').is_some_and(|path| {
            !path.is_empty() && path.split('/').all(|segment| !segment.is_empty())
        })
}
fn scope_below_prefix(scope: &str, prefix: &str) -> bool {
    scope.strip_prefix(prefix).is_some_and(|remainder| {
        !remainder.is_empty() && remainder.split('/').all(|segment| !segment.is_empty())
    })
}
impl BridgeCustodyReader {
    /// Exact literals or a nonempty, well-formed descendant of an owned prefix.
    pub fn authorizes_scope(&self, scope: &str) -> bool {
        agent_run_domain::attempt_binding::validate_id(scope).is_ok()
            && (self.producer_scopes.iter().any(|literal| literal == scope)
                || self
                    .producer_scope_prefixes
                    .iter()
                    .any(|prefix| valid_scope_prefix(prefix) && scope_below_prefix(scope, prefix)))
    }
}

/// Pinned private Pool/Bridge routes and credential reference for R2.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedAttemptTransport {
    pub run_route: agent_run_domain::attempt_binding::Route,
    pub pool_route: agent_run_domain::attempt_binding::Route,
    pub bridge_route: agent_run_domain::attempt_binding::Route,
    pub producer: String,
    pub pool_socket: PathBuf,
    pub bridge_socket: PathBuf,
    pub bridge_executable: PathBuf,
    pub bridge_executable_sha256: String,
    pub bridge_reader_credential_file: PathBuf,
    pub bridge_reader_credential_sha256: String,
}

/// Returns the validated default ranking multiplier.
fn one() -> PositiveFinite {
    PositiveFinite::try_from(1.0).expect("one is positive")
}

/// Same-UID private Agent Pool socket for chat v1.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolChatEndpoint {
    pub socket: PathBuf,
}

/// Operator-provisioned root for retained, per-agent temporary directories.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerTemp {
    pub root: PathBuf,
    /// Harness names whose launches should request a scoped temp grant.
    pub harnesses: std::collections::BTreeSet<HarnessId>,
    /// Additional local accounts trusted to own or modify the temp path.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trusted_owners: Vec<String>,
    /// Group names or GIDs whose entire membership the operator trusts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trusted_groups: Vec<agent_run_platform::fs::TrustedGroup>,
}

/// Parsed v2 configuration with declared harnesses and arbitrary providers.
///
/// The v1 `Config` remains the current consumer contract until its launch
/// paths cut over. This type owns no mutable configuration cache or secrets.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    /// Must be exactly two.
    pub schema_version: u32,
    /// Explicit opt-in; absent means no managed selector or capability.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_attempt_binding: Option<Box<ManagedAttemptBinding>>,
    /// Enables chat seats and configures the destination of worker relays.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_chat: Option<PoolChatEndpoint>,
    /// Absent configurations preserve the existing temporary-directory behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_temp: Option<WorkerTemp>,
    /// Independent process observation opt-ins.
    #[serde(default, skip_serializing_if = "ProcessObservation::is_disabled")]
    pub process_observation: ProcessObservation,
    /// Task-record export to Agent Stats; omission leaves the exporter off.
    #[serde(default, skip_serializing_if = "StatsExport::is_disabled")]
    pub stats: Box<StatsExport>,
    /// Idle-alarm allowances for background work and declared waits.
    #[serde(default, skip_serializing_if = "WorkerWait::is_default")]
    pub worker_wait: Box<WorkerWait>,
    /// Project memory brief for workers at start, resume and after native
    /// compaction, and who delivers it. Omitted while every value is the default.
    #[serde(default, skip_serializing_if = "MemoryBrief::is_default")]
    pub memory_brief: Box<MemoryBrief>,
    /// Existing service lifecycle controls.
    #[serde(default)]
    pub core: Core,
    /// Existing collection controls.
    #[serde(default)]
    pub capacity: Capacity,
    /// Existing notification controls.
    #[serde(default)]
    pub delivery: Delivery,
    /// Canonical role catalog root.
    #[serde(default)]
    pub profiles: Catalog,
    /// Canonical skill catalog root.
    #[serde(default)]
    pub skills: Catalog,
    /// Role-accessible MCP definitions.
    #[serde(default)]
    pub mcp: BTreeMap<String, Mcp>,
    /// Foreground background services owned by the broker rather than any harness.
    /// Empty is omitted so historical frozen configurations keep their original digest.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub services: BTreeMap<String, crate::services::ManagedService>,
    /// Named nonsecret environment defaults.
    #[serde(default)]
    pub environments: BTreeMap<String, Environment>,
    /// Execution harnesses declared by the operator. Every provider must reference one.
    #[serde(default)]
    pub harnesses: BTreeMap<HarnessId, HarnessConfig>,
    /// Arbitrary named providers, resolved against the account registry.
    #[serde(default)]
    pub providers: BTreeMap<ProviderId, ProviderSettings>,
}

/// Independent opt-ins for process observation. Omission preserves historical
/// snapshot digests and leaves all process features disabled.
#[derive(Debug, Default, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProcessObservation {
    pub watch_enabled: bool,
    pub owner_view_enabled: bool,
    pub file_output_enabled: bool,
    /// Kernel peer UIDs authorized on group-accessible sockets.
    #[serde(skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub owner_peer_uids: Box<std::collections::BTreeSet<u32>>,
}

impl ProcessObservation {
    /// Whether omission would preserve all policy values.
    pub fn is_disabled(&self) -> bool {
        *self == Self::default()
    }
}

/// `[worker_wait]`: how long the idle health check tolerates a live harness
/// background task or a declared `wait`. Omission keeps the defaults and the
/// historical snapshot digests.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerWait {
    /// Seconds a worker may stay idle after its background task finished
    /// before the idle alarm applies again. Default 120.
    pub grace_seconds: u64,
    /// Longest a live background task or declared wait suppresses the idle
    /// alarm, and the timeout of a `wait` that names none. Default 7200.
    pub max_wait_seconds: u64,
}

impl Default for WorkerWait {
    fn default() -> Self {
        Self {
            grace_seconds: 120,
            max_wait_seconds: 7200,
        }
    }
}

impl WorkerWait {
    /// Whether omission would preserve both values.
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Reject zero and day-exceeding values before they can disable the alarm.
    fn validate(&self) -> Result<()> {
        if !(1..=86_400).contains(&self.grace_seconds)
            || !(1..=604_800).contains(&self.max_wait_seconds)
        {
            return Err(invalid(
                "[worker_wait] grace_seconds must be 1..86400 and max_wait_seconds 1..604800",
            ));
        }
        Ok(())
    }
}

/// Default `agent-memory` executable for `[memory_brief] binary`.
pub const DEFAULT_MEMORY_BRIEF_BINARY: &str = "/usr/local/bin/agent-memory";

/// Which service hands the project memory brief to a worker. Only `bridge` can
/// be configured.
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BriefDelivery {
    /// What earlier releases did: Run appended the brief to input it sent. It
    /// is still read from stored launch identities, which it marks as lineages
    /// that cannot be continued; the configuration loader refuses it.
    #[default]
    Run,
    /// Agent Bridge delivers it through the worker's `SessionStart` hook.
    Bridge,
}

impl BriefDelivery {
    /// Whether this is the default, omitted from snapshots.
    fn is_run(&self) -> bool {
        *self == Self::Run
    }

    /// Stable configuration and event label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Bridge => "bridge",
        }
    }
}

/// `[memory_brief]`: a compact project memory brief that Agent Bridge gives a
/// worker when its session starts or resumes and again after the harness
/// compacts its context. A worker receives one while `pull_generation` is set.
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryBrief {
    /// Delivers the brief; `false` turns the feature off, including the Pull
    /// generation on worker hooks. Default true.
    pub enabled: bool,
    /// Who delivers the brief: only `bridge`, which the configuration loader
    /// sets when the key is absent. The type keeps the earlier default, omitted
    /// from snapshots, so that stored launch identities still verify.
    #[serde(skip_serializing_if = "BriefDelivery::is_run")]
    pub delivery: BriefDelivery,
    /// Bridge Pull generation rendered on the worker's `SessionStart` Bridge
    /// hook. Required when `delivery = "bridge"` is written out; without it
    /// workers receive no brief.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pull_generation: Option<u64>,
    /// Accepted and unused: earlier releases passed it to their own
    /// `agent-memory` call. Stored launch identities still carry it.
    pub budget_bytes: u32,
    /// Accepted and unused, like `budget_bytes`.
    pub binary: PathBuf,
    /// Accepted and unused, like `budget_bytes`.
    pub timeout_ms: u64,
}

impl Default for MemoryBrief {
    fn default() -> Self {
        Self {
            enabled: true,
            delivery: BriefDelivery::Run,
            pull_generation: None,
            budget_bytes: 1800,
            binary: PathBuf::from(DEFAULT_MEMORY_BRIEF_BINARY),
            timeout_ms: 2000,
        }
    }
}

impl MemoryBrief {
    /// Whether omission would preserve every value.
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Whether a stored launch identity has Run add the brief to its input.
    pub fn run_delivers(&self) -> bool {
        self.enabled && self.delivery == BriefDelivery::Run
    }

    /// The Pull generation worker hooks carry, when the feature is on.
    pub fn pull(&self) -> Option<u64> {
        self.pull_generation.filter(|_| self.enabled)
    }

    /// The one plain Bridge hook of `harness` that [`Self::pull`] extends: an
    /// absolute `bridge-hook <channel> <harness>` on `SessionStart` without a
    /// matcher, so it fires for every start, resume and compaction. Any other
    /// or additional `SessionStart` Bridge hook is refused, because it could
    /// deliver the brief twice or only for some sources.
    pub fn pull_hook(harness: HarnessId, hooks: &[Hook]) -> Result<usize> {
        let mut bridge = hooks.iter().enumerate().filter(|(_, hook)| {
            hook.event == "SessionStart"
                && hook.command.first().is_some_and(|program| {
                    Path::new(program).file_name() == Some("bridge-hook".as_ref())
                })
        });
        if let (Some((index, hook)), None) = (bridge.next(), bridge.next())
            && hook.matcher.is_none()
            && hook.command.len() == 3
            && Path::new(&hook.command[0]).is_absolute()
            && hook.command[2] == harness.as_str()
        {
            return Ok(index);
        }
        Err(invalid(format!(
            "[memory_brief] pull_generation needs exactly one SessionStart hook [\"/absolute/bridge-hook\", \"<channel socket>\", \"{harness}\"] without a matcher on harness {harness}"
        )))
    }

    /// Reject a generation no worker hook can carry.
    fn validate(&self, harnesses: &BTreeMap<HarnessId, HarnessConfig>) -> Result<()> {
        if self.pull().is_some() {
            for (id, harness) in harnesses {
                if *id != HarnessId::OpenCode {
                    Self::pull_hook(*id, &harness.hooks)?;
                }
            }
        }
        Ok(())
    }
}

/// `[stats]`: push one task record per terminal execution to Agent Stats
/// (`record_task` on its read socket). Off unless `export = true` and a
/// `socket` is configured; omission preserves historical snapshot digests.
#[derive(Debug, Default, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StatsExport {
    /// Absolute path of the Stats socket, for example `/run/agent-stats/read.sock`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub socket: Option<PathBuf>,
    /// Enables the exporter and the unrated-agent reminder.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub export: bool,
}

impl StatsExport {
    /// Whether omission would preserve all values.
    pub fn is_disabled(&self) -> bool {
        *self == Self::default()
    }

    /// The socket to export to, when the exporter is enabled.
    pub fn enabled_socket(&self) -> Option<&Path> {
        self.export.then_some(self.socket.as_deref()).flatten()
    }
}

impl ProviderConfig {
    /// Returns the validated canonical profile directory.
    pub fn profiles_dir(&self) -> &Path {
        self.profiles
            .directory
            .as_deref()
            .expect("validated provider config")
    }

    /// Returns the validated canonical skill directory.
    pub fn skills_dir(&self) -> &Path {
        self.skills
            .directory
            .as_deref()
            .expect("validated provider config")
    }

    /// Parses and validates v2 TOML without writes or account-store access.
    ///
    /// `home` supplies defaults for existing role/skill catalogs. Cross
    /// references to registered accounts are checked by `resolve_catalog`.
    ///
    /// Agent Bridge is the only delivery of worker instructions and the memory
    /// brief: absent keys take the Bridge value, and a written-out `direct` or
    /// `run` is refused as unsupported, which loaders that fall back
    /// to the schema-1 reader keep instead of its error.
    pub fn parse(text: &str, home: &Path) -> Result<Self> {
        let shape = |_| invalid("invalid v2 configuration shape, type, or unknown field");
        let mut config: Self = toml::from_str(text).map_err(shape)?;
        let written: toml::Table = toml::from_str(text).map_err(shape)?;
        let key = |table: &str, key: &str| {
            table
                .split('.')
                .try_fold(&written, |table, part| table.get(part)?.as_table())
                .and_then(|table| table.get(key))
        };
        let worker_input = key("delivery.bridge", "worker_input").is_some();
        if worker_input
            && config
                .delivery
                .bridge
                .as_ref()
                .is_some_and(|bridge| bridge.worker_input == WorkerInput::Direct)
        {
            return Err(agent_run_domain::Error::Unsupported(
                "delivery.bridge.worker_input = \"direct\" was removed: only Agent Bridge writes instructions into workers; delete the line or set it to \"bridge\"".into(),
            ));
        }
        let brief = key("memory_brief", "delivery").is_some();
        if brief && config.memory_brief.delivery == BriefDelivery::Run {
            return Err(agent_run_domain::Error::Unsupported(
                "[memory_brief] delivery = \"run\" was removed: only Agent Bridge delivers the brief; delete the line or set it to \"bridge\" with pull_generation".into(),
            ));
        }
        if brief && config.memory_brief.pull_generation.is_none() {
            return Err(invalid(
                "[memory_brief] delivery = \"bridge\" needs pull_generation",
            ));
        }
        config.validate(home)?;
        if let Some(bridge) = &mut config.delivery.bridge
            && bridge.observation_token_file.is_some()
        {
            bridge.worker_input = WorkerInput::Bridge;
        }
        config.memory_brief.delivery = BriefDelivery::Bridge;
        Ok(config)
    }

    /// The shared service controls as a runtime-free schema-1 view, for
    /// operator surfaces (doctor, launchd rendering) common to both schemas.
    pub fn shared(&self) -> Config {
        Config {
            schema_version: 1,
            core: self.core.clone(),
            capacity: self.capacity.clone(),
            delivery: self.delivery.clone(),
            profiles: self.profiles.clone(),
            skills: self.skills.clone(),
            mcp: self.mcp.clone(),
            environments: self.environments.clone(),
            runtimes: BTreeMap::new(),
        }
    }

    /// Reads at most one MiB of `config.toml`; returns `None` for the same
    /// byte revision and never replaces a caller's last valid config on error.
    pub fn load_if_changed(home: &Path, revision: Option<&str>) -> Result<Option<(Self, String)>> {
        let bytes = fs::Dir::open(home)?.read(Path::new("config.toml"), 1024 * 1024)?;
        let digest = fs::sha256(&bytes);
        if revision == Some(digest.as_str()) {
            return Ok(None);
        }
        let text = std::str::from_utf8(&bytes).map_err(|_| invalid("config must be UTF-8"))?;
        Ok(Some((Self::parse(text, home)?, digest)))
    }

    /// Loads one valid v2 file and its exact-byte revision.
    pub fn load(home: &Path) -> Result<(Self, String)> {
        Self::load_if_changed(home, None)?
            .ok_or_else(|| invalid("configuration unexpectedly matched an absent revision"))
    }

    /// Validates shared v1 controls using their existing rules and checks all
    /// v2 harness and provider declarations without consulting account state.
    ///
    /// A file with neither harnesses nor providers is the explicitly empty
    /// catalog a fresh `init` writes: valid, with nothing to start or collect.
    /// Otherwise at least one provider must be configured, every provider must
    /// reference a declared harness, and every declared harness section is
    /// validated independently.
    pub fn validate(&mut self, home: &Path) -> Result<()> {
        self.worker_wait.validate()?;
        self.memory_brief.validate(&self.harnesses)?;
        if self.stats.socket.as_ref().is_some_and(|socket| {
            !socket.is_absolute()
                || socket
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
        }) || (self.stats.export && self.stats.socket.is_none())
        {
            return Err(invalid(
                "[stats] needs an absolute socket path without parent traversal when export is enabled",
            ));
        }
        let owners = &self.process_observation.owner_peer_uids;
        if owners.len() > 256 || owners.contains(&u32::MAX) {
            return Err(invalid(
                "process observation permits at most 256 valid owner peer UIDs",
            ));
        }
        if self.worker_temp.as_ref().is_some_and(|temp| {
            !temp.root.is_absolute()
                || temp.root == Path::new("/")
                || temp
                    .root
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
                || temp.harnesses.is_empty()
        }) {
            return Err(invalid(
                "worker_temp needs a non-root absolute path without parent traversal and at least one harness",
            ));
        }
        if let Some(temp) = &mut self.worker_temp {
            if temp.trusted_owners.len() > 64
                || temp.trusted_owners.iter().any(|name| {
                    name.is_empty()
                        || name.len() > 64
                        || !name
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"_.-$".contains(&c))
                })
            {
                return Err(invalid(
                    "worker_temp.trusted_owners accepts at most 64 local account names",
                ));
            }
            if temp.trusted_groups.len() > 64
                || temp.trusted_groups.iter().any(|group| match group {
                    agent_run_platform::fs::TrustedGroup::Name(name) => {
                        name.is_empty()
                            || name.len() > 64
                            || !name
                                .bytes()
                                .all(|c| c.is_ascii_alphanumeric() || b"_.-$".contains(&c))
                    }
                    agent_run_platform::fs::TrustedGroup::Gid(gid) => *gid == u32::MAX,
                })
            {
                return Err(invalid(
                    "worker_temp.trusted_groups accepts at most 64 valid group names or GIDs",
                ));
            }
            temp.root = temp.root.components().collect();
        }
        if self.pool_chat.as_ref().is_some_and(|pool| {
            !pool.socket.is_absolute()
                || pool
                    .socket
                    .components()
                    .any(|part| matches!(part, std::path::Component::ParentDir))
        }) {
            return Err(invalid(
                "pool_chat.socket must be absolute without parent traversal",
            ));
        }
        if let Some(managed) = &self.managed_attempt_binding {
            let name = |s: &str| {
                !s.is_empty()
                    && s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            };
            if !name(&managed.role_name)
                || !name(&managed.pool_server)
                || !name(&managed.host_id)
                || managed
                    .pool_executable_sha256
                    .parse::<agent_run_domain::Sha256Digest>()
                    .is_err()
                || managed
                    .bridge_hook_sha256
                    .parse::<agent_run_domain::Sha256Digest>()
                    .is_err()
                || managed
                    .codex_code_mode_host_sha256
                    .as_ref()
                    .is_some_and(|digest| digest.parse::<agent_run_domain::Sha256Digest>().is_err())
            {
                return Err(invalid("invalid managed attempt selector"));
            }
            if managed.bridge_receipt_readers.len() > 32
                || managed.bridge_custody_readers.len() > 32
            {
                return Err(invalid("too many managed receipt readers"));
            }
            if managed.pool_resident_sha256.as_ref() == Some(&managed.bridge_hook_sha256) {
                return Err(invalid("managed component identity is ambiguous"));
            }
            if (!managed.bridge_receipt_readers.is_empty()
                || !managed.bridge_custody_readers.is_empty())
                && (managed
                    .pool_resident_executable
                    .as_ref()
                    .is_none_or(|path| !path.is_absolute() || forbidden_interpreter(path))
                    || managed.pool_resident_sha256.as_ref().is_none_or(|digest| {
                        digest.parse::<agent_run_domain::Sha256Digest>().is_err()
                    }))
            {
                return Err(invalid("managed Pool principal is not pinned"));
            }
            if let Some(transport) = &managed.transport {
                transport.run_route.validate()?;
                transport.pool_route.validate()?;
                transport.bridge_route.validate()?;
                agent_run_domain::attempt_binding::validate_uuid(
                    &transport.bridge_route.component_store_id,
                )?;
                let absolute = |p: &Path| {
                    p.is_absolute()
                        && !p.components().any(|c| {
                            matches!(
                                c,
                                std::path::Component::ParentDir | std::path::Component::CurDir
                            )
                        })
                };
                if managed
                    .pool_resident_executable
                    .as_deref()
                    .is_none_or(|path| !absolute(path) || forbidden_interpreter(path))
                    || managed
                        .pool_resident_sha256
                        .as_ref()
                        .is_none_or(|s| s.parse::<agent_run_domain::Sha256Digest>().is_err())
                    || !name(&transport.producer)
                    || !absolute(&transport.pool_socket)
                    || !absolute(&transport.bridge_socket)
                    || !absolute(&transport.bridge_executable)
                    || forbidden_interpreter(&transport.bridge_executable)
                    || !absolute(&transport.bridge_reader_credential_file)
                    || transport
                        .bridge_executable_sha256
                        .parse::<agent_run_domain::Sha256Digest>()
                        .is_err()
                    || transport
                        .bridge_reader_credential_sha256
                        .parse::<agent_run_domain::Sha256Digest>()
                        .is_err()
                    || managed.pool_resident_executable.as_ref()
                        == Some(&transport.bridge_executable)
                    || managed.pool_resident_sha256.as_ref()
                        == Some(&transport.bridge_executable_sha256)
                    || managed.pool_resident_sha256.as_ref() == Some(&managed.bridge_hook_sha256)
                    || transport.bridge_executable_sha256 == managed.bridge_hook_sha256
                    || transport
                        .run_route
                        .component_store_id
                        .parse::<agent_run_domain::StoreId>()
                        .is_err()
                    || transport.run_route.worker_uid != transport.pool_route.worker_uid
                    || transport.run_route.worker_uid != transport.bridge_route.worker_uid
                {
                    return Err(invalid("invalid managed attempt transport"));
                }
            }
            let mut ids = std::collections::BTreeSet::new();
            let mut paths = std::collections::BTreeSet::new();
            let mut digests = std::collections::BTreeSet::new();
            for reader in &managed.bridge_receipt_readers {
                reader.run_route.validate()?;
                reader.pool_route.validate()?;
                if !name(&reader.reader_id)
                    || !reader.executable.is_absolute()
                    || forbidden_interpreter(&reader.executable)
                    || reader.executable.components().any(|p| {
                        matches!(
                            p,
                            std::path::Component::ParentDir | std::path::Component::CurDir
                        )
                    })
                    || reader
                        .executable_sha256
                        .parse::<agent_run_domain::Sha256Digest>()
                        .is_err()
                    || reader
                        .run_route
                        .component_store_id
                        .parse::<agent_run_domain::StoreId>()
                        .is_err()
                    || reader.worker_uid != reader.run_route.worker_uid
                    || reader.worker_uid != reader.pool_route.worker_uid
                    || managed.pool_resident_executable.as_ref() == Some(&reader.executable)
                    || managed.pool_resident_sha256.as_ref() == Some(&reader.executable_sha256)
                    || managed.bridge_hook_sha256 == reader.executable_sha256
                    || !ids.insert(&reader.reader_id)
                    || !paths.insert(&reader.executable)
                    || !digests.insert(&reader.executable_sha256)
                {
                    return Err(invalid("invalid managed receipt reader"));
                }
            }
            let mut custody_ids = std::collections::BTreeSet::new();
            let mut custody_paths = std::collections::BTreeSet::new();
            let mut custody_digests = std::collections::BTreeSet::new();
            let mut scopes = std::collections::BTreeSet::new();
            let mut prefixes: Vec<(&str, usize)> = Vec::new();
            let mut literals: Vec<(&str, usize)> = Vec::new();
            for (owner, reader) in managed.bridge_custody_readers.iter().enumerate() {
                reader.run_route.validate()?;
                reader.bridge_route.validate()?;
                agent_run_domain::attempt_binding::validate_uuid(
                    &reader.bridge_route.component_store_id,
                )?;
                if !name(&reader.reader_id)
                    || !reader.executable.is_absolute()
                    || forbidden_interpreter(&reader.executable)
                    || reader.executable.components().any(|p| {
                        matches!(
                            p,
                            std::path::Component::ParentDir | std::path::Component::CurDir
                        )
                    })
                    || reader
                        .executable_sha256
                        .parse::<agent_run_domain::Sha256Digest>()
                        .is_err()
                    || reader
                        .run_route
                        .component_store_id
                        .parse::<agent_run_domain::StoreId>()
                        .is_err()
                    || reader.worker_uid != reader.run_route.worker_uid
                    || reader.worker_uid != reader.bridge_route.worker_uid
                    || managed.pool_resident_executable.as_ref() == Some(&reader.executable)
                    || managed.pool_resident_sha256.as_ref() == Some(&reader.executable_sha256)
                    || managed.bridge_hook_sha256 == reader.executable_sha256
                    || !custody_ids.insert(&reader.reader_id)
                    || !custody_paths.insert(&reader.executable)
                    || !custody_digests.insert(&reader.executable_sha256)
                    || (reader.producer_scopes.is_empty()
                        && reader.producer_scope_prefixes.is_empty())
                    || reader
                        .producer_scopes
                        .len()
                        .saturating_add(reader.producer_scope_prefixes.len())
                        > 128
                    || reader.producer_scopes.iter().any(|scope| {
                        agent_run_domain::attempt_binding::validate_id(scope).is_err()
                            || !scopes.insert(scope)
                    })
                    || reader
                        .producer_scope_prefixes
                        .iter()
                        .any(|prefix| !valid_scope_prefix(prefix))
                    || managed.bridge_receipt_readers.iter().any(|receipt| {
                        (receipt.executable == reader.executable)
                            != (receipt.executable_sha256 == reader.executable_sha256)
                    })
                {
                    return Err(invalid("invalid managed custody reader"));
                }
                literals.extend(
                    reader
                        .producer_scopes
                        .iter()
                        .map(|scope| (scope.as_str(), owner)),
                );
                prefixes.extend(
                    reader
                        .producer_scope_prefixes
                        .iter()
                        .map(|prefix| (prefix.as_str(), owner)),
                );
            }
            for (index, (prefix, owner)) in prefixes.iter().enumerate() {
                if prefixes[..index]
                    .iter()
                    .any(|(other, _)| prefix.starts_with(*other) || other.starts_with(*prefix))
                    || literals.iter().any(|(scope, literal_owner)| {
                        literal_owner != owner && scope_below_prefix(scope, prefix)
                    })
                {
                    return Err(invalid("overlapping managed custody scopes"));
                }
            }
        }
        if self.services.len() > 32 {
            return Err(invalid("at most 32 managed services may be configured"));
        }
        for (id, service) in &self.services {
            if !crate::services::valid_id(id) {
                return Err(invalid("invalid managed service id"));
            }
            service.validate()?;
        }
        if self.schema_version != 2 {
            return Err(invalid("unsupported config schema_version"));
        }
        if !self.harnesses.is_empty() && self.providers.is_empty() {
            return Err(invalid(
                "v2 requires at least one provider when harnesses are declared",
            ));
        }
        // CodexBar is not a schema-2 source; its binary is migration input only.
        if self.capacity.legacy_codexbar_binary.is_some() {
            return Err(invalid(
                "capacity.codexbar_binary is retired in schema 2; remove it",
            ));
        }
        // MCP tool controls are schema-2 features that the shared schema-1
        // pass rejects outright, so their lists are validated here and the
        // controls are stripped from the shared view, then restored onto the
        // expanded declarations below.
        let controls: BTreeMap<String, (bool, Option<Vec<String>>)> = self
            .mcp
            .iter()
            .map(|(id, server)| (id.clone(), (server.global, server.allowed_tools.clone())))
            .collect();
        for (_, tools) in controls.values() {
            if let Some(tools) = tools {
                config::validate_allowed_tools("MCP allowed_tools", tools)?;
            }
        }
        let mut shared = Config {
            schema_version: 1,
            core: self.core.clone(),
            capacity: self.capacity.clone(),
            delivery: self.delivery.clone(),
            profiles: self.profiles.clone(),
            skills: self.skills.clone(),
            mcp: self
                .mcp
                .iter()
                .map(|(id, server)| {
                    let mut stripped = server.clone();
                    stripped.global = false;
                    stripped.allowed_tools = None;
                    (id.clone(), stripped)
                })
                .collect(),
            environments: self.environments.clone(),
            runtimes: BTreeMap::new(),
        };
        shared.validate(home)?;
        self.core = shared.core;
        self.capacity = shared.capacity;
        self.delivery = shared.delivery;
        self.profiles = shared.profiles;
        self.skills = shared.skills;
        self.mcp = shared.mcp;
        self.environments = shared.environments;
        for (id, (global, allowed_tools)) in controls {
            let server = self
                .mcp
                .get_mut(&id)
                .expect("schema-1 pass preserves MCP ids");
            server.global = global;
            server.allowed_tools = allowed_tools;
        }
        for (id, harness) in &mut self.harnesses {
            harness.binary = fs::expand(&harness.binary)?;
            harness.home = fs::expand(&harness.home)?;
            if !harness.binary.is_absolute() || !harness.home.is_absolute() {
                return Err(invalid("harness binary and home must be absolute"));
            }
            if harness.fast_mode && *id != HarnessId::Codex {
                return Err(invalid("harness fast_mode is supported only by codex"));
            }
            if let Some(otel) = &harness.otel {
                if *id != HarnessId::Codex {
                    return Err(invalid("harness otel is supported only by codex"));
                }
                otel.read_headers()?;
            }
            if harness.max_active_agents == Some(0) {
                return Err(invalid("harness max_active_agents must be positive"));
            }
            let adapter = match id {
                HarnessId::Codex => config::Adapter::Codex,
                HarnessId::ClaudeCode => config::Adapter::Claude,
                HarnessId::OpenCode => config::Adapter::OpenCode,
            };
            config::native_settings(adapter, &harness.native_settings)?;
            if harness.workspace_network
                && (*id != HarnessId::Codex || harness.workspace_roots.is_empty())
            {
                return Err(invalid("workspace_network requires codex workspace_roots"));
            }
            if !harness.workspace_roots.is_empty() && *id != HarnessId::Codex {
                return Err(invalid("workspace_roots requires codex"));
            }
            for root in &mut harness.workspace_roots {
                *root = fs::expand(root)?;
                if !root.is_absolute() {
                    return Err(invalid("workspace root must be absolute"));
                }
            }
            if harness
                .environment
                .as_ref()
                .is_some_and(|name| !self.environments.contains_key(name))
            {
                return Err(invalid("unknown harness environment"));
            }
            for hook in &harness.hooks {
                if hook.event.trim().is_empty()
                    || hook.command.is_empty()
                    || hook
                        .command
                        .iter()
                        .any(|arg| arg.is_empty() || arg.contains('\0'))
                {
                    return Err(invalid("invalid harness hook"));
                }
            }
            for plugin in &mut harness.plugins {
                *plugin = fs::expand(plugin)?;
                if !plugin.is_dir() {
                    return Err(invalid("plugin must be an existing directory"));
                }
            }
            for (plugin, assets) in &harness.plugin_snapshot_assets {
                if harness
                    .plugins
                    .iter()
                    .filter(|path| path.file_name().is_some_and(|name| name == plugin.as_str()))
                    .count()
                    != 1
                    || assets.is_empty()
                    || assets.iter().any(|asset| {
                        fs::relative(Path::new(asset)).is_err()
                            || asset.chars().any(|c| "*?[]{}".contains(c))
                    })
                    || assets
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        != assets.len()
                {
                    return Err(invalid("invalid harness plugin assets"));
                }
            }
            config::validate_plugin_options(
                *id == HarnessId::OpenCode,
                &harness.plugins,
                &harness.plugin_options,
            )?;
            if let Some(roots) = &mut harness.rust {
                roots.rustup_home = fs::expand(&roots.rustup_home)?;
                roots.cargo_bin = fs::expand(&roots.cargo_bin)?;
            }
        }
        for (id, provider) in &self.providers {
            for entry in &provider.worker_instructions {
                if entry.models.as_ref().is_some_and(|models| {
                    models.is_empty()
                        || models.iter().any(|model| {
                            !provider.models.iter().any(|offered| offered.id == *model)
                        })
                }) {
                    return Err(invalid(
                        "worker_instructions models must name models of the same provider",
                    ));
                }
            }
            if provider.worker_instructions_file.is_some()
                || !provider.worker_instructions.is_empty()
            {
                if provider
                    .worker_instructions_file
                    .iter()
                    .chain(provider.worker_instructions.iter().map(|entry| &entry.file))
                    .any(|path| !path.is_absolute() || !path.is_file())
                {
                    return Err(invalid(
                        "worker_instructions_file must be an absolute path to an existing regular file",
                    ));
                }
                if !matches!(
                    provider.harness,
                    HarnessId::ClaudeCode | HarnessId::OpenCode
                ) {
                    return Err(invalid(
                        "worker_instructions_file requires Claude Code or OpenCode",
                    ));
                }
            }
            if matches!(
                provider.limits_source,
                LimitsSource::Lua | LimitsSource::CodexAppserver
            ) {
                return Err(invalid(
                    "built-in quota collectors are retired; configure limits_source = exec and collector.command",
                ));
            }
            if !self.harnesses.contains_key(&provider.harness) {
                return Err(invalid("provider names an undeclared harness"));
            }
            if provider.models.iter().any(|model| {
                model
                    .params
                    .keys()
                    .chain(model.allowed_params.keys())
                    .any(|key| key != "effort")
            }) {
                return Err(invalid("unsupported model parameter"));
            }
            self.definition(id, provider).validate()?;
        }
        Ok(())
    }

    /// Resolves TOML-owned providers against explicit registered account
    /// records, rejecting missing, duplicate, or auth-incompatible bindings.
    pub fn resolve_catalog(&self, accounts: Vec<AccountRecord>) -> Result<ProviderCatalog> {
        ProviderCatalog::new(
            accounts,
            self.providers
                .iter()
                .map(|(id, provider)| self.definition(id, provider))
                .collect(),
        )
    }

    /// Returns a metadata-only digest and stable configured ids for this validated
    /// configuration. Environment, arguments, references and credentials are hashed
    /// but never emitted; historical verification uses the same raw-document rule.
    pub fn snapshot(&self) -> Result<Value> {
        Self::snapshot_document(&serde_json::to_value(self)?)
    }

    /// Summarizes a complete serialized configuration without decoding retired
    /// execution controls. `document` must have object-valued harness/provider maps;
    /// malformed shape returns ValidationError. Its original canonical bytes define
    /// the digest, preserving historical verification before in-memory projection.
    /// Emits only schema, digest and sorted ids, never stored settings or secrets.
    pub fn snapshot_document(document: &Value) -> Result<Value> {
        let harnesses = document
            .get("harnesses")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid("serialized harness configuration is malformed"))?;
        let providers = document
            .get("providers")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid("serialized provider configuration is malformed"))?;
        Ok(json!({
            "schema_version":2,
            "sha256":canonical::sha256_hex(document,true),
            "harnesses":harnesses.keys().collect::<Vec<_>>(),
            "providers":providers.keys().collect::<Vec<_>>(),
        }))
    }

    /// Builds one public provider definition without reading account state.
    fn definition(&self, id: &ProviderId, provider: &ProviderSettings) -> ProviderDefinition {
        ProviderDefinition {
            id: id.clone(),
            harness: provider.harness,
            connection: provider.connection.clone(),
            opencode_provider: provider.opencode_provider.clone(),
            auth_family: provider.auth_family.clone(),
            recommendations: provider.recommendations.clone(),
            priority_multiplier: provider.priority_multiplier,
            limits_source: provider.limits_source,
            collector: provider.collector.clone(),
            models: provider.models.clone(),
            bindings: provider.bindings.clone(),
            ordered_accounts: provider.ordered_accounts,
        }
    }
}

#[cfg(test)]
mod managed_peer_tests {
    use super::*;

    /// The opt-in survives v2 serialization and rejects unsafe root syntax.
    #[test]
    fn worker_temp_config_is_optional_and_validated() {
        let parse = |text: &str| ProviderConfig::parse(text, Path::new("/fixture"));
        let disabled = parse("schema_version = 2").unwrap();
        assert!(disabled.worker_temp.is_none());
        assert!(
            !serde_json::to_value(disabled)
                .unwrap()
                .as_object()
                .unwrap()
                .contains_key("worker_temp")
        );
        let config =
            "schema_version = 2\n[worker_temp]\nroot = '/scratch/run'\nharnesses = ['codex']";
        let enabled = parse(config).unwrap();
        let temp = enabled.worker_temp.unwrap();
        assert_eq!(temp.root, Path::new("/scratch/run"));
        assert!(temp.harnesses.contains(&HarnessId::Codex));
        assert!(temp.trusted_owners.is_empty());
        let trusted = format!("{config}\ntrusted_owners = ['pluto', 'agent-claude']");
        assert_eq!(
            parse(&trusted).unwrap().worker_temp.unwrap().trusted_owners,
            ["pluto", "agent-claude"]
        );
        assert!(parse(&trusted.replace("agent-claude", "invalid account")).is_err());
        let groups = format!("{trusted}\ntrusted_groups = ['projects', 1005]");
        assert_eq!(
            parse(&groups)
                .unwrap()
                .worker_temp
                .unwrap()
                .trusted_groups
                .len(),
            2
        );
        assert!(parse(&groups.replace("1005", "4294967295")).is_err());
        for root in ["/", "scratch/run", "/scratch/../run"] {
            assert!(parse(&config.replace("/scratch/run", root)).is_err());
        }
    }

    #[test]
    fn managed_pins_reject_shared_builds_interpreters_and_ambiguous_custody_scopes() {
        let config = format!(
            r#"schema_version=2
[managed_attempt_binding]
enabled=true
role_name='managed'
pool_server='pool'
pool_executable_sha256='{frontend}'
bridge_hook_sha256='{hook}'
host_id='host'
pool_resident_executable='/opt/pool-resident'
pool_resident_sha256='{resident}'
[managed_attempt_binding.transport]
run_route={{component_store_id='store_0123456789abcdef0123456789abcdef',route_id='run',worker_uid=1000}}
pool_route={{component_store_id='pool-store',route_id='pool',worker_uid=1000}}
bridge_route={{component_store_id='00000000-0000-4000-8000-000000000001',route_id='bridge',worker_uid=1000}}
producer='pool'
pool_socket='/opt/pool.sock'
bridge_socket='/opt/bridge.sock'
bridge_executable='/opt/bridge-daemon'
bridge_executable_sha256='{bridge}'
bridge_reader_credential_file='/opt/reader'
bridge_reader_credential_sha256='{credential}'
[[managed_attempt_binding.bridge_custody_readers]]
reader_id='custody'
worker_uid=1000
executable='/opt/bridge-daemon'
executable_sha256='{bridge}'
run_route={{component_store_id='store_0123456789abcdef0123456789abcdef',route_id='run',worker_uid=1000}}
bridge_route={{component_store_id='00000000-0000-4000-8000-000000000001',route_id='bridge',worker_uid=1000}}
producer_scopes=['scope']
"#,
            frontend = "a".repeat(64),
            hook = "c".repeat(64),
            resident = "b".repeat(64),
            bridge = "d".repeat(64),
            credential = "e".repeat(64)
        );
        let parse = |text: &str| ProviderConfig::parse(text, Path::new("/fixture"));
        assert!(parse(&config).is_ok());
        // The frontend and resident are separate process roles of one build.
        assert!(
            parse(&config.replace(
                &format!("pool_resident_sha256='{}'", "b".repeat(64)),
                &format!("pool_resident_sha256='{}'", "a".repeat(64)),
            ))
            .is_ok()
        );
        for invalid in [
            config.replacen(
                &format!("bridge_executable_sha256='{}'", "d".repeat(64)),
                &format!("bridge_executable_sha256='{}'", "c".repeat(64)),
                1,
            ),
            config.replacen(
                &format!("pool_resident_sha256='{}'", "b".repeat(64)),
                &format!("pool_resident_sha256='{}'", "c".repeat(64)),
                1,
            ),
            config.replace("/opt/bridge-daemon", "/usr/bin/python3"),
            config.replace("/opt/bridge-daemon", "/usr/bin/nodejs"),
            config.replace("/opt/bridge-daemon", "/usr/bin/pypy3"),
            config.replace(
                "producer_scopes=['scope']",
                "producer_scopes=['scope','scope']",
            ),
            config.replace(
                "producer_scopes=['scope']",
                "producer_scope_prefixes=['pool/store/pool']",
            ),
            config.replace(
                "producer_scopes=['scope']",
                "producer_scope_prefixes=['pool//pool/']",
            ),
            config.replace(
                "producer_scopes=['scope']",
                "producer_scope_prefixes=['pool/store/','pool/store/member/']",
            ),
        ] {
            assert!(parse(&invalid).is_err());
        }
        let with_prefix = config.replace(
            "producer_scopes=['scope']",
            "producer_scopes=['scope']\nproducer_scope_prefixes=['pool/store/pool/']",
        );
        let mut parsed = parse(&with_prefix).unwrap();
        let settings = parsed.managed_attempt_binding.as_ref().unwrap();
        let reader = &settings.bridge_custody_readers[0];
        for scope in [
            "scope",
            "pool/store/pool/member",
            "pool/store/pool/member/final-notice",
        ] {
            assert!(reader.authorizes_scope(scope), "{scope}");
        }
        for scope in [
            "pool/store/pool/",
            "pool/store/pool",
            "pool/store/poolish/member",
            "pool/store/pool//member",
            "pool/store/pool/member/",
        ] {
            assert!(!reader.authorizes_scope(scope), "{scope}");
        }
        assert!(
            parse(&config.replace(
                "producer_scopes=['scope']",
                "producer_scope_prefixes=['pool/store/pool/']"
            ))
            .is_ok()
        );
        let mut other = reader.clone();
        other.reader_id = "other".into();
        other.executable = "/opt/other-bridge".into();
        other.executable_sha256 = "f".repeat(64);
        other.producer_scopes = vec!["pool/store/pool/member".into()];
        other.producer_scope_prefixes.clear();
        parsed
            .managed_attempt_binding
            .as_mut()
            .unwrap()
            .bridge_custody_readers
            .push(other);
        assert!(parsed.validate(Path::new("/fixture")).is_err());
        let other = parsed
            .managed_attempt_binding
            .as_mut()
            .unwrap()
            .bridge_custody_readers
            .last_mut()
            .unwrap();
        other.producer_scopes.clear();
        other.producer_scope_prefixes = vec!["pool/store/pool/member/".into()];
        assert!(parsed.validate(Path::new("/fixture")).is_err());
        parsed
            .managed_attempt_binding
            .as_mut()
            .unwrap()
            .bridge_custody_readers
            .last_mut()
            .unwrap()
            .producer_scope_prefixes = vec!["pool/other/".into()];
        assert!(parsed.validate(Path::new("/fixture")).is_ok());
    }

    #[test]
    fn interpreter_aliases_recursive_copies_and_loader_preload_fail_closed() {
        for name in [
            "awk",
            "gawk",
            "expect",
            "Rscript",
            "julia",
            "erl",
            "escript",
            "ld.so",
            "ld-linux-x86-64.so.2",
        ] {
            assert!(
                forbidden_interpreter(&PathBuf::from("/fixture").join(name)),
                "{name}"
            );
        }
        let root = tempfile::tempdir().unwrap();
        let nested = root.path().join("versions/node/v1/bin");
        std::fs::create_dir_all(&nested).unwrap();
        let bytes = b"synthetic interpreter build";
        std::fs::write(nested.join("node"), bytes).unwrap();
        assert!(interpreter_in_roots(
            vec![(root.path().into(), 5)],
            &fs::sha256(bytes),
            bytes.len() as u64
        ));
        assert!(!interpreter_in_roots(
            vec![(root.path().into(), 5)],
            &"0".repeat(64),
            bytes.len() as u64
        ));
        let preload = root.path().join("ld.so.preload");
        assert!(preload_file_safe(&preload));
        std::fs::write(&preload, b" \n\t").unwrap();
        assert!(preload_file_safe(&preload));
        std::fs::write(&preload, b"/synthetic/library.so\n").unwrap();
        assert!(!preload_file_safe(&preload));
    }
    /// A data tree far beyond the entry cap, outside executable directories,
    /// must neither be walked nor refuse a legitimate peer; an installed
    /// interpreter under a `bin` directory is still recognised by its build.
    #[test]
    fn large_data_trees_do_not_refuse_a_legitimate_peer() {
        let root = tempfile::tempdir().unwrap();
        let deep = root.path().join("lib/a/b/c/d/e/f/data");
        std::fs::create_dir_all(&deep).unwrap();
        for index in 0..=SCAN_ENTRY_CAP + 10_000 {
            std::fs::File::create(deep.join(index.to_string())).unwrap();
        }
        let bin = root.path().join("toolchain/1.0/x64/bin");
        std::fs::create_dir_all(&bin).unwrap();
        let interpreter = b"synthetic interpreter build";
        std::fs::write(bin.join("python3"), interpreter).unwrap();
        let peer = b"legitimate peer executable";
        let roots = vec![(root.path().to_path_buf(), 5)];
        assert!(!interpreter_in_roots(
            roots.clone(),
            &fs::sha256(peer),
            peer.len() as u64
        ));
        assert!(interpreter_in_roots(
            roots,
            &fs::sha256(interpreter),
            interpreter.len() as u64
        ));
    }

    /// The scan fails closed when its own entry cap is exhausted.
    #[test]
    fn exhausted_scan_refuses() {
        let root = tempfile::tempdir().unwrap();
        for index in 0..20 {
            std::fs::File::create(root.path().join(index.to_string())).unwrap();
        }
        let roots = vec![(root.path().to_path_buf(), 0)];
        assert!(scan_interpreters(&roots, 20).is_some());
        assert!(scan_interpreters(&roots, 19).is_none());
    }

    /// The cached index is reused until a scanned directory changes.
    #[test]
    fn cached_scan_follows_directory_changes() {
        let root = tempfile::tempdir().unwrap();
        let roots = vec![(root.path().to_path_buf(), 5)];
        let first = cached_scan(&roots).unwrap();
        assert!(first.files.is_empty());
        assert!(std::sync::Arc::ptr_eq(
            &first,
            &cached_scan(&roots).unwrap()
        ));
        // Filesystem timestamps tick coarsely; let the root's mtime advance.
        std::thread::sleep(std::time::Duration::from_millis(50));
        let bin = root.path().join("tool/bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("node"), b"node build").unwrap();
        let second = cached_scan(&roots).unwrap();
        assert_eq!(second.files.len(), 1);
    }
}

#[cfg(test)]
mod stats_export_tests {
    use super::*;

    /// `[stats]` parses, stays off by default and omits itself when off.
    #[test]
    fn stats_section_is_optional_and_validated() {
        let home = tempfile::tempdir().unwrap();
        let base = "schema_version=2\n";
        let config = ProviderConfig::parse(base, home.path()).unwrap();
        assert!(config.stats.enabled_socket().is_none());
        assert!(
            serde_json::to_value(&config)
                .unwrap()
                .get("stats")
                .is_none()
        );
        let enabled = format!("{base}[stats]\nsocket='/run/agent-stats/read.sock'\nexport=true\n");
        let config = ProviderConfig::parse(&enabled, home.path()).unwrap();
        assert_eq!(
            config.stats.enabled_socket(),
            Some(Path::new("/run/agent-stats/read.sock"))
        );
        let idle = format!("{base}[stats]\nsocket='/run/agent-stats/read.sock'\n");
        let config = ProviderConfig::parse(&idle, home.path()).unwrap();
        assert!(config.stats.enabled_socket().is_none());
        for bad in [
            "[stats]\nexport=true\n",
            "[stats]\nsocket='relative.sock'\n",
        ] {
            assert!(ProviderConfig::parse(&format!("{base}{bad}"), home.path()).is_err());
        }
    }
}

#[cfg(test)]
mod worker_wait_tests {
    use super::*;

    /// `[worker_wait]` defaults to 120 s grace and a 2 h maximum, omits itself
    /// when default so snapshot digests stay stable, and rejects zero.
    #[test]
    fn worker_wait_section_is_optional_bounded_and_omitted_by_default() {
        let home = tempfile::tempdir().unwrap();
        let config = ProviderConfig::parse("schema_version=2\n", home.path()).unwrap();
        assert_eq!(config.worker_wait.grace_seconds, 120);
        assert_eq!(config.worker_wait.max_wait_seconds, 7200);
        assert!(
            serde_json::to_value(&config)
                .unwrap()
                .get("worker_wait")
                .is_none()
        );
        let tuned = ProviderConfig::parse(
            "schema_version=2\n[worker_wait]\ngrace_seconds=30\nmax_wait_seconds=600\n",
            home.path(),
        )
        .unwrap();
        assert_eq!(tuned.worker_wait.grace_seconds, 30);
        assert_eq!(tuned.worker_wait.max_wait_seconds, 600);
        assert!(
            serde_json::to_value(&tuned)
                .unwrap()
                .get("worker_wait")
                .is_some()
        );
        for bad in [
            "[worker_wait]\ngrace_seconds=0\n",
            "[worker_wait]\nmax_wait_seconds=0\n",
            "[worker_wait]\nmax_wait_seconds=604801\n",
            "[worker_wait]\nunknown=1\n",
        ] {
            assert!(
                ProviderConfig::parse(&format!("schema_version=2\n{bad}"), home.path()).is_err(),
                "{bad}"
            );
        }
    }
}

#[cfg(test)]
mod provider_error_early_stop_tests {
    use super::*;

    /// `core.provider_error_early_stop` defaults to 3, accepts 0..=100 and
    /// stays out of serialized documents while it is the default.
    #[test]
    fn early_stop_threshold_defaults_bounds_and_serialization() {
        let home = tempfile::tempdir().unwrap();
        let config = ProviderConfig::parse("schema_version=2\n", home.path()).unwrap();
        assert_eq!(config.core.provider_error_early_stop, 3);
        let serialized = serde_json::to_value(&config).unwrap();
        assert!(
            serialized["core"]
                .get("provider_error_early_stop")
                .is_none()
        );
        for (value, ok) in [(0, true), (7, true), (100, true), (101, false)] {
            let text = format!("schema_version=2\n[core]\nprovider_error_early_stop={value}\n");
            let parsed = ProviderConfig::parse(&text, home.path());
            assert_eq!(parsed.is_ok(), ok, "{value}");
            if let Ok(parsed) = parsed {
                assert_eq!(parsed.core.provider_error_early_stop, value);
            }
        }
    }
}

#[cfg(test)]
mod memory_brief_tests {
    use super::*;

    /// `[memory_brief]` is on by default with an 1800-byte budget, the
    /// installed binary and a 2 s bound; it stays out of snapshots at the
    /// defaults and rejects unbounded or relative values.
    #[test]
    fn memory_brief_section_defaults_bounds_and_omission() {
        let home = tempfile::tempdir().unwrap();
        let config = ProviderConfig::parse("schema_version=2\n", home.path()).unwrap();
        let default = MemoryBrief {
            delivery: BriefDelivery::Bridge,
            ..MemoryBrief::default()
        };
        assert_eq!(*config.memory_brief, default);
        assert!(config.memory_brief.enabled);
        assert_eq!(config.memory_brief.budget_bytes, 1800);
        assert_eq!(config.memory_brief.timeout_ms, 2000);
        assert_eq!(
            config.memory_brief.binary,
            PathBuf::from("/usr/local/bin/agent-memory")
        );
        // A stored launch identity omits the key at the value it had before.
        assert!(
            serde_json::to_value(MemoryBrief::default())
                .unwrap()
                .get("delivery")
                .is_none()
        );
        let tuned = ProviderConfig::parse(
            "schema_version=2\n[memory_brief]\nenabled=false\nbudget_bytes=900\nbinary=\"/opt/brief\"\ntimeout_ms=500\n",
            home.path(),
        )
        .unwrap();
        assert!(!tuned.memory_brief.enabled);
        assert_eq!(tuned.memory_brief.budget_bytes, 900);
        assert_eq!(tuned.memory_brief.timeout_ms, 500);
        assert_eq!(
            serde_json::to_value(&tuned).unwrap()["memory_brief"]["enabled"],
            false
        );
        // The unused settings of the removed `run` delivery still load.
        let unused = "schema_version=2\n[memory_brief]\nbudget_bytes=0\ntimeout_ms=0\nbinary=\"agent-memory\"\n";
        ProviderConfig::parse(unused, home.path()).unwrap();
        let unknown = "schema_version=2\n[memory_brief]\nunknown=1\n";
        assert!(ProviderConfig::parse(unknown, home.path()).is_err());
    }

    /// Bridge is what absent keys mean on a Bridge host, and the removed
    /// `direct` and `run` values are refused by name.
    #[test]
    fn removed_direct_and_run_values_are_refused_and_bridge_is_the_default() {
        let home = tempfile::tempdir().unwrap();
        let bridge = "[delivery.bridge]\nregistration_socket='/b/r'\ncore_socket='/b/c'\ntoken_file='/b/t'\nhost_id='local'\ncodex_store='codex-main'\n";
        let token = "observation_token_file='/b/o'\n";
        let load = |rest: &str| {
            ProviderConfig::parse(&format!("schema_version=2\n{bridge}{rest}"), home.path())
        };
        let input = |rest: &str| load(rest).unwrap().delivery.bridge.unwrap().worker_input;
        assert_eq!(input(token), WorkerInput::Bridge);
        assert_eq!(
            input(&format!(
                "{token}worker_input='bridge'\n[memory_brief]\ndelivery='bridge'\npull_generation=1\n"
            )),
            WorkerInput::Bridge
        );
        // Without the token Bridge cannot take input; a launch is refused then.
        assert_eq!(input(""), WorkerInput::Direct);
        for (rest, names) in [
            (
                "worker_input='direct'\n",
                "worker_input = \"direct\" was removed",
            ),
            (
                "[memory_brief]\ndelivery='run'\n",
                "delivery = \"run\" was removed",
            ),
            (
                "[memory_brief]\nenabled=false\ndelivery='run'\n",
                "delivery = \"run\" was removed",
            ),
            (
                "[memory_brief]\ndelivery='bridge'\n",
                "needs pull_generation",
            ),
        ] {
            let error = load(&format!("{token}{rest}")).unwrap_err().to_string();
            assert!(error.contains(names), "{rest}: {error}");
        }
    }

    /// Parses `[memory_brief]` values next to one Codex harness whose hooks
    /// are `hooks` (TOML array contents).
    fn with_hooks(brief: &str, hooks: &str) -> Result<ProviderConfig> {
        let home = tempfile::tempdir().unwrap();
        ProviderConfig::parse(
            &format!(
                "schema_version=2\n[memory_brief]\n{brief}\n[harnesses.codex]\nbinary=\"/bin/true\"\nhome=\"{}/codex\"\nhooks=[{hooks}]\n[providers.main]\nharness=\"codex\"\nconnection={{kind=\"native\"}}\nauth_family=\"openai\"\nlimits_source=\"none\"\n[[providers.main.models]]\nid=\"gpt\"\n[[providers.main.bindings]]\nlabel=\"a\"\naccount=\"acct-a\"\n",
                home.path().display()
            ),
            home.path(),
        )
    }

    /// A generation needs exactly one plain, unmatched `SessionStart` Bridge
    /// hook, and Bridge delivery needs a generation.
    #[test]
    fn pull_generation_requires_one_plain_session_start_bridge_hook() {
        let plain = r#"{event="SessionStart",command=["/opt/bridge-hook","/run/b.sock","codex"]}"#;
        let error = with_hooks("delivery=\"bridge\"", plain).unwrap_err();
        assert!(error.to_string().contains("needs pull_generation"));
        assert!(with_hooks("delivery=\"memory\"\npull_generation=8", plain).is_err());
        assert!(with_hooks("pull_generation=-1", plain).is_err());
        assert!(with_hooks("pull_generation=7", plain).is_ok());
        for hooks in [
            String::new(),
            format!("{plain},{plain}"),
            plain.replace("SessionStart", "UserPromptSubmit"),
            plain.replace("\"codex\"", "\"claude-code\""),
            plain.replace("/opt/bridge-hook", "bridge-hook"),
            plain.replace("/opt/bridge-hook", "/opt/other"),
            plain.replace("\"codex\"]", "\"codex\",\"--pull-gen\",\"7\"]"),
            plain.replace("]}", "],matcher=\"startup\"}"),
        ] {
            for brief in [
                "pull_generation=7",
                "delivery=\"bridge\"\npull_generation=8",
            ] {
                let error = with_hooks(brief, &hooks).unwrap_err();
                assert!(
                    error.to_string().contains("exactly one SessionStart hook"),
                    "{hooks}: {error}"
                );
            }
        }
    }
}
