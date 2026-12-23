use crate::{auth, redact::is_secret_name};
use agent_run_config::{
    config::{Adapter, Auth, Config, Runtime},
    profiles::Profile,
    role_plan::ResolvedSkill,
};
use agent_run_domain::{Error, Result, domain::StartRequest, error::invalid};
use agent_run_platform::{
    fs::{self, Dir, Flush},
    snapshot_tree,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};
const CREDENTIAL_CARRIERS: &[&str] = &[
    "AWS_PROFILE",
    "AWS_CONFIG_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AZURE_CONFIG_DIR",
    "BOTO_CONFIG",
    "BUNDLE_USER_CONFIG",
    "CLOUDSDK_CONFIG",
    "DOCKER_CONFIG",
    "GH_CONFIG_DIR",
    "GIT_ASKPASS",
    "GIT_CONFIG_GLOBAL",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GNUPGHOME",
    "KRB5CCNAME",
    "KUBECONFIG",
    "NETRC",
    "NPM_CONFIG_USERCONFIG",
    "PIP_CONFIG_FILE",
    "PGPASSFILE",
    "SSH_ASKPASS",
    "SSH_AUTH_SOCK",
    "TF_CLI_CONFIG_FILE",
];

/// Applies Python's host-environment deny-list before adapter-owned overrides.
///
/// Ordinary host variables survive. Credential-shaped names and known
/// credential carriers are omitted unless `allowed_secret_names` explicitly
/// names them. Existing host Rust toolchain directories are retained when the
/// corresponding variable is absent, so replacing `HOME` does not hide them.
pub fn inherited_environment(
    host: &BTreeMap<String, String>,
    allowed_secret_names: &BTreeSet<String>,
) -> BTreeMap<String, String> {
    let mut environment: BTreeMap<_, _> = host
        .iter()
        .filter(|(name, _)| {
            allowed_secret_names.contains(*name)
                || (!CREDENTIAL_CARRIERS.contains(&name.as_str()) && !is_secret_name(name))
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    if let Some(home) = host.get("HOME") {
        for (name, directory) in [("RUSTUP_HOME", ".rustup"), ("CARGO_HOME", ".cargo")] {
            let candidate = Path::new(home).join(directory);
            if !environment.contains_key(name) && candidate.is_dir() {
                environment.insert(name.into(), candidate.to_string_lossy().into_owned());
            }
        }
    }
    environment
}

/// Applies runtime-owned values after host inheritance so they always win.
pub fn apply_environment_overrides(
    environment: &mut BTreeMap<String, String>,
    overrides: BTreeMap<String, String>,
) {
    environment.extend(overrides);
}
/// Launch-time paths derived while materializing one generated home.
///
/// The durable proof is the Python-v1 runtime index; this value deliberately
/// remains process-local because plugin launch paths are not snapshot metadata.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub plugin_paths: Vec<PathBuf>,
    pub plugin_roots: BTreeMap<String, PathBuf>,
}
/// Builds one Python-v1 managed runtime home before its manifest/index freeze.
///
/// Files, JSON and trees are one batch at the level [`Dir::batch_flush`]
/// selects: on Linux they are written unflushed and only
/// [`Publisher::finish`] makes them durable. A home whose publisher was
/// dropped, failed or crashed before that may hold any part of them and has no
/// digest to be sealed under.
pub struct Publisher {
    pub root: PathBuf,
    dir: Dir,
    /// Level of every batched mutation, chosen once before the first of them.
    flush: Flush,
    pub snapshot: Snapshot,
    total: usize,
    files: BTreeMap<String, String>,
    links: BTreeMap<String, String>,
}
impl Publisher {
    pub fn new(root: &Path) -> Result<Self> {
        fs::private_dir(root)?;
        let dir = Dir::open(root)?;
        Ok(Self {
            root: root.into(),
            flush: dir.batch_flush(),
            dir,
            snapshot: Snapshot::default(),
            total: 0,
            files: BTreeMap::new(),
            links: BTreeMap::new(),
        })
    }
    /// Writes one managed file and records it for the runtime index; durable
    /// only once [`Publisher::finish`] returns.
    pub fn file(&mut self, path: &str, bytes: &[u8], mode: u32) -> Result<()> {
        self.total += bytes.len();
        if self.total > 256 * 1024 * 1024 {
            return Err(invalid("generated assets exceed 256 MiB"));
        }
        self.dir
            .write_flushed(Path::new(path), bytes, mode, self.flush)?;
        self.files.insert(path.into(), fs::sha256(bytes));
        Ok(())
    }
    pub fn json(&mut self, path: &str, value: &Value) -> Result<()> {
        let mut data = serde_json::to_vec_pretty(value)?;
        data.push(b'\n');
        self.file(path, &data, 0o600)
    }
    /// Replaces the credential link at `path` with one to `target`'s real
    /// file. Durable on return, because an existing home is relinked without
    /// [`Publisher::finish`].
    pub fn link(&mut self, path: &str, target: &Path) -> Result<()> {
        let real = target
            .canonicalize()
            .map_err(|_| invalid("credential source does not exist"))?;
        if !real.is_file() {
            return Err(invalid("credential source must be a regular file"));
        }
        if let Ok(metadata) = std::fs::symlink_metadata(self.root.join(path)) {
            if metadata.file_type().is_symlink() || metadata.is_file() {
                self.dir.remove(Path::new(path))?;
            } else {
                return Err(invalid("credential bridge target must not be a directory"));
            }
        }
        self.dir.symlink(&real, Path::new(path))?;
        self.links
            .insert(path.into(), real.to_string_lossy().into_owned());
        Ok(())
    }
    /// Publishes `source` (or only its `selected` entries) below `prefix` as one
    /// managed snapshot and returns the identity of the exact bytes captured.
    ///
    /// The returned [`snapshot_tree::TreeSnapshot::content_revision`] describes
    /// the published copy, not a later re-read of `source`, so callers can
    /// compare it with an admitted provenance revision without a gap. The copy
    /// is durable only once [`Publisher::finish`] returns.
    pub fn tree(
        &mut self,
        source: &Path,
        prefix: &str,
        selected: Option<&[String]>,
    ) -> Result<snapshot_tree::TreeSnapshot> {
        snapshot_tree::snapshot_managed_tree_flushed(
            &self.root,
            Path::new(prefix),
            source,
            selected,
            self.flush,
        )
    }
    /// Bind adapter-owned files and links into the Python-v1 runtime index and
    /// make the whole home durable.
    ///
    /// The digest a caller seals the home under is returned only after the
    /// barrier that persists the index and everything it describes, so an
    /// identity can never name a home that a power loss may still take apart.
    pub fn finish(self) -> Result<(Snapshot, String)> {
        let revision = agent_run_domain::canonical::sha256_hex(
            &json!({"files": self.files, "links": self.links}),
            true,
        );
        let digest = snapshot_tree::finalize_runtime_snapshots_flushed(
            &self.root,
            &revision,
            &self.files.into_keys().collect::<Vec<_>>(),
            &self.links.into_iter().collect::<Vec<_>>(),
            self.flush,
        )?;
        self.dir.barrier_tree(self.flush)?;
        Ok((self.snapshot, digest))
    }
}
pub fn verify(root: &Path, expected: &str) -> Result<Snapshot> {
    let revision = index_revision(root)?;
    let inspection = snapshot_tree::inspect_runtime_snapshots(root, &revision, expected)
        .map_err(|_| Error::Integrity("runtime snapshot index was modified".into()))?;
    if !inspection.verified {
        return Err(Error::Integrity(
            "generated runtime snapshot was modified".into(),
        ));
    }
    Ok(Snapshot::default())
}

/// Reads and returns one sealed home's runtime-index `materialize_revision`.
///
/// The revision is parsed no-follow from the exact index bytes; a missing,
/// unreadable, or malformed index fails with an integrity error before any
/// verification starts.
fn index_revision(root: &Path) -> Result<String> {
    let dir = Dir::open(root)?;
    let raw = dir.read(Path::new(snapshot_tree::RUNTIME_SNAPSHOT_INDEX), 64 * 1024)?;
    serde_json::from_slice::<Value>(&raw)
        .ok()
        .and_then(|document| {
            document
                .get("materialize_revision")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .ok_or_else(|| Error::Integrity("runtime snapshot index is malformed".into()))
}

/// Verifies one sealed home whose indexed managed trees may live in a shared
/// store, returning the same launch-path snapshot shape as [`verify`].
///
/// Behavior is identical to [`verify`] — the exact original index bytes,
/// revision, flat files, and credential links keep their original checks —
/// except that each root present in `shared_roots` is accepted as one exact
/// whole-tree symlink into `shared_store_root` and verified through the
/// shared store's bounded physical verifier instead of a private directory
/// copy. The caller remains the trusted registry authority: it supplies the
/// canonical store root and the root-to-`SharedTreeRef` mapping bound when
/// the tree was imported, and it remains responsible for the home, index,
/// and registry binding. Roots absent from the mapping still require their
/// original private directories.
pub fn verify_with_shared(
    root: &Path,
    expected: &str,
    shared_store_root: &Path,
    shared_roots: &BTreeMap<String, agent_run_platform::shared_assets::SharedTreeRef>,
) -> Result<Snapshot> {
    let revision = index_revision(root)?;
    let inspection = snapshot_tree::inspect_runtime_snapshots_with_shared(
        root,
        &revision,
        expected,
        shared_store_root,
        shared_roots,
    )
    .map_err(|_| Error::Integrity("runtime snapshot index was modified".into()))?;
    if !inspection.verified {
        return Err(Error::Integrity(
            "generated runtime snapshot was modified".into(),
        ));
    }
    Ok(Snapshot::default())
}
pub fn shell_quote(s: &str) -> String {
    if !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_@%+=:,./-".contains(&c))
    {
        s.into()
    } else {
        format!("'{}'", s.replace('\'', "'\"'\"'"))
    }
}
pub fn shell_command(args: &[String]) -> String {
    args.iter()
        .map(|s| shell_quote(s))
        .collect::<Vec<_>>()
        .join(" ")
}
pub fn account_home(app_home: &Path, kind: Adapter, label: &str) -> PathBuf {
    app_home.join("accounts").join(kind.name()).join(label)
}

/// Returns the single `CLAUDE_CONFIG_DIR` of one labelled Claude login.
///
/// This is the one authority shared by `auth login`, run/provider
/// materialization, and quota credential resolution. The canonical directory
/// is `<app_home>/accounts/claude/<label>/claude-config`. Logins created by
/// earlier releases live at `<runtime_home>@<label>/claude-config` (the
/// runtime home's final component suffixed with `@<label>`) and stay usable in
/// place without re-login or copying: when only that legacy directory exists
/// it is returned. When neither exists the canonical directory is returned
/// (it is not created here). When both exist and are not the same directory,
/// ownership is ambiguous and a validation error is returned instead of
/// silently choosing one; there is never a fallback to the default login.
pub fn claude_account_config(app_home: &Path, runtime_home: &Path, label: &str) -> Result<PathBuf> {
    let canonical = account_home(app_home, Adapter::Claude, label).join("claude-config");
    let name = runtime_home
        .file_name()
        .ok_or_else(|| invalid("Claude runtime home has no final path component"))?
        .to_string_lossy()
        .into_owned();
    let legacy = runtime_home
        .with_file_name(format!("{name}@{label}"))
        .join("claude-config");
    match (canonical.is_dir(), legacy.is_dir()) {
        (true, true) if canonical.canonicalize().ok() != legacy.canonicalize().ok() => Err(
            invalid("labelled Claude login exists in both account homes; remove one"),
        ),
        (false, true) => Ok(legacy),
        _ => Ok(canonical),
    }
}
pub fn environment(
    config: &Config,
    runtime: &Runtime,
    profile: &Profile,
    home: &Path,
    account: Option<&str>,
    app_home: &Path,
) -> Result<BTreeMap<String, String>> {
    let host: BTreeMap<_, _> = std::env::vars().collect();
    environment_with_host(config, runtime, profile, home, account, app_home, &host)
}

/// Resolves one adapter environment from an explicitly supplied host snapshot.
///
/// The production wrapper supplies the process environment; tests and callers
/// that already captured a host snapshot can use this deterministic variant.
pub fn environment_with_host(
    config: &Config,
    runtime: &Runtime,
    profile: &Profile,
    home: &Path,
    account: Option<&str>,
    app_home: &Path,
    host: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let kind = runtime.kind()?;
    // A relative executable would put its own resolution at the mercy of the
    // child's working directory, so Python refuses it before building any
    // environment (`build_environment`, adapters/codex/environment.py:108-110).
    if !runtime.binary.is_absolute() {
        return Err(invalid("runtime binary must be an absolute path"));
    }
    let mut names = BTreeSet::new();
    if let Some(Auth::Environment { names: declared }) = &runtime.auth {
        names.extend(declared.iter().cloned());
    }
    for name in &profile.mcp {
        names.extend(config.mcp[name].env_from.iter().cloned());
    }
    let mut env = inherited_environment(host, &names);
    let host_home = host
        .get("HOME")
        .cloned()
        .ok_or_else(|| invalid("HOME is unavailable"))?;
    env.insert(
        "HOME".into(),
        if kind == Adapter::Claude && account.is_none() {
            host_home
        } else {
            home.to_string_lossy().into_owned()
        },
    );
    if kind == Adapter::Codex {
        env.insert("CODEX_HOME".into(), home.to_string_lossy().into_owned());
    }
    if kind == Adapter::Claude
        && let Some(a) = account
    {
        env.insert(
            "CLAUDE_CONFIG_DIR".into(),
            claude_account_config(app_home, &runtime.home, a)?
                .to_string_lossy()
                .into_owned(),
        );
    }
    let mut paths = Vec::new();
    let mut overrides = BTreeMap::new();
    if let Some(e) = runtime
        .environment
        .as_ref()
        .and_then(|n| config.environments.get(n))
    {
        paths.extend(e.path.iter().map(|p| p.to_string_lossy().into_owned()));
        for (k, v) in &e.variables {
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
                    .any(|s| k.contains(s))
            {
                return Err(invalid(
                    "developer environment must not override private homes or embed credentials",
                ));
            }
            overrides.insert(k.clone(), v.clone());
        }
    }
    apply_environment_overrides(&mut env, overrides);
    if let Some(r) = runtime.rust.as_ref().or_else(|| {
        runtime
            .environment
            .as_ref()
            .and_then(|n| config.environments.get(n))
            .and_then(|e| e.rust.as_ref())
    }) {
        env.insert(
            "RUSTUP_HOME".into(),
            r.rustup_home.to_string_lossy().into_owned(),
        );
        env.insert(
            "CARGO_HOME".into(),
            home.join(".cargo").to_string_lossy().into_owned(),
        );
        paths.push(r.cargo_bin.to_string_lossy().into_owned());
    }
    // Python's shared child environment keeps the inherited PATH exactly as
    // the host supplied it (`build_environment`,
    // adapters/codex/environment.py:94-115). The configured binary's own
    // directory is never prefixed, an absent PATH is never invented, and no
    // empty entry -- which POSIX resolves as the working directory -- is
    // ever appended.
    paths.retain(|entry| !entry.is_empty());
    let prefix = paths.join(":");
    if !prefix.is_empty() {
        let value = match env.get("PATH") {
            Some(host) if !host.is_empty() => format!("{prefix}:{host}"),
            _ => prefix,
        };
        env.insert("PATH".into(), value);
    }
    if let Some(e) = runtime
        .environment
        .as_ref()
        .and_then(|n| config.environments.get(n))
        && !e.denied_commands.is_empty()
    {
        let directory = "command-refusals";
        // An absent or empty inherited PATH must not become an empty entry.
        let policy = home.join(directory).display().to_string();
        let value = match env.get("PATH") {
            Some(host) if !host.is_empty() => format!("{policy}:{host}"),
            _ => policy,
        };
        env.insert("PATH".into(), value);
    }
    let mut mcp_names = Vec::new();
    for name in &profile.mcp {
        mcp_names.extend(config.mcp[name].env_from.clone());
    }
    for name in mcp_names {
        if [
            "HOME",
            "PATH",
            "CODEX_HOME",
            "CLAUDE_CONFIG_DIR",
            "AGENT_RUN_HOME",
            "RUSTUP_HOME",
            "CARGO_HOME",
        ]
        .contains(&name.as_str())
        {
            return Err(invalid(
                "auth/MCP environment forwarding cannot override managed environment controls",
            ));
        }
        let value = host.get(&name).cloned().ok_or_else(|| {
            invalid("declared authentication/MCP environment variable is missing")
        })?;
        if value.is_empty() {
            return Err(invalid(
                "declared authentication/MCP environment variable is empty",
            ));
        }
        env.insert(name, value);
    }
    match kind {
        Adapter::Glm => {
            env.extend(auth::glm_environment(host)?);
        }
        Adapter::Claude => {
            if let Some(Auth::Environment { names }) = &runtime.auth {
                for name in names {
                    if let Some(value) = host.get(name).filter(|value| !value.is_empty()) {
                        env.insert(name.clone(), value.clone());
                    }
                }
            }
        }
        _ => {
            if let Some(Auth::Environment { names }) = &runtime.auth {
                for name in names {
                    let value = host.get(name).cloned().ok_or_else(|| {
                        invalid("declared authentication/MCP environment variable is missing")
                    })?;
                    if value.is_empty() {
                        return Err(invalid(
                            "declared authentication/MCP environment variable is empty",
                        ));
                    }
                    env.insert(name.clone(), value);
                }
            }
        }
    }
    Ok(env)
}
/// Publishes one isolated adapter home for a validated request and role.
///
/// The generated files contain only configured capability grants, copied
/// skills/plugins, and an optional credential link. Codex homes receive owned
/// Projects, MCP, hook, command-policy, and native-setting configuration;
/// malformed inputs or unsafe sources fail before a launch plan is returned.
pub fn materialize(
    config: &Config,
    runtime: &Runtime,
    request: &StartRequest,
    profile: &Profile,
    home: &Path,
    app_home: &Path,
) -> Result<(Snapshot, String)> {
    materialize_with_provider(
        config, runtime, request, profile, home, app_home, None, None, None, None,
    )
}

/// Provider inputs shared by native asset rendering and the launch seal.
struct ProviderAssets<'a> {
    definition: &'a agent_run_domain::ProviderDefinition,
    native_model: &'a str,
    config_sha256: &'a str,
    opencode: Option<&'a super::provider::OpenCodeProviderSeal>,
    worker_instructions: Option<&'a str>,
    /// Rendered memory-brief hook a restricted home keeps (see
    /// [`super::provider::pull_hook`]).
    pull_hook: Option<&'a agent_run_config::config::Hook>,
}

/// Seals provider-specific native settings (including optional Codex telemetry) and launch metadata into
/// the same verified runtime index as skills, MCP, hooks, and permissions.
///
/// `admitted_skills` are the frozen role's skill identities and content
/// revisions. Every declared skill must appear there and its captured bytes
/// must hash to that revision, otherwise materialization fails before the
/// index is sealed.
// Each argument is an independent, already-validated input of the one seal.
#[allow(clippy::too_many_arguments)]
pub(crate) fn materialize_provider(
    config: &Config,
    runtime: &Runtime,
    request: &StartRequest,
    profile: &Profile,
    home: &Path,
    app_home: &Path,
    provider: &agent_run_domain::ProviderDefinition,
    native_model: &str,
    config_sha256: &str,
    opencode: Option<&super::provider::OpenCodeProviderSeal>,
    worker_instructions: Option<&str>,
    admitted_skills: &[ResolvedSkill],
    managed: Option<&super::managed_role::Selection>,
    pull_hook: Option<&agent_run_config::config::Hook>,
    codex_otel: Option<&agent_run_config::provider_config::CodexOtel>,
) -> Result<(Snapshot, String)> {
    materialize_with_provider(
        config,
        runtime,
        request,
        profile,
        home,
        app_home,
        Some(ProviderAssets {
            definition: provider,
            native_model,
            config_sha256,
            opencode,
            worker_instructions,
            pull_hook,
        }),
        Some(admitted_skills),
        managed,
        codex_otel,
    )
}

/// Resolves one operator-selected catalog directory, including an external directory alias.
/// Catalog must be absolute and the skill path must contain only normal relative components;
/// broken, cyclic, missing or non-directory sources are rejected without exposing target paths.
/// Only the declared source root is resolved: snapshot traversal still rejects links or special
/// files inside the skill, and the original catalog/target grants are never added to the agent.
fn catalog_skill_source(catalog: &Path, skill: &str) -> Result<PathBuf> {
    let relative = Path::new(skill);
    if !catalog.is_absolute()
        || relative.as_os_str().is_empty()
        || !relative
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
    {
        return Err(invalid("declared skill must have a relative catalog path"));
    }
    let source = std::fs::canonicalize(catalog.join(relative))
        .map_err(|_| invalid("declared skill directory is unavailable"))?;
    if !source.is_dir() {
        return Err(invalid("declared skill source must be a directory"));
    }
    Ok(source)
}

/// Read one bounded first-party component through a no-follow descriptor.
/// Source must be canonical, owner/root-owned and not group/other-writable;
/// identity and modification timestamps must remain unchanged while reading.
/// No source path or bytes are included in validation diagnostics.
fn bridge_component_bytes(path: &Path, owner: u32, limit: usize) -> Result<Vec<u8>> {
    use std::{io::Read, os::unix::fs::MetadataExt};
    if !path.is_absolute() || path.canonicalize()?.as_path() != path {
        return Err(invalid("OpenCode Bridge asset path must be canonical"));
    }
    let parent = path
        .parent()
        .ok_or_else(|| invalid("OpenCode Bridge asset parent missing"))?;
    let name = path
        .file_name()
        .ok_or_else(|| invalid("OpenCode Bridge asset name missing"))?;
    let file = Dir::open(parent)?.open_file(Path::new(name))?;
    let before = file.metadata()?;
    if !before.is_file()
        || ![owner, 0].contains(&before.uid())
        || before.mode() & 0o022 != 0
        || before.len() > limit as u64
    {
        return Err(invalid(
            "OpenCode Bridge asset protection or size is invalid",
        ));
    }
    let fingerprint = |metadata: &std::fs::Metadata| {
        (
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            metadata.uid(),
            metadata.mode(),
            metadata.mtime(),
            metadata.mtime_nsec(),
            metadata.ctime(),
            metadata.ctime_nsec(),
        )
    };
    let mut bytes = Vec::new();
    (&file).take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit || fingerprint(&before) != fingerprint(&file.metadata()?) {
        return Err(invalid("OpenCode Bridge asset changed while reading"));
    }
    Ok(bytes)
}

/// Seal exactly the first-party native-context v2 package and credential-free hook
/// executable into the existing runtime snapshot. Arbitrary runtime plugins,
/// package install scripts/dependencies and mutable external launch paths are
/// never enabled by this projection.
fn seal_opencode_bridge(
    publisher: &mut Publisher,
    component: &agent_run_config::config::OpenCodeBridgePlugin,
) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let owner = std::fs::metadata(&publisher.root)?.uid();
    let manifest = bridge_component_bytes(&component.package.join("package.json"), owner, 65536)?;
    let parsed: Value = serde_json::from_slice(&manifest)
        .map_err(|_| invalid("OpenCode Bridge manifest is malformed"))?;
    if parsed["name"] != "@agent-bridge/opencode"
        || parsed["main"] != "index.js"
        || parsed["type"] != "module"
        || parsed.pointer("/agentBridge/protocol") != Some(&json!(2))
        || parsed.pointer("/agentBridge/mode") != Some(&json!("native-context"))
        || ["dependencies", "scripts"].iter().any(|name| {
            parsed
                .get(*name)
                .is_some_and(|value| !value.as_object().is_some_and(|object| object.is_empty()))
        })
    {
        return Err(invalid(
            "OpenCode Bridge native-context v2 package contract is invalid",
        ));
    }
    let source = bridge_component_bytes(&component.package.join("index.js"), owner, 1024 * 1024)?;
    let hook = bridge_component_bytes(&component.hook_command, owner, 64 * 1024 * 1024)?;
    publisher.file("bridge-opencode/plugin/package.json", &manifest, 0o400)?;
    publisher.file("bridge-opencode/plugin/index.js", &source, 0o400)?;
    publisher.file("bridge-opencode/bridge-hook", &hook, 0o500)?;
    Ok(())
}

/// Publishes a new v1/v2 home with frozen local assets and private native state.
///
/// Codex homes disable remote catalog discovery and forward resolved Rust roots
/// to user MCP servers; the optional provider branch seals connection settings.
/// Existing homes are verified separately and never regenerated during resume.
///
/// With `admitted_skills` (provider launches) each declared skill's effective
/// source, whether a catalog directory or a configured plugin that ships the
/// name, must still hold the revision recorded when the role was admitted. A
/// copied skill is compared with the revision of the bytes actually published,
/// so a content change or retargeted catalog link between admission and capture
/// is refused rather than silently sealed under stale provenance. A
/// Claude/GLM plugin skill stays in its plugin directory, so it is checked once
/// at this capture and is not sealed afterwards. Without `admitted_skills`
/// (legacy v1 homes) no provenance exists and nothing is compared. The refusal
/// message names only the skill id.
// Each argument is an independent, already-validated input of the one seal.
#[allow(clippy::too_many_arguments)]
fn materialize_with_provider(
    config: &Config,
    runtime: &Runtime,
    request: &StartRequest,
    profile: &Profile,
    home: &Path,
    app_home: &Path,
    provider: Option<ProviderAssets<'_>>,
    admitted_skills: Option<&[ResolvedSkill]>,
    managed_selection: Option<&super::managed_role::Selection>,
    codex_otel: Option<&agent_run_config::provider_config::CodexOtel>,
) -> Result<(Snapshot, String)> {
    let managed = managed_selection.is_some();
    crate::validate_role(runtime, profile)?;
    let research = profile.research_tools_only();
    let mut restricted = runtime.clone();
    // Bridge delivers the memory brief at SessionStart, also to restricted homes.
    let pull_hook = provider.as_ref().and_then(|provider| provider.pull_hook);
    let is_pull_hook = |hook: &agent_run_config::config::Hook| {
        pull_hook.is_some_and(|pull| super::managed_role::is_bridge_hook(hook, pull))
    };
    if research {
        // Plugin assets/hooks cannot reintroduce command or MCP capabilities.
        restricted.plugins.clear();
        restricted.hooks.retain(is_pull_hook);
    }
    if let Some(selection) = managed_selection {
        // A managed home carries exactly the selected Pool Bridge hook and the
        // memory-brief hook, if any; every other harness hook (for example a
        // pool-leader's) is ordinary-only.
        restricted.hooks.retain(|hook| {
            is_pull_hook(hook) || super::managed_role::is_bridge_hook(hook, &selection.bridge_hook)
        });
        if restricted.hooks.len() != 1 + usize::from(pull_hook.is_some()) {
            return Err(invalid("managed Bridge hook is unqualified"));
        }
    }
    let runtime = &restricted;
    let kind = runtime.kind()?;
    agent_run_config::config::native_settings(kind, &runtime.native_settings)?;
    super::claude::validate_runtime(runtime, kind)?;
    let otel = codex_otel.map(super::codex::otel_section).transpose()?;
    if std::fs::symlink_metadata(home.join("skills"))
        .map(|metadata| metadata.file_type().is_symlink())
        .unwrap_or(false)
    {
        return Err(invalid("skills root must not be a symlink"));
    }
    let mut p = Publisher::new(home)?;
    let plugins = super::plugins::install(&mut p, runtime, kind)?;
    p.snapshot.plugin_paths = plugins.paths.clone();
    p.snapshot.plugin_roots = plugins.roots.clone();
    let skill_catalog = if profile.canonical {
        config.skills_dir().to_path_buf()
    } else {
        app_home.join("skills").join(&request.runtime)
    };
    for skill in &profile.skills {
        let admitted = admitted_skills
            .map(|skills| {
                skills
                    .iter()
                    .find(|admitted| admitted.id == *skill)
                    .map(|admitted| admitted.revision.as_str())
                    .ok_or_else(|| invalid("declared skill is not in the admitted role"))
            })
            .transpose()?;
        let mismatch = || {
            invalid(format!(
                "skill content differs from admitted revision: {skill}"
            ))
        };
        let plugin_source = super::plugins::plugin_skill_dir(&runtime.plugins, skill)?;
        if matches!(kind, Adapter::Claude | Adapter::Glm)
            && let Some(source) = &plugin_source
        {
            // Referenced in place by the native plugin loader: checked at capture only.
            if let Some(admitted) = admitted
                && agent_run_config::role_plan::tree_revision(source)? != admitted
            {
                return Err(mismatch());
            }
            continue;
        }
        let source = match plugin_source {
            Some(source) => source,
            None => catalog_skill_source(&skill_catalog, skill)?,
        };
        if !source.join("SKILL.md").is_file() {
            return Err(invalid("declared skill is unavailable"));
        }
        let relative = if !research && matches!(kind, Adapter::Claude | Adapter::Glm) {
            format!("plugins/{skill}/skills/{skill}")
        } else {
            format!("skills/{skill}")
        };
        let captured = p.tree(&source, &relative, None)?;
        if admitted.is_some_and(|admitted| captured.content_revision != admitted) {
            return Err(mismatch());
        }
        if !research && matches!(kind, Adapter::Claude | Adapter::Glm) {
            p.json(
                &format!("plugins/{skill}/.claude-plugin/plugin.json"),
                &json!({"name":skill,"version":"1.0.0"}),
            )?;
            p.snapshot
                .plugin_paths
                .push(home.join("plugins").join(skill));
        }
    }
    let mut mcp = serde_json::Map::new();
    for name in &profile.mcp {
        let server = &config.mcp[name];
        if name != agent_run_domain::worker::SERVER_NAME
            && server
                .env_from
                .iter()
                .any(|name| name.starts_with("AGENT_RUN_"))
        {
            return Err(invalid(
                "MCP env_from cannot forward private agent-run variables",
            ));
        }
        if name == agent_run_domain::worker::SERVER_NAME
            && (server.command != std::env::current_exe()?
                || server.args != ["_worker-mcp"]
                || !worker_env_is_built_in(&server.env_from))
        {
            return Err(invalid("worker MCP declaration is not built in"));
        }
        let env: serde_json::Map<String, Value> = server
            .env_from
            .iter()
            .map(|n| (n.clone(), json!(format!("${{{n}}}"))))
            .collect();
        let mut entry = json!({"command":server.command,"args":server.args});
        if !env.is_empty() {
            entry["env"] = Value::Object(env);
        }
        mcp.insert(name.clone(), entry);
    }
    let mut hooks = super::plugins::hook_groups(runtime, &plugins.roots)?;
    // A managed home's only `SessionStart` hook is the memory brief's.
    if managed {
        for group in hooks
            .get_mut("SessionStart")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            group["hooks"][0]["timeout"] =
                json!(super::managed_role::MANAGED_BRIEF_HOOK_TIMEOUT_SECS);
        }
    }
    if kind == Adapter::Codex && !research {
        let trusted = profile
            .mcp
            .iter()
            .filter(|name| config.mcp[*name].approval_mode == "approve")
            .cloned()
            .collect::<BTreeSet<_>>();
        if let Some((matcher, command)) =
            super::codex::permission_request_hook(&trusted, &std::env::current_exe()?)?
        {
            hooks["PermissionRequest"] = json!([{
                "matcher": matcher,
                "hooks": [{"type":"command", "command":shell_command(&command), "timeout":600}],
            }]);
        }
        if let Some(codex) = managed_selection.and_then(|selection| selection.codex.as_ref()) {
            // Codex names the Pool server's tools by its normalized id; the
            // declared raw matcher is written as that name so the Bridge hook
            // gates every Pool call, direct or from Code Mode.
            let declared = format!("mcp__{}__.*", codex.pool_server);
            for group in hooks
                .get_mut("PreToolUse")
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                if group.get("matcher").and_then(Value::as_str) == Some(declared.as_str()) {
                    group["matcher"] = json!(codex.pre_tool_use_matcher());
                }
            }
        }
    }
    let native: Value = serde_json::to_value(&runtime.native_settings)?;
    match kind {
        Adapter::Codex => {
            let mut native_lines = vec!["# generated by agent-run; do not edit by hand".into()];
            for (key, default) in [
                ("model_context_window", toml::Value::Integer(1_000_000)),
                (
                    "model_auto_compact_token_limit",
                    toml::Value::Integer(780_000),
                ),
                (
                    "model_auto_compact_token_limit_scope",
                    toml::Value::String("total".into()),
                ),
            ] {
                let value = runtime.native_settings.get(key).unwrap_or(&default);
                native_lines.push(format!(
                    "{key} = {}",
                    super::codex::inline_toml_value(value)?
                ));
            }
            for (key, value) in &runtime.native_settings {
                if ![
                    "model_context_window",
                    "model_auto_compact_token_limit",
                    "model_auto_compact_token_limit_scope",
                ]
                .contains(&key.as_str())
                {
                    native_lines.push(format!(
                        "{key} = {}",
                        super::codex::inline_toml_value(value)?
                    ));
                }
            }
            let mut doc = toml::Table::new();
            // Disable the remote catalog. The curated fallback still syncs
            // unless the main plugin feature is disabled too.
            let mut features =
                toml::Table::from_iter([("remote_plugin".into(), toml::Value::Boolean(false))]);
            if runtime.plugins.is_empty() {
                for feature in super::codex::PLUGIN_FREE_DISABLED_FEATURES {
                    features.insert((*feature).into(), toml::Value::Boolean(false));
                }
            }
            doc.insert("features".into(), toml::Value::Table(features));
            let mut servers = toml::Table::new();
            for name in &profile.mcp {
                let s = &config.mcp[name];
                let mut t = toml::Table::new();
                t.insert(
                    "command".into(),
                    toml::Value::String(s.command.to_string_lossy().into_owned()),
                );
                t.insert(
                    "args".into(),
                    toml::Value::Array(s.args.iter().cloned().map(toml::Value::String).collect()),
                );
                let mut forwarded = s.env_from.clone();
                if name == agent_run_domain::worker::SERVER_NAME {
                    forwarded.push(agent_run_domain::worker::FINISH_ENV.into());
                    if !managed {
                        forwarded.push(agent_run_domain::worker::POOL_CHAT_ENV.into());
                    }
                }
                if managed && name == agent_run_domain::worker::SERVER_NAME {
                    // Select the managed completion-only catalog inside
                    // Codex's separately filtered MCP child.
                    forwarded.push(agent_run_domain::worker::MANAGED_ENV.into());
                }
                if research && name == agent_run_domain::worker::SERVER_NAME {
                    // Select the six-tool catalog inside Codex's separately
                    // filtered MCP child; broker authority remains independent.
                    forwarded.push(agent_run_domain::worker::RESEARCH_ENV.into());
                    t.insert("required".into(), toml::Value::Boolean(true));
                }
                // Codex's stdio MCP environment is separately filtered. Forward
                // the already resolved toolchain roots, never raw host values.
                // The worker channel only needs its attempt-bound capability.
                if name != agent_run_domain::worker::SERVER_NAME {
                    for variable in ["RUSTUP_HOME", "CARGO_HOME"] {
                        if !forwarded.iter().any(|name| name == variable) {
                            forwarded.push(variable.into());
                        }
                    }
                }
                if !forwarded.is_empty() {
                    t.insert(
                        "env_vars".into(),
                        toml::Value::Array(
                            forwarded.into_iter().map(toml::Value::String).collect(),
                        ),
                    );
                }
                if s.approval_mode != "auto" {
                    t.insert(
                        "default_tools_approval_mode".into(),
                        toml::Value::String(s.approval_mode.clone()),
                    );
                }
                if let Some(tools) = profile.mcp_tools.get(name) {
                    // Codex owns discovery and dispatch filtering natively; no intermediary server is added.
                    t.insert(
                        "enabled_tools".into(),
                        toml::Value::Array(
                            tools.iter().cloned().map(toml::Value::String).collect(),
                        ),
                    );
                }
                if managed && name == agent_run_domain::worker::SERVER_NAME {
                    t.insert(
                        "enabled_tools".into(),
                        toml::Value::Array(
                            managed_selection
                                .and_then(|selection| selection.inventory.get(name))
                                .ok_or_else(|| invalid("managed worker catalog is missing"))?
                                .iter()
                                .cloned()
                                .map(toml::Value::String)
                                .collect(),
                        ),
                    );
                }
                servers.insert(name.clone(), toml::Value::Table(t));
            }
            if !servers.is_empty() {
                doc.insert("mcp_servers".into(), toml::Value::Table(servers));
            }
            let mut projects = toml::Table::new();
            let mut receipt = toml::Table::new();
            receipt.insert("trust_level".into(), toml::Value::String("trusted".into()));
            projects.insert(
                request.workdir.to_string_lossy().into_owned(),
                toml::Value::Table(receipt),
            );
            doc.insert("projects".into(), toml::Value::Table(projects));
            super::plugins::codex_config(&mut doc, &hooks, home, &plugins)?;
            let custom = provider.as_ref().is_some_and(|assets| {
                let provider = assets.definition;
                matches!(
                    provider.connection,
                    agent_run_domain::ProviderConnection::Custom { .. }
                )
            });
            let auth_target = if custom {
                None
            } else if provider.is_some() || request.account.is_some() {
                Some("auth.json")
            } else if let Some(Auth::FileLink { target, .. }) = &runtime.auth {
                Some(target.as_str())
            } else {
                None
            };
            super::codex::render_permissions(&mut doc, runtime, home, auth_target)?;
            if let Some(provider) = provider.as_ref().map(|assets| assets.definition)
                && let agent_run_domain::ProviderConnection::Custom { endpoint, .. } =
                    &provider.connection
            {
                let mut gateway = toml::Table::new();
                gateway.insert(
                    "name".into(),
                    toml::Value::String("agent-run gateway".into()),
                );
                gateway.insert("base_url".into(), toml::Value::String(endpoint.clone()));
                gateway.insert(
                    "env_key".into(),
                    toml::Value::String("AGENT_RUN_PROVIDER_TOKEN".into()),
                );
                gateway.insert("wire_api".into(), toml::Value::String("responses".into()));
                doc.insert(
                    "model_provider".into(),
                    toml::Value::String("agent_run_gateway".into()),
                );
                let mut providers = toml::Table::new();
                providers.insert("agent_run_gateway".into(), toml::Value::Table(gateway));
                doc.insert("model_providers".into(), toml::Value::Table(providers));
            }
            // Tool shells never inherit Agent Run's private launch variables:
            // the worker capability, system sockets, launch marker and custom
            // gateway token. MCP children are unaffected; Codex gives them only
            // their declared `env_vars`, so the worker MCP still authenticates.
            // A custom gateway also narrows inheritance to Codex's core set.
            let mut shell = toml::Table::new();
            if custom {
                shell.insert("inherit".into(), toml::Value::String("core".into()));
            }
            shell.insert(
                "exclude".into(),
                toml::Value::Array(
                    super::worker_scope::CODEX_SHELL_EXCLUDE
                        .iter()
                        .map(|pattern| toml::Value::String((*pattern).into()))
                        .collect(),
                ),
            );
            doc.insert("shell_environment_policy".into(), toml::Value::Table(shell));
            if research {
                // Native controls override only this frozen research snapshot.
                let controls: toml::Table =
                    serde_json::from_value(super::codex::research_settings(pull_hook.is_some()))?;
                doc.extend(controls);
            }
            if let Some(selection) = managed_selection {
                let code_mode = selection
                    .codex
                    .as_ref()
                    .is_some_and(|codex| codex.code_mode_host.is_some());
                let controls: toml::Table =
                    serde_json::from_value(super::managed_role::codex_settings(code_mode))?;
                doc.extend(controls);
            }
            let text = toml::to_string_pretty(&doc)
                .map_err(|_| invalid("native config could not be serialized"))?;
            let mut config_text = native_lines.join("\n");
            config_text.push_str("\n\n");
            config_text.push_str(&text);
            if let Some(otel) = otel {
                config_text.push_str(&otel);
            }
            p.file("config.toml", config_text.as_bytes(), 0o600)?;
            let source_target = if provider.is_some() {
                None
            } else if let Some(a) = request.account.as_deref() {
                Some((
                    account_home(app_home, kind, a).join("auth.json"),
                    "auth.json".into(),
                ))
            } else if let Some(Auth::FileLink { source, target }) = &runtime.auth {
                Some((source.clone(), target.clone()))
            } else {
                let global = std::env::var_os("CODEX_HOME")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| {
                        PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(".codex")
                    });
                Some((global.join("auth.json"), "auth.json".into()))
            };
            if let Some((source, target)) = source_target {
                p.link(&target, &source)?;
            }
        }
        Adapter::OpenCode => {
            // Establish native state before the supervisor captures its canonical store.
            fs::private_dir(&home.join("opencode-data"))?;
            if let Some((component, _, _)) = super::opencode::bridge_projection(
                config,
                runtime,
                profile,
                request.explicit_finish,
            )? {
                seal_opencode_bridge(&mut p, component)?;
            }
            let mut native =
                super::opencode::render(config, runtime, profile, home, request.explicit_finish)?;
            if let Some(assets) = &provider {
                super::opencode::render_provider(&mut native, assets.definition)?;
            }
            p.json("opencode.json", &native)?;
        }
        Adapter::Claude | Adapter::Glm => {
            let mut settings = native;
            if !hooks.is_null() && !hooks.as_object().is_some_and(|groups| groups.is_empty()) {
                settings["hooks"] = hooks.clone();
            }
            p.json("settings.json", &settings)?;
            if !mcp.is_empty() {
                p.json("mcp/mcp-config.json", &json!({"mcpServers":mcp}))?;
            }
            if let Some(Auth::FileLink { source, target }) = &runtime.auth {
                p.link(target, source)?;
            }
        }
    }
    if let Some(env) = runtime
        .environment
        .as_ref()
        .and_then(|n| config.environments.get(n))
    {
        for name in &env.denied_commands {
            let wrapper = "#!/bin/sh\nprintf '%s\\n' 'agent-run: command denied by owner policy' >&2\nexit 126\n";
            let directory = "command-refusals";
            p.file(&format!("{directory}/{name}"), wrapper.as_bytes(), 0o700)?;
        }
    }
    if kind == Adapter::Codex {
        let commands = runtime
            .environment
            .as_ref()
            .and_then(|name| config.environments.get(name))
            .map(|environment| environment.denied_commands.as_slice())
            .unwrap_or(&[]);
        let mut search_paths = runtime
            .environment
            .as_ref()
            .and_then(|name| config.environments.get(name))
            .into_iter()
            .flat_map(|environment| environment.path.iter())
            .map(|path| path.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        search_paths.push(std::env::var("PATH").unwrap_or_default());
        let path = search_paths.join(":");
        let mut rules = super::codex::render_denial_rules(commands, &path);
        if runtime.workspace_network {
            rules.push_str(&super::codex::render_review_rules(&["curl".into()], &path));
        }
        p.file(
            "rules/agent-run-command-policy.rules",
            rules.as_bytes(),
            0o600,
        )?;
        let marker = format!(
            "{{\"version\": 1, \"commands\": {}}}\n",
            serde_json::to_string(commands)?
        );
        p.file(
            "command-refusals/.agent-run-command-policy.json",
            marker.as_bytes(),
            0o600,
        )?;
    }
    if let Some(ProviderAssets {
        definition: provider,
        native_model,
        config_sha256,
        opencode,
        worker_instructions,
        pull_hook: _,
    }) = provider
    {
        let mut launch = json!({
            "provider": provider.id,
            "config_sha256": config_sha256,
            "harness": provider.harness,
            "model": request.model,
            "native_model": native_model,
            "connection": provider.connection,
            "binary": runtime.binary,
            "plugin_paths": p.snapshot.plugin_paths,
            "workdir": request.workdir,
            "profile": profile.name,
            "restrictions": provider.models.iter()
                .find(|model| model.id == request.model)
                .map(|model| &model.restrictions),
        });
        if let Some(opencode) = opencode {
            launch["opencode"] = serde_json::to_value(opencode)?;
        }
        if let Some(instructions) = worker_instructions {
            let bytes = instructions.as_bytes();
            p.file(super::provider::WORKER_INSTRUCTIONS_ASSET, bytes, 0o600)?;
            launch["worker_instructions_sha256"] = json!(fs::sha256(bytes));
        }
        p.json("provider-launch.json", &launch)?;
    }
    p.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_run_config::config::{Capacity, Catalog, Config, Core, Delivery};
    use agent_run_config::profiles::Profile;
    use agent_run_domain::domain::StartRequest;
    use serde_json::json;
    use std::collections::{BTreeMap, BTreeSet};

    /// Component reads reject writable, oversized and symlinked files before
    /// any executable is frozen into a runtime home.
    #[test]
    fn bridge_component_rejects_unsafe_sources() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let source = root.join("source");
        std::fs::write(&source, b"component").unwrap();
        let owner = std::fs::metadata(&root).unwrap().uid();
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            bridge_component_bytes(&source, owner, 9).unwrap(),
            b"component"
        );
        assert!(bridge_component_bytes(&source, owner, 8).is_err());
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o620)).unwrap();
        assert!(bridge_component_bytes(&source, owner, 9).is_err());
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o600)).unwrap();
        let alias = root.join("alias");
        symlink(&source, &alias).unwrap();
        assert!(bridge_component_bytes(&alias, owner, 9).is_err());
    }

    /// Builds an isolated Claude fixture for materialization assertions.
    fn claude_fixture(root: &Path) -> (Config, Runtime, StartRequest, Profile) {
        let runtime: Runtime = serde_json::from_value(json!({
            "enabled": true,
            "adapter": "claude",
            "binary": "/bin/true",
            "home": root.join("runtime"),
            "models": ["fixture"],
        }))
        .expect("fixture runtime");
        let config = Config {
            schema_version: 1,
            core: Core::default(),
            capacity: Capacity::default(),
            delivery: Delivery::default(),
            profiles: Catalog::default(),
            skills: Catalog::default(),
            mcp: BTreeMap::new(),
            environments: BTreeMap::new(),
            runtimes: BTreeMap::new(),
        };
        let request: StartRequest = serde_json::from_value(json!({
            "runtime": "claude", "model": "fixture", "profile": "review",
            "task": "fixture", "workdir": root,
        }))
        .expect("fixture request");
        let profile = Profile {
            name: "review".into(),
            body: "Fixture role.".into(),
            write: false,
            network: false,
            revision: "fixture".into(),
            canonical: false,
            allow_external_read_roots: true,
            read_roots: vec![],
            skills: vec![],
            mcp: vec![],
            mcp_tools: Default::default(),
            required_constraints: BTreeSet::new(),
            subagents: false,
        };
        (config, runtime, request, profile)
    }

    /// Mirrors the empty-MCP case in `test_claude_developer_environment.py`.
    #[test]
    fn claude_home_omits_empty_mcp_configuration() {
        let root = std::env::temp_dir().join(format!("agent-run-claude-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).expect("owned test root");
        let (config, runtime, request, profile) = claude_fixture(&root);
        materialize(
            &config,
            &runtime,
            &request,
            &profile,
            &root.join("home"),
            &root,
        )
        .expect("materialize Claude home");
        assert!(!root.join("home/mcp/mcp-config.json").exists());
        std::fs::remove_dir_all(root).expect("remove owned test root");
    }
}

/// Accepts the built-in worker MCP environment, optionally followed by the
/// process-watch flag that Codex explicit-finish launches add when watches are enabled.
fn worker_env_is_built_in(env_from: &[String]) -> bool {
    let base = agent_run_domain::worker::ENV_NAMES;
    env_from.len() >= base.len()
        && env_from[..base.len()].iter().map(String::as_str).eq(base)
        && matches!(&env_from[base.len()..], [] | [_])
        && env_from[base.len()..]
            .iter()
            .all(|name| name == agent_run_domain::worker::WATCH_ENV)
}

#[cfg(test)]
mod worker_env_tests {
    use super::worker_env_is_built_in;
    use agent_run_domain::worker::{ENV_NAMES, WATCH_ENV};

    /// The base environment and the watch-enabled variant are built in; nothing else is.
    #[test]
    fn worker_env_accepts_base_and_watch_flag_only() {
        let base: Vec<String> = ENV_NAMES.iter().map(|n| (*n).to_owned()).collect();
        assert!(worker_env_is_built_in(&base));
        let mut watch = base.clone();
        watch.push(WATCH_ENV.to_owned());
        assert!(worker_env_is_built_in(&watch));
        let mut extra = watch.clone();
        extra.push("AGENT_RUN_OTHER".to_owned());
        assert!(!worker_env_is_built_in(&extra));
        let mut wrong = base.clone();
        wrong.push("HOME".to_owned());
        assert!(!worker_env_is_built_in(&wrong));
        assert!(!worker_env_is_built_in(&base[..3]));
    }
}
