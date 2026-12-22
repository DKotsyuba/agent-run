//! Provider-aware materialization and launch planning over the supported native harnesses.
//!
//! Admission seals the native runtime home. A later attempt
//! verifies those bytes and the frozen role before binding its own account.

use crate::{
    LaunchPlan,
    authorized_request::CredentialReader,
    materialize::{self, Snapshot},
};
use agent_run_config::{
    config::{self, Config, Hook, Runtime},
    policy,
    profiles::Profile,
    provider_config::{BriefDelivery, MemoryBrief, ProviderConfig},
    role_plan::{ResolvedRolePlan, role_from_authority},
};
use agent_run_domain::{
    CredentialRef, Result, Sha256Digest,
    catalog::{
        AccountId, AttemptCredentials, HarnessId, ProviderCatalog, ProviderConnection, ProviderId,
        ResolvedLaunchAuthority,
    },
    domain::{Constraint, StartRequest},
    error::invalid,
};
use agent_run_platform::fs;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    str::FromStr,
};

/// Credential-free launch identity sealed alongside generated native assets.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SealedProvider {
    /// Configured provider identity.
    provider: ProviderId,
    /// Digest of complete validated v2 settings, so retry cannot import edits.
    config_sha256: String,
    /// The one native execution harness.
    harness: HarnessId,
    /// Orchestrator-selected catalog model.
    model: String,
    /// Frozen native model alias, including optional context marker.
    native_model: String,
    /// Native or custom connection, without credential values.
    connection: ProviderConnection,
    /// Mapped provider ID and credential-reference digest, absent in legacy seals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    opencode: Option<OpenCodeProviderSeal>,
    /// Digest of the bounded Markdown captured in the indexed instruction asset.
    #[serde(default)]
    worker_instructions_sha256: Option<Sha256Digest>,
    /// Native executable frozen at admission.
    binary: PathBuf,
    /// Materialized plugin paths, frozen with the runtime snapshot.
    plugin_paths: Vec<PathBuf>,
    /// Immutable admitted working directory.
    workdir: PathBuf,
    /// Immutable admitted canonical role name.
    profile: String,
    /// Model-specific requirements frozen before any attempt.
    restrictions: Vec<Constraint>,
}

/// Sealed OpenCode mapping and digest of the model's bound account references.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OpenCodeProviderSeal {
    provider_id: String,
    credential_refs_sha256: String,
}

/// Seals sorted account-to-reference bindings for the model. Account status
/// and credential values may change independently of the frozen references.
fn opencode_provider_seal(
    catalog: &ProviderCatalog,
    provider: &agent_run_domain::ProviderDefinition,
    model: &str,
) -> Result<Option<OpenCodeProviderSeal>> {
    let Some(id) = &provider.opencode_provider else {
        return Ok(None);
    };
    let mut reference_digests = BTreeMap::new();
    for binding in &provider.bindings {
        if binding
            .models
            .as_ref()
            .is_some_and(|models| !models.iter().any(|id| id == model))
        {
            continue;
        }
        let account = catalog
            .account(&binding.account)
            .ok_or_else(|| invalid("unknown account"))?;
        reference_digests.insert(
            &binding.account,
            fs::sha256(account.secret_ref.as_str().as_bytes()),
        );
    }
    Ok(Some(OpenCodeProviderSeal {
        provider_id: id.clone(),
        credential_refs_sha256: fs::sha256(&serde_json::to_vec(&reference_digests)?),
    }))
}

/// Reads a key suitable for OpenCode's textual configuration substitution.
/// Rejects characters that can change the parsed JSON or trigger a file lookup.
fn read_opencode_provider_key(
    reader: &impl CredentialReader,
    reference: &CredentialRef,
) -> Result<String> {
    let key = reader.read(reference)?;
    if key.is_empty()
        || key.len() > 64 * 1024
        || key
            .chars()
            .any(|c| c.is_control() || matches!(c, '"' | '\\'))
        || key.contains("{file:")
    {
        return Err(invalid(
            "invalid OpenCode provider key for environment substitution",
        ));
    }
    Ok(key)
}

/// A process plan plus its sealed native model and role. The process plan
/// contains ephemeral child-only credentials and is never serializable.
pub struct ProviderLaunchPlan {
    /// Existing supervisor process plan; never log its environment.
    pub launch: LaunchPlan,
    /// Native alias passed to app-server turn start or Claude `--model`.
    pub native_model: String,
    /// Verified frozen role used for grant echo and tool checks.
    pub role: ResolvedRolePlan,
    /// V1-shaped, digest-checked harness settings for existing Codex echo checks.
    pub runtime: Runtime,
    /// Frozen role grants and the effective OpenCode system prompt for echo checks.
    pub profile: Profile,
}

impl ProviderLaunchPlan {
    /// Starts the native process with redaction for both environment credentials
    /// and, when enabled by the frozen harness, secrets in the verified home.
    pub fn launch_process(
        &self,
        kind: crate::engine_launch::LaunchKind,
        verified_home: &Path,
        harness: &agent_run_config::provider_config::HarnessConfig,
        config_owner_uid: Option<u32>,
    ) -> std::result::Result<crate::io::Process, crate::engine_launch::SpawnError> {
        let secrets = if harness.otel.is_some() && same_uid_otel(config_owner_uid) {
            crate::codex::sealed_otel_secrets(verified_home)
                .map_err(crate::engine_launch::SpawnError::NotStarted)?
        } else {
            Vec::new()
        };
        crate::io::Process::launch_with_secrets(&self.launch, kind, &secrets)
    }
}

/// Returns one v1-shaped runtime solely to reuse the established asset and
/// grant materializer and policy evaluation; no v1 provider selection or GLM
/// adapter is invoked. A configured `[memory_brief] pull_generation` is added
/// to the harness's `SessionStart` Bridge hook as `--pull-gen <G>`. Errors when
/// `harness` is not configured or has no such hook.
pub fn runtime(config: &ProviderConfig, harness: HarnessId, model: &str) -> Result<Runtime> {
    let native = config
        .harnesses
        .get(&harness)
        .ok_or_else(|| invalid("unknown harness"))?;
    let mut hooks = native.hooks.clone();
    if let Some((index, hook)) = configured_pull_hook(config, harness)? {
        hooks[index] = hook;
    }
    serde_json::from_value(json!({
        "enabled": true,
        "adapter": match harness { HarnessId::Codex => "codex", HarnessId::ClaudeCode => "claude", HarnessId::OpenCode => "opencode" },
        "binary": native.binary,
        "home": native.home,
        "models": [model],
        "max_active_agents": native.max_active_agents,
        "native_settings": native.native_settings,
        "hooks": hooks,
        "plugins": native.plugins,
        "plugin_snapshot_assets": native.plugin_snapshot_assets,
        "plugin_options": native.plugin_options,
        "workspace_roots": native.workspace_roots,
        "workspace_network": native.workspace_network,
        "environment": native.environment,
        "rust": native.rust,
    }))
    .map_err(|_| invalid("cannot translate validated harness settings"))
}

/// The harness's `SessionStart` Bridge hook with the configured Pull generation
/// appended, and its position among the declared hooks.
fn configured_pull_hook(
    config: &ProviderConfig,
    harness: HarnessId,
) -> Result<Option<(usize, Hook)>> {
    let Some(generation) = config
        .memory_brief
        .pull()
        .filter(|_| harness != HarnessId::OpenCode)
    else {
        return Ok(None);
    };
    let hooks = &config
        .harnesses
        .get(&harness)
        .ok_or_else(|| invalid("unknown harness"))?
        .hooks;
    let index = MemoryBrief::pull_hook(harness, hooks)?;
    let mut hook = hooks[index].clone();
    hook.command
        .extend(["--pull-gen".into(), generation.to_string()]);
    Ok(Some((index, hook)))
}

/// The rendered `SessionStart` Bridge hook a launch of `role` carries for its
/// memory brief; `None` when no Pull generation is configured or the brief is
/// disabled. Managed Pool and research homes, which drop every other operator
/// hook, keep exactly this one.
///
/// A Codex research home has no other route into its session, but on macOS
/// Bridge can queue messages into any registered Codex thread. The hook, which
/// registers the session, is therefore left out there: a shadow generation is
/// not rendered, and Bridge delivery is refused because nobody would deliver.
pub fn pull_hook(
    config: &ProviderConfig,
    harness: HarnessId,
    role: &ResolvedRolePlan,
) -> Result<Option<Hook>> {
    let hook = configured_pull_hook(config, harness)?.map(|(_, hook)| hook);
    let queueable = harness == HarnessId::Codex && !cfg!(target_os = "linux");
    if queueable && role.research_tools_only() {
        return without_pull_hook(hook, config.memory_brief.delivery);
    }
    Ok(hook)
}

/// Leaves a configured `hook` out of a launch that must not register with
/// Bridge; refused when Bridge is the one to deliver the brief.
fn without_pull_hook(hook: Option<Hook>, delivery: BriefDelivery) -> Result<Option<Hook>> {
    if hook.is_some() && delivery == BriefDelivery::Bridge {
        return Err(invalid(
            "[memory_brief] delivery = \"bridge\" cannot serve Codex research roles on this platform: registering the session would let Bridge queue messages into it",
        ));
    }
    Ok(None)
}

/// Returns existing shared role, skill, MCP, and environment declarations for
/// the established asset writer, without selecting a v1 runtime. When frozen
/// `worker_mcp` is enabled, add the built-in server using the current executable
/// and environment names only; executable lookup can fail without writing files.
fn shared(config: &ProviderConfig, worker_mcp: bool) -> Result<Config> {
    let mut shared = Config {
        schema_version: 1,
        core: config.core.clone(),
        capacity: config.capacity.clone(),
        delivery: config.delivery.clone(),
        profiles: config.profiles.clone(),
        skills: config.skills.clone(),
        mcp: config.mcp.clone(),
        environments: config.environments.clone(),
        runtimes: BTreeMap::new(),
    };
    if worker_mcp {
        shared.mcp.insert(
            agent_run_domain::worker::SERVER_NAME.into(),
            config::Mcp {
                transport: "stdio".into(),
                command: std::env::current_exe()?,
                args: vec!["_worker-mcp".into()],
                env_from: agent_run_domain::worker::ENV_NAMES
                    .iter()
                    .map(|name| (*name).into())
                    .collect(),
                approval_mode: "approve".into(),
                global: false,
                allowed_tools: None,
            },
        );
    }
    Ok(shared)
}

/// Returns the plugin-supplied skill directories a launch of `profile` on
/// `harness` will consume instead of the catalog copy.
///
/// Admission passes the result to
/// [`agent_run_config::role_plan::resolve_role_plan_with_sources`] so the
/// recorded skill revision describes the effective source that
/// [`materialize_selected`] later checks. It applies the same selection as the
/// materializer: a configured plugin shipping `skills/<id>/SKILL.md` wins, two
/// plugins shipping one id are refused, and restricted research profiles use
/// no plugin so the map is empty. Errors when the harness is not configured.
pub fn effective_skill_sources(
    config: &ProviderConfig,
    harness: HarnessId,
    profile: &Profile,
) -> Result<BTreeMap<String, PathBuf>> {
    let native = config
        .harnesses
        .get(&harness)
        .ok_or_else(|| invalid("unknown harness"))?;
    let mut sources = BTreeMap::new();
    if profile.research_tools_only() {
        return Ok(sources);
    }
    for skill in &profile.skills {
        if let Some(source) = crate::plugins::plugin_skill_dir(&native.plugins, skill)? {
            sources.insert(skill.clone(), source);
        }
    }
    Ok(sources)
}

/// Reconstructs role grants from a validated canonical plan rather than a
/// mutable profile file; the materializer still verifies skill/MCP assets.
/// Includes the built-in worker namespace only when frozen in the role.
pub fn profile(role: &ResolvedRolePlan) -> Profile {
    let mut profile = Profile {
        name: role.role_name.clone(),
        body: role.prompt.clone(),
        write: role.write,
        network: role.network,
        revision: role.role_revision.clone(),
        canonical: true,
        allow_external_read_roots: role.allow_external_read_roots,
        read_roots: role.read_roots.clone(),
        skills: role.skills.iter().map(|skill| skill.id.clone()).collect(),
        mcp: role.mcp.iter().map(|server| server.id.clone()).collect(),
        mcp_tools: role
            .mcp
            .iter()
            .filter_map(|server| {
                server
                    .allowed_tools
                    .clone()
                    .map(|tools| (server.id.clone(), tools))
            })
            .collect(),
        required_constraints: role.required_constraints.clone(),
        subagents: role.subagents,
    };
    if role.worker_mcp {
        profile
            .mcp
            .push(agent_run_domain::worker::SERVER_NAME.into());
    }
    profile
}

/// Maximum UTF-8 bytes captured from an operator's instruction file.
const WORKER_INSTRUCTIONS_MAX: usize = 16 * 1024;

/// Maximum UTF-8 bytes of the sealed text joined from every applicable source.
const WORKER_INSTRUCTIONS_SEALED_MAX: usize = 64 * 1024;

/// Relative asset path indexed alongside the provider launch metadata.
pub(crate) const WORKER_INSTRUCTIONS_ASSET: &str = "provider-worker-instructions.md";

/// Reads the operator's current Markdown, with a bounded regular-file read.
fn read_worker_instructions(path: &Path) -> Result<String> {
    let unreadable =
        || invalid("worker_instructions_file must be a readable regular file of at most 16 KiB");
    if !path.is_absolute() {
        return Err(invalid("worker_instructions_file must be an absolute path"));
    }
    let source = path.canonicalize().map_err(|_| unreadable())?;
    let (parent, name) = source
        .parent()
        .zip(source.file_name())
        .ok_or_else(unreadable)?;
    let bytes = fs::Dir::open(parent)
        .and_then(|dir| dir.read(Path::new(name), WORKER_INSTRUCTIONS_MAX))
        .map_err(|_| unreadable())?;
    String::from_utf8(bytes)
        .ok()
        .filter(|text| !text.contains('\0'))
        .ok_or_else(|| invalid("worker_instructions_file must be UTF-8 without NUL"))
}

/// Reads every applicable source in delivery order into the one text that is
/// sealed with the launch; `None` when no source applies. Each source keeps its
/// own bound and the joined text stays within [`WORKER_INSTRUCTIONS_SEALED_MAX`].
fn combined_worker_instructions(paths: &[&Path]) -> Result<Option<String>> {
    let mut parts = Vec::with_capacity(paths.len());
    for path in paths {
        parts.push(read_worker_instructions(path)?);
    }
    if parts.is_empty() {
        return Ok(None);
    }
    let text = parts.join("\n\n");
    if text.len() > WORKER_INSTRUCTIONS_SEALED_MAX {
        return Err(invalid(
            "worker_instructions_file sources exceed 64 KiB in total",
        ));
    }
    Ok(Some(text))
}

/// Appends captured instructions without changing the frozen role.
fn append_worker_instructions(prompt: &mut String, instructions: Option<&str>) {
    if let Some(instructions) = instructions.filter(|text| !text.is_empty()) {
        prompt.push_str("\n\n");
        prompt.push_str(instructions);
    }
}

/// Validates an enabled model-bound account's reference against its selected
/// native/custom connection without opening credentials or spawning.
/// Returns its parsed nonsecret reference; rejects mismatched harnesses,
/// connection types and unsupported Codex authorization headers. Admission,
/// materialization and execution call this same check; live auth is read later.
pub fn credential_reference(
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    account: &AccountId,
) -> Result<CredentialRef> {
    let definition = catalog
        .provider(provider)
        .ok_or_else(|| invalid("unknown provider"))?;
    let lease = AttemptCredentials::from_selected(catalog, provider, model, account)?;
    let reference = CredentialRef::from_str(lease.secret().reference())?;
    if definition.opencode_provider.is_some() {
        return match reference {
            CredentialRef::Environment(_)
            | CredentialRef::File(_)
            | CredentialRef::Keychain { .. } => Ok(reference),
            _ => Err(invalid(
                "mapped OpenCode providers require an environment, file or Keychain key reference",
            )),
        };
    }
    if definition.harness == HarnessId::OpenCode && matches!(reference, CredentialRef::Named { .. })
    {
        return Err(invalid(
            "OpenCode requires an explicit API key reference or an isolated native public connection",
        ));
    }
    if definition.harness == HarnessId::OpenCode
        && matches!(
            reference,
            CredentialRef::Environment(_) | CredentialRef::File(_) | CredentialRef::Keychain { .. }
        )
    {
        let offering = definition
            .models
            .iter()
            .find(|offering| offering.id == model)
            .ok_or_else(|| invalid("OpenCode model is missing"))?;
        if crate::opencode::model_ref(offering.native_model.as_deref().unwrap_or(&offering.id))?["providerID"]
            != "opencode"
        {
            return Err(invalid(
                "OpenCode explicit API key binding supports Zen only",
            ));
        }
    }
    let connection = definition
        .connection_for(account, model)
        .ok_or_else(|| invalid("account is not bound to the provider model"))?;
    match (connection, &reference) {
        (
            ProviderConnection::Native,
            CredentialRef::Environment(_) | CredentialRef::File(_) | CredentialRef::Keychain { .. },
        ) if definition.harness == HarnessId::OpenCode => {}
        (ProviderConnection::Native, CredentialRef::Native(harness))
        | (ProviderConnection::Native, CredentialRef::Named { harness, .. })
            if *harness == definition.harness => {}
        (
            ProviderConnection::Custom { auth_header, .. },
            CredentialRef::Environment(_) | CredentialRef::File(_) | CredentialRef::Keychain { .. },
        ) => {
            if definition.harness == HarnessId::Codex
                && *auth_header != agent_run_domain::CredentialHeader::Bearer
            {
                return Err(invalid(
                    "Codex custom gateway requires bearer authorization",
                ));
            }
        }
        _ => {
            return Err(invalid(
                "credential reference is incompatible with provider connection",
            ));
        }
    }
    Ok(reference)
}

/// Seals one provider's native settings, tools, grants, and model alias once.
///
/// `role` must be the admitted canonical role, `workdir` an existing absolute
/// directory, and `account` an enabled in-scope registered identity. Returns
/// the digest to persist in `ResolvedLaunchAuthority.assets_sha256`; no
/// provider credential value enters the generated files. Configured OTLP
/// headers are sealed only in the private Codex config. Claude Code
/// plugin skills are allowed only when the frozen role declares them. The
/// admitted worker-MCP capability also selects explicit-finish lifecycle assets.
/// Configured worker instructions are captured once into the indexed home.
#[allow(clippy::too_many_arguments)]
pub fn materialize_selected(
    config: &ProviderConfig,
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    account: &AccountId,
    role: &ResolvedRolePlan,
    workdir: &Path,
    home: &Path,
    app_home: &Path,
) -> Result<(Snapshot, Sha256Digest)> {
    materialize_selected_for_route(
        config, catalog, provider, model, account, role, workdir, home, app_home, None,
    )
}

/// Checks whether the supervisor shares the UID that loaded the Run config.
/// Local launches have no separate broker identity.
fn same_uid_otel(config_owner_uid: Option<u32>) -> bool {
    // SAFETY: geteuid has no arguments or memory preconditions.
    config_owner_uid.is_none_or(|uid| uid == unsafe { libc::geteuid() })
}

/// Seals a provider home, omitting OTLP entirely for a cross-UID route.
/// `config_owner_uid` identifies the broker that loaded the Run config.
#[allow(clippy::too_many_arguments)]
pub fn materialize_selected_for_route(
    config: &ProviderConfig,
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    account: &AccountId,
    role: &ResolvedRolePlan,
    workdir: &Path,
    home: &Path,
    app_home: &Path,
    config_owner_uid: Option<u32>,
) -> Result<(Snapshot, Sha256Digest)> {
    let definition = catalog
        .provider(provider)
        .ok_or_else(|| invalid("unknown provider"))?;
    let offering = definition
        .models
        .iter()
        .find(|offering| offering.id == model)
        .ok_or_else(|| invalid("provider model is unavailable"))?;
    let reference = credential_reference(catalog, provider, model, account)?;
    let native = matches!(
        definition.connection_for(account, model),
        Some(ProviderConnection::Native)
    );
    let role = ResolvedRolePlan::from_payload(&role.to_payload())?;
    if !offering
        .restrictions
        .iter()
        .all(|restriction| role.required_constraints.contains(restriction))
    {
        return Err(invalid("model restriction is absent from admitted role"));
    }
    if !workdir.is_absolute() || !workdir.is_dir() {
        return Err(invalid("provider workdir must exist"));
    }
    if definition.harness == HarnessId::OpenCode && !role.worker_mcp {
        return Err(invalid("OpenCode requires the built-in worker MCP"));
    }
    let worker_instructions = config
        .providers
        .get(provider)
        .map(|settings| combined_worker_instructions(&settings.worker_instruction_files(model)))
        .transpose()?
        .flatten();
    let mut role_profile = profile(&role);
    if definition.harness == HarnessId::OpenCode {
        append_worker_instructions(&mut role_profile.body, worker_instructions.as_deref());
    }
    let mut runtime = runtime(config, definition.harness, model)?;
    let pull_hook = pull_hook(config, definition.harness, &role)?;
    let managed = crate::managed_role::select(config, definition.harness, &role, role.worker_mcp)?;
    crate::validate_executable(&runtime)?;
    crate::validate_role(&runtime, &role_profile)?;
    if definition.harness == HarnessId::ClaudeCode {
        runtime.skills = role_profile.skills.clone();
    }
    policy::evaluate(provider.as_str(), &runtime, &role_profile).admit()?;
    let selected_label = match &reference {
        CredentialRef::Named { label, .. } => Some(label.as_str()),
        _ => None,
    };
    let request: StartRequest = serde_json::from_value(json!({
        "runtime": provider.as_str(), "model": model, "profile": role.role_name,
        "task": "provider materialization", "workdir": workdir,
        "account": selected_label,
        "explicit_finish": role.worker_mcp,
    }))?;
    let config_sha256 = config
        .snapshot()?
        .get("sha256")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| invalid("v2 config snapshot lacks a digest"))?
        .to_owned();
    let otel = config.harnesses[&definition.harness]
        .otel
        .as_ref()
        .filter(|_| same_uid_otel(config_owner_uid));
    let watch = definition.harness == HarnessId::Codex
        && config.process_observation.watch_enabled
        && request.explicit_finish
        && !role.research_tools_only();
    let mut config = shared(config, role.worker_mcp)?;
    if watch && let Some(worker) = config.mcp.get_mut(agent_run_domain::worker::SERVER_NAME) {
        worker
            .env_from
            .push(agent_run_domain::worker::WATCH_ENV.into());
    }
    if role_profile
        .mcp
        .iter()
        .any(|name| !config.mcp.contains_key(name))
    {
        return Err(invalid(
            "frozen role references an unavailable MCP definition",
        ));
    }
    if definition.harness == HarnessId::ClaudeCode && !native {
        fs::private_dir(&home.join("claude-config"))?;
    }
    let native_model = offering.native_model.as_deref().unwrap_or(&offering.id);
    let opencode = opencode_provider_seal(catalog, definition, model)?;
    let (snapshot, digest) = materialize::materialize_provider(
        &config,
        &runtime,
        &request,
        &role_profile,
        home,
        app_home,
        definition,
        native_model,
        &config_sha256,
        opencode.as_ref(),
        worker_instructions.as_deref(),
        &role.skills,
        managed.as_ref(),
        pull_hook.as_ref(),
        otel,
    )?;
    Ok((snapshot, Sha256Digest::from_str(&digest)?))
}

/// Loads one sealed provider record after runtime-index verification and
/// rejects drift from the durable launch authority before credentials bind.
///
/// With `shared` the same original index proof runs through
/// [`materialize::verify_with_shared`], which additionally proves each mapped
/// root is exactly one whole-tree symlink to the object the registry bound
/// and that the shared tree's own content is unchanged; a private copy, a
/// dangling link or a foreign target is never accepted. Without it the home
/// verifies strictly as a private tree, exactly as before.
fn sealed(
    home: &Path,
    authority: &ResolvedLaunchAuthority,
    shared: Option<&SharedLaunchAssets>,
) -> Result<SealedProvider> {
    match shared {
        Some(assets) => materialize::verify_with_shared(
            home,
            authority.assets_sha256.as_str(),
            &assets.store_root,
            &assets.roots,
        )?,
        None => materialize::verify(home, authority.assets_sha256.as_str())?,
    };
    let raw = fs::Dir::open(home)?.read(Path::new("provider-launch.json"), 64 * 1024)?;
    let sealed: SealedProvider = serde_json::from_slice(&raw)
        .map_err(|_| invalid("sealed provider launch metadata is invalid"))?;
    if sealed.provider != authority.provider
        || sealed.harness != authority.harness
        || sealed.model != authority.model
        || sealed.connection != authority.connection
        || sealed.workdir != authority.workdir
        || sealed.profile != authority.profile
        || !sealed.binary.is_absolute()
    {
        return Err(invalid("sealed provider launch differs from authority"));
    }
    Ok(sealed)
}

/// Links the selected native Codex auth file only after immutable assets
/// verify. The link is deliberately outside the sealed asset manifest so a
/// later attempt can bind another account after session-owned cleanup.
fn bind_native_codex(
    reference: &CredentialRef,
    home: &Path,
    app_home: &Path,
    host: &BTreeMap<String, String>,
) -> Result<()> {
    let source = match reference {
        CredentialRef::Native(HarnessId::Codex) => host
            .get("CODEX_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                host.get("HOME")
                    .map(|value| PathBuf::from(value).join(".codex"))
            })
            .ok_or_else(|| invalid("native Codex home is unavailable"))?
            .join("auth.json"),
        CredentialRef::Named {
            harness: HarnessId::Codex,
            label,
        } => materialize::account_home(app_home, config::Adapter::Codex, label.as_str())
            .join("auth.json"),
        _ => return Err(invalid("selected account is not a native Codex login")),
    };
    materialize::Publisher::new(home)?.link("auth.json", &source)
}

/// Verified shared-store placement backing one sealed home's managed trees.
///
/// `store_root` is the trusted canonical shared-store root and `roots` maps
/// each indexed managed-root path to the shared tree the durable registry
/// bound when it was imported. The pair may only be built from a `committed`
/// registry row whose layout already proved through the registry's own
/// verifier: a missing, still-pending or corrupt row yields `None` and the
/// strict private-home verifier stays in force. Passing it never widens what
/// is accepted — the same original index bytes and hashes are checked, plus
/// the shared targets' physical integrity.
#[derive(Debug, Clone)]
pub struct SharedLaunchAssets {
    /// Canonical caller-owned shared store root.
    pub store_root: PathBuf,
    /// Indexed managed-root path to its bound shared tree reference.
    pub roots: BTreeMap<String, agent_run_platform::shared_assets::SharedTreeRef>,
}

/// Per-request harness options frozen with the admitted request.
///
/// `fast` asks the codex harness for its fast service tier; `output_schema`
/// asks the claude-code harness to answer as JSON matching the schema.
/// Admission rejects either on the other harness.
#[derive(Debug, Clone, Copy, Default)]
pub struct LaunchOptions<'a> {
    /// Codex fast service tier.
    pub fast: bool,
    /// Claude JSON answer schema.
    pub output_schema: Option<&'a serde_json::Map<String, serde_json::Value>>,
    /// Current validated configuration whose component build pins (Pool
    /// frontend and resident, Bridge hook, Run transport) this launch of a
    /// frozen managed role verifies. Role semantics stay frozen: see
    /// [`crate::managed_role::launch_build_pins`]. `None` uses the frozen pins.
    pub managed_builds: Option<&'a ProviderConfig>,
}

/// [`plan_selected_with`] with no per-request harness options and a strictly
/// private sealed home.
#[allow(clippy::too_many_arguments)]
pub fn plan_selected(
    config: &ProviderConfig,
    catalog: &ProviderCatalog,
    authority: &ResolvedLaunchAuthority,
    account: &AccountId,
    home: &Path,
    app_home: &Path,
    host: &BTreeMap<String, String>,
    reader: &impl CredentialReader,
    task: &str,
    resume_session: Option<&str>,
) -> Result<ProviderLaunchPlan> {
    plan_selected_with(
        config,
        catalog,
        authority,
        account,
        home,
        app_home,
        host,
        reader,
        task,
        resume_session,
        LaunchOptions::default(),
        None,
    )
}

/// Builds one attempt from verified immutable assets and the selected account.
/// Host worker capabilities and mode markers are discarded; the supervisor
/// supplies them after planning from the current attempt and frozen authority.
///
/// The caller supplies fresh task text, an optional exact native session id
/// and the admitted request's [`LaunchOptions`]; none can alter frozen
/// model, grants, connection, binary, or assets. `reader` resolves custom
/// credentials only into the child environment. Custom Claude bearer launches
/// explicitly blank the API-key variable to prevent native credential fallback,
/// and set `ANTHROPIC_CUSTOM_HEADERS` only from the sealed fixed headers, with
/// `{launch}` replaced by a fresh per-plan id; a host value is discarded.
/// An ordered native Claude binding refuses MCP environment grants that would
/// redirect its authentication, rather than silently changing those grants.
/// `shared` names the
/// committed shared-store placement of the home's managed trees, when the
/// registry recorded one; without it the sealed home verifies strictly as a
/// private tree. The returned plan always launches the sealed native binary
/// directly: agent-run adds no launch wrapper, so the shared store is guarded
/// by owner-only modes and by digest verification before each launch, never by
/// an OS-level write denial on the child or its descendants.
#[allow(clippy::too_many_arguments)]
pub fn plan_selected_with(
    config: &ProviderConfig,
    catalog: &ProviderCatalog,
    authority: &ResolvedLaunchAuthority,
    account: &AccountId,
    home: &Path,
    app_home: &Path,
    host: &BTreeMap<String, String>,
    reader: &impl CredentialReader,
    task: &str,
    resume_session: Option<&str>,
    options: LaunchOptions<'_>,
    shared_assets: Option<&SharedLaunchAssets>,
) -> Result<ProviderLaunchPlan> {
    let role = role_from_authority(authority, &authority.assets_sha256)?;
    let sealed = sealed(home, authority, shared_assets)?;
    if config.snapshot()?["sha256"] != sealed.config_sha256 {
        return Err(invalid("provider configuration changed since admission"));
    }
    let worker_instructions = if let Some(digest) = &sealed.worker_instructions_sha256 {
        let bytes = fs::Dir::open(home)?.read(
            Path::new(WORKER_INSTRUCTIONS_ASSET),
            WORKER_INSTRUCTIONS_SEALED_MAX,
        )?;
        if fs::sha256(&bytes) != digest.as_str() {
            return Err(invalid(
                "sealed worker instructions differ from launch metadata",
            ));
        }
        Some(
            String::from_utf8(bytes)
                .map_err(|_| invalid("sealed worker instructions are not UTF-8"))?,
        )
    } else {
        None
    };
    if task.trim().is_empty() || resume_session.is_some_and(|id| id.is_empty()) {
        return Err(invalid("provider task or resume session is empty"));
    }
    if !authority.eligible_accounts.contains(account) {
        return Err(invalid("selected account is outside frozen authority"));
    }
    let definition = catalog
        .provider(&authority.provider)
        .ok_or_else(|| invalid("unknown provider"))?;
    if definition.harness != authority.harness || definition.connection != authority.connection {
        return Err(invalid("provider connection changed since admission"));
    }
    if opencode_provider_seal(catalog, definition, &authority.model)? != sealed.opencode {
        return Err(invalid(
            "OpenCode provider mapping or credential reference changed since sealing",
        ));
    }
    let connection = definition
        .connection_for(account, &authority.model)
        .ok_or_else(|| invalid("account is not bound to the provider model"))?;
    let reference = credential_reference(catalog, &authority.provider, &authority.model, account)?;
    if !sealed
        .restrictions
        .iter()
        .all(|restriction| role.required_constraints.contains(restriction))
    {
        return Err(invalid("sealed model restriction is absent from role"));
    }
    let runtime = runtime(config, sealed.harness, &authority.model)?;
    crate::validate_executable(&runtime)?;
    crate::validate_role(&runtime, &profile(&role))?;
    policy::evaluate(authority.provider.as_str(), &runtime, &profile(&role)).admit()?;
    let selected_label = match &reference {
        CredentialRef::Named { label, .. } => Some(label.as_str()),
        _ => None,
    };
    // The supervisor injects the worker capability after planning. Only user
    // MCP environment declarations are sourced from the host; a worker must
    // never inherit another attempt's capability from an upstream environment.
    let mut environment_profile = profile(&role);
    if role.worker_mcp {
        environment_profile
            .mcp
            .retain(|name| name != agent_run_domain::worker::SERVER_NAME);
    }
    let shared_config = shared(config, false)?;
    let mut environment = materialize::environment_with_host(
        &shared_config,
        &runtime,
        &environment_profile,
        home,
        selected_label,
        app_home,
        host,
    )?;
    // Only the supervisor may install this attempt's worker capability and
    // launch correlation. Never forward an upstream worker's environment, and
    // never the supervisor's own system writer/operator sockets: no harness
    // or tool process uses them (the worker endpoint is its own variable).
    environment.retain(|name, _| {
        !crate::worker_scope::is_private_launch_name(name) && name != "AGENT_RUN_LAUNCH_ID"
    });
    if definition.ordered_accounts
        && sealed.harness == HarnessId::ClaudeCode
        && matches!(connection, ProviderConnection::Native)
    {
        let provider_environment = [
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_MODEL",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_CUSTOM_HEADERS",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
        ];
        if environment_profile.mcp.iter().any(|server| {
            config.mcp.get(server).is_some_and(|mcp| {
                mcp.env_from
                    .iter()
                    .any(|name| provider_environment.contains(&name.as_str()))
            })
        }) {
            return Err(invalid(
                "native Claude authentication conflicts with selected MCP environment",
            ));
        }
        for name in provider_environment {
            environment.remove(name);
        }
    }
    let host_home = host
        .get("HOME")
        .cloned()
        .ok_or_else(|| invalid("HOME is unavailable"))?;
    environment.insert(
        "HOME".into(),
        if sealed.harness == HarnessId::ClaudeCode && matches!(reference, CredentialRef::Native(_))
        {
            host_home
        } else {
            home.to_string_lossy().into_owned()
        },
    );
    match (connection, &reference, sealed.harness) {
        (_, _, HarnessId::OpenCode) if sealed.opencode.is_some() => {}
        (
            ProviderConnection::Native,
            CredentialRef::Environment(_) | CredentialRef::File(_) | CredentialRef::Keychain { .. },
            HarnessId::OpenCode,
        ) => {
            environment.insert("OPENCODE_API_KEY".into(), reader.read(&reference)?);
        }
        (ProviderConnection::Native, CredentialRef::Native(harness), _)
        | (ProviderConnection::Native, CredentialRef::Named { harness, .. }, _)
            if *harness == sealed.harness => {}
        (
            ProviderConnection::Custom { endpoint, .. },
            CredentialRef::Environment(_) | CredentialRef::File(_) | CredentialRef::Keychain { .. },
            HarnessId::Codex,
        ) => {
            environment.insert("AGENT_RUN_PROVIDER_TOKEN".into(), reader.read(&reference)?);
            // The sealed Codex config names this env key and excludes it from tool shells.
            let _ = endpoint;
        }
        (
            ProviderConnection::Custom {
                endpoint,
                auth_header,
                ..
            },
            CredentialRef::Environment(_) | CredentialRef::File(_) | CredentialRef::Keychain { .. },
            HarnessId::ClaudeCode,
        ) => {
            // Only the sealed fixed headers may reach the gateway; a host
            // value is never inherited. `{launch}` is unique to this plan.
            match connection.render_custom_headers(&uuid::Uuid::new_v4().simple().to_string()) {
                Some(headers) => {
                    environment.insert("ANTHROPIC_CUSTOM_HEADERS".into(), headers);
                }
                None => {
                    environment.remove("ANTHROPIC_CUSTOM_HEADERS");
                }
            }
            environment.insert(
                "CLAUDE_CONFIG_DIR".into(),
                home.join("claude-config").to_string_lossy().into_owned(),
            );
            environment.insert("ANTHROPIC_BASE_URL".into(), endpoint.clone());
            environment.remove("ANTHROPIC_AUTH_TOKEN");
            environment.remove("ANTHROPIC_API_KEY");
            if *auth_header == agent_run_domain::CredentialHeader::Bearer {
                // An absent API key allows Claude to fall back to saved credentials.
                environment.insert("ANTHROPIC_API_KEY".into(), String::new());
            }
            environment.insert(
                match auth_header {
                    agent_run_domain::CredentialHeader::Bearer => "ANTHROPIC_AUTH_TOKEN",
                    agent_run_domain::CredentialHeader::XApiKey => "ANTHROPIC_API_KEY",
                }
                .into(),
                reader.read(&reference)?,
            );
            environment.insert("ANTHROPIC_MODEL".into(), sealed.native_model.clone());
        }
        _ => {
            return Err(invalid(
                "credential reference is incompatible with provider connection",
            ));
        }
    }
    if sealed.harness == HarnessId::Codex {
        if matches!(connection, ProviderConnection::Native) {
            bind_native_codex(&reference, home, app_home, host)?;
        }
        environment.insert("CODEX_HOME".into(), home.to_string_lossy().into_owned());
    } else if sealed.harness == HarnessId::ClaudeCode
        && let CredentialRef::Named { label, .. } = &reference
    {
        environment.insert(
            "CLAUDE_CONFIG_DIR".into(),
            materialize::claude_account_config(app_home, &runtime.home, label.as_str())?
                .to_string_lossy()
                .into_owned(),
        );
    }
    // A new launch of the frozen managed role verifies the current component
    // builds; any semantic difference in `managed_builds` is refused.
    let launch_builds = match options.managed_builds {
        Some(current) if crate::managed_role::selects(config, &role) => Some(
            crate::managed_role::launch_build_pins(config, current, sealed.harness)?,
        ),
        _ => None,
    };
    let managed = crate::managed_role::select(
        launch_builds.as_ref().unwrap_or(config),
        sealed.harness,
        &role,
        role.worker_mcp,
    )?;
    let mut launch_profile = profile(&role);
    let args = if sealed.harness == HarnessId::OpenCode {
        append_worker_instructions(&mut launch_profile.body, worker_instructions.as_deref());
        crate::opencode::model_ref(&sealed.native_model)?;
        let selected_key = if sealed.opencode.is_none()
            && matches!(
                reference,
                CredentialRef::Environment(_)
                    | CredentialRef::File(_)
                    | CredentialRef::Keychain { .. }
            ) {
            environment.remove("OPENCODE_API_KEY")
        } else {
            None
        };

        environment.retain(|name, _| !name.starts_with("OPENCODE_") && !name.starts_with("XDG_"));
        if let Some(key) = selected_key {
            environment.insert("OPENCODE_API_KEY".into(), key);
        }
        if sealed.opencode.is_some() {
            let key = read_opencode_provider_key(reader, &reference)?;
            if let CredentialRef::Environment(source_name) = &reference {
                environment.remove(source_name);
            }
            environment.retain(|_, value| value != &key);
            // Add the credential after all host environment filtering. Stock
            // OpenCode 2.3.0 exposes it to its tools under this one name.
            environment.insert(crate::opencode::PROVIDER_KEY_ENV.into(), key);
        }
        let data = home.join("opencode-data");
        for (name, relative) in [
            ("OPENCODE_DATA_ROOT", "opencode-data"),
            ("XDG_DATA_HOME", "opencode-data"),
            ("XDG_CACHE_HOME", "opencode-cache"),
            ("XDG_STATE_HOME", "opencode-state"),
            ("XDG_CONFIG_HOME", "opencode-config"),
            ("OPENCODE_CONFIG_DIR", "opencode-config"),
        ] {
            environment.insert(
                name.into(),
                home.join(relative).to_string_lossy().into_owned(),
            );
        }
        environment.insert("HOME".into(), home.to_string_lossy().into_owned());
        environment.insert(
            "OPENCODE_DB".into(),
            data.join("opencode.db").to_string_lossy().into_owned(),
        );
        environment.insert(
            "OPENCODE_CONFIG".into(),
            home.join("opencode.json").to_string_lossy().into_owned(),
        );
        environment.insert("OPENCODE_CONFIG_PROJECT_DISABLE".into(), "true".into());
        environment.insert(
            "OPENCODE_PASSWORD".into(),
            format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            ),
        );
        vec![
            "serve".into(),
            "--stdio".into(),
            "--port".into(),
            "0".into(),
            "--hostname".into(),
            "127.0.0.1".into(),
            "--log-level".into(),
            "error".into(),
        ]
    } else if sealed.harness == HarnessId::Codex {
        // The same fast-tier overrides the historical codex launch uses.
        let mut args: Vec<String> = Vec::new();
        if options.fast {
            args.extend([
                "-c".into(),
                "service_tier=fast".into(),
                "-c".into(),
                "features.fast_mode=true".into(),
            ]);
        }
        args.push("app-server".into());
        args
    } else {
        let mut prompt = role.prompt.clone();
        append_worker_instructions(&mut prompt, worker_instructions.as_deref());
        if let Some(schema) = options.output_schema {
            // The same schema instruction the historical Claude stream uses.
            prompt.push_str(&format!(
                "\n\nReturn only JSON matching this schema: {}",
                serde_json::to_string(schema)?
            ));
        }
        claude_args(
            &sealed,
            &role,
            home,
            authority.effort.as_deref(),
            resume_session,
            prompt,
            managed.as_ref(),
        )?
    };
    Ok(ProviderLaunchPlan {
        launch: LaunchPlan {
            binary: sealed.binary.clone(),
            args,
            cwd: authority.workdir.clone(),
            environment,
            initial_input: (sealed.harness == HarnessId::ClaudeCode).then(|| format!(
                "{}\n", json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":task}]}})
            )),
        },
        native_model: sealed.native_model,
        runtime,
        profile: launch_profile,
        role,
    })
}

/// Directory covered by Claude Code's native edit tools for a writable role.
pub fn claude_edit_root(write: bool, workdir: &Path) -> Option<&Path> {
    write.then_some(workdir)
}

/// Builds Claude's partial-message stream with input replay acknowledgements,
/// the sealed model, effective system prompt, role grants, MCP/plugin assets and exact resume id.
/// Replay frames let the shared runner correlate coalesced input batches without
/// changing permissions, model selection or the public agent identity.
fn claude_args(
    sealed: &SealedProvider,
    role: &ResolvedRolePlan,
    home: &Path,
    effort: Option<&str>,
    resume_session: Option<&str>,
    prompt: String,
    managed: Option<&crate::managed_role::Selection>,
) -> Result<Vec<String>> {
    let research = role.research_tools_only();
    let mut tools = if research {
        vec![]
    } else {
        vec!["Read", "Grep", "Glob"]
    };
    if !research && !role.skills.is_empty() {
        tools.push("Skill");
    }
    if role.write {
        tools.extend(["Edit", "Write", "NotebookEdit", "Bash"]);
    }
    if role.network {
        tools.extend(["WebFetch", "WebSearch"]);
    }
    // Native subagents are a frozen per-role opt-in; research roles refuse it
    // at resolution and managed roles keep their own closed inventory.
    if role.subagents && !research && sealed.harness == HarnessId::ClaudeCode {
        tools.push("Agent");
    }
    let mut allowed = tools
        .iter()
        .map(|tool| {
            if matches!(*tool, "Edit" | "Write" | "NotebookEdit")
                && let Some(root) = claude_edit_root(role.write, &sealed.workdir)
            {
                format!("{tool}({}/**)", root.display())
            } else {
                (*tool).to_owned()
            }
        })
        .collect::<Vec<_>>();
    allowed.extend(role.mcp.iter().map(|server| format!("mcp__{}", server.id)));
    if role.worker_mcp {
        allowed.push(format!("mcp__{}", agent_run_domain::worker::SERVER_NAME));
    }
    let denied = if research {
        "Bash,Agent,Task,Skill,Read,Grep,Glob,Edit,Write,NotebookEdit".into()
    } else if role.network {
        String::new()
    } else {
        "WebFetch,WebSearch".into()
    };
    let mut args = vec![
        "--print".into(),
        "--output-format".into(),
        "stream-json".into(),
        "--include-partial-messages".into(),
        "--replay-user-messages".into(),
        "--input-format".into(),
        "stream-json".into(),
        "--verbose".into(),
        "--model".into(),
        sealed.native_model.clone(),
        "--permission-mode".into(),
        if role.write { "acceptEdits" } else { "default" }.into(),
        "--setting-sources".into(),
        "".into(),
        "--strict-mcp-config".into(),
        "--settings".into(),
        home.join("settings.json").to_string_lossy().into_owned(),
    ];
    for root in &role.read_roots {
        args.extend(["--add-dir".into(), root.to_string_lossy().into_owned()]);
    }
    if let Some(selection) = managed {
        args.extend(
            crate::managed_role::claude_tool_arguments(&selection.inventory)?
                .into_iter()
                .filter(|arg| arg != "--strict-mcp-config"),
        );
    } else {
        args.extend([
            "--tools".into(),
            tools.join(","),
            "--allowedTools".into(),
            allowed.join(","),
            "--disallowedTools".into(),
            denied,
        ]);
    }
    if !role.mcp.is_empty() || role.worker_mcp {
        args.extend([
            "--mcp-config".into(),
            home.join("mcp/mcp-config.json")
                .to_string_lossy()
                .into_owned(),
        ]);
    }
    if research {
        args.extend([
            "--restricted".into(),
            "--disable-slash-commands".into(),
            "--no-chrome".into(),
        ]);
    }
    for plugin in sealed
        .plugin_paths
        .iter()
        .filter(|_| !research && managed.is_none())
    {
        args.extend(["--plugin-dir".into(), plugin.to_string_lossy().into_owned()]);
    }
    if let Some(effort) = effort {
        args.extend(["--effort".into(), effort.into()]);
    }
    args.extend(["--append-system-prompt".into(), prompt]);
    if let Some(session) = resume_session {
        args.extend(["--resume".into(), session.into()]);
    } else {
        args.extend(["--session-id".into(), uuid::Uuid::new_v4().to_string()]);
    }
    Ok(args)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Where a launch must not register with Bridge, a shadow generation is
    /// left out and Bridge delivery is refused instead of dropping the brief.
    #[test]
    fn a_launch_without_the_pull_hook_never_loses_its_brief_silently() {
        let hook = || {
            Some(Hook {
                event: "SessionStart".into(),
                command: vec!["/opt/bridge-hook".into()],
                matcher: None,
            })
        };
        for (hook, delivery, accepted) in [
            (None, BriefDelivery::Run, true),
            (hook(), BriefDelivery::Run, true),
            (None, BriefDelivery::Bridge, true),
            (hook(), BriefDelivery::Bridge, false),
        ] {
            let result = without_pull_hook(hook, delivery);
            assert_eq!(result.is_ok(), accepted);
            assert!(result.is_err() || result.unwrap().is_none());
        }
    }
}
