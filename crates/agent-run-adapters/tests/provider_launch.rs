//! Fake-engine evidence for configured provider materialization and launch.

use agent_run_adapters::{
    authorized_request::CredentialReader,
    provider::{effective_skill_sources, materialize_selected, plan_selected},
};
use agent_run_config::{
    profiles::Profile,
    provider_config::ProviderConfig,
    role_plan::{
        ResolvedRolePlan, resolve_role_plan, resolve_role_plan_with_sources, tree_revision,
    },
};
use agent_run_domain::{
    CredentialRef, Result, Sha256Digest,
    catalog::{
        AccountRecord, AccountStatus, HarnessId, ProviderCatalog, ProviderId,
        ResolvedLaunchAuthority,
    },
    domain::Constraint,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::Command,
};

/// Supplies a synthetic selected credential without reading a host store.
struct FakeReader;

impl CredentialReader for FakeReader {
    /// Returns a test value for an explicit environment-store reference.
    fn read(&self, reference: &CredentialRef) -> Result<String> {
        assert_eq!(reference.kind(), "environment");
        Ok("synthetic-secret".into())
    }
}

/// Writes an executable that reports safe argv and gateway metadata only.
fn fake_engine(root: &Path) -> String {
    let path = root.join("fake-engine");
    fs::write(&path, "#!/bin/sh\nprintf '%s\\n' \"$@\"\nprintf '%s\\n' \"$ANTHROPIC_BASE_URL\" \"$ANTHROPIC_MODEL\"\n").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    path.to_string_lossy().into_owned()
}

/// Parses explicit native Codex and custom Codex/Claude providers.
fn config(root: &Path, binary: &str) -> ProviderConfig {
    ProviderConfig::parse(
        &format!(
            r#"
schema_version = 2
[harnesses.codex]
binary = "{binary}"
home = "{root}/codex"
[harnesses.claude-code]
binary = "{binary}"
home = "{root}/claude"
[providers.codex-plus]
harness = "codex"
connection = {{ kind = "native" }}
auth_family = "openai"
limits_source = "none"
[[providers.codex-plus.models]]
id = "gpt"
native_model = "gpt-native"
[[providers.codex-plus.bindings]]
label = "work"
account = "acct-native"
[[providers.codex-plus.bindings]]
label = "other"
account = "acct-native-b"
[providers.codex-gateway]
harness = "codex"
connection = {{ kind = "custom", endpoint = "https://openai.example/v1", protocol = "responses" }}
auth_family = "openai"
limits_source = "none"
[[providers.codex-gateway.models]]
id = "gpt"
native_model = "gpt-custom"
[[providers.codex-gateway.bindings]]
label = "gateway"
account = "acct-openai"
[providers.claude-main]
harness = "claude-code"
connection = {{ kind = "native" }}
auth_family = "anthropic"
limits_source = "none"
[[providers.claude-main.models]]
id = "sonnet"
native_model = "claude-sonnet"
[[providers.claude-main.bindings]]
label = "global"
account = "acct-claude"
[providers.glm-any]
harness = "claude-code"
connection = {{ kind = "custom", endpoint = "https://gateway.example/api", protocol = "messages" }}
auth_family = "anthropic"
limits_source = "exec"
collector = {{ command = "/bin/true" }}
[[providers.glm-any.models]]
id = "glm"
native_model = "glm-5.3[1m]"
restrictions = ["web_tools_disabled"]
[[providers.glm-any.bindings]]
label = "work"
account = "acct-glm"
"#,
            root = root.display()
        ),
        root,
    )
    .unwrap()
}

/// Resolves only nonsecret fake references against the provider declarations.
fn catalog(config: &ProviderConfig) -> ProviderCatalog {
    let accounts = [
        ("acct-native", "openai", "named:codex:work"),
        ("acct-native-b", "openai", "named:codex:other"),
        ("acct-openai", "openai", "env:FAKE_OPENAI_KEY"),
        ("acct-claude", "anthropic", "native:claude-code"),
        ("acct-glm", "anthropic", "env:FAKE_TOKEN"),
    ]
    .into_iter()
    .map(|(id, family, reference)| AccountRecord {
        account_id: id.parse().unwrap(),
        auth_family: family.parse().unwrap(),
        secret_ref: reference.parse().unwrap(),
        status: AccountStatus::Enabled,
    })
    .collect();
    config.resolve_catalog(accounts).unwrap()
}

/// Freezes a read-only canonical role carrying the configured model restriction.
fn role(root: &Path, network: bool) -> ResolvedRolePlan {
    let profile = Profile {
        name: "review".into(),
        body: "Review safely.".into(),
        write: false,
        network,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: false,
    };
    resolve_role_plan(&profile, root, &BTreeMap::new(), "account", Some("work")).unwrap()
}

/// Restricted research excludes global command-capable MCP declarations,
/// materializes no plugin execution path and exposes native web plus reports.
/// Ordinary role materialization remains covered by the existing golden cases.
#[test]
fn research_native_plans_remove_command_and_inherited_tools() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    for harness in config.harnesses.values_mut() {
        harness.hooks.push(agent_run_config::config::Hook {
            event: "SessionStart".into(),
            command: vec!["/usr/bin/false".into()],
            matcher: None,
        });
    }
    config.mcp.insert(
        "execution".into(),
        serde_json::from_value(serde_json::json!({
            "transport":"stdio","command":"/usr/bin/true","args":[],"env_from":[],"approval_mode":"auto","global":true
        }))
        .unwrap(),
    );
    let account_home = agent_run_adapters::materialize::account_home(
        &root,
        agent_run_config::config::Adapter::Codex,
        "work",
    );
    fs::create_dir_all(&account_home).unwrap();
    fs::write(account_home.join("auth.json"), "{}\n").unwrap();
    fs::set_permissions(
        account_home.join("auth.json"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let catalog = catalog(&config);
    let profile = Profile {
        name: "research".into(),
        body: "Search, retrieve primary sources and save_report.".into(),
        write: false,
        network: true,
        revision: "research-reports-v1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::ResearchToolsOnly]),
        subagents: false,
    };
    let legacy: agent_run_domain::domain::StartRequest = serde_json::from_value(serde_json::json!({
        "runtime":"legacy","model":"sonnet","profile":"research","task":"Research","workdir":root
    })).unwrap();
    let legacy_runtime = agent_run_adapters::provider::runtime(
        &config,
        agent_run_domain::HarnessId::ClaudeCode,
        "sonnet",
    )
    .unwrap();
    assert!(
        agent_run_adapters::validate(&legacy, &legacy_runtime, &profile)
            .unwrap_err()
            .to_string()
            .contains("schema-2 provider launch")
    );
    let role = resolve_role_plan(&profile, &root, &config.mcp, "global", None).unwrap();
    assert!(role.mcp.is_empty());
    for (provider, model, account) in [
        ("codex-plus", "gpt", "acct-native"),
        ("claude-main", "sonnet", "acct-claude"),
    ] {
        let home = root.join(provider);
        let provider: ProviderId = provider.parse().unwrap();
        let account_id = account.parse().unwrap();
        let materialized = materialize_selected(
            &config,
            &catalog,
            &provider,
            model,
            &account_id,
            &role,
            &root,
            &home,
            &root,
        );
        let (_, digest) = materialized.unwrap();
        let authority = make_authority(&catalog, &provider, model, &role, &root, digest, account);
        let plan = plan_selected(
            &config,
            &catalog,
            &authority,
            &account_id,
            &home,
            &root,
            &BTreeMap::from([("HOME".into(), root.display().to_string())]),
            &FakeReader,
            "bounded research",
            None,
        )
        .unwrap();
        assert!(plan.launch.args.iter().all(|arg| arg != "--plugin-dir"));
        if provider.as_str() == "codex-plus" {
            let native: toml::Value =
                toml::from_str(&fs::read_to_string(home.join("config.toml")).unwrap()).unwrap();
            let native = serde_json::to_value(native).unwrap();
            agent_run_adapters::codex::verify_research_config(
                &serde_json::json!({"config":native}),
                false,
            )
            .unwrap();
            assert_eq!(native["tools"]["view_image"], false);
            assert_eq!(native["mcp_servers"].as_object().unwrap().len(), 1);
            let worker = &native["mcp_servers"]["agent_run_worker"];
            assert_eq!(worker["required"], true);
            assert!(
                worker["env_vars"]
                    .as_array()
                    .unwrap()
                    .contains(&serde_json::json!(agent_run_domain::worker::RESEARCH_ENV))
            );
            assert!(native.get("hooks").is_none());
            assert_eq!(plan.launch.args, ["app-server"]);
            continue;
        }
        let value = |flag: &str| {
            plan.launch.args[plan.launch.args.iter().position(|arg| arg == flag).unwrap() + 1]
                .clone()
        };
        assert_eq!(value("--tools"), "WebFetch,WebSearch");
        assert!(value("--disallowedTools").contains("Bash"));
        assert!(plan.launch.args.iter().any(|arg| arg == "--restricted"));
        assert!(
            plan.launch
                .args
                .iter()
                .any(|arg| arg == "--disable-slash-commands")
        );
    }
}

/// Historical role payloads do not acquire a worker MCP when materialized by
/// a newer executable; both native harness config formats keep that boundary.
#[test]
fn historical_role_keeps_worker_channel_absent() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let config = config(root, &fake_engine(root));
    let catalog = catalog(&config);
    let mut payload = role(root, false).to_payload();
    let seed = payload.as_object_mut().unwrap();
    seed.remove("worker_mcp");
    seed.remove("config_revision");
    payload["config_revision"] =
        serde_json::json!(agent_run_domain::canonical::sha256_hex(&payload, true));
    let historical = ResolvedRolePlan::from_payload(&payload).unwrap();
    assert!(!historical.worker_mcp);
    for (provider, model, account) in [
        ("codex-plus", "gpt", "acct-native"),
        ("claude-main", "sonnet", "acct-claude"),
    ] {
        let run_home = root.join(provider);
        materialize_selected(
            &config,
            &catalog,
            &provider.parse().unwrap(),
            model,
            &account.parse().unwrap(),
            &historical,
            root,
            &run_home,
            root,
        )
        .unwrap();
        assert!(!run_home.join("mcp/mcp-config.json").exists());
        if provider == "codex-plus" {
            assert!(
                !fs::read_to_string(run_home.join("config.toml"))
                    .unwrap()
                    .contains("agent_run_worker")
            );
        }
    }
}

/// Claude Code providers admit every plugin skill declared by the frozen role
/// and still refuse an undeclared skill shipped by the same plugin.
#[test]
fn claude_provider_uses_frozen_role_as_plugin_skill_allowlist() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let plugin = root.join("routing-plugin");
    fs::create_dir_all(plugin.join(".claude-plugin")).unwrap();
    fs::write(
        plugin.join(".claude-plugin/plugin.json"),
        serde_json::json!({"name":"routing-plugin","version":"1.0.0"}).to_string(),
    )
    .unwrap();
    fs::create_dir_all(plugin.join("skills/plugin-review")).unwrap();
    fs::write(plugin.join("skills/plugin-review/SKILL.md"), "Review.").unwrap();
    let skills = root.join("skills/plugin-review");
    fs::create_dir_all(&skills).unwrap();
    fs::write(skills.join("SKILL.md"), "Review.").unwrap();

    let mut config = config(root, &fake_engine(root));
    config
        .harnesses
        .get_mut(&HarnessId::ClaudeCode)
        .unwrap()
        .plugins
        .push(plugin);
    let catalog = catalog(&config);
    let mut profile = Profile {
        name: "review".into(),
        body: "Review safely.".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec!["plugin-review".into()],
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: false,
    };
    let role = resolve_role_plan(
        &profile,
        &root.join("skills"),
        &BTreeMap::new(),
        "account",
        Some("work"),
    )
    .unwrap();
    for (provider, model, account) in [
        ("claude-main", "sonnet", "acct-claude"),
        ("glm-any", "glm", "acct-glm"),
    ] {
        let run_home = root.join(format!("{provider}-plugin-run"));
        let (snapshot, _) = materialize_selected(
            &config,
            &catalog,
            &provider.parse().unwrap(),
            model,
            &account.parse().unwrap(),
            &role,
            root,
            &run_home,
            root,
        )
        .unwrap();
        assert_eq!(snapshot.plugin_paths.len(), 1);
    }

    profile.skills.clear();
    let missing = resolve_role_plan(
        &profile,
        &root.join("skills"),
        &BTreeMap::new(),
        "account",
        Some("work"),
    )
    .unwrap();
    let error = materialize_selected(
        &config,
        &catalog,
        &"claude-main".parse().unwrap(),
        "sonnet",
        &"acct-claude".parse().unwrap(),
        &missing,
        root,
        &root.join("missing-plugin-skill-run"),
        root,
    )
    .unwrap_err();
    assert!(error.to_string().contains("unlisted: plugin-review"));
}

/// Constructs launch authority only after the runtime assets have been sealed.
fn make_authority(
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    role: &ResolvedRolePlan,
    root: &Path,
    digest: Sha256Digest,
    account: &str,
) -> ResolvedLaunchAuthority {
    let definition = catalog.provider(provider).unwrap();
    ResolvedLaunchAuthority {
        provider: provider.clone(),
        harness: definition.harness,
        connection: definition.connection.clone(),
        model: model.into(),
        effort: None,
        profile: role.role_name.clone(),
        workdir: root.into(),
        role_payload: role.to_payload(),
        assets_sha256: digest,
        eligible_accounts: vec![account.parse().unwrap()],
    }
}

/// Runs a fake child with its planned environment and captures only safe output.
fn run_fake(plan: &agent_run_adapters::LaunchPlan) -> String {
    let output = Command::new(&plan.binary)
        .args(&plan.args)
        .current_dir(&plan.cwd)
        .env_clear()
        .envs(&plan.environment)
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap()
}

/// An ordered Claude provider keeps API and named-login credentials bound to
/// their own connection while retaining one sealed role and runtime home.
#[test]
fn ordered_claude_bindings_keep_connections_and_credentials_separate() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let binary = fake_engine(&root);
    let config = ProviderConfig::parse(
        &format!(
            r#"
schema_version = 2
[harnesses.codex]
binary = "{binary}"
home = "{root}/codex"
[harnesses.claude-code]
binary = "{binary}"
home = "{root}/claude"
[providers.claude-queue]
harness = "claude-code"
connection = {{ kind = "custom", endpoint = "https://gateway.example/api", protocol = "messages" }}
auth_family = "anthropic"
limits_source = "none"
ordered_accounts = true
[[providers.claude-queue.models]]
id = "sonnet"
[[providers.claude-queue.bindings]]
label = "api"
account = "acct-api"
priority_multiplier = 2.0
[[providers.claude-queue.bindings]]
label = "subscription"
account = "acct-sub"
connection = {{ kind = "native" }}
"#,
            root = root.display()
        ),
        &root,
    )
    .unwrap();
    let accounts = [
        ("acct-api", "env:FAKE_TOKEN"),
        ("acct-sub", "named:claude-code:subscription"),
    ]
    .into_iter()
    .map(|(id, reference)| AccountRecord {
        account_id: id.parse().unwrap(),
        auth_family: "anthropic".parse().unwrap(),
        secret_ref: reference.parse().unwrap(),
        status: AccountStatus::Enabled,
    })
    .collect();
    let catalog = config.resolve_catalog(accounts).unwrap();
    let provider: ProviderId = "claude-queue".parse().unwrap();
    let api = "acct-api".parse().unwrap();
    let subscription: agent_run_domain::catalog::AccountId = "acct-sub".parse().unwrap();
    let role = role(&root, false);
    let home = root.join("run");
    let (_, digest) = materialize_selected(
        &config, &catalog, &provider, "sonnet", &api, &role, &root, &home, &root,
    )
    .unwrap();
    let mut authority = make_authority(
        &catalog, &provider, "sonnet", &role, &root, digest, "acct-api",
    );
    authority.eligible_accounts.push(subscription.clone());
    let host = BTreeMap::from([
        ("HOME".into(), root.display().to_string()),
        ("ANTHROPIC_BASE_URL".into(), "https://stale.example".into()),
        ("ANTHROPIC_MODEL".into(), "stale-model".into()),
        ("ANTHROPIC_API_KEY".into(), "stale-api-key".into()),
        ("ANTHROPIC_AUTH_TOKEN".into(), "stale-auth-token".into()),
        ("ANTHROPIC_CUSTOM_HEADERS".into(), "stale-header".into()),
        ("CLAUDE_CODE_USE_BEDROCK".into(), "1".into()),
    ]);
    let plan = |account| {
        plan_selected(
            &config,
            &catalog,
            &authority,
            account,
            &home,
            &root,
            &host,
            &FakeReader,
            "fixture task",
            None,
        )
        .unwrap()
    };
    let api_plan = plan(&api);
    assert_eq!(
        api_plan.launch.environment["ANTHROPIC_BASE_URL"],
        "https://gateway.example/api"
    );
    assert_eq!(
        api_plan.launch.environment["ANTHROPIC_AUTH_TOKEN"],
        "synthetic-secret"
    );
    let native_plan = plan(&subscription);
    assert_eq!(
        native_plan.launch.environment["CLAUDE_CONFIG_DIR"],
        root.join("accounts/claude/subscription/claude-config")
            .display()
            .to_string()
    );
    for name in [
        "ANTHROPIC_BASE_URL",
        "ANTHROPIC_MODEL",
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_CUSTOM_HEADERS",
        "CLAUDE_CODE_USE_BEDROCK",
    ] {
        assert!(!native_plan.launch.environment.contains_key(name), "{name}");
    }
    assert!(
        agent_run_adapters::authorized_request::AuthorizedRequest::new(
            &catalog,
            &provider,
            "sonnet",
            &subscription
        )
        .is_err()
    );
    assert!(
        agent_run_adapters::authorized_request::AuthorizedRequest::new(
            &catalog, &provider, "sonnet", &api
        )
        .is_ok()
    );

    // A selected MCP that explicitly needs the same API variable cannot be
    // silently broken or allowed to redirect the subscription's authentication.
    let mut conflict_config = config.clone();
    conflict_config.mcp.insert(
        "needs-api".into(),
        agent_run_config::config::Mcp {
            transport: "stdio".into(),
            command: "/bin/true".into(),
            args: vec![],
            env_from: vec!["ANTHROPIC_API_KEY".into()],
            approval_mode: "auto".into(),
            global: false,
            allowed_tools: None,
        },
    );
    let conflict_catalog = conflict_config
        .resolve_catalog(vec![
            catalog.account(&api).unwrap().clone(),
            catalog.account(&subscription).unwrap().clone(),
        ])
        .unwrap();
    let profile = Profile {
        name: "review".into(),
        body: "Review safely.".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec!["needs-api".into()],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: false,
    };
    let conflict_role = resolve_role_plan(
        &profile,
        &root,
        &conflict_config.mcp,
        "account",
        Some("api"),
    )
    .unwrap();
    let conflict_home = root.join("conflict-run");
    let (_, digest) = materialize_selected(
        &conflict_config,
        &conflict_catalog,
        &provider,
        "sonnet",
        &api,
        &conflict_role,
        &root,
        &conflict_home,
        &root,
    )
    .unwrap();
    let mut conflict_authority = make_authority(
        &conflict_catalog,
        &provider,
        "sonnet",
        &conflict_role,
        &root,
        digest,
        "acct-api",
    );
    conflict_authority
        .eligible_accounts
        .push(subscription.clone());
    let error = plan_selected(
        &conflict_config,
        &conflict_catalog,
        &conflict_authority,
        &subscription,
        &conflict_home,
        &root,
        &host,
        &FakeReader,
        "fixture task",
        None,
    )
    .err()
    .expect("conflicting MCP credentials must refuse");
    assert!(
        error
            .to_string()
            .contains("conflicts with selected MCP environment"),
        "{error}"
    );
}

/// Named native Codex retains its auth bridge and never selects API-key mode.
#[test]
fn native_provider_keeps_login_and_model_alias() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let config = config(root, &fake_engine(root));
    let catalog = catalog(&config);
    let role = role(root, false);
    let auth = root.join("accounts/codex/work/auth.json");
    fs::create_dir_all(auth.parent().unwrap()).unwrap();
    fs::write(&auth, "{}").unwrap();
    let provider: ProviderId = "codex-plus".parse().unwrap();
    let account = "acct-native".parse().unwrap();
    let run_home = root.join("native-run");
    let (_, digest) = materialize_selected(
        &config, &catalog, &provider, "gpt", &account, &role, root, &run_home, root,
    )
    .unwrap();
    assert!(!run_home.join("auth.json").exists());
    let mut authority = make_authority(
        &catalog,
        &provider,
        "gpt",
        &role,
        root,
        digest,
        "acct-native",
    );
    authority
        .eligible_accounts
        .push("acct-native-b".parse().unwrap());
    let plan = plan_selected(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &BTreeMap::from([
            ("HOME".into(), root.to_string_lossy().into_owned()),
            ("AGENT_RUN_WORKER_HOME".into(), "/stale/home".into()),
            ("AGENT_RUN_WORKER_RUN_ID".into(), "stale-run".into()),
            ("AGENT_RUN_WORKER_ATTEMPT_ID".into(), "stale-attempt".into()),
            ("AGENT_RUN_WORKER_TOKEN".into(), "stale-capability".into()),
            (agent_run_domain::worker::FINISH_ENV.into(), "1".into()),
            (agent_run_domain::worker::RESEARCH_ENV.into(), "1".into()),
            (agent_run_domain::worker::MANAGED_ENV.into(), "1".into()),
            ("AGENT_RUN_WORKER_FUTURE".into(), "stale".into()),
            ("AGENT_RUN_LAUNCH_ID".into(), "foreign".into()),
            (
                "AGENT_RUN_SYSTEM_WRITER_SOCKET".into(),
                "/run/agent-run/broker/writer.sock".into(),
            ),
            (
                "AGENT_RUN_SYSTEM_OPERATOR_SOCKET".into(),
                "/run/agent-run/broker/operator.sock".into(),
            ),
        ]),
        &FakeReader,
        "task",
        None,
    )
    .unwrap();
    // Supervisor-only system sockets never reach the harness.
    assert!(
        plan.launch
            .environment
            .keys()
            .all(|name| !name.starts_with("AGENT_RUN_SYSTEM_"))
    );
    assert_eq!(plan.native_model, "gpt-native");
    assert_eq!(plan.profile.body, role.prompt);
    assert!(
        plan.profile
            .body
            .starts_with(include_str!("../../../assets/worker_instructions.md").trim_end())
    );
    assert!(plan.profile.body.ends_with("Review safely."));
    assert!(run_home.join("auth.json").exists());
    let native_config: toml::Value =
        toml::from_str(&fs::read_to_string(run_home.join("config.toml")).unwrap()).unwrap();
    let worker = &native_config["mcp_servers"]["agent_run_worker"];
    assert_eq!(worker["args"][0].as_str(), Some("_worker-mcp"));
    assert_eq!(
        worker["env_vars"].as_array().unwrap(),
        &agent_run_domain::worker::ENV_NAMES
            .into_iter()
            .chain([
                agent_run_domain::worker::FINISH_ENV,
                agent_run_domain::worker::POOL_CHAT_ENV
            ])
            .map(|name| toml::Value::String(name.into()))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        worker["default_tools_approval_mode"].as_str(),
        Some("approve")
    );
    for name in agent_run_domain::worker::ENV_NAMES.into_iter().chain([
        agent_run_domain::worker::FINISH_ENV,
        agent_run_domain::worker::RESEARCH_ENV,
        agent_run_domain::worker::MANAGED_ENV,
        agent_run_domain::worker::POOL_CHAT_ENV,
    ]) {
        assert!(!plan.launch.environment.contains_key(name));
    }
    assert!(
        !plan
            .launch
            .environment
            .contains_key("AGENT_RUN_WORKER_FUTURE")
    );
    assert!(!plan.launch.environment.contains_key("AGENT_RUN_LAUNCH_ID"));
    assert!(
        !fs::read_to_string(run_home.join("config.toml"))
            .unwrap()
            .contains("model_providers")
    );
    assert!(
        !plan
            .launch
            .environment
            .contains_key("AGENT_RUN_PROVIDER_TOKEN")
    );
    assert!(run_fake(&plan.launch).contains("app-server"));
    // The admitted fast option becomes the codex fast service tier.
    let fast = agent_run_adapters::provider::plan_selected_with(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &BTreeMap::from([("HOME".into(), root.to_string_lossy().into_owned())]),
        &FakeReader,
        "task",
        None,
        agent_run_adapters::provider::LaunchOptions {
            fast: true,
            output_schema: None,
            managed_builds: None,
        },
        None,
    )
    .unwrap();
    assert_eq!(
        fast.launch.args,
        [
            "-c",
            "service_tier=fast",
            "-c",
            "features.fast_mode=true",
            "app-server"
        ]
    );
    agent_run_adapters::materialize::verify(&run_home, authority.assets_sha256.as_str()).unwrap();
    let other_auth = root.join("accounts/codex/other/auth.json");
    fs::create_dir_all(other_auth.parent().unwrap()).unwrap();
    fs::write(&other_auth, "{}").unwrap();
    let other = plan_selected(
        &config,
        &catalog,
        &authority,
        &"acct-native-b".parse().unwrap(),
        &run_home,
        root,
        &BTreeMap::from([("HOME".into(), root.to_string_lossy().into_owned())]),
        &FakeReader,
        "next task",
        None,
    )
    .unwrap();
    assert_eq!(other.native_model, "gpt-native");
    assert_eq!(
        run_home.join("auth.json").canonicalize().unwrap(),
        other_auth.canonicalize().unwrap()
    );
    agent_run_adapters::materialize::verify(&run_home, authority.assets_sha256.as_str()).unwrap();

    let provider: ProviderId = "claude-main".parse().unwrap();
    let account = "acct-claude".parse().unwrap();
    let run_home = root.join("claude-native-run");
    let (_, digest) = materialize_selected(
        &config, &catalog, &provider, "sonnet", &account, &role, root, &run_home, root,
    )
    .unwrap();
    let authority = make_authority(
        &catalog,
        &provider,
        "sonnet",
        &role,
        root,
        digest,
        "acct-claude",
    );
    let plan = plan_selected(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &BTreeMap::from([("HOME".into(), root.to_string_lossy().into_owned())]),
        &FakeReader,
        "task",
        None,
    )
    .unwrap();
    assert_eq!(plan.native_model, "claude-sonnet");
    // A shared-layout launch runs the sealed native binary directly: agent-run
    // adds no sandbox-exec wrapper, so program and leading argv are unchanged.
    let store = root.join("shared-store");
    fs::create_dir_all(&store).unwrap();
    let shared = agent_run_adapters::provider::plan_selected_with(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &BTreeMap::from([("HOME".into(), root.to_string_lossy().into_owned())]),
        &FakeReader,
        "task",
        None,
        agent_run_adapters::provider::LaunchOptions::default(),
        Some(&agent_run_adapters::provider::SharedLaunchAssets {
            store_root: store.canonicalize().unwrap(),
            roots: BTreeMap::new(),
        }),
    )
    .unwrap();
    assert_eq!(shared.launch.binary, plan.launch.binary);
    assert_eq!(shared.launch.binary, Path::new(&fake_engine(root)));
    assert_eq!(
        shared.launch.args.first().map(String::as_str),
        Some("--print")
    );
    assert!(
        !shared
            .launch
            .args
            .iter()
            .any(|arg| arg == "-p" || arg.contains("(deny file-write"))
    );
    assert!(plan.launch.args.iter().any(|arg| arg == "--mcp-config"));
    assert!(
        plan.launch
            .args
            .iter()
            .any(|arg| arg.contains("mcp__agent_run_worker"))
    );
    let mcp: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(run_home.join("mcp/mcp-config.json")).unwrap())
            .unwrap();
    let worker = &mcp["mcpServers"]["agent_run_worker"];
    assert_eq!(worker["args"], serde_json::json!(["_worker-mcp"]));
    assert_eq!(
        worker["env"]["AGENT_RUN_WORKER_TOKEN"],
        "${AGENT_RUN_WORKER_TOKEN}"
    );
    let system_prompt = &plan.launch.args[plan
        .launch
        .args
        .iter()
        .position(|arg| arg == "--append-system-prompt")
        .unwrap()
        + 1];
    assert_eq!(system_prompt, &role.prompt);
    assert!(
        system_prompt
            .starts_with(include_str!("../../../assets/worker_instructions.md").trim_end())
    );
    assert!(system_prompt.ends_with("Review safely."));
    // The admitted output_schema joins the claude system prompt.
    let schema = serde_json::json!({"type": "object"});
    let with_schema = agent_run_adapters::provider::plan_selected_with(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &BTreeMap::from([("HOME".into(), root.to_string_lossy().into_owned())]),
        &FakeReader,
        "task",
        None,
        agent_run_adapters::provider::LaunchOptions {
            fast: false,
            output_schema: schema.as_object(),
            managed_builds: None,
        },
        None,
    )
    .unwrap();
    assert!(with_schema.launch.args.iter().any(|arg| {
        arg.contains("Return only JSON matching this schema: {\"type\":\"object\"}")
    }));
    assert!(
        plan.launch
            .args
            .iter()
            .any(|arg| arg == "--include-partial-messages")
    );
    assert!(!plan.launch.environment.contains_key("ANTHROPIC_BASE_URL"));
    assert!(!plan.launch.environment.contains_key("ANTHROPIC_AUTH_TOKEN"));
    assert!(!plan.launch.environment.contains_key("ANTHROPIC_API_KEY"));
    assert!(run_fake(&plan.launch).contains("claude-sonnet"));
}

/// Custom Claude uses only the selected credential; bearer gateways explicitly
/// blank the API-key variable so Claude cannot fall back to another login.
#[test]
fn custom_claude_auth_clears_conflicting_host_credentials() {
    use agent_run_domain::catalog::{CredentialHeader, ProviderConnection};

    for header in [CredentialHeader::Bearer, CredentialHeader::XApiKey] {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let mut config = config(root, &fake_engine(root));
        let provider: ProviderId = "glm-any".parse().unwrap();
        let ProviderConnection::Custom { auth_header, .. } =
            &mut config.providers.get_mut(&provider).unwrap().connection
        else {
            panic!("fixture must use a custom connection");
        };
        *auth_header = header;
        let catalog = catalog(&config);
        let role = role(root, false);
        let account = "acct-glm".parse().unwrap();
        let run_home = root.join("gateway-run");
        let (_, digest) = materialize_selected(
            &config, &catalog, &provider, "glm", &account, &role, root, &run_home, root,
        )
        .unwrap();
        let authority = make_authority(&catalog, &provider, "glm", &role, root, digest, "acct-glm");
        let host = BTreeMap::from([
            ("HOME".into(), root.to_string_lossy().into_owned()),
            ("ANTHROPIC_AUTH_TOKEN".into(), "stale-host-token".into()),
            ("ANTHROPIC_API_KEY".into(), "stale-host-api-key".into()),
        ]);
        let plan = plan_selected(
            &config,
            &catalog,
            &authority,
            &account,
            &run_home,
            root,
            &host,
            &FakeReader,
            "task",
            None,
        )
        .unwrap();
        match header {
            CredentialHeader::Bearer => {
                assert_eq!(
                    plan.launch.environment["ANTHROPIC_AUTH_TOKEN"],
                    "synthetic-secret"
                );
                assert_eq!(
                    plan.launch
                        .environment
                        .get("ANTHROPIC_API_KEY")
                        .map(String::as_str),
                    Some("")
                );
            }
            CredentialHeader::XApiKey => {
                assert_eq!(
                    plan.launch.environment["ANTHROPIC_API_KEY"],
                    "synthetic-secret"
                );
                assert!(!plan.launch.environment.contains_key("ANTHROPIC_AUTH_TOKEN"));
            }
        }
    }
}

/// Plans the custom Claude gateway with `headers` sealed into its connection
/// and a host that already carries a stale `ANTHROPIC_CUSTOM_HEADERS`.
fn plan_custom_headers(
    headers: &[(&str, &str)],
) -> agent_run_adapters::provider::ProviderLaunchPlan {
    use agent_run_domain::catalog::ProviderConnection;

    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let mut config = config(root, &fake_engine(root));
    let provider: ProviderId = "glm-any".parse().unwrap();
    let ProviderConnection::Custom {
        headers: configured,
        ..
    } = &mut config.providers.get_mut(&provider).unwrap().connection
    else {
        panic!("fixture must use a custom connection");
    };
    *configured = headers
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    let catalog = catalog(&config);
    let role = role(root, false);
    let account = "acct-glm".parse().unwrap();
    let run_home = root.join("gateway-run");
    let (_, digest) = materialize_selected(
        &config, &catalog, &provider, "glm", &account, &role, root, &run_home, root,
    )
    .unwrap();
    let authority = make_authority(&catalog, &provider, "glm", &role, root, digest, "acct-glm");
    let host = BTreeMap::from([
        ("HOME".into(), root.to_string_lossy().into_owned()),
        (
            "ANTHROPIC_CUSTOM_HEADERS".into(),
            "x-host-leak: stale".into(),
        ),
    ]);
    plan_selected(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &host,
        &FakeReader,
        "task",
        None,
    )
    .unwrap()
}

/// Fixed custom headers are rendered sorted with a per-launch `{launch}` id;
/// without them a host-provided header variable is removed, never inherited.
#[test]
fn custom_claude_headers_render_per_launch_and_absence_removes_host_value() {
    let configured = [
        ("x-opencode-session", "{launch}"),
        ("x-client", "agent-run/{launch}"),
    ];
    let first = plan_custom_headers(&configured);
    let second = plan_custom_headers(&configured);
    let render = |plan: &agent_run_adapters::provider::ProviderLaunchPlan| {
        plan.launch.environment["ANTHROPIC_CUSTOM_HEADERS"].clone()
    };
    let (a, b) = (render(&first), render(&second));
    assert_ne!(a, b, "{{launch}} must differ per launch");
    for rendered in [&a, &b] {
        assert!(!rendered.contains('{') && !rendered.contains("x-host-leak"));
        let lines: Vec<_> = rendered.split('\n').collect();
        assert_eq!(lines.len(), 2);
        let (name, id) = lines[1].split_once(": ").unwrap();
        assert_eq!(name, "x-opencode-session");
        assert_eq!(id.len(), 32);
        assert_eq!(lines[0], format!("x-client: agent-run/{id}"));
    }
    assert!(!a.contains("synthetic-secret"));

    let none = plan_custom_headers(&[]);
    assert!(
        !none
            .launch
            .environment
            .contains_key("ANTHROPIC_CUSTOM_HEADERS")
    );
}

/// A fresh Claude launch captures current Markdown while resumes use verified assets.
#[test]
fn claude_worker_instructions_file_is_frozen_at_launch() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut config = config(root, &fake_engine(root));
    let provider: ProviderId = "glm-any".parse().unwrap();
    let account = "acct-glm".parse().unwrap();
    let path = root.join("rules.md");
    config
        .providers
        .get_mut(&provider)
        .unwrap()
        .worker_instructions_file = Some(path.clone());
    let catalog = catalog(&config);
    let role = role(root, false);
    let home = root.join("captured");
    let materialize = |home: &Path| {
        materialize_selected(
            &config, &catalog, &provider, "glm", &account, &role, root, home, root,
        )
    };
    for bytes in [
        None,
        Some(vec![b'x'; 16 * 1024 + 1]),
        Some(vec![0]),
        Some(vec![255]),
    ] {
        if let Some(bytes) = bytes {
            fs::write(&path, bytes).unwrap();
        }
        let error = materialize(&home).unwrap_err();
        assert!(error.to_string().contains("worker_instructions_file"));
    }
    let rules = "Check your work.\n";
    fs::write(&path, rules).unwrap();
    let (_, digest) = materialize(&home).unwrap();
    let metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(home.join("provider-launch.json")).unwrap()).unwrap();
    assert_eq!(
        metadata["worker_instructions_sha256"],
        agent_run_platform::fs::sha256(rules.as_bytes())
    );
    let plan = |home: &Path, digest, session| {
        let authority = make_authority(&catalog, &provider, "glm", &role, root, digest, "acct-glm");
        plan_selected(
            &config,
            &catalog,
            &authority,
            &account,
            home,
            root,
            &BTreeMap::from([("HOME".into(), root.display().to_string())]),
            &FakeReader,
            "task",
            session,
        )
        .unwrap()
    };
    for session in [None, Some("resume-id")] {
        if session.is_some() {
            fs::remove_file(&path).unwrap();
        }
        let planned = plan(&home, digest.clone(), session);
        assert!(planned.launch.args.windows(2).any(|args| {
            args[0] == "--append-system-prompt" && args[1] == format!("{}\n\n{rules}", role.prompt)
        }));
        assert_eq!(planned.role.prompt, role.prompt);
    }
    fs::write(&path, "Updated rules.").unwrap();
    let new_home = root.join("fresh");
    let (_, new_digest) = materialize(&new_home).unwrap();
    assert_ne!(digest, new_digest);
    assert!(
        plan(&new_home, new_digest, None)
            .launch
            .args
            .windows(2)
            .any(|args| {
                args[0] == "--append-system-prompt"
                    && args[1] == format!("{}\n\nUpdated rules.", role.prompt)
            })
    );
}

/// Model-filtered `worker_instructions` entries follow the plain provider file
/// in declaration order; two models of one provider receive different files,
/// a non-matching entry is skipped, and resumes keep the sealed text after
/// every source is removed.
#[test]
fn filtered_worker_instructions_follow_the_provider_file_per_model() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut config = config(root, &fake_engine(root));
    let provider: ProviderId = "glm-any".parse().unwrap();
    let account = "acct-glm".parse().unwrap();
    let file = |name: &str, text: &str| {
        let path = root.join(name);
        fs::write(&path, text).unwrap();
        path
    };
    let settings = config.providers.get_mut(&provider).unwrap();
    let mut second = settings.models[0].clone();
    second.id = "glm-air".into();
    settings.models.push(second);
    settings.worker_instructions_file = Some(file("base.md", "Base rules."));
    settings.worker_instructions = serde_json::from_value(serde_json::json!([
        {"file": file("glm.md", "GLM rules."), "models": ["glm"]},
        {"file": file("air.md", "Air rules."), "models": ["glm-air"]},
        {"file": file("all.md", "Shared rules.")},
    ]))
    .unwrap();
    let catalog = catalog(&config);
    let role = role(root, false);
    let expected = [
        ("glm", "Base rules.\n\nGLM rules.\n\nShared rules."),
        ("glm-air", "Base rules.\n\nAir rules.\n\nShared rules."),
    ];
    let mut sealed = Vec::new();
    for (model, text) in expected {
        let home = root.join(format!("home-{model}"));
        let (_, digest) = materialize_selected(
            &config, &catalog, &provider, model, &account, &role, root, &home, root,
        )
        .unwrap();
        let metadata: serde_json::Value =
            serde_json::from_slice(&fs::read(home.join("provider-launch.json")).unwrap()).unwrap();
        assert_eq!(
            metadata["worker_instructions_sha256"],
            agent_run_platform::fs::sha256(text.as_bytes()),
            "{model}"
        );
        sealed.push((model, text, home, digest));
    }
    for name in ["base.md", "glm.md", "air.md", "all.md"] {
        fs::remove_file(root.join(name)).unwrap();
    }
    for (model, text, home, digest) in sealed {
        for session in [None, Some("resume-id")] {
            let authority = make_authority(
                &catalog,
                &provider,
                model,
                &role,
                root,
                digest.clone(),
                "acct-glm",
            );
            let planned = plan_selected(
                &config,
                &catalog,
                &authority,
                &account,
                &home,
                root,
                &BTreeMap::from([("HOME".into(), root.display().to_string())]),
                &FakeReader,
                "task",
                session,
            )
            .unwrap();
            assert!(
                planned.launch.args.windows(2).any(|args| {
                    args[0] == "--append-system-prompt"
                        && args[1] == format!("{}\n\n{text}", role.prompt)
                }),
                "{model} {session:?}"
            );
        }
    }
}

/// Arbitrary custom providers use configured models and gateways; drift in
/// authority, account scope, or sealed files fails before native execution.
#[test]
fn custom_providers_use_sealed_settings_and_fake_credentials() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let config = config(root, &fake_engine(root));
    let mut forbidden = config.clone();
    forbidden
        .harnesses
        .get_mut(&agent_run_domain::HarnessId::Codex)
        .unwrap()
        .native_settings
        .insert(
            "model_provider".into(),
            toml::Value::String("override".into()),
        );
    assert!(forbidden.validate(root).is_err());
    let catalog = catalog(&config);
    let unsafe_role = role(root, true);
    let role = role(root, false);
    assert!(
        materialize_selected(
            &config,
            &catalog,
            &"glm-any".parse().unwrap(),
            "glm",
            &"acct-glm".parse().unwrap(),
            &unsafe_role,
            root,
            &root.join("unsafe-run"),
            root,
        )
        .is_err()
    );
    let host = BTreeMap::from([("HOME".into(), root.to_string_lossy().into_owned())]);

    let provider: ProviderId = "glm-any".parse().unwrap();
    let account = "acct-glm".parse().unwrap();
    let run_home = root.join("glm-run");
    let (_, digest) = materialize_selected(
        &config, &catalog, &provider, "glm", &account, &role, root, &run_home, root,
    )
    .unwrap();
    let authority = make_authority(&catalog, &provider, "glm", &role, root, digest, "acct-glm");
    let plan = plan_selected(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &host,
        &FakeReader,
        "task",
        None,
    )
    .unwrap();
    assert_eq!(plan.native_model, "glm-5.3[1m]");
    assert!(
        plan.launch
            .args
            .iter()
            .any(|arg| arg == "--include-partial-messages")
    );
    assert_eq!(
        plan.launch.environment["ANTHROPIC_BASE_URL"],
        "https://gateway.example/api"
    );
    assert_eq!(
        plan.launch.environment["ANTHROPIC_AUTH_TOKEN"],
        "synthetic-secret"
    );
    assert_eq!(plan.launch.environment["ANTHROPIC_API_KEY"], "");
    let output = run_fake(&plan.launch);
    assert!(output.contains("glm-5.3[1m]"));
    assert!(!output.contains("synthetic-secret"));
    // Custom Messages providers preserve the configured effort, without a
    // vendor-specific Rust mapping or a downgrade in the harness arguments.
    for effort in ["low", "high", "max"] {
        let mut with_effort = authority.clone();
        with_effort.effort = Some(effort.into());
        let planned = plan_selected(
            &config,
            &catalog,
            &with_effort,
            &account,
            &run_home,
            root,
            &host,
            &FakeReader,
            "task",
            None,
        )
        .unwrap();
        assert!(
            planned
                .launch
                .args
                .windows(2)
                .any(|pair| pair == ["--effort", effort])
        );
    }
    let mut changed_config = config.clone();
    changed_config
        .harnesses
        .get_mut(&agent_run_domain::HarnessId::Codex)
        .unwrap()
        .native_settings
        .insert("model_verbosity".into(), toml::Value::String("high".into()));
    changed_config.validate(root).unwrap();
    assert!(
        plan_selected(
            &changed_config,
            &catalog,
            &authority,
            &account,
            &run_home,
            root,
            &host,
            &FakeReader,
            "task",
            None,
        )
        .is_err()
    );
    let mut changed = authority.clone();
    changed.connection = catalog
        .provider(&"codex-gateway".parse().unwrap())
        .unwrap()
        .connection
        .clone();
    assert!(
        plan_selected(
            &config,
            &catalog,
            &changed,
            &account,
            &run_home,
            root,
            &host,
            &FakeReader,
            "task",
            None
        )
        .is_err()
    );
    let mut changed_grant = authority.clone();
    changed_grant.role_payload["grants"]["write"] = serde_json::json!(true);
    assert!(
        plan_selected(
            &config,
            &catalog,
            &changed_grant,
            &account,
            &run_home,
            root,
            &host,
            &FakeReader,
            "task",
            None,
        )
        .is_err()
    );
    assert!(
        plan_selected(
            &config,
            &catalog,
            &authority,
            &"acct-native".parse().unwrap(),
            &run_home,
            root,
            &host,
            &FakeReader,
            "task",
            None
        )
        .is_err()
    );

    let provider: ProviderId = "codex-gateway".parse().unwrap();
    let account = "acct-openai".parse().unwrap();
    let run_home = root.join("codex-run");
    let (_, digest) = materialize_selected(
        &config, &catalog, &provider, "gpt", &account, &role, root, &run_home, root,
    )
    .unwrap();
    let authority = make_authority(
        &catalog,
        &provider,
        "gpt",
        &role,
        root,
        digest,
        "acct-openai",
    );
    let plan = plan_selected(
        &config,
        &catalog,
        &authority,
        &account,
        &run_home,
        root,
        &host,
        &FakeReader,
        "task",
        None,
    )
    .unwrap();
    let generated = fs::read_to_string(run_home.join("config.toml")).unwrap();
    assert!(generated.contains("model_provider = \"agent_run_gateway\""));
    assert!(generated.contains("wire_api = \"responses\""));
    assert!(!generated.contains("synthetic-secret"));
    assert!(!run_home.join("auth.json").exists());
    assert_eq!(
        plan.launch.environment["AGENT_RUN_PROVIDER_TOKEN"],
        "synthetic-secret"
    );
    assert!(run_fake(&plan.launch).contains("app-server"));
    fs::write(run_home.join("provider-launch.json"), "{}").unwrap();
    assert!(
        plan_selected(
            &config,
            &catalog,
            &authority,
            &account,
            &run_home,
            root,
            &host,
            &FakeReader,
            "task",
            None
        )
        .is_err()
    );
}

/// OpenCode selects only the registered credential, isolates native paths and
/// never puts a credential or the local server capability into sealed assets.
/// An explicitly configured Bridge component is copied into the same immutable
/// snapshot through the actual provider path; absent configuration adds nothing.
#[test]
fn opencode_launch_isolates_ambient_state_and_selected_credentials() {
    use agent_run_config::role_plan::resolve_role_plan;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    let mut harness = config.harnesses[&HarnessId::Codex].clone();
    harness.home = root.join("opencode");
    config.harnesses.insert(HarnessId::OpenCode, harness);
    let mut provider = config.providers[&"codex-gateway".parse().unwrap()].clone();
    provider.harness = HarnessId::OpenCode;
    provider.connection = agent_run_domain::ProviderConnection::Native;
    provider.auth_family = "opencode".parse().unwrap();
    provider.models[0].native_model = Some("opencode/big-pickle".into());
    provider.bindings[0].account = "acct-opencode".parse().unwrap();
    let provider_id: ProviderId = "zen".parse().unwrap();
    config.providers = BTreeMap::from([(provider_id.clone(), provider)]);
    let mut profile = agent_run_adapters::provider::profile(&role(&root, false));
    profile.mcp.clear();
    let role = resolve_role_plan(&profile, &root, &BTreeMap::new(), "global", None).unwrap();
    let host = BTreeMap::from([
        ("HOME".into(), root.display().to_string()),
        ("OPENCODE_DB".into(), "/foreign.db".into()),
        ("OPENCODE_CONFIG".into(), "/foreign.json".into()),
        ("OPENCODE_API_KEY".into(), "foreign-secret".into()),
        ("XDG_DATA_HOME".into(), "/foreign-data".into()),
    ]);
    for (name, reference) in [
        ("public", "native:opencode"),
        ("key", "env:FAKE_OPENCODE_KEY"),
    ] {
        let rules = "Use the repository checks.";
        if name == "key" {
            let path = root.join("opencode-rules.md");
            fs::write(&path, rules).unwrap();
            config
                .providers
                .get_mut(&provider_id)
                .unwrap()
                .worker_instructions_file = Some(path);
            let package = root.join("bridge-package");
            fs::create_dir(&package).unwrap();
            fs::set_permissions(&package, fs::Permissions::from_mode(0o700)).unwrap();
            fs::write(package.join("package.json"), r#"{"name":"@agent-bridge/opencode","main":"index.js","type":"module","agentBridge":{"protocol":2,"mode":"native-context"}}"#).unwrap();
            fs::write(
                package.join("index.js"),
                "export default {id:'agent-bridge'};\n",
            )
            .unwrap();
            for name in ["package.json", "index.js"] {
                fs::set_permissions(package.join(name), fs::Permissions::from_mode(0o600)).unwrap();
            }
            config.delivery.bridge = Some(serde_json::from_value(serde_json::json!({
                "registration_socket":root.join("bridge.sock"),"core_socket":root.join("core.sock"),
                "token_file":root.join("credential"),"host_id":"local","codex_store":"main",
                "opencode_plugin":{"package":package,"hook_command":fake_engine(&root)}
            })).unwrap());
            config.environments.insert("bridge".into(), serde_json::from_value(serde_json::json!({
                "variables":{"BRIDGE_NATIVE_OWNER_CHANNEL":root.join("bridge.sock"),"BRIDGE_NATIVE_OWNER_DIRECTORY":root.join("owner")}
            })).unwrap());
            config
                .harnesses
                .get_mut(&HarnessId::OpenCode)
                .unwrap()
                .environment = Some("bridge".into());
        }
        let catalog = config
            .resolve_catalog(vec![AccountRecord {
                account_id: "acct-opencode".parse().unwrap(),
                auth_family: "opencode".parse().unwrap(),
                secret_ref: reference.parse().unwrap(),
                status: AccountStatus::Enabled,
            }])
            .unwrap();
        let home = root.join(name);
        let (_, digest) = materialize_selected(
            &config,
            &catalog,
            &provider_id,
            "gpt",
            &"acct-opencode".parse().unwrap(),
            &role,
            &root,
            &home,
            &root,
        )
        .unwrap();
        let authority = make_authority(
            &catalog,
            &provider_id,
            "gpt",
            &role,
            &root,
            digest,
            "acct-opencode",
        );
        let planned = plan_selected(
            &config,
            &catalog,
            &authority,
            &"acct-opencode".parse().unwrap(),
            &home,
            &root,
            &host,
            &FakeReader,
            "task",
            None,
        )
        .unwrap();
        assert_eq!(
            planned.launch.args,
            [
                "serve",
                "--stdio",
                "--port",
                "0",
                "--hostname",
                "127.0.0.1",
                "--log-level",
                "error"
            ]
        );
        assert_eq!(
            planned.launch.environment["OPENCODE_DB"],
            home.join("opencode-data/opencode.db").display().to_string()
        );
        assert_eq!(
            planned.launch.environment["HOME"],
            home.display().to_string()
        );
        assert_eq!(
            planned.launch.environment["OPENCODE_CONFIG_PROJECT_DISABLE"],
            "true"
        );
        assert_eq!(
            planned
                .launch
                .environment
                .get("OPENCODE_API_KEY")
                .map(String::as_str),
            if name == "key" {
                Some("synthetic-secret")
            } else {
                None
            }
        );
        assert!(home.join("opencode-data").is_dir());
        assert_eq!(
            fs::metadata(home.join("opencode-data"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        let native = fs::read_to_string(home.join("opencode.json")).unwrap();
        let rendered: serde_json::Value = serde_json::from_str(&native).unwrap();
        let expected_prompt = if name == "key" {
            format!("{}\n\n{rules}", role.prompt)
        } else {
            role.prompt.clone()
        };
        assert_eq!(rendered["agents"]["agent-run"]["system"], expected_prompt);
        assert_eq!(planned.profile.body, expected_prompt);
        assert_eq!(planned.role.prompt, role.prompt);
        assert_eq!(
            rendered["plugins"].as_array().unwrap().len(),
            usize::from(name == "key")
        );
        if name == "key" {
            assert_eq!(
                rendered["plugins"][0]["package"],
                home.join("bridge-opencode/plugin").display().to_string()
            );
            assert_eq!(
                rendered["plugins"][0]["options"]["hookCommand"],
                home.join("bridge-opencode/bridge-hook")
                    .display()
                    .to_string()
            );
            let sealed = home.join("bridge-opencode/plugin/index.js");
            let original = fs::read(&sealed).unwrap();
            fs::write(root.join("bridge-package/index.js"), "changed source").unwrap();
            assert_eq!(fs::read(&sealed).unwrap(), original);
            assert_eq!(
                fs::metadata(&sealed).unwrap().permissions().mode() & 0o777,
                0o400
            );
            assert_eq!(
                fs::metadata(home.join("bridge-opencode/bridge-hook"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o500
            );
        }
        for secret in [
            "synthetic-secret",
            "foreign-secret",
            &planned.launch.environment["OPENCODE_PASSWORD"],
        ] {
            assert!(!native.contains(secret));
        }
    }
}

/// Mapped providers reuse an existing account, keep the value out of assets
/// and diagnostics, and refuse mapping or reference changes on resume.
#[tokio::test]
async fn opencode_mapped_provider_seals_reference_and_delivers_one_key() {
    use agent_run_adapters::{
        engine_launch::{LaunchKind, SpawnError},
        opencode::PROVIDER_KEY_ENV,
    };
    use serde_json::{Value, json};

    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    let binary = fake_engine(&root);
    fs::write(
        &binary,
        format!("#!/bin/sh\nprintf '%s\\n' \"${{{PROVIDER_KEY_ENV}}}\" >&2\n"),
    )
    .unwrap();
    let mut config = config(&root, &binary);
    let mut harness = config.harnesses[&HarnessId::Codex].clone();
    harness.home = root.join("opencode");
    config.harnesses.insert(HarnessId::OpenCode, harness);
    let provider_id: ProviderId = "glm-oc".parse().unwrap();
    let account = "acct-glm".parse().unwrap();
    let mut provider = config.providers[&"glm-any".parse().unwrap()].clone();
    provider.harness = HarnessId::OpenCode;
    provider.opencode_provider = Some("zai-coding-plan".into());
    provider.models[0].native_model = Some("zai-coding-plan/glm-5.4".into());
    provider.connection = agent_run_domain::ProviderConnection::Native;
    config.providers.insert(provider_id.clone(), provider);
    config.mcp.insert("fixture".into(), serde_json::from_value(json!({
        "transport":"stdio","command":"/usr/bin/true",
        "env_from":["FAKE_TOKEN","DUPLICATE",PROVIDER_KEY_ENV,"OPENCODE_API_KEY","XDG_CONFIG_HOME"]
    })).unwrap());
    let mut profile = agent_run_adapters::provider::profile(&role(&root, false));
    profile.mcp.clear();
    profile.mcp.push("fixture".into());
    let role = resolve_role_plan(&profile, &root, &config.mcp, "global", None).unwrap();
    let resolved = catalog(&config);
    let host = BTreeMap::from([
        ("HOME".into(), root.display().to_string()),
        ("FAKE_TOKEN".into(), "synthetic-secret".into()),
        ("DUPLICATE".into(), "synthetic-secret".into()),
        (PROVIDER_KEY_ENV.into(), "ambient-key".into()),
        ("OPENCODE_API_KEY".into(), "ambient-zen".into()),
        ("XDG_CONFIG_HOME".into(), "/foreign".into()),
    ]);

    let mut authority = None;
    for (name, connection, package) in [
        ("native", json!({"kind":"native"}), Value::Null),
        (
            "openai",
            json!({"kind":"custom","endpoint":"https://gateway.example/v1","protocol":"openai"}),
            json!("@opencode/ai/providers/openai-compatible"),
        ),
        (
            "messages",
            json!({"kind":"custom","endpoint":"https://gateway.example/v1","protocol":"messages","auth_header":"x_api_key"}),
            json!("@opencode/ai/providers/anthropic-compatible"),
        ),
    ] {
        let mut config = config.clone();
        config.providers.get_mut(&provider_id).unwrap().connection =
            serde_json::from_value(connection).unwrap();
        let catalog = catalog(&config);
        let home = root.join(name);
        let (_, digest) = materialize_selected(
            &config,
            &catalog,
            &provider_id,
            "glm",
            &account,
            &role,
            &root,
            &home,
            &root,
        )
        .unwrap();
        let read = |file: &str| {
            let bytes = fs::read_to_string(home.join(file)).unwrap();
            assert!(!bytes.contains("synthetic-secret"));
            assert!(!bytes.contains("FAKE_TOKEN"));
            serde_json::from_str::<Value>(&bytes).unwrap()
        };
        let settings = read("opencode.json");
        let mapped = &settings["provider"]["zai-coding-plan"];
        assert_eq!(
            mapped["options"]["apiKey"],
            format!("{{env:{PROVIDER_KEY_ENV}}}")
        );
        assert_eq!(mapped["npm"], package);
        assert!(
            settings["mcp"]["servers"]["fixture"]
                .get("environment")
                .is_none()
        );
        assert_eq!(
            mapped["options"]["baseURL"],
            if name == "native" {
                Value::Null
            } else {
                json!("https://gateway.example/v1")
            }
        );
        let sealed = read("provider-launch.json");
        assert_eq!(sealed["opencode"]["provider_id"], "zai-coding-plan");
        assert_eq!(
            sealed["opencode"]["credential_refs_sha256"]
                .as_str()
                .unwrap()
                .len(),
            64
        );
        if name == "native" {
            authority = Some(make_authority(
                &catalog,
                &provider_id,
                "glm",
                &role,
                &root,
                digest,
                "acct-glm",
            ));
        }
    }

    let authority = authority.unwrap();
    let home = root.join("native");
    let plan_for = |config: &ProviderConfig, catalog: &ProviderCatalog, resume| {
        plan_selected(
            config,
            catalog,
            &authority,
            &account,
            &home,
            &root,
            &host,
            &FakeReader,
            "task",
            resume,
        )
    };
    let plan = plan_for(&config, &resolved, None).unwrap();
    assert_eq!(
        plan.launch.environment[PROVIDER_KEY_ENV],
        "synthetic-secret"
    );
    for name in ["FAKE_TOKEN", "DUPLICATE", "OPENCODE_API_KEY"] {
        assert!(!plan.launch.environment.contains_key(name), "{name}");
    }
    assert_eq!(
        plan.launch.environment["XDG_CONFIG_HOME"],
        home.join("opencode-config").display().to_string()
    );
    let mut process = match plan.launch_process(
        LaunchKind::Rpc,
        &home,
        &config.harnesses[&HarnessId::OpenCode],
        None,
    ) {
        Ok(process) => process,
        Err(SpawnError::NotStarted(error)) => panic!("fixture launch refused: {error}"),
        Err(SpawnError::Started(started)) => {
            started.cleanup_blocking(std::time::Duration::from_secs(2));
            panic!("fixture launch wrapping failed");
        }
    };
    assert_eq!(process.reap().await, Some(0));
    assert_eq!(
        process.redact("tool printed synthetic-secret"),
        "tool printed <redacted>"
    );
    assert_eq!(process.diagnostic_tail().unwrap().trim(), "<redacted>");

    let mut changed_account = resolved.account(&account).unwrap().clone();
    changed_account.secret_ref = "env:OTHER_STORE".parse().unwrap();
    let changed = ProviderCatalog::new(
        vec![changed_account],
        vec![resolved.provider(&provider_id).unwrap().clone()],
    )
    .unwrap();
    let err = plan_for(&config, &changed, Some("ses_old"))
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("credential reference changed"), "{err}");
    assert!(!err.contains("OTHER_STORE"));

    let mut changed_definition = resolved.provider(&provider_id).unwrap().clone();
    changed_definition.opencode_provider = Some("zai".into());
    changed_definition.models[0].native_model = Some("zai/glm-5.4".into());
    let changed = ProviderCatalog::new(
        vec![resolved.account(&account).unwrap().clone()],
        vec![changed_definition],
    )
    .unwrap();
    assert!(plan_for(&config, &changed, Some("ses_old")).is_err());
}

/// Read-only canonical profile declaring `skills`.
fn skill_profile(skills: &[&str]) -> Profile {
    Profile {
        name: "review".into(),
        body: "Review safely.".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: skills.iter().map(|skill| (*skill).to_owned()).collect(),
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: false,
    }
}

/// Freezes a role declaring `skills`, hashed from `<root>/skills` at call time.
fn skill_role(root: &Path, skills: &[&str]) -> ResolvedRolePlan {
    resolve_role_plan(
        &skill_profile(skills),
        &root.join("skills"),
        &BTreeMap::new(),
        "account",
        Some("work"),
    )
    .unwrap()
}

/// Writes one catalog skill directory and returns it.
fn catalog_skill(root: &Path, name: &str, text: &str) -> std::path::PathBuf {
    let dir = root.join("skills").join(name);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("SKILL.md"), text).unwrap();
    dir
}

/// Materializes `role` for one provider into `<root>/<home>` with the fixture config.
fn materialize_skill_home(
    root: &Path,
    provider: &str,
    role: &ResolvedRolePlan,
    home: &str,
) -> Result<(agent_run_adapters::materialize::Snapshot, Sha256Digest)> {
    let config = config(root, &fake_engine(root));
    let catalog = catalog(&config);
    let (model, account) = match provider {
        "codex-plus" => ("gpt", "acct-native"),
        _ => ("sonnet", "acct-claude"),
    };
    materialize_selected(
        &config,
        &catalog,
        &provider.parse().unwrap(),
        model,
        &account.parse().unwrap(),
        role,
        root,
        &root.join(home),
        root,
    )
}

/// Returns where `provider` places a copied catalog skill below its run home.
fn copied_skill(root: &Path, provider: &str, home: &str, name: &str) -> std::path::PathBuf {
    let base = root.join(home);
    match provider {
        "codex-plus" => base.join("skills").join(name),
        _ => base.join("plugins").join(name).join("skills").join(name),
    }
}

/// A catalog change between admission and initial capture is refused for every
/// harness shape, names only the skill and never seals the generated index.
#[test]
fn changed_skill_between_admission_and_capture_is_refused() {
    for provider in ["codex-plus", "claude-main"] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let dir = catalog_skill(root, "demo", "Admitted text.\n");
        let role = skill_role(root, &["demo"]);
        fs::write(dir.join("SKILL.md"), "Edited after admission.\n").unwrap();
        let error = materialize_skill_home(root, provider, &role, "run").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("skill content differs from admitted revision: demo"),
            "{provider}: {error}"
        );
        assert!(!error.to_string().contains(root.to_str().unwrap()));
        let index =
            fs::read_to_string(root.join("run/.agent-run-snapshots.json")).unwrap_or_default();
        assert!(
            !index.contains("materialize_revision"),
            "{provider}: sealed"
        );
    }
}

/// A catalog link retargeted after admission is refused when its bytes differ and
/// accepted only when the new target holds exactly the admitted bytes.
#[test]
fn retargeted_skill_source_is_checked_against_admitted_bytes() {
    for provider in ["codex-plus", "claude-main"] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let outside = root.join("outside");
        for (name, text) in [
            ("admitted", "Admitted text.\n"),
            ("other", "Other text.\n"),
            ("same", "Admitted text.\n"),
        ] {
            fs::create_dir_all(outside.join(name)).unwrap();
            fs::write(outside.join(name).join("SKILL.md"), text).unwrap();
        }
        fs::create_dir_all(root.join("skills")).unwrap();
        let link = root.join("skills/demo");
        std::os::unix::fs::symlink(outside.join("admitted"), &link).unwrap();
        let role = skill_role(&root, &["demo"]);
        fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(outside.join("other"), &link).unwrap();
        let error = materialize_skill_home(&root, provider, &role, "refused").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("differs from admitted revision: demo"),
            "{provider}: {error}"
        );
        fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(outside.join("same"), &link).unwrap();
        materialize_skill_home(&root, provider, &role, "accepted").unwrap();
        assert_eq!(
            fs::read_to_string(copied_skill(&root, provider, "accepted", "demo").join("SKILL.md"))
                .unwrap(),
            "Admitted text.\n"
        );
    }
}

/// An unchanged catalog launches, the sealed home is reused unchanged by later
/// plans even after the catalog moves on, and post-seal tampering is still refused.
#[test]
fn unchanged_skill_seals_and_sealed_home_is_reused_after_catalog_drift() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let dir = catalog_skill(root, "demo", "Admitted text.\n");
    let role = skill_role(root, &["demo"]);
    let (_, digest) = materialize_skill_home(root, "claude-main", &role, "run").unwrap();
    let config = config(root, &fake_engine(root));
    let catalog = catalog(&config);
    let provider: ProviderId = "claude-main".parse().unwrap();
    let authority = make_authority(
        &catalog,
        &provider,
        "sonnet",
        &role,
        root,
        digest,
        "acct-claude",
    );
    let plan = |home: &Path| {
        plan_selected(
            &config,
            &catalog,
            &authority,
            &"acct-claude".parse().unwrap(),
            home,
            root,
            &BTreeMap::from([("HOME".into(), root.display().to_string())]),
            &FakeReader,
            "task",
            None,
        )
    };
    plan(&root.join("run")).unwrap();
    fs::write(dir.join("SKILL.md"), "Catalog moved on.\n").unwrap();
    plan(&root.join("run")).unwrap();
    let sealed = copied_skill(root, "claude-main", "run", "demo").join("SKILL.md");
    assert_eq!(fs::read_to_string(&sealed).unwrap(), "Admitted text.\n");
    fs::set_permissions(&sealed, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&sealed, "Tampered after seal.\n").unwrap();
    assert!(plan(&root.join("run")).is_err());
}

/// Builds a Claude plugin shipping `skills/demo/SKILL.md` with `text`.
fn plugin_with_skill(root: &Path, text: &str) -> std::path::PathBuf {
    let plugin = root.join("demo-plugin");
    fs::create_dir_all(plugin.join(".claude-plugin")).unwrap();
    fs::write(
        plugin.join(".claude-plugin/plugin.json"),
        serde_json::json!({"name":"demo-plugin","version":"1.0.0"}).to_string(),
    )
    .unwrap();
    fs::create_dir_all(plugin.join("skills/demo")).unwrap();
    fs::write(plugin.join("skills/demo/SKILL.md"), text).unwrap();
    plugin
}

/// Adds `plugin` to the harness `provider` runs on.
fn add_plugin(config: &mut ProviderConfig, provider: &str, plugin: std::path::PathBuf) {
    let harness = if provider == "codex-plus" {
        HarnessId::Codex
    } else {
        HarnessId::ClaudeCode
    };
    config
        .harnesses
        .get_mut(&harness)
        .unwrap()
        .plugins
        .push(plugin);
}

/// Returns the model and account the fixture binds for `provider`.
fn model_account(provider: &str) -> (&'static str, &'static str) {
    match provider {
        "glm-any" => ("glm", "acct-glm"),
        "codex-plus" => ("gpt", "acct-native"),
        _ => ("sonnet", "acct-claude"),
    }
}

/// An unchanged configured plugin launches whether its bytes equal or differ from
/// a catalog duplicate, because admission records the plugin's revision as the
/// effective source. Changing that plugin after admission, or admitting without
/// the plugin-aware sources, is refused for every harness shape.
#[test]
fn configured_plugin_skill_is_admitted_and_checked_as_effective_source() {
    for text in ["Admitted text.\n", "Plugin text.\n"] {
        for provider in ["claude-main", "glm-any", "codex-plus"] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            catalog_skill(root, "demo", "Admitted text.\n");
            let plugin = plugin_with_skill(root, text);
            let mut config = config(root, &fake_engine(root));
            add_plugin(&mut config, provider, plugin.clone());
            let catalog = catalog(&config);
            let (model, account) = model_account(provider);
            let harness = catalog
                .provider(&provider.parse().unwrap())
                .unwrap()
                .harness;
            let profile = skill_profile(&["demo"]);
            let sources = effective_skill_sources(&config, harness, &profile).unwrap();
            assert_eq!(sources.len(), 1, "{provider}");
            let role = resolve_role_plan_with_sources(
                &profile,
                &root.join("skills"),
                &sources,
                &BTreeMap::new(),
                "account",
                Some("work"),
            )
            .unwrap();
            // Truthful provenance: the revision names the plugin bytes that will run.
            assert_eq!(
                role.skills[0].revision,
                tree_revision(&plugin.join("skills/demo")).unwrap()
            );
            assert_eq!(
                role.skills[0].revision == skill_role(root, &["demo"]).skills[0].revision,
                text == "Admitted text.\n"
            );
            let launch = |role: &ResolvedRolePlan, home: &str| {
                materialize_selected(
                    &config,
                    &catalog,
                    &provider.parse().unwrap(),
                    model,
                    &account.parse().unwrap(),
                    role,
                    root,
                    &root.join(home),
                    root,
                )
            };
            let (snapshot, _) = launch(&role, "run").unwrap();
            assert_eq!(snapshot.plugin_paths.len(), 1, "{provider}");
            if provider == "codex-plus" {
                assert_eq!(
                    fs::read_to_string(root.join("run/skills/demo/SKILL.md")).unwrap(),
                    text
                );
            }
            // Admission that ignores the plugin records the catalog bytes; a
            // plugin that differs from them is refused rather than mislabeled.
            if text != "Admitted text.\n" {
                let error = launch(&skill_role(root, &["demo"]), "unaware").unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("differs from admitted revision: demo"),
                    "{provider}: {error}"
                );
            }
            // Post-admission change of the effective plugin is always refused.
            fs::write(
                plugin.join("skills/demo/SKILL.md"),
                "Changed after admission.\n",
            )
            .unwrap();
            let error = launch(&role, "changed").unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("differs from admitted revision: demo"),
                "{provider}: {error}"
            );
        }
    }
}

/// Managed Pool and research homes drop every operator hook except their own
/// contract: the Pool hook, and the memory brief's `SessionStart` Bridge hook
/// exactly when a Pull generation is configured, with its trust receipt.
#[cfg(target_os = "linux")]
#[test]
fn restricted_homes_keep_only_the_memory_brief_hook() {
    use agent_run_config::{
        config::Hook,
        provider_config::{BriefDelivery, ManagedAttemptBinding},
    };
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    fs::create_dir_all(root.join("accounts/codex/work")).unwrap();
    fs::write(root.join("accounts/codex/work/auth.json"), "{}\n").unwrap();
    let binary = |name: &str, source: &str| {
        let path = root.join(name);
        fs::copy(source, &path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path.to_string_lossy().into_owned()
    };
    let pool = binary("pool-frontend", "/usr/bin/true");
    let bridge = binary("bridge-hook", "/usr/bin/false");
    let sha256 = |path: &str| agent_run_platform::fs::sha256(&fs::read(path).unwrap());
    config.mcp.insert(
        "pool".into(),
        serde_json::from_value(serde_json::json!({"transport":"stdio","command":pool,
            "args":["mcp","--config",root.join("pool.toml")],"env_from":[],
            "approval_mode":"approve","allowed_tools":["pool_get"]}))
        .unwrap(),
    );
    for (id, harness) in &mut config.harnesses {
        let hook = |event: &str, program: &str, matcher: Option<&str>| Hook {
            event: event.into(),
            command: vec![program.into(), "/run/bridge.sock".into(), id.to_string()],
            matcher: matcher.map(Into::into),
        };
        harness.hooks = vec![
            hook("SessionStart", "/opt/operator-hook", None),
            hook("SessionStart", &bridge, None),
            hook("PreToolUse", &bridge, Some("mcp__pool__.*")),
            hook("PreToolUse", &bridge, Some("mcp__leader__.*")),
            hook("UserPromptSubmit", &bridge, None),
            hook("Stop", &bridge, None),
        ];
    }
    config.managed_attempt_binding = Some(Box::new(ManagedAttemptBinding {
        enabled: true,
        role_name: "managed".into(),
        pool_server: "pool".into(),
        pool_executable_sha256: sha256(&pool),
        bridge_hook_sha256: sha256(&bridge),
        host_id: "host".into(),
        pool_resident_executable: None,
        pool_resident_sha256: None,
        transport: None,
        codex_code_mode_host_sha256: None,
        bridge_receipt_readers: vec![],
        bridge_custody_readers: vec![],
    }));
    let role = |name: &str, research: bool| {
        let profile = Profile {
            name: name.into(),
            body: "fixture".into(),
            write: false,
            network: research,
            revision: "1".into(),
            canonical: true,
            allow_external_read_roots: false,
            read_roots: vec![],
            skills: vec![],
            mcp: if research {
                vec![]
            } else {
                vec!["pool".into()]
            },
            mcp_tools: BTreeMap::new(),
            required_constraints: BTreeSet::from([if research {
                Constraint::ResearchToolsOnly
            } else {
                Constraint::WebToolsDisabled
            }]),
            subagents: false,
        };
        resolve_role_plan(&profile, &root, &config.mcp, "account", Some("work")).unwrap()
    };
    let roles = [role("managed", false), role("research", true)];
    let catalog = catalog(&config);
    for (delivery, generation) in [
        (BriefDelivery::Run, None),
        (BriefDelivery::Run, Some(7)),
        (BriefDelivery::Bridge, Some(8)),
    ] {
        config.memory_brief.delivery = delivery;
        config.memory_brief.pull_generation = generation;
        for role in &roles {
            for (provider, model, account, harness) in [
                ("codex-plus", "gpt", "acct-native", "codex"),
                ("claude-main", "sonnet", "acct-claude", "claude-code"),
            ] {
                let name = format!("{}-{provider}-{generation:?}", role.role_name);
                let home = root.join(&name);
                materialize_selected(
                    &config,
                    &catalog,
                    &provider.parse().unwrap(),
                    model,
                    &account.parse().unwrap(),
                    role,
                    &root,
                    &home,
                    &root,
                )
                .unwrap();
                let native: serde_json::Value = if harness == "codex" {
                    let text = fs::read_to_string(home.join("config.toml")).unwrap();
                    serde_json::to_value(toml::from_str::<toml::Value>(&text).unwrap()).unwrap()
                } else {
                    serde_json::from_slice(&fs::read(home.join("settings.json")).unwrap()).unwrap()
                };
                let research = role.research_tools_only();
                let mut commands = BTreeSet::new();
                for (event, groups) in native["hooks"].as_object().into_iter().flatten() {
                    if event == "state" || event == "PermissionRequest" {
                        continue;
                    }
                    for group in groups.as_array().unwrap() {
                        for handler in group["hooks"].as_array().unwrap() {
                            let command = handler["command"].as_str().unwrap();
                            commands.insert(format!("{event} {command}"));
                        }
                    }
                }
                let plain = format!("{bridge} /run/bridge.sock {harness}");
                let mut expected = BTreeSet::new();
                if !research {
                    expected.insert(format!("PreToolUse {plain}"));
                }
                if let Some(generation) = generation {
                    expected.insert(format!("SessionStart {plain} --pull-gen {generation}"));
                }
                assert_eq!(commands, expected, "{name}");
                if harness == "codex" {
                    let key = format!("{}:session_start:0:0", home.join("config.toml").display());
                    assert_eq!(
                        native["hooks"]["state"].get(&key).is_some(),
                        generation.is_some()
                    );
                    if research {
                        let hook = agent_run_adapters::codex::research_session_hook(&home);
                        assert_eq!(
                            hook.unwrap(),
                            generation.map(|value| format!("{plain} --pull-gen {value}"))
                        );
                        assert_eq!(native["features"]["hooks"], generation.is_some());
                        agent_run_adapters::codex::verify_research_config(
                            &serde_json::json!({"config":native}),
                            generation.is_some(),
                        )
                        .unwrap();
                    }
                }
            }
        }
    }
    // A managed launch runs only pinned programs, this hook included.
    let other = root.join("other");
    fs::create_dir(&other).unwrap();
    let foreign = binary("other/bridge-hook", "/usr/bin/true");
    for harness in config.harnesses.values_mut() {
        harness.hooks[1].command[0] = foreign.clone();
    }
    let select = |config: &ProviderConfig| {
        agent_run_adapters::managed_role::select(config, HarnessId::ClaudeCode, &roles[0], true)
    };
    assert!(select(&config).is_err());
    config.memory_brief.enabled = false;
    assert!(select(&config).unwrap().unwrap().pull_hook.is_none());
}

/// Restricted research uses no plugin, so the catalog skill stays the effective source.
#[test]
fn research_profiles_keep_catalog_skill_sources() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    catalog_skill(root, "demo", "Admitted text.\n");
    let mut config = config(root, &fake_engine(root));
    add_plugin(
        &mut config,
        "claude-main",
        plugin_with_skill(root, "Plugin text.\n"),
    );
    let mut profile = skill_profile(&["demo"]);
    profile.required_constraints = BTreeSet::from([Constraint::ResearchToolsOnly]);
    assert!(
        effective_skill_sources(&config, HarnessId::ClaudeCode, &profile)
            .unwrap()
            .is_empty()
    );
    profile.required_constraints = BTreeSet::from([Constraint::WebToolsDisabled]);
    assert_eq!(
        effective_skill_sources(&config, HarnessId::ClaudeCode, &profile)
            .unwrap()
            .len(),
        1
    );
}

/// The opt-in selector seals only the pinned no-shell role for both harnesses.
#[test]
fn managed_selector_is_opt_in_and_materializes_both_profiles() {
    use agent_run_config::provider_config::ManagedAttemptBinding;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    fs::create_dir_all(root.join("accounts/codex/work")).unwrap();
    fs::write(root.join("accounts/codex/work/auth.json"), "{}\n").unwrap();
    let pool = root.join("pool-frontend");
    let hook = root.join("bridge-hook");
    fs::copy("/usr/bin/true", &pool).unwrap();
    fs::copy("/usr/bin/false", &hook).unwrap();
    fs::set_permissions(&pool, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o700)).unwrap();
    config.mcp.insert("pool".into(),serde_json::from_value(serde_json::json!({"transport":"stdio","command":pool,"args":["mcp","--config",root.join("pool.toml")],"env_from":[],"approval_mode":"approve","allowed_tools":["pool_get"]})).unwrap());
    for harness in config.harnesses.values_mut() {
        harness.hooks = vec![agent_run_config::config::Hook {
            event: "PreToolUse".into(),
            command: vec![hook.to_string_lossy().into_owned()],
            matcher: Some("mcp__pool__.*".into()),
        }];
    }
    let profile = Profile {
        name: "managed".into(),
        body: "fixture".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec!["pool".into()],
        mcp_tools: BTreeMap::new(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: false,
    };
    let role = resolve_role_plan(&profile, &root, &config.mcp, "account", Some("work")).unwrap();
    assert!(
        agent_run_adapters::managed_role::select(&config, HarnessId::Codex, &role, true)
            .unwrap()
            .is_none()
    );
    config.managed_attempt_binding = Some(Box::new(ManagedAttemptBinding {
        enabled: true,
        role_name: "managed".into(),
        pool_server: "pool".into(),
        pool_executable_sha256: agent_run_platform::fs::sha256(&fs::read(&pool).unwrap()),
        bridge_hook_sha256: agent_run_platform::fs::sha256(&fs::read(&hook).unwrap()),
        host_id: "host".into(),
        pool_resident_executable: None,
        pool_resident_sha256: None,
        transport: None,
        codex_code_mode_host_sha256: None,
        bridge_receipt_readers: vec![],
        bridge_custody_readers: vec![],
    }));
    assert!(
        agent_run_adapters::managed_role::select(&config, HarnessId::Codex, &role, false).is_err()
    );
    assert!(
        agent_run_adapters::managed_role::select(&config, HarnessId::OpenCode, &role, true)
            .is_err()
    );
    let mut widened = role.clone();
    widened.write = true;
    assert!(
        agent_run_adapters::managed_role::select(&config, HarnessId::Codex, &widened, true)
            .is_err()
    );
    let mut unsafe_tool = role.clone();
    unsafe_tool.mcp[0]
        .allowed_tools
        .as_mut()
        .unwrap()
        .push("pool_start_agent".into());
    assert!(
        agent_run_adapters::managed_role::select(&config, HarnessId::Codex, &unsafe_tool, true)
            .is_err()
    );
    let catalog = catalog(&config);
    for (provider, model, account) in [
        ("codex-plus", "gpt", "acct-native"),
        ("claude-main", "sonnet", "acct-claude"),
    ] {
        let home = root.join(format!("managed-{provider}"));
        let provider: ProviderId = provider.parse().unwrap();
        let account_id = account.parse().unwrap();
        let (_, digest) = materialize_selected(
            &config,
            &catalog,
            &provider,
            model,
            &account_id,
            &role,
            &root,
            &home,
            &root,
        )
        .unwrap();
        let authority = make_authority(&catalog, &provider, model, &role, &root, digest, account);
        let plan = plan_selected(
            &config,
            &catalog,
            &authority,
            &account_id,
            &home,
            &root,
            &BTreeMap::from([("HOME".into(), root.display().to_string())]),
            &FakeReader,
            "fixture",
            None,
        )
        .unwrap();
        if provider.as_str() == "codex-plus" {
            let native: toml::Value =
                toml::from_str(&fs::read_to_string(home.join("config.toml")).unwrap()).unwrap();
            assert_eq!(native["features"]["hooks"].as_bool(), Some(true));
            assert_eq!(
                native["features"]["code_mode"]["enabled"].as_bool(),
                Some(false)
            );
            assert!(native["hooks"].get("PreToolUse").is_some());
            assert!(native["hooks"].get("PermissionRequest").is_some());
            assert_eq!(
                native["mcp_servers"]["pool"]["enabled_tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| value.as_str().unwrap())
                    .collect::<Vec<_>>(),
                vec!["pool_get"]
            );
            assert_eq!(
                native["mcp_servers"][agent_run_domain::worker::SERVER_NAME]["enabled_tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| value.as_str().unwrap())
                    .collect::<Vec<_>>(),
                vec!["finish", "health_reply"]
            );
            assert!(
                native["mcp_servers"][agent_run_domain::worker::SERVER_NAME]["env_vars"]
                    .as_array()
                    .unwrap()
                    .contains(&toml::Value::String(
                        agent_run_domain::worker::MANAGED_ENV.into()
                    ))
            );
            let selected =
                agent_run_adapters::managed_role::select(&config, HarnessId::Codex, &role, true)
                    .unwrap()
                    .unwrap();
            let status = serde_json::json!({"data":[{"name":"pool","runtimeStatus":"connected","tools":{"pool_get":{}}},{"name":agent_run_domain::worker::SERVER_NAME,"runtimeStatus":"connected","tools":{"finish":{},"health_reply":{}}}],"nextCursor":null});
            agent_run_adapters::managed_role::verify_inventory(&status, &selected.inventory)
                .unwrap();
            let mut widened = status;
            widened["data"][0]["tools"]["pool_start_batch"] = serde_json::json!({});
            assert!(
                agent_run_adapters::managed_role::verify_inventory(&widened, &selected.inventory)
                    .is_err()
            );
        } else {
            let position = plan
                .launch
                .args
                .iter()
                .position(|arg| arg == "--disallowedTools")
                .unwrap();
            assert_eq!(plan.launch.args[position + 1], "Bash,Agent,Task,Skill");
            assert!(!plan.launch.args.iter().any(|arg| arg == "--plugin-dir"));
        }
    }
}

/// A managed Codex role names its Pool server by Codex's normalized tool
/// name and, only with a pinned host from the harness's own package, writes
/// the constrained Code Mode settings.
#[test]
fn managed_codex_code_mode_requires_the_pinned_package_host() {
    use agent_run_adapters::managed_role::{launch_build_pins, select};
    use agent_run_config::provider_config::ManagedAttemptBinding;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let package = root.join("codex-package");
    fs::create_dir_all(package.join("bin")).unwrap();
    fs::write(package.join("codex-package.json"), "{}\n").unwrap();
    let codex = package.join("bin/codex");
    fs::copy(fake_engine(&root), &codex).unwrap();
    let host = package.join("bin/codex-code-mode-host");
    fs::copy("/usr/bin/true", &host).unwrap();
    fs::set_permissions(&host, fs::Permissions::from_mode(0o700)).unwrap();
    let host_sha256 = agent_run_platform::fs::sha256(&fs::read(&host).unwrap());
    let pool = root.join("pool-frontend");
    let hook = root.join("bridge-hook");
    fs::copy("/usr/bin/true", &pool).unwrap();
    fs::copy("/usr/bin/false", &hook).unwrap();
    fs::set_permissions(&pool, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o700)).unwrap();
    fs::create_dir_all(root.join("accounts/codex/work")).unwrap();
    fs::write(root.join("accounts/codex/work/auth.json"), "{}\n").unwrap();
    let setup = |server: &str, pin: Option<&str>| {
        let mut config = config(&root, codex.to_str().unwrap());
        config.mcp.insert(server.into(),serde_json::from_value(serde_json::json!({"transport":"stdio","command":pool,"args":["mcp","--config",root.join("pool.toml")],"env_from":[],"approval_mode":"approve","allowed_tools":["pool_get"]})).unwrap());
        for harness in config.harnesses.values_mut() {
            harness.hooks = vec![agent_run_config::config::Hook {
                event: "PreToolUse".into(),
                command: vec![hook.to_string_lossy().into_owned()],
                matcher: Some(format!("mcp__{server}__.*")),
            }];
        }
        config.managed_attempt_binding = Some(Box::new(ManagedAttemptBinding {
            enabled: true,
            role_name: "managed".into(),
            pool_server: server.into(),
            pool_executable_sha256: agent_run_platform::fs::sha256(&fs::read(&pool).unwrap()),
            bridge_hook_sha256: agent_run_platform::fs::sha256(&fs::read(&hook).unwrap()),
            host_id: "host".into(),
            pool_resident_executable: None,
            pool_resident_sha256: None,
            transport: None,
            codex_code_mode_host_sha256: pin.map(str::to_owned),
            bridge_receipt_readers: vec![],
            bridge_custody_readers: vec![],
        }));
        let profile = Profile {
            name: "managed".into(),
            body: "fixture".into(),
            write: false,
            network: false,
            revision: "1".into(),
            canonical: true,
            allow_external_read_roots: false,
            read_roots: vec![],
            skills: vec![],
            mcp: vec![server.into()],
            mcp_tools: BTreeMap::new(),
            required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
            subagents: false,
        };
        let role =
            resolve_role_plan(&profile, &root, &config.mcp, "account", Some("work")).unwrap();
        (config, role)
    };
    let materialize = |config: &ProviderConfig, role, name: &str| {
        let home = root.join(name);
        materialize_selected(
            config,
            &catalog(config),
            &"codex-plus".parse().unwrap(),
            "gpt",
            &"acct-native".parse().unwrap(),
            role,
            &root,
            &home,
            &root,
        )
        .unwrap();
        let native: toml::Value =
            toml::from_str(&fs::read_to_string(home.join("config.toml")).unwrap()).unwrap();
        serde_json::to_value(native).unwrap()
    };

    let (pinned, role) = setup("agent-pool", Some(&host_sha256));
    let selected = select(&pinned, HarnessId::Codex, &role, true)
        .unwrap()
        .unwrap();
    let codex_selection = selected.codex.clone().unwrap();
    assert_eq!(codex_selection.pool_server, "agent-pool");
    assert_eq!(codex_selection.pool_namespace, "agent_pool");
    assert_eq!(
        codex_selection.code_mode_host.as_deref(),
        Some(host.as_path())
    );
    assert!(
        select(&pinned, HarnessId::ClaudeCode, &role, true)
            .unwrap()
            .unwrap()
            .codex
            .is_none()
    );
    let native = materialize(&pinned, &role, "managed-code-mode");
    assert!(agent_run_adapters::managed_role::codex_config_code_mode(&native).unwrap());
    assert_eq!(
        native["features"]["code_mode"],
        serde_json::json!({"enabled":false,"excluded_tool_namespaces":["clock","functions"]})
    );
    for feature in ["goals", "sleep_tool", "shell_tool", "unified_exec"] {
        assert_eq!(
            native["features"][feature],
            serde_json::json!(false),
            "{feature}"
        );
    }
    for tool in ["experimental_request_user_input", "update_plan"] {
        assert_eq!(
            native["tools"][tool],
            serde_json::json!({"enabled":false}),
            "{tool}"
        );
    }
    agent_run_adapters::managed_role::verify_codex_pre_tool_use(
        &native["hooks"]["PreToolUse"],
        &codex_selection,
    )
    .unwrap();
    // The trust receipt binds the written (normalized) matcher.
    assert!(
        native["hooks"]["state"]
            .as_object()
            .unwrap()
            .keys()
            .any(|key| key.ends_with(":pre_tool_use:0:0"))
    );

    // Without a pin the same role keeps Code Mode disabled.
    let (unpinned, role) = setup("agent-pool", None);
    let selected = select(&unpinned, HarnessId::Codex, &role, true)
        .unwrap()
        .unwrap();
    assert!(selected.codex.as_ref().unwrap().code_mode_host.is_none());
    let native = materialize(&unpinned, &role, "managed-no-code-mode");
    assert!(!agent_run_adapters::managed_role::codex_config_code_mode(&native).unwrap());
    assert_eq!(
        native["hooks"]["PreToolUse"][0]["matcher"],
        serde_json::json!("mcp__agent_pool__.*")
    );
    // The host pin is a build pin: a new launch takes the current one.
    let launch = launch_build_pins(&unpinned, &pinned, HarnessId::Codex).unwrap();
    assert_eq!(
        launch
            .managed_attempt_binding
            .as_ref()
            .unwrap()
            .codex_code_mode_host_sha256
            .as_deref(),
        Some(host_sha256.as_str())
    );

    // A wrong pin, a missing or unsafe host, or a foreign layout refuses.
    let (wrong, role) = setup("agent-pool", Some(&"0".repeat(64)));
    assert!(select(&wrong, HarnessId::Codex, &role, true).is_err());
    fs::set_permissions(&host, fs::Permissions::from_mode(0o722)).unwrap();
    assert!(select(&pinned, HarnessId::Codex, &role, true).is_err());
    fs::remove_file(&host).unwrap();
    assert!(select(&pinned, HarnessId::Codex, &role, true).is_err());
    fs::copy("/usr/bin/true", &host).unwrap();
    fs::set_permissions(&host, fs::Permissions::from_mode(0o700)).unwrap();
    select(&pinned, HarnessId::Codex, &role, true).unwrap();
    fs::remove_file(package.join("codex-package.json")).unwrap();
    assert!(select(&pinned, HarnessId::Codex, &role, true).is_err());
    fs::write(package.join("codex-package.json"), "{}\n").unwrap();

    // A Pool id Codex would name like the worker is ambiguous.
    let (ambiguous, role) = setup("agent.run.worker", None);
    assert!(select(&ambiguous, HarnessId::Codex, &role, true).is_err());
}

/// Third-party MCPs cannot inherit private worker or system capability names,
/// even when a programmatic configuration bypasses the normal parser.
/// Codex's case-insensitive `shell_environment_policy` wildcard match
/// (`*` spans any run of characters).
fn codex_pattern_matches(pattern: &str, name: &str) -> bool {
    fn glob(pattern: &[u8], name: &[u8]) -> bool {
        match pattern.split_first() {
            None => name.is_empty(),
            Some((b'*', rest)) => (0..=name.len()).any(|skip| glob(rest, &name[skip..])),
            Some((byte, rest)) => {
                name.first()
                    .is_some_and(|other| other.eq_ignore_ascii_case(byte))
                    && glob(rest, &name[1..])
            }
        }
    }
    glob(pattern.as_bytes(), name.as_bytes())
}

/// A Codex tool shell sees none of Run's private launch variables, while the
/// worker MCP keeps receiving its capability through declared `env_vars`.
/// Set `AGENT_RUN_LIVE_CODEX` to a codex-cli binary to also run a real tool
/// command through `codex sandbox` against the generated config.
#[test]
fn codex_tool_shells_exclude_private_launch_variables() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let config = config(root, &fake_engine(root));
    let catalog = catalog(&config);
    let role = role(root, false);
    let provider: ProviderId = "codex-plus".parse().unwrap();
    let account = "acct-native".parse().unwrap();
    let run_home = root.join("shell-run");
    materialize_selected(
        &config, &catalog, &provider, "gpt", &account, &role, root, &run_home, root,
    )
    .unwrap();
    let native: toml::Value =
        toml::from_str(&fs::read_to_string(run_home.join("config.toml")).unwrap()).unwrap();
    let policy = &native["shell_environment_policy"];
    // A native login keeps Codex's default inheritance; only exclusions apply.
    assert!(policy.get("inherit").is_none());
    let patterns: Vec<&str> = policy["exclude"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pattern| pattern.as_str().unwrap())
        .collect();
    assert_eq!(
        patterns,
        agent_run_adapters::worker_scope::CODEX_SHELL_EXCLUDE
    );
    let private = agent_run_domain::worker::ENV_NAMES.into_iter().chain([
        agent_run_domain::worker::FINISH_ENV,
        agent_run_domain::worker::RESEARCH_ENV,
        agent_run_domain::worker::MANAGED_ENV,
        "AGENT_RUN_SYSTEM_WRITER_SOCKET",
        "AGENT_RUN_SYSTEM_OPERATOR_SOCKET",
        "AGENT_RUN_LAUNCH_ID",
        "AGENT_RUN_PROVIDER_TOKEN",
    ]);
    for name in private {
        assert!(
            patterns
                .iter()
                .any(|pattern| codex_pattern_matches(pattern, name)),
            "{name} reaches Codex tool shells"
        );
    }
    for kept in ["PATH", "HOME", "BRIDGE_NATIVE_OWNER_CHANNEL", "CARGO_HOME"] {
        assert!(
            !patterns
                .iter()
                .any(|pattern| codex_pattern_matches(pattern, kept))
        );
    }
    // The worker MCP still receives every capability name it authenticates with.
    let forwarded: Vec<&str> =
        native["mcp_servers"][agent_run_domain::worker::SERVER_NAME]["env_vars"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap())
            .collect();
    for name in agent_run_domain::worker::ENV_NAMES {
        assert!(forwarded.contains(&name), "{name}");
    }
    let Some(codex) = std::env::var_os("AGENT_RUN_LIVE_CODEX") else {
        return;
    };
    let output = std::process::Command::new(codex)
        .args(["sandbox", "--", "/usr/bin/env"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", root)
        .env("CODEX_HOME", &run_home)
        .env("AGENT_RUN_WORKER_TOKEN", "synthetic-capability")
        .env("AGENT_RUN_WORKER_HOME", "/synthetic/home")
        .env("AGENT_RUN_SYSTEM_WRITER_SOCKET", "/synthetic/writer.sock")
        .env("AGENT_RUN_LAUNCH_ID", "synthetic-launch")
        .env("ORDINARY_TOOL_SETTING", "kept")
        .current_dir(root)
        .output()
        .unwrap();
    let seen = String::from_utf8_lossy(&output.stdout);
    assert!(
        seen.lines()
            .any(|line| line == "ORDINARY_TOOL_SETTING=kept"),
        "live codex sandbox did not run: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!seen.contains("AGENT_RUN_"), "{seen}");
}

#[test]
fn third_party_mcp_private_environment_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    let mcp = agent_run_config::config::Mcp {
        transport: "stdio".into(),
        command: "/usr/bin/true".into(),
        args: vec![],
        env_from: vec!["AGENT_RUN_WORKER_TOKEN".into()],
        approval_mode: "auto".into(),
        global: false,
        allowed_tools: None,
    };
    config.mcp.insert("foreign".into(), mcp);
    assert!(config.clone().validate(&root).is_err());
    let mut system = config.clone();
    system.mcp.get_mut("foreign").unwrap().env_from = vec!["AGENT_RUN_SYSTEM_SOCKET".into()];
    assert!(system.validate(&root).is_err());
    let profile = Profile {
        name: "review".into(),
        body: "fixture".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec!["foreign".into()],
        mcp_tools: BTreeMap::new(),
        required_constraints: BTreeSet::new(),
        subagents: false,
    };
    let role = resolve_role_plan(&profile, &root, &config.mcp, "account", Some("work")).unwrap();
    let catalog = catalog(&config);
    for (provider, model, account) in [
        ("codex-plus", "gpt", "acct-native"),
        ("claude-main", "sonnet", "acct-claude"),
    ] {
        let result = materialize_selected(
            &config,
            &catalog,
            &provider.parse().unwrap(),
            model,
            &account.parse().unwrap(),
            &role,
            &root,
            &root.join(format!("unsafe-{provider}")),
            &root,
        );
        assert!(result.is_err(), "{provider}");
    }
}

/// A harness may declare a pool-leader Bridge hook beside the managed Pool
/// hook: a managed launch selects and materializes exactly the Pool hook,
/// an ordinary launch receives every configured hook, and a missing or
/// duplicated Pool hook still refuses the managed role.
#[test]
fn managed_launch_receives_only_the_pool_hook_beside_a_leader_hook() {
    use agent_run_adapters::managed_role::{launch_build_pins, select};
    use agent_run_config::{config::Hook, provider_config::ManagedAttemptBinding};
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    fs::create_dir_all(root.join("accounts/codex/work")).unwrap();
    fs::write(root.join("accounts/codex/work/auth.json"), "{}\n").unwrap();
    let pool = root.join("pool-frontend");
    let hook = root.join("bridge-hook");
    fs::copy("/usr/bin/true", &pool).unwrap();
    fs::copy("/usr/bin/false", &hook).unwrap();
    fs::set_permissions(&pool, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o700)).unwrap();
    config.mcp.insert("pool".into(),serde_json::from_value(serde_json::json!({"transport":"stdio","command":pool,"args":["mcp","--config",root.join("pool.toml")],"env_from":[],"approval_mode":"approve","allowed_tools":["pool_get"]})).unwrap());
    let bridge = |matcher: &str, channel: &str| Hook {
        event: "PreToolUse".into(),
        command: vec![
            hook.to_string_lossy().into_owned(),
            channel.into(),
            "claude-code".into(),
        ],
        matcher: Some(matcher.into()),
    };
    let pool_hook = bridge("mcp__pool__.*", "managed");
    let leader_hook = bridge("mcp__pool-leader__.*", "leader");
    let set_hooks = |config: &mut ProviderConfig, hooks: &[&Hook]| {
        for harness in config.harnesses.values_mut() {
            harness.hooks = hooks.iter().map(|hook| (*hook).clone()).collect();
        }
    };
    set_hooks(&mut config, &[&leader_hook, &pool_hook]);
    config.managed_attempt_binding = Some(Box::new(ManagedAttemptBinding {
        enabled: true,
        role_name: "managed".into(),
        pool_server: "pool".into(),
        pool_executable_sha256: agent_run_platform::fs::sha256(&fs::read(&pool).unwrap()),
        bridge_hook_sha256: agent_run_platform::fs::sha256(&fs::read(&hook).unwrap()),
        host_id: "host".into(),
        pool_resident_executable: None,
        pool_resident_sha256: None,
        transport: None,
        codex_code_mode_host_sha256: None,
        bridge_receipt_readers: vec![],
        bridge_custody_readers: vec![],
    }));
    let profile = Profile {
        name: "managed".into(),
        body: "fixture".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec!["pool".into()],
        mcp_tools: BTreeMap::new(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: false,
    };
    let managed = resolve_role_plan(&profile, &root, &config.mcp, "account", Some("work")).unwrap();
    for harness in [HarnessId::ClaudeCode, HarnessId::Codex] {
        let selected = select(&config, harness, &managed, true).unwrap().unwrap();
        assert_eq!(
            selected.bridge_hook.matcher.as_deref(),
            Some("mcp__pool__.*")
        );
        assert_eq!(selected.bridge_hook.command, pool_hook.command);
    }

    // Managed homes: exactly the Pool hook, in the native form of each harness.
    let catalog = catalog(&config);
    let pre_tool_use = |home: &Path, codex: bool| -> Vec<serde_json::Value> {
        let hooks = if codex {
            let native: toml::Value =
                toml::from_str(&fs::read_to_string(home.join("config.toml")).unwrap()).unwrap();
            serde_json::to_value(&native["hooks"]).unwrap()
        } else {
            let settings: serde_json::Value =
                serde_json::from_str(&fs::read_to_string(home.join("settings.json")).unwrap())
                    .unwrap();
            settings["hooks"].clone()
        };
        hooks["PreToolUse"].as_array().cloned().unwrap_or_default()
    };
    let claude_hook = |matcher: &str, channel: &str| {
        serde_json::json!({
            "matcher": matcher,
            "hooks": [{
                "type": "command",
                "command": format!("{} {channel} claude-code", hook.display()),
                "timeout": 600,
            }],
        })
    };
    for (provider, model, account, codex) in [
        ("codex-plus", "gpt", "acct-native", true),
        ("claude-main", "sonnet", "acct-claude", false),
    ] {
        let home = root.join(format!("managed-{provider}"));
        materialize_selected(
            &config,
            &catalog,
            &provider.parse().unwrap(),
            model,
            &account.parse().unwrap(),
            &managed,
            &root,
            &home,
            &root,
        )
        .unwrap();
        let groups = pre_tool_use(&home, codex);
        if codex {
            assert_eq!(groups.len(), 1, "{groups:?}");
            // Codex's native Pool name; the rewrite itself is unchanged.
            assert_eq!(groups[0]["matcher"], "mcp__pool__.*");
            let native = fs::read_to_string(home.join("config.toml")).unwrap();
            assert!(!native.contains("pool-leader") && !native.contains(" leader "));
        } else {
            assert_eq!(groups, vec![claude_hook("mcp__pool__.*", "managed")]);
            let settings: serde_json::Value =
                serde_json::from_str(&fs::read_to_string(home.join("settings.json")).unwrap())
                    .unwrap();
            assert_eq!(
                settings["hooks"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .collect::<Vec<_>>(),
                vec!["PreToolUse"]
            );
        }
    }

    // An ordinary launch on the same harness receives every configured hook.
    let ordinary = role(&root, false);
    let home = root.join("ordinary-claude-main");
    materialize_selected(
        &config,
        &catalog,
        &"claude-main".parse().unwrap(),
        "sonnet",
        &"acct-claude".parse().unwrap(),
        &ordinary,
        &root,
        &home,
        &root,
    )
    .unwrap();
    assert_eq!(
        pre_tool_use(&home, false),
        vec![
            claude_hook("mcp__pool-leader__.*", "leader"),
            claude_hook("mcp__pool__.*", "managed"),
        ]
    );

    // A missing, duplicated or non-PreToolUse Pool hook refuses the managed
    // role; the leader hook never stands in for it.
    let mut post = pool_hook.clone();
    post.event = "PostToolUse".into();
    for hooks in [
        vec![&leader_hook],
        vec![],
        vec![&pool_hook, &leader_hook, &pool_hook],
        vec![&leader_hook, &post],
        vec![&pool_hook, &post],
    ] {
        let mut refused = config.clone();
        set_hooks(&mut refused, &hooks);
        for harness in [HarnessId::ClaudeCode, HarnessId::Codex] {
            assert!(
                select(&refused, harness, &managed, true).is_err(),
                "{harness:?} {hooks:?}"
            );
        }
    }

    // Adding or changing the leader hook after admission leaves a frozen
    // managed role launchable; changing its Pool hook is still refused.
    let mut frozen = config.clone();
    set_hooks(&mut frozen, &[&pool_hook]);
    let mut current = config.clone();
    set_hooks(
        &mut current,
        &[&pool_hook, &bridge("mcp__pool-leader__.*", "other")],
    );
    let launch = launch_build_pins(&frozen, &current, HarnessId::ClaudeCode).unwrap();
    assert_eq!(launch.harnesses[&HarnessId::ClaudeCode].hooks.len(), 1);
    let mut changed = current.clone();
    set_hooks(&mut changed, &[&bridge("mcp__pool__.*", "changed")]);
    assert!(launch_build_pins(&frozen, &changed, HarnessId::ClaudeCode).is_err());
    let mut removed = current.clone();
    set_hooks(&mut removed, &[&leader_hook]);
    assert!(launch_build_pins(&frozen, &removed, HarnessId::ClaudeCode).is_err());
}

/// Exercises the sealed Codex config and the normal launch redactor after the
/// operator's header file is removed. Historical homes have no exporter.
#[tokio::test]
async fn codex_otel_is_sealed_and_redacted_at_launch() {
    use agent_run_adapters::engine_launch::{LaunchKind, SpawnError};
    use agent_run_config::provider_config::CodexOtel;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let binary = fake_engine(root);
    fs::write(
        &binary,
        "#!/bin/sh\n/bin/cat \"$CODEX_HOME/config.toml\" >&2\n",
    )
    .unwrap();
    let legacy = config(root, &binary);
    let mut enabled = legacy.clone();
    let headers_file = root.join("otel-headers");
    let secret = r#"synthetic-otel-"secret"="#;
    fs::write(&headers_file, format!("x-stats-token={secret}\n")).unwrap();
    fs::set_permissions(&headers_file, fs::Permissions::from_mode(0o600)).unwrap();
    enabled.harnesses.get_mut(&HarnessId::Codex).unwrap().otel = Some(CodexOtel {
        endpoint: "http://127.0.0.1:4318/v1/logs".into(),
        protocol: "json".into(),
        headers_file: headers_file.clone(),
    });
    let catalog = catalog(&legacy);
    let role = role(root, false);
    let provider: ProviderId = "codex-plus".parse().unwrap();
    let account = "acct-native".parse().unwrap();
    let materialize = |config: &ProviderConfig, home: &Path| {
        materialize_selected(
            config, &catalog, &provider, "gpt", &account, &role, root, home, root,
        )
        .unwrap()
        .1
    };
    let login = root.join("accounts/codex/work");
    fs::create_dir_all(&login).unwrap();
    fs::write(login.join("auth.json"), "{}").unwrap();
    let old_home = root.join("old-run");
    let new_home = root.join("new-run");
    let old_digest = materialize(&legacy, &old_home);
    let new_digest = materialize(&enabled, &new_home);
    let read = |home: &Path| -> toml::Value {
        toml::from_str(&fs::read_to_string(home.join("config.toml")).unwrap()).unwrap()
    };
    assert!(read(&old_home).get("otel").is_none());
    assert_ne!(old_digest, new_digest);
    assert_eq!(
        serde_json::to_value(&read(&new_home)["otel"]).unwrap(),
        serde_json::json!({
            "exporter": {"otlp-http": {
                "endpoint": "http://127.0.0.1:4318/v1/logs",
                "protocol": "json",
                "headers": {"x-stats-token": secret},
            }},
            "log_user_prompt": false,
        })
    );
    assert_eq!(
        fs::metadata(new_home.join("config.toml"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    fs::remove_file(headers_file).unwrap();
    let launch = |config: &ProviderConfig, home: &Path, digest| {
        let authority = make_authority(
            &catalog,
            &provider,
            "gpt",
            &role,
            root,
            digest,
            "acct-native",
        );
        plan_selected(
            config,
            &catalog,
            &authority,
            &account,
            home,
            root,
            &BTreeMap::from([("HOME".into(), root.display().to_string())]),
            &FakeReader,
            "fixture",
            None,
        )
    };
    launch(&legacy, &old_home, old_digest.clone()).unwrap();
    assert!(launch(&enabled, &old_home, old_digest).is_err());
    let plan = launch(&enabled, &new_home, new_digest).unwrap();
    assert!(
        plan.launch
            .environment
            .values()
            .all(|value| !value.contains(secret))
    );
    let mut process = match plan.launch_process(
        LaunchKind::Rpc,
        &new_home,
        &enabled.harnesses[&HarnessId::Codex],
        None,
    ) {
        Ok(process) => process,
        Err(SpawnError::NotStarted(error)) => panic!("fixture launch refused: {error}"),
        Err(SpawnError::Started(started)) => {
            started.cleanup_blocking(std::time::Duration::from_secs(2));
            panic!("fixture launch wrapping failed");
        }
    };
    assert_eq!(process.reap().await, Some(0));
    assert_eq!(
        process.redact(&format!("response {secret}")),
        "response <redacted>"
    );
    let tail = process.diagnostic_tail().unwrap();
    assert!(tail.contains("\"x-stats-token\" = \"<redacted>\""));
    assert!(!tail.contains("synthetic-otel"));
}

/// Cross-UID workers can seal and start even when they cannot open the header file.
#[tokio::test]
async fn codex_otel_is_skipped_for_cross_uid_workers() {
    use agent_run_adapters::{
        engine_launch::{LaunchKind, SpawnError},
        provider::materialize_selected_for_route,
    };
    use agent_run_config::provider_config::CodexOtel;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut config = config(root, &fake_engine(root));
    let harness = config.harnesses.get_mut(&HarnessId::Codex).unwrap();
    harness.otel = Some(CodexOtel {
        endpoint: "http://127.0.0.1:4318/v1/logs".into(),
        protocol: "json".into(),
        headers_file: root.join("unavailable-to-worker"),
    });
    // SAFETY: geteuid has no preconditions. Flipping one bit guarantees a distinct UID.
    let config_owner_uid = Some(unsafe { libc::geteuid() } ^ 1);
    let catalog = catalog(&config);
    let role = role(root, false);
    let provider: ProviderId = "codex-gateway".parse().unwrap();
    let account = "acct-openai".parse().unwrap();
    let home = root.join("run");
    let (_, digest) = materialize_selected_for_route(
        &config,
        &catalog,
        &provider,
        "gpt",
        &account,
        &role,
        root,
        &home,
        root,
        config_owner_uid,
    )
    .unwrap();
    let native: toml::Value =
        toml::from_str(&fs::read_to_string(home.join("config.toml")).unwrap()).unwrap();
    assert!(native.get("otel").is_none());

    let authority = make_authority(
        &catalog,
        &provider,
        "gpt",
        &role,
        root,
        digest,
        "acct-openai",
    );
    let plan = plan_selected(
        &config,
        &catalog,
        &authority,
        &account,
        &home,
        root,
        &BTreeMap::from([("HOME".into(), root.display().to_string())]),
        &FakeReader,
        "fixture",
        None,
    )
    .unwrap();
    let mut process = match plan.launch_process(
        LaunchKind::Rpc,
        &home,
        &config.harnesses[&HarnessId::Codex],
        config_owner_uid,
    ) {
        Ok(process) => process,
        Err(SpawnError::NotStarted(error)) => panic!("fixture launch refused: {error}"),
        Err(SpawnError::Started(started)) => {
            started.cleanup_blocking(std::time::Duration::from_secs(2));
            panic!("fixture launch wrapping failed");
        }
    };
    assert_eq!(process.reap().await, Some(0));
}

/// Configures a native OpenCode provider `zen` whose harness declares
/// `plugins` with `options`, returning the config, catalog, provider and role.
fn opencode_plugin_setup(
    root: &Path,
    plugins: Vec<std::path::PathBuf>,
    options: BTreeMap<String, toml::Table>,
) -> (
    ProviderConfig,
    ProviderCatalog,
    ProviderId,
    ResolvedRolePlan,
) {
    let mut config = config(root, &fake_engine(root));
    let mut harness = config.harnesses[&HarnessId::Codex].clone();
    harness.home = root.join("opencode");
    harness.plugins = plugins;
    harness.plugin_options = options;
    config.harnesses.insert(HarnessId::OpenCode, harness);
    let mut provider = config.providers[&"codex-gateway".parse().unwrap()].clone();
    provider.harness = HarnessId::OpenCode;
    provider.connection = agent_run_domain::ProviderConnection::Native;
    provider.auth_family = "opencode".parse().unwrap();
    provider.models[0].native_model = Some("opencode/big-pickle".into());
    provider.bindings[0].account = "acct-opencode".parse().unwrap();
    let provider_id: ProviderId = "zen".parse().unwrap();
    config.providers = BTreeMap::from([(provider_id.clone(), provider)]);
    let mut profile = agent_run_adapters::provider::profile(&role(root, false));
    profile.mcp.clear();
    let role = resolve_role_plan(&profile, root, &BTreeMap::new(), "global", None).unwrap();
    let catalog = config
        .resolve_catalog(vec![AccountRecord {
            account_id: "acct-opencode".parse().unwrap(),
            auth_family: "opencode".parse().unwrap(),
            secret_ref: "native:opencode".parse().unwrap(),
            status: AccountStatus::Enabled,
        }])
        .unwrap();
    (config, catalog, provider_id, role)
}

/// Declared OpenCode plugins are copied into the sealed home, projected into
/// `opencode.json` with their options, and pinned: a later source edit does
/// not reach the sealed copy, while tampering with that copy refuses resume.
#[test]
fn opencode_declared_plugins_are_sealed_with_options_and_pinned() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    let lsp = root.join("agent-lsp/opencode");
    let plain = root.join("plain-plugin");
    for (dir, name) in [(&lsp, "agent-lsp-opencode"), (&plain, "plain")] {
        fs::create_dir_all(dir).unwrap();
        fs::write(
            dir.join("package.json"),
            format!(r#"{{"name":"{name}","type":"module","main":"index.js"}}"#),
        )
        .unwrap();
        fs::write(dir.join("index.js"), "export default {};\n").unwrap();
    }
    let options = BTreeMap::from([(
        "opencode".to_owned(),
        toml::from_str("socket = '/srv/lsp.sock'\ndaemon = '/usr/bin/agent-lsp'").unwrap(),
    )]);
    let (config, catalog, provider_id, role) =
        opencode_plugin_setup(&root, vec![lsp.clone(), plain], options);
    let home = root.join("sealed");
    let (_, digest) = materialize_selected(
        &config,
        &catalog,
        &provider_id,
        "gpt",
        &"acct-opencode".parse().unwrap(),
        &role,
        &root,
        &home,
        &root,
    )
    .unwrap();
    let rendered: serde_json::Value =
        serde_json::from_slice(&fs::read(home.join("opencode.json")).unwrap()).unwrap();
    let sealed_lsp = home.join("opencode-plugins/opencode");
    assert_eq!(
        rendered["plugins"],
        serde_json::json!([
            {"package": sealed_lsp, "options": {"socket": "/srv/lsp.sock", "daemon": "/usr/bin/agent-lsp"}},
            home.join("opencode-plugins/plain-plugin"),
        ])
    );
    let sealed = sealed_lsp.join("index.js");
    assert_eq!(fs::read(&sealed).unwrap(), b"export default {};\n");
    let host = BTreeMap::from([("HOME".into(), root.display().to_string())]);
    let authority = make_authority(
        &catalog,
        &provider_id,
        "gpt",
        &role,
        &root,
        digest,
        "acct-opencode",
    );
    let plan = |config: &ProviderConfig| {
        plan_selected(
            config,
            &catalog,
            &authority,
            &"acct-opencode".parse().unwrap(),
            &home,
            &root,
            &host,
            &FakeReader,
            "task",
            None,
        )
    };
    // A source edit after sealing neither changes the copy nor blocks resume.
    fs::write(lsp.join("index.js"), "throw new Error('changed');\n").unwrap();
    plan(&config).unwrap();
    assert_eq!(fs::read(&sealed).unwrap(), b"export default {};\n");
    // Tampering with the sealed copy is an integrity refusal.
    fs::set_permissions(&sealed, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&sealed, "throw new Error('tampered');\n").unwrap();
    assert!(plan(&config).is_err());
}

/// A plugin containing a symlink is refused before any home is sealed.
#[test]
fn opencode_plugin_with_symlink_is_refused_at_materialization() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    let plugin = root.join("linked");
    fs::create_dir_all(&plugin).unwrap();
    fs::write(plugin.join("package.json"), r#"{"name":"linked"}"#).unwrap();
    fs::write(root.join("outside.js"), "export default {};\n").unwrap();
    std::os::unix::fs::symlink(root.join("outside.js"), plugin.join("index.js")).unwrap();
    let (config, catalog, provider_id, role) =
        opencode_plugin_setup(&root, vec![plugin], BTreeMap::new());
    let error = materialize_selected(
        &config,
        &catalog,
        &provider_id,
        "gpt",
        &"acct-opencode".parse().unwrap(),
        &role,
        &root,
        &root.join("sealed"),
        &root,
    )
    .unwrap_err();
    assert!(error.to_string().contains("snapshot entry must be regular"));
}

/// Claude Code native subagents are a frozen per-role opt-in: only an
/// opted-in role gets `Agent` in `--tools`/`--allowedTools`; the default
/// payload carries no `subagents` key (historical digests hold), the flag
/// survives the payload round trip, and Codex launches are unchanged.
#[test]
fn claude_subagents_follow_the_frozen_role_opt_in() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let config = config(&root, &fake_engine(&root));
    let account_home = agent_run_adapters::materialize::account_home(
        &root,
        agent_run_config::config::Adapter::Codex,
        "work",
    );
    fs::create_dir_all(&account_home).unwrap();
    fs::write(account_home.join("auth.json"), "{}\n").unwrap();
    fs::set_permissions(
        account_home.join("auth.json"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let catalog = catalog(&config);
    let default_role = role(&root, false);
    assert!(!default_role.subagents);
    assert!(default_role.to_payload().get("subagents").is_none());
    let mut profile = Profile {
        name: "review".into(),
        body: "Review safely.".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: true,
    };
    let opted =
        resolve_role_plan(&profile, &root, &BTreeMap::new(), "account", Some("work")).unwrap();
    assert!(opted.subagents);
    assert_eq!(opted.to_payload()["subagents"], true);
    assert_ne!(opted.config_revision, default_role.config_revision);
    assert!(
        ResolvedRolePlan::from_payload(&opted.to_payload())
            .unwrap()
            .subagents
    );
    let mut forged = default_role.to_payload();
    forged["subagents"] = serde_json::json!(false);
    assert!(ResolvedRolePlan::from_payload(&forged).is_err());
    profile.required_constraints = BTreeSet::from([Constraint::ResearchToolsOnly]);
    profile.network = true;
    assert!(profile.validate_research().is_err());

    for (role, expect_agent) in [(&default_role, false), (&opted, true)] {
        for (provider, model, account) in [
            ("claude-main", "sonnet", "acct-claude"),
            ("codex-plus", "gpt", "acct-native"),
        ] {
            let run_home = root.join(format!("{provider}-{expect_agent}"));
            let provider: ProviderId = provider.parse().unwrap();
            let account_id = account.parse().unwrap();
            let (_, digest) = materialize_selected(
                &config,
                &catalog,
                &provider,
                model,
                &account_id,
                role,
                &root,
                &run_home,
                &root,
            )
            .unwrap();
            let authority =
                make_authority(&catalog, &provider, model, role, &root, digest, account);
            let plan = plan_selected(
                &config,
                &catalog,
                &authority,
                &account_id,
                &run_home,
                &root,
                &BTreeMap::from([("HOME".into(), root.display().to_string())]),
                &FakeReader,
                "task",
                None,
            )
            .unwrap();
            if provider.as_str() == "codex-plus" {
                assert_eq!(plan.launch.args, ["app-server"]);
                continue;
            }
            let value = |flag: &str| {
                plan.launch.args[plan.launch.args.iter().position(|arg| arg == flag).unwrap() + 1]
                    .clone()
            };
            let lists = |flag: &str| value(flag).split(',').any(|tool| tool == "Agent");
            assert_eq!(lists("--tools"), expect_agent);
            assert_eq!(lists("--allowedTools"), expect_agent);
            assert!(!lists("--disallowedTools"));
        }
    }
}

/// `[memory_brief] pull_generation` reaches only the `SessionStart` Bridge
/// hook of both harnesses, with its own Codex trust receipt; without it the
/// rendered hooks are the configured ones. The delivery choice itself does not change the rendering.
#[test]
fn pull_generation_is_rendered_on_the_session_start_bridge_hook() {
    use agent_run_config::{config::Hook, provider_config::BriefDelivery};
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    for (id, harness) in &mut config.harnesses {
        for event in ["SessionStart", "Stop"] {
            harness.hooks.push(Hook {
                event: event.into(),
                command: vec![
                    "/opt/bridge-hook".into(),
                    "/run/bridge.sock".into(),
                    id.as_str().into(),
                ],
                matcher: None,
            });
        }
    }
    let account_home = agent_run_adapters::materialize::account_home(
        &root,
        agent_run_config::config::Adapter::Codex,
        "work",
    );
    fs::create_dir_all(&account_home).unwrap();
    fs::write(account_home.join("auth.json"), "{}\n").unwrap();
    fs::set_permissions(
        account_home.join("auth.json"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let catalog = catalog(&config);
    let role = role(&root, false);
    let mut trust = BTreeSet::new();
    for (name, delivery, generation) in [
        ("default", BriefDelivery::Run, None),
        ("shadow", BriefDelivery::Run, Some(7)),
        ("bridge", BriefDelivery::Bridge, Some(8)),
    ] {
        config.memory_brief.delivery = delivery;
        config.memory_brief.pull_generation = generation;
        for (provider, model, account, harness) in [
            ("codex-plus", "gpt", "acct-native", "codex"),
            ("claude-main", "sonnet", "acct-claude", "claude-code"),
        ] {
            let home = root.join(format!("{name}-{provider}"));
            materialize_selected(
                &config,
                &catalog,
                &provider.parse().unwrap(),
                model,
                &account.parse().unwrap(),
                &role,
                &root,
                &home,
                &root,
            )
            .unwrap();
            let native: serde_json::Value = if harness == "codex" {
                let text = fs::read_to_string(home.join("config.toml")).unwrap();
                serde_json::to_value(toml::from_str::<toml::Value>(&text).unwrap()).unwrap()
            } else {
                serde_json::from_slice(&fs::read(home.join("settings.json")).unwrap()).unwrap()
            };
            let plain = format!("/opt/bridge-hook /run/bridge.sock {harness}");
            let expected = match generation {
                Some(generation) => format!("{plain} --pull-gen {generation}"),
                None => plain.clone(),
            };
            let hooks = &native["hooks"];
            assert_eq!(hooks["SessionStart"].as_array().unwrap().len(), 1);
            let start = &hooks["SessionStart"][0]["hooks"][0];
            assert_eq!(start["command"], expected.as_str(), "{name} {provider}");
            assert_eq!(hooks["Stop"][0]["hooks"][0]["command"], plain.as_str());
            if harness == "codex" {
                let key = format!("{}:session_start:0:0", home.join("config.toml").display());
                let hash = hooks["state"][key.as_str()]["trusted_hash"]
                    .as_str()
                    .unwrap();
                assert!(trust.insert(hash.to_owned()), "{name}: stale trust receipt");
            }
        }
    }
}

/// A managed home bounds the memory brief's hook well inside the managed
/// preflight deadline; every other hook keeps its timeout.
#[test]
fn managed_brief_hook_ends_inside_the_preflight_deadline() {
    use agent_run_config::provider_config::ManagedAttemptBinding;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut config = config(&root, &fake_engine(&root));
    fs::create_dir_all(root.join("accounts/codex/work")).unwrap();
    fs::write(root.join("accounts/codex/work/auth.json"), "{}\n").unwrap();
    let pool = root.join("pool-frontend");
    let hook = root.join("bridge-hook");
    fs::copy("/usr/bin/true", &pool).unwrap();
    fs::copy("/usr/bin/false", &hook).unwrap();
    fs::set_permissions(&pool, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o700)).unwrap();
    config.mcp.insert("pool".into(),serde_json::from_value(serde_json::json!({"transport":"stdio","command":pool,"args":["mcp","--config",root.join("pool.toml")],"env_from":[],"approval_mode":"approve","allowed_tools":["pool_get"]})).unwrap());
    for (id, harness) in config.harnesses.iter_mut() {
        let command = hook.to_string_lossy().into_owned();
        harness.hooks = vec![
            agent_run_config::config::Hook {
                event: "PreToolUse".into(),
                command: vec![command.clone()],
                matcher: Some("mcp__pool__.*".into()),
            },
            agent_run_config::config::Hook {
                event: "SessionStart".into(),
                command: vec![command, "/run/bridge.sock".into(), id.to_string()],
                matcher: None,
            },
        ];
    }
    config.memory_brief.pull_generation = Some(8);
    config.managed_attempt_binding = Some(Box::new(ManagedAttemptBinding {
        enabled: true,
        role_name: "managed".into(),
        pool_server: "pool".into(),
        pool_executable_sha256: agent_run_platform::fs::sha256(&fs::read(&pool).unwrap()),
        bridge_hook_sha256: agent_run_platform::fs::sha256(&fs::read(&hook).unwrap()),
        host_id: "host".into(),
        pool_resident_executable: None,
        pool_resident_sha256: None,
        transport: None,
        codex_code_mode_host_sha256: None,
        bridge_receipt_readers: vec![],
        bridge_custody_readers: vec![],
    }));
    let profile = Profile {
        name: "managed".into(),
        body: "fixture".into(),
        write: false,
        network: false,
        revision: "1".into(),
        canonical: true,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec!["pool".into()],
        mcp_tools: BTreeMap::new(),
        required_constraints: BTreeSet::from([Constraint::WebToolsDisabled]),
        subagents: false,
    };
    let role = resolve_role_plan(&profile, &root, &config.mcp, "account", Some("work")).unwrap();
    for (provider, model, account) in [
        ("codex-plus", "gpt", "acct-native"),
        ("claude-main", "sonnet", "acct-claude"),
    ] {
        let home = root.join(provider);
        materialize_selected(
            &config,
            &catalog(&config),
            &provider.parse().unwrap(),
            model,
            &account.parse().unwrap(),
            &role,
            &root,
            &home,
            &root,
        )
        .unwrap();
        let native: serde_json::Value = if provider == "codex-plus" {
            let text = fs::read_to_string(home.join("config.toml")).unwrap();
            serde_json::to_value(toml::from_str::<toml::Value>(&text).unwrap()).unwrap()
        } else {
            serde_json::from_slice(&fs::read(home.join("settings.json")).unwrap()).unwrap()
        };
        let timeout = |event: &str| {
            native["hooks"][event][0]["hooks"][0]["timeout"]
                .as_u64()
                .unwrap()
        };
        // The managed preflight allows 30 s, MCP settling included.
        let brief = timeout("SessionStart");
        let preflight = agent_run_adapters::managed_role::CLAUDE_PREFLIGHT_SECS;
        assert!(brief > 2 && brief <= preflight / 2, "{provider}: {brief}");
        assert_eq!(timeout("PreToolUse"), 600, "{provider}");
    }
}
