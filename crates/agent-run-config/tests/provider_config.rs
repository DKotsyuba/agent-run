//! V2 harness/provider parsing, account cross-references, and safe snapshots.

use agent_run_config::provider_config::ProviderConfig;
use agent_run_domain::{
    AccountId, AuthFamily, SecretRef,
    catalog::{AccountRecord, AccountStatus, ProviderConnection},
};
use std::{fs, os::unix::fs::PermissionsExt, path::Path, str::FromStr};

/// Builds one v2 document with two harnesses and three arbitrary provider ids.
fn document(home: &Path) -> String {
    format!(
        r#"
schema_version = 2
[environments.fixture.variables]
VALUE = "fake-secret-value"
[harnesses.codex]
binary = "/bin/true"
home = "{home}/codex"
[harnesses.claude-code]
binary = "/bin/true"
home = "{home}/claude"
[providers.codex]
harness = "codex"
connection = {{ kind = "native" }}
auth_family = "openai"
limits_source = "none"
recommendations = ["native subscription"]
[[providers.codex.models]]
id = "gpt"
native_model = "gpt-native"
params = {{ effort = "medium" }}
allowed_params = {{ effort = ["medium", "high"] }}
recommendations = ["coding"]
restrictions = ["web_tools_disabled"]
[[providers.codex.bindings]]
label = "personal"
account = "acct-native"
[providers.codex-plus]
harness = "codex"
connection = {{ kind = "native" }}
auth_family = "openai"
limits_source = "none"
priority_multiplier = 5.0
[[providers.codex-plus.models]]
id = "gpt"
[[providers.codex-plus.bindings]]
label = "plus"
account = "acct-native"
priority_multiplier = 2.0
models = ["gpt"]
[providers.glm]
harness = "claude-code"
connection = {{ kind = "custom", endpoint = "https://api.example.com/messages", protocol = "messages" }}
auth_family = "anthropic"
limits_source = "exec"
collector = {{ command = "/bin/bash", args = ["/collectors/glm.sh"] }}
[[providers.glm.models]]
id = "glm-5.3"
native_model = "glm-5.3[1m]"
[[providers.glm.bindings]]
label = "work"
account = "acct-glm"
"#,
        home = home.display()
    )
}

/// Live configuration requires an existing absolute source and hashes its path.
#[test]
fn worker_instructions_file_config() {
    let home = tempfile::tempdir().unwrap();
    let text = document(home.path());
    let with_path = |path: &Path| {
        text.replace(
            "[providers.glm]\n",
            &format!("[providers.glm]\nworker_instructions_file = {:?}\n", path),
        )
    };
    let path = home.path().join("rules.md");
    for invalid_path in [Path::new("rules.md"), &path] {
        let error = ProviderConfig::parse(&with_path(invalid_path), home.path()).unwrap_err();
        assert!(error.to_string().contains("worker_instructions_file"));
    }
    fs::write(&path, "Check the results.").unwrap();
    let configured = ProviderConfig::parse(&with_path(&path), home.path()).unwrap();
    let absent = ProviderConfig::parse(&text, home.path()).unwrap();
    assert_eq!(
        configured.providers[&"glm".parse().unwrap()]
            .worker_instructions_file
            .as_ref(),
        Some(&path),
    );
    assert!(
        serde_json::to_value(&absent).unwrap()["providers"]["glm"]
            .get("worker_instructions_file")
            .is_none()
    );
    assert_ne!(configured.snapshot().unwrap(), absent.snapshot().unwrap());
}

/// `[[providers.<id>.worker_instructions]]` entries reuse the file validation,
/// accept an optional filter naming only the provider's own models, and
/// resolve after the plain file in declaration order for each model.
#[test]
fn filtered_worker_instructions_config() {
    let home = tempfile::tempdir().unwrap();
    let text = document(home.path()).replace(
        "[[providers.glm.bindings]]",
        "[[providers.glm.models]]\nid = \"glm-air\"\n[[providers.glm.bindings]]",
    );
    let base = home.path().join("base.md");
    let only = home.path().join("only.md");
    let all = home.path().join("all.md");
    let with = |entries: &str| format!("{text}{entries}");
    let entry = |path: &Path, models: Option<&str>| {
        format!(
            "[[providers.glm.worker_instructions]]\nfile = {path:?}\n{}",
            models
                .map(|list| format!("models = {list}\n"))
                .unwrap_or_default()
        )
    };
    // A missing or relative source is refused like the plain file.
    let error = ProviderConfig::parse(&with(&entry(&only, None)), home.path()).unwrap_err();
    assert!(error.to_string().contains("worker_instructions_file"));
    for path in [&base, &only, &all] {
        fs::write(path, "rules").unwrap();
    }
    let error =
        ProviderConfig::parse(&with(&entry(Path::new("only.md"), None)), home.path()).unwrap_err();
    assert!(error.to_string().contains("worker_instructions_file"));
    // Unknown and empty filters are refused at load.
    for models in [r#"["glm-5.3", "missing"]"#, "[]"] {
        let error =
            ProviderConfig::parse(&with(&entry(&only, Some(models))), home.path()).unwrap_err();
        assert!(
            error.to_string().contains("worker_instructions models"),
            "{error}"
        );
    }
    let unfiltered = ProviderConfig::parse(&text, home.path()).unwrap();
    let configured = ProviderConfig::parse(
        &with(&format!(
            "{}{}",
            entry(&only, Some(r#"["glm-air"]"#)),
            entry(&all, None)
        ))
        .replace(
            "[providers.glm]\n",
            &format!("[providers.glm]\nworker_instructions_file = {base:?}\n"),
        ),
        home.path(),
    )
    .unwrap();
    let glm = &configured.providers[&"glm".parse().unwrap()];
    assert_eq!(
        glm.worker_instruction_files("glm-air"),
        vec![base.as_path(), only.as_path(), all.as_path()]
    );
    assert_eq!(
        glm.worker_instruction_files("glm-5.3"),
        vec![base.as_path(), all.as_path()]
    );
    assert!(
        serde_json::to_value(&unfiltered).unwrap()["providers"]["glm"]
            .get("worker_instructions")
            .is_none()
    );
    assert_ne!(
        configured.snapshot().unwrap(),
        unfiltered.snapshot().unwrap()
    );
}

/// Ordered Claude bindings are opt-in and leave legacy normalized snapshots unchanged.
#[test]
fn ordered_accounts_preserve_snapshots_and_validate_connections() {
    let home = tempfile::tempdir().unwrap();
    let text = document(home.path());
    let legacy = ProviderConfig::parse(&text, home.path()).unwrap();
    let legacy_json = serde_json::to_value(&legacy).unwrap();
    for provider in legacy_json["providers"].as_object().unwrap().values() {
        assert!(provider.get("ordered_accounts").is_none());
        assert!(
            provider["bindings"]
                .as_array()
                .unwrap()
                .iter()
                .all(|binding| binding.get("connection").is_none())
        );
    }
    let explicit_false = text.replace(
        "[providers.glm]",
        "[providers.glm]\nordered_accounts = false",
    );
    let restored = ProviderConfig::parse(&explicit_false, home.path()).unwrap();
    assert_eq!(
        serde_json::to_vec(&legacy).unwrap(),
        serde_json::to_vec(&restored).unwrap()
    );
    assert_eq!(legacy.snapshot().unwrap(), restored.snapshot().unwrap());
    let reread: ProviderConfig = serde_json::from_value(legacy_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&reread).unwrap(), legacy_json);
    assert_eq!(reread.snapshot().unwrap(), legacy.snapshot().unwrap());

    let ordered = text
        .replace("[providers.glm]", "[providers.glm]\nordered_accounts = true")
        .replace("limits_source = \"exec\"\ncollector = { command = \"/bin/bash\", args = [\"/collectors/glm.sh\"] }", "limits_source = \"none\"");
    let ordered = format!(
        "{ordered}\n[[providers.glm.bindings]]\nlabel='backup'\naccount='acct-backup'\nconnection={{kind='native'}}\npriority_multiplier=0.5\n"
    );
    let config = ProviderConfig::parse(&ordered, home.path()).unwrap();
    let mut registered = accounts();
    registered.push(AccountRecord {
        account_id: "acct-backup".parse().unwrap(),
        auth_family: "anthropic".parse().unwrap(),
        secret_ref: "named:claude-code:backup".parse().unwrap(),
        status: AccountStatus::Enabled,
    });
    let catalog = config.resolve_catalog(registered).unwrap();
    let definition = catalog.provider(&"glm".parse().unwrap()).unwrap();
    assert!(definition.ordered_accounts);
    assert_eq!(
        definition.connection_for(&"acct-backup".parse().unwrap(), "glm-5.3"),
        Some(&ProviderConnection::Native)
    );
    let encoded = serde_json::to_value(&config).unwrap();
    assert_eq!(encoded["providers"]["glm"]["ordered_accounts"], true);
    let mut catalog_entry = serde_json::to_value(definition).unwrap();
    catalog_entry.as_object_mut().unwrap().remove("id");
    assert_eq!(catalog_entry, encoded["providers"]["glm"]);

    for invalid in [
        ordered.replace("ordered_accounts = true", "ordered_accounts = false"),
        ordered.replace("account='acct-backup'", "account='acct-glm'"),
        ordered.replace("connection={kind='native'}", "connection={kind='custom',endpoint='https://other.example',protocol='messages'}"),
        ordered.replace("connection = { kind = \"custom\", endpoint = \"https://api.example.com/messages\", protocol = \"messages\" }", "connection = { kind = \"native\" }"),
        ordered.replace("limits_source = \"none\"\n[[providers.glm.models]]", "limits_source = \"exec\"\ncollector = { command = '/bin/bash' }\n[[providers.glm.models]]"),
    ] {
        assert!(ProviderConfig::parse(&invalid, home.path()).is_err(), "{invalid}");
    }
}

/// The global Fast flag is Codex-only and omission preserves historical normalized snapshots.
#[test]
fn harness_fast_mode_defaults_and_validation() {
    let home = tempfile::tempdir().unwrap();
    let text = document(home.path());
    let legacy = ProviderConfig::parse(&text, home.path()).unwrap();
    let encoded = serde_json::to_value(&legacy).unwrap();
    assert!(encoded["harnesses"]["codex"].get("fast_mode").is_none());
    let enabled = text.replace("[harnesses.codex]", "[harnesses.codex]\nfast_mode = true");
    let config = ProviderConfig::parse(&enabled, home.path()).expect("global Codex Fast flag");
    assert_eq!(
        serde_json::to_value(&config).unwrap()["harnesses"]["codex"]["fast_mode"],
        true
    );
    assert_ne!(legacy.snapshot().unwrap(), config.snapshot().unwrap());
    let restored: ProviderConfig = serde_json::from_value(encoded).unwrap();
    assert_eq!(legacy.snapshot().unwrap(), restored.snapshot().unwrap());
    let disabled = text.replace("[harnesses.codex]", "[harnesses.codex]\nfast_mode = false");
    assert_eq!(
        legacy.snapshot().unwrap(),
        ProviderConfig::parse(&disabled, home.path())
            .unwrap()
            .snapshot()
            .unwrap()
    );
    let wrong = text.replace(
        "[harnesses.claude-code]",
        "[harnesses.claude-code]\nfast_mode = true",
    );
    assert!(ProviderConfig::parse(&wrong, home.path()).is_err());
    let malformed = text.replace(
        "[harnesses.codex]",
        "[harnesses.codex]\nfast_mode = \"yes\"",
    );
    assert!(ProviderConfig::parse(&malformed, home.path()).is_err());
}

/// Returns fake global account records without credential bytes.
fn accounts() -> Vec<AccountRecord> {
    [
        ("acct-native", "openai", "native:codex"),
        ("acct-glm", "anthropic", "keychain:agent-run:fake-glm"),
    ]
    .into_iter()
    .map(|(id, family, reference)| AccountRecord {
        account_id: AccountId::from_str(id).unwrap(),
        auth_family: AuthFamily::from_str(family).unwrap(),
        secret_ref: SecretRef::from_str(reference).unwrap(),
        status: AccountStatus::Enabled,
    })
    .collect()
}

/// Schema 2 preserves explicit MCP controls through normalization and snapshots.
#[test]
fn mcp_controls_validate_without_changing_legacy_defaults() {
    let home = tempfile::tempdir().unwrap();
    let base = format!(
        "{}\n[mcp.shared]\ntransport='stdio'\ncommand='/bin/echo'\n",
        document(home.path())
    );
    let config = ProviderConfig::parse(
        &format!("{base}global=true\nallowed_tools=['read']\n"),
        home.path(),
    )
    .unwrap();
    assert!(config.mcp["shared"].global);
    assert_eq!(
        config.mcp["shared"].allowed_tools,
        Some(vec!["read".into()])
    );
    assert_eq!(
        serde_json::to_value(&config).unwrap()["mcp"]["shared"]["allowed_tools"],
        serde_json::json!(["read"])
    );
    for tools in ["['*']", "['read','read']", "['']", "[1]"] {
        assert!(
            ProviderConfig::parse(&format!("{base}allowed_tools={tools}\n"), home.path()).is_err()
        );
    }
    let legacy = ProviderConfig::parse(&base, home.path()).unwrap();
    assert!(
        !serde_json::to_string(&legacy.mcp)
            .unwrap()
            .contains("allowed_tools")
    );
}

/// Native aliases share one account, custom providers retain their protocol,
/// and defaults, model parameters, prose, and snapshots remain explicit.
#[test]
fn v2_resolves_named_providers_without_secret_snapshot_values() {
    let home = tempfile::tempdir().unwrap();
    let config = ProviderConfig::parse(&document(home.path()), home.path()).unwrap();
    let catalog = config.resolve_catalog(accounts()).unwrap();
    let native: AccountId = "acct-native".parse().unwrap();
    assert_eq!(catalog.aliases_of(&native).len(), 2);
    let codex = catalog.provider(&"codex".parse().unwrap()).unwrap();
    assert!(matches!(codex.connection, ProviderConnection::Native));
    assert_eq!(codex.priority_multiplier.get(), 1.0);
    assert_eq!(codex.recommendations, ["native subscription"]);
    assert_eq!(codex.models[0].native_model.as_deref(), Some("gpt-native"));
    assert_eq!(codex.models[0].allowed_params["effort"], ["medium", "high"]);
    let plus = catalog.provider(&"codex-plus".parse().unwrap()).unwrap();
    assert_eq!(plus.priority_multiplier.get(), 5.0);
    assert_eq!(plus.bindings[0].multiplier.get(), 2.0);
    assert!(matches!(
        catalog
            .provider(&"glm".parse().unwrap())
            .unwrap()
            .connection,
        ProviderConnection::Custom { .. }
    ));
    let snapshot = config.snapshot().unwrap().to_string();
    assert!(snapshot.contains("codex-plus"));
    assert!(!snapshot.contains("fake-secret-value"));
    assert!(!snapshot.contains("keychain:fake"));
}

/// New configuration rejects unimplemented parameter keys, while an older
/// frozen catalog carrying one remains readable for its existing run.
#[test]
fn old_frozen_model_parameters_remain_resolvable() {
    let home = tempfile::tempdir().unwrap();
    let valid = document(home.path());
    assert!(
        ProviderConfig::parse(
            &valid.replace(
                "params = { effort = \"medium\" }",
                "params = { reasoning = \"medium\" }"
            ),
            home.path(),
        )
        .is_err()
    );
    let mut frozen = ProviderConfig::parse(&valid, home.path()).unwrap();
    let offering = &mut frozen
        .providers
        .get_mut(&"codex".parse().unwrap())
        .unwrap()
        .models[0];
    offering.params.remove("effort");
    offering.params.insert("reasoning".into(), "medium".into());
    assert!(frozen.snapshot().is_ok());
    assert!(frozen.resolve_catalog(accounts()).is_ok());
}

/// Structural, protocol, model, and account failures never yield a resolved catalog.
#[test]
fn v2_rejects_invalid_provider_contracts() {
    let home = tempfile::tempdir().unwrap();
    let valid = document(home.path());
    for invalid in [
        valid.replace("schema_version = 2", "schema_version = 1"),
        format!("{valid}\n[providers.codex]\n"),
        valid.replacen("id = \"gpt\"", "native_model = \"gpt\"", 1),
        valid.replace(
            "binary = \"/bin/true\"",
            "binary = \"/bin/true\"\nunknown = 1",
        ),
        valid.replace("models = [\"gpt\"]", "models = [\"missing\"]"),
        valid.replace("priority_multiplier = 5.0", "priority_multiplier = -1.0"),
        valid.replace("protocol = \"messages\"", "protocol = \"responses\""),
        valid.replace(
            "connection = { kind = \"native\" }",
            "connection = { kind = \"custom\", endpoint = \"https://api.example.com\", protocol = \"responses\", auth_header = \"x_api_key\" }",
        ),
        valid.replace("https://api.example.com/messages", ""),
        valid.replace(
            "allowed_params = { effort = [\"medium\", \"high\"] }",
            "allowed_params = { effort = [] }",
        ),
        valid.replace(
            "allowed_params = { effort = [\"medium\", \"high\"] }",
            "allowed_params = { reasoning = [\"high\"] }",
        ),
        valid.replace("params = { effort = \"medium\" }", "params = { reasoning = \"medium\" }"),
    ] {
        let parsed = ProviderConfig::parse(&invalid, home.path());
        assert!(
            match parsed {
                Err(_) => true,
                Ok(config) => config.resolve_catalog(accounts()).is_err(),
            },
            "{invalid}"
        );
    }
    let config = ProviderConfig::parse(&valid, home.path()).unwrap();
    assert!(config.resolve_catalog(vec![]).is_err());
    for retired in ["native", "codexbar", "omniroute", "provider"] {
        assert!(
            ProviderConfig::parse(
                &valid.replace(
                    "limits_source = \"none\"",
                    &format!("limits_source = \"{retired}\"")
                ),
                home.path()
            )
            .is_err()
        );
    }
    // The retired CodexBar binary is schema-1 migration input only.
    let with_codexbar = format!("{valid}\n[capacity]\ncodexbar_binary = \"/bin/true\"\n");
    let error = ProviderConfig::parse(&with_codexbar, home.path()).unwrap_err();
    assert!(
        error.to_string().contains("codexbar_binary is retired"),
        "{error}"
    );
}

/// Invalid revisions leave the caller's last valid parsed value untouched.
#[test]
fn v2_reload_preserves_last_valid_revision() {
    let home = tempfile::tempdir().unwrap();
    fs::write(home.path().join("config.toml"), document(home.path())).unwrap();
    let (active, revision) = ProviderConfig::load(home.path()).unwrap();
    assert!(
        ProviderConfig::load_if_changed(home.path(), Some(&revision))
            .unwrap()
            .is_none()
    );
    fs::write(
        home.path().join("config.toml"),
        "schema_version = 2\n[providers.bad]\n",
    )
    .unwrap();
    assert!(ProviderConfig::load_if_changed(home.path(), Some(&revision)).is_err());
    assert_eq!(
        active
            .resolve_catalog(accounts())
            .unwrap()
            .providers()
            .len(),
        3
    );
}

/// Old frozen collector bytes round-trip unchanged; live configs refuse the retired execution mode.
#[test]
fn frozen_collectors_keep_their_digest_without_reactivating_lua() {
    let raw = serde_json::json!({"script":"anthropic_usage","origins":["https://api.anthropic.com"],"script_file":null,"auth":null});
    let frozen: agent_run_domain::catalog::CollectorBinding =
        serde_json::from_value(raw.clone()).unwrap();
    assert_eq!(serde_json::to_value(&frozen).unwrap(), raw);
    assert!(frozen.validate().is_err());
    let root = tempfile::tempdir().unwrap();
    let configured = document(root.path());
    for retired in ["lua", "codex_appserver"] {
        let error = ProviderConfig::parse(
            &configured.replace(
                "limits_source = \"exec\"",
                &format!("limits_source = \"{retired}\""),
            ),
            root.path(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("retired"), "{error}");
    }
}

/// OpenCode works alongside Codex and Claude Code without changing
/// provider/account identity semantics.
#[test]
fn opencode_is_an_optional_third_native_harness() {
    use agent_run_domain::HarnessId;
    let home = tempfile::tempdir().unwrap();
    let text = format!(
        "{}\n[harnesses.opencode]\nbinary='/bin/true'\nhome='{}'\n[providers.zen]\nharness='opencode'\nconnection={{kind='native'}}\nauth_family='opencode'\nlimits_source='none'\nbindings=[]\n[[providers.zen.models]]\nid='free'\nnative_model='opencode/big-pickle'\n",
        document(home.path()),
        home.path().join("opencode").display()
    );
    let config = ProviderConfig::parse(&text, home.path()).unwrap();
    assert_eq!(config.harnesses.len(), 3);
    assert!(config.harnesses.contains_key(&HarnessId::OpenCode));
    assert_eq!(
        config.providers[&"zen".parse().unwrap()].harness,
        HarnessId::OpenCode
    );
    assert!(
        ProviderConfig::parse(
            &text.replace("[harnesses.opencode]", "[harnesses.unknown]"),
            home.path()
        )
        .is_err()
    );
}

/// OpenCode harness plugins must be package directories with unique names;
/// `plugin_options` is OpenCode-only, keyed by one declared basename, and
/// JSON-representable. Plain path entries need no options.
#[test]
fn opencode_harness_plugins_and_options_validate() {
    use agent_run_domain::HarnessId;
    let home = tempfile::tempdir().unwrap();
    let plugin = home.path().join("agent-lsp/opencode");
    fs::create_dir_all(&plugin).unwrap();
    fs::write(
        plugin.join("package.json"),
        r#"{"name":"agent-lsp-opencode"}"#,
    )
    .unwrap();
    let bare = home.path().join("bare");
    fs::create_dir_all(&bare).unwrap();
    let linked = home.path().join("linked");
    fs::create_dir_all(&linked).unwrap();
    std::os::unix::fs::symlink(plugin.join("package.json"), linked.join("package.json")).unwrap();
    let twin = home.path().join("other/opencode");
    fs::create_dir_all(&twin).unwrap();
    fs::write(twin.join("package.json"), r#"{"name":"twin"}"#).unwrap();
    let base = document(home.path());
    let opencode = |extra: &str| {
        format!(
            "{base}\n[harnesses.opencode]\nbinary='/bin/true'\nhome='{}'\n{extra}\n",
            home.path().join("opencode").display()
        )
    };
    let accepted = ProviderConfig::parse(
        &opencode(&format!(
            "plugins=['{}']\nplugin_options={{opencode={{socket='/srv/lsp.sock',retries=[1,2]}}}}",
            plugin.display()
        )),
        home.path(),
    )
    .unwrap();
    let harness = &accepted.harnesses[&HarnessId::OpenCode];
    assert_eq!(harness.plugins, std::slice::from_ref(&plugin));
    assert_eq!(
        harness.plugin_options["opencode"]["socket"].as_str(),
        Some("/srv/lsp.sock")
    );
    ProviderConfig::parse(
        &opencode(&format!("plugins=['{}']", plugin.display())),
        home.path(),
    )
    .unwrap();
    for (extra, reason) in [
        (format!("plugins=['{}']", bare.display()), "package.json"),
        (format!("plugins=['{}']", linked.display()), "package.json"),
        (
            format!("plugins=['{}','{}']", plugin.display(), twin.display()),
            "unique",
        ),
        (
            format!(
                "plugins=['{}']\nplugin_options={{other={{a=1}}}}",
                plugin.display()
            ),
            "exactly one plugin",
        ),
        (
            format!(
                "plugins=['{}']\nplugin_options={{opencode={{at=1979-05-27T07:32:00Z}}}}",
                plugin.display()
            ),
            "invalid plugin options",
        ),
        (
            format!(
                "plugins=['{}']\nplugin_options={{opencode=[1]}}",
                plugin.display()
            ),
            "",
        ),
    ] {
        let error = ProviderConfig::parse(&opencode(&extra), home.path()).unwrap_err();
        assert!(error.to_string().contains(reason), "{extra}: {error}");
    }
    // Options stay OpenCode-only even when the plugin directory is valid.
    let codex_options = base.replacen(
        "[harnesses.codex]",
        "[harnesses.codex]\nplugin_options={opencode={socket='/srv/lsp.sock'}}",
        1,
    );
    assert_ne!(codex_options, base);
    let error = ProviderConfig::parse(&codex_options, home.path()).unwrap_err();
    assert!(
        error.to_string().contains("requires the opencode"),
        "{error}"
    );
}

/// Replaces the Claude gateway connection of the shared fixture.
fn with_glm_connection(home: &Path, connection: &str) -> String {
    document(home).replace(
        "connection = { kind = \"custom\", endpoint = \"https://api.example.com/messages\", protocol = \"messages\" }",
        &format!("connection = {connection}"),
    )
}

/// Fixed custom headers validate at load, are sealed into the digest, and leave
/// the serialized form and digest of header-free configurations unchanged.
#[test]
fn custom_headers_validate_and_stay_absent_without_configuration() {
    let home = tempfile::tempdir().unwrap();
    let custom = |headers: &str| {
        format!(
            "{{ kind = \"custom\", endpoint = \"https://api.example.com/messages\", protocol = \"messages\", headers = {headers} }}"
        )
    };
    let base = ProviderConfig::parse(&document(home.path()), home.path()).unwrap();
    let encoded = serde_json::to_value(&base).unwrap();
    assert!(
        encoded["providers"]["glm"]["connection"]
            .get("headers")
            .is_none()
    );
    let empty = ProviderConfig::parse(
        &with_glm_connection(home.path(), &custom("{}")),
        home.path(),
    )
    .unwrap();
    assert_eq!(base.snapshot().unwrap(), empty.snapshot().unwrap());

    let valid = ProviderConfig::parse(
        &with_glm_connection(
            home.path(),
            &custom("{ \"x-opencode-session\" = \"{launch}\", X-Static = \"a b/c\" }"),
        ),
        home.path(),
    )
    .unwrap();
    assert_ne!(base.snapshot().unwrap(), valid.snapshot().unwrap());
    let reread: ProviderConfig =
        serde_json::from_value(serde_json::to_value(&valid).unwrap()).unwrap();
    assert_eq!(reread.snapshot().unwrap(), valid.snapshot().unwrap());
    let definition = valid
        .resolve_catalog(accounts())
        .unwrap()
        .provider(&"glm".parse().unwrap())
        .unwrap()
        .clone();
    assert_eq!(
        definition.connection.render_custom_headers("L1").unwrap(),
        "X-Static: a b/c\nx-opencode-session: L1"
    );
}

/// Every forbidden header class, malformed name or value, and unsupported
/// connection or harness fails closed while parsing the configuration.
#[test]
fn custom_headers_reject_unsafe_names_values_and_placements() {
    let home = tempfile::tempdir().unwrap();
    let too_many = (0..9)
        .map(|n| format!("\"x-h{n}\" = \"v\""))
        .collect::<Vec<_>>()
        .join(", ");
    let long_name = format!("\"{}\" = \"v\"", "x".repeat(65));
    let long_value = format!("\"x-ok\" = \"{}\"", "v".repeat(257));
    let mut bad: Vec<String> = [
        "\"Authorization\" = \"v\"",
        "\"proxy-authorization\" = \"v\"",
        "\"X-Api-Key\" = \"v\"",
        "\"cookie\" = \"v\"",
        "\"Host\" = \"v\"",
        "\"content-length\" = \"1\"",
        "\"Content-Type\" = \"v\"",
        "\"transfer-encoding\" = \"v\"",
        "\"connection\" = \"v\"",
        "\"anthropic-beta\" = \"v\"",
        "\"X-Stainless-Lang\" = \"v\"",
        "\"x-session-token\" = \"v\"",
        "\"x-secret\" = \"v\"",
        "\"x-password\" = \"v\"",
        "\"x-apikey\" = \"v\"",
        "\"x-credential-id\" = \"v\"",
        "\"x-oauth\" = \"v\"",
        "\"bad name\" = \"v\"",
        "\"bad:name\" = \"v\"",
        "\"\" = \"v\"",
        "\"x-dup\" = \"a\", \"X-DUP\" = \"b\"",
        "\"x-ok\" = \"line\\nbreak\"",
        "\"x-ok\" = \"line\\rbreak\"",
        "\"x-ok\" = \"nul\\u0000\"",
        "\"x-ok\" = \"caf\\u00e9\"",
        "\"x-ok\" = \"tab\\there\"",
        "\"x-ok\" = \"\"",
        "\"x-ok\" = \" padded\"",
        "\"x-ok\" = \"{session}\"",
        "\"x-ok\" = \"{{launch}}\"",
        "\"x-ok\" = \"{launch\"",
        "\"x-ok\" = \"{LAUNCH}\"",
        "\"x-ok\" = \"launch}\"",
        &too_many,
        &long_name,
        &long_value,
    ]
    .iter()
    .map(|headers| {
        with_glm_connection(
            home.path(),
            &format!(
                "{{ kind = \"custom\", endpoint = \"https://api.example.com/messages\", protocol = \"messages\", headers = {{ {headers} }} }}"
            ),
        )
    })
    .collect();
    // Native connections cannot carry headers.
    bad.push(with_glm_connection(
        home.path(),
        "{ kind = \"native\", headers = { \"x-ok\" = \"v\" } }",
    ));
    // Codex custom headers are out of scope.
    bad.push(document(home.path()).replace(
        "connection = { kind = \"native\" }\nauth_family = \"openai\"\nlimits_source = \"none\"\nrecommendations",
        "connection = { kind = \"custom\", endpoint = \"https://api.example.com\", protocol = \"responses\", headers = { \"x-ok\" = \"v\" } }\nauth_family = \"openai\"\nlimits_source = \"none\"\nrecommendations",
    ));
    for text in &bad {
        assert!(ProviderConfig::parse(text, home.path()).is_err(), "{text}");
    }
    // The Codex variant parses without headers, proving the rejection is the header.
    ProviderConfig::parse(
        &document(home.path()).replace(
            "connection = { kind = \"native\" }\nauth_family = \"openai\"\nlimits_source = \"none\"\nrecommendations",
            "connection = { kind = \"custom\", endpoint = \"https://api.example.com\", protocol = \"responses\" }\nauth_family = \"openai\"\nlimits_source = \"none\"\nrecommendations",
        ),
        home.path(),
    )
    .unwrap();
    // Exactly the limits are accepted.
    let edge = format!("\"{}\" = \"{}\"", "x".repeat(64), "v".repeat(256));
    let eight = (0..8)
        .map(|n| format!("\"x-h{n}\" = \"v\""))
        .collect::<Vec<_>>()
        .join(", ");
    for headers in [edge, eight] {
        ProviderConfig::parse(
            &with_glm_connection(
                home.path(),
                &format!(
                    "{{ kind = \"custom\", endpoint = \"https://api.example.com/messages\", protocol = \"messages\", headers = {{ {headers} }} }}"
                ),
            ),
            home.path(),
        )
        .unwrap();
    }
}

/// Validates the owned exporter through the live config loader and checks that
/// errors and serialized Run settings exclude credential contents.
#[test]
fn codex_otel_is_operator_owned_and_validated() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let text = document(root);
    let file = root.join("otel-headers");
    let secret = "synthetic-otel-secret";
    fs::write(&file, format!("x-stats-token={secret}==\n")).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let with_otel = |harness: &str, endpoint: &str, protocol: &str, file: &Path| {
        let section = format!("[harnesses.{harness}]");
        text.replace(
            &section,
            &format!("{section}\notel = {{ endpoint = {endpoint:?}, protocol = {protocol:?}, headers_file = {file:?} }}"),
        )
    };
    let ipv4 = "http://127.42.10.2:4318/v1/logs";
    let valid = with_otel("codex", ipv4, "json", &file);
    let config = ProviderConfig::parse(&valid, root).unwrap();
    assert!(!serde_json::to_string(&config).unwrap().contains(secret));
    assert_ne!(
        config.snapshot().unwrap(),
        ProviderConfig::parse(&text, root)
            .unwrap()
            .snapshot()
            .unwrap()
    );
    ProviderConfig::parse(
        &with_otel("codex", "http://[::1]:4318/v1/logs", "binary", &file),
        root,
    )
    .unwrap();

    for endpoint in [
        "https://127.0.0.1/v1/logs",
        "http://localhost/v1/logs",
        "http://128.0.0.1/v1/logs",
        "http://[::2]/v1/logs",
        "http://127.0.0.1@example.com/v1/logs",
        "http://user@127.0.0.1/v1/logs",
    ] {
        assert!(ProviderConfig::parse(&with_otel("codex", endpoint, "json", &file), root).is_err());
    }
    for invalid in [
        with_otel("codex", ipv4, "text", &file),
        with_otel("claude-code", ipv4, "json", &file),
        with_otel("codex", ipv4, "json", Path::new("relative")),
        with_otel("codex", ipv4, "json", root),
        text.replace(
            "[harnesses.codex]",
            "[harnesses.codex]\nnative_settings = { otel = { log_user_prompt = true } }",
        ),
        text.replace(
            "[providers.codex]",
            "[providers.codex]\notel = { log_user_prompt = true }",
        ),
    ] {
        assert!(ProviderConfig::parse(&invalid, root).is_err());
    }

    let link = root.join("headers-link");
    std::os::unix::fs::symlink(&file, &link).unwrap();
    assert!(ProviderConfig::parse(&with_otel("codex", ipv4, "json", &link), root).is_err());
    fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).unwrap();
    assert!(ProviderConfig::parse(&valid, root).is_err());
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    for invalid in [
        secret.to_owned(),
        format!("a={secret}\nA=duplicate\n"),
        format!("a={secret}{}", "x".repeat(4096)),
    ] {
        fs::write(&file, invalid).unwrap();
        let error = ProviderConfig::parse(&valid, root).unwrap_err();
        assert!(error.to_string().contains("headers_file"));
        assert!(!error.to_string().contains(secret));
        assert!(!format!("{error:?}").contains(secret));
    }
    fs::remove_file(file).unwrap();
    assert!(ProviderConfig::parse(&valid, root).is_err());
}

/// Only OpenCode can map provider IDs, and each model must explicitly use that ID.
#[test]
fn opencode_provider_config_validates_mapping_and_models() {
    let home = Path::new("/fixture");
    let base = document(home);
    let mapping = r#"
[harnesses.opencode]
binary = "/bin/true"
home = "/fixture/opencode"
[providers.glm-oc]
harness = "opencode"
opencode_provider = "zai-coding-plan"
connection = { kind = "native" }
auth_family = "anthropic"
limits_source = "none"
[[providers.glm-oc.models]]
id = "glm-5.4"
native_model = "zai-coding-plan/glm-5.4"
[[providers.glm-oc.bindings]]
label = "work"
account = "acct-glm"
"#;
    let valid = format!("{base}{mapping}");
    let config = ProviderConfig::parse(&valid, home).unwrap();
    let serialized = serde_json::to_value(&config).unwrap();
    assert_eq!(
        serialized["providers"]["glm-oc"]["opencode_provider"],
        "zai-coding-plan"
    );
    assert!(
        serialized["providers"]["glm"]
            .get("opencode_provider")
            .is_none()
    );
    for candidate in [
        mapping.replace("harness = \"opencode\"", "harness = \"claude-code\""),
        mapping.replace(" = \"zai-coding-plan\"", " = \"zai/coding\""),
        mapping.replace("zai-coding-plan/glm-5.4", "foreign/glm-5.4"),
        mapping.replace("zai-coding-plan/glm-5.4", "zai-coding-plan/glm/5.4"),
        mapping.replace("native_model = \"zai-coding-plan/glm-5.4\"\n", ""),
        mapping.replace(
            "opencode_provider = \"zai-coding-plan\"\nconnection = { kind = \"native\" }",
            "connection = { kind = \"custom\", protocol = \"openai\", endpoint = \"https://gateway.example/v1\" }",
        ),
    ] {
        assert!(ProviderConfig::parse(&format!("{base}{candidate}"), home).is_err());
    }
}

/// Providers need only the harnesses they reference.
#[test]
fn single_harness_catalogs() {
    let home = tempfile::tempdir().unwrap();
    let parse = |text: &str| ProviderConfig::parse(text, home.path());
    assert!(parse("schema_version = 2").unwrap().harnesses.is_empty());
    for (harness, family, model) in [
        ("claude-code", "anthropic", "claude"),
        ("codex", "openai", "gpt"),
        ("opencode", "opencode", "opencode/big-pickle"),
    ] {
        let engine = format!("[harnesses.{harness}]\nbinary='/bin/true'\nhome='/example/home'\n");
        let provider = format!(
            r#"[providers.only]
harness = "{harness}"
connection = {{ kind = "native" }}
auth_family = "{family}"
limits_source = "none"
bindings = []
[[providers.only.models]]
id = "test"
native_model = "{model}"
"#
        );
        let schema = "schema_version = 2\n";
        let cfg = parse(&format!("{schema}{engine}{provider}")).unwrap();
        assert_eq!(cfg.harnesses.len(), 1);
        assert!(parse(&format!("{schema}{engine}")).is_err());
        assert!(parse(&format!("{schema}{provider}")).is_err());
    }
}
