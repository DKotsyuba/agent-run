//! Shared-store root validation for native cache publication and global
//! launches.
//!
//! These tests exercise canonical store-root validation and the Codex grant
//! overlap check, including one frozen provider launch plan. No OS-level write
//! denial exists for the launched harness, so they assert only what agent-run
//! itself enforces.
#![cfg(feature = "test-fixtures")]

use agent_run_config::{config::Runtime, profiles::Profile};
use agent_run_core::supervisor;
use agent_run_domain::{
    catalog::HarnessId,
    domain::{AgentId, StartRequest},
};
use std::{
    collections::BTreeSet,
    fs as stdfs,
    path::{Path, PathBuf},
};

/// One V1-shaped Codex runtime, exactly as the established grant tests build.
fn runtime(root: &Path) -> Runtime {
    serde_json::from_value(serde_json::json!({
        "enabled": true, "adapter": "codex", "binary": "/usr/bin/true",
        "home": root.join("runtime"),
        "models": ["gpt-5.6-sol", "gpt-6-astra"],
    }))
    .unwrap()
}

/// One write or read-only request pinned to `workdir`.
fn request(workdir: &Path, write: bool) -> StartRequest {
    serde_json::from_value(serde_json::json!({
        "runtime":"codex","model":"gpt-5.6-sol","profile":"review",
        "task":"fixture","workdir":workdir,"write":write,"fast":false,
    }))
    .unwrap()
}

/// One frozen role profile with caller-selected write authority.
fn profile_writing(write: bool) -> Profile {
    Profile {
        name: "review".into(),
        body: "Review the fixture.".into(),
        write,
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
    }
}

/// One valid read-only resolved-role payload, with its self-consistent
/// canonical config revision.
fn role_payload() -> serde_json::Value {
    let mut payload = serde_json::json!({
        "role_name": "review",
        "role_revision": "fixture",
        "prompt": "Review the fixture.",
        "grants": {
            "write": false,
            "network": false,
            "allow_external_read_roots": false,
            "read_roots": [],
        },
        "skills": [],
        "mcp": [],
        "required_constraints": [],
        "auth": {"mode": "global", "reference": null},
    });
    let revision = agent_run_domain::canonical::sha256_hex(&payload, true);
    payload["config_revision"] = serde_json::json!(revision);
    payload
}

/// Creates the empty shared store root below one app home.
fn store_root(app_home: &Path) -> PathBuf {
    let root = app_home.join("shared-assets").join("v1");
    stdfs::create_dir_all(&root).expect("store root");
    root
}

/// A Codex grant keeps the shared store out of its writable roots: a store
/// inside the admitted workspace is refused, one beside it is admitted. This
/// is the root check that prevents publishing shared data a native run could
/// then legitimately write.
#[test]
fn codex_grant_refuses_a_store_inside_its_writable_root() {
    let temporary = tempfile::tempdir().unwrap();
    let workdir = temporary.path().join("work");
    stdfs::create_dir_all(&workdir).unwrap();
    let grant = agent_run_core::codex::Grant::new(
        &runtime(temporary.path()),
        &request(&workdir, true),
        &profile_writing(true),
        temporary.path(),
    )
    .unwrap();
    assert!(!grant.writable_roots.is_empty());

    // The store inside the writable workspace cannot be shared.
    let inside = store_root(&workdir);
    let error = grant.admits_shared_root(&inside).unwrap_err();
    assert!(
        error.to_string().contains("writable"),
        "the refusal names the overlap: {error}"
    );

    // A store under the effective temporary root is refused the same way:
    // native sandbox temp directories overlap it.
    let beside = store_root(temporary.path());
    let error = grant.admits_shared_root(&beside).unwrap_err();
    assert!(
        error.to_string().contains("writable"),
        "temporary overlap is refused too: {error}"
    );
}

/// Validation creates the owner-only store, returns exactly the canonical
/// root as the publication witness, and writes no probe object into it. A
/// store root reached through a symlinked component is refused rather than
/// followed.
#[test]
fn publication_root_validates_the_store_and_returns_the_witness() {
    let temporary = tempfile::tempdir().unwrap();
    let app_home = temporary.path().canonicalize().unwrap();
    let root = store_root(&app_home);

    let witness = supervisor::shared_publication_root(&app_home, None).expect("validated");
    assert_eq!(witness, root);
    let entries: Vec<_> = stdfs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name != ".publish.lock")
        .collect();
    assert!(
        entries.is_empty(),
        "validation publishes nothing: {entries:?}"
    );

    // A store namespace swapped for a symlink is never followed.
    let aliased = temporary.path().canonicalize().unwrap().join("aliased");
    let real = aliased.join("real");
    stdfs::create_dir_all(real.join("v1")).unwrap();
    let linked_home = aliased.join("home");
    stdfs::create_dir_all(&linked_home).unwrap();
    std::os::unix::fs::symlink(&real, linked_home.join("shared-assets")).unwrap();
    assert!(
        supervisor::shared_publication_root(&linked_home, None).is_err(),
        "a symlinked store namespace is refused"
    );
}

/// Validation with a Codex grant keeps the grant check: a store inside
/// the admitted workspace is refused before any publication, and a refused
/// validation leaves no shared objects behind.
#[test]
fn codex_publication_refuses_overlapping_store_before_publication() {
    let temporary = tempfile::tempdir().unwrap();
    let workdir = temporary.path().join("work");
    stdfs::create_dir_all(&workdir).unwrap();
    let app_home = workdir.canonicalize().unwrap();
    store_root(&app_home);

    let grant = agent_run_core::codex::Grant::new(
        &runtime(temporary.path()),
        &request(&workdir, true),
        &profile_writing(true),
        temporary.path(),
    )
    .unwrap();
    let error = supervisor::shared_publication_root(&app_home, Some(&grant)).unwrap_err();
    assert!(
        error.to_string().contains("writable"),
        "the grant overlap is the refusal: {error}"
    );
    // Nothing was published into the refused store: apart from the lock file
    // a prior publisher may have created, no object exists.
    let published: Vec<_> = stdfs::read_dir(app_home.join("shared-assets").join("v1"))
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name != ".publish.lock")
        .collect();
    assert!(
        published.is_empty(),
        "no anchor, tree or blob exists: {published:?}"
    );
}

/// Native cache publication must use the actual frozen provider launch plan,
/// including its TMPDIR override, before a witness can authorize consolidation.
#[test]
fn native_publication_checks_the_frozen_provider_environment() {
    let target_temp = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .canonicalize()
        .expect("Cargo target temporary directory must exist");
    let fixed_temp = stdfs::canonicalize("/tmp").unwrap();
    let override_temp = stdfs::canonicalize("/usr").unwrap();
    assert!(
        !target_temp.starts_with(&fixed_temp) && !target_temp.starts_with(&override_temp),
        "CARGO_TARGET_TMPDIR must be outside /tmp and the safe /usr override"
    );
    for safe in [false, true] {
        let temporary = tempfile::tempdir_in(&target_temp).unwrap();
        let app_home = temporary.path().canonicalize().unwrap();
        let shared = store_root(&app_home);
        let seed_home = app_home.join("seed-home");
        stdfs::create_dir_all(&seed_home).unwrap();
        let mut identity = fixture_identity(&app_home, &seed_home);
        identity
            .provider_config
            .harnesses
            .get_mut(&HarnessId::Codex)
            .unwrap()
            .environment = Some("child-temp".into());
        let mut environment = agent_run_config::config::Environment::default();
        environment.variables.insert(
            "TMPDIR".into(),
            if safe {
                "/usr".into()
            } else {
                shared.display().to_string()
            },
        );
        identity
            .provider_config
            .environments
            .insert("child-temp".into(), environment);

        let mut store = agent_run_store::fixture::initialize(&app_home).unwrap();
        let account: agent_run_domain::AccountId = "acct-work".parse().unwrap();
        store
            .register_account(&agent_run_domain::catalog::AccountRecord {
                account_id: account.clone(),
                auth_family: "openai".parse().unwrap(),
                secret_ref: "named:codex:work".parse().unwrap(),
                status: agent_run_domain::catalog::AccountStatus::Enabled,
            })
            .unwrap();
        let auth_home = app_home.join("accounts/codex/work");
        stdfs::create_dir_all(&auth_home).unwrap();
        stdfs::write(auth_home.join("auth.json"), "{}\n").unwrap();
        let catalog = identity
            .provider_config
            .resolve_catalog(store.list_accounts().unwrap())
            .unwrap();
        let role = agent_run_config::role_plan::ResolvedRolePlan::from_payload(
            &identity.authority.role_payload,
        )
        .unwrap();
        let runtime_home = app_home.join("planned-home");
        let (_, digest) = agent_run_adapters::provider::materialize_selected(
            &identity.provider_config,
            &catalog,
            &identity.authority.provider,
            &identity.authority.model,
            &account,
            &role,
            &app_home,
            &runtime_home,
            &app_home,
        )
        .unwrap();
        identity.authority.assets_sha256 = digest.clone();
        identity.runtime_home = Some(runtime_home.clone());
        identity.snapshot_sha256 = Some(digest.as_str().to_owned());
        let result = supervisor::native_publication_root(
            &store,
            &app_home,
            &identity,
            &account,
            &runtime_home,
            &request(&app_home, false),
        );
        if safe {
            assert_eq!(result.expect("safe planned TMPDIR"), shared);
        } else {
            assert!(
                result.unwrap_err().to_string().contains("temporary"),
                "unsafe planned TMPDIR must prevent publication"
            );
        }
        assert!(stdfs::read_dir(&shared).unwrap().next().is_none());
    }
}

/// Publication requires the validated witness root: any other root is
/// refused without touching the store, so an unvalidated caller cannot
/// masquerade as a validated one.
#[test]
fn consolidation_requires_the_qualified_witness_root() {
    let temporary = tempfile::tempdir().unwrap();
    let app_home = temporary.path().canonicalize().unwrap();
    let root = store_root(&app_home);
    let home = app_home.join("runs").join("ag-20260101-000000-0000000001");
    stdfs::create_dir_all(&home).expect("home");
    let mut store = agent_run_store::fixture::initialize(&app_home).unwrap();
    let id: AgentId = "ag-20260101-000000-0000000001".parse().unwrap();
    let identity = fixture_identity(&app_home, &home);
    let account: agent_run_domain::AccountId = "acct-work".parse().unwrap();
    let foreign = app_home.join("elsewhere");
    stdfs::create_dir_all(&foreign).expect("foreign root");
    let error = agent_run_core::runtime_cache::consolidate(
        &mut store, &id, &identity, &account, &app_home, &home, &foreign,
    )
    .unwrap_err();
    assert!(error.to_string().contains("validated"), "{error}");
    // The real witness root is accepted as the publication target.
    let witness = supervisor::shared_publication_root(&app_home, None).expect("validated");
    assert_eq!(witness, root);
    let report = agent_run_core::runtime_cache::consolidate(
        &mut store, &id, &identity, &account, &app_home, &home, &witness,
    )
    .expect("consolidated behind the witness");
    assert!(
        report.frozen + report.packed + report.skipped > 0,
        "{report:?}"
    );
}

/// A competing publisher cannot hold completion behind its lock: optional
/// consolidation reports a bounded skip, preserves the private tree and index,
/// and retries successfully after release. No native process/model is launched.
#[test]
fn consolidation_skips_contended_publication_without_changing_private_home() {
    let temporary = tempfile::tempdir().unwrap();
    let app_home = temporary.path().canonicalize().unwrap();
    let root = store_root(&app_home);
    let home = app_home.join("runs/test");
    stdfs::create_dir_all(home.join("skills/.system")).unwrap();
    let payload = home.join("skills/.system/SKILL.md");
    stdfs::write(&payload, "immutable fixture").unwrap();
    let mut store = agent_run_store::fixture::initialize(&app_home).unwrap();
    let id: AgentId = "ag-20260101-000000-0000000001".parse().unwrap();
    let identity = fixture_identity(&app_home, &home);
    let account = "acct-work".parse().unwrap();
    let held = agent_run_platform::shared_assets::SharedStoreLock::acquire(&root).unwrap();
    let report = agent_run_core::runtime_cache::consolidate(
        &mut store, &id, &identity, &account, &app_home, &home, &root,
    )
    .unwrap();
    assert!(report.bounded);
    assert_eq!(report.frozen, 0);
    assert!(
        !stdfs::symlink_metadata(home.join("skills/.system"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        stdfs::read_to_string(&payload).unwrap(),
        "immutable fixture"
    );
    assert!(!stdfs::read_dir(&home).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".agent-run-native-")
    }));
    drop(held);
    let report = agent_run_core::runtime_cache::consolidate(
        &mut store, &id, &identity, &account, &app_home, &home, &root,
    )
    .unwrap();
    assert_eq!(report.frozen, 1);
    assert!(
        stdfs::symlink_metadata(home.join("skills/.system"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        stdfs::read_to_string(&payload).unwrap(),
        "immutable fixture"
    );
}

/// One frozen Codex identity for a cache-only home with no managed roots.
fn fixture_identity(
    app_home: &Path,
    home: &Path,
) -> agent_run_core::service::ProviderLaunchIdentity {
    let config_text = format!(
        "schema_version = 2\n\
         [harnesses.codex]\n\
         binary = \"/usr/bin/true\"\n\
         home = \"{codex}\"\n\
         [harnesses.claude-code]\n\
         binary = \"/usr/bin/true\"\n\
         home = \"{claude}\"\n\
         [providers.codex-user]\n\
         harness = \"codex\"\n\
         connection = {{ kind = \"native\" }}\n\
         auth_family = \"openai\"\n\
         limits_source = \"none\"\n\
         [[providers.codex-user.models]]\n\
         id = \"fixture\"\n\
         native_model = \"fixture\"\n\
         [[providers.codex-user.bindings]]\n\
         label = \"work\"\n\
         account = \"acct-work\"\n",
        codex = app_home.join("codex").display(),
        claude = app_home.join("claude").display(),
    );
    let config =
        agent_run_config::provider_config::ProviderConfig::parse(&config_text, app_home).unwrap();
    // Seal a real index so the anchor can strictly verify the home.
    stdfs::write(home.join("config.toml"), "role = \"explore\"\n").unwrap();
    let digest = agent_run_platform::snapshot_tree::finalize_runtime_snapshots(
        home,
        "revision-native",
        &["config.toml".into()],
        &[],
    )
    .unwrap();
    agent_run_core::service::ProviderLaunchIdentity {
        provider_identity_version: 2,
        replay_request_sha256: "0".repeat(64),
        provider_request: serde_json::from_value(serde_json::json!({
            "provider":"codex-user","model":"fixture","profile":"review",
            "task":"fixture task","workdir":app_home,"account":"acct-work",
        }))
        .unwrap(),
        provider_config_sha256: config.snapshot().unwrap()["sha256"]
            .as_str()
            .unwrap()
            .to_owned(),
        provider_config: config,
        provider_config_snapshot: serde_json::json!({}),
        authority: agent_run_domain::catalog::ResolvedLaunchAuthority {
            provider: "codex-user".parse().unwrap(),
            harness: HarnessId::Codex,
            connection: agent_run_domain::ProviderConnection::Native,
            model: "fixture".into(),
            effort: None,
            profile: "review".into(),
            workdir: app_home.to_path_buf(),
            role_payload: role_payload(),
            assets_sha256: digest.parse().unwrap(),
            eligible_accounts: vec!["acct-work".parse().unwrap()],
        },
        system_route: None,
        runtime_home: Some(home.to_path_buf()),
        snapshot_sha256: Some(digest.as_str().into()),
    }
}
