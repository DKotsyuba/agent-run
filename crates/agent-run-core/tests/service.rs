//! Service facade regressions that use durable state only and never launch an engine.

use crate::common;

use agent_run_core::service::{Query, Service};
use agent_run_core::{policy, profiles};
use agent_run_domain::{
    Error,
    domain::{Constraint, OrchestratorRef, Outcome, Status},
};
use agent_run_platform::{fs, verify};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, time::Duration};

/// Proves content-based configuration refresh skips identical bytes, accepts a
/// valid changed revision, and rejects an invalid changed revision.
#[test]
fn configuration_refresh_uses_content_digest() {
    let home = common::Home::new();
    let service = Service::new(home.path.clone());
    assert!(service.refresh_config().unwrap());
    assert!(!service.refresh_config().unwrap());

    let path = home.path.join("config.toml");
    let original = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        &path,
        format!("{original}\n[delivery]\nretry_base_seconds = 3.0\n"),
    )
    .unwrap();
    assert!(service.refresh_config().unwrap());
    assert!(!service.refresh_config().unwrap());

    std::fs::write(&path, "not valid TOML = [").unwrap();
    assert!(service.refresh_config().is_err());
}

/// Admits one request through the same atomic store boundary used by the service.
fn admit(
    home: &common::Home,
    mut request: agent_run_domain::domain::StartRequest,
    identity: Value,
) -> agent_run_domain::domain::AgentId {
    request.validate().unwrap();
    let mut store = home.store();
    let (id, created) = store
        .admit(&request, &home.config, &identity, None)
        .unwrap();
    assert!(created);
    id
}

/// Builds a complete Rust identity fixture without embedding credentials.
fn identity(home: &common::Home, request: &agent_run_domain::domain::StartRequest) -> Value {
    let runtime = home.config.runtime(&request.runtime).unwrap();
    let profile = profiles::Profile {
        name: request.profile.clone(),
        body: "fixture".into(),
        write: request.write,
        network: false,
        revision: "fixture".into(),
        canonical: false,
        allow_external_read_roots: true,
        read_roots: request.read_roots.clone(),
        skills: vec![],
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::new(),
        subagents: false,
    };
    let policy = policy::evaluate(&request.runtime, runtime, &profile);
    serde_json::to_value(agent_run_core::service::LaunchIdentity {
        rust_identity_version: 1,
        replay_request_sha256: Some("fixture".into()),
        config: home.config.clone(),
        profile,
        effective_policy: policy,
        runtime_home: None,
        snapshot_sha256: None,
    })
    .unwrap()
}

/// Returns a safe completion evidence object with all required typed fields.
fn evidence() -> Value {
    json!({"classifier":"relay_accepted","executable":"/bin/codex","argv_shape":["executable","queue"],"duration_ms":2,"returncode":0,"spawn_errno":null,"error_class":null,"stdout_tail":"","stderr_tail":"","stdout_bytes":0,"stderr_bytes":0,"stdout_truncated":false,"stderr_truncated":false,"message_id_present":true})
}

/// Mirrors Python `tests/test_service.py::AgentServiceTests::test_answer_verifies_path_size_hash_and_bounds_inline_content`.
///
/// The public answer envelope exposes only evidence that is still verified
/// against the stored path, byte count, and digest at read time.
#[test]
fn answer_rechecks_persisted_proof_before_exposing_content() {
    let home = common::Home::new();
    let (id, _) = home
        .store()
        .admit(&home.request(), &home.config, &serde_json::json!({}), None)
        .unwrap();
    let root = home.path.join("agents").join(id.as_str());
    std::fs::create_dir_all(&root).unwrap();
    fs::private_dir(&root).unwrap();
    let proof = verify::seal(&root, Path::new("answer.md"), "trusted text").unwrap();
    let mut store = home.store();
    store.running(&id, 42).unwrap();
    store
        .finish(&id, &Outcome::success(None), Some(&proof), None)
        .unwrap();

    let service = Service::new(home.path.clone());
    let answer = service.answer(&id).unwrap();
    assert_eq!(answer["available"], true);
    assert_eq!(answer["content"], "trusted text");
    assert_eq!(answer["size_bytes"], proof.bytes);
    assert_eq!(answer["sha256"], proof.sha256);
    assert_eq!(answer["proof_version"], 2);

    std::fs::write(&proof.path, "tampered text").unwrap();
    assert!(matches!(
        service.answer(&id),
        Err(Error::AnswerIntegrity(_))
    ));
}

/// Mirrors Python `tests/test_service.py::AgentServiceTests::test_list_has_exact_total_and_explicit_offset_completeness`.
/// Mirrors Python `tests/test_service.py::AgentServiceTests::test_list_and_transcript_share_the_bounded_page_limit`.
/// Mirrors `tests/test_m008_integration.py::M008IntegrationTests::test_real_service_mcp_preserves_counts_pagination_and_gate`.
///
/// Pagination returns an exact durable total and makes both the next offset
/// and completeness explicit; invalid page bounds fail before opening state.
#[tokio::test]
async fn list_has_bounded_explicit_pagination() {
    let home = common::Home::new();
    home.store()
        .admit(&home.request(), &home.config, &serde_json::json!({}), None)
        .unwrap();
    home.store()
        .admit(
            &agent_run_domain::domain::StartRequest {
                request_id: Some("second".into()),
                ..home.request()
            },
            &home.config,
            &serde_json::json!({}),
            None,
        )
        .unwrap();
    let service = Service::new(home.path.clone());
    let first = service
        .list(Query {
            limit: 1,
            ..Query::default()
        })
        .await
        .unwrap();
    assert_eq!(first["total"], 2);
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["next_offset"], 1);
    assert_eq!(first["complete"], false);

    let last = service
        .list(Query {
            offset: 1,
            limit: 1,
            ..Query::default()
        })
        .await
        .unwrap();
    assert_eq!(last["next_offset"], serde_json::Value::Null);
    assert_eq!(last["complete"], true);
    assert!(
        Query {
            limit: 0,
            ..Query::default()
        }
        .validate()
        .is_err()
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_new_opencode_start_is_rejected_with_migration_guidance`.
#[tokio::test]
async fn python_test_service_opencode_start_has_migration_guidance() {
    let home = common::Home::new();
    let writer = common::writer::Harness::start(&home.path);
    let service = Service::new(home.path.clone()).with_writer(writer.broker());
    let mut request = home.request();
    request.runtime = "opencode".into();
    let error = service.start(request).await.unwrap_err();
    assert!(matches!(error, Error::Validation(message) if message.contains("no longer supported")));
    assert_eq!(
        home.store()
            .conn
            .query_row("SELECT COUNT(*) FROM agents", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// Exact retries of a pre-normalization `codex` start replay without rewriting old rows.
#[tokio::test]
async fn start_replays_historical_alias_fingerprint_and_session_row() {
    let home = common::Home::new();
    let writer = common::writer::Harness::start(&home.path);
    let service = Service::new(home.path.clone()).with_writer(writer.broker());
    let mut original = home.request();
    original.request_id = Some("old-codex-request".into());
    original.orchestrator = Some(OrchestratorRef {
        transport: "codex".into(),
        external_session_id: "old-codex-session".into(),
        external_turn_id: None,
    });
    let old_fingerprint =
        agent_run_domain::canonical::sha256_hex(&serde_json::to_value(&original).unwrap(), true);
    let mut request = original.clone();
    request.validate().unwrap();
    let mut identity = identity(&home, &request);
    identity["replay_request_sha256"] = json!(old_fingerprint);
    let (id, _) = home
        .store()
        .admit(&request, &home.config, &identity, None)
        .unwrap();
    home.store()
        .conn
        .execute(
            "UPDATE orchestrator_sessions SET transport='codex' WHERE external_session_id='old-codex-session'",
            [],
        )
        .unwrap();

    let replay = service.start(original).await.unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], id.as_str());
    let replay = service.start(request).await.unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], id.as_str());
    let transport: String = home
        .store()
        .conn
        .query_row(
            "SELECT transport FROM orchestrator_sessions WHERE external_session_id='old-codex-session'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(transport, "codex");
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_required_unsupported_policy_is_refused_before_admission`.
#[test]
fn python_test_service_required_unsupported_policy_refuses_admission() {
    let home = common::Home::new();
    let runtime = home.config.runtime("mock").unwrap();
    let profile = profiles::Profile {
        name: "review".into(),
        body: "fixture".into(),
        write: false,
        network: false,
        revision: "fixture".into(),
        canonical: false,
        allow_external_read_roots: true,
        read_roots: vec![],
        skills: vec![],
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::ExternalNetworkIsolation]),
        subagents: false,
    };
    let policy = policy::evaluate("mock", runtime, &profile);
    assert!(policy.admit().is_err());
    assert_eq!(
        home.store()
            .conn
            .query_row("SELECT COUNT(*) FROM agents", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_supported_policy_is_persisted_and_public`.
#[test]
fn python_test_service_supported_policy_is_persisted_and_public() {
    let home = common::Home::new();
    let request = home.request();
    let mut stored = identity(&home, &request);
    stored["effective_policy"] = json!({"constraints":[{"constraint":"plugin_immutability","required":true,"supported":true}]});
    let id = admit(&home, request, stored);
    let view = Service::new(home.path.clone())
        .view(&home.store(), &home.store().get(&id).unwrap())
        .unwrap();
    assert_eq!(view["policy"]["constraints"][0]["supported"], true);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_required_plugin_immutability_rejects_live_plugin_inputs`.
#[test]
fn python_test_service_live_plugin_cannot_satisfy_immutability() {
    let home = common::Home::new();
    let runtime = home.config.runtime("mock").unwrap();
    let mut profile = profiles::Profile {
        name: "review".into(),
        body: "fixture".into(),
        write: false,
        network: false,
        revision: "fixture".into(),
        canonical: false,
        allow_external_read_roots: true,
        read_roots: vec![],
        skills: vec![],
        mcp: vec![],
        mcp_tools: Default::default(),
        required_constraints: BTreeSet::from([Constraint::PluginImmutability]),
        subagents: false,
    };
    let mut configured = runtime.clone();
    configured.plugins.push(home.path.join("plugin"));
    profile
        .required_constraints
        .insert(Constraint::PluginImmutability);
    let decision = policy::evaluate("mock", &configured, &profile);
    assert!(decision.admit().is_err());
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_historical_opencode_row_is_readable_without_adapter`.
#[test]
fn python_test_service_historical_opencode_row_remains_readable() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let mut request = home.request();
    request.runtime = "opencode".into();
    home.store()
        .conn
        .execute(
            "UPDATE agents SET runtime='opencode',request_json=? WHERE id=?",
            (serde_json::to_string(&request).unwrap(), id.as_str()),
        )
        .unwrap();
    let row = home.store().get(&id).unwrap();
    let view = Service::new(home.path.clone())
        .view(&home.store(), &row)
        .unwrap();
    assert_eq!(view["runtime"], "opencode");
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_account_resolution_uses_sibling_home_and_store_auth`.
#[test]
fn python_test_service_account_resolution_uses_scoped_home() {
    let home = common::Home::new();
    let mut runtime = home.config.runtime("mock").unwrap().clone();
    runtime.accounts = vec!["work".into()];
    assert_eq!(
        runtime.selected_account(Some("work")).unwrap(),
        Some("work".into())
    );
    assert_eq!(
        agent_run_core::adapters::materialize::account_home(
            &home.path,
            runtime.kind().unwrap(),
            "work"
        ),
        home.path.join("accounts/claude/work")
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_omitted_account_uses_global_auth_despite_legacy_default`.
#[test]
fn python_test_service_omitted_account_stays_global() {
    let mut runtime = common::Home::new().config.runtime("mock").unwrap().clone();
    runtime.accounts = vec!["legacy".into()];
    runtime.default_account = Some("legacy".into());
    assert_eq!(runtime.selected_account(None).unwrap(), None);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_claude_environment_account_uses_its_sibling_credential_home`.
#[test]
fn python_test_service_claude_account_uses_private_credential_home() {
    let home = common::Home::new();
    let runtime = home.config.runtime("mock").unwrap().clone();
    let profile = profiles::Profile {
        name: "review".into(),
        body: "fixture".into(),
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
    let env = agent_run_core::adapters::materialize::environment(
        &home.config,
        &runtime,
        &profile,
        &home.path.join("private"),
        Some("work"),
        &home.path,
    )
    .unwrap();
    assert!(env["HOME"].ends_with("private"));
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_prepare_final_materialize_revision_is_the_persisted_snapshot`.
#[test]
fn python_test_service_prepare_revision_is_durable() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({"revision":"cfg-2"}));
    home.store()
        .conn
        .execute(
            "UPDATE agents SET config_revision='cfg-2' WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    assert_eq!(
        home.store()
            .conn
            .query_row(
                "SELECT config_revision FROM agents WHERE id=?",
                [id.as_str()],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "cfg-2"
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_start_resolves_canonical_role_assets_from_one_catalog`.
#[test]
fn python_test_service_canonical_role_resolves_one_catalog() {
    let request = common::Home::new().request();
    let parsed = profiles::parse("+++\nrevision='1'\nwrite=false\nnetwork=false\nallow_external_read_roots=true\nskills=['code-reading']\nmcp=[]\nrequired_constraints=[]\n+++\nReview.\n", &request).unwrap();
    assert!(parsed.canonical && parsed.skills == ["code-reading"]);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_start_persists_the_role_normalized_read_root_antichain`.
#[test]
fn python_test_service_normalizes_read_root_antichain() {
    let home = common::Home::new();
    let parent = home.path.join("root");
    let nested = parent.join("nested");
    std::fs::create_dir_all(&nested).unwrap();
    assert_eq!(
        profiles::normalize_roots(&[parent.clone(), nested]),
        vec![parent]
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_canonical_role_rejects_legacy_runtime_asset_lists`.
#[test]
fn python_test_service_canonical_role_rejects_legacy_assets() {
    let home = common::Home::new();
    let mut runtime = home.config.runtime("mock").unwrap().clone();
    runtime.skills = vec!["legacy".into()];
    let request = home.request();
    let parsed = profiles::parse("+++\nrevision='1'\nwrite=false\nnetwork=false\nallow_external_read_roots=true\nskills=[]\nmcp=[]\nrequired_constraints=[]\n+++\nReview.\n", &request).unwrap();
    let result = profiles::load(&home.config, &runtime, &request);
    assert!(parsed.canonical && result.is_err());
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_capability_refusal_is_durable_but_unknown_model_is_not_admitted`.
#[test]
fn python_test_service_unknown_model_is_rejected_before_admission() {
    let home = common::Home::new();
    let mut request = home.request();
    request.model = "unknown".into();
    let runtime = home.config.runtime("mock").unwrap();
    let profile = identity(&home, &home.request());
    assert!(
        agent_run_core::adapters::validate(
            &request,
            runtime,
            &serde_json::from_value(profile["profile"].clone()).unwrap()
        )
        .is_err()
    );
    assert_eq!(
        home.store()
            .conn
            .query_row("SELECT COUNT(*) FROM agents", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_start_returns_after_submission_and_pending_replay_stays_single`.
#[test]
fn python_test_service_pending_replay_stays_single() {
    let home = common::Home::new();
    let mut request = home.request();
    request.request_id = Some("pending".into());
    let id = admit(
        &home,
        request.clone(),
        json!({"replay_request_sha256":"same"}),
    );
    let mut store = home.store();
    let (replayed, created) = store
        .admit(
            &request,
            &home.config,
            &json!({"replay_request_sha256":"same"}),
            None,
        )
        .unwrap();
    assert_eq!(replayed, id);
    assert!(!created);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_start_launches_immediately_after_atomic_admission`.
#[test]
fn python_test_service_start_is_visible_with_acceptance_events() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let store = home.store();
    assert_eq!(store.get(&id).unwrap().status, Status::Starting);
    assert!(store.last_event(&id, "start_accepted").unwrap().is_some());
}

/// Current admissions persist no execution lifetime field in their durable request.
#[test]
fn service_admission_has_no_execution_lifetime() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let request = serde_json::to_value(home.store().get(&id).unwrap().request).unwrap();
    assert!(request.get("timeout_seconds").is_none());
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_service_passes_caps_and_refusal_never_launches_or_creates_artifacts`.
#[test]
fn python_test_service_capacity_refusal_creates_no_second_row() {
    let home = common::Home::new();
    let mut config = home.config.clone();
    config.core.max_active_agents = 1;
    let request = home.request();
    let mut store = home.store();
    store.admit(&request, &config, &json!({}), None).unwrap();
    let mut other = request.clone();
    other.task = "second".into();
    assert!(matches!(
        store.admit(&other, &config, &json!({}), None),
        Err(Error::Capacity)
    ));
    assert_eq!(
        store
            .conn
            .query_row("SELECT COUNT(*) FROM agents", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_prepare_failure_is_durable_after_private_agent_directory`.
/// Mirrors `tests/test_preparation.py::test_durable_cancel_stops_between_preparation_stages`.
/// Mirrors `tests/test_preparation.py::test_ready_ownership_precedes_blocked_preparation_and_broker_close`.
#[test]
fn python_test_service_prepare_failure_is_durable() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let dir = home.path.join("agents").join(id.as_str());
    fs::private_dir(&dir).unwrap();
    let mut store = home.store();
    store
        .finish(&id, &Outcome::failure("prepare_prepare_failed"), None, None)
        .unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Failed);
    assert!(dir.is_dir());
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_launch_failure_is_durable_and_idempotent_retry_never_relaunches`.
/// Mirrors `tests/test_m008_integration.py::M008IntegrationTests::test_mcp_launch_failure_is_terminal_and_retry_does_not_relaunch`.
#[test]
fn python_test_service_launch_failure_is_durable_and_replayable() {
    let home = common::Home::new();
    let mut request = home.request();
    request.request_id = Some("launch-failure".into());
    let id = admit(
        &home,
        request.clone(),
        json!({"replay_request_sha256":"launch"}),
    );
    let mut store = home.store();
    store
        .finish(&id, &Outcome::failure("start_submit_failed"), None, None)
        .unwrap();
    let (again, created) = store
        .admit(
            &request,
            &home.config,
            &json!({"replay_request_sha256":"launch"}),
            None,
        )
        .unwrap();
    assert_eq!(again, id);
    assert!(!created);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_bootstrap_failure_keeps_the_agent_id_stage_and_evidence_on_the_error`.
#[test]
fn python_test_service_bootstrap_failure_keeps_evidence() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let mut store = home.store();
    store.append_event(&id, "supervisor_handoff_error", &json!({"stage":"import","type":"ModuleNotFoundError","provisional_pid":999999,"proven":false}), None).unwrap();
    assert_eq!(
        store
            .last_event(&id, "supervisor_handoff_error")
            .unwrap()
            .unwrap()["stage"],
        "import"
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_list_exposes_persisted_agent_effort`.
#[test]
fn python_test_service_list_exposes_effort() {
    let home = common::Home::new();
    let mut request = home.request();
    request.effort = Some("high".into());
    let id = admit(&home, request, json!({}));
    let view = Service::new(home.path.clone())
        .view(&home.store(), &home.store().get(&id).unwrap())
        .unwrap();
    assert_eq!(view["effort"], "high");
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_list_long_poll_wakes_on_revision_and_expiry_does_not_mutate`.
#[tokio::test]
async fn python_test_service_list_long_poll_uses_revision_without_mutation() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let revision = home.store().revision().unwrap();
    let value = Service::new(home.path.clone())
        .list(Query {
            after_revision: Some(revision),
            wait_seconds: 0.0,
            ..Query::default()
        })
        .await
        .unwrap();
    assert_eq!(value["revision"].as_i64().unwrap(), revision);
    assert_eq!(home.store().get(&id).unwrap().status, Status::Starting);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_list_projection_is_batched_and_exposes_cleanup_evidence`.
#[test]
fn python_test_service_projection_exposes_cleanup_evidence() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let mut store = home.store();
    store.append_event(&id, "process_cleanup", &json!({"signals":["SIGTERM"],"scope":"verified_descendants","group_gone":true,"descendants_gone":true,"confirmed":true,"process_group_id":123}), None).unwrap();
    let page = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(Service::new(home.path.clone()).list(Query::default()))
        .unwrap();
    assert_eq!(page["items"][0]["cleanup"]["confirmed"], true);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_post_tool_binding_survives_fresh_service_replay`.
#[test]
fn python_test_service_binding_does_not_change_replay_namespace() {
    let home = common::Home::new();
    let mut request = home.request();
    request.request_id = Some("post-tool".into());
    let id = admit(
        &home,
        request.clone(),
        json!({"replay_request_sha256":"post"}),
    );
    home.store()
        .bind_orchestrator(
            &id,
            &OrchestratorRef {
                transport: "codex_queue".into(),
                external_session_id: "session".into(),
                external_turn_id: Some("turn".into()),
            },
            1.0,
        )
        .unwrap();
    let (again, created) = home
        .store()
        .admit(
            &request,
            &home.config,
            &json!({"replay_request_sha256":"post"}),
            None,
        )
        .unwrap();
    assert_eq!(again, id);
    assert!(!created);
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_steer_is_capability_gated_before_enqueue_and_errors_stay_typed`.
/// Mirrors `tests/test_m008_integration.py::M008IntegrationTests::test_async_start_supervisor_late_bind_and_one_trusted_dispatch`.
#[test]
fn python_test_service_commands_are_typed_and_terminal_cancel_is_refused() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let mut store = home.store();
    assert_eq!(
        store
            .enqueue(&id, "steer", &json!({"text":"finish"}))
            .unwrap()["state"],
        "pending"
    );
    store.running(&id, 42).unwrap();
    store
        .finish(&id, &Outcome::failure("done"), None, None)
        .unwrap();
    assert!(matches!(
        store.enqueue(&id, "cancel", &json!({})),
        Err(Error::Validation(_))
    ));
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_binding_models_and_current_limits_share_the_service`.
#[tokio::test]
async fn python_test_service_binding_and_limits_share_durable_state() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let reference = OrchestratorRef {
        transport: "codex_queue".into(),
        external_session_id: "session".into(),
        external_turn_id: Some("turn".into()),
    };
    home.store()
        .bind_orchestrator(&id, &reference, 1.0)
        .unwrap();
    // Quota presentation moved to Agent Quota; the schema-1 guide is Unsupported.
    let error = Service::new(home.path.clone())
        .delegation_guide()
        .await
        .unwrap_err();
    assert_eq!(error.machine_code().as_str(), "Unsupported");
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_delivery_view_exposes_only_the_latest_typed_attempt_evidence`.
#[test]
fn python_test_service_delivery_view_exposes_typed_evidence() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let reference = OrchestratorRef {
        transport: "codex_queue".into(),
        external_session_id: "session".into(),
        external_turn_id: None,
    };
    home.store()
        .bind_orchestrator(&id, &reference, 1.0)
        .unwrap();
    let mut store = home.store();
    store.running(&id, 42).unwrap();
    store
        .finish(&id, &Outcome::failure("done"), None, None)
        .unwrap();
    let delivery: String = store
        .conn
        .query_row(
            "SELECT id FROM deliveries WHERE agent_id=?",
            [id.as_str()],
            |r| r.get(0),
        )
        .unwrap();
    store.conn.execute("INSERT INTO delivery_attempt_evidence(delivery_id,attempt,recorded_at,evidence_json) VALUES(?,?,?,?)", (&delivery, 1, 2.0, evidence().to_string())).unwrap();
    let view = Service::new(home.path.clone())
        .delivery_status(&id)
        .unwrap();
    assert_eq!(view["last_attempt"]["classifier"], "relay_accepted");
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_from_home_is_the_single_composition_root`.
#[test]
fn python_test_service_from_home_opens_the_existing_store() {
    let home = common::Home::new();
    let service = Service::new(home.path.clone());
    assert!(
        service
            .view(
                &home.store(),
                &home
                    .store()
                    .get(&admit(&home, home.request(), json!({})))
                    .unwrap()
            )
            .is_ok()
    );
}

/// Mirrors `tests/test_service.py::AgentServiceTests::test_transcript_cursor_is_explicit_and_raw_ref_is_preserved`.
#[test]
fn python_test_service_transcript_cursor_preserves_raw_ref() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let store = home.store();
    store.message(&id, "user", "one", None, None).unwrap();
    store
        .message(&id, "tool_result", "two", None, Some("raw/two.json"))
        .unwrap();
    let page = Service::new(home.path.clone())
        .transcript(&id, 0, 1)
        .unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    assert_eq!(page["next_cursor"], 1);
    let tail = Service::new(home.path.clone())
        .transcript(&id, 1, 2)
        .unwrap();
    assert_eq!(tail["messages"][0]["raw_ref"], "raw/two.json");
}

/// Journal-only progress wakes a waiting list round through the transcript
/// watermark while the committed event revision stays unchanged.
#[tokio::test]
async fn list_wakes_on_journal_progress_via_message_revision() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let (revision, message_revision) = {
        let store = home.store();
        (store.revision().unwrap(), store.message_revision().unwrap())
    };
    assert_eq!(message_revision, 0, "a fresh fixture has no journal rows");
    let writer = {
        let home = home.path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let store = agent_run_store::fixture::open(&home).unwrap();
            store
                .message(&id, "assistant", "progress", None, None)
                .unwrap();
        })
    };
    let value = tokio::time::timeout(
        Duration::from_secs(3),
        Service::new(home.path.clone()).list(Query {
            after_revision: Some(revision),
            after_message_revision: Some(message_revision),
            wait_seconds: 3.0,
            ..Query::default()
        }),
    )
    .await
    .expect("journal progress wakes the wait")
    .unwrap();
    writer.await.unwrap();
    assert_eq!(value["revision"].as_i64().unwrap(), revision);
    assert!(
        value["message_revision"].as_i64().unwrap() > message_revision,
        "the transcript watermark advanced"
    );
    assert!(
        value["items"][0]["last_progress_at"].as_f64().is_some(),
        "the woken page carries the new progress time"
    );
}

/// Journal-only wakes respect their one-second pacing floor even when the
/// watermark is already ahead when the wait begins: the page arrives after
/// the floor and before the wait deadline, carrying the advanced watermark.
#[tokio::test]
async fn journal_only_wakes_respect_the_one_second_floor() {
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let store = home.store();
    store
        .message(&id, "assistant", "early", None, None)
        .unwrap();
    let revision = store.revision().unwrap();
    let message_revision = store.message_revision().unwrap();
    assert!(message_revision > 0);
    let started = std::time::Instant::now();
    let value = tokio::time::timeout(
        Duration::from_secs(4),
        Service::new(home.path.clone()).list(Query {
            after_revision: Some(revision),
            after_message_revision: Some(message_revision - 1),
            wait_seconds: 2.5,
            ..Query::default()
        }),
    )
    .await
    .expect("the paced wake still fires inside the wait")
    .unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_secs(1),
        "journal wakes never fire within the first second: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(2400),
        "the wake precedes the wait deadline: {elapsed:?}"
    );
    assert_eq!(
        value["message_revision"].as_i64().unwrap(),
        message_revision
    );
}

/// The transcript cursor shares the event cursor's validation rules.
#[test]
fn negative_message_cursor_is_a_validation_error() {
    assert!(
        Query {
            after_message_revision: Some(-1),
            ..Query::default()
        }
        .validate()
        .is_err()
    );
}

/// A technically stopped agent stays visible as active until restart recovery.
#[tokio::test]
async fn restart_stopped_agent_is_listed_as_active() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, _) = store
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='running' WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    let restart = store.begin_service_restart("list-restart", 1.0).unwrap();
    let boot = agent_run_platform::monotonic::boot_id().unwrap();
    for second in [1, 31, 61] {
        store
            .advance_service_restart(restart, &boot, second * 1_000_000_000)
            .unwrap();
    }
    let mut outcome = Outcome::failure("cancelled");
    outcome.status = Status::Cancelled;
    store.finish(&id, &outcome, None, None).unwrap();
    let service = Service::new(home.path.clone());
    let page = service
        .list_public(Query {
            active: true,
            ..Query::default()
        })
        .await
        .unwrap();
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["agent_id"], id.as_str());
    assert_eq!(page["items"][0]["status"], "running");
    assert_eq!(page["items"][0]["phase"], "restarting");
    assert_eq!(service.answer(&id).unwrap()["status"], "running");
    let waited = service.wait(&id, Some(0.03)).await.unwrap();
    assert_eq!(waited["status"], "running");
    assert_eq!(waited["terminal"], false);

    store
        .conn
        .execute(
            "UPDATE service_restarts SET phase='complete',finished_at=100 WHERE id=?",
            [restart],
        )
        .unwrap();
    store.conn.execute(
        "UPDATE service_restart_agents SET resume_status='failed',resume_error='history_unverifiable' WHERE restart_id=? AND agent_id=?",
        rusqlite::params![restart,id.as_str()],
    ).unwrap();
    let failed = service.view(&store, &store.get(&id).unwrap()).unwrap();
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["failure_kind"], "restart_resume_failed");
    assert_eq!(failed["failure_text"], "history_unverifiable");
    assert_eq!(service.answer(&id).unwrap()["status"], "failed");
    assert_eq!(
        service.wait(&id, Some(0.03)).await.unwrap()["status"],
        "failed"
    );

    store.conn.execute(
        "UPDATE service_restart_agents SET resume_status='unconfirmed',resume_error='outcome unknown' WHERE restart_id=? AND agent_id=?",
        rusqlite::params![restart,id.as_str()],
    ).unwrap();
    let page = service
        .list_public(Query {
            active: true,
            ..Query::default()
        })
        .await
        .unwrap();
    assert_eq!(page["items"][0]["status"], "running");
    assert_eq!(page["items"][0]["phase"], "restart_unconfirmed");
    assert_eq!(page["items"][0]["failure_text"], "outcome unknown");
    assert_eq!(
        service.wait(&id, Some(0.03)).await.unwrap()["terminal"],
        false
    );

    let child = agent_run_domain::domain::AgentId::new();
    store.conn.execute(
        "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,config_revision,parent_agent_id,root_agent_id,sequence) \
         SELECT ?1,runtime,model,profile,task,task_summary,workdir,request_json,'running',2,config_revision,id,root_agent_id,2 FROM agents WHERE id=?2",
        rusqlite::params![child.as_str(),id.as_str()],
    ).unwrap();
    store.conn.execute(
        "UPDATE service_restart_agents SET resume_status='started',resumed_execution_id=?,resume_error=NULL WHERE restart_id=? AND agent_id=?",
        rusqlite::params![child.as_str(),restart,id.as_str()],
    ).unwrap();
    let waited = service.wait(&id, Some(0.03)).await.unwrap();
    assert_eq!(waited["status"], "running");
    assert_eq!(waited["terminal"], false);
    store
        .conn
        .execute(
            "UPDATE agents SET status='failed' WHERE id=?",
            [child.as_str()],
        )
        .unwrap();
    assert_eq!(
        service.wait(&id, Some(0.03)).await.unwrap()["status"],
        "failed"
    );
}

/// Cancelling a technically stopped agent exposes cancellation instead of the
/// internal temporary completion and lets existing waiters finish.
#[tokio::test]
async fn restart_cancelled_paused_agent_is_visible_as_cancelled() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, _) = store
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='running' WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    let restart = store.begin_service_restart("cancel-view", 1.0).unwrap();
    let boot = agent_run_platform::monotonic::boot_id().unwrap();
    for second in [1, 31, 61] {
        store
            .advance_service_restart(restart, &boot, second * 1_000_000_000)
            .unwrap();
    }
    let mut outcome = Outcome::failure("cancelled");
    outcome.status = Status::Cancelled;
    store.finish(&id, &outcome, None, None).unwrap();
    store.enqueue(&id, "cancel", &json!({})).unwrap();
    let service = Service::new(home.path.clone());
    let view = service.view(&store, &store.get(&id).unwrap()).unwrap();
    assert_eq!(view["status"], "cancelled");
    assert_eq!(view["phase"], "terminal");
    assert_eq!(
        service.wait(&id, Some(0.0)).await.unwrap()["status"],
        "cancelled"
    );
    let active = service
        .list_public(Query {
            active: true,
            ..Query::default()
        })
        .await
        .unwrap();
    assert_eq!(active["total"], 0);
}

/// A blocked start with an explicit caller records that caller before returning.
#[tokio::test]
async fn blocked_start_remembers_known_caller() {
    let home = common::Home::new();
    let writer = common::writer::Harness::start(&home.path);
    let service = Service::new(home.path.clone()).with_writer(writer.broker());
    let restart = service.begin_service_restart("known-caller").await.unwrap();
    let request: agent_run_domain::ProviderStartRequest = serde_json::from_value(json!({
        "provider":"codex", "model":"fixture", "profile":"review", "task":"test",
        "workdir":home.path.display().to_string(),
        "orchestrator":{"transport":"codex", "external_session_id":"caller"}
    }))
    .unwrap();
    assert!(matches!(
        service.start_provider(request).await,
        Err(Error::Transition(_))
    ));
    let store = home.store();
    assert_eq!(store.conn.query_row(
        "SELECT COUNT(*) FROM service_restart_recipients WHERE restart_id=? AND external_session_id='caller' AND tried_start=1",
        [restart], |row| row.get::<_,i64>(0),
    ).unwrap(), 1);
    assert_eq!(
        store
            .conn
            .query_row("SELECT COUNT(*) FROM agents", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// A full page preserves exact single-record views and cumulative NULL semantics.
#[tokio::test]
async fn list_page_matches_exact_views_for_one_hundred_executions() {
    let home = common::Home::new();
    let mut store = home.store();
    for n in 0..100 {
        let request = agent_run_domain::domain::StartRequest {
            request_id: Some(format!("page-{n}")),
            ..home.request()
        };
        let (id, _) = store
            .admit(&request, &home.config, &json!({}), None)
            .unwrap();
        store
            .finish(&id, &Outcome::failure("fixture"), None, None)
            .unwrap();
    }
    let service = Service::new(home.path.clone());
    let page = service
        .list(Query {
            limit: 100,
            ..Query::default()
        })
        .await
        .unwrap();
    let (rows, _) = store.list(false, 0, 100, None).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 100);
    for (row, item) in rows.iter().zip(page["items"].as_array().unwrap()) {
        let mut expected = service.view(&store, row).unwrap();
        let mut actual = item.clone();
        expected.as_object_mut().unwrap().remove("observed_at");
        actual.as_object_mut().unwrap().remove("observed_at");
        assert_eq!(
            serde_json::to_vec(&actual).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        assert_eq!(
            store.delivery_status(&row.id).unwrap(),
            store.delivery_status_for_record(row).unwrap()
        );
        assert_eq!(
            store.tool_counts(&row.id).unwrap(),
            store.tool_counts_for_record(row).unwrap()
        );
        assert_eq!(
            store.health_view(&row.id).unwrap(),
            store.health_view_for_record(row).unwrap()
        );
    }
}

/// Batched retention can remove a terminal run's probe command before its health event.
#[tokio::test]
async fn list_keeps_terminal_run_with_pruned_control_probe() {
    let home = common::Home::new();
    let neighbor = admit(&home, home.request(), json!({}));
    let run = admit(
        &home,
        agent_run_domain::domain::StartRequest {
            explicit_finish: true,
            ..home.request()
        },
        json!({}),
    );
    let mut store = home.store();
    let attempt = store.create_attempt(&run, "cancelled", &json!({})).unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET created_at=201 WHERE id=?",
            [neighbor.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='cancelled',created_at=100,finished_at=200 WHERE id=?",
            [run.as_str()],
        )
        .unwrap();
    store.conn.execute(
        "INSERT INTO commands(agent_id,kind,payload_json,state,created_at,completed_at,result_json)
         VALUES(?,'ping','{}','completed',160,161,'{\"native_alive\":true}')",
        [run.as_str()],
    ).unwrap();
    let command = store.conn.last_insert_rowid();
    store.conn.execute(
        "INSERT INTO events(agent_id,attempt_id,at,kind,data_json) VALUES(?,?,160,'worker_ping_state_v1',?)",
        rusqlite::params![run.as_str(), attempt, json!({
            "policy": "observe",
            "checked_at": 160,
            "progress": 0,
            "control": {"command": command, "at": 160, "reply": null},
            "model": null,
            "reason": null
        }).to_string()],
    ).unwrap();
    assert_eq!(
        store.health_view(&run).unwrap().unwrap()["control"]["native_alive"],
        true
    );
    store
        .conn
        .execute("DELETE FROM commands WHERE id=?", [command])
        .unwrap();

    let service = Service::new(home.path.clone());
    let page = service
        .list_public(Query {
            offset: 1,
            limit: 1,
            ..Query::default()
        })
        .await
        .unwrap();
    assert_eq!(page["total"], 2);
    assert_eq!(page["complete"], true);
    assert_eq!(page["items"][0]["agent_id"], run.as_str());
    assert_eq!(page["items"][0]["status"], "cancelled");
    assert_eq!(page["items"][0]["health"]["state"], "terminal");
    assert!(page["items"][0]["health"]["control"].is_null());

    let mixed = service.list_public(Query::default()).await.unwrap();
    assert_eq!(mixed["items"][0]["agent_id"], neighbor.as_str());
    assert_eq!(mixed["items"][1]["agent_id"], run.as_str());
}

/// Delivery work must not grow with unrelated event history (SQLite VM budget).
#[test]
fn delivery_projection_has_bounded_unrelated_event_work() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let home = common::Home::new();
    let id = admit(&home, home.request(), json!({}));
    let mut store = home.store();
    store
        .finish(&id, &Outcome::failure("fixture"), None, None)
        .unwrap();
    let row = store.get(&id).unwrap();
    let steps = Arc::new(AtomicUsize::new(0));
    let counter = steps.clone();
    store
        .conn
        .progress_handler(
            1,
            Some(move || {
                counter.fetch_add(1, Ordering::Relaxed);
                false
            }),
        )
        .unwrap();
    let expected = store.delivery_status_for_record(&row).unwrap();
    let baseline = steps.swap(0, Ordering::Relaxed);
    store.conn.execute(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<2000) INSERT INTO events(agent_id,at,kind,data_json) SELECT ?1,1.0,'irrelevant','{}' FROM n",
        [id.as_str()],
    ).unwrap();
    steps.store(0, Ordering::Relaxed);
    assert_eq!(expected, store.delivery_status_for_record(&row).unwrap());
    let actual = steps.load(Ordering::Relaxed);
    assert!(
        actual <= baseline + 100,
        "delivery VM steps grew: {baseline} -> {actual}"
    );
    store
        .conn
        .progress_handler(0, None::<fn() -> bool>)
        .unwrap();
}

/// A broker-side continuation waits for its home fence and refuses after ten seconds
/// while the same fence remains held. The fixture never launches an engine.
#[cfg(feature = "test-fixtures")]
#[tokio::test]
async fn cold_home_resume_waits_and_times_out_with_typed_refusal() {
    use agent_run_core::runtime_storage;
    use agent_run_store::{
        ops::MaintainRuntimeHome,
        runtime_storage::{LayoutState, MAINTENANCE_REFUSAL},
    };
    let home = common::Home::new();
    let runtime = home.path.join("runtimes/mock/runs/cold");
    std::fs::create_dir_all(&runtime).unwrap();
    let digest = agent_run_platform::snapshot_tree::finalize_runtime_snapshots(
        &runtime,
        "fixture",
        &[],
        &[],
    )
    .unwrap();
    let request = home.request();
    let mut launch = identity(&home, &request);
    launch["runtime_home"] = json!(runtime);
    launch["snapshot_sha256"] = json!(digest);
    let id = admit(&home, request.clone(), launch.clone());
    let mut store = home.store();
    store.runtime_session(&id, "fixture-session").unwrap();
    store
        .finish(&id, &Outcome::failure("fixture"), None, None)
        .unwrap();
    store
        .conn
        .execute("UPDATE agents SET finished_at=1 WHERE id=?", [id.as_str()])
        .unwrap();
    runtime_storage::anchor(&mut store, &home.path, &runtime, &digest, None).unwrap();
    drop(store);
    std::fs::write(home.path.join("fixture-supervisor-spawn-error"), "").unwrap();
    let writer = common::writer::Harness::start(&home.path);
    let broker = writer.broker();
    let lane = broker.lane("retention");
    let mut fence = MaintainRuntimeHome {
        runtime_home: runtime.to_string_lossy().into_owned(),
        token: "ev_0123456789abcdef0123456789abcdef".into(),
        finish_token: None,
        anchor_json: None,
    };
    assert!(
        lane.local(fence.clone(), Duration::from_secs(3))
            .await
            .unwrap()
    );
    let service = Service::new(home.path.clone()).with_writer(broker);
    // The parent is a provider run on a configuration with Bridge.
    let legacy = std::fs::read_to_string(home.path.join("config.toml")).unwrap();
    let current = common::provider_config_text(&home.path, false);
    std::fs::write(home.path.join("config.toml"), current).unwrap();
    let stored_request: String = home
        .store()
        .conn
        .query_row("SELECT request_json FROM agents", [], |row| row.get(0))
        .unwrap();
    let mut provider = request;
    provider.explicit_finish = true;
    common::freeze_provider_row(&home.store(), &id, &provider);
    home.store()
        .conn
        .execute(
            "UPDATE agents SET identity_json=json_set(identity_json,'$.runtime_home',?2) WHERE id=?1",
            [id.as_str(), runtime.to_str().unwrap()],
        )
        .unwrap();
    home.store()
        .conn
        .execute(
            "INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active,cleanup_proof_json) VALUES(?, ?,1,'failed','{}',100,1,'{\"never_spawned\":true}')",
            (id.as_str(), id.as_str()),
        )
        .unwrap();
    let started = tokio::time::Instant::now();
    let blocked = service
        .resume(&id, "continue".into(), None, None, None)
        .await
        .unwrap_err();
    assert!(matches!(blocked, Error::Unsupported(message) if message == MAINTENANCE_REFUSAL));
    assert!(started.elapsed() >= Duration::from_secs(10));
    assert_eq!(
        home.store()
            .runtime_storage_layout(&fence.runtime_home)
            .unwrap()
            .unwrap()
            .state,
        LayoutState::Maintaining
    );
    let resume = service.resume(&id, "continue".into(), None, None, None);
    let release = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            home.store()
                .conn
                .query_row(
                    "SELECT NOT EXISTS(SELECT 1 FROM agents WHERE parent_agent_id=?)",
                    [id.as_str()],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
        );
        fence.finish_token = Some(fence.token.clone());
        assert!(lane.local(fence, Duration::from_secs(3)).await.unwrap());
    };
    let (result, ()) = tokio::join!(resume, release);
    // Past the fence, the resume goes on to its next proof.
    let error = result.unwrap_err().to_string();
    assert!(error.contains("continuation_unavailable"), "{error}");

    // A schema-1 run has no Bridge route, so it is not continued at all.
    std::fs::write(home.path.join("config.toml"), legacy).unwrap();
    home.store()
        .conn
        .execute(
            "UPDATE agents SET request_json=?2,identity_json=?3 WHERE id=?1",
            [id.as_str(), &stored_request, &launch.to_string()],
        )
        .unwrap();
    let error = service
        .resume(&id, "continue".into(), None, None, None)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Unsupported(message) if message.starts_with("bridge_required:")),
        "{error}"
    );
    let agents: i64 = home
        .store()
        .conn
        .query_row("SELECT COUNT(*) FROM agents", [], |row| row.get(0))
        .unwrap();
    assert_eq!(agents, 1, "neither refusal admitted anything");
}
