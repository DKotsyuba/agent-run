//! Dispatch parity tests for the transport-neutral public tool table.
use crate::common;

use agent_run_core::{dispatch, policy, profiles, service::LaunchIdentity, service::Service};
use agent_run_domain::domain::Status;
use serde_json::{Value, json};
use std::collections::BTreeSet;

/// Creates the launch identity required by the steer capability gate.
fn identity(home: &common::Home) -> Value {
    let request = home.request();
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
    serde_json::to_value(LaunchIdentity {
        rust_identity_version: 1,
        replay_request_sha256: None,
        config: home.config.clone(),
        effective_policy: policy::evaluate(&request.runtime, runtime, &profile),
        profile,
        runtime_home: None,
        snapshot_sha256: None,
    })
    .unwrap()
}

/// Mirrors `tests/test_dispatch.py::test_retained_agent_tools_dispatch`
#[tokio::test]
async fn retained_agent_tools_dispatch() {
    let home = common::Home::new();
    let writer = common::writer::Harness::start(&home.path);
    let request = home.request();
    let (agent_id, _) = home
        .store()
        .admit(&request, &home.config, &identity(&home), None)
        .unwrap();
    let service = Service::new(home.path.clone()).with_writer(writer.broker());
    let id = agent_id.to_string();
    dispatch::call(&service, "cancel", json!({"agent_id": id}))
        .await
        .unwrap();
    dispatch::call(
        &service,
        "steer",
        json!({"agent_id": agent_id, "text": "continue"}),
    )
    .await
    .unwrap();
    dispatch::call(&service, "answer", json!({"agent_id": agent_id}))
        .await
        .unwrap();
    dispatch::call(
        &service,
        "transcript",
        json!({"agent_id": agent_id, "cursor": 2, "limit": 3}),
    )
    .await
    .unwrap();
    assert_eq!(
        home.store().get(&agent_id).unwrap().status,
        Status::Starting
    );
}

/// `steer` passes its retry identity through the writer: the repeated call
/// returns the same command and other text is a typed conflict.
#[tokio::test]
async fn steer_request_id_is_a_retry_identity() {
    let home = common::Home::new();
    let writer = common::writer::Harness::start(&home.path);
    let (agent_id, _) = home
        .store()
        .admit(&home.request(), &home.config, &identity(&home), None)
        .unwrap();
    let service = Service::new(home.path.clone()).with_writer(writer.broker());
    let steer = |text: &str| json!({"agent_id":agent_id,"text":text,"request_id":"retry-1"});
    let first = dispatch::call(&service, "steer", steer("continue"))
        .await
        .unwrap();
    let second = dispatch::call(&service, "steer", steer("continue"))
        .await
        .unwrap();
    assert_eq!(first, second);
    let error = dispatch::call(&service, "steer", steer("stop"))
        .await
        .unwrap_err();
    assert_eq!(error.public().kind, "RequestConflict");
    let blank = json!({"agent_id":agent_id,"text":"continue","request_id":" "});
    let error = dispatch::call(&service, "steer", blank).await.unwrap_err();
    assert_eq!(error.public().kind, "ValidationError");
}

/// The removed legacy pool tools are not in the shared registry and every
/// transport refuses them before any store read or write.
#[tokio::test]
async fn removed_legacy_pool_tools_are_refused() {
    let home = common::Home::new();
    let service = Service::new(home.path.clone());
    let revision = home.store().revision().unwrap();
    for method in [
        "start_pool",
        "pool_post",
        "pool_replace",
        "pool",
        "list_pools",
    ] {
        assert!(!dispatch::is_tool(method), "{method}");
        assert!(
            dispatch::call(&service, method, json!({})).await.is_err(),
            "{method}"
        );
    }
    assert_eq!(home.store().revision().unwrap(), revision);
}

/// Quota presentation moved to Agent Quota: the former `models`, `limits` and
/// `capacity_order` methods are unknown on every configuration schema.
#[tokio::test]
async fn removed_quota_tools_are_unknown_on_every_schema() {
    let home = common::Home::new();
    let service = Service::new(home.path.clone());
    for schema in ["schema_version=1\n", "schema_version=2\n"] {
        std::fs::write(home.path.join("config.toml"), schema).unwrap();
        for method in ["models", "limits", "capacity_order"] {
            let error = dispatch::call(&service, method, json!({}))
                .await
                .unwrap_err();
            assert_eq!(error.machine_code().as_str(), "ValidationError", "{method}");
            assert!(
                error.to_string().contains("unknown tool"),
                "{method}: {error}"
            );
        }
    }
    // The delegation guide remains, configuration-only.
    let guide = dispatch::call(&service, "delegation_guide", json!({}))
        .await
        .unwrap();
    assert!(
        guide
            .as_str()
            .unwrap()
            .contains("No providers are currently configured.")
    );
}

/// Mirrors `tests/test_dispatch.py::test_cancel_returns_the_current_agent_view`.
///
/// The public cancel response is the agent view with its top-level `status`,
/// not the internal command acknowledgement, while the queued command keeps
/// its durable pending semantics.
#[tokio::test]
async fn cancel_returns_the_current_agent_view() {
    let home = common::Home::new();
    let writer = common::writer::Harness::start(&home.path);
    let request = home.request();
    let (agent_id, _) = home
        .store()
        .admit(&request, &home.config, &identity(&home), None)
        .unwrap();
    let service = Service::new(home.path.clone()).with_writer(writer.broker());
    let view = dispatch::call(&service, "cancel", json!({"agent_id": agent_id}))
        .await
        .unwrap();
    assert_eq!(view["agent_id"], agent_id.to_string());
    assert_eq!(view["status"], "starting");
    assert_eq!(view["runtime"], request.runtime);
    assert!(
        view.get("command_id").is_none(),
        "cancel must not return the command acknowledgement"
    );
    let pending = home
        .store()
        .conn
        .query_row(
            "SELECT COUNT(*) FROM commands WHERE agent_id=? AND kind='cancel' AND state='pending'",
            [agent_id.as_str()],
            |r| r.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(pending, 1, "cancellation stays durably queued");
}
