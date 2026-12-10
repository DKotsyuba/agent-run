//! Provider error evidence and early stop through the real Claude stream
//! runner, driven by a file-backed fake engine replaying Claude Code 2.1.339
//! `system/api_retry` and API-error frames (shapes captured from a local
//! HTTP 500 gateway probe).

use crate::common;

use agent_run_adapters::{
    LaunchPlan,
    io::Process,
    provider_error::{self, FailedAttempt},
};
use agent_run_core::{domain::Status, stream};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// The real z.ai failure text as rendered by Claude Code.
const ZAI_TEXT: &str = "API Error: 500 [1234][Network error, error id: 20261208112333abc, please try again later] This is a server-side issue, usually temporary — try again in a moment. If it persists, check your inference gateway (api.z.ai).";

/// One-shot engine double replaying `lines` with `cat`.
fn fake_engine(directory: &Path, lines: &[Value]) -> LaunchPlan {
    let script = directory.join("engine-stream.jsonl");
    let body = lines
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&script, format!("{body}\n")).expect("fake engine stream");
    LaunchPlan {
        binary: "/bin/cat".into(),
        args: vec![script.display().to_string()],
        cwd: directory.to_path_buf(),
        environment: BTreeMap::new(),
        initial_input: None,
    }
}

/// A Claude Code retry frame for HTTP `status` / native `error`.
fn retry(attempt: u64, status: u64, error: &str) -> Value {
    json!({"type":"system","subtype":"api_retry","attempt":attempt,"max_retries":10,
        "retry_delay_ms":180000,"error_status":status,"error":error,"session_id":"s","uuid":format!("r{attempt}")})
}

/// The terminal API-error assistant frame and failed result.
fn terminal(status: u64, text: &str) -> [Value; 2] {
    [
        json!({"type":"assistant","parent_tool_use_id":null,"session_id":"s","error":"server_error",
            "is_api_error_message":true,"api_error_status":status,
            "message":{"id":"m-err","role":"assistant","model":"<synthetic>","content":[{"type":"text","text":text}]}}),
        json!({"type":"result","subtype":"success","is_error":true,"api_error_status":status,
            "session_id":"s","result":text,"terminal_reason":"api_error"}),
    ]
}

/// Runs the fake stream with `early_stop_after` and returns the result,
/// the evidence and the number of journaled `provider_api_retry` events.
async fn run(
    lines: &[Value],
    early_stop_after: u32,
) -> (
    agent_run_adapters::EngineResult,
    provider_error::ProviderEvidence,
    i64,
) {
    let home = common::Home::new();
    let (id, _) = home
        .store()
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    let record = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let mut init = vec![json!({"type":"system","subtype":"init","session_id":"s","tools":[]})];
    init.extend_from_slice(lines);
    let mut process = Process::spawn(&fake_engine(&home.path, &init)).expect("fake engine");
    process.provider_evidence.early_stop_after = early_stop_after;
    let result = stream::run(&mut process, &mut persist, &record, &record, None)
        .await
        .expect("stream completes");
    persist.flush().await.unwrap();
    let _ = process
        .owner
        .cleanup(std::time::Duration::from_secs(2))
        .await;
    process.reap().await;
    let retries: i64 = store
        .conn
        .query_row(
            "SELECT count(*) FROM events WHERE agent_id=? AND kind='provider_api_retry'",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    (result, process.provider_evidence.clone(), retries)
}

/// Three identical server errors stop the attempt before the harness's
/// own retry loop ends; the result never arrives.
#[tokio::test]
async fn repeated_identical_server_errors_stop_early() {
    let mut lines: Vec<Value> = (1..=5).map(|n| retry(n, 500, "server_error")).collect();
    lines.extend(terminal(500, ZAI_TEXT));
    let (result, evidence, retries) = run(&lines, 3).await;
    assert_eq!(result.outcome.status, Status::Failed);
    assert_eq!(
        result.outcome.failure_kind.as_deref(),
        Some("provider_error")
    );
    assert!(
        result
            .outcome
            .failure_text
            .as_deref()
            .unwrap()
            .contains("3 identical consecutive provider errors (HTTP 500, claude.server_error)")
    );
    assert!(evidence.early_stopped);
    assert_eq!((evidence.attempts, retries), (3, 3));
    let failure = provider_error::report(&FailedAttempt {
        provider: "glm",
        harness: "claude",
        failure_kind: result.outcome.failure_kind.as_deref(),
        failure_text: result.outcome.failure_text.as_deref(),
        native_failure: result.native_failure.as_ref(),
        evidence: &evidence,
    })
    .unwrap();
    assert_eq!(failure.class, "provider_server_error");
    assert_eq!(failure.http_status, Some(500));
    assert!(failure.early_stopped);
    assert!(failure.lines()[0].contains("stopped the attempt early"));
}

/// Below the threshold, or with a different error in between, the harness
/// finishes its own loop; the terminal error is counted and the z.ai code
/// is classified from the result text.
#[tokio::test]
async fn non_identical_or_few_errors_run_to_the_harness_result() {
    let mut lines = vec![
        retry(1, 500, "server_error"),
        retry(2, 500, "server_error"),
        retry(3, 529, "overloaded"),
        retry(4, 500, "server_error"),
    ];
    lines.extend(terminal(500, ZAI_TEXT));
    let (result, evidence, retries) = run(&lines, 3).await;
    assert_eq!(result.outcome.status, Status::Failed);
    assert_ne!(
        result.outcome.failure_kind.as_deref(),
        Some("provider_error")
    );
    assert!(!evidence.early_stopped);
    assert_eq!((evidence.attempts, retries), (5, 4));
    assert_eq!(evidence.http_status, Some(500));
    let failure = provider_error::report(&FailedAttempt {
        provider: "glm",
        harness: "claude",
        failure_kind: result.outcome.failure_kind.as_deref(),
        failure_text: result.outcome.failure_text.as_deref(),
        native_failure: result.native_failure.as_ref(),
        evidence: &evidence,
    })
    .unwrap();
    assert_eq!(
        (failure.class.as_str(), failure.provider_code.as_deref()),
        ("provider_server_error", Some("1234"))
    );
    assert_eq!(failure.attempts, Some(5));
    assert!(
        failure
            .summary()
            .starts_with("glm (z.ai) provider_server_error HTTP 500 code 1234, 5 attempts")
    );
}

/// Rate limiting never stops early, and 0 disables early stop entirely.
#[tokio::test]
async fn rate_limits_and_disabled_policy_never_stop_early() {
    let mut limited: Vec<Value> = (1..=4).map(|n| retry(n, 429, "rate_limit")).collect();
    limited.extend(terminal(429, "API Error: 429 rate_limit_error"));
    let (_, evidence, _) = run(&limited, 3).await;
    assert!(!evidence.early_stopped);
    let mut server: Vec<Value> = (1..=4).map(|n| retry(n, 500, "server_error")).collect();
    server.extend(terminal(500, ZAI_TEXT));
    let (_, evidence, _) = run(&server, 0).await;
    assert!(!evidence.early_stopped);
    assert_eq!(evidence.attempts, 5);
}

/// Successful model output between errors resets the identical streak.
#[tokio::test]
async fn model_output_resets_the_streak() {
    let mut lines = vec![
        retry(1, 500, "server_error"),
        retry(2, 500, "server_error"),
        json!({"type":"assistant","parent_tool_use_id":null,"session_id":"s",
            "message":{"id":"m1","role":"assistant","content":[{"type":"text","text":"working"}]}}),
        retry(1, 500, "server_error"),
        retry(2, 500, "server_error"),
    ];
    lines.extend(terminal(500, ZAI_TEXT));
    let (_, evidence, _) = run(&lines, 3).await;
    assert!(!evidence.early_stopped);
    assert_eq!(evidence.attempts, 5);
}
