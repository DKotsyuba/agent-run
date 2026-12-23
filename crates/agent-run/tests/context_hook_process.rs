//! Real-process advisory context regressions for both native client envelopes.
//! `AGENT_RUN_CONTEXT_TEST_BINARY` optionally selects the exact sealed candidate;
//! ordinary CI uses Cargo's binary. Every home, socket and payload is synthetic.
use crate::test_broker;

use agent_run::{config::Config, domain::OrchestratorRef};
use agent_run_core::{
    storage_client::HelloOk,
    storage_wire::{self as wire, Message},
};
use agent_run_domain::storage::{NotEnqueuedReason, SubmitResult};
use bridge_sdk::pull::{
    PullActor, PullCookie, PullCookieUpdate, PullEvent, PullLastDelivered, PullMode, PullProtocol,
    PullReplyV1, PullRequestV1, PullStatus, decode_pull_reply, encode_pull_request,
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::{Duration, Instant},
};
use tokio::{io::AsyncWriteExt, net::UnixListener};

/// Selects an explicit packaged binary or the binary built with this test.
fn binary() -> PathBuf {
    std::env::var_os("AGENT_RUN_CONTEXT_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_agent-run")))
}

/// Initializes an empty current-schema home with the tested executable and then
/// configures one synthetic runtime. Never imports real config or credentials.
async fn home() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    let initialized = tokio::process::Command::new(binary())
        .args(["--home", home.path().to_str().unwrap(), "init"])
        .output()
        .await
        .unwrap();
    assert!(
        initialized.status.success(),
        "{}",
        String::from_utf8_lossy(&initialized.stderr)
    );
    std::fs::write(home.path().join("config.toml"), format!(
        "schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary='/usr/bin/true'\nhome={:?}\nmodels=['fixture']\nlimits_source='none'\n", home.path().join("runtime")
    )).unwrap();
    home
}

/// Records a synthetic running agent, optionally bound to one test host, before
/// the online writer starts. Returns its stable id; no engine is launched.
fn active(home: &Path, transport: Option<&str>) -> String {
    let config = Config::load(home).unwrap();
    let reference = transport.map(|transport| OrchestratorRef {
        transport: transport.into(),
        external_session_id: "context-probe".into(),
        external_turn_id: None,
    });
    let request = serde_json::from_value(json!({"runtime":"mock", "model":"fixture", "profile":"review", "task":"Synthetic hook task", "workdir":home, "orchestrator":reference})).unwrap();
    let mut store = agent_run_store::fixture::open(home).unwrap();
    let (id, _) = store.admit(&request, &config, &json!({}), None).unwrap();
    store.running(&id, 1234).unwrap();
    id.to_string()
}

/// Runs the actual hook with a finite hang guard, draining both output pipes.
/// Only the optional context command is expected to fail open; bind stays strict.
async fn hook(home: &Path, kind: &str, transport: &str, payload: Value) -> Output {
    let mut child = tokio::process::Command::new(binary())
        .args([
            "--home",
            home.to_str().unwrap(),
            "hook",
            kind,
            "--transport",
            transport,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(payload.to_string().as_bytes())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), child.wait_with_output())
        .await
        .expect("hook must be bounded")
        .unwrap()
}

/// One valid host event containing a private prompt canary that must stay private.
fn prompt() -> Value {
    json!({"hook_event_name":"UserPromptSubmit", "session_id":"context-probe", "prompt":"PRIVATE_PROMPT_CONTEXT_CANARY"})
}

/// Checks exit, JSON, prepared active-agent preservation (the only Run
/// context component; no provider capacity block), and limits.
fn preserved(output: &Output, agent: &str) {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    let text = value["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .expect("prepared context must survive");
    assert!(text.starts_with("Active agents"), "{text}");
    assert!(!text.contains("Provider capacity order"), "{text}");
    assert!(!text.contains("schema_version"), "{text}");
    assert!(text.contains(agent), "{text}");
    assert!(text.chars().count() <= 2500);
    assert!(
        value.get("systemMessage").is_none(),
        "no repeated warning in the chat"
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("PRIVATE_PROMPT_CONTEXT_CANARY"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("PRIVATE_PROMPT_CONTEXT_CANARY"));
}

/// Reads only this synthetic home's bounded operational logs for safe assertions.
fn logs(home: &Path) -> String {
    std::fs::read_dir(home.join("logs"))
        .unwrap()
        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Missing writer retains both components; restoration resumes changed-only
/// behavior and a later real bind updates the active list for both transports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_writer_retains_context_and_recovery_restores_deduplication() {
    for transport in ["codex_queue", "claude_uds"] {
        let home = home().await;
        let id = active(home.path(), Some(transport));
        let unbound = active(home.path(), None);
        let started = Instant::now();
        preserved(
            &hook(home.path(), "context", transport, prompt()).await,
            &id,
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        let diagnostic = logs(home.path());
        assert!(diagnostic.contains("writer_apply"));
        assert!(!diagnostic.contains("PRIVATE_PROMPT_CONTEXT_CANARY"));
        let broker = test_broker::TestBroker::start(home.path()).await;
        preserved(
            &hook(home.path(), "context", transport, prompt()).await,
            &id,
        );
        let repeated = hook(home.path(), "context", transport, prompt()).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&repeated.stdout).unwrap(),
            json!({})
        );
        let bound = hook(home.path(), "bind", transport, json!({"hook_event_name":"PostToolUse", "session_id":"context-probe", "tool_response":{"agent_id":unbound}})).await;
        assert_eq!(bound.status.code(), Some(0));
        let changed = hook(home.path(), "context", transport, prompt()).await;
        let changed: Value = serde_json::from_slice(&changed.stdout).unwrap();
        let text = changed["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap();
        assert!(text.contains(&unbound));
        assert!(text.starts_with("Active agents (2)"), "{text}");
        broker.stop().await;
    }
}

/// Serves genuine writer frames with a controlled pre-admission refusal.
/// Binding the listener proves readiness; the task exits when the child closes.
fn refusing_writer(home: &Path, reason: NotEnqueuedReason) -> tokio::task::JoinHandle<()> {
    let listener = UnixListener::bind(home.join("writer.sock")).unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let hello = wire::read_header(&mut stream, |_, _| Some(wire::HELLO_MAX))
            .await
            .unwrap()
            .unwrap();
        wire::read_body(&mut stream, &hello).await.unwrap();
        let (boot_id, mono_ns) = agent_run_platform::monotonic::now().unwrap();
        wire::write_frame(
            &mut stream,
            Message::HelloOk,
            0,
            hello.seq,
            &serde_json::to_vec(&HelloOk {
                epoch: 1,
                boot_id,
                mono_ns,
            })
            .unwrap(),
        )
        .await
        .unwrap();
        while let Ok(Some(header)) =
            wire::read_header(&mut stream, |_, _| Some(wire::BODY_HARD_MAX)).await
        {
            if wire::read_body(&mut stream, &header).await.is_err() {
                break;
            }
            assert_eq!(
                header.op_kind, 83,
                "only the context write may be attempted"
            );
            if wire::write_frame(
                &mut stream,
                Message::Reply,
                0,
                header.seq,
                &serde_json::to_vec(&SubmitResult::NotEnqueued(reason)).unwrap(),
            )
            .await
            .is_err()
            {
                break;
            }
        }
    })
}

/// Queue pressure and admission gates preserve context and report their actual
/// reason, rather than treating a missing acknowledgement as successful storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_refusals_are_bounded_and_keep_the_prepared_context() {
    for transport in ["codex_queue", "claude_uds"] {
        for reason in [
            NotEnqueuedReason::QueueFull,
            NotEnqueuedReason::RetentionGate,
            NotEnqueuedReason::AdmissionsClosed,
        ] {
            let home = home().await;
            let id = active(home.path(), Some(transport));
            let server = refusing_writer(home.path(), reason);
            let started = Instant::now();
            preserved(
                &hook(home.path(), "context", transport, prompt()).await,
                &id,
            );
            assert!(started.elapsed() < Duration::from_secs(2));
            tokio::time::timeout(Duration::from_secs(2), server)
                .await
                .unwrap()
                .unwrap();
            assert!(
                logs(home.path()).contains(
                    &serde_json::to_value(reason)
                        .unwrap()
                        .as_str()
                        .unwrap()
                        .to_string()
                )
            );
        }
    }
}

/// A real writer commits once, but its reply is held at a socket proxy until the
/// caller's original deadline. Fallback must still deliver that same snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_commit_reply_keeps_context_without_duplicate_write() {
    for transport in ["codex_queue", "claude_uds"] {
        let home = home().await;
        let id = active(home.path(), Some(transport));
        let broker = test_broker::TestBroker::start(home.path()).await;
        let real = home.path().join("actual.sock");
        std::fs::rename(home.path().join("writer.sock"), &real).unwrap();
        let listener = UnixListener::bind(home.path().join("writer.sock")).unwrap();
        let (committed, observed) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let proxy = tokio::spawn(async move {
            let (mut child, _) = listener.accept().await.unwrap();
            let mut writer = tokio::net::UnixStream::connect(real).await.unwrap();
            for _ in 0..2 {
                let header = wire::read_header(&mut child, |_, _| Some(wire::BODY_HARD_MAX))
                    .await
                    .unwrap()
                    .unwrap();
                let body = wire::read_body(&mut child, &header).await.unwrap();
                wire::write_frame(
                    &mut writer,
                    header.message,
                    header.op_kind,
                    header.seq,
                    &body,
                )
                .await
                .unwrap();
                let reply = wire::read_header(&mut writer, |_, _| Some(wire::BODY_HARD_MAX))
                    .await
                    .unwrap()
                    .unwrap();
                let body = wire::read_body(&mut writer, &reply).await.unwrap();
                if reply.message == Message::HelloOk {
                    wire::write_frame(&mut child, reply.message, reply.op_kind, reply.seq, &body)
                        .await
                        .unwrap();
                } else {
                    assert!(matches!(
                        serde_json::from_slice::<SubmitResult>(&body).unwrap(),
                        SubmitResult::Committed(_)
                    ));
                    let _ = committed.send(());
                    let _ = released.await;
                    break;
                }
            }
        });
        preserved(
            &hook(home.path(), "context", transport, prompt()).await,
            &id,
        );
        observed.await.unwrap();
        release.send(()).unwrap();
        proxy.await.unwrap();
        let store = agent_run_store::Store::open(home.path()).unwrap();
        let count: i64 = store
            .conn
            .query_row(
                "SELECT count(*) FROM operation_receipts WHERE op_kind='record_context_components'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        drop(store);
        let diagnostic = logs(home.path());
        assert!(diagnostic.contains("unknown"));
        assert!(diagnostic.contains("writer_operation_id"));
        std::fs::remove_file(home.path().join("writer.sock")).unwrap();
        broker.stop().await;
    }
}

/// Both incompatible schema directions and malformed configuration fail open
/// without migration, context fabrication or a weakened bind exit status.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preflight_failures_are_nonblocking_and_bind_remains_strict() {
    for transport in ["codex_queue", "claude_uds"] {
        for version in [agent_run_store::VERSION - 1, agent_run_store::VERSION + 1] {
            let home = home().await;
            let db = rusqlite::Connection::open(home.path().join("state.db")).unwrap();
            db.pragma_update(None, "user_version", version).unwrap();
            let output = hook(home.path(), "context", transport, prompt()).await;
            assert_eq!(output.status.code(), Some(0));
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                json!({})
            );
            let unchanged: i64 = db
                .pragma_query_value(None, "user_version", |row| row.get(0))
                .unwrap();
            assert_eq!(unchanged, version);
            assert!(logs(home.path()).contains(&format!("\"stored_schema\":{version}")));
            let binding = hook(home.path(), "bind", transport, prompt()).await;
            assert_eq!(binding.status.code(), Some(2));
        }
        let home = home().await;
        std::fs::write(
            home.path().join("config.toml"),
            "schema_version='PRIVATE_CONFIG_CONTEXT_CANARY'\n",
        )
        .unwrap();
        let output = hook(home.path(), "context", transport, prompt()).await;
        assert_eq!(output.status.code(), Some(0));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            json!({})
        );
        assert!(!logs(home.path()).contains("PRIVATE_CONFIG_CONTEXT_CANARY"));
        let malformed = hook(
            home.path(),
            "context",
            transport,
            json!({"prompt":"PRIVATE_PROMPT_CONTEXT_CANARY"}),
        )
        .await;
        assert_eq!(malformed.status.code(), Some(0));
        assert!(!logs(home.path()).contains("PRIVATE_PROMPT_CONTEXT_CANARY"));
    }
}

/// Disabled context does not require a database or create a session, and parser
/// failure stays advisory only for the exact hook-context command prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_context_and_invalid_hook_arguments_do_not_block() {
    let home = home().await;
    let config = std::fs::read_to_string(home.path().join("config.toml")).unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        format!("{config}\n[capacity]\ncontext_max_chars=0\n"),
    )
    .unwrap();
    std::fs::remove_file(home.path().join("state.db")).unwrap();
    for transport in ["codex_queue", "claude_uds"] {
        let output = hook(home.path(), "context", transport, prompt()).await;
        assert_eq!(output.status.code(), Some(0));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            json!({})
        );
        assert!(!home.path().join("state.db").exists());
    }
    let invalid = hook(
        home.path(),
        "context",
        "PRIVATE_UNKNOWN_TRANSPORT",
        prompt(),
    )
    .await;
    assert_eq!(invalid.status.code(), Some(0));
    assert!(!String::from_utf8_lossy(&invalid.stderr).contains("PRIVATE_UNKNOWN_TRANSPORT"));
    let strict = hook(home.path(), "bind", "PRIVATE_UNKNOWN_TRANSPORT", prompt()).await;
    assert_eq!(strict.status.code(), Some(2));
}

/// Real SQL writer contention cannot discard readable context. Releasing the
/// injected lock restores recording without weakening the normal context CLI.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_busy_preserves_context_and_the_explicit_context_command_stays_strict() {
    for transport in ["codex_queue", "claude_uds"] {
        let home = home().await;
        let id = active(home.path(), Some(transport));
        let broker = test_broker::TestBroker::start(home.path()).await;
        let lock = rusqlite::Connection::open(home.path().join("state.db")).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        preserved(
            &hook(home.path(), "context", transport, prompt()).await,
            &id,
        );
        lock.execute_batch("ROLLBACK").unwrap();
        let restored = hook(home.path(), "context", transport, prompt()).await;
        assert_eq!(restored.status.code(), Some(0));
        // The timed-out operation may commit after release. The first fallback
        // already delivered its context, so either outcome is truthful here.
        if serde_json::from_slice::<Value>(&restored.stdout).unwrap() != json!({}) {
            preserved(&restored, &id);
        }
        let repeated = hook(home.path(), "context", transport, prompt()).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&repeated.stdout).unwrap(),
            json!({})
        );
        broker.stop().await;
        let output = tokio::process::Command::new(binary())
            .args([
                "--home",
                home.path().to_str().unwrap(),
                "context",
                "--session-transport",
                transport,
                "--session-id",
                "context-probe",
            ])
            .output()
            .await
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("state persistence operation failed")
        );
    }
}

use crate::bridge_fixture as bridge;

/// Finishes one synthetic fixture without launching an engine. Its notice is
/// explicitly labelled as a transport control, never as a real task result.
fn terminal(home: &Path) -> String {
    let id = active(home, None);
    let mut store = agent_run_store::fixture::open(home).unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET runtime='hook-context-probe',model='synthetic-control' WHERE id=?",
            [&id],
        )
        .unwrap();
    store
        .finish(
            &id.parse().unwrap(),
            &agent_run::domain::Outcome::failure("synthetic_transport_control"),
            None,
            None,
        )
        .unwrap();
    id
}

/// Real CLI context fallback and binding feed exactly one completion into the
/// production outbox/SDK route for each client. The Bridge endpoint is synthetic;
/// custody is deliberately asserted separately from native receiver acceptance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_failure_does_not_break_binding_or_result_delivery_for_either_client() {
    use bridge_sdk::bridge_protocol::{Destination, HarnessName, Host, NativeAddress};
    for (transport, host) in [
        ("codex_queue", Host::Codex),
        ("claude_uds", Host::ClaudeCode),
    ] {
        let home = home().await;
        let id = terminal(home.path());
        let receiver = bridge::start(home.path(), false);
        use std::os::unix::fs::MetadataExt;
        let uid = std::fs::metadata(home.path()).unwrap().uid();
        let config_path = home.path().join("config.toml");
        let config = std::fs::read_to_string(&config_path).unwrap();
        std::fs::write(
            config_path,
            format!("{config}\n[delivery.bridge.stores]\n{uid} = {{ claude-code = 'claude-hook-owner', codex = 'codex-hook-owner' }}\n"),
        ).unwrap();
        let context = hook(home.path(), "context", transport, prompt()).await;
        assert_eq!(context.status.code(), Some(0));
        // No active agent and no capacity block: nothing to inject.
        assert_eq!(
            serde_json::from_slice::<Value>(&context.stdout).unwrap(),
            json!({})
        );
        let broker = test_broker::TestBroker::start(home.path()).await;
        let payload = json!({"hook_event_name":"PostToolUse", "session_id":"context-probe", "tool_response":{"agent_id":id}});
        for _ in 0..2 {
            assert_eq!(
                hook(home.path(), "bind", transport, payload.clone())
                    .await
                    .status
                    .code(),
                Some(0)
            );
        }
        let result = agent_run_core::delivery::dispatch_with_batch(home.path(), 10)
            .await
            .unwrap();
        assert_eq!(result.transferred, 1);
        assert_eq!(
            result.delivered, 0,
            "SDK custody is not native acknowledgement"
        );
        {
            let publications = receiver.published.lock().unwrap();
            assert_eq!(publications.len(), 1);
            let Destination::Address { address } = &publications[0].destination else {
                panic!("native address expected")
            };
            let address = NativeAddress::parse(address).unwrap();
            assert_eq!(address.harness, HarnessName::from(host));
            assert_eq!(address.session, "context-probe");
            assert_eq!(
                address.store,
                if host == Host::ClaudeCode {
                    "claude-hook-owner"
                } else {
                    "codex-hook-owner"
                }
            );
        }
        assert_eq!(
            agent_run_core::delivery::dispatch_with_batch(home.path(), 10)
                .await
                .unwrap()
                .claimed,
            0
        );
        broker.stop().await;
    }
}

/// A partial failure through the CLI and broker leaves one completion per valid job on replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_hook_binds_admitted_jobs_across_partial_failure_and_replay() {
    let home = home().await;
    let first = terminal(home.path());
    let last = terminal(home.path());
    let missing = "ag-20200101-000000-0000000001";
    let server_home = home.path().to_owned();
    let server =
        tokio::spawn(async move { agent_run::transport::socket::serve(&server_home).await });
    let client = agent_run::transport::socket::BrokerClient::new(home.path().join("api.sock"));
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.call("ping", None).await.is_err() {
            assert!(!server.is_finished(), "fixture broker exited before ping");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let jobs = json!([
        {"agent_id":first,"sequence":1},
        {"agent_id":missing,"sequence":1},
        {"error":"refused"},
        {"agent_id":"unvalidated-canary","sequence":1},
        {"agent_id":last,"sequence":1}
    ]);
    let payload = json!({
        "hook_event_name":"PostToolUse", "session_id":"batch-probe",
        "tool_name":"mcp__agent-run__start_batch",
        "tool_response":[{"type":"text","text":json!({"jobs":jobs}).to_string()}]
    });
    for _ in 0..2 {
        let output = hook(home.path(), "bind", "claude_uds", payload.clone()).await;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("binding confirmed for 2 job(s)"), "{error}");
        assert!(
            error.contains(&format!("notification is NOT confirmed for {missing}")),
            "{error}"
        );
        assert!(
            error.contains("notification is NOT confirmed for batch job 3"),
            "{error}"
        );
        assert!(!error.contains("unvalidated-canary"), "{error}");
    }
    let result = client
        .call(
            "_hook_bind",
            Some(json!({
                "payload":payload, "transport":"claude_uds",
            })),
        )
        .await
        .unwrap();
    assert_eq!(result["boundCount"], 2);
    assert_eq!(result["bindingErrors"].as_array().unwrap().len(), 2);
    let store = agent_run_store::Store::open(home.path()).unwrap();
    for id in [first, last] {
        let (total, bound): (i64, i64) = store
            .conn
            .query_row(
                "SELECT COUNT(*), COUNT(CASE WHEN s.external_session_id='batch-probe' THEN 1 END)
             FROM deliveries d LEFT JOIN orchestrator_sessions s ON s.id=d.orchestrator_session_id
             WHERE d.agent_id=?",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((total, bound), (1, 1), "{id}");
    }
    drop(store);
    server.abort();
    let _ = server.await;
}

/// A real API connection pins the kernel UID even when the raw hook claims another owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn api_hook_bind_records_kernel_peer_uid() {
    use agent_run::transport::socket::{self, BrokerClient};

    let home = home().await;
    let id = terminal(home.path());
    let path = home.path().to_owned();
    let server = tokio::spawn(async move { socket::serve(&path).await });
    let client = BrokerClient::new(home.path().join("api.sock"));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if client.call("ping", None).await.is_ok() {
                break;
            }
            assert!(!server.is_finished(), "fixture broker exited before ping");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let uid = std::fs::metadata(home.path())
        .map(|metadata| {
            use std::os::unix::fs::MetadataExt;
            metadata.uid()
        })
        .unwrap();
    client
        .call(
            "_hook_bind",
            Some(json!({
                "transport": "claude_uds",
                "payload": {
                    "hook_event_name": "PostToolUse", "session_id": "context-probe",
                    "tool_response": {"agent_id": id}, "owner_uid": uid.wrapping_add(1),
                    "store": "untrusted-store"
                }
            })),
        )
        .await
        .unwrap();
    let store = agent_run_store::Store::open(home.path()).unwrap();
    let owner: Option<u32> = store.conn.query_row(
        "SELECT owner_uid FROM orchestrator_sessions WHERE transport='claude_uds' AND external_session_id='context-probe'",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(owner, Some(uid));
    drop(store);
    server.abort();
    let _ = server.await;
}

/// Owner-authorized native control using an explicit protected Bridge config and
/// test recipient. Retains a private sender home for independent receiver/receipt
/// verification. Ordinary CI never sends to a real client or reads production config.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires explicit native test recipient and independent receiver acknowledgement"]
async fn native_context_result_delivery_probe() {
    use bridge_sdk::bridge_protocol::{Host, NativeAddress};
    let config_path =
        std::env::var_os("AGENT_RUN_BRIDGE_LIVE_CONFIG").expect("explicit Bridge config");
    let config: agent_run_config::config::BridgeDelivery =
        toml::from_str(&std::fs::read_to_string(config_path).unwrap()).unwrap();
    config.validate().unwrap();
    let address = NativeAddress::parse(
        &std::env::var("AGENT_RUN_BRIDGE_LIVE_RECIPIENT").expect("explicit test recipient"),
    )
    .unwrap();
    assert_eq!(address.host, config.host_id);
    let transport = match address.harness.host() {
        Some(Host::Codex) => {
            assert_eq!(config.codex_store.as_ref(), Some(&address.store));
            "codex_queue"
        }
        Some(Host::ClaudeCode) => {
            assert_eq!(config.claude_store.as_ref(), Some(&address.store));
            "claude_uds"
        }
        _ => panic!("this native control supports only Codex and Claude Code"),
    };
    let home = home().await.keep();
    println!("native probe sender retained at {}", home.display());
    let id = terminal(home.as_path());
    let original = std::fs::read_to_string(home.as_path().join("config.toml")).unwrap();
    std::fs::write(
        home.as_path().join("config.toml"),
        format!(
            "{original}\n[delivery.bridge]\n{}",
            toml::to_string(&config).unwrap()
        ),
    )
    .unwrap();
    let mut event = prompt();
    event["session_id"] = json!(address.session);
    let context = hook(home.as_path(), "context", transport, event).await;
    assert_eq!(context.status.code(), Some(0));
    assert!(serde_json::from_slice::<Value>(&context.stdout).unwrap()["hookSpecificOutput"]["additionalContext"].is_string());
    let broker = test_broker::TestBroker::start(home.as_path()).await;
    let binding = hook(home.as_path(), "bind", transport, json!({"hook_event_name":"PostToolUse", "session_id":address.session, "tool_response":{"agent_id":id}})).await;
    assert_eq!(binding.status.code(), Some(0));
    let result = agent_run_core::delivery::dispatch_with_batch(home.as_path(), 10)
        .await
        .unwrap();
    assert_eq!(result.transferred, 1);
    assert_eq!(result.delivered, 0);
    assert_eq!(
        agent_run_core::delivery::dispatch_with_batch(home.as_path(), 10)
            .await
            .unwrap()
            .claimed,
        0
    );
    let store = agent_run_store::Store::open(home.as_path()).unwrap();
    let (intent, receipt): (String, String) = store
        .conn
        .query_row(
            "SELECT intent_json,custody_receipt_json FROM bridge_delivery_intents",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let intent: Value = serde_json::from_str(&intent).unwrap();
    let receipt: Value = serde_json::from_str(&receipt).unwrap();
    drop(store);
    std::fs::write(home.as_path().join("native-probe.json"), serde_json::to_vec_pretty(&json!({"agent_id":id, "transport":transport, "intent":intent, "custody_receipt":receipt, "native_acceptance":"requires independent receiver evidence"})).unwrap()).unwrap();
    broker.stop().await;
}

/// Builds one synthetic Pull v1 request; `native` stays opaque to the codec.
fn pull_request(
    mode: PullMode,
    event: &str,
    role: &str,
    transport: &str,
    session: &str,
    context_gen: u64,
    native: Value,
) -> PullRequestV1 {
    let (prefix, harness) = match transport {
        "codex_queue" => ("local/codex/codex-main", "codex"),
        "claude_uds" => ("local/claude-code/claude-main", "claude-code"),
        other => panic!("unsupported synthetic transport {other}"),
    };
    PullRequestV1 {
        protocol: PullProtocol::V1,
        request_id: "pull-cli-test".into(),
        mode,
        deadline_ms: 5000,
        max_bytes: 16384,
        event: PullEvent {
            name: event.into(),
            source: None,
        },
        actor: PullActor {
            address: format!("{prefix}/{session}"),
            harness: harness.into(),
            role: role.into(),
            context_gen,
        },
        last_delivered: None,
        native: native.as_object().expect("native object").clone(),
    }
}

/// Builds one UserPromptSubmit Pull request for a synthetic session.
fn context_request(transport: &str, session: &str, context_gen: u64) -> PullRequestV1 {
    pull_request(
        PullMode::Deliver,
        "UserPromptSubmit",
        "root",
        transport,
        session,
        context_gen,
        json!({"hook_event_name": "UserPromptSubmit", "session_id": session}),
    )
}

/// Builds one PostToolUse Pull request with a tool selector and response.
fn bind_request(
    transport: &str,
    mode: PullMode,
    session: &str,
    turn_id: Option<&str>,
    tool_name: &str,
    tool_response: Value,
) -> PullRequestV1 {
    let mut native = json!({
        "hook_event_name": "PostToolUse",
        "session_id": session,
        "tool_name": tool_name,
        "tool_response": tool_response,
    });
    if let Some(turn_id) = turn_id {
        native["turn_id"] = json!(turn_id);
    }
    pull_request(mode, "PostToolUse", "root", transport, session, 1, native)
}

/// Runs one real Pull hook process and validates its single LF-terminated reply.
async fn pull(
    args: &[&str],
    transport: Option<&str>,
    request: &PullRequestV1,
) -> (PullReplyV1, Value) {
    let mut command = tokio::process::Command::new(binary());
    command
        .env_remove("AGENT_RUN_HOME")
        .args(args)
        .args(["hook", "bridge-pull"]);
    if let Some(transport) = transport {
        command.args(["--transport", transport]);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut line = encode_pull_request(request).unwrap();
    line.push(b'\n');
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(&line).await.unwrap();
    drop(stdin);
    let output = tokio::time::timeout(Duration::from_secs(4), child.wait_with_output())
        .await
        .expect("pull hook must be bounded")
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "pull failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = std::str::from_utf8(&output.stdout).expect("UTF-8 pull reply");
    let line = text
        .strip_suffix('\n')
        .expect("one LF-terminated pull reply line");
    assert!(!line.contains('\n'), "reply must be one line");
    let wire: Value = serde_json::from_str(line).expect("JSON pull reply");
    let reply = decode_pull_reply(line.as_bytes(), request).expect("valid Pull v1 reply");
    (reply, wire)
}

/// Returns the only item kind and text of a one-item Pull reply.
fn pull_item(reply: &PullReplyV1) -> (&str, &str) {
    assert_eq!(reply.items.len(), 1, "expected one pull item");
    (reply.items[0].kind.as_str(), reply.items[0].text.as_str())
}

/// Treats a replacement cookie as opaque: nonempty, bounded and control-free.
fn replaced_cookie(reply: &PullReplyV1) -> String {
    let PullCookieUpdate::Replace(cookie) = &reply.cookie else {
        panic!("expected replacement cookie, got {:?}", reply.cookie);
    };
    let value = cookie.as_str().to_owned();
    assert!(!value.is_empty() && value.len() <= 2048, "cookie bounds");
    assert!(!value.chars().any(char::is_control), "cookie controls");
    value
}

/// Builds one Bridge last-delivered state around a stored opaque cookie.
fn last_delivered(cookie: &str, same_context: bool) -> Option<PullLastDelivered> {
    Some(PullLastDelivered {
        cookie: Some(PullCookie::new(cookie).unwrap()),
        same_context,
    })
}

/// Asserts one ok context item naming the active agents within the hard limit.
fn assert_context(reply: &PullReplyV1, agents: &[&str]) {
    assert!(reply.status == PullStatus::Ok && reply.diag.code == "ok");
    let (kind, text) = pull_item(reply);
    assert_eq!(kind, "run.context");
    assert!(
        text.starts_with(&format!("Active agents ({})", agents.len())),
        "{text}"
    );
    for agent in agents {
        assert!(text.contains(agent), "{text}");
    }
    assert!(text.chars().count() <= 2500, "{text}");
}

/// Asserts one binding reply and returns its item text.
fn assert_binding(reply: &PullReplyV1, kind: &str, code: &str, bound: u64, errors: u64) -> String {
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Ok, code)
    );
    assert_eq!(reply.diag.counters.get("bound"), Some(&bound));
    assert_eq!(reply.diag.counters.get("errors"), Some(&errors));
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    let (item_kind, text) = pull_item(reply);
    assert_eq!(item_kind, kind);
    assert!(!text.is_empty(), "{kind} must carry text");
    text.to_owned()
}

/// Reads one execution's persisted positive sequence receipt.
fn agent_sequence(home: &Path, agent: &str) -> u64 {
    let store = agent_run_store::Store::open(home).unwrap();
    let sequence: i64 = store
        .conn
        .query_row("SELECT sequence FROM agents WHERE id=?", [agent], |row| {
            row.get(0)
        })
        .unwrap();
    u64::try_from(sequence).unwrap()
}

/// Reads one execution's binding and matching orchestrator session facts.
fn binding_state(home: &Path, agent: &str, session: &str) -> (bool, Vec<(String, Option<String>)>) {
    let store = agent_run_store::Store::open(home).unwrap();
    let bound: i64 = store
        .conn
        .query_row(
            "SELECT orchestrator_session_id IS NOT NULL FROM agents WHERE id=?",
            [agent],
            |row| row.get(0),
        )
        .unwrap();
    let mut statement = store
        .conn
        .prepare("SELECT transport, external_turn_id FROM orchestrator_sessions WHERE external_session_id=? ORDER BY created_at")
        .unwrap();
    let rows = statement
        .query_map([session], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<Vec<(String, Option<String>)>, _>>()
        .unwrap();
    (bound != 0, rows)
}

/// Expected generated agent label for a fixture admitted by [`active`].
fn fixture_label(agent: &str) -> String {
    agent_run_domain::agent_label(&agent_run_domain::display(None, agent), "review", agent)
}

/// Request checks follow transport, role, event, native, session and tool order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_request_checks_follow_documented_order() {
    use PullStatus::{Empty, Unavailable};
    let home = home().await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let s = "context-probe";
    let ctx = json!({"hook_event_name": "UserPromptSubmit", "session_id": s});
    let post = |tool: Value, response: Option<Value>| {
        let mut native =
            json!({"hook_event_name": "PostToolUse", "session_id": s, "tool_name": tool});
        if let Some(response) = response {
            native["tool_response"] = response;
        }
        native
    };
    let r = |actor: &str, event: &str, role: &str, native: Value| {
        pull_request(PullMode::Deliver, event, role, actor, s, 1, native)
    };
    #[rustfmt::skip]
    let cases = [
        ("codex_queue", r("claude_uds", "UserPromptSubmit", "root", ctx.clone()), Unavailable, "harness_mismatch"),
        ("codex_queue", r("codex_queue", "UserPromptSubmit", "worker", ctx.clone()), Empty, "not_root"),
        ("codex_queue", r("codex_queue", "SessionStart", "root", json!({"hook_event_name": "SessionStart", "session_id": s})), Empty, "unsupported_event"),
        ("codex_queue", r("codex_queue", "UserPromptSubmit", "root", json!({"hook_event_name": "PostToolUse", "session_id": s})), Unavailable, "invalid_native"),
        ("codex_queue", r("codex_queue", "UserPromptSubmit", "root", json!({"hook_event_name": "UserPromptSubmit"})), Unavailable, "invalid_native"),
        ("codex_queue", r("codex_queue", "UserPromptSubmit", "root", json!({"hook_event_name": "UserPromptSubmit", "session_id": "  "})), Unavailable, "invalid_native"),
        ("codex_queue", r("codex_queue", "UserPromptSubmit", "root", json!({"hook_event_name": "UserPromptSubmit", "session_id": 5})), Unavailable, "invalid_native"),
        ("codex_queue", r("codex_queue", "UserPromptSubmit", "root", json!({"hook_event_name": "UserPromptSubmit", "session_id": "other"})), Unavailable, "session_mismatch"),
        ("codex_queue", r("codex_queue", "UserPromptSubmit", "root", json!({"hook_event_name": "UserPromptSubmit", "session_id": s, "turn_id": 7})), Unavailable, "invalid_native"),
        ("codex_queue", r("codex_queue", "PostToolUse", "root", json!({"hook_event_name": "PostToolUse", "session_id": s, "tool_response": {}})), Unavailable, "invalid_native"),
        ("codex_queue", r("codex_queue", "PostToolUse", "root", post(json!(5), Some(json!({})))), Unavailable, "invalid_native"),
        ("codex_queue", r("codex_queue", "PostToolUse", "root", post(json!("mcp__agent-run__bind"), Some(json!({})))), Empty, "not_applicable"),
        ("codex_queue", r("codex_queue", "PostToolUse", "root", post(json!("mcp__agent-run__start"), None)), Unavailable, "invalid_native"),
    ];
    for (index, (transport, mut request, status, code)) in cases.into_iter().enumerate() {
        request.request_id = format!("pull-check-{index}");
        let (reply, wire) = pull(&cli, Some(transport), &request).await;
        assert_eq!((reply.status, reply.diag.code.as_str()), (status, code));
        assert!(reply.items.is_empty() && wire.get("items").is_none());
        if status == Unavailable {
            assert_eq!(reply.cookie, PullCookieUpdate::Keep);
            assert!(wire.get("cookie").is_none());
        }
    }
}

/// Active context is shadow-safe, changed-only and uses an opaque cookie.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_context_reports_changed_only_opaque_cookie() {
    for transport in ["codex_queue", "claude_uds"] {
        let home = home().await;
        let id = active(home.path(), Some(transport));
        let cli = ["--home", home.path().to_str().unwrap()];
        let flag = (transport != "codex_queue").then_some(transport);
        let mut request = context_request(transport, "context-probe", 7);
        request.mode = PullMode::Shadow;
        let shadow = pull(&cli, flag, &request).await.0;
        assert_context(&shadow, &[&id]);
        let cookie = replaced_cookie(&shadow);
        request.mode = PullMode::Deliver;
        let deliver = pull(&cli, flag, &request).await.0;
        assert_context(&deliver, &[&id]);
        assert_eq!(replaced_cookie(&deliver), cookie);

        let mut repeat = request.clone();
        repeat.last_delivered = last_delivered(&cookie, true);
        let (reply, wire) = pull(&cli, flag, &repeat).await;
        assert_eq!(
            (reply.status, reply.diag.code.as_str()),
            (PullStatus::Empty, "unchanged")
        );
        assert!(
            reply.items.is_empty()
                && reply.cookie == PullCookieUpdate::Keep
                && wire.get("cookie").is_none()
        );
        let mut stale = repeat.clone();
        stale.last_delivered.as_mut().unwrap().same_context = false;
        let reply = pull(&cli, flag, &stale).await.0;
        assert_context(&reply, &[&id]);
        replaced_cookie(&reply);

        let mut next = request.clone();
        next.actor.context_gen = 8;
        next.last_delivered = last_delivered(&cookie, false);
        let reply = pull(&cli, flag, &next).await.0;
        assert_context(&reply, &[&id]);
        let next_cookie = replaced_cookie(&reply);
        let second = active(home.path(), Some(transport));
        next.last_delivered = last_delivered(&next_cookie, true);
        let reply = pull(&cli, flag, &next).await.0;
        assert_context(&reply, &[&id, &second]);
        assert_ne!(replaced_cookie(&reply), next_cookie);

        let mut tiny = request;
        tiny.max_bytes = 1;
        let (reply, wire) = pull(&cli, flag, &tiny).await;
        assert_eq!(
            (reply.status, reply.diag.code.as_str(), reply.cookie),
            (PullStatus::Unavailable, "too_large", PullCookieUpdate::Keep)
        );
        assert!(wire.get("cookie").is_none());
    }
    let home = home().await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let mut empty = context_request("codex_queue", "empty-probe", 2);
    let (reply, wire) = pull(&cli, None, &empty).await;
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Empty, "no_context")
    );
    assert!(reply.cookie == PullCookieUpdate::Keep && wire.get("cookie").is_none());
    empty.last_delivered = last_delivered("stale-context-cookie", true);
    let (reply, wire) = pull(&cli, None, &empty).await;
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Empty, "no_context")
    );
    assert_eq!(reply.cookie, PullCookieUpdate::Clear);
    assert_eq!(wire.get("cookie"), Some(&Value::Null));
}

/// Shadow bind resolves the exact sequence read-only before deliver mutates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_shadow_then_deliver_bind_preserves_exact_sequence() {
    let home = home().await;
    let id = active(home.path(), None);
    let sequence = agent_sequence(home.path(), &id);
    let broker = test_broker::TestBroker::start(home.path()).await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let session = "bind-probe";
    let expected = format!(
        "agent-run: agent {} is bound; its completion will be delivered to this chat.",
        fixture_label(&id)
    );
    let request = |sequence: u64, mode: PullMode| {
        bind_request(
            "codex_queue",
            mode,
            session,
            Some("turn-exact"),
            "mcp__agent-run__start",
            json!({"agent_id": &id, "sequence": sequence}),
        )
    };
    let wrong = request(sequence + 1, PullMode::Shadow);
    let reply = pull(&cli, Some("codex_queue"), &wrong).await.0;
    assert_binding(&reply, "run.bind_error", "bind_failed", 0, 1);
    assert_eq!(
        binding_state(home.path(), &id, session),
        (false, Vec::new())
    );
    let valid = request(sequence, PullMode::Shadow);
    let shadow = pull(&cli, Some("codex_queue"), &valid).await.0;
    assert_eq!(assert_binding(&shadow, "run.bind", "bound", 1, 0), expected);
    assert_eq!(
        binding_state(home.path(), &id, session),
        (false, Vec::new())
    );
    let mut deliver_request = valid;
    deliver_request.mode = PullMode::Deliver;
    let deliver = pull(&cli, Some("codex_queue"), &deliver_request).await.0;
    assert_eq!(
        assert_binding(&deliver, "run.bind", "bound", 1, 0),
        expected
    );
    let (bound, rows) = binding_state(home.path(), &id, session);
    assert!(bound);
    assert_eq!(
        rows,
        vec![("codex_queue".into(), Some("turn-exact".into()))]
    );
    broker.stop().await;
}

/// Batch binding joins confirmations, skips empty jobs and preserves turn ids.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_batch_bind_joins_confirmations_and_preserves_turn_id() {
    let home = home().await;
    let first = active(home.path(), None);
    let second = active(home.path(), None);
    let broker = test_broker::TestBroker::start(home.path()).await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let session = "batch-probe";
    let request = bind_request(
        "claude_uds",
        PullMode::Deliver,
        session,
        Some("turn-batch"),
        "mcp__agent_run__start_batch",
        json!({"jobs": [
            {"agent_id": &first, "sequence": agent_sequence(home.path(), &first)},
            {"comment": "no agent id"},
            {"agent_id": &second, "sequence": agent_sequence(home.path(), &second)},
        ]}),
    );
    let expected = [fixture_label(&first), fixture_label(&second)]
        .map(|label| {
            format!(
                "agent-run: agent {label} is bound; its completion will be delivered to this chat."
            )
        })
        .join("\n");
    let reply = pull(&cli, Some("claude_uds"), &request).await.0;
    assert_eq!(assert_binding(&reply, "run.bind", "bound", 2, 0), expected);
    for id in [&first, &second] {
        let (bound, rows) = binding_state(home.path(), id, session);
        assert!(bound, "{id}");
        assert_eq!(rows, vec![("claude_uds".into(), Some("turn-batch".into()))]);
    }
    let empty = bind_request(
        "claude_uds",
        PullMode::Deliver,
        session,
        Some("turn-batch"),
        "mcp__agent_run__start_batch",
        json!({"accepted": false}),
    );
    let (reply, wire) = pull(&cli, Some("claude_uds"), &empty).await;
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Empty, "no_binding")
    );
    assert!(reply.items.is_empty() && reply.cookie == PullCookieUpdate::Keep);
    assert!(wire.get("cookie").is_none());
    broker.stop().await;
}

/// Operator mode forwards pull modes and the Bridge caveat through the broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_broker_mode_forwards_context_and_shadow_binding() {
    use std::os::unix::fs::MetadataExt;
    let home = home().await;
    let context_id = active(home.path(), Some("claude_uds"));
    let bind_id = active(home.path(), None);
    let sequence = agent_sequence(home.path(), &bind_id);
    let home_path = home.path().to_owned();
    let server = tokio::spawn(async move { agent_run::transport::socket::serve(&home_path).await });
    let socket = home.path().join("api.sock");
    let client = agent_run::transport::socket::BrokerClient::new(socket.clone());
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.call("ping", None).await.is_err() {
            assert!(!server.is_finished(), "fixture broker exited before ping");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let uid = std::fs::metadata(home.path()).unwrap().uid().to_string();
    let socket = socket.to_str().unwrap().to_owned();
    let args = ["--broker-socket", &socket, "--broker-uid", &uid];
    let context = context_request("claude_uds", "context-probe", 5);
    let reply = pull(&args, Some("claude_uds"), &context).await.0;
    assert_context(&reply, &[&context_id]);
    replaced_cookie(&reply);

    let session = "bind-probe";
    let mut bind = bind_request(
        "claude_uds",
        PullMode::Shadow,
        session,
        Some("turn-broker"),
        "mcp__agent_run__resume",
        json!({"agent_id": &bind_id, "sequence": sequence}),
    );
    let expected = format!(
        "agent-run: agent {} is bound; Bridge notifications are not configured.",
        fixture_label(&bind_id)
    );
    let shadow = pull(&args, Some("claude_uds"), &bind).await.0;
    assert_eq!(assert_binding(&shadow, "run.bind", "bound", 1, 0), expected);
    assert_eq!(
        binding_state(home.path(), &bind_id, session),
        (false, Vec::new())
    );
    bind.mode = PullMode::Deliver;
    let deliver = pull(&args, Some("claude_uds"), &bind).await.0;
    assert_eq!(
        assert_binding(&deliver, "run.bind", "bound", 1, 0),
        expected
    );
    let (bound, rows) = binding_state(home.path(), &bind_id, session);
    assert!(bound);
    assert_eq!(
        rows,
        vec![("claude_uds".into(), Some("turn-broker".into()))]
    );
    server.abort();
    let _ = server.await;
}

/// Runs one real Pull hook process without asserting its exit status.
async fn pull_output(home: &Path, request: &PullRequestV1) -> Output {
    let mut child = tokio::process::Command::new(binary())
        .env_remove("AGENT_RUN_HOME")
        .args(["--home", home.to_str().unwrap(), "hook", "bridge-pull"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut line = encode_pull_request(request).unwrap();
    line.push(b'\n');
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(&line).await.unwrap();
    drop(stdin);
    tokio::time::timeout(Duration::from_secs(4), child.wait_with_output())
        .await
        .expect("pull hook must be bounded")
        .unwrap()
}

/// Shadow, refused, deliver-context and deliver-bind pulls of one session.
fn cold_requests(session: &str) -> Vec<(PullRequestV1, PullStatus, &'static str)> {
    let receipt = json!({"agent_id":"ag-20261221-120000-aaaaaaaaaa","sequence":1});
    let mut shadow = context_request("codex_queue", session, 1);
    shadow.mode = PullMode::Shadow;
    let refused = pull_request(
        PullMode::Shadow,
        "UserPromptSubmit",
        "worker",
        "codex_queue",
        session,
        1,
        json!({"hook_event_name":"UserPromptSubmit","session_id":session}),
    );
    vec![
        (refused, PullStatus::Empty, "not_root"),
        (shadow, PullStatus::Unavailable, "context_unavailable"),
        (
            context_request("codex_queue", session, 1),
            PullStatus::Unavailable,
            "context_unavailable",
        ),
        (
            bind_request(
                "codex_queue",
                PullMode::Shadow,
                session,
                None,
                "mcp__agent_run__start",
                receipt.clone(),
            ),
            PullStatus::Ok,
            "bind_failed",
        ),
        (
            bind_request(
                "codex_queue",
                PullMode::Deliver,
                session,
                None,
                "mcp__agent_run__start",
                receipt,
            ),
            PullStatus::Ok,
            "bind_failed",
        ),
    ]
}

/// Lists every path below `root` with its byte length, sorted.
fn tree(root: &Path) -> Vec<(PathBuf, u64)> {
    let mut entries = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                pending.push(entry.path());
            }
            entries.push((entry.path(), meta.len()));
        }
    }
    entries.sort();
    entries
}

/// A cold (absent) home answers every pull, including shadow and refused
/// actors and deliver attempts, without creating the home, logs or a store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_cold_home_creates_no_artifacts() {
    let parent = tempfile::tempdir().unwrap();
    let home = parent.path().join("cold-home");
    for (index, (mut request, status, code)) in cold_requests("cold-probe").into_iter().enumerate()
    {
        request.request_id = format!("cold-{index}");
        let output = pull_output(&home, &request).await;
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let line = std::str::from_utf8(&output.stdout)
            .unwrap()
            .strip_suffix('\n')
            .expect("one reply line");
        let reply = decode_pull_reply(line.as_bytes(), &request).expect("valid reply");
        assert_eq!((reply.status, reply.diag.code.as_str()), (status, code));
        assert_eq!(reply.cookie, PullCookieUpdate::Keep);
        assert!(!home.exists(), "pull {index} created the cold home");
    }
    assert_eq!(tree(parent.path()), vec![]);
}

/// An older-schema home is refused before decoding: no reply, no migration,
/// no log file and no other new or changed file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_old_schema_refuses_without_migration_or_artifacts() {
    let home = tempfile::tempdir().unwrap();
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/baseline/db/current-v48.sqlite"),
        home.path().join("state.db"),
    )
    .unwrap();
    std::fs::write(home.path().join("config.toml"), format!(
        "schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary='/usr/bin/true'\nhome={:?}\nmodels=['fixture']\nlimits_source='none'\n", home.path().join("runtime")
    )).unwrap();
    let before = tree(home.path());
    let database = std::fs::read(home.path().join("state.db")).unwrap();
    for (index, (mut request, _, _)) in cold_requests("old-probe").into_iter().enumerate() {
        request.request_id = format!("old-{index}");
        let output = pull_output(home.path(), &request).await;
        assert_ne!(output.status.code(), Some(0));
        assert!(output.stdout.is_empty(), "no reply line for an old store");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("migration_required"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(tree(home.path()), before, "pull {index} changed the home");
        assert_eq!(
            std::fs::read(home.path().join("state.db")).unwrap(),
            database
        );
    }
    assert!(!home.path().join("logs").exists());
}

/// Cross-binary Pull context contract: the Bridge ignored test runs the tested
/// Run binary against this synthetic home and prints its pass marker only after
/// receiving the active agent ID in the first context.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BRIDGE_TEST_IT pointing at the Bridge integration test binary"]
async fn real_run_cli_context_via_pull() {
    let bridge = std::env::var_os("BRIDGE_TEST_IT")
        .map(PathBuf::from)
        .expect("BRIDGE_TEST_IT must name the Bridge integration test binary");
    assert!(bridge.is_absolute(), "BRIDGE_TEST_IT must be absolute");
    let home = home().await;
    let id = active(home.path(), Some("codex_queue"));
    let run = std::fs::canonicalize(binary()).expect("tested agent-run binary");
    let run_home = std::fs::canonicalize(home.path()).expect("synthetic Run home");
    let child = tokio::process::Command::new(&bridge)
        .args([
            "--ignored",
            "--exact",
            "native::real_run_cli_context_via_pull",
            "--nocapture",
        ])
        .env("BRIDGE_TEST_RUN", &run)
        .env("BRIDGE_TEST_RUN_HOME", &run_home)
        .env("BRIDGE_TEST_RUN_SESSION", "context-probe")
        .env("BRIDGE_TEST_RUN_AGENT", &id)
        .env("BRIDGE_TEST_RUN_HARNESS", "codex")
        .env_remove("AGENT_RUN_HOME")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn Bridge Pull context test");
    let output = tokio::time::timeout(Duration::from_secs(60), child.wait_with_output())
        .await
        .expect("Bridge Pull context test must be bounded")
        .expect("Bridge Pull context test output");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "Bridge Pull context test failed ({:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status.code()
    );
    assert!(
        stdout.contains("BRIDGE_RUN_CONTEXT_PASS"),
        "Bridge Pull context test did not print BRIDGE_RUN_CONTEXT_PASS\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
}

/// Asserts the mixed batch answer binds two distinct agents once and preserves
/// the failed sibling index.
fn assert_mixed_batch(reply: &PullReplyV1, first: &str, second: &str, failed_index: usize) {
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Ok, "bind_failed")
    );
    assert_eq!(reply.diag.counters.get("bound"), Some(&2));
    assert_eq!(reply.diag.counters.get("errors"), Some(&1));
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    assert_eq!(reply.items.len(), 2);
    let bind = reply
        .items
        .iter()
        .find(|item| item.kind.as_str() == "run.bind")
        .expect("bind item");
    let error = reply
        .items
        .iter()
        .find(|item| item.kind.as_str() == "run.bind_error")
        .expect("error item");
    let expected = [fixture_label(first), fixture_label(second)]
        .map(|label| {
            format!(
                "agent-run: agent {label} is bound; its completion will be delivered to this chat."
            )
        })
        .join("\n");
    assert_eq!(bind.text.as_str(), expected);
    assert!(
        error
            .text
            .as_str()
            .contains(&format!("batch job {failed_index}")),
        "{}",
        error.text.as_str()
    );
}

/// Exact PostToolUse tool filter accepts both Run spellings and refuses
/// near-misses; accepted tools refuse a missing selector without binding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_post_tool_use_exact_tool_filter() {
    let home = home().await;
    let cli = ["--home", home.path().to_str().unwrap()];
    #[rustfmt::skip]
    let tools = [
        ("mcp__agent-run__start", true),
        ("mcp__agent_run__start", true),
        ("mcp__agent-run__resume", true),
        ("mcp__agent_run__resume", true),
        ("mcp__agent-run__start_batch", true),
        ("mcp__agent_run__start_batch", true),
        ("mcp__agent__start", false),
        ("mcp__agent-run__start ", false),
        ("mcp__agent_run__resume2", false),
        ("mcp__agent-run__Start", false),
        (" mcp__agent-run__start", false),
        ("mcp__agent_run__start_batch_", false),
    ];
    for (tool, accepted) in tools {
        let request = bind_request(
            "codex_queue",
            PullMode::Shadow,
            "tool-filter",
            None,
            tool,
            json!({}),
        );
        let (reply, wire) = pull(&cli, Some("codex_queue"), &request).await;
        if accepted {
            let text = assert_binding(&reply, "run.bind_error", "bind_failed", 0, 1);
            assert!(text.contains("NOT confirmed"), "{tool}: {text}");
        } else {
            assert_eq!(
                (reply.status, reply.diag.code.as_str()),
                (PullStatus::Empty, "not_applicable"),
                "{tool}"
            );
            assert!(
                reply.items.is_empty() && wire.get("items").is_none(),
                "{tool}"
            );
        }
    }
}

/// Mixed batch machine receipts bind each valid sibling once, report the failed
/// index, skip an empty sibling and write nothing in shadow.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_mixed_batch_machine_receipt_binds_once_and_marks_failed_index() {
    let home = home().await;
    let first = active(home.path(), None);
    let second = active(home.path(), None);
    let broker = test_broker::TestBroker::start(home.path()).await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let session = "batch-machine";
    let receipt = json!({"jobs": [
        {"agent_id": &first, "sequence": agent_sequence(home.path(), &first)},
        {"agent_id": &first, "sequence": agent_sequence(home.path(), &first)},
        {},
        {"agent_id": "not-an-agent", "sequence": 1},
        {"agent_id": &second, "sequence": agent_sequence(home.path(), &second)},
    ]});
    let request = |mode| {
        bind_request(
            "codex_queue",
            mode,
            session,
            None,
            "mcp__agent-run__start_batch",
            receipt.clone(),
        )
    };
    let shadow = pull(&cli, Some("codex_queue"), &request(PullMode::Shadow))
        .await
        .0;
    assert_mixed_batch(&shadow, &first, &second, 3);
    assert_eq!(
        binding_state(home.path(), &first, session),
        (false, Vec::new())
    );
    assert_eq!(
        binding_state(home.path(), &second, session),
        (false, Vec::new())
    );

    let deliver = pull(&cli, Some("codex_queue"), &request(PullMode::Deliver))
        .await
        .0;
    assert_mixed_batch(&deliver, &first, &second, 3);
    let (first_bound, first_rows) = binding_state(home.path(), &first, session);
    let (second_bound, second_rows) = binding_state(home.path(), &second, session);
    assert!(first_bound && second_bound);
    assert_eq!(first_rows, vec![("codex_queue".into(), None)]);
    assert_eq!(second_rows, first_rows);
    broker.stop().await;
}

/// Missing or conflicting single machine selectors refuse without binding, and
/// a shadow restart records no recipient.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_machine_receipt_refusals_and_shadow_restart() {
    let home = home().await;
    let id = active(home.path(), None);
    let sequence = agent_sequence(home.path(), &id);
    let cli = ["--home", home.path().to_str().unwrap()];
    let session = "machine-refuse";
    let request = |tool_name: &str, response: Value| {
        bind_request(
            "codex_queue",
            PullMode::Shadow,
            session,
            None,
            tool_name,
            response,
        )
    };
    for (label, request) in [
        (
            "restart without id",
            request("mcp__agent_run__resume", json!({"accepted": false})),
        ),
        (
            "conflicting receipts",
            request(
                "mcp__agent_run__resume",
                json!({
                    "agent_id": &id,
                    "sequence": sequence,
                    "agent": {"agent_id": "ag-20200101-000000-0000000001", "sequence": 1},
                }),
            ),
        ),
        (
            "conflicting restart ids",
            request(
                "mcp__agent-run__start",
                json!({
                    "accepted": false,
                    "agent_run_restart_id": 7,
                    "delivery": {"accepted": false, "agent_run_restart_id": 8},
                }),
            ),
        ),
        (
            "uncertain batch receipt",
            request(
                "mcp__agent_run__start_batch",
                json!({"structuredContent": {"code": "BatchOutcomeUnknown"}}),
            ),
        ),
    ] {
        let (reply, _) = pull(&cli, Some("codex_queue"), &request).await;
        let text = assert_binding(&reply, "run.bind_error", "bind_failed", 0, 1);
        assert!(text.contains("NOT confirmed"), "{label}: {text}");
    }
    assert_eq!(
        binding_state(home.path(), &id, session),
        (false, Vec::new())
    );

    let restart = bind_request(
        "codex_queue",
        PullMode::Shadow,
        "restart-shadow",
        None,
        "mcp__agent-run__start",
        json!({"accepted": false, "agent_run_restart_id": 7}),
    );
    let reply = pull(&cli, Some("codex_queue"), &restart).await.0;
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Ok, "restart_recorded")
    );
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    assert_eq!(
        pull_item(&reply),
        (
            "run.restart",
            "agent-run: restart wait recorded; retry after the restart notice."
        )
    );
    let store = agent_run_store::Store::open(home.path()).unwrap();
    let recipients: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM service_restart_recipients",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recipients, 0, "shadow restart recorded a recipient");
}

/// Cross-binary Pull bind contract: the Bridge ignored test rejects missing and
/// uncertain receipts, then binds this unbound agent through an exact
/// `mcp__agent-run__start` structuredContent receipt and prints its pass marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BRIDGE_TEST_IT pointing at the Bridge integration test binary"]
async fn real_run_bind_via_pull() {
    let bridge = std::env::var_os("BRIDGE_TEST_IT")
        .map(PathBuf::from)
        .expect("BRIDGE_TEST_IT must name the Bridge integration test binary");
    assert!(bridge.is_absolute(), "BRIDGE_TEST_IT must be absolute");
    let home = home().await;
    let id = active(home.path(), None);
    let uncertain = active(home.path(), None);
    assert_ne!(id, uncertain, "fixture agents must be distinct");
    let broker = test_broker::TestBroker::start(home.path()).await;
    let sequence = agent_sequence(home.path(), &id);
    assert!(sequence > 0, "synthetic agent sequence must be positive");
    let run = std::fs::canonicalize(binary()).expect("tested agent-run binary");
    let run_home = std::fs::canonicalize(home.path()).expect("synthetic Run home");
    let child = tokio::process::Command::new(&bridge)
        .args([
            "--ignored",
            "--exact",
            "native::real_run_bind_via_pull",
            "--nocapture",
        ])
        .env("BRIDGE_TEST_RUN", &run)
        .env("BRIDGE_TEST_RUN_HOME", &run_home)
        .env("BRIDGE_TEST_RUN_SESSION", "context-probe")
        .env("BRIDGE_TEST_RUN_AGENT", &id)
        .env("BRIDGE_TEST_RUN_UNCERTAIN_AGENT", &uncertain)
        .env("BRIDGE_TEST_RUN_HARNESS", "codex")
        .env("BRIDGE_TEST_RUN_SEQUENCE", sequence.to_string())
        .env_remove("AGENT_RUN_HOME")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn Bridge Pull bind test");
    let output = tokio::time::timeout(Duration::from_secs(60), child.wait_with_output())
        .await
        .expect("Bridge Pull bind test must be bounded")
        .expect("Bridge Pull bind test output");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "Bridge Pull bind test failed ({:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status.code()
    );
    assert!(
        stdout.contains("BRIDGE_RUN_BIND_PASS"),
        "Bridge Pull bind test did not print BRIDGE_RUN_BIND_PASS\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );

    let (bound, sessions) = binding_state(home.path(), &id, "context-probe");
    assert!(bound, "expected persisted binding to the host session");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].0, "codex_queue");
    let store = agent_run_store::Store::open(home.path()).unwrap();
    let session_id: String = store
        .conn
        .query_row(
            "SELECT id FROM orchestrator_sessions WHERE external_session_id='context-probe'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let agent_session: Option<String> = store
        .conn
        .query_row(
            "SELECT orchestrator_session_id FROM agents WHERE id=?",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(agent_session.as_deref(), Some(session_id.as_str()));
    let uncertain_session: Option<String> = store
        .conn
        .query_row(
            "SELECT orchestrator_session_id FROM agents WHERE id=?",
            [&uncertain],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        uncertain_session.is_none(),
        "uncertain receipt must not bind its agent"
    );
    assert!(
        !binding_state(home.path(), &uncertain, "context-probe").0,
        "uncertain agent must remain unbound"
    );
    let total_sessions: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM orchestrator_sessions", [], |row| {
            row.get(0)
        })
        .unwrap();
    let deliveries: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM deliveries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(total_sessions, 1, "binding must create one session effect");
    assert_eq!(deliveries, 0, "running binding must not create a delivery");
    broker.stop().await;
}

#[path = "context_hook_process/pull_beside_direct.rs"]
mod beside;
