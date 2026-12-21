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

/// One canonical Pull v1 address and harness for a supported host transport.
fn pull_target(transport: &str, session: &str) -> (String, &'static str) {
    match transport {
        "codex_queue" => (format!("local/codex/codex-main/{session}"), "codex"),
        "claude_uds" => (
            format!("local/claude-code/claude-main/{session}"),
            "claude-code",
        ),
        other => panic!("unsupported synthetic transport {other}"),
    }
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
    let (address, harness) = pull_target(transport, session);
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
            address,
            harness: harness.into(),
            role: role.into(),
            context_gen,
        },
        last_delivered: None,
        native: native.as_object().expect("native object").clone(),
    }
}

/// Builds a valid UserPromptSubmit request for one synthetic session.
fn pull_context_request(
    transport: &str,
    mode: PullMode,
    session: &str,
    context_gen: u64,
) -> PullRequestV1 {
    pull_request(
        mode,
        "UserPromptSubmit",
        "root",
        transport,
        session,
        context_gen,
        json!({"hook_event_name": "UserPromptSubmit", "session_id": session}),
    )
}

/// Builds a valid PostToolUse request with one safe tool selector and response.
fn pull_bind_request(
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

/// Runs one real Pull hook process with a validated request line and closed stdin.
async fn pull_output(args: &[&str], transport: Option<&str>, request: &PullRequestV1) -> Output {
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
    tokio::time::timeout(Duration::from_secs(4), child.wait_with_output())
        .await
        .expect("pull hook must be bounded")
        .unwrap()
}

/// Asserts one successful reply line and returns both typed and raw decoded forms.
fn pull_reply(output: &Output, request: &PullRequestV1) -> (PullReplyV1, Value) {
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

/// Asserts the documented Run context cookie format for one context generation.
fn assert_context_cookie(cookie: &str, context_gen: u64) {
    let prefix = format!("run.context.v1:{context_gen}:");
    let key = cookie
        .strip_prefix(&prefix)
        .unwrap_or_else(|| panic!("context cookie prefix: {cookie}"));
    assert_eq!(key.len(), 32, "{cookie}");
    assert!(
        key.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{cookie}"
    );
}

/// Extracts one replaced cookie string from a typed reply.
fn replaced_cookie(reply: &PullReplyV1) -> String {
    let PullCookieUpdate::Replace(cookie) = &reply.cookie else {
        panic!("expected replaced cookie, got {:?}", reply.cookie);
    };
    cookie.as_str().to_owned()
}

/// Reads one execution's persisted sequence receipt for exact binding.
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
fn binding_state(
    home: &Path,
    agent: &str,
    external_session_id: &str,
) -> (Option<String>, Vec<(String, Option<String>)>) {
    let store = agent_run_store::Store::open(home).unwrap();
    let bound: Option<String> = store
        .conn
        .query_row(
            "SELECT orchestrator_session_id FROM agents WHERE id=?",
            [agent],
            |row| row.get(0),
        )
        .unwrap();
    let mut statement = store
        .conn
        .prepare(
            "SELECT transport, external_turn_id FROM orchestrator_sessions \
             WHERE external_session_id=? ORDER BY created_at",
        )
        .unwrap();
    let rows = statement
        .query_map([external_session_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<Vec<(String, Option<String>)>, _>>()
        .unwrap();
    (bound, rows)
}

/// Expected generated agent label for a fixture admitted by [`active`].
fn fixture_label(agent: &str) -> String {
    agent_run_domain::agent_label(&agent_run_domain::display(None, agent), "review", agent)
}

/// Request checks follow transport, role, event, native, session and tool order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_request_checks_follow_documented_order() {
    let home = home().await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let session = "context-probe";
    let context = json!({"hook_event_name": "UserPromptSubmit", "session_id": session});
    let post = |tool: Value, response: Option<Value>| {
        let mut native = json!({
            "hook_event_name": "PostToolUse",
            "session_id": session,
            "tool_name": tool,
        });
        if let Some(response) = response {
            native["tool_response"] = response;
        }
        native
    };
    let request = |actor_transport: &str, event: &str, role: &str, native: Value| {
        pull_request(
            PullMode::Deliver,
            event,
            role,
            actor_transport,
            session,
            1,
            native,
        )
    };
    let cases = [
        (
            "codex_queue",
            request("claude_uds", "UserPromptSubmit", "root", context.clone()),
            PullStatus::Unavailable,
            "harness_mismatch",
        ),
        (
            "claude_uds",
            request("codex_queue", "UserPromptSubmit", "root", context.clone()),
            PullStatus::Unavailable,
            "harness_mismatch",
        ),
        (
            "codex_queue",
            request("codex_queue", "UserPromptSubmit", "worker", context.clone()),
            PullStatus::Empty,
            "not_root",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "SessionStart",
                "root",
                json!({"hook_event_name": "SessionStart", "session_id": session}),
            ),
            PullStatus::Empty,
            "unsupported_event",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "UserPromptSubmit",
                "root",
                json!({"hook_event_name": "PostToolUse", "session_id": session}),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "UserPromptSubmit",
                "root",
                json!({"hook_event_name": "UserPromptSubmit"}),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "UserPromptSubmit",
                "root",
                json!({"hook_event_name": "UserPromptSubmit", "session_id": "  "}),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "UserPromptSubmit",
                "root",
                json!({"hook_event_name": "UserPromptSubmit", "session_id": 5}),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "UserPromptSubmit",
                "root",
                json!({"hook_event_name": "UserPromptSubmit", "session_id": "other-session"}),
            ),
            PullStatus::Unavailable,
            "session_mismatch",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "UserPromptSubmit",
                "root",
                json!({"hook_event_name": "UserPromptSubmit", "session_id": session, "turn_id": 7}),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "PostToolUse",
                "root",
                json!({"hook_event_name": "PostToolUse", "session_id": session, "tool_response": {}}),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "PostToolUse",
                "root",
                post(json!(5), Some(json!({}))),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "PostToolUse",
                "root",
                post(json!("mcp__agent-run__bind"), Some(json!({}))),
            ),
            PullStatus::Empty,
            "not_applicable",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "PostToolUse",
                "root",
                post(json!("mcp__agent-run__start"), None),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
        (
            "codex_queue",
            request(
                "codex_queue",
                "PostToolUse",
                "root",
                json!({"hook_event_name": "PostToolUse", "session_id": session, "tool_name": "mcp__agent-run__start"}),
            ),
            PullStatus::Unavailable,
            "invalid_native",
        ),
    ];
    for (index, (transport, original, status, code)) in cases.into_iter().enumerate() {
        let mut request = original;
        request.request_id = format!("pull-check-{index}");
        let (reply, wire) = pull_reply(
            &pull_output(&cli, Some(transport), &request).await,
            &request,
        );
        assert_eq!(reply.status, status, "{code}");
        assert_eq!(reply.diag.code, code, "{code}");
        assert!(reply.items.is_empty(), "{code}");
        assert!(wire.get("items").is_none(), "{code}");
        if status == PullStatus::Unavailable {
            assert_eq!(reply.cookie, PullCookieUpdate::Keep, "{code}");
            assert!(wire.get("cookie").is_none(), "{code}");
        }
    }
}

/// Active context is shadow-safe, changed-only across generations and cookie-aware.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_context_reports_changed_only_cookie_and_clear_status() {
    for transport in ["codex_queue", "claude_uds"] {
        let home = home().await;
        let id = active(home.path(), Some(transport));
        let session = "context-probe";
        let cli = ["--home", home.path().to_str().unwrap()];
        let flag = (transport != "codex_queue").then_some(transport);
        let mut request = pull_context_request(transport, PullMode::Shadow, session, 7);

        let shadow = pull_reply(&pull_output(&cli, flag, &request).await, &request).0;
        assert_eq!(shadow.status, PullStatus::Ok);
        let (kind, text) = pull_item(&shadow);
        assert_eq!(kind, "run.context");
        assert!(text.starts_with("Active agents (1)"), "{text}");
        assert!(text.contains(&id), "{text}");
        assert!(text.chars().count() <= 2500, "{text}");
        assert_eq!(shadow.diag.code, "ok");
        let cookie = replaced_cookie(&shadow);
        assert_context_cookie(&cookie, 7);

        request.mode = PullMode::Deliver;
        let deliver = pull_reply(&pull_output(&cli, flag, &request).await, &request).0;
        assert_eq!(deliver.status, PullStatus::Ok);
        assert_eq!(deliver.diag.code, "ok");
        assert_eq!(replaced_cookie(&deliver), cookie);
        let (kind, text) = pull_item(&deliver);
        assert_eq!(kind, "run.context");
        assert!(text.starts_with("Active agents (1)"), "{text}");
        assert!(text.contains(&id), "{text}");

        let mut repeat = request.clone();
        repeat.last_delivered = Some(PullLastDelivered {
            cookie: Some(PullCookie::new(cookie.clone()).unwrap()),
            same_context: true,
        });
        let (reply, wire) = pull_reply(&pull_output(&cli, flag, &repeat).await, &repeat);
        assert_eq!(reply.status, PullStatus::Empty);
        assert_eq!(reply.diag.code, "unchanged");
        assert!(reply.items.is_empty());
        assert_eq!(reply.cookie, PullCookieUpdate::Keep);
        assert!(wire.get("cookie").is_none());

        let mut stale = repeat.clone();
        stale.last_delivered.as_mut().unwrap().same_context = false;
        let reply = pull_reply(&pull_output(&cli, flag, &stale).await, &stale).0;
        assert_eq!(reply.status, PullStatus::Ok);
        assert_eq!(reply.diag.code, "ok");
        let (kind, text) = pull_item(&reply);
        assert_eq!(kind, "run.context");
        assert!(text.starts_with("Active agents (1)"), "{text}");
        assert!(text.contains(&id), "{text}");
        assert_context_cookie(&replaced_cookie(&reply), 7);

        let mut next_gen = request.clone();
        next_gen.actor.context_gen = 8;
        next_gen.last_delivered = Some(PullLastDelivered {
            cookie: Some(PullCookie::new(cookie).unwrap()),
            same_context: true,
        });
        let reply = pull_reply(&pull_output(&cli, flag, &next_gen).await, &next_gen).0;
        assert_eq!(reply.status, PullStatus::Ok);
        assert_app_context(&reply, &id);
        let next_cookie = replaced_cookie(&reply);
        assert_context_cookie(&next_cookie, 8);
        assert_ne!(next_cookie, replaced_cookie(&shadow));

        let second = active(home.path(), Some(transport));
        next_gen.last_delivered = Some(PullLastDelivered {
            cookie: Some(PullCookie::new(next_cookie.clone()).unwrap()),
            same_context: true,
        });
        let reply = pull_reply(&pull_output(&cli, flag, &next_gen).await, &next_gen).0;
        assert_eq!(reply.status, PullStatus::Ok);
        let (kind, text) = pull_item(&reply);
        assert_eq!(kind, "run.context");
        assert!(text.starts_with("Active agents (2)"), "{text}");
        assert!(text.contains(&id) && text.contains(&second), "{text}");
        let changed_cookie = replaced_cookie(&reply);
        assert_context_cookie(&changed_cookie, 8);
        assert_ne!(changed_cookie, next_cookie);

        let mut tiny = request;
        tiny.max_bytes = 1;
        let (reply, wire) = pull_reply(&pull_output(&cli, flag, &tiny).await, &tiny);
        assert_eq!(reply.status, PullStatus::Unavailable);
        assert_eq!(reply.diag.code, "too_large");
        assert_eq!(reply.cookie, PullCookieUpdate::Keep);
        assert!(wire.get("cookie").is_none());
    }

    let home = home().await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let mut empty = pull_context_request("codex_queue", PullMode::Deliver, "empty-probe", 2);
    let (reply, wire) = pull_reply(&pull_output(&cli, None, &empty).await, &empty);
    assert_eq!(reply.status, PullStatus::Empty);
    assert_eq!(reply.diag.code, "no_context");
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    assert!(wire.get("cookie").is_none());
    empty.last_delivered = Some(PullLastDelivered {
        cookie: Some(PullCookie::new("stale-context-cookie").unwrap()),
        same_context: true,
    });
    let (reply, wire) = pull_reply(&pull_output(&cli, None, &empty).await, &empty);
    assert_eq!(reply.status, PullStatus::Empty);
    assert_eq!(reply.diag.code, "no_context");
    assert_eq!(reply.cookie, PullCookieUpdate::Clear);
    assert_eq!(wire.get("cookie"), Some(&Value::Null));
}

/// Asserts one active-context item containing the expected agent.
fn assert_app_context(reply: &PullReplyV1, agent: &str) {
    assert_eq!(reply.diag.code, "ok");
    let (kind, text) = pull_item(reply);
    assert_eq!(kind, "run.context");
    assert!(text.starts_with("Active agents (1)"), "{text}");
    assert!(text.contains(agent), "{text}");
}

/// Shadow bind resolves the exact sequence read-only before deliver mutates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_cli_shadow_then_deliver_bind_preserves_exact_sequence() {
    let home = home().await;
    let id = active(home.path(), None);
    let sequence = agent_sequence(home.path(), &id);
    assert!(sequence > 0);
    let broker = test_broker::TestBroker::start(home.path()).await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let session = "bind-probe";
    let expected = format!(
        "agent-run: agent {} is bound; its completion will be delivered to this chat.",
        fixture_label(&id)
    );
    let receipt = |sequence: u64| json!({"agent_id": id, "sequence": sequence});

    let wrong = pull_bind_request(
        "codex_queue",
        PullMode::Shadow,
        session,
        Some("turn-exact"),
        "mcp__agent-run__start",
        receipt(sequence + 1),
    );
    let reply = pull_reply(
        &pull_output(&cli, Some("codex_queue"), &wrong).await,
        &wrong,
    )
    .0;
    assert_eq!(reply.status, PullStatus::Ok);
    let (kind, text) = pull_item(&reply);
    assert_eq!(kind, "run.bind_error");
    assert!(text.contains("NOT confirmed"), "{text}");
    assert_eq!(reply.diag.code, "bind_failed");
    assert_eq!(reply.diag.counters.get("errors"), Some(&1));
    assert_eq!(reply.diag.counters.get("bound"), Some(&0));
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    assert_eq!(binding_state(home.path(), &id, session), (None, Vec::new()));

    let valid = pull_bind_request(
        "codex_queue",
        PullMode::Shadow,
        session,
        Some("turn-exact"),
        "mcp__agent-run__start",
        receipt(sequence),
    );
    let shadow = pull_reply(
        &pull_output(&cli, Some("codex_queue"), &valid).await,
        &valid,
    )
    .0;
    assert_eq!(shadow.status, PullStatus::Ok);
    let (kind, text) = pull_item(&shadow);
    assert_eq!(kind, "run.bind");
    assert_eq!(text, expected);
    assert_eq!(shadow.diag.code, "bound");
    assert_eq!(shadow.diag.counters.get("bound"), Some(&1));
    assert_eq!(shadow.diag.counters.get("errors"), Some(&0));
    assert_eq!(shadow.cookie, PullCookieUpdate::Keep);
    assert_eq!(binding_state(home.path(), &id, session), (None, Vec::new()));

    let mut deliver_request = valid;
    deliver_request.mode = PullMode::Deliver;
    let deliver = pull_reply(
        &pull_output(&cli, Some("codex_queue"), &deliver_request).await,
        &deliver_request,
    )
    .0;
    assert_eq!(deliver.status, PullStatus::Ok);
    let (kind, text) = pull_item(&deliver);
    assert_eq!(kind, "run.bind");
    assert_eq!(text, expected);
    assert_eq!(deliver.diag.code, "bound");
    assert_eq!(deliver.diag.counters.get("bound"), Some(&1));
    assert_eq!(deliver.diag.counters.get("errors"), Some(&0));
    let (bound, rows) = binding_state(home.path(), &id, session);
    assert!(bound.is_some());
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
    let first_sequence = agent_sequence(home.path(), &first);
    let second_sequence = agent_sequence(home.path(), &second);
    let broker = test_broker::TestBroker::start(home.path()).await;
    let cli = ["--home", home.path().to_str().unwrap()];
    let session = "batch-probe";
    let jobs = json!({
        "jobs": [
            {"agent_id": first, "sequence": first_sequence},
            {"comment": "no agent id"},
            {"agent_id": second, "sequence": second_sequence},
        ]
    });
    let request = pull_bind_request(
        "claude_uds",
        PullMode::Deliver,
        session,
        Some("turn-batch"),
        "mcp__agent_run__start_batch",
        jobs,
    );
    let reply = pull_reply(
        &pull_output(&cli, Some("claude_uds"), &request).await,
        &request,
    )
    .0;
    assert_eq!(reply.status, PullStatus::Ok);
    let (kind, text) = pull_item(&reply);
    assert_eq!(kind, "run.bind");
    let expected = [
        format!(
            "agent-run: agent {} is bound; its completion will be delivered to this chat.",
            fixture_label(&first)
        ),
        format!(
            "agent-run: agent {} is bound; its completion will be delivered to this chat.",
            fixture_label(&second)
        ),
    ]
    .join("\n");
    assert_eq!(text, expected);
    assert_eq!(reply.diag.code, "bound");
    assert_eq!(reply.diag.counters.get("bound"), Some(&2));
    assert_eq!(reply.diag.counters.get("errors"), Some(&0));
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    for id in [&first, &second] {
        let (bound, rows) = binding_state(home.path(), id, session);
        assert!(bound.is_some(), "{id}");
        assert_eq!(rows, vec![("claude_uds".into(), Some("turn-batch".into()))]);
    }

    let empty = pull_bind_request(
        "claude_uds",
        PullMode::Deliver,
        session,
        Some("turn-batch"),
        "mcp__agent-run__start_batch",
        json!({"accepted": false}),
    );
    let (reply, wire) = pull_reply(&pull_output(&cli, Some("claude_uds"), &empty).await, &empty);
    assert_eq!(reply.status, PullStatus::Empty);
    assert_eq!(reply.diag.code, "no_binding");
    assert!(reply.items.is_empty());
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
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
    let context = pull_context_request("claude_uds", PullMode::Deliver, "context-probe", 5);
    let reply = pull_reply(
        &pull_output(&args, Some("claude_uds"), &context).await,
        &context,
    )
    .0;
    assert_eq!(reply.status, PullStatus::Ok);
    let (kind, text) = pull_item(&reply);
    assert_eq!(kind, "run.context");
    assert!(text.starts_with("Active agents (1)"), "{text}");
    assert!(text.contains(&context_id), "{text}");
    assert_eq!(reply.diag.code, "ok");
    assert_context_cookie(&replaced_cookie(&reply), 5);

    let session = "bind-probe";
    let mut bind = pull_bind_request(
        "claude_uds",
        PullMode::Shadow,
        session,
        Some("turn-broker"),
        "mcp__agent_run__resume",
        json!({"agent_id": bind_id, "sequence": sequence}),
    );
    let expected = format!(
        "agent-run: agent {} is bound; Bridge notifications are not configured.",
        fixture_label(&bind_id)
    );
    let shadow = pull_reply(&pull_output(&args, Some("claude_uds"), &bind).await, &bind).0;
    assert_eq!(shadow.status, PullStatus::Ok);
    let (kind, text) = pull_item(&shadow);
    assert_eq!(kind, "run.bind");
    assert_eq!(text, expected);
    assert_eq!(shadow.diag.code, "bound");
    assert_eq!(shadow.diag.counters.get("bound"), Some(&1));
    assert_eq!(shadow.diag.counters.get("errors"), Some(&0));
    assert_eq!(shadow.cookie, PullCookieUpdate::Keep);
    assert_eq!(
        binding_state(home.path(), &bind_id, session),
        (None, Vec::new())
    );

    bind.mode = PullMode::Deliver;
    let deliver = pull_reply(&pull_output(&args, Some("claude_uds"), &bind).await, &bind).0;
    assert_eq!(deliver.status, PullStatus::Ok);
    let (kind, text) = pull_item(&deliver);
    assert_eq!(kind, "run.bind");
    assert_eq!(text, expected);
    assert_eq!(deliver.diag.code, "bound");
    let (bound, rows) = binding_state(home.path(), &bind_id, session);
    assert!(bound.is_some());
    assert_eq!(
        rows,
        vec![("claude_uds".into(), Some("turn-broker".into()))]
    );
    server.abort();
    let _ = server.await;
}
