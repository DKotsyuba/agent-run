//! CLI-surface hook parser coverage using only temporary homes and fake payloads.
use crate::test_broker;

use agent_run::{
    cli::{Bind, Cli, Command, Context, Hook, HookBind, HookTransport},
    config::Config,
    domain::StartRequest,
};
use bridge_sdk::pull::{
    PullCookieUpdate, PullReplyV1, PullStatus, decode_pull_reply, decode_pull_request,
    encode_pull_request,
};
use clap::Parser;
use serde_json::{Value, json};
use std::{
    io::Write,
    path::Path,
    process::{Command as ProcessCommand, Output, Stdio},
};
use tempfile::tempdir;

/// Creates a complete fake host home with one admitted durable agent.
fn fake_agent_home() -> (tempfile::TempDir, String) {
    let home = tempdir().expect("temporary home");
    let binary = if Path::new("/usr/bin/true").is_file() {
        "/usr/bin/true"
    } else {
        "/bin/true"
    };
    std::fs::write(home.path().join("config.toml"), format!("schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary={}\nhome={}\nmodels=['fixture']\nlimits_source='none'\n", toml::Value::String(binary.into()), toml::Value::String(home.path().join("runtimes/mock").to_string_lossy().into_owned()))).expect("fake config");
    agent_run_store::fixture::initialize(home.path()).expect("fake state");
    let config = Config::load(home.path()).expect("fake config loads");
    let request: StartRequest = serde_json::from_value(json!({"runtime":"mock","model":"fixture","profile":"review","task":"fake task","workdir":home.path()})).expect("fake request");
    let (id, _) = agent_run_store::fixture::open(home.path())
        .expect("store")
        .admit(&request, &config, &json!({}), None)
        .expect("fake admission");
    (home, id.to_string())
}

/// Runs one real CLI hook subprocess with only a fake JSON stdin envelope.
fn hook(home: &Path, command: &str, payload: Value) -> Value {
    let mut child = ProcessCommand::new(env!("CARGO_BIN_EXE_agent-run"))
        .args([
            "--home",
            home.to_str().expect("UTF-8 temp path"),
            "hook",
            command,
            "--transport",
            "codex_queue",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("hook subprocess");
    child
        .stdin
        .take()
        .expect("hook stdin")
        .write_all(payload.to_string().as_bytes())
        .expect("hook payload");
    let output = child.wait_with_output().expect("hook output");
    assert!(
        output.status.success(),
        "hook failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("hook JSON")
}

/// Mirrors Python `test_bind_hook.py::test_every_hook_failure_is_loud_and_reports_the_unconfirmed_notification`.
#[test]
fn python_bind_hook_cli_accepts_the_documented_session_shape() {
    let home = tempdir().expect("temporary home");
    let parsed = Cli::try_parse_from([
        "agent-run",
        "--home",
        home.path().to_str().expect("UTF-8 temp path"),
        "bind",
        "ag-20260916-120000-0123456789",
        "--session-transport",
        "codex_queue",
        "--session-id",
        "session-1",
        "--session-turn-id",
        "turn-1",
    ])
    .expect("Python-compatible bind parser");
    match parsed.command {
        Command::Bind(Bind {
            session_transport,
            session_id,
            session_turn_id,
            ..
        }) => {
            assert_eq!(session_transport, "codex_queue");
            assert_eq!(session_id, "session-1");
            assert_eq!(session_turn_id.as_deref(), Some("turn-1"));
        }
        command => panic!("unexpected command: {command:?}"),
    }
}

/// Mirrors Python `test_context_hook.py::test_configured_budget_below_hard_limit_is_respected`.
#[test]
fn python_context_cli_and_hook_parser_accept_only_host_transports() {
    let home = tempdir().expect("temporary home");
    let context = Cli::try_parse_from([
        "agent-run",
        "--home",
        home.path().to_str().expect("UTF-8 temp path"),
        "context",
        "--session-transport",
        "claude_uds",
        "--session-id",
        "session-1",
    ])
    .expect("Python-compatible context parser");
    assert!(matches!(context.command, Command::Context(Context { .. })));
    let hook = Cli::try_parse_from(["agent-run", "hook", "bind", "--transport", "codex_queue"])
        .expect("Python-compatible hook parser");
    assert!(
        matches!(hook.command, Command::Hook { command: Hook::Bind(HookBind { transport: HookTransport { transport }, .. }) } if transport == "codex_queue")
    );
    assert!(Cli::try_parse_from(["agent-run", "hook", "context", "--transport", "other"]).is_err());
}

/// Mirrors Python `test_bind_hook.py::test_binding_is_immutable_empty_then_same_target_but_never_another`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_hook_bind_reads_raw_json_stdin_and_is_idempotent() {
    let (home, agent_id) = fake_agent_home();
    let _broker = test_broker::broker_for(home.path()).await;
    let payload = json!({"session_id":"session-1","hook_event_name":"PostToolUse","tool_response":{"agent_id":agent_id}});
    let first = hook(home.path(), "bind", payload.clone());
    let second = hook(home.path(), "bind", payload);
    assert_eq!(first["hookSpecificOutput"]["hookEventName"], "PostToolUse");
    assert_eq!(first, second);
    assert!(
        first["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .expect("message")
            .contains("is bound")
    );
}

/// Mirrors Python `test_context_hook.py::test_first_prompt_creates_receipt_dedups_and_reuses_later_binding`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_hook_context_injects_once_then_returns_an_empty_object() {
    let (home, agent_id) = fake_agent_home();
    let _broker = test_broker::broker_for(home.path()).await;
    // Run context carries only the session's active agents, so bind one first.
    hook(
        home.path(),
        "bind",
        json!({"session_id":"session-1","hook_event_name":"PostToolUse","tool_response":{"agent_id":agent_id}}),
    );
    let payload = json!({"session_id":"session-1","hook_event_name":"UserPromptSubmit"});
    let first = hook(home.path(), "context", payload.clone());
    let second = hook(home.path(), "context", payload);
    assert_eq!(
        first["hookSpecificOutput"]["hookEventName"],
        "UserPromptSubmit"
    );
    assert!(
        first["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .expect("context")
            .starts_with("Active agents (1)")
    );
    assert_eq!(second, json!({}));
}

/// Pull hooks accept only Codex and Claude transports and refuse opencode strictly.
#[test]
fn pull_hook_cli_refuses_unsupported_transport() {
    let output = ProcessCommand::new(env!("CARGO_BIN_EXE_agent-run"))
        .args(["hook", "bridge-pull", "--transport", "opencode"])
        .stdin(Stdio::null())
        .output()
        .expect("pull hook CLI parser");
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).expect("strict CLI error JSON");
    assert_eq!(error["error"]["type"], "ValidationError");
    let message = error["error"]["message"].as_str().expect("error message");
    assert!(message.contains("opencode"), "{message}");
    assert!(
        message.contains("codex_queue") && message.contains("claude_uds"),
        "{message}"
    );
}

/// Admits one more durable fixture agent into an existing synthetic home.
fn admit_agent(home: &Path, task: &str) -> String {
    let config = Config::load(home).expect("fake config loads");
    let request: StartRequest = serde_json::from_value(
        json!({"runtime":"mock","model":"fixture","profile":"review","task":task,"workdir":home}),
    )
    .expect("fake request");
    let (id, _) = agent_run_store::fixture::open(home)
        .expect("store")
        .admit(&request, &config, &json!({}), None)
        .expect("fake admission");
    id.to_string()
}

/// Finishes one fixture execution as failed so binding owns a completion notice.
fn finish_agent(home: &Path, agent_id: &str) {
    let id: agent_run::domain::AgentId = agent_id.parse().expect("agent id");
    let mut store = agent_run_store::fixture::open(home).expect("store");
    store.running(&id, 4242).expect("running");
    store
        .finish(
            &id,
            &agent_run::domain::Outcome::failure("synthetic_cli_fixture"),
            None,
            None,
        )
        .expect("finish");
}

/// Runs one real hook CLI invocation with extra flags and captured streams.
fn hook_output(home: &Path, args: &[&str], payload: &Value) -> Output {
    let mut child = ProcessCommand::new(env!("CARGO_BIN_EXE_agent-run"))
        .args(["--home", home.to_str().expect("UTF-8 temp path"), "hook"])
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("hook subprocess");
    child
        .stdin
        .take()
        .expect("hook stdin")
        .write_all(payload.to_string().as_bytes())
        .expect("hook payload");
    child.wait_with_output().expect("hook output")
}

/// A quiet failure the log drops, by level or by an unusable log directory,
/// reaches stderr and still leaves the host `{}` and exit 0.
#[test]
fn quiet_bind_failure_the_log_drops_reaches_stderr() {
    for (level, blocked) in [("ERROR", false), ("DEBUG", true)] {
        let (home, _) = fake_agent_home();
        if blocked {
            let logs = home.path().join("logs");
            let _ = std::fs::remove_dir_all(&logs);
            std::fs::write(&logs, "not a directory").expect("block logs");
        }
        let mut child = ProcessCommand::new(env!("CARGO_BIN_EXE_agent-run"))
            .args(["--home", home.path().to_str().expect("UTF-8 temp path")])
            .args(["hook", "bind", "--quiet", "--transport", "codex_queue"])
            .env("AGENT_RUN_LOG_LEVEL", level)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("hook subprocess");
        // No broker runs, so recording the restart wait fails.
        let payload = json!({"hook_event_name":"PostToolUse","session_id":"dropped","tool_response":{"accepted":false,"agent_run_restart_id":7}});
        child
            .stdin
            .take()
            .expect("hook stdin")
            .write_all(payload.to_string().as_bytes())
            .expect("hook payload");
        let output = child.wait_with_output().expect("hook output");
        assert_eq!(output.status.code(), Some(0), "{level}");
        assert_eq!(output.stdout.as_slice(), b"{}\n", "{level}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.matches("hook_bind_failed ").count(), 1, "{stderr}");
        if !blocked {
            assert!(logged_bind_failures(home.path()).is_empty());
        }
    }
}

/// Asserts one quiet hook gave the host session nothing: exit 0, an empty JSON
/// object and no stderr, whether or not the binding succeeded.
fn assert_quiet_ok(output: &Output) {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout.as_slice(), b"{}\n");
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The failed quiet bindings recorded in the CLI log, oldest first.
fn logged_bind_failures(home: &Path) -> Vec<Value> {
    let mut files: Vec<_> = std::fs::read_dir(home.join("logs"))
        .into_iter()
        .flatten()
        .map(|entry| entry.expect("log entry").path())
        .collect();
    files.sort();
    files
        .iter()
        .flat_map(|path| {
            let text = std::fs::read_to_string(path).expect("log text");
            text.lines()
                .filter_map(|line| line.split_once("hook_bind_failed "))
                .map(|(_, metadata)| serde_json::from_str(metadata).expect("log metadata"))
                .collect::<Vec<Value>>()
        })
        .collect()
}

/// Extracts the strict CLI error message rendered on stderr.
fn cli_error(output: &Output) -> String {
    let value: Value = serde_json::from_slice(&output.stderr).expect("strict CLI error JSON");
    value["error"]["message"]
        .as_str()
        .expect("error message")
        .to_owned()
}

/// Durable binding facts whose equality proves no duplicate side effects.
#[derive(Debug, PartialEq)]
struct Binding {
    session: Option<String>,
    sessions: Vec<(String, String, Option<String>)>,
    deliveries: Vec<String>,
}

/// Reads one execution's binding, session rows and completion deliveries.
fn binding(home: &Path, agent_id: &str, session: &str) -> Binding {
    let store = agent_run_store::fixture::open(home).expect("store");
    let bound = store
        .conn
        .query_row(
            "SELECT orchestrator_session_id FROM agents WHERE id=?",
            [agent_id],
            |row| row.get(0),
        )
        .expect("bound session");
    let mut session_query = store
        .conn
        .prepare("SELECT id,transport,external_turn_id FROM orchestrator_sessions WHERE external_session_id=? ORDER BY id")
        .expect("session query");
    let sessions = session_query
        .query_map([session], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .expect("session rows")
        .collect::<Result<Vec<_>, _>>()
        .expect("sessions");
    let mut delivery_query = store
        .conn
        .prepare("SELECT id FROM deliveries WHERE agent_id=? ORDER BY id")
        .expect("delivery query");
    let deliveries = delivery_query
        .query_map([agent_id], |row| row.get(0))
        .expect("delivery rows")
        .collect::<Result<Vec<String>, _>>()
        .expect("deliveries");
    Binding {
        session: bound,
        sessions,
        deliveries,
    }
}

/// Runs one deliver Pull v1 PostToolUse request on a synthetic home.
fn pull_bind(home: &Path, session: &str, response: &Value) -> PullReplyV1 {
    let frame = json!({"protocol":"bridge.pull.v1","request_id":"quiet-pull","mode":"deliver","deadline_ms":5000,"max_bytes":16384,"event":{"name":"PostToolUse"},"actor":{"address":format!("local/codex/codex-main/{session}"),"harness":"codex","role":"root","context_gen":1},"native":{"hook_event_name":"PostToolUse","session_id":session,"tool_name":"mcp__agent-run__start","tool_response":response}});
    let request = decode_pull_request(&serde_json::to_vec(&frame).unwrap()).expect("pull request");
    let mut line = encode_pull_request(&request).expect("pull request frame");
    line.push(b'\n');
    let mut child = ProcessCommand::new(env!("CARGO_BIN_EXE_agent-run"))
        .args([
            "--home",
            home.to_str().expect("UTF-8 temp path"),
            "hook",
            "bridge-pull",
            "--transport",
            "codex_queue",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("pull subprocess");
    child
        .stdin
        .take()
        .expect("pull stdin")
        .write_all(&line)
        .expect("pull request");
    let output = child.wait_with_output().expect("pull output");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = std::str::from_utf8(&output.stdout).expect("UTF-8 pull stdout");
    let reply = text.strip_suffix('\n').expect("one pull reply line");
    assert!(!reply.contains('\n'), "pull reply must be one line");
    decode_pull_reply(reply.as_bytes(), &request).expect("valid Pull v1 reply")
}

/// Asserts one binding Pull item, counters and kept cookie, returning its text.
fn assert_pull_binding(
    reply: &PullReplyV1,
    kind: &str,
    code: &str,
    bound: u64,
    errors: u64,
) -> String {
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Ok, code)
    );
    assert_eq!(reply.diag.counters.get("bound"), Some(&bound));
    assert_eq!(reply.diag.counters.get("errors"), Some(&errors));
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    assert_eq!(reply.items.len(), 1);
    assert_eq!(reply.items[0].kind, kind);
    let text = reply.items[0].text.as_str().to_owned();
    assert!(!text.is_empty());
    text
}

/// Counts recorded restart recipients for one exact session.
fn restart_recipients(home: &Path, restart: i64, session: &str) -> i64 {
    let store = agent_run_store::fixture::open(home).expect("store");
    store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM service_restart_recipients WHERE restart_id=? AND external_session_id=?",
            rusqlite::params![restart, session],
            |row| row.get(0),
        )
        .expect("restart recipients")
}

/// One in-process synthetic API broker bound to a test home's api.sock.
struct SyntheticBroker {
    server: tokio::task::JoinHandle<agent_run::Result<()>>,
    client: agent_run::transport::socket::BrokerClient,
}

impl SyntheticBroker {
    /// Starts the broker and waits until the private socket answers ping.
    async fn start(home: &Path) -> Self {
        let path = home.to_path_buf();
        let server = tokio::spawn(async move { agent_run::transport::socket::serve(&path).await });
        let client = agent_run::transport::socket::BrokerClient::new(home.join("api.sock"));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while client.call("ping", None).await.is_err() {
                assert!(!server.is_finished(), "synthetic broker exited before ping");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("synthetic broker readiness");
        Self { server, client }
    }

    /// Aborts the test-owned broker and waits for the task to end.
    async fn stop(self) {
        self.server.abort();
        let _ = self.server.await;
    }
}

/// Quiet bind works without Bridge, persists once and only logs its failures;
/// the same failure without `--quiet` stays strict, and Pull carries it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_bind_without_bridge_persists_binding_and_logs_failures() {
    let (home, id) = fake_agent_home();
    assert!(
        Config::load(home.path())
            .expect("config")
            .delivery
            .bridge
            .is_none()
    );
    finish_agent(home.path(), &id);
    let broker = test_broker::TestBroker::start(home.path()).await;
    let payload = json!({"session_id":"quiet-session","hook_event_name":"PostToolUse","tool_response":{"agent_id":id}});
    let output = hook_output(
        home.path(),
        &["bind", "--quiet", "--transport", "codex_queue"],
        &payload,
    );
    assert_quiet_ok(&output);
    let bound = binding(home.path(), &id, "quiet-session");
    assert!(bound.session.is_some());
    assert_eq!(bound.sessions.len(), 1);
    assert_eq!(bound.deliveries.len(), 1);
    let repeated = hook_output(
        home.path(),
        &["bind", "--transport", "codex_queue", "--quiet"],
        &payload,
    );
    assert_quiet_ok(&repeated);
    assert_eq!(binding(home.path(), &id, "quiet-session"), bound);

    let conflict = json!({"session_id":"other-session","hook_event_name":"PostToolUse","tool_response":{"agent_id":id}});
    let failed = hook_output(
        home.path(),
        &["bind", "--quiet", "--transport", "codex_queue"],
        &conflict,
    );
    assert_quiet_ok(&failed);
    let logged = logged_bind_failures(home.path());
    assert_eq!(logged.len(), 1, "{logged:?}");
    let message = logged[0]["message"].as_str().expect("logged message");
    assert!(message.contains(&format!("NOT confirmed for {id}")));
    let strict = hook_output(
        home.path(),
        &["bind", "--transport", "codex_queue"],
        &conflict,
    );
    assert_eq!(strict.status.code(), Some(2));
    assert!(strict.stdout.is_empty());
    assert_eq!(cli_error(&strict), message);
    for (args, payload) in [
        (vec!["bind", "--quiet"], json!("not an object")),
        (vec!["bind", "--quiet", "--transport", "unknown"], conflict),
    ] {
        let refused = hook_output(home.path(), &args, &payload);
        assert_eq!(refused.status.code(), Some(0));
        assert_eq!(refused.stdout.as_slice(), b"{}\n");
    }
    assert_eq!(binding(home.path(), &id, "quiet-session"), bound);
    assert!(
        binding(home.path(), &id, "other-session")
            .sessions
            .is_empty()
    );

    let reply = pull_bind(home.path(), "other-session", &json!({"agent_id":id}));
    assert_eq!(
        assert_pull_binding(&reply, "run.bind_error", "bind_failed", 0, 1),
        message
    );
    assert_eq!(binding(home.path(), &id, "quiet-session"), bound);
    assert!(
        binding(home.path(), &id, "other-session")
            .sessions
            .is_empty()
    );
    broker.stop().await;
}

/// Quiet bind and deliver Pull preserve one binding in both operation orders.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_bind_and_deliver_pull_share_binding_in_both_orders() {
    for quiet_first in [true, false] {
        let (home, id) = fake_agent_home();
        finish_agent(home.path(), &id);
        let broker = test_broker::TestBroker::start(home.path()).await;
        let session = if quiet_first {
            "quiet-first"
        } else {
            "pull-first"
        };
        let payload = json!({"session_id":session,"hook_event_name":"PostToolUse","tool_response":{"agent_id":id}});
        let (before, after) = if quiet_first {
            let quiet = hook_output(
                home.path(),
                &["bind", "--quiet", "--transport", "codex_queue"],
                &payload,
            );
            assert_quiet_ok(&quiet);
            let before = binding(home.path(), &id, session);
            let reply = pull_bind(home.path(), session, &json!({"agent_id":id}));
            assert!(assert_pull_binding(&reply, "run.bind", "bound", 1, 0).contains("is bound"));
            (before, binding(home.path(), &id, session))
        } else {
            let reply = pull_bind(home.path(), session, &json!({"agent_id":id}));
            assert!(assert_pull_binding(&reply, "run.bind", "bound", 1, 0).contains("is bound"));
            let before = binding(home.path(), &id, session);
            let quiet = hook_output(
                home.path(),
                &["bind", "--transport", "codex_queue", "--quiet"],
                &payload,
            );
            assert_quiet_ok(&quiet);
            (before, binding(home.path(), &id, session))
        };
        assert!(before.session.is_some());
        assert_eq!(before.sessions.len(), 1);
        assert_eq!(before.deliveries.len(), 1);
        assert_eq!(after, before);
        broker.stop().await;
    }
}

/// Quiet batch binding logs per-job errors, keeps idempotent side effects and
/// loses nothing Pull reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_batch_bind_logs_errors_and_is_idempotent() {
    let (home, first) = fake_agent_home();
    let second = admit_agent(home.path(), "second fake task");
    finish_agent(home.path(), &first);
    finish_agent(home.path(), &second);
    let broker = test_broker::TestBroker::start(home.path()).await;
    let session = "batch-quiet";
    let missing = "ag-20200101-000000-0000000001";
    let batch = |jobs: Value| {
        hook_output(
            home.path(),
            &["bind", "--quiet", "--transport", "codex_queue"],
            &json!({
                "hook_event_name": "PostToolUse",
                "session_id": session,
                "tool_name": "mcp__agent-run__start_batch",
                "tool_response": {"jobs": jobs},
            }),
        )
    };
    let partial = batch(json!([
        {"agent_id": &first, "sequence": 1},
        {"agent_id": missing, "sequence": 1}
    ]));
    assert_quiet_ok(&partial);
    let logged = logged_bind_failures(home.path());
    assert_eq!(logged.len(), 1, "{logged:?}");
    let message = logged[0]["message"].as_str().expect("logged message");
    assert!(message.contains(&format!("NOT confirmed for {missing}")));
    let first_bound = binding(home.path(), &first, session);
    assert!(first_bound.session.is_some());
    assert_eq!(
        (first_bound.sessions.len(), first_bound.deliveries.len()),
        (1, 1)
    );
    assert_eq!(binding(home.path(), &second, session).session, None);

    let jobs = json!([
        {"agent_id": &first, "sequence": 1},
        {"agent_id": &second, "sequence": 1}
    ]);
    let success = batch(jobs.clone());
    assert_quiet_ok(&success);
    let first_success = binding(home.path(), &first, session);
    let second_success = binding(home.path(), &second, session);
    assert!(first_success.session.is_some());
    assert_eq!(first_success.session, second_success.session);
    assert_eq!(first_success.sessions.len(), 1);
    assert_eq!(
        (
            first_success.deliveries.len(),
            second_success.deliveries.len()
        ),
        (1, 1)
    );
    let repeated = batch(jobs);
    assert_quiet_ok(&repeated);
    assert_eq!(binding(home.path(), &first, session), first_success);
    assert_eq!(binding(home.path(), &second, session), second_success);
    broker.stop().await;
}

/// Restart quiet Bind and deliver Pull record once or refuse without broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_quiet_and_deliver_pull_record_once_or_refuse_unavailable_broker() {
    let (home, _) = fake_agent_home();
    let broker = SyntheticBroker::start(home.path()).await;
    let restart = broker
        .client
        .call(
            "_service_restart_begin",
            Some(json!({"request_id": "quiet-restart"})),
        )
        .await
        .expect("restart begin")["restart_id"]
        .as_i64()
        .expect("restart id");
    let quiet_payload = json!({"hook_event_name":"PostToolUse","session_id":"restart-quiet","tool_response":{"accepted":false,"agent_run_restart_id":restart}});
    let quiet = hook_output(
        home.path(),
        &["bind", "--quiet", "--transport", "codex_queue"],
        &quiet_payload,
    );
    assert_quiet_ok(&quiet);
    assert_eq!(restart_recipients(home.path(), restart, "restart-quiet"), 1);
    let repeated = hook_output(
        home.path(),
        &["bind", "--transport", "codex_queue", "--quiet"],
        &quiet_payload,
    );
    assert_quiet_ok(&repeated);
    assert_eq!(restart_recipients(home.path(), restart, "restart-quiet"), 1);

    let response = json!({"accepted":false,"agent_run_restart_id":restart});
    let reply = pull_bind(home.path(), "restart-pull", &response);
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Ok, "restart_recorded")
    );
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    assert_eq!(reply.items.len(), 1);
    assert_eq!(reply.items[0].kind, "run.restart");
    assert_eq!(
        reply.items[0].text.as_str(),
        "agent-run: restart wait recorded; retry after the restart notice."
    );
    assert_eq!(restart_recipients(home.path(), restart, "restart-pull"), 1);
    let repeated_reply = pull_bind(home.path(), "restart-pull", &response);
    assert_eq!(
        (repeated_reply.status, repeated_reply.diag.code.as_str()),
        (PullStatus::Ok, "restart_recorded")
    );
    assert_eq!(restart_recipients(home.path(), restart, "restart-pull"), 1);
    broker.stop().await;

    let (down, _) = fake_agent_home();
    let response = json!({"accepted":false,"agent_run_restart_id":7});
    let quiet_down = hook_output(
        down.path(),
        &["bind", "--quiet", "--transport", "codex_queue"],
        &json!({"hook_event_name":"PostToolUse","session_id":"restart-down","tool_response":response}),
    );
    assert_quiet_ok(&quiet_down);
    let logged = logged_bind_failures(down.path());
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0]["class"], "BrokerUnavailable");
    assert_eq!(restart_recipients(down.path(), 7, "restart-down"), 0);
    let reply = pull_bind(down.path(), "restart-down", &response);
    assert_eq!(
        (reply.status, reply.diag.code.as_str()),
        (PullStatus::Ok, "restart_failed")
    );
    assert_eq!(reply.items.len(), 1);
    assert_eq!(reply.items[0].kind, "run.bind_error");
    assert!(reply.items[0].text.as_str().contains("NOT recorded"));
    assert_eq!(reply.cookie, PullCookieUpdate::Keep);
    assert_eq!(restart_recipients(down.path(), 7, "restart-down"), 0);
}
