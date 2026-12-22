#![cfg(feature = "test-fixtures")]
//! Real public-boundary checks for provider admission: a disposable schema-2
//! home, the real `api serve` broker, the real CLI and MCP child processes,
//! and the exported socket client, all driving the fake engine only.
//! The fixture engine and stale-revision admission seam require `test-fixtures`.

use agent_run::transport::socket::BrokerClient;
use agent_run_domain::{Error, ProviderStartRequest, views::StartResult};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

fn fixture_temp_base() -> std::ffi::OsString {
    std::env::var_os("AGENT_RUN_TEST_TMP").unwrap_or_else(|| std::env::temp_dir().into_os_string())
}

#[test]
fn fixture_temp_base_falls_back_to_tmpdir() {
    const CHILD: &str = "RUN_FIXTURE_TMPDIR_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert_eq!(fixture_temp_base(), std::env::var_os("TMPDIR").unwrap());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            exact_test("fixture_temp_base_falls_back_to_tmpdir").as_str(),
        ])
        .env_clear()
        .env("TMPDIR", dir.path())
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert!(output.status.success());
}

/// One disposable schema-2 home with one Claude Messages provider bound to
/// one fake environment reference, and its real resident broker.
struct Broker {
    /// Owns the short socket directory unless retained as fixture evidence.
    _temp: Option<tempfile::TempDir>,
    /// Home passed to every child process.
    home: PathBuf,
    /// The broker child, terminated on drop.
    child: Child,
}

/// One private fixture Quota endpoint. Each connection returns a current v2
/// snapshot for the sole synthetic account and is counted before replying.
struct FakeQuota {
    _directory: tempfile::TempDir,
    path: PathBuf,
    task: tokio::task::JoinHandle<()>,
    requests: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl FakeQuota {
    /// Starts either known 60% or authoritative exhaustion over a real UDS.
    fn start(exhausted: bool) -> Self {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::UnixListener,
        };
        let root = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let directory = tempfile::Builder::new()
            .prefix("qa-public-")
            .tempdir_in(root)
            .unwrap();
        let path = directory.path().join("quota.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = requests.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = Vec::new();
                if stream.read_to_end(&mut request).await.is_err() {
                    continue;
                }
                let request: Value = match serde_json::from_slice(&request) {
                    Ok(request) => request,
                    Err(_) => continue,
                };
                if request["version"] != 1
                    || request["method"] != "snapshot"
                    || request["accounts"] != json!([])
                {
                    continue;
                }
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let mut bytes = serde_json::to_vec(&quota_response(exhausted)).unwrap();
                bytes.push(b'\n');
                let _ = stream.write_all(&bytes).await;
            }
        });
        Self {
            _directory: directory,
            path,
            task,
            requests,
        }
    }

    /// Configures only the fixture home; the broker refreshes its config digest.
    fn configure(&self, broker: &Broker) {
        let path = broker.home.join("config.toml");
        let mut config: toml::Value =
            toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let capacity = config
            .as_table_mut()
            .unwrap()
            .entry("capacity")
            .or_insert_with(|| toml::Value::Table(Default::default()));
        capacity.as_table_mut().unwrap().insert(
            "quota".into(),
            toml::Value::Table(
                [(
                    "socket".into(),
                    toml::Value::String(self.path.to_string_lossy().into_owned()),
                )]
                .into_iter()
                .collect(),
            ),
        );
        std::fs::write(path, toml::to_string(&config).unwrap()).unwrap();
    }

    /// Confirms the application reached this fixture rather than local history.
    fn assert_requested(&self, minimum: usize) {
        assert!(self.requests.load(std::sync::atomic::Ordering::Relaxed) >= minimum);
    }

    /// Returns how many snapshot requests this fixture has served.
    fn requested(&self) -> usize {
        self.requests.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl Drop for FakeQuota {
    /// Stops this fixture's listener on both success and panic.
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Adapts checked-in synthetic Quota facts to this fixture's exact model and
/// current clock; the supplied score and states are source facts, not Run math.
fn quota_response(exhausted: bool) -> Value {
    const KNOWN: &str =
        include_str!("../../agent-run-core/tests/fixtures/quota-client-v1/snapshot-v2.json");
    const EXHAUSTED: &str = include_str!(
        "../../agent-run-core/tests/fixtures/quota-client-v1/exhausted-snapshot-v2.json"
    );
    let mut value: Value = serde_json::from_str(
        &if exhausted { EXHAUSTED } else { KNOWN }.replace("acct-test", "acct-work"),
    )
    .unwrap();
    let at = agent_run_core::domain::now();
    let until = at + 600.0;
    let reset = at + 3600.0;
    value["result"]["evaluated_at"] = json!(at);
    value["result"]["coverage"]["last_collection"]["observed_at"] = json!(at);
    value["result"]["coverage"]["last_collection"]["sources"][0]["provider"] = json!("glm-user");
    let account = &mut value["result"]["accounts"][0];
    let model = &mut account["models"][0];
    model["provider"] = json!("glm-user");
    model["model"] = json!("fixture");
    model["native_model"] = json!("fixture");
    model["state_validity"] = json!({"kind":"until","at":until});
    model["newest_observed_at"] = json!(at);
    model["reset_at"] = json!(reset);
    if exhausted {
        model["exhausted_until"] = json!(reset);
    } else {
        model["quota_score"] = json!(1.2);
        model["remaining_percent"] = json!(60.0);
    }
    let window = &mut account["windows"][0];
    window["runtime"] = json!("glm-user");
    window["models"] = json!(["fixture"]);
    window["observed_at"] = json!(at);
    window["valid_until"] = json!(until);
    window["last_reset_at"] = json!(reset);
    window["forecast"]["observed_at"] = json!(at);
    window["forecast"]["reset_at"] = json!(reset);
    window["evaluation"]["reset_at"] = json!(reset);
    if !exhausted {
        window["last_remaining_percent"] = json!(60.0);
        window["forecast"]["remaining_percent"] = json!(60.0);
        window["forecast"]["sustainable_percent_per_hour"] = json!(60.0);
        window["evaluation"]["remaining_percent"] = json!(60.0);
    }
    if exhausted {
        account["latches"][0]["models"] = json!(["fixture"]);
        account["latches"][0]["observed_at"] = json!(at);
        account["latches"][0]["reset_at"] = json!(reset);
    }
    account["advice"][0]["reset_at"] = json!(reset);
    if !exhausted {
        account["advice"][0]["remaining_percent"] = json!(60.0);
    }
    value
}

impl Broker {
    /// Initializes the home through the CLI, writes the provider config,
    /// registers the account and starts `api serve`, waiting for its socket.
    fn start() -> Self {
        Self::start_with(&[])
    }

    /// [`Self::start`] with extra environment for the broker process only
    /// (test-fixtures seams such as `AGENT_RUN_FIXTURE_ALWAYS_STALE`).
    fn start_with(environment: &[(&str, &str)]) -> Self {
        Self::start_with_limit(
            environment,
            agent_run_config::config::Core::default().max_active_agents,
        )
    }

    /// Starts an isolated synthetic broker with a fixture-only active limit;
    /// production configuration, credentials and running jobs are untouched.
    fn start_with_limit(environment: &[(&str, &str)], active_limit: usize) -> Self {
        let base = fixture_temp_base();
        let temp = tempfile::Builder::new()
            .prefix("ar-pb-")
            .tempdir_in(base)
            .unwrap();
        let home = temp.path().canonicalize().unwrap();
        assert!(cli(&home, &["init"]).status.success());
        std::fs::write(
            home.join("profiles/review.md"),
            "+++\nrevision = \"1\"\nwrite = false\nnetwork = false\nallow_external_read_roots = false\nskills = []\nmcp = []\nrequired_constraints = []\n+++\nReview safely.\n",
        )
        .unwrap();
        let fixture = env!("CARGO_BIN_EXE_agent-run-fixture");
        std::fs::write(
            home.join("config.toml"),
            format!(
                "schema_version = 2\n[core]\nmax_active_agents = {active_limit}\n[harnesses.codex]\nbinary = \"{fixture}\"\nhome = \"{h}/codex\"\n[harnesses.claude-code]\nbinary = \"{fixture}\"\nhome = \"{h}/claude\"\n[providers.glm-user]\nharness = \"claude-code\"\nconnection = {{ kind = \"custom\", endpoint = \"https://gateway.example/api\", protocol = \"messages\" }}\nauth_family = \"anthropic\"\nlimits_source = \"none\"\n[[providers.glm-user.models]]\nid = \"fixture\"\nnative_model = \"fixture\"\n[[providers.glm-user.bindings]]\nlabel = \"work\"\naccount = \"acct-work\"\n",
                h = home.display()
            ),
        )
        .unwrap();
        let registered = cli(
            &home,
            &[
                "accounts",
                "register",
                "--id",
                "acct-work",
                "--auth-family",
                "anthropic",
                "--reference",
                "env:FAKE_TOKEN",
            ],
        );
        assert!(registered.status.success(), "{registered:?}");
        let child = Command::new(qualification_binary())
            .arg("--home")
            .arg(&home)
            .args(["api", "serve"])
            .env("FAKE_TOKEN", "synthetic-token")
            .envs(environment.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !std::fs::symlink_metadata(home.join("api.sock"))
            .is_ok_and(|meta| meta.file_type().is_socket())
        {
            assert!(Instant::now() < deadline, "broker did not publish api.sock");
            std::thread::sleep(Duration::from_millis(20));
        }
        Self {
            _temp: Some(temp),
            home,
            child,
        }
    }

    /// Retains this synthetic home as qualification evidence even after panic;
    /// only its broker/processes are stopped, never a production home or job.
    fn retain_evidence(&mut self) {
        if let Some(temp) = self._temp.take() {
            let _retained_path = temp.keep();
        }
    }

    /// Restarts only this fixture's running or already-reaped broker child while native fixture
    /// supervisors retain their immutable identities and work. The replacement
    /// must answer a real socket ping within ten seconds; no agent is replayed.
    async fn restart(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            self.child.kill().unwrap();
            self.child.wait().unwrap();
        }
        self.child = Command::new(qualification_binary())
            .arg("--home")
            .arg(&self.home)
            .args(["api", "serve"])
            .env("FAKE_TOKEN", "synthetic-token")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(self.home.join("broker-restart.stderr.log")).unwrap())
            .spawn()
            .unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let client = BrokerClient::new(self.home.join("api.sock"));
            if client.call("ping", None).await.is_ok() {
                break;
            }
            assert!(
                Instant::now() < until,
                "owned replacement broker did not become ready"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Legacy fake-engine start for `task`/`request_id`; explicit false keeps the
    /// pre-callback native-result fixtures meaningful under the new public default.
    fn request(&self, task: &str, request_id: &str) -> ProviderStartRequest {
        serde_json::from_value(json!({
            "provider":"glm-user","model":"fixture","profile":"review","explicit_finish":false,
            "task":task,"workdir":self.home,"request_id":request_id,
        }))
        .unwrap()
    }

    /// Waits (bounded) until the agent reaches a terminal status.
    /// Wait for terminal state and the original supervisor's verified exit; post-terminal statistics persist before process exit.
    fn wait_terminal(&self, agent: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let store = agent_run_store::fixture::open(&self.home).unwrap();
            let row = store.get(&agent.parse().unwrap()).unwrap();
            let supervisor_done = matches!(
                agent_run_platform::process::observe(
                    row.supervisor_pid,
                    row.supervisor_identity.as_deref(),
                    row.supervisor_birth_time
                ),
                agent_run_platform::process::ProcessState::Dead
                    | agent_run_platform::process::ProcessState::Reused
                    | agent_run_platform::process::ProcessState::NotStarted
            );
            if row.status.terminal() && supervisor_done {
                return;
            }
            assert!(Instant::now() < deadline, "agent did not finish");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Asserts the exact public class of a refused start on all three
    /// transports: CLI `error.type`, MCP tool `error.code`, and the socket
    /// client's rendered `PublicError.kind`; ordinary validation decodes to
    /// `Error::Validation`, while domain refusals retain their broker code.
    async fn assert_refused(&self, code: &str) {
        let output = cli(
            &self.home,
            &[
                "start",
                "--provider",
                "glm-user",
                "--model",
                "fixture",
                "--profile",
                "review",
                "--task",
                "fixture:answer",
                "--workdir",
                self.home.to_str().unwrap(),
            ],
        );
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let error: Value = serde_json::from_slice(&output.stderr).unwrap();
        assert_eq!(error["error"]["type"], code, "CLI: {error}");

        let reply = mcp_tool(
            &self.home,
            "start",
            json!({
                "provider":"glm-user", "model":"fixture", "profile":"review","explicit_finish":false,
                "task":"fixture:answer", "workdir":self.home,
            }),
        )
        .await;
        assert_eq!(reply["id"], 2);
        assert_eq!(reply["result"]["isError"], true, "MCP: {reply}");
        assert!(
            reply["result"]["content"][0]["text"]
                .as_str()
                .is_some_and(|text| text.contains(code)),
            "MCP: {reply}"
        );

        let client = BrokerClient::new(self.home.join("api.sock"));
        let error = client
            .start(&self.request("fixture:answer", &format!("refused-{code}")))
            .await
            .unwrap_err();
        if code == "ValidationError" {
            assert!(matches!(&error, Error::Validation(_)), "socket: {error:?}");
        } else {
            assert!(
                matches!(&error, Error::Broker { broker_error_code: Some(found), .. } if found == code),
                "socket: {error:?}"
            );
        }
        assert_eq!(error.public().kind, code, "socket render");
    }
}

impl Drop for Broker {
    /// Releases an owned load barrier even on panic and gives only this home's
    /// supervisors a finite cleanup interval before reaping its broker child.
    fn drop(&mut self) {
        let _ = std::fs::write(self.home.join("fixture-load-release"), "fixture cleanup");
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            let remaining = rusqlite::Connection::open_with_flags(self.home.join("state.db"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).ok().and_then(|s| s.query_row("SELECT (SELECT COUNT(*) FROM agents WHERE status IN ('created','starting','running','cancelling'))+(SELECT COUNT(*) FROM attempts WHERE ownership_active=1)", [], |r|r.get::<_,i64>(0)).ok());
            if remaining == Some(0) {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A real broker with ordinary history idle must drain more than one receipt
/// page on its backlog cadence. Only synthetic expired fixture receipts are seeded;
/// restart and readiness concern this owned model-free broker, never production.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receipt_backlog_drains_when_ordinary_history_is_idle() {
    let mut broker = Broker::start();
    broker.child.kill().unwrap();
    broker.child.wait().unwrap();
    {
        let mut store = agent_run_store::fixture::open(&broker.home).unwrap();
        let tx = store.conn.transaction().unwrap();
        let mut insert = tx.prepare(
            "INSERT INTO operation_receipts(operation_id,digest,op_kind,producer_key,ordinal,authority_kind,authority_fingerprint,agent_id,outcome,result_json,writer_epoch,committed_at) VALUES(?1,?2,'retention-backlog-fixture','retention-backlog-fixture',?3,'broker',?4,NULL,'committed','{}',1,?5)",
        ).unwrap();
        let at = agent_run_domain::domain::now() - 15.0 * 86_400.0;
        for ordinal in 1..=6_001 {
            insert
                .execute(rusqlite::params![
                    agent_run_domain::storage::OperationId::new(
                        "retention-backlog-fixture",
                        ordinal
                    )
                    .as_str(),
                    "d".repeat(64),
                    ordinal,
                    "f".repeat(64),
                    at,
                ])
                .unwrap();
        }
        drop(insert);
        tx.commit().unwrap();
    }
    broker.restart().await;
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let reader = agent_run_store::writer::StoreReader::open(&broker.home).unwrap();
        let remaining: i64 = reader
            .conn()
            .query_row(
                "SELECT COUNT(*) FROM operation_receipts WHERE op_kind='retention-backlog-fixture'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        if remaining == 0 {
            break;
        }
        if Instant::now() >= until {
            broker.retain_evidence();
            panic!(
                "receipt backlog stalled with {remaining} rows while ordinary history was idle; evidence={}",
                broker.home.display()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let reader = agent_run_store::writer::StoreReader::open(&broker.home).unwrap();
    let no_op_receipts: i64 = reader.conn().query_row(
        "SELECT COUNT(*) FROM operation_receipts WHERE op_kind IN ('settle_pool','release_finished_service_leases')",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(
        no_op_receipts, 0,
        "an idle broker must not generate per-tick receipts"
    );
}

/// Selects the compiled candidate by default, or an explicitly supplied absolute
/// existing binary for a comparative qualification. The override affects only
/// this isolated fixture; every invocation still names its synthetic home.
fn qualification_binary() -> std::ffi::OsString {
    match std::env::var_os("AGENT_RUN_QUALIFICATION_BINARY") {
        Some(path) => {
            assert!(Path::new(&path).is_absolute() && Path::new(&path).is_file());
            path
        }
        None => env!("CARGO_BIN_EXE_agent-run").into(),
    }
}

/// Runs the selected real CLI against the explicitly supplied synthetic `home`.
fn cli(home: &Path, args: &[&str]) -> Output {
    Command::new(qualification_binary())
        .arg("--home")
        .arg(home)
        .args(args)
        .output()
        .unwrap()
}

/// Executes one real MCP tool call using the historical 2025-06-18 protocol,
/// bounded I/O and exact child cleanup; modern tests opt in explicitly.
async fn mcp_tool(home: &Path, name: &str, arguments: Value) -> Value {
    mcp_request(
        home,
        "2025-06-18",
        "tools/call",
        json!({"name":name,"arguments":arguments}),
    )
    .await
}

/// Executes one raw SDK request against the fixture broker after initialization.
/// Input/output and exit waits are finite; the exact child is killed/reaped even
/// on an observation timeout. Host Desktop routing is disabled for this fixture.
async fn mcp_request(home: &Path, protocol: &str, method: &str, params: Value) -> Value {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let mut child = tokio::process::Command::new(qualification_binary())
        .arg("--home")
        .arg(home)
        .arg("mcp")
        .env_remove("CODEX_MCP_NODE_PATH")
        .env_remove("CODEX_APP_TOOLS_PIPE_PATH")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(15), async {
        let mut input = child.stdin.take().unwrap();
        let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap());
        for message in [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":protocol,"capabilities":{},"clientInfo":{"name":"stable-id-test","version":"1"}}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":2,"method":method,"params":params}),
        ] {
            input.write_all(format!("{message}\n").as_bytes()).await.unwrap();
        }
        input.flush().await.unwrap();
        loop {
            let mut line = String::new();
            assert!(output.read_line(&mut line).await.unwrap() > 0);
            let reply: Value = serde_json::from_str(&line).unwrap();
            if reply["id"] == 2 {
                break reply;
            }
        }
    }).await;
    if tokio::time::timeout(Duration::from_secs(3), child.wait())
        .await
        .is_err()
    {
        child.kill().await.unwrap();
        child.wait().await.unwrap();
    }
    reply.expect("MCP call deadline")
}

/// The exported socket client sends the strict provider request the real
/// schema-2 dispatcher accepts without exposing an attempt id, and the
/// real start response decodes as the exported `StartResult`.
#[tokio::test]
async fn broker_client_starts_through_the_real_schema2_dispatcher() {
    let broker = Broker::start();
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let started = client
        .start(&broker.request("fixture:answer", "client-1"))
        .await
        .unwrap();
    assert!(started.created);
    assert!(started.attempt_id.is_none());
    let replay = client
        .start(&broker.request("fixture:answer", "client-1"))
        .await
        .unwrap();
    assert!(!replay.created);
    assert_eq!(replay.agent_id, started.agent_id);
    assert_eq!(replay.attempt_id, started.attempt_id);
    broker.wait_terminal(&started.agent_id);

    // The complete broker start response (the CLI prints only a summary).
    let params = serde_json::to_value(broker.request("fixture:answer", "client-2")).unwrap();
    let response = client.call("start", Some(params)).await.unwrap();
    let typed: StartResult = serde_json::from_value(response.clone()).unwrap();
    assert!(typed.created, "{response}");
    assert_eq!(typed.attempt_id.as_deref(), response["attempt_id"].as_str());
    assert!(typed.attempt_id.is_none());
    broker.wait_terminal(typed.agent_id.as_str());
}

/// Reports how late a 10 ms timer woke on this host: an unloaded machine shows a
/// few milliseconds, a machine starved by other builds shows hundreds. The
/// latency budgets below grow by this observed stall, so concurrent host load
/// cannot fail them, while a regression on an idle host still exceeds them.
struct StallProbe {
    /// Worst wake-up lateness in microseconds since the last `reset`.
    worst_us: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Ends the sampling thread when the probe is dropped.
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Joined on drop so no sampler outlives the test.
    thread: Option<std::thread::JoinHandle<()>>,
}

impl StallProbe {
    /// Tick period of the sampler.
    const TICK: Duration = Duration::from_millis(10);

    /// Starts sampling on a dedicated OS thread, independent of the Tokio runtime.
    fn start() -> Self {
        use std::sync::{Arc, atomic::Ordering};
        let worst_us = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (worst, ended) = (worst_us.clone(), stop.clone());
        let thread = std::thread::spawn(move || {
            while !ended.load(Ordering::Relaxed) {
                let before = Instant::now();
                std::thread::sleep(Self::TICK);
                let late = before.elapsed().saturating_sub(Self::TICK);
                worst.fetch_max(late.as_micros() as u64, Ordering::Relaxed);
            }
        });
        Self {
            worst_us,
            stop,
            thread: Some(thread),
        }
    }

    /// Forgets earlier stalls; call when a measured phase begins.
    fn reset(&self) {
        self.worst_us.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// Worst stall since the last `reset`.
    fn worst(&self) -> Duration {
        Duration::from_micros(self.worst_us.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// `base` plus twice the observed stall (the client and the broker both wait
    /// for the same starved host); equals `base` on an idle host within a few ms.
    fn budget(&self, base: Duration) -> Duration {
        stall_budget(base, self.worst())
    }
}

impl Drop for StallProbe {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Relative latency budget: the fixed contract plus twice the host stall seen
/// while measuring.
fn stall_budget(base: Duration, stall: Duration) -> Duration {
    base + stall * 2
}

#[test]
fn stall_budget_only_grows_by_observed_stall() {
    let base = Duration::from_millis(250);
    assert_eq!(stall_budget(base, Duration::ZERO), base);
    assert_eq!(
        stall_budget(base, Duration::from_millis(100)),
        Duration::from_millis(450)
    );
    let probe = StallProbe::start();
    probe.reset();
    assert!(probe.budget(base) >= base);
    assert!(probe.worst() < Duration::from_secs(60));
}

/// Finite fifteen-process cohorts cover dense native tool streams, empty and
/// malformed answers, quota faults, nonzero exits, owned cancellation/restart,
/// idempotent admission and measured quiet/draining reads. Every terminal tip
/// requires actual cleanup and released ownership. Homes/receipts are retained;
/// no provider request, credential or production job is involved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifteen_agent_cohorts_keep_controls_idempotent_and_cleanup_verified() {
    let scenarios = [
        ("fixture:load-barrier", "succeeded"),
        ("fixture:load-barrier", "succeeded"),
        ("fixture:load-barrier", "succeeded"),
        ("fixture:load-barrier:dense-tools", "succeeded"),
        ("fixture:load-barrier:empty-result", "failed"),
        ("fixture:load-barrier:truncated", "failed"),
        ("fixture:load-barrier:quota", "failed"),
        ("fixture:load-barrier:nonzero-after-result", "failed"),
        ("fixture:load-barrier", "cancelled"),
        ("fixture:load-barrier", "succeeded"), // held WAL writer after native roots are durable
    ];
    let stall = StallProbe::start();
    for (round, (task, outcome)) in scenarios.into_iter().enumerate() {
        let mut broker = Broker::start_with_limit(&[], 20);
        stall.reset();
        broker.retain_evidence();
        if round == 0 {
            let version = cli(&broker.home, &["--version"]);
            assert!(version.status.success());
            eprintln!(
                "LOAD_BINARY path={} version={}",
                Path::new(&qualification_binary()).display(),
                String::from_utf8_lossy(&version.stdout).trim()
            );
        }
        let socket = broker.home.join("api.sock");
        let mut launches = Vec::new();
        for n in 0..15 {
            let request = broker.request(task, &format!("load-{round}-{n}"));
            let client = BrokerClient::new(socket.clone());
            launches.push(tokio::spawn(async move {
                let deadline = Instant::now() + Duration::from_secs(15);
                let mut busy = 0_u32;
                loop {
                    match client.start(&request).await {
                        Ok(started) => return Ok((started, busy)),
                        Err(Error::Broker {
                            broker_error_code: Some(ref code),
                            ..
                        }) if code == "selection_busy" && Instant::now() < deadline => {
                            busy += 1;
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }));
        }
        let mut ids = Vec::new();
        let mut busy_refusals = 0_u32;
        for job in launches {
            let (started, busy) = tokio::time::timeout(Duration::from_secs(20), job)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            busy_refusals += busy;
            assert!(started.created);
            ids.push(started.agent_id);
        }
        let client = BrokerClient::new(socket.clone());
        let ready_until = Instant::now() + Duration::from_secs(20);
        let leaders = loop {
            let page = client
                .call(
                    "list_agents",
                    Some(json!({"active":true,"limit":50,"offset":0})),
                )
                .await
                .unwrap();
            assert_eq!(page["total"], 15);
            if page["items"]
                .as_array()
                .unwrap()
                .iter()
                .all(|a| a["status"] == "running")
            {
                let read = rusqlite::Connection::open_with_flags(
                    broker.home.join("state.db"),
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                let mut stmt = read.prepare("SELECT leader_json FROM process_ownership WHERE owner_kind='attempt' ORDER BY owner_id").unwrap();
                let roots: Vec<agent_run_platform::process::Identity> = stmt
                    .query_map([], |r| r.get::<_, String>(0))
                    .unwrap()
                    .map(|raw| serde_json::from_str(&raw.unwrap()).unwrap())
                    .collect();
                if roots.len() == 15
                    && roots.iter().all(|p| {
                        agent_run_platform::process::observe(
                            Some(p.pid),
                            Some(&p.token),
                            Some(p.birth),
                        ) == agent_run_platform::process::ProcessState::Alive
                    })
                {
                    break roots;
                }
            }
            assert!(Instant::now() < ready_until, "cohort never reached running");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        eprintln!(
            "LOAD_OWNERS round={round} verified_live_native_leaders={}",
            leaders.len()
        );
        let replay = client
            .start(&broker.request(task, &format!("load-{round}-0")))
            .await
            .unwrap();
        assert!(!replay.created);
        assert_eq!(replay.agent_id, ids[0]);
        let mut samples = Vec::new();
        for n in 0..200 {
            let before = Instant::now();
            let reply = if n % 10 == 0 {
                client
                    .start(&broker.request(task, &format!("load-{round}-0")))
                    .await
                    .map(|replayed| {
                        assert!(!replayed.created);
                        assert_eq!(replayed.agent_id, ids[0]);
                    })
            } else if n % 2 == 0 {
                client.call("ping", None).await.map(drop)
            } else {
                client
                    .call(
                        "list_agents",
                        Some(json!({"active":true,"limit":50,"offset":0})),
                    )
                    .await
                    .map(drop)
            };
            reply.unwrap();
            samples.push(before.elapsed().as_micros() as u64);
        }
        samples.sort_unstable();
        eprintln!("LOAD_ADMISSION round={round} busy_refusals={busy_refusals}");
        eprintln!(
            "LOAD_COHORT round={round} active=15 samples=200 p50_us={} p95_us={} p99_us={}",
            samples[99], samples[189], samples[197]
        );
        eprintln!(
            "LOAD_STALL round={round} worst_us={}",
            stall.worst().as_micros()
        );
        assert!(
            Duration::from_micros(samples[189]) <= stall.budget(Duration::from_millis(250)),
            "warm p95 read/control exceeded 250 ms plus host stall {:?}",
            stall.worst()
        );
        assert!(
            Duration::from_micros(samples[197]) <= stall.budget(Duration::from_secs(1)),
            "warm p99 read/control exceeded one second plus host stall {:?}",
            stall.worst()
        );
        if round == 2 {
            broker.restart().await;
            let recovered = client
                .call(
                    "list_agents",
                    Some(json!({"active":true,"limit":50,"offset":0})),
                )
                .await
                .unwrap();
            assert_eq!(
                recovered["total"], 15,
                "broker restart must retain all original work"
            );
            assert_eq!(
                client
                    .start(&broker.request(task, &format!("load-{round}-0")))
                    .await
                    .unwrap()
                    .agent_id,
                ids[0]
            );
        }
        if round == 1 || outcome == "cancelled" {
            for id in ids.iter().take(if round == 1 { 3 } else { 15 }) {
                let before = Instant::now();
                client
                    .call("cancel", Some(json!({"agent_id":id})))
                    .await
                    .unwrap();
                let elapsed = before.elapsed();
                assert!(
                    elapsed <= stall.budget(Duration::from_millis(250)),
                    "cancel acknowledgement exceeded 250 ms plus host stall {:?}",
                    stall.worst()
                );
                eprintln!("LOAD_CANCEL_ACK round={round} us={}", elapsed.as_micros());
            }
        }
        let held_writer = if round == 9 {
            let (ready, waiting) = std::sync::mpsc::sync_channel(0);
            let path = broker.home.join("state.db");
            let job = std::thread::spawn(move || {
                let conn = rusqlite::Connection::open(path).unwrap();
                conn.execute_batch("BEGIN IMMEDIATE").unwrap();
                ready.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(350));
                conn.execute_batch("ROLLBACK").unwrap();
            });
            waiting.recv_timeout(Duration::from_secs(2)).unwrap();
            Some(job)
        } else {
            None
        };
        std::fs::write(broker.home.join("fixture-load-release"), "release").unwrap();
        let drain_client = BrokerClient::new(socket.clone());
        let drain_reads = tokio::spawn(async move {
            let mut samples = Vec::new();
            for _ in 0..200 {
                let before = Instant::now();
                drain_client.call("ping", None).await.unwrap();
                samples.push(before.elapsed().as_micros() as u64);
            }
            samples.sort_unstable();
            samples
        });
        for (n, id) in ids.iter().enumerate() {
            let answer = tokio::time::timeout(
                Duration::from_secs(30),
                client.call("wait", Some(json!({"agent_id":id,"timeout_seconds":25}))),
            )
            .await
            .unwrap()
            .unwrap();
            let expected = if round == 1 && n < 3 {
                "cancelled"
            } else {
                outcome
            };
            assert_eq!(answer["status"], expected, "{answer}");
            if expected == "succeeded" {
                assert_eq!(answer["available"], true);
            }
        }
        if let Some(writer) = held_writer {
            writer.join().unwrap();
        }
        let draining = drain_reads.await.unwrap();
        eprintln!(
            "LOAD_DRAIN round={round} task={task} samples=200 p50_us={} p95_us={} p99_us={}",
            draining[99], draining[189], draining[197]
        );
        assert!(
            Duration::from_micros(draining[189]) <= stall.budget(Duration::from_millis(250)),
            "draining p95 exceeded 250 ms plus host stall {:?}",
            stall.worst()
        );
        assert!(
            Duration::from_micros(draining[197]) <= stall.budget(Duration::from_secs(1)),
            "draining p99 exceeded one second plus host stall {:?}",
            stall.worst()
        );
        // Read the chosen version's state without migrating a live baseline.
        let store = rusqlite::Connection::open_with_flags(
            broker.home.join("state.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        if round == 3 {
            let results: i64 = store.query_row("SELECT COUNT(*) FROM messages WHERE role='tool_result' AND name='fixture_tool'", [], |r| r.get(0)).unwrap();
            let session_writes: i64 = store
                .query_row(
                    "SELECT COUNT(*) FROM events WHERE kind='runtime_session'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                results, 3000,
                "all dense native tool results were journaled"
            );
            assert_eq!(
                session_writes, 15,
                "unchanged frame identities cannot flood the SQLite writer"
            );
            eprintln!("LOAD_DENSE tool_results={results} session_writes={session_writes}");
        }
        let terminal_delay: f64 = store.query_row("SELECT MAX(a.finished_at-(SELECT MAX(e.at) FROM events e WHERE e.agent_id=a.id AND e.kind='process_cleanup')) FROM agents a", [], |r| r.get(0)).unwrap();
        assert!(
            terminal_delay.is_finite()
                && terminal_delay <= stall.budget(Duration::from_secs(1)).as_secs_f64(),
            "cleanup to terminal exceeded one second plus host stall {:?}: {terminal_delay}",
            stall.worst()
        );
        eprintln!(
            "LOAD_TERMINAL round={round} cleanup_to_terminal_max_ms={} home={}",
            terminal_delay * 1000.0,
            broker.home.display()
        );
        assert_eq!(
            store
                .query_row(
                    "SELECT COUNT(*) FROM attempts WHERE ownership_active=1",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        let bad: i64=store.query_row("SELECT COUNT(*) FROM attempts WHERE cleanup_proof_json IS NULL OR json_extract(cleanup_proof_json,'$.confirmed') IS NOT 1 OR json_extract(cleanup_proof_json,'$.group_gone') IS NOT 1 OR json_extract(cleanup_proof_json,'$.descendants_gone') IS NOT 1",[],|r|r.get(0)).unwrap();
        assert_eq!(
            bad, 0,
            "every owned process/descendant requires real cleanup proof"
        );
        for p in &leaders {
            assert!(
                matches!(
                    agent_run_platform::process::observe(
                        Some(p.pid),
                        Some(&p.token),
                        Some(p.birth)
                    ),
                    agent_run_platform::process::ProcessState::Dead
                        | agent_run_platform::process::ProcessState::Reused
                ),
                "an owned native identity survived or became unobservable"
            );
        }
        assert_eq!(
            client
                .call(
                    "list_agents",
                    Some(json!({"active":true,"limit":50,"offset":0}))
                )
                .await
                .unwrap()["total"],
            0
        );
    }
}

/// Fifteen overlapping owned harnesses lose their initial cleanup observation.
/// The real broker must retain that diagnostic and recover only through fresh
/// process proof; a valid native result never becomes success or a new attempt.
/// Fixture files/processes remain isolated and the synthetic home is retained.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifteen_agents_with_unavailable_cleanup_never_publish_success() {
    let mut broker = Broker::start_with_limit(&[], 20);
    broker.retain_evidence();
    std::fs::write(
        broker.home.join("fixture-cleanup-error-1"),
        "fixture denial",
    )
    .unwrap();
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let mut ids = Vec::new();
    for n in 0..15 {
        let started = client
            .start(&broker.request("fixture:load-barrier", &format!("cleanup-error-{n}")))
            .await
            .unwrap();
        assert!(started.created);
        ids.push(started.agent_id);
    }
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let read = rusqlite::Connection::open_with_flags(
            broker.home.join("state.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let mut stmt = read
            .prepare("SELECT leader_json FROM process_ownership WHERE owner_kind='attempt'")
            .unwrap();
        let roots: Vec<agent_run_platform::process::Identity> = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|raw| serde_json::from_str(&raw.unwrap()).unwrap())
            .collect();
        if roots.len() == 15
            && roots.iter().all(|p| {
                agent_run_platform::process::observe(Some(p.pid), Some(&p.token), Some(p.birth))
                    == agent_run_platform::process::ProcessState::Alive
            })
        {
            break;
        }
        assert!(
            Instant::now() < until,
            "all fifteen actual native identities must be live before release"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    std::fs::write(broker.home.join("fixture-load-release"), "release").unwrap();
    for id in &ids {
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            client.call("wait", Some(json!({"agent_id":id,"timeout_seconds":25}))),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result["status"], "lost", "{result}");
        assert_eq!(
            result["available"], false,
            "unverified initial cleanup cannot seal a successful answer"
        );
    }
    let read = rusqlite::Connection::open_with_flags(
        broker.home.join("state.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let unavailable: i64 = read
        .query_row(
            "SELECT COUNT(*) FROM events WHERE kind='process_cleanup_unavailable'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let attempts: i64 = read
        .query_row("SELECT COUNT(*) FROM attempts", [], |r| r.get(0))
        .unwrap();
    let successes: i64 = read
        .query_row(
            "SELECT COUNT(*) FROM agents WHERE status='succeeded'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!((unavailable, attempts, successes), (15, 15, 0));
    eprintln!(
        "LOAD_UNAVAILABLE_CLEANUP actual_native_leaders=15 original_denials={unavailable} successes={successes} home={}",
        broker.home.display()
    );
}

/// Stable references survive repeated native resumes and old-request replay;
/// exact historical reads remain available through both socket and CLI. Names
/// normalize on start, inherit on resume, can be replaced through MCP and
/// appear in all public list transports; changed-name replays return Conflict.
#[tokio::test]
async fn stable_agent_identity_survives_resume_history_and_concurrent_controls() {
    let broker = Broker::start();
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let mut request = broker.request("fixture:answer", "stable-start");
    request.display_name = Some("  Мария / review  ".into());
    let started = client
        .call("start", Some(serde_json::to_value(request).unwrap()))
        .await
        .unwrap();
    let agent = started["agent_id"].as_str().unwrap().to_owned();
    let mut runs = vec![agent.clone()];
    assert!(started.get("run_id").is_none());
    assert_eq!(started["agent"]["name"], "Мария / review");
    broker.wait_terminal(&runs[0]);
    let parent = agent_run_store::fixture::open(&broker.home)
        .unwrap()
        .get(&agent.parse().unwrap())
        .unwrap();
    assert_eq!(
        parent.status,
        agent_run::domain::Status::Succeeded,
        "{:?}",
        parent.failure_text
    );
    assert!(
        parent.runtime_session_id.is_some(),
        "{:?}",
        parent.failure_text
    );
    let refusal = mcp_tool(
        &broker.home,
        "resume",
        json!({
            "agent_id":agent, "task":"do not admit", "expected_sequence":2,
        }),
    )
    .await;
    assert_eq!(refusal["result"]["isError"], true, "{refusal}");
    assert_eq!(
        refusal["result"]["structuredContent"],
        json!({
            "code":"sequence_mismatch","latest_sequence":1,"latest_status":"succeeded",
        })
    );
    let refused_cli = cli(
        &broker.home,
        &[
            "resume",
            &agent,
            "--task",
            "do not admit",
            "--expected-sequence",
            "2",
        ],
    );
    assert!(!refused_cli.status.success());
    let error: Value = serde_json::from_slice(&refused_cli.stderr).unwrap();
    assert_eq!(error["error"]["type"], "sequence_mismatch");
    assert_eq!(error["error"]["latest_sequence"], 1);
    assert_eq!(error["error"]["latest_status"], "succeeded");
    for number in 1..=2 {
        let mut arguments = json!({
            "agent_id":agent, "task":"fixture:answer",
            "request_id":format!("stable-resume-{number}")
        });
        if number == 1 {
            arguments["expected_sequence"] = json!(1);
        }
        if number == 2 {
            arguments["display_name"] = json!("工程師: next");
        }
        let continued = if number == 2 {
            let reply = mcp_tool(&broker.home, "resume", arguments).await;
            assert_ne!(reply["result"]["isError"], true, "{reply}");
            let identity = reply["result"]["structuredContent"].clone();
            assert_eq!(identity.as_object().unwrap().len(), 2);
            let text = reply["result"]["content"][0]["text"].as_str().unwrap();
            assert!(
                text.contains(&format!("- Agent: 工程師: next (review) · {agent}")),
                "{text}"
            );
            assert!(!text.contains("- Run:"), "{text}");
            identity
        } else {
            let result = client.call("resume", Some(arguments)).await.unwrap();
            assert_eq!(result["agent"]["agent_id"], agent);
            assert_eq!(result["agent"]["name"], "Мария / review");
            result
        };
        assert_eq!(continued["agent_id"], agent);
        assert!(continued.get("run_id").is_none());
        let store = agent_run_store::fixture::open(&broker.home).unwrap();
        let run = agent_run_core::agent_identity::resolve_sequence(
            &store,
            &agent.parse().unwrap(),
            continued["sequence"].as_u64().unwrap() as u32,
        )
        .unwrap()
        .id
        .to_string();
        assert!(!runs.contains(&run));
        broker.wait_terminal(&run);
        runs.push(run);
    }
    let list = client
        .call("list_agents", Some(json!({"agent_id":agent})))
        .await
        .unwrap();
    assert_eq!(list["total"], 1);
    assert_eq!(list["items"][0]["sequence"], 3);
    assert_eq!(list["items"][0]["name"], "工程師: next");
    assert_eq!(list["items"][0]["usage"]["input_tokens"], 2);
    for field in ["usage", "usage_cumulative"] {
        let object = list["items"][0][field].as_object().unwrap();
        for private in ["agent_id", "run_id", "attempt_id", "root_agent_id"] {
            assert!(!object.contains_key(private), "{object:?}");
        }
    }
    let cli_list = cli(&broker.home, &["agents"]);
    assert!(cli_list.status.success(), "{cli_list:?}");
    let cli_page: Value = serde_json::from_slice(&cli_list.stdout).unwrap();
    assert_eq!(cli_page["items"][0]["name"], "工程師: next");
    let mcp_list = mcp_tool(&broker.home, "list_agents", json!({})).await;
    let text = mcp_list["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains(&format!("- 工程師: next (review) · {agent}:")),
        "{text}"
    );
    assert!(text.contains("usage: in 2 out 3"), "{text}");
    let store = agent_run_store::fixture::open(&broker.home).unwrap();
    let native = store
        .get(&runs[0].parse().unwrap())
        .unwrap()
        .runtime_session_id;
    for (index, run) in runs.iter().enumerate() {
        let row = store.get(&run.parse().unwrap()).unwrap();
        assert_eq!(row.root_agent_id.as_str(), agent);
        assert_eq!(row.sequence as usize, index + 1);
        assert_eq!(row.runtime_session_id, native);
        let answer = client
            .call("answer", Some(json!({"agent_id":agent,"run_id":run})))
            .await
            .unwrap();
        assert_eq!(answer["agent_id"], agent);
        assert!(answer.get("run_id").is_none());
        assert_eq!(answer["available"], true);
        let output = cli(&broker.home, &["answer", &agent, "--run-id", run]);
        assert!(output.status.success(), "{output:?}");
        let from_cli: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(from_cli["agent_id"], agent);
        assert!(from_cli.get("run_id").is_none());
    }
    // A delayed retry must return the original child, not append a fourth turn.
    let replay = client
        .call(
            "resume",
            Some(json!({
                "agent_id":agent,"task":"fixture:answer",
                "request_id":"stable-resume-1"
            })),
        )
        .await
        .unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], agent);
    assert_eq!(replay["sequence"], 2);
    assert!(replay.get("run_id").is_none());
    let conflicting = client
        .call(
            "resume",
            Some(json!({
                "agent_id":agent,"task":"different intent",
                "request_id":"stable-resume-1"
            })),
        )
        .await;
    assert!(conflicting.is_err());
    let changed_name = client
        .call(
            "resume",
            Some(json!({
                "agent_id":agent, "task":"fixture:answer",
                "request_id":"stable-resume-1", "display_name":"changed"
            })),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&changed_name, Error::Broker { broker_error_code: Some(code), .. } if code == "RequestConflict"),
        "{changed_name:?}"
    );
    assert_eq!(changed_name.public().kind, "RequestConflict");
    let count: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM agents", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 3);
    let latest = client
        .call("answer", Some(json!({"agent_id":runs[1]})))
        .await
        .unwrap();
    assert_eq!(latest["agent_id"], agent);
    assert!(latest.get("run_id").is_none());

    // A bounded hanging fixture keeps the winner active until explicitly cancelled.
    let other = BrokerClient::new(broker.home.join("api.sock"));
    let first = json!({"agent_id":agent,"task":"fixture:hang","expected_sequence":3,"request_id":"stable-race-a"});
    let second = json!({"agent_id":agent,"task":"fixture:hang","expected_sequence":3,"request_id":"stable-race-b"});
    let (left, right) = tokio::join!(
        client.call("resume", Some(first)),
        other.call("resume", Some(second))
    );
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    let loser = left
        .as_ref()
        .err()
        .or_else(|| right.as_ref().err())
        .unwrap();
    assert_eq!(loser.public().kind, "sequence_mismatch", "{loser:?}");
    assert_eq!(loser.sequence_mismatch().unwrap().0, 4);
    let winner = left.or(right).unwrap();
    assert_eq!(winner["agent_id"], agent);
    let active_run = agent_run_core::agent_identity::resolve_sequence(
        &store,
        &agent.parse().unwrap(),
        winner["sequence"].as_u64().unwrap() as u32,
    )
    .unwrap()
    .id
    .to_string();
    let cancelled = client
        .call("cancel", Some(json!({"agent_id":agent})))
        .await
        .unwrap();
    assert!(cancelled.get("run_id").is_none());
    assert_eq!(cancelled["agent_id"], agent);
    broker.wait_terminal(&active_run);
    let active: i64 = store.conn.query_row(
        "SELECT COUNT(*) FROM agents WHERE status IN ('created','starting','running','cancelling')", [], |row| row.get(0)
    ).unwrap();
    assert_eq!(active, 0);
}

/// Authoritative Quota exhaustion and a disabled sole account are refused with
/// their exact public codes through real CLI, MCP and socket dispatch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_codes_survive_every_public_transport() {
    let quota = FakeQuota::start(true);
    let broker = Broker::start();
    quota.configure(&broker);
    // Run presents no quota; the authoritative exhaustion still refuses admission.
    broker.assert_refused("quota_exhausted").await;

    assert!(
        cli(&broker.home, &["accounts", "disable", "acct-work"])
            .status
            .success()
    );
    broker.assert_refused("no_eligible_account").await;
    // One fresh Quota read per refused admission (CLI, MCP and socket).
    quota.assert_requested(3);
}

/// A static credential/connection mismatch returns a typed refusal through
/// real CLI, MCP and socket starts before any agent or attempt row exists.
#[tokio::test]
async fn static_launch_preflight_refuses_every_public_transport_without_admission() {
    let broker = Broker::start();
    let path = broker.home.join("config.toml");
    let mut config: toml::Value = toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    config["providers"]["glm-user"]["connection"] = toml::Value::Table(
        [("kind".into(), toml::Value::String("native".into()))]
            .into_iter()
            .collect(),
    );
    std::fs::write(path, toml::to_string(&config).unwrap()).unwrap();
    broker.assert_refused("ValidationError").await;
    let store = agent_run_store::fixture::open(&broker.home).unwrap();
    for table in ["agents", "attempts"] {
        let count: i64 = store
            .conn
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
}

/// Scope failures stay synchronous across CLI, MCP and socket. A rejected
/// batch or continuation does not consume any admission or lineage authority.
#[tokio::test]
async fn launch_scope_refuses_before_admission_across_transports() {
    let broker = Broker::start();
    let workdir = tempfile::tempdir().unwrap();
    let missing = workdir.path().join("missing.sock");
    let socket = missing.to_str().unwrap();
    let request = broker.request("fixture:answer", "scope-check");
    let mut params = serde_json::to_value(&request).unwrap();
    params["sockets"] = json!([missing]);
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let cli = cli(
        &broker.home,
        &[
            "start",
            "--provider",
            "glm-user",
            "--model",
            "fixture",
            "--profile",
            "review",
            "--task",
            "fixture:answer",
            "--workdir",
            broker.home.to_str().unwrap(),
            "--socket",
            socket,
        ],
    );
    assert_eq!(cli.status.code(), Some(2), "{cli:?}");
    assert!(String::from_utf8_lossy(&cli.stderr).contains(socket));
    let mcp = mcp_tool(&broker.home, "start", params.clone()).await;
    assert_eq!(mcp["result"]["isError"], true);
    assert!(
        mcp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(socket)
    );
    let bad_start = client
        .call("start", Some(params.clone()))
        .await
        .unwrap_err();
    assert!(matches!(&bad_start, Error::Validation(_)));
    assert!(bad_start.to_string().contains(socket));
    let mut first = serde_json::to_value(&request).unwrap();
    first.as_object_mut().unwrap().remove("request_id");
    params.as_object_mut().unwrap().remove("request_id");
    let bad_batch = client
        .call(
            "start_batch",
            Some(json!({
                "request_id":"scope-batch", "jobs":[first, params],
            })),
        )
        .await
        .unwrap_err();
    assert!(bad_batch.to_string().contains(socket), "{bad_batch}");
    let store = agent_run_store::fixture::open(&broker.home).unwrap();
    let count: i64 = store
        .conn
        .query_row("SELECT count(*) FROM agents", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    drop(store);
    let parent = client.start(&request).await.unwrap();
    let parent = parent.agent_id.as_str();
    broker.wait_terminal(parent);
    let result = client.call("resume", Some(json!({
        "agent_id":parent, "task":"fixture:answer", "request_id":"scope-resume", "sockets":[missing],
    }))).await.unwrap_err();
    assert!(result.to_string().contains(socket), "{result}");
    let resumed = client
        .call(
            "resume",
            Some(json!({
                "agent_id":parent, "task":"fixture:answer", "request_id":"scope-resume",
            })),
        )
        .await
        .unwrap();
    assert_eq!(resumed["created"], true);
    let resumed_id: String = agent_run_store::fixture::open(&broker.home)
        .unwrap()
        .conn
        .query_row(
            "SELECT id FROM agents WHERE parent_agent_id = ?",
            [parent],
            |row| row.get(0),
        )
        .unwrap();
    broker.wait_terminal(&resumed_id);
}

/// The real launcher hands the generated temp environment and facts prefix to
/// the native child, with task override and a soft scratch-conflict diagnosis.
#[tokio::test]
async fn launch_scope_reaches_the_worker_environment_and_brief() {
    let broker = Broker::start();
    let workdir = tempfile::tempdir().unwrap();
    let workdir = workdir.path().canonicalize().unwrap();
    let profile = broker.home.join("profiles/review.md");
    let text = std::fs::read_to_string(&profile).unwrap();
    std::fs::write(&profile, text.replace("write = false", "write = true")).unwrap();
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let mut request = broker.request("fixture:launch-facts", "launch-facts");
    request.write = true;
    request.workdir = workdir.clone();
    let result = client.start(&request).await.unwrap();
    broker.wait_terminal(&result.agent_id);
    let observation = || {
        serde_json::from_slice::<Value>(&std::fs::read(workdir.join("launch-facts.json")).unwrap())
            .unwrap()
    };
    let observed = observation();
    // Each agent gets its own Run-created leaf below the workspace scratch.
    let scratch = workdir.join(".scratch");
    let leaf = scratch.join(&result.agent_id);
    for key in ["tmpdir", "tmp", "temp"] {
        assert_eq!(observed[key], json!(leaf));
    }
    assert!(
        observed["brief"]
            .as_str()
            .unwrap()
            .starts_with("## Sandbox facts")
    );
    assert!(
        observed["brief"]
            .as_str()
            .unwrap()
            .contains("Git commit: no")
    );

    std::fs::remove_dir_all(&scratch).unwrap();
    std::os::unix::fs::symlink(&broker.home, &scratch).unwrap();
    request.request_id = Some("launch-facts-warning".into());
    let result = client.start(&request).await.unwrap();
    assert!(
        result
            .warnings
            .iter()
            .any(|text| text.contains("repair .scratch"))
    );
    broker.wait_terminal(&result.agent_id);
    let custom = workdir.join("task-tmp");
    std::fs::create_dir(&custom).unwrap();
    request.request_id = Some("launch-facts-override".into());
    request.tmpdir = Some(custom.clone());
    let result = client.start(&request).await.unwrap();
    broker.wait_terminal(&result.agent_id);
    assert_eq!(observation()["tmpdir"], json!(custom));
}

/// A real broker whose committed capacity revision moves between every
/// ranking and submission (test-fixtures seam) spends its stale-retry
/// budget; the contention verdict `selection_busy` keeps its exact class on
/// the CLI, MCP and socket clients, and nothing is admitted.
#[tokio::test]
async fn selection_busy_survives_every_public_transport() {
    let broker = Broker::start_with(&[("AGENT_RUN_FIXTURE_ALWAYS_STALE", "1")]);
    broker.assert_refused("selection_busy").await;
    let admitted: i64 = agent_run_store::fixture::open(&broker.home)
        .unwrap()
        .conn
        .query_row("SELECT COUNT(*) FROM agents", [], |row| row.get(0))
        .unwrap();
    assert_eq!(admitted, 0);
}

/// A role profile that is a symlink escaping the configured profile root is
/// refused with the typed `PathEscapeError` class on the CLI, MCP and socket
/// clients alike (never collapsed into `ValidationError`), without echoing
/// the escaped target; an ordinary malformed argument stays
/// `ValidationError`.
#[tokio::test]
async fn profile_symlink_escape_keeps_path_escape_error_on_every_transport() {
    let broker = Broker::start();
    let outside = tempfile::tempdir().unwrap();
    let target = outside.path().join("escaped-profile.md");
    std::fs::copy(broker.home.join("profiles/review.md"), &target).unwrap();
    std::fs::remove_file(broker.home.join("profiles/review.md")).unwrap();
    std::os::unix::fs::symlink(&target, broker.home.join("profiles/review.md")).unwrap();
    broker.assert_refused("PathEscapeError").await;
    let output = cli(
        &broker.home,
        &[
            "start",
            "--provider",
            "glm-user",
            "--model",
            "fixture",
            "--profile",
            "review",
            "--task",
            "fixture:answer",
            "--workdir",
            broker.home.to_str().unwrap(),
        ],
    );
    let shown = String::from_utf8_lossy(&output.stderr);
    assert!(!shown.contains(outside.path().to_str().unwrap()), "{shown}");
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let malformed = client
        .call("start", Some(json!({"provider":"glm-user","bogus":true})))
        .await
        .unwrap_err();
    assert!(matches!(malformed, Error::Validation(_)), "{malformed:?}");
    assert_eq!(malformed.public().kind, "ValidationError");
}

/// One isolated broker and real raw MCP exchanges prove the advertised
/// orchestrator tools, filtered guidance and typed errors, that the removed
/// quota reads are unknown on MCP, socket and CLI, that socket-only service
/// methods stay off MCP discovery but on the socket `tools` listing, and that
/// no routing read contacts Quota or launches provider turns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consolidated_routing_discovery_and_legacy_aliases_work_live() {
    let quota = FakeQuota::start(false);
    let broker = Broker::start();
    quota.configure(&broker);
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let store = agent_run_store::fixture::open(&broker.home).unwrap();
    let broker_info = client.call("_mcp_info", None).await.unwrap();
    assert_eq!(broker_info["product_version"], env!("CARGO_PKG_VERSION"));
    let discovery = mcp_request(&broker.home, "2026-07-28", "tools/list", json!({})).await;
    assert_eq!(discovery["result"]["tools"], broker_info["tools"]);
    let resume = discovery["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "resume")
        .unwrap();
    assert_eq!(
        resume["inputSchema"]["properties"]["recover_after_crash"]["type"],
        "boolean"
    );
    let legacy_discovery = mcp_request(&broker.home, "2025-06-18", "tools/list", json!({})).await;
    assert_eq!(
        legacy_discovery["result"]["tools"],
        discovery["result"]["tools"]
    );
    let tools = discovery["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 12, "{discovery}");
    assert_eq!(tools.len(), agent_run_domain::tools_json().len());
    let socket_only = [
        "status",
        "batch_receipt",
        "capabilities",
        "transcript_exact",
        "initial_task",
        "answer_chunk",
        "agent_integration",
        "history_pins_list",
        "history_pins_release",
        "tier_rows",
        "start_selected",
        "selected_start",
        "model_choices_list",
        "selection_examples",
    ];
    for name in ["models", "capacity_order", "limits", "history_pins"]
        .iter()
        .chain(&socket_only)
    {
        assert!(!tools.iter().any(|tool| tool["name"] == *name), "{name}");
    }
    let socket_tools = client.call("tools", Some(json!({}))).await.unwrap();
    let socket_tools = socket_tools.as_array().unwrap();
    assert_eq!(socket_tools.len(), tools.len() + socket_only.len());
    let start_schema = |tools: &[Value]| {
        tools
            .iter()
            .find(|tool| tool["name"] == "start_batch")
            .unwrap()["outputSchema"]
            .clone()
    };
    assert!(
        start_schema(tools)["properties"]
            .get("release_token")
            .is_none()
    );
    assert!(
        start_schema(socket_tools)["properties"]
            .get("release_token")
            .is_some()
    );
    for name in socket_only {
        let entry = socket_tools
            .iter()
            .find(|tool| tool["name"] == name)
            .unwrap_or_else(|| panic!("{name} missing from socket tools"));
        assert_eq!(entry["surface"], "socket", "{name}");
    }
    let filtered_cli = cli(
        &broker.home,
        &[
            "delegation-guide",
            "--provider",
            "glm-user",
            "--model",
            "fixture",
            "--profile",
            "review",
        ],
    );
    assert!(filtered_cli.status.success(), "{filtered_cli:?}");
    let guide = String::from_utf8(filtered_cli.stdout).unwrap();
    assert!(guide.contains("fixture") && guide.contains("review"));
    let unknown_cli = cli(&broker.home, &["delegation-guide", "--model", "missing"]);
    assert!(!unknown_cli.status.success());
    let error: Value = serde_json::from_slice(&unknown_cli.stderr).unwrap();
    assert_eq!(error["error"]["type"], "ValidationError", "{error}");
    for protocol in ["2025-06-18", "2026-07-28"] {
        let call = |name: &str, arguments: Value| {
            mcp_request(
                &broker.home,
                protocol,
                "tools/call",
                json!({"name":name,"arguments":arguments}),
            )
        };
        let guide = call(
            "delegation_guide",
            json!({"provider":"glm-user","model":"fixture","profile":"review"}),
        )
        .await;
        assert_eq!(guide["result"]["isError"], false, "{protocol}: {guide}");
        let text = guide["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("fixture") && text.contains("review"));
        for private in [
            "acct-work",
            "synthetic-token",
            "gateway.example",
            "FAKE_TOKEN",
        ] {
            assert!(!text.contains(private), "{private}: {text}");
        }
        for key in ["provider", "model", "profile"] {
            let bad = call("delegation_guide", json!({key:"missing"})).await;
            assert_eq!(bad["result"]["isError"], true, "{protocol}: {bad}");
            assert!(
                bad["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("ValidationError")
            );
        }
        for method in [
            "models",
            "capacity_order",
            "limits",
            "status",
            "capabilities",
        ] {
            let refused = call(method, json!({})).await;
            assert!(refused.get("result").is_none(), "{protocol}: {refused}");
            assert_eq!(refused["error"]["code"], -32602, "{protocol}: {refused}");
        }
    }
    for (method, command) in [
        ("models", &["models"][..]),
        ("capacity_order", &["capacity", "order"][..]),
        ("limits", &["limits"][..]),
    ] {
        let removed = client.call(method, Some(json!({}))).await.unwrap_err();
        assert!(
            removed.to_string().contains("method not found"),
            "{removed}"
        );
        assert!(!cli(&broker.home, command).status.success(), "{command:?}");
    }
    let agents: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM agents", [], |row| row.get(0))
        .unwrap();
    assert_eq!(agents, 0, "read-only smoke must not launch provider turns");
    assert_eq!(quota.requested(), 0, "routing reads never contact Quota");
}

/// The delegation guide is one plain-text result on every public transport:
/// the private socket envelope carries the dispatcher's JSON string, MCP
/// exposes that string as real text content with no structured placeholder
/// and no JSON quoting, and the CLI prints the text itself with a normal
/// newline. Strict argument validation holds on the wire, and no account,
/// credential, or endpoint identity appears in the text.
#[tokio::test]
async fn delegation_guide_is_plain_text_on_every_public_transport() {
    let broker = Broker::start();
    let client = BrokerClient::new(broker.home.join("api.sock"));
    let guide = client
        .call("delegation_guide", Some(json!({})))
        .await
        .unwrap();
    let text = guide.as_str().expect("guide result is a string").to_owned();
    assert!(
        text.contains("provider glm-user (harness claude-code)"),
        "{text}"
    );
    assert!(text.contains("  - fixture\n"), "{text}");
    assert!(!text.contains("quota unknown"), "{text}");
    assert!(
        text.contains("provider glm-user (harness claude-code) — all models admit: review"),
        "{text}"
    );
    for private in [
        "acct-work",
        "synthetic-token",
        "gateway.example",
        "FAKE_TOKEN",
    ] {
        assert!(!text.contains(private), "{private} leaked: {text}");
    }
    let strict = client
        .call("delegation_guide", Some(json!({"unexpected": true})))
        .await
        .unwrap_err();
    assert_eq!(strict.public().kind, "ValidationError");

    let output = cli(&broker.home, &["delegation-guide"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{text}\n"),
        "CLI prints the text itself, not JSON"
    );

    let mut mcp = Command::new(env!("CARGO_BIN_EXE_agent-run"))
        .arg("--home")
        .arg(&broker.home)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut input = mcp.stdin.take().unwrap();
    for message in [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"0"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"delegation_guide","arguments":{}}}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"delegation_guide","arguments":{"unexpected":true}}}),
    ] {
        writeln!(input, "{message}").unwrap();
    }
    input.flush().unwrap();
    let mut replies = BufReader::new(mcp.stdout.take().unwrap());
    // rmcp serves requests concurrently, so the locally-rejected strict call
    // can reply before the broker-backed guide call: match by id, not order.
    let mut call = Value::Null;
    let mut strict_reply = Value::Null;
    for _ in 0..3 {
        let mut line = String::new();
        replies.read_line(&mut line).unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        match reply["id"].as_i64() {
            Some(2) => call = reply,
            Some(3) => strict_reply = reply,
            _ => {}
        }
        if !call.is_null() && !strict_reply.is_null() {
            break;
        }
    }
    drop(input);
    let _ = mcp.wait();
    assert_eq!(call["id"], 2);
    assert_eq!(call["result"]["isError"], false, "{call}");
    assert_eq!(call["result"]["content"][0]["type"], "text", "{call}");
    assert_eq!(call["result"]["content"][0]["text"], text, "{call}");
    assert!(
        call["result"].get("structuredContent").is_none(),
        "no structured mirror: {call}"
    );
    assert_eq!(strict_reply["id"], 3);
    assert_eq!(strict_reply["result"]["isError"], true, "{strict_reply}");
    assert!(
        strict_reply["result"]["content"][0]["text"]
            .as_str()
            .is_some_and(|line| line.contains("ValidationError")),
        "{strict_reply}"
    );
    assert!(
        strict_reply["result"].get("structuredContent").is_none(),
        "{strict_reply}"
    );
}

/// Exact libtest name of a test defined in this module: integration tests run as
/// modules of the crate's single `it` binary, so the name carries the module path.
fn exact_test(name: &str) -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{name}"),
        None => name.to_owned(),
    }
}
