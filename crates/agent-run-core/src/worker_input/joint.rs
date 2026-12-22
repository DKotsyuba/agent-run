//! Joint test of Bridge instructions with a real Agent Bridge daemon.
//!
//! The real `bridge-native-daemon` and `bridge-hook`, the real broker pass, the
//! real writer and the real harness loops run together. Only the harnesses are
//! synthetic: `tests/fixtures/active_host.py` plays Claude Code, Codex and
//! OpenCode, reports its turns through the real hook and calls no model.
//!
//! The test is ignored because it needs Bridge binaries. Set
//! `AGENT_RUN_JOINT_BRIDGE` to the directory that holds `bridge-native-daemon`
//! and `bridge-hook`. Bridge runs an owner only from an executable that group and
//! others cannot write, so this test binary must not be group-writable either.
//! `AGENT_RUN_JOINT_SOCKETS` may name an empty private directory of at most 64
//! bytes for the Unix sockets; without it the temporary directory is used.

#[path = "../../tests/common/active_host.rs"]
mod active_host;

use super::*;
use crate::{
    integration::tests::{admit, record_native},
    writer_test_harness::{Harness, block_on, prepare_supervisor},
};
use active_host::{HOSTS, Host, plan};
use agent_run_adapters::{EngineResult, provider::ProviderLaunchPlan};
use agent_run_domain::HarnessId;
use agent_run_store::{Store, worker_input};
use std::{
    fs,
    future::Future,
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::PathBuf,
    process::{Child, Command, Stdio},
};

/// Longest wait for one observable step of a real daemon and a synthetic host.
const STEP: Duration = Duration::from_secs(30);
/// Pause after which something that must not happen is taken not to happen.
const QUIET: Duration = Duration::from_secs(4);

/// Creates a directory only this user can enter.
fn private(path: &Path) {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

/// Writes a file only this user can read.
fn secret(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

/// One running `bridge-native-daemon` with a producer and an observer grant.
struct Daemon {
    /// The daemon process, killed on drop.
    child: Child,
    /// Database, credentials, configuration and log.
    state: tempfile::TempDir,
    /// Directory of the sockets.
    sockets: PathBuf,
    /// Keeps a generated socket directory alive.
    _generated: Option<tempfile::TempDir>,
    /// Directory of the built binaries.
    binaries: PathBuf,
}

impl Daemon {
    /// Starts the daemon and waits until both of its sockets accept.
    fn start() -> Self {
        let binaries = PathBuf::from(
            std::env::var_os("AGENT_RUN_JOINT_BRIDGE")
                .expect("AGENT_RUN_JOINT_BRIDGE names the directory of the Bridge binaries"),
        );
        let executable = std::env::current_exe().unwrap();
        assert_eq!(
            fs::metadata(&executable).unwrap().mode() & 0o022,
            0,
            "Bridge refuses a group-writable owner; run: chmod go-w {}",
            executable.display()
        );
        let generated = std::env::var_os("AGENT_RUN_JOINT_SOCKETS")
            .is_none()
            .then(|| tempfile::tempdir().unwrap());
        let sockets = generated.as_ref().map_or_else(
            || PathBuf::from(std::env::var_os("AGENT_RUN_JOINT_SOCKETS").unwrap()),
            |directory| directory.path().to_owned(),
        );
        private(&sockets);
        let sockets = sockets.canonicalize().unwrap();
        private(&sockets.join("c"));
        private(&sockets.join("o"));
        let state = tempfile::tempdir().unwrap();
        private(state.path());
        secret(
            &state.path().join("producer"),
            "synthetic-producer-token-0123456789",
        );
        secret(
            &state.path().join("observer"),
            "synthetic-observer-token-0123456789",
        );
        let kinds = InputKind::ALL.map(InputKind::event_kind);
        let scopes = r#"["local/claude-code/joint","local/codex/joint","local/opencode/joint"]"#;
        let harnesses: String = [("ClaudeCode", true), ("Codex", true), ("OpenCode", false)]
            .map(|(name, inject)| {
                format!("[[adapters.harnesses]]\nharness='{name}'\nnamespace='joint'\ninject={inject}\nmessage=true\nexecutable_markers=['python']\n")
            })
            .concat();
        let config = format!(
            "database='{database}'\nsocket='{core}'\n[limits]\nmax_admitted_events=1000\n\
             [[grant]]\ntoken='synthetic-producer-token-0123456789'\npublisher='agent-run'\nrecipients=['*']\nkinds={kinds:?}\nmodes=['message','inject']\npolicies=['keep_all']\n\
             [grant.producer_v1]\ndirect_address=true\ndelivery_scopes=true\nnative_scopes={scopes}\n\
             [[grant]]\ntoken='synthetic-observer-token-0123456789'\npublisher='agent-run-observer'\nrecipients=['*']\nkinds={kinds:?}\nmodes=['message']\npolicies=['keep_all']\n\
             [grant.producer_v1]\nhost_observations=true\nnative_scopes={scopes}\n\
             [adapters]\nchannel='{channel}'\nhost_id='local'\n{harnesses}",
            database = state.path().join("bridge.db").display(),
            core = sockets.join("s.sock").display(),
            channel = sockets.join("c/c.sock").display(),
        );
        secret(&state.path().join("daemon.toml"), &config);
        let log = fs::File::create(state.path().join("daemon.log")).unwrap();
        let child = Command::new(binaries.join("bridge-native-daemon"))
            .arg(state.path().join("daemon.toml"))
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let daemon = Self {
            child,
            state,
            sockets,
            _generated: generated,
            binaries,
        };
        let deadline = Instant::now() + STEP;
        while !daemon.core().exists() || !daemon.channel().exists() {
            assert!(Instant::now() < deadline, "no sockets: {}", daemon.log());
            std::thread::sleep(Duration::from_millis(20));
        }
        daemon
    }

    /// Producer socket.
    fn core(&self) -> PathBuf {
        self.sockets.join("s.sock")
    }

    /// Native registration socket.
    fn channel(&self) -> PathBuf {
        self.sockets.join("c/c.sock")
    }

    /// What the daemon printed.
    fn log(&self) -> String {
        fs::read_to_string(self.state.path().join("daemon.log")).unwrap_or_default()
    }
}

impl Drop for Daemon {
    /// Stops the daemon and removes what it left in a caller's socket directory.
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(self.sockets.join("c"));
        let _ = fs::remove_dir_all(self.sockets.join("o"));
        for name in ["s.sock", "s.sock.lock"] {
            let _ = fs::remove_file(self.sockets.join(name));
        }
    }
}

/// One admitted worker of a Bridge launch with its synthetic host.
struct Worker {
    /// Harness under test.
    host: Host,
    /// Run home and the host's working directory.
    home: tempfile::TempDir,
    /// The execution.
    id: AgentId,
    /// Launch plan the loops check the host against.
    plan: ProviderLaunchPlan,
    /// The host.
    process: Process,
    /// The supervisor's storage.
    persist: Persist,
    /// Writer behind the supervisor and the broker.
    writer: Harness,
}

impl Worker {
    /// Admits a run, starts its host and prepares what the supervisor prepares.
    async fn start(daemon: &Daemon, host: Host) -> Self {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        agent_run_store::fixture::initialize(&root).unwrap();
        fs::create_dir_all(root.join("profiles")).unwrap();
        fs::write(root.join("profiles/code.md"), "+++\nrevision='1'\nwrite=false\nnetwork=false\nallow_external_read_roots=false\nskills=[]\nmcp=[]\nrequired_constraints=[]\n+++\nCode.\n").unwrap();
        let (harness, name, store_key, store_name) = match host {
            Host::Claude => (
                HarnessId::ClaudeCode,
                "claude-code",
                "CLAUDE_CONFIG_DIR",
                "claude-store",
            ),
            Host::Codex => (HarnessId::Codex, "codex", "CODEX_HOME", "codex-store"),
            Host::OpenCode => (
                HarnessId::OpenCode,
                "opencode",
                "OPENCODE_DB",
                "opencode-store",
            ),
        };
        let h = root.display();
        let (protocol, family) = match host {
            Host::Claude => ("messages", "anthropic"),
            Host::Codex => ("responses", "openai"),
            Host::OpenCode => ("openai", "anthropic"),
        };
        let native = if host == Host::OpenCode {
            "opencode_provider='prov'\n"
        } else {
            ""
        };
        let native_model = if host == Host::OpenCode {
            "native_model='prov/model'\n"
        } else {
            ""
        };
        fs::write(
            root.join("config.toml"),
            format!(
                "schema_version=2\n[harnesses.codex]\nbinary='/usr/bin/true'\nhome='{h}/codex'\n[harnesses.claude-code]\nbinary='/usr/bin/true'\nhome='{h}/claude'\n[harnesses.opencode]\nbinary='/usr/bin/true'\nhome='{h}/opencode'\n[providers.p]\nharness='{name}'\n{native}connection={{kind='custom',endpoint='https://example.invalid/api',protocol='{protocol}'}}\nauth_family='{family}'\nlimits_source='none'\n[[providers.p.models]]\nid='fixture'\n{native_model}[[providers.p.bindings]]\nlabel='test'\naccount='test-account'\n\
                 [delivery.bridge]\nregistration_socket={channel:?}\ncore_socket={core:?}\ntoken_file={token:?}\nobservation_token_file={observer:?}\nhost_id='local'\nclaude_store='joint'\ncodex_store='joint'\nopencode_store='joint'\n",
                channel = daemon.channel(),
                core = daemon.core(),
                token = daemon.state.path().join("producer"),
                observer = daemon.state.path().join("observer"),
            ),
        )
        .unwrap();
        let store_directory = root.join(store_name);
        private(&store_directory);
        let mut plan = plan(host, &root, &daemon.sockets.join("o"));
        let environment = &mut plan.launch.environment;
        let channel = daemon.channel().display().to_string();
        environment.insert(native_owner::SETTINGS[0].into(), channel.clone());
        environment.insert(
            "BRIDGE_HOOK".into(),
            daemon.binaries.join("bridge-hook").display().to_string(),
        );
        environment.insert("BRIDGE_HOOK_CHANNEL".into(), channel);
        let store_value = if host == Host::OpenCode {
            store_directory.join("opencode.db")
        } else {
            store_directory.clone()
        };
        environment.insert(store_key.into(), store_value.display().to_string());
        let process = Process::spawn(&plan.launch).unwrap();
        let leader = process.owner.leader.clone().unwrap();

        let (mut store, admitted) = admit(&root, "fixture", family);
        let id = admitted.agent_id.clone();
        record_native(
            &mut store,
            &id,
            &admitted.attempt_id,
            leader.pid,
            harness,
            &store_directory,
            None,
        );
        store
            .event(&id, worker_input::ROUTE_EVENT, &json!({"route":"bridge"}))
            .unwrap();
        let prep = prepare_supervisor(&mut store, &id);
        drop(store);
        let writer = Harness::start(&root);
        let persist = writer.supervisor(&root, prep, &id).await;
        Self {
            host,
            home,
            id,
            plan,
            process,
            persist,
            writer,
        }
    }

    /// Runs the harness loop and the broker beside `drive`. With `kill` both are
    /// dropped as soon as `drive` returns, as when the supervisor dies.
    async fn run<F: Future<Output = ()>>(
        &mut self,
        daemon: &Daemon,
        kill: bool,
        drive: impl FnOnce(Driver) -> F,
    ) -> Option<crate::Result<EngineResult>> {
        let root = self.home.path().canonicalize().unwrap();
        let row = agent_run_store::fixture::open(&root)
            .unwrap()
            .get(&self.id)
            .unwrap();
        let driver = Driver {
            host: self.host,
            home: root.clone(),
            id: self.id.clone(),
            log: daemon.state.path().join("daemon.log"),
        };
        let service = Service::new(root.clone()).with_writer(self.writer.broker());
        let app_home = root.join("codex-home");
        let role = self.plan.profile.clone();
        let (process, persist) = (&mut self.process, &mut self.persist);
        let (plan, host) = (&self.plan, self.host);
        let engine = async {
            match host {
                Host::Claude => {
                    let first = json!({"type":"user","uuid":"first","message":{"role":"user","content":[{"type":"text","text":"fixture task"}]}});
                    crate::stream::run(process, persist, &row, &row, Some(&format!("{first}\n")))
                        .await
                }
                Host::Codex => {
                    crate::codex::run(
                        process,
                        persist,
                        &row,
                        &row,
                        &plan.runtime,
                        &role,
                        &app_home,
                    )
                    .await
                }
                Host::OpenCode => {
                    crate::opencode::run(process, persist, &row, &row, plan, &root).await
                }
            }
        };
        let broker = async {
            let mut broker = InputBroker::default();
            loop {
                broker.tick(&service).await.unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let limit = Duration::from_secs(240);
        // A loop that fails early would otherwise show only as a missing step.
        let engine = async {
            let result = engine.await;
            if let Err(error) = &result {
                eprintln!("the {host:?} loop failed: {error}");
            }
            result
        };
        let work = async {
            if kill {
                return tokio::select! {
                    result = engine => panic!("the loop ended first: {:?}", result.err()),
                    () = drive(driver) => None,
                };
            }
            Some(tokio::join!(engine, drive(driver)).0)
        };
        tokio::select! {
            () = broker => unreachable!("the broker loop never ends"),
            result = tokio::time::timeout(limit, work) => result.expect("harness run"),
        }
    }

    /// Stops the host.
    async fn stop(mut self) {
        let proof = self
            .process
            .owner
            .cleanup(Duration::from_secs(2))
            .await
            .unwrap();
        assert!(proof.confirmed && proof.group_gone);
        self.process.reap().await;
    }
}

/// The orchestrator's view and the test's hand on the synthetic host.
struct Driver {
    /// Harness under test.
    host: Host,
    /// Run home and host directory.
    home: PathBuf,
    /// The execution.
    id: AgentId,
    /// The daemon's log.
    log: PathBuf,
}

impl Driver {
    /// Opens the store as a separate caller.
    fn store(&self) -> Store<'static> {
        agent_run_store::fixture::open(&self.home).unwrap()
    }

    /// Queues one instruction as the orchestrator or a service does.
    fn enqueue(&self, payload: Value) -> i64 {
        self.store().enqueue(&self.id, "steer", &payload).unwrap()["command_id"]
            .as_i64()
            .unwrap()
    }

    /// Queues one orchestrator steer.
    fn steer(&self, text: &str) -> i64 {
        self.enqueue(json!({"text":text}))
    }

    /// Current receipt of one command.
    fn receipt(&self, command: i64) -> Value {
        worker_input::receipt(&self.store().conn, &self.id, command).unwrap()
    }

    /// Every input the host took, natively or from a hook, that holds `marker`.
    fn taken(&self, marker: &str) -> Vec<Value> {
        fs::read_to_string(self.home.join("inputs"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|row| row["text"].as_str().is_some_and(|t| t.contains(marker)))
            .collect()
    }

    /// Everything that explains a failed step.
    fn evidence(&self) -> String {
        format!(
            "{:?}\nlifecycle: {:?}\ncommands: {:?}\ninputs:\n{}\ndaemon:\n{}",
            self.host,
            self.store().worker_lifecycle_view(&self.id).unwrap(),
            self.store()
                .conn
                .prepare("SELECT id||' '||state||' '||COALESCE(result_json,'')||' '||COALESCE(json_extract(payload_json,'$.bridge.delivery'),'') FROM commands ORDER BY id")
                .unwrap()
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap(),
            fs::read_to_string(self.home.join("inputs")).unwrap_or_default(),
            fs::read_to_string(&self.log).unwrap_or_default(),
        )
    }

    /// Polls a condition.
    async fn until(&self, what: &str, mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + STEP;
        while !ready() {
            assert!(
                Instant::now() < deadline,
                "did not reach {what}: {}",
                self.evidence()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits until the host has started the task.
    async fn working(&self) {
        self.until("task", || self.home.join("inputs").exists())
            .await;
    }

    /// Ends native turns until the host runs none and the loop reports an idle worker.
    async fn go_idle(&self) {
        let phase = || {
            !self.home.join("busy").exists()
                && self
                    .store()
                    .worker_lifecycle_view(&self.id)
                    .unwrap()
                    .is_some_and(|view| view["phase"] == "idle")
        };
        let deadline = Instant::now() + STEP;
        loop {
            if phase() {
                // A queued input may start the next turn at once.
                tokio::time::sleep(Duration::from_millis(500)).await;
                if phase() {
                    return;
                }
            }
            assert!(Instant::now() < deadline, "not idle: {}", self.evidence());
            if self.home.join("busy").exists() {
                fs::write(self.home.join("end"), "").unwrap();
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    /// Waits for the end of an instruction and checks that the host took it
    /// exactly once through the owner socket.
    async fn delivered(&self, command: i64, marker: &str) -> Value {
        self.until(marker, || {
            self.receipt(command)["result"]["accepted"] == true
        })
        .await;
        self.until(marker, || !self.taken(marker).is_empty()).await;
        let result = self.receipt(command)["result"].clone();
        // Only the owner socket, with its `source`, records a native protocol.
        assert!(
            result["protocol"].is_string(),
            "{marker} not written by the carrier: {result} {}",
            self.evidence()
        );
        let taken = self.taken(marker);
        assert_eq!(taken.len(), 1, "{marker}: {}", self.evidence());
        taken[0].clone()
    }

    /// Checks that an instruction stays open and reaches nothing.
    async fn held(&self, command: i64, marker: &str) {
        tokio::time::sleep(QUIET).await;
        assert!(
            self.receipt(command)["result"].is_null() && self.taken(marker).is_empty(),
            "{marker} was not held: {}",
            self.evidence()
        );
    }

    /// Publishes the frozen event of `command` as the broker does: again under
    /// its own id, as after a lost reply, or as a new event named `renamed` in
    /// the same scope, as a pass working on an old snapshot would.
    fn publish(
        &self,
        command: i64,
        renamed: Option<&str>,
    ) -> std::result::Result<(), bridge_sdk::ClientError> {
        let payload: String = self
            .store()
            .conn
            .query_row(
                "SELECT json_extract(payload_json,'$.bridge') FROM commands WHERE id=?",
                [command],
                |row| row.get(0),
            )
            .unwrap();
        let mut input: HandedInput = serde_json::from_str(&payload).unwrap();
        if let Some(event_id) = renamed {
            input.event_id = event_id.into();
        }
        let target = input.delivery.target.clone().expect("published");
        let intent = bridge::input_intent(&input, &target).unwrap();
        let (config, _) = ProviderConfig::load(&self.home).unwrap();
        bridge::publish(&config.delivery.bridge.unwrap(), &intent, false).map(drop)
    }
}

/// Instructions during a turn, waiting for idle, to an idle worker and at the
/// turn boundary, then a repeated publication: the host takes each exactly once.
async fn live_worker(daemon: &Daemon, host: Host) {
    let mut worker = Worker::start(daemon, host).await;
    let result = worker
        .run(daemon, false, async |driver| {
            driver.working().await;
            let during = driver.steer("MARK-during");
            let row = driver.delivered(during, "MARK-during").await;
            assert_eq!(row["active"], true, "{}", driver.evidence());

            // Two instructions of one kind and one of another wait for idle.
            let wait = driver
                .enqueue(json!({"text":"MARK-wait","native_completion":true,"input_kind":"wait"}));
            let jobs = ["MARK-job-one", "MARK-job-two"].map(|text| {
                (
                    driver.enqueue(json!({"text":text,"native_completion":true})),
                    text,
                )
            });
            driver.held(wait, "MARK-wait").await;
            driver.go_idle().await;
            driver.delivered(wait, "MARK-wait").await;
            driver.go_idle().await;
            for (command, marker) in jobs {
                let row = driver.delivered(command, marker).await;
                // No two instructions share one message.
                assert_eq!(
                    row["text"].as_str().unwrap().matches("MARK-").count(),
                    1,
                    "{}",
                    driver.evidence()
                );
                driver.go_idle().await;
            }

            let idle = driver.steer("MARK-idle");
            let row = driver.delivered(idle, "MARK-idle").await;
            assert_eq!(row["active"], false, "{}", driver.evidence());

            // A turn is running again; the steer races its end.
            if driver.host == Host::Codex {
                // The engine refuses the input because no turn takes it any more.
                fs::write(driver.home.join("fault"), "boundary").unwrap();
                let boundary = driver.steer("MARK-boundary");
                driver.held(boundary, "MARK-boundary").await;
                driver.go_idle().await;
                fs::remove_file(driver.home.join("fault")).unwrap();
                driver.delivered(boundary, "MARK-boundary").await;
            } else {
                let boundary = driver.steer("MARK-boundary");
                fs::write(driver.home.join("end"), "").unwrap();
                driver.delivered(boundary, "MARK-boundary").await;
            }

            driver.publish(during, None).unwrap();
            tokio::time::sleep(QUIET).await;
            assert_eq!(
                driver.taken("MARK-during").len(),
                1,
                "{}",
                driver.evidence()
            );
            driver
                .store()
                .enqueue(&driver.id, "cancel", &json!({}))
                .unwrap();
        })
        .await
        .unwrap()
        .unwrap_or_else(|error| panic!("{host:?}: {error}"));
    assert_eq!(
        result.outcome.status,
        agent_run_domain::domain::Status::Cancelled,
        "{host:?}"
    );
    worker.stop().await;
}

/// A supervisor that dies after the native write leaves the instruction as
/// delivered or unknown, and neither Bridge nor the broker writes it again.
async fn dead_supervisor(daemon: &Daemon, host: Host) {
    let mut worker = Worker::start(daemon, host).await;
    let mut command = 0;
    let sent = &mut command;
    let taken = &mut Vec::new();
    let seen = &mut *taken;
    assert!(
        worker
            .run(daemon, true, async |driver| {
                driver.working().await;
                // The host takes the input and never answers. Claude's receipt
                // needs no answer, so its result may be stored before the death.
                fs::write(driver.home.join("fault"), "silent").unwrap();
                *sent = driver.steer("MARK-death");
                driver
                    .until("write", || !driver.taken("MARK-death").is_empty())
                    .await;
                *seen = driver.taken("MARK-death");
            })
            .await
            .is_none()
    );
    assert_eq!(taken.len(), 1, "{host:?}");
    let root = worker.home.path().canonicalize().unwrap();
    {
        let mut store = agent_run_store::fixture::open(&root).unwrap();
        store
            .conn
            .execute(
                "UPDATE agents SET status='failed',finished_at=strftime('%s','now') WHERE id=?",
                [worker.id.as_str()],
            )
            .unwrap();
        store
            .conn
            .execute(
                "UPDATE attempts SET ownership_active=0,finished_at=strftime('%s','now')",
                [],
            )
            .unwrap();
        store.complete_terminal_commands(&worker.id, now()).unwrap();
    }
    let driver = Driver {
        host,
        home: root.clone(),
        id: worker.id.clone(),
        log: daemon.state.path().join("daemon.log"),
    };
    let service = Service::new(root).with_writer(worker.writer.broker());
    let mut broker = InputBroker::default();
    let deadline = Instant::now() + STEP;
    while driver.receipt(command)["result"].is_null() {
        assert!(Instant::now() < deadline, "open: {}", driver.evidence());
        broker.tick(&service).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let result = driver.receipt(command)["result"].clone();
    match host {
        Host::Claude => assert!(
            result["accepted"] == true || result["accepted"].is_null(),
            "{result}"
        ),
        _ => assert_eq!(
            result,
            json!({"accepted":null,"reason":"write_interrupted"}),
            "{}",
            driver.evidence()
        ),
    }
    tokio::time::sleep(QUIET).await;
    broker.tick(&service).await.unwrap();
    assert_eq!(driver.taken("MARK-death").len(), 1, "{}", driver.evidence());
    assert_eq!(driver.receipt(command)["result"], result);
    // The broker closed the ended execution's scope, so nothing new enters it.
    let closed: bool = driver
        .store()
        .conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE agent_id=? AND kind=?)",
            [worker.id.as_str(), worker_input::SCOPE_RETIRED_EVENT],
            |row| row.get(0),
        )
        .unwrap();
    assert!(closed, "{}", driver.evidence());
    let refused = driver
        .publish(command, Some("agent-run.input:late"))
        .unwrap_err();
    assert!(
        format!("{refused:?}").contains("delivery_scope_closed"),
        "{refused:?}"
    );
    worker.stop().await;
}

/// Every harness takes every instruction through a real Bridge exactly once.
///
/// Each scenario has its own daemon: the synthetic hosts all name their session
/// `s`, and Bridge refuses a second live session under one address.
#[test]
#[ignore = "needs real Agent Bridge binaries in AGENT_RUN_JOINT_BRIDGE"]
fn every_harness_through_a_real_bridge() {
    block_on(async {
        for host in HOSTS {
            eprintln!("joint: {host:?} live worker");
            live_worker(&Daemon::start(), host).await;
            eprintln!("joint: {host:?} dead supervisor");
            dead_supervisor(&Daemon::start(), host).await;
        }
    });
}
