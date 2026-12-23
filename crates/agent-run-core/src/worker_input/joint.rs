//! Joint test of Bridge instructions with a real Agent Bridge daemon.
//!
//! The real `bridge-native-daemon` and `bridge-hook`, the real broker pass, the
//! real writer and the real harness loops run together. Only the harnesses are
//! synthetic: `tests/fixtures/active_host.py` plays Claude Code, Codex and
//! OpenCode, reports its turns through the real hook and calls no model. A
//! research-only or managed launch has no hook: there the supervisor's own
//! registration tells Bridge about the session.
//!
//! The test is ignored because it needs Bridge binaries. Set
//! `AGENT_RUN_JOINT_BRIDGE` to the directory that holds `bridge-native-daemon`
//! and `bridge-hook`. Bridge runs an owner only from an executable that group and
//! others cannot write, so this test binary must not be group-writable either.
//! `AGENT_RUN_JOINT_SOCKETS` may name an empty private directory of at most 64
//! bytes for the Unix sockets; without it the temporary directory is used.

#[path = "../../tests/common/active_host.rs"]
mod active_host;
#[path = "../../tests/common/bridge_daemon.rs"]
mod bridge_daemon;

use super::*;
use crate::{
    integration::tests::{admit, record_native},
    process_watches::ProcessWatchSampler,
    writer_test_harness::{Harness, block_on, prepare_supervisor},
};
use active_host::{HOSTS, Host, plan};
use agent_run_adapters::{EngineResult, provider::ProviderLaunchPlan};
use agent_run_domain::{HarnessId, domain::Constraint};
use agent_run_store::{Store, worker_input};
use bridge_daemon::{Daemon, private};
use std::{fs, future::Future, os::unix::fs::MetadataExt, path::PathBuf};

/// Longest wait for one observable step of a real daemon and a synthetic host.
const STEP: Duration = Duration::from_secs(30);
/// Pause after which something that must not happen is taken not to happen.
const QUIET: Duration = Duration::from_secs(4);

/// Starts a private daemon for the synthetic hosts, which are Python processes.
fn daemon() -> Daemon {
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
    let sockets = std::env::var_os("AGENT_RUN_JOINT_SOCKETS").map(PathBuf::from);
    let kinds = InputKind::ALL.map(InputKind::event_kind);
    Daemon::start(binaries, sockets, &kinds, Some("python"))
}

/// Launch class under test.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Launch {
    /// An explicit-finish run with the operator's hooks.
    Ordinary,
    /// The same without an explicit finish: it ends with its turn.
    Legacy,
    /// A research-only role, whose home has no Bridge hook.
    Research,
    /// A managed attempt with its own owner socket for Pool messages.
    Managed,
}

impl Launch {
    /// Whether the supervisor registers the session.
    fn supervised(self) -> bool {
        matches!(self, Self::Research | Self::Managed)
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
    async fn start(daemon: &Daemon, host: Host, launch: Launch) -> Self {
        let explicit_finish = launch != Launch::Legacy;
        let (network, constraints) = match launch {
            Launch::Research => (true, "['research_tools_only']"),
            _ => (false, "[]"),
        };
        let home = tempfile::tempdir().unwrap();
        let root = home.path().canonicalize().unwrap();
        agent_run_store::fixture::initialize(&root).unwrap();
        fs::create_dir_all(root.join("profiles")).unwrap();
        fs::write(root.join("profiles/code.md"), format!("+++\nrevision='1'\nwrite=false\nnetwork={network}\nallow_external_read_roots=false\nskills=[]\nmcp=[]\nrequired_constraints={constraints}\n+++\nCode.\n")).unwrap();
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
                "schema_version=2\n[harnesses.codex]\nbinary='/usr/bin/true'\nhome='{h}/codex'\n[harnesses.claude-code]\nbinary='/usr/bin/true'\nhome='{h}/claude'\n[harnesses.opencode]\nbinary='/usr/bin/true'\nhome='{h}/opencode'\n[providers.p]\nharness='{name}'\n{native}connection={{kind='custom',endpoint='https://example.invalid/api',protocol='{protocol}'}}\nauth_family='{family}'\nlimits_source='none'\n[[providers.p.models]]\nid='fixture'\n{native_model}[[providers.p.bindings]]\nlabel='test'\naccount='test-account'\n{bridge}",
                bridge = daemon.delivery_config(),
            ),
        )
        .unwrap();
        let store_directory = root.join(store_name);
        private(&store_directory);
        let mut plan = plan(host, &root, &daemon.sockets.join("o"));
        let environment = &mut plan.launch.environment;
        let channel = daemon.channel().display().to_string();
        environment.insert(native_owner::SETTINGS[0].into(), channel.clone());
        if !launch.supervised() {
            environment.insert(
                "BRIDGE_HOOK".into(),
                daemon.binaries.join("bridge-hook").display().to_string(),
            );
            environment.insert("BRIDGE_HOOK_CHANNEL".into(), channel);
        }
        let store_value = if host == Host::OpenCode {
            store_directory.join("opencode.db")
        } else {
            store_directory.clone()
        };
        environment.insert(store_key.into(), store_value.display().to_string());
        if launch == Launch::Research {
            research(&mut plan);
        }
        let session = crate::native_owner::supervised(
            &plan.launch.environment,
            &plan.profile,
            launch == Launch::Managed,
            harness,
            fs::metadata(&root).unwrap().uid(),
        );
        assert_eq!(session.is_some(), launch.supervised());
        let mut process = match launch {
            Launch::Managed => {
                Process::spawn_managed(&plan.launch, Some(pool_owner(daemon))).unwrap()
            }
            Launch::Research => {
                for key in native_owner::SETTINGS
                    .into_iter()
                    .chain([native_owner::FEATURES])
                {
                    plan.launch.environment.remove(key);
                }
                Process::spawn(&plan.launch).unwrap()
            }
            Launch::Ordinary | Launch::Legacy => Process::spawn(&plan.launch).unwrap(),
        };
        let leader = process.owner.leader.clone().unwrap();

        let (mut store, admitted) = admit(&root, "fixture", family, explicit_finish);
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
        if let Some(session) = session {
            assert!(session.offered().await, "{}", daemon.log());
            process.native_owner = Some(session.open(&store_directory, &leader, |_| {}).unwrap());
            nothing_entered(leader.pid, launch);
        }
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
        log: PathBuf,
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
            log,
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
            let mut watches = ProcessWatchSampler::default();
            loop {
                watches.tick(&service).await.unwrap();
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

/// Gives the synthetic Codex the controls and worker tools of a research role.
fn research(plan: &mut ProviderLaunchPlan) {
    plan.profile.network = true;
    plan.profile
        .required_constraints
        .insert(Constraint::ResearchToolsOnly);
    let tools: serde_json::Map<String, Value> = agent_run_domain::worker::finish_tools_json(true)
        .into_iter()
        .map(|tool| (tool["name"].as_str().unwrap().into(), json!({})))
        .collect();
    let mut thread: Value = serde_json::from_str(&plan.launch.environment["MODERN"]).unwrap();
    thread["runtimeWorkspaceRoots"] = json!([]);
    let environment = &mut plan.launch.environment;
    environment.insert("MODERN".into(), thread.to_string());
    environment.insert(
        "CATALOG".into(),
        json!({"data":[{"name":"agent_run_worker","runtimeStatus":"connected","tools":tools}],"nextCursor":null}).to_string(),
    );
    environment.insert(
        "CONFIG".into(),
        agent_run_adapters::codex::research_settings(false).to_string(),
    );
}

/// Pool's owner socket of a managed attempt, pinned to the daemon under test.
fn pool_owner(daemon: &Daemon) -> agent_run_adapters::native_owner_v2::Config {
    let route = |id: &str| agent_run_domain::attempt_binding::Route {
        component_store_id: id.into(),
        route_id: id.into(),
        worker_uid: 1000,
    };
    let executable = daemon
        .binaries
        .join("bridge-native-daemon")
        .canonicalize()
        .unwrap();
    let digest = agent_run_platform::fs::sha256(&fs::read(&executable).unwrap());
    agent_run_adapters::native_owner_v2::Config {
        channel: daemon.channel(),
        directory: daemon.sockets.clone(),
        transport: agent_run_config::provider_config::ManagedAttemptTransport {
            run_route: route("run"),
            pool_route: route("pool"),
            bridge_route: route("bridge"),
            producer: "pool".into(),
            pool_socket: "/opt/pool.sock".into(),
            bridge_socket: daemon.channel(),
            bridge_executable: executable,
            bridge_executable_sha256: digest,
            bridge_reader_credential_file: "/opt/reader".into(),
            bridge_reader_credential_sha256: "e".repeat(64),
        },
    }
}

/// Checks that the harness environment names Bridge only by the Pool socket that
/// a managed attempt had before.
fn nothing_entered(harness: i32, launch: Launch) {
    let environment = fs::read(format!("/proc/{harness}/environ")).unwrap();
    let names: Vec<String> = environment
        .split(|byte| *byte == 0)
        .map(|entry| String::from_utf8_lossy(entry).into_owned())
        .filter(|entry| entry.starts_with("BRIDGE_"))
        .map(|entry| entry.split('=').next().unwrap().to_owned())
        .collect();
    let expected: &[&str] = match launch {
        Launch::Managed => &[agent_run_adapters::native_owner_v2::LOCATOR],
        _ => &[],
    };
    assert_eq!(names, expected);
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

    /// Registers a watched process of an earlier boot, which the broker's own
    /// sampler then finds gone and reports. Returns the watch id.
    fn process_gone(&self) -> &'static str {
        const WATCH: &str = "watch_0123456789abcdef0123456789abcdef";
        self.store()
            .conn
            .execute(
                "INSERT INTO process_watches (id,origin_attempt_id,delivery_attempt_id,uid,route_digest,pid,\
                 boot_id,namespace_inode,start_token,started_at_ms,registered_at,next_observation_at,state) \
                 SELECT ?1,id,id,1000,'route',2,'boot','1','linux:boot:123',1000,1,1,'live' \
                 FROM attempts WHERE agent_id=?2",
                [WATCH, self.id.as_str()],
            )
            .unwrap();
        WATCH
    }

    /// The command that reports `watch`, once the sampler queued it.
    async fn process_command(&self, watch: &str) -> i64 {
        let command = || {
            self.store()
                .conn
                .query_row(
                    "SELECT command_id FROM process_watches WHERE id=?",
                    [watch],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap()
        };
        self.until("a process notice", || command().is_some()).await;
        command().unwrap()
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

    /// Like [`Self::delivered`] for an instruction that waits for idle beside others:
    /// Bridge may hand over another one first, whose turn then ends here.
    async fn delivered_when_idle(&self, command: i64, marker: &str) -> Value {
        let deadline = Instant::now() + STEP;
        while self.receipt(command)["result"]["accepted"] != true && Instant::now() < deadline {
            self.go_idle().await;
        }
        self.delivered(command, marker).await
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
        let mut input = self.handed(command);
        if let Some(event_id) = renamed {
            input.event_id = event_id.into();
        }
        let target = input.delivery.target.clone().expect("published");
        let intent = bridge::input_intent(&input, &target).unwrap();
        let (config, _) = ProviderConfig::load(&self.home).unwrap();
        bridge::publish(&config.delivery.bridge.unwrap(), &intent, false).map(drop)
    }

    /// Publishes a message of the foreign producer `stranger` to the session of
    /// `command` and returns Bridge's refusal.
    fn stranger(&self, command: i64) -> String {
        let (config, _) = ProviderConfig::load(&self.home).unwrap();
        let mut config = config.delivery.bridge.unwrap();
        config.token_file = config.token_file.with_file_name("stranger");
        let mut input = self.handed(command);
        input.event_id = "stranger-event".into();
        input.scope = "stranger-scope".into();
        let mut target = input.delivery.target.clone().expect("published");
        target.owner = bridge::owner(&config).unwrap();
        let intent = bridge::input_intent(&input, &target).unwrap();
        format!(
            "{:?}",
            bridge::publish(&config, &intent, false).unwrap_err()
        )
    }

    /// The frozen event of `command`.
    fn handed(&self, command: i64) -> HandedInput {
        let payload: String = self
            .store()
            .conn
            .query_row(
                "SELECT json_extract(payload_json,'$.bridge') FROM commands WHERE id=?",
                [command],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_str(&payload).unwrap()
    }
}

/// Instructions during a turn, waiting for idle, to an idle worker and at the
/// turn boundary, then a repeated publication: the host takes each exactly once.
async fn live_worker(daemon: &Daemon, host: Host, launch: Launch) {
    let mut worker = Worker::start(daemon, host, launch).await;
    let result = worker
        .run(
            daemon.state.path().join("daemon.log"),
            false,
            async |driver| {
                driver.working().await;
                let during = driver.steer("MARK-during");
                let row = driver.delivered(during, "MARK-during").await;
                assert_eq!(row["active"], true, "{}", driver.evidence());
                // A restart warning is urgent too.
                let restart = driver.enqueue(json!({"text":"MARK-restart","input_kind":"restart"}));
                let row = driver.delivered(restart, "MARK-restart").await;
                assert_eq!(row["active"], true, "{}", driver.evidence());

                // A process exit, two instructions of one kind and one of another wait for idle.
                let wait = driver.enqueue(
                    json!({"text":"MARK-wait","native_completion":true,"input_kind":"wait"}),
                );
                let jobs = ["MARK-job-one", "MARK-job-two"].map(|text| {
                    (
                        driver.enqueue(json!({"text":text,"native_completion":true})),
                        text,
                    )
                });
                // Only the Codex loop has process watches.
                let watched = if driver.host == Host::Codex {
                    let watch = driver.process_gone();
                    Some((driver.process_command(watch).await, watch))
                } else {
                    None
                };
                driver.held(wait, "MARK-wait").await;
                if let Some((process, watch)) = watched {
                    driver.held(process, watch).await;
                }
                driver.go_idle().await;
                driver.delivered(wait, "MARK-wait").await;
                driver.go_idle().await;
                for (command, marker) in jobs {
                    let row = driver.delivered_when_idle(command, marker).await;
                    // No two instructions share one message.
                    assert_eq!(
                        row["text"].as_str().unwrap().matches("MARK-").count(),
                        1,
                        "{}",
                        driver.evidence()
                    );
                    driver.go_idle().await;
                }

                if let Some((process, watch)) = watched {
                    driver.delivered_when_idle(process, watch).await;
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

                if launch.supervised() {
                    // Bridge keeps a foreign event out before it has custody of it.
                    let refused = driver.stranger(during);
                    assert!(refused.contains("recipient_restricted"), "{refused}");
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
            },
        )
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
async fn dead_supervisor(daemon: &Daemon, host: Host, launch: Launch) {
    let mut worker = Worker::start(daemon, host, launch).await;
    let mut command = 0;
    let sent = &mut command;
    let taken = &mut Vec::new();
    let seen = &mut *taken;
    assert!(
        worker
            .run(
                daemon.state.path().join("daemon.log"),
                true,
                async |driver| {
                    driver.working().await;
                    // The host takes the input and never answers. Claude's receipt
                    // needs no answer, so its result may be stored before the death.
                    fs::write(driver.home.join("fault"), "silent").unwrap();
                    *sent = driver.steer("MARK-death");
                    driver
                        .until("write", || !driver.taken("MARK-death").is_empty())
                        .await;
                    *seen = driver.taken("MARK-death");
                }
            )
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

/// A `steer` while Bridge is stopped stays pending and unwritten, then the host
/// takes it once after Bridge returns.
async fn bridge_down(daemon: &mut Daemon, host: Host, launch: Launch) {
    let mut worker = Worker::start(daemon, host, launch).await;
    let log = daemon.state.path().join("daemon.log");
    let result = worker
        .run(log, false, async |driver| {
            driver.working().await;
            daemon.stop();
            let command = driver.steer("MARK-down");
            driver
                .until("the outage", || {
                    driver.receipt(command)["waiting"] == "bridge_unavailable"
                })
                .await;
            driver.held(command, "MARK-down").await;
            assert_eq!(
                driver.receipt(command)["state"],
                "pending",
                "{}",
                driver.evidence()
            );
            daemon.restart();
            // Until a hook reports the session again, the restarted Bridge may ask
            // only for a write to an idle worker. A supervisor registers it at once.
            if !launch.supervised() {
                driver.go_idle().await;
            }
            let row = driver.delivered(command, "MARK-down").await;
            assert_eq!(row["active"], launch.supervised(), "{}", driver.evidence());
            tokio::time::sleep(QUIET).await;
            assert_eq!(driver.taken("MARK-down").len(), 1, "{}", driver.evidence());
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
            live_worker(&daemon(), host, Launch::Ordinary).await;
            eprintln!("joint: {host:?} dead supervisor");
            dead_supervisor(&daemon(), host, Launch::Ordinary).await;
            eprintln!("joint: {host:?} Bridge stopped");
            bridge_down(&mut daemon(), host, Launch::Ordinary).await;
        }
    });
}

/// A worker whose home has no Bridge hook gets every instruction through the
/// session that its supervisor registers, and nothing of another producer.
fn supervised_through_a_real_bridge(launch: Launch, host: Host) {
    block_on(async {
        eprintln!("joint: {host:?} {launch:?} live worker");
        live_worker(&daemon(), host, launch).await;
        eprintln!("joint: {host:?} {launch:?} dead supervisor");
        dead_supervisor(&daemon(), host, launch).await;
        eprintln!("joint: {host:?} {launch:?} Bridge stopped");
        bridge_down(&mut daemon(), host, launch).await;
    });
}

/// Research-only Claude Code, whose home has no hook.
#[test]
#[ignore = "needs real Agent Bridge binaries in AGENT_RUN_JOINT_BRIDGE"]
fn research_only_claude_through_a_real_bridge() {
    supervised_through_a_real_bridge(Launch::Research, Host::Claude);
}

/// Research-only Codex, whose home has no hook.
#[test]
#[ignore = "needs real Agent Bridge binaries in AGENT_RUN_JOINT_BRIDGE"]
fn research_only_codex_through_a_real_bridge() {
    supervised_through_a_real_bridge(Launch::Research, Host::Codex);
}

/// Managed Claude Code, beside its owner socket for Pool messages.
#[test]
#[ignore = "needs real Agent Bridge binaries in AGENT_RUN_JOINT_BRIDGE"]
fn managed_claude_through_a_real_bridge() {
    supervised_through_a_real_bridge(Launch::Managed, Host::Claude);
}

/// Managed Codex, beside its owner socket for Pool messages.
#[test]
#[ignore = "needs real Agent Bridge binaries in AGENT_RUN_JOINT_BRIDGE"]
fn managed_codex_through_a_real_bridge() {
    supervised_through_a_real_bridge(Launch::Managed, Host::Codex);
}

/// A Bridge without supervised sessions refuses the offer, so the launch keeps the
/// direct route. `AGENT_RUN_JOINT_OLD_BRIDGE` names the directory of its binaries.
#[test]
#[ignore = "needs the binaries of an earlier Agent Bridge in AGENT_RUN_JOINT_OLD_BRIDGE"]
fn an_earlier_bridge_offers_no_session() {
    let binaries = std::env::var_os("AGENT_RUN_JOINT_OLD_BRIDGE")
        .expect("AGENT_RUN_JOINT_OLD_BRIDGE names the directory of the earlier binaries");
    let sockets = std::env::var_os("AGENT_RUN_JOINT_SOCKETS").map(PathBuf::from);
    let kinds = InputKind::ALL.map(InputKind::event_kind);
    let daemon = Daemon::start(binaries.into(), sockets, &kinds, Some("python"));
    for harness in [HarnessId::Codex, HarnessId::ClaudeCode] {
        let session = supervised_session::Settings {
            channel: daemon.channel(),
            directory: daemon.sockets.join("o"),
            harness,
            producer_uid: fs::metadata(daemon.channel()).unwrap().uid(),
        };
        assert!(!block_on(session.offered()), "{harness:?}");
    }
}

/// A run without an explicit finish gets its two instruction kinds through a real
/// Bridge exactly once during its only turn, and still ends with that turn.
#[test]
#[ignore = "needs real Agent Bridge binaries in AGENT_RUN_JOINT_BRIDGE"]
fn legacy_completion_through_a_real_bridge() {
    block_on(async {
        for host in [Host::Claude, Host::Codex] {
            eprintln!("joint: {host:?} legacy completion");
            let daemon = daemon();
            let mut worker = Worker::start(&daemon, host, Launch::Legacy).await;
            let result = worker
                .run(
                    daemon.state.path().join("daemon.log"),
                    false,
                    async |driver| {
                        driver.working().await;
                        let steer = driver.steer("MARK-steer");
                        let row = driver.delivered(steer, "MARK-steer").await;
                        assert_eq!(row["active"], true, "{}", driver.evidence());
                        let restart =
                            driver.enqueue(json!({"text":"MARK-restart","input_kind":"restart"}));
                        let row = driver.delivered(restart, "MARK-restart").await;
                        assert_eq!(row["active"], true, "{}", driver.evidence());
                        driver.publish(steer, None).unwrap();
                        tokio::time::sleep(QUIET).await;
                        assert_eq!(driver.taken("MARK-steer").len(), 1, "{}", driver.evidence());
                        for turn in 1..=2 {
                            fs::write(driver.home.join(format!("end-{turn}")), "").unwrap();
                        }
                    },
                )
                .await
                .unwrap()
                .unwrap_or_else(|error| panic!("{host:?}: {error}"));
            assert_eq!(
                result.outcome.status,
                agent_run_domain::domain::Status::Succeeded,
                "{host:?}"
            );
            worker.stop().await;
        }
    });
}
