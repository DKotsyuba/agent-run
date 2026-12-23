//! Instructions through Bridge against the real harness loops, the real writer and
//! synthetic native hosts. The tests play Bridge on the private owner socket.
use crate::common;
use crate::common::active_host::{HOSTS, Host, plan};
use agent_run_adapters::{
    EngineResult,
    io::Process,
    native_owner::{self, Request},
    provider::ProviderLaunchPlan,
};
use agent_run_config::profiles::Profile;
use agent_run_core::{codex, opencode, persist::Persist, stream};
use agent_run_domain::domain::{AgentId, Status};
#[cfg(target_os = "linux")]
use agent_run_platform::fs::observation::AdmittedLog;
use agent_run_store::{
    Store,
    worker_input::{self, OpenWrite, WriteStart, open_inputs},
};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};

/// Fixture worker capability.
const TOKEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
/// Initial task, which starts turn 1.
const TASK: &str = "fixture task";

/// One running worker of a Bridge launch with its synthetic host.
struct Rig {
    /// Harness under test.
    host: Host,
    /// Private Run home, also the host's directory.
    home: common::Home,
    /// The execution.
    id: AgentId,
    /// Launch plan the OpenCode loop checks the host against.
    plan: ProviderLaunchPlan,
    /// The host.
    process: Process,
    /// The supervisor's storage.
    persist: Persist,
    /// Writer behind `persist`.
    _writer: common::writer::Harness,
    /// Owner socket of the host.
    socket: PathBuf,
    /// Directory of the owner socket.
    _socket_home: tempfile::TempDir,
    /// Bridge channel the owner socket needs at the bind.
    channel: tokio::task::JoinHandle<()>,
}

impl Rig {
    /// Starts the host and everything the supervisor prepares before its loop.
    async fn start(host: Host) -> Self {
        Self::start_mode(host, true).await
    }

    /// Like [`Self::start`]; without `explicit_finish` the run ends with its turn.
    async fn start_mode(host: Host, explicit_finish: bool) -> Self {
        let home = common::Home::new();
        let mut request = home.request();
        request.explicit_finish = explicit_finish;
        let mut store = home.store();
        let (id, _) = store
            .admit(&request, &home.config, &json!({}), None)
            .unwrap();
        store.conn.execute("INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active) VALUES('attempt',?,1,'running','{}',100,1)",[id.as_str()]).unwrap();
        store
            .conn
            .execute(
                "UPDATE agents SET status='running' WHERE id=?",
                [id.as_str()],
            )
            .unwrap();
        store
            .issue_worker_capability(&id, "attempt", TOKEN, 100.)
            .unwrap();
        store.begin_worker_lifecycle(&id, "attempt", 100.).unwrap();
        store
            .event(&id, worker_input::ROUTE_EVENT, &json!({"route":"bridge"}))
            .unwrap();
        let (socket_home, channel) = bridge_channel();
        let plan = plan(host, &home.path, socket_home.path());
        let process = Process::spawn(&plan.launch).unwrap();
        let leader = process.owner.leader.clone().unwrap();
        store
            .conn
            .execute(
                "UPDATE attempts SET process_identity=?,process_birth_time=? WHERE id='attempt'",
                rusqlite::params![leader.token, leader.birth],
            )
            .unwrap();
        let prep = common::writer::prepare_supervisor(&mut store, &id);
        drop(store);
        let writer = common::writer::Harness::start(&home.path);
        let persist = writer.supervisor(&home.path, prep, &id).await;
        let socket = socket_home
            .path()
            .read_dir()
            .unwrap()
            .map(|entry| entry.unwrap().path().join("o.sock"))
            .find(|path| path.exists())
            .unwrap();
        Self {
            host,
            home,
            id,
            plan,
            process,
            persist,
            _writer: writer,
            socket,
            _socket_home: socket_home,
            channel,
        }
    }

    /// Runs the harness loop beside `drive`. With `kill` the loop is dropped as
    /// soon as `drive` returns, as when the supervisor dies; otherwise the loop
    /// must end by itself and its result is returned.
    async fn run<F: Future<Output = ()>>(
        &mut self,
        kill: bool,
        drive: impl FnOnce(Bridge) -> F,
    ) -> Option<agent_run_core::Result<EngineResult>> {
        let row = self.home.store().get(&self.id).unwrap();
        let leader = self.process.owner.leader.as_ref().unwrap();
        let bridge = Bridge {
            host: self.host,
            home: self.home.path.clone(),
            id: self.id.clone(),
            socket: self.socket.clone(),
            native: (leader.pid as u32, leader.birth.floor() as u64),
        };
        let app_home = self.home.path.join("codex-home");
        let role: Profile = self.plan.profile.clone();
        let (process, persist) = (&mut self.process, &mut self.persist);
        let (plan, home) = (&self.plan, &self.home.path);
        let engine = async {
            match self.host {
                Host::Claude => {
                    let first = json!({"type":"user","uuid":"first","message":{"role":"user","content":[{"type":"text","text":TASK}]}});
                    stream::run(process, persist, &row, &row, Some(&format!("{first}\n"))).await
                }
                Host::Codex => {
                    codex::run(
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
                Host::OpenCode => opencode::run(process, persist, &row, &row, plan, home).await,
            }
        };
        let limit = Duration::from_secs(60);
        if kill {
            return tokio::time::timeout(limit, async {
                tokio::select! {
                    result = engine => panic!("the loop ended first: {:?}", result.err()),
                    () = drive(bridge) => None,
                }
            })
            .await
            .unwrap();
        }
        let joined = async { tokio::join!(engine, drive(bridge)).0 };
        Some(tokio::time::timeout(limit, joined).await.unwrap())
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
        self.channel.abort();
    }
}

/// A Bridge registration channel, without which no owner socket is bound.
fn bridge_channel() -> (tempfile::TempDir, tokio::task::JoinHandle<()>) {
    let base = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP")
        .map_or_else(std::env::temp_dir, PathBuf::from);
    let home = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(base.canonicalize().unwrap())
        .unwrap();
    let path = home.path().join("channel.sock");
    let listener = UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let _ = stream.read(&mut [0]).await;
        }
    });
    (home, server)
}

/// The driver's view: Bridge's side of the owner socket, the orchestrator and the host.
struct Bridge {
    /// Harness under test.
    host: Host,
    /// Run home and host directory.
    home: PathBuf,
    /// The execution.
    id: AgentId,
    /// Owner socket.
    socket: PathBuf,
    /// Process id and start time of the host.
    native: (u32, u64),
}

impl Bridge {
    /// Opens the store as a separate caller.
    fn store(&self) -> Store<'static> {
        agent_run_store::fixture::open(&self.home).unwrap()
    }

    /// Queues one command and waits until the loop has handed it to Bridge.
    async fn instruct(&self, payload: Value) -> i64 {
        let command = self.store().enqueue(&self.id, "steer", &payload).unwrap()["command_id"]
            .as_i64()
            .unwrap();
        self.until("hand-over", || {
            open_inputs(&self.store().conn)
                .unwrap()
                .iter()
                .any(|(open, row)| *open == command && row.as_ref().unwrap().input.is_some())
        })
        .await;
        command
    }

    /// Records the exit of a watched process whose log holds `log` and queues its
    /// completion, as the process sampler does.
    #[cfg(target_os = "linux")]
    fn exited_process(&self, log: &str) -> i64 {
        use std::{os::unix::fs::MetadataExt, path::Path};
        const WATCH: &str = "watch_00000000000000000000000000000001";
        let private = |path: &Path| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        };
        let work = self.home.join("work");
        std::fs::create_dir(&work).unwrap();
        private(&work);
        let file = work.join("build.log");
        std::fs::write(&file, "").unwrap();
        let uid = std::fs::metadata(&file).unwrap().uid();
        let admitted = AdmittedLog::admit(&work, &file, uid, &[]).unwrap();
        // The tail holds only what the process wrote after the watch was admitted.
        std::fs::write(&file, log).unwrap();
        // The sealed locator the watch points to, and the policy that allows reading it.
        let mut locators = self.home.clone();
        for part in ["agents", self.id.as_str(), "process-observation"] {
            locators.push(part);
            if !locators.exists() {
                std::fs::create_dir(&locators).unwrap();
            }
            private(&locators);
        }
        let locator = locators.join(WATCH);
        std::fs::write(
            &locator,
            json!({"label":"build","file":admitted}).to_string(),
        )
        .unwrap();
        std::fs::set_permissions(&locator, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(
            self.home.join("config.toml"),
            format!("schema_version=2\n[process_observation]\nfile_output_enabled=true\n[harnesses.codex]\nbinary='/usr/bin/true'\nhome='{home}/codex'\n[providers.p]\nharness='codex'\nconnection={{kind='native'}}\nauth_family='openai'\nlimits_source='none'\n[[providers.p.models]]\nid='fixture'\n[[providers.p.bindings]]\nlabel='test'\naccount='test-account'\n", home = self.home.display()),
        )
        .unwrap();
        let store = self.store();
        store.conn.execute("INSERT INTO commands(agent_id,kind,payload_json,state,created_at) VALUES(?,'steer',?,'pending',100)", rusqlite::params![self.id.as_str(), json!({"native_completion":true,"process_watch_id":WATCH}).to_string()]).unwrap();
        let command = store.conn.last_insert_rowid();
        store.conn.execute("INSERT INTO process_watches(id,origin_attempt_id,delivery_attempt_id,uid,route_digest,pid,boot_id,namespace_inode,start_token,started_at_ms,registered_at,next_observation_at,state,observed_exit_at,exit_reason,source_ref,command_id,disposition) VALUES(?,'attempt','attempt',?,'route',2,'boot','1','linux:boot:1',1000,100,100,'exited',100,'exited',?,?,'queued')", rusqlite::params![WATCH, uid, WATCH, command]).unwrap();
        command
    }

    /// Text frozen for Bridge, once the loop has handed `command` over.
    #[cfg(target_os = "linux")]
    async fn handed_text(&self, command: i64) -> String {
        let mut text = None;
        self.until("hand-over", || {
            text = open_inputs(&self.store().conn)
                .unwrap()
                .into_iter()
                .find(|(open, _)| *open == command)
                .and_then(|(_, row)| row.unwrap().input)
                .map(|input| input.text);
            text.is_some()
        })
        .await;
        text.unwrap()
    }

    /// Queues one orchestrator steer.
    async fn steer(&self, text: &str) -> i64 {
        self.instruct(json!({"text":text})).await
    }

    /// Delivers the event of `command` as Bridge does and returns the receipt.
    async fn deliver(&self, call: &str, command: i64, wake_only: bool) -> Value {
        self.exchange(&self.event(call, command, wake_only)).await
    }

    /// Sends one request and returns its receipt.
    async fn exchange(&self, request: &Request) -> Value {
        let mut stream = self.send(request).await;
        let receipt = async {
            let length = stream.read_u32_le().await.expect("receipt") as usize;
            let mut bytes = vec![0; length];
            stream.read_exact(&mut bytes).await.unwrap();
            serde_json::from_slice(&bytes).unwrap()
        };
        tokio::time::timeout(Duration::from_secs(10), receipt)
            .await
            .unwrap()
    }

    /// Sends the request of [`Self::deliver`] without waiting for its receipt.
    async fn request(&self, call: &str, command: i64, wake_only: bool) -> UnixStream {
        self.send(&self.event(call, command, wake_only)).await
    }

    /// Builds the request Bridge makes for the event of `command`.
    fn event(&self, call: &str, command: i64, wake_only: bool) -> Request {
        Request {
            thread_id: "s".into(),
            call_id: call.into(),
            text: format!("framed {command}"),
            native_pid: self.native.0,
            native_start_time: self.native.1,
            wake_only,
            source: Some(native_owner::Source {
                producer: "agent-run".into(),
                event_id: worker_input::event_id(&self.id, command),
                scope: Some(worker_input::scope(&self.id)),
            }),
        }
    }

    /// Writes one request to the owner socket.
    async fn send(&self, request: &Request) -> UnixStream {
        let bytes = serde_json::to_vec(request).unwrap();
        let mut stream = UnixStream::connect(&self.socket).await.unwrap();
        stream.write_u32_le(bytes.len() as u32).await.unwrap();
        stream.write_all(&bytes).await.unwrap();
        stream
    }

    /// Native inputs after the task as text and whether a turn was running.
    fn inputs(&self) -> Vec<(String, bool)> {
        std::fs::read_to_string(self.home.join("inputs"))
            .unwrap_or_default()
            .lines()
            .skip(1)
            .map(|line| {
                let row: Value = serde_json::from_str(line).unwrap();
                let active = row["active"].as_bool().unwrap();
                (row["text"].as_str().unwrap().into(), active)
            })
            .collect()
    }

    /// Ends every native turn up to `turn` and waits until the loop sees the idle host.
    async fn end_turns(&self, turn: u32) {
        for turn in 1..=turn {
            std::fs::write(self.home.join(format!("end-{turn}")), "").unwrap();
        }
        self.phase("idle").await;
    }

    /// Waits until the loop has stored this phase of the worker.
    async fn phase(&self, phase: &str) {
        self.until(phase, || {
            self.store()
                .worker_lifecycle_view(&self.id)
                .unwrap()
                .is_some_and(|view| view["phase"] == phase)
        })
        .await;
    }

    /// Waits until the host has started the task.
    async fn working(&self) {
        self.until("task", || self.home.join("inputs").exists())
            .await;
    }

    /// Sets the host's fault, or clears it with an empty name.
    fn fault(&self, name: &str) {
        let path = self.home.join("fault");
        if name.is_empty() {
            std::fs::remove_file(path).unwrap();
        } else {
            std::fs::write(path, name).unwrap();
        }
    }

    /// Result the orchestrator sees, null while the instruction is open.
    fn result(&self, command: i64) -> Value {
        worker_input::receipt(&self.store().conn, &self.id, command).unwrap()["result"].clone()
    }

    /// Asks Run to cancel the execution, which ends the loop.
    fn cancel(&self) {
        self.store()
            .enqueue(&self.id, "cancel", &json!({}))
            .unwrap();
    }

    /// Polls a condition for at most ten seconds.
    async fn until(&self, what: &str, mut ready: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !ready() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{:?} did not reach {what}: {:?} {:?}",
                self.host,
                self.store().worker_lifecycle_view(&self.id).unwrap(),
                self.inputs(),
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Receipt state of a written steer.
fn taken(host: Host) -> &'static str {
    if host == Host::Claude {
        "written"
    } else {
        "accepted"
    }
}

/// A steer enters the running turn, a wait result waits for the idle worker, and a
/// steer to an idle worker starts a turn. Every event is written once, whatever
/// Bridge repeats, and the transcript shows the plain text.
#[tokio::test]
async fn every_harness_takes_each_instruction_once() {
    for host in HOSTS {
        let mut rig = Rig::start(host).await;
        let result = rig
            .run(false, async |bridge| {
                bridge.working().await;
                let steer = bridge.steer("during the turn").await;
                let first = bridge.deliver("a", steer, false).await;
                assert_eq!(first["state"], taken(host), "{host:?} {first}");
                assert_eq!(bridge.deliver("a", steer, false).await, first);
                let again = bridge.deliver("b", steer, false).await;
                assert_eq!(again["state"], first["state"]);
                assert_eq!(again["native_id"], first["native_id"]);
                assert_eq!(bridge.inputs(), [(format!("framed {steer}"), true)]);
                assert_eq!(bridge.result(steer)["accepted"], true);

                let wait = bridge
                    .instruct(json!({"text":"done","native_completion":true,"input_kind":"wait"}))
                    .await;
                let early = bridge.deliver("c", wait, true).await;
                assert_eq!(early["reason"], "not_idle", "{host:?}");
                if host == Host::Claude {
                    // Claude runs its queued steer as turn 2 at once: the end of turn 1
                    // is not an idle worker, however long turn 2 stays silent.
                    std::fs::write(bridge.home.join("end-1"), "").unwrap();
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let between = bridge.deliver("c2", wait, true).await;
                    assert_eq!(between["reason"], "not_idle", "{between}");
                }
                bridge.end_turns(2).await;
                assert_eq!(bridge.inputs().len(), 1);
                let woken = bridge.deliver("d", wait, true).await;
                assert_eq!(woken["state"], "accepted", "{host:?} {woken}");
                assert_eq!(bridge.inputs()[1], (format!("framed {wait}"), false));

                bridge.end_turns(3).await;
                let steer = bridge.steer("to the idle worker").await;
                let idle = bridge.deliver("e", steer, false).await;
                assert_eq!(idle["state"], taken(host), "{host:?} {idle}");
                assert_eq!(bridge.inputs()[2], (format!("framed {steer}"), false));

                let last = bridge.steer("too late").await;
                bridge.cancel();
                bridge
                    .until("closed socket", || !bridge.socket.exists())
                    .await;
                assert!(bridge.result(last).is_null());
                assert_eq!(bridge.inputs().len(), 3);
                if host != Host::OpenCode {
                    let rows: i64 = bridge
                        .store()
                        .conn
                        .query_row(
                            "SELECT COUNT(*) FROM messages WHERE role='user' AND content IN ('during the turn','done','to the idle worker')",
                            [],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert_eq!(rows, 3, "{host:?}");
                }
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.outcome.status, Status::Cancelled, "{host:?}");
        rig.stop().await;
    }
}

/// A run without an explicit finish takes a steer and a restart warning once each
/// during its only turn, and nothing that another producer sends or that waits for
/// an idle worker. The run then ends with its turn.
#[tokio::test]
async fn legacy_completion_takes_only_own_instructions_once() {
    for host in [Host::Claude, Host::Codex] {
        let mut rig = Rig::start_mode(host, false).await;
        let result = rig
            .run(false, async |bridge| {
                bridge.working().await;
                assert!(
                    bridge
                        .store()
                        .worker_lifecycle_view(&bridge.id)
                        .unwrap()
                        .is_none()
                );
                let steer = bridge.steer("during the turn").await;
                // Bridge has not seen the turn yet and asks for an idle worker.
                let early = bridge.deliver("a", steer, true).await;
                assert_eq!(early["reason"], "not_idle", "{host:?} {early}");
                for (call, wake_only, source) in [
                    ("peer-wake", true, None),
                    ("peer-urgent", false, None),
                    (
                        "pool-urgent",
                        false,
                        Some(native_owner::Source {
                            producer: "agent-pool".into(),
                            event_id: "pool-message".into(),
                            scope: None,
                        }),
                    ),
                ] {
                    let mut foreign = bridge.event(call, steer, wake_only);
                    foreign.source = source;
                    let refused = bridge.exchange(&foreign).await;
                    assert_eq!(refused["state"], "known_unsent", "{host:?} {refused}");
                    assert_eq!(refused["reason"], "not_idle", "{host:?} {refused}");
                }
                assert!(bridge.inputs().is_empty(), "{host:?}");

                let first = bridge.deliver("b", steer, false).await;
                assert_eq!(first["state"], taken(host), "{host:?} {first}");
                let again = bridge.deliver("c", steer, false).await;
                assert_eq!(again["state"], first["state"], "{host:?} {again}");
                assert_eq!(again["native_id"], first["native_id"]);
                let restart = bridge
                    .instruct(json!({"text":"restarting","input_kind":"restart"}))
                    .await;
                let warned = bridge.deliver("d", restart, false).await;
                assert_eq!(warned["state"], taken(host), "{host:?} {warned}");
                assert_eq!(
                    bridge.inputs(),
                    [
                        (format!("framed {steer}"), true),
                        (format!("framed {restart}"), true)
                    ],
                    "{host:?}"
                );
                for command in [steer, restart] {
                    assert_eq!(bridge.result(command)["accepted"], true, "{host:?}");
                }
                for turn in 1..=2 {
                    std::fs::write(bridge.home.join(format!("end-{turn}")), "").unwrap();
                }
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.outcome.status, Status::Succeeded, "{host:?}");
        rig.stop().await;
    }
}

/// A control write after Claude closed stdin may have arrived in part, so even a
/// successful terminal result of that run cannot certify the changed task.
#[tokio::test]
async fn closed_stdin_control_cannot_certify_success() {
    let mut rig = Rig::start_mode(Host::Claude, false).await;
    let result = rig
        .run(false, async |bridge| {
            bridge.working().await;
            let steer = bridge.steer("changed task").await;
            bridge.fault("closed");
            bridge
                .until("closed stdin", || bridge.home.join("closed").exists())
                .await;
            let receipt = bridge.deliver("a", steer, false).await;
            assert_eq!(receipt["state"], "unknown", "{receipt}");
            std::fs::write(bridge.home.join("end-1"), "").unwrap();
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.outcome.status, Status::Failed);
    assert_eq!(
        result.outcome.failure_kind.as_deref(),
        Some("uncertain_input")
    );
    assert!(result.answer.is_none());
    rig.stop().await;
}

/// A steer that Claude never confirms delays the idle state but does not prevent it.
#[tokio::test]
async fn unconfirmed_steer_does_not_keep_the_worker_busy() {
    let mut rig = Rig::start(Host::Claude).await;
    let result = rig
        .run(false, async |bridge| {
            bridge.working().await;
            bridge.fault("silent");
            let steer = bridge.steer("never replayed").await;
            let first = bridge.deliver("a", steer, false).await;
            assert_eq!(first["state"], "written", "{first}");
            bridge.end_turns(2).await;
            bridge.cancel();
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.outcome.status, Status::Cancelled);
    rig.stop().await;
}

/// Bridge carries no terminal escapes, so a colored log tail of a finished
/// process is handed over as plain text instead of being hidden or refused.
/// Run reads process logs on Linux only.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn colored_log_tail_is_handed_over_as_plain_text() {
    let mut rig = Rig::start(Host::Codex).await;
    let result = rig
        .run(false, async |bridge| {
            bridge.working().await;
            let command =
                bridge.exited_process("\x1b[32mcompiled\x1b[0m\r\n\x1b[31merror: two\x1b[0m\n");
            let text = bridge.handed_text(command).await;
            assert!(text.contains("\nTail:\ncompiled\n"), "{text:?}");
            assert!(text.contains("error: two"), "{text:?}");
            assert_eq!(worker_input::bridge_text_problem(&text), None, "{text:?}");
            assert!(!text.contains('\x1b'), "{text:?}");
            bridge.cancel();
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.outcome.status, Status::Cancelled);
    rig.stop().await;
}

/// A supervisor that dies between the native write and its result leaves the
/// instruction as possibly delivered, and the repeated event is never written.
#[tokio::test]
async fn death_after_the_write_never_repeats_it() {
    for (host, active) in [
        (Host::Claude, false),
        (Host::Codex, false),
        (Host::Codex, true),
        (Host::OpenCode, true),
    ] {
        let mut rig = Rig::start(host).await;
        let id = rig.id.clone();
        rig.run(true, async |bridge| {
            bridge.working().await;
            let payload = if active {
                json!({"text":"steer"})
            } else {
                bridge.end_turns(1).await;
                json!({"text":"done","native_completion":true,"input_kind":"wait"})
            };
            let command = bridge.instruct(payload).await;
            bridge.fault("silent");
            let _unanswered = bridge.request("a", command, !active).await;
            bridge
                .until("native input", || bridge.inputs().len() == 1)
                .await;
        })
        .await;
        let mut store = rig.home.store();
        let [(command, Ok(open))] = &open_inputs(&store.conn).unwrap()[..] else {
            panic!("{host:?}: one open instruction");
        };
        assert_eq!(open.write, OpenWrite::Live);
        let (event, scope) = (
            worker_input::event_id(&id, *command),
            worker_input::scope(&id),
        );
        let again = store
            .begin_command_write(&id, "attempt", &event, Some(&scope))
            .unwrap();
        let interrupted = WriteStart::Interrupted {
            command_id: *command,
        };
        assert_eq!(again, interrupted, "{host:?}");
        store
            .conn
            .execute("UPDATE attempts SET ownership_active=0", [])
            .unwrap();
        let (_, open) = open_inputs(&store.conn).unwrap().remove(0);
        assert_eq!(open.unwrap().write, OpenWrite::Lost);
        rig.stop().await;
    }
}

/// Codex refuses a steer when its turn has just ended. The instruction stays with
/// Bridge, whose next delivery starts a turn.
#[tokio::test]
async fn steer_at_the_turn_boundary_is_delivered_later() {
    let mut rig = Rig::start(Host::Codex).await;
    rig.run(false, async |bridge| {
        bridge.working().await;
        let steer = bridge.steer("at the boundary").await;
        bridge.fault("boundary");
        let refused = bridge.deliver("a", steer, false).await;
        assert_eq!(refused["state"], "known_unsent", "{refused}");
        assert!(bridge.result(steer).is_null());
        bridge.fault("");
        bridge.end_turns(1).await;
        let taken = bridge.deliver("b", steer, false).await;
        assert_eq!(taken["state"], "accepted", "{taken}");
        assert_eq!(bridge.result(steer)["accepted"], true);
        assert_eq!(bridge.inputs(), [(format!("framed {steer}"), false)]);
        bridge.cancel();
    })
    .await
    .unwrap()
    .unwrap();
    rig.stop().await;
}

/// A write without a usable native answer ends as unknown and is not repeated.
/// Codex and Claude workers keep running; the OpenCode run ends as before.
#[tokio::test]
async fn uncertain_steer_is_unknown_and_not_repeated() {
    for host in HOSTS {
        let mut rig = Rig::start(host).await;
        let result = rig
            .run(false, async |bridge| {
                bridge.working().await;
                let steer = bridge.steer("maybe").await;
                if host == Host::Claude {
                    bridge.fault("closed");
                    bridge
                        .until("closed stdin", || bridge.home.join("closed").exists())
                        .await;
                } else {
                    bridge.fault("garbled");
                }
                if host == Host::OpenCode {
                    // The ending run may take the socket away before the receipt.
                    let _receipt = bridge.request("a", steer, false).await;
                    bridge
                        .until("result", || !bridge.result(steer).is_null())
                        .await;
                } else {
                    let first = bridge.deliver("a", steer, false).await;
                    assert_eq!(first["state"], "unknown", "{host:?} {first}");
                }
                let result = bridge.result(steer);
                assert_eq!(result["accepted"], Value::Null, "{host:?} {result}");
                assert!(result["reason"].is_string(), "{host:?} {result}");
                if host != Host::OpenCode {
                    let again = bridge.deliver("b", steer, false).await;
                    assert_eq!(again["state"], "unknown", "{host:?} {again}");
                    bridge.cancel();
                }
                let written = usize::from(host != Host::Claude);
                assert_eq!(bridge.inputs().len(), written, "{host:?}");
            })
            .await
            .unwrap();
        match host {
            Host::OpenCode => assert!(result.is_err()),
            _ => assert_eq!(
                result.unwrap().outcome.status,
                Status::Cancelled,
                "{host:?}"
            ),
        }
        rig.stop().await;
    }
}
