#![cfg(feature = "test-fixtures")]
//! New provider admission through the real detached supervisor and fake engine.

use agent_run::{
    domain::{AgentId, OrchestratorRef, Status},
    service::Service,
    state::Store,
};
use agent_run_domain::{
    AccountId, PositiveFinite, ProviderStartRequest,
    catalog::{AccountRecord, AccountStatus, QuotaCandidate, QuotaCandidateSet, SelectionIntent},
};
use rusqlite::OptionalExtension;
use std::{
    fs,
    os::fd::{AsRawFd, FromRawFd},
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::process::Command;

#[path = "provider_initial/external_services.rs"]
mod external_services;

/// Construct a non-worker test child. Remove the ambient production home and
/// every worker identity/token/finish flag from this command only, retaining
/// ordinary toolchain environment. Tests may add fresh fixture bindings later;
/// the real executing agent's environment is never changed or logged.
fn isolated_sync_command(program: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new(program);
    command.env_remove("AGENT_RUN_HOME");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("AGENT_RUN_") {
            command.env_remove(name);
        }
    }
    command
}

/// Tokio form of the same child-only test isolation; no process is started here.
fn isolated_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    Command::from(isolated_sync_command(program))
}

#[path = "provider_initial/sqlite_busy.rs"]
mod sqlite_busy;

#[path = "provider_initial/quota_synthetic.rs"]
mod quota_synthetic;

use crate::{
    bridged_config::{bridge_directory, write_bridged},
    test_broker,
};

/// Starts the ordinary agent-run supervisor executable under an in-process
/// writer broker, authenticated with a launch capability, with one synthetic
/// environment token. Parent runtime home/worker bindings are removed from the
/// child before the explicit disposable home and fixture credential are
/// installed.
async fn supervisor(home: &Path, id: &AgentId) -> test_broker::Supervised {
    let binary = std::env::var("AGENT_RUN_QUALIFICATION_BINARY")
        .unwrap_or_else(|_| env!("CARGO_BIN_EXE_agent-run").to_owned());
    test_broker::spawn_supervisor_with_env(
        &binary,
        home,
        id,
        &[
            ("HOME", home.as_os_str()),
            ("FAKE_TOKEN", std::ffi::OsStr::new("synthetic-token")),
        ],
    )
    .await
}

/// Creates a disposable schema-v2 home with one arbitrary Claude Messages
/// provider and one registered fake environment reference.
fn home() -> (tempfile::TempDir, std::path::PathBuf) {
    home_with("", &[])
}

/// Failure guard for all process owners created by a managed-service test; service fixtures also have finite TTLs.
struct ServiceProcesses(std::path::PathBuf);
impl Drop for ServiceProcesses {
    /// Reads exact recorded identities and terminates only this disposable home's captured processes.
    fn drop(&mut self) {
        let Ok(store) = agent_run_store::fixture::open(&self.0) else {
            return;
        };
        let owners: Vec<(String, String)> = store
            .conn
            .prepare("SELECT owner_kind,owner_id FROM process_ownership")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        for (kind, id) in owners {
            if let Ok(Some(mut owned)) = store.remembered_processes(&kind, &id) {
                let _ = owned.cleanup_blocking(Duration::from_millis(100));
                // SAFETY: reaps only this exact recorded child when it still belongs
                // to the test process; WNOHANG cannot block and ECHILD is harmless.
                unsafe {
                    libc::waitpid(owned.pid, std::ptr::null_mut(), libc::WNOHANG);
                }
            }
        }
    }
}

/// Two agents share one warm generation, retain it while active, and start idle expiry only after both finish.
#[tokio::test]
async fn managed_services_share_warmup_and_expire_after_last_agent() {
    use agent_run_core::managed_services::Manager;
    let (_temp, home) = home_with(
        r#"
[services.shared]
command="/bin/sleep"
args=["20"]
cwd="/tmp"
idle_timeout_seconds=1
monitor_interval_seconds=1
stop_grace_seconds=0
readiness={command="/usr/bin/true"}
"#,
        &[],
    );
    let _cleanup = ServiceProcesses(home.clone());
    let service = fixture_service(home.clone()).await;
    let mut ids = Vec::new();
    for index in 0..2 {
        let mut request = request(&home);
        request.request_id = Some(format!("shared-service-{index}"));
        let admitted = service
            .admit_provider_trusted(request, candidates(committed(&home)))
            .await
            .unwrap();
        assert_eq!(admitted["created"], true);
        ids.push(serde_json::from_value::<AgentId>(admitted["agent_id"].clone()).unwrap());
    }
    let mut manager = Manager::new(&home, env!("CARGO_BIN_EXE_agent-run").into())
        .unwrap()
        .with_writer(test_broker::broker_for(&home).await.lane("services"));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        manager.tick().await.unwrap();
        let ready: i64 = agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .query_row(
                "SELECT COUNT(*) FROM agent_service_gates WHERE state='ready'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        if ready == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "services did not warm before the fixture deadline: {ready} ready gates"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let store = agent_run_store::fixture::open(&home).unwrap();
    let generation: String = store
        .conn
        .query_row("SELECT id FROM managed_service_generations", [], |row| {
            row.get(0)
        })
        .unwrap();
    let root = store
        .remembered_processes("service", &generation)
        .unwrap()
        .unwrap()
        .leader
        .unwrap();
    let count: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM managed_service_generations",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    drop(store);
    drop(manager);
    let mut manager = Manager::new(&home, env!("CARGO_BIN_EXE_agent-run").into())
        .unwrap()
        .with_writer(test_broker::broker_for(&home).await.lane("services"));
    manager.tick().await.unwrap();
    let restored = agent_run_store::fixture::open(&home)
        .unwrap()
        .remembered_processes("service", &generation)
        .unwrap()
        .unwrap()
        .leader
        .unwrap();
    assert_eq!(
        restored.token, root.token,
        "manager restart must retain the exact service generation"
    );
    let config = fs::read_to_string(home.join("config.toml")).unwrap();
    fs::write(
        home.join("config.toml"),
        config.replace("args=[\"20\"]", "args=[\"21\"]"),
    )
    .unwrap();
    let mut changed = request(&home);
    changed.request_id = Some("changed-service-revision".into());
    let admitted = service
        .admit_provider_trusted(changed, candidates(committed(&home)))
        .await
        .unwrap();
    let changed_id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    manager.tick().await.unwrap();
    let mut blocked = supervisor(&home, &changed_id).await;
    assert!(
        !tokio::time::timeout(Duration::from_secs(5), blocked.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&changed_id)
            .unwrap()
            .status,
        Status::Failed
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    manager.tick().await.unwrap();
    assert_eq!(
        agent_run::process::observe(Some(root.pid), Some(&root.token), Some(root.birth)),
        agent_run::process::ProcessState::Alive
    );
    let mut supervisors = Vec::new();
    for id in &ids {
        supervisors.push(supervisor(&home, id).await);
    }
    for child in &mut supervisors {
        assert!(
            tokio::time::timeout(Duration::from_secs(10), child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
    for id in &ids {
        assert_eq!(
            agent_run_store::fixture::open(&home)
                .unwrap()
                .get(id)
                .unwrap()
                .status,
            Status::Succeeded
        );
    }
    manager.tick().await.unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let (state, idle): (String, Option<f64>) = store
        .conn
        .query_row(
            "SELECT state,idle_since FROM managed_service_generations WHERE id=?",
            [&generation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, "ready");
    assert!(idle.is_some());
    drop(store);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    manager.tick().await.unwrap();
    assert!(matches!(
        agent_run::process::observe(Some(root.pid), Some(&root.token), Some(root.birth)),
        agent_run::process::ProcessState::Dead | agent_run::process::ProcessState::Reused
    ));
    let state: String = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT state FROM managed_service_generations WHERE id=?",
            [&generation],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state, "stopped");
}

/// An unready backend blocks the actual harness, then releases only never-spawned attempt ownership.
#[tokio::test]
async fn managed_services_readiness_failure_never_starts_harness() {
    use agent_run_core::managed_services::Manager;
    let (_temp, home) = home_with(
        r#"
[services.unready]
command="/bin/sleep"
args=["20"]
cwd="/tmp"
startup_timeout_seconds=1
monitor_interval_seconds=1
stop_grace_seconds=0
readiness={command="/usr/bin/false",timeout_seconds=1}
"#,
        &[],
    );
    let _cleanup = ServiceProcesses(home.clone());
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(&home, &id).await;
    let mut manager = Manager::new(&home, env!("CARGO_BIN_EXE_agent-run").into())
        .unwrap()
        .with_writer(test_broker::broker_for(&home).await.lane("services"));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        manager.tick().await.unwrap();
        if let Some(exit) = child.try_wait().unwrap() {
            assert!(!exit.success());
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "readiness failure did not reach the supervisor"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Failed);
    let (process, active): (Option<String>, bool) = store
        .conn
        .query_row(
            "SELECT process_identity,ownership_active FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(process.is_none());
    assert!(!active);
    drop(store);
    manager.tick().await.unwrap();
}

/// Starts a real disposable broker with the fixture credential and no inherited
/// interactive streams, production runtime home or worker capability bindings.
fn resident_broker(home: &Path) -> tokio::process::Child {
    isolated_command(env!("CARGO_BIN_EXE_agent-run"))
        .arg("--home")
        .arg(home)
        .args(["api", "serve"])
        .env_remove("BRIDGE_NATIVE_OWNER_CHANNEL")
        .env_remove("BRIDGE_NATIVE_OWNER_DIRECTORY")
        .env("FAKE_TOKEN", "synthetic-token")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

/// Waits for the actual listener while ensuring a failed child cannot leave the test waiting indefinitely.
async fn broker_ready(home: &Path, child: &mut tokio::process::Child) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    while tokio::net::UnixStream::connect(home.join("api.sock"))
        .await
        .is_err()
    {
        assert!(
            child.try_wait().unwrap().is_none(),
            "broker exited during startup"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "broker did not bind"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A disposable broker and fake Claude worker exercise the actual finish,
/// broker replacement and native-session resume path without a paid model.
#[tokio::test]
async fn service_restart_resumes_a_cooperative_fake_worker() {
    service_restart_fake_workers(true, false, false).await;
}

/// A failed manager request resumes the same worker on the original broker.
#[tokio::test]
async fn service_restart_recovers_a_fake_worker_after_manager_failure() {
    service_restart_fake_workers(false, false, false).await;
}

/// Eight captured workers exhaust their initial selection budget and then recover.
#[tokio::test]
async fn service_restart_retries_busy_selection_without_duplicate_executions() {
    service_restart_fake_workers(true, true, false).await;
}

/// The planned resume is refused while Bridge is away with an instruction it may
/// still hold, and is retried until Bridge is back.
#[tokio::test]
async fn service_restart_retries_until_bridge_drops_a_held_instruction() {
    service_restart_fake_workers(true, false, true).await;
}

/// Plays Bridge's delivery of the restart warnings: waits until each worker's
/// supervisor has handed its warning over and leaves the text where the fixture
/// engine of that session reads it.
async fn deliver_restart_warnings(home: &Path, ids: &[AgentId]) {
    for id in ids {
        let (session, text) = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let found = store_of(home).conn.query_row(
                    "SELECT a.runtime_session_id,json_extract(c.payload_json,'$.bridge.text') \
                     FROM commands c JOIN agents a ON a.id=c.agent_id WHERE c.agent_id=? \
                     AND json_extract(c.payload_json,'$.bridge.kind')='restart'",
                    [id.as_str()],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                );
                if let Ok(found) = found {
                    break found;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("restart warning was not handed to Bridge");
        fs::write(home.join(format!("restart-warning-{session}")), text).unwrap();
    }
}

/// Exercise both manager outcomes using only a local fake provider. The busy
/// batch also includes a permanent refusal that must finish before the retry
/// budget. With `held`, the worker leaves an instruction whose Bridge answers
/// only a few seconds after the new broker is up.
async fn service_restart_fake_workers(replace_broker: bool, busy_batch: bool, held: bool) {
    use agent_run::transport::socket;
    let socket_root = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP")
        .unwrap_or_else(|| std::env::temp_dir().into_os_string());
    let (_temp, home) = home_in(socket_root, "[core]\nmax_active_agents = 16\n", &[]);
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let mut ids = Vec::new();
    for index in 0..if busy_batch { 9 } else { 1 } {
        let mut input = request(&home);
        input.task = "fixture:restart-worker".into();
        input.explicit_finish = true;
        // Bound only after admission (below), as a host hook binds a worker.
        input.orchestrator = None;
        input.request_id = Some(format!("restart-worker-{index}"));
        let admitted = socket::client(&home, "start", serde_json::to_value(input).unwrap())
            .await
            .unwrap();
        ids.push(serde_json::from_value::<AgentId>(admitted["agent_id"].clone()).unwrap());
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let store = agent_run_store::fixture::open(&home).unwrap();
            let mut all_running = true;
            for id in &ids {
                let row = store.get(id).unwrap();
                assert!(
                    !row.status.terminal(),
                    "worker ended before restart: {:?}",
                    row.failure_kind
                );
                all_running &= row.status == Status::Running && row.runtime_session_id.is_some();
            }
            drop(store);
            if all_running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // Bind each worker after its admission, as a host hook does: the frozen
    // request carries no orchestrator, so only the binding names the chat.
    let mut store = agent_run_store::fixture::open(&home).unwrap();
    let chat = agent_run_domain::domain::OrchestratorRef {
        transport: "claude_uds".into(),
        external_session_id: "restart-original-chat".into(),
        external_turn_id: None,
    };
    for id in &ids {
        store.bind_orchestrator(id, &chat, 1.0).unwrap();
    }
    let chat_session = store.get(&ids[0]).unwrap().orchestrator_session_id.unwrap();
    drop(store);
    let started = socket::client(
        &home,
        "_service_restart_begin",
        // No Bridge runs here; that an unforced restart then is refused is
        // covered beside the broker's Bridge pass.
        serde_json::json!({"request_id":"restart-fixture","force":true}),
    )
    .await
    .unwrap();
    deliver_restart_warnings(&home, &ids).await;
    let restart = started["restart_id"].as_i64().unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let state = socket::client(
                &home,
                "_service_restart_status",
                serde_json::json!({"restart_id":restart}),
            )
            .await
            .unwrap();
            if state["phase"] == "ready" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let permanent = busy_batch.then(|| ids.pop().unwrap());
    for id in &ids {
        let completion_count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            completion_count,
            0,
            "temporary finish must not produce a completion notice for {id}: {:?}",
            store.get(id).unwrap().failure_kind
        );
        if busy_batch {
            fs::write(home.join(format!("restart-stale-{id}")), "").unwrap();
        }
    }
    if let Some(id) = &permanent {
        store
            .conn
            .execute(
                "UPDATE agents SET runtime_session_id=NULL WHERE id=?",
                [id.as_str()],
            )
            .unwrap();
    }
    drop(store);
    let held_at = held.then(|| held_instruction(&home, &ids[0]));
    let claimed = socket::client(
        &home,
        "_service_restart_claim",
        serde_json::json!({"restart_id":restart}),
    )
    .await
    .unwrap();
    assert_eq!(claimed["claimed"], true);
    let duplicate = socket::client(
        &home,
        "_service_restart_claim",
        serde_json::json!({"restart_id":restart}),
    )
    .await
    .unwrap();
    assert_eq!(duplicate["claimed"], false);

    if replace_broker {
        let pid = broker.id().unwrap();
        // SAFETY: the PID belongs to this test's live disposable broker.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
        assert!(
            tokio::time::timeout(Duration::from_secs(10), broker.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        broker = resident_broker(&home);
        broker_ready(&home, &mut broker).await;
        if let Some(socket) = &held_at {
            // Long enough for the first attempts to be refused.
            tokio::time::sleep(Duration::from_secs(4)).await;
            retiring_bridge(socket);
        }
    } else {
        let result = socket::client(
            &home,
            "_service_restart_failed",
            serde_json::json!({"restart_id":restart}),
        )
        .await
        .unwrap();
        assert_eq!(result["restart_id"], restart);
    }
    if let Some(id) = &permanent {
        let service = Service::new(home.clone());
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let store = agent_run_store::fixture::open(&home).unwrap();
                let failed = service.view(&store, &store.get(id).unwrap()).unwrap();
                if failed["failure_kind"] == "restart_resume_failed"
                    && ids
                        .iter()
                        .all(|id| home.join(format!("restart-stale-{id}.spent")).is_file())
                {
                    assert_eq!(failed["failure_text"], "The native session is unavailable.");
                    for id in &ids {
                        let view = service.view(&store, &store.get(id).unwrap()).unwrap();
                        assert_eq!(view["phase"], "restarting");
                        assert_eq!(view["failure_kind"], serde_json::Value::Null);
                    }
                    break;
                }
                drop(store);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        for id in &ids {
            fs::remove_file(home.join(format!("restart-stale-{id}"))).unwrap();
        }
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let state = socket::client(
                &home,
                "_service_restart_status",
                serde_json::json!({"restart_id":restart}),
            )
            .await
            .unwrap();
            if state["phase"] == "complete" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let mut resumed = Vec::new();
    for id in &ids {
        if busy_batch {
            assert!(home.join(format!("restart-stale-{id}.spent")).is_file());
        }
        let (result, child, reason): (String, Option<String>, Option<String>) = store.conn.query_row(
            "SELECT resume_status,resumed_execution_id,resume_error FROM service_restart_agents WHERE restart_id=? AND agent_id=?",
            rusqlite::params![restart,id.as_str()], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
        ).unwrap();
        assert_eq!(result, "started", "resume refusal: {reason:?}");
        let (children, accepted): (i64, i64) = store
            .conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM agents WHERE parent_agent_id=?1), \
             (SELECT COUNT(*) FROM events WHERE agent_id=?2 AND kind='native_resume_accepted')",
                rusqlite::params![id.as_str(), child.as_deref().unwrap()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(children, 1, "a restart must admit exactly one child");
        assert_eq!(
            accepted, 1,
            "a started result requires native resume confirmation"
        );
        resumed.push(child.unwrap().parse::<AgentId>().unwrap());
    }
    drop(store);
    // The continuation keeps the original chat binding, and its completion is
    // queued to that chat rather than held for a binding that never comes.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let store = agent_run_store::fixture::open(&home).unwrap();
            let mut done = true;
            for child in &resumed {
                let row = store.get(child).unwrap();
                assert_eq!(
                    row.orchestrator_session_id.as_deref(),
                    Some(chat_session.as_str()),
                    "restart continuation lost its binding"
                );
                let status = store.delivery_status(child).unwrap();
                done &= row.status == Status::Succeeded && status["state"] != "not_created";
            }
            if done {
                for child in &resumed {
                    let (session, state): (String, String) = store
                        .conn
                        .query_row(
                            "SELECT orchestrator_session_id,state FROM deliveries WHERE agent_id=?",
                            [child.as_str()],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .unwrap();
                    assert_eq!(session, chat_session);
                    assert_ne!(state, "waiting_binding");
                }
                break;
            }
            drop(store);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let pid = broker.id().unwrap();
    // SAFETY: the PID belongs to this test's current disposable broker.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), broker.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

/// Real socket admission keeps service warmup in the resident broker after the submitting connection closes.
#[tokio::test]
async fn managed_services_run_through_the_resident_socket_broker() {
    use agent_run::transport::socket;
    let (_temp, home) = home_with(
        r#"
[services.api]
command="/bin/sleep"
args=["20"]
cwd="/tmp"
idle_timeout_seconds=1
monitor_interval_seconds=1
stop_grace_seconds=0
readiness={command="/usr/bin/true"}
"#,
        &[],
    );
    let _cleanup = ServiceProcesses(home.clone());
    let mut broker = resident_broker(&home);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    broker_ready(&home, &mut broker).await;
    let request = request(&home);
    let submitted = socket::client(&home, "start", serde_json::to_value(request).unwrap())
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(submitted["agent_id"].clone()).unwrap();
    loop {
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        if row.status.terminal() {
            assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_kind);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "resident broker did not complete the fixture"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let answer = socket::client(&home, "answer", serde_json::json!({"agent_id":id}))
        .await
        .unwrap();
    assert_eq!(answer["content"], "fixture final answer\n");
    loop {
        let stopped: bool = agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM managed_service_generations WHERE state='stopped')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        if stopped {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "resident broker did not stop its idle service"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .query_row("SELECT COUNT(*) FROM managed_service_probes", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    broker.kill().await.unwrap();
}

/// SIGKILL during a running probe leaves durable ownership for the replacement broker to clean.
#[tokio::test]
async fn managed_services_recover_interrupted_probe_after_broker_crash() {
    use agent_run::{
        process::{self, ProcessState},
        transport::socket,
    };
    let (_temp, home) = home_with(
        r#"
[services.crash]
command="/bin/sleep"
args=["20"]
cwd="/tmp"
startup_timeout_seconds=5
monitor_interval_seconds=1
stop_grace_seconds=0
readiness={command="/bin/sh",args=["-c","printf started > probe-started; exec /bin/sleep 10"],timeout_seconds=2}
"#,
        &[],
    );
    let config = fs::read_to_string(home.join("config.toml")).unwrap();
    fs::write(
        home.join("config.toml"),
        config.replace(
            "cwd=\"/tmp\"",
            &format!(
                "cwd={}",
                toml::Value::String(home.to_string_lossy().into_owned())
            ),
        ),
    )
    .unwrap();
    let _cleanup = ServiceProcesses(home.clone());
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let request = request(&home);
    let submitted = socket::client(&home, "start", serde_json::to_value(request).unwrap())
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(submitted["agent_id"].clone()).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(14);
    while !home.join("probe-started").exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "probe never executed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let encoded: String = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT leader_json FROM process_ownership WHERE owner_kind='probe' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let probe: process::Identity = serde_json::from_str(&encoded).unwrap();
    broker.kill().await.unwrap();
    assert_eq!(
        process::observe(Some(probe.pid), Some(&probe.token), Some(probe.birth)),
        ProcessState::Alive,
        "fixture must exercise recovery rather than natural exit"
    );
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let recovery = tokio::time::Instant::now() + Duration::from_secs(3);
    while process::observe(Some(probe.pid), Some(&probe.token), Some(probe.birth))
        == ProcessState::Alive
    {
        assert!(
            tokio::time::Instant::now() < recovery,
            "replacement broker did not clean the interrupted probe"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    loop {
        let store = agent_run_store::fixture::open(&home).unwrap();
        let active: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM managed_service_generations WHERE state!='stopped'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        if active == 0 && store.get(&id).unwrap().status.terminal() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "crash fixture did not settle"
        );
        drop(store);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM managed_service_generations",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1,
        "broker restart must not duplicate the service"
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT COUNT(*) FROM managed_service_probes", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    broker.kill().await.unwrap();
}

/// Opt-in qualification of the installed CodeGraph bundle using a synthetic project, private HOME and bounded daemons.
#[tokio::test]
#[ignore = "requires AGENT_RUN_CODEGRAPH_BUNDLE pointing to the installed CodeGraph 1.6.0 platform bundle"]
async fn managed_services_real_codegraph_qualification() {
    use agent_run_config::{
        provider_config::ProviderConfig,
        services::{ManagedService, ReadinessProbe},
    };
    use agent_run_core::managed_services::Manager;
    let bundle = std::path::PathBuf::from(
        std::env::var_os("AGENT_RUN_CODEGRAPH_BUNDLE").expect("qualification bundle"),
    );
    let launcher = bundle.join("bin/codegraph");
    let node = bundle.join("node");
    let probe = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/services/codegraph-probe.cjs")
        .canonicalize()
        .unwrap();
    let (_temp, home) = home();
    let _cleanup = ServiceProcesses(home.clone());
    let project = home.join("sample");
    let private_home = home.join("codegraph-home");
    fs::create_dir(&project).unwrap();
    fs::create_dir(&private_home).unwrap();
    fs::write(
        project.join("sample.js"),
        "/** Adds two numbers. */\nexport function add(a, b) { return a + b; }\n",
    )
    .unwrap();
    let initialized = tokio::time::timeout(
        Duration::from_secs(30),
        isolated_command(&launcher)
            .args(["init", "--yes"])
            .arg(&project)
            .env("HOME", &private_home)
            .env("DO_NOT_TRACK", "1")
            .env("CODEGRAPH_NO_UPDATE_CHECK", "1")
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        initialized.status.success(),
        "{}",
        String::from_utf8_lossy(&initialized.stderr)
    );
    let mut config = ProviderConfig::load(&home).unwrap().0;
    config.services.insert(
        "codegraph".into(),
        ManagedService {
            reuse_existing: false,
            command: "/usr/bin/env".into(),
            args: vec![
                format!("HOME={}", private_home.display()),
                "DO_NOT_TRACK=1".into(),
                "CODEGRAPH_NO_UPDATE_CHECK=1".into(),
                "CODEGRAPH_DAEMON_INTERNAL=1".into(),
                "CODEGRAPH_DAEMON_IDLE_TIMEOUT_MS=15000".into(),
                "CODEGRAPH_DAEMON_MAX_IDLE_MS=20000".into(),
                launcher.to_string_lossy().into_owned(),
                "serve".into(),
                "--mcp".into(),
                "--path".into(),
                project.to_string_lossy().into_owned(),
                "--no-watch".into(),
            ],
            cwd: project.clone(),
            env_from: vec![],
            readiness: ReadinessProbe {
                command: node.clone(),
                args: vec![
                    probe.to_string_lossy().into_owned(),
                    project.to_string_lossy().into_owned(),
                    "1.6.0".into(),
                ],
                timeout_seconds: 5,
            },
            startup_timeout_seconds: 30,
            idle_timeout_seconds: 2,
            monitor_interval_seconds: 1,
            stop_grace_seconds: 2,
        },
    );
    fs::write(home.join("config.toml"), toml::to_string(&config).unwrap()).unwrap();
    let service = fixture_service(home.clone()).await;
    let request = request(&home);
    let accepted = service
        .admit_provider_trusted(request, candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(accepted["agent_id"].clone()).unwrap();
    let mut manager = Manager::new(&home, env!("CARGO_BIN_EXE_agent-run").into())
        .unwrap()
        .with_writer(test_broker::broker_for(&home).await.lane("services"));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(35);
    let root = loop {
        manager.tick().await.unwrap();
        let store = agent_run_store::fixture::open(&home).unwrap();
        let (state, root): (String, Option<String>) = store
            .conn
            .query_row(
                "SELECT state,process_identity_json FROM managed_service_generations",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        if state == "ready" {
            break serde_json::from_str::<agent_run::process::Identity>(&root.unwrap()).unwrap();
        }
        assert!(
            !matches!(state.as_str(), "unhealthy" | "unknown"),
            "real CodeGraph failed readiness: {state}"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "real CodeGraph did not warm"
        );
        drop(store);
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    manager.tick().await.unwrap();
    let mut wrong = isolated_command(&node)
        .arg(&probe)
        .arg(&project)
        .arg("1.6.0")
        .env("AGENT_RUN_SERVICE_PID", (root.pid + 1).to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    assert!(
        !tokio::time::timeout(Duration::from_secs(6), wrong.wait())
            .await
            .unwrap()
            .unwrap()
            .success(),
        "probe must reject another PID"
    );
    for _ in 0..2 {
        let mut client = isolated_command(&node)
            .arg(&probe)
            .arg(&project)
            .arg("1.6.0")
            .env("AGENT_RUN_SERVICE_PID", root.pid.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(6), client.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
    let mut child = supervisor(&home, &id).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Succeeded
    );
    manager.tick().await.unwrap();
    tokio::time::sleep(Duration::from_millis(2200)).await;
    manager.tick().await.unwrap();
    assert!(matches!(
        agent_run::process::observe(Some(root.pid), Some(&root.token), Some(root.birth)),
        agent_run::process::ProcessState::Dead | agent_run::process::ProcessState::Reused
    ));
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .query_row(
                "SELECT COUNT(*) FROM managed_service_generations",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
}

/// [`home`] plus `extra` TOML appended to the config (more bindings,
/// providers, or core caps) and more enabled fake-token accounts.
fn home_with(extra: &str, accounts: &[&str]) -> (tempfile::TempDir, std::path::PathBuf) {
    home_in(
        std::env::var_os("AGENT_RUN_TEST_TMP")
            .unwrap_or_else(|| std::env::temp_dir().into_os_string()),
        extra,
        accounts,
    )
}

/// [`home_with`] below `base` instead of the temporary root. Every launch is
/// bound to the shared store below the home, and a Codex grant refuses a
/// store inside any temporary root its native sandbox may write, so Codex
/// fixtures live under Cargo's per-target directory instead.
/// The short name keeps their real writer socket below macOS Unix-path limits.
fn home_in(
    base: impl AsRef<Path>,
    extra: &str,
    accounts: &[&str],
) -> (tempfile::TempDir, std::path::PathBuf) {
    let temp = tempfile::Builder::new()
        .prefix("ar-")
        .tempdir_in(base)
        .unwrap();
    let root = temp.path().canonicalize().unwrap();
    agent_run::fs::private_dir(&root).unwrap();
    agent_run_store::fixture::initialize(&root).unwrap();
    // Managed-service fixtures use their own disposable home as cwd, never a
    // shared system temporary directory.
    let extra = extra.replace(
        "cwd=\"/tmp\"",
        &format!(
            "cwd={}",
            toml::Value::String(root.to_string_lossy().into_owned())
        ),
    );
    fs::create_dir_all(root.join("profiles")).unwrap();
    fs::write(root.join("profiles/review.md"),
        "+++\nrevision = \"1\"\nwrite = false\nnetwork = false\nallow_external_read_roots = false\nskills = []\nmcp = []\nrequired_constraints = []\n+++\nReview safely.\n").unwrap();
    let binary = env!("CARGO_BIN_EXE_agent-run-fixture");
    write_bridged(
        &root,
        &format!(
            r#"
schema_version = 2
[harnesses.codex]
binary = "{binary}"
home = "{root}/codex"
[harnesses.claude-code]
binary = "{binary}"
home = "{root}/claude"
[providers.glm-user]
harness = "claude-code"
connection = {{ kind = "custom", endpoint = "https://gateway.example/api", protocol = "messages" }}
auth_family = "anthropic"
limits_source = "none"
[[providers.glm-user.models]]
id = "fixture"
native_model = "fixture"
[[providers.glm-user.bindings]]
label = "work"
account = "acct-work"
{extra}"#,
            root = root.display()
        ),
    );
    let mut store = agent_run_store::fixture::open(&root).unwrap();
    for (index, id) in std::iter::once("acct-work")
        .chain(accounts.iter().copied())
        .enumerate()
    {
        // Each account needs its own reference; only the first is ever run.
        let reference = match index {
            0 => "env:FAKE_TOKEN".to_owned(),
            n => format!("env:FAKE_TOKEN_{n}"),
        };
        store
            .register_account(&AccountRecord {
                account_id: id.parse().unwrap(),
                auth_family: "anthropic".parse().unwrap(),
                secret_ref: reference.parse().unwrap(),
                status: AccountStatus::Enabled,
            })
            .unwrap();
    }
    (temp, root)
}

/// Legacy native-result fixture request with a local account pin; callback-mode
/// behavior is tested separately, so this fake engine explicitly opts out.
fn request(home: &Path) -> ProviderStartRequest {
    serde_json::from_value(serde_json::json!({
        "provider":"glm-user","model":"fixture","profile":"review","explicit_finish":false,
        "task":"fixture:answer","workdir":home,"account":"work","request_id":"provider-1",
        "orchestrator":{"transport":"codex_queue","external_session_id":"test-session"}
    }))
    .unwrap()
}

/// Returns the committed quota capacity revision; account registration in
/// the fixture home has already advanced it.
fn committed(home: &Path) -> i64 {
    agent_run_store::fixture::open(home)
        .unwrap()
        .quota_capacity_revision()
        .unwrap()
}

/// Supplies the fixed trusted candidate; user request JSON has no candidate
/// field and the store rechecks this revision under BEGIN IMMEDIATE.
fn candidates(revision: i64) -> QuotaCandidateSet {
    let account: AccountId = "acct-work".parse().unwrap();
    QuotaCandidateSet {
        provider: "glm-user".parse().unwrap(),
        model: "fixture".into(),
        intent: SelectionIntent::Pinned(account.clone()),
        candidates: vec![QuotaCandidate {
            account: account.clone(),
            rank: 0,
            physical_keys: vec![
                agent_run_domain::PhysicalQuotaKey::new(&account, "tokens").unwrap(),
            ],
            multiplier: PositiveFinite::try_from(1.0).unwrap(),
            quota_known: true,
            recovery_observed_at: None,
        }],
        capacity_revision: revision,
        quota_decision: None,
    }
}

/// Exercises correlated, empty, ambiguous and failed Claude results through the
/// real admitted provider/supervisor. All homes and inputs are disposable; every
/// control reader is bounded. Progress is never substituted for an answer.
#[tokio::test]
async fn claude_result_selection_requires_correlated_task_completion() {
    for (task, failure, count, selected) in [
        ("fixture:answer", None, 1, 1),
        ("fixture:empty-result", Some("empty_result"), 1, 1),
        ("fixture:empty-then-result", Some("ambiguous_result"), 2, 1),
        ("fixture:error", Some("runtime_failed"), 1, 1),
        ("fixture:result-then-error", Some("runtime_failed"), 2, 2),
        ("fixture:ambiguous-then-error", Some("runtime_failed"), 2, 2),
        ("fixture:nonzero-after-result", Some("nonzero_exit"), 1, 1),
        ("fixture:duplicate-result", Some("ambiguous_result"), 2, 2),
        ("fixture:unknown-result", Some("ambiguous_result"), 1, 1),
    ] {
        let (_temp, home) = home();
        let service = fixture_service(home.clone()).await;
        let mut requested = request(&home);
        requested.task = task.into();
        let admitted = service
            .admit_provider_trusted(requested, candidates(committed(&home)))
            .await
            .unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &id).await;
        let store = agent_run_store::fixture::open(&home).unwrap();
        let row = store.get(&id).unwrap();
        assert_eq!(
            row.status,
            if failure.is_some() {
                Status::Failed
            } else {
                Status::Succeeded
            },
            "{task}"
        );
        assert_eq!(row.failure_kind.as_deref(), failure, "{task}");
        assert_eq!(
            row.exit_code,
            Some(if task == "fixture:nonzero-after-result" {
                3
            } else {
                0
            }),
            "{task}"
        );
        if failure.is_none() {
            assert!(row.answer_path.is_some(), "{task}");
        } else if matches!(failure, Some("empty_result" | "ambiguous_result")) {
            assert!(row.answer_path.is_none(), "{task}");
        }
        let mut query = store.conn.prepare("SELECT data_json FROM events WHERE agent_id=? AND kind='native_result_frame_v1' ORDER BY seq").unwrap();
        let frames: Vec<serde_json::Value> = query
            .query_map([id.as_str()], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
            .collect();
        assert_eq!(frames.len(), count, "{task}");
        assert_eq!(frames[0]["index"], 1);
        let exit: String = store.conn.query_row("SELECT data_json FROM events WHERE agent_id=? AND kind='native_result_exit_v1' ORDER BY seq DESC LIMIT 1", [id.as_str()], |row| row.get(0)).unwrap();
        let exit: serde_json::Value = serde_json::from_str(&exit).unwrap();
        assert_eq!(exit["exit_code"], row.exit_code.unwrap());
        assert_eq!(exit["selected_index"], selected, "{task}");
        assert_eq!(exit["frames"], frames.len());
        let cleanup: String = store.conn.query_row("SELECT cleanup_proof_json FROM attempts WHERE agent_id=? ORDER BY number DESC LIMIT 1", [id.as_str()], |row| row.get(0)).unwrap();
        let cleanup: serde_json::Value = serde_json::from_str(&cleanup).unwrap();
        assert_eq!(cleanup["confirmed"], true);
        assert_eq!(cleanup["group_gone"], true);
        assert_eq!(cleanup["descendants_gone"], true);
        let diagnostics = serde_json::to_string(&frames).unwrap();
        for forbidden in [
            "fixture partial",
            "fixture final answer",
            "synthetic-token",
            "foreign-input",
            "user_message_uuid",
            "session_id",
        ] {
            assert!(
                !diagnostics.contains(forbidden),
                "{task}: leaked {forbidden}"
            );
        }
    }
}

/// The real supervisor keeps the chosen attempt through transcript, process
/// proof, sealed answer, terminal cleanup and exactly one delivery notice.
#[tokio::test]
async fn provider_start_completes_one_owned_fake_engine_attempt() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let request = request(&home);
    let admitted = service
        .admit_provider_trusted(request.clone(), candidates(committed(&home)))
        .await
        .unwrap();
    assert_eq!(admitted["created"], true);
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let attempt = admitted["attempt_id"].as_str().unwrap().to_owned();
    let stored_identity = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap()
        .identity
        .unwrap()
        .to_string();
    assert!(!stored_identity.contains("synthetic-token"));
    assert!(!stored_identity.contains("env:FAKE_TOKEN"));
    // The supervisor runs from the frozen configuration; the current one only
    // has to keep the Bridge route.
    edit_config(&home, |config| {
        let delivery = config["delivery"].clone();
        *config = toml::toml! {
            schema_version = 2
            [memory_brief]
            enabled = false
        }
        .into();
        config
            .as_table_mut()
            .unwrap()
            .insert("delivery".into(), delivery);
    });
    fs::write(home.join("fixture-pause-terminal-1"), "pause").unwrap();
    let mut child = supervisor(&home, &id).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !home.join("fixture-paused-terminal-1").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("provider terminal barrier");
    let captured = agent_run_store::fixture::open(&home)
        .unwrap()
        .remembered_processes("attempt", &attempt)
        .unwrap()
        .unwrap()
        .snapshot()
        .unwrap();
    assert!(captured.descendants_observed);
    assert!(
        !serde_json::to_string(&captured)
            .unwrap()
            .contains("synthetic-token")
    );
    fs::write(home.join("fixture-resume-terminal-1"), "resume").unwrap();
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.success(), "supervisor exit: {exit}");
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Succeeded);
    assert_eq!(
        service.answer(&id).unwrap()["content"],
        "fixture final answer\n"
    );
    let (selected, active, cleanup, process): (String, i64, Option<String>, Option<String>) = store
        .conn
        .query_row(
            "SELECT selected_account_id,ownership_active,cleanup_proof_json,process_identity \
             FROM attempts WHERE id=?",
            [&attempt],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(selected, "acct-work");
    assert_eq!(active, 0);
    assert!(cleanup.is_some() && process.is_some());
    assert!(
        store
            .remembered_processes("attempt", &attempt)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .last_event(&id, "process_summary_v1")
            .unwrap()
            .is_some()
    );
    assert!(captured.descendants_observed);
    assert_eq!(Some(&captured.leader.token), process.as_ref());
    assert!(
        !serde_json::to_string(&captured)
            .unwrap()
            .contains("synthetic-token")
    );
    let attached: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND attempt_id=?",
            rusqlite::params![id.as_str(), attempt],
            |row| row.get(0),
        )
        .unwrap();
    assert!(attached >= 2);
    let assistant_text: String = store
        .conn
        .query_row(
            "SELECT COALESCE(group_concat(content, ''),'') FROM messages \
             WHERE agent_id=? AND attempt_id=? AND role='assistant'",
            rusqlite::params![id.as_str(), attempt],
            |row| row.get(0),
        )
        .unwrap();
    assert!(assistant_text.contains("fixture partial"));
    let deliveries: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(deliveries, 1);
    let replay = service
        .admit_provider_trusted(request, candidates(committed(&home)))
        .await
        .unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], admitted["agent_id"]);
}

/// The supervisor records the Bridge route at launch and hands a steer over
/// instead of writing it, with or without an explicit finish.
#[tokio::test]
async fn provider_supervisor_fixes_the_worker_input_route() {
    for explicit_finish in [true, false] {
        let (_temp, home) = home();
        let owners = bridge_directory(&home).join("o");
        let _cleanup = ServiceProcesses(home.clone());
        let service = fixture_service(home.clone()).await;
        let mut request = request(&home);
        request.explicit_finish = explicit_finish;
        request.task = "fixture:hang".into();
        let admitted = service
            .admit_provider_trusted(request, candidates(committed(&home)))
            .await
            .unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        let mut child = supervisor(&home, &id).await;
        let store = agent_run_store::fixture::open(&home).unwrap();
        // Waits for one value of the running execution.
        let read = async |sql: &str| {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let value: Option<String> = store
                        .conn
                        .query_row(sql, [id.as_str()], |row| row.get(0))
                        .optional()
                        .unwrap()
                        .flatten();
                    if let Some(value) = value {
                        break value;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{explicit_finish}: no result for {sql}"))
        };
        let recorded = read(
            "SELECT json_extract(data_json,'$.route') FROM events WHERE agent_id=? AND kind='worker_input_route'",
        )
        .await;
        assert_eq!(recorded, "bridge");
        // Release 0.40.0 refuses unknown keys in a frozen identity, so the route
        // setting must not be one of them.
        let frozen = store.get(&id).unwrap().identity.unwrap();
        assert_eq!(
            frozen.pointer("/provider_config/delivery/bridge/worker_input"),
            None
        );
        read("SELECT status FROM agents WHERE id=? AND status='running'").await;
        assert_eq!(
            fs::read_dir(&owners).unwrap().count(),
            1,
            "{explicit_finish}"
        );
        store_of(&home)
            .enqueue(&id, "steer", &serde_json::json!({"text":"go on"}))
            .unwrap();
        let text = read(
            "SELECT json_extract(payload_json,'$.bridge.text') FROM commands WHERE agent_id=? AND kind='steer'",
        )
        .await;
        assert_eq!(text, "go on");
        let state = read("SELECT state FROM commands WHERE agent_id=? AND kind='steer'").await;
        assert_eq!(state, "claimed", "nothing was written for Bridge");
        store_of(&home)
            .enqueue(&id, "cancel", &serde_json::json!({}))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap();
    }
}

/// A launch whose instructions Bridge could not deliver admits nothing and names
/// what is missing: the `direct` setting, the owner settings of the harness, or
/// the hook that tells Bridge the session.
#[tokio::test]
async fn provider_admission_refuses_a_launch_bridge_cannot_serve() {
    type Edit = fn(&mut toml::Value);
    let direct: Edit = |config| {
        config["delivery"]["bridge"]["worker_input"] = "direct".into();
    };
    let unowned: Edit = |config| {
        config["environments"]["bridge-owner"]["variables"]
            .as_table_mut()
            .unwrap()
            .remove("BRIDGE_NATIVE_OWNER_CHANNEL");
    };
    let unhooked: Edit = |config| {
        config["harnesses"]["claude-code"]
            .as_table_mut()
            .unwrap()
            .remove("hooks");
    };
    for (edit, missing) in [
        (direct, "worker_input = \"direct\" was removed"),
        (unowned, "BRIDGE_NATIVE_OWNER_CHANNEL"),
        (unhooked, "bridge-hook"),
    ] {
        let (_temp, home) = home();
        edit_config(&home, edit);
        let service = fixture_service(home.clone()).await;
        for explicit_finish in [true, false] {
            let mut request = request(&home);
            request.explicit_finish = explicit_finish;
            let error = service
                .admit_provider_trusted(request, candidates(committed(&home)))
                .await
                .unwrap_err()
                .to_string();
            assert!(
                (missing.contains("removed") || error.contains("bridge_required: "))
                    && error.contains(missing),
                "{missing}: {error}"
            );
        }
        let admitted: i64 = store_of(&home)
            .conn
            .query_row("SELECT COUNT(*) FROM agents", [], |row| row.get(0))
            .unwrap();
        assert_eq!(admitted, 0, "{missing}");
    }
}

/// Serves a scripted Bridge channel in `directory`: it takes every session request
/// but the first registration or, like an older Bridge, refuses all. Sends each received line and `None` at
/// the end of a connection that sent one.
#[cfg(target_os = "linux")]
fn scripted_bridge(
    directory: &Path,
    offers: bool,
) -> (
    std::path::PathBuf,
    std::sync::mpsc::Receiver<Option<serde_json::Value>>,
) {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::{fs::PermissionsExt, net::UnixListener};
    let channel = directory.join("c.sock");
    let _ = fs::remove_file(&channel);
    let listener = UnixListener::bind(&channel).unwrap();
    fs::set_permissions(&channel, fs::Permissions::from_mode(0o600)).unwrap();
    let (lines, received) = std::sync::mpsc::channel();
    let refuse = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let (mut stream, lines) = (stream.unwrap(), lines.clone());
            let refuse = refuse.clone();
            std::thread::spawn(move || {
                let reader = BufReader::new(stream.try_clone().unwrap());
                let mut spoke = false;
                for line in reader.lines().map_while(Result::ok) {
                    let line: serde_json::Value = serde_json::from_str(&line).unwrap();
                    spoke = true;
                    let report = line["op"] == "session_turn";
                    let refused = !offers
                        || line["op"] == "session_register"
                            && refuse.swap(false, std::sync::atomic::Ordering::SeqCst);
                    let _ = lines.send(Some(line));
                    if !report {
                        let answer: &[u8] = if refused {
                            b"{\"result\":\"refused\",\"class\":\"not_evidence\",\"detail\":\"malformed channel request\"}\n"
                        } else {
                            b"{\"result\":\"ok\"}\n"
                        };
                        let _ = stream.write_all(answer);
                    }
                }
                if spoke {
                    let _ = lines.send(None);
                }
            });
        }
    });
    (channel, received)
}

/// The supervisor of a research-only worker registers the session with a Bridge
/// that offers it and gives the harness nothing; a steer then waits for Bridge. An
/// older Bridge refuses the offer, and the supervisor ends the run before it
/// spawns the harness.
///
/// `AGENT_RUN_JOINT_SOCKETS` may name a private directory for the sockets when the
/// temporary directory is too long for them.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn the_supervisor_registers_a_research_only_session() {
    use std::os::unix::fs::MetadataExt;
    for offers in [true, false] {
        let (_temp, home) = home();
        let short = tempfile::Builder::new().prefix("b").tempdir().unwrap();
        let sockets = std::env::var_os("AGENT_RUN_JOINT_SOCKETS")
            .map_or_else(|| short.path().to_owned(), Into::into)
            .canonicalize()
            .unwrap();
        agent_run::fs::private_dir(&sockets).unwrap();
        let (channel, received) = scripted_bridge(&sockets, offers);
        fs::write(
            home.join("profiles/review.md"),
            "+++\nrevision = \"1\"\nwrite = false\nnetwork = true\nallow_external_read_roots = false\nskills = []\nmcp = []\nrequired_constraints = [\"research_tools_only\"]\n+++\nResearch.\n",
        )
        .unwrap();
        edit_config(&home, |config| {
            let variables = &mut config["environments"]["bridge-owner"]["variables"];
            variables["BRIDGE_NATIVE_OWNER_CHANNEL"] = channel.to_str().unwrap().into();
            variables["BRIDGE_NATIVE_OWNER_DIRECTORY"] = sockets.to_str().unwrap().into();
        });
        let _cleanup = ServiceProcesses(home.clone());
        let service = fixture_service(home.clone()).await;
        let mut request = request(&home);
        request.explicit_finish = true;
        request.task = "fixture:hang".into();
        let admitted = service
            .admit_provider_trusted(request, candidates(committed(&home)))
            .await
            .unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        let mut child = supervisor(&home, &id).await;
        let next = || {
            tokio::task::block_in_place(|| received.recv_timeout(Duration::from_secs(20))).unwrap()
        };
        let uid = fs::metadata(&home).unwrap().uid();
        assert_eq!(
            next().unwrap(),
            serde_json::json!({"op":"session_offer","v":1,"harness":"ClaudeCode","producer_uid":uid,"producers":["agent-run"]})
        );
        assert_eq!(next(), None);
        if !offers {
            tokio::time::timeout(Duration::from_secs(20), child.wait())
                .await
                .unwrap()
                .unwrap();
            let row = store_of(&home).get(&id).unwrap();
            assert_eq!(row.status, Status::Failed);
            let failure = row.failure_text.unwrap_or_default();
            assert!(
                failure.contains("bridge_required: Agent Bridge did not offer"),
                "{failure}"
            );
            assert_eq!(row.process_group_id, None, "no harness was spawned");
            // Only the scripted channel is left.
            assert_eq!(fs::read_dir(&sockets).unwrap().count(), 1);
            continue;
        }
        let store = store_of(&home);
        // Waits for one value of the running execution.
        let read = async |sql: &str| {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let value: Option<String> = store
                        .conn
                        .query_row(sql, [id.as_str()], |row| row.get(0))
                        .optional()
                        .unwrap()
                        .flatten();
                    if let Some(value) = value {
                        break value;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("no result for {sql}"))
        };
        assert_eq!(
            read("SELECT json_extract(data_json,'$.route') FROM events WHERE agent_id=? AND kind='worker_input_route'").await,
            "bridge"
        );
        let pid = read(
            "SELECT CAST(process_group_id AS TEXT) FROM agents WHERE id=? AND status='running'",
        )
        .await;
        let entered: Vec<String> = fs::read(format!("/proc/{pid}/environ"))
            .unwrap()
            .split(|byte| *byte == 0)
            .map(|entry| String::from_utf8_lossy(entry).into_owned())
            .filter(|entry| entry.starts_with("BRIDGE_"))
            .collect();
        assert_eq!(entered, [""; 0]);
        store_of(&home)
            .enqueue(&id, "steer", &serde_json::json!({"text":"go on"}))
            .unwrap();
        // The refused registration is journaled, then the one that Bridge takes.
        let refused = next().unwrap();
        assert_eq!(refused["op"], "session_register");
        assert_eq!(next(), None);
        let line = next().unwrap();
        assert_eq!(line["op"], "session_register");
        let events = read("SELECT CASE COUNT(*) WHEN 2 THEN GROUP_CONCAT(data_json) END FROM (SELECT data_json FROM events WHERE agent_id=? AND attempt_id IS NOT NULL AND kind='worker_input_session_v1' ORDER BY seq)").await;
        let events: serde_json::Value = serde_json::from_str(&format!("[{events}]")).unwrap();
        assert_eq!(
            events,
            serde_json::json!([
                {"state":"refused","class":"not_evidence","detail":"malformed channel request"},
                {"state":"registered"},
            ])
        );
        assert_eq!(line["native_pid"].to_string(), pid);
        assert_eq!(line["producers"], serde_json::json!(["agent-run"]));
        assert_eq!(line["turn"], "running");
        assert!(Path::new(line["owner_socket"].as_str().unwrap()).exists());
        let text = read("SELECT json_extract(payload_json,'$.bridge.text') FROM commands WHERE agent_id=? AND kind='steer'").await;
        assert_eq!(text, "go on");
        store_of(&home)
            .enqueue(&id, "cancel", &serde_json::json!({}))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next(), None, "the registration ends with the worker");
        // Only the scripted channel is left.
        assert_eq!(fs::read_dir(&sockets).unwrap().count(), 1);
    }
}

/// Opens a separate fixture connection to `home`.
fn store_of(home: &Path) -> agent_run_store::Store<'static> {
    agent_run_store::fixture::open(home).unwrap()
}

/// Missing managed-only identity evidence must not fail an ordinary launch.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn ordinary_provider_runs_when_managed_incarnation_is_unavailable() {
    let (_temp, home) = home();
    fs::write(home.join("fixture-unavailable-incarnation"), "").unwrap();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Succeeded);
    let (state, pid, leader): (String, Option<u32>, Option<String>) = store.conn.query_row(
        "SELECT l.state,l.pid,t.process_identity FROM attempt_launches l JOIN attempts t ON t.id=l.attempt_id WHERE l.execution_id=?",
        [id.as_str()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).unwrap();
    assert_eq!(state, "unknown");
    assert!(pid.is_none());
    assert!(leader.is_some());
}

/// Provider admission records the revision of the skill bytes the configured
/// plugin will actually supply, not of a differing catalog duplicate, and the
/// detached supervisor then launches that unchanged plugin to completion.
#[tokio::test]
async fn admission_freezes_configured_plugin_skill_revision_and_launches() {
    let (_temp, home) = home();
    let catalog = home.join("skills/demo");
    fs::create_dir_all(&catalog).unwrap();
    fs::write(catalog.join("SKILL.md"), "Catalog duplicate.\n").unwrap();
    let plugin = home.join("demo-plugin");
    fs::create_dir_all(plugin.join(".claude-plugin")).unwrap();
    fs::write(
        plugin.join(".claude-plugin/plugin.json"),
        r#"{"name":"demo-plugin","version":"1.0.0"}"#,
    )
    .unwrap();
    fs::create_dir_all(plugin.join("skills/demo")).unwrap();
    fs::write(
        plugin.join("skills/demo/SKILL.md"),
        "Configured plugin bytes.\n",
    )
    .unwrap();
    fs::write(home.join("profiles/review.md"),
        "+++\nrevision = \"1\"\nwrite = false\nnetwork = false\nallow_external_read_roots = false\nskills = [\"demo\"]\nmcp = []\nrequired_constraints = []\n+++\nReview safely.\n").unwrap();
    let config = fs::read_to_string(home.join("config.toml")).unwrap();
    let claude_home = format!("home = \"{}/claude\"\n", home.display());
    assert!(config.contains(&claude_home));
    fs::write(
        home.join("config.toml"),
        config.replacen(
            &claude_home,
            &format!("{claude_home}plugins = [\"{}\"]\n", plugin.display()),
            1,
        ),
    )
    .unwrap();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let identity = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap()
        .identity
        .unwrap();
    let frozen = &identity["authority"]["role_payload"]["skills"][0];
    assert_eq!(frozen["id"], "demo");
    let plugin_revision =
        agent_run_config::role_plan::tree_revision(&plugin.join("skills/demo")).unwrap();
    assert_eq!(frozen["revision"], plugin_revision);
    assert_ne!(
        plugin_revision,
        agent_run_config::role_plan::tree_revision(&catalog).unwrap()
    );
    let mut child = supervisor(&home, &id).await;
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.success(), "supervisor exit: {exit}");
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded);
}

/// A valid result does not end a still-live provider engine. Old admission age
/// never signals it; explicit cancellation preserves transcript and cleanup evidence.
#[tokio::test]
async fn result_then_hang_waits_for_explicit_cancellation() {
    let (_temp, home) = home();
    let _processes = ServiceProcesses(home.clone());
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.task = "fixture:result-then-hang".into();
    let admitted = service
        .admit_provider_trusted(request, candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(&home, &id).await;
    let started = std::time::Instant::now();
    loop {
        let count: i64 = agent_run_store::fixture::open(&home).unwrap().conn.query_row(
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='assistant' AND content LIKE '%fixture partial%'",
            [id.as_str()], |r| r.get(0),
        ).unwrap();
        if count > 0 {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .execute(
            "UPDATE agents SET created_at=created_at-7776000 WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), child.wait())
            .await
            .is_err()
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Running
    );
    assert_eq!(service.answer(&id).unwrap()["available"], false);
    service.cancel(&id).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Cancelled);
    assert!(
        store
            .last_event(&id, "run_deadline_expired")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.last_event(&id, "process_cleanup").unwrap().unwrap()["confirmed"],
        true
    );
}

/// Automatic selection freezes the eligible scope without inventing a
/// provider-local account pin or a fixed global login reference.
#[tokio::test]
async fn provider_auto_start_uses_trusted_candidate_and_completes() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.account = None;
    request.request_id = Some("provider-auto".into());
    let mut selected = candidates(committed(&home));
    selected.intent = SelectionIntent::Auto;
    let admitted = service
        .admit_provider_trusted(request, selected)
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(
        store.get(&id).unwrap().identity.unwrap()["authority"]["role_payload"]["auth"]["mode"],
        "global"
    );
    assert_eq!(store.provider_attempt(&id).unwrap().1.as_str(), "acct-work");
    let mut child = supervisor(&home, &id).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Succeeded
    );
}

/// Cancellation queued before spawn closes the exact owned attempt with
/// never-spawned proof and no fabricated process identity or answer.
#[tokio::test]
async fn provider_cancel_before_spawn_releases_only_its_attempt() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    agent_run_store::fixture::open(&home)
        .unwrap()
        .enqueue(&id, "cancel", &serde_json::json!({}))
        .unwrap();
    let mut child = supervisor(&home, &id).await;
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.success());
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Cancelled);
    let (active, proof, process): (i64, Option<String>, Option<String>) = store.conn.query_row(
        "SELECT ownership_active,cleanup_proof_json,process_identity FROM attempts WHERE agent_id=?",
        [id.as_str()], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    assert_eq!(active, 0);
    assert_eq!(proof.as_deref(), Some("{\"never_spawned\":true}"));
    assert_eq!(process, None);
    assert_eq!(service.answer(&id).unwrap()["available"], false);
}

/// An explicit-finish launch whose known launch secrets exceed the writer's
/// finish-guard bound fails before the spawn claim: the run ends failed with
/// a fixed diagnostic, no native child, a never-spawned proof and no active
/// ownership, so neither the attempt nor agent capacity stays held.
#[tokio::test]
async fn oversized_finish_guard_fails_before_the_spawn_claim() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.explicit_finish = true;
    let admitted = service
        .admit_provider_trusted(request, candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    // The selected credential becomes ANTHROPIC_AUTH_TOKEN in the launch.
    let oversized = "s".repeat(13 * 1024);
    let mut child = test_broker::spawn_supervisor_with_env(
        env!("CARGO_BIN_EXE_agent-run"),
        &home,
        &id,
        &[
            ("HOME", home.as_os_str()),
            ("FAKE_TOKEN", std::ffi::OsStr::new(&oversized)),
        ],
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Failed);
    let text = row.failure_text.unwrap_or_default();
    assert!(
        text.contains("launch secret context exceeds the writer hello bound"),
        "{text}"
    );
    assert!(!text.contains(&oversized[..64]));
    let (active, proof, process, phase): (i64, Option<String>, Option<String>, String) = store
        .conn
        .query_row(
            "SELECT ownership_active,cleanup_proof_json,process_identity,phase FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(active, 0);
    assert_eq!(proof.as_deref(), Some("{\"never_spawned\":true}"));
    assert_eq!(process, None);
    assert_eq!(phase, "cleanup_complete");
    let live: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM agents WHERE finished_at IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(live, 0, "no admitted execution keeps capacity");
}

/// A changed sealed role cannot acquire different grants on retry; the
/// pre-spawn failure closes the owned attempt without a process identity.
#[tokio::test]
async fn provider_supervisor_refuses_tampered_role_authority() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let mut identity = store.get(&id).unwrap().identity.unwrap();
    identity["authority"]["role_payload"]["grants"]["network"] = serde_json::json!(true);
    store
        .conn
        .execute(
            "UPDATE agents SET identity_json=? WHERE id=?",
            rusqlite::params![identity.to_string(), id.as_str()],
        )
        .unwrap();
    let mut child = supervisor(&home, &id).await;
    let _ = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Failed);
    let (active, proof, process): (i64, Option<String>, Option<String>) = store
        .conn
        .query_row(
            "SELECT ownership_active,cleanup_proof_json,process_identity FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(active, 0);
    assert_eq!(proof.as_deref(), Some("{\"never_spawned\":true}"));
    assert_eq!(process, None);
}

/// A changed stored provider setting without the original snapshot digest
/// cannot alter the model or executable after admission.
#[tokio::test]
async fn provider_supervisor_refuses_tampered_config_snapshot() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let mut identity = store.get(&id).unwrap().identity.unwrap();
    identity["provider_config"]["providers"]["glm-user"]["models"][0]["native_model"] =
        serde_json::json!("different-native-model");
    store
        .conn
        .execute(
            "UPDATE agents SET identity_json=? WHERE id=?",
            rusqlite::params![identity.to_string(), id.as_str()],
        )
        .unwrap();
    let mut child = supervisor(&home, &id).await;
    let _ = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Failed);
    let (active, process): (i64, Option<String>) = store
        .conn
        .query_row(
            "SELECT ownership_active,process_identity FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((active, process), (0, None));
}

/// A shared worker records a changed provider snapshot as a failed run after
/// authenticating the fixed writer, without starting an engine.
#[tokio::test]
async fn shared_supervisor_finalizes_tampered_config_snapshot() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let writer = home.join("writer.sock");
    let operator = home.join("api.sock");
    let store = agent_run_store::fixture::open(&home).unwrap();
    let mut identity = store.get(&id).unwrap().identity.unwrap();
    identity["system_route"] = serde_json::json!({
        "provider":"glm-user", "harness":"claude-code", "state_home":home,
        "private_home":home, "operator_socket":operator, "writer_socket":writer,
        "worker_socket":home.join("worker.sock"), "fingerprint":"a".repeat(64)
    });
    identity["provider_config"]["providers"]["glm-user"]["models"][0]["native_model"] =
        serde_json::json!("different-native-model");
    store
        .conn
        .execute(
            "UPDATE agents SET identity_json=? WHERE id=?",
            rusqlite::params![identity.to_string(), id.as_str()],
        )
        .unwrap();
    fs::create_dir_all(home.join("agents").join(id.as_str())).unwrap();
    let mut child = test_broker::spawn_supervisor_with_env(
        env!("CARGO_BIN_EXE_agent-run"),
        &home,
        &id,
        &[
            ("HOME", home.as_os_str()),
            ("FAKE_TOKEN", std::ffi::OsStr::new("synthetic-token")),
            ("AGENT_RUN_SYSTEM_WRITER_SOCKET", writer.as_os_str()),
            ("AGENT_RUN_SYSTEM_OPERATOR_SOCKET", operator.as_os_str()),
        ],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Failed);
    let (active, process): (i64, Option<String>) = store
        .conn
        .query_row(
            "SELECT ownership_active,process_identity FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((active, process), (0, None));
}

/// A binary disappearing after valid admission is rechecked before launch.
/// The owned attempt proves no child existed and is released without pretending
/// that a process was cleaned; preflight cannot eliminate mutable file races.
#[tokio::test]
async fn provider_binary_disappearing_after_admission_never_spawns() {
    let (_temp, home) = home();
    let path = home.join("config.toml");
    let config = fs::read_to_string(&path).unwrap();
    let missing = home.join("disappearing-engine");
    fs::copy(env!("CARGO_BIN_EXE_agent-run-fixture"), &missing).unwrap();
    fs::write(
        &path,
        config.replace(
            env!("CARGO_BIN_EXE_agent-run-fixture"),
            missing.to_str().unwrap(),
        ),
    )
    .unwrap();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    fs::remove_file(&missing).unwrap();
    let mut child = supervisor(&home, &id).await;
    let _ = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Failed);
    let (active, proof, process): (i64, Option<String>, Option<String>) = store
        .conn
        .query_row(
            "SELECT ownership_active,cleanup_proof_json,process_identity FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(active, 0);
    assert_eq!(proof.as_deref(), Some("{\"never_spawned\":true}"));
    assert_eq!(process, None);
}

/// A definite supervisor spawn refusal while the broker stays alive does not
/// strand the admitted run: the prepared attempt is certified never spawned,
/// the run ends `failed` once with one terminal delivery record, and the
/// start result already carries that durable terminal view.
#[tokio::test]
async fn provider_supervisor_spawn_refusal_ends_the_run_durably() {
    let (_temp, home) = home();
    fs::write(home.join("fixture-supervisor-spawn-error"), "").unwrap();
    let broker = test_broker::broker_for(&home).await;
    let service = fixture_service(home.clone())
        .await
        .with_writer(broker.writer());
    let result = service
        .start_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    assert_eq!(result["created"], true);
    assert_eq!(result["agent"]["status"], "failed", "{result}");
    // The exported DTO accepts the real provider start response.
    let typed: agent_run_domain::views::StartResult =
        serde_json::from_value(result.clone()).unwrap();
    assert_eq!(typed.attempt_id.as_deref(), result["attempt_id"].as_str());
    assert!(typed.attempt_id.is_some());
    let id: AgentId = serde_json::from_value(result["agent_id"].clone()).unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Failed);
    assert_eq!(row.failure_kind.as_deref(), Some("supervisor_spawn_failed"));
    let (active, proof): (i64, Option<String>) = store
        .conn
        .query_row(
            "SELECT ownership_active,cleanup_proof_json FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(active, 0);
    assert_eq!(proof.as_deref(), Some("{\"never_spawned\":true}"));
    let terminal: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='status'",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(terminal >= 1);
    let deliveries: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(deliveries <= 1, "at most one terminal delivery record");
}

/// PIDs the fork-before-wrap fixture engine recorded in `home`.
#[cfg(target_os = "linux")]
fn fork_before_wrap_pids(home: &Path) -> Vec<i32> {
    ["fork-leader.pid", "fork-child.pid", "fork-daemon.pid"]
        .iter()
        .map(|name| {
            fs::read_to_string(home.join(name))
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        })
        .collect()
}

/// Whether `pid` is gone or only an unreaped zombie.
#[cfg(target_os = "linux")]
fn ended(pid: i32) -> bool {
    agent_run_platform::process::inspect(pid).map_or(true, |now| now.zombie)
}

/// Run one provider attempt whose engine forks a child and a daemon and then
/// has its launch wrapping fail; returns the execution and its attempt row.
#[cfg(target_os = "linux")]
async fn wrap_failure_run(home: &Path) -> (AgentId, i64, Option<String>, Option<String>) {
    fs::write(home.join("fixture-wrap-failure"), "").unwrap();
    fs::write(home.join("fixture-fork-before-wrap"), "").unwrap();
    let service = fixture_service(home.to_path_buf()).await;
    let admitted = service
        .admit_provider_trusted(request(home), candidates(committed(home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(home, &id).await;
    let _ = tokio::time::timeout(Duration::from_secs(30), child.wait())
        .await
        .unwrap()
        .unwrap();
    let store = agent_run_store::fixture::open(home).unwrap();
    let (active, proof, process): (i64, Option<String>, Option<String>) = store
        .conn
        .query_row(
            "SELECT ownership_active,cleanup_proof_json,process_identity FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    (id, active, proof, process)
}

/// The private recovery receipt sealed for the execution's only attempt.
#[cfg(target_os = "linux")]
fn recovery_receipt(home: &Path, id: &AgentId) -> serde_json::Value {
    let store = agent_run_store::fixture::open(home).unwrap();
    let attempt: String = store
        .conn
        .query_row(
            "SELECT id FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    let path = home
        .join("agents")
        .join(id.as_str())
        .join(format!("recovery.{attempt}.json"));
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

/// Whether `receipt` captured each of `pids`.
#[cfg(target_os = "linux")]
fn receipt_holds(receipt: &serde_json::Value, pids: &[i32]) -> bool {
    let members = receipt["ownership"]["members"].as_array().unwrap();
    pids.iter()
        .all(|pid| members.iter().any(|member| member["pid"] == *pid))
}

/// Run broker recovery for a finished supervisor; returns the attempt's
/// `ownership_active` and its recorded unresolved-cleanup reasons.
#[cfg(target_os = "linux")]
async fn recover(home: &Path, id: &AgentId) -> (i64, Vec<String>) {
    let service = fixture_service(home.to_path_buf()).await;
    service.reconcile().await.unwrap();
    service.reconcile().await.unwrap();
    let store = agent_run_store::fixture::open(home).unwrap();
    let active = store
        .conn
        .query_row(
            "SELECT ownership_active FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    let reasons = store
        .conn
        .prepare(
            "SELECT json_extract(data_json,'$.reason') FROM events \
             WHERE agent_id=? AND kind='attempt_cleanup_unresolved'",
        )
        .unwrap()
        .query_map([id.as_str()], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    (active, reasons)
}

/// The cleanup verdict recorded for a launch that failed after its start.
#[cfg(target_os = "linux")]
fn launch_failure_verdict(home: &Path, id: &AgentId) -> String {
    let store = agent_run_store::fixture::open(home).unwrap();
    let data: String = store
        .conn
        .query_row(
            "SELECT data_json FROM events WHERE agent_id=? AND kind='provider_launch_failed_after_start_v1'",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str::<serde_json::Value>(&data).unwrap()["cleanup"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// A launch whose wrapping fails after the engine forked is never certified
/// never-spawned: the root is recorded, the whole tree (child and daemon) is
/// killed by the ordinary cleanup and only a confirmed proof is recorded.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_launch_failing_after_start_cleans_its_tree_and_is_not_never_spawned() {
    let (_temp, home) = home();
    let (id, active, proof, process) = wrap_failure_run(&home).await;
    assert_eq!(launch_failure_verdict(&home, &id), "confirmed");
    assert!(process.is_some(), "the started root was recorded");
    // The confirmed proof is recorded; recovery honours it to release.
    assert_eq!(active, 1);
    let phase: String = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT phase FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(phase, "cleanup_complete");
    let proof: serde_json::Value = serde_json::from_str(&proof.unwrap()).unwrap();
    assert_eq!(proof["confirmed"], true, "{proof}");
    assert!(proof.get("never_spawned").is_none(), "{proof}");
    let receipt = recovery_receipt(&home, &id);
    assert!(
        receipt_holds(&receipt, &fork_before_wrap_pids(&home)),
        "{receipt}"
    );
    assert_eq!(receipt["cleanup"]["confirmed"], true, "{receipt}");
    for pid in fork_before_wrap_pids(&home) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !ended(pid) {
            assert!(
                std::time::Instant::now() < deadline,
                "engine tree member {pid} survived"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // Recovery honours the recorded confirmed proof and releases ownership.
    let (active, reasons) = recover(&home, &id).await;
    assert_eq!(active, 0, "{reasons:?}");
    assert!(reasons.is_empty(), "{reasons:?}");
}

/// When the started root cannot be identified nothing can be proven: the
/// outcome is `cleanup unconfirmed`, ownership stays active for recovery and
/// the attempt is not certified never-spawned.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_unprovable_started_launch_keeps_ownership() {
    let (_temp, home) = home();
    fs::write(home.join("fixture-hide-started-owner"), "").unwrap();
    let (id, active, proof, _) = wrap_failure_run(&home).await;
    let pids = fork_before_wrap_pids(&home);
    let alive = pids.iter().all(|pid| !ended(*pid));
    for pid in &pids {
        // SAFETY: exact fixture PIDs recorded by this test's engine.
        unsafe { libc::kill(*pid, libc::SIGKILL) };
    }
    assert_eq!(launch_failure_verdict(&home, &id), "unconfirmed");
    assert_eq!(active, 1, "ownership retained");
    assert_eq!(proof, None, "no cleanup or never-spawned proof");
    assert!(alive, "an unverified tree was signalled");
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert!(!store.get(&id).unwrap().status.terminal());
    // Without a recorded identity recovery can prove nothing: it keeps the
    // attempt owned with a typed blocker instead of releasing it.
    let (active, reasons) = recover(&home, &id).await;
    assert_eq!(active, 1);
    assert_eq!(reasons, vec!["no_process_evidence".to_owned()]);
}

/// When the writer refuses the captured tree, the confirmed cleanup cannot be
/// relied on for release: ownership stays active and the outcome is
/// `cleanup unconfirmed`, while the local recovery receipt still holds every
/// captured identity of the tree.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_refused_ownership_write_keeps_the_started_launch_owned() {
    let (_temp, home) = home();
    agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .execute_batch(
            "CREATE TRIGGER fixture_refuse_members BEFORE INSERT ON process_members \
             BEGIN SELECT RAISE(ABORT,'fixture ownership refusal'); END;",
        )
        .unwrap();
    let (id, active, proof, process) = wrap_failure_run(&home).await;
    assert_eq!(launch_failure_verdict(&home, &id), "unconfirmed");
    assert!(process.is_some(), "the root itself was recorded");
    assert_eq!(active, 1, "ownership retained");
    assert_eq!(proof, None, "no proof without persisted ownership");
    let receipt = recovery_receipt(&home, &id);
    assert!(
        receipt_holds(&receipt, &fork_before_wrap_pids(&home)),
        "{receipt}"
    );
    for pid in fork_before_wrap_pids(&home) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !ended(pid) {
            assert!(
                std::time::Instant::now() < deadline,
                "engine tree member {pid} survived"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // Recovery acts on SQLite rows only. With the root recorded but no member
    // rows it cannot verify descendants after the leader is gone, so it keeps
    // the attempt owned with a typed blocker; the receipt is for investigation.
    let (active, reasons) = recover(&home, &id).await;
    assert_eq!(active, 1, "{reasons:?}");
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(
        [
            "leader_gone_descendants_unverifiable",
            "no_process_evidence"
        ]
        .contains(&reasons[0].as_str()),
        "{reasons:?}"
    );
}

/// A second enabled account on `glm-user` and an alias provider binding the
/// first account again under another label.
const TWO_ACCOUNTS: &str = r#"
[[providers.glm-user.bindings]]
label = "alt"
account = "acct-alt"
[providers.glm-alias]
harness = "claude-code"
connection = { kind = "custom", endpoint = "https://gateway.example/api", protocol = "messages" }
auth_family = "anthropic"
limits_source = "none"
[[providers.glm-alias.models]]
id = "fixture"
native_model = "fixture"
[[providers.glm-alias.bindings]]
label = "shared"
account = "acct-work"
"#;

/// One strict request on `provider` with `request_id` and optional pin label.
fn request_for(
    home: &Path,
    provider: &str,
    request_id: &str,
    pin: Option<&str>,
) -> ProviderStartRequest {
    let mut request = request(home);
    request.provider = provider.parse().unwrap();
    request.request_id = Some(request_id.into());
    request.account = pin.map(|label| label.parse().unwrap());
    request
}

/// Returns the admitted attempt's selected global account.
fn selected(home: &Path, admitted: &serde_json::Value) -> String {
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    agent_run_store::fixture::open(home)
        .unwrap()
        .provider_attempt(&id)
        .unwrap()
        .1
        .as_str()
        .to_owned()
}

/// Counts `(agents, attempts)` rows, proving what was (not) admitted.
fn rows(home: &Path) -> (i64, i64) {
    let store = agent_run_store::fixture::open(home).unwrap();
    let count = |table: &str| {
        store
            .conn
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    };
    (count("agents"), count("attempts"))
}

/// Advances the committed quota revision, as a concurrent collector would.
fn bump_revision(home: &Path) -> agent_run_domain::Result<()> {
    let mut store = agent_run_store::fixture::open(home)?;
    let tx = store.conn.transaction()?;
    Store::advance_quota_capacity_revision(&tx)?;
    tx.commit()?;
    Ok(())
}

/// The ordinary entry computes its own candidates from persisted evidence
/// and the admitted attempt completes through the real supervisor.
#[tokio::test]
async fn provider_ordinary_admission_ranks_itself_and_completes() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let admitted = service.admit_provider(request(&home)).await.unwrap();
    assert_eq!(admitted["created"], true);
    assert_eq!(selected(&home, &admitted), "acct-work");
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(&home, &id).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Succeeded
    );
}

/// Replay returns the original admission before config, registry or quota
/// is read; a different request under the same id is a typed conflict.
#[tokio::test]
async fn provider_replay_precedes_changed_config_and_quota() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut original = request_for(&home, "glm-user", "replay-1", None);
    original.orchestrator = Some(OrchestratorRef {
        transport: "codex".into(),
        external_session_id: "legacy-provider-session".into(),
        external_turn_id: None,
    });
    let admitted = service.admit_provider(original.clone()).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let legacy_fingerprint =
        agent_run_domain::canonical::sha256_hex(&serde_json::to_value(&original).unwrap(), true);
    let store = agent_run_store::fixture::open(&home).unwrap();
    let mut identity = store.get(&id).unwrap().identity.unwrap();
    identity["replay_request_sha256"] = serde_json::json!(legacy_fingerprint);
    store
        .conn
        .execute(
            "UPDATE agents SET identity_json=? WHERE id=?",
            rusqlite::params![serde_json::to_string(&identity).unwrap(), id.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE orchestrator_sessions SET transport='codex' WHERE external_session_id='legacy-provider-session'",
            [],
        )
        .unwrap();
    bump_revision(&home).unwrap();
    agent_run_store::fixture::open(&home)
        .unwrap()
        .disable_account(&"acct-work".parse().unwrap())
        .unwrap();
    fs::write(home.join("config.toml"), "schema_version=2\n").unwrap();
    let replay = service
        .admit_provider_observed(original.clone(), &mut |_| {
            panic!("replay must not rank or submit")
        })
        .await
        .unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], admitted["agent_id"]);
    let mut canonical_retry = original.clone();
    canonical_retry.orchestrator.as_mut().unwrap().transport = "codex_queue".into();
    let replay = service
        .admit_provider_observed(canonical_retry, &mut |_| {
            panic!("legacy namespace replay must not rank or submit")
        })
        .await
        .unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], admitted["agent_id"]);
    let mut historical = identity.clone();
    historical["provider_request"]["timeout_seconds"] = serde_json::json!(600.0);
    let mut legacy_raw = historical["provider_request"].clone();
    legacy_raw["orchestrator"]["transport"] = serde_json::json!("codex");
    historical["replay_request_sha256"] =
        serde_json::json!(agent_run_domain::canonical::sha256_hex(&legacy_raw, true));
    let frozen_bytes = historical.to_string();
    store
        .conn
        .execute(
            "UPDATE agents SET identity_json=? WHERE id=?",
            (&frozen_bytes, id.as_str()),
        )
        .unwrap();
    let old_replay = service
        .admit_provider_observed(original.clone(), &mut |_| {
            panic!("historical replay must not rank or submit")
        })
        .await
        .unwrap();
    assert_eq!(old_replay["agent_id"], admitted["agent_id"]);
    assert_eq!(old_replay["created"], false);
    let retained: String = store
        .conn
        .query_row(
            "SELECT identity_json FROM agents WHERE id=?",
            [id.as_str()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(retained, frozen_bytes);
    historical["provider_request"]["timeout_seconds"] = serde_json::json!(601.0);
    store
        .conn
        .execute(
            "UPDATE agents SET identity_json=? WHERE id=?",
            (historical.to_string(), id.as_str()),
        )
        .unwrap();
    assert!(matches!(
        service.admit_provider(original.clone()).await,
        Err(agent_run_domain::Error::Conflict)
    ));
    let mut conflicting = original;
    conflicting.task = "fixture:other".into();
    assert!(matches!(
        service.admit_provider(conflicting).await,
        Err(agent_run_domain::Error::Conflict)
    ));
    assert_eq!(rows(&home), (1, 1));
}

/// A revision moved between ranking and admission is recomputed; a
/// revision that keeps moving stops after exactly one initial selection
/// plus three recalculations with `selection_busy` and no rows.
#[tokio::test]
async fn provider_stale_selection_recomputes_at_most_three_times() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut seen = Vec::new();
    let admitted = service
        .admit_provider_observed(
            request_for(&home, "glm-user", "stale-once", None),
            &mut |n| {
                seen.push(n);
                if n == 0 {
                    bump_revision(&home)?;
                }
                Ok(())
            },
        )
        .await
        .unwrap();
    assert_eq!(admitted["created"], true);
    assert_eq!(seen, [0, 1]);

    let mut seen = Vec::new();
    let busy = service
        .admit_provider_observed(
            request_for(&home, "glm-user", "stale-always", None),
            &mut |n| {
                seen.push(n);
                bump_revision(&home)
            },
        )
        .await
        .unwrap_err();
    assert_eq!(seen, [0, 1, 2, 3]);
    assert!(matches!(
        busy,
        agent_run_domain::Error::QuotaAdmission(
            agent_run_domain::catalog::QuotaAdmissionError::SelectionBusy { stale_retries: 3 }
        )
    ));
    assert_eq!(busy.machine_code().as_str(), "selection_busy");
    assert_eq!(rows(&home), (1, 1), "selection_busy admitted nothing");
}

/// A pin never falls through to another account, while auto selection
/// skips a disabled account; a disable racing the transaction is caught by
/// the store's current-registry guard.
#[tokio::test]
async fn provider_pin_and_disable_race_never_fall_through() {
    let (_temp, home) = home_with(TWO_ACCOUNTS, &["acct-alt"]);
    let service = fixture_service(home.clone()).await;
    let raced = service
        .admit_provider_observed(
            request_for(&home, "glm-user", "race", Some("work")),
            &mut |_| {
                agent_run_store::fixture::open(&home)?
                    .disable_account(&"acct-work".parse().unwrap())
            },
        )
        .await;
    let code = |result: agent_run_domain::Result<serde_json::Value>| {
        result.unwrap_err().machine_code().as_str()
    };
    assert_eq!(code(raced), "no_eligible_account");
    assert_eq!(rows(&home), (0, 0));
    let pinned = service
        .admit_provider(request_for(&home, "glm-user", "pinned", Some("work")))
        .await;
    assert_eq!(code(pinned), "no_eligible_account");
    assert_eq!(rows(&home), (0, 0), "a pin never falls over to acct-alt");
    let auto = service
        .admit_provider(request_for(&home, "glm-user", "auto", None))
        .await
        .unwrap();
    assert_eq!(selected(&home, &auto), "acct-alt");
}

/// Equal quota ranks break ties by active load then id, and an alias label
/// on another provider shares its global account's load.
#[tokio::test]
async fn provider_equal_ranks_balance_load_across_aliases() {
    let (_temp, home) = home_with(TWO_ACCOUNTS, &["acct-alt"]);
    let service = fixture_service(home.clone()).await;
    let alias = service
        .admit_provider(request_for(&home, "glm-alias", "alias", Some("shared")))
        .await
        .unwrap();
    assert_eq!(selected(&home, &alias), "acct-work");
    let first = service
        .admit_provider(request_for(&home, "glm-user", "auto-1", None))
        .await
        .unwrap();
    assert_eq!(
        selected(&home, &first),
        "acct-alt",
        "acct-work already busy"
    );
    let second = service
        .admit_provider(request_for(&home, "glm-user", "auto-2", None))
        .await
        .unwrap();
    assert_eq!(selected(&home, &second), "acct-alt", "equal load: lower id");
    let third = service
        .admit_provider(request_for(&home, "glm-user", "auto-3", None))
        .await
        .unwrap();
    assert_eq!(selected(&home, &third), "acct-work", "lower load wins");
}

/// Concurrent submissions never double-create one request id and never
/// exceed the global active cap.
#[tokio::test]
async fn provider_concurrent_admissions_respect_replay_and_caps() {
    let (_temp, home) = home_with("[core]\nmax_active_agents = 2\n", &[]);
    let service = fixture_service(home.clone()).await;
    let same = request_for(&home, "glm-user", "same", None);
    let outcomes: Vec<_> = (0..6)
        .map(|_| {
            let (service, request) = (service.clone(), same.clone());
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(service.admit_provider(request))
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|handle| handle.join().unwrap().unwrap())
        .collect();
    assert_eq!(outcomes.iter().filter(|o| o["created"] == true).count(), 1);
    assert!(
        outcomes
            .iter()
            .all(|o| o["agent_id"] == outcomes[0]["agent_id"])
    );
    assert_eq!(rows(&home), (1, 1));
    let distinct: Vec<_> = (0..6)
        .map(|n| {
            let (service, request) = (
                service.clone(),
                request_for(&home, "glm-user", &format!("cap-{n}"), None),
            );
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(service.admit_provider(request))
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    assert_eq!(distinct.iter().filter(|o| o.is_ok()).count(), 1);
    assert!(
        distinct
            .iter()
            .filter_map(|o| o.as_ref().err())
            .all(|error| matches!(error, agent_run_domain::Error::Capacity))
    );
    assert_eq!(rows(&home), (2, 2));
}

/// Harness options follow the harness: fast on a claude-code provider is a
/// validation error with no row, while an output_schema request is admitted
/// and completes through the real supervisor.
#[tokio::test]
async fn provider_harness_options_are_validated_and_carried() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut fast = request_for(&home, "glm-user", "fast", None);
    fast.fast = true;
    let refused = service.admit_provider(fast).await.unwrap_err();
    assert_eq!(refused.machine_code().as_str(), "ValidationError");
    assert_eq!(rows(&home), (0, 0));
    let mut schema = request_for(&home, "glm-user", "schema", None);
    schema.output_schema = serde_json::json!({"type": "object"}).as_object().cloned();
    let admitted = service.admit_provider(schema).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(&home, &id).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Succeeded
    );
}

/// Configured effort choices remain validated before admission; rejected effort
/// writes no row and an allowed or valid default effort remains frozen.
#[tokio::test]
async fn provider_effort_is_validated_before_admission() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    completed_parent(&home, &service, "bounded-parent").await;
    edit_config(&home, |config| {
        let offering = &mut config["providers"]["glm-user"]["models"][0];
        offering.as_table_mut().unwrap().insert(
            "allowed_params".into(),
            toml::from_str::<toml::Value>("effort = [\"medium\", \"high\"]").unwrap(),
        );
    });
    let mut low = request_for(&home, "glm-user", "effort-low", None);
    low.effort = Some("low".into());
    let refused = service.admit_provider(low).await.unwrap_err();
    assert_eq!(refused.machine_code().as_str(), "ValidationError");
    assert_eq!(rows(&home), (1, 1), "refused requests write nothing");
    let mut high = request_for(&home, "glm-user", "effort-high", None);
    high.effort = Some("high".into());
    service.admit_provider(high).await.unwrap();
    assert_eq!(rows(&home).0, 2);

    edit_config(&home, |config| {
        config["providers"]["glm-user"]["models"][0]
            .as_table_mut()
            .unwrap()
            .insert(
                "params".into(),
                toml::from_str::<toml::Value>("effort = \"medium\"").unwrap(),
            );
    });
    let defaulted = service
        .admit_provider(request_for(&home, "glm-user", "effort-default", None))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(defaulted["agent_id"].clone()).unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    let frozen = agent_run::service::ProviderLaunchIdentity::read(&row).unwrap();
    assert_eq!(frozen.provider_request.effort, None);
    assert_eq!(row.request.effort.as_deref(), Some("medium"));
    assert_eq!(frozen.authority.effort.as_deref(), Some("medium"));
    let mut old_row = row.clone();
    old_row.request.effort = None;
    old_row.identity.as_mut().unwrap()["authority"]["effort"] = serde_json::Value::Null;
    assert!(agent_run::service::ProviderLaunchIdentity::read(&old_row).is_ok());
    let mut tampered = row;
    tampered.request.effort = Some("high".into());
    tampered.identity.as_mut().unwrap()["authority"]["effort"] = serde_json::json!("high");
    assert!(agent_run::service::ProviderLaunchIdentity::read(&tampered).is_err());
}

/// A resume checks the frozen effective effort, even when the original caller
/// omitted it and the current model default has since changed.
#[tokio::test]
async fn provider_resume_checks_frozen_default_effort() {
    let (_temp, home) = home();
    edit_config(&home, |config| {
        let offering = config["providers"]["glm-user"]["models"][0]
            .as_table_mut()
            .unwrap();
        offering.insert(
            "allowed_params".into(),
            toml::from_str::<toml::Value>("effort = [\"medium\", \"high\"]").unwrap(),
        );
        offering.insert(
            "params".into(),
            toml::from_str::<toml::Value>("effort = \"medium\"").unwrap(),
        );
    });
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider(request_for(&home, "glm-user", "default-parent", None))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(parent.request.effort.as_deref(), Some("medium"));
    let session = parent.runtime_session_id.as_deref().unwrap();
    let runtime_home = std::path::PathBuf::from(
        parent.identity.as_ref().unwrap()["runtime_home"]
            .as_str()
            .unwrap(),
    );
    transcript(
        &runtime_home,
        session,
        &format!("{{\"sessionId\":\"{session}\"}}\n"),
    );
    edit_config(&home, |config| {
        let offering = config["providers"]["glm-user"]["models"][0]
            .as_table_mut()
            .unwrap();
        offering.insert(
            "allowed_params".into(),
            toml::from_str::<toml::Value>("effort = [\"high\"]").unwrap(),
        );
        offering.insert(
            "params".into(),
            toml::from_str::<toml::Value>("effort = \"high\"").unwrap(),
        );
    });
    let refused = service
        .admit_provider_resume(
            &parent,
            "fixture:answer".into(),
            Some("default-effort-revoked".into()),
            None,
            None,
        )
        .await;
    assert!(refused.is_err(), "resume ignored frozen effective effort");
}

/// Runs one admitted provider agent to its terminal state through the real
/// supervisor executable (bounded to 20 s).
///
/// On failure, reports only the durable status, failure kind, bounded public
/// failure text and exit code. Task, identity and environment fields are never
/// printed, and diagnostics preserve the original timeout and failure.
async fn run_to_end(home: &Path, id: &AgentId) {
    let mut child = supervisor(home, id).await;
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    if exit.success() {
        return;
    }
    let row = agent_run_store::fixture::open(home)
        .ok()
        .and_then(|store| store.get(id).ok());
    let row = row
        .map(|row| {
            let failure_text = row
                .failure_text
                .as_deref()
                .map(|text| text.chars().take(2048).collect::<String>());
            format!(
                "status={:?} failure_kind={:?} failure_text={:?} exit_code={:?}",
                row.status, row.failure_kind, failure_text, row.exit_code
            )
        })
        .unwrap_or_else(|| "row unreadable".into());
    // The supervisor's own log carries closed classes only (no task, identity
    // or credential text).
    let log: String = std::fs::read_dir(home.join("logs"))
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("supervisor")
        })
        .filter_map(|entry| std::fs::read_to_string(entry.path()).ok())
        .collect::<String>()
        .chars()
        .take(1024)
        .collect();
    panic!("supervisor exit: {exit}; {row}; log={log:?}");
}

/// Returns the parsed adapter state of `id`'s latest attempt.
fn attempt_state(home: &Path, id: &AgentId) -> serde_json::Value {
    let text: String = agent_run_store::fixture::open(home)
        .unwrap()
        .conn
        .query_row(
            "SELECT adapter_state_json FROM attempts WHERE agent_id=? ORDER BY number DESC LIMIT 1",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Writes the Claude native transcript for `session` under the run's
/// custom-gateway config directory, as the harness itself would.
fn transcript(runtime_home: &Path, session: &str, body: &str) {
    let dir = runtime_home.join("claude-config/projects/-fixture-workdir");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(format!("{session}.jsonl")), body).unwrap();
}

/// A later ordinary binding to an old Pool session cannot change the original
/// unbound resume intent or divert its receipt to the historical fallback.
#[tokio::test]
async fn unbound_provider_resume_replays_after_later_legacy_pool_binding() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut start = request(&home);
    start.orchestrator = None;
    let admitted = service
        .admit_provider_trusted(start.clone(), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let mut store = agent_run_store::fixture::open(&home).unwrap();
    let parent = store.get(&id).unwrap();
    let resume = || {
        service.admit_provider_resume(
            &parent,
            "fixture:answer".into(),
            Some("late-pool-bind".into()),
            None,
            None,
        )
    };
    let child = resume().await.unwrap();
    assert_eq!(child["created"], true);
    let child_id: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    let before = store.get(&child_id).unwrap();
    assert!(before.request.orchestrator.is_none());
    assert!(before.orchestrator_session_id.is_none());
    let reference = OrchestratorRef {
        transport: "codex_queue".into(),
        external_session_id: "old-pool-session".into(),
        external_turn_id: None,
    };
    let session = store
        .bind_orchestrator(&child_id, &reference, agent_run::domain::now())
        .unwrap();
    let pool = "pool-20260901-120000-0123456789";
    store.conn.execute(
        "INSERT INTO pools(id,request_namespace,request_id,request_sha256,orchestrator_session_id,goal,acceptance_json,state,roster_revision,created_at)
         VALUES(?1,'fixture','old-pool',?2,?3,'fixture','[]','open',1,1)",
        rusqlite::params![pool, "a".repeat(64), session],
    ).unwrap();
    store.conn.execute(
        "INSERT INTO pool_members(agent_id,pool_id,slot,name,role,personal_task,joined_roster_revision) VALUES(?,?,1,'member','role','task',1)",
        rusqlite::params![id.as_str(), pool],
    ).unwrap();
    assert!(store.get(&child_id).unwrap().request.orchestrator.is_none());
    start.task = "fixture:answer".into();
    start.request_id = Some("late-pool-bind".into());
    start.orchestrator = Some(reference);
    assert!(matches!(
        store.replay_provider_resume(&parent, &start, false),
        Err(agent_run::Error::Conflict)
    ));
    drop(store);
    let replay = resume().await.unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], child["agent_id"]);
    assert_eq!(replay["attempt_id"], child["attempt_id"]);
    run_to_end(&home, &child_id).await;
}

/// A private API broker admits only an explicitly authorized, quiescent crash recovery.
#[tokio::test]
async fn crash_resume_forks_ordered_claude_history_and_retries_a_pre_spawn_loss() {
    use agent_run::transport::socket;
    let (_temp, home) = ordered_claude_home();
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let mut start = request(&home);
    start.orchestrator = None;
    start.account = None;
    start.task = "fixture:billing".into();
    let started = socket::client(&home, "start", serde_json::to_value(start).unwrap())
        .await
        .unwrap();
    let parent: AgentId = serde_json::from_value(started["agent_id"].clone()).unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let original = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let row = store.get(&parent).unwrap();
            if row.status.terminal()
                && matches!(
                    agent_run_platform::process::observe(
                        row.supervisor_pid,
                        row.supervisor_identity.as_deref(),
                        row.supervisor_birth_time,
                    ),
                    agent_run_platform::process::ProcessState::Dead
                        | agent_run_platform::process::ProcessState::Reused
                )
            {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(original.status, Status::Succeeded);
    let session = original.runtime_session_id.as_deref().unwrap();
    let seal = attempt_state(&home, &parent)["native_history"]["seal"].clone();
    let history =
        Path::new(seal["root"].as_str().unwrap()).join(seal["relative"].as_str().unwrap());
    assert_eq!(
        attempts(&home, &parent).len(),
        2,
        "fixture must use the ordered account switch"
    );
    assert!(!history.starts_with(home.join("accounts/claude/reserve")));
    let recorded_root: String = store.conn.query_row(
        "SELECT json_extract(session_facts_json,'$.store') FROM attempts WHERE agent_id=? ORDER BY number DESC LIMIT 1",
        [parent.as_str()], |row| row.get(0),
    ).unwrap();
    assert_eq!(recorded_root, seal["root"].as_str().unwrap());
    let auth_root = home.join("accounts/claude/reserve/claude-config");
    // Recreate the older record that named the second account's auth root.
    store.conn.execute(
        "UPDATE attempts SET session_facts_json=json_set(session_facts_json,'$.store',?1) WHERE id=(SELECT id FROM attempts WHERE agent_id=?2 ORDER BY number DESC LIMIT 1)",
        rusqlite::params![auth_root.to_str().unwrap(), parent.as_str()],
    ).unwrap();
    let mut prior = fs::read_to_string(&history).unwrap();
    prior.push_str(&format!(
        "{}\n",
        serde_json::json!({"sessionId":session,
        "type":"assistant","message":{"content":[{"type":"tool_use","id":"interrupted-call"}]}})
    ));
    let original_history = format!("{prior}{{\"partial\":");
    fs::write(&history, &original_history).unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='lost' WHERE id=?",
            [parent.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE attempts SET adapter_state_json='{}',cleanup_proof_json=NULL WHERE id=(SELECT id FROM attempts WHERE agent_id=? ORDER BY number DESC LIMIT 1)",
            [parent.as_str()],
        )
        .unwrap();
    let resume =
        serde_json::json!({"agent_id":parent,"task":"fixture:after-crash","request_id":"recover"});
    let refused = socket::client(&home, "resume", resume.clone())
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("recover_after_crash=true"),
        "{refused}"
    );

    let live = agent_run_platform::process::inspect(std::process::id() as i32).unwrap();
    store.conn.execute(
        "UPDATE agents SET supervisor_pid=?,supervisor_identity=?,supervisor_birth_time=? WHERE id=?",
        rusqlite::params![live.pid, live.token, live.birth, parent.as_str()],
    ).unwrap();
    let mut recover = resume.clone();
    recover["recover_after_crash"] = serde_json::json!(true);
    let refused = socket::client(&home, "resume", recover.clone())
        .await
        .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("old attempt processes are still alive"),
        "{refused}"
    );
    store.conn.execute(
        "UPDATE agents SET supervisor_pid=?,supervisor_identity=?,supervisor_birth_time=? WHERE id=?",
        rusqlite::params![original.supervisor_pid, original.supervisor_identity,
            original.supervisor_birth_time, parent.as_str()],
    ).unwrap();
    fs::write(home.join("fixture-hold-crash-history-copied"), "").unwrap();
    let admitted = socket::client(&home, "resume", recover.clone())
        .await
        .unwrap();
    assert_eq!(admitted["sequence"], 2, "{admitted}");
    let child: AgentId = store
        .conn
        .query_row(
            "SELECT id FROM agents WHERE parent_agent_id=?",
            [parent.as_str()],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
        .parse()
        .unwrap();
    let interrupted = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if home.join("fixture-held-crash-history-copied").exists() {
                break store.get(&child).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let phase: String = store
        .conn
        .query_row(
            "SELECT phase FROM attempts WHERE agent_id=?",
            [child.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(phase, "prepared");
    let abandoned_fork = interrupted.resume_of_runtime_session_id.as_deref().unwrap();
    assert!(
        history
            .with_file_name(format!("{abandoned_fork}.jsonl"))
            .is_file()
    );
    let pid = interrupted.supervisor_pid.unwrap();
    // SAFETY: this is the recorded supervisor at the test-owned pre-spawn barrier.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    fs::remove_file(home.join("fixture-hold-crash-history-copied")).unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let released: bool = store.conn.query_row(
                "SELECT ownership_active=0 AND json_extract(cleanup_proof_json,'$.never_spawned')=1 FROM attempts WHERE agent_id=?",
                [child.as_str()], |row| row.get::<_, Option<bool>>(0),
            ).unwrap().unwrap_or(false);
            if released && store.get(&child).unwrap().status == Status::Lost { break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.unwrap();
    // Obstruct the published name to exercise a failed file operation in a
    // never-spawned recovery, then restore the verified copy for the next retry.
    let copy = history.with_file_name(format!("{abandoned_fork}.jsonl"));
    let backup = copy.with_extension("fixture-backup");
    fs::rename(&copy, &backup).unwrap();
    fs::create_dir(&copy).unwrap();
    recover["request_id"] = serde_json::json!("recover-blocked");
    let admitted = socket::client(&home, "resume", recover.clone())
        .await
        .unwrap();
    assert_eq!(admitted["sequence"], 3);
    let child: AgentId = store
        .conn
        .query_row(
            "SELECT id FROM agents WHERE parent_agent_id=?",
            [child.as_str()],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
        .parse()
        .unwrap();
    let failed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let row = store.get(&child).unwrap();
            if row.status.terminal()
                && matches!(
                    agent_run_platform::process::observe(
                        row.supervisor_pid,
                        row.supervisor_identity.as_deref(),
                        row.supervisor_birth_time,
                    ),
                    agent_run_platform::process::ProcessState::Dead
                        | agent_run_platform::process::ProcessState::Reused
                )
            {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(failed.status, Status::Failed);
    assert_eq!(
        failed.resume_of_runtime_session_id.as_deref(),
        Some(abandoned_fork)
    );
    assert!(failed.runtime_session_id.is_none());
    fs::remove_dir(&copy).unwrap();
    fs::rename(backup, copy).unwrap();
    recover["request_id"] = serde_json::json!("recover-again");
    let admitted = socket::client(&home, "resume", recover.clone())
        .await
        .unwrap();
    assert_eq!(admitted["sequence"], 4, "{admitted}");
    let child: AgentId = store
        .conn
        .query_row(
            "SELECT id FROM agents WHERE parent_agent_id=?",
            [child.as_str()],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
        .parse()
        .unwrap();
    let resumed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let row = store.get(&child).unwrap();
            if row.status.terminal() {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        resumed.status,
        Status::Succeeded,
        "{:?}",
        resumed.failure_kind
    );
    let fork = resumed.runtime_session_id.as_deref().unwrap();
    assert_ne!(fork, session);
    assert_eq!(fork, abandoned_fork);
    assert_eq!(resumed.resume_of_runtime_session_id.as_deref(), Some(fork));
    let account = |id: &AgentId| -> String {
        store
            .conn
            .query_row(
                "SELECT selected_account_id FROM attempts WHERE agent_id=? ORDER BY number DESC LIMIT 1",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(account(&parent), account(&child));
    assert_eq!(fs::read_to_string(&history).unwrap(), original_history);
    let transcript = fs::read_to_string(history.with_file_name(format!("{fork}.jsonl"))).unwrap();
    let records: Vec<serde_json::Value> = transcript
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(records.iter().all(|record| record["sessionId"] == fork));
    let turn = &records[prior.lines().count()];
    let task = turn["message"]["content"][0]["text"].as_str().unwrap();
    assert!(task.starts_with("Agent Run restored a copy of this session after a crash."));
    assert!(task.contains("its outcome is unknown"));
    assert!(task.contains("Detached processes may still be running"));
    assert!(task.ends_with("\n\nfixture:after-crash"));
    assert!(
        store
            .last_event(&child, "native_turn_started")
            .unwrap()
            .is_some()
    );
    assert_eq!(
        store
            .last_event(&child, "crash_history_recovered")
            .unwrap()
            .unwrap()["reused"],
        true
    );
    assert_eq!(
        socket::client(&home, "resume", recover).await.unwrap()["created"],
        false
    );
    assert!(socket::client(&home, "resume", resume).await.is_err());
    drop(store);
    let pid = broker.id().unwrap();
    // SAFETY: the PID is the test-owned disposable broker.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), broker.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

/// Explicit provider resume: unprovable native history refuses with
/// `continuation_unavailable` and admits nothing; a proven history admits one
/// child that keeps the parent's authority, assets, runtime home and native
/// session, replays by request id, refuses a second child, and resumes the
/// same native session through the real supervisor. A pinned account that
/// became unavailable is never switched away from.
#[tokio::test]
async fn provider_resume_continues_the_proven_native_session() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut start = request(&home);
    start.orchestrator = None;
    let mut unrelated = start.clone();
    unrelated.request_id = Some("resume-1".into());
    unrelated.task = "fixture:answer".into();
    let unrelated = service
        .admit_provider_trusted(unrelated, candidates(committed(&home)))
        .await
        .unwrap();
    let unrelated_id: AgentId = serde_json::from_value(unrelated["agent_id"].clone()).unwrap();
    run_to_end(&home, &unrelated_id).await;
    let admitted = service
        .admit_provider_trusted(start, candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(parent.status, Status::Succeeded);
    let session = parent.runtime_session_id.clone().unwrap();
    let runtime_home = std::path::PathBuf::from(
        parent.identity.as_ref().unwrap()["runtime_home"]
            .as_str()
            .unwrap(),
    );
    let orchestrator: agent_run::domain::OrchestratorRef = serde_json::from_value(
        serde_json::json!({"transport":"codex_queue","external_session_id":"legacy-pool-session","external_turn_id":"original-turn"}),
    )
    .unwrap();
    let resume = async |request_id: &str| {
        service
            .admit_provider_resume(
                &agent_run_store::fixture::open(&home)
                    .unwrap()
                    .get(&id)
                    .unwrap(),
                "fixture:answer".into(),
                Some(request_id.into()),
                None,
                Some(orchestrator.clone()),
            )
            .await
    };
    let children = || -> i64 {
        agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE parent_agent_id=?",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap()
    };
    // The supervisor sealed the history the harness wrote before completing.
    let state = attempt_state(&home, &id);
    let seal = &state["native_history"]["seal"];
    assert_eq!(seal["session"], session.as_str(), "{state}");
    assert_eq!(seal["records"], 4, "{state}");
    let history = runtime_home.join(format!(
        "claude-config/projects/-fixture-workdir/{session}.jsonl"
    ));
    let sealed = fs::read(&history).unwrap();
    // A same-session rewrite (last complete line dropped) is detected.
    let text = String::from_utf8(sealed.clone()).unwrap();
    let kept: String = text
        .lines()
        .take(3)
        .map(|line| format!("{line}\n"))
        .collect();
    fs::write(&history, kept).unwrap();
    let refused = resume("resume-1").await.unwrap_err().to_string();
    assert!(refused.contains("changed since it was sealed"), "{refused}");
    fs::write(&history, &sealed).unwrap();
    // A parent without a recorded seal fails closed; the history present on
    // disk is never adopted as a new baseline.
    let recorded = serde_json::to_string(&state).unwrap();
    let set_state = |value: &str| {
        agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .execute(
                "UPDATE attempts SET adapter_state_json=? WHERE agent_id=?",
                rusqlite::params![value, id.as_str()],
            )
            .unwrap();
    };
    set_state("{}");
    let refused = resume("resume-1").await.unwrap_err().to_string();
    assert!(
        refused.contains("recorded no native history seal"),
        "{refused}"
    );
    // The refusal names why the seal is missing.
    set_state(r#"{"native_history_unavailable":"continuation_unavailable: fixture cause"}"#);
    let refused = resume("resume-1").await.unwrap_err().to_string();
    assert!(
        refused.contains("recorded no native history seal: fixture cause"),
        "{refused}"
    );
    set_state(&recorded);
    assert_eq!(children(), 0, "a refusal admits nothing");

    let child = resume("resume-1").await.unwrap();
    assert_eq!(child["created"], true, "{child}");
    let child_id: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child_id)
        .unwrap();
    assert_eq!(row.parent_agent_id.as_ref(), Some(&id));
    assert_eq!(row.root_agent_id, id);
    assert_eq!(row.sequence, 2);
    assert_eq!(
        row.resume_of_runtime_session_id.as_deref(),
        Some(session.as_str())
    );
    let (parent_identity, child_identity) = (
        parent.identity.clone().unwrap(),
        row.identity.clone().unwrap(),
    );
    for key in ["runtime_home", "snapshot_sha256", "provider_config_sha256"] {
        assert_eq!(parent_identity[key], child_identity[key], "{key}");
    }
    assert_eq!(
        parent_identity["authority"]["assets_sha256"],
        child_identity["authority"]["assets_sha256"]
    );
    assert_eq!(
        parent_identity["authority"]["role_payload"],
        child_identity["authority"]["role_payload"]
    );
    let replay = resume("resume-1").await.unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], child["agent_id"]);
    // Simulate the persisted state left by a pre-upgrade implicit Pool
    // destination. The provider resume above committed the identical intent.
    let store = agent_run_store::fixture::open(&home).unwrap();
    let pool_id = "pool-20260901-120000-0123456789";
    store.conn.execute(
        "INSERT INTO pools(id,request_namespace,request_id,request_sha256,orchestrator_session_id,goal,acceptance_json,state,roster_revision,created_at)
         SELECT ?1,'fixture','legacy',?2,orchestrator_session_id,'fixture','[]','open',1,1 FROM agents WHERE id=?3",
        rusqlite::params![pool_id, "a".repeat(64), child_id.as_str()],
    ).unwrap();
    store.conn.execute(
        "INSERT INTO pool_members(agent_id,pool_id,slot,name,role,personal_task,joined_roster_revision) VALUES(?,?,1,'member','role','task',1)",
        rusqlite::params![id.as_str(), pool_id],
    ).unwrap();
    store.conn.execute(
        "UPDATE orchestrator_sessions SET external_turn_id='later-turn' WHERE external_session_id='legacy-pool-session'",
        [],
    ).unwrap();
    let parent_row = store.get(&id).unwrap();
    assert!(parent_row.request.orchestrator.is_none());
    let unrelated = store.get(&unrelated_id).unwrap();
    assert!(unrelated.parent_agent_id.is_none());
    assert!(unrelated.request.orchestrator.is_none());
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE request_id='resume-1'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        2,
    );
    drop(store);
    let replay = service
        .resume(
            &id,
            "fixture:answer".into(),
            Some("resume-1".into()),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["agent_id"], child["agent_id"]);
    assert_eq!(replay["attempt_id"], child["attempt_id"]);
    assert!(matches!(
        service
            .admit_provider_resume(
                &parent_row,
                "changed".into(),
                Some("resume-1".into()),
                None,
                None,
            )
            .await,
        Err(agent_run::Error::Conflict)
    ));
    let second = resume("resume-2").await.unwrap_err().to_string();
    assert!(second.contains("already been resumed"), "{second}");
    assert_eq!(children(), 1);

    run_to_end(&home, &child_id).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child_id)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    assert_eq!(row.runtime_session_id.as_deref(), Some(session.as_str()));
    let (selected, cleanup): (String, Option<String>) = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT selected_account_id,cleanup_proof_json FROM attempts WHERE agent_id=?",
            [child_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(selected, "acct-work");
    assert!(cleanup.is_some());
    // After the child ran (and appended to the native history), a second
    // resume of the parent is refused as already resumed.
    let again = resume("resume-4").await.unwrap_err().to_string();
    assert!(again.contains("already been resumed"), "{again}");
    // The child's own attempt sealed the continued history (both turns).
    assert_eq!(
        attempt_state(&home, &child_id)["native_history"]["seal"]["records"],
        8
    );

    // The pinned account is disabled: resume refuses instead of switching.
    agent_run_store::fixture::open(&home)
        .unwrap()
        .disable_account(&"acct-work".parse().unwrap())
        .unwrap();
    let pinned = service
        .admit_provider_resume(
            &agent_run_store::fixture::open(&home)
                .unwrap()
                .get(&child_id)
                .unwrap(),
            "fixture:answer".into(),
            Some("resume-3".into()),
            None,
            Some(orchestrator.clone()),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(!pinned.contains("continuation_unavailable"), "{pinned}");
    let grandchildren: i64 = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT COUNT(*) FROM agents WHERE parent_agent_id=?",
            [child_id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(grandchildren, 0, "{pinned}");
}

/// A newly required unsupported isolation boundary must revoke continuation,
/// even when the provider and public model names remain unchanged.
#[tokio::test]
async fn provider_resume_honors_new_model_restrictions() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let original = request(&home);
    let provider = original.provider.to_string();
    let model = original.model.clone();
    let admitted = service
        .admit_provider_trusted(original, candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    let session = parent.runtime_session_id.as_deref().unwrap();
    let runtime_home = std::path::PathBuf::from(
        parent.identity.as_ref().unwrap()["runtime_home"]
            .as_str()
            .unwrap(),
    );
    transcript(
        &runtime_home,
        session,
        &format!("{{\"sessionId\":\"{session}\"}}\n"),
    );
    let path = home.join("config.toml");
    let mut config: toml::Value = toml::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    let offering = config["providers"][&provider]["models"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|offering| offering["id"].as_str() == Some(model.as_str()))
        .unwrap();
    offering.as_table_mut().unwrap().insert(
        "restrictions".into(),
        toml::Value::Array(vec![toml::Value::String(
            "filesystem_read_isolation".into(),
        )]),
    );
    fs::write(path, toml::to_string(&config).unwrap()).unwrap();
    let resumed = service
        .admit_provider_resume(
            &parent,
            "fixture:answer".into(),
            Some("revoked-resume".into()),
            None,
            None,
        )
        .await;
    assert!(
        resumed.is_err(),
        "resume ignored current model restrictions"
    );
    assert_eq!(rows(&home), (1, 1), "a refused resume creates no child");
}

/// Two concurrent explicit resumes of one parent (distinct request ids)
/// admit exactly one child; the loser is refused and nothing else is written.
#[tokio::test]
async fn concurrent_provider_resumes_admit_one_child() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let results: Vec<bool> = (0..2)
        .map(|index| {
            let (home, barrier, parent) = (home.clone(), barrier.clone(), parent.clone());
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async move {
                        let service = fixture_service(home).await;
                        barrier.wait();
                        service
                    .admit_provider_resume(
                        &parent,
                        "fixture:answer".into(),
                        Some(format!("race-{index}")),
                        None,
                        Some(
                            serde_json::from_value(serde_json::json!({
                                "transport":"codex_queue","external_session_id":"test-session"
                            }))
                            .unwrap(),
                        ),
                    )
                    .await
                    .is_ok()
                    })
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    assert_eq!(results.iter().filter(|ok| **ok).count(), 1, "{results:?}");
    let children: i64 = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT COUNT(*) FROM agents WHERE parent_agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(children, 1);
}

/// Runs one pinned parent to completion and returns its id.
async fn completed_parent(home: &Path, service: &Service, request_id: &str) -> AgentId {
    let mut request = request(home);
    request.request_id = Some(request_id.into());
    let revision = agent_run_store::fixture::open(home)
        .unwrap()
        .quota_capacity_revision()
        .unwrap();
    let admitted = service
        .admit_provider_trusted(request, candidates(revision))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(home, &id).await;
    id
}

/// Rewrites config.toml through `edit` on its parsed TOML.
fn edit_config(home: &Path, edit: impl FnOnce(&mut toml::Value)) {
    let path = home.join("config.toml");
    let mut config: toml::Value = toml::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    edit(&mut config);
    fs::write(path, toml::to_string(&config).unwrap()).unwrap();
}

/// Current policy is enforced on resume without replacing the frozen
/// execution: a changed native model alias, a role that now requires a new
/// constraint, and a full current harness cap each refuse with a policy (or
/// capacity) error — never the missing-proof refusal — and admit nothing.
#[tokio::test]
async fn provider_resume_enforces_current_alias_role_and_cap() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let id = completed_parent(&home, &service, "policy-parent").await;
    let parent = || {
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
    };
    let resume = async |request_id: &str| {
        service
            .admit_provider_resume(
                &parent(),
                "fixture:answer".into(),
                Some(request_id.into()),
                None,
                None,
            )
            .await
            .map_err(|error| error.to_string())
    };
    let original = fs::read_to_string(home.join("config.toml")).unwrap();
    edit_config(&home, |config| {
        config["providers"]["glm-user"]["models"][0]
            .as_table_mut()
            .unwrap()
            .insert("native_model".into(), "other-native".into());
    });
    let alias = resume("alias").await.unwrap_err();
    assert!(alias.contains("native model alias"), "{alias}");
    fs::write(home.join("config.toml"), &original).unwrap();

    let profile = home.join("profiles/review.md");
    let role = fs::read_to_string(&profile).unwrap();
    fs::write(
        &profile,
        role.replace(
            "required_constraints = []",
            "required_constraints = [\"filesystem_read_isolation\"]",
        ),
    )
    .unwrap();
    let grants = resume("grants").await.unwrap_err();
    assert!(
        grants.contains("role grants") || grants.contains("harness policy"),
        "{grants}"
    );
    fs::write(&profile, &role).unwrap();

    edit_config(&home, |config| {
        config["harnesses"]["claude-code"]
            .as_table_mut()
            .unwrap()
            .insert("max_active_agents".into(), 1.into());
    });
    let mut busy = request(&home);
    busy.request_id = Some("occupies-the-cap".into());
    let revision = agent_run_store::fixture::open(&home)
        .unwrap()
        .quota_capacity_revision()
        .unwrap();
    service
        .admit_provider_trusted(busy, candidates(revision))
        .await
        .unwrap();
    let capped = resume("capped").await.unwrap_err();
    assert!(capped.to_lowercase().contains("capacity"), "{capped}");
    let children: i64 = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT COUNT(*) FROM agents WHERE parent_agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(children, 0);
}

/// MCP rights can be revoked by either catalog or profile; new global servers
/// never enter an existing session's frozen role or generated runtime assets.
#[tokio::test]
async fn provider_resume_enforces_mcp_caps_and_keeps_frozen_global_selection() {
    let (_temp, home) = home_with(
        "\n[mcp.shared]\ntransport='stdio'\ncommand='/bin/true'\nglobal=true\n",
        &[],
    );
    let service = fixture_service(home.clone()).await;
    let id = completed_parent(&home, &service, "mcp-parent").await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(
        parent.status,
        Status::Succeeded,
        "{:?}",
        parent.failure_text
    );
    let view = agent_run_store::fixture::open(&home)
        .unwrap()
        .agent_view_at(&id, agent_run_core::domain::now())
        .unwrap();
    assert_eq!(view.mcp.len(), 1);
    assert_eq!(view.mcp[0].source, "global");
    assert_eq!(view.mcp[0].allowed_tools, None);
    let resume = async |key: &str| {
        service
            .admit_provider_resume(
                &parent,
                "fixture:answer".into(),
                Some(key.into()),
                None,
                None,
            )
            .await
    };
    let original = fs::read_to_string(home.join("config.toml")).unwrap();
    edit_config(&home, |config| {
        config["mcp"]["shared"]
            .as_table_mut()
            .unwrap()
            .insert("allowed_tools".into(), toml::Value::Array(vec![]));
    });
    assert!(
        resume("catalog-revoked")
            .await
            .unwrap_err()
            .to_string()
            .contains("role grants")
    );
    fs::write(home.join("config.toml"), &original).unwrap();
    let profile = home.join("profiles/review.md");
    let body = fs::read_to_string(&profile).unwrap();
    fs::write(
        &profile,
        body.replace("mcp = []", "mcp = [{name='shared',allowed_tools=[]}]"),
    )
    .unwrap();
    assert!(
        resume("profile-revoked")
            .await
            .unwrap_err()
            .to_string()
            .contains("role grants")
    );
    fs::write(profile, body).unwrap();
    assert_eq!(rows(&home), (1, 1));
    fs::write(
        home.join("config.toml"),
        format!("{original}\n[mcp.later]\ntransport='stdio'\ncommand='/bin/true'\nglobal=true\n"),
    )
    .unwrap();
    let resumed = resume("new-global-does-not-widen").await.unwrap();
    let child: AgentId = serde_json::from_value(resumed["agent_id"].clone()).unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child)
        .unwrap();
    assert_eq!(
        row.identity.as_ref().unwrap()["authority"]["role_payload"],
        parent.identity.as_ref().unwrap()["authority"]["role_payload"]
    );
    run_to_end(&home, &child).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
}

/// A resumed child cancelled between admission and spawn never starts a
/// process, releases its own attempt with never-spawned proof, and leaves
/// the sealed native history byte-identical.
#[tokio::test]
async fn cancelled_resume_never_spawns_or_touches_history() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let id = completed_parent(&home, &service, "cancel-parent").await;
    let seal = attempt_state(&home, &id)["native_history"]["seal"].clone();
    let history = std::path::Path::new(seal["root"].as_str().unwrap())
        .join(seal["relative"].as_str().unwrap());
    let before = fs::read(&history).unwrap();
    let child = service
        .admit_provider_resume(
            &agent_run_store::fixture::open(&home)
                .unwrap()
                .get(&id)
                .unwrap(),
            "fixture:answer".into(),
            Some("cancelled-child".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    service.cancel(&child).await.unwrap();
    run_to_end(&home, &child).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child)
        .unwrap();
    assert_eq!(row.status, Status::Cancelled);
    let (process, active, proof): (Option<String>, i64, String) = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT process_identity,ownership_active,cleanup_proof_json FROM attempts WHERE agent_id=?",
            [child.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert!(process.is_none());
    assert_eq!(active, 0);
    assert!(proof.contains("never_spawned"), "{proof}");
    assert_eq!(fs::read(&history).unwrap(), before);
}

/// One selector case: name, candidate intent, (account, rank) candidates,
/// pinned account, and the expected selection (`None` = refused).
type SelectorCase<'a> = (
    &'a str,
    SelectionIntent,
    Vec<(&'a AccountId, u32)>,
    Option<&'a AccountId>,
    Option<&'a AccountId>,
);

/// The store selector for a resume keeps the parent's account while it is a
/// valid candidate even when another ranks better, moves only when it is no
/// longer a candidate, and a pinned resume never moves.
#[tokio::test]
async fn resume_selector_keeps_the_parent_account_until_it_is_unavailable() {
    use agent_run_store::provider_admission::ProviderResume;
    let extra = "[[providers.glm-user.bindings]]\nlabel = \"alt\"\naccount = \"acct-alt\"\n";
    let (_temp, home) = home_with(extra, &["acct-alt"]);
    let service = fixture_service(home.clone()).await;
    let work: AccountId = "acct-work".parse().unwrap();
    let alt: AccountId = "acct-alt".parse().unwrap();
    let set = |intent: SelectionIntent, accounts: &[(&AccountId, u32)]| QuotaCandidateSet {
        provider: "glm-user".parse().unwrap(),
        model: "fixture".into(),
        intent,
        candidates: accounts
            .iter()
            .map(|(account, rank)| QuotaCandidate {
                account: (*account).clone(),
                rank: *rank,
                physical_keys: vec![
                    agent_run_domain::PhysicalQuotaKey::new(account, "tokens").unwrap(),
                ],
                multiplier: PositiveFinite::try_from(1.0).unwrap(),
                quota_known: true,
                recovery_observed_at: None,
            })
            .collect(),
        capacity_revision: agent_run_store::fixture::open(&home)
            .unwrap()
            .quota_capacity_revision()
            .unwrap(),
        quota_decision: None,
    };
    // Each case needs its own terminal parent (one child per parent).
    let cases: [SelectorCase<'_>; 3] = [
        (
            "keep",
            SelectionIntent::Auto,
            vec![(&alt, 0), (&work, 1)],
            None,
            Some(&work),
        ),
        (
            "move",
            SelectionIntent::Auto,
            vec![(&alt, 0)],
            None,
            Some(&alt),
        ),
        (
            "pinned",
            SelectionIntent::Pinned(work.clone()),
            vec![(&alt, 0)],
            Some(&work),
            None,
        ),
    ];
    for (name, intent, accounts, pinned, expected) in cases {
        let id = completed_parent(&home, &service, &format!("{name}-parent")).await;
        let parent = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        let mut identity = parent.identity.clone().unwrap();
        let mut request: ProviderStartRequest =
            serde_json::from_value(identity["provider_request"].clone()).unwrap();
        request.task = "fixture:answer".into();
        request.request_id = Some(format!("{name}-child"));
        identity["provider_request"] = serde_json::to_value(&request).unwrap();
        identity["replay_request_sha256"] =
            agent_run_domain::canonical::sha256_hex(&serde_json::to_value(&request).unwrap(), true)
                .into();
        identity["authority"]["eligible_accounts"] = serde_json::json!(["acct-alt", "acct-work"]);
        let authority: agent_run_domain::catalog::ResolvedLaunchAuthority =
            serde_json::from_value(identity["authority"].clone()).unwrap();
        let mut effective = parent.request.clone();
        effective.task = request.task.clone();
        effective.request_id = request.request_id.clone();
        let config: agent_run_config::provider_config::ProviderConfig =
            serde_json::from_value(identity["provider_config"].clone()).unwrap();
        let catalog = config
            .resolve_catalog(
                agent_run_store::fixture::open(&home)
                    .unwrap()
                    .list_accounts()
                    .unwrap(),
            )
            .unwrap();
        let result = agent_run_store::fixture::open(&home)
            .unwrap()
            .admit_provider_resume(
                &request,
                &effective,
                &catalog,
                &authority,
                &set(intent, &accounts),
                &identity,
                8,
                None,
                pinned,
                ProviderResume {
                    recover_after_crash: false,
                    parent: &id,
                    prefer: &work,
                    preflight_digest: None,
                    restart_id: None,
                },
            );
        match expected {
            Some(account) => assert_eq!(&result.unwrap().account_id, account, "{name}"),
            None => assert!(result.is_err(), "{name}: a pinned resume never switches"),
        }
    }
}

/// The handoff binds the parent's seal to the history root the child's
/// launch plan actually selects: a seal recorded for another (equally valid)
/// root passes admission but is refused before spawn, with no process and
/// both histories byte-identical.
#[tokio::test]
async fn handoff_refuses_a_seal_for_another_history_root() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let id = completed_parent(&home, &service, "root-parent").await;
    let mut state = attempt_state(&home, &id);
    let seal = state["native_history"]["seal"].clone();
    let planned = std::path::PathBuf::from(seal["root"].as_str().unwrap());
    let relative = seal["relative"].as_str().unwrap().to_owned();
    let other = home.join("other-claude-config");
    fs::create_dir_all(other.join(&relative).parent().unwrap()).unwrap();
    fs::copy(planned.join(&relative), other.join(&relative)).unwrap();
    let other = other.canonicalize().unwrap();
    state["native_history"]["seal"]["root"] = other.to_string_lossy().into_owned().into();
    agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .execute(
            "UPDATE attempts SET adapter_state_json=? WHERE agent_id=?",
            rusqlite::params![state.to_string(), id.as_str()],
        )
        .unwrap();
    let before = (
        fs::read(planned.join(&relative)).unwrap(),
        fs::read(other.join(&relative)).unwrap(),
    );
    let child = service
        .admit_provider_resume(
            &agent_run_store::fixture::open(&home)
                .unwrap()
                .get(&id)
                .unwrap(),
            "fixture:answer".into(),
            Some("root-child".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    let mut supervisor = supervisor(&home, &child).await;
    let _ = tokio::time::timeout(Duration::from_secs(20), supervisor.wait())
        .await
        .unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child)
        .unwrap();
    assert!(
        row.status.terminal() && row.status != Status::Succeeded,
        "{:?}",
        row.status
    );
    assert!(
        row.failure_text
            .as_deref()
            .unwrap_or_default()
            .contains("another storage root"),
        "{:?}",
        row.failure_text
    );
    let process: Option<String> = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT process_identity FROM attempts WHERE agent_id=?",
            [child.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(process.is_none(), "no process was spawned");
    assert_eq!(
        (
            fs::read(planned.join(&relative)).unwrap(),
            fs::read(other.join(&relative)).unwrap()
        ),
        before
    );
}

/// Every record a provider supervisor journals — phases, transcript, runtime
/// session, cleanup, history evidence and the terminal events — carries its
/// attempt id, including those written after ownership was released.
#[tokio::test]
async fn supervisor_records_are_bound_to_their_attempt() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let id = completed_parent(&home, &service, "bound-parent").await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    let attempt: String = store
        .conn
        .query_row(
            "SELECT id FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    let unbound: Vec<String> = store
        .conn
        .prepare(
            "SELECT kind FROM events WHERE agent_id=? AND (attempt_id IS NULL OR attempt_id!=?)",
        )
        .unwrap()
        .query_map(rusqlite::params![id.as_str(), attempt], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(unbound.is_empty(), "{unbound:?}");
    let messages: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND (attempt_id IS NULL OR attempt_id!=?)",
            rusqlite::params![id.as_str(), attempt],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(messages, 0);
}

/// The fake engine's authoritative `rate_limit_event` rejection crosses the
/// adapter/supervisor boundary as a typed `native_failure` event bound to the
/// attempt, with account/provider/model from the supervisor; the same JSON
/// quoted in assistant text produces nothing.
#[tokio::test]
async fn quota_signals_cross_the_boundary_typed_and_attempt_bound() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let run = async |task: &'static str, request_id: &'static str| {
        let mut request = request(&home);
        request.task = task.into();
        request.request_id = Some(request_id.into());
        let revision = agent_run_store::fixture::open(&home)
            .unwrap()
            .quota_capacity_revision()
            .unwrap();
        let admitted = service
            .admit_provider_trusted(request, candidates(revision))
            .await
            .unwrap();
        serde_json::from_value::<AgentId>(admitted["agent_id"].clone()).unwrap()
    };
    let quota = run("fixture:quota", "quota-1").await;
    run_to_end(&home, &quota).await;
    let quoted = run("fixture:quota-text", "quota-2").await;
    run_to_end(&home, &quoted).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    let failures = |id: &AgentId| -> Vec<(Option<String>, String)> {
        store
            .conn
            .prepare("SELECT attempt_id,data_json FROM events WHERE agent_id=? AND kind='native_failure'")
            .unwrap()
            .query_map([id.as_str()], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let recorded = failures(&quota);
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    let attempt: String = store
        .conn
        .query_row(
            "SELECT id FROM attempts WHERE agent_id=?",
            [quota.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recorded[0].0.as_deref(), Some(attempt.as_str()));
    let data: serde_json::Value = serde_json::from_str(&recorded[0].1).unwrap();
    assert_eq!(data["class"], "quota_exhausted");
    assert_eq!(data["signal"], "claude.rate_limit_event.rejected");
    assert_eq!(data["window"], "five_hour");
    assert_eq!(data["account"], "acct-work");
    assert_eq!(data["provider"], "glm-user");
    assert_eq!(data["attempt"], attempt.as_str());
    assert_eq!(store.get(&quota).unwrap().status, Status::Failed);
    assert!(failures(&quoted).is_empty(), "quoted text is not a signal");
    assert_eq!(store.get(&quoted).unwrap().status, Status::Succeeded);
}

/// Provider API errors cross the supervisor as a classified
/// `provider_failure` report: repeated identical server errors stop the
/// attempt early, a single z.ai 1234 failure keeps its code, and `answer`
/// and `list_agents` attribute both failures to the provider.
#[tokio::test]
async fn provider_errors_are_reported_as_provider_failures() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut ids = Vec::new();
    for (task, request_id) in [
        ("fixture:provider-500", "provider-err-1"),
        ("fixture:provider-zai", "provider-err-2"),
    ] {
        let mut request = request(&home);
        request.task = task.into();
        request.request_id = Some(request_id.into());
        let revision = agent_run_store::fixture::open(&home)
            .unwrap()
            .quota_capacity_revision()
            .unwrap();
        let admitted = service
            .admit_provider_trusted(request, candidates(revision))
            .await
            .unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &id).await;
        ids.push(id);
    }
    let store = agent_run_store::fixture::open(&home).unwrap();
    let report = |id: &AgentId| store.last_event(id, "provider_failure").unwrap().unwrap();
    let early = report(&ids[0]);
    assert_eq!(early["class"], "provider_server_error");
    assert_eq!(early["provider"], "glm-user");
    assert_eq!(early["provider_label"], "z.ai");
    assert_eq!(early["harness"], "claude-code");
    assert_eq!(early["http_status"], 500);
    assert_eq!(early["attempts"], 3);
    assert_eq!(early["early_stopped"], true);
    let row = store.get(&ids[0]).unwrap();
    assert_eq!(row.status, Status::Failed);
    assert_eq!(row.failure_kind.as_deref(), Some("provider_error"));
    let zai = report(&ids[1]);
    assert_eq!(zai["provider_code"], "1234");
    assert_eq!(zai["attempts"], 2);
    assert_eq!(zai["early_stopped"], false);
    assert_eq!(zai["action"], "fresh_start_with_summary");
    for id in &ids {
        let answer = service.answer(id).unwrap();
        assert_eq!(answer["failure_source"], "provider", "{answer}");
        assert_eq!(answer["provider_failure"]["class"], "provider_server_error");
    }
    let page = service.list_public(Default::default()).await.unwrap();
    for item in page["items"].as_array().unwrap() {
        assert_eq!(item["failure_source"], "provider", "{item}");
        assert_eq!(item["provider_failure"]["provider_label"], "z.ai");
    }
    assert_eq!(zai["repeated_after_resume"], false);
    // Resuming replays the same context and fails the same way: the child's
    // report says so.
    let child = service
        .admit_provider_resume(
            &store.get(&ids[1]).unwrap(),
            "fixture:provider-zai".into(),
            Some("provider-err-resume".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    run_to_end(&home, &child).await;
    let resumed = report(&child);
    assert_eq!(resumed["class"], "provider_server_error");
    assert_eq!(resumed["repeated_after_resume"], true);
}

/// A rejection that a later protocol state supersedes is not the terminal
/// cause: an `allowed` event, or an assistant `authentication_failed` error
/// after the rejection, ends the failed turn without a quota disposition.
#[tokio::test]
async fn superseded_quota_rejections_do_not_classify_the_failure() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    for (task, request_id, expected) in [
        ("fixture:quota-then-allowed", "sup-1", None),
        ("fixture:quota-then-auth", "sup-2", Some("auth")),
        ("fixture:quota", "sup-3", Some("quota_exhausted")),
    ] {
        let mut request = request(&home);
        request.task = task.into();
        request.request_id = Some(request_id.into());
        let revision = agent_run_store::fixture::open(&home)
            .unwrap()
            .quota_capacity_revision()
            .unwrap();
        let admitted = service
            .admit_provider_trusted(request, candidates(revision))
            .await
            .unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &id).await;
        let store = agent_run_store::fixture::open(&home).unwrap();
        assert_eq!(store.get(&id).unwrap().status, Status::Failed, "{task}");
        let class: Option<String> = store
            .conn
            .query_row(
                "SELECT json_extract(data_json,'$.class') FROM events WHERE agent_id=? AND kind='native_failure'",
                [id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .unwrap();
        assert_eq!(class.as_deref(), expected, "{task}");
    }
}

/// A home with a native Codex provider `codex-user` (model `fixture`, served
/// by the fixture app-server) bound to accounts `acct-cx-a`/`acct-cx-b`, whose
/// linked auth files carry `auth` contents (`exhausted` makes its turns fail
/// with `usageLimitExceeded`). Dummy files only; no real credential.
fn codex_home(auth: [&str; 2]) -> (tempfile::TempDir, std::path::PathBuf) {
    codex_home_with(&auth)
}

/// [`codex_home`] with one disposable fake account per `auth` entry,
/// labelled `a`, `b`, `c`, … in that order. A configured short test root keeps
/// the fixture's Unix sockets within the platform path limit.
fn codex_home_with(auth: &[&str]) -> (tempfile::TempDir, std::path::PathBuf) {
    let base = std::env::var_os("AGENT_RUN_TEST_TMP")
        .unwrap_or_else(|| env!("CARGO_TARGET_TMPDIR").into());
    codex_home_with_in(auth, base)
}

/// Creates the same Codex fixture below an explicit short, test-owned root.
fn codex_home_with_in(
    auth: &[&str],
    base: impl AsRef<Path>,
) -> (tempfile::TempDir, std::path::PathBuf) {
    let labels = ["a", "b", "c"];
    let mut extra = "[providers.codex-user]\nharness = \"codex\"\nconnection = { kind = \"native\" }\nauth_family = \"openai\"\nlimits_source = \"none\"\n[[providers.codex-user.models]]\nid = \"fixture\"\n".to_owned();
    for label in &labels[..auth.len()] {
        extra.push_str(&format!(
            "[[providers.codex-user.bindings]]\nlabel = \"{label}\"\naccount = \"acct-cx-{label}\"\n"
        ));
    }
    let (temp, home) = home_in(base, &extra, &[]);
    let mut store = agent_run_store::fixture::open(&home).unwrap();
    for (label, content) in labels.into_iter().zip(auth.iter().copied()) {
        let account = format!("acct-cx-{label}");
        let account = account.as_str();
        let dir = home.join("accounts/codex").join(label);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("auth.json"), content).unwrap();
        store
            .register_account(&AccountRecord {
                account_id: account.parse().unwrap(),
                auth_family: "openai".parse().unwrap(),
                secret_ref: format!("named:codex:{label}").parse().unwrap(),
                status: AccountStatus::Enabled,
            })
            .unwrap();
    }
    (temp, home)
}

/// A child TMPDIR that becomes unsafe after the spawn claim is refused by the
/// final check. No engine starts; terminal failure proves never-spawned cleanup
/// and releases the physical quota reservation.
#[tokio::test]
async fn codex_late_temporary_root_refusal_releases_the_attempt() {
    let base = std::env::var_os("AGENT_RUN_TEST_TMP")
        .unwrap_or_else(|| env!("CARGO_TARGET_TMPDIR").into());
    let (_temp, home) = codex_home_with_in(&["ok"], base);
    let child_tmp = home.join("child-tmp");
    fs::create_dir(&child_tmp).unwrap();
    edit_config(&home, |config| {
        config["environments"]["bridge-owner"]["variables"]
            .as_table_mut()
            .unwrap()
            .insert("TMPDIR".into(), child_tmp.to_str().unwrap().into());
    });

    let service = fixture_service(home.clone()).await;
    let account: AccountId = "acct-cx-a".parse().unwrap();
    let physical_key = agent_run_domain::PhysicalQuotaKey::new(&account, "tokens").unwrap();
    let candidates = QuotaCandidateSet {
        provider: "codex-user".parse().unwrap(),
        model: "fixture".into(),
        intent: SelectionIntent::Pinned(account.clone()),
        candidates: vec![QuotaCandidate {
            account,
            rank: 0,
            physical_keys: vec![physical_key],
            multiplier: PositiveFinite::try_from(1.0).unwrap(),
            quota_known: true,
            recovery_observed_at: None,
        }],
        capacity_revision: committed(&home),
        quota_decision: None,
    };
    let admitted = service
        .admit_provider_trusted(
            request_for(&home, "codex-user", "late-tmpdir", Some("a")),
            candidates,
        )
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    fs::write(home.join("fixture-hold-pre-spawn-validation"), "").unwrap();
    let mut child = supervisor(&home, &id).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !home.join("fixture-held-pre-spawn-validation").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("supervisor reached the final validation barrier");

    let reservation_count = |store: &Store| -> i64 {
        store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM attempt_quota_keys k JOIN attempts a ON a.id=k.attempt_id WHERE a.agent_id=? AND a.ownership_active=1",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap()
    };
    let store = agent_run_store::fixture::open(&home).unwrap();
    let (phase, process): (String, Option<String>) = store
        .conn
        .query_row(
            "SELECT phase,process_identity FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(phase, "spawning");
    assert!(process.is_none());
    assert_eq!(reservation_count(&store), 1);
    drop(store);

    let shared = home.join("shared-assets/v1");
    assert!(shared.is_dir());
    fs::remove_dir(&child_tmp).unwrap();
    std::os::unix::fs::symlink(&shared, &child_tmp).unwrap();
    fs::write(home.join("fixture-release-pre-spawn-validation"), "").unwrap();
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(
        !exit.success(),
        "unsafe temporary root must refuse the launch"
    );

    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Failed);
    assert_eq!(row.failure_kind.as_deref(), Some("preparation_rejected"));
    assert!(
        row.failure_text
            .unwrap_or_default()
            .contains("temporary writable root")
    );
    let (active, phase, proof, process, birth): (
        i64,
        String,
        Option<String>,
        Option<String>,
        Option<f64>,
    ) = store
        .conn
        .query_row(
            "SELECT ownership_active,phase,cleanup_proof_json,process_identity,process_birth_time FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        )
        .unwrap();
    assert_eq!(active, 0);
    assert_eq!(phase, "cleanup_complete");
    assert_eq!(proof.as_deref(), Some("{\"never_spawned\":true}"));
    assert!(process.is_none() && birth.is_none());
    assert_eq!(reservation_count(&store), 0);
    drop(store);
    drop(service);
    child.finish().await;
}

/// Start admission and real Codex launch use the same grant compiler:
/// unsupported external read roots are rejected before rows/reservations exist.
#[tokio::test]
async fn provider_preflight_reuses_native_grant_before_durable_admission() {
    let (_temp, home) = codex_home_with(&["healthy"]);
    let external = tempfile::tempdir().unwrap();
    fs::write(home.join("profiles/implement.md"),
        "+++\nrevision = \"1\"\nwrite = true\nnetwork = false\nallow_external_read_roots = true\nskills = []\nmcp = []\nrequired_constraints = []\n+++\nImplement safely.\n").unwrap();
    let bad: ProviderStartRequest = serde_json::from_value(serde_json::json!({
        "provider":"codex-user","model":"fixture","profile":"implement","explicit_finish":false,"account":"a",
        "task":"fixture:answer","workdir":home,"read_roots":[external.path()],
        "request_id":"preflight-bad",
    }))
    .unwrap();
    let service = fixture_service(home.clone()).await;
    let error = service.admit_provider(bad.clone()).await.unwrap_err();
    assert!(matches!(error, agent_run_domain::Error::Validation(_)));
    assert!(
        error
            .to_string()
            .contains("Codex workspace-write cannot grant external read roots")
    );
    assert_eq!(rows(&home), (0, 0));

    let (config, _) = agent_run_config::provider_config::ProviderConfig::load(&home).unwrap();
    let runtime = agent_run_adapters::provider::runtime(
        &config,
        agent_run_domain::HarnessId::Codex,
        "fixture",
    )
    .unwrap();
    let profile = agent_run_config::profiles::load_provider(&config, &bad).unwrap();
    let mut effective = bad.storage_projection();
    effective.write = profile.write;
    effective.read_roots = profile.read_roots.clone();
    let launch_error =
        agent_run_core::codex::Grant::new(&runtime, &effective, &profile, &runtime.home)
            .unwrap_err();
    assert_eq!(error.to_string(), launch_error.to_string());

    let mut good = bad;
    good.read_roots.clear();
    good.request_id = Some("preflight-good".into());
    assert!(service.admit_provider(good).await.is_ok());
    assert_eq!(rows(&home), (1, 1));
}

/// A configured non-executable native binary is refused in the same call;
/// no harness/model is spawned and no durable agent or attempt is admitted.
#[tokio::test]
async fn provider_preflight_refuses_nonexecutable_binary_without_rows() {
    let (_temp, home) = home();
    let binary = home.join("non-executable");
    fs::write(&binary, "fixture").unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o600)).unwrap();
    edit_config(&home, |config| {
        config["harnesses"]["claude-code"]["binary"] =
            toml::Value::String(binary.display().to_string())
    });
    let error = fixture_service(home.clone())
        .await
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("runtime binary is not executable")
    );
    assert_eq!(rows(&home), (0, 0));
}

/// Auto and pinned starts reject incompatible credential-reference shape
/// before durable admission, through the same check actual launches consume.
#[tokio::test]
async fn provider_preflight_reuses_launch_credential_contract_without_reading_secrets() {
    let (_temp, home) = home();
    edit_config(&home, |config| {
        config["providers"]["glm-user"]["connection"] = toml::Value::Table(
            [("kind".into(), toml::Value::String("native".into()))]
                .into_iter()
                .collect(),
        );
    });
    let (config, _) = agent_run_config::provider_config::ProviderConfig::load(&home).unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let catalog = config
        .resolve_catalog(store.list_accounts().unwrap())
        .unwrap();
    let actual = agent_run_adapters::provider::credential_reference(
        &catalog,
        &"glm-user".parse().unwrap(),
        "fixture",
        &"acct-work".parse().unwrap(),
    )
    .unwrap_err();
    for pinned in [true, false] {
        let mut request = request(&home);
        if !pinned {
            request.account = None;
        }
        let error = fixture_service(home.clone())
            .await
            .admit_provider(request)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), actual.to_string());
        assert_eq!(error.public().kind, "ValidationError");
        assert_eq!(rows(&home), (0, 0));
    }
}

/// Real supervision retains a safe execution cause after a malformed native
/// frame, alongside confirmed cleanup; no prompt/result/source string leaks.
#[tokio::test]
async fn provider_execution_error_persists_content_free_cause() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut requested = request(&home);
    requested.task = "fixture:invalid-result-error-type".into();
    let admitted = service
        .admit_provider_trusted(requested, candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Failed);
    assert_eq!(
        row.failure_kind.as_deref(),
        Some("runtime_contract_rejected")
    );
    assert!(row.answer_path.is_none());
    let diagnostic: String = store
        .conn
        .query_row(
            "SELECT data_json FROM events WHERE agent_id=? AND kind='execution_failure_v1'",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(diagnostic.len() < 4096 && !diagnostic.contains("SOURCE_SECRET"));
    let diagnostic: serde_json::Value = serde_json::from_str(&diagnostic).unwrap();
    assert_eq!(diagnostic["stage"], "engine_execution");
    assert_eq!(diagnostic["class"], "ValidationError");
    assert!(!row.failure_text.unwrap().contains("SOURCE_SECRET"));
    let cleanup: String = store
        .conn
        .query_row(
            "SELECT cleanup_proof_json FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&cleanup).unwrap()["confirmed"],
        true
    );
}

/// Admits one ranked `codex-user` run (optionally pinned).await and runs its
/// supervisor to the end.
async fn codex_run(home: &Path, request_id: &str, account: Option<&str>) -> AgentId {
    let mut request: ProviderStartRequest = serde_json::from_value(serde_json::json!({
        "provider":"codex-user","model":"fixture","profile":"review","explicit_finish":false,
        "task":"fixture:original-task","workdir":home,"request_id":request_id,"account":account,
        "orchestrator":{"transport":"codex_queue","external_session_id":"codex-session"},
    }))
    .unwrap();
    request.validate().unwrap();
    let admitted = fixture_service(home.to_path_buf())
        .await
        .admit_provider(request)
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(home, &id).await;
    id
}

/// A spawned app-server can refuse a fork before its first native turn.
#[tokio::test]
async fn codex_crash_resume_retries_failed_fork_without_a_native_session() {
    use agent_run::transport::socket;
    use serde_json::json;

    let (_temp, home) = codex_home_with(&["healthy"]);
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let mut start = request_for(&home, "codex-user", "crash-root", None);
    start.orchestrator = None;
    start.explicit_finish = false;
    let started = socket::client(&home, "start", json!(start)).await.unwrap();
    let root: AgentId = serde_json::from_value(started["agent_id"].clone()).unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let original = wait_for_codex_crash_fixture(&store, &root).await;
    assert_eq!(
        original.status,
        Status::Succeeded,
        "{:?}: {:?}",
        original.failure_kind,
        original.failure_text
    );
    let original_session = original.runtime_session_id.unwrap();
    let runtime_home = attempt_state(&home, &root)["native_history"]["seal"]["root"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .conn
        .execute(
            "UPDATE agents SET status='lost' WHERE id=?",
            [root.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE attempts SET adapter_state_json='{}' WHERE agent_id=?",
            [root.as_str()],
        )
        .unwrap();

    let reject = Path::new(&runtime_home).join("fixture-active-resume");
    fs::write(&reject, "").unwrap();
    let child_id = |parent: &AgentId| -> AgentId {
        store
            .conn
            .query_row(
                "SELECT id FROM agents WHERE parent_agent_id=?",
                [parent.as_str()],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
            .parse()
            .unwrap()
    };
    let first = socket::client(
        &home,
        "resume",
        json!({
            "agent_id":root,"task":"fixture:retry","recover_after_crash":true
        }),
    )
    .await
    .unwrap();
    assert_eq!(first["sequence"], 2);
    let failed = child_id(&root);
    let failed_row = wait_for_codex_crash_fixture(&store, &failed).await;
    assert_eq!(
        failed_row.status,
        Status::Failed,
        "{:?}: {:?}",
        failed_row.failure_kind,
        failed_row.failure_text
    );
    assert!(failed_row.runtime_session_id.is_none());
    let fork = failed_row.resume_of_runtime_session_id.unwrap();
    assert_ne!(fork, original_session);
    assert_eq!(
        attempt_state(&home, &failed)["native_history_unavailable"],
        "no native session was recorded"
    );
    assert!(
        store
            .last_event(&failed, "native_turn_started")
            .unwrap()
            .is_none()
    );

    let plain = json!({"agent_id":root,"run_id":failed,"task":"fixture:retry"});
    let refused = socket::client(&home, "resume", plain).await.unwrap_err();
    assert!(
        refused.to_string().contains("--recover-after-crash"),
        "{refused}"
    );

    fs::remove_file(reject).unwrap();
    let admitted = socket::client(
        &home,
        "resume",
        json!({
            "agent_id":root,"run_id":failed,"task":"fixture:retry","recover_after_crash":true
        }),
    )
    .await
    .unwrap();
    assert_eq!(admitted["sequence"], 3);
    let retried = child_id(&failed);
    assert_eq!(
        store
            .last_event(&retried, "crash_recovery_admitted")
            .unwrap()
            .unwrap(),
        json!({"resume_of":failed,"source":root})
    );
    let retried = wait_for_codex_crash_fixture(&store, &retried).await;
    assert_eq!(
        retried.status,
        Status::Succeeded,
        "{:?}",
        retried.failure_kind
    );
    assert_eq!(retried.runtime_session_id.as_deref(), Some(fork.as_str()));
}

/// Wait for both terminal metadata and the recorded supervisor's exit.
async fn wait_for_codex_crash_fixture(
    store: &agent_run_store::Store<'_>,
    id: &AgentId,
) -> agent_run_store::Record {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let row = store.get(id).unwrap();
            if row.status.terminal()
                && agent_run_platform::process::observe(
                    row.supervisor_pid,
                    row.supervisor_identity.as_deref(),
                    row.supervisor_birth_time,
                ) != agent_run_platform::process::ProcessState::Alive
            {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap()
}

/// Global Codex Fast reaches native argv and resume without altering raw intent, grants or replay.
#[tokio::test]
async fn codex_global_fast_mode_start_and_resume_policy() {
    let (_temp, home) = codex_home_with(&["healthy"]);
    let path = home.join("config.toml");
    let mut text = fs::read_to_string(&path).unwrap();
    let parsed = agent_run_config::provider_config::ProviderConfig::load(&home)
        .unwrap()
        .0;
    let original = &parsed.harnesses[&agent_run_domain::HarnessId::Codex].binary;
    let wrapper = home.join("capture-fast-codex");
    let script = format!(
        "#!/bin/sh\ncase \" $* \" in *\" app-server \"*) printf '%s\\n' \"$@\" >> \"$CODEX_HOME/fast-test-args.log\";; esac\n# The fixture does not parse Codex global config overrides; capture them before forwarding.\nwhile [ \"${{1-}}\" = \"-c\" ]; do shift 2; done\nexec {} \"$@\"\n",
        agent_run_adapters::materialize::shell_quote(&original.to_string_lossy())
    );
    fs::write(&wrapper, script).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    text = text.replace(
        &format!("binary = \"{}\"", original.display()),
        &format!("binary = \"{}\"", wrapper.display()),
    );
    fs::write(&path, &text).unwrap();
    let service = fixture_service(home.clone()).await;
    let raw = request_for(&home, "codex-user", "global-fast-parent", Some("a"));
    assert!(!raw.fast);
    let admitted = service.admit_provider(raw.clone()).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(
        parent.status,
        Status::Succeeded,
        "{:?}",
        parent.failure_text
    );
    assert!(!parent.request.fast);
    let runtime_home = std::path::PathBuf::from(
        parent.identity.as_ref().unwrap()["runtime_home"]
            .as_str()
            .unwrap(),
    );
    let log = runtime_home.join("fast-test-args.log");
    assert!(
        !fs::read_to_string(&log)
            .unwrap()
            .contains("service_tier=fast")
    );
    let enabled = text.replace("[harnesses.codex]", "[harnesses.codex]\nfast_mode = true");
    fs::write(&path, &enabled).unwrap();
    let child = service
        .admit_provider_resume(
            &parent,
            "fixture:usage".into(),
            Some("global-fast-child".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child_id: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child_id)
        .unwrap();
    assert!(row.request.fast);
    assert_eq!(
        row.identity.as_ref().unwrap()["provider_request"]["fast"],
        false
    );
    for key in [
        "runtime_home",
        "snapshot_sha256",
        "provider_config",
        "authority",
    ] {
        assert_eq!(
            parent.identity.as_ref().unwrap()[key],
            row.identity.as_ref().unwrap()[key],
            "{key}"
        );
    }
    assert_eq!(
        service
            .admit_provider_resume(
                &parent,
                "fixture:usage".into(),
                Some("global-fast-child".into()),
                None,
                None
            )
            .await
            .unwrap()["created"],
        false
    );
    run_to_end(&home, &child_id).await;
    let child_row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child_id)
        .unwrap();
    assert_eq!(
        child_row.status,
        Status::Succeeded,
        "{:?}",
        child_row.failure_text
    );
    let args = fs::read_to_string(&log).unwrap();
    assert!(
        args.contains("service_tier=fast") && args.contains("features.fast_mode=true"),
        "{args}"
    );
    let new_raw = request_for(&home, "codex-user", "global-fast-new", Some("a"));
    let new = service.admit_provider(new_raw.clone()).await.unwrap();
    let new_id: AgentId = serde_json::from_value(new["agent_id"].clone()).unwrap();
    let new_row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&new_id)
        .unwrap();
    assert!(new_row.request.fast);
    assert_eq!(
        new_row.identity.as_ref().unwrap()["provider_request"]["fast"],
        false
    );
    assert_eq!(
        service.admit_provider(new_raw).await.unwrap()["created"],
        false
    );
    run_to_end(&home, &new_id).await;
    fs::write(&path, &text).unwrap();
    let standard = service
        .admit_provider_resume(
            &child_row,
            "fixture:usage".into(),
            Some("global-fast-disabled".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let standard_id: AgentId = serde_json::from_value(standard["agent_id"].clone()).unwrap();
    assert!(
        !agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&standard_id)
            .unwrap()
            .request
            .fast
    );
    run_to_end(&home, &standard_id).await;
    let mut explicit = request_for(&home, "codex-user", "explicit-fast-still-works", Some("a"));
    explicit.fast = true;
    let admitted = service.admit_provider(explicit).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    assert!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .request
            .fast
    );
    run_to_end(&home, &id).await;
}

/// Admission applies one Codex harness Fast policy across provider/model aliases and accounts.
#[tokio::test]
async fn codex_global_fast_mode_applies_across_aliases() {
    let (_temp, home) = codex_home_with(&["healthy", "healthy"]);
    let path = home.join("config.toml");
    let text = fs::read_to_string(&path)
        .unwrap()
        .replace("[harnesses.codex]", "[harnesses.codex]\nfast_mode = true");
    fs::write(&path, format!("{text}\n[providers.codex-other]\nharness='codex'\nconnection={{kind='native'}}\nauth_family='openai'\nlimits_source='none'\n[[providers.codex-other.models]]\nid='other-model'\n[[providers.codex-other.bindings]]\nlabel='b'\naccount='acct-cx-b'\n")).unwrap();
    let first = request_for(&home, "codex-user", "fast-first", Some("a"));
    let mut second = request_for(&home, "codex-other", "fast-second", Some("b"));
    second.model = "other-model".into();
    let service = fixture_service(home.clone()).await;
    let mut admitted = Vec::new();
    for request in [first, second] {
        admitted.push(service.admit_provider(request.clone()).await.unwrap());
        assert_eq!(
            service.admit_provider(request).await.unwrap()["created"],
            false
        );
    }
    let store = agent_run_store::fixture::open(&home).unwrap();
    for member in &admitted {
        let id: AgentId = serde_json::from_value(member["agent_id"].clone()).unwrap();
        let row = store.get(&id).unwrap();
        assert!(row.request.fast);
        assert_eq!(
            row.identity.as_ref().unwrap()["provider_request"]["fast"],
            false
        );
        agent_run_core::service::ProviderLaunchIdentity::read(&row).unwrap();
    }
    drop(store);
    let claude = service
        .admit_provider(request_for(
            &home,
            "glm-user",
            "fast-does-not-affect-claude",
            Some("work"),
        ))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(claude["agent_id"].clone()).unwrap();
    assert!(
        !agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .request
            .fast
    );
}

/// Offline Codex start/resume runs prove normalized names and replay conflicts,
/// launch-time native usage baselines, exact deltas, complete lineage sums and
/// public stable identity without leaking internal execution IDs in usage.
#[tokio::test]
async fn codex_resume_usage_and_display_names_are_durable() {
    let (_temp, home) = codex_home_with(&["healthy"]);
    let service = fixture_service(home.clone()).await;
    let mut request = request_for(&home, "codex-user", "metadata-parent", Some("a"));
    request.task = "fixture:usage".into();
    request.display_name = Some("  工程師 / review  ".into());
    let admitted = service.admit_provider(request.clone()).await.unwrap();
    let parent_id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    assert_eq!(admitted["agent"]["name"], "工程師 / review");
    request.display_name = Some("工程師 / review".into());
    assert_eq!(
        service.admit_provider(request.clone()).await.unwrap()["created"],
        false
    );
    request.display_name = Some("Another label".into());
    assert!(matches!(
        service.admit_provider(request).await,
        Err(agent_run::Error::Conflict)
    ));
    run_to_end(&home, &parent_id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&parent_id)
        .unwrap();
    assert_eq!(
        parent.status,
        Status::Succeeded,
        "{:?}",
        parent.failure_text
    );
    let child = service
        .admit_provider_resume(
            &parent,
            "fixture:usage".into(),
            Some("metadata-child".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child_id: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    assert_eq!(child["agent"]["name"], "工程師 / review");
    assert_eq!(
        service
            .admit_provider_resume(
                &parent,
                "fixture:usage".into(),
                Some("metadata-child".into()),
                Some("工程師 / review".into()),
                None
            )
            .await
            .unwrap()["created"],
        false
    );
    assert!(matches!(
        service
            .admit_provider_resume(
                &parent,
                "fixture:usage".into(),
                Some("metadata-child".into()),
                Some("Changed".into()),
                None
            )
            .await,
        Err(agent_run::Error::Conflict)
    ));
    run_to_end(&home, &child_id).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&child_id).unwrap().status, Status::Succeeded);
    let baseline = store
        .last_event(&child_id, "resume_usage_baseline")
        .unwrap()
        .unwrap();
    assert_eq!(
        store.get(&child_id).unwrap().resume_of_runtime_session_id,
        parent.runtime_session_id
    );
    assert_eq!(
        baseline,
        store
            .last_event(&parent_id, "thread/tokenUsage/updated")
            .unwrap()
            .unwrap()
    );
    assert_eq!(baseline["tokenUsage"]["total"]["inputTokens"], 100);
    let usage = match store
        .usage_view(&child_id)
        .expect("usage projection query succeeds")
    {
        Some(usage) => usage,
        None => {
            let unavailable = store
                .last_event(&child_id, "run_stats_unavailable_v1")
                .expect("closed stats diagnostic query succeeds");
            let terminal = store
                .get(&child_id)
                .expect("terminal execution remains readable");
            let retained = _temp.keep();
            panic!(
                "usage projection missing after actual supervisor exit; status={:?}, failure_kind={:?}, run_stats_unavailable_v1={unavailable:?}, fixture={}",
                terminal.status,
                terminal.failure_kind,
                retained.display()
            );
        }
    };
    assert_eq!(usage.input_tokens, Some(100));
    assert_eq!(usage.output_tokens, Some(20));
    assert_eq!(usage.num_turns, None);
    assert_eq!(usage.cache_write_tokens, None);
    let cumulative = store.usage_cumulative(&parent_id).unwrap();
    assert_eq!(cumulative.input_tokens, Some(200));
    assert_eq!(cumulative.output_tokens, Some(40));
    assert_eq!(cumulative.num_turns, None);
    assert_eq!(cumulative.executions, 2);
    let page = service.list_public(Default::default()).await.unwrap();
    assert_eq!(
        page["items"][0]["agent_id"],
        serde_json::to_value(&parent_id).unwrap()
    );
    assert_eq!(page["items"][0]["name"], "工程師 / review");
    assert_eq!(page["items"][0]["usage"]["input_tokens"], 100);
    for field in ["usage", "usage_cumulative"] {
        let object = page["items"][0][field].as_object().unwrap();
        for private in [
            "agent_id",
            "run_id",
            "parent_agent_id",
            "root_agent_id",
            "attempt_id",
        ] {
            assert!(!object.contains_key(private), "{field}: {object:?}");
        }
    }
    let child_row = store.get(&child_id).unwrap();
    drop(store);
    let renamed = service
        .admit_provider_resume(
            &child_row,
            "fixture:usage".into(),
            Some("metadata-renamed".into()),
            Some("Мария: follow-up".into()),
            None,
        )
        .await
        .unwrap();
    assert_eq!(renamed["agent"]["name"], "Мария: follow-up");
    let renamed_id: AgentId = serde_json::from_value(renamed["agent_id"].clone()).unwrap();
    run_to_end(&home, &renamed_id).await;
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&renamed_id)
            .unwrap()
            .status,
        Status::Succeeded
    );
}

/// (number, account, state, ownership, finished) of every attempt, in order.
fn attempts(home: &Path, id: &AgentId) -> Vec<(u32, String, String, i64, bool)> {
    agent_run_store::fixture::open(home)
        .unwrap()
        .conn
        .prepare("SELECT number,selected_account_id,state,ownership_active,finished_at IS NOT NULL FROM attempts WHERE agent_id=? ORDER BY number")
        .unwrap()
        .query_map([id.as_str()], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// One count query for `id`.
fn count(home: &Path, sql: &str, id: &AgentId) -> i64 {
    agent_run_store::fixture::open(home)
        .unwrap()
        .conn
        .query_row(sql, [id.as_str()], |row| row.get(0))
        .unwrap()
}

/// Reads the user-role inputs of a run's native rollout, in order.
fn rollout_inputs(row: &agent_run::state::Record) -> Vec<String> {
    let thread = row.runtime_session_id.clone().unwrap();
    let rollout = fs::read_to_string(
        std::path::Path::new(
            row.identity.as_ref().unwrap()["runtime_home"]
                .as_str()
                .unwrap(),
        )
        .join(format!(
            "sessions/2026/09/23/rollout-fixture-{thread}.jsonl"
        )),
    )
    .unwrap();
    rollout
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|record| record["payload"]["role"] == "user")
        .map(|record| {
            record["payload"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

/// An early usage-limit rejection before the user input reached native
/// history (a meta-only rollout) is sealable but proves no admitted task:
/// the automatic switch refuses with the typed continuation blocker, B is
/// never allocated, and the run keeps one user journal entry and one
/// delivery. The original task is never replayed elsewhere.
#[tokio::test]
async fn early_quota_rejection_with_meta_only_history_never_switches() {
    let (_temp, home) = codex_home(["exhausted early", "ok"]);
    let id = codex_run(&home, "early-1", None).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Failed, "{:?}", row.failure_text);
    assert_eq!(row.failure_kind.as_deref(), Some("quota_exhausted"));
    assert!(
        row.failure_text
            .as_deref()
            .unwrap_or_default()
            .contains("admitted task never reached native history"),
        "{:?}",
        row.failure_text
    );
    assert_eq!(attempts(&home, &id).len(), 1);
    assert!(rollout_inputs(&row).is_empty(), "meta-only history");
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
            &id
        ),
        1
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
}

/// Three disposable accounts: A proves the original admitted turn and
/// exhausts; B continues A's thread, but its rollout becomes a structurally
/// valid meta-only file before its own quota failure. The original task is
/// no longer in the current native history, so C is never allocated or
/// spawned and receives no continuation-control turn.
#[tokio::test]
async fn rewritten_history_after_a_switch_never_reaches_a_third_account() {
    let (_temp, home) = codex_home_with(&["exhausted", "exhausted rewrite", "ok"]);
    let id = codex_run(&home, "rewrite-1", None).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Failed, "{:?}", row.failure_text);
    assert_eq!(row.failure_kind.as_deref(), Some("quota_exhausted"));
    assert!(
        row.failure_text
            .as_deref()
            .unwrap_or_default()
            .contains("admitted task never reached native history"),
        "{:?}",
        row.failure_text
    );
    let attempts = attempts(&home, &id);
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert!(attempts.iter().all(|attempt| attempt.1 != "acct-cx-c"));
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
            &id
        ),
        1
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
}

/// The normal three-account chain whose history keeps the original turn:
/// A and B exhaust, C continues the same thread and succeeds.
#[tokio::test]
async fn intact_history_carries_the_task_proof_through_two_switches() {
    let (_temp, home) = codex_home_with(&["exhausted", "exhausted", "ok"]);
    let id = codex_run(&home, "chain-1", None).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    assert_eq!(attempts(&home, &id).len(), 3);
}

/// An explicit-resume child whose own turn never reached native history
/// cannot switch accounts even though the inherited parent history holds a
/// user message with the identical task text: provenance is the child's
/// own turn id, never matching text.
#[tokio::test]
async fn inherited_identical_text_cannot_prove_an_explicit_child_task() {
    let (_temp, home) = codex_home(["ok", "ok"]);
    let parent = codex_run(&home, "parent-1", None).await;
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&parent)
            .unwrap()
            .status,
        Status::Succeeded
    );
    fs::write(home.join("accounts/codex/a/auth.json"), "exhausted early").unwrap();
    let service = fixture_service(home.clone()).await;
    let child = service
        .admit_provider_resume(
            &agent_run_store::fixture::open(&home)
                .unwrap()
                .get(&parent)
                .unwrap(),
            "fixture:original-task".into(),
            Some("child-1".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    run_to_end(&home, &child).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child)
        .unwrap();
    assert_eq!(row.status, Status::Failed, "{:?}", row.failure_text);
    assert!(
        row.failure_text
            .as_deref()
            .unwrap_or_default()
            .contains("admitted task never reached native history"),
        "{:?}",
        row.failure_text
    );
    assert_eq!(attempts(&home, &child).len(), 1);
    // The inherited history does contain the identical text.
    assert!(
        rollout_inputs(&row)
            .iter()
            .any(|input| input.contains("fixture:original-task"))
    );
}

/// Automatic in-flight switch: A's authoritative usage-limit failure closes
/// A, allocates B on the same logical agent, continues the same native thread
/// with one internal control turn (the original task is sent and journaled
/// once), and yields exactly one success, answer and delivery.
#[tokio::test]
async fn exhausted_account_switches_within_the_same_logical_run() {
    let (_temp, home) = codex_home(["exhausted", "ok"]);
    let id = codex_run(&home, "switch-1", None).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(
        row.status,
        Status::Succeeded,
        "{:?} {:?}",
        row.failure_kind,
        row.failure_text
    );
    let thread = row.runtime_session_id.clone().unwrap();
    let attempts = attempts(&home, &id);
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert_eq!(
        (
            attempts[0].1.as_str(),
            attempts[0].2.as_str(),
            attempts[0].3,
            attempts[0].4
        ),
        ("acct-cx-a", "exhausted", 0, true)
    );
    assert_eq!((attempts[1].1.as_str(), attempts[1].3), ("acct-cx-b", 0));
    assert_eq!(
        fixture_service(home.clone()).await.answer(&id).unwrap()["content"],
        format!("fixture  \u{1b}[31mcodex answer on {thread}")
    );
    // The original task is journaled once; the switch sends only the control.
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
            &id
        ),
        1
    );
    let rollout = fs::read_to_string(
        std::path::Path::new(
            row.identity.as_ref().unwrap()["runtime_home"]
                .as_str()
                .unwrap(),
        )
        .join(format!(
            "sessions/2026/09/23/rollout-fixture-{thread}.jsonl"
        )),
    )
    .unwrap();
    let inputs: Vec<String> = rollout
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|record| record["payload"]["role"] == "user")
        .map(|record| {
            record["payload"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(inputs.len(), 2, "{inputs:?}");
    // A's own admitted turn is proven in native history; B carries it.
    let proven = |number: u32| -> serde_json::Value {
        let state: String = store
            .conn
            .query_row(
                "SELECT adapter_state_json FROM attempts WHERE agent_id=? AND number=?",
                rusqlite::params![id.as_str(), number],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_str::<serde_json::Value>(&state).unwrap()["native_history"]["task_proven"]
            .clone()
    };
    assert_eq!(proven(1), true);
    assert_eq!(proven(2), true);
    assert!(inputs[0].contains("fixture:original-task"));
    assert!(!inputs[1].contains("fixture:original-task"));
    assert!(inputs[1].contains(agent_run::supervisor::CONTINUATION_CONTROL));
    // Attempt-bound evidence and exactly one delivery.
    let bound = |kind: &str| -> Option<u32> {
        store
            .conn
            .query_row(
                "SELECT t.number FROM events e JOIN attempts t ON t.id=e.attempt_id WHERE e.agent_id=? AND e.kind=?",
                rusqlite::params![id.as_str(), kind],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
    };
    assert_eq!(bound("native_failure"), Some(1));
    assert_eq!(bound("continuation_control"), Some(2));
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM agents WHERE root_agent_id=?",
            &id
        ),
        1
    );
}

/// Bounded stops: both accounts exhausted, a pinned run, and the only other
/// account disabled now each end the one logical run failed with
/// `quota_exhausted` and the exact blocker, with one delivery and no further
/// attempt than the proven ones.
#[tokio::test]
async fn exhausted_runs_stop_with_the_exact_blocker() {
    for (auth, pin, disable, blocker, tried) in [
        (
            ["exhausted", "exhausted"],
            None,
            None,
            "no_eligible_account",
            2,
        ),
        (["exhausted", "ok"], Some("a"), None, "pinned_account", 1),
        (
            ["exhausted", "ok"],
            None,
            Some("acct-cx-b"),
            "no_eligible_account",
            1,
        ),
    ] {
        let (_temp, home) = codex_home(auth);
        if let Some(account) = disable {
            agent_run_store::fixture::open(&home)
                .unwrap()
                .disable_account(&account.parse().unwrap())
                .unwrap();
        }
        let id = codex_run(&home, "stop-1", pin).await;
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        assert_eq!(row.status, Status::Failed, "{blocker}");
        assert_eq!(
            row.failure_kind.as_deref(),
            Some("quota_exhausted"),
            "{blocker}"
        );
        assert!(
            row.failure_text
                .as_deref()
                .unwrap_or_default()
                .contains(blocker),
            "{:?}",
            row.failure_text
        );
        let attempts = attempts(&home, &id);
        assert_eq!(attempts.len(), tried, "{blocker}: {attempts:?}");
        assert!(
            attempts.iter().all(|attempt| attempt.3 == 0),
            "no owned attempt remains"
        );
        assert_eq!(
            count(
                &home,
                "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
                &id
            ),
            1
        );
        assert_eq!(
            count(
                &home,
                "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
                &id
            ),
            1
        );
    }
}

/// A cancel that arrives while the exhausted attempt is finishing wins: no
/// next attempt is allocated and the run ends cancelled with one delivery.
#[tokio::test]
async fn cancel_during_the_exhausted_attempt_prevents_the_switch() {
    let (_temp, home) = codex_home(["exhausted-hold", "ok"]);
    let mut request: ProviderStartRequest = serde_json::from_value(serde_json::json!({
        "provider":"codex-user","model":"fixture","profile":"review","explicit_finish":false,
        "task":"fixture:original-task","workdir":home,"request_id":"cancel-switch",
        "orchestrator":{"transport":"codex_queue","external_session_id":"codex-session"},
    }))
    .unwrap();
    request.validate().unwrap();
    let service = fixture_service(home.clone()).await;
    let admitted = service.admit_provider(request).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(&home, &id).await;
    let runtime_home = || {
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .identity
            .unwrap()["runtime_home"]
            .as_str()
            .map(std::path::PathBuf::from)
    };
    let mut held = None;
    for _ in 0..400 {
        if let Some(root) = runtime_home().filter(|root| root.join("fixture-held").exists()) {
            held = Some(root);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let root = held.expect("attempt A reached the barrier");
    service.cancel(&id).await.unwrap();
    fs::write(root.join("fixture-release"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Cancelled, "{:?}", row.failure_text);
    assert_eq!(
        attempts(&home, &id).len(),
        1,
        "no next attempt after cancel"
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
}

/// Claude Code keeps history per login: an exhausted Claude-harness run with
/// a second bound account still stops with the cross-account blocker.
#[tokio::test]
async fn claude_exhaustion_never_switches_accounts() {
    let extra = "[[providers.glm-user.bindings]]\nlabel = \"alt\"\naccount = \"acct-alt\"\n";
    let (_temp, home) = home_with(extra, &["acct-alt"]);
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.task = "fixture:quota".into();
    request.account = None;
    request.request_id = Some("claude-stop".into());
    let revision = agent_run_store::fixture::open(&home)
        .unwrap()
        .quota_capacity_revision()
        .unwrap();
    let mut set = candidates(revision);
    set.intent = SelectionIntent::Auto;
    let admitted = service.admit_provider_trusted(request, set).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.failure_kind.as_deref(), Some("quota_exhausted"));
    assert!(
        row.failure_text
            .as_deref()
            .unwrap_or_default()
            .contains("cross_account_continuation_unverified")
    );
    assert_eq!(attempts(&home, &id).len(), 1);
}

/// Creates a fake ordered Claude provider with API first and a separate named
/// native login second; neither reference contains or accesses real credentials.
fn ordered_claude_home() -> (tempfile::TempDir, std::path::PathBuf) {
    let (temp, home) = home();
    let path = home.join("config.toml");
    let config = fs::read_to_string(&path).unwrap().replace(
        "[providers.glm-user]\n",
        "[providers.glm-user]\nordered_accounts = true\n",
    );
    fs::write(
        &path,
        format!("{config}\n[[providers.glm-user.bindings]]\nlabel = \"reserve\"\naccount = \"acct-sub\"\npriority_multiplier = 0.5\nconnection = {{ kind = \"native\" }}\n"),
    )
    .unwrap();
    let mut store = agent_run_store::fixture::open(&home).unwrap();
    store
        .register_account(&AccountRecord {
            account_id: "acct-sub".parse().unwrap(),
            auth_family: "anthropic".parse().unwrap(),
            secret_ref: "named:claude-code:reserve".parse().unwrap(),
            status: AccountStatus::Enabled,
        })
        .unwrap();
    agent_run::fs::private_dir(&home.join("accounts/claude/reserve/claude-config")).unwrap();
    (temp, home)
}

/// A billing failure continues the sealed Claude transcript on the named
/// native binding, keeping one logical task and one completion delivery.
#[tokio::test]
async fn ordered_claude_billing_continues_the_same_session() {
    let (_temp, home) = ordered_claude_home();
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.task = "fixture:billing".into();
    request.account = None;
    request.request_id = Some("claude-billing-switch".into());
    let admitted = service.admit_provider(request).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    let attempt_rows = attempts(&home, &id);
    assert_eq!(attempt_rows.len(), 2, "{attempt_rows:?}");
    assert_eq!(
        (
            attempt_rows[0].1.as_str(),
            attempt_rows[0].2.as_str(),
            attempt_rows[0].3
        ),
        ("acct-work", "failed", 0)
    );
    assert_eq!(
        (attempt_rows[1].1.as_str(), attempt_rows[1].3),
        ("acct-sub", 0)
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
            &id
        ),
        1
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
    let states: Vec<serde_json::Value> = store
        .conn
        .prepare("SELECT adapter_state_json FROM attempts WHERE agent_id=? ORDER BY number")
        .unwrap()
        .query_map([id.as_str()], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|r| serde_json::from_str(&r.unwrap()).unwrap())
        .collect();
    assert_eq!(states[0]["native_history"]["task_proven"], true);
    assert_eq!(states[1]["native_history"]["task_proven"], true);
    assert_eq!(
        states[0]["native_history"]["seal"]["session"],
        states[1]["native_history"]["seal"]["session"]
    );
    assert_eq!(
        states[0]["native_history"]["seal"]["root"],
        states[1]["native_history"]["seal"]["root"]
    );

    // A later explicit continuation must keep the subscription and reopen
    // the same original transcript even though its auth directory differs.
    let child = service
        .admit_provider_resume(
            &row,
            "fixture:answer".into(),
            Some("claude-after-switch".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child_id: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    run_to_end(&home, &child_id).await;
    let child = store.get(&child_id).unwrap();
    assert_eq!(child.status, Status::Succeeded, "{:?}", child.failure_text);
    assert_eq!(child.runtime_session_id, row.runtime_session_id);
    assert_eq!(attempts(&home, &child_id)[0].1, "acct-sub");
}

/// A structured Claude quota refusal cools only the failed ordered binding;
/// a later automatic request selects the other account without a quota sample.
#[tokio::test]
async fn ordered_claude_quota_cools_only_the_failed_binding() {
    let (_temp, home) = ordered_claude_home();
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.task = "fixture:quota".into();
    request.account = None;
    request.request_id = Some("claude-quota-cooldown".into());
    let admitted = service.admit_provider(request.clone()).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    let attempt_rows = attempts(&home, &id);
    assert_eq!(attempt_rows.len(), 2);
    assert_eq!(attempt_rows[0].1, "acct-work");
    assert_eq!(attempt_rows[1].1, "acct-sub");
    let reason: String = store.conn.query_row(
        "SELECT reason FROM binding_cooldowns WHERE provider_id='glm-user' AND account_id='acct-work'", [], |row| row.get(0),
    ).unwrap();
    assert_eq!(reason, "quota_exhausted");
    assert_eq!(
        store
            .conn
            .query_row("SELECT COUNT(*) FROM quota_exhaustion", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    request.task = "fixture:answer".into();
    request.request_id = Some("claude-quota-next".into());
    let next = service.admit_provider(request).await.unwrap();
    let next_id: AgentId = serde_json::from_value(next["agent_id"].clone()).unwrap();
    assert_eq!(attempts(&home, &next_id)[0].1, "acct-sub");
}

/// A later explicit turn still starts on the preferred API account and can
/// switch to the frozen subscription if that new turn hits a billing error.
#[tokio::test]
async fn ordered_claude_explicit_resume_can_switch_after_billing() {
    let (_temp, home) = ordered_claude_home();
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.account = None;
    request.request_id = Some("claude-before-resume".into());
    let admitted = service.admit_provider(request).await.unwrap();
    let parent_id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &parent_id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&parent_id)
        .unwrap();
    assert_eq!(parent.status, Status::Succeeded);
    let resumed = service
        .admit_provider_resume(
            &parent,
            "fixture:billing".into(),
            Some("claude-resume-billing".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child_id: AgentId = serde_json::from_value(resumed["agent_id"].clone()).unwrap();
    run_to_end(&home, &child_id).await;
    let child = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child_id)
        .unwrap();
    assert_eq!(child.status, Status::Succeeded, "{:?}", child.failure_text);
    assert_eq!(child.runtime_session_id, parent.runtime_session_id);
    let rows = attempts(&home, &child_id);
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        (rows[0].1.as_str(), rows[1].1.as_str()),
        ("acct-work", "acct-sub")
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
            &child_id
        ),
        1
    );
}

/// Existing runs keep their frozen order when the live fallback weights tie.
#[tokio::test]
async fn ordered_claude_weight_change_preserves_running_fallback_and_resume() {
    let (_temp, home) = ordered_claude_home();
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.account = None;
    request.task = "fixture:billing".into();
    request.request_id = Some("claude-frozen-weight".into());
    let admitted = service.admit_provider(request).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();

    let config_path = home.join("config.toml");
    let config = fs::read_to_string(&config_path).unwrap();
    assert_eq!(config.matches("priority_multiplier = 0.5").count(), 1);
    fs::write(
        &config_path,
        config.replace("priority_multiplier = 0.5", "priority_multiplier = 1.0"),
    )
    .unwrap();
    run_to_end(&home, &id).await;
    let parent = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(
        parent.status,
        Status::Succeeded,
        "{:?}",
        parent.failure_text
    );
    let rows = attempts(&home, &id);
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        (rows[0].1.as_str(), rows[1].1.as_str()),
        ("acct-work", "acct-sub")
    );

    let child = service
        .admit_provider_resume(
            &parent,
            "fixture:answer".into(),
            Some("claude-after-weight-change".into()),
            None,
            None,
        )
        .await
        .unwrap();
    let child_id: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    run_to_end(&home, &child_id).await;
    let child = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child_id)
        .unwrap();
    assert_eq!(child.status, Status::Succeeded, "{:?}", child.failure_text);
    assert_eq!(child.runtime_session_id, parent.runtime_session_id);
    assert_eq!(attempts(&home, &child_id)[0].1, "acct-sub");

    let (_other_temp, other_home) = ordered_claude_home();
    let other_config = other_home.join("config.toml");
    let text = fs::read_to_string(&other_config).unwrap();
    fs::write(
        &other_config,
        text.replace("priority_multiplier = 0.5", "priority_multiplier = 1.0"),
    )
    .unwrap();
    let other_service = fixture_service(other_home.clone()).await;
    let mut fresh = self::request(&other_home);
    fresh.account = None;
    fresh.request_id = Some("claude-equal-weights".into());
    let fresh = other_service.admit_provider(fresh).await.unwrap();
    let fresh_id: AgentId = serde_json::from_value(fresh["agent_id"].clone()).unwrap();
    assert_eq!(attempts(&other_home, &fresh_id)[0].1, "acct-work");
}

/// Callback completion on the fallback uses the new attempt's capability and
/// publishes exactly one verified answer after the API attempt failed.
#[tokio::test]
async fn ordered_claude_billing_keeps_explicit_finish() {
    use agent_run::transport::socket;
    let (_temp, home) = ordered_claude_home();
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let mut request = request(&home);
    request.task = "fixture:billing".into();
    request.account = None;
    request.explicit_finish = true;
    request.request_id = Some("claude-billing-finish".into());
    let admitted = socket::client(&home, "start", serde_json::to_value(request).unwrap())
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        if row.status.terminal() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fixture did not finish"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    assert_eq!(attempts(&home, &id).len(), 2);
    let answer = socket::client(&home, "answer", serde_json::json!({"agent_id":id}))
        .await
        .unwrap();
    assert_eq!(answer["content"], "fixture callback answer");
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
    broker.kill().await.unwrap();
}

/// A missing original input or a pending tool must stop the queue before a
/// second account can run, even after an authoritative billing failure.
#[tokio::test]
async fn ordered_claude_billing_refuses_unproven_history() {
    for task in ["fixture:billing-no-input", "fixture:billing-pending"] {
        let (_temp, home) = ordered_claude_home();
        let service = fixture_service(home.clone()).await;
        let mut request = request(&home);
        request.task = task.into();
        request.account = None;
        request.request_id = Some("refuse-billing".into());
        let admitted = service.admit_provider(request).await.unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &id).await;
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        assert_eq!(row.status, Status::Failed, "{task}: {:?}", row.failure_text);
        assert_eq!(row.failure_kind.as_deref(), Some("billing_unavailable"));
        assert_eq!(attempts(&home, &id).len(), 1, "{task}");
    }
}

/// Authentication failures, ordinary throttling and text mentioning billing
/// are not the structured billing signal that authorizes a fallback attempt.
#[tokio::test]
async fn ordered_claude_does_not_switch_for_unrelated_failures() {
    for task in [
        "fixture:auth-failure",
        "fixture:temporary-limit",
        "fixture:fake-billing-text",
    ] {
        let (_temp, home) = ordered_claude_home();
        let service = fixture_service(home.clone()).await;
        let mut request = request(&home);
        request.task = task.into();
        request.account = None;
        request.request_id = Some("unrelated-failure".into());
        let admitted = service.admit_provider(request).await.unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &id).await;
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        assert_eq!(row.status, Status::Failed, "{task}: {:?}", row.failure_text);
        assert_eq!(attempts(&home, &id).len(), 1, "{task}");
    }
}

/// A committed allocation with a lost acknowledgement must never start a
/// second native process or repeat the allocation under a new operation ID.
#[tokio::test]
async fn ordered_claude_unknown_allocation_does_not_spawn_a_retry() {
    let (_temp, home) = ordered_claude_home();
    fs::write(home.join("fixture-unknown-allocation-reply"), "").unwrap();
    let service = fixture_service(home.clone()).await;
    let mut request = request(&home);
    request.task = "fixture:billing".into();
    request.account = None;
    request.request_id = Some("claude-unknown-allocation".into());
    let admitted = service.admit_provider(request.clone()).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(&home, &id).await;
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!exit.success());
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_ne!(row.status, Status::Succeeded);
    let rows = attempts(&home, &id);
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        (rows[0].1.as_str(), rows[1].1.as_str()),
        ("acct-work", "acct-sub")
    );
    let (process, cleanup, owned): (Option<String>, Option<String>, i64) = store
        .conn
        .query_row(
            "SELECT process_identity,cleanup_proof_json,ownership_active FROM attempts WHERE agent_id=? AND number=2",
            [id.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert!(process.is_none(), "uncertain allocation must not spawn");
    assert_eq!(cleanup.as_deref(), Some("{\"never_spawned\":true}"));
    assert_eq!(owned, 0);
    let receipts: (i64, i64) = store.conn.query_row(
        "SELECT COUNT(*), COALESCE(SUM(outcome='committed'),0) FROM operation_receipts WHERE op_kind='allocate_next_attempt'",
        [], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(receipts, (1, 1));
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='account_switched'",
            &id
        ),
        0
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='continuation_control'",
            &id
        ),
        0
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
            &id
        ),
        1
    );
    assert!(row.status.terminal());
    assert_eq!(service.answer(&id).unwrap()["available"], false);
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='execution_failure_v1' AND json_extract(data_json,'$.outcome')='unknown'",
            &id
        ),
        1
    );
    let replay = service.admit_provider(request).await.unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(attempts(&home, &id).len(), 2);
    assert!(service.reconcile().await.is_ok());
    assert!(service.reconcile().await.is_ok());
    assert_eq!(attempts(&home, &id).len(), 2);
}

/// Cancellation, account revocation, binding changes and transcript tampering
/// while the next attempt is held must prevent its native process from spawning.
#[tokio::test]
async fn ordered_claude_handoff_rechecks_binding_and_history() {
    for case in ["binding", "history", "cancel", "revoke"] {
        let (_temp, home) = ordered_claude_home();
        let service = fixture_service(home.clone()).await;
        let mut request = request(&home);
        request.task = "fixture:billing".into();
        request.account = None;
        request.request_id = Some("claude-handoff".into());
        let admitted = service.admit_provider(request).await.unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        fs::write(home.join("fixture-pause-spawn-2"), "").unwrap();
        let mut child = supervisor(&home, &id).await;
        for _ in 0..400 {
            if home.join("fixture-paused-spawn-2").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(home.join("fixture-paused-spawn-2").exists(), "{case}");
        match case {
            "binding" => edit_config(&home, |config| {
                config["providers"]["glm-user"]["bindings"][1]
                    .as_table_mut()
                    .unwrap()
                    .remove("connection");
            }),
            "history" => {
                fs::write(home.join("fixture-hold-pre-spawn-validation"), "").unwrap();
            }
            "cancel" => {
                service.cancel(&id).await.unwrap();
            }
            "revoke" => agent_run_store::fixture::open(&home)
                .unwrap()
                .disable_account(&"acct-sub".parse().unwrap())
                .unwrap(),
            _ => unreachable!(),
        }
        fs::write(home.join("fixture-resume-spawn-2"), "").unwrap();
        if case == "history" {
            for _ in 0..400 {
                if home.join("fixture-held-pre-spawn-validation").exists() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(home.join("fixture-held-pre-spawn-validation").exists());
            let store = agent_run_store::fixture::open(&home).unwrap();
            let raw: String = store
                .conn
                .query_row(
                    "SELECT adapter_state_json FROM attempts WHERE agent_id=? AND number=1",
                    [id.as_str()],
                    |r| r.get(0),
                )
                .unwrap();
            let state: serde_json::Value = serde_json::from_str(&raw).unwrap();
            let seal = &state["native_history"]["seal"];
            let path =
                Path::new(seal["root"].as_str().unwrap()).join(seal["relative"].as_str().unwrap());
            std::io::Write::write_all(
                &mut fs::OpenOptions::new().append(true).open(path).unwrap(),
                b" ",
            )
            .unwrap();
            fs::write(home.join("fixture-release-pre-spawn-validation"), "").unwrap();
        }
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap();
        let store = agent_run_store::fixture::open(&home).unwrap();
        let row = store.get(&id).unwrap();
        assert_eq!(
            row.status,
            if case == "cancel" {
                Status::Cancelled
            } else {
                Status::Failed
            },
            "{case}: {:?}",
            row.failure_text
        );
        let (process, proof, owned): (Option<String>, String, i64) = store.conn.query_row(
            "SELECT process_identity,cleanup_proof_json,ownership_active FROM attempts WHERE agent_id=? AND number=2",
            [id.as_str()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert!(process.is_none(), "{case}: fallback must not spawn");
        assert!(proof.contains("never_spawned"), "{case}: {proof}");
        assert_eq!(owned, 0, "{case}");
        let reason = match case {
            "binding" => Some("current_policy_refused"),
            "history" => Some("changed since it was sealed"),
            "revoke" => Some("account_revoked_at_handoff"),
            _ => None,
        };
        if let Some(reason) = reason {
            assert!(
                row.failure_text
                    .as_deref()
                    .unwrap_or_default()
                    .contains(reason),
                "{case}: {:?}",
                row.failure_text
            );
        }
        assert_eq!(
            count(
                &home,
                "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
                &id
            ),
            1
        );
    }
}

/// A supervisor killed while the switched attempt B is running leaves one
/// owned attempt and a live native process. Reconciliation ends the one
/// logical run without success and allocates nothing further; its periodic
/// orphan pass then re-adopts B's recorded leader (same token and birth),
/// terminates the verified group and releases B only on confirmed cleanup.
/// A second periodic pass changes nothing. The closed attempt A keeps its
/// `exhausted` state and there is at most one delivery.
#[tokio::test]
async fn crash_after_the_switch_reconciles_without_a_duplicate() {
    let (_temp, home) = codex_home(["exhausted", "ok-hold"]);
    let mut request: ProviderStartRequest = serde_json::from_value(serde_json::json!({
        "provider":"codex-user","model":"fixture","profile":"review","explicit_finish":false,
        "task":"fixture:original-task","workdir":home,"request_id":"crash-switch",
        "orchestrator":{"transport":"codex_queue","external_session_id":"codex-session"},
    }))
    .unwrap();
    request.validate().unwrap();
    let service = fixture_service(home.clone()).await;
    let admitted = service.admit_provider(request).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(&home, &id).await;
    let mut held = None;
    for _ in 0..400 {
        let root = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .identity
            .unwrap()["runtime_home"]
            .as_str()
            .map(std::path::PathBuf::from);
        if let Some(root) = root.filter(|root| root.join("fixture-held").exists()) {
            held = Some(root);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let root = held.expect("attempt B reached the barrier");
    #[cfg(target_os = "linux")]
    {
        let store = agent_run_store::fixture::open(&home).unwrap();
        let (launch, pid, boot, ticks): (String, u32, String, u64) = store.conn.query_row(
            "SELECT launch_id,pid,boot_id,start_ticks FROM attempt_launches WHERE execution_id=? AND state='bound' ORDER BY rowid DESC LIMIT 1",
            [id.as_str()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).unwrap();
        let before = agent_run_platform::process::inspect(pid as i32).unwrap();
        let incarnation = agent_run_platform::process::kernel_incarnation(&before).unwrap();
        assert_eq!(
            (incarnation.boot_id.as_str(), incarnation.start_ticks),
            (boot.as_str(), ticks)
        );
        let environ = std::fs::read(format!("/proc/{pid}/environ")).unwrap();
        let values: Vec<_> = environ
            .split(|byte| *byte == 0)
            .filter_map(|entry| entry.strip_prefix(b"AGENT_RUN_LAUNCH_ID="))
            .collect();
        assert_eq!(values.as_slice(), &[launch.as_bytes()]);
        assert_eq!(
            agent_run_platform::process::kernel_incarnation(&before).unwrap(),
            incarnation
        );
    }
    child.kill().await.unwrap();
    let _ = child.wait().await;
    assert_eq!(attempts(&home, &id).len(), 2);
    let reconciled = service.reconcile().await.unwrap();
    assert!(reconciled >= 1, "the orphaned run was reconciled");
    let pid = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap()
        .process_group_id
        .unwrap();
    assert_eq!(
        service.reconcile().await.unwrap(),
        0,
        "a second periodic pass is a no-op"
    );
    fs::write(root.join("fixture-release"), "").unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert!(
        row.status.terminal() && row.status != Status::Succeeded,
        "{:?}",
        row.status
    );
    let attempts = attempts(&home, &id);
    assert_eq!(
        attempts.len(),
        2,
        "no attempt after the crash: {attempts:?}"
    );
    assert_eq!(
        (attempts[0].2.as_str(), attempts[0].3),
        ("exhausted", 0),
        "{attempts:?}"
    );
    assert_eq!(
        (attempts[1].2.as_str(), attempts[1].3),
        ("lost", 0),
        "{attempts:?}"
    );
    let proof: String = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT cleanup_proof_json FROM attempts WHERE agent_id=? AND number=2",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    let proof: serde_json::Value = serde_json::from_str(&proof).unwrap();
    assert_eq!(proof["confirmed"], true, "{proof}");
    assert_eq!(proof["reconciled"], true, "{proof}");
    // SAFETY: signal 0 only probes the recorded (now expected gone) group.
    let probe = unsafe { libc::kill(-pid, 0) };
    assert_eq!(probe, -1, "B's process group is gone");
    let event_attempt: u32 = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT t.number FROM events e JOIN attempts t ON t.id=e.attempt_id WHERE e.agent_id=? AND e.kind='attempt_cleanup_reconciled'",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(event_attempt, 2);
    assert!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ) <= 1
    );
}

/// Runs a `codex-user` run whose attempt A holds at the fixture barrier
/// before its exhausted terminal frame, applies `during` (given the run's
/// native home) while A is held, then releases A and waits for the end.
async fn held_codex_run(home: &Path, during: impl FnOnce(&Path)) -> AgentId {
    let mut request: ProviderStartRequest = serde_json::from_value(serde_json::json!({
        "provider":"codex-user","model":"fixture","profile":"review","explicit_finish":false,
        "task":"fixture:original-task","workdir":home,"request_id":"held-run",
        "orchestrator":{"transport":"codex_queue","external_session_id":"codex-session"},
    }))
    .unwrap();
    request.validate().unwrap();
    let admitted = fixture_service(home.to_path_buf())
        .await
        .admit_provider(request)
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut child = supervisor(home, &id).await;
    let mut held = None;
    for _ in 0..400 {
        let root = agent_run_store::fixture::open(home)
            .unwrap()
            .get(&id)
            .unwrap()
            .identity
            .unwrap()["runtime_home"]
            .as_str()
            .map(std::path::PathBuf::from);
        if let Some(root) = root.filter(|root| root.join("fixture-held").exists()) {
            held = Some(root);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let root = held.expect("attempt A reached the barrier");
    during(&root);
    fs::write(root.join("fixture-release"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    id
}

/// The switch re-reads current policy and continuation evidence: a model
/// restriction added while A ran, or a tool call left pending in A's native
/// history, stops the run with the exact blocker and no attempt B.
#[tokio::test]
async fn switch_honors_current_policy_and_history_evidence() {
    let (_temp, home) = codex_home(["exhausted-hold", "ok"]);
    let policy_home = home.clone();
    let id = held_codex_run(&home, move |_| {
        edit_config(&policy_home, |config| {
            let models = config["providers"]["codex-user"]["models"]
                .as_array_mut()
                .unwrap();
            models[0].as_table_mut().unwrap().insert(
                "restrictions".into(),
                toml::Value::Array(vec!["filesystem_read_isolation".into()]),
            );
        });
    })
    .await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert!(
        row.failure_text
            .as_deref()
            .unwrap_or_default()
            .contains("current_policy_refused"),
        "{:?}",
        row.failure_text
    );
    assert_eq!(attempts(&home, &id).len(), 1);

    let (_temp, home) = codex_home(["exhausted-hold", "ok"]);
    let id = held_codex_run(&home, |root| {
        let rollout = fs::read_dir(root.join("sessions/2026/09/23"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut file = fs::OpenOptions::new().append(true).open(rollout).unwrap();
        std::io::Write::write_all(
            &mut file,
            b"{\"type\":\"response_item\",\"payload\":{\"type\":\"function_call\",\"call_id\":\"pending\"}}\n",
        )
        .unwrap();
    })
    .await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.failure_kind.as_deref(), Some("quota_exhausted"));
    assert!(
        row.failure_text
            .as_deref()
            .unwrap_or_default()
            .contains("continuation_unavailable"),
        "{:?}",
        row.failure_text
    );
    assert_eq!(attempts(&home, &id).len(), 1);
}

/// A terminal run that still owns a `prepared` attempt with no recorded
/// child (a crash between allocation and spawn) is closed by reconciliation
/// with exact never-spawned evidence, and nothing else changes.
#[tokio::test]
async fn reconcile_closes_a_never_spawned_owned_attempt() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let id = completed_parent(&home, &service, "never-parent").await;
    let store = agent_run_store::fixture::open(&home).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,selected_account_id,phase,ownership_active) \
             VALUES('att_orphan',?,2,'prepared','{}',0,'acct-work','prepared',1)",
            [id.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute("UPDATE agents SET status='lost' WHERE id=?", [id.as_str()])
        .unwrap();
    service.reconcile().await.unwrap();
    let (owned, proof): (i64, String) = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT ownership_active,cleanup_proof_json FROM attempts WHERE id='att_orphan'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(owned, 0);
    assert!(proof.contains("never_spawned"), "{proof}");
    assert_eq!(attempts(&home, &id).len(), 2);
}

/// Admits one automatic `codex-user` execution without starting its supervisor.
async fn codex_admit(home: &Path, request_id: &str) -> AgentId {
    let mut request: ProviderStartRequest = serde_json::from_value(serde_json::json!({
        "provider":"codex-user","model":"fixture","profile":"review","explicit_finish":false,
        "task":"fixture:original-task","workdir":home,"request_id":request_id,
        "orchestrator":{"transport":"codex_queue","external_session_id":"codex-session"},
    }))
    .unwrap();
    request.validate().unwrap();
    let admitted = fixture_service(home.to_path_buf())
        .await
        .admit_provider(request)
        .await
        .unwrap();
    serde_json::from_value(admitted["agent_id"].clone()).unwrap()
}

/// A switched native attempt has no inherited time budget. Old admission age
/// cannot end its live engine; cancellation still releases both attempts exactly once.
#[tokio::test]
async fn switched_engine_has_no_execution_lifetime() {
    let (_temp, home) = codex_home(["exhausted-slow", "ok-hold"]);
    let _processes = ServiceProcesses(home.clone());
    let id = codex_admit(&home, "unlimited-switch").await;
    let mut child = supervisor(&home, &id).await;
    let started = std::time::Instant::now();
    loop {
        if count(
            &home,
            "SELECT COUNT(*) FROM attempts WHERE agent_id=? AND number=2 AND state='running'",
            &id,
        ) == 1
        {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(15));
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .execute(
            "UPDATE agents SET created_at=created_at-7776000 WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), child.wait())
            .await
            .is_err()
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Running
    );
    fixture_service(home.clone())
        .await
        .cancel(&id)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(store.get(&id).unwrap().status, Status::Cancelled);
    let attempts = attempts(&home, &id);
    assert_eq!(attempts.len(), 2);
    assert!(attempts.iter().all(|attempt| attempt.3 == 0));
    let proof: String = store
        .conn
        .query_row(
            "SELECT cleanup_proof_json FROM attempts WHERE agent_id=? AND number=2",
            [id.as_str()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(proof.contains("\"confirmed\":true"), "{proof}");
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
            &id
        ),
        1
    );
}

/// Age is not a handoff veto: verified cleanup and history allow the next eligible
/// account after quota exhaustion even when the admitted run is arbitrarily old.
#[tokio::test]
async fn old_execution_can_switch_after_quota_exhaustion() {
    let (_temp, home) = codex_home(["exhausted-hold", "ok"]);
    let aged = home.clone();
    let id = held_codex_run(&home, move |_| {
        agent_run_store::fixture::open(&aged)
            .unwrap()
            .conn
            .execute("UPDATE agents SET created_at=created_at-7776000", [])
            .unwrap();
    })
    .await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    let attempts = attempts(&home, &id);
    assert_eq!(attempts.len(), 2);
    assert!(attempts.iter().all(|attempt| attempt.3 == 0));
}

/// Handoff barrier after B was allocated and planned but before it spawned:
/// a cancel accepted there, a revoked account, a newly refused policy, a
/// swapped provider connection, or a removed binding each
/// stop B from spawning (never-spawned evidence, no process), with the typed
/// outcome and one delivery.
#[tokio::test]
async fn handoff_after_allocation_honours_cancel_and_revocation() {
    for case in ["cancel", "revoke", "policy", "connection", "unbind"] {
        let (_temp, home) = codex_home(["exhausted", "ok"]);
        let id = codex_admit(&home, "handoff-1").await;
        fs::write(home.join("fixture-pause-spawn-2"), "").unwrap();
        let mut child = supervisor(&home, &id).await;
        for _ in 0..400 {
            if home.join("fixture-paused-spawn-2").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            home.join("fixture-paused-spawn-2").exists(),
            "{case}: B paused"
        );
        match case {
            "cancel" => {
                fixture_service(home.clone())
                    .await
                    .cancel(&id)
                    .await
                    .unwrap();
            }
            "revoke" => agent_run_store::fixture::open(&home)
                .unwrap()
                .disable_account(&"acct-cx-b".parse().unwrap())
                .unwrap(),
            // A valid custom gateway under the same provider id must not
            // inherit the frozen native connection's switch.
            "connection" => edit_config(&home, |config| {
                config["providers"]["codex-user"].as_table_mut().unwrap().insert(
                    "connection".into(),
                    toml::from_str::<toml::Value>(
                        "kind = \"custom\"\nendpoint = \"https://gateway.example/v1\"\nprotocol = \"responses\"",
                    )
                    .unwrap(),
                );
            }),
            "unbind" => edit_config(&home, |config| {
                config["providers"]["codex-user"]["bindings"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|binding| binding["label"].as_str() != Some("b"));
            }),
            _ => edit_config(&home, |config| {
                config["providers"]["codex-user"]["models"][0]
                    .as_table_mut()
                    .unwrap()
                    .insert(
                        "restrictions".into(),
                        toml::Value::Array(vec!["filesystem_read_isolation".into()]),
                    );
            }),
        }
        fs::write(home.join("fixture-resume-spawn-2"), "").unwrap();
        tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap();
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        let (process, proof, owned): (Option<String>, String, i64) = agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .query_row(
                "SELECT process_identity,cleanup_proof_json,ownership_active FROM attempts WHERE agent_id=? AND number=2",
                [id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert!(process.is_none(), "{case}: B never spawned");
        assert!(proof.contains("never_spawned"), "{case}: {proof}");
        assert_eq!(owned, 0, "{case}");
        match case {
            "cancel" => assert_eq!(row.status, Status::Cancelled),
            "revoke" => assert!(
                row.failure_text
                    .as_deref()
                    .unwrap_or_default()
                    .contains("account_revoked_at_handoff"),
                "{:?}",
                row.failure_text
            ),
            "unbind" => assert!(
                row.failure_text
                    .as_deref()
                    .unwrap_or_default()
                    .contains("account_unbound_at_handoff"),
                "{:?}",
                row.failure_text
            ),
            _ => assert!(
                row.failure_text
                    .as_deref()
                    .unwrap_or_default()
                    .contains("current_policy_refused"),
                "{case}: {:?}",
                row.failure_text
            ),
        }
        assert_eq!(
            count(
                &home,
                "SELECT COUNT(*) FROM deliveries WHERE agent_id=?",
                &id
            ),
            1,
            "{case}"
        );
        assert_eq!(
            count(
                &home,
                "SELECT COUNT(*) FROM messages WHERE agent_id=? AND role='user'",
                &id
            ),
            1,
            "{case}"
        );
    }
}

/// Mapped and unmapped native rejections retain their typed event and cleanup
/// evidence without creating or changing global quota-latch history.
#[tokio::test]
async fn native_claude_windows_do_not_write_exhaustion_latches() {
    for (task, window, existing) in [
        ("fixture:quota", "five_hour", false),
        ("fixture:quota-opus", "seven_day_opus", false),
        ("fixture:quota", "five_hour", true),
    ] {
        let (_temp, home) = home();
        edit_config(&home, |config| {
            let provider = config["providers"]["glm-user"].as_table_mut().unwrap();
            provider.insert("limits_source".into(), "exec".into());
            let mut collector = toml::map::Map::new();
            collector.insert("command".into(), "/bin/true".into());
            let mut windows = toml::map::Map::new();
            windows.insert("five_hour".into(), "primary".into());
            windows.insert("seven_day".into(), "secondary".into());
            collector.insert("exhaustion_windows".into(), toml::Value::Table(windows));
            provider.insert("collector".into(), toml::Value::Table(collector));
        });
        if existing {
            agent_run_store::fixture::open(&home).unwrap().conn.execute(
                "INSERT INTO quota_exhaustion(account_id,quota_key,source,window_id,observed_at,reset_at) VALUES('acct-work','acct-work::primary','native-quota-exhaustion','five_hour',1,NULL)",
                [],
            ).unwrap();
        }
        let service = fixture_service(home.clone()).await;
        let mut request = request(&home);
        request.task = task.into();
        let revision = agent_run_store::fixture::open(&home)
            .unwrap()
            .quota_capacity_revision()
            .unwrap();
        let admitted = service
            .admit_provider_trusted(request, candidates(revision))
            .await
            .unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &id).await;
        let store = agent_run_store::fixture::open(&home).unwrap();
        let rows: Vec<(String, String, String, f64, Option<f64>)> = store
            .conn
            .prepare("SELECT quota_key,window_id,source,observed_at,reset_at FROM quota_exhaustion")
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        if existing {
            assert_eq!(
                rows,
                vec![(
                    "acct-work::primary".to_owned(),
                    "five_hour".to_owned(),
                    "native-quota-exhaustion".to_owned(),
                    1.0,
                    None,
                )],
                "{task}"
            );
        } else {
            assert!(rows.is_empty(), "{task}: {rows:?}");
        }
        let failure = store.last_event(&id, "native_failure").unwrap().unwrap();
        assert_eq!(failure["class"], "quota_exhausted", "{task}");
        assert_eq!(failure["window"], window, "{task}");
        assert_eq!(failure["account"], "acct-work", "{task}");
        assert_eq!(failure["provider"], "glm-user", "{task}");
        assert_eq!(failure["model"], "fixture", "{task}");
        assert!(failure.get("latched").is_none(), "{task}");
        assert_eq!(
            store.last_event(&id, "process_cleanup").unwrap().unwrap()["confirmed"],
            true,
            "{task}"
        );
        let row = store.get(&id).unwrap();
        assert_eq!(row.status, Status::Failed, "{task}");
        assert_eq!(
            row.failure_kind.as_deref(),
            Some("quota_exhausted"),
            "{task}"
        );
        assert_eq!(attempts(&home, &id).len(), 1, "{task}");
    }
}

/// Reads from `pipe` until `needle` appears (bounded to 20 s); returns all
/// bytes read so far.
fn read_until(pipe: &mut std::process::ChildStdout, needle: &str) -> String {
    use std::io::Read;
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut buffer = String::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut chunk = [0u8; 4096];
    // A blocking pipe read runs on a helper thread so the wait stays bounded.
    // SAFETY: `dup` returns a fresh descriptor of the viewer's live pipe that
    // this File solely owns and closes.
    let mut owned = unsafe { std::fs::File::from_raw_fd(libc::dup(pipe.as_raw_fd())) };
    std::thread::spawn(move || {
        loop {
            match owned.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if sender.send(chunk[..n].to_vec()).is_err() {
                        break;
                    }
                }
            }
        }
    });
    while !buffer.contains(needle) && std::time::Instant::now() < deadline {
        if let Ok(bytes) = receiver.recv_timeout(Duration::from_millis(100)) {
            buffer.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    buffer
}

/// The real `transcript --follow` viewer on a pipe, across an automatic
/// switch: the original task is visible while attempt B is still running
/// (before the producer completes); interrupting the viewer leaves the run
/// going; a second viewer then follows the same logical id to the end and
/// shows B's streamed answer exactly once, whitespace kept and the terminal
/// escape removed.
/// Two runtime threads keep the actual fixture writer socket serving while the
/// viewer's deliberately blocking pipe reader waits for live transcript data.
/// Readiness must arrive within 20 seconds and before the execution terminates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follow_viewer_spans_attempts_and_survives_interrupt() {
    let (_temp, home) = codex_home(["exhausted", "ok-hold"]);
    let id = codex_admit(&home, "viewer-1").await;
    let mut child = supervisor(&home, &id).await;
    let ready_deadline = std::time::Instant::now() + Duration::from_secs(20);
    let root = loop {
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        assert!(
            !row.status.terminal(),
            "fixture ended before readiness: {:?}",
            row.failure_text
        );
        assert!(
            std::time::Instant::now() < ready_deadline,
            "fixture readiness deadline exceeded"
        );
        let root = row.identity.unwrap()["runtime_home"]
            .as_str()
            .map(std::path::PathBuf::from);
        if let Some(root) = root.filter(|root| root.join("fixture-held").exists()) {
            break root;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let viewer = |home: &Path| {
        isolated_sync_command(env!("CARGO_BIN_EXE_agent-run"))
            .arg("--home")
            .arg(home)
            .args(["transcript", id.as_str(), "--follow", "--format", "text"])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap()
    };
    let mut first = viewer(&home);
    let early = read_until(first.stdout.as_mut().unwrap(), "fixture:original-task");
    assert!(early.contains("fixture:original-task"), "{early:?}");
    // SAFETY: SIGINT to the viewer process this test spawned.
    unsafe { libc::kill(first.id() as i32, libc::SIGINT) };
    assert!(
        first.wait().unwrap().code().is_some(),
        "viewer exited on interrupt"
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Running
    );
    let mut second = viewer(&home);
    fs::write(root.join("fixture-release"), "").unwrap();
    let output = read_until(second.stdout.as_mut().unwrap(), "answer on");
    tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    let _ = second.wait();
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Succeeded
    );
    assert_eq!(output.matches("answer on").count(), 1, "{output:?}");
    assert!(
        output.contains("fixture  codex answer on"),
        "whitespace kept: {output:?}"
    );
    assert!(!output.contains('\u{1b}'), "escape sanitized: {output:?}");
    assert_eq!(
        output.matches("fixture:original-task").count(),
        1,
        "{output:?}"
    );
}

/// An owned attempt of a terminal run whose recorded leader is gone (its
/// descendants therefore unverifiable) is never signalled or released:
/// reconciliation records one typed `attempt_cleanup_unresolved` blocker,
/// keeps ownership, and a later pass adds no duplicate.
#[tokio::test]
async fn reconcile_keeps_unprovable_cleanup_owned_with_a_typed_blocker() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let id = completed_parent(&home, &service, "unresolved-parent").await;
    // A real pid that has exited and been reaped: provably not our leader.
    let mut gone = isolated_sync_command("/usr/bin/true").spawn().unwrap();
    let pid = gone.id() as i32;
    gone.wait().unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,selected_account_id,phase,process_identity,process_birth_time,ownership_active) \
             VALUES('att_unproven',?,2,'running','{}',0,'acct-work','spawning','not-this-process',1.0,1)",
            [id.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='lost',process_group_id=? WHERE id=?",
            rusqlite::params![pid, id.as_str()],
        )
        .unwrap();
    service.reconcile().await.unwrap();
    service.reconcile().await.unwrap();
    let store = agent_run_store::fixture::open(&home).unwrap();
    let owned: i64 = store
        .conn
        .query_row(
            "SELECT ownership_active FROM attempts WHERE id='att_unproven'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(owned, 1, "unprovable cleanup is never released");
    let reasons: Vec<String> = store
        .conn
        .prepare("SELECT json_extract(data_json,'$.reason') FROM events WHERE attempt_id='att_unproven' AND kind='attempt_cleanup_unresolved'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        reasons,
        vec!["leader_gone_descendants_unverifiable".to_owned()]
    );
}

/// A failed supervisor cannot release unproven cleanup or switch accounts.
/// Recovery may release it only after freshly verifying the durable member
/// snapshot; the logical run remains lost and no second attempt is created.
#[tokio::test]
async fn cleanup_error_stays_owned_until_recovery_proves_members_gone() {
    let (_temp, home) = codex_home(["exhausted", "ok"]);
    fs::write(home.join("fixture-cleanup-error-1"), "").unwrap();
    let id = codex_admit(&home, "cleanup-error").await;
    let mut child = supervisor(&home, &id).await;
    let exit = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(
        !exit.success(),
        "the supervisor reports the unproven cleanup"
    );
    let before = attempts(&home, &id);
    assert_eq!(before.len(), 1);
    assert_eq!(
        before[0].3, 1,
        "the failed supervisor must retain ownership"
    );
    let service = fixture_service(home.clone()).await;
    service.reconcile().await.unwrap();
    service.reconcile().await.unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Lost, "{:?}", row.failure_text);
    let supervisor_log: String = fs::read_dir(home.join("logs"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name().is_some_and(|name| {
                let name = name.to_string_lossy();
                name.starts_with("supervisor.") && name.ends_with(".log")
            })
        })
        .map(|path| fs::read_to_string(path).unwrap())
        .collect();
    assert!(supervisor_log.contains("class=RuntimeError"));
    let attempts = attempts(&home, &id);
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(
        attempts[0].3, 0,
        "freshly verified recovery releases ownership"
    );
    let proof: String = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT cleanup_proof_json FROM attempts WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    let proof: serde_json::Value = serde_json::from_str(&proof).unwrap();
    assert_eq!(proof["confirmed"], true);
    assert_eq!(proof["reconciled"], true);
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='process_cleanup_unavailable'",
            &id
        ),
        1,
        "cleanup observation failure is durable and safe to diagnose"
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='attempt_cleanup_reconciled'",
            &id
        ),
        1
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='account_switched'",
            &id
        ),
        0
    );
}

/// Local legacy quota samples and latches do not supply quota to schema-2 Run.
/// When Quota is unavailable, the guide carries no standing and admission
/// preserves unknown.
#[tokio::test]
async fn legacy_quota_samples_do_not_drive_new_admission() {
    let (_temp, home) = home_with("", &[]);
    let at = agent_run::domain::now();
    let store = agent_run_store::fixture::open(&home).unwrap();
    store.conn.execute(
        "INSERT INTO capacity_samples(runtime,lane,window,target,source,remaining_percent,reset_at,observed_at,valid_until,payload_json,account_id,quota_key) VALUES('glm-user','primary','five_hour','acct-work','anthropic-usage',0.0,?1,?2,?3,'{\"models\":[\"fixture\"]}','acct-work','acct-work::primary')",
        rusqlite::params![at + 3600.0, at, at + 900.0],
    ).unwrap();
    store.conn.execute(
        "INSERT INTO quota_exhaustion(account_id,quota_key,source,window_id,observed_at,reset_at) VALUES('acct-work','acct-work::primary','anthropic-usage','five_hour',?1,?2)",
        rusqlite::params![at, at + 3600.0],
    ).unwrap();
    let latches: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM quota_exhaustion", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(latches, 1);
    let service = fixture_service(home.clone()).await;
    let guide = service
        .delegation_guide_filtered(
            serde_json::from_value(serde_json::json!({"provider":"glm-user"})).unwrap(),
        )
        .await
        .unwrap();
    let guide = guide.as_str().unwrap();
    assert!(guide.contains("provider glm-user"), "{guide}");
    assert!(!guide.contains("quota unknown"), "{guide}");
    assert!(!guide.contains("evidence"), "{guide}");
    assert!(!guide.contains("resets in"), "{guide}");
    let mut request = request(&home);
    request.account = None;
    request.request_id = Some("legacy-membership-unknown".into());
    let admitted = service.admit_provider(request).await.unwrap();
    let attempt = admitted["attempt_id"].as_str().unwrap();
    let keys: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM attempt_quota_keys WHERE attempt_id=?",
            [attempt],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(keys, 0);
}

/// Every Claude/GLM launch names the shared store even before anything was
/// ever published: the supervisor creates the empty trusted store before the
/// child exists, and runs the native binary directly with no launch wrapper, so
/// the fixture child's own writes are governed by its native permissions only.
/// With the store then present, a second independent start prepares its
/// still-absent fresh home and a resume prepares its retained one.
#[tokio::test]
async fn private_launch_creates_the_store_before_the_first_publication() {
    let (_temp, home) = home();
    let store_root = home.join("shared-assets/v1");
    assert!(
        !home.join("shared-assets").exists(),
        "nothing is shared before the first launch"
    );
    let service = fixture_service(home.clone()).await;
    let first = request(&home);
    let admitted = service
        .admit_provider_trusted(first, candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Succeeded
    );
    assert!(
        store_root.is_dir(),
        "the launch creates the trusted store before its child"
    );

    // A second independent start with the store present: its fresh home is
    // absent until sealed and prepares instead of failing native recovery.
    let second = request_for(&home, "glm-user", "provider-2", Some("work"));
    let admitted = service
        .admit_provider_trusted(second, candidates(committed(&home)))
        .await
        .unwrap();
    let second_id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &second_id).await;
    let second_row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&second_id)
        .unwrap();
    assert_eq!(second_row.status, Status::Succeeded);

    // A resume prepares the retained home it shares with its parent.
    let orchestrator: agent_run::domain::OrchestratorRef = serde_json::from_value(
        serde_json::json!({"transport":"codex_queue","external_session_id":"test-session"}),
    )
    .unwrap();
    let resumed = service
        .admit_provider_resume(
            &second_row,
            "fixture:answer".into(),
            Some("resume-1".into()),
            None,
            Some(orchestrator),
        )
        .await
        .unwrap();
    let resumed_id: AgentId = serde_json::from_value(resumed["agent_id"].clone()).unwrap();
    run_to_end(&home, &resumed_id).await;
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&resumed_id)
            .unwrap()
            .status,
        Status::Succeeded
    );
}

/// A real v2 launch, with or without an explicit finish, refuses an unavailable
/// owner channel before spawn: Bridge would have no way to the worker.
#[tokio::test]
async fn provider_owner_eligibility_is_applied_before_native_spawn() {
    for codex in [true, false] {
        for explicit in [false, true] {
            let (_temp, home) = if codex {
                codex_home_with(&["ok"])
            } else {
                home()
            };
            let path = home.join("config.toml");
            let mut config = agent_run_config::provider_config::ProviderConfig::load(&home)
                .unwrap()
                .0;
            let harness = if codex {
                agent_run_domain::HarnessId::Codex
            } else {
                agent_run_domain::HarnessId::ClaudeCode
            };
            config.harnesses.get_mut(&harness).unwrap().environment = Some("owner-fixture".into());
            let mut environment = agent_run_config::config::Environment::default();
            environment.variables.insert(
                "BRIDGE_NATIVE_OWNER_CHANNEL".into(),
                home.join("absent-owner.sock")
                    .to_string_lossy()
                    .into_owned(),
            );
            environment.variables.insert(
                "BRIDGE_NATIVE_OWNER_DIRECTORY".into(),
                home.join("owner-control").to_string_lossy().into_owned(),
            );
            config
                .environments
                .insert("owner-fixture".into(), environment);
            // Written back without the `delivery` key the loader filled in, which
            // only a configuration with a Pull generation may spell out.
            *config.memory_brief = agent_run_config::provider_config::MemoryBrief {
                enabled: false,
                ..Default::default()
            };
            fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
            let service = fixture_service(home.clone()).await;
            let mut input = if codex {
                request_for(&home, "codex-user", "owner-eligibility", Some("a"))
            } else {
                request(&home)
            };
            input.explicit_finish = explicit;
            let admitted = service.admit_provider(input).await.unwrap();
            let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
            let mut child = supervisor(&home, &id).await;
            tokio::time::timeout(Duration::from_secs(20), child.wait())
                .await
                .unwrap()
                .unwrap();
            let store = agent_run_store::fixture::open(&home).unwrap();
            let row = store.get(&id).unwrap();
            let spawned:i64=store.conn.query_row("SELECT count(*) FROM attempts WHERE agent_id=? AND process_identity IS NOT NULL",[id.as_str()],|r|r.get(0)).unwrap();
            assert_eq!(row.status, Status::Failed, "{:?}", row.failure_text);
            assert_eq!(
                spawned, 0,
                "invalid owner channel must refuse before native effect"
            );
        }
    }
}

/// A managed Codex home publishes required launch assets, then completes without
/// optional cache publication. Explicit offline compaction still freezes a newly
/// accumulated native cache through the same verified registry mapping; source
/// content, immutable managed skills and the sealed successful answer survive.
#[tokio::test]
async fn managed_codex_home_consolidates_through_its_registry_mapping() {
    let (_temp, home) = codex_home_with(&["ok"]);
    fs::write(home.join("profiles/review.md"),
        "+++\nrevision = \"1\"\nwrite = false\nnetwork = false\nallow_external_read_roots = false\nskills = [\"demo\"]\nmcp = []\nrequired_constraints = []\n+++\nReview safely.\n").unwrap();
    fs::create_dir_all(home.join("skills/demo")).unwrap();
    fs::write(
        home.join("skills/demo/SKILL.md"),
        "# demo\nManaged fixture skill.\n",
    )
    .unwrap();
    let id = codex_run(&home, "managed-1", None).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    let runtime_home = std::path::PathBuf::from(
        row.identity.as_ref().unwrap()["runtime_home"]
            .as_str()
            .unwrap(),
    );
    assert!(
        runtime_home.join("skills/demo").is_symlink(),
        "required launch assets remain shared"
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='native_cache_consolidated'",
            &id
        ),
        0,
        "optional publication must not run before terminal delivery"
    );
    assert_eq!(
        count(
            &home,
            "SELECT COUNT(*) FROM events WHERE agent_id=? AND kind='native_cache_consolidation_deferred'",
            &id
        ),
        1
    );
    let parent = runtime_home.join("plugins/cache/remote/offline-plugin");
    fs::create_dir_all(parent.join("1.0.0")).unwrap();
    fs::write(parent.join("1.0.0/plugin.toml"), "name = \"offline\"\n").unwrap();
    fs::write(
        parent.join(".codex-remote-plugin-install.json"),
        "{\"schema_version\":1,\"remote_plugin_id\":\"offline-plugin\"}\n",
    )
    .unwrap();
    test_broker::stop_broker(&home).await;
    let result = agent_run::storage_admin::compact(&home, true).expect("offline consolidation");
    let native = result["native"].as_array().unwrap();
    assert!(
        native
            .iter()
            .any(|item| item["consolidated"]["frozen"].as_u64().unwrap_or(0) >= 1),
        "{result}"
    );
    assert!(
        parent.is_symlink(),
        "offline compaction keeps native cache sharing"
    );
    assert_eq!(
        fs::read_to_string(parent.join("1.0.0/plugin.toml")).unwrap(),
        "name = \"offline\"\n"
    );
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .answer_sha256,
        row.answer_sha256
    );
}

/// The real supervisor qualifies a managed Claude fixture after discovering
/// additional Pool tools and computing their exact native deny complement.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn managed_claude_supervisor_qualifies_with_catalog_complement() {
    use agent_run_config::{
        config::{Environment, Hook},
        provider_config::{ManagedAttemptBinding, ManagedAttemptTransport},
    };
    use agent_run_domain::{HarnessId, attempt_binding::Route};
    use std::{
        collections::{BTreeMap, BTreeSet},
        os::unix::fs::{MetadataExt, PermissionsExt},
    };
    let base = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let (_temp, home) = home_in(&base, "", &[]);
    // Owner endpoints are bound at `<owner>/<32 hex>/v2.sock` (and the
    // discovery probe's `o.sock`); keep the fixture names short so a long
    // private TMPDIR still fits the 108-byte Unix socket path limit.
    let ipc = tempfile::Builder::new()
        .prefix("p3")
        .tempdir_in(base)
        .unwrap();
    fs::set_permissions(ipc.path(), fs::Permissions::from_mode(0o700)).unwrap();
    // Bridge registers the managed session, or the launch would be refused.
    let (channel, _received) = scripted_bridge(ipc.path(), true);
    let owner = ipc.path().join("o");
    fs::create_dir(&owner).unwrap();
    fs::set_permissions(&owner, fs::Permissions::from_mode(0o700)).unwrap();
    let frontend = home.join("pool-frontend");
    fs::copy(env!("CARGO_BIN_EXE_agent-run-fixture"), &frontend).unwrap();
    fs::set_permissions(&frontend, fs::Permissions::from_mode(0o700)).unwrap();
    let frontend_sha = agent_run_platform::fs::sha256(&fs::read(&frontend).unwrap());
    let hook = std::fs::canonicalize("/usr/bin/true").unwrap();
    let hook_sha = agent_run_platform::fs::sha256(&fs::read(&hook).unwrap());
    let bridge = std::fs::canonicalize("/usr/bin/false").unwrap();
    let bridge_sha = agent_run_platform::fs::sha256(&fs::read(&bridge).unwrap());
    let reader = ipc.path().join("reader");
    fs::write(&reader, "synthetic-reader\n").unwrap();
    fs::set_permissions(&reader, fs::Permissions::from_mode(0o600)).unwrap();
    let sid =
        agent_run_store::store_identity::read(&agent_run_store::fixture::open(&home).unwrap().conn)
            .unwrap();
    // SAFETY: geteuid is read-only.
    let uid = unsafe { libc::geteuid() };
    let route = |store: &str, id: &str| Route {
        component_store_id: store.into(),
        route_id: id.into(),
        worker_uid: uid,
    };
    let mut config = agent_run_config::provider_config::ProviderConfig::load(&home)
        .unwrap()
        .0;
    let harness = config.harnesses.get_mut(&HarnessId::ClaudeCode).unwrap();
    harness.hooks = vec![Hook {
        event: "PreToolUse".into(),
        command: vec![hook.to_string_lossy().into_owned()],
        matcher: Some("mcp__pool__.*".into()),
    }];
    harness.environment = Some("owner-fixture".into());
    let mut environment = Environment::default();
    environment.variables.insert(
        "BRIDGE_NATIVE_OWNER_CHANNEL".into(),
        channel.to_string_lossy().into_owned(),
    );
    environment.variables.insert(
        "BRIDGE_NATIVE_OWNER_DIRECTORY".into(),
        owner.to_string_lossy().into_owned(),
    );
    config
        .environments
        .insert("owner-fixture".into(), environment);
    config.mcp.insert("pool".into(),serde_json::from_value(serde_json::json!({"transport":"stdio","command":frontend,"args":["mcp","--config",home.join("pool.toml")],"env_from":[],"approval_mode":"approve","allowed_tools":["pool_get"]})).unwrap());
    config.managed_attempt_binding = Some(Box::new(ManagedAttemptBinding {
        enabled: true,
        role_name: "review".into(),
        pool_server: "pool".into(),
        pool_executable_sha256: frontend_sha.clone(),
        bridge_hook_sha256: hook_sha,
        host_id: "host".into(),
        pool_resident_executable: Some(frontend.clone()),
        pool_resident_sha256: Some(frontend_sha),
        transport: Some(ManagedAttemptTransport {
            run_route: route(&sid.to_string(), "run"),
            pool_route: route("00000000-0000-4000-8000-000000000031", "pool"),
            bridge_route: route("00000000-0000-4000-8000-000000000032", "bridge"),
            producer: "pool".into(),
            pool_socket: ipc.path().join("pool.sock"),
            bridge_socket: channel,
            bridge_executable: bridge,
            bridge_executable_sha256: bridge_sha,
            bridge_reader_credential_file: reader,
            bridge_reader_credential_sha256: agent_run_platform::fs::sha256(b"synthetic-reader"),
        }),
        codex_code_mode_host_sha256: None,
        bridge_receipt_readers: vec![],
        bridge_custody_readers: vec![],
    }));
    fs::write(home.join("profiles/review.md"),"+++\nrevision='1'\nwrite=false\nnetwork=false\nallow_external_read_roots=false\nskills=[]\nmcp=['pool']\nrequired_constraints=[]\n+++\nManaged fixture.\n").unwrap();
    // Written back without the `delivery` key the loader filled in.
    *config.memory_brief = agent_run_config::provider_config::MemoryBrief::default();
    fs::write(home.join("config.toml"), toml::to_string(&config).unwrap()).unwrap();
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let mut request = request(&home);
    request.explicit_finish = true;
    request.task = "fixture:worker-finish".into();
    request.orchestrator = None;
    request.request_id = None;
    let mut spec = serde_json::to_value(request).unwrap();
    spec.as_object_mut().unwrap().remove("request_id");
    let params = serde_json::json!({"version":1,"expected_store_id":sid,"pool_store_id":"00000000-0000-4000-8000-000000000031","pool_id":"pool","request_id":"p3-managed-claude","mode":"start","jobs":[{"member_id":"member","selector":{"version":1,"role_name":"review"},"spec":spec}],"preconditions":[]});
    let request_file = ipc.path().join("request.json");
    let output_file = ipc.path().join("reply.json");
    fs::write(
        &request_file,
        serde_json::to_vec(
            &serde_json::json!({"id":"start","method":"_managed_start_batch_v1","params":params}),
        )
        .unwrap(),
    )
    .unwrap();
    // The loaded executable must predate the client process, including ctime.
    let metadata = fs::metadata(&frontend).unwrap();
    let newest = metadata.mtime().max(metadata.ctime());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    // Kernel birth timestamps use a boot-time origin with coarser rounding
    // than the wall clock; leave a full two-second margin after copy/ctime.
    if now <= newest + 2 {
        tokio::time::sleep(Duration::from_secs((newest + 3 - now) as u64)).await;
    }
    async fn resident_call(
        executable: &Path,
        home: &Path,
        request: &Path,
        output: &Path,
    ) -> serde_json::Value {
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            isolated_command(executable)
                .env_clear()
                .env("RUN_P3_FIXTURE", "1")
                .args(["p3-client", "--socket"])
                .arg(home.join("attempt.sock"))
                .arg("--request-file")
                .arg(request)
                .arg("--output-file")
                .arg(output)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            result.status.success(),
            "synthetic resident failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        serde_json::from_slice(&fs::read(output).unwrap()).unwrap()
    }
    let response = resident_call(&frontend, &home, &request_file, &output_file).await;
    assert_eq!(response["result"]["state"], "admitted", "{response}");
    let admitted = response["result"].clone();
    let id: AgentId = serde_json::from_value(admitted["jobs"][0]["execution_id"].clone()).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap();
        if row.status.terminal() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "managed Claude fixture did not finish"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let store = agent_run_store::fixture::open(&home).unwrap();
    let row = store.get(&id).unwrap();
    assert_eq!(
        row.status,
        Status::Succeeded,
        "{:?}: {:?}",
        row.failure_kind,
        row.failure_text
    );
    let (config_digest,inventory_digest):(String,String) = store.conn.query_row("SELECT q.config_digest,q.inventory_digest FROM attempt_role_qualifications q JOIN attempts t ON t.id=q.attempt_id WHERE t.agent_id=?",[id.as_str()],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(config_digest.len(), 64);
    assert_eq!(
        config_digest,
        fs::read_to_string(home.join("fixture-managed-config-digest.txt")).unwrap()
    );
    assert_eq!(inventory_digest.len(), 64);
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT pool_membership_ever FROM agents WHERE id=?",
                [id.as_str()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT count(*) FROM history_pins WHERE root_agent_id=?",
                [id.as_str()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT count(*) FROM attempt_launches WHERE execution_id=?",
                [id.as_str()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    let allowed = BTreeMap::from([("pool".into(), BTreeSet::from(["pool_get".into()]))]);
    let catalogs = BTreeMap::from([(
        "pool".into(),
        BTreeSet::from([
            "pool_get".into(),
            "pool_join".into(),
            "pool_start_batch".into(),
            "get_status".into(),
        ]),
    )]);
    let expected =
        agent_run_adapters::managed_role::claude_disallowed_tools(&allowed, &catalogs).unwrap();
    assert_eq!(
        fs::read_to_string(home.join("fixture-managed-denied.txt")).unwrap(),
        expected
    );
    assert!(expected.contains("mcp__pool__pool_start_batch"));
    drop(store);
    let replay = resident_call(&frontend, &home, &request_file, &output_file).await;
    assert_eq!(replay["result"], admitted);
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM agents", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM attempt_launches", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    drop(store);
    broker.kill().await.unwrap();
}

/// The real resident broker admits a managed Claude member through the P3
/// resident wire and runs it to its explicit finish. An in-place upgrade then
/// replaces the Bridge PreToolUse hook and the Bridge daemon executables and
/// re-pins both digests in the current configuration. `agent-run resume`
/// through the same broker must launch the resumed execution against the
/// current builds: its frozen identity keeps the admission pins, and the
/// launch plan, role selection and owner transport verify the replaced ones.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn managed_resume_after_bridge_upgrade_verifies_current_component_builds() {
    use agent_run_config::{
        config::{Environment, Hook},
        provider_config::{ManagedAttemptBinding, ManagedAttemptTransport},
    };
    use agent_run_domain::{HarnessId, attempt_binding::Route};
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let base = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let (_temp, home) = home_in(&base, "", &[]);
    let ipc = tempfile::Builder::new()
        .prefix("p3")
        .tempdir_in(base)
        .unwrap();
    fs::set_permissions(ipc.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let dir = ipc.path().canonicalize().unwrap();
    // Bridge registers the managed session, or the launch would be refused.
    let (channel, _received) = scripted_bridge(&dir, true);
    let owner = dir.join("o");
    fs::create_dir(&owner).unwrap();
    fs::set_permissions(&owner, fs::Permissions::from_mode(0o700)).unwrap();
    // A real upgrade installs a new inode at the same path.
    let install = |path: &Path, bytes: &[u8]| {
        let staged = path.with_extension("new");
        fs::write(&staged, bytes).unwrap();
        fs::set_permissions(&staged, fs::Permissions::from_mode(0o700)).unwrap();
        fs::rename(staged, path).unwrap();
        agent_run_platform::fs::sha256(bytes)
    };
    let build = |source: &str, tag: &[u8]| {
        let mut bytes = fs::read(source).unwrap();
        bytes.extend_from_slice(tag);
        bytes
    };
    let frontend = home.join("pool-frontend");
    fs::copy(env!("CARGO_BIN_EXE_agent-run-fixture"), &frontend).unwrap();
    fs::set_permissions(&frontend, fs::Permissions::from_mode(0o700)).unwrap();
    let frontend_sha = agent_run_platform::fs::sha256(&fs::read(&frontend).unwrap());
    let hook = dir.join("bridge-hook");
    let hook_a = install(&hook, &build("/usr/bin/true", b""));
    let bridge = dir.join("bridge-native-daemon");
    let bridge_a = install(&bridge, &build("/usr/bin/false", b""));
    let reader = dir.join("reader");
    fs::write(&reader, "synthetic-reader\n").unwrap();
    fs::set_permissions(&reader, fs::Permissions::from_mode(0o600)).unwrap();
    let sid =
        agent_run_store::store_identity::read(&agent_run_store::fixture::open(&home).unwrap().conn)
            .unwrap();
    // SAFETY: geteuid is read-only.
    let uid = unsafe { libc::geteuid() };
    let route = |store: &str, id: &str| Route {
        component_store_id: store.into(),
        route_id: id.into(),
        worker_uid: uid,
    };
    let mut config = agent_run_config::provider_config::ProviderConfig::load(&home)
        .unwrap()
        .0;
    let harness = config.harnesses.get_mut(&HarnessId::ClaudeCode).unwrap();
    harness.hooks = vec![Hook {
        event: "PreToolUse".into(),
        command: vec![hook.to_string_lossy().into_owned()],
        matcher: Some("mcp__pool__.*".into()),
    }];
    harness.environment = Some("owner-fixture".into());
    let mut environment = Environment::default();
    environment.variables.insert(
        "BRIDGE_NATIVE_OWNER_CHANNEL".into(),
        channel.to_string_lossy().into_owned(),
    );
    environment.variables.insert(
        "BRIDGE_NATIVE_OWNER_DIRECTORY".into(),
        owner.to_string_lossy().into_owned(),
    );
    config
        .environments
        .insert("owner-fixture".into(), environment);
    config.mcp.insert("pool".into(),serde_json::from_value(serde_json::json!({"transport":"stdio","command":frontend,"args":["mcp","--config",home.join("pool.toml")],"env_from":[],"approval_mode":"approve","allowed_tools":["pool_get"]})).unwrap());
    config.managed_attempt_binding = Some(Box::new(ManagedAttemptBinding {
        enabled: true,
        role_name: "review".into(),
        pool_server: "pool".into(),
        pool_executable_sha256: frontend_sha.clone(),
        bridge_hook_sha256: hook_a.clone(),
        host_id: "host".into(),
        pool_resident_executable: Some(frontend.clone()),
        pool_resident_sha256: Some(frontend_sha),
        transport: Some(ManagedAttemptTransport {
            run_route: route(&sid.to_string(), "run"),
            pool_route: route("00000000-0000-4000-8000-000000000031", "pool"),
            bridge_route: route("00000000-0000-4000-8000-000000000032", "bridge"),
            producer: "pool".into(),
            pool_socket: dir.join("pool.sock"),
            bridge_socket: channel,
            bridge_executable: bridge.clone(),
            bridge_executable_sha256: bridge_a.clone(),
            bridge_reader_credential_file: reader,
            bridge_reader_credential_sha256: agent_run_platform::fs::sha256(b"synthetic-reader"),
        }),
        codex_code_mode_host_sha256: None,
        bridge_receipt_readers: vec![],
        bridge_custody_readers: vec![],
    }));
    fs::write(home.join("profiles/review.md"),"+++\nrevision='1'\nwrite=false\nnetwork=false\nallow_external_read_roots=false\nskills=[]\nmcp=['pool']\nrequired_constraints=[]\n+++\nManaged fixture.\n").unwrap();
    // Written back without the `delivery` key the loader filled in.
    *config.memory_brief = agent_run_config::provider_config::MemoryBrief::default();
    fs::write(home.join("config.toml"), toml::to_string(&config).unwrap()).unwrap();
    let mut broker = resident_broker(&home);
    broker_ready(&home, &mut broker).await;
    let mut request = request(&home);
    request.explicit_finish = true;
    request.task = "fixture:worker-finish".into();
    request.orchestrator = None;
    request.request_id = None;
    let mut spec = serde_json::to_value(request).unwrap();
    spec.as_object_mut().unwrap().remove("request_id");
    let params = serde_json::json!({"version":1,"expected_store_id":sid,"pool_store_id":"00000000-0000-4000-8000-000000000031","pool_id":"pool","request_id":"p3-managed-upgrade","mode":"start","jobs":[{"member_id":"member","selector":{"version":1,"role_name":"review"},"spec":spec}],"preconditions":[]});
    let request_file = dir.join("request.json");
    let output_file = dir.join("reply.json");
    fs::write(
        &request_file,
        serde_json::to_vec(
            &serde_json::json!({"id":"start","method":"_managed_start_batch_v1","params":params}),
        )
        .unwrap(),
    )
    .unwrap();
    // The loaded executable must predate the client process, including ctime.
    let metadata = fs::metadata(&frontend).unwrap();
    let newest = metadata.mtime().max(metadata.ctime());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    if now <= newest + 2 {
        tokio::time::sleep(Duration::from_secs((newest + 3 - now) as u64)).await;
    }
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        isolated_command(&frontend)
            .env_clear()
            .env("RUN_P3_FIXTURE", "1")
            .args(["p3-client", "--socket"])
            .arg(home.join("attempt.sock"))
            .arg("--request-file")
            .arg(&request_file)
            .arg("--output-file")
            .arg(&output_file)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        result.status.success(),
        "synthetic resident failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let response: serde_json::Value =
        serde_json::from_slice(&fs::read(&output_file).unwrap()).unwrap();
    assert_eq!(response["result"]["state"], "admitted", "{response}");
    let id: AgentId =
        serde_json::from_value(response["result"]["jobs"][0]["execution_id"].clone()).unwrap();
    let terminal = async |id: &AgentId| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let row = agent_run_store::fixture::open(&home)
                .unwrap()
                .get(id)
                .unwrap();
            if row.status.terminal() {
                return row;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "managed Claude fixture did not finish"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let parent = terminal(&id).await;
    assert_eq!(
        parent.status,
        Status::Succeeded,
        "{:?}: {:?}",
        parent.failure_kind,
        parent.failure_text
    );
    // In-place upgrade of every Bridge executable Run pins; the current
    // configuration follows, the frozen identity does not.
    let hook_b = install(&hook, &build("/usr/bin/true", b"\nbridge-hook-B\n"));
    let bridge_b = install(&bridge, &build("/usr/bin/false", b"\nbridge-daemon-B\n"));
    assert_ne!(hook_a, hook_b);
    assert_ne!(bridge_a, bridge_b);
    let settings = config.managed_attempt_binding.as_mut().unwrap();
    settings.bridge_hook_sha256 = hook_b.clone();
    settings
        .transport
        .as_mut()
        .unwrap()
        .bridge_executable_sha256 = bridge_b.clone();
    fs::write(home.join("config.toml"), toml::to_string(&config).unwrap()).unwrap();
    let resumed = tokio::time::timeout(
        Duration::from_secs(30),
        isolated_command(env!("CARGO_BIN_EXE_agent-run"))
            .arg("--home")
            .arg(&home)
            .args(["resume", id.as_str(), "--task", "fixture:worker-finish"])
            .args(["--request-id", "resume-after-upgrade"])
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        resumed.status.success(),
        "resume refused: {} {}",
        String::from_utf8_lossy(&resumed.stdout),
        String::from_utf8_lossy(&resumed.stderr)
    );
    let admitted: serde_json::Value = serde_json::from_slice(&resumed.stdout).unwrap();
    assert_eq!(admitted["created"], true, "{admitted}");
    // The public identity is the lineage; its new execution is the child.
    assert_eq!(admitted["agent_id"], id.as_str());
    let child_id: AgentId = agent_run_store::fixture::open(&home)
        .unwrap()
        .conn
        .query_row(
            "SELECT id FROM agents WHERE parent_agent_id=?",
            [id.as_str()],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
        .parse()
        .unwrap();
    let child = terminal(&child_id).await;
    assert_eq!(
        child.status,
        Status::Succeeded,
        "{:?}: {:?}",
        child.failure_kind,
        child.failure_text
    );
    assert_eq!((&child.root_agent_id, child.sequence), (&id, 2));
    // Role semantics and the admission snapshot stay frozen in the identity.
    let frozen = &child.identity.as_ref().unwrap()["provider_config"]["managed_attempt_binding"];
    assert_eq!(frozen["bridge_hook_sha256"], hook_a.as_str());
    assert_eq!(
        frozen["transport"]["bridge_executable_sha256"],
        bridge_a.as_str()
    );
    let store = agent_run_store::fixture::open(&home).unwrap();
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT count(*) FROM attempt_role_qualifications q JOIN attempts t ON t.id=q.attempt_id WHERE t.agent_id=?",
                [child_id.as_str()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    drop(store);
    broker.kill().await.unwrap();
}

/// A managed Claude home relocates into the shared store and launches its
/// sealed native executable directly. Offline compaction must still consolidate
/// it.
#[tokio::test]
async fn managed_claude_home_launches_the_native_binary_directly() {
    let (_temp, home) = home();
    let profile = home.join("profiles/review.md");
    fs::write(
        &profile,
        fs::read_to_string(&profile)
            .unwrap()
            .replace("skills = []", "skills = [\"demo\"]"),
    )
    .unwrap();
    fs::create_dir_all(home.join("skills/demo")).unwrap();
    fs::write(
        home.join("skills/demo/SKILL.md"),
        "# demo\nManaged skill.\n",
    )
    .unwrap();
    let service = fixture_service(home.clone()).await;
    let admitted = service
        .admit_provider_trusted(request(&home), candidates(committed(&home)))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    run_to_end(&home, &id).await;
    assert_eq!(
        agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&id)
            .unwrap()
            .status,
        Status::Succeeded
    );
    drop(service);
    test_broker::stop_broker(&home).await;
    let mut command = isolated_command(env!("CARGO_BIN_EXE_agent-run"));
    command
        .arg("--home")
        .arg(&home)
        .args(["storage", "compact", "--apply"])
        .env("HOME", &home)
        .env("FAKE_TOKEN", "synthetic-token")
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(20), command.output())
        .await
        .unwrap()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let native = result["native"].as_array().unwrap();
    assert_eq!(native.len(), 1, "{result}");
    assert!(native[0]["consolidated"].is_object(), "{result}");
}

/// Repeated offline compaction reaches a home that is already shared: after
/// a managed-role Codex run committed its layout, a remote plugin parent the
/// home accumulated later is frozen by `storage compact --apply` through the
/// validated store root, and the committed home is not relocated again.
#[tokio::test]
async fn repeat_compact_consolidates_caches_of_an_already_shared_home() {
    let (_temp, home) = codex_home_with(&["ok"]);
    fs::write(home.join("profiles/review.md"),
        "+++\nrevision = \"1\"\nwrite = false\nnetwork = false\nallow_external_read_roots = false\nskills = [\"demo\"]\nmcp = []\nrequired_constraints = []\n+++\nReview safely.\n").unwrap();
    fs::create_dir_all(home.join("skills/demo")).unwrap();
    fs::write(
        home.join("skills/demo/SKILL.md"),
        "# demo\nManaged fixture skill.\n",
    )
    .unwrap();
    let id = codex_run(&home, "repeat-1", None).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
    let runtime_home = std::path::PathBuf::from(
        row.identity.as_ref().unwrap()["runtime_home"]
            .as_str()
            .unwrap(),
    );
    assert!(
        runtime_home.join("skills/demo").is_symlink(),
        "the layout committed"
    );
    // A remote plugin parent the shared home accumulated after its run.
    let parent = runtime_home.join("plugins/cache/remote/late-plugin");
    fs::create_dir_all(parent.join("1.0.0")).unwrap();
    fs::write(parent.join("1.0.0/plugin.toml"), "name = \"late\"\n").unwrap();
    fs::write(
        parent.join(".codex-remote-plugin-install.json"),
        "{\"schema_version\":1,\"remote_plugin_id\":\"late-plugin\"}\n",
    )
    .unwrap();

    test_broker::stop_broker(&home).await;
    let result = agent_run::storage_admin::compact(&home, true).expect("apply");
    let canonical = runtime_home.canonicalize().unwrap();
    let native = result["native"].as_array().expect("native");
    let item = native
        .iter()
        .find(|item| item["runtime_home"] == canonical.to_string_lossy().as_ref())
        .unwrap_or_else(|| panic!("the shared home reaches native work: {result}"));
    assert!(
        item["consolidated"]["frozen"].as_u64().unwrap_or(0) >= 1,
        "the late parent froze: {item}"
    );
    assert!(parent.is_symlink(), "the late parent is shared now");
    assert!(
        result["relocations"]
            .as_array()
            .expect("relocations")
            .is_empty(),
        "a committed home never relocates again: {result}"
    );
}

/// Provider inputs reject every retired lifetime parameter;
/// current admitted requests have no replacement budget, deadline or margin.
#[tokio::test]
async fn provider_input_has_no_execution_lifetime() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    for value in [serde_json::json!(600), serde_json::json!(null)] {
        let mut raw = serde_json::to_value(request(&home)).unwrap();
        raw["timeout_seconds"] = value;
        assert!(serde_json::from_value::<ProviderStartRequest>(raw).is_err());
    }
    assert_eq!(rows(&home), (0, 0));
    let admitted = service.admit_provider(request(&home)).await.unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    assert!(
        serde_json::to_value(row.request)
            .unwrap()
            .get("timeout_seconds")
            .is_none()
    );
    assert!(
        row.identity.unwrap()["provider_request"]
            .get("timeout_seconds")
            .is_none()
    );
}

/// Frozen history verifies original request/config digests before discarding
/// retired clocks in memory. Even a tampered discarded field must fail integrity.
#[tokio::test]
async fn historical_provider_identity_verifies_retired_policy_before_projection() {
    let (_temp, home) = home();
    let admitted = fixture_service(home.clone())
        .await
        .admit_provider(request(&home))
        .await
        .unwrap();
    let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
    let mut row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&id)
        .unwrap();
    let mut original = row.identity.take().unwrap();
    original["provider_request"]["timeout_seconds"] = serde_json::json!(120.0);
    original["replay_request_sha256"] = serde_json::json!(agent_run_domain::canonical::sha256_hex(
        &original["provider_request"],
        true
    ));
    original["provider_config"]["core"] = serde_json::json!({
        "max_active_agents": 6, "default_timeout_seconds": 480.0,
        "timeout_multiplier": 2.5, "warning_fraction": 0.9, "stalled_after_seconds": 900.0,
    });
    original["provider_config_snapshot"] =
        agent_run_config::provider_config::ProviderConfig::snapshot_document(
            &original["provider_config"],
        )
        .unwrap();
    row.identity = Some(original.clone());
    let projected = agent_run::service::ProviderLaunchIdentity::read(&row).unwrap();
    assert_eq!(
        serde_json::to_value(projected.provider_config.core).unwrap(),
        serde_json::json!({"max_active_agents":6})
    );
    assert!(
        serde_json::to_value(projected.provider_request)
            .unwrap()
            .get("timeout_seconds")
            .is_none()
    );
    assert_eq!(row.identity.as_ref().unwrap(), &original);
    row.identity.as_mut().unwrap()["provider_config"]["core"]["default_timeout_seconds"] =
        serde_json::json!(999.0);
    assert!(matches!(
        agent_run::service::ProviderLaunchIdentity::read(&row),
        Err(agent_run::Error::Integrity(_))
    ));
    row.identity = Some(original);
    row.identity.as_mut().unwrap()["provider_request"]["timeout_seconds"] =
        serde_json::json!(121.0);
    assert!(matches!(
        agent_run::service::ProviderLaunchIdentity::read(&row),
        Err(agent_run::Error::Integrity(_))
    ));
}

/// A continuation is a new execution: whatever route an earlier release recorded
/// for its parent, or if it recorded none, it takes the Bridge route, and is
/// refused when Bridge cannot serve it.
#[tokio::test]
async fn resume_of_a_direct_lineage_takes_the_bridge_route_or_is_refused() {
    for recorded in [Some("direct"), Some("direct_no_carrier"), None] {
        let (_temp, home) = home();
        let service = fixture_service(home.clone()).await;
        let parent = completed_parent(&home, &service, "direct-parent").await;
        let store = store_of(&home);
        let route = |id: &AgentId| {
            store
                .conn
                .query_row(
                    "SELECT json_extract(data_json,'$.route') FROM events WHERE agent_id=? AND kind='worker_input_route'",
                    [id.as_str()],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .unwrap()
        };
        let changed = match recorded {
            Some(name) => store.conn.execute(
                "UPDATE events SET data_json=json_object('route',?2) WHERE agent_id=?1 AND kind='worker_input_route'",
                [parent.as_str(), name],
            ),
            None => store.conn.execute(
                "DELETE FROM events WHERE agent_id=? AND kind='worker_input_route'",
                [parent.as_str()],
            ),
        };
        assert_eq!(changed.unwrap(), 1);
        let row = store_of(&home).get(&parent).unwrap();
        let resume = |key: &str| {
            service.admit_provider_resume(
                &row,
                "fixture:answer".into(),
                Some(key.into()),
                None,
                None,
            )
        };

        let original = fs::read_to_string(home.join("config.toml")).unwrap();
        edit_config(&home, |config| {
            config["delivery"]["bridge"]["worker_input"] = "direct".into();
        });
        let error = resume("no-carrier").await.unwrap_err().to_string();
        assert!(
            error.contains("worker_input = \"direct\" was removed"),
            "{recorded:?}: {error}"
        );
        assert_eq!(rows(&home), (1, 1), "{recorded:?}");
        fs::write(home.join("config.toml"), original).unwrap();

        let admitted = resume("carried").await.unwrap();
        let child: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &child).await;
        assert_eq!(route(&child).as_deref(), Some("bridge"), "{recorded:?}");
        // The stored parent value stays readable.
        assert_eq!(route(&parent).as_deref(), recorded);
    }
}

/// Repeated native continuations preserve one stable lineage with no lifetime
/// policy, inherited allowance or independent resume-count gate.
#[tokio::test]
async fn provider_resumes_repeatedly_without_execution_lifetime() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let root = completed_parent(&home, &service, "unlimited-parent").await;
    let mut parent = root.clone();
    for n in 1..=32 {
        let row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&parent)
            .unwrap();
        let request_key = format!("unlimited-child-{n}");
        let admitted = service
            .admit_provider_resume(
                &row,
                "fixture:answer".into(),
                Some(request_key.clone()),
                None,
                None,
            )
            .await
            .unwrap();
        let next: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &next).await;
        let next_row = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(&next)
            .unwrap();
        assert_eq!(next_row.root_agent_id, root);
        assert_eq!(next_row.sequence, n + 1);
        assert_eq!(next_row.status, Status::Succeeded);
        assert!(
            serde_json::to_value(&next_row.request)
                .unwrap()
                .get("timeout_seconds")
                .is_none()
        );
        let retry = service
            .admit_provider_resume(&row, "fixture:answer".into(), Some(request_key), None, None)
            .await
            .unwrap();
        assert_eq!(retry["created"], false);
        assert_eq!(retry["agent_id"], serde_json::json!(next));
        parent = next;
    }
    assert_eq!(rows(&home), (33, 33));
}

/// Attach the actual shared fixture broker, preserving sole-writer admission and authority.
async fn fixture_service(home: std::path::PathBuf) -> Service {
    let broker = test_broker::broker_for(&home).await;
    Service::new(home).with_writer(broker.writer())
}

/// The rendered Pull generation is frozen per lineage, and Run never writes the
/// brief of a new one. A lineage frozen with a Run-delivered brief gets no
/// continuation: the refusal writes nothing, names the run to refer to and
/// leaves its answer and transcript readable.
async fn brief_delivery_is_frozen(home: &Path, harness: &str, provider: &str, account: &str) {
    use std::os::unix::fs::PermissionsExt;
    let script = |name: &str, body: &str| {
        let path = home.join(name);
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path.to_string_lossy().into_owned()
    };
    let memory = script("fake-agent-memory", "echo run >> \"${0%/*}/brief-runs\"");
    let hook = script("bridge-hook", "echo \"ignored a malformed $3 value\" >&2");
    let choose = |generation: i64| {
        edit_config(home, |config| {
            config.as_table_mut().unwrap().insert(
                "memory_brief".into(),
                toml::toml! { binary = (memory.clone()) delivery = "bridge" pull_generation = generation }
                    .into(),
            );
            for name in ["codex", "claude-code"] {
                if let Some(entry) = config["harnesses"].get_mut(name) {
                    let hook = toml::toml! {
                        event = "SessionStart"
                        command = [(hook.clone()), "/run/fixture.sock", name]
                    };
                    entry
                        .as_table_mut()
                        .unwrap()
                        .insert("hooks".into(), toml::Value::Array(vec![hook.into()]));
                }
            }
        });
    };
    let service = fixture_service(home.to_owned()).await;
    let row = |id: &AgentId| {
        agent_run_store::fixture::open(home)
            .unwrap()
            .get(id)
            .unwrap()
    };
    let event = |id: &AgentId| {
        agent_run_store::fixture::open(home)
            .unwrap()
            .last_event(id, "memory_brief_v1")
            .unwrap()
            .unwrap()
    };
    let start = async |request_id: &str| -> AgentId {
        let admitted = service
            .admit_provider(request_for(home, provider, request_id, Some(account)))
            .await
            .unwrap();
        serde_json::from_value(admitted["agent_id"].clone()).unwrap()
    };
    let admit_resume = async |parent: &AgentId, request_id: &str| {
        service
            .admit_provider_resume(
                &row(parent),
                "fixture:answer".into(),
                Some(request_id.into()),
                None,
                None,
            )
            .await
    };
    let resume = async |parent: &AgentId, request_id: &str| -> AgentId {
        let admitted = admit_resume(parent, request_id).await.unwrap();
        serde_json::from_value(admitted["agent_id"].clone()).unwrap()
    };
    let rendered = |id: &AgentId| {
        let runtime = row(id).identity.unwrap()["runtime_home"].clone();
        let file = if harness == "codex" {
            "config.toml"
        } else {
            "settings.json"
        };
        fs::read_to_string(Path::new(runtime.as_str().unwrap()).join(file)).unwrap()
    };
    let delegated = |trigger: &str| {
        serde_json::json!({"version":1,"delivery":"bridge","trigger":trigger,
            "outcome":"delegated","bytes":0,"pull_generation":8})
    };

    choose(8);
    let new = start("new").await;
    run_to_end(home, &new).await;
    assert_eq!(event(&new), delegated("start"));
    assert!(rendered(&new).contains(&format!("{harness} --pull-gen 8")));

    choose(9);
    let child = resume(&new, "new-child").await;
    run_to_end(home, &child).await;
    assert_eq!(event(&child), delegated("resume"));
    assert!(rendered(&child).contains("--pull-gen 8"));

    script("bridge-hook", "echo 'not a JSON object' >&2");
    let refused = resume(&child, "new-refused").await;
    let mut process = supervisor(home, &refused).await;
    tokio::time::timeout(Duration::from_secs(20), process.wait())
        .await
        .unwrap()
        .unwrap();
    let refused = row(&refused);
    assert_eq!(refused.status, Status::Failed);
    let text = refused.failure_text.unwrap_or_default();
    assert!(text.contains("does not support --pull-gen"), "{text}");

    // Release 0.40.0 knows four `[memory_brief]` keys and refuses any other.
    let stored =
        |id: &AgentId| row(id).identity.unwrap()["provider_config"]["memory_brief"].clone();
    for id in [&new, &child] {
        let kept = stored(id);
        let keys: Vec<&str> = kept
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, ["binary", "budget_bytes", "enabled", "timeout_ms"]);
    }

    // With only the keys it does not know, the whole table goes, as it writes it.
    script("bridge-hook", "echo \"ignored a malformed $3 value\" >&2");
    edit_config(home, |config| {
        config.as_table_mut().unwrap().insert(
            "memory_brief".into(),
            toml::toml! { delivery = "bridge" pull_generation = 8 }.into(),
        );
    });
    let plain = start("plain").await;
    run_to_end(home, &plain).await;
    let plain_child = resume(&plain, "plain-child").await;
    run_to_end(home, &plain_child).await;
    for (id, trigger) in [(&plain, "start"), (&plain_child, "resume")] {
        assert_eq!(stored(id), serde_json::Value::Null);
        assert_eq!(event(id), delegated(trigger));
        assert!(rendered(id).contains("--pull-gen 8"));
    }

    // A lineage frozen before Bridge delivered the brief: its identity has no
    // delivery key, which means Run.
    let store = store_of(home);
    let dropped = store
        .conn
        .execute(
            "DELETE FROM events WHERE agent_id=? AND kind='memory_brief_setting'",
            [plain_child.as_str()],
        )
        .unwrap();
    assert_eq!(dropped, 1);
    let state = || {
        store
            .conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM agents)||' '||(SELECT COUNT(*) FROM events)||' '||\
                 (SELECT COUNT(*) FROM commands)||' '||(SELECT COUNT(*) FROM attempts)",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
    };
    let before = state();
    let readable = |id: &AgentId| {
        (
            service.answer(id).unwrap(),
            service.transcript(id, 0, 100).unwrap(),
        )
    };
    let history = readable(&plain_child);
    let error = admit_resume(&plain_child, "run-brief")
        .await
        .unwrap_err()
        .to_string();
    for part in [
        "bridge_required: ".to_owned(),
        "delivery = \"run\"".to_owned(),
        format!("start a new run whose task references agent {plain_child}"),
    ] {
        assert!(error.contains(&part), "{error}");
    }
    assert_eq!(state(), before, "the refusal wrote nothing");
    assert_eq!(readable(&plain_child), history);
    assert!(
        !home.join("brief-runs").exists(),
        "Run never fetched a brief"
    );
}

/// Claude Code start and resume across the delivery switch.
#[tokio::test]
async fn claude_brief_delivery_is_frozen_per_lineage() {
    let (_temp, home) = home();
    brief_delivery_is_frozen(&home, "claude-code", "glm-user", "work").await;
}

/// Codex start and resume across the delivery switch.
#[tokio::test]
async fn codex_brief_delivery_is_frozen_per_lineage() {
    let (_temp, home) = codex_home_with(&["healthy"]);
    brief_delivery_is_frozen(&home, "codex", "codex-user", "a").await;
}

/// Answers only scope retirement, as Agent Bridge would, and records each
/// scope it closed. It runs until the test process ends.
fn retiring_bridge(socket: &Path) -> std::sync::Arc<std::sync::Mutex<Vec<String>>> {
    use bridge_sdk::bridge_protocol::*;
    use std::io::{BufRead as _, Write as _};
    use std::os::unix::{fs::PermissionsExt, net::UnixListener};
    let listener = UnixListener::bind(socket).unwrap();
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600)).unwrap();
    let retired = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let closed = retired.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = std::io::BufReader::new(stream.unwrap());
            let mut line = String::new();
            if stream.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            let request = decode_request(line.trim_end().as_bytes()).unwrap();
            // Anything else gets no answer.
            let Operation::RetireDeliveryScope(params) = &request.operation else {
                continue;
            };
            closed.lock().unwrap().push(params.scope_key.clone());
            let result = OperationResult::RetireDeliveryScope(RetireResult {
                receipt: RetireReceipt {
                    producer: "agent-run".into(),
                    request_id: request.request_id.clone(),
                    scope_key: params.scope_key.clone(),
                    action: params.action,
                    retired_at_ms: 1,
                    disposed: 1,
                    already_terminal: 0,
                    preserved_possible_effect: 0,
                    preserved_unhanded: 0,
                },
                replayed: false,
            });
            let mut bytes = encode_response(&Response::ok(&request.request_id, result)).unwrap();
            bytes.push(b'\n');
            let _ = stream.get_mut().write_all(&bytes);
        }
    });
    retired
}

/// Configures a Bridge deployment that is not running and leaves execution `id`
/// what a broker leaves of an instruction published there: a result that does not
/// say whether it may still arrive. Returns the deployment's socket.
fn held_instruction(home: &Path, id: &AgentId) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let bridge = home.join("bridge");
    agent_run::fs::private_dir(&bridge).unwrap();
    let socket = bridge.join("b.sock");
    let token = bridge.join("publisher");
    fs::write(&token, "synthetic-publisher-only").unwrap();
    fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
    edit_config(home, |config| {
        let deployment = &mut config["delivery"]["bridge"];
        for (key, path) in [
            ("registration_socket", &socket),
            ("core_socket", &socket),
            ("token_file", &token),
        ] {
            deployment[key] = path.to_str().unwrap().into();
        }
    });
    let payload = serde_json::json!({"text":"old instruction","bridge":{
        "event_id": format!("agent-run.input:{id}:1"),
        "scope": format!("agent-run:input:{id}"),
        "kind": "steer",
        "text": "old instruction",
        "delivery": {"accepted": true, "target": {
            "address": "local/claude-code/parent/session",
            "owner": {"registration_socket": socket, "core_socket": socket, "token_file": token,
                      "credential_sha256": "a".repeat(64), "producer": "agent-run"}}}}});
    agent_run_store::fixture::open(home)
        .unwrap()
        .conn
        .execute(
            "INSERT INTO commands(agent_id,kind,payload_json,state,result_json,created_at,completed_at) \
             VALUES(?,'steer',?,'completed','{\"accepted\":null,\"reason\":\"bridge_outcome_unknown\"}',1,2)",
            rusqlite::params![id.as_str(), payload.to_string()],
        )
        .unwrap();
    socket
}

/// An execution whose instruction Bridge may still hold is continued only
/// after Bridge confirms that it dropped it. A
/// lineage without such an instruction does not need Bridge at all.
#[tokio::test]
async fn provider_resume_waits_until_bridge_drops_earlier_instructions() {
    let (_temp, home) = home();
    let service = fixture_service(home.clone()).await;
    let mut ids = Vec::new();
    for name in ["held", "clean"] {
        let mut start = request(&home);
        start.orchestrator = None;
        start.request_id = Some(name.into());
        start.task = "fixture:answer".into();
        let admitted = service
            .admit_provider_trusted(start, candidates(committed(&home)))
            .await
            .unwrap();
        let id: AgentId = serde_json::from_value(admitted["agent_id"].clone()).unwrap();
        run_to_end(&home, &id).await;
        ids.push(id);
    }
    let scope = format!("agent-run:input:{}", ids[0]);
    let socket = held_instruction(&home, &ids[0]);
    let resume = async |id: &AgentId, request_id: &str| {
        let parent = agent_run_store::fixture::open(&home)
            .unwrap()
            .get(id)
            .unwrap();
        service
            .admit_provider_resume(
                &parent,
                "fixture:answer".into(),
                Some(request_id.into()),
                None,
                None,
            )
            .await
    };
    let children = |id: &AgentId| -> i64 {
        agent_run_store::fixture::open(&home)
            .unwrap()
            .conn
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE parent_agent_id=?",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap()
    };
    let clean = resume(&ids[1], "clean-2").await.unwrap();
    assert_eq!(clean["created"], true, "{clean}");
    let refused = resume(&ids[0], "held-2").await.unwrap_err().to_string();
    assert!(
        refused.contains("continuation_unavailable") && refused.contains("Agent Bridge"),
        "{refused}"
    );
    assert_eq!(children(&ids[0]), 0, "nothing was admitted");

    let retired = retiring_bridge(&socket);
    let child = resume(&ids[0], "held-2").await.unwrap();
    assert_eq!(child["created"], true, "{child}");
    assert_eq!(*retired.lock().unwrap(), [scope]);
    let child_id: AgentId = serde_json::from_value(child["agent_id"].clone()).unwrap();
    run_to_end(&home, &child_id).await;
    let row = agent_run_store::fixture::open(&home)
        .unwrap()
        .get(&child_id)
        .unwrap();
    assert_eq!(row.status, Status::Succeeded, "{:?}", row.failure_text);
}
