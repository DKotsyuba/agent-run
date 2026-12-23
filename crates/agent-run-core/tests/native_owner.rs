//! Real native-loop, private-writer and kernel owner controls without models or production configuration.
use crate::common;
use agent_run_adapters::{
    LaunchPlan,
    io::Process,
    native_owner::{self, Request},
};
use agent_run_core::{
    native_owner::{InputEnd, InputStart, begin_input, finish_input, refusal},
    stream,
};
use agent_run_domain::{
    domain::Status,
    worker::{FinishRequest, FinishStatus},
};
use agent_run_store::worker_input::{self, WriteStart};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};
/// Private fixture-only worker capability; no installed credential is read.
const TOKEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
/// Initial successful inference is deliberately not a logical finish.
const TURN: &str = r#"{"type":"result","subtype":"success","is_error":false,"session_id":"s","result":"NOT_A_FINISH","usage":{}}"#;
/// Keep the current kernel peer's protected channel in the short socket root.
fn owner_environment() -> (
    BTreeMap<String, String>,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
) {
    use std::os::unix::fs::PermissionsExt;
    let base = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let home = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(base.canonicalize().unwrap())
        .unwrap();
    let channel = home.path().join("channel.sock");
    let listener = UnixListener::bind(&channel).unwrap();
    std::fs::set_permissions(&channel, std::fs::Permissions::from_mode(0o600)).unwrap();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let _ = stream.read(&mut [0]).await;
        }
    });
    (
        BTreeMap::from([
            (
                native_owner::SETTINGS[0].into(),
                channel.to_str().unwrap().into(),
            ),
            (
                native_owner::SETTINGS[1].into(),
                home.path().to_str().unwrap().into(),
            ),
        ]),
        server,
        home,
    )
}
/// Write one exact owner frame; no native input or public runner command is used by this driver.
async fn send(socket: &Path, request: &Request) -> UnixStream {
    let mut stream = UnixStream::connect(socket).await.unwrap();
    let bytes = serde_json::to_vec(request).unwrap();
    stream.write_u32_le(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    stream
}
/// Read one bounded finite owner receipt, refusing a missing response instead of assuming acceptance.
async fn reply(stream: &mut UnixStream) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        let length = stream.read_u32_le().await.unwrap() as usize;
        assert!(length <= native_owner::FRAME_BYTES);
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    })
    .await
    .unwrap()
}
/// Observe this fixture run in the read-only store until its exact phase and turn count match.
/// Panic on a read failure or five-second expiry; never drive the native actor.
async fn phase(
    store: &agent_run_store::Store<'_>,
    id: &agent_run_domain::domain::AgentId,
    expected: &str,
    expected_turn: u64,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if store
                .worker_lifecycle_view(id)
                .unwrap()
                .is_some_and(|x| x["phase"] == expected && x["turn_count"] == expected_turn)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
/// A transformed native task/model keeps the original logical authority: Claude
/// accepts only after correlated replay, preserves one retry effect and cleans the same actor.
#[tokio::test]
async fn claude_owner_requires_replay_and_finishes_same_actor() {
    let home = common::Home::new();
    let mut req = home.request();
    req.explicit_finish = true;
    let (id, _) = home
        .store()
        .admit(&req, &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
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
    let row = store.get(&id).unwrap();
    let mut native_row = row.clone();
    native_row.request.task = format!("resume boundary\n{}", row.request.task);
    native_row.request.model = "native-model-alias".into();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let (environment, channel, socket_home) = owner_environment();
    let script = format!(
        r#"read initial
printf '%s\n' '{TURN}'
read wake
sleep 1
printf '%s\n' "$wake" | /usr/bin/sed 's/{{/{{"isReplay":true,"session_id":"s",/'
printf '%s\n' '{{"type":"assistant","session_id":"s","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"finish-call","name":"mcp__agent_run_worker__finish","input":{{"summary":"FINAL"}}}}]}}}}'
for i in $(seq 1 500); do test -f receipt && break; sleep 0.01; done
read digest < receipt
printf '{{"type":"user","session_id":"s","message":{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"finish-call","content":"%s"}}]}}}}\n' "$digest"
sleep 1
"#
    );
    let mut process = Process::spawn(&LaunchPlan {
        binary: "/bin/sh".into(),
        args: vec!["-c".into(), script],
        cwd: home.path.clone(),
        environment,
        initial_input: None,
    })
    .unwrap();
    let leader = process.owner.leader.clone().unwrap();
    store
        .conn
        .execute(
            "UPDATE attempts SET process_identity=?,process_birth_time=? WHERE id='attempt'",
            rusqlite::params![leader.token, leader.birth],
        )
        .unwrap();
    let socket = socket_home
        .path()
        .read_dir()
        .unwrap()
        .filter_map(|x| x.ok())
        .map(|x| x.path().join("o.sock"))
        .find(|x| x.exists())
        .unwrap();
    let mut control = home.store();
    let mut mixed_authority = row.clone();
    mixed_authority.sequence += 1;
    assert!(
        stream::run(
            &mut process,
            &mut persist,
            &native_row,
            &mixed_authority,
            Some("must-not-be-written\n")
        )
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("native input and logical authority do not match")
    );
    let driver = async {
        phase(&control, &id, "idle", 1).await;
        let mut request = Request {
            thread_id: "s".into(),
            call_id: "original-call".into(),
            text: "frozen-manifest".into(),
            native_pid: leader.pid as u32,
            native_start_time: leader.birth.floor() as u64,
            wake_only: true,
            source: None,
        };
        let mut mismatch = request.clone();
        mismatch.call_id = "wrong-actor".into();
        mismatch.thread_id = "other".into();
        let mut connection = send(&socket, &mismatch).await;
        assert_eq!(reply(&mut connection).await["reason"], "actor_mismatch");
        let mut connection = send(&socket, &request).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), connection.readable())
                .await
                .is_err(),
            "pipe write is not native acknowledgement"
        );
        let accepted = reply(&mut connection).await;
        assert_eq!(accepted["state"], "accepted");
        assert_eq!(accepted["protocol"], "claude_input");
        assert!(uuid::Uuid::parse_str(accepted["native_id"].as_str().unwrap()).is_ok());
        let mut retry = send(&socket, &request).await;
        assert_eq!(reply(&mut retry).await, accepted);
        request.text.push('!');
        let mut conflict = send(&socket, &request).await;
        assert_eq!(reply(&mut conflict).await["reason"], "conflict");
        let receipt = control
            .accept_worker_finish(
                &id,
                "attempt",
                TOKEN,
                &FinishRequest {
                    summary: "FINAL".into(),
                    status: FinishStatus::Done,
                    ..Default::default()
                },
                agent_run_domain::domain::now(),
                agent_run_domain::worker::FinishGuard::Clean,
            )
            .unwrap();
        std::fs::write(home.path.join("receipt"), format!("{}\n", receipt.sha256)).unwrap();
    };
    let result = tokio::time::timeout(Duration::from_secs(15), async {
        let (result, ()) = tokio::join!(
            stream::run(
                &mut process,
                &mut persist,
                &native_row,
                &row,
                Some("initial\n")
            ),
            driver
        );
        persist.flush().await.unwrap();
        result.unwrap()
    })
    .await
    .unwrap();
    assert_eq!(result.outcome.status, Status::Succeeded);
    assert_eq!(result.answer.as_deref(), Some("FINAL"));
    assert_eq!(process.owner.pid, leader.pid);
    assert_eq!(
        store.worker_lifecycle_view(&id).unwrap().unwrap()["turn_count"],
        2
    );
    let proof = process.owner.cleanup(Duration::from_secs(2)).await.unwrap();
    assert!(proof.confirmed && proof.group_gone && proof.descendants_gone == Some(true));
    process.reap().await;
    assert!(!socket.exists());
    channel.abort();
}
/// Codex resolves its native model alias and input while a real owner wake uses
/// the unchanged admitted request. The provider-free server returns a fresh turn;
/// the fixture closes through a separately accepted finish and verified cleanup.
#[tokio::test]
async fn codex_owner_uses_logical_authority_with_native_model_and_task() {
    use agent_run_core::codex;
    let home = common::Home::new();
    let mut req = home.request();
    req.explicit_finish = true;
    let (id, _) = home
        .store()
        .admit(&req, &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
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
    let row = store.get(&id).unwrap();
    let mut native_row = row.clone();
    native_row.request.model = "native-alias".into();
    native_row.request.task = "native-continuation-control".into();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let (environment, channel, socket_home) = owner_environment();
    let tools: serde_json::Map<String, Value> = agent_run_domain::worker::wait_tools_json()
        .into_iter()
        .map(|tool| (tool["name"].as_str().unwrap().into(), json!({})))
        .collect();
    let inventory = json!({"id":5,"result":{"data":[{"name":"agent_run_worker","runtimeStatus":"connected","tools":tools}],"nextCursor":null}});
    let thread = json!({"id":4,"result":{"model":"native-alias","cwd":home.path,"roots":[home.path],"writableRoots":[],"sandbox":"read-only","approvalPolicy":"never","threadId":"s"}});
    let modern_thread = json!({"id":4,"result":{"model":"native-alias","cwd":home.path,"runtimeWorkspaceRoots":[home.path],"sandbox":{"type":"readOnly","networkAccess":false},"approvalPolicy":"never","activePermissionProfile":{"id":":read-only"},"threadId":"s"}});
    let script = format!(
        r#"n=0; while IFS= read -r line; do n=$((n+1)); case "$n" in
1) printf '%s\n' '{{"id":1,"result":{{}}}}' ;;
3) printf '%s\n' '{{"id":2,"result":{{"data":[{{"id":"native-alias"}}]}}}}' ;;
4) printf '%s\n' '{{"id":3,"result":{{"config":{{}}}}}}' ;;
5) case "$line" in *'"permissions"'*) printf '%s\n' '{modern_thread}' ;; *) printf '%s\n' '{thread}' ;; esac ;;
6) printf '%s\n' '{inventory}' ;;
7) case "$line" in *native-continuation-control*) printf '%s\n' '{{"id":6,"result":{{"turn":{{"id":"first"}}}}}}'; printf '%s\n' '{{"method":"turn/completed","params":{{"threadId":"s","turn":{{"id":"first","status":"completed","items":[]}}}}}}' ;; *) exit 17 ;; esac ;;
8) case "$line" in *frozen-manifest*) printf '%s\n' '{{"id":7,"result":{{"turn":{{"id":"wake"}}}}}}'; printf '%s\n' '{{"method":"turn/completed","params":{{"threadId":"s","turn":{{"id":"wake","status":"completed","items":[]}}}}}}' ;; *) exit 18 ;; esac ;;
esac; done"#
    );
    let mut process = Process::spawn(&LaunchPlan {
        binary: "/bin/sh".into(),
        args: vec!["-c".into(), script],
        cwd: home.path.clone(),
        environment,
        initial_input: None,
    })
    .unwrap();
    let leader = process.owner.leader.clone().unwrap();
    store
        .conn
        .execute(
            "UPDATE attempts SET process_identity=?,process_birth_time=? WHERE id='attempt'",
            rusqlite::params![leader.token, leader.birth],
        )
        .unwrap();
    let socket = socket_home
        .path()
        .read_dir()
        .unwrap()
        .filter_map(|x| x.ok())
        .map(|x| x.path().join("o.sock"))
        .find(|x| x.exists())
        .unwrap();
    let mut control = home.store();
    let driver = async {
        phase(&control, &id, "idle", 1).await;
        // No second input exists yet, so old idle must not satisfy wake readiness.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), phase(&control, &id, "idle", 2),)
                .await
                .is_err(),
            "an old idle is not a completed wake"
        );
        let request = Request {
            thread_id: "s".into(),
            call_id: "codex-alias-call".into(),
            text: "frozen-manifest".into(),
            native_pid: leader.pid as u32,
            native_start_time: leader.birth.floor() as u64,
            wake_only: true,
            source: None,
        };
        let mut connection = send(&socket, &request).await;
        let accepted = reply(&mut connection).await;
        assert_eq!(accepted["state"], "accepted");
        assert_eq!(accepted["protocol"], "codex_turn");
        assert_eq!(accepted["native_id"], "wake");
        phase(&control, &id, "idle", 2).await;
        control
            .accept_worker_finish(
                &id,
                "attempt",
                TOKEN,
                &FinishRequest {
                    summary: "FINAL".into(),
                    status: FinishStatus::Done,
                    ..Default::default()
                },
                agent_run_domain::domain::now(),
                agent_run_domain::worker::FinishGuard::Clean,
            )
            .unwrap();
        control.observe_worker_finish_receipt(&id).unwrap();
    };
    let runtime = serde_json::from_value(json!({"enabled":true,"adapter":"codex","binary":"/bin/sh","home":home.path,"models":["native-alias"]})).unwrap();
    let role = serde_json::from_value(json!({"name":"review","body":"Review the fixture.","write":false,"network":false,"revision":"fixture","canonical":false,"allow_external_read_roots":false,"read_roots":[],"skills":[],"mcp":[],"mcp_tools":{},"required_constraints":[]})).unwrap();
    let app_home = home.path.join("codex-home");
    agent_run_platform::fs::private_dir(&app_home).unwrap();
    let mut mixed_authority = row.clone();
    mixed_authority.sequence += 1;
    assert!(
        codex::run(
            &mut process,
            &mut persist,
            &native_row,
            &mixed_authority,
            &runtime,
            &role,
            &app_home
        )
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("native input and logical authority do not match")
    );
    let result = tokio::time::timeout(Duration::from_secs(15), async {
        let (result, ()) = tokio::join!(
            async {
                codex::run(
                    &mut process,
                    &mut persist,
                    &native_row,
                    &row,
                    &runtime,
                    &role,
                    &app_home,
                )
                .await
                .expect("Codex owner runner")
            },
            driver
        );
        persist.flush().await.unwrap();
        result
    })
    .await
    .unwrap();
    assert_eq!(result.answer.as_deref(), Some("FINAL"));
    assert_eq!(result.outcome.status, Status::Succeeded);
    assert_eq!(
        store.worker_lifecycle_view(&id).unwrap().unwrap()["turn_count"],
        2
    );
    assert_eq!(store.get(&id).unwrap().request.model, "fixture");
    assert_eq!(process.owner.pid, leader.pid);
    let proof = process.owner.cleanup(Duration::from_secs(2)).await.unwrap();
    assert!(proof.confirmed && proof.group_gone && proof.descendants_gone == Some(true));
    process.reap().await;
    assert!(!socket.exists());
    channel.abort();
}

/// Real process/store admission refuses stale, mismatched, active, cancelled, closing, terminal and dead actors before any native effect.
#[tokio::test]
async fn owner_lifetime_and_durable_phase_refuse_before_effect() {
    let home = common::Home::new();
    let mut req = home.request();
    req.explicit_finish = true;
    let (id, _) = home
        .store()
        .admit(&req, &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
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
    store.worker_turn(&id, true, 100.).unwrap();
    let row = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let persist = harness.supervisor(&home.path, prep, &id).await;
    let (environment, channel, socket_home) = owner_environment();
    let mut process = Process::spawn(&LaunchPlan {
        binary: "/bin/sh".into(),
        args: vec!["-c".into(), "read unused".into()],
        cwd: home.path.clone(),
        environment: environment.clone(),
        initial_input: None,
    })
    .unwrap();
    let leader = process.owner.leader.clone().unwrap();
    store
        .conn
        .execute(
            "UPDATE attempts SET process_identity=?,process_birth_time=? WHERE id='attempt'",
            rusqlite::params![leader.token, leader.birth],
        )
        .unwrap();
    let socket = socket_home
        .path()
        .read_dir()
        .unwrap()
        .filter_map(|x| x.ok())
        .map(|x| x.path().join("o.sock"))
        .find(|x| x.exists())
        .unwrap();
    let mut owner = process.native_owner.take();
    let request = Request {
        thread_id: "s".into(),
        call_id: "guard".into(),
        text: "manifest".into(),
        native_pid: leader.pid as u32,
        native_start_time: leader.birth.floor() as u64,
        wake_only: true,
        source: None,
    };
    let _stream = send(&socket, &request).await;
    let mut call = native_owner::Owner::receive(&mut owner).await;
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        None
    );
    let mut changed_request = row.clone();
    changed_request.request.task.push_str(" changed authority");
    assert_eq!(
        refusal(
            &process,
            &persist,
            &changed_request,
            &call,
            Some("s"),
            true,
            false
        )
        .unwrap(),
        Some("actor_mismatch")
    );
    store
        .conn
        .execute(
            "UPDATE attempts SET ownership_active=0 WHERE id='attempt'",
            [],
        )
        .unwrap();
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("actor_mismatch")
    );
    store
        .conn
        .execute(
            "UPDATE attempts SET ownership_active=1 WHERE id='attempt'",
            [],
        )
        .unwrap();
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("other"), true, false).unwrap(),
        Some("actor_mismatch")
    );
    call.request.native_start_time += 1;
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("actor_mismatch")
    );
    call.request.native_start_time -= 1;
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), false, false).unwrap(),
        Some("not_idle")
    );
    store.worker_turn(&id, false, 101.).unwrap();
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("not_idle")
    );
    store.worker_turn(&id, true, 102.).unwrap();
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, true).unwrap(),
        Some("finished")
    );
    store.enqueue(&id, "cancel", &json!({})).unwrap();
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("cancelled")
    );
    store
        .conn
        .execute("DELETE FROM commands WHERE agent_id=?", [id.as_str()])
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET sequence=sequence+1 WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("actor_mismatch")
    );
    store
        .conn
        .execute(
            "UPDATE agents SET sequence=sequence-1,status='failed' WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("finished")
    );
    store
        .conn
        .execute(
            "UPDATE agents SET status='running' WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    call.deadline = tokio::time::Instant::now() - Duration::from_millis(1);
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("unavailable")
    );
    call.deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let proof = process.owner.cleanup(Duration::from_secs(2)).await.unwrap();
    assert!(proof.confirmed);
    process.reap().await;
    assert_eq!(
        refusal(&process, &persist, &row, &call, Some("s"), true, false).unwrap(),
        Some("unavailable")
    );
    drop(owner);
    assert!(!socket.exists());
    channel.abort();
}

/// Explicit opt-in never relaxes research/IPC constraints or enables one-shot/unsupported harnesses.
#[test]
fn owner_configuration_preserves_restricted_and_ordinary_launches() {
    use agent_run_config::profiles::Profile;
    use agent_run_domain::domain::Constraint;
    use std::collections::BTreeSet;
    let home = common::Home::new();
    let mut request = home.request();
    request.explicit_finish = true;
    let (id, _) = home
        .store()
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    let mut row = home.store().get(&id).unwrap();
    let mut role = Profile {
        name: "fixture".into(),
        body: "fixture".into(),
        write: false,
        network: false,
        revision: "fixture".into(),
        canonical: false,
        allow_external_read_roots: false,
        read_roots: vec![],
        skills: vec![],
        mcp: vec![],
        mcp_tools: BTreeMap::new(),
        required_constraints: BTreeSet::new(),
        subagents: false,
    };
    let settings = BTreeMap::from_iter(
        native_owner::SETTINGS
            .into_iter()
            .chain([native_owner::LOCATOR])
            .map(|key| (key.into(), "fixture".into())),
    );
    let mut enabled = settings.clone();
    agent_run_core::native_owner::configure(&mut enabled, &row, &role, true);
    assert_eq!(enabled, settings);
    for key in native_owner::RETIRED_SETTINGS {
        enabled.insert(key.into(), "retired-setting".into());
    }
    agent_run_core::native_owner::configure(&mut enabled, &row, &role, true);
    assert_eq!(enabled, settings);
    for constraint in [
        Constraint::ResearchToolsOnly,
        Constraint::UnixIpcIsolation,
        Constraint::McpIpcIsolation,
    ] {
        role.required_constraints = BTreeSet::from([constraint]);
        let mut env = settings.clone();
        agent_run_core::native_owner::configure(&mut env, &row, &role, true);
        assert!(env.is_empty());
    }
    role.required_constraints.clear();
    let mut unsupported = settings.clone();
    agent_run_core::native_owner::configure(&mut unsupported, &row, &role, false);
    assert!(unsupported.is_empty());
    row.request.explicit_finish = false;
    let mut ordinary = settings;
    agent_run_core::native_owner::configure(&mut ordinary, &row, &role, true);
    assert!(ordinary.is_empty());
}

/// Only a research-only role or a managed attempt of Codex or Claude Code with both
/// owner settings may have its session registered by the supervisor, and never an
/// IPC-isolated one.
#[test]
fn only_hookless_launches_are_supervised() {
    use agent_run_config::profiles::Profile;
    use agent_run_domain::{HarnessId, domain::Constraint};
    let role = |constraints: &[Constraint]| -> Profile {
        serde_json::from_value(json!({"name":"role","body":"body","write":false,"network":true,"revision":"1","canonical":true,"allow_external_read_roots":false,"read_roots":[],"skills":[],"mcp":[],"mcp_tools":{},"required_constraints":constraints})).unwrap()
    };
    let settings =
        BTreeMap::from(native_owner::SETTINGS.map(|key| (key.to_owned(), "/set".into())));
    let mut partial = settings.clone();
    partial.remove(native_owner::SETTINGS[1]);
    let research = [Constraint::ResearchToolsOnly];
    let isolated = [Constraint::ResearchToolsOnly, Constraint::UnixIpcIsolation];
    let (codex, claude) = (HarnessId::Codex, HarnessId::ClaudeCode);
    for (environment, constraints, managed, harness, expected) in [
        (&settings, &research[..], false, codex, true),
        (&settings, &[], true, claude, true),
        (&settings, &[], false, claude, false),
        (&settings, &isolated, true, codex, false),
        (&settings, &research, false, HarnessId::OpenCode, false),
        (&partial, &research, false, codex, false),
    ] {
        let session = agent_run_core::native_owner::supervised(
            environment,
            &role(constraints),
            managed,
            harness,
            7,
        );
        assert_eq!(
            session.is_some(),
            expected,
            "{constraints:?} {managed} {harness:?}"
        );
    }
}

/// A launch without an explicit finish keeps no owner setting in its environment;
/// `configure` returns them for the Bridge route. A restricted or unsupported
/// launch gets nothing back, whatever its completion mode.
#[test]
fn only_an_ordinary_legacy_launch_gets_withheld_owner_settings() {
    use agent_run_config::profiles::Profile;
    use agent_run_domain::domain::Constraint;
    use std::collections::BTreeSet;
    let home = common::Home::new();
    let mut request = home.request();
    request.explicit_finish = false;
    let mut store = home.store();
    let (id, _) = store
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    let row = store.get(&id).unwrap();
    let mut role: Profile = serde_json::from_value(json!({"name":"role","body":"body","write":false,"network":true,"revision":"1","canonical":true,"allow_external_read_roots":false,"read_roots":[],"skills":[],"mcp":[],"mcp_tools":{},"required_constraints":[]})).unwrap();
    let settings = BTreeMap::from(native_owner::SETTINGS.map(|key| (key.to_owned(), "set".into())));
    let inherited = || {
        let mut environment = settings.clone();
        for key in [native_owner::LOCATOR, native_owner::FEATURES] {
            environment.insert(key.into(), "inherited".into());
        }
        environment
    };
    let mut environment = inherited();
    let withheld = agent_run_core::native_owner::configure(&mut environment, &row, &role, true);
    assert_eq!(withheld, settings);
    assert!(environment.is_empty());

    let mut environment = inherited();
    let withheld = agent_run_core::native_owner::configure(&mut environment, &row, &role, false);
    assert!(withheld.is_empty() && environment.is_empty());
    for constraint in [
        Constraint::ResearchToolsOnly,
        Constraint::UnixIpcIsolation,
        Constraint::McpIpcIsolation,
    ] {
        role.required_constraints = BTreeSet::from([constraint]);
        let mut environment = inherited();
        let withheld = agent_run_core::native_owner::configure(&mut environment, &row, &role, true);
        assert!(
            withheld.is_empty() && environment.is_empty(),
            "{constraint:?}"
        );
    }
}

/// One actual Claude input without its native replay stays uncertain, retires the endpoint and never writes a second body.
#[tokio::test]
async fn claude_owner_missing_replay_retires_one_effect() {
    let home = common::Home::new();
    let mut request = home.request();
    request.explicit_finish = true;
    let (id, _) = home
        .store()
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    store.conn.execute("INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active) VALUES('attempt',?,1,'running','{}',100,1)", [id.as_str()]).unwrap();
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
    let row = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let (environment, channel, socket_home) = owner_environment();
    let script = format!(
        r#"read initial; printf '%s\n' '{TURN}'; read wake; printf 'one\n' >> effect
printf '%s\n' '{{"type":"command_lifecycle","command_uuid":"private-lifecycle-id","state":"private-state","session_id":"s"}}'
printf '%s\n' '{{"type":"user","isReplay":true,"uuid":"00000000-0000-4000-8000-000000000001","session_id":"s","parent_tool_use_id":null,"origin":{{"kind":"task-notification","producer":"session-task"}},"message":{{"role":"user","content":"private-message"}}}}'
i=0
while [ "$i" -lt 12 ]; do
    printf '%s\n' '{{"type":"command_lifecycle","command_uuid":"private-lifecycle-id","state":"private-state","session_id":"s"}}'
    i=$((i + 1))
done
if read unexpected; then printf 'duplicate\n' >> effect; fi"#
    );
    let mut process = Process::spawn(&LaunchPlan {
        binary: "/bin/sh".into(),
        args: vec!["-c".into(), script],
        cwd: home.path.clone(),
        environment,
        initial_input: None,
    })
    .unwrap();
    let leader = process.owner.leader.clone().unwrap();
    store
        .conn
        .execute(
            "UPDATE attempts SET process_identity=?,process_birth_time=? WHERE id='attempt'",
            rusqlite::params![leader.token, leader.birth],
        )
        .unwrap();
    let socket = socket_home
        .path()
        .read_dir()
        .unwrap()
        .filter_map(|x| x.ok())
        .map(|x| x.path().join("o.sock"))
        .find(|x| x.exists())
        .unwrap();
    let control = home.store();
    let driver = async {
        phase(&control, &id, "idle", 1).await;
        let call = Request {
            thread_id: "s".into(),
            call_id: "uncertain".into(),
            text: "manifest".into(),
            native_pid: leader.pid as u32,
            native_start_time: leader.birth.floor() as u64,
            wake_only: true,
            source: None,
        };
        let mut stream = UnixStream::connect(&socket).await.unwrap();
        let bytes = serde_json::to_vec(&call).unwrap();
        stream.write_u32_le(bytes.len() as u32).await.unwrap();
        // The initial socket budget still bounds slow framing and native I/O.
        tokio::time::sleep(Duration::from_secs(2)).await;
        stream.write_all(&bytes).await.unwrap();
        let mut byte = [0];
        match tokio::time::timeout(Duration::from_secs(33), stream.read(&mut byte)).await {
            Ok(Ok(0)) | Ok(Err(_)) => {}
            Ok(Ok(1)) => {
                let mut header = [0; 4];
                header[0] = byte[0];
                stream.read_exact(&mut header[1..]).await.unwrap();
                let length = u32::from_le_bytes(header) as usize;
                assert!(length <= native_owner::FRAME_BYTES);
                let mut bytes = vec![0; length];
                stream.read_exact(&mut bytes).await.unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(body["state"], "unknown");
                assert_eq!(body["call_id"], "uncertain");
                assert!(body["protocol"].is_null() && body["native_id"].is_null());
            }
            _ => panic!("original no-replay deadline did not close or return uncertainty"),
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(36), async {
        let (result, ()) = tokio::join!(
            stream::run(&mut process, &mut persist, &row, &row, Some("initial\n")),
            driver
        );
        result
    })
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(agent_run_domain::Error::NativeOwnerInputUncertain)
    ));
    let mut stmt = control.conn.prepare(
        "SELECT data_json FROM events WHERE agent_id=? AND attempt_id='attempt' AND kind='native_owner_input_v1' ORDER BY seq",
    ).unwrap();
    let rows: Vec<String> = stmt
        .query_map([id.as_str()], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(rows.len(), 10, "{rows:?}");
    for raw in &rows {
        assert!(raw.len() < 256);
        for private in [
            "manifest",
            "private-lifecycle-id",
            "private-state",
            "00000000-0000-4000-8000-000000000001",
            "private-message",
        ] {
            assert!(!raw.contains(private));
        }
    }
    let observations: Vec<Value> = rows
        .iter()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    let write = &observations[0];
    assert_eq!(write["stage"], "wake_written");
    assert!(write["bytes"].as_u64().unwrap() > "manifest".len() as u64);
    assert!(write["written_at"].as_f64().unwrap() > 0.);
    assert!(write["remaining_ms"].as_u64().unwrap() < 29_000);
    let lifecycle = &observations[1];
    assert_eq!(lifecycle["stage"], "command_lifecycle");
    assert_eq!(lifecycle["lifecycle"], "other");
    let replay = &observations[2];
    assert_eq!(replay["stage"], "replay");
    assert_eq!(replay["uuid_match"], false);
    assert_eq!(replay["session_match"], true);
    assert!(replay["remaining_ms"].as_u64().unwrap() <= write["remaining_ms"].as_u64().unwrap());
    assert!(
        observations[3..9]
            .iter()
            .all(|row| row["stage"] == "command_lifecycle")
    );
    assert_eq!(
        observations[9],
        json!({"stage":"deadline_expired","remaining_ms":0})
    );
    assert!(!socket.exists());
    assert_eq!(
        std::fs::read_to_string(home.path.join("effect")).unwrap(),
        "one\n"
    );
    let proof = process.owner.cleanup(Duration::from_secs(2)).await.unwrap();
    assert!(proof.confirmed && proof.group_gone && proof.descendants_gone == Some(true));
    process.reap().await;
    channel.abort();
}

/// Answers the next owner request the way a Claude loop does: one stdin frame per
/// allowed write. With `finish` false the loop stops after the write, as a crash does.
async fn serve_input(
    process: &mut Process,
    persist: &mut agent_run_core::persist::Persist,
    row: &agent_run_core::state::Record,
    owner: &mut Option<native_owner::Owner>,
    finish: bool,
) {
    let call = native_owner::Owner::receive(owner).await;
    let started = begin_input(process, persist, row, &call, Some("s"), false, false).await;
    let command = match started {
        InputStart::Answer(reply) => return call.answer(reply),
        InputStart::Write { instruction } => instruction.map(|own| own.command),
    };
    process
        .send(&json!({"text":call.request.text}))
        .await
        .unwrap();
    if !finish {
        return;
    }
    let id = call.request.call_id.clone();
    let end = InputEnd::Written { native_id: "frame" };
    let reply = finish_input(process, persist, row, &id, command, end, None, Vec::new())
        .await
        .unwrap();
    call.answer(reply);
}

/// A running worker of a Bridge launch with a live owner socket and two steers
/// handed to Bridge. Its harness is a process that copies stdin to a file.
struct Carrier {
    /// Private store home.
    home: common::Home,
    /// Execution row.
    row: agent_run_core::state::Record,
    /// Harness process.
    process: Process,
    /// Private writer.
    _harness: common::writer::Harness,
    /// The supervisor's store access.
    persist: agent_run_core::persist::Persist,
    /// Owner socket path.
    socket: std::path::PathBuf,
    /// Directory of the socket.
    _socket_home: tempfile::TempDir,
    /// Peer of the protected channel.
    channel: tokio::task::JoinHandle<()>,
    /// Bridge events of the two steers.
    events: Vec<String>,
}

impl Carrier {
    /// Starts the worker and hands the steers over.
    async fn start() -> Self {
        let home = common::Home::new();
        let mut req = home.request();
        req.explicit_finish = true;
        let mut store = home.store();
        let (id, _) = store.admit(&req, &home.config, &json!({}), None).unwrap();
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
        for text in ["first", "second"] {
            store.enqueue(&id, "steer", &json!({"text":text})).unwrap();
        }
        let row = store.get(&id).unwrap();
        let (mut environment, channel, socket_home) = owner_environment();
        environment.insert(
            native_owner::FEATURES.into(),
            native_owner::ACTIVE_INPUT.into(),
        );
        let log = home.path.join("stdin");
        let process = Process::spawn(&LaunchPlan {
            binary: "/bin/sh".into(),
            args: vec![
                "-c".into(),
                "exec cat > \"$0\"".into(),
                log.to_str().unwrap().into(),
            ],
            cwd: home.path.clone(),
            environment,
            initial_input: None,
        })
        .unwrap();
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
        let harness = common::writer::Harness::start(&home.path);
        let mut persist = harness.supervisor(&home.path, prep, &id).await;
        let mut events = Vec::new();
        for _ in 0..2 {
            let (command, _, payload) = persist.claim_command(&id).await.unwrap().unwrap();
            let text = payload["text"].as_str().unwrap();
            assert!(
                persist
                    .hand_over_command(&id, command, worker_input::InputKind::Steer, text, None)
                    .await
                    .unwrap()
            );
            events.push(worker_input::event_id(&id, command));
        }
        let socket = socket_home
            .path()
            .read_dir()
            .unwrap()
            .filter_map(|x| x.ok())
            .map(|x| x.path().join("o.sock"))
            .find(|x| x.exists())
            .unwrap();
        Self {
            home,
            row,
            process,
            _harness: harness,
            persist,
            socket,
            _socket_home: socket_home,
            channel,
            events,
        }
    }

    /// One active request for `event`, as Bridge sends it.
    fn request(&self, call: &str, producer: &str, event: &str, text: &str) -> Request {
        let leader = self.process.owner.leader.as_ref().unwrap();
        Request {
            thread_id: "s".into(),
            call_id: call.into(),
            text: text.into(),
            native_pid: leader.pid as u32,
            native_start_time: leader.birth.floor() as u64,
            wake_only: false,
            source: Some(native_owner::Source {
                producer: producer.into(),
                event_id: event.into(),
                scope: (producer == "agent-run").then(|| worker_input::scope(&self.row.id)),
            }),
        }
    }

    /// Current receipt of one steer.
    fn receipt(&self, command: i64) -> Value {
        worker_input::receipt(&self.persist.conn, &self.row.id, command).unwrap()
    }

    /// Makes the store refuse every change of a command result, or accept it again.
    fn refuse_results(&self, refuse: bool) {
        let sql = if refuse {
            "CREATE TRIGGER refuse_results BEFORE UPDATE OF result_json ON commands \
             BEGIN SELECT RAISE(ABORT,'refused'); END"
        } else {
            "DROP TRIGGER refuse_results"
        };
        self.home.store().conn.execute_batch(sql).unwrap();
    }

    /// Closes stdin and returns everything the harness was sent.
    async fn sent(mut self) -> String {
        self.process.input.take();
        self.process.reap().await;
        self.channel.abort();
        std::fs::read_to_string(self.home.path.join("stdin")).unwrap()
    }
}

/// Active input enters a running turn, and one Bridge event is written once: a
/// repeated delivery gets the stored outcome, a delivery after a crash between
/// the write and its result is unknown, and foreign events never reach stdin.
#[tokio::test]
async fn active_input_writes_each_event_once() {
    let mut carrier = Carrier::start().await;
    let mut owner = carrier.process.native_owner.take();
    let foreign = "agent-run.input:ag-20261018-000000-0123456789:1";
    for (call, finish, state, reason) in [
        (
            carrier.request("a", "agent-run", &carrier.events[0], "one"),
            true,
            "written",
            None,
        ),
        (
            carrier.request("b", "agent-run", &carrier.events[0], "one"),
            true,
            "written",
            None,
        ),
        (
            carrier.request("c", "agent-run", &carrier.events[1], "two"),
            false,
            "unknown",
            Some("native_uncertain"),
        ),
        (
            carrier.request("d", "agent-run", &carrier.events[1], "two"),
            true,
            "unknown",
            Some("native_uncertain"),
        ),
        (
            carrier.request("e", "agent-run", foreign, "old"),
            true,
            "known_unsent",
            Some("actor_mismatch"),
        ),
        (
            carrier.request("f", "other", &carrier.events[1], "forged"),
            true,
            "known_unsent",
            Some("invalid_request"),
        ),
        (
            carrier.request("g", "agent-pool", "chat-1", "three"),
            true,
            "written",
            None,
        ),
    ] {
        let mut stream = send(&carrier.socket, &call).await;
        let (process, persist) = (&mut carrier.process, &mut carrier.persist);
        serve_input(process, persist, &carrier.row, &mut owner, finish).await;
        let receipt = reply(&mut stream).await;
        assert_eq!(receipt["state"], state, "{}", call.call_id);
        assert_eq!(receipt["reason"].as_str(), reason, "{}", call.call_id);
    }
    let first = carrier.receipt(1);
    assert_eq!(first["result"]["accepted"], true);
    assert_eq!(first["result"]["evidence"], "stdin_written");
    // The second write left no result; its repeat ended it, so later steers go on.
    assert_eq!(
        carrier.receipt(2)["result"],
        json!({"accepted":null,"reason":"write_interrupted"})
    );
    assert_eq!(
        carrier.sent().await,
        "{\"text\":\"one\"}\n{\"text\":\"two\"}\n{\"text\":\"three\"}\n"
    );
}

/// Nothing is written while the carrier or the store refuses, and the instruction
/// stays open for Bridge's next attempt.
#[tokio::test]
async fn refused_input_writes_nothing_and_stays_open() {
    let mut carrier = Carrier::start().await;
    let mut owner = carrier.process.native_owner.take();
    let mut wrong_session = carrier.request("session", "agent-run", &carrier.events[0], "one");
    wrong_session.thread_id = "other".into();
    let store_down = carrier.request("store", "agent-run", &carrier.events[0], "one");
    let healthy = carrier.request("healthy", "agent-run", &carrier.events[0], "one");
    for (call, refuse, state) in [
        (wrong_session, false, "known_unsent"),
        (store_down, true, "known_unsent"),
        (healthy, false, "written"),
    ] {
        if refuse {
            carrier.refuse_results(true);
        }
        let mut stream = send(&carrier.socket, &call).await;
        let (process, persist) = (&mut carrier.process, &mut carrier.persist);
        serve_input(process, persist, &carrier.row, &mut owner, true).await;
        assert_eq!(reply(&mut stream).await["state"], state, "{}", call.call_id);
        if refuse {
            carrier.refuse_results(false);
        }
        let open = carrier.receipt(1).get("result").is_none();
        assert_eq!(open, state != "written", "{}", call.call_id);
    }
    assert_eq!(carrier.sent().await, "{\"text\":\"one\"}\n");
}

/// A write the harness refused stays with Bridge and may be written again. An
/// uncertain write is stored as unknown, never as delivered. A result that cannot
/// be stored is an error, which ends the run.
#[tokio::test]
async fn write_outcomes_are_stored_as_they_are() {
    let mut carrier = Carrier::start().await;
    let id = carrier.row.id.clone();
    let scope = worker_input::scope(&id);
    let steps = [
        (1, InputEnd::Rejected, "known_unsent", None),
        (1, InputEnd::Unsent, "known_unsent", None),
        (
            1,
            InputEnd::Unknown {
                reason: "native_uncertain",
            },
            "unknown",
            Some(json!({"accepted":null,"reason":"native_uncertain"})),
        ),
    ];
    for (command, end, state, result) in steps {
        let event = carrier.events[0].clone();
        let started = carrier
            .persist
            .begin_command_write(&id, &event, Some(&scope))
            .await
            .unwrap();
        assert!(matches!(started, WriteStart::Started { .. }), "{started:?}");
        let (process, persist) = (&mut carrier.process, &mut carrier.persist);
        let reply = finish_input(
            process,
            persist,
            &carrier.row,
            "call",
            Some(command),
            end,
            None,
            Vec::new(),
        )
        .await
        .unwrap();
        assert_eq!(reply.state, state);
        assert_eq!(carrier.receipt(command).get("result"), result.as_ref());
    }
    let event = carrier.events[1].clone();
    carrier
        .persist
        .begin_command_write(&id, &event, Some(&scope))
        .await
        .unwrap();
    carrier.refuse_results(true);
    let (process, persist) = (&mut carrier.process, &mut carrier.persist);
    let end = InputEnd::Unknown {
        reason: "native_uncertain",
    };
    let stored = finish_input(
        process,
        persist,
        &carrier.row,
        "call",
        Some(2),
        end,
        None,
        Vec::new(),
    );
    assert!(stored.await.is_err());
    assert_eq!(carrier.sent().await, "");
}
