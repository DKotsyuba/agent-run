//! Unix-socket shutdown and disconnect regression checks.
//!
//! These mirror Python `tests/test_api_socket.py` connection-pressure cases;
//! they need a real Unix socket and run only against temporary homes.

use agent_run::{
    cli,
    transport::{frame, socket},
};
use serde_json::json;
use std::{
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::oneshot,
};

/// Mirrors Python `test_live_slow_socket_is_never_reclaimed_as_stale`.
/// Mirrors `tests/test_api_socket.py::ApiSocketTests::test_second_owner_boot_failure_closes_the_first_owner`.
#[tokio::test]
async fn python_second_owner_refuses_a_live_listener() {
    let temp = tempfile::tempdir().expect("temporary home");
    cli::init(temp.path()).expect("initialize temporary home");
    let path = temp.path().join("broker.sock");
    let task = tokio::spawn({
        let home = temp.path().to_owned();
        let path = path.clone();
        async move { socket::serve_at(&home, &path).await }
    });
    wait_for_socket(&path).await;
    let second = socket::serve_at(temp.path(), &path).await;
    assert!(second.is_err(), "the ownership lock fences stale probing");
    task.abort();
    let _ = task.await;
}

/// The real broker starts retention automatically without delaying its ping transport.
#[tokio::test]
async fn broker_expires_old_history_on_startup() {
    let temp = tempfile::tempdir().unwrap();
    cli::init(temp.path()).unwrap();
    let store = agent_run_store::fixture::open(temp.path()).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO capacity_samples(runtime,lane,window,source,payload_json,observed_at)
        VALUES ('fixture','shared','fixture','fixture','{}',0)",
            [],
        )
        .unwrap();
    let agents = temp.path().join("agents");
    for index in 0..40 {
        let run = agents.join(format!("ag-20260101-000000-{index:010x}"));
        std::fs::create_dir_all(&run).unwrap();
        std::fs::write(run.join("answer.md"), "expired fixture").unwrap();
    }
    let old_log = temp.path().join("logs/cli.2026-01-01.log");
    std::fs::create_dir_all(old_log.parent().unwrap()).unwrap();
    std::fs::write(&old_log, "old operational log").unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&old_log)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new().set_modified(
                std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            ),
        )
        .unwrap();
    let path = temp.path().join("broker.sock");
    let task = tokio::spawn({
        let home = temp.path().to_owned();
        let path = path.clone();
        async move { socket::serve_at(&home, &path).await }
    });
    wait_for_socket(&path).await;
    let immediate_ping = tokio::time::timeout(
        Duration::from_millis(500),
        request(
            &path,
            json!({"jsonrpc":"2.0","id":0,"method":"ping","params":{}}),
        ),
    )
    .await
    .expect("maintenance must not block broker ping");
    assert_eq!(immediate_ping["result"]["ok"], true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let count: i64 = store
            .conn
            .query_row("SELECT count(*) FROM capacity_samples", [], |r| r.get(0))
            .unwrap();
        let remaining = std::fs::read_dir(&agents).unwrap().count();
        if count == 0 && remaining == 0 && !old_log.exists() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "broker did not expire history and filesystem artifacts: samples={count} runs={remaining} daily_log={} config={}",
            old_log.exists(),
            temp.path().join("config.toml").exists()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ping = request(
        &path,
        json!({"jsonrpc":"2.0","id":1,"method":"ping","params":{}}),
    )
    .await;
    assert_eq!(ping["result"]["ok"], true);
    task.abort();
    let _ = task.await;
}

/// Invalid filesystem protection evidence cannot stop existing SQLite expiry or broker pings.
#[tokio::test]
async fn filesystem_retention_error_does_not_block_database_history() {
    let temp = tempfile::tempdir().unwrap();
    cli::init(temp.path()).unwrap();
    let mut store = agent_run_store::fixture::open(temp.path()).unwrap();
    let tx = store.conn.transaction().unwrap();
    for _ in 0..5_000 {
        tx.execute(
            "INSERT INTO capacity_samples(runtime,lane,window,source,payload_json,observed_at)
             VALUES ('fixture','shared','fixture','fixture','{}',0)",
            [],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let path = temp.path().join("broker.sock");
    let task = tokio::spawn({
        let home = temp.path().to_owned();
        let path = path.clone();
        async move { socket::serve_at(&home, &path).await }
    });
    wait_for_socket(&path).await;
    std::fs::write(temp.path().join("config.toml"), "schema_version = 999\n").unwrap();
    assert!(
        agent_run_core::housekeeping::sweep(temp.path(), agent_run::domain::now(), &mut store)
            .is_err()
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let remaining: i64 = store
            .conn
            .query_row("SELECT count(*) FROM capacity_samples", [], |r| r.get(0))
            .unwrap();
        if remaining == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "database retention stopped after filesystem error"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ping = request(
        &path,
        json!({"jsonrpc":"2.0","id":3,"method":"ping","params":{}}),
    )
    .await;
    assert_eq!(ping["result"]["ok"], true);
    task.abort();
    let _ = task.await;
}

/// Reclaims an unlistened socket only after the kernel reports ECONNREFUSED.
#[tokio::test]
async fn python_stale_socket_reclaim_requires_econnrefused() {
    let temp = tempfile::tempdir().expect("temporary home");
    cli::init(temp.path()).expect("initialize temporary home");
    let path = temp.path().join("broker.sock");
    let stale = UnixListener::bind(&path).expect("bind stale socket");
    drop(stale);
    wait_for_connection_refused(&path).await;

    let task = tokio::spawn({
        let home = temp.path().to_owned();
        let path = path.clone();
        async move { socket::serve_at(&home, &path).await }
    });
    wait_for_socket(&path).await;
    let ping = request(
        &path,
        json!({"jsonrpc":"2.0","id":1,"method":"ping","params":{}}),
    )
    .await;
    assert_eq!(ping["result"]["ok"], true, "response={ping}");
    task.abort();
    let _ = task.await;
}

/// Waits until a dropped listener is observably stale to the kernel.
///
/// Darwin can briefly complete a queued connect after the listener handle is
/// dropped. Retrying only establishes the production precondition this test
/// needs; the broker still performs and verifies its own reclaim probe.
async fn wait_for_connection_refused(path: &Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        match UnixStream::connect(path).await {
            Err(error) if error.raw_os_error() == Some(libc::ECONNREFUSED) => return,
            Ok(stream) => drop(stream),
            Err(error) => panic!("unexpected stale socket probe error: {error}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "stale socket never reached ECONNREFUSED"
        );
        tokio::task::yield_now().await;
    }
}

/// A slow or malformed owner probe remains protected because connect success
/// is not evidence that the existing listener is dead.
#[tokio::test]
async fn python_slow_and_malformed_owner_probes_are_not_reclaimed() {
    for malformed in [false, true] {
        let temp = tempfile::tempdir().expect("temporary home");
        cli::init(temp.path()).expect("initialize temporary home");
        let path = temp.path().join("broker.sock");
        let owner = UnixListener::bind(&path).expect("bind owner socket");
        let (accepted_tx, accepted_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let owner_task = tokio::spawn(async move {
            let (mut stream, _) = owner.accept().await.expect("accept ownership probe");
            accepted_tx.send(()).unwrap();
            if malformed {
                let _ = stream.write_all(b"not-json\n").await;
            }
            release_rx.await.unwrap();
        });

        let result = socket::serve_at(temp.path(), &path).await;
        assert!(
            result.is_err(),
            "owner probe unexpectedly reclaimed the socket"
        );
        accepted_rx.await.unwrap();
        assert!(path.exists());
        release_tx.send(()).unwrap();
        owner_task.await.unwrap();
    }
}

/// Mirrors Python `test_disconnect_does_not_cancel_admitted_work` at the
/// transport boundary: a dropped client socket is not a server cancellation.
#[tokio::test]
async fn python_disconnect_closes_only_the_client_connection() {
    let temp = tempfile::tempdir().expect("temporary home");
    cli::init(temp.path()).expect("initialize temporary home");
    let path = temp.path().join("broker.sock");
    let task = tokio::spawn({
        let home = temp.path().to_owned();
        let path = path.clone();
        async move { socket::serve_at(&home, &path).await }
    });
    wait_for_socket(&path).await;
    drop(
        UnixStream::connect(&path)
            .await
            .expect("test client connects"),
    );
    assert!(
        UnixStream::connect(&path).await.is_ok(),
        "broker survives client disconnect"
    );
    task.abort();
    let _ = task.await;
}

/// Mirrors Python `test_control_slot_is_reserved_when_regular_slots_are_full`.
#[tokio::test]
async fn python_control_lane_survives_regular_connection_pressure() {
    let temp = tempfile::tempdir().expect("temporary home");
    cli::init(temp.path()).expect("initialize temporary home");
    let path = temp.path().join("broker.sock");
    let task = tokio::spawn({
        let home = temp.path().to_owned();
        let path = path.clone();
        async move { socket::serve_at(&home, &path).await }
    });
    // A connect-and-drop readiness probe would transiently occupy the 32nd slot.
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !path.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("control fixture listener bound");
    let mut regular = Vec::new();
    for _ in 0..31 {
        regular.push(UnixStream::connect(&path).await.expect("regular slot"));
    }
    let mut control = UnixStream::connect(&path)
        .await
        .expect("reserved control slot");
    frame::write(
        &mut control,
        &json!({"jsonrpc":"2.0","id":1,"method":"start","params":{}}),
        socket::MAX_FRAME,
    )
    .await
    .expect("write reserved control request");
    let mut input = BufReader::new(control);
    let response = frame::read(&mut input, socket::MAX_FRAME)
        .await
        .expect("read reserved control response")
        .expect("response frame");
    let response_json: serde_json::Value = serde_json::from_slice(&response).expect("JSON");
    assert_eq!(
        response_json["error"]["code"], -32602,
        "reserved-control response: {response_json}"
    );
    drop(regular);
    task.abort();
    let _ = task.await;
}

/// Finished API connection handlers are reaped by the accept loop, so many
/// sequential short connections never accumulate retained handler entries.
///
/// The broker publishes its retained-handler count through a watch gauge, so
/// the check is event-driven: no sleeps and no sampling races.
#[tokio::test]
async fn finished_api_handlers_are_reaped_and_stay_bounded() {
    const CONNECTIONS: usize = 200;
    const CAP: usize = 32;
    let temp = tempfile::tempdir().expect("temporary home");
    cli::init(temp.path()).expect("initialize temporary home");
    let path = temp.path().join("broker.sock");
    let (gauge, mut retained) = tokio::sync::watch::channel(0usize);
    let task = tokio::spawn({
        let home = temp.path().to_owned();
        let path = path.clone();
        async move {
            socket::serve_at_with_options(
                &home,
                &path,
                socket::ServeOptions {
                    retained_handlers: Some(gauge),
                    ..Default::default()
                },
            )
            .await
        }
    });
    wait_for_socket(&path).await;
    let mut highest = 0;
    for _ in 0..CONNECTIONS {
        let response = request(&path, json!({"jsonrpc":"2.0","id":1,"method":"ping"})).await;
        assert_eq!(response["result"], json!({"ok":true}));
        highest = highest.max(*retained.borrow_and_update());
    }
    assert!(
        highest <= CAP,
        "{highest} retained handlers after {CONNECTIONS} sequential connections exceeds the cap {CAP}"
    );
    // The last client has closed: its handler is reaped and the set drains to empty.
    tokio::time::timeout(
        Duration::from_secs(5),
        retained.wait_for(|count| *count == 0),
    )
    .await
    .expect("retained handlers drain")
    .expect("gauge stays open while serving");
    task.abort();
    let _ = task.await;
}

/// Sends one JSON-RPC request and decodes its response within five seconds.
///
/// The bound accommodates the one-second long polls in this suite while making
/// an unresponsive broker fail the test promptly.
async fn request(path: &Path, value: serde_json::Value) -> serde_json::Value {
    exchange(UnixStream::connect(path).await.unwrap(), value).await
}

/// Sends one request over an open connection, with the deadline of [`request`].
async fn exchange(mut stream: UnixStream, value: serde_json::Value) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        frame::write(&mut stream, &value, socket::MAX_FRAME)
            .await
            .unwrap();
        let mut input = BufReader::new(stream);
        serde_json::from_slice(
            &frame::read(&mut input, socket::MAX_FRAME)
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    })
    .await
    .expect("broker request exceeded five-second test deadline")
}

// Rust-internal assertion: SIGTERM must let admitted requests finish before
// the broker exits and leave the state store reopenable by its owner context.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_sigterm_completes_admitted_requests_and_releases_the_store() {
    let temp = tempfile::tempdir().expect("temporary home");
    cli::init(temp.path()).expect("initialize temporary home");
    let mut broker = Command::new(env!("CARGO_BIN_EXE_agent-run"))
        .arg("--home")
        .arg(temp.path())
        .args(["api", "serve"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start broker");
    let path = temp.path().join("api.sock");
    wait_for_socket(&path).await;

    // The broker accepts in order: once it answers the ping below, it has
    // admitted both connections, however late their requests are written.
    let first_stream = UnixStream::connect(&path).await.unwrap();
    let first = tokio::spawn(async move {
        exchange(
            first_stream,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"list_agents",
                "params":{"after_revision":1000000,"wait_seconds":1.0}
            }),
        )
        .await
    });
    let second_stream = UnixStream::connect(&path).await.unwrap();
    let second = tokio::spawn(async move {
        exchange(
            second_stream,
            json!({
                "jsonrpc":"2.0",
                "id":2,
                "method":"list_agents",
                "params":{"after_revision":1000000,"wait_seconds":1.0}
            }),
        )
        .await
    });
    let ping = request(
        &path,
        json!({"jsonrpc":"2.0","id":3,"method":"ping","params":{}}),
    )
    .await;
    assert_eq!(ping["result"]["ok"], true);

    // SIGTERM is the only shutdown trigger used by the production daemon.
    assert_eq!(
        // SAFETY: the child PID came directly from the test-owned broker process.
        unsafe { libc::kill(broker.id() as libc::pid_t, libc::SIGTERM) },
        0
    );
    let status = tokio::task::spawn_blocking(move || broker.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
    for response in [first.await.unwrap(), second.await.unwrap()] {
        assert_eq!(response["result"]["complete"], true, "response={response}");
    }
    assert!(!path.exists());
    assert!(agent_run_store::fixture::open(temp.path()).is_ok());
}

/// A real disposable broker preserves its admission fence across process
/// replacement and queues a notice for a caller without an existing agent.
#[tokio::test]
async fn restart_recovers_after_real_broker_replacement() {
    let temp = tempfile::tempdir().unwrap();
    cli::init(temp.path()).unwrap();
    let path = temp.path().join("api.sock");
    let spawn = || {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_agent-run"))
            .arg("--home")
            .arg(temp.path())
            .args(["api", "serve"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let mut broker = spawn();
    wait_for_socket(&path).await;
    let started = request(
        &path,
        json!({"jsonrpc":"2.0","id":1,
        "method":"_service_restart_begin","params":{"request_id":"fixture-restart"}}),
    )
    .await;
    let id = started["result"]["restart_id"].as_i64().unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let status = request(
                &path,
                json!({"jsonrpc":"2.0","id":2,
                "method":"_service_restart_status","params":{"restart_id":id}}),
            )
            .await;
            if status["result"]["phase"] == "ready" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let refused = request(&path, json!({"jsonrpc":"2.0","id":3,"method":"start","params":{
        "provider":"codex","model":"fixture","profile":"review","task":"fixture",
        "workdir":temp.path(),"orchestrator":{"transport":"codex","external_session_id":"waiting-chat"}
    }})).await;
    assert!(
        refused["error"]["message"]
            .as_str()
            .unwrap()
            .contains("restarting")
    );
    let pid = broker.id().unwrap();
    // SAFETY: this PID is the live fixture broker spawned above.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), broker.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );

    let mut broker = spawn();
    wait_for_socket(&path).await;
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let status = request(
                &path,
                json!({"jsonrpc":"2.0","id":4,
                "method":"_service_restart_status","params":{"restart_id":id}}),
            )
            .await;
            if status["result"]["phase"] == "complete" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let pid = broker.id().unwrap();
    // SAFETY: this PID is the replacement fixture broker spawned above.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), broker.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );

    let store = agent_run_store::fixture::open(temp.path()).unwrap();
    let agents: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM agents", [], |row| row.get(0))
        .unwrap();
    let notices: i64 = store.conn.query_row(
        "SELECT COUNT(*) FROM service_restart_notices WHERE restart_id=? AND external_session_id='waiting-chat' AND stage='after'",
        [id], |row| row.get(0),
    ).unwrap();
    assert_eq!((agents, notices), (0, 1));
}

/// Spawns a real `api serve` broker over `home` with piped diagnostics.
fn spawn_broker(home: &Path) -> tokio::process::Child {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_agent-run"))
        .arg("--home")
        .arg(home)
        .args(["api", "serve"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

/// Waits (longer than a cold broker start) until the broker accepts connections.
async fn wait_for_broker(path: &Path, broker: &mut tokio::process::Child) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if UnixStream::connect(path).await.is_ok() {
            return;
        }
        assert!(
            broker.try_wait().unwrap().is_none(),
            "broker exited during startup"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "broker did not bind"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A broker killed by SIGKILL leaves a stale socket file; its replacement,
/// started at once, reclaims it and serves. Repeated to cover the restart race.
#[tokio::test]
async fn sigkilled_broker_is_replaced_immediately() {
    let temp = tempfile::tempdir().unwrap();
    cli::init(temp.path()).unwrap();
    let path = temp.path().join("api.sock");
    let mut broker = spawn_broker(temp.path());
    for _ in 0..3 {
        wait_for_broker(&path, &mut broker).await;
        broker.start_kill().unwrap();
        broker.wait().await.unwrap();
        assert!(
            std::fs::symlink_metadata(&path).is_ok(),
            "SIGKILL leaves the stale socket inode"
        );
        broker = spawn_broker(temp.path());
    }
    wait_for_broker(&path, &mut broker).await;
    let ping = request(
        &path,
        json!({"jsonrpc":"2.0","id":1,"method":"ping","params":{}}),
    )
    .await;
    assert_eq!(ping["result"]["ok"], true, "response={ping}");
}

/// A second broker over a live broker's home is refused, names the live holder,
/// and never unlinks or disturbs the live socket.
#[tokio::test]
async fn live_broker_is_refused_and_named() {
    use std::os::unix::fs::MetadataExt;
    let temp = tempfile::tempdir().unwrap();
    cli::init(temp.path()).unwrap();
    let path = temp.path().join("api.sock");
    let mut first = spawn_broker(temp.path());
    wait_for_broker(&path, &mut first).await;
    let original = std::fs::symlink_metadata(&path).unwrap();
    let second = tokio::time::timeout(
        Duration::from_secs(20),
        spawn_broker(temp.path()).wait_with_output(),
    )
    .await
    .expect("the refused broker exits")
    .unwrap();
    assert!(!second.status.success());
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("already in use"), "{stderr}");
    #[cfg(target_os = "linux")]
    assert!(
        stderr.contains(&format!("pid {} (", first.id().unwrap())),
        "{stderr}"
    );
    let current = std::fs::symlink_metadata(&path).unwrap();
    assert_eq!(
        (current.dev(), current.ino()),
        (original.dev(), original.ino())
    );
    let ping = request(
        &path,
        json!({"jsonrpc":"2.0","id":1,"method":"ping","params":{}}),
    )
    .await;
    assert_eq!(ping["result"]["ok"], true, "response={ping}");
}

/// Waits for the real test listener to publish without using a global socket.
async fn wait_for_socket(path: &std::path::Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if UnixStream::connect(path).await.is_ok() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "broker did not bind"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
