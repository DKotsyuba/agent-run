//! Task-record exporter against a scripted Agent Stats socket
//! (`docs/task-records.md` sections 8.3 and 11).

use crate::common;

use agent_run_core::{service::Service, task_export::Exporter};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixListener,
    sync::mpsc,
    time::Duration,
};

/// One terminal provider-v2 execution with enough facts for a record.
fn terminal(home: &common::Home, id: &str, finished: f64) {
    let identity = json!({
        "provider_identity_version": 2,
        "authority": {"provider": "alpha", "harness": "claude-code"}
    });
    home.store()
        .conn
        .execute(
            "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,started_at,finished_at,config_revision,root_agent_id,sequence,identity_json,turn_ref_journal) \
             VALUES(?1,'alpha','fixture','review','Tier: D; task','task','/work',?5,'succeeded',?2,?2,?3,'cfg',?1,1,?4,1)",
            rusqlite::params![
                id,
                finished - 60.0,
                finished,
                identity.to_string(),
                serde_json::to_string(&home.request()).unwrap()
            ],
        )
        .unwrap();
}

/// Serves `replies` in order, one request per connection, and reports each
/// received frame.
fn stats(listener: UnixListener, replies: Vec<Value>, frames: mpsc::Sender<Value>) {
    std::thread::spawn(move || {
        for reply in replies {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            frames.send(serde_json::from_str(&line).unwrap()).unwrap();
            let mut stream = stream;
            stream.write_all(format!("{reply}\n").as_bytes()).unwrap();
        }
    });
}

#[tokio::test]
async fn exporter_backfills_resends_and_records_refusals() {
    let home = common::Home::new();
    let harness = common::writer::Harness::start(&home.path);
    let socket_dir = tempfile::tempdir().unwrap();
    let socket = socket_dir.path().join("s.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    // An empty provider catalog is a valid schema-2 configuration.
    let base = "schema_version=2\n";
    std::fs::write(home.path.join("config.toml"), base).unwrap();
    let service = Service::new(home.path.clone()).with_writer(harness.broker());
    let mut exporter = Exporter::default();
    // Off without `[stats] export = true`.
    assert_eq!(exporter.tick(&service).await.unwrap(), None);
    std::fs::write(
        home.path.join("config.toml"),
        format!(
            "{base}[stats]\nsocket={}\nexport=true\n",
            toml::Value::String(socket.display().to_string())
        ),
    )
    .unwrap();
    let first = "ag-20261203-100000-aaaaaaaaaa";
    let second = "ag-20261203-100000-bbbbbbbbbb";
    let now = agent_run_core::domain::now();
    terminal(&home, first, now - 120.0);
    terminal(&home, second, now - 60.0);
    let (sent, received) = mpsc::channel();
    stats(
        listener,
        vec![
            json!({"version":1,"ok":false,"error":"write_timeout"}),
            json!({"version":1,"ok":true,"data":{"result":"unchanged","revision":1}}),
            json!({"version":1,"ok":false,"error":"invalid_record"}),
        ],
        sent,
    );
    // First enable backfills both records; the unknown write is retried.
    let report = exporter.tick(&service).await.unwrap().unwrap();
    assert_eq!(report.projected, 2);
    assert!(report.retry);
    assert_eq!(exporter.backoff(), Duration::from_secs(5));
    assert_eq!(exporter.tick(&service).await.unwrap(), None, "backing off");
    let frame = received.recv().unwrap();
    assert_eq!(frame["version"], 1);
    assert_eq!(frame["op"], "record_task");
    assert_eq!(frame["record"]["agent_id"], first);
    assert_eq!(frame["record"]["revision"], 1);
    assert_eq!(frame["record"]["tier"], "D");
    // The same revision is resent; `unchanged` completes it, then the second
    // record is refused permanently.
    let report = exporter.pass(&service, socket.clone()).await.unwrap();
    assert_eq!(
        (report.projected, report.delivered, report.refused),
        (0, 1, 1)
    );
    assert!(!report.retry);
    let resent = received.recv().unwrap();
    assert_eq!(resent, frame);
    assert_eq!(received.recv().unwrap()["record"]["agent_id"], second);
    let rows: Vec<(String, i64, Option<String>)> = home
        .store()
        .conn
        .prepare("SELECT execution_id,exported_revision,export_error FROM task_records ORDER BY execution_id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (first.to_owned(), 1, None),
            (second.to_owned(), 0, Some("invalid_record".to_owned()))
        ]
    );
    // Nothing is pending afterwards: no connection is attempted.
    let report = exporter.pass(&service, socket).await.unwrap();
    assert_eq!(
        (report.projected, report.delivered, report.refused),
        (0, 0, 0)
    );
}

/// `rate` through the shared dispatcher (the socket and MCP entry point):
/// typed errors, the stored verdict and the idempotent repeat.
#[tokio::test]
async fn rate_dispatch_round_trips_and_types_errors() {
    let home = common::Home::new();
    let harness = common::writer::Harness::start(&home.path);
    let service = Service::new(home.path.clone()).with_writer(harness.broker());
    let id = "ag-20261203-100000-cccccccccc";
    terminal(&home, id, agent_run_core::domain::now() - 30.0);
    let call = |arguments: Value| {
        let service = service.clone();
        async move { agent_run_core::dispatch::call(&service, "rate", arguments).await }
    };
    let rated = call(json!({"agent_id":id,"verdict":"reject","reason":"wrong_solution","note":"misread the spec"}))
        .await
        .unwrap();
    assert_eq!(rated["agent_id"], id);
    assert_eq!(rated["sequence"], 1);
    assert_eq!(rated["verdict"], "reject");
    assert_eq!(rated["reason"], "wrong_solution");
    assert_eq!(rated["replaced"], false);
    let again = call(json!({"agent_id":id,"verdict":"reject","reason":"wrong_solution","note":"misread the spec"}))
        .await
        .unwrap();
    assert_eq!(again["rated_at"], rated["rated_at"]);
    let changed = call(json!({"agent_id":id,"verdict":"accept"}))
        .await
        .unwrap();
    assert_eq!(changed["replaced"], true);
    for (arguments, code) in [
        (
            json!({"agent_id":id,"verdict":"accept","reason":"bogus"}),
            "invalid_reason",
        ),
        (
            json!({"agent_id":id,"verdict":"accept","note":"a\nb"}),
            "invalid_note",
        ),
        (
            json!({"agent_id":id,"verdict":"accept","sequence":4}),
            "sequence_not_found",
        ),
        (json!({"agent_id":id,"verdict":"maybe"}), ""),
        (json!({"agent_id":id,"verdict":"accept","extra":1}), ""),
    ] {
        let error = call(arguments).await.unwrap_err();
        assert_eq!(error.public().kind, "ValidationError", "{error}");
        assert!(error.to_string().contains(code), "{error}");
    }
    let missing = call(json!({"agent_id":"ag-20990101-000000-0000000000","verdict":"accept"}))
        .await
        .unwrap_err();
    assert_eq!(missing.public().kind, "AgentNotFound", "{missing}");
}
