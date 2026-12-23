//! Project memory brief records and the input of a real Claude stream runner,
//! with the writer and finite shell engines.

use crate::common;

use agent_run_adapters::{LaunchPlan, io::Process, memory_brief::State};
use agent_run_config::provider_config::MemoryBrief;
use agent_run_core::{domain::Status, stream};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};

/// State of an attempt whose brief Bridge delivers; nothing in the fixture
/// plays Bridge.
pub(crate) fn bridge_state() -> State {
    State::new(Some(&MemoryBrief {
        pull_generation: Some(8),
        ..MemoryBrief::default()
    }))
}

/// The events of one start and one compaction under [`bridge_state`].
pub(crate) fn bridge_events() -> Vec<Value> {
    ["start", "compaction"]
        .map(|trigger| {
            json!({"version":1,"delivery":"bridge","trigger":trigger,
                "outcome":"delegated","bytes":0,"pull_generation":8})
        })
        .to_vec()
}

/// Content-free brief events of the agent, in order.
pub(crate) fn brief_events(store: &agent_run_core::state::Store, id: &str) -> Vec<Value> {
    store
        .conn
        .prepare(
            "SELECT data_json FROM events WHERE agent_id=? AND kind='memory_brief_v1' ORDER BY seq",
        )
        .unwrap()
        .query_map([id], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect()
}

/// Runs one legacy Claude-shaped fake engine with `state`, returning the
/// status, the brief and turn events and the files the engine wrote.
async fn run(
    state: State,
    engine: &str,
    steer_after_compaction: bool,
) -> (Status, Vec<Value>, Vec<Value>, common::Home) {
    let home = common::Home::new();
    let mut store = home.store();
    let request = home.request();
    let (id, _) = store
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    if steer_after_compaction {
        // The steer appears only after both compactions were observed, like an
        // operator message or native wake arriving later. The engine's last
        // frame before it reads marks that point.
        store
            .conn
            .execute_batch(
                "CREATE TRIGGER steer_after_compaction AFTER INSERT ON events \
                 WHEN NEW.kind='native_background_task_v1' BEGIN \
                 INSERT INTO commands(agent_id,kind,payload_json,state,created_at) \
                 VALUES(NEW.agent_id,'steer','{\"text\":\"fixture steer\"}','pending',1.0); END;",
            )
            .unwrap();
    }
    let record = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let mut process = Process::spawn(&LaunchPlan {
        binary: "/bin/sh".into(),
        args: vec!["-c".into(), engine.into()],
        cwd: home.path.clone(),
        environment: BTreeMap::new(),
        initial_input: None,
    })
    .unwrap();
    process.memory_brief = state;
    let initial = json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":request.task}]}}).to_string();
    let outcome = tokio::time::timeout(
        Duration::from_secs(20),
        stream::run(&mut process, &mut persist, &record, &record, Some(&initial)),
    )
    .await;
    process.input.take();
    let cleanup = process.owner.cleanup(Duration::from_secs(2)).await;
    process.reap().await;
    assert!(cleanup.unwrap().confirmed);
    let status = outcome.expect("finite run").expect("stream").outcome.status;
    persist.flush().await.unwrap();
    let turns = store
        .conn
        .prepare("SELECT data_json FROM events WHERE agent_id=? AND kind='native_turn_started'")
        .unwrap()
        .query_map([id.as_str()], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect();
    let events = brief_events(&store, id.as_str());
    drop(store);
    (status, events, turns, home)
}

/// Engine reading one input and succeeding.
const ONE_TURN: &str = "IFS= read -r input || exit 0; printf '%s' \"$input\" > received; \
    printf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"session_id\":\"fixture\",\"result\":\"done\"}'";

/// Text of the single text block of a written frame file.
fn sent_text(path: &Path) -> String {
    let frame: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    frame["message"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Run sends the exact task, records the delegated start and hashes the bytes
/// sent, although no Bridge exists here.
#[tokio::test]
async fn start_sends_the_task_alone_and_records_the_delegated_brief() {
    let (status, events, turns, home) = run(bridge_state(), ONE_TURN, false).await;
    assert_eq!(status, Status::Succeeded);
    assert_eq!(sent_text(&home.path.join("received")), "fixture task");
    assert_eq!(turns.len(), 1);
    assert_eq!(
        turns[0]["input_sha256"],
        agent_run_core::fs::sha256(b"fixture task")
    );
    assert_eq!(events, bridge_events()[..1]);
}

/// A disabled brief leaves the input unchanged and is recorded as skipped;
/// unconfigured launches record nothing.
#[tokio::test]
async fn disabled_and_unconfigured_briefs_leave_the_input_alone() {
    let disabled = State::new(Some(&MemoryBrief {
        enabled: false,
        ..MemoryBrief::default()
    }));
    let skipped = json!({"version":1,"delivery":"bridge","trigger":"start","outcome":"skipped",
        "bytes":0,"reason":"disabled"});
    for (state, expected) in [(disabled, vec![skipped]), (State::default(), vec![])] {
        let (status, events, _, home) = run(state, ONE_TURN, false).await;
        assert_eq!(status, Status::Succeeded);
        assert_eq!(sent_text(&home.path.join("received")), "fixture task");
        assert_eq!(events, expected);
    }
}

/// Engine that reports one compaction twice, waits a moment for further input
/// and succeeds.
const COMPACTING: &str = "IFS= read -r input || exit 0; printf '%s' \"$input\" > received; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fixture\"}'; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"session_id\":\"fixture\",\"compact_metadata\":{\"trigger\":\"auto\",\"pre_tokens\":9}}'; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"session_id\":\"fixture\",\"compact_metadata\":{\"trigger\":\"auto\",\"pre_tokens\":9}}'; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"fixture\",\"session_id\":\"fixture\",\"origin\":{\"kind\":\"task-notification\"},\"message\":{\"content\":\"<task-id>bg</task-id>\"}}'; \
        exec 3<&0; head -n 1 <&3 > steered & reader=$!; sleep 2; kill $reader 2>/dev/null; wait $reader 2>/dev/null; \
        printf '%s\\n' '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"session_id\":\"fixture\",\"result\":\"done\"}'";

/// A compaction is recorded once, and Run writes nothing after it. A steer to
/// this execution, which has no Bridge route, ends refused and never reaches
/// the engine.
#[tokio::test]
async fn compaction_is_recorded_and_a_steer_without_bridge_is_refused() {
    let (status, events, _, home) = run(bridge_state(), COMPACTING, true).await;
    assert_eq!(status, Status::Succeeded);
    assert_eq!(sent_text(&home.path.join("received")), "fixture task");
    assert_eq!(std::fs::read(home.path.join("steered")).unwrap(), b"");
    assert_eq!(events, bridge_events());
    let store = home.store();
    let result: String = store
        .conn
        .query_row(
            "SELECT result_json FROM commands WHERE kind='steer' AND state='completed'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap(),
        json!({"accepted":false,"reason":"bridge_required"})
    );
    let journaled: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE content LIKE '%fixture steer%'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(journaled, 0);
}
