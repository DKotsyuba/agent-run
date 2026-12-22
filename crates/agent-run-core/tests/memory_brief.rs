//! Project memory brief delivery through the real Claude stream runner, the
//! writer and finite shell engines with a fake `agent-memory` binary.

use crate::common;

use agent_run_adapters::{
    LaunchPlan,
    io::Process,
    memory_brief::{BLOCK_FOOTER, BLOCK_HEADER, State},
};
use agent_run_config::provider_config::{BriefDelivery, MemoryBrief};
use agent_run_core::{domain::Status, stream};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

/// Fake brief text; its first line carries the digest.
pub(crate) const BRIEF: &str = "Project memory digest 0011223344556677\n- fixture fact";

/// Writes an executable fake `agent-memory` into `dir` running `body`.
pub(crate) fn fake_binary(dir: &Path, body: &str) -> PathBuf {
    let path = dir.join("fake-agent-memory");
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// Brief state for a fake binary printing [`BRIEF`].
pub(crate) fn printing_state(dir: &Path) -> State {
    let binary = fake_binary(
        dir,
        &format!("printf '%s\\n' '{}'", BRIEF.replace('\n', "' '")),
    );
    State::new(
        Some(&MemoryBrief {
            binary,
            ..MemoryBrief::default()
        }),
        true,
    )
}

/// State of an attempt whose brief Bridge delivers. The configured tool would
/// leave `ran` in `dir`; nothing in the fixture plays Bridge.
pub(crate) fn bridge_state(dir: &Path) -> State {
    State::new(
        Some(&MemoryBrief {
            binary: fake_binary(dir, &format!("touch '{}'", dir.join("ran").display())),
            delivery: BriefDelivery::Bridge,
            pull_generation: Some(8),
            ..MemoryBrief::default()
        }),
        true,
    )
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

/// The exact block the worker receives for [`BRIEF`].
pub(crate) fn block() -> String {
    format!("{BLOCK_HEADER}\n{BRIEF}\n{BLOCK_FOOTER}")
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
    steer_on_pending: bool,
) -> (Status, Vec<Value>, Vec<Value>, common::Home) {
    let home = common::Home::new();
    let mut store = home.store();
    let request = home.request();
    let (id, _) = store
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    if steer_on_pending {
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

/// A fresh session receives the task followed by the delimited block; the
/// initial-turn proof hashes the exact text sent; the event holds no content.
#[tokio::test]
async fn start_appends_block_to_initial_input() {
    let dir = tempfile::tempdir().unwrap();
    let (status, events, turns, home) = run(printing_state(dir.path()), ONE_TURN, false).await;
    assert_eq!(status, Status::Succeeded);
    let text = sent_text(&home.path.join("received"));
    assert_eq!(text, format!("fixture task\n\n{}", block()));
    assert_eq!(turns.len(), 1);
    assert_eq!(
        turns[0]["input_sha256"],
        agent_run_core::fs::sha256(text.as_bytes())
    );
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0],
        json!({"version":1,"delivery":"run","trigger":"start","outcome":"delivered",
            "digest":"0011223344556677","bytes":BRIEF.len()})
    );
    assert!(!events[0].to_string().contains("fixture fact"));
}

/// A failing or slow binary and a disabled configuration leave the input
/// unchanged and the run successful, with the skip recorded.
#[tokio::test]
async fn failed_timeout_and_disabled_brief_never_block_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let failing = State::new(
        Some(&MemoryBrief {
            binary: fake_binary(dir.path(), "echo 'digest 0011223344556677'; exit 1"),
            ..MemoryBrief::default()
        }),
        true,
    );
    let slow_dir = tempfile::tempdir().unwrap();
    let slow = State::new(
        Some(&MemoryBrief {
            binary: fake_binary(slow_dir.path(), "sleep 10"),
            timeout_ms: 300,
            ..MemoryBrief::default()
        }),
        true,
    );
    let disabled = State::new(
        Some(&MemoryBrief {
            enabled: false,
            ..MemoryBrief::default()
        }),
        true,
    );
    for (state, reason) in [
        (failing, "failed"),
        (slow, "timeout"),
        (disabled, "disabled"),
    ] {
        let started = std::time::Instant::now();
        let (status, events, turns, home) = run(state, ONE_TURN, false).await;
        assert_eq!(status, Status::Succeeded, "{reason}");
        assert!(started.elapsed() < Duration::from_secs(10), "{reason}");
        assert_eq!(sent_text(&home.path.join("received")), "fixture task");
        assert_eq!(turns.len(), 1);
        assert_eq!(
            events,
            vec![
                json!({"version":1,"delivery":"run","trigger":"start","outcome":"skipped","bytes":0,"reason":reason})
            ]
        );
    }
    // Unconfigured launches (legacy, fixtures) record nothing.
    let (status, events, _, home) = run(State::default(), ONE_TURN, false).await;
    assert_eq!(status, Status::Succeeded);
    assert_eq!(sent_text(&home.path.join("received")), "fixture task");
    assert!(events.is_empty());
}

/// Engine that reports two compactions during its turn, then takes one steer.
const COMPACTING: &str = "IFS= read -r input || exit 0; printf '%s' \"$input\" > received; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fixture\"}'; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"session_id\":\"fixture\",\"compact_metadata\":{\"trigger\":\"auto\",\"pre_tokens\":9}}'; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"session_id\":\"fixture\",\"compact_metadata\":{\"trigger\":\"auto\",\"pre_tokens\":9}}'; \
        printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"fixture\",\"session_id\":\"fixture\",\"origin\":{\"kind\":\"task-notification\"},\"message\":{\"content\":\"<task-id>bg</task-id>\"}}'; \
        IFS= read -r steer || exit 0; printf '%s' \"$steer\" > steered; \
        uuid=$(printf '%s' \"$steer\" | sed 's/.*\"uuid\":\"\\([^\"]*\\)\".*/\\1/'); \
        printf '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"session_id\":\"fixture\",\"result\":\"done\",\"user_message_uuid\":\"%s\"}\\n' \"$uuid\"";

/// Two compaction boundaries before the next turn yield one pending mark and
/// one injection, appended to the next steering input even though the digest
/// is unchanged; the journaled user message stays the steering text.
#[tokio::test]
async fn compaction_injects_once_with_the_next_turn() {
    let dir = tempfile::tempdir().unwrap();
    let (status, events, _, home) = run(printing_state(dir.path()), COMPACTING, true).await;
    assert_eq!(status, Status::Succeeded);
    assert_eq!(
        sent_text(&home.path.join("received")),
        format!("fixture task\n\n{}", block())
    );
    assert_eq!(
        sent_text(&home.path.join("steered")),
        format!("fixture steer\n\n{}", block())
    );
    let outcomes: Vec<_> = events
        .iter()
        .map(|event| {
            (
                event["trigger"].as_str().unwrap(),
                event["outcome"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            ("start", "delivered"),
            ("compaction", "pending"),
            ("compaction", "delivered")
        ]
    );
    assert_eq!(events[2]["digest"], "0011223344556677");
    let store = home.store();
    let journaled: Vec<String> = store
        .conn
        .prepare("SELECT content FROM messages WHERE content LIKE '%fixture steer%'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(!journaled.is_empty());
    assert!(journaled.iter().all(|text| !text.contains("fixture fact")));
}

/// With Bridge delivery Run sends the exact task and steering text, never
/// starts the brief tool and records both triggers as delegated, although no
/// Bridge exists here.
#[tokio::test]
async fn bridge_delivery_leaves_every_input_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let (status, events, _, home) = run(bridge_state(dir.path()), COMPACTING, true).await;
    assert_eq!(status, Status::Succeeded);
    assert_eq!(sent_text(&home.path.join("received")), "fixture task");
    assert_eq!(sent_text(&home.path.join("steered")), "fixture steer");
    assert_eq!(events, bridge_events());
    assert!(!dir.path().join("ran").exists());
}
