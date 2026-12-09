//! Claude-family assistant message identity in the durable transcript.
//!
//! These tests drive the real stream runner against a file-backed fake engine
//! so journal identity, dedup, and ordering are proven without a provider.

use crate::common;

use agent_run_adapters::{LaunchPlan, io::Process};
use agent_run_core::{domain::Status, stream};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// Builds a one-shot engine double that replays `lines` and then exits.
///
/// The lines are written to a file and replayed with `cat`, so arbitrary JSON
/// payloads need no shell quoting and the child closes its stdout immediately
/// after the record, which is the stream shape a one-shot launch produces.
fn fake_engine(directory: &Path, lines: &[Value]) -> LaunchPlan {
    let script = directory.join("engine-stream.jsonl");
    let body = lines
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&script, format!("{body}\n")).expect("fake engine stream");
    LaunchPlan {
        binary: "/bin/cat".into(),
        args: vec![script.display().to_string()],
        cwd: directory.to_path_buf(),
        environment: BTreeMap::new(),
        initial_input: None,
    }
}

/// One journaled transcript row reduced to its observable identity triple.
type Row = (String, String, Option<String>);

/// Runs one fake Claude stream to completion and returns its assistant rows.
///
/// Returns `(rows, answer)` where `rows` are `(role, content, raw_ref)` in
/// journal order and `answer` is the terminal result text.
async fn run_stream(lines: &[Value]) -> (Vec<Row>, Option<String>) {
    let home = common::Home::new();
    let (id, _) = home
        .store()
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    let record = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let mut process = Process::spawn(&fake_engine(&home.path, lines)).expect("fake engine");
    let result = stream::run(&mut process, &mut persist, &record, &record, None)
        .await
        .expect("stream completes");
    persist.flush().await.unwrap();
    assert_eq!(result.outcome.status, Status::Succeeded);
    let page = store.transcript(&id, 0, 1000).unwrap();
    let rows = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| {
            (
                message["role"].as_str().unwrap_or("").to_owned(),
                message["content"].as_str().unwrap_or("").to_owned(),
                message["raw_ref"].as_str().map(str::to_owned),
            )
        })
        .collect();
    (rows, result.answer)
}

/// Wraps one native stream event.
fn stream_event(event: Value) -> Value {
    json!({"type": "stream_event", "event": event})
}

/// Proves two native messages stay distinct while each message's fragments and
/// completion tail share one identity, with whitespace preserved and no
/// duplicated full text.
#[tokio::test]
async fn partial_fragments_and_tails_share_identity_per_message() {
    let (rows, answer) = run_stream(&[
        stream_event(json!({"type":"message_start","message":{"id":"msg_one","role":"assistant"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"first "}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"message"}})),
        json!({"type":"assistant","message":{"id":"msg_one","role":"assistant","content":[{"type":"text","text":"first message"}]}}),
        stream_event(json!({"type":"message_start","message":{"id":"msg_two","role":"assistant"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"second"}})),
        json!({"type":"assistant","message":{"id":"msg_two","role":"assistant","content":[{"type":"text","text":"second message"}]}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"second message","session_id":"sess-1","usage":{}}),
    ])
    .await;
    assert_eq!(
        rows,
        [
            ("assistant".into(), "first ".into(), Some("msg_one".into())),
            ("assistant".into(), "message".into(), Some("msg_one".into())),
            // The full message's tail is its text minus the streamed prefix.
            ("assistant".into(), "second".into(), Some("msg_two".into())),
            (
                "assistant".into(),
                " message".into(),
                Some("msg_two".into())
            ),
        ]
    );
    assert_eq!(answer.as_deref(), Some("second message"));
}

/// Proves a boundary without a native id gets one producer-owned fallback that
/// is shared by that message's fragments and tail but distinct per message.
#[tokio::test]
async fn message_boundaries_without_native_ids_stay_distinct() {
    let (rows, _) = run_stream(&[
        stream_event(json!({"type":"message_start","message":{"role":"assistant"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"first "}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"message"}})),
        json!({"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"first message"}]}}),
        stream_event(json!({"type":"message_start","message":{"role":"assistant"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"second message"}})),
        json!({"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"second message"}]}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"done","usage":{}}),
    ])
    .await;
    let first = &rows[0].2;
    let tail = &rows[1].2;
    let second = &rows[2].2;
    assert!(first.is_some(), "a boundary mints a fallback identity");
    assert_eq!(first, tail, "one message's fragments and tail join");
    assert_ne!(first, second, "distinct messages never merge");
}

/// Proves a legacy whole-event stream keeps one row per full message under the
/// native message id, with no identity changes or duplicated text.
#[tokio::test]
async fn whole_event_stream_journals_each_message_once_under_native_id() {
    let (rows, _) = run_stream(&[
        json!({"type":"assistant","message":{"id":"msg_one","role":"assistant","content":[{"type":"text","text":"first message"}]}}),
        json!({"type":"assistant","message":{"id":"msg_two","role":"assistant","content":[{"type":"text","text":"second message"}]}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"done","usage":{}}),
    ])
    .await;
    assert_eq!(
        rows,
        [
            (
                "assistant".into(),
                "first message".into(),
                Some("msg_one".into())
            ),
            (
                "assistant".into(),
                "second message".into(),
                Some("msg_two".into())
            ),
        ]
    );
}

/// Proves a full event naming a different id than the streamed fragments cannot
/// re-identify the message: the tail keeps the fragments' identity.
#[tokio::test]
async fn full_event_contradicting_stream_identity_keeps_fragments_joined() {
    let (rows, _) = run_stream(&[
        stream_event(json!({"type":"message_start","message":{"id":"msg_a","role":"assistant"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"keep "}})),
        json!({"type":"assistant","message":{"id":"msg_b","role":"assistant","content":[{"type":"text","text":"keep going"}]}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"done","usage":{}}),
    ])
    .await;
    assert_eq!(
        rows,
        [
            ("assistant".into(), "keep ".into(), Some("msg_a".into())),
            ("assistant".into(), "going".into(), Some("msg_a".into())),
        ]
    );
}

/// Proves tool activity between two streamed messages keeps journal order and
/// the per-message identity across the tool boundary.
#[tokio::test]
async fn tool_boundary_keeps_order_and_message_identity() {
    let (rows, _) = run_stream(&[
        stream_event(json!({"type":"message_start","message":{"id":"msg_one","role":"assistant"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"checking"}})),
        json!({"type":"assistant","message":{"id":"msg_one","role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"shell","input":{"cmd":"ls"}}]}}),
        json!({"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"file.txt"}]}}),
        stream_event(json!({"type":"message_start","message":{"id":"msg_two","role":"assistant"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"done"}})),
        json!({"type":"assistant","message":{"id":"msg_two","role":"assistant","content":[{"type":"text","text":"done"}]}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"done","usage":{}}),
    ])
    .await;
    assert_eq!(
        rows,
        [
            (
                "assistant".into(),
                "checking".into(),
                Some("msg_one".into())
            ),
            (
                "tool_call".into(),
                "{\"cmd\":\"ls\"}".into(),
                Some("toolu_1".into())
            ),
            (
                "tool_result".into(),
                "file.txt".into(),
                Some("toolu_1".into())
            ),
            ("assistant".into(), "done".into(), Some("msg_two".into())),
        ]
    );
}

/// Streamed tool_use starts journal one call per native id, and tool results
/// carry the native failure flag with its allowlisted provenance; the
/// unresulted second call keeps its result unknown without inventing one.
#[tokio::test]
async fn tool_results_carry_native_error_evidence() {
    let home = common::Home::new();
    let (id, _) = home
        .store()
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    let record = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let lines = [
        stream_event(
            json!({"type":"content_block_start","content_block":{"type":"tool_use","id":"toolu_1","name":"shell"}}),
        ),
        json!({"type":"assistant","message":{"id":"msg_one","role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"shell","input":{"cmd":"ls"}}]}}),
        json!({"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","is_error":true,"content":"boom"}]}}),
        stream_event(
            json!({"type":"content_block_start","content_block":{"type":"tool_use","id":"toolu_2","name":"web"}}),
        ),
        json!({"type":"result","subtype":"success","is_error":false,"result":"done","usage":{}}),
    ];
    let mut process = Process::spawn(&fake_engine(&home.path, &lines)).expect("fake engine");
    let result = stream::run(&mut process, &mut persist, &record, &record, None)
        .await
        .expect("stream completes");
    persist.flush().await.unwrap();
    assert_eq!(result.outcome.status, Status::Succeeded);
    let page = store.transcript(&id, 0, 1000).unwrap();
    let messages = page["messages"].as_array().unwrap();
    let results: Vec<&Value> = messages
        .iter()
        .filter(|message| message["role"] == "tool_result")
        .collect();
    assert_eq!(results.len(), 1, "{messages:?}");
    assert_eq!(results[0]["raw_ref"], "toolu_1");
    assert_eq!(results[0]["name"], "shell");
    assert_eq!(results[0]["error"], true);
    assert_eq!(results[0]["error_source"], "claude.is_error");
    // One call block groups the start row and the input row under one id.
    let blocks = store
        .transcript_query(
            &id,
            &agent_run_domain::transcript::TranscriptQuery {
                view: agent_run_domain::transcript::TranscriptView::Blocks,
                ..Default::default()
            },
            false,
        )
        .unwrap();
    let block_messages = blocks["messages"].as_array().unwrap();
    let call_block = block_messages
        .iter()
        .find(|message| message["raw_ref"] == "toolu_1" && message["role"] == "tool_call")
        .expect("call block");
    assert_eq!(
        call_block["content"], "{\"cmd\":\"ls\"}",
        "start and input rows join one block: {call_block:?}"
    );
    let counts = store.tool_counts(&id).unwrap();
    assert_eq!(counts.calls, Some(2));
    assert_eq!(counts.failed, None, "the unresulted call keeps failed null");
    assert_eq!(counts.unknown_results, Some(1));
}

/// A post-task background notification remains context and cannot replace the saved answer.
#[tokio::test]
async fn background_notification_preserves_task_answer() {
    let id = "c0454a3f-7d83-4e18-bd6d-8b6a7d369490";
    let lines = [
        json!({"type":"system","subtype":"init","session_id":"owned-session"}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"TASK_ANSWER"}),
        json!({"type":"user","isReplay":true,"uuid":id,"session_id":"owned-session",
            "parent_tool_use_id":null,
            "origin":{"kind":"task-notification","producer":"session-task"},
            "message":{"role":"user","content":"background completed"}}),
        json!({"type":"result","subtype":"success","is_error":false,
            "user_message_uuid":id,"result":"CONTEXT_ANSWER"}),
    ];
    let (_, answer) = run_stream(&lines).await;
    assert_eq!(answer.as_deref(), Some("TASK_ANSWER"));
}

/// A root-level background Bash result starts a task and the owned
/// task-notification ends it; the idle health check reads both as wait facts.
#[tokio::test]
async fn background_bash_result_and_notification_record_task_events() {
    let notification = "c0454a3f-7d83-4e18-bd6d-8b6a7d369490";
    let home = common::Home::new();
    let (id, _) = home
        .store()
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    let record = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let lines = [
        json!({"type":"system","subtype":"init","session_id":"s"}),
        json!({"type":"assistant","message":{"id":"m1","role":"assistant","content":[
            {"type":"tool_use","id":"toolu_bg","name":"Bash","input":{"command":"sleep 300","run_in_background":true}},
            {"type":"tool_use","id":"toolu_fg","name":"Bash","input":{"command":"echo hi"}}]},
            "session_id":"s","parent_tool_use_id":null}),
        json!({"type":"user","session_id":"s","parent_tool_use_id":null,"message":{"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_bg","content":"Command running in background with ID: bg1. Output is being written to: /t/bg1.output"},
            {"type":"tool_result","tool_use_id":"toolu_fg","content":"Command running in background without an id here"}]}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"TASK_ANSWER"}),
        json!({"type":"user","isReplay":true,"uuid":notification,"session_id":"s",
            "parent_tool_use_id":null,
            "origin":{"kind":"task-notification","producer":"session-task"},
            "message":{"role":"user","content":"<task-notification>\n<task-id>bg1</task-id>\n<status>completed</status>\n</task-notification>"}}),
        json!({"type":"result","subtype":"success","is_error":false,
            "user_message_uuid":notification,"result":"CONTEXT_ANSWER"}),
    ];
    let mut process = Process::spawn(&fake_engine(&home.path, &lines)).expect("fake engine");
    stream::run(&mut process, &mut persist, &record, &record, None)
        .await
        .expect("stream completes");
    persist.flush().await.unwrap();
    let mut statement = store
        .conn
        .prepare("SELECT data_json FROM events WHERE agent_id=? AND kind='native_background_task_v1' ORDER BY seq")
        .unwrap();
    let facts: Vec<Value> = statement
        .query_map([id.as_str()], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect();
    assert_eq!(
        facts,
        vec![
            json!({"version":1,"task":"bg1","state":"started"}),
            json!({"version":1,"task":"bg1","state":"finished","status":"completed"}),
        ]
    );
}

/// Foreign notification sessions refuse before rebind and retain no content in diagnostics.
#[tokio::test]
async fn background_notification_rejects_session_rebind_with_safe_reason() {
    let home = common::Home::new();
    let mut request = home.request();
    request.explicit_finish = true;
    let (id, _) = home
        .store()
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    let record = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let lines = [
        json!({"type":"system","subtype":"init","session_id":"owned-session"}),
        json!({"type":"user","isReplay":true,
            "uuid":"c0454a3f-7d83-4e18-bd6d-8b6a7d369490",
            "session_id":"FOREIGN_SESSION","parent_tool_use_id":null,
            "origin":{"kind":"task-notification","producer":"session-task"},
            "message":{"role":"user","content":"PRIVATE_NOTIFICATION_TEXT"}}),
    ];
    // Keep the fixture alive until ownership is captured; an immediately exiting
    // cat can legitimately leave descendant cleanup unverified.
    let mut plan = fake_engine(&home.path, &lines);
    let stream_file = plan.args.remove(0);
    plan.binary = "/bin/sh".into();
    plan.args = vec![
        "-c".into(),
        "read -r ready; exec /bin/cat \"$1\"".into(),
        "fixture".into(),
        stream_file,
    ];
    let mut process = Process::spawn(&plan).unwrap();
    assert!(
        process
            .owner
            .snapshot()
            .is_some_and(|snapshot| snapshot.descendants_observed),
        "fixture must be observed alive before replay"
    );
    process.text("ready\n").await.unwrap();
    let result = stream::run(&mut process, &mut persist, &record, &record, None).await;
    persist.flush().await.unwrap();
    let cleanup = process
        .owner
        .cleanup(std::time::Duration::from_secs(1))
        .await;
    process.reap().await;
    assert!(cleanup.unwrap().confirmed);
    let error = result.err().expect("foreign notification refused");
    assert!(!error.to_string().contains("PRIVATE"));
    let session = store.get(&id).unwrap().runtime_session_id;
    assert_eq!(session.as_deref(), Some("owned-session"));
    let metadata: String = store.conn.query_row(
        "SELECT data_json FROM events WHERE agent_id=? AND kind='native_user_replay_refused_v1'",
        [id.as_str()], |row| row.get(0)).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&metadata).unwrap(),
        json!({"version":1,"reason":"invalid_notification"})
    );
    assert!(!metadata.contains("PRIVATE") && !metadata.contains("FOREIGN"));
}

/// A provider may omit message_start entirely. Fragments still share one
/// producer identity, including a late full native id and the completion tail;
/// the following message must receive a distinct identity.
#[tokio::test]
async fn missing_message_start_keeps_fragments_and_tail_together() {
    let (rows, _) = run_stream(&[
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"An"}})),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"swer "}})),
        json!({"type":"assistant","message":{"id":"late-native","content":[{"type":"text","text":"Answer complete"}]}}),
        stream_event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"Next"}})),
        json!({"type":"assistant","message":{"content":[{"type":"text","text":"Next"}]}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"done","usage":{}}),
    ]).await;
    assert_eq!(
        rows.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
        ["An", "swer ", "complete", "Next"]
    );
    assert!(
        rows[0].2.is_some(),
        "first delta establishes message identity"
    );
    assert_eq!(rows[0].2, rows[1].2);
    assert_eq!(rows[0].2, rows[2].2);
    assert_ne!(rows[0].2, rows[3].2);
}

/// A recorded Claude Code GLM stream shape (run ag-20261203-105322-cdd7329fb6,
/// transcript lines 20-71 with synthetic inputs and result bodies of the
/// original sizes): each batched tool call arrives as its own `assistant`
/// frame under one native `message.id`. Run journals that id as `turn_ref`
/// on every call of the batch, so task metrics count model responses, not
/// frames.
#[tokio::test]
async fn glm_batched_calls_share_one_turn_reference() {
    let lines: Vec<Value> = include_str!("fixtures/task_records/glm_batched_stream.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let home = common::Home::new();
    let (id, _) = home
        .store()
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    let record = store.get(&id).unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    let mut process = Process::spawn(&fake_engine(&home.path, &lines)).expect("fake engine");
    let result = stream::run(&mut process, &mut persist, &record, &record, None)
        .await
        .expect("stream completes");
    persist.flush().await.unwrap();
    assert_eq!(result.outcome.status, Status::Succeeded);
    let rows = agent_run_store::task_records::load_journal(&store.conn, &id).unwrap();
    let turns: Vec<(String, String)> = rows
        .iter()
        .filter(|row| row.role == "tool_call")
        .map(|row| {
            (
                row.turn_ref
                    .clone()
                    .expect("every call carries its response id"),
                row.name.clone().unwrap(),
            )
        })
        .collect();
    let batch: Vec<&str> = turns
        .iter()
        .filter(|(turn, _)| turn == "msg_202612031853328cab9f04a23548d7")
        .map(|(_, name)| name.as_str())
        .collect();
    assert_eq!(batch, ["Grep", "Grep", "Bash"]);
    assert!(rows.iter().all(|row| row.parent_ref.is_none()));
    let measured = agent_run_store::task_metrics::measure(
        &agent_run_store::task_metrics::Inputs {
            harness: agent_run_store::task_metrics::Harness::ClaudeCode,
            workdir: "/work/repo".into(),
            tmpdir: None,
            started_at: Some(rows[0].at - 1.0),
            finished_at: rows.last().unwrap().at + 1.0,
            turn_refs: true,
        },
        &rows,
    );
    let work = &measured.work;
    assert_eq!(work.tool_calls, Some(12));
    assert_eq!(work.turns_with_tools, Some(5));
    assert_eq!(work.batched_turns, Some(4));
    assert_eq!(work.seq_single_reads, Some(0));
    assert_eq!(measured.model_calls, Some(5));
    assert_eq!(work.reads, Some(4));
    assert_eq!(work.ranged_reads, Some(2));
    assert_eq!(work.short_ranged_reads, Some(1));
    assert_eq!(work.median_range_lines, Some(220.0));
    assert_eq!(work.rereads, Some(1));
    assert_eq!(work.max_same_file_reads, Some(2));
    assert_eq!(work.shell_calls, Some(4));
    assert_eq!(work.shell_reads, Some(0));
    assert_eq!(work.shell_searches, Some(0));
    // Section 6.3 matches the command word sequence only, so the recorded
    // `cargo nextest --version` probe counts as a test run like the real run.
    assert_eq!(work.test_runs, Some(2));
    assert_eq!(work.huge_outputs, Some(3));
    assert_eq!(work.edits, Some(0));
}
