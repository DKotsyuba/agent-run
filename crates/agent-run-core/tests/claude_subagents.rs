//! Claude Code native subagents (claude_v1) through the real stream runner.
//!
//! A file-backed fake engine replays the frame shapes of the 2026-12-11 live
//! probe (Claude Code 2.1.322): an `Agent` spawn, the child's nested frames,
//! its hand-back and task notification. No provider is contacted.

use crate::common;

use agent_run_adapters::{LaunchPlan, io::Process};
use agent_run_core::{domain::Status, stream};
use agent_run_domain::subagents::{SubagentSelector, SubagentsRequest, TRACKING_CLAUDE_V1};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// A one-shot engine double that replays `lines` and exits.
fn fake_engine(directory: &Path, lines: &[Value]) -> LaunchPlan {
    let script = directory.join("engine-stream.jsonl");
    let body = lines
        .iter()
        .map(Value::to_string)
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

/// Frames of one root that spawns a synchronous child.
fn frames(tools: &[&str]) -> Vec<Value> {
    let child = |content: Value| {
        json!({"type":"assistant","parent_tool_use_id":"toolu_child","session_id":"sess-1",
            "message":{"id":"msg_child","model":"claude-haiku-5-5","role":"assistant","content":content,
            "usage":{"input_tokens":2,"cache_creation_input_tokens":40,"cache_read_input_tokens":0,"output_tokens":3}}})
    };
    vec![
        json!({"type":"system","subtype":"init","session_id":"sess-1","tools":tools}),
        json!({"type":"assistant","session_id":"sess-1","message":{"id":"msg_root","role":"assistant",
            "model":"claude-haiku-5-5",
            "content":[{"type":"tool_use","id":"toolu_child","name":"Agent","input":{
                "description":"probe child","subagent_type":"general-purpose","prompt":"inspect the note"}}],
            "usage":{"input_tokens":2,"cache_creation_input_tokens":100,"cache_read_input_tokens":0,"output_tokens":5}}}),
        json!({"type":"system","subtype":"task_started","session_id":"sess-1","task_id":"a1b2c3",
            "tool_use_id":"toolu_child","is_backgrounded":false,"spawn_depth":1,"prompt":"inspect the note"}),
        child(json!([{"type":"text","text":"child says hi"}])),
        json!({"type":"user","parent_tool_use_id":null,"session_id":"sess-1","message":{"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_child","content":[{"type":"text",
             "text":"[Subagent hand-back] Model output. The report follows:\n  the note says 42\nagentId: a1b2c3\n<usage>subagent_tokens: 45</usage>"}]}]}}),
        json!({"type":"system","subtype":"task_notification","session_id":"sess-1","task_id":"a1b2c3",
            "tool_use_id":"toolu_child","status":"completed","summary":"the note says 42","usage":{"total_tokens":45}}),
        json!({"type":"assistant","session_id":"sess-1","message":{"id":"msg_root2","role":"assistant",
            "model":"claude-haiku-5-5",
            "content":[{"type":"text","text":"root done"}],
            "usage":{"input_tokens":2,"cache_creation_input_tokens":10,"cache_read_input_tokens":100,"output_tokens":4}}}),
        json!({"type":"result","subtype":"success","is_error":false,"result":"root done","session_id":"sess-1",
            "usage":{"input_tokens":4,"cache_creation_input_tokens":110,"cache_read_input_tokens":100,
                "output_tokens":9,"iterations":[{"type":"message","input_tokens":2,
                    "cache_creation_input_tokens":10,"cache_read_input_tokens":100,"output_tokens":4}]},
            "modelUsage":{"claude-haiku-5-5":{"contextWindow":1000000}}}),
    ]
}

/// Runs the fake stream with a bound attempt and returns the store and id.
async fn run(lines: &[Value]) -> (common::Home, agent_run_domain::domain::AgentId) {
    let home = common::Home::new();
    let (id, _) = home
        .store()
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    let mut store = home.store();
    let record = store.get(&id).unwrap();
    let attempt = format!("{id}:1");
    store
        .conn
        .execute(
            "INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active) VALUES(?,?,1,'running','{}',100,1)",
            (attempt.as_str(), id.as_str()),
        )
        .unwrap();
    let prep = common::writer::prepare_supervisor(&mut store, &id);
    let harness = common::writer::Harness::start(&home.path);
    let mut persist = harness.supervisor(&home.path, prep, &id).await;
    persist.bind_attempt(&attempt);
    let mut process = Process::spawn(&fake_engine(&home.path, lines)).expect("fake engine");
    let result = stream::run(&mut process, &mut persist, &record, &record, None)
        .await
        .expect("stream completes");
    persist.flush().await.unwrap();
    assert_eq!(result.outcome.status, Status::Succeeded);
    (home, id)
}

/// With `Agent` offered, the spawn becomes one tracked row with task, final
/// answer and summed usage; its nested rows carry the subagent id and stay
/// out of the default root transcript; the summary names claude_v1.
#[tokio::test]
async fn claude_agent_spawn_is_tracked_with_its_transcript() {
    let (home, id) = run(&frames(&["Task", "Read"])).await;
    let store = home.store();
    let view = store
        .subagents_view(&SubagentsRequest {
            agent_id: id.clone(),
            sequence: None,
            include_history: true,
            include_hidden: false,
            limit: None,
        })
        .unwrap();
    assert_eq!(view.tracking, TRACKING_CLAUDE_V1);
    assert_eq!(view.items.len(), 1, "{view:?}");
    let child = &view.items[0];
    assert_eq!(child.label.as_deref(), Some("probe child"));
    assert_eq!(child.role.as_deref(), Some("general-purpose"));
    assert_eq!(child.model.as_deref(), Some("claude-haiku-5-5"));
    assert_eq!(child.status, "completed");
    assert_eq!(child.background, Some(false));
    assert_eq!(child.task.as_deref(), Some("inspect the note"));
    assert_eq!(child.final_answer.as_deref(), Some("the note says 42"));
    assert_eq!(child.usage.as_ref().unwrap().total_tokens, Some(45));
    assert_eq!(child.transcript_complete, Some(true));
    assert!(child.transcript_rows >= 1);
    assert_eq!(child.context.as_ref().unwrap().used_tokens, Some(45));
    // The root context comes from its last top-level message and the result window.
    let root = view.root.context.as_ref().unwrap();
    assert_eq!(root.used_tokens, Some(116));
    assert_eq!(root.window_tokens, Some(1_000_000));

    let contents = |page: &Value| -> Vec<String> {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["content"].as_str().map(str::to_owned))
            .collect()
    };
    let root_page = store.transcript(&id, 0, 1000).unwrap();
    assert!(
        !contents(&root_page)
            .iter()
            .any(|c| c.contains("child says hi"))
    );
    let one = store
        .transcript_subagents(
            &id,
            0,
            1000,
            false,
            &SubagentSelector::One(child.subagent_id.clone()),
        )
        .unwrap();
    assert!(
        contents(&one).iter().any(|c| c.contains("child says hi")),
        "{one}"
    );
    let summary = store.subagent_summary(&id).unwrap();
    assert_eq!((summary.total, summary.active), (1, 0));
}

/// Without the opt-in the execution has root context and no tracked children.
#[tokio::test]
async fn without_the_agent_tool_root_context_is_still_available() {
    let (home, id) = run(&frames(&["Read"])).await;
    let store = home.store();
    let summary = store.subagent_summary(&id).unwrap();
    assert_eq!(
        summary.tracking,
        agent_run_domain::subagents::TRACKING_UNAVAILABLE
    );
    assert_eq!(summary.total, 0);
    let rows: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM subagents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0);
    let view = store
        .subagents_view(&SubagentsRequest {
            agent_id: id,
            sequence: None,
            include_history: true,
            include_hidden: false,
            limit: None,
        })
        .unwrap();
    let context = view.root.context.unwrap();
    assert_eq!(context.used_tokens, Some(116));
    assert_eq!(context.window_tokens, Some(1_000_000));
    assert_eq!(view.root.context_history.unwrap().len(), 1);
}
