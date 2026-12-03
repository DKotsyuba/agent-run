//! Task-record v1 projection, revisions, verdicts and export bookkeeping
//! (`docs/task-records.md` sections 2, 4, 8.2, 8.3 and 8.5).

use agent_run_domain::{domain::AgentId, task_record::RateRequest};
use agent_run_store::{
    Store,
    task_records::{
        self, ExportOutcome, ProjectedItem, StoredRecord, pending_exports, projection_candidates,
        unrated_candidates,
    },
};
use rusqlite::params;
use serde_json::{Value, json};

const ROOT: &str = "ag-20261203-105322-cdd7329fb6";
const CHILD: &str = "ag-20261203-111502-0a1b2c3d4e";
const OTHER: &str = "ag-20261203-120000-1111111111";

/// The contract schema validator.
fn validator() -> jsonschema::Validator {
    let schema: Value =
        serde_json::from_str(include_str!("../../../schemas/task-record.v1.json")).unwrap();
    jsonschema::validator_for(&schema).unwrap()
}

/// Checks the schema and every cross-field rule of section 4.
fn assert_valid(record: &Value) {
    let validator = validator();
    let errors: Vec<String> = validator
        .iter_errors(record)
        .map(|error| error.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}\n{record:#}");
    let ns = |key: &str| record[key].as_str().map(|v| v.parse::<u128>().unwrap());
    assert_eq!(record["sequence"] == 1, record["resume_reason"].is_null());
    if !record["replaces_agent_id"].is_null() {
        assert_eq!(record["sequence"], 1);
        assert_ne!(record["replaces_agent_id"], record["agent_id"]);
    }
    assert_eq!(
        record["next_resume_reason"].is_null(),
        record["next_resume_unix_ns"].is_null()
    );
    assert_eq!(
        record["verdict"].is_null(),
        record["verdict_unix_ns"].is_null()
    );
    if record["verdict"].is_null() {
        assert!(record["verdict_reason"].is_null());
    }
    if record["status"] == "succeeded" {
        assert!(record["failure_kind"].is_null());
    }
    if record["started_unix_ns"].is_null() {
        for key in ["wall_ms", "model_ms", "tool_ms", "idle_ms", "first_edit_ms"] {
            assert!(record[key].is_null(), "{key}");
        }
    } else {
        assert!(ns("started_unix_ns").unwrap() <= ns("finished_unix_ns").unwrap());
        let wall = record["wall_ms"].as_f64().unwrap();
        for key in ["model_ms", "tool_ms", "idle_ms", "first_edit_ms"] {
            if let Some(value) = record[key].as_f64() {
                assert!(value <= wall + 1.0, "{key}");
            }
        }
    }
}

/// Inserts one provider-v2 execution row.
#[allow(clippy::too_many_arguments)]
fn execution(
    store: &Store,
    id: &str,
    root: &str,
    sequence: u32,
    status: &str,
    task: &str,
    times: (f64, Option<f64>, Option<f64>),
    parent: Option<&str>,
) {
    let identity = json!({
        "provider_identity_version": 2,
        "authority": {"provider": "zai", "harness": "claude-code"},
        "provider_request": {"tmpdir": "/work/tmp"}
    });
    store.conn.execute(
        "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,started_at,finished_at,config_revision,root_agent_id,sequence,identity_json,parent_agent_id,turn_ref_journal,failure_kind,orchestrator_session_id) \
         VALUES(?1,'zai','glm-5.4','glm-5.4-low',?2,'summary','/work/repo',?3,?4,?5,?6,?7,'cfg',?8,?9,?10,?11,1,?12,'session-1')",
        params![
            id, task, json!({"effort":"low"}).to_string(), status, times.0, times.1, times.2,
            root, sequence, identity.to_string(), parent,
            (status != "succeeded").then_some("worker_failed")
        ],
    ).unwrap();
    let attempt = format!("att_{id}");
    store.conn.execute(
        "INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,selected_account_id) VALUES(?,?,1,'finished','{}',?,'zai-main')",
        params![attempt, id, times.0],
    ).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO attempt_quota_keys(attempt_id,quota_key) VALUES(?,'zai-main::coding')",
            [&attempt],
        )
        .unwrap();
}

/// Appends one journal row.
#[allow(clippy::too_many_arguments)]
fn message(
    store: &Store,
    id: &str,
    at: f64,
    role: &str,
    name: Option<&str>,
    content: &str,
    raw_ref: Option<&str>,
    turn: Option<&str>,
) {
    store.conn.execute(
        "INSERT INTO messages(agent_id,attempt_id,at,role,name,content,raw_ref,turn_ref,content_complete) VALUES(?,?,?,?,?,?,?,?,1)",
        params![id, format!("att_{id}"), at, role, name, content, raw_ref, turn],
    ).unwrap();
}

/// Projects every queued or missing record and stores them like the exporter.
fn project_all(store: &mut Store) -> Vec<(String, StoredRecord)> {
    let producer = task_records::producer();
    let items: Vec<ProjectedItem> = projection_candidates(&store.conn, 64)
        .unwrap()
        .into_iter()
        .map(|(id, generation)| ProjectedItem {
            projection: task_records::project(&store.conn, &id, &producer).unwrap(),
            execution_id: id,
            generation,
        })
        .collect();
    let ids: Vec<String> = items
        .iter()
        .map(|item| item.execution_id.to_string())
        .collect();
    let effects = store.store_task_records(&items, 2_000_000_000.0).unwrap();
    ids.into_iter().zip(effects).collect()
}

/// The stored record of one execution.
fn record(store: &Store, id: &str) -> Value {
    let raw: String = store
        .conn
        .query_row(
            "SELECT record_json FROM task_records WHERE execution_id=?",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn rate(verdict: &str, reason: Option<&str>, sequence: Option<u32>) -> RateRequest {
    serde_json::from_value(json!({
        "agent_id": ROOT, "verdict": verdict, "reason": reason, "sequence": sequence
    }))
    .unwrap()
}

#[test]
fn records_are_projected_revised_rated_and_exported() {
    let home = tempfile::tempdir().unwrap();
    let mut store = agent_run_store::fixture::initialize(home.path()).unwrap();
    store.conn.execute(
        "INSERT INTO orchestrator_sessions(id,transport,external_session_id,created_at,last_seen_at) VALUES('session-1','claude_uds','chat',1,1)",
        [],
    ).unwrap();
    execution(
        &store,
        ROOT,
        ROOT,
        1,
        "succeeded",
        "Tier: C; row: glm\nFix the bug.",
        (
            1_796_311_000.0,
            Some(1_796_311_000.0),
            Some(1_796_311_100.0),
        ),
        None,
    );
    message(
        &store,
        ROOT,
        1_796_311_010.0,
        "assistant",
        None,
        "Checking.",
        Some("msg_1"),
        Some("msg_1"),
    );
    message(
        &store,
        ROOT,
        1_796_311_011.0,
        "tool_call",
        Some("Read"),
        r#"{"file_path":"src/a.rs"}"#,
        Some("t1"),
        Some("msg_1"),
    );
    message(
        &store,
        ROOT,
        1_796_311_011.0,
        "tool_call",
        Some("Bash"),
        r#"{"command":"sed -n '1,40p' src/a.rs"}"#,
        Some("t2"),
        Some("msg_1"),
    );
    message(
        &store,
        ROOT,
        1_796_311_015.0,
        "tool_result",
        Some("Read"),
        "body",
        Some("t1"),
        None,
    );
    message(
        &store,
        ROOT,
        1_796_311_016.0,
        "tool_result",
        Some("Bash"),
        "body",
        Some("t2"),
        None,
    );
    message(
        &store,
        ROOT,
        1_796_311_020.0,
        "tool_call",
        Some("Edit"),
        r#"{"file_path":"src/a.rs"}"#,
        Some("t3"),
        Some("msg_2"),
    );
    message(
        &store,
        ROOT,
        1_796_311_022.0,
        "tool_result",
        Some("Edit"),
        "ok",
        Some("t3"),
        None,
    );
    store.conn.execute(
        "INSERT INTO run_stats(agent_id,runtime,model,profile,status,usage_source,input_tokens,output_tokens,reasoning_tokens,cache_read_tokens,cache_write_tokens,num_turns,api_duration_ms,cost_usd,recorded_at) \
         VALUES(?,'zai','glm-5.4','glm-5.4-low','succeeded','runtime_result',41000,38000,12000,2900000,160000,2,50000,0.5,1)",
        [ROOT],
    ).unwrap();
    // Facts arriving while the execution is already queued only bump the
    // generation: an upsert or OR REPLACE never conflicts on the queue.
    for _ in 0..2 {
        store.conn.execute(
            "INSERT OR REPLACE INTO run_stats(agent_id,runtime,model,profile,status,usage_source,input_tokens,output_tokens,reasoning_tokens,cache_read_tokens,cache_write_tokens,num_turns,api_duration_ms,cost_usd,recorded_at) \
             VALUES(?,'zai','glm-5.4','glm-5.4-low','succeeded','runtime_result',41000,38000,12000,2900000,160000,2,50000,0.5,1)",
            [ROOT],
        ).unwrap();
        store
            .conn
            .execute(
                "UPDATE agents SET finished_at=finished_at WHERE id=?",
                [ROOT],
            )
            .unwrap();
    }
    let generation: i64 = store
        .conn
        .query_row(
            "SELECT generation FROM task_record_queue WHERE execution_id=?",
            [ROOT],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(generation, 5);
    // A run_stats insert on a terminal execution queues it; backfill also finds it.
    let effects = project_all(&mut store);
    assert_eq!(effects, [(ROOT.to_owned(), StoredRecord::Inserted)]);
    let first = record(&store, ROOT);
    assert_valid(&first);
    assert_eq!(first["revision"], 1);
    assert_eq!(first["agent_id"], ROOT);
    assert_eq!(first["harness"], "claude-code");
    assert_eq!(first["provider"], "zai");
    assert_eq!(first["effort"], "low");
    assert_eq!(first["tier"], "C");
    assert_eq!(first["account"], "zai-main");
    assert_eq!(first["quota_keys"], json!(["zai-main::coding"]));
    assert_eq!(first["attempts"], 1);
    assert_eq!(first["started_unix_ns"], "1796311000000000000");
    assert_eq!(first["wall_ms"], 100_000.0);
    assert_eq!(first["tool_ms"], 7_000.0);
    assert_eq!(first["idle_ms"], 0.0);
    assert_eq!(first["model_ms"], 93_000.0);
    assert_eq!(first["first_edit_ms"], 20_000.0);
    assert_eq!(first["api_ms"], 50_000.0);
    assert_eq!(first["input_tokens"], 41_000);
    assert_eq!(first["harness_turns"], 2);
    assert_eq!(first["model_calls"], 2);
    assert_eq!(first["work"]["tool_calls"], 3);
    assert_eq!(first["work"]["batched_turns"], 1);
    assert_eq!(first["work"]["reads"], 2);
    assert_eq!(first["work"]["rereads"], 1);
    assert_eq!(first["work"]["edits"], 1);
    assert_eq!(first["resume_reason"], Value::Null);
    // The task text never leaves Run.
    assert!(!first.to_string().contains("Fix the bug"));

    // Nothing changed: no queue entry and no revision.
    assert!(project_all(&mut store).is_empty());

    // A verdict re-projects with exactly one more revision.
    let rated = store
        .rate_execution(
            &ROOT.parse().unwrap(),
            &rate("accept", Some("incomplete"), None),
            1_796_315_000.0,
        )
        .unwrap();
    assert_eq!(rated.sequence, 1);
    assert!(!rated.replaced);
    assert_eq!(
        project_all(&mut store),
        [(ROOT.to_owned(), StoredRecord::Revised)]
    );
    let second = record(&store, ROOT);
    assert_valid(&second);
    assert_eq!(second["revision"], 2);
    assert_eq!(second["verdict"], "accept");
    assert_eq!(second["verdict_reason"], "incomplete");
    assert_eq!(second["verdict_unix_ns"], "1796315000000000000");
    // Repeating the same verdict is a no-op.
    let again = store
        .rate_execution(
            &ROOT.parse().unwrap(),
            &rate("accept", Some("incomplete"), None),
            1_796_316_000.0,
        )
        .unwrap();
    assert_eq!(again.rated_at, 1_796_315_000.0);
    assert!(project_all(&mut store).is_empty());
    // A different verdict replaces it.
    let replaced = store
        .rate_execution(
            &ROOT.parse().unwrap(),
            &rate("reject", None, Some(1)),
            1_796_317_000.0,
        )
        .unwrap();
    assert!(replaced.replaced);
    assert_eq!(
        project_all(&mut store),
        [(ROOT.to_owned(), StoredRecord::Revised)]
    );
    assert_eq!(record(&store, ROOT)["revision"], 3);

    // Admitting the next execution of the agent re-projects the parent.
    execution(
        &store,
        CHILD,
        ROOT,
        2,
        "running",
        "Please fix the review findings.",
        (1_796_318_000.0, Some(1_796_318_000.0), None),
        Some(ROOT),
    );
    store
        .conn
        .execute(
            "UPDATE agents SET resume_reason='rework' WHERE id=?",
            [CHILD],
        )
        .unwrap();
    let effects = project_all(&mut store);
    assert_eq!(effects, [(ROOT.to_owned(), StoredRecord::Revised)]);
    let parent = record(&store, ROOT);
    assert_valid(&parent);
    assert_eq!(parent["next_resume_reason"], "rework");
    assert_eq!(parent["next_resume_unix_ns"], "1796318000000000000");
    // A nonterminal execution cannot be rated.
    let error = store
        .rate_execution(&ROOT.parse().unwrap(), &rate("accept", None, None), 1.0)
        .unwrap_err();
    assert!(error.to_string().contains("not_terminal"), "{error}");
    let error = store
        .rate_execution(&ROOT.parse().unwrap(), &rate("accept", None, Some(9)), 1.0)
        .unwrap_err();
    assert!(error.to_string().contains("sequence_not_found"), "{error}");

    // The child finishes as a failure, inherits the tier and is then replaced.
    store
        .conn
        .execute(
            "UPDATE agents SET status='failed',finished_at=1796318500 WHERE id=?",
            [CHILD],
        )
        .unwrap();
    execution(
        &store,
        OTHER,
        OTHER,
        1,
        "running",
        "Escalated.",
        (1_796_319_000.0, None, None),
        None,
    );
    store
        .conn
        .execute(
            "UPDATE agents SET replaces_agent_id=? WHERE id=?",
            params![ROOT, OTHER],
        )
        .unwrap();
    // The replacement link is written at admission; re-run its trigger effect.
    store
        .conn
        .execute(
            "INSERT OR IGNORE INTO task_record_queue(execution_id) VALUES(?)",
            [CHILD],
        )
        .unwrap();
    project_all(&mut store);
    let child = record(&store, CHILD);
    assert_valid(&child);
    assert_eq!(child["sequence"], 2);
    assert_eq!(child["resume_reason"], "rework");
    assert_eq!(child["tier"], "C");
    assert_eq!(child["status"], "failed");
    assert_eq!(child["failure_kind"], "worker_failed");
    assert_eq!(child["replaced_by_agent_id"], OTHER);
    assert_eq!(child["work"]["tool_calls"], 0);
    assert_eq!(child["model_calls"], 0);
    assert_eq!(child["usage_source"], "none");
    assert_eq!(child["input_tokens"], Value::Null);

    // Export bookkeeping: pending, delivered, revised meanwhile, refused, reset.
    let producer = task_records::producer();
    let pending = pending_exports(&store.conn, &producer, 20).unwrap();
    assert_eq!(pending.len(), 2);
    let root_revision = pending
        .iter()
        .find(|p| p.execution_id.as_str() == ROOT)
        .unwrap()
        .revision;
    store
        .record_task_exports(
            &[
                (
                    ROOT.parse().unwrap(),
                    root_revision,
                    ExportOutcome::Delivered,
                ),
                (
                    CHILD.parse().unwrap(),
                    1,
                    ExportOutcome::Refused {
                        code: "invalid_record".into(),
                    },
                ),
            ],
            &producer,
        )
        .unwrap();
    assert!(
        pending_exports(&store.conn, &producer, 20)
            .unwrap()
            .is_empty()
    );
    // A later producer (Run upgrade) retries refused rows.
    assert_eq!(
        pending_exports(&store.conn, "agent-run/99.0.0", 20)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(store.reset_task_exports(0.0).unwrap(), 2);
    assert_eq!(
        pending_exports(&store.conn, &producer, 20).unwrap().len(),
        2
    );
}

#[test]
fn reminder_candidates_follow_the_contract_window() {
    let home = tempfile::tempdir().unwrap();
    let mut store = agent_run_store::fixture::initialize(home.path()).unwrap();
    store.conn.execute(
        "INSERT INTO orchestrator_sessions(id,transport,external_session_id,created_at,last_seen_at) VALUES('session-1','claude_uds','chat',1,1)",
        [],
    ).unwrap();
    let now = 1_796_400_000.0;
    let ids = [
        "ag-20261203-100000-aaaaaaaaaa",
        "ag-20261203-100000-bbbbbbbbbb",
        "ag-20261203-100000-cccccccccc",
        "ag-20261203-100000-dddddddddd",
        "ag-20261203-100000-eeeeeeeeee",
    ];
    // finished: 1 h, 2 h, 3 h ago (eligible), 5 min ago (too recent), 3 d ago (too old).
    for (id, age) in ids.iter().zip([3600.0, 7200.0, 10_800.0, 300.0, 259_200.0]) {
        execution(
            &store,
            id,
            id,
            1,
            "succeeded",
            "Tier: B; x",
            (now - age - 10.0, Some(now - age - 10.0), Some(now - age)),
            None,
        );
    }
    let candidates = unrated_candidates(&store.conn, "session-1", now, 3).unwrap();
    let named: Vec<&str> = candidates.iter().map(|c| c.agent_id.as_str()).collect();
    assert_eq!(named, [ids[2], ids[1], ids[0]]);
    assert_eq!(candidates[0].tier, Some('B'));
    // A rated, resumed or replaced agent is not a candidate; named ones never again.
    store
        .rate_execution(
            &ids[2].parse().unwrap(),
            &serde_json::from_value(json!({"agent_id":ids[2],"verdict":"accept"})).unwrap(),
            now,
        )
        .unwrap();
    store
        .mark_rate_reminded("session-1", &[ids[1].parse::<AgentId>().unwrap()], now)
        .unwrap();
    let candidates = unrated_candidates(&store.conn, "session-1", now, 3).unwrap();
    let named: Vec<&str> = candidates.iter().map(|c| c.agent_id.as_str()).collect();
    assert_eq!(named, [ids[0]]);
    assert!(
        unrated_candidates(&store.conn, "other-session", now, 3)
            .unwrap()
            .is_empty()
    );
}
