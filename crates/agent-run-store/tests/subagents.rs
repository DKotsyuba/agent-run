//! Schema 49 subagent rows, context samples, closure triggers, reads,
//! transcript selection, combined usage, finish refusal and retention.

use crate::common;

use agent_run_domain::{
    Error,
    domain::AgentId,
    subagents::{SubagentSelector, SubagentsRequest},
    transcript::{TranscriptQuery, TranscriptView},
};
use agent_run_store::{
    Store,
    ops::{JournalFragment, RecordContextSample, RemoteOp, SubagentUpsert, WriteEnvelope},
    subagents::{ContextSample, SubagentRecord, SubagentUsage},
};
use rusqlite::params;
use serde_json::json;

/// One fixture execution with one running attempt.
fn execution(home: &common::Home, store: &mut Store) -> (AgentId, String) {
    let (id, _) = store
        .admit(&home.request(), &home.config, &json!({}), None)
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='running',started_at=10 WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    let attempt = store.create_attempt(&id, "running", &json!({})).unwrap();
    (id, attempt)
}

/// A spawned child row snapshot.
fn record(id: &str, native: &str, parent: Option<&str>, depth: u8) -> SubagentRecord {
    SubagentRecord {
        id: id.into(),
        harness: "codex".into(),
        native_ref: native.into(),
        parent: parent.map(str::to_owned),
        depth,
        kind: "spawn".into(),
        spawn_ref: Some("call-1".into()),
        label: Some("reviewer".into()),
        role: None,
        model: Some("gpt-5.5".into()),
        effort: Some("high".into()),
        history: "fresh".into(),
        fork_turns: None,
        background: None,
        task: Some("review the diff".into()),
        task_complete: Some(true),
        status: "running".into(),
        status_reason: None,
        started_at: 20.0,
        last_activity_at: 20.0,
        active_seconds: None,
        turn_count: 0,
        final_answer: None,
        final_answer_complete: None,
        usage: None,
        transcript_complete: Some(true),
        at: 20.0,
    }
}

/// A turn sample.
fn sample(at: f64, used: i64) -> ContextSample {
    ContextSample {
        at,
        kind: "turn".into(),
        used_tokens: Some(used),
        window_tokens: Some(1000),
        compact_limit_tokens: Some(900),
        pre_compaction_tokens: None,
        trigger: None,
        source: "codex_token_usage".into(),
    }
}

/// Inserts one transcript row, optionally owned by a subagent.
fn message(store: &mut Store, id: &AgentId, attempt: &str, text: &str, subagent: Option<&str>) {
    let fragment = JournalFragment::Message {
        role: "assistant".into(),
        content: text.into(),
        content_complete: true,
        name: None,
        raw_ref: None,
        attempt: Some(attempt.into()),
        error: None,
        turn_ref: None,
        parent_ref: None,
        subagent: subagent.map(str::to_owned),
    };
    store.append_fragment(id, &fragment).unwrap();
}

fn status_of(store: &Store, id: &str) -> (String, Option<String>, bool) {
    store
        .conn
        .query_row(
            "SELECT status,status_reason,terminal FROM subagents WHERE id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}

/// Upserts are idempotent per (attempt, native_ref), keep stored task and
/// answer when omitted, refuse changed identity, wrong depth and foreign
/// parents, and the schema enforces terminal/finished consistency.
#[test]
fn upsert_identity_depth_and_constraints() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    let child = record("sa-01", "thread-c", None, 1);
    assert!(store.upsert_subagent(&id, &attempt, &child).unwrap());
    assert!(store.upsert_subagent(&id, &attempt, &child).unwrap());
    let mut update = child.clone();
    update.task = None;
    update.status = "completed".into();
    update.final_answer = Some("3 findings".into());
    update.final_answer_complete = Some(true);
    update.turn_count = 1;
    update.at = 30.0;
    assert!(store.upsert_subagent(&id, &attempt, &update).unwrap());
    let (task, answer, turns): (String, String, u32) = store
        .conn
        .query_row(
            "SELECT task,final_answer,turn_count FROM subagents WHERE id='sa-01'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        (task.as_str(), answer.as_str(), turns),
        ("review the diff", "3 findings", 1)
    );
    let mut renamed = child.clone();
    renamed.id = "sa-02".into();
    assert!(matches!(
        store.upsert_subagent(&id, &attempt, &renamed),
        Err(Error::Conflict)
    ));
    // Grandchild depth must follow its parent.
    assert!(
        store
            .upsert_subagent(&id, &attempt, &record("sa-03", "g", Some("sa-01"), 3))
            .is_err()
    );
    assert!(
        store
            .upsert_subagent(&id, &attempt, &record("sa-03", "g", Some("sa-01"), 2))
            .unwrap()
    );
    // Root children have depth 1 and no parent; ids are closed.
    assert!(
        store
            .upsert_subagent(&id, &attempt, &record("sa-04", "h", None, 2))
            .is_err()
    );
    assert!(
        store
            .upsert_subagent(&id, &attempt, &record("bad", "h", None, 1))
            .is_err()
    );
    let mut multiline = record("sa-05", "h", None, 1);
    multiline.label = Some("a\nb".into());
    assert!(store.upsert_subagent(&id, &attempt, &multiline).is_err());
    // Another attempt of another execution cannot be named.
    let (other, other_attempt) = execution(&home, &mut store);
    assert!(
        store
            .upsert_subagent(&other, &attempt, &record("sa-06", "x", None, 1))
            .is_err()
    );
    assert!(
        store
            .upsert_subagent(&id, &other_attempt, &record("sa-06", "x", None, 1))
            .is_err()
    );
    assert!(
        store
            .conn
            .execute("UPDATE subagents SET terminal=1 WHERE id='sa-01'", [])
            .is_err()
    );
    assert!(
        store
            .conn
            .execute("UPDATE subagents SET depth=17 WHERE id='sa-01'", [])
            .is_err()
    );
}

/// A shutdown observation closes the row; a closed row ignores later writes.
#[test]
fn shutdown_closes_and_later_writes_are_ignored() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    let mut child = record("sa-0a", "t", None, 1);
    store.upsert_subagent(&id, &attempt, &child).unwrap();
    child.status = "shutdown".into();
    child.status_reason = Some("closed".into());
    child.at = 40.0;
    assert!(store.upsert_subagent(&id, &attempt, &child).unwrap());
    assert_eq!(
        status_of(&store, "sa-0a"),
        ("shutdown".into(), Some("closed".into()), true)
    );
    child.status = "running".into();
    child.status_reason = None;
    assert!(!store.upsert_subagent(&id, &attempt, &child).unwrap());
    assert!(
        !store
            .record_context_sample(&id, &attempt, Some("sa-0a"), &sample(41.0, 5))
            .unwrap()
    );
}

/// The attempt and terminal triggers orphan running rows with the closure
/// reason and keep other observed states; Run never infers completion.
#[test]
fn closure_triggers_record_reasons() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    store
        .upsert_subagent(&id, &attempt, &record("sa-11", "a", None, 1))
        .unwrap();
    let mut done = record("sa-12", "b", None, 1);
    done.status = "completed".into();
    store.upsert_subagent(&id, &attempt, &done).unwrap();
    store
        .conn
        .execute("UPDATE attempts SET finished_at=50 WHERE id=?", [&attempt])
        .unwrap();
    assert_eq!(
        status_of(&store, "sa-11"),
        ("orphaned".into(), Some("root_exited".into()), true)
    );
    assert_eq!(status_of(&store, "sa-12"), ("completed".into(), None, true));
    // Execution-level closure: a lost supervisor.
    let (lost, lost_attempt) = execution(&home, &mut store);
    store
        .upsert_subagent(&lost, &lost_attempt, &record("sa-13", "c", None, 1))
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='lost',finished_at=60 WHERE id=?",
            [lost.as_str()],
        )
        .unwrap();
    assert_eq!(
        status_of(&store, "sa-13"),
        ("orphaned".into(), Some("supervisor_lost".into()), true)
    );
    let finished: f64 = store
        .conn
        .query_row(
            "SELECT finished_at FROM subagents WHERE id='sa-13'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(finished, 60.0);
    let (cancelled, cancelled_attempt) = execution(&home, &mut store);
    store
        .upsert_subagent(
            &cancelled,
            &cancelled_attempt,
            &record("sa-14", "d", None, 1),
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='cancelled',finished_at=70 WHERE id=?",
            [cancelled.as_str()],
        )
        .unwrap();
    assert_eq!(
        status_of(&store, "sa-14"),
        ("orphaned".into(), Some("cancelled".into()), true)
    );
}

/// Summary, root context, tree order, history and hidden kinds.
#[test]
fn reads_summarize_tree_context_and_history() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    // No evidence: tracking unavailable and no list field.
    assert_eq!(store.subagent_summary(&id).unwrap().tracking, "unavailable");
    assert!(store.agent_view_at(&id, 100.0).unwrap().subagents.is_none());
    store
        .append_event(
            &id,
            agent_run_domain::subagents::TRACKING_EVENT,
            &json!({}),
            Some(&attempt),
        )
        .unwrap();
    let summary = store.subagent_summary(&id).unwrap();
    assert_eq!((summary.tracking.as_str(), summary.total), ("codex_v1", 0));
    let mut a = record("sa-21", "a", None, 1);
    a.usage = Some(SubagentUsage {
        input_tokens: Some(100),
        output_tokens: Some(10),
        total_tokens: Some(110),
        source: "token_usage_updated".into(),
        ..SubagentUsage::default()
    });
    store.upsert_subagent(&id, &attempt, &a).unwrap();
    let mut b = record("sa-22", "b", None, 1);
    b.started_at = 25.0;
    b.status = "completed".into();
    store.upsert_subagent(&id, &attempt, &b).unwrap();
    let mut grand = record("sa-23", "g", Some("sa-21"), 2);
    grand.started_at = 30.0;
    store.upsert_subagent(&id, &attempt, &grand).unwrap();
    let mut review = record("sa-24", "r", None, 1);
    review.kind = "review".into();
    store.upsert_subagent(&id, &attempt, &review).unwrap();
    store
        .record_context_sample(&id, &attempt, None, &sample(31.0, 250))
        .unwrap();
    let mut compaction = sample(32.0, 0);
    compaction.kind = "compaction".into();
    compaction.used_tokens = None;
    compaction.source = "codex_compacted".into();
    store
        .record_context_sample(&id, &attempt, None, &compaction)
        .unwrap();
    store
        .record_context_sample(&id, &attempt, Some("sa-21"), &sample(33.0, 400))
        .unwrap();
    assert!(
        store
            .record_context_sample(&id, &attempt, Some("sa-99"), &sample(33.0, 1))
            .is_err()
    );
    let summary = store.subagent_summary(&id).unwrap();
    assert_eq!(
        (summary.total, summary.active, summary.max_depth),
        (3, 2, 2)
    );
    assert_eq!(summary.usage.total_tokens, Some(110));
    assert!(!summary.usage.complete);
    let view = store.agent_view_at(&id, 100.0).unwrap();
    assert_eq!(view.subagents.unwrap().total, 3);
    let context = view.context.unwrap();
    assert_eq!(
        (
            context.used_tokens,
            context.window_tokens,
            context.free_tokens
        ),
        (None, Some(1000), None)
    );
    assert_eq!(context.used_pct, None);
    assert_eq!(context.source, "codex_compacted");
    assert_eq!(context.observed_at, 32.0);
    assert_eq!(context.compactions, 1);
    assert_eq!(context.compact_limit_tokens, Some(900));
    let request = |history: bool, hidden: bool| SubagentsRequest {
        agent_id: id.clone(),
        sequence: None,
        include_history: history,
        include_hidden: hidden,
        limit: None,
    };
    let tree = store.subagents_view(&request(false, false)).unwrap();
    let order: Vec<_> = tree.items.iter().map(|i| i.subagent_id.as_str()).collect();
    assert_eq!(order, ["sa-21", "sa-23", "sa-22"]);
    assert_eq!(
        tree.items[0].context.as_ref().unwrap().used_tokens,
        Some(400)
    );
    assert!(tree.items[0].context_history.is_none());
    assert_eq!(tree.root.context.as_ref(), Some(&context));
    let full = store.subagents_view(&request(true, true)).unwrap();
    assert_eq!(full.items.len(), 4);
    let history = full.root.context_history.as_ref().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].used_tokens, Some(250));
    assert_eq!(history[1].kind, "compaction");
    assert_eq!(history[1].used_tokens, None);
    store
        .record_context_sample(&id, &attempt, None, &sample(34.0, 100))
        .unwrap();
    let fresh = store.root_context(&id).unwrap().unwrap();
    assert_eq!((fresh.used_tokens, fresh.used_pct), (Some(100), Some(10.0)));
    assert_eq!(full.items[0].context_history.as_ref().unwrap().len(), 1);
    assert!(matches!(
        store.subagents_view(&SubagentsRequest {
            sequence: Some(9),
            ..request(false, false)
        }),
        Err(Error::NotFound(_))
    ));
    assert!(
        store
            .subagents_view(&SubagentsRequest {
                limit: Some(0),
                ..request(false, false)
            })
            .is_err()
    );
}

/// Root-only samples use the existing inventory and tree contract without child tracking.
#[test]
fn opencode_root_context_without_subagents_survives_completion() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    let mut root = sample(31.0, 0);
    root.source = "opencode_message_usage".into();
    root.window_tokens = None;
    root.compact_limit_tokens = None;
    assert!(
        store
            .record_context_sample(&id, &attempt, None, &root)
            .unwrap()
    );
    store
        .conn
        .execute(
            "UPDATE agents SET status='succeeded',finished_at=32 WHERE id=?",
            [id.as_str()],
        )
        .unwrap();

    let status = store.agent_view_at(&id, 100.0).unwrap();
    assert!(status.subagents.is_none());
    let context = status.context.unwrap();
    assert_eq!(context.used_tokens, Some(0));
    assert_eq!(context.source, "opencode_message_usage");
    assert_eq!(context.window_tokens, None);
    assert_eq!(context.used_pct, None);
    let tree = store
        .subagents_view(&SubagentsRequest {
            agent_id: id,
            sequence: Some(1),
            include_history: true,
            include_hidden: false,
            limit: None,
        })
        .unwrap();
    assert_eq!(tree.tracking, "unavailable");
    assert!(tree.items.is_empty());
    assert_eq!(tree.root.context, Some(context));
    assert_eq!(tree.root.context_history.unwrap().len(), 1);
}

/// Retained fallback accepts the root's last usage and skips foreign, malformed,
/// and cumulative-only events even if they are newer.
#[test]
fn completed_root_context_requires_owned_non_cumulative_usage() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    store.bind_attempt(&attempt);
    store.runtime_session(&id, "fixture-root").unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='succeeded',finished_at=90 WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    let kind = "thread/tokenUsage/updated";
    store
        .event(&id, "native_turn_started", &json!({"turn":"t"}))
        .unwrap();
    let update = |thread| {
        json!({"threadId":thread,"turnId":"t","tokenUsage":{
            "last":{"inputTokens":120,"outputTokens":5},"total":{"totalTokens":9999},
            "modelContextWindow":1000,
        }})
    };
    store.event(&id, kind, &update("foreign")).unwrap();
    store
        .event(
            &id,
            kind,
            &json!({"tokenUsage":{"last":{"totalTokens":42}}}),
        )
        .unwrap();
    store
        .event(
            &id,
            "runtime_result",
            &json!({"usage":{"input_tokens":800,"output_tokens":100}}),
        )
        .unwrap();
    assert_eq!(store.root_context(&id).unwrap(), None);
    store.event(&id, kind, &update("fixture-root")).unwrap();
    store.event(&id, kind, &update("foreign")).unwrap();
    store.event(&id, kind, &json!({"threadId":"fixture-root","tokenUsage":{"total":{"totalTokens":9999},"modelContextWindow":1000}})).unwrap();
    store
        .event(
            &id,
            kind,
            &json!({"threadId":"fixture-root","tokenUsage":{"last":{"totalTokens":-1}}}),
        )
        .unwrap();
    let context = store.agent_view_at(&id, 100.0).unwrap().context.unwrap();
    assert_eq!(context.used_tokens, Some(125));
    assert_eq!(context.window_tokens, Some(1000));
    assert_eq!(context.used_pct, Some(12.5));
    assert_eq!(context.compact_limit_tokens, None);
    let legacy = json!({"threadId":"fixture-root","turnId":"t"});
    let modern = json!({"threadId":"fixture-root","turnId":"t","item":{"type":"contextCompaction","id":"c"}});
    store.event(&id, "thread/compacted", &legacy).unwrap();
    let compacted = store.root_context(&id).unwrap().unwrap();
    assert_eq!(
        (
            compacted.used_tokens,
            compacted.used_pct,
            compacted.compactions
        ),
        (None, None, 1)
    );

    store.event(&id, kind, &update("fixture-root")).unwrap();
    store.event(&id, "item/completed", &modern).unwrap();
    store
        .event(&id, "worker_turn_phase_v1", &json!({"phase":"idle"}))
        .unwrap();
    store.event(&id, kind, &json!({"threadId":"fixture-root","turnId":"t","tokenUsage":{"last":{"totalTokens":999}}})).unwrap();
    store
        .event(&id, "native_turn_started", &json!({"turn":"next"}))
        .unwrap();
    store.event(&id, kind, &json!({"threadId":"fixture-root","turnId":"t","tokenUsage":{"last":{"totalTokens":999}}})).unwrap();
    store.event(&id, "item/completed", &json!({"threadId":"foreign","turnId":"next","item":{"type":"contextCompaction","id":"foreign"}})).unwrap();
    assert_eq!(
        store
            .root_context(&id)
            .unwrap()
            .as_ref()
            .unwrap()
            .used_tokens,
        Some(125)
    );
    store.event(&id, "item/completed", &json!({"threadId":"fixture-root","turnId":"next","item":{"type":"contextCompaction","id":"new"}})).unwrap();
    let context = store.root_context(&id).unwrap().unwrap();
    assert_eq!(
        (context.used_tokens, context.used_pct, context.compactions),
        (None, None, 2)
    );
    let tree = store
        .subagents_view(&SubagentsRequest {
            agent_id: id,
            sequence: Some(1),
            include_history: false,
            include_hidden: false,
            limit: None,
        })
        .unwrap();
    assert_eq!(tree.root.context, Some(context));
}

/// Current root context drops earlier attempts and same-attempt rebindings,
/// while keeping all typed samples addressable as execution history.
#[test]
fn root_context_follows_latest_attempt_and_binding_without_erasing_history() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, first) = execution(&home, &mut store);
    store.bind_attempt(&first);
    store.runtime_session(&id, "fixture-root").unwrap();
    let history = |store: &Store| {
        store
            .subagents_view(&SubagentsRequest {
                agent_id: id.clone(),
                sequence: Some(1),
                include_history: true,
                include_hidden: false,
                limit: None,
            })
            .unwrap()
            .root
            .context_history
            .unwrap()
    };
    let after_binding = |store: &Store, offset: f64| {
        let binding_at: f64 = store.conn.query_row(
            "SELECT at FROM events WHERE agent_id=? AND kind='runtime_session' ORDER BY seq DESC LIMIT 1",
            [id.as_str()],
            |row| row.get(0),
        ).unwrap();
        sample(binding_at + offset, 125)
    };
    store
        .record_context_sample(&id, &first, None, &after_binding(&store, 0.0))
        .unwrap();
    assert_eq!(
        store.root_context(&id).unwrap().unwrap().used_tokens,
        Some(125)
    );
    store.finish_attempt(&id, &first, "failed").unwrap();
    let second = store.create_attempt(&id, "running", &json!({})).unwrap();
    store.bind_attempt(&second);
    assert_eq!(store.root_context(&id).unwrap(), None);
    store.runtime_session(&id, "fixture-root").unwrap();
    store
        .record_context_sample(&id, &second, None, &after_binding(&store, 0.0))
        .unwrap();
    store.runtime_session(&id, "fixture-root").unwrap();
    assert_eq!(
        store.root_context(&id).unwrap().unwrap().used_tokens,
        Some(125)
    );

    for session in ["other-root", "fixture-root"] {
        store.runtime_session(&id, session).unwrap();
        // Deterministically move the rebind boundary beyond the earlier sample.
        store.conn.execute(
            "UPDATE events SET at=at+1 WHERE seq=(SELECT MAX(seq) FROM events WHERE agent_id=? AND kind='runtime_session')",
            [id.as_str()],
        ).unwrap();
        assert_eq!(store.root_context(&id).unwrap(), None);
    }
    assert_eq!(history(&store).len(), 2);
    store
        .record_context_sample(&id, &second, None, &after_binding(&store, 0.0))
        .unwrap();
    assert_eq!(
        store.root_context(&id).unwrap().unwrap().used_tokens,
        Some(125)
    );
}

/// Default transcripts exclude subagent and Claude parent-tool rows; an id
/// selects one subagent and `*` tags every row. Exact export follows the
/// same selection.
#[test]
fn transcript_selection_and_exact_export() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    store
        .upsert_subagent(&id, &attempt, &record("sa-31", "a", None, 1))
        .unwrap();
    message(&mut store, &id, &attempt, "root says", None);
    message(&mut store, &id, &attempt, "child says", Some("sa-31"));
    store
        .conn
        .execute(
            "INSERT INTO messages(agent_id,attempt_id,at,role,content,root_agent_id,parent_tool_ref) \
             VALUES(?1,?2,0,'assistant','claude child',?1,'toolu_1')",
            params![id.as_str(), attempt],
        )
        .unwrap();
    let contents = |page: &serde_json::Value| -> Vec<String> {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["content"].as_str().unwrap().to_owned())
            .collect()
    };
    let root = store.transcript(&id, 0, 100).unwrap();
    assert_eq!(contents(&root), ["root says"]);
    assert!(root["messages"][0].get("subagent_id").is_none());
    let one = store
        .transcript_subagents(&id, 0, 100, false, &SubagentSelector::One("sa-31".into()))
        .unwrap();
    assert_eq!(contents(&one), ["child says"]);
    let all = store
        .transcript_subagents(&id, 0, 100, true, &SubagentSelector::All)
        .unwrap();
    assert_eq!(contents(&all).len(), 3);
    assert_eq!(all["messages"][1]["subagent_id"], "sa-31");
    assert!(all["messages"][0]["subagent_id"].is_null());
    let blocks = store
        .transcript_query(
            &id,
            &TranscriptQuery {
                view: TranscriptView::Blocks,
                subagent_id: Some("sa-31".into()),
                ..TranscriptQuery::default()
            },
            false,
        )
        .unwrap();
    assert_eq!(contents(&blocks), ["child says"]);
    assert_eq!(blocks["messages"][0]["subagent_id"], "sa-31");
    assert!(
        store
            .transcript_query(
                &id,
                &TranscriptQuery {
                    subagent_id: Some("thread-1".into()),
                    ..TranscriptQuery::default()
                },
                false,
            )
            .is_err()
    );
    // The writer refuses malformed attribution and rows without an attempt.
    let bad = JournalFragment::Message {
        role: "assistant".into(),
        content: "x".into(),
        content_complete: true,
        name: None,
        raw_ref: None,
        attempt: None,
        error: None,
        turn_ref: None,
        parent_ref: None,
        subagent: Some("sa-31".into()),
    };
    assert!(store.append_fragment(&id, &bad).is_err());
}

/// Combined run statistics include subagent usage; the root-only part stays
/// derivable, and a root counter the harness did not report stays unknown.
#[test]
fn run_stats_combine_subagent_usage() {
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    store
        .append_event(
            &id,
            "thread/tokenUsage/updated",
            &json!({"tokenUsage":{"total":{"inputTokens":1000,"outputTokens":100,"totalTokens":1100}}}),
            Some(&attempt),
        )
        .unwrap();
    let mut child = record("sa-41", "a", None, 1);
    child.usage = Some(SubagentUsage {
        input_tokens: Some(500),
        output_tokens: Some(50),
        cache_read_tokens: Some(7),
        total_tokens: Some(550),
        source: "token_usage_updated".into(),
        ..SubagentUsage::default()
    });
    store.upsert_subagent(&id, &attempt, &child).unwrap();
    let row = agent_run_store::run_stats::project(&store.conn, &id, 99.0).unwrap();
    assert_eq!(row.input_tokens, Some(1500.0));
    assert_eq!(row.output_tokens, Some(150.0));
    assert_eq!(row.total_tokens, Some(1650.0));
    assert_eq!(row.cache_read_tokens, None);
    store
        .conn
        .execute(
            "INSERT INTO run_stats(agent_id,runtime,model,profile,status,input_tokens,output_tokens,total_tokens,usage_source,recorded_at) \
             VALUES(?,'codex','m','p','succeeded',1500,150,1650,'token_usage_updated',99)",
            [id.as_str()],
        )
        .unwrap();
    let root = store.root_usage(&id).unwrap().unwrap();
    assert_eq!(
        (root.input_tokens, root.output_tokens, root.total_tokens),
        (Some(1000), Some(100), Some(1100))
    );
    let view = store.agent_view_at(&id, 100.0).unwrap();
    assert_eq!(view.usage.unwrap().total_tokens, Some(1650));
    assert_eq!(view.usage_root.unwrap().total_tokens, Some(1100));
}

/// The root's first finish is refused while a spawned subagent runs; review
/// threads and finished children do not block it.
#[test]
fn root_finish_waits_for_running_subagents() {
    use agent_run_domain::worker::{FinishGuard, FinishRequest, FinishStatus};
    const TOKEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let home = tempfile::tempdir().unwrap();
    let mut store = agent_run_store::fixture::initialize(home.path()).unwrap();
    let run: AgentId = "ag-20261010-000000-0123456789".parse().unwrap();
    store.conn.execute("INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,config_revision,root_agent_id) VALUES(?,'codex','fixture','review','task','task','/tmp',?,'running',100,'fixture',?)",
        params![run.as_str(),json!({"runtime":"codex","model":"fixture","profile":"review","task":"task","workdir":"/tmp","explicit_finish":true}).to_string(),run.as_str()]).unwrap();
    store.conn.execute("INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active) VALUES('attempt',?,1,'running','{}',100,1)",[run.as_str()]).unwrap();
    store
        .issue_worker_capability(&run, "attempt", TOKEN, 100.0)
        .unwrap();
    store
        .begin_worker_lifecycle(&run, "attempt", 100.0)
        .unwrap();
    let mut child = record("sa-51", "a", None, 1);
    store.upsert_subagent(&run, "attempt", &child).unwrap();
    let mut review = record("sa-52", "r", None, 1);
    review.kind = "review".into();
    store.upsert_subagent(&run, "attempt", &review).unwrap();
    let report = FinishRequest {
        summary: "Verified final summary".into(),
        status: FinishStatus::Done,
        ..Default::default()
    };
    let refused = store
        .accept_worker_finish(&run, "attempt", TOKEN, &report, 101.0, FinishGuard::Clean)
        .unwrap_err();
    let text = refused.to_string();
    assert!(
        text.contains("1 spawned subagent(s) still running"),
        "{text}"
    );
    assert!(text.contains("reviewer (sa-51)"), "{text}");
    assert!(!text.contains("sa-52"));
    assert!(store.worker_finish_intent(&run, false).unwrap().is_none());
    child.status = "completed".into();
    child.at = 102.0;
    store.upsert_subagent(&run, "attempt", &child).unwrap();
    assert!(
        !store
            .accept_worker_finish(&run, "attempt", TOKEN, &report, 103.0, FinishGuard::Clean)
            .unwrap()
            .duplicate
    );
}

/// Retention removes subagent messages, samples and rows with the execution,
/// with foreign keys enforced.
#[test]
fn retention_expires_subagent_rows() {
    use agent_run_store::retention::HISTORY_SECONDS;
    const NOW: f64 = 1_800_000_000.0;
    let home = common::Home::new();
    let mut store = home.store();
    let (id, attempt) = execution(&home, &mut store);
    store
        .upsert_subagent(&id, &attempt, &record("sa-61", "a", None, 1))
        .unwrap();
    store
        .upsert_subagent(&id, &attempt, &record("sa-62", "g", Some("sa-61"), 2))
        .unwrap();
    store
        .record_context_sample(&id, &attempt, Some("sa-62"), &sample(21.0, 3))
        .unwrap();
    store
        .record_context_sample(&id, &attempt, None, &sample(21.0, 3))
        .unwrap();
    message(&mut store, &id, &attempt, "child", Some("sa-62"));
    store
        .conn
        .execute(
            "UPDATE agents SET status='succeeded',created_at=?1,finished_at=?1 WHERE id=?2",
            params![NOW - HISTORY_SECONDS - 100.0, id.as_str()],
        )
        .unwrap();
    for _ in 0..8 {
        if store.prune_history(NOW).unwrap() == 0 {
            break;
        }
    }
    for table in [
        "agents",
        "messages",
        "subagents",
        "context_samples",
        "attempts",
    ] {
        let count: i64 = store
            .conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0, "leftover in {table}");
    }
    let violations: i64 = store
        .conn
        .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(violations, 0);
}

/// Both new rows are wire-decodable supervisor operations with stable ids
/// whose canonical bytes and digest survive the wire.
#[test]
fn new_operations_round_trip_the_wire() {
    use agent_run_domain::storage::{MonoDeadline, OperationId, ProducerId, ProducerKind};
    let execution: AgentId = "ag-20261011-000000-0000000001".parse().unwrap();
    let ops = [
        RemoteOp::from(SubagentUpsert {
            execution: execution.clone(),
            attempt: "attempt".into(),
            record: Box::new(record("sa-71", "a", None, 1)),
        }),
        RemoteOp::from(RecordContextSample {
            execution: execution.clone(),
            attempt: "attempt".into(),
            subagent: None,
            sample: sample(1.0, 2),
        }),
    ];
    for (index, (op, wire)) in ops.into_iter().zip([143u16, 144]).enumerate() {
        assert_eq!(op.kind().wire_id(), wire);
        let envelope = WriteEnvelope::new(
            OperationId::new("boot-test", index as u64 + 1),
            ProducerId {
                kind: ProducerKind::Supervisor,
                scope: Some(execution.to_string()),
                instance: "instance-1".into(),
            },
            index as u64 + 1,
            MonoDeadline {
                boot_id: "boot-test".into(),
                ns: u64::MAX / 2,
            },
            op,
        )
        .unwrap();
        let (kind, bytes) = envelope.to_wire();
        assert_eq!(kind, wire);
        let decoded = WriteEnvelope::from_wire(kind, bytes).unwrap();
        assert_eq!(decoded.header().digest, envelope.header().digest);
        assert_eq!(decoded.decode().unwrap().kind().wire_id(), wire);
    }
}

/// Claude Code rows (claude_v1): a running background child blocks the
/// root's finish exactly like a Codex child (and so refuses a `finish` the
/// child itself sends, which reaches the broker with no subagent identity),
/// its message-summed usage joins the combined totals, and the summary
/// names the Claude tracker.
#[test]
fn claude_rows_block_finish_count_usage_and_name_tracking() {
    use agent_run_domain::worker::{FinishGuard, FinishRequest, FinishStatus};
    const TOKEN: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let home = tempfile::tempdir().unwrap();
    let mut store = agent_run_store::fixture::initialize(home.path()).unwrap();
    let run: AgentId = "ag-20261211-000000-0123456789".parse().unwrap();
    store.conn.execute("INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,config_revision,root_agent_id) VALUES(?,'claude','sonnet','review','task','task','/tmp',?,'running',100,'fixture',?)",
        params![run.as_str(),json!({"runtime":"claude","model":"sonnet","profile":"review","task":"task","workdir":"/tmp","explicit_finish":true}).to_string(),run.as_str()]).unwrap();
    store.conn.execute("INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active) VALUES('attempt',?,1,'running','{}',100,1)",[run.as_str()]).unwrap();
    store
        .issue_worker_capability(&run, "attempt", TOKEN, 100.0)
        .unwrap();
    store
        .begin_worker_lifecycle(&run, "attempt", 100.0)
        .unwrap();
    store
        .append_event(
            &run,
            agent_run_domain::subagents::TRACKING_EVENT,
            &json!({"tracking": agent_run_domain::subagents::TRACKING_CLAUDE_V1}),
            Some("attempt"),
        )
        .unwrap();
    let mut child = record("sa-61", "toolu_child", None, 1);
    child.harness = "claude".into();
    child.label = Some("probe child".into());
    child.background = Some(true);
    store.upsert_subagent(&run, "attempt", &child).unwrap();
    let report = FinishRequest {
        summary: "Verified final summary".into(),
        status: FinishStatus::Done,
        ..Default::default()
    };
    let text = store
        .accept_worker_finish(&run, "attempt", TOKEN, &report, 101.0, FinishGuard::Clean)
        .unwrap_err()
        .to_string();
    assert!(text.contains("probe child (sa-61)"), "{text}");
    assert!(text.contains("report to your parent agent"), "{text}");
    assert_eq!(
        store.subagent_summary(&run).unwrap().tracking,
        agent_run_domain::subagents::TRACKING_CLAUDE_V1
    );

    store
        .append_event(
            &run,
            "runtime_result",
            &json!({"usage":{"input_tokens":10,"output_tokens":20,"cache_read_input_tokens":300,
                "cache_creation_input_tokens":40}}),
            Some("attempt"),
        )
        .unwrap();
    child.status = "completed".into();
    child.at = 102.0;
    child.usage = Some(SubagentUsage {
        input_tokens: Some(6),
        output_tokens: Some(6),
        cache_read_tokens: Some(9919),
        cache_write_tokens: Some(5866),
        total_tokens: Some(15797),
        source: "claude_tool_result".into(),
        ..SubagentUsage::default()
    });
    store.upsert_subagent(&run, "attempt", &child).unwrap();
    let row = agent_run_store::run_stats::project(&store.conn, &run, 103.0).unwrap();
    assert_eq!(row.input_tokens, Some(16.0));
    assert_eq!(row.output_tokens, Some(26.0));
    assert_eq!(row.cache_read_tokens, Some(10219.0));
    assert_eq!(row.cache_write_tokens, Some(5906.0));
    let summary = store.subagent_summary(&run).unwrap();
    assert_eq!((summary.total, summary.active), (1, 0));
    assert_eq!(summary.usage.total_tokens, Some(15797));
    assert!(
        !store
            .accept_worker_finish(&run, "attempt", TOKEN, &report, 104.0, FinishGuard::Clean)
            .unwrap()
            .duplicate
    );
}
