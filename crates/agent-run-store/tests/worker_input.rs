//! Durable behavior of instructions addressed to a live worker.
use crate::common;

use agent_run_domain::{
    Error,
    bridge::BridgeOwner,
    domain::{AgentId, Outcome},
    worker::{FinishGuard, FinishRequest, FinishStatus},
};
use agent_run_store::{
    Store,
    worker_input::{
        self, BridgeEnd, InputChange, InputDelivery, InputKind, InputTarget, InputWait, OpenWrite,
        WriteRefusal, WriteStart, event_id, scope,
    },
};
use serde_json::{Value, json};

/// Admits one execution and records the input route its launch would fix.
fn launched(home: &common::Home, route: Option<&str>) -> (Store<'static>, AgentId) {
    let mut store = home.store();
    let mut request = home.request();
    request.explicit_finish = true;
    let (id, _) = store
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    if let Some(route) = route {
        store
            .event(&id, worker_input::ROUTE_EVENT, &json!({"route":route}))
            .unwrap();
    }
    (store, id)
}

/// A steer payload with a retry identity.
fn steer(text: &str) -> Value {
    json!({"text":text,"request_id":"retry-1"})
}

/// Number of commands stored for one execution.
fn commands(store: &Store, id: &AgentId) -> i64 {
    store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM commands WHERE agent_id=?",
            [id.as_str()],
            |row| row.get(0),
        )
        .unwrap()
}

/// A caller that lost the reply repeats the call and gets the same command,
/// with its state at that moment, also after the worker has ended.
#[test]
fn repeated_request_returns_the_first_command() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("direct"));
    let first = store.enqueue(&id, "steer", &steer("go on")).unwrap();
    assert_eq!(
        first,
        json!({"command_id":first["command_id"],"agent_id":id,"kind":"steer","state":"pending","route":"direct"})
    );
    assert_eq!(store.enqueue(&id, "steer", &steer("go on")).unwrap(), first);

    let (command, _, _) = store.claim_command(&id).unwrap().unwrap();
    store
        .complete_command(&id, command, &json!({"accepted":true}))
        .unwrap();
    store
        .finish(&id, &Outcome::failure("fixture"), None, None)
        .unwrap();
    let repeated = store.enqueue(&id, "steer", &steer("go on")).unwrap();
    assert_eq!(repeated["command_id"], first["command_id"]);
    assert_eq!(repeated["state"], "completed");
    assert_eq!(repeated["result"], json!({"accepted":true}));
    assert_eq!(commands(&store, &id), 1);
}

/// A repeat after a resume finds the instruction the earlier execution got, on
/// the direct route too; another text under the same identity still conflicts.
#[test]
fn repeated_request_finds_the_instruction_of_an_earlier_execution() {
    for route in ["direct", "bridge"] {
        let home = common::Home::new();
        let (mut store, first) = launched(&home, Some(route));
        let receipt = store.enqueue(&first, "steer", &steer("go on")).unwrap();
        store
            .finish(&first, &Outcome::failure("fixture"), None, None)
            .unwrap();
        let mut parent = first.clone();
        for sequence in [2, 3] {
            let id = launched(&home, Some(route)).1;
            store
                .conn
                .execute(
                    "UPDATE agents SET root_agent_id=?,parent_agent_id=?,sequence=? WHERE id=?",
                    rusqlite::params![first.as_str(), parent.as_str(), sequence, id.as_str()],
                )
                .unwrap();
            parent = id;
        }
        let repeated = store.enqueue(&parent, "steer", &steer("go on")).unwrap();
        assert_eq!(repeated["command_id"], receipt["command_id"], "{route}");
        assert_eq!(repeated["agent_id"], json!(first), "{route}");
        assert_eq!(commands(&store, &parent), 0);
        let error = store.enqueue(&parent, "steer", &steer("stop")).unwrap_err();
        assert_eq!(error.machine_code().as_str(), "RequestConflict");
    }
}

/// One retry identity never covers two different texts.
#[test]
fn repeated_request_with_other_text_conflicts() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, None);
    store.enqueue(&id, "steer", &steer("go on")).unwrap();
    let error = store.enqueue(&id, "steer", &steer("stop")).unwrap_err();
    assert_eq!(error.machine_code().as_str(), "RequestConflict");
    assert_eq!(commands(&store, &id), 1);
}

/// Calls without a retry identity stay independent instructions.
#[test]
fn unkeyed_steers_stay_separate() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, None);
    for _ in 0..2 {
        let receipt = store
            .enqueue(&id, "steer", &json!({"text":"go on"}))
            .unwrap();
        assert_eq!(
            receipt["route"],
            Value::Null,
            "launch has not fixed a route"
        );
    }
    assert_eq!(commands(&store, &id), 2);
}

/// Text Bridge cannot carry is refused before it is stored, and only on that route.
#[test]
fn bridge_route_refuses_text_bridge_cannot_carry() {
    let home = common::Home::new();
    let long = "x".repeat(worker_input::BRIDGE_TEXT_BYTES + 1);
    let (mut store, id) = launched(&home, Some("bridge"));
    for (text, part) in [
        (long.as_str(), "64 KiB"),
        ("bell \u{7}", "control characters"),
    ] {
        let error = store
            .enqueue(&id, "steer", &json!({"text":text}))
            .unwrap_err();
        assert_eq!(error.machine_code().as_str(), "ValidationError");
        assert!(error.to_string().contains(part), "{error}");
    }
    assert_eq!(commands(&store, &id), 0);
    store
        .enqueue(&id, "steer", &json!({"text":"a\tb\r\nc"}))
        .unwrap();

    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("direct_no_carrier"));
    store.enqueue(&id, "steer", &json!({"text":long})).unwrap();
}

/// Moves an execution to a running attempt that expects an explicit finish.
fn run(store: &mut Store, id: &AgentId, attempt: &str) {
    store
        .conn
        .execute(
            "INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,ownership_active) \
             VALUES(?,?,1,'running','{}',100,1)",
            [attempt, id.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='running' WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    store
        .issue_worker_capability(id, attempt, TOKEN, 100.)
        .unwrap();
    store.begin_worker_lifecycle(id, attempt, 100.).unwrap();
}

/// Fixture worker capability.
const TOKEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// Enqueues, claims and hands over one steer; returns its command id.
fn handed(store: &mut Store, id: &AgentId, text: &str) -> i64 {
    store.enqueue(id, "steer", &json!({"text":text})).unwrap();
    let (command, _, _) = store.claim_command(id).unwrap().unwrap();
    assert!(
        store
            .hand_over_command(id, command, InputKind::Steer, text, None)
            .unwrap()
    );
    command
}

/// Asks to write the event of `command` for the running attempt.
fn begin(store: &mut Store, id: &AgentId, command: i64) -> WriteStart {
    store
        .begin_command_write(id, ATTEMPT, &event_id(id, command), Some(&scope(id)))
        .unwrap()
}

/// Attempt of [`run`].
const ATTEMPT: &str = "attempt";

/// Messages queued for the orchestrator.
fn notices(store: &Store, id: &AgentId) -> Vec<String> {
    let mut rows = store
        .conn
        .prepare("SELECT message FROM worker_notifications WHERE agent_id=? ORDER BY rowid")
        .unwrap();
    rows.query_map([id.as_str()], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The hand-over freezes one text for one claimed command of a Bridge launch.
#[test]
fn hand_over_freezes_the_instruction() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let command = handed(&mut store, &id, "go on");
    assert!(
        store
            .hand_over_command(&id, command, InputKind::Steer, "go on", None)
            .unwrap()
    );
    for (kind, text, expires) in [
        (InputKind::Steer, "stop", None),
        (InputKind::Restart, "go on", None),
        (InputKind::Steer, "go on", Some(5)),
    ] {
        assert!(matches!(
            store.hand_over_command(&id, command, kind, text, expires),
            Err(Error::Conflict)
        ));
    }
    store
        .enqueue(&id, "steer", &json!({"text":"pending"}))
        .unwrap();
    assert!(matches!(
        store.hand_over_command(&id, command + 1, InputKind::Steer, "pending", None),
        Err(Error::Conflict)
    ));

    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("direct_no_carrier"));
    store.enqueue(&id, "steer", &json!({"text":"go"})).unwrap();
    let (command, _, _) = store.claim_command(&id).unwrap().unwrap();
    assert!(matches!(
        store.hand_over_command(&id, command, InputKind::Steer, "go", None),
        Err(Error::Conflict)
    ));
}

/// Rendered text Bridge cannot carry ends the instruction as refused and the
/// orchestrator is told, instead of the event waiting forever.
#[test]
fn hand_over_refuses_text_bridge_cannot_carry() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    store.enqueue(&id, "steer", &json!({"text":"go"})).unwrap();
    let (command, _, _) = store.claim_command(&id).unwrap().unwrap();
    assert!(
        !store
            .hand_over_command(&id, command, InputKind::Steer, "go \u{1b}[0m", None)
            .unwrap()
    );
    let receipt = worker_input::receipt(&store.conn, &id, command).unwrap();
    assert_eq!(receipt["result"]["accepted"], false);
    assert_eq!(receipt["result"]["reason"], "refused");
    assert_eq!(notices(&store, &id).len(), 1);
    assert!(matches!(
        begin(&mut store, &id, command),
        WriteStart::Finished { .. }
    ));
}

/// One event is written once: a repeat sees the unfinished write or its stored
/// result, also when the supervisor that started it is gone.
#[test]
fn one_event_starts_one_write() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let command = handed(&mut store, &id, "go on");
    assert_eq!(
        begin(&mut store, &id, command),
        WriteStart::Started {
            command_id: command
        }
    );
    drop(store);
    let mut store = home.store();
    assert_eq!(
        begin(&mut store, &id, command),
        WriteStart::Interrupted {
            command_id: command
        }
    );
    let result = json!({"accepted":true,"evidence":"native_reply"});
    store.complete_command(&id, command, &result).unwrap();
    assert_eq!(
        begin(&mut store, &id, command),
        WriteStart::Finished { result }
    );
    assert!(notices(&store, &id).is_empty());
}

/// The notice about an unknown steer promises that it is not sent again only
/// once Bridge confirmed that it closed the execution's scope.
#[test]
fn unknown_notice_promises_no_more_than_the_closed_scope() {
    let address = "local/claude-code/worker/session";
    let used = target(address).owner;
    let mut other = used.clone();
    other.core_socket = "/another/core.sock".into();
    for (closed_at, closed) in [(None, false), (Some(&other), false), (Some(&used), true)] {
        let home = common::Home::new();
        let (mut store, id) = launched(&home, Some("bridge"));
        run(&mut store, &id, ATTEMPT);
        let command = handed(&mut store, &id, "go on");
        store
            .update_input(
                &id,
                command,
                &InputChange::Delivery(InputDelivery {
                    target: Some(target(address)),
                    accepted: true,
                    waiting: None,
                    ruled_out: false,
                }),
            )
            .unwrap();
        begin(&mut store, &id, command);
        // Only the deployment that holds the event can rule out a hand-over.
        if let Some(owner) = closed_at {
            let data = worker_input::scope_retirement(owner);
            store
                .event(&id, worker_input::SCOPE_RETIRED_EVENT, &data)
                .unwrap();
        }
        let result = json!({"accepted":null,"reason":"write_interrupted"});
        store.complete_command(&id, command, &result).unwrap();
        let notice = notices(&store, &id).remove(0);
        assert_eq!(
            notice.contains("It will not be sent again."),
            closed,
            "{notice}"
        );
        assert_eq!(notice.contains("it may still arrive"), !closed, "{notice}");
    }
}

/// A write the harness did not take keeps the command open, because Bridge can
/// still deliver it: nothing is reported as undelivered, the command never returns
/// to the direct queue, and Bridge's next attempt may write.
#[test]
fn write_not_taken_stays_with_bridge() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let command = handed(&mut store, &id, "go on");
    for reason in ["backlog_pressure_unsent", "native_rejected"] {
        assert!(matches!(
            begin(&mut store, &id, command),
            WriteStart::Started { .. }
        ));
        let result = json!({"accepted":false,"reason":reason});
        store.complete_command(&id, command, &result).unwrap();
        assert!(store.claim_command(&id).unwrap().is_none());
        let receipt = worker_input::receipt(&store.conn, &id, command).unwrap();
        assert!(receipt.get("result").is_none(), "{reason}: {receipt}");
        assert!(notices(&store, &id).is_empty(), "{reason}");
        assert_eq!(open_write(&store), [OpenWrite::None]);
    }
}

/// The payload names the subject and the expiry; an unmarked payload of an older
/// broker is a steer or a native job's result.
#[test]
fn payload_names_the_subject() {
    for (payload, kind, expires) in [
        (json!({"text":"go"}), InputKind::Steer, None),
        (
            json!({"text":"t","native_completion":true}),
            InputKind::NativeJob,
            None,
        ),
        (
            json!({"text":"t","native_completion":true,"input_kind":"wait"}),
            InputKind::Wait,
            None,
        ),
        (
            json!({"text":"t","input_kind":"restart","expires_at":12.5}),
            InputKind::Restart,
            Some(12_500),
        ),
        (
            json!({"process_watch_id":"w","native_completion":true}),
            InputKind::Process,
            None,
        ),
    ] {
        assert_eq!(worker_input::subject(&payload).unwrap(), (kind, expires));
    }
    assert!(worker_input::subject(&json!({"input_kind":"other"})).is_err());
}

/// A run without an explicit finish has no lifecycle row; its instruction is
/// written once all the same, and not after a cancellation.
#[test]
fn legacy_completion_starts_a_write_once() {
    for cancelled in [false, true] {
        let home = common::Home::new();
        let mut store = home.store();
        let mut request = home.request();
        request.explicit_finish = false;
        let (id, _) = store
            .admit(&request, &home.config, &json!({}), None)
            .unwrap();
        store
            .event(&id, worker_input::ROUTE_EVENT, &json!({"route":"bridge"}))
            .unwrap();
        run(&mut store, &id, ATTEMPT);
        assert!(store.worker_lifecycle_view(&id).unwrap().is_none());
        let command = handed(&mut store, &id, "go on");
        let event = event_id(&id, command);
        if cancelled {
            store.enqueue(&id, "cancel", &json!({})).unwrap();
        }
        let mut start = || {
            store
                .begin_command_write(&id, ATTEMPT, &event, None)
                .unwrap()
        };
        if cancelled {
            let reason = WriteRefusal::Cancelled;
            assert_eq!(start(), WriteStart::Refused { reason });
        } else {
            let command_id = command;
            assert_eq!(start(), WriteStart::Started { command_id });
            assert_eq!(start(), WriteStart::Interrupted { command_id });
        }
    }
}

/// Events of another execution, scope, attempt or command are refused before
/// anything is recorded, so an old instruction cannot reach a resumed worker.
#[test]
fn foreign_events_are_refused() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let command = handed(&mut store, &id, "go on");
    let mut request = home.request();
    request.request_id = Some("second".into());
    let (other, _) = store
        .admit(&request, &home.config, &json!({}), None)
        .unwrap();
    run(&mut store, &other, "other-attempt");
    let own = event_id(&id, command);
    for (run, attempt, event, event_scope, reason) in [
        (
            &other,
            "other-attempt",
            own.as_str(),
            None,
            WriteRefusal::ActorMismatch,
        ),
        (
            &id,
            ATTEMPT,
            own.as_str(),
            Some(scope(&other)),
            WriteRefusal::ActorMismatch,
        ),
        (
            &id,
            "other-attempt",
            own.as_str(),
            None,
            WriteRefusal::ActorMismatch,
        ),
        (
            &id,
            ATTEMPT,
            &event_id(&id, command + 7),
            None,
            WriteRefusal::InvalidRequest,
        ),
        (
            &id,
            ATTEMPT,
            "agent-run.input:x",
            None,
            WriteRefusal::InvalidRequest,
        ),
    ] {
        assert_eq!(
            store
                .begin_command_write(run, attempt, event, event_scope.as_deref())
                .unwrap(),
            WriteStart::Refused { reason },
            "{event}"
        );
    }
    assert!(matches!(
        begin(&mut store, &id, command),
        WriteStart::Started { .. }
    ));
}

/// A waiting cancellation and an accepted finish win over an unwritten steer.
#[test]
fn cancellation_and_finish_stop_a_write() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let command = handed(&mut store, &id, "go on");
    store.enqueue(&id, "cancel", &json!({})).unwrap();
    assert_eq!(
        begin(&mut store, &id, command),
        WriteStart::Refused {
            reason: WriteRefusal::Cancelled
        }
    );
    store
        .conn
        .execute("DELETE FROM commands WHERE kind='cancel'", [])
        .unwrap();
    let finish = FinishRequest {
        summary: "done".into(),
        status: FinishStatus::Done,
        ..Default::default()
    };
    store
        .accept_worker_finish(&id, ATTEMPT, TOKEN, &finish, 200., FinishGuard::Clean)
        .unwrap();
    assert_eq!(
        begin(&mut store, &id, command),
        WriteStart::Refused {
            reason: WriteRefusal::Finished
        }
    );
}

/// The orchestrator hears once about its own steer that failed or may be lost.
#[test]
fn undelivered_steer_is_reported_once() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    for (result, part) in [
        (
            json!({"accepted":false,"reason":"expired"}),
            "did not deliver",
        ),
        (
            json!({"accepted":null,"reason":"native_uncertain"}),
            "cannot tell whether",
        ),
    ] {
        let command = handed(&mut store, &id, "secret text");
        store.complete_command(&id, command, &result).unwrap();
        let sent = notices(&store, &id);
        let last = sent.last().unwrap();
        assert!(last.contains(part) && last.contains(&format!("#{command}")));
        assert!(!last.contains("secret text"));
    }
    assert_eq!(notices(&store, &id).len(), 2);
    let open = handed(&mut store, &id, "one more");
    let taken = handed(&mut store, &id, "read");
    store
        .complete_command(&id, taken, &json!({"accepted":true}))
        .unwrap();
    assert_eq!(
        worker_input::unconfirmed_steers(&store.conn, &id).unwrap(),
        [
            (open - 2, Some("expired".into())),
            (open - 1, Some("native_uncertain".into())),
            (open, None)
        ]
    );

    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("direct"));
    run(&mut store, &id, ATTEMPT);
    store.enqueue(&id, "steer", &json!({"text":"go"})).unwrap();
    let (command, _, _) = store.claim_command(&id).unwrap().unwrap();
    store
        .complete_command(
            &id,
            command,
            &json!({"accepted":false,"reason":"native_rejected"}),
        )
        .unwrap();
    assert!(
        notices(&store, &id).is_empty(),
        "the direct route is unchanged"
    );
}

/// Destination the broker would freeze for a test instruction.
fn target(address: &str) -> InputTarget {
    InputTarget {
        owner: BridgeOwner {
            registration_socket: "/bridge/registration.sock".into(),
            core_socket: "/bridge/core.sock".into(),
            token_file: "/bridge/token".into(),
            credential_sha256: "a".repeat(64),
            producer: "agent-run".into(),
        },
        address: address.into(),
    }
}

/// Ends the running attempt the way terminal cleanup does.
fn end(store: &Store, id: &AgentId) {
    for sql in [
        "UPDATE agents SET status='failed',finished_at=2 WHERE id=?",
        "UPDATE attempts SET ownership_active=0,finished_at=2 WHERE agent_id=?",
    ] {
        store.conn.execute(sql, [id.as_str()]).unwrap();
    }
}

/// Publication progress shows in the receipt. The destination can change until
/// custody; from then on both are fixed.
#[test]
fn publication_progress_is_monotone() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let command = handed(&mut store, &id, "go on");
    let mut update = |target: Option<InputTarget>, accepted, waiting| {
        store.update_input(
            &id,
            command,
            &InputChange::Delivery(InputDelivery {
                target,
                accepted,
                waiting,
                ruled_out: false,
            }),
        )
    };
    let here = || Some(target("local/claude-code/worker/session"));
    assert!(update(None, false, Some(InputWait::WaitingForSession)).unwrap());
    assert!(matches!(update(None, true, None), Err(Error::Conflict)));
    assert!(update(Some(target("local/claude-code/worker/old")), false, None).unwrap());
    assert!(matches!(update(None, false, None), Err(Error::Conflict)));
    assert!(update(here(), false, None).unwrap());
    assert!(update(here(), true, None).unwrap());
    for (target, accepted) in [
        (None, true),
        (Some(target("local/claude-code/worker/other")), true),
        (here(), false),
    ] {
        assert!(matches!(
            update(target, accepted, None),
            Err(Error::Conflict)
        ));
    }
    let receipt = worker_input::receipt(&store.conn, &id, command).unwrap();
    assert_eq!(receipt["state"], "claimed");
    assert!(receipt.get("waiting").is_none());
}

/// A target is chosen only while the execution runs, so whoever looks after the
/// end sees every scope an instruction can still be published into. A broker
/// that resolved an address before the end does not get to store it.
#[test]
fn ended_execution_takes_no_new_target() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let [unaddressed, addressed] = ["first", "second"].map(|text| handed(&mut store, &id, text));
    let update = |store: &mut Store, command, address: &str, accepted| {
        store
            .update_input(
                &id,
                command,
                &InputChange::Delivery(InputDelivery {
                    target: Some(target(address)),
                    accepted,
                    waiting: None,
                    ruled_out: false,
                }),
            )
            .unwrap()
    };
    let old = "local/claude-code/worker/old";
    assert!(update(&mut store, addressed, old, false));
    end(&store, &id);
    let new = "local/claude-code/worker/new";
    assert!(!update(&mut store, unaddressed, new, false), "first target");
    assert!(!update(&mut store, addressed, new, false), "other target");
    // Bridge may confirm custody of an earlier publication after the end.
    assert!(update(&mut store, addressed, old, true));
    let stored = |command| -> Option<String> {
        store
            .conn
            .query_row(
                "SELECT json_extract(payload_json,'$.bridge.delivery.target.address') \
                 FROM commands WHERE id=?",
                [command],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(stored(unaddressed), None);
    assert_eq!(stored(addressed).as_deref(), Some(old));
}

/// A live carrier's write is left alone; once the carrier is gone the
/// instruction is possibly delivered, even if Bridge claims it was refused.
#[test]
fn settlement_never_contradicts_a_started_write() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let command = handed(&mut store, &id, "go on");
    begin(&mut store, &id, command);
    let settle = InputChange::Settle {
        end: BridgeEnd::NotDelivered,
        ruled_out: false,
    };
    assert_eq!(open_write(&store), [OpenWrite::Live]);
    assert!(!store.update_input(&id, command, &settle).unwrap());
    end(&store, &id);
    assert_eq!(open_write(&store), [OpenWrite::Lost]);
    assert!(store.update_input(&id, command, &settle).unwrap());
    assert!(open_write(&store).is_empty());
    let receipt = worker_input::receipt(&store.conn, &id, command).unwrap();
    assert_eq!(
        receipt["result"],
        json!({"accepted":null,"reason":"write_interrupted"})
    );
    assert_eq!(notices(&store, &id).len(), 1);
    assert!(!store.update_input(&id, command, &settle).unwrap());
    assert_eq!(notices(&store, &id).len(), 1);
}

/// Write state of every open instruction.
fn open_write(store: &Store) -> Vec<OpenWrite> {
    worker_input::open_inputs(&store.conn)
        .unwrap()
        .iter()
        .map(|(_, open)| open.as_ref().unwrap().write)
        .collect()
}

/// An unreadable instruction is named and hides no other. A launch that ended
/// with nothing open needs no broker.
#[test]
fn unreadable_instruction_hides_no_other() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("bridge"));
    run(&mut store, &id, ATTEMPT);
    let broken = handed(&mut store, &id, "one");
    let good = handed(&mut store, &id, "two");
    store
        .conn
        .execute(
            "UPDATE commands SET payload_json=json_set(payload_json,'$.bridge.kind','other') WHERE id=?",
            [broken],
        )
        .unwrap();
    let open = worker_input::open_inputs(&store.conn).unwrap();
    assert!(
        matches!(&open[..], [(first, Err(_)), (second, Ok(_))] if (*first, *second) == (broken, good))
    );
    assert_eq!(
        worker_input::bridge_launches(&store.conn).unwrap(),
        std::slice::from_ref(&id)
    );
    end(&store, &id);
    assert!(
        worker_input::bridge_launches(&store.conn)
            .unwrap()
            .is_empty()
    );

    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("direct"));
    run(&mut store, &id, ATTEMPT);
    assert!(
        worker_input::bridge_launches(&store.conn)
            .unwrap()
            .is_empty()
    );
}

/// A direct launch never enters the broker's list. Its instruction that was
/// taken by a supervisor that died is reported as possibly delivered.
#[test]
fn direct_instruction_of_a_dead_supervisor_is_unknown() {
    let home = common::Home::new();
    let (mut store, id) = launched(&home, Some("direct"));
    run(&mut store, &id, ATTEMPT);
    store.enqueue(&id, "steer", &json!({"text":"go"})).unwrap();
    let (command, _, _) = store.claim_command(&id).unwrap().unwrap();
    end(&store, &id);
    assert!(open_write(&store).is_empty());
    let receipt = worker_input::receipt(&store.conn, &id, command).unwrap();
    assert_eq!(
        receipt["result"],
        json!({"accepted":null,"reason":"write_interrupted"})
    );
}
