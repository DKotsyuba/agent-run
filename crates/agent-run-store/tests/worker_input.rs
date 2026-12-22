//! Durable behavior of instructions addressed to a live worker.
use crate::common;

use agent_run_domain::domain::{AgentId, Outcome};
use agent_run_store::{Store, worker_input};
use serde_json::{Value, json};

/// Admits one execution and records the input route its launch would fix.
fn launched(home: &common::Home, route: Option<&str>) -> (Store<'static>, AgentId) {
    let mut store = home.store();
    let (id, _) = store
        .admit(&home.request(), &home.config, &json!({}), None)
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
