//! Recovery of Bridge instructions with a real store, killed processes and a synthetic Bridge.
//!
//! The parent test plays Bridge and inspects the store. Children of the test
//! binary play the supervisor and the broker and are killed at a chosen step.

use super::*;
use crate::{
    integration::tests::{Fixture, finish},
    writer_test_harness::{Harness, block_on, prepare_supervisor},
};
use agent_run_store::{
    Store,
    worker_input::{self, WriteStart},
};
use bridge_sdk::bridge_protocol::*;
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
};

/// Address of the fixture worker's native session.
const ADDRESS: &str = "local/claude-code/worker-private/native-session";

/// Step at which the synthetic Bridge stops answering, so a child can be killed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// Before the session address is returned.
    Resolve,
    /// Before the publication request is sent.
    Capabilities,
    /// With the publication received and not stored.
    PublishReceived,
    /// With the publication stored and its reply lost.
    PublishStored,
    /// With the scope retired and its reply lost.
    Retire,
    /// Before the event status is returned.
    Status,
}

/// One event Bridge holds.
struct Event {
    /// Exact accepted publication.
    params: PublishParams,
    /// Status Bridge reports.
    status: EventStatus,
}

/// State of the synthetic Bridge.
#[derive(Default)]
struct BridgeState {
    /// Accepted events in order.
    events: Vec<Event>,
    /// Scopes closed for delivery.
    retired: Vec<String>,
    /// Bridge knows the worker's session.
    registered: bool,
    /// The grant names only the steer kind.
    steer_only: bool,
    /// Next step that gets no answer.
    stop: Option<Stop>,
    /// Producer and scope key of a retirement receipt for something else; the
    /// scopes asked for stay open then.
    foreign: Option<(&'static str, &'static str)>,
}

/// Synthetic Bridge that answers the SDK protocol on one socket.
struct Bridge {
    /// Shared state.
    state: Arc<Mutex<BridgeState>>,
    /// Receives each step that got no answer.
    stopped: mpsc::Receiver<Stop>,
    /// Socket path.
    socket: PathBuf,
}

impl Bridge {
    /// Starts answering on the home's configured socket.
    fn start(home: &Path) -> Self {
        Self::start_at(home, "b.sock")
    }

    /// Starts answering on socket `name`, a deployment of its own.
    fn start_at(home: &Path, name: &str) -> Self {
        let socket = home.join(name);
        let _ = fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
        let state = Arc::new(Mutex::new(BridgeState {
            registered: true,
            ..Default::default()
        }));
        let (sender, stopped) = mpsc::channel();
        let shared = state.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = BufReader::new(stream.unwrap());
                let mut line = String::new();
                if stream.read_line(&mut line).unwrap_or(0) == 0 {
                    continue;
                }
                let request = decode_request(line.trim_end().as_bytes()).unwrap();
                match answer(&mut shared.lock().unwrap(), &request) {
                    Ok(response) => {
                        let mut bytes = encode_response(&response).unwrap();
                        bytes.push(b'\n');
                        let _ = stream.get_mut().write_all(&bytes);
                    }
                    Err(stop) => {
                        let _ = sender.send(stop);
                        // Ends when the client is killed or gives up.
                        let _ = stream.read(&mut [0]);
                    }
                }
            }
        });
        Self {
            state,
            stopped,
            socket,
        }
    }

    /// Changes or reads the state.
    fn with<T>(&self, read: impl FnOnce(&mut BridgeState) -> T) -> T {
        read(&mut self.state.lock().unwrap())
    }

    /// Reports `delivery` for the only event.
    fn deliver(&self, delivery: DeliveryState) {
        self.with(|state| state.events[0].status.delivery.delivery = delivery);
    }
}

/// Answers one request, or names the step that gets no answer.
fn answer(state: &mut BridgeState, request: &Request) -> std::result::Result<Response, Stop> {
    let stop = |state: &mut BridgeState, step| {
        if state.stop == Some(step) {
            state.stop = None;
            return Err(step);
        }
        Ok(())
    };
    let result = match &request.operation {
        Operation::ResolveRecipient(_) => {
            stop(state, Stop::Resolve)?;
            OperationResult::ResolveRecipient(ResolveRecipientResult {
                sampled_at_ms: 1,
                resolution: if state.registered {
                    RecipientResolution::Resolved {
                        address: ADDRESS.into(),
                    }
                } else {
                    RecipientResolution::Unavailable
                },
            })
        }
        Operation::Capabilities(_) => {
            stop(state, Stop::Capabilities)?;
            let mut capabilities = capabilities();
            if state.steer_only {
                capabilities.grant.allowed_kinds = vec![InputKind::Steer.event_kind().into()];
            }
            OperationResult::Capabilities(capabilities)
        }
        Operation::Publish(params) | Operation::PublishUrgent(params) => {
            stop(state, Stop::PublishReceived)?;
            let known = state
                .events
                .iter()
                .find(|event| event.params.event_id == params.event_id);
            let replayed = known.is_some();
            let receipt = match known {
                Some(event) => {
                    assert_eq!(&event.params, params, "a repeated event must be identical");
                    event.status.receipt.clone()
                }
                None => {
                    let scope = params.delivery_scope_key.as_ref().unwrap();
                    assert!(!state.retired.contains(scope), "published after retirement");
                    let receipt = receipt(params);
                    state.events.push(Event {
                        params: params.clone(),
                        status: status(receipt.clone()),
                    });
                    receipt
                }
            };
            stop(state, Stop::PublishStored)?;
            let result = PublishResult { receipt, replayed };
            if params.urgent {
                OperationResult::PublishUrgent(result)
            } else {
                OperationResult::Publish(result)
            }
        }
        Operation::RetireDeliveryScope(params) => {
            let foreign = state.foreign;
            // Bridge replays a repeated retirement and closes the scope once.
            if foreign.is_none() {
                if !state.retired.contains(&params.scope_key) {
                    state.retired.push(params.scope_key.clone());
                }
                for event in &mut state.events {
                    let delivery = &mut event.status.delivery.delivery;
                    if *delivery == DeliveryState::Unhanded {
                        *delivery = DeliveryState::Disposed;
                    }
                }
            }
            stop(state, Stop::Retire)?;
            let (producer, scope_key) = foreign.unwrap_or(("agent-run", params.scope_key.as_str()));
            OperationResult::RetireDeliveryScope(RetireResult {
                receipt: RetireReceipt {
                    producer: producer.into(),
                    request_id: request.request_id.clone(),
                    scope_key: scope_key.into(),
                    action: params.action,
                    retired_at_ms: 1,
                    disposed: 0,
                    already_terminal: 0,
                    preserved_possible_effect: 0,
                    preserved_unhanded: 0,
                },
                replayed: false,
            })
        }
        Operation::Status(params) => {
            stop(state, Stop::Status)?;
            let StatusSelector::Event { event_id } = &params.selector else {
                panic!("only event status is read");
            };
            OperationResult::Status(StatusResult::Event {
                event: state
                    .events
                    .iter()
                    .find(|event| event.params.event_id == *event_id)
                    .map(|event| event.status.clone()),
            })
        }
        other => panic!("unexpected operation {other:?}"),
    };
    Ok(Response::ok(&request.request_id, result))
}

/// Capabilities of a Bridge that supports the whole route.
fn capabilities() -> Capabilities {
    Capabilities {
        api_version: 1,
        supported_versions: vec![1],
        operations: vec![
            "publish".into(),
            "status".into(),
            URGENT_PUBLICATION_CAPABILITY.into(),
        ],
        evidence_variants: vec![],
        native_contracts: vec![],
        modes: vec![Mode::Message, Mode::Inject],
        policies: vec![PolicyKind::KeepAll],
        reply_policies: vec![ReplyPolicy::SelfActor],
        limits: Limits {
            registration_request_bytes: 524288,
            core_request_bytes: 524288,
            response_bytes: 524288,
            payload_bytes: 65536,
            metadata_entries: 16,
            rendered_manifest_bytes: 98304,
            open_routes: 0,
            assertions: 0,
        },
        grant: ProducerConstraints {
            allowed_modes: vec![Mode::Message, Mode::Inject],
            allowed_policies: vec![PolicyKind::KeepAll],
            allowed_kinds: InputKind::ALL.map(|kind| kind.event_kind().into()).into(),
            reply_policies: vec![ReplyPolicy::SelfActor],
            native_scopes: vec![],
            direct_address: true,
        },
        features: Features {
            consume_assertion: false,
            delivery_scopes: true,
            host_observations: false,
        },
        retention: Retention {
            durable_keys: true,
            closed_tombstones: true,
            credential_independent_identity: true,
        },
    }
}

/// Custody receipt of one publication.
fn receipt(params: &PublishParams) -> EventReceipt {
    EventReceipt {
        event_id: params.event_id.clone(),
        producer: "agent-run".into(),
        destination: FrozenDestination {
            address: ADDRESS.into(),
            route_key: None,
            caller_scope: None,
            destination_scope: None,
        },
        envelope_hash: "a".repeat(64),
        accepted_at_ms: 1,
        acceptance_seq: 1,
        intent_hash: publication_intent_fingerprint(params).unwrap(),
    }
}

/// Status of an event Bridge has just accepted.
fn status(receipt: EventReceipt) -> EventStatus {
    EventStatus {
        receipt,
        custody_state: CustodyState::Pending,
        delivery: DeliveryStatus {
            delivery: DeliveryState::Unhanded,
            attempt_state: None,
            effective_mode: None,
            note: None,
            attempts_made: 0,
            attempt: None,
            tiers: vec![],
            incident: None,
            hold_reason: None,
            blocked_by: None,
        },
    }
}

/// Running worker of a Bridge launch, with Bridge configured but not started.
fn worker() -> Fixture {
    let fixture = Fixture::new();
    let home = fixture.temp.path();
    let socket = home.join("b.sock");
    let mut config = fs::OpenOptions::new()
        .append(true)
        .open(home.join("config.toml"))
        .unwrap();
    let tokens = ["publisher", "observer"].map(|name| {
        let path = home.join(name);
        fs::write(&path, format!("synthetic-{name}-only")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    });
    write!(config, "\n[delivery.bridge]\nregistration_socket={socket:?}\ncore_socket={socket:?}\ntoken_file={:?}\nobservation_token_file={:?}\nhost_id='local'\nclaude_store='parent'\n", tokens[0], tokens[1]).unwrap();
    fixture
        .store()
        .event(
            &fixture.id,
            worker_input::ROUTE_EVENT,
            &json!({"route":"bridge"}),
        )
        .unwrap();
    fixture
}

/// Enqueues one steer, takes it as the supervisor does and hands it to Bridge delivery.
fn hand_over(store: &mut Store, id: &AgentId, text: &str) -> i64 {
    store.enqueue(id, "steer", &json!({"text":text})).unwrap();
    let (command, _, _) = store.claim_command(id).unwrap().unwrap();
    assert!(
        store
            .hand_over_command(id, command, InputKind::Steer, text, None)
            .unwrap()
    );
    command
}

/// Writes one Bridge event as a carrier does; false when the store forbids the write.
fn carry(store: &mut Store, home: &Path, id: &AgentId, attempt: &str, command: i64) -> bool {
    let event = worker_input::event_id(id, command);
    let scope = worker_input::scope(id);
    let started = store
        .begin_command_write(id, attempt, &event, Some(&scope))
        .unwrap();
    if !matches!(started, WriteStart::Started { .. }) {
        return false;
    }
    let mut native = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(home.join("native"))
        .unwrap();
    writeln!(native, "{command}").unwrap();
    true
}

/// Number of native writes made by any carrier.
fn native_writes(home: &Path) -> usize {
    fs::read_to_string(home.join("native")).map_or(0, |text| text.lines().count())
}

/// Ends the execution the way terminal cleanup of a dead supervisor does.
fn end_execution(fixture: &Fixture) {
    end(fixture.temp.path(), &fixture.id);
}

/// [`end_execution`] for a caller that does not hold the fixture.
fn end(home: &Path, id: &AgentId) {
    let mut store = agent_run_store::fixture::open(home).unwrap();
    store
        .conn
        .execute(
            "UPDATE agents SET status='failed',finished_at=2 WHERE id=?",
            [id.as_str()],
        )
        .unwrap();
    store
        .conn
        .execute("UPDATE attempts SET ownership_active=0,finished_at=2", [])
        .unwrap();
    store.complete_terminal_commands(id, 2.).unwrap();
}

/// Current receipt of one command.
fn receipt_of(fixture: &Fixture, command: i64) -> Value {
    worker_input::receipt(&fixture.store().conn, &fixture.id, command).unwrap()
}

/// Runs one fresh broker pass in this process.
fn pass(fixture: &Fixture) -> usize {
    broker_pass(fixture.temp.path())
}

/// Runs one fresh broker pass over `home` with its own writer.
fn broker_pass(home: &Path) -> usize {
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        InputBroker::default().tick(&service).await.unwrap()
    })
}

/// Starts a child test process with one role; the caller kills or awaits it.
fn child(role: &str, fixture: &Fixture) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worker_input::tests::process_role",
            "--nocapture",
        ])
        .env("AGENT_RUN_INPUT_ROLE", role)
        .env("AGENT_RUN_INPUT_HOME", fixture.temp.path())
        .env("AGENT_RUN_INPUT_ID", fixture.id.as_str())
        .env("AGENT_RUN_INPUT_ATTEMPT", &fixture.attempt)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Kills a child without letting it clean up.
fn kill(mut child: Child) {
    child.kill().unwrap();
    child.wait().unwrap();
}

/// Child process of these tests; an ordinary run does nothing.
///
/// `broker` runs one pass. Any other role is a supervisor that works up to the
/// named step, reports it and waits to be killed.
#[test]
fn process_role() {
    let Ok(role) = std::env::var("AGENT_RUN_INPUT_ROLE") else {
        return;
    };
    let home = PathBuf::from(std::env::var_os("AGENT_RUN_INPUT_HOME").unwrap());
    if role == "broker" {
        broker_pass(&home);
        return;
    }
    let id: AgentId = std::env::var("AGENT_RUN_INPUT_ID")
        .unwrap()
        .parse()
        .unwrap();
    let attempt = std::env::var("AGENT_RUN_INPUT_ATTEMPT").unwrap();
    let mut store = agent_run_store::fixture::open(&home).unwrap();
    supervise(&mut store, &home, &id, &attempt, &role);
    println!("reached {role}");
    loop {
        std::thread::park();
    }
}

/// Runs a supervisor's steps for one steer up to `last`.
fn supervise(store: &mut Store, home: &Path, id: &AgentId, attempt: &str, last: &str) {
    store
        .enqueue(id, "steer", &json!({"text":"go on","request_id":"one"}))
        .unwrap();
    if last == "pending" {
        return;
    }
    let (command, _, _) = store.claim_command(id).unwrap().unwrap();
    if last == "claimed" {
        return;
    }
    store
        .hand_over_command(id, command, InputKind::Steer, "go on", None)
        .unwrap();
    if last == "handed" {
        return;
    }
    if last == "started" {
        let event = worker_input::event_id(id, command);
        store
            .begin_command_write(id, attempt, &event, None)
            .unwrap();
        return;
    }
    assert!(carry(store, home, id, attempt, command));
    if last == "written" {
        return;
    }
    store
        .complete_command(
            id,
            command,
            &json!({"accepted":true,"evidence":"stdin_written"}),
        )
        .unwrap();
}

/// A supervisor killed after any step leaves an instruction that ends once with
/// the truth: not delivered before the write, unknown after it, delivered once
/// the result is stored. No later delivery of the event writes again.
#[test]
fn killed_supervisor_leaves_a_final_instruction() {
    for (step, accepted, reason, writes) in [
        ("pending", json!(false), Some("agent_terminal"), 0),
        ("claimed", json!(false), Some("agent_terminal"), 0),
        ("handed", json!(false), Some("agent_terminal"), 0),
        ("started", json!(null), Some("write_interrupted"), 0),
        ("written", json!(null), Some("write_interrupted"), 1),
        ("stored", json!(true), None, 1),
    ] {
        let fixture = worker();
        let bridge = Bridge::start(fixture.temp.path());
        let mut supervisor = child(step, &fixture);
        let mut output = BufReader::new(supervisor.stdout.take().unwrap());
        let mut line = String::new();
        while !line.contains("reached") {
            line.clear();
            assert_ne!(output.read_line(&mut line).unwrap(), 0, "{step}");
        }
        kill(supervisor);
        end_execution(&fixture);
        pass(&fixture);
        let receipt = receipt_of(&fixture, 1);
        assert_eq!(receipt["state"], "completed", "{step}: {receipt}");
        assert_eq!(receipt["result"]["accepted"], accepted, "{step}: {receipt}");
        assert_eq!(receipt["result"]["reason"].as_str(), reason, "{step}");
        let mut store = fixture.store();
        assert!(!carry(
            &mut store,
            fixture.temp.path(),
            &fixture.id,
            &fixture.attempt,
            1
        ));
        assert_eq!(native_writes(fixture.temp.path()), writes, "{step}");
        assert_eq!(bridge.with(|state| state.events.len()), 0, "{step}");
        // The caller that lost the first reply reads the end with its request id.
        let repeated = store
            .enqueue(
                &fixture.id,
                "steer",
                &json!({"text":"go on","request_id":"one"}),
            )
            .unwrap();
        assert_eq!(repeated, receipt, "{step}");
    }
}

/// A broker killed at any step of a publication leaves one identical event at
/// Bridge after the next pass, and the worker gets the text once.
#[test]
fn killed_broker_publishes_one_event() {
    for step in [
        Stop::Resolve,
        Stop::Capabilities,
        Stop::PublishReceived,
        Stop::PublishStored,
    ] {
        let fixture = worker();
        let home = fixture.temp.path();
        let bridge = Bridge::start(home);
        let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
        bridge.with(|state| state.stop = Some(step));
        let broker = child("broker", &fixture);
        assert_eq!(
            bridge.stopped.recv_timeout(Duration::from_secs(60)),
            Ok(step)
        );
        kill(broker);
        assert_eq!(receipt_of(&fixture, command)["state"], "pending");
        pass(&fixture);
        assert_eq!(receipt_of(&fixture, command)["state"], "claimed");
        bridge.with(|state| {
            assert_eq!(state.events.len(), 1, "{step:?}");
            let params = &state.events[0].params;
            assert_eq!(params.kind, "agent-run.steer");
            assert!(params.urgent);
            assert_eq!(
                params.event_id,
                worker_input::event_id(&fixture.id, command)
            );
            assert_eq!(
                params.delivery_scope_key,
                Some(worker_input::scope(&fixture.id))
            );
        });
        let mut store = fixture.store();
        for first in [true, false] {
            assert_eq!(
                carry(&mut store, home, &fixture.id, &fixture.attempt, command),
                first
            );
        }
        let result = json!({"accepted":true,"evidence":"stdin_written"});
        store
            .complete_command(&fixture.id, command, &result)
            .unwrap();
        // Bridge lost the carrier's receipt; the stored result stays.
        bridge.deliver(DeliveryState::Review);
        assert_eq!(pass(&fixture), 0);
        assert_eq!(receipt_of(&fixture, command)["result"], result);
        assert_eq!(native_writes(home), 1);
    }
}

/// When the worker ends while the broker is dead, the next broker closes the
/// scope before it reports the instruction as not delivered.
#[test]
fn killed_broker_closes_an_ended_worker() {
    for step in [
        Stop::PublishReceived,
        Stop::PublishStored,
        Stop::Retire,
        Stop::Status,
    ] {
        let fixture = worker();
        let bridge = Bridge::start(fixture.temp.path());
        let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
        if matches!(step, Stop::Retire | Stop::Status) {
            pass(&fixture);
            end_execution(&fixture);
        }
        bridge.with(|state| state.stop = Some(step));
        let broker = child("broker", &fixture);
        assert_eq!(
            bridge.stopped.recv_timeout(Duration::from_secs(60)),
            Ok(step)
        );
        kill(broker);
        if matches!(step, Stop::PublishReceived | Stop::PublishStored) {
            end_execution(&fixture);
        }
        assert!(receipt_of(&fixture, command).get("result").is_none());
        pass(&fixture);
        let receipt = receipt_of(&fixture, command);
        assert_eq!(
            receipt["result"],
            json!({"accepted":false,"reason":"agent_terminal"}),
            "{step:?}"
        );
        assert!(bridge.with(|state| state.retired.contains(&worker_input::scope(&fixture.id))));
    }
}

/// Without Bridge an instruction waits and says why; nothing is written, and it
/// is published once Bridge and the worker's session are there.
#[test]
fn instruction_waits_for_bridge_and_session() {
    let fixture = worker();
    let home = fixture.temp.path();
    let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
    assert_eq!(pass(&fixture), 1);
    assert_eq!(pass(&fixture), 0);
    let receipt = receipt_of(&fixture, command);
    assert_eq!(receipt["state"], "pending");
    assert_eq!(receipt["waiting"], "bridge_unavailable");
    let bridge = Bridge::start(home);
    bridge.with(|state| state.registered = false);
    pass(&fixture);
    let receipt = receipt_of(&fixture, command);
    assert_eq!(receipt["state"], "pending");
    assert_eq!(receipt["waiting"], "waiting_for_session");
    bridge.with(|state| state.registered = true);
    pass(&fixture);
    let receipt = receipt_of(&fixture, command);
    assert_eq!(receipt["state"], "claimed");
    assert!(receipt.get("waiting").is_none());
    assert_eq!(native_writes(home), 0);

    // Bridge going away after custody changes nothing until it is back.
    fs::remove_file(&bridge.socket).unwrap();
    end_execution(&fixture);
    assert_eq!(pass(&fixture), 0);
    assert!(receipt_of(&fixture, command).get("result").is_none());
}

/// Bridge that never answers for an ended worker leaves the instruction as
/// unknown after the budget. Continuing the worker retires its scope first.
#[test]
fn ended_worker_without_bridge_is_closed_as_unknown() {
    let fixture = worker();
    let home = fixture.temp.path();
    let bridge = Bridge::start(home);
    let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
    pass(&fixture);
    fs::remove_file(&bridge.socket).unwrap();
    end_execution(&fixture);
    let mut broker = InputBroker::default();
    let late = Instant::now().checked_sub(END_BUDGET).unwrap();
    broker.checked.insert(command, late);
    broker.ending.insert(command, late);
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        assert_eq!(broker.tick(&service).await.unwrap(), 1);
        assert_eq!(
            receipt_of(&fixture, command)["result"],
            json!({"accepted":null,"reason":"bridge_outcome_unknown"})
        );
        let bridge = Bridge::start(home);
        continued(&fixture);
        retire_before(&service, &fixture.id).await.unwrap();
        assert_eq!(
            bridge.with(|state| state.retired.clone()),
            [worker_input::scope(&fixture.id)]
        );
    });
}

/// Admits an execution that continues the fixture's ended one.
fn continued(fixture: &Fixture) -> AgentId {
    child_of(fixture, &fixture.id, "ag-20261018-000000-0123456789", 2)
}

/// Admits execution `id` as number `sequence` of the lineage, continuing `parent`.
fn child_of(fixture: &Fixture, parent: &AgentId, id: &str, sequence: u32) -> AgentId {
    let next: AgentId = id.parse().unwrap();
    let store = fixture.store();
    store
        .conn
        .execute_batch(&format!(
            "CREATE TEMP TABLE next AS SELECT * FROM agents WHERE id='{parent}';\
             UPDATE next SET id='{next}',parent_agent_id='{parent}',sequence={sequence},request_id=NULL,status='created';\
             INSERT INTO agents SELECT * FROM next;"
        ))
        .unwrap();
    next
}

/// The scope of an ended execution is retired before its continuation starts and
/// at the first pass after the end, not only when the next status read is due.
#[test]
fn ended_execution_is_retired_at_once() {
    for resumed in [false, true] {
        let fixture = worker();
        let home = fixture.temp.path();
        let bridge = Bridge::start(home);
        let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
        let mut broker = InputBroker::default();
        block_on(async {
            let writer = Harness::start(home);
            let service = Service::new(home.to_owned()).with_writer(writer.broker());
            broker.tick(&service).await.unwrap();
            broker.tick(&service).await.unwrap();
            assert!(bridge.with(|state| state.retired.is_empty()));
            end_execution(&fixture);
            if resumed {
                continued(&fixture);
                retire_before(&service, &fixture.id).await.unwrap();
            } else {
                broker.tick(&service).await.unwrap();
                assert_eq!(
                    receipt_of(&fixture, command)["result"]["accepted"],
                    json!(false)
                );
            }
        });
        assert_eq!(
            bridge.with(|state| state.retired.clone()),
            [worker_input::scope(&fixture.id)]
        );
    }
}

/// Without Bridge's confirmation that the ended execution's scope is closed, its
/// continuation is refused, whether the instruction is still open or already
/// settled as unknown. Once Bridge is back the scope is closed, the held event
/// is disposed, and the continuation goes on.
#[test]
fn held_instruction_of_an_ended_worker_blocks_its_continuation() {
    for settled in [false, true] {
        let fixture = worker();
        let home = fixture.temp.path();
        let bridge = Bridge::start(home);
        let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
        pass(&fixture);
        // Renaming the socket takes Bridge down and keeps what it holds.
        let away = home.join("b.away");
        fs::rename(&bridge.socket, &away).unwrap();
        end_execution(&fixture);
        block_on(async {
            let writer = Harness::start(home);
            let service = Service::new(home.to_owned()).with_writer(writer.broker());
            if settled {
                let late = Instant::now().checked_sub(END_BUDGET).unwrap();
                let mut broker = InputBroker::default();
                broker.checked.insert(command, late);
                broker.ending.insert(command, late);
                broker.tick(&service).await.unwrap();
                assert_eq!(
                    receipt_of(&fixture, command)["result"]["accepted"],
                    json!(null)
                );
            }
            continued(&fixture);
            let refused = retire_before(&service, &fixture.id)
                .await
                .unwrap_err()
                .to_string();
            assert!(refused.contains("continuation_unavailable"), "{refused}");
            fs::rename(&away, &bridge.socket).unwrap();
            InputBroker::default().tick(&service).await.unwrap();
            assert_eq!(
                bridge.with(|state| state.events[0].status.delivery.delivery),
                DeliveryState::Disposed,
                "settled={settled}"
            );
            retire_before(&service, &fixture.id).await.unwrap();
        });
        assert_eq!(
            bridge.with(|state| state.retired.clone()),
            [worker_input::scope(&fixture.id)],
            "settled={settled}"
        );
    }
}

/// With Bridge down, an earlier instruction holds a continuation back only while
/// Bridge could still hand it over: a write that was made, or a final state
/// Bridge reported, releases it, and anything less does not.
#[test]
fn only_a_proven_end_admits_a_continuation_without_bridge() {
    type Setup = fn(&Fixture, &Bridge, i64);
    /// Writes the instruction as the carrier does and stores how that ended.
    fn written(fixture: &Fixture, command: i64, result: Value) {
        let mut store = fixture.store();
        let home = fixture.temp.path();
        assert!(carry(
            &mut store,
            home,
            &fixture.id,
            &fixture.attempt,
            command
        ));
        store
            .complete_command(&fixture.id, command, &result)
            .unwrap();
    }
    /// Lets the broker read `delivery` while the execution still runs.
    fn reported(fixture: &Fixture, bridge: &Bridge, delivery: DeliveryState) {
        bridge.deliver(delivery);
        assert_eq!(pass(fixture), 1);
    }
    let cases: [(&str, bool, Setup); 12] = [
        ("frame written", true, |fixture, _, command| {
            written(
                fixture,
                command,
                json!({"accepted":true,"evidence":"stdin_written"}),
            )
        }),
        ("native reply", true, |fixture, _, command| {
            written(
                fixture,
                command,
                json!({"accepted":true,"evidence":"native_reply"}),
            )
        }),
        ("Bridge accepted", true, |fixture, bridge, _| {
            reported(fixture, bridge, DeliveryState::Accepted)
        }),
        ("Bridge hook", true, |fixture, bridge, _| {
            reported(fixture, bridge, DeliveryState::HookSubmitted)
        }),
        ("Bridge refused", true, |fixture, bridge, _| {
            reported(fixture, bridge, DeliveryState::Refused)
        }),
        ("open", false, |_, _, _| {}),
        ("write started", false, |fixture, _, command| {
            let home = fixture.temp.path();
            let mut store = fixture.store();
            assert!(carry(
                &mut store,
                home,
                &fixture.id,
                &fixture.attempt,
                command
            ));
        }),
        ("write interrupted", false, |fixture, _, command| {
            written(
                fixture,
                command,
                json!({"accepted":null,"reason":"write_interrupted"}),
            )
        }),
        ("unknown write", false, |fixture, _, command| {
            written(
                fixture,
                command,
                json!({"accepted":null,"reason":"native_delivery_uncertain"}),
            )
        }),
        ("Bridge review", false, |fixture, bridge, _| {
            reported(fixture, bridge, DeliveryState::Review)
        }),
        ("Bridge lost it", false, |fixture, bridge, _| {
            bridge.with(|state| state.events.clear());
            assert_eq!(pass(fixture), 1);
        }),
        ("refused without Bridge", false, |fixture, _, command| {
            written(
                fixture,
                command,
                json!({"accepted":false,"reason":"agent_terminal"}),
            )
        }),
    ];
    for (name, admitted, setup) in cases {
        let fixture = worker();
        let home = fixture.temp.path();
        let bridge = Bridge::start(home);
        let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
        pass(&fixture);
        setup(&fixture, &bridge, command);
        fs::remove_file(&bridge.socket).unwrap();
        end_execution(&fixture);
        continued(&fixture);
        block_on(async {
            let writer = Harness::start(home);
            let service = Service::new(home.to_owned()).with_writer(writer.broker());
            let gate = retire_before(&service, &fixture.id).await;
            assert_eq!(gate.is_ok(), admitted, "{name}: {gate:?}");
        });
    }
}

/// The worker ends and its continuation passes the gate after the broker found
/// the address of its session and before it stored it. The address is refused, so
/// nothing is published into the session the continuation shares, and the
/// instruction ends as not delivered.
#[test]
fn address_found_before_the_end_is_not_used_after_it() {
    let fixture = worker();
    let home = fixture.temp.path();
    let bridge = Bridge::start(home);
    let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
    let gate = Arc::new(Mutex::new(None));
    let mut broker = InputBroker::default();
    let (seen, path, id) = (gate.clone(), home.to_owned(), fixture.id.clone());
    broker.before_store = Some(Box::new(move || {
        end(&path, &id);
        // What the admission of a continuation reads first.
        let store = agent_run_store::fixture::open(&path).unwrap();
        let open = unretired_scopes(&store.conn, Some(&id)).unwrap();
        *seen.lock().unwrap() = Some(open.len());
    }));
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        assert_eq!(broker.tick(&service).await.unwrap(), 0);
        assert_eq!(*gate.lock().unwrap(), Some(0), "the continuation passed");
        assert!(bridge.with(|state| state.events.is_empty()));
        assert_eq!(broker.tick(&service).await.unwrap(), 1);
        continued(&fixture);
        retire_before(&service, &fixture.id).await.unwrap();
    });
    assert_eq!(
        receipt_of(&fixture, command)["result"]["accepted"],
        json!(false)
    );
    assert!(bridge.with(|state| state.events.is_empty()));
}

/// A retirement receipt confirms only when it names this producer and the asked
/// scope: with another producer's credential Bridge closes that producer's own,
/// unknown scope, and ours stays open.
#[test]
fn only_a_receipt_for_this_scope_confirms() {
    let fixture = worker();
    let home = fixture.temp.path();
    let bridge = Bridge::start(home);
    hand_over(&mut fixture.store(), &fixture.id, "go on");
    pass(&fixture);
    end_execution(&fixture);
    continued(&fixture);
    let scope = worker_input::scope(&fixture.id);
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        let asked: &'static str = scope.clone().leak();
        for foreign in [("another", asked), ("agent-run", "another")] {
            bridge.with(|state| state.foreign = Some(foreign));
            let gate = retire_before(&service, &fixture.id).await;
            assert!(gate.is_err(), "{foreign:?}");
        }
        bridge.with(|state| state.foreign = None);
        retire_before(&service, &fixture.id).await.unwrap();
    });
    assert_eq!(
        bridge.with(|state| state.retired.clone()),
        std::slice::from_ref(&scope)
    );
}

/// Points the configured Bridge deployment at another socket.
fn redeploy(home: &Path, from: &str, to: &str) {
    let path = home.join("config.toml");
    let config = fs::read_to_string(&path).unwrap();
    let [from, to] = [from, to].map(|name| format!("{:?}", home.join(name)));
    assert!(config.contains(&from));
    fs::write(path, config.replace(&from, &to)).unwrap();
}

/// Only the configured deployment can be asked to close a scope. An execution
/// that published to two of them keeps each confirmation, so its continuation
/// is admitted once both were configured in turn.
#[test]
fn each_deployment_confirms_its_own_scope() {
    let fixture = worker();
    let home = fixture.temp.path();
    let first = Bridge::start(home);
    let second = Bridge::start_at(home, "b2.sock");
    for (from, to) in [("b.sock", "b.sock"), ("b.sock", "b2.sock")] {
        redeploy(home, from, to);
        let text = format!("to {to}");
        let command = hand_over(&mut fixture.store(), &fixture.id, &text);
        pass(&fixture);
        // An outcome that proves nothing, so the scope stays the gate's matter.
        let mut store = fixture.store();
        assert!(carry(
            &mut store,
            home,
            &fixture.id,
            &fixture.attempt,
            command
        ));
        let unknown = json!({"accepted":null,"reason":"write_interrupted"});
        store
            .complete_command(&fixture.id, command, &unknown)
            .unwrap();
    }
    assert_eq!(first.with(|state| state.events.len()), 1);
    assert_eq!(second.with(|state| state.events.len()), 1);
    end_execution(&fixture);
    continued(&fixture);
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        // The second deployment is configured now; the first cannot be asked.
        retire_before(&service, &fixture.id).await.unwrap_err();
        redeploy(home, "b2.sock", "b.sock");
        retire_before(&service, &fixture.id).await.unwrap();
    });
    let scope = worker_input::scope(&fixture.id);
    for bridge in [first, second] {
        assert_eq!(
            bridge.with(|state| state.retired.clone()),
            std::slice::from_ref(&scope)
        );
    }
}

/// The scopes left to close are listed at once when a launch ends and otherwise
/// only at the status interval, not on every pass.
#[test]
fn open_scopes_are_listed_at_a_launch_end_and_then_at_intervals() {
    let fixture = worker();
    let home = fixture.temp.path();
    let bridge = Bridge::start(home);
    let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
    let mut broker = InputBroker::default();
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        broker.tick(&service).await.unwrap();
        let mut store = fixture.store();
        assert!(carry(
            &mut store,
            home,
            &fixture.id,
            &fixture.attempt,
            command
        ));
        let written = json!({"accepted":true,"evidence":"stdin_written"});
        store
            .complete_command(&fixture.id, command, &written)
            .unwrap();
        broker.tick(&service).await.unwrap();
        assert!(bridge.with(|state| state.retired.is_empty()));
        end_execution(&fixture);
        broker.tick(&service).await.unwrap();
        assert_eq!(bridge.with(|state| state.retired.len()), 1, "launch ended");

        // Another ended execution that the broker never saw running.
        let other = continued(&fixture);
        store
            .conn
            .execute_batch(&format!(
                "UPDATE agents SET status='failed' WHERE id='{other}';\
                 INSERT INTO commands(agent_id,kind,payload_json,state,result_json,created_at,completed_at)\
                 SELECT '{other}',kind,payload_json,state,result_json,created_at,completed_at \
                 FROM commands WHERE id={command};"
            ))
            .unwrap();
        broker.tick(&service).await.unwrap();
        assert_eq!(bridge.with(|state| state.retired.len()), 1, "too early");
        broker.scanned = Instant::now().checked_sub(STATUS_INTERVAL);
        broker.tick(&service).await.unwrap();
        assert_eq!(
            bridge.with(|state| state.retired.clone()),
            [&fixture.id, &other].map(worker_input::scope)
        );
    });
}

/// The gate walks the whole lineage: an instruction two executions back holds a
/// continuation as one of the parent would.
#[test]
fn an_older_ancestor_keeps_the_gate_closed() {
    let fixture = worker();
    let home = fixture.temp.path();
    let bridge = Bridge::start(home);
    hand_over(&mut fixture.store(), &fixture.id, "go on");
    pass(&fixture);
    fs::remove_file(&bridge.socket).unwrap();
    end_execution(&fixture);
    // Two later executions of the lineage got no instruction and ended.
    let second = continued(&fixture);
    end(home, &second);
    let third = child_of(&fixture, &second, "ag-20261018-000000-123456789a", 3);
    end(home, &third);
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        let refused = retire_before(&service, &third).await.unwrap_err();
        assert!(
            refused.to_string().contains("continuation_unavailable"),
            "{refused}"
        );
    });
}

/// With Bridge taken out of the configuration, an ended worker's published
/// instruction is closed as unknown after the budget, never as not delivered. An
/// unreadable instruction beside it changes nothing.
#[test]
fn removed_bridge_closes_an_ended_worker_as_unknown() {
    let fixture = worker();
    let home = fixture.temp.path();
    let _bridge = Bridge::start(home);
    let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
    pass(&fixture);
    let store = fixture.store();
    // The publication may have arrived without its reply.
    store
        .conn
        .execute(
            "UPDATE commands SET payload_json=json_remove(payload_json,'$.bridge.delivery.accepted')",
            [],
        )
        .unwrap();
    let broken = hand_over(&mut fixture.store(), &fixture.id, "broken");
    store
        .conn
        .execute(
            "UPDATE commands SET payload_json=json_set(payload_json,'$.bridge.kind','other') WHERE id=?",
            [broken],
        )
        .unwrap();
    let file = home.join("config.toml");
    let config = fs::read_to_string(&file).unwrap();
    let kept = config.split("[delivery.bridge]").next().unwrap();
    fs::write(&file, kept).unwrap();
    end_execution(&fixture);
    assert_eq!(pass(&fixture), 0);
    let late = Instant::now().checked_sub(END_BUDGET).unwrap();
    let mut broker = InputBroker::default();
    broker.checked.insert(command, late);
    broker.ending.insert(command, late);
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        assert_eq!(broker.tick(&service).await.unwrap(), 1);
    });
    assert_eq!(
        receipt_of(&fixture, command)["result"],
        json!({"accepted":null,"reason":"bridge_outcome_unknown"})
    );
    assert!(broker.reported.contains(&broken));
}

/// Without a Bridge launch the broker stops reading instructions, and a new
/// launch wakes it again.
#[test]
fn broker_rests_without_a_bridge_launch() {
    let fixture = worker();
    let home = fixture.temp.path();
    let _bridge = Bridge::start(home);
    let id = &fixture.id;
    let route = |route: &str| {
        let value = json!({"route":route});
        let store = fixture.store();
        store.event(id, worker_input::ROUTE_EVENT, &value).unwrap();
    };
    route("direct");
    let mut broker = InputBroker::default();
    block_on(async {
        let writer = Harness::start(home);
        let service = Service::new(home.to_owned()).with_writer(writer.broker());
        assert_eq!(broker.tick(&service).await.unwrap(), 0);
        assert!(broker.quiet);
        route("bridge");
        let command = hand_over(&mut fixture.store(), id, "go on");
        assert!(broker.tick(&service).await.unwrap() > 0);
        assert!(!broker.quiet);
        assert_eq!(receipt_of(&fixture, command)["state"], "claimed");
    });
}

/// Until Bridge has the event, a changed credential or session gets a new target.
/// A publication that arrived without its reply keeps the first one.
#[test]
fn unpublished_instruction_is_addressed_again() {
    for arrived in [false, true] {
        let fixture = worker();
        let bridge = Bridge::start(fixture.temp.path());
        let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
        pass(&fixture);
        if !arrived {
            bridge.with(|state| state.events.clear());
        }
        let store = fixture.store();
        store
            .conn
            .execute(
                "UPDATE commands SET payload_json=json_set(json_remove(payload_json,\
                 '$.bridge.delivery.accepted'),'$.bridge.delivery.target.owner.credential_sha256','old')",
                [],
            )
            .unwrap();
        pass(&fixture);
        assert_eq!(bridge.with(|state| state.events.len()), 1);
        assert_eq!(receipt_of(&fixture, command)["state"], "claimed");
        let input = worker_input::open_inputs(&store.conn)
            .unwrap()
            .remove(0)
            .1
            .unwrap()
            .input;
        let target = input.unwrap().delivery.target.unwrap();
        assert_eq!(target.owner.credential_sha256 == "old", arrived);
    }
}

/// A later steer is published only after the earlier one is over.
#[test]
fn steers_keep_their_order() {
    let fixture = worker();
    let bridge = Bridge::start(fixture.temp.path());
    let first = hand_over(&mut fixture.store(), &fixture.id, "one");
    let second = hand_over(&mut fixture.store(), &fixture.id, "two");
    pass(&fixture);
    pass(&fixture);
    assert_eq!(bridge.with(|state| state.events.len()), 1);
    assert_eq!(receipt_of(&fixture, second)["state"], "pending");
    bridge.deliver(DeliveryState::HookSubmitted);
    pass(&fixture);
    assert_eq!(
        receipt_of(&fixture, first)["result"],
        json!({"accepted":true,"evidence":"hook_submitted"})
    );
    assert_eq!(bridge.with(|state| state.events.len()), 2);
}

/// Bridge's refusal is reported with the reason Run knows, and a running
/// carrier's write is never ended by the broker.
#[test]
fn refusals_name_the_local_reason_and_live_writes_wait() {
    let fixture = worker();
    let bridge = Bridge::start(fixture.temp.path());
    let command = hand_over(&mut fixture.store(), &fixture.id, "one");
    pass(&fixture);
    finish(&mut fixture.store(), &fixture.id, &fixture.attempt);
    bridge.deliver(DeliveryState::Refused);
    pass(&fixture);
    assert_eq!(
        receipt_of(&fixture, command)["result"],
        json!({"accepted":false,"reason":"finish_accepted"})
    );

    let fixture = worker();
    let bridge = Bridge::start(fixture.temp.path());
    let command = hand_over(&mut fixture.store(), &fixture.id, "one");
    pass(&fixture);
    carry(
        &mut fixture.store(),
        fixture.temp.path(),
        &fixture.id,
        &fixture.attempt,
        command,
    );
    bridge.deliver(DeliveryState::Review);
    assert_eq!(pass(&fixture), 0);
    assert!(receipt_of(&fixture, command).get("result").is_none());
}

/// After the harness refused the write, Bridge can still deliver the event through
/// a hook. The orchestrator hears nothing until Bridge's state is final.
#[test]
fn refused_write_waits_for_the_state_of_bridge() {
    for (delivery, result) in [
        (
            DeliveryState::HookSubmitted,
            json!({"accepted":true,"evidence":"hook_submitted"}),
        ),
        (
            DeliveryState::Refused,
            json!({"accepted":false,"reason":"refused"}),
        ),
    ] {
        let fixture = worker();
        let bridge = Bridge::start(fixture.temp.path());
        let command = hand_over(&mut fixture.store(), &fixture.id, "go on");
        pass(&fixture);
        let mut store = fixture.store();
        let (home, id) = (fixture.temp.path(), &fixture.id);
        assert!(carry(&mut store, home, id, &fixture.attempt, command));
        let rejected = json!({"accepted":false,"reason":"native_rejected"});
        store.complete_command(id, command, &rejected).unwrap();
        assert_eq!(pass(&fixture), 0);
        assert!(receipt_of(&fixture, command).get("result").is_none());
        bridge.deliver(delivery);
        pass(&fixture);
        assert_eq!(receipt_of(&fixture, command)["result"], result);
    }
}

/// Every Bridge state maps to one honest end or stays open.
#[test]
fn bridge_states_map_to_honest_ends() {
    use AttemptState as A;
    use DeliveryState as D;
    let input = |expires_at_ms, accepted| HandedInput {
        event_id: "event".into(),
        scope: "scope".into(),
        kind: InputKind::Health,
        text: "text".into(),
        expires_at_ms,
        delivery: InputDelivery {
            accepted,
            ..Default::default()
        },
    };
    let plain = input(None, true);
    let report = |delivery, attempt_state, custody, terminal| {
        let mut status = status(EventReceipt {
            event_id: "event".into(),
            producer: "agent-run".into(),
            destination: FrozenDestination {
                address: ADDRESS.into(),
                route_key: None,
                caller_scope: None,
                destination_scope: None,
            },
            envelope_hash: "a".repeat(64),
            accepted_at_ms: 1,
            acceptance_seq: 1,
            intent_hash: "b".repeat(64),
        });
        status.delivery.delivery = delivery;
        status.delivery.attempt_state = attempt_state;
        status.custody_state = custody;
        bridge_end(Some(&status), &plain, terminal)
    };
    let end = |delivery, attempt, terminal| {
        report(delivery, attempt, CustodyState::Pending, terminal).map(|(end, _)| end)
    };
    for (delivery, attempt, running, ended) in [
        (D::Unhanded, None, None, Some(BridgeEnd::NotDelivered)),
        (
            D::Reserved,
            Some(A::Reserved),
            None,
            Some(BridgeEnd::NotDelivered),
        ),
        (D::Invoking, Some(A::Invoking), None, None),
        (D::Held, Some(A::NativeHeld), None, Some(BridgeEnd::Unknown)),
        (
            D::Review,
            Some(A::OutcomeUnknown),
            Some(BridgeEnd::Unknown),
            Some(BridgeEnd::Unknown),
        ),
        (
            D::Accepted,
            Some(A::NativeAccepted),
            Some(BridgeEnd::NativeReply),
            Some(BridgeEnd::NativeReply),
        ),
        (
            D::Disposed,
            Some(A::OutcomeUnknown),
            Some(BridgeEnd::Unknown),
            Some(BridgeEnd::Unknown),
        ),
        (
            D::Disposed,
            Some(A::KnownUnsent),
            Some(BridgeEnd::NotDelivered),
            Some(BridgeEnd::NotDelivered),
        ),
    ] {
        assert_eq!(end(delivery, attempt, false), running, "{delivery:?}");
        assert_eq!(end(delivery, attempt, true), ended, "{delivery:?}");
    }
    // Only a final state of Bridge itself rules out a later hand-over.
    let pending = CustodyState::Pending;
    for (delivery, attempt, custody, ruled_out) in [
        (D::Accepted, Some(A::NativeAccepted), pending, true),
        (D::HookSubmitted, Some(A::HookSubmitted), pending, true),
        (D::Refused, Some(A::PermanentRefusal), pending, true),
        (D::Disposed, None, pending, true),
        (D::Unhanded, None, CustodyState::Expired, true),
        (D::Unhanded, None, pending, false),
        (D::Reserved, Some(A::Reserved), pending, false),
        (D::Held, Some(A::NativeHeld), pending, false),
        (D::Review, Some(A::OutcomeUnknown), pending, false),
        (D::Disposed, Some(A::OutcomeUnknown), pending, false),
    ] {
        let ended = report(delivery, attempt, custody, true).map(|(_, proof)| proof);
        assert_eq!(ended, Some(ruled_out), "{delivery:?} {custody:?}");
    }
    // An event Bridge confirmed and then lost has no evidence left, and one it
    // never showed proves nothing either.
    assert_eq!(
        bridge_end(None, &plain, false),
        Some((BridgeEnd::Unknown, false))
    );
    assert_eq!(
        bridge_end(None, &input(Some(1), false), false),
        Some((BridgeEnd::Expired, false))
    );
}

/// The launch records one route per execution and a relaunch keeps it, whatever
/// the setting says by then. A first launch that Bridge cannot serve is refused
/// and records nothing, so no instruction is left without a writer.
#[test]
fn launch_fixes_one_route_or_is_refused() {
    let settings: BTreeMap<String, String> = native_owner::SETTINGS
        .map(|key| (key.into(), "/configured".into()))
        .into();
    let active = (
        native_owner::FEATURES.to_owned(),
        native_owner::ACTIVE_INPUT.to_owned(),
    );
    for (setting, managed, owner, expected) in [
        (Setting::Bridge, false, true, Ok(Route::Bridge)),
        (Setting::FrozenBrief, false, true, Err("delivery = \"run\"")),
        (
            Setting::Unconfigured,
            false,
            true,
            Err("observation_token_file"),
        ),
        (
            Setting::Bridge,
            false,
            false,
            Err("BRIDGE_NATIVE_OWNER_CHANNEL"),
        ),
        (
            Setting::Bridge,
            true,
            true,
            Err("BRIDGE_NATIVE_OWNER_CHANNEL"),
        ),
    ] {
        let fixture = Fixture::new();
        let mut store = fixture.store();
        let prep = prepare_supervisor(&mut store, &fixture.id);
        store
            .conn
            .execute("UPDATE agents SET status='starting'", [])
            .unwrap();
        let before = if owner {
            settings.clone()
        } else {
            BTreeMap::new()
        };
        let mut after = before.clone();
        if expected == Ok(Route::Bridge) {
            after.extend([active.clone()]);
        }
        let home = fixture.temp.path();
        block_on(async {
            let writer = Harness::start(home);
            let mut persist = writer.supervisor(home, prep, &fixture.id).await;
            let other = match setting {
                Setting::Bridge => Setting::Unconfigured,
                _ => Setting::Bridge,
            };
            let relaunch = expected.is_ok().then_some(other);
            for setting in std::iter::once(setting).chain(relaunch) {
                let mut environment = before.clone();
                let route = fix_route(
                    &mut persist,
                    &fixture.id,
                    setting,
                    managed,
                    BTreeMap::new(),
                    None,
                    &mut environment,
                )
                .await;
                match (route, expected) {
                    (Ok(route), Ok(expected)) => assert_eq!(route, expected),
                    (Err(error), Err(needs)) => {
                        let error = error.to_string();
                        assert!(error.contains("bridge_required"), "{error}");
                        assert!(error.contains(needs), "{error}");
                    }
                    (route, expected) => panic!("{route:?} instead of {expected:?}"),
                }
                assert_eq!(environment, after);
            }
        });
        let recorded: Vec<String> = store
            .conn
            .prepare("SELECT json_extract(data_json,'$.route') FROM events WHERE kind=?")
            .unwrap()
            .query_map([worker_input::ROUTE_EVENT], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let expected: Vec<_> = expected.iter().map(|route| route.as_str()).collect();
        assert_eq!(recorded, expected);
    }
}

/// A research-only or managed launch takes the Bridge route only when Bridge now
/// offers to register its session, and is refused otherwise. A recorded route,
/// stays without another question; one an older release left direct is refused.
/// The environment gets nothing either way.
#[test]
fn a_supervised_launch_needs_an_offer_only_once() {
    for (recorded, offer, expected) in [
        (None, true, Ok(Route::Bridge)),
        (None, false, Err("did not offer")),
        (Some(Route::Bridge), false, Ok(Route::Bridge)),
        (Some(Route::Direct), false, Err("earlier release")),
        (Some(Route::DirectNoCarrier), true, Err("earlier release")),
    ] {
        let fixture = Fixture::new();
        let mut store = fixture.store();
        let prep = prepare_supervisor(&mut store, &fixture.id);
        store
            .conn
            .execute("UPDATE agents SET status='starting'", [])
            .unwrap();
        if let Some(route) = recorded {
            let data = json!({"route":route.as_str()});
            store
                .event(&fixture.id, worker_input::ROUTE_EVENT, &data)
                .unwrap();
        }
        let home = fixture.temp.path();
        let sockets = tempfile::tempdir().unwrap();
        let directory = sockets.path().canonicalize().unwrap();
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
        let channel = directory.join("c.sock");
        if offer {
            let listener = UnixListener::bind(&channel).unwrap();
            fs::set_permissions(&channel, fs::Permissions::from_mode(0o600)).unwrap();
            std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                std::io::BufRead::read_line(
                    &mut std::io::BufReader::new(&stream),
                    &mut String::new(),
                )
                .unwrap();
                stream.write_all(b"{\"result\":\"ok\"}\n").unwrap();
            });
        }
        let session = supervised_session::Settings {
            channel,
            directory,
            harness: HarnessId::Codex,
            producer_uid: 7,
        };
        block_on(async {
            let writer = Harness::start(home);
            let mut persist = writer.supervisor(home, prep, &fixture.id).await;
            let mut launch = BTreeMap::new();
            let route = fix_route(
                &mut persist,
                &fixture.id,
                Setting::Bridge,
                true,
                BTreeMap::new(),
                Some(&session),
                &mut launch,
            )
            .await;
            match (route, expected) {
                (Ok(route), Ok(expected)) => assert_eq!(route, expected),
                (Err(error), Err(needs)) => {
                    assert!(error.to_string().contains(needs), "{error}");
                }
                (route, expected) => panic!("{route:?} instead of {expected:?}"),
            }
            assert!(launch.is_empty());
        });
    }
}

/// The owner settings withheld from a launch without an explicit finish return to
/// it only with the Bridge route. An execution that an earlier release recorded on
/// another route is refused and gets none of them.
#[test]
fn withheld_owner_settings_return_only_with_the_bridge_route() {
    let settings: BTreeMap<String, String> = native_owner::SETTINGS
        .map(|key| (key.into(), "/configured".into()))
        .into();
    let mut bridged = settings.clone();
    bridged.insert(
        native_owner::FEATURES.into(),
        native_owner::ACTIVE_INPUT.into(),
    );
    let none = BTreeMap::new();
    for (recorded, setting, expected, environment) in [
        (None, Setting::Bridge, Some(Route::Bridge), &bridged),
        (Some(Route::Direct), Setting::Bridge, None, &none),
        (Some(Route::DirectNoCarrier), Setting::Bridge, None, &none),
        (
            Some(Route::Bridge),
            Setting::Unconfigured,
            Some(Route::Bridge),
            &bridged,
        ),
    ] {
        let fixture = Fixture::new();
        let mut store = fixture.store();
        let prep = prepare_supervisor(&mut store, &fixture.id);
        store
            .conn
            .execute("UPDATE agents SET status='starting'", [])
            .unwrap();
        if let Some(route) = recorded {
            store
                .event(
                    &fixture.id,
                    worker_input::ROUTE_EVENT,
                    &json!({"route":route.as_str()}),
                )
                .unwrap();
        }
        let home = fixture.temp.path();
        block_on(async {
            let writer = Harness::start(home);
            let mut persist = writer.supervisor(home, prep, &fixture.id).await;
            let mut launch = BTreeMap::new();
            let route = fix_route(
                &mut persist,
                &fixture.id,
                setting,
                false,
                settings.clone(),
                None,
                &mut launch,
            )
            .await;
            match (route, expected) {
                (Ok(route), Some(expected)) => assert_eq!(route, expected),
                (Err(error), None) => {
                    let error = error.to_string();
                    assert!(error.contains("bridge_required"), "{error}");
                    assert!(error.contains(fixture.id.as_str()), "{error}");
                }
                (route, expected) => panic!("{route:?} instead of {expected:?}"),
            }
            assert_eq!(&launch, environment, "{recorded:?} {setting:?}");
        });
    }
}

/// Frozen settings that let Run add the memory brief take precedence over the
/// Bridge setting, so that launch is refused. OpenCode receives no brief.
#[test]
fn frozen_run_brief_is_not_a_bridge_setting() {
    let home = worker();
    let mut frozen = ProviderConfig::load(home.temp.path()).unwrap().0;
    let store = home.store();
    // A system route has no current configuration to read, only the record.
    let chosen = |frozen: &ProviderConfig, harness| {
        setting(
            &store.conn,
            &home.id,
            home.temp.path(),
            frozen,
            harness,
            true,
        )
        .unwrap()
    };
    let claude = HarnessId::ClaudeCode;
    // What a lineage launched with a Run-delivered brief has stored.
    frozen.memory_brief.delivery = agent_run_config::provider_config::BriefDelivery::Run;
    frozen.memory_brief.enabled = false;
    assert_eq!(chosen(&frozen, claude), Setting::Unconfigured);
    store
        .event(&home.id, "worker_input_setting", &json!({}))
        .unwrap();
    assert_eq!(chosen(&frozen, claude), Setting::Bridge);
    frozen.memory_brief.enabled = true;
    assert_eq!(chosen(&frozen, claude), Setting::FrozenBrief);
    assert_eq!(chosen(&frozen, HarnessId::OpenCode), Setting::Bridge);
}

/// Every launch class of every harness is either carried by Bridge or refused
/// with the missing requirement, before anything is admitted.
#[test]
fn each_launch_class_is_carried_or_refused() {
    /// What the configuration lacks.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Lacks {
        Nothing,
        Setting,
        Owner,
        Registration,
    }
    let text = |harness: HarnessId, lacks: Lacks| {
        let name = harness.as_str();
        let mut bridge = "[delivery.bridge]\nregistration_socket='/b/r'\ncore_socket='/b/c'\ntoken_file='/b/t'\nhost_id='local'\ncodex_store='codex-main'\n".to_owned();
        if lacks != Lacks::Setting {
            bridge.push_str("observation_token_file='/b/o'\nworker_input='bridge'\n");
        }
        if harness == HarnessId::OpenCode && lacks != Lacks::Registration {
            bridge.push_str(
                "[delivery.bridge.opencode_plugin]\npackage='/b/plugin'\nhook_command='/b/hook'\n",
            );
        }
        let environment = if lacks == Lacks::Owner {
            ""
        } else {
            "environment='owner'\n"
        };
        let hooks = if harness == HarnessId::OpenCode || lacks == Lacks::Registration {
            ""
        } else {
            "[[harnesses.HARNESS.hooks]]\nevent='UserPromptSubmit'\ncommand=['/b/bridge-hook','/b/c.sock','x']\n"
        };
        format!(
            "schema_version=2\n[memory_brief]\nenabled=false\n[harnesses.{name}]\nbinary='/bin/true'\nhome='/tmp/h'\n{environment}{hooks}{bridge}[environments.owner.variables]\nBRIDGE_NATIVE_OWNER_CHANNEL='/b/c.sock'\nBRIDGE_NATIVE_OWNER_DIRECTORY='/b/o'\n"
        )
        .replace("HARNESS", name)
    };
    for harness in HarnessId::ALL {
        for (lacks, refused_hooked, refused_supervised) in [
            (Lacks::Nothing, None, None),
            (
                Lacks::Setting,
                Some("observation_token_file"),
                Some("observation_token_file"),
            ),
            (
                Lacks::Owner,
                Some("BRIDGE_NATIVE_OWNER"),
                Some("BRIDGE_NATIVE_OWNER"),
            ),
            // The supervisor registers research-only and managed sessions.
            (
                Lacks::Registration,
                Some(if harness == HarnessId::OpenCode {
                    "opencode_plugin"
                } else {
                    "bridge-hook"
                }),
                None,
            ),
        ] {
            let config: ProviderConfig = toml::from_str(&text(harness, lacks)).unwrap();
            // Explicit finish and legacy completion need the harness's hooks.
            for (supervised, refused) in [(false, refused_hooked), (true, refused_supervised)] {
                let got = require_bridge(&config, &config, harness, supervised)
                    .map_err(|error| error.to_string());
                match refused {
                    None => assert_eq!(got, Ok(()), "{harness} {lacks:?} {supervised}"),
                    Some(needs) => {
                        let error = got.unwrap_err();
                        assert!(error.contains("bridge_required"), "{error}");
                        assert!(error.contains(needs), "{harness} {lacks:?}: {error}");
                    }
                }
            }
        }
    }
}

/// Marks the open restart as complete.
fn finish_restart(fixture: &Fixture) {
    fixture
        .store()
        .conn
        .execute(
            "UPDATE service_restarts SET phase='complete',finished_at=2 WHERE finished_at IS NULL",
            [],
        )
        .unwrap();
}

/// A planned restart that a running worker cannot be told about is refused. One
/// that already began, and one with no such worker, goes on.
#[test]
fn restart_without_bridge_is_refused() {
    let fixture = worker();
    let home = fixture.temp.path();
    let begin = |request: &str, force: bool| {
        let mut call = json!({"request_id":request});
        if force {
            call["force"] = json!(true);
        }
        block_on(async {
            let writer = Harness::start(home);
            let service = Service::new(home.to_owned()).with_writer(writer.broker());
            crate::dispatch::call(&service, "_service_restart_begin", call).await
        })
    };
    let refused = begin("one", false).unwrap_err().to_string();
    assert!(refused.contains("--force"), "{refused}");
    let bridge = Bridge::start(home);
    let first = begin("one", false).unwrap();
    fs::remove_file(&bridge.socket).unwrap();
    assert_eq!(begin("one", false).unwrap(), first);
    finish_restart(&fixture);
    assert!(begin("two", false).is_err());
    let forced = begin("two", true).unwrap();
    assert_ne!(forced, first);
    finish_restart(&fixture);
    end_execution(&fixture);
    begin("three", false).unwrap();
}

/// Notices do not wait behind a steer that the worker has not taken. Two of one
/// kind go one after the other, and the second is not lost.
#[test]
fn notices_pass_a_held_steer() {
    let fixture = worker();
    let bridge = Bridge::start(fixture.temp.path());
    let mut store = fixture.store();
    let steer = hand_over(&mut store, &fixture.id, "held");
    let notice = |store: &mut Store, kind: InputKind, text: &str| {
        let id = &fixture.id;
        store.enqueue(id, "steer", &json!({"text":text})).unwrap();
        let (command, _, _) = store.claim_command(id).unwrap().unwrap();
        store
            .hand_over_command(id, command, kind, text, None)
            .unwrap();
        worker_input::event_id(id, command)
    };
    let first = notice(&mut store, InputKind::Process, "first");
    let second = notice(&mut store, InputKind::Process, "second");
    let wait = notice(&mut store, InputKind::Wait, "wait");
    let published = || {
        bridge.with(|state| {
            let ids = state
                .events
                .iter()
                .map(|event| event.params.event_id.clone());
            ids.collect::<Vec<_>>()
        })
    };
    pass(&fixture);
    let held = worker_input::event_id(&fixture.id, steer);
    assert_eq!(published(), [&held, &first, &wait].map(String::clone));
    bridge.with(|state| state.events[1].status.delivery.delivery = DeliveryState::Accepted);
    pass(&fixture);
    assert_eq!(published(), [held, first, wait, second]);
}

/// Doctor says that no run starts without the Bridge route, and contacts nothing.
/// On that route it names what is missing.
#[test]
fn doctor_names_what_refuses_a_launch() {
    let fixture = worker();
    let home = fixture.temp.path();
    let (mut config, _) = ProviderConfig::load(home).unwrap();
    let codes = |config: &ProviderConfig| {
        let mut findings = Vec::new();
        crate::doctor::worker_input(config, &mut findings);
        findings
            .into_iter()
            .map(|finding| (finding.code, finding.detail))
            .collect::<Vec<_>>()
    };
    let names = |findings: &[(String, String)]| {
        findings
            .iter()
            .map(|(code, _)| code.clone())
            .collect::<Vec<_>>()
    };
    config.delivery.bridge.as_mut().unwrap().worker_input = WorkerInput::Direct;
    assert_eq!(names(&codes(&config)), ["worker_input_bridge_required"]);

    config.delivery.bridge.as_mut().unwrap().worker_input = WorkerInput::Bridge;
    assert_eq!(
        names(&codes(&config)),
        [
            "worker_input_bridge_unavailable",
            "worker_input_owner_unconfigured",
            "worker_input_hook_missing"
        ]
    );

    let bridge = Bridge::start(home);
    bridge.with(|state| state.steer_only = true);
    let (code, detail) = codes(&config).remove(0);
    assert_eq!(code, "worker_input_bridge_unsupported");
    for gap in ["instruction kind", "look up worker sessions"] {
        assert!(detail.contains(gap), "{detail}");
    }
    assert!(!detail.contains("delivery scopes"), "{detail}");
}
