//! Durable state of instructions addressed to a live worker.
//!
//! An instruction is one `commands` row. Its receipt tells the caller where the
//! instruction is now and, once it is over, how it ended.

use agent_run_config::provider_config::{MemoryBrief, ProviderConfig};
use agent_run_domain::{
    Error, Result,
    bridge::BridgeOwner,
    domain::{AgentId, now},
    error::invalid,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Event that records the input route a supervisor fixed at launch.
pub const ROUTE_EVENT: &str = "worker_input_route";

/// Admission event of an execution admitted with the `bridge` input setting.
const SETTING_EVENT: &str = "worker_input_setting";

/// Admission event that holds the `[memory_brief]` keys left out of the identity.
const BRIEF_EVENT: &str = "memory_brief_setting";

/// Event that records one Bridge deployment's confirmation that it closed the
/// delivery scope of an ended execution; its data is [`scope_retirement`].
pub const SCOPE_RETIRED_EVENT: &str = "worker_input_scope_retired";

/// Largest instruction Agent Bridge accepts, in UTF-8 bytes.
pub const BRIDGE_TEXT_BYTES: usize = 64 * 1024;

/// Way instructions reach one execution, fixed when its worker is launched. Only
/// the Bridge route delivers; the others are read from stored executions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// Earlier releases wrote to the harness themselves. Also the reading of an
    /// execution whose launch records no route; it receives no instruction.
    Direct,
    /// Agent Bridge delivers through the supervisor's owner socket.
    Bridge,
    /// Recorded by earlier releases for a launch without a session Bridge
    /// could address.
    DirectNoCarrier,
}

impl Route {
    /// Name stored in [`ROUTE_EVENT`] and shown in receipts.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Bridge => "bridge",
            Self::DirectNoCarrier => "direct_no_carrier",
        }
    }

    /// Reads a stored route name.
    fn parse(name: &str) -> Result<Self> {
        match name {
            "direct" => Ok(Self::Direct),
            "bridge" => Ok(Self::Bridge),
            "direct_no_carrier" => Ok(Self::DirectNoCarrier),
            _ => Err(Error::Integrity("unknown worker input route".into())),
        }
    }
}

/// Returns the route of an execution, or `None` while its launch has not fixed one.
///
/// A launched worker without a recorded route predates the setting or uses a
/// launch path without one; its supervisor refuses instructions.
pub fn route(conn: &Connection, execution: &AgentId) -> Result<Option<Route>> {
    let recorded: Option<String> = conn
        .query_row(
            "SELECT json_extract(data_json,'$.route') FROM events WHERE agent_id=? AND kind=? \
             ORDER BY seq DESC LIMIT 1",
            params![execution.as_str(), ROUTE_EVENT],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(name) = recorded {
        return Route::parse(&name).map(Some);
    }
    let status: String = conn.query_row(
        "SELECT status FROM agents WHERE id=?",
        [execution.as_str()],
        |row| row.get(0),
    )?;
    Ok(match status.as_str() {
        "created" | "starting" => None,
        _ => Some(Route::Direct),
    })
}

/// Explains why Bridge would refuse `text`, or returns `None` when it fits.
pub fn bridge_text_problem(text: &str) -> Option<&'static str> {
    if text.len() > BRIDGE_TEXT_BYTES {
        return Some(
            "steer text exceeds 64 KiB, the limit of the Bridge route; write it to a file the worker can read and steer with its path",
        );
    }
    if text
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Some(
            "steer text contains control characters other than newline, carriage return and tab, which the Bridge route does not carry",
        );
    }
    None
}

/// Checks a steer payload against the limits of the execution's fixed route.
pub(crate) fn check_steer(conn: &Connection, execution: &AgentId, payload: &Value) -> Result<()> {
    if route(conn, execution)? == Some(Route::Bridge)
        && let Some(problem) = payload["text"].as_str().and_then(bridge_text_problem)
    {
        return Err(invalid(problem));
    }
    Ok(())
}

/// Finds the instruction an earlier identical request created.
///
/// The search covers `execution` and the executions it continues, so a repeat
/// after a resume finds the original. Returns the current receipt, `None` for a
/// new or absent `request_id`, or [`Error::Conflict`] when the text differs.
pub(crate) fn replay_steer(
    conn: &Connection,
    execution: &AgentId,
    payload: &Value,
) -> Result<Option<Value>> {
    let Some(request_id) = payload["request_id"].as_str() else {
        return Ok(None);
    };
    let earlier: Option<(i64, String, String)> = conn
        .query_row(
            "WITH RECURSIVE line(id) AS (SELECT ?1 UNION \
             SELECT a.parent_agent_id FROM agents a JOIN line ON a.id=line.id WHERE a.parent_agent_id IS NOT NULL) \
             SELECT c.id,c.agent_id,c.payload_json FROM line JOIN commands c ON c.agent_id=line.id \
             WHERE c.kind='steer' AND json_extract(c.payload_json,'$.request_id')=?2 ORDER BY c.id LIMIT 1",
            params![execution.as_str(), request_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((command, owner, stored)) = earlier else {
        return Ok(None);
    };
    let stored: Value = serde_json::from_str(&stored)?;
    if stored["text"] != payload["text"] {
        return Err(Error::Conflict);
    }
    receipt(conn, &owner.parse()?, command).map(Some)
}

/// Whether an execution in `status` has ended.
fn terminal(status: &str) -> bool {
    matches!(
        status,
        "succeeded" | "failed" | "cancelled" | "lost" | "timed_out"
    )
}

/// Result of a write that started and left no evidence of its end.
fn write_interrupted() -> Value {
    json!({"accepted":null,"reason":"write_interrupted"})
}

/// Builds the current receipt of one steer.
///
/// `result` appears only once the instruction is over. `route` is null until
/// the launch has fixed it. An instruction that Bridge has not taken yet is
/// `pending`, with the reason in `waiting`. A direct instruction whose supervisor
/// took it and died without a result is reported as possibly delivered.
pub fn receipt(conn: &Connection, execution: &AgentId, command: i64) -> Result<Value> {
    let (state, result, payload, status): (String, Option<String>, String, String) = conn
        .query_row(
            "SELECT c.state,c.result_json,c.payload_json,a.status FROM commands c \
             JOIN agents a ON a.id=c.agent_id WHERE c.id=? AND c.agent_id=?",
            params![command, execution.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    let route = route(conn, execution)?;
    let mut receipt = json!({
        "command_id": command,
        "agent_id": execution,
        "kind": "steer",
        "state": state,
        "route": route.map(Route::as_str),
    });
    if state == "completed" {
        if let Some(result) = result {
            receipt["result"] = serde_json::from_str(&result)?;
        }
    } else if state == "claimed" {
        if let Some(input) = handed(&serde_json::from_str(&payload)?)? {
            if !input.delivery.accepted {
                receipt["state"] = "pending".into();
                if let Some(waiting) = input.delivery.waiting {
                    receipt["waiting"] = serde_json::to_value(waiting)?;
                }
            }
        } else if route != Some(Route::Bridge) && terminal(&status) {
            receipt["result"] = write_interrupted();
        }
    }
    Ok(receipt)
}

/// What an instruction to a live worker is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InputKind {
    /// The orchestrator's `steer`.
    Steer,
    /// A service restart warning.
    Restart,
    /// The end of a wait the worker declared.
    Wait,
    /// The exit of a process the worker registered.
    Process,
    /// The result of a native background job.
    NativeJob,
    /// A model health question.
    Health,
}

impl InputKind {
    /// Every kind Agent Run publishes.
    pub const ALL: [Self; 6] = [
        Self::Steer,
        Self::Restart,
        Self::Wait,
        Self::Process,
        Self::NativeJob,
        Self::Health,
    ];

    /// Bridge event kind of this instruction.
    pub fn event_kind(self) -> &'static str {
        match self {
            Self::Steer => "agent-run.steer",
            Self::Restart => "agent-run.restart",
            Self::Wait => "agent-run.wait",
            Self::Process => "agent-run.process",
            Self::NativeJob => "agent-run.native-job",
            Self::Health => "agent-run.health",
        }
    }

    /// Whether Bridge delivers it into an active turn instead of waiting for idle.
    pub fn urgent(self) -> bool {
        matches!(self, Self::Steer | Self::Restart)
    }
}

/// Returns what a command payload is about and when it stops being worth
/// delivering, in Unix milliseconds.
///
/// A payload without `input_kind` is an orchestrator's steer, or was queued by a
/// broker that did not name the kind yet.
pub fn subject(payload: &Value) -> Result<(InputKind, Option<u64>)> {
    let kind = if payload.get("process_watch_id").is_some() {
        InputKind::Process
    } else if payload.get("health_ping").is_some() {
        InputKind::Health
    } else if let Some(kind) = payload.get("input_kind") {
        InputKind::deserialize(kind)?
    } else if payload["native_completion"] == true {
        InputKind::NativeJob
    } else {
        InputKind::Steer
    };
    let expires = payload["expires_at"]
        .as_f64()
        .map(|at| (at * 1_000.) as u64);
    Ok((kind, expires))
}

/// Instruction handed to Bridge, frozen in the command's `payload_json.bridge`.
///
/// Everything except `delivery` never changes after the hand-over, so every
/// publication of the event is identical.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HandedInput {
    /// Stable event identity from [`event_id`].
    pub event_id: String,
    /// Delivery scope of the execution from [`scope`].
    pub scope: String,
    /// Subject of the instruction, which also decides its urgency.
    pub kind: InputKind,
    /// Exact text Bridge delivers.
    pub text: String,
    /// Time in Unix milliseconds after which Bridge must not deliver it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
    /// Publication progress, written only by the broker.
    #[serde(default)]
    pub delivery: InputDelivery,
}

/// Broker's progress in giving one instruction to Bridge.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputDelivery {
    /// Destination, set before the first publication and fixed by custody.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<InputTarget>,
    /// Bridge confirmed custody. From here only Bridge delivers it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub accepted: bool,
    /// Why the instruction has not reached Bridge yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<InputWait>,
    /// Bridge reported a final state of the undelivered event when the
    /// instruction ended, so it is never handed over later.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ruled_out: bool,
}

/// Fixed Bridge deployment and session address of one instruction.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputTarget {
    /// Bridge deployment and producer identity that publishes the event.
    pub owner: BridgeOwner,
    /// Canonical address of the worker's native session.
    pub address: String,
}

/// Reason an instruction is still with Agent Run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputWait {
    /// The worker's session has no Bridge address yet.
    WaitingForSession,
    /// Bridge did not take the event; the same event is published again.
    BridgeUnavailable,
}

/// End of an instruction as Bridge reports it, without a result from the carrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeEnd {
    /// The harness accepted a native message.
    NativeReply,
    /// A hook put the text into the worker's context.
    HookSubmitted,
    /// The event expired before any delivery.
    Expired,
    /// The event was never delivered and never will be.
    NotDelivered,
    /// The event may have been delivered.
    Unknown,
}

/// Broker's change to one instruction on the Bridge route.
#[derive(Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InputChange {
    /// Records publication progress.
    Delivery(InputDelivery),
    /// Ends the instruction.
    Settle {
        /// How it ended.
        end: BridgeEnd,
        /// Bridge's own final state says that the event is never handed over
        /// later; absence of an event or of a report says nothing.
        ruled_out: bool,
    },
}

/// Write recorded for an instruction that has no result yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenWrite {
    /// No carrier started to write it.
    None,
    /// The carrier that started the write still runs and will report.
    Live,
    /// The carrier that started the write is gone.
    Lost,
}

/// Instruction of a Bridge launch that has no result yet.
pub struct OpenInput {
    /// Execution the instruction belongs to.
    pub execution: AgentId,
    /// Command of the instruction.
    pub command: i64,
    /// Handed text and progress; `None` when the supervisor ended before the hand-over.
    pub input: Option<HandedInput>,
    /// Whether the execution has ended.
    pub terminal: bool,
    /// Write recorded so far.
    pub write: OpenWrite,
}

/// Lists the executions that have not ended and use the Bridge route.
pub fn bridge_launches(conn: &Connection) -> Result<Vec<AgentId>> {
    let mut statement = conn.prepare_cached(
        "SELECT a.id FROM agents a WHERE a.status IN ('created','starting','running','cancelling') \
         AND (SELECT json_extract(e.data_json,'$.route') FROM events e \
           WHERE e.agent_id=a.id AND e.kind=? ORDER BY e.seq DESC LIMIT 1)='bridge'",
    )?;
    let rows = statement.query_map([ROUTE_EVENT], |row| row.get::<_, String>(0))?;
    rows.map(|row| row?.parse()).collect()
}

/// Lists the instructions of Bridge launches that the broker still has to end.
///
/// Oldest first, each with its command. An unreadable row is an error of its own
/// and hides no other. A claimed instruction without a hand-over appears only
/// after its execution ended, because until then the supervisor hands it over.
pub fn open_inputs(conn: &Connection) -> Result<Vec<(i64, Result<OpenInput>)>> {
    read_open(conn, None)
}

/// Lists the delivery scopes of ended executions that Bridge has not confirmed closed.
///
/// An execution is listed once per Bridge deployment that may hold an event of
/// it, until [`SCOPE_RETIRED_EVENT`] is recorded for it and that deployment.
/// Without `continued`
/// every published instruction counts, whatever result it got. With it the list
/// covers that execution and the ones it continues, and only the instructions
/// Bridge could still hand over: those without a result that says the native
/// write was made (`accepted: true`) and without Bridge's final state
/// ([`InputDelivery::ruled_out`]). A deployment that cannot be read is left out.
pub fn unretired_scopes(
    conn: &Connection,
    continued: Option<&AgentId>,
) -> Result<Vec<(AgentId, BridgeOwner)>> {
    let only = if continued.is_some() {
        "c.agent_id IN (SELECT id FROM line) AND NOT (c.state='completed' \
         AND (json_type(c.result_json,'$.accepted') IS 'true' \
         OR json_type(c.payload_json,'$.bridge.delivery.ruled_out') IS 'true'))"
    } else {
        "?1 IS NULL"
    };
    let mut statement = conn.prepare_cached(&format!(
        "WITH RECURSIVE line(id) AS (SELECT ?1 UNION \
         SELECT a.parent_agent_id FROM agents a JOIN line ON a.id=line.id) \
         SELECT DISTINCT c.agent_id,json_extract(c.payload_json,'$.bridge.delivery.target.owner') \
         FROM commands c JOIN agents a ON a.id=c.agent_id \
         WHERE {only} AND json_type(c.payload_json,'$.bridge.delivery.target.owner')='object' \
           AND a.status IN ('succeeded','failed','cancelled','lost','timed_out') \
           AND NOT EXISTS (SELECT 1 FROM events e WHERE e.agent_id=c.agent_id AND e.kind=?2 \
             AND json_extract(e.data_json,'$.registration_socket') \
               IS json_extract(c.payload_json,'$.bridge.delivery.target.owner.registration_socket') \
             AND json_extract(e.data_json,'$.core_socket') \
               IS json_extract(c.payload_json,'$.bridge.delivery.target.owner.core_socket') \
             AND json_extract(e.data_json,'$.token_file') \
               IS json_extract(c.payload_json,'$.bridge.delivery.target.owner.token_file') \
             AND json_extract(e.data_json,'$.producer') \
               IS json_extract(c.payload_json,'$.bridge.delivery.target.owner.producer')) \
         ORDER BY c.agent_id",
    ))?;
    let rows = statement.query_map(
        params![continued.map(AgentId::as_str), SCOPE_RETIRED_EVENT],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )?;
    let mut found = Vec::new();
    for row in rows {
        let (execution, owner) = row?;
        if let (Ok(execution), Ok(owner)) = (execution.parse(), serde_json::from_str(&owner)) {
            found.push((execution, owner));
        }
    }
    Ok(found)
}

/// Keeps settings unknown to releases up to 0.40.0 out of the launch identity an
/// admission stores.
///
/// Those releases refuse an identity with an unknown key, so `delivery.bridge`'s
/// `worker_input` and `[memory_brief]`'s `delivery` and `pull_generation` become
/// events of the execution instead; defaults are never written. A continuation
/// inherits the input setting of `parent`, while its admission already carries
/// the parent's brief keys in `identity` (see [`brief_setting`]). A brief left at
/// its defaults is dropped whole, as those releases write it. Runs in the
/// admission transaction after the execution was inserted and leaves `identity`
/// as given when it names no such setting.
///
/// # Errors
/// The identity's configuration is malformed, or the store cannot be written.
pub(crate) fn record_setting(
    tx: &Connection,
    execution: &AgentId,
    parent: Option<&AgentId>,
    identity: &Value,
) -> Result<()> {
    let mut stored = identity.clone();
    let route = stored
        .pointer_mut("/provider_config/delivery/bridge")
        .and_then(Value::as_object_mut)
        .and_then(|bridge| bridge.remove("worker_input"));
    let mut brief = serde_json::Map::new();
    if let Some(table) = stored
        .pointer_mut("/provider_config/memory_brief")
        .and_then(Value::as_object_mut)
    {
        for key in ["delivery", "pull_generation"] {
            if let Some(value) = table.remove(key) {
                brief.insert(key.into(), value);
            }
        }
    }
    if !brief.is_empty()
        && let Some(config) = stored["provider_config"].as_object_mut()
        && MemoryBrief::deserialize(&config["memory_brief"])?.is_default()
    {
        config.remove("memory_brief");
    }
    let inherited = parent.map_or(Ok(false), |parent| bridge_setting(tx, parent))?;
    if route.is_some() || !brief.is_empty() {
        stored["provider_config_snapshot"] =
            ProviderConfig::snapshot_document(&stored["provider_config"])?;
        tx.execute(
            "UPDATE agents SET identity_json=? WHERE id=?",
            params![serde_json::to_string(&stored)?, execution.as_str()],
        )?;
    }
    if inherited || route.as_ref().is_some_and(|value| value == "bridge") {
        crate::tx_event(tx, execution, SETTING_EVENT, None, None, &json!({}))?;
    }
    if !brief.is_empty() {
        crate::tx_event(tx, execution, BRIEF_EVENT, None, None, &brief.into())?;
    }
    Ok(())
}

/// Whether the configuration the execution was admitted with selected the
/// Bridge route. A launch reads it only without a current configuration.
pub fn bridge_setting(conn: &Connection, execution: &AgentId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM events WHERE agent_id=? AND kind=?)")?
        .query_row(params![execution.as_str(), SETTING_EVENT], |row| row.get(0))?)
}

/// The `[memory_brief]` keys the execution was admitted with that its stored
/// identity leaves out, as one object to lay over that table; `None` when the
/// identity is complete.
pub fn brief_setting(conn: &Connection, execution: &AgentId) -> Result<Option<Value>> {
    let data: Option<String> = conn
        .prepare_cached(
            "SELECT data_json FROM events WHERE agent_id=? AND kind=? ORDER BY seq DESC LIMIT 1",
        )?
        .query_row(params![execution.as_str(), BRIEF_EVENT], |row| row.get(0))
        .optional()?;
    Ok(data.map(|text| serde_json::from_str(&text)).transpose()?)
}

/// Reads all open instructions, or only `command`.
fn read_open(conn: &Connection, command: Option<i64>) -> Result<Vec<(i64, Result<OpenInput>)>> {
    let only = if command.is_some() {
        "c.id=?2"
    } else {
        "?2 IS NULL"
    };
    let mut statement = conn.prepare_cached(&format!(
        "SELECT c.id,c.agent_id,c.payload_json,a.status,c.result_json IS NOT NULL,\
         EXISTS(SELECT 1 FROM attempts t WHERE t.agent_id=a.id AND t.ownership_active=1 \
           AND t.id=json_extract(c.result_json,'$.write_started.attempt_id')) \
         FROM commands c JOIN agents a ON a.id=c.agent_id \
         WHERE {only} AND c.state='claimed' AND (json_type(c.payload_json,'$.bridge')='object' \
           OR (c.kind='steer' AND a.status IN ('succeeded','failed','cancelled','lost','timed_out') \
             AND (SELECT json_extract(e.data_json,'$.route') FROM events e \
               WHERE e.agent_id=c.agent_id AND e.kind=?1 ORDER BY e.seq DESC LIMIT 1)='bridge')) \
         ORDER BY c.id",
    ))?;
    let rows = statement.query_map(params![ROUTE_EVENT, command], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, bool>(4)?,
            row.get::<_, bool>(5)?,
        ))
    })?;
    rows.map(|row| {
        let (command, execution, payload, status, started, owned) = row?;
        let terminal = terminal(&status);
        let open = || {
            Ok(OpenInput {
                execution: execution.parse()?,
                command,
                input: handed(&serde_json::from_str(&payload)?)?,
                terminal,
                write: match (started, owned && !terminal) {
                    (false, _) => OpenWrite::None,
                    (true, true) => OpenWrite::Live,
                    (true, false) => OpenWrite::Lost,
                },
            })
        };
        Ok((command, open()))
    })
    .collect()
}

/// Answer to a carrier that asks to write one instruction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WriteStart {
    /// The start is recorded; the caller must write the input exactly once.
    Started {
        /// Command that receives the result.
        command_id: i64,
    },
    /// The instruction is over; nothing may be written.
    Finished {
        /// Stored result of the command.
        result: Value,
    },
    /// An earlier write started and left no result; nothing may be written.
    Interrupted {
        /// Command without a result.
        command_id: i64,
    },
    /// Nothing was recorded and nothing may be written now.
    Refused {
        /// Why the execution does not take the instruction.
        reason: WriteRefusal,
    },
}

/// Why an execution does not take an instruction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteRefusal {
    /// The event belongs to another execution or attempt.
    ActorMismatch,
    /// The event names no instruction that was handed to Bridge.
    InvalidRequest,
    /// The execution ended or its finish was accepted.
    Finished,
    /// A cancellation is waiting.
    Cancelled,
    /// The health question or process result no longer fits the worker's state.
    Stale,
}

const EVENT_PREFIX: &str = "agent-run.input:";

/// Returns the Bridge event identity of one command.
pub fn event_id(execution: &AgentId, command: i64) -> String {
    format!("{EVENT_PREFIX}{execution}:{command}")
}

/// Whether an event identity belongs to Agent Run's instructions.
pub fn is_event_id(event_id: &str) -> bool {
    event_id.starts_with(EVENT_PREFIX)
}

/// Returns the Bridge delivery scope of one execution's instructions.
pub fn scope(execution: &AgentId) -> String {
    format!("agent-run:input:{execution}")
}

/// Splits an event identity into its execution and command.
fn parse_event_id(event_id: &str) -> Option<(&str, i64)> {
    let (execution, command) = event_id.strip_prefix(EVENT_PREFIX)?.rsplit_once(':')?;
    Some((execution, command.parse().ok()?))
}

/// Finds the command of a Bridge event that still waits for its one write.
///
/// Returns the command and what was handed over. `Err` holds the answer for an
/// event that may not be written: foreign, unknown, over, or already started. The
/// inner result is not a failure.
pub fn find_write(
    conn: &Connection,
    execution: &AgentId,
    event: &str,
    event_scope: Option<&str>,
) -> Result<std::result::Result<(i64, HandedInput), WriteStart>> {
    let refused = |reason| Ok(Err(WriteStart::Refused { reason }));
    let Some((target, command)) = parse_event_id(event) else {
        return refused(WriteRefusal::InvalidRequest);
    };
    if target != execution.as_str() || event_scope.is_some_and(|value| value != scope(execution)) {
        return refused(WriteRefusal::ActorMismatch);
    }
    let Some(row) = CommandRow::read(conn, execution, command)? else {
        return refused(WriteRefusal::InvalidRequest);
    };
    let Some(input) = handed(&row.payload)?.filter(|input| input.event_id == event) else {
        return refused(WriteRefusal::InvalidRequest);
    };
    Ok(match row.result {
        None => Ok((command, input)),
        Some(_) if row.claimed => Err(WriteStart::Interrupted {
            command_id: command,
        }),
        Some(result) => Err(WriteStart::Finished { result }),
    })
}

/// Reads the handed part of a command payload, if it was handed to Bridge.
fn handed(payload: &Value) -> Result<Option<HandedInput>> {
    match payload.get("bridge") {
        Some(value) => Ok(Some(HandedInput::deserialize(value)?)),
        None => Ok(None),
    }
}

/// Data of a [`SCOPE_RETIRED_EVENT`]: the deployment of `owner`, as the paths
/// and producer that select Bridge's scope. A rotated credential is the same.
pub fn scope_retirement(owner: &BridgeOwner) -> Value {
    json!({
        "registration_socket": owner.registration_socket,
        "core_socket": owner.core_socket,
        "token_file": owner.token_file,
        "producer": owner.producer,
    })
}

/// Whether the deployment of `owner` confirmed that it closed the execution's
/// delivery scope.
fn scope_retired(conn: &Connection, execution: &AgentId, owner: &BridgeOwner) -> Result<bool> {
    let deployment = scope_retirement(owner);
    let mut statement =
        conn.prepare_cached("SELECT data_json FROM events WHERE agent_id=? AND kind=?")?;
    let mut rows = statement.query(params![execution.as_str(), SCOPE_RETIRED_EVENT])?;
    while let Some(row) = rows.next()? {
        if serde_json::from_str::<Value>(&row.get::<_, String>(0)?)? == deployment {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a command was handed to Bridge delivery.
pub(crate) fn is_handed(conn: &Connection, command: i64) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT json_type(payload_json,'$.bridge') IS NOT NULL FROM commands WHERE id=?",
        [command],
        |row| row.get(0),
    )?)
}

/// One claimed or completed command as the hand-over rules see it.
struct CommandRow {
    /// Whether the command still has no final result.
    claimed: bool,
    /// Decoded `payload_json`.
    payload: Value,
    /// Final result, or the `write_started` marker of a claimed command.
    result: Option<Value>,
}

impl CommandRow {
    /// Reads one instruction; `None` for a pending or foreign command or a cancellation.
    fn read(conn: &Connection, execution: &AgentId, command: i64) -> Result<Option<Self>> {
        let row: Option<(String, String, Option<String>)> = conn
            .query_row(
                "SELECT state,payload_json,result_json FROM commands \
                 WHERE id=? AND agent_id=? AND kind<>'cancel' AND state<>'pending'",
                params![command, execution.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((state, payload, result)) = row else {
            return Ok(None);
        };
        Ok(Some(Self {
            claimed: state == "claimed",
            payload: serde_json::from_str(&payload)?,
            result: result.map(|text| serde_json::from_str(&text)).transpose()?,
        }))
    }
}

/// Stores the handed part of a claimed command.
fn store_handed(
    conn: &Connection,
    command: i64,
    payload: &mut Value,
    input: &HandedInput,
) -> Result<()> {
    payload["bridge"] = serde_json::to_value(input)?;
    conn.execute(
        "UPDATE commands SET payload_json=? WHERE id=? AND state='claimed'",
        params![serde_json::to_string(payload)?, command],
    )?;
    Ok(())
}

/// Leaves a handed command open after a write that provably sent nothing.
///
/// Bridge keeps custody and may try again, so only the write marker is cleared.
/// Returns false for a command that was not handed to Bridge.
pub(crate) fn reopen(conn: &Connection, execution: &AgentId, command: i64) -> Result<bool> {
    Ok(conn.execute(
        "UPDATE commands SET result_json=NULL WHERE id=? AND agent_id=? AND state='claimed' \
         AND json_type(payload_json,'$.bridge')='object'",
        params![command, execution.as_str()],
    )? == 1)
}

/// Tells the bound orchestrator about its steer that Bridge did not deliver.
///
/// Runs in the transaction that stores `result`. Direct commands, delivered
/// instructions and service-made instructions send nothing.
pub(crate) fn completed(
    conn: &Connection,
    execution: &AgentId,
    command: i64,
    result: &Value,
) -> Result<()> {
    if result["accepted"] == true {
        return Ok(());
    }
    let Some(row) = CommandRow::read(conn, execution, command)? else {
        return Ok(());
    };
    let Some(input) = handed(&row.payload)?.filter(|input| input.kind == InputKind::Steer) else {
        return Ok(());
    };
    let reason = result["reason"].as_str().unwrap_or("no reason recorded");
    let message = if result["accepted"] == false {
        format!(
            "Agent Run did not deliver steer #{command}: {reason}. The worker did not receive it."
        )
    } else {
        // Only a closed scope rules out that Bridge still hands the event over.
        let closed = match &input.delivery.target {
            Some(target) => scope_retired(conn, execution, &target.owner)?,
            None => false,
        };
        let promise = if closed {
            "It will not be sent again."
        } else {
            "Agent Run will not repeat it, but Agent Bridge has not confirmed that it dropped it, so it may still arrive."
        };
        format!(
            "Agent Run cannot tell whether steer #{command} reached the worker: {reason}. {promise} Check the transcript before you repeat it."
        )
    };
    let attempt: Option<String> = conn
        .query_row(
            "SELECT id FROM attempts WHERE agent_id=? ORDER BY number DESC LIMIT 1",
            [execution.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(attempt) = attempt else {
        return Ok(());
    };
    crate::health::risk_notice(
        conn,
        execution,
        &attempt,
        &format!("steer-{command}"),
        "worker_input",
        &message,
        now(),
    )
}

/// Lists the orchestrator's steers of an ended Bridge launch that are not known
/// to have reached the worker, each with its recorded reason.
///
/// The reason is `None` while Bridge has not said how the steer ended. Other
/// routes return nothing.
pub fn unconfirmed_steers(
    conn: &Connection,
    execution: &AgentId,
) -> Result<Vec<(i64, Option<String>)>> {
    if route(conn, execution)? != Some(Route::Bridge) {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare(
        "SELECT id,payload_json,CASE state WHEN 'completed' THEN result_json END FROM commands \
         WHERE agent_id=? AND kind='steer' ORDER BY id",
    )?;
    let rows = statement.query_map([execution.as_str()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    })?;
    let mut steers = Vec::new();
    for row in rows {
        let (command, payload, result) = row?;
        let result: Value = result.map_or(Ok(Value::Null), |text| serde_json::from_str(&text))?;
        if result["accepted"] != true
            && subject(&serde_json::from_str(&payload)?)?.0 == InputKind::Steer
        {
            steers.push((command, result["reason"].as_str().map(str::to_owned)));
        }
    }
    Ok(steers)
}

/// Names why an execution can no longer receive an instruction.
fn undelivered_reason(conn: &Connection, execution: &AgentId) -> Result<&'static str> {
    let (finished, cancelled, status): (bool, bool, String) = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM attempts t JOIN worker_lifecycle l ON l.attempt_id=t.id \
           WHERE t.agent_id=a.id AND l.finish_json IS NOT NULL),\
         EXISTS(SELECT 1 FROM commands c WHERE c.agent_id=a.id AND c.kind='cancel'),a.status \
         FROM agents a WHERE a.id=?",
        [execution.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    Ok(if finished {
        "finish_accepted"
    } else if cancelled {
        "cancelled"
    } else if terminal(&status) {
        "agent_terminal"
    } else {
        "refused"
    })
}

impl crate::Store<'_> {
    /// Applies one broker change to an open instruction of a Bridge launch.
    ///
    /// Returns false when nothing was changed because the instruction is over or
    /// a running carrier is writing it; its own result then decides. A write whose
    /// carrier is gone ends as possibly delivered, whatever `change` says. The
    /// target may change only until Bridge confirmed custody; replacing it later,
    /// removing it or withdrawing custody is [`Error::Conflict`]. Once the
    /// execution has ended no target is set or replaced: that change is false
    /// too, so [`unretired_scopes`] read after the end misses no publication.
    pub fn update_input(
        &mut self,
        execution: &AgentId,
        command: i64,
        change: &InputChange,
    ) -> Result<bool> {
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let Some((_, open)) = read_open(&tx, Some(command))?.pop() else {
            return Ok(false);
        };
        let open = open?;
        if open.execution != *execution {
            return Ok(false);
        }
        match change {
            InputChange::Delivery(delivery) => {
                let mut input = open.input.ok_or(Error::Conflict)?;
                let current = &input.delivery;
                if (current.accepted && !(delivery.accepted && current.target == delivery.target))
                    || (delivery.target.is_none()
                        && (current.target.is_some() || delivery.accepted))
                {
                    return Err(Error::Conflict);
                }
                // Every target is stored before the end, so a continuation sees
                // each scope an instruction of this execution can reach.
                if open.terminal && delivery.target != current.target {
                    return Ok(false);
                }
                input.delivery = delivery.clone();
                let mut row = CommandRow::read(&tx, execution, command)?.ok_or(Error::Conflict)?;
                store_handed(&tx, command, &mut row.payload, &input)?;
            }
            InputChange::Settle { end, ruled_out } => {
                if *ruled_out && open.write == OpenWrite::None {
                    let mut input = open.input.ok_or(Error::Conflict)?;
                    input.delivery.ruled_out = true;
                    let mut row =
                        CommandRow::read(&tx, execution, command)?.ok_or(Error::Conflict)?;
                    store_handed(&tx, command, &mut row.payload, &input)?;
                }
                let result = match (open.write, end) {
                    (OpenWrite::Live, _) => return Ok(false),
                    (OpenWrite::Lost, _) => write_interrupted(),
                    (OpenWrite::None, BridgeEnd::NativeReply) => {
                        json!({"accepted":true,"evidence":"native_reply"})
                    }
                    (OpenWrite::None, BridgeEnd::HookSubmitted) => {
                        json!({"accepted":true,"evidence":"hook_submitted"})
                    }
                    (OpenWrite::None, BridgeEnd::Expired) => {
                        json!({"accepted":false,"reason":"expired"})
                    }
                    (OpenWrite::None, BridgeEnd::NotDelivered) => {
                        json!({"accepted":false,"reason":undelivered_reason(&tx, execution)?})
                    }
                    (OpenWrite::None, BridgeEnd::Unknown) => {
                        json!({"accepted":null,"reason":"bridge_outcome_unknown"})
                    }
                };
                crate::journal::complete_command_in(&tx, execution, command, &result)?;
            }
        }
        tx.commit()?;
        Ok(true)
    }

    /// Hands one claimed command to Bridge delivery and freezes what it says.
    ///
    /// Repeating the identical hand-over is a no-op. Returns false when Bridge
    /// cannot carry `text`; the command is then completed as refused. A command
    /// that is not claimed, was handed over differently, or belongs to an
    /// execution launched on another route is [`Error::Conflict`].
    pub fn hand_over_command(
        &mut self,
        execution: &AgentId,
        command: i64,
        kind: InputKind,
        text: &str,
        expires_at_ms: Option<u64>,
    ) -> Result<bool> {
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let mut row = CommandRow::read(&tx, execution, command)?
            .filter(|row| row.claimed)
            .ok_or(Error::Conflict)?;
        if let Some(input) = handed(&row.payload)? {
            let same =
                input.kind == kind && input.text == text && input.expires_at_ms == expires_at_ms;
            return if same { Ok(true) } else { Err(Error::Conflict) };
        }
        if route(&tx, execution)? != Some(Route::Bridge) {
            return Err(Error::Conflict);
        }
        let input = HandedInput {
            event_id: event_id(execution, command),
            scope: scope(execution),
            kind,
            text: text.into(),
            expires_at_ms,
            delivery: InputDelivery::default(),
        };
        let problem = bridge_text_problem(text);
        store_handed(&tx, command, &mut row.payload, &input)?;
        if let Some(problem) = problem {
            let result = json!({"accepted":false,"reason":"refused","detail":problem});
            crate::journal::complete_command_in(&tx, execution, command, &result)?;
        }
        tx.commit()?;
        Ok(problem.is_none())
    }

    /// Whether the fact a service-made instruction reports still holds for `attempt`.
    ///
    /// The claim checks the same when the supervisor takes the command. Bridge may
    /// hold the event long after that, so its carrier checks again before the write.
    fn still_true(
        &self,
        execution: &AgentId,
        attempt: &str,
        command: i64,
        kind: InputKind,
    ) -> Result<bool> {
        let payload = || -> Result<Value> {
            let raw: String = self.conn.query_row(
                "SELECT payload_json FROM commands WHERE id=?",
                [command],
                |row| row.get(0),
            )?;
            Ok(serde_json::from_str(&raw)?)
        };
        match kind {
            InputKind::Health => self.health_command_current(execution, &payload()?, true, now()),
            InputKind::Process => {
                let payload = payload()?;
                let watch = payload["process_watch_id"].as_str().unwrap_or_default();
                Ok(crate::process_watches::claimed_completion(
                    &self.conn,
                    execution.as_str(),
                    attempt,
                    command,
                    watch,
                )?
                .is_some())
            }
            InputKind::Steer | InputKind::Restart | InputKind::Wait | InputKind::NativeJob => {
                Ok(true)
            }
        }
    }

    /// Records that `attempt` is about to write the instruction of a Bridge event.
    ///
    /// Only [`WriteStart::Started`] allows the write, and an event gets it at most
    /// once, also after a supervisor crash. The checks and the marker commit
    /// together, so a finish, a cancellation or a settlement either comes first
    /// and stops the write or finds it already started.
    pub fn begin_command_write(
        &mut self,
        execution: &AgentId,
        attempt: &str,
        event: &str,
        event_scope: Option<&str>,
    ) -> Result<WriteStart> {
        let refused = |reason| Ok(WriteStart::Refused { reason });
        let tx = crate::writer::WriteTx::begin(&self.conn)?;
        let (command, input) = match find_write(&tx, execution, event, event_scope)? {
            Ok(found) => found,
            Err(over) => return Ok(over),
        };
        // A run without an explicit finish has no lifecycle row and accepts no finish.
        let running: Option<bool> = tx
            .query_row(
                "SELECT a.status='running' AND l.finish_json IS NULL FROM attempts t \
                 JOIN agents a ON a.id=t.agent_id LEFT JOIN worker_lifecycle l ON l.attempt_id=t.id \
                 WHERE t.id=? AND t.agent_id=? AND t.ownership_active=1 AND t.finished_at IS NULL",
                params![attempt, execution.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        match running {
            None => return refused(WriteRefusal::ActorMismatch),
            Some(false) => return refused(WriteRefusal::Finished),
            Some(true) => {}
        }
        if self.cancel_pending(execution)? {
            return refused(WriteRefusal::Cancelled);
        }
        if !self.still_true(execution, attempt, command, input.kind)? {
            return refused(WriteRefusal::Stale);
        }
        let marker = json!({"write_started":{"at":now(),"attempt_id":attempt}});
        tx.execute(
            "UPDATE commands SET result_json=? WHERE id=? AND state='claimed' AND result_json IS NULL",
            params![marker.to_string(), command],
        )?;
        tx.commit()?;
        Ok(WriteStart::Started {
            command_id: command,
        })
    }
}
