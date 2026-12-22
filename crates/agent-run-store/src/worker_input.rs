//! Durable state of instructions addressed to a live worker.
//!
//! An instruction is one `commands` row. Its receipt tells the caller where the
//! instruction is now and, once it is over, how it ended.

use agent_run_domain::{Error, Result, domain::AgentId, error::invalid};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

/// Event that records the input route a supervisor fixed at launch.
pub const ROUTE_EVENT: &str = "worker_input_route";

/// Largest instruction Agent Bridge accepts, in UTF-8 bytes.
pub const BRIDGE_TEXT_BYTES: usize = 64 * 1024;

/// Way instructions reach one execution, fixed when its worker is launched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// The supervisor writes to the harness itself.
    Direct,
    /// Agent Bridge delivers through the supervisor's owner socket.
    Bridge,
    /// The setting asks for Bridge, but this launch has no session Bridge can
    /// address, so the supervisor writes to the harness itself.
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
/// launch path without one; its supervisor always writes directly.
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

/// Builds the current receipt of one steer.
///
/// `result` appears only once the instruction is over. `route` is null until
/// the launch has fixed it.
pub fn receipt(conn: &Connection, execution: &AgentId, command: i64) -> Result<Value> {
    let (state, result): (String, Option<String>) = conn.query_row(
        "SELECT state,result_json FROM commands WHERE id=? AND agent_id=?",
        params![command, execution.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let mut receipt = json!({
        "command_id": command,
        "agent_id": execution,
        "kind": "steer",
        "state": state,
        "route": route(conn, execution)?.map(Route::as_str),
    });
    if state == "completed"
        && let Some(result) = result
    {
        receipt["result"] = serde_json::from_str(&result)?;
    }
    Ok(receipt)
}
