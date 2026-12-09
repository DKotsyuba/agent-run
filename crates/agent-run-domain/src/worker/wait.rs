//! The explicit `wait` worker tool: a declared, bounded reason for being idle.

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Explicit-completion catalog that adds `wait` to the plain finish catalog.
/// Earlier catalogs (v4, v5, v6) stay recognized for already running workers.
pub const WAIT_CATALOG_VERSION: u32 = 7;
/// Longest accepted explicit timeout, one day, in seconds.
pub const MAX_WAIT_SECONDS: u64 = 86_400;
/// Longest accepted reason, in UTF-8 bytes.
pub const MAX_WAIT_REASON: usize = 200;

/// One declared wait. Carries no agent, run, attempt or token: the private MCP
/// binds those. The pid must belong to the worker's own process tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WaitRequest {
    /// Short single-line statement of what the worker is waiting for.
    pub reason: String,
    /// Optional process of this worker's own tree; Agent Run watches it and
    /// wakes the worker when it exits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<i32>,
    /// Optional bound after which Agent Run wakes the worker anyway. Without
    /// it the configured maximum applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
}

impl WaitRequest {
    /// Decode the closed request; explicit nulls and unknown fields are refused.
    pub fn decode(value: Value) -> Result<Self> {
        if value
            .as_object()
            .is_some_and(|fields| fields.values().any(Value::is_null))
        {
            return Err(Error::Validation(
                "wait arguments must not contain null values".into(),
            ));
        }
        let request: Self = serde_json::from_value(value).map_err(|_| {
            Error::Validation(
                "wait takes `reason` (required) and optional `pid` and `timeout_seconds`".into(),
            )
        })?;
        request.validate()?;
        Ok(request)
    }

    /// Bound every field before any effect.
    pub fn validate(&self) -> Result<()> {
        let reason = self.reason.trim();
        if reason.is_empty()
            || self.reason.len() > MAX_WAIT_REASON
            || self.reason.chars().any(char::is_control)
        {
            return Err(Error::Validation(format!(
                "wait reason must be 1–{MAX_WAIT_REASON} UTF-8 bytes on one line"
            )));
        }
        if self.pid.is_some_and(|pid| pid <= 1) {
            return Err(Error::Validation("wait pid must be greater than 1".into()));
        }
        if self
            .timeout_seconds
            .is_some_and(|seconds| !(1..=MAX_WAIT_SECONDS).contains(&seconds))
        {
            return Err(Error::Validation(format!(
                "wait timeout_seconds must be 1–{MAX_WAIT_SECONDS}"
            )));
        }
        Ok(())
    }
}

/// The `wait` tool definition served in catalog v7.
pub fn wait_tool_json() -> Value {
    json!({
        "name":"wait",
        "description":"Declare that you are idle on purpose, like finish but for a pause. Call it, then end your turn. Give a short `reason` (what you wait for) and, when you wait for a process of your own (a background command, a test run), its `pid`: Agent Run watches that process and wakes you with a short message when it exits, or when `timeout_seconds` passes. A pid outside your own process tree is refused. Without a pid you are woken only on timeout or by new input. The wait shows as `waiting` to the orchestrator and suppresses idle alarms; any new turn clears it. Only the root agent may call wait. It never finishes the run.",
        "annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},
        "inputSchema":{"type":"object","additionalProperties":false,"required":["reason"],"properties":{
            "reason":{"type":"string","minLength":1,"maxLength":MAX_WAIT_REASON,"description":"What you are waiting for, one short line."},
            "pid":{"type":"integer","minimum":2,"description":"Process id inside your own process tree to watch."},
            "timeout_seconds":{"type":"integer","minimum":1,"maximum":MAX_WAIT_SECONDS,"description":"Wake me after this many seconds even if the process still runs."}
        }}
    })
}

/// The v7 inventory: the explicit completion catalog plus `wait`.
pub fn wait_tools_json() -> Vec<Value> {
    let mut tools = super::finish_tools_json(false);
    tools.push(wait_tool_json());
    tools
}

/// Fingerprint the v7 inventory, excluding secrets.
pub fn wait_catalog_digest() -> String {
    crate::canonical::sha256_hex(&json!(wait_tools_json()), true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Validation accepts the documented shapes and refuses the rest.
    #[test]
    fn wait_request_is_closed_and_bounded() {
        let ok =
            WaitRequest::decode(json!({"reason":"cargo check","pid":4242,"timeout_seconds":600}))
                .unwrap();
        assert_eq!(ok.pid, Some(4242));
        assert!(WaitRequest::decode(json!({"reason":"x"})).is_ok());
        for bad in [
            json!({}),
            json!({"reason":""}),
            json!({"reason":"a\nb"}),
            json!({"reason":"x","pid":1}),
            json!({"reason":"x","pid":null}),
            json!({"reason":"x","timeout_seconds":0}),
            json!({"reason":"x","timeout_seconds":MAX_WAIT_SECONDS + 1}),
            json!({"reason":"x","extra":true}),
            json!({"reason":"y".repeat(MAX_WAIT_REASON + 1)}),
        ] {
            assert!(WaitRequest::decode(bad.clone()).is_err(), "{bad}");
        }
    }

    /// v7 is the explicit catalog plus wait and registers only at its version.
    #[test]
    fn wait_catalog_extends_finish_catalog() {
        let names: Vec<_> = wait_tools_json()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(names.last().map(String::as_str), Some("wait"));
        assert!(names.contains(&"finish".to_owned()));
        let digest = wait_catalog_digest();
        assert!(super::super::known_worker_catalog(
            WAIT_CATALOG_VERSION,
            &digest
        ));
        assert!(!super::super::known_worker_catalog(
            super::super::FINISH_CATALOG_VERSION,
            &digest
        ));
    }
}
