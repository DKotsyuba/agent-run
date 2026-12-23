//! Opt-in Bridge Pull v1 answers for root Codex and Claude sessions.
//!
//! Bridge alone delivers the returned items; Run only answers. A request grants
//! no authority: the actor is checked against the configured transport and the
//! projected native session, never used to widen access. Only `session_id`,
//! `turn_id`, `hook_event_name`, `tool_name` and `tool_response` are read.
//! Context is computed read-only and deduplicated with the producer cookie;
//! binding reuses the existing hook parsers and writes, and `shadow` performs
//! no write at all.

use crate::{
    Error, Result,
    domain::{AgentId, OrchestratorRef},
    hooks::{bind, context},
};
use bridge_sdk::bridge_protocol::NativeAddress;
use bridge_sdk::pull::{
    PullAnswer, PullCookie, PullCookieUpdate, PullItem, PullMode, PullRequestV1,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// The Pull v1 protocol surface, for frontends without a direct SDK dependency.
pub use bridge_sdk::pull as protocol;

/// Item kind of the active-agent context and unrated reminder.
pub const CONTEXT_KIND: &str = "run.context";
/// Item kind of successful binding confirmations.
pub const BIND_KIND: &str = "run.bind";
/// Item kind of loud binding failures.
pub const BIND_ERROR_KIND: &str = "run.bind_error";
/// Item kind of a recorded restart wait.
pub const RESTART_KIND: &str = "run.restart";
/// Prefix and version of the context cookie.
const COOKIE_PREFIX: &str = "run.context.v1";

/// Broker-side pull selection carried by `_hook_context` and `_hook_bind`.
///
/// Absent on legacy hook calls; a broker without this field rejects it, so a
/// pull never falls back to a legacy mutating route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullParams {
    /// `deliver` may bind or record; `shadow` must not write.
    pub mode: PullMode,
    /// Executions an earlier delivered cookie already reminded (context only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reminded: Vec<AgentId>,
}

impl PullParams {
    /// Whether this pull must stay free of side effects.
    pub fn shadow(&self) -> bool {
        self.mode == PullMode::Shadow
    }
}

/// The Run operation selected by one admitted request.
#[derive(Debug, Clone, PartialEq)]
pub enum Admitted {
    /// UserPromptSubmit: read-only context for the host session.
    Context(OrchestratorRef),
    /// PostToolUse of a Run admission tool: a raw hook payload holding only
    /// the projected selectors, for the existing bind and restart parsers.
    Bind(Value),
}

/// Binding confirmations and loud failures of one PostToolUse pull.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindOutcome {
    /// One confirmation per bound execution.
    pub messages: Vec<String>,
    /// Secret-safe loud failures; the agents may still be running.
    pub failures: Vec<String>,
}

/// A broker-bound PostToolUse projection.
#[derive(Debug, Clone, PartialEq)]
pub struct Projected {
    /// Selector-only payload accepted by the existing `_hook_bind` parsers.
    pub payload: Value,
    /// Whether the payload is a blocked-start restart receipt.
    pub restart: bool,
}

/// Checks the request against the configured transport and selects work.
///
/// Returns the immediate answer for a refused or inapplicable request: wrong
/// harness or invalid native fields are `unavailable`; a non-root actor,
/// another event or a non-Run tool is `empty`. `transport` must be
/// `codex_queue` or `claude_uds`.
pub fn admit(
    request: &PullRequestV1,
    transport: &str,
) -> std::result::Result<Admitted, PullAnswer> {
    let harness = match transport {
        "codex_queue" => "codex",
        "claude_uds" => "claude-code",
        _ => return Err(PullAnswer::unavailable("unsupported_transport")),
    };
    if request.actor.harness != harness {
        return Err(PullAnswer::unavailable("harness_mismatch"));
    }
    if request.actor.role != "root" {
        return Err(PullAnswer::empty("not_root"));
    }
    let event = request.event.name.as_str();
    if !matches!(event, "UserPromptSubmit" | "PostToolUse") {
        return Err(PullAnswer::empty("unsupported_event"));
    }
    let native = &request.native;
    let invalid = || PullAnswer::unavailable("invalid_native");
    if native
        .get("hook_event_name")
        .is_some_and(|name| name.as_str() != Some(event))
    {
        return Err(invalid());
    }
    let session = native
        .get("session_id")
        .and_then(Value::as_str)
        .filter(|session| !session.trim().is_empty())
        .ok_or_else(invalid)?;
    let address = NativeAddress::parse(&request.actor.address).map_err(|_| invalid())?;
    if address.session != session {
        return Err(PullAnswer::unavailable("session_mismatch"));
    }
    let mut payload = Map::new();
    payload.insert("hook_event_name".into(), json!(event));
    payload.insert("session_id".into(), json!(session));
    if let Some(turn) = native.get("turn_id") {
        if !turn.is_string() {
            return Err(invalid());
        }
        payload.insert("turn_id".into(), turn.clone());
    }
    if event == "UserPromptSubmit" {
        return bind::normalize(&Value::Object(payload), false, transport)
            .map(|normalized| Admitted::Context(normalized.reference))
            .map_err(|_| invalid());
    }
    let tool = native
        .get("tool_name")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    if !run_tool(tool) {
        return Err(PullAnswer::empty("not_applicable"));
    }
    let response = native.get("tool_response").ok_or_else(invalid)?;
    payload.insert("tool_name".into(), json!(tool));
    payload.insert("tool_response".into(), response.clone());
    Ok(Admitted::Bind(Value::Object(payload)))
}

/// Matches `^mcp__agent[-_]run__(start|resume|start_batch)$`, the documented
/// PostToolUse matcher of the legacy bind hook.
fn run_tool(name: &str) -> bool {
    ["mcp__agent-run__", "mcp__agent_run__"]
        .iter()
        .filter_map(|prefix| name.strip_prefix(prefix))
        .any(|tool| matches!(tool, "start" | "resume" | "start_batch"))
}

/// Reduces an admitted PostToolUse payload to the selectors the broker needs,
/// in legacy precedence: restart receipt, batch selectors, then one normalized
/// binding. Single-binding parse failures are loud like the standalone hook.
pub fn project_bind(payload: &Value, transport: &str) -> Result<Projected> {
    if let Some((restart_id, reference)) = bind::restart_waiter(payload, transport)? {
        let mut safe = json!({
            "hook_event_name":"PostToolUse", "session_id":reference.external_session_id,
            "tool_response":{"accepted":false,"agent_run_restart_id":restart_id},
        });
        if let Some(turn) = reference.external_turn_id {
            safe["turn_id"] = json!(turn);
        }
        return Ok(Projected {
            payload: safe,
            restart: true,
        });
    }
    if let Some(safe) = bind::batch_hook_payload(payload, transport)? {
        return Ok(Projected {
            payload: safe,
            restart: false,
        });
    }
    let hint = payload["tool_response"]["agent_id"]
        .as_str()
        .unwrap_or("None");
    let normalized =
        bind::normalize(payload, true, transport).map_err(|error| bind::loud(hint, &error))?;
    let mut safe = json!({
        "transport": normalized.reference.transport,
        "external_session_id": normalized.reference.external_session_id,
    });
    if let Some(turn) = normalized.reference.external_turn_id {
        safe["external_turn_id"] = json!(turn);
    }
    if let Some(agent) = normalized.agent_id {
        safe["agent_id"] = json!(agent);
    }
    if let Some(sequence) = normalized.sequence {
        safe["sequence"] = json!(sequence);
    }
    Ok(Projected {
        payload: safe,
        restart: false,
    })
}

/// Binds (or with `shadow` only resolves) the batch or single execution of a
/// non-restart PostToolUse payload. Per-execution failures, including the
/// single binding's, become loud failures; batch projection errors propagate.
pub async fn bind_outcome(
    home: &std::path::Path,
    payload: &Value,
    transport: &str,
    service: Option<&crate::service::Service>,
    shadow: bool,
) -> Result<(Vec<bind::BindResult>, Vec<String>)> {
    if let Some(batch) =
        bind::run_batch_hook_mode(home, payload, transport, service, shadow).await?
    {
        return Ok((batch.bound, batch.failures));
    }
    Ok(
        match bind::run_hook_with_service(home, payload, transport, None, service, shadow).await {
            Ok(bound) => (vec![bound], vec![]),
            Err(error) => (vec![], vec![error.public().message]),
        },
    )
}

/// Parsed context cookie:
/// `run.context.v1:<session digest>:<context_gen>:<active key|->:<ids>`.
///
/// The cookie is bound to the authorized host session, so state Bridge
/// stores for one session never suppresses another session's context.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ContextCookie {
    /// Bridge context generation in which the cookie was produced.
    generation: u64,
    /// Key of the last delivered active block, if any.
    active: Option<String>,
    /// Valid execution ids already named by a delivered reminder.
    reminded: BTreeSet<String>,
}

/// First 16 hex digits of the SHA-256 of the canonical session reference.
fn session_digest(reference: &OrchestratorRef) -> String {
    let identity = format!("{}\0{}", reference.transport, reference.external_session_id);
    agent_run_platform::fs::sha256(identity.as_bytes())[..16].to_owned()
}

impl ContextCookie {
    /// Parses a stored cookie of `session`; anything unrecognized or bound to
    /// another session counts as no cookie, so the active block is delivered
    /// again and a still-eligible reminder may repeat once.
    fn parse(cookie: &str, session: &str) -> Option<Self> {
        let mut parts = cookie.splitn(5, ':');
        if parts.next()? != COOKIE_PREFIX || parts.next()? != session {
            return None;
        }
        let generation = parts.next()?.parse().ok()?;
        let active = match parts.next()? {
            "-" => None,
            key if key.len() == 32 && key.bytes().all(|byte| byte.is_ascii_hexdigit()) => {
                Some(key.to_owned())
            }
            _ => return None,
        };
        let ids = parts.next()?;
        let reminded = if ids.is_empty() {
            BTreeSet::new()
        } else {
            ids.split(',')
                .map(|id| id.parse::<AgentId>().ok().map(|id| id.as_str().to_owned()))
                .collect::<Option<BTreeSet<String>>>()?
        };
        (reminded.len() <= context::MAX_PULL_REMINDED).then_some(Self {
            generation,
            active,
            reminded,
        })
    }

    /// Encodes the cookie for `session`; absent when it would carry no state.
    fn encode(&self, session: &str) -> Option<String> {
        if self.active.is_none() && self.reminded.is_empty() {
            return None;
        }
        Some(format!(
            "{COOKIE_PREFIX}:{session}:{}:{}:{}",
            self.generation,
            self.active.as_deref().unwrap_or("-"),
            self.reminded
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(",")
        ))
    }
}

/// The stored cookie of a request, if it is a valid context cookie of
/// `reference`.
fn stored(request: &PullRequestV1, reference: &OrchestratorRef) -> Option<ContextCookie> {
    request
        .last_delivered
        .as_ref()
        .and_then(|last| last.cookie.as_ref())
        .and_then(|cookie| ContextCookie::parse(cookie.as_str(), &session_digest(reference)))
}

/// Executions an earlier delivered reminder of this session already named.
pub fn reminded(request: &PullRequestV1, reference: &OrchestratorRef) -> BTreeSet<String> {
    stored(request, reference)
        .map(|cookie| cookie.reminded)
        .unwrap_or_default()
}

/// The [`reminded`] set as broker parameters.
pub fn reminded_ids(request: &PullRequestV1, reference: &OrchestratorRef) -> Vec<AgentId> {
    reminded(request, reference)
        .iter()
        .filter_map(|id| id.parse().ok())
        .collect()
}

/// Builds the context answer for `reference` from a read-only
/// [`context::PullContext`] obtained with this request's [`reminded`] set.
///
/// The active block is re-sent unless the session's stored cookie names the
/// same key in the same context generation. A reminder names only executions
/// absent from the cookie, which then records them; a recorded id is
/// forgotten only when a complete read shows it is no longer eligible (rated,
/// resumed, replaced or outside the 48-hour window). Once
/// [`context::MAX_PULL_REMINDED`] ids are recorded, further reminders are
/// withheld instead of evicting ids, so no execution is named twice per
/// stored cookie. Cookie updates keep an unchanged cookie, except that an
/// emitted reply always replaces a cookie Bridge reports outside the current
/// context (`same_context` false), so Bridge re-acknowledges the new epoch. A read failure is logged and answered `unavailable`; text
/// above the request's `max_bytes` is `unavailable` rather than truncated.
pub fn context_answer(
    request: &PullRequestV1,
    reference: &OrchestratorRef,
    read: Result<context::PullContext>,
) -> PullAnswer {
    let read = match read {
        Ok(read) => read,
        Err(error) => {
            context::log_failure(&error, None);
            return PullAnswer::unavailable("context_unavailable");
        }
    };
    let session = session_digest(reference);
    let previous = stored(request, reference);
    let generation = request.actor.context_gen;
    let same = request
        .last_delivered
        .as_ref()
        .is_some_and(|last| last.same_context)
        && previous
            .as_ref()
            .is_some_and(|cookie| cookie.generation == generation);
    let mut text = String::new();
    if let Some(active) = &read.active
        && !(same
            && previous
                .as_ref()
                .and_then(|cookie| cookie.active.as_deref())
                == Some(active.key.as_str()))
    {
        text.push_str(&active.text);
    }
    let eligible: BTreeSet<_> = read.unrated.iter().map(AgentId::as_str).collect();
    let mut reminded: BTreeSet<String> = previous
        .as_ref()
        .map(|cookie| {
            cookie
                .reminded
                .iter()
                .filter(|id| !read.unrated_complete || eligible.contains(id.as_str()))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    if let Some(reminder) = &read.reminder
        && reminded.len() + reminder.named.len() <= context::MAX_PULL_REMINDED
    {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&reminder.text);
        reminded.extend(reminder.named.iter().map(|id| id.as_str().to_owned()));
    }
    let next = ContextCookie {
        generation,
        active: read.active.as_ref().map(|active| active.key.clone()),
        reminded,
    }
    .encode(&session);
    let old = request
        .last_delivered
        .as_ref()
        .and_then(|last| last.cookie.as_ref())
        .map(PullCookie::as_str);
    // An emitted reply re-acknowledges its cookie whenever Bridge reports the
    // stored one outside the current context, even with identical bytes;
    // keeping it would leave the epoch stale and re-send the block forever.
    let acknowledged = request
        .last_delivered
        .as_ref()
        .is_some_and(|last| last.same_context);
    let cookie = match (old, next) {
        (old, Some(next)) if old == Some(next.as_str()) && (text.is_empty() || acknowledged) => {
            PullCookieUpdate::Keep
        }
        (_, Some(next)) => match PullCookie::new(next) {
            Ok(cookie) => PullCookieUpdate::Replace(cookie),
            Err(_) => return PullAnswer::unavailable("invalid_cookie"),
        },
        (Some(_), None) => PullCookieUpdate::Clear,
        (None, None) => PullCookieUpdate::Keep,
    };
    if text.is_empty() {
        let code = if read.active.is_some() {
            "unchanged"
        } else {
            "no_context"
        };
        return PullAnswer::empty(code).with_cookie(cookie);
    }
    if text.len() > request.max_bytes as usize {
        return PullAnswer::unavailable("too_large");
    }
    match PullItem::new(CONTEXT_KIND, text) {
        Ok(item) => PullAnswer::ok(vec![item], "ok").with_cookie(cookie),
        Err(_) => PullAnswer::unavailable("invalid_item"),
    }
}

/// `lines` LF-joined within `room` bytes: all of them, or as many whole leading
/// lines as fit followed by a count of the others. `None` when not even the
/// count fits.
fn fit(lines: &[String], room: usize, what: &str) -> Option<String> {
    let all = lines.join("\n");
    if all.len() <= room {
        return Some(all);
    }
    (0..lines.len()).rev().find_map(|kept| {
        let note = format!(
            "agent-run: {} more {what} not shown here; check list_agents.",
            lines.len() - kept
        );
        let mut text = lines[..kept].join("\n");
        if kept > 0 {
            text.push('\n');
        }
        text.push_str(&note);
        (text.len() <= room).then_some(text)
    })
}

/// Builds the binding answer; the stored context cookie is always kept.
///
/// Confirmations and failures become one LF-joined item each. A failure to
/// reach the binding path is itself reported loudly, never as a confirmation.
/// Above the request's `max_bytes`, whole lines are left out and counted, the
/// confirmations before the failures, so that a large batch is never silent;
/// `unavailable` only when not even the counts fit.
pub fn bind_answer(request: &PullRequestV1, outcome: Result<BindOutcome>) -> PullAnswer {
    let outcome = outcome.unwrap_or_else(|error| BindOutcome {
        messages: vec![],
        failures: vec![loud_failure(&error)],
    });
    if outcome.messages.is_empty() && outcome.failures.is_empty() {
        return PullAnswer::empty("no_binding");
    }
    let max = request.max_bytes as usize;
    // A failure is the only notice of a lost completion: it gets the room
    // first, less what the confirmations need to stay mentioned at all.
    let reserve = fit(&outcome.messages, max, "confirmation(s)").map_or(0, |all| all.len().min(96));
    let (mut failed, mut confirmed) = (None, None);
    if !outcome.failures.is_empty() {
        let room = max.saturating_sub(reserve);
        let Some(text) = fit(&outcome.failures, room, "binding failure(s)") else {
            return PullAnswer::unavailable("too_large");
        };
        failed = Some(text);
    }
    if !outcome.messages.is_empty() {
        let room = max - failed.as_ref().map_or(0, String::len);
        let Some(text) = fit(&outcome.messages, room, "confirmation(s)") else {
            return PullAnswer::unavailable("too_large");
        };
        confirmed = Some(text);
    }
    let mut items = Vec::new();
    for (kind, text) in [(BIND_KIND, confirmed), (BIND_ERROR_KIND, failed)] {
        let Some(text) = text else {
            continue;
        };
        match PullItem::new(kind, text) {
            Ok(item) => items.push(item),
            Err(_) => return PullAnswer::unavailable("invalid_item"),
        }
    }
    let code = if outcome.failures.is_empty() {
        "bound"
    } else {
        "bind_failed"
    };
    PullAnswer::ok(items, code)
        .with_counter("bound", outcome.messages.len() as u64)
        .with_counter("errors", outcome.failures.len() as u64)
}

/// Builds the restart answer: the existing confirmation once the wait is
/// recorded (or would be, in shadow); otherwise one binding-error item, since
/// the session must not wait for a restart notice that will never come.
pub fn restart_answer(recorded: Result<()>) -> PullAnswer {
    match recorded.map(|()| PullItem::new(RESTART_KIND, bind::RESTART_RECORDED)) {
        Ok(Ok(item)) => PullAnswer::ok(vec![item], "restart_recorded"),
        Ok(Err(_)) => PullAnswer::unavailable("invalid_item"),
        Err(error) => {
            bind::log_failure(&error);
            let text = format!(
                "agent-run: restart wait is NOT recorded: {}. No restart notice will arrive; retry the start later.",
                error.public().message
            );
            match PullItem::new(BIND_ERROR_KIND, text) {
                Ok(item) => PullAnswer::ok(vec![item], "restart_failed"),
                Err(_) => PullAnswer::unavailable("invalid_item"),
            }
        }
    }
}

/// Keeps an already loud binding failure, or makes another error loud.
fn loud_failure(error: &Error) -> String {
    let message = error.public().message;
    if message.starts_with("agent-run: ") {
        message
    } else {
        bind::loud("this tool call", &message).to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bridge_sdk::pull::{PullStatus, decode_pull_request};

    const ID_A: &str = "ag-20261221-120000-aaaaaaaaaa";
    const ID_B: &str = "ag-20261221-130000-bbbbbbbbbb";
    const KEY: &str = "0123456789abcdef0123456789abcdef";

    /// Builds a synthetic request; `native` and `last` are raw JSON.
    fn request(event: &str, role: &str, native: Value, last: Option<Value>) -> PullRequestV1 {
        let mut frame = json!({
            "protocol":"bridge.pull.v1","request_id":"r-1","mode":"deliver",
            "deadline_ms":2500,"max_bytes":16384,"event":{"name":event},
            "actor":{"address":"local/codex/store-a/chat-1","harness":"codex","role":role,"context_gen":3},
            "native":native,
        });
        if let Some(last) = last {
            frame["last_delivered"] = last;
        }
        decode_pull_request(&serde_json::to_vec(&frame).unwrap()).unwrap()
    }

    /// One named unrated reminder for `id`.
    fn reminder(id: &str) -> context::PullReminder {
        context::PullReminder {
            text: format!("Unrated: {id} (fixture, B) — agent-run rate <id> accept|reject"),
            named: vec![id.parse().unwrap()],
        }
    }

    /// A read-only view with optional active block and reminder.
    fn view(
        active: bool,
        reminder: Option<context::PullReminder>,
        unrated: &[&str],
    ) -> context::PullContext {
        context::PullContext {
            active: active.then(|| context::PullComponent {
                text: "Active agents (1): x".into(),
                key: KEY.into(),
            }),
            reminder,
            unrated: unrated.iter().map(|id| id.parse().unwrap()).collect(),
            unrated_complete: true,
        }
    }

    /// The host session every synthetic request is authorized for.
    fn chat() -> OrchestratorRef {
        OrchestratorRef {
            transport: "codex_queue".into(),
            external_session_id: "chat-1".into(),
            external_turn_id: None,
        }
    }

    /// A synthetic execution id with a distinct numeric suffix.
    fn id(n: usize) -> String {
        format!("ag-20261221-120000-{n:010}")
    }

    #[test]
    fn admission_checks_harness_role_event_session_and_tool() {
        let prompt =
            json!({"session_id":"chat-1","hook_event_name":"UserPromptSubmit","turn_id":"t-1"});
        let request_ok = request("UserPromptSubmit", "root", prompt.clone(), None);
        assert_eq!(
            admit(&request_ok, "codex_queue"),
            Ok(Admitted::Context(OrchestratorRef {
                transport: "codex_queue".into(),
                external_session_id: "chat-1".into(),
                external_turn_id: Some("t-1".into()),
            }))
        );
        let code = |request: &PullRequestV1, transport: &str| match admit(request, transport) {
            Err(answer) => (answer.status, answer.code),
            Ok(_) => panic!("admitted"),
        };
        assert_eq!(
            code(&request_ok, "claude_uds"),
            (PullStatus::Unavailable, "harness_mismatch".into())
        );
        assert_eq!(
            code(
                &request("UserPromptSubmit", "worker", prompt.clone(), None),
                "codex_queue"
            ),
            (PullStatus::Empty, "not_root".into())
        );
        assert_eq!(
            code(
                &request("SessionStart", "root", prompt, None),
                "codex_queue"
            ),
            (PullStatus::Empty, "unsupported_event".into())
        );
        assert_eq!(
            code(
                &request(
                    "UserPromptSubmit",
                    "root",
                    json!({"session_id":"chat-2"}),
                    None
                ),
                "codex_queue"
            ),
            (PullStatus::Unavailable, "session_mismatch".into())
        );
        assert_eq!(
            code(
                &request(
                    "UserPromptSubmit",
                    "root",
                    json!({"session_id":"chat-1","turn_id":7}),
                    None
                ),
                "codex_queue"
            ),
            (PullStatus::Unavailable, "invalid_native".into())
        );
        assert_eq!(
            code(
                &request(
                    "PostToolUse",
                    "root",
                    json!({"session_id":"chat-1","hook_event_name":"UserPromptSubmit"}),
                    None
                ),
                "codex_queue"
            ),
            (PullStatus::Unavailable, "invalid_native".into())
        );
        let other = json!({"session_id":"chat-1","tool_name":"Bash","tool_response":{}});
        assert_eq!(
            code(&request("PostToolUse", "root", other, None), "codex_queue"),
            (PullStatus::Empty, "not_applicable".into())
        );
    }

    #[test]
    fn bind_admission_keeps_only_projected_selectors() {
        let native = json!({
            "session_id":"chat-1","turn_id":"t-1","tool_name":"mcp__agent_run__start",
            "tool_response":{"agent_id":ID_A,"sequence":1},"cwd":"/private",
        });
        let Ok(Admitted::Bind(payload)) =
            admit(&request("PostToolUse", "root", native, None), "codex_queue")
        else {
            panic!("bind");
        };
        assert_eq!(
            payload,
            json!({"hook_event_name":"PostToolUse","session_id":"chat-1","turn_id":"t-1",
                "tool_name":"mcp__agent_run__start","tool_response":{"agent_id":ID_A,"sequence":1}})
        );
        let projected = project_bind(&payload, "codex_queue").unwrap();
        assert!(!projected.restart);
        assert_eq!(
            projected.payload,
            json!({"transport":"codex_queue","external_session_id":"chat-1",
                "external_turn_id":"t-1","agent_id":ID_A,"sequence":1})
        );
        let restart = json!({"hook_event_name":"PostToolUse","session_id":"chat-1","turn_id":"t-1",
            "tool_name":"mcp__agent-run__start",
            "tool_response":{"content":[{"type":"text","text":"{\"accepted\":false,\"agent_run_restart_id\":7,\"task\":\"secret\"}"}]}});
        let projected = project_bind(&restart, "codex_queue").unwrap();
        assert!(projected.restart);
        assert_eq!(
            projected.payload,
            json!({"hook_event_name":"PostToolUse","session_id":"chat-1","turn_id":"t-1",
                "tool_response":{"accepted":false,"agent_run_restart_id":7}})
        );
        let batch = json!({"hook_event_name":"PostToolUse","session_id":"chat-1",
            "tool_name":"mcp__agent-run__start_batch",
            "tool_response":{"jobs":[{"agent_id":ID_A,"sequence":2,"task":"secret"}]}});
        let projected = project_bind(&batch, "codex_queue").unwrap();
        assert_eq!(
            projected.payload["tool_response"],
            json!({"jobs":[{"agent_id":ID_A,"sequence":2}]})
        );
        let missing = json!({"hook_event_name":"PostToolUse","session_id":"chat-1",
            "tool_name":"mcp__agent-run__start","tool_response":{}});
        let error = project_bind(&missing, "codex_queue").unwrap_err();
        assert!(
            error
                .public()
                .message
                .starts_with("agent-run: chat notification is NOT confirmed")
        );
    }

    #[test]
    fn context_dedups_per_generation_and_reminds_each_execution_once() {
        let chat = chat();
        let session = session_digest(&chat);
        let native = json!({"session_id":"chat-1"});
        let last = |cookie: &str, same: bool| Some(json!({"cookie":cookie,"same_context":same}));
        let first = request("UserPromptSubmit", "root", native.clone(), None);
        let answer = context_answer(&first, &chat, Ok(view(true, Some(reminder(ID_A)), &[ID_A])));
        assert_eq!(answer.status, PullStatus::Ok);
        assert_eq!(
            answer.items[0].text.as_str(),
            format!(
                "Active agents (1): x\nUnrated: {ID_A} (fixture, B) — agent-run rate <id> accept|reject"
            )
        );
        let cookie = match &answer.cookie {
            PullCookieUpdate::Replace(cookie) => cookie.as_str().to_owned(),
            other => panic!("{other:?}"),
        };
        assert_eq!(cookie, format!("run.context.v1:{session}:3:{KEY}:{ID_A}"));
        let same = request(
            "UserPromptSubmit",
            "root",
            native.clone(),
            last(&cookie, true),
        );
        assert_eq!(reminded(&same, &chat), [ID_A.to_owned()].into());
        assert_eq!(
            reminded_ids(&same, &chat),
            vec![ID_A.parse::<AgentId>().unwrap()]
        );
        // Same generation, same key, reminder excluded by the read: unchanged.
        let answer = context_answer(&same, &chat, Ok(view(true, None, &[ID_A])));
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Empty, "unchanged")
        );
        assert_eq!(answer.cookie, PullCookieUpdate::Keep);
        // A replaced context re-sends the active block but never the reminder.
        let compacted = request(
            "UserPromptSubmit",
            "root",
            native.clone(),
            last(&cookie, false),
        );
        let answer = context_answer(&compacted, &chat, Ok(view(true, None, &[ID_A])));
        assert_eq!(answer.items[0].text.as_str(), "Active agents (1): x");
        // A newly eligible execution is reminded; a rated one leaves the cookie.
        let answer = context_answer(&same, &chat, Ok(view(true, Some(reminder(ID_B)), &[ID_B])));
        assert_eq!(answer.items[0].text.as_str(), reminder(ID_B).text);
        assert_eq!(
            answer.cookie,
            PullCookieUpdate::Replace(
                PullCookie::new(format!("run.context.v1:{session}:3:{KEY}:{ID_B}")).unwrap()
            )
        );
        // An incomplete read never forgets a named execution.
        let mut partial = view(true, None, &[]);
        partial.unrated_complete = false;
        let answer = context_answer(&same, &chat, Ok(partial));
        assert_eq!(
            (answer.status, answer.cookie),
            (PullStatus::Empty, PullCookieUpdate::Keep)
        );
        // Nothing left to show or remember clears the stored cookie.
        let answer = context_answer(&same, &chat, Ok(view(false, None, &[])));
        assert_eq!(
            (answer.status, answer.cookie),
            (PullStatus::Empty, PullCookieUpdate::Clear)
        );
        // Foreign cookies and another session's cookie are ignored, not trusted.
        for foreign in [
            "other".to_owned(),
            cookie.replacen(&session, "0000000000000000", 1),
        ] {
            let foreign = request(
                "UserPromptSubmit",
                "root",
                native.clone(),
                last(&foreign, true),
            );
            assert!(reminded(&foreign, &chat).is_empty());
            let answer = context_answer(&foreign, &chat, Ok(view(true, None, &[])));
            assert_eq!(answer.status, PullStatus::Ok);
        }
        let other = OrchestratorRef {
            external_session_id: "chat-2".into(),
            ..chat
        };
        assert!(reminded(&same, &other).is_empty());
    }

    /// Regression: a stored cookie with the current generation number but
    /// `same_context` false re-sends the active block and re-acknowledges the
    /// identical cookie, after which the acknowledged cookie stays unchanged.
    #[test]
    fn stale_epoch_with_identical_cookie_is_reacknowledged_once() {
        let chat = chat();
        let session = session_digest(&chat);
        let native = json!({"session_id":"chat-1"});
        let cookie = format!("run.context.v1:{session}:3:{KEY}:");
        let last = |same: bool| Some(json!({"cookie":cookie,"same_context":same}));
        let stale = request("UserPromptSubmit", "root", native.clone(), last(false));
        let answer = context_answer(&stale, &chat, Ok(view(true, None, &[])));
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Ok, "ok")
        );
        assert_eq!(answer.items[0].text.as_str(), "Active agents (1): x");
        assert_eq!(
            answer.cookie,
            PullCookieUpdate::Replace(PullCookie::new(cookie.clone()).unwrap())
        );
        let acknowledged = request("UserPromptSubmit", "root", native.clone(), last(true));
        let answer = context_answer(&acknowledged, &chat, Ok(view(true, None, &[])));
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Empty, "unchanged")
        );
        assert_eq!(answer.cookie, PullCookieUpdate::Keep);
        // Suppressed, failed and budget-dropped stale replies still keep it.
        let answer = context_answer(&stale, &chat, Ok(view(false, None, &[ID_A])));
        assert_eq!(answer.status, PullStatus::Empty);
        let answer = context_answer(&stale, &chat, Err(Error::Runtime("synthetic".into())));
        assert_eq!(
            (answer.status, answer.cookie),
            (PullStatus::Unavailable, PullCookieUpdate::Keep)
        );
        let mut small = stale.clone();
        small.max_bytes = 4;
        let answer = context_answer(&small, &chat, Ok(view(true, None, &[])));
        assert_eq!(
            (answer.status, answer.cookie),
            (PullStatus::Unavailable, PullCookieUpdate::Keep)
        );
        // A stale epoch whose identical cookie only names reminded ids: the
        // reminder is not repeated and nothing is emitted, so it is kept.
        let reminded = format!("run.context.v1:{session}:3:-:{ID_A}");
        let stale = request(
            "UserPromptSubmit",
            "root",
            native,
            Some(json!({"cookie":reminded,"same_context":false})),
        );
        let answer = context_answer(&stale, &chat, Ok(view(false, None, &[ID_A])));
        assert_eq!(
            (answer.status, answer.cookie),
            (PullStatus::Empty, PullCookieUpdate::Keep)
        );
    }

    /// A long unrated list fills the bounded cookie once; later reminders are
    /// withheld instead of evicting ids, so nothing is named a second time.
    #[test]
    fn full_reminder_cookie_never_cycles() {
        let chat = chat();
        let native = json!({"session_id":"chat-1"});
        let all: Vec<String> = (0..40).map(id).collect();
        let all_refs: Vec<&str> = all.iter().map(String::as_str).collect();
        let mut cookie: Option<String> = None;
        let mut named = Vec::new();
        for _ in 0..30 {
            let last = cookie
                .as_ref()
                .map(|cookie| json!({"cookie":cookie,"same_context":true}));
            let request = request("UserPromptSubmit", "root", native.clone(), last);
            let excluded = reminded(&request, &chat);
            // The store read names the oldest three executions not excluded.
            let fresh: Vec<&str> = all_refs
                .iter()
                .copied()
                .filter(|id| !excluded.contains(*id))
                .take(3)
                .collect();
            let line = context::PullReminder {
                text: format!("Unrated: {}", fresh.join(", ")),
                named: fresh.iter().map(|id| id.parse().unwrap()).collect(),
            };
            let answer = context_answer(&request, &chat, Ok(view(false, Some(line), &all_refs)));
            if answer.status == PullStatus::Ok {
                named.extend(fresh.iter().map(|id| id.to_string()));
            }
            match answer.cookie {
                PullCookieUpdate::Replace(next) => cookie = Some(next.as_str().to_owned()),
                PullCookieUpdate::Keep => {}
                PullCookieUpdate::Clear => cookie = None,
            }
        }
        let unique: BTreeSet<_> = named.iter().collect();
        assert_eq!(unique.len(), named.len(), "no execution is reminded twice");
        assert_eq!(named.len(), 30, "ten full lines fit the 32-id bound");
        assert_eq!(named, all[..30]);
    }

    #[test]
    fn context_failures_and_oversize_are_unavailable_and_keep_the_cookie() {
        let chat = chat();
        let request = request(
            "UserPromptSubmit",
            "root",
            json!({"session_id":"chat-1"}),
            None,
        );
        let answer = context_answer(&request, &chat, Err(Error::Runtime("synthetic".into())));
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Unavailable, "context_unavailable")
        );
        assert_eq!(answer.cookie, PullCookieUpdate::Keep);
        let mut small = request.clone();
        small.max_bytes = 4;
        let answer = context_answer(&small, &chat, Ok(view(true, None, &[])));
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Unavailable, "too_large")
        );
    }

    #[test]
    fn bind_and_restart_answers_keep_the_cookie() {
        let request = request("PostToolUse", "root", json!({"session_id":"chat-1"}), None);
        let answer = bind_answer(
            &request,
            Ok(BindOutcome {
                messages: vec!["agent-run: agent a is bound".into()],
                failures: vec!["agent-run: chat notification is NOT confirmed for b".into()],
            }),
        );
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Ok, "bind_failed")
        );
        assert_eq!(answer.items.len(), 2);
        assert_eq!(answer.items[1].kind, BIND_ERROR_KIND);
        assert_eq!(answer.counters["bound"], 1);
        assert_eq!(answer.cookie, PullCookieUpdate::Keep);
        let answer = bind_answer(&request, Err(Error::BrokerUnavailable));
        assert!(answer.items[0].text.as_str().contains("NOT confirmed"));
        assert_eq!(
            bind_answer(&request, Ok(BindOutcome::default())).status,
            PullStatus::Empty
        );
        let answer = restart_answer(Ok(()));
        assert_eq!(answer.items[0].text.as_str(), bind::RESTART_RECORDED);
        let answer = restart_answer(Err(Error::BrokerUnavailable));
        assert_eq!(answer.code, "restart_failed");
        assert_eq!(answer.items[0].kind, BIND_ERROR_KIND);
        assert!(answer.items[0].text.as_str().contains("NOT recorded"));
        assert_eq!(answer.cookie, PullCookieUpdate::Keep);
    }

    /// A batch whose lines exceed the producer's byte limit still answers:
    /// whole lines, a count of the rest, and every kind present.
    #[test]
    fn oversized_binding_answers_count_what_they_leave_out() {
        let mut request = request("PostToolUse", "root", json!({"session_id":"chat-1"}), None);
        request.max_bytes = 4096;
        let line = |what: &str, n: usize| format!("agent-run: {what} {n:02} {}", "x".repeat(200));
        let lines = |what, count| (0..count).map(|n| line(what, n)).collect::<Vec<_>>();
        for (bound, errors) in [(40, 0), (0, 20), (12, 20), (2, 30)] {
            let answer = bind_answer(
                &request,
                Ok(BindOutcome {
                    messages: lines("bound", bound),
                    failures: lines("failed", errors),
                }),
            );
            assert_eq!(answer.status, PullStatus::Ok, "{bound}/{errors}");
            assert_eq!(answer.counters["bound"], bound as u64);
            assert_eq!(answer.counters["errors"], errors as u64);
            let bytes: usize = answer.items.iter().map(|i| i.text.as_str().len()).sum();
            assert!(bytes <= 4096, "{bound}/{errors}: {bytes}");
            assert_eq!(
                answer.items.len(),
                usize::from(bound > 0) + usize::from(errors > 0)
            );
            for item in &answer.items {
                let (what, total) = if item.kind == BIND_KIND {
                    ("bound", bound)
                } else {
                    ("failed", errors)
                };
                let text = item.text.as_str();
                let whole = (0..total)
                    .filter(|n| text.lines().any(|shown| shown == line(what, *n)))
                    .count();
                if whole < total {
                    let note = format!("agent-run: {} more ", total - whole);
                    assert!(text.lines().last().unwrap().starts_with(&note), "{text}");
                }
                assert_eq!(text.lines().count(), whole + usize::from(whole < total));
            }
        }
        request.max_bytes = 8;
        let answer = bind_answer(
            &request,
            Ok(BindOutcome {
                messages: lines("bound", 1),
                failures: vec![],
            }),
        );
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Unavailable, "too_large")
        );
    }

    /// Reads one execution's bound orchestrator session, if any.
    fn session_of(home: &std::path::Path, id: &AgentId) -> Option<String> {
        agent_run_store::fixture::open(home)
            .unwrap()
            .conn
            .query_row(
                "SELECT orchestrator_session_id FROM agents WHERE id=?",
                [id.as_str()],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// Shadow resolves single and batch receipts without writing; deliver
    /// pulls and legacy hooks bind the same destination in either order and
    /// concurrently, and a conflicting session still fails loudly.
    #[tokio::test]
    async fn shadow_writes_nothing_and_pull_and_legacy_binds_converge() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        crate::fs::private_dir(&home).unwrap();
        let mock = toml::Value::String(home.join("mock").to_string_lossy().into_owned());
        std::fs::write(
            home.join("config.toml"),
            format!("schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary='/bin/true'\nhome={mock}\nmodels=['fixture']\nlimits_source='none'\n"),
        )
        .unwrap();
        let config = crate::config::Config::load(&home).unwrap();
        agent_run_store::fixture::initialize(&home).unwrap();
        let start: agent_run_domain::domain::StartRequest = serde_json::from_value(
            json!({"runtime":"mock","model":"fixture","profile":"review","task":"fixture task","workdir":home}),
        )
        .unwrap();
        let mut store = agent_run_store::fixture::open(&home).unwrap();
        let ids: Vec<AgentId> = (0..3)
            .map(|_| store.admit(&start, &config, &json!({}), None).unwrap().0)
            .collect();
        drop(store);
        let writer = crate::writer_test_harness::Harness::start(&home);
        let _socket = writer.serve_unix(&home);
        let single = |id: &AgentId, session: &str| {
            json!({"hook_event_name":"PostToolUse","session_id":session,
                "tool_name":"mcp__agent_run__start","tool_response":{"agent_id":id}})
        };
        let batch = json!({"hook_event_name":"PostToolUse","session_id":"chat-1",
            "tool_name":"mcp__agent_run__start_batch",
            "tool_response":{"jobs":[{"agent_id":ids[1],"sequence":1}]}});
        for payload in [single(&ids[0], "chat-1"), batch] {
            let (bound, failures) = bind_outcome(&home, &payload, "codex_queue", None, true)
                .await
                .unwrap();
            assert_eq!((bound.len(), failures.len()), (1, 0));
            assert!(bound[0].message().contains("is bound"));
        }
        assert!(
            ids.iter().all(|id| session_of(&home, id).is_none()),
            "shadow wrote"
        );
        // Pull first, then the legacy hook.
        let pull = bind_outcome(
            &home,
            &single(&ids[0], "chat-1"),
            "codex_queue",
            None,
            false,
        )
        .await
        .unwrap();
        let legacy = bind::run_hook(&home, &single(&ids[0], "chat-1"), "codex_queue", None)
            .await
            .unwrap();
        assert_eq!(pull.0[0].session_id, legacy.session_id);
        // The legacy hook first, then the pull.
        let legacy = bind::run_hook(&home, &single(&ids[1], "chat-1"), "codex_queue", None)
            .await
            .unwrap();
        let pull = bind_outcome(
            &home,
            &single(&ids[1], "chat-1"),
            "codex_queue",
            None,
            false,
        )
        .await
        .unwrap();
        assert_eq!(pull.0[0].session_id, legacy.session_id);
        // Both at once.
        let payload = single(&ids[2], "chat-1");
        let (pull, legacy) = tokio::join!(
            bind_outcome(&home, &payload, "codex_queue", None, false),
            bind::run_hook(&home, &payload, "codex_queue", None),
        );
        assert_eq!(pull.unwrap().0[0].session_id, legacy.unwrap().session_id);
        let sessions: BTreeSet<_> = ids
            .iter()
            .map(|id| session_of(&home, id).unwrap())
            .collect();
        assert_eq!(sessions.len(), 1, "one destination for the host session");
        // Bindings stay immutable: another session fails loudly, writes nothing.
        let (bound, failures) = bind_outcome(
            &home,
            &single(&ids[0], "chat-2"),
            "codex_queue",
            None,
            false,
        )
        .await
        .unwrap();
        assert!(bound.is_empty());
        assert!(failures[0].starts_with("agent-run: chat notification is NOT confirmed"));
        assert_eq!(sessions.into_iter().next(), session_of(&home, &ids[0]));
    }

    #[test]
    fn pull_params_reject_unknown_fields_and_default_reminders() {
        let params: PullParams = serde_json::from_value(json!({"mode":"shadow"})).unwrap();
        assert!(params.shadow() && params.reminded.is_empty());
        assert!(serde_json::from_value::<PullParams>(json!({"mode":"deliver","x":1})).is_err());
    }
}
