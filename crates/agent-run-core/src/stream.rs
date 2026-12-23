//! Claude-family launch planning and native stream completion. Input correlation
//! separates task results from context acknowledgements; the supervisor retains
//! process ownership, durable answer sealing and final cleanup authority.
use crate::commands;
use crate::{
    Result,
    config::{Adapter, Config, Runtime},
    domain::{AgentId, Outcome, Status},
    error::invalid,
    persist::Persist,
    profiles::Profile,
    state::Record,
    verify,
};
use agent_run_adapters::{
    EngineResult, LaunchPlan,
    io::{Event, Process},
    materialize::Snapshot,
    memory_brief::Trigger,
    redact::StreamingRedactor,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};

/// Flushes the unresolved suffix of one assistant message only after applying
/// its launch-secret policy across all streamed fragment boundaries.
async fn flush_assistant(
    store: &mut Persist,
    id: &AgentId,
    redactor: &mut StreamingRedactor,
    message_id: Option<&str>,
    parent: Option<&str>,
) -> Result<()> {
    let text = redactor.finish();
    if !text.is_empty() {
        store
            .journal_turn(
                id,
                "assistant",
                &text,
                None,
                message_id,
                None,
                native_turn(message_id),
                parent,
            )
            .await?;
    }
    Ok(())
}

/// The native model-response reference (`turn_ref`) of a Claude message
/// identity. Producer fallbacks minted for id-less boundaries identify no
/// native response and stay unknown.
fn native_turn(message_id: Option<&str>) -> Option<&str> {
    message_id.filter(|id| !id.starts_with("stream-message-"))
}

/// Resolves the adapter environment and builds one isolated stream-JSON launch plan.
///
/// The returned plan owns argv, CWD, input framing, and child-only
/// environment values for `record`; configuration and role validation happen
/// before this call. Environment-resolution failures, unsupported runtime
/// settings, and invalid launch paths are returned without spawning a child.
pub fn plan(
    config: &Config,
    runtime: &Runtime,
    record: &Record,
    role: &Profile,
    home: &Path,
    app_home: &Path,
    snapshot: &Snapshot,
) -> Result<LaunchPlan> {
    let environment = agent_run_adapters::environment(
        config,
        runtime,
        role,
        home,
        record.request.account.as_deref(),
        app_home,
    )?;
    plan_with_environment(config, runtime, record, role, home, snapshot, environment)
}

/// Builds a Claude-family launch after the caller has resolved its child environment.
///
/// `environment` must already contain the adapter's managed HOME, PATH, and
/// credential values; this function mutates only its local copy to add
/// launch-specific exports such as `ANTHROPIC_MODEL`.
/// Keeping this deterministic half separate lets fixture tests compare argv
/// and environment ownership without probing a real Keychain or engine.
pub fn plan_with_environment(
    config: &Config,
    runtime: &Runtime,
    record: &Record,
    role: &Profile,
    home: &Path,
    snapshot: &Snapshot,
    mut env: std::collections::BTreeMap<String, String>,
) -> Result<LaunchPlan> {
    let kind = runtime.kind()?;
    crate::native_owner::configure(&mut env, record, role, kind == Adapter::Claude);
    let req = &record.request;
    let (mut args, input) = {
        let mut tools = vec!["Read".to_owned(), "Grep".into(), "Glob".into()];
        if !role.skills.is_empty() {
            tools.push("Skill".into());
        }
        // A read-only role never gets the unrestricted shell tool in this port.
        // Source allows a larger shell surface; the narrower policy is documented.
        if role.write {
            tools.extend([
                "Edit".into(),
                "Write".into(),
                "NotebookEdit".into(),
                "Bash".into(),
            ]);
        }
        if role.network {
            tools.extend(["WebFetch".into(), "WebSearch".into()]);
        }
        // Native subagents are a per-profile opt-in of Claude Code roles.
        if role.subagents && kind == Adapter::Claude {
            tools.push("Agent".into());
        }
        let mut allowed: Vec<String> = tools
            .iter()
            .map(|tool| {
                if ["Edit", "Write", "NotebookEdit"].contains(&tool.as_str()) {
                    format!("{tool}({}/**)", req.workdir.display())
                } else {
                    tool.clone()
                }
            })
            .collect();
        allowed.extend(role.mcp.iter().map(|s| format!("mcp__{s}")));
        let mut denied = if role.network {
            vec![]
        } else {
            vec!["WebFetch".into(), "WebSearch".into()]
        };
        if let Some(e) = runtime
            .environment
            .as_ref()
            .and_then(|n| config.environments.get(n))
        {
            for name in &e.denied_commands {
                denied.push(format!("Bash({name}:*)"));
            }
        }
        let model = if kind == Adapter::Claude && req.model == "fable" {
            "claude-fable-5-1".into()
        } else if kind == Adapter::Glm {
            agent_run_adapters::glm::cli_model(&req.model)
        } else {
            req.model.clone()
        };
        if kind == Adapter::Glm {
            env.insert("ANTHROPIC_MODEL".into(), model.clone());
        }
        let mut args = vec![
            "--print".into(),
            "--output-format".into(),
            "stream-json".into(),
            "--input-format".into(),
            "stream-json".into(),
            "--verbose".into(),
            // Partial streaming events carry the per-message identity the
            // transcript producer journals; the official CLI requires this
            // flag together with --print and stream-json above.
            "--include-partial-messages".into(),
            "--replay-user-messages".into(),
            "--model".into(),
            model,
            "--permission-mode".into(),
            if role.write { "acceptEdits" } else { "default" }.into(),
            "--setting-sources".into(),
            "".into(),
            "--strict-mcp-config".into(),
            "--settings".into(),
            home.join("settings.json").to_string_lossy().into_owned(),
        ];
        for root in &role.read_roots {
            args.extend(["--add-dir".into(), root.to_string_lossy().into_owned()]);
        }
        args.extend([
            "--tools".into(),
            tools.join(","),
            "--allowedTools".into(),
            allowed.join(","),
            "--disallowedTools".into(),
            denied.join(","),
        ]);
        if !role.mcp.is_empty() {
            args.extend([
                "--mcp-config".into(),
                home.join("mcp/mcp-config.json")
                    .to_string_lossy()
                    .into_owned(),
            ]);
        }
        for plugin in &snapshot.plugin_paths {
            args.extend(["--plugin-dir".into(), plugin.to_string_lossy().into_owned()]);
        }
        if let Some(effort) = &req.effort {
            args.extend(["--effort".into(), effort.clone()]);
        }
        let mut prompt = role.body.clone();
        if let Some(schema) = &req.output_schema {
            prompt.push_str(&format!(
                "\n\nReturn only JSON matching this schema: {}",
                serde_json::to_string(schema)?
            ));
        }
        args.extend(["--append-system-prompt".into(), prompt]);
        if record.resume_of_runtime_session_id.is_none() {
            args.extend(["--session-id".into(), uuid::Uuid::new_v4().to_string()]);
        }
        (
            args,
            Some(format!(
                "{}\n",
                json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":req.task}]}})
            )),
        )
    };
    if let Some(session) = &record.resume_of_runtime_session_id {
        args.extend(["--resume".into(), session.clone()]);
    }
    Ok(LaunchPlan {
        binary: runtime.binary.clone(),
        args,
        cwd: req.workdir.clone(),
        environment: env,
        initial_input: input,
    })
}
/// Associates native terminal frames with inputs issued during this attempt.
/// Correlation stays in memory; a supported initial task also has a durable
/// UUID/hash record. A replay batch can contain several coalesced inputs.
#[derive(Default)]
struct ResultInputs {
    /// IDs written by this runner; unknown native correlations fail closed.
    sent: std::collections::BTreeSet<String>,
    /// Native notification UUIDs observed on the owned session; never task authority.
    native_context: std::collections::BTreeSet<String>,
    /// Most recent initial task or written steering input; injected native notes do not replace it.
    task: Option<String>,
    /// Native replay acknowledgements since the preceding terminal frame, in order.
    replayed: Vec<String>,
    /// Correlations already completed; repeated terminal frames are ambiguous.
    completed: std::collections::BTreeSet<String>,
    /// Historical raw initial text has no UUID; subsequent inputs make it ambiguous.
    unframed_initial: bool,
    /// A failed write with open stdin may have partially sent a new task.
    uncertain_write: bool,
    /// Bridge's active inputs that Claude has not replayed yet. One that is still
    /// open at a turn end starts the next turn, so that end is not an idle worker.
    unread: std::collections::BTreeSet<String>,
}

/// Longest wait for the replay of an unread active input after a turn end. Claude
/// replays it as soon as the next turn starts; without a replay the worker is idle.
const UNREAD_INPUT_SECONDS: u64 = 5;

/// Recognize the native replay of the exact continuation submitted to Claude.
fn is_resume_ack(frame: &Value, session: &str, input_id: &str) -> bool {
    frame.get("type").and_then(Value::as_str) == Some("user")
        && frame.get("isReplay").and_then(Value::as_bool) == Some(true)
        && frame.get("uuid").and_then(Value::as_str) == Some(input_id)
        && frame.get("session_id").and_then(Value::as_str) == Some(session)
}

/// A late replay cannot turn a deadline-unknown owner effect into acceptance.
fn is_owner_ack(
    frame: &Value,
    session: &str,
    input_id: &str,
    deadline: tokio::time::Instant,
) -> bool {
    tokio::time::Instant::now() < deadline && is_resume_ack(frame, session, input_id)
}

/// After a native write, failure to journal its turn is uncertain, never unsent.
pub(crate) async fn owner_v2_after_write(
    process: &mut Process,
    store: &mut Persist,
    id: &AgentId,
    call: agent_run_adapters::native_owner_v2::Call,
    input: String,
    token: String,
) -> Result<(agent_run_adapters::native_owner_v2::Call, String, String)> {
    if let Err(error) = process
        .observing(store.worker_turn(id, false, crate::domain::now()))
        .await
    {
        let reply = crate::native_owner::finish_v2(
            process,
            store,
            &call.request,
            &token,
            "unknown",
            None,
            None,
            Some("native_uncertain"),
        )
        .await;
        call.answer(reply);
        return Err(error);
    }
    Ok((call, input, token))
}

/// Persist deadline uncertainty before answering the original owner call.
pub(crate) async fn owner_v2_expire(
    process: &mut Process,
    store: &mut Persist,
    call: agent_run_adapters::native_owner_v2::Call,
    token: &str,
) {
    let reply = crate::native_owner::finish_v2(
        process,
        store,
        &call.request,
        token,
        "unknown",
        None,
        None,
        Some("native_uncertain"),
    )
    .await;
    call.answer(reply);
}

/// Selection evidence for one terminal frame, independent of answer contents.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ResultScope {
    /// The frame covers the current task directly or in a native replay batch.
    Task,
    /// The frame covers a known input without completing the current task.
    Context,
    /// An older engine omitted correlation; only a single terminal is compatible.
    Legacy,
    /// Unknown, duplicate or inconsistent native correlation cannot certify success.
    Ambiguous,
}

impl ResultScope {
    /// Returns a fixed diagnostic label without exposing input identifiers.
    fn label(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::Context => "context",
            Self::Legacy => "legacy",
            Self::Ambiguous => "ambiguous",
        }
    }
}

impl ResultInputs {
    /// Records one successfully written UUID; authoritative inputs replace the task.
    fn sent(&mut self, id: String, authoritative: bool) {
        if authoritative {
            self.task = Some(id.clone());
        }
        self.sent.insert(id);
    }

    /// Accepts runner acknowledgements or closed native task-notification replays.
    /// Native notifications require an established matching session, a canonical UUID,
    /// a top-level user text frame and the CLI's closed origin (including its optional
    /// bounded runId label); neither the label nor notification text grants authority.
    /// Duplicate notifications and runner-ID collisions fail closed. Both replay kinds
    /// may coalesce, but only a runner-issued task can authorize a task result.
    fn replay(&mut self, frame: &Value, session: Option<&str>) -> Result<()> {
        if frame.get("isReplay").and_then(Value::as_bool) != Some(true) {
            return Ok(());
        }
        let id = frame
            .get("uuid")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("native user replay has unknown input correlation"))?;
        let native = !self.sent.contains(id);
        let notification =
            frame.pointer("/origin/kind").and_then(Value::as_str) == Some("task-notification");
        if native {
            if !notification {
                return Err(invalid("native user replay has unknown input correlation"));
            }
            let content = frame.pointer("/message/content");
            let text_only = content.is_some_and(|content| {
                content.is_string()
                    || content.as_array().is_some_and(|blocks| {
                        !blocks.is_empty()
                            && blocks.iter().all(|block| {
                                block.get("type").and_then(Value::as_str) == Some("text")
                                    && block.get("text").is_some_and(Value::is_string)
                            })
                    })
            });
            let valid = frame.get("type").and_then(Value::as_str) == Some("user")
                && frame
                    .get("origin")
                    .and_then(Value::as_object)
                    .is_some_and(|origin| {
                        origin
                            .keys()
                            .all(|key| matches!(key.as_str(), "kind" | "producer" | "runId"))
                            && origin.get("runId").is_none_or(|value| {
                                value.as_str().is_some_and(|label| {
                                    !label.is_empty()
                                        && label.len() <= 128
                                        && !label.chars().any(char::is_control)
                                })
                            })
                    })
                && frame.pointer("/origin/producer").and_then(Value::as_str)
                    == Some("session-task")
                && frame.pointer("/message/role").and_then(Value::as_str) == Some("user")
                && frame.get("parent_tool_use_id").is_some_and(Value::is_null)
                && session.is_some_and(|session| {
                    frame.get("session_id").and_then(Value::as_str) == Some(session)
                })
                && uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.hyphenated().to_string() == id)
                && text_only;
            if !valid {
                return Err(invalid("native internal notification contract rejected"));
            }
        } else if notification {
            return Err(invalid(
                "native internal notification collides with runner input",
            ));
        }
        if self.replayed.iter().any(|seen| seen == id) || self.native_context.contains(id) {
            return Err(invalid("native user replay duplicated an input"));
        }
        if native {
            self.native_context.insert(id.to_owned());
        }
        self.unread.remove(id);
        self.replayed.push(id.to_owned());
        Ok(())
    }

    /// Resolves the terminal's native user-message UUID, never its position or text.
    /// A coalesced terminal may name its tail or its most recent runner input when
    /// only validated native context follows it; older steering IDs remain ambiguous.
    /// Missing correlations retain only the historical single-result compatibility.
    fn scope(&mut self, frame: &Value) -> ResultScope {
        let replayed = std::mem::take(&mut self.replayed);
        let Some(id) = frame.get("user_message_uuid").and_then(Value::as_str) else {
            let single_input = self.native_context.is_empty()
                && (self.sent.is_empty()
                    || (self.sent.len() == 1 && self.task.is_some() && !self.unframed_initial));
            return if replayed.is_empty()
                && single_input
                && frame.get("user_message_uuid").is_none_or(Value::is_null)
            {
                ResultScope::Legacy
            } else {
                ResultScope::Ambiguous
            };
        };
        let batch_matches = replayed.last().is_none_or(|last| {
            last == id
                || (self.sent.contains(id)
                    && replayed
                        .iter()
                        .rev()
                        .find(|candidate| self.sent.contains(candidate.as_str()))
                        .is_some_and(|last_runner| last_runner == id))
        });
        if (!self.sent.contains(id) && !self.native_context.contains(id))
            || self.completed.contains(id)
            || replayed.iter().any(|id| self.completed.contains(id))
            || !batch_matches
        {
            return ResultScope::Ambiguous;
        }
        self.unread.remove(id);
        self.completed.insert(id.to_owned());
        self.completed.extend(replayed.iter().cloned());
        if self.task.as_deref() == Some(id)
            || self
                .task
                .as_ref()
                .is_some_and(|task| replayed.contains(task))
        {
            ResultScope::Task
        } else {
            ResultScope::Context
        }
    }
}

/// Projects only reviewed static tool names from a Claude initialization frame.
/// Missing, oversized, malformed or unrecognized entries keep inventory proof
/// incomplete. Unknown names, session IDs, paths, arguments, environment and
/// plugin/server configuration are never persisted in this diagnostic.
fn native_init_inventory(frame: &Value) -> Value {
    /// Static diagnostic spellings include allowed and forbidden capabilities;
    /// membership here records observation and never grants tool execution.
    const KNOWN: &[&str] = &[
        "WebFetch",
        "WebSearch",
        "Bash",
        "Read",
        "Grep",
        "Glob",
        "Edit",
        "Write",
        "NotebookEdit",
        "Agent",
        "Task",
        "TaskOutput",
        "TaskStop",
        "Skill",
        "ToolSearch",
        "TodoWrite",
        "AskUserQuestion",
        "mcp__agent_run_worker__notify_orchestrator",
        "mcp__agent_run_worker__save_report",
        "mcp__agent_run_worker__finish",
    ];
    let Some(tools) = frame["tools"].as_array().filter(|items| items.len() <= 64) else {
        return json!({"version":1,"complete":false,"tool_names":[],"unknown_count":null});
    };
    let mut names = Vec::new();
    let mut unknown = 0_usize;
    for tool in tools {
        if let Some(known) = tool
            .as_str()
            .and_then(|name| KNOWN.iter().find(|known| **known == name))
        {
            names.push(*known);
        } else {
            unknown += 1;
        }
    }
    names.sort_unstable();
    names.dedup();
    json!({"version":1,"complete":unknown==0&&names.len()==tools.len(),"tool_names":names,"unknown_count":unknown})
}

/// Builds content-free metadata for one native result, including ignored frames.
///
/// `index` is one-based within the execution; `ignored` describes the current
/// selection policy. Known protocol subtype labels, JSON types, byte counts
/// and numeric counters are retained; unknown labels and all content are omitted.
/// Input JSON is already bounded by the transport. Missing counters stay null.
fn native_result_metadata(index: u64, result: &Value, ignored: bool) -> Value {
    let kind = |value: Option<&Value>| match value {
        None => "missing",
        Some(Value::Null) => "null",
        Some(Value::Bool(_)) => "boolean",
        Some(Value::Number(_)) => "number",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "array",
        Some(Value::Object(_)) => "object",
    };
    let bytes = |value: Option<&Value>| match value {
        None | Some(Value::Null) => 0,
        Some(Value::String(text)) => text.len(),
        Some(value) => value.to_string().len(),
    };
    let subtype = match result.get("subtype").and_then(Value::as_str) {
        Some(
            value @ ("success"
            | "error_during_execution"
            | "error_max_turns"
            | "error_max_budget_usd"
            | "error_max_structured_output_retries"),
        ) => value,
        None => "missing_or_invalid",
        Some(_) => "unrecognized",
    };
    json!({
        "version": 1, "index": index, "subtype": subtype,
        "is_error": result.get("is_error").and_then(Value::as_bool),
        "result_type": kind(result.get("result")),
        "result_bytes": bytes(result.get("result")),
        "structured_output_type": kind(result.get("structured_output")),
        "structured_output_bytes": bytes(result.get("structured_output")),
        "num_turns": result.get("num_turns").and_then(Value::as_u64),
        "duration_ms": result.get("duration_ms").and_then(Value::as_f64)
            .filter(|value| value.is_finite() && *value >= 0.0),
        "ignored": ignored,
    })
}

/// Reads the native result string/object, or its non-null structured output when
/// no supported result value exists. Empty strings remain empty: transcript
/// text is never substituted for a terminal answer.
fn result_text(v: &Value) -> Option<String> {
    match v.get("result") {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Object(s)) => Some(serde_json::to_string(s).ok()?),
        _ => v
            .get("structured_output")
            .filter(|s| !s.is_null())
            .and_then(|s| serde_json::to_string(s).ok()),
    }
}

/// Classifies a Claude-family terminal result without trusting its subtype alone.
///
/// The native CLI occasionally labels an authentication error as `success`.
/// This mirrors Python's marker-first classification, while preserving an
/// engine-provided non-success subtype such as `error_max_turns`.
fn result_failure_kind(subtype: &str, text: Option<&str>) -> &'static str {
    let text = text.unwrap_or("").to_ascii_lowercase();
    if [
        "failed to authenticate",
        "oauth access token has expired",
        "oauth token has expired",
        "authentication_error",
        "invalid api key",
        "invalid bearer token",
        "please run /login",
    ]
    .iter()
    .any(|marker| text.contains(marker))
    {
        "auth_failed"
    } else if subtype == "error_max_turns" {
        "max_turns"
    } else if matches!(subtype.trim(), "" | "success" | "none") {
        "engine_error"
    } else {
        "runtime_failed"
    }
}
/// Drains one Claude-family stream and returns its terminal engine result.
///
/// A fresh launch may publish a later nonempty native session identifier, and
/// the latest identifier becomes the durable result identity. Resumed launches
/// instead reject any identifier other than their requested session. The first
/// observed identity and each genuine change are journaled once per execution;
/// unchanged frame identities still validate but never contend for a writer.
/// The function journals recognized events, services bounded control commands, and
/// returns malformed stream data or persistence failures as domain errors.
/// Native input UUIDs and replay batches correlate results to the latest task or
/// steering input; note-only results cannot complete it. Every result is observed
/// and validated, errors stay fatal, and uncorrelated multiple results fail closed.
/// A single legacy result remains compatible. Success requires a nonblank native
/// answer, EOF, exit zero, and no uncertain input write.
/// Assistant text deltas and the completion tail of one message are journaled
/// under one durable `raw_ref`: the native message id from `message_start` or
/// the full event, or one producer-owned bounded fallback per message boundary
/// when the engine omits ids, so distinct messages never merge.
/// `record` carries native input metadata; `logical_record` preserves the exact
/// admitted request for owner authorization. Mixed execution, sequence or frozen
/// identity is rejected before native input, without normalizing the authority.
/// A single-text user frame matching this execution's admitted task first commits
/// its UUID and exact UTF-8 text hash, including the explicit-resume boundary;
/// this is submission intent, not delivery proof. Cancellation observed after
/// that commit prevents sending; a failed or partial input write closes stdin and is never
/// retried. Legacy or unsupported input shapes carry no continuation proof.
/// This entry point receives Claude Code processes from the harness selector.
pub async fn run(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    logical_record: &Record,
    initial_input: Option<&str>,
) -> Result<EngineResult> {
    let mut hook = BriefHook::default();
    run_inner(
        process,
        store,
        record,
        logical_record,
        initial_input,
        Adapter::Claude,
        None,
        &mut hook,
    )
    .await
}

/// Runs a legacy stream with the adapter selected from its verified launch configuration.
pub(crate) async fn run_legacy(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    initial_input: Option<&str>,
    adapter: Adapter,
) -> Result<EngineResult> {
    let mut hook = BriefHook::default();
    run_inner(
        process,
        store,
        record,
        record,
        initial_input,
        adapter,
        None,
        &mut hook,
    )
    .await
}

/// Managed entry point after the selector pins the Pool/worker executables.
#[allow(dead_code, clippy::too_many_arguments)]
pub(crate) async fn run_managed(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    logical_record: &Record,
    initial_input: Option<&str>,
    selection: &agent_run_adapters::managed_role::Selection,
    config_digest: &str,
    launch_args: &[String],
    catalogs: &std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    catalog_sha256: &str,
) -> Result<EngineResult> {
    let mut hook = BriefHook::default();
    let result = run_inner(
        process,
        store,
        record,
        logical_record,
        initial_input,
        Adapter::Claude,
        Some((
            selection,
            config_digest,
            launch_args,
            catalogs,
            catalog_sha256,
        )),
        &mut hook,
    )
    .await;
    // A failed preflight, or a run that ended before the hook responded.
    if hook.unreported() {
        let trigger = crate::memory_brief::initial_trigger(record);
        crate::memory_brief::hook_failed(process, store, record, trigger, "hook_failed").await;
    }
    result
}

/// Await the first native init after initial input but before qualification or
/// owner handoff. Claude Code 2.1.311 first acknowledges the identified input
/// with `command_lifecycle` frames, `queued` then `started`; only those, for
/// exactly this input and session, may precede `system/init`. They carry no
/// tool or authority and the main loop ignores them. Any other frame or
/// mismatch closes stdin and refuses the managed run.
async fn managed_initial_inventory(
    process: &mut Process,
    allowed: &std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    expected_session: &str,
    input_id: &str,
    hook: &mut BriefHook,
) -> Result<Event> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut acknowledgements = ["queued", "started"].into_iter().peekable();
    loop {
        let event = tokio::time::timeout_at(deadline, process.next()).await;
        match event {
            Ok(Event::Json(frame)) => {
                // A late response of the brief hook; its session id may be
                // provisional.
                match hook.observe(&frame) {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => {
                        process.input.take();
                        return Err(error);
                    }
                }
                if frame.get("session_id").and_then(Value::as_str) != Some(expected_session) {
                    process.input.take();
                    return Err(invalid("native managed session did not verify"));
                }
                if frame.get("type").and_then(Value::as_str) == Some("command_lifecycle")
                    && frame.get("command_uuid").and_then(Value::as_str) == Some(input_id)
                    && acknowledgements
                        .next_if(|state| frame.get("state").and_then(Value::as_str) == Some(state))
                        .is_some()
                {
                    continue;
                }
                if let Err(error) =
                    agent_run_adapters::managed_role::verify_claude_inventory(&frame, allowed)
                {
                    process.input.take();
                    return Err(error);
                }
                return Ok(Event::Json(frame));
            }
            Ok(Event::OwnershipFailure(error)) => {
                process.input.take();
                return Err(error);
            }
            _ => {
                process.input.take();
                return Err(invalid("native managed inventory did not verify"));
            }
        }
    }
}

/// Pin the exact no-tool controls and the native session selected at exec.
/// Returns the native session and the verified deny argument.
fn managed_claude_session(
    args: &[String],
    selection: &agent_run_adapters::managed_role::Selection,
    catalogs: &std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
) -> Result<(String, String)> {
    let invalid_args = || invalid("native managed launch controls did not verify");
    let value = |flag: &str| -> Result<&str> {
        let mut matches = args
            .iter()
            .enumerate()
            .filter(|(_, arg)| arg.as_str() == flag);
        let (index, _) = matches.next().ok_or_else(invalid_args)?;
        if matches.next().is_some() || args.iter().any(|arg| arg.starts_with(&format!("{flag}="))) {
            return Err(invalid_args());
        }
        args.get(index + 1)
            .map(String::as_str)
            .ok_or_else(invalid_args)
    };
    let expected = agent_run_adapters::managed_role::claude_tool_arguments(&selection.inventory)?;
    for flag in ["--tools", "--allowedTools"] {
        let index = expected
            .iter()
            .position(|arg| arg == flag)
            .ok_or_else(invalid_args)?;
        if value(flag)? != expected[index + 1] {
            return Err(invalid_args());
        }
    }
    let denied =
        agent_run_adapters::managed_role::claude_disallowed_tools(&selection.inventory, catalogs)?;
    if value("--disallowedTools")? != denied {
        return Err(invalid_args());
    }
    if !value("--setting-sources")?.is_empty()
        || !std::path::Path::new(value("--mcp-config")?).is_absolute()
        || [
            "--strict-mcp-config",
            "--disable-slash-commands",
            "--no-chrome",
        ]
        .iter()
        .any(|flag| args.iter().filter(|arg| arg.as_str() == *flag).count() != 1)
        || args.iter().any(|arg| {
            matches!(arg.as_str(), "--bare" | "--safe-mode" | "--plugin-dir")
                || arg.starts_with("--plugin-dir=")
                || arg.starts_with("--bare=")
                || arg.starts_with("--safe-mode=")
                || arg.starts_with("--resume=")
                || arg.starts_with("--session-id=")
                || arg.starts_with("--strict-mcp-config=")
                || arg.starts_with("--disable-slash-commands=")
                || arg.starts_with("--no-chrome=")
        })
    {
        return Err(invalid_args());
    }
    let selected = match (
        args.iter().any(|arg| arg == "--session-id"),
        args.iter().any(|arg| arg == "--resume"),
    ) {
        (true, false) => value("--session-id")?,
        (false, true) => value("--resume")?,
        _ => return Err(invalid_args()),
    };
    let session = if std::path::Path::new(selected).is_absolute() {
        std::path::Path::new(selected)
            .file_stem()
            .and_then(|v| v.to_str())
            .ok_or_else(invalid_args)?
    } else {
        selected
    };
    agent_run_domain::attempt_binding::validate_id(session)?;
    Ok((session.to_owned(), denied))
}

/// Whether `frame` only reports the progress of a `SessionStart` hook.
fn session_start_hook_frame(frame: &Value) -> bool {
    frame["type"] == "system"
        && frame["hook_event"] == "SessionStart"
        && matches!(
            frame["subtype"].as_str(),
            Some("hook_started" | "hook_progress" | "hook_response")
        )
}

/// Progress of the one `SessionStart` hook a managed launch may report: the
/// memory brief's. Claude runs it before it answers the first control.
#[derive(Debug, Default)]
enum BriefHook {
    /// The launch carries no such hook; its frames are not expected.
    #[default]
    Absent,
    Expected,
    /// `hook_started` seen, with this `hook_id`.
    Started(String),
    /// The matching `hook_response` seen; `ok` when the hook succeeded.
    Finished {
        ok: bool,
    },
}

impl BriefHook {
    fn new(expected: bool) -> Self {
        if expected {
            Self::Expected
        } else {
            Self::Absent
        }
    }

    /// Consumes `frame` when it reports the expected hook: one start, its
    /// progress and one response with the same `hook_id`. `false` leaves the
    /// frame to the caller, as every frame of a launch without the hook.
    ///
    /// # Errors
    /// A second hook, or a frame that does not belong to the started one.
    fn observe(&mut self, frame: &Value) -> Result<bool> {
        if matches!(self, Self::Absent) || !session_start_hook_frame(frame) {
            return Ok(false);
        }
        let id = frame["hook_id"].as_str().filter(|id| !id.is_empty());
        match (frame["subtype"].as_str(), &*self, id) {
            (Some("hook_started"), Self::Expected, Some(id)) => *self = Self::Started(id.into()),
            (Some("hook_progress"), Self::Started(started), Some(id)) if started == id => {}
            (Some("hook_response"), Self::Started(started), Some(id)) if started == id => {
                *self = Self::Finished {
                    ok: hook_succeeded(frame),
                };
            }
            _ => return Err(invalid("native managed session hook did not verify")),
        }
        Ok(true)
    }

    /// Whether the hook is known not to have succeeded by the time of
    /// `system/init`: it reported a failure or sent no frame at all. A started
    /// hook is still open and decided later.
    fn failed_at_init(&self) -> bool {
        matches!(self, Self::Expected | Self::Finished { ok: false })
    }

    /// Whether a run that ends now leaves a started or failed hook unrecorded.
    fn unreported(&self) -> bool {
        matches!(self, Self::Started(_) | Self::Finished { ok: false })
    }

    /// The failure to record has been written; later frames are later hooks.
    fn settle(&mut self) {
        if !matches!(self, Self::Absent) {
            *self = Self::Finished { ok: true };
        }
    }

    /// Watches the hook's responses after `system/init`, where nothing is
    /// refused: the open initial hook, then those Claude runs later, such as
    /// after a compaction. Returns the trigger of a failed one; `initial` is
    /// the trigger of this launch.
    fn after_init(&mut self, frame: &Value, initial: Trigger) -> Option<Trigger> {
        if matches!(self, Self::Absent)
            || !session_start_hook_frame(frame)
            || frame["subtype"] != "hook_response"
        {
            return None;
        }
        let pending = matches!(self, Self::Started(id) if frame["hook_id"] == id.as_str());
        if pending {
            self.settle();
        }
        let trigger = if !pending && frame["hook_name"] == "SessionStart:compact" {
            Trigger::Compaction
        } else {
            initial
        };
        (!hook_succeeded(frame)).then_some(trigger)
    }
}

/// Whether a `hook_response` frame reports success.
fn hook_succeeded(frame: &Value) -> bool {
    frame["exit_code"] == 0 && frame["outcome"] == "success"
}

/// Bare control frames do not submit a model prompt or alter native hooks.
/// Frames of the brief's `SessionStart` hook are consumed by `hook`.
async fn managed_claude_control(
    process: &mut Process,
    subtype: &str,
    hook: &mut BriefHook,
    deadline: tokio::time::Instant,
) -> Result<Value> {
    let id = uuid::Uuid::new_v4().to_string();
    let frame = json!({"type":"control_request","request_id":id,"request":{"subtype":subtype}});
    let result = async {
        process.text(&format!("{frame}\n")).await?;
        let event = loop {
            match process.next().await {
                Event::Json(frame) if hook.observe(&frame)? => {}
                event => break event,
            }
        };
        match event {
            Event::Json(reply)
                if reply.get("type").and_then(Value::as_str) == Some("control_response")
                    && reply.pointer("/response/subtype").and_then(Value::as_str)
                        == Some("success")
                    && reply
                        .pointer("/response/request_id")
                        .and_then(Value::as_str)
                        == Some(id.as_str())
                    && reply
                        .pointer("/response/response")
                        .is_some_and(Value::is_object) =>
            {
                Ok(reply)
            }
            Event::OwnershipFailure(error) => Err(error),
            _ => Err(invalid("native managed control response did not verify")),
        }
    };
    match tokio::time::timeout_at(deadline, result).await {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(error)) => {
            process.input.take();
            Err(error)
        }
        Err(_) => {
            process.input.take();
            Err(invalid("native managed control response timed out"))
        }
    }
}

/// Claude Code 2.1.311 connects MCP servers asynchronously: an `mcp_status`
/// sent right after `initialize` reports them `pending`. Repeat the bare
/// control within the same setup deadline until no server is pending, and
/// return that reply for the caller's single exact verification.
async fn managed_claude_status_settled(
    process: &mut Process,
    hook: &mut BriefHook,
    deadline: tokio::time::Instant,
) -> Result<Value> {
    loop {
        let status = managed_claude_control(process, "mcp_status", hook, deadline).await?;
        let pending = status
            .pointer("/response/response/mcpServers")
            .and_then(Value::as_array)
            .is_some_and(|servers| servers.iter().any(|s| s["status"] == "pending"));
        if !pending {
            return Ok(status);
        }
        if tokio::time::Instant::now() + Duration::from_millis(250) >= deadline {
            process.input.take();
            return Err(invalid("native managed MCP servers did not connect"));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

type ManagedClaudeInputs<'a> = (
    &'a agent_run_adapters::managed_role::Selection,
    &'a str,
    &'a [String],
    &'a std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    &'a str,
);

#[allow(clippy::too_many_arguments)]
async fn run_inner(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    logical_record: &Record,
    initial_input: Option<&str>,
    adapter: Adapter,
    managed: Option<ManagedClaudeInputs<'_>>,
    hook: &mut BriefHook,
) -> Result<EngineResult> {
    if record.id != logical_record.id
        || record.sequence != logical_record.sequence
        || record.identity != logical_record.identity
    {
        return Err(invalid("native input and logical authority do not match"));
    }
    let managed_preflight = if let Some((
        selection,
        config_digest,
        args,
        catalogs,
        catalog_sha256,
    )) = managed
    {
        let preflight = async {
            if initial_input.is_none() { return Err(invalid("native managed input unavailable")); }
            let (expected_session, disallowed) = managed_claude_session(args,selection,catalogs)?;
            if record.resume_of_runtime_session_id.as_ref().is_some_and(|id| id != &expected_session) {
                return Err(invalid("native managed session did not verify"));
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(agent_run_adapters::managed_role::CLAUDE_PREFLIGHT_SECS);
            *hook = BriefHook::new(selection.pull_hook.is_some());
            let initialize = managed_claude_control(process,"initialize",hook,deadline).await?;
            let status = managed_claude_status_settled(process,hook,deadline).await?;
            let reported = agent_run_adapters::managed_role::verify_claude_control_inventory(&initialize,&status,&selection.inventory,catalogs,catalog_sha256,&disallowed)?;
            let evidence = json!({
                "initialize_sha256":agent_run_domain::canonical::sha256_hex(&initialize,true),
                "mcp_status_sha256":agent_run_domain::canonical::sha256_hex(&status,true),
                "agents_sha256":agent_run_domain::canonical::sha256_hex(&initialize["response"]["response"]["agents"],true),
                "native_tools":"empty",
                "mcp_catalog_sha256":catalog_sha256,
                "mcp_status_tools":reported,
            });
            Ok::<_,crate::Error>((selection,config_digest,expected_session,evidence))
        }.await;
        match preflight {
            Ok(value) => Some(value),
            Err(error) => {
                process.input.take();
                return Err(error);
            }
        }
    } else {
        None
    };
    let mut managed_init = None;
    let mut inputs = ResultInputs::default();
    let mut initial_input_id = None;
    if let Some(input) = initial_input {
        if let Ok(mut frame) = serde_json::from_str::<Value>(input)
            && frame.get("type").and_then(Value::as_str) == Some("user")
        {
            let id = uuid::Uuid::new_v4().to_string();
            frame["uuid"] = json!(id);
            // The admitted text is validated before the brief is appended; the
            // proof then hashes the exact single text block sent.
            let admitted = initial_text_sha256(&frame, record, logical_record);
            let brief = if frame
                .pointer("/message/content/0/text")
                .is_some_and(Value::is_string)
            {
                crate::memory_brief::take(
                    process,
                    store,
                    record,
                    crate::memory_brief::initial_trigger(record),
                )
                .await
            } else {
                None
            };
            let admitted = match (brief, frame.pointer_mut("/message/content/0/text")) {
                (Some(block), Some(Value::String(text))) => {
                    *text = crate::memory_brief::append(text, &block);
                    admitted.map(|_| crate::fs::sha256(text.as_bytes()))
                }
                _ => admitted,
            };
            if let Some(digest) = admitted
                && first_task_attempt(store, logical_record)?
            {
                process
                    .observing(store.event_durable(
                        &record.id,
                        "native_turn_started",
                        &json!({"turn":id,"input_sha256":digest}),
                    ))
                    .await?;
            }
            // Observation during the journal wait may have retained an ownership
            // failure; do not send native input until that fence is confirmed.
            process
                .checkpoint_ownership_ready(agent_run_domain::OwnershipStage::Streaming)
                .await?;
            if store.cancel_pending(&record.id)? {
                process.input.take();
                return Ok(EngineResult {
                    native_failure: None,
                    outcome: Outcome {
                        status: Status::Cancelled,
                        exit_code: None,
                        failure_kind: None,
                        failure_text: None,
                        runtime_session_id: None,
                    },
                    answer: None,
                    usage: None,
                });
            }
            if let Err(error) = process.text(&format!("{frame}\n")).await {
                // The frame may be partially written; its UUID must not be retried.
                process.input.take();
                return Err(error);
            }
            initial_input_id = Some(id.clone());
            inputs.sent(id, true);
        } else {
            // Historical text fixtures remain one-shot; they provide no correlation.
            if managed_preflight.is_some() {
                process.input.take();
                return Err(invalid("native managed input is malformed"));
            }
            inputs.unframed_initial = true;
            process.text(input).await?;
        }
    } else {
        process.input.take();
    }
    if let Some((selection, config_digest, expected_session, mut evidence)) = managed_preflight {
        let Some(input_id) = initial_input_id.as_deref() else {
            process.input.take();
            return Err(invalid("native managed input unavailable"));
        };
        let event = managed_initial_inventory(
            process,
            &selection.inventory,
            &expected_session,
            input_id,
            hook,
        )
        .await;
        // The worker continues without its brief hook, but never silently.
        if hook.failed_at_init() {
            let trigger = crate::memory_brief::initial_trigger(record);
            crate::memory_brief::hook_failed(process, store, record, trigger, "hook_failed").await;
            hook.settle();
        }
        let event = event?;
        let Event::Json(frame) = &event else {
            unreachable!("managed inventory is JSON")
        };
        evidence["system_init_sha256"] =
            json!(agent_run_domain::canonical::sha256_hex(frame, true));
        let inventory_digest = agent_run_domain::canonical::sha256_hex(&evidence, true);
        // Names only: which accepted shape each server's raw list had.
        process
            .observing(store.event(
                &record.id,
                "managed_native_drift_v1",
                &json!({"harness":"claude-code","mcp_catalog_sha256":evidence["mcp_catalog_sha256"],"mcp_status_tools":evidence["mcp_status_tools"]}),
            ))
            .await?;
        crate::managed_qualification::record(
            process,
            store,
            record,
            selection,
            "claude-code",
            config_digest.to_owned(),
            inventory_digest,
        )
        .await?;
        managed_init = Some(event);
    }
    process
        .observing(store.event(
            &record.id,
            "native_tool_observer_v1",
            &json!({"protocol":"claude","version":1}),
        ))
        .await?;
    let mut session = None;
    let mut final_result: Option<EngineResult> = None;
    let mut closing_at: Option<tokio::time::Instant> = None;
    let mut result_frame_index = 0_u64;
    let mut legacy_result_seen = false;
    let mut selected_result_index = None;
    let mut tool_names: BTreeMap<String, String> = BTreeMap::new();
    // The attempt's current authoritative native state (rate-limit events
    // and assistant error controls, in protocol order).
    let mut signals = crate::adapters::native_failure::ClaudeSignals::default();
    let mut emitted = String::new();
    let mut assistant_redactor = process.stream_redactor();
    let mut saw_delta = false;
    let mut saw_answer = false;
    let mut root_context =
        (adapter == Adapter::Claude).then(crate::claude_subagents::RootContext::default);
    // Native subagents (claude_v1); idle unless the session offers `Agent`.
    let mut subagents = crate::claude_subagents::Tracker::new();
    // Identity of the assistant message currently being streamed: the native
    // message id from `message_start`, or one producer-owned bounded fallback
    // when the engine omits ids. Every fragment and the completion tail of one
    // message share it, so distinct messages never merge.
    let mut message_id: Option<String> = None;
    let mut fallback_messages: u64 = 0;
    let mut native_owner = process.native_owner.take();
    let mut native_owner_v2 = process.native_owner_v2.take();
    let mut native_calls = agent_run_adapters::native_owner::Calls::default();
    // A written wake whose native replay is still missing, with the frame's UUID
    // and Agent Run's own instruction behind it.
    let mut native_pending: Option<(
        agent_run_adapters::native_owner::Call,
        String,
        Option<crate::native_owner::Instruction>,
    )> = None;
    let bridged = crate::worker_input::bridged(store, &record.id)?;
    let mut native_pending_v2: Option<(agent_run_adapters::native_owner_v2::Call, String, String)> =
        None;
    let mut owner_frame_samples = 0;
    let mut native_idle = false;
    // Set at a turn end that left an active input unread: when to call the worker idle anyway.
    let mut idle_at: Option<tokio::time::Instant> = None;
    let mut tick = tokio::time::interval(Duration::from_millis(200));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        agent_run_adapters::native_owner::Owner::report(
            native_owner.as_ref(),
            session.as_deref(),
            native_idle,
        );
        if let Some(deadline) = native_pending_v2
            .as_ref()
            .map(|(call, _, _)| call.deadline)
            .or_else(|| native_pending.as_ref().map(|(call, _, _)| call.deadline))
            && tokio::time::Instant::now() >= deadline
        {
            if let Some((call, _, token)) = native_pending_v2.take() {
                owner_v2_expire(process, store, call, &token).await;
                native_owner_v2.take();
            }
            if let Some((call, _, own)) = native_pending.take() {
                let end = crate::native_owner::InputEnd::Unknown {
                    reason: "native_uncertain",
                };
                let own = own.map(|own| own.command);
                let id = call.request.call_id.clone();
                let stored = crate::native_owner::finish_input(
                    process,
                    store,
                    record,
                    &id,
                    own,
                    end,
                    None,
                    Vec::new(),
                );
                // Without a stored result the recorded start of the write means the same.
                let reply = stored
                    .await
                    .unwrap_or_else(|_| agent_run_adapters::native_owner::Reply::unknown(&id));
                native_calls.finish(reply.clone());
                call.answer(reply);
                native_owner.take();
            }
            let _ = process
                .observing(store.event_durable(
                    &record.id,
                    "native_owner_input_v1",
                    &json!({"stage":"deadline_expired","remaining_ms":0}),
                ))
                .await;
            return Err(agent_run_domain::Error::NativeOwnerInputUncertain);
        }
        if record.request.explicit_finish && store.worker_finish_intent(&record.id, true)?.is_some()
        {
            if closing_at.is_none() {
                closing_at = Some(tokio::time::Instant::now());
                process.input.take();
            }
            if closing_at.is_some_and(|at| at.elapsed() >= Duration::from_secs(2)) {
                if store.bound_attempt().is_some()
                    && let Some(root_context) = root_context.as_mut()
                    && let Some(sample) = root_context.flush(crate::domain::now())
                {
                    let _ = process
                        .observing(store.context_sample(&record.id, None, sample))
                        .await;
                }
                process
                    .observing(store.event(
                        &record.id,
                        "finish_usage_incomplete_v1",
                        &json!({"protocol":"claude"}),
                    ))
                    .await?;
                if let Some(result) =
                    crate::worker_finish::result(process, store, record, session.clone(), None)?
                {
                    return Ok(result);
                }
            }
        }
        let event = if managed_init.is_some() {
            managed_init.take()
        } else {
            tokio::select! {
                biased;
                call = agent_run_adapters::native_owner_v2::Owner::receive(&mut native_owner_v2) => {
                    if call.stale {let reply=crate::native_owner::stale_v2(process,store,logical_record,&call.request,session.as_deref()).await;call.answer(reply);continue;}
                    let prepared = crate::native_owner::prepare_v2(process,store,logical_record,&call.request,call.deadline,&call.transport,session.as_deref(),native_idle && native_pending.is_none() && native_pending_v2.is_none(),closing_at.is_some()).await;
                    let token = match prepared {
                        crate::native_owner::PreparedV2::Reply(reply) => {call.answer(reply);continue;}
                        crate::native_owner::PreparedV2::Invoke(token) => token,
                    };
                    let input_id=uuid::Uuid::new_v4().to_string();
                    let written=write_owner_input(process,&call.request.text,&input_id,call.deadline).await;
                    let Some(written)=written else {
                        let reply=crate::native_owner::finish_v2(process,store,&call.request,&token,"unknown",None,None,Some("native_uncertain")).await;
                        call.answer(reply);native_owner_v2.take();
                        return Err(agent_run_domain::Error::NativeOwnerInputUncertain);
                    };
                    owner_frame_samples=0;
                    let _=process.observing(store.event(&record.id,"native_owner_input_v1",&written)).await;
                    inputs.sent(input_id.clone(),false);
                    native_idle=false;
                    match owner_v2_after_write(process,store,&record.id,call,input_id,token).await {
                        Ok(pending) => native_pending_v2=Some(pending),
                        Err(error) => {native_owner_v2.take();return Err(error);}
                    }
                    continue;
                }
                call = agent_run_adapters::native_owner::Owner::receive(&mut native_owner) => {
                    use crate::native_owner::{InputEnd,InputStart,begin_input,finish_input};
                    let id=call.request.call_id.clone();
                    if let Err(reply)=native_calls.reserve(&call.request) {call.answer(reply);continue;}
                    // An unanswered wake is still being written; its deadline ends it first.
                    if native_pending.is_some() {let reply=agent_run_adapters::native_owner::Reply::unsent(&id,"not_idle");native_calls.finish(reply.clone());call.answer(reply);continue;}
                    let own=match begin_input(process,store,logical_record,&call,session.as_deref(),native_idle && native_pending_v2.is_none(),closing_at.is_some()).await {
                        InputStart::Answer(reply)=>{native_calls.finish(reply.clone());call.answer(reply);continue;}
                        InputStart::Write{instruction}=>instruction,
                    };
                    let command=own.as_ref().map(|own|own.command);
                    // Active input is not a promise to run a turn, so its replay is not awaited.
                    let active=!call.request.wake_only;
                    let input_id=uuid::Uuid::new_v4().to_string();
                    let written=write_owner_input(process,&call.request.text,&input_id,call.deadline).await;
                    let Some(written)=written else {
                        let end=InputEnd::Unknown{reason:"stdin_write_uncertain"};
                        let reply=finish_input(process,store,record,&id,command,end,None,Vec::new()).await?;
                        native_calls.finish(reply.clone());call.answer(reply);
                        // A partly written instruction makes the final result uncertain, as on the direct route.
                        if active {inputs.uncertain_write=true;continue;}
                        native_owner.take();
                        return Err(agent_run_domain::Error::NativeOwnerInputUncertain);
                    };
                    // Agent Run's own instruction becomes the task, as on the direct route.
                    inputs.sent(input_id.clone(),own.is_some());
                    native_idle=false;
                    if active {
                        inputs.unread.insert(input_id.clone());
                        let fragments=match &own {Some(own)=>own.fragments(process,store,&record.id)?,None=>Vec::new()};
                        let end=InputEnd::Written{native_id:&input_id};
                        let reply=finish_input(process,store,record,&id,command,end,Some(false),fragments).await?;
                        native_calls.finish(reply.clone());call.answer(reply);
                        if own.is_none() {process.observing(store.worker_turn(&record.id,false,crate::domain::now())).await?;}
                        continue;
                    }
                    owner_frame_samples=0;
                    let _=process.observing(store.event(&record.id,"native_owner_input_v1",&written)).await;
                    process.observing(store.worker_turn(&record.id,false,crate::domain::now())).await?;
                    native_pending=Some((call,input_id,own));
                    continue;
                }
                event = process.next() => Some(event),
                _ = tick.tick() => None,
            }
        };
        // Journal rows wait at most one flush age while frames keep arriving and
        // are written at once when the engine goes quiet.
        if event.is_some() {
            process.observing(store.flush_due()).await?;
        } else {
            process.observing(store.flush()).await?;
        }
        if idle_at.is_some_and(|at| tokio::time::Instant::now() >= at) {
            idle_at = None;
            inputs.unread.clear();
            native_idle = true;
            process
                .observing(store.worker_turn(&record.id, true, crate::domain::now()))
                .await?;
        }
        let Some(event) = event else {
            let deadline = tokio::time::Instant::now()
                + Duration::from_secs_f64(commands::COMMAND_PAGE_SECONDS);
            for _ in 0..commands::COMMAND_PAGE_LIMIT {
                if tokio::time::Instant::now() >= deadline {
                    break;
                }
                let Some((cid, command, payload)) = process
                    .observing(store.claim_command_for_turn(
                        &record.id,
                        // Bridge does the waiting for an idle worker.
                        bridged || !record.request.explicit_finish || native_idle,
                    ))
                    .await?
                else {
                    break;
                };
                if crate::health::command(
                    process,
                    store,
                    &record.id,
                    (cid, &command, &payload),
                    native_idle,
                )
                .await?
                {
                    continue;
                }
                if command == "cancel" {
                    process
                        .observing(store.complete_command(
                            &record.id,
                            cid,
                            &json!({"accepted":true}),
                        ))
                        .await?;
                    return Ok(EngineResult {
                        native_failure: None,
                        outcome: Outcome {
                            status: Status::Cancelled,
                            exit_code: None,
                            failure_kind: None,
                            failure_text: None,
                            runtime_session_id: session,
                        },
                        answer: None,
                        usage: None,
                    });
                }
                if record.request.explicit_finish
                    && store.worker_finish_intent(&record.id, false)?.is_some()
                {
                    process
                        .observing(store.complete_command(
                            &record.id,
                            cid,
                            &json!({"accepted":false,"reason":"finish_accepted"}),
                        ))
                        .await?;
                    continue;
                }
                if command == "steer" {
                    if let (Some(text), true) = (commands::steer_text(&payload), bridged) {
                        crate::worker_input::hand_over(
                            process, store, &record.id, cid, &payload, text,
                        )
                        .await?;
                    } else if let Some(text) = commands::steer_text(&payload) {
                        let id = uuid::Uuid::new_v4().to_string();
                        let open = process.input.is_some();
                        // A pending post-compaction brief rides on this turn;
                        // the journaled user text stays the steering text.
                        let sent =
                            crate::memory_brief::with_pending(process, store, record, text).await;
                        let accepted = send_user_text(process, &sent, &id, deadline).await;
                        if accepted {
                            native_idle = false;
                            inputs.sent(id, true);
                            // The bytes reached the engine: its observed result, the
                            // worker-turn effect and the transcript row are ONE
                            // atomic operation, never split and never replayed.
                            let fragments =
                                store.user_fragments(&record.id, &process.redact(text))?;
                            process
                                .observing(store.observed_command_result(
                                    &record.id,
                                    cid,
                                    &json!({"accepted":true}),
                                    "stdin_written",
                                    Some(false),
                                    fragments,
                                ))
                                .await?;
                        } else {
                            if open {
                                inputs.uncertain_write = true;
                            }
                            process
                                .observing(store.complete_command(
                                    &record.id,
                                    cid,
                                    &json!({"accepted":false}),
                                ))
                                .await?;
                        }
                    } else {
                        process
                            .observing(store.complete_command(
                                &record.id,
                                cid,
                                &json!({"accepted":false,"reason":"empty_steer_text"}),
                            ))
                            .await?;
                    }
                } else {
                    process
                        .observing(store.complete_command(
                            &record.id,
                            cid,
                            &json!({"accepted":false,"reason":"unsupported_command"}),
                        ))
                        .await?;
                }
            }
            tick.reset();
            continue;
        };
        let v = match event {
            Event::Json(v) => v,
            Event::OwnershipFailure(error) => {
                // Required cleanup is owned by the supervisor; a failed journal
                // flush must not replace the original persistence/identity cause.
                let _ = process
                    .observing(flush_assistant(
                        store,
                        &record.id,
                        &mut assistant_redactor,
                        message_id.as_deref(),
                        None,
                    ))
                    .await;
                return Err(error);
            }
            Event::Eof => {
                if store.bound_attempt().is_some()
                    && let Some(root_context) = root_context.as_mut()
                    && let Some(sample) = root_context.flush(crate::domain::now())
                {
                    let _ = process
                        .observing(store.context_sample(&record.id, None, sample))
                        .await;
                }
                process
                    .observing(flush_assistant(
                        store,
                        &record.id,
                        &mut assistant_redactor,
                        message_id.as_deref(),
                        None,
                    ))
                    .await?;
                let code = process.reap().await;
                if closing_at.is_some() {
                    process
                        .observing(store.event(
                            &record.id,
                            "finish_usage_incomplete_v1",
                            &json!({"protocol":"claude"}),
                        ))
                        .await?;
                    if let Some(mut result) =
                        crate::worker_finish::result(process, store, record, session.clone(), None)?
                    {
                        result.outcome.exit_code = code;
                        return Ok(result);
                    }
                }
                process
                    .observing(store.event(
                        &record.id,
                        "native_result_exit_v1",
                        &json!({
                            "version": 1, "frames": result_frame_index,
                            "selected_index": selected_result_index, "exit_code": code,
                        }),
                    ))
                    .await?;
                if let Some(mut result) = final_result {
                    result.outcome.exit_code = code;
                    if code != Some(0) && result.outcome.status == Status::Succeeded {
                        result.outcome.status = Status::Failed;
                        result.outcome.failure_kind = Some("nonzero_exit".into());
                        result.outcome.failure_text = process.diagnostic_tail();
                    }
                    if result.outcome.status == Status::Succeeded && inputs.uncertain_write {
                        result.outcome = Outcome::failure("uncertain_input");
                        result.outcome.exit_code = code;
                        result.outcome.runtime_session_id = session.clone();
                        result.answer = None;
                    }
                    if code == Some(0)
                        && result.outcome.status == Status::Succeeded
                        && result.answer.is_none()
                    {
                        result.outcome.status = Status::Failed;
                        result.outcome.failure_kind = Some("empty_result".into());
                    }
                    return Ok(result);
                }
                let diagnostic = process.diagnostic_tail();
                let kind = if record.request.explicit_finish {
                    "ended_without_finish"
                } else if result_frame_index > 0 {
                    "uncorrelated_result"
                } else if saw_answer {
                    "cut_off"
                } else if diagnostic
                    .as_deref()
                    .is_some_and(|text| result_failure_kind("", Some(text)) == "auth_failed")
                {
                    "auth_failed"
                } else if diagnostic.is_some() {
                    "provider_error"
                } else {
                    "no_answer"
                };
                let mut outcome = Outcome::failure(kind);
                outcome.exit_code = code;
                outcome.runtime_session_id = session;
                outcome.failure_text = diagnostic;
                return Ok(EngineResult {
                    native_failure: None,
                    outcome,
                    answer: None,
                    usage: None,
                });
            }
            Event::Failure(e) => {
                process
                    .observing(flush_assistant(
                        store,
                        &record.id,
                        &mut assistant_redactor,
                        message_id.as_deref(),
                        None,
                    ))
                    .await?;
                let code = process.reap().await;
                process
                    .observing(store.event(
                        &record.id,
                        "native_result_exit_v1",
                        &json!({"version":1,"frames":result_frame_index,
                        "selected_index":selected_result_index,"exit_code":code}),
                    ))
                    .await?;
                let mut outcome = Outcome::failure(e);
                outcome.exit_code = code;
                outcome.failure_text = process.diagnostic_tail();
                return Ok(EngineResult {
                    native_failure: None,
                    outcome,
                    answer: None,
                    usage: None,
                });
            }
        };
        let frame_type = v["type"].as_str();
        let subtype = v["subtype"].as_str();
        let initial = crate::memory_brief::initial_trigger(record);
        if let Some(trigger) = hook.after_init(&v, initial) {
            crate::memory_brief::hook_failed(process, store, record, trigger, "hook_failed").await;
        }
        // SessionStart hooks can report a provisional session ID even on resume.
        if matches!(
            (frame_type, subtype),
            (
                Some("system"),
                Some("hook_started" | "hook_progress" | "hook_response")
            )
        ) {
            continue;
        }
        // Capture every observed result before identity/shape validation can reject it.
        let result_scope = if v.get("type").and_then(Value::as_str) == Some("result") {
            result_frame_index += 1;
            // Closed booleans/counts explain correlation without retaining native IDs.
            let terminal_input = v.get("user_message_uuid").and_then(Value::as_str);
            let correlation_evidence = json!({
                "known_input":terminal_input.map(|id| inputs.sent.contains(id) || inputs.native_context.contains(id)),
                "completed_input":terminal_input.map(|id| inputs.completed.contains(id)),
                "replay_tail_matches":terminal_input.and_then(|id| inputs.replayed.last().map(|last| last == id)),
                "latest_runner_matches":terminal_input.and_then(|id| inputs.replayed.iter().rev()
                    .find(|candidate| inputs.sent.contains(candidate.as_str()))
                    .map(|last| last == id)),
                "replay_count":inputs.replayed.len(),
            });
            let scope = inputs.scope(&v);
            let failed = v.get("is_error").and_then(Value::as_bool) == Some(true)
                || v.get("subtype").and_then(Value::as_str) != Some("success")
                || result_text(&v)
                    .as_deref()
                    .and_then(verify::error_only)
                    .is_some();
            let prior_failed = final_result.as_ref().is_some_and(|result| {
                result.outcome.status == Status::Failed
                    && (result.outcome.failure_kind.as_deref() != Some("ambiguous_result")
                        || !failed)
            });
            let ignored = prior_failed || (scope == ResultScope::Context && !failed);
            let mut metadata = native_result_metadata(result_frame_index, &v, ignored);
            metadata["correlation"] = json!(scope.label());
            metadata["correlation_evidence"] = correlation_evidence;
            process
                .observing(store.event(&record.id, "native_result_frame_v1", &metadata))
                .await?;
            Some(scope)
        } else {
            None
        };
        let pending_owner = native_pending_v2
            .as_ref()
            .map(|(call, input, _)| {
                (
                    call.request.thread_id.as_str(),
                    input.as_str(),
                    call.deadline,
                )
            })
            .or_else(|| {
                native_pending.as_ref().map(|(call, input, _)| {
                    (
                        call.request.thread_id.as_str(),
                        input.as_str(),
                        call.deadline,
                    )
                })
            });
        if let Some((thread, input, deadline)) = pending_owner
            && (owner_frame_samples < 8 || is_owner_ack(&v, thread, input, deadline))
            && let Some(observed) = owner_frame_observation(&v, thread, input, deadline)
        {
            owner_frame_samples += 1;
            let _ = process
                .observing(store.event(&record.id, "native_owner_input_v1", &observed))
                .await;
        }
        // Validate notification ownership before checking or binding the frame session.
        if v.get("type").and_then(Value::as_str) == Some("user")
            && let Err(error) = inputs.replay(&v, session.as_deref())
        {
            let reason = match &error {
                crate::Error::Validation(message) => match message.as_str() {
                    "native user replay has unknown input correlation" => "unknown_input",
                    "native internal notification contract rejected" => "invalid_notification",
                    "native internal notification collides with runner input" => "runner_collision",
                    "native user replay duplicated an input" => "duplicate_input",
                    _ => "contract",
                },
                _ => "contract",
            };
            let _ = process
                .observing(store.event(
                    &record.id,
                    "native_user_replay_refused_v1",
                    &json!({"version":1,"reason":reason}),
                ))
                .await;
            return Err(error);
        }
        if inputs.unread.is_empty() {
            idle_at = None;
        }
        // Only initialization and conversation frames may bind an identity.
        // Partials and quota controls must pass the check before consumption.
        let can_bind = matches!(
            (frame_type, subtype),
            (Some("system"), Some("init")) | (Some("assistant" | "user" | "result"), _)
        );
        let frame_session = v["session_id"].as_str().filter(|s| !s.trim().is_empty());
        let consumed = can_bind
            || matches!(frame_type, Some("stream_event" | "rate_limit_event"))
            || v.pointer("/origin/kind").and_then(Value::as_str) == Some("task-notification");
        let rejects = |expected: &str| frame_session.map_or(consumed, |actual| actual != expected);
        if record.request.explicit_finish
            && session.is_none()
            && record.resume_of_runtime_session_id.is_none()
            && consumed
            && !(can_bind && frame_session.is_some())
        {
            return Err(invalid(
                "explicit run has not established its native session",
            ));
        }
        if record.request.explicit_finish && session.as_deref().is_some_and(rejects) {
            return Err(invalid("explicit run changed its native session"));
        }
        if record
            .resume_of_runtime_session_id
            .as_deref()
            .is_some_and(rejects)
        {
            return Err(invalid("runtime resumed a different native session"));
        }
        // Ordinary fresh runs can receive legacy partials without session IDs.
        if !can_bind
            && (frame_type != Some("stream_event") || frame_session.is_some())
            && session.as_deref().is_some_and(rejects)
        {
            return Err(invalid("native frame changed its session"));
        }
        // Legacy fresh launches may still rebind on authoritative frames.
        if can_bind
            && let Some(s) = frame_session
            && session.as_deref() != Some(s)
        {
            process
                .observing(store.runtime_session(&record.id, s))
                .await?;
            if session.is_some()
                && let Some(root_context) = root_context.as_mut()
            {
                *root_context = crate::claude_subagents::RootContext::default();
            }
            session = Some(s.into());
        }
        // Root observations use the validated session, independently of child tracking.
        if store.bound_attempt().is_some()
            && frame_session.is_some()
            && frame_session == session.as_deref()
            && let Some(root_context) = root_context.as_mut()
            && let Some(sample) = root_context.observe(&v, crate::domain::now())
        {
            let _ = process
                .observing(store.context_sample(&record.id, None, sample))
                .await;
        }
        if let (Some(expected_session), Some(input_id)) =
            (&record.resume_of_runtime_session_id, &initial_input_id)
            && is_resume_ack(&v, expected_session, input_id)
        {
            process
                .observing(store.event_durable(
                    &record.id,
                    "native_resume_accepted",
                    &json!({"session":expected_session,"input_id":input_id}),
                ))
                .await?;
            initial_input_id = None;
        }
        if v.pointer("/origin/kind").and_then(Value::as_str) == Some("task-notification")
            || frame_type == Some("assistant")
            || (frame_type == Some("stream_event")
                && v.pointer("/event/type").and_then(Value::as_str) == Some("message_start"))
        {
            native_idle = false;
            idle_at = None;
            process
                .observing(store.worker_turn(&record.id, false, crate::domain::now()))
                .await?;
        }
        // A main-session compaction boundary: the brief is lost from context
        // and is offered again with the next turn Run sends.
        if frame_type == Some("system")
            && subtype == Some("compact_boundary")
            && v.get("parent_tool_use_id").is_none_or(Value::is_null)
        {
            crate::memory_brief::compaction(process, store, &record.id).await;
        }
        // An owned task-notification ends its background task (idle-health wait source).
        if let Some((task, status)) = crate::background_tasks::finished(&v) {
            process
                .observing(store.event(
                    &record.id,
                    agent_run_store::worker_wait::BACKGROUND_EVENT,
                    &json!({"version":1,"task":task,"state":"finished","status":status}),
                ))
                .await?;
        }
        if record.request.profile == "research" && v["type"] == "system" && v["subtype"] == "init" {
            let _ = process
                .observing(store.event(
                    &record.id,
                    "native_init_inventory_v1",
                    &native_init_inventory(&v),
                ))
                .await;
        }
        // Only top-level protocol frames feed the native signal state.
        signals.observe(&v);
        // Provider API errors of the main loop feed the attempt's provider
        // evidence; repeated identical server errors may end it early.
        if v["parent_tool_use_id"].is_null()
            && let Some(early) = observe_provider_frame(process, store, record, &v).await?
        {
            process
                .observing(flush_assistant(
                    store,
                    &record.id,
                    &mut assistant_redactor,
                    message_id.as_deref(),
                    None,
                ))
                .await?;
            process.input.take();
            let mut outcome = Outcome::failure("provider_error");
            outcome.runtime_session_id = session.clone();
            outcome.failure_text = Some(early);
            return Ok(EngineResult {
                native_failure: None,
                outcome,
                answer: None,
                usage: None,
            });
        }
        // Subagent frames name their parent tool call; task metrics exclude them.
        let parent_tool = v
            .get("parent_tool_use_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let parent_tool = parent_tool.as_deref();
        // Subagent rows are registered before their nested frames are journaled.
        if store.bound_attempt().is_some() {
            let actions = subagents.observe(&v, parent_tool, crate::domain::now());
            if !actions.is_empty() {
                crate::claude_subagents::apply(process, store, &record.id, &mut subagents, actions)
                    .await?;
            }
        }
        match v.get("type").and_then(Value::as_str) {
            Some("stream_event") => {
                let event = &v["event"];
                match event.get("type").and_then(Value::as_str) {
                    Some("message_start") => {
                        process
                            .observing(flush_assistant(
                                store,
                                &record.id,
                                &mut assistant_redactor,
                                message_id.as_deref(),
                                parent_tool,
                            ))
                            .await?;
                        assistant_redactor = process.stream_redactor();
                        // A real message boundary: adopt the native message id
                        // as this message's durable identity, or mint one
                        // bounded producer fallback when the engine omits it.
                        // The fallback is per boundary, never per delta, and
                        // never derived from text equality.
                        message_id = Some(
                            event
                                .pointer("/message/id")
                                .and_then(Value::as_str)
                                .filter(|id| !id.trim().is_empty())
                                .map(str::to_owned)
                                .unwrap_or_else(|| {
                                    fallback_messages += 1;
                                    format!("stream-message-{fallback_messages}")
                                }),
                        );
                        emitted.clear();
                        saw_delta = false;
                    }
                    Some("content_block_start")
                        if event.pointer("/content_block/type").and_then(Value::as_str)
                            == Some("tool_use") =>
                    {
                        let block = &event["content_block"];
                        let native_id = block["id"].as_str().filter(|id| !id.is_empty());
                        let name = block["name"].as_str().map(|name| process.redact(name));
                        if let (Some(id), Some(name)) = (native_id, name.as_ref()) {
                            tool_names.insert(id.to_owned(), name.clone());
                        }
                        process
                            .observing(store.journal_turn(
                                &record.id,
                                "tool_call",
                                "",
                                name.as_deref(),
                                native_id,
                                None,
                                native_turn(message_id.as_deref()),
                                parent_tool,
                            ))
                            .await?;
                    }
                    Some("content_block_delta")
                        if event.pointer("/delta/type").and_then(Value::as_str)
                            == Some("text_delta") =>
                    {
                        if let Some(text) = event.pointer("/delta/text").and_then(Value::as_str) {
                            if emitted.len() + text.len() > verify::MAX_ANSWER {
                                return Err(invalid("stream output exceeds answer bound"));
                            }
                            // Some Claude-compatible providers omit message_start.
                            // Establish identity before the first fragment, then
                            // retain it through a late full-message native id.
                            if message_id.is_none() {
                                fallback_messages += 1;
                                message_id = Some(format!("stream-message-{fallback_messages}"));
                            }
                            saw_delta = true;
                            saw_answer = true;
                            emitted.push_str(text);
                            let safe = assistant_redactor.feed(text);
                            if !safe.is_empty() {
                                process
                                    .observing(store.journal_turn(
                                        &record.id,
                                        "assistant",
                                        &safe,
                                        None,
                                        message_id.as_deref(),
                                        None,
                                        native_turn(message_id.as_deref()),
                                        parent_tool,
                                    ))
                                    .await?;
                            }
                        }
                    }
                    _ => {}
                }
            }
            Some("assistant") => {
                let native_id = v
                    .pointer("/message/id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                    .map(str::to_owned);
                if let Some(content) = v.pointer("/message/content").and_then(Value::as_array) {
                    let mut text = String::new();
                    for block in content {
                        match block.get("type").and_then(Value::as_str) {
                            Some("text") => {
                                let block_text =
                                    block.get("text").and_then(Value::as_str).unwrap_or("");
                                saw_answer |= !block_text.is_empty();
                                text.push_str(block_text);
                            }
                            Some("tool_use") => {
                                if let (Some(id), Some(name)) =
                                    (block["id"].as_str(), block["name"].as_str())
                                {
                                    tool_names.insert(id.to_owned(), process.redact(name));
                                }
                                process
                                    .observing(
                                        store.journal_turn(
                                            &record.id,
                                            "tool_call",
                                            &process.redact(&serde_json::to_string(
                                                block.get("input").unwrap_or(&Value::Null),
                                            )?),
                                            block.get("name").and_then(Value::as_str),
                                            block
                                                .get("id")
                                                .and_then(Value::as_str)
                                                .filter(|id| !id.is_empty()),
                                            None,
                                            native_id
                                                .as_deref()
                                                .or(native_turn(message_id.as_deref())),
                                            parent_tool,
                                        ),
                                    )
                                    .await?;
                            }
                            _ => {}
                        }
                    }
                    // The completion keeps the identity its fragments already
                    // streamed under: a contradictory id in the full event must
                    // not re-identify (and so duplicate) one message. Without
                    // a prior boundary, the full event is itself the boundary:
                    // its native id wins, and an id-less boundary mints one
                    // bounded producer fallback so distinct messages stay
                    // distinct.
                    let identity = if saw_delta {
                        message_id.clone().or(native_id)
                    } else {
                        Some(match native_id {
                            Some(id) => id,
                            None => match message_id.take() {
                                Some(carried) => carried,
                                None => {
                                    fallback_messages += 1;
                                    format!("stream-message-{fallback_messages}")
                                }
                            },
                        })
                    };
                    if saw_delta {
                        if let Some(tail) = text.strip_prefix(&emitted) {
                            let safe = assistant_redactor.feed(tail);
                            if !safe.is_empty() {
                                process
                                    .observing(store.journal_turn(
                                        &record.id,
                                        "assistant",
                                        &safe,
                                        None,
                                        identity.as_deref(),
                                        None,
                                        native_turn(identity.as_deref()),
                                        parent_tool,
                                    ))
                                    .await?;
                            }
                        }
                        process
                            .observing(flush_assistant(
                                store,
                                &record.id,
                                &mut assistant_redactor,
                                identity.as_deref(),
                                parent_tool,
                            ))
                            .await?;
                    } else {
                        process
                            .observing(store.journal_turn(
                                &record.id,
                                "assistant",
                                &process.redact(&text),
                                None,
                                identity.as_deref(),
                                None,
                                native_turn(identity.as_deref()),
                                parent_tool,
                            ))
                            .await?;
                    }
                    saw_delta = false;
                    emitted.clear();
                    assistant_redactor = process.stream_redactor();
                    // The completed message's identity ends with it; the next
                    // message_start establishes the next one.
                    message_id = None;
                }
            }
            Some("user") => {
                if native_pending_v2.as_ref().is_some_and(|(call, input, _)| {
                    is_owner_ack(&v, &call.request.thread_id, input, call.deadline)
                }) {
                    let (call, input, token) = native_pending_v2
                        .take()
                        .expect("checked native replay ownership");
                    let reply = crate::native_owner::finish_v2(
                        process,
                        store,
                        &call.request,
                        &token,
                        "accepted",
                        Some("claude_input"),
                        Some(&input),
                        None,
                    )
                    .await;
                    let unknown = reply.state == "unknown";
                    call.answer(reply);
                    if unknown {
                        native_owner_v2.take();
                        return Err(agent_run_domain::Error::NativeOwnerInputUncertain);
                    }
                }
                if native_pending.as_ref().is_some_and(|(call, input, _)| {
                    is_owner_ack(&v, &call.request.thread_id, input, call.deadline)
                }) {
                    let (call, input, own) = native_pending
                        .take()
                        .expect("checked native replay ownership");
                    let fragments = match &own {
                        Some(own) => own.fragments(process, store, &record.id)?,
                        None => Vec::new(),
                    };
                    let end = crate::native_owner::InputEnd::Accepted {
                        protocol: "claude_input",
                        native_id: &input,
                    };
                    let reply = crate::native_owner::finish_input(
                        process,
                        store,
                        record,
                        &call.request.call_id,
                        own.map(|own| own.command),
                        end,
                        None,
                        fragments,
                    )
                    .await?;
                    native_calls.finish(reply.clone());
                    call.answer(reply);
                }
                if let Some(content) = v.pointer("/message/content").and_then(Value::as_array) {
                    for block in content {
                        if block.get("type").and_then(Value::as_str) == Some("tool_result") {
                            let text = block
                                .get("content")
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                                .unwrap_or_else(|| {
                                    block.get("content").unwrap_or(&Value::Null).to_string()
                                });
                            if block["tool_use_id"]
                                .as_str()
                                .and_then(|id| tool_names.get(id))
                                .is_some_and(|name| name == "mcp__agent_run_worker__finish")
                                && block.get("is_error").and_then(Value::as_bool) != Some(true)
                            {
                                crate::worker_finish::receipt(process, store, record, &text)
                                    .await?;
                            }
                            // A root-level background Bash result starts a task that a later
                            // owned task-notification ends; it is a valid wait source meanwhile.
                            if parent_tool.is_none()
                                && block["tool_use_id"]
                                    .as_str()
                                    .and_then(|id| tool_names.get(id))
                                    .is_some_and(|name| name == "Bash")
                                && block.get("is_error").and_then(Value::as_bool) != Some(true)
                                && let Some(task) = crate::background_tasks::started(&v, &text)
                            {
                                process
                                    .observing(store.event(
                                        &record.id,
                                        agent_run_store::worker_wait::BACKGROUND_EVENT,
                                        &json!({"version":1,"task":task,"state":"started"}),
                                    ))
                                    .await?;
                            }
                            process
                                .observing(
                                    store.journal_turn(
                                        &record.id,
                                        "tool_result",
                                        &process.redact(&text),
                                        block["tool_use_id"]
                                            .as_str()
                                            .and_then(|id| tool_names.get(id))
                                            .map(String::as_str),
                                        block
                                            .get("tool_use_id")
                                            .and_then(Value::as_str)
                                            .filter(|id| !id.is_empty()),
                                        block
                                            .get("is_error")
                                            .and_then(Value::as_bool)
                                            .map(|error| (error, "claude.is_error")),
                                        None,
                                        parent_tool,
                                    ),
                                )
                                .await?;
                        }
                    }
                }
            }
            Some("result") => {
                let scope = result_scope.expect("result metadata was captured");
                legacy_result_seen |= scope == ResultScope::Legacy;
                let mut text = result_text(&v);
                let is_error = match v.get("is_error") {
                    None => false,
                    Some(v) => v
                        .as_bool()
                        .ok_or_else(|| invalid("result is_error must be boolean"))?,
                };
                let subtype = v.get("subtype").and_then(Value::as_str).unwrap_or("");
                let mut outcome = if !is_error && subtype == "success" {
                    Outcome::success(session.clone())
                } else {
                    Outcome::failure(result_failure_kind(subtype, text.as_deref()))
                };
                outcome.runtime_session_id = session.clone();
                if outcome.status == Status::Failed {
                    outcome.failure_text = text.as_deref().map(|value| process.redact(value));
                }
                if let Some(k) = text.as_deref().and_then(verify::error_only) {
                    outcome.status = Status::Failed;
                    outcome.failure_kind = Some(k.into());
                    text = None;
                }
                if text.as_ref().is_some_and(|s| s.len() > verify::MAX_ANSWER) {
                    return Err(invalid("result exceeds answer size bound"));
                }
                let usage = runtime_result_usage(&v);
                if let Some(result) = crate::worker_finish::result(
                    process,
                    store,
                    record,
                    session.clone(),
                    Some(usage.clone()),
                )? {
                    return Ok(result);
                }
                if record.request.explicit_finish && outcome.status == Status::Succeeded {
                    if !inputs.unread.is_empty() {
                        idle_at = Some(
                            tokio::time::Instant::now() + Duration::from_secs(UNREAD_INPUT_SECONDS),
                        );
                        continue;
                    }
                    native_idle = true;
                    process
                        .observing(store.worker_turn(&record.id, true, crate::domain::now()))
                        .await?;
                    continue;
                }
                if record.resume_of_runtime_session_id.is_some()
                    && outcome.runtime_session_id != record.resume_of_runtime_session_id
                {
                    return Err(invalid(
                        "runtime did not confirm the resumed native session",
                    ));
                }
                // Errors are authoritative even in context or otherwise ambiguous frames.
                // No success replaces a failure; a native error can clarify prior ambiguity.
                let prior_failed = final_result.as_ref().is_some_and(|result| {
                    result.outcome.status == Status::Failed
                        && (result.outcome.failure_kind.as_deref() != Some("ambiguous_result")
                            || outcome.status == Status::Succeeded)
                });
                if prior_failed {
                    continue;
                }
                if outcome.status == Status::Succeeded {
                    if scope == ResultScope::Ambiguous
                        || (legacy_result_seen
                            && result_frame_index != 1
                            // An owned native notification is context, never a second
                            // legacy task result. Unknown and repeated terminals still fail.
                            && !(scope == ResultScope::Context
                                && v.get("user_message_uuid").and_then(Value::as_str)
                                    .is_some_and(|id| inputs.native_context.contains(id))))
                    {
                        outcome = Outcome::failure("ambiguous_result");
                        outcome.runtime_session_id = session.clone();
                        text = None;
                    } else if scope == ResultScope::Context {
                        continue;
                    }
                }
                let failed = outcome.status == Status::Failed;
                selected_result_index = Some(result_frame_index);
                final_result = Some(EngineResult {
                    native_failure: signals.terminal().filter(|_| failed),
                    outcome,
                    answer: text
                        .filter(|s| !s.trim().is_empty())
                        .map(|value| process.redact(&value)),
                    usage: Some(usage),
                });
                // Close only after task completion or failure; context acknowledgements
                // cannot end the task. Still drain queued frames and require EOF + exit.
                process.input.take();
            }
            _ => {}
        }
    }
}

/// Records Claude Code provider API error evidence from one top-level
/// frame: `system/api_retry` (one failed call the harness will retry), an
/// assistant frame flagged `is_api_error_message` (the terminal failed call),
/// and the result's `api_error_status`; any other assistant output or a
/// message start ends a streak of identical errors. Each retry is journaled
/// as a content-free `provider_api_retry` event. Returns the failure text
/// when the configured number of identical consecutive server errors was
/// reached and no explicit finish was accepted, so the caller stops the
/// attempt instead of waiting out the harness's retry loop.
async fn observe_provider_frame(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    frame: &Value,
) -> Result<Option<String>> {
    let status = |key: &str| {
        frame[key]
            .as_u64()
            .and_then(|s| u16::try_from(s).ok())
            .filter(|s| (100..=599).contains(s))
    };
    let native = frame["error"]
        .as_str()
        .filter(|e| {
            (1..=40).contains(&e.len()) && e.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
        .map(|e| format!("claude.{e}"));
    match (frame["type"].as_str(), frame["subtype"].as_str()) {
        (Some("system"), Some("api_retry")) => {
            let status = status("error_status");
            let streak =
                process
                    .provider_evidence
                    .api_error(status, native.clone(), crate::domain::now());
            process
                .observing(store.event(
                    &record.id,
                    "provider_api_retry",
                    &json!({
                        "attempt": frame["attempt"].as_u64(),
                        "max_retries": frame["max_retries"].as_u64(),
                        "retry_delay_ms": frame["retry_delay_ms"].as_u64(),
                        "error_status": status,
                        "error": native,
                        "streak": streak,
                    }),
                ))
                .await?;
            if !process
                .provider_evidence
                .should_stop(streak, status, native.as_deref())
                || (record.request.explicit_finish
                    && store.worker_finish_intent(&record.id, false)?.is_some())
            {
                return Ok(None);
            }
            process.provider_evidence.early_stopped = true;
            process
                .observing(store.event(
                    &record.id,
                    "provider_early_stop",
                    &json!({"streak": streak, "error_status": status, "error": native}),
                ))
                .await?;
            let status = status.map_or_else(|| "no HTTP status".into(), |s| format!("HTTP {s}"));
            let native = native.as_deref().unwrap_or("unclassified");
            Ok(Some(format!(
                "Run stopped the attempt after {streak} identical consecutive provider errors ({status}, {native}) instead of waiting for the harness retry loop."
            )))
        }
        (Some("assistant"), _) if frame["is_api_error_message"] == true => {
            process.provider_evidence.api_error(
                status("api_error_status"),
                native,
                crate::domain::now(),
            );
            Ok(None)
        }
        (Some("assistant"), _) => {
            process.provider_evidence.progressed();
            Ok(None)
        }
        (Some("stream_event"), _)
            if frame.pointer("/event/type").and_then(Value::as_str) == Some("message_start") =>
        {
            process.provider_evidence.progressed();
            Ok(None)
        }
        (Some("result"), _) => {
            process
                .provider_evidence
                .terminal(status("api_error_status"), None);
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Hashes a single text block only when it matches the admitted task and native
/// input metadata. The exact Run recovery and explicit-resume prefixes are permitted;
/// other task substitutions remain sendable for compatibility but prove nothing.
fn initial_text_sha256(frame: &Value, record: &Record, logical: &Record) -> Option<String> {
    if frame["type"] != "user" || frame["message"]["role"] != "user" {
        return None;
    }
    let [block] = frame["message"]["content"].as_array()?.as_slice() else {
        return None;
    };
    if block["type"] != "text" {
        return None;
    }
    let text = block["text"].as_str()?;
    if text != record.request.task
        || record.resume_of_runtime_session_id != logical.resume_of_runtime_session_id
    {
        return None;
    }
    let task =
        if logical.parent_agent_id.is_some() && logical.resume_of_runtime_session_id.is_some() {
            text.strip_prefix(crate::continuity::CRASH_RECOVERY_NOTICE)
                .and_then(|suffix| suffix.strip_prefix("\n\n"))
                .unwrap_or(text)
        } else {
            text
        };
    let admitted = &logical.request.task;
    let explicit_resume = logical.request.explicit_finish
        && logical.parent_agent_id.is_some()
        && logical.resume_of_runtime_session_id.is_some()
        && task
            .strip_prefix(agent_run_domain::worker::EXPLICIT_RESUME_BOUNDARY)
            .and_then(|suffix| suffix.strip_prefix("\n\n"))
            == Some(admitted.as_str());
    (text == admitted || task == admitted || explicit_resume)
        .then(|| crate::fs::sha256(text.as_bytes()))
}

/// Only an execution's first attempt may originate its admitted-task proof.
/// Later automatic attempts carry the previous proof, even if their control text
/// happens to equal the admitted task. Unbound legacy streams remain compatible;
/// a provider stream without an attempt cannot originate an attributable proof.
fn first_task_attempt(store: &Persist, logical: &Record) -> Result<bool> {
    match store.bound_attempt() {
        Some(attempt) => Ok(store.conn.query_row(
            "SELECT number=1 FROM attempts WHERE id=? AND agent_id=?",
            rusqlite::params![attempt, logical.id.as_str()],
            |row| row.get(0),
        )?),
        None => Ok(logical
            .identity
            .as_ref()
            .is_none_or(|identity| identity["provider_identity_version"] != 2)),
    }
}

/// Retains only the Python `runtime_result` fields used for durable statistics.
///
/// Values deliberately remain unvalidated JSON here: the store applies the
/// shared numeric/nullability rules after the terminal event is durable.
fn runtime_result_usage(result: &Value) -> Value {
    json!({"duration_ms":result["duration_ms"],"duration_api_ms":result["duration_api_ms"],"num_turns":result["num_turns"],"ttft_ms":result["ttft_ms"],"total_cost_usd":result["total_cost_usd"],"usage":result["usage"]})
}

/// Records only framing facts for a replay or command lifecycle frame.
fn owner_frame_observation(
    frame: &Value,
    thread: &str,
    input: &str,
    deadline: tokio::time::Instant,
) -> Option<Value> {
    let (stage, uuid_field, lifecycle) = match frame["type"].as_str() {
        Some("user") if frame["isReplay"].as_bool() == Some(true) => ("replay", "uuid", None),
        Some("command_lifecycle") => (
            "command_lifecycle",
            "command_uuid",
            Some(match frame["state"].as_str() {
                Some("queued") => "queued",
                Some("started") => "started",
                Some("completed") => "completed",
                _ => "other",
            }),
        ),
        _ => return None,
    };
    Some(json!({
        "stage":stage,
        "uuid_match":frame[uuid_field].as_str() == Some(input),
        "session_match":frame["session_id"].as_str() == Some(thread),
        "lifecycle":lifecycle,
        "remaining_ms":deadline.saturating_duration_since(tokio::time::Instant::now()).as_millis(),
    }))
}

/// Returns content-free write facts after the newline-delimited wake is flushed.
async fn write_owner_input(
    process: &mut Process,
    text: &str,
    id: &str,
    deadline: tokio::time::Instant,
) -> Option<Value> {
    let frame = user_text_frame(text, id);
    let bytes = serde_json::to_vec(&frame).ok()?.len() + 1;
    process.send_before(&frame, deadline).await.ok()?;
    Some(json!({
        "stage":"wake_written",
        "bytes":bytes,
        "written_at":crate::domain::now(),
        "remaining_ms":deadline.saturating_duration_since(tokio::time::Instant::now()).as_millis(),
    }))
}

/// Builds the shared Claude input envelope for a fresh native correlation ID.
fn user_text_frame(text: &str, id: &str) -> Value {
    json!({"type":"user","uuid":id,"message":{"role":"user","content":[{"type":"text","text":text}]}})
}

/// Writes one steering message before `deadline`. The fresh `id` correlates
/// native frames. A partial write can return `false` even if the engine received input.
async fn send_user_text(
    process: &mut agent_run_adapters::io::Process,
    text: &str,
    id: &str,
    deadline: tokio::time::Instant,
) -> bool {
    process
        .send_before(&user_text_frame(text, id), deadline)
        .await
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::{native_result_metadata, result_failure_kind, result_text, runtime_result_usage};
    use serde_json::json;

    /// Controls precede the task; the native init arrives after it as a tripwire.
    #[tokio::test]
    async fn managed_claude_controls_precede_input_and_init_tripwire() {
        use std::collections::{BTreeMap, BTreeSet};
        let allowed = BTreeMap::from([("pool".into(), BTreeSet::from(["pool_get".into()]))]);
        // Claude 2.1.311 acknowledges the identified input before init; only
        // this input's ordered queued/started frames may precede it.
        for (tool, lifecycle, accepted) in [
            ("mcp__pool__pool_get", "", true),
            ("mcp__pool__pool_get", "input:queued,input:started", true),
            ("mcp__pool__pool_get", "input:started", false),
            ("mcp__pool__pool_get", "foreign:queued", false),
            ("mcp__pool__pool_get", "input:started,input:queued", false),
            ("mcp__pool__pool_get", "input:queued,input:queued", false),
            ("mcp__pool__pool_get", "input:completed", false),
            ("Bash", "", false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let script = format!(
                r#"import json,sys
for expected in ['initialize','mcp_status']:
    request=json.loads(sys.stdin.readline())
    assert request['request']=={{'subtype':expected}}
    body={{'commands':[],'agents':[{{'name':'Explore'}}]}} if expected=='initialize' else {{'mcpServers':[{{'name':'pool','status':'connected'}}]}}
    print(json.dumps({{'type':'control_response','response':{{'subtype':'success','request_id':request['request_id'],'response':body}}}}),flush=True)
assert json.loads(sys.stdin.readline())['type']=='user'
open('received','w').write('input')
for item in [x for x in '{lifecycle}'.split(',') if x]:
    command,state=item.split(':')
    print(json.dumps({{'type':'command_lifecycle','command_uuid':command,'state':state,'session_id':'session'}}),flush=True)
print(json.dumps({{'type':'system','subtype':'init','session_id':'session','tools':['{tool}']}}),flush=True)
"#
            );
            let plan = agent_run_adapters::LaunchPlan {
                binary: "/usr/bin/python3".into(),
                args: vec!["-u".into(), "-c".into(), script],
                cwd: dir.path().into(),
                environment: BTreeMap::new(),
                initial_input: None,
            };
            let mut process = agent_run_adapters::io::Process::spawn(&plan).unwrap();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            let init = super::managed_claude_control(
                &mut process,
                "initialize",
                &mut Default::default(),
                deadline,
            )
            .await
            .unwrap();
            let status = super::managed_claude_control(
                &mut process,
                "mcp_status",
                &mut Default::default(),
                deadline,
            )
            .await
            .unwrap();
            let catalogs = allowed.clone();
            agent_run_adapters::managed_role::verify_claude_control_inventory(
                &init,
                &status,
                &allowed,
                &catalogs,
                &agent_run_adapters::managed_role::claude_catalog_digest(&catalogs).unwrap(),
                &agent_run_adapters::managed_role::claude_disallowed_tools(&allowed, &catalogs)
                    .unwrap(),
            )
            .unwrap();
            assert!(!dir.path().join("received").exists());
            process
                .text("{\"type\":\"user\",\"uuid\":\"input\"}\n")
                .await
                .unwrap();
            let result = super::managed_initial_inventory(
                &mut process,
                &allowed,
                "session",
                "input",
                &mut Default::default(),
            )
            .await;
            assert_eq!(result.is_ok(), accepted, "{tool} {lifecycle}");
            assert!(dir.path().join("received").exists());
            if !accepted {
                assert!(process.input.is_none());
            }
            process.input.take();
            assert_eq!(process.reap().await, Some(0));
        }
    }

    /// Live probe of the real managed Claude launch (see `managed_live_probe`):
    /// Run's argv shape for the frozen role, the real Pool catalog discovery and
    /// deny check, then exactly the runner's pre-input preflight and the
    /// `system/init` tripwire against the installed harness. The one user frame
    /// cannot leave the host: `ANTHROPIC_BASE_URL` is a refused loopback port.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "live harness probe; requires AGENT_RUN_LIVE_MANAGED_PROBE"]
    async fn live_managed_claude_qualifies_before_model_input() {
        use agent_run_adapters::managed_role as managed;
        use std::collections::BTreeMap;
        let Some(live) = crate::managed_live_probe::load("claude") else {
            return;
        };
        let (launch_dir, scratch) = (live.path("launch_dir"), live.path("scratch"));
        let launch: serde_json::Value = serde_json::from_slice(
            &std::fs::read(launch_dir.join("provider-launch.json")).unwrap(),
        )
        .unwrap();
        let model = launch["native_model"].as_str().unwrap().to_owned();
        // Run's generated MCP config and settings; only the worker command is
        // replaced by the build under test.
        let mut mcp: serde_json::Value =
            serde_json::from_slice(&std::fs::read(launch_dir.join("mcp/mcp-config.json")).unwrap())
                .unwrap();
        mcp["mcpServers"][agent_run_domain::worker::SERVER_NAME]["command"] =
            live.section["worker"].clone();
        for dir in ["mcp", "config", "work"] {
            std::fs::create_dir_all(scratch.join(dir)).unwrap();
        }
        std::fs::write(
            scratch.join("mcp/mcp-config.json"),
            serde_json::to_vec(&mcp).unwrap(),
        )
        .unwrap();
        std::fs::copy(
            launch_dir.join("settings.json"),
            scratch.join("settings.json"),
        )
        .unwrap();
        // The managed shape of `provider::claude_args`.
        let mut args: Vec<String> = [
            "--print",
            "--output-format",
            "stream-json",
            "--include-partial-messages",
            "--replay-user-messages",
            "--input-format",
            "stream-json",
            "--verbose",
            "--model",
            &model,
            "--permission-mode",
            "default",
            "--setting-sources",
            "",
            "--strict-mcp-config",
            "--settings",
            scratch.join("settings.json").to_str().unwrap(),
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        args.extend(
            managed::claude_tool_arguments(&live.selection.inventory)
                .unwrap()
                .into_iter()
                .filter(|arg| arg != "--strict-mcp-config"),
        );
        args.extend([
            "--mcp-config".into(),
            scratch.join("mcp/mcp-config.json").to_string_lossy().into(),
        ]);
        if let Some(effort) = &live.request.effort {
            args.extend(["--effort".into(), effort.clone()]);
        }
        args.extend([
            "--append-system-prompt".into(),
            live.role.prompt.clone(),
            "--session-id".into(),
            uuid::Uuid::new_v4().to_string(),
        ]);
        let mut environment = BTreeMap::from([
            ("PATH".to_owned(), "/usr/local/bin:/usr/bin:/bin".to_owned()),
            ("HOME".into(), scratch.to_string_lossy().into()),
            (
                "CLAUDE_CONFIG_DIR".into(),
                scratch.join("config").to_string_lossy().into(),
            ),
            ("ANTHROPIC_BASE_URL".into(), "http://127.0.0.1:9".into()),
            (
                "ANTHROPIC_API_KEY".into(),
                "live-probe-no-model-call".into(),
            ),
            ("DISABLE_TELEMETRY".into(), "1".into()),
            ("DISABLE_AUTOUPDATER".into(), "1".into()),
            (
                "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(),
                "1".into(),
            ),
        ]);
        environment.extend(live.worker_environment());
        let harness = live.identity.authority.harness;
        let mut plan = agent_run_adapters::provider::ProviderLaunchPlan {
            launch: agent_run_adapters::LaunchPlan {
                binary: live.config.harnesses[&harness].binary.clone(),
                args,
                cwd: scratch.join("work"),
                environment,
                initial_input: None,
            },
            native_model: model.clone(),
            role: live.role.clone(),
            runtime: agent_run_adapters::provider::runtime(&live.config, harness, &model).unwrap(),
            profile: agent_run_adapters::provider::profile(&live.role),
        };
        // The supervisor's discovery and deny check.
        let catalogs = agent_run_adapters::mcp_catalog::apply_claude_tool_filters(
            &mut plan,
            |_| -> agent_run_adapters::io::PersistFuture { Box::pin(async { Ok(()) }) },
        )
        .await
        .unwrap();
        let expected = managed::claude_disallowed_tools(&live.selection.inventory, &catalogs);
        let deny = plan
            .launch
            .args
            .iter()
            .position(|arg| arg == "--disallowedTools")
            .map(|index| plan.launch.args[index + 1].clone());
        let catalog_sha256 = managed::claude_catalog_digest(&catalogs).unwrap();
        // The runner's preflight, in order.
        let mut process = agent_run_adapters::io::Process::spawn(&plan.launch).unwrap();
        let session = super::managed_claude_session(&plan.launch.args, &live.selection, &catalogs);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut hook = super::BriefHook::new(live.selection.pull_hook.is_some());
        let initialize =
            super::managed_claude_control(&mut process, "initialize", &mut hook, deadline).await;
        let status = super::managed_claude_status_settled(&mut process, &mut hook, deadline).await;
        let reported = match (&initialize, &status, &session) {
            (Ok(initialize), Ok(status), Ok((_, disallowed))) => {
                Some(managed::verify_claude_control_inventory(
                    initialize,
                    status,
                    &live.selection.inventory,
                    &catalogs,
                    &catalog_sha256,
                    disallowed,
                ))
            }
            _ => None,
        };
        let mut init = None;
        if let (Some(Ok(_)), Ok((session, _))) = (&reported, &session) {
            let input = json!({"type":"user","uuid":uuid::Uuid::new_v4().to_string(),"message":{"role":"user","content":[{"type":"text","text":"live probe"}]}});
            process.text(&format!("{input}\n")).await.unwrap();
            init = Some(
                super::managed_initial_inventory(
                    &mut process,
                    &live.selection.inventory,
                    session,
                    input["uuid"].as_str().unwrap(),
                    &mut hook,
                )
                .await,
            );
        }
        process.input.take();
        let _ = process
            .owner
            .cleanup(std::time::Duration::from_secs(2))
            .await;
        process.reap().await;
        fn error<T>(result: &Result<T, crate::Error>) -> Option<String> {
            result.as_ref().err().map(|e| e.to_string())
        }
        let init_frame = init.as_ref().and_then(|result| match result {
            Ok(super::Event::Json(frame)) => Some(frame.clone()),
            _ => None,
        });
        live.write_evidence(&json!({
            "harness": "claude-code",
            "agent_id": live.section["agent_id"],
            "selection_inventory": live.selection.inventory,
            "role_digest": live.selection.role_digest,
            "discovered_catalogs": catalogs,
            "catalog_sha256": catalog_sha256,
            "argv": plan.launch.args,
            "deny_argument_matches_supervisor": expected.as_ref().ok() == deny.as_ref(),
            "session": error(&session),
            "initialize": initialize.as_ref().ok(),
            "initialize_error": error(&initialize),
            "mcp_status": status.as_ref().ok(),
            "mcp_status_error": error(&status),
            "control_inventory": reported.as_ref().map(|r| r.as_ref().ok().cloned()),
            "control_inventory_error": reported.as_ref().and_then(|r| r.as_ref().err().map(|e| e.to_string())),
            "system_init": init_frame,
            "system_init_error": init.as_ref().and_then(|r| r.as_ref().err().map(|e| e.to_string())),
        }));
        assert_eq!(expected.ok(), deny, "supervisor deny check");
        session.unwrap();
        initialize.unwrap();
        status.unwrap();
        reported.expect("control inventory verified").unwrap();
        init.expect("system/init tripwire reached").unwrap();
    }

    /// The real Claude 2.1.311 frames after an identified input (captured by
    /// the live probe) pass the tripwire; another input's frames do not.
    #[tokio::test]
    async fn managed_claude_tripwire_accepts_real_input_acknowledgements() {
        use std::collections::{BTreeMap, BTreeSet};
        let lifecycle: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/managed-native/claude-2.1.311-input-lifecycle.json"
        ))
        .unwrap();
        let init: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/managed-native/claude-2.1.311-system-init.json"
        ))
        .unwrap();
        let mut allowed: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for tool in init["tools"].as_array().unwrap() {
            let (server, name) = tool
                .as_str()
                .unwrap()
                .strip_prefix("mcp__")
                .unwrap()
                .split_once("__")
                .unwrap();
            allowed
                .entry(server.into())
                .or_default()
                .insert(name.into());
        }
        let session = init["session_id"].as_str().unwrap();
        let input = lifecycle[0]["command_uuid"].as_str().unwrap();
        for (input_id, accepted) in [(input, true), ("another-input", false)] {
            let dir = tempfile::tempdir().unwrap();
            let lines: Vec<String> = lifecycle
                .iter()
                .chain([&init])
                .map(|frame| frame.to_string())
                .collect();
            std::fs::write(dir.path().join("frames"), lines.join("\n") + "\n").unwrap();
            let plan = agent_run_adapters::LaunchPlan {
                binary: "/bin/sh".into(),
                args: vec!["-c".into(), "read line; cat frames; read line".into()],
                cwd: dir.path().into(),
                environment: BTreeMap::new(),
                initial_input: None,
            };
            let mut process = agent_run_adapters::io::Process::spawn(&plan).unwrap();
            process.text("{\"type\":\"user\"}\n").await.unwrap();
            let result = super::managed_initial_inventory(
                &mut process,
                &allowed,
                session,
                input_id,
                &mut Default::default(),
            )
            .await;
            assert_eq!(result.is_ok(), accepted);
            process.input.take();
            process.reap().await;
        }
    }

    #[tokio::test]
    async fn managed_claude_rejects_unsolicited_or_mismatched_control_before_input() {
        use std::collections::BTreeMap;
        for frame in [
            r#"{"type":"control_request","request_id":"foreign","request":{"subtype":"permission"}}"#,
            r#"{"type":"control_response","response":{"subtype":"success","request_id":"wrong","response":{}}}"#,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let script = format!(
                "read line; printf '%s\\n' '{}'; if read line; then touch sent; fi",
                frame
            );
            let plan = agent_run_adapters::LaunchPlan {
                binary: "/bin/sh".into(),
                args: vec!["-c".into(), script],
                cwd: dir.path().into(),
                environment: BTreeMap::new(),
                initial_input: None,
            };
            let mut process = agent_run_adapters::io::Process::spawn(&plan).unwrap();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            assert!(
                super::managed_claude_control(
                    &mut process,
                    "initialize",
                    &mut Default::default(),
                    deadline,
                )
                .await
                .is_err()
            );
            assert!(process.input.is_none());
            assert_eq!(process.reap().await, Some(0));
            assert!(!dir.path().join("sent").exists());
        }
    }

    #[test]
    fn managed_claude_argv_pins_session_and_no_native_tools() {
        use std::collections::{BTreeMap, BTreeSet};
        let selection = agent_run_adapters::managed_role::Selection {
            host_id: "host".into(),
            role_digest: "a".repeat(64),
            inventory: BTreeMap::from([("pool".into(), BTreeSet::from(["pool_get".into()]))]),
            bridge_hook: agent_run_config::config::Hook {
                event: "PreToolUse".into(),
                command: vec!["/fixture/bridge-hook".into()],
                matcher: Some("mcp__pool__.*".into()),
            },
            pull_hook: None,
            codex: None,
        };
        let mut args =
            agent_run_adapters::managed_role::claude_tool_arguments(&selection.inventory).unwrap();
        let catalogs = BTreeMap::from([(
            "pool".into(),
            BTreeSet::from(["pool_get".into(), "pool_start_batch".into()]),
        )]);
        let denied = agent_run_adapters::managed_role::claude_disallowed_tools(
            &selection.inventory,
            &catalogs,
        )
        .unwrap();
        let index = args
            .iter()
            .position(|arg| arg == "--disallowedTools")
            .unwrap()
            + 1;
        args[index] = denied.clone();
        args.extend([
            "--setting-sources".into(),
            "".into(),
            "--mcp-config".into(),
            "/fixture".into(),
            "--session-id".into(),
            "native-session".into(),
        ]);
        assert_eq!(
            super::managed_claude_session(&args, &selection, &catalogs).unwrap(),
            ("native-session".to_owned(), denied)
        );
        let mut unsafe_args = args.clone();
        unsafe_args.push("--tools=Bash".into());
        assert!(super::managed_claude_session(&unsafe_args, &selection, &catalogs).is_err());
        unsafe_args = args.clone();
        unsafe_args.push("--bare".into());
        assert!(super::managed_claude_session(&unsafe_args, &selection, &catalogs).is_err());
        unsafe_args = args.clone();
        unsafe_args[index] = agent_run_adapters::managed_role::CLAUDE_DISALLOWED_TOOLS.into();
        assert!(super::managed_claude_session(&unsafe_args, &selection, &catalogs).is_err());
    }

    /// Exercise the actual managed runner and writer against a fake CLI that
    /// emits init only after user input. No external provider is contacted.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_claude_runner_qualifies_only_after_control_and_init_tripwire() {
        use agent_run_domain::{attempt_binding::Incarnation, domain::AgentId};
        use std::collections::{BTreeMap, BTreeSet};
        for mode in [
            "ok",
            "pending",
            "lifecycle",
            "bad-lifecycle",
            "catalog",
            "bad-status",
            "bad-init",
            "bad-extra",
            "bad-digest",
            "session-hook",
            "bad-session-hook",
            "bad-other-hook",
            "bad-second-hook",
            "bad-unmatched-hook",
            "failed-hook",
            "silent-hook",
            "unanswered-hook",
            "late-hook",
            "bad-hung-hook",
            "after-init-hook",
            "after-init-failed-hook",
            "compact-failed-hook",
        ] {
            let home = tempfile::tempdir().unwrap();
            let root = home.path().canonicalize().unwrap();
            let script = r#"import json,sys,time
mode=sys.argv[1]
names=['initialize']+['mcp_status']*(3 if mode=='pending' else 1)
def hook(subtype,hook_id,event,source='startup'):
    frame={'type':'system','subtype':subtype,'hook_id':hook_id,'hook_event':event,'hook_name':event+':'+source,'session_id':'provisional'}
    if subtype=='hook_response':
        code=1 if mode=='failed-hook' or mode=='after-init-failed-hook' or source=='compact' else 0
        frame.update(exit_code=code,outcome='error' if code else 'success')
    print(json.dumps(frame),flush=True)
for index,name in enumerate(names):
    req=json.loads(sys.stdin.readline())
    if index==0 and mode.endswith('-hook') and mode!='silent-hook':
        event='Stop' if mode=='bad-other-hook' else 'SessionStart'
        hook('hook_started','h1',event)
        if mode=='bad-second-hook': hook('hook_started','h2',event)
        if mode=='bad-hung-hook': sys.exit(0)
        if mode not in ('unanswered-hook','late-hook','after-init-hook','after-init-failed-hook'):
            hook('hook_response','h2' if mode=='bad-unmatched-hook' else 'h1',event)
    status='failed' if mode=='bad-status' else 'pending' if index<len(names)-1 else 'connected'
    body={'commands':[],'agents':[{'name':'Explore'}]} if name=='initialize' else {'mcpServers':[{'name':'pool','status':status}]}
    if name=='mcp_status' and mode in ('catalog','bad-extra','bad-digest'):
        tools=['pool_get','pool_start_batch']+(['pool_start_agent'] if mode=='bad-extra' else [])
        body['mcpServers'][0]['tools']=[{'name':tool} for tool in tools]
    print(json.dumps({'type':'control_response','response':{'subtype':'success','request_id':req['request_id'],'response':body}}),flush=True)
line=sys.stdin.readline()
if line:
    open('model-input','w').write('received')
    if mode=='late-hook': hook('hook_response','h1','SessionStart')
    if mode in ('lifecycle','bad-lifecycle'):
        command=json.loads(line)['uuid'] if mode=='lifecycle' else 'foreign'
        for state in ['queued','started']:
            print(json.dumps({'type':'command_lifecycle','command_uuid':command,'state':state,'session_id':'native'}),flush=True)
    tool='Bash' if mode=='bad-init' else 'mcp__pool__pool_get'
    print(json.dumps({'type':'system','subtype':'init','session_id':'native','tools':[tool]}),flush=True)
    if mode.startswith('after-init-'): hook('hook_response','h1','SessionStart')
    if mode=='compact-failed-hook':
        hook('hook_started','h2','SessionStart','compact')
        hook('hook_response','h2','SessionStart','compact')
    print(json.dumps({'type':'result','subtype':'error_during_execution','is_error':True,'session_id':'native','result':'synthetic'}),flush=True)
    time.sleep(1)
"#;
            let selection = agent_run_adapters::managed_role::Selection {
                host_id: "host".into(),
                role_digest: "b".repeat(64),
                inventory: BTreeMap::from([("pool".into(), BTreeSet::from(["pool_get".into()]))]),
                bridge_hook: agent_run_config::config::Hook {
                    event: "PreToolUse".into(),
                    command: vec!["/fixture/bridge-hook".into()],
                    matcher: Some("mcp__pool__.*".into()),
                },
                // Only a launch that carries the memory brief's hook may
                // report it before the first control reply.
                pull_hook: (mode.ends_with("-hook") && mode != "bad-session-hook").then(|| {
                    agent_run_config::config::Hook {
                        event: "SessionStart".into(),
                        command: vec!["/fixture/bridge-hook".into()],
                        matcher: None,
                    }
                }),
                codex: None,
            };
            // As discovered from a real Pool: the deny complement is not empty.
            let catalogs = BTreeMap::from([(
                "pool".into(),
                BTreeSet::from(["pool_get".into(), "pool_start_batch".into()]),
            )]);
            let digest = if mode == "bad-digest" {
                "0".repeat(64)
            } else {
                agent_run_adapters::managed_role::claude_catalog_digest(&catalogs).unwrap()
            };
            let mut args: Vec<String> = vec!["-u".into(), "-c".into(), script.into(), mode.into()];
            args.extend(
                agent_run_adapters::managed_role::claude_tool_arguments(&selection.inventory)
                    .unwrap(),
            );
            let deny = args
                .iter()
                .position(|arg| arg == "--disallowedTools")
                .unwrap()
                + 1;
            args[deny] = agent_run_adapters::managed_role::claude_disallowed_tools(
                &selection.inventory,
                &catalogs,
            )
            .unwrap();
            args.extend([
                "--setting-sources".into(),
                "".into(),
                "--mcp-config".into(),
                "/fixture".into(),
                "--session-id".into(),
                "native".into(),
            ]);
            let plan = agent_run_adapters::LaunchPlan {
                binary: "/usr/bin/python3".into(),
                args: args.clone(),
                cwd: root.clone(),
                environment: BTreeMap::new(),
                initial_input: None,
            };
            let mut process = agent_run_adapters::io::Process::spawn(&plan).unwrap();
            let brief = agent_run_config::provider_config::MemoryBrief {
                delivery: agent_run_config::provider_config::BriefDelivery::Bridge,
                pull_generation: Some(8),
                ..Default::default()
            };
            process.memory_brief = agent_run_adapters::memory_brief::State::new(Some(&brief));
            let leader = process.owner.leader.as_ref().unwrap().clone();
            let kernel = agent_run_platform::process::kernel_incarnation(&leader).unwrap();
            let incarnation = Incarnation {
                host_id: "host".into(),
                boot_id: kernel.boot_id,
                pid_namespace_inode: kernel.pid_namespace_inode,
                uid: kernel.uid,
                pid: kernel.pid,
                start_ticks: kernel.start_ticks,
            };
            let mut db = agent_run_store::fixture::initialize(&root).unwrap();
            let id = AgentId::new();
            let attempt = format!("{}:1", id.as_str());
            let launch = uuid::Uuid::new_v4().to_string();
            let request:crate::domain::StartRequest = serde_json::from_value(json!({"runtime":"fixture","model":"model","profile":"managed","task":"task","workdir":root,"explicit_finish":true})).unwrap();
            let identity = json!({"provider_identity_version":2,"provider_config":{"managed_attempt_binding":{"enabled":true,"role_name":"managed","host_id":"host"}},"authority":{"profile":"managed","harness":"claude-code","role_payload":{"config_revision":"b".repeat(64)}}});
            db.conn.execute("INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,status,created_at,config_revision,root_agent_id,sequence,identity_json) VALUES(?,'fixture','model','managed','task','task',?,?,'running',1,'cfg',?,1,?)",rusqlite::params![id.as_str(),root.to_string_lossy(),serde_json::to_string(&request).unwrap(),id.as_str(),identity.to_string()]).unwrap();
            db.conn.execute("INSERT INTO attempts(id,agent_id,number,state,adapter_state_json,created_at,phase,ownership_active,process_identity,process_birth_time) VALUES(?,?,1,'running','{}',1,'spawning',1,?,?)",rusqlite::params![attempt,id.as_str(),leader.token,leader.birth]).unwrap();
            db.conn.execute("INSERT INTO worker_capabilities(attempt_id,token_sha256,created_at) VALUES(?,?,1)",rusqlite::params![attempt,"f".repeat(64)]).unwrap();
            db.conn.execute("INSERT INTO worker_lifecycle(attempt_id,phase,transition_at) VALUES(?,'running',1)",[&attempt]).unwrap();
            db.conn.execute("INSERT INTO attempt_launches(spawn_key,execution_id,sequence,attempt_id,launch_id,state,boot_id,pid_namespace_inode,uid,pid,start_ticks) VALUES(?,?,1,?,?,'bound',?,?,?,?,?)",rusqlite::params![attempt,id.as_str(),attempt,launch,incarnation.boot_id,incarnation.pid_namespace_inode,incarnation.uid,incarnation.pid,incarnation.start_ticks]).unwrap();
            let record = db.get(&id).unwrap();
            let prep = crate::writer_test_harness::prepare_supervisor(&mut db, &id);
            drop(db);
            let writer = crate::writer_test_harness::Harness::start(&root);
            let mut persist = writer.supervisor(&root, prep, &id).await;
            let input = json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":"task"}]}}).to_string();
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                super::run_managed(
                    &mut process,
                    &mut persist,
                    &record,
                    &record,
                    Some(&input),
                    &selection,
                    &"c".repeat(64),
                    &args,
                    &catalogs,
                    &digest,
                ),
            )
            .await
            .unwrap();
            let accepted = !mode.starts_with("bad-");
            assert_eq!(result.is_ok(), accepted, "{mode}");
            let failures: Vec<String> = persist
                .conn
                .prepare("SELECT data_json FROM events WHERE agent_id=? AND kind='memory_brief_v1' AND json_extract(data_json,'$.outcome')='failed'")
                .unwrap()
                .query_map([id.as_str()], |row| row.get(0))
                .unwrap()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
            let failed = matches!(
                mode,
                "failed-hook"
                    | "silent-hook"
                    | "unanswered-hook"
                    | "after-init-failed-hook"
                    | "compact-failed-hook"
                    // The preflight failed with the hook started but unanswered.
                    | "bad-hung-hook"
                    | "bad-second-hook"
                    | "bad-unmatched-hook"
            );
            let trigger = if mode == "compact-failed-hook" {
                "compaction"
            } else {
                "start"
            };
            assert_eq!(failures.len(), usize::from(failed), "{mode}");
            for data in failures {
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&data).unwrap(),
                    json!({"version":1,"delivery":"bridge","trigger":trigger,"outcome":"failed",
                        "bytes":0,"reason":"hook_failed","pull_generation":8}),
                    "{mode}"
                );
            }
            assert_eq!(
                root.join("model-input").exists(),
                accepted || matches!(mode, "bad-init" | "bad-lifecycle"),
                "{mode}"
            );
            let drift: Option<String> = persist
                .conn
                .query_row(
                    "SELECT data_json FROM events WHERE agent_id=? AND kind='managed_native_drift_v1'",
                    [id.as_str()],
                    |row| row.get(0),
                )
                .ok();
            assert_eq!(
                drift.map(|data| serde_json::from_str::<serde_json::Value>(&data).unwrap()["mcp_status_tools"]["pool"].clone()),
                accepted.then(|| json!(if mode == "catalog" { "catalog" } else { "omitted" })),
                "{mode}"
            );
            let qualified: bool = persist
                .conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM attempt_role_qualifications WHERE attempt_id=?)",
                    [&attempt],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(qualified, accepted, "{mode}");
            if !accepted {
                assert!(process.input.is_none());
            }
            let _ = process
                .owner
                .cleanup(std::time::Duration::from_secs(2))
                .await;
            process.reap().await;
        }
    }

    /// A resume is acknowledged only by the matching native session and input.
    #[test]
    fn resume_ack_requires_matching_native_replay() {
        let frame = json!({"type":"user","isReplay":true,"uuid":"input","session_id":"session"});
        assert!(super::is_resume_ack(&frame, "session", "input"));
        assert!(!super::is_resume_ack(&frame, "other", "input"));
        assert!(!super::is_resume_ack(&frame, "session", "other"));
        let mut missing = frame;
        missing["isReplay"] = json!(false);
        assert!(!super::is_resume_ack(&missing, "session", "input"));
    }

    #[test]
    fn claude_owner_v2_requires_exact_replay_session_uuid_and_deadline() {
        let now = tokio::time::Instant::now();
        let frame = json!({"type":"user","isReplay":true,"uuid":"input","session_id":"session"});
        assert!(super::is_owner_ack(
            &frame,
            "session",
            "input",
            now + std::time::Duration::from_secs(1)
        ));
        assert!(!super::is_owner_ack(
            &frame,
            "other",
            "input",
            now + std::time::Duration::from_secs(1)
        ));
        assert!(!super::is_owner_ack(
            &frame,
            "session",
            "other",
            now + std::time::Duration::from_secs(1)
        ));
        assert!(!super::is_owner_ack(
            &frame,
            "session",
            "input",
            now - std::time::Duration::from_millis(1)
        ));
        let mut no_replay = frame;
        no_replay["isReplay"] = json!(false);
        assert!(!super::is_owner_ack(
            &no_replay,
            "session",
            "input",
            now + std::time::Duration::from_secs(1)
        ));
    }

    /// Runner replays retain task/steering authority and reject unknown or repeated results.
    #[test]
    fn result_inputs_correlate_tasks_context_and_coalesced_steering() {
        use super::{ResultInputs, ResultScope};
        let mut inputs = ResultInputs::default();
        inputs.sent("task".into(), true);
        inputs.sent("context".into(), false);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"context"}), None)
            .unwrap();
        assert!(inputs.scope(&json!({"user_message_uuid":"context"})) == ResultScope::Context);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"task"}), None)
            .unwrap();
        assert!(inputs.scope(&json!({"user_message_uuid":"task"})) == ResultScope::Task);
        assert!(inputs.scope(&json!({"user_message_uuid":"task"})) == ResultScope::Ambiguous);
        let mut inputs = ResultInputs::default();
        inputs.sent("task".into(), true);
        inputs.sent("note".into(), false);
        for id in ["task", "note"] {
            inputs
                .replay(&json!({"isReplay":true,"uuid":id}), None)
                .unwrap();
        }
        assert!(inputs.scope(&json!({"user_message_uuid":"note"})) == ResultScope::Task);
        assert!(inputs.scope(&json!({"user_message_uuid":"task"})) == ResultScope::Ambiguous);
        let mut inputs = ResultInputs::default();
        inputs.sent("old".into(), true);
        inputs.sent("steer".into(), true);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"old"}), None)
            .unwrap();
        assert!(inputs.scope(&json!({"user_message_uuid":"old"})) == ResultScope::Context);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"steer"}), None)
            .unwrap();
        assert!(inputs.scope(&json!({"user_message_uuid":"steer"})) == ResultScope::Task);
        assert!(inputs.scope(&json!({"user_message_uuid":"unknown"})) == ResultScope::Ambiguous);
        assert!(inputs.scope(&json!({})) == ResultScope::Ambiguous);
        assert!(ResultInputs::default().scope(&json!({})) == ResultScope::Legacy);
        let mut single = ResultInputs::default();
        single.sent("only".into(), true);
        assert!(single.scope(&json!({})) == ResultScope::Legacy);
        single.sent("note".into(), false);
        assert!(single.scope(&json!({})) == ResultScope::Ambiguous);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"steer"}), None)
            .unwrap();
        assert!(inputs.scope(&json!({})) == ResultScope::Ambiguous);
        assert!(
            inputs
                .replay(&json!({"isReplay":true,"uuid":"unknown"}), None)
                .is_err()
        );
        let mut duplicate = ResultInputs::default();
        duplicate.sent("known".into(), true);
        duplicate
            .replay(&json!({"isReplay":true,"uuid":"known"}), None)
            .unwrap();
        assert!(
            duplicate
                .replay(&json!({"isReplay":true,"uuid":"known"}), None)
                .is_err()
        );
    }

    /// Native CLI notifications coalesce with a task without replacing its authority.
    #[test]
    fn native_background_notification_keeps_task_correlation() {
        use super::{ResultInputs, ResultScope};
        let mut inputs = ResultInputs::default();
        inputs.sent("task".into(), true);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"task"}), None)
            .unwrap();
        let notification = json!({
            "type":"user","isReplay":true,
            "uuid":"c0454a3f-7d83-4e18-bd6d-8b6a7d369490",
            "session_id":"session","parent_tool_use_id":null,
            "origin":{"kind":"task-notification","producer":"session-task","runId":"background-task"},
            "message":{"role":"user","content":"background command completed"}
        });
        inputs
            .replay(&notification, Some("session"))
            .expect("native background replay");
        assert!(
            inputs.scope(&json!({
                "user_message_uuid":"c0454a3f-7d83-4e18-bd6d-8b6a7d369490"
            })) == ResultScope::Task
        );
    }

    /// A terminal may name the most recent runner input after trailing native context.
    #[test]
    fn task_uuid_can_end_a_native_notification_batch() {
        use super::{ResultInputs, ResultScope};
        let mut inputs = ResultInputs::default();
        inputs.sent("task".into(), true);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"task"}), None)
            .unwrap();
        inputs
            .replay(
                &native_notification("c0454a3f-7d83-4e18-bd6d-8b6a7d369490"),
                Some("session"),
            )
            .unwrap();
        assert!(inputs.scope(&json!({"user_message_uuid":"task"})) == ResultScope::Task);
    }

    /// Produces the CLI's owned-session text notification shape; IDs stay test-local.
    fn native_notification(id: &str) -> serde_json::Value {
        json!({"type":"user","isReplay":true,"uuid":id,
            "session_id":"session","parent_tool_use_id":null,
            "origin":{"kind":"task-notification","producer":"session-task"},
            "message":{"role":"user","content":"PRIVATE_NOTIFICATION_TEXT"}})
    }

    /// Notification-only results cannot certify or replace a task or accept a duplicate UUID.
    #[test]
    fn native_notifications_are_context_without_task_authority() {
        use super::{ResultInputs, ResultScope};
        let mut inputs = ResultInputs::default();
        inputs.sent("task".into(), true);
        inputs
            .replay(&json!({"isReplay":true,"uuid":"task"}), None)
            .unwrap();
        assert!(inputs.scope(&json!({"user_message_uuid":"task"})) == ResultScope::Task);
        for id in [
            "c0454a3f-7d83-4e18-bd6d-8b6a7d369490",
            "cd077b95-90f8-43e1-a5cc-2f32a6820e72",
        ] {
            let frame = native_notification(id);
            inputs.replay(&frame, Some("session")).unwrap();
            assert!(inputs.scope(&json!({"user_message_uuid":id})) == ResultScope::Context);
            assert!(inputs.replay(&frame, Some("session")).is_err());
            assert!(inputs.scope(&json!({"user_message_uuid":id})) == ResultScope::Ambiguous);
        }
        assert!(inputs.scope(&json!({})) == ResultScope::Ambiguous);
        assert!(inputs.scope(&json!({"user_message_uuid":"task"})) == ResultScope::Ambiguous);
    }

    /// Only exact native metadata on the owned session admits a new contextual UUID.
    #[test]
    fn native_notifications_reject_spoofed_unowned_and_malformed_frames() {
        use super::ResultInputs;
        let valid = native_notification("c0454a3f-7d83-4e18-bd6d-8b6a7d369490");
        let mut malformed = Vec::new();
        for (key, value) in [
            ("type", json!("assistant")),
            ("uuid", json!("PRIVATE_UUID")),
            (
                "origin",
                json!({"kind":"task-notification","producer":"foreign"}),
            ),
            (
                "origin",
                json!({"kind":"task-notification","producer":"session-task","extra":true}),
            ),
            ("origin", json!({"kind":"prompt","producer":"session-task"})),
            ("origin", json!("task-notification")),
            (
                "origin",
                json!({"kind":"task-notification","producer":"session-task","runId":false}),
            ),
            (
                "origin",
                json!({"kind":"task-notification","producer":"session-task","runId":""}),
            ),
            (
                "origin",
                json!({"kind":"task-notification","producer":"session-task","runId":"x".repeat(129)}),
            ),
            ("session_id", json!("foreign")),
            ("session_id", json!(null)),
            ("parent_tool_use_id", json!("foreign")),
            (
                "message",
                json!({"role":"assistant","content":"PRIVATE_NOTIFICATION_TEXT"}),
            ),
            (
                "message",
                json!({"role":"user","content":[{"type":"tool_result","content":"PRIVATE_NOTIFICATION_TEXT"}]}),
            ),
        ] {
            let mut frame = valid.clone();
            frame[key] = value;
            malformed.push(frame);
        }
        let mut missing_origin = valid.clone();
        missing_origin.as_object_mut().unwrap().remove("origin");
        malformed.push(missing_origin);
        for frame in malformed {
            let error = ResultInputs::default()
                .replay(&frame, Some("session"))
                .unwrap_err();
            assert!(!error.to_string().contains("PRIVATE"));
        }
        assert!(ResultInputs::default().replay(&valid, None).is_err());
        let mut collision = ResultInputs::default();
        collision.sent(valid["uuid"].as_str().unwrap().into(), true);
        assert!(collision.replay(&valid, Some("session")).is_err());

        // Notification-like text on an ordinary unknown replay confers no authority.
        let mut text_only = valid.clone();
        text_only.as_object_mut().unwrap().remove("origin");
        assert!(
            ResultInputs::default()
                .replay(&text_only, Some("session"))
                .is_err()
        );
        // Origin metadata without an actual replay never registers a contextual result.
        let mut not_replayed = valid;
        not_replayed["isReplay"] = json!(false);
        let mut inputs = ResultInputs::default();
        inputs.replay(&not_replayed, Some("session")).unwrap();
        assert!(inputs.native_context.is_empty());
    }

    /// Both terminal forms cover the latest steer; an older ID consumes no task authority.
    #[test]
    fn native_notification_batch_preserves_latest_steering() {
        use super::{ResultInputs, ResultScope};
        let id = "c0454a3f-7d83-4e18-bd6d-8b6a7d369490";
        for (terminal, expected) in [
            ("steer", ResultScope::Task),
            (id, ResultScope::Task),
            ("old", ResultScope::Ambiguous),
        ] {
            let mut inputs = ResultInputs::default();
            inputs.sent("old".into(), true);
            inputs.sent("steer".into(), true);
            for id in ["old", "steer"] {
                inputs
                    .replay(&json!({"isReplay":true,"uuid":id}), None)
                    .unwrap();
            }
            let mut frame = native_notification(id);
            frame["message"]["content"] = json!([{"type":"text","text":"notice"}]);
            inputs.replay(&frame, Some("session")).unwrap();
            assert!(inputs.scope(&json!({"user_message_uuid":terminal})) == expected);
            if expected == ResultScope::Task {
                assert!(
                    inputs.scope(&json!({"user_message_uuid":"steer"})) == ResultScope::Ambiguous
                );
            } else {
                assert!(!inputs.completed.contains("steer"));
                assert_eq!(inputs.task.as_deref(), Some("steer"));
            }
        }
    }

    /// Result diagnostics retain types/counts but omit every supplied content field.
    #[test]
    fn result_metadata_is_content_free_and_preserves_zero_counters() {
        let frame = json!({"subtype":"success","is_error":false,"result":"é秘密",
            "structured_output":{"secret":"OUTPUT_SECRET"},"num_turns":0,"duration_ms":0,
            "session_id":"SESSION_SECRET","prompt":"PROMPT_SECRET","environment":{"x":"ENV_SECRET"}});
        let metadata = native_result_metadata(2, &frame, true);
        assert_eq!(metadata["index"], 2);
        assert_eq!(metadata["result_type"], "string");
        assert_eq!(metadata["result_bytes"], "é秘密".len());
        assert_eq!(metadata["structured_output_type"], "object");
        assert_eq!(metadata["num_turns"], 0);
        assert_eq!(metadata["duration_ms"], 0.0);
        assert_eq!(metadata["ignored"], true);
        let encoded = metadata.to_string();
        for forbidden in [
            "é秘密",
            "OUTPUT_SECRET",
            "SESSION_SECRET",
            "PROMPT_SECRET",
            "ENV_SECRET",
        ] {
            assert!(!encoded.contains(forbidden));
        }
        assert!(encoded.len() < 4096);
        let malformed = native_result_metadata(
            1,
            &json!({"subtype":"UNKNOWN_SECRET","is_error":"ERROR_SECRET"}),
            false,
        );
        assert_eq!(malformed["subtype"], "unrecognized");
        assert_eq!(malformed["result_type"], "missing");
        assert!(malformed["is_error"].is_null() && malformed["num_turns"].is_null());
        assert!(!malformed.to_string().contains("SECRET"));
    }

    /// Mirrors `tests/test_claude_stream.py::StreamDecoderTests::test_result_with_error_subtype_is_terminal_and_marked_as_error`.
    #[test]
    fn classifies_auth_markers_before_misleading_success_subtypes() {
        assert_eq!(
            result_failure_kind("success", Some("OAuth token has expired")),
            "auth_failed"
        );
    }

    /// Mirrors `tests/test_claude_stream.py::StreamDecoderTests::test_finalize_distinguishes_no_answer_from_cut_off_answer`.
    /// Mirrors `tests/test_claude_stream.py::StreamDecoderTests::test_finalize_after_clean_terminal_returns_same_metadata_and_does_not_recount`.
    #[test]
    fn classifies_max_turns_and_generic_terminal_errors() {
        assert_eq!(result_failure_kind("error_max_turns", None), "max_turns");
        assert_eq!(result_failure_kind("success", None), "engine_error");
    }

    // GLM deliberately uses the Claude-family stream runner; this Rust-internal
    // assertion keeps its provider response and authentication failure classes
    // coupled to the shared classifier. No Python test isolates this call path.
    #[test]
    fn glm_uses_claude_response_and_failure_classification() {
        assert_eq!(
            result_text(&json!({"result": "ready"})),
            Some("ready".into())
        );
        assert_eq!(
            result_failure_kind("success", Some("OAuth token has expired")),
            "auth_failed"
        );
        assert_eq!(
            result_failure_kind("error_during_execution", Some("provider rejected request")),
            "runtime_failed"
        );
    }

    /// Mirrors `tests/test_claude_stream.py::TerminalEventDataTests::test_bounded_event_excludes_result_text_and_session_id`.
    /// Mirrors `tests/test_claude_stream.py::TerminalEventDataTests::test_event_with_usage_is_actually_json_serializable`.
    #[test]
    fn runtime_result_usage_retains_python_timing_and_cache_shape() {
        let usage = runtime_result_usage(&json!({
            "duration_ms": 100,
            "duration_api_ms": 75.5,
            "ttft_ms": 12.5,
            "num_turns": 2,
            "total_cost_usd": 0.01,
            "usage": {"input_tokens": 10, "cache_read_input_tokens": 5}
        }));
        assert_eq!(usage["duration_api_ms"], 75.5);
        assert_eq!(usage["ttft_ms"], 12.5);
        assert_eq!(usage["usage"]["cache_read_input_tokens"], 5);
    }

    /// Mirrors `tests/test_claude_stream.py::StreamDecoderTests::test_blank_and_malformed_lines_warn_without_raising`.
    /// Mirrors `tests/test_claude_stream.py::StreamDecoderTests::test_assistant_text_and_tool_use_become_messages`.
    /// Mirrors `tests/test_claude_stream.py::StreamDecoderTests::test_tool_result_becomes_message`.
    /// Mirrors `tests/test_claude_stream.py::StreamDecoderTests::test_system_event_redacts_secret_looking_fields`.
    /// Native terminal helpers preserve legacy single-result text semantics.
    #[test]
    fn terminal_helpers_preserve_single_terminal_contract() {
        assert_eq!(
            result_text(&json!({"result": "answer"})),
            Some("answer".into())
        );
        assert_eq!(
            result_text(&json!({"structured_output": {"answer": true}})),
            Some(r#"{"answer":true}"#.into())
        );
        assert_eq!(
            result_failure_kind("error_during_execution", Some("boom")),
            "runtime_failed"
        );
    }

    /// Safe inventory receipts are complete only for recognized tool names;
    /// raw private payloads and unknown tool-name canaries never enter the JSON.
    #[test]
    fn research_init_inventory_is_closed_and_content_free() {
        let data = super::native_init_inventory(
            &serde_json::json!({"tools":["WebSearch","WebFetch","mcp__agent_run_worker__save_report"],"session_id":"SOURCE_SECRET","environment":"SOURCE_SECRET"}),
        );
        assert_eq!(data["complete"], true);
        assert!(!data.to_string().contains("SOURCE_SECRET"));
        let unknown = super::native_init_inventory(
            &serde_json::json!({"tools":["WebSearch","SOURCE_SECRET"]}),
        );
        assert_eq!(unknown["complete"], false);
        assert_eq!(unknown["unknown_count"], 1);
        assert!(!unknown.to_string().contains("SOURCE_SECRET"));
        assert_eq!(
            super::native_init_inventory(&serde_json::json!({}))["complete"],
            false
        );
    }
}
