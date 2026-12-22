//! Per-attempt handling of the project memory brief.
//!
//! With `[memory_brief] delivery = "bridge"` Agent Bridge delivers the brief
//! through the worker's `SessionStart` hook and this module only records that
//! the path was delegated. The rest describes the legacy `run` delivery, which
//! is removed once every deployment has switched.
//!
//! Run already owns each worker's native input (Claude Code stream-json stdin,
//! Codex app-server `turn/start`/`turn/steer`), so the brief rides on input Run
//! sends anyway: appended to the initial input at start or resume, and to the
//! next steering or wake turn after a native compaction. A compaction never
//! starts a turn by itself, so an idle worker is not woken for the brief.
//! Every decision is recorded as a content-free `memory_brief_v1` event; a
//! failed fetch or event write never fails the run.

use crate::{domain::AgentId, persist::Persist, state::Record};
use agent_run_adapters::{
    io::Process,
    memory_brief::{EVENT, State, Trigger},
};

/// Start for a fresh native session, resume for a continued one.
pub(crate) fn initial_trigger(record: &Record) -> Trigger {
    if record.resume_of_runtime_session_id.is_some() {
        Trigger::Resume
    } else {
        Trigger::Start
    }
}

/// Decides the brief for `trigger`, records the decision and returns the
/// delimited block to append, if any. The engine stays observed meanwhile.
pub(crate) async fn take(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    trigger: Trigger,
) -> Option<String> {
    let mut state = std::mem::take(&mut process.memory_brief);
    let decision = process
        .observing(state.decide(trigger, &record.request.workdir))
        .await;
    process.memory_brief = state;
    let decision = decision?;
    let _ = process
        .observing(store.event(&record.id, EVENT, &decision.event()))
        .await;
    decision.block
}

/// Durably records that the launch's brief hook failed or cannot run
/// (`reason`, see [`State::hook_failure`]). The brief is not delivered another
/// way and the run continues.
pub(crate) async fn hook_failed(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    reason: &str,
) {
    if let Some(event) = process
        .memory_brief
        .hook_failure(initial_trigger(record), reason)
    {
        let _ = process
            .observing(store.event_durable(&record.id, EVENT, &event))
            .await;
    }
}

/// Marks an observed native compaction; the first mark before the next turn
/// records a pending event, or a delegated one when Bridge delivers.
pub(crate) async fn compaction(process: &mut Process, store: &mut Persist, id: &AgentId) {
    if let Some(event) = process.memory_brief.note_compaction() {
        let _ = process.observing(store.event(id, EVENT, &event)).await;
    }
}

/// Appends the pending post-compaction brief to the text of the next turn.
/// Without a pending compaction the text is returned unchanged.
pub(crate) async fn with_pending(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    text: &str,
) -> String {
    if !process.memory_brief.pending() {
        return text.to_owned();
    }
    match take(process, store, record, Trigger::Compaction).await {
        Some(block) => append(text, &block),
        None => text.to_owned(),
    }
}

/// The input text followed by the delimited brief block.
pub(crate) fn append(text: &str, block: &str) -> String {
    format!("{text}\n\n{block}")
}

/// Configures the attempt's brief from frozen provider configuration and, for
/// Run delivery, fetches the initial brief before the engine is spawned.
/// Blocking for at most the configured timeout; any failure is retained as a
/// skip.
pub(crate) fn prepare(
    config: &agent_run_config::provider_config::MemoryBrief,
    workdir: &std::path::Path,
) -> State {
    let mut state = State::new(Some(config));
    state.prefetch(workdir);
    state
}
