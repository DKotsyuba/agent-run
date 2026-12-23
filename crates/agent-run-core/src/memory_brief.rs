//! Per-attempt records of the project memory brief.
//!
//! Agent Bridge delivers the brief through the worker's `SessionStart` hook.
//! Run never fetches or sends one; it only records that the path was delegated,
//! that the hook failed and that a compaction happened, as content-free
//! `memory_brief_v1` events. A failed event write never fails the run.

use crate::{domain::AgentId, persist::Persist, state::Record};
use agent_run_adapters::{
    io::Process,
    memory_brief::{EVENT, Trigger},
};

/// Start for a fresh native session, resume for a continued one.
pub(crate) fn initial_trigger(record: &Record) -> Trigger {
    if record.resume_of_runtime_session_id.is_some() {
        Trigger::Resume
    } else {
        Trigger::Start
    }
}

/// Records who delivers the brief of this launch's first turn. The engine stays
/// observed meanwhile.
pub(crate) async fn delegated(process: &mut Process, store: &mut Persist, record: &Record) {
    if let Some(event) = process.memory_brief.decide(initial_trigger(record)) {
        let _ = process
            .observing(store.event(&record.id, EVENT, &event))
            .await;
    }
}

/// Durably records that the launch's brief hook failed or cannot run
/// (`reason`, see [`State::hook_failure`]). The brief is not delivered another
/// way and the run continues.
///
/// [`State::hook_failure`]: agent_run_adapters::memory_brief::State::hook_failure
pub(crate) async fn hook_failed(
    process: &mut Process,
    store: &mut Persist,
    record: &Record,
    trigger: Trigger,
    reason: &str,
) {
    if let Some(event) = process.memory_brief.hook_failure(trigger, reason) {
        let _ = process
            .observing(store.event_durable(&record.id, EVENT, &event))
            .await;
    }
}

/// Records the first observed native compaction of the attempt.
pub(crate) async fn compaction(process: &mut Process, store: &mut Persist, id: &AgentId) {
    if let Some(event) = process.memory_brief.note_compaction() {
        let _ = process.observing(store.event(id, EVENT, &event)).await;
    }
}
