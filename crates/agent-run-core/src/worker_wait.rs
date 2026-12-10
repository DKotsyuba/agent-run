//! Broker side of the worker `wait` tool: pid admission against the worker's
//! own process tree, declaration, and the low-frequency wake sampler.

use crate::{Error, Result, broker_writer::BROKER_BUDGET, service::Service};
use agent_run_domain::{
    error::invalid,
    storage::WriteAuthority,
    worker::{WaitRequest, WorkerToolCall},
};
use agent_run_platform::process::watch::{self, Observation};
use agent_run_store::{
    ops::{DeclareWorkerWait, SettleWorkerWaits},
    process_watches::captured_member,
    worker_wait::{WaitOutcome, WaitSettlement, wait_authority},
};
use serde_json::Value;

/// Refusal shown for any pid that cannot be tied to this worker. It names no
/// process fact, so it cannot be used to probe other users' processes.
fn foreign_pid() -> Error {
    invalid(
        "wait pid must be a live process in your own process tree; wait without pid or use timeout_seconds",
    )
}

/// Validate, admit the pid (if any) and record one declared wait.
pub(crate) async fn declare(service: &Service, call: WorkerToolCall) -> Result<Value> {
    let request = WaitRequest::decode(call.input.clone())?;
    let max_wait = service
        .current_provider_config()
        .map_or(7200, |(config, _)| config.worker_wait.max_wait_seconds);
    let at = crate::domain::now();
    let identity = match request.pid {
        None => None,
        Some(pid) => {
            let preflight = call.clone();
            Some(
                service
                    .read(move |store| {
                        let leader = wait_authority(store.conn(), &preflight, at)?;
                        // Same user as the worker's root process, whatever user runs the broker.
                        let uid = watch::capture(&leader).map_err(|_| foreign_pid())?.uid;
                        let admitted =
                            match captured_member(store.conn(), &preflight.attempt_id, pid)? {
                                Some(captured) => {
                                    watch::admit_captured(&leader, &captured, uid, None)
                                }
                                None => watch::admit(&leader, pid, uid, None),
                            };
                        admitted.map_err(|_| foreign_pid())
                    })
                    .await?,
            )
        }
    };
    service
        .lane("workers")?
        .local_as(
            WriteAuthority::Worker {
                execution: call.run_id.clone(),
                attempt: call.attempt_id.clone(),
            },
            DeclareWorkerWait {
                execution: call.run_id,
                attempt: call.attempt_id,
                token: call.token,
                request,
                identity,
                max_wait_seconds: max_wait,
                at,
            },
            BROKER_BUDGET,
        )
        .await
}

impl Service {
    /// Observe every declared wait once: a watched process that exited or a
    /// passed deadline settles into exactly one native wake. Polling reads
    /// `/proc` only, outside the writer; the durable events survive a restart.
    pub async fn wait_tick(&self) -> Result<usize> {
        let at = crate::domain::now();
        let settled = self
            .read(move |store| {
                let mut settled = Vec::new();
                for due in store.waits_due()? {
                    let exited = due.wait.identity.as_ref().is_some_and(|identity| {
                        matches!(
                            watch::poll(identity),
                            Observation::Exited | Observation::HostReboot
                        )
                    });
                    let outcome = if exited {
                        Some(WaitOutcome::Exited)
                    } else if at >= due.wait.deadline {
                        Some(WaitOutcome::Timeout)
                    } else {
                        None
                    };
                    if let Some(outcome) = outcome {
                        settled.push(WaitSettlement {
                            execution: due.execution,
                            attempt: due.attempt,
                            wait_id: due.wait.id,
                            outcome,
                        });
                    }
                }
                Ok(settled)
            })
            .await?;
        if settled.is_empty() {
            return Ok(0);
        }
        let count = settled.len();
        self.lane("health")?
            .local(SettleWorkerWaits { settled, at }, BROKER_BUDGET)
            .await?;
        Ok(count)
    }
}
