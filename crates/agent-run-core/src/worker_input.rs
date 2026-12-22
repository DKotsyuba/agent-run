//! Broker side of instructions that Agent Bridge delivers to live workers.
//!
//! The supervisor freezes an instruction in its command row and the carrier
//! stores the result of the native write. This pass does the rest: it publishes
//! the frozen event and ends instructions the carrier will never report. It
//! never writes to a worker. [`fix_route`] is the supervisor's part at launch.

use crate::{
    Result, broker_writer::BROKER_BUDGET, delivery::bridge, persist::Persist, service::Service,
};
use agent_run_adapters::{io::Process, native_owner, redact::plain_text};
use agent_run_config::{
    config::{BridgeDelivery, WorkerInput},
    provider_config::ProviderConfig,
};
use agent_run_domain::domain::{AgentId, now};
use agent_run_store::{
    ops::UpdateInput,
    worker_input::{
        BridgeEnd, HandedInput, InputChange, InputDelivery, InputKind, InputTarget, InputWait,
        OpenInput, OpenWrite, ROUTE_EVENT, Route, open_inputs, route, subject,
    },
};
use bridge_sdk::{
    ClientError,
    bridge_protocol::{AttemptState, CustodyState, DeliveryState, EventStatus},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    os::unix::net::UnixStream,
    path::Path,
    time::{Duration, Instant},
};

/// Reads the input setting for a launch from the current configuration.
///
/// A system route, whose configuration is not in `home`, and an unreadable
/// current configuration use the snapshot `frozen` at admission.
pub(crate) fn setting(home: &Path, frozen: &ProviderConfig, system_route: bool) -> WorkerInput {
    let current = (!system_route)
        .then(|| ProviderConfig::load(home).ok())
        .flatten();
    let config = current.as_ref().map_or(frozen, |(config, _)| config);
    config
        .delivery
        .bridge
        .as_ref()
        .map_or(WorkerInput::Direct, |bridge| bridge.worker_input)
}

/// Fixes how instructions reach an execution and prepares its launch environment.
///
/// Call after [`crate::native_owner::configure`], which leaves the owner socket
/// settings only on launches that can have a carrier. The first launch records the
/// route; a relaunch of the same execution keeps it whatever `setting` says.
pub(crate) async fn fix_route(
    store: &mut Persist,
    execution: &AgentId,
    setting: WorkerInput,
    managed: bool,
    environment: &mut BTreeMap<String, String>,
) -> Result<Route> {
    let carrier = !managed
        && native_owner::SETTINGS
            .iter()
            .all(|key| environment.contains_key(*key));
    let route = match route(&store.conn, execution)? {
        Some(route) => route,
        None => {
            let route = match (setting, carrier) {
                (WorkerInput::Direct, _) => Route::Direct,
                (WorkerInput::Bridge, true) => Route::Bridge,
                (WorkerInput::Bridge, false) => Route::DirectNoCarrier,
            };
            store
                .event_durable(execution, ROUTE_EVENT, &json!({"route":route.as_str()}))
                .await?;
            route
        }
    };
    if route == Route::Bridge && carrier {
        environment.insert(
            native_owner::FEATURES.into(),
            native_owner::ACTIVE_INPUT.into(),
        );
    }
    Ok(route)
}

/// Whether Bridge delivers every instruction of this execution.
pub(crate) fn bridged(store: &Persist, execution: &AgentId) -> Result<bool> {
    Ok(route(&store.conn, execution)? == Some(Route::Bridge))
}

/// Hands one claimed instruction with its final text to Bridge delivery.
///
/// From here only Bridge delivers it, through the owner socket or a hook. The
/// kind and expiry come from the command's `payload`. A text made by a service
/// loses its control characters, which Bridge does not carry. An orchestrator's
/// text is never changed; if Bridge cannot carry it, the command ends as refused.
pub(crate) async fn hand_over(
    process: &mut Process,
    store: &mut Persist,
    execution: &AgentId,
    command: i64,
    payload: &Value,
    text: &str,
) -> Result<()> {
    let (kind, expires_at_ms) = subject(payload)?;
    let plain;
    let text = if kind == InputKind::Steer {
        text
    } else {
        plain = plain_text(text);
        &plain
    };
    process
        .observing(store.hand_over_command(execution, command, kind, text, expires_at_ms))
        .await?;
    Ok(())
}

/// Time between two Bridge status reads of one instruction.
const STATUS_INTERVAL: Duration = Duration::from_secs(5);

/// Time for which the broker asks Bridge about an instruction of an ended
/// execution before it ends the instruction as unknown.
const END_BUDGET: Duration = Duration::from_secs(600);

/// Repeated broker pass over the open instructions of Bridge launches.
///
/// Every durable fact is in the store, so a new value continues after a restart.
#[derive(Default)]
pub struct InputBroker {
    /// Last status read or publication per open command.
    checked: HashMap<i64, Instant>,
    /// First pass that got no end from Bridge, per command of an ended execution.
    ending: HashMap<i64, Instant>,
    /// Instructions ended as unknown whose scope Bridge has not retired yet.
    /// Retiring it keeps them out of a later execution of the same session.
    unretired: Vec<(HandedInput, InputTarget)>,
}

/// What one pass did with one instruction.
enum Step {
    /// Nothing changed.
    Unchanged,
    /// The store takes this change.
    Change(InputChange),
}

impl InputBroker {
    /// Publishes and ends open instructions, oldest first; returns the number changed.
    ///
    /// One steer per execution is open at Bridge at a time, so steers keep their
    /// order. Bridge failures leave an instruction open and are not errors here;
    /// after one the pass makes no further Bridge calls. Store errors end it.
    pub async fn tick(&mut self, service: &Service) -> Result<usize> {
        let open = service.read(|store| open_inputs(store.conn())).await?;
        self.checked
            .retain(|command, _| open.iter().any(|input| input.command == *command));
        self.ending
            .retain(|command, _| self.checked.contains_key(command));
        if open.is_empty() && self.unretired.is_empty() {
            return Ok(0);
        }
        let config = service
            .current_provider_config()
            .ok()
            .and_then(|(config, _)| config.delivery.bridge);
        let mut pass = Pass {
            service,
            config,
            bridge_down: false,
        };
        while let Some((input, target)) = self.unretired.last() {
            if pass.status(input, target, true).await?.is_none() {
                break;
            }
            self.unretired.pop();
        }
        let mut busy: HashSet<AgentId> = HashSet::new();
        let mut changed = 0;
        for mut input in open {
            let steer = input
                .input
                .as_ref()
                .is_some_and(|handed| handed.kind == InputKind::Steer);
            let queued = steer && busy.contains(&input.execution);
            let settled = self
                .advance(&mut pass, &mut input, queued, &mut changed)
                .await?;
            if steer && !settled {
                busy.insert(input.execution);
            }
        }
        Ok(changed)
    }

    /// Moves one instruction as far as it gets now; returns whether it is over.
    async fn advance(
        &mut self,
        pass: &mut Pass<'_>,
        open: &mut OpenInput,
        queued: bool,
        changed: &mut usize,
    ) -> Result<bool> {
        loop {
            let step = self.step(pass, open, queued).await?;
            let Step::Change(change) = step else {
                return Ok(false);
            };
            let settles = matches!(change, InputChange::Settle(_));
            let progress = match &change {
                InputChange::Delivery(delivery) => delivery.waiting.is_none(),
                InputChange::Settle(_) => false,
            };
            let applied = pass.store(open, change.clone()).await?;
            *changed += usize::from(applied);
            if settles || !applied {
                return Ok(settles && applied);
            }
            if let (InputChange::Delivery(delivery), Some(input)) = (change, &mut open.input) {
                input.delivery = delivery;
            }
            if !progress {
                return Ok(false);
            }
        }
    }

    /// Decides the next change of one instruction and does its Bridge call.
    async fn step(&mut self, pass: &mut Pass<'_>, open: &OpenInput, queued: bool) -> Result<Step> {
        let settle = |end| Ok(Step::Change(InputChange::Settle(end)));
        match open.write {
            OpenWrite::Live => return Ok(Step::Unchanged),
            OpenWrite::Lost => return settle(BridgeEnd::Unknown),
            OpenWrite::None => {}
        }
        let Some(input) = &open.input else {
            return settle(BridgeEnd::NotDelivered);
        };
        let expired = input
            .expires_at_ms
            .is_some_and(|at| at <= (now() * 1_000.) as u64);
        let Some(target) = &input.delivery.target else {
            // Without a target the event was never published.
            if open.terminal {
                return settle(BridgeEnd::NotDelivered);
            }
            if expired {
                return settle(BridgeEnd::Expired);
            }
            if queued {
                return Ok(Step::Unchanged);
            }
            return Ok(match pass.target(&open.execution).await? {
                Ok(target) => Step::Change(InputChange::Delivery(InputDelivery {
                    target: Some(target),
                    ..Default::default()
                })),
                Err(waiting) => wait(input, waiting),
            });
        };
        if !input.delivery.accepted && !open.terminal && !expired {
            // Until custody the session or the credential may still change.
            let current = match pass.target(&open.execution).await? {
                Ok(current) => current,
                Err(waiting) => return Ok(wait(input, waiting)),
            };
            if current != *target {
                // An earlier publication may have arrived without its reply.
                let Some(status) = pass.status(input, target, false).await? else {
                    return Ok(wait(input, InputWait::BridgeUnavailable));
                };
                let accepted = status.is_some();
                return Ok(Step::Change(InputChange::Delivery(InputDelivery {
                    target: Some(if accepted { target.clone() } else { current }),
                    accepted,
                    waiting: None,
                })));
            }
            if !pass.publish(input, target).await? {
                return Ok(wait(input, InputWait::BridgeUnavailable));
            }
            self.checked.insert(open.command, Instant::now());
            return Ok(Step::Change(InputChange::Delivery(InputDelivery {
                target: Some(target.clone()),
                accepted: true,
                waiting: None,
            })));
        }
        if self
            .checked
            .get(&open.command)
            .is_some_and(|at| at.elapsed() < STATUS_INTERVAL)
        {
            return Ok(Step::Unchanged);
        }
        self.checked.insert(open.command, Instant::now());
        let status = pass.status(input, target, open.terminal).await?;
        let answered = status.is_some();
        if let Some(end) = status.and_then(|event| bridge_end(event.as_ref(), input, open.terminal))
        {
            return settle(end);
        }
        let ending = open
            .terminal
            .then(|| *self.ending.entry(open.command).or_insert_with(Instant::now));
        if ending.is_none_or(|since| since.elapsed() < END_BUDGET) {
            return Ok(Step::Unchanged);
        }
        if !answered {
            self.unretired.push((input.clone(), target.clone()));
        }
        settle(BridgeEnd::Unknown)
    }
}

/// Records why an instruction waits, unless that is already recorded.
fn wait(input: &HandedInput, waiting: InputWait) -> Step {
    if input.delivery.waiting == Some(waiting) {
        return Step::Unchanged;
    }
    Step::Change(InputChange::Delivery(InputDelivery {
        waiting: Some(waiting),
        ..input.delivery.clone()
    }))
}

/// Reads the end of an instruction from Bridge's status, or `None` while it is open.
///
/// The caller asks only when no carrier recorded a write. For an ended execution
/// the scope is retired, so an event Bridge has not invoked is never delivered.
fn bridge_end(
    status: Option<&EventStatus>,
    input: &HandedInput,
    terminal: bool,
) -> Option<BridgeEnd> {
    let Some(status) = status else {
        // Bridge confirmed custody earlier and lost the event with its evidence.
        if input.delivery.accepted {
            return Some(BridgeEnd::Unknown);
        }
        return Some(if terminal {
            BridgeEnd::NotDelivered
        } else {
            BridgeEnd::Expired
        });
    };
    let undelivered = match status.custody_state {
        CustodyState::Expired if input.expires_at_ms.is_some() => BridgeEnd::Expired,
        _ => BridgeEnd::NotDelivered,
    };
    match status.delivery.delivery {
        DeliveryState::Accepted => Some(BridgeEnd::NativeReply),
        DeliveryState::HookSubmitted => Some(BridgeEnd::HookSubmitted),
        DeliveryState::Refused => Some(undelivered),
        DeliveryState::Review => Some(BridgeEnd::Unknown),
        DeliveryState::Disposed => Some(match status.delivery.attempt_state {
            None
            | Some(AttemptState::Reserved | AttemptState::KnownUnsent | AttemptState::Closed) => {
                undelivered
            }
            Some(_) => BridgeEnd::Unknown,
        }),
        DeliveryState::Unhanded => {
            (terminal || status.custody_state != CustodyState::Pending).then_some(undelivered)
        }
        DeliveryState::Reserved => terminal.then_some(undelivered),
        // The harness that held it has ended with the execution.
        DeliveryState::Held => terminal.then_some(BridgeEnd::Unknown),
        DeliveryState::Invoking => None,
    }
}

/// Bridge and store access of one pass.
struct Pass<'a> {
    /// Broker service that owns the store.
    service: &'a Service,
    /// Current Bridge deployment; `None` when it is not configured.
    config: Option<BridgeDelivery>,
    /// Bridge did not answer in this pass.
    bridge_down: bool,
}

impl Pass<'_> {
    /// Commits one change; false when the instruction no longer takes it.
    async fn store(&self, open: &OpenInput, change: InputChange) -> Result<bool> {
        self.service
            .lane("delivery")?
            .local(
                UpdateInput {
                    execution: open.execution.clone(),
                    command_id: open.command,
                    change,
                },
                BROKER_BUDGET,
            )
            .await
    }

    /// Runs one blocking Bridge call; `None` when Bridge gave no usable answer.
    async fn call<T: Send + 'static>(
        &mut self,
        call: impl FnOnce(&BridgeDelivery) -> std::result::Result<T, ClientError> + Send + 'static,
    ) -> Result<Option<T>> {
        let Some(config) = self.config.clone().filter(|_| !self.bridge_down) else {
            return Ok(None);
        };
        match tokio::task::spawn_blocking(move || call(&config))
            .await
            .map_err(|_| crate::Error::Runtime("Bridge call task failed".into()))?
        {
            Ok(value) => Ok(Some(value)),
            Err(error) => {
                self.bridge_down = matches!(error, ClientError::Transport { .. });
                Ok(None)
            }
        }
    }

    /// Finds where to send an instruction of a running execution.
    async fn target(
        &mut self,
        execution: &AgentId,
    ) -> Result<std::result::Result<InputTarget, InputWait>> {
        let owner = self
            .call(|config| {
                let owner = bridge::owner(config)?;
                // Tells an unreachable Bridge from a session it does not know.
                Ok(UnixStream::connect(&config.registration_socket)
                    .is_ok()
                    .then_some(owner))
            })
            .await?
            .flatten();
        let Some(owner) = owner else {
            return Ok(Err(InputWait::BridgeUnavailable));
        };
        let (service, id) = (self.service.clone(), execution.clone());
        let address = tokio::task::spawn_blocking(move || service.worker_address(&id))
            .await
            .map_err(|_| crate::Error::Runtime("worker address task failed".into()))??;
        Ok(match address {
            Some(address) => Ok(InputTarget { owner, address }),
            None => Err(InputWait::WaitingForSession),
        })
    }

    /// Publishes the frozen event; true once Bridge confirms custody. A lost
    /// reply is false, and the next pass publishes the identical event again.
    async fn publish(&mut self, input: &HandedInput, target: &InputTarget) -> Result<bool> {
        let intent = bridge::input_intent(input, target)?;
        Ok(self
            .call(move |config| bridge::publish(config, &intent, false))
            .await?
            .is_some())
    }

    /// Reads the event's status after retiring its scope if the execution ended.
    /// The outer `None` means Bridge gave no usable answer.
    async fn status(
        &mut self,
        input: &HandedInput,
        target: &InputTarget,
        retire: bool,
    ) -> Result<Option<Option<EventStatus>>> {
        let intent = bridge::input_intent(input, target)?;
        self.call(move |config| bridge::event_status(config, &intent, retire))
            .await
    }
}

#[cfg(test)]
mod tests;
