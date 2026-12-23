//! Broker side of instructions that Agent Bridge delivers to live workers.
//!
//! The supervisor freezes an instruction in its command row and the carrier
//! stores the result of the native write. This pass does the rest: it publishes
//! the frozen event and ends instructions the carrier will never report. It
//! never writes to a worker. `fix_route` is the supervisor's part at launch.

use crate::{
    Result, broker_writer::BROKER_BUDGET, delivery::bridge, persist::Persist, service::Service,
};
use agent_run_adapters::{io::Process, native_owner, redact::plain_text, supervised_session};
use agent_run_config::{
    config::{BridgeDelivery, WorkerInput},
    provider_config::ProviderConfig,
};
use agent_run_domain::{
    Error, HarnessId,
    bridge::BridgeOwner,
    domain::{AgentId, now},
};
use agent_run_store::{
    ops::UpdateInput,
    worker_input::{
        BridgeEnd, HandedInput, InputChange, InputDelivery, InputKind, InputTarget, InputWait,
        OpenInput, OpenWrite, ROUTE_EVENT, Route, SCOPE_RETIRED_EVENT, bridge_launches,
        bridge_setting, open_inputs, route, scope, scope_retirement, subject, unretired_scopes,
    },
};
use bridge_sdk::{
    ClientError,
    bridge_protocol::{AttemptState, CustodyState, DeliveryState, EventStatus},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
    time::{Duration, Instant},
};

/// What a launch without a recorded route may use for instructions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Setting {
    /// Bridge delivers them.
    Bridge,
    /// The configuration does not set Bridge up to deliver them.
    Unconfigured,
    /// The launch identity was frozen with a Run-delivered memory brief, which
    /// only input that Run writes carries, so Bridge cannot deliver it.
    FrozenBrief,
}

/// Whether the frozen settings ask Run to add a memory brief to this worker's
/// input, which only a lineage frozen before Bridge took over can have. OpenCode
/// workers receive no brief.
pub(crate) fn frozen_brief(frozen: &ProviderConfig, harness: HarnessId) -> bool {
    harness != HarnessId::OpenCode && frozen.memory_brief.run_delivers()
}

/// Why `execution`, or a continuation of it, gets no worker when its frozen
/// settings keep the brief on Run.
pub(crate) fn frozen_brief_refusal(execution: &AgentId) -> Error {
    Error::Unsupported(format!(
        "bridge_required: agent {execution} was launched with a memory brief that Run writes itself ([memory_brief] delivery = \"run\"), which Agent Bridge cannot deliver to a continuation; start a new run whose task references agent {execution} (its answer, transcript and workdir stay readable)"
    ))
}

/// Whether `harness` is configured to tell Bridge the sessions of its workers:
/// a `bridge-hook`, or the Bridge lifecycle plugin of OpenCode.
pub(crate) fn registers_session(config: &ProviderConfig, harness: HarnessId) -> bool {
    match harness {
        HarnessId::OpenCode => config
            .delivery
            .bridge
            .as_ref()
            .is_some_and(|bridge| bridge.opencode_plugin.is_some()),
        _ => config.harnesses.get(&harness).is_some_and(|harness| {
            harness
                .hooks
                .iter()
                .flat_map(|hook| &hook.command)
                .any(|part| {
                    Path::new(part)
                        .file_name()
                        .is_some_and(|name| name == "bridge-hook")
                })
        }),
    }
}

/// Whether the harness environment names both native owner settings.
pub(crate) fn owner_configured(config: &ProviderConfig, harness: HarnessId) -> bool {
    let variables = config
        .harnesses
        .get(&harness)
        .and_then(|harness| harness.environment.as_ref())
        .and_then(|name| config.environments.get(name))
        .map(|environment| &environment.variables);
    native_owner::SETTINGS
        .iter()
        .all(|key| variables.is_some_and(|variables| variables.contains_key(*key)))
}

/// Why a new run is refused without a Bridge deployment.
const UNCONFIGURED_REFUSAL: &str = "bridge_required: every run receives instructions (steer, restart warnings), and only Agent Bridge delivers them: configure [delivery.bridge] with observation_token_file";

/// Why an execution that an earlier release put on a direct route gets no worker.
fn direct_route_refusal(execution: &AgentId) -> Error {
    Error::Unsupported(format!(
        "bridge_required: agent {execution} was launched by an earlier release that wrote its instructions itself, which Run no longer does; continue it with resume or start a new run that references it (its answer and transcript stay readable)"
    ))
}

/// Refuses a new execution whose instructions Bridge could not deliver, before
/// anything is admitted.
///
/// `current` is the configuration in force and `launch` the one the worker runs
/// with, which a continuation froze earlier. A `supervised` launch, research-only
/// or managed, needs no hooks: its supervisor registers the session and asks
/// Bridge for that before the spawn (see [`fix_route`]).
///
/// # Errors
/// [`Error::Unsupported`] that names the missing Bridge requirement.
pub(crate) fn require_bridge(
    current: &ProviderConfig,
    launch: &ProviderConfig,
    harness: HarnessId,
    supervised: bool,
) -> Result<()> {
    if current
        .delivery
        .bridge
        .as_ref()
        .is_none_or(|bridge| bridge.worker_input != WorkerInput::Bridge)
    {
        return Err(Error::Unsupported(UNCONFIGURED_REFUSAL.into()));
    }
    let name = harness.as_str();
    if !owner_configured(launch, harness) {
        return Err(Error::Unsupported(format!(
            "bridge_required: Agent Bridge cannot reach workers of harness {name}: set {} in its environment",
            native_owner::SETTINGS.join(" and ")
        )));
    }
    if !supervised && !registers_session(launch, harness) {
        let missing = match harness {
            HarnessId::OpenCode => "delivery.bridge.opencode_plugin",
            _ => "a bridge-hook hook",
        };
        return Err(Error::Unsupported(format!(
            "bridge_required: Agent Bridge would not learn the sessions of harness {name} workers: configure {missing}"
        )));
    }
    Ok(())
}

/// Reads the input setting for a launch of `execution` from the current
/// configuration.
///
/// A system route, whose configuration is not in `home`, and an unreadable
/// current configuration use the setting recorded at admission.
///
/// # Errors
/// The recorded setting cannot be read.
pub(crate) fn setting(
    conn: &Connection,
    execution: &AgentId,
    home: &Path,
    frozen: &ProviderConfig,
    harness: HarnessId,
    system_route: bool,
) -> Result<Setting> {
    if frozen_brief(frozen, harness) {
        return Ok(Setting::FrozenBrief);
    }
    let current = (!system_route)
        .then(|| ProviderConfig::load(home).ok())
        .flatten();
    let bridge = match current {
        Some((config, _)) => config
            .delivery
            .bridge
            .is_some_and(|bridge| bridge.worker_input == WorkerInput::Bridge),
        None => bridge_setting(conn, execution)?,
    };
    Ok(if bridge {
        Setting::Bridge
    } else {
        Setting::Unconfigured
    })
}

/// Fixes how instructions reach an execution and prepares its launch environment.
///
/// Call after [`crate::native_owner::configure`], which leaves the owner socket
/// settings on launches with an ordinary carrier and returns, as `withheld`, those
/// of a launch that may have one only on the Bridge route. They return to the
/// environment only with that route. A launch with `supervised` settings has no
/// ordinary carrier and takes the Bridge route when Bridge now offers to register
/// its session; the caller then opens the owner after the spawn. The first launch
/// records the route; a relaunch of the same execution keeps it whatever `setting`
/// says and asks Bridge nothing.
///
/// # Errors
/// A first launch whose instructions Bridge cannot deliver is refused, so that
/// none is ever dropped. So is a relaunch of an execution that an earlier release
/// recorded on a direct route.
pub(crate) async fn fix_route(
    store: &mut Persist,
    execution: &AgentId,
    setting: Setting,
    managed: bool,
    withheld: BTreeMap<String, String>,
    supervised: Option<&supervised_session::Settings>,
    environment: &mut BTreeMap<String, String>,
) -> Result<Route> {
    let carrier = !managed
        && native_owner::SETTINGS
            .iter()
            .all(|key| environment.contains_key(*key) || withheld.contains_key(*key));
    let route = match route(&store.conn, execution)? {
        Some(Route::Bridge) => Route::Bridge,
        Some(Route::Direct | Route::DirectNoCarrier) => {
            return Err(direct_route_refusal(execution));
        }
        None => {
            let route = match setting {
                Setting::FrozenBrief => return Err(frozen_brief_refusal(execution)),
                Setting::Unconfigured => {
                    return Err(Error::Unsupported(UNCONFIGURED_REFUSAL.into()));
                }
                Setting::Bridge if carrier => Route::Bridge,
                Setting::Bridge => match supervised {
                    Some(session) if session.offered().await => Route::Bridge,
                    Some(_) => {
                        return Err(Error::Unsupported(
                            "bridge_required: Agent Bridge did not offer to register this research-only or managed session: it must run, support supervised sessions and accept this account's producer".into(),
                        ));
                    }
                    None => {
                        return Err(Error::Unsupported(format!(
                            "bridge_required: this launch has no session Agent Bridge can address: set {} in the harness environment",
                            native_owner::SETTINGS.join(" and ")
                        )));
                    }
                },
            };
            store
                .event_durable(execution, ROUTE_EVENT, &json!({"route":route.as_str()}))
                .await?;
            route
        }
    };
    if carrier {
        environment.extend(withheld);
        environment.insert(
            native_owner::FEATURES.into(),
            native_owner::ACTIVE_INPUT.into(),
        );
    }
    Ok(route)
}

/// Hands one claimed instruction with its final text to Bridge delivery.
///
/// This is the only way an instruction leaves a supervisor. Without the Bridge
/// route the command ends as refused (`bridge_required`): Run writes none to a
/// worker itself. Otherwise only Bridge delivers it from here, through the owner
/// socket or a hook. The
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
    if route(&store.conn, execution)? != Some(Route::Bridge) {
        process
            .observing(store.complete_command(
                execution,
                command,
                &json!({"accepted":false,"reason":"bridge_required"}),
            ))
            .await?;
        return Ok(());
    }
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
    /// First Bridge question per command of an ended execution.
    ending: HashMap<i64, Instant>,
    /// Unreadable instructions that were reported once.
    reported: HashSet<i64>,
    /// Last listing of the scopes left to close.
    scanned: Option<Instant>,
    /// Bridge launches running at the last pass.
    running: HashSet<AgentId>,
    /// No Bridge launch runs, nothing is open and the last listing found no
    /// scope left to close.
    quiet: bool,
    /// Runs once between the decision of a change and its storing.
    #[cfg(test)]
    before_store: Option<Box<dyn FnOnce() + Send>>,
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
    /// One instruction of a kind per execution is open at Bridge at a time. So
    /// steers keep their order, and Bridge never joins two of them in one message,
    /// which would name neither to the carrier. Bridge failures leave an
    /// instruction open and are not errors here; after one the pass makes no
    /// further Bridge calls. An unreadable instruction is reported once and
    /// skipped. Store errors end the pass.
    ///
    /// The pass first asks Bridge to close the delivery scopes of ended
    /// executions, every few seconds until it confirms; these do not count as
    /// changes. It lists them at the status interval and at once when a Bridge
    /// launch ended, not on every pass.
    ///
    /// Without a running Bridge launch, an open instruction or such a scope the
    /// pass only checks for a new launch.
    pub async fn tick(&mut self, service: &Service) -> Result<usize> {
        let quiet = self.quiet;
        let due = self
            .scanned
            .is_none_or(|at| at.elapsed() >= STATUS_INTERVAL);
        let before = self.running.clone();
        let (running, rows, listed) = service
            .read(move |store| {
                let running: HashSet<AgentId> =
                    bridge_launches(store.conn())?.into_iter().collect();
                if running.is_empty() && quiet {
                    return Ok((running, Vec::new(), None));
                }
                let rows = open_inputs(store.conn())?;
                // A launch that ended leaves a scope to close at once.
                let listed = (due || !before.is_subset(&running))
                    .then(|| unretired_scopes(store.conn(), None))
                    .transpose()?;
                Ok((running, rows, listed))
            })
            .await?;
        // Passes go on until a listing after the last launch finds nothing.
        self.quiet = running.is_empty()
            && rows.is_empty()
            && (quiet || listed.as_ref().is_some_and(Vec::is_empty));
        self.running = running;
        if listed.is_some() {
            self.scanned = Some(Instant::now());
        }
        let scopes = listed.unwrap_or_default();
        self.checked
            .retain(|command, _| rows.iter().any(|(open, _)| open == command));
        self.ending
            .retain(|command, _| self.checked.contains_key(command));
        if rows.is_empty() && scopes.is_empty() {
            return Ok(0);
        }
        let mut pass = Pass::new(service);
        retire_scopes(&mut pass, &scopes).await?;
        let mut open = Vec::new();
        for (command, row) in rows {
            match row {
                Ok(input) => open.push(input),
                Err(error) => self.report(command, &error),
            }
        }
        let mut busy: HashSet<(AgentId, InputKind)> = HashSet::new();
        let mut changed = 0;
        for mut input in open {
            let lane = input
                .input
                .as_ref()
                .map(|handed| (input.execution.clone(), handed.kind));
            let queued = lane.as_ref().is_some_and(|lane| busy.contains(lane));
            let settled = match self
                .advance(&mut pass, &mut input, queued, &mut changed)
                .await
            {
                Err(error @ (crate::Error::Validation(_) | crate::Error::Conflict)) => {
                    self.report(input.command, &error);
                    false
                }
                settled => settled?,
            };
            busy.extend(lane.filter(|_| !settled));
        }
        Ok(changed)
    }

    /// Names one instruction that cannot be processed in the service log, once.
    fn report(&mut self, command: i64, error: &crate::Error) {
        if self.reported.insert(command) {
            eprintln!(
                "worker_input maintenance failed: command={command} error={}",
                error.public().kind
            );
        }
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
            let settles = matches!(change, InputChange::Settle { .. });
            let progress = match &change {
                InputChange::Delivery(delivery) => delivery.waiting.is_none(),
                InputChange::Settle { .. } => false,
            };
            #[cfg(test)]
            if let Some(hook) = self.before_store.take() {
                hook();
            }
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
        let close = |end, ruled_out| Ok(Step::Change(InputChange::Settle { end, ruled_out }));
        // Ends Agent Run decides itself say nothing about what Bridge holds.
        let settle = |end| close(end, false);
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
                    ..Default::default()
                })));
            }
            if !pass.publish(input, target).await? {
                return Ok(wait(input, InputWait::BridgeUnavailable));
            }
            self.checked.insert(open.command, Instant::now());
            return Ok(Step::Change(InputChange::Delivery(InputDelivery {
                target: Some(target.clone()),
                accepted: true,
                ..Default::default()
            })));
        }
        // The end of the execution is worth a question at once: its scope must be
        // retired before the session is continued.
        let first = open.terminal && !self.ending.contains_key(&open.command);
        if !first
            && self
                .checked
                .get(&open.command)
                .is_some_and(|at| at.elapsed() < STATUS_INTERVAL)
        {
            return Ok(Step::Unchanged);
        }
        self.checked.insert(open.command, Instant::now());
        let status = pass.status(input, target, open.terminal).await?;
        if let Some((end, ruled_out)) =
            status.and_then(|event| bridge_end(event.as_ref(), input, open.terminal))
        {
            return close(end, ruled_out);
        }
        if !open.terminal {
            return Ok(Step::Unchanged);
        }
        let since = self.ending.entry(open.command).or_insert_with(Instant::now);
        if since.elapsed() < END_BUDGET {
            return Ok(Step::Unchanged);
        }
        settle(BridgeEnd::Unknown)
    }
}

/// Longest delay of a continuation by [`retire_before`].
const RETIRE_BUDGET: Duration = Duration::from_secs(5);

/// Refusal of a continuation by [`retire_before`]. It keeps to the characters a
/// service restart records as its reason.
pub(crate) const SCOPE_OPEN_REFUSAL: &str = "continuation_unavailable: Agent Bridge has not confirmed that it dropped instructions of an earlier execution. Start the Agent Bridge that held them and retry resume.";

/// Refuses to continue `parent` while Bridge may still hand over instructions of
/// it or of an execution it continues, that is while one of them has no durable
/// proof of its end; see [`unretired_scopes`].
///
/// Call before the continuation is admitted. Bridge addresses the native
/// session, which the continuation shares, and a hook would deliver an old
/// instruction there, whatever route the continuation takes. Scopes not yet
/// confirmed closed are closed now, within a few seconds. A lineage without them,
/// including one whose instructions are proven over, does not depend on Bridge.
///
/// # Errors
/// `Unsupported` with [`SCOPE_OPEN_REFUSAL`] when Bridge does not confirm, which
/// a later attempt can pass; a store failure otherwise.
pub(crate) async fn retire_before(service: &Service, parent: &AgentId) -> Result<()> {
    let id = parent.clone();
    let scopes = service
        .read(move |store| unretired_scopes(store.conn(), Some(&id)))
        .await?;
    if scopes.is_empty() {
        return Ok(());
    }
    let mut pass = Pass::new(service);
    match tokio::time::timeout(RETIRE_BUDGET, retire_scopes(&mut pass, &scopes)).await {
        Ok(Ok(true)) => Ok(()),
        Ok(Err(error)) => Err(error),
        Ok(Ok(false)) | Err(_) => Err(crate::Error::Unsupported(SCOPE_OPEN_REFUSAL.into())),
    }
}

/// Asks Bridge to close each listed scope and records each confirmation on its
/// own, since only the configured deployment can be asked. Returns whether all
/// of them were confirmed.
async fn retire_scopes(pass: &mut Pass<'_>, scopes: &[(AgentId, BridgeOwner)]) -> Result<bool> {
    let mut all = true;
    for (execution, owner) in scopes {
        let (held_by, key) = (owner.clone(), scope(execution));
        let closed = pass
            .call(move |config| bridge::retire_scope(config, &held_by, &key))
            .await?
            .is_some();
        if closed {
            pass.service
                .lane("delivery")?
                .event(execution, SCOPE_RETIRED_EVENT, scope_retirement(owner))
                .await?;
        }
        all &= closed;
    }
    Ok(all)
}

/// Refuses a planned restart that running workers could not be told about.
///
/// Workers of Bridge launches get the restart notice through Bridge. Without it
/// they would be interrupted before they save their work. A repeated request of a
/// restart that already began is never refused.
pub(crate) async fn check_restart(service: &Service, request_id: &str) -> Result<()> {
    let request = request_id.to_owned();
    let bridged = service
        .read(move |store| {
            let begun = store
                .conn()
                .prepare("SELECT 1 FROM service_restarts WHERE request_id=?")?
                .exists([request])?;
            Ok(!begun && !bridge_launches(store.conn())?.is_empty())
        })
        .await?;
    if !bridged || Pass::new(service).call(bridge::answers).await?.is_some() {
        return Ok(());
    }
    Err(crate::Error::Unsupported(
        "Agent Bridge does not answer, so running workers would be interrupted without a restart notice; start Bridge first, or use --force".into(),
    ))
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
/// The flag is true when the reported state itself is final: Bridge never hands
/// the event over afterwards. It is what lets a later continuation go on without
/// asking Bridge, so every doubtful state leaves it false.
fn bridge_end(
    status: Option<&EventStatus>,
    input: &HandedInput,
    terminal: bool,
) -> Option<(BridgeEnd, bool)> {
    let Some(status) = status else {
        // Bridge confirmed custody earlier and lost the event with its evidence.
        let end = if input.delivery.accepted {
            BridgeEnd::Unknown
        } else if terminal {
            BridgeEnd::NotDelivered
        } else {
            BridgeEnd::Expired
        };
        return Some((end, false));
    };
    let undelivered = match status.custody_state {
        CustodyState::Expired if input.expires_at_ms.is_some() => BridgeEnd::Expired,
        _ => BridgeEnd::NotDelivered,
    };
    // Bridge closed custody of the event, whatever the delivery state says.
    let closed = status.custody_state != CustodyState::Pending;
    match status.delivery.delivery {
        DeliveryState::Accepted => Some((BridgeEnd::NativeReply, true)),
        DeliveryState::HookSubmitted => Some((BridgeEnd::HookSubmitted, true)),
        DeliveryState::Refused => Some((undelivered, true)),
        // An operator may still retry it.
        DeliveryState::Review => Some((BridgeEnd::Unknown, false)),
        DeliveryState::Disposed => Some(match status.delivery.attempt_state {
            None
            | Some(AttemptState::Reserved | AttemptState::KnownUnsent | AttemptState::Closed) => {
                (undelivered, true)
            }
            Some(_) => (BridgeEnd::Unknown, false),
        }),
        DeliveryState::Unhanded => (terminal || closed).then_some((undelivered, closed)),
        DeliveryState::Reserved => terminal.then_some((undelivered, false)),
        // The harness that held it has ended with the execution.
        DeliveryState::Held => terminal.then_some((BridgeEnd::Unknown, false)),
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

impl<'a> Pass<'a> {
    /// Starts a pass with the current Bridge configuration.
    fn new(service: &'a Service) -> Self {
        Self {
            service,
            config: service
                .current_provider_config()
                .ok()
                .and_then(|(config, _)| config.delivery.bridge),
            bridge_down: false,
        }
    }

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
        let Some(owner) = self.call(bridge::owner).await? else {
            return Ok(Err(InputWait::BridgeUnavailable));
        };
        let (service, id) = (self.service.clone(), execution.clone());
        let address = tokio::task::spawn_blocking(move || service.worker_address(&id))
            .await
            .map_err(|_| crate::Error::Runtime("worker address task failed".into()))??;
        Ok(match address {
            Some(address) => Ok(InputTarget { owner, address }),
            // The owner is read from local files and no address has many causes,
            // so only Bridge's own answer tells whether it is there.
            None if self.call(bridge::answers).await?.is_none() => {
                Err(InputWait::BridgeUnavailable)
            }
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
mod joint;
#[cfg(test)]
mod tests;
