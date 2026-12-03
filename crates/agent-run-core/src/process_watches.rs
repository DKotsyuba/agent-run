//! Broker-side watch observation, outside the durable writer.

use crate::{Error, Result, broker_writer::BROKER_BUDGET, service::Service};
use agent_run_domain::{
    error::invalid,
    process_watch::{WatchRequest, WatchTarget},
    storage::WriteAuthority,
    worker::WorkerToolCall,
};
use agent_run_platform::fs::{self, observation::AdmittedLog};
use agent_run_platform::process::watch::{self, Observation};
use agent_run_store::{
    ops::{RegisterProcessWatch, SettleProcessWatches},
    process_watches as storage,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};

/// Result of account-local admission. File paths and labels remain private.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedWatch {
    pub observed: Option<watch::WatchIdentity>,
    pub harness_token: Option<String>,
    pub source_ref: Option<String>,
    pub marker_digest: Option<String>,
    pub has_log_source: bool,
}

impl PreparedWatch {
    /// An exact retry or a rebind of an already observed exit needs no kernel read.
    fn empty() -> Self {
        Self {
            observed: None,
            harness_token: None,
            source_ref: None,
            marker_digest: None,
            has_log_source: false,
        }
    }
}

/// Read the authenticated worker attempt before performing account-local I/O.
pub(crate) async fn register(service: &Service, call: WorkerToolCall) -> Result<Value> {
    let input = WatchRequest::decode(call.input.clone())?;
    let uid = service.peer_uid.ok_or_else(unavailable)?;
    let policy = service.current_provider_config()?.0.process_observation;
    let at = crate::domain::now();
    let preflight = call.clone();
    let (route, replay) = service
        .read(move |store| {
            storage::watch_authority(store.conn(), &preflight, uid, at)?;
            let replay = storage::replay(store.conn(), &preflight.attempt_id, &input)?.is_some();
            let route =
                crate::service::ProviderLaunchIdentity::read(&store.get(&preflight.run_id)?)?
                    .system_route;
            Ok((route, replay))
        })
        .await?;
    if !replay && !policy.watch_enabled {
        return Err(Error::Unsupported("unsupported_process_watch_role".into()));
    }
    let slot = if replay {
        None
    } else {
        Some(
            service
                .watch_admission
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Unsupported("process_watch_capacity".into()))?,
        )
    };
    let prepared = if replay {
        PreparedWatch::empty()
    } else if let Some(route) = route {
        let launcher = service.system_launcher.as_ref().ok_or_else(unavailable)?;
        if launcher.route(&route.provider, route.harness)? != route {
            return Err(unavailable());
        }
        let reply = launcher
            .observe_process(
                route,
                uid,
                AccountObservation::Admit {
                    call: call.clone(),
                    file_output_enabled: policy.file_output_enabled,
                },
            )
            .await?;
        match reply {
            AccountObservationResult::Prepared(prepared) => prepared,
            AccountObservationResult::Stale => return Err(invalid("stale_process_identity")),
            AccountObservationResult::OutputUnavailable => {
                return Err(invalid("process_output_unavailable"));
            }
            _ => return Err(unavailable()),
        }
    } else {
        // SAFETY: geteuid has no preconditions or side effects.
        if uid != unsafe { libc::geteuid() } {
            return Err(unavailable());
        }
        let preflight = call.clone();
        let home = service.home.clone();
        tokio::time::timeout(
            std::time::Duration::from_millis(500),
            service.read(move |store| {
                let _slot = slot;
                prepare(
                    store,
                    &home,
                    &preflight,
                    uid,
                    at,
                    policy.file_output_enabled,
                )
            }),
        )
        .await
        .map_err(|_| unavailable())??
    };
    let authority = WriteAuthority::Worker {
        execution: call.run_id.clone(),
        attempt: call.attempt_id.clone(),
    };
    let receipt = service
        .lane("workers")?
        .local_as(
            authority,
            RegisterProcessWatch {
                call,
                uid,
                at,
                harness_token: prepared.harness_token,
                observed: prepared.observed,
                source_ref: prepared.source_ref,
                marker_digest: prepared.marker_digest,
                has_log_source: prepared.has_log_source,
            },
            BROKER_BUDGET,
        )
        .await?;
    Ok(serde_json::to_value(receipt)?)
}

/// A fixed refusal with no process or path details.
fn unavailable() -> Error {
    Error::Unsupported("observation_unavailable".into())
}

/// Validate the stored attempt and observe using the caller's account-local
/// process and file permissions. No output bytes enter the writer payload.
fn prepare(
    store: &agent_run_store::writer::StoreReader,
    home: &Path,
    call: &WorkerToolCall,
    uid: u32,
    at: f64,
    output: bool,
) -> Result<PreparedWatch> {
    let input = WatchRequest::decode(call.input.clone())?;
    let (route, harness) = storage::watch_authority(store.conn(), call, uid, at)?;
    if storage::replay(store.conn(), &call.attempt_id, &input)?.is_some() {
        return Ok(PreparedWatch::empty());
    }
    if let WatchTarget::Previous { previous_watch_id } = &input.target {
        let previous = storage::predecessor(store.conn(), call, &route, previous_watch_id, at)?;
        if previous.state == agent_run_domain::process_watch::WatchState::Exited {
            return Ok(PreparedWatch::empty());
        }
        if watch::poll(&previous.identity) != Observation::Live {
            return Err(unavailable());
        }
        return Ok(PreparedWatch {
            observed: Some(previous.identity),
            ..PreparedWatch::empty()
        });
    }
    let WatchTarget::Process {
        pid,
        start_token,
        pid_namespace_inode,
    } = &input.target
    else {
        return Err(invalid("invalid_process_watch"));
    };
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        let observer = std::fs::metadata("/proc/self/ns/pid").map_err(|_| unavailable())?;
        check_pid_namespace(*pid_namespace_inode, observer.ino())?;
    }
    #[cfg(not(target_os = "linux"))]
    if pid_namespace_inode.is_some() {
        return Err(unavailable());
    }
    let captured = storage::captured_member(store.conn(), &call.attempt_id, *pid)?;
    let observed = if let Some(captured) = captured {
        watch::admit_captured(&harness, &captured, uid, start_token.as_deref())
    } else {
        watch::admit(&harness, *pid, uid, start_token.as_deref())
    }
    .map_err(|error| match error {
        watch::AdmissionError::Stale => invalid("stale_process_identity"),
        watch::AdmissionError::Unavailable(_) => unavailable(),
    })?;
    let row = store.get(&call.run_id)?;
    let frozen = crate::service::ProviderLaunchIdentity::read(&row)?;
    let private = frozen
        .system_route
        .as_ref()
        .map_or(home, |route| route.private_home.as_path());
    let file = if output {
        input
            .log_path
            .as_ref()
            .map(|path| admit_log(home, private, &row, &frozen, Path::new(path), uid))
            .transpose()?
    } else {
        None
    };
    let marker_digest = file
        .as_ref()
        .and(input.completion_marker.as_ref())
        .map(|line| fs::sha256(line.as_bytes()));
    let has_log_source = file.is_some();
    let source_ref = if input.label.is_some() || has_log_source {
        let key = format!("watch_{}", uuid::Uuid::new_v4().simple());
        let directory = if frozen.system_route.is_some() {
            fs::Dir::open_protected(private)?
                .private_child(Path::new("process-observation"))?
                .private_child(Path::new(call.run_id.as_str()))?
        } else {
            let origin = private.join("agents").join(call.run_id.as_str());
            fs::Dir::open_protected(&origin)?.private_child(Path::new("process-observation"))?
        };
        reclaim_prepared(store.conn(), &directory, at)?;
        directory
            .write(
                Path::new(&key),
                &serde_json::to_vec(&Locator {
                    label: input.label,
                    file,
                })?,
                0o600,
            )
            .map_err(|_| invalid("process_output_unavailable"))?;
        Some(key)
    } else {
        None
    };
    Ok(PreparedWatch {
        observed: Some(observed),
        harness_token: Some(harness.token),
        source_ref,
        marker_digest,
        has_log_source,
    })
}

/// Admit from the frozen workdir, native writable roots or the verified
/// execution-specific scratch directory. All roots exclude private state.
pub(crate) fn admit_log(
    home: &Path,
    private: &Path,
    row: &agent_run_store::Record,
    frozen: &crate::service::ProviderLaunchIdentity,
    path: &Path,
    uid: u32,
) -> Result<AdmittedLog> {
    let runtime = agent_run_adapters::provider::runtime(
        &frozen.provider_config,
        frozen.authority.harness,
        &frozen.provider_request.model,
    )?;
    let role = agent_run_config::role_plan::ResolvedRolePlan::from_payload(
        &frozen.authority.role_payload,
    )?;
    let profile = agent_run_adapters::provider::profile(&role);
    let reserved = [
        home.to_path_buf(),
        private.to_path_buf(),
        runtime.home.clone(),
        frozen
            .runtime_home
            .clone()
            .unwrap_or_else(|| private.to_path_buf()),
    ];
    let workdir = &frozen.authority.workdir;
    if !path.is_absolute() || path.starts_with(workdir) {
        return AdmittedLog::admit(workdir, path, uid, &reserved);
    }
    let grant = crate::codex::Grant::new(&runtime, &row.request, &profile, private)?;
    let mut roots = grant.scope_writable_roots(&runtime, private);
    let agent = home.join("agents").join(row.id.as_str());
    if let Ok(dir) = fs::Dir::open_searchable(&agent)
        && let Ok(Some(record)) = crate::worker_temp::recorded(&dir)
        && (crate::worker_temp::LaunchGrant {
            agent: &agent,
            id: &row.id,
            path: &record.path,
        })
        .verify()
        .is_ok()
    {
        roots.push(record.path);
    }
    roots.sort_by_key(|root| std::cmp::Reverse(root.components().count()));
    let root = roots
        .iter()
        .find(|root| path.starts_with(root))
        .ok_or_else(|| invalid("process_output_unavailable"))?;
    AdmittedLog::admit(root, path, uid, &reserved)
}

/// Narrow account-helper inputs. Polling only accepts an exact stored watch.
#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum AccountObservation {
    Admit {
        call: WorkerToolCall,
        file_output_enabled: bool,
    },
    Poll {
        execution: crate::domain::AgentId,
        attempt: String,
        watch_id: String,
        file_output_enabled: bool,
    },
}

/// The account response carries fixed metadata and sealed locator references.
#[derive(Serialize, Deserialize)]
#[serde(
    tag = "status",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum AccountObservationResult {
    Prepared(PreparedWatch),
    Observed {
        observation: Observation,
        marker_seen: bool,
    },
    Stale,
    OutputUnavailable,
    Unavailable,
}

/// Service the authenticated broker request as the configured account. Check
/// its frozen route and exact watch/attempt before observing a process.
pub fn observe_as_account(
    home: &Path,
    socket: &Path,
    fingerprint: &str,
    request: AccountObservation,
) -> AccountObservationResult {
    let observe = || -> Result<AccountObservationResult> {
        let execution = match &request {
            AccountObservation::Admit { call, .. } => &call.run_id,
            AccountObservation::Poll { execution, .. } => execution,
        };
        let store = agent_run_store::writer::StoreReader::open_with(
            home,
            std::time::Duration::from_millis(100),
        )?;
        let row = store.get(execution)?;
        let route = crate::service::ProviderLaunchIdentity::read(&row)?
            .system_route
            .ok_or_else(unavailable)?;
        if route.state_home != home
            || route.worker_socket != socket
            || route.fingerprint.as_str() != fingerprint
        {
            return Err(unavailable());
        }
        // SAFETY: geteuid has no preconditions or side effects.
        let uid = unsafe { libc::geteuid() };
        match request {
            AccountObservation::Admit {
                call,
                file_output_enabled,
            } => Ok(AccountObservationResult::Prepared(prepare(
                &store,
                home,
                &call,
                uid,
                crate::domain::now(),
                file_output_enabled,
            )?)),
            AccountObservation::Poll {
                execution,
                attempt,
                watch_id,
                file_output_enabled,
            } => {
                let identity = storage::helper_identity(
                    store.conn(),
                    execution.as_str(),
                    &attempt,
                    &watch_id,
                    uid,
                )?;
                let observation = watch::poll(&identity);
                let marker_seen = if file_output_enabled
                    && matches!(observation, Observation::Exited | Observation::HostReboot)
                {
                    storage::helper_marker(store.conn(), &attempt, &watch_id, uid)?.is_some_and(
                        |(key, digest)| {
                            marker_seen(home, &route.private_home, &execution, &key, &digest)
                        },
                    )
                } else {
                    false
                };
                Ok(AccountObservationResult::Observed {
                    observation,
                    marker_seen,
                })
            }
        }
    };
    match observe() {
        Ok(result) => result,
        Err(Error::Validation(reason)) if reason == "stale_process_identity" => {
            AccountObservationResult::Stale
        }
        Err(Error::Validation(reason)) if reason == "process_output_unavailable" => {
            AccountObservationResult::OutputUnavailable
        }
        Err(_) => AccountObservationResult::Unavailable,
    }
}

/// A single broker task owns the bounded pidfd cache across maintenance passes.
#[derive(Default)]
pub struct ProcessWatchSampler {
    #[cfg(target_os = "linux")]
    descriptors: std::collections::BTreeMap<String, watch::ExitFd>,
}

impl ProcessWatchSampler {
    /// Observe one bounded page off the executor. A completed page settles
    /// through the resident writer. The durable due index recovers after restart.
    pub async fn tick(&mut self, service: &Service) -> Result<()> {
        let at = crate::domain::now();
        let output = service
            .current_provider_config()
            .is_ok_and(|(cfg, _)| cfg.process_observation.file_output_enabled);
        let home = service.home.clone();
        let mut sampler = std::mem::take(self);
        let (mut page, remote, returned) = service
            .read(move |store| {
                let due = storage::due(store.conn(), at)?;
                #[cfg(target_os = "linux")]
                {
                    let retained = storage::outstanding_ids(store.conn())?;
                    sampler.descriptors.retain(|id, _| retained.contains(id));
                }
                let mut local = Vec::new();
                let mut remote = Vec::new();
                for entry in due {
                    if entry.route_json.is_some() {
                        remote.push(entry);
                    } else {
                        let observation = sampler.observe(&entry.id, &entry.identity);
                        let marked = output
                            && matches!(observation, Observation::Exited | Observation::HostReboot)
                            && entry
                                .execution
                                .parse()
                                .ok()
                                .zip(entry.source_ref.zip(entry.marker_digest))
                                .is_some_and(|(run, (key, digest))| {
                                    marker_seen(&home, &home, &run, &key, &digest)
                                });
                        local.push((entry.id, observation, marked));
                    }
                }
                Ok((local, remote, sampler))
            })
            .await?;
        *self = returned;
        // Bound shared-account I/O in each pass and keep the producer owned.
        let mut jobs = tokio::task::JoinSet::new();
        let mut due = remote.into_iter();
        loop {
            while jobs.len() < 4 {
                let Some(entry) = due.next() else { break };
                let launcher = service.system_launcher.clone();
                jobs.spawn(async move {
                    let (observation, marked) = sample_remote(launcher, &entry, output)
                        .await
                        .unwrap_or((Observation::Unavailable, false));
                    (entry.id, observation, marked)
                });
            }
            let Some(sample) = jobs.join_next().await else {
                break;
            };
            if let Ok(sample) = sample {
                page.push(sample);
            }
        }
        if page.is_empty() {
            return Ok(());
        }
        service
            .lane("process_observation")?
            .local(
                SettleProcessWatches {
                    observations: page,
                    at,
                },
                BROKER_BUDGET,
            )
            .await
    }

    /// Retain the verified exit descriptor where supported; exact kernel
    /// identity still determines positive live evidence and polling fallback.
    fn observe(&mut self, _id: &str, identity: &watch::WatchIdentity) -> Observation {
        #[cfg(target_os = "linux")]
        {
            if let Some(fd) = self.descriptors.get(_id) {
                if fd.exited().is_ok_and(|ready| ready) {
                    self.descriptors.remove(_id);
                    return Observation::Exited;
                }
            } else if let Ok(fd) = watch::ExitFd::open(identity) {
                self.descriptors.insert(_id.into(), fd);
                return Observation::Live;
            }
        }
        watch::poll(identity)
    }
}

/// Private, account-local projection facts sealed before the writer accepts a watch.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Locator {
    label: Option<String>,
    file: Option<AdmittedLog>,
}

/// Keep process locator files inside the origin execution's retention directory.
fn locator_directory(home: &Path, run: &crate::domain::AgentId) -> PathBuf {
    home.join("agents")
        .join(run.as_str())
        .join("process-observation")
}

/// A transient untrusted projection. Screen it using the original supervisor's
/// launch context before any native input or diagnostic use.
pub(crate) struct Projection {
    pub label: Option<String>,
    pub output: Option<(String, String)>,
}

/// Reopen the private source under current read policy. Missing or rotated
/// sources produce a fixed absence code without echoing paths or errors.
pub(crate) fn project(
    home: &Path,
    private: &Path,
    run: &crate::domain::AgentId,
    key: &str,
) -> Option<Projection> {
    let locator = read_locator(home, private, run, key)?;
    let allowed = agent_run_config::provider_config::ProviderConfig::load_if_changed(home, None)
        .is_ok_and(|config| {
            config.is_some_and(|(config, _)| config.process_observation.file_output_enabled)
        });
    let mut projection = Projection {
        label: locator.label,
        output: None,
    };
    if allowed
        && let Some(file) = locator.file
        && let Ok(tail) = file.read_suffix(None)
    {
        let path = file.display_path().into_os_string().into_string().ok()?;
        // Drop the unfinished final line before scanning or returning it.
        let end = tail.text.rfind('\n').map_or(0, |index| index + 1);
        projection.output = Some((path, tail.text[..end].to_owned()));
    }
    Some(projection)
}

/// Open only a previously sealed account-local locator for this execution.
fn read_locator(
    home: &Path,
    private: &Path,
    run: &crate::domain::AgentId,
    key: &str,
) -> Option<Locator> {
    if !agent_run_domain::process_watch::valid_watch_id(key) {
        return None;
    }
    let locator_path = if home == private {
        locator_directory(private, run)
    } else {
        private.join("process-observation").join(run.as_str())
    };
    let dir = fs::Dir::open_protected(&locator_path).ok()?;
    serde_json::from_slice(&dir.read_private(Path::new(key), 8192).ok()?).ok()
}

/// Compare an exact appended marker line after kernel exit.
fn marker_seen(
    home: &Path,
    private: &Path,
    run: &crate::domain::AgentId,
    key: &str,
    digest: &str,
) -> bool {
    read_locator(home, private, run, key)
        .and_then(|locator| locator.file)
        .is_some_and(|file| {
            file.read_suffix(Some(digest))
                .is_ok_and(|tail| tail.marker_seen)
        })
}

/// Read one exact remote watch via its configured account endpoint.
async fn sample_remote(
    launcher: Option<std::sync::Arc<dyn crate::system_launch::SystemLauncher>>,
    entry: &storage::DueWatch,
    file_output_enabled: bool,
) -> Result<(Observation, bool)> {
    let route: crate::system_launch::SystemRoute =
        serde_json::from_str(entry.route_json.as_deref().ok_or_else(unavailable)?)?;
    let launcher = launcher.ok_or_else(unavailable)?;
    if launcher.route(&route.provider, route.harness)? != route {
        return Err(unavailable());
    }
    match launcher
        .observe_process(
            route,
            entry.identity.uid,
            AccountObservation::Poll {
                execution: entry.execution.parse()?,
                attempt: entry.attempt.clone(),
                watch_id: entry.id.clone(),
                file_output_enabled,
            },
        )
        .await?
    {
        AccountObservationResult::Observed {
            observation,
            marker_seen,
        } => Ok((observation, marker_seen)),
        _ => Err(unavailable()),
    }
}

/// Reclaim stale orphan preparations. Committed locators remain protected
/// for the lifetime of the durable watch and its attribution.
fn reclaim_prepared(conn: &rusqlite::Connection, directory: &fs::Dir, at: f64) -> Result<()> {
    for name in directory.list_batch(128)?.0 {
        let path = Path::new(&name);
        if let Some(key) = name.to_str()
            && agent_run_domain::process_watch::valid_watch_id(key)
            && directory
                .entry(Some(path))
                .is_ok_and(|entry| entry.modified < at - 300.0)
            && !storage::locator_referenced(conn, key)?
        {
            directory.remove(path)?;
        }
    }
    Ok(())
}

/// Retrieve a sealed local watch projection for screening by its caller.
pub(crate) fn owner_log(
    home: &Path,
    run: &crate::domain::AgentId,
    key: &str,
) -> Option<(Option<String>, Option<AdmittedLog>)> {
    let locator = read_locator(home, home, run, key)?;
    Some((locator.label, locator.file))
}

/// A shell-local PID can address a different process in the observer namespace.
#[cfg(target_os = "linux")]
fn check_pid_namespace(reported: Option<u64>, observer: u64) -> Result<()> {
    match reported {
        None => Err(Error::Unsupported("pid_namespace_required".into())),
        Some(ns) if ns != observer => Err(Error::Unsupported(
            "sandbox_pid_namespace_use_owned_command".into(),
        )),
        Some(_) => Ok(()),
    }
}

#[cfg(all(test, target_os = "linux"))]
mod namespace_tests {
    use super::*;
    #[test]
    fn only_observer_namespace_allows_native_admission() {
        assert!(check_pid_namespace(Some(42), 42).is_ok());
        assert!(
            matches!(check_pid_namespace(Some(43), 42), Err(Error::Unsupported(reason)) if reason == "sandbox_pid_namespace_use_owned_command")
        );
        assert!(
            matches!(check_pid_namespace(None, 42), Err(Error::Unsupported(reason)) if reason == "pid_namespace_required")
        );
    }
}
