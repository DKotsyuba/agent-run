//! Socket-only process views. Output bindings never confer read authority.

use crate::{Error, Result, domain::AgentId, service::Service};
use agent_run_domain::{StoreId, batch::ExecutionRef, error::invalid};
use agent_run_platform::{
    fs::observation::AdmittedLog,
    process::{self, Identity, observation, watch},
};
use agent_run_store::{Record, process_watches as storage, writer::StoreReader};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const MAX_ITEMS: usize = 64;
const SCAN_INTERVAL: Duration = Duration::from_secs(5);
const BUDGET: Duration = Duration::from_millis(500);
const MAX_TAIL: usize = 16 * 1024;

/// Closed wire request. Optional keys are validated against the selected method.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    version: u32,
    agent_id: AgentId,
    sequence: u32,
    expected_store_id: StoreId,
    expected_execution_ref: ExecutionRef,
    limit: Option<usize>,
    process_id: Option<String>,
    source_id: Option<String>,
    lines: Option<usize>,
}

impl Query {
    /// Fail validation before touching durable or kernel state.
    fn validate(&self, output: bool) -> Result<()> {
        let opaque = |id: &Option<String>, prefix: &str| {
            id.as_deref()
                .and_then(|id| id.strip_prefix(prefix))
                .is_some_and(|body| {
                    body.len() == 64
                        && body
                            .bytes()
                            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
                })
        };
        let valid = if output {
            self.limit.is_none()
                && (1..=200).contains(&self.lines.unwrap_or(80))
                && opaque(&self.process_id, "proc_")
                && opaque(&self.source_id, "src_")
        } else {
            self.process_id.is_none()
                && self.source_id.is_none()
                && self.lines.is_none()
                && (1..=MAX_ITEMS).contains(&self.limit.unwrap_or(32))
        };
        if self.version != 1 || self.sequence == 0 || !valid {
            return Err(invalid("invalid agent process observation selector"));
        }
        Ok(())
    }

    /// Check the exact store, lineage and provider execution before and after I/O.
    fn fence(&self, store: &StoreReader) -> Result<Record> {
        if agent_run_store::store_identity::read(store.conn())? != self.expected_store_id {
            return Err(Error::StoreIdentityMismatch);
        }
        let row = crate::agent_identity::resolve_sequence(store, &self.agent_id, self.sequence)
            .map_err(|error| match error {
                Error::NotFound(_) => Error::ExecutionChanged,
                other => other,
            })?;
        if row.root_agent_id != self.agent_id {
            return Err(Error::ExecutionChanged);
        }
        if storage::owner_execution_ref(store.conn(), &row.id)?.as_ref()
            != Some(&self.expected_execution_ref)
        {
            return Err(Error::ExecutionChanged);
        }
        Ok(row)
    }

    /// Construct the common response envelope.
    fn envelope(&self, at: u64) -> Value {
        json!({"version":1,"store_id":self.expected_store_id,"agent_id":self.agent_id,
            "sequence":self.sequence,"execution_ref":self.expected_execution_ref,"sampled_at_ms":at})
    }
}

/// Broker-wide admission, rate limits and serialized sampling state.
pub(crate) struct Sampler {
    slots: Arc<tokio::sync::Semaphore>,
    peers: Mutex<HashMap<(u32, bool), Instant>>,
    state: Mutex<Cache>,
}

impl Default for Sampler {
    /// Initialize an empty cache with a broker-local opaque ID namespace.
    fn default() -> Self {
        Self {
            slots: Arc::new(tokio::sync::Semaphore::new(4)),
            peers: Mutex::default(),
            state: Mutex::new(Cache {
                salt: uuid::Uuid::new_v4(),
                page: None,
                cursor: 1,
                executions: HashMap::new(),
            }),
        }
    }
}

/// One bounded shared enumeration and at most 32 selected execution snapshots.
struct Cache {
    salt: uuid::Uuid,
    page: Option<Page>,
    cursor: i32,
    executions: HashMap<(StoreId, ExecutionRef), Snapshot>,
}

/// A host process page, shared across exact execution selections.
struct Page {
    sampled: Instant,
    identities: BTreeMap<i32, Identity>,
    complete: bool,
    truncated: bool,
}

/// Redacted process projections and source bindings for one execution.
struct Snapshot {
    sampled: Instant,
    at: u64,
    rows: Vec<Process>,
    reasons: BTreeSet<&'static str>,
    truncated: bool,
    file_enabled: bool,
}

/// A transient row with private identity and metric continuity evidence.
struct Process {
    id: String,
    identity: Identity,
    attempt: String,
    measured: Option<(Instant, f64)>,
    view: Value,
    sources: Vec<Source>,
}

/// An opaque reference to a pinned file and, for streams, its live fd binding.
struct Source {
    id: String,
    kind: &'static str,
    attempt: String,
    file: AdmittedLog,
    stream: Option<u8>,
}

impl Service {
    /// Advertise only to authorized kernel peers on the current socket.
    pub fn owner_process_capability(&self, group_socket: bool) -> Option<Value> {
        let (policy, _) = self.owner_process_policy(group_socket).ok()?;
        Some(json!({
            "version":1,"methods":["agent_processes","agent_process_output"],
            "platform":std::env::consts::OS,"coverage":"observed",
            "limits":{"max_items":64,"default_items":32,"max_lines":200,
                "default_lines":80,"tail_max_bytes":MAX_TAIL,"scan_interval_ms":5000,
                "peer_min_request_interval_ms":250,"observation_budget_ms":500},
            "sources":{"watch_log":policy.file_output_enabled,
                "stdout":policy.file_output_enabled && cfg!(target_os="linux"),
                "stderr":policy.file_output_enabled && cfg!(target_os="linux"),
                "claude_task":false,"codex_unified_exec":false}
        }))
    }

    /// Enforce current policy before any execution lookup.
    fn owner_process_policy(
        &self,
        group_socket: bool,
    ) -> Result<(agent_run_config::provider_config::ProcessObservation, u32)> {
        let uid = self
            .peer_uid
            .ok_or_else(|| Error::Unsupported("owner_peer_required".into()))?;
        let (config, _) = self
            .current_provider_config()
            .map_err(|_| Error::Unsupported("owner_process_view_disabled".into()))?;
        let policy = config.process_observation;
        if (group_socket || self.system_launcher.is_some())
            && !policy.owner_peer_uids.contains(&uid)
        {
            return Err(Error::Unsupported("owner_peer_required".into()));
        }
        if !policy.owner_view_enabled {
            return Err(Error::Unsupported("owner_process_view_disabled".into()));
        }
        Ok((policy, uid))
    }

    /// Run observation off the executor. A timed-out job keeps its slot until
    /// its underlying synchronous operation returns.
    pub async fn owner_process_read(
        &self,
        params: Value,
        output: bool,
        group_socket: bool,
    ) -> Result<Value> {
        let (policy, uid) = self.owner_process_policy(group_socket)?;
        let query: Query = serde_json::from_value(params)
            .map_err(|_| invalid("invalid agent process observation selector"))?;
        query.validate(output)?;
        let slot = Arc::clone(&self.owner_processes.slots)
            .try_acquire_owned()
            .map_err(|_| Error::Unsupported("observation_busy".into()))?;
        {
            let now = Instant::now();
            let mut peers = self
                .owner_processes
                .peers
                .lock()
                .map_err(|_| Error::Unsupported("observation_unavailable".into()))?;
            peers.retain(|_, at| now.duration_since(*at) < Duration::from_secs(2));
            if peers.len() >= 256
                || peers
                    .get(&(uid, output))
                    .is_some_and(|at| now.duration_since(*at) < Duration::from_millis(250))
            {
                return Err(Error::Unsupported("observation_rate_limited".into()));
            }
            peers.insert((uid, output), now);
        }
        let service = self.clone();
        let response = tokio::time::timeout(
            BUDGET,
            tokio::task::spawn_blocking(move || {
                let _slot = slot;
                service.read_owner_processes(&query, output, policy.file_output_enabled)
            }),
        )
        .await
        .map_err(|_| Error::Unsupported("observation_timeout".into()))?
        .map_err(|_| Error::Unsupported("observation_unavailable".into()))??;
        let (current, _) = self.owner_process_policy(group_socket)?;
        if policy.file_output_enabled && !current.file_output_enabled {
            return Err(Error::Unsupported("process_output_disabled".into()));
        }
        Ok(response)
    }

    /// Resolve fences and operate on the shared cache without queueing I/O.
    fn read_owner_processes(
        &self,
        query: &Query,
        output: bool,
        file_enabled: bool,
    ) -> Result<Value> {
        let store = StoreReader::open_with(&self.home, Duration::from_millis(100))?;
        let run = query.fence(&store)?;
        let key = (
            query.expected_store_id.clone(),
            query.expected_execution_ref.clone(),
        );
        let mut cache = self
            .owner_processes
            .state
            .try_lock()
            .map_err(|_| Error::Unsupported("observation_busy".into()))?;
        let result = if output {
            self.process_tail(query, cache.executions.get(&key), &run, file_enabled)
        } else {
            let now = Instant::now();
            cache
                .executions
                .retain(|_, old| now.duration_since(old.sampled) < Duration::from_secs(120));
            let fresh = cache.executions.get(&key).is_some_and(|old| {
                now.duration_since(old.sampled) < SCAN_INTERVAL && old.file_enabled == file_enabled
            });
            if !fresh {
                let prior = cache.executions.remove(&key);
                if cache
                    .page
                    .as_ref()
                    .is_none_or(|page| now.duration_since(page.sampled) >= SCAN_INTERVAL)
                {
                    let observed = observation::page(&mut cache.cursor).unwrap_or_default();
                    cache.page = Some(Page {
                        sampled: now,
                        identities: observed
                            .identities
                            .into_iter()
                            .map(|id| (id.pid, id))
                            .collect(),
                        complete: observed.complete,
                        truncated: observed.truncated,
                    });
                }
                let page = cache.page.as_ref().expect("page initialized");
                let snapshot =
                    self.sample(&store, &run, page, prior, file_enabled, cache.salt, query)?;
                if cache.executions.len() >= 32
                    && let Some(oldest) = cache
                        .executions
                        .iter()
                        .min_by_key(|(_, value)| value.sampled)
                        .map(|(key, _)| key.clone())
                {
                    cache.executions.remove(&oldest);
                }
                cache.executions.insert(key.clone(), snapshot);
            }
            let snapshot = &cache.executions[&key];
            let limit = query.limit.unwrap_or(32);
            let mut response = query.envelope(snapshot.at);
            response["items"] = json!(
                snapshot
                    .rows
                    .iter()
                    .take(limit)
                    .map(|row| &row.view)
                    .collect::<Vec<_>>()
            );
            response["coverage"] = json!({
                "complete":snapshot.reasons.is_empty() && !snapshot.truncated && snapshot.rows.len() <= limit,
                "truncated":snapshot.truncated || snapshot.rows.len() > limit,
                "reasons":snapshot.reasons
            });
            response
        };
        query.fence(&StoreReader::open_with(
            &self.home,
            Duration::from_millis(100),
        )?)?;
        Ok(result)
    }

    /// Screen an exact-attempt projection without exposing launch literals.
    fn screen(
        &self,
        run: &Record,
        attempt: &str,
        text: &str,
        lines: usize,
        bytes: usize,
    ) -> Option<String> {
        self.writer
            .as_ref()?
            .handle()
            .screen_process_text(&run.id, attempt, text, lines, bytes)
    }

    /// Reopen only a source previously advertised for this exact selection.
    fn process_tail(
        &self,
        query: &Query,
        snapshot: Option<&Snapshot>,
        run: &Record,
        enabled: bool,
    ) -> Value {
        let mut result = query.envelope(now_ms());
        result["process_id"] = json!(query.process_id);
        result["source_id"] = json!(query.source_id);
        result["kind"] = Value::Null;
        result["text"] = Value::Null;
        result["truncated"] = json!(false);
        result["availability"] = json!("unavailable");
        result["reason"] = json!("source_missing");
        if !enabled {
            result["reason"] = json!("file_output_disabled");
            return result;
        }
        let Some(row) = snapshot
            .filter(|s| s.sampled.elapsed() < Duration::from_secs(120))
            .and_then(|s| {
                s.rows
                    .iter()
                    .find(|row| Some(&row.id) == query.process_id.as_ref())
            })
        else {
            return result;
        };
        let Some(source) = row
            .sources
            .iter()
            .find(|binding| Some(&binding.id) == query.source_id.as_ref())
        else {
            return result;
        };
        result["kind"] = json!(source.kind);
        if self.screen(run, &source.attempt, "", 1, 1).is_none() {
            result["reason"] = json!("screening_unavailable");
            return result;
        }
        result["reason"] = json!("source_changed_or_unreadable");
        if !source.matches_stream(&row.identity) {
            return result;
        }
        let Ok(raw) = source.file.read_owner_suffix() else {
            return result;
        };
        if !source.matches_stream(&row.identity) {
            return result;
        }
        let lines = query.lines.unwrap_or(80);
        let Some((safe, truncated)) = self.writer.as_ref().and_then(|writer| {
            writer
                .handle()
                .screen_process_window(&run.id, &source.attempt, &raw, lines, MAX_TAIL)
        }) else {
            result["reason"] = json!("screening_unavailable");
            return result;
        };
        result["availability"] = json!("available");
        result["reason"] = Value::Null;
        result["text"] = json!(safe);
        result["truncated"] = json!(truncated);
        result
    }
}

impl Source {
    /// Check a live stdio stream against the independently pinned inode.
    fn matches_stream(&self, identity: &Identity) -> bool {
        let Some(fd) = self.stream else {
            return true;
        };
        #[cfg(target_os = "linux")]
        return observation::stream_file(identity, fd).is_some_and(|(path, key)| {
            path == self.file.display_path() && key == self.file.file_identity()
        });
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (identity, fd);
            false
        }
    }
}

/// Convert current wall time to the wire unit.
fn now_ms() -> u64 {
    (crate::domain::now() * 1000.0) as u64
}

/// Live candidates merged by PID and exact native token.
struct Candidate {
    identity: Identity,
    attempt: String,
    attribution: &'static str,
    watched: Option<storage::OwnerWatch>,
}

/// Attribute a page identity only when the observed parent chain reaches an
/// exact seed and every link is still consistent with the kernel.
fn descendant<'a>(
    id: &Identity,
    page: &Page,
    seeds: &'a BTreeMap<i32, Candidate>,
) -> Option<&'a Candidate> {
    let mut child = id;
    let mut chain = Vec::new();
    for _ in 0..64 {
        let parent = page.identities.get(&child.ppid)?;
        if parent.pid == child.pid || parent.birth > child.birth || parent.zombie {
            return None;
        }
        chain.push(child);
        if let Some(seed) = seeds.get(&parent.pid)
            && seed.identity.token == parent.token
            && seed.attribution != "watch"
        {
            chain.push(parent);
            return chain
                .into_iter()
                .rev()
                .all(|link| {
                    process::inspect(link.pid)
                        .is_ok_and(|actual| actual.token == link.token && actual.ppid == link.ppid)
                })
                .then_some(seed);
        }
        child = parent;
    }
    None
}

/// Hash only broker-known binding material, scoped to the current store and
/// execution. A fresh request must still match a live cache entry.
fn opaque(prefix: &str, parts: impl serde::Serialize) -> String {
    let bytes = serde_json::to_vec(&parts).expect("serializable process binding");
    format!("{prefix}{}", crate::fs::sha256(&bytes))
}

impl Service {
    /// Reopen only an origin watch locator with a currently verified screen.
    fn watch_projection(
        &self,
        run: &Record,
        watched: Option<&storage::OwnerWatch>,
        remote: bool,
    ) -> (Option<String>, Option<AdmittedLog>) {
        let project = || {
            let watched = watched.filter(|_| !remote)?;
            self.screen(run, &watched.attempt, "", 1, 1)?;
            let (label, file) = crate::process_watches::owner_log(
                &self.home,
                &run.id,
                watched.source_ref.as_deref()?,
            )?;
            let label = label.and_then(|text| self.screen(run, &watched.attempt, &text, 1, 128));
            Some((label, file))
        };
        project().unwrap_or_default()
    }

    /// Reuse a private Run wait receipt only when its leader matches the
    /// sampled incarnation and the receipt names the same stored attempt.
    fn harness_exit(&self, run: &Record, row: &Process, observed: u64) -> Value {
        let read = || {
            if row.attempt.len() > 128
                || !row
                    .attempt
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
            {
                return None;
            }
            let directory =
                crate::fs::Dir::open_protected(&self.home.join("agents").join(run.id.as_str()))
                    .ok()?;
            let relative = std::path::PathBuf::from(format!("recovery.{}.json", row.attempt));
            let bytes = directory.read_private(&relative, 512 * 1024).ok()?;
            let receipt: Value = serde_json::from_slice(&bytes).ok()?;
            if receipt["version"] != 1
                || receipt["attempt"] != row.attempt
                || receipt["ownership"]["leader"]["pid"] != row.identity.pid
                || receipt["ownership"]["leader"]["token"] != row.identity.token
            {
                return None;
            }
            i32::try_from(receipt["exit_code"].as_i64()?).ok()
        };
        observed_exit(observed, read())
    }

    /// Build a bounded safe snapshot without reading command arguments or environment.
    #[expect(
        clippy::too_many_arguments,
        reason = "sampling needs independent fences, cache and policy"
    )]
    fn sample(
        &self,
        store: &StoreReader,
        run: &Record,
        page: &Page,
        prior: Option<Snapshot>,
        file_enabled: bool,
        salt: uuid::Uuid,
        query: &Query,
    ) -> Result<Snapshot> {
        let now = Instant::now();
        let at = now_ms();
        let mut reasons = BTreeSet::new();
        if !page.complete {
            reasons.insert("enumeration_partial");
        }
        let remote = run
            .identity
            .as_ref()
            .is_some_and(|identity| !identity["system_route"].is_null());
        if remote {
            reasons.insert("account_observation_partial");
        }
        let mut seeds = BTreeMap::new();
        let mut ambiguous = BTreeSet::new();
        let members = storage::owner_members(store.conn(), run.id.as_str())?;
        let watches = storage::owner_watches(store.conn(), run.id.as_str())?;
        let mut truncated = page.truncated || members.len() > 4096 || watches.len() > MAX_ITEMS;
        for (attempt, root, stored) in members.into_iter().take(4096) {
            if now.elapsed() >= BUDGET / 2 {
                reasons.insert("observation_budget");
                break;
            }
            if let Ok(identity) = process::inspect(stored.pid)
                && identity.token == stored.token
            {
                if seeds
                    .get(&identity.pid)
                    .is_some_and(|existing: &Candidate| existing.attempt != attempt)
                {
                    ambiguous.insert(identity.pid);
                }
                seeds.entry(identity.pid).or_insert(Candidate {
                    identity,
                    attempt,
                    attribution: if root { "harness" } else { "descendant" },
                    watched: None,
                });
            }
        }
        for pid in &ambiguous {
            seeds.remove(pid);
            reasons.insert("ambiguous_attribution");
        }
        let mut outcomes = Vec::new();
        for watched in watches.into_iter().take(MAX_ITEMS) {
            let Some(identity) = process::inspect(watched.identity.pid)
                .ok()
                .filter(|identity| identity.token == watched.identity.start_token)
            else {
                if watched.state != "exited" {
                    reasons.insert("watch_observation_unavailable");
                }
                outcomes.push(watched);
                continue;
            };
            if watched.state == "exited"
                || watch::poll(&watched.identity) != watch::Observation::Live
            {
                outcomes.push(watched);
                continue;
            }
            seeds.insert(
                identity.pid,
                Candidate {
                    identity,
                    attempt: watched.attempt.clone(),
                    attribution: "watch",
                    watched: Some(watched),
                },
            );
        }
        let mut live: Vec<_> = page
            .identities
            .values()
            .filter(|id| !seeds.contains_key(&id.pid) && !ambiguous.contains(&id.pid))
            .take_while(|_| now.elapsed() < BUDGET / 2)
            .filter_map(|id| {
                descendant(id, page, &seeds).map(|seed| Candidate {
                    identity: id.clone(),
                    attempt: seed.attempt.clone(),
                    attribution: "descendant",
                    watched: None,
                })
            })
            .collect();
        if now.elapsed() >= BUDGET / 2 {
            reasons.insert("observation_budget");
        }
        live.extend(seeds.into_values());
        live.sort_by_key(|row| (row.watched.is_none(), row.identity.pid));
        #[cfg(target_os = "linux")]
        let frozen = (file_enabled && !remote)
            .then(|| crate::service::ProviderLaunchIdentity::read(run).ok())
            .flatten();
        #[cfg(target_os = "linux")]
        let protocol_inodes: BTreeSet<_> = live
            .iter()
            .filter(|candidate| candidate.attribution == "harness")
            .take(MAX_ITEMS)
            .flat_map(|candidate| {
                [1, 2].into_iter().filter_map(|fd| {
                    observation::stream_file(&candidate.identity, fd).map(|(_, key)| key)
                })
            })
            .collect();
        let mut old: HashMap<_, _> = prior
            .into_iter()
            .flat_map(|s| s.rows)
            .map(|row| (row.id.clone(), row))
            .collect();
        let mut rows = Vec::new();
        truncated |= live.len() > MAX_ITEMS;
        for candidate in live.into_iter().take(MAX_ITEMS) {
            if now.elapsed() >= BUDGET * 3 / 4 {
                reasons.insert("observation_budget");
                break;
            }
            let Candidate {
                identity,
                attempt,
                attribution,
                watched,
            } = candidate;
            let id = opaque(
                "proc_",
                (
                    &query.expected_store_id,
                    &query.expected_execution_ref,
                    identity.pid,
                    &identity.token,
                ),
            );
            let previous = old.remove(&id);
            let metrics = observation::metrics(&identity);
            let measured = metrics.as_ref().map(|m| (Instant::now(), m.cpu_seconds));
            let cpu_percent = measured
                .zip(previous.and_then(|row| row.measured))
                .and_then(|((now, current), (then, old))| {
                    let seconds = now.duration_since(then).as_secs_f64();
                    (current >= old && seconds > 0.0).then_some((current - old) * 100.0 / seconds)
                });
            if metrics.is_none() {
                reasons.insert("metrics_unavailable");
            }
            let program = process::executable(identity.pid)
                .ok()
                .filter(|_| {
                    process::inspect(identity.pid)
                        .is_ok_and(|actual| actual.token == identity.token)
                })
                .and_then(|path| self.screen(run, &attempt, path.file_name()?.to_str()?, 1, 128));
            let mut sources = Vec::new();
            let (label, file) = self.watch_projection(run, watched.as_ref(), remote);
            if file_enabled && !remote && self.screen(run, &attempt, "", 1, 1).is_some() {
                if let Some(file) = file {
                    sources.push(source(salt, &id, "watch_log", &attempt, file, None));
                }
                #[cfg(target_os = "linux")]
                if let Some(frozen) = &frozen
                    && attribution != "harness"
                    && let Ok(bound) = watch::capture(&identity)
                {
                    for (fd, kind) in [(1, "stdout"), (2, "stderr")] {
                        if let Some((path, key)) = observation::stream_file(&identity, fd)
                            && !protocol_inodes.contains(&key)
                            && !sources
                                .iter()
                                .any(|source| source.file.file_identity() == key)
                            && let Ok(file) = crate::process_watches::admit_log(
                                &self.home, &self.home, run, frozen, &path, bound.uid,
                            )
                            && file.file_identity() == key
                        {
                            let binding = source(salt, &id, kind, &attempt, file, Some(fd));
                            if binding.matches_stream(&identity) {
                                sources.push(binding);
                            }
                        }
                    }
                }
            }
            let started = (identity.birth * 1000.0).round() as u64;
            if started > at {
                reasons.insert("clock_changed");
            }
            let view = json!({
                "process_id": id, "watch_id":watched.map(|w| w.id), "pid":identity.pid,
                "label":label,"program":program,"command_line":program,"attribution":attribution,
                "state":metrics.as_ref().map_or("unknown", |m| m.state),
                "started_at_ms":started,"elapsed_ms":at.checked_sub(started),"cpu_percent":cpu_percent,
                "rss_bytes":metrics.map(|m| m.rss_bytes),"exit":null,"sources":source_views(&sources)
            });
            rows.push(Process {
                id,
                identity,
                attempt,
                measured,
                view,
                sources,
            });
        }
        for watched in outcomes {
            let id = opaque(
                "proc_",
                (
                    &query.expected_store_id,
                    &query.expected_execution_ref,
                    watched.identity.pid,
                    &watched.identity.start_token,
                ),
            );
            old.remove(&id);
            if rows.iter().any(|row| row.id == id) {
                continue;
            }
            let mut sources = Vec::new();
            let (label, file) = self.watch_projection(run, Some(&watched), remote);
            if file_enabled && let Some(file) = file {
                sources.push(source(salt, &id, "watch_log", &watched.attempt, file, None));
            }
            let observed = watched.observed_exit_at.map(|at| (at * 1000.0) as u64);
            let view = json!({"process_id":id,"watch_id":watched.id,"pid":watched.identity.pid,
                "label":label,"program":null,"command_line":null,"attribution":"watch",
                "state": if watched.state == "exited" { "exited" } else { "unknown" },
                "started_at_ms":watched.identity.started_at_ms,"elapsed_ms":null,
                "cpu_percent":null,"rss_bytes":null,"sources":source_views(&sources),
                "exit":observed.map(|observed| json!({"kind":watched.exit_reason,"observed_at_ms":observed,"exited_at_ms":null}))
            });
            let identity = Identity {
                pid: watched.identity.pid,
                token: watched.identity.start_token,
                ppid: 0,
                group: 0,
                birth: watched.identity.started_at_ms as f64 / 1000.0,
                zombie: false,
                program: None,
            };
            rows.push(Process {
                id,
                identity,
                attempt: watched.attempt,
                measured: None,
                view,
                sources,
            });
        }
        for mut prior in old.into_values() {
            if let Some(observed) = prior.view["exit"]["observed_at_ms"].as_u64() {
                if at.saturating_sub(observed) < 120_000 {
                    rows.push(prior);
                }
            } else if confirmed_gone(&prior.identity) {
                prior.view["state"] = json!("exited");
                prior.view["cpu_percent"] = Value::Null;
                prior.view["rss_bytes"] = Value::Null;
                prior.view["sources"] = json!([]);
                prior.view["exit"] = if !remote && prior.view["attribution"] == "harness" {
                    self.harness_exit(run, &prior, at)
                } else {
                    observed_exit(at, None)
                };
                prior.measured = None;
                prior.sources.clear();
                rows.push(prior);
            } else {
                reasons.insert("prior_identity_unconfirmed");
            }
        }
        rows.sort_by(|a, b| {
            let order = |row: &Process| {
                (
                    row.view["state"] == "exited",
                    row.view["watch_id"].is_null(),
                    std::cmp::Reverse(row.view["exit"]["observed_at_ms"].as_u64()),
                    row.identity.pid,
                )
            };
            let exit_time = |row: &Process| row.view["exit"]["observed_at_ms"].as_u64();
            if a.view["state"] == "exited" && b.view["state"] == "exited" {
                exit_time(b).cmp(&exit_time(a)).then(a.id.cmp(&b.id))
            } else {
                order(a).cmp(&order(b)).then(a.id.cmp(&b.id))
            }
        });
        truncated |= rows.len() > MAX_ITEMS;
        rows.truncate(MAX_ITEMS);
        Ok(Snapshot {
            sampled: now,
            at,
            rows,
            reasons,
            truncated,
            file_enabled,
        })
    }
}

/// Keep the observation timestamp separate from unknown kernel exit timing.
fn observed_exit(at: u64, code: Option<i32>) -> Value {
    json!({"kind":if code.is_some() {"exit_code"} else {"observed_exit"},
        "code":code,"observed_at_ms":at,"exited_at_ms":null})
}

/// Prove exit by a new generation or kernel-confirmed PID absence.
fn confirmed_gone(identity: &Identity) -> bool {
    match process::inspect(identity.pid) {
        Ok(actual) => actual.token != identity.token,
        Err(error) if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ESRCH)) => {
            // SAFETY: cached native identities have positive PIDs. Signal zero sends no signal.
            (unsafe { libc::kill(identity.pid, 0) }) == -1
                && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
        }
        Err(_) => false,
    }
}

/// Assign a source ID to the pinned inode and source kind.
fn source(
    salt: uuid::Uuid,
    process: &str,
    kind: &'static str,
    attempt: &str,
    file: AdmittedLog,
    stream: Option<u8>,
) -> Source {
    let id = opaque(
        "src_",
        (
            salt.as_bytes(),
            process,
            kind,
            attempt,
            file.file_identity(),
            file.display_path().as_os_str().as_encoded_bytes(),
        ),
    );
    Source {
        id,
        kind,
        attempt: attempt.to_owned(),
        file,
        stream,
    }
}

/// Project available source handles without exposing paths or native handles.
fn source_views(sources: &[Source]) -> Vec<Value> {
    sources
        .iter()
        .map(|source| json!({"source_id":source.id,"kind":source.kind,"availability":"available"}))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A shared group supplies no parentage or capture proof.
    #[test]
    fn owner_process_group_alone_is_ambiguous() {
        let root = process::inspect(std::process::id() as i32).unwrap();
        let other = Identity {
            pid: i32::MAX,
            ppid: 1,
            group: root.group,
            ..root.clone()
        };
        let page = Page {
            sampled: Instant::now(),
            identities: [(root.pid, root.clone()), (other.pid, other.clone())].into(),
            complete: true,
            truncated: false,
        };
        let seeds = [(
            root.pid,
            Candidate {
                identity: root,
                attempt: "fixture".into(),
                attribution: "harness",
                watched: None,
            },
        )]
        .into();
        assert!(descendant(&other, &page, &seeds).is_none());
    }
}
