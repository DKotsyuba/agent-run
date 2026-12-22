//! Project memory brief for workers: the per-attempt delivery state and, for
//! the legacy `run` delivery, one bounded `agent-memory brief` invocation.
//!
//! With `run` delivery the brief is fetched by the supervisor, which runs as
//! the worker's service user, and reaches the worker only as part of native
//! input that Run already sends (the initial input or the next steering/wake
//! turn). Its text is never persisted; callers record only the trigger, digest,
//! size and outcome. Any failure skips the brief and never fails the run.
//!
//! With `bridge` delivery Agent Bridge hands over the brief through the
//! worker's `SessionStart` hook. The state then only records which path owns
//! each trigger; it never fetches and never returns a block.

use agent_run_config::provider_config::{BriefDelivery, MemoryBrief};
use agent_run_domain::{HarnessId, Result as DomainResult, error::invalid};
use std::{
    io::Read,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// Heading line of the delimited block given to the worker.
pub const BLOCK_HEADER: &str = "--- Project memory brief (from agent-memory) ---";
/// Closing line of the delimited block.
pub const BLOCK_FOOTER: &str = "--- End of project memory brief ---";
/// Event kind recorded for every brief decision.
pub const EVENT: &str = "memory_brief_v1";

/// Environment names passed through to `agent-memory`; everything else is cleared.
const ENV_ALLOW: &[&str] = &[
    "HOME",
    "USER",
    "LOGNAME",
    "PATH",
    "LANG",
    "LC_ALL",
    "XDG_RUNTIME_DIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
];

/// Why a brief was delivered; part of the recorded event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    /// A fresh native session.
    Start,
    /// A resumed or continued native session.
    Resume,
    /// The harness compacted the session's context.
    Compaction,
}

impl Trigger {
    /// Stable event label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Resume => "resume",
            Self::Compaction => "compaction",
        }
    }
}

/// Closed reason a brief was not delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Skip {
    /// `[memory_brief] enabled = false`.
    Disabled,
    /// The tool printed nothing: no workspace or no notes.
    Empty,
    /// The invocation exceeded `timeout_ms` and was killed.
    Timeout,
    /// The executable could not be started.
    Unavailable,
    /// Nonzero exit status.
    Failed,
    /// Output was not UTF-8, lacked a `digest <16 hex>` first line or exceeded the bound.
    Malformed,
    /// The same digest was already delivered in this attempt.
    Duplicate,
    /// Bridge owns delivery, but this launch carries no `SessionStart` hook
    /// (managed Pool and research roles), so nobody delivers the brief.
    NoHook,
}

impl Skip {
    /// Stable event reason.
    pub fn reason(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Empty => "empty",
            Self::Timeout => "timeout",
            Self::Unavailable => "unavailable",
            Self::Failed => "failed",
            Self::Malformed => "malformed",
            Self::Duplicate => "duplicate",
            Self::NoHook => "no_hook",
        }
    }
}

/// Resolved invocation settings of an enabled brief.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    pub binary: PathBuf,
    pub budget_bytes: u32,
    pub timeout: Duration,
}

/// One fetched brief. `text` is the tool output, trimmed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Brief {
    pub text: String,
    /// Lower-case 16-hex digest from the first line.
    pub digest: String,
}

impl Brief {
    /// The clearly delimited block appended to worker input.
    pub fn block(&self) -> String {
        format!("{BLOCK_HEADER}\n{}\n{BLOCK_FOOTER}", self.text)
    }
}

/// One delivery decision for the caller to record and, when `block` is set, send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decision {
    pub trigger: Trigger,
    /// The delimited block to append, when delivered.
    pub block: Option<String>,
    pub digest: Option<String>,
    /// Byte length of the brief text (0 when none was read).
    pub bytes: usize,
    pub skipped: Option<Skip>,
    /// Service responsible for delivery in this attempt.
    pub delivery: BriefDelivery,
    /// Pull generation on the worker's hook, if any.
    pub pull_generation: Option<u64>,
}

impl Decision {
    /// Content-free event payload: delivery path, trigger, digest, size and
    /// outcome. `delegated` means Bridge was left to deliver, not that it did.
    pub fn event(&self) -> serde_json::Value {
        let outcome = match (&self.block, self.skipped, self.delivery) {
            (Some(_), ..) => "delivered",
            (None, None, BriefDelivery::Bridge) => "delegated",
            (None, ..) => "skipped",
        };
        let mut event = serde_json::json!({
            "version": 1,
            "delivery": self.delivery.label(),
            "trigger": self.trigger.label(),
            "outcome": outcome,
            "bytes": self.bytes,
        });
        if let Some(generation) = self.pull_generation {
            event["pull_generation"] = generation.into();
        }
        if let Some(digest) = &self.digest {
            event["digest"] = digest.clone().into();
        }
        if let Some(skip) = self.skipped {
            event["reason"] = skip.reason().into();
        }
        event
    }
}

/// Configuration state of one attempt's brief.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum Mode {
    /// Not configured (legacy launches, fixtures): no brief, no events.
    #[default]
    Off,
    /// Configured with `enabled = false`: start/resume record `disabled`.
    Disabled,
    On(Settings),
    /// Bridge delivers. `hooked` tells whether this launch carries the
    /// `SessionStart` Bridge hook that asks for the brief.
    Bridge {
        hooked: bool,
    },
}

/// Per-attempt brief state, owned by the engine process of that attempt.
#[derive(Debug, Default)]
pub struct State {
    mode: Mode,
    /// Pull generation on the worker's hook, recorded with every event.
    pull_generation: Option<u64>,
    /// Result fetched before the engine started, consumed by the initial input.
    prefetched: Option<Result<Brief, Skip>>,
    /// Digest delivered last in this attempt.
    delivered: Option<String>,
    /// A compaction happened and no brief has been offered since.
    compacted: bool,
}

impl State {
    /// State for `config`: enabled, disabled or (for `None`) not configured.
    /// `hooked` tells whether this launch carries the harness's `SessionStart`
    /// hook, which Bridge delivery and a shadow Pull generation depend on.
    pub fn new(config: Option<&MemoryBrief>, hooked: bool) -> Self {
        let mode = match config {
            None => Mode::Off,
            Some(config) if !config.enabled => Mode::Disabled,
            Some(config) if config.delivery == BriefDelivery::Bridge => Mode::Bridge { hooked },
            Some(config) => Mode::On(Settings {
                binary: config.binary.clone(),
                budget_bytes: config.budget_bytes,
                timeout: Duration::from_millis(config.timeout_ms),
            }),
        };
        Self {
            mode,
            pull_generation: config.and_then(MemoryBrief::pull).filter(|_| hooked),
            ..Self::default()
        }
    }

    /// A decision without a block, for `trigger` on this attempt's path.
    fn undelivered(&self, trigger: Trigger, skipped: Option<Skip>) -> Decision {
        Decision {
            trigger,
            block: None,
            digest: None,
            bytes: 0,
            skipped,
            delivery: match self.mode {
                Mode::Bridge { .. } => BriefDelivery::Bridge,
                Mode::Off | Mode::Disabled | Mode::On(_) => BriefDelivery::Run,
            },
            pull_generation: self.pull_generation,
        }
    }

    /// Bridge's part in `trigger`: delegated, or skipped without a hook.
    fn delegated(&self, trigger: Trigger, hooked: bool) -> Decision {
        self.undelivered(trigger, (!hooked).then_some(Skip::NoHook))
    }

    /// Fetches the initial brief before the engine is spawned, so the bounded
    /// invocation neither delays the native session nor competes with its
    /// process ownership. Blocking; at most the configured timeout.
    pub fn prefetch(&mut self, cwd: &Path) {
        if let Mode::On(settings) = &self.mode {
            self.prefetched = Some(fetch(settings, cwd));
        }
    }

    /// Marks a native compaction and returns the content-free event to record:
    /// `pending` when Run owes a brief with the next turn, or Bridge's part.
    /// Repeated boundaries before the next Run-sent turn coalesce into one.
    pub fn note_compaction(&mut self) -> Option<serde_json::Value> {
        if self.compacted {
            return None;
        }
        let mut event = match self.mode {
            Mode::Off | Mode::Disabled => return None,
            Mode::On(_) => self.undelivered(Trigger::Compaction, None).event(),
            Mode::Bridge { hooked } => self.delegated(Trigger::Compaction, hooked).event(),
        };
        if matches!(self.mode, Mode::On(_)) {
            event["outcome"] = "pending".into();
        }
        self.compacted = true;
        Some(event)
    }

    /// Whether a compaction was marked since the last Run-sent turn.
    pub fn pending(&self) -> bool {
        self.compacted
    }

    /// Decides the brief for `trigger`. Start/resume use the prefetched result
    /// when present; a compaction fetches anew and clears the pending mark
    /// whatever the outcome. The same digest is not resent within the attempt
    /// except after compaction, where the model lost the earlier copy.
    /// Under Bridge delivery nothing is fetched and no block is returned.
    /// Returns `None` when the feature is not configured, when a compaction
    /// trigger has nothing pending, or when its event was already recorded.
    pub async fn decide(&mut self, trigger: Trigger, cwd: &Path) -> Option<Decision> {
        let settings = match &self.mode {
            Mode::Off => return None,
            Mode::Disabled => {
                return (trigger != Trigger::Compaction)
                    .then(|| self.undelivered(trigger, Some(Skip::Disabled)));
            }
            Mode::Bridge { hooked } => {
                let hooked = *hooked;
                if trigger == Trigger::Compaction {
                    // [`Self::note_compaction`] recorded this one already.
                    self.compacted = false;
                    return None;
                }
                return Some(self.delegated(trigger, hooked));
            }
            Mode::On(settings) => settings.clone(),
        };
        let fetched = if trigger == Trigger::Compaction {
            if !std::mem::take(&mut self.compacted) {
                return None;
            }
            fetch_async(settings, cwd.to_owned()).await
        } else if let Some(prefetched) = self.prefetched.take() {
            prefetched
        } else {
            fetch_async(settings, cwd.to_owned()).await
        };
        let brief = match fetched {
            Ok(brief) => brief,
            Err(skip) => return Some(self.undelivered(trigger, Some(skip))),
        };
        let mut decision = Decision {
            digest: Some(brief.digest.clone()),
            bytes: brief.text.len(),
            ..self.undelivered(trigger, None)
        };
        if trigger != Trigger::Compaction && self.delivered.as_deref() == Some(&brief.digest) {
            decision.skipped = Some(Skip::Duplicate);
            return Some(decision);
        }
        decision.block = Some(brief.block());
        self.delivered = Some(brief.digest);
        Some(decision)
    }
}

/// [`fetch`] on the blocking pool; a join failure counts as a failed invocation.
async fn fetch_async(settings: Settings, cwd: PathBuf) -> Result<Brief, Skip> {
    tokio::task::spawn_blocking(move || fetch(&settings, &cwd))
        .await
        .unwrap_or(Err(Skip::Failed))
}

/// Runs `<binary> brief --cwd <cwd> --budget <n>` once with a cleared
/// environment, null stdin/stderr and the configured bound. Output beyond
/// twice the budget plus 1 KiB is refused rather than truncated.
pub fn fetch(settings: &Settings, cwd: &Path) -> Result<Brief, Skip> {
    use std::process::{Command, Stdio};
    let mut command = Command::new(&settings.binary);
    command
        .arg("brief")
        .arg("--cwd")
        .arg(cwd)
        .arg("--budget")
        .arg(settings.budget_bytes.to_string())
        .current_dir("/")
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for (name, value) in std::env::vars_os() {
        let keep = name
            .to_str()
            .is_some_and(|name| ENV_ALLOW.contains(&name) || name.starts_with("AGENT_MEMORY_"));
        if keep {
            command.env(name, value);
        }
    }
    let limit = settings.budget_bytes as usize * 2 + 1024;
    parse(&run_bounded(command, settings.timeout, limit)?, limit)
}

/// Bound of one `bridge-hook` capability check.
const PULL_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Refuses a Bridge hook that would silently ignore `--pull-gen`, which would
/// leave the worker without a brief under Bridge delivery.
///
/// Hooks before Bridge 0.11 drop extra arguments without a word; a supporting
/// hook reports a malformed generation on stderr and exits 0. The check sends
/// exactly that, with a channel that cannot exist and an empty event, so it
/// reaches no Bridge daemon. Blocking; at most five seconds.
pub fn check_pull_support(hook: &Path, harness: HarnessId) -> DomainResult<()> {
    use std::process::{Command, Stdio};
    let mut command = Command::new(hook);
    command
        .args([
            "/nonexistent/agent-run-pull-check",
            harness.as_str(),
            "--pull-gen",
            "unsupported-check",
        ])
        .current_dir("/")
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let refused = |reason: &str| {
        invalid(format!(
            "[memory_brief] delivery = \"bridge\" cannot use Bridge hook {}: {reason}",
            hook.display()
        ))
    };
    match run_bounded(command, PULL_CHECK_TIMEOUT, 16 * 1024) {
        Ok(notice) if String::from_utf8_lossy(&notice).contains("--pull-gen") => Ok(()),
        Ok(_) => Err(refused(
            "it does not support --pull-gen; install Agent Bridge 0.11.0 or newer",
        )),
        Err(skip) => Err(refused(&format!("support check {}", skip.reason()))),
    }
}

/// Runs `command` once and returns what it wrote to its one piped output
/// stream, reading at most one byte past `limit`.
///
/// The child is spawned through the supervisor's registered spawn path (it
/// may be a child subreaper) in its own process group; on timeout the group
/// is killed while the unreaped leader still pins its ID.
fn run_bounded(
    mut command: std::process::Command,
    timeout: Duration,
    limit: usize,
) -> Result<Vec<u8>, Skip> {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
    let deadline = Instant::now() + timeout;
    let (mut child, claim) =
        agent_run_platform::process::spawn_registered(command).map_err(|_| Skip::Unavailable)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let output: Option<Box<dyn Read + Send>> = match (child.stdout.take(), child.stderr.take()) {
        (Some(stdout), _) => Some(Box::new(stdout)),
        (None, Some(stderr)) => Some(Box::new(stderr)),
        (None, None) => None,
    };
    if let Some(output) = output {
        // A descendant holding the pipe open cannot block the caller: the
        // receive below is bounded by the same deadline.
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let read = output.take(limit as u64 + 1).read_to_end(&mut bytes);
            let _ = sender.send(read.map(|_| bytes));
        });
    }
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            _ => {
                // The leader is unreaped, so its process-group ID is still ours.
                if let Ok(pid) = i32::try_from(child.id()) {
                    // SAFETY: kill(2) takes no pointers; the group ID is pinned by
                    // the unreaped leader, so no unrelated group can be signalled.
                    unsafe { libc::kill(-pid, libc::SIGKILL) };
                }
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    claim.reaped();
    let Some(status) = status else {
        return Err(Skip::Timeout);
    };
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(50));
    let bytes = match receiver.recv_timeout(remaining) {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return Err(Skip::Failed),
        Err(_) => return Err(Skip::Timeout),
    };
    if !status.success() {
        return Err(Skip::Failed);
    }
    Ok(bytes)
}

/// Validates tool output: UTF-8, within `limit`, and a first line naming
/// `digest <16 hex>`. Empty (whitespace-only) output means no brief.
fn parse(bytes: &[u8], limit: usize) -> Result<Brief, Skip> {
    if bytes.len() > limit {
        return Err(Skip::Malformed);
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Skip::Malformed)?
        .trim();
    if text.is_empty() {
        return Err(Skip::Empty);
    }
    let first = text.lines().next().unwrap_or_default();
    let digest = first
        .match_indices("digest ")
        .find_map(|(at, marker)| {
            let candidate = first.get(at + marker.len()..at + marker.len() + 16)?;
            let after = first[at + marker.len() + 16..].chars().next();
            (candidate.bytes().all(|b| b.is_ascii_hexdigit())
                && !after.is_some_and(|c| c.is_ascii_hexdigit()))
            .then(|| candidate.to_ascii_lowercase())
        })
        .ok_or(Skip::Malformed)?;
    Ok(Brief {
        text: text.to_owned(),
        digest,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// Writes an executable `/bin/sh` script standing in for `agent-memory`.
    fn script(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("agent-memory");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn config(binary: PathBuf, timeout_ms: u64) -> MemoryBrief {
        MemoryBrief {
            binary,
            timeout_ms,
            ..MemoryBrief::default()
        }
    }

    #[test]
    fn parse_requires_digest_on_first_line() {
        let brief = parse(b"Project brief digest 0123456789ABCDEF\n- note\n", 4096).unwrap();
        assert_eq!(brief.digest, "0123456789abcdef");
        assert_eq!(brief.text, "Project brief digest 0123456789ABCDEF\n- note");
        assert_eq!(parse(b"  \n", 4096), Err(Skip::Empty));
        assert_eq!(parse(b"no digest\n", 4096), Err(Skip::Malformed));
        assert_eq!(
            parse(b"digest 0123456789abcdef0\n", 4096),
            Err(Skip::Malformed)
        );
        assert_eq!(
            parse(b"x\ndigest 0123456789abcdef\n", 4096),
            Err(Skip::Malformed)
        );
        assert_eq!(parse(&[0xff, 0xfe], 4096), Err(Skip::Malformed));
        assert_eq!(
            parse(b"digest 0123456789abcdef\n", 10),
            Err(Skip::Malformed)
        );
    }

    /// The fake tool receives the documented arguments; the block is delimited.
    #[tokio::test]
    async fn start_fetches_with_documented_arguments_and_delimits_block() {
        let dir = tempfile::tempdir().unwrap();
        let args = dir.path().join("args");
        let binary = script(
            dir.path(),
            &format!(
                "printf '%s ' \"$@\" > '{}'; printf 'brief digest 00112233aabbccdd\\n- fact\\n'",
                args.display()
            ),
        );
        let mut state = State::new(Some(&config(binary, 2000)), true);
        state.prefetch(Path::new("/work/dir"));
        let decision = state.decide(Trigger::Start, Path::new("/x")).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&args).unwrap(),
            "brief --cwd /work/dir --budget 1800 "
        );
        let block = decision.block.as_deref().unwrap();
        assert!(block.starts_with(BLOCK_HEADER));
        assert!(block.ends_with(BLOCK_FOOTER));
        assert!(block.contains("- fact"));
        let event = decision.event();
        assert_eq!(event["outcome"], "delivered");
        assert_eq!(event["trigger"], "start");
        assert_eq!(event["digest"], "00112233aabbccdd");
        assert_eq!(
            event["bytes"],
            "brief digest 00112233aabbccdd\n- fact".len()
        );
        assert!(!event.to_string().contains("fact"));
    }

    /// A repeated digest is skipped except after compaction; boundaries before
    /// the next turn coalesce into one pending delivery.
    #[tokio::test]
    async fn dedupe_by_digest_and_compaction_resends() {
        let dir = tempfile::tempdir().unwrap();
        let binary = script(dir.path(), "echo 'digest 00112233aabbccdd'; echo body");
        let mut state = State::new(Some(&config(binary, 2000)), true);
        let cwd = dir.path();
        assert!(
            state
                .decide(Trigger::Start, cwd)
                .await
                .unwrap()
                .block
                .is_some()
        );
        let again = state.decide(Trigger::Resume, cwd).await.unwrap();
        assert_eq!(again.skipped, Some(Skip::Duplicate));
        assert!(state.decide(Trigger::Compaction, cwd).await.is_none());
        assert_eq!(state.note_compaction().unwrap()["outcome"], "pending");
        assert!(state.note_compaction().is_none());
        assert!(state.pending());
        let compacted = state.decide(Trigger::Compaction, cwd).await.unwrap();
        assert!(compacted.block.is_some(), "resent after compaction");
        assert!(!state.pending());
        assert!(state.decide(Trigger::Compaction, cwd).await.is_none());
    }

    /// Timeout, failure, absence and disabled configuration skip without error.
    #[tokio::test]
    async fn failures_and_disabled_skip() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        let slow = script(cwd, "sleep 5; echo 'digest 00112233aabbccdd'");
        let started = Instant::now();
        let mut state = State::new(Some(&config(slow, 200)), true);
        let decision = state.decide(Trigger::Start, cwd).await.unwrap();
        assert_eq!(decision.skipped, Some(Skip::Timeout));
        assert!(started.elapsed() < Duration::from_secs(3));
        let failing = script(cwd, "echo 'digest 00112233aabbccdd'; exit 3");
        let mut state = State::new(Some(&config(failing, 2000)), true);
        assert_eq!(
            state.decide(Trigger::Start, cwd).await.unwrap().skipped,
            Some(Skip::Failed)
        );
        let empty = script(cwd, "exit 0");
        let mut state = State::new(Some(&config(empty, 2000)), true);
        assert_eq!(
            state.decide(Trigger::Start, cwd).await.unwrap().skipped,
            Some(Skip::Empty)
        );
        let mut state = State::new(Some(&config(cwd.join("missing"), 2000)), true);
        assert_eq!(
            state.decide(Trigger::Start, cwd).await.unwrap().skipped,
            Some(Skip::Unavailable)
        );
        let mut disabled = config(cwd.join("missing"), 2000);
        disabled.enabled = false;
        let mut state = State::new(Some(&disabled), true);
        let decision = state.decide(Trigger::Start, cwd).await.unwrap();
        assert_eq!(decision.skipped, Some(Skip::Disabled));
        assert_eq!(decision.event()["reason"], "disabled");
        assert!(state.note_compaction().is_none());
        let mut off = State::new(None, false);
        assert!(off.decide(Trigger::Start, cwd).await.is_none());
    }

    /// Bridge delivery never runs the tool or yields a block; every trigger is
    /// recorded once as delegated, or as skipped when no hook can ask Bridge.
    #[tokio::test]
    async fn bridge_delivery_only_records_the_delegated_path() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        let ran = cwd.join("ran");
        let mut bridge = config(script(cwd, &format!("touch '{}'", ran.display())), 2000);
        bridge.delivery = BriefDelivery::Bridge;
        bridge.pull_generation = Some(8);
        for (hooked, expected) in [
            (
                true,
                serde_json::json!({"version":1,"delivery":"bridge","outcome":"delegated",
                    "bytes":0,"pull_generation":8}),
            ),
            (
                false,
                serde_json::json!({"version":1,"delivery":"bridge","outcome":"skipped",
                    "bytes":0,"reason":"no_hook"}),
            ),
        ] {
            let event = |trigger: &str| {
                let mut event = expected.clone();
                event["trigger"] = trigger.into();
                event
            };
            let mut state = State::new(Some(&bridge), hooked);
            state.prefetch(cwd);
            for trigger in [Trigger::Start, Trigger::Resume] {
                let decision = state.decide(trigger, cwd).await.unwrap();
                assert_eq!(decision.block, None);
                assert_eq!(decision.event(), event(trigger.label()));
            }
            for _ in 0..2 {
                assert_eq!(state.note_compaction(), Some(event("compaction")));
                assert_eq!(state.note_compaction(), None);
                assert!(state.decide(Trigger::Compaction, cwd).await.is_none());
                assert!(!state.pending());
            }
        }
        assert!(!ran.exists());
    }

    /// A shadow generation is visible on Run's own deliveries.
    #[tokio::test]
    async fn shadow_generation_is_recorded_while_run_delivers() {
        let dir = tempfile::tempdir().unwrap();
        let mut shadow = config(script(dir.path(), "echo 'digest 00112233aabbccdd'"), 2000);
        shadow.pull_generation = Some(7);
        let mut state = State::new(Some(&shadow), true);
        let decision = state.decide(Trigger::Start, dir.path()).await.unwrap();
        assert!(decision.block.is_some());
        assert_eq!(decision.event()["delivery"], "run");
        assert_eq!(decision.event()["pull_generation"], 7);
    }

    /// Only a hook that reports the malformed generation is accepted; a hook
    /// that ignores it, fails or is absent is refused by name.
    #[test]
    fn pull_support_check_refuses_hooks_that_ignore_the_option() {
        let dir = tempfile::tempdir().unwrap();
        let supporting = script(
            dir.path(),
            "[ \"$3\" = --pull-gen ] && echo \"ignored a malformed $3 value\" >&2; exit 0",
        );
        check_pull_support(&supporting, HarnessId::Codex).unwrap();
        for (body, reason) in [
            ("echo 'hook payload is not a JSON object' >&2", "0.11.0"),
            ("exit 1", "failed"),
        ] {
            let hook = script(dir.path(), body);
            let error = check_pull_support(&hook, HarnessId::ClaudeCode)
                .unwrap_err()
                .to_string();
            assert!(error.contains(reason), "{error}");
            assert!(error.contains(&hook.display().to_string()), "{error}");
        }
        let missing = dir.path().join("missing");
        let error = check_pull_support(&missing, HarnessId::Codex).unwrap_err();
        assert!(error.to_string().contains("unavailable"), "{error}");
    }
}
