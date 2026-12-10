//! Project memory brief for workers: one bounded `agent-memory brief`
//! invocation and the per-attempt delivery state.
//!
//! The brief is fetched by the supervisor, which runs as the worker's service
//! user, and reaches the worker only as part of native input that Run already
//! sends (the initial input or the next steering/wake turn). Its text is never
//! persisted; callers record only the trigger, digest, size and outcome. Any
//! failure skips the brief and never fails the run.

use agent_run_config::provider_config::MemoryBrief;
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
}

impl Decision {
    /// Content-free event payload: trigger, digest, size and outcome.
    pub fn event(&self) -> serde_json::Value {
        let mut event = serde_json::json!({
            "version": 1,
            "trigger": self.trigger.label(),
            "outcome": if self.block.is_some() { "delivered" } else { "skipped" },
            "bytes": self.bytes,
        });
        if let Some(digest) = &self.digest {
            event["digest"] = digest.clone().into();
        }
        if let Some(skip) = self.skipped {
            event["reason"] = skip.reason().into();
        }
        event
    }
}

/// Content-free event recorded when a compaction makes a brief pending.
pub fn pending_event() -> serde_json::Value {
    serde_json::json!({"version":1,"trigger":"compaction","outcome":"pending"})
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
}

/// Per-attempt brief state, owned by the engine process of that attempt.
#[derive(Debug, Default)]
pub struct State {
    mode: Mode,
    /// Result fetched before the engine started, consumed by the initial input.
    prefetched: Option<Result<Brief, Skip>>,
    /// Digest delivered last in this attempt.
    delivered: Option<String>,
    /// A compaction happened and no brief has been offered since.
    compacted: bool,
}

impl State {
    /// State for `config`: enabled, disabled or (for `None`) not configured.
    pub fn new(config: Option<&MemoryBrief>) -> Self {
        let mode = match config {
            None => Mode::Off,
            Some(config) if !config.enabled => Mode::Disabled,
            Some(config) => Mode::On(Settings {
                binary: config.binary.clone(),
                budget_bytes: config.budget_bytes,
                timeout: Duration::from_millis(config.timeout_ms),
            }),
        };
        Self {
            mode,
            ..Self::default()
        }
    }

    /// Fetches the initial brief before the engine is spawned, so the bounded
    /// invocation neither delays the native session nor competes with its
    /// process ownership. Blocking; at most the configured timeout.
    pub fn prefetch(&mut self, cwd: &Path) {
        if let Mode::On(settings) = &self.mode {
            self.prefetched = Some(fetch(settings, cwd));
        }
    }

    /// Marks a native compaction. Returns true when this makes a brief newly
    /// pending (repeated boundaries before the next turn coalesce into one).
    pub fn note_compaction(&mut self) -> bool {
        if !matches!(self.mode, Mode::On(_)) || self.compacted {
            return false;
        }
        self.compacted = true;
        true
    }

    /// Whether a compaction awaits its brief at the next turn.
    pub fn pending(&self) -> bool {
        self.compacted
    }

    /// Decides the brief for `trigger`. Start/resume use the prefetched result
    /// when present; a compaction fetches anew and clears the pending mark
    /// whatever the outcome. The same digest is not resent within the attempt
    /// except after compaction, where the model lost the earlier copy.
    /// Returns `None` when the feature is not configured, or when a compaction
    /// trigger has nothing pending.
    pub async fn decide(&mut self, trigger: Trigger, cwd: &Path) -> Option<Decision> {
        let settings = match &self.mode {
            Mode::Off => return None,
            Mode::Disabled => {
                return (trigger != Trigger::Compaction).then_some(Decision {
                    trigger,
                    block: None,
                    digest: None,
                    bytes: 0,
                    skipped: Some(Skip::Disabled),
                });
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
            Err(skip) => {
                return Some(Decision {
                    trigger,
                    block: None,
                    digest: None,
                    bytes: 0,
                    skipped: Some(skip),
                });
            }
        };
        let bytes = brief.text.len();
        let digest = Some(brief.digest.clone());
        if trigger != Trigger::Compaction && self.delivered.as_deref() == Some(&brief.digest) {
            return Some(Decision {
                trigger,
                block: None,
                digest,
                bytes,
                skipped: Some(Skip::Duplicate),
            });
        }
        self.delivered = Some(brief.digest.clone());
        Some(Decision {
            trigger,
            block: Some(brief.block()),
            digest,
            bytes,
            skipped: None,
        })
    }
}

/// [`fetch`] on the blocking pool; a join failure counts as a failed invocation.
async fn fetch_async(settings: Settings, cwd: PathBuf) -> Result<Brief, Skip> {
    tokio::task::spawn_blocking(move || fetch(&settings, &cwd))
        .await
        .unwrap_or(Err(Skip::Failed))
}

/// Runs `<binary> brief --cwd <cwd> --budget <n>` once with a cleared
/// environment, null stdin/stderr and the configured bound.
///
/// The child is spawned through the supervisor's registered spawn path (it
/// may be a child subreaper) in its own process group; on timeout the group
/// is killed while the unreaped leader still pins its ID. Output beyond twice
/// the budget plus 1 KiB is refused rather than truncated.
pub fn fetch(settings: &Settings, cwd: &Path) -> Result<Brief, Skip> {
    use std::os::unix::process::CommandExt;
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
    command.process_group(0);
    let deadline = Instant::now() + settings.timeout;
    let (mut child, claim) =
        agent_run_platform::process::spawn_registered(command).map_err(|_| Skip::Unavailable)?;
    let limit = settings.budget_bytes as usize * 2 + 1024;
    let (sender, receiver) = std::sync::mpsc::channel();
    if let Some(stdout) = child.stdout.take() {
        // A descendant holding the pipe open cannot block the caller: the
        // receive below is bounded by the same deadline.
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let read = stdout.take(limit as u64 + 1).read_to_end(&mut bytes);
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
    parse(&bytes, limit)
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
        let mut state = State::new(Some(&config(binary, 2000)));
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
        let mut state = State::new(Some(&config(binary, 2000)));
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
        assert!(state.note_compaction());
        assert!(!state.note_compaction());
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
        let mut state = State::new(Some(&config(slow, 200)));
        let decision = state.decide(Trigger::Start, cwd).await.unwrap();
        assert_eq!(decision.skipped, Some(Skip::Timeout));
        assert!(started.elapsed() < Duration::from_secs(3));
        let failing = script(cwd, "echo 'digest 00112233aabbccdd'; exit 3");
        let mut state = State::new(Some(&config(failing, 2000)));
        assert_eq!(
            state.decide(Trigger::Start, cwd).await.unwrap().skipped,
            Some(Skip::Failed)
        );
        let empty = script(cwd, "exit 0");
        let mut state = State::new(Some(&config(empty, 2000)));
        assert_eq!(
            state.decide(Trigger::Start, cwd).await.unwrap().skipped,
            Some(Skip::Empty)
        );
        let mut state = State::new(Some(&config(cwd.join("missing"), 2000)));
        assert_eq!(
            state.decide(Trigger::Start, cwd).await.unwrap().skipped,
            Some(Skip::Unavailable)
        );
        let mut disabled = config(cwd.join("missing"), 2000);
        disabled.enabled = false;
        let mut state = State::new(Some(&disabled));
        let decision = state.decide(Trigger::Start, cwd).await.unwrap();
        assert_eq!(decision.skipped, Some(Skip::Disabled));
        assert_eq!(decision.event()["reason"], "disabled");
        assert!(!state.note_compaction());
        let mut off = State::new(None);
        assert!(off.decide(Trigger::Start, cwd).await.is_none());
    }
}
