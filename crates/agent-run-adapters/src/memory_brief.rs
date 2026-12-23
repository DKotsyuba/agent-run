//! Project memory brief for workers: the content-free records of one attempt.
//!
//! Agent Bridge hands over the brief through the worker's `SessionStart` hook.
//! Run never fetches or sends one. The state only records which triggers were
//! left to Bridge, and
//! [`check_pull_support`](crate::memory_brief::check_pull_support) refuses a
//! hook that would ignore the request.

use agent_run_config::provider_config::MemoryBrief;
use agent_run_domain::{HarnessId, Result as DomainResult, error::invalid};
use std::{
    io::Read,
    path::Path,
    time::{Duration, Instant},
};

/// Event kind recorded for every brief decision.
pub const EVENT: &str = "memory_brief_v1";

/// Why a brief was due; part of the recorded event.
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

/// Why the `bridge-hook` capability check did not finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckFailure {
    /// The check exceeded its bound and was killed.
    Timeout,
    /// The executable could not be started.
    Unavailable,
    /// Nonzero exit status or unreadable output.
    Failed,
}

impl CheckFailure {
    /// Stable reason shown in the refusal.
    fn reason(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Unavailable => "unavailable",
            Self::Failed => "failed",
        }
    }
}

/// Configuration state of one attempt's brief.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Mode {
    /// Not configured (legacy launches, OpenCode, fixtures): no events.
    #[default]
    Off,
    /// Disabled, or without a Pull generation: start/resume record `disabled`.
    Disabled,
    /// Bridge delivers, asked by the launch's `SessionStart` hook.
    Bridge,
}

/// Per-attempt brief state, owned by the engine process of that attempt.
#[derive(Debug, Default)]
pub struct State {
    mode: Mode,
    /// Pull generation on the worker's hook, recorded with every event.
    pull_generation: Option<u64>,
    /// A compaction of this attempt was recorded.
    compacted: bool,
}

impl State {
    /// State for `config`: delivered by Bridge, disabled or (for `None`) not
    /// configured.
    pub fn new(config: Option<&MemoryBrief>) -> Self {
        let pull_generation = config.and_then(MemoryBrief::pull);
        let mode = match config {
            None => Mode::Off,
            Some(_) if pull_generation.is_none() => Mode::Disabled,
            Some(_) => Mode::Bridge,
        };
        Self {
            mode,
            pull_generation,
            compacted: false,
        }
    }

    /// The content-free event of `trigger` with `outcome`.
    fn event(&self, trigger: Trigger, outcome: &str) -> serde_json::Value {
        let mut event = serde_json::json!({
            "version": 1,
            "delivery": "bridge",
            "trigger": trigger.label(),
            "outcome": outcome,
            "bytes": 0,
        });
        if let Some(generation) = self.pull_generation {
            event["pull_generation"] = generation.into();
        }
        event
    }

    /// The event to record for a start or resume: `delegated` means Bridge was
    /// left to deliver, not that it did. `None` when nothing is configured.
    pub fn decide(&self, trigger: Trigger) -> Option<serde_json::Value> {
        match self.mode {
            Mode::Off => None,
            Mode::Disabled => {
                let mut event = self.event(trigger, "skipped");
                event["reason"] = "disabled".into();
                Some(event)
            }
            Mode::Bridge => Some(self.event(trigger, "delegated")),
        }
    }

    /// Marks a native compaction and returns the event to record, only for the
    /// first one of the attempt: a harness may report one compaction twice.
    pub fn note_compaction(&mut self) -> Option<serde_json::Value> {
        if self.mode != Mode::Bridge || std::mem::replace(&mut self.compacted, true) {
            return None;
        }
        Some(self.event(Trigger::Compaction, "delegated"))
    }

    /// The content-free event saying that the launch's `SessionStart` hook did
    /// not do its part (`reason`: `hook_failed` or `hooks_disabled`), or
    /// `None` when the launch carries no generation.
    pub fn hook_failure(&self, trigger: Trigger, reason: &str) -> Option<serde_json::Value> {
        self.pull_generation?;
        let mut event = self.event(trigger, "failed");
        event["reason"] = reason.into();
        Some(event)
    }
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
        Err(failure) => Err(refused(&format!("support check {}", failure.reason()))),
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
) -> Result<Vec<u8>, CheckFailure> {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
    let deadline = Instant::now() + timeout;
    let (mut child, claim) = agent_run_platform::process::spawn_registered(command)
        .map_err(|_| CheckFailure::Unavailable)?;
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
        return Err(CheckFailure::Timeout);
    };
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(50));
    let bytes = match receiver.recv_timeout(remaining) {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return Err(CheckFailure::Failed),
        Err(_) => return Err(CheckFailure::Timeout),
    };
    if !status.success() {
        return Err(CheckFailure::Failed);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    /// Writes an executable `/bin/sh` script standing in for a `bridge-hook`.
    fn script(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("bridge-hook");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    /// Start and resume are recorded as delegated, a repeated compaction report
    /// only once.
    #[test]
    fn bridge_delivery_records_the_delegated_path() {
        let config = MemoryBrief {
            pull_generation: Some(8),
            ..MemoryBrief::default()
        };
        let event = |trigger: &str| {
            serde_json::json!({"version":1,"delivery":"bridge","outcome":"delegated",
                "bytes":0,"pull_generation":8,"trigger":trigger})
        };
        let mut state = State::new(Some(&config));
        for trigger in [Trigger::Start, Trigger::Resume] {
            assert_eq!(state.decide(trigger), Some(event(trigger.label())));
        }
        assert_eq!(state.note_compaction(), Some(event("compaction")));
        assert_eq!(state.note_compaction(), None);
    }

    /// Without a generation, or disabled, no worker is told to fetch a brief.
    #[test]
    fn without_a_hook_nothing_is_delegated() {
        let disabled = MemoryBrief {
            enabled: false,
            pull_generation: Some(8),
            ..MemoryBrief::default()
        };
        for config in [disabled, MemoryBrief::default()] {
            let mut state = State::new(Some(&config));
            let event = state.decide(Trigger::Start).unwrap();
            assert_eq!(event["outcome"], "skipped");
            assert_eq!(event["reason"], "disabled");
            assert_eq!(state.note_compaction(), None);
            assert_eq!(state.hook_failure(Trigger::Start, "hook_failed"), None);
        }
        assert_eq!(State::new(None).decide(Trigger::Start), None);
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
