//! Provider failure report: the closed contract that tells an orchestrator a
//! run failed because the model provider failed (HTTP 429, 5xx, quota, auth,
//! context, policy), not because Run or the harness did.
//!
//! The report is diagnostic. It is produced by the adapter's provider error
//! map from harness evidence, recorded once per terminal execution as the
//! `provider_failure` event, and projected into completion notices, `answer`
//! and `list_agents`. It never drives quota failover, cooldowns or admission;
//! those stay on the authoritative native signals.

use serde::{Deserialize, Serialize};

/// Event kind carrying the [`ProviderFailure`] of a terminal execution.
pub const PROVIDER_FAILURE_EVENT: &str = "provider_failure";

/// Who caused a failed, timed-out or lost execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureSource {
    /// The model provider (API errors, quota, auth, overload, policy).
    Provider,
    /// Run itself (admission, supervision, ownership, storage, transport).
    Run,
    /// The native harness process (exit, protocol, missing answer).
    Harness,
    /// The worker's own report or its missing explicit finish.
    Worker,
}

impl FailureSource {
    /// Stable wire spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::Run => "run",
            Self::Harness => "harness",
            Self::Worker => "worker",
        }
    }
}

/// Failure kinds that are by themselves provider evidence.
const PROVIDER_KINDS: &[&str] = &[
    "quota_exhausted",
    "billing_unavailable",
    "auth_failed",
    "auth_error",
    "provider_error",
    "provider_overloaded",
    "rate_limited",
];

/// Failure kinds of the native harness process or its protocol.
const HARNESS_KINDS: &[&str] = &[
    "engine_error",
    "engine_failed",
    "runtime_failed",
    "nonzero_exit",
    "empty_result",
    "cut_off",
    "no_answer",
    "max_turns",
    "uncorrelated_result",
    "ambiguous_result",
    "malformed_engine_json",
    "engine_transport_eof",
    "engine_transport_failure",
    "engine_vanished",
    "engine_group_survived",
    "interrupted",
    "opencode_native_failed",
    "answer_incomplete",
    "late_error",
    "codex_sandboxError",
    "codex_threadRollbackFailed",
    "codex_other",
];

/// Attributes a terminal failure. `None` for statuses that are not failures.
/// A worker's own verdict wins, then recorded provider evidence, then the
/// failure kind's family; anything unrecognized is attributed to Run.
pub fn failure_source(
    status: &str,
    failure_kind: Option<&str>,
    provider_failure: bool,
) -> Option<FailureSource> {
    if !matches!(status, "failed" | "timed_out" | "lost") {
        return None;
    }
    let kind = failure_kind.unwrap_or("");
    Some(
        if kind.starts_with("worker_") || matches!(kind, "ended_without_finish") {
            FailureSource::Worker
        } else if provider_failure
            || PROVIDER_KINDS.contains(&kind)
            || (kind.starts_with("codex_") && !HARNESS_KINDS.contains(&kind))
        {
            FailureSource::Provider
        } else if HARNESS_KINDS.contains(&kind) {
            FailureSource::Harness
        } else {
            FailureSource::Run
        },
    )
}

/// One classified provider failure of a terminal execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderFailure {
    /// Closed class from the provider error map (`rate_limited`,
    /// `quota_exhausted`, `provider_server_error`, `overloaded`,
    /// `auth_expired`, `logged_out`, `context_too_long`, `content_rejected`,
    /// `network_timeout`, `unknown_provider_error`).
    pub class: String,
    /// `transient`, `persistent` or `unknown`.
    pub persistence: String,
    /// Trusted provider id of the attempt (never taken from payloads).
    pub provider: String,
    /// Display name of the provider's service, when the map knows it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_label: Option<String>,
    /// Trusted harness id of the attempt.
    pub harness: String,
    /// Latest provider HTTP status, when reported.
    #[serde(default)]
    pub http_status: Option<u16>,
    /// Provider-specific numeric error code (for example z.ai `1234`).
    #[serde(default)]
    pub provider_code: Option<String>,
    /// Harness-native error identifier (for example `claude.server_error`).
    #[serde(default)]
    pub native_error: Option<String>,
    /// Failed provider calls observed in the attempt, when the harness
    /// exposes its retries.
    #[serde(default)]
    pub attempts: Option<u32>,
    /// Epoch seconds of the first observed provider error.
    #[serde(default)]
    pub first_at: Option<f64>,
    /// Epoch seconds of the last observed provider error.
    #[serde(default)]
    pub last_at: Option<f64>,
    /// Run stopped the attempt after repeated identical server errors
    /// instead of waiting out the harness's own retry loop.
    #[serde(default)]
    pub early_stopped: bool,
    /// This execution resumed one that failed with the same class; a resume
    /// replays the same native context.
    #[serde(default)]
    pub repeated_after_resume: bool,
    /// Closed recommended action: `retry_later`, `switch_provider`,
    /// `fresh_start_with_summary`, `owner_login`, `revise_request`,
    /// `inspect`.
    pub action: String,
    /// One-sentence English recommendation.
    pub advice: String,
}

/// Whether `value` is a 1..=64 byte `[A-Za-z0-9_.-]` token.
fn token(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

/// Whether `value` is 1..=`max` bytes of control-free text.
fn text(value: &str, max: usize) -> bool {
    (1..=max).contains(&value.len()) && !value.chars().any(char::is_control)
}

/// Formats epoch seconds as UTC `HH:MM`.
fn clock(at: f64) -> Option<String> {
    let at = chrono::DateTime::from_timestamp(at.floor() as i64, 0)?;
    Some(at.format("%H:%M").to_string())
}

impl ProviderFailure {
    /// Checks that every field stays within its bounded, display-safe shape.
    pub fn validate(&self) -> bool {
        token(&self.class)
            && matches!(
                self.persistence.as_str(),
                "transient" | "persistent" | "unknown"
            )
            && text(&self.provider, 128)
            && self.provider_label.as_deref().is_none_or(|v| text(v, 64))
            && token(&self.harness)
            && self.provider_code.as_deref().is_none_or(token)
            && self.native_error.as_deref().is_none_or(token)
            && self.http_status.is_none_or(|s| (100..=599).contains(&s))
            && [self.first_at, self.last_at]
                .iter()
                .flatten()
                .all(|at| at.is_finite() && *at >= 0.0)
            && token(&self.action)
            && text(&self.advice, 512)
    }

    /// One-line description such as `glm (z.ai) provider_server_error HTTP
    /// 500 code 1234, 11 attempts 11:33–12:09 UTC`.
    pub fn summary(&self) -> String {
        let mut line = self.provider.clone();
        if let Some(label) = &self.provider_label
            && !self.provider.eq_ignore_ascii_case(label)
        {
            line.push_str(&format!(" ({label})"));
        }
        line.push(' ');
        line.push_str(&self.class);
        if let Some(status) = self.http_status {
            line.push_str(&format!(" HTTP {status}"));
        }
        if let Some(code) = &self.provider_code {
            line.push_str(&format!(" code {code}"));
        }
        if self.http_status.is_none()
            && self.provider_code.is_none()
            && let Some(native) = &self.native_error
        {
            line.push_str(&format!(" ({native})"));
        }
        if let Some(attempts) = self.attempts.filter(|n| *n > 0) {
            let noun = if attempts == 1 { "attempt" } else { "attempts" };
            line.push_str(&format!(", {attempts} {noun}"));
            match (self.first_at.and_then(clock), self.last_at.and_then(clock)) {
                (Some(first), Some(last)) if first != last => {
                    line.push_str(&format!(" {first}–{last} UTC"));
                }
                (Some(first), _) => line.push_str(&format!(" at {first} UTC")),
                _ => {}
            }
        }
        line
    }

    /// Notice lines, without list markers: attribution, the failure, the
    /// recommendation and, when relevant, the early-stop and resume notes.
    pub fn lines(&self) -> Vec<String> {
        let mut failure = format!(
            "Provider failure: {} ({}); Run itself is healthy.",
            self.summary(),
            self.persistence
        );
        if self.early_stopped {
            failure.push_str(
                " Run stopped the attempt early after repeated identical provider errors.",
            );
        }
        let mut lines = vec![failure, format!("Recommended: {}", self.advice)];
        if self.repeated_after_resume {
            lines.push(
                "Resume note: this execution resumed a run that failed with the same provider error; resuming replays the same native context, so prefer a fresh start with a summary or another provider."
                    .into(),
            );
        }
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> ProviderFailure {
        ProviderFailure {
            class: "provider_server_error".into(),
            persistence: "transient".into(),
            provider: "glm".into(),
            provider_label: Some("z.ai".into()),
            harness: "claude".into(),
            http_status: Some(500),
            provider_code: Some("1234".into()),
            native_error: Some("claude.server_error".into()),
            attempts: Some(11),
            // 2026-12-08 11:33:20 and 12:09:05 UTC.
            first_at: Some(1_796_729_600.0),
            last_at: Some(1_796_731_745.0),
            early_stopped: false,
            repeated_after_resume: false,
            action: "fresh_start_with_summary".into(),
            advice: "Start fresh with a summary or use another provider.".into(),
        }
    }

    /// The summary names provider, class, status, code, attempts and window.
    #[test]
    fn summary_is_explicit_about_the_provider() {
        let failure = sample();
        assert!(failure.validate());
        assert_eq!(
            failure.summary(),
            "glm (z.ai) provider_server_error HTTP 500 code 1234, 11 attempts 11:33–12:09 UTC"
        );
        let lines = failure.lines();
        assert!(lines[0].ends_with("(transient); Run itself is healthy."));
        assert_eq!(
            lines[1],
            "Recommended: Start fresh with a summary or use another provider."
        );
        assert_eq!(lines.len(), 2);
    }

    /// Early stop and resume notes are explicit; a native error is shown
    /// only without status or code.
    #[test]
    fn notes_and_native_fallback() {
        let mut failure = sample();
        failure.early_stopped = true;
        failure.repeated_after_resume = true;
        let lines = failure.lines();
        assert!(lines[0].contains("stopped the attempt early"));
        assert!(lines[2].contains("resuming replays the same native context"));
        failure.http_status = None;
        failure.provider_code = None;
        failure.attempts = None;
        assert_eq!(
            failure.summary(),
            "glm (z.ai) provider_server_error (claude.server_error)"
        );
    }

    /// Unbounded or malformed fields are rejected.
    #[test]
    fn validation_bounds_fields() {
        for mutate in [
            (|f: &mut ProviderFailure| f.class = "has space".into()) as fn(&mut ProviderFailure),
            |f| f.persistence = "maybe".into(),
            |f| f.advice = "x".repeat(513),
            |f| f.advice = "line\nbreak".into(),
            |f| f.http_status = Some(42),
            |f| f.provider_code = Some("[1234]".into()),
            |f| f.first_at = Some(f64::NAN),
        ] {
            let mut failure = sample();
            mutate(&mut failure);
            assert!(!failure.validate(), "{failure:?}");
        }
    }

    /// Worker verdicts win; provider evidence or provider kinds come next;
    /// harness kinds and everything else follow; non-failures have no source.
    #[test]
    fn failure_source_attribution() {
        use FailureSource::*;
        for (status, kind, provider, expected) in [
            ("succeeded", None, true, None),
            ("cancelled", None, false, None),
            ("failed", Some("worker_failed"), true, Some(Worker)),
            ("failed", Some("ended_without_finish"), false, Some(Worker)),
            ("failed", Some("engine_error"), true, Some(Provider)),
            ("failed", Some("engine_error"), false, Some(Harness)),
            ("failed", Some("quota_exhausted"), false, Some(Provider)),
            (
                "failed",
                Some("codex_internalServerError"),
                false,
                Some(Provider),
            ),
            ("failed", Some("codex_sandboxError"), false, Some(Harness)),
            ("failed", Some("supervisor_dead"), false, Some(Run)),
            ("timed_out", None, false, Some(Run)),
            ("lost", None, false, Some(Run)),
        ] {
            assert_eq!(
                failure_source(status, kind, provider),
                expected,
                "{status} {kind:?} {provider}"
            );
        }
    }
}
