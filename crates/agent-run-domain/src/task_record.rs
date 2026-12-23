//! Task-record v1 vocabulary shared by the tools, store and exporter.
//!
//! The normative contract is `docs/task-records.md`: Run produces one record
//! per terminal execution, and orchestrators qualify executions with a resume
//! reason, a replacement link and an explicit verdict. Records carry labels,
//! enums, counts and durations only; note text never leaves Run.

use crate::{Result, domain::AgentId, error::invalid};
use serde::{Deserialize, Serialize};

/// Version of the exported record shape (`record_version`).
pub const RECORD_VERSION: u32 = 1;
/// Version of the timing and work-metric definitions (`metrics_version`).
pub const METRICS_VERSION: u32 = 1;
/// Maximum characters of a verdict note.
pub const MAX_NOTE_CHARS: usize = 200;

/// Why an execution was started by `resume`. Absence is exported as `unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeReason {
    /// The previous result was not acceptable as is; this round fixes it.
    Rework,
    /// The previous result stood; additional work on the same topic.
    FollowUp,
    /// The previous result stood; the next planned step.
    NextStep,
}

impl ResumeReason {
    /// Stable wire and storage spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rework => "rework",
            Self::FollowUp => "follow_up",
            Self::NextStep => "next_step",
        }
    }

    /// Parses a stored or wire spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "rework" => Some(Self::Rework),
            "follow_up" => Some(Self::FollowUp),
            "next_step" => Some(Self::NextStep),
            _ => None,
        }
    }
}

/// The orchestrator's decision on one execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The result was accepted.
    Accept,
    /// The result was rejected.
    Reject,
}

impl Verdict {
    /// Stable wire and storage spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accept => "accept",
            Self::Reject => "reject",
        }
    }

    /// Parses a stored or wire spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "accept" => Some(Self::Accept),
            "reject" => Some(Self::Reject),
            _ => None,
        }
    }
}

/// Optional verdict qualification; the same set as the Stats `Reason` enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerdictReason {
    /// The solution was wrong.
    WrongSolution,
    /// The solution was incomplete.
    Incomplete,
    /// The worker lacked access it needed.
    MissingAccess,
    /// The change broke something else.
    BrokeOther,
    /// The environment, not the model, decided the result.
    Environment,
    /// Any other reason.
    Other,
}

impl VerdictReason {
    /// Stable wire and storage spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WrongSolution => "wrong_solution",
            Self::Incomplete => "incomplete",
            Self::MissingAccess => "missing_access",
            Self::BrokeOther => "broke_other",
            Self::Environment => "environment",
            Self::Other => "other",
        }
    }

    /// Parses a stored or wire spelling.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "wrong_solution" => Self::WrongSolution,
            "incomplete" => Self::Incomplete,
            "missing_access" => Self::MissingAccess,
            "broke_other" => Self::BrokeOther,
            "environment" => Self::Environment,
            "other" => Self::Other,
            _ => return None,
        })
    }
}

/// Whether the chosen model suited the task, apart from the result's verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelFit {
    /// A stronger model was needed.
    TooWeak,
    /// The model suited the task.
    Fits,
    /// A weaker model would have done.
    StrongerThanNeeded,
}

impl ModelFit {
    /// Stable wire and storage spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TooWeak => "too_weak",
            Self::Fits => "fits",
            Self::StrongerThanNeeded => "stronger_than_needed",
        }
    }

    /// Parses a stored or wire spelling.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "too_weak" => Self::TooWeak,
            "fits" => Self::Fits,
            "stronger_than_needed" => Self::StrongerThanNeeded,
            _ => return None,
        })
    }
}

/// Public `rate` arguments, shared by CLI, MCP and the operator socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateRequest {
    /// Public agent id or a historical execution alias.
    pub agent_id: AgentId,
    /// The orchestrator's decision.
    pub verdict: Verdict,
    /// Optional qualification, allowed with either verdict.
    #[serde(default, deserialize_with = "reason_or_invalid")]
    pub reason: Option<VerdictReason>,
    /// Optional private note; never exported.
    #[serde(default)]
    pub note: Option<String>,
    /// Execution to rate; the default is the latest execution.
    #[serde(default)]
    pub sequence: Option<std::num::NonZeroU32>,
    /// Judgement of the model choice; omission keeps the stored value.
    #[serde(default)]
    pub model_fit: Option<ModelFit>,
}

/// Decodes an optional reason, keeping unknown spellings as a typed
/// `invalid_reason` failure rather than a generic shape error.
fn reason_or_invalid<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<VerdictReason>, D::Error> {
    let value = Option::<String>::deserialize(deserializer)?;
    value
        .map(|value| {
            VerdictReason::parse(&value).ok_or_else(|| {
                serde::de::Error::custom(
                    "invalid_reason: reason must be one of wrong_solution, incomplete, missing_access, broke_other, environment, other",
                )
            })
        })
        .transpose()
}

impl RateRequest {
    /// Checks the note bound: at most 200 characters and no control characters.
    pub fn validate(&self) -> Result<()> {
        if let Some(note) = &self.note
            && (note.chars().count() > MAX_NOTE_CHARS || note.chars().any(char::is_control))
        {
            return Err(invalid(
                "invalid_note: note must have at most 200 characters and no control characters",
            ));
        }
        Ok(())
    }
}

/// Result of one `rate` call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RateResult {
    /// Public agent id.
    pub agent_id: AgentId,
    /// Rated execution.
    pub sequence: u32,
    /// Stored verdict.
    pub verdict: Verdict,
    /// Stored reason.
    pub reason: Option<VerdictReason>,
    /// Whether an earlier, different verdict was overwritten.
    pub replaced: bool,
    /// Unix seconds of the stored verdict.
    pub rated_at: f64,
}

/// Whether `value` matches the Stats label syntax: 1–128 bytes of
/// `[A-Za-z0-9._:/\[\]-]`.
pub fn is_label(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:/[]-".contains(&b))
}

/// Whether `value` matches Run's failure-kind syntax: 1–128 bytes of
/// `[A-Za-z0-9_.-]`.
pub fn is_failure_kind(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn enums_round_trip_their_contract_spellings() {
        for reason in [
            ResumeReason::Rework,
            ResumeReason::FollowUp,
            ResumeReason::NextStep,
        ] {
            assert_eq!(ResumeReason::parse(reason.as_str()), Some(reason));
            assert_eq!(json!(reason), json!(reason.as_str()));
        }
        assert_eq!(ResumeReason::parse("unknown"), None);
        for reason in [
            "wrong_solution",
            "incomplete",
            "missing_access",
            "broke_other",
            "environment",
            "other",
        ] {
            assert_eq!(VerdictReason::parse(reason).unwrap().as_str(), reason);
        }
    }

    #[test]
    fn rate_request_rejects_bad_reason_and_note() {
        let request: RateRequest = serde_json::from_value(
            json!({"agent_id":"ag-20261203-105322-cdd7329fb6","verdict":"accept"}),
        )
        .unwrap();
        assert!(request.validate().is_ok());
        let error = serde_json::from_value::<RateRequest>(
            json!({"agent_id":"ag-20261203-105322-cdd7329fb6","verdict":"accept","reason":"nope"}),
        )
        .unwrap_err();
        assert!(error.to_string().contains("invalid_reason"));
        let request: RateRequest = serde_json::from_value(json!({
            "agent_id":"ag-20261203-105322-cdd7329fb6","verdict":"reject","note":"x".repeat(201)
        }))
        .unwrap();
        assert!(request.validate().is_err());
        let request: RateRequest = serde_json::from_value(json!({
            "agent_id":"ag-20261203-105322-cdd7329fb6","verdict":"reject","note":"line\nbreak"
        }))
        .unwrap();
        assert!(request.validate().is_err());
        assert!(
            serde_json::from_value::<RateRequest>(
                json!({"agent_id":"ag-20261203-105322-cdd7329fb6","verdict":"maybe"})
            )
            .is_err()
        );
    }

    #[test]
    fn labels_follow_the_stats_syntax() {
        assert!(is_label("zai-main::coding"));
        assert!(is_label("claude-opus-5-5[1m]"));
        assert!(!is_label(""));
        assert!(!is_label("has space"));
        assert!(!is_label(&"a".repeat(129)));
        assert!(is_failure_kind("worker_failed"));
        assert!(!is_failure_kind("a:b"));
    }
}
