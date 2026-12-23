//! Delegated-start vocabulary (`docs/delegated-start.md`): the client's model
//! choice and the classification behind it, plus the socket-method arguments.
//!
//! Run never chooses a model; these types only carry and validate the choice a
//! client above Run made.

use crate::{
    Result,
    catalog::ProviderId,
    domain::AgentId,
    error::invalid,
    task_record::{ModelFit, is_label},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Keys of `start` that a delegated request must not carry: the choice owns them.
pub const CHOSEN_KEYS: [&str; 5] = ["provider", "model", "effort", "account", "fast"];

/// The row the client chose. An absent or null effort omits it on start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Choice {
    pub provider: ProviderId,
    pub model: String,
    #[serde(default)]
    pub effort: Option<String>,
}

/// Task tier letter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Tier {
    S,
    A,
    B,
    C,
    D,
    E,
    F,
}

impl Tier {
    /// The tier letter.
    pub fn letter(self) -> char {
        match self {
            Self::S => 'S',
            Self::A => 'A',
            Self::B => 'B',
            Self::C => 'C',
            Self::D => 'D',
            Self::E => 'E',
            Self::F => 'F',
        }
    }
}

/// Exactly one probability per tier.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(non_snake_case)] // The wire keys are the tier letters.
pub struct Probabilities {
    pub S: f64,
    pub A: f64,
    pub B: f64,
    pub C: f64,
    pub D: f64,
    pub E: f64,
    pub F: f64,
}

/// How the client classified the task. Stored as given; Run only validates it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub tier: Tier,
    pub classifier: String,
    pub classifier_model: String,
    pub policy: String,
    pub protected: bool,
    pub probabilities: Probabilities,
}

impl Selection {
    /// Requires Stats-syntax labels and finite probabilities from 0 to 1.
    pub fn validate(&self) -> Result<()> {
        if ![&self.classifier, &self.classifier_model, &self.policy]
            .iter()
            .all(|value| is_label(value))
        {
            return Err(invalid(
                "selection classifier, classifier_model and policy must be labels",
            ));
        }
        let p = &self.probabilities;
        // A NaN fails the range check too.
        if ![p.S, p.A, p.B, p.C, p.D, p.E, p.F]
            .iter()
            .all(|value| (0.0..=1.0).contains(value))
        {
            return Err(invalid("selection probabilities must be from 0 to 1"));
        }
        Ok(())
    }
}

/// `start_selected` arguments. `request` is `start` without [`CHOSEN_KEYS`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartSelectedRequest {
    pub request: Map<String, Value>,
    pub choice: Choice,
    pub selection: Selection,
}

/// `selected_start` arguments.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedStartRequest {
    pub request: Map<String, Value>,
}

/// `tier_rows` arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TierRowsRequest {
    pub profile: String,
    #[serde(default)]
    pub write: bool,
}

/// Default page size of `model_choices_list`.
fn default_choices_limit() -> u32 {
    100
}

/// `model_choices_list` arguments.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelChoicesRequest {
    /// Only rows admitted at or after this Unix time.
    #[serde(default)]
    pub since: Option<f64>,
    /// The `next` cursor of the previous page.
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default = "default_choices_limit")]
    pub limit: u32,
}

/// `selection_examples` arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectionExamplesRequest {
    pub limit: u32,
}

/// One stored choice as `model_choices_list` returns it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelChoice {
    pub agent_id: AgentId,
    pub owner_uid: u32,
    pub request_id: Option<String>,
    pub request_digest: String,
    pub admitted_at: f64,
    pub profile: String,
    pub task: String,
    pub provider: String,
    pub model: String,
    pub effort: Option<String>,
    pub selection: Value,
    pub verdict: Option<String>,
    pub reason: Option<String>,
    pub model_fit: Option<ModelFit>,
    pub rated_at: Option<f64>,
    /// Present and true only when `task` was shortened to fit one frame.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub task_truncated: bool,
}

/// One labelled example of `selection_examples`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectionExample {
    pub agent_id: AgentId,
    pub tier: char,
    pub text: String,
}
