//! Delegated start (`docs/delegated-start.md`): a client above Run classifies
//! a task and chooses a model row; Run offers the ranked rows, admits the
//! chosen one through the ordinary start path and keeps the choice. Run never
//! chooses a model and reads no classifier.

use crate::{Result, agent_identity, capacity::pace_adapter, service::Service, state::Store};
use agent_run_domain::{
    Error, ProviderStartRequest, canonical,
    domain::{AgentId, now},
    error::invalid,
    selection::{
        CHOSEN_KEYS, Choice, ModelChoicesRequest, SelectedStartRequest, SelectionExamplesRequest,
        StartSelectedRequest, TierRowsRequest,
    },
};
use serde_json::{Map, Value, json};

/// Largest page of `model_choices_list`.
const MAX_CHOICES: u32 = 100;
/// Largest `selection_examples` request.
const MAX_EXAMPLES: u32 = 200;

/// Digest of the delegated request alone: the canonical start intent without
/// the fields the choice supplies. Choice and selection never enter it.
pub(crate) fn delegated_digest(request: &ProviderStartRequest) -> Result<String> {
    let mut value = serde_json::to_value(request)?;
    if let Some(object) = value.as_object_mut() {
        for key in CHOSEN_KEYS {
            object.remove(key);
        }
    }
    Ok(canonical::sha256_hex(&value, true))
}

/// The answer to a failure after the delegated admission committed. It is a
/// `RuntimeError`, never a code that proves nothing was admitted.
pub(crate) fn admitted_failure(error: &Error) -> Error {
    Error::Runtime(format!(
        "delegated start was admitted but its answer failed: {}",
        error.public().message
    ))
}

/// Completes a delegated request with the fields a choice supplies, decoding it
/// with the strict rules of `start`. The orchestrator is required.
fn delegated_request(
    mut request: Map<String, Value>,
    choice: &Choice,
) -> Result<ProviderStartRequest> {
    if let Some(key) = CHOSEN_KEYS.iter().find(|key| request.contains_key(**key)) {
        return Err(invalid(format!(
            "a delegated request must not set {key}; the choice does"
        )));
    }
    request.insert("provider".into(), json!(choice.provider));
    request.insert("model".into(), json!(choice.model));
    request.insert("effort".into(), json!(choice.effort));
    let request: ProviderStartRequest = serde_json::from_value(Value::Object(request))
        .map_err(|error| invalid(format!("invalid start request: {error}")))?;
    if request.orchestrator.is_none() {
        return Err(invalid("a delegated request requires orchestrator"));
    }
    Ok(request)
}

impl Service {
    /// Ranked tier rows for one profile, on one fresh Quota pace read.
    pub async fn tier_rows(&self, request: TierRowsRequest) -> Result<Value> {
        let (config, _) = self.current_provider_config()?;
        let pace = pace_adapter::fetch_pace(config.capacity.quota.as_ref()).await;
        let home = self.home.clone();
        self.read(move |store| {
            crate::capacity::provider_catalog::tier_rows_at(
                store,
                &home,
                &config,
                &request.profile,
                request.write,
                &pace,
                now(),
            )
        })
        .await
    }

    /// Admits the chosen row like `start` and hands a new attempt to its
    /// supervisor. The result adds the stored `choice` and `selection`.
    pub async fn start_selected(&self, call: StartSelectedRequest) -> Result<Value> {
        call.selection.validate()?;
        self.peer_uid()?;
        let request = delegated_request(call.request.clone(), &call.choice)?;
        let caller = request.orchestrator.clone();
        let admitted = self
            .admit_provider_with(
                request,
                crate::service::PROVIDER_STALE_RETRIES,
                None,
                Some(call.selection),
                &mut |_, _| Ok(()),
            )
            .await;
        let mut result = match admitted {
            Ok(result) => result,
            // A concurrent call with the same intent may have won while this
            // call's own row was being refused: its start is the answer.
            Err(error) => {
                match self.selected_replay(delegated_request(call.request, &call.choice)?) {
                    Ok(Some(result)) => result,
                    _ => {
                        self.remember_blocked_start(&error, caller).await?;
                        return Err(error);
                    }
                }
            }
        };
        // The admission is committed from here on. A replay (`created=false`)
        // hands nothing off.
        let answer = async {
            self.hand_off_provider(&mut result).await?;
            self.selected_receipt(result)
        };
        answer.await.map_err(|error| admitted_failure(&error))
    }

    /// What a replay of `start_selected` would return, or null if nothing was
    /// admitted. Starts nothing.
    pub fn selected_start(&self, call: SelectedStartRequest) -> Result<Value> {
        // The choice does not enter the digest, so any well-formed one decodes.
        let placeholder = Choice {
            provider: "placeholder".parse()?,
            model: "placeholder".into(),
            effort: None,
        };
        let request = delegated_request(call.request, &placeholder)?;
        if request.request_id.is_none() {
            return Err(invalid("selected_start requires request_id"));
        }
        match self.selected_replay(request)? {
            Some(result) => self.selected_receipt(result),
            None => Ok(Value::Null),
        }
    }

    /// The replay result of one delegated request, if it was admitted.
    fn selected_replay(&self, mut request: ProviderStartRequest) -> Result<Option<Value>> {
        request.validate_intent()?;
        // Exact retained intent replays even after its paths disappeared.
        let _ = request.validate();
        let store = Store::open(&self.home)?;
        let Some(replay) = store.replay_selected(
            self.peer_uid()?,
            &request.storage_projection(),
            &delegated_digest(&request)?,
        )?
        else {
            return Ok(None);
        };
        let row = store.get(&replay.agent_id)?;
        Ok(Some(
            json!({"agent_id":replay.agent_id,"attempt_id":replay.attempt_id,
            "created":false,"agent":self.view(&store,&row)?}),
        ))
    }

    /// The public start receipt plus the choice and selection as stored.
    fn selected_receipt(&self, result: Value) -> Result<Value> {
        let mut result = agent_identity::admission(result)?;
        let agent: AgentId = serde_json::from_value(result["agent_id"].clone())?;
        let stored = Store::open(&self.home)?
            .model_choice(&agent)?
            .ok_or_else(|| Error::Runtime("the admitted start has no stored choice".into()))?;
        result["choice"] = json!({
            "provider": stored.provider,
            "model": stored.model,
            "effort": stored.effort,
        });
        result["selection"] = stored.selection;
        Ok(result)
    }

    /// One page of the caller's stored choices, oldest first.
    pub async fn model_choices_list(&self, request: ModelChoicesRequest) -> Result<Value> {
        let uid = self.peer_uid()?;
        if !(1..=MAX_CHOICES).contains(&request.limit) {
            return Err(invalid("limit must be 1..=100"));
        }
        if request
            .since
            .is_some_and(|since| !since.is_finite() || since < 0.0)
        {
            return Err(invalid("since must be finite nonnegative Unix seconds"));
        }
        self.read(move |store| {
            let (choices, next) = store.model_choices_page(
                uid,
                request.since,
                request.after.as_deref(),
                request.limit,
            )?;
            Ok(json!({"choices": choices, "next": next}))
        })
        .await
    }

    /// The caller's newest labelled classification examples.
    pub async fn selection_examples(&self, request: SelectionExamplesRequest) -> Result<Value> {
        let uid = self.peer_uid()?;
        if !(1..=MAX_EXAMPLES).contains(&request.limit) {
            return Err(invalid("limit must be 1..=200"));
        }
        self.read(move |store| {
            Ok(json!({"examples": store.selection_examples(uid, request.limit)?}))
        })
        .await
    }
}
