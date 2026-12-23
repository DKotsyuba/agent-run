//! Adapts validated Quota snapshots to Run's existing local account selection.
//!
//! This module does not collect, forecast, reserve, or admit. Each decision
//! starts with a fresh snapshot and refetches after local selection conflicts.

use super::{
    pace_adapter,
    provider_ranking::{self, LaneStanding, LaneVerdict},
};
use crate::{Result, error::invalid, quota_client, state::Store};
use agent_run_domain::{
    Error, HarnessId, ProviderConnection, ProviderId,
    catalog::{
        AccountId, PhysicalQuotaKey, ProviderCatalog, ProviderModel, QuotaAdmissionError,
        QuotaCandidateSet, QuotaDecision,
    },
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Bounded, nonsecret identity of the Quota response used for one decision.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct QuotaReference {
    pub source_epoch: String,
    pub revision: Option<i64>,
    pub config_revision: String,
    /// The service's evaluation clock in Unix seconds, not an admission fence.
    pub evaluated_at: f64,
}

/// Local candidate set and the independent Quota response identity, if available.
pub struct CandidateOutput {
    /// Its capacity revision is the Run store's local revision, not Quota's revision.
    pub candidates: QuotaCandidateSet,
    /// No reference means quota was unavailable and its standings are unknown.
    pub quota_reference: Option<QuotaReference>,
    /// Eligible accounts whose exhausted plan window is backed by paid credits.
    pub credit_backed: BTreeSet<AccountId>,
}

/// Earliest source-class boundary affecting one local decision.
#[derive(Default)]
pub(super) struct StateFence {
    requires_clock_fence: bool,
    valid_until: Option<f64>,
}

/// Fetches one bounded read-only snapshot; any transport or protocol failure means unknown.
pub async fn fetch(
    endpoint: Option<&crate::config::QuotaEndpoint>,
) -> Option<quota_client::Snapshot> {
    let endpoint = endpoint?;
    quota_client::snapshot(&endpoint.socket, endpoint.expected_service_uid, &[], None)
        .await
        .ok()
}

/// Owns snapshots for one decision and bounds local revalidation after quota expiry.
/// It must not be retained across independent admissions or failovers.
#[derive(Default)]
pub(crate) struct DecisionSnapshots {
    last: Option<Arc<quota_client::Snapshot>>,
    last_pace: Option<Arc<quota_client::PaceSnapshot>>,
    revalidate: bool,
    rechecks: u32,
    rollback_fallback: bool,
}

impl DecisionSnapshots {
    /// Fetches for a new attempt, or reuses only this decision's last snapshot
    /// after the external retry budget has been exhausted. The pace snapshot of
    /// the owner's exclusion rules is fetched concurrently, adding no latency.
    pub(crate) async fn read(
        &mut self,
        endpoint: Option<&crate::config::QuotaEndpoint>,
    ) -> Option<Arc<quota_client::Snapshot>> {
        if !self.revalidate {
            let (snapshot, pace) =
                tokio::join!(fetch(endpoint), pace_adapter::fetch_pace(endpoint));
            self.last = snapshot.map(Arc::new);
            self.last_pace = match pace {
                pace_adapter::PaceRead::Available(pace) => Some(Arc::new(*pace)),
                _ => None,
            };
        }
        self.last.clone()
    }

    /// Returns the pace snapshot read together with the last [`Self::read`].
    ///
    /// It carries the owner's exclusion rules and shares this decision's retry
    /// state: it is refetched with the plain snapshot and reused only while
    /// revalidating. `None` means the rules could not be read (no endpoint, an
    /// older Quota, an outage or an unsupported version); see
    /// [`admission_candidates_at`] for the fail-safe policy.
    pub(crate) fn read_pace(&self) -> Option<Arc<quota_client::PaceSnapshot>> {
        self.last_pace.clone()
    }

    /// Requests another bounded attempt after an expired class decision.
    /// Initial retries refetch; later retries revalidate the last snapshot.
    pub(crate) fn retry_expired(&mut self, submission: &mut u32, retries: u32) -> bool {
        if !self.revalidate && *submission < retries {
            *submission += 1;
            return true;
        }
        if !self.revalidate {
            self.revalidate = true;
            return true;
        }
        if self.rechecks < retries {
            self.rechecks += 1;
            return true;
        }
        false
    }

    /// Discards a snapshot after a clock rollback or invalid internal reference.
    /// A fresh fetch is retried while budget remains, then unknown is used once.
    pub(crate) fn retry_invalidated(&mut self, submission: &mut u32, retries: u32) -> bool {
        self.last = None;
        self.last_pace = None;
        self.revalidate = false;
        self.rechecks = 0;
        if *submission < retries {
            *submission += 1;
            return true;
        }
        if !self.rollback_fallback {
            self.revalidate = true;
            self.rollback_fallback = true;
            return true;
        }
        false
    }

    /// A new local selection or roster retry must fetch a new source snapshot.
    pub(crate) fn require_fresh(&mut self) {
        self.revalidate = false;
        self.rechecks = 0;
        self.rollback_fallback = false;
    }
}

/// Paid Codex credits apply only to the native Codex connection.
pub(crate) fn supports_credits(harness: HarnessId, connection: &ProviderConnection) -> bool {
    harness == HarnessId::Codex && *connection == ProviderConnection::Native
}

/// Builds the admission candidate set honouring the owner's exclusion rules.
///
/// This is the single admission entry point for start, batch, resume, pool and
/// failover; each caller passes the plain snapshot and the pace snapshot of
/// the same decision. Accounts whose binding the owner excluded in Quota
/// ([`pace_adapter::owner_excluded_accounts`]) are removed before ranking, so
/// paid credits can never mark them `LaneVerdict::CreditBacked`. When the
/// exclusion leaves no account while an excluded one was otherwise present, the typed
/// [`QuotaAdmissionError::OwnerExcluded`] is returned instead of a generic
/// no-account or exhaustion error. A pinned excluded account is refused the same way.
///
/// Fail-safe policy: when the rules are unreadable (`pace` is `None`) or their
/// evidence is missing or expired, nothing is excluded and admission proceeds
/// exactly as for unknown quota; Run never invents a refusal from missing evidence.
#[allow(clippy::too_many_arguments)] // Mirrors `candidates_at` plus the pace snapshot.
pub fn admission_candidates_at(
    store: &Store,
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    pin: Option<&str>,
    hard_ineligible: &BTreeSet<AccountId>,
    snapshot: Option<&quota_client::Snapshot>,
    pace: Option<&quota_client::PaceSnapshot>,
    at: f64,
) -> Result<CandidateOutput> {
    let excluded = catalog
        .provider(provider)
        .map(|definition| pace_adapter::owner_excluded_accounts(pace, definition, model, at))
        .unwrap_or_default();
    if excluded.is_empty() {
        return candidates_at(
            store,
            catalog,
            provider,
            model,
            pin,
            hard_ineligible,
            snapshot,
            at,
        );
    }
    let mut hard = hard_ineligible.clone();
    hard.extend(excluded);
    match candidates_at(store, catalog, provider, model, pin, &hard, snapshot, at) {
        Err(Error::QuotaAdmission(QuotaAdmissionError::NoEligibleAccount { .. })) => {
            // The rule is the cause only if an excluded account was otherwise
            // present (even if quota-exhausted or cooling down); an empty roster
            // keeps its own verdict.
            match candidates_at(
                store,
                catalog,
                provider,
                model,
                pin,
                hard_ineligible,
                snapshot,
                at,
            ) {
                Err(
                    error @ Error::QuotaAdmission(QuotaAdmissionError::NoEligibleAccount { .. }),
                ) => Err(error),
                _ => Err(QuotaAdmissionError::OwnerExcluded {
                    provider: provider.clone(),
                    model: model.to_owned(),
                }
                .into()),
            }
        }
        other => other,
    }
}

/// [`admission_candidates_at`] for a delegated start, which admits only an
/// account with usable current Quota pace that does not block it
/// ([`pace_adapter::delegated_pace`]).
///
/// A refusal the ordinary rules already give (exhausted, owner excluded, no
/// eligible account, cooldown) is returned unchanged: it proves the row cannot
/// start now. Otherwise, when nothing else is left, the result is
/// [`QuotaAdmissionError::QuotaUnavailable`] if the ordinary rules would use an
/// account without usable pace, and [`QuotaAdmissionError::QuotaExhausted`] if
/// they would use only blocked ones. Also returns the expiry of the relied-on
/// evidence.
#[allow(clippy::too_many_arguments)] // The admission inputs without a pin or exclusions.
pub fn delegated_candidates_at(
    store: &Store,
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    snapshot: Option<&quota_client::Snapshot>,
    pace: Option<&quota_client::PaceSnapshot>,
    at: f64,
) -> Result<(CandidateOutput, Option<f64>)> {
    // Both rankings read one snapshot: a change between them must not turn one
    // refusal into the other.
    let _read = if store.conn.is_autocommit() {
        Some(store.conn.unchecked_transaction()?)
    } else {
        None
    };
    let admit = |hard: &BTreeSet<AccountId>| {
        admission_candidates_at(
            store, catalog, provider, model, None, hard, snapshot, pace, at,
        )
    };
    let ordinary = admit(&BTreeSet::new())?;
    let definition = catalog
        .provider(provider)
        .ok_or_else(|| invalid("provider is not configured"))?;
    let pace_adapter::DelegatedPace {
        unproven,
        blocked,
        until,
    } = pace_adapter::delegated_pace(pace, definition, model, at);
    let excluded: BTreeSet<_> = unproven.union(&blocked).cloned().collect();
    if excluded.is_empty() {
        return Ok((ordinary, until));
    }
    match admit(&excluded) {
        Ok(output) => Ok((output, until)),
        Err(Error::QuotaAdmission(_)) => {
            let usable = &ordinary.candidates.candidates;
            let only_blocked = !usable
                .iter()
                .any(|candidate| unproven.contains(&candidate.account));
            Err(match usable.first() {
                Some(candidate) if only_blocked => QuotaAdmissionError::QuotaExhausted {
                    provider: provider.clone(),
                    model: model.to_owned(),
                    account: candidate.account.clone(),
                },
                _ => QuotaAdmissionError::QuotaUnavailable {
                    provider: provider.clone(),
                    model: model.to_owned(),
                },
            }
            .into())
        }
        Err(error) => Err(error),
    }
}

/// Builds one candidate set from a validated snapshot and current local eligibility.
///
/// `None` means Quota was unavailable; it never means zero or unlimited quota.
/// An expired class or a clock before `evaluated_at` is unknown; exact reported
/// pool identities remain available for Run's local reservation tie-break.
/// For a batch, obtain a single snapshot first, then call with that same value
/// inside one short caller-owned local read transaction. On a local stale retry,
/// obtain a new snapshot: its source revision does not freeze time or admission.
/// After bounded expiry retries, revalidation may reuse only the last snapshot
/// within this same decision, downgrading precisely the classes that have expired.
/// A no-reset latch applies only to this newly obtained snapshot; this API does
/// not establish a maximum age or enforce the caller's no-reuse obligation.
/// Run's writer remains responsible for rechecking local state and reservations.
#[allow(clippy::too_many_arguments)] // Mirrors the existing producer plus its external snapshot.
pub fn candidates_at(
    store: &Store,
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    pin: Option<&str>,
    hard_ineligible: &BTreeSet<AccountId>,
    snapshot: Option<&quota_client::Snapshot>,
    at: f64,
) -> Result<CandidateOutput> {
    let mut fence = StateFence::default();
    let supports_credits = catalog
        .provider(provider)
        .is_some_and(|definition| supports_credits(definition.harness, &definition.connection));
    let (mut candidates, credit_backed) = provider_ranking::provider_candidates_prepared_at(
        store,
        catalog,
        provider,
        model,
        pin,
        hard_ineligible,
        at,
        |accounts, offering, clock| {
            score(
                accounts,
                provider,
                offering,
                snapshot,
                clock,
                &mut fence,
                supports_credits,
            )
        },
    )?;
    let quota_reference = snapshot.map(|snapshot| QuotaReference {
        source_epoch: snapshot.source_epoch.clone(),
        revision: snapshot.revision,
        config_revision: snapshot.config_revision.clone(),
        evaluated_at: snapshot.evaluated_at,
    });
    candidates.quota_decision = quota_reference.as_ref().map(|reference| QuotaDecision {
        source_epoch: reference.source_epoch.clone(),
        revision: reference.revision,
        config_revision: reference.config_revision.clone(),
        evaluated_at: reference.evaluated_at,
        valid_until: fence.valid_until,
        requires_clock_fence: fence.requires_clock_fence,
    });
    Ok(CandidateOutput {
        candidates,
        quota_reference,
        credit_backed,
    })
}

/// Maps exact account/provider/model identities to Quota's reported state and score.
pub(super) fn score(
    accounts: &BTreeMap<AccountId, f64>,
    provider: &ProviderId,
    offering: &ProviderModel,
    snapshot: Option<&quota_client::Snapshot>,
    now: f64,
    fence: &mut StateFence,
    supports_credits: bool,
) -> Result<Vec<LaneStanding>> {
    let clock_valid = snapshot.is_some_and(|s| {
        s.evaluated_at.is_finite() && s.evaluated_at >= 0.0 && now >= s.evaluated_at
    });
    let mut known = Vec::new();
    let mut other = Vec::new();
    for (account, factor) in accounts {
        let Some((view, model)) = matching_model(snapshot, account, provider, offering) else {
            other.push((account.clone(), LaneVerdict::Unknown, BTreeSet::new()));
            continue;
        };
        let state_valid = clock_valid
            && match (model.state, model.state_validity) {
                (
                    quota_client::ModelState::Known | quota_client::ModelState::Exhausted,
                    quota_client::StateValidity::Until { at },
                ) => at.is_finite() && at >= 0.0 && now < at,
                (
                    quota_client::ModelState::Exhausted,
                    quota_client::StateValidity::LatchedNoReset,
                ) => true,
                _ => false,
            };
        if state_valid {
            fence.requires_clock_fence = true;
            if let quota_client::StateValidity::Until { at } = model.state_validity {
                fence.valid_until = Some(fence.valid_until.map_or(at, |previous| previous.min(at)));
            }
        }
        if model.state == quota_client::ModelState::Exhausted && state_valid {
            if supports_credits
                && view
                    .credit_balance
                    .as_ref()
                    .is_some_and(|credit| credit.has_credits || credit.unlimited)
            {
                let keys = physical_keys(account, &model.pools, Some(32))?;
                other.push((account.clone(), LaneVerdict::CreditBacked, keys));
                continue;
            }
            other.push((
                account.clone(),
                LaneVerdict::Exhausted {
                    reset_at: model.exhausted_until,
                },
                BTreeSet::new(),
            ));
            continue;
        }
        let keys = physical_keys(account, &model.pools, Some(32))?;
        if !state_valid {
            other.push((account.clone(), LaneVerdict::Unknown, keys));
            continue;
        }
        match model.state {
            quota_client::ModelState::Known => {
                let raw = model
                    .quota_score
                    .filter(|n| n.is_finite() && *n >= 0.0)
                    .ok_or_else(|| invalid("quota candidate score is invalid"))?;
                if keys.is_empty() {
                    return Err(invalid("known quota candidate has no physical pools"));
                }
                let priority = raw * factor;
                if priority.is_finite() {
                    let recovery_observed_at = snapshot.and_then(|snapshot| {
                        model.newest_observed_at.filter(|observed| {
                            model.evidence == quota_client::Evidence::Fresh
                                && observed.is_finite()
                                && *observed >= 0.0
                                && *observed <= snapshot.evaluated_at
                        })
                    });
                    known.push((
                        account.clone(),
                        LaneVerdict::Known {
                            priority,
                            recovery_observed_at,
                        },
                        keys,
                    ));
                } else {
                    other.push((account.clone(), LaneVerdict::Overflow, keys));
                }
            }
            quota_client::ModelState::Unknown => {
                other.push((account.clone(), LaneVerdict::Unknown, keys))
            }
            quota_client::ModelState::Exhausted => unreachable!("exhausted state is handled above"),
        }
    }
    known.sort_by(|a, b| {
        let LaneVerdict::Known { priority: left, .. } = &a.1 else {
            unreachable!()
        };
        let LaneVerdict::Known {
            priority: right, ..
        } = &b.1
        else {
            unreachable!()
        };
        right.total_cmp(left).then_with(|| a.0.cmp(&b.0))
    });
    known.extend(other);
    Ok(known)
}

/// Finds the account view and its exact provider/model/native binding without alias inference.
fn matching_model<'a>(
    snapshot: Option<&'a quota_client::Snapshot>,
    account: &AccountId,
    provider: &ProviderId,
    offering: &ProviderModel,
) -> Option<(&'a quota_client::Account, &'a quota_client::Model)> {
    let native = offering.native_model.as_deref().unwrap_or(&offering.id);
    let view = snapshot?
        .accounts
        .iter()
        .find(|view| view.account == account.as_str())?;
    let model = view.models.iter().find(|model| {
        model.provider == provider.as_str()
            && model.model == offering.id
            && model.native_model == native
    })?;
    Some((view, model))
}

/// Converts every reported pool without truncation or inference of missing pools.
fn physical_keys(
    account: &AccountId,
    pools: &[String],
    max: Option<usize>,
) -> Result<BTreeSet<PhysicalQuotaKey>> {
    if max.is_some_and(|limit| pools.len() > limit) {
        return Err(invalid("quota candidate exceeds the physical pool limit"));
    }
    let mut keys = BTreeSet::new();
    for pool in pools {
        let lane = pool
            .strip_prefix(account.as_str())
            .and_then(|rest| rest.strip_prefix("::"))
            .ok_or_else(|| invalid("quota pool identity is invalid"))?;
        let key = PhysicalQuotaKey::new(account, lane)?;
        if !keys.insert(key) {
            return Err(invalid("quota pool identity is repeated"));
        }
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::DecisionSnapshots;

    /// Repeated expiry permits only bounded source and local retries.
    #[test]
    fn quota_decision_expiry_retries_are_bounded() {
        let mut decisions = DecisionSnapshots::default();
        let mut submission = 0;
        for expected in 1..=3 {
            assert!(decisions.retry_expired(&mut submission, 3));
            assert_eq!(submission, expected);
        }
        assert!(decisions.retry_expired(&mut submission, 3));
        for _ in 0..3 {
            assert!(decisions.retry_expired(&mut submission, 3));
        }
        assert!(!decisions.retry_expired(&mut submission, 3));
        decisions.require_fresh();
        assert!(decisions.retry_expired(&mut submission, 3));
    }

    /// Restoring the wall clock cannot restore a snapshot invalidated by rollback.
    #[tokio::test]
    async fn quota_decision_clock_rollback_discard_is_sticky() {
        let raw: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/quota-client-v1/exhausted-snapshot-v2.json"
        ))
        .unwrap();
        let mut snapshot: crate::quota_client::Snapshot =
            serde_json::from_value(raw["result"].clone()).unwrap();
        snapshot.accounts[0].models[0].state_validity =
            crate::quota_client::StateValidity::LatchedNoReset;
        let reference = agent_run_domain::catalog::QuotaDecision {
            source_epoch: snapshot.source_epoch.clone(),
            revision: snapshot.revision,
            config_revision: snapshot.config_revision.clone(),
            evaluated_at: snapshot.evaluated_at,
            valid_until: None,
            requires_clock_fence: true,
        };
        assert!(matches!(
            reference.check_admission(10000.0),
            Err(agent_run_domain::Error::QuotaAdmission(
                agent_run_domain::catalog::QuotaAdmissionError::QuotaClockRollback
            ))
        ));
        let mut decisions = DecisionSnapshots {
            last: Some(std::sync::Arc::new(snapshot)),
            ..DecisionSnapshots::default()
        };
        let mut submission = 3;
        assert!(decisions.retry_invalidated(&mut submission, 3));
        assert!(reference.check_admission(10002.0).is_ok());
        assert!(decisions.read(None).await.is_none());
        assert!(!decisions.retry_invalidated(&mut submission, 3));
    }
}
