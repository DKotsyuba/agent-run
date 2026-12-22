//! Adapts a validated Quota pace snapshot to Run's local account selection.
//!
//! The pace order is quota-only and Run applies the same local eligibility,
//! cooldowns, pins and ordered fallbacks as the legacy adapter by reusing
//! [`provider_ranking`](crate::capacity::provider_ranking). Quota owns every number: this
//! module maps each exact binding's decision to a lane verdict and never
//! recomputes pace. Paid and reset credits stay separate from pace and never
//! revive an exhausted or reserve-blocked binding.

use super::provider_ranking::{self, LaneStanding, LaneVerdict};
use crate::{
    Result,
    quota_client::{self, PaceAccount, PaceBinding, PaceEligibility, PaceSnapshot},
    state::Store,
};
use agent_run_domain::{
    HarnessId, ProviderConnection, ProviderId,
    catalog::{
        AccountId, PhysicalQuotaKey, ProviderCatalog, ProviderDefinition, ProviderModel,
        QuotaCandidateSet, QuotaDecision,
    },
};
use std::collections::{BTreeMap, BTreeSet};

/// Maximum physical windows kept as reservation keys of one candidate.
const MAX_KEYS: usize = 32;

/// Quota's reason code of a binding the owner excluded ("do not use").
pub const OWNER_EXCLUDED: &str = "owner_excluded";

/// Result of requesting Quota's pace view.
pub enum PaceRead {
    /// A validated pace snapshot of schema 1 and pace policy 1.
    Available(Box<PaceSnapshot>),
    /// No Quota endpoint is configured.
    NotConfigured,
    /// Quota predates the pace read, so legacy behavior applies.
    Unsupported,
    /// Quota answered with a pace schema or policy version this Run does not implement.
    IncompatibleVersion,
    /// Quota could not be read or its reply was invalid: no pace claim is possible.
    Unavailable,
}

impl PaceRead {
    /// Returns a bounded, secret-free reason when pace is not available.
    pub fn unavailable_reason(&self) -> Option<&'static str> {
        match self {
            Self::Available(_) => None,
            Self::NotConfigured => Some("no Quota endpoint is configured"),
            Self::Unsupported => Some("the Quota service predates pace reads"),
            Self::IncompatibleVersion => Some("the Quota pace version is not supported"),
            Self::Unavailable => Some("Quota could not be read"),
        }
    }
}

/// Requests one pace snapshot, mapping every failure to an explicit unavailable state.
///
/// An older Quota answers `unsupported_method`; that is distinguished from an
/// outage so the guide can name the reason, and both leave today's guide intact.
pub async fn fetch_pace(endpoint: Option<&crate::config::QuotaEndpoint>) -> PaceRead {
    let Some(endpoint) = endpoint else {
        return PaceRead::NotConfigured;
    };
    match quota_client::pace_snapshot(&endpoint.socket, endpoint.expected_service_uid, &[], None)
        .await
    {
        Ok(snapshot) => PaceRead::Available(Box::new(snapshot)),
        Err(quota_client::Error::Service(quota_client::ServiceError::UnsupportedMethod)) => {
            PaceRead::Unsupported
        }
        Err(quota_client::Error::UnsupportedVersion) => PaceRead::IncompatibleVersion,
        Err(_) => PaceRead::Unavailable,
    }
}

/// Candidate set plus the exact ordering score of every known candidate.
pub struct PaceCandidates {
    /// Local candidates in the order a start would try them.
    pub candidates: QuotaCandidateSet,
    /// Ordering score (`effective_score` times the Run weight, three decimals) of each
    /// known candidate; ordered providers use neutral weights.
    pub priorities: BTreeMap<AccountId, f64>,
}

/// Rounds an ordering score to the three published decimals.
fn round_score(value: f64) -> f64 {
    (value * 1000.0).round() / 1000.0
}

/// Finds the pace decision of one account's exact provider and model binding.
pub fn binding_of<'a>(
    snapshot: &'a PaceSnapshot,
    account: &AccountId,
    provider: &ProviderId,
    offering: &ProviderModel,
) -> Option<(&'a PaceAccount, &'a PaceBinding)> {
    let native = offering.native_model.as_deref().unwrap_or(&offering.id);
    let view = snapshot
        .accounts
        .iter()
        .find(|view| view.account == account.as_str())?;
    let binding = view.bindings.iter().find(|binding| {
        binding.provider == provider.as_str()
            && binding.model == offering.id
            && binding.native_model == native
    })?;
    Some((view, binding))
}

/// Accounts whose binding for `model` the owner currently excludes in Quota.
///
/// A binding counts only on valid evidence: `at` lies in
/// `[evaluated_at, valid_until)`, Quota reports it `Blocked` with reason
/// [`OWNER_EXCLUDED`], and the rule's own `priority_expires_at` has not passed.
/// Everything else is no claim, so a missing pace snapshot, a missing or expired
/// binding, or a clock before the evaluation excludes nothing; this is the same
/// unverified-evidence handling `score` applies to non-Claude bindings. The
/// owner rule therefore needs no restart: it is read from each fresh snapshot.
pub fn owner_excluded_accounts(
    snapshot: Option<&PaceSnapshot>,
    definition: &ProviderDefinition,
    model: &str,
    at: f64,
) -> BTreeSet<AccountId> {
    let Some(snapshot) = snapshot.filter(|s| at >= s.evaluated_at) else {
        return BTreeSet::new();
    };
    let Some(offering) = definition
        .models
        .iter()
        .find(|offering| offering.id == model)
    else {
        return BTreeSet::new();
    };
    definition
        .bindings
        .iter()
        .map(|binding| &binding.account)
        .filter(|account| {
            binding_of(snapshot, account, &definition.id, offering).is_some_and(|(_, binding)| {
                binding.eligibility == PaceEligibility::Blocked
                    && binding.reason_code == OWNER_EXCLUDED
                    && binding.valid_until.is_none_or(|until| at < until)
                    && binding.priority_expires_at.is_none_or(|until| at < until)
            })
        })
        .cloned()
        .collect()
}

/// The accounts of `model` a delegated start must not use, by current pace.
pub struct DelegatedPace {
    /// Accounts without usable current pace.
    pub unproven: BTreeSet<AccountId>,
    /// Accounts that verified current evidence blocks.
    pub blocked: BTreeSet<AccountId>,
    /// Earliest expiry of the evidence of the accounts that have usable pace.
    pub until: Option<f64>,
}

/// Splits the accounts of `model` by what current pace proves about them.
///
/// Usable means a binding inside its validity window that Quota either scores
/// (eligible, with a score and governing windows) or blocks on verified
/// evidence. Everything [`pace_candidates_at`] would treat as unknown or
/// unverified has no usable pace. A delegated start requires it.
pub fn delegated_pace(
    snapshot: Option<&PaceSnapshot>,
    definition: &ProviderDefinition,
    model: &str,
    at: f64,
) -> DelegatedPace {
    let offering = definition
        .models
        .iter()
        .find(|offering| offering.id == model);
    let mut unproven = BTreeSet::new();
    let mut blocked = BTreeSet::new();
    let mut until: Option<f64> = None;
    for bound in &definition.bindings {
        let account = &bound.account;
        let proof = snapshot
            .filter(|snapshot| at >= snapshot.evaluated_at)
            .zip(offering)
            .and_then(|(snapshot, offering)| {
                binding_of(snapshot, account, &definition.id, offering)
            })
            .map(|(_, binding)| binding)
            .filter(|binding| binding.valid_until.is_none_or(|end| at < end))
            .filter(|binding| match binding.eligibility {
                PaceEligibility::Eligible => {
                    binding
                        .effective_score
                        .is_some_and(|score| score.is_finite() && score >= 0.0)
                        && keys_of(account, binding).is_some_and(|keys| keys_len_ok(&keys))
                }
                PaceEligibility::Blocked => binding.reserve.as_ref().is_none_or(|reserve| {
                    reserve.status != quota_client::ReserveStatus::Unverified
                }),
                PaceEligibility::Unverified => false,
            });
        match proof {
            Some(binding) => {
                if binding.eligibility == PaceEligibility::Blocked {
                    blocked.insert(account.clone());
                }
                if let Some(end) = binding.valid_until {
                    until = Some(until.map_or(end, |previous| previous.min(end)));
                }
            }
            None => {
                unproven.insert(account.clone());
            }
        }
    }
    DelegatedPace {
        unproven,
        blocked,
        until,
    }
}

/// Whether a Claude subscription's owner reserve applies even when Quota
/// reports nothing for the binding: a native Claude Code connection.
fn reserve_applies(definition: &ProviderDefinition, account: &AccountId, model: &str) -> bool {
    definition.harness == HarnessId::ClaudeCode
        && definition.connection_for(account, model) == Some(&ProviderConnection::Native)
}

/// Earliest boundary affecting one decision, mirroring the legacy fence.
#[derive(Default)]
struct Fence {
    requires_clock_fence: bool,
    valid_until: Option<f64>,
}

/// Maps the governing windows of a binding to bounded account-bound keys.
fn keys_of(account: &AccountId, binding: &PaceBinding) -> Option<BTreeSet<PhysicalQuotaKey>> {
    let mut keys = BTreeSet::new();
    for reference in &binding.governing_windows {
        keys.insert(PhysicalQuotaKey::new(account, &reference.lane).ok()?);
    }
    (keys.len() <= MAX_KEYS).then_some(keys)
}

/// Maps each account's pace decision on one provider model to a lane verdict.
///
/// A binding is usable only while `now` lies in `[evaluated_at, valid_until)`.
/// Blocked bindings (exhausted, owner reserve, unverified reserve) are never
/// offered, even as unverified fallbacks. A missing binding is an unverified
/// fallback unless a native Claude connection would carry the owner reserve.
#[allow(clippy::too_many_arguments)] // Mirrors the legacy scorer plus the catalog identity.
fn score(
    accounts: &BTreeMap<AccountId, f64>,
    definition: &ProviderDefinition,
    offering: &ProviderModel,
    snapshot: Option<&PaceSnapshot>,
    now: f64,
    fence: &mut Fence,
    priorities: &mut BTreeMap<AccountId, f64>,
) -> Result<Vec<LaneStanding>> {
    let clock_valid = snapshot.is_some_and(|s| now >= s.evaluated_at);
    let mut known = Vec::new();
    let mut other = Vec::new();
    for (account, factor) in accounts {
        let blocked_unverified = |other: &mut Vec<LaneStanding>| {
            other.push((
                account.clone(),
                LaneVerdict::Exhausted { reset_at: None },
                BTreeSet::new(),
            ));
        };
        let found = snapshot.and_then(|s| binding_of(s, account, &definition.id, offering));
        let Some((view, binding)) = found else {
            if reserve_applies(definition, account, &offering.id) {
                blocked_unverified(&mut other);
            } else {
                other.push((account.clone(), LaneVerdict::Unknown, BTreeSet::new()));
            }
            continue;
        };
        let keys = keys_of(account, binding).unwrap_or_default();
        let expired = binding.valid_until.is_some_and(|until| now >= until);
        let blocked_by_owner = binding
            .reserve
            .as_ref()
            .is_some_and(|reserve| reserve.status != quota_client::ReserveStatus::Clear);
        if !clock_valid || expired {
            // Unverified evidence never starts a Claude row: its reserve cannot be rechecked.
            if blocked_by_owner || reserve_applies(definition, account, &offering.id) {
                blocked_unverified(&mut other);
            } else {
                other.push((account.clone(), LaneVerdict::Unknown, keys));
            }
            continue;
        }
        if let Some(until) = binding.valid_until {
            fence.valid_until = Some(fence.valid_until.map_or(until, |p| p.min(until)));
        }
        fence.requires_clock_fence = true;
        match binding.eligibility {
            PaceEligibility::Blocked => {
                let reset_at = binding
                    .binding_window
                    .as_ref()
                    .and_then(|reference| view.window(reference))
                    .and_then(|window| window.reset_at);
                other.push((
                    account.clone(),
                    LaneVerdict::Exhausted { reset_at },
                    BTreeSet::new(),
                ));
            }
            PaceEligibility::Unverified => {
                other.push((account.clone(), LaneVerdict::Unknown, keys));
            }
            PaceEligibility::Eligible => {
                let score = binding
                    .effective_score
                    .filter(|n| n.is_finite() && *n >= 0.0 && keys_len_ok(&keys));
                let Some(score) = score else {
                    other.push((account.clone(), LaneVerdict::Unknown, keys));
                    continue;
                };
                let priority = round_score(score * factor);
                if priority.is_finite() {
                    priorities.insert(account.clone(), priority);
                    known.push((
                        account.clone(),
                        LaneVerdict::Known {
                            priority,
                            recovery_observed_at: None,
                        },
                        keys,
                    ));
                } else {
                    other.push((account.clone(), LaneVerdict::Overflow, keys));
                }
            }
        }
    }
    known.sort_by(|a, b| {
        let (
            LaneVerdict::Known { priority: left, .. },
            LaneVerdict::Known {
                priority: right, ..
            },
        ) = (&a.1, &b.1)
        else {
            unreachable!("only known verdicts are collected")
        };
        right.total_cmp(left).then_with(|| a.0.cmp(&b.0))
    });
    known.extend(other);
    Ok(known)
}

/// A known candidate needs at least one physical window to reserve against.
fn keys_len_ok(keys: &BTreeSet<PhysicalQuotaKey>) -> bool {
    !keys.is_empty()
}

/// Builds one candidate set from a pace snapshot and Run's current local eligibility.
///
/// `snapshot: None` means pace was unavailable: every binding is an unverified
/// fallback except Claude-native bindings, which are blocked because their owner
/// reserve cannot be checked. The same local rules as the legacy adapter apply:
/// account enablement, cooldowns, an optional pin, ordered fallbacks (neutral
/// weights, binding sequence) and the weighted binding factor.
#[allow(clippy::too_many_arguments)] // Mirrors the legacy producer plus its pace snapshot.
pub fn pace_candidates_at(
    store: &Store,
    catalog: &ProviderCatalog,
    provider: &ProviderId,
    model: &str,
    pin: Option<&str>,
    hard_ineligible: &BTreeSet<AccountId>,
    snapshot: Option<&PaceSnapshot>,
    at: f64,
) -> Result<PaceCandidates> {
    let mut fence = Fence::default();
    let mut priorities = BTreeMap::new();
    let definition = catalog
        .provider(provider)
        .ok_or_else(|| crate::error::invalid("provider is not configured"))?;
    let (mut candidates, _credits) = provider_ranking::provider_candidates_prepared_at(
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
                definition,
                offering,
                snapshot,
                clock,
                &mut fence,
                &mut priorities,
            )
        },
    )?;
    candidates.quota_decision = snapshot.map(|snapshot| QuotaDecision {
        source_epoch: snapshot.source_epoch.clone(),
        revision: snapshot.revision,
        config_revision: snapshot.config_revision.clone(),
        evaluated_at: snapshot.evaluated_at,
        valid_until: fence.valid_until,
        requires_clock_fence: fence.requires_clock_fence,
    });
    Ok(PaceCandidates {
        candidates,
        priorities,
    })
}
