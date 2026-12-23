//! Per-tier "use now" rows of the delegation guide, ordered by Quota pace.
//!
//! Tier membership comes only from the strict row grammar of a configured
//! model's `recommendations` (the rows the model-tiers skill publishes); no
//! other prose is interpreted and unparsable lines are ignored. Rows are
//! evaluated against local account rules and available Quota pace evidence
//! ([`pace_adapter::pace_candidates_at`]): aliases, cooldowns, ordered
//! fallbacks, weights and enablement come from Run, every number from Quota.
//! The result is a small bounded view the embedded template renders.

use super::pace_adapter::{self, PaceRead};
use crate::{
    quota_client::{PaceAccount, PaceBinding, PaceReserve, PaceSnapshot, PaceState, ReserveStatus},
    state::Store,
};
use agent_run_domain::{
    Error as DomainError, ModelsQuery,
    catalog::{ProviderCatalog, ProviderId, ProviderModel, QuotaAdmissionError},
};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// Tier letters in guide order.
const TIERS: [char; 7] = ['S', 'A', 'B', 'C', 'D', 'E', 'F'];
/// Rows shown per tier before an explicit omission note.
const MAX_ROWS_PER_TIER: usize = 12;
/// Byte budget of all tier lines; further tiers are omitted with a recovery note.
const MAX_SECTION_BYTES: usize = 6 * 1024;
/// Characters kept of one row's reason.
const MAX_REASON_CHARS: usize = 160;
/// Recovery instruction appended to every omission note.
const RECOVERY: &str = "narrow with provider, model or profile filters";

/// One typed tier row parsed from a configured recommendation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TierRow {
    /// Tier letter, `S` or `A` through `F`.
    pub tier: char,
    /// Skill row number: the within-tier tie-break order.
    pub order: u32,
    /// Provider offering the model.
    pub provider: String,
    /// Exact model id.
    pub model: String,
    /// Explicit effort, or `None` for `default` (omit on launch).
    pub effort: Option<String>,
    /// Review, diagnosis or design only; never a code-changing task.
    pub no_code: bool,
    /// Used only when no other row of the tier fits.
    pub last_resort: bool,
}

/// Tier rows plus tiers whose table is inconsistent and therefore makes no claim.
#[derive(Debug, Default)]
pub struct TierTable {
    /// Rows by tier in guide order; sorted by skill row number.
    pub rows: BTreeMap<char, Vec<TierRow>>,
    /// Tiers with a repeated row number or row identity, with the reason.
    pub conflicts: BTreeMap<char, String>,
}

/// Parses one recommendation of `model` as a tier row.
///
/// The exact grammar is ``| `<model>` | `<effort>` or default | Tier <T>, row <N>: <text> |``
/// with `T` in `S`, `A`..`F` and the model cell equal to the owning model id.
/// The text sets `no_code` with `never code changes` and `last_resort` with
/// `only when no other <T> row fits`. Anything else, including the beyond-S
/// exception, is not a tier row.
pub fn parse_row(provider: &str, model: &str, line: &str) -> Option<TierRow> {
    let inner = line.trim().strip_prefix('|')?.strip_suffix('|')?;
    let mut cells = inner.split('|');
    let (model_cell, effort_cell, text) = (cells.next()?, cells.next()?, cells.next()?);
    if cells.next().is_some() || model_cell.trim() != format!("`{model}`") {
        return None;
    }
    let effort = match effort_cell.trim() {
        "default" => None,
        cell => {
            let value = cell.strip_prefix('`')?.strip_suffix('`')?;
            if value.is_empty()
                || value.len() > 32
                || !value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            {
                return None;
            }
            Some(value.to_owned())
        }
    };
    let rest = text.trim().strip_prefix("Tier ")?;
    let mut letters = rest.chars();
    let tier = letters.next().filter(|letter| TIERS.contains(letter))?;
    let rest = letters.as_str().strip_prefix(", row ")?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    let order: u32 = digits.parse().ok().filter(|n| (1..=999).contains(n))?;
    let description = rest[digits.len()..].strip_prefix(": ")?;
    Some(TierRow {
        tier,
        order,
        provider: provider.to_owned(),
        model: model.to_owned(),
        effort,
        no_code: description.contains("never code changes"),
        last_resort: description.contains(&format!("only when no other {tier} row fits")),
    })
}

/// Collects the tier table from every configured model's recommendations.
///
/// A repeated `(tier, row)` or `(tier, provider, model, effort)` makes that tier
/// inconsistent: it is reported and none of its rows is ranked.
pub fn table_of(catalog: &ProviderCatalog) -> TierTable {
    let mut table = TierTable::default();
    for definition in catalog.providers() {
        for offering in &definition.models {
            for line in &offering.recommendations {
                if let Some(row) = parse_row(definition.id.as_str(), &offering.id, line) {
                    table.rows.entry(row.tier).or_default().push(row);
                }
            }
        }
    }
    for (tier, rows) in &mut table.rows {
        rows.sort_by(|a, b| {
            (a.order, &a.provider, &a.model, &a.effort).cmp(&(
                b.order,
                &b.provider,
                &b.model,
                &b.effort,
            ))
        });
        let mut orders = BTreeSet::new();
        let mut identities = BTreeSet::new();
        for row in rows.iter() {
            if !orders.insert(row.order) {
                table
                    .conflicts
                    .insert(*tier, format!("row {} is listed twice", row.order));
            } else if !identities.insert((&row.provider, &row.model, &row.effort)) {
                table.conflicts.insert(
                    *tier,
                    format!("{} / {} is listed twice", row.provider, row.model),
                );
            }
        }
    }
    table
}

/// Whether any model recommendation of the configuration is a tier row.
pub fn has_rows<'a>(models: impl IntoIterator<Item = (&'a str, &'a ProviderModel)>) -> bool {
    models.into_iter().any(|(provider, offering)| {
        offering
            .recommendations
            .iter()
            .any(|line| parse_row(provider, &offering.id, line).is_some())
    })
}

/// One rendered tier row.
#[derive(Clone, Debug, Serialize)]
pub struct RowView {
    /// `use now`, `next`, `fallback`, `blocked` or `skip`, with a no-code suffix where it applies.
    pub status: String,
    pub provider: String,
    pub model: String,
    /// Exact effort, or `default` for omit-on-launch.
    pub effort: String,
    /// One bounded line of the pace or policy reason.
    pub reason: String,
}

/// One tier with its visible rows and optional filter or bound note.
#[derive(Clone, Debug, Serialize)]
pub struct SectionView {
    pub tier: String,
    pub rows: Vec<RowView>,
    pub note: Option<String>,
}

/// Bounded view of every tier section, or the reason no pace claim is made.
#[derive(Clone, Debug, Default, Serialize)]
pub struct TierView {
    /// A single notice: pace unavailable, coverage, inconsistency or omissions.
    pub notice: Option<String>,
    pub sections: Vec<SectionView>,
}

/// Evaluation of one row before ordering.
enum Verdict {
    /// Scored and startable; `priority` is the ordering score.
    Eligible { priority: f64 },
    /// Unknown pace: an unverified fallback, never "use now".
    Fallback,
    /// Not startable now.
    Blocked,
}

/// One row with its verdict and reason.
struct Evaluated<'a> {
    row: &'a TierRow,
    verdict: Verdict,
    reason: String,
}

/// Admissible profiles by `(provider, model)` of the profile-filtered catalog.
pub type Admitted = BTreeMap<(String, String), Vec<String>>;

/// Everything the tier view reads.
pub struct TierInput<'a> {
    /// Local registry for cooldowns and enablement.
    pub store: &'a Store<'a>,
    /// Frozen provider catalog.
    pub catalog: &'a ProviderCatalog,
    /// Pace read for this guide.
    pub pace: &'a PaceRead,
    /// Admissible profiles of every launchable model under the profile filter only.
    pub admitted: &'a Admitted,
    /// Caller filters; they hide rows after the whole tier was evaluated.
    pub query: &'a ModelsQuery,
    /// Evaluation clock.
    pub at: f64,
}

/// Builds the bounded tier view.
///
/// Each tier is evaluated whole for the same profile before provider and model
/// display filters apply, so a hidden ordinary row still keeps a last-resort
/// row from leapfrogging it. Without usable pace data the view carries one
/// notice and no rows: no "use now" claim rests on missing evidence.
pub fn build(input: &TierInput<'_>) -> crate::Result<TierView> {
    let table = table_of(input.catalog);
    if table.rows.is_empty() {
        return Ok(TierView::default());
    }
    if !table
        .rows
        .values()
        .flatten()
        .any(|row| visible(row, input.query))
    {
        return Ok(TierView::default());
    }
    let PaceRead::Available(snapshot) = input.pace else {
        let reason = input.pace.unavailable_reason().unwrap_or("unavailable");
        return Ok(TierView {
            notice: Some(format!(
                "Quota pace unavailable ({reason}): no \"use now\" row; rows and order: the model-tiers skill."
            )),
            sections: Vec::new(),
        });
    };
    let mut sections = Vec::new();
    let mut bytes = 0usize;
    let mut omitted = Vec::new();
    for tier in TIERS {
        let Some(rows) = table.rows.get(&tier) else {
            continue;
        };
        if let Some(reason) = table.conflicts.get(&tier) {
            if rows.iter().any(|row| visible(row, input.query)) {
                sections.push(SectionView {
                    tier: tier.to_string(),
                    rows: Vec::new(),
                    note: Some(format!(
                        "{tier} · no \"use now\" row: the configured tier table is inconsistent ({reason})."
                    )),
                });
            }
            continue;
        }
        let Some(section) = section(input, snapshot, tier, rows)? else {
            continue;
        };
        let size: usize = section
            .rows
            .iter()
            .map(|row| row.reason.len() + row.provider.len() + row.model.len() + 40)
            .sum::<usize>()
            + section.note.as_ref().map_or(0, String::len);
        if bytes + size > MAX_SECTION_BYTES {
            omitted.push(tier);
            continue;
        }
        bytes += size;
        sections.push(section);
    }
    let mut notices = Vec::new();
    if snapshot.coverage.state != crate::quota_client::CoverageState::Complete {
        notices.push(
            "Quota coverage is not complete; rows on accounts it has not observed are unverified."
                .to_owned(),
        );
    }
    if !omitted.is_empty() {
        let list: Vec<String> = omitted.iter().map(char::to_string).collect();
        notices.push(format!(
            "Tiers {} omitted to bound output; {RECOVERY}.",
            list.join(", ")
        ));
    }
    Ok(TierView {
        notice: (!notices.is_empty()).then(|| notices.join(" ")),
        sections,
    })
}

/// Whether the caller's provider and model filters keep this row.
fn visible(row: &TierRow, query: &ModelsQuery) -> bool {
    query
        .provider
        .as_deref()
        .is_none_or(|wanted| wanted == row.provider)
        && query
            .model
            .as_deref()
            .is_none_or(|wanted| wanted == row.model)
}

/// State of one row after its whole tier was evaluated and ordered.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RowStatus {
    /// Scored on current pace and startable.
    Eligible,
    /// Pace unknown: an unverified fallback, never "use now".
    Fallback,
    /// Not startable now.
    Blocked,
    /// A last-resort row while another row of the tier fits.
    Skip,
}

/// One row in guide order with its status and bounded reason.
struct Ranked<'a> {
    row: &'a TierRow,
    status: RowStatus,
    reason: String,
}

/// The one tier evaluation behind the guide and `tier_rows`: evaluates the
/// given rows of one consistent tier and returns every launchable one in guide
/// order, without display limits. Rows the profile filter does not admit are
/// absent.
fn rank<'a>(
    input: &TierInput<'_>,
    snapshot: &PaceSnapshot,
    tier: char,
    rows: impl IntoIterator<Item = &'a TierRow>,
) -> crate::Result<Vec<Ranked<'a>>> {
    let mut evaluated = Vec::new();
    for row in rows {
        if let Some(item) = evaluate(input, snapshot, row)? {
            evaluated.push(item);
        }
    }
    let (mut ordinary, mut last): (Vec<_>, Vec<_>) = evaluated
        .into_iter()
        .partition(|item| !item.row.last_resort);
    sort(&mut ordinary);
    sort(&mut last);
    let fits = ordinary
        .iter()
        .any(|item| !matches!(item.verdict, Verdict::Blocked));
    let mut previous: Option<f64> = None;
    Ok(ordinary
        .into_iter()
        .chain(last)
        .map(|item| {
            let row = item.row;
            let mut reason = item.reason;
            let status = if row.last_resort && fits {
                reason = format!(
                    "last resort for review, diagnosis or design without code changes; another {tier} row fits"
                );
                RowStatus::Skip
            } else {
                match item.verdict {
                    Verdict::Eligible { priority } => {
                        if previous == Some(priority) {
                            reason.push_str(", same score, tier order");
                        }
                        previous = Some(priority);
                        RowStatus::Eligible
                    }
                    Verdict::Fallback => RowStatus::Fallback,
                    Verdict::Blocked => RowStatus::Blocked,
                }
            };
            Ranked {
                row,
                status,
                reason: bounded(&reason),
            }
        })
        .collect())
}

/// One complete tier of `tier_rows`.
#[derive(Clone, Debug, Serialize)]
pub struct TierRows {
    pub tier: char,
    /// Why an inconsistent table gives this tier no rows.
    pub conflict: Option<String>,
    pub rows: Vec<TierRowView>,
}

/// One row of `tier_rows`.
#[derive(Clone, Debug, Serialize)]
pub struct TierRowView {
    pub provider: String,
    pub model: String,
    /// `None` means omit effort on start.
    pub effort: Option<String>,
    pub status: RowStatus,
    pub reason: String,
}

/// Every tier, S to F, with all its launchable rows. `write` leaves out
/// no-code rows before the tier is evaluated, so they neither appear nor keep
/// a last-resort row waiting.
pub fn tier_rows(
    input: &TierInput<'_>,
    snapshot: &PaceSnapshot,
    write: bool,
) -> crate::Result<Vec<TierRows>> {
    let table = table_of(input.catalog);
    let mut tiers = Vec::new();
    for tier in TIERS {
        let Some(rows) = table.rows.get(&tier) else {
            continue;
        };
        let wanted = rows.iter().filter(|row| !(write && row.no_code));
        if let Some(conflict) = table.conflicts.get(&tier) {
            if wanted.into_iter().any(|row| {
                input
                    .admitted
                    .contains_key(&(row.provider.clone(), row.model.clone()))
            }) {
                tiers.push(TierRows {
                    tier,
                    conflict: Some(conflict.clone()),
                    rows: Vec::new(),
                });
            }
            continue;
        }
        let rows: Vec<TierRowView> = rank(input, snapshot, tier, wanted)?
            .into_iter()
            .map(|item| TierRowView {
                provider: item.row.provider.clone(),
                model: item.row.model.clone(),
                effort: item.row.effort.clone(),
                status: item.status,
                reason: item.reason,
            })
            .collect();
        if !rows.is_empty() {
            tiers.push(TierRows {
                tier,
                conflict: None,
                rows,
            });
        }
    }
    Ok(tiers)
}

/// Renders one tier of the shared evaluation: labels, filters and bounds it.
fn section(
    input: &TierInput<'_>,
    snapshot: &PaceSnapshot,
    tier: char,
    rows: &[TierRow],
) -> crate::Result<Option<SectionView>> {
    let mut shown = Vec::new();
    let mut first_usable: Option<(String, String, String)> = None;
    let mut used_now = false;
    for item in rank(input, snapshot, tier, rows)? {
        let row = item.row;
        let suffix = if row.no_code { " (no-code only)" } else { "" };
        let status = match item.status {
            RowStatus::Skip => "skip".to_owned(),
            RowStatus::Eligible if !used_now && !(row.no_code && !row.last_resort) => {
                used_now = true;
                format!("use now{suffix}")
            }
            RowStatus::Eligible => format!("next{suffix}"),
            RowStatus::Fallback => format!("fallback{suffix}"),
            RowStatus::Blocked => "blocked".to_owned(),
        };
        if first_usable.is_none() && (status.starts_with("use now")) {
            first_usable = Some((
                row.provider.clone(),
                row.model.clone(),
                row.effort.clone().unwrap_or_else(|| "default".into()),
            ));
        }
        if visible(row, input.query) {
            shown.push(RowView {
                status,
                provider: row.provider.clone(),
                model: row.model.clone(),
                effort: row.effort.clone().unwrap_or_else(|| "default".into()),
                reason: item.reason,
            });
        }
    }
    if shown.is_empty() {
        return Ok(None);
    }
    let mut note = None;
    if let Some((provider, model, effort)) = &first_usable
        && !shown.iter().any(|row| row.status.starts_with("use now"))
    {
        note = Some(format!(
            "{tier} · filtered: the first usable row is {provider} / {model} / {effort}, hidden by your filter."
        ));
    }
    if shown.len() > MAX_ROWS_PER_TIER {
        let hidden = shown.len() - MAX_ROWS_PER_TIER;
        shown.truncate(MAX_ROWS_PER_TIER);
        note = Some(format!("{tier} · {hidden} more rows omitted; {RECOVERY}."));
    }
    Ok(Some(SectionView {
        tier: tier.to_string(),
        rows: shown,
        note,
    }))
}

/// Orders rows: scored by descending priority, then unverified, then blocked; ties by skill order.
fn sort(items: &mut [Evaluated<'_>]) {
    let class = |item: &Evaluated<'_>| match item.verdict {
        Verdict::Eligible { .. } => 0,
        Verdict::Fallback => 1,
        Verdict::Blocked => 2,
    };
    items.sort_by(|a, b| {
        class(a)
            .cmp(&class(b))
            .then_with(|| {
                let priority = |item: &Evaluated<'_>| match item.verdict {
                    Verdict::Eligible { priority } => priority,
                    _ => 0.0,
                };
                priority(b).total_cmp(&priority(a))
            })
            .then_with(|| a.row.order.cmp(&b.row.order))
    });
}

/// Evaluates one row, or `None` when the profile filter leaves it unlaunchable.
fn evaluate<'a>(
    input: &TierInput<'_>,
    snapshot: &PaceSnapshot,
    row: &'a TierRow,
) -> crate::Result<Option<Evaluated<'a>>> {
    let Some(profiles) = input
        .admitted
        .get(&(row.provider.clone(), row.model.clone()))
    else {
        return Ok(None);
    };
    let provider: ProviderId = row.provider.parse()?;
    let Some(definition) = input.catalog.provider(&provider) else {
        return Ok(None);
    };
    let Some(offering) = definition.models.iter().find(|model| model.id == row.model) else {
        return Ok(None);
    };
    let blocked = |reason: String| {
        Ok(Some(Evaluated {
            row,
            verdict: Verdict::Blocked,
            reason: format!("blocked: {reason}"),
        }))
    };
    if offering.permits_effort(row.effort.as_deref()).is_err() {
        return blocked("effort is not allowed for this model".into());
    }
    if profiles.is_empty() {
        return blocked("no canonical profile admits this model".into());
    }
    let result = pace_adapter::pace_candidates_at(
        input.store,
        input.catalog,
        &provider,
        &row.model,
        None,
        &BTreeSet::new(),
        Some(snapshot),
        input.at,
    );
    let output = match result {
        Ok(output) => output,
        Err(DomainError::QuotaAdmission(QuotaAdmissionError::QuotaExhausted {
            account, ..
        })) => {
            let reason = pace_adapter::binding_of(snapshot, &account, &provider, offering)
                .map_or_else(
                    || "quota exhausted".to_owned(),
                    |(view, binding)| blocked_reason(view, binding, input.at),
                );
            return blocked(reason);
        }
        Err(DomainError::QuotaAdmission(QuotaAdmissionError::BindingCooldown {
            retry_after_seconds,
            reason,
            ..
        })) => {
            return blocked(format!(
                "binding cooldown ({}), retry in {}",
                reason.as_str().replace('_', " "),
                duration(retry_after_seconds as f64)
            ));
        }
        Err(DomainError::QuotaAdmission(QuotaAdmissionError::NoEligibleAccount { .. })) => {
            return blocked("no enabled account can serve this model".into());
        }
        Err(_) => return blocked("candidate selection failed".into()),
    };
    let Some(first) = output.candidates.candidates.first() else {
        return blocked("no candidate account".into());
    };
    let found = pace_adapter::binding_of(snapshot, &first.account, &provider, offering);
    let priority = output.priorities.get(&first.account).copied();
    Ok(Some(match (priority, found) {
        (Some(priority), Some((view, binding))) if first.quota_known => Evaluated {
            row,
            verdict: Verdict::Eligible { priority },
            reason: eligible_reason(view, binding, input.at),
        },
        (_, found) => Evaluated {
            row,
            verdict: Verdict::Fallback,
            reason: format!(
                "unverified: {}",
                found.map_or(
                    "no Quota pace evidence for this account".to_owned(),
                    |(_, b)| { reason_text(&b.reason_code) }
                )
            ),
        },
    }))
}

/// Pace state word of a binding.
fn state_word(state: PaceState) -> &'static str {
    match state {
        PaceState::Exhausted => "exhausted",
        PaceState::Unknown => "unknown",
        PaceState::Conserve => "conserve",
        PaceState::Burn => "burn",
        PaceState::Steady => "steady",
    }
}

/// Describes a scored row: state, window, balance, reset, reserve headroom.
fn eligible_reason(view: &PaceAccount, binding: &PaceBinding, at: f64) -> String {
    let window = binding
        .binding_window
        .as_ref()
        .and_then(|reference| view.window(reference));
    let mut text = state_word(binding.pace_state).to_owned();
    if let Some(window) = window {
        text.push(' ');
        text.push_str(&clean(&window.label));
        if let Some(remaining) = window.remaining_percent {
            text.push_str(&format!(" {}% left", number(remaining)));
        }
        if let Some(reset) = window.reset_at.filter(|reset| *reset > at) {
            text.push_str(&format!(", reset in {}", duration(reset - at)));
        }
    }
    if binding.pace_state == PaceState::Conserve {
        text.push_str(&format!(", {}", reason_text(&binding.reason_code)));
    }
    if let Some(PaceReserve {
        status: ReserveStatus::Clear,
        headroom_pp: Some(headroom),
        threshold_percent,
        ..
    }) = &binding.reserve
    {
        text.push_str(&format!(
            ", {} pp above owner reserve ({}%)",
            number(*headroom),
            number(*threshold_percent)
        ));
    }
    text
}

/// Describes a blocked binding: owner reserve first, then exhaustion.
fn blocked_reason(view: &PaceAccount, binding: &PaceBinding, at: f64) -> String {
    if let Some(reserve) = &binding.reserve {
        match reserve.status {
            ReserveStatus::Blocked => {
                return format!(
                    "owner reserve ({}% left; recommendation needs more than {}%)",
                    reserve.remaining_percent.map_or("?".into(), number),
                    number(reserve.threshold_percent)
                );
            }
            ReserveStatus::Unverified => {
                return "owner reserve unverified; no fresh shared weekly counter".to_owned();
            }
            ReserveStatus::Clear => {}
        }
    }
    let reset = binding
        .binding_window
        .as_ref()
        .and_then(|reference| view.window(reference))
        .and_then(|window| window.reset_at)
        .filter(|reset| *reset > at);
    let mut text = reason_text(&binding.reason_code);
    if binding.pace_state == PaceState::Exhausted
        && let Some(reset) = reset
    {
        text.push_str(&format!(", reset in {}", duration(reset - at)));
    }
    text
}

/// Describes a stable Quota reason code with a bounded plain phrase.
fn reason_text(code: &str) -> String {
    match code {
        "surplus_before_reset" => "surplus before reset",
        "behind_even_pace" => "behind even pace",
        "projected_runout" => "projected run-out before reset",
        "on_pace" => "on pace",
        "exhaustion_latched" => "exhaustion latched",
        "no_remaining" => "no quota remaining",
        "owner_reserve" => "owner reserve",
        "owner_reserve_unverified" => "owner reserve unverified",
        "owner_excluded" => "owner excluded",
        "stale_observation" => "stale observation",
        "missing_period" => "unknown window period",
        "missing_observation" => "no observation",
        other => return clean(&other.replace('_', " ")),
    }
    .to_owned()
}

/// Removes control characters and bounds one display token.
fn clean(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control())
        .take(40)
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Bounds one reason line without splitting a character.
fn bounded(text: &str) -> String {
    let mut line: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_REASON_CHARS)
        .collect();
    if text.chars().count() > MAX_REASON_CHARS {
        line.pop();
        line.push('…');
    }
    line
}

/// Formats a percentage with at most one decimal, dropping a trailing zero.
fn number(value: f64) -> String {
    if (value - value.round()).abs() < 0.05 {
        format!("{:.0}", value.round())
    } else {
        format!("{value:.1}")
    }
}

/// Formats a positive span as `Xd Yh`, `Yh` or minutes.
fn duration(seconds: f64) -> String {
    let seconds = if seconds.is_finite() {
        seconds.max(0.0)
    } else {
        0.0
    };
    let minutes = (seconds / 60.0).floor() as u64;
    let (days, hours) = (minutes / 1440, (minutes % 1440) / 60);
    match (days, hours) {
        (0, 0) if minutes == 0 => "<1m".to_owned(),
        (0, 0) => format!("{minutes}m"),
        (0, hours) => format!("{hours}h"),
        (days, 0) => format!("{days}d"),
        (days, hours) => format!("{days}d {hours}h"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The strict row grammar accepts the published row shapes and nothing else.
    #[test]
    fn parse_row_is_strict() {
        let row = parse_row(
            "claude",
            "claude-fable-5-2",
            "| `claude-fable-5-2` | `high` | Tier S, row 3: review, diagnosis and design only, never code changes; only when no other S row fits. |",
        )
        .unwrap();
        assert_eq!((row.tier, row.order), ('S', 3));
        assert_eq!(row.effort.as_deref(), Some("high"));
        assert!(row.no_code && row.last_resort);
        let default = parse_row(
            "opencode-go",
            "hy4",
            "| `hy4` | default | Tier D, row 5: simple development and analysis. |",
        )
        .unwrap();
        assert_eq!(default.effort, None);
        assert!(!default.no_code && !default.last_resort);
        for bad in [
            "| `claude-fable-5-2` | `max` | Exception beyond S: review or decisions only. |",
            "| `other` | `high` | Tier S, row 3: x |",
            "| `m` | high | Tier S, row 3: x |",
            "| `m` | `high` | Tier G, row 3: x |",
            "| `m` | `high` | Tier S, row 0: x |",
            "| `m` | `high` | Tier S, row 3 x |",
            "| `m` | `high` | Tier S, row 3: a | extra |",
            "`m` | `high` | Tier S, row 3: x",
            "| `m` | `hi gh` | Tier S, row 3: x |",
            "prefer Tier S for review",
        ] {
            assert!(parse_row("p", "m", bad).is_none(), "{bad}");
        }
    }

    /// Spans and percentages print compactly and stably.
    #[test]
    fn formats_are_compact() {
        assert_eq!(duration(9.0 * 3600.0 + 59.0), "9h");
        assert_eq!(duration(6.5 * 86400.0), "6d 12h");
        assert_eq!(duration(3.0 * 86400.0), "3d");
        assert_eq!(duration(90.0), "1m");
        assert_eq!(duration(5.0), "<1m");
        assert_eq!(number(13.0), "13");
        assert_eq!(number(2.36), "2.4");
        assert_eq!(number(94.97), "95");
    }
}
