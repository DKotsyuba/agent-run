//! Data-driven provider error map and per-attempt provider error evidence.
//!
//! The map (`assets/provider_errors.json`) turns harness evidence — HTTP
//! status, provider error code, harness-native error identifiers, the Run
//! failure kind and the redacted failure text — into one closed provider
//! failure class with its persistence and recommended action. The result is
//! a diagnostic [`ProviderFailure`] for the orchestrator; it never drives
//! quota failover, which stays on [`crate::native_failure`]'s authoritative
//! signals.
//!
//! [`ProviderEvidence`] is filled by the harness drivers while an attempt
//! runs (Claude Code `system/api_retry` and API-error assistant frames, Codex
//! failed turns) and read by the supervisor after the attempt ends.

use crate::native_failure::NativeFailure;
use agent_run_domain::provider_failure::ProviderFailure;
use regex::Regex;
use serde::Deserialize;
use std::{collections::BTreeMap, sync::OnceLock};

/// Class whose identical repetition may stop an attempt early.
pub const SERVER_ERROR: &str = "provider_server_error";
/// Default number of identical consecutive server errors before early stop.
pub const DEFAULT_EARLY_STOP_AFTER: u32 = 3;

/// One class's fixed disposition.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassSpec {
    /// `transient`, `persistent` or `unknown`.
    pub persistence: String,
    /// Closed recommended action.
    pub action: String,
    /// English recommendation.
    pub advice: String,
}

/// Provider display label selected by provider-id substrings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderLabel {
    /// Lowercase provider-id substrings.
    #[serde(rename = "match")]
    tokens: Vec<String>,
    /// Display label.
    label: String,
}

/// One ordered rule; every present criterion must match.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct Rule {
    /// Provider-id substrings.
    providers: Vec<String>,
    /// Provider error codes.
    codes: Vec<String>,
    /// Exact HTTP statuses.
    status: Vec<u16>,
    /// Inclusive HTTP status range.
    status_range: Option<(u16, u16)>,
    /// Harness-native error identifiers.
    native: Vec<String>,
    /// Run failure kinds.
    kinds: Vec<String>,
    /// Lowercase failure-text substrings (any).
    text: Vec<String>,
    /// Whether a text-only rule may match without other provider evidence.
    standalone: bool,
    /// Resulting class.
    class: String,
}

/// The parsed, validated provider error map.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderErrorMap {
    /// Map format version.
    version: u32,
    /// Provenance and semantics note.
    #[allow(dead_code)]
    about: String,
    /// Class dispositions.
    classes: BTreeMap<String, ClassSpec>,
    /// Provider labels in order.
    providers: Vec<ProviderLabel>,
    /// Substrings that mark text as a provider API error.
    api_markers: Vec<String>,
    /// Ordered rules.
    rules: Vec<Rule>,
}

/// The fixed fallback class when provider evidence exists but no rule matched.
pub const UNKNOWN: &str = "unknown_provider_error";

impl ProviderErrorMap {
    /// Parses and validates a map document: every rule names a known class,
    /// has at least one criterion, and `unknown_provider_error` exists.
    pub fn parse(text: &str) -> Result<Self, String> {
        let map: Self = serde_json::from_str(text).map_err(|error| error.to_string())?;
        if map.version != 1 {
            return Err("unsupported provider error map version".into());
        }
        if !map.classes.contains_key(UNKNOWN) {
            return Err("provider error map lacks unknown_provider_error".into());
        }
        for (name, spec) in &map.classes {
            if !matches!(
                spec.persistence.as_str(),
                "transient" | "persistent" | "unknown"
            ) || spec.advice.is_empty()
                || spec.advice.len() > 512
                || spec.action.is_empty()
            {
                return Err(format!("invalid provider error class {name}"));
            }
        }
        for (index, rule) in map.rules.iter().enumerate() {
            let criteria = !rule.providers.is_empty() as u8
                + !rule.codes.is_empty() as u8
                + !rule.status.is_empty() as u8
                + rule.status_range.is_some() as u8
                + !rule.native.is_empty() as u8
                + !rule.kinds.is_empty() as u8
                + !rule.text.is_empty() as u8;
            if !map.classes.contains_key(&rule.class)
                || criteria == 0
                || (criteria == 1 && !rule.providers.is_empty())
                || rule
                    .text
                    .iter()
                    .any(|t| t.is_empty() || t != &t.to_lowercase())
            {
                return Err(format!("invalid provider error rule {index}"));
            }
        }
        Ok(map)
    }

    /// The embedded map shipped with this build.
    pub fn embedded() -> &'static Self {
        static MAP: OnceLock<ProviderErrorMap> = OnceLock::new();
        MAP.get_or_init(|| {
            Self::parse(include_str!("../../../assets/provider_errors.json"))
                .expect("embedded provider error map is valid")
        })
    }

    /// The disposition of `class`.
    pub fn class(&self, class: &str) -> Option<&ClassSpec> {
        self.classes.get(class)
    }

    /// Display label of a provider id, when known.
    pub fn label(&self, provider: &str) -> Option<&str> {
        let provider = provider.to_ascii_lowercase();
        self.providers
            .iter()
            .find(|p| p.tokens.iter().any(|t| provider.contains(t.as_str())))
            .map(|p| p.label.as_str())
    }

    /// Classifies one observation; `None` when it carries no provider
    /// evidence at all.
    pub fn classify(&self, obs: &Observation<'_>) -> Option<Classified> {
        let text = obs.text.map(str::to_lowercase).unwrap_or_default();
        let status = obs.http_status.or_else(|| parse_status(&text));
        let code = parse_code(obs.text.unwrap_or(""));
        let provider = obs.provider.to_ascii_lowercase();
        let marked = self.api_markers.iter().any(|m| text.contains(m.as_str()));
        let evidence = status.is_some() || !obs.native.is_empty() || obs.attempts > 0;
        let rule = self.rules.iter().find(|rule| {
            (rule.providers.is_empty()
                || rule.providers.iter().any(|p| provider.contains(p.as_str())))
                && (rule.codes.is_empty()
                    || code
                        .as_deref()
                        .is_some_and(|c| rule.codes.iter().any(|r| r == c)))
                && (rule.status.is_empty() || status.is_some_and(|s| rule.status.contains(&s)))
                && rule
                    .status_range
                    .is_none_or(|(lo, hi)| status.is_some_and(|s| (lo..=hi).contains(&s)))
                && (rule.native.is_empty()
                    || obs
                        .native
                        .iter()
                        .any(|n| rule.native.iter().any(|r| r == n)))
                && (rule.kinds.is_empty()
                    || obs
                        .failure_kind
                        .is_some_and(|k| rule.kinds.iter().any(|r| r == k)))
                && (rule.text.is_empty() || rule.text.iter().any(|t| text.contains(t.as_str())))
                && (!only_text(rule) || rule.standalone || marked || evidence)
        });
        let class = match rule {
            Some(rule) => rule.class.as_str(),
            None if evidence
                || marked
                || obs
                    .failure_kind
                    .is_some_and(|k| matches!(k, "provider_error" | "provider_overloaded")) =>
            {
                UNKNOWN
            }
            None => return None,
        };
        Some(Classified {
            class: class.to_owned(),
            http_status: status,
            provider_code: code,
        })
    }
}

/// Whether a rule's only criteria are text (and optionally providers).
fn only_text(rule: &Rule) -> bool {
    !rule.text.is_empty()
        && rule.codes.is_empty()
        && rule.status.is_empty()
        && rule.status_range.is_none()
        && rule.native.is_empty()
        && rule.kinds.is_empty()
}

/// Extracts an HTTP status from common harness error phrasings
/// (`API Error: 500`, `status code 429`, `HTTP 503`, `"status":529`).
fn parse_status(lower: &str) -> Option<u16> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(
            r#"(?:api error:?|status code:?|http status:?|"status"\s*:|status:|\bhttp/?(?:\d(?:\.\d)?)?)\s*"?([1-5]\d\d)\b"#,
        )
        .expect("static regex")
    });
    re.captures(lower)?.get(1)?.as_str().parse().ok()
}

/// Extracts a provider error code: `[1234]` (z.ai as rendered by Claude
/// Code) or a JSON `"code": "1234"` / `"code": 1234`.
fn parse_code(text: &str) -> Option<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r#"\[(\d{3,6})\]|"code"\s*:\s*"?(\d{3,6})\b"#).expect("static regex")
    });
    let captures = re.captures(text)?;
    captures
        .get(1)
        .or_else(|| captures.get(2))
        .map(|m| m.as_str().to_owned())
}

/// What the map is asked to classify.
#[derive(Debug, Clone, Default)]
pub struct Observation<'a> {
    /// Trusted provider id.
    pub provider: &'a str,
    /// Latest structured HTTP status, when the harness reported one.
    pub http_status: Option<u16>,
    /// Harness-native error identifiers (`codex.<code>`, `claude.<error>`,
    /// `native.<class>`).
    pub native: Vec<String>,
    /// Run failure kind.
    pub failure_kind: Option<&'a str>,
    /// Redacted failure text.
    pub text: Option<&'a str>,
    /// Observed failed provider calls.
    pub attempts: u32,
}

/// The decided class with the facts parsed on the way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classified {
    /// Class name from the map.
    pub class: String,
    /// Structured or parsed HTTP status.
    pub http_status: Option<u16>,
    /// Parsed provider error code.
    pub provider_code: Option<String>,
}

/// The `native.<class>` identifier of a typed native failure.
pub fn native_id(failure: &NativeFailure) -> &'static str {
    match failure {
        NativeFailure::QuotaExhausted { .. } => "native.quota_exhausted",
        NativeFailure::Throttled => "native.throttled",
        NativeFailure::Auth => "native.auth",
        NativeFailure::BillingUnavailable => "native.billing_unavailable",
        NativeFailure::ContextWindow => "native.context_window",
        NativeFailure::Network => "native.network",
        NativeFailure::Other => "native.other",
    }
}

/// The `codex.<code>` identifier of a Codex `TurnError`, with the HTTP
/// status of a connection variant.
pub fn codex_native(error: &serde_json::Value) -> (Option<String>, Option<u16>) {
    match &error["codexErrorInfo"] {
        serde_json::Value::String(code) if token(code) => (Some(format!("codex.{code}")), None),
        serde_json::Value::Object(variant) if variant.len() == 1 => {
            let (name, detail) = variant.iter().next().expect("one entry");
            let status = detail["httpStatusCode"]
                .as_u64()
                .and_then(|s| u16::try_from(s).ok())
                .filter(|s| (100..=599).contains(s));
            (token(name).then(|| format!("codex.{name}")), status)
        }
        _ => (None, None),
    }
}

/// Whether `value` is a short identifier token.
fn token(value: &str) -> bool {
    (1..=48).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

/// Identity of one provider error for streak counting: (status, native).
type ErrorKey = (Option<u16>, Option<String>);

/// Provider API errors observed during one attempt, plus the early-stop
/// policy the supervisor configured for it.
#[derive(Debug, Clone, Default)]
pub struct ProviderEvidence {
    /// Identical consecutive server errors that stop the attempt; 0 disables.
    pub early_stop_after: u32,
    /// Latest HTTP status.
    pub http_status: Option<u16>,
    /// Latest harness-native error identifier.
    pub native_error: Option<String>,
    /// Failed provider calls observed (retries and the terminal error).
    pub attempts: u32,
    /// Epoch seconds of the first observed error.
    pub first_at: Option<f64>,
    /// Epoch seconds of the last observed error.
    pub last_at: Option<f64>,
    /// Run stopped the attempt early.
    pub early_stopped: bool,
    /// Consecutive identical errors and their key.
    streak: (u32, Option<ErrorKey>),
}

impl ProviderEvidence {
    /// Records one failed provider call. Returns the number of consecutive
    /// identical (status, native error) failures including this one.
    pub fn api_error(&mut self, status: Option<u16>, native: Option<String>, at: f64) -> u32 {
        self.attempts = self.attempts.saturating_add(1);
        self.first_at.get_or_insert(at);
        self.last_at = Some(at);
        if status.is_some() {
            self.http_status = status;
        }
        if native.is_some() {
            self.native_error.clone_from(&native);
        }
        let key = Some((status, native));
        if self.streak.1 == key {
            self.streak.0 = self.streak.0.saturating_add(1);
        } else {
            self.streak = (1, key);
        }
        self.streak.0
    }

    /// Fills status/native from a terminal frame without counting a new call.
    pub fn terminal(&mut self, status: Option<u16>, native: Option<String>) {
        if status.is_some() {
            self.http_status = status;
        }
        if native.is_some() {
            self.native_error = native;
        }
    }

    /// Successful model output ends any streak of identical errors.
    pub fn progressed(&mut self) {
        self.streak = (0, None);
    }

    /// Whether `streak` identical failures of this (status, native) pair
    /// reached the early-stop threshold for a provider server error.
    pub fn should_stop(&self, streak: u32, status: Option<u16>, native: Option<&str>) -> bool {
        self.early_stop_after > 0
            && streak >= self.early_stop_after
            && ProviderErrorMap::embedded()
                .classify(&Observation {
                    http_status: status,
                    native: native.map(str::to_owned).into_iter().collect(),
                    attempts: 1,
                    ..Observation::default()
                })
                .is_some_and(|c| c.class == SERVER_ERROR)
    }
}

/// Everything the supervisor knows about a failed attempt.
#[derive(Debug, Clone)]
pub struct FailedAttempt<'a> {
    /// Trusted provider id.
    pub provider: &'a str,
    /// Trusted harness id.
    pub harness: &'a str,
    /// Run failure kind.
    pub failure_kind: Option<&'a str>,
    /// Redacted failure text.
    pub failure_text: Option<&'a str>,
    /// Typed native failure, when the harness reported one.
    pub native_failure: Option<&'a NativeFailure>,
    /// Evidence collected while the attempt ran.
    pub evidence: &'a ProviderEvidence,
}

/// Builds the provider failure report of a failed attempt, or `None` when
/// nothing in it points at the provider.
pub fn report(attempt: &FailedAttempt<'_>) -> Option<ProviderFailure> {
    let map = ProviderErrorMap::embedded();
    let evidence = attempt.evidence;
    let mut native = Vec::new();
    native.extend(evidence.native_error.clone());
    native.extend(
        attempt
            .native_failure
            .map(native_id)
            .filter(|id| *id != "native.other")
            .map(str::to_owned),
    );
    let classified = map.classify(&Observation {
        provider: attempt.provider,
        http_status: evidence.http_status,
        native,
        failure_kind: attempt.failure_kind,
        text: attempt.failure_text,
        attempts: evidence.attempts,
    })?;
    let spec = map.class(&classified.class)?;
    let failure = ProviderFailure {
        persistence: spec.persistence.clone(),
        action: spec.action.clone(),
        advice: spec.advice.clone(),
        class: classified.class,
        provider: attempt.provider.chars().take(128).collect(),
        provider_label: map.label(attempt.provider).map(str::to_owned),
        harness: attempt.harness.to_owned(),
        http_status: classified.http_status,
        provider_code: classified.provider_code,
        native_error: evidence.native_error.clone().filter(|n| token(n)),
        attempts: (evidence.attempts > 0).then_some(evidence.attempts),
        first_at: evidence.first_at,
        last_at: evidence.last_at,
        early_stopped: evidence.early_stopped,
        repeated_after_resume: false,
    };
    failure.validate().then_some(failure)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The real z.ai failure as rendered by Claude Code (ag-20261208-…).
    const ZAI_1234: &str = "API Error: 500 [1234][Network error, error id: 20261208112333abc, please try again later] This is a server-side issue, usually temporary — try again in a moment. If it persists, check your inference gateway (api.z.ai).";
    /// Claude Code 2.1.339 terminal text for a gateway HTTP 500 (local probe).
    const CLAUDE_500: &str = "API Error: 500 Network error, error id: 20261208abc, please contact customer service. This is a server-side issue, usually temporary — try again in a moment. If it persists, check your inference gateway (127.0.0.1:18765).";

    fn classify(
        provider: &str,
        kind: Option<&str>,
        text: Option<&str>,
        native: &[&str],
    ) -> Option<String> {
        ProviderErrorMap::embedded()
            .classify(&Observation {
                provider,
                failure_kind: kind,
                text,
                native: native.iter().map(|n| (*n).to_owned()).collect(),
                ..Observation::default()
            })
            .map(|c| c.class)
    }

    /// The embedded map parses and every class is reachable by some rule.
    #[test]
    fn embedded_map_is_valid_and_complete() {
        let map = ProviderErrorMap::embedded();
        for class in map.classes.keys().filter(|c| *c != UNKNOWN) {
            assert!(map.rules.iter().any(|r| &r.class == class), "{class}");
        }
        assert!(ProviderErrorMap::parse(r#"{"version":2,"about":"","classes":{},"providers":[],"api_markers":[],"rules":[]}"#).is_err());
        let bad_rule = include_str!("../../../assets/provider_errors.json").replacen(
            r#""class": "auth_expired"}"#,
            r#""class": "nope"}"#,
            1,
        );
        assert!(ProviderErrorMap::parse(&bad_rule).is_err());
    }

    /// z.ai code 1234 over HTTP 500 is a provider server error with code.
    #[test]
    fn zai_1234_is_a_provider_server_error() {
        let c = ProviderErrorMap::embedded()
            .classify(&Observation {
                provider: "glm",
                failure_kind: Some("engine_error"),
                text: Some(ZAI_1234),
                ..Observation::default()
            })
            .unwrap();
        assert_eq!(c.class, SERVER_ERROR);
        assert_eq!(c.http_status, Some(500));
        assert_eq!(c.provider_code.as_deref(), Some("1234"));
        assert_eq!(
            classify("claude", Some("engine_error"), Some(CLAUDE_500), &[]).as_deref(),
            Some(SERVER_ERROR)
        );
    }

    /// Provider-specific codes win over the generic HTTP 429 mapping, and
    /// only for the provider that defines them.
    #[test]
    fn zai_codes_are_provider_scoped() {
        for (text, class) in [
            (
                r#"API Error: 429 {"error":{"code":"1302","message":"Rate limit reached for requests"}}"#,
                "rate_limited",
            ),
            (
                r#"API Error: 429 {"error":{"code":"1308","message":"Usage limit reached for 5 hour"}}"#,
                "quota_exhausted",
            ),
            (
                r#"API Error: 429 {"error":{"code":"1113","message":"Insufficient balance or no resource package"}}"#,
                "quota_exhausted",
            ),
            (
                r#"API Error: 429 {"error":{"code":"1305","message":"The service may be temporarily overloaded"}}"#,
                "overloaded",
            ),
            (
                r#"API Error: 400 {"error":{"code":"1261","message":"Prompt too long"}}"#,
                "context_too_long",
            ),
            (
                r#"API Error: 400 {"error":{"code":"1301","message":"System detected potentially unsafe or sensitive content"}}"#,
                "content_rejected",
            ),
            (
                r#"API Error: 401 {"error":{"code":"1003","message":"Authentication Token expired"}}"#,
                "auth_expired",
            ),
        ] {
            assert_eq!(
                classify("zai-coding", None, Some(text), &[]).as_deref(),
                Some(class),
                "{text}"
            );
        }
        // The same 1308 body from an unrelated provider is only an HTTP 429.
        assert_eq!(
            classify(
                "deepseek",
                None,
                Some(r#"API Error: 429 {"error":{"code":"1308"}}"#),
                &[]
            )
            .as_deref(),
            Some("rate_limited")
        );
    }

    /// Codex structured errors (native_failure fixtures) map to classes;
    /// a connection variant's status takes precedence.
    #[test]
    fn codex_signals_map_to_classes() {
        for (error, class) in [
            (
                json!({"codexErrorInfo":"usageLimitExceeded"}),
                "quota_exhausted",
            ),
            (
                json!({"codexErrorInfo":"rateLimitExceeded"}),
                "rate_limited",
            ),
            (json!({"codexErrorInfo":"serverOverloaded"}), "overloaded"),
            (
                json!({"codexErrorInfo":"internalServerError"}),
                SERVER_ERROR,
            ),
            (json!({"codexErrorInfo":"unauthorized"}), "auth_expired"),
            (
                json!({"codexErrorInfo":"contextWindowExceeded"}),
                "context_too_long",
            ),
            (json!({"codexErrorInfo":"cyberPolicy"}), "content_rejected"),
            (
                json!({"codexErrorInfo":{"responseStreamDisconnected":{"httpStatusCode":null}}}),
                "network_timeout",
            ),
            (
                json!({"codexErrorInfo":{"httpConnectionFailed":{"httpStatusCode":429}}}),
                "rate_limited",
            ),
            (
                json!({"codexErrorInfo":{"responseTooManyFailedAttempts":{"httpStatusCode":502}}}),
                SERVER_ERROR,
            ),
            (json!({"codexErrorInfo":"sessionBudgetExceeded"}), UNKNOWN),
        ] {
            let (native, status) = codex_native(&error);
            let c = ProviderErrorMap::embedded()
                .classify(&Observation {
                    provider: "codex",
                    http_status: status,
                    native: native.into_iter().collect(),
                    ..Observation::default()
                })
                .unwrap();
            assert_eq!(c.class, class, "{error}");
        }
        assert_eq!(codex_native(&json!({"codexErrorInfo":7})), (None, None));
    }

    /// Claude Code assistant error identifiers and typed native failures.
    #[test]
    fn claude_and_typed_native_failures_map_to_classes() {
        for (native, class) in [
            ("claude.rate_limit", "rate_limited"),
            ("claude.overloaded", "overloaded"),
            ("claude.server_error", SERVER_ERROR),
            ("claude.authentication_failed", "auth_expired"),
            ("claude.billing_error", "quota_exhausted"),
            ("native.quota_exhausted", "quota_exhausted"),
            ("native.context_window", "context_too_long"),
            ("native.network", "network_timeout"),
            ("claude.invalid_request", UNKNOWN),
        ] {
            assert_eq!(
                classify("claude", None, None, &[native]).as_deref(),
                Some(class),
                "{native}"
            );
        }
        assert_eq!(
            classify("claude", None, None, &["claude.server_error"]).as_deref(),
            Some(SERVER_ERROR)
        );
        assert_eq!(
            classify(
                "claude",
                Some("engine_error"),
                Some("API Error: 529 overloaded_error"),
                &["claude.server_error"]
            )
            .as_deref(),
            Some("overloaded")
        );
    }

    /// Text-only rules: distinctive phrases stand alone, generic words need
    /// an API marker, and harness failures without evidence stay unclassified.
    #[test]
    fn text_rules_need_markers_unless_standalone() {
        for (kind, text, class) in [
            (
                Some("auth_failed"),
                "Not logged in · Please run /login",
                Some("logged_out"),
            ),
            (
                Some("auth_failed"),
                "OAuth token has expired",
                Some("auth_expired"),
            ),
            (
                Some("engine_error"),
                "Prompt is too long",
                Some("context_too_long"),
            ),
            (
                Some("engine_error"),
                "You've hit your usage limit",
                Some("quota_exhausted"),
            ),
            (Some("nonzero_exit"), "request timed out after 600s", None),
            (
                Some("nonzero_exit"),
                "API Error: Request timed out.",
                Some("network_timeout"),
            ),
            (
                Some("engine_error"),
                "API Error: Connection error.",
                Some("network_timeout"),
            ),
            (Some("runtime_failed"), "panicked at src/main.rs", None),
            (Some("provider_error"), "something odd", Some(UNKNOWN)),
            (
                Some("quota_exhausted"),
                "failover_blocked: no account",
                Some("quota_exhausted"),
            ),
            (
                Some("codex_internalServerError"),
                "boom",
                Some(SERVER_ERROR),
            ),
        ] {
            assert_eq!(
                classify("claude", kind, Some(text), &[]).as_deref(),
                class,
                "{text}"
            );
        }
    }

    /// Statuses parse from common phrasings; codes from brackets and JSON.
    #[test]
    fn status_and_code_parsing() {
        for (text, status) in [
            ("api error: 500 boom", Some(500)),
            ("request failed with status code 429", Some(429)),
            ("http 503 service unavailable", Some(503)),
            (r#"{"status": 529}"#, Some(529)),
            ("error 12345 occurred", None),
        ] {
            assert_eq!(parse_status(text), status, "{text}");
        }
        assert_eq!(parse_code(ZAI_1234).as_deref(), Some("1234"));
        assert_eq!(parse_code(r#"{"code": 1302}"#).as_deref(), Some("1302"));
        assert_eq!(parse_code("no code"), None);
    }

    /// Evidence counts calls, tracks the window and the identical streak,
    /// and early stop applies only to server errors at the threshold.
    #[test]
    fn evidence_streak_and_early_stop() {
        let mut e = ProviderEvidence {
            early_stop_after: 3,
            ..ProviderEvidence::default()
        };
        let server = || Some("claude.server_error".to_owned());
        assert_eq!(e.api_error(Some(500), server(), 10.0), 1);
        assert_eq!(e.api_error(Some(500), server(), 20.0), 2);
        assert!(!e.should_stop(2, Some(500), Some("claude.server_error")));
        e.progressed();
        assert_eq!(e.api_error(Some(500), server(), 30.0), 1);
        assert_eq!(e.api_error(Some(502), server(), 40.0), 1);
        assert_eq!(e.api_error(Some(502), server(), 50.0), 2);
        assert_eq!(e.api_error(Some(502), server(), 60.0), 3);
        assert!(e.should_stop(3, Some(502), Some("claude.server_error")));
        assert!(!e.should_stop(5, Some(429), Some("claude.rate_limit")));
        assert!(!e.should_stop(5, Some(529), Some("claude.overloaded")));
        assert_eq!(
            (e.attempts, e.first_at, e.last_at),
            (6, Some(10.0), Some(60.0))
        );
        e.early_stop_after = 0;
        assert!(!e.should_stop(9, Some(500), None));
    }

    /// The report carries trusted identity, label, counts and the class's
    /// fixed disposition; no provider evidence means no report.
    #[test]
    fn report_builds_a_valid_provider_failure() {
        let mut evidence = ProviderEvidence::default();
        for at in [100.0, 200.0, 300.0] {
            evidence.api_error(Some(500), Some("claude.server_error".into()), at);
        }
        evidence.early_stopped = true;
        let failure = report(&FailedAttempt {
            provider: "glm",
            harness: "claude",
            failure_kind: Some("provider_error"),
            failure_text: Some(ZAI_1234),
            native_failure: Some(&NativeFailure::Other),
            evidence: &evidence,
        })
        .unwrap();
        assert_eq!(failure.class, SERVER_ERROR);
        assert_eq!(failure.provider_label.as_deref(), Some("z.ai"));
        assert_eq!(failure.provider_code.as_deref(), Some("1234"));
        assert_eq!(failure.attempts, Some(3));
        assert_eq!(failure.action, "fresh_start_with_summary");
        assert!(failure.early_stopped && failure.validate());
        assert!(
            report(&FailedAttempt {
                provider: "claude",
                harness: "claude",
                failure_kind: Some("no_answer"),
                failure_text: None,
                native_failure: None,
                evidence: &ProviderEvidence::default(),
            })
            .is_none()
        );
    }
}
