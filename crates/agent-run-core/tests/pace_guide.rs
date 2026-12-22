//! Delegation-guide tier rows by Quota pace: client compatibility with older and newer
//! Quota, candidate consistency with Run's local selection, filters, ties, outage, tier
//! membership, effort, the Claude owner reserve and the last-resort rule. Quota data is
//! synthetic; the local registry, config loader and candidate ranking are real.

use agent_run_config::provider_config::ProviderConfig;
use agent_run_core::{
    capacity::{
        pace_adapter::{self, PaceRead},
        provider_catalog,
    },
    quota_client::{self, Error, PaceSnapshot, ServiceError},
};
use agent_run_domain::{
    ModelsQuery,
    catalog::{AccountRecord, AccountStatus, QuotaAdmissionError},
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, os::unix::fs::PermissionsExt, path::Path, path::PathBuf};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    task::JoinHandle,
};

/// Evaluation clock of every synthetic snapshot.
const AT: f64 = 1_800_000_000.0;
const HOUR: f64 = 3600.0;

/// Formats one published tier row of a model's recommendations.
fn row(model: &str, effort: &str, tier: &str, order: u32, text: &str) -> String {
    let effort = if effort == "default" {
        "default".to_owned()
    } else {
        format!("`{effort}`")
    };
    format!("| `{model}` | {effort} | Tier {tier}, row {order}: {text} |")
}

/// Last-resort text of the Fable rows.
const LAST_RESORT: &str =
    "review, diagnosis and design only, never code changes; only when no other";

/// Renders recommendations as a TOML array of strings.
fn toml_list(lines: &[String]) -> String {
    let items: Vec<String> = lines.iter().map(|line| format!("{line:?}")).collect();
    format!("[{}]", items.join(", "))
}

/// Writes the synthetic provider config mirroring the live tier rows.
fn write_config(root: &Path) {
    let sol = toml_list(&[
        row("gpt-6.2-sol", "xhigh", "A", 1, "design and diagnosis."),
        row("gpt-6.2-sol", "medium", "B", 1, "heavy implementation."),
        row("gpt-6.2-sol", "low", "C", 1, "ordinary development."),
    ]);
    let astra = toml_list(&[
        row("gpt-6.2-astra", "xhigh", "S", 1, "critical problems."),
        row("gpt-6.2-astra", "medium", "A", 2, "design and diagnosis."),
    ]);
    let opus = toml_list(&[
        row("claude-opus-5-5", "max", "S", 2, "main Claude pair."),
        row("claude-opus-5-5", "xhigh", "A", 3, "main Claude pair."),
        row("claude-opus-5-5", "high", "B", 2, "main Claude pair."),
    ]);
    let fable = toml_list(&[
        row(
            "claude-fable-5-2",
            "high",
            "S",
            3,
            &format!("{LAST_RESORT} S row fits."),
        ),
        row(
            "claude-fable-5-2",
            "medium",
            "A",
            4,
            &format!("{LAST_RESORT} A row fits."),
        ),
        "| `claude-fable-5-2` | `max` | Exception beyond S: review or decisions only. |".to_owned(),
    ]);
    let glm = toml_list(&[row("glm-5.3", "max", "D", 3, "simple development.")]);
    let flash = toml_list(&[
        row("deepseek-v4.1-flash", "max", "D", 1, "simple development."),
        row("deepseek-v4.1-flash", "high", "E", 2, "exact edits."),
    ]);
    let hy4 = toml_list(&[row("hy4", "default", "D", 5, "simple development.")]);
    fs::write(
        root.join("config.toml"),
        format!(
            r#"schema_version = 2
[harnesses.codex]
binary = "/bin/true"
home = "{root}/codex"
[harnesses.claude-code]
binary = "/bin/true"
home = "{root}/claude"

[providers.codex]
harness = "codex"
connection = {{ kind = "native" }}
auth_family = "openai"
limits_source = "none"
[[providers.codex.models]]
id = "gpt-6.2-sol"
allowed_params = {{ effort = ["low", "medium", "high", "xhigh"] }}
recommendations = {sol}
[[providers.codex.models]]
id = "gpt-6.2-astra"
allowed_params = {{ effort = ["low", "medium", "high", "xhigh"] }}
recommendations = {astra}
[[providers.codex.bindings]]
label = "native"
account = "acct-codex"

[providers.claude]
harness = "claude-code"
connection = {{ kind = "custom", endpoint = "https://api.example.com/claude", protocol = "messages" }}
auth_family = "anthropic"
limits_source = "none"
ordered_accounts = true
[[providers.claude.models]]
id = "claude-opus-5-5"
recommendations = {opus}
[[providers.claude.models]]
id = "claude-fable-5-2"
recommendations = {fable}
[[providers.claude.bindings]]
label = "first"
account = "acct-claude-a"
connection = {{ kind = "native" }}
priority_multiplier = 2.0
[[providers.claude.bindings]]
label = "second"
account = "acct-claude-b"
connection = {{ kind = "native" }}
priority_multiplier = 1.0

[providers.glm]
harness = "claude-code"
connection = {{ kind = "custom", endpoint = "https://api.example.com/api", protocol = "messages" }}
auth_family = "anthropic"
limits_source = "none"
[[providers.glm.models]]
id = "glm-5.3"
native_model = "glm-5.3"
allowed_params = {{ effort = ["low", "high", "max"] }}
recommendations = {glm}
[[providers.glm.bindings]]
label = "sub"
account = "acct-glm"

[providers.opencode-go]
harness = "claude-code"
connection = {{ kind = "custom", endpoint = "https://go.example.com/api", protocol = "messages" }}
auth_family = "anthropic"
limits_source = "none"
[[providers.opencode-go.models]]
id = "deepseek-v4.1-flash"
native_model = "deepseek-v4.1-flash"
allowed_params = {{ effort = ["low", "high", "max"] }}
recommendations = {flash}
[[providers.opencode-go.models]]
id = "hy4"
native_model = "hy4"
recommendations = {hy4}
[[providers.opencode-go.bindings]]
label = "go"
account = "acct-go"
"#,
            root = root.display()
        ),
    )
    .unwrap();
}

/// A disposable home with one admissible code role and every synthetic account.
fn home() -> TempDir {
    let base = std::env::var_os("AGENT_RUN_TEST_TMP")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let temp = tempfile::Builder::new()
        .prefix("pace-guide-")
        .tempdir_in(base)
        .unwrap();
    let root = temp.path();
    agent_run_store::fixture::initialize(root).unwrap();
    fs::create_dir_all(root.join("profiles")).unwrap();
    for (name, write) in [("code", true), ("review", false)] {
        fs::write(
            root.join(format!("profiles/{name}.md")),
            format!(
                "+++\nrevision = \"{name}1\"\nwrite = {write}\nnetwork = false\nallow_external_read_roots = false\nskills = []\nmcp = []\nrequired_constraints = []\n+++\nRole.\n"
            ),
        )
        .unwrap();
    }
    write_config(root);
    let mut store = agent_run_store::fixture::open(root).unwrap();
    for (id, family, reference) in [
        ("acct-codex", "openai", "named:codex:synthetic-codex"),
        ("acct-claude-a", "anthropic", "keychain:synthetic-a:ref"),
        ("acct-claude-b", "anthropic", "keychain:synthetic-b:ref"),
        ("acct-glm", "anthropic", "keychain:synthetic-glm:ref"),
        ("acct-go", "anthropic", "keychain:synthetic-go:ref"),
    ] {
        store
            .register_account(&AccountRecord {
                account_id: id.parse().unwrap(),
                auth_family: family.parse().unwrap(),
                secret_ref: reference.parse().unwrap(),
                status: AccountStatus::Enabled,
            })
            .unwrap();
    }
    temp
}

/// One window of a synthetic account: state, scored `base`, remaining and hours to reset.
fn window(lane: &str, name: &str, label: &str, remaining: f64, hours: f64, state: &str) -> Value {
    json!({
        "lane": lane, "source": "collector", "window": name, "label": label, "scope": "shared",
        "observed_at": AT - 60.0, "valid_until": AT + 600.0, "reset_at": AT + hours * HOUR,
        "last_remaining_percent": remaining, "latched": false, "pace_state": state,
        "reason_code": match state { "burn" => "surplus_before_reset", "conserve" => "behind_even_pace",
            "exhausted" => "no_remaining", "unknown" => "stale_observation", _ => "on_pace" },
        "remaining_percent": remaining, "period_seconds": 604800.0, "time_share": 0.1,
        "even_remaining_percent": 10.0, "pace_ratio": 1.0, "surplus_pp": 0.0,
        "burn_percent_per_hour": 0.1, "projected_left_pp": 5.0, "projection_status": "reliable",
        "decision_basis": "projection", "base_score": 1.0, "state_until": AT + 600.0,
    })
}

/// A binding decision on one window; `score` makes it eligible, `reserve` adds the owner reserve.
#[allow(clippy::too_many_arguments)] // Flat synthetic-fixture builder; every field is a distinct fact.
fn binding(
    provider: &str,
    model: &str,
    lane: &str,
    name: &str,
    state: &str,
    eligibility: &str,
    reason: &str,
    score: Option<f64>,
    reserve: Option<Value>,
) -> Value {
    let reference = json!({"lane": lane, "source": "collector", "window": name});
    json!({
        "provider": provider, "model": model, "native_model": model,
        "governing_windows": [reference], "binding_window": reference,
        "pace_state": state, "eligibility": eligibility, "reason_code": reason,
        "base_score": score, "effective_multiplier": 1.0, "effective_score": score,
        "valid_until": if state == "unknown" { Value::Null } else { json!(AT + 600.0) },
        "reserve": reserve, "priority_expires_at": null, "evidence": "fresh",
    })
}

/// A clear reserve with signed headroom over the 10% threshold.
fn reserve(remaining: f64) -> Value {
    json!({"threshold_percent": 10.0,
        "status": if remaining > 10.0 { "clear" } else { "blocked" },
        "remaining_percent": remaining, "headroom_pp": remaining - 10.0,
        "projected_headroom_pp": null})
}

/// Reserve evidence with no fresh shared weekly counter.
fn unverified_reserve() -> Value {
    json!({"threshold_percent": 10.0, "status": "unverified", "remaining_percent": null,
        "headroom_pp": null, "projected_headroom_pp": null})
}

/// Wraps accounts in the schema-1 pace snapshot envelope.
fn snapshot_json(accounts: Vec<Value>) -> Value {
    json!({
        "schema_version": 1, "pace_policy_version": 1,
        "source_epoch": "0123456789abcdef0123456789abcdef",
        "revision": 12,
        "config_revision": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "priority_revision": 0, "evaluated_at": AT, "reevaluate_at": AT + 300.0,
        "coverage": {"state": "complete", "unobserved": [], "last_collection": null},
        "accounts": accounts,
    })
}

/// One account with its windows and bindings.
fn account(id: &str, windows: Vec<Value>, bindings: Vec<Value>) -> Value {
    json!({"account": id, "windows": windows, "bindings": bindings})
}

/// Bindings of every model of a provider on the same window and decision.
#[allow(clippy::too_many_arguments)] // Same fixture facts, repeated for each model of a provider.
fn all_models(
    provider: &str,
    models: &[&str],
    lane: &str,
    name: &str,
    state: &str,
    eligibility: &str,
    reason: &str,
    score: Option<f64>,
    reserve: Option<Value>,
) -> Vec<Value> {
    models
        .iter()
        .map(|model| {
            binding(
                provider,
                model,
                lane,
                name,
                state,
                eligibility,
                reason,
                score,
                reserve.clone(),
            )
        })
        .collect()
}

const CLAUDE: [&str; 2] = ["claude-opus-5-5", "claude-fable-5-2"];

/// Claude subscription `id` with a shared weekly window and its reserve.
fn claude(id: &str, remaining: f64, hours: f64, state: &str, score: Option<f64>) -> Value {
    let (elig, reason) = match (state, remaining > 10.0) {
        (_, false) => ("blocked", "owner_reserve"),
        ("burn", true) => ("eligible", "surplus_before_reset"),
        ("conserve", true) => ("eligible", "behind_even_pace"),
        _ => ("eligible", "on_pace"),
    };
    account(
        id,
        vec![window(
            "claude-weekly",
            "seven_day",
            "7d",
            remaining,
            hours,
            state,
        )],
        all_models(
            "claude",
            &CLAUDE,
            "claude-weekly",
            "seven_day",
            state,
            elig,
            reason,
            score.filter(|_| remaining > 10.0),
            Some(reserve(remaining)),
        ),
    )
}

/// Codex plan at 95% with 6.5 days left, steady.
fn codex() -> Value {
    account(
        "acct-codex",
        vec![window(
            "codex-weekly",
            "seven_day",
            "7d",
            95.0,
            156.0,
            "steady",
        )],
        all_models(
            "codex",
            &["gpt-6.2-sol", "gpt-6.2-astra"],
            "codex-weekly",
            "seven_day",
            "steady",
            "eligible",
            "on_pace",
            Some(1.0),
            None,
        ),
    )
}

/// GLM at 74% with 2 days left, burn.
fn glm() -> Value {
    account(
        "acct-glm",
        vec![window("glm-weekly", "seven_day", "7d", 74.0, 48.0, "burn")],
        all_models(
            "glm",
            &["glm-5.3"],
            "glm-weekly",
            "seven_day",
            "burn",
            "eligible",
            "surplus_before_reset",
            Some(2.136),
            None,
        ),
    )
}

/// OpenCode Go monthly at 3% with 21 days left, conserve.
fn go() -> Value {
    account(
        "acct-go",
        vec![window(
            "go-monthly",
            "monthly",
            "monthly",
            3.0,
            504.0,
            "conserve",
        )],
        all_models(
            "opencode-go",
            &["deepseek-v4.1-flash", "hy4"],
            "go-monthly",
            "monthly",
            "conserve",
            "eligible",
            "behind_even_pace",
            Some(0.511),
            None,
        ),
    )
}

/// The current real situation: Claude 13%/8h burn, GLM burn, Codex steady, Go conserve.
fn current() -> Vec<Value> {
    vec![
        claude("acct-claude-a", 13.0, 8.0, "burn", Some(2.648)),
        claude("acct-claude-b", 5.0, 8.0, "burn", None),
        codex(),
        glm(),
        go(),
    ]
}

fn parse(accounts: Vec<Value>) -> PaceRead {
    PaceRead::Available(Box::new(
        serde_json::from_value::<PaceSnapshot>(snapshot_json(accounts)).unwrap(),
    ))
}

/// Renders the guide at the snapshot's own evaluation time.
fn guide(root: &Path, query: &ModelsQuery, pace: &PaceRead) -> String {
    let (config, revision) = ProviderConfig::load(root).unwrap();
    let store = agent_run_store::fixture::open(root).unwrap();
    provider_catalog::delegation_guide_with_clock(
        &store, root, &config, &revision, query, None, pace, AT,
    )
    .unwrap()
    .as_str()
    .unwrap()
    .to_owned()
}

/// Returns the tier rows and notes of a guide, one line each.
fn tier_lines(guide: &str) -> Vec<String> {
    guide
        .lines()
        .filter(|line| {
            line.chars().nth(1) == Some(' ')
                && line.chars().next().is_some_and(|c| "SABCDEF".contains(c))
                && line.contains(" · ")
        })
        .map(str::to_owned)
        .collect()
}

/// The unfiltered guide for the current situation, as a list of tier lines.
fn current_lines(root: &Path) -> Vec<String> {
    tier_lines(&guide(root, &ModelsQuery::default(), &parse(current())))
}

/// The first `use now` row of a tier as `provider / model / effort`.
fn use_now(lines: &[String], tier: char) -> Option<String> {
    lines.iter().find_map(|line| {
        let body = line
            .strip_prefix(&format!("{tier} · use now "))?
            .split(" — ")
            .next()?;
        Some(
            body.strip_prefix("(no-code only) ")
                .unwrap_or(body)
                .to_owned(),
        )
    })
}

/// The tier-S Opus row of a guide.
fn opus_s(lines: &[String]) -> &String {
    lines
        .iter()
        .find(|line| line.starts_with("S · ") && line.contains("claude-opus-5-5 / max"))
        .expect("tier S Opus row")
}

/// A scripted local Quota that answers one request and reports the exact bytes it received.
fn fake(response: Vec<u8>) -> (TempDir, PathBuf, JoinHandle<Vec<u8>>) {
    let base = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let dir = tempfile::Builder::new()
        .prefix("pg-")
        .tempdir_in(base)
        .unwrap();
    let path = dir.path().join("quota.sock");
    let listener = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o660)).unwrap();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        stream.read_to_end(&mut request).await.unwrap();
        let _ = stream.write_all(&response).await;
        request
    });
    (dir, path, task)
}

/// One JSON frame as the service writes it.
fn frame(value: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(value).unwrap();
    bytes.push(b'\n');
    bytes
}

/// Reads a pace snapshot from a scripted reply and returns the result and the request bytes.
async fn exchange(reply: Value) -> (Result<PaceSnapshot, Error>, Vec<u8>) {
    let (_dir, path, server) = fake(frame(&reply));
    let result = quota_client::pace_snapshot(&path, None, &[], None).await;
    (result, server.await.unwrap())
}

// --- Client compatibility with older and newer Quota ---

/// A current Quota's reply decodes, and the request is exactly the documented read.
#[tokio::test]
async fn client_reads_the_versioned_pace_snapshot() {
    let (result, request) =
        exchange(json!({"version": 1, "result": snapshot_json(current())})).await;
    let snapshot = result.unwrap();
    assert_eq!(snapshot.accounts.len(), 5);
    assert_eq!(
        request,
        b"{\"version\":1,\"method\":\"pace_snapshot\",\"accounts\":[]}\n"
    );
    let binding = &snapshot.accounts[0].bindings[0];
    assert_eq!(binding.effective_score, Some(2.648));
    assert_eq!(binding.reserve.as_ref().unwrap().headroom_pp, Some(3.0));
}

/// The real producer's output (Agent Quota's pace read at a fixed time, with synthetic
/// accounts) decodes exactly: scoped fable cap, the 13% Claude reserve and the monthly conserve.
#[tokio::test]
async fn client_decodes_the_real_quota_pace_fixture() {
    let reply: Value = serde_json::from_str(include_str!(
        "fixtures/quota-client-v1/pace-snapshot-v1.json"
    ))
    .unwrap();
    let (result, _) = exchange(reply).await;
    let snapshot = result.unwrap();
    assert_eq!(
        (snapshot.schema_version, snapshot.pace_policy_version),
        (1, 1)
    );
    let claude = snapshot
        .accounts
        .iter()
        .find(|account| account.account == "claude-acct")
        .unwrap();
    let opus = claude.bindings.iter().find(|b| b.model == "opus").unwrap();
    assert_eq!(opus.pace_state, quota_client::PaceState::Burn);
    assert_eq!(opus.eligibility, quota_client::PaceEligibility::Eligible);
    assert_eq!(opus.effective_score, Some(2.35));
    let reserve = opus.reserve.as_ref().unwrap();
    assert_eq!(reserve.status, quota_client::ReserveStatus::Clear);
    assert_eq!(reserve.headroom_pp, Some(3.0));
    let window = claude
        .window(opus.binding_window.as_ref().unwrap())
        .unwrap();
    assert_eq!(
        (window.label.as_str(), window.remaining_percent),
        ("7d", Some(13.0))
    );
    // The scoped fable cap governs fable only.
    let fable = claude.bindings.iter().find(|b| b.model == "fable").unwrap();
    assert!(
        fable
            .governing_windows
            .iter()
            .any(|w| w.lane == "model:fable")
    );
    assert!(
        !opus
            .governing_windows
            .iter()
            .any(|w| w.lane == "model:fable")
    );
    let monthly = snapshot
        .accounts
        .iter()
        .flat_map(|account| &account.bindings)
        .find(|b| b.model == "kimi")
        .unwrap();
    assert_eq!(monthly.pace_state, quota_client::PaceState::Conserve);
    assert_eq!(monthly.effective_score, Some(0.511));
}

/// An older Quota refuses the method: a typed unsupported result, never capacity.
#[tokio::test]
async fn client_reports_an_older_quota_as_unsupported() {
    let (result, _) = exchange(json!({"version": 1, "error": "unsupported_method"})).await;
    assert_eq!(
        result.err(),
        Some(Error::Service(ServiceError::UnsupportedMethod))
    );
}

/// Unknown schema or policy versions are unavailable pace, as are malformed or contradictory replies.
#[tokio::test]
async fn client_rejects_unknown_versions_and_invalid_results() {
    let good = snapshot_json(current());
    let mut newer = good.clone();
    newer["schema_version"] = json!(2);
    let mut policy = good.clone();
    policy["pace_policy_version"] = json!(2);
    for bad in [newer, policy] {
        let (result, _) = exchange(json!({"version": 1, "result": bad})).await;
        assert_eq!(result.err(), Some(Error::UnsupportedVersion));
    }
    let mut state = good.clone();
    state["accounts"][0]["windows"][0]["pace_state"] = json!("surging");
    let mut unknown_window = good.clone();
    unknown_window["accounts"][0]["bindings"][0]["binding_window"]["window"] = json!("nope");
    let mut unscored = good.clone();
    unscored["accounts"][0]["bindings"][0]["effective_score"] = Value::Null;
    let mut blocked_score = good.clone();
    blocked_score["accounts"][1]["bindings"][0]["effective_score"] = json!(1.0);
    let mut duplicate = good.clone();
    duplicate["accounts"][4]["account"] = json!("acct-codex");
    let mut stale_clock = good.clone();
    stale_clock["reevaluate_at"] = json!(AT - 1.0);
    let mut epoch = good.clone();
    epoch["source_epoch"] = json!("short");
    let mut missing_null = good.clone();
    missing_null["accounts"][0]["bindings"][0]
        .as_object_mut()
        .unwrap()
        .remove("reserve");
    for bad in [
        state,
        unknown_window,
        unscored,
        blocked_score,
        duplicate,
        stale_clock,
        epoch,
        missing_null,
    ] {
        let (result, _) = exchange(json!({"version": 1, "result": bad})).await;
        assert_eq!(result.err(), Some(Error::InvalidResponse));
    }
    let (extra, _) = exchange(json!({"version": 1, "result": good, "extra": true})).await;
    assert_eq!(extra.err(), Some(Error::InvalidResponse));
    let (other, _) = exchange(json!({"version": 1, "error": "busy"})).await;
    assert_eq!(other.err(), Some(Error::Service(ServiceError::Other)));
}

/// `fetch_pace` separates a missing endpoint, an older Quota, a newer version and an outage.
#[tokio::test]
async fn fetch_pace_maps_every_failure_to_an_explicit_state() {
    let endpoint = |path: PathBuf| agent_run_core::config::QuotaEndpoint {
        socket: path,
        expected_service_uid: None,
    };
    assert!(matches!(
        pace_adapter::fetch_pace(None).await,
        PaceRead::NotConfigured
    ));
    let (_dir, path, _server) = fake(frame(&json!({"version": 1, "error": "unsupported_method"})));
    assert!(matches!(
        pace_adapter::fetch_pace(Some(&endpoint(path))).await,
        PaceRead::Unsupported
    ));
    let mut newer = snapshot_json(current());
    newer["pace_policy_version"] = json!(2);
    let (_dir, path, _server) = fake(frame(&json!({"version": 1, "result": newer})));
    assert!(matches!(
        pace_adapter::fetch_pace(Some(&endpoint(path))).await,
        PaceRead::IncompatibleVersion
    ));
    let (_dir, path, _server) = fake(frame(
        &json!({"version": 1, "result": snapshot_json(current())}),
    ));
    assert!(matches!(
        pace_adapter::fetch_pace(Some(&endpoint(path))).await,
        PaceRead::Available(_)
    ));
    let dir = tempfile::tempdir().unwrap();
    assert!(matches!(
        pace_adapter::fetch_pace(Some(&endpoint(dir.path().join("none.sock")))).await,
        PaceRead::Unavailable
    ));
}

// --- Rendered guide ---

/// The current situation: Claude and GLM burn, Codex steady, Go conserve, exact rows per tier.
#[test]
fn guide_renders_the_exact_use_now_row_per_tier() {
    let home = home();
    let lines = current_lines(home.path());
    let expected = [
        "S · use now claude / claude-opus-5-5 / max — burn 7d 13% left, reset in 8h, 3 pp above owner reserve (10%)",
        "S · next codex / gpt-6.2-astra / xhigh — steady 7d 95% left, reset in 6d 12h",
        "S · skip claude / claude-fable-5-2 / high — last resort for review, diagnosis or design without code changes; another S row fits",
        "A · use now claude / claude-opus-5-5 / xhigh — burn 7d 13% left, reset in 8h, 3 pp above owner reserve (10%)",
        "A · next codex / gpt-6.2-sol / xhigh — steady 7d 95% left, reset in 6d 12h",
        "A · next codex / gpt-6.2-astra / medium — steady 7d 95% left, reset in 6d 12h, same score, tier order",
        "A · skip claude / claude-fable-5-2 / medium — last resort for review, diagnosis or design without code changes; another A row fits",
        "B · use now claude / claude-opus-5-5 / high — burn 7d 13% left, reset in 8h, 3 pp above owner reserve (10%)",
        "B · next codex / gpt-6.2-sol / medium — steady 7d 95% left, reset in 6d 12h",
        "C · use now codex / gpt-6.2-sol / low — steady 7d 95% left, reset in 6d 12h",
        "D · use now glm / glm-5.3 / max — burn 7d 74% left, reset in 2d",
        "D · next opencode-go / deepseek-v4.1-flash / max — conserve monthly 3% left, reset in 21d, behind even pace",
        "D · next opencode-go / hy4 / default — conserve monthly 3% left, reset in 21d, behind even pace, same score, tier order",
        "E · use now opencode-go / deepseek-v4.1-flash / high — conserve monthly 3% left, reset in 21d, behind even pace",
    ];
    assert_eq!(lines, expected, "{}", lines.join("\n"));
}

/// Ordinary guide content survives and a configuration with no tier rows renders exactly as before.
#[test]
fn guide_keeps_the_provider_listing_and_omits_tiers_without_rows() {
    let home = home();
    let text = guide(home.path(), &ModelsQuery::default(), &parse(current()));
    assert!(
        text.contains("provider claude (harness claude-code)"),
        "{text}"
    );
    assert!(text.contains("  - claude-fable-5-2"), "{text}");
    // Rewrite the recommendations to prose: no row, no section, no notice, even in an outage.
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    let prose: String = config
        .lines()
        .map(|line| {
            if line.starts_with("recommendations = ") {
                "recommendations = [\"plain advice\"]".to_owned()
            } else {
                line.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(home.path().join("config.toml"), prose).unwrap();
    let down = guide(home.path(), &ModelsQuery::default(), &PaceRead::Unavailable);
    assert!(
        !down.contains("pace unavailable") && !down.contains("Tier rows"),
        "{down}"
    );
    assert!(tier_lines(&down).is_empty());
    assert!(
        down.contains("provider claude (harness claude-code)"),
        "{down}"
    );
}

// --- Outage and old Quota ---

/// Without usable pace there is one notice, no row and no "use now" claim.
#[test]
fn outage_and_old_quota_make_no_use_now_claim() {
    let home = home();
    for (pace, reason) in [
        (PaceRead::Unavailable, "Quota could not be read"),
        (
            PaceRead::Unsupported,
            "the Quota service predates pace reads",
        ),
        (PaceRead::NotConfigured, "no Quota endpoint is configured"),
        (
            PaceRead::IncompatibleVersion,
            "the Quota pace version is not supported",
        ),
    ] {
        let text = guide(home.path(), &ModelsQuery::default(), &pace);
        assert!(
            text.contains(&format!(
                "Quota pace unavailable ({reason}): no \"use now\" row"
            )),
            "{text}"
        );
        assert!(!text.contains("use now claude"), "{text}");
        assert!(tier_lines(&text).is_empty(), "{text}");
        assert!(text.contains("provider codex (harness codex)"), "{text}");
    }
}

/// The unavailable notice appears only when a visible row could have used pace.
#[test]
fn the_notice_needs_a_visible_tier_row() {
    let home = home();
    let query = ModelsQuery {
        provider: Some("opencode-go".into()),
        model: Some("hy4".into()),
        profile: None,
    };
    let text = guide(home.path(), &query, &PaceRead::Unavailable);
    assert!(text.contains("Quota pace unavailable"), "{text}");
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    fs::write(
        home.path().join("config.toml"),
        config.replace(
            "[[providers.glm.bindings]]",
            "[[providers.glm.models]]\nid = \"glm-plain\"\nrecommendations = [\"plain advice\"]\n[[providers.glm.bindings]]",
        ),
    )
    .unwrap();
    let plain = ModelsQuery {
        model: Some("glm-plain".into()),
        ..ModelsQuery::default()
    };
    let text = guide(home.path(), &plain, &PaceRead::Unavailable);
    assert!(!text.contains("Quota pace unavailable"), "{text}");
    let lines = tier_lines(&guide(home.path(), &plain, &parse(current())));
    assert!(lines.is_empty(), "{lines:?}");
}

// --- Owner reserve ---

/// The guide withholds a Claude recommendation at or below 10% and can recommend above it.
#[test]
fn claude_rows_respect_the_ten_percent_owner_reserve() {
    let home = home();
    let mut at_ten = current();
    at_ten[0] = claude("acct-claude-a", 10.0, 8.0, "burn", Some(2.648));
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &parse(at_ten)));
    assert_eq!(
        use_now(&lines, 'S').as_deref(),
        Some("codex / gpt-6.2-astra / xhigh"),
        "{lines:?}"
    );
    assert!(lines.contains(&"S · blocked claude / claude-opus-5-5 / max — blocked: owner reserve (10% left; recommendation needs more than 10%)".to_owned()), "{lines:?}");
    // Neither ordered Claude account qualifies for a recommendation at 5% or 10%.
    let mut both = current();
    both[0] = claude("acct-claude-a", 10.0, 8.0, "burn", None);
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &parse(both)));
    assert!(use_now(&lines, 'A').is_some_and(|row| row.starts_with("codex")));
    // Just above the reserve a burning row recommends with one decimal of headroom.
    let mut above = current();
    above[0] = claude("acct-claude-a", 10.5, 8.0, "burn", Some(2.5));
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &parse(above)));
    assert!(
        lines[0].starts_with("S · use now claude / claude-opus-5-5 / max — burn 7d 10.5% left"),
        "{lines:?}"
    );
    assert!(
        lines[0].ends_with("0.5 pp above owner reserve (10%)"),
        "{lines:?}"
    );
}

/// A Claude binding without a verified reserve is blocked, never an unverified fallback.
#[test]
fn unverified_reserve_blocks_instead_of_falling_back() {
    let home = home();
    let mut accounts = current();
    accounts[0] = account(
        "acct-claude-a",
        vec![window(
            "claude-weekly",
            "seven_day",
            "7d",
            50.0,
            8.0,
            "unknown",
        )],
        all_models(
            "claude",
            &CLAUDE,
            "claude-weekly",
            "seven_day",
            "unknown",
            "blocked",
            "owner_reserve_unverified",
            None,
            Some(unverified_reserve()),
        ),
    );
    let lines = tier_lines(&guide(
        home.path(),
        &ModelsQuery::default(),
        &parse(accounts),
    ));
    assert!(lines.contains(&"S · blocked claude / claude-opus-5-5 / max — blocked: owner reserve unverified; no fresh shared weekly counter".to_owned()), "{lines:?}");
    assert_eq!(
        use_now(&lines, 'S').as_deref(),
        Some("codex / gpt-6.2-astra / xhigh")
    );
    // A native Claude account Quota does not know at all is blocked the same way.
    let missing: Vec<Value> = current()
        .into_iter()
        .filter(|a| a["account"] != "acct-claude-a" && a["account"] != "acct-claude-b")
        .collect();
    let lines = tier_lines(&guide(
        home.path(),
        &ModelsQuery::default(),
        &parse(missing),
    ));
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("S · blocked claude / claude-opus-5-5 / max")),
        "{lines:?}"
    );
    // While an unknown non-Claude account is an explicit unverified fallback.
    let no_glm: Vec<Value> = current()
        .into_iter()
        .filter(|a| a["account"] != "acct-glm")
        .collect();
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &parse(no_glm)));
    assert!(lines.contains(&"D · fallback glm / glm-5.3 / max — unverified: no Quota pace evidence for this account".to_owned()), "{lines:?}");
    assert_eq!(
        use_now(&lines, 'D').as_deref(),
        Some("opencode-go / deepseek-v4.1-flash / max")
    );
}

// --- Fable last-resort rule ---

/// Fable never leapfrogs a fitting ordinary row, even with a far better score, and it
/// is the only "use now" row, marked no-code, when no other row of the tier fits.
#[test]
fn fable_is_a_same_tier_last_resort_for_no_code_work() {
    let home = home();
    let lines = current_lines(home.path());
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("A · skip claude / claude-fable-5-2 / medium"))
    );
    // Codex exhausted and Claude at its reserve: S and A have no ordinary row left.
    let mut accounts = current();
    accounts[0] = claude("acct-claude-a", 10.0, 8.0, "burn", None);
    accounts[2] = account(
        "acct-codex",
        vec![window(
            "codex-weekly",
            "seven_day",
            "7d",
            0.0,
            100.0,
            "exhausted",
        )],
        all_models(
            "codex",
            &["gpt-6.2-sol", "gpt-6.2-astra"],
            "codex-weekly",
            "seven_day",
            "exhausted",
            "blocked",
            "no_remaining",
            None,
            None,
        ),
    );
    // Fable's own pool is healthy: another subscription account carries only Fable.
    accounts[1] = account(
        "acct-claude-b",
        vec![window(
            "claude-weekly",
            "seven_day",
            "7d",
            40.0,
            8.0,
            "steady",
        )],
        vec![binding(
            "claude",
            "claude-fable-5-2",
            "claude-weekly",
            "seven_day",
            "steady",
            "eligible",
            "on_pace",
            Some(1.0),
            Some(reserve(40.0)),
        )],
    );
    let lines = tier_lines(&guide(
        home.path(),
        &ModelsQuery::default(),
        &parse(accounts),
    ));
    assert!(
        lines.iter().any(|l| l.starts_with(
            "S · use now (no-code only) claude / claude-fable-5-2 / high — steady 7d 40% left"
        )),
        "{lines:#?}"
    );
    assert!(
        lines.iter().any(|l| l.starts_with("A · use now (no-code only) claude / claude-fable-5-2 / medium")),
        "{lines:#?}"
    );
    // The two exhausted rows stay visible as blocked, none of them "use now" for code.
    assert!(
        lines.iter().any(|l| l.starts_with(
            "A · blocked codex / gpt-6.2-sol / xhigh — blocked: no quota remaining, reset in"
        )),
        "{lines:#?}"
    );
    assert_eq!(
        use_now(&lines, 'A').unwrap(),
        "claude / claude-fable-5-2 / medium"
    );
}

/// A provider filter that hides the ordinary rows still evaluates Fable against the whole tier.
#[test]
fn fable_is_judged_against_the_whole_tier_before_display_filters() {
    let home = home();
    let query = ModelsQuery {
        provider: Some("claude".into()),
        ..ModelsQuery::default()
    };
    let lines = tier_lines(&guide(home.path(), &query, &parse(current())));
    // Opus is hidden by nothing (claude shown); Fable is skip because Opus/Codex fit.
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("A · skip claude / claude-fable-5-2 / medium")),
        "{lines:?}"
    );
    let query = ModelsQuery {
        model: Some("claude-fable-5-2".into()),
        ..ModelsQuery::default()
    };
    let lines = tier_lines(&guide(home.path(), &query, &parse(current())));
    assert!(
        lines
            .iter()
            .all(|l| !l.contains("use now") || l.contains("(no-code only)")),
        "{lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("A · skip claude / claude-fable-5-2 / medium")),
        "{lines:?}"
    );
    // The use-now row lives elsewhere: the filtered view says so.
    assert!(lines.contains(&"A · filtered: the first usable row is claude / claude-opus-5-5 / xhigh, hidden by your filter.".to_owned()), "{lines:?}");
}

// --- Filters, tier membership, effort, ties ---

/// A profile filter keeps only rows of models the role may use; an unknown profile is a
/// validation error.
#[test]
fn profile_filter_limits_rows_to_admitted_models() {
    let home = home();
    fs::write(
        home.path().join("profiles/net.md"),
        "+++\nrevision = \"n1\"\nwrite = false\nnetwork = true\nallow_external_read_roots = false\nskills = []\nmcp = []\nrequired_constraints = []\n+++\nRole.\n",
    )
    .unwrap();
    let all = tier_lines(&guide(
        home.path(),
        &ModelsQuery::default(),
        &parse(current()),
    ));
    assert!(
        all.iter()
            .any(|l| l.contains(" codex / gpt-6.2-astra / xhigh")),
        "{all:?}"
    );
    let query = ModelsQuery {
        profile: Some("net".into()),
        ..ModelsQuery::default()
    };
    let lines = tier_lines(&guide(home.path(), &query, &parse(current())));
    // The network role is admitted on Claude Code providers but not by the Codex policy.
    assert!(!lines.iter().any(|l| l.contains(" codex / ")), "{lines:#?}");
    assert!(
        lines.iter().any(|l| l.contains(" glm / glm-5.3")),
        "{lines:#?}"
    );
    assert_eq!(
        use_now(&lines, 'S').as_deref(),
        Some("claude / claude-opus-5-5 / max")
    );
    let unknown = ModelsQuery {
        profile: Some("missing".into()),
        ..ModelsQuery::default()
    };
    let (config, revision) = ProviderConfig::load(home.path()).unwrap();
    let store = agent_run_store::fixture::open(home.path()).unwrap();
    assert!(
        provider_catalog::delegation_guide_with_clock(
            &store,
            home.path(),
            &config,
            &revision,
            &unknown,
            None,
            &parse(current()),
            AT
        )
        .is_err()
    );
}

/// With no canonical role admitting any model, every row is labeled blocked, never "use now".
#[test]
fn a_model_no_profile_admits_is_blocked() {
    let home = home();
    for name in ["code", "review"] {
        fs::remove_file(home.path().join(format!("profiles/{name}.md"))).unwrap();
    }
    let lines = current_lines(home.path());
    assert!(!lines.is_empty());
    assert!(
        lines.iter().filter(|l| !l.contains(" skip ")).all(
            |l| l.contains(" blocked ") && l.contains("no canonical profile admits this model")
        ),
        "{lines:#?}"
    );
}

/// Rows come only from the strict grammar: prose, foreign model cells and the beyond-S exception are no rows.
#[test]
fn tier_membership_comes_only_from_the_strict_row_grammar() {
    let home = home();
    let lines = current_lines(home.path());
    assert!(
        !lines.iter().any(|l| l.contains("claude-fable-5-2 / max")),
        "{lines:?}"
    );
    // Prose that merely mentions a tier adds nothing.
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    let edited = config.replace(
        "[[providers.glm.models]]",
        "[[providers.glm.models]]\nid = \"glm-prose\"\nrecommendations = [\"Tier A, row 1: use for everything\", \"| `glm-5.3` | `max` | Tier A, row 9: foreign model cell |\"]\n[[providers.glm.models]]",
    );
    fs::write(home.path().join("config.toml"), edited).unwrap();
    let lines = current_lines(home.path());
    assert!(!lines.iter().any(|l| l.contains("glm-prose")), "{lines:?}");
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("A · ")).count(),
        4,
        "{lines:?}"
    );
}

/// An effort the model does not allow makes the row blocked, never "use now".
#[test]
fn unsupported_effort_blocks_the_row() {
    let home = home();
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    fs::write(
        home.path().join("config.toml"),
        config.replace(
            "allowed_params = { effort = [\"low\", \"high\", \"max\"] }\nrecommendations = [\"| `glm-5.3` | `max`",
            "allowed_params = { effort = [\"low\", \"high\"] }\nrecommendations = [\"| `glm-5.3` | `max`",
        ),
    )
    .unwrap();
    let lines = current_lines(home.path());
    assert!(
        lines.contains(
            &"D · blocked glm / glm-5.3 / max — blocked: effort is not allowed for this model"
                .to_owned()
        ),
        "{lines:#?}"
    );
    assert_eq!(
        use_now(&lines, 'D').as_deref(),
        Some("opencode-go / deepseek-v4.1-flash / max")
    );
}

/// An inconsistent table (a repeated row number) makes no claim for that tier only.
#[test]
fn a_duplicate_row_number_withholds_that_tiers_claim() {
    let home = home();
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    fs::write(
        home.path().join("config.toml"),
        config.replace("Tier C, row 1", "Tier A, row 1"),
    )
    .unwrap();
    let lines = current_lines(home.path());
    assert!(lines.iter().any(|l| l.starts_with("A · no \"use now\" row: the configured tier table is inconsistent (row 1 is listed twice)")), "{lines:#?}");
    assert!(!lines.iter().any(|l| l.starts_with("A · use now")));
    assert!(use_now(&lines, 'B').is_some());
}

/// Equal scores keep skill order, scored rows precede unverified ones and blocked rows come last.
#[test]
fn ties_use_skill_order_and_unknowns_follow_scored_rows() {
    let home = home();
    let mut accounts = current();
    // Go's two models: deepseek unknown, hy4 scored: hy4 (row 5) leads deepseek (row 1) in D.
    accounts[4] = account(
        "acct-go",
        vec![window(
            "go-monthly",
            "monthly",
            "monthly",
            3.0,
            504.0,
            "conserve",
        )],
        vec![
            binding(
                "opencode-go",
                "deepseek-v4.1-flash",
                "go-monthly",
                "monthly",
                "unknown",
                "unverified",
                "stale_observation",
                None,
                None,
            ),
            binding(
                "opencode-go",
                "hy4",
                "go-monthly",
                "monthly",
                "conserve",
                "eligible",
                "behind_even_pace",
                Some(0.511),
                None,
            ),
        ],
    );
    accounts[3] = account("acct-glm", vec![], vec![]);
    let lines = tier_lines(&guide(
        home.path(),
        &ModelsQuery::default(),
        &parse(accounts),
    ));
    let d: Vec<&String> = lines.iter().filter(|l| l.starts_with("D · ")).collect();
    assert_eq!(d.len(), 3, "{d:#?}");
    assert!(
        d[0].starts_with("D · use now opencode-go / hy4 / default"),
        "{d:#?}"
    );
    assert!(
        d[1].starts_with(
            "D · fallback opencode-go / deepseek-v4.1-flash / max — unverified: stale observation"
        ),
        "{d:#?}"
    );
    assert!(
        d[2].starts_with("D · fallback glm / glm-5.3 / max — unverified: no Quota pace evidence"),
        "{d:#?}"
    );
}

/// Expired or future-dated evidence is never "use now": it becomes an unverified fallback.
#[test]
fn expired_or_future_evidence_is_not_use_now() {
    let home = home();
    let (config, revision) = ProviderConfig::load(home.path()).unwrap();
    let store = agent_run_store::fixture::open(home.path()).unwrap();
    let pace = parse(current());
    let render = |at: f64| {
        provider_catalog::delegation_guide_with_clock(
            &store,
            home.path(),
            &config,
            &revision,
            &ModelsQuery::default(),
            None,
            &pace,
            at,
        )
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
    };
    let after = tier_lines(&render(AT + 600.0));
    assert!(
        after
            .iter()
            .all(|l| !l.contains(" use now ") && !l.contains("use now (")),
        "{after:#?}"
    );
    assert!(
        after
            .iter()
            .any(|l| l.starts_with("D · fallback glm / glm-5.3 / max"))
    );
    // The Claude reserve cannot be rechecked after expiry: blocked, not a fallback.
    assert!(
        after
            .iter()
            .any(|l| l.starts_with("S · blocked claude / claude-opus-5-5 / max")),
        "{after:#?}"
    );
    let before = tier_lines(&render(AT - 5.0));
    assert!(
        before.iter().all(|l| !l.contains("use now ")),
        "{before:#?}"
    );
}

// --- Candidate consistency with Run's selection ---

/// Selects the first candidate account for a provider model through the same adapter the guide uses.
fn first_account(
    root: &Path,
    provider: &str,
    model: &str,
    pin: Option<&str>,
    pace: &PaceRead,
) -> Result<String, agent_run_domain::Error> {
    let (config, _) = ProviderConfig::load(root).unwrap();
    let store = agent_run_store::fixture::open(root).unwrap();
    let catalog = config
        .resolve_catalog(store.list_accounts().unwrap())
        .unwrap();
    let PaceRead::Available(snapshot) = pace else {
        panic!("available pace expected")
    };
    let output = pace_adapter::pace_candidates_at(
        &store,
        &catalog,
        &provider.parse().unwrap(),
        model,
        pin,
        &BTreeSet::new(),
        Some(snapshot),
        AT,
    )?;
    Ok(output.candidates.candidates[0].account.as_str().to_owned())
}

/// Ordered fallbacks keep their sequence: the first account leads unless it cannot start.
#[test]
fn ordered_fallbacks_follow_sequence_and_skip_blocked_accounts() {
    let home = home();
    // A (13%, score 2.648) leads B (60%, steady 1.0) by sequence, not by score.
    let mut accounts = current();
    accounts[1] = claude("acct-claude-b", 60.0, 100.0, "steady", Some(1.0));
    let pace = parse(accounts.clone());
    assert_eq!(
        first_account(home.path(), "claude", "claude-opus-5-5", None, &pace).unwrap(),
        "acct-claude-a"
    );
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &pace));
    assert!(lines[0].contains("13% left"), "{lines:?}");
    // A at its reserve: the guide and the selection both move to B.
    accounts[0] = claude("acct-claude-a", 9.0, 8.0, "burn", None);
    let pace = parse(accounts);
    assert_eq!(
        first_account(home.path(), "claude", "claude-opus-5-5", None, &pace).unwrap(),
        "acct-claude-b"
    );
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &pace));
    assert!(
        opus_s(&lines).starts_with("S · next claude / claude-opus-5-5 / max — steady 7d 60% left, reset in 4d 4h, 50 pp above owner reserve (10%), same score, tier order"),
        "{lines:?}"
    );
}

/// A cooldown on the leading binding moves both the guide row and the selection to the next account.
#[test]
fn a_binding_cooldown_removes_the_leading_account_from_row_and_selection() {
    let home = home();
    let mut accounts = current();
    accounts[1] = claude("acct-claude-b", 60.0, 100.0, "steady", Some(1.0));
    let pace = parse(accounts);
    let store = agent_run_store::fixture::open(home.path()).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO binding_cooldowns(provider_id,account_id,reason,observed_at,blocked_until,attempt_id) VALUES('claude','acct-claude-a','billing_unavailable',?1,?2,'synthetic')",
            rusqlite::params![AT - 10.0, AT + 500.0],
        )
        .unwrap();
    drop(store);
    assert_eq!(
        first_account(home.path(), "claude", "claude-opus-5-5", None, &pace).unwrap(),
        "acct-claude-b"
    );
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &pace));
    assert!(opus_s(&lines).contains("steady 7d 60% left"), "{lines:?}");
    // A cooldown on every binding is a labeled block with its remaining time, not silence.
    let store = agent_run_store::fixture::open(home.path()).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO binding_cooldowns(provider_id,account_id,reason,observed_at,blocked_until,attempt_id) VALUES('claude','acct-claude-b','billing_unavailable',?1,?2,'synthetic2')",
            rusqlite::params![AT - 10.0, AT + 500.0],
        )
        .unwrap();
    drop(store);
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &pace));
    assert!(lines.iter().any(|l| l.starts_with("S · blocked claude / claude-opus-5-5 / max — blocked: binding cooldown (billing unavailable), retry in 8m")), "{lines:#?}");
}

/// A pin selects exactly its account when startable and reports reserve or cooldown otherwise.
#[test]
fn pins_use_the_same_eligibility_as_the_guide() {
    let home = home();
    let mut accounts = current();
    accounts[1] = claude("acct-claude-b", 60.0, 100.0, "steady", Some(1.0));
    let pace = parse(accounts.clone());
    // Pinned to the lower-sequence account B: it is the only candidate.
    assert_eq!(
        first_account(
            home.path(),
            "claude",
            "claude-opus-5-5",
            Some("second"),
            &pace
        )
        .unwrap(),
        "acct-claude-b"
    );
    // A pinned account at its reserve is refused as exhausted, exactly as the guide labels it.
    accounts[0] = claude("acct-claude-a", 9.0, 8.0, "burn", None);
    let pace = parse(accounts);
    let refused = first_account(
        home.path(),
        "claude",
        "claude-opus-5-5",
        Some("first"),
        &pace,
    );
    assert!(matches!(
        refused,
        Err(agent_run_domain::Error::QuotaAdmission(
            QuotaAdmissionError::QuotaExhausted { .. }
        ))
    ));
}

/// Weighted providers rank aliases of one pool once and apply Run's binding weight to the pace score.
#[test]
fn weighted_ranking_uses_the_pace_score_times_the_run_weight() {
    let home = home();
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    // A second codex account with a lower pace score but a 3x Run weight leads.
    let mut store = agent_run_store::fixture::open(home.path()).unwrap();
    store
        .register_account(&AccountRecord {
            account_id: "acct-codex-two".parse().unwrap(),
            auth_family: "openai".parse().unwrap(),
            secret_ref: "named:codex:synthetic-two".parse().unwrap(),
            status: AccountStatus::Enabled,
        })
        .unwrap();
    drop(store);
    fs::write(
        home.path().join("config.toml"),
        config.replace(
            "[[providers.codex.bindings]]\nlabel = \"native\"\naccount = \"acct-codex\"",
            "[[providers.codex.bindings]]\nlabel = \"native\"\naccount = \"acct-codex\"\n[[providers.codex.bindings]]\nlabel = \"extra\"\naccount = \"acct-codex-two\"\npriority_multiplier = 3.0",
        ),
    )
    .unwrap();
    let mut accounts = current();
    let mut second = codex();
    second["account"] = json!("acct-codex-two");
    // acct-codex stays steady 1.0; the new account is on conserve with score 0.6, x3 = 1.8 leads.
    for binding in second["bindings"].as_array_mut().unwrap() {
        binding["pace_state"] = json!("conserve");
        binding["base_score"] = json!(0.6);
        binding["effective_score"] = json!(0.6);
        binding["reason_code"] = json!("behind_even_pace");
    }
    second["windows"][0]["pace_state"] = json!("conserve");
    accounts.push(second);
    let pace = parse(accounts);
    assert_eq!(
        first_account(home.path(), "codex", "gpt-6.2-sol", None, &pace).unwrap(),
        "acct-codex-two"
    );
    let lines = tier_lines(&guide(home.path(), &ModelsQuery::default(), &pace));
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("C · use now codex / gpt-6.2-sol / low — conserve 7d 95% left")),
        "{lines:#?}"
    );
}

// --- Aliases ---

/// Two providers sharing one account resolve to that account's exact per-provider binding.
#[test]
fn aliases_of_one_account_use_their_own_exact_binding() {
    let home = home();
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    // glm and a second provider alias share acct-glm; only the glm binding carries pace.
    let alias = r#"
[providers.glm-alias]
harness = "claude-code"
connection = { kind = "custom", endpoint = "https://api.example.com/api", protocol = "messages" }
auth_family = "anthropic"
limits_source = "none"
[[providers.glm-alias.models]]
id = "glm-5.3"
native_model = "glm-5.3"
allowed_params = { effort = ["low", "high", "max"] }
recommendations = ["| `glm-5.3` | `high` | Tier D, row 4: simple development. |"]
[[providers.glm-alias.bindings]]
label = "shared"
account = "acct-glm"
"#;
    fs::write(home.path().join("config.toml"), format!("{config}{alias}")).unwrap();
    let lines = current_lines(home.path());
    // The alias provider has no Quota binding of its own: unverified fallback, never glm's burn.
    assert!(
        lines.iter().any(|l| l.starts_with(
            "D · fallback glm-alias / glm-5.3 / high — unverified: no Quota pace evidence"
        )),
        "{lines:#?}"
    );
    assert_eq!(use_now(&lines, 'D').as_deref(), Some("glm / glm-5.3 / max"));
    // Once Quota reports both bindings of the account, both are scored from the same physical window.
    let mut accounts = current();
    let both = {
        let mut glm = glm();
        let mut extra = glm["bindings"][0].clone();
        extra["provider"] = json!("glm-alias");
        glm["bindings"].as_array_mut().unwrap().push(extra);
        glm
    };
    accounts[3] = both;
    let lines = tier_lines(&guide(
        home.path(),
        &ModelsQuery::default(),
        &parse(accounts),
    ));
    assert!(lines.iter().any(|l| l.starts_with("D · next glm-alias / glm-5.3 / high — burn 7d 74% left, reset in 2d, same score, tier order")), "{lines:#?}");
}

// --- Bounds ---

/// Output is bounded: oversized tiers are omitted with filter-based recovery text.
#[test]
fn many_rows_are_bounded_with_recovery_text() {
    let home = home();
    let config = fs::read_to_string(home.path().join("config.toml")).unwrap();
    let mut extra = String::new();
    for index in 0..40 {
        extra.push_str(&format!(
            "[[providers.glm.models]]\nid = \"glm-x{index}\"\nnative_model = \"glm-x{index}\"\nrecommendations = [\"| `glm-x{index}` | default | Tier D, row {} : bulk. |\"]\n",
            100 + index
        ).replace(" :", ":"));
    }
    fs::write(
        home.path().join("config.toml"),
        config.replace(
            "[[providers.glm.bindings]]",
            &format!("{extra}[[providers.glm.bindings]]"),
        ),
    )
    .unwrap();
    let text = guide(home.path(), &ModelsQuery::default(), &parse(current()));
    let d = tier_lines(&text);
    assert!(
        d.iter().any(
            |l| l.contains("more rows omitted; narrow with provider, model or profile filters")
        ),
        "{d:#?}"
    );
    assert!(d.iter().filter(|l| l.starts_with("D · ")).count() <= 13);
    assert!(text.len() < 14 * 1024, "{}", text.len());
}

/// Typed rows of `tier_rows` for `profile` at the snapshot's evaluation time.
fn typed_rows(root: &Path, profile: &str, write: bool, pace: &PaceRead) -> Value {
    let (config, _) = ProviderConfig::load(root).unwrap();
    let store = agent_run_store::fixture::open(root).unwrap();
    provider_catalog::tier_rows_at(&store, root, &config, profile, write, pace, AT).unwrap()
}

/// `tier_rows` is the guide's own evaluation, in guide order, without display limits.
#[test]
fn tier_rows_follow_the_guide_and_leave_out_no_code_rows_for_writers() {
    let home = home();
    let lines = current_lines(home.path());
    let typed = typed_rows(home.path(), "code", false, &parse(current()));
    assert_eq!(typed["pace"]["available"], true);
    let flat: Vec<String> = typed["tiers"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|tier| {
            assert!(tier["conflict"].is_null(), "{tier}");
            tier["rows"].as_array().unwrap().iter().map(|row| {
                format!(
                    "{} {} / {}",
                    tier["tier"].as_str().unwrap(),
                    row["provider"].as_str().unwrap(),
                    row["model"].as_str().unwrap()
                )
            })
        })
        .collect();
    // Every guide line names a row of the typed result, in the same order.
    let mut rest = flat.iter();
    for line in &lines {
        let (tier, row) = line.split_once(' ').unwrap();
        let pair = row.split(" · ").nth(1).unwrap_or(row);
        assert!(
            rest.any(|entry| entry.starts_with(tier) && pair.contains(&entry[2..])),
            "{line} not in {flat:#?}"
        );
    }

    let writers = typed_rows(home.path(), "code", true, &parse(current()));
    let has_fable = |value: &Value| value.to_string().contains("claude-fable-5-2");
    assert!(has_fable(&typed));
    assert!(!has_fable(&writers));

    let unavailable = typed_rows(home.path(), "code", false, &PaceRead::Unsupported);
    assert_eq!(unavailable["pace"]["available"], false);
    assert!(unavailable["pace"]["reason"].is_string());
    assert_eq!(unavailable["tiers"], serde_json::json!([]));
}
