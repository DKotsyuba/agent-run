//! Delegated start (`docs/delegated-start.md`) through the real service, writer
//! and Quota client. Quota data and the supervisor launcher are synthetic.

use crate::common;
use crate::quota_admission_v2::{FakeQuota, ReplyMode, home, pace_response};

use agent_run_core::{
    dispatch,
    service::Service,
    system_launch::{SystemLauncher, SystemRoute},
};
use agent_run_domain::{
    Error, ProviderStartRequest,
    catalog::{HarnessId, ProviderId, QuotaAdmissionError},
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tempfile::TempDir;

/// Records hand-offs without starting an engine.
struct Launcher {
    home: std::path::PathBuf,
    launches: Arc<Mutex<usize>>,
    /// Makes every launch delete the stored choices, so that building the
    /// receipt fails after the admission committed.
    lose_choices: Arc<AtomicBool>,
}

impl SystemLauncher for Launcher {
    fn route(
        &self,
        provider: &ProviderId,
        harness: HarnessId,
    ) -> agent_run_domain::Result<SystemRoute> {
        Ok(SystemRoute {
            provider: provider.clone(),
            harness,
            state_home: self.home.clone(),
            private_home: self.home.clone(),
            operator_socket: self.home.join("operator.sock"),
            writer_socket: self.home.join("writer.sock"),
            worker_socket: self.home.join("worker.sock"),
            fingerprint: "a".repeat(64).parse().unwrap(),
        })
    }

    fn preflight_resume(
        &self,
        _parent: agent_run_domain::domain::AgentId,
        _route: SystemRoute,
        _recover_after_crash: bool,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = agent_run_domain::Result<String>> + Send + 'static>,
    > {
        Box::pin(async { Err(Error::ExecutionChanged) })
    }

    fn preflight_scope(
        &self,
        _route: SystemRoute,
        plan: agent_run_core::launch_scope::AccessPlan,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = agent_run_domain::Result<Vec<String>>> + Send>,
    > {
        Box::pin(async move { plan.warnings() })
    }

    fn launch(
        &self,
        _home: std::path::PathBuf,
        _id: agent_run_domain::domain::AgentId,
        _route: SystemRoute,
        _lane: agent_run_core::broker_writer::BrokerLane,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = agent_run_domain::Result<()>> + Send + 'static>,
    > {
        *self.launches.lock().unwrap() += 1;
        if self.lose_choices.load(Ordering::SeqCst) {
            agent_run_store::fixture::open(&self.home)
                .unwrap()
                .conn
                .execute_batch("DELETE FROM model_choices")
                .unwrap();
        }
        Box::pin(async { Ok(()) })
    }
}

/// Pace bindings of models `m` and `m2`; `edit` changes each binding.
fn pace(at: f64, edit: fn(&mut Value, f64)) -> Value {
    let mut reply = pace_response(at, &[], None, None);
    for account in reply["result"]["accounts"].as_array_mut().unwrap() {
        let bindings = account["bindings"].as_array_mut().unwrap();
        let mut second = bindings[0].clone();
        second["model"] = json!("m2");
        bindings.push(second);
        for binding in bindings {
            edit(binding, at);
        }
    }
    reply
}

/// A home with two rows, a fake Quota with usable pace and a broker.
struct Rig {
    fake: FakeQuota,
    home: TempDir,
    writer: common::writer::Harness,
    service: Service,
    launches: Arc<Mutex<usize>>,
    lose_choices: Arc<AtomicBool>,
    uid: u32,
}

impl Rig {
    fn new() -> Self {
        Self::with(ReplyMode::Known)
    }

    /// `mode` shapes the plain snapshot; pace replies are set separately.
    fn with(mode: ReplyMode) -> Self {
        let fake = FakeQuota::start(mode);
        fake.set_pace(|at| pace(at, |_, _| {}));
        let home = home(Some(&fake.path), 16);
        let config = home.path().join("config.toml");
        let mut text = std::fs::read_to_string(&config).unwrap();
        text.push_str("\n[[providers.codex.models]]\nid='m2'\nnative_model='native-m'\n");
        std::fs::write(config, text).unwrap();
        let writer = common::writer::Harness::start(home.path());
        let launches = Arc::new(Mutex::new(0));
        let lose_choices = Arc::new(AtomicBool::new(false));
        // SAFETY: geteuid is a read-only process identity query.
        let uid = unsafe { libc::geteuid() };
        let service = Service::new(home.path().to_path_buf())
            .with_writer(writer.broker())
            .with_system_launcher(Arc::new(Launcher {
                home: home.path().to_path_buf(),
                launches: launches.clone(),
                lose_choices: lose_choices.clone(),
            }))
            .with_peer_uid(uid);
        Self {
            fake,
            home,
            writer,
            service,
            launches,
            lose_choices,
            uid,
        }
    }

    fn root(&self) -> &Path {
        self.home.path()
    }

    /// Delegated `request` object with the given request id and task.
    fn request(&self, id: &str, task: &str) -> Value {
        json!({"profile":"review", "task":task, "workdir":self.root(), "request_id":id,
            "orchestrator":{"transport":"codex", "external_session_id":"caller"}})
    }

    async fn call(&self, method: &str, params: Value) -> agent_run_domain::Result<Value> {
        dispatch::call(&self.service, method, params).await
    }

    async fn start(&self, id: &str, task: &str, model: &str, tier: &str) -> Value {
        self.call(
            "start_selected",
            selected(self.request(id, task), model, tier),
        )
        .await
        .unwrap()
    }

    fn count(&self, table: &str) -> i64 {
        agent_run_store::fixture::open(self.root())
            .unwrap()
            .conn
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    }

    fn sql(&self, sql: &str) {
        agent_run_store::fixture::open(self.root())
            .unwrap()
            .conn
            .execute_batch(sql)
            .unwrap();
    }

    /// Ends every execution as a clean success finished `age` seconds ago.
    fn finish(&self, age: f64) {
        let at = agent_run_domain::domain::now() - age;
        self.sql(&format!(
            "UPDATE attempts SET ownership_active=0,phase='cleanup_complete';
             UPDATE agents SET status='succeeded',finished_at={at},created_at={at}
             WHERE status NOT IN ('succeeded')"
        ));
    }

    async fn rate(&self, agent: &Value, verdict: &str, fit: Option<&str>) -> Value {
        let mut params = json!({"agent_id":agent, "verdict":verdict});
        if let Some(fit) = fit {
            params["model_fit"] = json!(fit);
        }
        self.call("rate", params).await.unwrap()
    }

    /// The first stored choice of this owner.
    async fn choices(&self) -> Vec<Value> {
        self.call("model_choices_list", json!({})).await.unwrap()["choices"]
            .as_array()
            .unwrap()
            .clone()
    }
}

/// `start_selected` parameters for one row.
fn selected(request: Value, model: &str, tier: &str) -> Value {
    json!({"request":request, "choice":{"provider":"codex","model":model,"effort":null},
        "selection":{"tier":tier, "classifier":"jev", "classifier_model":"jev-1.16.0",
            "policy":"1", "protected":false,
            "probabilities":{"S":0.0,"A":0.1,"B":0.6,"C":0.3,"D":0.0,"E":0.0,"F":0.0}}})
}

/// The receipt carries the stored choice; a replay and `selected_start` return
/// it again without a second admission, even with a different row.
#[tokio::test]
async fn replay_returns_the_original_choice() {
    let rig = Rig::new();
    let lookup = json!({"request": rig.request("r1", "task")});
    assert_eq!(
        rig.call("selected_start", lookup.clone()).await.unwrap(),
        Value::Null
    );
    let first = rig.start("r1", "task", "m", "B").await;
    assert_eq!(first["created"], true);
    assert_eq!(
        first["choice"],
        json!({"provider":"codex","model":"m","effort":null})
    );
    assert_eq!(first["selection"]["tier"], "B");
    let again = rig.start("r1", "task", "m2", "S").await;
    let found = rig.call("selected_start", lookup).await.unwrap();
    for replay in [again, found] {
        assert_eq!(replay["created"], false);
        assert_eq!(replay["agent_id"], first["agent_id"]);
        assert_eq!(replay["choice"], first["choice"]);
        assert_eq!(replay["selection"], first["selection"]);
    }
    assert_eq!(rig.count("agents"), 1);
    assert_eq!(*rig.launches.lock().unwrap(), 1);
}

/// Two concurrent calls with one request id and different rows admit one agent,
/// and both receive it with the winner's choice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_calls_with_different_choices_admit_one_agent() {
    let rig = Rig::new();
    for round in 0..5 {
        let id = format!("race-{round}");
        let [left, right] = ["m", "m2"].map(|model| {
            let service = rig.service.clone();
            let params = selected(rig.request(&id, "task"), model, "B");
            tokio::spawn(async move { dispatch::call(&service, "start_selected", params).await })
        });
        let left = left.await.unwrap().unwrap();
        let right = right.await.unwrap().unwrap();
        assert_eq!(left["agent_id"], right["agent_id"]);
        assert_eq!(left["choice"], right["choice"]);
        assert_ne!(left["created"], right["created"]);
        assert_eq!(rig.count("agents"), round + 1);
        assert_eq!(rig.count("model_choices"), round + 1);
    }
    assert_eq!(*rig.launches.lock().unwrap(), 5);
}

/// A request id means one intent across delegated and plain starts.
#[tokio::test]
async fn request_id_conflicts_between_delegated_and_plain_starts() {
    let rig = Rig::new();
    rig.start("delegated", "task", "m", "B").await;
    let other = selected(rig.request("delegated", "another task"), "m", "B");
    assert!(matches!(
        rig.call("start_selected", other).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        rig.call(
            "selected_start",
            json!({"request": rig.request("delegated", "another task")})
        )
        .await,
        Err(Error::Conflict)
    ));
    // The identical full request through plain start is still a conflict.
    let mut plain = rig.request("delegated", "task");
    plain["provider"] = json!("codex");
    plain["model"] = json!("m");
    assert!(matches!(
        rig.call("start", plain.clone()).await,
        Err(Error::Conflict)
    ));
    plain["request_id"] = json!("plain");
    let started = rig.call("start", plain).await.unwrap();
    assert!(started.get("choice").is_none() && started.get("selection").is_none());
    assert!(matches!(
        rig.call(
            "start_selected",
            selected(rig.request("plain", "task"), "m", "B")
        )
        .await,
        Err(Error::Conflict)
    ));
    assert_eq!(rig.count("agents"), 2);
    assert_eq!(rig.count("model_choices"), 1);
}

/// A plain start cannot reuse a delegated key from another session or without
/// one, also after the delegated agent left history.
#[tokio::test]
async fn delegated_keys_are_closed_to_plain_starts_of_the_owner() {
    let rig = Rig::new();
    rig.start("key", "task", "m", "B").await;
    let mut other = rig.request("key", "task");
    other["provider"] = json!("codex");
    other["model"] = json!("m");
    other["orchestrator"]["external_session_id"] = json!("another");
    let mut unbound = other.clone();
    unbound.as_object_mut().unwrap().remove("orchestrator");
    for phase in ["in history", "expired from history"] {
        for plain in [&other, &unbound] {
            let result = rig.call("start", plain.clone()).await;
            assert!(
                matches!(result, Err(Error::Conflict)),
                "{phase}: {result:?}"
            );
        }
        rig.finish(15.0 * 86_400.0);
        agent_run_store::fixture::open(rig.root())
            .unwrap()
            .prune_history(agent_run_domain::domain::now())
            .unwrap();
    }
    assert_eq!(rig.count("agents"), 0);
    // A plain start that was there first still replays, and the other
    // direction across sessions stays separate.
    let mut plain = other.clone();
    plain["request_id"] = json!("plain-first");
    let first = rig.call("start", plain.clone()).await.unwrap();
    rig.start("plain-first", "task", "m", "B").await;
    let again = rig.call("start", plain).await.unwrap();
    assert_eq!(again["created"], false);
    assert_eq!(again["agent_id"], first["agent_id"]);
}

/// A failure after the commit is never a code that proves nothing was
/// admitted, and the supervisor was launched.
#[tokio::test]
async fn a_failure_after_the_commit_is_not_a_refusal() {
    let rig = Rig::new();
    rig.lose_choices.store(true, Ordering::SeqCst);
    let error = rig
        .call(
            "start_selected",
            selected(rig.request("lost", "task"), "m", "B"),
        )
        .await
        .unwrap_err();
    assert_eq!(error.public().kind, "RuntimeError", "{error:?}");
    assert_eq!(rig.count("agents"), 1);
    assert_eq!(*rig.launches.lock().unwrap(), 1);
}

/// When the view cannot be read right after the commit, the agent is still
/// handed to its supervisor, once, and the answer is not a refusal.
#[tokio::test]
async fn an_unreadable_view_after_the_commit_still_launches_once() {
    let rig = Rig::new();
    // Only the view reads event payloads of this kind; the launch does not.
    rig.sql(
        "CREATE TRIGGER unreadable_view AFTER INSERT ON model_choices BEGIN
           INSERT INTO events(agent_id,at,kind,data_json)
           VALUES(NEW.agent_id,0,'process_cleanup','{broken');
         END",
    );
    let call = selected(rig.request("view", "task"), "m", "B");
    let error = rig.call("start_selected", call.clone()).await.unwrap_err();
    assert_eq!(error.public().kind, "RuntimeError", "{error:?}");
    assert_eq!(*rig.launches.lock().unwrap(), 1);
    rig.sql("DELETE FROM events WHERE kind='process_cleanup'");
    let replayed = rig.call("start_selected", call).await.unwrap();
    assert_eq!(replayed["created"], false);
    assert_eq!(*rig.launches.lock().unwrap(), 1);
}

/// An account that pace verifiably blocks is never a candidate, also when the
/// plain snapshot cannot say so.
#[tokio::test]
async fn pace_blocked_accounts_are_never_delegated_candidates() {
    /// Blocks `blocked` accounts and leaves `unknown` ones unverified.
    fn set(rig: &Rig, blocked: &'static [&'static str], unknown: &'static [&'static str]) {
        rig.fake.set_pace(move |at| {
            let mut reply = pace(at, |_, _| {});
            for account in reply["result"]["accounts"].as_array_mut().unwrap() {
                let id = account["account"].as_str().unwrap().to_owned();
                let (eligibility, reason) = if blocked.contains(&id.as_str()) {
                    ("blocked", "exhausted")
                } else if unknown.contains(&id.as_str()) {
                    ("unverified", "stale_observation")
                } else {
                    continue;
                };
                for binding in account["bindings"].as_array_mut().unwrap() {
                    binding["eligibility"] = json!(eligibility);
                    binding["reason_code"] = json!(reason);
                    binding["base_score"] = Value::Null;
                    binding["effective_score"] = Value::Null;
                }
            }
            reply
        });
    }
    let rig = Rig::with(ReplyMode::Malformed);
    let attempt = async |id: &str| {
        rig.call(
            "start_selected",
            selected(rig.request(id, "task"), "m", "B"),
        )
        .await
    };
    let account_of = |agent: &Value| -> String {
        agent_run_store::fixture::open(rig.root())
            .unwrap()
            .conn
            .query_row(
                "SELECT selected_account_id FROM attempts WHERE agent_id=?",
                [agent.as_str().unwrap()],
                |row| row.get(0),
            )
            .unwrap()
    };
    for (blocked, usable) in [
        (&["acct-a"] as &[_], "acct-b"),
        (&["acct-b"] as &[_], "acct-a"),
    ] {
        set(&rig, blocked, &[]);
        let started = attempt(usable).await.unwrap();
        assert_eq!(account_of(&started["agent_id"]), usable);
    }
    set(&rig, &["acct-a", "acct-b"], &[]);
    let result = attempt("both").await;
    assert!(
        matches!(
            result,
            Err(Error::QuotaAdmission(
                QuotaAdmissionError::QuotaExhausted { .. }
            ))
        ),
        "{result:?}"
    );
    set(&rig, &["acct-a"], &["acct-b"]);
    let result = attempt("mixed").await;
    assert!(
        matches!(
            result,
            Err(Error::QuotaAdmission(
                QuotaAdmissionError::QuotaUnavailable { .. }
            ))
        ),
        "{result:?}"
    );
    assert_eq!(rig.count("agents"), 2);
}

/// Builds a Quota pace reply for the given evaluation time.
type PaceReply = fn(f64) -> Value;

/// Missing, stale and expired pace refuse a delegated start and admit nothing,
/// while plain `start` in the same state still admits.
#[tokio::test]
async fn unusable_pace_refuses_only_the_delegated_start() {
    let rig = Rig::new();
    let states: [(&str, PaceReply); 3] = [
        ("missing", |at| {
            let mut reply = pace(at, |_, _| {});
            for account in reply["result"]["accounts"].as_array_mut().unwrap() {
                account["bindings"] = json!([]);
            }
            reply
        }),
        ("stale", |at| {
            pace(at, |binding, _| {
                binding["eligibility"] = json!("unverified");
                binding["reason_code"] = json!("stale_observation");
                binding["base_score"] = Value::Null;
                binding["effective_score"] = Value::Null;
            })
        }),
        ("expired", |at| {
            pace(at, |binding, at| binding["valid_until"] = json!(at - 1.0))
        }),
    ];
    let mut plain_count = 0;
    let check = async |name: &str| {
        let result = rig
            .call(
                "start_selected",
                selected(rig.request(name, "task"), "m", "B"),
            )
            .await;
        assert!(
            matches!(
                result,
                Err(Error::QuotaAdmission(
                    QuotaAdmissionError::QuotaUnavailable { .. }
                ))
            ),
            "{name}: {result:?}"
        );
        assert_eq!(rig.count("model_choices"), 0, "{name}");
    };
    for (name, reply) in states {
        rig.fake.set_pace(reply);
        check(name).await;
        assert_eq!(rig.count("agents"), plain_count, "{name}");
        let request: ProviderStartRequest = serde_json::from_value(json!({
            "provider":"codex","model":"m","profile":"review","task":"plain",
            "workdir":rig.root(),"request_id":format!("plain-{name}")}))
        .unwrap();
        rig.service.admit_provider(request).await.unwrap();
        plain_count += 1;
        assert_eq!(rig.count("agents"), plain_count, "{name}");
    }
    // An older Quota answers no pace method at all.
    rig.fake.clear_pace();
    check("unsupported").await;
    assert_eq!(rig.count("agents"), plain_count);
}

/// A refusal that proves the row cannot start keeps its own code.
#[tokio::test]
async fn owner_exclusion_keeps_its_code() {
    let rig = Rig::new();
    rig.fake
        .set_pace(|at| pace_response(at, &["acct-a", "acct-b"], None, None));
    let result = rig
        .call(
            "start_selected",
            selected(rig.request("x", "task"), "m", "B"),
        )
        .await;
    assert!(
        matches!(
            result,
            Err(Error::QuotaAdmission(
                QuotaAdmissionError::OwnerExcluded { .. }
            ))
        ),
        "{result:?}"
    );
}

/// The delegated request rejects chosen fields, unknown fields, a missing
/// orchestrator and an invalid classification.
#[tokio::test]
async fn delegated_arguments_are_strict() {
    let rig = Rig::new();
    let base = || selected(rig.request("v", "task"), "m", "B");
    let mut cases = Vec::new();
    for key in ["provider", "model", "effort", "account", "fast"] {
        let mut case = base();
        case["request"][key] = Value::Null;
        cases.push(case);
    }
    let mut case = base();
    case["request"]["choice"] = json!(1);
    cases.push(case);
    let mut case = base();
    case["request"]
        .as_object_mut()
        .unwrap()
        .remove("orchestrator");
    cases.push(case);
    for (pointer, value) in [
        ("/selection/tier", json!("G")),
        ("/selection/policy", json!("has space")),
        ("/selection/probabilities/S", json!(1.5)),
        ("/selection/probabilities", json!({"S":1.0})),
        (
            "/selection/probabilities",
            json!({"S":0,"A":0,"B":0,"C":0,"D":0,"E":0,"F":1,"G":0}),
        ),
    ] {
        let mut case = base();
        *case.pointer_mut(pointer).unwrap() = value;
        cases.push(case);
    }
    for case in cases {
        let result = rig.call("start_selected", case.clone()).await;
        assert!(
            matches!(result, Err(Error::Validation(_))),
            "{case}: {result:?}"
        );
    }
    assert_eq!(rig.count("agents"), 0);
    // `start` still refuses the new fields.
    let mut plain = rig.request("p", "task");
    plain["provider"] = json!("codex");
    plain["model"] = json!("m");
    plain["selection"] = base()["selection"].clone();
    assert!(serde_json::from_value::<ProviderStartRequest>(plain).is_err());
}

/// The new methods exist on the operator socket only.
#[test]
fn delegated_methods_are_socket_only() {
    let mcp = dispatch::tools();
    for name in [
        "tier_rows",
        "start_selected",
        "selected_start",
        "model_choices_list",
        "selection_examples",
    ] {
        assert!(dispatch::is_tool(name), "{name}");
        assert!(
            !agent_run_domain::tools::is_orchestrator_tool(name),
            "{name}"
        );
        assert!(mcp.iter().all(|tool| tool["name"] != name), "{name}");
        assert!(
            agent_run_domain::tools::worker_registry()
                .iter()
                .all(|tool| tool.name != name),
            "{name}"
        );
    }
}

/// A choice outlives its agent's history, its replay is then expired, and it is
/// removed 90 days after admission.
#[tokio::test]
async fn choice_outlives_history_and_expires_after_ninety_days() {
    let rig = Rig::new();
    let first = rig.start("old", "task", "m", "B").await;
    rig.finish(15.0 * 86_400.0);
    let prune = |at: f64| {
        let mut store = agent_run_store::fixture::open(rig.root()).unwrap();
        for _ in 0..20 {
            store.prune_history(at).unwrap();
        }
    };
    prune(agent_run_domain::domain::now());
    assert_eq!(rig.count("agents"), 0);
    assert_eq!(rig.count("model_choices"), 1);
    for (method, params) in [
        (
            "start_selected",
            selected(rig.request("old", "task"), "m", "B"),
        ),
        (
            "selected_start",
            json!({"request": rig.request("old", "task")}),
        ),
    ] {
        assert!(matches!(
            rig.call(method, params).await,
            Err(Error::RequestExpired)
        ));
    }
    assert_eq!(rig.count("agents"), 0);
    assert_eq!(rig.choices().await[0]["agent_id"], first["agent_id"]);
    prune(agent_run_domain::domain::now() + 89.0 * 86_400.0);
    assert_eq!(rig.count("model_choices"), 1);
    prune(agent_run_domain::domain::now() + 91.0 * 86_400.0);
    assert_eq!(rig.count("model_choices"), 0);
}

/// A failure after the choice insert leaves neither an agent nor a choice.
#[tokio::test]
async fn failed_admission_leaves_neither_agent_nor_choice() {
    let rig = Rig::new();
    // The capacity revision advances after the choice is written, before commit.
    rig.sql(
        "CREATE TRIGGER fail_after_choice BEFORE UPDATE ON quota_capacity_revision
         WHEN EXISTS (SELECT 1 FROM model_choices)
         BEGIN SELECT RAISE(ABORT,'injected'); END",
    );
    assert!(
        rig.call(
            "start_selected",
            selected(rig.request("f", "task"), "m", "B")
        )
        .await
        .is_err()
    );
    assert_eq!(rig.count("agents"), 0);
    assert_eq!(rig.count("model_choices"), 0);
    rig.sql("DROP TRIGGER fail_after_choice");
    rig.start("f", "task", "m", "B").await;
    assert_eq!(rig.count("model_choices"), 1);
}

/// `model_fit` is a change of its own, is kept when omitted, reaches the choice
/// from a resumed execution, and the stored tier wins over the task line.
#[tokio::test]
async fn model_fit_is_rated_and_copied_to_the_choice() {
    let rig = Rig::new();
    let first = rig.start("rate", "Tier: D; row: 1\ntask", "m", "B").await;
    let agent = first["agent_id"].clone();
    rig.finish(10.0);
    assert_eq!(rig.rate(&agent, "accept", None).await["replaced"], false);
    assert_eq!(rig.choices().await[0]["verdict"], "accept");
    assert_eq!(rig.choices().await[0]["model_fit"], Value::Null);
    assert_eq!(
        rig.rate(&agent, "accept", Some("fits")).await["replaced"],
        true
    );
    assert_eq!(rig.rate(&agent, "accept", None).await["replaced"], false);
    assert_eq!(
        rig.rate(&agent, "accept", Some("fits")).await["replaced"],
        false
    );
    assert_eq!(rig.choices().await[0]["model_fit"], "fits");

    // A resumed execution of the same agent.
    let root = agent.as_str().unwrap();
    let child = "ag-20260101-000000-00000000aa";
    rig.sql(&format!(
        "CREATE TEMP TABLE child AS SELECT * FROM agents WHERE id='{root}';
         UPDATE child SET id='{child}',sequence=2,parent_agent_id='{root}',request_id=NULL,task='more';
         INSERT INTO agents SELECT * FROM child; DROP TABLE child"
    ));
    rig.rate(&agent, "reject", Some("too_weak")).await;
    let choice = &rig.choices().await[0];
    assert_eq!(
        (&choice["verdict"], &choice["model_fit"]),
        (&json!("reject"), &json!("too_weak"))
    );
    rig.rate(&agent, "accept", None).await;
    assert_eq!(rig.choices().await[0]["model_fit"], "too_weak");
    // Re-rating the older execution does not bring its own stored fit back.
    rig.call(
        "rate",
        json!({"agent_id":agent, "verdict":"reject", "sequence":1}),
    )
    .await
    .unwrap();
    let choice = &rig.choices().await[0];
    assert_eq!(
        (&choice["verdict"], &choice["model_fit"]),
        (&json!("reject"), &json!("too_weak"))
    );

    let store = agent_run_store::fixture::open(rig.root()).unwrap();
    for id in [root, child] {
        let projected = agent_run_store::task_records::project(
            &store.conn,
            &id.parse().unwrap(),
            "agent-run/test",
        )
        .unwrap()
        .unwrap();
        assert_eq!(projected.record["tier"], "B", "{id}");
    }
}

/// Examples are accepted explicit `Tier:` starts and delegated starts rated
/// `fits`, of this owner only, newest first and without `Tier:` lines.
#[tokio::test]
async fn selection_examples_are_labelled_and_owner_scoped() {
    let rig = Rig::new();
    let explicit = async |id: &str, task: &str| {
        let mut request = rig.request(id, task);
        request["provider"] = json!("codex");
        request["model"] = json!("m");
        rig.call("start", request).await.unwrap()["agent_id"].clone()
    };
    let accepted = explicit("e1", "Tier: C; row: 2\nexplicit accepted").await;
    let rejected = explicit("e2", "Tier: C; row: 2\nexplicit rejected").await;
    let _unrated = explicit("e3", "Tier: C; row: 2\nexplicit unrated").await;
    let untiered = explicit("e4", "no tier line").await;
    let fits = rig
        .start("d1", "Tier: A; x\ndelegated fits", "m", "B")
        .await;
    let weak = rig.start("d2", "delegated weak", "m", "B").await;
    let _unrated = rig.start("d3", "delegated unrated", "m", "B").await;
    rig.finish(10.0);
    rig.rate(&accepted, "accept", None).await;
    rig.rate(&rejected, "reject", None).await;
    rig.rate(&untiered, "accept", None).await;
    rig.rate(&fits["agent_id"], "accept", Some("fits")).await;
    rig.rate(&weak["agent_id"], "accept", Some("too_weak"))
        .await;

    let examples = rig
        .call("selection_examples", json!({"limit":200}))
        .await
        .unwrap();
    assert_eq!(
        examples["examples"],
        json!([
            {"agent_id":fits["agent_id"], "tier":"B", "text":"delegated fits"},
            {"agent_id":accepted, "tier":"C", "text":"explicit accepted"},
        ])
    );
    let one = rig
        .call("selection_examples", json!({"limit":1}))
        .await
        .unwrap();
    assert_eq!(one["examples"].as_array().unwrap().len(), 1);

    let other = rig.service.clone().with_peer_uid(rig.uid + 1);
    for (method, params, key) in [
        ("selection_examples", json!({"limit":200}), "examples"),
        ("model_choices_list", json!({}), "choices"),
    ] {
        let result = dispatch::call(&other, method, params).await.unwrap();
        assert_eq!(result[key], json!([]), "{method}");
    }
    let page = rig
        .call("model_choices_list", json!({"limit":2}))
        .await
        .unwrap();
    assert_eq!(page["choices"].as_array().unwrap().len(), 2);
    let rest = rig
        .call(
            "model_choices_list",
            json!({"limit":2,"after":page["next"]}),
        )
        .await
        .unwrap();
    assert_eq!(rest["choices"][0]["task"], "delegated unrated");
    assert_eq!(rest["next"], Value::Null);
    drop(rig.writer);
}
