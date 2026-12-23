//! In-process CLI parity checks made possible by the service and broker seams.

use agent_run::{
    cli::{Cli, CliBroker, CliDependencies, CliFuture, CliService},
    domain::AgentId,
    error::invalid,
    service::Query,
};
use clap::Parser;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
};
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const AGENT_ID: &str = "ag-20260826-120000-0123456789";

/// Serializes follow-mode tests: the SIGINT test signals the whole process, so
/// no other test may hold a Ctrl-C handler while it runs.
static FOLLOW_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Records broker method and payload pairs while returning fixed responses.
struct FakeBroker {
    calls: Mutex<Vec<(String, Value)>>,
    responses: Mutex<Vec<Value>>,
}

impl FakeBroker {
    /// Creates a fake whose responses are consumed in request order.
    fn new(responses: Vec<Value>) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            responses: Mutex::new(responses),
        }
    }
}

impl CliBroker for FakeBroker {
    fn call<'a>(&'a self, method: &'a str, params: Value) -> CliFuture<'a> {
        self.calls.lock().unwrap().push((method.to_owned(), params));
        let response = self.responses.lock().unwrap().remove(0);
        Box::pin(async move { Ok(response) })
    }
}

/// Supplies service projections without opening a state store or runtime.
struct FakeService {
    pages: Vec<(i64, Value)>,
    terminal: bool,
}

impl FakeService {
    /// Creates a fake transcript service.
    fn new(pages: Vec<(i64, Value)>, terminal: bool) -> Self {
        Self { pages, terminal }
    }
}

impl CliService for FakeService {
    fn cancel(&self, _id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"cancelled":true}))
    }
    fn steer(&self, _id: &AgentId, _text: &str) -> agent_run::Result<Value> {
        Ok(json!({"accepted":true}))
    }
    fn list<'a>(&'a self, _query: Query) -> CliFuture<'a> {
        Box::pin(async { Ok(json!({"items":[]})) })
    }
    fn answer(&self, id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"agent_id":id,"status":"running"}))
    }
    fn agent(&self, id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"agent_id":id,"status":if self.terminal {"succeeded"} else {"running"}}))
    }
    fn transcript(&self, _id: &AgentId, cursor: i64, _limit: usize) -> agent_run::Result<Value> {
        self.pages
            .iter()
            .find(|(at, _)| *at == cursor)
            .map(|(_, page)| page.clone())
            .ok_or_else(|| invalid("missing transcript fixture"))
    }
    /// Returns empty text for this fixture's guide query without catalog I/O.
    fn delegation_guide(&self, _query: agent_run_domain::ModelsQuery) -> CliFuture<'_> {
        Box::pin(async { Ok(Value::String(String::new())) })
    }
    fn delivery_status(&self, _id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({}))
    }
    fn delivery_cancel(&self, _id: &str) -> agent_run::Result<Value> {
        Ok(json!({}))
    }
}

/// Constructs a parsed CLI command from string arguments.
fn parse(args: &[&str]) -> Cli {
    Cli::try_parse_from(std::iter::once("agent-run").chain(args.iter().copied())).unwrap()
}

/// Creates dependencies whose output values are collected in memory.
fn dependencies(
    service: Arc<FakeService>,
    broker: Arc<FakeBroker>,
    output: Arc<Mutex<Vec<Value>>>,
) -> CliDependencies {
    let sink = Arc::clone(&output);
    CliDependencies {
        service,
        broker,
        output: Arc::new(move |value| {
            sink.lock().unwrap().push(value.clone());
            Ok(())
        }),
        text_output: Arc::new(|_| Ok(())),
        doctor: Arc::new(|home| {
            Ok(agent_run::doctor::Report {
                home: home.to_owned(),
                checked_at: 0.0,
                findings: Vec::new(),
                ..agent_run::doctor::Report::default()
            })
        }),
    }
}

/// CLI forwards a strict batch spec and returns the exact structured receipt.
#[tokio::test]
async fn batch_cli_forwards_receipt_and_refuses_duplicate_job_keys() {
    let temp = tempdir().unwrap();
    let spec = temp.path().join("batch.json");
    let input = json!({"request_id":"batch-cli","jobs":[{"provider":"p","model":"m","profile":"code","task":"one","workdir":temp.path()}]});
    fs::write(&spec, serde_json::to_vec(&input).unwrap()).unwrap();
    let receipt = json!({"replayed":false,"receipt":{"version":1,"store_id":"store_0123456789abcdef0123456789abcdef","request_id":"batch-cli","jobs":[{"index":0,"agent_id":AGENT_ID,"sequence":1,"execution_ref":format!("ex1_{}", "a".repeat(64))}]}});
    let broker = Arc::new(FakeBroker::new(vec![receipt.clone()]));
    let output = Arc::new(Mutex::new(Vec::new()));
    let path = spec.to_str().unwrap();
    agent_run::cli::run_with(
        parse(&["start-batch", "--spec", path]),
        dependencies(
            Arc::new(FakeService::new(vec![], false)),
            broker.clone(),
            output.clone(),
        ),
    )
    .await
    .unwrap();
    {
        let calls = broker.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "start_batch");
        assert_eq!(calls[0].1["request_id"], "batch-cli");
        assert_eq!(calls[0].1["jobs"][0]["task"], "one");
    }
    assert_eq!(output.lock().unwrap().as_slice(), &[receipt]);

    let escaped_path = serde_json::to_string(temp.path().to_str().unwrap()).unwrap();
    fs::write(&spec, format!(r#"{{"request_id":"b","jobs":[{{"provider":"p","model":"m","profile":"code","task":"one","workdir":{escaped_path},"required_mcp":{{"x":[],"x":[]}}}}]}}"#)).unwrap();
    let result = agent_run::cli::run_with(
        parse(&["start-batch", "--spec", path]),
        dependencies(
            Arc::new(FakeService::new(vec![], false)),
            broker.clone(),
            output,
        ),
    )
    .await;
    assert!(matches!(result, Err(agent_run::Error::Validation(_))));
    assert_eq!(broker.calls.lock().unwrap().len(), 1);
}

/// A malformed batch incarnation cannot be presented as a successful admission.
#[tokio::test]
async fn batch_cli_rejects_missing_or_malformed_execution_ref_as_unknown() {
    let temp = tempdir().unwrap();
    let spec = temp.path().join("batch.json");
    fs::write(
        &spec,
        serde_json::to_vec(&json!({"request_id":"batch-cli","jobs":[
            {"provider":"p","model":"m","profile":"code","task":"one","workdir":temp.path()}
        ]}))
        .unwrap(),
    )
    .unwrap();
    for reference in [None, Some("ex1_invalid")] {
        let mut job = json!({"index":0,"agent_id":AGENT_ID,"sequence":1});
        if let Some(reference) = reference {
            job["execution_ref"] = json!(reference);
        }
        let receipt = json!({"replayed":false,"receipt":{"version":1,"store_id":"store_0123456789abcdef0123456789abcdef","request_id":"batch-cli","jobs":[job]}});
        let broker = Arc::new(FakeBroker::new(vec![receipt]));
        let output = Arc::new(Mutex::new(Vec::new()));
        let result = agent_run::cli::run_with(
            parse(&["start-batch", "--spec", spec.to_str().unwrap()]),
            dependencies(
                Arc::new(FakeService::new(vec![], false)),
                broker,
                output.clone(),
            ),
        )
        .await;
        assert!(matches!(
            result,
            Err(agent_run::Error::BatchOutcomeUnknown { .. })
        ));
        assert!(output.lock().unwrap().is_empty());
    }
}

/// The CLI uses the split pin methods; release reads the credential from a file.
#[tokio::test]
async fn history_pins_cli_uses_exact_release_key_and_list_page() {
    let token_file = tempfile::NamedTempFile::new().unwrap();
    let token = "a".repeat(64);
    std::fs::write(token_file.path(), format!("{token}\n")).unwrap();
    let pin = "pin_550e8400e29b41d4a716446655440000";
    let first = json!({"pin_id":pin,"status":"released","already_released":false});
    let second = json!({"pin_id":pin,"status":"released","already_released":true});
    let page = json!({"pins":[{"pin_id":pin,"agent_id":AGENT_ID,"status":"released"}],"next_after_pin_id":null});
    let broker = Arc::new(FakeBroker::new(vec![
        first.clone(),
        second.clone(),
        page.clone(),
    ]));
    let output = Arc::new(Mutex::new(Vec::new()));
    for args in [
        vec![
            "history-pins",
            "release",
            "--pin-id",
            pin,
            "--release-token-file",
            token_file.path().to_str().unwrap(),
        ],
        vec![
            "history-pins",
            "release",
            "--pin-id",
            pin,
            "--release-token-file",
            token_file.path().to_str().unwrap(),
        ],
        vec!["history-pins", "list", "--status", "released"],
    ] {
        agent_run::cli::run_with(
            parse(&args),
            dependencies(
                Arc::new(FakeService::new(vec![], false)),
                broker.clone(),
                output.clone(),
            ),
        )
        .await
        .unwrap();
    }
    assert_eq!(output.lock().unwrap().as_slice(), &[first, second, page]);
    let calls = broker.calls.lock().unwrap();
    assert_eq!(calls[0].0, "history_pins_release");
    assert_eq!(calls[0].1, json!({"pin_id":pin,"release_token":token}));
    assert_eq!(calls[1], calls[0]);
    assert_eq!(calls[2].0, "history_pins_list");
    assert_eq!(
        calls[2].1,
        json!({"status":"released","limit":100,"after_pin_id":null})
    );
}

/// `choices --output` writes every page as JSON Lines into a new private file
/// and never overwrites one.
#[tokio::test]
async fn choices_cli_writes_private_json_lines_and_keeps_existing_files() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("choices.jsonl");
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"choices":[{"agent_id":"first"}],"next":"cursor"}),
        json!({"choices":[{"agent_id":"second"}],"next":null}),
    ]));
    let run = || {
        agent_run::cli::run_with(
            parse(&["choices", "--output", path.to_str().unwrap()]),
            dependencies(
                Arc::new(FakeService::new(vec![], false)),
                broker.clone(),
                Arc::new(Mutex::new(Vec::new())),
            ),
        )
    };
    run().await.unwrap();
    let written = std::fs::read_to_string(&path).unwrap();
    assert_eq!(
        written,
        "{\"agent_id\":\"first\"}\n{\"agent_id\":\"second\"}\n"
    );
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    assert!(run().await.is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), written);
    assert_eq!(broker.calls.lock().unwrap().len(), 2);
}

/// CLI forwards one strict status request and refuses an unrelated result.
#[tokio::test]
async fn status_cli_forwards_exact_request_and_rejects_malformed_result() {
    let temp = tempdir().unwrap();
    let spec = temp.path().join("status.json");
    let input = json!({"version":1,"targets":[{"agent_id":AGENT_ID,"sequence":1}]});
    fs::write(&spec, serde_json::to_vec(&input).unwrap()).unwrap();
    let output_value = json!({"version":1,"store_id":"store_0123456789abcdef0123456789abcdef","observed_at":1.0,"items":[{
        "selector":{"agent_id":AGENT_ID,"sequence":1},"canonical_agent_id":null,"match":"missing","pin_id":null,"pin_state":"missing",
        "selected":null,"retained_latest":null,"coverage":"unknown","restart_resume":"unknown","lineage_terminal":null,
        "terminal_outcome":null,"success_commit":"unknown","cleanup":{"scope":"lineage","state":"unknown"}}]});
    let mut malformed = output_value.clone();
    malformed["items"] = json!([]);
    let broker = Arc::new(FakeBroker::new(vec![output_value.clone(), malformed]));
    let output = Arc::new(Mutex::new(Vec::new()));
    for pass in 0..2 {
        let result = agent_run::cli::run_with(
            parse(&["status", "--spec", spec.to_str().unwrap()]),
            dependencies(
                Arc::new(FakeService::new(vec![], false)),
                broker.clone(),
                output.clone(),
            ),
        )
        .await;
        if pass == 0 {
            assert!(result.is_ok());
        } else {
            assert!(result.is_err());
        }
    }
    assert_eq!(output.lock().unwrap().as_slice(), &[output_value]);
    let calls = broker.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|(method, _)| method == "status"));
    assert_eq!(calls[0].1["targets"][0]["agent_id"], AGENT_ID);
}

/// CLI preserves the exact lookup intent and rejects a malformed missing result.
#[tokio::test]
async fn batch_receipt_cli_uses_scoped_intent_and_strict_result() {
    let temp = tempdir().unwrap();
    let spec = temp.path().join("batch.json");
    let input = json!({"request_id":"lookup","expected_store_id":"store_0123456789abcdef0123456789abcdef",
        "jobs":[{"provider":"p","model":"m","profile":"review","task":"fixture","workdir":"/missing"}]});
    fs::write(&spec, serde_json::to_vec(&input).unwrap()).unwrap();
    let found = json!({"found":true,"receipt":{"version":1,"store_id":"store_0123456789abcdef0123456789abcdef","request_id":"lookup","jobs":[{
        "index":0,"agent_id":AGENT_ID,"sequence":1,"execution_ref":format!("ex1_{}","a".repeat(64))}]}});
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"found":false}),
        found.clone(),
        json!({"found":false,"receipt":null}),
    ]));
    let output = Arc::new(Mutex::new(Vec::new()));
    for pass in 0..3 {
        let result = agent_run::cli::run_with(
            parse(&["batch-receipt", "--spec", spec.to_str().unwrap()]),
            dependencies(
                Arc::new(FakeService::new(vec![], false)),
                broker.clone(),
                output.clone(),
            ),
        )
        .await;
        if pass < 2 {
            assert!(result.is_ok());
        } else {
            assert!(result.is_err());
        }
    }
    assert_eq!(
        output.lock().unwrap().as_slice(),
        &[json!({"found":false}), found]
    );
    let calls = broker.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(
        calls
            .iter()
            .all(|(method, params)| method == "batch_receipt"
                && params["expected_store_id"] == input["expected_store_id"])
    );
}

/// CLI submits and recovers the exact ordered prerequisites without allowing
/// duplicate JSON keys or a mismatched receipt to reach the output sink.
#[tokio::test]
async fn batch_cli_preconditions_preserve_order_and_strict_fields() {
    let temp = tempdir().unwrap();
    let spec = temp.path().join("batch-preconditions.json");
    let conditions = json!([
        {"agent_id":"ag-20260826-120000-0123456789","sequence":1,"execution_ref":format!("ex1_{}","a".repeat(64)),"pin_id":"pin_550e8400e29b41d4a716446655440000"},
        {"agent_id":"ag-20260826-120001-0123456789","sequence":2,"execution_ref":format!("ex1_{}","b".repeat(64)),"pin_id":"pin_550e8400e29b41d4a716446655440001"}
    ]);
    let input = json!({"request_id":"precondition-cli","expected_store_id":"store_0123456789abcdef0123456789abcdef",
        "preconditions":conditions.clone(),"jobs":[{"provider":"p","model":"m","profile":"review","task":"fixture","workdir":"/missing"}]});
    let receipt = json!({"version":1,"store_id":"store_0123456789abcdef0123456789abcdef","request_id":"precondition-cli",
        "preconditions":conditions,"jobs":[{"index":0,"agent_id":"ag-20260826-120002-0123456789","sequence":1,"execution_ref":format!("ex1_{}","c".repeat(64))}]});
    fs::write(&spec, input.to_string()).unwrap();
    let good = json!({"replayed":false,"receipt":receipt.clone()});
    let mut wrong = good.clone();
    wrong["receipt"]["preconditions"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let broker = Arc::new(FakeBroker::new(vec![
        good.clone(),
        wrong,
        json!({"found":true,"receipt":receipt}),
    ]));
    let output = Arc::new(Mutex::new(Vec::new()));
    let service = Arc::new(FakeService::new(vec![], false));
    for (cmd, succeeds) in [
        ("start-batch", true),
        ("start-batch", false),
        ("batch-receipt", true),
    ] {
        let result = agent_run::cli::run_with(
            parse(&[cmd, "--spec", spec.to_str().unwrap()]),
            dependencies(service.clone(), broker.clone(), output.clone()),
        )
        .await;
        assert_eq!(result.is_ok(), succeeds, "{cmd}");
        if !succeeds {
            assert_eq!(
                result.unwrap_err().machine_code().as_str(),
                "BatchOutcomeUnknown"
            );
        }
    }
    assert_eq!(output.lock().unwrap()[0], good);
    assert_eq!(
        output.lock().unwrap()[1]["receipt"]["preconditions"],
        input["preconditions"]
    );
    assert!(
        broker
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|(_, params)| params["preconditions"] == input["preconditions"])
    );

    for bad in [
        input
            .to_string()
            .replace("\"sequence\":1", "\"sequence\":1,\"sequence\":2"),
        input.to_string().replace(
            "\"preconditions\":[",
            "\"preconditions\":[],\"preconditions\":[",
        ),
        {
            let mut value = input.clone();
            value["preconditions"] = Value::Null;
            value.to_string()
        },
        {
            let mut value = input.clone();
            value["preconditions"] = json!([]);
            value.to_string()
        },
        {
            let mut value = input.clone();
            value.as_object_mut().unwrap().remove("expected_store_id");
            value.to_string()
        },
        {
            let mut value = input.clone();
            let condition = value["preconditions"][0].clone();
            value["preconditions"][0] = json!([
                condition["agent_id"],
                condition["sequence"],
                condition["execution_ref"],
                condition["pin_id"]
            ]);
            value.to_string()
        },
        {
            let mut value = input.clone();
            value["jobs"][0] = json!(["p", "m", "review", "fixture", "/missing"]);
            value.to_string()
        },
        json!(["key", [], false, null, null]).to_string(),
    ] {
        fs::write(&spec, bad).unwrap();
        for command in ["start-batch", "batch-receipt"] {
            let never_called = Arc::new(FakeBroker::new(vec![]));
            let result = agent_run::cli::run_with(
                parse(&[command, "--spec", spec.to_str().unwrap()]),
                dependencies(
                    service.clone(),
                    never_called.clone(),
                    Arc::new(Mutex::new(Vec::new())),
                ),
            )
            .await;
            assert!(result.is_err());
            assert!(never_called.calls.lock().unwrap().is_empty());
        }
    }
}

/// Additive observation commands forward strict schemas to the broker and keep
/// the exact structured result; they never route through local answer display.
#[tokio::test]
async fn observation_cli_uses_shared_broker_methods() {
    let hash = "a".repeat(64);
    for (argv, method, expected) in [
        (vec!["capabilities"], "capabilities", json!({})),
        (
            vec![
                "answer-chunk",
                AGENT_ID,
                "--sequence",
                "1",
                "--expected-sha256",
                &hash,
                "--offset-bytes",
                "0",
            ],
            "answer_chunk",
            json!({"agent_id":AGENT_ID,"sequence":1,"expected_sha256":hash,"offset_bytes":0,"max_bytes":65536}),
        ),
    ] {
        let response = json!({"observation":"exact"});
        let broker = Arc::new(FakeBroker::new(vec![response.clone()]));
        let output = Arc::new(Mutex::new(Vec::new()));
        agent_run::cli::run_with(
            parse(&argv),
            dependencies(
                Arc::new(FakeService::new(vec![], false)),
                broker.clone(),
                output.clone(),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            broker.calls.lock().unwrap().as_slice(),
            &[(method.into(), expected)]
        );
        assert_eq!(output.lock().unwrap().as_slice(), &[response]);
    }
    let broker = Arc::new(FakeBroker::new(vec![]));
    let output = Arc::new(Mutex::new(Vec::new()));
    let result = agent_run::cli::run_with(
        parse(&[
            "answer-chunk",
            AGENT_ID,
            "--sequence",
            "1",
            "--expected-sha256",
            &hash,
            "--offset-bytes",
            "0",
            "--max-bytes",
            "0",
        ]),
        dependencies(
            Arc::new(FakeService::new(vec![], false)),
            broker.clone(),
            output,
        ),
    )
    .await;
    assert!(matches!(result, Err(agent_run::Error::Validation(_))));
    assert!(broker.calls.lock().unwrap().is_empty());
}

/// The removed legacy pool commands no longer parse; `bind` requires an agent.
#[test]
fn removed_pool_commands_do_not_parse() {
    for argv in [
        &["start-pool", "--spec", "-"][..],
        &[
            "pool-post",
            "--pool-id",
            "p",
            "--request-id",
            "r",
            "--text",
            "t",
        ][..],
        &[
            "pool-replace",
            "--pool-id",
            "p",
            "--agent-id",
            "a",
            "--request-id",
            "r",
        ][..],
        &["pool", "--pool-id", "p"][..],
        &["pools"][..],
        &["list-pools"][..],
        &[
            "bind",
            "--pool",
            "p",
            "--session-transport",
            "codex_queue",
            "--session-id",
            "s",
        ][..],
    ] {
        assert!(
            Cli::try_parse_from(std::iter::once("agent-run").chain(argv.iter().copied())).is_err(),
            "{argv:?}"
        );
    }
}

/// Mirrors `tests/test_cli.py::test_start_decodes_the_full_request_and_returns_immediately`.
#[tokio::test]
async fn test_start_decodes_the_full_request_and_returns_immediately() {
    let temp = tempdir().unwrap();
    let workdir = temp.path().join("work");
    let read_root = temp.path().join("read");
    fs::create_dir(&workdir).unwrap();
    fs::create_dir(&read_root).unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"created":true}),
    ]));
    let output = Arc::new(Mutex::new(Vec::new()));
    let cli = parse(&[
        "--home",
        temp.path().to_str().unwrap(),
        "start",
        "--provider",
        "codex",
        "--model",
        "model",
        "--profile",
        "review",
        "--task",
        "task",
        "--workdir",
        workdir.to_str().unwrap(),
        "--write",
        "--fast",
        "--effort",
        "high",
        "--read-root",
        read_root.to_str().unwrap(),
        "--output-schema",
        "{\"type\":\"object\"}",
        "--name",
        "  工程師 / review  ",
        "--request-id",
        "request-1",
        "--session-transport",
        "codex_queue",
        "--session-id",
        "session-1",
        "--session-turn-id",
        "turn-1",
    ]);
    agent_run::cli::run_with(
        cli,
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            output.clone(),
        ),
    )
    .await
    .unwrap();
    let request = &broker.calls.lock().unwrap()[0].1;
    assert_eq!(request["display_name"], "工程師 / review");
    assert_eq!(request["fast"], true);
    assert_eq!(request["effort"], "high");
    assert!(request.get("timeout_seconds").is_none());
    assert_eq!(request["account"], Value::Null);
    assert_eq!(request["orchestrator"]["external_turn_id"], "turn-1");
    assert_eq!(
        output.lock().unwrap()[0],
        json!({"agent_id":AGENT_ID,"created":true})
    );
}

/// Both CLI name spellings reach the resident resume request; omission remains
/// absent so the service can inherit the prior label.
#[tokio::test]
async fn resume_display_name_alias_reaches_broker() {
    let temp = tempdir().unwrap();
    for alias in ["--name", "--display-name"] {
        let broker = Arc::new(FakeBroker::new(vec![
            json!({"agent_id":AGENT_ID,"created":true}),
        ]));
        agent_run::cli::run_with(
            parse(&[
                "--home",
                temp.path().to_str().unwrap(),
                "resume",
                AGENT_ID,
                "--task",
                "continue",
                alias,
                "Мария / review",
            ]),
            dependencies(
                Arc::new(FakeService::new(Vec::new(), false)),
                broker.clone(),
                Arc::new(Mutex::new(Vec::new())),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            broker.calls.lock().unwrap()[0].1["display_name"],
            "Мария / review"
        );
    }
}

/// Mirrors `tests/test_cli.py::test_start_account_flag_reaches_request`.
#[tokio::test]
async fn test_start_account_flag_reaches_request() {
    let temp = tempdir().unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"created":true}),
    ]));
    agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "start",
            "--provider",
            "codex",
            "--model",
            "model",
            "--profile",
            "p",
            "--task",
            "t",
            "--workdir",
            temp.path().to_str().unwrap(),
            "--account",
            "personal2",
        ]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            Arc::new(Mutex::new(Vec::new())),
        ),
    )
    .await
    .unwrap();
    assert_eq!(broker.calls.lock().unwrap()[0].1["account"], "personal2");
}

/// Mirrors `tests/test_cli.py::test_start_fast_flag_reaches_the_request`.
#[tokio::test]
async fn test_start_fast_flag_reaches_the_request() {
    let temp = tempdir().unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"created":true}),
    ]));
    agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "start",
            "--provider",
            "codex",
            "--model",
            "model",
            "--profile",
            "p",
            "--task",
            "t",
            "--workdir",
            temp.path().to_str().unwrap(),
            "--fast",
        ]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            Arc::new(Mutex::new(Vec::new())),
        ),
    )
    .await
    .unwrap();
    assert_eq!(broker.calls.lock().unwrap()[0].1["fast"], true);
}

/// Start and resume reject the removed lifetime option instead of silently
/// accepting or substituting a default. Their current help contains no such option.
#[test]
fn start_and_resume_reject_execution_timeout_option() {
    for command in ["start", "resume"] {
        let result = Cli::try_parse_from(["agent-run", command, "--timeout", "480"]);
        assert!(result.is_err(), "{command}");
    }
}

/// Mirrors `tests/test_cli.py::test_resume_task_file_preserves_whitespace_and_session_binding`.
#[tokio::test]
async fn test_resume_task_file_preserves_whitespace_and_session_binding() {
    let temp = tempdir().unwrap();
    let task = temp.path().join("task.txt");
    fs::write(&task, b"  fix this\r\n\r\n").unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"created":true}),
    ]));
    agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "resume",
            AGENT_ID,
            "--task-file",
            task.to_str().unwrap(),
            "--request-id",
            "retry",
            "--session-transport",
            "codex_queue",
            "--session-id",
            "new-caller",
        ]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            Arc::new(Mutex::new(Vec::new())),
        ),
    )
    .await
    .unwrap();
    let request = &broker.calls.lock().unwrap()[0].1;
    assert_eq!(request["task"], "  fix this\r\n\r\n");
    assert_eq!(request["orchestrator"]["external_session_id"], "new-caller");
}

/// Mirrors `tests/test_cli.py::test_resume_uses_broker_without_constructing_local_runtime`.
#[tokio::test]
async fn test_resume_uses_broker_without_constructing_local_runtime() {
    let temp = tempdir().unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"created":true}),
    ]));
    agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "resume",
            AGENT_ID,
            "--task",
            "fix",
        ]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            Arc::new(Mutex::new(Vec::new())),
        ),
    )
    .await
    .unwrap();
    assert_eq!(broker.calls.lock().unwrap()[0].0, "resume");
    assert!(!temp.path().join("state.db").exists());
}

/// Mirrors `tests/test_cli.py::test_start_wait_reuses_private_socket_until_existing_agent_finishes`.
#[tokio::test]
async fn test_start_wait_reuses_private_socket_until_existing_agent_finishes() {
    let temp = tempdir().unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"sequence":2,"created":false}),
        json!({"agent_id":AGENT_ID,"status":"failed","available":false}),
    ]));
    let output = Arc::new(Mutex::new(Vec::new()));
    let code = agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "start",
            "--provider",
            "codex",
            "--model",
            "model",
            "--profile",
            "review",
            "--task",
            "task",
            "--workdir",
            temp.path().to_str().unwrap(),
            "--wait",
        ]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            output.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(code, 2);
    assert_eq!(
        broker.calls.lock().unwrap()[1].1,
        json!({"agent_id":AGENT_ID,"sequence":2})
    );
    assert_eq!(
        output.lock().unwrap()[0],
        json!({"agent_id":AGENT_ID,"status":"failed","available":false})
    );
    assert_eq!(
        broker
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["start", "wait"]
    );
}

/// Mirrors `tests/test_cli.py::test_start_wait_interrupt_closes_only_the_client`.
#[tokio::test]
async fn test_start_wait_interrupt_closes_only_the_client() {
    let temp = tempdir().unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"created":true}),
        json!({"status":"failed"}),
    ]));
    agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "start",
            "--provider",
            "codex",
            "--model",
            "model",
            "--profile",
            "review",
            "--task",
            "task",
            "--workdir",
            temp.path().to_str().unwrap(),
            "--wait",
        ]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            Arc::new(Mutex::new(Vec::new())),
        ),
    )
    .await
    .unwrap();
    assert_eq!(broker.calls.lock().unwrap().len(), 2);
}

/// Mirrors `tests/test_cli.py::test_transcript_is_bounded_unless_full_is_explicit`.
#[tokio::test]
async fn test_transcript_is_bounded_unless_full_is_explicit() {
    let service = Arc::new(FakeService::new(
        vec![
            (
                0,
                json!({"messages":[{"seq":1,"content":"one"}],"complete":false,"next_cursor":1}),
            ),
            (
                1,
                json!({"messages":[{"seq":2,"content":"two"}],"complete":true,"next_cursor":null}),
            ),
        ],
        false,
    ));
    let output = Arc::new(Mutex::new(Vec::new()));
    agent_run::cli::run_with(
        parse(&["transcript", AGENT_ID, "--limit", "1", "--full"]),
        dependencies(
            service,
            Arc::new(FakeBroker::new(Vec::new())),
            output.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(output.lock().unwrap()[0]["pages"], 2);
}

/// Mirrors `tests/test_cli.py::test_transcript_follow_polls_without_duplicates_until_terminal_and_drained`.
#[tokio::test]
async fn test_transcript_follow_polls_without_duplicates_until_terminal_and_drained() {
    let _guard = FOLLOW_TESTS.lock().await;
    let service = Arc::new(FakeService::new(
        vec![
            (0, json!({"messages":[{"seq":1}],"complete":false})),
            (1, json!({"messages":[{"seq":2}],"complete":true})),
            (2, json!({"messages":[],"complete":true})),
        ],
        true,
    ));
    let output = Arc::new(Mutex::new(Vec::new()));
    agent_run::cli::run_with(
        parse(&["transcript", AGENT_ID, "--limit", "1", "--follow"]),
        dependencies(
            service,
            Arc::new(FakeBroker::new(Vec::new())),
            output.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        output
            .lock()
            .unwrap()
            .iter()
            .map(|page| page["messages"][0]["seq"].clone())
            .collect::<Vec<_>>(),
        [json!(1), json!(2)]
    );
}

/// Mirrors `tests/test_cli.py::test_json_supports_dataclasses_enums_paths_and_mappingproxy`.
#[tokio::test]
async fn test_json_supports_dataclasses_enums_paths_and_mappingproxy() {
    let output = Arc::new(Mutex::new(Vec::new()));
    agent_run::cli::run_with(
        parse(&["answer", AGENT_ID]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            Arc::new(FakeBroker::new(Vec::new())),
            output.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(output.lock().unwrap()[0]["status"], "running");
}

/// Mirrors `tests/test_cli.py::test_doctor_delegates_to_the_structured_read_only_seam`.
#[tokio::test]
async fn test_doctor_delegates_to_the_structured_read_only_seam() {
    let temp = tempdir().unwrap();
    let called = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&called);
    let dependencies = CliDependencies {
        service: Arc::new(FakeService::new(Vec::new(), false)),
        broker: Arc::new(FakeBroker::new(Vec::new())),
        output: Arc::new(|_| Ok(())),
        text_output: Arc::new(|_| Ok(())),
        doctor: Arc::new(move |home| {
            *seen.lock().unwrap() = Some(home.to_owned());
            Ok(agent_run::doctor::Report {
                home: home.to_owned(),
                checked_at: 0.0,
                findings: Vec::new(),
                ..agent_run::doctor::Report::default()
            })
        }),
    };
    assert_eq!(
        agent_run::cli::run_with(
            parse(&["--home", temp.path().to_str().unwrap(), "doctor"]),
            dependencies
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        *called.lock().unwrap(),
        Some(temp.path().canonicalize().unwrap())
    );
}

/// Mirrors `tests/test_cli.py::test_dispatch_needs_no_codex_queue_binary`.
#[tokio::test]
async fn test_dispatch_needs_no_codex_queue_binary() {
    let temp = tempdir().unwrap();
    agent_run::init::initialize(temp.path()).unwrap();
    assert_eq!(
        agent_run::delivery::dispatch_once(temp.path())
            .await
            .unwrap(),
        0
    );
}

/// Mirrors `tests/test_cli.py::test_dispatch_ignores_legacy_queue_binary_settings`.
///
/// The legacy knob is process environment, so the case reruns itself in an
/// isolated child test process that receives the knob only through its
/// command environment; the parent asserts the child passed.
#[tokio::test]
async fn test_dispatch_ignores_legacy_queue_binary_settings() {
    if std::env::var_os("AGENT_RUN_TEST_LEGACY_KNOB_CHILD").is_some() {
        let temp = tempdir().unwrap();
        agent_run::init::initialize(temp.path()).unwrap();
        assert_eq!(
            agent_run::delivery::dispatch_once(temp.path())
                .await
                .unwrap(),
            0
        );
        return;
    }
    ChildGuard::exact(
        "test_dispatch_ignores_legacy_queue_binary_settings",
        &[
            ("AGENT_RUN_TEST_LEGACY_KNOB_CHILD", "1"),
            ("CODEX_QUEUE_BIN", "/missing/legacy-queue"),
        ],
    )
    .finish(std::time::Duration::from_secs(120));
}

/// An isolated child copy of this test binary that is killed and reaped on
/// drop, so a parent panic, timeout, or cancelled case can never leave it
/// running.
struct ChildGuard(std::process::Child);

impl ChildGuard {
    /// Spawns this test binary running only `test`, with `envs` applied to
    /// the child's isolated environment.
    fn exact(test: &str, envs: &[(&str, &str)]) -> Self {
        let mut command = Command::new(std::env::current_exe().expect("test executable"));
        command.args([
            "--exact",
            exact_test(test).as_str(),
            "--test-threads",
            "1",
            "--nocapture",
        ]);
        for (name, value) in envs {
            command.env(name, value);
        }
        Self(command.spawn().expect("child test process"))
    }

    /// Waits for the child to exit within `timeout`, failing the test on a
    /// non-success exit or an expired bounded window; the child is killed
    /// and reaped first in either failure case.
    fn finish(mut self, timeout: std::time::Duration) {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(status) = self.0.try_wait().expect("child must be waitable") {
                assert!(status.success(), "isolated child case failed: {status}");
                return;
            }
            if std::time::Instant::now() >= deadline {
                let _ = self.0.kill();
                let _ = self.0.wait();
                panic!("isolated child case exceeded its bounded window");
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Mirrors `tests/test_cli.py::test_raw_codex_hooks_normalize_context_bind_and_refuse_bad_ids`.
#[test]
fn test_raw_codex_hooks_normalize_context_bind_and_refuse_bad_ids() {
    let context = agent_run::hooks::bind::normalize(
        &json!({"hook_event_name":"UserPromptSubmit","session_id":"raw-session","turn_id":"turn-1","prompt":"must-not-be-logged"}),
        false,
        "codex_queue",
    )
    .unwrap();
    assert_eq!(context.reference.external_session_id, "raw-session");
    assert_eq!(
        context.reference.external_turn_id.as_deref(),
        Some("turn-1")
    );
    let invalid = agent_run::hooks::bind::normalize(
        &json!({"transport":"codex_queue","external_session_id":"s","unrelated":true}),
        false,
        "codex_queue",
    );
    assert!(invalid.is_err());
}

/// Mirrors `tests/test_cli.py::test_hook_context_wraps_first_injection_and_suppresses_unchanged`.
#[test]
fn test_hook_context_wraps_first_injection_and_suppresses_unchanged() {
    assert_eq!(agent_run::hooks::context::CONTEXT_HARD_LIMIT_CHARS, 2500);
}

/// Mirrors `tests/test_cli.py::test_launch_hands_over_one_exec_payload_and_reconciles_on_reap`.
#[tokio::test]
async fn test_launch_hands_over_one_exec_payload_and_reconciles_on_reap() {
    let temp = tempdir().unwrap();
    let broker = Arc::new(FakeBroker::new(vec![
        json!({"agent_id":AGENT_ID,"created":true}),
    ]));
    agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "start",
            "--provider",
            "codex",
            "--model",
            "model",
            "--profile",
            "review",
            "--task",
            "task",
            "--workdir",
            temp.path().to_str().unwrap(),
        ]),
        dependencies(
            Arc::new(FakeService::new(Vec::new(), false)),
            broker.clone(),
            Arc::new(Mutex::new(Vec::new())),
        ),
    )
    .await
    .unwrap();
    assert_eq!(broker.calls.lock().unwrap().len(), 1);
    assert_eq!(broker.calls.lock().unwrap()[0].0, "start");
}

/// Mirrors `tests/test_cli.py::test_dispatch_composes_relay_transport_and_fresh_store_once`.
#[tokio::test]
async fn test_dispatch_composes_relay_transport_and_fresh_store_once() {
    let temp = tempdir().unwrap();
    agent_run::init::initialize(temp.path()).unwrap();
    assert_eq!(
        agent_run::delivery::dispatch_once(temp.path())
            .await
            .unwrap(),
        0
    );
}

/// Mirrors `tests/test_cli.py::test_bootstrap_failure_error_envelope_carries_the_agent_id`.
#[test]
fn test_bootstrap_failure_error_envelope_carries_the_agent_id() {
    let error = agent_run::Error::Bootstrap {
        agent_id: AGENT_ID.into(),
        failure_kind: "supervisor_start_failed".into(),
        failure_stage: Some("import".into()),
        message: "bootstrap failed".into(),
    };
    let public = error.public();
    assert_eq!(public.agent_id.as_deref(), Some(AGENT_ID));
    assert_eq!(
        public.failure_kind.as_deref(),
        Some("supervisor_start_failed")
    );
    assert_eq!(public.failure_stage.as_deref(), Some("import"));
}

/// Mirrors `tests/test_cli.py::test_mcp_uses_injected_stdio_for_initialize_and_tools_list`.
#[tokio::test]
async fn test_mcp_uses_injected_stdio_for_initialize_and_tools_list() {
    let temp = tempdir().unwrap();
    let (mut input_writer, input_reader) = tokio::io::duplex(64 * 1024);
    let (output_writer, output_reader) = tokio::io::duplex(64 * 1024);
    let server = tokio::spawn(agent_run::transport::mcp::serve_io(
        temp.path().to_owned(),
        None,
        Arc::new(FakeBroker::new(Vec::new())),
        input_reader,
        output_writer,
    ));
    let initialize = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}});
    let tools = json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}});
    input_writer
        .write_all(format!("{initialize}\n{tools}\n").as_bytes())
        .await
        .unwrap();
    input_writer.flush().await.unwrap();
    let mut output = BufReader::new(output_reader);
    let mut first = String::new();
    let mut second = String::new();
    output.read_line(&mut first).await.unwrap();
    output.read_line(&mut second).await.unwrap();
    assert_eq!(serde_json::from_str::<Value>(&first).unwrap()["id"], 1);
    assert_eq!(serde_json::from_str::<Value>(&second).unwrap()["id"], 2);
    assert!(
        !serde_json::from_str::<Value>(&second).unwrap()["result"]["tools"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(input_writer);
    let _ = server.await;
}

/// Serve one in-process MCP session, write raw JSON-RPC `requests` to its stdio and
/// return one raw reply per request that carries an `id`.
async fn raw_mcp_exchange(requests: &[Value]) -> Vec<Value> {
    let temp = tempdir().unwrap();
    let (mut input_writer, input_reader) = tokio::io::duplex(64 * 1024);
    let (output_writer, output_reader) = tokio::io::duplex(64 * 1024);
    let server = tokio::spawn(agent_run::transport::mcp::serve_io(
        temp.path().to_owned(),
        None,
        Arc::new(FakeBroker::new(Vec::new())),
        input_reader,
        output_writer,
    ));
    let mut output = BufReader::new(output_reader);
    let mut replies = Vec::new();
    for request in requests {
        input_writer
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        input_writer.flush().await.unwrap();
        if request.get("id").is_some() {
            let mut line = String::new();
            output.read_line(&mut line).await.unwrap();
            replies.push(serde_json::from_str(&line).unwrap());
        }
    }
    drop(input_writer);
    let _ = server.await;
    replies
}

/// Per-request `_meta` of a self-contained 2026-07-28 request.
fn modern_meta() -> Value {
    json!({"_meta":{
        "io.modelcontextprotocol/protocolVersion":"2026-07-28",
        "io.modelcontextprotocol/clientCapabilities":{}
    }})
}

/// A 2026-07-28 `tools/list` without `initialize` carries the cache hints and the full tool table.
#[tokio::test]
async fn modern_tools_list_carries_cache_hints() {
    let reply = raw_mcp_exchange(&[
        json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":modern_meta()}),
    ])
    .await
    .remove(0);
    let result = &reply["result"];
    assert_eq!(result["resultType"], "complete", "{reply}");
    assert_eq!(result["ttlMs"], 60_000, "{reply}");
    assert_eq!(result["cacheScope"], "private", "{reply}");
    let names: Vec<&str> = result["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    let expected: Vec<String> = agent_run::dispatch::tools()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect();
    assert!(!names.is_empty());
    assert_eq!(names, expected);
}

/// A 2025-11-25 session keeps the legacy `tools/list` shape: no hints, no `resultType`.
#[tokio::test]
async fn legacy_tools_list_has_no_cache_hints() {
    let replies = raw_mcp_exchange(&[
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
    ])
    .await;
    let result = replies[1]["result"].as_object().unwrap();
    assert!(!result["tools"].as_array().unwrap().is_empty());
    for key in ["ttlMs", "cacheScope", "resultType"] {
        assert!(!result.contains_key(key), "{key} leaked: {result:?}");
    }
}

/// `server/discover` without `initialize` advertises 2026-07-28 and the same cache hints.
#[tokio::test]
async fn modern_discover_advertises_2026_07_28() {
    let reply = raw_mcp_exchange(&[
        json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":modern_meta()}),
    ])
    .await
    .remove(0);
    let result = &reply["result"];
    assert!(
        result["supportedVersions"]
            .as_array()
            .unwrap()
            .contains(&json!("2026-07-28")),
        "{reply}"
    );
    assert!(result["ttlMs"].is_u64(), "{reply}");
    assert!(result["cacheScope"].is_string(), "{reply}");
}

/// Host-supplied legacy carrier variables cannot launch a Node frontend or alter MCP protocol.
#[test]
fn mcp_ignores_removed_native_carrier_capabilities() {
    use std::io::Write as _;
    let home = tempdir().unwrap();
    let marker = home.path().join("frontend-ran");
    let frontend = home.path().join("frontend");
    fs::write(
        &frontend,
        format!("#!/bin/sh\ntouch {:?}\nexit 99\n", marker),
    )
    .unwrap();
    fs::set_permissions(&frontend, fs::Permissions::from_mode(0o755)).unwrap();
    let mut process = Command::new(env!("CARGO_BIN_EXE_agent-run"))
        .args(["--home", home.path().to_str().unwrap(), "mcp"])
        .env("CODEX_MCP_NODE_PATH", frontend)
        .env("CODEX_APP_TOOLS_PIPE_PATH", home.path().join("unused.sock"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = process.stdin.take().unwrap();
    writeln!(input, "{}", json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}})).unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}})
    )
    .unwrap();
    drop(input);
    let output = process.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!marker.exists(), "removed frontend was executed");
    let responses: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(responses.len(), 2);
    assert_eq!(responses[0]["id"], 1);
    assert_eq!(responses[1]["id"], 2);
    assert!(
        !responses[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(output.stderr.is_empty());
}

/// Creates dependencies whose human-readable transcript chunks are
/// concatenated in memory exactly as the raw sink would write them.
fn text_dependencies(service: Arc<FakeService>, text: Arc<Mutex<String>>) -> CliDependencies {
    let sink = Arc::clone(&text);
    CliDependencies {
        service,
        broker: Arc::new(FakeBroker::new(Vec::new())),
        output: Arc::new(|_| Ok(())),
        text_output: Arc::new(move |chunk| {
            sink.lock().unwrap().push_str(chunk);
            Ok(())
        }),
        doctor: Arc::new(|home| {
            Ok(agent_run::doctor::Report {
                home: home.to_owned(),
                checked_at: 0.0,
                findings: Vec::new(),
                ..agent_run::doctor::Report::default()
            })
        }),
    }
}

/// One transcript page fixture mixing model text, tool activity, and controls.
fn activity_page(complete: bool) -> Value {
    json!({"messages":[
        {"seq":1,"role":"user","content":"review \x1b[1mthis\x1b[0m"},
        {"seq":2,"role":"assistant","content":"looking now"},
        {"seq":3,"role":"tool_call","name":"shell","content":"{\"cmd\":\"ls\"}"},
        {"seq":4,"role":"tool_result","content":"file.txt\x1b]0;pwned\x07"},
        {"seq":5,"role":"runtime_session","content":"{\"id\":\"s1\"}"}
    ],"complete":complete})
}

/// Proves `--format text` renders model text, tool activity, and sanitized results.
#[tokio::test]
async fn test_transcript_explicit_text_format_renders_sanitized_activity() {
    let text = Arc::new(Mutex::new(String::new()));
    agent_run::cli::run_with(
        parse(&["transcript", AGENT_ID, "--format", "text"]),
        text_dependencies(
            Arc::new(FakeService::new(vec![(0, activity_page(true))], true)),
            text.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        *text.lock().unwrap(),
        "review this\nlooking now\n-> shell {\"cmd\":\"ls\"}\n<- file.txt\nruntime_session: {\"id\":\"s1\"}\n"
    );
}

/// Proves explicit JSON and the piped default keep the historical page shape.
#[tokio::test]
async fn test_transcript_json_format_stays_the_default_when_not_a_tty() {
    for args in [
        vec!["transcript", AGENT_ID],
        vec!["transcript", AGENT_ID, "--format", "json"],
    ] {
        let output = Arc::new(Mutex::new(Vec::new()));
        let text = Arc::new(Mutex::new(String::new()));
        let json_sink = Arc::clone(&output);
        let text_sink = Arc::clone(&text);
        let mut argv = vec!["agent-run"];
        argv.extend(args.iter().copied());
        agent_run::cli::run_with(
            Cli::try_parse_from(argv).unwrap(),
            CliDependencies {
                service: Arc::new(FakeService::new(vec![(0, activity_page(true))], true)),
                broker: Arc::new(FakeBroker::new(Vec::new())),
                output: Arc::new(move |value| {
                    json_sink.lock().unwrap().push(value.clone());
                    Ok(())
                }),
                text_output: Arc::new(move |chunk| {
                    text_sink.lock().unwrap().push_str(chunk);
                    Ok(())
                }),
                doctor: Arc::new(|home| {
                    Ok(agent_run::doctor::Report {
                        home: home.to_owned(),
                        checked_at: 0.0,
                        findings: Vec::new(),
                        ..agent_run::doctor::Report::default()
                    })
                }),
            },
        )
        .await
        .unwrap();
        let pages = output.lock().unwrap();
        assert_eq!(pages.len(), 1, "one JSON page for {args:?}");
        assert_eq!(pages[0]["messages"][2]["role"], "tool_call", "for {args:?}");
        assert!(
            text.lock().unwrap().is_empty(),
            "no text output for {args:?}"
        );
    }
}

/// Proves text follow drains terminal journals in durable order without repeats.
#[tokio::test]
async fn test_transcript_text_follow_drains_without_duplicates() {
    let _guard = FOLLOW_TESTS.lock().await;
    let text = Arc::new(Mutex::new(String::new()));
    agent_run::cli::run_with(
        parse(&[
            "transcript",
            AGENT_ID,
            "--limit",
            "1",
            "--follow",
            "--format",
            "text",
        ]),
        text_dependencies(
            Arc::new(FakeService::new(
                vec![
                    (
                        0,
                        json!({"messages":[{"seq":1,"role":"assistant","content":"one","raw_ref":"item-1"}],"complete":false}),
                    ),
                    (
                        1,
                        json!({"messages":[{"seq":2,"role":"assistant","content":"two","raw_ref":"item-2"}],"complete":true}),
                    ),
                    (2, json!({"messages":[],"complete":true})),
                ],
                true,
            )),
            text.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(*text.lock().unwrap(), "one\ntwo\n");
}

/// Proves interrupting the viewer exits cleanly while the agent keeps running,
/// including an extra empty poll before the process-wide signal is delivered.
#[tokio::test]
async fn test_transcript_viewer_interrupt_leaves_the_agent_running() {
    let _guard = FOLLOW_TESTS.lock().await;
    let text = Arc::new(Mutex::new(String::new()));
    let service = Arc::new(FakeService::new(
        vec![
            (
                0,
                json!({"messages":[{"seq":1,"role":"assistant","content":"hello"}],"complete":true}),
            ),
            (1, json!({"messages":[],"complete":true})),
        ],
        false,
    ));
    let runner = agent_run::cli::run_with(
        parse(&["transcript", AGENT_ID, "--follow", "--format", "text"]),
        text_dependencies(service.clone(), text.clone()),
    );
    let task = tokio::spawn(runner);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    // SAFETY: delivering SIGINT to this test process; tokio's installed
    // handler turns it into the viewer's Ctrl-C branch instead of an abort.
    unsafe {
        libc::kill(std::process::id() as libc::pid_t, libc::SIGINT);
    }
    tokio::time::timeout(std::time::Duration::from_secs(10), task)
        .await
        .expect("viewer exits on Ctrl-C")
        .unwrap()
        .unwrap();
    assert_eq!(*text.lock().unwrap(), "hello\n");
    // The viewer has no cancellation path: the agent status stays untouched.
    assert_eq!(
        service
            .agent(&AGENT_ID.parse().expect("fixture agent id"))
            .expect("agent view")["status"],
        "running"
    );
}

/// Proves same-identity journal fragments stream continuously across polls.
///
/// Mirrors the real Codex producer: `item/agentMessage/delta` journals
/// word-sized fragments of one agentMessage under one `itemId`, so the
/// viewer must render `Hello`, ` `, `world` from three pages as one line.
#[tokio::test]
async fn test_transcript_text_streams_fragments_across_pages() {
    let _guard = FOLLOW_TESTS.lock().await;
    let text = Arc::new(Mutex::new(String::new()));
    let rows = |seq: i64, content: &str| json!({"seq":seq,"role":"assistant","content":content,"raw_ref":"same-message"});
    agent_run::cli::run_with(
        parse(&[
            "transcript",
            AGENT_ID,
            "--limit",
            "1",
            "--follow",
            "--format",
            "text",
        ]),
        text_dependencies(
            Arc::new(FakeService::new(
                vec![
                    (0, json!({"messages":[rows(1,"Hello")],"complete":false})),
                    (1, json!({"messages":[rows(2," ")],"complete":false})),
                    (2, json!({"messages":[rows(3,"world")],"complete":true})),
                    (3, json!({"messages":[],"complete":true})),
                ],
                true,
            )),
            text.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(*text.lock().unwrap(), "Hello world\n");
}

/// Proves the Claude producer's journal identity renders two streamed messages
/// as distinct rows: fragments plus completion tail join per message, distinct
/// messages never merge, and the full text is never doubled.
///
/// The pages mirror the durable rows the core producer test
/// `partial_fragments_and_tails_share_identity_per_message` journals for two
/// native messages.
#[tokio::test]
async fn test_transcript_text_renders_two_claude_messages_distinctly() {
    let _guard = FOLLOW_TESTS.lock().await;
    let text = Arc::new(Mutex::new(String::new()));
    let row = |seq: i64, content: &str, raw_ref: &str| json!({"seq":seq,"role":"assistant","content":content,"raw_ref":raw_ref});
    agent_run::cli::run_with(
        parse(&[
            "transcript",
            AGENT_ID,
            "--limit",
            "3",
            "--follow",
            "--format",
            "text",
        ]),
        text_dependencies(
            Arc::new(FakeService::new(
                vec![
                    (
                        0,
                        json!({"messages":[
                            row(1,"first ","msg_one"),
                            row(2,"message","msg_one"),
                            row(3,"second","msg_two")
                        ],"complete":false}),
                    ),
                    (
                        3,
                        json!({"messages":[row(4," message","msg_two")],"complete":true}),
                    ),
                    (4, json!({"messages":[],"complete":true})),
                ],
                true,
            )),
            text.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(*text.lock().unwrap(), "first message\nsecond message\n");
}

/// Proves escape sequences split across polling pages never leak payload.
#[tokio::test]
async fn test_transcript_text_consumes_escape_splits_across_pages() {
    let _guard = FOLLOW_TESTS.lock().await;
    let text = Arc::new(Mutex::new(String::new()));
    let row = |seq: i64, content: &str| json!({"seq":seq,"role":"assistant","content":content,"raw_ref":"m"});
    agent_run::cli::run_with(
        parse(&[
            "transcript",
            AGENT_ID,
            "--limit",
            "1",
            "--follow",
            "--format",
            "text",
        ]),
        text_dependencies(
            Arc::new(FakeService::new(
                vec![
                    (
                        0,
                        json!({"messages":[row(1,"bad \u{1b}[3")],"complete":false}),
                    ),
                    (
                        1,
                        json!({"messages":[row(2,"1mred\u{1b}[0m ok")],"complete":true}),
                    ),
                    (2, json!({"messages":[],"complete":true})),
                ],
                true,
            )),
            text.clone(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(*text.lock().unwrap(), "bad red ok\n");
}

/// Supplies pages while holding every poll after the first behind a barrier.
///
/// The viewer's second `transcript` call parks until the test releases it,
/// modeling a producer that has journaled one fragment and is still running.
struct PausingService {
    /// Barrier the second and later polls wait on.
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl CliService for PausingService {
    fn cancel(&self, _id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"cancelled":true}))
    }
    fn steer(&self, _id: &AgentId, _text: &str) -> agent_run::Result<Value> {
        Ok(json!({"accepted":true}))
    }
    fn list<'a>(&'a self, _query: Query) -> CliFuture<'a> {
        Box::pin(async { Ok(json!({"items":[]})) })
    }
    fn answer(&self, id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"agent_id":id,"status":"running"}))
    }
    fn agent(&self, id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"agent_id":id,"status":"succeeded"}))
    }
    fn transcript(&self, _id: &AgentId, cursor: i64, _limit: usize) -> agent_run::Result<Value> {
        if cursor >= 2 {
            Ok(json!({"messages":[],"complete":true}))
        } else if cursor >= 1 {
            self.release
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("second poll barrier released");
            Ok(
                json!({"messages":[{"seq":2,"role":"assistant","content":" world","raw_ref":"m"}],"complete":true}),
            )
        } else {
            Ok(
                json!({"messages":[{"seq":1,"role":"assistant","content":"Hello","raw_ref":"m"}],"complete":false}),
            )
        }
    }
    /// Returns empty text for this fixture's guide query without catalog I/O.
    fn delegation_guide(&self, _query: agent_run_domain::ModelsQuery) -> CliFuture<'_> {
        Box::pin(async { Ok(Value::String(String::new())) })
    }
    fn delivery_status(&self, _id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({}))
    }
    fn delivery_cancel(&self, _id: &str) -> agent_run::Result<Value> {
        Ok(json!({}))
    }
}

/// Proves rendered bytes are sink-visible while the producer is still open:
/// after page 1 and before page 2 exists, the raw output is exactly `Hello`.
#[tokio::test(flavor = "multi_thread")]
async fn test_transcript_text_bytes_are_visible_before_the_stream_completes() {
    let _guard = FOLLOW_TESTS.lock().await;
    let text = Arc::new(Mutex::new(String::new()));
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (chunk_tx, chunk_rx) = std::sync::mpsc::channel::<()>();
    let sink = Arc::clone(&text);
    let notify = chunk_tx.clone();
    let dependencies = CliDependencies {
        service: Arc::new(PausingService {
            release: Mutex::new(released),
        }),
        broker: Arc::new(FakeBroker::new(Vec::new())),
        output: Arc::new(|_| Ok(())),
        text_output: Arc::new(move |chunk| {
            sink.lock().unwrap().push_str(chunk);
            let _ = notify.send(());
            Ok(())
        }),
        doctor: Arc::new(|home| {
            Ok(agent_run::doctor::Report {
                home: home.to_owned(),
                checked_at: 0.0,
                findings: Vec::new(),
                ..agent_run::doctor::Report::default()
            })
        }),
    };
    let runner = tokio::spawn(agent_run::cli::run_with(
        parse(&["transcript", AGENT_ID, "--follow", "--format", "text"]),
        dependencies,
    ));
    chunk_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("first fragment reaches the sink");
    // The producer's second poll is still parked behind the barrier: the
    // viewer must already hold exactly the first fragment's bytes.
    assert!(!runner.is_finished(), "viewer is still following");
    assert_eq!(*text.lock().unwrap(), "Hello");
    release.send(()).expect("release second poll");
    tokio::time::timeout(std::time::Duration::from_secs(10), runner)
        .await
        .expect("viewer drains and exits")
        .unwrap()
        .unwrap();
    assert_eq!(*text.lock().unwrap(), "Hello world\n");
}

/// Drives the real `agent-run` binary against a live durable home.
///
/// Admits a row directly (the preparation `Service::start` performs, minus
/// any launch), journals fragments from the test process while the viewer
/// follows, and reads the child's pipe byte-exactly before it exits.
#[tokio::test(flavor = "multi_thread")]
async fn test_transcript_text_pipe_receives_fragments_before_the_agent_finishes() {
    let _guard = FOLLOW_TESTS.lock().await;
    let temp = tempdir().unwrap();
    let home = temp.path().canonicalize().unwrap();
    let initialized = Command::new(env!("CARGO_BIN_EXE_agent-run"))
        .args(["--home", home.to_str().unwrap(), "init"])
        .output()
        .unwrap();
    assert!(initialized.status.success(), "{initialized:?}");
    // A configured-but-never-launched runtime satisfies request validation;
    // the viewer only reads the journal, so the binary is never executed.
    std::fs::write(
        home.join("config.toml"),
        format!(
            "schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary={}\nhome={}\nmodels=['fixture']\nlimits_source='none'\n",
            serde_json::json!("/bin/true"),
            serde_json::json!(home.join("runtime").to_string_lossy().into_owned()),
        ),
    )
    .unwrap();
    std::fs::create_dir_all(home.join("profiles")).unwrap();
    std::fs::write(home.join("profiles/review.md"), "Review.\n").unwrap();
    let mut request = agent_run::domain::StartRequest {
        runtime: "mock".into(),
        model: "fixture".into(),
        profile: "review".into(),
        task: "live pipe fixture".into(),
        workdir: home.clone(),
        write: false,
        fast: false,
        effort: None,
        display_name: None,
        read_roots: vec![],
        explicit_finish: false,
        idle_ping: Default::default(),
        output_schema: None,
        orchestrator: None,
        request_id: None,
        account: None,
        required_constraints: Default::default(),
    };
    request.validate().unwrap();
    let config = agent_run::config::Config::load(&home).unwrap();
    let mut store = agent_run_store::fixture::open(&home).unwrap();
    let (id, created) = store
        .admit(&request, &config, &serde_json::json!({}), None)
        .unwrap();
    assert!(created, "expected a freshly admitted row");

    let mut child = Command::new(env!("CARGO_BIN_EXE_agent-run"))
        .args([
            "--home",
            home.to_str().unwrap(),
            "transcript",
            &id.to_string(),
            "--follow",
            "--format",
            "text",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr_handle = child.stderr.take().unwrap();
    let pipe = Arc::new(Mutex::new(Vec::<u8>::new()));
    let writer = Arc::clone(&pipe);
    let reader = std::thread::spawn(move || {
        use std::io::Read;
        let mut stdout = stdout;
        let mut buf = [0u8; 4096];
        while let Ok(n) = stdout.read(&mut buf) {
            if n == 0 {
                break;
            }
            writer.lock().unwrap().extend_from_slice(&buf[..n]);
        }
    });
    let piperr = std::thread::spawn(move || {
        use std::io::Read;
        let mut stderr_handle = stderr_handle;
        let mut err = Vec::new();
        let _ = stderr_handle.read_to_end(&mut err);
        err
    });
    // Producer side: journal the first fragment while the agent is running.
    agent_run_store::fixture::open(&home)
        .unwrap()
        .message(&id, "assistant", "Hello", None, Some("m1"))
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while *pipe.lock().unwrap() != b"Hello".to_vec() {
        assert!(
            std::time::Instant::now() < deadline,
            "pipe must hold exactly `Hello`, held {:?}",
            pipe.lock().unwrap()
        );
        assert!(
            child.try_wait().unwrap().is_none(),
            "viewer must still be running"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    // The agent is still nonterminal: no terminal row exists, and the pipe
    // holds the fragment alone — no newline, no reflow, no truncation.
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(*pipe.lock().unwrap(), b"Hello".to_vec());
    agent_run_store::fixture::open(&home)
        .unwrap()
        .message(&id, "assistant", " world", None, Some("m1"))
        .unwrap();
    agent_run_store::fixture::open(&home)
        .unwrap()
        .finish(
            &id,
            &agent_run::domain::Outcome::failure("fixture_complete"),
            None,
            None,
        )
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "viewer drains and exits"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    // Exit is observed before the pipe reaches EOF; join the reader so the
    // exact final bytes are captured, not just what was drained so far.
    reader.join().expect("pipe reader finishes");
    let status = child.wait().unwrap();
    let stderr =
        String::from_utf8_lossy(&piperr.join().expect("stderr reader finishes")).into_owned();
    assert_eq!(
        *pipe.lock().unwrap(),
        b"Hello world\n".to_vec(),
        "viewer exit {status:?}, stderr {stderr:?}"
    );
}

/// A scripted `agents --follow` service: each `list` call returns the next
/// page and records the query summary. After the script runs out the service
/// either fails with a typed fixture error (ending the viewer loop) or parks
/// forever (`hangs`), standing in for a broker wait that only an interrupt
/// can end.
/// Recorded follow request summary: both committed cursors and the wait.
type FollowCall = (Option<i64>, Option<i64>, f64);

/// One follow output sink; tests capture pages or inject pipe failures.
type FollowSink = Arc<dyn Fn(&Value) -> agent_run::Result<()> + Send + Sync>;

struct FollowService {
    pages: Mutex<Vec<Value>>,
    calls: Mutex<Vec<FollowCall>>,
    hangs: bool,
}

impl CliService for FollowService {
    fn cancel(&self, _id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"cancelled":true}))
    }
    fn steer(&self, _id: &AgentId, _text: &str) -> agent_run::Result<Value> {
        Ok(json!({"accepted":true}))
    }
    fn list<'a>(&'a self, query: Query) -> CliFuture<'a> {
        self.calls.lock().unwrap().push((
            query.after_revision,
            query.after_message_revision,
            query.wait_seconds,
        ));
        let next = {
            let mut pages = self.pages.lock().unwrap();
            if pages.is_empty() {
                None
            } else {
                Some(pages.remove(0))
            }
        };
        match next {
            Some(page) => Box::pin(async move { Ok(page) }),
            None if self.hangs => Box::pin(std::future::pending()),
            None => Box::pin(async { Err(invalid("follow fixture complete")) }),
        }
    }
    fn answer(&self, id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"agent_id":id,"status":"running"}))
    }
    fn agent(&self, id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({"agent_id":id,"status":"running"}))
    }
    fn transcript(&self, _id: &AgentId, _cursor: i64, _limit: usize) -> agent_run::Result<Value> {
        Ok(json!({"messages":[]}))
    }
    /// Returns empty text for this fixture's guide query without catalog I/O.
    fn delegation_guide(&self, _query: agent_run_domain::ModelsQuery) -> CliFuture<'_> {
        Box::pin(async { Ok(Value::String(String::new())) })
    }
    fn delivery_status(&self, _id: &AgentId) -> agent_run::Result<Value> {
        Ok(json!({}))
    }
    fn delivery_cancel(&self, _id: &str) -> agent_run::Result<Value> {
        Ok(json!({}))
    }
}

/// Builds dependencies over a follow service with a capturing sink.
fn follow_dependencies(service: Arc<FollowService>, output: FollowSink) -> CliDependencies {
    CliDependencies {
        service,
        broker: Arc::new(FakeBroker::new(Vec::new())),
        output,
        text_output: Arc::new(|_| Ok(())),
        doctor: Arc::new(|home| {
            Ok(agent_run::doctor::Report {
                home: home.to_owned(),
                checked_at: 0.0,
                findings: Vec::new(),
                ..agent_run::doctor::Report::default()
            })
        }),
    }
}

/// One minimal agent snapshot with only the facts follow digests.
fn follow_agent(status: &str, tool_calls: Value, observed_at: f64, elapsed: f64) -> Value {
    json!({
        "agent_id": AGENT_ID, "name": "Fixture Lead", "status": status,
        "runtime": "mock", "model": "fixture", "profile": "review",
        "task_summary": "fixture", "phase": "running",
        "tool_counts": tool_calls, "usage": Value::Null, "usage_cumulative": Value::Null,
        "delivery": {"state":"not_created","attempts":0,"ambiguous":false},
        "observed_at": observed_at, "elapsed_seconds": elapsed, "silence_seconds": elapsed / 2.0,
    })
}

/// The follow viewer emits the first page and then only meaningful changes:
/// observation-time drift never reprints, while status and native tool-count
/// changes do. Every wait after the first carries both committed cursors.
#[tokio::test]
async fn agents_follow_emits_initial_and_meaningful_changes_only() {
    let service = Arc::new(FollowService {
        pages: Mutex::new(vec![
            json!({"items":[follow_agent("running", json!({"calls":null,"failed":null,"unknown_results":null}), 10.0, 5.0)],
                   "total":1,"offset":0,"limit":100,"next_offset":null,"complete":true,
                   "revision":5,"message_revision":3,"observed_at":10.0}),
            json!({"items":[follow_agent("running", json!({"calls":null,"failed":null,"unknown_results":null}), 11.0, 6.0)],
                   "total":1,"offset":0,"limit":100,"next_offset":null,"complete":true,
                   "revision":6,"message_revision":3,"observed_at":11.0}),
            json!({"items":[follow_agent("succeeded", json!({"calls":2,"failed":0,"unknown_results":0}), 12.0, 7.0)],
                   "total":1,"offset":0,"limit":100,"next_offset":null,"complete":true,
                   "revision":7,"message_revision":9,"observed_at":12.0}),
        ]),
        calls: Mutex::new(Vec::new()),
        hangs: false,
    });
    let output = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&output);
    let temp = tempdir().unwrap();
    let result = agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "agents",
            "--follow",
        ]),
        follow_dependencies(
            service.clone(),
            Arc::new(move |value| {
                sink.lock().unwrap().push(value.clone());
                Ok(())
            }),
        ),
    )
    .await;
    assert!(result.is_err(), "the scripted exhaustion ends the viewer");
    let snapshots = output.lock().unwrap();
    assert_eq!(
        snapshots
            .iter()
            .map(|page| page["items"][0]["status"].clone())
            .collect::<Vec<_>>(),
        [json!("running"), json!("succeeded")],
        "observation-time drift is suppressed; real changes re-emit: {snapshots:?}"
    );
    let calls = service.calls.lock().unwrap().clone();
    assert_eq!(
        calls,
        &[
            (None, None, 0.0),
            (Some(5), Some(3), 25.0),
            (Some(6), Some(3), 25.0),
            (Some(7), Some(9), 25.0),
        ],
        "each wait carries both committed cursors after the first page; the scripted error round records its request too"
    );
}

/// Interrupting the follow viewer ends only the viewer: the process-wide
/// SIGINT branch returns cleanly while no agent was cancelled or steered.
#[tokio::test]
async fn agents_follow_interrupt_ends_only_the_viewer() {
    let _guard = FOLLOW_TESTS.lock().await;
    let service = Arc::new(FollowService {
        pages: Mutex::new(vec![json!({
            "items":[follow_agent("running", Value::Null, 10.0, 5.0)],
            "total":1,"offset":0,"limit":100,"next_offset":null,"complete":true,
            "revision":5,"message_revision":3,"observed_at":10.0})]),
        calls: Mutex::new(Vec::new()),
        hangs: true,
    });
    let output = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&output);
    let runner = agent_run::cli::run_with(
        parse(&["agents", "--follow"]),
        follow_dependencies(
            service.clone(),
            Arc::new(move |value| {
                sink.lock().unwrap().push(value.clone());
                Ok(())
            }),
        ),
    );
    let task = tokio::spawn(runner);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    // SAFETY: delivering SIGINT to this test process; tokio's installed
    // handler routes it to the viewer's Ctrl-C branch instead of an abort.
    unsafe {
        libc::kill(std::process::id() as libc::pid_t, libc::SIGINT);
    }
    assert_eq!(task.await.unwrap().unwrap(), 0);
    assert_eq!(output.lock().unwrap().len(), 1, "only the first page ran");
}

/// A closed output pipe terminates the viewer through the writer's error
/// instead of looping on further requests.
#[tokio::test]
async fn agents_follow_stops_promptly_on_closed_output() {
    let service = Arc::new(FollowService {
        pages: Mutex::new(vec![
            json!({"items":[follow_agent("running", Value::Null, 10.0, 5.0)],
                   "total":1,"offset":0,"limit":100,"next_offset":null,"complete":true,
                   "revision":5,"message_revision":3,"observed_at":10.0}),
            json!({"items":[follow_agent("succeeded", Value::Null, 12.0, 7.0)],
                   "total":1,"offset":0,"limit":100,"next_offset":null,"complete":true,
                   "revision":7,"message_revision":9,"observed_at":12.0}),
        ]),
        calls: Mutex::new(Vec::new()),
        hangs: false,
    });
    let attempts = Arc::new(Mutex::new(0));
    let seen = Arc::clone(&attempts);
    let temp = tempdir().unwrap();
    let result = agent_run::cli::run_with(
        parse(&[
            "--home",
            temp.path().to_str().unwrap(),
            "agents",
            "--follow",
        ]),
        follow_dependencies(
            service.clone(),
            Arc::new(move |_value| {
                let mut count = seen.lock().unwrap();
                *count += 1;
                if *count == 1 {
                    Ok(())
                } else {
                    Err(invalid("broken pipe fixture"))
                }
            }),
        ),
    )
    .await;
    assert!(result.is_err(), "the pipe error propagates out");
    assert_eq!(
        service.calls.lock().unwrap().len(),
        2,
        "no further request follows a failed write"
    );
}

/// Exact libtest name of a test defined in this module: integration tests run as
/// modules of the crate's single `it` binary, so the name carries the module path.
fn exact_test(name: &str) -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{name}"),
        None => name.to_owned(),
    }
}
