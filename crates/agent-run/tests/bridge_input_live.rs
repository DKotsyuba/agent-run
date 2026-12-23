//! Opt-in live check of instructions that Agent Bridge delivers into a real
//! harness: a real binary and model, a disposable Run home with its own broker
//! and a private Bridge daemon. No installed service is used.
//!
//! For each harness named by the environment one worker runs twice:
//! a `steer` arrives while the model is inside a tool call and shapes the answer
//! of that same turn; after an explicit resume the worker declares a wait and a
//! second `steer` reaches it while idle. Each receipt ends delivered on the
//! `bridge` route, and the native transcript holds each instruction exactly once
//! as input, also after the resume.
//!
//! `AGENT_RUN_LIVE_BRIDGE` names a Bridge release with `bin/` and
//! `plugins/opencode/`. `AGENT_RUN_LIVE_SOCKETS` names an empty directory of at
//! most 65 bytes for the Unix sockets; without it the temporary directory is
//! used. Each harness is selected by the variable that names its binary:
//!
//! - `AGENT_RUN_LIVE_OPENCODE` (no login, free public model);
//! - `AGENT_RUN_LIVE_CLAUDE` with `AGENT_RUN_LIVE_CLAUDE_HOME`, the
//!   `CLAUDE_CONFIG_DIR` of an existing login;
//! - `AGENT_RUN_LIVE_CODEX` with `AGENT_RUN_LIVE_CODEX_HOME`, the `CODEX_HOME`
//!   of an existing login.
//!
//! `<binary variable>_MODEL` replaces the native model. The account homes are
//! only named to Agent Run; the test reads no credential file in them. Bridge
//! runs an owner only from an executable that group and others cannot write, so
//! the built `agent-run` must not be group-writable. `AGENT_RUN_LIVE_KEEP` keeps
//! the Run home for diagnosis.

use crate::{bridge_daemon::Daemon, opencode_live::Live};
use agent_run_domain::{HarnessId, domain::AgentId};
use agent_run_store::worker_input::{self, InputKind};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// Longest wait for one step that includes model turns.
const STEP: Duration = Duration::from_secs(300);
/// Pause after which something that must not happen is taken not to happen.
const QUIET: Duration = Duration::from_secs(8);

/// One harness named by the environment.
struct Target {
    /// Harness under test.
    harness: HarnessId,
    /// Its real binary.
    binary: PathBuf,
    /// Native model of the check.
    model: String,
    /// Effort the start asks for.
    effort: Option<&'static str>,
    /// Login directory of an existing account.
    account_home: Option<PathBuf>,
}

/// A path named by an environment variable.
fn named(variable: &str) -> Option<PathBuf> {
    std::env::var_os(variable).map(PathBuf::from)
}

/// Every harness the environment selects.
fn targets() -> Vec<Target> {
    [
        (
            HarnessId::OpenCode,
            "AGENT_RUN_LIVE_OPENCODE",
            "opencode/deepseek-v4.1-flash-free",
            None,
            None,
        ),
        (
            HarnessId::ClaudeCode,
            "AGENT_RUN_LIVE_CLAUDE",
            "claude-haiku-5-5",
            Some("low"),
            Some("AGENT_RUN_LIVE_CLAUDE_HOME"),
        ),
        (
            HarnessId::Codex,
            "AGENT_RUN_LIVE_CODEX",
            "gpt-6-luna",
            Some("low"),
            Some("AGENT_RUN_LIVE_CODEX_HOME"),
        ),
    ]
    .into_iter()
    .filter_map(|(harness, variable, model, effort, home)| {
        let binary = named(variable)?;
        Some(Target {
            harness,
            binary,
            model: std::env::var(format!("{variable}_MODEL")).unwrap_or_else(|_| model.into()),
            effort,
            account_home: home.map(|home| {
                named(home)
                    .unwrap_or_else(|| panic!("{variable} needs {home}"))
                    .canonicalize()
                    .unwrap()
            }),
        })
    })
    .collect()
}

/// A path as a TOML string.
fn quoted(path: &Path) -> String {
    toml::Value::String(path.to_string_lossy().into_owned()).to_string()
}

/// The disposable home's configuration with `worker_input = "bridge"`.
fn configuration(target: &Target, home: &Path, daemon: &Daemon, release: &Path) -> String {
    let selected = target.harness.as_str();
    let hook = daemon.binaries.join("bridge-hook");
    let channel = quoted(&daemon.channel());
    let mut config = String::from("schema_version=2\n");
    for id in ["codex", "claude-code", "opencode"] {
        let binary = if id == selected {
            quoted(&target.binary)
        } else {
            "'/bin/false'".into()
        };
        config += &format!(
            "[harnesses.{id}]\nbinary={binary}\nhome={}\nenvironment='bridge'\n",
            quoted(&home.join(id))
        );
        // OpenCode registers through the Bridge plugin instead of hooks.
        if id == selected && id != "opencode" {
            let hooks = [
                "SessionStart",
                "UserPromptSubmit",
                "PreToolUse",
                "PostToolUse",
                "Stop",
                "SessionEnd",
            ]
            .map(|event| {
                format!(
                    "{{event='{event}',command=[{},{channel},'{id}']}}",
                    quoted(&hook)
                )
            })
            .join(",");
            config += &format!("hooks=[{hooks}]\n");
        }
    }
    let family = match target.harness {
        HarnessId::OpenCode => "opencode",
        HarnessId::ClaudeCode => "anthropic",
        HarnessId::Codex => "openai",
    };
    let efforts = target.effort.map_or_else(String::new, |effort| {
        format!("allowed_params={{effort=['{effort}']}}\n")
    });
    config += &format!(
        "[providers.live]\nharness='{selected}'\nconnection={{kind='native'}}\nauth_family='{family}'\nlimits_source='none'\n\
         [[providers.live.models]]\nid='live'\nnative_model={model}\n{efforts}\
         [[providers.live.bindings]]\nlabel='check'\naccount='acct-live'\n\
         [memory_brief]\nenabled=false\n{delivery}worker_input='bridge'\n",
        model = toml::Value::String(target.model.clone()),
        delivery = daemon.delivery_config(),
    );
    if target.harness == HarnessId::OpenCode {
        config += &format!(
            "[delivery.bridge.opencode_plugin]\npackage={}\nhook_command={}\n",
            quoted(&release.join("plugins/opencode")),
            quoted(&hook)
        );
    }
    config += &format!(
        "[environments.bridge.variables]\nBRIDGE_NATIVE_OWNER_CHANNEL={channel}\nBRIDGE_NATIVE_OWNER_DIRECTORY={}\n",
        quoted(&daemon.sockets.join("o"))
    );
    config
}

/// Every file below `root`, following directory links once.
fn files(root: &Path) -> Vec<PathBuf> {
    let (mut pending, mut seen, mut found) = (vec![root.to_owned()], HashSet::new(), Vec::new());
    while let Some(directory) = pending.pop() {
        let Ok(canonical) = directory.canonicalize() else {
            continue;
        };
        if !seen.insert(canonical) {
            continue;
        }
        for entry in std::fs::read_dir(&directory)
            .into_iter()
            .flatten()
            .flatten()
        {
            if entry.path().is_dir() {
                pending.push(entry.path());
            } else {
                found.push(entry.path());
            }
        }
    }
    found
}

/// The text of one Claude Code or Codex journal record that was input to the
/// model, or `None` for output and bookkeeping records.
fn journal_input(harness: HarnessId, record: &Value) -> Option<String> {
    let texts = |content: &Value| match content.as_str() {
        Some(text) => text.to_owned(),
        None => content
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
    };
    match harness {
        HarnessId::ClaudeCode => match record["type"].as_str()? {
            "user" => Some(texts(&record["message"]["content"])),
            // Queued input and hook context reach the model as attachments.
            "attachment" => Some(record["attachment"].to_string()),
            _ => None,
        },
        _ => {
            let payload = &record["payload"];
            (record["type"] == "response_item"
                && payload["type"] == "message"
                && payload["role"] != "assistant")
                .then(|| texts(&payload["content"]))
        }
    }
}

/// One harness under check. The broker stops before the Bridge daemon.
struct Check {
    /// Disposable Run home and broker.
    live: Live,
    /// Private Bridge.
    daemon: Daemon,
    /// Harness under test.
    target: Target,
    /// The workers' directory, outside the Run home.
    work: tempfile::TempDir,
}

impl Check {
    /// Starts the private daemon, the home and its broker.
    fn new(release: &Path, target: Target) -> Self {
        let owner = Path::new(env!("CARGO_BIN_EXE_agent-run"));
        assert_eq!(
            std::fs::metadata(owner).unwrap().mode() & 0o022,
            0,
            "Bridge refuses a group-writable owner; run: chmod go-w {}",
            owner.display()
        );
        let daemon = Daemon::start(
            release.join("bin"),
            named("AGENT_RUN_LIVE_SOCKETS"),
            &InputKind::ALL.map(InputKind::event_kind),
            None,
        );
        // The owner socket is `<sockets>/o/<32 hex>/o.sock`.
        assert!(
            daemon.sockets.join("o").as_os_str().len() + 40 <= 107,
            "Unix socket paths are too long below {}; set AGENT_RUN_LIVE_SOCKETS to a shorter directory",
            daemon.sockets.display()
        );
        let mut live = Live::init();
        if let Some(account) = &target.account_home {
            let variable = if target.harness == HarnessId::Codex {
                "CODEX_HOME"
            } else {
                "CLAUDE_CONFIG_DIR"
            };
            live.env.push((variable, account.clone().into_os_string()));
        }
        let (family, reference) = match target.harness {
            HarnessId::OpenCode => ("opencode", "native:opencode"),
            HarnessId::ClaudeCode => ("anthropic", "native:claude-code"),
            HarnessId::Codex => ("openai", "native:codex"),
        };
        let config = configuration(&target, &live.home, &daemon, release);
        live.provision(
            &config,
            (
                "check",
                "+++\nrevision = \"1\"\nwrite = true\nnetwork = false\nallow_external_read_roots = false\nskills = []\nmcp = []\nrequired_constraints = []\n+++\nYou are a check worker. Follow the task and every later instruction of the orchestrator literally. Keep replies short.\n",
            ),
            ["acct-live", family, reference],
        );
        Self {
            live,
            daemon,
            target,
            work: tempfile::tempdir().unwrap(),
        }
    }

    /// Starts the first worker.
    fn start(&self, task: &str) -> String {
        let mut args = vec![
            "start",
            "--provider",
            "live",
            "--model",
            "live",
            "--profile",
            "check",
            "--workdir",
            self.work.path().to_str().unwrap(),
            "--task",
            task,
        ];
        if let Some(effort) = self.target.effort {
            args.extend(["--effort", effort]);
        }
        self.live.cli(&args)["agent_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// The first column of every row that `sql` selects for one execution.
    fn column(&self, sql: &str, id: &str) -> Vec<String> {
        let store = self.live.store();
        let mut statement = store.prepare(sql).unwrap();
        statement
            .query_map([id], |row| row.get::<_, Option<String>>(0))
            .unwrap()
            .filter_map(Result::unwrap)
            .collect()
    }

    /// Everything that explains a failed step.
    fn evidence(&self, id: &str) -> String {
        format!(
            "\nanswer: {}\nevents: {:?}\nturns: {:?}\ncommands: {:?}\nbroker: {}\nbridge: {}",
            self.live.answer(id),
            self.live.events(id),
            self.column(
                "SELECT data_json FROM events WHERE agent_id=? AND kind='worker_turn_phase_v1' ORDER BY seq",
                id
            ),
            self.column(
                "SELECT id||' '||kind||' '||state||' '||COALESCE(result_json,'')||' '||payload_json FROM commands WHERE agent_id=?",
                id
            ),
            std::fs::read_to_string(self.live.home.join("broker-live.stderr")).unwrap_or_default(),
            self.daemon.log(),
        )
    }

    /// Polls a condition of one execution.
    fn until(&self, what: &str, id: &str, mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + STEP;
        while !ready() {
            let status = self.live.answer(id)["status"].clone();
            assert!(
                Instant::now() < deadline
                    && !matches!(
                        status.as_str(),
                        Some("succeeded" | "failed" | "cancelled" | "lost")
                    ),
                "did not reach {what} ({status}): {}",
                self.evidence(id)
            );
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    /// Sends one `steer` and returns its command.
    fn steer(&self, id: &str, text: &str) -> i64 {
        let receipt = self.live.cli(&["steer", id, "--text", text]);
        eprintln!("steer receipt at enqueue: {receipt}");
        receipt["command_id"]
            .as_i64()
            .unwrap_or_else(|| panic!("no command in {receipt}"))
    }

    /// Current receipt of one command.
    fn receipt(&self, id: &str, command: i64) -> Value {
        let execution: AgentId = id.parse().unwrap();
        worker_input::receipt(&self.live.store(), &execution, command).unwrap()
    }

    /// Waits for a delivered receipt on the `bridge` route.
    fn delivered(&self, id: &str, command: i64) -> Value {
        let deadline = Instant::now() + STEP;
        let receipt = loop {
            let receipt = self.receipt(id, command);
            if !receipt["result"].is_null() {
                break receipt;
            }
            assert!(
                Instant::now() < deadline,
                "steer stayed open: {receipt} {}",
                self.evidence(id)
            );
            std::thread::sleep(Duration::from_millis(100));
        };
        eprintln!("steer receipt at end: {receipt}");
        // Only a write of the carrier records a native protocol.
        assert!(
            receipt["state"] == "completed"
                && receipt["route"] == "bridge"
                && receipt["result"]["accepted"] == true
                && receipt["result"]["protocol"].is_string(),
            "not delivered through Bridge: {receipt} {}",
            self.evidence(id)
        );
        receipt
    }

    /// Waits for success and returns the answer text.
    fn succeeded(&self, id: &str) -> String {
        let answer = self.live.terminal(id, STEP);
        assert_eq!(answer["status"], "succeeded", "{}", self.evidence(id));
        answer["content"].as_str().unwrap_or_default().trim().into()
    }

    /// Waits until Bridge confirmed that it closed an ended execution's scope.
    fn until_retired(&self, id: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self
            .live
            .events(id)
            .iter()
            .any(|kind| kind == worker_input::SCOPE_RETIRED_EVENT)
        {
            assert!(
                Instant::now() < deadline,
                "scope stayed open: {}",
                self.evidence(id)
            );
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    /// The native session of one execution.
    fn session(&self, id: &str) -> String {
        self.column("SELECT runtime_session_id FROM agents WHERE id=?", id)
            .pop()
            .expect("native session")
    }

    /// The harness's own transcript of `session` and the text of every record in
    /// it that was input to the model.
    fn native_inputs(&self, session: &str) -> (PathBuf, Vec<String>) {
        if self.target.harness == HarnessId::OpenCode {
            return files(&self.live.home.join("opencode"))
                .into_iter()
                .filter(|path| path.extension().is_some_and(|extension| extension == "db"))
                .filter_map(|path| {
                    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
                    let database = rusqlite::Connection::open_with_flags(&path, flags).ok()?;
                    let mut statement = database
                        .prepare("SELECT type||' '||data FROM session_message WHERE session_id=? AND type<>'assistant' ORDER BY seq")
                        .ok()?;
                    let rows = statement
                        .query_map([session], |row| row.get::<_, String>(0))
                        .ok()?
                        .collect::<Result<Vec<_>, _>>()
                        .ok()?;
                    Some((path.clone(), rows))
                })
                .max_by_key(|(_, rows)| rows.len())
                .filter(|(_, rows)| !rows.is_empty())
                .expect("OpenCode session database");
        }
        let root = match (&self.target.account_home, self.target.harness) {
            (Some(account), HarnessId::ClaudeCode) => account.join("projects"),
            // The Codex home of a run is below the disposable Run home.
            _ => self.live.home.clone(),
        };
        let path = files(&root)
            .into_iter()
            .find(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.ends_with(&format!("{session}.jsonl")))
            })
            .unwrap_or_else(|| panic!("no transcript of {session} below {}", root.display()));
        let inputs = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .filter_map(|record| journal_input(self.target.harness, &record))
            .collect();
        (path, inputs)
    }

    /// Asserts that the session took `nonce` as input exactly once and prints
    /// the records that carry it.
    fn taken_once(&self, when: &str, session: &str, nonce: &str) {
        let (path, inputs) = self.native_inputs(session);
        let carrying: Vec<&String> = inputs.iter().filter(|text| text.contains(nonce)).collect();
        let count: usize = carrying
            .iter()
            .map(|text| text.matches(nonce).count())
            .sum();
        eprintln!(
            "{when}: {nonce} appears {count} time(s) in {} input records of {}:",
            inputs.len(),
            path.display()
        );
        for text in &carrying {
            eprintln!("  | {}", text.chars().take(1_000).collect::<String>());
        }
        assert_eq!(count, 1, "{when}: {nonce} in {carrying:#?}");
    }
}

/// A marker that only one instruction carries.
fn nonce(name: &str) -> String {
    format!(
        "NONCE-{name}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

/// The whole check of one harness.
fn check(release: &Path, target: Target) {
    let name = target.harness.as_str();
    eprintln!(
        "live {name}: binary {}, model {}",
        target.binary.display(),
        target.model
    );
    let check = Check::new(release, target);
    let (during, idle) = (nonce("DURING"), nonce("IDLE"));

    // A steer while the model is inside a tool call.
    let first = check.start(
        "Use your shell tool to run exactly this command once and wait until it has finished: \
         touch tool-started; sleep 30; touch tool-finished\n\
         After it has returned, call the agent_run_worker finish tool with summary exactly NONE, \
         unless the orchestrator has sent you a later instruction; then follow that instruction.",
    );
    eprintln!("live {name}: execution {first}");
    let work = check.work.path();
    check.until("the tool call", &first, || {
        work.join("tool-started").exists()
    });
    let command = check.steer(
        &first,
        &format!(
            "When you call finish, set the summary to exactly {during} instead of NONE. Do not run another command."
        ),
    );
    check.delivered(&first, command);
    assert!(
        !work.join("tool-finished").exists(),
        "the steer was written only after the tool call: {}",
        check.evidence(&first)
    );
    // The answer may also list checks, so only the summary paragraph counts.
    assert!(
        check
            .succeeded(&first)
            .split("\n\n")
            .any(|paragraph| paragraph == during),
        "{}",
        check.evidence(&first)
    );
    assert!(
        work.join("tool-finished").exists(),
        "the steer cut the tool call short: {}",
        check.evidence(&first)
    );
    // The worker was never idle, so the answer belongs to the turn that was
    // running when the steer arrived.
    let turns = check.column(
        "SELECT data_json FROM events WHERE agent_id=? AND kind='worker_turn_phase_v1'",
        &first,
    );
    assert!(!turns.iter().any(|turn| turn.contains("idle")), "{turns:?}");
    let session = check.session(&first);
    check.taken_once("after the first execution", &session, &during);
    eprintln!("live {name}: PASS steer during a tool call reached the same turn");

    // A steer to the resumed worker while it waits for an event.
    check.live.cli(&[
        "resume",
        &first,
        "--task",
        "Do not call finish yet. Call the agent_run_worker wait tool with reason exactly \
         `orchestrator instruction` and timeout_seconds 600, then end your turn without writing \
         anything else. The orchestrator will send an instruction; follow it.",
    ]);
    let second = check.live.child_of(&first);
    eprintln!("live {name}: resumed execution {second}");
    check.until("the native resume", &second, || {
        let events = check.live.events(&second);
        events.iter().any(|kind| kind == "native_resume_accepted")
    });
    let phase = || {
        check
            .live
            .store()
            .query_row(
                "SELECT l.phase FROM worker_lifecycle l JOIN attempts t ON t.id=l.attempt_id \
                 WHERE t.agent_id=? ORDER BY t.number DESC LIMIT 1",
                [&second],
                |row| row.get::<_, String>(0),
            )
            .unwrap_or_default()
    };
    let waiting = || {
        phase() == "idle"
            && check
                .live
                .events(&second)
                .iter()
                .any(|kind| kind == "worker_wait_v1")
    };
    check.until("an idle waiting worker", &second, || {
        // A turn may still be between its tool result and its end.
        waiting() && {
            std::thread::sleep(Duration::from_secs(3));
            waiting()
        }
    });
    let command = check.steer(
        &second,
        &format!("Call the agent_run_worker finish tool now with summary exactly {idle}."),
    );
    check.delivered(&second, command);
    // The answer may also list checks, so only the summary paragraph counts.
    assert!(
        check
            .succeeded(&second)
            .split("\n\n")
            .any(|paragraph| paragraph == idle),
        "{}",
        check.evidence(&second)
    );
    assert_eq!(
        check.session(&second),
        session,
        "resume changed the session"
    );
    eprintln!("live {name}: PASS steer reached the idle waiting worker");

    // Nothing of an earlier execution is delivered again.
    for id in [&first, &second] {
        check.until_retired(id);
        assert_eq!(
            check
                .column(
                    "SELECT CAST(id AS TEXT) FROM commands WHERE agent_id=? AND kind='steer'",
                    id
                )
                .len(),
            1
        );
    }
    std::thread::sleep(QUIET);
    check.taken_once("after the resume", &session, &during);
    check.taken_once("after the resume", &session, &idle);
    eprintln!("live {name}: PASS each instruction was input once; scopes are closed");
    eprintln!(
        "live {name}: {}",
        json!({"executions":[first, second], "session":session})
    );
}

/// Every selected harness takes each instruction through Bridge exactly once.
#[test]
#[ignore = "live check; needs Bridge binaries, a harness binary and model use"]
fn bridge_delivers_instructions_into_a_real_harness() {
    let release = named("AGENT_RUN_LIVE_BRIDGE")
        .expect("AGENT_RUN_LIVE_BRIDGE names a Bridge release")
        .canonicalize()
        .unwrap();
    let targets = targets();
    assert!(
        !targets.is_empty(),
        "name a harness: AGENT_RUN_LIVE_OPENCODE, AGENT_RUN_LIVE_CLAUDE or AGENT_RUN_LIVE_CODEX"
    );
    for target in targets {
        check(&release, target);
    }
}
