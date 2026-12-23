//! Opt-in live check of instructions that Agent Bridge delivers into a real
//! harness: a real binary and model, a disposable Run home with its own broker
//! and a private Bridge daemon. No installed service is used.
//!
//! `AGENT_RUN_LIVE_SCENARIOS` is a comma-separated list, or `all` for every
//! scenario the harness can cause; the default is `steer`. Each scenario has its
//! own home and daemon. In every one the instruction reaches the model once, its
//! receipt ends delivered on the `bridge` route, and the native session, which a
//! later execution shares, holds it exactly once as input.
//!
//! - `steer`: during a tool call, then to an idle waiting worker after a resume;
//! - `restart`: the warning of a planned service restart, then recovery, which
//!   resumes the worker;
//! - `wait`: the result of a declared wait;
//! - `health`: a health ping of `--idle-ping recover`, after the five minutes of
//!   idle grace;
//! - `bridge-down`: a `steer` while Bridge is stopped stays `pending` with
//!   `bridge_unavailable`, is not written, and arrives once after its return;
//! - `held-resume`: a wait result that Bridge still holds when its execution is
//!   cancelled never reaches the resumed execution;
//! - `process`, `native-job`: a watched process exit and a native background
//!   job result. Only Codex has the two sources.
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
use agent_run::transport::socket::BrokerClient;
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
pub(crate) const STEP: Duration = Duration::from_secs(300);
/// Pause after which something that must not happen is taken not to happen.
const QUIET: Duration = Duration::from_secs(8);

/// One harness named by the environment.
pub(crate) struct Target {
    /// Harness under test.
    pub(crate) harness: HarnessId,
    /// Its real binary.
    pub(crate) binary: PathBuf,
    /// Native model of the check.
    pub(crate) model: String,
    /// Effort the start asks for.
    effort: Option<&'static str>,
    /// Login directory of an existing account.
    account_home: Option<PathBuf>,
}

/// A path named by an environment variable.
pub(crate) fn named(variable: &str) -> Option<PathBuf> {
    std::env::var_os(variable).map(PathBuf::from)
}

/// Every harness the environment selects.
pub(crate) fn targets() -> Vec<Target> {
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
pub(crate) struct Check {
    /// Disposable Run home and broker.
    pub(crate) live: Live,
    /// Private Bridge.
    pub(crate) daemon: Daemon,
    /// Harness under test.
    target: Target,
    /// The workers' directory, outside the Run home.
    pub(crate) work: tempfile::TempDir,
}

impl Check {
    /// Starts the private daemon, the home and its broker.
    fn new(release: &Path, target: Target) -> Self {
        let daemon = Daemon::start(
            release.join("bin"),
            named("AGENT_RUN_LIVE_SOCKETS"),
            &InputKind::ALL.map(InputKind::event_kind),
            None,
        );
        Self::on(release, target, daemon, |_| {})
    }

    /// Provisions the home and its broker on a started private daemon. `edit`
    /// changes the generated configuration before it is written.
    pub(crate) fn on(
        release: &Path,
        target: Target,
        daemon: Daemon,
        edit: impl FnOnce(&mut toml::Table),
    ) -> Self {
        let owner = Path::new(env!("CARGO_BIN_EXE_agent-run"));
        assert_eq!(
            std::fs::metadata(owner).unwrap().mode() & 0o022,
            0,
            "Bridge refuses a group-writable owner; run: chmod go-w {}",
            owner.display()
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
        let mut config: toml::Table =
            toml::from_str(&configuration(&target, &live.home, &daemon, release)).unwrap();
        edit(&mut config);
        let config = toml::to_string(&config).unwrap();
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
    pub(crate) fn start(&self, task: &str, extra: &[&str]) -> String {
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
        args.extend_from_slice(extra);
        self.live.cli(&args)["agent_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// The first column of every row that `sql` selects for one execution.
    pub(crate) fn column(&self, sql: &str, id: &str) -> Vec<String> {
        let store = self.live.store();
        let mut statement = store.prepare(sql).unwrap();
        statement
            .query_map([id], |row| row.get::<_, Option<String>>(0))
            .unwrap()
            .filter_map(Result::unwrap)
            .collect()
    }

    /// Everything that explains a failed step.
    pub(crate) fn evidence(&self, id: &str) -> String {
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
    pub(crate) fn until(&self, what: &str, id: &str, mut ready: impl FnMut() -> bool) {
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
    pub(crate) fn steer(&self, id: &str, text: &str) -> i64 {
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

    /// Waits for the end of an instruction.
    fn ended(&self, id: &str, command: i64) -> Value {
        let deadline = Instant::now() + STEP;
        loop {
            let receipt = self.receipt(id, command);
            if !receipt["result"].is_null() {
                eprintln!("receipt at end: {receipt}");
                return receipt;
            }
            assert!(
                Instant::now() < deadline,
                "instruction stayed open: {receipt} {}",
                self.evidence(id)
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Waits for a delivered receipt on the `bridge` route.
    pub(crate) fn delivered(&self, id: &str, command: i64) -> Value {
        let receipt = self.ended(id, command);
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
    pub(crate) fn succeeded(&self, id: &str) -> String {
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

    /// The commands of one execution that Bridge took as `kind`.
    fn commands_of(&self, id: &str, kind: InputKind) -> Vec<i64> {
        let kind = serde_json::to_value(kind).unwrap();
        let sql = format!(
            "SELECT CAST(id AS TEXT) FROM commands WHERE agent_id=? \
             AND json_extract(payload_json,'$.bridge.kind')={} ORDER BY id",
            kind.to_string().replace('"', "'")
        );
        self.column(&sql, id)
            .iter()
            .map(|id| id.parse().unwrap())
            .collect()
    }

    /// Waits until the service queued an instruction of `kind` and returns it.
    fn queued(&self, id: &str, kind: InputKind, limit: Duration) -> i64 {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(command) = self.commands_of(id, kind).first() {
                return *command;
            }
            assert!(
                Instant::now() < deadline
                    && !matches!(
                        self.live.answer(id)["status"].as_str(),
                        Some("succeeded" | "failed" | "cancelled" | "lost")
                    ),
                "no {kind:?} instruction: {}",
                self.evidence(id)
            );
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    /// One field of the event an instruction froze for Bridge.
    fn frozen(&self, command: i64, field: &str) -> String {
        self.live
            .store()
            .query_row(
                &format!(
                    "SELECT CAST(json_extract(payload_json,'$.bridge.{field}') AS TEXT) \
                     FROM commands WHERE id=?"
                ),
                [command],
                |row| row.get::<_, Option<String>>(0),
            )
            .unwrap()
            .unwrap_or_default()
    }

    /// The line of an instruction's text that starts with `prefix`, which names
    /// this one instruction among all inputs of the session.
    fn line(&self, command: i64, prefix: &str) -> String {
        let text = self.frozen(command, "text");
        text.lines()
            .find_map(|line| line.find(prefix).map(|at| line[at..].to_owned()))
            .unwrap_or_else(|| panic!("no `{prefix}` in {text:?}"))
    }

    /// Resumes a finished execution and returns the later one once it succeeded.
    fn later(&self, id: &str) -> String {
        self.live.cli(&[
            "resume",
            id,
            "--task",
            "Call the agent_run_worker finish tool now with summary exactly LATER.",
        ]);
        let child = self.live.child_of(id);
        eprintln!("resumed execution {child}");
        self.succeeded(&child);
        child
    }

    /// The end of every scenario: both executions' scopes are closed, the later
    /// one has no instruction of `kind`, and the session still holds `marker`
    /// `count` times.
    fn settled(&self, first: &str, later: &str, kind: InputKind, marker: &str, count: usize) {
        self.until_retired(first);
        assert_eq!(
            self.commands_of(later, kind),
            Vec::<i64>::new(),
            "{}",
            self.evidence(later)
        );
        std::thread::sleep(QUIET);
        let session = self.session(first);
        assert_eq!(self.session(later), session, "resume changed the session");
        self.taken("after the later execution", &session, marker, count);
    }

    /// Waits for a phase of the planned restart.
    fn until_phase(&self, phase: &str, id: &str, status: &dyn Fn() -> Value) {
        let deadline = Instant::now() + STEP;
        while status() != phase {
            assert!(
                Instant::now() < deadline,
                "restart did not reach {phase} ({}): {}",
                status(),
                self.evidence(id)
            );
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    /// The native session of one execution.
    pub(crate) fn session(&self, id: &str) -> String {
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

    /// Asserts that the session took `nonce` as input exactly once.
    fn taken_once(&self, when: &str, session: &str, nonce: &str) {
        self.taken(when, session, nonce, 1);
    }

    /// Asserts how often the session took `nonce` as input and prints the
    /// records that carry it.
    fn taken(&self, when: &str, session: &str, nonce: &str, expected: usize) {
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
        assert_eq!(count, expected, "{when}: {nonce} in {carrying:#?}");
    }
}

/// A marker that only one instruction carries.
pub(crate) fn nonce(name: &str) -> String {
    format!(
        "NONCE-{name}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

/// A `steer` into a running turn and, after a resume, into an idle worker.
fn steer(check: &mut Check) {
    let name = check.target.harness.as_str();
    let (during, idle) = (nonce("DURING"), nonce("IDLE"));

    // A steer while the model is inside a tool call.
    let first = check.start(
        "Use your shell tool to run exactly this command once and wait until it has finished: \
         touch tool-started; sleep 30; touch tool-finished\n\
         After it has returned, call the agent_run_worker finish tool with summary exactly NONE, \
         unless the orchestrator has sent you a later instruction; then follow that instruction.",
        &[],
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

/// The warning of a planned restart, then the recovery that resumes the worker.
fn restart(check: &mut Check) {
    let first = check.start(
        "Use your shell tool to run exactly this command once and wait until it has finished: \
         touch tool-started; sleep 15; touch tool-finished\n\
         After it has returned, call the agent_run_worker finish tool with summary exactly DONE, \
         unless the orchestrator has sent you a later instruction; then follow that instruction. \
         If this task is later resumed after a restart, call finish with summary exactly RESUMED \
         without running any command.",
        &[],
    );
    eprintln!("execution {first}");
    let work = check.work.path();
    check.until("the tool call", &first, || {
        work.join("tool-started").exists()
    });
    // The request the `restart` command sends before it calls a service manager.
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = BrokerClient::new(check.live.home.join("api.sock"));
    let call = |method: &str, params: Value| {
        runtime
            .block_on(broker.call(method, Some(params)))
            .unwrap_or_else(|error| panic!("{method}: {error}"))
    };
    let id = call("_service_restart_begin", json!({"request_id":"live-check"}))["restart_id"]
        .as_i64()
        .unwrap();
    let command = check.queued(&first, InputKind::Restart, STEP);
    check.delivered(&first, command);
    // The answer of a restarting run stays open, so the restart's own phase
    // tells that the worker stopped.
    let status = || call("_service_restart_status", json!({"restart_id":id}))["phase"].clone();
    check.until_phase("ready", &first, &status);
    let marker = "Agent Run is preparing to restart.";
    check.taken_once("after the first execution", &check.session(&first), marker);
    // Recovery as after a failed service manager: the same broker resumes.
    call("_service_restart_failed", json!({"restart_id":id}));
    let later = check.live.child_of(&first);
    eprintln!("resumed execution {later}");
    check.succeeded(&later);
    check.until_phase("complete", &later, &status);
    check.settled(&first, &later, InputKind::Restart, marker, 1);
}

/// Delivers the instruction of `kind` that `task` causes, then resumes.
///
/// `marker` is the start of the line of its text that names this instruction.
fn caused(
    check: &mut Check,
    kind: InputKind,
    task: &str,
    extra: &[&str],
    limit: Duration,
    marker: &str,
) -> String {
    let first = check.start(task, extra);
    eprintln!("execution {first}");
    let command = check.queued(&first, kind, limit);
    check.delivered(&first, command);
    let marker = check.line(command, marker);
    check.succeeded(&first);
    assert_eq!(check.commands_of(&first, kind), [command]);
    check.taken_once("after the first execution", &check.session(&first), &marker);
    let later = check.later(&first);
    check.settled(&first, &later, kind, &marker, 1);
    first
}

/// The result of a declared wait reaches the idle worker.
fn wait(check: &mut Check) {
    let reason = nonce("WAIT");
    let task = format!(
        "Call the agent_run_worker wait tool with reason exactly {reason} and timeout_seconds 20, \
         then end your turn without writing anything else and without calling finish. When you \
         are told that the wait ended, call the agent_run_worker finish tool with summary exactly DONE."
    );
    caused(
        check,
        InputKind::Wait,
        &task,
        &[],
        STEP,
        &format!("You were waiting for: {reason}"),
    );
}

/// A health ping reaches a worker that stays idle without a wait source.
fn health(check: &mut Check) {
    let first = caused(
        check,
        InputKind::Health,
        "Reply with the single word READY and end your turn. Do not call finish, wait or any other \
         tool now. If you later receive an agent-run health challenge, call the agent_run_worker \
         health_reply tool with its ping_id and state working, then call finish with summary exactly DONE.",
        &["--idle-ping", "recover"],
        // The ping is due after five minutes of idleness.
        STEP * 3,
        "Health challenge ",
    );
    eprintln!("health events: {:?}", check.live.events(&first));
}

/// The exit of a process the worker registered with `watch_process`.
fn process(check: &mut Check) {
    caused(
        check,
        InputKind::Process,
        "Start the command `sleep 40` with your shell tool so that it keeps running after the call \
         returns (a short yield time), and find its PID. Register that PID with the \
         agent_run_worker watch_process tool, then end your turn without polling and without \
         calling finish. When you are told that the process completed, call finish with summary \
         exactly DONE.",
        &[],
        STEP,
        "Watch: ",
    );
}

/// The result of a background command that ends after its turn.
fn native_job(check: &mut Check) {
    let output = nonce("JOB");
    let task = format!(
        "Run `sleep 30; echo {output}` with your shell tool once, with a yield time of one second \
         so that the call returns while the command still runs. Then end your turn at once, \
         without polling and without calling finish. When you are told that the job completed, \
         call the agent_run_worker finish tool with summary exactly DONE."
    );
    caused(
        check,
        InputKind::NativeJob,
        &task,
        &[],
        STEP,
        "agent-run/native-job-completed",
    );
}

/// A `steer` while Bridge is stopped waits, then arrives once.
fn bridge_down(check: &mut Check) {
    let down = nonce("DOWN");
    let first = check.start(
        "Use your shell tool to run exactly this command once and wait until it has finished: \
         touch tool-started; sleep 60; touch tool-finished\n\
         After it has returned, call the agent_run_worker finish tool with summary exactly NONE, \
         unless the orchestrator has sent you a later instruction; then follow that instruction.",
        &[],
    );
    eprintln!("execution {first}");
    let work = check.work.path().to_owned();
    check.until("the tool call", &first, || {
        work.join("tool-started").exists()
    });
    check.daemon.stop();
    let command = check.steer(
        &first,
        &format!("When you call finish, set the summary to exactly {down} instead of NONE."),
    );
    check.until("the outage", &first, || {
        check.receipt(&first, command)["waiting"] == "bridge_unavailable"
    });
    std::thread::sleep(QUIET);
    let receipt = check.receipt(&first, command);
    eprintln!("steer receipt while Bridge is stopped: {receipt}");
    assert!(
        receipt["state"] == "pending"
            && receipt["result"].is_null()
            && receipt["waiting"] == "bridge_unavailable",
        "{receipt} {}",
        check.evidence(&first)
    );
    let session = check.session(&first);
    check.taken("while Bridge is stopped", &session, &down, 0);
    check.daemon.restart();
    check.delivered(&first, command);
    assert!(
        check
            .succeeded(&first)
            .split("\n\n")
            .any(|paragraph| paragraph == down),
        "{}",
        check.evidence(&first)
    );
    check.taken_once("after Bridge returned", &session, &down);
    let later = check.later(&first);
    check.settled(&first, &later, InputKind::Steer, &down, 1);
}

/// A wait result that Bridge holds for a busy worker stays with its execution.
fn held_resume(check: &mut Check) {
    let reason = nonce("HELD");
    let task = format!(
        "First call the agent_run_worker wait tool with reason exactly {reason} and \
         timeout_seconds 5. Do not end your turn after it: at once use your shell tool to run \
         exactly `touch tool-started; sleep 90` and wait until it has finished. Then call the \
         agent_run_worker finish tool with summary exactly DONE."
    );
    let first = check.start(&task, &[]);
    eprintln!("execution {first}");
    let command = check.queued(&first, InputKind::Wait, STEP);
    check.until("custody at Bridge", &first, || {
        check.frozen(command, "delivery.accepted") == "1"
    });
    std::thread::sleep(QUIET);
    let receipt = check.receipt(&first, command);
    eprintln!("held receipt: {receipt}");
    assert!(
        receipt["result"].is_null(),
        "the wait result was not held: {receipt} {}",
        check.evidence(&first)
    );
    let marker = check.line(command, &format!("You were waiting for: {reason}"));
    check.live.cli(&["cancel", &first]);
    check.live.terminal(&first, STEP);
    let receipt = check.ended(&first, command);
    assert!(
        receipt["route"] == "bridge" && receipt["result"]["accepted"] == false,
        "{receipt} {}",
        check.evidence(&first)
    );
    let later = check.later(&first);
    check.settled(&first, &later, InputKind::Wait, &marker, 0);
}

/// One scenario and the harnesses that can cause it; empty means all of them.
type Scenario = (&'static str, &'static [HarnessId], fn(&mut Check));

/// Every scenario, in the order `all` runs them.
const SCENARIOS: [Scenario; 8] = [
    ("steer", &[], steer),
    ("restart", &[], restart),
    ("wait", &[], wait),
    ("bridge-down", &[], bridge_down),
    ("held-resume", &[], held_resume),
    ("health", &[], health),
    ("process", &[HarnessId::Codex], process),
    ("native-job", &[HarnessId::Codex], native_job),
];

/// The selected scenarios that `harness` can run.
fn scenarios(harness: HarnessId) -> Vec<Scenario> {
    let selected = std::env::var("AGENT_RUN_LIVE_SCENARIOS").unwrap_or_else(|_| "steer".into());
    let supported = |scenario: &Scenario| scenario.1.is_empty() || scenario.1.contains(&harness);
    if selected == "all" {
        return SCENARIOS.into_iter().filter(supported).collect();
    }
    selected
        .split(',')
        .map(|name| {
            *SCENARIOS
                .iter()
                .find(|scenario| scenario.0 == name && supported(scenario))
                .unwrap_or_else(|| panic!("no scenario {name:?} for {}", harness.as_str()))
        })
        .collect()
}

/// The selected scenarios of one harness; all run, then the failed ones are named.
fn check(release: &Path, harness: &dyn Fn() -> Target) {
    let first = harness();
    let name = first.harness.as_str();
    eprintln!(
        "live {name}: binary {}, model {}",
        first.binary.display(),
        first.model
    );
    let failed: Vec<&str> = scenarios(first.harness)
        .into_iter()
        .filter_map(|(scenario, _, run)| {
            eprintln!("live {name}: scenario {scenario}");
            let passed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run(&mut Check::new(release, harness()))
            }));
            let verdict = if passed.is_ok() { "PASS" } else { "FAIL" };
            eprintln!("live {name}: {verdict} {scenario}");
            passed.is_err().then_some(scenario)
        })
        .collect();
    assert!(failed.is_empty(), "live {name}: failed {failed:?}");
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
    for (index, _) in targets.iter().enumerate() {
        check(&release, &|| self::targets().swap_remove(index));
    }
}
