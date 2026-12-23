//! Opt-in live check that editor diagnostics of agent-lsp reach a real OpenCode
//! model only through Agent Bridge: a real binary and free public model, a
//! private Bridge daemon with Pull, a private agent-lsp daemon in bridge mode
//! and, for the worker, a disposable Run home. No installed service is used.
//!
//! - An Agent Run worker makes an edit with a type error: the diagnostic is in
//!   its model input once, a `steer` arrives once, and with Bridge stopped the
//!   edit works and no diagnostic is written at all.
//! - A child session does the same in an OpenCode started without Run, because
//!   Run's OpenCode roles cannot spawn children. This is also the setup of an
//!   interactive session.
//!
//! Besides `AGENT_RUN_LIVE_BRIDGE`, `AGENT_RUN_LIVE_OPENCODE` and
//! `AGENT_RUN_LIVE_OPENCODE_MODEL` of the Bridge input check:
//!
//! - `AGENT_RUN_LIVE_AGENT_LSP`: an agent-lsp binary with `hook bridge-pull`;
//! - `AGENT_RUN_LIVE_AGENT_LSP_PLUGIN`: its OpenCode plugin directory;
//! - `AGENT_RUN_LIVE_SOCKETS`: required, at most 60 bytes. Bridge accepts its
//!   Pull file only below directories that are owned by this user or root and
//!   not group- or world-writable, and so must the agent-lsp binary be.
//!
//! The diagnostics come from the `pyright-langserver` that agent-lsp starts by
//! default. Bridge also refuses every hook of an OpenCode whose store, the
//! directory of `OPENCODE_DB`, is writable by its group or others.

use crate::{
    bridge_daemon::{Daemon, private},
    bridge_input_live::{Check, STEP, Target, named, nonce, targets},
};
use agent_run_domain::HarnessId;
use agent_run_store::worker_input::InputKind;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// Opening of one agent-lsp report.
const BLOCK: &str = "<agent-lsp";
/// Part of the pyright message for the planted type error.
const MESSAGE: &str = "not assignable";
/// The file content with that error, as the tasks dictate it.
const ERROR: &str = "def total() -> int:\n    return \"seven\"\n";
/// Native hook timeout; above the producer deadline plus Bridge's 1500 ms.
const HOOK_TIMEOUT_MS: u32 = 20_000;

/// What the environment names for this check.
struct Parts {
    /// Bridge release.
    release: PathBuf,
    /// The OpenCode target.
    target: Target,
    /// agent-lsp binary.
    agent_lsp: PathBuf,
    /// agent-lsp's OpenCode plugin directory.
    plugin: PathBuf,
    /// Short protected directory.
    sockets: PathBuf,
}

/// A canonical path that the variable must name.
fn required(variable: &str) -> PathBuf {
    named(variable)
        .unwrap_or_else(|| panic!("{variable} is not set"))
        .canonicalize()
        .unwrap_or_else(|error| panic!("{variable}: {error}"))
}

/// Reads the environment; `name` separates the sockets of concurrent tests.
fn parts(name: &str) -> Parts {
    let sockets = required("AGENT_RUN_LIVE_SOCKETS").join(name);
    private(&sockets);
    Parts {
        release: required("AGENT_RUN_LIVE_BRIDGE"),
        target: targets()
            .into_iter()
            .find(|target| target.harness == HarnessId::OpenCode)
            .expect("AGENT_RUN_LIVE_OPENCODE is not set"),
        agent_lsp: required("AGENT_RUN_LIVE_AGENT_LSP"),
        plugin: required("AGENT_RUN_LIVE_AGENT_LSP_PLUGIN"),
        sockets,
    }
}

/// The Pull configuration with agent-lsp as the only producer.
fn pull(agent_lsp: &Path) -> String {
    let binary = toml::Value::String(agent_lsp.to_string_lossy().into_owned());
    format!(
        "version=1\ndeliver_generations=[2]\n\
         [harness.opencode]\nevents=['PostToolUse']\nhost_timeout_ms={{PostToolUse={HOOK_TIMEOUT_MS}}}\n\
         [[producer]]\nname='agent-lsp'\norder=50\nevents=['PostToolUse']\nroles=['root','child']\n\
         tools.opencode=['*']\nfields=['session_id','tool_name','tool_use_id']\n\
         deadline_ms=16500\nmax_bytes=8192\nargv.opencode=[{binary},'hook','bridge-pull']\n"
    )
}

/// A private Bridge with Pull for OpenCode.
fn bridge(parts: &Parts) -> Daemon {
    Daemon::start_with_pull(
        parts.release.join("bin"),
        Some(parts.sockets.clone()),
        &InputKind::ALL.map(InputKind::event_kind),
        None,
        Some(&pull(&parts.agent_lsp)),
    )
}

/// A private agent-lsp daemon with `delivery.mode = "bridge"`.
struct AgentLsp {
    /// The daemon, stopped on drop with its language servers.
    child: Child,
    /// Its binary.
    binary: PathBuf,
    /// `AGENT_LSP_HOME`, short enough for the plugin's socket connection.
    home: PathBuf,
}

impl AgentLsp {
    /// Starts the daemon and waits for its socket.
    fn start(parts: &Parts) -> Self {
        let home = parts.sockets.join("l");
        let user = parts.sockets.join("u");
        private(&home);
        private(&user);
        std::fs::write(
            home.join("config.toml"),
            // The warm budget lets the result come with the edit's own call.
            "[delivery]\nmode='bridge'\n[budgets]\nwarm='15s'\ncold='15s'\n",
        )
        .unwrap();
        let log = std::fs::File::create(home.join("daemon.stderr")).unwrap();
        let child = Command::new(&parts.agent_lsp)
            .arg("daemon")
            .env_clear()
            .env("HOME", &user)
            .env("AGENT_LSP_HOME", &home)
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        let daemon = Self {
            child,
            binary: parts.agent_lsp.clone(),
            home,
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        while !daemon.socket().exists() {
            assert!(Instant::now() < deadline, "agent-lsp did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
        daemon
    }

    /// The socket its plugin connects to.
    fn socket(&self) -> PathBuf {
        self.home.join("run/agent-lsp.sock")
    }

    /// Runs one client command and returns its output.
    fn client(&self, args: &[&str]) -> String {
        let output = Command::new(&self.binary)
            .args(args)
            .env_clear()
            .env("HOME", &self.home)
            .env("AGENT_LSP_HOME", &self.home)
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    /// Lines of the daemon's counts-only log that contain `needle`.
    fn logged(&self, needle: &str) -> usize {
        std::fs::read_to_string(self.home.join("logs/agent-lsp.log"))
            .unwrap()
            .lines()
            .filter(|line| line.contains(needle))
            .count()
    }

    /// `status --json`, which also proves the delivery mode.
    fn status(&self) -> Value {
        let status: Value = serde_json::from_str(&self.client(&["status", "--json"])).unwrap();
        assert!(
            status.to_string().contains(r#""delivery":"bridge""#),
            "{status}"
        );
        status
    }
}

impl Drop for AgentLsp {
    /// Stops the daemon and the language servers it started.
    fn drop(&mut self) {
        let _ = self.client(&["stop"]);
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A Python project root for the language server.
fn python_project(work: &Path) {
    std::fs::write(
        work.join("pyproject.toml"),
        "[project]\nname='check'\nversion='0'\n",
    )
    .unwrap();
}

/// Every text of `session` that was input to the model: the records it did not
/// write itself and the results of its tool calls.
fn model_inputs(database: &Path, session: &str) -> Vec<String> {
    let store =
        rusqlite::Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let rows = |sql: &str| -> Vec<String> {
        store
            .prepare(sql)
            .unwrap()
            .query_map([session], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let mut inputs =
        rows("SELECT data FROM session_message WHERE session_id=? AND type<>'assistant'");
    for part in rows("SELECT data FROM session_part WHERE session_id=? AND type='tool'") {
        let part: Value = serde_json::from_str(&part).unwrap();
        let state = &part["state"];
        match state["content"].as_array() {
            Some(content) => inputs.extend(
                content
                    .iter()
                    .filter_map(|block| block["text"].as_str().map(str::to_owned)),
            ),
            None => inputs.push(state["output"].to_string()),
        }
    }
    inputs
}

/// Occurrences of `needle` in the model input.
fn count(inputs: &[String], needle: &str) -> usize {
    inputs.iter().map(|text| text.matches(needle).count()).sum()
}

/// The one report in the model input, which must name the planted error.
fn single_report(inputs: &[String], file: &str) -> String {
    assert_eq!(count(inputs, BLOCK), 1, "{inputs:#?}");
    let text = inputs.iter().find(|text| text.contains(BLOCK)).unwrap();
    let report = &text[text.find(BLOCK).unwrap()..];
    assert!(
        report.contains(file) && report.contains(MESSAGE),
        "{report}"
    );
    report.to_owned()
}

/// Milliseconds each completed tool call of `session` took, the context point
/// after it included.
fn tool_durations(database: &Path, session: &str) -> Vec<(String, i64)> {
    let store =
        rusqlite::Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    store
        .prepare("SELECT data FROM session_part WHERE session_id=? AND type='tool'")
        .unwrap()
        .query_map([session], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|data| {
            let part: Value = serde_json::from_str(&data.unwrap()).unwrap();
            let time = &part["time"];
            (
                part["name"].as_str().unwrap().to_owned(),
                time["completed"].as_i64().unwrap() - time["created"].as_i64().unwrap(),
            )
        })
        .collect()
}

/// No call of the quick file tools was held until the hook timeout.
fn assert_not_stalled(database: &Path, session: &str) -> Vec<(String, i64)> {
    let durations = tool_durations(database, session);
    for tool in ["write", "read"] {
        assert!(
            durations
                .iter()
                .any(|(name, took)| name == tool && *took < i64::from(HOOK_TIMEOUT_MS) / 2),
            "{tool}: {durations:?}"
        );
    }
    durations
}

/// Bridge's log lines of agent-lsp items that it delivered.
fn delivered_reports(daemon: &Daemon) -> Vec<String> {
    daemon
        .log()
        .lines()
        .filter(|line| {
            serde_json::from_str::<Value>(line).is_ok_and(|record| {
                record["event"] == "pull_result"
                    && record["producer"] == "agent-lsp"
                    && record["code"] == "ok"
            })
        })
        .map(str::to_owned)
        .collect()
}

/// A worker's diagnostics and `steer` arrive once through Bridge; without
/// Bridge the edit works and nothing is written.
#[test]
#[ignore = "live check; needs Bridge, OpenCode, agent-lsp and model use"]
fn bridge_delivers_diagnostics_into_an_opencode_worker() {
    let parts = parts("w");
    let lsp = AgentLsp::start(&parts);
    let daemon = bridge(&parts);
    let lsp_home = lsp.home.to_string_lossy().into_owned();
    let socket = lsp.socket().to_string_lossy().into_owned();
    let plugin = parts.plugin.clone();
    let mut check = Check::on(&parts.release, parts.target, daemon, |config| {
        let harness = config["harnesses"]["opencode"].as_table_mut().unwrap();
        harness.insert(
            "plugins".into(),
            toml::Value::Array(vec![plugin.to_string_lossy().into_owned().into()]),
        );
        let name = plugin.file_name().unwrap().to_string_lossy().into_owned();
        let mut options = toml::Table::new();
        options.insert(name, toml::toml! { socket = socket }.into());
        harness.insert("plugin_options".into(), options.into());
        config["delivery"]["bridge"]["opencode_plugin"]
            .as_table_mut()
            .unwrap()
            .insert(
                "inject".into(),
                toml::toml! { timeout_ms = HOOK_TIMEOUT_MS pull_generation = 2 }.into(),
            );
        // OpenCode workers run with a private HOME, where the producer that
        // Bridge starts would not find the daemon.
        config["environments"]["bridge"]["variables"]
            .as_table_mut()
            .unwrap()
            .insert("AGENT_LSP_HOME".into(), lsp_home.into());
    });
    let work = check.work.path().to_owned();
    python_project(&work);
    let marker = nonce("STEER");

    let first = check.start(
        &format!(
            "Do these steps in order and nothing else. 1) Use your write tool to create typed.py \
         in the working directory with exactly this content:\n{ERROR}\
         2) Use your read tool to read typed.py once. 3) Use your shell tool to run exactly: \
         touch tool-started; sleep 25; touch tool-finished\n4) Call the agent_run_worker finish \
         tool with summary exactly NONE, unless the orchestrator has sent you a later \
         instruction; then follow that instruction. Never change typed.py again."
        ),
        &[],
    );
    eprintln!("live diagnostics: worker {first}");
    check.until("the shell call", &first, || {
        work.join("tool-started").exists()
    });
    let command = check.steer(
        &first,
        &format!(
            "When you call finish, the summary must be {marker}, then a space, then the error \
             message that a diagnostics block in a tool result reported for typed.py, or \
             NOTHING if no tool result had such a block. Run no other command."
        ),
    );
    check.delivered(&first, command);
    let answer = check.succeeded(&first);
    assert!(
        answer.contains(&marker) && answer.contains(MESSAGE),
        "the model did not report the diagnostic: {answer} {}",
        check.evidence(&first)
    );
    let database = check.live.home.join("opencode");
    let session = check.session(&first);
    let store = session_database(&database, &session);
    let inputs = model_inputs(&store, &session);
    let report = single_report(&inputs, "typed.py");
    let durations = assert_not_stalled(&store, &session);
    assert_eq!(count(&inputs, &marker), 1, "{inputs:#?}");
    assert_eq!(
        delivered_reports(&check.daemon).len(),
        1,
        "{}",
        check.daemon.log()
    );
    eprintln!("live diagnostics: PASS worker, one report through Bridge:\n{report}");
    eprintln!("live diagnostics: tool milliseconds {durations:?}");
    eprintln!("live diagnostics: PASS steer input once; answer: {answer}");
    lsp.status();
    assert_eq!(lsp.logged(" lines=1"), 1);
    assert_eq!(lsp.logged("pull text=true"), 1);

    let second = check.start(
        &format!(
            "Do these steps in order and nothing else. 1) Use your shell tool to run exactly: \
         touch bridge-up; for i in $(seq 90); do [ -f bridge-down ] && break; sleep 1; done\n\
         2) Use your write tool to create stopped.py in the working directory with exactly \
         this content:\n{ERROR}3) Use your read tool to read stopped.py once. 4) Call the \
         agent_run_worker finish tool with summary exactly DONE. Never change stopped.py again."
        ),
        &[],
    );
    eprintln!("live diagnostics: worker without Bridge {second}");
    check.until("the waiting shell call", &second, || {
        work.join("bridge-up").exists()
    });
    check.daemon.stop();
    std::fs::write(work.join("bridge-down"), "").unwrap();
    let answer = check.live.terminal(&second, STEP);
    assert_eq!(answer["status"], "succeeded", "{}", check.evidence(&second));
    assert_eq!(
        std::fs::read_to_string(work.join("stopped.py"))
            .unwrap()
            .trim_end(),
        ERROR.trim_end()
    );
    let session = check.session(&second);
    let store = session_database(&database, &session);
    let inputs = model_inputs(&store, &session);
    assert_eq!(count(&inputs, BLOCK), 0, "{inputs:#?}");
    assert_eq!(count(&inputs, MESSAGE), 0, "{inputs:#?}");
    let durations = assert_not_stalled(&store, &session);
    // agent-lsp found the error again, and nothing took it anywhere else.
    assert_eq!(lsp.logged(" lines=1"), 2);
    assert_eq!(lsp.logged("pull text=true"), 1);
    eprintln!(
        "live diagnostics: PASS Bridge stopped: the edit worked, the report was not written; \
         tool milliseconds {durations:?}"
    );
}

/// The database that holds `session` below `root`.
fn session_database(root: &Path, session: &str) -> PathBuf {
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
            let path = entry.path();
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                pending.push(path);
            } else if path.extension().is_some_and(|extension| extension == "db")
                && has_session(&path, session)
            {
                return path;
            }
        }
    }
    panic!("no database of {session} below {}", root.display());
}

/// Whether an OpenCode database has messages of `session`.
fn has_session(path: &Path, session: &str) -> bool {
    rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .and_then(|store| {
            store.query_row(
                "SELECT COUNT(*) FROM session_message WHERE session_id=?",
                [session],
                |row| row.get::<_, i64>(0),
            )
        })
        .is_ok_and(|rows| rows > 0)
}

/// A child session of an OpenCode started without Run gets its diagnostic once
/// through Bridge, and its parent does not.
#[test]
#[ignore = "live check; needs Bridge, OpenCode, agent-lsp and model use"]
fn bridge_delivers_diagnostics_into_an_opencode_child_session() {
    let parts = parts("c");
    let lsp = AgentLsp::start(&parts);
    let daemon = bridge(&parts);
    let home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    python_project(work.path());
    let config = home.path().join("opencode.json");
    let plugins = json!([
        {"package": parts.release.join("plugins/opencode"), "options": {
            "channel": daemon.channel(),
            "hookCommand": parts.release.join("bin/bridge-hook"),
            "inject": {"timeoutMs": HOOK_TIMEOUT_MS, "pullGeneration": 2},
        }},
        {"package": parts.plugin, "options": {"socket": lsp.socket()}},
    ]);
    std::fs::write(&config, json!({"plugins": plugins}).to_string()).unwrap();
    private(&home.path().join("data"));
    // Bridge refuses the hooks of a store that group or others can write.
    let database = home.path().join("data/opencode.db");
    let prompt = format!(
        "Use your subagent tool exactly once to start a general subagent with this prompt: \
         `Use your write tool to create child.py in the working directory with exactly this \
         content:\n{ERROR}Then use your read tool to read child.py once. Never change it \
         again. Then reply with only the error message that a diagnostics block in a tool \
         result reported, without any tags, or NOTHING.` Edit no file yourself. Wait for its \
         result and reply with it."
    );
    let output = std::fs::File::create(home.path().join("run.log")).unwrap();
    let mut command = Command::new(&parts.target.binary);
    command
        .args([
            "run",
            "--standalone",
            "--auto",
            "--format",
            "json",
            "--model",
        ])
        .arg(&parts.target.model)
        .arg(prompt)
        .current_dir(work.path())
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .env("AGENT_LSP_HOME", &lsp.home)
        .env("OPENCODE_CONFIG", &config)
        .env("OPENCODE_DB", &database)
        .stdin(Stdio::null())
        .stdout(output.try_clone().unwrap())
        .stderr(output);
    for (name, directory) in [
        ("XDG_DATA_HOME", "data"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_CONFIG_HOME", "config"),
    ] {
        command.env(name, home.path().join(directory));
    }
    let mut run = command.spawn().unwrap();
    let deadline = Instant::now() + STEP;
    let status = loop {
        if let Some(status) = run.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = run.kill();
            let _ = run.wait();
            panic!("OpenCode did not finish");
        }
        std::thread::sleep(Duration::from_millis(250));
    };
    let log = std::fs::read_to_string(home.path().join("run.log")).unwrap_or_default();
    assert!(status.success(), "{log}");
    let store = rusqlite::Connection::open_with_flags(
        &database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let sessions: Vec<(String, bool)> = store
        .prepare("SELECT id, parent_id IS NOT NULL FROM session_v2")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let children: Vec<_> = sessions.iter().filter(|(_, child)| *child).collect();
    assert_eq!((sessions.len(), children.len()), (2, 1), "{log}");
    assert_eq!(delivered_reports(&daemon).len(), 1, "{}", daemon.log());
    assert_not_stalled(&database, &children[0].0);
    let report = single_report(&model_inputs(&database, &children[0].0), "child.py");
    let root = &sessions.iter().find(|(_, child)| !child).unwrap().0;
    let inputs = model_inputs(&database, root);
    assert_eq!(count(&inputs, BLOCK), 0, "{inputs:#?}");
    lsp.status();
    eprintln!("live diagnostics: PASS child session, one report through Bridge:\n{report}");
}
