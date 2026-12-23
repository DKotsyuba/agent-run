//! The Pull producer beside the direct hooks: what each context path repeats,
//! and the quiet binding hook running next to the binding producer. Every home,
//! session and receipt is synthetic.
use super::*;

/// Admits one running agent bound to the test session, then turns the unrated
/// reminder on, which needs the provider configuration.
fn admit_with_reminders(home: &Path, transport: Option<&str>) -> String {
    let config = format!(
        "schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary='/usr/bin/true'\nhome={:?}\nmodels=['fixture']\nlimits_source='none'\n",
        home.join("runtime")
    );
    std::fs::write(home.join("config.toml"), config).unwrap();
    let id = active(home, transport);
    reminders_on(home);
    id
}

/// Selects the provider configuration that enables the unrated reminder.
fn reminders_on(home: &Path) {
    std::fs::write(
        home.join("config.toml"),
        format!(
            "schema_version=2\n[stats]\nsocket={:?}\nexport=true\n",
            home.join("stats.sock")
        ),
    )
    .unwrap();
}

/// Applies one synthetic status change to a fixture execution.
fn set(home: &Path, id: &str, assignments: &str) {
    agent_run_store::fixture::open(home)
        .unwrap()
        .conn
        .execute(
            &format!("UPDATE agents SET {assignments} WHERE id=?1"),
            [id],
        )
        .unwrap();
}

/// What Bridge keeps for one producer and session between events.
#[derive(Default)]
struct Bridge {
    /// Last committed cookie.
    cookie: Option<String>,
    /// Context generation the cookie was committed in.
    committed: u64,
}

impl Bridge {
    /// One UserPromptSubmit pull. `deliver` feeds the stored cookie back and
    /// commits the reply's update; a shadow plan carries and stores nothing.
    async fn prompt(&mut self, home: &Path, mode: PullMode, generation: u64) -> Option<String> {
        let cli = ["--home", home.to_str().unwrap()];
        let mut request = context_request("claude_uds", "context-probe", generation);
        request.mode = mode;
        if mode == PullMode::Deliver
            && let Some(cookie) = &self.cookie
        {
            request.last_delivered = last_delivered(cookie, self.committed == generation);
        }
        let reply = pull(&cli, Some("claude_uds"), &request).await.0;
        if reply.status == PullStatus::Unavailable {
            assert_eq!(reply.diag.code, "context_unavailable");
            return Some("Active-agent state unavailable".into());
        }
        if mode == PullMode::Deliver {
            match &reply.cookie {
                PullCookieUpdate::Keep => {}
                PullCookieUpdate::Clear => self.cookie = None,
                PullCookieUpdate::Replace(cookie) => {
                    self.cookie = Some(cookie.as_str().to_owned());
                    self.committed = generation;
                }
            }
        }
        reply
            .items
            .first()
            .map(|item| item.text.as_str().to_owned())
    }
}

/// The text the direct context hook puts into the same prompt, if any.
async fn direct(home: &Path) -> Option<String> {
    let output = hook(home, "context", "claude_uds", prompt()).await;
    assert_eq!(output.status.code(), Some(0));
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    value["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .map(str::to_owned)
}

/// Replaces a home's agent ids by their admission order, so that two homes
/// running the same sequence can be compared.
fn anonymous(text: Option<String>, ids: &[String]) -> Option<String> {
    text.map(|text| {
        ids.iter()
            .enumerate()
            .fold(text, |text, (n, id)| text.replace(id, &format!("<{n}>")))
    })
}

/// The direct hook and the producer see one sequence of turns. In deliver mode,
/// with its cookie fed back, the producer is silent wherever the direct hook is
/// silent and says the same text otherwise; in shadow mode, which gets no
/// cookie, it repeats every unchanged block. Only a replaced context and an
/// agent that returns after a turn with none differ in deliver mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_paths_compared_turn_by_turn() {
    // Both paths give up on a loaded machine: a slow receipt write makes the
    // direct hook repeat its block, a slow read makes either report the state
    // as unavailable. Such a run compares nothing and is started over.
    for _ in 0..8 {
        if compare_context_paths().await {
            return;
        }
    }
    panic!("every run had a context read or write over its budget");
}

/// Runs the turns once; `false` as soon as a path reports that it gave up.
async fn compare_context_paths() -> bool {
    // One home per delivering path: each path marks only what it delivered.
    let (legacy, pulled) = (home().await, home().await);
    let (legacy, pulled) = (legacy.path(), pulled.path());
    reminders_on(legacy);
    reminders_on(pulled);
    let broker = test_broker::TestBroker::start(legacy).await;
    let (mut legacy_ids, mut pulled_ids) = (Vec::new(), Vec::new());
    let (mut deliver, mut shadow) = (Bridge::default(), Bridge::default());
    let mut generation = 1;

    // (step, direct hook speaks, deliver producer speaks, shadow producer speaks)
    let turns = [
        ("nothing active", false, false, false),
        ("first agent", true, true, true),
        ("unchanged", false, false, true),
        ("second agent", true, true, true),
        ("unchanged", false, false, true),
        ("second agent succeeds", true, true, true),
        ("unchanged", false, false, true),
        ("first agent ends", false, false, false),
        ("unchanged", false, false, false),
        ("first agent runs again", false, true, true),
        ("unchanged", false, false, true),
        ("context replaced", false, true, true),
        ("unchanged", false, false, true),
    ];
    let mut reminders = 0;
    for (step, (label, expect_direct, expect_deliver, expect_shadow)) in
        turns.into_iter().enumerate()
    {
        for (home, ids) in [(legacy, &mut legacy_ids), (pulled, &mut pulled_ids)] {
            match label {
                "first agent" | "second agent" => {
                    ids.push(admit_with_reminders(home, Some("claude_uds")));
                }
                "second agent succeeds" => set(
                    home,
                    &ids[1],
                    "status='succeeded',started_at=unixepoch()-7200,finished_at=unixepoch()-3600,task='Tier: B; done'",
                ),
                "first agent ends" => set(home, &ids[0], "status='failed',finished_at=unixepoch()"),
                // A resumed lineage keeps its public id and status.
                "first agent runs again" => {
                    set(home, &ids[0], "status='running',finished_at=NULL");
                }
                _ => {}
            }
        }
        if label == "context replaced" {
            generation += 1;
        }
        // Shadow runs first, as in the live comparison where nothing it reads
        // has been changed by itself.
        let observed = shadow.prompt(legacy, PullMode::Shadow, generation).await;
        let old = anonymous(direct(legacy).await, &legacy_ids);
        let new = anonymous(
            deliver.prompt(pulled, PullMode::Deliver, generation).await,
            &pulled_ids,
        );
        let gave_up = [&old, &new, &observed]
            .into_iter()
            .flatten()
            .any(|text| text.starts_with("Active-agent state unavailable"));
        if gave_up || warnings(legacy).contains("hook_context_unavailable") {
            broker.stop().await;
            return false;
        }
        assert_eq!(
            (old.is_some(), new.is_some(), observed.is_some()),
            (expect_direct, expect_deliver, expect_shadow),
            "step {step} {label}: {old:?} / {new:?} / {observed:?}"
        );
        if old.is_some() {
            assert_eq!(new, old, "step {step} {label}");
        }
        reminders += new.is_some_and(|text| text.contains("Unrated: ")) as usize;
    }
    assert_eq!(
        reminders, 1,
        "the delivered cookie alone stops the reminder"
    );
    assert!(shadow.cookie.is_none());
    broker.stop().await;
    true
}

/// The home's log text so far; empty before the first record.
fn warnings(home: &Path) -> String {
    std::fs::read_dir(home.join("logs"))
        .into_iter()
        .flatten()
        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
        .collect()
}

/// How the two PostToolUse hooks of one tool call are scheduled.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Order {
    QuietFirst,
    ProducerFirst,
    Parallel,
}

/// Runs `hook bind --quiet` on the native payload the host gives it and checks
/// that the session gets nothing: exit 0, `{}` and an empty stderr.
async fn quiet(home: &Path, transport: &str, payload: Value) {
    let mut child = tokio::process::Command::new(binary())
        .args(["--home", home.to_str().unwrap()])
        .args(["hook", "bind", "--quiet", "--transport", transport])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(payload.to_string().as_bytes())
        .await
        .unwrap();
    let output = tokio::time::timeout(Duration::from_secs(4), child.wait_with_output())
        .await
        .expect("quiet hook must be bounded")
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    assert_eq!(output.stdout.as_slice(), b"{}\n");
    assert!(stderr.is_empty(), "{stderr}");
}

/// One Run tool call as each hook receives it.
struct Call {
    /// Native tool name.
    tool: &'static str,
    /// The MCP result's structured content, which the direct hook reads.
    result: Value,
    /// The compact receipt Bridge projects from it for the producer.
    receipt: Value,
}

/// Runs both hooks for one tool call and returns the producer's reply. The
/// direct hook gets the host's own payload: Claude Code passes the structured
/// content as a JSON string, Codex the whole MCP result and a turn id.
async fn both(
    home: &Path,
    transport: &str,
    session: &str,
    call: &Call,
    order: Order,
) -> PullReplyV1 {
    let codex = transport == "codex_queue";
    let response = if codex {
        json!({"content":[{"type":"text","text":call.result.to_string()}],
            "structuredContent":call.result,"isError":false})
    } else {
        json!(call.result.to_string())
    };
    let mut payload = json!({"hook_event_name":"PostToolUse","session_id":session,
        "tool_name":call.tool,"tool_use_id":"call-1","tool_response":response});
    if codex {
        payload["turn_id"] = json!("turn-1");
    }
    let cli = ["--home", home.to_str().unwrap()];
    let request = bind_request(
        transport,
        PullMode::Deliver,
        session,
        codex.then_some("turn-1"),
        call.tool,
        call.receipt.clone(),
    );
    match order {
        Order::QuietFirst => {
            quiet(home, transport, payload).await;
            pull(&cli, Some(transport), &request).await.0
        }
        Order::ProducerFirst => {
            let reply = pull(&cli, Some(transport), &request).await.0;
            quiet(home, transport, payload).await;
            reply
        }
        Order::Parallel => {
            tokio::join!(
                quiet(home, transport, payload),
                pull(&cli, Some(transport), &request)
            )
            .1
            .0
        }
    }
}

/// One binding per execution, in one session row, and no duplicate completion.
fn assert_bound_once(home: &Path, session: &str, ids: &[&str]) {
    let store = agent_run_store::Store::open(home).unwrap();
    let count = |sql: &str, key: &str| -> i64 {
        store.conn.query_row(sql, [key], |row| row.get(0)).unwrap()
    };
    assert_eq!(
        count(
            "SELECT COUNT(*) FROM orchestrator_sessions WHERE external_session_id=?",
            session
        ),
        1,
        "{session}"
    );
    for id in ids {
        assert_eq!(
            count(
                "SELECT COUNT(*) FROM agents a JOIN orchestrator_sessions s ON s.id=a.orchestrator_session_id WHERE a.id||'|'||s.external_session_id=?",
                &format!("{id}|{session}")
            ),
            1,
            "{session} {id}"
        );
        // A finished execution owns exactly one completion, a running one none.
        assert_eq!(
            count(
                "SELECT (SELECT COUNT(*) FROM deliveries d WHERE d.agent_id=a.id) - (a.status NOT IN ('queued','starting','running')) FROM agents a WHERE a.id=?",
                id
            ),
            0,
            "{session} {id}"
        );
    }
}

/// The confirmation lines of freshly admitted fixture executions.
fn confirmations(ids: &[&str]) -> String {
    ids.iter()
        .map(|id| {
            format!(
                "agent-run: agent {} is bound; its completion will be delivered to this chat.",
                fixture_label(id)
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The quiet hook and the deliver producer handle one tool call in either order
/// and at once: one binding, one confirmation, nothing from the quiet hook. A
/// batch names a failed job like any other and reports a job that cannot be
/// bound once; a blocked start records one restart wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quiet_hook_and_binding_producer_are_harmless_together() {
    /// Repeats of the racing order, each on fresh executions and sessions.
    const PARALLEL_RUNS: usize = 5;
    let home = home().await;
    let home = home.path();
    let transports = ["claude_uds", "codex_queue"];
    let orders: Vec<Order> = [Order::QuietFirst, Order::ProducerFirst]
        .into_iter()
        .chain(std::iter::repeat_n(Order::Parallel, PARALLEL_RUNS))
        .collect();
    // Every case keeps one job running, more than the default agent limit.
    let config = std::fs::read_to_string(home.join("config.toml")).unwrap();
    std::fs::write(
        home.join("config.toml"),
        format!("{config}[core]\nmax_active_agents=64\n"),
    )
    .unwrap();
    // Raw fixture rows are admitted before the broker owns the store.
    let mut cases = Vec::new();
    for transport in transports {
        for (run, order) in orders.iter().enumerate() {
            let [started, root, resumed, failed, other] = std::array::from_fn(|_| terminal(home));
            let good = active(home, None);
            set(
                home,
                &resumed,
                &format!("root_agent_id='{root}',parent_agent_id='{root}',sequence=2"),
            );
            let session = format!("{transport}-{run}");
            cases.push((
                transport, *order, session, started, root, resumed, good, failed, other,
            ));
        }
    }
    let server_home = home.to_owned();
    let server =
        tokio::spawn(async move { agent_run::transport::socket::serve(&server_home).await });
    let client = agent_run::transport::socket::BrokerClient::new(home.join("api.sock"));
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.call("ping", None).await.is_err() {
            assert!(!server.is_finished(), "fixture broker exited before ping");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    for (transport, order, session, started, root, resumed, good, failed, other) in &cases {
        let context = format!("{session} {order:?}");

        let call = |tool, value: Value| Call {
            tool,
            result: value.clone(),
            receipt: value,
        };
        let start = call(
            "mcp__agent-run__start",
            json!({"agent_id":started,"sequence":1}),
        );
        let name = format!("{session}-start");
        let reply = both(home, transport, &name, &start, *order).await;
        assert_eq!(
            assert_binding(&reply, "run.bind", "bound", 1, 0),
            confirmations(&[started]),
            "{context}"
        );
        assert_bound_once(home, &name, &[started]);

        let resume = call(
            "mcp__agent_run__resume",
            json!({"agent_id":root,"sequence":2}),
        );
        let name = format!("{session}-resume");
        let reply = both(home, transport, &name, &resume, *order).await;
        let text = assert_binding(&reply, "run.bind", "bound", 1, 0);
        assert!(text.contains(root) && text.lines().count() == 1, "{text}");
        assert_bound_once(home, &name, &[resumed]);

        // One job of the admitted batch has already failed.
        let jobs = [good, failed];
        let batch = Call {
            tool: "mcp__agent-run__start_batch",
            result: json!({"receipt":{"version":1,"store_id":"store_0","request_id":"batch",
                "jobs":jobs.iter().enumerate().map(|(index, id)| json!({"index":index,"agent_id":id,
                    "sequence":1,"execution_ref":"ex1_0"})).collect::<Vec<_>>()},"replayed":false}),
            receipt: json!({"jobs":jobs.map(|id| json!({"agent_id":id,"sequence":1}))}),
        };
        let name = format!("{session}-batch");
        let reply = both(home, transport, &name, &batch, *order).await;
        assert_eq!(
            assert_binding(&reply, "run.bind", "bound", 2, 0),
            confirmations(&[good, failed]),
            "{context}"
        );
        assert_bound_once(home, &name, &[good, failed]);

        // A job already bound to another chat stays there and is reported by
        // the producer alone.
        let bound_elsewhere = call(
            "mcp__agent-run__start",
            json!({"agent_id":other,"sequence":1}),
        );
        both(
            home,
            transport,
            &format!("{session}-owner"),
            &bound_elsewhere,
            Order::ProducerFirst,
        )
        .await;
        let mixed = call(
            "mcp__agent_run__start_batch",
            json!({"jobs":[{"agent_id":good,"sequence":1},{"agent_id":other,"sequence":1}]}),
        );
        // `good` is bound to the batch session; repeat it there.
        let name = format!("{session}-batch");
        let reply = both(home, transport, &name, &mixed, *order).await;
        assert_eq!(reply.diag.code, "bind_failed", "{context}");
        assert_eq!(reply.items.len(), 2, "{context}");
        assert_eq!(reply.items[0].text.as_str(), confirmations(&[good]));
        assert!(
            reply.items[1].text.as_str().starts_with(&format!(
                "agent-run: chat notification is NOT confirmed for {other}"
            )),
            "{context}"
        );
        assert_bound_once(home, &format!("{session}-owner"), &[other]);
    }

    // A refused start admitted nothing; both hooks record the same waiting chat.
    let restart = client
        .call(
            "_service_restart_begin",
            Some(json!({"request_id":"beside"})),
        )
        .await
        .unwrap()["restart_id"]
        .as_i64()
        .unwrap();
    for (transport, order, session, ..) in &cases {
        let value = json!({"accepted":false,"agent_run_restart_id":restart,
            "message":"Agent Run is restarting."});
        let blocked = Call {
            tool: "mcp__agent-run__start",
            result: value,
            receipt: json!({"accepted":false,"agent_run_restart_id":restart}),
        };
        let name = format!("{session}-blocked");
        let reply = both(home, transport, &name, &blocked, *order).await;
        assert_eq!(
            (reply.status, reply.diag.code.as_str()),
            (PullStatus::Ok, "restart_recorded"),
            "{session} {order:?}"
        );
        assert_eq!(
            pull_item(&reply),
            (
                "run.restart",
                "agent-run: restart wait recorded; retry after the restart notice."
            )
        );
        let recipients: i64 = agent_run_store::Store::open(home)
            .unwrap()
            .conn
            .query_row(
                "SELECT COUNT(*) FROM service_restart_recipients WHERE restart_id=?1 AND external_session_id=?2",
                rusqlite::params![restart, name],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(recipients, 1, "{name}");
    }
    server.abort();
    let _ = server.await;
}

/// With Bridge stopped the quiet hook still binds and stays silent; the
/// completion waits and reaches the chat once Bridge is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_binding_survives_a_stopped_bridge() {
    let home = home().await;
    let home = home.path();
    let id = terminal(home);
    let config = std::fs::read_to_string(home.join("config.toml")).unwrap();
    // Configured, but nothing listens on its socket.
    drop(bridge::start(home, false));
    let server_home = home.to_owned();
    let broker = test_broker::TestBroker::start(&server_home).await;
    quiet(
        home,
        "claude_uds",
        json!({"hook_event_name":"PostToolUse","session_id":"bridge-down",
            "tool_name":"mcp__agent-run__start",
            "tool_response":json!({"agent_id":&id,"sequence":1}).to_string()}),
    )
    .await;
    assert_bound_once(home, "bridge-down", &[&id]);
    let dispatched = agent_run_core::delivery::dispatch_with_batch(home, 10)
        .await
        .unwrap();
    assert_eq!((dispatched.transferred, dispatched.retried), (0, 1));

    std::fs::remove_file(home.join("bridge-fixture.sock")).unwrap();
    std::fs::write(home.join("config.toml"), config).unwrap();
    let receiver = bridge::start(home, false);
    agent_run_store::fixture::open(home)
        .unwrap()
        .conn
        .execute("UPDATE deliveries SET next_attempt_at=0", [])
        .unwrap();
    let dispatched = agent_run_core::delivery::dispatch_with_batch(home, 10)
        .await
        .unwrap();
    assert_eq!(dispatched.transferred, 1);
    assert_eq!(receiver.published.lock().unwrap().len(), 1);
    broker.stop().await;
}
