//! Launch of the synthetic native hosts of `fixtures/active_host.py`, shared by
//! the harness loop tests and the joint test with a real Bridge daemon.

use agent_run_adapters::{LaunchPlan, native_owner, provider::ProviderLaunchPlan};
use agent_run_config::{profiles::Profile, role_plan::ResolvedRolePlan};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// Harness whose loop a test runs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Host {
    /// Claude Code over stdin frames.
    Claude,
    /// Codex app-server.
    Codex,
    /// OpenCode server.
    OpenCode,
}

/// Every harness with a carrier.
pub const HOSTS: [Host; 3] = [Host::Claude, Host::Codex, Host::OpenCode];

/// Launch of the synthetic host with the answers the loop's grant checks expect.
/// Its owner settings name `channel.sock` in `sockets` as the Bridge channel.
pub fn plan(host: Host, home: &Path, sockets: &Path) -> ProviderLaunchPlan {
    let profile: Profile = serde_json::from_value(json!({"name":"review","body":"Review the fixture.","write":false,"network":false,"revision":"fixture","canonical":false,"allow_external_read_roots":false,"read_roots":[],"skills":[],"mcp":[],"mcp_tools":{},"required_constraints":[]})).unwrap();
    let tools: serde_json::Map<String, Value> = agent_run_domain::worker::finish_tools_json(false)
        .into_iter()
        .map(|tool| (tool["name"].as_str().unwrap().into(), json!({})))
        .collect();
    let app_home = home.join("codex-home");
    agent_run_platform::fs::private_dir(&app_home).unwrap();
    let mode = match host {
        Host::Claude => "claude",
        Host::Codex => "codex",
        Host::OpenCode => "opencode",
    };
    let environment = [
        (native_owner::SETTINGS[0], sockets.join("channel.sock").display().to_string()),
        (native_owner::SETTINGS[1], sockets.display().to_string()),
        (native_owner::FEATURES, native_owner::ACTIVE_INPUT.into()),
        ("OPENCODE_PASSWORD", "fixture".into()),
        ("PROMPT", profile.body.clone()),
        (
            "PERMISSIONS",
            agent_run_adapters::opencode::permissions(&profile, home)
                .unwrap()
                .to_string(),
        ),
        (
            "CATALOG",
            json!({"data":[{"name":"agent_run_worker","runtimeStatus":"connected","tools":tools}],"nextCursor":null}).to_string(),
        ),
        (
            "LEGACY",
            json!({"model":"fixture","cwd":home,"roots":[home],"writableRoots":[],"sandbox":"read-only","approvalPolicy":"never","threadId":"s"}).to_string(),
        ),
        (
            "MODERN",
            json!({"model":"fixture","cwd":home,"runtimeWorkspaceRoots":[home],"sandbox":{"type":"readOnly","networkAccess":false},"approvalPolicy":"never","activePermissionProfile":{"id":":read-only"},"threadId":"s"}).to_string(),
        ),
    ];
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/active_host.py");
    let adapter = if host == Host::Codex {
        "codex"
    } else {
        "claude"
    };
    ProviderLaunchPlan {
        launch: LaunchPlan {
            binary: "/usr/bin/python3".into(),
            args: vec!["-I".into(), script.display().to_string(), mode.into()],
            cwd: home.into(),
            environment: environment
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect::<BTreeMap<_, _>>(),
            initial_input: None,
        },
        native_model: "prov/model".into(),
        role: ResolvedRolePlan {
            worker_mcp: false,
            role_name: "review".into(),
            role_revision: "fixture".into(),
            prompt: String::new(),
            write: false,
            network: false,
            allow_external_read_roots: false,
            read_roots: vec![],
            skills: vec![],
            mcp: vec![],
            required_constraints: Default::default(),
            auth_mode: "native".into(),
            auth_reference: None,
            config_revision: "fixture".into(),
            subagents: false,
        },
        runtime: serde_json::from_value(json!({"enabled":true,"adapter":adapter,"binary":"/bin/sh","home":home,"models":["fixture"]})).unwrap(),
        profile,
    }
}
