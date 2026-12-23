//! Native controls of restricted research homes: rendering and live
//! verification share one definition.
use super::sealed_config;
use agent_run_domain::{Result, error::invalid};
use serde_json::{Value, json};
use std::path::Path;

/// Native feature switches disabled for research, including command, plugin,
/// environment-REPL and permission-expansion paths. Composition runs separately
/// in the native V8 isolate; these names never grant OS access. A home that
/// carries the memory brief's hook keeps `hooks` on (see [`research_disabled`]).
pub const RESEARCH_DISABLED_FEATURES: &[&str] = &[
    "shell_tool",
    "unified_exec",
    "multi_agent",
    "multi_agent_v2",
    "apps",
    "plugins",
    "remote_plugin",
    "browser_use",
    "computer_use",
    "skill_search",
    "skill_mcp_dependency_install",
    "hooks",
    "js_repl",
    "request_permissions_tool",
    "memories",
    "tool_suggest",
];

/// [`RESEARCH_DISABLED_FEATURES`] of one home: all, or all but `hooks` when it
/// carries the memory brief's `SessionStart` Bridge hook (`session_hook`).
pub fn research_disabled(session_hook: bool) -> impl Iterator<Item = &'static str> {
    RESEARCH_DISABLED_FEATURES
        .iter()
        .copied()
        .filter(move |feature| !(session_hook && *feature == "hooks"))
}

/// Returns the native research controls shared by rendering and live verification.
/// The fresh object enables isolated composition and hosted web, disables agent
/// creation and local tool integrations, and contains no paths or credentials.
/// Environment access is independently disabled on thread start/resume.
/// `session_hook` enables hooks for the memory brief's Bridge hook only.
pub fn research_settings(session_hook: bool) -> Value {
    let mut settings = json!({
        "web_search": "live",
        "agents": {"enabled": false},
        "tools": {"view_image": false},
        "features": {
            "code_mode": {"enabled": true, "excluded_tool_namespaces": ["collaboration"]},
            "code_mode_host": true,
            "standalone_web_search": true
        }
    });
    for feature in research_disabled(session_hook) {
        settings["features"][feature] = json!(false);
    }
    if session_hook {
        settings["features"]["hooks"] = json!(true);
    }
    settings
}

/// Rejects a native config/read response missing or widening research controls.
/// Only named capability settings are inspected; diagnostics never include native
/// config contents, prompts, environment values or credentials. Unknown/missing
/// controls fail before a turn, so older or managed overrides cannot weaken them.
/// `session_hook` tells whether the home carries the memory brief's hook (see
/// [`research_session_hook`]); without it the hook feature must be off.
pub fn verify_research_config(response: &Value, session_hook: bool) -> Result<()> {
    let expected = research_settings(session_hook);
    for feature in expected["features"]
        .as_object()
        .expect("static feature object")
        .keys()
    {
        if response.pointer(&format!("/config/features/{feature}"))
            != expected["features"].get(feature)
        {
            return Err(invalid("native research feature controls did not verify"));
        }
    }
    if response.pointer("/config/agents/enabled") != Some(&json!(false))
        || response.pointer("/config/web_search") != Some(&json!("live"))
    {
        return Err(invalid("native research agent/web controls did not verify"));
    }
    Ok(())
}

/// The command of the one hook a sealed research home was generated with: the
/// memory brief's `SessionStart` Bridge hook, or `None`. Any other declaration
/// is refused.
pub fn research_session_hook(home: &Path) -> Result<Option<String>> {
    let Some(hooks) = sealed_config(home)?.and_then(|mut config| config.remove("hooks")) else {
        return Ok(None);
    };
    let hooks = serde_json::to_value(hooks)?;
    let single = |value: &Value| value.as_array().is_some_and(|items| items.len() == 1);
    let start = &hooks["SessionStart"];
    let only_start = hooks.as_object().is_some_and(|events| {
        events
            .keys()
            .all(|event| event == "SessionStart" || event == "state")
    });
    match start[0]["hooks"][0]["command"].as_str() {
        Some(command) if only_start && single(start) && single(&start[0]["hooks"]) => {
            Ok(Some(command.to_owned()))
        }
        _ => Err(invalid("research home hooks did not verify")),
    }
}

/// Requires a live `hooks/list` reply to show the memory brief's hook, with
/// exactly this `command`, as the only one that can run in a research session.
/// Unlike `config/read` the reply covers `hooks.json` files and hooks the host
/// administrator manages, and tells which hooks are trusted. An untrusted one,
/// for example of the checkout, never runs and is accepted.
pub fn verify_research_hook_list(response: &Value, command: &str) -> Result<()> {
    let refused = || invalid("native research hook inventory did not verify");
    let mut active = Vec::new();
    for entry in response["data"].as_array().ok_or_else(refused)? {
        for hook in entry["hooks"].as_array().ok_or_else(refused)? {
            if hook["trustStatus"] != "untrusted" && hook["trustStatus"] != "modified" {
                active.push(hook);
            }
        }
    }
    match active.as_slice() {
        [hook]
            if hook["eventName"] == "sessionStart"
                && hook["source"] == "user"
                && hook["trustStatus"] == "trusted"
                && hook["enabled"] == true
                && hook.get("async").is_none_or(|value| *value == false)
                && hook["command"] == command =>
        {
            Ok(())
        }
        _ => Err(refused()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Native controls round-trip through TOML and fail closed for every widened
    /// feature, missing agents control and disabled web; no real harness is started.
    #[test]
    fn research_controls_reject_missing_or_widened_native_settings() {
        let settings = research_settings(false);
        let table: toml::Table = serde_json::from_value(settings.clone()).unwrap();
        let serialized = toml::to_string(&table).unwrap();
        let parsed: toml::Value = toml::from_str(&serialized).unwrap();
        let response = json!({"config": parsed});
        verify_research_config(&response, false).unwrap();
        for feature in RESEARCH_DISABLED_FEATURES {
            let mut widened = response.clone();
            widened["config"]["features"][*feature] = json!(true);
            assert!(
                verify_research_config(&widened, false).is_err(),
                "{feature}"
            );
        }
        for (pointer, replacement) in [
            ("/config/agents/enabled", json!(true)),
            ("/config/web_search", json!("disabled")),
            ("/config/features/code_mode_host", json!(false)),
            ("/config/features/code_mode/enabled", json!(false)),
            (
                "/config/features/code_mode/excluded_tool_namespaces",
                json!([]),
            ),
            ("/config/features/standalone_web_search", json!(false)),
        ] {
            let mut changed = response.clone();
            *changed.pointer_mut(pointer).unwrap() = replacement;
            assert!(
                verify_research_config(&changed, false).is_err(),
                "{pointer}"
            );
        }
        assert!(verify_research_config(&json!({}), false).is_err());
    }

    /// The memory brief's hook is the only one a research home may declare and
    /// a research session may run; without it the hook feature stays off.
    #[test]
    fn research_accepts_only_the_memory_brief_hook() {
        let hooked = json!({"config": research_settings(true)});
        assert_eq!(hooked["config"]["features"]["hooks"], true);
        verify_research_config(&hooked, true).unwrap();
        assert!(verify_research_config(&hooked, false).is_err());
        assert!(
            verify_research_config(&json!({"config": research_settings(false)}), true).is_err()
        );

        let command = "/opt/bridge-hook /run/bridge.sock codex --pull-gen 8";
        let home = tempfile::tempdir().unwrap();
        let declared = |hooks: Option<Value>| {
            let mut config = research_settings(true);
            if let Some(hooks) = hooks {
                config["hooks"] = hooks;
            }
            let config: toml::Table = serde_json::from_value(config).unwrap();
            std::fs::write(
                home.path().join("config.toml"),
                toml::to_string(&config).unwrap(),
            )
            .unwrap();
            research_session_hook(home.path())
        };
        let group = json!({"hooks":[{"type":"command","command":command,"timeout":600}]});
        let state = json!({"key":{"trusted_hash":"sha256:a"}});
        assert_eq!(declared(None).unwrap(), None);
        assert_eq!(
            declared(Some(json!({"SessionStart":[group],"state":state}))).unwrap(),
            Some(command.to_owned())
        );
        for widened in [
            json!({"SessionStart":[group, group],"state":state}),
            json!({"SessionStart":[group],"PreToolUse":[group],"state":state}),
            json!({"Stop":[group],"state":state}),
        ] {
            assert!(declared(Some(widened)).is_err());
        }

        let own = json!({"eventName":"sessionStart","source":"user","trustStatus":"trusted",
            "enabled":true,"isManaged":false,"async":false,"command":command});
        let listed = |hooks: Vec<Value>| json!({"data":[{"cwd":"/work","hooks":hooks}]});
        let with = |key: &str, value: Value| {
            let mut hook = own.clone();
            hook[key] = value;
            hook
        };
        let project = with("source", json!("project"));
        let mut untrusted = project.clone();
        untrusted["trustStatus"] = json!("untrusted");
        verify_research_hook_list(&listed(vec![own.clone(), untrusted.clone()]), command).unwrap();
        for refused in [
            listed(vec![]),
            listed(vec![untrusted]),
            listed(vec![own.clone(), project]),
            listed(vec![own.clone(), with("trustStatus", json!("managed"))]),
            listed(vec![own.clone(), with("trustStatus", json!("unknown"))]),
            listed(vec![with("command", json!("/foreign"))]),
            listed(vec![with("eventName", json!("stop"))]),
            listed(vec![with("enabled", json!(false))]),
            listed(vec![with("async", json!(true))]),
            json!({}),
        ] {
            assert!(
                verify_research_hook_list(&refused, command).is_err(),
                "{refused}"
            );
        }
    }
}
