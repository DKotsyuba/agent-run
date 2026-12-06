//! Codex configuration rendering that does not require persistence access.
/// Bounded parsing of Codex rollout rate-limit evidence.
pub mod limits;
/// Isolated Codex model-roster cache parsing and publication.
pub mod models;
pub mod session;
use agent_run_config::config::Runtime;
use agent_run_domain::{Result, error::invalid};
use agent_run_platform::fs;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

/// The native profile name that binds an admitted workspace and cache grants.
pub const PROJECTS_PROFILE: &str = "Projects";

/// Native switches explicitly disabled in homes without declared plugins.
pub(crate) const PLUGIN_FREE_DISABLED_FEATURES: &[&str] = &["plugins", "apps"];

/// Reads the already-verified home config to identify homes with the new
/// plugin-free policy. Older homes omit these switches and retain their policy.
pub fn expects_plugin_free_config(home: &Path) -> Result<bool> {
    let Some(bytes) = fs::Dir::open(home)?.optional(Path::new("config.toml"), 16 * 1024 * 1024)?
    else {
        return Ok(false);
    };
    let config: toml::Table = toml::from_str(
        std::str::from_utf8(&bytes).map_err(|_| invalid("invalid sealed Codex config"))?,
    )
    .map_err(|_| invalid("invalid sealed Codex config"))?;
    let features = config.get("features").and_then(toml::Value::as_table);
    Ok(PLUGIN_FREE_DISABLED_FEATURES.iter().any(|name| {
        features
            .and_then(|table| table.get(*name))
            .and_then(toml::Value::as_bool)
            == Some(false)
    }))
}

/// Requires explicit native confirmation of both disabled features before a
/// thread starts or resumes. Diagnostics omit all response values.
pub fn verify_plugin_free_config(response: &Value) -> Result<()> {
    for feature in PLUGIN_FREE_DISABLED_FEATURES {
        if response["config"]["features"][feature].as_bool() != Some(false) {
            return Err(invalid(format!(
                "native Codex config/read did not verify features.{feature} = false"
            )));
        }
    }
    Ok(())
}

/// Native feature switches disabled for research, including command, plugin,
/// environment-REPL and permission-expansion paths. Composition runs separately
/// in the native V8 isolate; these names never grant OS access.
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

/// Returns the native research controls shared by rendering and live verification.
/// The fresh object enables isolated composition and hosted web, disables agent
/// creation and local tool integrations, and contains no paths or credentials.
/// Environment access is independently disabled on thread start/resume.
pub fn research_settings() -> Value {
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
    for feature in RESEARCH_DISABLED_FEATURES {
        settings["features"][*feature] = json!(false);
    }
    settings
}

/// Rejects a native config/read response missing or widening research controls.
/// Only named capability settings are inspected; diagnostics never include native
/// config contents, prompts, environment values or credentials. Unknown/missing
/// controls fail before a turn, so older or managed overrides cannot weaken them.
pub fn verify_research_config(response: &Value) -> Result<()> {
    let expected = research_settings();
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

/// Renders one validated native setting as a TOML inline value.
///
/// Tables remain inline so later agent-run-owned sections cannot be captured by
/// an operator's native table. Invalid dates and non-finite floats are rejected
/// even for programmatically constructed runtimes that bypass config loading.
pub fn inline_toml_value(value: &toml::Value) -> Result<String> {
    match value {
        toml::Value::String(value) => Ok(serde_json::to_string(value)?),
        toml::Value::Integer(value) => Ok(value.to_string()),
        toml::Value::Float(value) if value.is_finite() => Ok(value.to_string()),
        toml::Value::Float(_) => Err(invalid("native settings floats must be finite")),
        toml::Value::Boolean(value) => Ok(value.to_string()),
        toml::Value::Datetime(_) => Err(invalid("native settings do not accept dates")),
        toml::Value::Array(values) => values
            .iter()
            .map(inline_toml_value)
            .collect::<Result<Vec<_>>>()
            .map(|values| format!("[{}]", values.join(", "))),
        toml::Value::Table(values) => values
            .iter()
            .map(|(key, value)| Ok(format!("{key} = {}", inline_toml_value(value)?)))
            .collect::<Result<Vec<_>>>()
            .map(|values| format!("{{ {} }}", values.join(", "))),
    }
}

/// Renders the owned OTLP/HTTP exporter as a native TOML section. Only the
/// private worker config receives the validated header values.
pub(crate) fn otel_section(otel: &agent_run_config::provider_config::CodexOtel) -> Result<String> {
    let mut headers = Vec::new();
    for (name, value) in otel.read_headers()? {
        headers.push(format!(
            "{} = {}",
            serde_json::to_string(&name)?,
            serde_json::to_string(&value)?,
        ));
    }
    Ok(format!(
        "\n[otel]\nexporter = {{ otlp-http = {{ endpoint = {}, protocol = {}, headers = {{ {} }} }} }}\nlog_user_prompt = false\n",
        serde_json::to_string(&otel.endpoint)?,
        serde_json::to_string(&otel.protocol)?,
        headers.join(", "),
    ))
}

/// Reads header values from the already verified worker config for launch
/// redaction. Failures never include native TOML excerpts.
pub(crate) fn sealed_otel_secrets(home: &Path) -> Result<Vec<String>> {
    let bytes = agent_run_platform::fs::Dir::open(home)?
        .read(Path::new("config.toml"), 16 * 1024 * 1024)?;
    let malformed = || invalid("sealed Codex OTLP headers are malformed");
    let text = std::str::from_utf8(&bytes).map_err(|_| malformed())?;
    let doc: toml::Table = toml::from_str(text).map_err(|_| malformed())?;
    let headers = doc
        .get("otel")
        .and_then(|otel| otel.get("exporter"))
        .and_then(|exporter| exporter.get("otlp-http"))
        .and_then(|http| http.get("headers"))
        .and_then(toml::Value::as_table)
        .ok_or_else(malformed)?;
    let mut secrets = Vec::new();
    for value in headers.values() {
        let value = value.as_str().ok_or_else(malformed)?;
        secrets.push(value.to_owned());
        let quoted = serde_json::to_string(value)?;
        // A diagnostic may quote the raw TOML line instead of the decoded value.
        let escaped = &quoted[1..quoted.len() - 1];
        if escaped != value {
            secrets.push(escaped.to_owned());
        }
    }
    Ok(secrets)
}

/// Reads an administrator-provided Projects policy when one is installed.
fn system_projects() -> Result<Option<toml::Table>> {
    let text = match std::fs::read_to_string("/etc/codex/requirements.toml") {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let document: toml::Value =
        toml::from_str(&text).map_err(|_| invalid("invalid system Codex permissions"))?;
    let Some(permissions) = document.get("permissions") else {
        return Ok(None);
    };
    let permissions = permissions
        .as_table()
        .ok_or_else(|| invalid("invalid system Codex permissions"))?;
    match permissions.get(PROJECTS_PROFILE) {
        None => Ok(None),
        Some(table) => table
            .as_table()
            .cloned()
            .map(Some)
            .ok_or_else(|| invalid("invalid system Projects profile")),
    }
}

/// Returns the host cache locations which a generated Projects policy may write.
fn caches(home: &Path) -> Vec<PathBuf> {
    [
        ".cache/uv",
        ".cargo/registry",
        ".npm",
        "Library/Caches/go-build",
        "Library/Caches/pip",
    ]
    .iter()
    .map(|path| home.join(path))
    .collect()
}

/// Validates an installed Projects policy and returns its permitted roots.
///
/// Every configured `workspace_roots` entry must be explicitly granted by the
/// system table's `workspace_roots` map, `extends` must select `:workspace`,
/// and the network switch must agree exactly with `workspace_network`. Any
/// ungranted root, malformed table, or network disagreement fails closed.
fn managed_roots(runtime: &Runtime, system: &toml::Table) -> Result<Vec<String>> {
    let roots = &runtime.workspace_roots;
    if roots.is_empty() {
        return Err(invalid("managed Projects requires workspace_roots"));
    }
    let table = system
        .get("workspace_roots")
        .and_then(toml::Value::as_table)
        .ok_or_else(|| invalid("invalid managed workspace roots"))?;
    if !roots.iter().all(|root| {
        table
            .get(root.to_string_lossy().as_ref())
            .and_then(toml::Value::as_bool)
            == Some(true)
    }) || system.get("extends").and_then(toml::Value::as_str) != Some(":workspace")
    {
        return Err(invalid(
            "workspace_roots are not granted by managed Projects",
        ));
    }
    let network = system
        .get("network")
        .and_then(toml::Value::as_table)
        .and_then(|value| value.get("enabled"))
        .and_then(toml::Value::as_bool)
        .ok_or_else(|| invalid("invalid managed Projects network policy"))?;
    if network != runtime.workspace_network {
        return Err(invalid("workspace_network differs from managed Projects"));
    }
    let mut roots = Vec::new();
    for (path, value) in table {
        if value.as_bool() == Some(true) {
            roots.push(fs::expand(Path::new(path))?.to_string_lossy().into_owned());
        }
    }
    if let Some(filesystem) = system.get("filesystem").and_then(toml::Value::as_table) {
        for (path, value) in filesystem {
            if !path.starts_with(':') && value.as_str() == Some("write") {
                roots.push(fs::expand(Path::new(path))?.to_string_lossy().into_owned());
            }
        }
    }
    roots.sort();
    roots.dedup();
    Ok(roots)
}

/// Renders the immutable Codex Projects policy for the configured workspace
/// roots.
///
/// Without configured roots the document is left untouched. With a managed
/// system Projects policy every configured root must be granted and only the
/// native `default_permissions` selector is emitted. Otherwise the generated
/// `Projects` profile grants every configured root plus the runtime caches,
/// denies shell access to the auth bridge target when given, and records
/// `workspace_network`.
pub fn render_permissions(
    document: &mut toml::Table,
    runtime: &Runtime,
    home: &Path,
    auth_target: Option<&str>,
) -> Result<()> {
    if runtime.workspace_roots.is_empty() {
        return Ok(());
    }
    if let Some(system) = system_projects()? {
        managed_roots(runtime, &system)?;
        document.insert(
            "default_permissions".into(),
            toml::Value::String(PROJECTS_PROFILE.into()),
        );
        return Ok(());
    }
    let mut writes = serde_json::Map::new();
    for path in caches(home) {
        writes.insert(path.to_string_lossy().into_owned(), json!("write"));
    }
    if let Some(target) = auth_target {
        writes.insert(
            home.join(target).to_string_lossy().into_owned(),
            json!("deny"),
        );
    }
    writes.insert(":workspace_roots".into(), json!({".":"write","**/.env":"deny","**/.env.*":"deny","**/*.pem":"deny","**/*.key":"deny"}));
    let projects = projects_profile(runtime, writes);
    document.insert(
        "default_permissions".into(),
        toml::Value::String(PROJECTS_PROFILE.into()),
    );
    document.insert(
        "permissions".into(),
        toml::Value::try_from(projects)
            .map_err(|_| invalid("cannot encode Projects permissions"))?,
    );
    Ok(())
}

/// Builds the generated `Projects` profile payload granting every configured
/// workspace root, `writes` filesystem rules, and the declared network state.
fn projects_profile(runtime: &Runtime, writes: serde_json::Map<String, Value>) -> Value {
    let granted: serde_json::Map<String, Value> = runtime
        .workspace_roots
        .iter()
        .map(|root| (root.to_string_lossy().into_owned(), json!(true)))
        .collect();
    json!({PROJECTS_PROFILE:{"extends":":workspace","workspace_roots":granted,"filesystem":writes,"network":{"enabled":runtime.workspace_network}}})
}

/// Returns whether a PermissionRequest targets exactly one trusted MCP namespace.
///
/// Hyphenated Codex server names may be echoed with underscores. Every other
/// event, malformed payload, shell tool, and unknown server returns `false` so
/// Codex retains its normal approval flow.
pub fn allows_permission_request(payload: &Value, trusted_servers: &BTreeSet<String>) -> bool {
    let Some(event) = payload.get("hook_event_name").and_then(Value::as_str) else {
        return false;
    };
    let Some(tool) = payload.get("tool_name").and_then(Value::as_str) else {
        return false;
    };
    event == "PermissionRequest"
        && trusted_servers.iter().any(|server| {
            tool.starts_with(&format!("mcp__{server}__"))
                || tool.starts_with(&format!("mcp__{}__", server.replace('-', "_")))
        })
}

/// Produces the narrow native allow reply for a proven trusted MCP request.
///
/// `None` deliberately writes no decision, leaving residual work to Codex's
/// ordinary reviewer rather than widening the agent's authority.
pub fn permission_request_decision(
    payload: &Value,
    trusted_servers: &BTreeSet<String>,
) -> Option<Value> {
    allows_permission_request(payload, trusted_servers).then(|| {
        json!({"hookSpecificOutput":{"hookEventName":"PermissionRequest","decision":{"behavior":"allow"}}})
    })
}

/// Builds the generated PermissionRequest hook arguments for trusted MCPs.
///
/// The current agent-run executable owns the stdin/stdout hook protocol. Only
/// lowercase MCP identifiers with Codex's hyphen/underscore normalization are
/// admitted; an invalid trusted declaration fails materialization rather than
/// creating a broad matcher.
pub fn permission_request_hook(
    trusted_servers: &BTreeSet<String>,
    executable: &Path,
) -> Result<Option<(String, Vec<String>)>> {
    if trusted_servers.is_empty() {
        return Ok(None);
    }
    if !executable.is_absolute() {
        return Err(invalid("permission request executable must be absolute"));
    }
    if trusted_servers.iter().any(|server| {
        server.is_empty()
            || !server.bytes().enumerate().all(|(index, byte)| {
                (index == 0 && byte.is_ascii_lowercase())
                    || byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_')
            })
    }) {
        return Err(invalid(
            "trusted Codex MCP names must be lowercase identifiers",
        ));
    }
    let variants = trusted_servers
        .iter()
        .flat_map(|server| [server.clone(), server.replace('-', "_")])
        .collect::<BTreeSet<_>>();
    let matcher = format!(
        "^(?:{})",
        variants
            .iter()
            .map(|name| format!("mcp__{name}__"))
            .collect::<Vec<_>>()
            .join("|")
    );
    let mut command = vec![
        executable.to_string_lossy().into_owned(),
        "_permission-request".into(),
    ];
    for server in trusted_servers {
        command.extend(["--allow-mcp".into(), server.clone()]);
    }
    Ok(Some((matcher, command)))
}

/// Renders deterministic forbidden-prefix rules for denied command names.
///
/// The result covers bare names, first executable PATH entries, and resolved
/// symlink targets. It is an approval rule plus the generated PATH shim, not
/// an operating-system confinement guarantee.
pub fn render_denial_rules(commands: &[String], path: &str) -> String {
    render_command_rules(
        commands,
        path,
        "forbidden",
        "Denied by owner command policy",
    )
}

/// Renders deterministic prompt-prefix rules for review-only command names.
pub fn render_review_rules(commands: &[String], path: &str) -> String {
    render_command_rules(
        commands,
        path,
        "prompt",
        "Review network command before execution",
    )
}

/// Builds one Codex native rule line per bare, resolved, and canonical command form.
fn render_command_rules(
    commands: &[String],
    path: &str,
    decision: &str,
    justification: &str,
) -> String {
    let mut patterns: BTreeSet<String> = commands.iter().cloned().collect();
    for command in commands {
        if let Some(candidate) = resolve_command(command, path) {
            patterns.insert(candidate.to_string_lossy().into_owned());
            if let Ok(target) = candidate.canonicalize() {
                patterns.insert(target.to_string_lossy().into_owned());
            }
        }
    }
    patterns
        .into_iter()
        .map(|pattern| format!(
            "prefix_rule(pattern=[{}], decision=\"{decision}\", justification=\"{justification}\")\n",
            serde_json::to_string(&pattern).expect("string JSON serialization")
        ))
        .collect()
}

/// Finds the first executable command in absolute PATH entries only.
fn resolve_command(command: &str, path: &str) -> Option<PathBuf> {
    use std::os::unix::fs::PermissionsExt;

    path.split(':').map(Path::new).find_map(|directory| {
        let candidate = directory.join(command);
        (directory.is_absolute()
            && std::fs::metadata(&candidate)
                .map(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
                .unwrap_or(false))
        .then_some(candidate)
    })
}

/// Exercises managed Projects policy validation without depending on host policy files.
#[cfg(test)]
mod tests {
    use super::*;

    /// Native controls round-trip through TOML and fail closed for every widened
    /// feature, missing agents control and disabled web; no real harness is started.
    #[test]
    fn research_controls_reject_missing_or_widened_native_settings() {
        let settings = research_settings();
        let table: toml::Table = serde_json::from_value(settings.clone()).unwrap();
        let serialized = toml::to_string(&table).unwrap();
        let parsed: toml::Value = toml::from_str(&serialized).unwrap();
        let response = json!({"config": parsed});
        verify_research_config(&response).unwrap();
        for feature in RESEARCH_DISABLED_FEATURES {
            let mut widened = response.clone();
            widened["config"]["features"][*feature] = json!(true);
            assert!(verify_research_config(&widened).is_err(), "{feature}");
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
            assert!(verify_research_config(&changed).is_err(), "{pointer}");
        }
        assert!(verify_research_config(&json!({})).is_err());
    }

    /// Mirrors `test_codex_adapter.py::test_managed_projects_uses_one_definition_and_verifies_all_write_roots` refusal behavior.
    ///
    /// The singular fixture key also proves the legacy `workspace_root`
    /// declaration still parses into the normalized plural contract.
    #[test]
    fn python_test_codex_adapter_projects_refuses_an_unproven_managed_root() {
        let runtime: Runtime = serde_json::from_value(json!({
            "enabled": true,
            "adapter": "codex",
            "binary": "/bin/true",
            "home": "/tmp/agent-run-codex-test",
            "models": ["fixture"],
            "workspace_root": "/workspace/unproven",
        }))
        .expect("fixture runtime");
        let policy: toml::Value = toml::from_str(
            r#"
extends = ":workspace"
workspace_roots = { "/workspace/granted" = true }
network = { enabled = false }
"#,
        )
        .expect("fixture policy");

        let error = managed_roots(&runtime, policy.as_table().expect("Projects policy table"))
            .expect_err("unproven workspace root must be refused");
        assert!(
            error
                .to_string()
                .contains("workspace_roots are not granted by managed Projects")
        );
    }

    /// Managed Projects validation requires every configured root to be
    /// granted, and returns the granted roots sorted and deduplicated.
    #[test]
    fn managed_projects_verifies_every_configured_workspace_root() {
        let runtime: Runtime = serde_json::from_value(json!({
            "enabled": true,
            "adapter": "codex",
            "binary": "/bin/true",
            "home": "/tmp/agent-run-codex-test",
            "models": ["fixture"],
            "workspace_roots": ["/workspace/a", "/workspace/unproven"],
        }))
        .expect("fixture runtime");
        let policy: toml::Value = toml::from_str(
            r#"
extends = ":workspace"
workspace_roots = { "/workspace/a" = true, "/workspace/b" = true }
network = { enabled = false }
"#,
        )
        .expect("fixture policy");
        let table = policy.as_table().expect("Projects policy table");

        let error = managed_roots(&runtime, table)
            .expect_err("one ungranted root must refuse the whole policy");
        assert!(
            error
                .to_string()
                .contains("workspace_roots are not granted by managed Projects")
        );

        let runtime: Runtime = serde_json::from_value(json!({
            "enabled": true,
            "adapter": "codex",
            "binary": "/bin/true",
            "home": "/tmp/agent-run-codex-test",
            "models": ["fixture"],
            "workspace_roots": ["/workspace/b", "/workspace/a"],
        }))
        .expect("fixture runtime");
        assert_eq!(
            managed_roots(&runtime, table).expect("all roots granted"),
            vec!["/workspace/a", "/workspace/b"]
        );
    }

    /// The generated unmanaged Projects profile grants every configured root.
    #[test]
    fn generated_projects_permissions_include_every_workspace_root() {
        let runtime: Runtime = serde_json::from_value(json!({
            "enabled": true,
            "adapter": "codex",
            "binary": "/bin/true",
            "home": "/tmp/agent-run-codex-test",
            "models": ["fixture"],
            "workspace_roots": ["/workspace/a", "/workspace/b"],
        }))
        .expect("fixture runtime");

        let projects = projects_profile(&runtime, serde_json::Map::new());
        let roots = projects[PROJECTS_PROFILE]["workspace_roots"]
            .as_object()
            .expect("roots map");
        assert_eq!(roots.len(), 2);
        assert_eq!(roots["/workspace/a"].as_bool(), Some(true));
        assert_eq!(roots["/workspace/b"].as_bool(), Some(true));
        assert_eq!(
            projects[PROJECTS_PROFILE]["extends"].as_str(),
            Some(":workspace")
        );
    }
}
