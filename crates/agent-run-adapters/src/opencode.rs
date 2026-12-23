//! Owned OpenCode v2 configuration and bounded loopback HTTP transport.
use agent_run_config::{
    config::{Config, Runtime},
    profiles::Profile,
};
use agent_run_domain::{Result, error::invalid};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, time::Duration};
use url::Url;

/// Native managed-agent identity; unrelated stock agents are never selected.
pub const AGENT: &str = "agent-run";
/// Maximum bytes accepted from one native HTTP response or SSE frame.
const MAX_FRAME: usize = 8 * 1024 * 1024;

/// Resolve only an explicitly configured first-party component for an eligible
/// explicit-finish role. Restricted/IPC-isolated roles receive no lifecycle IPC.
/// The channel comes from the same frozen runtime environment as the native owner;
/// missing/relative channel settings refuse before any asset or process I/O.
pub(super) fn bridge_projection<'a>(
    config: &'a Config,
    runtime: &Runtime,
    profile: &Profile,
    explicit_finish: bool,
) -> Result<
    Option<(
        &'a agent_run_config::config::OpenCodeBridgePlugin,
        &'a str,
        &'a str,
    )>,
> {
    use agent_run_domain::domain::Constraint;
    let Some(component) = config
        .delivery
        .bridge
        .as_ref()
        .and_then(|bridge| bridge.opencode_plugin.as_ref())
    else {
        return Ok(None);
    };
    if !explicit_finish
        || profile.research_tools_only()
        || [Constraint::UnixIpcIsolation, Constraint::McpIpcIsolation]
            .iter()
            .any(|constraint| profile.required_constraints.contains(constraint))
    {
        return Ok(None);
    }
    let environment = runtime
        .environment
        .as_ref()
        .and_then(|name| config.environments.get(name))
        .ok_or_else(|| invalid("OpenCode Bridge requires an explicit owner environment"))?;
    let channel = environment
        .variables
        .get(crate::native_owner::SETTINGS[0])
        .filter(|path| Path::new(path).is_absolute())
        .ok_or_else(|| invalid("OpenCode Bridge owner channel is missing or relative"))?;
    let directory = environment
        .variables
        .get(crate::native_owner::SETTINGS[1])
        .filter(|path| Path::new(path).is_absolute())
        .ok_or_else(|| invalid("OpenCode Bridge owner directory is missing or relative"))?;
    Ok(Some((component, channel, directory)))
}

/// Rejects unqualified native features instead of silently weakening a role.
/// Declared plugins are admitted; their sealed copies are projected by [`render`].
pub fn validate(runtime: &Runtime, profile: &Profile) -> Result<()> {
    if !runtime.hooks.is_empty()
        || !runtime.native_settings.is_empty()
        || !runtime.workspace_roots.is_empty()
        || runtime.workspace_network
    {
        return Err(invalid(
            "OpenCode hooks, workspace roots and native tuning are not supported",
        ));
    }
    let prefixes: BTreeSet<_> = profile
        .mcp
        .iter()
        .map(|server| tool_prefix(server))
        .collect();
    if prefixes.len() != profile.mcp.len()
        || prefixes.iter().any(|prefix| {
            prefix == "opencode"
                || prefix.starts_with("opencode_")
                || prefix
                    .char_indices()
                    .any(|(index, c)| c == '_' && prefixes.contains(&prefix[..index]))
        })
    {
        return Err(invalid(
            "OpenCode MCP namespaces overlap or use a reserved native namespace",
        ));
    }
    if profile.research_tools_only() {
        return Err(invalid("OpenCode restricted research is not qualified"));
    }
    Ok(())
}

/// The one reserved launch variable referenced by mapped provider settings.
pub const PROVIDER_KEY_ENV: &str = "OPENCODE_AGENT_RUN_PROVIDER_API_KEY";

/// Splits an explicit native provider/model reference without guessing a provider.
pub fn model_ref(model: &str) -> Result<Value> {
    let (provider, id) = agent_run_domain::catalog::opencode_model_parts(model)?;
    Ok(json!({"providerID":provider,"id":id}))
}

/// Binds an explicit Run effort to the same named OpenCode variant.
/// Legacy providers retain their existing refusal. Startup verifies the
/// selected variant against the live model inventory before sending input.
pub fn model_with_effort(native_model: &str, mapped: bool, effort: Option<&str>) -> Result<Value> {
    let mut model = model_ref(native_model)?;
    if let Some(effort) = effort {
        if !mapped {
            return Err(invalid(
                "OpenCode effort variants are not qualified without opencode_provider",
            ));
        }
        if !agent_run_domain::catalog::opencode_identifier(effort) || effort == "default" {
            return Err(invalid("invalid OpenCode effort variant"));
        }
        model["variant"] = json!(effort);
    }
    Ok(model)
}

/// Adds a mapped provider overlay with an environment reference and no
/// credential bytes. Custom gateways use built-in packages rather than npm.
pub(crate) fn render_provider(
    native: &mut Value,
    provider: &agent_run_domain::ProviderDefinition,
) -> Result<()> {
    use agent_run_domain::{ProviderConnection, ProviderProtocol};
    let Some(id) = &provider.opencode_provider else {
        return Ok(());
    };
    let mut settings = json!({"options":{"apiKey":format!("{{env:{PROVIDER_KEY_ENV}}}")}});
    if let ProviderConnection::Custom {
        endpoint, protocol, ..
    } = &provider.connection
    {
        settings["options"]["baseURL"] = json!(endpoint);
        settings["npm"] = json!(match protocol {
            ProviderProtocol::OpenAi => "@opencode/ai/providers/openai-compatible",
            ProviderProtocol::Messages => "@opencode/ai/providers/anthropic-compatible",
            ProviderProtocol::Responses =>
                return Err(invalid("OpenCode custom protocol is unsupported")),
        });
        let mut models = serde_json::Map::new();
        for offering in &provider.models {
            let model = offering
                .native_model
                .as_deref()
                .ok_or_else(|| invalid("mapped OpenCode models require explicit native_model"))?;
            let (_, name) = agent_run_domain::catalog::opencode_model_parts(model)?;
            models.insert(name.to_owned(), json!({"name":name,"tool_call":true}));
        }
        settings["models"] = Value::Object(models);
    }
    native["provider"] = json!({id:settings});
    Ok(())
}

/// Escapes one opaque query value without allowing it to choose an API endpoint.
pub fn query_value(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

/// Converts an admitted server name to the native MCP permission namespace.
pub fn tool_prefix(server: &str) -> String {
    server
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Native edit resources outside the session directory: absolute paths, the
/// enclosing directory and paths below it reached through `..`.
const EDIT_OUTSIDE_WORKDIR: [&str; 3] = ["/*", "..", "../*"];

/// Builds ordered native tool permissions from a validated frozen role.
/// `home` names its sealed skills. The native editor scope is the session
/// directory, which the supervisor sets to the request workdir: OpenCode 2.3.0
/// and 2.6.6 name a path inside the session (or detected project) directory by its
/// `/`-separated path relative to the session directory and any other path by
/// its absolute form, and its patterns are anchored with `*` crossing `/`.
/// Edits therefore allow every relative resource and deny absolute ones and
/// those escaping through `..` into an enclosing project directory.
/// Unknown filtered MCP names refuse. Skills are readable and editor-denied;
/// these filters do not claim an OS filesystem or network sandbox.
pub fn permissions(profile: &Profile, home: &Path) -> Result<Value> {
    let mut permissions = vec![
        json!({"action":"*","resource":"*","effect":"deny"}),
        // OpenCode free tier requires its native shell tool to remain visible.
        // Read-only execution is blocked by the runner rejecting every ask.
        json!({"action":"shell","resource":"*","effect":"ask"}),
    ];
    for action in ["read", "glob", "grep"] {
        permissions.push(json!({"action":action,"resource":"*","effect":"allow"}));
    }
    for skill in &profile.skills {
        permissions.push(json!({"action":"skill","resource":skill,"effect":"allow"}));
    }
    if !profile.skills.is_empty() {
        permissions.push(json!({"action":"external_directory","resource":format!("{}/skills/**",home.display()),"effect":"allow"}));
    }
    if profile.write {
        permissions.push(json!({"action":"edit","resource":"*","effect":"allow"}));
        for outside in EDIT_OUTSIDE_WORKDIR {
            permissions.push(json!({"action":"edit","resource":outside,"effect":"deny"}));
        }
        permissions.push(json!({"action":"shell","resource":"*","effect":"allow"}));
    }
    if profile.network {
        for action in ["webfetch", "websearch"] {
            permissions.push(json!({"action":action,"resource":"*","effect":"allow"}));
        }
    }
    for root in &profile.read_roots {
        permissions.push(json!({"action":"external_directory","resource":format!("{}/*",root.display()),"effect":"allow"}));
    }
    for name in &profile.mcp {
        let prefix = tool_prefix(name);
        let allowed = profile.mcp_tools.get(name);
        if let Some(tools) = allowed {
            for tool in tools {
                if tool.is_empty() || tool_prefix(tool) != *tool {
                    return Err(invalid(
                        "OpenCode filtered MCP tool names must be literal ASCII identifiers",
                    ));
                }

                permissions.push(json!({"action":format!("{prefix}_{}",tool_prefix(tool)),"resource":"*","effect":"allow"}));
            }
        } else {
            permissions
                .push(json!({"action":format!("{prefix}_*"),"resource":"*","effect":"allow"}));
        }
    }
    if !profile.skills.is_empty() {
        permissions.push(json!({"action":"edit","resource":format!("{}/skills/**",home.display()),"effect":"deny"}));
    }
    for action in ["read", "edit"] {
        for pattern in [".env", ".env.*", "*/.env", "*/.env.*", "*.pem", "*.key"] {
            permissions.push(json!({"action":action,"resource":pattern,"effect":"deny"}));
        }
    }
    Ok(json!(permissions))
}

/// Renders only frozen skills, native permissions and selected local MCPs.
/// `home` stores sealed assets; editor access follows the session directory
/// (see [`permissions`]). No I/O or credential lookup occurs. Missing
/// servers/unsupported role features refuse.
/// `explicit_finish` gates only the configured first-party lifecycle projection;
/// one-shot and IPC-isolated roles do not receive it. Operator-declared plugins
/// follow it in declaration order as their sealed copies below `home` (see
/// [`crate::plugins::opencode_relative`]), with their configured options. Eligible local
/// MCPs retain their backend behind the first-party per-call metadata transport;
/// the private worker MCP keeps its direct route and reads its capability from
/// the per-attempt context file named by
/// [`opencode_context_path`](crate::worker_scope::opencode_context_path), which the
/// supervisor writes after removing every private name from `serve`'s environment.
pub fn render(
    config: &Config,
    runtime: &Runtime,
    profile: &Profile,
    home: &Path,
    explicit_finish: bool,
) -> Result<Value> {
    validate(runtime, profile)?;
    let permissions = permissions(profile, home)?;
    let projection = bridge_projection(config, runtime, profile, explicit_finish)?;
    let mut native_servers = Vec::new();
    let mut servers = serde_json::Map::new();
    for name in &profile.mcp {
        let server = config
            .mcp
            .get(name)
            .ok_or_else(|| invalid("OpenCode selected MCP is unavailable"))?;
        let mut command = vec![server.command.to_string_lossy().into_owned()];
        command.extend(server.args.clone());
        if name == agent_run_domain::worker::SERVER_NAME {
            command.extend([
                crate::worker_scope::CONTEXT_FILE_FLAG.to_owned(),
                crate::worker_scope::opencode_context_path(home)
                    .to_string_lossy()
                    .into_owned(),
            ]);
        }
        if let Some((_, _, directory)) = projection
            && name != agent_run_domain::worker::SERVER_NAME
        {
            let mut proxy = vec![
                home.join("bridge-opencode/bridge-hook")
                    .to_string_lossy()
                    .into_owned(),
                "mcp-proxy".to_owned(),
                directory.to_owned(),
                name.clone(),
            ];
            proxy.extend(command);
            command = proxy;
            native_servers.push(name.clone());
        }
        // Inherit the already filtered child's environment, which carries no
        // private Agent Run name; capability values never enter this file.
        servers.insert(
            name.clone(),
            json!({"type":"local","command":command,"codemode":false}),
        );
    }
    let mut plugins: Vec<Value> = projection
        .map(|(component, channel, directory)| {
            let mut options = json!({"channel":channel,"hookCommand":home.join("bridge-opencode/bridge-hook"),"contextDirectory":directory,"mcpServers":native_servers});
            if let Some(inject) = &component.inject {
                options["inject"] = json!({"timeoutMs":inject.timeout_ms});
                if let Some(generation) = inject.pull_generation {
                    options["inject"]["pullGeneration"] = json!(generation);
                }
            }
            json!({"package":home.join("bridge-opencode/plugin"),"options":options})
        })
        .into_iter()
        .collect();
    for source in &runtime.plugins {
        let base = source
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("invalid plugin directory"))?;
        let package = home.join(crate::plugins::opencode_relative(base));
        plugins.push(match runtime.plugin_options.get(base) {
            Some(options) => json!({"package":package,"options":options}),
            None => json!(package),
        });
    }
    Ok(json!({
        "agents":{AGENT:{"system":profile.body,"mode":"primary","permissions":permissions},"title":{"disabled":true},"summary":{"disabled":true}},
        "permissions":[{"action":"*","resource":"*","effect":"deny"}],
        "mcp":{"servers":servers},
        "skills":profile.skills.iter().map(|name|home.join("skills").join(name).to_string_lossy().into_owned()).collect::<Vec<_>>(),
        "plugins":plugins
    }))
}

/// Authenticated client for one verified owned native server. Secrets are not Debug/Serialize.
pub struct Client {
    /// Private loopback origin learned from the owned child's readiness envelope.
    origin: Url,
    /// Redirect/proxy-free HTTP transport, never an inference client.
    http: reqwest::Client,
    /// Attempt-local server lease password, distinct from the worker capability.
    password: String,
}
impl Client {
    /// Requires an explicit loopback HTTP origin with no credentials or extra components.
    pub fn new(value: &str, password: String) -> Result<Self> {
        let origin = Url::parse(value).map_err(|_| invalid("invalid OpenCode readiness URL"))?;
        if origin.scheme() != "http"
            || origin.host_str() != Some("127.0.0.1")
            || origin.port().is_none_or(|port| port == 0)
            || origin.path() != "/"
            || origin.query().is_some()
            || origin.fragment().is_some()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || password.is_empty()
        {
            return Err(invalid(
                "OpenCode readiness is not an owned loopback origin",
            ));
        }
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|_| invalid("OpenCode HTTP client could not be constructed"))?;
        Ok(Self {
            origin,
            http,
            password,
        })
    }
    /// Builds one credential-bearing request to this origin only.
    fn request(&self, method: reqwest::Method, route: &str) -> Result<reqwest::RequestBuilder> {
        if !route.starts_with("/api/") || route.starts_with("//") || route.contains(['#', '\\']) {
            return Err(invalid("invalid OpenCode API route"));
        }
        let url = self
            .origin
            .join(route)
            .map_err(|_| invalid("invalid OpenCode API route"))?;
        if url.origin() != self.origin.origin() || !url.path().starts_with("/api/") {
            return Err(invalid("OpenCode API escaped its origin"));
        }
        Ok(self
            .http
            .request(method, url)
            .basic_auth("opencode", Some(&self.password)))
    }
    /// Sends one finite control request without retries; non-success stays a typed refusal.
    pub async fn call(
        &self,
        method: reqwest::Method,
        route: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        self.call_for(method, route, body, Duration::from_secs(30))
            .await
    }

    /// Sends a finite control under its caller-owned allowance, without any native replay.
    pub async fn call_for(
        &self,
        method: reqwest::Method,
        route: &str,
        body: Option<Value>,
        allowance: Duration,
    ) -> Result<Value> {
        let allowance = if route.ends_with("/interrupt") {
            allowance.min(Duration::from_secs(1))
        } else {
            allowance
        };
        self.call_until(method, route, body, tokio::time::Instant::now() + allowance)
            .await
    }

    /// Sends one control under the original absolute deadline, including body reads.
    /// Expired calls fail before opening a connection; transport/ACK loss is never replayed.
    pub async fn call_until(
        &self,
        method: reqwest::Method,
        route: &str,
        body: Option<Value>,
        deadline: tokio::time::Instant,
    ) -> Result<Value> {
        let mut request = self.request(method, route)?;
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(serde_json::to_vec(&body)?);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(invalid("OpenCode control deadline elapsed"));
        }
        let mut response = request
            .timeout(deadline.saturating_duration_since(tokio::time::Instant::now()))
            .send()
            .await
            .map_err(|_| invalid("OpenCode control transport failed"))?;
        if !response.status().is_success() {
            return Err(invalid(format!(
                "OpenCode control rejected (HTTP {})",
                response.status().as_u16()
            )));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| invalid("OpenCode response transport failed"))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_FRAME {
                return Err(invalid("OpenCode response exceeds bound"));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
    /// Opens the volatile native event stream; its body has no lifetime deadline.
    /// Standard v2 serve (every qualified release) does not persist event payloads, so
    /// recovery uses messages.
    pub async fn subscribe(&self) -> Result<Log> {
        let route = "/api/event";
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            self.request(reqwest::Method::GET, route)?.send(),
        )
        .await
        .map_err(|_| invalid("OpenCode log connection timed out"))?
        .map_err(|_| invalid("OpenCode log connection failed"))?;
        if !response.status().is_success()
            || !response
                .headers()
                .get("content-type")
                .is_some_and(|v| v.as_bytes().starts_with(b"text/event-stream"))
        {
            return Err(invalid("OpenCode log is unavailable"));
        }
        Ok(Log {
            response,
            pending: Vec::new(),
            line: Vec::new(),
            data: String::new(),
            cr: false,
        })
    }
}

/// Bounded SSE reader for native JSON events; no retry policy or hidden buffering task.
pub struct Log {
    /// Long-lived response owned by this session only.
    response: reqwest::Response,
    /// Unconsumed bytes of the current HTTP chunk.
    pending: Vec<u8>,
    /// One UTF-8 SSE line, retained across arbitrary chunk boundaries.
    line: Vec<u8>,
    /// Joined data lines for the current frame.
    data: String,
    /// Whether the previous byte ended a line with CR (so its LF is ignored).
    cr: bool,
}
impl Log {
    /// Returns one JSON data frame, preserving UTF-8, CR/LF and multiline SSE framing.
    /// EOF with partial data is a refusal rather than a fabricated final event.
    pub async fn next(&mut self) -> Result<Option<Value>> {
        loop {
            if self.pending.is_empty() {
                match self
                    .response
                    .chunk()
                    .await
                    .map_err(|_| invalid("OpenCode log transport failed"))?
                {
                    Some(chunk) if chunk.len() <= MAX_FRAME => {
                        self.pending.extend_from_slice(&chunk)
                    }
                    Some(_) => return Err(invalid("OpenCode HTTP chunk exceeds bound")),
                    None if self.line.is_empty() && self.data.is_empty() => return Ok(None),
                    None => return Err(invalid("OpenCode log ended in a partial frame")),
                }
            }
            let bytes = std::mem::take(&mut self.pending);
            for (index, byte) in bytes.iter().copied().enumerate() {
                if self.cr {
                    self.cr = false;
                    if byte == b'\n' {
                        continue;
                    }
                }
                if byte == b'\r' || byte == b'\n' {
                    self.cr = byte == b'\r';
                    let line = std::str::from_utf8(&self.line)
                        .map_err(|_| invalid("OpenCode SSE line is not UTF-8"))?;
                    if line.is_empty() && !self.data.is_empty() {
                        let event = serde_json::from_str(self.data.trim_end_matches('\n'))?;
                        self.data.clear();
                        self.line.clear();
                        self.pending.extend_from_slice(&bytes[index + 1..]);
                        return Ok(Some(event));
                    }
                    if let Some(value) = line.strip_prefix("data:") {
                        self.data.push_str(value.strip_prefix(' ').unwrap_or(value));
                        self.data.push('\n');
                    } else if line == "data" {
                        self.data.push('\n');
                    }
                    self.line.clear();
                } else {
                    self.line.push(byte);
                }
                if self.line.len().saturating_add(self.data.len()) > MAX_FRAME {
                    return Err(invalid("OpenCode SSE frame exceeds bound"));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// Readiness may never redirect credentials to a non-owned listener.
    #[test]
    fn readiness_requires_plain_explicit_loopback() {
        for url in [
            "https://127.0.0.1:1",
            "http://localhost:1",
            "http://127.0.0.1",
            "http://127.0.0.1:1/path",
            "http://127.0.0.1:1?x=1",
            "http://user@127.0.0.1:1",
            "http://example.com:1",
        ] {
            assert!(Client::new(url, "secret".into()).is_err(), "{url}");
        }
        assert!(Client::new("http://127.0.0.1:12345", "secret".into()).is_ok());
    }
    /// A native model reference cannot carry paths, query strings or default aliases.
    #[test]
    fn model_reference_is_explicit() {
        assert_eq!(
            model_ref("opencode/big-pickle").unwrap(),
            json!({"providerID":"opencode","id":"big-pickle"})
        );
        for value in [
            "big-pickle",
            "opencode/",
            "/big-pickle",
            "opencode/x/y",
            "opencode/x?key=y",
        ] {
            assert!(model_ref(value).is_err());
        }
    }
    /// Serves exactly one raw response and verifies the private credential transport.
    /// No model, external network or background service participates in these checks.
    async fn response(bytes: Vec<u8>) -> (Client, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                assert!(stream.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                headers.push_str(&line);
            }
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("authorization: basic b3blbmnvzgu6c2vjcmv0\r\n")
            );
            stream.get_mut().write_all(&bytes).await.unwrap();
            stream.get_mut().shutdown().await.unwrap();
        });
        (Client::new(&url, "secret".into()).unwrap(), server)
    }

    /// An expired owner budget opens no socket; a response body cannot renew the original deadline.
    #[tokio::test]
    async fn control_deadline_prevents_expired_effects_and_bounds_body_reads() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new(
            &format!("http://{}", listener.local_addr().unwrap()),
            "probe".into(),
        )
        .unwrap();
        assert!(
            client
                .call_until(
                    reqwest::Method::POST,
                    "/api/session/ses_one/prompt",
                    Some(json!({"text":"must not send"})),
                    tokio::time::Instant::now() - Duration::from_millis(1)
                )
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err()
        );
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            loop {
                let mut line = String::new();
                assert!(stream.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
            }
            stream
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = stream.get_mut().write_all(b"}").await;
        });
        let result = tokio::time::timeout(
            Duration::from_millis(250),
            client.call_until(
                reqwest::Method::GET,
                "/api/info",
                None,
                tokio::time::Instant::now() + Duration::from_millis(25),
            ),
        )
        .await
        .unwrap();
        assert!(result.is_err());
        server.await.unwrap();
    }

    /// Fragmented UTF-8, comments, all SSE newline forms and multiple frames survive.
    /// A disconnected partial frame never invents a final event.
    #[tokio::test]
    async fn event_stream_preserves_native_framing_and_refuses_truncation() {
        let body =
            ": heartbeat\r\ndata: {\r\ndata: \"type\":\"пример\"}\r\n\r\ndata: {\"n\":2}\r\r"
                .as_bytes();
        let mut wire=b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for byte in body {
            wire.extend_from_slice(b"1\r\n");
            wire.push(*byte);
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"0\r\n\r\n");
        let (client, server) = response(wire).await;
        let mut log = client.subscribe().await.unwrap();
        assert_eq!(log.next().await.unwrap(), Some(json!({"type":"пример"})));
        assert_eq!(log.next().await.unwrap(), Some(json!({"n":2})));
        assert!(log.next().await.unwrap().is_none());
        server.await.unwrap();
        let body = b"data: {\"unfinished\":true}";
        let wire = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes()
        .into_iter()
        .chain(body.iter().copied())
        .collect();
        let (client, server) = response(wire).await;
        assert!(client.subscribe().await.unwrap().next().await.is_err());
        server.await.unwrap();
    }

    /// Control requests neither follow redirects nor emit raw response/credential text.
    #[tokio::test]
    async fn control_refuses_redirects_and_foreign_routes() {
        let (client,server)=response(b"HTTP/1.1 302 Found\r\nLocation: http://example.com/secret\r\nContent-Length: 0\r\n\r\n".to_vec()).await;
        let error = client
            .call(reqwest::Method::GET, "/api/info", None)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("302"));
        assert!(!error.contains("secret"));
        for route in [
            "//example.com/api/info",
            "https://example.com/api/info",
            "/api/../private",
            "/api/info#x",
        ] {
            assert!(
                client.request(reqwest::Method::GET, route).is_err(),
                "{route}"
            );
        }
        server.await.unwrap();
        assert_eq!(query_value("a?b&c#d"), "a%3Fb%26c%23d");
    }

    /// Frozen role grants produce ordered native denies and exact MCP permissions;
    /// no tool credential is written into the native configuration.
    #[test]
    fn rendered_role_preserves_read_only_and_exact_tool_caps() {
        let request=serde_json::from_value(json!({"runtime":"opencode","model":"free","profile":"review","task":"canary","workdir":"/workspace"})).unwrap();
        let mut profile=agent_run_config::profiles::parse("+++\nrevision='one'\nwrite=false\nnetwork=false\nallow_external_read_roots=false\nskills=[]\nmcp=[]\nrequired_constraints=[]\n+++\nReview only.",&request).unwrap();
        let runtime:Runtime=serde_json::from_value(json!({"enabled":true,"adapter":"opencode","binary":"/usr/bin/true","home":"/native","models":["free"]})).unwrap();
        let mut config: Config = serde_json::from_value(json!({"schema_version":1})).unwrap();
        profile.mcp = vec!["agent_run_worker".into()];
        profile
            .mcp_tools
            .insert("agent_run_worker".into(), vec!["finish".into()]);
        config.mcp.insert("agent_run_worker".into(),serde_json::from_value(json!({"transport":"stdio","command":"/usr/bin/true","env_from":["PRIVATE_CAPABILITY"]})).unwrap());
        let native = render(&config, &runtime, &profile, Path::new("/native"), true).unwrap();
        let rules = native["agents"][AGENT]["permissions"].as_array().unwrap();
        assert_eq!(
            rules[0],
            json!({"action":"*","resource":"*","effect":"deny"})
        );
        assert!(rules.contains(&json!({"action":"shell","resource":"*","effect":"ask"})));
        assert!(
            !rules
                .iter()
                .any(|rule| rule["action"] == "edit" && rule["effect"] == "allow")
        );
        assert!(rules.contains(
            &json!({"action":"agent_run_worker_finish","resource":"*","effect":"allow"})
        ));
        assert!(
            !rules
                .iter()
                .any(|rule| rule["action"] == "agent_run_worker_*")
        );
        assert_eq!(
            native["mcp"]["servers"]["agent_run_worker"]["codemode"],
            false
        );
        assert!(!native.to_string().contains("PRIVATE_CAPABILITY"));
        profile.mcp.push("agent.run.worker".into());
        assert!(render(&config, &runtime, &profile, Path::new("/native"), true).is_err());
    }

    /// OpenCode 2.3.0 pattern match: anchored, `*` crosses `/`, `?` is one
    /// character, every other character is literal.
    fn native_match(value: &str, pattern: &str) -> bool {
        fn walk(value: &[char], pattern: &[char]) -> bool {
            match pattern.split_first() {
                None => value.is_empty(),
                Some(('*', rest)) => (0..=value.len()).any(|skip| walk(&value[skip..], rest)),
                Some(('?', rest)) => !value.is_empty() && walk(&value[1..], rest),
                Some((c, rest)) => value.first() == Some(c) && walk(&value[1..], rest),
            }
        }
        walk(
            &value.chars().collect::<Vec<_>>(),
            &pattern.chars().collect::<Vec<_>>(),
        )
    }

    /// OpenCode 2.3.0 file resource and decision: a path inside the session or
    /// project directory is named relative to the session directory, any
    /// other path absolutely and only after an `external_directory` grant; the
    /// last matching rule wins and no match asks (refused by the runner).
    fn native_edit(rules: &[Value], session: &str, project: &str, path: &str) -> bool {
        let effect = |action: &str, resource: &str| {
            rules
                .iter()
                .rev()
                .find(|rule| {
                    native_match(action, rule["action"].as_str().unwrap())
                        && native_match(resource, rule["resource"].as_str().unwrap())
                })
                .map_or("ask", |rule| rule["effect"].as_str().unwrap())
                == "allow"
        };
        let inside = |root: &str| path == root || path.starts_with(&format!("{root}/"));
        if inside(session) || inside(project) {
            let session_parts: Vec<_> = session.split('/').filter(|p| !p.is_empty()).collect();
            let path_parts: Vec<_> = path.split('/').filter(|p| !p.is_empty()).collect();
            let common = session_parts
                .iter()
                .zip(&path_parts)
                .take_while(|(a, b)| a == b)
                .count();
            let mut relative = vec![".."; session_parts.len() - common];
            relative.extend(&path_parts[common..]);
            let resource = if relative.is_empty() {
                ".".to_owned()
            } else {
                relative.join("/")
            };
            return effect("edit", &resource);
        }
        let parent = path.rsplit_once('/').map_or("/", |(parent, _)| parent);
        effect("external_directory", &format!("{parent}/*")) && effect("edit", path)
    }

    /// A writing role edits anything below its session directory (the request
    /// workdir) and nothing outside it, including an enclosing project root
    /// reached through `..`, its skills, other read roots and secret files.
    /// A read-only role edits nothing. Regression for the 0.39.4 absolute glob
    /// that OpenCode 2.3.0 never matched against relative resources.
    #[test]
    fn rendered_edit_scope_is_the_session_directory() {
        let request=serde_json::from_value(json!({"runtime":"opencode","model":"free","profile":"implement","task":"canary","workdir":"/home/p/projects/tmp/run"})).unwrap();
        let mut profile=agent_run_config::profiles::parse("+++\nrevision='one'\nwrite=true\nnetwork=false\nallow_external_read_roots=false\nskills=['demo']\nmcp=[]\nrequired_constraints=[]\n+++\nImplement.",&request).unwrap();
        profile.read_roots = vec![std::path::PathBuf::from("/srv/shared")];
        let rules = permissions(&profile, Path::new("/native")).unwrap();
        let rules = rules.as_array().unwrap();
        let (session, project) = ("/home/p/projects/tmp/run", "/home/p/projects");
        for path in [
            "/home/p/projects/tmp/run/a.txt",
            "/home/p/projects/tmp/run/src/deep/b.rs",
            "/home/p/projects/tmp/run/..notes",
        ] {
            assert!(native_edit(rules, session, project, path), "{path}");
        }
        for path in [
            "/home/p/projects/tmp/other.txt",
            "/home/p/projects/tmp",
            "/home/p/projects/x/y.rs",
            "/etc/passwd",
            "/srv/shared/file",
            "/native/skills/demo/SKILL.md",
            "/home/p/projects/tmp/run/.env",
            "/home/p/projects/tmp/run/sub/key.pem",
        ] {
            assert!(!native_edit(rules, session, project, path), "{path}");
            // The same refusal holds without an enclosing project directory.
            assert!(!native_edit(rules, session, session, path), "{path}");
        }
        profile.write = false;
        let rules = permissions(&profile, Path::new("/native")).unwrap();
        assert!(!native_edit(
            rules.as_array().unwrap(),
            session,
            project,
            "/home/p/projects/tmp/run/a.txt"
        ));
    }

    /// Omitting the mapping preserves the byte representation of legacy
    /// OpenCode settings, including the absence of a provider section.
    #[test]
    fn unmapped_provider_preserves_legacy_rendered_bytes() {
        let config: Config = serde_json::from_value(json!({"schema_version":1})).unwrap();
        let runtime: Runtime = serde_json::from_value(json!({"enabled":true,"adapter":"opencode",
            "binary":"/usr/bin/true","home":"/native","models":["free"]}))
        .unwrap();
        let request = serde_json::from_value(json!({"runtime":"opencode","model":"free",
            "profile":"review","task":"fixture","workdir":"/workspace"}))
        .unwrap();
        let profile = agent_run_config::profiles::parse(
            "+++\nrevision='one'\nwrite=false\nnetwork=false\nallow_external_read_roots=false\nskills=[]\nmcp=[]\nrequired_constraints=[]\n+++\nReview only.",
            &request,
        ).unwrap();
        let mut native = render(&config, &runtime, &profile, Path::new("/native"), true).unwrap();
        let before = serde_json::to_vec_pretty(&native).unwrap();
        let provider = serde_json::from_value(json!({"id":"zen","harness":"opencode",
            "connection":{"kind":"native"},"auth_family":"opencode","limits_source":"none",
            "models":[{"id":"free","native_model":"opencode/some-free"}],"bindings":[]}))
        .unwrap();
        render_provider(&mut native, &provider).unwrap();
        assert_eq!(serde_json::to_vec_pretty(&native).unwrap(), before);
        assert!(native.get("provider").is_none());
    }

    /// Only explicit, nonisolated launches project the separately configured
    /// lifecycle component; declared plugins follow it as sealed home copies.
    #[test]
    fn bridge_projection_precedes_declared_plugins_and_skips_restricted_roles() {
        use agent_run_domain::domain::Constraint;
        let request=serde_json::from_value(json!({"runtime":"opencode","model":"free","profile":"review","task":"canary","workdir":"/workspace"})).unwrap();
        let mut profile=agent_run_config::profiles::parse("+++\nrevision='one'\nwrite=false\nnetwork=false\nallow_external_read_roots=false\nskills=[]\nmcp=[]\nrequired_constraints=[]\n+++\nReview only.",&request).unwrap();
        let mut runtime:Runtime=serde_json::from_value(json!({"enabled":true,"adapter":"opencode","binary":"/usr/bin/true","home":"/native","models":["free"],"environment":"bridge"})).unwrap();
        let mut config:Config=serde_json::from_value(json!({"schema_version":1,"delivery":{"bridge":{"registration_socket":"/bridge/ch.sock","core_socket":"/bridge/core.sock","token_file":"/bridge/key","host_id":"local","codex_store":"codex-main","opencode_plugin":{"package":"/bridge/plugin","hook_command":"/bridge/hook"}}},"environments":{"bridge":{"variables":{"BRIDGE_NATIVE_OWNER_CHANNEL":"/bridge/ch.sock","BRIDGE_NATIVE_OWNER_DIRECTORY":"/bridge/owner"}}}})).unwrap();
        let native = render(&config, &runtime, &profile, Path::new("/native"), true).unwrap();
        assert_eq!(native["plugins"].as_array().unwrap().len(), 1);
        assert_eq!(
            native["plugins"][0]["package"],
            "/native/bridge-opencode/plugin"
        );
        assert_eq!(
            native["plugins"][0]["options"]["hookCommand"],
            "/native/bridge-opencode/bridge-hook"
        );
        assert!(
            render(&config, &runtime, &profile, Path::new("/native"), false).unwrap()["plugins"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        config.mcp.insert(
            "pool".into(),
            serde_json::from_value(json!({"transport":"stdio","command":"/backend/pool","args":["mcp"],"approval_mode":"approve"})).unwrap(),
        );
        config.mcp.insert(
            agent_run_domain::worker::SERVER_NAME.into(),
            serde_json::from_value(
                json!({"transport":"stdio","command":"/backend/worker","approval_mode":"approve"}),
            )
            .unwrap(),
        );
        profile.mcp = vec!["pool".into(), agent_run_domain::worker::SERVER_NAME.into()];
        let projected = render(&config, &runtime, &profile, Path::new("/native"), true).unwrap();
        assert_eq!(
            projected["mcp"]["servers"]["pool"]["command"],
            json!([
                "/native/bridge-opencode/bridge-hook",
                "mcp-proxy",
                "/bridge/owner",
                "pool",
                "/backend/pool",
                "mcp"
            ])
        );
        assert_eq!(
            projected["mcp"]["servers"][agent_run_domain::worker::SERVER_NAME]["command"],
            json!([
                "/backend/worker",
                "--context-file",
                "/native/worker-mcp/opencode-context.json"
            ])
        );
        assert_eq!(
            projected["plugins"][0]["options"]["mcpServers"],
            json!(["pool"])
        );
        assert_eq!(
            projected["plugins"][0]["options"]["contextDirectory"],
            "/bridge/owner"
        );
        for constraint in [Constraint::UnixIpcIsolation, Constraint::McpIpcIsolation] {
            profile.required_constraints = std::collections::BTreeSet::from([constraint]);
            assert!(
                render(&config, &runtime, &profile, Path::new("/native"), true).unwrap()["plugins"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        }
        profile.required_constraints.clear();
        // Context delivery is added only when configured.
        assert!(projected["plugins"][0]["options"].get("inject").is_none());
        for (pull_generation, expected) in [
            (None, json!({"timeoutMs":15000})),
            (Some(2), json!({"timeoutMs":15000,"pullGeneration":2})),
        ] {
            let bridge = config.delivery.bridge.as_mut().unwrap();
            bridge.opencode_plugin.as_mut().unwrap().inject =
                Some(agent_run_config::config::OpenCodeBridgeInject {
                    timeout_ms: 15000,
                    pull_generation,
                });
            let injecting = render(&config, &runtime, &profile, Path::new("/native"), true);
            assert_eq!(
                injecting.unwrap()["plugins"][0]["options"]["inject"],
                expected
            );
        }
        runtime.plugins.push("/source/agent-lsp".into());
        runtime.plugins.push("/source/plain".into());
        runtime.plugin_options.insert(
            "agent-lsp".into(),
            toml::from_str("socket = '/run/lsp.sock'").unwrap(),
        );
        let declared = render(&config, &runtime, &profile, Path::new("/native"), true).unwrap();
        assert_eq!(
            declared["plugins"][0]["package"],
            "/native/bridge-opencode/plugin"
        );
        assert_eq!(
            declared["plugins"][1],
            json!({"package":"/native/opencode-plugins/agent-lsp","options":{"socket":"/run/lsp.sock"}})
        );
        assert_eq!(declared["plugins"][2], "/native/opencode-plugins/plain");
        runtime.hooks.push(
            serde_json::from_value(json!({"event":"PreToolUse","command":["/bin/true"]})).unwrap(),
        );
        assert!(validate(&runtime, &profile).is_err());
        runtime.hooks.clear();
        runtime.plugins.clear();
        runtime.plugin_options.clear();
        runtime.environment = None;
        assert!(render(&config, &runtime, &profile, Path::new("/native"), true).is_err());
    }
}
