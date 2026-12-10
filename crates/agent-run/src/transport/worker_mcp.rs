//! Run-bound subagent MCP. No operator tools, recipient selection or Desktop relay.
use crate::cli::CliFuture;
use crate::{
    Error, Result,
    cli::{CliBroker, SocketBroker},
    error::invalid,
};
use agent_run_domain::{
    domain::AgentId,
    worker::{ENV_NAMES, NotifyRequest, WorkerToolCall},
};
use rmcp::{
    ServerHandler, ServiceExt,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ErrorData, Implementation,
        ListToolsResult, PaginatedRequestParams, ServerConfig, Tool,
    },
    service::{RequestContext, RoleServer},
};
use serde_json::{Value, json};
use std::path::Component;
use std::{
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

/// One authenticated attempt's transport context. Never serializable or Debug:
/// the token is a transient capability, not a model-supplied tool argument.
#[derive(Clone)]
pub struct WorkerProxy {
    /// Existing resident broker, restricted to authenticated private catalog/tool routes.
    broker: Arc<dyn CliBroker>,
    /// Exact run, not a moving stable-agent alias.
    run_id: AgentId,
    /// The supervisor's current attempt identity.
    attempt_id: String,
    /// Ephemeral run capability; only its hash is persisted by the broker.
    token: String,
    /// Durable proof success for this attempt, shared by server clones only.
    catalog_registered: Arc<AtomicBool>,
    /// Frozen supervisor-selected report surface; broker authorization remains authoritative.
    research: bool,
    /// Native completion catalog selected by frozen supervisor admission.
    explicit_finish: bool,
    /// Supervisor-frozen v6 catalog selection.
    watch_process: bool,
    /// Supervisor-selected managed role: with explicit finish, the surface is
    /// exactly `health_reply` and `finish`.
    managed: bool,
    /// Pool-owned schemas for this exact attempt, alongside its normal tools.
    pool_tools: Arc<OnceLock<Vec<Tool>>>,
    /// The supervisor selected pooled discovery for this attempt.
    pooled: bool,
}

/// Converts every domain-owned worker definition through the pinned SDK.
/// Invalid embedded definitions fail explicitly; no tool is silently dropped.
fn tools() -> std::result::Result<Vec<Tool>, ErrorData> {
    agent_run_domain::tools::worker_tools_json()
        .into_iter()
        .map(|tool| {
            serde_json::from_value(tool)
                .map_err(|_| ErrorData::internal_error("invalid worker registry", None))
        })
        .collect()
}

impl WorkerProxy {
    /// Returns the role-bound embedded surface. Research adds only the report
    /// writer; legacy ordinary workers retain their exact five-tool inventory.
    /// Explicit mode adds only finish, with no additional role authority. A
    /// managed role serves only the completion tools.
    fn tools(&self) -> std::result::Result<Vec<Tool>, ErrorData> {
        let mut tools = self.base_tools()?;
        if let Some(pool_tools) = self.pool_tools.get() {
            tools.extend(pool_tools.iter().cloned());
        }
        Ok(tools)
    }

    /// The plain explicit worker (not managed, research or process-watching)
    /// also serves `wait`, registered as catalog v7.
    fn wait_enabled(&self) -> bool {
        self.explicit_finish && !self.managed && !self.research && !self.watch_process
    }

    /// Loads the embedded profile inventory used by the existing health proof.
    fn base_tools(&self) -> std::result::Result<Vec<Tool>, ErrorData> {
        if self.explicit_finish {
            let catalog = if self.watch_process {
                agent_run_domain::worker::watch_tools_json(self.managed)
            } else if self.managed {
                agent_run_domain::worker::managed_tools_json()
            } else if self.wait_enabled() {
                agent_run_domain::worker::wait_tools_json()
            } else {
                agent_run_domain::worker::finish_tools_json(self.research)
            };
            return catalog
                .into_iter()
                .map(|tool| {
                    serde_json::from_value(tool).map_err(|_| {
                        ErrorData::internal_error("invalid finish worker registry", None)
                    })
                })
                .collect();
        }
        if !self.research {
            return tools();
        }
        agent_run_domain::worker::research_tools_json()
            .into_iter()
            .map(|tool| {
                serde_json::from_value(tool).map_err(|_| {
                    ErrorData::internal_error("invalid research worker registry", None)
                })
            })
            .collect()
    }

    /// Fetches this attempt's Pool schemas from the authenticated broker.
    async fn load_pool_tools(&self) -> Result<()> {
        use agent_run_domain::pool_chat::{CATALOG_METHOD, CatalogRequest};
        let request = CatalogRequest {
            run_id: self.run_id.clone(),
            attempt_id: self.attempt_id.clone(),
            token: self.token.clone(),
        };
        let value = self
            .broker
            .call(CATALOG_METHOD, serde_json::to_value(request)?)
            .await?;
        let tools = serde_json::from_value(value)
            .map_err(|_| Error::Runtime("invalid Agent Pool tool catalog".into()))?;
        let _ = self.pool_tools.set(tools);
        Ok(())
    }

    /// Forwards arguments verbatim and renders Pool's original MCP content.
    async fn call_pool(&self, name: &str, input: Value) -> CallToolResult {
        let call = WorkerToolCall {
            run_id: self.run_id.clone(),
            attempt_id: self.attempt_id.clone(),
            token: self.token.clone(),
            tool: name.to_owned(),
            input,
        };
        let result = async {
            let result = self
                .broker
                .call(
                    agent_run_domain::worker::TOOL_METHOD,
                    serde_json::to_value(call)?,
                )
                .await?;
            serde_json::from_value(result)
                .map_err(|_| Error::Runtime("invalid Agent Pool MCP content".into()))
        }
        .await;
        result.unwrap_or_else(|error| super::mcp_text::failure_result(name, &error, None, None))
    }

    /// Registers this actual native catalog once per exact immutable attempt.
    /// Only an explicit successful broker receipt is memoized across clones;
    /// errors, unknown replies and timeouts remain retryable on legitimate
    /// discovery/calls and never prevent healthy ordinary MCP startup.
    async fn register_catalog(&self) {
        if self.catalog_registered.load(Ordering::Acquire) {
            return;
        }
        let proof = agent_run_domain::worker::WorkerCatalogProof {
            run_id: self.run_id.clone(),
            attempt_id: self.attempt_id.clone(),
            token: self.token.clone(),
            version: if self.watch_process {
                agent_run_domain::worker::WATCH_CATALOG_VERSION
            } else if self.wait_enabled() {
                agent_run_domain::worker::WAIT_CATALOG_VERSION
            } else if self.explicit_finish {
                agent_run_domain::worker::FINISH_CATALOG_VERSION
            } else {
                agent_run_domain::worker::WORKER_CATALOG_VERSION
            },
            digest: if self.watch_process {
                agent_run_domain::worker::watch_catalog_digest(self.managed)
            } else if self.explicit_finish && self.managed {
                agent_run_domain::worker::managed_catalog_digest()
            } else if self.wait_enabled() {
                agent_run_domain::worker::wait_catalog_digest()
            } else if self.explicit_finish {
                agent_run_domain::worker::finish_catalog_digest(self.research)
            } else if self.research {
                agent_run_domain::worker::research_catalog_digest()
            } else {
                agent_run_domain::worker::worker_catalog_digest()
            },
        };
        if let Ok(value) = serde_json::to_value(proof)
            && let Ok(Ok(receipt)) = tokio::time::timeout(
                std::time::Duration::from_millis(250),
                self.broker
                    .call(agent_run_domain::worker::CATALOG_METHOD, value),
            )
            .await
            && receipt["registered"] == true
        {
            self.catalog_registered.store(true, Ordering::Release);
        }
    }

    /// Validate model arguments locally, attach immutable hidden context and
    /// route one fixed catalog tool through the private broker method. Unknown
    /// tools/arguments cannot reach an operator dispatch path.
    async fn call(&self, name: &str, arguments: Value) -> rmcp::model::CallToolResult {
        let tool = match agent_run_domain::worker::WorkerTool::parse(name) {
            Some(tool) => tool,
            None => {
                return super::mcp_text::error_result(
                    "unknown_tool",
                    "worker MCP exposes only its fixed tool catalog",
                );
            }
        };
        if tool == agent_run_domain::worker::WorkerTool::WatchProcess && !self.watch_process {
            return super::mcp_text::error_result(
                "unknown_tool",
                "process observation is disabled for this worker",
            );
        }
        if tool == agent_run_domain::worker::WorkerTool::Wait && !self.wait_enabled() {
            return super::mcp_text::error_result(
                "unknown_tool",
                "wait is not available to this worker",
            );
        }
        // The broker repeats these strict domain checks authoritatively.
        use agent_run_domain::worker::WorkerTool;
        let validated = match tool {
            WorkerTool::Wait => agent_run_domain::worker::WaitRequest::decode(arguments)
                .and_then(|input| Ok(serde_json::to_value(input)?)),
            WorkerTool::WatchProcess => {
                agent_run_domain::process_watch::WatchRequest::decode(arguments)
                    .and_then(|input| Ok(serde_json::to_value(input)?))
            }
            WorkerTool::HealthReply => validated_input(
                arguments,
                name,
                agent_run_domain::health::PingReply::validate,
            ),
            WorkerTool::Finish => agent_run_domain::worker::FinishRequest::decode(arguments)
                .and_then(|input| Ok(serde_json::to_value(input)?)),
            WorkerTool::Notify => validated_input(arguments, name, NotifyRequest::validate),
            WorkerTool::SaveReport => validated_input(
                arguments,
                name,
                agent_run_domain::worker::SaveReportRequest::validate,
            ),
        };
        let arguments = match validated {
            Ok(arguments) => arguments,
            Err(error) if tool == WorkerTool::Finish => {
                return super::mcp_text::finish_error_result(
                    error.public().kind,
                    &error.public().message,
                );
            }
            Err(error) => {
                return super::mcp_text::error_result(error.public().kind, &error.public().message);
            }
        };
        let request_id = arguments["request_id"].as_str().map(str::to_owned);
        let call = WorkerToolCall {
            run_id: self.run_id.clone(),
            attempt_id: self.attempt_id.clone(),
            token: self.token.clone(),
            tool: tool.as_str().to_owned(),
            input: arguments,
        };
        let broker = self.broker.clone();
        // A disconnected worker wait does not cancel an in-flight durable
        // write. Retrying with the same request_id resolves the uncertain
        // result idempotently.
        let result = tokio::spawn(async move {
            broker
                .call(
                    agent_run_domain::worker::TOOL_METHOD,
                    serde_json::to_value(call)?,
                )
                .await
        })
        .await;
        match result {
            Ok(Ok(value)) => self.render(tool, value, request_id.as_deref()),
            Ok(Err(error)) => {
                super::mcp_text::failure_result(name, &error, request_id.as_deref(), None)
            }
            Err(_) => super::mcp_text::failure_result(
                name,
                &Error::Runtime("worker wait ended".into()),
                request_id.as_deref(),
                None,
            ),
        }
    }

    /// Renders one closed typed tool view.
    /// Receipt capture precedes presentation, preserving writes and retry identities.
    fn render(
        &self,
        tool: agent_run_domain::worker::WorkerTool,
        value: Value,
        request_id: Option<&str>,
    ) -> rmcp::model::CallToolResult {
        if matches!(
            tool,
            agent_run_domain::worker::WorkerTool::HealthReply
                | agent_run_domain::worker::WorkerTool::Wait
        ) {
            return rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(
                value.to_string(),
            )]);
        }
        if tool == agent_run_domain::worker::WorkerTool::Finish {
            return match serde_json::from_value::<agent_run_domain::worker::FinishReceipt>(value) {
                Ok(receipt) => {
                    rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(
                        serde_json::to_string(&receipt).unwrap_or_default(),
                    )])
                }
                Err(_) => super::mcp_text::error_result(
                    "invalid_finish_receipt",
                    "Finish receipt is uncertain; retry the exact same payload.",
                ),
            };
        }
        if tool == agent_run_domain::worker::WorkerTool::SaveReport {
            return match serde_json::from_value::<agent_run_domain::worker::SaveReportReceipt>(
                value,
            ) {
                Ok(receipt) => {
                    rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(
                        format!(
                            "Report saved: {} ({} bytes, sha256={}, duplicate={}). Verify it with the final answer; this receipt is not task completion.",
                            serde_json::to_string(&receipt.filename).unwrap_or_default(),
                            receipt.bytes,
                            receipt.sha256,
                            receipt.duplicate
                        ),
                    )])
                }
                Err(_) => super::mcp_text::error_result(
                    "invalid_report_receipt",
                    "Report outcome is uncertain; reconcile the same filename and content.",
                ),
            };
        }
        super::mcp_text::success_result_with_request(tool.as_str(), &value, request_id)
    }
}

/// Decodes one strict domain input, validates its semantic bounds, then serializes
/// only that input. The tool name selects a fixed safe shape-error diagnostic.
fn validated_input<T: serde::de::DeserializeOwned + serde::Serialize>(
    arguments: Value,
    tool: &str,
    validate: fn(&T) -> Result<()>,
) -> Result<Value> {
    let invalid = || {
        if tool == "notify_orchestrator" {
            invalid_report()
        } else {
            invalid_arguments(tool)
        }
    };
    let input: T = serde_json::from_value(arguments).map_err(|_| invalid())?;
    validate(&input)?;
    serde_json::to_value(input).map_err(|_| invalid())
}

/// The historical report-argument rejection text.
fn invalid_report() -> crate::Error {
    crate::Error::Validation("unknown, missing, or incorrectly typed report argument".into())
}

/// One bounded per-tool argument rejection.
fn invalid_arguments(tool: &str) -> crate::Error {
    crate::Error::Validation(format!(
        "unknown, missing, or incorrectly typed {tool} argument"
    ))
}

impl ServerHandler for WorkerProxy {
    /// Malformed known methods remain protocol errors, using the shared SDK
    /// fallback classification; no custom method can reach the operator broker.
    async fn on_custom_request(
        &self,
        request: rmcp::model::CustomRequest,
        _: RequestContext<RoleServer>,
    ) -> std::result::Result<rmcp::model::CustomResult, ErrorData> {
        Err(super::mcp::unparsed_request_error(&request.method))
    }

    /// Advertise tools only; this surface has no resources, prompts or operator capabilities.
    fn get_info(&self) -> ServerConfig {
        let mut info = ServerConfig::default();
        info.capabilities = serde_json::from_value(json!({"tools":{"listChanged":false}}))
            .expect("static capabilities");
        info.server_info = Implementation::new("agent-run-worker", env!("CARGO_PKG_VERSION"));
        let catalog = if self.explicit_finish {
            "mode-bound explicit-finish catalog"
        } else if self.research {
            "fixed six-tool research catalog"
        } else {
            "fixed five-tool catalog"
        };
        info.instructions = Some(format!(
            "This private surface exposes the {catalog} for the supervisor-bound attempt. Receipts confirm durable recording, never delivery, reading, approval or completion. Reconcile uncertainty with the same request_id and content; never send credentials."
        ));
        if self.explicit_finish {
            info.instructions=Some("This private MCP binds the CURRENT execution. A supervised explicit resume admits a new execution in retained native history; earlier finish receipts do not close this one. Preserve earlier summaries and finish the current assigned task with its own new summary. End a turn while waiting for an event; this execution stays active. Stop after this execution's own accepted finish. Retry its uncertain finish with identical payload. Receipts are intent, not cleanup or owner approval. Other tools keep their bounded role authority.".into());
        }
        info
    }

    /// Return the entire bounded worker registry without pagination;
    /// 2026-07-28 requests also carry cache hints.
    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> std::result::Result<ListToolsResult, ErrorData> {
        self.register_catalog().await;
        if self.pooled && self.pool_tools.get().is_none() {
            self.load_pool_tools()
                .await
                .map_err(|error| ErrorData::internal_error(error.public().message, None))?;
        }
        Ok(super::mcp_cache::tools_list_result(&context, self.tools()?))
    }

    /// Resolve only an embedded worker tool, never the operator tool table.
    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.tools()
            .ok()?
            .into_iter()
            .find(|tool| tool.name == name)
    }

    /// Execute one validated report and return compact text with no secret context.
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> std::result::Result<CallToolResponse, ErrorData> {
        // Refused before any broker contact: no catalog proof, intent or event.
        let restricted = [
            (
                agent_run_domain::worker::WorkerTool::Finish,
                SUBAGENT_FINISH_REFUSAL,
            ),
            (
                agent_run_domain::worker::WorkerTool::Wait,
                SUBAGENT_WAIT_REFUSAL,
            ),
        ]
        .into_iter()
        .find(|(tool, _)| request.name == tool.as_str());
        if let Some((_, refusal)) = restricted
            && (native_subagent(&context.meta.0.0)
                || request
                    .meta
                    .as_ref()
                    .is_some_and(|meta| native_subagent(&meta.0.0)))
        {
            return Ok(super::mcp_text::finish_error_result("PreconditionFailed", refusal).into());
        }
        self.register_catalog().await;
        let input = Value::Object(request.arguments.unwrap_or_default());
        if self
            .pool_tools
            .get()
            .is_some_and(|tools| tools.iter().any(|tool| tool.name == request.name))
        {
            return Ok(self.call_pool(&request.name, input).await.into());
        }
        if self.get_tool(&request.name).is_none() {
            return Err(ErrorData::invalid_params("unknown worker tool", None));
        }
        Ok(self.call(&request.name, input).await.into())
    }
}

/// Refusal shown to a native subagent thread that calls `finish`.
pub const SUBAGENT_FINISH_REFUSAL: &str =
    "You are a subagent: report to your parent thread; only the root agent may call finish.";

/// Refusal shown to a native subagent thread that calls `wait`.
pub const SUBAGENT_WAIT_REFUSAL: &str =
    "You are a subagent: report to your parent thread; only the root agent may call wait.";

/// Request `_meta` key under which Codex attaches its per-turn identity to
/// every MCP tool call (`codex-rs/core/src/mcp_tool_call.rs`).
const CODEX_TURN_METADATA: &str = "x-codex-turn-metadata";

/// True when harness-attached request metadata places the call in a native
/// subagent thread rather than the root thread the supervisor started.
///
/// Codex (verified against 0.167.1 source) copies the thread's identity into
/// `_meta["x-codex-turn-metadata"]`: spawned, review, compact and other
/// subagent threads carry `subagent_kind` and spawned ones `parent_thread_id`;
/// the root thread carries neither. `_meta` is written by the harness, not the
/// model. Missing or unrecognised metadata (other harnesses, older Codex)
/// keeps the historical root behaviour, so a root call is never refused here.
fn native_subagent(meta: &serde_json::Map<String, Value>) -> bool {
    let parsed;
    let turn = match meta.get(CODEX_TURN_METADATA) {
        Some(Value::Object(turn)) => turn,
        Some(Value::String(text)) if text.len() <= 64 * 1024 => {
            match serde_json::from_str::<Value>(text) {
                Ok(Value::Object(turn)) => {
                    parsed = turn;
                    &parsed
                }
                _ => return false,
            }
        }
        _ => return false,
    };
    ["parent_thread_id", "subagent_kind"].iter().any(|key| {
        turn.get(*key)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
    })
}

/// Largest private worker context file accepted (a handful of short names).
const MAX_CONTEXT_FILE: u64 = 64 * 1024;

/// Where this worker MCP's supervisor-provided attempt context comes from.
/// Never Debug: the file variant holds the capability.
enum WorkerContext {
    /// Inherited process environment (Codex `env_vars`, Claude MCP `env`).
    Environment,
    /// Private per-attempt context file (OpenCode); the environment is ignored.
    File(std::collections::BTreeMap<String, String>),
}

impl WorkerContext {
    /// Loads the context file the supervisor wrote for an OpenCode attempt.
    ///
    /// The path is opened without following a final link and must be a regular
    /// file owned by this effective user, with no group/other permissions,
    /// within a small size bound, holding one JSON object of nonempty
    /// `AGENT_RUN_WORKER_*` strings. Errors never echo its contents.
    fn from_file(path: &std::path::Path) -> Result<Self> {
        use std::io::Read as _;
        use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
        let refused = || invalid("worker MCP context file is unavailable or unsafe");
        if !path.is_absolute() {
            return Err(refused());
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(path)
            .map_err(|_| refused())?;
        let metadata = file.metadata().map_err(|_| refused())?;
        // SAFETY: geteuid has no preconditions and cannot fail.
        let euid = unsafe { libc::geteuid() };
        if !metadata.file_type().is_file()
            || metadata.uid() != euid
            || metadata.mode() & 0o077 != 0
            || metadata.len() > MAX_CONTEXT_FILE
        {
            return Err(refused());
        }
        let mut bytes = Vec::new();
        file.take(MAX_CONTEXT_FILE + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| refused())?;
        if bytes.len() as u64 > MAX_CONTEXT_FILE {
            return Err(refused());
        }
        let values: std::collections::BTreeMap<String, String> =
            serde_json::from_slice(&bytes).map_err(|_| refused())?;
        if values.iter().any(|(name, value)| {
            !name.starts_with(agent_run_adapters::worker_scope::WORKER_PREFIX) || value.is_empty()
        }) {
            return Err(refused());
        }
        Ok(Self::File(values))
    }

    /// Read a supervisor-provided nonempty UTF-8 context value. Errors deliberately
    /// omit its value so missing or corrupt capability material cannot reach stderr.
    fn required(&self, name: &str) -> Result<String> {
        self.optional(name)
            .ok_or_else(|| invalid("worker MCP requires supervisor-provided context"))
    }

    /// Reads one optional nonempty context value from this context's source only.
    fn optional(&self, name: &str) -> Option<String> {
        match self {
            Self::Environment => std::env::var(name).ok(),
            Self::File(values) => values.get(name).cloned(),
        }
        .filter(|value| !value.is_empty())
    }

    /// Whether a boolean context flag is exactly `1`.
    fn flag(&self, name: &str) -> bool {
        self.optional(name).is_some_and(|value| value == "1")
    }
}

/// A worker's inherited local endpoint, parsed before any capability is sent.
#[derive(Debug, PartialEq, Eq)]
enum WorkerEndpoint {
    Private(PathBuf),
    System { socket: PathBuf, broker_uid: u32 },
}

impl WorkerEndpoint {
    /// Refuses malformed or nonabsolute endpoints and invalid system UIDs.
    fn parse(value: &str) -> Result<Self> {
        if let Some(encoded) = value.strip_prefix("system:") {
            let (uid, path) = encoded
                .split_once(':')
                .ok_or_else(|| invalid("invalid system worker endpoint"))?;
            let broker_uid = uid
                .parse::<u32>()
                .ok()
                .ok_or_else(|| invalid("invalid system worker broker UID"))?;
            let socket = PathBuf::from(path);
            if !socket.is_absolute()
                || socket
                    .components()
                    .any(|part| matches!(part, Component::ParentDir))
            {
                return Err(invalid("system worker socket must be absolute"));
            }
            return Ok(Self::System { socket, broker_uid });
        }
        let home = PathBuf::from(value);
        if !home.is_absolute() {
            return Err(invalid("worker MCP home must be absolute"));
        }
        Ok(Self::Private(home))
    }
}

/// Worker client for the shared endpoint; the kernel peer UID is checked before send.
struct SystemWorkerBroker {
    socket: PathBuf,
    broker_uid: u32,
}

impl CliBroker for SystemWorkerBroker {
    /// Sends a worker request only to the expected broker identity.
    fn call<'a>(&'a self, method: &'a str, params: Value) -> CliFuture<'a> {
        Box::pin(super::socket::client_at(
            &self.socket,
            self.broker_uid,
            method,
            params,
        ))
    }
}

/// Serve until stdin EOF using only supervisor-provided attempt context and
/// bounded frames: the inherited environment, or exclusively the private
/// per-attempt `context_file` when one is named (OpenCode, whose tools must not
/// inherit the capability). Never opens SQLite, loads config, starts a broker
/// or invokes the Desktop host.
pub async fn serve_from_env(context_file: Option<&std::path::Path>) -> Result<()> {
    let context = match context_file {
        Some(path) => WorkerContext::from_file(path)?,
        None => WorkerContext::Environment,
    };
    let endpoint = WorkerEndpoint::parse(&context.required(ENV_NAMES[0])?)?;
    let broker: Arc<dyn CliBroker> = match endpoint {
        WorkerEndpoint::Private(home) => Arc::new(SocketBroker { home }),
        WorkerEndpoint::System { socket, broker_uid } => {
            Arc::new(SystemWorkerBroker { socket, broker_uid })
        }
    };
    let run_id = context
        .required(ENV_NAMES[1])?
        .parse()
        .map_err(|_| invalid("invalid worker run identity"))?;
    let attempt_id = context.required(ENV_NAMES[2])?;
    let token = context.required(ENV_NAMES[3])?;
    if attempt_id.len() > 128 || token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(invalid("invalid worker capability"));
    }
    super::mcp_text::initialize()?;
    tools().map_err(|_| Error::Runtime("worker registry initialization failed".into()))?;
    let proxy = WorkerProxy {
        broker,
        run_id,
        attempt_id,
        token,
        catalog_registered: Arc::new(AtomicBool::new(false)),
        research: context.flag(agent_run_domain::worker::RESEARCH_ENV),
        explicit_finish: context.flag(agent_run_domain::worker::FINISH_ENV),
        watch_process: context.flag(agent_run_domain::worker::WATCH_ENV),
        managed: context.flag(agent_run_domain::worker::MANAGED_ENV),
        pool_tools: Arc::default(),
        pooled: context.flag(agent_run_domain::worker::POOL_CHAT_ENV),
    };
    // The managed surface exists only in explicit, non-research mode; any
    // other combination is a supervisor contract error, never a wider catalog.
    if proxy.managed && (!proxy.explicit_finish || proxy.research || proxy.pooled) {
        return Err(invalid("invalid managed worker context"));
    }
    if proxy.watch_process && (!proxy.explicit_finish || proxy.research) {
        return Err(invalid("invalid process watch worker context"));
    }
    proxy.register_catalog().await;
    if proxy.pooled
        && let Err(error) = proxy.load_pool_tools().await
    {
        // Discovery retries and returns a protocol error if Pool is still unavailable.
        eprintln!(
            "Agent Pool worker catalog unavailable: {}",
            error.public().message
        );
    }
    let service = proxy
        .serve((
            super::mcp::BoundedReader::new(),
            super::mcp::BoundedStdout::new(),
        ))
        .await
        .map_err(|_| Error::Runtime("worker MCP initialization failed".into()))?;
    service
        .waiting()
        .await
        .map_err(|_| Error::Runtime("worker MCP transport failed".into()))?;
    Ok(())
}

#[cfg(test)]
mod tests {

    /// Private homes keep their existing shape; Linux system endpoints require
    /// an absolute socket and numeric broker UID before capability transmission.
    #[test]
    fn worker_endpoint_rejects_invalid_locations() {
        assert_eq!(
            WorkerEndpoint::parse("/home/example").unwrap(),
            WorkerEndpoint::Private("/home/example".into())
        );
        assert!(WorkerEndpoint::parse("relative/home").is_err());
        {
            assert_eq!(
                WorkerEndpoint::parse("system:1000:/run/agent-run/api.sock").unwrap(),
                WorkerEndpoint::System {
                    socket: "/run/agent-run/api.sock".into(),
                    broker_uid: 1000
                }
            );
            for bad in [
                "system:1000:relative",
                "system:1000:/run/../api.sock",
                "system:no:/run/api.sock",
            ] {
                assert!(WorkerEndpoint::parse(bad).is_err(), "{bad}");
            }
        }
    }

    /// Completion mode adds finish and health_reply; research adds its confined report
    /// writer. No mode exposes operator launches, shell or arbitrary writes.
    #[test]
    fn research_inventory_preserves_grants_and_explicit_callbacks() {
        let mut proxy = WorkerProxy {
            broker: Arc::new(Broker::default()),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: false,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: false,
        };
        let ordinary = proxy.tools().unwrap();
        assert_eq!(ordinary.len(), 1);
        assert!(proxy.get_tool("save_report").is_none());
        proxy.research = true;
        let research = proxy.tools().unwrap();
        assert_eq!(research.len(), 2);
        assert!(
            ordinary
                .iter()
                .all(|tool| research.iter().any(|item| item.name == tool.name))
        );
        assert!(proxy.get_tool("save_report").is_some());
        for research in [false, true] {
            proxy.research = research;
            proxy.explicit_finish = true;
            // Plain explicit workers add `wait` (4 tools); research keeps its confined 4.
            assert_eq!(proxy.tools().unwrap().len(), 4);
            assert_eq!(proxy.get_tool("wait").is_some(), !research);
            assert!(proxy.get_tool("finish").is_some());
            assert!(proxy.get_tool("health_reply").is_some());
            assert_eq!(proxy.get_tool("save_report").is_some(), research);
        }
        for name in ["start", "resume", "Bash", "exec_command", "write_file"] {
            assert!(proxy.get_tool(name).is_none(), "{name}");
        }
        // A managed role serves exactly the completion tools.
        proxy.research = false;
        proxy.managed = true;
        let managed: Vec<_> = proxy
            .tools()
            .unwrap()
            .iter()
            .map(|tool| tool.name.to_string())
            .collect();
        assert_eq!(managed, agent_run_domain::worker::MANAGED_TOOLS);
        for name in [
            "pool_post",
            "pool_read",
            "notify_orchestrator",
            "save_report",
        ] {
            assert!(proxy.get_tool(name).is_none(), "{name}");
        }
    }

    /// The managed proof names the managed catalog at the completion version.
    #[tokio::test]
    async fn managed_catalog_proof_is_completion_only() {
        let broker = Arc::new(Broker::default());
        let proxy = WorkerProxy {
            broker: broker.clone(),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: true,
            watch_process: false,
            managed: true,
            pool_tools: Arc::default(),
            pooled: false,
        };
        proxy.register_catalog().await;
        let calls = broker.0.lock().unwrap();
        assert_eq!(calls[0].0, agent_run_domain::worker::CATALOG_METHOD);
        let digest = calls[0].1["digest"].as_str().unwrap();
        assert_eq!(digest, agent_run_domain::worker::managed_catalog_digest());
        assert!(agent_run_domain::worker::known_worker_catalog(
            calls[0].1["version"].as_u64().unwrap() as u32,
            digest
        ));
        assert_eq!(
            calls[0].1["version"],
            agent_run_domain::worker::FINISH_CATALOG_VERSION
        );
    }

    use super::*;
    use crate::cli::CliFuture;
    use std::sync::Mutex;

    /// Records broker calls without executing a run or touching production state.
    #[derive(Default)]
    struct Broker(Mutex<Vec<(String, Value)>>);
    impl CliBroker for Broker {
        /// Return a compact fake queue receipt while retaining the private request for assertions.
        fn call<'a>(&'a self, method: &'a str, params: Value) -> CliFuture<'a> {
            Box::pin(async move {
                self.0.lock().unwrap().push((method.into(), params));
                Ok(json!({"notification_id":"ntf_test","state":"pending","duplicate":false}))
            })
        }
    }

    /// Finite catalog-only broker double: failure, timeout, unknown reply, then
    /// explicit success. Counts RPCs without persisting transient capability data.
    #[derive(Default)]
    struct CatalogBroker(std::sync::atomic::AtomicUsize);

    impl CliBroker for CatalogBroker {
        /// Checks the immutable private route/context and models startup races;
        /// no provider or socket is contacted and every delayed reply is finite.
        fn call<'a>(&'a self, method: &'a str, params: Value) -> CliFuture<'a> {
            Box::pin(async move {
                assert_eq!(method, agent_run_domain::worker::CATALOG_METHOD);
                assert_eq!(params["attempt_id"], "attempt");
                match self.0.fetch_add(1, Ordering::Relaxed) {
                    0 => Err(Error::Runtime("fixture broker unavailable".into())),
                    1 => {
                        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                        Ok(json!({"registered":true}))
                    }
                    2 => Ok(json!({"unconfirmed":true})),
                    _ => Ok(json!({"registered":true})),
                }
            })
        }
    }

    /// Failed/late/unknown startup proof retries; verified success suppresses
    /// subsequent hello RPCs for both the current proxy and its server clones.
    #[tokio::test]
    async fn catalog_registration_retries_unknown_and_memoizes_only_success() {
        let broker = Arc::new(CatalogBroker::default());
        let proxy = WorkerProxy {
            broker: broker.clone(),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: false,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: false,
        };
        for _ in 0..3 {
            proxy.register_catalog().await;
            assert!(!proxy.catalog_registered.load(Ordering::Acquire));
        }
        proxy.register_catalog().await;
        assert!(proxy.catalog_registered.load(Ordering::Acquire));
        proxy.register_catalog().await;
        proxy.clone().register_catalog().await;
        assert_eq!(broker.0.load(Ordering::Relaxed), 4);
    }

    /// Operator tools and destination injection never reach the broker; valid
    /// reports carry fixed run context and return plain text without the capability.
    #[tokio::test]
    async fn worker_surface_is_separate_and_bound() {
        let broker = Arc::new(Broker::default());
        let proxy = WorkerProxy {
            broker: broker.clone(),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: false,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: false,
        };
        let names: Vec<_> = tools()
            .unwrap()
            .iter()
            .map(|tool| tool.name.to_string())
            .collect();
        assert_eq!(names, ["notify_orchestrator"]);
        for name in [
            "start",
            "resume",
            "cancel",
            "steer",
            "tools",
            agent_run_domain::worker::METHOD,
        ] {
            assert!(proxy.get_tool(name).is_none());
            assert_eq!(proxy.call(name, json!({})).await.is_error, Some(true));
        }
        for extra in ["orchestrator", "thread_id", "run_id", "token"] {
            let mut input = json!({"request_id":"report-1","message":"Found an issue"});
            input[extra] = json!("forged");
            assert_eq!(
                proxy.call("notify_orchestrator", input).await.is_error,
                Some(true)
            );
        }
        assert!(broker.0.lock().unwrap().is_empty());
        let result = proxy
            .call(
                "notify_orchestrator",
                json!({"request_id":"report-1","message":"Found an issue"}),
            )
            .await;
        assert_ne!(result.is_error, Some(true));
        let rendered = serde_json::to_string(&result).unwrap();
        assert!(rendered.contains("ntf_test"));
        assert!(!rendered.contains(&proxy.token));
        let calls = broker.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, agent_run_domain::worker::TOOL_METHOD);
        assert_eq!(calls[0].1["run_id"], proxy.run_id.as_str());
        assert_eq!(calls[0].1["attempt_id"], "attempt");
        assert_eq!(calls[0].1["token"], proxy.token);
        assert!(!crate::dispatch::is_tool("notify_orchestrator"));
    }

    /// Plain and structured finish arguments reach the broker as the decoded
    /// strict payload; a structured call without status, or with an unknown
    /// field, is refused locally without echoing its values.
    #[tokio::test]
    async fn finish_forwards_plain_and_structured_results() {
        let broker = Arc::new(Broker::default());
        let proxy = WorkerProxy {
            broker: broker.clone(),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: true,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: false,
        };
        let structured = json!({"status":"done","summary":"Done.","changes":"none",
            "checks":[{"command":"cargo test","result":"passed"}],"unverified":[],"next":"none"});
        let mut missing_status = structured.clone();
        missing_status.as_object_mut().unwrap().remove("status");
        let mut unknown = structured.clone();
        unknown["secret_field"] = json!("hidden-value");
        for refused in [missing_status, unknown] {
            let result = proxy.call("finish", refused).await;
            assert_eq!(result.is_error, Some(true));
            assert!(
                !serde_json::to_string(&result)
                    .unwrap()
                    .contains("hidden-value")
            );
        }
        assert!(broker.0.lock().unwrap().is_empty());
        proxy.call("finish", json!({"summary":"Plain."})).await;
        proxy.call("finish", structured.clone()).await;
        let calls = broker.0.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].1["tool"], "finish");
        assert_eq!(
            calls[0].1["input"],
            json!({"summary":"Plain.","status":"done"})
        );
        assert_eq!(calls[1].1["input"], structured);
    }

    /// Codex turn metadata identifies subagent threads by `parent_thread_id`
    /// or `subagent_kind`; root, absent and malformed metadata stay root.
    #[test]
    fn native_subagent_reads_only_codex_subagent_lineage() {
        let meta = |value: Value| value.as_object().unwrap().clone();
        let root =
            json!({"x-codex-turn-metadata":{"session_id":"s","thread_id":"root","turn_id":"t"}});
        assert!(!native_subagent(&meta(root)));
        assert!(!native_subagent(&meta(json!({}))));
        assert!(!native_subagent(&meta(
            json!({"x-codex-turn-metadata":"not json"})
        )));
        assert!(!native_subagent(&meta(
            json!({"x-codex-turn-metadata":{"thread_id":"root","parent_thread_id":""}})
        )));
        assert!(native_subagent(&meta(json!({"x-codex-turn-metadata":{
            "thread_id":"child","parent_thread_id":"root","subagent_kind":"thread_spawn"}}))));
        assert!(native_subagent(&meta(
            json!({"x-codex-turn-metadata":{"thread_id":"review","subagent_kind":"review"}})
        )));
        assert!(native_subagent(&meta(json!({"x-codex-turn-metadata":
            "{\"thread_id\":\"child\",\"parent_thread_id\":\"root\"}"}))));
    }

    /// Two native threads share one worker MCP: the subagent's `finish` is
    /// refused before any broker contact (no catalog proof, intent or event),
    /// with the fixed instruction; the root thread's `finish` reaches the broker.
    #[tokio::test]
    async fn subagent_finish_is_refused_and_root_finish_is_forwarded() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let broker = Arc::new(Broker::default());
        let proxy = WorkerProxy {
            broker: broker.clone(),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: true,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: false,
        };
        let (mut input_writer, input_reader) = tokio::io::duplex(64 * 1024);
        let (output_writer, output_reader) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            proxy
                .serve((input_reader, output_writer))
                .await
                .unwrap()
                .waiting()
                .await
        });
        let mut output = BufReader::new(output_reader);
        let mut call = async |id: u64, turn: Value| -> Value {
            let request = json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{
            "name":"finish","arguments":{"summary":"Done."},
            "_meta":{
                "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                "io.modelcontextprotocol/clientCapabilities":{},
                "callId":"call",
                "x-codex-turn-metadata":turn
            }}});
            input_writer
                .write_all(format!("{request}\n").as_bytes())
                .await
                .unwrap();
            let mut line = String::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                output.read_line(&mut line),
            )
            .await
            .unwrap()
            .unwrap();
            serde_json::from_str(&line).unwrap()
        };
        let child = call(
            1,
            json!({"session_id":"root","thread_id":"child","parent_thread_id":"root",
                "subagent_kind":"thread_spawn"}),
        )
        .await;
        assert_eq!(child["result"]["isError"], true, "{child}");
        assert!(
            child.to_string().contains(SUBAGENT_FINISH_REFUSAL),
            "{child}"
        );
        assert!(broker.0.lock().unwrap().is_empty());
        let root = call(2, json!({"session_id":"root","thread_id":"root"})).await;
        assert!(root.get("result").is_some(), "{root}");
        {
            let calls = broker.0.lock().unwrap();
            let finishes: Vec<_> = calls
                .iter()
                .filter(|(method, params)| {
                    method == agent_run_domain::worker::TOOL_METHOD && params["tool"] == "finish"
                })
                .collect();
            assert_eq!(finishes.len(), 1);
            assert_eq!(
                finishes[0].1["input"],
                json!({"summary":"Done.","status":"done"})
            );
        }
        drop(input_writer);
        let _ = server.await;
    }

    /// `wait` is served in catalog v7 to the plain explicit worker only, is
    /// refused to a native subagent before any broker contact, validates locally
    /// and reaches the broker for the root thread.
    #[tokio::test]
    async fn wait_is_root_only_and_plain_explicit_only() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let make = |explicit: bool, managed: bool, watch: bool, research: bool| WorkerProxy {
            broker: Arc::new(Broker::default()),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research,
            explicit_finish: explicit,
            watch_process: watch,
            managed,
            pool_tools: Arc::default(),
            pooled: false,
        };
        assert!(make(true, false, false, false).get_tool("wait").is_some());
        for (explicit, managed, watch, research) in [
            (false, false, false, false),
            (true, true, false, false),
            (true, false, true, false),
            (true, false, false, true),
        ] {
            assert!(
                make(explicit, managed, watch, research)
                    .get_tool("wait")
                    .is_none(),
                "{explicit} {managed} {watch} {research}"
            );
        }
        let broker = Arc::new(Broker::default());
        let mut proxy = make(true, false, false, false);
        proxy.broker = broker.clone();
        let (mut input_writer, input_reader) = tokio::io::duplex(64 * 1024);
        let (output_writer, output_reader) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            proxy
                .serve((input_reader, output_writer))
                .await
                .unwrap()
                .waiting()
                .await
        });
        let mut output = BufReader::new(output_reader);
        let mut call = async |id: u64, arguments: Value, turn: Value| -> Value {
            let request = json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{
            "name":"wait","arguments":arguments,
            "_meta":{
                "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                "io.modelcontextprotocol/clientCapabilities":{},
                "callId":"call",
                "x-codex-turn-metadata":turn
            }}});
            input_writer
                .write_all(format!("{request}\n").as_bytes())
                .await
                .unwrap();
            let mut line = String::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                output.read_line(&mut line),
            )
            .await
            .unwrap()
            .unwrap();
            serde_json::from_str(&line).unwrap()
        };
        let child = call(
            1,
            json!({"reason":"tests","pid":4242}),
            json!({"session_id":"root","thread_id":"child","parent_thread_id":"root",
                "subagent_kind":"thread_spawn"}),
        )
        .await;
        assert_eq!(child["result"]["isError"], true, "{child}");
        assert!(child.to_string().contains(SUBAGENT_WAIT_REFUSAL), "{child}");
        assert!(broker.0.lock().unwrap().is_empty());
        let invalid = call(
            2,
            json!({"reason":"tests","pid":1}),
            json!({"session_id":"root","thread_id":"root"}),
        )
        .await;
        assert_eq!(invalid["result"]["isError"], true, "{invalid}");
        assert!(
            broker
                .0
                .lock()
                .unwrap()
                .iter()
                .all(|(_, params)| params["tool"] != "wait"),
            "an invalid wait never reaches the broker"
        );
        let root = call(
            3,
            json!({"reason":"cargo check","pid":4242,"timeout_seconds":600}),
            json!({"session_id":"root","thread_id":"root"}),
        )
        .await;
        assert!(root.get("result").is_some(), "{root}");
        {
            let calls = broker.0.lock().unwrap();
            let waits: Vec<_> = calls
                .iter()
                .filter(|(method, params)| {
                    method == agent_run_domain::worker::TOOL_METHOD && params["tool"] == "wait"
                })
                .collect();
            assert_eq!(waits.len(), 1);
            assert_eq!(
                waits[0].1["input"],
                json!({"reason":"cargo check","pid":4242,"timeout_seconds":600})
            );
            let proof: Vec<_> = calls
                .iter()
                .filter(|(method, _)| method == agent_run_domain::worker::CATALOG_METHOD)
                .collect();
            assert_eq!(
                proof[0].1["version"],
                agent_run_domain::worker::WAIT_CATALOG_VERSION
            );
            assert_eq!(
                proof[0].1["digest"],
                agent_run_domain::worker::wait_catalog_digest()
            );
        }
        drop(input_writer);
        let _ = server.await;
    }

    /// Finish validation refusals keep the whole field diagnosis and example
    /// visible instead of the generic 160-character error label.
    #[tokio::test]
    async fn finish_refusal_shows_field_and_example() {
        let proxy = WorkerProxy {
            broker: Arc::new(Broker::default()),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: true,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: false,
        };
        let result = proxy
            .call(
                "finish",
                json!({"status":"done","summary":"Done.","changes":"none","next":"none"}),
            )
            .await;
        assert_eq!(result.is_error, Some(true));
        let value = serde_json::to_value(&result).unwrap();
        let text = value["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("checks, unverified"), "{text}");
        assert!(text.contains("Minimal valid example"), "{text}");
        assert!(text.contains(r#"\"next\":\"none\"}"#), "{text}");
        assert!(!text.contains("[shortened]"), "{text}");
    }

    /// Launch-selected pooled discovery stays authoritative after two proof timeouts.
    #[tokio::test]
    async fn pooled_discovery_survives_both_catalog_proof_timeouts() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        #[derive(Default)]
        struct DelayedProof {
            proof_calls: AtomicUsize,
            pool_calls: AtomicUsize,
        }
        impl CliBroker for DelayedProof {
            /// Withholds proof acknowledgements while answering Pool schema requests.
            fn call<'a>(&'a self, method: &'a str, _: Value) -> CliFuture<'a> {
                Box::pin(async move {
                    if method == agent_run_domain::worker::CATALOG_METHOD {
                        self.proof_calls.fetch_add(1, Ordering::Relaxed);
                        return std::future::pending().await;
                    }
                    assert_eq!(method, agent_run_domain::pool_chat::CATALOG_METHOD);
                    self.pool_calls.fetch_add(1, Ordering::Relaxed);
                    Err(Error::Runtime("Agent Pool fixture unavailable".into()))
                })
            }
        }

        let broker = Arc::new(DelayedProof::default());
        let proxy = WorkerProxy {
            broker: broker.clone(),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::default(),
            research: false,
            explicit_finish: true,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: true,
        };
        proxy.register_catalog().await;
        let (mut input_writer, input_reader) = tokio::io::duplex(4096);
        let (output_writer, output_reader) = tokio::io::duplex(4096);
        let server = tokio::spawn(async move {
            proxy
                .serve((input_reader, output_writer))
                .await
                .unwrap()
                .waiting()
                .await
        });
        let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{
            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientCapabilities":{}
        }}});
        input_writer
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            BufReader::new(output_reader).read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        assert!(reply.get("result").is_none());
        assert_eq!(reply["error"]["message"], "Agent Pool fixture unavailable");
        assert_eq!(broker.proof_calls.load(Ordering::Relaxed), 2);
        assert_eq!(broker.pool_calls.load(Ordering::Relaxed), 1);
        drop(input_writer);
        server.await.unwrap().unwrap();
    }

    /// A raw 2026-07-28 `tools/list` (no `initialize`) carries private cache hints,
    /// so Claude children on that protocol keep `notify_orchestrator`; legacy sessions do not.
    #[tokio::test]
    async fn worker_modern_tools_list_carries_cache_hints() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let proxy = WorkerProxy {
            broker: Arc::new(Broker::default()),
            run_id: "ag-20260928-000000-0000000001".parse().unwrap(),
            attempt_id: "attempt".into(),
            token: "a".repeat(64),
            catalog_registered: Arc::new(AtomicBool::new(false)),
            research: false,
            explicit_finish: false,
            watch_process: false,
            managed: false,
            pool_tools: Arc::default(),
            pooled: false,
        };
        let (mut input_writer, input_reader) = tokio::io::duplex(64 * 1024);
        let (output_writer, output_reader) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            proxy
                .serve((input_reader, output_writer))
                .await
                .unwrap()
                .waiting()
                .await
        });
        let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{
            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientCapabilities":{}
        }}});
        input_writer
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        BufReader::new(output_reader)
            .read_line(&mut line)
            .await
            .unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        let result = &reply["result"];
        assert_eq!(result["resultType"], "complete", "{reply}");
        assert_eq!(result["ttlMs"], 60_000, "{reply}");
        assert_eq!(result["cacheScope"], "private", "{reply}");
        assert_eq!(result["tools"][0]["name"], "notify_orchestrator");
        drop(input_writer);
        let _ = server.await;
    }
}
