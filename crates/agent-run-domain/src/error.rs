use crate::catalog::QuotaAdmissionError;
use serde::{Deserialize, Serialize};

pub type Result<T> = std::result::Result<T, Error>;

/// Closed reason why an atomic admission precondition could not be satisfied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreconditionFailureReason {
    /// Available evidence proves at least one condition is false.
    NotMet,
    /// The required evidence is absent, incomplete, or cannot be established.
    Unknown,
}

/// Stable public machine codes carried by CLI, JSON-RPC, and MCP error envelopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum MachineCode {
    /// Candidate ordering was computed against an older committed snapshot.
    SelectionStale,
    /// The stale-retry budget was spent; nothing was admitted. Contention,
    /// never provider exhaustion.
    SelectionBusy,
    /// No currently eligible account remains for the explicit provider/model.
    NoEligibleAccount,
    /// Every eligible account is authoritatively quota-exhausted until a
    /// known reset; distinct from active-slot `CapacityExhausted`.
    QuotaExhausted,
    /// A provider binding is temporarily excluded after a native failure.
    BindingCooldown,
    /// The owner excluded the provider in Agent Quota; only the owner lifting
    /// the rule admits it again, never a wait or credits.
    OwnerExcluded,
    /// A delegated start found no usable current Quota pace for its row.
    QuotaUnavailable,
    /// A delegated replay whose execution has left history; nothing starts.
    RequestExpired,
    /// The caller supplied an invalid public value.
    ValidationError,
    /// A derived path escaped its declared owned root.
    PathEscapeError,
    /// The requested durable agent does not exist.
    AgentNotFound,
    /// No permanent history-pin record exists for this key.
    PinNotFound,
    /// The supplied expected database identity differs from the active store.
    StoreIdentityMismatch,
    /// A batch's transactional prerequisite is false or cannot be established.
    PreconditionFailed,
    /// The requested lifecycle transition is not in the frozen state machine.
    StateTransitionError,
    /// A replay identity conflicts with an admitted request.
    RequestConflict,
    /// Admission cannot reserve another active agent slot.
    CapacityExhausted,
    /// A valid request asks for a feature unavailable in this installation.
    Unsupported,
    /// The resident broker cannot be reached.
    BrokerUnavailable,
    /// Batch admission may have committed; reconcile the original key and intent.
    BatchOutcomeUnknown,
    /// Answer evidence is malformed, missing, oversized, or inconsistent.
    AnswerIntegrityError,
    /// The requested receipt no longer identifies the current execution.
    ExecutionChanged,
    /// The latest execution does not match a resume precondition.
    SequenceMismatch,
    /// The current answer digest differs from the caller's required fence.
    AnswerHashMismatch,
    /// The current execution has no recorded sealed answer.
    AnswerUnavailable,
    /// Exact transcript export cannot continue without complete fenced evidence.
    TranscriptExportAborted,
    /// A safe runtime failure that has no more specific public category.
    RuntimeError,
    /// Local filesystem or descriptor I/O failed without exposing the source message.
    IOError,
    /// Durable state storage failed without exposing the database source message.
    StorageError,
}

impl MachineCode {
    /// Returns the exact Python-compatible public error type name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SelectionStale => "selection_stale",
            Self::SelectionBusy => "selection_busy",
            Self::NoEligibleAccount => "no_eligible_account",
            Self::QuotaExhausted => "quota_exhausted",
            Self::BindingCooldown => "binding_cooldown",
            Self::OwnerExcluded => "owner_excluded",
            Self::QuotaUnavailable => "quota_unavailable",
            Self::RequestExpired => "request_expired",
            Self::ValidationError => "ValidationError",
            Self::PathEscapeError => "PathEscapeError",
            Self::AgentNotFound => "AgentNotFound",
            Self::PinNotFound => "PinNotFound",
            Self::StoreIdentityMismatch => "StoreIdentityMismatch",
            Self::PreconditionFailed => "PreconditionFailed",
            Self::StateTransitionError => "StateTransitionError",
            Self::RequestConflict => "RequestConflict",
            Self::CapacityExhausted => "CapacityExhausted",
            Self::Unsupported => "Unsupported",
            Self::BrokerUnavailable => "BrokerUnavailable",
            Self::BatchOutcomeUnknown => "BatchOutcomeUnknown",
            Self::AnswerIntegrityError => "AnswerIntegrityError",
            Self::ExecutionChanged => "ExecutionChanged",
            Self::SequenceMismatch => "sequence_mismatch",
            Self::AnswerHashMismatch => "AnswerHashMismatch",
            Self::AnswerUnavailable => "AnswerUnavailable",
            Self::TranscriptExportAborted => "TranscriptExportAborted",
            Self::RuntimeError => "RuntimeError",
            Self::IOError => "IOError",
            Self::StorageError => "StorageError",
        }
    }

    /// Every public machine code, in declaration order.
    pub const ALL: [Self; 29] = [
        Self::SelectionStale,
        Self::SelectionBusy,
        Self::NoEligibleAccount,
        Self::QuotaExhausted,
        Self::BindingCooldown,
        Self::OwnerExcluded,
        Self::QuotaUnavailable,
        Self::RequestExpired,
        Self::ValidationError,
        Self::PathEscapeError,
        Self::AgentNotFound,
        Self::PinNotFound,
        Self::StoreIdentityMismatch,
        Self::PreconditionFailed,
        Self::StateTransitionError,
        Self::RequestConflict,
        Self::CapacityExhausted,
        Self::Unsupported,
        Self::BrokerUnavailable,
        Self::BatchOutcomeUnknown,
        Self::AnswerIntegrityError,
        Self::ExecutionChanged,
        Self::SequenceMismatch,
        Self::AnswerHashMismatch,
        Self::AnswerUnavailable,
        Self::TranscriptExportAborted,
        Self::RuntimeError,
        Self::IOError,
        Self::StorageError,
    ];

    /// Resolves an exact public spelling received from the broker.
    ///
    /// This is the allowlist for broker-carried codes: only a spelling that
    /// [`Self::as_str`] produces is accepted, anything else returns `None`
    /// and the caller keeps its generic category.
    pub fn from_wire(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

/// Protocol-specific error mapping derived only from a stable machine code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProtocolMapping {
    /// JSON-RPC error number used by the Unix socket transport.
    pub json_rpc_code: i32,
    /// MCP structured-error code.
    pub mcp_code: &'static str,
    /// CLI exit status for an expected product error.
    pub cli_exit_code: i32,
}

/// Closed ownership-checkpoint phases; they describe persistence/observation,
/// never assert that a process died or grant permission to signal one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnershipStage {
    /// Initial root snapshot before native RPC or model execution.
    Initial,
    /// Newly captured members during RPC and stream processing.
    Streaming,
    /// Final snapshot after the supervisor's verified cleanup.
    Final,
    /// The owned child's wait/observation failed; identity remains uncertain.
    Observation,
}

/// Closed storage boundaries; diagnostics contain these labels and numeric facts only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PersistenceOperation {
    /// Failed BEGIN IMMEDIATE before any ownership snapshot mutation; replay is safe.
    OwnershipAcquire,
    /// Snapshot statements inside the acquired transaction; never retried automatically.
    OwnershipWrite,
    /// Commit of the snapshot transaction; an ambiguous commit is never replayed.
    OwnershipCommit,
    /// Opening/initializing a store connection; no automatic migration replay.
    StoreOpen,
    /// Appending transcript/native-result data; no outside-the-transaction replay.
    TranscriptAppend,
    /// Recording a native session identity and event atomically.
    RuntimeSession,
    /// Appending one service event; no generic event replay.
    EventAppend,
    /// Atomically committing terminal state and its completion notice.
    TerminalCommit,
    /// Recording exact-attempt verified cleanup without replaying signals.
    CleanupWrite,
    /// Claiming one control command; no action is executed during persistence.
    CommandClaim,
    /// Recording an acknowledgement; an ambiguous write never replays a tool.
    CommandWrite,
    /// A sole-writer operation without a legacy boundary label; the operation
    /// kind is the validated envelope/receipt `op_kind`, never SQL text or
    /// arguments. Never retried automatically.
    WriterApply,
}

/// Expected domain failures; source-bearing variants never expose source diagnostics publicly.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A typed provider admission refusal with no partial durable admission.
    #[error("{0}")]
    QuotaAdmission(#[from] QuotaAdmissionError),
    /// A public input contract was violated.
    #[error("{0}")]
    Validation(String),
    /// A native wake may have taken effect without a verified acknowledgement.
    #[error("native owner input acknowledgement is uncertain")]
    NativeOwnerInputUncertain,
    /// The requested agent id was not found.
    #[error("unknown agent: {0}")]
    NotFound(String),
    /// The exact history-pin key does not have a durable record.
    #[error("unknown history pin: {0}")]
    PinNotFound(String),
    /// A request is scoped to a different database; prior outcomes remain unknown.
    #[error("store identity does not match expected store_id; reconcile the original request")]
    StoreIdentityMismatch,
    /// No new job was admitted because a required prior lineage was not proven safe.
    #[error("batch precondition failed")]
    PreconditionFailed {
        /// Closed, non-identifying explanation of the failed proof.
        reason: PreconditionFailureReason,
    },
    /// A lifecycle transition is not permitted.
    #[error("invalid agent transition: {0}")]
    Transition(String),
    /// A path escaped the declared owned filesystem root.
    #[error("{0}")]
    PathEscape(String),
    /// A durable request identity conflicts with a prior admission.
    #[error("request identity conflicts with a previously admitted request")]
    Conflict,
    /// A delegated request whose execution left history while its choice is kept.
    #[error("request_expired: the execution has left history; nothing was started")]
    RequestExpired,
    /// No active-agent capacity remains.
    #[error("agent capacity is exhausted")]
    Capacity,
    /// A requested supported-contract feature is unavailable.
    #[error("{0}")]
    Unsupported(String),
    /// The resident broker is unavailable.
    #[error("BrokerUnavailable: start `agent-run api serve` for this home")]
    BrokerUnavailable,
    /// Verified-answer evidence failed an integrity contract and is never validation.
    #[error("{0}")]
    AnswerIntegrity(String),
    /// Current execution differs from the required sequence receipt.
    #[error("current execution differs from the required sequence")]
    ExecutionChanged,
    /// The latest execution changed before admission.
    #[error("latest execution is sequence {latest_sequence} with status {}; inspect list_agents before retrying resume", .latest_status.as_str())]
    SequenceMismatch {
        /// Latest observed lineage sequence.
        latest_sequence: u32,
        /// Recorded status of that execution.
        latest_status: crate::domain::Status,
    },
    /// Current sealed digest differs from the required answer hash.
    #[error("current answer differs from the required sha256")]
    AnswerHashMismatch,
    /// No sealed answer is recorded for the current execution.
    #[error("current execution has no sealed answer")]
    AnswerUnavailable,
    /// Stops export without returning any fragment; prior pages remain historical.
    #[error("{0}")]
    TranscriptExportAborted(&'static str),
    /// Legacy integrity name retained temporarily for existing migration callers.
    #[error("{0}")]
    Integrity(String),
    /// A safe runtime error message.
    #[error("{0}")]
    Runtime(String),
    /// A correlated app-server rejection with bounded, launch-redacted detail
    /// for execution diagnostics. Display omits the engine text.
    #[error("app-server rejected {method} ({code})")]
    EngineRpcRejected {
        /// Request method supplied by the adapter.
        method: String,
        /// Engine reply code, redacted by the adapter.
        code: String,
        /// Optional engine detail, redacted and bounded by the adapter.
        message: Option<String>,
    },
    /// Closed writer outcome; payload-free diagnostic source, never durability proof.
    #[error("writer operation did not complete")]
    WriterFailure(crate::storage::WriterFailure),
    /// A batch admission may have committed; only its original key and intent may reconcile it.
    #[error("batch admission outcome unknown; retry the same request_id and jobs")]
    BatchOutcomeUnknown {
        /// Original closed writer or receipt-decoding failure.
        #[source]
        source: Box<Error>,
    },
    /// An ownership observer/checkpoint failed. The typed source stays private;
    /// diagnostics retain only closed stage/category and safe numeric codes.
    #[error("runtime ownership checkpoint failed")]
    OwnershipCheckpoint {
        /// Closed lifecycle phase of the first failure.
        stage: OwnershipStage,
        /// Original cause, never rendered as a public error message.
        #[source]
        source: Box<Error>,
    },
    /// An identified persistence boundary with closed operation and numeric wait facts.
    /// Source errors remain private; only ownership BEGIN contention permits replay.
    #[error("state persistence operation failed")]
    Persistence {
        /// Closed operation identifier; never SQL text or a caller-provided label.
        operation: PersistenceOperation,
        /// Monotonic elapsed milliseconds for the attempted persistence boundary.
        elapsed_ms: u64,
        /// Number of completed attempts, including a failing attempt.
        attempts: u32,
        /// Optional immutable writer receipt identity and closed inventory id.
        /// Separate from source so native SQLite error matching stays unchanged.
        writer_identity: Option<(crate::storage::OperationId, u16)>,
        /// Closed writer phase (acquire, statement, commit, ...) when known;
        /// `None` for legacy boundaries that never recorded one. Distinct from
        /// [`OwnershipStage`].
        phase: Option<crate::storage::RejectStage>,
        /// Original typed source; never rendered as a diagnostic message.
        #[source]
        source: Box<Error>,
    },
    /// A domain error returned by the resident broker, retaining its stable broker code.
    #[error("{message}")]
    Broker {
        /// Bounded human-readable broker message.
        message: String,
        /// Optional domain code carried in the broker error data object.
        broker_error_code: Option<String>,
        /// Optional bounded broker error data for callers that need structured details.
        broker_error_data: Option<serde_json::Value>,
    },
    /// A detached supervisor failed before ownership handoff with bounded evidence.
    #[error("{message}")]
    Bootstrap {
        /// Agent admitted before supervisor bootstrap failed.
        agent_id: String,
        /// Stable bootstrap failure category.
        failure_kind: String,
        /// Optional named child bootstrap stage.
        failure_stage: Option<String>,
        /// Secret-safe failure summary.
        message: String,
    },
    /// A source-bearing local I/O failure whose public rendering is generic.
    #[error("{0}")]
    Io(#[from] std::io::Error),
    /// A temporary compatibility source at the SQLite boundary.
    ///
    /// Store migration removes this variant once all store entry points own their source mapping.
    #[error("{0}")]
    Sql(#[from] rusqlite::Error),
    /// Invalid JSON from a public boundary.
    #[error("{0}")]
    Json(#[from] serde_json::Error),
}

/// A bounded secret-safe public error envelope.
#[derive(Debug, Serialize)]
pub struct PublicError {
    /// Stable Python-compatible machine code.
    pub kind: &'static str,
    /// Human-readable, bounded, secret-safe message.
    pub message: String,
    /// Closed precondition reason, omitted for all unrelated failures.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<PreconditionFailureReason>,
    /// Agent associated with a detached bootstrap failure, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Bootstrap failure category, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_kind: Option<String>,
    /// Bootstrap failure stage, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_stage: Option<String>,
}
impl Error {
    /// Extracts a closed precondition reason across writer and broker boundaries.
    /// Unknown broker codes or malformed reason values never become a refusal.
    pub fn precondition_reason(&self) -> Option<PreconditionFailureReason> {
        match self {
            Self::PreconditionFailed { reason } => Some(*reason),
            Self::Persistence { source, .. } => source.precondition_reason(),
            Self::Broker {
                broker_error_code: Some(code),
                broker_error_data: Some(data),
                ..
            } if code == MachineCode::PreconditionFailed.as_str() => {
                serde_json::from_value(data.get("reason")?.clone()).ok()
            }
            _ => None,
        }
    }

    /// Extracts the latest known execution from a typed resume refusal.
    pub fn sequence_mismatch(&self) -> Option<(u32, crate::domain::Status)> {
        match self {
            Self::SequenceMismatch {
                latest_sequence,
                latest_status,
            } => Some((*latest_sequence, *latest_status)),
            Self::Broker {
                broker_error_code: Some(code),
                broker_error_data: Some(data),
                ..
            } if code == MachineCode::SequenceMismatch.as_str() => {
                let sequence = u32::try_from(data.get("latest_sequence")?.as_u64()?).ok()?;
                let status = data.get("latest_status")?.as_str()?.parse().ok()?;
                (sequence > 0).then_some((sequence, status))
            }
            _ => None,
        }
    }

    /// Wraps an observer failure with a closed phase, preserving an already
    /// wrapped first cause rather than replacing it during later cleanup.
    pub fn ownership_checkpoint(stage: OwnershipStage, source: Self) -> Self {
        match source {
            wrapped @ Self::OwnershipCheckpoint { .. } => wrapped,
            source => Self::OwnershipCheckpoint {
                stage,
                source: Box::new(source),
            },
        }
    }

    /// Attach a closed persistence boundary to a typed cause; no source contents are copied.
    /// Legacy constructor: the writer phase is unknown (`None`).
    pub fn persistence(
        operation: PersistenceOperation,
        elapsed: std::time::Duration,
        source: Self,
    ) -> Self {
        Self::Persistence {
            writer_identity: None,
            operation,
            elapsed_ms: elapsed.as_millis().min(u128::from(u64::MAX)) as u64,
            attempts: 1,
            phase: None,
            source: Box::new(source),
        }
    }

    /// Add typed, nonsecret writer identity to a persistence diagnostic without
    /// wrapping or replacing its original typed source. Ordinary errors retain
    /// their shape; operation, phase, outcome and retry predicates do not change.
    pub fn with_writer_identity(
        mut self,
        operation_id: crate::storage::OperationId,
        op_kind_id: u16,
    ) -> Self {
        if let Self::Persistence {
            writer_identity, ..
        } = &mut self
        {
            *writer_identity = Some((operation_id, op_kind_id));
        }
        self
    }

    /// Whether ownership BEGIN failed before acquiring a transaction with SQLITE_BUSY.
    /// LOCKED, write/commit failures and arbitrary observer errors remain non-replayable.
    /// A recorded writer phase other than `Acquire` is never replayable; a
    /// legacy boundary without a phase keeps the old predicate.
    pub fn retryable_ownership_acquire(&self) -> bool {
        match self {
            Self::OwnershipCheckpoint { source, .. } => source.retryable_ownership_acquire(),
            Self::Persistence {
                operation: PersistenceOperation::OwnershipAcquire,
                phase: None | Some(crate::storage::RejectStage::Acquire),
                source,
                ..
            } => {
                matches!(source.as_ref(), Self::Sql(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy))
            }
            _ => false,
        }
    }

    /// Return counted persistence attempts through the ownership wrapper, or zero for unrelated causes.
    pub fn persistence_attempts(&self) -> u32 {
        match self {
            Self::OwnershipCheckpoint { source, .. } => source.persistence_attempts(),
            Self::Persistence { attempts, .. } => *attempts,
            _ => 0,
        }
    }

    /// Replace only numeric operation totals after a bounded, proven-safe replay sequence;
    /// the operation, writer phase and source are preserved.
    pub fn persistence_totals(self, elapsed: std::time::Duration, count: u32) -> Self {
        match self {
            Self::OwnershipCheckpoint { stage, source } => Self::OwnershipCheckpoint {
                stage,
                source: Box::new(source.persistence_totals(elapsed, count)),
            },
            Self::Persistence {
                operation,
                phase,
                source,
                writer_identity,
                ..
            } => Self::Persistence {
                operation,
                phase,
                source,
                writer_identity,
                elapsed_ms: elapsed.as_millis().min(u128::from(u64::MAX)) as u64,
                attempts: count,
            },
            other => other,
        }
    }

    /// Returns the stable machine code without formatting untrusted source diagnostics.
    ///
    /// A broker-returned error keeps the broker's own code when it is an
    /// exact allowlisted spelling ([`MachineCode::from_wire`]), so the CLI and
    /// MCP renderers report the same type as the socket; an absent or unknown
    /// broker code stays `RuntimeError`.
    pub fn machine_code(&self) -> MachineCode {
        match self {
            Self::QuotaAdmission(
                QuotaAdmissionError::SelectionStale { .. }
                | QuotaAdmissionError::QuotaDecisionStale
                | QuotaAdmissionError::QuotaClockRollback
                | QuotaAdmissionError::QuotaDecisionInvalid,
            ) => MachineCode::SelectionStale,
            Self::QuotaAdmission(QuotaAdmissionError::SelectionBusy { .. }) => {
                MachineCode::SelectionBusy
            }
            Self::QuotaAdmission(QuotaAdmissionError::NoEligibleAccount { .. }) => {
                MachineCode::NoEligibleAccount
            }
            Self::QuotaAdmission(QuotaAdmissionError::QuotaExhausted { .. }) => {
                MachineCode::QuotaExhausted
            }
            Self::QuotaAdmission(QuotaAdmissionError::BindingCooldown { .. }) => {
                MachineCode::BindingCooldown
            }
            Self::QuotaAdmission(QuotaAdmissionError::OwnerExcluded { .. }) => {
                MachineCode::OwnerExcluded
            }
            Self::QuotaAdmission(QuotaAdmissionError::QuotaUnavailable { .. }) => {
                MachineCode::QuotaUnavailable
            }
            Self::RequestExpired => MachineCode::RequestExpired,
            Self::Validation(_) | Self::Json(_) => MachineCode::ValidationError,
            Self::PathEscape(_) => MachineCode::PathEscapeError,
            Self::NotFound(_) => MachineCode::AgentNotFound,
            Self::PinNotFound(_) => MachineCode::PinNotFound,
            Self::StoreIdentityMismatch => MachineCode::StoreIdentityMismatch,
            Self::PreconditionFailed { .. } => MachineCode::PreconditionFailed,
            Self::Transition(_) => MachineCode::StateTransitionError,
            Self::Conflict => MachineCode::RequestConflict,
            Self::Capacity => MachineCode::CapacityExhausted,
            Self::Unsupported(_) => MachineCode::Unsupported,
            Self::BrokerUnavailable => MachineCode::BrokerUnavailable,
            Self::BatchOutcomeUnknown { .. } => MachineCode::BatchOutcomeUnknown,
            Self::AnswerIntegrity(_) | Self::Integrity(_) => MachineCode::AnswerIntegrityError,
            Self::ExecutionChanged => MachineCode::ExecutionChanged,
            Self::SequenceMismatch { .. } => MachineCode::SequenceMismatch,
            Self::AnswerHashMismatch => MachineCode::AnswerHashMismatch,
            Self::AnswerUnavailable => MachineCode::AnswerUnavailable,
            Self::TranscriptExportAborted(_) => MachineCode::TranscriptExportAborted,
            Self::Broker {
                broker_error_code: Some(code),
                ..
            } => MachineCode::from_wire(code).unwrap_or(MachineCode::RuntimeError),
            Self::Runtime(_)
            | Self::EngineRpcRejected { .. }
            | Self::NativeOwnerInputUncertain
            | Self::WriterFailure(_)
            | Self::OwnershipCheckpoint { .. }
            | Self::Broker { .. } => MachineCode::RuntimeError,
            Self::Bootstrap { .. } => MachineCode::ValidationError,
            Self::Io(_) => MachineCode::IOError,
            Self::Sql(_) => MachineCode::StorageError,
            Self::Persistence { source, .. } => source.machine_code(),
        }
    }

    /// Returns JSON-RPC, MCP, and CLI mappings shared by every public transport.
    pub fn protocol_mapping(&self) -> ProtocolMapping {
        let code = self.machine_code();
        ProtocolMapping {
            json_rpc_code: if matches!(
                code,
                MachineCode::ValidationError | MachineCode::PathEscapeError
            ) {
                -32602
            } else {
                -32000
            },
            mcp_code: code.as_str(),
            cli_exit_code: 2,
        }
    }

    /// Builds the bounded public envelope without carrying parser, database, or OS details.
    pub fn public(&self) -> PublicError {
        let message = match self {
            Self::Validation(s)
            | Self::Unsupported(s)
            | Self::AnswerIntegrity(s)
            | Self::Integrity(s)
            | Self::Runtime(s) => s.clone(),
            Self::QuotaAdmission(value) => value.to_string(),
            Self::Broker { message, .. } => message.clone(),
            Self::Bootstrap { message, .. } => message.clone(),
            // Parser/OS/database diagnostics can contain configured secret values.
            Self::Io(_) => "local I/O operation failed".into(),
            Self::Sql(_) => "state database operation failed".into(),
            Self::Json(_) => "invalid JSON document".into(),
            _ => self.to_string(),
        };
        PublicError {
            kind: self.machine_code().as_str(),
            message: message.chars().take(512).collect(),
            reason: self.precondition_reason(),
            agent_id: match self {
                Self::Bootstrap { agent_id, .. } => Some(agent_id.clone()),
                _ => None,
            },
            failure_kind: match self {
                Self::Bootstrap { failure_kind, .. } => Some(failure_kind.clone()),
                _ => None,
            },
            failure_stage: match self {
                Self::Bootstrap { failure_stage, .. } => failure_stage.clone(),
                _ => None,
            },
        }
    }
    /// Returns the socket JSON-RPC code from the shared protocol mapping.
    pub fn rpc_code(&self) -> i32 {
        self.protocol_mapping().json_rpc_code
    }
}
/// Constructs a typed public validation error from a safe category message.
pub fn invalid(message: impl Into<String>) -> Error {
    Error::Validation(message.into())
}

#[cfg(test)]
mod writer_identity_tests {
    use super::*;
    /// A closed reason survives rejection and broker wrapping, never an unknown outcome.
    #[test]
    fn precondition_reason_survives_writer_and_broker_without_guessing() {
        use crate::storage::{RejectCode, RejectStage, StorageRejection};
        for reason in [
            PreconditionFailureReason::NotMet,
            PreconditionFailureReason::Unknown,
        ] {
            let original = Error::persistence(
                PersistenceOperation::WriterApply,
                std::time::Duration::from_millis(1),
                Error::PreconditionFailed { reason },
            );
            let refusal = StorageRejection::from_error(&original, RejectStage::Statement);
            assert_eq!(refusal.code, RejectCode::PreconditionFailed);
            let wire = serde_json::to_value(refusal).unwrap();
            let recovered: StorageRejection = serde_json::from_value(wire).unwrap();
            let recovered = recovered.into_error();
            assert_eq!(recovered.machine_code(), MachineCode::PreconditionFailed);
            assert_eq!(recovered.precondition_reason(), Some(reason));
            assert_eq!(recovered.public().reason, Some(reason));
            let broker = Error::Broker {
                message: "safe".into(),
                broker_error_code: Some("PreconditionFailed".into()),
                broker_error_data: Some(serde_json::json!({"reason":reason})),
            };
            assert_eq!(broker.precondition_reason(), Some(reason));
        }
        let invalid = Error::Broker {
            message: "safe".into(),
            broker_error_code: Some("PreconditionFailed".into()),
            broker_error_data: Some(serde_json::json!({"reason":"invented"})),
        };
        assert_eq!(invalid.precondition_reason(), None);
        let wrong_code = Error::Broker {
            message: "safe".into(),
            broker_error_code: Some("RuntimeError".into()),
            broker_error_data: Some(serde_json::json!({"reason":"not_met"})),
        };
        assert_eq!(wrong_code.precondition_reason(), None);
        let ambiguous = Error::BatchOutcomeUnknown {
            source: Box::new(Error::PreconditionFailed {
                reason: PreconditionFailureReason::NotMet,
            }),
        };
        assert_eq!(ambiguous.machine_code(), MachineCode::BatchOutcomeUnknown);
        assert_eq!(ambiguous.precondition_reason(), None);
        let malformed = StorageRejection::new(
            RejectCode::PreconditionFailed,
            RejectStage::Statement,
            "safe",
        )
        .into_error();
        assert!(matches!(malformed, Error::BatchOutcomeUnknown { .. }));
    }

    /// Safe identity metadata cannot broaden or remove the existing proven
    /// ownership-BEGIN contention retry; numeric totals stay replaceable.
    #[test]
    fn identity_metadata_preserves_safe_retry_predicate() {
        let busy = Error::Sql(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
            Some("private source".into()),
        ));
        let error = Error::persistence(
            PersistenceOperation::OwnershipAcquire,
            std::time::Duration::from_millis(1),
            busy,
        );
        assert!(error.retryable_ownership_acquire());
        let error = error
            .with_writer_identity(crate::storage::OperationId::new("fixture", 1), 1)
            .persistence_totals(std::time::Duration::from_millis(3), 2);
        assert!(error.retryable_ownership_acquire());
        assert_eq!(error.persistence_attempts(), 2);
        assert!(!error.public().message.contains("private source"));
    }
}
