//! Delivery-only Bridge SDK adapter; no native caller or execution authority.
use super::{Claim, Evidence, Payload as NoticePayload, VerifiedAnswer};
use crate::{Result, error::invalid};
use agent_run_config::config::BridgeDelivery;
use agent_run_domain::{
    bridge::{BridgeIntent, BridgeOwner},
    worker::WorkerMessageKind,
};
use agent_run_platform::fs::Dir;
use agent_run_store::worker_input::{BRIDGE_TEXT_BYTES, HandedInput, InputKind, InputTarget};
use bridge_sdk::{Client, ClientError, TransportOutcome, bridge_protocol::*};
use std::{io::Read, os::unix::fs::MetadataExt, path::Path, time::Duration};

/// Selects urgency only for a worker's question. Other notices keep their original delivery.
pub(super) fn requests_urgency(payload: &NoticePayload) -> bool {
    matches!(payload, NoticePayload::Worker(report) if report.kind == WorkerMessageKind::Question)
}

/// Freeze the notice, its expiry, and the existing binding's explicitly mapped
/// destination. Unknown transports/namespaces or invalid content refuse before socket I/O;
/// the protected credential file is read to freeze its deployment association.
pub(super) fn intent(
    claim: &Claim,
    config: &BridgeDelivery,
    answer: Option<&VerifiedAnswer>,
    steers: &[(i64, Option<String>)],
) -> Result<BridgeIntent> {
    let (kind, message) = match &claim.payload {
        NoticePayload::Completion(n) => (
            "agent-run.completion",
            n.render_with_result(answer, steers)?,
        ),
        NoticePayload::Worker(n) => ("agent-run.worker-report", n.render()?),
        NoticePayload::Restart(text) => ("agent-run.maintenance", text.clone()),
    };
    let (owner, address) = if let Some(before) = &claim.restart_before {
        let address = NativeAddress::parse(&before.address)
            .map_err(|_| invalid("invalid preceding restart destination"))?
            .canonical();
        let fingerprint = publication_intent_fingerprint(
            &params(before).map_err(|_| invalid("invalid preceding restart intent"))?,
        )
        .map_err(|_| invalid("invalid preceding restart fingerprint"))?;
        if kind != "agent-run.maintenance"
            || before.kind != kind
            || before.owner.producer != "agent-run"
            || address != before.address
            || fingerprint != before.intent_hash
        {
            return Err(invalid("preceding restart intent does not verify"));
        }
        (before.owner.clone(), address)
    } else {
        let (host, namespace) = config
            .destination(&claim.transport, claim.owner_uid)
            .ok_or_else(|| invalid("unsupported Bridge destination transport"))?;
        let namespace =
            namespace.ok_or_else(|| invalid("Bridge destination namespace is not configured"))?;
        let encode = |value: &str| value.replace('%', "%25").replace('/', "%2F");
        let address = NativeAddress::parse(&format!(
            "{}/{host}/{}/{}",
            encode(&config.host_id),
            encode(namespace),
            encode(&claim.session)
        ))
        .map_err(|_| invalid("invalid Bridge destination"))?
        .canonical();
        let owner = owner(config)
            .map_err(|_| invalid("protected Bridge producer credential unavailable"))?;
        (owner, address)
    };
    let identity = agent_run_platform::fs::sha256(claim.delivery_id.as_bytes());
    let ttl = u64::from(claim.policy.notice_ttl_seconds);
    let expires_at_ms = (ttl != 0 && !matches!(claim.payload, NoticePayload::Restart(_)))
        .then(|| (agent_run_domain::domain::now() * 1_000.) as u64 + ttl * 1_000);
    let mut intent = BridgeIntent {
        owner,
        request_id: format!("ar-publish-{identity}"),
        event_id: format!("ar-notice-{identity}"),
        address,
        kind: kind.into(),
        message,
        expires_at_ms,
        urgent: false,
        delivery_scope_key: None,
        predecessor: None,
        intent_hash: String::new(),
    };
    intent.intent_hash = publication_intent_fingerprint(
        &params(&intent).map_err(|_| invalid("invalid Bridge publication intent"))?,
    )
    .map_err(|_| invalid("invalid Bridge publication fingerprint"))?;
    Ok(intent)
}

/// Checks that Bridge accepts this producer's requests now.
pub(crate) fn answers(config: &BridgeDelivery) -> std::result::Result<(), ClientError> {
    let (client, _) = client(config)?;
    client
        .capabilities(format!("ar-answers-{}", uuid::Uuid::new_v4()))
        .map(drop)
}

/// Freezes the configured deployment and its credential as the owner of new publications.
pub(crate) fn owner(config: &BridgeDelivery) -> std::result::Result<BridgeOwner, ClientError> {
    let (_, credential_sha256) = client(config)?;
    Ok(BridgeOwner {
        registration_socket: config.registration_socket.clone(),
        core_socket: config.core_socket.clone(),
        token_file: config.token_file.clone(),
        credential_sha256,
        producer: "agent-run".into(),
    })
}

/// Rebuilds the publication of one handed instruction. Every field comes from
/// frozen facts, so each call returns the identical intent.
pub(crate) fn input_intent(input: &HandedInput, target: &InputTarget) -> Result<BridgeIntent> {
    let mut intent = BridgeIntent {
        owner: target.owner.clone(),
        request_id: format!(
            "ar-input-{}",
            agent_run_platform::fs::sha256(input.event_id.as_bytes())
        ),
        event_id: input.event_id.clone(),
        address: target.address.clone(),
        kind: input.kind.event_kind().into(),
        message: input.text.clone(),
        expires_at_ms: input.expires_at_ms,
        urgent: input.kind.urgent(),
        delivery_scope_key: Some(input.scope.clone()),
        predecessor: None,
        intent_hash: String::new(),
    };
    intent.intent_hash = publication_intent_fingerprint(
        &params(&intent).map_err(|_| invalid("invalid Bridge publication intent"))?,
    )
    .map_err(|_| invalid("invalid Bridge publication fingerprint"))?;
    Ok(intent)
}

/// Convert a frozen intention to the sole supported publication policy.
/// Message/KeepAll with the frozen expiry and any legacy ordering metadata.
/// Relative `ttl_ms` stays absent so historical wire bytes and fingerprints are unchanged.
fn params(intent: &BridgeIntent) -> std::result::Result<PublishParams, ClientError> {
    let mut metadata = Metadata::default();
    if let Some(predecessor) = &intent.predecessor {
        metadata.insert("predecessor".into(), predecessor.clone());
    }
    Ok(PublishParams {
        destination: Destination::Address {
            address: intent.address.clone(),
        },
        event_id: intent.event_id.clone(),
        kind: intent.kind.clone(),
        payload: Payload::new(intent.message.clone()).map_err(ClientError::InvalidRequest)?,
        mode: Mode::Message,
        policy: Policy::KeepAll,
        metadata,
        expires_at_ms: intent.expires_at_ms,
        ttl_ms: None,
        delivery_scope_key: intent.delivery_scope_key.clone(),
        urgent: intent.urgent,
    })
}

/// Negotiates a question's effective urgency before any publication can affect Bridge.
fn negotiate_question(
    config: &BridgeDelivery,
    mut intent: BridgeIntent,
) -> std::result::Result<BridgeIntent, ClientError> {
    let (client, fingerprint) = client(config)?;
    if fingerprint != intent.owner.credential_sha256 {
        return Err(ClientError::InvalidConfig(
            "Bridge deployment owner changed",
        ));
    }
    let capabilities = client.capabilities(format!("{}-urgent-cap", intent.request_id))?;
    if capabilities
        .operations
        .iter()
        .any(|operation| operation == URGENT_PUBLICATION_CAPABILITY)
    {
        intent.urgent = true;
        intent.intent_hash = publication_intent_fingerprint(&params(&intent)?)
            .map_err(ClientError::InvalidRequest)?;
    }
    Ok(intent)
}

/// Looks up urgency off the runtime thread while the outbox intent can still be finalized.
pub(super) async fn negotiate(
    config: BridgeDelivery,
    intent: BridgeIntent,
) -> std::result::Result<BridgeIntent, ClientError> {
    tokio::task::spawn_blocking(move || negotiate_question(&config, intent))
        .await
        .map_err(|_| ClientError::InvalidConfig("Bridge capabilities task ended"))?
}

/// Read a bounded credential through existing no-follow descriptor helpers.
/// The opened parent and regular file must belong to this UID and be owner-only.
/// No credential, filesystem path or low-level error is exposed in diagnostics.
fn client(config: &BridgeDelivery) -> std::result::Result<(Client, String), ClientError> {
    client_with_token(config, &config.token_file)
}

/// Opens the explicit protected credential for one caller-selected Bridge role.
/// Reads at most 16 KiB; never falls back to another file or expands a grant.
pub(crate) fn client_with_token(
    config: &BridgeDelivery,
    token_file: &Path,
) -> std::result::Result<(Client, String), ClientError> {
    let load = || -> Result<String> {
        let parent = token_file
            .parent()
            .ok_or_else(|| invalid("Bridge credential parent missing"))?;
        let directory = Dir::open_searchable(parent)?;
        let entry = directory.entry(None)?;
        let name = token_file
            .file_name()
            .ok_or_else(|| invalid("Bridge credential name missing"))?;
        let file = directory.open_file(Path::new(name))?;
        let metadata = file.metadata()?;
        // SAFETY: geteuid is a read-only process identity query.
        let uid = unsafe { libc::geteuid() };
        if entry.uid != uid
            || entry.mode & 0o077 != 0
            || metadata.uid() != uid
            || metadata.mode() & 0o077 != 0
            || metadata.len() > 16384
        {
            return Err(invalid("Bridge credential protection is invalid"));
        }
        let mut bytes = Vec::new();
        file.take(16385).read_to_end(&mut bytes)?;
        if bytes.len() > 16384 {
            return Err(invalid("Bridge credential exceeds bound"));
        }
        let text =
            String::from_utf8(bytes).map_err(|_| invalid("Bridge credential must be UTF-8"))?;
        Ok(text.trim_end_matches(['\r', '\n']).to_owned())
    };
    let credential = load()
        .map_err(|_| ClientError::InvalidConfig("protected producer credential unavailable"))?;
    let fingerprint = agent_run_platform::fs::sha256(credential.as_bytes());
    let client = Client::new(bridge_sdk::Config::new(
        &config.registration_socket,
        &config.core_socket,
        Secret::new(credential),
        Duration::from_secs(5),
    )?)?;
    Ok((client, fingerprint))
}

/// Validate full historical custody against the frozen normalized publication,
/// original expected producer and address form; status-selector validation alone is insufficient.
fn custody(
    intent: &BridgeIntent,
    receipt: EventReceipt,
) -> std::result::Result<EventReceipt, ClientError> {
    if receipt.producer != intent.owner.producer
        || receipt.event_id != intent.event_id
        || receipt.intent_hash != intent.intent_hash
        || receipt.destination.address != intent.address
        || receipt.destination.route_key.is_some()
        || receipt.destination.caller_scope.is_some()
        || receipt.destination.destination_scope.is_some()
    {
        return Err(ClientError::Transport {
            outcome: TransportOutcome::OutcomeUnknown,
            reconciliation: Some(ReconciliationKey::Event {
                event_id: intent.event_id.clone(),
            }),
            reason: "custody does not match frozen publication owner and fingerprint",
        });
    }
    Ok(receipt)
}

/// Names what the configured Bridge or its two producer grants lack for
/// instructions to live workers; empty when nothing is missing. An error means
/// Bridge gave no usable answer. Reads capabilities only.
pub(crate) fn input_gaps(
    config: &BridgeDelivery,
) -> std::result::Result<Vec<&'static str>, ClientError> {
    let found = client(config)?.0.capabilities("ar-doctor-input")?;
    let grant = &found.grant;
    let mut gaps: Vec<_> = [
        (
            found
                .operations
                .iter()
                .any(|op| op == URGENT_PUBLICATION_CAPABILITY),
            "urgent publication",
        ),
        (found.features.delivery_scopes, "delivery scopes"),
        (
            found.limits.payload_bytes >= BRIDGE_TEXT_BYTES as u64,
            "64 KiB messages",
        ),
        (
            grant.direct_address && grant.allowed_modes.contains(&Mode::Message),
            "a grant for messages to an address",
        ),
        (
            InputKind::ALL.iter().all(|kind| {
                grant
                    .allowed_kinds
                    .iter()
                    .any(|allowed| allowed == "*" || allowed == kind.event_kind())
            }),
            "a grant for every agent-run instruction kind",
        ),
    ]
    .into_iter()
    .filter_map(|(present, name)| (!present).then_some(name))
    .collect();
    let observes = match &config.observation_token_file {
        Some(token) => {
            client_with_token(config, token)?
                .0
                .capabilities("ar-doctor-observe")?
                .features
                .host_observations
        }
        None => false,
    };
    if !observes {
        gaps.push("a grant to look up worker sessions");
    }
    Ok(gaps)
}

/// Refuses a configuration that names another Bridge than the frozen owner.
fn same_deployment(
    config: &BridgeDelivery,
    owner: &BridgeOwner,
) -> std::result::Result<(), ClientError> {
    if config.registration_socket != owner.registration_socket
        || config.core_socket != owner.core_socket
        || config.token_file != owner.token_file
    {
        return Err(ClientError::InvalidConfig(
            "Bridge deployment owner changed",
        ));
    }
    Ok(())
}

/// Closes one delivery scope at the deployment `owner` names, so that nothing
/// undelivered in it is handed off later. Safe to repeat.
///
/// Bridge keeps scopes per producer and closes even an unknown one, so only a
/// receipt for the owner's producer and this scope confirms.
///
/// # Errors
/// The configuration names another deployment, or Bridge did not confirm, also
/// when its credential belongs to another producer.
pub(crate) fn retire_scope(
    config: &BridgeDelivery,
    owner: &BridgeOwner,
    scope_key: &str,
) -> std::result::Result<(), ClientError> {
    same_deployment(config, owner)?;
    let (client, _) = client(config)?;
    let result = client.retire_delivery_scope(
        format!(
            "ar-retire-{}",
            agent_run_platform::fs::sha256(scope_key.as_bytes())
        ),
        RetireDeliveryScopeParams {
            scope_key: scope_key.to_owned(),
            action: RetirementAction::RetireUnhanded,
        },
    )?;
    if result.receipt.producer != owner.producer || result.receipt.scope_key != scope_key {
        return Err(ClientError::InvalidConfig(
            "Bridge retirement receipt names another producer or scope",
        ));
    }
    Ok(())
}

/// Reads what Bridge knows about a published event; `None` means it never took it.
///
/// `retire` first closes the event's delivery scope, so that nothing undelivered
/// in it is handed off later. Both steps are safe to repeat.
pub(crate) fn event_status(
    config: &BridgeDelivery,
    intent: &BridgeIntent,
    retire: bool,
) -> std::result::Result<Option<EventStatus>, ClientError> {
    if retire && let Some(scope_key) = &intent.delivery_scope_key {
        retire_scope(config, &intent.owner, scope_key)?;
    }
    same_deployment(config, &intent.owner)?;
    let (client, _) = client(config)?;
    let status = client.status(
        format!("{}-status", intent.request_id),
        StatusSelector::Event {
            event_id: intent.event_id.clone(),
        },
    )?;
    let StatusResult::Event { event: Some(event) } = status else {
        return Ok(None);
    };
    custody(intent, event.receipt.clone())?;
    Ok(Some(event))
}

/// Fresh publication uses only its frozen deployment/credential association.
/// Unknown custody or changed key performs read-only same-owner status reconciliation;
/// absence is held, never republished. Positive exact history survives grant tightening
/// and verified same-publisher key rotation; changing endpoints/files never re-homes it.
pub(crate) fn publish(
    config: &BridgeDelivery,
    intent: &BridgeIntent,
    was_unknown: bool,
) -> std::result::Result<EventReceipt, ClientError> {
    same_deployment(config, &intent.owner)?;
    let parameters = params(intent)?;
    if publication_intent_fingerprint(&parameters).map_err(ClientError::InvalidRequest)?
        != intent.intent_hash
    {
        return Err(ClientError::InvalidConfig(
            "frozen publication fingerprint mismatch",
        ));
    }
    let (client, fingerprint) = client(config)?;
    let rotated = fingerprint != intent.owner.credential_sha256;
    if was_unknown || rotated {
        let status = client.status(
            format!("{}-status", intent.request_id),
            StatusSelector::Event {
                event_id: intent.event_id.clone(),
            },
        )?;
        if let StatusResult::Event { event: Some(event) } = status {
            return custody(intent, event.receipt);
        }
        return Err(if was_unknown {
            ClientError::Transport {
                outcome: TransportOutcome::OutcomeUnknown,
                reconciliation: Some(ReconciliationKey::Event {
                    event_id: intent.event_id.clone(),
                }),
                reason: "original custody not visible; same-owner observation only",
            }
        } else {
            ClientError::InvalidConfig("Bridge deployment owner changed")
        });
    }
    let capabilities = client.capabilities(format!("{}-cap", intent.request_id))?;
    if capabilities.api_version != 1
        || !capabilities.grant.direct_address
        || !capabilities.operations.iter().any(|op| op == "publish")
        || !capabilities.operations.iter().any(|op| op == "status")
        || !capabilities.modes.contains(&Mode::Message)
        || !capabilities.policies.contains(&PolicyKind::KeepAll)
        || !capabilities.grant.allowed_modes.contains(&Mode::Message)
        || !capabilities
            .grant
            .allowed_policies
            .contains(&PolicyKind::KeepAll)
        || !capabilities
            .grant
            .allowed_kinds
            .iter()
            .any(|kind| kind == "*" || kind == &intent.kind)
        || intent.message.len() as u64 > capabilities.limits.payload_bytes
        || (intent.delivery_scope_key.is_some() && !capabilities.features.delivery_scopes)
    {
        return Err(ClientError::InvalidConfig(
            "producer grant does not support frozen delivery",
        ));
    }
    custody(
        intent,
        client.publish(&intent.request_id, parameters)?.receipt,
    )
}

/// Classify only safe effect facts, retaining a previously unknown custody outcome.
/// No raw SDK error/response/payload enters immutable delivery evidence.
pub(super) fn observation(
    result: std::result::Result<EventReceipt, ClientError>,
    was_unknown: bool,
) -> (Evidence, Option<serde_json::Value>) {
    let owner_changed = matches!(
        &result,
        Err(ClientError::InvalidConfig(
            "Bridge deployment owner changed"
        ))
    );
    let receipt = result
        .as_ref()
        .ok()
        .and_then(|receipt| serde_json::to_value(receipt).ok());
    let (classifier, accepted, unknown) = match result {
        Ok(_) => ("bridge_custody_accepted", true, false),
        Err(error) => {
            let unknown = was_unknown
                || matches!(
                    &error,
                    ClientError::Transport {
                        outcome: TransportOutcome::OutcomeUnknown,
                        ..
                    }
                )
                || matches!(&error, ClientError::Service(e) if matches!(e.effect, Some(MutationEffect::Unknown | MutationEffect::Committed | MutationEffect::CommittedReplay)));
            let classifier = if unknown {
                "bridge_outcome_unknown"
            } else {
                match error {
                    ClientError::InvalidConfig("Bridge deployment owner changed") => {
                        "bridge_owner_changed"
                    }
                    ClientError::InvalidConfig(_) => "bridge_unconfigured",
                    ClientError::InvalidRequest(_) => "bridge_invalid",
                    ClientError::Service(e) => match e.class {
                        ErrorClass::Auth | ErrorClass::Forbidden => "bridge_forbidden",
                        ErrorClass::Unsupported => "bridge_unsupported",
                        ErrorClass::Invalid | ErrorClass::Conflict => "bridge_refused",
                        _ => "bridge_unavailable",
                    },
                    ClientError::Transport { .. } => "bridge_unavailable",
                }
            };
            (classifier, false, unknown)
        }
    };
    let mut evidence = Evidence::new(classifier, accepted, unknown);
    if owner_changed {
        evidence.error_class = Some("owner_changed".into());
    }
    (evidence, receipt)
}

/// Execute bounded SDK I/O off the runtime thread. Cancellation/crash can only
/// recover the same persisted intent; a failed join after possible I/O stays unknown.
pub(super) async fn send(
    config: Option<BridgeDelivery>,
    intent: BridgeIntent,
    was_unknown: bool,
) -> (Evidence, Option<serde_json::Value>) {
    let Some(config) = config else {
        return observation(
            Err(ClientError::InvalidConfig(
                "Bridge delivery remains owned but unconfigured",
            )),
            was_unknown,
        );
    };
    let urgent = intent.urgent;
    let (mut evidence, receipt) =
        match tokio::task::spawn_blocking(move || publish(&config, &intent, was_unknown)).await {
            Ok(result) => observation(result, was_unknown),
            Err(_) => observation(
                Err(ClientError::Transport {
                    outcome: TransportOutcome::OutcomeUnknown,
                    reconciliation: None,
                    reason: "Bridge sender task ended",
                }),
                true,
            ),
        };
    if urgent {
        evidence.argv_shape[1] = URGENT_PUBLICATION_CAPABILITY.into();
    }
    (evidence, receipt)
}

#[cfg(test)]
mod tests {
    //! Synthetic namespace/rendering and protected-file controls; no native delivery claim.
    use super::*;
    use agent_run_domain::{domain::Status, worker::WorkerNotice};
    use std::os::unix::fs::PermissionsExt;

    /// Urgency is reserved for questions regardless of the worker's message text.
    #[test]
    fn only_worker_questions_request_urgency() {
        let agent: agent_run_domain::domain::AgentId =
            "ag-20260825-120000-0123456789".parse().unwrap();
        for (kind, expected) in [
            (WorkerMessageKind::Notice, false),
            (WorkerMessageKind::Risk, false),
            (WorkerMessageKind::Blocker, false),
            (WorkerMessageKind::Question, true),
        ] {
            assert_eq!(
                requests_urgency(&NoticePayload::Worker(WorkerNotice {
                    notification_id: "ntf_report".into(),
                    agent_id: agent.clone(),
                    run_id: agent.clone(),
                    name: None,
                    profile: None,
                    kind,
                    message: "urgent?".into(),
                })),
                expected
            );
        }
        assert!(!requests_urgency(&NoticePayload::Completion(
            super::super::Notice::legacy("ntf_done", agent, Status::Succeeded)
        )));
        assert!(!requests_urgency(&NoticePayload::Restart("restart".into())));
    }

    /// All external notice categories retain their distinct rendering, stable IDs
    /// and explicitly configured lossless native namespaces without socket I/O.
    #[test]
    fn notice_kinds_keep_bound_destination_and_content() {
        let agent: agent_run_domain::domain::AgentId =
            "ag-20260825-120000-0123456789".parse().unwrap();
        let home = tempfile::tempdir().unwrap();
        let directory = home.path().canonicalize().unwrap();
        agent_run_platform::fs::private_dir(&directory).unwrap();
        let token = directory.join("token");
        std::fs::write(&token, "synthetic-private-producer-credential").unwrap();
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
        let mut config = BridgeDelivery {
            registration_socket: directory.join("a.sock"),
            core_socket: directory.join("c.sock"),
            token_file: token,
            observation_token_file: None,
            host_id: "host/part".into(),
            codex_store: Some("store%name".into()),
            claude_store: Some("claude-main".into()),
            stores: Default::default(),
            opencode_store: None,
            opencode_plugin: None,
            worker_input: Default::default(),
        };
        config.stores.insert(
            "1000".into(),
            agent_run_config::config::BridgeOwnerStores {
                claude_code: Some("claude-pluto".into()),
                codex: Some("codex-pluto".into()),
            },
        );
        for (payload, kind, marker, expires) in [
            (
                NoticePayload::Completion(super::super::Notice::legacy(
                    "ntf_done",
                    agent.clone(),
                    Status::Succeeded,
                )),
                "agent-run.completion",
                "agent-run/completion",
                true,
            ),
            (
                NoticePayload::Worker(WorkerNotice {
                    notification_id: "ntf_report".into(),
                    agent_id: agent.clone(),
                    run_id: agent,
                    name: None,
                    profile: None,
                    kind: WorkerMessageKind::Risk,
                    message: "review needed".into(),
                }),
                "agent-run.worker-report",
                "agent-run/worker-message",
                true,
            ),
            (
                NoticePayload::Restart("restart scheduled".into()),
                "agent-run.maintenance",
                "restart scheduled",
                false,
            ),
        ] {
            let mut claim = Claim {
                owner_uid: None,
                delivery_id: "ntf_same".into(),
                lease_owner: "owned".into(),
                attempt: 1,
                transport: "codex_queue".into(),
                session: "session/part".into(),
                payload,
                policy: Default::default(),
                bridge_intent: None,
                bridge_unknown: false,
                restart_before: None,
            };
            let now_ms = || (agent_run_domain::domain::now() * 1_000.) as u64;
            let before = now_ms();
            let frozen = intent(&claim, &config, None, &[]).unwrap();
            let original = params(&frozen).unwrap();
            assert_eq!(original.ttl_ms, None);
            assert!(
                serde_json::to_value(&original)
                    .unwrap()
                    .get("ttl_ms")
                    .is_none()
            );
            let ttl_ms = 7 * 24 * 60 * 60 * 1_000;
            if expires {
                assert!(
                    (before + ttl_ms..=now_ms() + ttl_ms)
                        .contains(&original.expires_at_ms.unwrap())
                );
            } else {
                assert_eq!(original.expires_at_ms, None);
            }

            claim.policy = toml::from_str("notice_ttl_seconds = 0").unwrap();
            let disabled = intent(&claim, &config, None, &[]).unwrap();
            assert_eq!(params(&disabled).unwrap().expires_at_ms, None);
            let historical = serde_json::to_value(&disabled).unwrap();
            assert!(historical.get("expires_at_ms").is_none());
            let restored: BridgeIntent = serde_json::from_value(historical).unwrap();
            assert_eq!(
                restored.intent_hash,
                publication_intent_fingerprint(&params(&restored).unwrap()).unwrap()
            );

            let restored: BridgeIntent =
                serde_json::from_slice(&serde_json::to_vec(&frozen).unwrap()).unwrap();
            let replay = params(&restored).unwrap();
            assert_eq!(
                serde_json::to_vec(&replay).unwrap(),
                serde_json::to_vec(&original).unwrap()
            );
            assert_eq!(
                publication_intent_fingerprint(&replay).unwrap(),
                frozen.intent_hash
            );
            assert_eq!(frozen.kind, kind);
            assert!(frozen.message.contains(marker));
            assert_eq!(
                frozen.address,
                "host%2Fpart/codex/store%25name/session%2Fpart"
            );
            claim.transport = "claude_uds".into();
            let claude = intent(&claim, &config, None, &[]).unwrap();
            assert_eq!(
                claude.address,
                "host%2Fpart/claude-code/claude-main/session%2Fpart"
            );
            claim.owner_uid = Some(999);
            assert_eq!(
                intent(&claim, &config, None, &[]).unwrap().address,
                claude.address
            );
            claim.owner_uid = Some(1000);
            assert_eq!(
                intent(&claim, &config, None, &[]).unwrap().address,
                "host%2Fpart/claude-code/claude-pluto/session%2Fpart"
            );
            claim.transport = "codex_queue".into();
            assert_eq!(
                intent(&claim, &config, None, &[]).unwrap().address,
                "host%2Fpart/codex/codex-pluto/session%2Fpart"
            );
            assert_eq!(frozen.event_id, claude.event_id);
            assert_eq!(frozen.request_id, claude.request_id);
        }
    }

    /// Credential loading accepts only an owned protected regular file, rejects
    /// exposed files/symlinks, and never includes file contents in error formatting.
    #[test]
    fn credential_reader_refuses_unprotected_and_symlinked_files() {
        let home = tempfile::tempdir().unwrap();
        let directory = home.path().canonicalize().unwrap();
        agent_run_platform::fs::private_dir(&directory).unwrap();
        let token = directory.join("token");
        std::fs::write(&token, "synthetic-private-producer-credential").unwrap();
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
        let config = BridgeDelivery {
            registration_socket: directory.join("a.sock"),
            core_socket: directory.join("c.sock"),
            token_file: token.clone(),
            observation_token_file: None,
            host_id: "local".into(),
            codex_store: Some("codex-main".into()),
            claude_store: None,
            stores: Default::default(),
            opencode_store: None,
            opencode_plugin: None,
            worker_input: Default::default(),
        };
        assert!(client(&config).is_ok());
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o750)).unwrap();
        assert!(client(&config).is_err());
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o644)).unwrap();
        let error = client(&config).unwrap_err();
        assert!(!format!("{error:?}").contains("synthetic-private-producer-credential"));
        std::fs::rename(&token, directory.join("real-token")).unwrap();
        std::os::unix::fs::symlink("real-token", &token).unwrap();
        assert!(client(&config).is_err());
        std::fs::remove_file(&token).unwrap();
        std::fs::write(&token, vec![b'x'; 16_385]).unwrap();
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(client(&config).is_err());
        std::fs::write(&token, "synthetic-private-producer-credential").unwrap();
        assert!(client(&config).is_ok());

        let link = directory.parent().unwrap().join(format!(
            "{}-link",
            directory.file_name().unwrap().to_string_lossy()
        ));
        std::os::unix::fs::symlink(&directory, &link).unwrap();
        let mut linked = config;
        linked.token_file = link.join("token");
        assert!(client(&linked).is_err());
        std::fs::remove_file(link).unwrap();
    }

    /// Observer references are explicitly separate and absent from historical
    /// serialization; no delivery credential is automatically granted reads.
    #[test]
    fn observation_credential_is_additive_and_separate() {
        let original = serde_json::json!({"registration_socket":"/private/a.sock","core_socket":"/private/c.sock","token_file":"/private/delivery","host_id":"local","codex_store":"main","claude_store":null});
        let mut config: BridgeDelivery = serde_json::from_value(original.clone()).unwrap();
        config.validate().unwrap();
        assert_eq!(serde_json::to_value(&config).unwrap(), original);
        config.observation_token_file = Some(config.token_file.clone());
        assert!(config.validate().is_err());
        config.observation_token_file = Some("relative".into());
        assert!(config.validate().is_err());
        config.observation_token_file = Some("/private/observer".into());
        config.validate().unwrap();
    }
}
