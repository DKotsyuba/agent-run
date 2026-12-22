//! `agent-run hook bridge-pull`: one opt-in Bridge Pull v1 exchange.
//!
//! Bridge alone delivers the answer; this process only reads one request
//! line and writes one reply line through [`serve_stdio`]. Standalone and
//! broker (operator) modes compute the same answer with the shared core
//! helpers. A pull never falls back to the legacy hook output or routes.

use crate::cli::CliBroker;
use agent_run_core::hooks::pull::protocol::{PullAnswer, PullMode, PullRequestV1, serve_stdio};
use agent_run_core::{
    Error, Result,
    domain::OrchestratorRef,
    hooks::{self, pull},
};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};

/// Where one pull is answered.
#[derive(Clone)]
pub(crate) enum Source {
    /// The owning user's home; `broker` only records restart waits.
    Local {
        /// Current, already migrated Run home.
        home: PathBuf,
        /// Resident broker owning planned-restart state.
        broker: Arc<dyn CliBroker>,
    },
    /// An authenticated broker socket; only projected selectors are sent.
    Broker(Arc<dyn CliBroker>),
}

/// Serves exactly one pull on stdin/stdout and returns the process status:
/// 0 after a reply line, 1 when no valid reply could be written (the error
/// is reported payload-free on stderr). A missed request deadline exits the
/// process with status 124 inside [`serve_stdio`]. `transport` is
/// `codex_queue` or `claude_uds`.
pub(crate) async fn run(source: Source, transport: String) -> Result<i32> {
    let handle = tokio::runtime::Handle::current();
    let served = tokio::task::spawn_blocking(move || {
        serve_stdio(|request| handle.block_on(answer(request, &source, &transport)))
    })
    .await
    .map_err(|_| Error::Runtime("bridge pull worker failed".into()))?;
    Ok(match served {
        Ok(_) => 0,
        Err(error) => {
            eprintln!("agent-run: bridge pull failed: {error}");
            1
        }
    })
}

/// Computes the answer for one decoded request; never panics on input and
/// never writes in `shadow` mode.
pub(crate) async fn answer(
    request: &PullRequestV1,
    source: &Source,
    transport: &str,
) -> PullAnswer {
    let admitted = match pull::admit(request, transport) {
        Ok(admitted) => admitted,
        Err(answer) => return answer,
    };
    let shadow = request.mode == PullMode::Shadow;
    match admitted {
        pull::Admitted::Context(reference) => {
            let read = match source {
                Source::Local { home, .. } => hooks::context::read_for_pull(
                    home,
                    &reference,
                    &pull::reminded(request, &reference),
                    None,
                ),
                Source::Broker(broker) => {
                    broker_context(broker.as_ref(), request, &reference, transport).await
                }
            };
            pull::context_answer(request, &reference, read)
        }
        pull::Admitted::Bind(payload) => match source {
            Source::Local { home, broker } => {
                local_bind(home, broker.as_ref(), request, &payload, transport, shadow).await
            }
            Source::Broker(broker) => {
                broker_bind(broker.as_ref(), request, &payload, transport).await
            }
        },
    }
}

/// Reads the pull context through `_hook_context` with normalized identity only.
async fn broker_context(
    broker: &dyn CliBroker,
    request: &PullRequestV1,
    reference: &OrchestratorRef,
    transport: &str,
) -> Result<hooks::context::PullContext> {
    let mut safe = json!({
        "transport": reference.transport,
        "external_session_id": reference.external_session_id,
    });
    if let Some(turn) = &reference.external_turn_id {
        safe["external_turn_id"] = json!(turn);
    }
    let params = pull::PullParams {
        mode: request.mode,
        reminded: pull::reminded_ids(request, reference),
    };
    let value = broker
        .call(
            "_hook_context",
            json!({"payload":safe,"transport":transport,"pull":params}),
        )
        .await?;
    serde_json::from_value(value).map_err(|_| Error::Runtime("invalid broker pull context".into()))
}

/// Binds or records locally like `hook bind`; a restart wait is recorded by
/// the broker that owns it, and `shadow` contacts nothing and writes nothing.
async fn local_bind(
    home: &std::path::Path,
    broker: &dyn CliBroker,
    request: &PullRequestV1,
    payload: &Value,
    transport: &str,
    shadow: bool,
) -> PullAnswer {
    let projected = match pull::project_bind(payload, transport) {
        Ok(projected) => projected,
        Err(error) => return pull::bind_answer(request, Err(error)),
    };
    if projected.restart {
        if shadow {
            return pull::restart_answer(Ok(()));
        }
        let recorded = broker
            .call(
                "_hook_bind",
                json!({"payload":projected.payload,"transport":transport}),
            )
            .await
            .map(|_| ());
        return pull::restart_answer(recorded);
    }
    let outcome = pull::bind_outcome(home, payload, transport, None, shadow)
        .await
        .map(|(bound, failures)| pull::BindOutcome {
            messages: bound.iter().map(|bound| bound.message()).collect(),
            failures,
        });
    pull::bind_answer(request, outcome)
}

/// Sends only projected selectors through `_hook_bind` with pull parameters.
async fn broker_bind(
    broker: &dyn CliBroker,
    request: &PullRequestV1,
    payload: &Value,
    transport: &str,
) -> PullAnswer {
    let projected = match pull::project_bind(payload, transport) {
        Ok(projected) => projected,
        Err(error) => return pull::bind_answer(request, Err(error)),
    };
    let params = pull::PullParams {
        mode: request.mode,
        reminded: vec![],
    };
    let result = broker
        .call(
            "_hook_bind",
            json!({"payload":projected.payload,"transport":transport,"pull":params}),
        )
        .await;
    if projected.restart {
        return pull::restart_answer(result.map(|_| ()));
    }
    pull::bind_answer(
        request,
        result.and_then(|value| {
            serde_json::from_value(value)
                .map_err(|_| Error::Runtime("invalid broker binding outcome".into()))
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::CliFuture;
    use agent_run_core::hooks::pull::protocol::{PullStatus, decode_pull_request};
    use std::sync::Mutex;

    /// Records every broker call and answers with a fixed value.
    struct Recorder {
        calls: Mutex<Vec<(String, Value)>>,
        reply: Value,
    }

    impl CliBroker for Recorder {
        fn call<'a>(&'a self, method: &'a str, params: Value) -> CliFuture<'a> {
            self.calls.lock().unwrap().push((method.to_owned(), params));
            let reply = self.reply.clone();
            Box::pin(async move { Ok(reply) })
        }
    }

    /// A broker recorder answering `reply`.
    fn recorder(reply: Value) -> Arc<Recorder> {
        Arc::new(Recorder {
            calls: Mutex::new(vec![]),
            reply,
        })
    }

    /// A synthetic Pull v1 request for the root Codex session `chat-1`.
    fn request(mode: &str, event: &str, native: Value) -> PullRequestV1 {
        let frame = json!({
            "protocol":"bridge.pull.v1","request_id":"r-1","mode":mode,
            "deadline_ms":2500,"max_bytes":16384,"event":{"name":event},
            "actor":{"address":"local/codex/store-a/chat-1","harness":"codex","role":"root","context_gen":1},
            "native":native,
        });
        decode_pull_request(&serde_json::to_vec(&frame).unwrap()).unwrap()
    }

    #[tokio::test]
    async fn broker_mode_sends_only_projected_selectors_with_pull_params() {
        let native = json!({"session_id":"chat-1","turn_id":"t-1","tool_name":"mcp__agent-run__start",
            "tool_response":{"content":[{"type":"text","text":"{\"agent_id\":\"ag-20261221-120000-aaaaaaaaaa\",\"sequence\":1,\"task\":\"secret\"}"}]},
            "tool_input":{"task":"secret"}});
        for mode in ["deliver", "shadow"] {
            let broker =
                recorder(json!({"messages":["agent-run: agent a is bound"],"failures":[]}));
            let source = Source::Broker(broker.clone());
            let answer = answer(
                &request(mode, "PostToolUse", native.clone()),
                &source,
                "codex_queue",
            )
            .await;
            assert_eq!(answer.status, PullStatus::Ok);
            assert_eq!(answer.items[0].kind, pull::BIND_KIND);
            let calls = broker.calls.lock().unwrap();
            assert_eq!(
                calls.as_slice(),
                [(
                    "_hook_bind".to_owned(),
                    json!({"payload":{"transport":"codex_queue","external_session_id":"chat-1",
                        "external_turn_id":"t-1","agent_id":"ag-20261221-120000-aaaaaaaaaa","sequence":1},
                        "transport":"codex_queue","pull":{"mode":mode}})
                )]
            );
        }
        let broker =
            recorder(json!({"active":null,"reminder":null,"unrated":[],"unrated_complete":true}));
        let source = Source::Broker(broker.clone());
        let native = json!({"session_id":"chat-1","hook_event_name":"UserPromptSubmit"});
        let answer = answer(
            &request("shadow", "UserPromptSubmit", native),
            &source,
            "codex_queue",
        )
        .await;
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Empty, "no_context")
        );
        assert_eq!(
            broker.calls.lock().unwrap()[0],
            (
                "_hook_context".to_owned(),
                json!({"payload":{"transport":"codex_queue","external_session_id":"chat-1"},
                    "transport":"codex_queue","pull":{"mode":"shadow"}})
            )
        );
    }

    #[tokio::test]
    async fn shadow_restart_contacts_nothing_and_deliver_records_through_the_broker() {
        let native = json!({"session_id":"chat-1","tool_name":"mcp__agent_run__start",
            "tool_response":{"accepted":false,"agent_run_restart_id":9}});
        let home = PathBuf::from("/nonexistent-run-home");
        let broker = recorder(json!({}));
        let source = Source::Local {
            home: home.clone(),
            broker: broker.clone(),
        };
        let answer = answer(
            &request("shadow", "PostToolUse", native.clone()),
            &source,
            "codex_queue",
        )
        .await;
        assert_eq!(answer.items[0].kind, pull::RESTART_KIND);
        assert!(
            broker.calls.lock().unwrap().is_empty(),
            "shadow called the broker"
        );
        let answer = super::answer(
            &request("deliver", "PostToolUse", native),
            &source,
            "codex_queue",
        )
        .await;
        assert_eq!(answer.code, "restart_recorded");
        assert_eq!(
            broker.calls.lock().unwrap().as_slice(),
            [(
                "_hook_bind".to_owned(),
                json!({"payload":{"hook_event_name":"PostToolUse","session_id":"chat-1",
                    "tool_response":{"accepted":false,"agent_run_restart_id":9}},"transport":"codex_queue"})
            )]
        );
    }

    #[tokio::test]
    async fn broker_failures_are_never_confirmations() {
        struct Down;
        impl CliBroker for Down {
            fn call<'a>(&'a self, _: &'a str, _: Value) -> CliFuture<'a> {
                Box::pin(async { Err(Error::BrokerUnavailable) })
            }
        }
        let source = Source::Broker(Arc::new(Down));
        let bind = json!({"session_id":"chat-1","tool_name":"mcp__agent_run__start",
            "tool_response":{"agent_id":"ag-20261221-120000-aaaaaaaaaa","sequence":1}});
        let answer = answer(
            &request("deliver", "PostToolUse", bind),
            &source,
            "codex_queue",
        )
        .await;
        assert_eq!(answer.items[0].kind, pull::BIND_ERROR_KIND);
        let prompt = json!({"session_id":"chat-1"});
        let answer = super::answer(
            &request("deliver", "UserPromptSubmit", prompt),
            &source,
            "codex_queue",
        )
        .await;
        assert_eq!(answer.status, PullStatus::Unavailable);
        let restart = json!({"session_id":"chat-1","tool_name":"mcp__agent_run__start",
            "tool_response":{"accepted":false,"agent_run_restart_id":9}});
        let answer = super::answer(
            &request("deliver", "PostToolUse", restart),
            &source,
            "codex_queue",
        )
        .await;
        assert_eq!(
            (answer.status, answer.code.as_str()),
            (PullStatus::Ok, "restart_failed")
        );
        assert_eq!(answer.items[0].kind, pull::BIND_ERROR_KIND);
    }
}
