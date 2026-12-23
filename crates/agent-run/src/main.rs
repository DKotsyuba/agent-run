use clap::{Parser, error::ErrorKind};

/// Parses the CLI, preserving global errors while doctor uses 0/2/3 for
/// passed checks, failed checks and invocation/report failures respectively.
/// The retired `hook context` always emits an empty JSON response with exit 0,
/// and `hook bind` does so after logging a failure, both in operator mode too.
/// Other commands remain strict.
#[tokio::main]
async fn main() {
    let arguments: Vec<_> = std::env::args_os().collect();
    let doctor = agent_run::cli::doctor_invocation(&arguments);
    let operator_option = arguments.iter().skip(1).any(|argument| {
        argument.to_str().is_some_and(|value| {
            matches!(value, "--broker-socket" | "--broker-uid")
                || value.starts_with("--broker-socket=")
                || value.starts_with("--broker-uid=")
        })
    });
    let retired_context = agent_run::cli::context_hook_invocation(&arguments);
    let bind_hook = agent_run::cli::bind_hook_invocation(&arguments);
    let cli = match agent_run::cli::Cli::try_parse_from(arguments) {
        Ok(cli) => cli,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) =>
        {
            let _ = error.print();
            std::process::exit(0);
        }
        Err(_) if retired_context => {
            println!("{{}}");
            std::process::exit(0);
        }
        Err(_) if bind_hook => {
            agent_run_core::hooks::bind::log_failure(&agent_run_domain::error::invalid(
                "invalid bind hook invocation",
            ));
            println!("{{}}");
            std::process::exit(0);
        }
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::json!({"error":{"type":"ValidationError","message":error.to_string().chars().take(512).collect::<String>()}})
            );
            std::process::exit(if doctor { 3 } else { 2 });
        }
    };
    let home = if bind_hook && !operator_option {
        agent_run_platform::fs::home(cli.home.clone()).ok()
    } else {
        None
    };
    if let Some(home) = &home {
        agent_run_core::logging::configure(home, "cli");
    }
    let code = match agent_run::cli::run(cli).await {
        Ok(code) => code,
        Err(_) if retired_context => 0,
        Err(error) if bind_hook => {
            use std::io::Write;
            agent_run_core::hooks::bind::log_failure(&error);
            let _ = writeln!(std::io::stdout(), "{{}}");
            0
        }
        Err(error) => {
            let public = error.public();
            let mut details = serde_json::json!({"type":public.kind,"message":public.message});
            if let Some(object) = details.as_object_mut() {
                if let Some(agent_id) = public.agent_id {
                    object.insert("agent_id".into(), agent_id.into());
                }
                if let Some(failure_kind) = public.failure_kind {
                    object.insert("failure_kind".into(), failure_kind.into());
                }
                if let Some(failure_stage) = public.failure_stage {
                    object.insert("failure_stage".into(), failure_stage.into());
                }
                if let Some(reason) = public.reason {
                    object.insert("reason".into(), serde_json::json!(reason));
                }
                if let Some((sequence, status)) = error.sequence_mismatch() {
                    object.insert("latest_sequence".into(), serde_json::json!(sequence));
                    object.insert("latest_status".into(), serde_json::json!(status));
                }
                if object.contains_key("failure_kind") {
                    object.insert("status".into(), "failed".into());
                }
            }
            let value = serde_json::json!({"error":details});
            // MCP protocol errors never spill JSON onto the stdio protocol stream.
            eprintln!("{value}");
            if doctor {
                3
            } else {
                error.protocol_mapping().cli_exit_code
            }
        }
    };
    std::process::exit(code);
}
