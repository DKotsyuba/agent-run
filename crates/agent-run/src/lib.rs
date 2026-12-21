//! Binary composition facade for the layered Rust port.
#[cfg(not(unix))]
compile_error!("agent-run currently requires macOS or Linux (Unix sockets and process groups)");

pub use agent_run_adapters as adapters;
pub use agent_run_config::{config, policy, profiles};
pub use agent_run_core::{capacity, delivery, dispatch, doc, doctor, hooks, service, supervisor};
pub use agent_run_domain::{Error, Result, domain, error};
pub use agent_run_platform::{frame, fs, process, verify};
pub use agent_run_store as state;

pub mod cli;
pub mod init;
pub mod launchd;
pub mod migrate;
/// Exclusive offline authority over a home's database.
pub mod offline;
/// Opt-in Bridge Pull v1 producer behind `hook bridge-pull`.
mod pull;
mod restart;
pub mod storage_admin;
pub mod system;
pub mod transcript;
pub mod transport;
