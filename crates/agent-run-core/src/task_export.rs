//! Task-record exporter: projects terminal executions and pushes their
//! records to Agent Stats (`docs/task-records.md` section 8.3).
//!
//! The broker maintenance loop calls [`Exporter::tick`](crate::task_export::Exporter::tick) about every 15 s. It
//! does nothing unless `[stats] export = true` names a socket. A pass first
//! projects queued and missing records (which also backfills retained
//! history on first enable), then sends up to 20 pending revisions, one
//! `record_task` request per connection. A retryable failure stops the pass
//! and backs off exponentially from 5 s to 5 min; the same revision is resent
//! later, so an unknown `write_timeout` outcome resolves as `unchanged`.

use crate::{Error, Result, service::Service};
use agent_run_store::task_records::{self, ExportOutcome, ProjectedItem};
use serde_json::Value;
use std::{
    collections::HashSet,
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// Records sent per pass.
pub const EXPORT_BATCH: usize = 20;
/// Executions projected per pass.
pub const PROJECTION_BATCH: usize = 32;
/// Minimum time between passes.
pub const PASS_INTERVAL: Duration = Duration::from_secs(15);
/// First retry delay after Stats is unreachable or busy.
pub const BACKOFF_MIN: Duration = Duration::from_secs(5);
/// Longest retry delay.
pub const BACKOFF_MAX: Duration = Duration::from_secs(300);
/// Connect, write and read deadline of one request.
const IO_TIMEOUT: Duration = Duration::from_secs(10);
/// Largest accepted reply line.
const MAX_REPLY_BYTES: u64 = 64 * 1024;

/// Results Stats returns for a stored or already-known revision.
const DELIVERED: [&str; 5] = ["inserted", "updated", "unchanged", "stale", "expired"];
/// Stats error codes that refuse a revision permanently.
const PERMANENT: [&str; 7] = [
    "not_permitted",
    "unsupported_version",
    "unsupported_record_version",
    "invalid_record",
    "invalid_time",
    "invalid_consistency",
    "revision_conflict",
];

/// Classification of one Stats reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// The revision is stored (or known, stale or expired).
    Delivered,
    /// A permanent refusal with its code.
    Refused(String),
    /// Busy, timed out, failed or unreadable: resend later.
    Retry,
}

/// Classifies one reply line of the Stats protocol (section 11).
pub fn classify_reply(line: &str) -> Reply {
    let Ok(reply) = serde_json::from_str::<Value>(line) else {
        return Reply::Retry;
    };
    if reply["version"] != 1 {
        return Reply::Retry;
    }
    match reply["ok"].as_bool() {
        Some(true) => match reply.pointer("/data/result").and_then(Value::as_str) {
            Some(result) if DELIVERED.contains(&result) => Reply::Delivered,
            _ => Reply::Retry,
        },
        Some(false) => match reply["error"].as_str() {
            Some(code) if PERMANENT.contains(&code) => Reply::Refused(code.to_owned()),
            _ => Reply::Retry,
        },
        None => Reply::Retry,
    }
}

/// Sends one `record_task` frame with the exact stored record bytes and
/// returns the reply line. Any I/O failure is retryable.
pub fn send_record(socket: &Path, record_json: &str) -> std::io::Result<String> {
    let mut stream = UnixStream::connect(socket)?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    let frame = format!("{{\"version\":1,\"op\":\"record_task\",\"record\":{record_json}}}\n");
    stream.write_all(frame.as_bytes())?;
    stream.flush()?;
    let mut line = String::new();
    BufReader::new(std::io::Read::take(stream, MAX_REPLY_BYTES)).read_line(&mut line)?;
    Ok(line)
}

/// Exporter state owned by one broker maintenance task.
#[derive(Debug, Default)]
pub struct Exporter {
    /// Earliest next pass.
    next_pass: Option<Instant>,
    /// Current retry delay; zero after a clean pass.
    backoff: Duration,
    /// Executions without an exportable record (backfill skips them).
    unprojectable: HashSet<String>,
}

/// What one pass did, for tests and diagnostics.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PassReport {
    /// Projections submitted to the writer.
    pub projected: usize,
    /// Revisions Stats accepted.
    pub delivered: usize,
    /// Revisions Stats refused permanently.
    pub refused: usize,
    /// Whether the pass stopped on a retryable failure.
    pub retry: bool,
}

impl Exporter {
    /// The configured socket of an enabled exporter.
    fn socket(service: &Service) -> Option<PathBuf> {
        service
            .current_provider_config()
            .ok()
            .and_then(|(config, _)| config.stats.enabled_socket().map(Path::to_path_buf))
    }

    /// Runs one pass when the exporter is enabled and due.
    pub async fn tick(&mut self, service: &Service) -> Result<Option<PassReport>> {
        let Some(socket) = Self::socket(service) else {
            return Ok(None);
        };
        let now = Instant::now();
        if self.next_pass.is_some_and(|next| now < next) {
            return Ok(None);
        }
        let report = self.pass(service, socket).await;
        let delay = match &report {
            Ok(report) if !report.retry => {
                self.backoff = Duration::ZERO;
                PASS_INTERVAL
            }
            _ => {
                self.backoff = if self.backoff.is_zero() {
                    BACKOFF_MIN
                } else {
                    (self.backoff * 2).min(BACKOFF_MAX)
                };
                self.backoff
            }
        };
        self.next_pass = Some(Instant::now() + delay);
        report.map(Some)
    }

    /// Current retry delay (zero when Stats answered the last pass).
    pub fn backoff(&self) -> Duration {
        self.backoff
    }

    /// Projects pending records, then sends up to [`EXPORT_BATCH`] revisions.
    pub async fn pass(&mut self, service: &Service, socket: PathBuf) -> Result<PassReport> {
        let mut report = PassReport::default();
        let producer = task_records::producer();
        let home = service.home.clone();
        let skip = self.unprojectable.clone();
        let projection_producer = producer.clone();
        let items: Vec<ProjectedItem> = tokio::task::spawn_blocking(move || {
            let reader =
                agent_run_store::writer::StoreReader::open_with(&home, Duration::from_secs(1))?;
            let candidates =
                task_records::projection_candidates(reader.conn(), PROJECTION_BATCH * 8)?;
            let mut items = Vec::new();
            for (id, generation) in candidates {
                if generation.is_none() && skip.contains(id.as_str()) {
                    continue;
                }
                if items.len() >= PROJECTION_BATCH {
                    break;
                }
                let projection = task_records::project(reader.conn(), &id, &projection_producer)?;
                items.push(ProjectedItem {
                    execution_id: id,
                    generation,
                    projection,
                });
            }
            Ok::<_, Error>(items)
        })
        .await
        .map_err(|_| Error::Runtime("task record projection stopped".into()))??;
        for item in &items {
            if item.projection.is_none() {
                self.unprojectable.insert(item.execution_id.to_string());
            }
        }
        if !items.is_empty() {
            report.projected = items.len();
            service
                .lane("retention")?
                .local(
                    agent_run_store::ops::StoreTaskRecords {
                        items,
                        at: crate::domain::now(),
                    },
                    crate::broker_writer::BROKER_BUDGET,
                )
                .await?;
        }
        let home = service.home.clone();
        let pending_producer = producer.clone();
        let pending = tokio::task::spawn_blocking(move || {
            let reader =
                agent_run_store::writer::StoreReader::open_with(&home, Duration::from_secs(1))?;
            task_records::pending_exports(reader.conn(), &pending_producer, EXPORT_BATCH)
        })
        .await
        .map_err(|_| Error::Runtime("task record export read stopped".into()))??;
        if pending.is_empty() {
            return Ok(report);
        }
        let results = tokio::task::spawn_blocking(move || {
            let mut results = Vec::new();
            let mut retry = false;
            for record in pending {
                let reply = send_record(&socket, &record.record_json)
                    .map(|line| classify_reply(&line))
                    .unwrap_or(Reply::Retry);
                match reply {
                    Reply::Delivered => results.push((
                        record.execution_id,
                        record.revision,
                        ExportOutcome::Delivered,
                    )),
                    Reply::Refused(code) => results.push((
                        record.execution_id,
                        record.revision,
                        ExportOutcome::Refused { code },
                    )),
                    Reply::Retry => {
                        retry = true;
                        break;
                    }
                }
            }
            (results, retry)
        })
        .await
        .map_err(|_| Error::Runtime("task record export stopped".into()))?;
        let (results, retry) = results;
        report.retry = retry;
        report.delivered = results
            .iter()
            .filter(|(_, _, outcome)| *outcome == ExportOutcome::Delivered)
            .count();
        report.refused = results.len() - report.delivered;
        if !results.is_empty() {
            service
                .lane("retention")?
                .local(
                    agent_run_store::ops::RecordTaskExports { results, producer },
                    crate::broker_writer::BROKER_BUDGET,
                )
                .await?;
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replies_are_classified_per_contract() {
        for result in DELIVERED {
            assert_eq!(
                classify_reply(&format!(
                    r#"{{"version":1,"ok":true,"data":{{"result":"{result}","revision":1}}}}"#
                )),
                Reply::Delivered
            );
        }
        for code in PERMANENT {
            assert_eq!(
                classify_reply(&format!(r#"{{"version":1,"ok":false,"error":"{code}"}}"#)),
                Reply::Refused(code.into())
            );
        }
        for code in [
            "busy",
            "write_timeout",
            "write_failed",
            "invalid_request",
            "unknown_op",
        ] {
            assert_eq!(
                classify_reply(&format!(r#"{{"version":1,"ok":false,"error":"{code}"}}"#)),
                Reply::Retry
            );
        }
        assert_eq!(classify_reply(""), Reply::Retry);
        assert_eq!(classify_reply("not json"), Reply::Retry);
        assert_eq!(
            classify_reply(r#"{"version":1,"ok":true,"data":{"result":"mystery"}}"#),
            Reply::Retry
        );
    }
}
