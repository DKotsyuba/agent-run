//! Registration of a worker session with Agent Bridge by its supervisor.
//!
//! A harness home without Bridge hooks cannot tell Bridge which session runs. The
//! supervisor then binds the owner socket after the spawn, so nothing about it
//! enters the worker, and reports the session on Bridge's native channel. The
//! wire contract belongs to Bridge: "Supervised sessions" in its
//! `docs/linux-native-owner.md`.

use crate::native_owner::{ACTIVE_INPUT, Owner, peer, protected};
use agent_run_domain::{HarnessId, Result, error::invalid};
use agent_run_platform::process;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::watch,
    time::timeout,
};

/// The only producer a supervised session accepts.
pub const PRODUCER: &str = "agent-run";
/// Longest answer line of Bridge.
const ANSWER_BYTES: u64 = 4096;
/// Budget of one connection with its request and answer, and of one report.
const EXCHANGE_BUDGET: Duration = Duration::from_secs(5);
/// First pause before another registration; it doubles up to [`RETRY_MAX`].
const RETRY: Duration = Duration::from_millis(500);
/// Longest pause between two registrations.
const RETRY_MAX: Duration = Duration::from_secs(5);

/// How one launch may register its session: launch settings that never reach the
/// harness.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Protected native channel of Bridge.
    pub channel: PathBuf,
    /// Private directory for the owner socket.
    pub directory: PathBuf,
    /// Harness of the launch.
    pub harness: HarnessId,
    /// Unix account under which Agent Run publishes its instructions.
    pub producer_uid: u32,
}

/// The session and turn state that the harness loop last reported.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct State {
    /// Native session, once the harness named it.
    session: Option<String>,
    /// Whether the worker waits for input.
    idle: bool,
}

impl State {
    /// The state of `session`.
    pub(crate) fn new(session: Option<&str>, idle: bool) -> Self {
        Self {
            session: session.map(str::to_owned),
            idle,
        }
    }

    /// Wire name of the turn state.
    fn turn(&self) -> &'static str {
        if self.idle { "idle" } else { "running" }
    }
}

/// Bridge's wire name of a harness whose sessions a supervisor can register.
fn wire_name(harness: HarnessId) -> Option<&'static str> {
    match harness {
        HarnessId::Codex => Some("Codex"),
        HarnessId::ClaudeCode => Some("ClaudeCode"),
        HarnessId::OpenCode => None,
    }
}

impl Settings {
    /// Asks Bridge whether it would take a registration of this harness that
    /// accepts only Agent Run. An older, stopped or differently configured Bridge
    /// is `false`.
    pub async fn offered(&self) -> bool {
        let Some(harness) = wire_name(self.harness) else {
            return false;
        };
        let request = json!({"op":"session_offer","v":1,"harness":harness,"producer_uid":self.producer_uid,"producers":[PRODUCER]});
        exchange(&self.channel, &request).await.is_ok()
    }

    /// Binds the owner socket of the started harness `native` and keeps its session
    /// registered until the owner is dropped. `store` is the harness's own store as
    /// its environment names it. Nothing is registered before the harness loop
    /// reports a session with [`Owner::report`].
    ///
    /// # Errors
    /// The channel or the directory is not private, or the socket cannot be bound.
    pub fn open(self, store: &Path, native: &process::Identity) -> Result<Owner> {
        let harness = wire_name(self.harness)
            .ok_or_else(|| invalid("this harness has no session registration"))?;
        Owner::supervised(self.channel.clone(), &self.directory, |socket, state| {
            let registration = json!({
                "op":"session_register","v":1,"harness":harness,
                "store":store,"native_pid":native.pid,
                "native_start_time":native.birth.floor() as u64,
                "owner_socket":socket,"features":[ACTIVE_INPUT],
                "producer_uid":self.producer_uid,"producers":[PRODUCER],
            });
            tokio::spawn(keep(self.channel, registration, state))
        })
    }
}

/// Keeps the reported session registered; ends when the state's sender is gone.
/// Bridge drops a registration with its connection, so every new connection, also
/// one to a restarted Bridge, registers again.
async fn keep(channel: PathBuf, registration: Value, mut state: watch::Receiver<State>) {
    let mut pause = RETRY;
    loop {
        let Ok(now) = state
            .wait_for(|state| state.session.is_some())
            .await
            .map(|state| state.clone())
        else {
            return;
        };
        if hold(&channel, &registration, now, &mut state).await {
            pause = RETRY;
        }
        if state.has_changed().is_err() {
            return;
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(RETRY_MAX);
    }
}

/// Registers `now` and reports its turns until the connection, the session or the
/// owner ends. Returns whether Bridge took the registration.
async fn hold(
    channel: &Path,
    registration: &Value,
    now: State,
    state: &mut watch::Receiver<State>,
) -> bool {
    let mut request = registration.clone();
    request["session_id"] = json!(now.session);
    request["turn"] = now.turn().into();
    let Ok((mut reader, mut writer)) = exchange(channel, &request).await else {
        return false;
    };
    let mut sent = now.idle;
    loop {
        let current = state.borrow_and_update().clone();
        if current.session != now.session {
            return true;
        }
        if current.idle != sent {
            let report = json!({"op":"session_turn","turn":current.turn()});
            if send(&mut writer, &report).await.is_err() {
                return true;
            }
            sent = current.idle;
        }
        tokio::select! {
            changed = state.changed() => if changed.is_err() { return true },
            // Bridge never writes here, so anything but silence ends it.
            _ = reader.read_u8() => return true,
        }
    }
}

/// Sends one request line on a new connection and returns it after Bridge's `ok`.
async fn exchange(
    channel: &Path,
    request: &Value,
) -> Result<(BufReader<OwnedReadHalf>, OwnedWriteHalf)> {
    let answered = async {
        protected(channel, true)?;
        let stream = UnixStream::connect(channel).await?;
        peer(&stream)?;
        let (reader, mut writer) = stream.into_split();
        send(&mut writer, request).await?;
        let mut reader = BufReader::new(reader);
        let mut line = Vec::new();
        (&mut reader)
            .take(ANSWER_BYTES)
            .read_until(b'\n', &mut line)
            .await?;
        let answer: Value = serde_json::from_slice(&line)?;
        if answer["result"] != "ok" {
            return Err(invalid("Bridge refused the session registration"));
        }
        Ok((reader, writer))
    };
    timeout(EXCHANGE_BUDGET, answered)
        .await
        .map_err(|_| invalid("Bridge did not answer the session registration"))?
}

/// Writes one line within the budget.
async fn send(writer: &mut OwnedWriteHalf, line: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(line)?;
    bytes.push(b'\n');
    timeout(EXCHANGE_BUDGET, writer.write_all(&bytes))
        .await
        .map_err(|_| invalid("Bridge does not read the session registration"))??;
    Ok(())
}

#[cfg(test)]
mod tests {
    //! The registration connection against a scripted Bridge channel.
    use super::*;
    use tokio::net::UnixListener;

    /// Takes the next connection and answers its first line with `answer`.
    async fn serve(
        listener: &UnixListener,
        answer: &str,
    ) -> (Value, BufReader<OwnedReadHalf>, OwnedWriteHalf) {
        let (stream, _) = timeout(Duration::from_secs(20), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::new(reader);
        let line = line(&mut reader).await.unwrap();
        writer.write_all(answer.as_bytes()).await.unwrap();
        (line, reader, writer)
    }

    /// The next line, or `None` at the end of the connection.
    async fn line(reader: &mut BufReader<OwnedReadHalf>) -> Option<Value> {
        let mut line = String::new();
        let read = timeout(Duration::from_secs(20), reader.read_line(&mut line));
        (read.await.unwrap().unwrap() > 0).then(|| serde_json::from_str(&line).unwrap())
    }

    /// Nothing is registered before the session is known. Changes are reported on the
    /// same connection, a lost or refused one is replaced with the current state, and
    /// the end of the owner ends it.
    #[tokio::test]
    async fn a_session_stays_registered_until_its_owner_ends() {
        const OK: &str = "{\"result\":\"ok\"}\n";
        const REFUSED: &str =
            "{\"result\":\"refused\",\"class\":\"unavailable\",\"detail\":\"x\"}\n";
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().canonicalize().unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        let channel = directory.join("c.sock");
        let listener = UnixListener::bind(&channel).unwrap();
        std::fs::set_permissions(&channel, std::fs::Permissions::from_mode(0o600)).unwrap();

        let settings = Settings {
            channel: channel.clone(),
            directory,
            harness: HarnessId::Codex,
            producer_uid: 7,
        };
        let (offered, (offer, ..)) = tokio::join!(settings.offered(), serve(&listener, OK));
        assert!(offered);
        assert_eq!(
            offer,
            json!({"op":"session_offer","v":1,"harness":"Codex","producer_uid":7,"producers":["agent-run"]})
        );
        let (offered, _) = tokio::join!(settings.offered(), serve(&listener, REFUSED));
        assert!(!offered);

        let (state, reported) = watch::channel(State::default());
        let task = tokio::spawn(keep(channel, json!({"op":"session_register"}), reported));
        let early = timeout(Duration::from_millis(300), listener.accept()).await;
        assert!(early.is_err(), "registered before the session was known");
        state.send_replace(State::new(Some("s"), false));
        let registered = |turn| json!({"op":"session_register","session_id":"s","turn":turn});
        let (first, mut reader, writer) = serve(&listener, OK).await;
        assert_eq!(first, registered("running"));
        state.send_replace(State::new(Some("s"), true));
        let report = json!({"op":"session_turn","turn":"idle"});
        assert_eq!(line(&mut reader).await, Some(report));

        // Bridge restarts, first refuses, then takes the state of now.
        drop((reader, writer));
        assert_eq!(serve(&listener, REFUSED).await.0, registered("idle"));
        let (again, mut reader, _writer) = serve(&listener, OK).await;
        assert_eq!(again, registered("idle"));
        drop(state);
        assert_eq!(line(&mut reader).await, None);
        task.await.unwrap();
    }
}
