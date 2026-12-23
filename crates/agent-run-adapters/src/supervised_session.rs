//! Registration of a worker session with Agent Bridge by its supervisor.
//!
//! A harness home without Bridge hooks cannot tell Bridge which session runs. The
//! supervisor then binds the owner socket after the spawn, so nothing about it
//! enters the worker, and reports the session on Bridge's native channel. The
//! wire contract belongs to Bridge: "Supervised sessions" in its
//! `docs/linux-native-owner.md`.

use crate::{
    native_owner::{ACTIVE_INPUT, Owner, peer, protected},
    redact::plain_text,
};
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
/// Budget of a whole offer, of connecting and sending a registration, and of one
/// report.
const EXCHANGE_BUDGET: Duration = Duration::from_secs(5);
/// Budget of the answer to a registration; it has to exceed Bridge's own bound,
/// because every retry replaces the registration and queues another round.
///
/// A standalone Bridge answers after one database commit. In its system service the
/// answer follows a round through every account's store, which can wait 120 seconds
/// for a hook that still confirms its messages. Bridge bounds one round with 600
/// seconds (`BINDING_TIMEOUT`) and starts another only within that time and only if
/// the first was never sent, so it answers or closes the connection within 1200
/// seconds. A Bridge that stops closes the connection at once.
const REGISTER_BUDGET: Duration = Duration::from_secs(1230);
/// Longest recorded class and detail of a refusal, in characters.
const REFUSAL_CHARS: (usize, usize) = (64, 256);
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

/// Why a request got no `ok`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Denied {
    /// Bridge refused it.
    Refused {
        /// Its error class.
        class: String,
        /// Its explanation.
        detail: String,
    },
    /// No connection or no usable answer; Bridge may be stopped.
    Unanswered,
}

impl Denied {
    /// The refusal in `answer`. Both texts are untrusted: they lose their control
    /// characters and line breaks and are cut.
    fn of(answer: &Value) -> Self {
        if answer["result"] != "refused" {
            return Self::Unanswered;
        }
        let text = |key: &str, limit| {
            let plain = plain_text(answer[key].as_str().unwrap_or_default());
            let line = plain.split_whitespace().collect::<Vec<_>>().join(" ");
            line.chars().take(limit).collect()
        };
        Self::Refused {
            class: text("class", REFUSAL_CHARS.0),
            detail: text("detail", REFUSAL_CHARS.1),
        }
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
        let answered = exchange(&self.channel, &request, EXCHANGE_BUDGET);
        matches!(timeout(EXCHANGE_BUDGET, answered).await, Ok(Ok(_)))
    }

    /// Binds the owner socket of the started harness `native` and keeps its session
    /// registered until the owner is dropped. `store` is the harness's own store as
    /// its environment names it. Nothing is registered before the harness loop
    /// reports a session with [`Owner::report`].
    ///
    /// `record` gets the data of a `worker_input_session_v1` event when Bridge first
    /// refuses the registration, when it refuses for another reason, and once when it
    /// takes the registration after a refusal. It must not block.
    ///
    /// # Errors
    /// The channel or the directory is not private, or the socket cannot be bound.
    pub fn open(
        self,
        store: &Path,
        native: &process::Identity,
        record: impl Fn(Value) + Send + 'static,
    ) -> Result<Owner> {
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
            tokio::spawn(keep(self.channel, registration, state, record))
        })
    }
}

/// Keeps the reported session registered; ends when the state's sender is gone.
/// Bridge drops a registration with its connection, so every new connection, also
/// one to a restarted Bridge, registers again. `record` is that of
/// [`Settings::open`].
async fn keep(
    channel: PathBuf,
    registration: Value,
    mut state: watch::Receiver<State>,
    record: impl Fn(Value),
) {
    let mut pause = RETRY;
    // The recorded refusal that no registration has followed yet.
    let mut refused = None;
    loop {
        let Ok(now) = state
            .wait_for(|state| state.session.is_some())
            .await
            .map(|state| state.clone())
        else {
            return;
        };
        let mut request = registration.clone();
        request["session_id"] = json!(now.session);
        request["turn"] = now.turn().into();
        let answer = tokio::select! {
            answer = exchange(&channel, &request, REGISTER_BUDGET) => answer,
            // The answer can take long, so another session does not wait for it.
            other = async { state.wait_for(|state| state.session != now.session).await.is_ok() } => {
                if other { continue } else { return }
            }
        };
        match answer {
            Ok(connection) => {
                if refused.take().is_some() {
                    record(json!({"state":"registered"}));
                }
                hold(connection, now, &mut state).await;
                pause = RETRY;
            }
            Err(Denied::Unanswered) => {}
            Err(denied) if refused.as_ref() == Some(&denied) => {}
            Err(denied) => {
                if let Denied::Refused { class, detail } = &denied {
                    record(json!({"state":"refused","class":class,"detail":detail}));
                }
                refused = Some(denied);
            }
        }
        if state.has_changed().is_err() {
            return;
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(RETRY_MAX);
    }
}

/// Reports the turns of the registered `now` until the connection, the session or
/// the owner ends.
async fn hold(
    (mut reader, mut writer): Connection,
    now: State,
    state: &mut watch::Receiver<State>,
) {
    let mut sent = now.idle;
    loop {
        let current = state.borrow_and_update().clone();
        if current.session != now.session {
            return;
        }
        if current.idle != sent {
            let report = json!({"op":"session_turn","turn":current.turn()});
            if send(&mut writer, &report).await.is_err() {
                return;
            }
            sent = current.idle;
        }
        tokio::select! {
            changed = state.changed() => if changed.is_err() { return },
            // Bridge never writes here, so anything but silence ends it.
            _ = reader.read_u8() => return,
        }
    }
}

/// A connection to Bridge's channel.
type Connection = (BufReader<OwnedReadHalf>, OwnedWriteHalf);

/// Sends one request line on a new connection and returns the connection after
/// Bridge's `ok`, for which it waits at most `answer`.
async fn exchange(
    channel: &Path,
    request: &Value,
    answer: Duration,
) -> std::result::Result<Connection, Denied> {
    let sent = async {
        protected(channel, true)?;
        let stream = UnixStream::connect(channel).await?;
        peer(&stream)?;
        let (reader, mut writer) = stream.into_split();
        send(&mut writer, request).await?;
        Ok::<_, agent_run_domain::Error>((BufReader::new(reader), writer))
    };
    let Ok(Ok((mut reader, writer))) = timeout(EXCHANGE_BUDGET, sent).await else {
        return Err(Denied::Unanswered);
    };
    let mut line = Vec::new();
    let mut bounded = (&mut reader).take(ANSWER_BYTES);
    let read = bounded.read_until(b'\n', &mut line);
    if !matches!(timeout(answer, read).await, Ok(Ok(_))) {
        return Err(Denied::Unanswered);
    }
    match serde_json::from_slice::<Value>(&line) {
        Ok(answer) if answer["result"] == "ok" => Ok((reader, writer)),
        Ok(answer) => Err(Denied::of(&answer)),
        Err(_) => Err(Denied::Unanswered),
    }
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

    const OK: &str = "{\"result\":\"ok\"}\n";
    const REFUSED: &str = "{\"result\":\"refused\",\"class\":\"unavailable\",\"detail\":\"x\"}\n";

    /// A private directory with a scripted channel in it.
    fn channel() -> (tempfile::TempDir, PathBuf, UnixListener) {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().canonicalize().unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        let channel = directory.join("c.sock");
        let listener = UnixListener::bind(&channel).unwrap();
        std::fs::set_permissions(&channel, std::fs::Permissions::from_mode(0o600)).unwrap();
        (root, channel, listener)
    }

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
        let (root, channel, listener) = channel();
        let settings = Settings {
            channel: channel.clone(),
            directory: root.path().into(),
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
        let registration = json!({"op":"session_register"});
        let task = tokio::spawn(keep(channel, registration, reported, |_| {}));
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
        state.send_replace(State::new(Some("s"), false));
        let report = json!({"op":"session_turn","turn":"running"});
        assert_eq!(line(&mut reader).await, Some(report));
        drop(state);
        assert_eq!(line(&mut reader).await, None);
        task.await.unwrap();
    }

    /// Bridge may need much longer than a connection for its answer. The late `ok` is
    /// taken on the connection that asked, and neither another session nor the end of
    /// the owner waits for one. An offer stays short.
    #[tokio::test(start_paused = true)]
    async fn a_registration_waits_for_a_late_answer() {
        let (root, channel, listener) = channel();
        let settings = Settings {
            channel: channel.clone(),
            directory: root.path().into(),
            harness: HarnessId::Codex,
            producer_uid: 7,
        };
        let asked = tokio::time::Instant::now();
        assert!(!settings.offered().await);
        assert_eq!(asked.elapsed().as_secs(), EXCHANGE_BUDGET.as_secs());
        drop(listener.accept().await.unwrap());

        let (state, reported) = watch::channel(State::new(Some("s"), false));
        let registration = json!({"op":"session_register"});
        let task = tokio::spawn(keep(channel, registration, reported, |_| {}));
        let (first, mut reader, mut writer) = serve(&listener, "").await;
        assert_eq!(first["session_id"], "s");
        tokio::time::sleep(Duration::from_secs(1200)).await;
        writer.write_all(OK.as_bytes()).await.unwrap();
        state.send_replace(State::new(Some("s"), true));
        let report = json!({"op":"session_turn","turn":"idle"});
        assert_eq!(line(&mut reader).await, Some(report));

        // The next answer never comes.
        state.send_replace(State::new(Some("t"), true));
        let (second, _reader, _writer) = serve(&listener, "").await;
        assert_eq!(second["session_id"], "t");
        let changed = tokio::time::Instant::now();
        state.send_replace(State::new(Some("u"), true));
        let (third, ..) = serve(&listener, "").await;
        assert_eq!(third["session_id"], "u");
        drop(state);
        task.await.unwrap();
        assert!(changed.elapsed() < RETRY, "{:?}", changed.elapsed());
    }

    /// A refusal is recorded when it first comes and when it changes, not at every
    /// retry, as one bounded line without control characters. The registration that
    /// ends it is recorded once; a lost connection is not a refusal.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_is_recorded_once_until_it_changes() {
        let (_root, channel, listener) = channel();
        let (record, mut recorded) = tokio::sync::mpsc::unbounded_channel();
        let (state, reported) = watch::channel(State::new(Some("s"), false));
        let registration = json!({"op":"session_register"});
        let task = tokio::spawn(keep(channel, registration, reported, move |data| {
            record.send(data).unwrap();
        }));
        let hostile = json!({
            "result":"refused","class":"c".repeat(1000),
            "detail":format!("\u{1b}[31ma\n\u{0}b {}", "д".repeat(1000)),
        });
        for answer in [
            REFUSED,
            REFUSED,
            "",
            "{}\n",
            REFUSED,
            &format!("{hostile}\n"),
            OK,
            OK,
            REFUSED,
        ] {
            serve(&listener, answer).await;
        }
        let refused =
            |class: &str, detail: &str| json!({"state":"refused","class":class,"detail":detail});
        for expected in [
            refused("unavailable", "x"),
            refused(&"c".repeat(64), &format!("a b {}", "д".repeat(252))),
            json!({"state":"registered"}),
            refused("unavailable", "x"),
        ] {
            assert_eq!(recorded.recv().await, Some(expected));
        }
        drop(state);
        task.await.unwrap();
        assert_eq!(recorded.recv().await, None);
    }
}
