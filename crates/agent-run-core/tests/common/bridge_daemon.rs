//! A private `bridge-native-daemon` with its own database, credentials and
//! sockets, shared by the joint test with synthetic harnesses and the live check
//! with real ones. It never touches an installed Bridge service.

use std::{
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// Creates a directory only this user can enter.
pub fn private(path: &Path) {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

/// Writes a file only this user can read.
fn secret(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

/// Starts the daemon process on the configuration in `state`, appending to its log.
fn spawn(binaries: &Path, state: &Path) -> Child {
    let log = fs::File::options()
        .create(true)
        .append(true)
        .open(state.join("daemon.log"))
        .unwrap();
    Command::new(binaries.join("bridge-native-daemon"))
        .arg(state.join("daemon.toml"))
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap()
}

/// One running daemon with a producer and an observer grant for the native
/// stores `local/<harness>/joint`, and the grant of a foreign producer
/// `stranger` with the same rights as the producer.
pub struct Daemon {
    /// The daemon process, killed on drop.
    child: Child,
    /// Database, credentials, configuration and log.
    pub state: tempfile::TempDir,
    /// Directory of the sockets.
    pub sockets: PathBuf,
    /// Keeps a generated socket directory alive.
    _generated: Option<tempfile::TempDir>,
    /// Directory of the Bridge binaries.
    pub binaries: PathBuf,
}

impl Daemon {
    /// Starts the daemon of `binaries` and waits until both of its sockets
    /// accept. `sockets` names an empty private directory, at most 64 bytes for
    /// the Unix sockets below it; `None` creates a temporary one. `kinds` are the
    /// event kinds both grants may use. `marker` replaces the product names by
    /// which Bridge recognizes a harness process.
    pub fn start(
        binaries: PathBuf,
        sockets: Option<PathBuf>,
        kinds: &[&str],
        marker: Option<&str>,
    ) -> Self {
        Self::start_with_pull(binaries, sockets, kinds, marker, None)
    }

    /// [`Self::start`] with the Pull configuration `pull`, which also lets the
    /// OpenCode plugin add context. Bridge accepts that file only below
    /// directories owned by this user or root and not group- or world-writable,
    /// so `sockets`, which holds it, must be such a directory.
    pub fn start_with_pull(
        binaries: PathBuf,
        sockets: Option<PathBuf>,
        kinds: &[&str],
        marker: Option<&str>,
        pull: Option<&str>,
    ) -> Self {
        let generated = sockets.is_none().then(|| tempfile::tempdir().unwrap());
        let sockets = sockets.unwrap_or_else(|| generated.as_ref().unwrap().path().to_owned());
        private(&sockets);
        let sockets = sockets.canonicalize().unwrap();
        private(&sockets.join("c"));
        private(&sockets.join("o"));
        let state = tempfile::tempdir().unwrap();
        private(state.path());
        secret(
            &state.path().join("producer"),
            "synthetic-producer-token-0123456789",
        );
        secret(
            &state.path().join("observer"),
            "synthetic-observer-token-0123456789",
        );
        secret(
            &state.path().join("stranger"),
            "synthetic-stranger-token-0123456789",
        );
        let scopes = r#"["local/claude-code/joint","local/codex/joint","local/opencode/joint"]"#;
        let markers = marker.map_or_else(String::new, |marker| {
            format!("executable_markers=['{marker}']\n")
        });
        let harnesses: String = [
            ("ClaudeCode", true),
            ("Codex", true),
            ("OpenCode", pull.is_some()),
        ]
            .map(|(name, inject)| {
                format!("[[adapters.harnesses]]\nharness='{name}'\nnamespace='joint'\ninject={inject}\nmessage=true\n{markers}")
            })
            .concat();
        let config = format!(
            "database='{database}'\nsocket='{core}'\n[limits]\nmax_admitted_events=1000\n\
             [[grant]]\ntoken='synthetic-producer-token-0123456789'\npublisher='agent-run'\nrecipients=['*']\nkinds={kinds:?}\nmodes=['message','inject']\npolicies=['keep_all']\n\
             [grant.producer_v1]\ndirect_address=true\ndelivery_scopes=true\nnative_scopes={scopes}\n\
             [[grant]]\ntoken='synthetic-stranger-token-0123456789'\npublisher='stranger'\nrecipients=['*']\nkinds={kinds:?}\nmodes=['message','inject']\npolicies=['keep_all']\n\
             [grant.producer_v1]\ndirect_address=true\ndelivery_scopes=true\nnative_scopes={scopes}\n\
             [[grant]]\ntoken='synthetic-observer-token-0123456789'\npublisher='agent-run-observer'\nrecipients=['*']\nkinds={kinds:?}\nmodes=['message']\npolicies=['keep_all']\n\
             [grant.producer_v1]\nhost_observations=true\nnative_scopes={scopes}\n\
             [adapters]\nchannel='{channel}'\nhost_id='local'\n{harnesses}",
            database = state.path().join("bridge.db").display(),
            core = sockets.join("s.sock").display(),
            channel = sockets.join("c/c.sock").display(),
        );
        let config = match pull {
            Some(text) => {
                let file = sockets.join("pull.toml");
                secret(&file, text);
                format!("{config}[pull]\nconfig='{}'\n", file.display())
            }
            None => config,
        };
        secret(&state.path().join("daemon.toml"), &config);
        let child = spawn(&binaries, state.path());
        let daemon = Self {
            child,
            state,
            sockets,
            _generated: generated,
            binaries,
        };
        daemon.ready();
        daemon
    }

    /// Waits until both sockets exist.
    fn ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self.core().exists() || !self.channel().exists() {
            assert!(Instant::now() < deadline, "no sockets: {}", self.log());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Stops the daemon process and removes its sockets. Its database,
    /// credentials and the owner sockets stay for [`Self::restart`].
    pub fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for socket in [self.core(), self.channel()] {
            let _ = fs::remove_file(socket);
        }
    }

    /// Starts the stopped daemon again on the same database and sockets.
    pub fn restart(&mut self) {
        self.child = spawn(&self.binaries, self.state.path());
        self.ready();
    }

    /// Producer socket.
    pub fn core(&self) -> PathBuf {
        self.sockets.join("s.sock")
    }

    /// Native registration socket.
    pub fn channel(&self) -> PathBuf {
        self.sockets.join("c/c.sock")
    }

    /// The `[delivery.bridge]` keys that reach this daemon.
    pub fn delivery_config(&self) -> String {
        format!(
            "[delivery.bridge]\nregistration_socket={channel:?}\ncore_socket={core:?}\ntoken_file={token:?}\nobservation_token_file={observer:?}\nhost_id='local'\nclaude_store='joint'\ncodex_store='joint'\nopencode_store='joint'\n",
            channel = self.channel(),
            core = self.core(),
            token = self.state.path().join("producer"),
            observer = self.state.path().join("observer"),
        )
    }

    /// What the daemon printed.
    pub fn log(&self) -> String {
        fs::read_to_string(self.state.path().join("daemon.log")).unwrap_or_default()
    }
}

impl Drop for Daemon {
    /// Stops the daemon and removes what it left in a caller's socket directory.
    fn drop(&mut self) {
        self.stop();
        let _ = fs::remove_dir_all(self.sockets.join("c"));
        let _ = fs::remove_dir_all(self.sockets.join("o"));
        for name in ["s.sock", "s.sock.lock", "pull.toml"] {
            let _ = fs::remove_file(self.sockets.join(name));
        }
    }
}
