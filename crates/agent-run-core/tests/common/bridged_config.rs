//! What a new run needs from Agent Bridge, added to a schema-2 test
//! configuration. Shared by the tests of both crates that admit runs.

use std::{os::unix::fs::PermissionsExt, path::Path};
use toml::{Table, Value};

/// `config` with the Bridge requirements of every harness it names, for tests
/// that admit runs and start no worker.
#[allow(dead_code)]
pub fn bridged(config: &str) -> String {
    add(config, Path::new("/nonexistent/bridge"))
}

/// Like [`bridged`], for tests that start workers: `directory` gets the private
/// channel and owner directory the supervisor binds against. Nothing answers on
/// the channel, so steers stay pending. It must be short enough for a socket.
#[allow(dead_code)]
pub fn bridged_at(config: &str, directory: &Path) -> String {
    let private = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let directory = directory.canonicalize().unwrap();
    let owner = directory.join("o");
    std::fs::create_dir_all(&owner).unwrap();
    private(&owner, 0o700);
    let channel = directory.join("c.sock");
    if !channel.exists() {
        drop(std::os::unix::net::UnixListener::bind(&channel).unwrap());
        private(&channel, 0o600);
    }
    add(config, &directory)
}

/// Where [`write_bridged`] puts the channel and owner sockets of `home`: below
/// it, or for a home too deep for a socket path, below a temporary directory of
/// this process.
#[allow(dead_code)]
pub fn bridge_directory(home: &Path) -> std::path::PathBuf {
    static SHORT: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
    let base = if home.as_os_str().len() < 55 {
        home
    } else {
        SHORT
            .get_or_init(|| tempfile::Builder::new().prefix("ab-").tempdir().unwrap())
            .path()
    };
    let directory = base.join("bridge");
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    directory
}

/// Writes `config` as the `config.toml` of `home` with [`bridged_at`].
#[allow(dead_code)]
pub fn write_bridged(home: &Path, config: &str) {
    let text = bridged_at(config, &bridge_directory(home));
    std::fs::write(home.join("config.toml"), text).unwrap();
}

/// The value at `path`, a chain of table keys.
fn at<'a>(document: &'a Table, path: &str) -> Option<&'a Value> {
    let mut keys = path.split('.');
    let first = document.get(keys.next()?)?;
    keys.try_fold(first, |value, key| value.get(key))
}

/// Writes `key = value` into the `[header]` table of `text` unless `document`
/// already has it. The rest of the text stays as the test wrote it, so tests
/// can still edit their own lines.
fn default(text: &mut String, document: &Table, header: &str, key: &str, value: impl Into<Value>) {
    if at(document, &format!("{header}.{key}")).is_some() {
        return;
    }
    let line = format!("{key} = {}\n", value.into());
    let heading = format!("[{header}]");
    let mut end = 0;
    for part in text.split_inclusive('\n') {
        end += part.len();
        if part.trim() == heading {
            if !part.ends_with('\n') {
                text.push('\n');
                end += 1;
            }
            text.insert_str(end, &line);
            return;
        }
    }
    text.push_str(&format!("\n{heading}\n{line}"));
}

/// Adds the requirements with the owner paths below `directory`.
fn add(config: &str, directory: &Path) -> String {
    let document: Table = config.parse().unwrap();
    let mut text = config.to_owned();
    let path = |name: &str| directory.join(name).to_str().unwrap().to_owned();
    default(&mut text, &document, "memory_brief", "enabled", false);
    for (key, value) in [
        ("registration_socket", path("registration.sock")),
        ("core_socket", path("core.sock")),
        ("token_file", path("token")),
        ("observation_token_file", path("observer")),
        ("host_id", "local".into()),
        ("claude_store", "claude-store".into()),
        ("codex_store", "codex-store".into()),
        ("worker_input", "bridge".into()),
    ] {
        default(&mut text, &document, "delivery.bridge", key, value);
    }
    let harnesses = document["harnesses"].as_table().unwrap();
    if harnesses.contains_key("opencode") {
        for (key, value) in [("package", "plugin"), ("hook_command", "bridge-hook")] {
            let header = "delivery.bridge.opencode_plugin";
            default(&mut text, &document, header, key, path(value));
        }
    }
    let mut environments = std::collections::BTreeSet::new();
    for (name, harness) in harnesses {
        let environment = harness
            .get("environment")
            .and_then(Value::as_str)
            .unwrap_or("bridge-owner");
        let header = format!("harnesses.{name}");
        default(&mut text, &document, &header, "environment", environment);
        environments.insert(environment);
        let hooked = harness
            .get("hooks")
            .is_some_and(|hooks| hooks.to_string().contains("bridge-hook"));
        if name != "opencode" && !hooked {
            let command = Value::from(vec![
                path("bridge-hook"),
                path("c.sock"),
                if name == "codex" { "codex" } else { "claude" }.into(),
            ]);
            text.push_str(&format!(
                "\n[[{header}.hooks]]\nevent = \"UserPromptSubmit\"\ncommand = {command}\n"
            ));
        }
    }
    for environment in environments {
        let header = format!("environments.{environment}.variables");
        for (key, value) in [
            ("BRIDGE_NATIVE_OWNER_CHANNEL", "c.sock"),
            ("BRIDGE_NATIVE_OWNER_DIRECTORY", "o"),
        ] {
            default(&mut text, &document, &header, key, path(value));
        }
    }
    text
}
