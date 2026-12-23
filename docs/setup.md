# Install and run Agent Run

## Release targets

The release workflow builds and verifies native archives for macOS Apple silicon
(`aarch64-apple-darwin`) and Linux x86-64 (`x86_64-unknown-linux-gnu`). Both
native checks must pass before publication. Existing releases may contain only
the macOS archive; Linux availability begins with a release built by the updated
workflow. The Linux binary is built on Ubuntu 22.04 and requires a compatible
glibc environment. Keychain and launchd integration remain macOS-only.

## Install

Install GitHub CLI with attestation support, then run `gh auth status`. If you
are signed out, run `gh auth login` first. The installer uses GitHub CLI for
release metadata and provenance even when downloading a public archive with curl.

Stop any running broker before updating. For a fresh install or an update:

```bash
curl -fsSL https://github.com/DKotsyuba/agent-run/releases/latest/download/install.sh | sh
```

Or use wget:

```bash
wget -qO- https://github.com/DKotsyuba/agent-run/releases/latest/download/install.sh | sh -s -- --downloader wget
```

**Availability:** the installer is included starting with 0.14.0.
Releases through 0.13.3 do not contain its script/helper.
An older macOS-only release cannot install on Linux; the bootstrap reports when
the selected release does not contain the Linux archive.

The current bootstrap requires trusted `gh`, `jq`, `tar`, `ps` and a SHA-256 utility.
`curl` and `wget` can download the entrypoint or payload, but GitHub CLI still
verifies the expected repository, workflow, annotated tag and full source commit
against the payload's attestation before the installation helper executes.
The installer does not install tools or sign in automatically.

The one-line command executes GitHub's current bootstrap over HTTPS. For a
reviewable entrypoint, download `install.sh` from an exact release tag and inspect
it before running it. This bootstrap requires the external family release
manifest; older releases retain their own version-bound installers and sealed
directory rollback support. It never silently falls back to checksum-only trust.

The installer verifies the download and release manifest, retains immutable
versions under `~/.agent-run/standalone/releases`, and places a launcher in
`~/.local/bin`. Add that directory to `PATH`. No Cargo, Python or sudo is needed.
Repeat the command to select the latest compatible version. Existing config,
accounts and database are preserved; updates include a state/config backup.

Stop the broker and other agent-run services before updating. Active agents,
incompatible configuration or a schema migration requirement block the update.
For an existing 0.13.x schema-2 home, first use the new candidate's
[paired configuration/database migration](provider-migration.md#existing-schema-2-homes).
Services are not stopped or restarted automatically. Afterward, restart your
configured services and run `agent-run doctor`.

To pin a version or choose directories, download `install.sh` and run:

```bash
sh install.sh --version X.Y.Z --home "$HOME/.agent-run" \
  --prefix "$HOME/.agent-run/standalone" --bin-dir "$HOME/.local/bin"
```

For a fresh install, follow [First run](#first-run). The installer does not install engines or sign in to providers.

Build from source with the pinned Rust toolchain (also usable before publication):

```bash
release_root="$(mktemp -d)"
version="$(awk -F '"' '/^version = / { print $2; exit }' Cargo.toml)"
cargo xtask release build-native --output "$release_root" --version "$version"
"$release_root/releases/$version/bin/agent-run-deploy" install \
  --release "$release_root/releases/$version" --version "$version" \
  --prefix "$HOME/.agent-run/standalone" --home "$HOME/.agent-run" --bin-dir "$HOME/.local/bin"
```

Use a new version for changed source: the installer never overwrites an
existing version with different bytes. The temporary build directory may be
removed after installation; the selected release is copied into the prefix.

The home defaults to `~/.agent-run`; override it with `AGENT_RUN_HOME` or
`--home`.

## First run

With the broker stopped, run `agent-run init`. A fresh home contains a private
SQLite database, an empty schema-2 catalog and empty profile and skill
directories. The command prints the home, config and state paths as JSON.
Start the local broker with `agent-run api serve` and use `agent-run agents`
in another terminal to list jobs. A fresh home returns an empty list.

Before starting a job, install and authenticate the native engine CLI and
configure its absolute binary and home paths, provider, allowed models,
account binding. Follow the [provider configuration example](provider-config-v2.md#provider-configuration-example)
and omit the optional Quota socket if you do not use Agent Quota. If Quota is
unavailable, Run treats capacity as unknown and the provider may still refuse
a launch.

A job also needs Agent Bridge, which alone delivers instructions to a running
worker: without `[delivery.bridge] worker_input = "bridge"` and the settings it
requires, `start` refuses with `bridge_required`. See
[Instructions through Bridge](architecture.md#instructions-through-bridge) and
check the result with `agent-run doctor`.

For the CLI walkthrough, save this role as `profiles/my-review.md` under the
Run home. See [canonical roles](runtime-contract.md#canonical-roles) for the
catalog contract.

```markdown
+++
revision = "1"
write = false
network = false
allow_external_read_roots = false
skills = []
mcp = []
required_constraints = []
+++
Review the assigned repository and report actionable findings.
```

Run `agent-run doctor` to check the setup. Use the same Run home in both
terminals.

## Run the broker as a service

For a long-lived macOS installation:

```bash
mkdir -p "$HOME/Library/LaunchAgents" "$HOME/.agent-run/logs"
plist="$HOME/Library/LaunchAgents/com.agent-run.api.plist"
agent-run --home "$HOME/.agent-run" api launchd --binary "$(command -v agent-run)" \
  | plutil -extract plist raw -o "$plist" -
launchctl bootstrap "gui/$(id -u)" "$plist"
```

Linux can run the same broker under systemd. An optional shared-service example
in [`scripts/systemd`](../scripts/systemd/) runs one broker and account-owned
launch workers under one unit; the host configures its users, groups and socket
permissions. See the [shared-service guide](linux-system-service-plan.md).
The [Linux access guide](linux-access-control.md) explains account, group,
socket, credential and shared-service setup for other installations.
