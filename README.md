# Agent Run

Hand off a repository review or coding task, close the requesting client, and
come back for the result. Agent Run keeps supervising the worker and records
its answer and completion evidence locally.

## What you can do

- Run repository tasks in the background with configured Codex or Claude Code
  CLIs, including configured GLM providers.
- Check progress and follow the live transcript.
- Steer an active worker or resume a supported native session.
- Retrieve a durable answer backed by completion and cleanup evidence.

## Quick start

Choose a release with a native archive for Apple-silicon macOS or x86-64 Linux.
The installer needs `curl`, GitHub CLI (`gh`), `jq`, `tar`, `ps` and a SHA-256
utility. Sign in once with `gh auth login`, even for public downloads. The
installer uses GitHub CLI to verify the release. See the [setup guide](docs/setup.md#install)
for version pinning and platform availability.

```bash
curl -fsSL https://github.com/DKotsyuba/agent-run/releases/latest/download/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
```

On a fresh installation, initialize the default home and start the broker.

```bash
agent-run init
agent-run api serve
```

`init` prints the paths to the home, configuration and SQLite database.
In a second terminal, run `agent-run agents`. An empty job list confirms that
the CLI reached the broker. To launch a worker, install and authenticate its
engine CLI, then [configure a provider, model, account and role](docs/setup.md#first-run)
and follow the [CLI walkthrough](docs/cli.md).

## How it fits

For a read-only repository review, an orchestrator can submit a task through
MCP, save the returned agent ID, and retrieve the answer when the worker
finishes. The resident broker continues supervising the review after the
orchestrator disconnects.

Agent Pool manages group coordination, Agent Hub provides a session view, and
Agent Quota collects provider capacity data that Run can read for admission.
Local integrations can also use the Unix-socket JSON-RPC API.

## Documentation

- [Installation and service setup](docs/setup.md) and [CLI walkthrough](docs/cli.md)
- [Socket API and MCP](docs/api.md) and [worker reporting](docs/worker-mcp.md)
- [Bridge pull hook and quiet binding](docs/api.md#bridge-pull-hook-and-quiet-binding)
- [Architecture and lifecycle](docs/architecture.md)
- [Documentation map](docs/index.md) and [contributor guide](AGENTS.md)
