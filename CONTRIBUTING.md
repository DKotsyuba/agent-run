# Contributing

agent-run is a Rust workspace built with the toolchain pinned in
`rust-toolchain.toml`. Keep changes focused, preserve typed errors and durable
evidence, and add the smallest regression test that proves changed behavior.

Fetch the reviewed lockfile's dependencies before offline checks:

```bash
cargo fetch --locked
```

For the local edit loop, check the affected package and run its relevant test:

```bash
cargo check --frozen -p agent-run-core --all-targets
cargo nextest run --frozen -p agent-run-core -E 'test(/^delivery::/)'
```

Choose selectors for the actual changed package and behavior. This focused loop
does not replace the full integration gate. Run the primary gate at a coherent
handoff boundary:

```bash
cargo xtask check
```

That command refuses text delivery that bypasses Agent Bridge, checks formatting, lints with all targets and features, and runs
the full workspace test suite offline. Before a release-affecting change also run:

```bash
cargo xtask archive --verify
cargo build --locked --release --package agent-run --bin agent-run
node --test scripts/check-desktop-transport.cjs
```

Transport changes need a live API/MCP smoke. Adapter or supervisor changes need
recorded fixture or real-engine evidence. Use temporary homes and endpoints;
never point tests at a production database, socket, inbox, or credential store.

Release workflows build macOS Apple-silicon and Linux x86-64 artifacts on
their native runners. Both platform checks must pass before publication.

A pull request must state the problem, exact verification commands and results,
and any platform or live-resource check that was not run. Follow the invariants
in [AGENTS.md](AGENTS.md).

CI keeps dependency caches separate for the source-check and explicit native
package workloads. Trusted main jobs warm them; PRs and release jobs restore
them without changing package inputs or skipping checks. The release source
gate and exact payload build run independently, and publication requires both.
A cache hit alone does not prove a faster build: compare restore status, actual
compiler work, source identity and job timings before claiming savings.
