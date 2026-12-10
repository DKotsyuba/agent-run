# plugins

Schema 2 declares plugins on the native harness with absolute paths:

```toml
[harnesses.claude-code]
plugins = ["/abs/path/to/tokenpipe-compressor", "/abs/path/to/agent-lsp-plugin"]
```

## Harness load mechanics

- **claude-code** loads declared plugins via `--plugin-dir`, including their
  native hooks, tools and skills. This applies to native Claude and custom
  providers such as GLM using the same harness.
- **codex** copies declared plugins into the generated home and seeds their
  hook trust digests, as it does for configured hooks. New Codex homes without
  declared plugins disable native plugins and account apps. Agent Run checks
  both settings with Codex before starting or resuming a thread in those homes.
  Configured MCP servers and role skills remain available.
- **opencode** copies each declared plugin into the generated home as
  `opencode-plugins/<directory name>` and lists that copy in the generated
  `opencode.json` `plugins` array, after the Agent Bridge lifecycle plugin when
  one is projected. A plugin is a package directory: it must contain a regular
  `package.json` with a `name`, directory names must be unique, and links
  inside the plugin are refused. `plugin_snapshot_assets` can limit the copy
  (it must keep `package.json`). Hooks and native settings stay refused for
  OpenCode.

OpenCode plugins often need options. `plugin_options` maps a plugin directory
name to a TOML table that becomes the entry's `options` object; a plugin
without options is listed as its plain path:

```toml
[harnesses.opencode]
plugins = ["/abs/path/to/agent-lsp/plugins/opencode"]
plugin_options.opencode = { socket = "/home/agent/.agent-lsp/run/agent-lsp.sock" }
```

renders `{"package": "<home>/opencode-plugins/opencode", "options": {"socket": ...}}`.
Options are refused on other harnesses, for undeclared directory names and for
TOML datetimes. OpenCode workers run with `HOME` set to the generated home, so a
plugin that derives a default path from `$HOME` needs an explicit option.
Snapshots record a digest of each options table, not its values.

Claude Code loads a plugin as a whole. Every exported skill must be present
in the canonical skill catalog and declared by the selected role's
`skills = [...]`; an undeclared export is refused before launch. Canonical
roles therefore support skill-bearing plugins without a runtime-level skill
list. In historical schema-1 compatibility profiles, plugin paths and the
exported-skill allowlist remain runtime declarations.

## Operator checklist for a new plugin

1. Add its absolute path to `harnesses.<id>.plugins` in `config.toml`; for
   OpenCode add any `plugin_options.<directory name>` it needs.
2. For Claude Code, make every exported skill available in the canonical
   catalog and list it in each role that will use that harness's plugins.
3. Start a new run. Existing sessions retain their immutable generated home;
   resume only when its stored snapshot still verifies.
