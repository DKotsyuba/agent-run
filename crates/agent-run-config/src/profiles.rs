use crate::provider_config::ProviderConfig;
use crate::{
    config::{self, Config, Runtime},
    policy::Constraint,
};
use agent_run_domain::ProviderStartRequest;
use agent_run_domain::{
    Result,
    domain::{self, StartRequest},
    error::invalid,
};
use agent_run_platform::fs;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

/// Return whether a profile basename is a safe configured identifier.
fn valid_profile_name(value: &str) -> bool {
    !value.is_empty()
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}
/// One parsed profile: identity, grants, and catalog selections.
///
/// `mcp` keeps the profile's declaration order for every consumer; a server
/// named here may additionally carry an exact native tool allowlist in
/// `mcp_tools`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Profile {
    pub name: String,
    pub body: String,
    pub write: bool,
    pub network: bool,
    pub revision: String,
    pub canonical: bool,
    pub allow_external_read_roots: bool,
    pub read_roots: Vec<PathBuf>,
    pub skills: Vec<String>,
    pub mcp: Vec<String>,
    /// Per-server exact native tool allowlists declared by this role's
    /// front matter. A selected server absent from this map inherits its
    /// catalog declaration's full surface; the empty default is omitted on
    /// serialization so historical profile snapshots keep their bytes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp_tools: BTreeMap<String, Vec<String>>,
    pub required_constraints: BTreeSet<Constraint>,
    /// Canonical opt-in that lets a Claude Code worker launch native
    /// subagents (the `Agent` tool), each tracked as a subagent row. The
    /// `false` default is omitted so historical snapshots keep their bytes.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub subagents: bool,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Meta {
    revision: Option<String>,
    write: Option<bool>,
    network: Option<bool>,
    allow_external_read_roots: Option<bool>,
    skills: Option<Vec<String>>,
    /// Raw front-matter entries; each is a bare server name or an inline
    /// `{ name = "...", allowed_tools = [...] }` selection, validated by
    /// [`declared_server`].
    mcp: Option<Vec<toml::Value>>,
    required_constraints: Option<Vec<Constraint>>,
    /// Optional canonical opt-in for native Claude Code subagents.
    subagents: Option<bool>,
}

/// Extracts one front-matter MCP selection.
///
/// Accepts a bare catalog name string or an inline table of exactly `name`
/// plus an optional `allowed_tools` string list; any other shape or key is
/// rejected so a typo can never silently widen the declared tool cap. The
/// returned tools are `None` when the entry imposes no profile-side filter.
fn declared_server(entry: &toml::Value) -> Result<(String, Option<Vec<String>>)> {
    match entry {
        toml::Value::String(name) => Ok((name.clone(), None)),
        toml::Value::Table(table) => {
            if table.get("name").and_then(toml::Value::as_str).is_none()
                || table
                    .keys()
                    .any(|key| key != "name" && key != "allowed_tools")
            {
                return Err(invalid(
                    "profile mcp tables must contain name and optional allowed_tools",
                ));
            }
            let name = table["name"].as_str().unwrap_or_default().to_string();
            let tools = match table.get("allowed_tools") {
                None => None,
                Some(declared) => {
                    let items = declared.as_array().ok_or_else(|| {
                        invalid("profile mcp allowed_tools must be a list of strings")
                    })?;
                    let mut tools = Vec::with_capacity(items.len());
                    for item in items {
                        tools.push(
                            item.as_str()
                                .ok_or_else(|| {
                                    invalid("profile mcp allowed_tools must be a list of strings")
                                })?
                                .to_string(),
                        );
                    }
                    Some(tools)
                }
            };
            Ok((name, tools))
        }
        _ => Err(invalid(
            "profile mcp entries must be names or { name, allowed_tools } tables",
        )),
    }
}
pub fn normalize_roots(roots: &[PathBuf]) -> Vec<PathBuf> {
    let mut a = roots.to_vec();
    a.sort_by_key(|p| (p.components().count(), p.clone()));
    a.dedup();
    let mut b: Vec<PathBuf> = Vec::new();
    for p in a {
        if !b.iter().any(|q| p.starts_with(q)) {
            b.push(p);
        }
    }
    b
}

/// Resolve existing absolute directories and retain only the minimal antichain.
///
/// Symlink aliases are canonicalized before deduplication. Relative, missing,
/// non-directory, and otherwise unresolvable inputs are rejected so a profile
/// never grants a path whose ownership cannot be proven.
pub fn normalize_read_roots(roots: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut resolved = Vec::with_capacity(roots.len());
    for root in roots {
        if !root.is_absolute() {
            return Err(invalid("read root must be an absolute existing directory"));
        }
        let path = root
            .canonicalize()
            .map_err(|_| invalid("read root must be an absolute existing directory"))?;
        if !path.is_dir() {
            return Err(invalid("read root must be an absolute existing directory"));
        }
        resolved.push(path);
    }
    Ok(normalize_roots(&resolved))
}

/// Resolve one configured profile file without following an escaping link.
pub fn profile_path(directory: &std::path::Path, name: &str) -> Result<PathBuf> {
    if !valid_profile_name(name) {
        return Err(invalid(
            "profile must be a configured profile name, not a path",
        ));
    }
    if !directory.is_absolute() {
        return Err(invalid(
            "profiles.directory must be an absolute existing directory",
        ));
    }
    let root = directory
        .canonicalize()
        .map_err(|_| invalid("profiles.directory must be an absolute existing directory"))?;
    if !root.is_dir() {
        return Err(invalid(
            "profiles.directory must be an absolute existing directory",
        ));
    }
    let candidate = root.join(format!("{name}.md"));
    let resolved = candidate
        .canonicalize()
        .map_err(|_| invalid(format!("profile does not exist: {name}")))?;
    if !resolved.starts_with(&root) {
        return Err(agent_run_domain::Error::PathEscape(format!(
            "profile escapes configured directory: {name}"
        )));
    }
    if !resolved.is_file() {
        return Err(invalid(format!("profile is not a file: {name}")));
    }
    Ok(resolved)
}

impl Profile {
    /// Whether this frozen profile requires the restricted research runtime:
    /// hosted web, no command/user-MCP tools and broker-confined report writes.
    pub fn research_tools_only(&self) -> bool {
        self.required_constraints
            .contains(&Constraint::ResearchToolsOnly)
    }

    /// Rejects a restricted research role that grants native writes, disables
    /// web, widens read roots or exposes user MCP/delegation skill capabilities.
    /// Other profiles are unchanged; this performs no I/O or model invocation.
    pub fn validate_research(&self) -> Result<()> {
        if self.research_tools_only()
            && (self.write
                || !self.network
                || self.allow_external_read_roots
                || self.subagents
                || !self.read_roots.is_empty()
                || self
                    .mcp
                    .iter()
                    .any(|name| name != agent_run_domain::worker::SERVER_NAME)
                || self.skills.iter().any(|skill| skill != "role-research"))
        {
            return Err(invalid(
                "research requires hosted web, read-only native grants, no external roots, no subagents and no user MCP/delegation skills",
            ));
        }
        Ok(())
    }
}

/// Parses Markdown and strict TOML front matter without loading catalog assets.
/// Canonical roles own grants; legacy grants can only narrow the request.
/// MCP entries accept unique catalog names or named exact tool caps. Invalid
/// metadata, unsafe read roots and duplicate/invalid selections are rejected.
pub fn parse(text: &str, request: &StartRequest) -> Result<Profile> {
    let (meta, body) = if let Some(rest) = text.strip_prefix("+++\n") {
        let (front, body) = rest
            .split_once("\n+++\n")
            .ok_or_else(|| invalid("unterminated profile front matter"))?;
        let meta: Meta = toml::from_str(front).map_err(|_| invalid("invalid profile metadata"))?;
        (meta, body)
    } else {
        (
            Meta {
                revision: None,
                write: None,
                network: None,
                allow_external_read_roots: None,
                skills: None,
                mcp: None,
                required_constraints: None,
                subagents: None,
            },
            text,
        )
    };
    domain::nonblank("profile body", body)?;
    let canonical = meta.revision.is_some();
    if canonical
        && (meta.write.is_none()
            || meta.network.is_none()
            || meta.allow_external_read_roots.is_none()
            || meta.skills.is_none()
            || meta.mcp.is_none()
            || meta.required_constraints.is_none())
    {
        return Err(invalid("canonical role is incomplete"));
    }
    if !canonical
        && (meta.allow_external_read_roots.is_some()
            || meta.skills.is_some()
            || meta.mcp.is_some()
            || meta.required_constraints.is_some()
            || meta.subagents.is_some())
    {
        return Err(invalid("canonical profile fields require revision"));
    }
    let required_vec = meta.required_constraints.unwrap_or_default();
    let mut required_constraints: BTreeSet<_> = required_vec.iter().copied().collect();
    if required_vec.len() != required_constraints.len() {
        return Err(invalid("duplicate required constraints"));
    }
    // Explicit caller requirements can narrow but must never be silently discarded.
    required_constraints.extend(request.required_constraints.iter().copied());
    let allow_external_read_roots = meta.allow_external_read_roots.unwrap_or(true);
    if !request.read_roots.is_empty() && !allow_external_read_roots {
        return Err(invalid("role forbids external read roots"));
    }
    // Profile MCP selections accept bare names and inline
    // `{ name, allowed_tools }` tables; a duplicate name would make the
    // effective tool cap order-dependent, so duplicates are rejected.
    let mut mcp = Vec::new();
    let mut mcp_tools = BTreeMap::new();
    for entry in meta.mcp.unwrap_or_default() {
        let (server, tools) = declared_server(&entry)?;
        if !config::name(&server) {
            return Err(invalid("profile MCP must name a catalog server"));
        }
        if mcp.contains(&server) {
            return Err(invalid("duplicate MCP server in profile mcp"));
        }
        if let Some(tools) = tools {
            config::validate_allowed_tools("profile MCP allowed_tools", &tools)?;
            mcp_tools.insert(server.clone(), tools);
        }
        mcp.push(server);
    }
    let revision = meta.revision.unwrap_or_else(|| "legacy".into());
    domain::nonblank("profile revision", &revision)?;
    let profile = Profile {
        name: request.profile.clone(),
        body: body.trim().into(),
        write: meta.write.unwrap_or(false) && (canonical || request.write),
        network: meta.network.unwrap_or(false),
        revision,
        canonical,
        allow_external_read_roots,
        read_roots: normalize_read_roots(&request.read_roots)?,
        skills: meta.skills.unwrap_or_default(),
        mcp,
        mcp_tools,
        required_constraints,
        subagents: meta.subagents.unwrap_or(false),
    };
    profile.validate_research()?;
    Ok(profile)
}
/// Loads one historical schema-1 profile inside its configured directory and
/// validates catalog references. Profile-side MCP tool caps are schema-2-only
/// and fail here rather than being silently ignored by the legacy launch path.
pub fn load(cfg: &Config, rt: &Runtime, request: &StartRequest) -> Result<Profile> {
    if !config::name(&request.profile) || request.profile.contains('.') {
        return Err(invalid("profile must be a configured name, not a path"));
    }
    let raw = fs::Dir::open(cfg.profiles_dir())?.read(
        profile_path(cfg.profiles_dir(), &request.profile)?
            .strip_prefix(cfg.profiles_dir())
            .map_err(|_| invalid("profile escapes configured directory"))?,
        1024 * 1024,
    )?;
    let mut p = parse(
        std::str::from_utf8(&raw).map_err(|_| invalid("profile must be UTF-8"))?,
        request,
    )?;
    if !p.mcp_tools.is_empty() {
        return Err(invalid(
            "profile MCP tool controls require config schema_version 2",
        ));
    }
    if p.canonical && (!rt.skills.is_empty() || !rt.mcp.is_empty()) {
        return Err(invalid(
            "canonical role cannot mix runtime skills or MCP declarations",
        ));
    }
    if !p.canonical {
        p.skills = rt.skills.clone();
        p.mcp = rt.mcp.clone();
    }
    for list in [&p.skills, &p.mcp] {
        let set: BTreeSet<_> = list.iter().collect();
        if set.len() != list.len() || list.iter().any(|v| !config::name(v)) {
            return Err(invalid("profile skills/MCP must be unique catalog names"));
        }
    }
    if p.mcp.iter().any(|n| !cfg.mcp.contains_key(n)) {
        return Err(invalid("profile refers to unknown MCP server"));
    }
    Ok(p)
}

/// Loads one canonical v2 role through the existing safe profile path and
/// parser, retaining caller constraints while rejecting legacy role defaults.
pub fn load_provider(cfg: &ProviderConfig, request: &ProviderStartRequest) -> Result<Profile> {
    if !config::name(&request.profile) || request.profile.contains('.') {
        return Err(invalid("profile must be a configured name, not a path"));
    }
    let root = cfg.profiles_dir();
    let path = profile_path(root, &request.profile)?;
    let relative = path
        .strip_prefix(root)
        .map_err(|_| invalid("profile escapes configured directory"))?;
    let raw = fs::Dir::open(root)?.read(relative, 1024 * 1024)?;
    let profile = parse(
        std::str::from_utf8(&raw).map_err(|_| invalid("profile must be UTF-8"))?,
        &request.storage_projection(),
    )?;
    if !profile.canonical
        || profile
            .skills
            .iter()
            .chain(&profile.mcp)
            .any(|name| !config::name(name))
        || profile.mcp.iter().any(|name| !cfg.mcp.contains_key(name))
    {
        return Err(invalid("provider start requires a valid canonical role"));
    }
    Ok(profile)
}
