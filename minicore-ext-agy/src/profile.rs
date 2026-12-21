//! Antigravity (`agy`) profile resolution, environment isolation, and minimal
//! `minicore-bridge` plugin preparation.

use minicore_host_core::{ToolEnvironmentExclusions, config::parse_dollar_value};
use minicore_host_protocol::{ExternalAgentConfig, Fault, FaultKind, ValidationError};
use serde::{Deserialize, Serialize};
fn invalid(message: impl Into<String>) -> ValidationError {
    ValidationError(message.into())
}
fn nonblank(value: &str, name: &str) -> Result<(), ValidationError> {
    if value.trim().is_empty() || value.contains('\0') {
        Err(invalid(format!(
            "{name} must be nonblank and contain no NUL"
        )))
    } else {
        Ok(())
    }
}
/// Policy governing whether an external agent may invoke its own built-in tools.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinToolsPolicy {
    /// Disable/block external agent built-in tools so MiniCore MCP tools are used exclusively.
    #[default]
    Deny,
    /// Allow external agent built-in tools alongside MiniCore MCP tools.
    Allow,
}
impl BuiltinToolsPolicy {
    pub const fn is_default(&self) -> bool {
        matches!(self, Self::Deny)
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Configuration for a non-native external agent (e.g., `source: "agy"`).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgyConfig {
    /// Optional isolated profile root directory (e.g., `"~/.local/share/agy-profiles/account2"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_dir: Option<String>,
    /// Optional relative app-data directory under `--gemini-dir` (defaults to `"antigravity-cli"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_data_dir: Option<String>,
    /// Optional executable path or binary name (defaults to `"agy"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Extra CLI arguments appended to the external agent launch command.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    /// Additional variables. `$ENV_VAR` references resolve only against the launch allowlist.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Optional ACP authentication method ID (defaults to `"oauth-personal"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_method: Option<String>,
    /// Whether to include the external agent's default customizations (defaults to `false`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_default_customizations: bool,
    /// Whether to deny or allow external agent built-in tools (defaults to `deny`).
    #[serde(default, skip_serializing_if = "BuiltinToolsPolicy::is_default")]
    pub builtin_tools: BuiltinToolsPolicy,
    /// Optional explicit custom agent name overriding the generated minimal bridge agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Business prompt inactivity budget; defaults to the Host model timeout.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_idle_timeout_ms: Option<u64>,
}
impl AgyConfig {
    pub(super) fn uses_bridge_plugin(&self) -> bool {
        self.agent.is_none() && self.builtin_tools == BuiltinToolsPolicy::Deny
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(ms) = self.prompt_idle_timeout_ms
            && !(1..=86_400_000).contains(&ms)
        {
            return Err(invalid(
                "external_agent.prompt_idle_timeout_ms must be between 1 and 86400000",
            ));
        }
        if let Some(value) = &self.profile_dir {
            nonblank(value, "external agent profile_dir")?;
        }
        if let Some(value) = &self.app_data_dir {
            nonblank(value, "external agent app_data_dir")?;
            if value.contains(['/', '\\']) || value == "." || value == ".." {
                return Err(invalid(
                    "external agent app_data_dir must be a single relative directory name",
                ));
            }
        }
        if let Some(value) = &self.command {
            nonblank(value, "external agent command")?;
        }
        for arg in &self.args {
            if arg.contains('\0') {
                return Err(invalid("external agent args must not contain NUL"));
            }
            if matches!(
                arg.split('=').next(),
                Some("--gemini-dir" | "--app-data-dir" | "--profile-dir")
            ) {
                return Err(invalid(
                    "use profile_dir and app_data_dir instead of directory arguments",
                ));
            }
        }
        for (key, value) in &self.env {
            nonblank(key, "external agent env key")?;
            if key.contains('=') || value.contains('\0') || parse_dollar_value(value).is_err() {
                return Err(invalid(
                    "external agent env entry contains invalid characters",
                ));
            }
        }
        if let Some(value) = &self.auth_method {
            nonblank(value, "external agent auth_method")?;
        }
        if let Some(value) = &self.agent {
            nonblank(value, "external agent name")?;
        }
        Ok(())
    }
}

impl AgyConfig {
    pub(super) fn decode(raw: &ExternalAgentConfig) -> Result<Self, Fault> {
        let cfg: Self = Self::deserialize(
            serde::de::value::MapDeserializer::<_, serde_json::Error>::new(
                raw.entries().iter().map(|(k, v)| (k.as_str(), v)),
            ),
        )
        .map_err(|_| {
            Fault::new(
                FaultKind::AgentConfigInvalid,
                "invalid agy external_agent fields or types",
            )
        })?;
        cfg.validate()
            .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.to_string()))?;
        Ok(cfg)
    }
    pub fn canonical(&self) -> Result<ExternalAgentConfig, Fault> {
        // Serialize the typed struct directly: converting through Value sorts the outer keys.
        serde_json::to_vec(self)
            .and_then(|bytes| serde_json::from_slice(&bytes))
            .map_err(|_| {
                Fault::new(
                    FaultKind::AgentConfigInvalid,
                    "failed to encode agy configuration",
                )
            })
    }
}

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

/// Custom agent name installed inside `<gemini_dir>/config/plugins/minicore-bridge/`
/// to strip AGY built-in workspace tools when `builtin_tools == deny`.
pub const MINICORE_BRIDGE_AGENT: &str = "minicore-bridge";

const DEFAULT_AGY_COMMAND: &str = "agy";
const DEFAULT_APP_DATA_DIR: &str = "antigravity-cli";
const DEFAULT_AUTH_METHOD: &str = "oauth-personal";

mod environment;

/// Concrete process spawn specification derived from `ExternalAgentConfig`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgyLaunchSpec {
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub profile_name: String,
    pub gemini_dir: PathBuf,
    pub app_data_dir: String,
    pub auth_method: String,
    pub builtin_tools: BuiltinToolsPolicy,
    pub uses_bridge_plugin: bool,
}

/// Expands a leading `~` or `~/` using the current OS user home directory.
pub fn expand_tilde(raw: &str, user_home: &Path) -> PathBuf {
    if raw == "~" {
        return user_home.to_path_buf();
    }
    if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        return user_home.join(rest);
    }
    PathBuf::from(raw)
}

pub(super) fn recovery_scope(
    config: Option<&ExternalAgentConfig>,
    exclusions: &ToolEnvironmentExclusions,
) -> Result<String, Fault> {
    let cfg = config
        .map(AgyConfig::decode)
        .transpose()?
        .unwrap_or_default();
    let profile = AgyProfile::from_directory(cfg.profile_dir.as_deref(), || {
        environment::user_home(&exclusions.names())
    })?;
    let app_data = cfg.app_data_dir.as_deref().unwrap_or(DEFAULT_APP_DATA_DIR);
    // AGY may create the last directories on first use. Resolve existing links
    // before appending that missing suffix so first use and restart agree.
    let path = profile.gemini_dir.join(app_data);
    for parent in path.ancestors() {
        match parent.canonicalize() {
            Ok(mut real) => {
                let suffix = path.strip_prefix(parent).expect("ancestor");
                if !suffix.as_os_str().is_empty() {
                    real.push(suffix);
                }
                if let Ok(scope) = real.into_os_string().into_string() {
                    return Ok(scope);
                }
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => break,
        }
    }
    Err(Fault::new(
        FaultKind::SessionResourceMissing,
        "cannot resolve AGY recovery directory",
    ))
}

/// Resolves `ExternalAgentConfig` into a concrete `AgyLaunchSpec`.
pub fn resolve_agy_launch(
    external_agent: Option<&ExternalAgentConfig>,
    exclusions: &ToolEnvironmentExclusions,
) -> Result<AgyLaunchSpec, Fault> {
    let names = exclusions.names();
    let profile = AgyProfile::from_directory(AgyProfile::raw_dir(external_agent), || {
        environment::user_home(&names)
    })?;
    launch_for_profile(profile, external_agent, &names)
}

pub(super) async fn prepare_agy_launch(
    external_agent: Option<&ExternalAgentConfig>,
    exclusions: &ToolEnvironmentExclusions,
) -> Result<AgyLaunchSpec, Fault> {
    let external_agent = external_agent.cloned();
    let exclusions = exclusions.clone();
    tokio::task::spawn_blocking(move || {
        let launch = resolve_agy_launch(external_agent.as_ref(), &exclusions)?;
        if launch.uses_bridge_plugin {
            sync_minicore_bridge_plugin(&launch.gemini_dir)?;
        }
        Ok(launch)
    })
    .await
    .map_err(|error| {
        Fault::new(
            FaultKind::SessionInternalUnexpected,
            format!("bridge plugin task panicked: {error}"),
        )
    })?
}

pub(super) struct AgyProfile {
    pub name: String,
    root: Option<PathBuf>,
    gemini_dir: PathBuf,
}

impl AgyProfile {
    fn raw_dir(config: Option<&ExternalAgentConfig>) -> Option<&str> {
        config
            .and_then(|cfg| cfg.entries().iter().find(|(key, _)| key == "profile_dir"))
            .and_then(|(_, value)| value.as_str())
    }

    fn from_directory(
        raw: Option<&str>,
        user_home: impl FnOnce() -> Result<PathBuf, Fault>,
    ) -> Result<Self, Fault> {
        // Resolve before ACP changes to the session workspace.
        let path = match raw {
            None => user_home()?.join(".gemini"),
            Some(path) if path == "~" || path.starts_with("~/") || path.starts_with("~\\") => {
                expand_tilde(path, &user_home()?)
            }
            Some(path) => PathBuf::from(path),
        };
        let root = std::path::absolute(path).map_err(|e| {
            Fault::new(
                FaultKind::SessionResourceMissing,
                format!("cannot resolve AGY profile directory: {e}"),
            )
        })?;
        if raw.is_none() {
            return Ok(Self {
                name: "default".into(),
                root: None,
                gemini_dir: root,
            });
        }
        let name = root
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("custom")
            .to_owned();
        Ok(Self {
            name,
            gemini_dir: root.join("gemini"),
            root: Some(root),
        })
    }
}

fn apply_profile_env(env: &mut BTreeMap<String, String>, root: Option<&Path>, gemini_dir: &Path) {
    env.insert("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "true".into());

    if let Some(profile_root) = root {
        let home_dir = profile_root.join("home");
        let tmp_dir = profile_root.join("tmp");
        if home_dir.is_dir() {
            env.insert("HOME".into(), home_dir.display().to_string());
            env.insert("USERPROFILE".into(), home_dir.display().to_string());
        }
        if tmp_dir.is_dir() {
            env.insert("TMPDIR".into(), tmp_dir.display().to_string());
        }
        env.insert("GEMINI_HOME".into(), gemini_dir.display().to_string());
        env.insert("AGY_CLI_FORCE_FILE_TOKEN_STORAGE".into(), "1".into());
        env.insert("AGY_ACP_FORCE_FILE_STORAGE".into(), "1".into());
        // Prevent macOS/OS keyring collision across multiple isolated AGY profiles.
        env.insert("SSH_CONNECTION".into(), "127.0.0.1 0 127.0.0.1 0".into());
    }
}

/// Read-only launch inputs for `agy usage`. Never prepares ACP plugins or
/// inherits user-configured external agent variables.
pub struct AgyUsageProfile {
    pub gemini_dir: PathBuf,
    pub app_data_dir: String,
    pub env: BTreeMap<String, String>,
}

impl AgyUsageProfile {
    pub fn resolve(directory: Option<&str>, app_data: Option<&str>) -> Result<Self, &'static str> {
        let app_data = app_data.unwrap_or(DEFAULT_APP_DATA_DIR);
        if app_data.is_empty()
            || app_data == "."
            || app_data.contains("..")
            || app_data.contains(['/', '\\', ':'])
            || app_data.starts_with('-')
            || app_data
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err("invalid app data directory name");
        }
        if directory.is_some_and(|s| s.trim().is_empty() || s.chars().any(char::is_control)) {
            return Err("invalid profile directory");
        }
        let home = environment::user_home(&[]).map_err(|_| "home directory unavailable")?;
        if !home.is_absolute() {
            return Err("home directory must be absolute");
        }
        let profile = AgyProfile::from_directory(directory, || Ok(home))
            .map_err(|_| "invalid profile directory")?;
        if profile.root.as_ref().is_some_and(|root| !root.is_dir()) {
            return Err("profile root must be an existing directory");
        }
        let mut env = environment::base(&[]);
        // Script interpreters and AGY's own subprocesses must not look up
        // executables in the panel's working directory either.
        if let Some(path) = env.remove("PATH") {
            let dirs = std::env::split_paths(&path).filter(|p| p.is_absolute());
            let path = std::env::join_paths(dirs).map_err(|_| "invalid executable search path")?;
            if !path.is_empty() {
                env.insert(
                    "PATH".into(),
                    path.into_string()
                        .map_err(|_| "invalid executable search path")?,
                );
            }
        }
        apply_profile_env(&mut env, profile.root.as_deref(), &profile.gemini_dir);
        Ok(Self {
            gemini_dir: profile.gemini_dir,
            app_data_dir: app_data.to_owned(),
            env,
        })
    }
}

pub(super) fn launch_for_profile(
    profile: AgyProfile,
    external_agent: Option<&ExternalAgentConfig>,
    names: &[String],
) -> Result<AgyLaunchSpec, Fault> {
    let AgyProfile {
        name: profile_name,
        root,
        gemini_dir,
    } = profile;
    let cfg = external_agent
        .map(AgyConfig::decode)
        .transpose()?
        .unwrap_or_default();

    let command = cfg
        .command
        .clone()
        .unwrap_or_else(|| DEFAULT_AGY_COMMAND.to_owned());
    let app_data_dir = cfg
        .app_data_dir
        .clone()
        .unwrap_or_else(|| DEFAULT_APP_DATA_DIR.to_owned());
    let auth_method = cfg
        .auth_method
        .clone()
        .unwrap_or_else(|| DEFAULT_AUTH_METHOD.to_owned());

    let mut env = environment::acp(&cfg.env, names)?;
    apply_profile_env(&mut env, root.as_deref(), &gemini_dir);
    env.retain(|key, _| !environment::excluded(names, key));

    let uses_bridge_plugin = cfg.uses_bridge_plugin();
    let selected_agent = cfg
        .agent
        .clone()
        .or_else(|| uses_bridge_plugin.then(|| MINICORE_BRIDGE_AGENT.to_owned()));

    let mut args = vec![
        "acp".to_owned(),
        "--process-per-session".to_owned(),
        "--gemini-dir".to_owned(),
        gemini_dir.display().to_string(),
        "--app-data-dir".to_owned(),
        app_data_dir.clone(),
        "--disable-telemetry".to_owned(),
    ];
    if let Some(agent_name) = selected_agent {
        args.push("--agent".to_owned());
        args.push(agent_name);
    }
    if !cfg.include_default_customizations {
        args.push("--include-default-customizations=false".to_owned());
    }
    args.extend(cfg.args.iter().cloned());

    Ok(AgyLaunchSpec {
        command,
        args,
        env,
        profile_name,
        gemini_dir,
        app_data_dir,
        auth_method,
        builtin_tools: cfg.builtin_tools,
        uses_bridge_plugin,
    })
}

/// Installs (or refreshes if changed) the minimal `minicore-bridge` plugin under
/// `<gemini_dir>/config/plugins/minicore-bridge/`.
///
/// The agent sets `tools: []` so AGY strips its built-in file/shell/subagent
/// tools while keeping MCP server tool discovery and invocation intact.
pub fn sync_minicore_bridge_plugin(gemini_dir: &Path) -> Result<(), Fault> {
    let plugin_dir = gemini_dir
        .join("config")
        .join("plugins")
        .join(MINICORE_BRIDGE_AGENT);
    let agents_dir = plugin_dir.join("agents");
    fs::create_dir_all(&agents_dir).map_err(|err| {
        Fault::new(
            FaultKind::SessionResourceMissing,
            format!(
                "cannot create minicore-bridge plugin directory {}: {err}",
                agents_dir.display()
            ),
        )
    })?;

    let plugin_json = format!("{{\n  \"name\": \"{MINICORE_BRIDGE_AGENT}\"\n}}\n");
    write_if_changed(&plugin_dir.join("plugin.json"), &plugin_json)?;

    let agent_md = format!(
        "---\n\
name: {MINICORE_BRIDGE_AGENT}\n\
description: \"MiniCore external agent bridge: no built-in tools, MiniCore MCP tools only\"\n\
tools: []\n\
mainAgent: true\n\
subagent: false\n\
---\n\
Follow the appended MiniCore instructions. Use only the tools provided by the minicore MCP server, with the argument names in their schemas.\n"
    );
    write_if_changed(
        &agents_dir.join(format!("{MINICORE_BRIDGE_AGENT}.md")),
        &agent_md,
    )?;
    Ok(())
}

fn write_if_changed(path: &Path, expected: &str) -> Result<(), Fault> {
    if let Ok(existing) = fs::read_to_string(path)
        && existing == expected
    {
        return Ok(());
    }
    fs::write(path, expected).map_err(|err| {
        Fault::new(
            FaultKind::SessionResourceMissing,
            format!("cannot write {}: {err}", path.display()),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_launch_uses_standard_profile_and_bridge_agent() {
        let home = std::env::temp_dir().join("test-home");
        let profile = AgyProfile::from_directory(None, || Ok(home.clone())).unwrap();
        let spec = launch_for_profile(profile, None, &[]).unwrap();
        assert_eq!(spec.command, "agy");
        assert_eq!(spec.profile_name, "default");
        assert_eq!(spec.gemini_dir, home.join(".gemini"));
        assert_eq!(spec.app_data_dir, "antigravity-cli");
        assert!(spec.uses_bridge_plugin);
        assert!(spec.args.contains(&"--process-per-session".to_owned()));
        assert!(spec.args.contains(&"--agent".to_owned()));
        assert!(spec.args.contains(&MINICORE_BRIDGE_AGENT.to_owned()));
        assert!(
            spec.args
                .contains(&"--include-default-customizations=false".to_owned())
        );
    }

    #[test]
    fn isolated_profile_dir_sets_gemini_home_and_file_token_env() {
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("account2");
        fs::create_dir_all(profile.join("home")).unwrap();
        fs::create_dir_all(profile.join("tmp")).unwrap();
        let cfg = AgyConfig {
            profile_dir: Some(profile.display().to_string()),
            ..AgyConfig::default()
        }
        .canonical()
        .unwrap();
        let spec = resolve_agy_launch(Some(&cfg), &Default::default()).unwrap();
        assert_eq!(spec.profile_name, "account2");
        assert_eq!(spec.gemini_dir, profile.join("gemini"));
        assert_eq!(
            spec.env.get("HOME").map(String::as_str),
            Some(profile.join("home").to_str().unwrap())
        );
        assert_eq!(
            spec.env
                .get("AGY_CLI_FORCE_FILE_TOKEN_STORAGE")
                .map(String::as_str),
            Some("1")
        );
        assert!(spec.env.contains_key("SSH_CONNECTION"));
    }

    #[test]
    fn sync_bridge_plugin_writes_expected_files_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        sync_minicore_bridge_plugin(dir.path()).unwrap();
        let md = fs::read_to_string(
            dir.path()
                .join("config/plugins/minicore-bridge/agents/minicore-bridge.md"),
        )
        .unwrap();
        assert!(md.contains("tools: []"));
        assert!(md.contains("subagent: false"));
        // Second call is idempotent.
        sync_minicore_bridge_plugin(dir.path()).unwrap();
    }
}
