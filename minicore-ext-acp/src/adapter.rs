use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    ExternalAgentConfig, ExternalAgentId, ExternalResumeCapability, Fault,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

/// Immutable Host snapshot. Revalidated over RPC immediately before peer launch or reuse.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct ToolEnvironmentExclusions(Vec<String>);
impl ToolEnvironmentExclusions {
    pub fn new(mut names: Vec<String>) -> Self {
        names.sort();
        names.dedup();
        Self(names)
    }
    pub fn names(&self) -> Vec<String> {
        self.0.clone()
    }
}

/// Complete environment for the child. Never log these values.
#[derive(PartialEq, Eq)]
pub struct AcpLaunchSpec {
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub profile_name: String,
    pub allow_builtin_tools: bool,
}

#[derive(Default)]
pub struct AcpPeerCapabilities {
    pub system_prompt_append: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AcpPermissionDecision {
    /// Only route to the Host MCP bridge; execution still needs Host authorization.
    HostTool,
    BuiltinTool,
    Deny,
    Cancel,
}

/// Display identity only. Never used to authorize execution.
pub struct NormalizedToolCall {
    pub tool_name: String,
    pub arguments: Value,
    pub is_minicore_mcp: bool,
}

/// Presence opts the entire adapter into strict recovery, including its static capabilities.
pub type AcpRecoveryScope =
    fn(Option<&ExternalAgentConfig>, &ToolEnvironmentExclusions) -> Result<String, Fault>;

/// Peer-specific behavior for a single ACP driver registration.
pub trait AcpAdapter: Send + Sync + 'static {
    fn id(&self) -> &ExternalAgentId;
    fn recovery_scope(&self) -> Option<AcpRecoveryScope> {
        None
    }
    fn prompt_idle_timeout(
        &self,
        _config: Option<&ExternalAgentConfig>,
    ) -> Result<Option<std::time::Duration>, Fault> {
        Ok(None)
    }
    fn resume_capability(&self) -> ExternalResumeCapability {
        ExternalResumeCapability::Durable
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault>;
    fn resolve_launch(
        &self,
        config: Option<&ExternalAgentConfig>,
        exclusions: &ToolEnvironmentExclusions,
    ) -> Result<AcpLaunchSpec, Fault>;
    fn prepare_launch<'a>(
        &'a self,
        config: Option<&'a ExternalAgentConfig>,
        exclusions: &'a ToolEnvironmentExclusions,
    ) -> BoxFuture<'a, Result<AcpLaunchSpec, Fault>> {
        Box::pin(async move { self.resolve_launch(config, exclusions) })
    }
    fn parse_peer_capabilities(&self, _agent_capabilities: &Value) -> AcpPeerCapabilities {
        AcpPeerCapabilities::default()
    }
    fn session_meta(&self, _system_prompt_append: &str) -> Option<Value> {
        None
    }
    fn mcp_tool_meta(&self) -> Option<Value> {
        None
    }
    /// Command name as advertised by the peer, without a leading slash.
    /// The driver advertises manual compaction only for `Some` with `Durable` resume.
    fn compact_command(&self) -> Option<&str> {
        None
    }
    fn classify_permission(
        &self,
        _request: &Value,
        _registered: &HashSet<String>,
    ) -> AcpPermissionDecision {
        AcpPermissionDecision::Deny
    }
    /// Surface explicit peer errors without ACP classification or recovery hints.
    fn preserve_rpc_errors(&self) -> bool {
        false
    }
    fn auth_required_message(&self) -> &'static str {
        "ACP authentication required"
    }
    fn auth_prompt_prefix(&self) -> Option<&'static str> {
        None
    }
    fn normalize_tool_call(&self, update: &Value) -> NormalizedToolCall {
        normalize_tool_call(update)
    }
}

/// A display hint alone cannot establish either a tool identity or permission.
pub fn is_mcp_title_hint(title: &str) -> bool {
    let title = title.trim();
    [
        "Run mcp_minicore_",
        "mcp_minicore_",
        "minicore:",
        "call_mcp_tool",
    ]
    .iter()
    .any(|prefix| title.starts_with(prefix))
        || title
            .split_at_checked("MCP Tool".len())
            .is_some_and(|(head, rest)| {
                head.eq_ignore_ascii_case("MCP Tool")
                    && (rest.is_empty() || rest.starts_with(char::is_whitespace))
            })
}

pub(crate) fn normalize_tool_call(update: &Value) -> NormalizedToolCall {
    let name = update["name"]
        .as_str()
        .or_else(|| update["title"].as_str())
        .unwrap_or_default();
    let arguments = match update.get("rawInput").or_else(|| update.get("args")) {
        Some(value @ Value::Object(_)) => value.clone(),
        None | Some(Value::Null) => json!({}),
        Some(other) => json!({"input": other}),
    };
    let mut name: String = name
        .chars()
        .take(64)
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if name.is_empty() {
        name.push_str("acp_tool");
    }
    NormalizedToolCall {
        tool_name: name,
        arguments,
        is_minicore_mcp: false,
    }
}
