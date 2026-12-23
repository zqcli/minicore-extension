use crate::{
    AgyConfig, AgyLaunchSpec, BuiltinToolsPolicy, permissions, profile::prepare_agy_launch,
    resolve_agy_launch,
};
use futures_util::future::BoxFuture;
use minicore_ext_acp::{
    AcpAdapter, AcpLaunchSpec, AcpPeerCapabilities, AcpPermissionDecision, AcpRecoveryScope,
    NormalizedToolCall, ToolEnvironmentExclusions,
};
use minicore_host_protocol::{
    ExternalAgentConfig, ExternalAgentId, ExternalResumeCapability, Fault,
};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::LazyLock};

static ID: LazyLock<ExternalAgentId> =
    LazyLock::new(|| "agy".parse().expect("valid agy driver id"));

pub struct AgyAdapter;
impl AcpAdapter for AgyAdapter {
    fn id(&self) -> &ExternalAgentId {
        &ID
    }
    fn resume_capability(&self) -> ExternalResumeCapability {
        ExternalResumeCapability::Durable
    }
    fn recovery_scope(&self) -> Option<AcpRecoveryScope> {
        Some(crate::profile::recovery_scope)
    }
    fn prompt_idle_timeout(
        &self,
        config: Option<&ExternalAgentConfig>,
    ) -> Result<Option<std::time::Duration>, Fault> {
        Ok(config
            .map(AgyConfig::decode)
            .transpose()?
            .and_then(|cfg| cfg.prompt_idle_timeout_ms)
            .map(std::time::Duration::from_millis))
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        raw.map(|raw| AgyConfig::decode(raw)?.canonical())
            .transpose()
    }

    fn resolve_launch(
        &self,
        config: Option<&ExternalAgentConfig>,
        exclusions: &ToolEnvironmentExclusions,
    ) -> Result<AcpLaunchSpec, Fault> {
        resolve_agy_launch(config, exclusions).map(Into::into)
    }
    fn prepare_launch<'a>(
        &'a self,
        config: Option<&'a ExternalAgentConfig>,
        exclusions: &'a ToolEnvironmentExclusions,
    ) -> BoxFuture<'a, Result<AcpLaunchSpec, Fault>> {
        Box::pin(async move { prepare_agy_launch(config, exclusions).await.map(Into::into) })
    }
    fn parse_peer_capabilities(&self, caps: &Value) -> AcpPeerCapabilities {
        AcpPeerCapabilities {
            system_prompt_append: caps
                .pointer("/_meta/antigravity/systemPrompt/append")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }
    }
    fn session_meta(&self, append: &str) -> Option<Value> {
        Some(json!({"antigravity":{"systemPrompt":{"append":append}}}))
    }
    fn mcp_tool_meta(&self) -> Option<Value> {
        Some(json!({"antigravity/alwaysLoad":true}))
    }
    fn compact_command(&self) -> Option<&str> {
        Some("compact")
    }
    fn classify_permission(
        &self,
        request: &Value,
        registered: &HashSet<String>,
    ) -> AcpPermissionDecision {
        permissions::classify_permission(request, registered)
    }
    fn normalize_tool_call(&self, update: &Value) -> NormalizedToolCall {
        permissions::normalize_for_display(update)
    }
    fn preserve_rpc_errors(&self) -> bool {
        true
    }
}

impl From<AgyLaunchSpec> for AcpLaunchSpec {
    fn from(spec: AgyLaunchSpec) -> Self {
        Self {
            command: spec.command,
            args: spec.args,
            env: spec.env,
            profile_name: spec.profile_name,
            allow_builtin_tools: spec.builtin_tools == BuiltinToolsPolicy::Allow,
        }
    }
}
