//! Turn-local boundary between the ACP projector and the Host process.
use crate::ToolEnvironmentExclusions;
use futures_util::future::BoxFuture;
use minicore_host_protocol::{
    ApprovalMode, ApprovalRisk, ExternalAgentConfig, ExternalAgentId, ExternalResumeCapability,
    ExternalSessionRef, Fault, ReasoningPreference, RemoteDeliveryState, SessionId,
};
use minicore_host_runtime::{
    HistoryItem, LoopId,
    tools::{ToolOutput, ToolResultOutcome, ToolSpec},
};
use serde_json::Value;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

pub(crate) struct ToolReply {
    pub outcome: ToolResultOutcome,
    pub output: ToolOutput,
}

pub(crate) trait ExternalAgentTurnSink: Send + Sync + 'static {
    fn begin_model_step(&self) -> u32;
    fn execute_host_tool<'a>(
        &'a self,
        name: &'a str,
        arguments: Value,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ToolReply, Fault>>;
    fn try_complete_turn(&self) -> BoxFuture<'_, Result<Option<String>, Fault>>;
    fn emit_model_delta(&self, index: u64, channel: &str, delta: &str);
    fn start_tool_call(&self, index: u64, call_id: &str, name: &str, arguments: Value);
    fn emit_tool_output(&self, call_id: &str, channel: &str, text: &str);
    fn commit_history_items<'a>(
        &'a self,
        items: Vec<HistoryItem>,
    ) -> BoxFuture<'a, Result<(), Fault>>;
    fn request_approval<'a>(
        &'a self,
        name: &'a str,
        prompt: String,
        risk: ApprovalRisk,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<bool, Fault>>;
    fn register_provisional_remote(&self, reference: ExternalSessionRef);
    fn begin_remote_creation(&self) -> BoxFuture<'_, Result<(), Fault>>;
    fn abort_remote_creation(&self) -> BoxFuture<'_, Result<(), Fault>>;
    fn persist_recovery(&self, reference: ExternalSessionRef) -> BoxFuture<'_, Result<(), Fault>>;
    fn mark_business_input_dispatched(&self);
    fn claim_steering(&self) -> BoxFuture<'_, Result<Option<String>, Fault>> {
        Box::pin(async { Ok(None) })
    }
    fn report_context_usage(&self, _used: u64, _window: Option<u64>) {}
    fn report_tool_progress(&self, _call_id: &str) {}
    fn report_prompt_reply(&self, _awaiting_older: bool) {}
    fn report_external_title(&self, _title: String) {}
    fn report_external_compaction(&self) {}
    fn record_unconfirmed_cleanup(&self, _fault: Fault) {}
    fn flush(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async { Ok(()) })
    }
    fn exclusions(&self) -> BoxFuture<'_, Result<ToolEnvironmentExclusions, Fault>>;
}

#[derive(Clone)]
pub(crate) struct ExternalSessionKey {
    pub driver_id: ExternalAgentId,
    pub session_id: SessionId,
    pub remote_generation: u64,
}
pub(crate) struct ExternalDriverResolveRequest {
    pub key: ExternalSessionKey,
    pub environment_exclusions: ToolEnvironmentExclusions,
    pub recovery_scope: Option<String>,
    pub provider_model: String,
    pub reasoning: ReasoningPreference,
    pub approval: ApprovalMode,
    pub external_agent: Option<ExternalAgentConfig>,
    pub workspace_cwd: PathBuf,
    pub system_prompt_append: String,
    pub team_snapshot_provider: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
    pub tool_specs: Vec<ToolSpec>,
    pub model_timeout: Duration,
}
pub(crate) struct ExternalAgentTurnRequest {
    pub session_id: SessionId,
    pub remote_generation: u64,
    pub loop_id: LoopId,
    pub prompt_text: String,
    pub resume: Option<ExternalSessionRef>,
    pub cancellation: CancellationToken,
    pub steer_rx: mpsc::Receiver<()>,
    pub approval_active: watch::Receiver<bool>,
    pub sink: Arc<dyn ExternalAgentTurnSink>,
}
#[derive(Debug, PartialEq)]
pub(crate) enum RemoteContinuityEvidence {
    None,
    Confirmed {
        reference: ExternalSessionRef,
        capability: ExternalResumeCapability,
    },
}
pub(crate) struct ExternalTurnSettlement {
    pub result: Result<(), Fault>,
    pub delivery: RemoteDeliveryState,
    pub continuity: RemoteContinuityEvidence,
}
pub(crate) struct ExternalAgentCompactionRequest {
    pub session_id: SessionId,
    pub remote_generation: u64,
    pub remote_session_id: String,
    pub external_agent: Option<ExternalAgentConfig>,
    pub reasoning: ReasoningPreference,
    pub model_timeout: Duration,
    pub recovery_scope: Option<String>,
    pub environment_exclusions: ToolEnvironmentExclusions,
    pub cancellation: CancellationToken,
    pub sink: Arc<dyn ExternalAgentTurnSink>,
}
