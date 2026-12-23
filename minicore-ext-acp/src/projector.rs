//! Projects ACP `session/update` notifications onto MiniCore's standard
//! `ExternalAgentTurnSink` observations and wave-segmented `HistoryItem` records.

use crate::host::ExternalAgentTurnSink;
use crate::{
    NormalizedToolCall,
    mcp::safe_tool_output,
    permissions::{PermissionEvent, PermissionOutcome},
    protocol::AcpPromptResult,
    usage::acp_usage_to_runtime,
};
use minicore_host_protocol::Fault;
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, LoopId, ToolCallId, ToolResultHistory,
    model::{
        AssistantPart, ModelFinishReason, ModelRef, ModelTiming, ReasoningContent,
        ReasoningPreference, ToolCall, Usage,
    },
    tools::{ToolName, ToolResultOutcome},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};

mod tools;

struct McpStub {
    tool_name: String,
}

struct TrackedTool {
    request_index: u32,
    tool_name: String,
    arguments: Value,
    disclose: bool,
    observation_id: String,
    emitted_output_len: usize,
    settled: bool,
}

struct Wave {
    request_index: u32,
    started: bool,
    text: String,
    reasoning: String,
    tool_ids: Vec<String>,
    assistant_committed: bool,
}

impl Wave {
    fn new(request_index: u32) -> Self {
        Self {
            request_index,
            started: false,
            text: String::new(),
            reasoning: String::new(),
            tool_ids: Vec::new(),
            assistant_committed: false,
        }
    }

    fn has_content(&self) -> bool {
        !self.text.is_empty() || !self.reasoning.is_empty() || !self.tool_ids.is_empty()
    }
}

/// Stateful wave-based projector for one ACP `session/prompt` Turn.
pub struct AcpTurnProjector<'a> {
    normalize: &'a (dyn Fn(&Value) -> NormalizedToolCall + Sync),
    loop_id: LoopId,
    model: ModelRef,
    reasoning: ReasoningPreference,
    started_at: Instant,
    first_token_ms: Option<u64>,
    had_tools_or_prior_waves: bool,
    wave: Wave,
    tools: HashMap<String, TrackedTool>,
    stubs: HashMap<String, McpStub>,
    permissions: HashMap<String, PermissionEvent>,
    sparse: HashSet<String>,
    deferred: HashMap<String, Value>,
    registered: Arc<HashSet<String>>,
    sink: Arc<dyn ExternalAgentTurnSink>,
}

impl<'a> AcpTurnProjector<'a> {
    pub fn new(
        normalize: &'a (dyn Fn(&Value) -> NormalizedToolCall + Sync),
        loop_id: LoopId,
        model: ModelRef,
        reasoning: ReasoningPreference,
        registered: Arc<HashSet<String>>,
        sink: Arc<dyn ExternalAgentTurnSink>,
    ) -> Self {
        Self {
            normalize,
            loop_id,
            model,
            reasoning,
            started_at: Instant::now(),
            first_token_ms: None,
            had_tools_or_prior_waves: false,
            wave: Wave::new(0),
            tools: HashMap::new(),
            registered,
            stubs: HashMap::new(),
            permissions: HashMap::new(),
            sparse: HashSet::new(),
            deferred: HashMap::new(),
            sink,
        }
    }

    /// Whether any projected tool call in this Turn is still unsettled.
    pub fn has_unsettled_tools(&self) -> bool {
        !self.sparse.is_empty() || self.tools.values().any(|t| !t.settled)
    }

    /// Marks this Turn as having received a mid-Turn steer prompt so `finish()`
    /// omits synthetic multi-prompt `ModelTiming` even when steering arrived
    /// before the first streamed chunk of wave 0.
    pub fn mark_steered(&mut self) {
        self.had_tools_or_prior_waves = true;
    }

    /// Commits any open, non-empty assistant wave ahead of binding a mid-Turn
    /// steer input so pre-steer text/reasoning stays strictly ahead of the steer
    /// record and is never merged with post-steer tool calls.
    pub async fn flush_open_wave_for_steer(&mut self) -> Result<(), Fault> {
        self.flush_open_wave(ModelFinishReason::Stop).await
    }

    async fn flush_open_wave(&mut self, finish_reason: ModelFinishReason) -> Result<(), Fault> {
        self.had_tools_or_prior_waves = true;
        if self.wave.assistant_committed || !self.wave.has_content() || self.has_unsettled_tools() {
            return Ok(());
        }
        self.commit_wave_assistant(finish_reason, Usage::default(), None)
            .await
    }

    fn ensure_open_wave(&mut self) {
        if self.wave.assistant_committed {
            self.wave = Wave::new(self.wave.request_index.saturating_add(1));
        }
        if !self.wave.started {
            self.wave.started = true;
            self.wave.request_index = self.sink.begin_model_step();
        }
    }

    /// Processes a single ACP `session/update` payload.
    pub async fn handle_update(&mut self, update: &Value) -> Result<(), Fault> {
        self.handle_live_update(update, false).await
    }

    pub async fn handle_live_update(
        &mut self,
        update: &Value,
        tool_advanced: bool,
    ) -> Result<(), Fault> {
        let kind = update
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or("");
        match kind {
            "agent_thought_chunk" => {
                if let Some(delta) = extract_chunk_text(update)
                    && !delta.is_empty()
                {
                    self.flush_permissions().await?;
                    self.record_first_token();
                    self.ensure_open_wave();
                    self.wave.reasoning.push_str(delta);
                    self.sink.emit_model_delta(
                        u64::from(self.wave.request_index),
                        "reasoning",
                        delta,
                    );
                }
            }
            "agent_message_chunk" => {
                if let Some(delta) = extract_chunk_text(update)
                    && !delta.is_empty()
                {
                    self.flush_permissions().await?;
                    self.record_first_token();
                    self.ensure_open_wave();
                    self.wave.text.push_str(delta);
                    self.sink
                        .emit_model_delta(u64::from(self.wave.request_index), "text", delta);
                }
            }
            "tool_call" | "tool_call_update" => {
                self.project_tool_update(update, tool_advanced).await?;
            }
            "usage_update" => {
                if let Some(used) = update.get("used").and_then(Value::as_u64) {
                    let size = update
                        .get("size")
                        .and_then(Value::as_u64)
                        .filter(|&s| s > 0);
                    self.sink.report_context_usage(used, size);
                }
            }
            "compaction_update"
                if update.get("status").and_then(Value::as_str) == Some("completed")
                    && update
                        .get("compactionId")
                        .and_then(Value::as_str)
                        .is_some_and(|id| !id.trim().is_empty()) =>
            {
                self.sink.report_external_compaction();
            }
            "session_info_update" => {
                if let Some(title) = update
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    self.sink.report_external_title(title.to_owned());
                }
            }
            _ => {}
        }
        self.sink.flush().await
    }

    /// Seals any dangling tool calls and commits the final `Assistant` record
    /// carrying the Turn's ACP `usage` and wall-clock `ModelTiming`.
    pub async fn finish(
        &mut self,
        result: Option<&AcpPromptResult>,
        finish_reason: ModelFinishReason,
        cancelled: bool,
    ) -> Result<(), Fault> {
        self.flush_permissions().await?;
        for id in std::mem::take(&mut self.sparse) {
            self.start_observation(&id, "acp_tool".into(), json!({}), false);
        }
        self.permissions.clear();
        // Single-wave ACP turns report authentic single-response decode timing.
        // Multi-tool or steered ACP turns include tool execution / subagent wait
        // wall-clock across many internal waves while reporting aggregate usage,
        // so omitting `ModelTiming` avoids fabricating misleading tok/s rates.
        let timing = (!self.had_tools_or_prior_waves).then(|| ModelTiming {
            first_token_ms: self.first_token_ms,
            duration_ms: u64::try_from(self.started_at.elapsed().as_millis()).ok(),
        });
        let usage = result
            .and_then(|r| r.usage.as_ref())
            .map(acp_usage_to_runtime)
            .unwrap_or_default();
        // Close any still-unsettled tool calls cleanly so history stays valid.
        let unsettled: Vec<String> = self
            .tools
            .iter()
            .filter(|(_, tool)| !tool.settled)
            .map(|(id, _)| id.clone())
            .collect();
        if !unsettled.is_empty() {
            let (synth_status, synth_message) = if cancelled {
                ("cancelled", "Tool call was cancelled before completion")
            } else {
                (
                    "failed",
                    "Tool call did not settle before the ACP turn ended",
                )
            };
            let synth_update = json!({ "rawOutput": synth_message });
            for call_id in unsettled {
                self.settle_tool(&call_id, synth_status, &synth_update)
                    .await?;
            }
        }

        let terminal =
            result.is_some_and(|r| r.usage.is_some() || finish_reason != ModelFinishReason::Stop);
        if terminal || (!self.wave.assistant_committed && self.wave.has_content()) {
            self.ensure_open_wave();
            self.commit_wave_assistant(finish_reason, usage, timing)
                .await?;
        }
        Ok(())
    }

    async fn commit_wave_assistant(
        &mut self,
        finish_reason: ModelFinishReason,
        usage: Usage,
        timing: Option<ModelTiming>,
    ) -> Result<(), Fault> {
        self.wave.assistant_committed = true;
        let mut content = Vec::new();
        if !self.wave.reasoning.is_empty()
            && let Ok(reasoning) = ReasoningContent::new(
                Some(std::mem::take(&mut self.wave.reasoning)),
                None,
                None,
                None,
            )
        {
            content.push(AssistantPart::Reasoning(reasoning));
        }
        if !self.wave.text.is_empty() {
            content.push(AssistantPart::Text(Arc::from(std::mem::take(
                &mut self.wave.text,
            ))));
        }
        let mut emitted_calls: u32 = 0;
        for id in &self.wave.tool_ids {
            if let Some(tracked) = self.tools.get_mut(id)
                && let (Ok(call_id), Ok(tool_name)) = (
                    tracked.observation_id.parse::<ToolCallId>(),
                    tracked.tool_name.parse::<ToolName>(),
                )
                && let Ok(call) = ToolCall::new(
                    call_id,
                    tool_name,
                    if tracked.disclose {
                        tracked.arguments.take()
                    } else {
                        json!({})
                    },
                    emitted_calls,
                )
            {
                emitted_calls = emitted_calls.saturating_add(1);
                content.push(AssistantPart::ToolCall(call));
            }
        }
        // `ModelResponse` validation requires at least one content part when
        // `provider_replay` is `None`. When ACP completes a turn with usage but
        // no trailing visible tokens (e.g., immediately after a tool wave), an
        // empty text part preserves valid history and durable token metrics.
        if content.is_empty() {
            content.push(AssistantPart::Text(Arc::from("")));
        }

        let item = HistoryItem::Assistant(AssistantHistory {
            loop_id: self.loop_id,
            request_index: self.wave.request_index,
            model: self.model.clone(),
            reasoning: self.reasoning,
            content,
            provider_replay: None,
            finish_reason,
            usage,
            timing,
        });
        self.sink.commit_history_items(vec![item]).await
    }

    fn record_first_token(&mut self) {
        if self.first_token_ms.is_none() {
            self.first_token_ms = u64::try_from(self.started_at.elapsed().as_millis()).ok();
        }
    }
}

pub(crate) fn extract_chunk_text(update: &Value) -> Option<&str> {
    update
        .pointer("/content/text")
        .and_then(Value::as_str)
        .or_else(|| update.get("text").and_then(Value::as_str))
}

#[cfg(test)]
#[path = "projector_tests.rs"]
pub(crate) mod tests;
