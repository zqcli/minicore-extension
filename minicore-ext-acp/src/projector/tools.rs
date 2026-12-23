//! ACP observations are keyed only by the peer's call ID. A Host MCP execution
//! has its own identity and is never inferred from a peer status or payload.
use super::*;

fn has_tool_identity(update: &Value, normalized: &NormalizedToolCall) -> bool {
    let name = update["name"].as_str().unwrap_or_default().trim();
    let title = update["title"].as_str().unwrap_or_default().trim();
    if name == "call_mcp_tool" || (name.is_empty() && crate::is_mcp_title_hint(title)) {
        // A wrapper or a display-only MCP title can precede the actual target.
        return ["rawInput", "args"].iter().any(|key| {
            let input = &update[*key];
            let present = |key: &str| input[key].as_str().is_some_and(|s| !s.trim().is_empty());
            ["ServerName", "serverName", "server_name"]
                .into_iter()
                .any(present)
                && ["ToolName", "toolName", "tool_name"]
                    .into_iter()
                    .any(present)
        });
    }
    normalized.is_minicore_mcp || !name.is_empty() || !title.is_empty()
}

impl AcpTurnProjector<'_> {
    /// Starts, output and finishes already advance the Host clock. Only signal
    /// a silent advance on an observation that remains open across this update.
    pub(super) async fn project_tool_update(
        &mut self,
        update: &Value,
        advanced: bool,
    ) -> Result<(), Fault> {
        let id = update["toolCallId"].as_str().unwrap_or_default();
        let before = self
            .tools
            .get(id)
            .filter(|t| advanced && !t.settled)
            .map(|t| t.emitted_output_len);
        self.handle_tool_update(update).await?;
        if let Some(bytes) = before
            && let Some(tool) = self.tools.get(id)
            && !tool.settled
            && tool.emitted_output_len == bytes
        {
            self.sink.report_tool_progress(&tool.observation_id);
        }
        Ok(())
    }

    pub(super) async fn handle_tool_update(&mut self, update: &Value) -> Result<(), Fault> {
        let Some(call_id) = update["toolCallId"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
        else {
            return Ok(());
        };
        if self.tools.get(call_id).is_some_and(|t| t.settled) {
            return Ok(());
        }
        let status = update["status"].as_str().unwrap_or("in_progress");
        let terminal = matches!(status, "completed" | "failed" | "cancelled");
        let permission = self.permissions.get(call_id).map(|p| p.outcome);
        if permission == Some(PermissionOutcome::HostRouted) {
            if let std::collections::hash_map::Entry::Vacant(entry) =
                self.stubs.entry(call_id.into())
            {
                let tool_name = (self.normalize)(update).tool_name;
                entry.insert(McpStub { tool_name });
                self.flush_open_wave(ModelFinishReason::ToolCalls).await?;
            }
            return Ok(());
        }
        if !self.stubs.contains_key(call_id) && !self.tools.contains_key(call_id) {
            self.had_tools_or_prior_waves = true;
            let normalized = (self.normalize)(update);
            let has_identity = has_tool_identity(update, &normalized);
            if !has_identity && !terminal {
                self.sparse.insert(call_id.into());
                return Ok(());
            }
            self.sparse.remove(call_id);
            if has_identity
                && normalized.is_minicore_mcp
                && self.registered.contains(&normalized.tool_name)
            {
                self.stubs.insert(
                    call_id.to_owned(),
                    McpStub {
                        tool_name: normalized.tool_name,
                    },
                );
                self.flush_open_wave(ModelFinishReason::ToolCalls).await?;
            } else if has_identity {
                // Never expose undecided inputs through ToolStarted. An unrelated
                // parallel result may also commit our assistant wave before approval.
                self.start_observation(
                    call_id,
                    normalized.tool_name,
                    normalized.arguments,
                    permission == Some(PermissionOutcome::Granted)
                        || (permission.is_none() && status == "completed"),
                );
            }
        }
        if permission == Some(PermissionOutcome::Pending) {
            if terminal {
                self.deferred.insert(call_id.into(), update.clone());
            }
            return Ok(());
        }
        self.project_permission(call_id).await?;
        if self.stubs.contains_key(call_id) || self.tools.get(call_id).is_some_and(|t| t.settled) {
            return Ok(());
        }
        if !self.tools.contains_key(call_id) {
            self.start_observation(call_id, "acp_tool".into(), json!({}), false);
            let outcome = match status {
                "completed" => ToolResultOutcome::Success,
                "cancelled" => ToolResultOutcome::Cancelled,
                _ => ToolResultOutcome::Failed,
            };
            return self
                .commit_tool_result(call_id, outcome, "ACP tool ended without an identity")
                .await;
        }
        // Stream incremental progress/output for non-MCP ACP tools (MCP tools stream
        // natively through `ToolOutputBinding` directly from MiniCore's execution).
        if let Some(tracked) = self.tools.get_mut(call_id)
            && tracked.disclose
            && !tracked.settled
            && matches!(status, "in_progress" | "pending")
            && let Some(text) = extract_tool_output_text(update)
            && text.len() > tracked.emitted_output_len
            && text.is_char_boundary(tracked.emitted_output_len)
        {
            let delta = &text[tracked.emitted_output_len..];
            tracked.emitted_output_len = text.len();
            if !delta.is_empty() {
                self.sink
                    .emit_tool_output(&tracked.observation_id, "stdout", delta);
            }
        }

        if terminal {
            if status == "completed"
                && let Some(tool) = self.tools.get_mut(call_id)
            {
                tool.disclose = true;
            }
            self.settle_tool(call_id, status, update).await?;
        }
        Ok(())
    }

    pub(super) fn start_observation(
        &mut self,
        call_id: &str,
        tool_name: String,
        arguments: Value,
        disclose: bool,
    ) {
        self.ensure_open_wave();
        let request_index = self.wave.request_index;
        let observation_id = format!("po_{}", self.tools.len());
        self.sink.start_tool_call(
            u64::from(request_index),
            &observation_id,
            &tool_name,
            if disclose {
                arguments.clone()
            } else {
                json!({})
            },
        );
        self.wave.tool_ids.push(call_id.to_owned());
        self.tools.insert(
            call_id.to_owned(),
            TrackedTool {
                request_index,
                tool_name,
                arguments,
                disclose,
                observation_id,
                emitted_output_len: 0,
                settled: false,
            },
        );
    }

    pub async fn record_permission(&mut self, event: PermissionEvent) -> Result<(), Fault> {
        let id = event.tool_call_id.clone();
        let outcome = event.outcome;
        if self.tools.get(&id).is_some_and(|t| t.settled) {
            return Ok(());
        }
        self.permissions.insert(id.clone(), event);
        if outcome == PermissionOutcome::Pending {
            return Ok(());
        }
        let deferred = self.deferred.remove(&id);
        if outcome == PermissionOutcome::HostRouted {
            self.sparse.remove(&id);
        } else if outcome == PermissionOutcome::Granted {
            if let Some(tool) = self.tools.get_mut(&id) {
                tool.disclose = true;
            }
            if let Some(update) = deferred {
                self.handle_tool_update(&update).await?;
            }
        } else if self.tools.contains_key(&id) || self.stubs.contains_key(&id) || deferred.is_some()
        {
            self.project_permission(&id).await?;
        }
        Ok(())
    }

    pub async fn flush_permissions(&mut self) -> Result<(), Fault> {
        for id in self
            .permissions
            .values()
            .filter(|p| {
                matches!(
                    p.outcome,
                    PermissionOutcome::Denied
                        | PermissionOutcome::Failed
                        | PermissionOutcome::Cancelled
                )
            })
            .map(|p| p.tool_call_id.clone())
            .collect::<Vec<_>>()
        {
            self.project_permission(&id).await?;
        }
        Ok(())
    }

    async fn project_permission(&mut self, id: &str) -> Result<(), Fault> {
        let Some(event) = self.permissions.get(id) else {
            return Ok(());
        };
        let outcome = match event.outcome {
            PermissionOutcome::Denied => ToolResultOutcome::Denied,
            PermissionOutcome::Cancelled => ToolResultOutcome::Cancelled,
            PermissionOutcome::Failed => ToolResultOutcome::Failed,
            _ => return Ok(()),
        };
        let message = event.outcome.summary();
        self.sparse.remove(id);
        if let Some(tool) = self.tools.get_mut(id) {
            tool.disclose = false;
            tool.arguments = json!({});
        } else {
            let name = self
                .stubs
                .get(id)
                .map(|stub| &stub.tool_name)
                .unwrap_or(&event.tool_name)
                .clone();
            self.start_observation(id, name, json!({}), false);
        }
        self.permissions.remove(id);
        self.commit_tool_result(id, outcome, message).await
    }

    pub(super) async fn settle_tool(
        &mut self,
        call_id: &str,
        status: &str,
        update: &Value,
    ) -> Result<(), Fault> {
        let outcome = match status {
            "completed" => ToolResultOutcome::Success,
            "cancelled" => ToolResultOutcome::Cancelled,
            _ => ToolResultOutcome::Failed,
        };
        let output = extract_tool_output_text(update).unwrap_or_default();
        self.commit_tool_result(call_id, outcome, &output).await
    }

    async fn commit_tool_result(
        &mut self,
        call_id: &str,
        outcome: ToolResultOutcome,
        message: &str,
    ) -> Result<(), Fault> {
        if self.tools.get(call_id).is_none_or(|t| t.settled) {
            return Ok(());
        }

        // Strict invariant: commit the wave's Assistant record (containing ToolCall)
        // BEFORE committing any ToolResult referencing that call_id.
        // ACP reports cumulative turn token usage once at `session/prompt` completion,
        // so intermediate tool-call waves use empty (`None`) usage.
        if !self.wave.assistant_committed && self.wave.tool_ids.iter().any(|id| id == call_id) {
            self.had_tools_or_prior_waves = true;
            self.commit_wave_assistant(ModelFinishReason::ToolCalls, Usage::default(), None)
                .await?;
        }

        let Some(tracked) = self.tools.get_mut(call_id) else {
            return Ok(());
        };
        tracked.settled = true;
        let request_index = tracked.request_index;
        let output = safe_tool_output(message);
        let runtime_call_id = tracked
            .observation_id
            .parse::<ToolCallId>()
            .expect("local observation ID");
        let runtime_tool_name = tracked
            .tool_name
            .parse::<ToolName>()
            .expect("sanitized display name");
        let item = HistoryItem::ToolResult(ToolResultHistory {
            loop_id: self.loop_id,
            request_index,
            call_id: runtime_call_id,
            tool_name: runtime_tool_name,
            outcome,
            output,
        });
        self.sink.commit_history_items(vec![item]).await
    }
}

fn extract_tool_output_text(update: &Value) -> Option<String> {
    if let Some(raw) = update.get("rawOutput") {
        if let Some(s) = raw.as_str() {
            if !s.is_empty() {
                return Some(s.to_owned());
            }
        } else if !raw.is_null() {
            return Some(raw.to_string());
        }
    }
    let content = update.get("content")?.as_array()?;
    let mut parts = Vec::new();
    for entry in content {
        if let Some(text) = entry
            .pointer("/content/text")
            .and_then(Value::as_str)
            .or_else(|| entry.get("text").and_then(Value::as_str))
        {
            parts.push(text.to_owned());
        } else if entry.get("type").and_then(Value::as_str) == Some("diff") {
            let path = entry
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("(file)");
            parts.push(format!("[diff: {path}]"));
        }
    }
    (!parts.is_empty()).then(|| parts.join("\n"))
}
