use crate::projector::extract_chunk_text;
use minicore_host_protocol::{Fault, FaultKind};
use serde_json::Value;
use std::{collections::HashMap, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};

#[cfg(test)]
#[path = "idle_tests.rs"]
mod tests;

// A completion is progress even if the runner missed the entire call between polls.
#[derive(Clone)]
pub(crate) struct ToolActivity {
    state: watch::Sender<(usize, Option<Instant>)>,
}

impl Default for ToolActivity {
    fn default() -> Self {
        Self {
            state: watch::channel((0, None)).0,
        }
    }
}

impl ToolActivity {
    pub(crate) fn enter(&self) -> impl Drop + '_ {
        struct Call<'a>(&'a ToolActivity);
        impl Drop for Call<'_> {
            fn drop(&mut self) {
                self.0.state.send_modify(|(active, completed)| {
                    *active -= 1;
                    *completed = Some(Instant::now());
                });
            }
        }
        self.state.send_modify(|(active, _)| *active += 1);
        Call(self)
    }
}

pub(super) struct PromptClock {
    budget: Duration,
    deadline: Instant,
    paused_at: Option<Instant>,
    awaiting_older: bool,
    approval: watch::Receiver<bool>,
    approval_closed: bool,
    calls: watch::Receiver<(usize, Option<Instant>)>,
    tools: HashMap<String, ToolProgress>,
}

impl PromptClock {
    pub(super) fn new(
        budget: Duration,
        approval: watch::Receiver<bool>,
        calls: &ToolActivity,
    ) -> Self {
        Self {
            budget,
            deadline: Instant::now() + budget,
            paused_at: None,
            awaiting_older: false,
            approval,
            approval_closed: false,
            calls: calls.state.subscribe(),
            tools: HashMap::new(),
        }
    }

    pub(super) fn progress(&mut self) {
        if !self.awaiting_older {
            self.deadline = Instant::now() + self.budget;
            self.paused_at = None;
        }
    }

    pub(super) fn reply(&mut self, latest: bool) {
        self.progress();
        self.awaiting_older |= latest;
    }

    pub(super) fn can_steer(&self) -> bool {
        !self.awaiting_older
    }

    /// Only a tool's high-water advance may need a separate Host progress event.
    pub(super) fn update(&mut self, update: &Value) -> bool {
        if self.awaiting_older {
            return false;
        }
        let tool_advanced = match update["sessionUpdate"].as_str() {
            Some("agent_message_chunk" | "agent_thought_chunk") => {
                if extract_chunk_text(update).is_some_and(|s| !s.is_empty()) {
                    self.progress();
                }
                false
            }
            Some("tool_call" | "tool_call_update") => {
                let Some(id) = update["toolCallId"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                else {
                    return false;
                };
                self.tools.entry(id.to_owned()).or_default().advance(update)
            }
            _ => false,
        };
        if tool_advanced {
            self.progress();
        }
        tool_advanced
    }

    // Cancel-safe: the outer select drops this wait on every notification.
    pub(super) async fn expired(&mut self) -> Fault {
        if self.awaiting_older {
            if Instant::now() < self.deadline {
                sleep_until(self.deadline).await;
            }
            return Fault::new(
                FaultKind::TurnModelRequestFailed,
                format!(
                    "ACP session/prompt missing earlier acknowledgements after {}ms",
                    self.budget.as_millis()
                ),
            );
        }
        loop {
            let approval = !self.approval_closed && *self.approval.borrow_and_update();
            let (active, completed) = *self.calls.borrow_and_update();
            let now = Instant::now();
            if let Some(at) = completed
                && at + self.budget > self.deadline
            {
                self.deadline = at + self.budget;
                self.paused_at = None;
            }
            let paused = approval || active != 0;
            if paused {
                self.paused_at.get_or_insert(now);
            } else if let Some(at) = self.paused_at.take() {
                self.deadline += now - at;
            }
            if !paused && now >= self.deadline {
                return Fault::new(
                    FaultKind::TurnModelRequestFailed,
                    format!(
                        "ACP session/prompt idle timeout after {}ms without progress",
                        self.budget.as_millis()
                    ),
                );
            }
            tokio::select! {
                result = self.approval.changed(), if !self.approval_closed => self.approval_closed = result.is_err(),
                _ = self.calls.changed() => {},
                _ = sleep_until(self.deadline), if !paused => {},
            }
        }
    }
}

// Peer output is a cumulative snapshot. Keep only high-water marks, never payloads.
#[derive(Default)]
struct ToolProgress {
    stage: u8,
    bytes: usize,
}

impl ToolProgress {
    fn advance(&mut self, update: &Value) -> bool {
        if self.stage == 3 {
            return false;
        }
        let stage = match update["status"].as_str() {
            Some("completed" | "failed" | "cancelled") => 3,
            Some("in_progress") => 2,
            Some("pending") => 1,
            None if update["sessionUpdate"] == "tool_call" => 1,
            _ => 0,
        };
        let bytes = update["rawOutput"].as_str().map_or(0, str::len).max(
            update["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(extract_chunk_text)
                .map(str::len)
                .sum(),
        );
        let advanced = stage > self.stage || bytes > self.bytes;
        self.stage = self.stage.max(stage);
        self.bytes = self.bytes.max(bytes);
        advanced
    }
}
