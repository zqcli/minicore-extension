use crate::{
    ToolEnvironmentExclusions,
    host::{ExternalAgentTurnSink, ToolReply},
    rpc::{MAX_FRAME_BYTES, Rpc, fault},
    shutdown::ShutdownTracker,
};
use futures_util::future::BoxFuture;
use minicore_host_protocol::{ApprovalRisk, ExternalSessionRef, Fault};
use minicore_host_runtime::{HistoryItem, tools::ToolOutput};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering},
};
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;

const WINDOW: u32 = 4;

pub(crate) struct Callbacks {
    rpc: Arc<Rpc>,
    token: String,
    permits: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    sequence: AtomicU32,
    // Only the projector stages events. Flush after every ACP update and before
    // sealing any wave, preserving order without spawning detached senders.
    staged: Mutex<Vec<(&'static str, Value)>>,
    team: Mutex<Option<String>>,
    approvals: Mutex<usize>,
    approval: watch::Sender<bool>,
    tracker: Arc<ShutdownTracker>,
}
impl Callbacks {
    pub fn new(
        rpc: Arc<Rpc>,
        token: String,
        team: Option<String>,
        tracker: Arc<ShutdownTracker>,
    ) -> Self {
        Self {
            rpc,
            token,
            permits: Arc::new(Semaphore::new(WINDOW as usize)),
            bytes: Arc::new(Semaphore::new(MAX_FRAME_BYTES)),
            sequence: AtomicU32::new(0),
            staged: Default::default(),
            team: Mutex::new(team),
            approvals: Default::default(),
            approval: watch::channel(false).0,
            tracker,
        }
    }
    pub fn approval_active(&self) -> watch::Receiver<bool> {
        self.approval.subscribe()
    }
    pub fn team(&self) -> Option<String> {
        self.team.lock().unwrap().clone()
    }
    fn update_team(&self, value: &Value) {
        if let Some(text) = value["team_snapshot"].as_str() {
            *self.team.lock().unwrap() = Some(text.to_owned());
        }
    }
    async fn call(&self, method: &str, params: Value) -> Result<Value, Fault> {
        let slot = self
            .permits
            .clone()
            .acquire_many_owned(if method == "turn.try_complete" {
                WINDOW
            } else {
                1
            })
            .await
            .map_err(|_| fault("callback channel closed"))?;
        self.rpc
            .call(method, params, &self.token, slot, self.bytes.clone(), None)
            .await
    }
    fn stage(&self, method: &'static str, params: Value) {
        self.staged.lock().unwrap().push((method, params));
    }
    fn chunks(&self, method: &'static str, base: Value, key: &str, mut text: &str) {
        // JSON escapes one input byte to at most six; leave space for envelope,
        // generated call ID and callback token. Rpc also checks the actual frame.
        while !text.is_empty() {
            let mut end = text.len().min(40 * 1024);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            let mut params = base.clone();
            params[key] = json!(&text[..end]);
            self.stage(method, params);
            text = &text[end..];
        }
    }
    async fn steering(&self, complete: bool) -> Result<Option<String>, Fault> {
        self.flush().await?;
        let method = if complete {
            "turn.try_complete"
        } else {
            "turn.claim_steering"
        };
        let reply = self.call(method, json!({})).await?;
        self.update_team(&reply);
        match reply.get("steering") {
            Some(Value::String(text)) if !complete || reply["completed"] == false => {
                Ok(Some(text.clone()))
            }
            Some(Value::Null) if !complete || reply["completed"] == true => Ok(None),
            _ => Err(fault("invalid Host steering or completion reply")),
        }
    }
    fn creation(&self, params: Value) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async move { self.call("turn.remote_creation", params).await.map(drop) })
    }
}
impl ExternalAgentTurnSink for Callbacks {
    fn exclusions(&self) -> BoxFuture<'_, Result<ToolEnvironmentExclusions, Fault>> {
        Box::pin(async move {
            let mut reply = self.call("driver.env_exclusions", json!({})).await?;
            serde_json::from_value(reply["excluded_env_vars"].take())
                .map(ToolEnvironmentExclusions::new)
                .map_err(|_| fault("invalid Host environment exclusions"))
        })
    }
    fn flush(&self) -> BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async move {
            let events = std::mem::take(&mut *self.staged.lock().unwrap());
            for (method, params) in events {
                self.call(method, params).await?;
            }
            Ok(())
        })
    }
    fn begin_model_step(&self) -> u32 {
        self.sequence.fetch_add(1, Ordering::Relaxed)
    }
    fn emit_model_delta(&self, _: u64, channel: &str, delta: &str) {
        self.chunks("turn.delta", json!({"channel":channel}), "delta", delta);
    }
    fn start_tool_call(&self, _: u64, id: &str, name: &str, arguments: Value) {
        self.stage(
            "turn.observed_tool_start",
            json!({"call_id":id,"name":name,"arguments":arguments}),
        );
    }
    fn emit_tool_output(&self, id: &str, channel: &str, text: &str) {
        self.chunks(
            "turn.observed_tool_output",
            json!({"call_id":id,"stream":channel}),
            "chunk",
            text,
        );
    }
    fn report_context_usage(&self, used: u64, window: Option<u64>) {
        self.stage(
            "turn.context_usage",
            json!({"used_tokens":used,"window_tokens":window}),
        );
    }
    fn report_external_title(&self, title: String) {
        self.stage("turn.title", json!({"title":title}));
    }
    fn report_external_compaction(&self) {
        self.stage("turn.external_compaction", json!({}));
    }
    fn report_tool_progress(&self, call_id: &str) {
        self.stage(
            "turn.progress",
            json!({"kind":"tool_state_advanced","call_id":call_id}),
        );
    }
    fn report_prompt_reply(&self, awaiting_older: bool) {
        self.stage(
            "turn.progress",
            json!({"kind":"prompt_reply_settled","awaiting_older":awaiting_older}),
        );
    }
    fn record_unconfirmed_cleanup(&self, error: Fault) {
        self.tracker.record(error);
    }
    fn commit_history_items<'a>(
        &'a self,
        items: Vec<HistoryItem>,
    ) -> BoxFuture<'a, Result<(), Fault>> {
        Box::pin(async move {
            self.flush().await?;
            for item in items {
                let (method, params) = match item {
                    HistoryItem::Assistant(a) => (
                        "turn.wave_finish",
                        json!({
                            "usage": a.usage,
                            "finish_reason": a.finish_reason,
                        }),
                    ),
                    HistoryItem::ToolResult(t) => (
                        "turn.observed_tool_finish",
                        json!({
                            "call_id": t.call_id.as_str(),
                            "outcome": t.outcome,
                            "output": t.output.content(),
                        }),
                    ),
                    _ => return Err(fault("invalid ACP wave item")),
                };
                self.call(method, params).await?;
            }
            Ok(())
        })
    }
    fn register_provisional_remote(&self, reference: ExternalSessionRef) {
        self.stage(
            "turn.remote_session",
            json!({"remote_session_id":reference.session_id}),
        );
    }
    fn begin_remote_creation(&self) -> BoxFuture<'_, Result<(), Fault>> {
        self.creation(json!({"action":"begin"}))
    }
    fn abort_remote_creation(&self) -> BoxFuture<'_, Result<(), Fault>> {
        self.creation(json!({"action":"abort"}))
    }
    fn persist_recovery(&self, r: ExternalSessionRef) -> BoxFuture<'_, Result<(), Fault>> {
        self.creation(json!({"action":"bind","remote_session_id":r.session_id}))
    }
    fn mark_business_input_dispatched(&self) {
        self.stage("turn.dispatched", json!({}));
    }
    fn claim_steering(&self) -> BoxFuture<'_, Result<Option<String>, Fault>> {
        Box::pin(self.steering(false))
    }
    fn try_complete_turn(&self) -> BoxFuture<'_, Result<Option<String>, Fault>> {
        Box::pin(self.steering(true))
    }
    fn execute_host_tool<'a>(
        &'a self,
        name: &'a str,
        arguments: Value,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ToolReply, Fault>> {
        Box::pin(async move {
            let slot = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(fault("Host tool cancelled")),
                permit = self.permits.clone().acquire_owned() => permit.map_err(|_| fault("callback channel closed"))?,
            };
            let mut reply = self
                .rpc
                .call(
                    "turn.execute_host_tool",
                    json!({"name":name,"arguments":arguments}),
                    &self.token,
                    slot,
                    self.bytes.clone(),
                    Some(&cancel),
                )
                .await?;
            let outcome = serde_json::from_value(reply["outcome"].take())
                .map_err(|_| fault("invalid Host tool outcome"))?;
            let output = ToolOutput::new(
                reply["output"]
                    .as_str()
                    .ok_or_else(|| fault("missing Host tool output"))?,
            )
            .map_err(|_| fault("invalid Host tool output"))?;
            self.update_team(&reply);
            Ok(ToolReply { outcome, output })
        })
    }
    fn request_approval<'a>(
        &'a self,
        name: &'a str,
        prompt: String,
        risk: ApprovalRisk,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<bool, Fault>> {
        Box::pin(async move {
            struct Active<'a>(&'a Callbacks);
            impl Drop for Active<'_> {
                fn drop(&mut self) {
                    let mut count = self.0.approvals.lock().unwrap();
                    *count -= 1;
                    if *count == 0 {
                        self.0.approval.send_replace(false);
                    }
                }
            }
            {
                let mut count = self.approvals.lock().unwrap();
                *count += 1;
                if *count == 1 {
                    self.approval.send_replace(true);
                }
            }
            let _active = Active(self);
            let id = format!("approval_{}", self.sequence.fetch_add(1, Ordering::Relaxed));
            let params = json!({"call_id":id,"tool_name":name,"prompt":prompt,"risk":risk});
            let reply = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(false),
                reply = self.call("turn.request_approval", params) => reply?,
            };
            reply["approved"]
                .as_bool()
                .ok_or_else(|| fault("invalid Host approval reply"))
        })
    }
}
