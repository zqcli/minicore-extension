use super::*;
use crate::{protocol::AcpUsage, usage::acp_usage_to_runtime};

#[test]
fn usage_splits_thought_from_gross_output_without_double_count() {
    let u = AcpUsage {
        input_tokens: Some(5442),
        output_tokens: Some(678),
        thought_tokens: Some(516),
        cached_read_tokens: Some(911),
        cached_write_tokens: Some(0),
        total_tokens: Some(7031),
    };
    let rt = acp_usage_to_runtime(&u);
    assert_eq!(rt.input_tokens(), Some(5442));
    assert_eq!(rt.output_tokens(), Some(162));
    assert_eq!(rt.reasoning_tokens(), Some(516));
    assert_eq!(rt.cache_read_tokens(), Some(911));
    assert_eq!(rt.provider_output_tokens(), Some(678));
    assert_eq!(rt.provider_total_tokens(), Some(7031));
}

#[derive(Default)]
pub(crate) struct RecordingSink {
    pub(crate) creation: std::sync::Mutex<Vec<&'static str>>,
    pub(crate) reject_begin: std::sync::atomic::AtomicBool,
    pub(crate) reject_abort: std::sync::atomic::AtomicBool,
    pub(crate) stop_on_begin: std::sync::OnceLock<tokio_util::sync::CancellationToken>,
    pub(crate) stop_on_persist: std::sync::OnceLock<tokio_util::sync::CancellationToken>,
    pub(crate) recovery: std::sync::Mutex<Vec<minicore_host_protocol::ExternalSessionRef>>,
    pub(crate) reject_recovery: std::sync::atomic::AtomicBool,
    pub(crate) stop_on_delta: std::sync::OnceLock<tokio_util::sync::CancellationToken>,
    pub(crate) dispatches: std::sync::atomic::AtomicUsize,
    pub(crate) tool_progress: std::sync::Mutex<Vec<String>>,
    pub(crate) prompt_replies: std::sync::Mutex<Vec<bool>>,
    pub(crate) steer: std::sync::Mutex<Option<String>>,
    pub(crate) steer_on_tool: std::sync::OnceLock<tokio::sync::mpsc::Sender<()>>,
    pub(crate) continuations: std::sync::Mutex<std::collections::VecDeque<String>>,
    next_step: std::sync::atomic::AtomicU32,
    committed: std::sync::Mutex<Vec<HistoryItem>>,
    context_updates: std::sync::Mutex<Vec<(u64, Option<u64>)>>,
    titles: std::sync::Mutex<Vec<String>>,
    cancel_on_approval: Option<tokio_util::sync::CancellationToken>,
    fail_approval: bool,
    starts: std::sync::Mutex<Vec<(String, String, Value)>>,
    commit_fault: Option<CommitFault>,
    submissions: std::sync::atomic::AtomicUsize,
}

#[derive(Clone, Copy)]
enum CommitFault {
    BeforeAcceptance,
    AfterAcceptance,
}

impl ExternalAgentTurnSink for RecordingSink {
    fn exclusions(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<crate::ToolEnvironmentExclusions, Fault>> {
        Box::pin(async { Ok(Default::default()) })
    }
    fn begin_model_step(&self) -> u32 {
        self.next_step
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
    fn execute_host_tool<'a>(
        &'a self,
        _: &'a str,
        _: Value,
        _: tokio_util::sync::CancellationToken,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::host::ToolReply, Fault>> + Send + 'a>,
    > {
        unreachable!()
    }
    fn try_complete_turn(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<String>, Fault>> + Send + '_>,
    > {
        Box::pin(async { Ok(self.continuations.lock().unwrap().pop_front()) })
    }
    fn emit_model_delta(&self, _response_index: u64, _channel: &str, _delta: &str) {
        if let Some(token) = self.stop_on_delta.get() {
            token.cancel();
        }
    }
    fn start_tool_call(&self, _response_index: u64, call_id: &str, name: &str, arguments: Value) {
        if let Some(tx) = self.steer_on_tool.get() {
            tx.try_send(()).unwrap();
        }
        self.starts
            .lock()
            .unwrap()
            .push((call_id.into(), name.into(), arguments));
    }
    fn emit_tool_output(&self, _call_id: &str, _channel: &str, _text: &str) {}
    fn report_tool_progress(&self, call_id: &str) {
        self.tool_progress.lock().unwrap().push(call_id.into());
    }
    fn report_prompt_reply(&self, awaiting_older: bool) {
        self.prompt_replies.lock().unwrap().push(awaiting_older);
    }
    fn commit_history_items<'a>(
        &'a self,
        items: Vec<HistoryItem>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Fault>> + Send + 'a>> {
        self.submissions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if !matches!(self.commit_fault, Some(CommitFault::BeforeAcceptance)) {
            self.committed.lock().unwrap().extend(items);
        }
        let fault = self.commit_fault;
        Box::pin(async move {
            if fault.is_some() {
                Err(Fault::new(
                    minicore_host_protocol::FaultKind::SessionHistoryWriteFailed,
                    "scripted sink failure",
                ))
            } else {
                Ok(())
            }
        })
    }
    fn request_approval<'a>(
        &'a self,
        _tool_name: &'a str,
        _prompt: String,
        _risk: minicore_host_protocol::ApprovalRisk,
        _: tokio_util::sync::CancellationToken,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Fault>> + Send + 'a>> {
        if let Some(cancellation) = &self.cancel_on_approval {
            cancellation.cancel();
        }
        if self.fail_approval {
            return Box::pin(async {
                Err(Fault::new(
                    minicore_host_protocol::FaultKind::HostInternalUnexpected,
                    "secret-approval-error",
                ))
            });
        }
        Box::pin(async { Ok(true) })
    }
    fn register_provisional_remote(&self, _: minicore_host_protocol::ExternalSessionRef) {
        self.creation.lock().unwrap().push("provisional");
    }
    fn begin_remote_creation(&self) -> futures_util::future::BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async {
            self.creation.lock().unwrap().push("begin");
            if self.reject_begin.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Fault::new(
                    minicore_host_protocol::FaultKind::SessionHistoryWriteFailed,
                    "creation not saved",
                ));
            }
            if let Some(token) = self.stop_on_begin.get() {
                token.cancel();
            }
            Ok(())
        })
    }
    fn abort_remote_creation(&self) -> futures_util::future::BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async {
            self.creation.lock().unwrap().push("abort");
            if self.reject_abort.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Fault::new(
                    minicore_host_protocol::FaultKind::SessionHistoryWriteFailed,
                    "rollback not saved",
                ));
            }
            Ok(())
        })
    }
    fn persist_recovery(
        &self,
        reference: minicore_host_protocol::ExternalSessionRef,
    ) -> futures_util::future::BoxFuture<'_, Result<(), Fault>> {
        Box::pin(async move {
            if let Some(token) = self.stop_on_persist.get() {
                token.cancel();
                tokio::task::yield_now().await;
            }
            self.creation.lock().unwrap().push("persist");
            if self
                .reject_recovery
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Fault::new(
                    minicore_host_protocol::FaultKind::SessionHistoryWriteFailed,
                    "recovery not saved",
                ));
            }
            self.recovery.lock().unwrap().push(reference);
            Ok(())
        })
    }
    fn claim_steering(&self) -> futures_util::future::BoxFuture<'_, Result<Option<String>, Fault>> {
        Box::pin(async { Ok(self.steer.lock().unwrap().take()) })
    }
    fn mark_business_input_dispatched(&self) {
        self.dispatches
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn report_context_usage(&self, used_tokens: u64, window_tokens: Option<u64>) {
        self.context_updates
            .lock()
            .unwrap()
            .push((used_tokens, window_tokens));
    }
    fn report_external_title(&self, title: String) {
        self.titles.lock().unwrap().push(title);
    }
}

#[tokio::test]
async fn projector_submission_failures_preserve_accepted_payload_and_do_not_replay_it() {
    // These sink faults exercise the projector handoff contract. Real owner
    // acceptance/flush retention is covered by Session's save-failure tests.
    for fault in [CommitFault::BeforeAcceptance, CommitFault::AfterAcceptance] {
        let sink = Arc::new(RecordingSink {
            commit_fault: Some(fault),
            ..Default::default()
        });
        let mut projector = AcpTurnProjector::new(
            &crate::adapter::normalize_tool_call,
            LoopId::new().unwrap(),
            "fixture/test".parse().unwrap(),
            ReasoningPreference::High,
            Default::default(),
            sink.clone(),
        );
        for update in [
            json!({"sessionUpdate": "agent_thought_chunk", "text": "Working through the request."}),
            json!({"sessionUpdate": "agent_message_chunk", "text": "Accepted body."}),
            json!({"sessionUpdate": "tool_call", "toolCallId": "pending", "name": "mcp_minicore_read", "rawInput": {"path": "Cargo.toml"}}),
        ] {
            projector.handle_update(&update).await.unwrap();
        }
        let err = projector
            .handle_update(&json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "pending", "status": "completed"
            }))
            .await
            .unwrap_err();
        assert_eq!(
            err.kind(),
            Some(minicore_host_protocol::FaultKind::SessionHistoryWriteFailed)
        );
        assert!(
            projector
                .finish(None, ModelFinishReason::Unknown, true)
                .await
                .is_err()
        );
        assert!(!projector.has_unsettled_tools());
        projector
            .finish(None, ModelFinishReason::Unknown, true)
            .await
            .unwrap();
        assert_eq!(
            sink.submissions.load(std::sync::atomic::Ordering::SeqCst),
            2
        );

        let items = sink.committed.lock().unwrap();
        if matches!(fault, CommitFault::BeforeAcceptance) {
            assert!(items.is_empty());
            continue;
        }
        assert_eq!(items.len(), 2);
        let HistoryItem::Assistant(assistant) = &items[0] else {
            panic!("assistant must precede tool result")
        };
        assert!(
            matches!(&assistant.content[0], AssistantPart::Reasoning(r) if r.text() == Some("Working through the request."))
        );
        assert!(
            matches!(&assistant.content[1], AssistantPart::Text(t) if t.as_ref() == "Accepted body.")
        );
        assert!(
            matches!(&assistant.content[2], AssistantPart::ToolCall(c) if c.arguments() == &json!({"path": "Cargo.toml"}))
        );
        assert!(
            matches!(&items[1], HistoryItem::ToolResult(r) if r.outcome == ToolResultOutcome::Cancelled)
        );
    }
}

#[tokio::test]
async fn projector_reports_zero_context_usage() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        &crate::adapter::normalize_tool_call,
        LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        ReasoningPreference::High,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    projector
        .handle_update(&json!({
            "sessionUpdate": "usage_update",
            "used": 0,
            "size": 512_000
        }))
        .await
        .unwrap();

    assert_eq!(
        sink.context_updates.lock().unwrap().as_slice(),
        [(0, Some(512_000))]
    );
}

#[tokio::test]
async fn projector_flushes_pre_steer_wave_reports_live_telemetry_and_omits_multi_wave_timing() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        &crate::adapter::normalize_tool_call,
        LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        ReasoningPreference::High,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );

    projector
        .handle_update(&json!({
            "sessionUpdate": "session_info_update",
            "title": "Repository Overview"
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "usage_update",
            "used": 12_345,
            "size": 1_048_576
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Pre-steer full report." }
        }))
        .await
        .unwrap();
    // Flush before binding a mid-turn steer so pre-steer text is not merged with post-steer tools.
    projector.flush_open_wave_for_steer().await.unwrap();

    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_after_steer",
            "name": "mcp_minicore_read",
            "status": "in_progress",
            "rawInput": { "path": "Cargo.toml" }
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_after_steer",
            "status": "completed",
            "rawOutput": "ok"
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Post-steer summary." }
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: Some(AcpUsage {
                    input_tokens: Some(1_000),
                    output_tokens: Some(400),
                    thought_tokens: Some(100),
                    cached_read_tokens: Some(9_000),
                    cached_write_tokens: Some(0),
                    total_tokens: Some(10_400),
                }),
            }),
            ModelFinishReason::Stop,
            false,
        )
        .await
        .unwrap();

    assert_eq!(
        sink.titles.lock().unwrap().as_slice(),
        ["Repository Overview"]
    );
    assert_eq!(
        sink.context_updates.lock().unwrap().as_slice(),
        [(12_345, Some(1_048_576))]
    );
    let items = sink.committed.lock().unwrap();
    // Wave 0 = pre-steer text only, Wave 1 = post-steer tool_call + ToolResult, Wave 2 = final text with usage & timing=None.
    assert_eq!(items.len(), 4);
    match &items[0] {
        HistoryItem::Assistant(a) => {
            assert_eq!(a.request_index, 0);
            assert_eq!(a.finish_reason, ModelFinishReason::Stop);
            assert_eq!(a.content.len(), 1);
            assert!(
                matches!(&a.content[0], AssistantPart::Text(t) if t.as_ref() == "Pre-steer full report.")
            );
        }
        other => panic!("expected pre-steer assistant, got {other:?}"),
    }
    match &items[1] {
        HistoryItem::Assistant(a) => {
            assert_eq!(a.request_index, 1);
            assert_eq!(a.finish_reason, ModelFinishReason::ToolCalls);
            assert!(
                a.content
                    .iter()
                    .all(|p| matches!(p, AssistantPart::ToolCall(_)))
            );
        }
        other => panic!("expected post-steer tool wave, got {other:?}"),
    }
    match &items[3] {
        HistoryItem::Assistant(a) => {
            assert_eq!(a.request_index, 2);
            assert!(a.timing.is_none(), "multi-wave ACP turns must omit timing");
            assert_eq!(a.usage.cache_read_tokens(), Some(9_000));
        }
        other => panic!("expected final assistant, got {other:?}"),
    }
}

#[tokio::test]
async fn projector_preserves_timing_on_single_wave_turn() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        &crate::adapter::normalize_tool_call,
        LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        ReasoningPreference::Low,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Direct answer." }
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: Some(AcpUsage {
                    input_tokens: Some(100),
                    output_tokens: Some(50),
                    thought_tokens: Some(0),
                    cached_read_tokens: Some(0),
                    cached_write_tokens: Some(0),
                    total_tokens: Some(150),
                }),
            }),
            ModelFinishReason::Stop,
            false,
        )
        .await
        .unwrap();
    let items = sink.committed.lock().unwrap();
    assert_eq!(items.len(), 1);
    match &items[0] {
        HistoryItem::Assistant(a) => assert!(a.timing.is_some()),
        other => panic!("expected assistant, got {other:?}"),
    }
}

#[tokio::test]
async fn projector_omits_timing_when_steered_before_first_chunk() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        &crate::adapter::normalize_tool_call,
        LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        ReasoningPreference::Low,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    // Steer arrives while wave 0 is still empty.
    projector.mark_steered();
    projector.flush_open_wave_for_steer().await.unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "text": "Steered answer." }
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: Some(AcpUsage {
                    input_tokens: Some(100),
                    output_tokens: Some(50),
                    thought_tokens: Some(0),
                    cached_read_tokens: Some(0),
                    cached_write_tokens: Some(0),
                    total_tokens: Some(150),
                }),
            }),
            ModelFinishReason::Stop,
            false,
        )
        .await
        .unwrap();
    let items = sink.committed.lock().unwrap();
    assert_eq!(items.len(), 1);
    match &items[0] {
        HistoryItem::Assistant(a) => {
            assert!(
                a.timing.is_none(),
                "steered ACP turns must omit timing even when steered before wave 0 chunks"
            );
        }
        other => panic!("expected assistant, got {other:?}"),
    }
}

#[tokio::test]
async fn projector_finish_seals_unsettled_observation_from_an_earlier_wave() {
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        &crate::adapter::normalize_tool_call,
        LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        ReasoningPreference::Low,
        Default::default(),
        Arc::clone(&sink) as Arc<dyn ExternalAgentTurnSink>,
    );
    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_dangling",
            "name": "call_mcp_tool",
            "status": "in_progress",
            "rawInput": {
                "ServerName": "minicore",
                "ToolName": "bash",
                "Arguments": { "command": "sleep 60" }
            }
        }))
        .await
        .unwrap();
    // Another parallel tool seals the first assistant wave while this call is
    // still running, then visible output opens a newer wave.
    projector
        .handle_update(&json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_done",
            "name": "read_file",
            "status": "completed",
            "rawInput": {"path": "README.md"},
            "rawOutput": "read completed"
        }))
        .await
        .unwrap();
    projector
        .handle_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "Partial result"}
        }))
        .await
        .unwrap();
    projector
        .finish(
            Some(&AcpPromptResult {
                stop_reason: Some("end_turn".into()),
                usage: None,
            }),
            ModelFinishReason::Stop,
            false,
        )
        .await
        .unwrap();
    let items = sink.committed.lock().unwrap();
    let result = items
        .iter()
        .find_map(|item| match item {
            HistoryItem::ToolResult(r) if r.call_id.as_str() == "po_0" => Some(r),
            _ => None,
        })
        .expect("synthesized tool result");
    assert_eq!(result.outcome, ToolResultOutcome::Failed);
    assert!(
        !result.output.content().as_str().trim().is_empty(),
        "synthesized tool failure must explain why it failed"
    );
}

#[tokio::test]
async fn permission_cancellation_wins_before_or_during_approval() {
    use crate::permissions::build_permission_handler;
    use minicore_host_protocol::ApprovalMode;
    use tokio_util::sync::CancellationToken;

    for mode in [ApprovalMode::Auto, ApprovalMode::Ask] {
        let cancellation = CancellationToken::new();
        if mode == ApprovalMode::Auto {
            cancellation.cancel();
        }
        let sink = Arc::new(RecordingSink {
            cancel_on_approval: Some(cancellation.clone()),
            ..RecordingSink::default()
        });
        let handler = build_permission_handler(
            mode,
            true,
            |_| crate::AcpPermissionDecision::BuiltinTool,
            sink,
            cancellation,
            tokio::sync::mpsc::unbounded_channel().0,
        );
        let result = handler(
            json!({
                "toolCall": {"toolCallId": "call_approval", "name": "read_file"},
                "options": [
                    {"optionId": "allow", "kind": "allow_once"},
                    {"optionId": "reject", "kind": "reject_once"}
                ]
            }),
            CancellationToken::new(),
        )
        .await;
        assert_eq!(result.value, json!({"outcome": {"outcome": "cancelled"}}));
    }
}

#[tokio::test]
async fn local_permission_facts_are_safe_unique_and_independent_of_host_execution() {
    use crate::{AcpPermissionDecision::*, permissions::build_permission_handler};
    use minicore_host_protocol::ApprovalMode;
    use tokio_util::sync::CancellationToken;
    for (decision, expected) in [
        (Deny, Some(ToolResultOutcome::Denied)),
        (Cancel, Some(ToolResultOutcome::Cancelled)),
        (BuiltinTool, Some(ToolResultOutcome::Failed)),
        (HostTool, None),
    ] {
        let sink = Arc::new(RecordingSink {
            fail_approval: true,
            ..Default::default()
        });
        let mut projector = AcpTurnProjector::new(
            &|_| NormalizedToolCall {
                tool_name: "read".into(),
                arguments: json!({"path":"secret-input"}),
                is_minicore_mcp: true,
            },
            LoopId::new().unwrap(),
            "fixture/test".parse().unwrap(),
            ReasoningPreference::Low,
            Arc::new(HashSet::from(["read".into()])),
            sink.clone(),
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let handler = build_permission_handler(
            ApprovalMode::Ask,
            true,
            move |_| decision,
            sink.clone(),
            CancellationToken::new(),
            tx,
        );
        for status in ["in_progress", "pending"] {
            projector
                .handle_update(
                    &json!({"sessionUpdate":"tool_call","toolCallId":"remote","name":"mcp_minicore_read","status":status}),
                )
                .await
                .unwrap();
        }
        let reply = handler(json!({"toolCall":{"toolCallId":"remote","name":"call_mcp_tool","title":"secret-title"},
            "options":[{"kind":"allow_once","optionId":"yes"},{"kind":"reject_once","optionId":"no"}]}),CancellationToken::new()).await;
        if expected.is_none() {
            assert_eq!(reply.value["outcome"]["optionId"], "yes");
        }
        reply.delivered();
        let pending = rx.try_recv().unwrap();
        assert_eq!(pending.outcome, PermissionOutcome::Pending);
        projector.record_permission(pending).await.unwrap();
        let event = rx.try_recv().unwrap();
        assert_eq!(event.tool_name, "call_mcp_tool");
        if expected.is_none() {
            assert_eq!(event.outcome, PermissionOutcome::HostRouted);
        }
        projector.record_permission(event).await.unwrap();
        assert!(rx.try_recv().is_err());
        // Cancellation need not be followed by a terminal ACP update.
        if decision != Cancel {
            for status in ["in_progress", "failed", "failed"] {
                projector.handle_update(&json!({"sessionUpdate":"tool_call_update","toolCallId":"remote","status":status,"rawOutput":"secret-error"})).await.unwrap();
            }
        }
        projector
            .finish(None, ModelFinishReason::Unknown, false)
            .await
            .unwrap();
        let items = sink.committed.lock().unwrap();
        let starts = sink.starts.lock().unwrap();
        let Some(expected) = expected else {
            assert!(items.is_empty() && starts.is_empty());
            continue;
        };
        assert_eq!(
            *starts,
            vec![("po_0".to_owned(), "read".to_owned(), json!({}))]
        );
        let [HistoryItem::Assistant(a), HistoryItem::ToolResult(r)] = items.as_slice() else {
            panic!("expected one observation pair")
        };
        assert!(matches!(&a.content[0], AssistantPart::ToolCall(c) if c.arguments()==&json!({})));
        assert_eq!(r.call_id.as_str(), "po_0");
        assert_eq!(r.outcome, expected);
        assert!(r.output.content().as_str().starts_with("Local ACP"));
        assert!(!r.output.content().as_str().contains("secret"));
    }
}

#[tokio::test]
async fn terminal_reason_and_usage_survive_without_visible_output() {
    for reason in [
        ModelFinishReason::Length,
        ModelFinishReason::Refused,
        ModelFinishReason::Unknown,
    ] {
        let sink = Arc::new(RecordingSink::default());
        let mut projector = AcpTurnProjector::new(
            &crate::adapter::normalize_tool_call,
            LoopId::new().unwrap(),
            "fixture/test".parse().unwrap(),
            ReasoningPreference::Low,
            Default::default(),
            sink.clone(),
        );
        let response = AcpPromptResult {
            stop_reason: None,
            usage: Some(AcpUsage {
                total_tokens: Some(73),
                ..Default::default()
            }),
        };
        projector
            .finish(Some(&response), reason, false)
            .await
            .unwrap();
        let items = sink.committed.lock().unwrap();
        let [HistoryItem::Assistant(a)] = items.as_slice() else {
            panic!("expected one terminal step")
        };
        assert_eq!(a.finish_reason, reason);
        assert_eq!(a.usage.provider_total_tokens(), Some(73));
    }
}

#[tokio::test]
async fn sparse_pending_waits_for_identity_and_never_duplicates_an_mcp_call() {
    let sink = Arc::new(RecordingSink::default());
    let normalize = |update: &Value| NormalizedToolCall {
        tool_name: "read".into(),
        arguments: json!({}),
        is_minicore_mcp: update["name"] == "minicore:read",
    };
    let mut projector = AcpTurnProjector::new(
        &normalize,
        LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        ReasoningPreference::Low,
        Arc::new(HashSet::from(["read".into()])),
        sink.clone(),
    );
    for update in [
        json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":"pending"}),
        json!({"sessionUpdate":"tool_call","toolCallId":"a","status":"in_progress","name":"minicore:read"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":"completed"}),
    ] {
        projector.handle_update(&update).await.unwrap();
    }
    projector
        .finish(None, ModelFinishReason::Unknown, false)
        .await
        .unwrap();
    assert!(sink.starts.lock().unwrap().is_empty());
    assert!(sink.committed.lock().unwrap().is_empty());
    for status in ["pending", "failed"] {
        projector.handle_update(&json!({"sessionUpdate":"tool_call_update","status":status,"toolCallId":"orphan","rawOutput":"secret-error"})).await.unwrap();
    }
    let items = sink.committed.lock().unwrap();
    assert!(
        matches!(&items[1],HistoryItem::ToolResult(result) if result.tool_name.as_str()=="acp_tool" && !result.output.content().as_str().contains("secret"))
    );
}

#[tokio::test]
async fn mcp_wrapper_and_placeholder_titles_wait_for_the_structured_target() {
    use crate::{AcpPermissionDecision, permissions::build_permission_handler};
    use minicore_host_protocol::ApprovalMode;
    use tokio_util::sync::CancellationToken;
    let sink = Arc::new(RecordingSink::default());
    let normalize = |update: &Value| NormalizedToolCall {
        tool_name: "read".into(),
        arguments: json!({}),
        is_minicore_mcp: update["rawInput"]["ServerName"] == "minicore"
            && update["rawInput"]["ToolName"] == "read",
    };
    let mut projector = AcpTurnProjector::new(
        &normalize,
        LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        ReasoningPreference::Low,
        Arc::new(HashSet::from(["read".into()])),
        sink.clone(),
    );
    for hint in [
        json!({"name":"call_mcp_tool"}),
        json!({"title":"MCP Tool read"}),
        json!({"title":"mcp_minicore_read"}),
        json!({"title":"Run mcp_minicore_read"}),
        json!({"title":"minicore:read"}),
    ] {
        let mut update =
            json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":"pending"});
        update
            .as_object_mut()
            .unwrap()
            .extend(hint.as_object().unwrap().clone());
        projector.handle_update(&update).await.unwrap();
        assert!(projector.sparse.contains("a"));
        assert!(sink.starts.lock().unwrap().is_empty());
    }
    let input = json!({"ServerName":"minicore","ToolName":"read","Arguments":{"path":"fixture"}});
    let call = json!({"sessionUpdate":"tool_call_update","status":"in_progress","toolCallId":"a","name":"call_mcp_tool","rawInput":input,"args":input});
    projector.handle_update(&call).await.unwrap();
    assert!(projector.stubs.contains_key("a"));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let handler = build_permission_handler(
        ApprovalMode::Auto,
        false,
        |_| AcpPermissionDecision::HostTool,
        sink.clone(),
        CancellationToken::new(),
        tx,
    );
    let reply = handler(
        json!({"toolCall":call,"options":[{"kind":"allow_once","optionId":"yes"}]}),
        CancellationToken::new(),
    )
    .await;
    assert_eq!(reply.value["outcome"]["optionId"], "yes");
    reply.delivered();
    while let Ok(event) = rx.try_recv() {
        projector.record_permission(event).await.unwrap();
    }
    assert_eq!(
        projector.permissions["a"].outcome,
        PermissionOutcome::HostRouted
    );
    projector
        .handle_update(
            &json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":"completed"}),
        )
        .await
        .unwrap();
    projector
        .finish(None, ModelFinishReason::Unknown, false)
        .await
        .unwrap();
    assert!(sink.starts.lock().unwrap().is_empty());
    assert!(sink.committed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn standalone_and_inflight_local_refusals_override_untrusted_peer_payloads() {
    for (native, outcome, expected) in [
        (false, PermissionOutcome::Denied, ToolResultOutcome::Denied),
        (true, PermissionOutcome::Failed, ToolResultOutcome::Failed),
        (
            true,
            PermissionOutcome::Cancelled,
            ToolResultOutcome::Cancelled,
        ),
    ] {
        let sink = Arc::new(RecordingSink::default());
        let mut projector = AcpTurnProjector::new(
            &crate::adapter::normalize_tool_call,
            LoopId::new().unwrap(),
            "fixture/test".parse().unwrap(),
            ReasoningPreference::Low,
            Default::default(),
            sink.clone(),
        );
        let event = |outcome| PermissionEvent {
            tool_call_id: "r".into(),
            tool_name: "run_command".into(),
            outcome,
        };
        if native {
            projector.handle_update(&json!({"sessionUpdate":"tool_call","toolCallId":"r","name":"run_command","rawInput":{"key":"secret"}})).await.unwrap();
        }
        projector
            .record_permission(event(PermissionOutcome::Pending))
            .await
            .unwrap();
        let failed = json!({"sessionUpdate":"tool_call_update","toolCallId":"r","status":"failed","rawOutput":"secret-error"});
        if native {
            projector.handle_update(&failed).await.unwrap();
        }
        projector.record_permission(event(outcome)).await.unwrap();
        if native {
            projector.handle_update(&failed).await.unwrap();
        }
        projector
            .finish(None, ModelFinishReason::Unknown, false)
            .await
            .unwrap();
        let starts = sink.starts.lock().unwrap();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].2, json!({}));
        let items = sink.committed.lock().unwrap();
        let [HistoryItem::Assistant(a), HistoryItem::ToolResult(r)] = items.as_slice() else {
            panic!("expected unique local pair")
        };
        assert!(matches!(&a.content[0],AssistantPart::ToolCall(c) if c.arguments()==&json!({})));
        assert_eq!(r.outcome, expected);
        assert_eq!(r.output.content().as_str(), outcome.summary());
    }
}
