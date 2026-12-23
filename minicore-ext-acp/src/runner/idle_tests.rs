use super::*;
use futures_util::FutureExt;
use serde_json::json;
use tokio::time::advance;

const BUDGET: Duration = Duration::from_millis(100);
const STEP: Duration = Duration::from_millis(80);

fn pending(clock: &mut PromptClock) {
    assert!(clock.expired().now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn streaming_progress_outlives_many_budgets_then_silence_expires() {
    let calls = ToolActivity::default();
    let mut clock = PromptClock::new(BUDGET, watch::channel(false).1, &calls);
    for update in [
        json!({"sessionUpdate":"agent_message_chunk","content":{"text":"hello"}}),
        json!({"sessionUpdate":"agent_thought_chunk","text":"thinking"}),
        json!({"sessionUpdate":"tool_call","toolCallId":"t","status":"pending"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"t","status":"in_progress"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"t","rawOutput":"first"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"t","rawOutput":"first second"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"t","status":"completed"}),
    ] {
        advance(STEP).await;
        pending(&mut clock);
        clock.update(&update);
    }
    advance(STEP).await;
    pending(&mut clock);
    clock.reply(false);
    advance(STEP).await;
    pending(&mut clock);
    clock.progress(); // dispatched steer
    advance(STEP).await;
    pending(&mut clock);
    advance(BUDGET - STEP).await;
    let fault = clock.expired().now_or_never().unwrap();
    assert!(fault.message().contains("idle timeout"));
}

#[tokio::test(start_paused = true)]
async fn only_silent_advances_on_open_observations_need_extra_host_progress() {
    use crate::projector::{AcpTurnProjector, tests::RecordingSink};
    use std::sync::Arc;
    let sink = Arc::new(RecordingSink::default());
    let mut projector = AcpTurnProjector::new(
        &crate::adapter::normalize_tool_call,
        minicore_host_runtime::LoopId::new().unwrap(),
        "fixture/test".parse().unwrap(),
        minicore_host_protocol::ReasoningPreference::Auto,
        Default::default(),
        sink.clone(),
    );
    let calls = ToolActivity::default();
    let mut clock = PromptClock::new(BUDGET, watch::channel(false).1, &calls);
    for update in [
        json!({"sessionUpdate":"tool_call","toolCallId":"peer","name":"read","status":"pending"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"peer","status":"in_progress"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"peer","status":"in_progress"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"peer","status":"completed"}),
        json!({"sessionUpdate":"tool_call_update","toolCallId":"peer","rawOutput":"late"}),
        json!({"sessionUpdate":"tool_call","toolCallId":"other","name":"write","status":"pending"}),
    ] {
        projector
            .handle_live_update(&update, clock.update(&update))
            .await
            .unwrap();
    }
    clock.reply(true);
    let update =
        json!({"sessionUpdate":"tool_call_update","toolCallId":"other","status":"in_progress"});
    projector
        .handle_live_update(&update, clock.update(&update))
        .await
        .unwrap();
    assert_eq!(sink.tool_progress.lock().unwrap().as_slice(), ["po_0"]);
}

#[tokio::test(start_paused = true)]
async fn noise_repeated_status_and_duplicate_snapshots_do_not_refresh() {
    let calls = ToolActivity::default();
    let mut clock = PromptClock::new(BUDGET, watch::channel(false).1, &calls);
    let status = json!({"sessionUpdate":"tool_call_update","toolCallId":"t","status":"in_progress","rawOutput":"same"});
    let done =
        json!({"sessionUpdate":"tool_call_update","toolCallId":"other","status":"completed"});
    clock.update(&status);
    clock.update(&done);
    for _ in 0..4 {
        advance(Duration::from_millis(20)).await;
        for noise in [
            json!({"sessionUpdate":"agent_message_chunk","content":{"text":""}}),
            json!({"sessionUpdate":"agent_thought_chunk","text":""}),
            json!({"sessionUpdate":"usage_update","used":100}),
            json!({"sessionUpdate":"session_info_update","title":"title"}),
            json!({"sessionUpdate":"keepalive"}),
            json!({"sessionUpdate":"tool_call_update","toolCallId":"t","status":"pending"}),
            json!({"sessionUpdate":"tool_call_update","toolCallId":"t","title":"busy"}),
            json!({"sessionUpdate":"tool_call_update","status":"completed"}),
            status.clone(),
            done.clone(),
        ] {
            pending(&mut clock);
            clock.update(&noise);
        }
    }
    advance(BUDGET - STEP).await;
    assert!(clock.expired().now_or_never().is_some());
}

#[tokio::test(start_paused = true)]
async fn approval_preserves_remaining_idle_time_and_closed_signal_does_not_spin() {
    let calls = ToolActivity::default();
    let (approval, rx) = watch::channel(false);
    let mut clock = PromptClock::new(BUDGET, rx, &calls);
    advance(STEP).await;
    approval.send(true).unwrap();
    pending(&mut clock);
    advance(BUDGET * 10).await;
    pending(&mut clock);
    approval.send(false).unwrap();
    drop(approval);
    pending(&mut clock);
    advance(BUDGET - STEP).await;
    assert!(clock.expired().now_or_never().is_some());
}

#[tokio::test(start_paused = true)]
async fn concurrent_mcp_calls_pause_until_last_future_is_dropped() {
    let calls = ToolActivity::default();
    let mut clock = PromptClock::new(BUDGET, watch::channel(false).1, &calls);
    advance(STEP).await;
    let first = calls.enter();
    let mut second = Box::pin(async {
        let _active = calls.enter();
        std::future::pending::<()>().await;
    });
    assert!(second.as_mut().now_or_never().is_none());
    pending(&mut clock);
    advance(BUDGET * 10).await;
    drop(first);
    pending(&mut clock);
    advance(BUDGET * 10).await;
    pending(&mut clock);
    drop(second);
    advance(STEP).await;
    pending(&mut clock);
    advance(BUDGET - STEP).await;
    assert!(clock.expired().now_or_never().is_some());
}

#[tokio::test(start_paused = true)]
async fn latest_reply_bounds_older_acknowledgements_even_with_more_progress() {
    let calls = ToolActivity::default();
    let (approval, rx) = watch::channel(false);
    let mut clock = PromptClock::new(BUDGET, rx, &calls);
    advance(STEP).await;
    clock.reply(true);
    assert!(!clock.can_steer());
    pending(&mut clock);
    advance(STEP).await;
    clock.reply(false);
    clock.update(&json!({"sessionUpdate":"agent_message_chunk","text":"late"}));
    approval.send(true).unwrap();
    let _active = calls.enter();
    pending(&mut clock);
    advance(BUDGET - STEP).await;
    let fault = clock.expired().now_or_never().unwrap();
    assert!(fault.message().contains("missing earlier acknowledgements"));
}
