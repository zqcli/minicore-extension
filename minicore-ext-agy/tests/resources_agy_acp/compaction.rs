use super::storage::{Fixture, stop, turn};
use super::*;
use std::sync::Arc;

async fn create(
    fixture: &Fixture,
    host: &Arc<Host>,
    caller: &CallerContext,
    mode: StorageMode,
    behavior: &str,
) -> SessionTarget {
    let mut config = agy_agent_config(
        &fixture.workspace,
        &fixture.command,
        &fixture.profile,
        "agy/gemini-4-hydrogen",
        &fixture.log,
    );
    config.session_defaults.tools.clear();
    set_env(&mut config, "MOCK_AGY_COMPACT", behavior);
    if behavior == "timeout" {
        config.session_defaults.execution.model_timeout_ms = 1_000;
    }
    let created = host
        .create_agent_async(
            caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "ACP compaction".into(),
                mode,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    SessionTarget {
        session_id: created.session_id.unwrap(),
    }
}

pub(super) async fn finished(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
) -> CompactionActivity {
    let mut states = host.session_states(caller, target).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = states.snapshot().unwrap().data;
            if !state
                .owned_work
                .compaction
                .as_ref()
                .is_some_and(|work| !work.state.finished())
                && let Some(activity) = host
                    .session_context(caller, target)
                    .await
                    .unwrap()
                    .data
                    .compaction
                && activity.state.finished()
            {
                return activity;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("external compaction must settle")
}

fn request(host: &Host, caller: &CallerContext, target: &SessionTarget) -> OperationId {
    let operation_id = OperationId::new().unwrap();
    host.session_compact(
        caller,
        CompactRequest {
            target: target.clone(),
            binding: BindingExpectation::Current {},
            operation_id: operation_id.clone(),
        },
    )
    .unwrap();
    operation_id
}

fn ordinary_history(rows: &[HistoryRecordData]) -> Vec<Value> {
    rows.iter()
        .filter(|row| {
            matches!(
                row.item,
                HistoryItemData::Assistant { .. }
                    | HistoryItemData::ToolResult { .. }
                    | HistoryItemData::TurnFinished { .. }
                    | HistoryItemData::User { .. }
            )
        })
        .map(|row| serde_json::to_value(row).unwrap())
        .collect()
}

#[tokio::test]
async fn agy_compaction_records_backend_checkpoint_without_replacing_host_history() {
    for mode in [StorageMode::Persistent, StorageMode::Memory] {
        let fixture = Fixture::new();
        let host = fixture.open().await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = create(&fixture, &host, &caller, mode, "completed").await;
        let before = turn(&host, &caller, &target, "ORIGINAL_CONTEXT", 1).await;
        request(&host, &caller, &target);
        let activity = finished(&host, &caller, &target).await;
        let CompactionState::Finished {
            result: CompactionOutcome::ExternalCompacted { compaction },
        } = activity.state
        else {
            panic!("unexpected compaction result: {:?}", activity.state);
        };
        assert_eq!(compaction.compaction_id, "cmp-1");
        assert_eq!(
            compaction.summary.as_deref(),
            Some("Saved ACP working context.")
        );
        assert_eq!(
            compaction.context_tokens,
            Some(CompactionContextTokens {
                before_tokens: 12000,
                after_tokens: 800
            })
        );
        assert_eq!(activity.utility_usage.len(), 1);
        assert_eq!(
            activity.utility_usage[0].usage.unwrap().input_tokens(),
            Some(100)
        );
        let after = crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap();
        assert_eq!(ordinary_history(&after), ordinary_history(&before));
        assert_eq!(after.len(), before.len() + 1);
        assert!(
            matches!(&after.last().unwrap().item, HistoryItemData::ExternalCompaction { compaction: saved } if saved == &compaction)
        );
        let events = read_log_events(&fixture.log);
        assert_eq!(
            events
                .iter()
                .filter(|event| event["event"] == "session/prompt" && event["text"] == "/compact")
                .count(),
            1
        );
        assert!(events.iter().any(|event| event["event"] == "initialize"
            && event["clientCapabilities"]["session"]["compaction"].is_object()));
        stop(&host, &caller).await;
        if mode == StorageMode::Memory {
            assert!(!fixture.session_path(&target).exists());
        } else {
            let saved =
                fs::read_to_string(fixture.session_path(&target).join("history.jsonl")).unwrap();
            assert!(saved.contains("Saved ACP working context."));
            let reopened = fixture.open().await;
            let connection = reopened.connect().unwrap();
            let caller = connection.caller();
            let restored = crate::support::all_history(&reopened, &caller, &target)
                .await
                .unwrap();
            assert_eq!(
                serde_json::to_value(&restored).unwrap(),
                serde_json::to_value(&after).unwrap()
            );
            stop(&reopened, &caller).await;
        }
    }
}

#[tokio::test]
async fn agy_compaction_failures_are_honest_and_leave_no_model_turn() {
    for (behavior, message) in [
        ("unsupported", "did not advertise"),
        ("unconfirmed", "unconfirmed"),
        ("failed", "backend compact failed"),
        ("timeout", "timed out"),
    ] {
        let fixture = Fixture::new();
        let host = fixture.open().await;
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let target = create(&fixture, &host, &caller, StorageMode::Memory, behavior).await;
        let before = turn(&host, &caller, &target, "CONTEXT_BEFORE_FAILURE", 1).await;
        request(&host, &caller, &target);
        let activity = finished(&host, &caller, &target).await;
        assert!(
            matches!(&activity.state, CompactionState::Finished { result: CompactionOutcome::Failed { fault } } if fault.message().contains(message)),
            "{behavior}: {:?}",
            activity.state
        );
        if matches!(behavior, "unconfirmed" | "failed") {
            assert_eq!(
                activity.utility_usage[0].usage.unwrap().input_tokens(),
                Some(100)
            );
        }
        let after = crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap();
        assert_eq!(ordinary_history(&after), ordinary_history(&before));
        assert!(
            !after
                .iter()
                .any(|row| matches!(row.item, HistoryItemData::ExternalCompaction { .. }))
        );
        let events = read_log_events(&fixture.log);
        assert_eq!(
            events
                .iter()
                .filter(|event| event["event"] == "session/prompt" && event["text"] == "/compact")
                .count(),
            usize::from(behavior != "unsupported")
        );
        let next = turn(&host, &caller, &target, "AFTER_FAILED_COMPACT", 2).await;
        assert!(
            matches!(&next.last().unwrap().item, HistoryItemData::TurnFinished { terminal, remote_delivery: Some(RemoteDeliveryState::Delivered) } if terminal.outcome == TurnOutcome::Completed)
        );
        stop(&host, &caller).await;
    }
}

#[tokio::test]
async fn agy_compaction_is_exclusive_and_cancellable_without_a_turn() {
    cancel_compaction("cancel").await;
    cancel_compaction("late_success").await;
}

async fn cancel_compaction(behavior: &str) {
    let fixture = Fixture::new();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&fixture, &host, &caller, StorageMode::Memory, behavior).await;
    let before = turn(&host, &caller, &target, "CONTEXT_BEFORE_CANCEL", 1).await;
    let operation_id = request(&host, &caller, &target);
    wait_for_log_event(&fixture.log, "compact_waiting").await;
    assert!(
        host.session_state(&caller, &target)
            .unwrap()
            .data
            .active_turn_id
            .is_none()
    );
    let busy = host
        .session_compact(
            &caller,
            CompactRequest {
                target: target.clone(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap_err();
    assert_eq!(busy.kind(), Some(FaultKind::SessionBusy));
    cancel(&host, &caller, &target, operation_id);
    let activity = finished(&host, &caller, &target).await;
    let after = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert_eq!(ordinary_history(&after), ordinary_history(&before));
    if behavior == "late_success" {
        let CompactionState::Finished {
            result: CompactionOutcome::ExternalCompacted { compaction },
        } = activity.state
        else {
            panic!("lost late checkpoint: {:?}", activity.state);
        };
        assert_eq!(compaction.compaction_id, "cmp-1");
        assert_eq!(
            activity.utility_usage[0].usage.unwrap().input_tokens(),
            Some(100)
        );
        assert_eq!(after.len(), before.len() + 1);
        assert!(
            matches!(&after.last().unwrap().item, HistoryItemData::ExternalCompaction { compaction: saved } if saved == &compaction)
        );
    } else {
        assert!(matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::Cancelled {}
            }
        ));
        assert!(
            !after
                .iter()
                .any(|row| matches!(row.item, HistoryItemData::ExternalCompaction { .. }))
        );
    }
    assert_eq!(
        read_log_events(&fixture.log)
            .iter()
            .filter(|event| event["event"] == "session/cancel")
            .count(),
        1
    );
    stop(&host, &caller).await;
}

fn cancel(host: &Host, caller: &CallerContext, target: &SessionTarget, operation_id: OperationId) {
    let cancel = host
        .session_compact_cancel(
            caller,
            CompactCancelRequest {
                target: target.clone(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                target_operation_id: operation_id,
            },
        )
        .unwrap();
    assert!(cancel.result.cancel_claimed);
}

#[tokio::test]
async fn completed_checkpoint_survives_eof_before_prompt_reply() {
    let fixture = Fixture::new();
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(
        &fixture,
        &host,
        &caller,
        StorageMode::Persistent,
        "completed_eof",
    )
    .await;
    turn(&host, &caller, &target, "BEFORE_EOF", 1).await;
    request(&host, &caller, &target);
    let activity = finished(&host, &caller, &target).await;
    let CompactionState::Finished {
        result: CompactionOutcome::ExternalCompacted { compaction },
    } = activity.state
    else {
        panic!("lost checkpoint at EOF: {:?}", activity.state);
    };
    assert_eq!(compaction.compaction_id, "cmp-eof-1");
    assert_eq!(
        compaction.summary.as_deref(),
        Some("Checkpoint before EOF.")
    );
    let next = turn(&host, &caller, &target, "AFTER_EOF", 2).await;
    assert!(
        matches!(&next.last().unwrap().item, HistoryItemData::TurnFinished { terminal, remote_delivery: Some(RemoteDeliveryState::Delivered) } if terminal.outcome == TurnOutcome::Completed)
    );
    stop(&host, &caller).await;
    let events = read_log_events(&fixture.log);
    assert_eq!(
        events.iter().filter(|e| e["event"] == "initialize").count(),
        2
    );
    assert_eq!(
        storage::conversation_calls(&events),
        [
            "session/new",
            "session/prompt",
            "session/prompt",
            "session/resume",
            "session/prompt"
        ]
    );
    let reopened = fixture.open().await;
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    let restored = support::all_history(&reopened, &caller, &target)
        .await
        .unwrap();
    let checkpoints = restored
        .iter()
        .filter_map(|row| match &row.item {
            HistoryItemData::ExternalCompaction { compaction } => Some(compaction),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(checkpoints, [&compaction]);
    stop(&reopened, &caller).await;
}

async fn cold_session(
    fixture: &Fixture,
    behavior: &str,
) -> (Arc<Host>, ConnectionHandle, SessionTarget) {
    let host = fixture.open().await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(fixture, &host, &caller, StorageMode::Persistent, behavior).await;
    turn(&host, &caller, &target, "CONTEXT_BEFORE_RESTART", 1).await;
    stop(&host, &caller).await;

    let reopened = fixture.open().await;
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    let mut states = reopened.session_states(&caller, &target).unwrap();
    reopened
        .session_load(
            &caller,
            SessionControlRequest {
                target: target.clone(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
            },
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !reopened
            .session_context(&caller, &target)
            .await
            .unwrap()
            .data
            .history_loaded
        {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    (reopened, connection, target)
}

#[tokio::test]
async fn cancelled_during_resume_does_not_dispatch_compaction() {
    let fixture = Fixture::new();
    let (host, connection, target) = cold_session(&fixture, "cancel_prepare").await;
    let caller = connection.caller();
    let before = support::all_history(&host, &caller, &target).await.unwrap();
    let operation_id = request(&host, &caller, &target);
    wait_for_log_event(&fixture.log, "resume_waiting").await;
    cancel(&host, &caller, &target, operation_id);
    let activity = finished(&host, &caller, &target).await;
    assert!(
        matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::Cancelled {}
            }
        ),
        "{:?}",
        activity.state
    );
    let after = support::all_history(&host, &caller, &target).await.unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
    stop(&host, &caller).await;
    let events = read_log_events(&fixture.log);
    assert_eq!(
        storage::conversation_calls(&events),
        ["session/new", "session/prompt", "session/resume"]
    );
    assert!(!events.iter().any(|e| e["text"] == "/compact"));
}

#[tokio::test]
async fn agy_cold_compaction_accepts_command_catalog_after_resume_response() {
    let fixture = Fixture::new();
    let (reopened, connection, target) = cold_session(&fixture, "late_commands").await;
    let caller = connection.caller();
    request(&reopened, &caller, &target);
    let activity = finished(&reopened, &caller, &target).await;
    assert!(
        matches!(
            activity.state,
            CompactionState::Finished {
                result: CompactionOutcome::ExternalCompacted { .. }
            }
        ),
        "{:?}",
        activity.state
    );
    assert!(
        read_log_events(&fixture.log)
            .iter()
            .any(|event| event["event"] == "commands_after_response"
                && event["method"] == "session/resume")
    );
    stop(&reopened, &caller).await;
}
