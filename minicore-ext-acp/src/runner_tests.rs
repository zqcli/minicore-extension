use super::*;
use crate::{protocol::AcpUsage, session_pool::build_launch_fingerprint};
use serde_json::json;

#[test]
fn prompt_stop_reason_and_usage_follow_dispatch_order() {
    for replies in [[1_u64, 2, 3], [3, 2, 1]] {
        let mut best_result = None;
        let mut usage_seq = 0;
        for seq in replies {
            select_prompt_result(
                &mut best_result,
                &mut usage_seq,
                seq,
                AcpPromptResult {
                    stop_reason: Some(format!("reason-{seq}")),
                    usage: (seq < 3).then(|| AcpUsage {
                        total_tokens: Some(seq * 100),
                        ..Default::default()
                    }),
                },
            );
        }
        let (seq, result) = best_result.unwrap();
        assert_eq!(seq, 3);
        assert_eq!(result.stop_reason.as_deref(), Some("reason-3"));
        assert_eq!(result.usage.unwrap().total_tokens, Some(200));
    }
}

#[test]
fn prompt_failure_takes_precedence_over_success_unless_cancelled() {
    let response = AcpPromptResult::default();
    let result = Some(&response);
    let err = Fault::new(FaultKind::TurnModelRequestFailed, "steer prompt failed");
    let failure = finish_prompt_result(result, Some(err.clone()), false).unwrap_err();
    assert_eq!(failure, err);
    assert!(finish_prompt_result(result, Some(err), true).is_ok());
}

#[test]
fn only_explicit_end_turn_completes_a_prompt() {
    use FaultKind::{
        TurnModelOutputLimit, TurnModelRequestFailed, TurnModelResponseRejected,
        TurnModelStreamInterrupted,
    };
    use ModelFinishReason::{Length, Refused, Stop, Unknown};
    assert_eq!(classify_stop(Some("end_turn"), false), (Stop, Ok(())));
    for (stop, reason, kind) in [
        (Some("max_tokens"), Length, TurnModelOutputLimit),
        (Some("max_turn_requests"), Unknown, TurnModelRequestFailed),
        (Some("refusal"), Refused, TurnModelResponseRejected),
        (Some("cancelled"), Unknown, TurnModelStreamInterrupted),
        (None, Unknown, TurnModelRequestFailed),
        (Some("  "), Unknown, TurnModelRequestFailed),
        (
            Some("private-future-reason"),
            Unknown,
            TurnModelRequestFailed,
        ),
    ] {
        let (actual, status) = classify_stop(stop, false);
        assert_eq!(actual, reason);
        let fault = status.unwrap_err();
        assert_eq!(fault.kind(), Some(kind));
        assert!(!fault.message().contains("private-future-reason"));
    }
    assert_eq!(
        classify_stop(Some("cancelled"), true),
        (Unknown, Err(cancelled()))
    );
}

#[test]
fn launch_fingerprint_tracks_prompt_and_tool_spec_changes() {
    use minicore_host_runtime::tools::ToolSpec;
    use std::path::PathBuf;
    let cwd = PathBuf::from("/tmp/fp-ws");
    let mut launch = crate::AcpLaunchSpec {
        command: "fixture".into(),
        args: vec![],
        env: Default::default(),
        profile_name: "fixture".into(),
        allow_builtin_tools: false,
    };
    let read_spec = ToolSpec::new(
        "read".parse().unwrap(),
        "read file",
        json!({"type":"object"}),
    )
    .unwrap();
    let edit_spec = ToolSpec::new(
        "edit".parse().unwrap(),
        "edit file",
        json!({"type":"object"}),
    )
    .unwrap();

    let fp1 =
        build_launch_fingerprint(&launch, &cwd, "prompt-v1", std::slice::from_ref(&read_spec));
    let fp1_same =
        build_launch_fingerprint(&launch, &cwd, "prompt-v1", std::slice::from_ref(&read_spec));
    assert_eq!(fp1, fp1_same);

    let fp_prompt_changed =
        build_launch_fingerprint(&launch, &cwd, "prompt-v2", std::slice::from_ref(&read_spec));
    assert_ne!(fp1, fp_prompt_changed);

    let fp_tools_changed =
        build_launch_fingerprint(&launch, &cwd, "prompt-v1", &[read_spec, edit_spec]);
    assert_ne!(fp1, fp_tools_changed);

    launch
        .env
        .insert("ACP_TEST_SETTING".into(), "value-one".into());
    let fp_env_added = build_launch_fingerprint(&launch, &cwd, "prompt-v1", &[]);
    launch
        .env
        .insert("ACP_TEST_SETTING".into(), "value-two".into());
    let fp_env_changed = build_launch_fingerprint(&launch, &cwd, "prompt-v1", &[]);
    assert_ne!(fp_env_added, fp_env_changed);
    assert!(!fp_env_changed.contains("ACP_TEST_SETTING"));
    assert!(!fp_env_changed.contains("value-two"));
}

#[tokio::test]
async fn closing_never_grants_a_new_immediate_permission() {
    use crate::{
        AcpPermissionDecision, permissions::PermissionOutcome, projector::tests::RecordingSink,
    };
    use minicore_host_protocol::ApprovalMode;
    use tokio_util::sync::CancellationToken;
    for route in [
        AcpPermissionDecision::HostTool,
        AcpPermissionDecision::BuiltinTool,
    ] {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let handler = build_permission_handler(
            ApprovalMode::Auto,
            true,
            move |_| route,
            Arc::new(RecordingSink::default()),
            CancellationToken::new(),
            tx,
        );
        let closing = CancellationToken::new();
        closing.cancel();
        let reply = handler(json!({"toolCall":{"name":"read","toolCallId":"remote"},"options":[{"kind":"allow_once","optionId":"allow"}]}),closing).await;
        assert_eq!(reply.value, json!({"outcome":{"outcome":"cancelled"}}));
        assert_eq!(rx.try_recv().unwrap().outcome, PermissionOutcome::Pending);
        assert_eq!(rx.try_recv().unwrap().outcome, PermissionOutcome::Cancelled);
        assert!(rx.try_recv().is_err());
    }
}
