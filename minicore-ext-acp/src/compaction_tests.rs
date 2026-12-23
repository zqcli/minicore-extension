use super::*;

fn response(stop_reason: &str) -> AcpPromptResult {
    AcpPromptResult {
        stop_reason: Some(stop_reason.to_owned()),
        usage: None,
    }
}

#[test]
fn checkpoint_and_usage_survive_missing_or_abnormal_prompt_stop() {
    let mut report = CompactionReport::default();
    let mut result: AcpPromptResult =
        serde_json::from_value(json!({"usage":{"totalTokens":37}})).unwrap();
    assert!(report.settle(Ok(result.clone())).is_err());
    report.observe(&json!({"sessionUpdate":"compaction_update","status":"completed","compactionId":"confirmed"})).unwrap();
    for stop in [
        None,
        Some(" "),
        Some("refusal"),
        Some("cancelled"),
        Some("future"),
    ] {
        result.stop_reason = stop.map(str::to_owned);
        assert!(
            matches!(report.settle(Ok(result.clone())), Ok(AcpCompactOutcome::Compacted{compaction_id,..}) if compaction_id=="confirmed")
        );
        assert_eq!(result.usage.as_ref().unwrap().total_tokens, Some(37));
    }
}

#[test]
fn completion_needs_an_explicit_compaction_report() {
    let mut report = CompactionReport::default();
    for update in [
        json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Compaction completed"}}),
        json!({"sessionUpdate":"usage_update","used":10,"size":1000}),
        json!({"sessionUpdate":"future_update","status":"completed"}),
    ] {
        report.observe(&update).unwrap();
    }
    assert!(report.settle(Ok(response("end_turn"))).is_err());
    assert_eq!(report.context, Some((10, Some(1000))));

    // Progress and summary are optional under ACP v1.
    report
        .observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed"
        }))
        .unwrap();
    assert!(matches!(report.settle(Ok(response("end_turn"))).unwrap(),
        AcpCompactOutcome::Compacted { compaction_id, summary: None } if compaction_id == "cmp_1"));
}

#[test]
fn compaction_summary_patches_and_chunks_share_the_reported_id() {
    let mut report = CompactionReport::default();
    report
        .observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"in_progress"
        }))
        .unwrap();
    report.observe(&json!({
        "sessionUpdate":"compaction_summary_chunk", "compactionId":"cmp_1", "content":{"type":"text","text":"partial"}
    })).unwrap();
    report.observe(&json!({
        "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed", "summary":[{"type":"text","text":"authoritative"}]
    })).unwrap();
    report.observe(&json!({
        "sessionUpdate":"compaction_summary_chunk", "compactionId":"cmp_1", "content":{"type":"text","text":" summary"}
    })).unwrap();
    assert!(matches!(report.settle(Ok(response("end_turn"))).unwrap(),
        AcpCompactOutcome::Compacted { summary: Some(text), .. } if text == "authoritative summary"));

    report.observe(&json!({
        "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed", "summary":null
    })).unwrap();
    assert!(matches!(
        report.settle(Ok(response("end_turn"))).unwrap(),
        AcpCompactOutcome::Compacted { summary: None, .. }
    ));
}

#[test]
fn a_completed_compaction_wins_over_late_cancellation() {
    let mut report = CompactionReport::default();
    report
        .observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed"
        }))
        .unwrap();
    assert!(matches!(
        report.settle(Ok(response("cancelled"))).unwrap(),
        AcpCompactOutcome::Compacted { .. }
    ));

    let report = CompactionReport::default();
    assert!(matches!(
        report.settle(Ok(response("cancelled"))).unwrap(),
        AcpCompactOutcome::Cancelled
    ));
}

#[test]
fn failed_cancelled_and_unknown_states_are_not_success() {
    for (status, cancelled) in [
        ("failed", false),
        ("cancelled", true),
        ("future_status", false),
        ("in_progress", false),
    ] {
        let mut report = CompactionReport::default();
        report.observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":status, "error":"reported failure"
        })).unwrap();
        let outcome = report.settle(Ok(response("end_turn")));
        if cancelled {
            assert!(matches!(outcome.unwrap(), AcpCompactOutcome::Cancelled));
        } else {
            assert!(outcome.is_err());
        }
    }
}

#[test]
fn stale_completion_does_not_confirm_an_unfinished_later_compaction() {
    let mut report = CompactionReport::default();
    for (id, status) in [("cmp_1", "completed"), ("cmp_2", "in_progress")] {
        report
            .observe(&json!({
                "sessionUpdate":"compaction_update", "compactionId":id, "status":status
            }))
            .unwrap();
    }
    assert!(report.settle(Ok(response("end_turn"))).is_err());
}

#[test]
fn malformed_reports_and_tool_execution_are_rejected() {
    for update in [
        json!({"sessionUpdate":"compaction_update","status":"completed"}),
        json!({"sessionUpdate":"compaction_update","compactionId":"","status":"completed"}),
        json!({"sessionUpdate":"compaction_update","compactionId":"cmp_1"}),
        json!({"sessionUpdate":"tool_call","toolCallId":"call_1"}),
    ] {
        assert!(CompactionReport::default().observe(&update).is_err());
    }
}

#[test]
fn terminal_checkpoint_or_explicit_failure_outlives_a_lost_prompt_reply() {
    let mut report = CompactionReport::default();
    let lost = failed("prompt disconnected");
    assert!(matches!(report.settle(Err(lost.clone())), Err(error) if error == lost));
    report.observe(&json!({"sessionUpdate":"compaction_update","compactionId":"c1","status":"completed","summary":[{"type":"text","text":"saved"}]})).unwrap();
    assert!(
        matches!(report.settle(Err(lost.clone())),Ok(AcpCompactOutcome::Compacted{compaction_id,summary:Some(summary)}) if compaction_id=="c1" && summary=="saved")
    );
    report.observe(&json!({"sessionUpdate":"compaction_update","compactionId":"c2","status":"failed","error":"checkpoint rejected"})).unwrap();
    assert!(
        matches!(report.settle(Err(lost)),Err(error) if error.message()=="checkpoint rejected")
    );
}
