use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[tokio::test]
async fn late_refusal_after_successful_steer_leaves_delivery_unknown() {
    let f = Fixture::new();
    let (host, connection) = f.connect().await;
    let caller = connection.caller();
    let (_, target) = f.create(&host, &caller).await;
    let steer = async {
        wait_for_log_event(&f.log, "held_for_late_refusal").await;
        host.send(
            &caller,
            SendMessage::new(
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::Steer,
                    text: "UNCONFIRMED_INPUT_STEER".into(),
                    in_reply_to: None,
                },
                target.clone(),
            ),
        )
        .unwrap();
    };
    let (rows, ()) = tokio::join!(
        turn(&host, &caller, &target, "UNCONFIRMED_INPUT_FIRST", 1),
        steer
    );
    assert_finished(
        &rows,
        TurnOutcome::Completed,
        RemoteDeliveryState::UncertainOrInterrupted,
    );
    let id = rows.last().unwrap().turn_id.as_ref().unwrap();
    assert_eq!(
        host.session_info(&caller, &target)
            .unwrap()
            .external_continuity,
        ExternalContinuity::None {}
    );
    stop(&host, &caller).await;

    let (host, connection) = f.connect().await;
    let caller = connection.caller();
    let restored = support::all_history(&host, &caller, &target).await.unwrap();
    assert_finished(
        &restored,
        TurnOutcome::Completed,
        RemoteDeliveryState::UncertainOrInterrupted,
    );
    assert_eq!(
        host.session_info(&caller, &target)
            .unwrap()
            .external_continuity,
        ExternalContinuity::None {}
    );
    // find_history projects the persisted Turn disposition onto each input.
    let next = turn(&host, &caller, &target, "CHECK_INPUT_DELIVERY", 2).await;
    assert_finished(
        &next,
        TurnOutcome::Completed,
        RemoteDeliveryState::Delivered,
    );
    let events = read_log_events(&f.log);
    let page = events
        .iter()
        .find(|e| e["event"] == "input_delivery")
        .unwrap();
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    for (item, text) in items
        .iter()
        .zip(["UNCONFIRMED_INPUT_FIRST", "UNCONFIRMED_INPUT_STEER"])
    {
        assert_eq!(item["turn_id"], json!(id));
        assert_eq!(item["delivery"], json!(InputDeliveryStatus::Unknown));
        assert!(item["snippet"].as_str().unwrap().contains(text));
    }
    stop(&host, &caller).await;
}

#[tokio::test]
async fn static_agy_v4_recovery_reference_resumes_without_rewriting_metadata() {
    let f = Fixture::new();
    let (host, connection) = f.connect().await;
    let caller = connection.caller();
    let (_, target) = f.create(&host, &caller).await;
    stop(&host, &caller).await;

    // Static AGY persisted an unscoped reference even before the first successful
    // prompt. Preserve the opaque config order by not round-tripping via Value.
    let path = f.session_path(&target).join("session.json");
    let original = fs::read_to_string(&path).unwrap();
    let record: Value = serde_json::from_str(&original).unwrap();
    assert_eq!(record["schema_version"], 4);
    assert!(record.get("external_recovery").is_none());
    let reference = json!({"external_agent":"agy", "session_id":"legacy-remote"});
    let recovery = json!({"scope":f.profile.canonicalize().unwrap().join("gemini").join("antigravity-cli"), "reference":reference});
    let legacy = original.replacen('{', &format!("{{\"external_recovery\":{recovery},"), 1);
    fs::write(&path, &legacy).unwrap();

    let (host, connection) = f.connect().await;
    let caller = connection.caller();
    assert_eq!(fs::read_to_string(&path).unwrap(), legacy);
    let rows = turn(&host, &caller, &target, "CONTINUE_STATIC_AGY", 1).await;
    assert_finished(
        &rows,
        TurnOutcome::Completed,
        RemoteDeliveryState::Delivered,
    );
    stop(&host, &caller).await;
    let events = read_log_events(&f.log);
    let calls: Vec<_> = events
        .iter()
        .filter_map(|e| match e["event"].as_str()? {
            method @ ("session/new" | "session/resume" | "session/prompt") => {
                assert_eq!(e["sessionId"], "legacy-remote");
                Some(method)
            }
            _ => None,
        })
        .collect();
    assert_eq!(calls, ["session/resume", "session/prompt"]);
    let saved: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["schema_version"], 4);
    assert_eq!(saved["external_recovery"], recovery);
    assert_eq!(saved["data"]["external_continuity"]["reference"], reference);
}

#[tokio::test]
async fn cancellation_accepts_a_late_bind_and_resumes_after_restart() {
    let f = Fixture::new();
    let (config, gate, armed) = support::callback_gate(&f.workspace, "turn.remote_creation").await;
    let host = f.open_configured(config).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let (_, target) = f.create(&host, &caller).await;
    fs::write(armed, b"").unwrap();
    let cancel = async {
        let (mut service, _) = gate.accept().await.unwrap();
        let turn_id = host
            .session_state(&caller, &target)
            .unwrap()
            .data
            .active_turn_id
            .unwrap();
        let receipt = host
            .turn_cancel(
                &caller,
                TurnCancelRequest {
                    target: target.clone(),
                    turn_id,
                    keep_inbox: false,
                    operation_id: OperationId::new().unwrap(),
                    binding: BindingExpectation::Current {},
                },
            )
            .unwrap();
        assert!(receipt.result.cancel_claimed);
        service.write_all(b"1").await.unwrap();
    };
    let (rows, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            turn(&host, &caller, &target, "CANCEL_DURING_BIND", 1),
            cancel
        )
    })
    .await
    .unwrap();
    assert_finished(
        &rows,
        TurnOutcome::Cancelled,
        RemoteDeliveryState::NotDispatched,
    );
    stop(&host, &caller).await;
    assert_eq!(
        conversation_calls(&read_log_events(&f.log)),
        ["session/new"]
    );
    let (host, connection) = f.connect().await;
    let caller = connection.caller();
    let rows = turn(&host, &caller, &target, "AFTER_CANCEL", 2).await;
    assert_finished(
        &rows,
        TurnOutcome::Completed,
        RemoteDeliveryState::Delivered,
    );
    assert_eq!(
        conversation_calls(&read_log_events(&f.log)),
        ["session/new", "session/resume", "session/prompt"]
    );
    stop(&host, &caller).await;
}

#[tokio::test]
async fn crashed_service_reaps_downstream_peer_even_when_it_ignores_eof() {
    let f = Fixture::new();
    let witness = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    f.inject(json!({"session/new":witness.local_addr().unwrap().port()}));
    let (config, gate, armed) = support::callback_gate(&f.workspace, "turn.remote_creation").await;
    let host = f.open_configured(config).await;
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let (_, target) = f.create(&host, &caller).await;
    fs::write(armed, b"").unwrap();
    let crash = async {
        let (mut service, _) = gate.accept().await.unwrap();
        let (mut peer, _) = witness.accept().await.unwrap();
        service.write_all(b"X").await.unwrap();
        match peer.read(&mut [0]).await {
            Ok(0) => (),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => (),
            result => panic!("expected downstream disconnect: {result:?}"),
        }
    };
    let (rows, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(turn(&host, &caller, &target, "CRASH_DURING_BIND", 1), crash)
    })
    .await
    .expect("downstream process survived the extension");
    assert_finished(
        &rows,
        TurnOutcome::Failed,
        RemoteDeliveryState::NotDispatched,
    );
    assert_eq!(
        conversation_calls(&read_log_events(&f.log)),
        ["session/new"]
    );
    stop(&host, &caller).await;
}
