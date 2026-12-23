use super::storage::{Fixture, stop, turn};
use super::*;
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn live_exclusions_guard_spawn_and_reuse() {
    for compact in [false, true] {
        for reuse in [false, true] {
            check_launch(compact, reuse).await;
        }
    }
}

async fn check_launch(compact: bool, reuse: bool) {
    let f = Fixture::new();
    let (host_config, gate, armed) =
        support::callback_gate(&f.workspace, "driver.env_exclusions").await;
    let prepared = agy_builder()
        .unwrap()
        .prepare_with_credentials(host_config.clone(), empty_credentials())
        .await
        .unwrap();
    let host = Host::memory_configured(prepared).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut config = agy_agent_config(
        &f.workspace,
        &f.command,
        &f.profile,
        "agy/gemini-4-hydrogen",
        &f.log,
    );
    config.session_defaults.tools.clear();
    set_env(&mut config, "PROXY_ALIAS", "$HTTPS_PROXY");
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "launch policy".into(),
                mode: StorageMode::Memory,
                config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionTarget {
        session_id: created.session_id.unwrap(),
    };
    let warm = compact || reuse;
    if warm {
        let rows = turn(&host, &caller, &target, "BASELINE", 1).await;
        assert!(
            matches!(&rows.last().unwrap().item, HistoryItemData::TurnFinished { terminal, remote_delivery: Some(RemoteDeliveryState::Delivered) } if terminal.outcome == TurnOutcome::Completed)
        );
        let events = read_log_events(&f.log);
        assert!(events.iter().any(|e| e["proxy_alias"] == true
            && e["proxy"] == true
            && e["unlisted_inherited"] == false));
    }
    if compact && !reuse {
        // Preserve the durable session but replace the entire ACP pool.
        let next = agy_builder()
            .unwrap()
            .with_environment_exclusions(host.tool_environment_exclusions())
            .prepare_with_credentials(host_config, empty_credentials())
            .await
            .unwrap();
        assert!(matches!(
            host.reload_configuration(&caller, 0, next).await.unwrap(),
            HostReloadResult::Applied { .. }
        ));
    }
    fs::write(&armed, b"").unwrap();
    let publish = async {
        let (mut service, _) = gate.accept().await.unwrap();
        host.exclude_tool_environment_variable("HTTPS_PROXY");
        service.write_all(b"1").await.unwrap();
    };
    let run = async {
        if compact {
            host.session_compact(
                &caller,
                CompactRequest {
                    target: target.clone(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap();
            let activity = compaction::finished(&host, &caller, &target).await;
            assert!(matches!(
                activity.state,
                CompactionState::Finished {
                    result: CompactionOutcome::Failed { fault }
                } if fault.message().contains("environment exclusions changed")
            ));
        } else {
            let rows = turn(&host, &caller, &target, "BLOCKED", usize::from(warm) + 1).await;
            assert!(
                matches!(&rows.last().unwrap().item, HistoryItemData::TurnFinished { terminal, remote_delivery: Some(RemoteDeliveryState::NotDispatched) } if terminal.outcome == TurnOutcome::Failed && terminal.reason.as_deref().is_some_and(|s| s.contains("environment exclusions changed")))
            );
        }
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(publish, run);
    })
    .await
    .unwrap();
    assert!(
        host.tool_environment_exclusions()
            .names()
            .iter()
            .any(|key| key == "HTTPS_PROXY")
    );
    let events = read_log_events(&f.log);
    for method in ["initialize", "session/prompt"] {
        assert_eq!(
            events.iter().filter(|e| e["event"] == method).count(),
            usize::from(warm)
        );
    }
    stop(&host, &caller).await;
}
