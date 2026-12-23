use super::*;
use serde_json::json;
use storage::{Fixture, stop, turn};
use tokio::{io::AsyncWriteExt, net::TcpListener};

#[tokio::test]
async fn directory_validation_and_reload_preserve_active_turn() {
    let f = Fixture::new();
    let dir = f.workspace.join("config");
    fs::create_dir_all(dir.join("roles")).unwrap();
    fs::create_dir(dir.join("agents")).unwrap();
    let mut host_file = serde_json::to_value(HostConfig::default()).unwrap();
    host_file.as_object_mut().unwrap().remove("prompts");
    host_file["workspace_roots"] = json!([f.workspace]);
    host_file["providers"] = json!({"agy":{"api":"agy"}});
    host_file["models"] = json!([{"name":"agy/gemini-4-hydrogen", "provider":"agy",
        "model":"gemini-4-hydrogen", "context_window":128000, "reasoning":["auto"], "supports_tools":true}]);
    fs::write(dir.join("host.json"), host_file.to_string()).unwrap();
    support::process::write_extensions(&dir);
    fs::write(
        dir.join("roles/writer.json"),
        serde_json::to_vec(&Role::default()).unwrap(),
    )
    .unwrap();
    let gate = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let faults = f.workspace.join("fault.json");
    fs::write(
        &faults,
        json!({"session/prompt":gate.local_addr().unwrap().port()}).to_string(),
    )
    .unwrap();
    let path = dir.join("agents/writer.json");
    let options = AgyConfig {
        profile_dir: Some(f.profile.display().to_string()),
        command: Some(f.command.display().to_string()),
        env: BTreeMap::from([
            ("MOCK_AGY_LOG".into(), f.log.display().to_string()),
            ("MOCK_AGY_FAULT_FILE".into(), faults.display().to_string()),
        ]),
        ..Default::default()
    };
    let mut agent = json!({"key":"writer","name":"Writer","role":"writer","source":"agy",
        "external_agent":options, "session_defaults":{"model":"agy/gemini-4-hydrogen", "workspace":{"path":f.workspace}}});
    agent["external_agent"]["builtin_tools"] = json!("deny");
    agent["external_agent"]["args"] = json!([]);
    let mut invalid = agent.clone();
    invalid["external_agent"]["unknown_field"] = json!(true);
    let open = || {
        Host::open_directory_configured(&f.data, &dir, |cfg| async move {
            agy_builder()?.prepare(cfg).await
        })
    };
    fs::write(&path, invalid.to_string()).unwrap();
    let fault = open().await.err().expect("illegal option accepted");
    assert_eq!(fault.kind(), Some(FaultKind::AgentConfigInvalid));
    assert!(
        fault
            .message()
            .contains("invalid agy external_agent fields or types"),
        "{fault}"
    );
    fs::write(&path, agent.to_string()).unwrap();
    let host = open().await.unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let reload = || {
        host.reload(
            &caller,
            HostReloadRequest {
                operation_id: OperationId::new().unwrap(),
                expected_revision: 0,
            },
        )
    };
    fs::write(&path, invalid.to_string()).unwrap();
    let HostReloadResult::Failed {
        config_revision: 0,
        error,
    } = reload().await.unwrap()
    else {
        panic!("invalid directory reload must not publish")
    };
    assert_eq!(error.kind(), Some(FaultKind::AgentConfigInvalid));
    assert!(
        error
            .message()
            .contains("invalid agy external_agent fields or types"),
        "{error}"
    );
    assert!(!f.log.exists());
    assert!(!f.profile.join("gemini").exists());
    let [info]: [_; 1] = host.agent_infos(&caller).unwrap().try_into().unwrap();
    assert_eq!(
        serde_json::to_string(&info.config.external_agent).unwrap(),
        serde_json::to_string(&options).unwrap()
    );
    let [session]: [_; 1] = host
        .sessions(
            &caller,
            &AgentRef {
                host_id: info.host_id,
                agent_id: info.id,
            },
        )
        .unwrap()
        .try_into()
        .unwrap();
    let target = SessionTarget {
        session_id: session.id,
    };
    fs::write(&path, agent.to_string()).unwrap();
    let publish = async {
        let (mut peer, _) = gate.accept().await.unwrap();
        assert!(matches!(
            reload().await.unwrap(),
            HostReloadResult::Applied {
                config_revision: 1,
                ..
            }
        ));
        fs::write(faults, "{}").unwrap();
        peer.write_all(b"1").await.unwrap();
    };
    let (rows, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(turn(&host, &caller, &target, "IN_FLIGHT", 1), publish)
    })
    .await
    .unwrap();
    for rows in [rows, turn(&host, &caller, &target, "AFTER_RELOAD", 2).await] {
        assert!(
            matches!(&rows.last().unwrap().item, HistoryItemData::TurnFinished { terminal, remote_delivery: Some(RemoteDeliveryState::Delivered) } if terminal.outcome == TurnOutcome::Completed)
        );
    }
    let events = read_log_events(&f.log);
    assert_eq!(
        events.iter().filter(|e| e["event"] == "initialize").count(),
        2
    );
    assert_eq!(
        storage::conversation_calls(&events),
        [
            "session/new",
            "session/prompt",
            "session/resume",
            "session/prompt"
        ]
    );
    stop(&host, &caller).await;
}

#[tokio::test]
async fn agy_reasoning_requires_advertised_and_confirmed_selection() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    fs::create_dir_all(&workspace).unwrap();
    let mock_bin = write_mock_agy(root.path());
    let builder = agy_builder().unwrap();
    let mut config = agy_host_config(&workspace);
    config.models[0]
        .supported_reasoning
        .extend([ReasoningPreference::Disabled, ReasoningPreference::Ultra]);
    let host = Host::open_configured(root.path().join("host-data"), config, |cfg| async {
        builder
            .prepare_with_credentials(cfg, empty_credentials())
            .await
            .map_err(|err| Fault::new(FaultKind::HostConfigInvalid, err.to_string()))
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    for (name, env_key, reasoning, expected_fault) in [
        (
            "missing",
            Some("MOCK_AGY_NO_EFFORT"),
            ReasoningPreference::High,
            Some("did not advertise a selectable reasoning option"),
        ),
        (
            "ignored",
            Some("MOCK_AGY_IGNORE_EFFORT"),
            ReasoningPreference::High,
            Some("kept reasoning"),
        ),
        ("selected", None, ReasoningPreference::High, None),
        (
            "disabled",
            None,
            ReasoningPreference::Disabled,
            Some("does not support reasoning `disabled`"),
        ),
        (
            "ultra",
            None,
            ReasoningPreference::Ultra,
            Some("does not support reasoning `ultra`"),
        ),
        (
            "extended-disabled",
            Some("MOCK_AGY_EXTENDED_EFFORTS"),
            ReasoningPreference::Disabled,
            None,
        ),
        (
            "extended-ultra",
            Some("MOCK_AGY_EXTENDED_EFFORTS"),
            ReasoningPreference::Ultra,
            None,
        ),
        (
            "automatic",
            Some("MOCK_AGY_NO_EFFORT"),
            ReasoningPreference::Auto,
            None,
        ),
    ] {
        let log_path = root.path().join(format!("{name}.jsonl"));
        let mut config = agy_agent_config(
            &workspace,
            &mock_bin,
            &root.path().join("profile"),
            "agy/gemini-4-hydrogen",
            &log_path,
        );
        config.session_defaults.tools.clear();
        config.session_defaults.reasoning = reasoning;
        if let Some(key) = env_key {
            set_env(&mut config, key, "1");
        }
        let created = host
            .create_agent_async(
                &caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: name.into(),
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
        host.send(
            &caller,
            SendMessage::new(
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::Steer,
                    text: "Check the requested reasoning setting".into(),
                    in_reply_to: None,
                },
                target.clone(),
            ),
        )
        .unwrap();
        let turns = settled(&host, &caller, &target, 1).await;
        let prompted = read_log_events(&log_path)
            .iter()
            .any(|event| event["event"] == "session/prompt");
        if let Some(message) = expected_fault {
            assert_eq!(turns[0].outcome, Some(TurnOutcome::Failed), "{name}");
            let fault = turns[0].fault.as_ref().unwrap();
            assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
            assert!(fault.message().contains(message), "{name}: {fault}");
            assert!(
                !prompted,
                "invalid configuration must fail before prompting"
            );
        } else {
            assert_eq!(turns[0].outcome, Some(TurnOutcome::Completed), "{name}");
            assert!(prompted);
        }
    }
    stop(&host, &caller).await;
}

#[tokio::test]
async fn provider_requires_a_registered_driver_even_without_an_agent() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = agy_host_config(dir.path());
    config.providers.get_mut("agy").unwrap().api =
        ProviderApi::External("unregistered".parse().unwrap());
    let fault = agy_builder().unwrap().prepare(config).await.err().unwrap();
    assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
    assert!(fault.message().contains("unregistered"));
}
