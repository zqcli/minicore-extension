//! AGY wire, configuration fingerprint and Host storage baselines.
mod agy {
    fn base_config() -> AgentConfig {
        let mut value = AgentConfig::default();
        value.session_defaults.model = "test/model".parse().unwrap();
        value
    }

    use minicore_host_core::{
        AgentInfo, Host, HostConfig,
        extensions::ExternalAgentDriver,
        storage::{AgentConfiguration, DataRoot, HistoryEntry, configuration_fingerprint},
    };
    use minicore_host_protocol::*;
    use serde_json::json;
    use std::{fs, path::Path, time::Duration};

    const SHUFFLED: &str = r#"{
    "agent":"writer", "builtin_tools":"allow", "include_default_customizations":true,
    "auth_method":"oauth-personal", "env":{"Z":"$LAST","A":"$FIRST"},
    "args":["--verbose","--debug"], "command":"agy", "app_data_dir":"app", "profile_dir":"profile"
}"#;

    fn normalized(json: &str) -> ExternalAgentConfig {
        let raw = serde_json::from_str(json).unwrap();
        minicore_ext_agy::agy_driver()
            .normalize_config(Some(&raw))
            .unwrap()
            .unwrap()
    }
    fn agy(options: Option<&str>) -> AgentConfig {
        AgentConfig {
            source: AgentSource::External("agy".parse().unwrap()),
            external_agent: options.map(normalized).map(Box::new),
            ..base_config()
        }
    }

    #[test]
    fn external_agent_bytes() {
        assert_eq!(
            minicore_ext_agy::agy_driver().resume_domain_policy(),
            minicore_host_core::extensions::ExternalResumeDomain::Unscoped
        );
        let canonical = concat!(
            r#"{"profile_dir":"profile","app_data_dir":"app","command":"agy","args":["--verbose","--debug"],"#,
            r#""env":{"A":"$FIRST","Z":"$LAST"},"auth_method":"oauth-personal","#,
            r#""include_default_customizations":true,"builtin_tools":"allow","agent":"writer"}"#,
        );
        for input in [SHUFFLED, canonical] {
            let options: ExternalAgentConfig = normalized(input);
            assert_eq!(serde_json::to_string(&options).unwrap(), canonical);
        }
        let explicit = r#"{"profile_dir":null,"app_data_dir":null,"command":null,"args":[],"env":{},"auth_method":null,"include_default_customizations":false,"builtin_tools":"deny","agent":null}"#;
        let defaults = ExternalAgentConfig::default();
        assert_eq!(normalized(explicit), defaults);
        assert_eq!(serde_json::to_string(&defaults).unwrap(), "{}");
        let absent = serde_json::to_value(agy(None)).unwrap();
        assert!(absent.get("external_agent").is_none());
        assert_eq!(
            serde_json::to_value(agy(Some(explicit))).unwrap()["external_agent"],
            json!({})
        );
    }

    #[test]
    fn recovery_scope_contains_only_launch_directories() {
        let driver = minicore_ext_agy::agy_driver();
        let exclusions = Default::default();
        let dirs = normalized(r#"{"profile_dir":"profile","app_data_dir":"app"}"#);
        assert_eq!(
            driver
                .recovery_scope(Some(&normalized(SHUFFLED)), &exclusions)
                .unwrap(),
            driver.recovery_scope(Some(&dirs), &exclusions).unwrap()
        );
        let tmp = tempfile::tempdir().unwrap();
        let config =
            normalized(&json!({"profile_dir":tmp.path(),"app_data_dir":"app"}).to_string());
        let launch = minicore_ext_agy::resolve_agy_launch(Some(&config), &exclusions).unwrap();
        let scope = || {
            driver
                .recovery_scope(Some(&config), &exclusions)
                .unwrap()
                .unwrap()
        };
        let initial = scope();
        let data = launch.gemini_dir.join(launch.app_data_dir);
        fs::create_dir_all(&data).unwrap();
        assert_eq!(Path::new(&initial), data.canonicalize().unwrap());
        assert_eq!(scope(), initial);
        #[cfg(unix)]
        {
            fs::rename(&data, tmp.path().join("other")).unwrap();
            std::os::unix::fs::symlink(tmp.path().join("other"), &data).unwrap();
            assert_ne!(scope(), initial);
        }
        for arg in ["--gemini-dir", "--app-data-dir=other", "--profile-dir"] {
            let raw = serde_json::from_value(json!({"args":[arg]})).unwrap();
            assert!(driver.normalize_config(Some(&raw)).is_err());
        }
    }

    const WRITER_FINGERPRINT: &str =
        "a4bd76ae900495df42b4b12713148cde894cd3281f3b872be486953c314ad72d";

    #[test]
    fn configuration_fingerprints() {
        let name = "Writer";
        for (config, direct, named) in [
            (
                base_config(),
                "a2a127c6ec42231c50c458bf5aed19967a3e048940c2a6f9b74cd5364d686188",
                "fc67efa89b63ce5523f96bda34fac6a15771a99d7fe65c638ff74335960857ed",
            ),
            (
                agy(None),
                "43b3b0e101b308642cad85abdaa9dba12de7af123b82c7cf2321b62849f65683",
                "2fd61ad35b16cdea3182f4dc0c8f5b0b9215264e4a5a8acaa87456bea70d31a5",
            ),
            (
                agy(Some("{}")),
                "4f552911c73836ee4626182f29b1ebcbb33b7af681f27659a0319e12045d7784",
                "fd7077ea3904a8dfafe69a58a1c3aaee72a5c64c04ac441a0114f85d7ba7aced",
            ),
            (
                agy(Some(r#"{"command":"agy"}"#)),
                "e17cae3c1004f630e826b9784772ad653834eab30fe6f67cc3514526a380b2cf",
                "8a976d532061a8e31d79b9922221c7cfe0f158104c4ac3ec0d3babb0a758ed19",
            ),
            (
                agy(Some(SHUFFLED)),
                "60957101f52370e312a89e3f6a5e1e2c4df2d7343ebf9f5345308744ea3cae13",
                WRITER_FINGERPRINT,
            ),
        ] {
            assert_eq!(configuration_fingerprint(&config).unwrap(), direct);
            assert_eq!(configuration_fingerprint(&(&name, &config)).unwrap(), named);
        }
    }

    #[test]
    fn external_agent_patch_semantics() {
        let agent = agy(Some(SHUFFLED));
        let session = SessionConfig::from_agent(&agent, &SessionOverrides::default()).unwrap();
        for (wire, expected) in [
            ("{}", agent.external_agent.clone()),
            (r#"{"external_agent":null}"#, None),
            (
                r#"{"external_agent":{"command":"new"}}"#,
                agy(Some(r#"{"command":"new"}"#)).external_agent,
            ),
        ] {
            let a: AgentConfigPatch = serde_json::from_str(wire).unwrap();
            let s: SessionConfigPatch = serde_json::from_str(wire).unwrap();
            assert_eq!(serde_json::to_string(&a).unwrap(), wire);
            assert_eq!(serde_json::to_string(&s).unwrap(), wire);
            assert_eq!(agent.apply_patch(&a).unwrap().external_agent, expected);
            assert_eq!(session.apply_patch(&s).unwrap().external_agent, expected);
        }
        let legacy = r#"{"harness":{}}"#;
        assert!(serde_json::from_str::<AgentConfigPatch>(legacy).is_err());
        assert!(serde_json::from_str::<SessionConfigPatch>(legacy).is_err());
    }

    #[test]
    fn source_and_provider_wire_names() {
        for (source, wire) in [
            (AgentSource::Native, r#""native""#),
            (AgentSource::External("agy".parse().unwrap()), r#""agy""#),
        ] {
            assert_eq!(serde_json::to_string(&source).unwrap(), wire);
            assert_eq!(serde_json::from_str::<AgentSource>(wire).unwrap(), source);
        }
        for (api, wire) in [
            (ProviderApi::External("agy".parse().unwrap()), r#""agy""#),
            (ProviderApi::ChatCompletions, r#""chat_completions""#),
            (ProviderApi::Responses, r#""responses""#),
        ] {
            assert_eq!(serde_json::to_string(&api).unwrap(), wire);
            assert_eq!(serde_json::from_str::<ProviderApi>(wire).unwrap(), api);
        }
    }

    async fn boot(data: &Path, config: &Path) -> (AgentInfo, SessionId) {
        let host = Host::open_directory_configured(data, config, |cfg| async move {
            minicore_host::default_host_builder()?
                .with_extension(minicore_ext_agy::AgyPackage)?
                .prepare(cfg)
                .await
        })
        .await
        .unwrap();
        let connection = host.connect().unwrap();
        let caller = connection.caller();
        let extensions = host.extensions(&caller).unwrap();
        assert_eq!(extensions.packages.len(), 1);
        let package = &extensions.packages[0];
        assert_eq!(package.id.as_str(), "agy");
        assert_eq!(package.kind, ExtensionKind::Builtin);
        assert_eq!(package.health, ExtensionHealthState::Ready);
        assert!(package.enabled);
        assert_eq!(
            package.external_agent,
            Some(ExternalAgentCapabilityDescription {
                id: "agy".parse().unwrap(),
                supports_compaction: true,
                resume_capability: ExternalResumeCapability::Durable,
                structured_history_replay: false,
                chunked_history_import: false,
                separate_session_prepare: false,
            })
        );
        let [info]: [AgentInfo; 1] = host.agent_infos(&caller).unwrap().try_into().unwrap();
        let [session]: [_; 1] = host
            .sessions(
                &caller,
                &AgentRef {
                    host_id: info.host_id.clone(),
                    agent_id: info.id.clone(),
                },
            )
            .unwrap()
            .try_into()
            .unwrap();
        host.shutdown(
            &caller,
            HostShutdownRequest {
                operation_id: OperationId::new().unwrap(),
                strategy: HostShutdownStrategy::Force,
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while host.info(&caller).unwrap().lifecycle != HostLifecycle::Stopped {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        (info, session.id)
    }

    #[tokio::test]
    async fn directory_restart_preserves_file_revision_and_reads_v3_external_history() {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join("config");
        let data = temp.path().join("data");
        fs::create_dir_all(config.join("roles")).unwrap();
        fs::create_dir(config.join("agents")).unwrap();
        let mut host = serde_json::to_value(HostConfig::default()).unwrap();
        let host_obj = host.as_object_mut().unwrap();
        host_obj.remove("prompts");
        host_obj.insert("providers".into(), json!({"agy": {"api": "agy"}}));
        host_obj.insert(
            "models".into(),
            json!([{
                "name": "test/model",
                "provider": "agy",
                "model": "test",
                "context_window": 128000,
                "reasoning": ["auto"],
                "supports_tools": true
            }]),
        );
        fs::write(config.join("host.json"), host.to_string()).unwrap();
        fs::write(
            config.join("roles/writer.json"),
            serde_json::to_vec(&Role::default()).unwrap(),
        )
        .unwrap();
        let file = json!({"key":"writer","name":"Writer","role":"writer","source":"agy",
        "external_agent":serde_json::from_str::<serde_json::Value>(SHUFFLED).unwrap(),
        "session_defaults":base_config().session_defaults});
        fs::write(config.join("agents/writer.json"), file.to_string()).unwrap();
        let (initial, id) = boot(&data, &config).await;
        assert_eq!(initial.config_revision, 0);

        // Reopen the Host's own metadata alongside a compaction history entry.
        let dir = data.join("sessions").join(id.as_str());
        let metadata: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.join("session.json")).unwrap()).unwrap();
        assert_eq!(metadata["schema_version"], 4);
        let fields = &metadata["data"];
        assert_eq!(fields["origin"], json!({"kind":"user"}));
        assert!(fields["binding_revision"].is_u64());
        assert_eq!(fields["external_continuity"], json!({"kind":"none"}));
        assert!(fields["prompt_inheritance"].is_object());
        let record = json!({"schema_version":3,"session_id":id,"position":0,"recorded_at":Timestamp::now(),
        "entry":{"kind":"external_compaction","data":{"compaction":{"compaction_id":"compact-1","summary":"kept"}}}});
        fs::write(dir.join("history.jsonl"), format!("{record}\n")).unwrap();

        let (reopened, reopened_id) = boot(&data, &config).await;
        assert_eq!(reopened.id, initial.id);
        assert_eq!(reopened.config_revision, 0);
        assert_eq!(reopened_id, id);
        let root = DataRoot::acquire(data).unwrap();
        let host = root.host(initial.host_id);
        let agent = host.agent(initial.id, StorageMode::Persistent);
        let saved = agent.load().unwrap().data;
        assert_eq!(saved.config_revision, 0);
        assert_eq!(
            saved.configuration,
            AgentConfiguration::File {
                key: "writer".into(),
                fingerprint: WRITER_FINGERPRINT.into()
            }
        );
        let session = host.session(id, StorageMode::Persistent);
        let reopened = session.load().unwrap().data;
        assert_eq!(fields["binding_revision"], reopened.binding_revision);
        assert_eq!(reopened.external_continuity, ExternalContinuity::None {});
        assert_eq!(
            fields["prompt_inheritance"],
            serde_json::to_value(reopened.prompt_inheritance).unwrap()
        );
        let history = session.read_history().unwrap();
        assert_eq!(history.records.len(), 1);
        assert_eq!(
            history.records[0].entry,
            HistoryEntry::ExternalCompaction {
                compaction: ExternalCompaction {
                    compaction_id: "compact-1".into(),
                    summary: Some("kept".into()),
                    context_tokens: None
                }
            }
        );
    }
}
