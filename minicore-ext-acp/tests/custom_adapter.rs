//! A standalone ACP peer registered on a core-only Host.
use minicore_ext_acp::{AcpAdapter, AcpDriver, AcpLaunchSpec};
use minicore_host_core::{extensions::*, runtime_resources::HostResourceBuilder, *};
use minicore_host_protocol::*;
use minicore_host_runtime::model::AssistantPart;
use std::{path::PathBuf, sync::Arc, time::Duration};

const PEER: &str = r#"
import sys, json
def update(payload):
    print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{
        'sessionId':'custom-session','update':payload}}), flush=True)

for line in sys.stdin:
    req = json.loads(line)
    method = req['method']
    if method == 'initialize':
        result = {'protocolVersion': 1, 'agentCapabilities': {}}
    elif method in ('session/new', 'session/resume'):
        assert '_meta' not in req['params']
        if method == 'session/resume':
            assert req['params']['sessionId'] == 'custom-session'
        with open(sys.argv[1], 'a') as log:
            print(method, file=log)
        update({'sessionUpdate':'available_commands_update',
                'availableCommands':[{'name':'compact','description':'Compact context'}]})
        result = {'sessionId': 'custom-session', 'configOptions': [
            {'id':'model', 'currentValue':'echo', 'options':[{'value':'echo'}]}]}
    elif method == 'session/prompt':
        text = req['params']['prompt'][0]['text']
        if text == '/compact':
            update({'sessionUpdate':'compaction_update','compactionId':'echo-1','status':'completed'})
        else:
            update({'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'echo: '+text}})
        result = {'stopReason':'end_turn'}
    elif method == 'session/close':
        result = {}
    else:
        raise ValueError(method)
    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}), flush=True)
"#;

#[derive(Clone)]
struct Echo {
    id: ExternalAgentId,
    capability: ExternalResumeCapability,
    command: Option<&'static str>,
    log: PathBuf,
}
impl AcpAdapter for Echo {
    fn id(&self) -> &ExternalAgentId {
        &self.id
    }
    fn resume_capability(&self) -> ExternalResumeCapability {
        self.capability
    }
    fn compact_command(&self) -> Option<&str> {
        self.command
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        Ok(raw.cloned())
    }
    fn classify_config_change(
        &self,
        _: Option<&ExternalAgentConfig>,
        _: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect {
        ExternalConfigChangeEffect::InvalidateRemote
    }
    fn resolve_launch(
        &self,
        _: Option<&ExternalAgentConfig>,
        exclusions: &ToolEnvironmentExclusions,
    ) -> Result<AcpLaunchSpec, Fault> {
        let names = exclusions.names();
        Ok(AcpLaunchSpec {
            command: if cfg!(windows) { "python" } else { "python3" }.into(),
            args: vec!["-c".into(), PEER.into(), self.log.display().to_string()],
            env: ["PATH", "SystemRoot"]
                .into_iter()
                .filter(|key| !names.iter().any(|name| name.eq_ignore_ascii_case(key)))
                .filter_map(|key| std::env::var(key).ok().map(|value| (key.into(), value)))
                .collect(),
            profile_name: "fixture".into(),
            allow_builtin_tools: false,
        })
    }
}
impl ExtensionPackage for Echo {
    fn id(&self) -> ExtensionId {
        self.id.clone().try_into().unwrap()
    }
    fn register(&self, registrar: &mut ExtensionRegistrar) -> Result<(), Fault> {
        registrar.register_driver(Arc::new(AcpDriver::new(Arc::new(self.clone()))))
    }
}

#[tokio::test]
async fn custom_acp_turn_on_core_only_host() {
    for capability in [
        ExternalResumeCapability::None,
        ExternalResumeCapability::ProcessLocal,
        ExternalResumeCapability::Durable,
    ] {
        exercise_continuity(capability, None, false).await;
    }
}

#[tokio::test]
async fn manual_compaction_requires_durable_resume() {
    for (capability, supported) in [
        (ExternalResumeCapability::None, false),
        (ExternalResumeCapability::ProcessLocal, false),
        (ExternalResumeCapability::Durable, true),
    ] {
        exercise_continuity(capability, Some("compact"), supported).await;
    }
}

async fn exercise_continuity(
    capability: ExternalResumeCapability,
    command: Option<&'static str>,
    supports_compaction: bool,
) {
    let root = tempfile::tempdir().unwrap();
    let id: ExternalAgentId = "custom-acp".parse().unwrap();
    let echo = Echo {
        id: id.clone(),
        capability,
        command,
        log: root.path().join("sessions.log"),
    };
    let builder = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(echo.clone())
        .unwrap();
    let config = HostConfig {
        providers: [(
            "custom".into(),
            ProviderSettings {
                api: ProviderApi::External(id.clone()),
                baseurl: String::new(),
                api_key_env: String::new(),
                request_timeout_ms: None,
                network: None,
                headers: vec![],
                stream: None,
            },
        )]
        .into(),
        models: vec![ModelSettings {
            model: "custom/echo".parse().unwrap(),
            provider: "custom".into(),
            provider_model: "echo".into(),
            stream: None,
            context_window: 128000,
            supported_reasoning: vec![ReasoningPreference::Auto],
            default_reasoning: None,
            supports_tools: true,
            web_search: None,
        }],
        ..HostConfig::default()
    };
    let host = Host::open_configured(root.path(), config.clone(), |cfg| async move {
        builder.prepare(cfg).await
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let snapshot = host.extensions(&caller).unwrap();
    assert_eq!(snapshot.packages.len(), 1);
    assert_eq!(snapshot.packages[0].id.as_str(), id.as_str());
    assert_eq!(
        snapshot.packages[0].external_agent,
        Some(ExternalAgentCapabilityDescription {
            id: id.clone(),
            supports_compaction,
            resume_capability: capability,
            structured_history_replay: false,
            chunked_history_import: false,
            separate_session_prepare: true,
        })
    );
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "echo".into(),
                mode: StorageMode::Memory,
                config: AgentConfig {
                    source: AgentSource::External(id),
                    session_defaults: SessionDefaults {
                        model: "custom/echo".parse().unwrap(),
                        tools: vec![],
                        ..Default::default()
                    },
                    ..Default::default()
                },
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionTarget {
        session_id: created.session_id.unwrap(),
    };
    assert_eq!(
        turn(&host, &caller, &target, "hello", 1).await,
        "echo: hello"
    );
    let second = turn(&host, &caller, &target, "second", 2).await;
    if capability == ExternalResumeCapability::None {
        assert!(
            second.contains("hello") && second.contains("second"),
            "{second}"
        );
    } else {
        assert_eq!(second, "echo: second");
    }

    // A fresh builder replaces the driver and its entire ACP child pool.
    let next = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(echo.clone())
        .unwrap()
        .with_environment_exclusions(host.tool_environment_exclusions())
        .prepare(config)
        .await
        .unwrap();
    assert!(matches!(
        host.reload_configuration(&caller, 0, next).await.unwrap(),
        HostReloadResult::Applied { .. }
    ));
    let third = turn(&host, &caller, &target, "third", 3).await;
    if capability == ExternalResumeCapability::Durable {
        assert_eq!(third, "echo: third");
    } else {
        assert!(
            third.contains("hello") && third.contains("second") && third.contains("third"),
            "{third}"
        );
    }
    let log = std::fs::read_to_string(&echo.log).unwrap();
    let expected: &[&str] = match capability {
        ExternalResumeCapability::None => &["session/new", "session/new", "session/new"],
        ExternalResumeCapability::ProcessLocal => &["session/new", "session/new"],
        ExternalResumeCapability::Durable => &["session/new", "session/resume"],
    };
    assert_eq!(log.lines().collect::<Vec<_>>(), expected);
    if supports_compaction {
        assert_manual_compaction(&host, &caller, &target).await;
    }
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
}

async fn assert_manual_compaction(host: &Host, caller: &CallerContext, target: &SessionTarget) {
    let mut states = host.session_states(caller, target).unwrap();
    host.session_compact(
        caller,
        CompactRequest {
            target: target.clone(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = states.snapshot().unwrap().data;
            if state
                .owned_work
                .compaction
                .as_ref()
                .is_none_or(|work| work.state.finished())
                && let Some(activity) = host
                    .session_context(caller, target)
                    .await
                    .unwrap()
                    .data
                    .compaction
                && activity.state.finished()
            {
                break activity.state;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("manual compaction must settle");
    let CompactionState::Finished {
        result: CompactionOutcome::ExternalCompacted { compaction },
    } = state
    else {
        panic!("unexpected compaction state: {state:?}");
    };
    assert_eq!(compaction.compaction_id, "echo-1");
}

async fn turn(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
    input: &str,
    count: usize,
) -> String {
    let mut states = host.session_states(caller, target).unwrap();
    host.send(
        caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: input.into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    let rows = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let state = states.snapshot().unwrap().data;
            let rows = host
                .history_read(
                    caller,
                    target,
                    &HistoryReadRequest {
                        cursor: None,
                        limit: 100,
                        direction: HistoryDirection::Forward,
                    },
                )
                .await
                .unwrap()
                .data
                .items;
            if state.active_turn_id.is_none()
                && rows
                    .iter()
                    .filter(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
                    .count()
                    == count
            {
                break rows;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let terminal_row = rows.last().unwrap();
    let HistoryItemData::TurnFinished {
        terminal,
        remote_delivery,
    } = &terminal_row.item
    else {
        panic!("missing terminal record: {terminal_row:?}")
    };
    assert_eq!(
        *remote_delivery,
        Some(RemoteDeliveryState::Delivered),
        "{terminal:?}"
    );
    assert_eq!(
        terminal.outcome,
        TurnOutcome::Completed,
        "{:?}",
        terminal.reason
    );
    let text = rows
        .iter()
        .filter(|row| row.turn_id == terminal_row.turn_id)
        .find_map(|row| match &row.item {
            HistoryItemData::Assistant { response } => {
                response.content.iter().find_map(|part| match part {
                    AssistantPart::Text(text) => Some(text.as_ref().to_owned()),
                    _ => None,
                })
            }
            _ => None,
        });
    text.expect("assistant reply")
}
