//! A standalone ACP peer registered on a core-only Host.
use minicore_ext_acp::{AcpAdapter, AcpLaunchSpec, ToolEnvironmentExclusions};
use minicore_host_core::{runtime_resources::HostResourceBuilder, *};
use minicore_host_protocol::*;
use minicore_host_runtime::model::AssistantPart;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const PEER: &str = r#"
import os, sys, json
with open(sys.argv[1] + '.spawns', 'a') as log:
    print(sys.argv[2], 'present' if 'ECHO_TEST_CANDIDATE' in os.environ else 'absent', file=log)
missing = sys.argv[2] == 'missing'
session_id = 'replacement-session' if missing else 'custom-session'
def update(payload):
    print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{
        'sessionId':session_id,'update':payload}}), flush=True)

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
        if missing and method == 'session/resume':
            print(json.dumps({'jsonrpc':'2.0','id':req['id'],'error':{
                'code':-32002,'message':'Resource not found: custom-session',
                'data':{'sessionId':'custom-session'}}}), flush=True)
            continue
        update({'sessionUpdate':'available_commands_update',
                'availableCommands':[{'name':'compact','description':'Compact context'}]})
        result = {'sessionId': session_id, 'configOptions': [
            {'id':'model', 'currentValue':'echo', 'options':[{'value':'echo'}]}]}
    elif method == 'session/prompt':
        if missing:
            assert req['params']['sessionId'] == session_id
            with open(sys.argv[1], 'a') as log:
                print(method, file=log)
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
    fn resolve_launch(
        &self,
        _: Option<&ExternalAgentConfig>,
        exclusions: &ToolEnvironmentExclusions,
    ) -> Result<AcpLaunchSpec, Fault> {
        let names = exclusions.names();
        // A changed launch fingerprint forces a downstream resume probe without
        // retiring the enclosing process extension or changing Host configuration.
        let peer = if self.log.with_extension("missing").try_exists().unwrap() {
            "missing"
        } else if self.log.with_extension("guarded").try_exists().unwrap() {
            "guarded"
        } else {
            "original"
        };
        Ok(AcpLaunchSpec {
            command: if cfg!(windows) { "python" } else { "python3" }.into(),
            args: vec![
                "-c".into(),
                PEER.into(),
                self.log.display().to_string(),
                peer.into(),
            ],
            env: ["PATH", "SystemRoot", "ECHO_TEST_CANDIDATE"]
                .into_iter()
                .filter(|key| !names.iter().any(|name| name.eq_ignore_ascii_case(key)))
                .filter_map(|key| std::env::var(key).ok().map(|value| (key.into(), value)))
                .collect(),
            profile_name: "fixture".into(),
            allow_builtin_tools: false,
        })
    }
}

// libtest writes its own banner and summary to stdout. Keep those off the RPC pipe.
const RUN_ADAPTER: &str = r#"
import json, os, socket, subprocess, sys
os.environ['ECHO_FIXTURE'] = sys.argv[2]
os.environ['ECHO_TEST_CANDIDATE'] = 'fixture-only'
trace = json.loads(sys.argv[2])[2] + '.service'
gate = trace + '.gate'
observing_prepare = False
with subprocess.Popen([sys.argv[1], '--exact', 'custom_acp_turn_on_core_only_host', '--quiet', '--nocapture'],
                      stdout=subprocess.PIPE) as child:
    with open(trace, 'a') as log:
        print(child.pid, file=log)
    for line in child.stdout:
        if line.startswith(b'{'):
            message = json.loads(line)
            # Pause the actual pre-spawn callback before Host reads it. The
            # adapter has already resolved its launch from the request snapshot.
            if message.get('method') == 'driver.env_exclusions' and os.path.exists(gate):
                with open(gate) as source:
                    port = int(source.read())
                os.unlink(gate)
                observing_prepare = True
                with socket.create_connection(('127.0.0.1', port), timeout=10) as barrier:
                    assert barrier.recv(1) == b'1'
            result = message.get('result')
            if observing_prepare and isinstance(result, dict):
                with open(trace, 'a') as log:
                    print('prepare', result.get('outcome'), file=log)
                observing_prepare = False
            if isinstance(result, dict) and result.get('outcome') == 'remote_session_not_found':
                with open(trace, 'a') as log:
                    print('remote_session_not_found', file=log)
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
    sys.exit(child.wait())
"#;

async fn serve_echo(fixture: &str) {
    let (capability, compact, log): (ExternalResumeCapability, bool, PathBuf) =
        serde_json::from_str(fixture).unwrap();
    minicore_ext_acp::serve(Echo {
        id: "custom-acp".parse().unwrap(),
        capability,
        command: compact.then_some("compact"),
        log,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn custom_acp_turn_on_core_only_host() {
    if let Ok(fixture) = std::env::var("ECHO_FIXTURE") {
        return serve_echo(&fixture).await;
    }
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

async fn start_echo(
    root: &Path,
    capability: ExternalResumeCapability,
    command: Option<&'static str>,
    supports_compaction: bool,
) -> (Arc<Host>, ConnectionHandle, SessionTarget, HostConfig) {
    let id: ExternalAgentId = "custom-acp".parse().unwrap();
    let log = root.join("sessions.log");
    let fixture = serde_json::to_string(&(capability, command.is_some(), &log)).unwrap();
    let python = if cfg!(windows) { "python" } else { "python3" };
    let builder = HostResourceBuilder::builtins().unwrap();
    let config = HostConfig {
        extensions: serde_json::from_value(serde_json::json!({"custom-acp":{"backend":{
            "kind":"process",
            "process":{"command":python, "args":["-u", "-c", RUN_ADAPTER,
                std::env::current_exe().unwrap(), fixture], "shutdown_timeout_ms":10_000},
            "grants":{"driver":true,"driver_approval":true},"required":{"driver":true}
        }}}))
        .unwrap(),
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
            supports_tools: false,
            web_search: None,
        }],
        ..HostConfig::default()
    };
    let host = Host::open_configured(root, config.clone(), |cfg| async move {
        builder.prepare(cfg).await
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let snapshot = host.extensions(&caller).unwrap();
    assert_eq!(snapshot.packages.len(), 1);
    assert_eq!(snapshot.packages[0].id.as_str(), id.as_str());
    assert_eq!(snapshot.packages[0].kind, ExtensionKind::Process);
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
    (host, connection, target, config)
}

#[tokio::test]
async fn durable_prepare_rechecks_live_exclusions_before_spawning_a_replacement() {
    use tokio::{io::AsyncWriteExt, net::TcpListener};

    let root = tempfile::tempdir().unwrap();
    let (host, connection, target, _) =
        start_echo(root.path(), ExternalResumeCapability::Durable, None, false).await;
    let caller = connection.caller();
    assert_eq!(
        turn(&host, &caller, &target, "baseline", 1).await,
        "echo: baseline"
    );
    assert!(
        matches!(host.session_info(&caller, &target).unwrap().external_continuity,
        ExternalContinuity::Confirmed { reference, .. } if reference.session_id == "custom-session")
    );
    let spawns = root.path().join("sessions.log.spawns");
    assert_eq!(
        fs::read_to_string(&spawns).unwrap().trim(),
        "original present"
    );

    // Change only the downstream launch fingerprint, keeping the service alive.
    let gate = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    fs::write(root.path().join("sessions.guarded"), b"").unwrap();
    fs::write(
        root.path().join("sessions.log.service.gate"),
        gate.local_addr().unwrap().port().to_string(),
    )
    .unwrap();
    let publish = async {
        let (mut service, _) = gate.accept().await.unwrap();
        host.exclude_tool_environment_variable("ECHO_TEST_CANDIDATE");
        service.write_all(b"1").await.unwrap();
    };
    let (rows, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(turn_rows(&host, &caller, &target, "guarded", 2), publish)
    })
    .await
    .expect("prepare did not recheck the live exclusions");
    assert!(
        matches!(&rows.last().unwrap().item, HistoryItemData::TurnFinished {
        terminal, remote_delivery: Some(RemoteDeliveryState::NotDispatched)
    } if terminal.outcome == TurnOutcome::Failed && terminal.reason.as_deref().is_some_and(|s| s.contains("environment exclusions changed"))),
        "{:?}",
        rows.last()
    );
    assert_eq!(
        fs::read_to_string(&spawns)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["original present"]
    );
    let trace = fs::read_to_string(root.path().join("sessions.log.service")).unwrap();
    assert_eq!(
        trace.lines().skip(1).collect::<Vec<_>>(),
        ["prepare failed"]
    );
    assert_eq!(
        fs::read_to_string(root.path().join("sessions.log"))
            .unwrap()
            .trim(),
        "session/new"
    );
    shutdown(&host, &caller).await;
}

#[tokio::test]
async fn missing_downstream_session_rebootstraps_within_the_same_service_and_turn() {
    let root = tempfile::tempdir().unwrap();
    let (host, connection, target, _) =
        start_echo(root.path(), ExternalResumeCapability::Durable, None, false).await;
    let caller = connection.caller();
    assert_eq!(
        turn(&host, &caller, &target, "first-context", 1).await,
        "echo: first-context"
    );
    let trace = root.path().join("sessions.log.service");
    let service = fs::read_to_string(&trace).unwrap();
    assert!(service.trim().parse::<u32>().is_ok());
    fs::write(root.path().join("sessions.missing"), b"").unwrap();
    let second = turn(&host, &caller, &target, "second-input", 2).await;
    assert!(second.contains("first-context"), "{second}");
    assert_eq!(second.matches("second-input").count(), 1, "{second}");
    assert_eq!(
        fs::read_to_string(trace)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        [service.trim(), "remote_session_not_found"]
    );
    assert_eq!(
        fs::read_to_string(root.path().join("sessions.log"))
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        [
            "session/new",
            "session/resume",
            "session/new",
            "session/prompt"
        ]
    );
    assert!(
        matches!(host.session_info(&caller, &target).unwrap().external_continuity,
        ExternalContinuity::Confirmed { reference, .. } if reference.session_id == "replacement-session")
    );
    shutdown(&host, &caller).await;
}

async fn exercise_continuity(
    capability: ExternalResumeCapability,
    command: Option<&'static str>,
    supports_compaction: bool,
) {
    let root = tempfile::tempdir().unwrap();
    let (host, connection, target, config) =
        start_echo(root.path(), capability, command, supports_compaction).await;
    let caller = connection.caller();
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
    let log = fs::read_to_string(root.path().join("sessions.log")).unwrap();
    let expected: &[&str] = match capability {
        ExternalResumeCapability::None => &["session/new", "session/new", "session/new"],
        ExternalResumeCapability::ProcessLocal => &["session/new", "session/new"],
        ExternalResumeCapability::Durable => &["session/new", "session/resume"],
    };
    assert_eq!(log.lines().collect::<Vec<_>>(), expected);
    if supports_compaction {
        assert_manual_compaction(&host, &caller, &target).await;
    }
    shutdown(&host, &caller).await;
}

async fn shutdown(host: &Arc<Host>, caller: &CallerContext) {
    host.shutdown(
        caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while host.info(caller).unwrap().lifecycle != HostLifecycle::Stopped {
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

async fn turn_rows(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
    input: &str,
    count: usize,
) -> Vec<HistoryRecordData> {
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
    tokio::time::timeout(Duration::from_secs(20), async {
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
    .unwrap()
}

async fn turn(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
    input: &str,
    count: usize,
) -> String {
    let rows = turn_rows(host, caller, target, input, count).await;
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
