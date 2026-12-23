use super::*;
use serde_json::json;
use std::sync::Arc;
#[path = "recovery.rs"]
mod recovery;

pub(super) struct Fixture {
    _root: tempfile::TempDir,
    pub(super) data: PathBuf,
    pub(super) workspace: PathBuf,
    pub(super) profile: PathBuf,
    pub(super) command: PathBuf,
    pub(super) log: PathBuf,
    fault_file: PathBuf,
}

impl Fixture {
    pub(super) fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("workspace");
        let profile = root.path().join("agy-profile");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(&profile).unwrap();
        Self {
            data: root.path().join("host-data"),
            command: write_mock_agy(root.path()),
            log: root.path().join("acp.jsonl"),
            fault_file: root.path().join("fault.json"),
            workspace,
            profile,
            _root: root,
        }
    }

    fn inject(&self, faults: Value) {
        fs::write(&self.fault_file, serde_json::to_vec(&faults).unwrap()).unwrap();
    }

    async fn connect(&self) -> (Arc<Host>, ConnectionHandle) {
        let host = self.open().await;
        let connection = host.connect().unwrap();
        (host, connection)
    }

    pub(super) async fn open(&self) -> Arc<Host> {
        let mut config = agy_host_config(&self.workspace);
        let mut alternate = config.models[0].clone();
        alternate.model = "agy/claude-opus-5-5".parse().unwrap();
        alternate.provider_model = "claude-opus-5-5".into();
        config.models.push(alternate);
        self.open_configured(config).await
    }

    async fn open_configured(&self, config: HostConfig) -> Arc<Host> {
        let builder = agy_builder().unwrap();
        Host::open_configured(&self.data, config, |config| async {
            builder
                .prepare_with_credentials(config, empty_credentials())
                .await
                .map_err(|error| Fault::new(FaultKind::HostConfigInvalid, error.to_string()))
        })
        .await
        .unwrap()
    }

    async fn create(&self, host: &Arc<Host>, caller: &CallerContext) -> (AgentId, SessionTarget) {
        self.create_with_timeout(host, caller, ExecutionSettings::default().model_timeout_ms)
            .await
    }

    async fn create_with_timeout(
        &self,
        host: &Arc<Host>,
        caller: &CallerContext,
        model_timeout_ms: u64,
    ) -> (AgentId, SessionTarget) {
        let mut config = agy_agent_config(
            &self.workspace,
            &self.command,
            &self.profile,
            "agy/gemini-4-hydrogen",
            &self.log,
        );
        config.session_defaults.reasoning = ReasoningPreference::High;
        config.session_defaults.execution.model_timeout_ms = model_timeout_ms;
        let mut options: AgyConfig =
            serde_json::from_value(serde_json::to_value(&config.external_agent).unwrap()).unwrap();
        options.prompt_idle_timeout_ms = Some(1_000);
        options.env.insert(
            "MOCK_AGY_FAULT_FILE".into(),
            self.fault_file.display().to_string(),
        );
        config.external_agent = Some(Box::new(options.canonical().unwrap()));
        let created = host
            .create_agent_async(
                caller,
                AgentCreate {
                    operation_id: OperationId::new().unwrap(),
                    name: "persistent ACP".into(),
                    mode: StorageMode::Persistent,
                    config,
                    initial_message: None,
                },
            )
            .await
            .unwrap();
        (
            created.agent_id.unwrap(),
            created.session_id.unwrap().into(),
        )
    }

    pub(super) fn session_path(&self, target: &SessionTarget) -> PathBuf {
        self.data.join("sessions").join(target.session_id.as_str())
    }
}

pub(super) async fn stop(host: &Arc<Host>, caller: &CallerContext) {
    let mut events = host
        .events_subscribe(
            caller,
            SubscribeRequest {
                scope: SubscriptionScope::Host {
                    host_id: host.info(caller).unwrap().host_id,
                },
                categories: [EventCategory::State].into_iter().collect(),
            },
        )
        .unwrap();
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
            events.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
}

pub(super) async fn turn(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
    text: &str,
    count: usize,
) -> Vec<HistoryRecordData> {
    let mut states = host.session_states(caller, target).unwrap();
    host.send(
        caller,
        SendMessage::new(
            MessageInput {
                message_id: MessageId::new().unwrap(),
                mode: MessageMode::FollowUp,
                text: text.into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = crate::support::all_history(host, caller, target)
                .await
                .unwrap();
            if states.snapshot().unwrap().data.active_turn_id.is_none()
                && rows
                    .iter()
                    .filter(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
                    .count()
                    >= count
            {
                return rows;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn agy_storage_reuses_host_history_and_keeps_memory_sessions_off_disk() {
    let fixture = Fixture::new();
    let (host, connection) = fixture.connect().await;
    let caller = connection.caller();
    let (agent_id, persistent) = fixture.create(&host, &caller).await;
    turn(&host, &caller, &persistent, "PERSISTENT_CONTEXT", 1).await;
    let memory = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: AgentRef {
                    host_id: host.info(&caller).unwrap().host_id,
                    agent_id,
                },
                mode: Some(StorageMode::Memory),
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let memory = SessionTarget {
        session_id: memory.session_id.unwrap(),
    };
    turn(&host, &caller, &memory, "MEMORY_BODY_MUST_NOT_BE_SAVED", 1).await;
    let saved = turn(&host, &caller, &persistent, "BACK_TO_PERSISTENT", 2).await;
    turn(&host, &caller, &memory, "MEMORY_FOLLOWUP", 2).await;
    assert!(!fixture.session_path(&memory).exists());
    assert!(
        fixture
            .session_path(&persistent)
            .join("history.jsonl")
            .is_file()
    );
    stop(&host, &caller).await;
    let record: Value = serde_json::from_slice(
        &fs::read(fixture.session_path(&persistent).join("session.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        record["data"]["external_continuity"]["reference"]["session_id"],
        "acp-sess-1"
    );
    let usage = fs::read_to_string(fixture.data.join("usage/index.json")).unwrap();
    assert!(!usage.contains("MEMORY_BODY_MUST_NOT_BE_SAVED"));
    assert!(!usage.contains("MEMORY_FOLLOWUP"));

    let (reopened, connection) = fixture.connect().await;
    let caller = connection.caller();
    assert!(reopened.session_info(&caller, &memory).is_err());
    let restored = crate::support::all_history(&reopened, &caller, &persistent)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&restored).unwrap(),
        serde_json::to_value(&saved).unwrap()
    );
    let next = turn(&reopened, &caller, &persistent, "AFTER_HOST_RESTART", 3).await;
    assert_eq!(
        serde_json::to_value(&next[..saved.len()]).unwrap(),
        serde_json::to_value(&saved).unwrap()
    );
    assert!(
        matches!(&next.last().unwrap().item, HistoryItemData::TurnFinished { terminal, remote_delivery: Some(RemoteDeliveryState::Delivered) } if terminal.outcome == TurnOutcome::Completed)
    );
    let events = read_log_events(&fixture.log);
    assert_eq!(
        prompt_ids(&events),
        [
            "acp-sess-1",
            "acp-sess-2",
            "acp-sess-1",
            "acp-sess-2",
            "acp-sess-1"
        ]
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["event"] == "session/new")
            .count(),
        2
    );
    let resumed: Vec<_> = events
        .iter()
        .filter(|event| event["event"] == "session/resume")
        .collect();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0]["sessionId"], "acp-sess-1");
    stop(&reopened, &caller).await;
}

const INTERRUPTED: &str = "DISCONNECT_AFTER_DISPATCH";
const IDLE: &str = "IDLE_AFTER_DISPATCH";

fn prompt_ids(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .filter(|e| e["event"] == "session/prompt")
        .map(|e| e["sessionId"].as_str().unwrap())
        .collect()
}

async fn turn_fault(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
    rows: &[HistoryRecordData],
) -> Fault {
    let id = rows.last().unwrap().turn_id.as_ref().unwrap();
    let snapshot = host.turn_result_snapshot(caller, target, id).await.unwrap();
    snapshot.info().unwrap().fault.clone().unwrap()
}

pub(super) fn conversation_calls(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| match event["event"].as_str()? {
            "session/new" => Some("session/new"),
            method @ ("session/resume" | "session/prompt" | "session/set_config_option") => {
                assert_eq!(event["sessionId"], "acp-sess-1");
                (method != "session/set_config_option").then_some(method)
            }
            _ => None,
        })
        .collect()
}

fn assert_finished(
    rows: &[HistoryRecordData],
    outcome: TurnOutcome,
    delivery: RemoteDeliveryState,
) -> Option<&str> {
    let last = &rows.last().unwrap().item;
    let HistoryItemData::TurnFinished {
        terminal,
        remote_delivery,
    } = last
    else {
        panic!("expected terminal record, got {last:?}");
    };
    assert_eq!(terminal.outcome, outcome, "{last:?}");
    assert_eq!(*remote_delivery, Some(delivery));
    terminal.reason.as_deref()
}

async fn check_resume(first: &str, restart: bool, fault: Option<&Value>) {
    use RemoteDeliveryState::{Delivered, NotDispatched, UncertainOrInterrupted};
    use TurnOutcome::{Completed, Failed};

    let fixture = Fixture::new();
    let (host, connection) = fixture.connect().await;
    let caller = connection.caller();
    let (_, target) = if first == IDLE {
        // The prompt's 1s inactivity budget must outlive this shorter Host budget.
        fixture.create_with_timeout(&host, &caller, 500).await
    } else {
        fixture.create(&host, &caller).await
    };
    let saved = turn(&host, &caller, &target, first, 1).await;
    if matches!(first, INTERRUPTED | IDLE) {
        let reason = assert_finished(&saved, Failed, UncertainOrInterrupted);
        assert_eq!(
            turn_fault(&host, &caller, &target, &saved).await.code(),
            4211
        );
        if first == IDLE {
            assert!(reason.unwrap().contains("idle timeout after 1000ms"));
        }
    } else {
        assert_finished(&saved, Completed, Delivered);
    }

    if let Some(error) = fault {
        fixture.inject(json!({"session/resume": error}));
    }
    let (host, connection) = if restart {
        stop(&host, &caller).await;
        fixture.connect().await
    } else {
        (host, connection)
    };
    let caller = connection.caller();
    let followup = "CONTINUE_ORIGINAL_SESSION";
    let next = turn(&host, &caller, &target, followup, 2).await;
    assert_eq!(
        serde_json::to_value(&next[..saved.len()]).unwrap(),
        serde_json::to_value(&saved).unwrap()
    );
    if let Some(error) = fault {
        let reason = assert_finished(&next, Failed, NotDispatched).unwrap();
        let actual = turn_fault(&host, &caller, &target, &next).await;
        let expected = if error == "wrong_id" {
            assert_eq!(actual.code(), 4211);
            "different conversation"
        } else {
            assert_eq!(actual.code(), 4299);
            let message = error["message"].as_str().unwrap();
            assert_eq!(actual.message(), format!("[ext:agy] {message}"));
            message
        };
        assert!(reason.contains(expected), "{reason}");
    } else {
        assert_finished(&next, Completed, Delivered);
    }
    stop(&host, &caller).await;

    let events = read_log_events(&fixture.log);
    let mut expected = vec!["session/new", "session/prompt", "session/resume"];
    if fault.is_none() {
        expected.push("session/prompt");
    }
    assert_eq!(conversation_calls(&events), expected);
    let mut prompts = events
        .iter()
        .filter(|event| event["event"] == "session/prompt")
        .map(|event| event["text"].as_str().unwrap());
    assert_eq!(prompts.next().unwrap().matches(first).count(), 1);
    if let Some(text) = prompts.next() {
        assert_eq!(text.matches(followup).count(), 1);
        assert!(!text.contains(first));
    }
    if first != INTERRUPTED && first != IDLE {
        let record: Value = serde_json::from_slice(
            &fs::read(fixture.session_path(&target).join("session.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            record["data"]["external_continuity"]["reference"]["session_id"],
            "acp-sess-1"
        );
    }
}

#[tokio::test]
async fn agy_model_a_b_a_keeps_one_conversation() {
    let fixture = Fixture::new();
    let (host, connection) = fixture.connect().await;
    let caller = connection.caller();
    let (_, target) = fixture.create(&host, &caller).await;
    let models = ["gemini-4-hydrogen", "claude-opus-5-5", "gemini-4-hydrogen"];
    for (index, model) in models.into_iter().enumerate() {
        if index > 0 {
            host.session_update(
                &caller,
                SessionUpdateRequest {
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    target: target.clone(),
                    expected_config_revision: host
                        .session_info(&caller, &target)
                        .unwrap()
                        .config_revision,
                    changes: SessionUpdateChanges {
                        config: SessionConfigPatch {
                            model: Some(format!("agy/{model}").parse().unwrap()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
        }
        let rows = turn(&host, &caller, &target, model, index + 1).await;
        assert_finished(
            &rows,
            TurnOutcome::Completed,
            RemoteDeliveryState::Delivered,
        );
    }
    stop(&host, &caller).await;
    let events = read_log_events(&fixture.log);
    let calls = conversation_calls(&events);
    assert_eq!(
        calls.iter().filter(|&&name| name == "session/new").count(),
        1
    );
    let observed: Vec<_> = events
        .iter()
        .filter(|e| e["event"] == "session/prompt")
        .map(|e| e["model"].as_str().unwrap())
        .collect();
    assert_eq!(observed, models);
}

#[tokio::test]
async fn agy_open_and_prompt_errors_survive_restart_without_replay() {
    use RemoteDeliveryState::{Delivered, NotDispatched, UncertainOrInterrupted};
    use TurnOutcome::{Completed, Failed};

    for (method, code, message) in [
        (
            "session/new",
            -32000,
            "Authentication required\nSign in to continue.\nThen retry.",
        ),
        (
            "session/set_config_option",
            -32602,
            "Invalid reasoning setting",
        ),
        (
            "session/prompt",
            -32001,
            "429: quota exhausted\nRate limit exceeded.\nTry again later.",
        ),
    ] {
        let fixture = Fixture::new();
        fixture.inject(json!({(method): {"code": code, "message": message}}));
        let (host, connection) = fixture.connect().await;
        let caller = connection.caller();
        let (_, target) = fixture.create(&host, &caller).await;
        let first = turn(&host, &caller, &target, "DO_NOT_REPLAY", 1).await;
        let prompted = method == "session/prompt";
        assert_finished(
            &first,
            Failed,
            if prompted {
                UncertainOrInterrupted
            } else {
                NotDispatched
            },
        );
        let fault = turn_fault(&host, &caller, &target, &first).await;
        assert_eq!(fault.code(), 4299, "{method}: {fault}");
        assert_eq!(
            fault.message(),
            format!("[ext:agy] {}", message.replace('\n', " "))
        );
        stop(&host, &caller).await;

        let before = read_log_events(&fixture.log);
        let mut expected = vec!["session/new"];
        if prompted {
            expected.push("session/prompt");
        }
        assert_eq!(conversation_calls(&before), expected, "{method}");
        fixture.inject(json!({}));
        let (host, connection) = fixture.connect().await;
        let caller = connection.caller();
        let next = turn(&host, &caller, &target, "EXPLICIT_FOLLOWUP", 2).await;
        assert_finished(&next, Completed, Delivered);
        stop(&host, &caller).await;

        let events = read_log_events(&fixture.log);
        let open = if method == "session/new" {
            "session/new"
        } else {
            "session/resume"
        };
        assert_eq!(
            conversation_calls(&events[before.len()..]),
            [open, "session/prompt"],
            "{method}"
        );
        let mut prompts = events
            .iter()
            .filter(|e| e["event"] == "session/prompt")
            .map(|e| e["text"].as_str().unwrap());
        if prompted {
            assert_eq!(prompts.next().unwrap().matches("DO_NOT_REPLAY").count(), 1);
        }
        let text = prompts.next().unwrap();
        assert!(!text.contains("DO_NOT_REPLAY"));
        assert_eq!(text.matches("EXPLICIT_FOLLOWUP").count(), 1);
    }
}

#[tokio::test]
async fn agy_lost_new_reply_blocks_another_new_even_after_restart() {
    let fixture = Fixture::new();
    fixture.inject(json!({"session/new": "disconnect"}));
    let (host, connection) = fixture.connect().await;
    let caller = connection.caller();
    let (_, target) = fixture.create(&host, &caller).await;
    let first = turn(&host, &caller, &target, "LOST_REPLY", 1).await;
    assert_finished(
        &first,
        TurnOutcome::Failed,
        RemoteDeliveryState::NotDispatched,
    );
    assert_eq!(
        turn_fault(&host, &caller, &target, &first).await.code(),
        4211
    );
    stop(&host, &caller).await;

    fixture.inject(json!({}));
    let (host, connection) = fixture.connect().await;
    let caller = connection.caller();
    let next = turn(&host, &caller, &target, "AFTER_UNKNOWN_NEW", 2).await;
    assert_finished(
        &next,
        TurnOutcome::Failed,
        RemoteDeliveryState::NotDispatched,
    );
    let fault = turn_fault(&host, &caller, &target, &next).await;
    assert_eq!(fault.kind(), Some(FaultKind::SessionConfigConflict));
    stop(&host, &caller).await;
    let events = read_log_events(&fixture.log);
    assert_eq!(conversation_calls(&events), ["session/new"]);
}

#[tokio::test]
async fn agy_idle_timeout_resumes_original_session_after_restart() {
    check_resume(IDLE, true, None).await;
}

#[tokio::test]
async fn agy_interrupted_first_turn_resumes_without_replay() {
    check_resume(INTERRUPTED, false, None).await;
    check_resume(INTERRUPTED, true, None).await;
}

#[tokio::test]
async fn agy_resume_failure_preserves_reference_and_fails_without_new_session() {
    for fault in [
        json!({"code": -32002, "message": "Resource not found"}),
        json!({"code": -32002, "message": "Resource not found", "data": {"sessionId": "acp-sess-1"}}),
        json!("wrong_id"),
    ] {
        check_resume("KEEP_CONTEXT", true, Some(&fault)).await;
        check_resume(INTERRUPTED, false, Some(&fault)).await;
        check_resume(INTERRUPTED, true, Some(&fault)).await;
    }
}
