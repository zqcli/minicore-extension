use super::*;
use crate::{AcpAdapter, AcpLaunchSpec, projector::tests::RecordingSink};
use crate::{ToolEnvironmentExclusions, host::ExternalSessionKey};
use minicore_host_protocol::{
    ExternalAgentConfig, ExternalAgentId, ExternalResumeCapability, ExternalSessionRef,
    ReasoningPreference, SessionId,
};
use minicore_host_runtime::LoopId;
use std::{fs, sync::atomic::Ordering, time::Duration};

const SCRIPT: &str = r#"
import json, sys
from pathlib import Path
mode = Path('mode').read_text() if Path('mode').exists() else ''
held = None
for line in sys.stdin:
    req = json.loads(line)
    method = req['method']
    if method == 'session/cancel':
        continue
    p = req['params']
    response = {'jsonrpc':'2.0', 'id':req['id'], 'result':{}}
    if method == 'initialize' and mode == 'init-error':
        response.pop('result')
        response['error'] = {'code':-32001,'message':'initialization rejected'}
    if method in ('session/new', 'session/resume'):
        sid = p.get('sessionId', 'remote')
        with open('opens','a') as log:
            print(method, sid, file=log)
        if sid == 'mismatch':
            sid = 'unrelated'
        if mode == 'disconnect':
            sys.exit(0)
        if mode == 'silent':
            continue
        if mode == 'reject':
            response.pop('result')
            response['error'] = {'code':-32602,'message':'creation rejected'}
        elif mode == 'blank':
            response['result'] = {'sessionId':' '}
        elif mode == 'malformed':
            response['result'] = {'sessionId':42}
        elif mode == 'bad-config':
            response['result'] = {'sessionId':sid,'configOptions':'invalid'}
        elif sid in ('missing','abc429xyz','wrong','invalid','auth','unknown'):
            code = {'invalid':-32602,'auth':-32000,'unknown':-32001}.get(sid,-32002)
            response.pop('result')
            response['error'] = {'code':code,'message':'Resource not found: '+sid,'data':{'sessionId':'other' if sid == 'wrong' else sid}}
        else:
            response['result'] = {'sessionId':sid,'configOptions':[{'id':'model','currentValue':'echo','options':[{'value':'echo'}]}]}
        if mode in ('compact-eof','checkpoint-eof','checkpoint-error'):
            update = {'sessionUpdate':'available_commands_update','availableCommands':[{'name':'compact'}]}
            print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':sid,'update':update}}))
    if method == 'session/prompt':
        text = p['prompt'][0]['text']
        if mode in ('checkpoint-eof','checkpoint-error') and text == '/compact':
            update = {'sessionUpdate':'compaction_update','compactionId':'checkpoint','status':'completed'}
            print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':p['sessionId'],'update':update}}),flush=True)
            if mode == 'checkpoint-eof':
                sys.exit(0)
            print(json.dumps({'jsonrpc':'2.0','id':req['id'],'error':{'code':-32001,'message':'late RPC error'}}),flush=True)
            continue
        if mode == 'compact-eof' and text == '/compact':
            update = {'sessionUpdate':'compaction_update','compactionId':'c','status':'failed','error':{'message':'  compact rejected  '}}
            print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':p['sessionId'],'update':update}}),flush=True)
            sys.exit(0)
        with open('prompts','a') as log:
            print(text, file=log)
        response['result'] = {'stopReason': 'cancelled' if text == 'interrupt' else 'end_turn'}
        if text == 'stream':
            update = {'sessionUpdate':'agent_message_chunk','content':{'text':'delta'}}
            while True:
                print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':p['sessionId'],'update':update}}),flush=True)
        if text == 'tool':
            update = {'sessionUpdate':'tool_call','toolCallId':'t','name':'read','status':'in_progress'}
            event = {'jsonrpc':'2.0','method':'session/update','params':{'sessionId':p['sessionId'],'update':update}}
            print(json.dumps(event),flush=True)
            update.update(sessionUpdate='tool_call_update',status='completed')
            print(json.dumps(event),flush=True)
            held = response
            continue
        if text == 'hold':
            response['result'] = {'stopReason':'refusal'}
            held = response
            continue
    print(json.dumps(response),flush=True)
    if held is not None:
        print(json.dumps(held),flush=True)
        held = None
"#;

struct Peer {
    id: ExternalAgentId,
    strict: bool,
    preserve_errors: bool,
}
impl AcpAdapter for Peer {
    fn preserve_rpc_errors(&self) -> bool {
        self.preserve_errors
    }
    fn recovery_scope(&self) -> Option<crate::AcpRecoveryScope> {
        self.strict.then_some(|_, _| Ok("fixture".into()))
    }
    fn id(&self) -> &ExternalAgentId {
        &self.id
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
        _: &ToolEnvironmentExclusions,
    ) -> Result<AcpLaunchSpec, Fault> {
        Ok(AcpLaunchSpec {
            command: if cfg!(windows) { "python" } else { "python3" }.into(),
            args: vec!["-c".into(), SCRIPT.into()],
            env: ["PATH", "SystemRoot"]
                .into_iter()
                .filter_map(|k| std::env::var(k).ok().map(|v| (k.into(), v)))
                .collect(),
            profile_name: "fixture".into(),
            allow_builtin_tools: false,
        })
    }
}

fn fixture(dir: &tempfile::TempDir) -> (AcpRunner, ExternalAgentTurnRequest, Arc<RecordingSink>) {
    fixture_with_peer(dir, false, false)
}

fn strict_fixture(
    dir: &tempfile::TempDir,
) -> (AcpRunner, ExternalAgentTurnRequest, Arc<RecordingSink>) {
    fixture_with_peer(dir, true, true)
}

fn fixture_with_peer(
    dir: &tempfile::TempDir,
    strict: bool,
    preserve_errors: bool,
) -> (AcpRunner, ExternalAgentTurnRequest, Arc<RecordingSink>) {
    let key = ExternalSessionKey {
        driver_id: "fixture".parse().unwrap(),
        session_id: SessionId::new().unwrap(),
        remote_generation: 1,
    };
    let sink = Arc::new(RecordingSink::default());
    let request = ExternalAgentTurnRequest {
        session_id: key.session_id.clone(),
        remote_generation: key.remote_generation,
        loop_id: LoopId::new().unwrap(),
        prompt_text: "current".into(),
        resume: None,
        cancellation: Default::default(),
        steer_rx: mpsc::channel(1).1,
        approval_active: tokio::sync::watch::channel(false).1,
        sink: sink.clone(),
    };
    let peer = Peer {
        id: key.driver_id.clone(),
        strict,
        preserve_errors,
    };
    let environment_exclusions = ToolEnvironmentExclusions::default();
    let recovery_scope = peer
        .recovery_scope()
        .map(|resolve| resolve(None, &environment_exclusions).unwrap());
    let runner = AcpRunner {
        instance_id: Default::default(),
        manager: Arc::new(AcpSessionManager::new(Arc::new(peer))),
        config: ExternalDriverResolveRequest {
            environment_exclusions,
            recovery_scope,
            key,
            provider_model: "echo".into(),
            reasoning: ReasoningPreference::Auto,
            approval: Default::default(),
            external_agent: None,
            workspace_cwd: dir.path().to_owned(),
            system_prompt_append: String::new(),
            team_snapshot_provider: None,
            tool_specs: vec![],
            model_timeout: Duration::from_secs(5),
        },
    };
    (runner, request, sink)
}

#[tokio::test]
async fn process_identity_changes_on_spawn_and_stays_pinned_to_the_settled_turn() {
    let dir = tempfile::tempdir().unwrap();
    let (first, request, _) = fixture(&dir);
    let key = &first.config.key;
    assert_eq!(first.manager.live_instance(key), None);
    first.run_turn(request).await.result.unwrap();
    let original = first.extension_instance_id().unwrap();
    assert_ne!(original, 0);
    assert_eq!(first.manager.live_instance(key), Some(original));

    let (mut next, mut request, _) = fixture(&dir);
    next.manager = first.manager.clone();
    next.config.key = key.clone();
    request.session_id = key.session_id.clone();
    next.run_turn(request).await.result.unwrap();
    let replacement = next.extension_instance_id().unwrap();
    assert!(replacement > original);
    assert_eq!(first.manager.live_instance(key), Some(replacement));
    assert_eq!(first.extension_instance_id(), Some(original));
    first.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn stale_close_cannot_detach_current_generation() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, request, _) = fixture(&dir);
    let key = &runner.config.key;
    let old = runner
        .manager
        .lock_session(&key.session_id, 0)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(10), runner.run_turn(request))
        .await
        .expect("new generation must not wait for old lock");
    outcome.result.unwrap();
    let stale = ExternalSessionKey {
        remote_generation: 0,
        ..key.clone()
    };
    runner.manager.close_session(&stale);
    drop(old);
    runner.manager.close_session(&stale);
    let guard = runner
        .manager
        .lock_session(&key.session_id, 1)
        .await
        .unwrap();
    assert!(guard.as_ref().unwrap().client.is_alive());
    drop(guard);
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn bootstrap_is_sent_once_and_every_steer_must_finish_cleanly() {
    for last in ["done", "interrupt"] {
        let dir = tempfile::tempdir().unwrap();
        let (runner, mut request, sink) = fixture(&dir);
        // Process Host supplies already-packed text as one user message.
        request.prompt_text = "packed-current".into();
        sink.continuations
            .lock()
            .unwrap()
            .extend(["steer".to_owned(), last.to_owned()]);
        assert!(!dir.path().join("opens").exists());
        assert_eq!(sink.dispatches.load(Ordering::SeqCst), 0);
        let result = runner.run_turn(request).await;
        let log = fs::read_to_string(dir.path().join("prompts")).unwrap();
        assert_eq!(
            log.lines().collect::<Vec<_>>(),
            ["packed-current", "steer", last]
        );
        assert_eq!(sink.dispatches.load(Ordering::SeqCst), 1);
        if last == "done" {
            result.result.unwrap();
            assert_eq!(result.delivery, RemoteDeliveryState::Delivered);
            assert!(matches!(
                result.continuity,
                RemoteContinuityEvidence::Confirmed {
                    capability: ExternalResumeCapability::Durable,
                    ..
                }
            ));
        } else {
            assert!(result.result.is_err());
            assert_eq!(result.delivery, RemoteDeliveryState::UncertainOrInterrupted);
            assert_eq!(result.continuity, RemoteContinuityEvidence::None);
            assert!(
                runner
                    .manager
                    .lock_session(&runner.config.key.session_id, 1)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        runner.manager.shutdown_all().await.unwrap();
    }
}

#[tokio::test]
async fn steer_during_tool_is_dispatched_after_completion_without_another_wakeup() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, mut request, sink) = strict_fixture(&dir);
    request.prompt_text = "tool".into();
    let (tx, rx) = mpsc::channel(1);
    request.steer_rx = rx;
    *sink.steer.lock().unwrap() = Some("done".into());
    sink.steer_on_tool.set(tx).unwrap();
    let result = runner.run_turn(request).await;
    result.result.unwrap();
    assert_eq!(result.delivery, RemoteDeliveryState::Delivered);
    assert_eq!(
        fs::read_to_string(dir.path().join("prompts"))
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["tool", "done"]
    );
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn late_unclean_reply_invalidates_a_successful_latest_steer() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, mut request, sink) = fixture(&dir);
    request.prompt_text = "hold".into();
    let (tx, rx) = mpsc::channel(1);
    request.steer_rx = rx;
    *sink.steer.lock().unwrap() = Some("done".into());
    tx.try_send(()).unwrap();
    let result = runner.run_turn(request).await;
    assert_eq!(result.delivery, RemoteDeliveryState::UncertainOrInterrupted);
    assert_eq!(result.continuity, RemoteContinuityEvidence::None);
    let reply = crate::driver::turn_reply(result).unwrap();
    assert_eq!(reply["delivery"], "uncertain_or_interrupted");
    assert_eq!(reply["continuity_confirmed"], false);
    assert!(reply["remote_session_id"].is_null());
    // Both responses can be queued before FuturesUnordered is polled. Exactly
    // one reply settles while its sibling remains pending, in either order.
    assert_eq!(sink.prompt_replies.lock().unwrap().len(), 1);
    assert_eq!(sink.dispatches.load(Ordering::SeqCst), 1);
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn model_rejection_does_not_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let (mut runner, request, sink) = fixture(&dir);
    runner.config.provider_model = "unsupported".into();
    let result = runner.run_turn(request).await;
    assert_eq!(*sink.creation.lock().unwrap(), ["provisional"]);
    assert_eq!(
        result.result.unwrap_err().kind(),
        Some(FaultKind::SessionConfigInvalid)
    );
    assert_eq!(result.delivery, RemoteDeliveryState::NotDispatched);
    assert_eq!(result.continuity, RemoteContinuityEvidence::None);
    assert_eq!(sink.dispatches.load(Ordering::SeqCst), 0);
    assert!(!dir.path().join("prompts").exists());
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn only_explicit_matching_resume_absence_permits_rebootstrap() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, mut request, sink) = fixture(&dir);
    for id in [
        "missing",
        "abc429xyz",
        "wrong",
        "invalid",
        "auth",
        "unknown",
        "remote",
    ] {
        request.resume = Some(ExternalSessionRef {
            external_agent: AgentSource::External(runner.config.key.driver_id.clone()),
            resume_domain: None,
            session_id: id.into(),
        });
        let outcome = runner.connect(&request).await.map(drop);
        match id {
            "missing" | "abc429xyz" => assert_eq!(
                outcome.unwrap_err().kind(),
                Some(FaultKind::TurnExternalSessionNotFound)
            ),
            "remote" => outcome.unwrap(),
            _ => assert_ne!(
                outcome.unwrap_err().kind(),
                Some(FaultKind::TurnExternalSessionNotFound)
            ),
        }
    }
    assert_eq!(sink.dispatches.load(Ordering::SeqCst), 0);
    assert!(!dir.path().join("prompts").exists());
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn strict_scope_mismatch_blocks_spawn_and_live_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let (mut runner, mut request, sink) = strict_fixture(&dir);
    let expected = runner.config.recovery_scope.take();
    assert!(
        matches!(runner.connect(&request).await, Err(fault) if fault.kind() == Some(FaultKind::SessionConfigConflict))
    );
    assert!(sink.creation.lock().unwrap().is_empty());
    assert!(!dir.path().join("opens").exists());

    runner.config.recovery_scope = expected;
    drop(runner.connect(&request).await.unwrap());
    request.resume = Some(sink.recovery.lock().unwrap()[0].clone());
    runner.config.recovery_scope = Some("different".into());
    let fault = runner.run_turn(request).await.result.unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionConfigConflict));
    assert!(!dir.path().join("prompts").exists());
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn confirmed_compaction_survives_eof_or_rpc_error_but_connection_does_not() {
    for mode in ["checkpoint-eof", "checkpoint-error"] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("mode"), mode).unwrap();
        let (runner, request, _) = strict_fixture(&dir);
        let (guard, _) = runner.connect(&request).await.unwrap();
        let live = guard.as_ref().unwrap();
        let report = crate::compaction::compact(
            &live.client,
            &live.acp_session_id,
            "compact",
            &request.cancellation,
            Duration::from_secs(5),
        )
        .await;
        assert!(
            matches!(report.outcome, Ok(crate::compaction::AcpCompactOutcome::Compacted { compaction_id, .. }) if compaction_id == "checkpoint")
        );
        assert!(!live.client.is_alive());
        drop(guard);
        runner.manager.shutdown_all().await.unwrap();
    }
}

#[tokio::test]
async fn explicit_compaction_failure_survives_eof() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("mode"), "compact-eof").unwrap();
    let (runner, request, _) = strict_fixture(&dir);
    let (guard, _) = runner.connect(&request).await.unwrap();
    let live = guard.as_ref().unwrap();
    let report = crate::compaction::compact(
        &live.client,
        &live.acp_session_id,
        "compact",
        &request.cancellation,
        Duration::from_secs(5),
    )
    .await;
    let fault = report.outcome.err().expect("compaction failed");
    assert_eq!(fault.message(), "  compact rejected  ");
    drop(guard);
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn ready_rpc_error_precedes_idle_expiry_but_a_pending_reply_does_not() {
    let mut prompts = Prompts::default();
    let mut clock = PromptClock::new(
        Duration::ZERO,
        tokio::sync::watch::channel(false).1,
        &ToolActivity::default(),
    );
    let rejection = Fault::new(FaultKind::TurnModelUpstreamUnclassified, "peer rejected");
    let expected = rejection.clone();
    prompts
        .pending
        .push(Box::pin(async move { (1, Err(rejection)) }));
    prompts.pending.push(Box::pin(std::future::pending()));
    assert_eq!(prompts.next_reply(&mut clock).await.unwrap_err(), expected);
    let timeout = prompts.next_reply(&mut clock).await.unwrap_err();
    assert!(timeout.message().contains("idle timeout"));
}

#[tokio::test]
async fn stop_preempts_streaming_updates_while_idle_timeout_is_paused() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, mut request, sink) = strict_fixture(&dir);
    request.prompt_text = "stream".into();
    let (_approval, rx) = tokio::sync::watch::channel(true);
    request.approval_active = rx;
    sink.stop_on_delta
        .set(request.cancellation.clone())
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), runner.run_turn(request))
        .await
        .unwrap();
    assert!(result.result.unwrap_err().message().contains("cancelled"));
    assert_eq!(result.delivery, RemoteDeliveryState::UncertainOrInterrupted);
    assert_eq!(sink.dispatches.load(Ordering::SeqCst), 1);
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn strict_creation_requires_initialization_and_durable_begin() {
    for mode in ["init-error", "begin-error"] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("mode"), mode).unwrap();
        let (runner, request, sink) = strict_fixture(&dir);
        sink.reject_begin.store(true, Ordering::SeqCst);
        let fault = runner.run_turn(request).await.result.unwrap_err();
        if mode == "init-error" {
            assert_eq!(fault.message(), "initialization rejected");
            assert!(sink.creation.lock().unwrap().is_empty());
        } else {
            assert_eq!(fault.kind(), Some(FaultKind::SessionHistoryWriteFailed));
            assert_eq!(*sink.creation.lock().unwrap(), ["begin"]);
        }
        assert!(!dir.path().join("opens").exists());
        runner.manager.shutdown_all().await.unwrap();
    }
}

#[tokio::test]
async fn cancellation_during_begin_releases_reservation_without_sending() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, request, sink) = strict_fixture(&dir);
    sink.stop_on_begin
        .set(request.cancellation.clone())
        .unwrap();
    let fault = runner.run_turn(request).await.result.unwrap_err();
    assert_eq!(fault, cancelled());
    assert_eq!(*sink.creation.lock().unwrap(), ["begin", "abort"]);
    assert!(!dir.path().join("opens").exists());
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn queued_creation_releases_reservation_on_cancel_or_local_close() {
    for mode in ["cancel", "cancel-at-lock-release", "close"] {
        let dir = tempfile::tempdir().unwrap();
        let (runner, request, sink) = strict_fixture(&dir);
        let launch = runner
            .manager
            .prepare_launch(LaunchRequest::Turn(&runner.config, &request))
            .await
            .unwrap();
        let client = crate::protocol::AcpClient::spawn(
            &launch.spec.command,
            &launch.spec.args,
            dir.path(),
            &launch.spec.env,
            "authentication required",
            None,
            true,
        )
        .unwrap();
        let stdin = client.hold_stdin().await;
        let create =
            runner
                .manager
                .create_recoverable_session(&client, &launch, serde_json::json!({}));
        tokio::pin!(create);
        assert!(futures_util::poll!(&mut create).is_pending());
        assert_eq!(*sink.creation.lock().unwrap(), ["begin"]);
        if mode == "close" {
            client.force_close();
        } else {
            request.cancellation.cancel();
            if mode == "cancel-at-lock-release" {
                drop(stdin);
            }
        }
        let fault = create.await.unwrap_err();
        if mode == "close" {
            assert_eq!(fault.kind(), Some(FaultKind::TurnModelRequestFailed));
        } else {
            assert_eq!(fault, cancelled());
        }
        assert_eq!(*sink.creation.lock().unwrap(), ["begin", "abort"]);
        client.shutdown().await.unwrap();
        assert!(!dir.path().join("opens").exists());
        runner.manager.shutdown_all().await.unwrap();
    }
}

#[tokio::test]
async fn classified_rpc_rejection_also_releases_creation() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("mode"), "reject").unwrap();
    let (runner, request, sink) = fixture_with_peer(&dir, true, false);
    let fault = runner.run_turn(request).await.result.unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
    assert_eq!(*sink.creation.lock().unwrap(), ["begin", "abort"]);
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn rollback_failure_does_not_replace_creation_rejection() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("mode"), "reject").unwrap();
    let (runner, request, sink) = strict_fixture(&dir);
    sink.reject_abort.store(true, Ordering::SeqCst);
    let fault = runner.run_turn(request).await.result.unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::TurnModelUpstreamUnclassified));
    assert_eq!(fault.message(), "creation rejected");
    assert_eq!(*sink.creation.lock().unwrap(), ["begin", "abort"]);
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn only_explicit_creation_rejection_aborts_and_preserves_peer_error() {
    for mode in ["reject", "disconnect", "blank", "malformed", "silent"] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("mode"), mode).unwrap();
        let (runner, request, sink) = strict_fixture(&dir);
        let cancellation = request.cancellation.clone();
        let stop = async {
            if mode == "silent" {
                while !dir.path().join("opens").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                cancellation.cancel();
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(runner.run_turn(request), stop)
        })
        .await
        .unwrap();
        let fault = result.result.unwrap_err();
        if mode == "reject" {
            assert_eq!(fault.kind(), Some(FaultKind::TurnModelUpstreamUnclassified));
            assert_eq!(fault.message(), "creation rejected");
            assert_eq!(*sink.creation.lock().unwrap(), ["begin", "abort"]);
        } else {
            assert_eq!(fault.kind(), Some(FaultKind::TurnModelRequestFailed));
            assert_eq!(*sink.creation.lock().unwrap(), ["begin"]);
            if mode == "silent" {
                assert!(fault.message().contains("cancelled"));
            }
        }
        assert_eq!(result.delivery, RemoteDeliveryState::NotDispatched);
        assert!(!dir.path().join("prompts").exists());
        runner.manager.shutdown_all().await.unwrap();
    }
}

#[tokio::test]
async fn strict_creation_binds_id_before_decoding_config_options() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("mode"), "bad-config").unwrap();
    let (runner, request, sink) = strict_fixture(&dir);
    let fault = runner.run_turn(request).await.result.unwrap_err();
    assert_eq!(fault.kind(), Some(FaultKind::TurnModelRequestFailed));
    assert_eq!(*sink.creation.lock().unwrap(), ["begin", "persist"]);
    assert_eq!(sink.recovery.lock().unwrap()[0].session_id, "remote");
    assert!(!dir.path().join("prompts").exists());
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn strict_binding_survives_configuration_failure_and_cancellation_during_save() {
    for stop in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut runner, request, sink) = strict_fixture(&dir);
        runner.config.provider_model = "unsupported".into();
        if stop {
            sink.stop_on_persist
                .set(request.cancellation.clone())
                .unwrap();
        }
        let fault = runner.run_turn(request).await.result.unwrap_err();
        if stop {
            assert!(fault.message().contains("cancelled"));
        } else {
            assert_eq!(fault.kind(), Some(FaultKind::SessionConfigInvalid));
        }
        assert_eq!(*sink.creation.lock().unwrap(), ["begin", "persist"]);
        assert_eq!(sink.recovery.lock().unwrap()[0].session_id, "remote");
        assert!(!dir.path().join("prompts").exists());
        runner.manager.shutdown_all().await.unwrap();
    }
}

#[tokio::test]
async fn recovery_write_failure_prevents_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, request, sink) = strict_fixture(&dir);
    sink.reject_recovery.store(true, Ordering::SeqCst);
    let result = runner.run_turn(request).await;
    assert_eq!(*sink.creation.lock().unwrap(), ["begin", "persist"]);
    assert_eq!(
        result.result.unwrap_err().kind(),
        Some(FaultKind::SessionHistoryWriteFailed)
    );
    assert_eq!(result.delivery, RemoteDeliveryState::NotDispatched);
    assert_eq!(sink.dispatches.load(Ordering::SeqCst), 0);
    assert!(!dir.path().join("prompts").exists());
    assert!(runner.manager.live_instance(&runner.config.key).is_none());
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn interrupted_first_turn_resumes_only_saved_id_and_sends_only_new_input() {
    check_recovery("interrupt").await;
}

#[tokio::test]
async fn silent_peer_times_out_then_resumes_the_original_session() {
    check_recovery("hold").await;
}

async fn check_recovery(first: &str) {
    let dir = tempfile::tempdir().unwrap();
    let (mut runner, mut request, sink) = strict_fixture(&dir);
    if first == "hold" {
        runner.config.model_timeout = Duration::from_millis(250);
    }
    request.prompt_text = first.into();
    let result = runner.run_turn(request).await;
    let fault = result.result.unwrap_err();
    if first == "hold" {
        assert!(fault.message().contains("idle timeout"), "{fault:?}");
    }
    assert_eq!(result.delivery, RemoteDeliveryState::UncertainOrInterrupted);
    assert!(runner.manager.live_instance(&runner.config.key).is_none());
    runner.config.model_timeout = Duration::from_secs(5);
    let reference = sink.recovery.lock().unwrap()[0].clone();
    assert_eq!(reference.session_id, "remote");
    // First resume in a replacement process, then reuse that live session.
    for prompt in ["current", "next"] {
        let (_, mut next, next_sink) = fixture(&dir);
        next.session_id = runner.config.key.session_id.clone();
        next.prompt_text = prompt.into();
        next.resume = Some(reference.clone());
        runner.run_turn(next).await.result.unwrap();
        assert!(next_sink.creation.lock().unwrap().is_empty());
        assert!(next_sink.recovery.lock().unwrap().is_empty());
    }
    assert_eq!(
        fs::read_to_string(dir.path().join("opens"))
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["session/new remote", "session/resume remote"]
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("prompts"))
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        [first, "current", "next"]
    );
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn strict_resume_never_offers_bootstrap_on_missing_or_mismatched_target() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, _, _) = strict_fixture(&dir);
    for id in ["missing", "mismatch", ""] {
        let (_, mut request, sink) = fixture(&dir);
        request.session_id = runner.config.key.session_id.clone();
        request.resume = Some(ExternalSessionRef {
            external_agent: AgentSource::External(runner.config.key.driver_id.clone()),
            resume_domain: None,
            session_id: id.into(),
        });
        let result = runner.run_turn(request).await;
        assert!(result.result.is_err());
        assert!(sink.creation.lock().unwrap().is_empty());
        assert_eq!(result.delivery, RemoteDeliveryState::NotDispatched);
        assert_eq!(sink.dispatches.load(Ordering::SeqCst), 0);
    }
    assert!(!dir.path().join("prompts").exists());
    assert!(
        !fs::read_to_string(dir.path().join("opens"))
            .unwrap()
            .contains("session/new")
    );
    runner.manager.shutdown_all().await.unwrap();
}
