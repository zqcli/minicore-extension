use super::*;
use crate::{AcpAdapter, AcpLaunchSpec, projector::tests::RecordingSink};
use minicore_host_core::{
    ToolEnvironmentExclusions,
    extensions::{ExternalConfigChangeEffect, ExternalSessionKey},
};
use minicore_host_protocol::{
    ExternalAgentConfig, ExternalAgentId, ExternalResumeCapability, HostIncarnation, SessionId,
    TurnId,
};
use minicore_host_runtime::{LoopId, model::ModelCredentialSource};
use std::{fs, sync::atomic::Ordering};

const SCRIPT: &str = r#"
import json, sys
held = None
for line in sys.stdin:
    req = json.loads(line)
    method = req['method']
    p = req['params']
    response = {'jsonrpc':'2.0', 'id':req['id'], 'result':{}}
    if method in ('session/new', 'session/resume'):
        sid = p.get('sessionId', 'remote')
        if sid in ('missing','abc429xyz','wrong','invalid','auth','unknown'):
            code = {'invalid':-32602,'auth':-32000,'unknown':-32001}.get(sid,-32002)
            response.pop('result')
            response['error'] = {'code':code,'message':'Resource not found: '+sid,'data':{'sessionId':'other' if sid == 'wrong' else sid}}
        else:
            response['result'] = {'sessionId':sid,'configOptions':[{'id':'model','currentValue':'echo','options':[{'value':'echo'}]}]}
    if method == 'session/prompt':
        text = p['prompt'][0]['text']
        with open('prompts','a') as log:
            print(text, file=log)
        response['result'] = {'stopReason': 'cancelled' if text == 'interrupt' else 'end_turn'}
        if text == 'hold':
            response['result'] = {'stopReason':'refusal'}
            held = response
            continue
    print(json.dumps(response),flush=True)
    if held is not None:
        print(json.dumps(held),flush=True)
        held = None
"#;

struct Peer(ExternalAgentId);
impl AcpAdapter for Peer {
    fn id(&self) -> &ExternalAgentId {
        &self.0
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
    let key = ExternalSessionKey {
        host_incarnation: HostIncarnation::new().unwrap(),
        driver_id: "fixture".parse().unwrap(),
        session_id: SessionId::new().unwrap(),
        remote_generation: 1,
    };
    let sink = Arc::new(RecordingSink::default());
    let request = ExternalAgentTurnRequest {
        session_id: key.session_id.clone(),
        remote_generation: key.remote_generation,
        turn_id: TurnId::new().unwrap(),
        loop_id: LoopId::new().unwrap(),
        prompt_text: "current".into(),
        prompt_fragments: vec![],
        history_mode: ExternalTurnHistoryMode::Fresh,
        cancellation: Default::default(),
        steer_rx: mpsc::channel(1).1,
        approval_active: tokio::sync::watch::channel(false).1,
        sink: sink.clone(),
    };
    let runner = AcpRunner {
        instance_id: Default::default(),
        manager: Arc::new(AcpSessionManager::new(Arc::new(Peer(
            key.driver_id.clone(),
        )))),
        config: ExternalDriverResolveRequest {
            environment_exclusions: Default::default(),
            key,
            descriptor: ModelDescriptor::new(
                "fixture/echo".parse().unwrap(),
                4096,
                [RuntimeReasoning::Auto].into(),
                false,
            )
            .unwrap(),
            provider: "fixture".into(),
            provider_model: "echo".into(),
            reasoning: ReasoningPreference::Auto,
            approval: Default::default(),
            external_agent: None,
            workspace_cwd: dir.path().to_owned(),
            system_prompt_append_builder: Arc::new(String::new),
            team_snapshot_provider: None,
            tool_specs: vec![],
            model_timeout: Duration::from_secs(5),
        },
        usage_source: ModelUsageSource {
            provider: "fixture".into(),
            credential: ModelCredentialSource::Profile("fixture".into()),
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
        request.history_mode = ExternalTurnHistoryMode::TextBootstrap {
            packed_prompt: "packed-current".into(),
        };
        sink.continuations
            .lock()
            .unwrap()
            .extend(["steer".to_owned(), last.to_owned()]);
        assert!(matches!(
            runner.prepare_session(&request).await,
            ExternalPrepareOutcome::Ready
        ));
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
async fn late_unclean_reply_invalidates_a_successful_latest_steer() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, mut request, sink) = fixture(&dir);
    request.prompt_text = "hold".into();
    let (tx, rx) = mpsc::channel(1);
    request.steer_rx = rx;
    *sink.steer.lock().unwrap() = Some("done".into());
    tx.try_send(()).unwrap();
    let result = runner.run_turn(request).await;
    result.result.unwrap();
    assert_eq!(result.delivery, RemoteDeliveryState::UncertainOrInterrupted);
    assert_eq!(result.continuity, RemoteContinuityEvidence::None);
    assert_eq!(sink.dispatches.load(Ordering::SeqCst), 1);
    runner.manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn model_rejection_does_not_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let (mut runner, request, sink) = fixture(&dir);
    runner.config.provider_model = "unsupported".into();
    let result = runner.run_turn(request).await;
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
        request.history_mode = ExternalTurnHistoryMode::Resume {
            reference: ExternalSessionRef {
                external_agent: AgentSource::External(runner.config.key.driver_id.clone()),
                resume_domain: None,
                session_id: id.into(),
            },
        };
        let outcome = runner.prepare_session(&request).await;
        match id {
            "missing" | "abc429xyz" => assert!(matches!(
                outcome,
                ExternalPrepareOutcome::RemoteSessionNotFound { .. }
            )),
            "remote" => assert!(matches!(outcome, ExternalPrepareOutcome::Ready)),
            _ => assert!(matches!(outcome, ExternalPrepareOutcome::Failed(_))),
        }
    }
    assert_eq!(sink.dispatches.load(Ordering::SeqCst), 0);
    assert!(!dir.path().join("prompts").exists());
    runner.manager.shutdown_all().await.unwrap();
}
