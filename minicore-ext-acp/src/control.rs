//! Manual utilities share the same conversation and process pool as Turns.
use super::{
    compaction::{self, AcpCompactOutcome},
    session_pool::{AcpSessionManager, LaunchRequest, LiveAcpSession, PreparedLaunch},
    usage::acp_usage_to_runtime,
};
use crate::ToolEnvironmentExclusions;
use crate::host::{ExternalAgentCompactionRequest, ExternalAgentTurnSink};
use crate::selection::{apply_model_and_reasoning_strict, build_launch_fingerprint};
use minicore_host_protocol::{
    ExternalAgentConfig, ExternalResumeCapability, Fault, FaultKind, SessionId,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Deserialize)]
pub(crate) struct Prepare {
    pub callback_token: String,
    pub session_id: SessionId,
    pub remote_generation: u64,
    model: String,
    workspace: PathBuf,
    external_agent: Option<ExternalAgentConfig>,
    resume_remote_session_id: Option<String>,
    #[serde(default)]
    excluded_env_vars: Vec<String>,
    model_timeout_ms: Option<u64>,
}

impl AcpSessionManager {
    pub(crate) async fn prepare_session(
        &self,
        request: Prepare,
        cancellation: CancellationToken,
        sink: &dyn ExternalAgentTurnSink,
    ) -> Value {
        let Some(remote) = request.resume_remote_session_id else {
            // A fresh session may only be created by the later business request.
            return json!({"outcome":"ready"});
        };
        if remote.trim().is_empty() || remote.contains('\0') || request.model.trim().is_empty() {
            return json!({"outcome":"failed","reason":"invalid ACP preparation target"});
        }
        let exclusions = ToolEnvironmentExclusions::new(request.excluded_env_vars);
        let probe = async {
            let launch = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(crate::runner::cancelled()),
                result = self.prepare_launch(LaunchRequest::Prepare {
                    config: request.external_agent.as_ref(),
                    exclusions: &exclusions,
                    cancellation: &cancellation,
                    sink,
                }) => result?,
            };
            let guard = self
                .resume_existing(
                    &launch,
                    &request.workspace,
                    &request.session_id,
                    request.remote_generation,
                    &remote,
                )
                .await?;
            Ok::<_, Fault>(
                guard
                    .as_ref()
                    .expect("resumed ACP session")
                    .acp_session_id
                    .clone(),
            )
        };
        tokio::pin!(probe);
        let result = if let Some(ms) = request.model_timeout_ms {
            tokio::select! {
                biased;
                reply = &mut probe => reply,
                _ = tokio::time::sleep(Duration::from_millis(ms)) => {
                    cancellation.cancel();
                    let _ = probe.await;
                    Err(crate::rpc::fault("ACP session preparation timed out"))
                }
            }
        } else {
            probe.await
        };
        match result {
            Ok(id) => json!({"outcome":"ready","remote_session_id":id}),
            Err(error) if error.kind() == Some(FaultKind::TurnExternalSessionNotFound) => {
                json!({"outcome":"remote_session_not_found","reason":error.message()})
            }
            Err(error) => json!({"outcome":"failed","reason":error.message()}),
        }
    }

    // Both utility paths only resume. Neither mounts executable tools or
    // replaces the session's bound prompt with a new system instruction.
    async fn resume_existing(
        &self,
        launch: &PreparedLaunch<'_>,
        cwd: &Path,
        session_id: &SessionId,
        generation: u64,
        remote: &str,
    ) -> Result<tokio::sync::OwnedMutexGuard<Option<LiveAcpSession>>, Fault> {
        let fingerprint = build_launch_fingerprint(&launch.spec, cwd, "", &[]);
        let mut guard = launch
            .cancellable(self.lock_session(session_id, generation))
            .await?;
        if guard.as_ref().is_none_or(|live| {
            !live.client.is_alive()
                || live.process_fingerprint != fingerprint
                || live.acp_session_id != remote
        }) {
            if self.adapter.resume_capability() == ExternalResumeCapability::ProcessLocal {
                return Err(Fault::new(
                    FaultKind::TurnExternalSessionNotFound,
                    "ACP process instance changed",
                ));
            }
            if let Some(old) = guard.take() {
                old.client.session_close(&old.acp_session_id).await;
                old.client
                    .shutdown()
                    .await
                    .inspect_err(|fault| self.tracker.record(fault.clone()))?;
            }
            *guard = Some(
                self.open_session(launch, cwd, Some(remote), "", &[])
                    .await?,
            );
        } else {
            launch.check_current().await?;
        }
        Ok(guard)
    }

    pub(crate) async fn compact_session(
        &self,
        request: ExternalAgentCompactionRequest,
        cwd: PathBuf,
        provider_model: String,
    ) -> Result<Value, Fault> {
        let command = self.adapter.compact_command().ok_or_else(|| {
            Fault::new(
                FaultKind::SessionCompactionFailed,
                "ACP adapter does not support compaction",
            )
        })?;
        let launch = tokio::select! {
            biased;
            _ = request.cancellation.cancelled() => return Ok(json!({"outcome":"cancelled"})),
            result = self.prepare_launch(LaunchRequest::Compact(&request)) => result?,
        };
        let mut guard = self
            .resume_existing(
                &launch,
                &cwd,
                &request.session_id,
                request.remote_generation,
                &request.remote_session_id,
            )
            .await?;
        let live = guard.as_mut().expect("opened external conversation");
        let configured = tokio::select! {
            biased;
            _ = request.cancellation.cancelled() => Err(crate::runner::cancelled()),
            result = apply_model_and_reasoning_strict(
                &live.client,
                &live.acp_session_id,
                &mut live.config_options,
                &provider_model,
                request.reasoning,
            ) => result,
        };
        if let Err(fault) = configured {
            if let Some(old) = guard.take()
                && let Err(cleanup) = self.discard(old.client).await
            {
                request.sink.record_unconfirmed_cleanup(cleanup);
            }
            return Err(fault);
        }
        let report = compaction::compact(
            &live.client,
            &live.acp_session_id,
            command,
            &request.cancellation,
            request.model_timeout,
        )
        .await;
        if (report.outcome.is_err() || !live.client.is_alive())
            && let Some(old) = guard.take()
            && let Err(cleanup) = self.discard(old.client).await
        {
            request.sink.record_unconfirmed_cleanup(cleanup);
        }
        let mut result = match report.outcome {
            Ok(AcpCompactOutcome::Compacted {
                compaction_id,
                summary,
            }) => {
                let mut reply =
                    json!({"outcome":"compacted","compaction":{"compaction_id":compaction_id}});
                if let Some(summary) = summary {
                    reply["compaction"]["summary"] = json!(summary);
                }
                if let Some((used, window)) = report.context {
                    reply["context"] = json!({"used_tokens":used,"window_tokens":window});
                }
                reply
            }
            Ok(AcpCompactOutcome::Cancelled) => json!({"outcome":"cancelled"}),
            Err(fault) => {
                json!({"outcome":"failed","reason":fault.message()})
            }
        };
        if let Some(usage) = report.usage.as_ref() {
            result["usage"] = json!(acp_usage_to_runtime(usage));
        }
        Ok(result)
    }
}
