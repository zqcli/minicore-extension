//! ACP `ExternalAgentRunner` turn execution and steer loop.

use crate::{
    mcp::ActiveTurnMcpSlot,
    permissions::build_permission_handler,
    projector::AcpTurnProjector,
    protocol::{AcpConfigOption, AcpPromptResult},
    session_pool::{
        AcpSessionManager, LaunchRequest, LiveAcpSession, apply_model_and_reasoning_strict,
        build_launch_fingerprint,
    },
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use minicore_host_core::{
    ExternalAgentRunner, ExternalAgentTurnRequest, ExternalPrepareOutcome, ExternalTurnHistoryMode,
    ExternalTurnSettlement, RemoteContinuityEvidence, extensions::ExternalDriverResolveRequest,
};
use minicore_host_protocol::{
    AgentSource, ExternalResumeCapability, Fault, FaultKind, ReasoningPreference,
    RemoteDeliveryState,
};
use minicore_host_runtime::model::{
    ModelDescriptor, ModelFinishReason, ModelUsageSource, ReasoningPreference as RuntimeReasoning,
};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

mod idle;
use idle::PromptClock;
pub(crate) use idle::ToolActivity;

pub struct AcpRunner {
    // Snapshot the instance at resolution, then pin the child that acknowledged
    // this Turn. A later slot replacement must not change its settlement.
    pub instance_id: Mutex<Option<u64>>,
    pub manager: Arc<AcpSessionManager>,
    pub config: ExternalDriverResolveRequest,
    pub usage_source: ModelUsageSource,
}
impl AcpRunner {
    async fn connect(
        &self,
        request: &ExternalAgentTurnRequest,
    ) -> Result<(tokio::sync::OwnedMutexGuard<Option<LiveAcpSession>>, bool), Fault> {
        let resume_id = match &request.history_mode {
            ExternalTurnHistoryMode::Resume { reference } => {
                if self.manager.adapter.recovery_scope().is_some()
                    && (reference.session_id.trim().is_empty()
                        || reference.external_agent
                            != AgentSource::External(self.manager.adapter.id().clone()))
                {
                    return Err(Fault::new(
                        FaultKind::SessionConfigConflict,
                        "invalid ACP recovery target",
                    ));
                }
                Some(reference.session_id.as_str())
            }
            ExternalTurnHistoryMode::Fresh | ExternalTurnHistoryMode::TextBootstrap { .. } => None,
            ExternalTurnHistoryMode::StructuredBootstrap { .. } => {
                return Err(unsupported_history());
            }
        };
        if request.cancellation.is_cancelled() {
            return Err(cancelled());
        }
        let launch = self
            .manager
            .prepare_launch(LaunchRequest::Turn(&self.config, request))
            .await?;
        if request.cancellation.is_cancelled() {
            return Err(cancelled());
        }

        let mut live_guard = self
            .manager
            .lock_session(&request.session_id, request.remote_generation)
            .await?;
        if request.cancellation.is_cancelled() {
            return Err(cancelled());
        }

        let system_prompt_append = (self.config.system_prompt_append_builder)();
        let mcp_tool_specs = self.config.tool_specs.as_slice();
        let launch_fingerprint = build_launch_fingerprint(
            &launch.spec,
            &self.config.workspace_cwd,
            &system_prompt_append,
            mcp_tool_specs,
        );

        if resume_id.is_some()
            && self.manager.adapter.resume_capability() == ExternalResumeCapability::ProcessLocal
            && live_guard
                .as_ref()
                .is_none_or(|live| Some(live.instance_id) != self.extension_instance_id())
        {
            return Err(Fault::new(
                FaultKind::TurnExternalSessionNotFound,
                "ACP process instance changed",
            ));
        }
        let needs_spawn = live_guard.as_ref().is_none_or(|live| {
            !live.client.is_alive()
                || resume_id != Some(live.acp_session_id.as_str())
                || live.launch_fingerprint != launch_fingerprint
        });
        if needs_spawn {
            if let Some(old) = live_guard.take() {
                old.client.session_close(&old.acp_session_id).await;
                old.client
                    .shutdown()
                    .await
                    .inspect_err(|err| request.sink.record_unconfirmed_cleanup(err.clone()))?;
            }
            let opened = self
                .manager
                .open_session(
                    &launch,
                    &self.config.workspace_cwd,
                    launch_fingerprint,
                    resume_id,
                    &system_prompt_append,
                    mcp_tool_specs,
                )
                .await?;
            *live_guard = Some(opened);
        } else {
            launch.check_current().await?;
        }

        Ok((live_guard, launch.spec.allow_builtin_tools))
    }

    async fn run_turn_inner(
        &self,
        mut request: ExternalAgentTurnRequest,
    ) -> Result<ExternalTurnSettlement, Fault> {
        let timeout = self
            .manager
            .adapter
            .prompt_idle_timeout(self.config.external_agent.as_ref())?
            .unwrap_or(self.config.model_timeout);
        let (mut live_guard, allow_builtin_tools) = self.connect(&request).await?;
        let mcp_tool_specs = self.config.tool_specs.as_slice();
        let live = live_guard.as_mut().expect("live ACP session initialized");
        // A dropped driver (including unwind) cannot leave a reusable session.
        let mut dirty = crate::session_pool::DirtyClient(Some(live.client.clone()));
        let reference = self.manager.session_reference(&live.acp_session_id);
        if self.manager.adapter.recovery_scope().is_none() {
            request.sink.register_provisional_remote(reference.clone());
        }
        let registered: Arc<std::collections::HashSet<String>> = Arc::new(
            mcp_tool_specs
                .iter()
                .map(|s| s.name().as_str().to_owned())
                .collect(),
        );
        live.tenant.update_specs(mcp_tool_specs.to_vec());

        // Enforce requested model and reasoning strictly (zero fallback!).
        let configured = tokio::select! {
            biased;
            _ = request.cancellation.cancelled() => Err(cancelled()),
            res = apply_model_and_reasoning_strict(
                &live.client,
                &live.acp_session_id,
                &mut live.config_options,
                &self.config.provider_model,
                self.config.reasoning,
            ) => res,
        };
        let team_tail_appender: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>> =
            self.config.team_snapshot_provider.as_ref().map(|provider| {
                let provider = Arc::clone(provider);
                let last_sent = Arc::clone(&live.last_team_snapshot);
                Arc::new(move || {
                    let current = provider()?;
                    let mut guard = last_sent.lock().expect("last_team_snapshot mutex poisoned");
                    if guard.as_deref() == Some(current.as_str()) {
                        return None;
                    }
                    *guard = Some(current.clone());
                    Some(current)
                }) as Arc<dyn Fn() -> Option<String> + Send + Sync>
            });
        let activity = ToolActivity::default();
        let setup = configured.and_then(|()| {
            live.tenant.install_turn(ActiveTurnMcpSlot {
                activity: activity.clone(),
                sink: Arc::clone(&request.sink),
                cancellation: request.cancellation.clone(),
                team_tail_appender: team_tail_appender.clone(),
            })
        });
        let turn_guard = match setup {
            Ok(guard) => guard,
            Err(err) => {
                self.discard(&mut live_guard, &request).await;
                dirty.0 = None;
                return Err(err);
            }
        };

        let (permission_tx, mut permission_rx) = mpsc::unbounded_channel();
        let adapter = self.manager.adapter.clone();
        let tools = registered.clone();
        let perm_handler = build_permission_handler(
            self.config.approval,
            allow_builtin_tools,
            move |request| adapter.classify_permission(request, &tools),
            Arc::clone(&request.sink),
            request.cancellation.clone(),
            permission_tx,
        );

        let normalize = |update: &Value| self.manager.adapter.normalize_tool_call(update);
        let mut projector = AcpTurnProjector::new(
            &normalize,
            request.loop_id,
            self.config.descriptor.model_ref.clone(),
            map_reasoning(self.config.reasoning),
            registered,
            Arc::clone(&request.sink),
        );

        let team = team_tail_appender.as_deref();
        let mut prompts = Prompts {
            all_stop_reasons_clean: true,
            ..Default::default()
        };
        let result: Result<(), Fault> = async {
            let mut text = match &mut request.history_mode {
                ExternalTurnHistoryMode::TextBootstrap { packed_prompt } => std::mem::take(packed_prompt),
                ExternalTurnHistoryMode::Fresh | ExternalTurnHistoryMode::Resume { .. } => std::mem::take(&mut request.prompt_text),
                ExternalTurnHistoryMode::StructuredBootstrap { .. } => return Err(unsupported_history()),
            };
            loop {
                if request.cancellation.is_cancelled() {
                    return Err(cancelled());
                }
                let (update_tx, mut update_rx) = mpsc::unbounded_channel();
                live.client.attach_session(live.acp_session_id.clone(), update_tx, perm_handler.clone());
                let mut best_result = None;
                let mut usage_seq = 0;
                let wave: Result<(), Fault> = async {
                    prompts.send(live, &text, team, &request).await?;
                    let mut clock = PromptClock::new(timeout, request.approval_active.clone(), &activity);
                    let mut before_steer = None;
                    loop {
                        let can_steer = clock.can_steer()
                            && before_steer.is_none_or(|n| n == 0 && !projector.has_unsettled_tools());
                        tokio::select! {
                            biased;
                            _ = request.cancellation.cancelled() => {
                                live.client.session_cancel(&live.acp_session_id).await;
                                return Err(cancelled());
                            }
                            reply = prompts.next_reply(&mut clock) => {
                                let (seq, response) = reply?;
                                if response.stop_reason.as_deref() == Some("end_turn") {
                                    prompts.prompts_confirmed_clean += 1;
                                } else {
                                    prompts.all_stop_reasons_clean = false;
                                }
                                select_prompt_result(&mut best_result, &mut usage_seq, seq, response);
                                if prompts.pending.is_empty() {
                                    return Ok(());
                                }
                                clock.reply(seq == prompts.prompts_sent);
                            }
                            Some(()) = async {
                                if before_steer.is_some() { Some(()) } else { request.steer_rx.recv().await }
                            }, if can_steer => {
                                // Drain only the FIFO prefix already queued at the wakeup.
                                // New updates cannot move the steer boundary forward.
                                if before_steer.take().is_none() {
                                    // Keep the wakeup until the queued updates and open tools settle.
                                    before_steer = Some(update_rx.len());
                                    continue;
                                }
                                if !request.sink.has_pending_steering() {
                                    continue;
                                }
                                projector.flush_permissions().await?;
                                projector.flush_open_wave_for_steer().await?;
                                if let Some(text) = request.sink.claim_steering() {
                                    prompts.steers_claimed += 1;
                                    if request.cancellation.is_cancelled() {
                                        return Err(cancelled());
                                    }
                                    projector.mark_steered();
                                    prompts.send(live, &text, team, &request).await?;
                                    clock.progress();
                                }
                            }
                            Some(event) = permission_rx.recv() => projector.record_permission(event).await?,
                            Some(update) = update_rx.recv() => {
                                if let Some(remaining) = &mut before_steer {
                                    *remaining = remaining.saturating_sub(1);
                                }
                                // Registration precedes the reader's next update, even when
                                // select polled the permission queue before it was ready.
                                for _ in 0..permission_rx.len() {
                                    if request.cancellation.is_cancelled() { return Err(cancelled()); }
                                    let Ok(event) = permission_rx.try_recv() else { break };
                                    projector.record_permission(event).await?;
                                }
                                clock.update(&update);
                                apply_config_update(&update, &mut live.config_options);
                                projector.handle_update(&update).await?;
                            }
                        }
                    }
                }.await;
                live.client.finish_session(&live.acp_session_id).await;
                while let Ok(event) = permission_rx.try_recv() {
                    projector.record_permission(event).await?;
                }
                while let Ok(update) = update_rx.try_recv() {
                    if request.cancellation.is_cancelled() { break; }
                    apply_config_update(&update, &mut live.config_options);
                    projector.handle_update(&update).await?;
                }
                let host_cancelled = request.cancellation.is_cancelled();
                let response = best_result.as_ref().map(|(_, r)| r);
                let (reason, status) = match finish_prompt_result(response, wave.err(), host_cancelled) {
                    Ok(reply) => classify_stop(reply.stop_reason.as_deref(), host_cancelled),
                    Err(error) => (ModelFinishReason::Unknown, Err(error)),
                };
                projector.finish(response, reason, host_cancelled).await?;
                status?;
                if request.cancellation.is_cancelled() {
                    return Err(cancelled());
                }
                let Some(next) = request.sink.try_complete_turn().await? else {
                    return Ok(());
                };
                projector.mark_steered();
                prompts.steers_claimed += 1;
                text = next;
            }
        }.await;
        drop(turn_guard);
        let clean = result.is_ok()
            && prompts.prompts_sent > 0
            && prompts.prompts_sent == prompts.prompts_confirmed_clean
            && prompts.steers_claimed == prompts.steers_sent
            && prompts.all_stop_reasons_clean
            && live.client.is_alive();
        let (delivery, continuity) = if clean {
            *self.instance_id.lock().expect("instance mutex poisoned") = Some(live.instance_id);
            let continuity = match self.manager.adapter.resume_capability() {
                ExternalResumeCapability::None => RemoteContinuityEvidence::None,
                capability => RemoteContinuityEvidence::Confirmed {
                    reference,
                    capability,
                },
            };
            (RemoteDeliveryState::Delivered, continuity)
        } else {
            self.discard(&mut live_guard, &request).await;
            let delivery = if prompts.dispatched {
                RemoteDeliveryState::UncertainOrInterrupted
            } else {
                RemoteDeliveryState::NotDispatched
            };
            (delivery, RemoteContinuityEvidence::None)
        };
        dirty.0 = None;
        Ok(ExternalTurnSettlement {
            result,
            delivery,
            continuity,
        })
    }

    async fn discard(&self, slot: &mut Option<LiveAcpSession>, request: &ExternalAgentTurnRequest) {
        if let Some(old) = slot.take()
            && let Err(cleanup) = self.manager.discard(old.client).await
        {
            request.sink.record_unconfirmed_cleanup(cleanup);
        }
    }
}

fn unsupported_history() -> Fault {
    Fault::new(
        FaultKind::SessionConfigInvalid,
        "ACP does not support structured history replay",
    )
}

pub(super) fn cancelled() -> Fault {
    Fault::new(FaultKind::TurnModelRequestFailed, "ACP turn was cancelled")
}

#[derive(Default)]
struct Prompts {
    dispatched: bool,
    prompts_sent: u64,
    prompts_confirmed_clean: u64,
    steers_claimed: u64,
    steers_sent: u64,
    all_stop_reasons_clean: bool,
    pending: FuturesUnordered<BoxFuture<'static, (u64, Result<AcpPromptResult, Fault>)>>,
}
impl Prompts {
    async fn next_reply(
        &mut self,
        clock: &mut PromptClock,
    ) -> Result<(u64, AcpPromptResult), Fault> {
        // Only the finite set of outstanding replies outranks expiry. Steers
        // that add requests and streaming updates are polled after this wait.
        tokio::select! {
            biased;
            Some((seq, reply)) = self.pending.next() => reply.map(|result| (seq, result)),
            fault = clock.expired() => Err(fault),
        }
    }

    async fn send(
        &mut self,
        live: &LiveAcpSession,
        text: &str,
        team: Option<&(dyn Fn() -> Option<String> + Send + Sync)>,
        request: &ExternalAgentTurnRequest,
    ) -> Result<(), Fault> {
        let prompt = match team.and_then(|f| f()) {
            Some(block) if text.is_empty() => block,
            Some(block) => format!("{text}\n\n{block}"),
            None => text.to_owned(),
        };
        let pending = live
            .client
            .start_session_prompt(&live.acp_session_id, &prompt, || {
                if request.cancellation.is_cancelled() {
                    return Err(cancelled());
                }
                if !self.dispatched {
                    request.sink.mark_business_input_dispatched();
                    self.dispatched = true;
                }
                Ok(())
            })
            .await?;
        if self.prompts_sent > 0 {
            self.steers_sent += 1;
        }
        self.prompts_sent += 1;
        let seq = self.prompts_sent;
        self.pending
            .push(Box::pin(async move { (seq, pending.wait(None).await) }));
        Ok(())
    }
}

fn select_prompt_result(
    best_result: &mut Option<(u64, AcpPromptResult)>,
    usage_seq: &mut u64,
    seq: u64,
    result: AcpPromptResult,
) {
    // The latest prompt sets the stop reason, even if its response omits usage.
    let (best_seq, best) = best_result.get_or_insert_default();
    if seq > *best_seq {
        *best_seq = seq;
        best.stop_reason = result.stop_reason;
    }
    if let Some(usage) = result.usage
        && seq > *usage_seq
    {
        *usage_seq = seq;
        best.usage = Some(usage);
    }
}

fn finish_prompt_result(
    result: Option<&AcpPromptResult>,
    last_error: Option<Fault>,
    cancelled: bool,
) -> Result<&AcpPromptResult, Fault> {
    match (cancelled, result, last_error) {
        (false, _, Some(err)) | (_, None, Some(err)) => Err(err),
        (_, Some(result), _) => Ok(result),
        (_, None, None) => Err(Fault::new(
            FaultKind::TurnModelRequestFailed,
            "ACP prompt ended without a result",
        )),
    }
}

fn classify_stop(
    stop: Option<&str>,
    host_cancelled: bool,
) -> (ModelFinishReason, Result<(), Fault>) {
    use ModelFinishReason::{Length, Refused, Stop, Unknown};
    let (reason, kind, message) = match stop {
        Some("end_turn") => return (Stop, Ok(())),
        Some("max_tokens") => (
            Length,
            FaultKind::TurnModelOutputLimit,
            "ACP reached the model output token limit",
        ),
        Some("max_turn_requests") => (
            Unknown,
            FaultKind::TurnModelRequestFailed,
            "ACP reached the request limit for this turn",
        ),
        Some("refusal") => (
            Refused,
            FaultKind::TurnModelResponseRejected,
            "ACP model refused the request",
        ),
        Some("cancelled") if host_cancelled => return (Unknown, Err(cancelled())),
        Some("cancelled") => (
            Unknown,
            FaultKind::TurnModelStreamInterrupted,
            "ACP peer interrupted the turn",
        ),
        _ => (
            Unknown,
            FaultKind::TurnModelRequestFailed,
            "ACP prompt returned a missing or unsupported stopReason",
        ),
    };
    (reason, Err(Fault::new(kind, message)))
}

fn apply_config_update(update: &Value, target: &mut Vec<AcpConfigOption>) {
    if let Some(opts) = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .filter(|s| *s == "config_option_update")
        .and_then(|_| update.get("configOptions"))
        .and_then(|v| serde_json::from_value::<Vec<AcpConfigOption>>(v.clone()).ok())
    {
        *target = opts;
    }
}

fn map_reasoning(pref: ReasoningPreference) -> RuntimeReasoning {
    match pref {
        ReasoningPreference::Auto => RuntimeReasoning::Auto,
        ReasoningPreference::Disabled => RuntimeReasoning::Disabled,
        ReasoningPreference::Low => RuntimeReasoning::Low,
        ReasoningPreference::Medium => RuntimeReasoning::Medium,
        ReasoningPreference::High => RuntimeReasoning::High,
        ReasoningPreference::XHigh => RuntimeReasoning::XHigh,
        ReasoningPreference::Max => RuntimeReasoning::Max,
        ReasoningPreference::Ultra => RuntimeReasoning::Ultra,
    }
}

impl ExternalAgentRunner for AcpRunner {
    fn recovery_scope(&self) -> Option<&str> {
        self.config.recovery_scope.as_deref()
    }

    fn extension_instance_id(&self) -> Option<u64> {
        *self.instance_id.lock().expect("instance mutex poisoned")
    }

    fn descriptor(&self) -> &ModelDescriptor {
        &self.config.descriptor
    }

    fn usage_source(&self) -> Option<&ModelUsageSource> {
        Some(&self.usage_source)
    }

    fn prepare_session<'a>(
        &'a self,
        request: &'a ExternalAgentTurnRequest,
    ) -> BoxFuture<'a, ExternalPrepareOutcome> {
        Box::pin(async move {
            if self.manager.adapter.recovery_scope().is_some() {
                return ExternalPrepareOutcome::Ready;
            }
            match &request.history_mode {
                ExternalTurnHistoryMode::Fresh | ExternalTurnHistoryMode::TextBootstrap { .. } => {
                    ExternalPrepareOutcome::Ready
                }
                ExternalTurnHistoryMode::StructuredBootstrap { .. } => {
                    ExternalPrepareOutcome::Failed(unsupported_history())
                }
                ExternalTurnHistoryMode::Resume { .. } => match self.connect(request).await {
                    Ok(_) => ExternalPrepareOutcome::Ready,
                    Err(fault) if fault.kind() == Some(FaultKind::TurnExternalSessionNotFound) => {
                        let mut key = self.config.key.clone();
                        key.session_id = request.session_id.clone();
                        key.remote_generation = request.remote_generation;
                        self.manager.close_session(&key);
                        ExternalPrepareOutcome::RemoteSessionNotFound {
                            reason: fault.message().to_owned(),
                        }
                    }
                    Err(fault) => ExternalPrepareOutcome::Failed(fault),
                },
            }
        })
    }

    fn run_turn(&self, request: ExternalAgentTurnRequest) -> BoxFuture<'_, ExternalTurnSettlement> {
        Box::pin(async move {
            self.run_turn_inner(request)
                .await
                .unwrap_or_else(ExternalTurnSettlement::not_dispatched)
        })
    }
}

#[cfg(test)]
#[path = "runner_tests.rs"]
mod tests;

#[cfg(test)]
mod continuity_tests;
