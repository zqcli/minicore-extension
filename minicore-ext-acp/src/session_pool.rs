//! Per-session ACP process lifecycle pooling, launch fingerprinting,
//! session open/resume, and strict model/reasoning configuration.

use crate::{
    AcpAdapter, AcpLaunchSpec, AcpRecoveryScope,
    mcp::{McpServer, McpTenantHandle},
    protocol::{AcpClient, AcpConfigOption, AcpSessionOpened, RpcReply},
    runner::cancelled,
    selection::build_launch_fingerprint,
};
use crate::{
    ToolEnvironmentExclusions,
    host::{
        ExternalAgentCompactionRequest, ExternalAgentTurnRequest, ExternalAgentTurnSink,
        ExternalDriverResolveRequest, ExternalSessionKey,
    },
    shutdown::ShutdownTracker,
};
use minicore_host_protocol::{
    AgentSource, ExternalAgentConfig, ExternalResumeCapability, ExternalSessionRef, Fault,
    FaultKind, SessionId,
};
use minicore_host_runtime::tools::ToolSpec;
use serde_json::json;
use std::{
    collections::HashMap,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::Mutex as AsyncMutex;

const INIT_TIMEOUT: Duration = Duration::from_secs(60);
const SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(60);

const MCP_DISCOVERY_WAIT: Duration = Duration::from_secs(8);

pub(super) struct LiveAcpSession {
    pub(super) instance_id: u64,
    pub(super) client: AcpClient,
    pub(super) acp_session_id: String,
    pub(super) config_options: Vec<AcpConfigOption>,
    pub(super) tenant: McpTenantHandle,
    pub(super) launch_fingerprint: String,
    pub(super) supports_system_prompt_append: bool,
    pub(super) process_fingerprint: String,
    pub(super) last_team_snapshot: Arc<Mutex<Option<String>>>,
}

pub(super) type SessionSlot = Arc<AsyncMutex<Option<LiveAcpSession>>>;

pub(super) enum LaunchRequest<'a> {
    Turn(
        &'a ExternalDriverResolveRequest,
        &'a ExternalAgentTurnRequest,
    ),
    Compact(&'a ExternalAgentCompactionRequest),
    Prepare {
        sink: &'a dyn ExternalAgentTurnSink,
        config: Option<&'a ExternalAgentConfig>,
        exclusions: &'a ToolEnvironmentExclusions,
        cancellation: &'a tokio_util::sync::CancellationToken,
    },
}

pub(super) struct PreparedLaunch<'a> {
    pub spec: AcpLaunchSpec,
    request: LaunchRequest<'a>,
    config: Option<&'a ExternalAgentConfig>,
    resolve_scope: Option<AcpRecoveryScope>,
    expected_scope: Option<&'a str>,
    exclusions: &'a ToolEnvironmentExclusions,
    adapter: Arc<dyn AcpAdapter>,
}

impl PreparedLaunch<'_> {
    pub(super) async fn cancellable<T>(
        &self,
        operation: impl Future<Output = Result<T, Fault>>,
    ) -> Result<T, Fault> {
        let cancellation = match self.request {
            LaunchRequest::Turn(_, turn) => &turn.cancellation,
            LaunchRequest::Compact(request) => &request.cancellation,
            LaunchRequest::Prepare { cancellation, .. } => cancellation,
        };
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(cancelled()),
            result = operation => result,
        }
    }

    pub(super) async fn check_current(&self) -> Result<(), Fault> {
        let sink = match self.request {
            LaunchRequest::Turn(_, turn) => turn.sink.as_ref(),
            LaunchRequest::Compact(req) => req.sink.as_ref(),
            LaunchRequest::Prepare { sink, .. } => sink,
        };
        let latest = self.cancellable(sink.exclusions()).await?;
        if &latest != self.exclusions
            && self
                .adapter
                .resolve_launch(self.config, &latest)
                .ok()
                .as_ref()
                != Some(&self.spec)
        {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "Host environment exclusions changed during ACP launch; retry the request",
            ));
        }
        let current = if let Some(resolve) = self.resolve_scope {
            let config = self.config.cloned();
            let exclusions = latest;
            Some(
                tokio::task::spawn_blocking(move || resolve(config.as_ref(), &exclusions))
                    .await
                    .map_err(|_| {
                        Fault::new(
                            FaultKind::HostInternalUnexpected,
                            "ACP recovery scope check failed",
                        )
                    })??,
            )
        } else {
            None
        };
        if current.as_deref() != self.expected_scope {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "ACP recovery scope changed during launch",
            ));
        }
        Ok(())
    }
}

/// Shared registry of live per-Session ACP processes and the loopback
/// Streamable HTTP MCP server.
pub struct AcpSessionManager {
    pub adapter: Arc<dyn AcpAdapter>,
    mcp: AsyncMutex<Option<McpServer>>,
    sessions: Mutex<HashMap<(SessionId, u64), SessionSlot>>,
    pub tracker: Arc<ShutdownTracker>,
}

impl AcpSessionManager {
    pub fn new(adapter: Arc<dyn AcpAdapter>) -> Self {
        Self {
            adapter,
            mcp: Default::default(),
            sessions: Default::default(),
            tracker: Default::default(),
        }
    }

    pub(super) async fn ensure_mcp_server(&self) -> Result<McpServer, Fault> {
        let mut guard = self.mcp.lock().await;
        if let Some(server) = guard.as_ref() {
            if server.is_alive() {
                return Ok(server.clone());
            }
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "loopback MCP server is no longer running",
            ));
        }
        let server = McpServer::bind().await?;
        *guard = Some(server.clone());
        Ok(server)
    }

    fn session_slot(&self, key: &(SessionId, u64)) -> Result<SessionSlot, Fault> {
        let mut guard = self.sessions.lock().expect("sessions mutex poisoned");
        if self.tracker.closing() {
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "ACP sessions are shutting down",
            ));
        }

        Ok(Arc::clone(
            guard
                .entry(key.clone())
                .or_insert_with(|| Arc::new(AsyncMutex::new(None))),
        ))
    }

    // Resolution must not create a slot or start a process. The Host serializes
    // turns; an absent, busy or dead child cannot prove local continuity.
    pub(super) fn live_instance(&self, key: &ExternalSessionKey) -> Option<u64> {
        let sessions = self.sessions.lock().expect("sessions mutex poisoned");
        let slot = sessions.get(&(key.session_id.clone(), key.remote_generation))?;
        let guard = slot.try_lock().ok()?;
        let live = guard.as_ref()?;
        live.client.is_alive().then_some(live.instance_id)
    }

    pub(super) async fn lock_session(
        &self,
        id: &SessionId,
        remote_generation: u64,
    ) -> Result<tokio::sync::OwnedMutexGuard<Option<LiveAcpSession>>, Fault> {
        let key = (id.clone(), remote_generation);
        let slot = self.session_slot(&key)?;
        let guard = slot.clone().lock_owned().await;
        // Close may have detached and drained this slot while we were queued.
        if !self
            .sessions
            .lock()
            .expect("sessions mutex poisoned")
            .get(&key)
            .is_some_and(|current| Arc::ptr_eq(current, &slot))
        {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "ACP session closed during acquisition",
            ));
        }
        Ok(guard)
    }

    // Both close and shutdown hold the sessions mutex until cleanup is tracked.
    // After the shutdown fence no new slot can be added or detached.
    fn schedule_close(&self, slot: SessionSlot) {
        self.tracker.spawn(async move {
            if let Some(live) = slot.lock().await.take() {
                live.client.session_close(&live.acp_session_id).await;
                live.client.shutdown().await?;
            }
            Ok(())
        });
    }
    pub fn close_session(&self, key: &ExternalSessionKey) {
        let mut sessions = self.sessions.lock().expect("sessions mutex poisoned");
        if let Some(slot) = sessions.remove(&(key.session_id.clone(), key.remote_generation)) {
            self.schedule_close(slot);
        }
    }

    pub async fn shutdown_all(&self) -> Result<(), Fault> {
        {
            let mut sessions = self.sessions.lock().expect("sessions mutex poisoned");
            self.tracker.stop_new_business();
            for slot in sessions.values() {
                self.schedule_close(Arc::clone(slot));
            }
            sessions.clear();
        }
        let mut first_err = self.tracker.drain().await.err();
        let server = self.mcp.lock().await.clone();
        if let Some(server) = server {
            match server.shutdown().await {
                Ok(()) => *self.mcp.lock().await = None,
                Err(err) => {
                    first_err.get_or_insert(err);
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    pub(super) async fn discard(&self, client: AcpClient) -> Result<(), Fault> {
        client.force_close();
        // Keep shutdown tracked if the caller is dropped, but fence reuse on reap.
        let (tx, done) = tokio::sync::oneshot::channel();
        self.tracker.spawn(async move {
            let result = client.shutdown().await;
            let _ = tx.send(result.clone());
            result
        });
        let failed = || {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "ACP client cleanup task failed",
            )
        };
        done.await.map_err(|_| failed())?
    }

    pub(super) async fn prepare_launch<'a>(
        &self,
        request: LaunchRequest<'a>,
    ) -> Result<PreparedLaunch<'a>, Fault> {
        let (config, exclusions, expected_scope) = match request {
            LaunchRequest::Turn(config, _) => (
                config.external_agent.as_ref(),
                &config.environment_exclusions,
                config.recovery_scope.as_deref(),
            ),
            LaunchRequest::Compact(req) => (
                req.external_agent.as_ref(),
                &req.environment_exclusions,
                req.recovery_scope.as_deref(),
            ),
            LaunchRequest::Prepare {
                config, exclusions, ..
            } => (config, exclusions, None),
        };

        let spec = self.adapter.prepare_launch(config, exclusions).await?;
        Ok(PreparedLaunch {
            spec,
            request,
            config,
            resolve_scope: self.adapter.recovery_scope(),
            expected_scope,
            exclusions,
            adapter: self.adapter.clone(),
        })
    }

    pub(super) fn session_reference(&self, id: &str) -> ExternalSessionRef {
        ExternalSessionRef {
            resume_domain: None,
            external_agent: AgentSource::External(self.adapter.id().clone()),
            session_id: id.to_owned(),
        }
    }

    pub(super) async fn create_recoverable_session(
        &self,
        client: &AcpClient,
        prepared: &PreparedLaunch<'_>,
        params: serde_json::Value,
    ) -> Result<AcpSessionOpened, Fault> {
        let LaunchRequest::Turn(_, request) = prepared.request else {
            return Err(Fault::new(
                FaultKind::HostInternalUnexpected,
                "ACP creation requires a turn",
            ));
        };

        if request.cancellation.is_cancelled() {
            return Err(cancelled());
        }
        request.sink.begin_remote_creation().await?;
        if request.cancellation.is_cancelled() {
            request.sink.abort_remote_creation().await?;
            return Err(cancelled());
        }

        // The callback runs under the stdin lock. From there even a failed
        // write may have delivered bytes. Prefer a ready reply to cancellation.
        let write_started = std::sync::atomic::AtomicBool::new(false);
        let reply = {
            let create = client.session_new_before_write(params, SESSION_OPEN_TIMEOUT, || {
                if request.cancellation.is_cancelled() {
                    return Err(cancelled());
                }
                write_started.store(true, Ordering::Release);
                Ok(())
            });
            tokio::pin!(create);
            tokio::select! {
                biased;
                result = &mut create => result,
                _ = request.cancellation.cancelled() => {
                    if write_started.load(Ordering::Acquire) {
                        // Keep the request routable for a late ID. Reserve the rest
                        // of the Host's 10s grace for bind and child cleanup.
                        tokio::time::timeout(Duration::from_secs(6), create)
                            .await.unwrap_or_else(|_| Err(cancelled()))
                    } else {
                        Err(cancelled())
                    }
                }
            }
        };
        let value = match reply {
            Ok(RpcReply::Success(value)) => value,
            Ok(RpcReply::Rejected(error)) => {
                if let Err(rollback) = request.sink.abort_remote_creation().await {
                    tracing::warn!(
                        code = rollback.code(),
                        "ACP creation rollback failed after rejection"
                    );
                }
                return Err(error);
            }
            Err(error) => {
                if !write_started.load(Ordering::Acquire) {
                    request.sink.abort_remote_creation().await?;
                }
                return Err(error);
            }
        };
        // A malformed configOptions cannot invalidate a successful creation.
        let id = value["sessionId"]
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::TurnModelRequestFailed,
                    "ACP did not provide a recoverable session ID",
                )
            })?;
        let reference = self.session_reference(id);
        request.sink.persist_recovery(reference).await?;
        client.decode_new_session(value)
    }

    pub(super) async fn open_session(
        &self,
        prepared: &PreparedLaunch<'_>,
        workspace_cwd: &Path,
        resume_session_id: Option<&str>,
        system_prompt_append: &str,
        mcp_tool_specs: &[ToolSpec],
    ) -> Result<LiveAcpSession, Fault> {
        // This path always spawns a new process, including for compaction.
        let strict = prepared.resolve_scope.is_some();
        if strict && resume_session_id.is_some_and(|id| id.trim().is_empty()) {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "invalid ACP recovery target",
            ));
        }
        if resume_session_id.is_some()
            && self.adapter.resume_capability() != ExternalResumeCapability::Durable
        {
            return Err(Fault::new(
                FaultKind::TurnExternalSessionNotFound,
                "ACP conversation cannot survive process replacement",
            ));
        }
        let mcp_server = self.ensure_mcp_server().await?;
        let tenant =
            mcp_server.register_tenant(mcp_tool_specs.to_vec(), self.adapter.mcp_tool_meta())?;

        let auth_message = self.adapter.auth_required_message();
        let auth_prefix = self.adapter.auth_prompt_prefix();
        let launch = &prepared.spec;
        static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
        let instance_id = loop {
            let current = NEXT_INSTANCE.load(Ordering::Relaxed);
            let Some(next) = current.checked_add(1) else {
                return Err(Fault::new(
                    FaultKind::HostInternalUnexpected,
                    "ACP instance IDs exhausted",
                ));
            };
            if NEXT_INSTANCE
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                break current;
            }
        };
        prepared.check_current().await?;
        if match prepared.request {
            LaunchRequest::Turn(_, turn) => turn.cancellation.is_cancelled(),
            LaunchRequest::Compact(req) => req.cancellation.is_cancelled(),
            LaunchRequest::Prepare { cancellation, .. } => cancellation.is_cancelled(),
        } {
            return Err(cancelled());
        }
        let client = AcpClient::spawn(
            &launch.command,
            &launch.args,
            workspace_cwd,
            &launch.env,
            auth_message,
            auth_prefix,
            self.adapter.preserve_rpc_errors(),
        )?;
        let mut opening = DirtyClient(Some(client.clone()));
        let result = async {
            let init = prepared
                .cancellable(client.initialize("minicore", env!("CARGO_PKG_VERSION"), INIT_TIMEOUT))
                .await?;

            let supports_system_prompt_append = self
                .adapter
                .parse_peer_capabilities(&init.agent_capabilities)
                .system_prompt_append;

            let mcp_servers = if mcp_tool_specs.is_empty() {
                Vec::new()
            } else if !init.supports_http_mcp() {
                return Err(Fault::new(
                    FaultKind::TurnModelRequestFailed,
                    "ACP server did not advertise HTTP MCP support",
                ));
            } else {
                vec![tenant.mcp_server_entry()]
            };
            let meta = if !system_prompt_append.trim().is_empty() && supports_system_prompt_append {
                self.adapter.session_meta(system_prompt_append)
            } else {
                None
            };

            let mut params = json!({
                "cwd": workspace_cwd.display().to_string(),
                "mcpServers": mcp_servers,
            });
            if let Some(m) = meta {
                params["_meta"] = m;
            }
            let opened = if let Some(resume_id) = resume_session_id {
                params["sessionId"] = json!(resume_id);
                let mut resumed = prepared
                    .cancellable(client.session_resume(params, SESSION_OPEN_TIMEOUT))
                    .await?;
                if resumed.session_id.is_empty() {
                    resumed.session_id = resume_id.to_owned();
                } else if resumed.session_id != resume_id {
                    return Err(Fault::new(
                        FaultKind::TurnModelRequestFailed,
                        "ACP resumed a different conversation than requested",
                    ));
                }
                resumed
            } else if strict {
                self.create_recoverable_session(&client, prepared, params)
                    .await?
            } else {
                prepared
                    .cancellable(client.session_new(params, SESSION_OPEN_TIMEOUT))
                    .await?
            };

            if !mcp_tool_specs.is_empty() {
                prepared
                    .cancellable(async {
                        tenant.wait_for_tools_listed(MCP_DISCOVERY_WAIT).await;
                        Ok(())
                    })
                    .await?;
            }

            Ok((opened, supports_system_prompt_append))
        }
        .await;
        opening.0 = None;
        let (opened, supports_system_prompt_append) = match result {
            Ok(value) => value,
            Err(error) => {
                if let Err(cleanup) = self.discard(client).await {
                    match prepared.request {
                        LaunchRequest::Turn(_, turn) => {
                            turn.sink.record_unconfirmed_cleanup(cleanup)
                        }
                        LaunchRequest::Compact(req) => req.sink.record_unconfirmed_cleanup(cleanup),
                        LaunchRequest::Prepare { .. } => self.tracker.record(cleanup),
                    }
                }
                return Err(error);
            }
        };
        Ok(LiveAcpSession {
            instance_id,
            client,
            acp_session_id: opened.session_id,
            config_options: opened.config_options,
            tenant,
            supports_system_prompt_append,
            launch_fingerprint: build_launch_fingerprint(
                launch,
                workspace_cwd,
                if supports_system_prompt_append {
                    system_prompt_append
                } else {
                    ""
                },
                mcp_tool_specs,
            ),
            process_fingerprint: build_launch_fingerprint(launch, workspace_cwd, "", &[]),
            last_team_snapshot: Arc::new(Mutex::new(None)),
        })
    }
}

pub(super) struct DirtyClient(pub Option<AcpClient>);
impl Drop for DirtyClient {
    fn drop(&mut self) {
        if let Some(client) = &self.0 {
            client.force_close();
        }
    }
}
