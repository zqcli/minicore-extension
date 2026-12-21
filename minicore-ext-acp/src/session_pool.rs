//! Per-session ACP process lifecycle pooling, launch fingerprinting,
//! session open/resume, and strict model/reasoning configuration.

use crate::{
    AcpAdapter, AcpLaunchSpec, AcpRecoveryScope,
    mcp::{McpServer, McpTenantHandle},
    protocol::{AcpClient, AcpConfigOption, AcpSessionOpened, RpcReply},
    runner::cancelled,
};
use minicore_host_core::{
    ExternalAgentCompactionRequest, ExternalAgentTurnRequest, ToolEnvironmentExclusions,
    extensions::{ExternalDriverResolveRequest, ExternalSessionKey},
};
use minicore_host_protocol::{
    AgentSource, ExternalAgentConfig, ExternalResumeCapability, ExternalSessionRef, Fault,
    FaultKind, ReasoningPreference, SessionId,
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
const CONFIG_TIMEOUT: Duration = Duration::from_secs(30);
const MCP_DISCOVERY_WAIT: Duration = Duration::from_secs(8);

pub(super) struct LiveAcpSession {
    pub(super) instance_id: u64,
    pub(super) client: AcpClient,
    pub(super) acp_session_id: String,
    pub(super) config_options: Vec<AcpConfigOption>,
    pub(super) tenant: McpTenantHandle,
    pub(super) launch_fingerprint: String,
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
}

pub(super) struct PreparedLaunch<'a> {
    pub spec: AcpLaunchSpec,
    request: LaunchRequest<'a>,
    config: Option<&'a ExternalAgentConfig>,
    resolve_scope: Option<AcpRecoveryScope>,
    expected_scope: Option<&'a str>,
    exclusions: &'a ToolEnvironmentExclusions,
    names: Vec<String>,
}

impl PreparedLaunch<'_> {
    async fn cancellable<T>(
        &self,
        operation: impl Future<Output = Result<T, Fault>>,
    ) -> Result<T, Fault> {
        let LaunchRequest::Turn(_, turn) = self.request else {
            return operation.await;
        };
        tokio::select! {
            biased;
            _ = turn.cancellation.cancelled() => Err(cancelled()),
            result = operation => result,
        }
    }

    pub(super) async fn check_current(&self) -> Result<(), Fault> {
        let current = if let Some(resolve) = self.resolve_scope {
            let config = self.config.cloned();
            let exclusions = self.exclusions.clone();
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
        self.check_exclusions()
    }

    // A new exclusion can invalidate aliases, arguments or filesystem paths.
    // Never repair a stale launch by deleting individual destination keys.
    fn check_exclusions(&self) -> Result<(), Fault> {
        if self.names != self.exclusions.names() {
            return Err(Fault::new(
                FaultKind::SessionConfigConflict,
                "Host environment exclusions changed during ACP launch; retry the request",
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
    tracker: minicore_host_core::extensions::ShutdownTracker,
    runtime: std::sync::OnceLock<tokio::runtime::Handle>,
}

impl AcpSessionManager {
    pub fn new(adapter: Arc<dyn AcpAdapter>) -> Self {
        Self {
            adapter,
            mcp: Default::default(),
            sessions: Default::default(),
            tracker: Default::default(),
            runtime: Default::default(),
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
        if self.tracker.business_token().is_none() {
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "ACP sessions are shutting down",
            ));
        }
        self.runtime.get_or_init(tokio::runtime::Handle::current);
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
        let task = self
            .runtime
            .get()
            .expect("runtime recorded when opening slot")
            .spawn(async move {
                if let Some(live) = slot.lock().await.take() {
                    live.client.session_close(&live.acp_session_id).await;
                    live.client.shutdown().await?;
                }
                Ok(())
            });
        self.tracker
            .register_cleanup(task)
            .expect("cleanup registered before drain fence");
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
        let mut first_err = self
            .tracker
            .cancel_and_drain()
            .await
            .err()
            .and_then(|errors| errors.into_iter().next());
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
        let task = tokio::spawn(async move {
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
        if let Err(task) = self.tracker.register_cleanup(task) {
            return task.await.map_err(|_| failed())?;
        }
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
                req.config.external_agent.as_deref(),
                &req.environment_exclusions,
                req.recovery_scope.as_deref(),
            ),
        };
        let names = exclusions.names();
        let spec = self.adapter.prepare_launch(config, exclusions).await?;
        Ok(PreparedLaunch {
            spec,
            request,
            config,
            resolve_scope: self.adapter.recovery_scope(),
            expected_scope,
            exclusions,
            names,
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
        prepared.check_exclusions()?;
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
        let mut write_started = false;
        let reply = tokio::select! {
            biased;
            result = client.session_new_before_write(params, SESSION_OPEN_TIMEOUT, || {
                if request.cancellation.is_cancelled() {
                    return Err(cancelled());
                }
                write_started = true;
                Ok(())
            }) => result,
            _ = request.cancellation.cancelled() => Err(cancelled()),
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
                if !write_started {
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
        launch_fingerprint: String,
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
        prepared.check_current().await?;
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
        if let LaunchRequest::Turn(_, turn) = prepared.request
            && turn.cancellation.is_cancelled()
        {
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

            Ok(opened)
        }
        .await;
        opening.0 = None;
        let opened = match result {
            Ok(value) => value,
            Err(error) => {
                if let Err(cleanup) = self.discard(client).await {
                    match prepared.request {
                        LaunchRequest::Turn(_, turn) => {
                            turn.sink.record_unconfirmed_cleanup(cleanup)
                        }
                        LaunchRequest::Compact(req) => req.record_unconfirmed_cleanup(cleanup),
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
            launch_fingerprint,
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

pub(super) fn build_launch_fingerprint(
    launch: &AcpLaunchSpec,
    workspace_cwd: &Path,
    system_prompt_append: &str,
    mcp_tool_specs: &[ToolSpec],
) -> String {
    let mut hash = Fnv1a64::new();
    hash.write_u64(launch.env.len() as u64);
    for (key, value) in &launch.env {
        hash.write_str(key);
        hash.write_str(value);
    }
    hash.write_str(system_prompt_append);
    hash.write_u64(mcp_tool_specs.len() as u64);
    for spec in mcp_tool_specs {
        hash.write_str(spec.name().as_str());
        hash.write_str(spec.description().as_str());
        if let Ok(schema_json) = serde_json::to_string(spec.input_schema()) {
            hash.write_str(&schema_json);
        }
    }
    format!(
        "{}|{:?}|{}|{}|{:016x}",
        launch.command,
        launch.args,
        launch.profile_name,
        workspace_cwd.display(),
        hash.finish()
    )
}

struct Fnv1a64(u64);

impl Fnv1a64 {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn write_u64(&mut self, v: u64) {
        self.write_bytes(&v.to_le_bytes());
    }

    fn write_str(&mut self, s: &str) {
        self.write_u64(s.len() as u64);
        self.write_bytes(s.as_bytes());
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// Strictly selects `provider_model` and optional `reasoning` on the ACP session.
/// Never falls back silently if ACP does not offer the requested model or refuses it.
pub(super) async fn apply_model_and_reasoning_strict(
    client: &AcpClient,
    session_id: &str,
    config_options: &mut Vec<AcpConfigOption>,
    provider_model: &str,
    reasoning: ReasoningPreference,
) -> Result<(), Fault> {
    let model_opt = config_options
        .iter()
        .find(|o| o.id == "model" || o.category.as_deref() == Some("model"));
    let Some(model_opt) = model_opt else {
        return Err(Fault::new(
            FaultKind::SessionConfigInvalid,
            format!(
                "ACP session did not advertise a selectable model option for `{provider_model}`"
            ),
        ));
    };
    let available = model_opt.values();
    if !available.is_empty() && !available.iter().any(|v| v == provider_model) {
        return Err(Fault::new(
            FaultKind::SessionConfigInvalid,
            format!(
                "ACP does not offer model `{provider_model}` for this profile (available: {})",
                available.join(", ")
            ),
        ));
    }
    let model_config_id = model_opt.id.clone();
    if model_opt.current_value.as_deref() != Some(provider_model) {
        let updated = client
            .session_set_config_option(session_id, &model_config_id, provider_model, CONFIG_TIMEOUT)
            .await?;
        if !updated.is_empty() {
            *config_options = updated;
        }
        let actual = config_options
            .iter()
            .find(|o| o.id == model_config_id || o.category.as_deref() == Some("model"))
            .and_then(|o| o.current_value.as_deref());
        if actual != Some(provider_model) {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                format!(
                    "ACP kept model {:?} after requesting `{provider_model}`",
                    actual.unwrap_or("<unknown>")
                ),
            ));
        }
    }

    if let Some(target_effort) = reasoning_to_effort(reasoning) {
        let effort_opt = config_options
            .iter()
            .find(|o| o.category.as_deref() == Some("thought_level") || o.id == "thought_level")
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP model `{provider_model}` did not advertise a selectable reasoning option for `{target_effort}`"
                    ),
                )
            })?;
        let offered = effort_opt.values();
        let matched = offered
            .iter()
            .find(|v| v.eq_ignore_ascii_case(target_effort))
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP model `{provider_model}` does not support reasoning `{target_effort}` (available: {})",
                        offered.join(", ")
                    ),
                )
            })?;
        let effort_id = effort_opt.id.clone();
        if effort_opt.current_value.as_deref() != Some(matched.as_str()) {
            let updated = client
                .session_set_config_option(session_id, &effort_id, matched, CONFIG_TIMEOUT)
                .await?;
            if !updated.is_empty() {
                *config_options = updated;
            }
            let actual = config_options
                .iter()
                .find(|o| o.id == effort_id || o.category.as_deref() == Some("thought_level"))
                .and_then(|o| o.current_value.as_deref());
            if actual != Some(matched.as_str()) {
                return Err(Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP kept reasoning {:?} after requesting `{target_effort}`",
                        actual.unwrap_or("<unknown>")
                    ),
                ));
            }
        }
    }

    Ok(())
}

fn reasoning_to_effort(pref: ReasoningPreference) -> Option<&'static str> {
    match pref {
        ReasoningPreference::Auto => None,
        ReasoningPreference::Disabled => Some("disabled"),
        ReasoningPreference::Low => Some("low"),
        ReasoningPreference::Medium => Some("medium"),
        ReasoningPreference::High => Some("high"),
        ReasoningPreference::XHigh => Some("xhigh"),
        ReasoningPreference::Max => Some("max"),
        ReasoningPreference::Ultra => Some("ultra"),
    }
}
