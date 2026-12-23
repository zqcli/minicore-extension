//! MiniCore process driver v4. The reader owns admission and cancellation;
//! independently running requests may all await callbacks on that same reader.
use crate::{
    AcpAdapter, ToolEnvironmentExclusions,
    callbacks::Callbacks,
    control::Prepare,
    host::{
        ExternalAgentCompactionRequest, ExternalAgentTurnRequest, ExternalDriverResolveRequest,
        ExternalSessionKey, ExternalTurnSettlement, RemoteContinuityEvidence,
    },
    rpc::{self, Frame, Rpc, fault},
    runner::AcpRunner,
    session_pool::AcpSessionManager,
};
use minicore_host_protocol::{
    ApprovalMode, ExternalAgentConfig, ExternalResumeCapability, Fault, ReasoningPreference,
    RemoteDeliveryState, SessionId,
};
use minicore_host_runtime::{LoopId, tools::ToolSpec};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::{sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;

const EXT_PROTOCOL_VERSION: u32 = 4;
const REQUIRED: [&str; 3] = [
    "driver.strict_recovery",
    "driver.idle_timeout",
    "driver.host_tool_cancel",
];

fn params<T: DeserializeOwned>(frame: &Frame) -> Result<T, Fault> {
    serde_json::from_str(frame.params.as_deref().map_or("{}", |v| v.get()))
        .map_err(|_| fault("invalid process driver parameters"))
}
#[derive(Deserialize)]
struct Initialize {
    ext_protocol_version: u32,
    #[serde(default)]
    host_capabilities: Vec<String>,
    logging: Option<String>,
}
fn initialize(adapter: &dyn AcpAdapter, p: &Initialize) -> Result<Value, Fault> {
    if p.ext_protocol_version != EXT_PROTOCOL_VERSION
        || !REQUIRED
            .iter()
            .all(|cap| p.host_capabilities.iter().any(|v| v == cap))
    {
        return Err(fault(
            "upgrade MiniCore Host to >= 0.26.12 (v4 driver.strict_recovery, driver.idle_timeout and driver.host_tool_cancel required)",
        ));
    }
    let strict = adapter.recovery_scope().is_some();
    let capability = adapter.resume_capability();
    let durable = capability == ExternalResumeCapability::Durable;
    let mut driver = json!({
        "system_prompt_append": true,
        "dynamic_prompt_fragments": false,
        "compaction": durable && adapter.compact_command().is_some(),
        "approval": true,
        "resume_capability": capability,
        "structured_history_replay": false,
        "chunked_history_import": false,
        "separate_session_prepare": !strict,
        "strict_recovery": strict,
        "idle_timeout": true,
    });
    if durable && !strict {
        driver["resume_domain"] = json!(adapter.id().as_str());
    }
    Ok(json!({"ext_protocol_version":EXT_PROTOCOL_VERSION,"driver":driver}))
}

#[derive(Deserialize)]
struct Inspect {
    mode: String,
    external_agent: Option<ExternalAgentConfig>,
    #[serde(default)]
    excluded_env_vars: Vec<String>,
}
// Serialize the ordered config directly. A serde_json::Value round trip would
// sort the outer keys and silently change persisted configuration fingerprints.
#[derive(Serialize)]
#[serde(untagged)]
enum Inspection {
    Validate {
        normalized_config: Option<ExternalAgentConfig>,
    },
    Runtime {
        recovery_scope: Option<String>,
        profile_name: String,
        idle_timeout_ms: Option<u64>,
    },
}
fn inspect(adapter: &dyn AcpAdapter, p: Inspect) -> Result<Inspection, Fault> {
    let config = p.external_agent.as_ref();
    match p.mode.as_str() {
        "validate" => Ok(Inspection::Validate {
            normalized_config: adapter.normalize_config(config)?,
        }),
        "runtime" => {
            let exclusions = ToolEnvironmentExclusions::new(p.excluded_env_vars);
            let recovery_scope = adapter
                .recovery_scope()
                .map(|f| f(config, &exclusions))
                .transpose()?;
            let profile_name = adapter.resolve_launch(config, &exclusions)?.profile_name;
            let idle_timeout_ms = adapter
                .prompt_idle_timeout(config)?
                .map(|d| u64::try_from(d.as_millis()).map_err(|_| fault("idle timeout overflow")))
                .transpose()?;
            Ok(Inspection::Runtime {
                recovery_scope,
                profile_name,
                idle_timeout_ms,
            })
        }
        _ => Err(fault("unknown config inspection mode")),
    }
}

#[derive(Deserialize)]
struct Input {
    role: String,
    content: String,
}
#[derive(Deserialize)]
struct Work {
    session_id: SessionId,
    remote_generation: u64,
    model: String,
    workspace: PathBuf,
    external_agent: Option<ExternalAgentConfig>,
    callback_token: String,
    expected_recovery_scope: Option<String>,
    model_timeout_ms: Option<u64>,
    effective_idle_timeout_ms: Option<u64>,
    #[serde(default)]
    excluded_env_vars: Vec<String>,
    reasoning: ReasoningPreference,
    remote_session_id: Option<String>,
    resume_remote_session_id: Option<String>,
    #[serde(default)]
    input_messages: Vec<Input>,
    #[serde(default)]
    host_tool_specs: Vec<ToolSpec>,
    system_prompt_append: Option<String>,
    approval_mode: Option<ApprovalMode>,
    team_snapshot: Option<String>,
}
impl Work {
    async fn run(
        self,
        compact: bool,
        manager: Arc<AcpSessionManager>,
        rpc: Arc<Rpc>,
        cancellation: CancellationToken,
        steer_rx: mpsc::Receiver<()>,
    ) -> Result<Value, Fault> {
        let sink = Arc::new(Callbacks::new(
            rpc,
            self.callback_token,
            self.team_snapshot,
            manager.tracker.clone(),
        ));
        let environment_exclusions = ToolEnvironmentExclusions::new(self.excluded_env_vars);
        let timeout = if compact {
            self.model_timeout_ms
        } else {
            self.effective_idle_timeout_ms.or(self.model_timeout_ms)
        };
        let model_timeout = Duration::from_millis(
            timeout
                .filter(|n| *n > 0)
                .ok_or_else(|| fault("missing or invalid Host model timeout"))?,
        );
        if compact {
            let request = ExternalAgentCompactionRequest {
                session_id: self.session_id,
                remote_generation: self.remote_generation,
                remote_session_id: self
                    .remote_session_id
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| fault("missing compaction target"))?,
                external_agent: self.external_agent,
                reasoning: self.reasoning,
                model_timeout,
                recovery_scope: self.expected_recovery_scope,
                environment_exclusions,
                cancellation: cancellation.clone(),
                sink,
            };
            // Only preparation returns Err; after dispatch even a lost reply is
            // encoded as a concrete outcome by compact_session.
            return Ok(
                match manager
                    .compact_session(request, self.workspace, self.model)
                    .await
                {
                    Ok(reply) => reply,
                    Err(error)
                        if cancellation.is_cancelled() && error == crate::runner::cancelled() =>
                    {
                        json!({"outcome":"cancelled"})
                    }
                    Err(error) => json!({"outcome":"failed","reason":error.message()}),
                },
            );
        }
        let [message]: [Input; 1] = self
            .input_messages
            .try_into()
            .map_err(|_| fault("expected one packed ACP input"))?;
        if message.role != "user" {
            return Err(fault("invalid ACP input role"));
        }
        let key = ExternalSessionKey {
            driver_id: manager.adapter.id().clone(),
            session_id: self.session_id.clone(),
            remote_generation: self.remote_generation,
        };
        let request = ExternalAgentTurnRequest {
            session_id: self.session_id,
            remote_generation: self.remote_generation,
            loop_id: LoopId::new().map_err(|_| fault("cannot allocate ACP loop id"))?,
            prompt_text: message.content,
            resume: self
                .resume_remote_session_id
                .map(|id| manager.session_reference(&id)),
            cancellation,
            steer_rx,
            approval_active: sink.approval_active(),
            sink: sink.clone(),
        };
        let runner = AcpRunner {
            instance_id: manager.live_instance(&key).into(),
            manager,
            config: ExternalDriverResolveRequest {
                key,
                environment_exclusions,
                recovery_scope: self.expected_recovery_scope,
                provider_model: self.model,
                reasoning: self.reasoning,
                approval: self
                    .approval_mode
                    .ok_or_else(|| fault("missing approval mode"))?,
                external_agent: self.external_agent,
                workspace_cwd: self.workspace,
                system_prompt_append: self.system_prompt_append.unwrap_or_default(),
                team_snapshot_provider: Some(Arc::new(move || sink.team())),
                tool_specs: self.host_tool_specs,
                model_timeout,
            },
        };
        turn_reply(runner.run_turn(request).await)
    }
}

pub(crate) fn turn_reply(settled: ExternalTurnSettlement) -> Result<Value, Fault> {
    settled.result?;
    let remote = match settled.continuity {
        RemoteContinuityEvidence::Confirmed { reference, .. } => Some(reference.session_id),
        RemoteContinuityEvidence::None => None,
    };
    Ok(json!({
        "delivery": settled.delivery,
        "continuity_confirmed": remote.is_some() && settled.delivery == RemoteDeliveryState::Delivered,
        "remote_session_id": remote,
    }))
}

struct Active {
    token: String,
    steer: Option<mpsc::Sender<()>>,
    cancellation: CancellationToken,
    session_id: SessionId,
    generation: u64,
}
#[derive(Deserialize)]
struct Close {
    session_id: SessionId,
    remote_generation: u64,
}

struct Service {
    manager: Arc<AcpSessionManager>,
    rpc: Arc<Rpc>,
    active: HashMap<String, Active>,
    tasks: JoinSet<Result<String, Fault>>,
    initialized: bool,
}

impl Service {
    async fn run(&mut self) -> Result<Option<Value>, Fault> {
        let mut input = rpc::input();
        loop {
            let frame = tokio::select! {
                biased;
                _ = self.rpc.failed.cancelled() => return Err(fault("Host output failed")),
                Some(joined) = self.tasks.join_next() => {
                    let id = joined.map_err(|_| fault("driver request task failed"))??;
                    self.active.remove(&id);
                    continue;
                }
                next = input.recv() => match next {
                    Some(frame) => frame?,
                    None => return Ok(None),
                },
            };
            if frame.jsonrpc != "2.0" {
                return Err(fault("invalid Host JSON-RPC version"));
            }
            let Some(method) = frame.method.as_deref() else {
                self.rpc.receive(frame);
                continue;
            };
            if method == "ext.shutdown" {
                return Ok(frame.id);
            }
            if let Err(error) = self.dispatch(method, &frame)
                && let Some(id) = &frame.id
            {
                self.rpc.respond(id, Err::<Value, _>(error))?;
            }
        }
    }

    fn admit(
        &mut self,
        id: &Value,
        token: &str,
        session_id: &SessionId,
        generation: u64,
        steer: Option<mpsc::Sender<()>>,
    ) -> Result<CancellationToken, Fault> {
        let key = id.to_string();
        if self.active.contains_key(&key)
            || token.trim().is_empty()
            || self.active.values().any(|a| a.token == token)
        {
            return Err(fault("duplicate driver request or invalid callback token"));
        }
        let cancellation = CancellationToken::new();
        self.active.insert(
            key,
            Active {
                token: token.to_owned(),
                steer,
                cancellation: cancellation.clone(),
                session_id: session_id.clone(),
                generation,
            },
        );
        Ok(cancellation)
    }

    fn dispatch(&mut self, method: &str, frame: &Frame) -> Result<(), Fault> {
        let id = || frame.id.as_ref().ok_or_else(|| fault("missing request id"));
        match method {
            "ext.initialize" if !self.initialized => {
                let id = id()?;
                let p = params::<Initialize>(frame)?;
                let result = initialize(self.manager.adapter.as_ref(), &p)?;
                self.rpc.logging.store(
                    p.logging.as_deref() == Some("host"),
                    std::sync::atomic::Ordering::Relaxed,
                );
                self.initialized = true;
                self.rpc.respond(id, Ok(result))?;
            }
            _ if !self.initialized => return Err(fault("ext.initialize required")),
            "$/cancelRequest" => {
                let p: Value = params(frame)?;
                if let Some(work) = self.active.get(&p["id"].to_string()) {
                    work.cancellation.cancel();
                }
            }
            "driver.turn.steer_available" => {
                let p: Value = params(frame)?;
                if let Some(steer) = self
                    .active
                    .values()
                    .find(|a| p["callback_token"] == a.token.as_str())
                    .and_then(|a| a.steer.as_ref())
                {
                    // One pending wakeup suffices: claim_steering drains the Host queue.
                    let _ = steer.try_send(());
                }
            }
            "driver.session.close" => {
                let p: Close = params(frame)?;
                for work in self
                    .active
                    .values()
                    .filter(|a| a.session_id == p.session_id && a.generation == p.remote_generation)
                {
                    work.cancellation.cancel();
                }
                self.manager.close_session(&ExternalSessionKey {
                    driver_id: self.manager.adapter.id().clone(),
                    session_id: p.session_id,
                    remote_generation: p.remote_generation,
                });
                if let Some(id) = &frame.id {
                    self.rpc.respond(id, Ok(json!({})))?;
                }
            }
            "driver.config.inspect" => {
                let id = id()?.clone();
                let p = params::<Inspect>(frame)?;
                let adapter = self.manager.adapter.clone();
                let rpc = self.rpc.clone();
                self.tasks.spawn_blocking(move || {
                    rpc.respond(&id, inspect(adapter.as_ref(), p))?;
                    Ok(id.to_string())
                });
            }
            "driver.session.prepare" => {
                let id = id()?.clone();
                if self.manager.adapter.recovery_scope().is_some() {
                    return Err(fault(
                        "strict recovery forbids separate session preparation",
                    ));
                }
                let request: Prepare = params(frame)?;
                let cancellation = self.admit(
                    &id,
                    &request.callback_token,
                    &request.session_id,
                    request.remote_generation,
                    None,
                )?;
                let manager = self.manager.clone();
                let rpc = self.rpc.clone();
                self.tasks.spawn(async move {
                    let sink = Callbacks::new(
                        rpc.clone(),
                        request.callback_token.clone(),
                        None,
                        manager.tracker.clone(),
                    );
                    let reply = manager.prepare_session(request, cancellation, &sink).await;
                    rpc.respond(&id, Ok(reply))?;
                    Ok(id.to_string())
                });
            }
            "driver.turn.start" | "driver.session.compact" => {
                let id = id()?.clone();
                let work = params::<Work>(frame)?;
                let compact = method == "driver.session.compact";
                let (steer, rx) = mpsc::channel(1);
                let cancellation = self.admit(
                    &id,
                    &work.callback_token,
                    &work.session_id,
                    work.remote_generation,
                    (!compact).then_some(steer),
                )?;
                let manager = self.manager.clone();
                let rpc = self.rpc.clone();
                self.tasks.spawn(async move {
                    let result = work
                        .run(compact, manager, rpc.clone(), cancellation, rx)
                        .await;
                    rpc.respond(&id, result)?;
                    Ok(id.to_string())
                });
            }
            _ => return Err(fault("unsupported process driver method")),
        }
        Ok(())
    }
}

/// Serve one process extension over stdin/stdout until Host shutdown or EOF.
pub async fn serve(adapter: impl AcpAdapter) -> Result<(), Fault> {
    let (rpc, writer) = Rpc::start();
    let mut server = Service {
        manager: Arc::new(AcpSessionManager::new(Arc::new(adapter))),
        rpc,
        active: HashMap::new(),
        tasks: JoinSet::new(),
        initialized: false,
    };
    let serving = server.run().await;
    for work in server.active.values() {
        work.cancellation.cancel();
    }
    server.rpc.close();
    while let Some(done) = server.tasks.join_next().await {
        if !matches!(done, Ok(Ok(_))) {
            server
                .manager
                .tracker
                .record(fault("driver request cleanup unconfirmed"));
        }
    }
    let cleanup = server.manager.shutdown_all().await;
    if let Ok(Some(id)) = &serving {
        server.rpc.respond(id, cleanup.clone().map(|_| json!({})))?;
    }
    drop(server);
    writer
        .await
        .map_err(|_| fault("Host writer task failed"))??;
    serving.and(cleanup)
}
