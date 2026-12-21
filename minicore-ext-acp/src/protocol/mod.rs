//! Pure-Rust Agent Client Protocol (ACP) v1 JSON-RPC 2.0 client over stdio.

mod transport;
mod types;

pub use types::{
    AcpConfigOption, AcpInitializeResult, AcpPromptResult, AcpSessionOpened, AcpUsage,
    PermissionHandler,
};

use minicore_host_protocol::{Fault, FaultKind};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    process::Command,
    sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot},
};
use transport::{ClientInner, SessionListener, spawn_reader, write_json_line};
pub(super) use types::upstream_fault;
use types::{RpcErrorPayload, map_rpc_error};

fn invalid_response(method: &str, preserve_rpc_errors: bool) -> Fault {
    Fault::new(
        if preserve_rpc_errors {
            FaultKind::TurnModelRequestFailed
        } else {
            FaultKind::TurnModelUpstreamUnclassified
        },
        format!("invalid ACP {method} response"),
    )
}

/// An already-transmitted JSON-RPC request waiting for its server response.
pub struct PendingRequest {
    client: AcpClient,
    id: u64,
    method: &'static str,
    resume_id: Option<String>,
    rx: oneshot::Receiver<Result<Value, RpcErrorPayload>>,
}

impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.client
            .inner
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .remove(&self.id);
    }
}

pub(super) enum RpcReply {
    Success(Value),
    Rejected(Fault),
}

impl PendingRequest {
    pub async fn wait(self, timeout: Option<Duration>) -> Result<Value, Fault> {
        match self.wait_reply(timeout).await? {
            RpcReply::Success(value) => Ok(value),
            RpcReply::Rejected(error) => Err(error),
        }
    }

    async fn wait_reply(mut self, timeout: Option<Duration>) -> Result<RpcReply, Fault> {
        let response = match timeout {
            Some(dur) => match tokio::time::timeout(dur, &mut self.rx).await {
                Ok(res) => res,
                Err(_) => {
                    return Err(Fault::new(
                        FaultKind::TurnModelRequestFailed,
                        format!(
                            "ACP request `{}` timed out after {}s",
                            self.method,
                            dur.as_secs()
                        ),
                    ));
                }
            },
            None => (&mut self.rx).await,
        };

        match response {
            Ok(Ok(value)) => Ok(RpcReply::Success(value)),
            Ok(Err(err)) => Ok(RpcReply::Rejected(if self.client.preserves_rpc_errors() {
                upstream_fault(&err.message)
            } else {
                map_rpc_error(
                    self.method,
                    &err,
                    self.client.inner.auth_message,
                    self.resume_id.as_deref(),
                )
            })),
            Err(_) => Err(self.client.closed_fault(self.method)),
        }
    }
}

/// An already-transmitted `session/prompt` request waiting for its response.
pub struct PendingPrompt {
    inner: PendingRequest,
}

impl PendingPrompt {
    pub async fn wait(self, timeout: Option<Duration>) -> Result<AcpPromptResult, Fault> {
        let preserve = self.inner.client.preserves_rpc_errors();
        let raw = self.inner.wait(timeout).await?;
        serde_json::from_value(raw).map_err(|_| invalid_response("session/prompt", preserve))
    }
}

/// Live stdio JSON-RPC 2.0 connection to a spawned ACP process (ACP).
#[derive(Clone)]
pub struct AcpClient {
    inner: Arc<ClientInner>,
}

impl AcpClient {
    pub fn spawn(
        command: &str,
        args: &[String],
        cwd: &Path,
        env: &BTreeMap<String, String>,
        auth_message: &'static str,
        auth_prefix: Option<&'static str>,
        preserve_rpc_errors: bool,
    ) -> Result<Self, Fault> {
        let mut cmd = Command::new(command);
        cmd.args(args)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .env_clear()
            .envs(env);

        let mut child = cmd.spawn().map_err(|err| {
            Fault::new(
                FaultKind::SessionResourceMissing,
                format!("failed to launch `{command}` ACP server: {err}"),
            )
        })?;
        let stdin = child.stdin.take().ok_or_else(|| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "ACP child stdin was not piped",
            )
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            Fault::new(
                FaultKind::SessionInternalUnexpected,
                "ACP child stdout was not piped",
            )
        })?;

        let inner = Arc::new(ClientInner {
            auth_message,
            auth_prefix,
            preserve_rpc_errors,
            stdin: AsyncMutex::new(stdin),
            force_cancel: Default::default(),
            child: AsyncMutex::new(Some(child)),
            reader: Mutex::new(None),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            listeners: Mutex::new(HashMap::new()),
            buffered_usage_updates: Mutex::new(HashMap::new()),
            session_commands: Mutex::new(HashMap::new()),
            session_commands_changed: Notify::new(),
            closed: AtomicBool::new(false),
            auth_prompt_seen: AtomicBool::new(false),
        });

        let reader = spawn_reader(&inner, stdout);
        *inner.reader.lock().expect("reader mutex poisoned") = Some(reader);
        Ok(Self { inner })
    }

    pub(super) fn preserves_rpc_errors(&self) -> bool {
        self.inner.preserve_rpc_errors
    }

    pub fn is_alive(&self) -> bool {
        !self.inner.closed.load(Ordering::SeqCst)
    }

    /// Latest advertised commands, including announcements before a turn listener
    /// was attached. `None` means the server has not supplied a command catalog.
    pub fn supports_command(&self, session_id: &str, command: &str) -> Option<bool> {
        self.inner
            .session_commands
            .lock()
            .expect("session commands mutex poisoned")
            .get(session_id)
            .map(|commands| commands.iter().any(|name| name == command))
    }

    /// A command catalog may follow the session-open response. Wait for the
    /// first catalog instead of treating an unannounced capability as absent.
    pub async fn wait_for_command(
        &self,
        session_id: &str,
        command: &str,
        timeout: Duration,
    ) -> Result<bool, Fault> {
        let wait = async {
            loop {
                let changed = self.inner.session_commands_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if !self.is_alive() || self.inner.auth_prompt_seen.load(Ordering::SeqCst) {
                    return Err(self.closed_fault("available_commands_update"));
                }
                if let Some(supported) = self.supports_command(session_id, command) {
                    return Ok(supported);
                }
                changed.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.map_err(|_| {
            Fault::new(
                FaultKind::TurnModelRequestFailed,
                "ACP timed out waiting for the session command catalog",
            )
        })?
    }

    pub fn attach_session(
        &self,
        session_id: String,
        updates: mpsc::UnboundedSender<Value>,
        permission: PermissionHandler,
    ) {
        let mut listeners = self
            .inner
            .listeners
            .lock()
            .expect("listeners mutex poisoned");
        if let Some(Some(update)) = self
            .inner
            .buffered_usage_updates
            .lock()
            .expect("usage mutex poisoned")
            .insert(session_id.clone(), None)
        {
            let _ = updates.send(update);
        }
        if let Some(old) = listeners.insert(
            session_id,
            SessionListener {
                updates,
                permission: transport::TurnPermissionBinding {
                    handler: permission,
                    detached: Default::default(),
                    closing: self.inner.force_cancel.child_token(),
                    decisions: Default::default(),
                },
            },
        ) {
            old.permission.detached.cancel();
        }
    }

    pub fn detach_session(&self, session_id: &str) {
        if let Some(listener) = self.remove_listener(session_id) {
            listener.permission.detached.cancel();
        }
    }

    /// Stop admitting requests, cancel unanswered approvals, and join all local
    /// decisions registered by the reader, including undelivered grants.
    pub async fn finish_session(&self, session_id: &str) {
        if let Some(listener) = self.remove_listener(session_id) {
            let binding = listener.permission;
            binding.closing.cancel();
            binding.decisions.close();
            binding.decisions.wait().await;
        }
    }

    fn remove_listener(&self, session_id: &str) -> Option<SessionListener> {
        let mut listeners = self
            .inner
            .listeners
            .lock()
            .expect("listeners mutex poisoned");
        self.inner
            .buffered_usage_updates
            .lock()
            .expect("usage mutex poisoned")
            .insert(session_id.to_owned(), None);
        listeners.remove(session_id)
    }

    pub async fn initialize(
        &self,
        client_name: &str,
        client_version: &str,
        timeout: Duration,
    ) -> Result<AcpInitializeResult, Fault> {
        let value = self
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientInfo": {
                        "name": client_name,
                        "version": client_version,
                    },
                    "clientCapabilities": {
                        "fs": {
                            "readTextFile": false,
                            "writeTextFile": false,
                        },
                        "terminal": false,
                        "session": { "compaction": {} },
                    }
                }),
                Some(timeout),
            )
            .await?;
        serde_json::from_value(value)
            .map_err(|_| invalid_response("initialize", self.preserves_rpc_errors()))
    }

    pub async fn session_new(
        &self,
        params: Value,
        timeout: Duration,
    ) -> Result<AcpSessionOpened, Fault> {
        match self
            .session_new_before_write(params, timeout, || Ok(()))
            .await?
        {
            RpcReply::Success(value) => self.decode_new_session(value),
            RpcReply::Rejected(fault) => Err(fault),
        }
    }

    pub(super) fn decode_new_session(&self, value: Value) -> Result<AcpSessionOpened, Fault> {
        serde_json::from_value(value)
            .map_err(|_| invalid_response("session/new", self.preserves_rpc_errors()))
    }

    #[cfg(test)]
    pub(super) async fn hold_stdin(&self) -> impl Drop + '_ {
        self.inner.stdin.lock().await
    }

    pub(super) async fn session_new_before_write(
        &self,
        params: Value,
        timeout: Duration,
        before_write: impl FnOnce() -> Result<(), Fault>,
    ) -> Result<RpcReply, Fault> {
        self.start_request_before_write("session/new", params, before_write)
            .await?
            .wait_reply(Some(timeout))
            .await
    }

    pub async fn session_resume(
        &self,
        params: Value,
        timeout: Duration,
    ) -> Result<AcpSessionOpened, Fault> {
        let value = self
            .request("session/resume", params, Some(timeout))
            .await?;
        serde_json::from_value(value)
            .map_err(|_| invalid_response("session/resume", self.preserves_rpc_errors()))
    }

    pub async fn session_set_config_option(
        &self,
        session_id: &str,
        config_id: &str,
        value: &str,
        timeout: Duration,
    ) -> Result<Vec<AcpConfigOption>, Fault> {
        let mut raw = self
            .request(
                "session/set_config_option",
                json!({
                    "sessionId": session_id,
                    "configId": config_id,
                    "value": value,
                }),
                Some(timeout),
            )
            .await?;
        let options = raw
            .get_mut("configOptions")
            .map(Value::take)
            .unwrap_or(Value::Array(Vec::new()));
        serde_json::from_value(options)
            .map_err(|_| invalid_response("session/set_config_option", self.preserves_rpc_errors()))
    }

    /// Writes a `session/prompt` request on stdin before returning so callers can
    /// preserve strict wire ordering across sequential steer dispatches while
    /// awaiting responses concurrently.
    pub async fn start_session_prompt(
        &self,
        session_id: &str,
        text: &str,
        before_write: impl FnOnce() -> Result<(), Fault>,
    ) -> Result<PendingPrompt, Fault> {
        let inner = self
            .start_request_before_write(
                "session/prompt",
                json!({
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": text }],
                }),
                before_write,
            )
            .await?;
        Ok(PendingPrompt { inner })
    }

    pub async fn session_cancel(&self, session_id: &str) {
        let _ = self
            .notify("session/cancel", json!({ "sessionId": session_id }))
            .await;
    }

    pub async fn session_close(&self, session_id: &str) {
        self.detach_session(session_id);
        self.inner
            .session_commands
            .lock()
            .expect("session commands mutex poisoned")
            .remove(session_id);
        if !self.is_alive() {
            return;
        }
        let _ = self
            .request(
                "session/close",
                json!({ "sessionId": session_id }),
                Some(Duration::from_secs(5)),
            )
            .await;
    }

    pub(super) fn force_close(&self) {
        transport::force_close(&self.inner);
    }

    pub async fn shutdown(&self) -> Result<(), Fault> {
        self.force_close();
        let mut first_err = transport::reap(&self.inner).await.err();
        let reader = self
            .inner
            .reader
            .lock()
            .expect("reader mutex poisoned")
            .take();
        if let Some(mut task) = reader {
            match tokio::time::timeout(Duration::from_secs(3), &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    first_err.get_or_insert_with(|| {
                        Fault::new(
                            FaultKind::HostInternalUnexpected,
                            format!("ACP I/O task failed during shutdown: {err}"),
                        )
                    });
                }
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    first_err.get_or_insert_with(|| {
                        Fault::new(
                            FaultKind::HostInternalUnexpected,
                            "timed out waiting for ACP I/O task shutdown",
                        )
                    });
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    pub async fn notify(&self, method: &str, params: Value) -> Result<(), Fault> {
        if !self.is_alive() {
            return Err(Fault::new(
                FaultKind::TurnModelRequestFailed,
                "ACP process is no longer running",
            ));
        }
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        write_json_line(&self.inner, &payload).await
    }

    pub async fn start_request(
        &self,
        method: &'static str,
        params: Value,
    ) -> Result<PendingRequest, Fault> {
        self.start_request_before_write(method, params, || Ok(()))
            .await
    }

    async fn start_request_before_write(
        &self,
        method: &'static str,
        params: Value,
        before_write: impl FnOnce() -> Result<(), Fault>,
    ) -> Result<PendingRequest, Fault> {
        if !self.is_alive() {
            return Err(self.closed_fault(method));
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.inner
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .insert(id, tx);

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let pending = PendingRequest {
            client: self.clone(),
            id,
            method,
            resume_id: if !self.preserves_rpc_errors() && method == "session/resume" {
                params["sessionId"].as_str().map(str::to_owned)
            } else {
                None
            },
            rx,
        };
        transport::write_frame(&self.inner, &payload, before_write).await?;
        Ok(pending)
    }

    pub async fn request(
        &self,
        method: &'static str,
        params: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, Fault> {
        self.start_request(method, params)
            .await?
            .wait(timeout)
            .await
    }

    fn closed_fault(&self, method: &str) -> Fault {
        if !self.preserves_rpc_errors() && self.inner.auth_prompt_seen.load(Ordering::SeqCst) {
            return Fault::new(
                FaultKind::TurnModelUpstreamAuthenticationFailed,
                self.inner.auth_message,
            );
        }
        if self.is_alive() {
            return invalid_response(method, self.preserves_rpc_errors());
        }
        Fault::new(
            FaultKind::TurnModelRequestFailed,
            format!("ACP connection closed during `{method}`"),
        )
    }
}
