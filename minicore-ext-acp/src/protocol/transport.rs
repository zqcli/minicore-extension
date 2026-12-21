//! Bidirectional stdio JSON-RPC 2.0 framing, child reader/writer loops, and
//! request/notification multiplexing for ACP.

use super::types::{PermissionHandler, RpcErrorPayload};
use minicore_host_protocol::{Fault, FaultKind};
use minicore_host_runtime::framing::{LineRead, read_bounded_line};
use serde_json::{Value, json};
use std::time::Duration;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout},
    sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

const MAX_STDOUT_LINE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct TurnPermissionBinding {
    pub(super) handler: PermissionHandler,
    pub(super) detached: CancellationToken,
    pub(super) closing: CancellationToken,
    pub(super) decisions: tokio_util::task::TaskTracker,
}

pub(super) struct SessionListener {
    pub(super) updates: mpsc::UnboundedSender<Value>,
    pub(super) permission: TurnPermissionBinding,
}

pub(super) struct ClientInner {
    pub(super) auth_message: &'static str,
    pub(super) auth_prefix: Option<&'static str>,
    pub(super) preserve_rpc_errors: bool,
    pub(super) force_cancel: CancellationToken,
    pub(super) stdin: AsyncMutex<ChildStdin>,
    pub(super) child: AsyncMutex<Option<Child>>,
    pub(super) reader: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(super) next_id: AtomicU64,
    pub(super) pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value, RpcErrorPayload>>>>,
    pub(super) listeners: Mutex<HashMap<String, SessionListener>>,
    /// Only the initial (session/new or load) generation is replayable.
    /// None permanently closes the setup window for this session ID.
    pub(super) buffered_usage_updates: Mutex<HashMap<String, Option<Value>>>,
    /// Command catalogs can arrive during session creation/resume, before any
    /// listener exists, and remain valid until replaced by another announcement.
    pub(super) session_commands: Mutex<HashMap<String, Vec<String>>>,
    pub(super) session_commands_changed: Notify,
    pub(super) closed: AtomicBool,
    pub(super) auth_prompt_seen: AtomicBool,
}

pub(super) fn spawn_reader(
    inner: &Arc<ClientInner>,
    stdout: ChildStdout,
) -> tokio::task::JoinHandle<()> {
    let read_inner = Arc::clone(inner);
    tokio::spawn(async move {
        tokio::select! {
            _ = read_inner.force_cancel.cancelled() => {},
            _ = stdout_loop(read_inner.clone(), stdout) => {},
        }
        let _ = reap(&read_inner).await;
    })
}

pub(super) async fn write_json_line(inner: &ClientInner, value: &Value) -> Result<(), Fault> {
    write_frame(inner, value, || Ok(())).await
}

pub(super) async fn write_frame(
    inner: &ClientInner,
    value: &Value,
    before_write: impl FnOnce() -> Result<(), Fault>,
) -> Result<(), Fault> {
    let mut bytes = serde_json::to_vec(value).map_err(|err| {
        Fault::new(
            FaultKind::SessionInternalUnexpected,
            format!("failed to encode ACP JSON-RPC frame: {err}"),
        )
    })?;
    bytes.push(b'\n');
    // Dropping a write future may leave a partial JSON line in the pipe.
    struct Writing<'a>(Option<&'a ClientInner>);
    impl Drop for Writing<'_> {
        fn drop(&mut self) {
            if let Some(inner) = self.0 {
                force_close(inner);
            }
        }
    }
    let write = async {
        let mut stdin = inner.stdin.lock().await;
        if inner.force_cancel.is_cancelled() {
            return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        }
        if let Err(fault) = before_write() {
            return Ok(Err(fault));
        }
        let mut guard = Writing(Some(inner));
        stdin.write_all(&bytes).await?;
        stdin.flush().await?;
        guard.0 = None;
        Ok(Ok(()))
    };
    let result = tokio::select! {
        biased;
        _ = inner.force_cancel.cancelled() => Err(std::io::Error::from(std::io::ErrorKind::Interrupted)),
        res = tokio::time::timeout(Duration::from_secs(5), write) => {
            res.unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut)))
        }
    };
    result.map_err(|err| {
        force_close(inner);
        Fault::new(
            FaultKind::TurnModelRequestFailed,
            format!("failed to write ACP stdin: {err}"),
        )
    })?
}

pub(super) fn force_close(inner: &ClientInner) {
    inner.closed.store(true, Ordering::SeqCst);
    inner.force_cancel.cancel();
    // Dropping senders signals local closure. Only wire errors are peer rejections.
    inner
        .pending
        .lock()
        .expect("pending mutex poisoned")
        .clear();
    inner.session_commands_changed.notify_waiters();
}

pub(super) async fn reap(inner: &ClientInner) -> Result<(), Fault> {
    let mut child = inner.child.lock().await;
    let Some(process) = child.as_mut() else {
        return Ok(());
    };
    if let Ok(Some(_)) = process.try_wait() {
        child.take();
        return Ok(());
    }
    if let Err(err) = process.start_kill() {
        if let Ok(Some(_)) = process.try_wait() {
            child.take();
            return Ok(());
        }
        tracing::error!(%err, "failed to kill ACP process");
        return Err(Fault::new(
            FaultKind::HostInternalUnexpected,
            format!("failed to kill ACP process: {err}"),
        ));
    }
    match tokio::time::timeout(Duration::from_secs(3), process.wait()).await {
        Ok(Ok(_)) => {
            child.take();
            Ok(())
        }
        Ok(Err(err)) => {
            tracing::error!(%err, "failed to reap ACP process");
            Err(Fault::new(
                FaultKind::HostInternalUnexpected,
                format!("failed to reap ACP process: {err}"),
            ))
        }
        Err(_) => {
            tracing::error!("timed out reaping ACP process");
            Err(Fault::new(
                FaultKind::HostInternalUnexpected,
                "timed out reaping ACP process",
            ))
        }
    }
}

async fn stdout_loop(inner: Arc<ClientInner>, stdout: ChildStdout) {
    let mut reader = BufReader::new(stdout);
    let mut buf = Vec::with_capacity(4096);
    loop {
        buf.clear();
        match read_bounded_line(&mut reader, &mut buf, MAX_STDOUT_LINE_BYTES).await {
            Ok(LineRead::Eof) | Err(_) => break,
            // ACP counts the newline itself against its wire limit.
            Ok(LineRead::Line) if buf.len() <= MAX_STDOUT_LINE_BYTES => {
                let Ok(line) = std::str::from_utf8(&buf) else {
                    continue;
                };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if inner
                    .auth_prefix
                    .is_some_and(|prefix| trimmed.starts_with(prefix))
                {
                    inner.auth_prompt_seen.store(true, Ordering::SeqCst);
                    break;
                }
                if !trimmed.starts_with('{') {
                    continue;
                }
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    tracing::debug!("dropped malformed ACP JSON line");
                    continue;
                };
                dispatch_frame(&inner, msg);
            }
            Ok(_) => {
                tracing::warn!("ACP stdout line exceeded limit; closing transport");
                break;
            }
        }
    }
    force_close(&inner);
}

fn dispatch_frame(inner: &Arc<ClientInner>, mut msg: Value) {
    let has_method = msg.get("method").and_then(Value::as_str).is_some();
    let has_id = msg.get("id").is_some_and(|v| !v.is_null());

    if !has_method && has_id {
        // Response to one of our outgoing requests.
        if let Some(id) = msg.get("id").and_then(Value::as_u64) {
            let sender = inner
                .pending
                .lock()
                .expect("pending mutex poisoned")
                .remove(&id);
            if let Some(tx) = sender {
                if inner.preserve_rpc_errors
                    && (msg["jsonrpc"] != "2.0" || msg.get("method").is_some())
                {
                    return;
                }
                if let Some(error) = msg.get("error") {
                    let (Some(code), Some(message)) =
                        (error["code"].as_i64(), error["message"].as_str())
                    else {
                        return;
                    };
                    if message.trim().is_empty()
                        || (inner.preserve_rpc_errors && msg.get("result").is_some())
                    {
                        return;
                    }
                    let session_id = if !inner.preserve_rpc_errors && code == -32002 {
                        error
                            .pointer("/data/sessionId")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    } else {
                        None
                    };
                    let _ = tx.send(Err(RpcErrorPayload {
                        code,
                        message: message.to_owned(),
                        session_id,
                    }));
                } else if let Some(result) = msg.get_mut("result") {
                    let _ = tx.send(Ok(result.take()));
                }
            }
        }
        return;
    }

    let Some(Value::String(method)) = msg.get_mut("method").map(Value::take) else {
        return;
    };
    let mut params = msg
        .get_mut("params")
        .map(Value::take)
        .unwrap_or(Value::Null);

    if has_id {
        // Server-initiated request (e.g., `session/request_permission`).
        let id = msg.get_mut("id").map(Value::take).unwrap_or(Value::Null);
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let binding = inner
            .listeners
            .lock()
            .expect("listeners mutex poisoned")
            .get(sid)
            .filter(|_| method == "session/request_permission")
            // Reserve the decision before the reader can deliver a terminal response.
            .map(|l| (l.permission.clone(), l.permission.decisions.token()));
        // Creating the future synchronously registers the ACP call ID before
        // another frame for that call can be dispatched. No approval is polled here.
        let pending = binding.map(|(binding, token)| {
            let decision = (binding.handler)(params, binding.closing.clone());
            (binding, token, decision)
        });
        let inner_clone = Arc::clone(inner);
        tokio::spawn(async move {
            let reply = if method == "session/request_permission" {
                let cancelled = || json!({"outcome":{"outcome":"cancelled"}});
                let result = if let Some((binding, _token, decision)) = pending {
                    let reply = tokio::select! {
                        biased;
                        _ = binding.detached.cancelled() => cancelled().into(),
                        reply = decision => reply,
                    };
                    if reply.is_grant() {
                        let frame = json!({"jsonrpc":"2.0", "id":id, "result":reply.value});
                        tokio::select! {
                            biased;
                            _ = binding.closing.cancelled() => {},
                            _ = binding.detached.cancelled() => {},
                            result = write_json_line(&inner_clone,&frame) => {
                                if result.is_ok() {reply.delivered();}
                                return;
                            }
                        }
                        // Dropping an unwritten grant publishes Cancelled before
                        // the tracker token is released, even when stdin is blocked.
                        drop(reply);
                        cancelled()
                    } else {
                        reply.value
                    }
                } else {
                    cancelled()
                };
                json!({"jsonrpc":"2.0", "id":id, "result":result})
            } else {
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32601,
                        "message": format!("method `{method}` is not supported by MiniCore"),
                    }
                })
            };
            let _ = write_json_line(&inner_clone, &reply).await;
        });
    } else if method == "session/update" {
        let Some(update) = params.get_mut("update").map(Value::take) else {
            return;
        };
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !sid.is_empty()
            && update.get("sessionUpdate").and_then(Value::as_str)
                == Some("available_commands_update")
            && let Some(commands) = update.get("availableCommands").and_then(Value::as_array)
        {
            inner
                .session_commands
                .lock()
                .expect("session commands mutex poisoned")
                .insert(
                    sid.to_owned(),
                    commands
                        .iter()
                        .filter_map(|command| command.get("name").and_then(Value::as_str))
                        .map(str::to_owned)
                        .collect(),
                );
            inner.session_commands_changed.notify_waiters();
        }
        {
            let listeners = inner.listeners.lock().expect("listeners mutex poisoned");
            if let Some(listener) = listeners.get(sid) {
                let _ = listener.updates.send(update);
            } else if !sid.is_empty()
                && update.get("sessionUpdate").and_then(Value::as_str) == Some("usage_update")
            {
                let mut usage = inner
                    .buffered_usage_updates
                    .lock()
                    .expect("buffered usage updates mutex poisoned");
                if !matches!(usage.get(sid), Some(None)) {
                    usage.insert(sid.to_owned(), Some(update));
                }
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn oversized_stdout_closes_before_newline_or_eof() {
    use crate::protocol::AcpClient;

    let script = format!(
        "import sys; sys.stdout.buffer.write(b'x' * {}); sys.stdout.flush(); sys.stdin.read()",
        MAX_STDOUT_LINE_BYTES + 1
    );
    let client = AcpClient::spawn(
        if cfg!(windows) { "python" } else { "python3" },
        &["-c".into(), script],
        &std::env::current_dir().unwrap(),
        &std::env::vars().collect(),
        "ACP authentication required",
        None,
        false,
    )
    .unwrap();
    let closed = tokio::time::timeout(
        Duration::from_secs(10),
        client.inner.force_cancel.cancelled(),
    )
    .await;
    client.shutdown().await.unwrap();
    closed.expect("oversized stdout must close even when the writer keeps the pipe open");
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
