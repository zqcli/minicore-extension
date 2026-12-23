//! Full duplex, newline framed JSON-RPC. A single writer owns stdout; neither
//! callback waits nor downstream ACP writes can monopolize the Host reader.
use minicore_host_protocol::{Fault, FaultKind};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use std::{
    collections::HashMap,
    io::{BufRead, Read},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::{
    io::AsyncWriteExt,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

pub(crate) const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub(crate) fn fault(message: &str) -> Fault {
    Fault::new(FaultKind::TurnModelRequestFailed, message.to_owned())
}

#[derive(Deserialize)]
pub(crate) struct Frame {
    pub jsonrpc: String,
    pub id: Option<Value>,
    pub method: Option<String>,
    pub params: Option<Box<RawValue>>,
    pub result: Option<Value>,
    pub error: Option<Value>,
}

pub(crate) fn input() -> mpsc::Receiver<Result<Frame, Fault>> {
    let (tx, rx) = mpsc::channel(4);
    // A blocking Tokio stdin read would keep the runtime alive after ext.shutdown.
    std::thread::spawn(move || {
        let mut input = std::io::stdin().lock();
        loop {
            let mut buf = Vec::new();
            let frame = match input
                .by_ref()
                .take(MAX_FRAME_BYTES as u64 + 1)
                .read_until(b'\n', &mut buf)
            {
                Ok(0) => break,
                Ok(_) if buf.pop() == Some(b'\n') => serde_json::from_slice::<Frame>(&buf)
                    .map_err(|_| fault("invalid Host JSON-RPC frame")),
                _ => Err(fault("incomplete or oversized Host frame")),
            };
            let failed = frame.is_err();
            if tx.blocking_send(frame).is_err() || failed {
                break;
            }
        }
    });
    rx
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Fault> {
    let mut bytes = serde_json::to_vec(value).map_err(|_| fault("cannot encode Host frame"))?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(fault("Host JSON-RPC frame exceeds 4 MiB"));
    }
    bytes.push(b'\n');
    Ok(bytes)
}

// Host admission lasts through the terminal reply, even if the local MCP or
// approval consumer goes away and no longer needs the result.
struct PendingCall {
    reply: Option<oneshot::Sender<Result<Value, Fault>>>,
    _slot: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}
pub(crate) struct Rpc {
    output: mpsc::UnboundedSender<Vec<u8>>,
    next: AtomicU64,
    pending: Mutex<Option<HashMap<u64, PendingCall>>>,
    pub failed: CancellationToken,
    pub logging: std::sync::atomic::AtomicBool,
}
impl Rpc {
    fn channel() -> (Arc<Self>, mpsc::UnboundedReceiver<Vec<u8>>) {
        let (output, rx) = mpsc::unbounded_channel();
        let rpc = Arc::new(Self {
            logging: Default::default(),
            output,
            next: AtomicU64::new(1),
            pending: Mutex::new(Some(HashMap::new())),
            failed: CancellationToken::new(),
        });
        (rpc, rx)
    }
    pub fn start() -> (Arc<Self>, tokio::task::JoinHandle<Result<(), Fault>>) {
        let (rpc, mut rx) = Self::channel();
        let failed = rpc.failed.clone();
        let writer = tokio::spawn(async move {
            let mut out = tokio::io::stdout();
            while let Some(bytes) = rx.recv().await {
                if out.write_all(&bytes).await.is_err() || out.flush().await.is_err() {
                    failed.cancel();
                    return Err(fault("Host stdout unavailable"));
                }
            }
            Ok(())
        });
        (rpc, writer)
    }
    pub fn close(&self) {
        self.pending.lock().unwrap().take();
    }
    pub fn receive(&self, frame: Frame) {
        let Some(id) = frame.id.and_then(|id| id.as_u64()) else {
            return;
        };
        let Some(call) = self
            .pending
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|calls| calls.remove(&id))
        else {
            return;
        };
        let Some(tx) = call.reply else { return };
        let result = match (frame.result, frame.error) {
            (Some(value), None) => Ok(value),
            (_, Some(error)) => Err(fault(
                error["message"]
                    .as_str()
                    .unwrap_or("Host callback rejected"),
            )),
            _ => Err(fault("invalid Host callback response")),
        };
        let _ = tx.send(result);
    }
    pub fn respond(&self, id: &Value, result: Result<impl Serialize, Fault>) -> Result<(), Fault> {
        #[derive(Serialize)]
        struct Success<'a, T> {
            jsonrpc: &'static str,
            id: &'a Value,
            result: T,
        }
        if self.logging.load(Ordering::Relaxed)
            && let Err(error) = &result
        {
            let event = encode(
                &json!({"jsonrpc":"2.0","method":"ext.log","params":{"level":"warn","event_code":error.code()}}),
            )?;
            self.output
                .send(event)
                .map_err(|_| fault("Host writer stopped"))?;
        }
        let bytes = match result.and_then(|result| {
            encode(&Success {
                jsonrpc: "2.0",
                id,
                result,
            })
        }) {
            Ok(bytes) => bytes,
            Err(error) => encode(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32000, "message": error.message(), "data": {
                    "fault_kind": error.kind(),
                    "retry_after_ms": error.retry_after_ms(),
                }},
            }))?,
        };
        self.output
            .send(bytes)
            .map_err(|_| fault("Host writer stopped"))
    }
    pub async fn call(
        &self,
        method: &str,
        mut params: Value,
        token: &str,
        slot: OwnedSemaphorePermit,
        window: Arc<Semaphore>,
        tool_cancel: Option<&CancellationToken>,
    ) -> Result<Value, Fault> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        params["callback_token"] = json!(token);
        let bytes = encode(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))?;
        // The Host's byte budget spans all four concurrent requests. Framing
        // adds one LF outside the budget. Hold admission until the reply.
        let permit = window.acquire_many_owned((bytes.len() - 1) as u32);
        let byte_permit = if let Some(cancel) = tool_cancel {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(fault("Host tool cancelled")),
                result = permit => result,
            }
        } else {
            permit.await
        }
        .map_err(|_| fault("Host callback window closed"))?;
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap()
            .as_mut()
            .ok_or_else(|| fault("Host disconnected"))?
            .insert(
                id,
                PendingCall {
                    reply: Some(tx),
                    _slot: slot,
                    _bytes: byte_permit,
                },
            );
        struct Guard<'a> {
            rpc: &'a Rpc,
            id: u64,
            cancel_token: Option<&'a str>,
        }
        impl Guard<'_> {
            fn cancel(&mut self) {
                if let Some(token) = self.cancel_token.take()
                    && let Ok(bytes) = encode(&json!({
                        "jsonrpc":"2.0", "method":"$/cancelRequest",
                        "params":{"id":self.id,"callback_token":token}
                    }))
                {
                    let _ = self.rpc.output.send(bytes);
                }
            }
        }
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                let pending = self
                    .rpc
                    .pending
                    .lock()
                    .unwrap()
                    .as_mut()
                    .and_then(|calls| calls.get_mut(&self.id))
                    .and_then(|call| call.reply.take());
                if pending.is_some() {
                    self.cancel();
                }
            }
        }
        let mut guard = Guard {
            rpc: self,
            id,
            cancel_token: Some(token),
        };
        self.output
            .send(bytes)
            .map_err(|_| fault("Host writer stopped"))?;
        let mut rx = rx;
        if let Some(cancel) = tool_cancel {
            tokio::select! {
                biased;
                reply = &mut rx => return reply.map_err(|_| fault("Host callback disconnected"))?,
                _ = cancel.cancelled() => guard.cancel(),
            }
            // The MCP handler bounds its local drain. The pending entry retains
            // both permits even after that drain times out.
        }
        rx.await.map_err(|_| fault("Host callback disconnected"))?
    }
}

#[cfg(test)]
#[path = "rpc_tests.rs"]
mod tests;
