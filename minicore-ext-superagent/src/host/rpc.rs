//! Full-duplex JSON-RPC. A provider/tool call must never wait on the stdin reader.
use anyhow::{Result, anyhow, ensure};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{self, BufRead, Read, Write},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::Duration,
};

pub(super) const FRAME: usize = 4 << 20;
const AUTO: usize = 1 << 20;
pub(super) fn read(input: &mut impl BufRead) -> Result<Option<Value>> {
    let mut buf = Vec::new();
    let n = input.take((FRAME + 2) as u64).read_until(b'\n', &mut buf)?;
    if n == 0 {
        return Ok(None);
    }
    ensure!(
        n <= FRAME + 1 && buf.last() == Some(&b'\n'),
        "oversized or incomplete Host frame"
    );
    let frame: Value = serde_json::from_slice(&buf)?;
    ensure!(frame["jsonrpc"] == "2.0", "expected JSON-RPC 2.0");
    Ok(Some(frame))
}
pub(super) fn write(frame: Value, limit: usize) -> Result<()> {
    let mut bytes = serde_json::to_vec(&frame)?;
    ensure!(bytes.len() <= limit, "Host frame exceeds limit");
    bytes.push(b'\n');
    let mut out = io::stdout().lock();
    out.write_all(&bytes)?;
    out.flush()?;
    Ok(())
}
pub(super) fn reply(id: &Value, result: Result<Value>) -> Result<()> {
    if id.is_null() {
        return Ok(());
    }
    let msg = match result {
        Ok(x) => json!({"result":x}),
        Err(e) => json!({"error":{"code":-32602,"message":e.to_string()}}),
    };
    let mut frame = msg;
    frame["jsonrpc"] = json!("2.0");
    frame["id"] = id.clone();
    write(frame, FRAME)
}
#[derive(Default)]
pub(super) struct Rpc {
    ids: AtomicU64,
    pending: Mutex<HashMap<String, mpsc::SyncSender<Value>>>,
    pub stopped: AtomicBool,
}
impl Rpc {
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.pending.lock().unwrap().clear();
    }
    pub fn deliver(&self, packet: Value) -> Result<()> {
        ensure!(
            serde_json::to_vec(&packet)?.len() <= AUTO,
            "oversized Automation response"
        );
        if let Some(id) = packet["id"].as_str()
            && let Some(wait) = self.pending.lock().unwrap().remove(id)
        {
            let _ = wait.try_send(packet);
        }
        Ok(())
    }
    pub fn call(&self, method: &str, params: Value) -> Result<Value> {
        let id = format!("sa/{}", self.ids.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let mut pend = self.pending.lock().unwrap();
            ensure!(!self.stopped.load(Ordering::Acquire), "Host disconnected");
            ensure!(pend.len() < 8, "Host Automation at capacity");
            pend.insert(id.clone(), tx);
        }
        let res = (|| {
            write(
                json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
                AUTO,
            )?;
            let frame = rx
                .recv_timeout(Duration::from_secs(10))
                .map_err(|_| anyhow!("{method}: receipt unknown (disconnect or timeout)"))?;
            if let Some(e) = frame.get("error") {
                return Err(crate::common::HostFault {
                    method: method.to_owned(),
                    code: e["data"]["code"].clone(),
                    kind: e["data"]["type"].clone(),
                    diagnostic_id: e["data"]["diagnostic_id"].as_str().map(str::to_owned),
                    rpc_code: e["code"].clone(),
                }
                .into());
            }
            frame
                .get("result")
                .cloned()
                .ok_or_else(|| anyhow!("{method}: invalid receipt"))
        })();
        self.pending.lock().unwrap().remove(&id);
        res
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    #[test]
    fn rejects_unterminated_or_oversized() {
        assert!(read(&mut Cursor::new(b"{}")).is_err());
        assert!(read(&mut Cursor::new(vec![b'a'; FRAME + 3])).is_err());
    }
    #[test]
    fn rejects_wrong_protocol() {
        assert!(read(&mut Cursor::new(b"{\"jsonrpc\":\"1.0\"}\n")).is_err());
    }
}
