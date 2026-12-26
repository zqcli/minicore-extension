//! Newline-delimited, full-duplex Host RPC. No reader thread waits on a Host call.
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{self, BufRead, Read, Write},
    sync::{
        Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    time::{Duration, Instant},
};

const FRAME: usize = 4 << 20;
#[derive(Default)]
pub(crate) struct Rpc {
    pending: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    changed: Condvar,
    stopped: AtomicBool,
}

pub(super) fn read(input: &mut impl BufRead) -> Result<Option<Value>, String> {
    let mut line = Vec::new();
    input
        .take((FRAME + 2) as u64)
        .read_until(b'\n', &mut line)
        .map_err(|e| e.to_string())?;
    if line.is_empty() {
        return Ok(None);
    }
    if line.len() > FRAME + 1 || line.last() != Some(&b'\n') {
        return Err("oversized or incomplete frame".into());
    }
    serde_json::from_slice(&line)
        .map(Some)
        .map_err(|e| e.to_string())
}
fn write(frame: Value, max: usize) -> Result<(), String> {
    let mut data = serde_json::to_vec(&frame).map_err(|e| e.to_string())?;
    if data.len() > max {
        return Err("JSON-RPC frame exceeds limit".into());
    }
    data.push(b'\n');
    let mut out = io::stdout().lock();
    out.write_all(&data)
        .and_then(|()| out.flush())
        .map_err(|e| e.to_string())
}
pub(super) fn reply(id: &Value, result: Result<Value, String>, code: i32) -> Result<(), String> {
    let frame = match result {
        Ok(v) => json!({"jsonrpc":"2.0","id":id,"result":v}),
        Err(e) => json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":e}}),
    };
    write(frame, FRAME).or_else(|e| {
        write(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32603,"message":e}}),
            FRAME,
        )
    })
}
impl Rpc {
    pub(crate) fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
    pub(super) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.pending.lock().unwrap().clear();
        self.changed.notify_all();
    }
    pub(super) fn resolve(&self, v: Value) {
        if let Some(id) = v["id"].as_str()
            && let Some(waiter) = self.pending.lock().unwrap().remove(id)
        {
            self.changed.notify_all();
            // A cancelled or timed-out caller has already dropped its receiver.
            let _ = waiter.send(v);
        }
    }
    pub(crate) fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        self.call_cancellable(method, params, &super::BACKGROUND)
    }
    pub(super) fn call_cancellable(
        &self,
        method: &str,
        params: Value,
        cancel: &AtomicBool,
    ) -> Result<Value, String> {
        const MAX_HOST_IN_FLIGHT: usize = 6;
        let deadline = Instant::now() + Duration::from_secs(25);
        let remaining = || {
            if cancel.load(Ordering::Acquire) {
                return Err("tool cancelled".to_string());
            }
            if self.stopped() {
                return Err("host connection closing".into());
            }
            deadline
                .checked_duration_since(Instant::now())
                .map(|d| d.min(Duration::from_millis(75)))
                .ok_or_else(|| format!("{method}: receipt not confirmed"))
        };
        let id = format!("superagent-{}", super::new_host_id()?);
        let mut pending = self.pending.lock().unwrap();
        while pending.len() >= MAX_HOST_IN_FLIGHT {
            pending = self.changed.wait_timeout(pending, remaining()?).unwrap().0;
        }
        remaining()?;
        let (waiter, receipt) = mpsc::channel();
        pending.insert(id.clone(), waiter);
        drop(pending);
        if let Err(e) = write(
            json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
            1 << 20,
        ) {
            self.pending.lock().unwrap().remove(&id);
            self.changed.notify_all();
            return Err(e);
        }
        // Once sent, only a Host receipt or connection close releases the slot.
        let mut r = loop {
            match receipt.recv_timeout(remaining()?) {
                Ok(response) => {
                    remaining()?;
                    break response;
                }
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return Err("host connection closing".into()),
            }
        };
        if let Some(e) = r.get("error") {
            let code = e["code"].as_i64();
            let forbidden =
                code == Some(1004) || e.to_string().to_ascii_lowercase().contains("forbidden");
            return Err(format!(
                "{method} rejected ({}){}",
                code.map_or_else(|| "?".into(), |x| x.to_string()),
                if forbidden { " forbidden" } else { "" }
            ));
        }
        r.get_mut("result")
            .map(Value::take)
            .ok_or_else(|| format!("{method}: invalid receipt"))
    }
}
