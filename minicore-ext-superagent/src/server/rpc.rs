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
fn session_missing_tag(method: &str, text: &str) -> Option<&'static str> {
    if !method.starts_with("session.") {
        return None;
    }
    let lower = text.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return None;
    }
    if lower.contains("session not found") {
        Some("session not found")
    } else if lower.contains("unknown session") {
        Some("unknown session")
    } else if lower.contains("no such session") {
        Some("no such session")
    } else if lower.contains("session evicted") {
        Some("session evicted")
    } else if lower.contains("session expired") {
        Some("session expired")
    } else if lower.contains("session closed") {
        Some("session closed")
    } else if lower.contains("session gone") {
        Some("session gone")
    } else {
        None
    }
}
pub(crate) fn format_rpc_error(method: &str, e: &Value) -> String {
    let code = e["code"].as_i64();
    let msg = e["message"].as_str().unwrap_or("");
    let data = &e["data"];
    let data_code = data["code"].as_i64();
    let data_type = data["type"].as_str().unwrap_or("");
    let data_msg = data["message"].as_str().unwrap_or("");
    let reason = data["reason"].as_str().unwrap_or("");
    let display_code = data_code
        .or(code)
        .map_or_else(|| "?".into(), |x| x.to_string());
    let clean_type = data_type.trim();
    let valid_type = !clean_type.is_empty()
        && clean_type
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if data_code == Some(1004) || clean_type == "HOST_ACCESS_FORBIDDEN" {
        return format!("{method} rejected ({display_code}) forbidden");
    }
    if data_code == Some(2202) || clean_type == "AGENT_SESSION_NOT_FOUND" {
        return format!("{method} rejected ({display_code}) session not found");
    }
    if matches!(data_code, Some(3101 | 3102))
        || matches!(
            clean_type,
            "SESSION_LIFECYCLE_CLOSED" | "SESSION_LIFECYCLE_CLOSING"
        )
    {
        return format!("{method} rejected ({display_code}) session closed");
    }
    // Structured Host Faults with other codes/types must not be hijacked by text heuristics.
    if data_code.is_some() || valid_type {
        return if valid_type {
            format!("{method} rejected ({display_code}) {clean_type}")
        } else {
            format!("{method} rejected ({display_code})")
        };
    }
    let is_auth_denied = |text: &str| {
        let lower = text.to_ascii_lowercase();
        lower.contains("forbidden")
            || lower.contains("unauthorized")
            || lower.contains("not authorized")
    };
    let forbidden = code == Some(1004)
        || is_auth_denied(msg)
        || is_auth_denied(data_msg)
        || is_auth_denied(reason)
        || data.as_str().is_some_and(is_auth_denied);
    if forbidden {
        return format!("{method} rejected ({display_code}) forbidden");
    }
    let missing_tag = session_missing_tag(method, msg)
        .or_else(|| session_missing_tag(method, data_msg))
        .or_else(|| session_missing_tag(method, reason));
    if let Some(tag) = missing_tag {
        return format!("{method} rejected ({display_code}) {tag}");
    }
    format!("{method} rejected ({display_code})")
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
            return Err(format_rpc_error(method, e));
        }
        r.get_mut("result")
            .map(Value::take)
            .ok_or_else(|| format!("{method}: invalid receipt"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_rpc_error_decodes_host_fault_data_codes_and_types() {
        assert_eq!(
            format_rpc_error(
                "session.get",
                &json!({"code": -32000, "message": "Business operation failed", "data": {"code": 1004, "type": "HOST_ACCESS_FORBIDDEN", "message": "denied"}})
            ),
            "session.get rejected (1004) forbidden"
        );
        assert_eq!(
            format_rpc_error(
                "session.get",
                &json!({"code": -32000, "message": "Business operation failed", "data": {"code": 2202, "type": "AGENT_SESSION_NOT_FOUND", "message": "missing"}})
            ),
            "session.get rejected (2202) session not found"
        );
        assert_eq!(
            format_rpc_error(
                "session.get",
                &json!({"code": -32000, "message": "Business operation failed", "data": {"code": 3101, "type": "SESSION_LIFECYCLE_CLOSED", "message": "closed"}})
            ),
            "session.get rejected (3101) session closed"
        );
        assert_eq!(
            format_rpc_error(
                "session.get",
                &json!({"code": -32000, "message": "Business operation failed", "data": {"code": 3102, "type": "SESSION_LIFECYCLE_CLOSING", "message": "closing"}})
            ),
            "session.get rejected (3102) session closed"
        );
        assert_eq!(
            format_rpc_error(
                "session.get",
                &json!({"code": -32000, "message": "resource not found"})
            ),
            "session.get rejected (-32000)"
        );
        assert_eq!(
            format_rpc_error(
                "message.send",
                &json!({"code": -32000, "message": "Business operation failed", "data": {"code": 3103, "type": "SESSION_BUSY", "message": "secret long body"}})
            ),
            "message.send rejected (3103) SESSION_BUSY"
        );
        // Structured non-missing Fault must NOT be hijacked by "session closed" text in message.
        assert_eq!(
            format_rpc_error(
                "session.get",
                &json!({"code": -32000, "message": "Business operation failed", "data": {"code": 3103, "type": "SESSION_BUSY", "message": "session closed while retrying"}})
            ),
            "session.get rejected (3103) SESSION_BUSY"
        );
    }
}
