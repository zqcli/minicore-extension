use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

pub const MAIN_THREAD: &str = "main";
pub const MAX_TEXT: usize = 32768;
pub const MAX_PAGE: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Router,
    Worker,
    Helper,
    Maintenance,
}

/// Derived solely from Host v4 context and an existing verified binding.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallContext {
    pub host_id: String,
    pub host_incarnation: String,
    pub agent_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub tool_call_id: String,
    pub task_message_id: Option<String>,
    pub role: Role,
    pub scope: String,
}

pub fn id() -> String {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).expect("secure operating-system random source");
    hex(&bytes)
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut result, "{byte:02x}").expect("string formatting");
    }
    result
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after unix epoch")
        .as_millis()
        .min(i64::MAX as u128) as i64
}

pub fn text_size(value: &str) -> Result<()> {
    ensure!(
        !value.is_empty() && value.len() <= MAX_TEXT,
        "text must contain 1..={MAX_TEXT} UTF-8 bytes"
    );
    Ok(())
}

/// Sanitized native fault; retain machine identity without copying arbitrary
/// provider stderr, payloads or credentials into the local chat.
#[derive(Debug)]
pub struct HostFault {
    pub method: String,
    pub code: Value,
    pub kind: Value,
    pub diagnostic_id: Option<String>,
    pub rpc_code: Value,
}
impl std::fmt::Display for HostFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: Host fault {}", self.method, self.code)
    }
}
impl std::error::Error for HostFault {}

pub fn envelope(result: Result<Value>) -> Value {
    match result {
        Ok(data) => json!({"ok":true,"data":data}),
        Err(error) => {
            let fault = error.downcast_ref::<HostFault>();
            let mut issue = if let Some(host) = fault {
                json!({"code":if host.code.is_null(){host.rpc_code.clone()}else{host.code.clone()},"message":host.to_string(),"host_type":host.kind,"rpc_code":host.rpc_code})
            } else {
                json!({"code":"REQUEST_FAILED","message":error.to_string()})
            };
            if let Some(d) = fault.and_then(|f| f.diagnostic_id.as_ref()) {
                issue["diagnostic_id"] = json!(d);
            }
            json!({"ok":false,"error":issue})
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_fault_identity_is_preserved() {
        let fault = HostFault {
            method: "session.get".into(),
            code: json!(1101),
            kind: json!("storage"),
            diagnostic_id: Some("D-1".into()),
            rpc_code: json!(-32000),
        };
        let v = envelope(Err(fault.into()));
        assert_eq!(v["error"]["code"], 1101);
        assert_eq!(v["error"]["diagnostic_id"], "D-1");
    }
}
