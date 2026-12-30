//! One request per private loopback connection. The descriptor is scoped to a dispatcher generation.
use crate::store::{Db, Store, err, random_hex};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;

const MAX: usize = 2 * 1024 * 1024;
const MAX_HANDLERS: usize = 32;
const TIMEOUT: Duration = Duration::from_millis(1500);

pub trait ChatIpcBackend: Send + Sync + 'static {
    fn rotate_session(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_session_id: Option<&str>,
    ) -> Result<Value, String>;
    fn status_extra(&self) -> Value;
    fn wake(&self);
    fn search_public(&self, query: &str, limit: usize) -> Result<Value, String>;
    fn inspect_session(
        &self,
        kind: &str,
        session_id: &str,
        cursor: Option<&str>,
        anchor_turn_id: Option<&str>,
        run_id: Option<&str>,
        limit: usize,
    ) -> Result<Value, String>;
    fn send_agent(
        &self,
        target_kind: &str,
        target_id: &str,
        message_id: &str,
        text: &str,
        thread_id: Option<&str>,
        expected_assignment_id: Option<&str>,
    ) -> Result<Value, String>;
    fn cancel_target(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_revision: Option<i64>,
        run_id: Option<&str>,
        expected_turn_id: Option<&str>,
        reason: Option<&str>,
    ) -> Result<Value, String>;
}
fn descriptor(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push(".chat.json");
    name.into()
}
fn remaining(end: Instant) -> Db<Duration> {
    end.checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| "chat IPC timeout".into())
}
fn receive(stream: &mut TcpStream, end: Instant) -> Db<Value> {
    let mut read = |mut buf: &mut [u8]| -> Db<()> {
        while !buf.is_empty() {
            stream.set_read_timeout(Some(remaining(end)?))?;
            let n = stream.read(buf)?;
            if n == 0 {
                return Err("incomplete chat IPC frame".into());
            }
            buf = &mut buf[n..];
        }
        Ok(())
    };
    let mut header = [0; 4];
    read(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if !(1..=MAX).contains(&len) {
        return Err("invalid chat IPC frame length".into());
    }
    let mut buf = vec![0; len];
    read(&mut buf)?;
    Ok(serde_json::from_slice(&buf)?)
}
fn frame(msg: &Value) -> Db<Vec<u8>> {
    let mut buf = vec![0; 4];
    serde_json::to_writer(&mut buf, msg)?;
    let len = buf.len() - 4;
    if len > MAX {
        return Err("chat IPC frame exceeds limit".into());
    }
    buf[..4].copy_from_slice(&(len as u32).to_be_bytes());
    Ok(buf)
}
fn send(stream: &mut TcpStream, mut bytes: &[u8], end: Instant) -> Db<()> {
    while !bytes.is_empty() {
        stream.set_write_timeout(Some(remaining(end)?))?;
        let n = stream.write(bytes)?;
        if n == 0 {
            return Err("incomplete chat IPC write".into());
        }
        bytes = &bytes[n..];
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(
    tag = "method",
    content = "params",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Request {
    Status {},
    RotateSession {
        target_kind: String,
        target_id: String,
        #[serde(default)]
        expected_session_id: Option<String>,
    },
    History {
        after_seq: Option<i64>,
        before_seq: Option<i64>,
        limit: Option<usize>,
    },
    LocatePublic {
        message_id: String,
    },
    DismissHelper {
        session_id: String,
    },
    PinThread {
        thread_id: String,
        pinned: bool,
    },
    PromoteThread {
        thread_id: String,
        scope: String,
    },
    RenameThread {
        thread_id: String,
        #[serde(default)]
        title: Option<String>,
    },
    ArchiveThread {
        thread_id: String,
        archived: bool,
    },
    ApproveTask {
        task_id: String,
        expected_revision: i64,
        #[serde(default)]
        report_id: Option<String>,
    },
    ForgetMemory {
        scope: String,
        key: String,
        #[serde(default)]
        expected_revision: Option<i64>,
    },
    Submit {
        message_id: String,
        text: String,
        #[serde(default)]
        thread_id: Option<String>,
        #[serde(default)]
        reply_to: Option<String>,
    },
    Search {
        query: String,
        limit: Option<usize>,
    },
    InspectSession {
        kind: String,
        session_id: String,
        cursor: Option<String>,
        #[serde(default)]
        anchor_turn_id: Option<String>,
        #[serde(default)]
        run_id: Option<String>,
        limit: Option<usize>,
    },
    SendAgent {
        target_kind: String,
        target_id: String,
        message_id: String,
        text: String,
        #[serde(default)]
        thread_id: Option<String>,
        #[serde(default)]
        expected_assignment_id: Option<String>,
    },
    CancelTarget {
        target_kind: String,
        target_id: String,
        #[serde(default)]
        expected_revision: Option<i64>,
        #[serde(default)]
        run_id: Option<String>,
        #[serde(default)]
        expected_turn_id: Option<String>,
        #[serde(default)]
        reason: Option<String>,
    },
}
fn dispatch(store: &Store, backend: &dyn ChatIpcBackend, token: &str, mut req: Value) -> Db<Value> {
    let obj = req.as_object_mut().ok_or("invalid chat IPC request")?;
    let supplied = obj
        .remove("token")
        .ok_or("chat IPC authentication failed")?;
    if !bool::from(
        token
            .as_bytes()
            .ct_eq(supplied.as_str().unwrap_or_default().as_bytes()),
    ) {
        return Err("chat IPC authentication failed".into());
    }
    if !req["params"].is_object() {
        return Err("invalid chat IPC parameters".into());
    }
    let submit =
        |mid: &str, body: &str, thread_id: Option<&str>, reply_to: Option<&str>| -> Db<Value> {
            let row = store.submit_in_thread_reply(mid, body, thread_id, reply_to)?;
            backend.wake();
            Ok(row)
        };
    match serde_json::from_value::<Request>(req)? {
        Request::RotateSession {
            target_kind,
            target_id,
            expected_session_id,
        } => {
            Ok(backend.rotate_session(&target_kind, &target_id, expected_session_id.as_deref())?)
        }
        Request::Status {} => {
            let mut status = store.status()?;
            let extra = backend.status_extra();
            if let Some(m) = extra.as_object() {
                status.as_object_mut().unwrap().extend(m.clone());
            }
            Ok(status)
        }
        Request::History {
            after_seq,
            before_seq,
            limit,
        } => Ok(store.history(after_seq, before_seq, limit.unwrap_or(50))?),
        Request::LocatePublic { message_id } => Ok(store.locate_public(&message_id)?),
        Request::DismissHelper { session_id } => Ok(json!(store.dismiss_helper(&session_id)?)),
        Request::PinThread { thread_id, pinned } => {
            Ok(json!(store.pin_thread(&thread_id, pinned)?))
        }
        Request::PromoteThread { thread_id, scope } => {
            Ok(store.promote_thread(&thread_id, &scope)?)
        }
        Request::RenameThread { thread_id, title } => {
            Ok(store.rename_thread(&thread_id, title.as_deref())?)
        }
        Request::ArchiveThread {
            thread_id,
            archived,
        } => Ok(json!(store.archive_thread(&thread_id, archived)?)),
        Request::ApproveTask {
            task_id,
            expected_revision,
            report_id,
        } => Ok(store.approve_task_with_report(
            &task_id,
            expected_revision,
            report_id.as_deref(),
        )?),
        Request::ForgetMemory {
            scope,
            key,
            expected_revision,
        } => Ok(store.forget_memory_ui(&scope, &key, expected_revision)?),
        Request::Submit {
            message_id,
            text,
            thread_id,
            reply_to,
        } => submit(
            &message_id,
            &text,
            thread_id.as_deref(),
            reply_to.as_deref(),
        ),
        Request::Search { query, limit } => Ok(backend.search_public(&query, limit.unwrap_or(15))?),
        Request::InspectSession {
            kind,
            session_id,
            cursor,
            anchor_turn_id,
            run_id,
            limit,
        } => Ok(backend.inspect_session(
            &kind,
            &session_id,
            cursor.as_deref(),
            anchor_turn_id.as_deref(),
            run_id.as_deref(),
            limit.unwrap_or(30),
        )?),
        Request::SendAgent {
            target_kind,
            target_id,
            message_id,
            text,
            thread_id,
            expected_assignment_id,
        } => match target_kind.as_str() {
            "router" => submit(&message_id, &text, thread_id.as_deref(), None),
            "worker" | "helper" => Ok(backend.send_agent(
                &target_kind,
                &target_id,
                &message_id,
                &text,
                thread_id.as_deref(),
                expected_assignment_id.as_deref(),
            )?),
            _ => Err("invalid target_kind".into()),
        },
        Request::CancelTarget {
            target_kind,
            target_id,
            expected_revision,
            run_id,
            expected_turn_id,
            reason,
        } => Ok(backend.cancel_target(
            &target_kind,
            &target_id,
            expected_revision,
            run_id.as_deref(),
            expected_turn_id.as_deref(),
            reason.as_deref(),
        )?),
    }
}
fn handle(mut stream: TcpStream, store: Store, backend: Arc<dyn ChatIpcBackend>, token: String) {
    let result = receive(&mut stream, Instant::now() + TIMEOUT)
        .and_then(|req| dispatch(&store, backend.as_ref(), &token, req));
    let reply = match result {
        Ok(v) => json!({"ok":true,"result":v}),
        Err(e) => json!({"ok":false,"error":e.to_string().chars().take(512).collect::<String>()}),
    };
    let end = Instant::now() + TIMEOUT;
    if let Ok(bytes) = frame(&reply).or_else(|e| frame(&json!({"ok":false,"error":e.to_string()})))
    {
        let _ = send(&mut stream, &bytes, end);
    }
    let _ = stream.shutdown(Shutdown::Write);
}
fn publish(path: &Path, port: u16, token: &str) -> Db<()> {
    let tmp = path.with_extension(format!("{}.tmp", random_hex::<12>()?));
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(&tmp)?;
    let result = serde_json::to_writer(
        file,
        &json!({"version":1,"host":"127.0.0.1","port":port,"token":token}),
    )
    .map_err(std::io::Error::other)
    .and_then(|_| fs::rename(&tmp, path));
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    Ok(result?)
}
pub struct ChatIpcServer {
    path: PathBuf,
    addr: SocketAddr,
    token: String,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}
impl ChatIpcServer {
    pub fn start(store: Store, backend: Arc<dyn ChatIpcBackend>) -> Result<Self, String> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(err)?;
        let addr = listener.local_addr().map_err(err)?;
        let path = descriptor(store.path());
        let token = random_hex::<32>()?;
        let secret = token.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let busy =
            frame(&json!({"ok":false,"error":"chat IPC busy: concurrent handler limit reached"}))
                .map_err(err)?;
        let thread = thread::Builder::new()
            .name("chat-ipc".into())
            .spawn(move || {
                let mut handlers = Vec::<(JoinHandle<()>, TcpStream)>::new();
                for incoming in listener.incoming() {
                    if stopped.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(mut stream) = incoming else { break };
                    for i in (0..handlers.len()).rev() {
                        if handlers[i].0.is_finished() {
                            let _ = handlers.swap_remove(i).0.join();
                        }
                    }
                    if handlers.len() >= MAX_HANDLERS {
                        // The accept loop never waits for a slot or decodes a request.
                        // Send the small error frame first, then briefly drain a normal
                        // request to avoid resetting the connection on close.
                        let _ = send(
                            &mut stream,
                            &busy,
                            Instant::now() + Duration::from_millis(5),
                        );
                        let _ = stream.shutdown(Shutdown::Write);
                        if stream
                            .set_read_timeout(Some(Duration::from_millis(1)))
                            .is_ok()
                        {
                            let _ = stream.read(&mut [0u8; 4096]);
                        }
                        continue;
                    }
                    let Ok(control) = stream.try_clone() else {
                        continue;
                    };
                    let store = store.clone();
                    let b = backend.clone();
                    let token = secret.clone();
                    if let Ok(h) = thread::Builder::new()
                        .name("chat-request".into())
                        .spawn(move || handle(stream, store, b, token))
                    {
                        handlers.push((h, control));
                    }
                }
                for (_, socket) in &handlers {
                    let _ = socket.shutdown(Shutdown::Both);
                }
                // Wake slow readers immediately. A backend RPC may outlive the
                // socket; shutdown must never wait indefinitely for external I/O.
                let deadline = Instant::now() + Duration::from_millis(250);
                for (h, _) in handlers {
                    while !h.is_finished() && Instant::now() < deadline {
                        thread::park_timeout(Duration::from_millis(1));
                    }
                    if h.is_finished() {
                        let _ = h.join();
                    }
                }
            })
            .map_err(err)?;
        let server = Self {
            path,
            addr,
            token,
            stop,
            thread: Some(thread),
        };
        publish(&server.path, addr.port(), &server.token).map_err(err)?;
        Ok(server)
    }
}
impl Drop for ChatIpcServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, TIMEOUT);
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
        if let Ok(bytes) = fs::read(&self.path)
            && let Ok(ep) = serde_json::from_slice::<Value>(&bytes)
            && ep["token"] == self.token
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[derive(Clone, Debug)]
pub struct ChatClient {
    path: PathBuf,
}
pub type ChatIpcClient = ChatClient;
impl ChatClient {
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: descriptor(path.as_ref()),
        }
    }
    fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        self.exchange(method, params).map_err(err)
    }
    fn exchange(&self, method: &str, params: Value) -> Db<Value> {
        let end = Instant::now() + TIMEOUT;
        let ep: Value = serde_json::from_slice(&fs::read(&self.path)?)?;
        let invalid = "invalid local chat endpoint";
        if ep.get("version").is_some_and(|v| v != 1)
            || ep.get("host").is_some_and(|v| v != "127.0.0.1")
        {
            return Err(invalid.into());
        }
        let port = ep["port"]
            .as_u64()
            .and_then(|p| u16::try_from(p).ok())
            .filter(|p| *p > 0)
            .ok_or(invalid)?;
        let token = ep["token"]
            .as_str()
            .filter(|v| v.len() == 64)
            .ok_or(invalid)?;
        let request = frame(&json!({"token":token,"method":method,"params":params}))?;
        let mut stream =
            TcpStream::connect_timeout(&(Ipv4Addr::LOCALHOST, port).into(), remaining(end)?)?;
        if let Err(write_error) = send(&mut stream, &request, end) {
            // The server can finish an overload response during a large write.
            // Prefer a complete error frame, but never replay the request.
            let deadline = end.min(Instant::now() + Duration::from_millis(50));
            if let Ok(reply) = receive(&mut stream, deadline)
                && reply["ok"] == false
                && let Some(error) = reply["error"].as_str().filter(|e| !e.is_empty())
            {
                return Err(error.to_owned().into());
            }
            return Err(write_error);
        }
        let mut result = receive(&mut stream, end)?;
        if result["ok"] != true {
            return Err(result["error"]
                .as_str()
                .unwrap_or("chat IPC failed")
                .to_owned()
                .into());
        }
        result
            .get_mut("result")
            .map(Value::take)
            .ok_or_else(|| "invalid chat IPC response".into())
    }
    pub fn rotate_session(&self, target_kind: &str, target_id: &str) -> Result<Value, String> {
        self.rotate_session_checked(target_kind, target_id, None)
    }
    pub fn rotate_session_checked(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_session_id: Option<&str>,
    ) -> Result<Value, String> {
        self.call(
            "rotate_session",
            json!({
                "target_kind": target_kind,
                "target_id": target_id,
                "expected_session_id": expected_session_id
            }),
        )
    }
    pub fn status(&self) -> Result<Value, String> {
        self.call("status", json!({}))
    }
    pub fn submit(&self, message_id: &str, text: &str) -> Result<Value, String> {
        self.submit_in_thread(message_id, text, None)
    }
    pub fn submit_in_thread(
        &self,
        message_id: &str,
        text: &str,
        thread_id: Option<&str>,
    ) -> Result<Value, String> {
        self.submit_in_thread_reply(message_id, text, thread_id, None)
    }
    pub fn submit_in_thread_reply(
        &self,
        message_id: &str,
        text: &str,
        thread_id: Option<&str>,
        reply_to: Option<&str>,
    ) -> Result<Value, String> {
        let mut params = json!({"message_id":message_id,"text":text,"thread_id":thread_id});
        if let Some(id) = reply_to {
            params["reply_to"] = id.into();
        }
        self.call("submit", params)
    }
    pub fn history(
        &self,
        after_seq: Option<i64>,
        before_seq: Option<i64>,
        limit: usize,
    ) -> Result<Value, String> {
        self.call(
            "history",
            json!({"after_seq":after_seq,"before_seq":before_seq,"limit":limit}),
        )
    }
    pub fn locate_public(&self, message_id: &str) -> Result<Value, String> {
        self.call("locate_public", json!({"message_id":message_id}))
    }
    pub fn dismiss_helper(&self, session_id: &str) -> Result<bool, String> {
        self.call("dismiss_helper", json!({"session_id":session_id}))?
            .as_bool()
            .ok_or_else(|| "invalid dismissal response".into())
    }
    pub fn pin_thread(&self, thread_id: &str, pinned: bool) -> Result<bool, String> {
        self.call("pin_thread", json!({"thread_id":thread_id,"pinned":pinned}))?
            .as_bool()
            .ok_or_else(|| "invalid pin_thread response".into())
    }
    pub fn promote_thread(&self, thread_id: &str, scope: &str) -> Result<Value, String> {
        self.call(
            "promote_thread",
            json!({"thread_id":thread_id,"scope":scope}),
        )
    }
    pub fn rename_thread(&self, thread_id: &str, title: Option<&str>) -> Result<Value, String> {
        self.call(
            "rename_thread",
            json!({"thread_id":thread_id,"title":title}),
        )
    }
    pub fn archive_thread(&self, thread_id: &str, archived: bool) -> Result<bool, String> {
        self.call(
            "archive_thread",
            json!({"thread_id":thread_id,"archived":archived}),
        )?
        .as_bool()
        .ok_or_else(|| "invalid archive_thread response".into())
    }
    pub fn approve_task(&self, task_id: &str, expected_revision: i64) -> Result<Value, String> {
        self.approve_task_report(task_id, expected_revision, None)
    }
    pub fn approve_task_report(
        &self,
        task_id: &str,
        expected_revision: i64,
        report_id: Option<&str>,
    ) -> Result<Value, String> {
        self.call(
            "approve_task",
            json!({"task_id":task_id,"expected_revision":expected_revision,"report_id":report_id}),
        )
    }
    pub fn forget_memory(
        &self,
        scope: &str,
        key: &str,
        expected_revision: Option<i64>,
    ) -> Result<Value, String> {
        self.call(
            "forget_memory",
            json!({"scope":scope,"key":key,"expected_revision":expected_revision}),
        )
    }
    pub fn search(&self, query: &str, limit: usize) -> Result<Value, String> {
        self.call("search", json!({"query":query,"limit":limit}))
    }
    pub fn inspect_session(
        &self,
        kind: &str,
        session_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        self.inspect_session_anchored(kind, session_id, cursor, None, None, limit)
    }
    pub fn inspect_session_anchored(
        &self,
        kind: &str,
        session_id: &str,
        cursor: Option<&str>,
        anchor_turn_id: Option<&str>,
        run_id: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        self.call(
            "inspect_session",
            json!({
                "kind": kind,
                "session_id": session_id,
                "cursor": cursor,
                "anchor_turn_id": anchor_turn_id,
                "run_id": run_id,
                "limit": limit
            }),
        )
    }
    pub fn send_agent(
        &self,
        target_kind: &str,
        target_id: &str,
        message_id: &str,
        text: &str,
    ) -> Result<Value, String> {
        self.send_agent_with_context(target_kind, target_id, message_id, text, None, None)
    }
    pub fn send_agent_with_context(
        &self,
        target_kind: &str,
        target_id: &str,
        message_id: &str,
        text: &str,
        thread_id: Option<&str>,
        expected_assignment_id: Option<&str>,
    ) -> Result<Value, String> {
        self.call(
            "send_agent",
            json!({
                "target_kind": target_kind,
                "target_id": target_id,
                "message_id": message_id,
                "text": text,
                "thread_id": thread_id,
                "expected_assignment_id": expected_assignment_id
            }),
        )
    }
    pub fn cancel_target(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_revision: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        self.cancel_target_checked(
            target_kind,
            target_id,
            expected_revision,
            None,
            None,
            reason,
        )
    }
    pub fn cancel_target_checked(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_revision: Option<i64>,
        run_id: Option<&str>,
        expected_turn_id: Option<&str>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        self.call(
            "cancel_target",
            json!({
                "target_kind": target_kind,
                "target_id": target_id,
                "expected_revision": expected_revision,
                "run_id": run_id,
                "expected_turn_id": expected_turn_id,
                "reason": reason
            }),
        )
    }
}
