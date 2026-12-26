//! One request per private loopback connection. The descriptor is scoped to a dispatcher generation.
use crate::store::{Db, Store, err, random_hex};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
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
const TIMEOUT: Duration = Duration::from_millis(1500);

pub trait ChatIpcBackend: Send + Sync + 'static {
    fn status_extra(&self) -> Value;
    fn wake(&self);
    fn search_public(&self, query: &str, limit: usize) -> Result<Value, String>;
    fn inspect_session(
        &self,
        kind: &str,
        session_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Value, String>;
    fn send_agent(
        &self,
        target_kind: &str,
        target_id: &str,
        message_id: &str,
        text: &str,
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
    Submit {
        message_id: String,
        text: String,
        #[serde(default)]
        thread_id: Option<String>,
    },
    Search {
        query: String,
        limit: Option<usize>,
    },
    InspectSession {
        kind: String,
        session_id: String,
        cursor: Option<String>,
        limit: Option<usize>,
    },
    SendAgent {
        target_kind: String,
        target_id: String,
        message_id: String,
        text: String,
        #[serde(default)]
        thread_id: Option<String>,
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
    let submit = |mid: &str, body: &str, thread_id: Option<&str>| -> Db<Value> {
        let row = store.submit_in_thread(mid, body, thread_id)?;
        backend.wake();
        Ok(row)
    };
    match serde_json::from_value::<Request>(req)? {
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
        Request::Submit {
            message_id,
            text,
            thread_id,
        } => submit(&message_id, &text, thread_id.as_deref()),
        Request::Search { query, limit } => Ok(backend.search_public(&query, limit.unwrap_or(15))?),
        Request::InspectSession {
            kind,
            session_id,
            cursor,
            limit,
        } => Ok(backend.inspect_session(
            &kind,
            &session_id,
            cursor.as_deref(),
            limit.unwrap_or(30),
        )?),
        Request::SendAgent {
            target_kind,
            target_id,
            message_id,
            text,
            thread_id,
        } => match target_kind.as_str() {
            "router" => submit(&message_id, &text, thread_id.as_deref()),
            "worker" | "helper" => {
                Ok(backend.send_agent(&target_kind, &target_id, &message_id, &text)?)
            }
            _ => Err("invalid target_kind".into()),
        },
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
        let thread = thread::Builder::new()
            .name("chat-ipc".into())
            .spawn(move || {
                let mut handlers = Vec::<JoinHandle<()>>::new();
                for incoming in listener.incoming() {
                    if stopped.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(stream) = incoming else { break };
                    let mut i = 0;
                    while i < handlers.len() {
                        if handlers[i].is_finished() {
                            let _ = handlers.swap_remove(i).join();
                        } else {
                            i += 1;
                        }
                    }
                    if handlers.len() >= 32 {
                        continue;
                    }
                    let store = store.clone();
                    let b = backend.clone();
                    let token = secret.clone();
                    if let Ok(h) = thread::Builder::new()
                        .name("chat-request".into())
                        .spawn(move || handle(stream, store, b, token))
                    {
                        handlers.push(h);
                    }
                }
                for h in handlers {
                    let _ = h.join();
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
        let mut stream =
            TcpStream::connect_timeout(&(Ipv4Addr::LOCALHOST, port).into(), remaining(end)?)?;
        send(
            &mut stream,
            &frame(&json!({"token":token,"method":method,"params":params}))?,
            end,
        )?;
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
        self.call(
            "submit",
            json!({"message_id":message_id,"text":text,"thread_id":thread_id}),
        )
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
        self.call(
            "inspect_session",
            json!({"kind":kind,"session_id":session_id,"cursor":cursor,"limit":limit}),
        )
    }
    pub fn send_agent(
        &self,
        target_kind: &str,
        target_id: &str,
        message_id: &str,
        text: &str,
    ) -> Result<Value, String> {
        self.call("send_agent",json!({"target_kind":target_kind,"target_id":target_id,"message_id":message_id,"text":text}))
    }
}
