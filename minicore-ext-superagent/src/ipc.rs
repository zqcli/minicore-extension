//! Local UI transport. Authentication and framing are independent of business dispatch.
use crate::common::{envelope, hex};
use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};
use subtle::ConstantTimeEq;

const MAX_FRAME: usize = 2 * 1024 * 1024;
const LIMIT: usize = 32;
const TIMEOUT: Duration = Duration::from_millis(1500);
pub type Handler = Arc<dyn Fn(&str, Value) -> Result<Value> + Send + Sync>;

// Configured locally by the owner. A source secret is never a chat/control
// credential, even if the adapter supplies a valid-looking internal ID.
#[derive(Clone)]
pub(crate) struct TriggerSource {
    token: String,
    pub(crate) allow_candidates: bool,
}

pub(crate) fn trigger_sources(config: Option<&Value>) -> Result<BTreeMap<String, TriggerSource>> {
    let mut sources = BTreeMap::<String, TriggerSource>::new();
    let Some(config) = config else {
        return Ok(sources);
    };
    let entries = config
        .as_object()
        .context("trigger_sources must be an object")?;
    for (source, value) in entries {
        ensure!(
            !source.is_empty()
                && source.len() <= 128
                && source
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
            "invalid trigger source ID"
        );
        let obj = value
            .as_object()
            .context("trigger source must be an object")?;
        ensure!(
            obj.keys()
                .all(|k| matches!(k.as_str(), "token_file" | "allow_candidates")),
            "unknown trigger source setting"
        );
        let file = Path::new(
            value["token_file"]
                .as_str()
                .context("trigger source requires token_file")?,
        );
        ensure!(file.is_absolute(), "trigger token_file must be absolute");
        // Owners may provision individual files; neither the owner descriptor
        // nor its secret is supplied to the adapter.
        let parent = file.parent().context("trigger token parent required")?;
        ensure!(parent.is_dir(), "trigger token parent unavailable");
        prepare_private_dir(parent)?;
        let meta = fs::symlink_metadata(file).context("trigger token file unavailable")?;
        ensure!(
            meta.is_file() && meta.len() <= 66,
            "invalid trigger token file"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            ensure!(
                meta.permissions().mode() & 0o077 == 0,
                "trigger token file must be private"
            );
        }
        #[cfg(windows)]
        verify_windows_acl(file)?;
        let token = fs::read_to_string(file)?.trim().to_owned();
        ensure!(
            token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
            "trigger token must be 64 hex characters"
        );
        ensure!(
            !sources.values().any(|s| s.token == token),
            "trigger source credentials must be distinct"
        );
        let allow_candidates = value
            .get("allow_candidates")
            .map(|v| v.as_bool().context("allow_candidates must be boolean"))
            .transpose()?
            .unwrap_or(false);
        sources.insert(
            source.clone(),
            TriggerSource {
                token,
                allow_candidates,
            },
        );
    }
    Ok(sources)
}

pub(crate) type TriggerHandler = Arc<dyn Fn(&str, bool, Value) -> Result<Value> + Send + Sync>;
pub(crate) struct TriggerIngress {
    pub(crate) sources: BTreeMap<String, TriggerSource>,
    pub(crate) handler: TriggerHandler,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    version: u8,
    host: Ipv4Addr,
    port: u16,
    token: String,
    generation: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    token: String,
    method: String,
    params: Value,
}

fn descriptor_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_os_string();
    name.push(".chat.json");
    PathBuf::from(name)
}
fn event_descriptor_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_os_string();
    name.push(".events.json");
    PathBuf::from(name)
}

/// Callers must not use a public or shared directory. Never loosen an existing directory.
pub fn prepare_private_dir(dir: &Path) -> Result<()> {
    ensure!(dir.is_absolute(), "data directory must be absolute");
    if !dir.exists() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)?;
        }
        #[cfg(not(unix))]
        fs::create_dir_all(dir)?;
    }
    ensure!(
        fs::symlink_metadata(dir)?.file_type().is_dir(),
        "data directory must be a real directory"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            fs::metadata(dir)?.permissions().mode() & 0o077 == 0,
            "data directory is not private (require mode 0700): {}",
            dir.display()
        );
    }
    // Windows requires an ACL check; no permissive fallback to a shared temp dir.
    #[cfg(windows)]
    verify_windows_acl(dir)?;
    Ok(())
}

#[cfg(windows)]
fn verify_windows_acl(dir: &Path) -> Result<()> {
    // Compare actual ACL SIDs, not localized group names. System/Administrators and
    // current owner are accepted; uncertainty is an installation error, not an auto-repair.
    let script = r#"$ErrorActionPreference='Stop'; $p=$env:MINICORE_SA_ACL_PATH; $u=[System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value; $a=Get-Acl -LiteralPath $p; $allowed=@($u,'S-1-5-18','S-1-5-32-544'); $owner=$a.GetOwner([System.Security.Principal.SecurityIdentifier]).Value; if ($allowed -notcontains $owner) { exit 2 }; foreach ($r in $a.GetAccessRules($true,$true,[System.Security.Principal.SecurityIdentifier])) { if ($r.AccessControlType -eq 'Allow' -and $allowed -notcontains $r.IdentityReference.Value) { exit 3 } }; exit 0"#;
    let result = std::process::Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .env("MINICORE_SA_ACL_PATH", dir)
        .output()
        .context("could not verify Windows directory ACL")?;
    ensure!(
        result.status.success(),
        "data directory ACL is not demonstrably private; choose a user-private directory"
    );
    Ok(())
}

fn read_descriptor(path: &Path) -> Result<Descriptor> {
    let meta =
        fs::symlink_metadata(path).context("Extension backend unavailable; no descriptor")?;
    ensure!(
        meta.is_file() && meta.len() <= 4096,
        "unsafe or invalid backend descriptor"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "backend descriptor not private"
        );
    }
    let d: Descriptor = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(
        d.version == 2
            && d.host == Ipv4Addr::LOCALHOST
            && d.port != 0
            && d.token.len() == 64
            && d.token.bytes().all(|b| b.is_ascii_hexdigit())
            && !d.generation.is_empty(),
        "unsupported or invalid backend descriptor"
    );
    Ok(d)
}

fn write_frame(stream: &mut impl Write, value: &impl Serialize) -> Result<()> {
    let body = serde_json::to_vec(value)?;
    ensure!(body.len() <= MAX_FRAME, "IPC frame exceeds 2 MiB");
    stream.write_all(&(body.len() as u32).to_be_bytes())?;
    stream.write_all(&body)?;
    stream.flush()?;
    Ok(())
}

fn read_frame<T: serde::de::DeserializeOwned>(stream: &mut impl Read) -> Result<T> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    ensure!((1..=MAX_FRAME).contains(&size), "invalid IPC frame length");
    let mut body = vec![0; size];
    stream.read_exact(&mut body)?;
    Ok(serde_json::from_slice(&body)?)
}

fn set_timeouts(stream: &TcpStream) -> Result<()> {
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    Ok(())
}

#[derive(Clone)]
pub struct Client {
    db: PathBuf,
}
impl Client {
    pub fn new(db: &Path) -> Self {
        Self { db: db.to_owned() }
    }
    pub fn call(&self, method: &str, params: Value) -> Result<Value> {
        let d = read_descriptor(&descriptor_path(&self.db))?;
        let addr = SocketAddrV4::new(d.host, d.port);
        let mut stream = TcpStream::connect_timeout(&addr.into(), TIMEOUT)
            .context("Extension backend unavailable")?;
        set_timeouts(&stream)?;
        // A user-selected model-backed query can cold-load its encoder. Keep normal
        // transport/receipt deadlines unchanged; only this read-only slow path waits longer.
        if method == "search" && params["search_mode"] == "hybrid" {
            stream.set_read_timeout(Some(Duration::from_secs(45)))?;
        }
        let request = Request {
            token: d.token,
            method: method.into(),
            params,
        };
        write_frame(&mut stream, &request).context("request status may be unknown")?;
        let result: Value = read_frame(&mut stream)
            .context("reply missing; check operation status before retrying")?;
        if result.get("ok").and_then(Value::as_bool) == Some(true) {
            return result
                .get("data")
                .cloned()
                .context("malformed success reply");
        }
        let error = result.get("error").context("malformed error reply")?;
        let code = error
            .get("code")
            .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
            .unwrap_or_else(|| "REQUEST_FAILED".into());
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("request failed");
        if let Some(d) = error.get("diagnostic_id").and_then(Value::as_str) {
            bail!("{code}: {message} (diagnostic {d})");
        }
        bail!("{code}: {message}");
    }
}

pub struct Server {
    path: PathBuf,
    event_path: Option<PathBuf>,
    generation: String,
    token: String,
    stopping: Arc<AtomicBool>,
    address: std::net::SocketAddr,
    acceptor: Option<thread::JoinHandle<()>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        // Wake the blocking accept; no idle polling loop and no application request.
        let _ = TcpStream::connect_timeout(&self.address, TIMEOUT);
        if let Some(handle) = self.acceptor.take() {
            let _ = handle.join();
        }
        if read_descriptor(&self.path)
            .is_ok_and(|d| d.token == self.token && d.generation == self.generation)
        {
            // Lease ownership must remain held by the caller through Server drop.
            if let Err(err) = fs::remove_file(&self.path) {
                eprintln!("IPC descriptor removal failed: {err}");
            }
            if let Some(path) = &self.event_path
                && let Err(err) = fs::remove_file(path)
            {
                eprintln!("Event endpoint descriptor removal failed: {err}");
            }
        }
    }
}

struct InFlight(Arc<AtomicUsize>);
impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) fn start(
    db: &Path,
    generation: &str,
    handler: Handler,
    external: Option<TriggerIngress>,
) -> Result<Server> {
    let parent = db.parent().context("absolute DB path required")?;
    prepare_private_dir(parent)?;
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    let mut secret = [0_u8; 32];
    getrandom::fill(&mut secret).map_err(|err| anyhow!("OS random unavailable: {err}"))?;
    let token = hex(&secret);
    ensure!(
        external
            .as_ref()
            .is_none_or(|e| e.sources.values().all(|s| s.token != token)),
        "owner and trigger source credentials must be distinct"
    );
    let descriptor = Descriptor {
        version: 2,
        host: Ipv4Addr::LOCALHOST,
        port: listener.local_addr()?.port(),
        token: token.clone(),
        generation: generation.into(),
    };
    let path = descriptor_path(db);
    let publish_descriptor = |path: &Path, value: &Value| -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.as_file()
                .set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        serde_json::to_writer(file.as_file_mut(), value)?;
        file.as_file_mut().sync_all()?;
        file.persist(path).map_err(|err| err.error)?;
        Ok(())
    };
    let event_path = event_descriptor_path(db);
    let event_path = if external.as_ref().is_some_and(|e| !e.sources.is_empty()) {
        // Address only, never disclose the owner descriptor or any source credential.
        publish_descriptor(
            &event_path,
            &json!({"version":1,"host":descriptor.host,"port":descriptor.port,"generation":generation}),
        )?;
        Some(event_path)
    } else {
        match fs::remove_file(&event_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        None
    };
    publish_descriptor(&path, &serde_json::to_value(&descriptor)?)?;
    let external = external.map(Arc::new);
    let stopping = Arc::new(AtomicBool::new(false));
    let stop = stopping.clone();
    let in_flight = Arc::new(AtomicUsize::new(0));
    let expected = token.clone();
    let acceptor = thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            let (mut stream, _) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    eprintln!("IPC accept failed: {error}");
                    break;
                }
            };
            if stop.load(Ordering::Acquire) {
                break;
            }
            if in_flight.fetch_add(1, Ordering::AcqRel) >= LIMIT {
                in_flight.fetch_sub(1, Ordering::AcqRel);
                // Drop overloaded socket; client retains operation ID and may reconcile local receipt.
                continue;
            }
            let count = InFlight(in_flight.clone());
            let token = expected.clone();
            let handler = handler.clone();
            let external = external.clone();
            thread::spawn(move || {
                let _count = count;
                if set_timeouts(&stream).is_err() {
                    return;
                }
                let request: Request = match read_frame(&mut stream) {
                    Ok(request) => request,
                    Err(_) => return,
                };
                let authenticated = bool::from(token.as_bytes().ct_eq(request.token.as_bytes()));
                let unauthorized = || json!({"ok":false,"error":{"code":"UNAUTHORIZED","message":"Credential not authorized for this method"}});
                let result = if request.method == "event.push" {
                    // The dedicated credential authenticates SOURCE, not payload
                    // identity or a target Task. No owner-token fallback.
                    if let Some(ingress) = &external
                        && let Some((source, grant)) = ingress.sources.iter().find(|(_, s)| {
                            bool::from(s.token.as_bytes().ct_eq(request.token.as_bytes()))
                        })
                    {
                        envelope((ingress.handler)(
                            source,
                            grant.allow_candidates,
                            request.params,
                        ))
                    } else {
                        unauthorized()
                    }
                } else if authenticated {
                    envelope(handler(&request.method, request.params))
                } else {
                    unauthorized()
                };
                // Losing the transport is not a rollback of a committed operation.
                let _ = write_frame(&mut stream, &result);
            });
        }
        while in_flight.load(Ordering::Acquire) != 0 {
            thread::sleep(Duration::from_millis(8));
        }
    });
    Ok(Server {
        path,
        event_path,
        generation: generation.into(),
        token,
        stopping,
        address,
        acceptor: Some(acceptor),
    })
}

pub fn run_cli() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let command = args.next().context("use --help")?;
    match command.to_str() {
        Some("--version" | "-V") => {
            println!(
                "minicore-ext-superagent {} (Host 0.28, process v4, Superagent SPEC 2.1)",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
        Some("--help" | "-h") => {
            println!(
                "minicore-ext-superagent\n  serve --db ABS\n  chat --db ABS\n  migrate --from ABS --to ABS\n  --version\nRequires MiniCore Host/TUI 0.28.0 embedded mode."
            );
            Ok(())
        }
        Some("serve" | "chat") => {
            ensure!(
                args.next().as_deref() == Some(std::ffi::OsStr::new("--db")),
                "expected --db ABS"
            );
            let db = PathBuf::from(args.next().context("missing DB path")?);
            ensure!(
                db.is_absolute() && args.next().is_none(),
                "expected a single absolute DB path"
            );
            if command == "serve" {
                crate::host::serve(&db)
            } else {
                crate::ui::run(&db)
            }
        }
        Some("migrate") => {
            ensure!(
                args.next().as_deref() == Some(std::ffi::OsStr::new("--from")),
                "expected --from ABS"
            );
            let from = PathBuf::from(args.next().context("missing source")?);
            ensure!(
                args.next().as_deref() == Some(std::ffi::OsStr::new("--to")),
                "expected --to ABS"
            );
            let to = PathBuf::from(args.next().context("missing destination")?);
            ensure!(
                from.is_absolute() && to.is_absolute() && args.next().is_none(),
                "absolute migration paths required"
            );
            crate::migration::migrate(&from, &to)
        }
        _ => bail!("unknown command; see --help"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn frame_limits() {
        let mut data = Vec::new();
        write_frame(&mut data, &json!({"text":"中文"})).unwrap();
        let decoded: Value = read_frame(&mut data.as_slice()).unwrap();
        assert_eq!(decoded["text"], "中文");
        let size = ((MAX_FRAME + 1) as u32).to_be_bytes();
        assert!(read_frame::<Value>(&mut size.as_slice()).is_err());
    }
    #[test]
    fn hybrid_wait_is_independent_of_fast_intake() {
        use std::sync::{Condvar, Mutex, mpsc};
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("private");
        prepare_private_dir(&dir).unwrap();
        let db = dir.join("sa.db");
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let gate = release.clone();
        let (started, seen) = mpsc::channel();
        let _server = start(
            &db,
            "g1",
            Arc::new(move |method, _params| {
                if method == "search" {
                    started.send(()).unwrap();
                    let lock = gate.0.lock().unwrap();
                    let _until = gate.1.wait_while(lock, |done| !*done).unwrap();
                }
                Ok(json!({"method":method}))
            }),
            None,
        )
        .unwrap();
        let client = Client::new(&db);
        let (tx, rx) = mpsc::channel();
        let slower = client.clone();
        let thread = thread::spawn(move || {
            tx.send(slower.call("search", json!({"search_mode":"hybrid","query":"test"})))
                .unwrap();
        });
        seen.recv_timeout(Duration::from_secs(2)).unwrap();
        // A user input should finish even while the slow query remains genuinely blocked.
        assert_eq!(
            client
                .call("chat_send", json!({"text":"another input"}))
                .unwrap()["method"],
            "chat_send"
        );
        // Hold beyond the ordinary IPC timeout and verify hybrid has not timed out.
        let pending = rx.recv_timeout(TIMEOUT + Duration::from_millis(200));
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
        assert!(matches!(pending, Err(mpsc::RecvTimeoutError::Timeout)));
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap()["method"],
            "search"
        );
        thread.join().unwrap();
    }

    #[test]
    fn trigger_sources_only_authenticate_external_event_intake() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("private");
        prepare_private_dir(&dir).unwrap();
        let db = dir.join("sa.db");
        let source_file = dir.join("source.token");
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).unwrap();
        let source_token = hex(&secret);
        let mut file = tempfile::NamedTempFile::new_in(&dir).unwrap();
        file.write_all(source_token.as_bytes()).unwrap();
        file.persist(&source_file).unwrap();
        let cfg = json!({"ci":{"token_file":source_file,"allow_candidates":true}});
        let sources = trigger_sources(Some(&cfg)).unwrap();
        assert!(
            trigger_sources(Some(
                &json!({"ci":{"token_file":source_file},"other":{"token_file":source_file}})
            ))
            .is_err()
        );
        let server = start(
            &db,
            "external-test",
            Arc::new(|method, _| Ok(json!({"owner_method":method}))),
            Some(TriggerIngress {
                sources,
                handler: Arc::new(|source, candidates, p| {
                    Ok(json!({"source_id":source,"allow_candidates":candidates,"payload":p}))
                }),
            }),
        )
        .unwrap();
        let endpoint: Value =
            serde_json::from_slice(&fs::read(event_descriptor_path(&db)).unwrap()).unwrap();
        assert!(endpoint.get("token").is_none());
        assert_eq!(endpoint["host"], "127.0.0.1");
        let owner = read_descriptor(&descriptor_path(&db)).unwrap();
        let request = |method: &str, credential: &str| -> Value {
            let mut stream = TcpStream::connect((owner.host, owner.port)).unwrap();
            write_frame(
                &mut stream,
                &Request {
                    token: credential.into(),
                    method: method.into(),
                    params: json!({"source_id":"spoofed"}),
                },
            )
            .unwrap();
            read_frame(&mut stream).unwrap()
        };
        for method in [
            "status",
            "task_action",
            "trigger_action",
            "chat_send",
            "trigger_sources",
            "search",
        ] {
            assert_eq!(
                request(method, &source_token)["error"]["code"],
                "UNAUTHORIZED"
            );
        }
        assert_eq!(
            request("event.push", &owner.token)["error"]["code"],
            "UNAUTHORIZED"
        );
        assert_eq!(
            request("event.push", "wrong-token")["error"]["code"],
            "UNAUTHORIZED"
        );
        let ack = request("event.push", &source_token);
        assert_eq!(ack["data"]["source_id"], "ci");
        assert_eq!(ack["data"]["allow_candidates"], true);
        assert_eq!(
            request("status", &owner.token)["data"]["owner_method"],
            "status"
        );
        drop(server);
        assert!(!event_descriptor_path(&db).exists());
    }

    #[test]
    fn actual_loopback_and_generation_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("private");
        prepare_private_dir(&dir).unwrap();
        let db = dir.join("sa.db");
        let server = start(
            &db,
            "g1",
            Arc::new(|method, params| Ok(json!({"method":method,"params":params}))),
            None,
        )
        .unwrap();
        let data = Client::new(&db).call("status", json!({})).unwrap();
        assert_eq!(data["method"], "status");
        let d = read_descriptor(&descriptor_path(&db)).unwrap();
        let mut peer = TcpStream::connect((d.host, d.port)).unwrap();
        write_frame(
            &mut peer,
            &Request {
                token: "not the secret".into(),
                method: "status".into(),
                params: json!({}),
            },
        )
        .unwrap();
        let reply: Value = read_frame(&mut peer).unwrap();
        assert_eq!(reply["error"]["code"], "UNAUTHORIZED");
        drop(server);
        assert!(!descriptor_path(&db).exists());
    }
}
