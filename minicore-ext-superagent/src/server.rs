//! Extension protocol v4 service. The dispatcher owns the SQLite writer lease.
mod backend;
mod rpc;
mod scheduler;
mod tools;
use crate::store::{Store, new_host_id};
use rpc::{Rpc, reply};
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap},
    fs::File,
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

static BACKGROUND: AtomicBool = AtomicBool::new(false);
const ALPHABET: &[u8] = b"0123456789abcdefghjkmnpqrstvwxyz";
const ROUTER_HOOK: &str = "superagent-router-policy";
const HELPER_HOOK: &str = "superagent-helper-policy";
const WORKER_HOOK_PREFIX: &str = "superagent-worker-policy-";
pub(super) fn worker_hook_id(agent_id: &str) -> String {
    format!("{WORKER_HOOK_PREFIX}{agent_id}")
}
pub(crate) fn need<'a>(v: &'a Value, k: &str) -> Result<&'a str, String> {
    v[k].as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| format!("{k} required"))
}
fn decls() -> &'static Value {
    static TOOLS: OnceLock<Value> = OnceLock::new();
    TOOLS.get_or_init(|| {
        serde_json::from_str(include_str!("tools.json")).expect("invalid tool schema")
    })
}
fn includes(v: &Value, s: &str) -> bool {
    v.as_array().is_some_and(|a| a.iter().any(|x| x == s))
}
struct Config {
    extension: String,
    router: String,
    session: Option<String>,
    workers: BTreeSet<String>,
    helper: Option<String>,
}
impl Config {
    fn parse(p: &Value) -> Result<Self, String> {
        let g = &p["grants"];
        if p["ext_protocol_version"] != 4
            || !includes(g, "tools")
            || !includes(g, "automation")
            || !includes(&p["host_capabilities"], "automation")
        {
            return Err("requires protocol v4 tools + automation".into());
        }
        if !includes(g, "hooks.before_toolcall") {
            return Err("Router and Worker policies require hooks.before_toolcall grant".into());
        }
        let s = &p["settings"];
        let router = need(s, "router_agent")?.to_owned();
        let mut workers = BTreeSet::new();
        for w in s["worker_agents"]
            .as_array()
            .ok_or("worker_agents required")?
        {
            let id = w
                .as_str()
                .filter(|v| !v.trim().is_empty())
                .ok_or("invalid worker agent")?;
            if id == router || !workers.insert(id.to_string()) {
                return Err("worker_agents must list distinct IDs excluding router_agent".into());
            }
        }
        if workers.is_empty() {
            return Err("worker_agents required".into());
        }
        let session = s
            .get("router_session")
            .map(|_| need(s, "router_session").map(str::to_owned))
            .transpose()?;
        let helper = if s
            .get("chat_enabled")
            .map_or(Some(false), Value::as_bool)
            .ok_or("chat_enabled must be boolean")?
        {
            let h = need(s, "helper_agent")?;
            if h.len() != 20
                || !h.bytes().all(|b| ALPHABET.contains(&b))
                || h == router
                || workers.contains(h)
            {
                return Err("public chat requires distinct Helper AgentId".into());
            }
            Some(h.to_owned())
        } else {
            None
        };
        Ok(Self {
            extension: need(p, "extension_id")?.into(),
            router,
            session,
            workers,
            helper,
        })
    }
    fn declarations(&self) -> Value {
        let mut hooks = vec![json!({
            "hook_id": ROUTER_HOOK,
            "point": "toolcall.before",
            "scope": {"agent": self.router}
        })];
        for w in &self.workers {
            hooks.push(json!({
                "hook_id": worker_hook_id(w),
                "point": "toolcall.before",
                "scope": {"agent": w}
            }));
        }
        if let Some(h) = &self.helper {
            hooks.push(json!({
                "hook_id": HELPER_HOOK,
                "point": "toolcall.before",
                "scope": {"agent": h}
            }));
        }
        json!({"ext_protocol_version":4,"tools":decls(),"hooks":hooks,"commands":[],"automation":{}})
    }
}

pub(crate) struct App {
    pub(crate) path: PathBuf,
    pub(crate) rpc: Arc<Rpc>,
    pub(crate) host_id: String,
    pub(crate) host_incarnation: String,
    pub(crate) router: String,
    pub(crate) router_session: RwLock<Option<String>>,
    pub(crate) workers: BTreeSet<String>,
    pub(crate) helper: Option<String>,
    pub(crate) helper_granted: bool,
    pub(crate) message_events_granted: bool,
    extension: String,
    ready: AtomicBool,
    store: OnceLock<Store>,
    mutation: Mutex<()>,
    scheduler: OnceLock<thread::Thread>,
    lease: OnceLock<File>,
    pub(crate) observations: Mutex<Value>,
}
impl App {
    fn new(path: &Path, rpc: Arc<Rpc>, c: &Config, host: Value) -> Result<Self, String> {
        let host_id = need(&host, "host_id")?.to_owned();
        let host_incarnation = host["host_incarnation"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&host_id)
            .to_owned();
        let a = &host["automation"];
        if a["id"] != c.extension
            || !includes(&a["agents"], &c.router)
            || !c.workers.iter().all(|w| includes(&a["agents"], w))
        {
            return Err("Automation grant missing configured Agents or identity mismatch".into());
        }
        let helper_granted = c.helper.as_ref().is_some_and(|h| includes(&a["agents"], h));
        if c.helper.is_some() && !helper_granted {
            return Err(
                "public chat requires helper_agent in automation.agents grant (Host 0.28.0 endpoint filtering)"
                    .into(),
            );
        }
        let message_events_granted = a["permissions"]["allow_message_events"]
            .as_bool()
            .unwrap_or(false);
        Ok(Self {
            path: path.to_owned(),
            rpc,
            host_id,
            host_incarnation,
            router: c.router.clone(),
            router_session: RwLock::new(c.session.clone()),
            workers: c.workers.clone(),
            helper: c.helper.clone(),
            helper_granted,
            message_events_granted,
            extension: c.extension.clone(),
            ready: AtomicBool::new(false),
            store: OnceLock::new(),
            mutation: Mutex::new(()),
            scheduler: OnceLock::new(),
            lease: OnceLock::new(),
            observations: Mutex::new(json!({
                "subscription": null,
                "sessions": {},
                "turn_results": {},
                "resync_needed": false,
                "subscription_error": null
            })),
        })
    }
    pub(crate) fn wake(&self) {
        if let Some(t) = self.scheduler.get() {
            t.unpark()
        }
    }
    pub(crate) fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && !self.rpc.stopped()
    }
    pub(crate) fn db(&self) -> &Store {
        self.store.get().expect("store initialized")
    }
    pub(crate) fn router_session(&self) -> Option<String> {
        self.router_session.read().unwrap().clone()
    }
    pub(crate) fn set_router_session(&self, sid: String) {
        *self.router_session.write().unwrap() = Some(sid);
    }
}

pub fn serve(path: &Path) -> Result<(), String> {
    let rpc = Arc::new(Rpc::default());
    let mut config: Option<Config> = None;
    let mut app: Option<Arc<App>> = None;
    let mut scheduler = None;
    let running = Arc::new(Mutex::new(HashMap::<String, Arc<AtomicBool>>::new()));
    let mut jobs: Vec<thread::JoinHandle<()>> = vec![];
    let mut input = io::stdin().lock();
    let result = (|| -> Result<(), String> {
        while let Some(frame) = rpc::read(&mut input)? {
            let Some(method) = frame["method"].as_str() else {
                rpc.resolve(frame);
                continue;
            };
            let p = &frame["params"];
            let id = &frame["id"];
            match method {
                "ext.initialize" => {
                    let r = if config.is_some() {
                        Err("already initialized".into())
                    } else {
                        Config::parse(p).map(|c| {
                            let r = c.declarations();
                            config = Some(c);
                            r
                        })
                    };
                    reply(id, r, -32602)?;
                }
                "ext.host_ready" => {
                    if app.is_some() {
                        return Err("unexpected ext.host_ready".into());
                    }
                    let a = Arc::new(App::new(
                        path,
                        rpc.clone(),
                        config.as_ref().ok_or("missing initialization")?,
                        p.clone(),
                    )?);
                    app = Some(a.clone());
                    scheduler = Some(thread::spawn(move || {
                        if let Err(e) = a.clone().dispatch() {
                            eprintln!("superagent scheduler stopped: {e}")
                        }
                        a.ready.store(false, Ordering::Release);
                    }));
                    if !id.is_null() {
                        reply(id, Ok(json!({})), 0)?
                    }
                }
                "hook.before_toolcall" => {
                    let decision = match app
                        .as_ref()
                        .ok_or_else(|| "not ready".to_string())
                        .and_then(|a| a.gate(p))
                    {
                        Ok(()) => json!({"decision":"allow"}),
                        Err(e) => {
                            json!({"decision":"deny","reason":format!("Superagent policy: {e}")})
                        }
                    };
                    reply(id, Ok(decision), 0)?;
                }
                "tools.call" => {
                    jobs.retain(|h| !h.is_finished());
                    let running = running.clone();
                    let key = id.to_string();
                    let cancel = Arc::new(AtomicBool::new(false));
                    {
                        let mut active = running.lock().unwrap();
                        if active.len() >= 16 || active.contains_key(&key) {
                            reply(
                                id,
                                Ok(json!({"status":"failed","output":"extension busy"})),
                                0,
                            )?;
                            continue;
                        }
                        active.insert(key.clone(), cancel.clone());
                    }
                    let app = app.clone();
                    jobs.push(thread::spawn(move||{
                        let result=app.as_ref().filter(|a|a.ready()).ok_or_else(||"extension not ready or waiting for previous process".to_string()).and_then(|a|a.invoke(&frame["params"],&cancel));
                        let response=match result{Ok(v)=>json!({"status":"completed","output":v.to_string()}),Err(e)=>json!({"status":"failed","output":e.chars().take(1000).collect::<String>()})};
                        running.lock().unwrap().remove(&key);
                        if reply(&frame["id"],Ok(response),0).is_err(){eprintln!("failed to write tool reply")}
                    }));
                }
                "$/cancelRequest" => {
                    if let Some(c) = running.lock().unwrap().get(&p["id"].to_string()) {
                        c.store(true, Ordering::Release)
                    }
                }
                "events.push" | "events.resync_required" => {
                    if let Some(a) = &app
                        && a.ready()
                    {
                        a.observe(method, p)?
                    }
                }
                "ext.shutdown" => {
                    if !id.is_null() {
                        reply(id, Ok(json!({})), 0)?
                    }
                    break;
                }
                _ if !id.is_null() => reply(id, Err("method not found".into()), -32601)?,
                _ => {}
            }
        }
        Ok(())
    })();
    rpc.stop();
    for c in running.lock().unwrap().values() {
        c.store(true, Ordering::Release)
    }
    if let Some(a) = app {
        a.wake()
    }
    for h in jobs.into_iter().chain(scheduler) {
        h.join().map_err(|_| "server thread panicked")?
    }
    result
}
