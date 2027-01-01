//! Embedded Host v4 backend. One lease owner serves the local PTY. The reader never calls Automation.
mod command;
mod config;
mod direct_schedule;
mod executors;
mod formal_command;
mod ledger;
mod maintenance;
mod recovery;
mod rpc;
mod runtime;
mod scheduler;
mod semantic;
mod team;
use crate::{
    common::{CallContext, Role},
    knowledge::Knowledge,
    store::Store,
};
use anyhow::{Result, anyhow, bail, ensure};
use config::{Config, field, safe_tools};
use rpc::Rpc;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::File,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

fn host_id() -> Result<String> {
    const SYMBOLS: &[u8] = b"0123456789abcdefghjkmnpqrstvwxyz";
    let mut x = [0u8; 20];
    getrandom::fill(&mut x).map_err(|e| anyhow!("OS randomness unavailable: {e}"))?;
    Ok(x.iter()
        .map(|b| SYMBOLS[(b & 31) as usize] as char)
        .collect())
}
struct Running {
    cfg: Config,
    host: String,
    inc: String,
    rpc: Arc<Rpc>,
    store: Mutex<Store>,
    knowledge: Knowledge,
    db_path: PathBuf,
    encoder: Option<crate::knowledge::semantic::Encoder>,
    semantic_status: Mutex<Value>,
    verified: AtomicBool,
    status: Mutex<Value>,
    executor_states: Mutex<HashMap<String, executors::ObservedSession>>,
    commands_inflight: Mutex<HashMap<String, Arc<AtomicBool>>>,
    direct_dispatching: AtomicBool,
    resync: AtomicBool,
    notify: mpsc::SyncSender<(String, Value)>,
    _lease: File,
}
impl Running {
    fn with_store<T>(&self, f: impl FnOnce(&mut Store) -> Result<T>) -> Result<T> {
        let mut store = self
            .store
            .lock()
            .map_err(|_| anyhow!("database unavailable"))?;
        f(&mut store)
    }
    fn schedule(&self) {
        let _ = self.notify.try_send(("tick".into(), Value::Null));
    }
}
fn regular_private_file(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(m) => {
            ensure!(
                m.file_type().is_file(),
                "unexpected non-regular file in Superagent private DB path"
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                ensure!(m.nlink() == 1, "refusing a multiply linked ledger or lease");
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}
fn canonical_db(db: &Path) -> Result<PathBuf> {
    let parent = db
        .parent()
        .ok_or_else(|| anyhow!("absolute private DB path required"))?;
    crate::ipc::prepare_private_dir(parent)?;
    let canonical = parent.canonicalize()?.join(
        db.file_name()
            .ok_or_else(|| anyhow!("missing database filename"))?,
    );
    regular_private_file(&canonical)?;
    Ok(canonical)
}
fn initialize_runtime(
    db: &Path,
    cfg: Config,
    ready: Value,
    rpc: Arc<Rpc>,
    tx: mpsc::SyncSender<(String, Value)>,
) -> Result<Option<Running>> {
    let parent = db
        .parent()
        .ok_or_else(|| anyhow!("absolute private DB path required"))?;
    let mut path = db.as_os_str().to_owned();
    path.push(".writer.lock");
    regular_private_file(Path::new(&path))?;
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    loop {
        if rpc.stopped.load(Ordering::Acquire) {
            return Ok(None);
        }
        match file.try_lock() {
            Ok(()) => break,
            Err(std::fs::TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(100)),
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
    }
    let mut store = Store::open(db)?;
    let host = field(&ready, "host_id")?.to_owned();
    let inc = field(&ready, "host_incarnation")?.to_owned();
    ledger::init(&store.conn, &host, &cfg.router, &cfg.session)?;
    // The exclusive DB lease proves no prior Extension process owns these
    // handles. Its external effects may still have happened: never replay.
    store.conn.execute("UPDATE executions SET dispatch_status='unknown',execution_status='unknown',diagnostic='command process ownership lost; not replayed' WHERE dispatch_origin='command' AND native_operation_id IS NOT NULL AND execution_status IN('unknown','queued','running') AND dispatch_status!='rejected'",[])?;
    // Recover the visible outcome as well as the execution receipt. A lost
    // process is not a failed/successful command Report; notify once using
    // the existing occurrence status path, including after another restart.
    let lost_commands = {
        let mut q = store.conn.prepare("SELECT x.id FROM executions x JOIN events e ON e.id=x.origin_event_id WHERE x.dispatch_origin='command' AND x.dispatch_status='unknown' AND e.kind='external_execute' AND coalesce(json_extract(e.payload,'$.dispatch_outcome'),'')!='command receipt unknown'")?;
        q.query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for xid in lost_commands {
        ledger::project_external_unknown(&mut store, &xid, "command receipt unknown")?;
    }
    store.conn.execute_batch("BEGIN IMMEDIATE;
        UPDATE events SET state='pending',execution_id=NULL WHERE consumer='direct' AND kind IN('schedule_execute','external_execute') AND execution_id IN (SELECT id FROM executions WHERE dispatch_origin IN('root','command') AND dispatch_status='prepared' AND native_operation_id IS NULL AND router_turn_id IS NULL);
        UPDATE executions SET dispatch_status='rejected',diagnostic='previous extension stopped before formal dispatch reservation' WHERE dispatch_origin IN('root','command') AND dispatch_status='prepared' AND native_operation_id IS NULL;
        COMMIT;")?;
    // Source grants are loaded once per backend process. Pending inputs may
    // have survived an owner revocation or candidate-policy change during
    // restart. A removed source cannot revive those queued actions.
    let allowed_sources = Value::Object(
        cfg.trigger_sources
            .iter()
            .map(|(key, grant)| (key.clone(), json!(grant.allow_candidates)))
            .collect(),
    );
    store.conn.execute("UPDATE events SET state='handled',payload=json_set(payload,'$.reason','external source authorization no longer available'),claim_host=NULL,claim_session=NULL,claim_turn=NULL WHERE kind IN('external_candidate','external_notify','external_execute') AND state IN('pending','claimed') AND NOT EXISTS(SELECT 1 FROM json_each(?1) s WHERE s.key=json_extract(events.payload,'$.source_id') AND (events.kind!='external_candidate' OR s.value=1))",[allowed_sources.to_string()])?;

    let notes = cfg.settings["notes_dir"]
        .as_str()
        .map(PathBuf::from)
        .unwrap_or_else(|| parent.join("notes"));
    let knowledge = Knowledge::new(
        &notes,
        cfg.settings["notes_write_mode"]
            .as_str()
            .unwrap_or("suggest"),
    )?;
    let encoder =
        crate::knowledge::semantic::Encoder::from_settings(&cfg.settings["semantic_recall"])?;
    crate::knowledge::semantic::clean_model(&store.conn, encoder.as_ref())?;
    Ok(Some(Running {
        cfg,
        host,
        inc,
        rpc,
        store: Mutex::new(store),
        knowledge,
        db_path: db.to_owned(),
        semantic_status: Mutex::new(json!({"state":if encoder.is_some(){"waiting"}else{"off"}})),
        encoder,
        verified: AtomicBool::new(false),
        resync: AtomicBool::new(false),
        status: Mutex::new(json!({"state":"starting"})),
        executor_states: Mutex::new(HashMap::new()),
        commands_inflight: Mutex::new(HashMap::new()),
        direct_dispatching: AtomicBool::new(false),
        notify: tx,
        _lease: file,
    }))
}
pub fn serve(db: &Path) -> Result<()> {
    ensure!(db.is_absolute(), "serve requires an absolute DB path");
    let rpc = Arc::new(Rpc::default());
    let active = Arc::new(OnceLock::<Arc<Running>>::new());
    let mut cfg = None;
    let mut background = None;
    let mut requests = Vec::<thread::JoinHandle<()>>::new();
    let cancellers = Arc::new(Mutex::new(HashMap::<String, Arc<AtomicBool>>::new()));
    let (events, rx) = mpsc::sync_channel(128);
    let mut events_rx = Some(rx);
    let reader_result = (|| {
        let mut input = std::io::stdin().lock();
        while let Some(frame) = rpc::read(&mut input)? {
            let Some(method) = frame["method"].as_str() else {
                rpc.deliver(frame)?;
                continue;
            };
            let id = &frame["id"];
            let p = &frame["params"];
            match method {
                "ext.initialize" => {
                    let out = (|| {
                        ensure!(cfg.is_none() && background.is_none(), "already initialized");
                        let parsed = Config::parse(p)?;
                        let decl = parsed.declarations();
                        cfg = Some(parsed);
                        Ok(decl)
                    })();
                    rpc::reply(id, out)?;
                }
                "ext.host_ready" => {
                    let Some(config) = cfg.take() else {
                        bail!("unexpected host_ready")
                    };
                    config.check_ready(p)?;
                    let args = (
                        db.to_owned(),
                        config,
                        p.clone(),
                        rpc.clone(),
                        active.clone(),
                        events.clone(),
                        events_rx.take().unwrap(),
                    );
                    background = Some(thread::spawn(move || -> Result<()> {
                        let (db, config, ready, rpc, active, events, rx) = args;
                        let db = canonical_db(&db)?;
                        let Some(r) = initialize_runtime(&db, config, ready, rpc, events)? else {
                            return Ok(());
                        };
                        let r = Arc::new(r);
                        active
                            .set(r.clone())
                            .map_err(|_| anyhow!("duplicate active runtime"))?;
                        let handler = r.clone();
                        let intake = r.clone();
                        let _ipc = crate::ipc::start(
                            &db,
                            &r.cfg.instance,
                            Arc::new(move |method, p| handler.ipc(method, p)),
                            Some(crate::ipc::TriggerIngress {
                                sources: r.cfg.trigger_sources.clone(),
                                handler: Arc::new(move |source, allow_candidates, p| {
                                    ensure!(
                                        !intake.rpc.stopped.load(Ordering::Acquire),
                                        "backend stopping"
                                    );
                                    let receipt = intake.with_store(|s| {
                                        s.ingest_external(source, allow_candidates, &p)
                                    })?;
                                    // Only signal after the single intake transaction commits.
                                    intake.schedule();
                                    Ok(receipt)
                                }),
                            }),
                        )?;
                        let semantic_worker = r.encoder.as_ref().map(|_| {
                            let r = r.clone();
                            thread::spawn(move || r.run_semantic_index())
                        });
                        let result = r.run_scheduler(rx);
                        if let Some(worker) = semantic_worker {
                            let _ = worker.join();
                        }
                        result
                    }));
                    rpc::reply(id, Ok(json!({})))?;
                }
                "events.push" | "events.resync_required" => {
                    ensure!(
                        serde_json::to_vec(&frame)?.len() <= 1 << 20,
                        "oversized Automation notification"
                    );
                    if events.try_send((method.into(), p.clone())).is_err()
                        && let Some(a) = active.get()
                    {
                        a.resync.store(true, Ordering::Release);
                    }
                }
                "$/cancelRequest" => {
                    if let Some(flag) = cancellers.lock().unwrap().get(&p["id"].to_string()) {
                        flag.store(true, Ordering::Release);
                    }
                }
                "tools.call" | "hook.before_toolcall" => {
                    requests.retain(|j| !j.is_finished());
                    let is_hook = method.starts_with("hook.");
                    let skey = id.to_string();
                    let flag = Arc::new(AtomicBool::new(false));
                    let mut calls = cancellers.lock().unwrap();
                    if requests.len() >= 16 || calls.contains_key(&skey) {
                        rpc::reply(id, Ok(denied(is_hook, "extension busy")))?;
                        continue;
                    }
                    calls.insert(skey.clone(), flag.clone());
                    drop(calls);
                    let ongoing = cancellers.clone();
                    let app = active.get().cloned();
                    let id = id.clone();
                    let p = p.clone();
                    requests.push(thread::spawn(move||{let result=(||{
                        let r=app.ok_or_else(||anyhow!("extension waiting for Host writer lease"))?;
                        // A subscription resync invalidates projection freshness, not
                        // independently verifiable native authority. Verify this call
                        // against actual Host root binding and unchanged per-caller
                        // gates; do not mark the observation cache globally ready.
                        if !r.verified.load(Ordering::Acquire) {
                            r.verify_router_binding()?;
                        }
                        if is_hook{r.gate(&p)?;Ok(json!({"decision":"allow"}))}
                        else{let v=r.invoke(&p,&id,&flag)?;r.schedule();Ok(json!({"status":"completed","output":crate::common::envelope(Ok(v)).to_string()}))}
                    })().unwrap_or_else(|e:anyhow::Error|decline(is_hook,e));
                    ongoing.lock().unwrap().remove(&skey);let _=rpc::reply(&id,Ok(result));
                    }));
                }
                "ext.shutdown" => {
                    rpc::reply(id, Ok(json!({})))?;
                    break;
                }
                _ => rpc::reply(id, Err(anyhow!("unsupported Host method")))?,
            }
        }
        Ok(())
    })();
    rpc.stop();
    if let Some(r) = active.get() {
        r.verified.store(false, Ordering::Release);
        r.schedule()
    }
    for flag in cancellers.lock().unwrap().values() {
        flag.store(true, Ordering::Release);
    }
    for j in requests {
        let _ = j.join();
    }
    if let Some(j) = background {
        j.join()
            .map_err(|_| anyhow!("host dispatcher panicked"))??;
    }
    reader_result
}
fn denied(hook: bool, message: &str) -> Value {
    decline(hook, anyhow!(message.to_owned()))
}
fn decline(hook: bool, e: anyhow::Error) -> Value {
    if hook {
        json!({"decision":"deny","reason":e.to_string()})
    } else {
        json!({"status":"failed","output":crate::common::envelope(Err(e)).to_string()})
    }
}
#[cfg(test)]
mod tests;
