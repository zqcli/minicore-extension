//! Durable SuperAgent ledger. All mutation checks and their receipts share one immediate transaction.
use base64::{Engine, engine::general_purpose::URL_SAFE};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Params, TransactionBehavior, params,
    params_from_iter,
    types::{Value as Sql, ValueRef},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tasks (
 id TEXT PRIMARY KEY,title TEXT NOT NULL,goal TEXT NOT NULL,acceptance TEXT NOT NULL,
 scope TEXT NOT NULL,source TEXT,status TEXT NOT NULL,blocked_reason TEXT,
 created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS tasks_created ON tasks(created_at);
CREATE INDEX IF NOT EXISTS tasks_scope_created ON tasks(scope,created_at);
CREATE INDEX IF NOT EXISTS tasks_status ON tasks(status,updated_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS tasks_scope ON tasks(scope,updated_at DESC,id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS tasks_call ON tasks(json_extract(source,'$.session_id'),json_extract(source,'$.turn_id'),json_extract(source,'$.call_id'));
CREATE TABLE IF NOT EXISTS assignments (
 id TEXT PRIMARY KEY,task_id TEXT NOT NULL REFERENCES tasks(id),
 worker_profile TEXT NOT NULL,session_id TEXT UNIQUE,status TEXT NOT NULL,
 prompt TEXT NOT NULL,source TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS one_active ON assignments(task_id)
 WHERE status IN ('pending','bound','dispatched','waiting','unknown');
CREATE INDEX IF NOT EXISTS assignments_task ON assignments(task_id,created_at);
CREATE UNIQUE INDEX IF NOT EXISTS assignments_call ON assignments(json_extract(source,'$.session_id'),json_extract(source,'$.turn_id'),json_extract(source,'$.call_id'));
CREATE TABLE IF NOT EXISTS reports (
 id TEXT PRIMARY KEY,assignment_id TEXT NOT NULL REFERENCES assignments(id),
 session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,
 kind TEXT NOT NULL,summary TEXT NOT NULL,evidence TEXT,next_step TEXT,
 created_at INTEGER NOT NULL,UNIQUE(session_id,turn_id,call_id));
CREATE INDEX IF NOT EXISTS reports_assignment ON reports(assignment_id,created_at,id);
CREATE TABLE IF NOT EXISTS memory (
 scope TEXT NOT NULL,key TEXT NOT NULL,value TEXT NOT NULL,source TEXT,
 revision INTEGER NOT NULL,active INTEGER NOT NULL,updated_at INTEGER NOT NULL,
 PRIMARY KEY(scope,key));
CREATE INDEX IF NOT EXISTS memory_scope_updated ON memory(scope,updated_at) WHERE active=1;
CREATE TABLE IF NOT EXISTS effects (
 id TEXT PRIMARY KEY,kind TEXT NOT NULL,assignment_id TEXT NOT NULL REFERENCES assignments(id),
 payload TEXT NOT NULL,state TEXT NOT NULL,owner TEXT,result TEXT,
 created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS effects_pending ON effects(state,created_at,id);
CREATE INDEX IF NOT EXISTS effects_assignment ON effects(assignment_id);
CREATE INDEX IF NOT EXISTS effects_report ON effects(json_extract(payload,'$.report_id')) WHERE kind='notify';
CREATE UNIQUE INDEX IF NOT EXISTS effects_send_call ON effects(json_extract(payload,'$.source.session_id'),json_extract(payload,'$.source.turn_id'),json_extract(payload,'$.source.call_id')) WHERE kind='send';
CREATE TABLE IF NOT EXISTS task_revisions (
 task_id TEXT PRIMARY KEY REFERENCES tasks(id),revision INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS report_revisions (
 report_id TEXT PRIMARY KEY REFERENCES reports(id),revision INTEGER,source_message_id TEXT);
CREATE INDEX IF NOT EXISTS effects_host_request ON effects(json_extract(payload,'$.host_request_id')) WHERE kind='send';
CREATE TABLE IF NOT EXISTS chat_mutations (
 session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,
 source_message_id TEXT NOT NULL,op TEXT NOT NULL,args TEXT NOT NULL,
 PRIMARY KEY(session_id,turn_id,call_id));
CREATE TABLE IF NOT EXISTS chat_helpers (
 session_id TEXT PRIMARY KEY,agent_id TEXT NOT NULL,message_id TEXT NOT NULL UNIQUE,
 source_message_id TEXT NOT NULL,member TEXT NOT NULL,state TEXT NOT NULL,
 result_message_id TEXT UNIQUE,created_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS chat_helpers_active ON chat_helpers(created_at) WHERE state IN ('dispatched','unknown');
CREATE TABLE IF NOT EXISTS task_chat_sources (
 task_id TEXT NOT NULL REFERENCES tasks(id),message_id TEXT NOT NULL,
 PRIMARY KEY(task_id,message_id));


CREATE TABLE IF NOT EXISTS chat_messages (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 id TEXT NOT NULL UNIQUE,
 direction TEXT NOT NULL CHECK(direction IN ('user','reply','report')),
 text TEXT NOT NULL,
 reply_to TEXT REFERENCES chat_messages(id),
 task_id TEXT, report_id TEXT, kind TEXT NOT NULL,
 created_at INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','claimed','handled','unknown')),
 claim_session TEXT, claim_turn TEXT, call_id TEXT,
 thread_id TEXT
);
CREATE INDEX IF NOT EXISTS chat_pending ON chat_messages(state,seq) WHERE direction!='reply';
CREATE INDEX IF NOT EXISTS chat_claim ON chat_messages(claim_session,claim_turn,state,seq);
CREATE INDEX IF NOT EXISTS chat_reply_parent ON chat_messages(reply_to,claim_session,claim_turn) WHERE direction='reply';
CREATE INDEX IF NOT EXISTS chat_reply_report ON chat_messages(report_id) WHERE direction='reply' AND report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS chat_reply_call ON chat_messages(claim_session,claim_turn,call_id)
 WHERE direction='reply';
CREATE TABLE IF NOT EXISTS agent_direct_messages (
 id TEXT PRIMARY KEY,target_kind TEXT NOT NULL,target_id TEXT NOT NULL,session_id TEXT,
 text TEXT NOT NULL,state TEXT NOT NULL,host_request_id TEXT,error TEXT,
 created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS direct_target ON agent_direct_messages(target_kind,target_id,created_at DESC);
CREATE INDEX IF NOT EXISTS direct_session ON agent_direct_messages(session_id,created_at DESC);
CREATE INDEX IF NOT EXISTS task_sources_message ON task_chat_sources(message_id);
CREATE INDEX IF NOT EXISTS report_sources ON report_revisions(source_message_id);
CREATE INDEX IF NOT EXISTS helpers_source ON chat_helpers(source_message_id);
CREATE INDEX IF NOT EXISTS chat_input_parent ON chat_messages(reply_to,seq);
CREATE INDEX IF NOT EXISTS chat_report_lookup ON chat_messages(report_id) WHERE report_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_lane ON tasks(scope,status,updated_at DESC,id DESC);
CREATE TABLE IF NOT EXISTS thread_meta (
    thread_id TEXT PRIMARY KEY,
    pinned INTEGER NOT NULL DEFAULT 0,
    promoted_scope TEXT,
    context_summary TEXT,
    archived_at INTEGER,
    expires_at INTEGER,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS triggers (
    id TEXT PRIMARY KEY,
    thread_id TEXT,
    kind TEXT NOT NULL,
    label TEXT NOT NULL,
    spec_json TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 1,
    next_run_at INTEGER,
    last_fired_at INTEGER,
    last_status TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS triggers_thread ON triggers(thread_id) WHERE thread_id IS NOT NULL;
"#;
const ACTIVE: &str = "('pending','bound','dispatched','waiting','unknown')";
const STATES: [&str; 6] = [
    "backlog",
    "todo",
    "in_progress",
    "review",
    "done",
    "cancelled",
];
const REPORTS: [&str; 7] = [
    "progress",
    "ready",
    "blocked",
    "failed",
    "waiting",
    "completed",
    "question",
];
const TASK: &str = "SELECT t.*,coalesce(tr.revision,1) revision FROM tasks t LEFT JOIN task_revisions tr ON tr.task_id=t.id";
const REPORT_JOIN: &str = "JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id LEFT JOIN report_revisions rr ON rr.report_id=r.id LEFT JOIN task_revisions tr ON tr.task_id=t.id";
fn current_sql() -> String {
    format!(
        "coalesce(a.status IN {ACTIVE} AND (rr.report_id IS NULL OR rr.revision=coalesce(tr.revision,1)),0)"
    )
}
fn active(s: &str) -> bool {
    matches!(
        s,
        "pending" | "bound" | "dispatched" | "waiting" | "unknown"
    )
}
fn dispatch(t: &Value) -> bool {
    !matches!(s(t, "status"), "backlog" | "done" | "cancelled")
}
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
pub(crate) type Db<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub(crate) fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}
pub(crate) fn random_hex<const N: usize>() -> Result<String, String> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(err)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}
pub fn new_host_id() -> Result<String, String> {
    let mut bytes = [0u8; 20];
    getrandom::fill(&mut bytes).map_err(err)?;
    Ok(bytes
        .iter()
        .map(|b| b"0123456789abcdefghjkmnpqrstvwxyz"[(b & 31) as usize] as char)
        .collect())
}
fn uuid(id: &str) -> Db<String> {
    let x = id.replace('-', "");
    if id.len() > 36 || x.len() != 32 || !x.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid message_id: UUID required".into());
    }
    Ok(x.to_ascii_lowercase())
}
fn text(x: &str, name: &str, n: usize) -> Db<()> {
    if x.trim().is_empty() || x.len() > n {
        return Err(format!("invalid {name}").into());
    }
    Ok(())
}
fn bounded(n: usize, max: usize) -> Db<i64> {
    if !(1..=max).contains(&n) {
        return Err(format!("limit must be 1..{max}").into());
    }
    Ok(n as i64)
}
fn encode(x: &Value) -> Db<Option<String>> {
    if x.is_null() {
        return Ok(None);
    }
    let v = x.to_string();
    if v.len() > 32768 {
        return Err("JSON payload too large".into());
    }
    Ok(Some(v))
}
fn acceptance(x: &Value) -> Db<String> {
    Ok(encode(x)?.unwrap_or_else(|| "[]".into()))
}
fn s<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or_default()
}
pub(crate) fn rows(c: &Connection, sql: &str, p: impl Params) -> Db<Vec<Value>> {
    let mut st = c.prepare(sql)?;
    let mut cur = st.query(p)?;
    let mut out = Vec::new();
    while let Some(row) = cur.next()? {
        let mut v = json!({});
        for (i, key) in row.as_ref().column_names().iter().enumerate() {
            v[*key] = match row.get_ref(i)? {
                ValueRef::Text(b)
                    if matches!(
                        *key,
                        "source" | "acceptance" | "payload" | "result" | "evidence"
                    ) =>
                {
                    serde_json::from_slice(b)?
                }
                ValueRef::Text(b) => json!(std::str::from_utf8(b)?),
                ValueRef::Integer(i)
                    if matches!(*key, "current" | "has_reply" | "pinned" | "enabled") =>
                {
                    json!(i != 0)
                }
                ValueRef::Integer(i) => json!(i),
                ValueRef::Real(f) => json!(f),
                ValueRef::Null => Value::Null,
                ValueRef::Blob(_) => return Err("unexpected blob in ledger".into()),
            };
        }
        out.push(v);
    }
    Ok(out)
}
pub(crate) fn one(c: &Connection, sql: &str, p: impl Params) -> Db<Value> {
    Ok(rows(c, sql, p)?.into_iter().next().unwrap_or_default())
}
fn required(v: Value, what: &str) -> Db<Value> {
    if v.is_null() {
        return Err(format!("{what} not found").into());
    }
    Ok(v)
}
fn by_id(c: &Connection, table: &str, id: &str) -> Db<Value> {
    required(
        one(c, &format!("SELECT * FROM {table} WHERE id=?"), [id])?,
        table,
    )
}
fn task(c: &Connection, id: &str) -> Db<Value> {
    required(one(c, &format!("{TASK} WHERE t.id=?"), [id])?, "tasks")
}
fn dupe(mut row: Value) -> Value {
    row["duplicate"] = json!(true);
    row
}
fn identity(ctx: &Value) -> Db<[&str; 3]> {
    let x = [s(ctx, "session_id"), s(ctx, "turn_id"), s(ctx, "call_id")];
    for key in x {
        text(key, "call identity", 512)?;
    }
    Ok(x)
}
fn turn(ctx: &Value) -> Db<[&str; 2]> {
    let x = [s(ctx, "session_id"), s(ctx, "turn_id")];
    for key in x {
        text(key, "turn identity", 512)?;
    }
    Ok(x)
}
fn mutation(c: &Connection, op: &str, source: &Value, args: Value) -> Db<bool> {
    let Some(mid) = source["chat_message_id"].as_str() else {
        return Ok(true);
    };
    let [sid, tid, cid] = identity(source)?;
    let old = one(
        c,
        "SELECT * FROM chat_mutations WHERE session_id=? AND turn_id=? AND call_id=?",
        [sid, tid, cid],
    )?;
    if !old.is_null() {
        if old["source_message_id"] != mid
            || old["op"] != op
            || serde_json::from_str::<Value>(s(&old, "args"))? != args
        {
            return Err("chat call identity reused with different arguments".into());
        }
        return Ok(false);
    }
    c.execute(
        "INSERT INTO chat_mutations VALUES(?,?,?,?,?,?)",
        params![sid, tid, cid, mid, op, args.to_string()],
    )?;
    Ok(true)
}
fn prior(c: &Connection, table: &str, source: &Value) -> Db<Value> {
    let Ok(keys) = identity(source) else {
        return Ok(Value::Null);
    };
    let (expr, prefix) = if table == "effects" {
        ("payload,'$.source", "kind='send' AND ")
    } else {
        ("source,'$", "")
    };
    one(
        c,
        &format!(
            "SELECT * FROM {table} WHERE {prefix}json_extract({expr}.session_id')=? AND
                json_extract({expr}.turn_id')=? AND json_extract({expr}.call_id')=?"
        ),
        keys,
    )
}
fn link(c: &Connection, id: &str, source: &Value) -> Db<()> {
    if let Some(mid) = source["chat_message_id"].as_str() {
        c.execute(
            "INSERT OR IGNORE INTO task_chat_sources VALUES(?,?)",
            [id, mid],
        )?;
    }
    Ok(())
}
fn has_user_seq(c: &Connection) -> Db<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('chat_messages') WHERE name='user_seq')",
        [],
        |r| r.get(0),
    )?)
}
fn has_thread_id(c: &Connection) -> Db<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('chat_messages') WHERE name='thread_id')",
        [],
        |r| r.get(0),
    )?)
}
fn close_assignments(c: &Connection, id: Option<&str>, t: i64) -> Db<()> {
    for (status, end) in [("done", "ended"), ("cancelled", "cancelled")] {
        c.execute(
            &format!(
                "UPDATE assignments SET status=?,updated_at=? WHERE status IN {ACTIVE} AND (?3 IS NULL OR task_id=?3)
                AND EXISTS(SELECT 1 FROM tasks t WHERE t.id=assignments.task_id AND t.status=?4)"
            ),
            params![end, t, id, status],
        )?;
    }
    Ok(())
}
#[derive(Clone)]
pub struct Store {
    path: PathBuf,
    db: Arc<Mutex<Connection>>,
}
impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        Self::init(path.as_ref()).map_err(err)
    }
    fn init(path: &Path) -> Db<Self> {
        let mut db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        // Keep a live WAL visible while a writer owns the ledger. Without it an
        // immutable reader could cache pages across commits in rollback mode.
        db.query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))?;
        db.execute_batch("PRAGMA foreign_keys=ON;")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(SCHEMA)?;
        if !has_user_seq(&tx)? {
            tx.execute_batch("ALTER TABLE chat_messages ADD COLUMN user_seq INTEGER;")?;
        }
        if !has_thread_id(&tx)? {
            tx.execute_batch("ALTER TABLE chat_messages ADD COLUMN thread_id TEXT;")?;
        }
        tx.execute_batch("CREATE INDEX IF NOT EXISTS users_by_seq ON chat_messages(seq) WHERE direction='user';
                          CREATE UNIQUE INDEX IF NOT EXISTS unique_user_seq ON chat_messages(user_seq);
                          CREATE INDEX IF NOT EXISTS chat_by_thread ON chat_messages(thread_id) WHERE thread_id IS NOT NULL;")?;
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM chat_messages WHERE direction='user' AND user_seq IS NULL)",[],|r|r.get::<_,bool>(0))? {
            tx.execute_batch("WITH numbered AS MATERIALIZED (
                SELECT seq,row_number() OVER(ORDER BY seq) n FROM chat_messages WHERE direction='user'
            ) UPDATE chat_messages SET user_seq=n FROM numbered
              WHERE chat_messages.seq=numbered.seq AND user_seq IS NULL;")?;
        }
        close_assignments(&tx, None, now())?;
        tx.commit()?;
        Ok(Self {
            path: path.to_owned(),
            db: Arc::new(Mutex::new(db)),
        })
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn with_db<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, String>,
    ) -> Result<T, String> {
        let c = self.db.lock().map_err(err)?;
        f(&c)
    }
    fn read<T>(&self, f: impl FnOnce(&Connection) -> Db<T>) -> Result<T, String> {
        self.with_db(|c| f(c).map_err(err))
    }
    fn tx<T>(&self, f: impl FnOnce(&Connection) -> Db<T>) -> Result<T, String> {
        let mut c = self.db.lock().map_err(err)?;
        let t = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        let result = f(&t).map_err(err)?;
        t.commit().map_err(err)?;
        Ok(result)
    }
    pub fn all(&self, sql: &str, p: impl Params) -> Result<Vec<Value>, String> {
        self.read(|c| rows(c, sql, p))
    }
    pub fn get_router(&self) -> Result<Option<String>, String> {
        self.read(|c| {
            Ok(c.query_row(
                "SELECT value FROM settings WHERE key='router_session'",
                [],
                |r| r.get(0),
            )
            .optional()?)
        })
    }
    pub fn bind_router(&self, sid: &str) -> Result<String, String> {
        self.tx(|c| {
            text(sid, "session_id", 512)?;
            c.execute(
                "INSERT OR IGNORE INTO settings VALUES('router_session',?)",
                [sid],
            )?;
            if !c.query_row(
                "SELECT value=? FROM settings WHERE key='router_session'",
                [sid],
                |r| r.get::<_, bool>(0),
            )? {
                return Err("Router already bound; refusing implicit rebind".into());
            }
            Ok(sid.into())
        })
    }
    pub fn task_chat_source(&self, id: &str, mid: &str) -> Result<bool, String> {
        self.read(|c| Ok(task(c, id)?["source"]["chat_message_id"] == mid || c.query_row("SELECT EXISTS(SELECT 1 FROM task_chat_sources WHERE task_id=? AND message_id=?)", [id, mid], |r| r.get(0))?))
    }
    pub fn task_revision(&self, id: &str) -> Result<i64, String> {
        self.read(|c| {
            Ok(c.query_row(
                "SELECT revision FROM task_revisions WHERE task_id=?",
                [id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(1))
        })
    }
    pub fn get_task(&self, id: &str) -> Result<Value, String> {
        self.read(|c| task(c, id))
    }
    pub fn create_task(
        &self,
        title: &str,
        goal: &str,
        acc: &Value,
        scope: &str,
        source: &Value,
        status: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(title, "title", 512)?;
            text(goal, "goal", 16384)?;
            text(scope, "scope", 512)?;
            if !STATES.contains(&status) {
                return Err("invalid task status".into());
            }
            mutation(
                c,
                "task.create",
                source,
                json!([title, goal, acc, scope, status]),
            )?;
            let old = prior(c, "tasks", source)?;
            if !old.is_null() {
                return Ok(dupe(task(c, s(&old, "id"))?));
            }
            let id = random_hex::<16>()?;
            let t = now();
            c.execute(
                "INSERT INTO tasks VALUES(?,?,?,?,?,?,?,NULL,?,?)",
                params![
                    id,
                    title,
                    goal,
                    acceptance(acc)?,
                    scope,
                    encode(source)?,
                    status,
                    t,
                    t
                ],
            )?;
            link(c, &id, source)?;
            task(c, &id)
        })
    }
    pub fn update_task(&self, id: &str, changes: &Value, source: &Value) -> Result<Value, String> {
        self.tx(|c| {
            let fields = changes.as_object().filter(|m| !m.is_empty()).ok_or("invalid task changes")?;
            let mut old = task(c, id)?;
            let mut args = changes.clone();
            for (k, v) in fields {
                match k.as_str() {
                    "acceptance" => args[k] = json!(acceptance(v)?),
                    "status" if STATES.contains(&s(changes, k)) => (),
                    "blocked_reason" if v.is_null() => (),
                    "title" | "goal" | "scope" | "blocked_reason" => text(
                        s(changes, k),
                        k,
                        match k.as_str() {
                            "goal" => 16384,
                            "blocked_reason" => 4096,
                            _ => 512,
                        },
                    )?,
                    _ => return Err("invalid task changes".into()),
                }
            }
            if !mutation(c, "task.update", source, json!([id, args]))? {
                return Ok(dupe(old));
            }
            let before = old.clone();
            for (k, v) in fields {
                old[k] = v.clone();
            }
            if old["acceptance"].is_null() {
                old["acceptance"] = json!([])
            }
            let closed = matches!(s(&old, "status"), "done" | "cancelled");
            if closed {
                old["blocked_reason"] = Value::Null;
            }
            if ["goal", "scope", "acceptance", "status", "blocked_reason"].iter().any(|&k| old[k] != before[k]) {
                c.execute("INSERT INTO task_revisions VALUES(?,2) ON CONFLICT(task_id) DO UPDATE SET revision=revision+1", [id])?;
            }
            let t = now();
            link(c, id, source)?;
            c.execute("UPDATE tasks SET title=?,goal=?,acceptance=?,scope=?,status=?,blocked_reason=?,updated_at=? WHERE id=?", params![s(&old, "title"), s(&old, "goal"), acceptance(&old["acceptance"])?, s(&old, "scope"), s(&old, "status"), old["blocked_reason"].as_str(), t, id])?;
            if closed {
                close_assignments(c, Some(id), t)?;
            }
            task(c, id)
        })
    }
    pub fn list_tasks(
        &self,
        q: Option<&str>,
        status: Option<&str>,
        limit: usize,
        scope: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| {
            if status.is_some_and(|x| !STATES.contains(&x)) {
                return Err("invalid task status".into());
            }
            if let Some(q) = q.filter(|q| !q.is_empty()) {
                text(q, "query", 1024)?
            }
            rows(
                c,
                "SELECT * FROM tasks WHERE (?1 IS NULL OR status=?1) AND (?2 IS NULL OR scope=?2) AND (?3 IS NULL OR
                instr(lower(title),lower(?3)) OR instr(lower(goal),lower(?3)) OR id=?3) ORDER BY updated_at DESC,id
                DESC LIMIT ?4",
                params![status, scope, q, bounded(limit, 100)?],
            )
        })
    }
    pub fn summarize_tasks(&self, scope: Option<&str>) -> Result<Value, String> {
        self.read(|c| {
            let counts = task_counts(c, scope, None)?;
            let mut data = serde_json::to_value(&counts)?;
            data.as_object_mut().unwrap().remove("blocked");
            data.as_object_mut().unwrap().remove("total");
            Ok(json!({"counts":data,"total":counts.total,"blocked":counts.blocked,"committed":counts.total-counts.backlog-counts.cancelled,"done":counts.done}))
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct TaskCounts {
    pub total: i64,
    pub blocked: i64,
    pub review: i64,
    pub in_progress: i64,
    pub todo: i64,
    pub backlog: i64,
    pub done: i64,
    pub cancelled: i64,
}
pub const DEFAULT_ADHOC_RETENTION_DAYS: i64 = 7;
pub fn adhoc_retention_ttl_ms() -> i64 {
    let days = std::env::var("SUPERAGENT_ADHOC_RETENTION_DAYS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(DEFAULT_ADHOC_RETENTION_DAYS);
    if days <= 0 {
        0
    } else {
        days.saturating_mul(86_400_000)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadKind {
    Project,
    Adhoc,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepStage {
    Trigger,
    Route,
    Execute,
    Report,
    Deliver,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadTriggerRow {
    pub id: String,
    pub kind: String,
    pub label: String,
    pub spec_json: String,
    pub enabled: bool,
    pub next_run_at: Option<i64>,
    pub last_fired_at: Option<i64>,
    pub last_status: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowStepRow {
    pub id: String,
    pub stage: StepStage,
    pub status: String,
    pub title: String,
    pub summary: String,
    pub target_kind: String,
    pub target_ref: Option<String>,
    pub secondary_ref: Option<String>,
    pub timestamp_ms: Option<i64>,
    pub duration_ms: Option<u64>,
    pub badge: Option<String>,
    pub detail_text: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowRunRow {
    pub run_seq: usize,
    pub request_id: String,
    pub user_seq: i64,
    pub trigger_kind: String,
    pub trigger_label: String,
    pub status: String,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub steps: Vec<WorkflowStepRow>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSummaryRow {
    pub id: String,
    pub kind: ThreadKind,
    pub title: String,
    pub scope: Option<String>,
    pub status: String,
    pub needs_you: bool,
    pub active: bool,
    pub pinned: bool,
    pub expires_at: Option<i64>,
    pub trigger_kind: String,
    pub trigger_count: i64,
    pub run_count: usize,
    pub report_count: usize,
    pub latest_request_id: String,
    pub first_user_seq: i64,
    pub last_user_seq: i64,
    pub primary_task_id: Option<String>,
    pub primary_worker_id: Option<String>,
    pub primary_worker_session_id: Option<String>,
    pub primary_helper_session_id: Option<String>,
    pub executor_label: String,
    pub updated_at: i64,
    pub request_ids: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ThreadWorkflowDetail {
    pub thread: ThreadSummaryRow,
    pub triggers: Vec<ThreadTriggerRow>,
    pub task_dossier: Option<TaskDossier>,
    pub tasks: Vec<TaskFlowRow>,
    pub helpers: Vec<HelperFlowRow>,
    pub runs: Vec<WorkflowRunRow>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskFlowRow {
    pub id: String,
    pub title: String,
    pub scope: String,
    pub status: String,
    pub blocked_reason: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub revision: i64,
    pub assignment_id: Option<String>,
    pub worker_profile: Option<String>,
    pub session_id: Option<String>,
    pub assignment_status: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskDossier {
    pub task: TaskFlowRow,
    pub goal: String,
    pub acceptance: Value,
    pub source: Value,
    pub assignment: Option<WorkerFlowRow>,
    pub reports: Vec<ReportRow>,
    pub sources: Vec<UserRequestRow>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReportRow {
    pub id: String,
    pub assignment_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub call_id: String,
    pub kind: String,
    pub summary: String,
    pub evidence: Value,
    pub next_step: Option<String>,
    pub created_at: i64,
    pub revision: Option<i64>,
    pub source_message_id: Option<String>,
    pub current: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UserRequestRow {
    pub id: String,
    pub seq: i64,
    pub user_seq: i64,
    pub text: String,
    pub state: String,
    pub created_at: i64,
    #[serde(default)]
    pub task_count: i64,
    #[serde(default)]
    pub helper_count: i64,
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionResult {
    pub origin: ResultOriginKind,
    pub id: String,
    pub seq: i64,
    pub direction: String,
    pub kind: String,
    pub text: String,
    pub state: String,
    pub created_at: i64,
    pub reply_to: Option<String>,
    pub task_id: Option<String>,
    pub report_id: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DirectMessage {
    pub id: String,
    pub target_kind: String,
    pub target_id: String,
    pub session_id: Option<String>,
    pub text: String,
    pub state: String,
    pub host_request_id: Option<String>,
    pub error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerFlowRow {
    pub id: String,
    pub task_id: String,
    pub worker_profile: String,
    pub session_id: Option<String>,
    pub status: String,
    pub prompt: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub task_title: String,
    pub scope: String,
    pub task_status: String,
    pub last_direct: Option<DirectMessage>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HelperFlowRow {
    pub session_id: String,
    pub agent_id: String,
    pub message_id: String,
    pub source_message_id: String,
    pub member: String,
    pub state: String,
    pub result_message_id: Option<String>,
    pub created_at: i64,
    pub source_user_seq: Option<i64>,
    pub source_preview: Option<String>,
    pub result_preview: Option<String>,
    pub last_direct: Option<DirectMessage>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoardProjectSummary {
    pub scope: String,
    pub total: i64,
    pub blocked: i64,
    pub done: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoardColumn {
    pub status: String,
    pub total: i64,
    pub tasks: Vec<TaskFlowRow>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoardSnapshot {
    pub counts: TaskCounts,
    pub columns: Vec<BoardColumn>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatPage {
    pub items: Vec<ChatMessage>,
    pub has_more: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub seq: i64,
    pub user_seq: Option<i64>,
    pub direction: String,
    pub text: String,
    pub reply_to: Option<String>,
    pub task_id: Option<String>,
    pub report_id: Option<String>,
    pub kind: String,
    pub created_at: i64,
    pub state: String,
    pub parent_seq: Option<i64>,
    pub parent_user_seq: Option<i64>,
    pub parent_preview: Option<String>,
    pub parent_direction: Option<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultOriginKind {
    RouterReply,
    WorkerReport,
    HelperResult,
    PendingInternal,
}
fn effect(c: &Connection, kind: &str, aid: &str, mut payload: Value) -> Db<Value> {
    let id = random_hex::<16>()?;
    let t = now();
    payload["host_request_id"] = json!(new_host_id()?);
    c.execute(
        "INSERT INTO effects VALUES(?,?,?,?,'pending',NULL,NULL,?,?)",
        params![id, kind, aid, encode(&payload)?, t, t],
    )?;
    by_id(c, "effects", &id)
}
fn report(c: &Connection, id: &str) -> Db<Value> {
    let mut row = required(
        one(
            c,
            &format!(
                "SELECT r.*,{} AS current,rr.report_id,rr.revision,rr.source_message_id FROM reports r {REPORT_JOIN}
                WHERE r.id=?",
                current_sql()
            ),
            [id],
        )?,
        "reports",
    )?;
    let obj = row.as_object_mut().unwrap();
    if obj.remove("report_id") == Some(Value::Null) {
        obj.remove("revision");
        obj.remove("source_message_id");
    }
    Ok(row)
}
fn start_task(c: &Connection, id: &str) -> Db<()> {
    c.execute(
        "UPDATE tasks SET status='in_progress',updated_at=? WHERE id=? AND status='todo'",
        params![now(), id],
    )?;
    Ok(())
}
impl Store {
    pub fn get_assignment(&self, id: &str) -> Result<Value, String> {
        self.read(|c| by_id(c, "assignments", id))
    }
    pub fn assignment_for_session(&self, sid: &str) -> Result<Value, String> {
        self.read(|c| one(c, "SELECT * FROM assignments WHERE session_id=?", [sid]))
    }
    pub fn list_assignments(&self, id: &str, n: usize) -> Result<Vec<Value>, String> {
        self.read(|c| rows(c, "SELECT * FROM assignments WHERE task_id=? ORDER BY created_at DESC,id DESC LIMIT ?", params![id, bounded(n, 100)?]))
    }
    pub fn create_assignment(
        &self,
        id: &str,
        profile: &str,
        source: &Value,
        prompt: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(profile, "worker_profile", 512)?;
            if prompt.len() > 32768 {
                return Err("invalid prompt".into());
            }
            mutation(c, "assign.create", source, json!([id, profile, prompt]))?;
            let old = prior(c, "assignments", source)?;
            if !old.is_null() {
                if old["task_id"] != id
                    || old["worker_profile"] != profile
                    || old["prompt"] != prompt
                {
                    return Err("assignment call identity reused with different arguments".into());
                }
                return Ok(dupe(old));
            }
            let task = task(c, id)?;
            if !dispatch(&task) {
                return Err("task not authorized to dispatch".into());
            }
            let aid = random_hex::<16>()?;
            let t = now();
            c.execute(
                "INSERT INTO assignments VALUES(?,?,?,NULL,'pending',?,?,?,?)",
                params![aid, id, profile, prompt, encode(source)?, t, t],
            )?;
            link(c, id, source)?;
            effect(
                c,
                "create",
                &aid,
                json!({"worker_profile":profile,"task_id":id,"revision":task["revision"]}),
            )?;
            by_id(c, "assignments", &aid)
        })
    }
    pub fn bind_assignment(
        &self,
        aid: &str,
        sid: &str,
        eid: Option<&str>,
        owner: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(sid, "session_id", 512)?;
            let a = by_id(c, "assignments", aid)?;
            let id = s(&a, "task_id");
            let current = task(c, id)?["revision"]
                .as_i64()
                .ok_or("invalid revision")?;
            let rev = if let Some(eid) = eid {
                let e = by_id(c, "effects", eid)?;
                if e["kind"] != "create"
                    || e["assignment_id"] != aid
                    || e["state"] != "dispatching"
                    || e["owner"].as_str() != owner
                {
                    return Err("create effect ownership mismatch".into());
                }
                c.execute(
                    "UPDATE effects SET state='done',result=?,updated_at=? WHERE id=?",
                    params![json!({"session_id":sid}).to_string(), now(), eid],
                )?;
                if !active(s(&a, "status")) && a["session_id"].is_null() {
                    return Ok(a);
                }
                e["payload"]["revision"].as_i64().unwrap_or(1)
            } else {
                current
            };
            if a["status"] != "pending" || !a["session_id"].is_null() {
                return Err("assignment already bound or inactive".into());
            }
            c.execute(
                "UPDATE assignments SET session_id=?,status='bound',updated_at=? WHERE id=?",
                params![sid, now(), aid],
            )?;
            effect(
                c,
                "send",
                aid,
                json!({"session_id":sid,"prompt":a["prompt"],"source":a["source"],"revision":rev}),
            )?;
            if rev == current {
                start_task(c, id)?;
            }
            by_id(c, "assignments", aid)
        })
    }
    pub fn queue_send(&self, aid: &str, prompt: &str, source: &Value) -> Result<Value, String> {
        self.tx(|c| {
            text(prompt, "prompt", 32768)?;
            mutation(c, "assign.send", source, json!([aid, prompt]))?;
            let old = prior(c, "effects", source)?;
            if !old.is_null() {
                if old["assignment_id"] != aid || old["payload"]["prompt"] != prompt {
                    return Err("send call identity reused with different arguments".into());
                }
                return Ok(dupe(old));
            }
            let a = by_id(c, "assignments", aid)?;
            if !matches!(s(&a, "status"), "bound" | "dispatched" | "waiting") || a["session_id"].is_null() {
                return Err("assignment not available".into());
            }
            let id = s(&a, "task_id");
            let task = task(c, id)?;
            if !dispatch(&task) {
                return Err("task not authorized to continue".into());
            }
            link(c, id, source)?;
            effect(c, "send", aid, json!({"session_id":a["session_id"],"prompt":prompt,"source":source,"revision":task["revision"]}))
        })
    }
    pub fn transition_assignment(
        &self,
        aid: &str,
        state: &str,
        source: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            if !active(state) && !matches!(state, "ended" | "cancelled" | "failed") {
                return Err("invalid assignment state".into());
            }
            let a = by_id(c, "assignments", aid)?;
            if !mutation(c, "assign.transition", source, json!([aid, state]))? {
                return Ok(dupe(a));
            }
            link(c, s(&a, "task_id"), source)?;
            if !active(s(&a, "status")) && a["status"] != state {
                return Err("terminal assignment".into());
            }
            if matches!(state, "bound" | "dispatched" | "waiting") && a["session_id"].is_null() {
                return Err("assignment not bound".into());
            }
            if state == "pending" && a["status"] != "pending" {
                return Err("cannot return to pending".into());
            }
            c.execute(
                "UPDATE assignments SET status=?,updated_at=? WHERE id=?",
                params![state, now(), aid],
            )?;
            by_id(c, "assignments", aid)
        })
    }
    pub fn report_binding(&self, aid: &str, mid: &str) -> Result<Value, String> {
        self.read(|c| {
            one(
                c,
                "SELECT json_extract(payload,'$.revision') revision,json_extract(payload,'$.source.chat_message_id')
                source_message_id FROM effects WHERE kind='send' AND assignment_id=? AND
                json_extract(payload,'$.host_request_id')=? AND state IN ('sent','dispatching','unknown')",
                [aid, mid],
            )
        })
    }
    pub fn report_current(&self, id: &str) -> Result<bool, String> {
        self.read(|c| {
            Ok(c.query_row(
                &format!(
                    "SELECT {} FROM reports r {REPORT_JOIN} WHERE r.id=?",
                    current_sql()
                ),
                [id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(false))
        })
    }
    pub fn report_provenance(&self, id: &str) -> Result<Value, String> {
        self.read(|c| {
            one(
                c,
                "SELECT revision,source_message_id FROM report_revisions WHERE report_id=?",
                [id],
            )
        })
    }
    pub fn get_report(&self, id: &str) -> Result<Value, String> {
        self.read(|c| report(c, id))
    }
    pub fn list_reports(&self, id: &str, n: usize) -> Result<Vec<Value>, String> {
        self.read(|c| {
            rows(
                c,
                "SELECT r.* FROM reports r JOIN assignments a ON a.id=r.assignment_id WHERE a.task_id=? ORDER BY
                r.created_at DESC,r.id DESC LIMIT ?",
                params![id, bounded(n, 100)?],
            )
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub fn add_report(
        &self,
        sid: &str,
        tid: &str,
        cid: &str,
        kind: &str,
        summary: &str,
        evidence: &Value,
        next: Option<&str>,
        binding: &Value,
        strict: bool,
    ) -> Result<Value, String> {
        self.tx(|c| {
            for x in [sid, tid, cid] {
                text(x, "report identity", 512)?;
            }
            if !REPORTS.contains(&kind) {
                return Err("invalid report kind".into());
            }
            text(summary, "summary", 8192)?;
            if let Some(n) = next {
                text(n, "next_step", 4096)?;
            }
            let a = required(one(c, "SELECT * FROM assignments WHERE session_id=?", [sid])?, "assignment")?;
            let old = one(c, "SELECT * FROM reports WHERE session_id=? AND turn_id=? AND call_id=?", [sid, tid, cid])?;
            if !old.is_null() {
                if strict && (old["kind"] != kind || old["summary"] != summary || &old["evidence"] != evidence || old["next_step"].as_str() != next) {
                    return Err("report call identity reused with different arguments".into());
                }
                return Ok(dupe(report(c, s(&old, "id"))?));
            }
            let id = random_hex::<16>()?;
            let t = now();
            let aid = s(&a, "id");
            let task_id = s(&a, "task_id");
            c.execute("INSERT INTO reports VALUES(?,?,?,?,?,?,?,?,?,?)", params![id, aid, sid, tid, cid, kind, summary, encode(evidence)?, next, t])?;
            if strict {
                c.execute("INSERT INTO report_revisions VALUES(?,?,?)", params![id, binding["revision"].as_i64(), binding["source_message_id"].as_str()])?;
            }
            let mut r = report(c, &id)?;
            let relevant = r["current"] == true && dispatch(&task(c, task_id)?);
            if relevant {
                match kind {
                    "ready" | "completed" => {
                        c.execute("UPDATE tasks SET status='review',blocked_reason=NULL,updated_at=? WHERE id=?", params![t, task_id])?;
                    }
                    "blocked" | "failed" | "question" => {
                        c.execute("UPDATE tasks SET blocked_reason=?,updated_at=? WHERE id=?", params![summary, t, task_id])?;
                    }
                    _ => (),
                }
            }
            if kind != "progress" && active(s(&a, "status")) && (relevant || strict) {
                effect(c, "notify", aid, json!({"report_id":id,"task_id":task_id,"assignment_id":aid}))?;
            }
            r["duplicate"] = json!(false);
            Ok(r)
        })
    }
    pub fn ack_report(&self, id: &str) -> Result<Value, String> {
        self.tx(|c| {
            report(c, id)?;
            let e = one(c, "SELECT id,state FROM effects WHERE kind='notify' AND json_extract(payload,'$.report_id')=?", [id])?;
            let state = if e["state"] == "sent" {
                c.execute("UPDATE effects SET state='done',updated_at=? WHERE id=?", params![now(), s(&e, "id")])?;
                Some("done")
            } else {
                e["state"].as_str()
            };
            Ok(json!({"report_id":id,"state":state,"acknowledged":state==Some("done")}))
        })
    }
    pub fn get_effect(&self, id: &str) -> Result<Value, String> {
        self.read(|c| by_id(c, "effects", id))
    }
    pub fn list_effects(&self, state: Option<&str>, n: usize) -> Result<Vec<Value>, String> {
        self.read(|c| {
            if state.is_some_and(|x| !matches!(x, "pending" | "dispatching" | "unknown" | "sent" | "done")) {
                return Err("invalid effect state".into());
            }
            rows(c, "SELECT * FROM effects WHERE (?1 IS NULL OR state=?1) ORDER BY created_at DESC,id DESC LIMIT ?2", params![state, bounded(n, 100)?])
        })
    }
    pub fn claim_effect(&self, owner: &str) -> Result<Value, String> {
        self.tx(|c| {
            text(owner, "owner", 512)?;
            let e = one(
                c,
                "SELECT e.id,e.kind,a.status,t.status task_status FROM effects e JOIN assignments a ON
                a.id=e.assignment_id JOIN tasks t ON t.id=a.task_id WHERE e.state='pending' AND (e.kind='notify' OR
                (a.status<>'unknown' AND NOT EXISTS (SELECT 1 FROM effects prior WHERE
                prior.assignment_id=e.assignment_id AND prior.rowid<e.rowid AND prior.kind IN ('create','send') AND
                prior.state IN ('pending','dispatching','unknown')))) ORDER BY e.rowid LIMIT 1",
                [],
            )?;
            if e.is_null() {
                return Ok(e);
            }
            let id = s(&e, "id");
            if e["kind"] != "notify" && (!active(s(&e, "status")) || matches!(s(&e, "task_status"), "backlog" | "done" | "cancelled")) {
                c.execute("UPDATE effects SET state='done',result=?,updated_at=? WHERE id=?", params![json!({"skipped":"inactive"}).to_string(), now(), id])?;
                let mut r = by_id(c, "effects", id)?;
                r["skipped"] = json!(true);
                return Ok(r);
            }
            c.execute("UPDATE effects SET state='dispatching',owner=?,updated_at=? WHERE id=?", params![owner, now(), id])?;
            by_id(c, "effects", id)
        })
    }
    pub fn finish_effect(
        &self,
        id: &str,
        owner: &str,
        state: &str,
        result: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            if !matches!(state, "sent" | "unknown" | "done") {
                return Err("invalid effect terminal state".into());
            }
            let e = by_id(c, "effects", id)?;
            if e["state"] != "dispatching" || e["owner"] != owner {
                return Err("effect owner mismatch".into());
            }
            c.execute(
                "UPDATE effects SET state=?,result=?,updated_at=? WHERE id=?",
                params![state, encode(result)?, now(), id],
            )?;
            let kind = s(&e, "kind");
            let aid = s(&e, "assignment_id");
            let a = by_id(c, "assignments", aid)?;
            if matches!(kind, "create" | "send") && active(s(&a, "status")) {
                let task_id = s(&a, "task_id");
                let task = task(c, task_id)?;
                let current = e["payload"]["revision"].as_i64().unwrap_or(1)
                    == task["revision"].as_i64().ok_or("invalid revision")?;
                let status = match state {
                    "unknown" => Some("unknown"),
                    "sent" if kind == "send" => {
                        if current {
                            start_task(c, task_id)?;
                        }
                        Some("dispatched")
                    }
                    "done" if result.get("rejected").is_some() => {
                        if current && dispatch(&task) {
                            let why = &result["rejected"];
                            let msg = format!(
                                "Host rejected {kind}: {}",
                                why.as_str()
                                    .map(str::to_owned)
                                    .unwrap_or_else(|| why.to_string())
                            );
                            c.execute(
                                "UPDATE tasks SET blocked_reason=?,updated_at=? WHERE id=?",
                                params![msg.chars().take(2048).collect::<String>(), now(), task_id],
                            )?;
                        }
                        Some(if kind == "create" {
                            "failed"
                        } else {
                            "waiting"
                        })
                    }
                    _ => None,
                };
                if let Some(status) = status {
                    c.execute(
                        "UPDATE assignments SET status=?,updated_at=? WHERE id=?",
                        params![status, now(), aid],
                    )?;
                }
            }
            by_id(c, "effects", id)
        })
    }
    pub fn resolve_send(&self, id: &str, mid: &str, tid: &str) -> Result<Value, String> {
        self.tx(|c| {
            text(mid, "message_id", 512)?;
            text(tid, "turn_id", 512)?;
            let e = by_id(c, "effects", id)?;
            if e["kind"] != "send" || e["state"] != "unknown" || e["payload"]["host_request_id"] != mid {
                return Err("unknown send correlation mismatch".into());
            }
            c.execute("UPDATE effects SET state='sent',result=?,updated_at=? WHERE id=?", params![json!({"message_id":mid,"turn_id":tid,"bound":true}).to_string(), now(), id])?;
            c.execute("UPDATE assignments SET status='dispatched',updated_at=? WHERE id=? AND status='unknown'", params![now(), s(&e, "assignment_id")])?;
            by_id(c, "effects", id)
        })
    }
    pub fn recover_effects(&self, owner: &str) -> Result<usize, String> {
        self.tx(|c| {
            let t = now();
            c.execute(
                &format!(
                    "UPDATE assignments SET status='unknown',updated_at=? WHERE status IN {ACTIVE} AND id IN (SELECT
                assignment_id FROM effects WHERE state='dispatching' AND owner<>? AND kind IN ('create','send'))"
                ),
                params![t, owner],
            )?;
            Ok(c.execute("UPDATE effects SET state='unknown',updated_at=? WHERE state='dispatching' AND owner<>?", params![t, owner])?)
        })
    }
}
fn memory(c: &Connection, scope: &str, key: &str) -> Db<Value> {
    one(
        c,
        "SELECT * FROM memory WHERE scope=? AND key=?",
        [scope, key],
    )
}
fn memory_changed(c: &Connection, scope: &str, key: &str) -> Db<Value> {
    c.execute("INSERT INTO settings VALUES('memory_epoch',1) ON CONFLICT(key) DO UPDATE SET value=cast(value AS INTEGER)+1", [])?;
    memory(c, scope, key)
}
#[derive(Deserialize)]
#[serde(bound(deserialize = "'de: 'a"))]
struct Filters<'a> {
    query: Option<&'a str>,
    scope: Option<&'a str>,
    task_id: Option<&'a str>,
    status: Option<&'a str>,
    report_kind: Option<&'a str>,
    since: Option<i64>,
    until: Option<i64>,
    order: Option<&'a str>,
    cursor: Option<&'a str>,
    limit: Option<usize>,
    #[serde(default)]
    current_only: bool,
}
impl Store {
    pub fn get_memory(&self, scope: &str, key: &str) -> Result<Value, String> {
        self.read(|c| memory(c, scope, key))
    }
    pub fn put_memory(
        &self,
        scope: &str,
        key: &str,
        value: &str,
        source: &Value,
        expected: Option<i64>,
        explicit: bool,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(scope, "scope", 512)?;
            text(key, "key", 512)?;
            text(value, "value", 8192)?;
            if source.is_null() {
                return Err("memory source required".into());
            }
            let old = memory(c, scope, key)?;
            if !mutation(c, "memory.put", source, json!([scope, key, value, expected]))? {
                return Ok(dupe(old));
            }
            let actual = old["revision"].as_i64().unwrap_or(0);
            if expected.is_some_and(|r| r != actual) {
                return Err("memory revision conflict".into());
            }
            if old["active"] == 0 && !explicit {
                return Err("forgotten memory cannot be automatically reinstated".into());
            }
            c.execute(
                "INSERT INTO memory VALUES(?,?,?,?,?,1,?) ON CONFLICT(scope,key) DO UPDATE SET
                value=excluded.value,source=excluded.source,revision=excluded.revision,active=1,updated_at=excluded.updated_at",
                params![scope, key, value, encode(source)?, actual + 1, now()],
            )?;
            memory_changed(c, scope, key)
        })
    }
    pub fn forget_memory(
        &self,
        scope: &str,
        key: &str,
        expected: Option<i64>,
        source: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let old = required(memory(c, scope, key)?, "memory")?;
            if !mutation(c, "memory.forget", source, json!([scope, key, expected]))? {
                return Ok(dupe(old));
            }
            if expected.is_some_and(|r| r != old["revision"].as_i64().unwrap_or(0)) {
                return Err("memory revision conflict".into());
            }
            c.execute("UPDATE memory SET active=0,value='',source=NULL,revision=revision+1,updated_at=? WHERE scope=? AND key=?", params![now(), scope, key])?;
            memory_changed(c, scope, key)
        })
    }
    pub fn search_memory(
        &self,
        q: Option<&str>,
        scope: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| {
            if let Some(x) = q.filter(|x| !x.is_empty()) {
                text(x, "query", 1024)?;
            }
            rows(
                c,
                "SELECT * FROM memory WHERE active=1 AND (?1 IS NULL OR scope=?1) AND (?2 IS NULL OR
                instr(lower(key),lower(?2)) OR instr(lower(value),lower(?2))) ORDER BY updated_at DESC,scope,key LIMIT
                ?3",
                params![scope, q, bounded(limit, 100)?],
            )
        })
    }
    pub fn search_page(&self, kind: &str, args: &Value) -> Result<Value, String> {
        self.read(|db| {
            let Filters { query, scope, task_id, status, report_kind, since, until, order, cursor, limit, current_only } = Filters::deserialize(args)?;
            let order = order.unwrap_or("desc");
            let limit = limit.unwrap_or(30);
            bounded(limit, 100)?;
            if !matches!(order, "asc" | "desc") || status.is_some_and(|x| kind != "task" || !STATES.contains(&x)) || report_kind.is_some_and(|x| kind != "report" || !REPORTS.contains(&x)) || current_only && kind != "report" || task_id.is_some() != (kind == "report") {
                return Err("invalid ledger filters (report requires task_id)".into());
            }
            for (k, v, n) in [("query", query, 1024), ("scope", scope, 512), ("task_id", task_id, 512)] {
                if let Some(v) = v {
                    text(v, k, n)?;
                }
            }
            if since.is_some_and(|x| x < 0) || until.is_some_and(|x| x < 0) || since.zip(until).is_some_and(|(a, b)| a >= b) {
                return Err("invalid ledger UTC milliseconds range".into());
            }
            let filters = json!([kind, query, scope, task_id, status, report_kind, since, until, order, current_only]);
            let (table, fields) = match kind {
                "task" => ("tasks", "id title goal acceptance blocked_reason"),
                "report" => ("reports", "id summary evidence next_step"),
                "memory" => ("memory", "key value"),
                _ => return Err("invalid ledger kind".into()),
            };
            let stamp = if kind == "memory" { "updated_at" } else { "created_at" };
            let mut parts = Vec::<String>::new();
            let mut p = Vec::<Sql>::new();
            let mut select = "r.*".to_owned();
            let mut joins = "";
            if let Some(id) = task_id {
                joins = REPORT_JOIN;
                let current = current_sql();
                select.push_str(&format!(",a.task_id,t.status task_status,a.status assignment_status,{current} AS current"));
                parts.push("a.task_id=?".into());
                p.push(id.to_owned().into());
                if current_only {
                    parts.push(current);
                }
            }
            for (column, val) in [("r.kind", report_kind), ("r.status", status), (if kind == "report" { "t.scope" } else { "r.scope" }, scope)] {
                if let Some(x) = val {
                    parts.push(format!("{column}=?"));
                    p.push(x.to_owned().into());
                }
            }
            if kind == "memory" {
                parts.push("r.active=1".into());
            }
            if let Some(q) = query {
                let clause = fields
                    .split_whitespace()
                    .map(|f| {
                        p.push(q.to_owned().into());
                        format!("instr(lower(r.{f}),lower(?))>0")
                    })
                    .collect::<Vec<_>>()
                    .join(" OR ");
                parts.push(format!("({clause})"));
            }
            for (cmp, time) in [(">=", since), ("<", until)] {
                if let Some(t) = time {
                    parts.push(format!("r.{stamp}{cmp}?"));
                    p.push(t.into());
                }
            }
            let c = db.unchecked_transaction()?;
            let version = if kind == "memory" { one(&c, "SELECT value FROM settings WHERE key='memory_epoch'", [])?["value"].clone() } else { Value::Null };
            let version = if version.is_null() { json!(0) } else { version };
            let top: i64 = if let Some(cur) = cursor {
                let invalid = "invalid or mismatched ledger cursor";
                if cur.len() > 24576 {
                    return Err(invalid.into());
                }
                let (bounds, top, gen_id, at, rid): (Value, i64, Value, i64, i64) = serde_json::from_slice(&URL_SAFE.decode(cur).map_err(|_| invalid)?).map_err(|_| invalid)?;
                if bounds != filters || top < 0 || at < 0 || rid < 0 {
                    return Err(invalid.into());
                }
                if gen_id != version {
                    return Err("memory changed; restart pagination".into());
                }
                let cmp = if order == "desc" { "<" } else { ">" };
                parts.push(format!("(r.{stamp},r.rowid){cmp}(?,?)"));
                p.extend([Sql::Integer(at), Sql::Integer(rid)]);
                top
            } else {
                c.query_row(&format!("SELECT coalesce(max(rowid),0) FROM {table}"), [], |r| r.get(0))?
            };
            parts.push("r.rowid<=?".into());
            p.push(top.into());
            let sql = format!(
                "SELECT {select},r.rowid _rid FROM {table} r {joins} WHERE {} ORDER BY r.{stamp} {order},r.rowid
                {order} LIMIT {}",
                parts.join(" AND "),
                limit + 1
            );
            let mut items = rows(&c, &sql, params_from_iter(p))?;
            let next = if items.len() > limit {
                items.truncate(limit);
                let last = &items[limit - 1];
                Some(URL_SAFE.encode(serde_json::to_vec(&json!([filters, top, version, last[stamp], last["_rid"]]))?))
            } else {
                None
            };
            for item in &mut items {
                item.as_object_mut().unwrap().remove("_rid");
            }
            Ok(json!({"items":items,"next_cursor":next}))
        })
    }
}
fn helper(c: &Connection, sid: &str) -> Db<Value> {
    one(c, "SELECT * FROM chat_helpers WHERE session_id=?", [sid])
}
impl Store {
    pub fn link_helper(
        &self,
        sid: &str,
        agent: &str,
        mid: &str,
        member: &str,
        source: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            mutation(c, "helper.link", source, json!([sid, agent, mid, member]))?;
            let old = helper(c, sid)?;
            let src = source["chat_message_id"]
                .as_str()
                .ok_or("missing chat message")?;
            if !old.is_null() {
                if old["agent_id"] != agent
                    || old["message_id"] != mid
                    || old["source_message_id"] != src
                    || old["member"] != member
                {
                    return Err("helper already linked to different input".into());
                }
                return Ok(old);
            }
            c.execute(
                "INSERT INTO chat_helpers VALUES(?,?,?,?,?,'dispatched',NULL,?)",
                params![sid, agent, mid, src, member, now()],
            )?;
            helper(c, sid)
        })
    }
    pub fn get_helper(&self, sid: &str) -> Result<Value, String> {
        self.read(|c| helper(c, sid))
    }
    pub fn pending_helpers(&self) -> Result<Vec<Value>, String> {
        self.all("SELECT * FROM chat_helpers WHERE state IN ('dispatched','unknown') ORDER BY created_at DESC LIMIT 128", [])
    }
    pub fn pending_helper(&self, sid: &str) -> Result<Value, String> {
        self.read(|c| one(c, "SELECT * FROM chat_helpers WHERE session_id=? AND state IN ('dispatched','unknown')", [sid]))
    }
    pub fn helper_returned(&self, sid: &str, result: &str) -> Result<(), String> {
        self.tx(|c| {
            if c.execute(
                "UPDATE chat_helpers SET state='returned',result_message_id=?1 WHERE session_id=?2 AND
                (result_message_id IS NULL OR result_message_id=?1)",
                [result, sid],
            )? != 1
            {
                return Err("helper result correlation mismatch".into());
            }
            Ok(())
        })
    }
    pub fn dismiss_helper(&self, sid: &str) -> Result<bool, String> {
        self.tx(|c| {
            text(sid, "session_id", 512)?;
            Ok(c.execute(
                "UPDATE chat_helpers SET state='dismissed' WHERE session_id=? AND state='unknown'",
                [sid],
            )? == 1)
        })
    }
    pub fn register_direct_message(
        &self,
        id: &str,
        kind: &str,
        target: &str,
        sid: Option<&str>,
        body: &str,
        host_id: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(id, "message_id", 512)?;
            text(target, "target_id", 512)?;
            text(body, "text", 32768)?;
            if !matches!(kind, "worker" | "helper" | "router") {
                return Err("invalid target_kind".into());
            }
            let old = one(c, "SELECT * FROM agent_direct_messages WHERE id=?", [id])?;
            if !old.is_null() {
                if old["target_kind"] != kind
                    || old["target_id"] != target
                    || old["text"] != body
                    || (target != "new" && old["session_id"].as_str() != sid)
                {
                    return Err("message id already used with different target or text".into());
                }
                return Ok(dupe(old));
            }
            let t = now();
            c.execute(
                "INSERT INTO agent_direct_messages VALUES(?,?,?,?,?,'dispatching',?,NULL,?,?)",
                params![id, kind, target, sid, body, host_id, t, t],
            )?;
            by_id(c, "agent_direct_messages", id)
        })
    }
    pub fn update_direct_message(
        &self,
        id: &str,
        state: &str,
        error: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(state, "state", 64)?;
            c.execute(
                "UPDATE agent_direct_messages SET state=?,error=?,updated_at=? WHERE id=?",
                params![state, error, now(), id],
            )?;
            if state=="direct" {
                c.execute("UPDATE chat_helpers SET state='dispatched',result_message_id=NULL WHERE session_id=(SELECT session_id FROM agent_direct_messages WHERE id=? AND target_kind='helper')", [id])?;
            } else if matches!(state,"failed"|"unknown") {
                c.execute("UPDATE chat_helpers SET state='unknown' WHERE source_message_id='direct-'||? AND state='dispatched'",[id])?;
            }
            by_id(c, "agent_direct_messages", id)
        })
    }
    pub(crate) fn complete_direct_helper(
        &self,
        sid: &str,
        agent: &str,
        request: &str,
        body: &str,
    ) -> Result<(), String> {
        self.tx(|c| {
            // Direct answers never enter the Router inbox. A delegated session
            // also has an existing user request to which the report belongs.
            let rid=format!("direct-{request}");
            let changed=c.execute("UPDATE chat_helpers SET state='returned',result_message_id=?1
                WHERE session_id=?2 AND agent_id=?3 AND state IN ('dispatched','unknown') AND ?4=(
                    SELECT CASE WHEN state='direct' THEN host_request_id END FROM agent_direct_messages
                    WHERE session_id=?2 AND target_kind='helper' AND state IN ('direct','dispatching','unknown') ORDER BY rowid DESC LIMIT 1)",params![rid,sid,agent,request])?;
            if changed==1 {
                c.execute("INSERT INTO chat_messages(id,direction,text,reply_to,report_id,kind,created_at,state)
                    SELECT ?1,'report',?2,m.id,?3,'helper_result',?4,'handled' FROM chat_helpers h
                    LEFT JOIN chat_messages m ON m.id=h.source_message_id AND m.direction='user' WHERE h.session_id=?5",
                    params![format!("report-helper-{rid}"),body,format!("helper-{rid}"),now(),sid])?;
            }
            Ok(())
        })
    }
    pub fn recover_direct_messages(&self) -> Result<usize, String> {
        self.tx(recover_direct)
    }
}
fn recover_direct(c: &Connection) -> Db<usize> {
    Ok(c.execute(
        "UPDATE agent_direct_messages SET state='unknown',updated_at=? WHERE state='dispatching'",
        [now()],
    )?)
}
fn public(mut row: Value) -> Value {
    if let Some(o) = row.as_object_mut() {
        for k in ["claim_session", "claim_turn", "call_id"] {
            o.remove(k);
        }
    }
    row
}
fn chat(c: &Connection, id: &str) -> Db<Value> {
    one(c, "SELECT * FROM chat_messages WHERE id=?", [id])
}
fn owned(row: &Value, sid: &str, tid: &str) -> bool {
    row["claim_session"] == sid
        && row["claim_turn"] == tid
        && matches!(s(row, "state"), "claimed" | "handled")
}
pub(crate) fn preview(v: &Value) -> Option<String> {
    v.as_str().map(|x| {
        x.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(120)
            .collect()
    })
}
pub(crate) fn helper_result_body(raw: &str) -> &str {
    raw.split_once("<delegation-result")
        .and_then(|(_, tag)| tag.split_once('>'))
        .and_then(|(_, body)| body.rsplit_once("</delegation-result>"))
        .map_or(raw, |(body, _)| body.trim())
}
fn clean_helper_preview(raw: &str, max_chars: usize) -> Option<String> {
    let text = helper_result_body(raw).replace("**", "").replace('`', "");
    let preview: String = text
        .lines()
        .map(str::trim)
        .filter(|line| {
            !line.is_empty()
                && !line.starts_with("父消息 ID：")
                && !line.starts_with("父消息ID:")
                && !line.starts_with("Parent message ID:")
        })
        .map(|line| {
            let heading = line.trim_start_matches('#');
            let line = if heading.starts_with(char::is_whitespace) {
                heading.trim_start()
            } else {
                line
            };
            line.strip_prefix("- ")
                .or_else(|| line.strip_prefix("* "))
                .unwrap_or(line)
        })
        .flat_map(str::split_whitespace)
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(max_chars)
        .collect();
    (!preview.is_empty()).then_some(preview)
}
fn unknown(c: &Connection, users: bool) -> Db<Vec<Value>> {
    let mut items = rows(
        c,
        "SELECT seq,user_seq,id,direction,kind,task_id,report_id,text,created_at,
(EXISTS(SELECT 1 FROM chat_messages r WHERE r.direction='reply' AND r.reply_to=m.id) OR (m.report_id IS NOT NULL AND EXISTS(SELECT 1 FROM chat_messages r WHERE r.direction='reply' AND r.report_id=m.report_id))) has_reply
FROM chat_messages m WHERE state='unknown' AND direction!='reply' AND (NOT ? OR direction='user') ORDER BY seq DESC LIMIT ?",
        params![users, if users { 50 } else { 16 }],
    )?;
    for item in &mut items {
        item["preview"] = json!(preview(&item["text"]));
        item.as_object_mut().unwrap().remove("text");
    }
    Ok(items)
}
impl Store {
    pub fn chat_get(&self, mid: &str) -> Result<Value, String> {
        self.read(|c| {
            text(mid, "message_id", 512)?;
            required(chat(c, mid)?, "chat message")
        })
    }
    pub fn submit(&self, mid: &str, body: &str) -> Result<Value, String> {
        self.submit_in_thread(mid, body, None)
    }
    pub fn submit_related(
        &self,
        mid: &str,
        body: &str,
        parent: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| Self::insert_input(c, mid, body, parent, None))
    }
    pub fn submit_in_thread(
        &self,
        mid: &str,
        body: &str,
        thread_id: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| Self::insert_input(c, mid, body, None, thread_id))
    }
    pub(crate) fn route_helper(
        &self,
        mid: &str,
        sid: &str,
        member: &str,
        parent: &str,
        body: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            // Publish the claimable input and its delivery binding atomically.
            let n=c.execute("UPDATE agent_direct_messages SET state='via_router',updated_at=?1
                WHERE id=?2 AND session_id=?3 AND target_kind='helper' AND state='dispatching'
                AND EXISTS (SELECT 1 FROM chat_helpers WHERE session_id=?3 AND member=?4 AND source_message_id=?5)",
                params![now(),mid,sid,member,parent])?;
            if n!=1 {return Err("Helper follow-up binding changed".into())}
            Self::insert_input(
                c,
                mid,
                &format!("[Helper @{member} · session:{sid}] {body}"),
                Some(parent),
                None,
            )?;
            by_id(c,"agent_direct_messages",mid)
        })
    }
    fn insert_input(
        c: &Connection,
        mid: &str,
        body: &str,
        parent: Option<&str>,
        thread_id: Option<&str>,
    ) -> Db<Value> {
        let mid = uuid(mid)?;
        text(body, "text", 32768)?;
        let thread_id = match thread_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(tid) if tid.len() > 128 => return Err("invalid thread_id".into()),
            other => other,
        };
        if let Some(parent) = parent
            && chat(c, parent)?["direction"] != "user"
        {
            return Err("parent is not a chat user input".into());
        }
        let row = chat(c, &mid)?;
        if !row.is_null() {
            if row["direction"] != "user"
                || row["text"] != body
                || row["reply_to"].as_str() != parent
                || row["thread_id"].as_str() != thread_id
            {
                return Err("message id already used with different input".into());
            }
            return Ok(public(row));
        }
        c.execute(
                "INSERT INTO chat_messages(id,direction,text,reply_to,thread_id,kind,created_at,state,user_seq) SELECT
                ?,'user',?,?,?,'input',?,'pending',coalesce(max(user_seq),0)+1 FROM chat_messages",
                params![mid, body, parent, thread_id, now()],
            )?;
        Ok(public(chat(c, &mid)?))
    }
    pub fn enqueue_report(
        &self,
        rid: &str,
        body: &str,
        parent: Option<&str>,
        task_id: Option<&str>,
    ) -> Result<Value, String> {
        self.enqueue(rid, body, parent, task_id, "report")
    }
    pub fn enqueue_helper(&self, rid: &str, body: &str, parent: &str) -> Result<Value, String> {
        self.enqueue(rid, body, Some(parent), None, "helper_result")
    }
    fn enqueue(
        &self,
        rid: &str,
        body: &str,
        parent: Option<&str>,
        task_id: Option<&str>,
        kind: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(rid, "report_id", 480)?;
            text(body, "text", 32768)?;
            if let Some(x) = task_id {
                text(x, "task_id", 512)?;
            }
            if let Some(p) = parent
                && chat(c, p)?["direction"] != "user"
            {
                return Err("report parent is not a chat user input".into());
            }
            let mid = format!("report-{rid}");
            let row = chat(c, &mid)?;
            if !row.is_null() {
                if row["text"] != body || row["reply_to"].as_str() != parent || row["task_id"].as_str() != task_id || row["kind"] != kind {
                    return Err("report id already used with different chat event".into());
                }
                return Ok(public(row));
            }
            c.execute(
                "INSERT INTO chat_messages(id,direction,text,reply_to,task_id,report_id,kind,created_at,state)
                VALUES(?,'report',?,?,?,?,?,?,'pending')",
                params![mid, body, parent, task_id, rid, kind, now()],
            )?;
            Ok(public(chat(c, &mid)?))
        })
    }
    pub fn claim(&self, ctx: &Value, n: usize) -> Result<Vec<Value>, String> {
        self.tx(|c| {
            let [sid, tid] = turn(ctx)?;
            bounded(n, 16)?;
            let sql = "SELECT * FROM chat_messages WHERE claim_session=? AND claim_turn=? AND state='claimed' ORDER BY seq";
            let mut claimed = rows(c, sql, [sid, tid])?;
            if claimed.is_empty() {
                if c.query_row("SELECT EXISTS(SELECT 1 FROM chat_messages WHERE state='claimed')", [], |r| r.get::<_, bool>(0))? {
                    return Err("previous Router claim not resolved".into());
                }
                c.execute(
                    "UPDATE chat_messages SET state='claimed',claim_session=?,claim_turn=? WHERE seq IN (SELECT seq FROM
                chat_messages WHERE state='pending' AND direction!='reply' ORDER BY seq LIMIT ?)",
                    params![sid, tid, n as i64],
                )?;
                claimed = rows(c, sql, [sid, tid])?;
            }
            Ok(claimed.into_iter().map(public).collect())
        })
    }
    pub fn source(&self, ctx: &Value, mid: &str) -> Result<Value, String> {
        self.read(|c| {
            let [sid, tid, call] = identity(ctx)?;
            let row = chat(c, mid)?;
            if row["direction"] != "user" || row["state"] != "claimed" || !owned(&row, sid, tid) {
                return Err("chat user input is not claimed by this Router turn".into());
            }
            Ok(json!({"host_id":ctx["host_id"],"agent_id":ctx["agent_id"],"session_id":sid,"turn_id":tid,"call_id":call,"chat_message_id":mid,"received_at":row["created_at"]}))
        })
    }
    pub fn finish(&self, ctx: &Value, mid: &str) -> Result<Value, String> {
        self.tx(|c| {
            let [sid, tid] = turn(ctx)?;
            let row = chat(c, mid)?;
            if row["direction"] == "reply" || !owned(&row, sid, tid) {
                return Err("chat message is not owned by this Router turn".into());
            }
            if row["state"] == "claimed"
                && row["direction"] == "user"
                && !c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM chat_messages WHERE direction='reply' AND reply_to=? AND claim_session=?
                AND claim_turn=?)",
                    [mid, sid, tid],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Err("user input requires a durable public reply before finish".into());
            }
            c.execute("UPDATE chat_messages SET state='handled' WHERE id=?", [mid])?;
            Ok(public(chat(c, mid)?))
        })
    }
    pub fn finish_turn(&self, ctx: &Value) -> Result<usize, String> {
        self.tx(|c| Ok(c.execute("UPDATE chat_messages SET state='unknown' WHERE state='claimed' AND claim_session=? AND claim_turn=?", turn(ctx)?)?))
    }
    pub fn claimed_turns(&self, sid: &str) -> Result<Vec<String>, String> {
        self.read(|c| {
            text(sid, "session_id", 512)?;
            let mut st = c.prepare("SELECT DISTINCT claim_turn FROM chat_messages WHERE state='claimed' AND claim_session=?")?;
            Ok(st.query_map([sid], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?)
        })
    }
    pub fn recover(&self) -> Result<usize, String> {
        self.tx(|c| {
            c.execute(
                "UPDATE effects SET state='pending' WHERE kind='notify' AND state='unknown'",
                [],
            )?;
            c.execute(
                "UPDATE chat_helpers SET state='unknown' WHERE state='dispatched'",
                [],
            )?;
            recover_direct(c)?;
            Ok(c.execute(
                "UPDATE chat_messages SET state='unknown' WHERE state='claimed'",
                [],
            )?)
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub fn reply(
        &self,
        ctx: &Value,
        reply_to: &str,
        body: &str,
        kind: &str,
        task_id: Option<&str>,
        rid: Option<&str>,
        reply_id: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let [sid, tid, cid] = identity(ctx)?;
            text(body, "text", 32768)?;
            text(kind, "kind", 64)?;
            if let Some(x) = task_id {
                text(x, "task_id", 512)?;
            }
            if let Some(x) = rid {
                text(x, "report_id", 480)?;
            }
            let mid = match reply_id {
                Some(x) => uuid(x)?,
                None => random_hex::<16>()?,
            };
            let parent = chat(c, reply_to)?;
            let visible = match s(&parent, "direction") {
                "user" => Some(reply_to),
                "report" => {
                    if parent["report_id"].as_str() != rid || parent["task_id"].as_str() != task_id {
                        return Err("report reply relation mismatch".into());
                    }
                    parent["reply_to"].as_str()
                }
                _ => return Err("reply target is not an input".into()),
            };
            let mut old = one(c, "SELECT * FROM chat_messages WHERE direction='reply' AND claim_session=? AND claim_turn=? AND call_id=?", [sid, tid, cid])?;
            if old.is_null() && reply_id.is_some() {
                old = chat(c, &mid)?;
            }
            if !old.is_null() {
                if reply_id.is_some() && old["id"] != mid || old["direction"] != "reply" || old["reply_to"].as_str() != visible || old["text"] != body || old["kind"] != kind || old["task_id"].as_str() != task_id || old["report_id"].as_str() != rid {
                    return Err("reply id or tool call reused with different arguments".into());
                }
                return Ok(public(old));
            }
            let authority = if let Some(rid) = rid {
                let r = chat(c, &format!("report-{rid}"))?;
                if r["direction"] != "report" || r["reply_to"].as_str() != visible || r["task_id"].as_str() != task_id {
                    return Err("matching report event required for report reply".into());
                }
                r
            } else {
                parent.clone()
            };
            if !owned(&authority, sid, tid) {
                return Err("reply input is not owned by this Router turn".into());
            }
            c.execute(
                "INSERT INTO
                chat_messages(id,direction,text,reply_to,task_id,report_id,kind,created_at,state,claim_session,claim_turn,call_id)
                VALUES(?,'reply',?,?,?,?,?,?,'handled',?,?,?)",
                params![mid, body, visible, task_id, rid, kind, now(), sid, tid, cid],
            )?;
            Ok(public(chat(c, &mid)?))
        })
    }
    pub fn locate_public(&self, id: &str) -> Result<Value, String> {
        self.read(|c| {
            text(id, "message_id", 512)?;
            Ok(public(one(
                c,
                "SELECT * FROM chat_messages WHERE id=? AND direction!='report'",
                [id],
            )?))
        })
    }
    pub fn pending_head(&self) -> Result<Option<i64>, String> {
        self.read(|c| Ok(c.query_row("SELECT seq FROM chat_messages WHERE state='pending' AND direction!='reply' ORDER BY seq LIMIT 1", [], |r| r.get(0)).optional()?))
    }
    pub fn has_pending(&self) -> Result<bool, String> {
        Ok(self.pending_head()?.is_some())
    }
    pub fn status(&self) -> Result<Value, String> {
        self.read(|db| {
            let c = db.unchecked_transaction()?;
            let mut counts = one(
                &c,
                "SELECT count(*) FILTER(WHERE state='pending') pending,count(*) FILTER(WHERE state='claimed')
                claimed,count(*) FILTER(WHERE state='handled') handled,count(*) FILTER(WHERE state='unknown')
                unknown,count(*) FILTER(WHERE state='unknown' AND direction='user') user_unknown,count(*) FILTER(WHERE
                state='unknown' AND direction='report') internal_unknown,(SELECT coalesce(max(seq),0) FROM
                chat_messages WHERE direction!='report') latest_seq FROM chat_messages WHERE direction!='reply'",
                [],
            )?;
            counts["unknown_items"] = if counts["unknown"]==0 {json!([])}else{json!(unknown(&c, false)?)};
            counts["user_unknown_items"] = if counts["user_unknown"]==0 {json!([])}else{json!(unknown(&c, true)?)};
            Ok(counts)
        })
    }
    pub fn history(
        &self,
        after: Option<i64>,
        before: Option<i64>,
        n: usize,
    ) -> Result<Value, String> {
        self.read(|c| Ok(serde_json::to_value(chat_page(c, true, after, before, n)?)?))
    }
}
// The UI never runs the writer's schema/bootstrap path, even for legacy databases.
pub(crate) fn readonly(path: &Path) -> Db<Connection> {
    std::fs::metadata(path)?;
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let mut shm = path.as_os_str().to_owned();
    shm.push("-shm");
    let wal_len = match std::fs::metadata(&wal) {
        Ok(meta) => Some(meta.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let shm_exists = Path::new(&shm).try_exists()?;
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let c = if wal_len.is_some() && shm_exists {
        Connection::open_with_flags(path, flags)?
    } else if wal_len.is_some_and(|len| len > 0) {
        // Normal reads may create -shm; immutable reads would ignore the WAL.
        return Err("read-only open refused: nonempty -wal exists without -shm; recover with read-write service first".into());
    } else {
        // Read a checkpointed WAL database without creating -wal/-shm. Escape
        // path bytes, including literal URI delimiters, before adding options.
        use std::fmt::Write;
        let path = std::path::absolute(path)?;
        #[cfg(windows)]
        let path = path
            .to_str()
            .ok_or("invalid Windows SQLite path")?
            .replace('\\', "/");
        #[cfg(windows)]
        let bytes = path.strip_prefix("//?/").unwrap_or(&path).as_bytes();
        #[cfg(not(windows))]
        let bytes = path.as_os_str().as_encoded_bytes();
        let mut uri = String::from("file:");
        if !bytes.starts_with(b"/") {
            uri.push('/')
        }
        for &byte in bytes {
            if byte.is_ascii_alphanumeric() || b"/-._~:".contains(&byte) {
                uri.push(char::from(byte));
            } else {
                write!(uri, "%{byte:02X}")?;
            }
        }
        uri.push_str("?immutable=1");
        Connection::open_with_flags(uri, flags | OpenFlags::SQLITE_OPEN_URI)?
    };
    c.busy_timeout(Duration::from_millis(100))?;
    c.execute_batch("PRAGMA query_only=ON;")?;
    Ok(c)
}
#[derive(Clone, Copy)]
struct SchemaCaps {
    numbered: bool,
    has_thread_id: bool,
    direct: bool,
    has_tasks: bool,
    has_assignments: bool,
    has_reports: bool,
    has_task_sources: bool,
    has_helpers: bool,
    has_report_revisions: bool,
    has_thread_meta: bool,
    has_triggers: bool,
}
impl SchemaCaps {
    fn full() -> Self {
        Self {
            numbered: true,
            has_thread_id: true,
            direct: true,
            has_tasks: true,
            has_assignments: true,
            has_reports: true,
            has_task_sources: true,
            has_helpers: true,
            has_report_revisions: true,
            has_thread_meta: true,
            has_triggers: true,
        }
    }
    fn inspect(db: &Connection) -> Db<Self> {
        Ok(Self {
            numbered: has_user_seq(db)?,
            has_thread_id: has_thread_id(db)?,
            direct: has_table(db, "agent_direct_messages")?,
            has_tasks: has_table(db, "tasks")?,
            has_assignments: has_table(db, "assignments")?,
            has_reports: has_table(db, "reports")?,
            has_task_sources: has_table(db, "task_chat_sources")?,
            has_helpers: has_table(db, "chat_helpers")?,
            has_report_revisions: has_table(db, "report_revisions")?,
            has_thread_meta: has_table(db, "thread_meta")?,
            has_triggers: has_table(db, "triggers")?,
        })
    }
}
pub struct ReadOnlyLedger {
    db: Connection,
    caps: SchemaCaps,
}
fn typed<T: DeserializeOwned>(c: &Connection, sql: &str, p: impl Params) -> Db<Vec<T>> {
    rows(c, sql, p)?
        .into_iter()
        .map(|r| Ok(serde_json::from_value(r)?))
        .collect()
}
fn user_number(alias: &str, numbered: bool) -> String {
    if numbered {
        format!("{alias}.user_seq")
    } else {
        format!(
            "CASE WHEN {alias}.direction='user' THEN (SELECT count(*) FROM chat_messages u WHERE u.direction='user' AND u.seq<={alias}.seq) END"
        )
    }
}
fn chat_page(
    c: &Connection,
    numbered: bool,
    after: Option<i64>,
    before: Option<i64>,
    n: usize,
) -> Db<ChatPage> {
    bounded(n, 50)?;
    if after.is_some() && before.is_some() || after.or(before).is_some_and(|i| i < 0) {
        return Err("invalid history cursor".into());
    }
    let (cond, order) = if after.is_some() {
        ("m.seq>?", "ASC")
    } else if before.is_some() {
        ("m.seq<?", "DESC")
    } else {
        ("m.seq>?", "DESC")
    };
    let sql = format!(
        "SELECT m.*,{} user_seq,p.seq parent_seq,{} parent_user_seq,p.direction parent_direction,p.text
                parent_text FROM chat_messages m LEFT JOIN chat_messages p ON p.id=m.reply_to AND
                p.direction!='report' WHERE m.direction!='report' AND {cond} ORDER BY m.seq {order} LIMIT ?",
        user_number("m", numbered),
        user_number("p", numbered)
    );
    let mut size = 0;
    let mut page = ChatPage {
        items: vec![],
        has_more: false,
    };
    for mut row in rows(c, &sql, [after.or(before).unwrap_or(0), n as i64 + 1])? {
        row["parent_preview"] = json!(preview(&row["parent_text"]));
        let item: ChatMessage = serde_json::from_value(row)?;
        size += serde_json::to_vec(&item)?.len();
        if page.items.len() == n || size > 1024 * 1024 {
            page.has_more = true;
            break;
        }
        page.items.push(item)
    }
    if after.is_none() {
        page.items.reverse();
    }
    Ok(page)
}
const BLOCKED: &str = "t.status NOT IN ('done','cancelled') AND coalesce(t.blocked_reason,'')!=''";
fn task_where(scope: Option<&str>, q: Option<&str>) -> (String, Vec<Sql>) {
    let mut cond = String::new();
    let mut p = vec![];
    if let Some(x) = scope {
        cond.push_str(" AND t.scope=?");
        p.push(Sql::Text(x.into()));
    }
    if let Some(x) = q.filter(|x| !x.is_empty()) {
        cond.push_str(" AND (instr(lower(t.id),lower(?)) OR instr(lower(t.title),lower(?)) OR instr(lower(t.goal),lower(?)) OR instr(lower(t.scope),lower(?)))");
        p.extend(vec![Sql::Text(x.into()); 4]);
    }
    (cond, p)
}
fn task_counts(c: &Connection, scope: Option<&str>, q: Option<&str>) -> Db<TaskCounts> {
    let (cond, p) = task_where(scope, q);
    let cols = STATES
        .map(|status| format!("count(*) FILTER(WHERE t.status='{status}') {status}"))
        .join(",");
    Ok(serde_json::from_value(one(
        c,
        &format!(
            "SELECT count(*) total,count(*) FILTER(WHERE {BLOCKED}) blocked,{cols} FROM tasks t WHERE 1 {cond}"
        ),
        params_from_iter(p),
    )?)?)
}
fn task_rows(
    c: &Connection,
    cond: &str,
    p: impl Params,
    limit: Option<usize>,
) -> Db<Vec<TaskFlowRow>> {
    // Bound the lane using tasks_status/tasks_lane before joining the latest assignment.
    let limit = limit.map(|n| format!("LIMIT {n}")).unwrap_or_default();
    let sql = format!(
        "WITH lane AS MATERIALIZED (SELECT t.id,t.title,t.scope,t.status,t.blocked_reason,t.created_at,t.updated_at FROM tasks t WHERE 1 {cond} ORDER BY t.updated_at DESC,t.id DESC {limit})
 SELECT t.*,coalesce(tr.revision,1) revision,a.id assignment_id,a.worker_profile,a.session_id,a.status assignment_status FROM lane t LEFT JOIN task_revisions tr ON tr.task_id=t.id LEFT JOIN assignments a ON a.id=(SELECT x.id FROM assignments x WHERE x.task_id=t.id ORDER BY x.status IN {ACTIVE} DESC,x.created_at DESC,x.rowid DESC LIMIT 1) ORDER BY t.updated_at DESC,t.id DESC"
    );
    typed(c, &sql, p)
}
fn last_direct(
    c: &Connection,
    kind: &str,
    target: &str,
    session: Option<&str>,
) -> Db<Option<DirectMessage>> {
    Ok(serde_json::from_value(one(
        c,
        "SELECT * FROM agent_direct_messages WHERE (target_kind=?1 AND target_id=?2) OR (target_kind=?1 AND
                session_id=?3) ORDER BY created_at DESC,rowid DESC LIMIT 1",
        params![kind, target, session],
    )?)?)
}
fn has_table(c: &Connection, name: &str) -> Db<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?)",
        [name],
        |r| r.get(0),
    )?)
}
fn is_named_scope(scope: &str) -> bool {
    !scope.is_empty() && !scope.eq_ignore_ascii_case("global")
}
fn normalize_thread_id(raw: &str) -> String {
    let tid = raw.trim();
    if let Some(rest) = tid.strip_prefix("active:").filter(|rest| !rest.is_empty()) {
        return format!("req:{rest}");
    }
    if ["task:", "helper:", "req:", "thread:"]
        .iter()
        .any(|prefix| {
            tid.strip_prefix(prefix)
                .is_some_and(|rest| !rest.is_empty())
        })
    {
        tid.to_owned()
    } else {
        format!("thread:{tid}")
    }
}
fn normalize_meta_thread_id(raw: &str) -> String {
    normalize_thread_id(raw)
}
fn first_line_summary(text: &str, max_chars: usize) -> String {
    let line = text
        .lines()
        .find_map(|line| {
            let collapsed = line.split_whitespace().collect::<Vec<_>>().join(" ");
            (!collapsed.is_empty()).then_some(collapsed)
        })
        .unwrap_or_default();
    truncate_chars(&line, max_chars)
}
fn format_report_detail(r: &ReportRow) -> String {
    let mut out = r.summary.trim().to_owned();
    let has_evidence = match &r.evidence {
        Value::Null => false,
        Value::String(s) => !s.trim().is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(m) => !m.is_empty(),
        _ => true,
    };
    if has_evidence {
        let ev = match &r.evidence {
            Value::String(s) => s.trim().to_owned(),
            other => serde_json::to_string_pretty(other).unwrap_or_else(|_| other.to_string()),
        };
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str("Evidence:\n");
        out.push_str(&ev);
    }
    if let Some(next) = r
        .next_step
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str("Next step:\n");
        out.push_str(next);
    }
    out
}
fn split_project_prefix(text: &str) -> (Option<String>, &str) {
    let trimmed = text.trim_start();
    let Some(after_open) = trimmed.strip_prefix("[Project:") else {
        return (None, text);
    };
    let Some(close_idx) = after_open.find(']') else {
        return (None, text);
    };
    let header = &after_open[..close_idx];
    if header.contains('\n') || header.contains('\r') {
        return (None, text);
    }
    let scope_raw = header
        .split_once('|')
        .map_or(header, |(scope, _)| scope)
        .trim();
    if scope_raw.is_empty() {
        return (None, text);
    }
    let rest = &after_open[close_idx + 1..];
    let body = rest.trim_start_matches([' ', '\t', '\r', '\n']);
    (Some(scope_raw.to_owned()), body)
}
fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let taken: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() && max_chars > 1 {
        let mut shortened: String = taken.chars().take(max_chars - 1).collect();
        shortened.push('…');
        shortened
    } else {
        taken
    }
}
fn clean_request_first_line(text: &str, max_chars: usize) -> (Option<String>, String) {
    let (scope, body) = split_project_prefix(text);
    let first_non_empty = |input: &str| -> Option<String> {
        input.lines().find_map(|line| {
            let collapsed = line.split_whitespace().collect::<Vec<_>>().join(" ");
            (!collapsed.is_empty()).then_some(collapsed)
        })
    };
    let line = first_non_empty(body)
        .or_else(|| first_non_empty(text))
        .unwrap_or_default();
    (scope, truncate_chars(&line, max_chars))
}
#[derive(Clone, Debug, Default)]
struct ThreadMetaRow {
    pinned: bool,
    promoted_scope: Option<String>,
    archived_at: Option<i64>,
    expires_at: Option<i64>,
}
struct ThreadGroup {
    row: ThreadSummaryRow,
    triggers: Vec<ThreadTriggerRow>,
    has_enabled_non_manual_trigger: bool,
    archived_at: Option<i64>,
    promoted_scope: Option<String>,
    requests: Vec<UserRequestRow>,
    tasks: Vec<TaskFlowRow>,
    helpers: Vec<HelperFlowRow>,
}
fn load_requests(
    c: &Connection,
    caps: SchemaCaps,
    cond: &str,
    p: impl Params,
) -> Db<Vec<UserRequestRow>> {
    let task_count = match (caps.has_tasks, caps.has_task_sources) {
        (true, true) => {
            "(SELECT count(DISTINCT t.id) FROM tasks t WHERE t.id IN (SELECT s.task_id FROM task_chat_sources s WHERE s.message_id=m.id) OR json_extract(t.source,'$.chat_message_id')=m.id)"
        }
        (true, false) => {
            "(SELECT count(DISTINCT t.id) FROM tasks t WHERE json_extract(t.source,'$.chat_message_id')=m.id)"
        }
        (false, _) => "0",
    };
    let helper_count = if caps.has_helpers {
        "(SELECT count(*) FROM chat_helpers h WHERE h.source_message_id=m.id)"
    } else {
        "0"
    };
    let thread_col = if caps.has_thread_id {
        "m.thread_id"
    } else {
        "NULL AS thread_id"
    };
    typed(
        c,
        &format!(
            "SELECT m.seq,m.id,{} user_seq,m.text,m.state,m.created_at,{task_count} task_count,{helper_count} helper_count,m.reply_to,{thread_col} FROM chat_messages m WHERE
            m.direction='user' {cond} ORDER BY m.seq DESC",
            user_number("m", caps.numbered)
        ),
        p,
    )
}
fn load_workers(
    c: &Connection,
    caps: SchemaCaps,
    cond: &str,
    p: impl Params,
) -> Db<Vec<WorkerFlowRow>> {
    if !caps.has_assignments || !caps.has_tasks {
        return Ok(Vec::new());
    }
    let mut list: Vec<WorkerFlowRow> = typed(
        c,
        &format!(
            "SELECT a.*,t.title task_title,t.scope,t.status task_status FROM assignments a JOIN tasks t ON
            t.id=a.task_id WHERE {cond} ORDER BY a.status IN {ACTIVE} DESC,a.updated_at DESC,a.rowid DESC"
        ),
        p,
    )?;
    if caps.direct {
        for a in &mut list {
            a.last_direct = last_direct(c, "worker", &a.id, a.session_id.as_deref())?;
        }
    }
    Ok(list)
}
fn load_helpers(
    c: &Connection,
    caps: SchemaCaps,
    cond: &str,
    p: impl Params,
) -> Db<Vec<HelperFlowRow>> {
    if !caps.has_helpers {
        return Ok(Vec::new());
    }
    let (source, join) = if caps.direct {
        (
            "coalesce(m.text,d.text)",
            "LEFT JOIN agent_direct_messages d ON h.source_message_id LIKE 'direct-%' AND d.id=substr(h.source_message_id,8)",
        )
    } else {
        ("m.text", "")
    };
    let mut list: Vec<HelperFlowRow> = typed(
        c,
        &format!(
            "SELECT h.*,{} source_user_seq,{source} source_preview,r.text result_preview
             FROM chat_helpers h LEFT JOIN chat_messages m ON m.id=h.source_message_id {join}
             LEFT JOIN chat_messages r ON r.id='report-helper-'||h.result_message_id
             WHERE {cond} ORDER BY h.created_at DESC,h.rowid DESC",
            user_number("m", caps.numbered)
        ),
        p,
    )?;
    for h in &mut list {
        if let Some(source) = h.source_preview.take() {
            h.source_preview = preview(&Value::String(source));
        }
        h.result_preview = h
            .result_preview
            .as_deref()
            .and_then(|s| clean_helper_preview(s, 160));
        if caps.direct {
            h.last_direct = last_direct(c, "helper", &h.session_id, Some(&h.session_id))?;
        }
    }
    Ok(list)
}
fn load_task_dossier(c: &Connection, caps: SchemaCaps, id: &str) -> Db<Option<TaskDossier>> {
    if !caps.has_tasks {
        return Ok(None);
    }
    let Some(row) = task_rows(c, " AND t.id=?", [id], Some(1))?.pop() else {
        return Ok(None);
    };
    let mut full = task(c, id)?;
    let assignment = if let Some(aid) = &row.assignment_id {
        load_workers(c, caps, "a.id=?", [aid.as_str()])?.pop()
    } else {
        None
    };
    let reports = if caps.has_reports && caps.has_assignments {
        let (rr_cols, rr_join, cur_expr) = if caps.has_report_revisions {
            (
                "rr.revision,rr.source_message_id",
                REPORT_JOIN,
                current_sql(),
            )
        } else {
            (
                "NULL AS revision,NULL AS source_message_id",
                "JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id",
                format!("coalesce(a.status IN {ACTIVE},0)"),
            )
        };
        typed(
            c,
            &format!(
                "SELECT r.*,{rr_cols},{cur_expr} AS current FROM reports r {rr_join} WHERE
            a.task_id=? ORDER BY r.created_at DESC,r.rowid DESC"
            ),
            [id],
        )?
    } else {
        Vec::new()
    };
    let sources_cond = if caps.has_task_sources {
        "AND (m.id IN (SELECT message_id FROM task_chat_sources WHERE task_id=?1) OR m.id=(SELECT json_extract(source,'$.chat_message_id') FROM tasks WHERE id=?1))"
    } else {
        "AND m.id=(SELECT json_extract(source,'$.chat_message_id') FROM tasks WHERE id=?1)"
    };
    let sources = load_requests(c, caps, sources_cond, [id])?;
    Ok(Some(TaskDossier {
        task: row,
        goal: s(&full, "goal").into(),
        acceptance: full["acceptance"].take(),
        source: full["source"].take(),
        assignment,
        reports,
        sources,
    }))
}
fn all_task_links(c: &Connection, caps: SchemaCaps) -> Db<HashMap<String, Vec<String>>> {
    if !caps.has_tasks {
        return Ok(HashMap::new());
    }
    let sql = if caps.has_task_sources {
        "SELECT message_id, task_id FROM (
            SELECT s.message_id AS message_id, s.task_id AS task_id FROM task_chat_sources s
            UNION
            SELECT json_extract(t.source,'$.chat_message_id') AS message_id, t.id AS task_id
            FROM tasks t WHERE typeof(json_extract(t.source,'$.chat_message_id'))='text'
        )"
    } else {
        "SELECT DISTINCT json_extract(t.source,'$.chat_message_id') AS message_id, t.id AS task_id
         FROM tasks t WHERE typeof(json_extract(t.source,'$.chat_message_id'))='text'"
    };
    let mut st = c.prepare(sql)?;
    let mut cur = st.query([])?;
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    while let Some(row) = cur.next()? {
        let mid: String = row.get(0)?;
        let tid: String = row.get(1)?;
        map.entry(mid).or_default().push(tid);
    }
    Ok(map)
}
fn all_result_links(c: &Connection, caps: SchemaCaps) -> Db<HashMap<String, Vec<(i64, i64)>>> {
    let mut parts = vec![
        "SELECT m.reply_to AS source_mid, m.seq AS seq FROM chat_messages m WHERE m.reply_to IS NOT NULL AND m.direction IN ('reply','report')",
    ];
    if caps.has_report_revisions {
        parts.push(
            "SELECT rr.source_message_id AS source_mid, m.seq AS seq FROM report_revisions rr JOIN chat_messages m ON m.report_id=rr.report_id WHERE rr.source_message_id IS NOT NULL AND m.direction IN ('reply','report')",
        );
    }
    if caps.has_helpers {
        parts.push(
            "SELECT h.source_message_id AS source_mid, m.seq AS seq FROM chat_helpers h JOIN chat_messages m ON m.report_id='helper-'||h.result_message_id WHERE h.result_message_id IS NOT NULL AND m.direction IN ('reply','report')",
        );
    }
    let sql = format!(
        "WITH links AS ({})
         SELECT l.source_mid, m.seq, m.created_at
         FROM links l
         JOIN chat_messages m ON m.seq=l.seq
         WHERE m.direction='reply' OR (
             m.direction='report' AND NOT EXISTS (
                 SELECT 1 FROM chat_messages x
                 WHERE x.direction='reply' AND (x.report_id=m.report_id OR x.reply_to=m.id)
             )
         )",
        parts.join(" UNION ")
    );
    let mut st = c.prepare(&sql)?;
    let mut cur = st.query([])?;
    let mut map: HashMap<String, Vec<(i64, i64)>> = HashMap::new();
    while let Some(row) = cur.next()? {
        let source_mid: String = row.get(0)?;
        let seq: i64 = row.get(1)?;
        let created_at: i64 = row.get(2)?;
        map.entry(source_mid).or_default().push((seq, created_at));
    }
    Ok(map)
}
fn load_thread_meta_map(c: &Connection, caps: SchemaCaps) -> Db<HashMap<String, ThreadMetaRow>> {
    if !caps.has_thread_meta {
        return Ok(HashMap::new());
    }
    let mut st = c.prepare(
        "SELECT thread_id, pinned, promoted_scope, archived_at, expires_at FROM thread_meta",
    )?;
    let mut cur = st.query([])?;
    let mut map = HashMap::new();
    while let Some(row) = cur.next()? {
        let raw_tid: String = row.get(0)?;
        let tid = normalize_meta_thread_id(&raw_tid);
        let pinned: i64 = row.get(1)?;
        let promoted_scope: Option<String> = row.get(2)?;
        let archived_at: Option<i64> = row.get(3)?;
        let expires_at: Option<i64> = row.get(4)?;
        let meta_row = ThreadMetaRow {
            pinned: pinned != 0,
            promoted_scope: promoted_scope
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty()),
            archived_at,
            expires_at,
        };
        if raw_tid == tid || !map.contains_key(&tid) {
            map.insert(tid, meta_row);
        }
    }
    Ok(map)
}
fn load_triggers_map(
    c: &Connection,
    caps: SchemaCaps,
) -> Db<HashMap<String, Vec<ThreadTriggerRow>>> {
    if !caps.has_triggers {
        return Ok(HashMap::new());
    }
    let mut st = c.prepare(
        "SELECT thread_id, id, kind, label, spec_json, enabled, next_run_at, last_fired_at, last_status
         FROM triggers WHERE thread_id IS NOT NULL ORDER BY created_at ASC, id ASC",
    )?;
    let mut cur = st.query([])?;
    let mut map: HashMap<String, Vec<ThreadTriggerRow>> = HashMap::new();
    while let Some(row) = cur.next()? {
        let raw_tid: String = row.get(0)?;
        let tid = normalize_meta_thread_id(&raw_tid);
        let enabled: i64 = row.get(5)?;
        map.entry(tid).or_default().push(ThreadTriggerRow {
            id: row.get(1)?,
            kind: row.get(2)?,
            label: row.get(3)?,
            spec_json: row.get(4)?,
            enabled: enabled != 0,
            next_run_at: row.get(6)?,
            last_fired_at: row.get(7)?,
            last_status: row.get(8)?,
        });
    }
    Ok(map)
}
fn build_thread_groups(c: &Connection, caps: SchemaCaps) -> Db<Vec<ThreadGroup>> {
    let mut all_requests = load_requests(c, caps, "", [])?;
    all_requests.reverse();
    if all_requests.is_empty() {
        return Ok(Vec::new());
    }
    let all_tasks = if caps.has_tasks {
        task_rows(c, "", [], None)?
    } else {
        Vec::new()
    };
    let mut task_rank: HashMap<String, usize> = HashMap::with_capacity(all_tasks.len());
    let mut tasks_by_id: HashMap<String, TaskFlowRow> = HashMap::with_capacity(all_tasks.len());
    for (idx, task) in all_tasks.into_iter().enumerate() {
        task_rank.insert(task.id.clone(), idx);
        tasks_by_id.insert(task.id.clone(), task);
    }
    let mut req_task_ids = all_task_links(c, caps)?;
    for tids in req_task_ids.values_mut() {
        tids.retain(|id| task_rank.contains_key(id));
        tids.sort_by_key(|id| task_rank[id]);
        tids.dedup();
    }

    let all_helpers = load_helpers(c, caps, "1", [])?;
    let mut helper_recency: HashMap<String, usize> = HashMap::with_capacity(all_helpers.len());
    let mut helpers_by_sid: HashMap<String, HelperFlowRow> =
        HashMap::with_capacity(all_helpers.len());
    let mut req_helper_sids: HashMap<String, Vec<String>> = HashMap::new();
    // all_helpers is sorted newest-first (created_at DESC, rowid DESC).
    for (idx, helper) in all_helpers.iter().enumerate() {
        helper_recency.insert(helper.session_id.clone(), idx);
    }
    // Populate req_helper_sids oldest-first so bucket naming uses the first helper dispatched.
    for helper in all_helpers.into_iter().rev() {
        req_helper_sids
            .entry(helper.source_message_id.clone())
            .or_default()
            .push(helper.session_id.clone());
        helpers_by_sid.insert(helper.session_id.clone(), helper);
    }
    if caps.direct && caps.has_helpers {
        let mut st = c.prepare(
            "SELECT id, session_id FROM agent_direct_messages WHERE target_kind='helper' AND session_id IS NOT NULL",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let mid: String = row.get(0)?;
            let sid: String = row.get(1)?;
            if helpers_by_sid.contains_key(&sid) {
                let entry = req_helper_sids.entry(mid).or_default();
                if !entry.contains(&sid) {
                    entry.push(sid);
                }
            }
        }
    }

    let req_results = all_result_links(c, caps)?;
    let mut task_reports: HashMap<String, Vec<(String, i64)>> = HashMap::new();
    if caps.has_reports && caps.has_assignments {
        let mut st = c.prepare(
            "SELECT a.task_id, r.id, r.created_at FROM reports r JOIN assignments a ON a.id=r.assignment_id",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let tid: String = row.get(0)?;
            let rid: String = row.get(1)?;
            let ts: i64 = row.get(2)?;
            task_reports.entry(tid).or_default().push((rid, ts));
        }
    }
    let mut helper_result_by_reply: HashMap<String, Vec<(String, i64)>> = HashMap::new();
    let mut helper_result_by_rid: HashMap<String, (String, i64)> = HashMap::new();
    {
        let mut st = c.prepare(
            "SELECT id, reply_to, report_id, created_at FROM chat_messages WHERE direction='report' AND kind='helper_result'",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let id: String = row.get(0)?;
            let reply_to: Option<String> = row.get(1)?;
            let report_id: Option<String> = row.get(2)?;
            let ts: i64 = row.get(3)?;
            if let Some(parent) = reply_to {
                helper_result_by_reply
                    .entry(parent)
                    .or_default()
                    .push((id.clone(), ts));
            }
            if let Some(rid) = report_id {
                helper_result_by_rid.insert(rid, (id, ts));
            }
        }
    }
    let meta_map = load_thread_meta_map(c, caps)?;
    let triggers_map = load_triggers_map(c, caps)?;
    let ttl_ms = adhoc_retention_ttl_ms();

    let mut req_to_bucket: HashMap<String, String> = HashMap::new();
    let mut bucket_order: Vec<String> = Vec::new();
    let mut bucket_reqs: HashMap<String, Vec<UserRequestRow>> = HashMap::new();

    for req in all_requests {
        let bucket_id = if let Some(tid) = req
            .thread_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            normalize_thread_id(tid)
        } else if let Some(parent_bucket) = req
            .reply_to
            .as_deref()
            .and_then(|parent_id| req_to_bucket.get(parent_id))
        {
            parent_bucket.clone()
        } else {
            let tids = req_task_ids.get(&req.id).map(Vec::as_slice).unwrap_or(&[]);
            if tids.len() == 1 {
                format!("task:{}", tids[0])
            } else if tids.len() >= 2 {
                format!("req:{}", req.id)
            } else if let Some(first_sid) =
                req_helper_sids.get(&req.id).and_then(|sids| sids.first())
            {
                format!("helper:{first_sid}")
            } else {
                format!("req:{}", req.id)
            }
        };
        req_to_bucket.insert(req.id.clone(), bucket_id.clone());
        let entry = bucket_reqs.entry(bucket_id.clone()).or_insert_with(|| {
            bucket_order.push(bucket_id);
            Vec::new()
        });
        entry.push(req);
    }

    let mut groups = Vec::with_capacity(bucket_order.len());
    for id in bucket_order {
        let requests = bucket_reqs.remove(&id).unwrap_or_default();
        if requests.is_empty() {
            continue;
        }
        let mut seen_tids: HashSet<String> = HashSet::new();
        let mut seen_sids: HashSet<String> = HashSet::new();
        let mut seen_report_ids: HashSet<String> = HashSet::new();
        let mut updated_at = i64::MIN;

        for req in &requests {
            if req.created_at > updated_at {
                updated_at = req.created_at;
            }
            if let Some(tids) = req_task_ids.get(&req.id) {
                for tid in tids {
                    seen_tids.insert(tid.clone());
                }
            }
            if let Some(sids) = req_helper_sids.get(&req.id) {
                for sid in sids {
                    seen_sids.insert(sid.clone());
                }
            }
            if let Some(res_list) = req_results.get(&req.id) {
                for &(_, created_at) in res_list {
                    if created_at > updated_at {
                        updated_at = created_at;
                    }
                }
            }
            if let Some(hres) = helper_result_by_reply.get(&req.id) {
                for (mid, ts) in hres {
                    seen_report_ids.insert(mid.clone());
                    if *ts > updated_at {
                        updated_at = *ts;
                    }
                }
            }
        }
        if let Some(tid) = id.strip_prefix("task:")
            && tasks_by_id.contains_key(tid)
        {
            seen_tids.insert(tid.to_owned());
        }
        if let Some(sid) = id.strip_prefix("helper:")
            && helpers_by_sid.contains_key(sid)
        {
            seen_sids.insert(sid.to_owned());
        }

        let mut task_ids: Vec<String> = seen_tids.into_iter().collect();
        task_ids.sort_by_key(|tid| task_rank[tid]);
        let tasks: Vec<TaskFlowRow> = task_ids
            .iter()
            .filter_map(|tid| tasks_by_id.get(tid).cloned())
            .collect();
        for t in &tasks {
            if t.updated_at > updated_at {
                updated_at = t.updated_at;
            }
            if let Some(reps) = task_reports.get(&t.id) {
                for (rid, ts) in reps {
                    seen_report_ids.insert(rid.clone());
                    if *ts > updated_at {
                        updated_at = *ts;
                    }
                }
            }
        }

        let mut helper_sids: Vec<String> = seen_sids.into_iter().collect();
        // Sort newest-first so primary_helper_session_id always reflects the latest Helper in the Thread.
        helper_sids.sort_by_key(|sid| helper_recency[sid]);
        let helpers: Vec<HelperFlowRow> = helper_sids
            .iter()
            .filter_map(|sid| helpers_by_sid.get(sid).cloned())
            .collect();
        for h in &helpers {
            if h.created_at > updated_at {
                updated_at = h.created_at;
            }
            if let Some(rmid) = h.result_message_id.as_deref()
                && let Some((mid, ts)) = helper_result_by_rid.get(&format!("helper-{rmid}"))
            {
                seen_report_ids.insert(mid.clone());
                if *ts > updated_at {
                    updated_at = *ts;
                }
            }
        }

        let primary_task = id
            .strip_prefix("task:")
            .and_then(|tid| tasks.iter().find(|t| t.id == tid))
            .or_else(|| tasks.first());
        let primary_helper = helpers.first();

        let meta = meta_map.get(&id);
        let pinned = meta.is_some_and(|m| m.pinned);
        let promoted_scope = meta.and_then(|m| m.promoted_scope.clone());
        let archived_at = meta.and_then(|m| m.archived_at);

        let first_req = &requests[0];
        let latest_req = requests.last().unwrap();
        let (_, clean_first_line) = clean_request_first_line(&first_req.text, 96);
        let parsed_scope = requests
            .iter()
            .rev()
            .find_map(|r| split_project_prefix(&r.text).0);

        let kind = if !tasks.is_empty()
            || promoted_scope.is_some()
            || parsed_scope.is_some()
            || id.starts_with("task:")
        {
            ThreadKind::Project
        } else {
            ThreadKind::Adhoc
        };

        let scope = promoted_scope
            .clone()
            .or_else(|| primary_task.and_then(|t| (!t.scope.is_empty()).then(|| t.scope.clone())))
            .or_else(|| parsed_scope.clone());

        let title = if id.starts_with("task:") {
            if let Some(task) = primary_task {
                if is_named_scope(&task.scope)
                    && task.title != task.scope
                    && !task.title.starts_with(&format!("{} · ", task.scope))
                {
                    format!("{} · {}", task.scope, task.title)
                } else {
                    task.title.clone()
                }
            } else if let Some(s) = parsed_scope.as_deref().filter(|s| is_named_scope(s)) {
                format!("{s} · {clean_first_line}")
            } else {
                clean_first_line
            }
        } else if !tasks.is_empty() {
            let unified_scope = tasks.first().and_then(|first| {
                let s = first.scope.as_str();
                (is_named_scope(s) && tasks.iter().all(|t| t.scope == s)).then_some(s)
            });
            if let Some(s) = unified_scope {
                format!("{s} · {clean_first_line}")
            } else {
                clean_first_line
            }
        } else if promoted_scope.is_some() {
            if let Some(s) = promoted_scope.as_deref().filter(|s| is_named_scope(s)) {
                format!("{s} · {clean_first_line}")
            } else {
                clean_first_line
            }
        } else if let Some(s) = parsed_scope.as_deref().filter(|s| is_named_scope(s)) {
            format!("{s} · {clean_first_line}")
        } else if let Some(helper) = primary_helper
            && !helper.member.trim().is_empty()
        {
            format!("{} · {clean_first_line}", helper.member.trim())
        } else {
            clean_first_line
        };

        let has_active_req = requests
            .iter()
            .any(|r| matches!(r.state.as_str(), "pending" | "claimed" | "unknown"));
        let latest_req_active =
            matches!(latest_req.state.as_str(), "pending" | "claimed" | "unknown");
        let has_running_worker = tasks.iter().any(|t| {
            !matches!(
                t.status.as_str(),
                "done" | "cancelled" | "review" | "backlog"
            ) && matches!(
                t.assignment_status.as_deref(),
                Some("pending" | "bound" | "dispatched")
            )
        });
        let has_running_helper = helpers.iter().any(|h| h.state == "dispatched");
        let active = has_active_req || has_running_worker || has_running_helper;

        let any_task_blocked = tasks.iter().any(|t| {
            !matches!(t.status.as_str(), "done" | "cancelled")
                && t.blocked_reason.as_deref().is_some_and(|r| !r.is_empty())
        });
        let any_task_review = tasks.iter().any(|t| t.status == "review");
        let any_worker_attention = tasks.iter().any(|t| {
            !matches!(t.status.as_str(), "done" | "cancelled")
                && matches!(t.assignment_status.as_deref(), Some("unknown" | "waiting"))
        });
        let any_helper_unknown = helpers.iter().any(|h| h.state == "unknown");
        let any_req_unknown = requests.iter().any(|r| r.state == "unknown");
        let needs_you = any_req_unknown
            || any_task_blocked
            || any_task_review
            || any_worker_attention
            || any_helper_unknown;

        let status = if latest_req_active {
            latest_req.state.clone()
        } else if !tasks.is_empty() {
            if any_task_blocked {
                "blocked".to_owned()
            } else if any_task_review {
                "review".to_owned()
            } else if let Some(task) = primary_task {
                task.status.clone()
            } else {
                latest_req.state.clone()
            }
        } else if let Some(helper) = primary_helper {
            helper.state.clone()
        } else {
            latest_req.state.clone()
        };

        let db_triggers = triggers_map.get(&id).cloned().unwrap_or_default();
        let has_enabled_non_manual_trigger = db_triggers
            .iter()
            .any(|tr| tr.enabled && tr.kind != "manual");
        let triggers = if !db_triggers.is_empty() {
            db_triggers
        } else {
            vec![ThreadTriggerRow {
                id: "manual".into(),
                kind: "manual".into(),
                label: "Manual (on-demand)".into(),
                spec_json: "{}".into(),
                enabled: true,
                next_run_at: None,
                last_fired_at: Some(latest_req.created_at),
                last_status: Some(latest_req.state.clone()),
            }]
        };
        let trigger_kind = triggers
            .iter()
            .find(|tr| tr.enabled)
            .or_else(|| triggers.first())
            .map_or_else(|| "manual".to_owned(), |tr| tr.kind.clone());
        let trigger_count = triggers.len() as i64;

        let protected_from_expiry = kind == ThreadKind::Project
            || pinned
            || active
            || needs_you
            || has_enabled_non_manual_trigger;
        let expires_at = if protected_from_expiry || ttl_ms <= 0 {
            None
        } else {
            meta.and_then(|m| m.expires_at)
                .or_else(|| Some(updated_at.saturating_add(ttl_ms)))
        };

        let primary_task_id = primary_task.map(|t| t.id.clone());
        let primary_worker_id = primary_task.and_then(|t| t.assignment_id.clone());
        let primary_worker_session_id = primary_task.and_then(|t| t.session_id.clone());
        let primary_helper_session_id = primary_helper.map(|h| h.session_id.clone());
        let executor_label =
            if primary_worker_id.is_some() || tasks.iter().any(|t| t.assignment_id.is_some()) {
                "Worker".to_owned()
            } else if primary_helper_session_id.is_some() {
                "Helper·mem".to_owned()
            } else {
                "Direct".to_owned()
            };

        let request_ids: Vec<String> = requests.iter().map(|r| r.id.clone()).collect();
        let row = ThreadSummaryRow {
            id,
            kind,
            title,
            scope,
            status,
            needs_you,
            active,
            pinned,
            expires_at,
            trigger_kind,
            trigger_count,
            run_count: requests.len(),
            report_count: seen_report_ids.len(),
            latest_request_id: latest_req.id.clone(),
            first_user_seq: first_req.user_seq,
            last_user_seq: latest_req.user_seq,
            primary_task_id,
            primary_worker_id,
            primary_worker_session_id,
            primary_helper_session_id,
            executor_label,
            updated_at,
            request_ids,
        };
        groups.push(ThreadGroup {
            row,
            triggers,
            has_enabled_non_manual_trigger,
            archived_at,
            promoted_scope,
            requests,
            tasks,
            helpers,
        });
    }

    groups.sort_by(|a, b| {
        b.row
            .active
            .cmp(&a.row.active)
            .then_with(|| b.row.needs_you.cmp(&a.row.needs_you))
            .then_with(|| b.row.updated_at.cmp(&a.row.updated_at))
            .then_with(|| b.row.last_user_seq.cmp(&a.row.last_user_seq))
            .then_with(|| a.row.id.cmp(&b.row.id))
    });
    Ok(groups)
}
struct ChatMsgLite {
    id: String,
    text: String,
    reply_to: Option<String>,
    task_id: Option<String>,
    report_id: Option<String>,
    created_at: i64,
}
fn build_workflow_runs(
    c: &Connection,
    caps: SchemaCaps,
    group: &ThreadGroup,
) -> Db<Vec<WorkflowRunRow>> {
    if group.requests.is_empty() {
        return Ok(Vec::new());
    }
    let req_ids_json = serde_json::to_string(&group.row.request_ids)?;
    let task_ids: Vec<String> = group.tasks.iter().map(|t| t.id.clone()).collect();
    let task_ids_json = serde_json::to_string(&task_ids)?;
    let tasks_by_id: HashMap<&str, &TaskFlowRow> =
        group.tasks.iter().map(|t| (t.id.as_str(), t)).collect();

    let mut claim_turns: HashMap<String, Option<String>> = HashMap::new();
    {
        let mut st = c.prepare(
            "SELECT id, claim_turn FROM chat_messages WHERE id IN (SELECT value FROM json_each(?1))",
        )?;
        let mut cur = st.query([&req_ids_json])?;
        while let Some(row) = cur.next()? {
            let id: String = row.get(0)?;
            let turn: Option<String> = row.get(1)?;
            claim_turns.insert(id, turn.filter(|t| !t.trim().is_empty()));
        }
    }

    let mut req_created_tasks: HashMap<String, Vec<String>> = HashMap::new();
    let mut req_touched_tasks: HashMap<String, Vec<String>> = HashMap::new();
    if caps.has_tasks && !task_ids.is_empty() {
        let mut st = c.prepare(
            "SELECT id, json_extract(source,'$.chat_message_id') FROM tasks
             WHERE id IN (SELECT value FROM json_each(?1))
               AND typeof(json_extract(source,'$.chat_message_id'))='text'",
        )?;
        let mut cur = st.query([&task_ids_json])?;
        while let Some(row) = cur.next()? {
            let tid: String = row.get(0)?;
            let mid: String = row.get(1)?;
            req_created_tasks
                .entry(mid.clone())
                .or_default()
                .push(tid.clone());
            req_touched_tasks.entry(mid).or_default().push(tid);
        }
        if caps.has_task_sources {
            let mut st = c.prepare(
                "SELECT task_id, message_id FROM task_chat_sources
                 WHERE task_id IN (SELECT value FROM json_each(?1))",
            )?;
            let mut cur = st.query([&task_ids_json])?;
            while let Some(row) = cur.next()? {
                let tid: String = row.get(0)?;
                let mid: String = row.get(1)?;
                let entry = req_touched_tasks.entry(mid).or_default();
                if !entry.contains(&tid) {
                    entry.push(tid);
                }
            }
        }
    }

    let mut assignments_by_id: HashMap<String, WorkerFlowRow> = HashMap::new();
    let mut assignment_order: Vec<String> = Vec::new();
    let mut assignment_source_mid: HashMap<String, String> = HashMap::new();
    let mut send_effect_aids_by_mid: HashMap<String, Vec<String>> = HashMap::new();
    let mut attributed_aids: HashSet<String> = HashSet::new();
    if caps.has_assignments && caps.has_tasks && !task_ids.is_empty() {
        let mut list = load_workers(
            c,
            caps,
            "a.task_id IN (SELECT value FROM json_each(?1))",
            [&task_ids_json],
        )?;
        list.sort_by_key(|a| (a.created_at, a.id.clone()));
        for a in list {
            assignment_order.push(a.id.clone());
            assignments_by_id.insert(a.id.clone(), a);
        }
        {
            let mut st = c.prepare(
                "SELECT id, json_extract(source,'$.chat_message_id') FROM assignments
                 WHERE task_id IN (SELECT value FROM json_each(?1))
                   AND typeof(json_extract(source,'$.chat_message_id'))='text'",
            )?;
            let mut cur = st.query([&task_ids_json])?;
            while let Some(row) = cur.next()? {
                let aid: String = row.get(0)?;
                let mid: String = row.get(1)?;
                attributed_aids.insert(aid.clone());
                assignment_source_mid.insert(aid, mid);
            }
        }
        if has_table(c, "effects")? {
            let mut st = c.prepare(
                "SELECT assignment_id, json_extract(payload,'$.source.chat_message_id')
                 FROM effects
                 WHERE kind='send'
                   AND assignment_id IN (SELECT id FROM assignments WHERE task_id IN (SELECT value FROM json_each(?1)))
                   AND typeof(json_extract(payload,'$.source.chat_message_id'))='text'",
            )?;
            let mut cur = st.query([&task_ids_json])?;
            while let Some(row) = cur.next()? {
                let aid: String = row.get(0)?;
                let mid: String = row.get(1)?;
                attributed_aids.insert(aid.clone());
                let entry = send_effect_aids_by_mid.entry(mid).or_default();
                if !entry.contains(&aid) {
                    entry.push(aid);
                }
            }
        }
    }

    let mut thread_reports: Vec<(String, ReportRow)> = Vec::new();
    if caps.has_reports && caps.has_assignments && caps.has_tasks && !task_ids.is_empty() {
        let (rr_cols, rr_join, cur_expr) = if caps.has_report_revisions {
            (
                "rr.revision,rr.source_message_id",
                REPORT_JOIN,
                current_sql(),
            )
        } else {
            (
                "NULL AS revision,NULL AS source_message_id",
                "JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id",
                format!("coalesce(a.status IN {ACTIVE},0)"),
            )
        };
        let sql = format!(
            "SELECT a.task_id _task_id,r.*,{rr_cols},{cur_expr} AS current FROM reports r {rr_join}
             WHERE a.task_id IN (SELECT value FROM json_each(?1))
             ORDER BY r.created_at ASC,r.rowid ASC"
        );
        for mut val in rows(c, &sql, [&task_ids_json])? {
            let tid = val
                .as_object_mut()
                .and_then(|o| o.remove("_task_id"))
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default();
            let rep: ReportRow = serde_json::from_value(val)?;
            thread_reports.push((tid, rep));
        }
    }

    let mut direct_helper_by_req: HashMap<String, Vec<String>> = HashMap::new();
    if caps.direct && caps.has_helpers {
        let mut st = c.prepare(
            "SELECT id, session_id FROM agent_direct_messages
             WHERE target_kind='helper' AND session_id IS NOT NULL
               AND id IN (SELECT value FROM json_each(?1))",
        )?;
        let mut cur = st.query([&req_ids_json])?;
        while let Some(row) = cur.next()? {
            let mid: String = row.get(0)?;
            let sid: String = row.get(1)?;
            let entry = direct_helper_by_req.entry(mid).or_default();
            if !entry.contains(&sid) {
                entry.push(sid);
            }
        }
    }

    let helper_rids: Vec<String> = group
        .helpers
        .iter()
        .filter_map(|h| {
            h.result_message_id
                .as_deref()
                .map(|r| format!("helper-{r}"))
        })
        .collect();
    let helper_rids_json = serde_json::to_string(&helper_rids)?;
    let mut helper_result_msgs: Vec<ChatMsgLite> = Vec::new();
    {
        let mut st = c.prepare(
            "SELECT id, text, reply_to, task_id, report_id, created_at FROM chat_messages
             WHERE direction='report' AND kind='helper_result'
               AND (reply_to IN (SELECT value FROM json_each(?1))
                    OR report_id IN (SELECT value FROM json_each(?2)))
             ORDER BY seq ASC",
        )?;
        let mut cur = st.query([&req_ids_json, &helper_rids_json])?;
        while let Some(row) = cur.next()? {
            helper_result_msgs.push(ChatMsgLite {
                id: row.get(0)?,
                text: row.get(1)?,
                reply_to: row.get(2)?,
                task_id: row.get(3)?,
                report_id: row.get(4)?,
                created_at: row.get(5)?,
            });
        }
    }

    let mut all_thread_report_ids: Vec<String> =
        thread_reports.iter().map(|(_, r)| r.id.clone()).collect();
    all_thread_report_ids.extend(helper_rids.iter().cloned());
    for msg in &helper_result_msgs {
        if let Some(rid) = &msg.report_id
            && !all_thread_report_ids.contains(rid)
        {
            all_thread_report_ids.push(rid.clone());
        }
    }
    let all_rids_json = serde_json::to_string(&all_thread_report_ids)?;
    let mut reply_msgs: Vec<ChatMsgLite> = Vec::new();
    {
        let mut st = c.prepare(
            "SELECT id, text, reply_to, task_id, report_id, created_at FROM chat_messages
             WHERE direction='reply'
               AND (reply_to IN (SELECT value FROM json_each(?1))
                    OR report_id IN (SELECT value FROM json_each(?2)))
             ORDER BY seq ASC",
        )?;
        let mut cur = st.query([&req_ids_json, &all_rids_json])?;
        while let Some(row) = cur.next()? {
            reply_msgs.push(ChatMsgLite {
                id: row.get(0)?,
                text: row.get(1)?,
                reply_to: row.get(2)?,
                task_id: row.get(3)?,
                report_id: row.get(4)?,
                created_at: row.get(5)?,
            });
        }
    }

    let mut helpers_chrono = group.helpers.clone();
    helpers_chrono.reverse();

    struct RunDraft<'a> {
        req: &'a UserRequestRow,
        run_aids: Vec<String>,
        run_helpers: Vec<HelperFlowRow>,
        run_reports: Vec<(String, ReportRow)>,
        run_helper_results: Vec<usize>,
        run_replies: Vec<usize>,
    }
    let mut drafts: Vec<RunDraft<'_>> = Vec::with_capacity(group.requests.len());
    let mut used_unattributed_aids: HashSet<String> = HashSet::new();
    let mut used_report_ids: HashSet<String> = HashSet::new();
    let mut used_helper_result_idxs: HashSet<usize> = HashSet::new();
    let mut report_owner_run: HashMap<String, usize> = HashMap::new();
    let mut req_id_to_run_idx: HashMap<&str, usize> = HashMap::new();

    for (idx, req) in group.requests.iter().enumerate() {
        req_id_to_run_idx.insert(req.id.as_str(), idx);
        let mut aid_set: HashSet<String> = HashSet::new();
        for aid in &assignment_order {
            if assignment_source_mid.get(aid).map(String::as_str) == Some(req.id.as_str()) {
                aid_set.insert(aid.clone());
            }
        }
        if let Some(aids) = send_effect_aids_by_mid.get(&req.id) {
            for aid in aids {
                aid_set.insert(aid.clone());
            }
        }
        if let Some(touched_tids) = req_touched_tasks.get(&req.id) {
            for aid in &assignment_order {
                if !attributed_aids.contains(aid)
                    && !used_unattributed_aids.contains(aid)
                    && let Some(a) = assignments_by_id.get(aid)
                    && touched_tids.contains(&a.task_id)
                {
                    used_unattributed_aids.insert(aid.clone());
                    aid_set.insert(aid.clone());
                }
            }
        }

        let mut run_reports: Vec<(String, ReportRow)> = Vec::new();
        for (tid, rep) in &thread_reports {
            if used_report_ids.contains(&rep.id) {
                continue;
            }
            let matches_req = rep.source_message_id.as_deref() == Some(req.id.as_str());
            let matches_unattributed =
                rep.source_message_id.is_none() && aid_set.contains(&rep.assignment_id);
            if matches_req || matches_unattributed {
                used_report_ids.insert(rep.id.clone());
                aid_set.insert(rep.assignment_id.clone());
                report_owner_run.insert(rep.id.clone(), idx);
                run_reports.push((tid.clone(), rep.clone()));
            }
        }

        let run_aids: Vec<String> = assignment_order
            .iter()
            .filter(|aid| aid_set.contains(*aid))
            .cloned()
            .collect();

        let mut run_helpers: Vec<HelperFlowRow> = Vec::new();
        let direct_sids = direct_helper_by_req.get(&req.id);
        for h in &helpers_chrono {
            if (h.source_message_id == req.id
                || direct_sids.is_some_and(|sids| sids.contains(&h.session_id)))
                && !run_helpers.iter().any(|x| x.session_id == h.session_id)
            {
                run_helpers.push(h.clone());
            }
        }
        let run_helper_rids: HashSet<String> = run_helpers
            .iter()
            .filter_map(|h| {
                h.result_message_id
                    .as_deref()
                    .map(|r| format!("helper-{r}"))
            })
            .collect();
        let mut run_helper_results: Vec<usize> = Vec::new();
        for (hidx, msg) in helper_result_msgs.iter().enumerate() {
            if used_helper_result_idxs.contains(&hidx) {
                continue;
            }
            let matches_parent = msg.reply_to.as_deref() == Some(req.id.as_str());
            let matches_rid = msg
                .report_id
                .as_deref()
                .is_some_and(|rid| run_helper_rids.contains(rid));
            if matches_parent || matches_rid {
                used_helper_result_idxs.insert(hidx);
                if let Some(rid) = &msg.report_id {
                    report_owner_run.insert(rid.clone(), idx);
                }
                run_helper_results.push(hidx);
            }
        }

        drafts.push(RunDraft {
            req,
            run_aids,
            run_helpers,
            run_reports,
            run_helper_results,
            run_replies: Vec::new(),
        });
    }

    // Pass 2: assign every public reply to its owning Run once.
    for (ridx, reply) in reply_msgs.iter().enumerate() {
        let owner = reply
            .report_id
            .as_deref()
            .and_then(|rid| report_owner_run.get(rid).copied())
            .or_else(|| {
                reply
                    .reply_to
                    .as_deref()
                    .and_then(|mid| req_id_to_run_idx.get(mid).copied())
            });
        if let Some(run_idx) = owner {
            drafts[run_idx].run_replies.push(ridx);
        }
    }

    let mut runs = Vec::with_capacity(drafts.len());
    for (idx, draft) in drafts.into_iter().enumerate() {
        let run_seq = idx + 1;
        let req = draft.req;
        let mut steps: Vec<WorkflowStepRow> = Vec::new();

        // 1. Trigger (always present)
        let (req_scope, clean_req) = clean_request_first_line(&req.text, 120);
        steps.push(WorkflowStepRow {
            id: format!("run-{run_seq}-trigger-{}", req.id),
            stage: StepStage::Trigger,
            status: "done".into(),
            title: format!("User #U{}", req.user_seq),
            summary: clean_req,
            target_kind: "chat".into(),
            target_ref: Some(req.id.clone()),
            secondary_ref: None,
            timestamp_ms: Some(req.created_at),
            duration_ms: None,
            badge: None,
            detail_text: Some(req.text.clone()),
        });

        // 2. Route (always present for active states, or when claim_turn exists / handled)
        let claim_turn = claim_turns.get(&req.id).cloned().flatten();
        if claim_turn.is_some()
            || matches!(
                req.state.as_str(),
                "pending" | "claimed" | "unknown" | "handled"
            )
        {
            let route_status = match req.state.as_str() {
                "claimed" => "running",
                "pending" => "pending",
                "unknown" => "unknown",
                _ => "done",
            };
            let scope_label = group
                .row
                .scope
                .as_deref()
                .or(req_scope.as_deref())
                .unwrap_or("project");
            let created_tasks = req_created_tasks.get(&req.id).map_or(0, Vec::len);
            let touched_tasks = req_touched_tasks.get(&req.id).map_or(0, Vec::len);
            let route_summary = if !draft.run_aids.is_empty() {
                if draft.run_aids.len() == 1 {
                    format!("Classified Project ({scope_label}) · dispatched Worker")
                } else {
                    format!(
                        "Classified Project ({scope_label}) · dispatched {} Workers",
                        draft.run_aids.len()
                    )
                }
            } else if !draft.run_helpers.is_empty() {
                let members = draft
                    .run_helpers
                    .iter()
                    .map(|h| h.member.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("Classified Ad-hoc · dispatched Helper ({members})")
            } else if created_tasks > 0 {
                format!("Classified Project ({scope_label}) · created task")
            } else if touched_tasks > 0 {
                format!("Updated task ({scope_label})")
            } else if req.state == "claimed" {
                "Router routing…".into()
            } else if req.state == "pending" {
                "Queued for Router…".into()
            } else if req.state == "unknown" {
                "Delivery unconfirmed — check status".into()
            } else {
                "Classified & responded directly".into()
            };
            steps.push(WorkflowStepRow {
                id: format!("run-{run_seq}-route-{}", req.id),
                stage: StepStage::Route,
                status: route_status.into(),
                title: "Router".into(),
                summary: route_summary,
                target_kind: "router".into(),
                target_ref: claim_turn.clone(),
                secondary_ref: None,
                timestamp_ms: Some(req.created_at),
                duration_ms: None,
                badge: (req.state == "claimed").then(|| "live".into()),
                detail_text: claim_turn.as_ref().map(|t| format!("Router turn: {t}")),
            });
        }

        // 3. Execute (Worker assignments and/or Helpers)
        for aid in &draft.run_aids {
            let Some(a) = assignments_by_id.get(aid) else {
                continue;
            };
            let short_id: String = a.id.chars().take(6).collect();
            let has_terminal_report = draft.run_reports.iter().any(|(_, r)| {
                r.assignment_id == a.id && matches!(r.kind.as_str(), "ready" | "completed")
            });
            let worker_step_status = match a.status.as_str() {
                "ended" => "done",
                "failed" | "cancelled" => "failed",
                "unknown" => "unknown",
                "waiting" => "blocked",
                _ if matches!(a.task_status.as_str(), "done" | "review") || has_terminal_report => {
                    "done"
                }
                _ if a.task_status == "cancelled" => "failed",
                _ => "running",
            };
            let duration_ms = (!active(&a.status) && a.updated_at >= a.created_at)
                .then_some((a.updated_at - a.created_at) as u64);
            steps.push(WorkflowStepRow {
                id: format!("run-{run_seq}-worker-{}", a.id),
                stage: StepStage::Execute,
                status: worker_step_status.into(),
                title: format!("Worker #{short_id}"),
                summary: format!("{} · {}", a.worker_profile, a.task_title),
                target_kind: "worker".into(),
                target_ref: a.session_id.clone(),
                secondary_ref: Some(a.id.clone()),
                timestamp_ms: Some(a.created_at),
                duration_ms,
                badge: Some(a.status.clone()),
                detail_text: (!a.prompt.trim().is_empty()).then(|| a.prompt.clone()),
            });
        }
        for h in &draft.run_helpers {
            let helper_status = match h.state.as_str() {
                "dispatched" => "running",
                "unknown" => "unknown",
                _ => "done",
            };
            let summary = h
                .result_preview
                .clone()
                .or_else(|| h.source_preview.clone())
                .unwrap_or_else(|| format!("Helper session {}", truncate_chars(&h.session_id, 12)));
            steps.push(WorkflowStepRow {
                id: format!("run-{run_seq}-helper-{}", h.session_id),
                stage: StepStage::Execute,
                status: helper_status.into(),
                title: format!("Helper·mem ({})", h.member),
                summary,
                target_kind: "helper".into(),
                target_ref: Some(h.session_id.clone()),
                secondary_ref: Some(h.member.clone()),
                timestamp_ms: Some(h.created_at),
                duration_ms: None,
                badge: Some(h.state.clone()),
                detail_text: h.result_preview.clone(),
            });
        }

        // 4. Report (Worker Reports and/or Helper Results)
        for (tid, r) in &draft.run_reports {
            let rep_status = match r.kind.as_str() {
                "blocked" => "blocked",
                "failed" => "failed",
                "waiting" | "question" => "review",
                "progress" => "running",
                _ => "done",
            };
            steps.push(WorkflowStepRow {
                id: format!("run-{run_seq}-report-{}", r.id),
                stage: StepStage::Report,
                status: rep_status.into(),
                title: format!("Worker Report · {}", r.kind),
                summary: first_line_summary(&r.summary, 120),
                target_kind: "report".into(),
                target_ref: Some(r.id.clone()),
                secondary_ref: Some(tid.clone()),
                timestamp_ms: Some(r.created_at),
                duration_ms: None,
                badge: Some(if r.current {
                    "✓ current".into()
                } else {
                    "stale".into()
                }),
                detail_text: Some(format_report_detail(r)),
            });
        }
        for &hidx in &draft.run_helper_results {
            let msg = &helper_result_msgs[hidx];
            let clean_full = helper_result_body(&msg.text).to_owned();
            let summary = clean_helper_preview(&msg.text, 120)
                .unwrap_or_else(|| first_line_summary(&clean_full, 120));
            steps.push(WorkflowStepRow {
                id: format!("run-{run_seq}-helper-result-{}", msg.id),
                stage: StepStage::Report,
                status: "done".into(),
                title: "Helper Result".into(),
                summary,
                target_kind: "report".into(),
                target_ref: Some(msg.id.clone()),
                secondary_ref: None,
                timestamp_ms: Some(msg.created_at),
                duration_ms: None,
                badge: Some("helper_result".into()),
                detail_text: Some(clean_full),
            });
        }

        // 5. Deliver (public replies)
        for &ridx in &draft.run_replies {
            let reply = &reply_msgs[ridx];
            steps.push(WorkflowStepRow {
                id: format!("run-{run_seq}-deliver-{}", reply.id),
                stage: StepStage::Deliver,
                status: "done".into(),
                title: "Reply".into(),
                summary: first_line_summary(&reply.text, 120),
                target_kind: "deliver".into(),
                target_ref: Some(reply.id.clone()),
                secondary_ref: reply.task_id.clone().or_else(|| reply.report_id.clone()),
                timestamp_ms: Some(reply.created_at),
                duration_ms: None,
                badge: None,
                detail_text: Some(reply.text.clone()),
            });
        }

        let run_has_review_task = draft.run_reports.iter().any(|(tid, r)| {
            matches!(r.kind.as_str(), "ready" | "completed")
                && tasks_by_id
                    .get(tid.as_str())
                    .is_some_and(|t| t.status == "review")
        });
        let run_status = if req.state == "unknown"
            || steps
                .iter()
                .any(|s| s.stage == StepStage::Execute && s.status == "unknown")
        {
            "unknown"
        } else if matches!(req.state.as_str(), "pending" | "claimed")
            || steps
                .iter()
                .any(|s| s.stage == StepStage::Execute && s.status == "running")
        {
            "running"
        } else if draft
            .run_reports
            .last()
            .is_some_and(|(_, r)| r.kind == "blocked")
            || steps
                .iter()
                .any(|s| s.stage == StepStage::Execute && s.status == "blocked")
        {
            "blocked"
        } else if draft
            .run_reports
            .last()
            .is_some_and(|(_, r)| r.kind == "failed")
            || steps
                .iter()
                .any(|s| s.stage == StepStage::Execute && s.status == "failed")
        {
            "failed"
        } else if run_has_review_task {
            "review"
        } else {
            "done"
        };

        let finished_at = if run_status == "running" {
            None
        } else {
            steps
                .iter()
                .filter_map(|s| s.timestamp_ms)
                .max()
                .filter(|&t| t >= req.created_at)
        };

        runs.push(WorkflowRunRow {
            run_seq,
            request_id: req.id.clone(),
            user_seq: req.user_seq,
            trigger_kind: "user".into(),
            trigger_label: format!("User #U{}", req.user_seq),
            status: run_status.into(),
            started_at: req.created_at,
            finished_at,
            steps,
        });
    }
    Ok(runs)
}
impl Store {
    pub fn pin_thread(&self, thread_id: &str, pinned: bool) -> Result<bool, String> {
        self.tx(|c| {
            text(thread_id, "thread_id", 128)?;
            let tid = normalize_meta_thread_id(thread_id);
            let t = now();
            c.execute(
                "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at)
                 VALUES(?1,?2,NULL,NULL,NULL,NULL,?3)
                 ON CONFLICT(thread_id) DO UPDATE SET
                   pinned=excluded.pinned,
                   archived_at=CASE WHEN excluded.pinned=1 THEN NULL ELSE archived_at END,
                   expires_at=CASE WHEN excluded.pinned=1 THEN NULL ELSE expires_at END,
                   updated_at=excluded.updated_at",
                params![tid, i64::from(pinned), t],
            )?;
            Ok(pinned)
        })
    }
    pub fn promote_thread(&self, thread_id: &str, scope: &str) -> Result<Value, String> {
        self.tx(|c| {
            text(thread_id, "thread_id", 128)?;
            let scope = scope.trim();
            if scope.is_empty() || scope.len() > 128 {
                return Err("invalid scope".into());
            }
            let tid = normalize_meta_thread_id(thread_id);
            let t = now();
            c.execute(
                "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at)
                 VALUES(?1,0,?2,NULL,NULL,NULL,?3)
                 ON CONFLICT(thread_id) DO UPDATE SET
                   promoted_scope=excluded.promoted_scope,
                   archived_at=NULL,
                   expires_at=NULL,
                   updated_at=excluded.updated_at",
                params![tid, scope, t],
            )?;
            one(c, "SELECT * FROM thread_meta WHERE thread_id=?", [&tid])
        })
    }
    pub fn prune_expired_adhoc_threads(&self, now_ms: i64, ttl_ms: i64) -> Result<usize, String> {
        if ttl_ms <= 0 {
            return Ok(0);
        }
        self.tx(|c| {
            let groups = build_thread_groups(c, SchemaCaps::full())?;
            let mut changed = 0usize;
            for g in groups {
                if g.row.kind == ThreadKind::Project
                    || g.promoted_scope.is_some()
                    || g.row.pinned
                    || g.row.active
                    || g.row.needs_you
                    || g.has_enabled_non_manual_trigger
                {
                    continue;
                }
                if let Some(arch_at) = g.archived_at {
                    if now_ms.saturating_sub(arch_at) >= ttl_ms {
                        let mut removed = 0usize;
                        for h in &g.helpers {
                            removed += c.execute(
                                "DELETE FROM chat_helpers WHERE session_id=?",
                                [&h.session_id],
                            )?;
                        }
                        removed += c.execute(
                            "DELETE FROM thread_meta WHERE thread_id=?",
                            [&g.row.id],
                        )?;
                        if removed > 0 {
                            changed += 1;
                        }
                    }
                } else if now_ms.saturating_sub(g.row.updated_at) >= ttl_ms {
                    c.execute(
                        "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at)
                         VALUES(?1,0,NULL,NULL,?2,?2,?2)
                         ON CONFLICT(thread_id) DO UPDATE SET
                           archived_at=excluded.archived_at,
                           expires_at=excluded.expires_at,
                           updated_at=excluded.updated_at",
                        params![g.row.id, now_ms],
                    )?;
                    changed += 1;
                }
            }
            Ok(changed)
        })
    }
    pub fn thread_id_for_message(&self, mid: &str) -> Result<Option<String>, String> {
        self.read(|c| {
            let groups = build_thread_groups(c, SchemaCaps::full())?;
            Ok(groups
                .into_iter()
                .find(|g| g.row.request_ids.iter().any(|id| id == mid))
                .map(|g| g.row.id))
        })
    }
    pub fn thread_context_brief(&self, thread_id: &str) -> Result<Option<Value>, String> {
        self.read(|c| {
            let target = normalize_meta_thread_id(thread_id);
            let groups = build_thread_groups(c, SchemaCaps::full())?;
            let Some(group) = groups
                .into_iter()
                .find(|g| g.row.id == thread_id || g.row.id == target)
            else {
                return Ok(None);
            };
            let runs = build_workflow_runs(c, SchemaCaps::full(), &group)?;
            let active_req_ids: HashSet<&str> = group
                .requests
                .iter()
                .filter(|r| matches!(r.state.as_str(), "pending" | "claimed" | "unknown"))
                .map(|r| r.id.as_str())
                .collect();
            let mut prior_runs = Vec::with_capacity(runs.len());
            let mut lines: Vec<String> = Vec::with_capacity(runs.len());
            for run in &runs {
                if active_req_ids.contains(run.request_id.as_str()) {
                    continue;
                }
                let req_summary = run
                    .steps
                    .iter()
                    .find(|s| s.stage == StepStage::Trigger)
                    .map(|s| s.summary.clone())
                    .unwrap_or_default();
                let helper_res = run
                    .steps
                    .iter()
                    .filter(|s| {
                        s.stage == StepStage::Report && s.badge.as_deref() == Some("helper_result")
                    })
                    .map(|s| s.detail_text.as_deref().unwrap_or(&s.summary))
                    .collect::<Vec<_>>()
                    .join(" | ");
                let reply_text = run
                    .steps
                    .iter()
                    .filter(|s| s.stage == StepStage::Deliver)
                    .map(|s| s.detail_text.as_deref().unwrap_or(&s.summary))
                    .collect::<Vec<_>>()
                    .join(" | ");
                let helper_opt =
                    (!helper_res.trim().is_empty()).then(|| truncate_chars(helper_res.trim(), 400));
                let reply_opt =
                    (!reply_text.trim().is_empty()).then(|| truncate_chars(reply_text.trim(), 400));
                let mut line = format!("#U{}: {}", run.user_seq, truncate_chars(&req_summary, 200));
                if let Some(ref hr) = helper_opt {
                    line.push_str(&format!(" | helper: {}", truncate_chars(hr, 260)));
                }
                if let Some(ref rep) = reply_opt {
                    line.push_str(&format!(" | reply: {}", truncate_chars(rep, 260)));
                }
                lines.push(line);
                prior_runs.push(json!({
                    "run_seq": run.run_seq,
                    "user_seq": run.user_seq,
                    "request_id": run.request_id,
                    "request": req_summary,
                    "helper_result": helper_opt,
                    "reply": reply_opt,
                }));
            }
            // Keep the most recent runs within 2000 chars total.
            let mut kept: Vec<String> = Vec::new();
            let mut total_chars = 0usize;
            for line in lines.into_iter().rev() {
                let add = line.chars().count() + usize::from(!kept.is_empty());
                if !kept.is_empty() && total_chars + add > 2000 {
                    break;
                }
                total_chars += add;
                kept.push(line);
            }
            kept.reverse();
            let prior_summary = truncate_chars(&kept.join("\n"), 2000);
            let previous_helper = group.helpers.first().map(|h| {
                json!({
                    "member": h.member,
                    "session_id": h.session_id,
                    "state": h.state,
                })
            });
            Ok(Some(json!({
                "thread_id": group.row.id,
                "kind": group.row.kind,
                "title": group.row.title,
                "scope": group.row.scope,
                "prior_runs": prior_runs,
                "prior_summary": prior_summary,
                "previous_helper": previous_helper,
            })))
        })
    }
}
impl ReadOnlyLedger {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let db = readonly(path.as_ref()).map_err(err)?;
        let caps = SchemaCaps::inspect(&db).map_err(err)?;
        Ok(Self { db, caps })
    }
    fn snapshot<T>(&self, f: impl FnOnce(&Connection) -> Db<T>) -> Result<T, String> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        f(&tx).map_err(err)
    }
    pub fn direct_messages_by_ids(&self, ids: &[String]) -> Result<Vec<DirectMessage>, String> {
        if !self.caps.direct || ids.is_empty() {
            return Ok(Vec::new());
        }
        self.snapshot(|c| {
            let mut messages = Vec::new();
            for id in ids {
                messages.extend(typed::<DirectMessage>(
                    c,
                    "SELECT * FROM agent_direct_messages WHERE id = ?",
                    [id],
                )?);
            }
            Ok(messages)
        })
    }
    pub fn chat_page(
        &self,
        after: Option<i64>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<ChatPage, String> {
        chat_page(&self.db, self.caps.numbered, after, before, limit).map_err(err)
    }
    pub fn board_projects(&self) -> Result<Vec<BoardProjectSummary>, String> {
        typed(
            &self.db,
            &format!(
                "SELECT t.scope,count(*) total,count(*) FILTER(WHERE {BLOCKED}) blocked,count(*) FILTER(WHERE
                t.status='done') done FROM tasks t GROUP BY t.scope ORDER BY t.scope"
            ),
            [],
        )
        .map_err(err)
    }
    pub fn board_snapshot(
        &self,
        scope: Option<&str>,
        search: Option<&str>,
        per_col_limit: usize,
    ) -> Result<BoardSnapshot, String> {
        self.snapshot(|c| {
            let counts = task_counts(c, scope, search)?;
            let totals = [
                counts.backlog,
                counts.todo,
                counts.in_progress,
                counts.review,
                counts.done,
                counts.cancelled,
            ];
            let (cond, p) = task_where(scope, search);
            let mut columns = vec![];
            for (status, total) in STATES.into_iter().zip(totals) {
                let tasks = if total > 0 {
                    task_rows(
                        c,
                        &format!("{cond} AND t.status='{status}'"),
                        params_from_iter(&p),
                        Some(per_col_limit),
                    )?
                } else {
                    vec![]
                };
                columns.push(BoardColumn {
                    status: status.into(),
                    total,
                    tasks,
                });
            }
            Ok(BoardSnapshot { counts, columns })
        })
    }
    pub fn board_task_detail(&self, id: &str) -> Result<Option<TaskDossier>, String> {
        self.snapshot(|c| load_task_dossier(c, self.caps, id))
    }
    pub fn flow_threads(&self) -> Result<Vec<ThreadSummaryRow>, String> {
        self.snapshot(|c| {
            Ok(build_thread_groups(c, self.caps)?
                .into_iter()
                .filter(|g| {
                    !(g.archived_at.is_some()
                        && !g.row.pinned
                        && !g.row.active
                        && g.row.kind != ThreadKind::Project)
                })
                .map(|g| g.row)
                .collect())
        })
    }
    pub fn thread_workflow_detail(
        &self,
        thread_id: &str,
    ) -> Result<Option<ThreadWorkflowDetail>, String> {
        self.snapshot(|c| {
            let target = normalize_meta_thread_id(thread_id);
            let Some(group) = build_thread_groups(c, self.caps)?
                .into_iter()
                .find(|g| g.row.id == thread_id || g.row.id == target)
            else {
                return Ok(None);
            };
            let task_dossier = match group.row.primary_task_id.as_deref() {
                Some(tid) => load_task_dossier(c, self.caps, tid)?,
                None => None,
            };
            let runs = build_workflow_runs(c, self.caps, &group)?;
            Ok(Some(ThreadWorkflowDetail {
                thread: group.row,
                triggers: group.triggers,
                task_dossier,
                tasks: group.tasks,
                helpers: group.helpers,
                runs,
            }))
        })
    }
}
