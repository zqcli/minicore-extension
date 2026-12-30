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
 created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL,
 accepted_assignment_id TEXT,accepted_report_id TEXT);
CREATE INDEX IF NOT EXISTS tasks_created ON tasks(created_at);
CREATE INDEX IF NOT EXISTS tasks_scope_created ON tasks(scope,created_at);
CREATE INDEX IF NOT EXISTS tasks_status ON tasks(status,updated_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS tasks_scope ON tasks(scope,updated_at DESC,id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS tasks_call ON tasks(json_extract(source,'$.session_id'),json_extract(source,'$.turn_id'),json_extract(source,'$.call_id'));
CREATE TABLE IF NOT EXISTS assignments (
 id TEXT PRIMARY KEY,task_id TEXT NOT NULL REFERENCES tasks(id),
 worker_profile TEXT NOT NULL,session_id TEXT UNIQUE,status TEXT NOT NULL,
 prompt TEXT NOT NULL,source TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL,
 role TEXT,label TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS one_active ON assignments(task_id)
 WHERE status IN ('pending','bound','dispatched','waiting','send_rejected','unknown');
CREATE INDEX IF NOT EXISTS assignments_task ON assignments(task_id,created_at);
CREATE UNIQUE INDEX IF NOT EXISTS assignments_call ON assignments(json_extract(source,'$.session_id'),json_extract(source,'$.turn_id'),json_extract(source,'$.call_id'));
CREATE TABLE IF NOT EXISTS reports (
 id TEXT PRIMARY KEY,assignment_id TEXT NOT NULL REFERENCES assignments(id),
 session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,
 kind TEXT NOT NULL,summary TEXT NOT NULL,evidence TEXT,next_step TEXT,
 created_at INTEGER NOT NULL,waiting_for TEXT,UNIQUE(session_id,turn_id,call_id));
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
 report_id TEXT PRIMARY KEY REFERENCES reports(id),revision INTEGER,source_message_id TEXT,send_id TEXT);
CREATE INDEX IF NOT EXISTS effects_host_request ON effects(json_extract(payload,'$.host_request_id')) WHERE kind='send';
CREATE TABLE IF NOT EXISTS chat_calls (
 session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,
 args TEXT NOT NULL,result TEXT NOT NULL,PRIMARY KEY(session_id,turn_id,call_id));
CREATE TABLE IF NOT EXISTS chat_mutations (
 session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,
 source_message_id TEXT NOT NULL,op TEXT NOT NULL,args TEXT NOT NULL,
 PRIMARY KEY(session_id,turn_id,call_id));
CREATE TABLE IF NOT EXISTS chat_helpers (
 session_id TEXT PRIMARY KEY,agent_id TEXT NOT NULL,message_id TEXT NOT NULL UNIQUE,
 source_message_id TEXT NOT NULL,member TEXT NOT NULL,state TEXT NOT NULL,
 result_message_id TEXT UNIQUE,created_at INTEGER NOT NULL,host_incarnation TEXT);
CREATE INDEX IF NOT EXISTS chat_helpers_active ON chat_helpers(created_at) WHERE state IN ('dispatched','unknown');
CREATE TABLE IF NOT EXISTS helper_dispatches (
 task_message_id TEXT PRIMARY KEY,
 session_id TEXT NOT NULL,
 agent_id TEXT NOT NULL,
 member TEXT NOT NULL,
 source_message_id TEXT NOT NULL,
 kind TEXT NOT NULL,
 state TEXT NOT NULL,
 result_message_id TEXT,
 created_at INTEGER NOT NULL,
 parent_task_message_id TEXT);
CREATE INDEX IF NOT EXISTS helper_dispatches_active ON helper_dispatches(agent_id,state,created_at);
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
 created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL,
 reply_text TEXT,reply_turn_id TEXT,answered_at INTEGER);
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
    updated_at INTEGER NOT NULL,
    custom_title TEXT
);
CREATE TABLE IF NOT EXISTS thread_bindings (
    request_id TEXT PRIMARY KEY,
    project_scope TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS pruned_requests (
    request_id TEXT PRIMARY KEY,
    pruned_at INTEGER NOT NULL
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
CREATE TABLE IF NOT EXISTS send_executions(
    send_id TEXT PRIMARY KEY,
    assignment_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    host_request_id TEXT,
    turn_id TEXT,
    outcome TEXT,
    settled_at INTEGER,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_send_exec_assign ON send_executions(assignment_id, updated_at);
CREATE INDEX IF NOT EXISTS idx_send_exec_session_turn ON send_executions(session_id, turn_id);
CREATE TABLE IF NOT EXISTS agent_profiles(
    agent_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS peer_messages(
    id TEXT PRIMARY KEY,
    project_scope TEXT NOT NULL,
    run_request_id TEXT,
    from_assignment_id TEXT NOT NULL,
    from_task_id TEXT NOT NULL,
    to_assignment_id TEXT NOT NULL,
    to_task_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    in_reply_to TEXT,
    text TEXT NOT NULL,
    effect_id TEXT,
    state TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    delivered_at INTEGER,
    call_session TEXT,
    call_turn TEXT,
    call_id TEXT,
    requested_to TEXT
);
CREATE INDEX IF NOT EXISTS idx_peer_msg_scope ON peer_messages(project_scope, created_at);
CREATE INDEX IF NOT EXISTS idx_peer_msg_from ON peer_messages(from_assignment_id, created_at);
CREATE INDEX IF NOT EXISTS peer_to ON peer_messages(to_assignment_id, created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_peer_msg_call ON peer_messages(call_session, call_turn, call_id)
 WHERE call_session IS NOT NULL AND call_turn IS NOT NULL AND call_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS task_review_grants(
    task_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    authorized_revision INTEGER NOT NULL,
    reviewer_assignment_id TEXT NOT NULL,
    reviewer_task_id TEXT NOT NULL,
    reviewer_revision INTEGER NOT NULL,
    source_message_id TEXT NOT NULL,
    status TEXT NOT NULL,
    consumed_report_id TEXT,
    consumed_reviewer_report_id TEXT,
    authorized_after_reviewer_report_rowid INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_review_grants_reviewer ON task_review_grants(reviewer_assignment_id, status);
"#;
const ACTIVE: &str = "('pending','bound','dispatched','waiting','send_rejected','unknown')";
const STATES: [&str; 6] = [
    "backlog",
    "todo",
    "in_progress",
    "review",
    "done",
    "cancelled",
];
const REPORTS: [&str; 4] = ["progress", "paused", "ready", "failed"];
const WAITING_FOR: [&str; 4] = ["coordinator", "dependency", "external", "unspecified"];
const REPLY_KINDS: [&str; 3] = ["ack", "answer", "question"];
const PEER_KINDS: [&str; 3] = ["question", "reply", "note"];
pub fn normalize_report_kind(raw: &str) -> &'static str {
    match raw {
        "completed" | "ready" => "ready",
        "waiting" | "question" | "blocked" | "paused" => "paused",
        "failed" => "failed",
        "progress" => "progress",
        _ => "progress",
    }
}
const TASK: &str = "SELECT t.*,coalesce(tr.revision,1) revision FROM tasks t LEFT JOIN task_revisions tr ON tr.task_id=t.id";
const REPORT_JOIN: &str = "JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id LEFT JOIN report_revisions rr ON rr.report_id=r.id LEFT JOIN task_revisions tr ON tr.task_id=t.id";
const NOT_SUPERSEDED_SEND_SQL: &str = " AND NOT (\
    rr.send_id IS NOT NULL AND EXISTS (\
        SELECT 1 FROM effects e_new \
        JOIN effects e_old ON e_old.id=rr.send_id \
        WHERE e_new.assignment_id=r.assignment_id \
          AND e_new.kind='send' \
          AND e_new.rowid>e_old.rowid \
          AND (e_new.state IN ('pending','dispatching','sent','unknown') \
               OR (e_new.state='done' AND (json_extract(e_new.result,'$.rejected') IS NOT NULL \
                                           OR coalesce(json_extract(e_new.result,'$.status'),'')='send_rejected'))) \
          AND json_extract(e_new.payload,'$.source.direct_message_id') IS NULL \
          AND json_extract(e_new.payload,'$.direct_message_id') IS NULL \
          AND json_extract(e_new.payload,'$.source.peer_message_id') IS NULL \
          AND json_extract(e_new.payload,'$.peer_message_id') IS NULL\
    )\
)";
const FORMAL_REPORT_SQL: &str = " AND coalesce(rr.source_message_id,'') NOT LIKE 'direct:%' AND coalesce(rr.source_message_id,'') NOT LIKE 'peer:%'";
fn current_sql() -> String {
    format!(
        "coalesce((a.status IN {ACTIVE} OR (t.status='done' AND ((t.accepted_report_id IS NOT NULL AND r.id=t.accepted_report_id) OR (t.accepted_report_id IS NULL AND t.accepted_assignment_id IS NOT NULL AND a.id=t.accepted_assignment_id AND r.kind IN ('ready','completed'))))) AND ((rr.report_id IS NULL AND coalesce(tr.revision,1)=1) OR rr.revision=coalesce(tr.revision,1)){FORMAL_REPORT_SQL}{NOT_SUPERSEDED_SEND_SQL},0)"
    )
}
fn normalize_report_value(mut row: Value) -> Value {
    if let Some(raw) = row["kind"].as_str().map(str::to_owned) {
        let norm = normalize_report_kind(&raw);
        if raw != norm {
            row["raw_kind"] = json!(raw);
            row["kind"] = json!(norm);
        }
    }
    row
}
fn active(s: &str) -> bool {
    matches!(
        s,
        "pending" | "bound" | "dispatched" | "waiting" | "send_rejected" | "unknown"
    )
}
fn worker_available(a: &Value) -> bool {
    matches!(
        s(a, "status"),
        "bound" | "dispatched" | "waiting" | "send_rejected"
    ) && !s(a, "session_id").trim().is_empty()
}
fn dispatch(t: &Value) -> bool {
    dispatchable_status(s(t, "status"))
}
fn dispatchable_status(status: &str) -> bool {
    !matches!(status, "backlog" | "done" | "cancelled")
}
pub(crate) fn rotation_eligible(assignment_status: &str, task_status: &str) -> bool {
    active(assignment_status) && dispatchable_status(task_status)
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
#[derive(Clone, Copy, PartialEq, Eq)]
enum PauseClaim {
    Live,
    LiveOrHelperResult,
    // Reconstruct a verified Host delegation after the dispatching turn finished.
    DispatchReceipt,
}
// Prefer the per-dispatch binding: a later unrelated send to a reused member
// must not inherit the original Helper's pause authority.
const PAUSED_RESULTS: &str = "SELECT result_message_id,paused_report_id,source_message_id
    FROM helper_dispatches WHERE state='returned' AND paused_report_id IS NOT NULL
    UNION ALL SELECT result_message_id,paused_report_id,source_message_id
    FROM chat_helpers h WHERE state='returned' AND paused_report_id IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM helper_dispatches d WHERE d.result_message_id=h.result_message_id)";
fn replay_call(c: &Connection, keys: [&str; 3], args: &Value) -> Db<Option<Value>> {
    let saved: Option<(String, String)> = c
        .query_row(
            "SELECT args,result FROM chat_calls WHERE session_id=? AND turn_id=? AND call_id=?",
            keys,
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((old, result)) = saved else {
        return Ok(None);
    };
    if serde_json::from_str::<Value>(&old)? != *args {
        return Err("call identity reused with different arguments".into());
    }
    let saved: Value = serde_json::from_str(&result)?;
    if args["action"] == "cancel" {
        if saved["uncertain"] == true {
            return Err("turn.cancel delivery unknown; refusing to retry".into());
        }
        return Ok(Some(saved));
    }
    Ok(Some(dupe(saved)))
}
fn save_call(c: &Connection, [sid, tid, cid]: [&str; 3], args: Value, result: Value) -> Db<Value> {
    c.execute(
        "INSERT INTO chat_calls VALUES(?,?,?,?,?)",
        params![sid, tid, cid, args.to_string(), result.to_string()],
    )?;
    Ok(result)
}
fn delivery_mode(source: &Value) -> Db<&str> {
    match source.get("mode") {
        None => Ok("follow_up"),
        Some(v) => match v.as_str() {
            Some(m @ ("follow_up" | "steer")) => Ok(m),
            _ => Err("invalid delivery mode".into()),
        },
    }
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
    if table == "effects" && c.query_row(
        "SELECT EXISTS(SELECT 1 FROM chat_calls WHERE session_id=? AND turn_id=? AND call_id=?)",
        keys, |r| r.get::<_, bool>(0),
    )? {
        return Err("call identity already used for coordination".into());
    }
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
fn has_column(c: &Connection, table: &str, col: &str) -> Db<bool> {
    Ok(c.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name=?1)"),
        [col],
        |r| r.get(0),
    )?)
}
fn has_user_seq(c: &Connection) -> Db<bool> {
    has_column(c, "chat_messages", "user_seq")
}
fn has_thread_id(c: &Connection) -> Db<bool> {
    has_column(c, "chat_messages", "thread_id")
}
fn ui_operator_source(action: &str) -> Value {
    json!({
        "kind": "ui_operator",
        "action": action,
        "recorded_at": now(),
    })
}
fn revoke_review_grants_for_task(c: &Connection, task_id: &str, ts: i64) -> Db<()> {
    c.execute(
        "UPDATE task_review_grants SET status='revoked', updated_at=?1
         WHERE status='active' AND (task_id=?2 OR reviewer_task_id=?2)",
        params![ts, task_id],
    )?;
    Ok(())
}
fn revoke_review_grants_for_assignment(c: &Connection, aid: &str, ts: i64) -> Db<()> {
    c.execute(
        "UPDATE task_review_grants SET status='revoked', updated_at=?1
         WHERE status='active'
           AND (reviewer_assignment_id=?2
                OR task_id=(SELECT task_id FROM assignments WHERE id=?2))",
        params![ts, aid],
    )?;
    Ok(())
}
fn verify_claimed_router_user_in_tx(c: &Connection, sid: &str, tid: &str, src_mid: &str) -> Db<()> {
    if !c.query_row(
        "SELECT EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?)",
        [sid],
        |r| r.get::<_, bool>(0),
    )? {
        return Err("only bound Router may manage review grants".into());
    }
    let row = chat(c, src_mid)?;
    if row["direction"] != "user" || row["state"] != "claimed" || !owned(&row, sid, tid) {
        return Err("chat user input is not claimed by this Router turn".into());
    }
    Ok(())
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
    if let Some(tid) = id {
        revoke_review_grants_for_task(c, tid, t)?;
    } else {
        c.execute(
            &format!(
                "UPDATE task_review_grants SET status='revoked', updated_at=?1
                 WHERE status='active'
                   AND (EXISTS(SELECT 1 FROM tasks t WHERE t.id=task_review_grants.task_id AND t.status IN ('done','cancelled','backlog'))
                     OR EXISTS(SELECT 1 FROM tasks t WHERE t.id=task_review_grants.reviewer_task_id AND t.status IN ('done','cancelled','backlog'))
                     OR EXISTS(SELECT 1 FROM assignments a WHERE a.id=task_review_grants.reviewer_assignment_id AND a.status NOT IN {ACTIVE}))"
            ),
            params![t],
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
        for table in ["chat_helpers", "helper_dispatches"] {
            if !has_column(&tx, table, "paused_report_id")? {
                tx.execute_batch(&format!(
                    "ALTER TABLE {table} ADD COLUMN paused_report_id TEXT;"
                ))?;
            }
        }
        if !has_user_seq(&tx)? {
            tx.execute_batch("ALTER TABLE chat_messages ADD COLUMN user_seq INTEGER;")?;
        }
        if !has_thread_id(&tx)? {
            tx.execute_batch("ALTER TABLE chat_messages ADD COLUMN thread_id TEXT;")?;
        }
        if !has_column(&tx, "chat_helpers", "host_incarnation")? {
            tx.execute_batch("ALTER TABLE chat_helpers ADD COLUMN host_incarnation TEXT;")?;
        }
        if !has_column(&tx, "thread_meta", "custom_title")? {
            tx.execute_batch("ALTER TABLE thread_meta ADD COLUMN custom_title TEXT;")?;
        }
        if !has_column(&tx, "agent_direct_messages", "reply_text")? {
            tx.execute_batch("ALTER TABLE agent_direct_messages ADD COLUMN reply_text TEXT;")?;
        }
        if !has_column(&tx, "agent_direct_messages", "reply_turn_id")? {
            tx.execute_batch("ALTER TABLE agent_direct_messages ADD COLUMN reply_turn_id TEXT;")?;
        }
        if !has_column(&tx, "agent_direct_messages", "answered_at")? {
            tx.execute_batch("ALTER TABLE agent_direct_messages ADD COLUMN answered_at INTEGER;")?;
        }
        if !has_column(&tx, "tasks", "accepted_assignment_id")? {
            tx.execute_batch("ALTER TABLE tasks ADD COLUMN accepted_assignment_id TEXT;")?;
        }
        if !has_column(&tx, "tasks", "accepted_report_id")? {
            tx.execute_batch("ALTER TABLE tasks ADD COLUMN accepted_report_id TEXT;")?;
        }
        if !has_column(&tx, "helper_dispatches", "parent_task_message_id")? {
            tx.execute_batch(
                "ALTER TABLE helper_dispatches ADD COLUMN parent_task_message_id TEXT;",
            )?;
        }
        if !has_column(&tx, "reports", "waiting_for")? {
            tx.execute_batch("ALTER TABLE reports ADD COLUMN waiting_for TEXT;")?;
        }
        if !has_column(&tx, "report_revisions", "send_id")? {
            tx.execute_batch("ALTER TABLE report_revisions ADD COLUMN send_id TEXT;")?;
        }
        if !has_column(&tx, "report_revisions", "origin_kind")? {
            // Peer reports could inherit the same formal send_id. Only a matching
            // execution on the reporting session and turn proves formal origin.
            tx.execute_batch(
                "ALTER TABLE report_revisions ADD COLUMN origin_kind TEXT;
                 UPDATE report_revisions SET origin_kind='formal'
                 WHERE origin_kind IS NULL AND send_id IS NOT NULL AND EXISTS (
                    SELECT 1 FROM reports r
                    JOIN send_executions sx ON sx.send_id=report_revisions.send_id
                    JOIN effects e ON e.id=sx.send_id
                    WHERE r.id=report_revisions.report_id AND trim(r.turn_id)!=''
                      AND sx.turn_id=r.turn_id AND sx.session_id=r.session_id
                      AND sx.assignment_id=r.assignment_id AND e.assignment_id=r.assignment_id
                      AND e.kind='send'
                      AND coalesce(json_extract(e.payload,'$.session_id'),r.session_id)=r.session_id
                      AND json_extract(e.payload,'$.peer_message_id') IS NULL
                      AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
                      AND json_extract(e.payload,'$.direct_message_id') IS NULL
                      AND json_extract(e.payload,'$.source.direct_message_id') IS NULL
                 );",
            )?;
        }
        if !has_column(&tx, "peer_messages", "requested_to")? {
            tx.execute_batch("ALTER TABLE peer_messages ADD COLUMN requested_to TEXT;")?;
        }
        if !has_column(&tx, "assignments", "role")? {
            tx.execute_batch("ALTER TABLE assignments ADD COLUMN role TEXT;")?;
        }
        if !has_column(&tx, "assignments", "label")? {
            tx.execute_batch("ALTER TABLE assignments ADD COLUMN label TEXT;")?;
        }
        if !has_column(
            &tx,
            "task_review_grants",
            "authorized_after_reviewer_report_rowid",
        )? {
            tx.execute_batch(
                "ALTER TABLE task_review_grants ADD COLUMN authorized_after_reviewer_report_rowid INTEGER NOT NULL DEFAULT 0;",
            )?;
            tx.execute(
                "UPDATE task_review_grants SET status='revoked', updated_at=?1 WHERE status='active'",
                params![now()],
            )?;
        }
        let one_active_sql: Option<String> = tx
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type='index' AND name='one_active'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if one_active_sql
            .as_deref()
            .is_some_and(|s| !s.contains("send_rejected"))
        {
            tx.execute_batch(
                "DROP INDEX IF EXISTS one_active;
                 CREATE UNIQUE INDEX one_active ON assignments(task_id)
                  WHERE status IN ('pending','bound','dispatched','waiting','send_rejected','unknown');",
            )?;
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
    pub fn wal_checkpoint_passive(&self) -> Result<(), String> {
        self.read(|c| Ok(c.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?))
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
        self.bind_discovered_router(sid, None)
    }
    pub(crate) fn bind_discovered_router(
        &self,
        sid: &str,
        missing: Option<&str>,
    ) -> Result<String, String> {
        self.tx(|c| {
            text(sid, "session_id", 512)?;
            if let Some(old) = missing
                && c.execute(
                    "UPDATE settings SET value=? WHERE key='router_session' AND value=?
                 AND NOT EXISTS(SELECT 1 FROM chat_messages WHERE state IN ('pending','claimed'))",
                    [sid, old],
                )? != 1
            {
                return Err("cannot replace missing Router: binding changed or inbox busy".into());
            }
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
        self.read(|c| {
            let mut row = task(c, id)?;
            enrich_task_row(c, &mut row)?;
            Ok(row)
        })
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
                "INSERT INTO tasks(id,title,goal,acceptance,scope,source,status,blocked_reason,created_at,updated_at,accepted_assignment_id,accepted_report_id) VALUES(?,?,?,?,?,?,?,NULL,?,?,NULL,NULL)",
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
            let content_changed = ["goal", "scope", "acceptance"]
                .iter()
                .any(|&k| old[k] != before[k])
                || (!closed && old["blocked_reason"] != before["blocked_reason"]);
            let before_status = s(&before, "status");
            let after_status = s(&old, "status");
            let status_reopened = before_status != after_status
                && matches!(
                    (before_status, after_status),
                    (
                        "review" | "done" | "cancelled",
                        "todo" | "in_progress" | "backlog" | "review"
                    ) | ("backlog", "todo" | "in_progress")
                );
            if content_changed || status_reopened {
                c.execute("INSERT INTO task_revisions VALUES(?,2) ON CONFLICT(task_id) DO UPDATE SET revision=revision+1", [id])?;
            }
            let (accepted_assignment_id, accepted_report_id): (Option<String>, Option<String>) = if after_status == "done" {
                if before_status == "done" && !content_changed {
                    (
                        before["accepted_assignment_id"].as_str().map(str::to_owned),
                        before["accepted_report_id"].as_str().map(str::to_owned),
                    )
                } else if let Some((rid, aid)) =
                    resolve_approvable_report_id(c, SchemaCaps::full(), id)?
                {
                    (Some(aid), Some(rid))
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };
            let t = now();
            link(c, id, source)?;
            c.execute("UPDATE tasks SET title=?,goal=?,acceptance=?,scope=?,status=?,blocked_reason=?,updated_at=?,accepted_assignment_id=?,accepted_report_id=? WHERE id=?", params![s(&old, "title"), s(&old, "goal"), acceptance(&old["acceptance"])?, s(&old, "scope"), s(&old, "status"), old["blocked_reason"].as_str(), t, accepted_assignment_id, accepted_report_id, id])?;
            if closed {
                close_assignments(c, Some(id), t)?;
            } else if content_changed || status_reopened || after_status == "backlog" {
                revoke_review_grants_for_task(c, id, t)?;
            }
            task(c, id)
        })
    }
    pub fn authorize_review(
        &self,
        ctx: &Value,
        task_id: &str,
        reviewer_assignment_id: &str,
        source: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(task_id, "task_id", 512)?;
            text(reviewer_assignment_id, "reviewer_assignment_id", 512)?;
            let keys = identity(ctx)?;
            let [sid, tid, _] = keys;
            let src_mid = source["chat_message_id"]
                .as_str()
                .ok_or("authorize_review requires a claimed user source_message_id")?;
            text(src_mid, "source_message_id", 512)?;
            let call_args = json!([
                "task.authorize_review",
                task_id,
                reviewer_assignment_id,
                src_mid
            ]);
            if let Some(saved) = replay_call(c, keys, &call_args)? {
                return Ok(saved);
            }
            verify_claimed_router_user_in_tx(c, sid, tid, src_mid)?;
            let t = task(c, task_id)?;
            let scope = validate_project_scope(s(&t, "scope"))?;
            if !matches!(s(&t, "status"), "todo" | "in_progress" | "review") {
                return Err(
                    "authorize_review requires an active task (todo, in_progress, or review)"
                        .into(),
                );
            }
            if let Some(msg_scope) = resolve_user_msg_explicit_project(c, src_mid)?
                && msg_scope != scope
            {
                return Err(format!(
                    "authorization user message belongs to project '{msg_scope}', not '{scope}'"
                )
                .into());
            }
            let rev_a = by_id(c, "assignments", reviewer_assignment_id)?;
            if !active(s(&rev_a, "status")) {
                return Err("reviewer assignment is not active".into());
            }
            if !rev_a["role"]
                .as_str()
                .is_some_and(|r| r.trim().eq_ignore_ascii_case("reviewer"))
            {
                return Err("reviewer_assignment_id must have role='reviewer'".into());
            }
            let rev_tid = s(&rev_a, "task_id");
            let rev_task = task(c, rev_tid)?;
            if s(&rev_task, "scope") != scope {
                return Err("reviewer assignment must belong to the same named project".into());
            }
            if matches!(s(&rev_task, "status"), "cancelled" | "backlog") {
                return Err("reviewer task is cancelled or in backlog".into());
            }
            let auth_rev = t["revision"].as_i64().unwrap_or(1);
            let rev_rev = rev_task["revision"].as_i64().unwrap_or(1);
            let after_rev_rep_rowid: i64 = c.query_row(
                "SELECT coalesce(MAX(rowid), 0) FROM reports WHERE assignment_id=?1",
                [reviewer_assignment_id],
                |r| r.get(0),
            )?;
            let ts = now();
            c.execute(
                "INSERT INTO task_review_grants(
                    task_id, scope, authorized_revision, reviewer_assignment_id, reviewer_task_id,
                    reviewer_revision, source_message_id, status, consumed_report_id,
                    consumed_reviewer_report_id, authorized_after_reviewer_report_rowid,
                    created_at, updated_at
                 ) VALUES(?1,?2,?3,?4,?5,?6,?7,'active',NULL,NULL,?8,?9,?9)
                 ON CONFLICT(task_id) DO UPDATE SET
                    scope=excluded.scope,
                    authorized_revision=excluded.authorized_revision,
                    reviewer_assignment_id=excluded.reviewer_assignment_id,
                    reviewer_task_id=excluded.reviewer_task_id,
                    reviewer_revision=excluded.reviewer_revision,
                    source_message_id=excluded.source_message_id,
                    status='active',
                    consumed_report_id=NULL,
                    consumed_reviewer_report_id=NULL,
                    authorized_after_reviewer_report_rowid=excluded.authorized_after_reviewer_report_rowid,
                    updated_at=excluded.updated_at",
                params![
                    task_id,
                    scope,
                    auth_rev,
                    reviewer_assignment_id,
                    rev_tid,
                    rev_rev,
                    src_mid,
                    after_rev_rep_rowid,
                    ts
                ],
            )?;
            link(c, task_id, source)?;
            let row = one(
                c,
                "SELECT * FROM task_review_grants WHERE task_id=?",
                [task_id],
            )?;
            save_call(c, keys, call_args, row)
        })
    }
    pub fn revoke_review(
        &self,
        ctx: &Value,
        task_id: &str,
        source: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(task_id, "task_id", 512)?;
            let keys = identity(ctx)?;
            let [sid, tid, _] = keys;
            let src_mid = source["chat_message_id"]
                .as_str()
                .ok_or("revoke_review requires a claimed user source_message_id")?;
            text(src_mid, "source_message_id", 512)?;
            let call_args = json!(["task.revoke_review", task_id, src_mid]);
            if let Some(saved) = replay_call(c, keys, &call_args)? {
                return Ok(saved);
            }
            verify_claimed_router_user_in_tx(c, sid, tid, src_mid)?;
            let t = task(c, task_id)?;
            let scope = validate_project_scope(s(&t, "scope"))?;
            if let Some(msg_scope) = resolve_user_msg_explicit_project(c, src_mid)?
                && msg_scope != scope
            {
                return Err(format!(
                    "authorization user message belongs to project '{msg_scope}', not '{scope}'"
                )
                .into());
            }
            let ts = now();
            let changed = c.execute(
                "UPDATE task_review_grants SET status='revoked', updated_at=?1
                 WHERE task_id=?2 AND status='active'",
                params![ts, task_id],
            )?;
            let grant = one(
                c,
                "SELECT * FROM task_review_grants WHERE task_id=?",
                [task_id],
            )?;
            let res = json!({
                "task_id": task_id,
                "revoked": changed > 0,
                "grant": if grant.is_null() { Value::Null } else { grant }
            });
            save_call(c, keys, call_args, res)
        })
    }
    pub fn approve_task_via_review_grant(
        &self,
        ctx: &Value,
        task_id: &str,
        report_id: &str,
        reviewer_report_id: &str,
        changes: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let keys = identity(ctx)?;
            let [sid, tid, _] = keys;
            if !c.query_row(
                "SELECT EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?)",
                [sid],
                |r| r.get::<_, bool>(0),
            )? {
                return Err("only bound Router may consume review grants".into());
            }
            let valid_changes = changes.as_object().is_some_and(|m| {
                m.len() == 1 && m.get("status").and_then(Value::as_str) == Some("done")
            });
            if !valid_changes {
                return Err(
                    "review-grant update only permits changes={\"status\":\"done\"}".into(),
                );
            }
            text(task_id, "task_id", 512)?;
            text(report_id, "report_id", 512)?;
            text(reviewer_report_id, "reviewer_report_id", 512)?;
            let call_args = json!([
                "task.approve_via_review_grant",
                task_id,
                report_id,
                reviewer_report_id
            ]);
            if let Some(saved) = replay_call(c, keys, &call_args)? {
                return Ok(saved);
            }
            let grant = one(
                c,
                "SELECT * FROM task_review_grants WHERE task_id=?",
                [task_id],
            )?;
            if grant.is_null() || grant["status"] != "active" {
                return Err("no active review grant for task".into());
            }
            let grant_scope = s(&grant, "scope");
            let auth_rev = grant["authorized_revision"]
                .as_i64()
                .ok_or("invalid authorized_revision")?;
            let rev_aid = s(&grant, "reviewer_assignment_id");
            let rev_tid = s(&grant, "reviewer_task_id");
            let rev_rev = grant["reviewer_revision"]
                .as_i64()
                .ok_or("invalid reviewer_revision")?;
            let auth_after_rev_rowid = grant["authorized_after_reviewer_report_rowid"]
                .as_i64()
                .unwrap_or(0);

            let t = task(c, task_id)?;
            if s(&t, "status") != "review" {
                return Err("task must be in review to approve via review grant".into());
            }
            if t["revision"].as_i64().unwrap_or(1) != auth_rev {
                return Err("task revision no longer matches authorized_revision".into());
            }
            if s(&t, "scope") != grant_scope {
                return Err("task scope changed since review grant".into());
            }

            let rev_a = by_id(c, "assignments", rev_aid)?;
            if !active(s(&rev_a, "status")) {
                return Err("reviewer assignment is no longer active".into());
            }
            if !rev_a["role"]
                .as_str()
                .is_some_and(|r| r.trim().eq_ignore_ascii_case("reviewer"))
            {
                return Err("reviewer assignment does not have role='reviewer'".into());
            }
            if s(&rev_a, "task_id") != rev_tid {
                return Err("reviewer assignment task mismatch".into());
            }
            let rev_sid = rev_a["session_id"]
                .as_str()
                .filter(|x| !x.trim().is_empty())
                .ok_or("reviewer assignment has no bound session")?;
            let rev_task = task(c, rev_tid)?;
            if s(&rev_task, "scope") != grant_scope {
                return Err("reviewer task scope mismatch".into());
            }
            if matches!(s(&rev_task, "status"), "cancelled" | "backlog") {
                return Err("reviewer task is cancelled or in backlog".into());
            }
            if rev_task["revision"].as_i64().unwrap_or(1) != rev_rev {
                return Err("reviewer task revision no longer matches grant".into());
            }

            let Some((approvable_rid, target_aid)) =
                resolve_approvable_report_id(c, SchemaCaps::full(), task_id)?
            else {
                return Err("no current approvable ready report for task".into());
            };
            if report_id != approvable_rid {
                return Err(format!(
                    "report_id {report_id} does not match current approvable report {approvable_rid}"
                )
                .into());
            }
            let target_a = by_id(c, "assignments", &target_aid)?;
            let target_sid = target_a["session_id"]
                .as_str()
                .filter(|x| !x.trim().is_empty())
                .ok_or("target assignment has no bound session")?;
            let target_rep: Option<(i64, String, Option<String>)> = c
                .query_row(
                    "SELECT r.rowid, r.session_id, rr.origin_kind
                     FROM reports r
                     LEFT JOIN report_revisions rr ON rr.report_id=r.id
                     WHERE r.id=?1",
                    [report_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let Some((target_rep_rowid, target_rep_sid, target_origin)) = target_rep else {
                return Err("target report not found".into());
            };
            if target_rep_sid != target_sid {
                return Err("target report belongs to a previous Worker session".into());
            }
            if !matches!(target_origin.as_deref(), Some("formal" | "peer")) {
                return Err("target report must have formal or peer provenance".into());
            }

            struct ReviewerReportRow {
                assignment_id: String,
                session_id: String,
                kind: String,
                rowid: i64,
                created_at: i64,
                revision: Option<i64>,
                send_id: Option<String>,
                origin_kind: Option<String>,
                source_message_id: Option<String>,
            }
            let rev_rep: Option<ReviewerReportRow> = c
                .query_row(
                    "SELECT r.assignment_id, r.session_id, r.kind, r.rowid, r.created_at,
                            rr.revision, rr.send_id, rr.origin_kind, rr.source_message_id
                     FROM reports r
                     LEFT JOIN report_revisions rr ON rr.report_id=r.id
                     WHERE r.id=?1",
                    [reviewer_report_id],
                    |r| {
                        Ok(ReviewerReportRow {
                            assignment_id: r.get(0)?,
                            session_id: r.get(1)?,
                            kind: r.get(2)?,
                            rowid: r.get(3)?,
                            created_at: r.get(4)?,
                            revision: r.get(5)?,
                            send_id: r.get(6)?,
                            origin_kind: r.get(7)?,
                            source_message_id: r.get(8)?,
                        })
                    },
                )
                .optional()?;
            let Some(rev_rep) = rev_rep else {
                return Err("reviewer report not found".into());
            };
            if rev_rep.assignment_id != rev_aid {
                return Err("reviewer_report_id does not belong to granted reviewer".into());
            }
            if rev_rep.session_id != rev_sid {
                return Err("reviewer report belongs to a previous Reviewer session".into());
            }
            if normalize_report_kind(&rev_rep.kind) != "ready" {
                return Err("reviewer_report_id must be a ready report".into());
            }
            if !matches!(rev_rep.origin_kind.as_deref(), Some("formal" | "peer"))
                || rev_rep
                    .source_message_id
                    .as_deref()
                    .is_some_and(|m| m.starts_with("direct:") || m.starts_with("peer:"))
            {
                return Err("reviewer report must have verified formal or peer provenance".into());
            }
            if rev_rep.revision != Some(rev_rev) {
                return Err("reviewer report revision does not match grant".into());
            }
            if rev_rep.rowid <= auth_after_rev_rowid {
                return Err(
                    "reviewer_report_id predates this review authorization; a new Reviewer ready report is required"
                        .into(),
                );
            }
            if report_superseded_by_newer_send(
                c,
                SchemaCaps::full(),
                rev_aid,
                rev_rep.rowid,
                rev_rep.created_at,
                rev_rep.send_id.as_deref(),
            )? {
                return Err("reviewer report was superseded by a newer send".into());
            }
            let rev_blocked_after: bool = c.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM reports r
                    LEFT JOIN report_revisions rr ON rr.report_id=r.id
                    WHERE r.assignment_id=?1
                      AND r.session_id=?2
                      AND rr.origin_kind IN ('formal','peer')
                      AND rr.revision=?3
                      AND r.rowid > ?4
                      AND (r.kind='failed'
                           OR (r.kind IN ('paused','waiting','blocked','question')
                               AND coalesce(r.waiting_for,'')!='dependency'))
                )",
                params![rev_aid, rev_sid, rev_rev, rev_rep.rowid],
                |r| r.get(0),
            )?;
            if rev_blocked_after {
                return Err(
                    "reviewer report was followed by a blocking pause or failure".into(),
                );
            }

            let fresh_trigger: bool = c.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM chat_messages
                    WHERE direction='report'
                      AND state='claimed'
                      AND claim_session=?1
                      AND claim_turn=?2
                      AND report_id IN (?3, ?4)
                )",
                params![sid, tid, report_id, reviewer_report_id],
                |r| r.get(0),
            )?;
            if !fresh_trigger {
                return Err(
                    "review-grant approval requires report_id or reviewer_report_id to be currently claimed in this Router turn"
                        .into(),
                );
            }

            if rev_tid != task_id {
                if rev_aid == target_aid || reviewer_report_id == report_id {
                    return Err("self-review is forbidden".into());
                }
                if rev_rep.rowid < target_rep_rowid {
                    let has_earlier_dev_ready: bool = c.query_row(
                        "SELECT EXISTS(
                            SELECT 1 FROM reports r
                            LEFT JOIN report_revisions rr ON rr.report_id=r.id
                            WHERE r.assignment_id=?1
                              AND r.session_id=?2
                              AND r.kind IN ('ready','completed')
                              AND rr.origin_kind IN ('formal','peer')
                              AND rr.revision=?3
                              AND r.rowid < ?4
                        )",
                        params![target_aid, target_sid, auth_rev, target_rep_rowid],
                        |r| r.get(0),
                    )?;
                    if has_earlier_dev_ready {
                        return Err(
                            "reviewer_report_id reviewed an earlier delivery; a new Reviewer ready report is required for the latest delivery"
                                .into(),
                        );
                    }
                }
            } else {
                if report_id != reviewer_report_id {
                    return Err(
                        "reviewer task approval requires report_id == reviewer_report_id".into(),
                    );
                }
                let mut st = c.prepare(
                    "SELECT g.status, t.status
                     FROM task_review_grants g
                     JOIN tasks t ON t.id=g.task_id
                     WHERE g.reviewer_assignment_id=?1
                       AND g.task_id!=?2",
                )?;
                let covered: Vec<(String, String)> = st
                    .query_map(params![rev_aid, rev_tid], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<_>>()?;
                let has_blocking = covered
                    .iter()
                    .any(|(gs, ts)| gs == "active" || (gs == "consumed" && ts != "done"));
                let has_consumed_done = covered
                    .iter()
                    .any(|(gs, ts)| gs == "consumed" && ts == "done");
                if has_blocking || !has_consumed_done {
                    return Err(
                        "independent reviewer task can only close via review grant when no other covered task has an active or incomplete grant and at least one covered dev task is consumed and done"
                            .into(),
                    );
                }
            }

            let ts = now();
            c.execute(
                "UPDATE tasks
                 SET status='done', blocked_reason=NULL, updated_at=?1,
                     accepted_assignment_id=?2, accepted_report_id=?3
                 WHERE id=?4",
                params![ts, target_aid, report_id, task_id],
            )?;
            c.execute(
                "UPDATE task_review_grants
                 SET status='consumed', consumed_report_id=?1, consumed_reviewer_report_id=?2, updated_at=?3
                 WHERE task_id=?4 AND status='active'",
                params![report_id, reviewer_report_id, ts, task_id],
            )?;
            close_assignments(c, Some(task_id), ts)?;
            let mut updated = task(c, task_id)?;
            enrich_task_row(c, &mut updated)?;
            updated["review_grant_consumed"] = json!(true);
            updated["consumed_report_id"] = json!(report_id);
            updated["consumed_reviewer_report_id"] = json!(reviewer_report_id);
            save_call(c, keys, call_args, updated)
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
            let mut list = rows(
                c,
                "SELECT * FROM tasks WHERE (?1 IS NULL OR status=?1) AND (?2 IS NULL OR scope=?2) AND (?3 IS NULL OR
                instr(lower(title),lower(?3)) OR instr(lower(goal),lower(?3)) OR id=?3) ORDER BY updated_at DESC,id
                DESC LIMIT ?4",
                params![status, scope, q, bounded(limit, 100)?],
            )?;
            for row in &mut list {
                enrich_task_row(c, row)?;
            }
            Ok(list)
        })
    }
    pub fn summarize_tasks(&self, scope: Option<&str>) -> Result<Value, String> {
        self.read(|c| {
            let counts = task_counts(c, scope, None)?;
            let mut data = serde_json::to_value(&counts)?;
            data.as_object_mut().unwrap().remove("blocked");
            data.as_object_mut().unwrap().remove("total");
            let active_assignments = active_assignments_in(c, scope, 24)?;
            Ok(json!({
                "counts": data,
                "total": counts.total,
                "blocked": counts.blocked,
                "committed": counts.total - counts.backlog - counts.cancelled,
                "done": counts.done,
                "active_assignments": active_assignments
            }))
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
pub type BoardCounts = TaskCounts;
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
    Peer,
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
pub struct MemoryRow {
    pub scope: String,
    pub key: String,
    pub value: String,
    pub revision: i64,
    pub active: bool,
    pub updated_at: i64,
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
    #[serde(default)]
    pub run_turn_id: Option<String>,
    #[serde(default)]
    pub is_ack: bool,
    #[serde(default)]
    pub linked_report_id: Option<String>,
    #[serde(default)]
    pub parent_executor_id: Option<String>,
    #[serde(default)]
    pub executor_short_id: Option<String>,
    #[serde(default)]
    pub executor_name: Option<String>,
    #[serde(default)]
    pub task_title: Option<String>,
    #[serde(default)]
    pub to_label: Option<String>,
    #[serde(default)]
    pub semantic_kind: Option<String>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default)]
    pub from_label: Option<String>,
    #[serde(default)]
    pub resolved: bool,
    #[serde(default)]
    pub executor_role: Option<String>,
    #[serde(default)]
    pub executor_label: Option<String>,
    #[serde(default)]
    pub peer_task_title: Option<String>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowRunRollup {
    pub running: usize,
    pub queued: usize,
    pub paused: usize,
    pub ready: usize,
    pub failed: usize,
    pub done: usize,
    pub ended_no_delivery: usize,
    pub unknown: usize,
    #[serde(default)]
    pub blocked: usize,
    #[serde(default)]
    pub cancelled: usize,
    pub decision_needed: bool,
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
    #[serde(default)]
    pub rollup: WorkflowRunRollup,
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub reply_to_preview: Option<String>,
    #[serde(default)]
    pub reply_to_label: Option<String>,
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
    #[serde(default)]
    pub task_ids: Vec<String>,
    #[serde(default)]
    pub custom_title: Option<String>,
    #[serde(default)]
    pub archived_at: Option<i64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ThreadWorkflowDetail {
    pub thread: ThreadSummaryRow,
    pub triggers: Vec<ThreadTriggerRow>,
    pub task_dossier: Option<TaskDossier>,
    pub tasks: Vec<TaskFlowRow>,
    pub helpers: Vec<HelperFlowRow>,
    pub runs: Vec<WorkflowRunRow>,
    #[serde(default)]
    pub memories: Vec<MemoryRow>,
    #[serde(default)]
    pub reports: Vec<ReportRow>,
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
    #[serde(default)]
    pub goal: String,
    #[serde(default)]
    pub acceptance: Vec<String>,
    #[serde(default)]
    pub latest_report: Option<ReportRow>,
    #[serde(default)]
    pub worker_role: Option<String>,
    #[serde(default)]
    pub worker_label: Option<String>,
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
    #[serde(default)]
    pub raw_kind: Option<String>,
    #[serde(default)]
    pub waiting_for: Option<String>,
    #[serde(default)]
    pub approvable: bool,
    #[serde(default)]
    pub accepted: bool,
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
    #[serde(default)]
    pub reply_text: Option<String>,
    #[serde(default)]
    pub reply_turn_id: Option<String>,
    #[serde(default)]
    pub answered_at: Option<i64>,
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
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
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
    #[serde(default)]
    pub parent_kind: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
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
    Ok(normalize_report_value(row))
}
fn start_task(c: &Connection, id: &str) -> Db<()> {
    c.execute(
        "UPDATE tasks SET status='in_progress',updated_at=? WHERE id=? AND status='todo'",
        params![now(), id],
    )?;
    Ok(())
}
fn normalize_identity_field(raw: Option<&str>, name: &str, max_chars: usize) -> Db<Option<String>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    if raw.chars().any(char::is_control) {
        return Err(format!("invalid {name}").into());
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > max_chars {
        return Err(format!("invalid {name}").into());
    }
    Ok(Some(trimmed.to_owned()))
}
#[derive(Clone)]
struct AssignmentLiveSummary {
    last_report_kind: Option<String>,
    waiting_for: Option<String>,
    last_report_summary: Option<String>,
    peer_msg_count: i64,
}
impl AssignmentLiveSummary {
    fn apply_to(self, row: &mut Value) {
        row["last_report_kind"] = json!(self.last_report_kind);
        row["waiting_for"] = json!(self.waiting_for);
        row["last_report_summary"] = json!(self.last_report_summary);
        row["peer_msg_count"] = json!(self.peer_msg_count);
    }
}
fn latest_authoritative_report(
    c: &Connection,
    aid: &str,
) -> Db<Option<(String, Option<String>, String)>> {
    let sql = "SELECT r.kind, r.waiting_for, r.summary, r.rowid, r.created_at, rr.send_id
         FROM reports r
         JOIN assignments a ON a.id=r.assignment_id
         JOIN tasks t ON t.id=a.task_id
         LEFT JOIN report_revisions rr ON rr.report_id=r.id
         LEFT JOIN task_revisions tr ON tr.task_id=t.id
         WHERE r.assignment_id=?1
           AND a.session_id IS NOT NULL
           AND r.session_id=a.session_id
           AND coalesce(rr.source_message_id,'') NOT LIKE 'direct:%'
           AND coalesce(rr.source_message_id,'') NOT LIKE 'peer:%'
           AND ((rr.report_id IS NULL AND coalesce(tr.revision,1)=1)
                OR (rr.origin_kind IN ('formal','peer') AND rr.revision=coalesce(tr.revision,1)))
         ORDER BY r.rowid DESC";
    let mut st = c.prepare(sql)?;
    let mut cur = st.query([aid])?;
    while let Some(row) = cur.next()? {
        let kind: String = row.get(0)?;
        let waiting_for: Option<String> = row.get(1)?;
        let summary: String = row.get(2)?;
        let rep_rowid: i64 = row.get(3)?;
        let rep_created_at: i64 = row.get(4)?;
        let rep_send_id: Option<String> = row.get(5)?;
        if report_superseded_by_newer_send(
            c,
            SchemaCaps::full(),
            aid,
            rep_rowid,
            rep_created_at,
            rep_send_id.as_deref(),
        )? {
            continue;
        }
        return Ok(Some((kind, waiting_for, summary)));
    }
    Ok(None)
}
fn assignment_live_summary(c: &Connection, aid: &str) -> Db<AssignmentLiveSummary> {
    let rep = latest_authoritative_report(c, aid)?;
    let (last_report_kind, waiting_for, last_report_summary) = match rep {
        Some((kind, wf, summary)) => (
            Some(normalize_report_kind(&kind).to_owned()),
            wf,
            Some(first_line_summary(&summary, 120)),
        ),
        None => (None, None, None),
    };
    let peer_msg_count: i64 = c.query_row(
        "SELECT (SELECT COUNT(*) FROM peer_messages WHERE from_assignment_id=?1)
              + (SELECT COUNT(*) FROM peer_messages WHERE to_assignment_id=?1)",
        [aid],
        |r| r.get(0),
    )?;
    Ok(AssignmentLiveSummary {
        last_report_kind,
        waiting_for,
        last_report_summary,
        peer_msg_count,
    })
}
fn enrich_assignment_row(c: &Connection, row: &mut Value, aid: &str) -> Db<()> {
    if row.get("role").is_none() || row.get("label").is_none() {
        let identity: Option<(Option<String>, Option<String>)> = c
            .query_row(
                "SELECT role, label FROM assignments WHERE id=?1",
                [aid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (role, label) = identity.unwrap_or((None, None));
        if row.get("role").is_none() {
            row["role"] = json!(role);
        }
        if row.get("label").is_none() {
            row["label"] = json!(label);
        }
    }
    assignment_live_summary(c, aid)?.apply_to(row);
    Ok(())
}
fn enrich_task_row(c: &Connection, row: &mut Value) -> Db<()> {
    let tid = s(row, "id").to_owned();
    let latest: Option<(String, Option<String>, Option<String>)> = c
        .query_row(
            &format!(
                "SELECT id, role, label FROM assignments
                 WHERE task_id=?1
                 ORDER BY status IN {ACTIVE} DESC, created_at DESC, rowid DESC
                 LIMIT 1"
            ),
            [tid.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((aid, role, label)) = latest {
        row["role"] = json!(role);
        row["label"] = json!(label);
        assignment_live_summary(c, &aid)?.apply_to(row);
    } else {
        row["role"] = Value::Null;
        row["label"] = Value::Null;
        row["last_report_kind"] = Value::Null;
        row["waiting_for"] = Value::Null;
        row["last_report_summary"] = Value::Null;
        row["peer_msg_count"] = json!(0);
    }
    Ok(())
}
fn active_assignments_in(c: &Connection, scope: Option<&str>, limit: usize) -> Db<Vec<Value>> {
    let list = rows(
        c,
        &format!(
            "SELECT a.id assignment_id, a.task_id, t.scope, t.title task_title, t.status task_status,
                    a.role, a.label, a.status assignment_status
             FROM assignments a
             JOIN tasks t ON t.id=a.task_id
             WHERE a.status IN {ACTIVE}
               AND t.status NOT IN ('done','cancelled','backlog')
               AND (?1 IS NULL OR t.scope=?1)
             ORDER BY a.updated_at DESC, a.rowid DESC
             LIMIT ?2"
        ),
        params![scope, bounded(limit, 100)?],
    )?;
    let mut out = Vec::with_capacity(list.len());
    for mut row in list {
        let aid = s(&row, "assignment_id").to_owned();
        let short_id: String = aid.chars().take(6).collect();
        row["short_id"] = json!(short_id);
        assignment_live_summary(c, &aid)?.apply_to(&mut row);
        out.push(row);
    }
    Ok(out)
}
impl Store {
    pub fn get_assignment(&self, id: &str) -> Result<Value, String> {
        self.read(|c| {
            let mut row = by_id(c, "assignments", id)?;
            enrich_assignment_row(c, &mut row, id)?;
            Ok(row)
        })
    }
    pub fn assignment_for_session(&self, sid: &str) -> Result<Value, String> {
        self.read(|c| one(c, "SELECT * FROM assignments WHERE session_id=?", [sid]))
    }
    pub fn list_assignments(&self, id: &str, n: usize) -> Result<Vec<Value>, String> {
        self.read(|c| {
            let mut list = rows(
                c,
                "SELECT * FROM assignments WHERE task_id=? ORDER BY created_at DESC,id DESC LIMIT ?",
                params![id, bounded(n, 100)?],
            )?;
            for row in &mut list {
                let aid = s(row, "id").to_owned();
                enrich_assignment_row(c, row, &aid)?;
            }
            Ok(list)
        })
    }
    pub fn active_assignments_brief(&self, limit: usize) -> Result<Vec<Value>, String> {
        self.read(|c| active_assignments_in(c, None, limit))
    }
    pub fn enrich_effects_assignment_status(&self, rows: &mut [Value]) -> Result<(), String> {
        self.read(|c| {
            #[derive(Clone)]
            struct CachedAssignmentMeta {
                role: Option<String>,
                label: Option<String>,
                summary: AssignmentLiveSummary,
            }
            let mut cache: HashMap<String, CachedAssignmentMeta> = HashMap::new();
            for r in rows.iter_mut() {
                if let Some(aid) = r["assignment_id"].as_str().map(str::to_owned) {
                    let entry = if let Some(cached) = cache.get(&aid) {
                        cached.clone()
                    } else {
                        let identity: Option<(Option<String>, Option<String>)> = c
                            .query_row(
                                "SELECT role, label FROM assignments WHERE id=?1",
                                [&aid],
                                |row| Ok((row.get(0)?, row.get(1)?)),
                            )
                            .optional()?;
                        let (role, label) = identity.unwrap_or((None, None));
                        let summary = assignment_live_summary(c, &aid)?;
                        let val = CachedAssignmentMeta {
                            role,
                            label,
                            summary,
                        };
                        cache.insert(aid, val.clone());
                        val
                    };
                    if r.get("role").is_none() {
                        r["role"] = json!(entry.role);
                    }
                    if r.get("label").is_none() {
                        r["label"] = json!(entry.label);
                    }
                    entry.summary.apply_to(r);
                }
            }
            Ok(())
        })
    }
    pub fn create_assignment(
        &self,
        id: &str,
        profile: &str,
        source: &Value,
        prompt: &str,
    ) -> Result<Value, String> {
        self.create_assignment_with_identity(id, profile, source, prompt, None, None)
    }
    pub fn create_assignment_with_identity(
        &self,
        task_id: &str,
        worker_profile: &str,
        source: &Value,
        prompt: &str,
        role: Option<&str>,
        label: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let id = task_id;
            let profile = worker_profile;
            text(profile, "worker_profile", 512)?;
            if prompt.len() > 32768 {
                return Err("invalid prompt".into());
            }
            let role = normalize_identity_field(role, "role", 32)?;
            let label = normalize_identity_field(label, "label", 48)?;
            let mut_args = if role.is_some() || label.is_some() {
                json!([id, profile, prompt, role, label])
            } else {
                json!([id, profile, prompt])
            };
            mutation(c, "assign.create", source, mut_args)?;
            let old = prior(c, "assignments", source)?;
            if !old.is_null() {
                if old["task_id"] != id
                    || old["worker_profile"] != profile
                    || old["prompt"] != prompt
                    || old["role"].as_str() != role.as_deref()
                    || old["label"].as_str() != label.as_deref()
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
                "INSERT INTO assignments(id,task_id,worker_profile,session_id,status,prompt,source,created_at,updated_at,role,label) VALUES(?,?,?,NULL,'pending',?,?,?,?,?,?)",
                params![aid, id, profile, prompt, encode(source)?, t, t, role, label],
            )?;
            if s(&task, "status") == "review" {
                c.execute(
                    "UPDATE tasks SET status='in_progress',updated_at=?1 WHERE id=?2 AND status='review'",
                    params![t, id],
                )?;
                revoke_review_grants_for_task(c, id, t)?;
            }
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
    /// Commit a rotation after the caller has verified Host idleness. The latest
    /// send ID is a compare-and-swap fence against dispatch during that probe.
    pub fn rotate_worker(
        &self,
        aid: &str,
        sid: &str,
        expected_send: Option<&str>,
    ) -> Result<(), String> {
        self.tx(|c| {
            let a = by_id(c, "assignments", aid)?;
            let t = task(c, s(&a, "task_id"))?;
            if !rotation_eligible(s(&a, "status"), s(&t, "status")) || a["session_id"] != sid {
                return Err("Worker inactive or session changed".into());
            }
            let latest: Option<String> = c
                .query_row(
                    "SELECT id FROM effects WHERE assignment_id=? AND kind='send'
                 ORDER BY rowid DESC LIMIT 1",
                    [aid],
                    |r| r.get(0),
                )
                .optional()?;
            let busy: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM effects WHERE assignment_id=?
                 AND state IN ('pending','dispatching','unknown'))",
                [aid],
                |r| r.get(0),
            )?;
            if latest.as_deref() != expected_send || busy {
                return Err("Worker busy: new or unresolved effects".into());
            }
            let unresolved_direct: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_direct_messages WHERE session_id=?1
                   AND target_kind='worker' AND state IN ('pending','dispatching','queued_effect','direct','unknown'))",
                [sid], |r| r.get(0),
            )?;
            if unresolved_direct {
                return Err("Worker busy: unresolved Direct receipt".into());
            }
            // Host idle is not settlement. A late completion may still need to
            // produce a worker_alert, so preserve its binding until correlated.
            // A Peer turn may have reported against this send without settling it.
            let unsettled: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM effects e
                 LEFT JOIN send_executions sx ON sx.send_id=e.id AND sx.session_id=?2 AND sx.assignment_id=?1
                 WHERE e.assignment_id=?1 AND e.kind='send' AND e.state='sent'
                   AND json_extract(e.payload,'$.session_id')=?2
                   AND json_extract(e.payload,'$.source.direct_message_id') IS NULL
                   AND json_extract(e.payload,'$.direct_message_id') IS NULL
                   AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
                   AND json_extract(e.payload,'$.peer_message_id') IS NULL
                   AND sx.outcome IS NULL)",
                params![aid, sid], |r| r.get(0),
            )?;
            if unsettled {
                return Err("Worker busy: unsettled task send".into());
            }
            let ts = now();
            c.execute(
                "UPDATE assignments SET session_id=NULL,status='pending',updated_at=? WHERE id=?",
                params![ts, aid],
            )?;
            revoke_review_grants_for_assignment(c, aid, ts)?;
            effect(
                c,
                "create",
                aid,
                json!({
                    "worker_profile":a["worker_profile"],"task_id":a["task_id"],
                    "revision":t["revision"],"rotated_from":sid
                }),
            )?;
            Ok(())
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
            let mut rotation = false;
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
                rotation = e["payload"]["rotated_from"].is_string();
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
            // Rotation replaces the session only. Replaying the initial prompt could
            // repeat side effects or grant stale instructions a newer revision.
            if rotation {
                return by_id(c, "assignments", aid);
            }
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
        self.tx(|c| queue_send_in_tx(c, aid, prompt, source))
    }
    pub fn queue_direct_worker_send(
        &self,
        direct_id: &str,
        aid: &str,
        prompt: &str,
        source: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let expected = source["session_id"]
                .as_str()
                .ok_or("missing expected Worker session")?;
            let a = by_id(c, "assignments", aid)?;
            let direct = by_id(c, "agent_direct_messages", direct_id)?;
            if !active(s(&a, "status"))
                || a["session_id"] != expected
                || direct["session_id"] != expected
                || direct["target_kind"] != "worker"
                || direct["state"] != "dispatching"
                || (direct["target_id"] != aid && direct["target_id"] != expected)
                || direct["text"] != prompt
            {
                return Err("Direct Worker assignment or session changed".into());
            }
            let eff = queue_send_in_tx(c, aid, prompt, source)?;
            if direct_send_id(&eff) != Some(direct_id) {
                return Err("direct send identity mismatch".into());
            }
            let actual = eff["payload"]["host_request_id"]
                .as_str()
                .ok_or("missing host_request_id")?;
            c.execute(
                "UPDATE agent_direct_messages
                 SET host_request_id=?1, state='queued_effect', error=NULL, updated_at=?2
                 WHERE id=?3 AND target_kind='worker' AND state='dispatching'",
                params![actual, now(), direct_id],
            )?;
            by_id(c, "agent_direct_messages", direct_id)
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
            if matches!(state, "bound" | "dispatched" | "waiting" | "send_rejected")
                && a["session_id"].is_null()
            {
                return Err("assignment not bound".into());
            }
            if state == "pending" && a["status"] != "pending" {
                return Err("cannot return to pending".into());
            }
            let ts = now();
            c.execute(
                "UPDATE assignments SET status=?,updated_at=? WHERE id=?",
                params![state, ts, aid],
            )?;
            if !active(state) {
                revoke_review_grants_for_assignment(c, aid, ts)?;
            }
            by_id(c, "assignments", aid)
        })
    }
    // Delivery, reply attribution and report inheritance share one identity fence.
    // The effect records immutable session/revision snapshots; assignment IDs alone
    // survive rotation and cannot authenticate either end of the message.
    fn valid_peers_sql() -> String {
        format!("SELECT pm.*, e.rowid AS effect_order, e.state AS effect_state,
                        json_extract(e.payload,'$.host_request_id') host_request_id,
                        receiver.session_id recipient_session,coalesce(rt.revision,1) recipient_revision
                 FROM peer_messages pm JOIN effects e ON e.id=pm.effect_id
                 JOIN assignments sender ON sender.id=pm.from_assignment_id AND sender.task_id=pm.from_task_id
                 JOIN assignments receiver ON receiver.id=pm.to_assignment_id AND receiver.task_id=pm.to_task_id
                 JOIN tasks st ON st.id=sender.task_id JOIN tasks t ON t.id=receiver.task_id
                 LEFT JOIN task_revisions sr ON sr.task_id=st.id
                 LEFT JOIN task_revisions rt ON rt.task_id=t.id
                 WHERE sender.status IN {ACTIVE} AND receiver.status IN {ACTIVE}
                   AND st.status NOT IN ('done','cancelled','backlog') AND t.status NOT IN ('done','cancelled','backlog')
                   AND st.scope=pm.project_scope AND t.scope=pm.project_scope
                   AND sender.session_id=pm.call_session AND receiver.session_id=json_extract(e.payload,'$.session_id')
                   AND e.kind='send' AND e.assignment_id=receiver.id AND json_extract(e.payload,'$.peer_message_id')=pm.id
                   AND json_extract(e.payload,'$.source.direct_message_id') IS NULL AND json_extract(e.payload,'$.direct_message_id') IS NULL
                   AND coalesce(json_extract(e.payload,'$.peer_from_revision'),json_extract(e.payload,'$.from_revision'))=coalesce(sr.revision,1)
                   AND coalesce(json_extract(e.payload,'$.peer_to_revision'),json_extract(e.payload,'$.revision'))=coalesce(rt.revision,1)")
    }
    pub fn report_binding(&self, aid: &str, mid: &str) -> Result<Value, String> {
        self.read(|c| Self::report_binding_in(c, aid, mid))
    }
    fn report_binding_in(c: &Connection, aid: &str, mid: &str) -> Db<Value> {
        let binding=one(c,
            "WITH matched AS (
                 SELECT e.id,e.payload,coalesce(json_extract(e.payload,'$.source.direct_message_id'),
                      json_extract(e.payload,'$.direct_message_id')) direct_id
                 FROM effects e JOIN assignments a ON a.id=e.assignment_id
                 WHERE e.kind='send' AND e.assignment_id=?1 AND json_extract(e.payload,'$.session_id')=a.session_id
                   AND json_extract(e.payload,'$.host_request_id')=?2 AND e.state IN ('sent','dispatching','unknown')
                   AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
                   AND json_extract(e.payload,'$.peer_message_id') IS NULL)
             SELECT CASE WHEN direct_id IS NULL THEN id END send_id, ?2 host_request_id,
                    CASE WHEN direct_id IS NULL THEN 'formal' ELSE 'direct' END origin_kind,
                    json_extract(payload,'$.revision') revision,
                    CASE WHEN direct_id IS NOT NULL THEN 'direct:'||direct_id
                         ELSE coalesce(json_extract(payload,'$.source.chat_message_id'),json_extract(payload,'$.source_message_id')) END source_message_id
             FROM matched",[aid,mid])?;
        if !binding.is_null() {
            return Ok(binding);
        }
        let peers = Self::valid_peers_sql();
        one(c,&format!("WITH valid AS ({peers}), rr AS (
            SELECT e.id send_id,e.rowid send_order,e.assignment_id,
                   json_extract(e.payload,'$.session_id') sid,json_extract(e.payload,'$.revision') revision,
                   coalesce(json_extract(e.payload,'$.source.chat_message_id'),json_extract(e.payload,'$.source_message_id')) source_message_id
            FROM effects e WHERE e.assignment_id=?1 AND e.kind='send' AND e.state IN ('sent','dispatching','unknown')
              AND json_extract(e.payload,'$.source.direct_message_id') IS NULL AND json_extract(e.payload,'$.direct_message_id') IS NULL
              AND json_extract(e.payload,'$.source.peer_message_id') IS NULL AND json_extract(e.payload,'$.peer_message_id') IS NULL)
            SELECT rr.send_id,rr.revision,rr.source_message_id,pm.host_request_id,'peer' origin_kind
            FROM valid pm JOIN effects r ON r.id=pm.effect_id JOIN rr ON rr.assignment_id=r.assignment_id
            WHERE pm.host_request_id=?2 AND pm.effect_state IN ('sent','dispatching','unknown')
              AND rr.sid=pm.recipient_session AND rr.revision=pm.recipient_revision AND rr.send_order<pm.effect_order
              AND typeof(rr.source_message_id)='text' AND trim(rr.source_message_id)!=''
              AND rr.source_message_id NOT LIKE 'direct:%' AND rr.source_message_id NOT LIKE 'peer:%'
              {NOT_SUPERSEDED_SEND_SQL} ORDER BY rr.send_order DESC LIMIT 1"),[aid,mid])
    }
    // Host acceptance only queues a follow-up. The Host's binding (or its history)
    // is the sole authority for which send actually ran in a particular Turn.
    const TASK_SENDS: &str = "SELECT a.id assignment_id,a.task_id,a.worker_profile,a.session_id,a.status,
            e.id send_id,e.rowid send_order,json_extract(e.payload,'$.host_request_id') host_request_id,
            coalesce(json_extract(e.payload,'$.source.chat_message_id'),
                     json_extract(e.payload,'$.source_message_id')) source_mid,
            json_extract(t.source,'$.chat_message_id') original_mid
        FROM assignments a JOIN tasks t ON t.id=a.task_id JOIN effects e ON e.assignment_id=a.id
        WHERE a.session_id IS NOT NULL AND a.status IN ('dispatched','running','waiting','send_rejected')
          AND t.status NOT IN ('done','cancelled','backlog') AND e.kind='send' AND e.state='sent'
          AND json_extract(e.payload,'$.session_id')=a.session_id
          AND json_extract(e.payload,'$.source.direct_message_id') IS NULL
          AND json_extract(e.payload,'$.direct_message_id') IS NULL
          AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
          AND json_extract(e.payload,'$.peer_message_id') IS NULL
          AND coalesce(json_extract(e.payload,'$.source.chat_message_id'),
                       json_extract(e.payload,'$.source_message_id'),'') NOT LIKE 'direct:%'
          AND NOT EXISTS (SELECT 1 FROM agent_direct_messages d WHERE d.session_id=a.session_id
              AND d.target_kind='worker' AND d.host_request_id=json_extract(e.payload,'$.host_request_id'))";

    pub fn upsert_agent_profile(&self, agent_id: &str, name: &str) -> Result<(), String> {
        self.tx(|c| {
            text(agent_id, "agent_id", 512)?;
            text(name, "name", 512)?;
            c.execute(
                "INSERT INTO agent_profiles(agent_id,name,updated_at) VALUES(?1,?2,?3)
                 ON CONFLICT(agent_id) DO UPDATE SET name=excluded.name,updated_at=excluded.updated_at",
                params![agent_id.trim(), name.trim(), now()],
            )?;
            Ok(())
        })
    }
    pub fn load_agent_profiles(&self) -> Result<HashMap<String, String>, String> {
        self.read(|c| load_agent_profiles_map(c, SchemaCaps::full()))
    }
    pub fn record_send_turn_binding(
        &self,
        send_id: &str,
        assignment_id: &str,
        session_id: &str,
        host_request_id: Option<&str>,
        turn_id: &str,
    ) -> Result<bool, String> {
        self.tx(|c| {
            text(send_id, "send_id", 512)?;
            text(assignment_id, "assignment_id", 512)?;
            text(session_id, "session_id", 512)?;
            text(turn_id, "turn_id", 512)?;
            let ts = now();
            let changed = c.execute(
                "INSERT INTO send_executions(send_id,assignment_id,session_id,host_request_id,turn_id,outcome,settled_at,updated_at)
                 VALUES(?1,?2,?3,?4,?5,NULL,NULL,?6)
                 ON CONFLICT(send_id) DO UPDATE SET
                   host_request_id=coalesce(excluded.host_request_id,send_executions.host_request_id),
                   turn_id=coalesce(excluded.turn_id,send_executions.turn_id),
                   updated_at=excluded.updated_at",
                params![send_id, assignment_id, session_id, host_request_id, turn_id, ts],
            )?;
            Ok(changed > 0)
        })
    }
    pub(crate) fn bind_task_send_turn(
        &self,
        session_id: &str,
        agent_id: &str,
        host_request_id: &str,
        turn_id: &str,
    ) -> Result<bool, String> {
        self.tx(|c| {
            text(session_id, "session_id", 512)?;
            text(agent_id, "agent_id", 512)?;
            text(host_request_id, "host_request_id", 512)?;
            text(turn_id, "turn_id", 512)?;
            let matched = rows(
                c,
                "SELECT e.id send_id, a.id assignment_id
                 FROM assignments a JOIN effects e ON e.assignment_id=a.id
                 WHERE a.session_id=?1 AND a.worker_profile=?2
                   AND e.kind='send' AND e.state IN ('sent','dispatching','unknown')
                   AND json_extract(e.payload,'$.session_id')=a.session_id
                   AND json_extract(e.payload,'$.host_request_id')=?3
                   AND json_extract(e.payload,'$.source.direct_message_id') IS NULL
                   AND json_extract(e.payload,'$.direct_message_id') IS NULL
                   AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
                   AND json_extract(e.payload,'$.peer_message_id') IS NULL
                   AND coalesce(json_extract(e.payload,'$.source.chat_message_id'),
                                json_extract(e.payload,'$.source_message_id'),'') NOT LIKE 'direct:%'",
                [session_id, agent_id, host_request_id],
            )?;
            let ts = now();
            let mut bound = false;
            for row in matched {
                let send_id = s(&row, "send_id");
                let aid = s(&row, "assignment_id");
                c.execute(
                    "INSERT INTO send_executions(send_id,assignment_id,session_id,host_request_id,turn_id,outcome,settled_at,updated_at)
                     VALUES(?1,?2,?3,?4,?5,NULL,NULL,?6)
                     ON CONFLICT(send_id) DO UPDATE SET
                       host_request_id=coalesce(excluded.host_request_id,send_executions.host_request_id),
                       turn_id=coalesce(excluded.turn_id,send_executions.turn_id),
                       updated_at=excluded.updated_at",
                    params![send_id, aid, session_id, host_request_id, turn_id, ts],
                )?;
                bound = true;
            }
            Ok(bound)
        })
    }
    pub fn record_send_turn_settlement(
        &self,
        session_id: &str,
        turn_id: &str,
        bound_message_ids: &[String],
        outcome: &str,
        finished_at: i64,
    ) -> Result<usize, String> {
        self.tx(|c| {
            Ok(Self::settle_sends_in(
                c,
                session_id,
                turn_id,
                bound_message_ids,
                outcome,
                finished_at,
            )?
            .len())
        })
    }
    fn settle_sends_in(
        c: &Connection,
        session_id: &str,
        turn_id: &str,
        bound_message_ids: &[String],
        outcome: &str,
        finished_at: i64,
    ) -> Db<Vec<Value>> {
        if session_id.trim().is_empty() || turn_id.trim().is_empty() {
            return Ok(Vec::new());
        }
        if !matches!(outcome, "completed" | "failed" | "cancelled") {
            return Err("invalid turn settlement outcome".into());
        }
        let ts = now();
        let settled_at = if finished_at > 0 { finished_at } else { ts };
        let ids_json = serde_json::to_string(bound_message_ids)?;
        let matched = rows(
            c,
            "SELECT DISTINCT e.id send_id, a.id assignment_id,
                    json_extract(e.payload,'$.host_request_id') host_request_id
             FROM assignments a
             JOIN effects e ON e.assignment_id=a.id
             LEFT JOIN send_executions sx ON sx.send_id=e.id
             WHERE a.session_id=?1
               AND e.kind='send' AND e.state IN ('sent','dispatching','unknown')
               AND json_extract(e.payload,'$.session_id')=a.session_id
               AND json_extract(e.payload,'$.source.direct_message_id') IS NULL
               AND json_extract(e.payload,'$.direct_message_id') IS NULL
               AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
               AND json_extract(e.payload,'$.peer_message_id') IS NULL
               AND coalesce(json_extract(e.payload,'$.source.chat_message_id'),
                            json_extract(e.payload,'$.source_message_id'),'') NOT LIKE 'direct:%'
               AND (
                    json_extract(e.payload,'$.host_request_id') IN (SELECT value FROM json_each(?3))
                    OR (sx.session_id=?1 AND sx.turn_id=?2)
               )",
            params![session_id, turn_id, ids_json],
        )?;
        for row in &matched {
            let send_id = s(row, "send_id");
            let aid = s(row, "assignment_id");
            let hreq = row["host_request_id"].as_str();
            c.execute(
                "INSERT INTO send_executions(send_id,assignment_id,session_id,host_request_id,turn_id,outcome,settled_at,updated_at)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT(send_id) DO UPDATE SET
                   host_request_id=coalesce(excluded.host_request_id,send_executions.host_request_id),
                   turn_id=coalesce(excluded.turn_id,send_executions.turn_id),
                   outcome=excluded.outcome,
                   settled_at=coalesce(send_executions.settled_at,excluded.settled_at),
                   updated_at=excluded.updated_at",
                params![send_id, aid, session_id, hreq, turn_id, outcome, settled_at, ts],
            )?;
        }
        Ok(matched)
    }
    /// Settlement and its pending inbox alert must commit together. Rotation
    /// removes the old session binding as soon as the outcome becomes visible.
    pub fn settle_worker_turn_and_enqueue_alerts(
        &self,
        event: &Value,
        messages: &[String],
    ) -> Result<bool, String> {
        let sid = s(event, "session_id");
        let turn = s(event, "turn_id");
        let agent = s(event, "agent_id");
        let outcome = s(event, "outcome");
        let finished_at = event["finished_at"].as_i64().unwrap_or_else(now);
        self.tx(|c| {
            text(sid, "session_id", 512)?;
            text(turn, "turn_id", 512)?;
            text(agent, "agent_id", 512)?;
            let profile: Option<String> = c
                .query_row(
                    "SELECT worker_profile FROM assignments WHERE session_id=?",
                    [sid],
                    |r| r.get(0),
                )
                .optional()?;
            if profile.as_deref() != Some(agent) {
                return Ok(false);
            }
            let matched = Self::settle_sends_in(c, sid, turn, messages, outcome, finished_at)?;
            // Include persisted message.bound identities when the completion
            // contains only a partial set of message IDs.
            let requests: Vec<_> = matched
                .iter()
                .filter_map(|row| row["host_request_id"].as_str().map(str::to_owned))
                .collect();
            let targets = Self::alert_targets(c, sid, turn, &requests, outcome)?;
            let Some(target) = targets.first() else {
                return Ok(false);
            };
            let aid = s(target, "assignment_id");
            let tid = s(target, "task_id");
            let mut rid = format!("worker-alert-{aid}-{turn}");
            if rid.len() > 480 {
                let mut end = 480;
                while !rid.is_char_boundary(end) {
                    end -= 1;
                }
                rid.truncate(end);
            }
            let mut body = event.clone();
            for key in [
                "task_id",
                "assignment_id",
                "send_id",
                "host_request_id",
                "turn_report_id",
                "last_report_id",
            ] {
                body[key] = target[key].clone();
            }
            body["notice"] = concat!(
                "Host retries exhausted or not applicable. Check task and Worker state; ",
                "decide whether an authorized bounded continuation is appropriate or ",
                "report the blockage to the user. This event is not user authorization."
            )
            .into();
            // This pending inbox event is the notification. Only Worker reports
            // need a separate notify effect to create an inbox event.
            Self::enqueue_in(
                c,
                &rid,
                &body.to_string(),
                target["parent"].as_str(),
                Some(tid),
                "worker_alert",
            )?;
            Ok(true)
        })
    }
    pub(crate) fn worker_alert_candidates(&self) -> Result<Vec<Value>, String> {
        self.all(
            &format!(
                "WITH sends AS ({})
                 SELECT assignment_id,session_id,worker_profile,host_request_id FROM sends s
                 WHERE host_request_id IS NOT NULL AND NOT EXISTS (
                     SELECT 1 FROM chat_messages m WHERE m.direction='report' AND m.kind='worker_alert'
                       AND CASE WHEN json_valid(m.text) THEN json_extract(m.text,'$.send_id') END=s.send_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM send_executions sx
                      WHERE sx.send_id=s.send_id AND sx.outcome IS NOT NULL
                        AND EXISTS (SELECT 1 FROM reports r WHERE r.assignment_id=s.assignment_id
                            AND r.turn_id=sx.turn_id
                            AND (sx.outcome='completed' OR r.kind IN ('ready','completed','paused','blocked','waiting','question','failed'))))
                 ORDER BY session_id,send_order",
                Self::TASK_SENDS
            ),
            [],
        )
    }
    pub fn worker_turn_alert_targets(
        &self,
        session_id: &str,
        turn_id: &str,
        bound_message_ids: &[String],
        outcome: &str,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| Self::alert_targets(c, session_id, turn_id, bound_message_ids, outcome))
    }
    fn alert_targets(
        c: &Connection,
        session_id: &str,
        turn_id: &str,
        bound_message_ids: &[String],
        outcome: &str,
    ) -> Db<Vec<Value>> {
        if bound_message_ids.is_empty() || turn_id.trim().is_empty() {
            return Ok(Vec::new());
        }
        // session_id is unique on assignments; multiple bound task messages share
        // one Turn and one alert. Use the first participating send as its parent.
        rows(
            c,
            &format!("WITH sends AS ({})
             SELECT l.assignment_id,l.task_id,l.worker_profile,l.send_id,l.host_request_id,
                    coalesce(src.id,original.id) parent,
                    (SELECT r.id FROM reports r
                     WHERE r.assignment_id=l.assignment_id AND r.turn_id=?2
                     ORDER BY r.created_at DESC,r.rowid DESC LIMIT 1) turn_report_id,
                    (SELECT r.id FROM reports r LEFT JOIN report_revisions rr ON rr.report_id=r.id
                     WHERE r.assignment_id=l.assignment_id AND (rr.source_message_id IS NULL
                         OR rr.source_message_id=coalesce(src.id,original.id))
                     ORDER BY r.created_at DESC,r.rowid DESC LIMIT 1) last_report_id
             FROM sends l
             LEFT JOIN chat_messages src ON src.direction='user' AND src.id=l.source_mid
             LEFT JOIN chat_messages original ON original.direction='user' AND original.id=l.original_mid
             WHERE l.session_id=?1 AND l.host_request_id IN (SELECT value FROM json_each(?4))
               AND (?3 IN ('failed','cancelled') OR (?3='completed' AND l.status IN ('dispatched','running')))
               AND NOT EXISTS (SELECT 1 FROM reports r
                   WHERE r.assignment_id=l.assignment_id AND r.turn_id=?2
                     AND (?3='completed' OR r.kind IN ('ready','completed','paused','blocked','waiting','question','failed')))
               AND NOT EXISTS (SELECT 1 FROM chat_messages m WHERE m.direction='report'
                    AND m.kind='worker_alert' AND m.id='report-worker-alert-'||l.assignment_id||'-'||?2)
             ORDER BY l.send_order LIMIT 1", Self::TASK_SENDS),
            params![session_id, turn_id, outcome, serde_json::to_string(bound_message_ids)?],
        )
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
                "SELECT revision,source_message_id,send_id,origin_kind FROM report_revisions WHERE report_id=?",
                [id],
            )
        })
    }
    pub fn get_report(&self, id: &str) -> Result<Value, String> {
        self.read(|c| report(c, id))
    }
    pub fn list_reports(&self, id: &str, n: usize) -> Result<Vec<Value>, String> {
        self.read(|c| {
            Ok(rows(
                c,
                "SELECT r.* FROM reports r JOIN assignments a ON a.id=r.assignment_id WHERE a.task_id=? ORDER BY
                r.created_at DESC,r.id DESC LIMIT ?",
                params![id, bounded(n, 100)?],
            )?
            .into_iter()
            .map(normalize_report_value)
            .collect())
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
        self.add_report_with_waiting(
            sid, tid, cid, kind, summary, evidence, next, None, binding, strict,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub fn add_report_with_waiting(
        &self,
        sid: &str,
        tid: &str,
        cid: &str,
        kind: &str,
        summary: &str,
        evidence: &Value,
        next: Option<&str>,
        waiting_for: Option<&str>,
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
            if let Some(wf) = waiting_for {
                if kind != "paused" {
                    return Err("waiting_for is only allowed when kind is paused".into());
                }
                if !WAITING_FOR.contains(&wf) {
                    return Err("invalid waiting_for".into());
                }
            }
            let a = required(one(c, "SELECT * FROM assignments WHERE session_id=?", [sid])?, "assignment")?;
            let old = one(c, "SELECT * FROM reports WHERE session_id=? AND turn_id=? AND call_id=?", [sid, tid, cid])?;
            if !old.is_null() {
                if strict
                    && (old["kind"] != kind
                        || old["summary"] != summary
                        || &old["evidence"] != evidence
                        || old["next_step"].as_str() != next
                        || old["waiting_for"].as_str() != waiting_for)
                {
                    return Err("report call identity reused with different arguments".into());
                }
                return Ok(dupe(report(c, s(&old, "id"))?));
            }
            let id = random_hex::<16>()?;
            let t = now();
            let aid = s(&a, "id");
            let task_id = s(&a, "task_id");
            c.execute(
                "INSERT INTO reports(id,assignment_id,session_id,turn_id,call_id,kind,summary,evidence,next_step,created_at,waiting_for) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                params![id, aid, sid, tid, cid, kind, summary, encode(evidence)?, next, t, waiting_for],
            )?;
            let rep_rowid = c.last_insert_rowid();
            // A sender can retire or rotate during Host I/O. Only this write
            // transaction authorizes changes; stale evidence remains readable.
            let request = binding["host_request_id"].as_str();
            let binding = if let Some(mid) = request
                && Self::report_binding_in(c, aid, mid)? != *binding
            {
                &Value::Null
            } else {
                binding
            };
            let is_direct_src = binding["source_message_id"]
                .as_str()
                .is_some_and(|s| s.starts_with("direct:"));
            let binding_send_id: Option<String> = if is_direct_src {
                None
            } else {
                binding["send_id"]
                    .as_str()
                    .filter(|x| !x.trim().is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        binding["revision"].as_i64().and_then(|_| {
                            c.query_row(
                                "SELECT send_id FROM send_executions
                                 WHERE assignment_id=?1 AND session_id=?2 AND turn_id=?3
                                 ORDER BY rowid DESC LIMIT 1",
                                params![aid, sid, tid],
                                |r| r.get::<_, String>(0),
                            )
                            .optional()
                            .ok()
                            .flatten()
                        })
                    })
            };
            if strict || is_direct_src || request.is_some() {
                c.execute(
                    "INSERT INTO report_revisions(report_id,revision,source_message_id,send_id,origin_kind) VALUES(?1,?2,?3,?4,?5)",
                    params![
                        id,
                        binding["revision"].as_i64(),
                        binding["source_message_id"].as_str(),
                        binding_send_id.as_deref(),
                        if is_direct_src { Some("direct") } else { binding["origin_kind"].as_str() }
                    ],
                )?;
            }
            let superseded = report_superseded_by_newer_send(
                c,
                SchemaCaps::full(),
                aid,
                rep_rowid,
                t,
                binding_send_id.as_deref(),
            )?;
            let mut r = report(c, &id)?;
            if superseded {
                r["current"] = json!(false);
            }
            let relevant = !superseded && r["current"] == true && dispatch(&task(c, task_id)?);
            let is_waiting_dependency = kind == "paused" && waiting_for == Some("dependency");
            if relevant {
                match kind {
                    "ready" => {
                        c.execute("UPDATE tasks SET status='review',blocked_reason=NULL,updated_at=? WHERE id=?", params![t, task_id])?;
                    }
                    "paused" if is_waiting_dependency => {}
                    "paused" | "failed" => {
                        c.execute(
                            "UPDATE tasks SET status=CASE WHEN status='review' THEN 'in_progress' ELSE status END,blocked_reason=?,updated_at=? WHERE id=?",
                            params![summary, t, task_id],
                        )?;
                    }
                    _ => (),
                }
            }
            if kind != "progress"
                && !is_waiting_dependency
                && active(s(&a, "status"))
                && (relevant || strict)
            {
                effect(c, "notify", aid, json!({"report_id":id,"task_id":task_id,"assignment_id":aid}))?;
            }
            r["duplicate"] = json!(false);
            Ok(r)
        })
    }
    pub fn list_project_peers(&self, from_assignment_id: &str) -> Result<Vec<Value>, String> {
        self.read(|c| {
            let from_a = by_id(c, "assignments", from_assignment_id)?;
            if !active(s(&from_a, "status")) {
                return Err("assignment is not active".into());
            }
            let from_t = task(c, s(&from_a, "task_id"))?;
            let scope = validate_project_scope(s(&from_t, "scope"))?;
            let peers = rows(
                c,
                &format!(
                    "SELECT a.id assignment_id, a.task_id, t.title task_title, a.status, a.worker_profile,
                            a.role, a.label
                     FROM assignments a JOIN tasks t ON t.id=a.task_id
                     WHERE t.scope=?1 AND a.id!=?2
                       AND a.status IN {ACTIVE}
                       AND t.status NOT IN ('done','cancelled','backlog')
                     ORDER BY a.created_at ASC, a.id ASC"
                ),
                [scope, from_assignment_id],
            )?;
            let mut out = Vec::with_capacity(peers.len());
            for mut row in peers {
                let aid = s(&row, "assignment_id").to_owned();
                let short_id: String = aid.chars().take(6).collect();
                row["short_id"] = json!(short_id);
                let (last_report_kind, waiting_for) = match latest_authoritative_report(c, &aid)? {
                    Some((kind, wf, _)) => (Some(normalize_report_kind(&kind).to_owned()), wf),
                    None => (None, None),
                };
                row["last_report_kind"] = json!(last_report_kind);
                row["waiting_for"] = json!(waiting_for);
                out.push(row);
            }
            Ok(out)
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub fn send_peer_message(
        &self,
        from_assignment_id: &str,
        to: &str,
        body: &str,
        kind: &str,
        in_reply_to: Option<&str>,
        run_request_id: Option<&str>,
        call_session: &str,
        call_turn: &str,
        call_id: &str,
    ) -> Result<Value, String> {
        self.send_peer_with_mode(
            from_assignment_id,
            to,
            body,
            kind,
            in_reply_to,
            run_request_id,
            call_session,
            call_turn,
            call_id,
            "follow_up",
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub fn send_peer_with_mode(
        &self,
        from_assignment_id: &str,
        to: &str,
        body: &str,
        kind: &str,
        in_reply_to: Option<&str>,
        run_request_id: Option<&str>,
        call_session: &str,
        call_turn: &str,
        call_id: &str,
        mode: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(from_assignment_id, "from_assignment_id", 512)?;
            text(to, "to", 512)?;
            text(body, "text", 8192)?;
            if !PEER_KINDS.contains(&kind) {
                return Err("invalid peer message kind: must be question, reply, or note".into());
            }
            if let Some(ref_id) = in_reply_to {
                text(ref_id, "in_reply_to", 512)?;
            }
            let has_call_id = !call_session.trim().is_empty()
                && !call_turn.trim().is_empty()
                && !call_id.trim().is_empty();
            if !matches!(mode, "steer" | "follow_up") {
                return Err("invalid delivery mode".into());
            }
            let group = to.trim() == "peers";
            let keys = [call_session, call_turn, call_id];
            let args = json!(["peer", from_assignment_id, to, body, kind, in_reply_to, mode]);
            if group && !has_call_id {
                return Err("group message requires a call identity".into());
            }
            if has_call_id && let Some(old) = replay_call(c, keys, &args)? {
                return Ok(old);
            }
            if has_call_id {
                let old = one(
                    c,
                    "SELECT * FROM peer_messages WHERE call_session=?1 AND call_turn=?2 AND call_id=?3",
                    [call_session, call_turn, call_id],
                )?;
                if !old.is_null() {
                    let previous = by_id(c, "effects", s(&old, "effect_id"))?;
                    if group || delivery_mode(&previous["payload"])? != mode
                        || old["from_assignment_id"] != from_assignment_id
                        || old["kind"] != kind
                        || old["text"] != body
                        || old["in_reply_to"].as_str() != in_reply_to
                    {
                        return Err(
                            "peer message call identity reused with different arguments".into(),
                        );
                    }
                    let raw_to = to.trim();
                    let to_matches_old = if let Some(saved_to) = old["requested_to"]
                        .as_str()
                        .filter(|x| !x.trim().is_empty())
                    {
                        saved_to == raw_to
                    } else {
                        let clean_to = raw_to.trim_start_matches('#');
                        let old_to_aid = s(&old, "to_assignment_id");
                        let old_to_tid = s(&old, "to_task_id");
                        old_to_aid == clean_to
                            || old_to_tid == clean_to
                            || (clean_to.len() >= 6
                                && (old_to_aid.starts_with(clean_to)
                                    || old_to_tid.starts_with(clean_to)))
                    };
                    if !to_matches_old {
                        return Err(
                            "peer message call identity reused with different arguments".into(),
                        );
                    }
                    return Ok(dupe(old));
                }
            }
            let from_a = by_id(c, "assignments", from_assignment_id)?;
            if !active(s(&from_a, "status")) || from_a["session_id"] != call_session {
                return Err("sender assignment is not active or sender session changed".into());
            }
            let from_task_id = s(&from_a, "task_id");
            let from_t = task(c, from_task_id)?;
            if !dispatch(&from_t) {
                return Err("sender task is not active".into());
            }
            let scope = validate_project_scope(s(&from_t, "scope"))?;
            let from_rev = from_t["revision"].as_i64().unwrap_or(1);
            let candidates = rows(
                c,
                &format!(
                    "SELECT a.id assignment_id, a.task_id, a.session_id, a.status, t.title task_title,
                            coalesce(tr.revision, 1) revision
                     FROM assignments a
                     JOIN tasks t ON t.id=a.task_id
                     LEFT JOIN task_revisions tr ON tr.task_id=t.id
                     WHERE t.scope=?1 AND a.status IN {ACTIVE}
                       AND t.status NOT IN ('done','cancelled','backlog')
                     ORDER BY a.created_at ASC, a.id ASC"
                ),
                [scope],
            )?;
            let raw_to = to.trim();
            let clean_to = raw_to.trim_start_matches('#');
            let matches_target = |row: &Value| -> bool {
                let aid = s(row, "assignment_id");
                let tid = s(row, "task_id");
                let title = s(row, "task_title");
                aid == clean_to
                    || tid == clean_to
                    || title == raw_to
                    || (clean_to.len() >= 6 && (aid.starts_with(clean_to) || tid.starts_with(clean_to)))
            };
            let matched_all: Vec<Value> = candidates.into_iter().filter(|r| {
                if group {
                    worker_available(r) && r["assignment_id"] != from_assignment_id
                } else {
                    matches_target(r)
                }
            }).collect();
            if matched_all.len() == 1 && s(&matched_all[0], "assignment_id") == from_assignment_id {
                return Err("cannot send peer message to self".into());
            }
            let matched: Vec<Value> = matched_all
                .into_iter()
                .filter(|r| s(r, "assignment_id") != from_assignment_id)
                .collect();
            if matched.is_empty() {
                return Err("peer target not found among active Workers in current project".into());
            }
            if !group && matched.len() > 1 {
                return Err("ambiguous peer target; specify full assignment_id or task_id".into());
            }
            if let Some(ref_id) = in_reply_to {
                let exists: bool = c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM peer_messages WHERE id=?1 AND project_scope=?2)",
                    [ref_id, scope],
                    |r| r.get(0),
                )?;
                if !exists {
                    return Err("in_reply_to peer message not found in current project".into());
                }
            }
            let mut sent = Vec::new();
            for target in &matched {
                let to_aid = s(target, "assignment_id");
                let to_tid = s(target, "task_id");
                let to_sid = target["session_id"]
                    .as_str()
                    .filter(|x| !x.trim().is_empty())
                    .ok_or("target peer Worker session is not ready yet")?;
                let to_rev = target["revision"].as_i64().unwrap_or(1);
                let resolved_run_req = if let Some(mid) = run_request_id.map(str::trim)
                    .filter(|s| !s.is_empty() && !s.starts_with("direct:") && !s.starts_with("peer:"))
                {
                    Some(mid.to_owned())
                } else if let Some(parent) = in_reply_to {
                    // Only inherit an explicitly correlated, delivered reverse edge.
                    // Never guess by assignment or by most recent task dispatch.
                    c.query_row(&format!("SELECT run_request_id FROM ({})
                         WHERE id=?1 AND to_assignment_id=?2 AND from_assignment_id=?3
                           AND recipient_session=?4 AND effect_state='sent' AND state='delivered'",
                         Self::valid_peers_sql()),
                         params![parent, from_assignment_id, to_aid, call_session],
                         |r| r.get::<_, Option<String>>(0),
                    ).optional()?.flatten()
                } else {
                    None
                };
                let pm_id = random_hex::<16>()?;
                let ts = now();
                let (cs, ct, ci) = if has_call_id && !group {
                    (Some(call_session), Some(call_turn), Some(call_id))
                } else {
                    (Some(call_session), None, None)
                };
                let src = if has_call_id && !group {
                    json!({
                        "kind": "peer",
                        "peer_message_id": pm_id,
                        "session_id": call_session,
                        "turn_id": call_turn,
                        "call_id": call_id,
                    })
                } else {
                    json!({
                        "kind": "peer",
                        "peer_message_id": pm_id,
                    })
                };
                c.execute(
                    "INSERT INTO peer_messages(id,project_scope,run_request_id,from_assignment_id,from_task_id,to_assignment_id,to_task_id,kind,in_reply_to,text,effect_id,state,created_at,delivered_at,call_session,call_turn,call_id,requested_to)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,NULL,'queued',?11,NULL,?12,?13,?14,?15)",
                    params![
                        pm_id,
                        scope,
                        resolved_run_req,
                        from_assignment_id,
                        from_task_id,
                        to_aid,
                        to_tid,
                        kind,
                        in_reply_to,
                        body,
                        ts,
                        cs,
                        ct,
                        ci,
                        raw_to
                    ],
                )?;
                let eff = effect(
                    c,
                    "send",
                    to_aid,
                    json!({
                        "session_id": to_sid,
                        "prompt": body,
                        "peer_message_id": pm_id,
                        "peer_kind": kind,
                        "mode": mode,
                        "from_assignment_id": from_assignment_id,
                        "from_task_id": from_task_id,
                        "from_task_title": s(&from_t, "title"),
                        "peer_from_revision": from_rev,
                        "peer_to_revision": to_rev,
                        "in_reply_to": in_reply_to,
                        "source": src,
                    }),
                )?;
                let eff_id = s(&eff, "id");
                c.execute(
                    "UPDATE peer_messages SET effect_id=?1 WHERE id=?2",
                    [eff_id, pm_id.as_str()],
                )?;
                if !group {
                    let mut row = by_id(c, "peer_messages", &pm_id)?;
                    row["duplicate"] = json!(false);
                    return Ok(row);
                }
                sent.push(json!({"id":pm_id,"to_assignment_id":to_aid,"effect_id":eff_id}));
            }
            save_call(c, keys, args, json!({"scope":scope,"sent":sent,"duplicate":false}))
        })
    }
    pub fn validate_peer_delivery(&self, peer_message_id: &str) -> Result<(), String> {
        self.read(|c| {
            let peers = Self::valid_peers_sql();
            let valid: bool = c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM ({peers}) WHERE id=?1
                    AND effect_state IN ('pending','dispatching','sent','unknown'))"
                ),
                [peer_message_id],
                |r| r.get(0),
            )?;
            if !valid {
                return Err("peer assignment, session, project or revision changed".into());
            }
            Ok(())
        })
    }
    fn paused_authority(
        c: &Connection,
        ctx: &Value,
        report_id: &str,
        expected: Option<&str>,
        claim: PauseClaim,
    ) -> Db<(Value, Value, String)> {
        let [sid, tid, _] = identity(ctx)?;
        if !c.query_row(
            "SELECT EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?)",
            [sid],
            |r| r.get::<_, bool>(0),
        )? {
            return Err("only bound Router may coordinate Workers".into());
        }
        let report_msg = chat(c, &format!("report-{report_id}"))?;
        let directly_claimed = owned(&report_msg, sid, tid)
            && (report_msg["state"] == "claimed" || claim == PauseClaim::DispatchReceipt);
        let result_claimed = !directly_claimed
            && claim == PauseClaim::LiveOrHelperResult
            && c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM chat_messages m JOIN ({PAUSED_RESULTS}) d
                ON m.report_id='helper-'||d.result_message_id AND m.reply_to=d.source_message_id
                WHERE m.direction='report' AND m.kind='helper_result' AND m.state='claimed'
                  AND m.claim_session=?1 AND m.claim_turn=?2 AND d.paused_report_id=?3)"
                ),
                [sid, tid, report_id],
                |r| r.get::<_, bool>(0),
            )?;
        if report_msg["direction"] != "report"
            || report_msg["report_id"] != report_id
            || !(directly_claimed || result_claimed)
        {
            return Err(
                "clarify requires a currently claimed report input matching report_id".into(),
            );
        }
        let rep = report(c, report_id)?;
        if normalize_report_kind(s(&rep, "kind")) != "paused" {
            return Err("clarify is only allowed for a paused Worker report".into());
        }
        if rep["waiting_for"].as_str() == Some("dependency") {
            return Err(
                "clarify is not allowed for a paused report waiting on peer dependency".into(),
            );
        }
        let aid = s(&rep, "assignment_id");
        if expected.is_some_and(|id| id != aid) {
            return Err("report_id does not belong to the specified assignment_id".into());
        }
        let a = by_id(c, "assignments", aid)?;
        if !worker_available(&a) {
            return Err("assignment not available for clarify".into());
        }
        let worker_sid = s(&a, "session_id");
        if rep["session_id"] != worker_sid {
            return Err("paused report belongs to a previous Worker session".into());
        }
        let task_id = s(&a, "task_id");
        let t = task(c, task_id)?;
        if s(&t, "status") != "in_progress" {
            return Err("clarify requires the task to be in_progress".into());
        }
        let rev = t["revision"].as_i64().unwrap_or(1);
        if rep["current"] != true {
            return Err("clarify requires a current report on the active task revision".into());
        }
        let prov = one(
            c,
            "SELECT revision,source_message_id,send_id,origin_kind FROM report_revisions WHERE report_id=?",
            [report_id],
        )?;
        if prov["origin_kind"].as_str() != Some("formal") {
            return Err(
                "peer, direct or unverified report cannot authorize Worker coordination".into(),
            );
        }
        let (Some(rep_rev), Some(raw_src_mid)) = (
            prov["revision"].as_i64(),
            prov["source_message_id"].as_str(),
        ) else {
            return Err(
                "clarify requires verified report provenance (revision and source_message_id)"
                    .into(),
            );
        };
        let rep_send_id = prov["send_id"].as_str();
        if rep_rev != rev {
            return Err("clarify report revision does not match current task revision".into());
        }
        let (rep_rowid, rep_created_at): (i64, i64) = c.query_row(
            "SELECT rowid, created_at FROM reports WHERE id=?1",
            [report_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if report_superseded_by_newer_send(
            c,
            SchemaCaps::full(),
            aid,
            rep_rowid,
            rep_created_at,
            rep_send_id,
        )? {
            return Err(
                "clarify rejected: report has been superseded by a newer task dispatch".into(),
            );
        }
        let latest_rid: Option<String> = c
            .query_row(
                "SELECT r.id FROM reports r
                     LEFT JOIN report_revisions rr ON rr.report_id=r.id
                     WHERE r.assignment_id=?1
                       AND coalesce(rr.source_message_id,'') NOT LIKE 'direct:%'
               AND coalesce(rr.source_message_id,'') NOT LIKE 'peer:%'
               AND ((rr.report_id IS NULL AND ?2=1) OR rr.revision=?2)
                     ORDER BY r.created_at DESC, r.rowid DESC LIMIT 1",
                params![aid, rev],
                |r| r.get(0),
            )
            .optional()?;
        if latest_rid.as_deref() != Some(report_id) {
            return Err("clarify requires the latest report for this assignment revision".into());
        }
        let orig_mid = raw_src_mid.trim();
        if orig_mid.is_empty() || orig_mid.starts_with("direct:") || orig_mid.starts_with("peer:") {
            return Err("clarify requires a direct user-authorized task report provenance".into());
        }
        let orig_user = chat(c, orig_mid)?;
        if orig_user["direction"] != "user" {
            return Err("original authorization message is not a user input".into());
        }
        let task_scope = s(&t, "scope");
        if let Some(msg_scope) = resolve_user_msg_explicit_project(c, orig_mid)?
            && msg_scope != task_scope
        {
            return Err(format!(
                "authorization user message belongs to project '{msg_scope}', not '{task_scope}'"
            )
            .into());
        }
        let has_auth_send: bool = c.query_row(
            "SELECT EXISTS(
                     SELECT 1 FROM effects e
                     WHERE e.kind='send' AND e.assignment_id=?1
                       AND e.state IN ('sent','dispatching','unknown')
                       AND (?4 IS NULL OR e.id=?4)
                       AND (json_type(e.payload,'$.session_id') IS NULL OR json_extract(e.payload,'$.session_id')=?5)
                       AND json_extract(e.payload,'$.source.direct_message_id') IS NULL
                       AND json_extract(e.payload,'$.direct_message_id') IS NULL
                       AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
                       AND json_extract(e.payload,'$.peer_message_id') IS NULL
                       AND coalesce(json_extract(e.payload,'$.source.chat_message_id'),
                                    json_extract(e.payload,'$.source_message_id'))=?2
                       AND (json_extract(e.payload,'$.revision')=?3
                            OR (json_extract(e.payload,'$.revision') IS NULL AND ?3=1))
                 )",
            params![aid, orig_mid, rev, rep_send_id, worker_sid],
            |r| r.get(0),
        )?;
        if !has_auth_send {
            return Err(
                    "report source_message_id does not match any authorized task send on this assignment"
                        .into(),
                );
        }
        Ok((a, t, orig_mid.to_owned()))
    }
    pub(crate) fn verify_helper_report(&self, ctx: &Value, rid: &str) -> Result<(), String> {
        self.read(|c| Self::paused_authority(c, ctx, rid, None, PauseClaim::Live).map(|_| ()))
    }
    fn coordination_source(
        c: &Connection,
        ctx: &Value,
        args: &Value,
        scope: &str,
        chat_mode: bool,
    ) -> Db<Value> {
        let [sid, tid, _] = identity(ctx)?;
        let mut source = ctx.clone();
        let mid = match (
            args["source_message_id"].as_str(),
            args["report_id"].as_str(),
        ) {
            (Some(mid), None) => {
                let m = chat(c, mid)?;
                if m["direction"] != "user"
                    || m["state"] != "claimed"
                    || !owned(&m, sid, tid)
                    || resolve_user_msg_explicit_project(c, mid)?.is_some_and(|p| p != scope)
                {
                    return Err("requires a claimed user message in this project".into());
                }
                mid.to_owned()
            }
            (None, Some(rid)) => {
                let (_, t, mid) =
                    Self::paused_authority(c, ctx, rid, None, PauseClaim::LiveOrHelperResult)?;
                if t["scope"] != scope {
                    return Err("report belongs to another project".into());
                }
                mid
            }
            (None, None) if !chat_mode => return Ok(source),
            _ => return Err("provide exactly one source_message_id or report_id".into()),
        };
        source["chat_message_id"] = mid.into();
        Ok(source)
    }
    pub(crate) fn replay_cancel(&self, ctx: &Value, args: &Value) -> Result<Option<Value>, String> {
        self.read(|c| replay_call(c, identity(ctx)?, args))
    }
    fn cancel_target_in(c: &Connection, ctx: &Value, args: &Value, chat_mode: bool) -> Db<Value> {
        let a = by_id(c, "assignments", s(args, "assignment_id"))?;
        let t = task(c, s(&a, "task_id"))?;
        if !active(s(&a, "status")) || !dispatch(&t) || !a["session_id"].is_string() {
            return Err("assignment not active".into());
        }
        Self::coordination_source(c, ctx, args, s(&t, "scope"), chat_mode)?;
        Ok(a)
    }
    pub(crate) fn cancel_assignment_target(
        &self,
        ctx: &Value,
        args: &Value,
        chat_mode: bool,
    ) -> Result<Value, String> {
        self.read(|c| Self::cancel_target_in(c, ctx, args, chat_mode))
    }
    // Reserve the exact turn before Host I/O. A crash or ambiguous receipt
    // leaves this call fenced, even if another turn subsequently starts.
    pub(crate) fn record_cancel(
        &self,
        ctx: &Value,
        args: &Value,
        chat_mode: bool,
        row: &Value,
    ) -> Result<(), String> {
        self.tx(|c| {
            let current = Self::cancel_target_in(c, ctx, args, chat_mode)?;
            if current["session_id"] != row["session_id"] {
                return Err("Worker session changed before cancel".into());
            }
            if !prior(c, "effects", ctx)?.is_null() {
                return Err("cancel call identity reused".into());
            }
            save_call(c, identity(ctx)?, args.clone(), row.clone())?;
            Ok(())
        })
    }
    pub(crate) fn finish_cancel(&self, ctx: &Value, row: &Value) -> Result<(), String> {
        self.tx(|c|{
            let [sid,tid,cid]=identity(ctx)?;
            let n=c.execute("UPDATE chat_calls SET result=?1 WHERE session_id=?2 AND turn_id=?3 AND call_id=?4
                AND json_extract(result,'$.uncertain')=1 AND json_extract(result,'$.operation_id')=?5",
                params![row.to_string(),sid,tid,cid,s(row,"operation_id")])?;
            if n!=1 {return Err("turn.cancel reservation changed".into());}
            Ok(())
        })
    }
    pub fn broadcast(&self, ctx: &Value, args: &Value, chat_mode: bool) -> Result<Value, String> {
        self.tx(|c| {
            let keys = identity(ctx)?;
            let bound: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?)",
                [keys[0]],
                |r| r.get(0),
            )?;
            if !bound {
                return Err("only bound Router may broadcast".into());
            }
            let scope = validate_project_scope(s(args, "scope"))?;
            let prompt = s(args, "prompt");
            text(prompt, "prompt", 32768)?;
            let mode = delivery_mode(args)?;
            if let Some(old) = replay_call(c, keys, args)? {
                return Ok(old);
            }
            if !prior(c, "effects", ctx)?.is_null() {
                return Err("call identity already used by an individual send".into());
            }
            let mut source = Self::coordination_source(c, ctx, args, scope, chat_mode)?;
            // Only the group owns the call identity. Each send has a separate Host request ID.
            source["group_call_id"] = keys[2].into();
            source.as_object_mut().unwrap().remove("call_id");
            let mut sent = Vec::new();
            let mut skipped = Vec::new();
            let workers = rows(
                c,
                &format!(
                    "SELECT a.*,t.status task_status,coalesce(tr.revision,1) revision
                 FROM assignments a JOIN tasks t ON t.id=a.task_id
                 LEFT JOIN task_revisions tr ON tr.task_id=t.id
                 WHERE t.scope=? AND a.status IN {ACTIVE} AND t.status NOT IN ('done','cancelled')
                 ORDER BY a.rowid"
                ),
                [scope],
            )?;
            for a in workers {
                let aid = s(&a, "id");
                let status = s(&a, "task_status");
                if !matches!(status, "in_progress" | "blocked" | "todo") || !worker_available(&a) {
                    let reason = if matches!(status, "review" | "backlog") {
                        status
                    } else {
                        "unbound"
                    };
                    skipped.push(json!({"assignment_id":aid,"reason":reason}));
                    continue;
                }
                let after: i64 = c.query_row(
                    "SELECT coalesce(max(rowid),0) FROM reports WHERE assignment_id=?",
                    [aid],
                    |r| r.get(0),
                )?;
                link(c, s(&a, "task_id"), &source)?;
                let e = effect(
                    c,
                    "send",
                    aid,
                    json!({
                        "source":source,"source_message_id":source["chat_message_id"],
                        "session_id":a["session_id"],"prompt":prompt,"mode":mode,
                        "revision":a["revision"],"broadcast":true,"scope":scope,
                        "clarified_report_id":args["report_id"],"after_report_rowid":after
                    }),
                )?;
                sent.push(json!({"assignment_id":aid,"effect_id":e["id"]}));
            }
            save_call(
                c,
                keys,
                args.clone(),
                json!({"scope":scope,"sent":sent,"skipped":skipped}),
            )
        })
    }
    pub fn queue_clarify_send(
        &self,
        aid: &str,
        report_id: &str,
        prompt: &str,
        ctx: &Value,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(aid, "assignment_id", 512)?;
            text(report_id, "report_id", 480)?;
            text(prompt, "prompt", 32768)?;
            let [sid, tid, cid] = identity(ctx)?;
            let router: Option<String> = c
                .query_row(
                    "SELECT value FROM settings WHERE key='router_session'",
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            if router.as_deref() != Some(sid) {
                return Err("only the bound Router may call clarify".into());
            }
            let old = prior(c, "effects", ctx)?;
            if !old.is_null() {
                if old["assignment_id"] != aid
                    || delivery_mode(&old["payload"])? != delivery_mode(ctx)?
                    || old["payload"]["prompt"] != prompt
                    || old["payload"]["clarified_report_id"] != report_id
                {
                    return Err("clarify call identity reused with different arguments".into());
                }
                return Ok(dupe(old));
            }
            let (a, t, orig_mid) = Self::paused_authority(c, ctx, report_id, Some(aid), PauseClaim::LiveOrHelperResult)?;
            let task_id = s(&a, "task_id");
            let rev = &t["revision"];
            let after_report_rowid: i64 = c.query_row(
                "SELECT coalesce(max(rowid), 0) FROM reports WHERE assignment_id=?1",
                [aid],
                |r| r.get(0),
            )?;
            let ts = now();
            c.execute(
                "UPDATE tasks SET blocked_reason=NULL,updated_at=?1 WHERE id=?2",
                params![ts, task_id],
            )?;
            c.execute(
                "UPDATE effects SET state='done',updated_at=?1
                 WHERE kind='notify' AND state='sent' AND json_extract(payload,'$.report_id')=?2",
                params![ts, report_id],
            )?;
            let clarify_source = json!({
                "host_id": ctx["host_id"],
                "agent_id": ctx["agent_id"],
                "session_id": sid,
                "turn_id": tid,
                "call_id": cid,
                "chat_message_id": orig_mid,
                "clarified_report_id": report_id,
            });
            effect(
                c,
                "send",
                aid,
                json!({
                    "session_id": a["session_id"],
                    "prompt": prompt,
                    "source": clarify_source,"mode":delivery_mode(ctx)?,"source_message_id":orig_mid,
                    "revision": rev,
                    "clarified_report_id": report_id,
                    "after_report_rowid": after_report_rowid,
                }),
            )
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
            if state.is_some_and(|x| {
                !matches!(
                    x,
                    "pending" | "dispatching" | "unknown" | "sent" | "done" | "skipped"
                )
            }) {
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
                let ts = now();
                let skip_res = json!({"skipped":"inactive"});
                c.execute("UPDATE effects SET state='done',result=?,updated_at=? WHERE id=?", params![skip_res.to_string(), ts, id])?;
                let mut r = by_id(c, "effects", id)?;
                sync_direct_for_effect(c, &r, "done", &skip_res, ts)?;
                sync_peer_for_effect(c, &r, "done", &skip_res, ts)?;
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
            let ts = now();
            c.execute(
                "UPDATE effects SET state=?,result=?,updated_at=? WHERE id=?",
                params![state, encode(result)?, ts, id],
            )?;
            let kind = s(&e, "kind");
            let aid = s(&e, "assignment_id");
            let a = by_id(c, "assignments", aid)?;
            if matches!(kind, "create" | "send") && !is_isolated_send(&e) && active(s(&a, "status"))
            {
                let task_id = s(&a, "task_id");
                let task = task(c, task_id)?;
                // Never reactivate a terminal (done/cancelled) task or its assignments on a late receipt.
                if !matches!(s(&task, "status"), "done" | "cancelled") {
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
                                    params![
                                        msg.chars().take(2048).collect::<String>(),
                                        now(),
                                        task_id
                                    ],
                                )?;
                            }
                            Some(if kind == "create" {
                                "failed"
                            } else {
                                "send_rejected"
                            })
                        }
                        _ => None,
                    };
                    if let Some(status) = status {
                        c.execute(
                            "UPDATE assignments SET status=?,updated_at=? WHERE id=?",
                            params![status, now(), aid],
                        )?;
                        if !active(status) {
                            revoke_review_grants_for_assignment(c, aid, ts)?;
                        }
                    }
                }
            }
            sync_direct_for_effect(c, &e, state, result, ts)?;
            sync_peer_for_effect(c, &e, state, result, ts)?;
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
            let ts = now();
            c.execute("UPDATE effects SET state='sent',result=?,updated_at=? WHERE id=?", params![json!({"message_id":mid,"turn_id":tid,"bound":true}).to_string(), ts, id])?;
            let dm_id = direct_send_id(&e);
            let pm_id = peer_send_id(&e);
            if dm_id.is_none() && pm_id.is_none() {
                c.execute("UPDATE assignments SET status='dispatched',updated_at=? WHERE id=? AND status='unknown'", params![ts, s(&e, "assignment_id")])?;
                if let Some(sid) = e["payload"]["session_id"]
                    .as_str()
                    .filter(|x| !x.trim().is_empty())
                {
                    c.execute(
                        "INSERT INTO send_executions(send_id,assignment_id,session_id,host_request_id,turn_id,outcome,settled_at,updated_at)
                         VALUES(?1,?2,?3,?4,?5,NULL,NULL,?6)
                         ON CONFLICT(send_id) DO UPDATE SET
                           host_request_id=coalesce(excluded.host_request_id,send_executions.host_request_id),
                           turn_id=coalesce(excluded.turn_id,send_executions.turn_id),
                           updated_at=excluded.updated_at",
                        params![id, s(&e, "assignment_id"), sid, mid, tid, ts],
                    )?;
                }
            }
            if let Some(pid) = pm_id {
                c.execute(
                    "UPDATE peer_messages SET state='delivered',delivered_at=coalesce(delivered_at,?1) WHERE id=?2",
                    params![ts, pid],
                )?;
            }
            c.execute(
                "UPDATE agent_direct_messages
                 SET state='queued_effect', error=NULL, updated_at=?1
                 WHERE target_kind='worker'
                   AND state IN ('unknown','dispatching')
                   AND reply_text IS NULL
                   AND (host_request_id=?2 OR (?3 IS NOT NULL AND id=?3))",
                params![ts, mid, dm_id],
            )?;
            if let Some(id) = dm_id {
                bind_direct_turn_in_tx(c, id, tid, None)?;
            }
            by_id(c, "effects", id)
        })
    }
    pub fn recover_effects(&self, owner: &str) -> Result<usize, String> {
        self.tx(|c| {
            let t = now();
            let interrupted = rows(c, "SELECT assignment_id,kind,payload FROM effects
                WHERE state='dispatching' AND owner<>? AND kind IN ('create','send')", [owner])?;
            let reason = json!({"reason":"interrupted during send; reconcile required"});
            for effect in interrupted {
                sync_direct_for_effect(c, &effect, "unknown", &reason, t)?;
                sync_peer_for_effect(c, &effect, "unknown", &reason, t)?;
                if !is_isolated_send(&effect) {
                    c.execute(
                        &format!("UPDATE assignments SET status='unknown',updated_at=? WHERE status IN {ACTIVE} AND id=?"),
                        params![t, s(&effect, "assignment_id")],
                    )?;
                }
            }
            Ok(c.execute("UPDATE effects SET state='unknown',updated_at=? WHERE state='dispatching' AND owner<>?", params![t, owner])?)
        })
    }
}
fn queue_send_in_tx(c: &Connection, aid: &str, prompt: &str, source: &Value) -> Db<Value> {
    text(prompt, "prompt", 32768)?;
    mutation(c, "assign.send", source, json!([aid, prompt]))?;
    let old = prior(c, "effects", source)?;
    if !old.is_null() {
        if old["assignment_id"] != aid
            || old["payload"]["prompt"] != prompt
            || delivery_mode(&old["payload"])? != delivery_mode(source)?
        {
            return Err("send call identity reused with different arguments".into());
        }
        return Ok(dupe(old));
    }
    let a = by_id(c, "assignments", aid)?;
    if !matches!(
        s(&a, "status"),
        "bound" | "dispatched" | "waiting" | "send_rejected"
    ) || a["session_id"].is_null()
    {
        return Err("assignment not available".into());
    }
    let id = s(&a, "task_id");
    let task = task(c, id)?;
    if !dispatch(&task) {
        return Err("task not authorized to continue".into());
    }
    let is_isolated =
        source["direct_message_id"].is_string() || source["peer_message_id"].is_string();
    if !is_isolated {
        let ts = now();
        if s(&task, "status") == "review" {
            c.execute(
                "UPDATE tasks SET status='in_progress',updated_at=?1 WHERE id=?2 AND status='review'",
                params![ts, id],
            )?;
        }
        revoke_review_grants_for_task(c, id, ts)?;
    }
    link(c, id, source)?;
    let after_report_rowid: i64 = c.query_row(
        "SELECT coalesce(max(rowid), 0) FROM reports WHERE assignment_id=?1",
        [aid],
        |r| r.get(0),
    )?;
    effect(
        c,
        "send",
        aid,
        json!({"session_id":a["session_id"],"prompt":prompt,"mode":delivery_mode(source)?,"source":source,"revision":task["revision"],"after_report_rowid":after_report_rowid}),
    )
}
// Direct sends share the delivery queue and its unknown-receipt barrier, but
// their delivery outcomes belong exclusively to agent_direct_messages.
fn direct_send_id(effect: &Value) -> Option<&str> {
    if effect["kind"] != "send" {
        return None;
    }
    let payload = &effect["payload"];
    [
        &payload["source"]["direct_message_id"],
        &payload["direct_message_id"],
    ]
    .into_iter()
    .find_map(|v| v.as_str().filter(|id| !id.is_empty()))
}
fn peer_send_id(effect: &Value) -> Option<&str> {
    if effect["kind"] != "send" {
        return None;
    }
    let payload = &effect["payload"];
    [
        &payload["source"]["peer_message_id"],
        &payload["peer_message_id"],
    ]
    .into_iter()
    .find_map(|v| v.as_str().filter(|id| !id.is_empty()))
}
fn is_isolated_send(effect: &Value) -> bool {
    direct_send_id(effect).is_some() || peer_send_id(effect).is_some()
}
fn sync_peer_for_effect(c: &Connection, e: &Value, state: &str, result: &Value, ts: i64) -> Db<()> {
    let Some(pm_id) = peer_send_id(e) else {
        return Ok(());
    };
    if state == "sent" {
        c.execute(
            "UPDATE peer_messages SET state='delivered',delivered_at=coalesce(delivered_at,?1) WHERE id=?2",
            params![ts, pm_id],
        )?;
    } else if matches!(state, "done" | "skipped")
        && (result.get("skipped").is_some() || result.get("rejected").is_some())
    {
        c.execute(
            "UPDATE peer_messages SET state='failed' WHERE id=?1 AND state IN ('queued','unknown')",
            [pm_id],
        )?;
    } else if state == "unknown" {
        c.execute(
            "UPDATE peer_messages SET state='unknown' WHERE id=?1 AND state='queued'",
            [pm_id],
        )?;
    }
    Ok(())
}
fn bind_direct_turn_in_tx(
    c: &Connection,
    key: &str,
    turn: &str,
    worker: Option<(&str, &str)>,
) -> Db<bool> {
    text(key, "direct message or Host request ID", 512)?;
    text(turn, "turn_id", 512)?;
    let (session, agent) = worker.unzip();
    // An event supplies a Host request ID only, never a ledger ID. Direct sends
    // to retired Workers have no effect row; match those by the stored receipt.
    let changed = c.execute(
        "WITH sends AS (
             SELECT coalesce(json_extract(payload,'$.source.direct_message_id'),
                             json_extract(payload,'$.direct_message_id')) dm_id,
                    json_extract(payload,'$.session_id') sid
             FROM effects WHERE kind='send' AND json_extract(payload,'$.host_request_id')=?1
         )
         UPDATE agent_direct_messages AS d SET reply_turn_id=?2
         WHERE d.target_kind='worker' AND d.state IN ('queued_effect','direct','unknown')
           AND coalesce(d.reply_turn_id,'')='' AND d.reply_text IS NULL
           AND (?3 IS NULL OR (d.session_id=?3 AND EXISTS (
               SELECT 1 FROM assignments a WHERE a.session_id=?3 AND a.worker_profile=?4)))
           AND ((?3 IS NULL AND d.id=?1)
                OR (d.host_request_id=?1 AND NOT EXISTS (SELECT 1 FROM sends))
                OR (d.id IN (SELECT dm_id FROM sends WHERE sid=d.session_id)
                    AND (d.host_request_id IS NULL OR d.host_request_id=?1)))",
        params![key, turn, session, agent],
    )?;
    Ok(changed != 0)
}
fn sync_direct_for_effect(
    c: &Connection,
    e: &Value,
    state: &str,
    result: &Value,
    ts: i64,
) -> Db<()> {
    if e["kind"] != "send" {
        return Ok(());
    }
    let dm_id = direct_send_id(e);
    let host_req = e["payload"]["host_request_id"].as_str();
    if state == "sent"
        && let Some(id) = dm_id
        && let Some(turn) = ["turn_id", "bound_turn_id"]
            .into_iter()
            .find_map(|key| result[key].as_str().filter(|turn| !turn.trim().is_empty()))
    {
        bind_direct_turn_in_tx(c, id, turn, None)?;
    }
    if dm_id.is_none() && host_req.is_none() {
        return Ok(());
    }
    let next = if matches!(state, "done" | "skipped")
        && (result.get("skipped").is_some() || result.get("rejected").is_some())
    {
        let why = result
            .get("rejected")
            .or_else(|| result.get("skipped"))
            .unwrap();
        let msg = why
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| why.to_string());
        Some(("failed", msg.chars().take(2048).collect::<String>()))
    } else if state == "unknown" {
        let msg = result
            .get("reason")
            .or_else(|| result.get("error"))
            .and_then(Value::as_str)
            .unwrap_or("Worker delivery outcome uncertain");
        Some(("unknown", msg.chars().take(2048).collect::<String>()))
    } else {
        None
    };
    if let Some((dm_state, err_msg)) = next {
        c.execute(
            "UPDATE agent_direct_messages SET state=?1,error=?2,updated_at=?3
             WHERE target_kind='worker' AND state IN ('queued_effect','dispatching','direct')
               AND reply_text IS NULL
               AND ((?4 IS NOT NULL AND id=?4) OR (?5 IS NOT NULL AND host_request_id=?5))",
            params![dm_state, err_msg, ts, dm_id, host_req],
        )?;
    }
    Ok(())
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
            let audit_source = if source["kind"] == "ui_operator" {
                encode(source)?
            } else {
                None
            };
            c.execute("UPDATE memory SET active=0,value='',source=?,revision=revision+1,updated_at=? WHERE scope=? AND key=?", params![audit_source, now(), scope, key])?;
            memory_changed(c, scope, key)
        })
    }
    pub fn forget_memory_ui(
        &self,
        scope: &str,
        key: &str,
        expected_revision: Option<i64>,
    ) -> Result<Value, String> {
        let source = ui_operator_source("forget_memory");
        self.forget_memory(scope, key, expected_revision, &source)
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
            if let Some(rk) = report_kind {
                match rk {
                    "ready" => parts.push("r.kind IN ('ready','completed')".into()),
                    "paused" => parts.push("r.kind IN ('paused','waiting','blocked','question')".into()),
                    other => {
                        parts.push("r.kind=?".into());
                        p.push(other.to_owned().into());
                    }
                }
            }
            for (column, val) in [("r.status", status), (if kind == "report" { "t.scope" } else { "r.scope" }, scope)] {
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
                if kind == "report" {
                    *item = normalize_report_value(item.take());
                }
            }
            Ok(json!({"items":items,"next_cursor":next}))
        })
    }
}
// A paused investigation is isolated from every ordinary Helper dispatch,
// including manual links and later sends to the same native member.
fn helper_scope_matches(c: &Connection, sid: &str, paused: Option<&str>) -> Db<bool> {
    let binding = one(
        c,
        "SELECT paused_report_id,state FROM chat_helpers WHERE session_id=?",
        [sid],
    )?;
    if !binding.is_null()
        && (binding["paused_report_id"].as_str() != paused
            || (paused.is_some() && binding["state"] != "dispatched"))
    {
        return Ok(false);
    }
    Ok(!c.query_row(
        "SELECT EXISTS(SELECT 1 FROM helper_dispatches WHERE session_id=?1
        AND state IN ('dispatched','unknown') AND paused_report_id IS NOT ?2)",
        params![sid, paused],
        |r| r.get::<_, bool>(0),
    )?)
}
fn helper(c: &Connection, sid: &str) -> Db<Value> {
    one(c, "SELECT * FROM chat_helpers WHERE session_id=?", [sid])
}
impl Store {
    pub(crate) fn verify_helper_scope(
        &self,
        sid: &str,
        paused: Option<&str>,
    ) -> Result<(), String> {
        self.read(|c| {
            if helper_scope_matches(c, sid, paused)? {
                Ok(())
            } else {
                Err("Helper pause binding mismatch".into())
            }
        })
    }
    pub fn link_helper(
        &self,
        sid: &str,
        agent: &str,
        mid: &str,
        member: &str,
        source: &Value,
    ) -> Result<Value, String> {
        self.link_helper_with_meta(sid, agent, mid, member, source, "create", None)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn link_helper_with_meta(
        &self,
        sid: &str,
        agent: &str,
        mid: &str,
        member: &str,
        source: &Value,
        kind: &str,
        host_incarnation: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            if !helper_scope_matches(c,sid,None)? || s(source,"chat_message_id").starts_with("report-") {
                return Err("paused Helpers cannot be manually linked".into());
            }
            mutation(c, "helper.link", source, json!([sid, agent, mid, member]))?;
            let old = helper(c, sid)?;
            let src = source["chat_message_id"]
                .as_str()
                .ok_or("missing chat message")?;
            let ts = now();
            if kind == "send" || kind == "send_active" {
                if old.is_null()
                    || old["agent_id"] != agent
                    || old["member"] != member
                {
                    return Err("helper send target does not match linked helper".into());
                }
                let existing = one(
                    c,
                    "SELECT * FROM helper_dispatches WHERE task_message_id=?",
                    [mid],
                )?;
                if !existing.is_null() {
                    let parent_shape_ok = if kind == "send_active" {
                        !existing["parent_task_message_id"].is_null()
                    } else {
                        existing["parent_task_message_id"].is_null()
                    };
                    if existing["session_id"] != sid
                        || existing["agent_id"] != agent
                        || existing["member"] != member
                        || existing["source_message_id"] != src
                        || existing["kind"] != kind
                        || !parent_shape_ok
                    {
                        return Err("helper dispatch already linked to different input".into());
                    }
                    return helper(c, sid);
                }
                let parent_mid: Option<String> = if kind == "send_active" {
                    let active_parent: Option<String> = c
                        .query_row(
                            "SELECT task_message_id FROM helper_dispatches
                             WHERE session_id=?1 AND agent_id=?2 AND parent_task_message_id IS NULL
                               AND state IN ('dispatched','unknown')
                             ORDER BY created_at DESC, rowid DESC LIMIT 1",
                            [sid, agent],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let resolved = active_parent.or_else(|| {
                        matches!(old["state"].as_str(), Some("dispatched" | "unknown"))
                            .then(|| old["message_id"].as_str().map(str::to_owned))
                            .flatten()
                    });
                    Some(resolved.ok_or("no active helper delegation found for follow-up send")?)
                } else {
                    None
                };
                c.execute(
                    "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id) VALUES(?,?,?,?,?,?,'dispatched',NULL,?,?)",
                    params![mid, sid, agent, member, src, kind, ts, parent_mid],
                )?;
                c.execute(
                    "UPDATE chat_helpers SET state='dispatched',host_incarnation=coalesce(host_incarnation,?2) WHERE session_id=?1 AND state!='dismissed'",
                    params![sid, host_incarnation],
                )?;
                return helper(c, sid);
            }
            if !old.is_null() {
                if old["agent_id"] != agent
                    || old["message_id"] != mid
                    || old["source_message_id"] != src
                    || old["member"] != member
                {
                    return Err("helper already linked to different input".into());
                }
                if host_incarnation.is_some() && old["host_incarnation"].is_null() {
                    c.execute(
                        "UPDATE chat_helpers SET host_incarnation=?2 WHERE session_id=?1",
                        params![sid, host_incarnation],
                    )?;
                }
                c.execute(
                    "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id) VALUES(?,?,?,?,?,'create','dispatched',NULL,?,NULL) ON CONFLICT(task_message_id) DO NOTHING",
                    params![mid, sid, agent, member, src, ts],
                )?;
                return Ok(old);
            }
            c.execute(
                "INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,result_message_id,created_at,host_incarnation) VALUES(?,?,?,?,?,'dispatched',NULL,?,?)",
                params![sid, agent, mid, src, member, ts, host_incarnation],
            )?;
            c.execute(
                "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id) VALUES(?,?,?,?,?,'create','dispatched',NULL,?,NULL) ON CONFLICT(task_message_id) DO NOTHING",
                params![mid, sid, agent, member, src, ts],
            )?;
            helper(c, sid)
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn auto_record_helper_dispatch(
        &self,
        router_ctx: &Value,
        sid: &str,
        agent: &str,
        task_mid: &str,
        member: &str,
        source_mid: &str,
        kind: &str,
        host_incarnation: Option<&str>,
    ) -> Result<bool, String> {
        self.tx(|c| {
            let already_known: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM helper_dispatches WHERE task_message_id=?1)
                 OR EXISTS(SELECT 1 FROM helper_dispatches WHERE session_id=?2 AND state='dismissed')
                 OR (EXISTS(SELECT 1 FROM helper_dispatches WHERE session_id=?2 AND state='pruned')
                     AND NOT EXISTS(SELECT 1 FROM chat_helpers WHERE session_id=?2))
                 OR EXISTS(SELECT 1 FROM chat_helpers WHERE session_id=?2 AND state='dismissed')",
                [task_mid, sid],
                |r| r.get(0),
            )?;
            if already_known {
                return Ok(false);
            }
            let paused = source_mid.strip_prefix("report-");
            if !helper_scope_matches(c, sid, paused)? {
                return Ok(false);
            }
            let original = if let Some(rid) = paused {
                // Receipt history can contain an already handled report. It must
                // still belong to the exact Router turn that issued the call.
                let (_, _, mid) = Self::paused_authority(
                    c, router_ctx, rid, None, PauseClaim::DispatchReceipt,
                )?;
                Some(mid)
            } else {
                None
            };
            let source_mid = original.as_deref().unwrap_or(source_mid);
            if chat(c, source_mid)?["direction"] != "user" {
                return Ok(false);
            }
            let ts = now();
            if kind == "create" {
                let inserted_helper = c.execute(
                    "INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,result_message_id,created_at,host_incarnation,paused_report_id) VALUES(?,?,?,?,?,'dispatched',NULL,?,?,?) ON CONFLICT(session_id) DO NOTHING",
                    params![sid, agent, task_mid, source_mid, member, ts, host_incarnation, paused],
                )?;
                let inserted_dispatch = c.execute(
                    "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id,paused_report_id) VALUES(?,?,?,?,?,'create','dispatched',NULL,?,NULL,?) ON CONFLICT(task_message_id) DO NOTHING",
                    params![task_mid, sid, agent, member, source_mid, ts, paused],
                )?;
                Ok(inserted_helper > 0 || inserted_dispatch > 0)
            } else if kind == "send" || kind == "send_active" {
                let existing = helper(c, sid)?;
                if existing.is_null()
                    || existing["agent_id"] != agent
                    || existing["member"] != member
                    || existing["state"] == "dismissed"
                {
                    return Ok(false);
                }
                let parent_mid: Option<String> = if kind == "send_active" {
                    let active_parent: Option<String> = c
                        .query_row(
                            "SELECT task_message_id FROM helper_dispatches
                             WHERE session_id=?1 AND agent_id=?2 AND parent_task_message_id IS NULL
                               AND state IN ('dispatched','unknown')
                             ORDER BY created_at DESC, rowid DESC LIMIT 1",
                            [sid, agent],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let resolved = active_parent.or_else(|| {
                        matches!(existing["state"].as_str(), Some("dispatched" | "unknown"))
                            .then(|| existing["message_id"].as_str().map(str::to_owned))
                            .flatten()
                    });
                    let Some(orig_mid) = resolved else {
                        return Ok(false);
                    };
                    Some(orig_mid)
                } else {
                    None
                };
                c.execute(
                    "UPDATE agent_direct_messages SET host_request_id=?1 WHERE id=?2 AND state='via_router' AND session_id=?3",
                    params![task_mid, source_mid, sid],
                )?;
                let inserted_dispatch = c.execute(
                    "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id,paused_report_id) VALUES(?,?,?,?,?,?,'dispatched',NULL,?,?,?) ON CONFLICT(task_message_id) DO NOTHING",
                    params![task_mid, sid, agent, member, source_mid, kind, ts, parent_mid, paused],
                )?;
                if inserted_dispatch > 0 {
                    c.execute(
                        "UPDATE chat_helpers SET state='dispatched' WHERE session_id=?1 AND state!='dismissed'",
                        params![sid],
                    )?;
                }
                Ok(inserted_dispatch > 0)
            } else {
                Ok(false)
            }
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
            c.execute(
                "UPDATE helper_dispatches SET state='returned',result_message_id=?1
                 WHERE session_id=?2 AND state IN ('dispatched','unknown')",
                [result, sid],
            )?;
            recompute_helper_state_in_tx(c, sid, None)?;
            Ok(())
        })
    }
    pub fn dismiss_helper(&self, sid: &str) -> Result<bool, String> {
        self.tx(|c| {
            text(sid, "session_id", 512)?;
            let changed = c.execute(
                "UPDATE chat_helpers SET state='dismissed' WHERE session_id=? AND state='unknown'",
                [sid],
            )?;
            if changed == 1 {
                c.execute(
                    "UPDATE helper_dispatches SET state='dismissed' WHERE session_id=? AND state IN ('dispatched','unknown')",
                    [sid],
                )?;
            }
            Ok(changed == 1)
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
            if kind=="worker" && let Some(sid)=sid && !c.query_row(
                "SELECT EXISTS(SELECT 1 FROM assignments WHERE session_id=?1 AND (id=?2 OR session_id=?2))",
                [sid,target],|r|r.get::<_,bool>(0))? {
                return Err("Direct Worker session changed before registration".into());
            }
            let t = now();
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at) VALUES(?,?,?,?,?,'dispatching',?,NULL,?,?)",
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
            let prev = one(
                c,
                "SELECT target_kind, session_id FROM agent_direct_messages WHERE id=?",
                [id],
            )?;
            let guarded = matches!(state, "queued_effect" | "direct" | "via_router");
            let sql = if guarded {
                "UPDATE agent_direct_messages SET state=?,error=?,updated_at=?
                 WHERE id=? AND state NOT IN ('failed','answered','turn_failed')"
            } else {
                "UPDATE agent_direct_messages SET state=?,error=?,updated_at=? WHERE id=?"
            };
            let changed = c.execute(sql, params![state, error, now(), id])?;
            if changed == 1
                && prev["target_kind"] == "helper"
                && let Some(sid) = prev["session_id"].as_str().filter(|s| !s.is_empty())
            {
                if state == "direct" {
                    c.execute(
                        "UPDATE chat_helpers SET result_message_id=NULL WHERE session_id=?",
                        [sid],
                    )?;
                }
                let initial_standalone_failed = state == "failed"
                    && c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM chat_helpers WHERE session_id=?1 AND source_message_id='direct-'||?2 AND state='dispatched')",
                        [sid, id],
                        |r| r.get::<_, bool>(0),
                    )?;
                if initial_standalone_failed {
                    c.execute(
                        "UPDATE chat_helpers SET state='unknown'
                         WHERE session_id=?1 AND state='dispatched'",
                        [sid],
                    )?;
                } else {
                    recompute_helper_state_in_tx(c, sid, None)?;
                }
            }
            by_id(c, "agent_direct_messages", id)
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn complete_direct_helper_message(
        &self,
        id: &str,
        sid: &str,
        agent: &str,
        request: &str,
        state: &str,
        body: Option<&str>,
        turn_id: Option<&str>,
        error: Option<&str>,
    ) -> Result<bool, String> {
        self.tx(|c| {
            if !matches!(state, "answered" | "turn_failed" | "unknown") {
                return Err("invalid direct helper completion state".into());
            }
            // Direct answers never enter the Router inbox. A delegated session
            // also has an existing user request to which the report belongs.
            let ts = now();
            let changed = c.execute(
                "UPDATE agent_direct_messages
                 SET state=?1,reply_text=?2,reply_turn_id=?3,
                     answered_at=CASE WHEN ?1 IN ('answered','turn_failed') THEN ?4 ELSE answered_at END,
                     error=?5,updated_at=?4
                 WHERE id=?6 AND target_kind='helper' AND state='direct' AND reply_text IS NULL",
                params![state, body, turn_id, ts, error, id],
            )?;
            if changed == 0 {
                return Ok(false);
            }
            if state == "answered"
                && let Some(text_body) = body
            {
                let rid = format!("direct-{request}");
                c.execute(
                    "INSERT INTO chat_messages(id,direction,text,reply_to,report_id,kind,created_at,state)
                     SELECT ?1,'report',?2,m.id,?3,'helper_result',?4,'handled' FROM chat_helpers h
                     LEFT JOIN chat_messages m ON m.id=h.source_message_id AND m.direction='user' WHERE h.session_id=?5
                     ON CONFLICT(id) DO NOTHING",
                    params![format!("report-helper-{rid}"), text_body, format!("helper-{rid}"), ts, sid],
                )?;
                c.execute(
                    "UPDATE chat_helpers SET result_message_id=?1 WHERE session_id=?2 AND agent_id=?3",
                    params![rid, sid, agent],
                )?;
            }
            recompute_helper_state_in_tx(c, sid, Some(agent))?;
            Ok(true)
        })
    }
    pub fn bind_direct_message_turn(
        &self,
        request_or_dm_id: &str,
        turn_id: &str,
    ) -> Result<bool, String> {
        self.tx(|c| bind_direct_turn_in_tx(c, request_or_dm_id, turn_id, None))
    }
    pub(crate) fn bind_direct_worker_request(
        &self,
        session: &str,
        agent: &str,
        request: &str,
        turn: &str,
    ) -> Result<bool, String> {
        self.tx(|c| bind_direct_turn_in_tx(c, request, turn, Some((session, agent))))
    }
    pub fn complete_direct_worker(
        &self,
        id: &str,
        state: &str,
        reply_text: Option<&str>,
        reply_turn_id: Option<&str>,
        error: Option<&str>,
    ) -> Result<bool, String> {
        self.tx(|c| {
            match state {
                "answered" | "turn_failed" => text(reply_turn_id.unwrap_or_default(), "turn_id", 512)?,
                "unknown" => {}
                _ => return Err("invalid Direct Worker completion state".into()),
            }
            let ts = now();
            let changed = c.execute(
                "UPDATE agent_direct_messages
                 SET state=?1,reply_text=?2,reply_turn_id=coalesce(nullif(reply_turn_id,''),?3),
                     answered_at=CASE WHEN ?1 IN ('answered','turn_failed') THEN ?4 ELSE answered_at END,
                     error=?5,updated_at=?4
                 WHERE id=?6 AND target_kind='worker' AND state IN ('queued_effect','direct') AND reply_text IS NULL
                   AND (?3 IS NULL OR coalesce(reply_turn_id,'')='' OR reply_turn_id=?3)",
                params![state, reply_text, reply_turn_id, ts, error, id],
            )?;
            Ok(changed == 1)
        })
    }
    pub fn recover_direct_messages(&self) -> Result<usize, String> {
        self.tx(recover_direct)
    }
}
fn recover_direct(c: &Connection) -> Db<usize> {
    let mut st = c.prepare(
        "SELECT DISTINCT session_id FROM agent_direct_messages
         WHERE target_kind='helper'
           AND state IN ('dispatching','unknown')
           AND session_id IS NOT NULL",
    )?;
    let affected_sids: Vec<String> = st
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    drop(st);
    let changed = c.execute(
        "UPDATE agent_direct_messages SET state='unknown',updated_at=? WHERE state='dispatching'",
        [now()],
    )?;
    for sid in affected_sids {
        recompute_helper_state_in_tx(c, &sid, None)?;
    }
    Ok(changed)
}
pub(crate) fn recompute_helper_state_in_tx(
    c: &Connection,
    sid: &str,
    agent: Option<&str>,
) -> rusqlite::Result<()> {
    let has_active: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM helper_dispatches WHERE session_id=?1 AND state='dispatched')
         OR EXISTS(SELECT 1 FROM agent_direct_messages WHERE session_id=?1 AND target_kind='helper' AND state IN ('dispatching','direct'))",
        [sid],
        |r| r.get(0),
    )?;
    let next_state = if has_active {
        "dispatched"
    } else {
        let has_unknown: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM helper_dispatches WHERE session_id=?1 AND state='unknown')
             OR EXISTS(SELECT 1 FROM agent_direct_messages WHERE session_id=?1 AND target_kind='helper' AND state='unknown')",
            [sid],
            |r| r.get(0),
        )?;
        if has_unknown { "unknown" } else { "returned" }
    };
    c.execute(
        "UPDATE chat_helpers SET state=?1
         WHERE session_id=?2
           AND (?3 IS NULL OR agent_id=?3)
           AND state NOT IN ('dismissed','pruned')",
        params![next_state, sid, agent],
    )?;
    Ok(())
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
// A consultation can mention another project. Only the original user's
// public chain can choose the thread for a new input.
fn canonical_quote_thread(c: &Connection, raw: &str) -> Db<String> {
    let id = normalize_thread_id(raw);
    if let Some(root) = id.strip_prefix("req:")
        && let Some(scope) = resolve_user_msg_explicit_project(c, root)?
    {
        return Ok(format!("project:{scope}"));
    }
    Ok(id)
}
// UNION visits each public message at most once, even for cyclic legacy links.
// Explicitly addressed inputs belong to their own thread, not the reply chain.
const QUOTE_MEMBERS: &str = "WITH RECURSIVE chain(id) AS (
    SELECT m.id FROM chat_messages m WHERE m.direction='user'
      AND (m.id=?1 OR m.thread_id IN ('req:'||?1,'active:'||?1))
      AND NOT EXISTS (SELECT 1 FROM thread_bindings WHERE request_id=m.id)
    UNION
    SELECT m.id FROM chain JOIN chat_messages m ON m.reply_to=chain.id
    WHERE m.direction IN ('user','reply') AND coalesce(m.thread_id,'')=''
      AND NOT EXISTS (SELECT 1 FROM thread_bindings WHERE request_id=m.id)
), members AS (
    SELECT m.id FROM chain JOIN chat_messages m ON m.id=chain.id WHERE m.direction='user'
)";
// Match all_task_links for both initial dispatch and subsequent sends. These
// scopes can reject conflicts or validate a display alias, never grant access.
fn natural_quote_projects(c: &Connection, root: &str) -> Db<HashSet<String>> {
    let mut stmt = c.prepare(&format!(
        "{QUOTE_MEMBERS}
         SELECT scope FROM tasks WHERE json_extract(source,'$.chat_message_id') IN members
         UNION SELECT t.scope FROM task_chat_sources s JOIN tasks t ON t.id=s.task_id
         WHERE s.message_id IN members"
    ))?;
    let mut projects = HashSet::new();
    for row in stmt.query_map([root], |r| r.get::<_, String>(0))? {
        let raw = row?;
        if let Ok(scope) = validate_project_scope(&raw) {
            projects.insert(scope.to_owned());
        }
    }
    Ok(projects)
}
fn natural_quote_alias(
    c: &Connection,
    canonical: &str,
    requested: &str,
    projects: &HashSet<String>,
) -> Db<bool> {
    let Some(root) = canonical.strip_prefix("req:") else {
        return Ok(false);
    };
    let linked: bool = if let Some(scope) = requested.strip_prefix("project:") {
        projects.len() == 1 && projects.contains(scope)
    } else if let Some(sid) = requested.strip_prefix("helper:") {
        c.query_row(
            &format!(
                "{QUOTE_MEMBERS} SELECT EXISTS(SELECT 1 FROM chat_helpers
                 WHERE source_message_id IN members AND session_id=?2)"
            ),
            [root, sid],
            |row| row.get(0),
        )?
    } else {
        false
    };
    if !linked {
        return Ok(false);
    }
    let groups = build_thread_groups(c, SchemaCaps::full())?;
    Ok(find_thread_group(&groups, requested, requested)
        .is_some_and(|g| g.row.request_ids.iter().any(|id| id == root)))
}
fn display_thread_for_request(c: &Connection, mid: &str) -> Db<Option<String>> {
    Ok(build_thread_groups(c, SchemaCaps::full())?
        .into_iter()
        .find(|g| g.row.request_ids.iter().any(|id| id == mid))
        .map(|g| g.row.id))
}
fn public_thread(c: &Connection, id: &str) -> Db<Option<String>> {
    let mut cur = id.to_owned();
    let mut seen = HashSet::new();
    for _ in 0..16 {
        if !seen.insert(cur.clone()) {
            // Preserve history and claims for corrupt legacy chains; authority is checked separately.
            return Ok(None);
        }
        let m = chat(c, &cur)?;
        if !matches!(s(&m, "direction"), "user" | "reply") {
            if seen.len() == 1 {
                return Err("parent is not a public message".into());
            }
            return Ok(None);
        }
        if m["direction"] == "reply" {
            let Some(pid) = m["reply_to"].as_str() else {
                return Ok(None);
            };
            cur = pid.to_owned();
            continue;
        }
        if has_table(c, "thread_bindings")?
            && let Some(scope) = c
                .query_row(
                    "SELECT project_scope FROM thread_bindings WHERE request_id=?",
                    [&cur],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
        {
            return Ok(Some(format!("project:{scope}")));
        }
        if let Some(tid) = m["thread_id"].as_str().filter(|v| !v.is_empty()) {
            return Ok(Some(tid.to_owned()));
        }
        let req = format!("req:{cur}");
        if let Some(scope) = split_project_prefix(s(&m, "text")).0 {
            return Ok(Some(format!("project:{scope}")));
        }
        if has_table(c, "thread_meta")?
            && let Some(scope) = c
                .query_row(
                    "SELECT promoted_scope FROM thread_meta WHERE thread_id=?",
                    [&req],
                    |r| r.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten()
        {
            return Ok(Some(format!("project:{scope}")));
        }
        let Some(pid) = m["reply_to"].as_str() else {
            return Ok(Some(req));
        };
        cur = pid.to_owned();
    }
    Ok(None)
}
fn owned(row: &Value, sid: &str, tid: &str) -> bool {
    row["claim_session"] == sid
        && row["claim_turn"] == tid
        && matches!(s(row, "state"), "claimed" | "handled")
}
fn text_preview(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(120)
        .collect()
}
pub(crate) fn preview(v: &Value) -> Option<String> {
    v.as_str().map(text_preview)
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
        self.submit_in_thread_reply(mid, body, None, parent)
    }
    pub fn submit_in_thread(
        &self,
        mid: &str,
        body: &str,
        thread_id: Option<&str>,
    ) -> Result<Value, String> {
        self.submit_in_thread_reply(mid, body, thread_id, None)
    }
    pub fn submit_in_thread_reply(
        &self,
        mid: &str,
        body: &str,
        thread_id: Option<&str>,
        reply_to: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| Self::insert_input(c, mid, body, reply_to, thread_id))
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
            if !helper_scope_matches(c, sid, None)? {
                return Err("paused Helper cannot receive a user-prefixed follow-up".into());
            }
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
            Some(tid) if tid.len() > MAX_THREAD_ID_BYTES => return Err("invalid thread_id".into()),
            other => other,
        };
        let inherited = if let Some(pid) = parent {
            let raw = public_thread(c, pid)?.ok_or("cannot resolve quoted message thread")?;
            let canonical = canonical_quote_thread(c, &raw)?;
            let requested = thread_id
                .map(|id| canonical_quote_thread(c, id))
                .transpose()?;
            let prefix = split_project_prefix(body).0;
            let requested_scope = requested
                .as_deref()
                .and_then(|id| id.strip_prefix("project:"));
            let projects = match canonical.strip_prefix("req:") {
                Some(root) if prefix.is_some() || requested_scope.is_some() => {
                    natural_quote_projects(c, root)?
                }
                _ => HashSet::new(),
            };
            if let Some(scope) = prefix {
                let parent_scope = resolve_user_msg_explicit_project(c, pid)?;
                if parent_scope
                    .as_deref()
                    .into_iter()
                    .chain(requested_scope)
                    .chain(projects.iter().map(String::as_str))
                    .any(|p| p != scope)
                {
                    return Err("project prefix conflicts with quoted message thread".into());
                }
            }
            if let Some(explicit) = requested
                && explicit != canonical
                && !natural_quote_alias(c, &canonical, &explicit, &projects)?
            {
                return Err("quoted message belongs to a different thread".into());
            }
            Some(canonical)
        } else {
            None
        };
        let effective = inherited.as_deref().or(thread_id);
        let row = chat(c, &mid)?;
        if !row.is_null() {
            let stored = row["thread_id"].as_str();
            let same_thread = stored == effective
                || match (parent, stored, effective) {
                    (Some(_), Some(old), Some(new)) => canonical_quote_thread(c, old)? == new,
                    _ => false,
                };
            if row["direction"] != "user"
                || row["text"] != body
                || row["reply_to"].as_str() != parent
                || !same_thread
            {
                return Err("message id already used with different input".into());
            }
            return Ok(public(row));
        }
        c.execute(
                "INSERT INTO chat_messages(id,direction,text,reply_to,thread_id,kind,created_at,state,user_seq) SELECT
                ?,'user',?,?,?,'input',?,'pending',coalesce(max(user_seq),0)+1 FROM chat_messages",
                params![mid, body, parent, effective, now()],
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
    pub fn enqueue_worker_alert(
        &self,
        rid: &str,
        body: &str,
        parent: Option<&str>,
        task_id: Option<&str>,
    ) -> Result<Value, String> {
        self.enqueue(rid, body, parent, task_id, "worker_alert")
    }
    fn enqueue(
        &self,
        rid: &str,
        body: &str,
        parent: Option<&str>,
        task_id: Option<&str>,
        kind: &str,
    ) -> Result<Value, String> {
        self.tx(|c| Self::enqueue_in(c, rid, body, parent, task_id, kind))
    }
    fn enqueue_in(
        c: &Connection,
        rid: &str,
        body: &str,
        parent: Option<&str>,
        task_id: Option<&str>,
        kind: &str,
    ) -> Db<Value> {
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
            if row["text"] != body
                || row["reply_to"].as_str() != parent
                || row["task_id"].as_str() != task_id
                || row["kind"] != kind
            {
                return Err("report id already used with different chat event".into());
            }
            return Ok(public(row));
        }
        // Standalone enqueue callers may have read the target before this transaction.
        if kind == "worker_alert"
            && let Ok(alert) = serde_json::from_str::<Value>(body)
            && let (Some(sid), Some(turn), Some(outcome), Some(send), Some(host_mid)) = (
                alert["session_id"].as_str(),
                alert["turn_id"].as_str(),
                alert["outcome"].as_str(),
                alert["send_id"].as_str(),
                alert["host_request_id"].as_str(),
            )
            && !Self::alert_targets(c, sid, turn, &[host_mid.to_owned()], outcome)?
                .iter()
                .any(|target| {
                    target["send_id"] == send
                        && target["assignment_id"] == alert["assignment_id"]
                        && target["task_id"].as_str() == task_id
                        && target["parent"].as_str() == parent
                })
        {
            return Ok(json!({"skipped":"worker dispatch changed"}));
        }
        c.execute(
            "INSERT INTO chat_messages(id,direction,text,reply_to,task_id,report_id,kind,created_at,state)
            VALUES(?,'report',?,?,?,?,?,?,'pending')",
            params![mid, body, parent, task_id, rid, kind, now()],
        )?;
        Ok(public(chat(c, &mid)?))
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
            for row in &mut claimed {
                if row["kind"] == "helper_result"
                    && let Some(id) = row["report_id"].as_str().and_then(|s| s.strip_prefix("helper-"))
                {
                    let info = one(c, &format!("SELECT d.paused_report_id,r.assignment_id
                        FROM ({PAUSED_RESULTS}) d JOIN reports r ON r.id=d.paused_report_id
                        WHERE d.result_message_id=? AND d.source_message_id=? LIMIT 1"),
                        [id, s(row, "reply_to")])?;
                    if !info.is_null() {
                        row["paused_report_id"] = info["paused_report_id"].clone();
                        row["assignment_id"] = info["assignment_id"].clone();
                    }
                }
                if row["direction"] == "user" && let Some(id) = row["reply_to"].as_str() {
                    let q = chat(c, id)?;
                    if matches!(s(&q, "direction"), "user" | "reply") {
                        row["quoted"] = json!({
                            "id":id, "direction":q["direction"], "kind":q["kind"],
                            "preview":preview(&q["text"]), "thread_id":public_thread(c, id)?
                        });
                    }
                }
            }
            Ok(claimed
                .into_iter()
                .map(|row| {
                    let mut row = public(row);
                    if row["kind"] == "helper_result"
                        && !row["report_id"]
                            .as_str()
                            .is_some_and(|r| r.starts_with("helper-direct-"))
                        && !row["reply_to"]
                            .as_str()
                            .is_some_and(|r| r.starts_with("direct-"))
                    {
                        if let Some(rid) = row["report_id"]
                            .as_str()
                            .and_then(|r| r.strip_prefix("helper-"))
                            && let Ok(dispatches) = rows(
                                c,
                                "SELECT source_message_id, parent_task_message_id FROM helper_dispatches
                                 WHERE result_message_id=?1 ORDER BY created_at ASC, rowid ASC",
                                [rid],
                            )
                        {
                            let has_followup = dispatches
                                .iter()
                                .any(|d| !d["parent_task_message_id"].is_null());
                            let mut covered: Vec<String> = Vec::new();
                            for d in &dispatches {
                                if let Some(mid) = d["source_message_id"].as_str()
                                    && !covered.iter().any(|x| x == mid)
                                {
                                    covered.push(mid.to_owned());
                                }
                            }
                            if has_followup || covered.len() > 1 {
                                row["covered_source_message_ids"] = json!(covered);
                            }
                        }
                        if let Some(full) = row["text"].as_str()
                            && full.chars().count() > 400
                        {
                            let preview: String = full.chars().take(400).collect();
                            row["text"] = json!(format!("{preview}…"));
                            row["full_in_native_delegation_result"] = json!(true);
                        }
                    }
                    row
                })
                .collect())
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
        self.tx(|c| finish_in_tx(c, ctx, mid))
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
            c.execute(
                "UPDATE helper_dispatches SET state='unknown' WHERE state='dispatched'",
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
        self.tx(|c| reply_in_tx(c, ctx, reply_to, body, kind, task_id, rid, reply_id, false))
    }
    #[allow(clippy::too_many_arguments)]
    pub fn reply_checked(
        &self,
        ctx: &Value,
        reply_to: &str,
        body: &str,
        kind: &str,
        task_id: Option<&str>,
        rid: Option<&str>,
        reply_id: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| reply_in_tx(c, ctx, reply_to, body, kind, task_id, rid, reply_id, true))
    }
    #[allow(clippy::too_many_arguments)]
    pub fn reply_and_finish(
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
            let mut res = reply_in_tx(c, ctx, reply_to, body, kind, task_id, rid, reply_id, true)?;
            let finish_target = if let Some(id) = rid {
                if chat(c, reply_to)?["direction"] == "report" {
                    reply_to.to_owned()
                } else {
                    format!("report-{id}")
                }
            } else {
                reply_to.to_owned()
            };
            finish_in_tx(c, ctx, &finish_target)?;
            let pending: i64 = c.query_row(
                "SELECT count(*) FROM chat_messages WHERE state='pending' AND direction!='reply'",
                [],
                |r| r.get(0),
            )?;
            res["finished"] = json!(true);
            res["remaining_pending"] = json!(pending);
            Ok(res)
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
fn finish_in_tx(c: &Connection, ctx: &Value, mid: &str) -> Db<Value> {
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
}
fn validate_reply_relations(c: &Connection, task_id: Option<&str>, rid: Option<&str>) -> Db<()> {
    if let Some(id) = rid {
        if id.starts_with("helper-") {
            if task_id.is_some() || chat(c, &format!("report-{id}"))?["kind"] != "helper_result" {
                return Err("helper result relation mismatch".into());
            }
        } else if id.starts_with("worker-alert-") {
            let alert = chat(c, &format!("report-{id}"))?;
            if alert["kind"] != "worker_alert" || alert["task_id"].as_str() != task_id {
                return Err("worker alert relation mismatch".into());
            }
        } else {
            let rep = report(c, id)?;
            let aid = rep["assignment_id"]
                .as_str()
                .ok_or("missing assignment_id")?;
            if by_id(c, "assignments", aid)?["task_id"].as_str() != task_id {
                return Err("report/task relation mismatch".into());
            }
        }
    } else if let Some(id) = task_id {
        task(c, id)?;
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
fn reply_in_tx(
    c: &Connection,
    ctx: &Value,
    reply_to: &str,
    body: &str,
    kind: &str,
    task_id: Option<&str>,
    rid: Option<&str>,
    reply_id: Option<&str>,
    validate_relations: bool,
) -> Db<Value> {
    let [sid, tid, cid] = identity(ctx)?;
    text(body, "text", 32768)?;
    text(kind, "kind", 64)?;
    if !REPLY_KINDS.contains(&kind) {
        return Err("invalid reply kind: must be ack, answer, or question".into());
    }
    if let Some(x) = task_id {
        text(x, "task_id", 512)?;
    }
    if let Some(x) = rid {
        text(x, "report_id", 480)?;
    }
    if validate_relations {
        validate_reply_relations(c, task_id, rid)?;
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
    let mut old = one(
        c,
        "SELECT * FROM chat_messages WHERE direction='reply' AND claim_session=? AND claim_turn=? AND call_id=?",
        [sid, tid, cid],
    )?;
    if old.is_null() && reply_id.is_some() {
        old = chat(c, &mid)?;
    }
    if !old.is_null() {
        if reply_id.is_some() && old["id"] != mid
            || old["direction"] != "reply"
            || old["reply_to"].as_str() != visible
            || old["text"] != body
            || old["kind"] != kind
            || old["task_id"].as_str() != task_id
            || old["report_id"].as_str() != rid
        {
            return Err("reply id or tool call reused with different arguments".into());
        }
        return Ok(public(old));
    }
    let authority = if let Some(rid) = rid {
        let r = chat(c, &format!("report-{rid}"))?;
        if r["direction"] != "report"
            || r["reply_to"].as_str() != visible
            || r["task_id"].as_str() != task_id
        {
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
    has_direct_replies: bool,
    has_tasks: bool,
    has_accepted_assignment_id: bool,
    has_accepted_report_id: bool,
    has_task_revisions: bool,
    has_assignments: bool,
    has_assignment_identity: bool,
    has_reports: bool,
    has_report_waiting_for: bool,
    has_effects: bool,
    has_task_sources: bool,
    has_helpers: bool,
    #[allow(dead_code)]
    has_helper_incarnation: bool,
    has_helper_dispatches: bool,
    has_dispatch_parent: bool,
    has_report_revisions: bool,
    has_report_rev_send_id: bool,
    has_thread_meta: bool,
    has_custom_title: bool,
    has_thread_bindings: bool,
    has_pruned_requests: bool,
    has_triggers: bool,
    has_memory: bool,
    has_send_executions: bool,
    has_agent_profiles: bool,
    has_peer_messages: bool,
    #[allow(dead_code)]
    has_task_review_grants: bool,
}
impl SchemaCaps {
    fn full() -> Self {
        Self {
            numbered: true,
            has_thread_id: true,
            direct: true,
            has_direct_replies: true,
            has_tasks: true,
            has_accepted_assignment_id: true,
            has_accepted_report_id: true,
            has_task_revisions: true,
            has_assignments: true,
            has_assignment_identity: true,
            has_reports: true,
            has_report_waiting_for: true,
            has_effects: true,
            has_task_sources: true,
            has_helpers: true,
            has_helper_incarnation: true,
            has_helper_dispatches: true,
            has_dispatch_parent: true,
            has_report_revisions: true,
            has_report_rev_send_id: true,
            has_thread_meta: true,
            has_custom_title: true,
            has_thread_bindings: true,
            has_pruned_requests: true,
            has_triggers: true,
            has_memory: true,
            has_send_executions: true,
            has_agent_profiles: true,
            has_peer_messages: true,
            has_task_review_grants: true,
        }
    }
    fn inspect(db: &Connection) -> Db<Self> {
        let direct = has_table(db, "agent_direct_messages")?;
        let has_tasks = has_table(db, "tasks")?;
        let has_assignments = has_table(db, "assignments")?;
        let has_reports = has_table(db, "reports")?;
        let has_helpers = has_table(db, "chat_helpers")?;
        let has_helper_dispatches = has_table(db, "helper_dispatches")?;
        let has_report_revisions = has_table(db, "report_revisions")?;
        let has_thread_meta = has_table(db, "thread_meta")?;
        Ok(Self {
            numbered: has_user_seq(db)?,
            has_thread_id: has_thread_id(db)?,
            direct,
            has_direct_replies: direct
                && has_column(db, "agent_direct_messages", "reply_text")?
                && has_column(db, "agent_direct_messages", "reply_turn_id")?
                && has_column(db, "agent_direct_messages", "answered_at")?,
            has_tasks,
            has_accepted_assignment_id: has_tasks
                && has_column(db, "tasks", "accepted_assignment_id")?,
            has_accepted_report_id: has_tasks && has_column(db, "tasks", "accepted_report_id")?,
            has_task_revisions: has_table(db, "task_revisions")?,
            has_assignments,
            has_assignment_identity: has_assignments
                && has_column(db, "assignments", "role")?
                && has_column(db, "assignments", "label")?,
            has_reports,
            has_report_waiting_for: has_reports && has_column(db, "reports", "waiting_for")?,
            has_effects: has_table(db, "effects")?,
            has_task_sources: has_table(db, "task_chat_sources")?,
            has_helpers,
            has_helper_incarnation: has_helpers
                && has_column(db, "chat_helpers", "host_incarnation")?,
            has_helper_dispatches,
            has_dispatch_parent: has_helper_dispatches
                && has_column(db, "helper_dispatches", "parent_task_message_id")?,
            has_report_revisions,
            has_report_rev_send_id: has_report_revisions
                && has_column(db, "report_revisions", "send_id")?,
            has_thread_meta,
            has_custom_title: has_thread_meta && has_column(db, "thread_meta", "custom_title")?,
            has_thread_bindings: has_table(db, "thread_bindings")?,
            has_pruned_requests: has_table(db, "pruned_requests")?,
            has_triggers: has_table(db, "triggers")?,
            has_memory: has_table(db, "memory")?,
            has_send_executions: has_table(db, "send_executions")?,
            has_agent_profiles: has_table(db, "agent_profiles")?,
            has_peer_messages: has_table(db, "peer_messages")?,
            has_task_review_grants: has_table(db, "task_review_grants")?,
        })
    }
}
fn load_agent_profiles_map(c: &Connection, caps: SchemaCaps) -> Db<HashMap<String, String>> {
    if !caps.has_agent_profiles {
        return Ok(HashMap::new());
    }
    let mut st = c.prepare("SELECT agent_id, name FROM agent_profiles")?;
    let mut cur = st.query([])?;
    let mut out = HashMap::new();
    while let Some(row) = cur.next()? {
        let id: String = row.get(0)?;
        let name: String = row.get(1)?;
        if !name.trim().is_empty() {
            out.insert(id, name);
        }
    }
    Ok(out)
}
fn resolve_agent_name(profiles: &HashMap<String, String>, agent_id: &str) -> String {
    profiles
        .get(agent_id)
        .filter(|n| !n.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| agent_id.to_owned())
}
fn normalize_report_row(mut rep: ReportRow) -> ReportRow {
    let norm = normalize_report_kind(&rep.kind);
    if rep.kind != norm {
        rep.raw_kind = Some(rep.kind);
        rep.kind = norm.to_owned();
    }
    rep
}
fn resolve_user_msg_explicit_project(c: &Connection, orig_mid: &str) -> Db<Option<String>> {
    let has_bindings = has_table(c, "thread_bindings")?;
    let has_meta = has_table(c, "thread_meta")?;
    // Legacy rows may carry a req:/active: alias plus a conflicting text
    // prefix. Validate the complete parent chain before using that prefix.
    let mut hint: Option<String> = None;
    let checked = |scope: String, prior: Option<&str>| -> Db<Option<String>> {
        if prior.is_some_and(|value| value != scope) {
            return Err("conflicting project in authorization parent chain".into());
        }
        Ok(Some(scope))
    };
    let mut visited: HashSet<String> = HashSet::new();
    let mut cur_id = orig_mid.trim().to_owned();
    for _ in 0..16 {
        if cur_id.is_empty() {
            return Ok(None);
        }
        if !visited.insert(cur_id.clone()) {
            return Err("clarify authorization parent chain cycle".into());
        }
        let msg = one(
            c,
            "SELECT direction, thread_id, text, reply_to FROM chat_messages WHERE id=?1",
            [&cur_id],
        )?;
        if !matches!(s(&msg, "direction"), "user" | "reply") {
            return Err("invalid authorization parent".into());
        }
        if msg["direction"] == "reply" {
            cur_id = msg["reply_to"]
                .as_str()
                .ok_or("missing authorization user parent")?
                .to_owned();
            continue;
        }
        if has_bindings {
            let bound: Option<String> = c
                .query_row(
                    "SELECT project_scope FROM thread_bindings WHERE request_id=?1",
                    [&cur_id],
                    |r| r.get(0),
                )
                .optional()?
                .and_then(|s: String| {
                    let t = s.trim().to_owned();
                    (!t.is_empty()).then_some(t)
                });
            if let Some(scope) = bound {
                return checked(scope, hint.as_deref());
            }
        }
        let thread_id = msg["thread_id"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(tid) = thread_id
            && let Some(scope) = tid.strip_prefix("project:")
        {
            let scope = scope.trim();
            if !scope.is_empty() {
                return checked(scope.to_owned(), hint.as_deref());
            }
        }
        if has_meta {
            for meta_key in thread_id
                .map(str::to_owned)
                .into_iter()
                .chain(std::iter::once(format!("req:{cur_id}")))
            {
                let promoted: Option<String> = c
                    .query_row(
                        "SELECT promoted_scope FROM thread_meta WHERE thread_id=?1",
                        [&meta_key],
                        |r| r.get::<_, Option<String>>(0),
                    )
                    .optional()?
                    .flatten()
                    .and_then(|s: String| {
                        let t = s.trim().to_owned();
                        (!t.is_empty()).then_some(t)
                    });
                if let Some(scope) = promoted {
                    return checked(scope, hint.as_deref());
                }
            }
        }
        if let Some(scope) = split_project_prefix(s(&msg, "text")).0 {
            hint = checked(scope, hint.as_deref())?;
        }
        let next_id = thread_id
            .and_then(|tid| {
                tid.strip_prefix("req:")
                    .or_else(|| tid.strip_prefix("active:"))
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                msg["reply_to"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        let Some(next) = next_id else {
            return Ok(hint);
        };
        cur_id = next.to_owned();
    }
    Err("clarify authorization parent chain exceeded depth limit".into())
}
fn report_superseded_by_newer_send(
    c: &Connection,
    caps: SchemaCaps,
    aid: &str,
    rep_rowid: i64,
    rep_created_at: i64,
    rep_send_id: Option<&str>,
) -> Db<bool> {
    if !caps.has_effects {
        return Ok(false);
    }
    let latest: Option<(String, i64, i64, Option<i64>)> = c
        .query_row(
            "SELECT id, rowid, created_at, json_extract(payload,'$.after_report_rowid')
             FROM effects
             WHERE kind='send' AND assignment_id=?1
               AND (state IN ('pending','dispatching','claimed','sent','unknown')
                    OR (state='done' AND (json_extract(result,'$.rejected') IS NOT NULL
                                          OR coalesce(json_extract(result,'$.status'),'')='send_rejected')))
               AND json_extract(payload,'$.source.direct_message_id') IS NULL
               AND json_extract(payload,'$.direct_message_id') IS NULL
               AND json_extract(payload,'$.source.peer_message_id') IS NULL
               AND json_extract(payload,'$.peer_message_id') IS NULL
               AND coalesce(json_extract(payload,'$.source.chat_message_id'),
                            json_extract(payload,'$.source_message_id'),'') NOT LIKE 'direct:%'
             ORDER BY rowid DESC LIMIT 1",
            [aid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((latest_id, latest_rowid, latest_created_at, latest_after_rep)) = latest else {
        return Ok(false);
    };
    if let Some(rsid) = rep_send_id.filter(|s| !s.trim().is_empty()) {
        if rsid == latest_id {
            return Ok(false);
        }
        let rep_send_rowid: Option<i64> = c
            .query_row("SELECT rowid FROM effects WHERE id=?1", [rsid], |r| {
                r.get(0)
            })
            .optional()?;
        if rep_send_rowid.is_some_and(|rr| latest_rowid > rr) {
            return Ok(true);
        }
    }
    Ok(latest_after_rep.is_some_and(|ar| ar >= rep_rowid)
        || (latest_after_rep.is_none() && latest_created_at > rep_created_at))
}
fn resolve_approvable_report_id(
    c: &Connection,
    caps: SchemaCaps,
    task_id: &str,
) -> Db<Option<(String, String)>> {
    if !caps.has_tasks || !caps.has_assignments || !caps.has_reports {
        return Ok(None);
    }
    let rev_sql = if caps.has_task_revisions {
        "SELECT t.status, coalesce(tr.revision, 1) FROM tasks t LEFT JOIN task_revisions tr ON tr.task_id=t.id WHERE t.id=?1"
    } else {
        "SELECT t.status, 1 FROM tasks t WHERE t.id=?1"
    };
    let Some((status, rev)): Option<(String, i64)> = c
        .query_row(rev_sql, [task_id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?
    else {
        return Ok(None);
    };
    if status != "review" {
        return Ok(None);
    }
    let send_id_col = if caps.has_report_rev_send_id {
        "rr.send_id"
    } else {
        "NULL"
    };
    let wf_col = if caps.has_report_waiting_for {
        "r.waiting_for"
    } else {
        "NULL"
    };
    let sql = if caps.has_report_revisions {
        format!(
            "SELECT r.id, r.assignment_id, r.kind, r.rowid, r.created_at, {send_id_col}, {wf_col}
             FROM reports r
             JOIN assignments a ON a.id=r.assignment_id
             LEFT JOIN report_revisions rr ON rr.report_id=r.id
             WHERE a.task_id=?1 AND a.status IN {ACTIVE}
               AND coalesce(rr.source_message_id,'') NOT LIKE 'direct:%'
               AND coalesce(rr.source_message_id,'') NOT LIKE 'peer:%'
               AND ((rr.report_id IS NULL AND ?2=1) OR rr.revision=?2)
             ORDER BY r.rowid DESC"
        )
    } else {
        format!(
            "SELECT r.id, r.assignment_id, r.kind, r.rowid, r.created_at, NULL, {wf_col}
             FROM reports r
             JOIN assignments a ON a.id=r.assignment_id
             WHERE a.task_id=?1 AND a.status IN {ACTIVE}
               AND ?2=1
             ORDER BY r.rowid DESC"
        )
    };
    let mut st = c.prepare(&sql)?;
    let mut cur = st.query(params![task_id, rev])?;
    while let Some(row) = cur.next()? {
        let rid: String = row.get(0)?;
        let aid: String = row.get(1)?;
        let raw_kind: String = row.get(2)?;
        let rep_rowid: i64 = row.get(3)?;
        let rep_created_at: i64 = row.get(4)?;
        let rep_send_id: Option<String> = row.get(5)?;
        let waiting_for: Option<String> = row.get(6)?;
        if report_superseded_by_newer_send(
            c,
            caps,
            &aid,
            rep_rowid,
            rep_created_at,
            rep_send_id.as_deref(),
        )? {
            continue;
        }
        match normalize_report_kind(&raw_kind) {
            "paused" if waiting_for.as_deref() == Some("dependency") => continue,
            "paused" | "failed" => return Ok(None),
            "ready" => return Ok(Some((rid, aid))),
            _ => continue,
        }
    }
    Ok(None)
}
fn resolve_approvable_report_ids(
    c: &Connection,
    caps: SchemaCaps,
    task_ids: &[String],
) -> Db<HashMap<String, String>> {
    let mut out = HashMap::new();
    if task_ids.is_empty() || !caps.has_tasks || !caps.has_assignments || !caps.has_reports {
        return Ok(out);
    }
    for tid in task_ids {
        if let Some((rid, _)) = resolve_approvable_report_id(c, caps, tid)? {
            out.insert(tid.clone(), rid);
        }
    }
    Ok(out)
}
fn resolve_accepted_report_id(
    c: &Connection,
    caps: SchemaCaps,
    task_id: &str,
) -> Db<Option<String>> {
    if !caps.has_tasks || !caps.has_assignments || !caps.has_reports {
        return Ok(None);
    }
    let aid_col = if caps.has_accepted_assignment_id {
        "t.accepted_assignment_id"
    } else {
        "NULL"
    };
    let rid_col = if caps.has_accepted_report_id {
        "t.accepted_report_id"
    } else {
        "NULL"
    };
    let sql = if caps.has_task_revisions {
        format!(
            "SELECT t.status, coalesce(tr.revision, 1), {aid_col}, {rid_col}
             FROM tasks t LEFT JOIN task_revisions tr ON tr.task_id=t.id WHERE t.id=?1"
        )
    } else {
        format!("SELECT t.status, 1, {aid_col}, {rid_col} FROM tasks t WHERE t.id=?1")
    };
    let Some((status, rev, accepted_aid, accepted_rid)): Option<(
        String,
        i64,
        Option<String>,
        Option<String>,
    )> = c
        .query_row(&sql, [task_id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?
    else {
        return Ok(None);
    };
    if status != "done" {
        return Ok(None);
    }
    if let Some(rid) = accepted_rid.filter(|s| !s.trim().is_empty()) {
        return Ok(Some(rid));
    }
    let Some(aid) = accepted_aid.filter(|s| !s.trim().is_empty()) else {
        return Ok(None);
    };
    // Legacy fallback when accepted_report_id is absent: only mark accepted if there is
    // a single unambiguous ready/completed report for (accepted_assignment_id, rev).
    let rep_sql = if caps.has_report_revisions {
        "SELECT r.id FROM reports r
         LEFT JOIN report_revisions rr ON rr.report_id=r.id
         WHERE r.assignment_id=?1 AND r.kind IN ('ready','completed')
           AND coalesce(rr.source_message_id,'') NOT LIKE 'direct:%'
               AND coalesce(rr.source_message_id,'') NOT LIKE 'peer:%'
               AND ((rr.report_id IS NULL AND ?2=1) OR rr.revision=?2)
         LIMIT 2"
    } else {
        "SELECT r.id FROM reports r
         WHERE r.assignment_id=?1 AND r.kind IN ('ready','completed') AND ?2=1
         LIMIT 2"
    };
    let mut st = c.prepare(rep_sql)?;
    let mut cur = st.query(params![&aid, rev])?;
    let mut found = Vec::new();
    while let Some(row) = cur.next()? {
        found.push(row.get::<_, String>(0)?);
    }
    if found.len() == 1 {
        Ok(found.pop())
    } else {
        Ok(None)
    }
}
fn resolve_accepted_report_ids(
    c: &Connection,
    caps: SchemaCaps,
    task_ids: &[String],
) -> Db<HashMap<String, String>> {
    let mut out = HashMap::new();
    if task_ids.is_empty() || !caps.has_tasks || !caps.has_assignments || !caps.has_reports {
        return Ok(out);
    }
    for tid in task_ids {
        if let Some(rid) = resolve_accepted_report_id(c, caps, tid)? {
            out.insert(tid.clone(), rid);
        }
    }
    Ok(out)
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
        "SELECT m.*,{} user_seq,p.seq parent_seq,{} parent_user_seq,p.direction parent_direction,p.kind parent_kind,p.text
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
        row["thread_id"] = json!(public_thread(c, s(&row, "id"))?);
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
fn task_count_columns() -> String {
    let cols = STATES
        .map(|status| format!("count(*) FILTER(WHERE t.status='{status}') {status}"))
        .join(",");
    format!("count(*) total,count(*) FILTER(WHERE {BLOCKED}) blocked,{cols}")
}
fn task_counts(c: &Connection, scope: Option<&str>, q: Option<&str>) -> Db<TaskCounts> {
    let (cond, p) = task_where(scope, q);
    let cols = task_count_columns();
    Ok(serde_json::from_value(one(
        c,
        &format!("SELECT {cols} FROM tasks t WHERE 1 {cond}"),
        params_from_iter(p),
    )?)?)
}
fn parse_acceptance_list(val: &Value) -> Vec<String> {
    match val {
        Value::Array(items) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Vec::new()
            } else {
                vec![trimmed.to_owned()]
            }
        }
        _ => Vec::new(),
    }
}
fn report_query_parts(caps: SchemaCaps) -> (&'static str, &'static str, String) {
    let rev_guard = match (caps.has_report_revisions, caps.has_task_revisions) {
        (true, true) => {
            " AND ((rr.report_id IS NULL AND coalesce(tr.revision,1)=1) OR rr.revision=coalesce(tr.revision,1))"
        }
        (true, false) => " AND (rr.report_id IS NULL OR rr.revision=1)",
        (false, true) => " AND coalesce(tr.revision,1)=1",
        (false, false) => "",
    };
    let status_guard = if caps.has_accepted_assignment_id && caps.has_accepted_report_id {
        format!(
            "(a.status IN {ACTIVE} OR (t.status='done' AND ((t.accepted_report_id IS NOT NULL AND r.id=t.accepted_report_id) OR (t.accepted_report_id IS NULL AND t.accepted_assignment_id IS NOT NULL AND a.id=t.accepted_assignment_id AND r.kind IN ('ready','completed')))))"
        )
    } else if caps.has_accepted_assignment_id {
        format!(
            "(a.status IN {ACTIVE} OR (t.status='done' AND t.accepted_assignment_id IS NOT NULL AND a.id=t.accepted_assignment_id AND r.kind IN ('ready','completed')))"
        )
    } else {
        format!("a.status IN {ACTIVE}")
    };
    let superseded_guard = if caps.has_report_rev_send_id && caps.has_effects {
        NOT_SUPERSEDED_SEND_SQL
    } else {
        ""
    };
    let formal_guard = if caps.has_report_revisions {
        FORMAL_REPORT_SQL
    } else {
        ""
    };
    let cur_expr = format!("coalesce({status_guard}{rev_guard}{formal_guard}{superseded_guard},0)");
    let rr_cols = if caps.has_report_revisions {
        "rr.revision,rr.source_message_id"
    } else {
        "NULL AS revision,NULL AS source_message_id"
    };
    let rr_join = match (caps.has_report_revisions, caps.has_task_revisions) {
        (true, true) => REPORT_JOIN,
        (true, false) => {
            "JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id LEFT JOIN report_revisions rr ON rr.report_id=r.id"
        }
        (false, true) => {
            "JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id LEFT JOIN task_revisions tr ON tr.task_id=t.id"
        }
        (false, false) => {
            "JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id"
        }
    };
    (rr_cols, rr_join, cur_expr)
}
fn load_latest_reports_by_task(
    c: &Connection,
    caps: SchemaCaps,
    task_ids: &[String],
) -> Db<HashMap<String, ReportRow>> {
    if task_ids.is_empty() || !caps.has_reports || !caps.has_assignments {
        return Ok(HashMap::new());
    }
    let ids_json = serde_json::to_string(task_ids)?;
    let approvable_map = resolve_approvable_report_ids(c, caps, task_ids)?;
    let accepted_map = resolve_accepted_report_ids(c, caps, task_ids)?;
    let (rr_cols, rr_join, cur_expr) = report_query_parts(caps);
    let sql = format!(
        "WITH ranked AS (
            SELECT a.task_id _task_id, r.*, {rr_cols}, {cur_expr} AS current,
                   ROW_NUMBER() OVER (
                       PARTITION BY a.task_id
                       ORDER BY ({cur_expr}) DESC, r.created_at DESC, r.rowid DESC
                   ) AS _rn
            FROM reports r {rr_join}
            WHERE a.task_id IN (SELECT value FROM json_each(?1))
        )
        SELECT * FROM ranked WHERE _rn = 1"
    );
    let mut map = HashMap::with_capacity(task_ids.len());
    for mut val in rows(c, &sql, [&ids_json])? {
        let tid = val
            .as_object_mut()
            .and_then(|o| o.remove("_task_id"))
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_default();
        if let Some(o) = val.as_object_mut() {
            o.remove("_rn");
        }
        if !tid.is_empty() {
            let mut rep: ReportRow = normalize_report_row(serde_json::from_value(val)?);
            rep.approvable = approvable_map.get(&tid).is_some_and(|rid| rid == &rep.id);
            rep.accepted = accepted_map.get(&tid).is_some_and(|rid| rid == &rep.id);
            map.insert(tid, rep);
        }
    }
    Ok(map)
}
fn load_reports_for_tasks(
    c: &Connection,
    caps: SchemaCaps,
    task_ids: &[String],
) -> Db<Vec<ReportRow>> {
    if task_ids.is_empty() || !caps.has_reports || !caps.has_assignments {
        return Ok(Vec::new());
    }
    let ids_json = serde_json::to_string(task_ids)?;
    let approvable_map = resolve_approvable_report_ids(c, caps, task_ids)?;
    let accepted_map = resolve_accepted_report_ids(c, caps, task_ids)?;
    let (rr_cols, rr_join, cur_expr) = report_query_parts(caps);
    let sql = format!(
        "SELECT a.task_id _task_id,r.*,{rr_cols},{cur_expr} AS current FROM reports r {rr_join}
         WHERE a.task_id IN (SELECT value FROM json_each(?1))
         ORDER BY r.created_at DESC,r.rowid DESC"
    );
    let mut out = Vec::new();
    for mut val in rows(c, &sql, [&ids_json])? {
        let tid = val
            .as_object_mut()
            .and_then(|o| o.remove("_task_id"))
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_default();
        let mut rep: ReportRow = normalize_report_row(serde_json::from_value(val)?);
        rep.approvable = approvable_map.get(&tid).is_some_and(|rid| rid == &rep.id);
        rep.accepted = accepted_map.get(&tid).is_some_and(|rid| rid == &rep.id);
        out.push(rep);
    }
    Ok(out)
}
fn task_rows(
    c: &Connection,
    caps: SchemaCaps,
    cond: &str,
    p: impl Params,
    limit: Option<usize>,
) -> Db<Vec<TaskFlowRow>> {
    // Bound the lane using tasks_status/tasks_lane before joining the latest assignment.
    let limit = limit.map(|n| format!("LIMIT {n}")).unwrap_or_default();
    let (rev_expr, rev_join) = if caps.has_task_revisions {
        (
            "coalesce(tr.revision,1) revision",
            "LEFT JOIN task_revisions tr ON tr.task_id=t.id",
        )
    } else {
        ("1 revision", "")
    };
    let identity_cols = if caps.has_assignment_identity {
        ",a.role worker_role,a.label worker_label"
    } else {
        ",NULL worker_role,NULL worker_label"
    };
    let sql = format!(
        "WITH lane AS MATERIALIZED (SELECT t.id,t.title,t.goal,t.acceptance,t.scope,t.status,t.blocked_reason,t.created_at,t.updated_at FROM tasks t WHERE 1 {cond} ORDER BY t.updated_at DESC,t.id DESC {limit})
 SELECT t.*,{rev_expr},a.id assignment_id,a.worker_profile,a.session_id,a.status assignment_status{identity_cols} FROM lane t {rev_join} LEFT JOIN assignments a ON a.id=(SELECT x.id FROM assignments x WHERE x.task_id=t.id ORDER BY x.status IN {ACTIVE} DESC,x.created_at DESC,x.rowid DESC LIMIT 1) ORDER BY t.updated_at DESC,t.id DESC"
    );
    let mut list: Vec<TaskFlowRow> = rows(c, &sql, p)?
        .into_iter()
        .map(|mut row| {
            let acc = parse_acceptance_list(&row["acceptance"]);
            row["acceptance"] = json!(acc);
            if row["goal"].is_null() {
                row["goal"] = json!("");
            }
            Ok(serde_json::from_value(row)?)
        })
        .collect::<Db<Vec<TaskFlowRow>>>()?;
    let task_ids: Vec<String> = list.iter().map(|t| t.id.clone()).collect();
    let mut latest = load_latest_reports_by_task(c, caps, &task_ids)?;
    for t in &mut list {
        t.latest_report = latest.remove(&t.id);
    }
    Ok(list)
}
fn last_direct(
    c: &Connection,
    kind: &str,
    target: &str,
    session: Option<&str>,
) -> Db<Option<DirectMessage>> {
    Ok(serde_json::from_value(one(
        c,
        "SELECT * FROM agent_direct_messages WHERE target_kind=?1
           AND (session_id=?3 OR (target_id=?2 AND
                (nullif(?3,'') IS NULL OR nullif(session_id,'') IS NULL)))
         ORDER BY created_at DESC,rowid DESC LIMIT 1",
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
const MAX_SCOPE_BYTES: usize = 128;
const MAX_THREAD_ID_BYTES: usize = 8 + MAX_SCOPE_BYTES;
pub(crate) fn validate_project_scope(scope: &str) -> Result<&str, String> {
    let s = scope.trim();
    if s.is_empty()
        || s.len() > MAX_SCOPE_BYTES
        || s.eq_ignore_ascii_case("global")
        || s.chars()
            .any(|c| c.is_control() || matches!(c, '[' | ']' | '|'))
    {
        return Err(
            "invalid project scope: named scope required (cannot be empty, 'global', or contain control/bracket characters)"
                .into(),
        );
    }
    Ok(s)
}
fn is_named_scope(scope: &str) -> bool {
    validate_project_scope(scope).is_ok()
}
fn project_thread_id(scope: &str) -> Option<String> {
    validate_project_scope(scope)
        .ok()
        .map(|s| format!("project:{s}"))
}
fn task_display_priority(t: &TaskFlowRow) -> u8 {
    match t.status.as_str() {
        "in_progress" => 0,
        "review" => 1,
        "todo" => 2,
        "backlog" => 3,
        "done" => 4,
        "cancelled" => 5,
        _ => 6,
    }
}
fn normalize_thread_id(raw: &str) -> String {
    let tid = raw.trim();
    if let Some(rest) = tid.strip_prefix("active:").filter(|rest| !rest.is_empty()) {
        return format!("req:{rest}");
    }
    if let Some(rest) = tid.strip_prefix("project:") {
        let scope = rest.trim();
        if !scope.is_empty() {
            return format!("project:{scope}");
        }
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
pub fn format_role_display(role: &str) -> String {
    let trimmed = role.trim();
    if trimmed.eq_ignore_ascii_case("qa") {
        return "QA".to_owned();
    }
    if trimmed.eq_ignore_ascii_case("ui") {
        return "UI".to_owned();
    }
    if trimmed.eq_ignore_ascii_case("ux") {
        return "UX".to_owned();
    }
    let mut chars = trimmed.chars();
    match chars.next() {
        None => String::new(),
        Some(first) => {
            let mut out: String = first.to_uppercase().collect();
            out.push_str(chars.as_str());
            out
        }
    }
}
fn format_peer_identity(a: Option<&WorkerFlowRow>, aid: &str) -> String {
    let short: String = aid.chars().take(6).collect();
    if let Some(a) = a {
        if let Some(label) = a.label.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return format!("{label} #{short}");
        }
        if let Some(role) = a.role.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return format!("{} #{short}", format_role_display(role));
        }
        let title = a.task_title.trim();
        if !title.is_empty() {
            return format!("{} #{short}", truncate_chars(title, 14));
        }
    }
    format!("#{short}")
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
    updated_at: i64,
    custom_title: Option<String>,
}
struct ThreadGroup {
    row: ThreadSummaryRow,
    aliases: Vec<String>,
    triggers: Vec<ThreadTriggerRow>,
    has_enabled_non_manual_trigger: bool,
    archived_at: Option<i64>,
    promoted_scope: Option<String>,
    requests: Vec<UserRequestRow>,
    tasks: Vec<TaskFlowRow>,
    helpers: Vec<HelperFlowRow>,
    direct_helper_sids: Vec<String>,
}
fn find_thread_group<'a>(
    groups: &'a [ThreadGroup],
    raw: &str,
    normalized: &str,
) -> Option<&'a ThreadGroup> {
    groups
        .iter()
        .find(|g| g.row.id == raw || g.row.id == normalized)
        .or_else(|| {
            groups
                .iter()
                .find(|g| g.aliases.iter().any(|alias| alias == normalized))
        })
}
fn take_thread_group(
    mut groups: Vec<ThreadGroup>,
    raw: &str,
    normalized: &str,
) -> Option<ThreadGroup> {
    let idx = groups
        .iter()
        .position(|g| g.row.id == raw || g.row.id == normalized)
        .or_else(|| {
            groups
                .iter()
                .position(|g| g.aliases.iter().any(|alias| alias == normalized))
        })?;
    Some(groups.swap_remove(idx))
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
    let Some(row) = task_rows(c, caps, " AND t.id=?", [id], Some(1))?.pop() else {
        return Ok(None);
    };
    let mut full = if caps.has_task_revisions {
        task(c, id)?
    } else {
        one(c, "SELECT t.*,1 revision FROM tasks t WHERE t.id=?", [id])?
    };
    let assignment = if let Some(aid) = &row.assignment_id {
        load_workers(c, caps, "a.id=?", [aid.as_str()])?.pop()
    } else {
        None
    };
    let reports = if caps.has_reports && caps.has_assignments {
        let approvable_rid = resolve_approvable_report_id(c, caps, id)?.map(|(rid, _)| rid);
        let accepted_rid = resolve_accepted_report_id(c, caps, id)?;
        let (rr_cols, rr_join, cur_expr) = report_query_parts(caps);
        typed::<ReportRow>(
            c,
            &format!(
                "SELECT r.*,{rr_cols},{cur_expr} AS current FROM reports r {rr_join} WHERE
            a.task_id=? ORDER BY r.created_at DESC,r.rowid DESC"
            ),
            [id],
        )?
        .into_iter()
        .map(|rep| {
            let mut rep = normalize_report_row(rep);
            rep.approvable = approvable_rid.as_deref() == Some(rep.id.as_str());
            rep.accepted = accepted_rid.as_deref() == Some(rep.id.as_str());
            rep
        })
        .collect()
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
    let sql = if caps.has_custom_title {
        "SELECT thread_id, pinned, promoted_scope, archived_at, expires_at, updated_at, custom_title FROM thread_meta"
    } else {
        "SELECT thread_id, pinned, promoted_scope, archived_at, expires_at, updated_at, NULL AS custom_title FROM thread_meta"
    };
    let mut st = c.prepare(sql)?;
    let mut cur = st.query([])?;
    let mut map = HashMap::new();
    while let Some(row) = cur.next()? {
        let raw_tid: String = row.get(0)?;
        let tid = normalize_meta_thread_id(&raw_tid);
        let pinned: i64 = row.get(1)?;
        let promoted_scope: Option<String> = row.get(2)?;
        let archived_at: Option<i64> = row.get(3)?;
        let expires_at: Option<i64> = row.get(4)?;
        let updated_at: i64 = row.get(5)?;
        let custom_title: Option<String> = row.get(6)?;
        let meta_row = ThreadMetaRow {
            pinned: pinned != 0,
            promoted_scope: promoted_scope
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty()),
            archived_at,
            expires_at,
            updated_at,
            custom_title: custom_title
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty()),
        };
        if raw_tid == tid || !map.contains_key(&tid) {
            map.insert(tid, meta_row);
        }
    }
    Ok(map)
}
fn load_thread_bindings_map(c: &Connection, caps: SchemaCaps) -> Db<HashMap<String, String>> {
    if !caps.has_thread_bindings {
        return Ok(HashMap::new());
    }
    let mut st = c.prepare("SELECT request_id, project_scope FROM thread_bindings")?;
    let mut cur = st.query([])?;
    let mut map = HashMap::new();
    while let Some(row) = cur.next()? {
        let req_id: String = row.get(0)?;
        let scope: String = row.get(1)?;
        if let Ok(valid) = validate_project_scope(&scope) {
            map.insert(req_id, valid.to_owned());
        }
    }
    Ok(map)
}
fn load_pruned_requests(c: &Connection, caps: SchemaCaps) -> Db<HashSet<String>> {
    if !caps.has_pruned_requests {
        return Ok(HashSet::new());
    }
    let mut st = c.prepare("SELECT request_id FROM pruned_requests")?;
    let mut cur = st.query([])?;
    let mut set = HashSet::new();
    while let Some(row) = cur.next()? {
        set.insert(row.get(0)?);
    }
    Ok(set)
}
fn load_triggers_map(
    c: &Connection,
    caps: SchemaCaps,
) -> Db<HashMap<String, Vec<(i64, ThreadTriggerRow)>>> {
    if !caps.has_triggers {
        return Ok(HashMap::new());
    }
    let mut st = c.prepare(
        "SELECT thread_id, id, kind, label, spec_json, enabled, next_run_at, last_fired_at, last_status, created_at
         FROM triggers WHERE thread_id IS NOT NULL ORDER BY created_at ASC, id ASC",
    )?;
    let mut cur = st.query([])?;
    let mut map: HashMap<String, Vec<(i64, ThreadTriggerRow)>> = HashMap::new();
    while let Some(row) = cur.next()? {
        let raw_tid: String = row.get(0)?;
        let tid = normalize_meta_thread_id(&raw_tid);
        let enabled: i64 = row.get(5)?;
        let created_at: i64 = row.get(9)?;
        map.entry(tid).or_default().push((
            created_at,
            ThreadTriggerRow {
                id: row.get(1)?,
                kind: row.get(2)?,
                label: row.get(3)?,
                spec_json: row.get(4)?,
                enabled: enabled != 0,
                next_run_at: row.get(6)?,
                last_fired_at: row.get(7)?,
                last_status: row.get(8)?,
            },
        ));
    }
    Ok(map)
}
fn record_bucket_alias(
    bucket_aliases: &mut HashMap<String, Vec<String>>,
    alias_to_bucket: &mut HashMap<String, String>,
    bucket: &str,
    alias: String,
) {
    if alias != bucket {
        if let Some(prev) = alias_to_bucket.get(&alias)
            && prev != bucket
            && let Some(prev_list) = bucket_aliases.get_mut(prev)
        {
            prev_list.retain(|a| a != &alias);
        }
        let list = bucket_aliases.entry(bucket.to_owned()).or_default();
        if !list.contains(&alias) {
            list.push(alias.clone());
        }
        alias_to_bucket.insert(alias, bucket.to_owned());
    }
}
fn build_thread_groups(c: &Connection, caps: SchemaCaps) -> Db<Vec<ThreadGroup>> {
    let pruned_requests = load_pruned_requests(c, caps)?;
    let mut all_requests = load_requests(c, caps, "", [])?;
    all_requests.retain(|r| !pruned_requests.contains(&r.id));
    all_requests.reverse();
    let all_tasks = if caps.has_tasks {
        task_rows(c, caps, "", [], None)?
    } else {
        Vec::new()
    };
    if all_requests.is_empty() && all_tasks.is_empty() {
        return Ok(Vec::new());
    }
    let mut task_rank: HashMap<String, usize> = HashMap::with_capacity(all_tasks.len());
    let mut tasks_by_id: HashMap<String, TaskFlowRow> = HashMap::with_capacity(all_tasks.len());
    let mut scope_order: Vec<String> = Vec::new();
    let mut tasks_by_scope: HashMap<String, Vec<String>> = HashMap::new();
    for (idx, task) in all_tasks.into_iter().enumerate() {
        if let Ok(valid_scope) = validate_project_scope(&task.scope) {
            let scope_key = valid_scope.to_owned();
            tasks_by_scope
                .entry(scope_key.clone())
                .or_insert_with(|| {
                    scope_order.push(scope_key);
                    Vec::new()
                })
                .push(task.id.clone());
        }
        task_rank.insert(task.id.clone(), idx);
        tasks_by_id.insert(task.id.clone(), task);
    }
    let mut req_task_ids = all_task_links(c, caps)?;
    for tids in req_task_ids.values_mut() {
        tids.retain(|id| task_rank.contains_key(id));
        tids.sort_by_key(|id| task_rank[id]);
        tids.dedup();
    }

    // A Router reply can classify a consultation without creating a task source, a
    // task alias, or a mutation of the original (idempotently submitted) request.
    let reply_project_scope_by_req: HashMap<String, String> = {
        let mut projects: HashMap<String, HashSet<String>> = HashMap::new();
        let mut st = c.prepare(
            "SELECT reply_to,task_id FROM chat_messages
             WHERE direction='reply' AND reply_to IS NOT NULL AND task_id IS NOT NULL",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let tid: String = row.get(1)?;
            if let Some(proj) = tasks_by_id
                .get(&tid)
                .and_then(|task| project_thread_id(&task.scope))
            {
                projects.entry(row.get(0)?).or_default().insert(proj);
            }
        }
        projects
            .into_iter()
            .filter(|(_, scopes)| scopes.len() == 1)
            .filter_map(|(mid, scopes)| scopes.into_iter().next().map(|proj| (mid, proj)))
            .collect()
    };

    let all_helpers = load_helpers(c, caps, "1", [])?;
    let mut pruned_dispatch_pairs: HashSet<(String, String)> = HashSet::new();
    let mut pruned_helper_sids: HashSet<String> = HashSet::new();
    if caps.has_helper_dispatches && caps.has_helpers {
        let mut st = c.prepare(
            "SELECT source_message_id, session_id FROM helper_dispatches WHERE state='pruned'",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let mid: String = row.get(0)?;
            let sid: String = row.get(1)?;
            pruned_helper_sids.insert(sid.clone());
            pruned_dispatch_pairs.insert((mid, sid));
        }
    }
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
        let source_pruned = pruned_requests.contains(&helper.source_message_id)
            || pruned_dispatch_pairs
                .contains(&(helper.source_message_id.clone(), helper.session_id.clone()));
        if source_pruned {
            pruned_helper_sids.insert(helper.session_id.clone());
        } else {
            req_helper_sids
                .entry(helper.source_message_id.clone())
                .or_default()
                .push(helper.session_id.clone());
        }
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
            if helpers_by_sid.contains_key(&sid) && !pruned_requests.contains(&mid) {
                let entry = req_helper_sids.entry(mid).or_default();
                if !entry.contains(&sid) {
                    entry.push(sid);
                }
            }
        }
    }
    let mut dispatches_by_req_sid: HashMap<(String, String), Option<String>> = HashMap::new();
    if caps.has_helper_dispatches && caps.has_helpers {
        let mut st = c.prepare(
            "SELECT source_message_id, session_id, result_message_id FROM helper_dispatches WHERE state!='pruned' ORDER BY created_at ASC, rowid ASC",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let mid: String = row.get(0)?;
            let sid: String = row.get(1)?;
            let rmid: Option<String> = row.get(2)?;
            if helpers_by_sid.contains_key(&sid) {
                let entry = req_helper_sids.entry(mid.clone()).or_default();
                if !entry.contains(&sid) {
                    entry.push(sid.clone());
                }
                if !mid.starts_with("direct-") {
                    dispatches_by_req_sid
                        .entry((mid, sid))
                        .and_modify(|cur| {
                            if rmid.is_some() {
                                *cur = rmid.clone();
                            }
                        })
                        .or_insert(rmid);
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
    let mut helper_result_info_by_rid: HashMap<String, (Option<String>, Option<String>)> =
        HashMap::new();
    {
        let mut st = c.prepare(
            "SELECT id, reply_to, report_id, created_at, text FROM chat_messages WHERE direction='report' AND kind='helper_result'",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let id: String = row.get(0)?;
            let reply_to: Option<String> = row.get(1)?;
            let report_id: Option<String> = row.get(2)?;
            let ts: i64 = row.get(3)?;
            let body: String = row.get(4)?;
            if let Some(ref parent) = reply_to {
                helper_result_by_reply
                    .entry(parent.clone())
                    .or_default()
                    .push((id.clone(), ts));
            }
            if let Some(rid) = report_id {
                helper_result_info_by_rid
                    .insert(rid.clone(), (reply_to, clean_helper_preview(&body, 160)));
                helper_result_by_rid.insert(rid, (id, ts));
            }
        }
    }
    let meta_map = load_thread_meta_map(c, caps)?;
    let thread_bindings = load_thread_bindings_map(c, caps)?;
    let triggers_map = load_triggers_map(c, caps)?;
    let ttl_ms = adhoc_retention_ttl_ms();
    let mut task_assignments_map: HashMap<String, Vec<(String, Option<String>)>> = HashMap::new();
    if caps.direct && caps.has_assignments {
        let mut st = c.prepare("SELECT task_id, id, session_id FROM assignments")?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let tid: String = row.get(0)?;
            let aid: String = row.get(1)?;
            let sid: Option<String> = row.get(2)?;
            task_assignments_map
                .entry(tid)
                .or_default()
                .push((aid, sid));
        }
    }

    let mut first_req_for_task: HashMap<String, String> = HashMap::new();
    for req in &all_requests {
        if let Some(tids) = req_task_ids.get(&req.id) {
            for tid in tids {
                first_req_for_task
                    .entry(tid.clone())
                    .or_insert_with(|| req.id.clone());
            }
        }
    }

    let mut req_to_bucket: HashMap<String, String> = HashMap::new();
    let mut bucket_order: Vec<String> = Vec::new();
    let mut bucket_reqs: HashMap<String, Vec<UserRequestRow>> = HashMap::new();
    let mut bucket_aliases: HashMap<String, Vec<String>> = HashMap::new();
    let mut alias_to_bucket: HashMap<String, String> = HashMap::new();
    let mut bucket_legacy_sources: HashMap<String, HashSet<String>> = HashMap::new();

    let project_from_tids = |tids: &[String], hint_proj: Option<&str>| -> Option<String> {
        if let Some(hint) = hint_proj
            && tids
                .iter()
                .filter_map(|tid| tasks_by_id.get(tid))
                .any(|t| project_thread_id(&t.scope).as_deref() == Some(hint))
        {
            return Some(hint.to_owned());
        }
        tids.iter()
            .filter_map(|tid| tasks_by_id.get(tid))
            .find_map(|t| project_thread_id(&t.scope))
    };
    let upgrade_bucket =
        |old_id: &str,
         new_id: &str,
         bucket_order: &mut Vec<String>,
         bucket_reqs: &mut HashMap<String, Vec<UserRequestRow>>,
         req_to_bucket: &mut HashMap<String, String>,
         bucket_aliases: &mut HashMap<String, Vec<String>>,
         alias_to_bucket: &mut HashMap<String, String>,
         bucket_legacy_sources: &mut HashMap<String, HashSet<String>>| {
            if old_id == new_id {
                return;
            }
            let moved = bucket_reqs.remove(old_id).unwrap_or_default();
            bucket_order.retain(|b| b != old_id);
            if !moved.is_empty() {
                for r in &moved {
                    req_to_bucket.insert(r.id.clone(), new_id.to_owned());
                }
                bucket_reqs
                    .entry(new_id.to_owned())
                    .or_insert_with(|| {
                        bucket_order.push(new_id.to_owned());
                        Vec::new()
                    })
                    .extend(moved);
            }
            record_bucket_alias(bucket_aliases, alias_to_bucket, new_id, old_id.to_owned());
            if let Some(old_aliases) = bucket_aliases.remove(old_id) {
                for a in old_aliases {
                    record_bucket_alias(bucket_aliases, alias_to_bucket, new_id, a);
                }
            }
            if let Some(old_sources) = bucket_legacy_sources.remove(old_id) {
                bucket_legacy_sources
                    .entry(new_id.to_owned())
                    .or_default()
                    .extend(old_sources);
            }
        };

    let promoted = |id: &str| {
        meta_map
            .get(id)
            .and_then(|m| m.promoted_scope.as_deref())
            .and_then(project_thread_id)
    };
    let root_project =
        |mid: &str, tids: &[String], text: Option<&String>, helper: Option<&String>| {
            promoted(&format!("req:{mid}"))
                .or_else(|| tids.iter().find_map(|tid| promoted(&format!("task:{tid}"))))
                .or_else(|| text.cloned())
                .or_else(|| helper.and_then(|sid| promoted(&format!("helper:{sid}"))))
                .or_else(|| reply_project_scope_by_req.get(mid).cloned())
        };
    // H2b pre-scan: compute real Helper dispatch ownership across requests BEFORE the main
    // bucketing loop (never reading `helper:<sid>.promoted_scope`, and never counting bare
    // `thread_id="helper:<sid>"` follow-up references as independent dispatch owners).
    let mut pre_req_owner: HashMap<String, String> = HashMap::with_capacity(all_requests.len());
    let mut helper_fallback_roots = HashSet::new();
    let mut pre_explicit_norm: HashMap<String, Option<String>> =
        HashMap::with_capacity(all_requests.len());
    for req in &all_requests {
        let explicit_norm = req
            .thread_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(normalize_thread_id);
        let bound_proj = thread_bindings
            .get(&req.id)
            .map(String::as_str)
            .and_then(project_thread_id);
        let explicit_proj = explicit_norm
            .as_deref()
            .and_then(|n| n.strip_prefix("project:"))
            .and_then(project_thread_id);
        let tids = req_task_ids.get(&req.id).map(Vec::as_slice).unwrap_or(&[]);
        let text_proj = split_project_prefix(&req.text)
            .0
            .as_deref()
            .and_then(project_thread_id);
        let task_proj = project_from_tids(tids, text_proj.as_deref());
        let upgrade_proj = task_proj.as_ref().or(text_proj.as_ref());
        let first_helper_sid = req_helper_sids.get(&req.id).and_then(|sids| sids.first());
        let owner = if let Some(proj) = bound_proj {
            proj
        } else if let Some(proj) = explicit_proj {
            proj
        } else if let Some(ref norm) = explicit_norm {
            if let Some(root_mid) = norm.strip_prefix("req:")
                && let Some(resolved) = pre_req_owner.get(root_mid).cloned()
            {
                if !resolved.starts_with("project:")
                    && let Some(proj) = upgrade_proj
                {
                    for val in pre_req_owner.values_mut() {
                        if *val == resolved {
                            *val = proj.clone();
                        }
                    }
                    proj.clone()
                } else {
                    resolved
                }
            } else if let Some(ref proj) = task_proj {
                proj.clone()
            } else if let Some(proj) = norm
                .strip_prefix("task:")
                .and_then(|tid| tasks_by_id.get(tid))
                .and_then(|t| project_thread_id(&t.scope))
            {
                proj
            } else if !norm.starts_with("helper:")
                && let Some(proj) = meta_map
                    .get(norm)
                    .and_then(|m| m.promoted_scope.as_deref())
                    .and_then(project_thread_id)
            {
                proj
            } else if let Some(ref proj) = text_proj {
                proj.clone()
            } else {
                norm.clone()
            }
        } else if let Some(parent_owner) = req
            .reply_to
            .as_deref()
            .and_then(|parent_id| pre_req_owner.get(parent_id))
            .cloned()
        {
            if !parent_owner.starts_with("project:")
                && let Some(proj) = upgrade_proj
            {
                for val in pre_req_owner.values_mut() {
                    if *val == parent_owner {
                        *val = proj.clone();
                    }
                }
                proj.clone()
            } else {
                parent_owner
            }
        } else if let Some(proj) = task_proj {
            proj
        } else if let Some(proj) = root_project(&req.id, tids, text_proj.as_ref(), None) {
            helper_fallback_roots.insert(req.id.clone());
            proj
        } else if tids.len() == 1 {
            format!("task:{}", tids[0])
        } else if tids.len() >= 2 {
            format!("req:{}", req.id)
        } else if let Some(first_sid) = first_helper_sid {
            helper_fallback_roots.insert(req.id.clone());
            format!("helper:{first_sid}")
        } else {
            format!("req:{}", req.id)
        };
        pre_req_owner.insert(req.id.clone(), owner);
        pre_explicit_norm.insert(req.id.clone(), explicit_norm);
    }
    let mut pre_helper_owners: HashMap<String, HashSet<String>> = HashMap::new();
    let mut helper_roots = HashMap::new();
    for req in &all_requests {
        let Some(sids) = req_helper_sids.get(&req.id) else {
            continue;
        };
        let owner = &pre_req_owner[&req.id];
        let explicit_norm = pre_explicit_norm.get(&req.id).and_then(Option::as_deref);
        for sid in sids {
            let helper_alias = format!("helper:{sid}");
            // Do not count a follow-up targeting `thread_id="helper:<sid>"` as a second owner.
            if explicit_norm == Some(helper_alias.as_str()) && *owner == helper_alias {
                continue;
            }
            helper_roots.entry(sid.as_str()).or_insert(req);
            pre_helper_owners
                .entry(sid.clone())
                .or_default()
                .insert(owner.clone());
        }
    }
    // H2c: Any Helper with historical pruned dispatches (or a pruned creation source)
    // stays permanently isolated across buckets even after the expired Ad-hoc thread is purged.
    let mut pre_ambiguous_helper_sids: HashSet<String> = pruned_helper_sids;
    for (sid, owners) in &pre_helper_owners {
        if owners.len() > 1 {
            pre_ambiguous_helper_sids.insert(sid.clone());
        }
    }
    // Only after the ownership pass can legacy Helper metadata safely participate.
    // Use the same project precedence here and below, including for alias follow-ups.
    for (sid, root) in helper_roots {
        if pre_ambiguous_helper_sids.contains(sid) {
            continue;
        }
        let mut owner = pre_req_owner[&root.id].clone();
        if helper_fallback_roots.contains(&root.id) {
            let tids = req_task_ids.get(&root.id).map(Vec::as_slice).unwrap_or(&[]);
            let text = split_project_prefix(&root.text)
                .0
                .as_deref()
                .and_then(project_thread_id);
            let helper = req_helper_sids
                .get(&root.id)
                .and_then(|sids| sids.first())
                .filter(|sid| !pre_ambiguous_helper_sids.contains(*sid));
            if let Some(proj) = root_project(&root.id, tids, text.as_ref(), helper) {
                owner = proj;
            }
        }
        if owner.starts_with("project:") {
            record_bucket_alias(
                &mut bucket_aliases,
                &mut alias_to_bucket,
                &owner,
                format!("helper:{sid}"),
            );
        }
    }

    for req in all_requests {
        let bound_proj = thread_bindings
            .get(&req.id)
            .map(String::as_str)
            .and_then(project_thread_id);
        let explicit_norm = req
            .thread_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(normalize_thread_id);
        let tids = req_task_ids.get(&req.id).map(Vec::as_slice).unwrap_or(&[]);
        let text_proj = split_project_prefix(&req.text)
            .0
            .as_deref()
            .and_then(project_thread_id);
        let task_proj = project_from_tids(tids, text_proj.as_deref());
        let upgrade_proj = task_proj.as_ref().or(text_proj.as_ref());
        let first_helper_sid = req_helper_sids.get(&req.id).and_then(|sids| sids.first());
        let legacy_src = if tids.len() == 1 {
            format!("task:{}", tids[0])
        } else if tids.len() >= 2 {
            format!("req:{}", req.id)
        } else if let Some(sid) = first_helper_sid
            && !pre_ambiguous_helper_sids.contains(sid)
        {
            format!("helper:{sid}")
        } else {
            format!("req:{}", req.id)
        };

        let explicit_proj = explicit_norm
            .as_deref()
            .and_then(|n| n.strip_prefix("project:"))
            .and_then(project_thread_id);

        let (bucket_id, record_legacy_src) = if let Some(proj) = bound_proj {
            (proj, false)
        } else if let Some(proj) = explicit_proj {
            (proj, false)
        } else if let Some(ref norm) = explicit_norm {
            let resolved_existing = if bucket_reqs.contains_key(norm) {
                Some(norm.clone())
            } else if let Some(root_mid) = norm.strip_prefix("req:")
                && let Some(resolved) = req_to_bucket.get(root_mid)
            {
                Some(resolved.clone())
            } else {
                alias_to_bucket.get(norm).cloned()
            };
            if let Some(existing) = resolved_existing {
                if existing.starts_with("project:") {
                    (existing, false)
                } else if let Some(proj) = upgrade_proj {
                    upgrade_bucket(
                        &existing,
                        proj,
                        &mut bucket_order,
                        &mut bucket_reqs,
                        &mut req_to_bucket,
                        &mut bucket_aliases,
                        &mut alias_to_bucket,
                        &mut bucket_legacy_sources,
                    );
                    (proj.clone(), false)
                } else {
                    (existing, false)
                }
            } else if let Some(ref proj) = task_proj {
                (proj.clone(), true)
            } else if let Some(proj) = norm
                .strip_prefix("task:")
                .and_then(|tid| tasks_by_id.get(tid))
                .and_then(|t| project_thread_id(&t.scope))
            {
                (proj, true)
            } else if !norm
                .strip_prefix("helper:")
                .is_some_and(|sid| pre_ambiguous_helper_sids.contains(sid))
                && let Some(proj) = meta_map
                    .get(norm)
                    .and_then(|m| m.promoted_scope.as_deref())
                    .and_then(project_thread_id)
            {
                (proj, true)
            } else {
                (norm.clone(), true)
            }
        } else if let Some(parent_bucket) = req
            .reply_to
            .as_deref()
            .and_then(|parent_id| req_to_bucket.get(parent_id))
            .cloned()
        {
            if parent_bucket.starts_with("project:") {
                (parent_bucket, false)
            } else if let Some(proj) = upgrade_proj {
                upgrade_bucket(
                    &parent_bucket,
                    proj,
                    &mut bucket_order,
                    &mut bucket_reqs,
                    &mut req_to_bucket,
                    &mut bucket_aliases,
                    &mut alias_to_bucket,
                    &mut bucket_legacy_sources,
                );
                (proj.clone(), false)
            } else {
                (parent_bucket, false)
            }
        } else if let Some(ref proj) = task_proj {
            (proj.clone(), true)
        } else if let Some(proj) = root_project(
            &req.id,
            tids,
            text_proj.as_ref(),
            first_helper_sid.filter(|sid| !pre_ambiguous_helper_sids.contains(*sid)),
        ) {
            (proj, true)
        } else {
            if tids.len() == 1 {
                (format!("task:{}", tids[0]), true)
            } else if tids.len() >= 2 {
                (format!("req:{}", req.id), true)
            } else if let Some(first_sid) = first_helper_sid
                && !pre_ambiguous_helper_sids.contains(first_sid)
            {
                (format!("helper:{first_sid}"), true)
            } else {
                (format!("req:{}", req.id), true)
            }
        };
        req_to_bucket.insert(req.id.clone(), bucket_id.clone());
        if record_legacy_src {
            bucket_legacy_sources
                .entry(bucket_id.clone())
                .or_default()
                .insert(legacy_src);
        }
        record_bucket_alias(
            &mut bucket_aliases,
            &mut alias_to_bucket,
            &bucket_id,
            format!("req:{}", req.id),
        );
        if let Some(norm) = explicit_norm
            && !norm
                .strip_prefix("helper:")
                .is_some_and(|sid| pre_ambiguous_helper_sids.contains(sid))
        {
            record_bucket_alias(&mut bucket_aliases, &mut alias_to_bucket, &bucket_id, norm);
        }
        if bucket_id.starts_with("project:") {
            for tid in tids {
                if tasks_by_id
                    .get(tid)
                    .and_then(|t| project_thread_id(&t.scope))
                    .as_deref()
                    == Some(bucket_id.as_str())
                {
                    record_bucket_alias(
                        &mut bucket_aliases,
                        &mut alias_to_bucket,
                        &bucket_id,
                        format!("task:{tid}"),
                    );
                }
            }
        } else if tids.len() >= 2 {
            for tid in tids {
                if first_req_for_task.get(tid).map(String::as_str) == Some(req.id.as_str()) {
                    let task_alias = format!("task:{tid}");
                    if !bucket_reqs.contains_key(&task_alias) {
                        record_bucket_alias(
                            &mut bucket_aliases,
                            &mut alias_to_bucket,
                            &bucket_id,
                            task_alias,
                        );
                    }
                }
            }
        }
        let entry = bucket_reqs.entry(bucket_id.clone()).or_insert_with(|| {
            bucket_order.push(bucket_id);
            Vec::new()
        });
        entry.push(req);
    }

    // Historical project task fallback: ensure every named project scope in `tasks` has a
    // canonical `project:<scope>` Thread and that all its `task:<tid>` aliases resolve to it.
    for scope in &scope_order {
        let pid = format!("project:{scope}");
        if !bucket_reqs.contains_key(&pid) {
            bucket_order.push(pid.clone());
            bucket_reqs.insert(pid.clone(), Vec::new());
        }
        if let Some(scope_tids) = tasks_by_scope.get(scope) {
            for tid in scope_tids {
                record_bucket_alias(
                    &mut bucket_aliases,
                    &mut alias_to_bucket,
                    &pid,
                    format!("task:{tid}"),
                );
            }
        }
    }

    let canonical_ids: HashSet<String> = bucket_order
        .iter()
        .filter(|id| {
            !bucket_reqs.get(*id).is_none_or(Vec::is_empty)
                || id
                    .strip_prefix("project:")
                    .and_then(|s| tasks_by_scope.get(s))
                    .is_some_and(|v| !v.is_empty())
        })
        .cloned()
        .collect();

    // H2: Compute Helper session -> bucket ownership across all surviving buckets.
    // A Helper reused across multiple distinct buckets is shared/ambiguous and MUST NOT
    // become any bucket's alias (preventing meta/trigger/direct-message cross-contamination).
    // Only real Helper dispatches (or a canonical `helper:<sid>` bucket with no other dispatch
    // owners) count as owners so pure alias references do not fabricate false ambiguity.
    let mut helper_buckets: HashMap<String, HashSet<String>> = HashMap::new();
    for id in &bucket_order {
        if !canonical_ids.contains(id) {
            continue;
        }
        if let Some(reqs) = bucket_reqs.get(id) {
            for req in reqs {
                if let Some(sids) = req_helper_sids.get(&req.id) {
                    for sid in sids {
                        helper_buckets
                            .entry(sid.clone())
                            .or_default()
                            .insert(id.clone());
                    }
                }
            }
        }
    }
    for id in &bucket_order {
        if !canonical_ids.contains(id) {
            continue;
        }
        if let Some(sid) = id.strip_prefix("helper:")
            && !helper_buckets.contains_key(sid)
        {
            helper_buckets
                .entry(sid.to_owned())
                .or_default()
                .insert(id.clone());
        }
    }
    // V12: Preload execution settlement facts, latest report rowids, worker alerts,
    // and latest user-visible reply kinds so ThreadSummaryRow.active and needs_you
    // strictly align with build_workflow_runs (paused / settled workers never show active).
    let mut latest_send_by_aid: HashMap<String, (String, String, i64, bool)> = HashMap::new();
    let mut latest_send_rowid_by_aid: HashMap<String, i64> = HashMap::new();
    if caps.has_assignments && caps.has_effects {
        let mut st = c.prepare(
            "SELECT assignment_id, id, state,
                    coalesce(json_extract(payload,'$.after_report_rowid'), 0),
                    coalesce((state='done' AND (json_extract(result,'$.rejected') IS NOT NULL
                                                OR coalesce(json_extract(result,'$.status'),'')='send_rejected')), 0),
                    rowid
             FROM effects
             WHERE kind='send'
               AND (state IN ('sent','pending','dispatching','claimed','unknown')
                    OR (state='done' AND (json_extract(result,'$.rejected') IS NOT NULL
                                          OR coalesce(json_extract(result,'$.status'),'')='send_rejected')))
               AND json_extract(payload,'$.source.direct_message_id') IS NULL
               AND json_extract(payload,'$.direct_message_id') IS NULL
               AND json_extract(payload,'$.source.peer_message_id') IS NULL
               AND json_extract(payload,'$.peer_message_id') IS NULL
               AND coalesce(json_extract(payload,'$.source.chat_message_id'),
                            json_extract(payload,'$.source_message_id'),'') NOT LIKE 'direct:%'
             ORDER BY rowid ASC",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let aid: String = row.get(0)?;
            let send_id: String = row.get(1)?;
            let state: String = row.get(2)?;
            let after_rep: i64 = row.get(3)?;
            let is_rejected = row.get::<_, i64>(4)? != 0;
            let eff_rowid: i64 = row.get(5)?;
            if latest_send_rowid_by_aid
                .get(&aid)
                .is_none_or(|prev| eff_rowid >= *prev)
            {
                latest_send_rowid_by_aid.insert(aid.clone(), eff_rowid);
                latest_send_by_aid.insert(aid, (send_id, state, after_rep, is_rejected));
            }
        }
    }
    let mut send_exec_outcome_by_send: HashMap<String, String> = HashMap::new();
    if caps.has_send_executions {
        let mut st =
            c.prepare("SELECT send_id, outcome FROM send_executions WHERE outcome IS NOT NULL")?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            send_exec_outcome_by_send.insert(row.get(0)?, row.get(1)?);
        }
    }
    let mut alert_outcome_by_send: HashMap<String, String> = HashMap::new();
    {
        let mut st = c.prepare(
            "SELECT text FROM chat_messages WHERE direction='report' AND kind='worker_alert' ORDER BY seq ASC",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let raw: String = row.get(0)?;
            if let Ok(v) = serde_json::from_str::<Value>(&raw)
                && let (Some(sid), Some(outcome)) = (
                    v["send_id"].as_str().or_else(|| v["effect_id"].as_str()),
                    v["outcome"].as_str(),
                )
            {
                alert_outcome_by_send.insert(sid.to_owned(), outcome.to_owned());
            }
        }
    }
    let mut latest_rep_by_aid: HashMap<String, (i64, String, Option<String>, Option<String>)> =
        HashMap::new();
    if caps.has_reports {
        let wf_col = if caps.has_report_waiting_for {
            "r.waiting_for"
        } else {
            "NULL"
        };
        let sql = if caps.has_report_rev_send_id {
            format!(
                "SELECT r.assignment_id, r.rowid, r.kind, {wf_col}, rr.send_id
                 FROM reports r
                 LEFT JOIN report_revisions rr ON rr.report_id=r.id
                 WHERE coalesce(rr.source_message_id,'') NOT LIKE 'direct:%'
                   AND NOT (rr.report_id IS NOT NULL AND rr.revision IS NULL AND rr.source_message_id IS NULL)
                 ORDER BY r.rowid ASC"
            )
        } else if caps.has_report_revisions {
            format!(
                "SELECT r.assignment_id, r.rowid, r.kind, {wf_col}, NULL
                 FROM reports r
                 LEFT JOIN report_revisions rr ON rr.report_id=r.id
                 WHERE coalesce(rr.source_message_id,'') NOT LIKE 'direct:%'
                   AND NOT (rr.report_id IS NOT NULL AND rr.revision IS NULL AND rr.source_message_id IS NULL)
                 ORDER BY r.rowid ASC"
            )
        } else {
            let wf_plain = if caps.has_report_waiting_for {
                "waiting_for"
            } else {
                "NULL"
            };
            format!(
                "SELECT assignment_id, rowid, kind, {wf_plain}, NULL FROM reports ORDER BY rowid ASC"
            )
        };
        let mut st = c.prepare(&sql)?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let aid: String = row.get(0)?;
            let rid: i64 = row.get(1)?;
            let kind: String = row.get(2)?;
            let waiting_for: Option<String> = row.get(3)?;
            let rep_sid: Option<String> = row
                .get::<_, Option<String>>(4)?
                .filter(|s| !s.trim().is_empty());
            if let (Some(rsid), Some((latest_sid, _, _, _))) =
                (rep_sid.as_deref(), latest_send_by_aid.get(&aid))
                && rsid != latest_sid.as_str()
            {
                continue;
            }
            latest_rep_by_aid.insert(
                aid,
                (
                    rid,
                    normalize_report_kind(&kind).to_owned(),
                    waiting_for,
                    rep_sid,
                ),
            );
        }
    }
    let mut latest_reply_kind_by_req: HashMap<String, String> = HashMap::new();
    {
        let mut st = c.prepare(
            "SELECT reply_to, kind FROM chat_messages
             WHERE direction='reply' AND reply_to IS NOT NULL
               AND lower(trim(kind)) NOT IN ('ack','progress')
             ORDER BY seq ASC",
        )?;
        let mut cur = st.query([])?;
        while let Some(row) = cur.next()? {
            let reply_to: String = row.get(0)?;
            let kind: String = row.get(1)?;
            latest_reply_kind_by_req.insert(reply_to, kind.trim().to_ascii_lowercase());
        }
    }
    let mut ambiguous_helper_sids: HashSet<String> = pre_ambiguous_helper_sids;
    for (sid, owners) in &helper_buckets {
        if owners.len() > 1 {
            ambiguous_helper_sids.insert(sid.clone());
        }
    }
    for sid in &ambiguous_helper_sids {
        let helper_alias = format!("helper:{sid}");
        alias_to_bucket.remove(&helper_alias);
        for list in bucket_aliases.values_mut() {
            list.retain(|a| a != &helper_alias);
        }
        for srcs in bucket_legacy_sources.values_mut() {
            srcs.remove(&helper_alias);
        }
    }
    for (sid, owners) in &helper_buckets {
        if ambiguous_helper_sids.contains(sid) {
            continue;
        }
        let helper_alias = format!("helper:{sid}");
        if let Some(owner) = owners.iter().next()
            && owner != &helper_alias
            && !canonical_ids.contains(&helper_alias)
        {
            record_bucket_alias(
                &mut bucket_aliases,
                &mut alias_to_bucket,
                owner,
                helper_alias,
            );
        }
    }
    let mut groups = Vec::with_capacity(bucket_order.len());
    for id in bucket_order {
        let mut requests = bucket_reqs.remove(&id).unwrap_or_default();
        requests.sort_by_key(|r| r.seq);
        let project_scope = id.strip_prefix("project:").map(str::to_owned);
        let has_project_tasks = project_scope
            .as_deref()
            .and_then(|s| tasks_by_scope.get(s))
            .is_some_and(|v| !v.is_empty());
        if requests.is_empty() && !has_project_tasks {
            continue;
        }
        let mut aliases = bucket_aliases.remove(&id).unwrap_or_default();
        aliases.retain(|alias| !canonical_ids.contains(alias));
        let mut seen_tids: HashSet<String> = HashSet::new();
        let mut seen_sids: HashSet<String> = HashSet::new();
        let mut seen_report_ids: HashSet<String> = HashSet::new();
        let mut updated_at = i64::MIN;

        for req in &requests {
            if req.created_at > updated_at {
                updated_at = req.created_at;
            }
            if project_scope.is_none()
                && let Some(tids) = req_task_ids.get(&req.id)
            {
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
        if let Some(ref scope) = project_scope
            && let Some(scope_tids) = tasks_by_scope.get(scope)
        {
            for tid in scope_tids {
                seen_tids.insert(tid.clone());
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
        let mut tasks: Vec<TaskFlowRow> = task_ids
            .iter()
            .filter_map(|tid| tasks_by_id.get(tid).cloned())
            .collect();
        if project_scope.is_some() {
            tasks.sort_by(|a, b| {
                task_display_priority(a)
                    .cmp(&task_display_priority(b))
                    .then_with(|| b.updated_at.cmp(&a.updated_at))
                    .then_with(|| task_rank[&a.id].cmp(&task_rank[&b.id]))
            });
            task_ids = tasks.iter().map(|t| t.id.clone()).collect();
        }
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
        let group_req_ids: HashSet<&str> = requests.iter().map(|r| r.id.as_str()).collect();
        let mut helpers: Vec<HelperFlowRow> = helper_sids
            .iter()
            .filter_map(|sid| helpers_by_sid.get(sid).cloned())
            .collect();
        for h in &mut helpers {
            if !ambiguous_helper_sids.contains(&h.session_id) {
                continue;
            }
            // H2a: Prevent shared Helper direct messages & cross-project source/result leaks.
            h.last_direct = None;
            let own_dispatch = requests.iter().rev().find_map(|r| {
                dispatches_by_req_sid
                    .get(&(r.id.clone(), h.session_id.clone()))
                    .map(|rmid| (r, rmid.as_deref()))
            });
            if let Some((own_req, own_rmid)) = own_dispatch {
                let orig_source_matches = h.source_message_id == own_req.id;
                h.source_message_id = own_req.id.clone();
                h.source_user_seq = Some(own_req.user_seq);
                h.source_preview = preview(&Value::String(own_req.text.clone()));
                if let Some(rmid) = own_rmid {
                    h.result_message_id = Some(rmid.to_owned());
                    h.result_preview = helper_result_info_by_rid
                        .get(&format!("helper-{rmid}"))
                        .or_else(|| helper_result_info_by_rid.get(rmid))
                        .and_then(|(_, prev)| prev.clone());
                } else if orig_source_matches
                    && let Some(orig_rmid) = h.result_message_id.as_deref()
                    && helper_result_info_by_rid
                        .get(&format!("helper-{orig_rmid}"))
                        .or_else(|| helper_result_info_by_rid.get(orig_rmid))
                        .is_some_and(|(reply_to, _)| {
                            reply_to.as_deref() == Some(own_req.id.as_str())
                        })
                {
                    // Keep own result when legacy chat_helpers row matches this exact request.
                } else {
                    h.result_message_id = None;
                    h.result_preview = None;
                }
            } else if group_req_ids.contains(h.source_message_id.as_str()) {
                let result_belongs_here = h.result_message_id.as_deref().is_some_and(|rmid| {
                    helper_result_info_by_rid
                        .get(&format!("helper-{rmid}"))
                        .or_else(|| helper_result_info_by_rid.get(rmid))
                        .is_some_and(|(reply_to, _)| {
                            reply_to
                                .as_deref()
                                .is_some_and(|p| group_req_ids.contains(p))
                        })
                });
                if !result_belongs_here {
                    h.result_message_id = None;
                    h.result_preview = None;
                }
            } else {
                h.source_message_id = String::new();
                h.source_user_seq = None;
                h.source_preview = None;
                h.result_message_id = None;
                h.result_preview = None;
            }
        }
        for h in &helpers {
            if h.created_at > updated_at {
                updated_at = h.created_at;
            }
            if !ambiguous_helper_sids.contains(&h.session_id)
                && let Some(rmid) = h.result_message_id.as_deref()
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

        let canonical_meta = meta_map.get(&id);
        let alias_metas: Vec<&ThreadMetaRow> = aliases
            .iter()
            .filter_map(|alias| meta_map.get(alias))
            .collect();
        let (pinned, promoted_scope, archived_at, meta_expires_at, custom_title) =
            if let Some(cm) = canonical_meta {
                (
                    cm.pinned,
                    cm.promoted_scope
                        .clone()
                        .filter(|s| validate_project_scope(s).is_ok()),
                    cm.archived_at,
                    cm.expires_at,
                    cm.custom_title.clone(),
                )
            } else {
                let pinned = alias_metas.iter().any(|m| m.pinned);
                let promoted_scope = alias_metas
                    .iter()
                    .filter(|m| {
                        m.promoted_scope
                            .as_deref()
                            .is_some_and(|s| validate_project_scope(s).is_ok())
                    })
                    .max_by_key(|m| m.updated_at)
                    .and_then(|m| m.promoted_scope.clone());
                let custom_title = alias_metas
                    .iter()
                    .filter(|m| m.custom_title.is_some())
                    .max_by_key(|m| m.updated_at)
                    .and_then(|m| m.custom_title.clone());
                let legacy_sources = bucket_legacy_sources.get(&id);
                let all_legacy_archived = !alias_metas.is_empty()
                    && alias_metas.iter().all(|m| m.archived_at.is_some())
                    && legacy_sources.is_none_or(|srcs| {
                        srcs.iter().all(|src| {
                            meta_map.get(src).and_then(|m| m.archived_at).is_some()
                                || src.strip_prefix("task:").is_some_and(|tid| {
                                    first_req_for_task
                                        .get(tid)
                                        .and_then(|mid| meta_map.get(&format!("req:{mid}")))
                                        .and_then(|m| m.archived_at)
                                        .is_some()
                                })
                        })
                    });
                let archived_at = if all_legacy_archived {
                    alias_metas.iter().filter_map(|m| m.archived_at).max()
                } else {
                    None
                };
                let meta_expires_at = alias_metas.iter().filter_map(|m| m.expires_at).max();
                (
                    pinned,
                    promoted_scope,
                    archived_at,
                    meta_expires_at,
                    custom_title,
                )
            };

        let first_req = requests.first();
        let latest_req = requests.last();
        let (_, clean_first_line) = first_req
            .map(|r| clean_request_first_line(&r.text, 96))
            .unwrap_or_else(|| (None, String::new()));
        // Establish project scope from the first valid [Project: ...] prefix so later messages cannot silently hijack it.
        let parsed_scope = requests.iter().find_map(|r| {
            split_project_prefix(&r.text)
                .0
                .filter(|s| validate_project_scope(s).is_ok())
        });

        let kind = if project_scope.is_some()
            || !tasks.is_empty()
            || promoted_scope.is_some()
            || parsed_scope.is_some()
            || id.starts_with("task:")
        {
            ThreadKind::Project
        } else {
            ThreadKind::Adhoc
        };

        let scope = project_scope
            .clone()
            .or_else(|| promoted_scope.clone())
            .or_else(|| primary_task.and_then(|t| (!t.scope.is_empty()).then(|| t.scope.clone())))
            .or_else(|| parsed_scope.clone());

        let title = if let Some(ct) = custom_title.clone() {
            ct
        } else if let Some(ref proj) = project_scope {
            proj.clone()
        } else if id.starts_with("task:") || (kind == ThreadKind::Project && tasks.len() == 1) {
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
        let latest_req_active = latest_req
            .is_some_and(|r| matches!(r.state.as_str(), "pending" | "claimed" | "unknown"));
        let mut has_running_worker = false;
        let mut any_worker_paused = false;
        let mut any_worker_failed = false;
        let mut any_worker_ended = false;
        let mut any_worker_send_rejected = false;
        let mut any_worker_send_unknown = false;
        for t in &tasks {
            if matches!(
                t.status.as_str(),
                "done" | "cancelled" | "review" | "backlog"
            ) {
                continue;
            }
            let Some(ast) = t.assignment_status.as_deref() else {
                continue;
            };
            match ast {
                "unknown" => {
                    any_worker_send_unknown = true;
                    continue;
                }
                "send_rejected" | "waiting" => {
                    any_worker_send_rejected = true;
                    continue;
                }
                "failed" => {
                    any_worker_failed = true;
                    continue;
                }
                "pending" | "bound" | "dispatched" => {}
                _ => continue,
            }
            let Some(aid) = t.assignment_id.as_deref() else {
                has_running_worker = true;
                continue;
            };
            let latest_send = latest_send_by_aid.get(aid);
            let rep_after_send =
                latest_rep_by_aid
                    .get(aid)
                    .and_then(|(rowid, kind, waiting_for, rep_sid)| {
                        let after_ok = match latest_send {
                            Some((send_id, _, after_rid, _)) => match rep_sid.as_deref() {
                                Some(rsid) => rsid == send_id.as_str(),
                                None => *rowid > *after_rid,
                            },
                            None => true,
                        };
                        after_ok.then_some((kind.as_str(), waiting_for.as_deref()))
                    });
            if let Some((send_id, send_state, _, is_rejected)) = latest_send {
                if *is_rejected {
                    any_worker_send_rejected = true;
                    continue;
                }
                if send_state == "unknown" {
                    any_worker_send_unknown = true;
                    continue;
                }
                if let Some(outcome) = send_exec_outcome_by_send.get(send_id) {
                    match outcome.as_str() {
                        "failed" | "cancelled" => {
                            if !matches!(rep_after_send, Some(("ready", _))) {
                                any_worker_failed = true;
                            }
                        }
                        "completed" => match rep_after_send {
                            Some(("ready", _)) => {}
                            Some(("paused", Some("dependency"))) => has_running_worker = true,
                            Some(("paused", _)) => any_worker_paused = true,
                            Some(("failed", _)) => any_worker_failed = true,
                            _ => any_worker_ended = true,
                        },
                        _ => has_running_worker = true,
                    }
                    continue;
                }
                if let Some(alert_out) = alert_outcome_by_send.get(send_id) {
                    match alert_out.as_str() {
                        "failed" | "cancelled" => any_worker_failed = true,
                        "completed" => any_worker_ended = true,
                        _ => {}
                    }
                    continue;
                }
                if matches!(send_state.as_str(), "pending" | "dispatching")
                    && rep_after_send.is_none()
                {
                    has_running_worker = true;
                    continue;
                }
            }
            match rep_after_send {
                Some(("paused", Some("dependency"))) => has_running_worker = true,
                Some(("paused", _)) => any_worker_paused = true,
                Some(("failed", _)) => any_worker_failed = true,
                Some(("ready", _)) => {}
                _ => has_running_worker = true,
            }
        }
        let has_running_helper = helpers.iter().any(|h| h.state == "dispatched");
        let active = has_active_req || has_running_worker || has_running_helper;

        let any_task_blocked = tasks.iter().any(|t| {
            !matches!(t.status.as_str(), "done" | "cancelled")
                && t.blocked_reason.as_deref().is_some_and(|r| !r.is_empty())
        });
        let any_task_review = tasks.iter().any(|t| {
            t.status == "review" || t.latest_report.as_ref().is_some_and(|r| r.approvable)
        });
        let any_worker_attention = tasks.iter().any(|t| {
            !matches!(t.status.as_str(), "done" | "cancelled")
                && matches!(
                    t.assignment_status.as_deref(),
                    Some("unknown" | "waiting" | "send_rejected" | "failed")
                )
        });
        let any_helper_unknown = helpers.iter().any(|h| h.state == "unknown");
        let any_req_unknown = requests.iter().any(|r| r.state == "unknown");
        let has_decision_needed = latest_req.is_some_and(|r| {
            latest_reply_kind_by_req.get(&r.id).map(String::as_str) == Some("question")
        });
        let needs_you = any_req_unknown
            || any_task_blocked
            || any_task_review
            || any_worker_attention
            || any_worker_send_rejected
            || any_worker_send_unknown
            || any_worker_failed
            || any_helper_unknown
            || has_decision_needed;

        let status = if latest_req_active {
            latest_req.unwrap().state.clone()
        } else if !tasks.is_empty() {
            if any_task_blocked || any_worker_send_rejected {
                "blocked".to_owned()
            } else if any_task_review {
                "review".to_owned()
            } else if !has_running_worker && any_worker_failed {
                "failed".to_owned()
            } else if !has_running_worker && any_worker_paused {
                "paused".to_owned()
            } else if !has_running_worker && any_worker_send_unknown {
                "unknown".to_owned()
            } else if !has_running_worker && any_worker_ended {
                "ended".to_owned()
            } else if let Some(task) = primary_task {
                task.status.clone()
            } else if let Some(req) = latest_req {
                req.state.clone()
            } else {
                "done".to_owned()
            }
        } else if let Some(helper) = primary_helper {
            helper.state.clone()
        } else if let Some(req) = latest_req {
            req.state.clone()
        } else {
            "done".to_owned()
        };

        let mut seen_trigger_ids: HashSet<String> = HashSet::new();
        let mut merged_triggers: Vec<(i64, ThreadTriggerRow)> = Vec::new();
        for key in std::iter::once(&id).chain(aliases.iter()) {
            if let Some(list) = triggers_map.get(key) {
                for (created_at, tr) in list {
                    if seen_trigger_ids.insert(tr.id.clone()) {
                        merged_triggers.push((*created_at, tr.clone()));
                    }
                }
            }
        }
        merged_triggers
            .sort_by(|(ts_a, a), (ts_b, b)| ts_a.cmp(ts_b).then_with(|| a.id.cmp(&b.id)));
        let db_triggers: Vec<ThreadTriggerRow> =
            merged_triggers.into_iter().map(|(_, tr)| tr).collect();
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
                last_fired_at: latest_req
                    .map(|r| r.created_at)
                    .or_else(|| (updated_at > i64::MIN).then_some(updated_at)),
                last_status: latest_req
                    .map(|r| r.state.clone())
                    .or_else(|| Some(status.clone())),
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
            meta_expires_at.or_else(|| Some(updated_at.saturating_add(ttl_ms)))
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
        let task_ids: Vec<String> = tasks.iter().map(|t| t.id.clone()).collect();
        let mut worker_aids: Vec<String> = Vec::new();
        let mut worker_sids: Vec<String> = Vec::new();
        if caps.direct {
            for tid in &task_ids {
                if let Some(list) = task_assignments_map.get(tid) {
                    for (aid, sid) in list {
                        worker_aids.push(aid.clone());
                        if let Some(s) = sid {
                            worker_sids.push(s.clone());
                        }
                    }
                }
            }
        }
        let direct_helper_sids: Vec<String> = helpers
            .iter()
            .filter(|h| !ambiguous_helper_sids.contains(&h.session_id))
            .map(|h| h.session_id.clone())
            .collect();
        let req_id_set: HashSet<&str> = request_ids.iter().map(String::as_str).collect();
        let direct_msgs = load_thread_direct_messages(
            c,
            caps,
            &worker_aids,
            &worker_sids,
            &direct_helper_sids,
            &req_id_set,
        )?;
        for dm in &direct_msgs {
            let ts = dm.answered_at.unwrap_or(dm.updated_at).max(dm.created_at);
            if ts > updated_at {
                updated_at = ts;
            }
        }
        if updated_at == i64::MIN {
            updated_at = 0;
        }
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
            run_count: requests.len() + direct_msgs.len(),
            report_count: seen_report_ids.len(),
            latest_request_id: latest_req.map(|r| r.id.clone()).unwrap_or_default(),
            first_user_seq: first_req.map_or(0, |r| r.user_seq),
            last_user_seq: latest_req.map_or(0, |r| r.user_seq),
            primary_task_id,
            primary_worker_id,
            primary_worker_session_id,
            primary_helper_session_id,
            executor_label,
            updated_at,
            request_ids,
            task_ids,
            custom_title,
            archived_at,
        };
        groups.push(ThreadGroup {
            row,
            aliases,
            triggers,
            has_enabled_non_manual_trigger,
            archived_at,
            promoted_scope,
            requests,
            tasks,
            helpers,
            direct_helper_sids,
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
#[derive(Deserialize)]
struct ChatMsgLite {
    seq: i64,
    id: String,
    text: String,
    reply_to: Option<String>,
    task_id: Option<String>,
    report_id: Option<String>,
    kind: String,
    created_at: i64,
}
struct HelperDispatchLite {
    session_id: String,
    state: String,
    result_message_id: Option<String>,
    created_at: i64,
    parent_task_message_id: Option<String>,
}
fn load_thread_direct_messages(
    c: &Connection,
    caps: SchemaCaps,
    worker_aids: &[String],
    worker_sids: &[String],
    helper_sids: &[String],
    excluded_ids: &HashSet<&str>,
) -> Db<Vec<DirectMessage>> {
    if !caps.direct {
        return Ok(Vec::new());
    }
    let direct_cols = if caps.has_direct_replies {
        "*"
    } else {
        "id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at"
    };
    let mut raw: Vec<DirectMessage> = Vec::new();
    if !worker_aids.is_empty() || !worker_sids.is_empty() {
        let aids_json = serde_json::to_string(worker_aids)?;
        let sids_json = serde_json::to_string(worker_sids)?;
        let historical = if caps.has_effects {
            " OR session_id IN (SELECT json_extract(payload,'$.session_id') FROM effects
                  WHERE kind='send' AND assignment_id IN (SELECT value FROM json_each(?1)))"
        } else {
            ""
        };
        raw.extend(typed::<DirectMessage>(
            c,
            &format!(
                "SELECT {direct_cols} FROM agent_direct_messages
                 WHERE target_kind='worker'
                   AND (target_id IN (SELECT value FROM json_each(?1))
                        OR session_id IN (SELECT value FROM json_each(?2)){historical})
                 ORDER BY created_at ASC, rowid ASC"
            ),
            [&aids_json, &sids_json],
        )?);
    }
    if !helper_sids.is_empty() {
        let hsids_json = serde_json::to_string(helper_sids)?;
        raw.extend(typed::<DirectMessage>(
            c,
            &format!(
                "SELECT {direct_cols} FROM agent_direct_messages
                 WHERE target_kind='helper'
                   AND state IN ('direct','answered','turn_failed','failed','unknown')
                   AND session_id IN (SELECT value FROM json_each(?1))
                 ORDER BY created_at ASC, rowid ASC"
            ),
            [&hsids_json],
        )?);
    }
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::with_capacity(raw.len());
    for dm in raw {
        if !excluded_ids.contains(dm.id.as_str()) && seen.insert(dm.id.clone()) {
            out.push(dm);
        }
    }
    out.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    Ok(out)
}
fn build_workflow_runs(
    c: &Connection,
    caps: SchemaCaps,
    group: &ThreadGroup,
) -> Db<Vec<WorkflowRunRow>> {
    if group.requests.is_empty() && group.tasks.is_empty() {
        return Ok(Vec::new());
    }
    let req_ids_json = serde_json::to_string(&group.row.request_ids)?;
    let task_ids: Vec<String> = group.tasks.iter().map(|t| t.id.clone()).collect();
    let task_ids_json = serde_json::to_string(&task_ids)?;
    let tasks_by_id: HashMap<&str, &TaskFlowRow> =
        group.tasks.iter().map(|t| (t.id.as_str(), t)).collect();
    let agent_profiles = load_agent_profiles_map(c, caps)?;
    let approvable_by_task = resolve_approvable_report_ids(c, caps, &task_ids)?;
    let accepted_by_task = resolve_accepted_report_ids(c, caps, &task_ids)?;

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
    struct TaskSendLite {
        send_id: String,
        session_id: Option<String>,
        rowid: i64,
        state: String,
        created_at: i64,
        after_report_rowid: i64,
        is_rejected: bool,
    }
    let mut latest_task_send: HashMap<(String, String), TaskSendLite> = HashMap::new();
    let mut task_sends_by_aid_run: HashMap<(String, String), Vec<String>> = HashMap::new();
    let mut dispatches = Vec::new();
    let mut all_sends_by_sid: HashMap<String, Vec<(String, i64)>> = HashMap::new();
    let mut resolved_pauses = HashSet::new();
    struct ReceiverSend {
        created_at: i64,
        order: i64,
        mid: String,
        session: Option<String>,
        revision: Option<i64>,
    }
    struct ValidSendLite {
        send_id: String,
        eff_rowid: i64,
        created_at: i64,
        after_report_rowid: i64,
    }
    let mut receiver_sends: HashMap<String, Vec<ReceiverSend>> = HashMap::new();
    let mut valid_sends: HashMap<String, Vec<ValidSendLite>> = HashMap::new();
    let mut send_rowid_by_id: HashMap<String, i64> = HashMap::new();
    let mut coordination: HashMap<String, Vec<Value>> = HashMap::new();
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
        if caps.has_effects {
            let mut st = c.prepare(
                "SELECT e.assignment_id,src.id,e.id,e.state,e.created_at,original.id,
                        coalesce(json_extract(e.payload,'$.after_report_rowid'), 0),
                        coalesce((e.state='done' AND (json_extract(e.result,'$.rejected') IS NOT NULL
                                                      OR coalesce(json_extract(e.result,'$.status'),'')='send_rejected')), 0),
                        e.rowid, json_extract(e.payload,'$.session_id'),json_extract(e.payload,'$.clarified_report_id'),
                        coalesce(json_extract(e.payload,'$.broadcast'),0),json_extract(e.payload,'$.prompt'),json_extract(e.result,'$.skipped'),
                        json_extract(e.payload,'$.revision')
                 FROM effects e JOIN assignments a ON a.id=e.assignment_id JOIN tasks t ON t.id=a.task_id
                 LEFT JOIN chat_messages src ON src.direction='user' AND src.id=coalesce(
                    json_extract(e.payload,'$.source.chat_message_id'),json_extract(e.payload,'$.source_message_id'))
                 LEFT JOIN chat_messages original ON original.direction='user' AND original.id=json_extract(t.source,'$.chat_message_id')
                 WHERE e.kind='send' AND a.task_id IN (SELECT value FROM json_each(?1))
                   AND json_extract(e.payload,'$.source.direct_message_id') IS NULL
                   AND json_extract(e.payload,'$.direct_message_id') IS NULL
                   AND json_extract(e.payload,'$.source.peer_message_id') IS NULL
                   AND json_extract(e.payload,'$.peer_message_id') IS NULL
                   AND coalesce(json_extract(e.payload,'$.source.chat_message_id'),
                                json_extract(e.payload,'$.source_message_id'),'') NOT LIKE 'direct:%'
                 ORDER BY e.rowid ASC",
            )?;
            let mut cur = st.query([&task_ids_json])?;
            while let Some(row) = cur.next()? {
                let aid: String = row.get(0)?;
                let state: String = row.get(3)?;
                let mid = row.get::<_, Option<String>>(1)?;
                let original = row.get::<_, Option<String>>(5)?;
                let is_rejected = row.get::<_, i64>(7)? != 0;
                let eff_rowid: i64 = row.get(8)?;
                let clarified: Option<String> = row.get(10)?;
                let broadcast: bool = row.get(11)?;
                let rejected = is_rejected
                    || matches!(state.as_str(), "failed" | "rejected" | "skipped")
                    || !matches!(row.get_ref(13)?, ValueRef::Null);
                if !rejected {
                    if let Some(parent) = &mid {
                        receiver_sends
                            .entry(aid.clone())
                            .or_default()
                            .push(ReceiverSend {
                                created_at: row.get(4)?,
                                order: eff_rowid,
                                mid: parent.clone(),
                                session: row.get(9)?,
                                revision: row.get(14)?,
                            });
                    }
                    let send_id: String = row.get(2)?;
                    let created_at: i64 = row.get(4)?;
                    let after_report_rowid: i64 = row.get(6)?;
                    send_rowid_by_id.insert(send_id.clone(), eff_rowid);
                    valid_sends
                        .entry(aid.clone())
                        .or_default()
                        .push(ValidSendLite {
                            send_id,
                            eff_rowid,
                            created_at,
                            after_report_rowid,
                        });
                    if let Some(rid) = &clarified {
                        resolved_pauses.insert((aid.clone(), rid.clone()));
                    }
                }
                if (broadcast || clarified.is_some())
                    && let Some(parent) = mid.as_ref().or(original.as_ref())
                {
                    let status = if rejected {
                        "failed"
                    } else {
                        match state.as_str() {
                            "sent" | "done" => "done",
                            "pending" | "dispatching" | "claimed" => "queued",
                            _ => "unknown",
                        }
                    };
                    coordination.entry(parent.clone()).or_default().push(json!({
                        "aid":aid, "kind":if broadcast {"broadcast"} else {"clarify"},
                        "id":row.get::<_,String>(2)?, "status":status,
                        "prompt":row.get::<_,Option<String>>(12)?,
                        "created_at":row.get::<_,i64>(4)?, "report_id":clarified
                    }));
                }
                let is_real_dispatch = matches!(
                    state.as_str(),
                    "sent" | "pending" | "dispatching" | "claimed" | "unknown"
                ) || is_rejected;
                if is_real_dispatch {
                    dispatches.push((
                        row.get::<_, String>(2)?,
                        eff_rowid,
                        row.get::<_, Option<String>>(9)?,
                        aid.clone(),
                    ));
                }
                if is_real_dispatch
                    && let Some(parent) = mid
                        .as_ref()
                        .or(original.as_ref())
                        .or_else(|| assignment_source_mid.get(&aid))
                {
                    let send_id: String = row.get(2)?;
                    let created_at: i64 = row.get(4)?;
                    let after_report_rowid: i64 = row.get(6)?;
                    let key = (aid.clone(), parent.clone());
                    task_sends_by_aid_run
                        .entry(key.clone())
                        .or_default()
                        .push(send_id.clone());
                    if latest_task_send
                        .get(&key)
                        .is_none_or(|existing| eff_rowid >= existing.rowid)
                    {
                        latest_task_send.insert(
                            key,
                            TaskSendLite {
                                send_id,
                                session_id: row.get(9)?,
                                rowid: eff_rowid,
                                state: state.clone(),
                                created_at,
                                after_report_rowid,
                                is_rejected,
                            },
                        );
                    }
                }
                let Some(mid) = mid else {
                    continue;
                };
                attributed_aids.insert(aid.clone());
                let entry = send_effect_aids_by_mid.entry(mid).or_default();
                if !entry.contains(&aid) {
                    entry.push(aid);
                }
            }
        }
    }
    struct SendExecutionLite {
        session_id: String,
        turn_id: Option<String>,
        outcome: Option<String>,
        settled_at: Option<i64>,
    }
    let mut send_exec_by_send_id: HashMap<String, SendExecutionLite> = HashMap::new();
    if caps.has_send_executions && !assignment_order.is_empty() {
        let aids_json = serde_json::to_string(&assignment_order)?;
        let mut st = c.prepare(
            "SELECT send_id, turn_id, outcome, settled_at, session_id FROM send_executions
             WHERE assignment_id IN (SELECT value FROM json_each(?1))",
        )?;
        let mut cur = st.query([&aids_json])?;
        while let Some(row) = cur.next()? {
            send_exec_by_send_id.insert(
                row.get(0)?,
                SendExecutionLite {
                    session_id: row.get(4)?,
                    turn_id: row.get(1)?,
                    outcome: row.get(2)?,
                    settled_at: row.get(3)?,
                },
            );
        }
    }
    for (send_id, order, payload_sid, aid) in dispatches {
        let sid = send_exec_by_send_id
            .get(&send_id)
            .map(|sx| sx.session_id.clone())
            .or(payload_sid)
            .or_else(|| {
                assignments_by_id
                    .get(&aid)
                    .and_then(|a| a.session_id.clone())
            });
        if let Some(sid) = sid {
            all_sends_by_sid
                .entry(sid)
                .or_default()
                .push((send_id, order));
        }
    }
    struct PeerMessageLite {
        effect_order: Option<i64>,
        session: Option<String>,
        revision: Option<i64>,
        id: String,
        run_request_id: Option<String>,
        from_assignment_id: String,
        to_assignment_id: String,
        kind: String,
        text: String,
        state: String,
        created_at: i64,
        delivered_at: Option<i64>,
    }
    let mut thread_peer_msgs: Vec<PeerMessageLite> = Vec::new();
    if caps.has_peer_messages && !assignment_order.is_empty() {
        let aids_json = serde_json::to_string(&assignment_order)?;
        let (extra, join) = if caps.has_effects {
            (
                "e.rowid,json_extract(e.payload,'$.session_id'),json_extract(e.payload,'$.peer_to_revision')",
                "LEFT JOIN effects e ON e.id=pm.effect_id",
            )
        } else {
            ("NULL,NULL,NULL", "")
        };
        let mut st = c.prepare(&format!(
            "SELECT pm.id, pm.run_request_id, pm.from_assignment_id, pm.to_assignment_id, pm.kind,
                    pm.text, pm.state, pm.created_at, pm.delivered_at, {extra}
             FROM peer_messages pm {join}
             WHERE pm.from_assignment_id IN (SELECT value FROM json_each(?1))
               AND pm.to_assignment_id IN (SELECT value FROM json_each(?1))
             ORDER BY pm.created_at ASC, pm.rowid ASC"
        ))?;
        let mut cur = st.query([&aids_json])?;
        while let Some(row) = cur.next()? {
            thread_peer_msgs.push(PeerMessageLite {
                effect_order: row.get(9)?,
                session: row.get(10)?,
                revision: row.get(11)?,
                id: row.get(0)?,
                run_request_id: row.get(1)?,
                from_assignment_id: row.get(2)?,
                to_assignment_id: row.get(3)?,
                kind: row.get(4)?,
                text: row.get(5)?,
                state: row.get(6)?,
                created_at: row.get(7)?,
                delivered_at: row.get(8)?,
            });
        }
    }

    let mut thread_reports: Vec<(String, i64, ReportRow)> = Vec::new();
    let mut report_send_id_by_rid: HashMap<String, String> = HashMap::new();
    let mut unverified_report_ids: HashSet<String> = HashSet::new();
    if caps.has_reports && caps.has_assignments && caps.has_tasks && !task_ids.is_empty() {
        let (rr_cols, rr_join, cur_expr) = report_query_parts(caps);
        let send_id_col = if caps.has_report_rev_send_id {
            "rr.send_id _rep_send_id"
        } else {
            "NULL _rep_send_id"
        };
        let unverified_col = if caps.has_report_revisions {
            "coalesce((rr.report_id IS NOT NULL AND rr.revision IS NULL AND rr.source_message_id IS NULL), 0) _rep_unverified"
        } else {
            "0 _rep_unverified"
        };
        let sql = format!(
            "SELECT a.task_id _task_id,r.rowid _rep_rowid,{send_id_col},{unverified_col},r.*,{rr_cols},{cur_expr} AS current FROM reports r {rr_join}
             WHERE a.task_id IN (SELECT value FROM json_each(?1))
             ORDER BY r.created_at ASC,r.rowid ASC"
        );
        for mut val in rows(c, &sql, [&task_ids_json])? {
            let tid = val
                .as_object_mut()
                .and_then(|o| o.remove("_task_id"))
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default();
            let rep_rowid = val
                .as_object_mut()
                .and_then(|o| o.remove("_rep_rowid"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let rep_send_id = val
                .as_object_mut()
                .and_then(|o| o.remove("_rep_send_id"))
                .and_then(|v| v.as_str().map(str::to_owned))
                .filter(|s| !s.trim().is_empty());
            let rep_unverified = val
                .as_object_mut()
                .and_then(|o| o.remove("_rep_unverified"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0)
                != 0;
            let mut rep: ReportRow = normalize_report_row(serde_json::from_value(val)?);
            rep.approvable = approvable_by_task
                .get(&tid)
                .is_some_and(|rid| rid == &rep.id);
            rep.accepted = accepted_by_task.get(&tid).is_some_and(|rid| rid == &rep.id);
            if let Some(sid) = rep_send_id {
                report_send_id_by_rid.insert(rep.id.clone(), sid);
            }
            if rep_unverified {
                unverified_report_ids.insert(rep.id.clone());
            }
            thread_reports.push((tid, rep_rowid, rep));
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
    if caps.has_helper_dispatches && caps.has_helpers {
        let mut st = c.prepare(
            "SELECT source_message_id, session_id FROM helper_dispatches
             WHERE state!='pruned'
               AND source_message_id IN (SELECT value FROM json_each(?1))
             ORDER BY created_at ASC",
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
    let mut dispatches_by_req: HashMap<String, Vec<HelperDispatchLite>> = HashMap::new();
    if caps.has_helper_dispatches && caps.has_helpers {
        let parent_col = if caps.has_dispatch_parent {
            "parent_task_message_id"
        } else {
            "NULL"
        };
        let sql = format!(
            "SELECT source_message_id, session_id, state, result_message_id, created_at, {parent_col}
             FROM helper_dispatches
             WHERE state!='pruned'
               AND source_message_id IN (SELECT value FROM json_each(?1))
             ORDER BY created_at ASC, rowid ASC"
        );
        let mut st = c.prepare(&sql)?;
        let mut cur = st.query([&req_ids_json])?;
        while let Some(row) = cur.next()? {
            let src_mid: String = row.get(0)?;
            let disp = HelperDispatchLite {
                session_id: row.get(1)?,
                state: row.get(2)?,
                result_message_id: row.get(3)?,
                created_at: row.get(4)?,
                parent_task_message_id: row.get(5)?,
            };
            dispatches_by_req.entry(src_mid).or_default().push(disp);
        }
    }

    let mut helper_rids: Vec<String> = group
        .helpers
        .iter()
        .filter(|h| group.direct_helper_sids.contains(&h.session_id))
        .filter_map(|h| {
            h.result_message_id
                .as_deref()
                .filter(|r| !r.starts_with("direct-"))
                .map(|r| format!("helper-{r}"))
        })
        .collect();
    for list in dispatches_by_req.values() {
        for d in list {
            if let Some(rmid) = d.result_message_id.as_deref() {
                if rmid.starts_with("direct-") {
                    continue;
                }
                let rid = format!("helper-{rmid}");
                if !helper_rids.contains(&rid) {
                    helper_rids.push(rid);
                }
            }
        }
    }
    let helper_rids_json = serde_json::to_string(&helper_rids)?;
    let mut helper_result_msgs: Vec<ChatMsgLite> = Vec::new();
    {
        let mut st = c.prepare(
            "SELECT seq, id, text, reply_to, task_id, report_id, kind, created_at FROM chat_messages
             WHERE direction='report' AND kind='helper_result'
               AND coalesce(report_id, '') NOT LIKE 'helper-direct-%'
               AND (reply_to IN (SELECT value FROM json_each(?1))
                    OR report_id IN (SELECT value FROM json_each(?2)))
             ORDER BY seq ASC",
        )?;
        let mut cur = st.query([&req_ids_json, &helper_rids_json])?;
        while let Some(row) = cur.next()? {
            helper_result_msgs.push(ChatMsgLite {
                seq: row.get(0)?,
                id: row.get(1)?,
                text: row.get(2)?,
                reply_to: row.get(3)?,
                task_id: row.get(4)?,
                report_id: row.get(5)?,
                kind: row.get(6)?,
                created_at: row.get(7)?,
            });
        }
    }

    let worker_alerts: Vec<ChatMsgLite> = typed(
        c,
        "SELECT seq,id,text,reply_to,task_id,report_id,kind,created_at FROM chat_messages
         WHERE direction='report' AND kind='worker_alert'
           AND (reply_to IN (SELECT value FROM json_each(?1)) OR
                (reply_to IS NULL AND task_id IN (SELECT value FROM json_each(?2))))
         ORDER BY seq",
        [&req_ids_json, &task_ids_json],
    )?;
    let mut reply_parents = group.row.request_ids.clone();
    reply_parents.extend(worker_alerts.iter().map(|alert| alert.id.clone()));
    let reply_parents_json = serde_json::to_string(&reply_parents)?;
    let mut all_thread_report_ids: Vec<String> = thread_reports
        .iter()
        .map(|(_, _, r)| r.id.clone())
        .collect();
    all_thread_report_ids.extend(helper_rids.iter().cloned());
    for msg in helper_result_msgs.iter().chain(&worker_alerts) {
        if let Some(rid) = &msg.report_id
            && !all_thread_report_ids.contains(rid)
        {
            all_thread_report_ids.push(rid.clone());
        }
    }
    let all_rids_json = serde_json::to_string(&all_thread_report_ids)?;
    let mut report_event_seq_by_rid: HashMap<String, i64> = HashMap::new();
    if !all_thread_report_ids.is_empty() {
        let mut st = c.prepare(
            "SELECT report_id, MIN(seq) FROM chat_messages
             WHERE direction='report'
               AND report_id IN (SELECT value FROM json_each(?1))
             GROUP BY report_id",
        )?;
        let mut cur = st.query([&all_rids_json])?;
        while let Some(row) = cur.next()? {
            let rid: String = row.get(0)?;
            let seq: i64 = row.get(1)?;
            report_event_seq_by_rid.insert(rid, seq);
        }
    }
    let mut reply_msgs: Vec<ChatMsgLite> = Vec::new();
    {
        let mut st = c.prepare(
            "SELECT seq, id, text, reply_to, task_id, report_id, kind, created_at FROM chat_messages
             WHERE direction='reply'
               AND (reply_to IN (SELECT value FROM json_each(?1))
                    OR report_id IN (SELECT value FROM json_each(?2)))
             ORDER BY seq ASC",
        )?;
        let mut cur = st.query([&reply_parents_json, &all_rids_json])?;
        while let Some(row) = cur.next()? {
            reply_msgs.push(ChatMsgLite {
                seq: row.get(0)?,
                id: row.get(1)?,
                text: row.get(2)?,
                reply_to: row.get(3)?,
                task_id: row.get(4)?,
                report_id: row.get(5)?,
                kind: row.get(6)?,
                created_at: row.get(7)?,
            });
        }
    }

    let mut helpers_chrono = group.helpers.clone();
    helpers_chrono.reverse();
    let helper_result_by_rid: HashMap<&str, &ChatMsgLite> = helper_result_msgs
        .iter()
        .filter_map(|m| m.report_id.as_deref().map(|rid| (rid, m)))
        .collect();
    let req_id_set: HashSet<&str> = group.requests.iter().map(|r| r.id.as_str()).collect();
    let worker_aids: Vec<String> = assignments_by_id.keys().cloned().collect();
    let worker_sids: Vec<String> = assignments_by_id
        .values()
        .filter_map(|a| a.session_id.clone())
        .collect();
    let mut direct_rows = load_thread_direct_messages(
        c,
        caps,
        &worker_aids,
        &worker_sids,
        &group.direct_helper_sids,
        &req_id_set,
    )?;
    // Older resolve_send receipts stored the binding only in the effect. Recover
    // it for both Execute and report ownership without mutating read-only ledgers.
    for dm in &mut direct_rows {
        if dm
            .reply_turn_id
            .as_deref()
            .is_some_and(|t| t.trim().is_empty())
        {
            dm.reply_turn_id = None;
        }
    }
    if direct_rows
        .iter()
        .any(|dm| dm.target_kind == "worker" && dm.reply_turn_id.is_none())
        && has_table(c, "effects")?
    {
        let mut receipt = c.prepare(
            "SELECT coalesce(nullif(json_extract(result,'$.turn_id'),''),json_extract(result,'$.bound_turn_id'))
             FROM effects WHERE kind='send' AND state='sent'
               AND json_extract(payload,'$.host_request_id')=?1
               AND coalesce(json_extract(payload,'$.source.direct_message_id'),json_extract(payload,'$.direct_message_id'))=?2
               AND json_extract(payload,'$.session_id')=?3 LIMIT 1",
        )?;
        for dm in &mut direct_rows {
            if dm.target_kind == "worker"
                && dm.reply_turn_id.is_none()
                && dm.host_request_id.is_some()
            {
                dm.reply_turn_id = receipt
                    .query_row(params![dm.host_request_id, dm.id, dm.session_id], |row| {
                        row.get::<_, Option<String>>(0)
                    })
                    .optional()?
                    .flatten()
                    .filter(|t| !t.trim().is_empty());
            }
        }
    }
    let direct_reply_turn_ids: HashSet<(&str, &str)> = direct_rows
        .iter()
        .filter(|dm| dm.target_kind == "worker")
        .filter_map(|dm| dm.session_id.as_deref().zip(dm.reply_turn_id.as_deref()))
        .collect();
    let is_direct_report = |rep: &ReportRow| -> bool {
        rep.source_message_id
            .as_deref()
            .is_some_and(|src| src.starts_with("direct:"))
            || (rep.source_message_id.is_none()
                && !rep.turn_id.trim().is_empty()
                && direct_reply_turn_ids.contains(&(rep.session_id.as_str(), rep.turn_id.as_str())))
    };

    let formal_report =
        |r: &ReportRow| !is_direct_report(r) && !unverified_report_ids.contains(&r.id);
    struct RunDraft<'a> {
        req: &'a UserRequestRow,
        run_aids: Vec<String>,
        run_helpers: Vec<HelperFlowRow>,
        run_reports: Vec<(String, i64, ReportRow)>,
        run_alerts: Vec<usize>,
        run_peer_msgs: Vec<(usize, bool)>,
        run_helper_results: Vec<usize>,
        first_alert_seq: Option<i64>,
        alert_status: HashMap<String, &'static str>,
        alert_turn: HashMap<String, String>,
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

        let mut run_reports: Vec<(String, i64, ReportRow)> = Vec::new();
        for (tid, rep_rowid, rep) in &thread_reports {
            if used_report_ids.contains(&rep.id) || !formal_report(rep) {
                continue;
            }
            let matches_req = rep.source_message_id.as_deref() == Some(req.id.as_str());
            let matches_unattributed =
                rep.source_message_id.is_none() && aid_set.contains(&rep.assignment_id);
            if matches_req || matches_unattributed {
                used_report_ids.insert(rep.id.clone());
                aid_set.insert(rep.assignment_id.clone());
                report_owner_run.insert(rep.id.clone(), idx);
                run_reports.push((tid.clone(), *rep_rowid, rep.clone()));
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
                    .filter(|r| !r.starts_with("direct-"))
                    .map(|r| format!("helper-{r}"))
            })
            .collect();
        let req_dispatch_rids: HashSet<String> = dispatches_by_req
            .get(&req.id)
            .into_iter()
            .flatten()
            .filter_map(|d| {
                d.result_message_id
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
            let matches_dispatch_rid = msg
                .report_id
                .as_deref()
                .is_some_and(|rid| req_dispatch_rids.contains(rid));
            let matches_legacy_rid = msg.reply_to.is_none()
                && msg
                    .report_id
                    .as_deref()
                    .is_some_and(|rid| run_helper_rids.contains(rid));
            if matches_parent || matches_dispatch_rid || matches_legacy_rid {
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
            run_alerts: Vec::new(),
            run_peer_msgs: Vec::new(),
            run_helper_results,
            first_alert_seq: None,
            alert_status: HashMap::new(),
            alert_turn: HashMap::new(),
            run_replies: Vec::new(),
        });
    }
    let mut max_current_rowid_any: HashMap<&str, i64> = HashMap::new();
    let mut max_current_rowid_by_rev: HashMap<&str, HashMap<i64, i64>> = HashMap::new();
    for (_, rowid, r) in &thread_reports {
        if !formal_report(r) || !r.current {
            continue;
        }
        max_current_rowid_any
            .entry(r.assignment_id.as_str())
            .and_modify(|m| *m = (*m).max(*rowid))
            .or_insert(*rowid);
        if let Some(rev) = r.revision {
            max_current_rowid_by_rev
                .entry(r.assignment_id.as_str())
                .or_default()
                .entry(rev)
                .and_modify(|m| *m = (*m).max(*rowid))
                .or_insert(*rowid);
        }
    }
    for (_, rowid, r) in &thread_reports {
        if r.kind != "paused" {
            continue;
        }
        let waiting_peer = r.waiting_for.as_deref() == Some("dependency");
        let resolved_by_state = assignments_by_id.get(&r.assignment_id).is_some_and(|a| {
            if waiting_peer {
                matches!(a.task_status.as_str(), "done" | "cancelled" | "review")
                    || matches!(a.status.as_str(), "ended" | "cancelled" | "failed" | "done")
            } else {
                matches!(a.task_status.as_str(), "done" | "cancelled")
                    || matches!(a.status.as_str(), "ended" | "cancelled")
            }
        });
        let resolved_by_later_report = match r.revision {
            Some(cur_rev) => max_current_rowid_by_rev
                .get(r.assignment_id.as_str())
                .is_some_and(|by_rev| {
                    by_rev
                        .iter()
                        .any(|(&lrev, &max_rid)| lrev >= cur_rev && max_rid > *rowid)
                }),
            None => max_current_rowid_any
                .get(r.assignment_id.as_str())
                .is_some_and(|&max_rid| max_rid > *rowid),
        };
        let r_send_id = report_send_id_by_rid.get(&r.id).map(String::as_str);
        let r_send_rowid = r_send_id.and_then(|sid| send_rowid_by_id.get(sid).copied());
        let resolved_by_send = valid_sends.get(&r.assignment_id).is_some_and(|list| {
            list.iter().any(|vs| {
                if vs.after_report_rowid > 0 {
                    vs.after_report_rowid >= *rowid
                } else if r_send_id == Some(vs.send_id.as_str()) {
                    false
                } else if let Some(rs_rowid) = r_send_rowid {
                    vs.eff_rowid > rs_rowid
                } else {
                    vs.created_at > r.created_at
                }
            })
        });
        if resolved_by_state || resolved_by_later_report || resolved_by_send {
            resolved_pauses.insert((r.assignment_id.clone(), r.id.clone()));
        }
    }
    for (pidx, pm) in thread_peer_msgs.iter().enumerate() {
        let owner = pm
            .run_request_id
            .as_deref()
            .and_then(|mid| req_id_to_run_idx.get(mid).copied());
        if let Some(run_idx) = owner {
            drafts[run_idx].run_peer_msgs.push((pidx, false));
        }
        // The sender can still be executing an older run. Resolve the receiver
        // independently, using effect order to break same-millisecond ties.
        let sends = receiver_sends.get(&pm.to_assignment_id);
        let receiver = if let Some(sends) = sends {
            sends
                .iter()
                .rev()
                .find(|send| {
                    send.created_at <= pm.created_at
                        && pm.effect_order.is_none_or(|end| send.order < end)
                        && pm
                            .session
                            .as_ref()
                            .zip(send.session.as_ref())
                            .is_none_or(|(a, b)| a == b)
                        && pm.revision.zip(send.revision).is_none_or(|(a, b)| a == b)
                })
                .and_then(|send| req_id_to_run_idx.get(send.mid.as_str()).copied())
        } else {
            drafts.iter().rposition(|d| {
                d.req.created_at <= pm.created_at && d.run_aids.contains(&pm.to_assignment_id)
            })
        };
        if let Some(idx) = receiver
            && drafts[idx].run_aids.contains(&pm.to_assignment_id)
        {
            drafts[idx].run_peer_msgs.push((pidx, true));
        }
    }

    // An alert is a result boundary, not a Worker report. Preserve historical reply
    // ownership even after a continuation or a newer report clears its live status.
    for (aidx, alert) in worker_alerts.iter().enumerate() {
        let body = serde_json::from_str::<Value>(&alert.text).unwrap_or_default();
        let aid = body["assignment_id"].as_str();
        let owner = match alert.reply_to.as_deref() {
            Some(mid) => req_id_to_run_idx.get(mid).copied(),
            None => drafts.iter().rposition(|draft| {
                draft.req.seq < alert.seq
                    && draft.run_aids.iter().any(|id| Some(id.as_str()) == aid)
            }),
        };
        let Some(idx) = owner else { continue };
        let draft = &mut drafts[idx];
        draft.first_alert_seq.get_or_insert(alert.seq);
        draft.run_alerts.push(aidx);
        req_id_to_run_idx.insert(alert.id.as_str(), idx);
        if let Some(rid) = &alert.report_id {
            report_owner_run.insert(rid.clone(), idx);
        }
        let Some(aid) = aid else { continue };
        // Reconciliation inserts old events late. Preserve their Deliver links above,
        // but never let one replace a newer dispatch's Turn identity or status.
        if let Some(latest) = latest_task_send.get(&(aid.to_owned(), draft.req.id.clone())) {
            let effect = body["send_id"]
                .as_str()
                .or_else(|| body["effect_id"].as_str());
            if effect.map_or(latest.created_at > alert.created_at, |id| {
                id != latest.send_id.as_str()
            }) {
                continue;
            }
        }
        let last_report = draft
            .run_reports
            .iter()
            .rev()
            .find(|(_, _, r)| r.assignment_id == aid);
        if last_report.is_some_and(|(_, _, r)| {
            // A report written since the snapshot wins, including a report on
            // the same Turn in the same millisecond. Older events only had a
            // per-Run snapshot, or just a creation timestamp.
            let snapshot = if body["turn_id"] == r.turn_id {
                body.get("turn_report_id")
                    .or_else(|| body.get("last_report_id"))
            } else {
                body.get("last_report_id")
            };
            snapshot.map_or(r.created_at > alert.created_at, |id| {
                id.as_str() != Some(r.id.as_str())
            })
        }) {
            continue;
        }
        let status = match body["outcome"].as_str() {
            Some("failed" | "cancelled") => "failed",
            Some("completed") => "ended",
            _ => continue,
        };
        if let Some(turn) = body["turn_id"].as_str().filter(|t| !t.trim().is_empty()) {
            draft.alert_turn.insert(aid.to_owned(), turn.to_owned());
        }
        draft.alert_status.insert(aid.to_owned(), status);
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

    let mut latest_run_for_worker_sid: HashMap<String, usize> = HashMap::new();
    let mut latest_run_for_helper_sid: HashMap<String, usize> = HashMap::new();
    for (idx, draft) in drafts.iter().enumerate() {
        for aid in &draft.run_aids {
            let latest = latest_task_send.get(&(aid.clone(), draft.req.id.clone()));
            let historical = latest.and_then(|e| {
                send_exec_by_send_id
                    .get(&e.send_id)
                    .map(|sx| sx.session_id.as_str())
                    .or(e.session_id.as_deref())
            });
            if let Some(sid) = historical
                .or_else(|| {
                    draft
                        .run_reports
                        .iter()
                        .rev()
                        .find(|(_, _, r)| r.assignment_id == *aid)
                        .map(|(_, _, r)| r.session_id.as_str())
                })
                .or_else(|| {
                    assignments_by_id
                        .get(aid)
                        .and_then(|a| a.session_id.as_deref())
                })
            {
                latest_run_for_worker_sid.insert(sid.to_owned(), idx);
            }
        }
        for h in &draft.run_helpers {
            latest_run_for_helper_sid.insert(h.session_id.clone(), idx);
        }
    }

    let mut runs = Vec::with_capacity(drafts.len());
    let total_user_runs = drafts.len();
    for (idx, draft) in drafts.into_iter().enumerate() {
        let run_seq = idx + 1;
        let req = draft.req;
        let mut steps: Vec<WorkflowStepRow> = Vec::new();

        // 1. Trigger (always present)
        let (req_scope, clean_req) = clean_request_first_line(&req.text, 120);
        steps.push(WorkflowStepRow {
            direction: None,
            from_label: None,
            resolved: false,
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
            run_turn_id: None,
            is_ack: false,
            linked_report_id: None,
            parent_executor_id: None,
            executor_short_id: None,
            executor_name: None,
            task_title: None,
            to_label: None,
            semantic_kind: None,
            executor_role: None,
            executor_label: None,
            peer_task_title: None,
        });

        // M5: Conservative Route Ack classification on async dispatch Runs:
        // - Only the first explicit Ack belongs to Route; later Acks retain their own IDs.
        // - For legacy replies (`kind != "ack"` and `report_id.is_none()`), compare strictly
        //   against `chat_messages.seq` of the earliest result event (enqueue_report / helper_result)
        //   in this Run rather than cross-table `reports.created_at`: at most the FIRST reply with
        //   `reply.seq < first_result_event_seq` (or when no result event exists yet) merges into
        //   Route Ack; any 2nd+ or post-result reply remains a full StepStage::Deliver.
        let has_async_dispatch = !draft.run_aids.is_empty() || !draft.run_helpers.is_empty();
        let has_explicit_ack = has_async_dispatch
            && draft
                .run_replies
                .iter()
                .any(|&ridx| reply_msgs[ridx].kind.eq_ignore_ascii_case("ack"));
        let first_result_event_seq = draft
            .run_reports
            .iter()
            .filter_map(|(_, _, r)| report_event_seq_by_rid.get(&r.id).copied())
            .chain(
                draft
                    .run_helper_results
                    .iter()
                    .map(|&hidx| helper_result_msgs[hidx].seq),
            )
            .chain(draft.first_alert_seq)
            .min();
        let mut ack_replies: Vec<&ChatMsgLite> = Vec::new();
        let mut final_replies: Vec<&ChatMsgLite> = Vec::new();
        let mut legacy_ack_taken = false;
        for &ridx in &draft.run_replies {
            let reply = &reply_msgs[ridx];
            let rk = reply.kind.trim().to_ascii_lowercase();
            if has_async_dispatch && rk == "ack" {
                ack_replies.push(reply);
            } else if matches!(rk.as_str(), "answer" | "question" | "progress") {
                final_replies.push(reply);
            } else if has_async_dispatch
                && !has_explicit_ack
                && reply.report_id.is_none()
                && !legacy_ack_taken
                && first_result_event_seq.is_none_or(|ev_seq| reply.seq < ev_seq)
            {
                legacy_ack_taken = true;
                ack_replies.push(reply);
            } else {
                final_replies.push(reply);
            }
        }

        // 2. Route (always present for active states, or when claim_turn exists / handled)
        let claim_turn = claim_turns.get(&req.id).cloned().flatten();
        if claim_turn.is_some()
            || !ack_replies.is_empty()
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
            let base_route_summary = if !draft.run_aids.is_empty() {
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
            let (route_is_ack, route_summary, route_detail, route_secondary, route_ts) =
                if let Some(first) = ack_replies.first() {
                    let ack_preview = first_line_summary(&first.text, 64);
                    let summary = if ack_replies.len() > 1 {
                        text_preview(&first.text)
                    } else if ack_preview.is_empty() {
                        base_route_summary
                    } else {
                        format!("{base_route_summary} · Ack: {ack_preview}")
                    };
                    (
                        true,
                        summary,
                        Some(first.text.clone()),
                        Some(first.id.clone()),
                        Some(first.created_at),
                    )
                } else {
                    (
                        false,
                        base_route_summary,
                        claim_turn.as_ref().map(|t| format!("Router turn: {t}")),
                        None,
                        Some(req.created_at),
                    )
                };
            steps.push(WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
                id: format!("run-{run_seq}-route-{}", req.id),
                stage: StepStage::Route,
                status: route_status.into(),
                title: "Router".into(),
                summary: route_summary,
                target_kind: "router".into(),
                target_ref: claim_turn.clone(),
                secondary_ref: route_secondary,
                timestamp_ms: route_ts,
                duration_ms: None,
                badge: (req.state == "claimed").then(|| "live".into()),
                detail_text: route_detail,
                run_turn_id: None,
                is_ack: route_is_ack,
                linked_report_id: None,
                parent_executor_id: None,
                executor_short_id: None,
                executor_name: Some("Router".into()),
                task_title: None,
                to_label: None,
                semantic_kind: route_is_ack.then(|| "ack".into()),
                executor_role: None,
                executor_label: None,
                peer_task_title: None,
            });
        }

        // 3. Execute (Worker assignments and/or Helpers)
        for aid in &draft.run_aids {
            let Some(a) = assignments_by_id.get(aid) else {
                continue;
            };
            let short_id: String = a.id.chars().take(6).collect();
            let exec_name = resolve_agent_name(&agent_profiles, &a.worker_profile);
            let latest_send = latest_task_send.get(&(aid.clone(), req.id.clone()));
            let latest_send_exec = latest_send.and_then(|s| send_exec_by_send_id.get(&s.send_id));
            let sends_in_run = task_sends_by_aid_run.get(&(aid.clone(), req.id.clone()));
            let send_count_in_run = sends_in_run.map_or(0, Vec::len);
            let earlier_send_turns: HashSet<&str> = sends_in_run
                .map(|list| {
                    list.iter()
                        .take(list.len().saturating_sub(1))
                        .filter_map(|sid| {
                            send_exec_by_send_id
                                .get(sid)
                                .and_then(|sx| sx.turn_id.as_deref())
                        })
                        .collect()
                })
                .unwrap_or_default();
            let reports_after_latest_send: Vec<&(String, i64, ReportRow)> = draft
                .run_reports
                .iter()
                .filter(|(_, rep_rowid, r)| {
                    if r.assignment_id != a.id || unverified_report_ids.contains(&r.id) {
                        return false;
                    }
                    let Some(ls) = latest_send else {
                        return true;
                    };
                    if let Some(rsid) = report_send_id_by_rid.get(&r.id) {
                        return rsid == &ls.send_id;
                    }
                    if ls.after_report_rowid > 0 && *rep_rowid <= ls.after_report_rowid {
                        return false;
                    }
                    if ls.state == "pending" && send_count_in_run > 1 {
                        return false;
                    }
                    if let Some(lt) = latest_send_exec.and_then(|sx| sx.turn_id.as_deref()) {
                        return r.turn_id == lt;
                    }
                    if send_count_in_run > 1 {
                        if earlier_send_turns.contains(r.turn_id.as_str()) {
                            return false;
                        }
                        if ls.after_report_rowid == 0 && r.created_at < ls.created_at {
                            return false;
                        }
                    }
                    true
                })
                .collect();
            let last_report_after_send = reports_after_latest_send
                .iter()
                .copied()
                .max_by_key(|(_, rep_rowid, _)| *rep_rowid);
            let last_report_kind_after_send =
                last_report_after_send.map(|(_, _, r)| r.kind.as_str());
            let last_report_waiting_peer = last_report_after_send.is_some_and(|(_, _, r)| {
                r.kind == "paused" && r.waiting_for.as_deref() == Some("dependency")
            });
            let has_own_turn_binding = latest_send_exec
                .and_then(|sx| sx.turn_id.as_deref())
                .is_some_and(|t| !t.trim().is_empty());
            let has_own_report = last_report_after_send.is_some();
            let has_own_alert =
                draft.alert_turn.contains_key(aid) || draft.alert_status.contains_key(aid);
            let has_own_turn_evidence = has_own_turn_binding || has_own_report || has_own_alert;
            let has_bound_exec = |send_id: &str| {
                send_exec_by_send_id
                    .get(send_id)
                    .is_some_and(|sx| sx.turn_id.as_deref().is_some_and(|t| !t.trim().is_empty()))
            };
            // A rotated assignment spans multiple distinct Host queues. Historical
            // turns always belong to the session where their send actually ran.
            let exec_session_id = latest_send_exec
                .map(|sx| sx.session_id.as_str())
                .or_else(|| latest_send.and_then(|se| se.session_id.as_deref()))
                .or_else(|| last_report_after_send.map(|(_, _, r)| r.session_id.as_str()))
                .or(a.session_id.as_deref());
            let session_sends = exec_session_id.and_then(|sid| all_sends_by_sid.get(sid));
            let has_earlier_tracked_send_on_session = latest_send.is_some_and(|ls| {
                session_sends.is_some_and(|list| {
                    list.iter()
                        .any(|(id, n)| *n < ls.rowid && has_bound_exec(id))
                })
            });
            let has_later_bound_send_on_session = latest_send.is_some_and(|ls| {
                session_sends.is_some_and(|list| {
                    list.iter()
                        .any(|(id, n)| *n > ls.rowid && has_bound_exec(id))
                })
            });
            let own_exec_actively_running =
                has_own_turn_binding && latest_send_exec.is_some_and(|sx| sx.outcome.is_none());
            let superseded_by_later_run = (!own_exec_actively_running
                || has_later_bound_send_on_session)
                && exec_session_id
                    .and_then(|sid| latest_run_for_worker_sid.get(sid))
                    .is_some_and(|&last| last > idx);
            // Explicit task/assignment cancellation ends execution as cancelled.
            // A cancelled Host Turn alone leaves work outstanding: retain failed
            // and worker_alert semantics unless it already delivered a result.
            let (worker_step_status, worker_badge): (&str, String) = if a.status == "cancelled"
                || a.task_status == "cancelled"
            {
                ("cancelled", "cancelled".into())
            } else if let Some(&alert_st) = draft.alert_status.get(aid) {
                match alert_st {
                    "failed" => ("failed", "failed".into()),
                    _ => ("ended", "ended_no_delivery".into()),
                }
            } else if latest_send.is_some_and(|s| s.is_rejected) {
                ("blocked", "send_rejected".into())
            } else if latest_send.is_some_and(|s| s.state == "unknown") {
                ("unknown", "unknown".into())
            } else if let Some(outcome) = latest_send_exec.and_then(|sx| sx.outcome.as_deref()) {
                match outcome {
                    "failed" | "cancelled" => {
                        let turn_ready = last_report_after_send.is_some_and(|(_, _, r)| {
                            r.kind == "ready"
                                && latest_send_exec
                                    .and_then(|sx| sx.turn_id.as_deref())
                                    .is_none_or(|t| t == r.turn_id)
                        });
                        if turn_ready {
                            ("done", "ready".into())
                        } else {
                            ("failed", "failed".into())
                        }
                    }
                    "completed" => match last_report_kind_after_send {
                        Some("ready") => ("done", "ready".into()),
                        Some("paused") if last_report_waiting_peer => {
                            ("waiting", "waiting_peer".into())
                        }
                        Some("paused") => ("paused", "paused".into()),
                        Some("failed") => ("failed", "failed".into()),
                        _ => ("ended", "ended_no_delivery".into()),
                    },
                    _ => ("running", a.status.clone()),
                }
            } else if let Some(kind) = last_report_kind_after_send
                && matches!(kind, "paused" | "failed" | "ready")
            {
                match kind {
                    "paused" if last_report_waiting_peer => ("waiting", "waiting_peer".into()),
                    "paused" => ("paused", "paused".into()),
                    "failed" => ("failed", "failed".into()),
                    "ready" => (
                        "done",
                        if active(&a.status) {
                            "ready".into()
                        } else {
                            a.status.clone()
                        },
                    ),
                    _ => ("running", a.status.clone()),
                }
            } else if superseded_by_later_run {
                ("ended", "ended_no_delivery".into())
            } else if !has_own_turn_evidence
                && active(&a.status)
                && latest_send.is_some_and(|s| s.state == "pending")
            {
                ("queued", "queued_effect".into())
            } else if !has_own_turn_evidence
                && active(&a.status)
                && latest_send.is_some_and(|s| s.state == "dispatching")
            {
                ("queued", "dispatching".into())
            } else if !has_own_turn_evidence
                && active(&a.status)
                && latest_send.is_some_and(|s| s.state == "sent")
                && has_earlier_tracked_send_on_session
            {
                ("queued", "waiting_turn".into())
            } else {
                match a.status.as_str() {
                    "send_rejected" | "waiting" => ("blocked", "send_rejected".into()),
                    "ended" => ("done", a.status.clone()),
                    "failed" => ("failed", "failed".into()),
                    "unknown" => ("unknown", "unknown".into()),
                    "pending" => ("queued", "queued".into()),
                    _ if a.task_status == "done" => ("done", "done".into()),
                    _ => ("running", a.status.clone()),
                }
            };
            let (worker_step_status, worker_badge) = if (worker_step_status == "paused"
                || worker_badge == "waiting_peer")
                && last_report_after_send.is_some_and(|(_, _, r)| {
                    resolved_pauses.contains(&(r.assignment_id.clone(), r.id.clone()))
                }) {
                ("done", "resolved".into())
            } else {
                (worker_step_status, worker_badge)
            };
            let duration_ms = latest_send_exec
                .and_then(|sx| sx.settled_at)
                .filter(|&st| st >= a.created_at)
                .map(|st| (st - a.created_at) as u64)
                .or_else(|| {
                    (!superseded_by_later_run && !active(&a.status) && a.updated_at >= a.created_at)
                        .then_some((a.updated_at - a.created_at) as u64)
                });
            let is_unbound_queued = worker_step_status == "queued"
                || (latest_send
                    .is_some_and(|s| matches!(s.state.as_str(), "pending" | "dispatching"))
                    && latest_send_exec
                        .and_then(|sx| sx.turn_id.as_deref())
                        .filter(|t| !t.trim().is_empty())
                        .is_none()
                    && last_report_after_send.is_none());
            let worker_run_turn_id = if is_unbound_queued {
                None
            } else {
                draft
                    .alert_turn
                    .get(aid)
                    .cloned()
                    .or_else(|| {
                        latest_send_exec
                            .and_then(|sx| sx.turn_id.as_deref())
                            .filter(|t| !t.trim().is_empty())
                            .map(str::to_owned)
                    })
                    .or_else(|| {
                        last_report_after_send
                            .filter(|(_, _, r)| !r.turn_id.trim().is_empty())
                            .map(|(_, _, r)| r.turn_id.clone())
                    })
                    .or_else(|| {
                        latest_send
                            .is_none()
                            .then(|| {
                                draft
                                    .run_reports
                                    .iter()
                                    .rev()
                                    .find(|(_, _, r)| {
                                        r.assignment_id == a.id && !r.turn_id.trim().is_empty()
                                    })
                                    .map(|(_, _, r)| r.turn_id.clone())
                            })
                            .flatten()
                    })
            };
            steps.push(WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
                id: format!("run-{run_seq}-worker-{}", a.id),
                stage: StepStage::Execute,
                status: worker_step_status.into(),
                title: format!("Worker #{short_id}"),
                summary: format!("{exec_name} · {}", a.task_title),
                target_kind: "worker".into(),
                target_ref: exec_session_id.map(str::to_owned),
                secondary_ref: Some(a.id.clone()),
                timestamp_ms: Some(a.created_at),
                duration_ms,
                badge: Some(worker_badge),
                detail_text: (!a.prompt.trim().is_empty()).then(|| a.prompt.clone()),
                run_turn_id: worker_run_turn_id,
                is_ack: false,
                linked_report_id: None,
                parent_executor_id: Some(a.id.clone()),
                executor_short_id: Some(short_id),
                executor_name: Some(exec_name),
                task_title: Some(a.task_title.clone()),
                to_label: None,
                semantic_kind: Some("worker".into()),
                executor_role: a.role.clone(),
                executor_label: a.label.clone(),
                peer_task_title: None,
            });
        }
        for h in &draft.run_helpers {
            let dispatch_for_h = dispatches_by_req
                .get(&req.id)
                .and_then(|list| list.iter().rev().find(|d| d.session_id == h.session_id));
            let own_result_msg: Option<&ChatMsgLite> = dispatch_for_h
                .and_then(|d| d.result_message_id.as_deref())
                .and_then(|rmid| {
                    helper_result_by_rid
                        .get(format!("helper-{rmid}").as_str())
                        .copied()
                })
                .or_else(|| {
                    if dispatch_for_h.is_some() {
                        None
                    } else {
                        h.result_message_id
                            .as_deref()
                            .and_then(|rmid| {
                                let want = format!("helper-{rmid}");
                                draft
                                    .run_helper_results
                                    .iter()
                                    .map(|&i| &helper_result_msgs[i])
                                    .find(|m| m.report_id.as_deref() == Some(want.as_str()))
                            })
                            .or_else(|| {
                                (draft.run_helpers.len() == 1)
                                    .then(|| {
                                        draft
                                            .run_helper_results
                                            .last()
                                            .map(|&i| &helper_result_msgs[i])
                                    })
                                    .flatten()
                            })
                    }
                });
            let helper_superseded = latest_run_for_helper_sid
                .get(&h.session_id)
                .is_some_and(|&last| last > idx);
            let (helper_status, helper_badge): (&str, String) = if let Some(disp) = dispatch_for_h {
                match disp.state.as_str() {
                    "returned" => ("done", "returned".into()),
                    "dismissed" => ("done", "dismissed".into()),
                    "unknown" => ("unknown", "unknown".into()),
                    _ => ("running", disp.state.clone()),
                }
            } else if own_result_msg.is_some() || helper_superseded {
                ("done", "returned".into())
            } else {
                let st = match h.state.as_str() {
                    "dispatched" => "running",
                    "unknown" => "unknown",
                    _ => "done",
                };
                (st, h.state.clone())
            };
            let own_preview = own_result_msg.and_then(|m| clean_helper_preview(&m.text, 160));
            let non_direct_helper_preview = h
                .result_message_id
                .as_deref()
                .is_some_and(|r| !r.starts_with("direct-"))
                .then(|| h.result_preview.clone())
                .flatten();
            let summary = own_preview
                .clone()
                .or_else(|| {
                    dispatch_for_h
                        .is_none()
                        .then(|| non_direct_helper_preview.clone())
                        .flatten()
                })
                .or_else(|| {
                    dispatch_for_h
                        .is_some_and(|d| d.parent_task_message_id.is_some())
                        .then(|| "Follow-up sent to active helper".to_owned())
                })
                .or_else(|| h.source_preview.clone())
                .unwrap_or_else(|| format!("Helper session {}", truncate_chars(&h.session_id, 12)));
            let step_ts = dispatch_for_h.map_or(h.created_at, |d| d.created_at);
            let detail_text = own_preview.or_else(|| {
                dispatch_for_h
                    .is_none()
                    .then_some(non_direct_helper_preview)
                    .flatten()
            });
            let helper_short_id = (!h.session_id.is_empty())
                .then(|| h.session_id.chars().take(6).collect::<String>());
            let helper_name = if !h.member.trim().is_empty() {
                h.member.clone()
            } else {
                resolve_agent_name(&agent_profiles, &h.agent_id)
            };
            steps.push(WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
                id: format!("run-{run_seq}-helper-{}", h.session_id),
                stage: StepStage::Execute,
                status: helper_status.into(),
                title: format!("Helper·mem ({})", h.member),
                summary,
                target_kind: "helper".into(),
                target_ref: Some(h.session_id.clone()),
                secondary_ref: Some(h.member.clone()),
                timestamp_ms: Some(step_ts),
                duration_ms: None,
                badge: Some(helper_badge),
                detail_text,
                run_turn_id: None,
                is_ack: false,
                linked_report_id: None,
                parent_executor_id: Some(h.session_id.clone()),
                executor_short_id: helper_short_id,
                executor_name: Some(helper_name),
                task_title: None,
                to_label: None,
                semantic_kind: Some("helper".into()),
                executor_role: None,
                executor_label: None,
                peer_task_title: None,
            });
        }

        // 3.5. Peer (same-project Worker-to-Worker coordination)
        for &(pidx, inbound) in &draft.run_peer_msgs {
            let pm = &thread_peer_msgs[pidx];
            let from_a = assignments_by_id.get(&pm.from_assignment_id);
            let to_a = assignments_by_id.get(&pm.to_assignment_id);
            let parent = if inbound {
                &pm.to_assignment_id
            } else {
                &pm.from_assignment_id
            };
            let executor = if inbound { to_a } else { from_a };
            let from_label = format_peer_identity(from_a, &pm.from_assignment_id);
            let to_label = format_peer_identity(to_a, &pm.to_assignment_id);
            let peer_task_title = if inbound {
                from_a.map(|a| a.task_title.clone())
            } else {
                to_a.map(|a| a.task_title.clone())
            };
            let peer_status = match pm.state.as_str() {
                "delivered" => "done",
                "queued" => "queued",
                "failed" => "failed",
                "unknown" => "unknown",
                _ => "done",
            };
            let peer_dur = pm
                .delivered_at
                .filter(|&d| d >= pm.created_at)
                .map(|d| (d - pm.created_at) as u64);
            steps.push(WorkflowStepRow {
                direction: Some(if inbound { "in" } else { "out" }.into()),
                from_label: Some(from_label),
                resolved: false,
                id: format!("{}:{}", if inbound { "peer-in" } else { "peer" }, pm.id),
                stage: StepStage::Peer,
                status: peer_status.into(),
                title: format!("Peer {} → {}", pm.kind, to_label),
                summary: first_line_summary(&pm.text, 120),
                target_kind: "peer".into(),
                target_ref: Some(pm.id.clone()),
                secondary_ref: Some(pm.to_assignment_id.clone()),
                timestamp_ms: Some(pm.created_at),
                duration_ms: peer_dur,
                badge: Some(pm.kind.clone()),
                detail_text: Some(pm.text.clone()),
                run_turn_id: None,
                is_ack: false,
                linked_report_id: None,
                parent_executor_id: Some(parent.clone()),
                executor_short_id: Some(parent.chars().take(6).collect()),
                executor_name: executor
                    .map(|a| resolve_agent_name(&agent_profiles, &a.worker_profile)),
                task_title: executor.map(|a| a.task_title.clone()),
                to_label: Some(to_label),
                semantic_kind: Some(pm.kind.clone()),
                executor_role: executor.and_then(|a| a.role.clone()),
                executor_label: executor.and_then(|a| a.label.clone()),
                peer_task_title,
            });
        }

        for e in coordination.remove(&req.id).unwrap_or_default() {
            let aid = s(&e, "aid");
            let Some(a) = assignments_by_id.get(aid) else {
                continue;
            };
            let kind = s(&e, "kind");
            let prompt = s(&e, "prompt");
            steps.push(WorkflowStepRow {
                id: format!("{kind}:{}", s(&e, "id")),
                stage: StepStage::Peer,
                status: s(&e, "status").into(),
                title: format!("Router · {kind}"),
                summary: first_line_summary(prompt, 120),
                target_kind: kind.into(),
                target_ref: Some(s(&e, "id").into()),
                secondary_ref: Some(aid.into()),
                timestamp_ms: e["created_at"].as_i64(),
                duration_ms: None,
                badge: Some(kind.into()),
                detail_text: Some(prompt.into()),
                run_turn_id: None,
                is_ack: false,
                linked_report_id: e["report_id"].as_str().map(str::to_owned),
                parent_executor_id: Some(aid.into()),
                executor_short_id: Some(aid.chars().take(6).collect()),
                executor_name: Some(resolve_agent_name(&agent_profiles, &a.worker_profile)),
                task_title: Some(a.task_title.clone()),
                to_label: Some(format_peer_identity(Some(a), aid)),
                semantic_kind: Some(kind.into()),
                direction: Some("in".into()),
                from_label: Some("Router".into()),
                resolved: false,
                executor_role: a.role.clone(),
                executor_label: a.label.clone(),
                peer_task_title: Some(a.task_title.clone()),
            });
        }
        // 4. Report (Worker Reports and/or Helper Results)
        for (pos, (tid, _, r)) in draft.run_reports.iter().enumerate() {
            let live_progress = r.kind == "progress"
                && !draft.alert_turn.contains_key(&r.assignment_id)
                && assignments_by_id.get(&r.assignment_id).is_some_and(|a| {
                    !matches!(a.task_status.as_str(), "done" | "cancelled" | "backlog")
                        && !matches!(a.status.as_str(), "ended" | "cancelled" | "failed" | "done")
                })
                && !draft.run_reports[pos + 1..]
                    .iter()
                    .any(|(_, _, later)| later.assignment_id == r.assignment_id)
                && steps.iter().any(|s| {
                    s.stage == StepStage::Execute
                        && s.target_kind == "worker"
                        && s.secondary_ref.as_deref() == Some(r.assignment_id.as_str())
                        && s.status == "running"
                });
            let is_waiting_peer =
                r.kind == "paused" && r.waiting_for.as_deref() == Some("dependency");
            let resolved = r.kind == "paused"
                && resolved_pauses.contains(&(r.assignment_id.clone(), r.id.clone()));
            let rep_status = match r.kind.as_str() {
                "paused" if resolved => "done",
                "paused" if is_waiting_peer => "waiting",
                "paused" => "paused",
                "failed" => "failed",
                "progress" if live_progress => "running",
                _ => "done",
            };
            let rep_a = assignments_by_id.get(&r.assignment_id);
            let rep_short_id: String = r.assignment_id.chars().take(6).collect();
            let rep_exec_name =
                rep_a.map(|a| resolve_agent_name(&agent_profiles, &a.worker_profile));
            let rep_task_title = rep_a
                .map(|a| a.task_title.clone())
                .or_else(|| tasks_by_id.get(tid.as_str()).map(|t| t.title.clone()));
            steps.push(WorkflowStepRow {
                direction: Some("out".into()),
                from_label: rep_task_title
                    .clone()
                    .or_else(|| Some(format!("#{rep_short_id}"))),
                resolved,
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
                badge: Some(if resolved {
                    "resolved".into()
                } else if r.current {
                    "✓ current".into()
                } else {
                    "stale".into()
                }),
                detail_text: Some(format_report_detail(r)),
                run_turn_id: None,
                is_ack: false,
                linked_report_id: None,
                parent_executor_id: Some(r.assignment_id.clone()),
                executor_short_id: Some(rep_short_id),
                executor_name: rep_exec_name,
                task_title: rep_task_title,
                to_label: if is_waiting_peer {
                    None
                } else {
                    Some("Router".into())
                },
                semantic_kind: Some(if is_waiting_peer {
                    "waiting_peer".into()
                } else {
                    r.kind.clone()
                }),
                executor_role: rep_a.and_then(|a| a.role.clone()),
                executor_label: rep_a.and_then(|a| a.label.clone()),
                peer_task_title: None,
            });
        }
        for &aidx in &draft.run_alerts {
            let alert = &worker_alerts[aidx];
            let body = serde_json::from_str::<Value>(&alert.text).unwrap_or_default();
            let aid = body["assignment_id"].as_str();
            let alert_a = aid.and_then(|id| assignments_by_id.get(id));
            let outcome = body["outcome"].as_str().unwrap_or("alert");
            let alert_summary = body["message"]
                .as_str()
                .or_else(|| body["reason"].as_str())
                .or_else(|| body["error"].as_str())
                .filter(|s| !s.trim().is_empty())
                .map(|s| first_line_summary(s, 120))
                .unwrap_or_else(|| match outcome {
                    "failed" => "Worker turn failed without terminal report".into(),
                    "cancelled" => "Worker turn cancelled without terminal report".into(),
                    "completed" => "Worker turn completed without submitting a report".into(),
                    other => format!("Worker alert ({other})"),
                });
            let alert_tid = alert
                .task_id
                .clone()
                .or_else(|| body["task_id"].as_str().map(str::to_owned));
            let alert_task_title = alert_a.map(|a| a.task_title.clone()).or_else(|| {
                alert_tid
                    .as_deref()
                    .and_then(|t| tasks_by_id.get(t).map(|r| r.title.clone()))
            });
            steps.push(WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
                id: format!("run-{run_seq}-alert-{}", alert.id),
                stage: StepStage::Report,
                status: "alert".into(),
                title: format!("Worker Alert · {outcome}"),
                summary: alert_summary,
                target_kind: "alert".into(),
                target_ref: alert.report_id.clone().or_else(|| Some(alert.id.clone())),
                secondary_ref: alert_tid,
                timestamp_ms: Some(alert.created_at),
                duration_ms: None,
                badge: Some(outcome.to_owned()),
                detail_text: Some(alert.text.clone()),
                run_turn_id: body["turn_id"]
                    .as_str()
                    .filter(|t| !t.trim().is_empty())
                    .map(str::to_owned),
                is_ack: false,
                linked_report_id: alert.report_id.clone(),
                parent_executor_id: aid.map(str::to_owned),
                executor_short_id: aid.map(|id| id.chars().take(6).collect()),
                executor_name: alert_a
                    .map(|a| resolve_agent_name(&agent_profiles, &a.worker_profile)),
                task_title: alert_task_title,
                to_label: Some("Router".into()),
                semantic_kind: Some("alert".into()),
                executor_role: alert_a.and_then(|a| a.role.clone()),
                executor_label: alert_a.and_then(|a| a.label.clone()),
                peer_task_title: None,
            });
        }
        for &hidx in &draft.run_helper_results {
            let msg = &helper_result_msgs[hidx];
            let clean_full = helper_result_body(&msg.text).to_owned();
            let summary = clean_helper_preview(&msg.text, 120)
                .unwrap_or_else(|| first_line_summary(&clean_full, 120));
            let matched_helper = msg
                .report_id
                .as_deref()
                .and_then(|rid| rid.strip_prefix("helper-"))
                .and_then(|rmid| {
                    dispatches_by_req
                        .get(&req.id)
                        .and_then(|list| {
                            list.iter()
                                .find(|d| d.result_message_id.as_deref() == Some(rmid))
                                .and_then(|d| {
                                    draft
                                        .run_helpers
                                        .iter()
                                        .find(|h| h.session_id == d.session_id)
                                })
                        })
                        .or_else(|| {
                            draft
                                .run_helpers
                                .iter()
                                .find(|h| h.result_message_id.as_deref() == Some(rmid))
                        })
                })
                .or_else(|| (draft.run_helpers.len() == 1).then(|| &draft.run_helpers[0]));
            steps.push(WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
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
                run_turn_id: None,
                is_ack: false,
                linked_report_id: None,
                parent_executor_id: matched_helper.map(|h| h.session_id.clone()),
                executor_short_id: matched_helper.and_then(|h| {
                    (!h.session_id.is_empty()).then(|| h.session_id.chars().take(6).collect())
                }),
                executor_name: matched_helper.map(|h| {
                    if !h.member.trim().is_empty() {
                        h.member.clone()
                    } else {
                        resolve_agent_name(&agent_profiles, &h.agent_id)
                    }
                }),
                task_title: None,
                to_label: Some("Router".into()),
                semantic_kind: Some("helper_result".into()),
                executor_role: None,
                executor_label: None,
                peer_task_title: None,
            });
        }

        // Preserve the public sequence and identity of every additional Ack.
        if ack_replies.len() > 1 {
            final_replies.extend_from_slice(&ack_replies[1..]);
            final_replies.sort_by_key(|r| r.seq);
        }
        for (idx, reply) in final_replies.into_iter().enumerate() {
            let sem_kind = match reply.kind.trim().to_ascii_lowercase().as_str() {
                "ack" => "ack",
                "question" => "question",
                "progress" => "legacy_progress",
                _ => "answer",
            };
            let is_ack = has_async_dispatch && sem_kind == "ack";
            let reply_task_title = reply
                .task_id
                .as_deref()
                .and_then(|tid| tasks_by_id.get(tid).map(|t| t.title.clone()));
            steps.push(WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
                id: if is_ack {
                    format!("ack:{}:{idx}", reply.id)
                } else {
                    format!("run-{run_seq}-deliver-{}", reply.id)
                },
                stage: StepStage::Deliver,
                status: "done".into(),
                title: "Reply".into(),
                summary: if is_ack {
                    text_preview(&reply.text)
                } else {
                    first_line_summary(&reply.text, 120)
                },
                target_kind: if is_ack { "chat_reply" } else { "deliver" }.into(),
                target_ref: Some(reply.id.clone()),
                secondary_ref: if is_ack {
                    Some(reply.id.clone())
                } else {
                    reply.task_id.clone().or_else(|| reply.report_id.clone())
                },
                timestamp_ms: Some(reply.created_at),
                duration_ms: None,
                badge: None,
                detail_text: Some(reply.text.clone()),
                run_turn_id: None,
                is_ack,
                linked_report_id: reply.report_id.clone(),
                parent_executor_id: None,
                executor_short_id: None,
                executor_name: Some("Router".into()),
                task_title: reply_task_title,
                to_label: Some("User".into()),
                semantic_kind: Some(sem_kind.into()),
                executor_role: None,
                executor_label: None,
                peer_task_title: None,
            });
        }

        let mut rollup = WorkflowRunRollup {
            // A rejected continuation is both blocked and still waiting on the pause.
            paused: steps
                .iter()
                .filter(|s| {
                    s.target_kind == "report"
                        && s.semantic_kind.as_deref() == Some("paused")
                        && !s.resolved
                })
                .filter_map(|s| s.parent_executor_id.as_deref())
                .collect::<HashSet<_>>()
                .len(),
            ..Default::default()
        };
        for s in &steps {
            if s.stage != StepStage::Execute {
                continue;
            }
            match s.status.as_str() {
                "running" => rollup.running += 1,
                "queued" => rollup.queued += 1,
                "paused" | "waiting" => {}
                "failed" => rollup.failed += 1,
                "cancelled" => rollup.cancelled += 1,
                "ended" => rollup.ended_no_delivery += 1,
                "unknown" => rollup.unknown += 1,
                "blocked" | "send_rejected" => rollup.blocked += 1,
                "done" => {
                    let is_ready_review = s.target_kind == "worker"
                        && s.badge.as_deref() == Some("ready")
                        && s.secondary_ref
                            .as_deref()
                            .and_then(|aid| assignments_by_id.get(aid))
                            .is_some_and(|a| a.task_status == "review");
                    if is_ready_review {
                        rollup.ready += 1;
                    } else {
                        rollup.done += 1;
                    }
                }
                _ => rollup.done += 1,
            }
        }
        let is_latest_user_run = idx + 1 == total_user_runs;
        if is_latest_user_run {
            let latest_deliver_kind = steps
                .iter()
                .rev()
                .filter(|s| {
                    s.stage == StepStage::Deliver
                        && !s.is_ack
                        && s.semantic_kind.as_deref() != Some("legacy_progress")
                })
                .find_map(|s| s.semantic_kind.as_deref());
            rollup.decision_needed = latest_deliver_kind == Some("question");
        }
        let has_waiting_peer_exec = steps
            .iter()
            .any(|s| s.stage == StepStage::Execute && s.status == "waiting");
        let run_status = if matches!(req.state.as_str(), "pending" | "claimed")
            || rollup.running > 0
        {
            "running"
        } else if rollup.queued > 0 {
            "queued"
        } else if rollup.failed > 0 {
            "failed"
        } else if rollup.blocked > 0 {
            "blocked"
        } else if rollup.paused > 0 {
            "paused"
        } else if req.state == "unknown" || rollup.unknown > 0 {
            "unknown"
        } else if rollup.cancelled > 0 && rollup.done + rollup.ready + rollup.ended_no_delivery == 0
        {
            "cancelled"
        } else if rollup.ended_no_delivery > 0 {
            "ended"
        } else if has_waiting_peer_exec {
            "waiting"
        } else {
            "done"
        };

        let finished_at = if matches!(run_status, "running" | "queued" | "waiting") {
            None
        } else {
            steps
                .iter()
                .filter_map(|s| s.timestamp_ms)
                .max()
                .filter(|&t| t >= req.created_at)
        };

        let parent = req
            .reply_to
            .as_deref()
            .map(|id| chat(c, id))
            .transpose()?
            .unwrap_or_default();
        let reply_to_label = match s(&parent, "direction") {
            "user" => parent["user_seq"].as_i64().map(|n| format!("#U{n}")),
            "reply" => {
                let mut kind = match s(&parent, "kind") {
                    "question" => "decision",
                    "answer" => "final",
                    k => k,
                }
                .to_owned();
                if let Some(first) = kind.get_mut(..1) {
                    first.make_ascii_uppercase();
                }
                Some(format!("Router · {kind}"))
            }
            _ => None,
        };
        runs.push(WorkflowRunRow {
            reply_to: req.reply_to.clone(),
            reply_to_preview: reply_to_label
                .as_ref()
                .and_then(|_| preview(&parent["text"])),
            reply_to_label,
            run_seq,
            request_id: req.id.clone(),
            user_seq: req.user_seq,
            trigger_kind: "user".into(),
            trigger_label: format!("User #U{}", req.user_seq),
            status: run_status.into(),
            started_at: req.created_at,
            finished_at,
            steps,
            rollup,
        });
    }
    if !direct_rows.is_empty() {
        let mut direct_runs: Vec<WorkflowRunRow> = Vec::new();
        for dm in direct_rows {
            let is_worker = dm.target_kind == "worker";
            let trigger_label = if is_worker {
                "Direct → Worker"
            } else {
                "Direct → Helper"
            };
            let direct_tag = format!("direct:{}", dm.id);
            let dm_reports: Vec<&(String, i64, ReportRow)> = if is_worker {
                thread_reports
                    .iter()
                    .filter(|(_, _, rep)| {
                        rep.source_message_id.as_deref() == Some(direct_tag.as_str())
                            || (rep.source_message_id.is_none()
                                && dm.session_id.as_deref() == Some(rep.session_id.as_str())
                                && dm.reply_turn_id.as_deref() == Some(rep.turn_id.as_str())
                                && !rep.turn_id.trim().is_empty())
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let exec_turn_id = dm.reply_turn_id.clone().or_else(|| {
                dm_reports
                    .iter()
                    .rev()
                    .find(|(_, _, r)| !r.turn_id.trim().is_empty())
                    .map(|(_, _, r)| r.turn_id.clone())
            });
            let exec_status = match dm.state.as_str() {
                "answered" => "done",
                "failed" | "turn_failed" => "failed",
                "unknown" => "unknown",
                "pending" | "dispatching" | "queued" | "queued_effect"
                    if exec_turn_id.is_none() =>
                {
                    "queued"
                }
                _ => "running",
            };
            let mut dsteps = vec![WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
                id: format!("direct-trigger-{}", dm.id),
                stage: StepStage::Trigger,
                status: "done".into(),
                title: trigger_label.into(),
                summary: first_line_summary(&dm.text, 120),
                target_kind: "direct".into(),
                target_ref: Some(dm.id.clone()),
                secondary_ref: dm.session_id.clone(),
                timestamp_ms: Some(dm.created_at),
                duration_ms: None,
                badge: Some("direct".into()),
                detail_text: Some(dm.text.clone()),
                run_turn_id: None,
                is_ack: false,
                linked_report_id: None,
                parent_executor_id: None,
                executor_short_id: None,
                executor_name: None,
                task_title: None,
                to_label: None,
                semantic_kind: Some("direct".into()),
                executor_role: None,
                executor_label: None,
                peer_task_title: None,
            }];
            let (
                exec_title,
                exec_summary,
                exec_secondary,
                exec_parent_id,
                exec_short_id,
                exec_name,
                exec_task_title,
                exec_role,
                exec_label,
            ) = if is_worker {
                let a = assignments_by_id.get(&dm.target_id).or_else(|| {
                    dm.session_id.as_deref().and_then(|sid| {
                        assignments_by_id
                            .values()
                            .find(|w| w.session_id.as_deref() == Some(sid))
                    })
                });
                match a {
                    Some(w) => {
                        let short_id: String = w.id.chars().take(6).collect();
                        let wname = resolve_agent_name(&agent_profiles, &w.worker_profile);
                        (
                            format!("Worker #{short_id}"),
                            format!("{wname} · {}", w.task_title),
                            Some(w.id.clone()),
                            Some(w.id.clone()),
                            Some(short_id),
                            Some(wname),
                            Some(w.task_title.clone()),
                            w.role.clone(),
                            w.label.clone(),
                        )
                    }
                    None => (
                        "Worker".into(),
                        dm.session_id
                            .as_deref()
                            .map(|s| format!("Worker session {}", truncate_chars(s, 12)))
                            .unwrap_or_else(|| "Worker".into()),
                        Some(dm.target_id.clone()),
                        Some(dm.target_id.clone()),
                        (!dm.target_id.is_empty()).then(|| dm.target_id.chars().take(6).collect()),
                        Some("Worker".into()),
                        None,
                        None,
                        None,
                    ),
                }
            } else {
                let h = dm
                    .session_id
                    .as_deref()
                    .and_then(|sid| group.helpers.iter().find(|h| h.session_id == sid));
                match h {
                    Some(h) => (
                        format!("Helper·mem ({})", h.member),
                        first_line_summary(&dm.text, 120),
                        Some(h.member.clone()),
                        Some(h.session_id.clone()),
                        (!h.session_id.is_empty()).then(|| h.session_id.chars().take(6).collect()),
                        Some(if !h.member.trim().is_empty() {
                            h.member.clone()
                        } else {
                            resolve_agent_name(&agent_profiles, &h.agent_id)
                        }),
                        None,
                        None,
                        None,
                    ),
                    None => (
                        "Helper·mem".into(),
                        first_line_summary(&dm.text, 120),
                        dm.session_id.clone(),
                        dm.session_id.clone(),
                        dm.session_id
                            .as_deref()
                            .filter(|s| !s.is_empty())
                            .map(|s| s.chars().take(6).collect()),
                        Some("Helper".into()),
                        None,
                        None,
                        None,
                    ),
                }
            };
            let duration_ms = dm
                .answered_at
                .filter(|&a| a >= dm.created_at)
                .map(|a| (a - dm.created_at) as u64);
            dsteps.push(WorkflowStepRow {
                direction: None,
                from_label: None,
                resolved: false,
                id: format!("direct-exec-{}", dm.id),
                stage: StepStage::Execute,
                status: exec_status.into(),
                title: exec_title,
                summary: exec_summary,
                target_kind: dm.target_kind.clone(),
                target_ref: dm.session_id.clone(),
                secondary_ref: exec_secondary,
                timestamp_ms: Some(dm.created_at),
                duration_ms,
                badge: Some(dm.state.clone()),
                detail_text: dm.error.clone().or_else(|| Some(dm.text.clone())),
                run_turn_id: exec_turn_id.clone(),
                is_ack: false,
                linked_report_id: None,
                parent_executor_id: exec_parent_id.clone(),
                executor_short_id: exec_short_id.clone(),
                executor_name: exec_name.clone(),
                task_title: exec_task_title.clone(),
                to_label: None,
                semantic_kind: Some(if is_worker { "worker" } else { "helper" }.into()),
                executor_role: exec_role.clone(),
                executor_label: exec_label.clone(),
                peer_task_title: None,
            });
            for (tid, _, r) in &dm_reports {
                let is_waiting_peer =
                    r.kind == "paused" && r.waiting_for.as_deref() == Some("dependency");
                let resolved = r.kind == "paused"
                    && resolved_pauses.contains(&(r.assignment_id.clone(), r.id.clone()));
                let rep_status = match r.kind.as_str() {
                    "paused" if resolved => "done",
                    "paused" if is_waiting_peer => "waiting",
                    "paused" => "paused",
                    "failed" => "failed",
                    "progress" => "done",
                    _ => "done",
                };
                let rep_a = assignments_by_id.get(&r.assignment_id);
                dsteps.push(WorkflowStepRow {
                    direction: Some("out".into()),
                    from_label: exec_task_title.clone().or_else(|| exec_name.clone()),
                    resolved,
                    id: format!("direct-report-{}-{}", dm.id, r.id),
                    stage: StepStage::Report,
                    status: rep_status.into(),
                    title: format!("Worker Report · {}", r.kind),
                    summary: first_line_summary(&r.summary, 120),
                    target_kind: "report".into(),
                    target_ref: Some(r.id.clone()),
                    secondary_ref: Some(tid.clone()),
                    timestamp_ms: Some(r.created_at),
                    duration_ms: None,
                    badge: Some(if resolved {
                        "resolved".into()
                    } else if r.current {
                        "✓ current".into()
                    } else {
                        "stale".into()
                    }),
                    detail_text: Some(format_report_detail(r)),
                    run_turn_id: None,
                    is_ack: false,
                    linked_report_id: None,
                    parent_executor_id: Some(r.assignment_id.clone()),
                    executor_short_id: Some(r.assignment_id.chars().take(6).collect()),
                    executor_name: rep_a
                        .map(|a| resolve_agent_name(&agent_profiles, &a.worker_profile))
                        .or_else(|| exec_name.clone()),
                    task_title: rep_a
                        .map(|a| a.task_title.clone())
                        .or_else(|| exec_task_title.clone()),
                    to_label: if is_waiting_peer {
                        None
                    } else {
                        Some("Router".into())
                    },
                    semantic_kind: Some(if is_waiting_peer {
                        "waiting_peer".into()
                    } else {
                        r.kind.clone()
                    }),
                    executor_role: rep_a
                        .and_then(|a| a.role.clone())
                        .or_else(|| exec_role.clone()),
                    executor_label: rep_a
                        .and_then(|a| a.label.clone())
                        .or_else(|| exec_label.clone()),
                    peer_task_title: None,
                });
            }
            if dm.state == "turn_failed" {
                let fail_msg = dm
                    .reply_text
                    .as_deref()
                    .or(dm.error.as_deref())
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("Direct turn failed");
                dsteps.push(WorkflowStepRow {
                    direction: None,
                    from_label: None,
                    resolved: false,
                    id: format!("direct-deliver-{}", dm.id),
                    stage: StepStage::Deliver,
                    status: "failed".into(),
                    title: "Direct Turn Failed".into(),
                    summary: first_line_summary(fail_msg, 120),
                    target_kind: "deliver".into(),
                    target_ref: Some(dm.id.clone()),
                    secondary_ref: exec_turn_id.clone(),
                    timestamp_ms: dm.answered_at.or(Some(dm.updated_at)),
                    duration_ms: None,
                    badge: Some("turn_failed".into()),
                    detail_text: Some(fail_msg.to_owned()),
                    run_turn_id: exec_turn_id.clone(),
                    is_ack: false,
                    linked_report_id: None,
                    parent_executor_id: exec_parent_id.clone(),
                    executor_short_id: exec_short_id.clone(),
                    executor_name: exec_name.clone(),
                    task_title: exec_task_title.clone(),
                    to_label: Some("User".into()),
                    semantic_kind: Some("direct".into()),
                    executor_role: exec_role.clone(),
                    executor_label: exec_label.clone(),
                    peer_task_title: None,
                });
            } else if let Some(reply) = dm.reply_text.as_deref().filter(|s| !s.trim().is_empty()) {
                dsteps.push(WorkflowStepRow {
                    direction: None,
                    from_label: None,
                    resolved: false,
                    id: format!("direct-deliver-{}", dm.id),
                    stage: StepStage::Deliver,
                    status: "done".into(),
                    title: "Direct Reply".into(),
                    summary: first_line_summary(reply, 120),
                    target_kind: "deliver".into(),
                    target_ref: Some(dm.id.clone()),
                    secondary_ref: exec_turn_id.clone(),
                    timestamp_ms: dm.answered_at.or(Some(dm.updated_at)),
                    duration_ms: None,
                    badge: Some("answered".into()),
                    detail_text: Some(reply.to_owned()),
                    run_turn_id: exec_turn_id.clone(),
                    is_ack: false,
                    linked_report_id: None,
                    parent_executor_id: exec_parent_id.clone(),
                    executor_short_id: exec_short_id.clone(),
                    executor_name: exec_name.clone(),
                    task_title: exec_task_title.clone(),
                    to_label: Some("User".into()),
                    semantic_kind: Some("direct".into()),
                    executor_role: exec_role.clone(),
                    executor_label: exec_label.clone(),
                    peer_task_title: None,
                });
            } else if dm.state == "failed" {
                let err_msg = dm
                    .error
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("Direct delivery failed");
                dsteps.push(WorkflowStepRow {
                    direction: None,
                    from_label: None,
                    resolved: false,
                    id: format!("direct-deliver-{}", dm.id),
                    stage: StepStage::Deliver,
                    status: "failed".into(),
                    title: "Direct Failed".into(),
                    summary: first_line_summary(err_msg, 120),
                    target_kind: "deliver".into(),
                    target_ref: Some(dm.id.clone()),
                    secondary_ref: exec_turn_id.clone(),
                    timestamp_ms: Some(dm.updated_at),
                    duration_ms: None,
                    badge: Some("failed".into()),
                    detail_text: Some(err_msg.to_owned()),
                    run_turn_id: exec_turn_id.clone(),
                    is_ack: false,
                    linked_report_id: None,
                    parent_executor_id: exec_parent_id.clone(),
                    executor_short_id: exec_short_id.clone(),
                    executor_name: exec_name.clone(),
                    task_title: exec_task_title.clone(),
                    to_label: Some("User".into()),
                    semantic_kind: Some("direct".into()),
                    executor_role: exec_role.clone(),
                    executor_label: exec_label.clone(),
                    peer_task_title: None,
                });
            }
            if !dm_reports.is_empty() {
                let dm_rep_ids: HashSet<&str> =
                    dm_reports.iter().map(|(_, _, r)| r.id.as_str()).collect();
                for reply in &reply_msgs {
                    if reply
                        .report_id
                        .as_deref()
                        .is_some_and(|rid| dm_rep_ids.contains(rid))
                    {
                        let sem_kind = match reply.kind.trim().to_ascii_lowercase().as_str() {
                            "ack" => "ack",
                            "question" => "question",
                            "progress" => "legacy_progress",
                            _ => "answer",
                        };
                        dsteps.push(WorkflowStepRow {
                            direction: None,
                            from_label: None,
                            resolved: false,
                            id: format!("direct-report-reply-{}-{}", dm.id, reply.id),
                            stage: StepStage::Deliver,
                            status: "done".into(),
                            title: "Router Reply".into(),
                            summary: first_line_summary(&reply.text, 120),
                            target_kind: "deliver".into(),
                            target_ref: Some(reply.id.clone()),
                            secondary_ref: reply
                                .task_id
                                .clone()
                                .or_else(|| reply.report_id.clone()),
                            timestamp_ms: Some(reply.created_at),
                            duration_ms: None,
                            badge: None,
                            detail_text: Some(reply.text.clone()),
                            run_turn_id: None,
                            is_ack: false,
                            linked_report_id: reply.report_id.clone(),
                            parent_executor_id: None,
                            executor_short_id: None,
                            executor_name: Some("Router".into()),
                            task_title: reply
                                .task_id
                                .as_deref()
                                .and_then(|tid| tasks_by_id.get(tid).map(|t| t.title.clone())),
                            to_label: Some("User".into()),
                            semantic_kind: Some(sem_kind.into()),
                            executor_role: None,
                            executor_label: None,
                            peer_task_title: None,
                        });
                    }
                }
            }
            let finished_at = if matches!(exec_status, "running" | "queued") {
                None
            } else {
                dm.answered_at
                    .or(Some(dm.updated_at))
                    .filter(|&t| t >= dm.created_at)
            };
            let mut drollup = WorkflowRunRollup::default();
            match exec_status {
                "running" => drollup.running = 1,
                "queued" => drollup.queued = 1,
                "failed" => drollup.failed = 1,
                "unknown" => drollup.unknown = 1,
                _ => drollup.done = 1,
            }
            direct_runs.push(WorkflowRunRow {
                reply_to: None,
                reply_to_preview: None,
                reply_to_label: None,
                run_seq: 0,
                request_id: dm.id,
                user_seq: 0,
                trigger_kind: "direct".into(),
                trigger_label: trigger_label.into(),
                status: exec_status.into(),
                started_at: dm.created_at,
                finished_at,
                steps: dsteps,
                rollup: drollup,
            });
        }
        if !direct_runs.is_empty() {
            runs.extend(direct_runs);
            runs.sort_by_key(|r| (r.started_at, r.trigger_kind == "direct"));
            for (idx, run) in runs.iter_mut().enumerate() {
                run.run_seq = idx + 1;
            }
        }
    }
    Ok(runs)
}
enum ThreadMetaPatch {
    Rename(Option<String>),
    Archive(bool),
    Pin(bool),
    Promote(String),
}
#[derive(Default)]
struct ThreadMetaFull {
    pinned: bool,
    promoted_scope: Option<String>,
    context_summary: Option<String>,
    archived_at: Option<i64>,
    expires_at: Option<i64>,
    updated_at: i64,
    custom_title: Option<String>,
}
fn load_thread_meta_full(c: &Connection, tid: &str) -> Db<Option<ThreadMetaFull>> {
    let row = one(
        c,
        "SELECT pinned, promoted_scope, context_summary, archived_at, expires_at, updated_at, custom_title
         FROM thread_meta WHERE thread_id=?",
        [tid],
    )?;
    if row.is_null() {
        return Ok(None);
    }
    Ok(Some(ThreadMetaFull {
        pinned: row["pinned"] == true,
        promoted_scope: row["promoted_scope"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        context_summary: row["context_summary"].as_str().map(str::to_owned),
        archived_at: row["archived_at"].as_i64(),
        expires_at: row["expires_at"].as_i64(),
        updated_at: row["updated_at"].as_i64().unwrap_or(0),
        custom_title: row["custom_title"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
    }))
}
fn upsert_canonical_thread_meta(
    c: &Connection,
    raw_thread_id: &str,
    patch: ThreadMetaPatch,
) -> Db<Value> {
    text(raw_thread_id, "thread_id", MAX_THREAD_ID_BYTES)?;
    let tid = normalize_meta_thread_id(raw_thread_id);
    let groups = build_thread_groups(c, SchemaCaps::full())?;
    let source_group = find_thread_group(&groups, raw_thread_id, &tid);
    let t = now();

    if let ThreadMetaPatch::Promote(scope) = patch {
        let target_id = format!("project:{scope}");
        if let Some(group) = source_group {
            let prev = group.promoted_scope.as_deref().or_else(|| {
                (group.row.kind == ThreadKind::Project)
                    .then_some(group.row.scope.as_deref())
                    .flatten()
            });
            if let Some(prev) = prev
                && prev != scope
            {
                return Err(format!(
                    "thread already promoted to scope '{prev}'; cannot overwrite with '{scope}'"
                )
                .into());
            }
        }
        let target_group = find_thread_group(&groups, &target_id, &target_id);
        let mut aliases: Vec<String> = Vec::new();
        let mut push_alias = |a: String| {
            if a != target_id && !aliases.contains(&a) {
                aliases.push(a);
            }
        };
        if let Some(group) = source_group {
            push_alias(group.row.id.clone());
            for a in &group.aliases {
                push_alias(a.clone());
            }
        }
        if let Some(tg) = target_group {
            for a in &tg.aliases {
                push_alias(a.clone());
            }
        }
        push_alias(tid.clone());
        push_alias(raw_thread_id.to_owned());

        let canonical_row = load_thread_meta_full(c, &target_id)?;
        let mut alias_rows = Vec::new();
        for alias in &aliases {
            if let Some(row) = load_thread_meta_full(c, alias)? {
                alias_rows.push(row);
            }
        }
        let latest_alias_title = alias_rows
            .iter()
            .filter(|r| r.custom_title.is_some())
            .max_by_key(|r| r.updated_at)
            .and_then(|r| r.custom_title.clone());
        let latest_alias_summary = alias_rows
            .iter()
            .filter(|r| r.context_summary.is_some())
            .max_by_key(|r| r.updated_at)
            .and_then(|r| r.context_summary.clone());
        let mut merged = match canonical_row {
            Some(mut base) => {
                base.pinned = base.pinned || alias_rows.iter().any(|r| r.pinned);
                if base.custom_title.is_none() {
                    base.custom_title = latest_alias_title;
                }
                if base.context_summary.is_none() {
                    base.context_summary = latest_alias_summary;
                }
                base
            }
            None => ThreadMetaFull {
                pinned: alias_rows.iter().any(|r| r.pinned),
                promoted_scope: None,
                context_summary: latest_alias_summary,
                archived_at: None,
                expires_at: None,
                updated_at: t,
                custom_title: latest_alias_title,
            },
        };
        merged.promoted_scope = Some(scope);
        merged.archived_at = None;
        merged.expires_at = None;

        // H1: Persist canonical project:<scope> bindings in `thread_bindings` (never mutating
        // `chat_messages.thread_id`, preserving `submit` idempotency) for ALL requests in BOTH
        // `source_group` and existing `target_group` BEFORE deleting legacy alias `thread_meta`.
        let mut all_req_ids: Vec<String> = Vec::new();
        for grp in [source_group, target_group].into_iter().flatten() {
            for rid in &grp.row.request_ids {
                if !all_req_ids.contains(rid) {
                    all_req_ids.push(rid.clone());
                }
            }
        }
        let bound_scope = merged.promoted_scope.as_deref().unwrap_or_default();
        for rid in &all_req_ids {
            c.execute(
                "INSERT INTO thread_bindings(request_id,project_scope,updated_at)
                 VALUES(?1,?2,?3)
                 ON CONFLICT(request_id) DO UPDATE SET
                   project_scope=excluded.project_scope,
                   updated_at=excluded.updated_at",
                params![rid, bound_scope, t],
            )?;
        }
        if !aliases.is_empty() {
            let aliases_json = serde_json::to_string(&aliases)?;
            c.execute(
                "UPDATE triggers SET thread_id=?1, updated_at=?2
                 WHERE thread_id IN (SELECT value FROM json_each(?3))",
                params![target_id, t, aliases_json],
            )?;
        }
        c.execute(
            "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(thread_id) DO UPDATE SET
               pinned=excluded.pinned,
               promoted_scope=excluded.promoted_scope,
               context_summary=excluded.context_summary,
               archived_at=excluded.archived_at,
               expires_at=excluded.expires_at,
               updated_at=excluded.updated_at,
               custom_title=excluded.custom_title",
            params![
                target_id,
                i64::from(merged.pinned),
                merged.promoted_scope,
                merged.context_summary,
                merged.archived_at,
                merged.expires_at,
                t,
                merged.custom_title
            ],
        )?;
        if !aliases.is_empty() {
            let aliases_json = serde_json::to_string(&aliases)?;
            c.execute(
                "DELETE FROM thread_meta WHERE thread_id!=?1 AND thread_id IN (SELECT value FROM json_each(?2))",
                params![target_id, aliases_json],
            )?;
        }
        return one(
            c,
            "SELECT * FROM thread_meta WHERE thread_id=?",
            [&target_id],
        );
    }

    let (canonical_id, mut aliases, group_archived_at) = if let Some(group) = source_group {
        (
            group.row.id.clone(),
            group.aliases.clone(),
            group.archived_at,
        )
    } else {
        (tid.clone(), Vec::new(), None)
    };
    if tid != canonical_id && !aliases.contains(&tid) {
        aliases.push(tid.clone());
    }
    if raw_thread_id != canonical_id && !aliases.iter().any(|a| a == raw_thread_id) {
        aliases.push(raw_thread_id.to_owned());
    }
    aliases.retain(|a| a != &canonical_id);

    let canonical_row = load_thread_meta_full(c, &canonical_id)?;
    let mut alias_rows = Vec::new();
    for alias in &aliases {
        if let Some(row) = load_thread_meta_full(c, alias)? {
            alias_rows.push(row);
        }
    }
    let mut merged = match canonical_row {
        Some(base) => base,
        None => ThreadMetaFull {
            pinned: alias_rows.iter().any(|r| r.pinned),
            promoted_scope: alias_rows
                .iter()
                .filter(|r| r.promoted_scope.is_some())
                .max_by_key(|r| r.updated_at)
                .and_then(|r| r.promoted_scope.clone()),
            context_summary: alias_rows
                .iter()
                .filter(|r| r.context_summary.is_some())
                .max_by_key(|r| r.updated_at)
                .and_then(|r| r.context_summary.clone()),
            archived_at: group_archived_at,
            expires_at: alias_rows.iter().filter_map(|r| r.expires_at).max(),
            updated_at: t,
            custom_title: alias_rows
                .iter()
                .filter(|r| r.custom_title.is_some())
                .max_by_key(|r| r.updated_at)
                .and_then(|r| r.custom_title.clone()),
        },
    };

    match patch {
        ThreadMetaPatch::Rename(cleaned) => {
            merged.custom_title = cleaned;
        }
        ThreadMetaPatch::Archive(archived) => {
            merged.archived_at = archived.then_some(t);
            if !archived {
                merged.expires_at = None;
            }
        }
        ThreadMetaPatch::Pin(pinned) => {
            merged.pinned = pinned;
            if pinned {
                merged.archived_at = None;
                merged.expires_at = None;
            }
        }
        ThreadMetaPatch::Promote(_) => unreachable!(),
    }

    // H1: Before deleting legacy alias thread_meta rows for a canonical project:<scope> thread,
    // persist canonical project bindings in `thread_bindings` (never mutating `chat_messages.thread_id`)
    // and migrate triggers in the same transaction so legacy-promoted requests never detach.
    if let Some(proj_scope) = canonical_id.strip_prefix("project:") {
        if let Some(group) = source_group
            && !group.row.request_ids.is_empty()
        {
            for rid in &group.row.request_ids {
                c.execute(
                    "INSERT INTO thread_bindings(request_id,project_scope,updated_at)
                     VALUES(?1,?2,?3)
                     ON CONFLICT(request_id) DO UPDATE SET
                       project_scope=excluded.project_scope,
                       updated_at=excluded.updated_at",
                    params![rid, proj_scope, t],
                )?;
            }
        }
        if !aliases.is_empty() {
            let aliases_json = serde_json::to_string(&aliases)?;
            c.execute(
                "UPDATE triggers SET thread_id=?1, updated_at=?2
                 WHERE thread_id IN (SELECT value FROM json_each(?3))",
                params![canonical_id, t, aliases_json],
            )?;
        }
    }
    c.execute(
        "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
         ON CONFLICT(thread_id) DO UPDATE SET
           pinned=excluded.pinned,
           promoted_scope=excluded.promoted_scope,
           context_summary=excluded.context_summary,
           archived_at=excluded.archived_at,
           expires_at=excluded.expires_at,
           updated_at=excluded.updated_at,
           custom_title=excluded.custom_title",
        params![
            canonical_id,
            i64::from(merged.pinned),
            merged.promoted_scope,
            merged.context_summary,
            merged.archived_at,
            merged.expires_at,
            t,
            merged.custom_title
        ],
    )?;
    if !aliases.is_empty() {
        let aliases_json = serde_json::to_string(&aliases)?;
        c.execute(
            "DELETE FROM thread_meta WHERE thread_id!=?1 AND thread_id IN (SELECT value FROM json_each(?2))",
            params![canonical_id, aliases_json],
        )?;
    }
    one(
        c,
        "SELECT * FROM thread_meta WHERE thread_id=?",
        [&canonical_id],
    )
}
impl Store {
    pub fn rename_thread(&self, thread_id: &str, title: Option<&str>) -> Result<Value, String> {
        self.tx(|c| {
            let cleaned = match title.map(str::trim).filter(|s| !s.is_empty()) {
                Some(s) if s.chars().count() > 160 => {
                    return Err("custom_title exceeds 160 characters".into());
                }
                Some(s) => Some(s.to_owned()),
                None => None,
            };
            let mut row =
                upsert_canonical_thread_meta(c, thread_id, ThreadMetaPatch::Rename(cleaned))?;
            if let Some(obj) = row.as_object_mut() {
                obj.insert("source".into(), ui_operator_source("rename_thread"));
            }
            Ok(row)
        })
    }
    pub fn archive_thread(&self, thread_id: &str, archived: bool) -> Result<bool, String> {
        self.tx(|c| {
            upsert_canonical_thread_meta(c, thread_id, ThreadMetaPatch::Archive(archived))?;
            Ok(archived)
        })
    }
    pub fn approve_task(&self, task_id: &str, expected_revision: i64) -> Result<Value, String> {
        self.approve_task_with_report(task_id, expected_revision, None)
    }
    pub fn approve_task_ui(&self, task_id: &str, expected_revision: i64) -> Result<Value, String> {
        self.approve_task_with_report(task_id, expected_revision, None)
    }
    pub fn approve_task_with_report(
        &self,
        task_id: &str,
        expected_revision: i64,
        report_id: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let old = task(c, task_id)?;
            if s(&old, "status") != "review" {
                return Err(format!(
                    "only tasks in review can be approved (current status: {})",
                    s(&old, "status")
                )
                .into());
            }
            let actual_rev = old["revision"].as_i64().unwrap_or(1);
            if actual_rev != expected_revision {
                return Err(format!(
                    "task revision conflict: expected {expected_revision}, actual {actual_rev}"
                )
                .into());
            }
            let Some((approvable_rid, accepted_aid)) =
                resolve_approvable_report_id(c, SchemaCaps::full(), task_id)?
            else {
                return Err("no current approvable ready report for task revision".into());
            };
            if let Some(req_rid) = report_id {
                text(req_rid, "report_id", 480)?;
                if req_rid != approvable_rid {
                    return Err(format!(
                        "report {req_rid} is not the current approvable deliverable (expected {approvable_rid})"
                    )
                    .into());
                }
            }
            let t = now();
            c.execute(
                "UPDATE tasks SET status='done',blocked_reason=NULL,updated_at=?1,accepted_assignment_id=?2,accepted_report_id=?3 WHERE id=?4",
                params![t, accepted_aid, approvable_rid, task_id],
            )?;
            close_assignments(c, Some(task_id), t)?;
            let mut updated = task(c, task_id)?;
            if let Some(obj) = updated.as_object_mut() {
                obj.insert("operator_source".into(), ui_operator_source("approve_task"));
                obj.insert("approved_report_id".into(), json!(approvable_rid));
            }
            Ok(updated)
        })
    }
    pub fn cancel_task_ui(
        &self,
        task_id: &str,
        expected_revision: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let old = task(c, task_id)?;
            let cur_status = s(&old, "status");
            if matches!(cur_status, "done" | "cancelled") {
                return Err(format!("task already in terminal status: {cur_status}").into());
            }
            let actual_rev = old["revision"].as_i64().unwrap_or(1);
            if let Some(exp) = expected_revision
                && actual_rev != exp
            {
                return Err(format!(
                    "task revision conflict: expected {exp}, actual {actual_rev}"
                )
                .into());
            }
            let cancelled_assignments = rows(
                c,
                "SELECT id, worker_profile, session_id, status
                 FROM assignments
                 WHERE task_id=?1
                   AND status IN ('pending','bound','dispatched','waiting','send_rejected','unknown','starting','running')
                 ORDER BY created_at ASC, rowid ASC",
                [task_id],
            )?;
            let pending_effects = rows(
                c,
                "SELECT * FROM effects
                 WHERE assignment_id IN (SELECT id FROM assignments WHERE task_id=?1)
                   AND state='pending'",
                [task_id],
            )?;
            let t = now();
            let clean_reason = reason
                .map(str::trim)
                .filter(|r| !r.is_empty())
                .map(|r| r.chars().take(1024).collect::<String>());
            c.execute(
                "INSERT INTO task_revisions VALUES(?1,2) ON CONFLICT(task_id) DO UPDATE SET revision=revision+1",
                [task_id],
            )?;
            c.execute(
                "UPDATE tasks SET status='cancelled',blocked_reason=NULL,accepted_assignment_id=NULL,accepted_report_id=NULL,updated_at=?1 WHERE id=?2",
                params![t, task_id],
            )?;
            revoke_review_grants_for_task(c, task_id, t)?;
            let skip_result = json!({
                "skipped": "task cancelled",
                "reason": clean_reason,
            });
            if !pending_effects.is_empty() {
                c.execute(
                    "UPDATE effects SET state='skipped',result=?1,updated_at=?2
                     WHERE assignment_id IN (SELECT id FROM assignments WHERE task_id=?3)
                       AND state='pending'",
                    params![skip_result.to_string(), t, task_id],
                )?;
                for eff in &pending_effects {
                    sync_direct_for_effect(c, eff, "skipped", &skip_result, t)?;
                    sync_peer_for_effect(c, eff, "skipped", &skip_result, t)?;
                }
            }
            c.execute(
                "UPDATE assignments SET status='cancelled',updated_at=?1
                 WHERE task_id=?2
                   AND status IN ('pending','bound','dispatched','waiting','send_rejected','unknown','starting','running')",
                params![t, task_id],
            )?;
            let mut updated = task(c, task_id)?;
            if let Some(obj) = updated.as_object_mut() {
                obj.insert("operator_source".into(), ui_operator_source("cancel_task"));
                if let Some(r) = &clean_reason {
                    obj.insert("cancel_reason".into(), json!(r));
                }
            }
            let cancelled_session_ids: Vec<String> = cancelled_assignments
                .iter()
                .filter_map(|a| a["session_id"].as_str().map(str::to_owned))
                .collect();
            Ok(json!({
                "task": updated,
                "cancelled_assignments": cancelled_assignments,
                "cancelled_session_ids": cancelled_session_ids,
                "skipped_effects": pending_effects.len(),
            }))
        })
    }
    pub fn pin_thread(&self, thread_id: &str, pinned: bool) -> Result<bool, String> {
        self.tx(|c| {
            upsert_canonical_thread_meta(c, thread_id, ThreadMetaPatch::Pin(pinned))?;
            Ok(pinned)
        })
    }
    pub fn promote_thread(&self, thread_id: &str, scope: &str) -> Result<Value, String> {
        self.tx(|c| {
            let scope = validate_project_scope(scope)?;
            upsert_canonical_thread_meta(c, thread_id, ThreadMetaPatch::Promote(scope.to_owned()))
        })
    }
    pub fn prune_expired_adhoc_threads(&self, now_ms: i64, ttl_ms: i64) -> Result<usize, String> {
        if ttl_ms <= 0 {
            return Ok(0);
        }
        self.tx(|c| {
            let groups = build_thread_groups(c, SchemaCaps::full())?;
            let is_protected = |g: &ThreadGroup| {
                g.row.kind == ThreadKind::Project
                    || g.promoted_scope.is_some()
                    || g.row.pinned
                    || g.row.active
                    || g.row.needs_you
                    || g.has_enabled_non_manual_trigger
            };
            // H2c: Protect every Helper session referenced by any surviving (non-purged) Thread.
            let mut protected_helper_sids: HashSet<String> = HashSet::new();
            for g in &groups {
                let purging = !is_protected(g)
                    && g.archived_at
                        .is_some_and(|arch_at| now_ms.saturating_sub(arch_at) >= ttl_ms);
                if !purging {
                    for h in &g.helpers {
                        protected_helper_sids.insert(h.session_id.clone());
                    }
                }
            }
            let mut changed = 0usize;
            for g in groups {
                if is_protected(&g) {
                    continue;
                }
                if let Some(arch_at) = g.archived_at {
                    if now_ms.saturating_sub(arch_at) >= ttl_ms {
                        let mut removed = 0usize;
                        let req_ids_json = serde_json::to_string(&g.row.request_ids)?;
                        for h in &g.helpers {
                            // Prune ONLY dispatches belonging to this expired Thread's requests,
                            // and always write a 'pruned' tombstone for any matching chat_helpers
                            // creation row even when `h.session_id` is protected by another Thread.
                            if !g.row.request_ids.is_empty() {
                                removed += c.execute(
                                    "UPDATE helper_dispatches SET state='pruned'
                                     WHERE session_id=?1
                                       AND source_message_id IN (SELECT value FROM json_each(?2))",
                                    params![&h.session_id, &req_ids_json],
                                )?;
                                removed += c.execute(
                                    "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
                                     SELECT message_id,session_id,agent_id,member,source_message_id,'create','pruned',result_message_id,created_at,NULL
                                     FROM chat_helpers
                                     WHERE session_id=?1
                                       AND source_message_id IN (SELECT value FROM json_each(?2))
                                     ON CONFLICT(task_message_id) DO UPDATE SET state='pruned'",
                                    params![&h.session_id, &req_ids_json],
                                )?;
                            }
                            let has_other_live_dispatch: bool = c.query_row(
                                "SELECT EXISTS(SELECT 1 FROM helper_dispatches WHERE session_id=?1 AND state!='pruned' AND source_message_id NOT LIKE 'direct-%')",
                                [&h.session_id],
                                |r| r.get(0),
                            )?;
                            if !protected_helper_sids.contains(&h.session_id)
                                && !has_other_live_dispatch
                            {
                                removed += c.execute(
                                    "UPDATE helper_dispatches SET state='pruned'
                                     WHERE session_id=?1 AND state!='pruned'",
                                    [&h.session_id],
                                )?;
                                c.execute(
                                    "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
                                     SELECT message_id,session_id,agent_id,member,source_message_id,'create','pruned',result_message_id,created_at,NULL
                                     FROM chat_helpers WHERE session_id=?
                                     ON CONFLICT(task_message_id) DO UPDATE SET state='pruned'",
                                    [&h.session_id],
                                )?;
                                removed += c.execute(
                                    "DELETE FROM chat_helpers WHERE session_id=?",
                                    [&h.session_id],
                                )?;
                                c.execute(
                                    "DELETE FROM agent_direct_messages WHERE target_kind='helper' AND session_id=?",
                                    [&h.session_id],
                                )?;
                            }
                        }
                        for rid in &g.row.request_ids {
                            removed += c.execute(
                                "INSERT OR IGNORE INTO pruned_requests(request_id,pruned_at) VALUES(?1,?2)",
                                params![rid, now_ms],
                            )?;
                        }
                        removed += c.execute(
                            "DELETE FROM thread_meta WHERE thread_id=?",
                            [&g.row.id],
                        )?;
                        for alias in &g.aliases {
                            removed += c.execute(
                                "DELETE FROM thread_meta WHERE thread_id=?",
                                [alias],
                            )?;
                        }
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
        self.read(|c| display_thread_for_request(c, mid))
    }
    pub fn thread_context_brief(&self, thread_id: &str) -> Result<Option<Value>, String> {
        self.thread_context_brief_for_request(thread_id, None)
    }
    pub fn thread_context_brief_for_request(
        &self,
        thread_id: &str,
        current_request_id: Option<&str>,
    ) -> Result<Option<Value>, String> {
        self.read(|c| {
            build_thread_context_brief(c, SchemaCaps::full(), thread_id, current_request_id)
        })
    }
}
const THREAD_CONTEXT_MAX_PRIOR_RUNS: usize = 6;
const THREAD_CONTEXT_MAX_PRIOR_RUNS_BYTES: usize = 4096;
const THREAD_CONTEXT_MAX_SUMMARY_CHARS: usize = 2000;
const THREAD_CONTEXT_MAX_REQ_CHARS: usize = 200;
const THREAD_CONTEXT_MAX_FIELD_CHARS: usize = 400;

fn build_thread_context_brief(
    c: &Connection,
    caps: SchemaCaps,
    thread_id: &str,
    current_request_id: Option<&str>,
) -> Db<Option<Value>> {
    let target = normalize_meta_thread_id(thread_id);
    let groups = build_thread_groups(c, caps)?;
    let Some(group) = take_thread_group(groups, thread_id, &target) else {
        return Ok(None);
    };
    let runs = build_workflow_runs(c, caps, &group)?;
    let active_req_ids: HashSet<&str> = group
        .requests
        .iter()
        .filter(|r| matches!(r.state.as_str(), "pending" | "claimed" | "unknown"))
        .map(|r| r.id.as_str())
        .collect();
    let mut candidates: Vec<(Value, String)> = Vec::with_capacity(runs.len());
    for run in &runs {
        if current_request_id.is_some_and(|cid| run.request_id == cid)
            || active_req_ids.contains(run.request_id.as_str())
            || matches!(
                run.status.as_str(),
                "running" | "queued" | "active" | "pending" | "claimed" | "dispatched"
            )
        {
            continue;
        }
        let req_summary = run
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Trigger)
            .map(|s| truncate_chars(&s.summary, THREAD_CONTEXT_MAX_REQ_CHARS))
            .unwrap_or_default();
        let helper_res = run
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Report && s.badge.as_deref() == Some("helper_result"))
            .map(|s| s.detail_text.as_deref().unwrap_or(&s.summary))
            .collect::<Vec<_>>()
            .join(" | ");
        let deliver_text = run
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Deliver)
            .map(|s| s.detail_text.as_deref().unwrap_or(&s.summary))
            .collect::<Vec<_>>()
            .join(" | ");
        let reply_text = if !deliver_text.trim().is_empty() {
            deliver_text
        } else {
            run.steps
                .iter()
                .filter(|s| s.stage == StepStage::Route && s.is_ack)
                .map(|s| s.detail_text.as_deref().unwrap_or(&s.summary))
                .collect::<Vec<_>>()
                .join(" | ")
        };
        let helper_opt = (!helper_res.trim().is_empty())
            .then(|| truncate_chars(helper_res.trim(), THREAD_CONTEXT_MAX_FIELD_CHARS));
        let reply_opt = (!reply_text.trim().is_empty())
            .then(|| truncate_chars(reply_text.trim(), THREAD_CONTEXT_MAX_FIELD_CHARS));
        let mut line = if run.trigger_kind == "direct" {
            format!("[{}]: {}", run.trigger_label, req_summary)
        } else {
            format!("#U{}: {}", run.user_seq, req_summary)
        };
        if let Some(ref hr) = helper_opt {
            line.push_str(&format!(" | helper: {}", truncate_chars(hr, 260)));
        }
        if let Some(ref rep) = reply_opt {
            line.push_str(&format!(" | reply: {}", truncate_chars(rep, 260)));
        }
        let entry = json!({
            "run_seq": run.run_seq,
            "user_seq": run.user_seq,
            "request_id": run.request_id,
            "request": req_summary,
            "helper_result": helper_opt,
            "reply": reply_opt,
        });
        candidates.push((entry, line));
    }
    let total_completed = candidates.len();
    let mut prior_runs: Vec<Value> = Vec::new();
    let mut kept_lines: Vec<String> = Vec::new();
    let mut used_bytes = 2usize; // "[]"
    for (entry, line) in candidates.into_iter().rev() {
        if prior_runs.len() >= THREAD_CONTEXT_MAX_PRIOR_RUNS {
            break;
        }
        let entry_bytes = serde_json::to_vec(&entry)?.len() + usize::from(!prior_runs.is_empty());
        if !prior_runs.is_empty() && used_bytes + entry_bytes > THREAD_CONTEXT_MAX_PRIOR_RUNS_BYTES
        {
            break;
        }
        used_bytes += entry_bytes;
        prior_runs.push(entry);
        kept_lines.push(line);
    }
    prior_runs.reverse();
    kept_lines.reverse();
    let omitted_prior_runs = total_completed.saturating_sub(prior_runs.len());

    // Keep the most recent runs within THREAD_CONTEXT_MAX_SUMMARY_CHARS total.
    let mut kept: Vec<String> = Vec::new();
    let mut total_chars = 0usize;
    for line in kept_lines.into_iter().rev() {
        let add = line.chars().count() + usize::from(!kept.is_empty());
        if !kept.is_empty() && total_chars + add > THREAD_CONTEXT_MAX_SUMMARY_CHARS {
            break;
        }
        total_chars += add;
        kept.push(line);
    }
    kept.reverse();
    let prior_summary = truncate_chars(&kept.join("\n"), THREAD_CONTEXT_MAX_SUMMARY_CHARS);
    let previous_helper = group.helpers.first().map(|h| {
        json!({
            "member": h.member,
            "session_id": h.session_id,
            "state": h.state,
        })
    });
    let tasks_brief: Vec<Value> = group
        .tasks
        .iter()
        .take(12)
        .map(|t| {
            json!({
                "id": t.id,
                "title": t.title,
                "status": t.status,
                "scope": t.scope,
            })
        })
        .collect();
    let active_workers: Vec<Value> = group
        .tasks
        .iter()
        .filter(|t| {
            !matches!(t.status.as_str(), "done" | "cancelled")
                && t.assignment_id.is_some()
                && t.assignment_status.as_deref().is_some_and(active)
        })
        .take(12)
        .map(|t| {
            json!({
                "task_id": t.id,
                "task_title": t.title,
                "assignment_id": t.assignment_id,
                "worker_profile": t.worker_profile,
                "session_id": t.session_id,
                "status": t.assignment_status,
            })
        })
        .collect();
    let mut brief = json!({
        "thread_id": group.row.id,
        "kind": group.row.kind,
        "title": group.row.title,
        "scope": group.row.scope,
        "tasks": tasks_brief,
        "prior_runs": prior_runs,
        "prior_summary": prior_summary,
        "previous_helper": previous_helper,
        "active_workers": active_workers,
    });
    if omitted_prior_runs > 0 {
        brief["omitted_prior_runs"] = json!(omitted_prior_runs);
    }
    Ok(Some(brief))
}
fn load_active_memories(
    c: &Connection,
    caps: SchemaCaps,
    scope: Option<&str>,
    limit: usize,
) -> Db<Vec<MemoryRow>> {
    if !caps.has_memory || limit == 0 {
        return Ok(Vec::new());
    }
    let lim = limit.min(200) as i64;
    let mut st = c.prepare(
        "SELECT scope, key, value, revision, active, updated_at
         FROM memory
         WHERE active = 1 AND (?1 IS NULL OR scope = ?1)
         ORDER BY updated_at DESC, scope ASC, key ASC
         LIMIT ?2",
    )?;
    let rows = st.query_map(params![scope, lim], |r| {
        let act: i64 = r.get(4)?;
        Ok(MemoryRow {
            scope: r.get(0)?,
            key: r.get(1)?,
            value: r.get(2)?,
            revision: r.get(3)?,
            active: act != 0,
            updated_at: r.get(5)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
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
    pub fn all_project_task_counts(&self) -> Result<HashMap<String, BoardCounts>, String> {
        self.snapshot(|c| {
            rows(
                c,
                &format!(
                    "SELECT t.scope,{} FROM tasks t GROUP BY t.scope",
                    task_count_columns()
                ),
                [],
            )?
            .into_iter()
            .map(|r| Ok((s(&r, "scope").to_owned(), serde_json::from_value(r)?)))
            .collect()
        })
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
                        self.caps,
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
    pub fn active_memories(
        &self,
        scope: Option<&str>,
        limit: usize,
    ) -> Result<Vec<MemoryRow>, String> {
        self.snapshot(|c| load_active_memories(c, self.caps, scope, limit))
    }
    pub fn flow_threads(&self) -> Result<Vec<ThreadSummaryRow>, String> {
        self.flow_threads_with_options(false)
    }
    pub fn flow_threads_with_options(
        &self,
        include_archived: bool,
    ) -> Result<Vec<ThreadSummaryRow>, String> {
        self.snapshot(|c| {
            Ok(build_thread_groups(c, self.caps)?
                .into_iter()
                .filter(|g| include_archived || !(g.archived_at.is_some() && !g.row.active))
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
            let Some(group) =
                take_thread_group(build_thread_groups(c, self.caps)?, thread_id, &target)
            else {
                return Ok(None);
            };
            self.group_detail(c, group)
        })
    }
    pub fn flow_threads_and_detail(
        &self,
        include_archived: bool,
        preferred_thread_id: Option<&str>,
    ) -> Result<(Vec<ThreadSummaryRow>, Option<ThreadWorkflowDetail>), String> {
        self.snapshot(|c| {
            let mut groups = build_thread_groups(c, self.caps)?;
            groups.retain(|g| include_archived || g.archived_at.is_none() || g.row.active);
            let selected = groups
                .iter()
                .position(|g| Some(g.row.id.as_str()) == preferred_thread_id)
                .or_else(|| groups.iter().position(|g| g.row.needs_you))
                .or_else(|| groups.iter().position(|g| g.row.active))
                .or_else(|| groups.iter().position(|g| g.archived_at.is_none()))
                .unwrap_or(0);
            let mut detail = None;
            let mut threads = Vec::with_capacity(groups.len());
            for (i, g) in groups.into_iter().enumerate() {
                if i == selected {
                    threads.push(g.row.clone());
                    detail = self.group_detail(c, g)?;
                } else {
                    threads.push(g.row);
                }
            }
            Ok((threads, detail))
        })
    }
    fn group_detail(&self, c: &Connection, group: ThreadGroup) -> Db<Option<ThreadWorkflowDetail>> {
        let task_dossier = match group.row.primary_task_id.as_deref() {
            Some(tid) => load_task_dossier(c, self.caps, tid)?,
            None => None,
        };
        let runs = build_workflow_runs(c, self.caps, &group)?;
        let memories = match group.row.scope.as_deref() {
            Some(scope) => load_active_memories(c, self.caps, Some(scope), 32)?,
            None => Vec::new(),
        };
        let reports = load_reports_for_tasks(c, self.caps, &group.row.task_ids)?;
        Ok(Some(ThreadWorkflowDetail {
            thread: group.row,
            triggers: group.triggers,
            task_dossier,
            tasks: group.tasks,
            helpers: group.helpers,
            runs,
            memories,
            reports,
        }))
    }
    pub fn thread_context_brief(
        &self,
        thread_id: &str,
        current_request_id: Option<&str>,
    ) -> Result<Option<Value>, String> {
        self.snapshot(|c| build_thread_context_brief(c, self.caps, thread_id, current_request_id))
    }
}
