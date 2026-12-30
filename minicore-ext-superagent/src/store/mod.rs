//! Durable SuperAgent v2 ledger built for MiniCore Host 0.28.0 native collaboration.
//!
//! All mutation checks and their receipts share one SQLite immediate transaction.
//! Three orthogonal layers replace the legacy dispatch queue:
//! - `worker_sessions`: project-scoped fixed persistent Worker roster
//! - `assignments`: sequential Task <-> Worker bindings (max 1 live per worker and per task)
//! - `pending_agent_intents` + `delegation_runs`: explicit authorization intents and
//!   authoritative Host 0.28.0 delegation facts.

mod delegation;
mod projection;
mod tasks;

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Params, TransactionBehavior, params,
    types::{Value as Sql, ValueRef},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub const SCHEMA_VERSION: &str = "2";
pub const DEFAULT_ADHOC_RETENTION_DAYS: i64 = 7;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS settings(
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    goal TEXT NOT NULL,
    acceptance TEXT NOT NULL,
    scope TEXT NOT NULL,
    source TEXT,
    status TEXT NOT NULL,
    blocked_reason TEXT,
    revision INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    accepted_assignment_id TEXT,
    accepted_report_id TEXT
);
CREATE INDEX IF NOT EXISTS tasks_created ON tasks(created_at);
CREATE INDEX IF NOT EXISTS tasks_scope_created ON tasks(scope, created_at);
CREATE INDEX IF NOT EXISTS tasks_status ON tasks(status, updated_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS tasks_scope ON tasks(scope, updated_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS tasks_lane ON tasks(scope, status, updated_at DESC, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS tasks_call
    ON tasks(json_extract(source,'$.session_id'), json_extract(source,'$.turn_id'), json_extract(source,'$.call_id'));

CREATE TABLE IF NOT EXISTS worker_sessions (
    id TEXT PRIMARY KEY,
    host_id TEXT NOT NULL,
    project_scope TEXT NOT NULL,
    worker_key TEXT NOT NULL,
    worker_profile TEXT NOT NULL,
    role TEXT,
    label TEXT,
    session_id TEXT UNIQUE,
    workspace TEXT,
    binding_revision INTEGER NOT NULL DEFAULT 0,
    create_operation_id TEXT UNIQUE,
    lifecycle TEXT NOT NULL CHECK(lifecycle IN ('creating','ready','unknown','retired')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS worker_sessions_active_key
    ON worker_sessions(host_id, project_scope, worker_key)
    WHERE lifecycle IN ('creating','ready','unknown');
CREATE INDEX IF NOT EXISTS worker_sessions_scope
    ON worker_sessions(project_scope, lifecycle, updated_at DESC);

CREATE TABLE IF NOT EXISTS assignments (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    worker_session_id TEXT NOT NULL REFERENCES worker_sessions(id),
    host_session_id TEXT NOT NULL,
    worker_profile TEXT NOT NULL,
    role TEXT,
    label TEXT,
    prompt TEXT NOT NULL DEFAULT '',
    source TEXT,
    source_user_message_id TEXT,
    status TEXT NOT NULL CHECK(status IN ('active','retiring','ended','cancelled')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    ended_at INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_assignment_per_worker
    ON assignments(worker_session_id)
    WHERE status IN ('active','retiring');
CREATE UNIQUE INDEX IF NOT EXISTS one_live_assignment_per_task
    ON assignments(task_id)
    WHERE status IN ('active','retiring');
CREATE INDEX IF NOT EXISTS assignments_task ON assignments(task_id, created_at);
CREATE INDEX IF NOT EXISTS assignments_host_session ON assignments(host_session_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS assignments_call
    ON assignments(json_extract(source,'$.session_id'), json_extract(source,'$.turn_id'), json_extract(source,'$.call_id'));

CREATE TABLE IF NOT EXISTS pending_agent_intents (
    id TEXT PRIMARY KEY,
    host_id TEXT NOT NULL,
    host_incarnation TEXT NOT NULL,
    router_agent_id TEXT NOT NULL,
    router_session_id TEXT NOT NULL,
    router_turn_id TEXT NOT NULL,
    tool_call_id TEXT,
    kind TEXT NOT NULL CHECK(kind IN ('helper_create','worker_delegate','clarify','helper_delegate')),
    source_user_message_id TEXT NOT NULL,
    assignment_id TEXT REFERENCES assignments(id),
    task_revision INTEGER,
    expected_agent_id TEXT NOT NULL,
    expected_session_id TEXT,
    helper_alias TEXT,
    clarified_report_id TEXT,
    state TEXT NOT NULL CHECK(state IN ('prepared','gate_bound','accepted','rejected','unknown','expired')),
    error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS pending_intents_origin
    ON pending_agent_intents(host_id, host_incarnation, router_session_id, router_turn_id, tool_call_id)
    WHERE tool_call_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS pending_intents_prepared_worker
    ON pending_agent_intents(router_session_id, router_turn_id, expected_session_id)
    WHERE state = 'prepared' AND expected_session_id IS NOT NULL AND kind IN ('worker_delegate','clarify');
CREATE UNIQUE INDEX IF NOT EXISTS pending_intents_helper_alias
    ON pending_agent_intents(router_session_id, router_turn_id, helper_alias)
    WHERE helper_alias IS NOT NULL AND state IN ('prepared','gate_bound');
CREATE INDEX IF NOT EXISTS pending_intents_turn
    ON pending_agent_intents(router_session_id, router_turn_id, state);

CREATE TABLE IF NOT EXISTS delegation_runs (
    id TEXT PRIMARY KEY,
    host_id TEXT NOT NULL,
    host_incarnation TEXT NOT NULL,
    task_message_id TEXT NOT NULL,
    parent_task_message_id TEXT,
    router_agent_id TEXT NOT NULL,
    router_session_id TEXT NOT NULL,
    router_turn_id TEXT NOT NULL,
    tool_call_id TEXT NOT NULL,
    target_agent_id TEXT NOT NULL,
    target_session_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('worker','helper')),
    assignment_id TEXT REFERENCES assignments(id),
    task_id TEXT REFERENCES tasks(id),
    source_user_message_id TEXT NOT NULL,
    task_revision INTEGER,
    dispatch_seq INTEGER NOT NULL DEFAULT 0,
    clarified_report_id TEXT,
    label TEXT,
    execution_status TEXT NOT NULL CHECK(execution_status IN ('queued','running','completed','failed','cancelled','not_executed','unknown')),
    execution_turn_id TEXT,
    delivery_status TEXT NOT NULL CHECK(delivery_status IN ('not_applicable','pending','accepted','failed','unknown')),
    result_message_id TEXT,
    host_revision INTEGER,
    recovery_source TEXT,
    accepted_at INTEGER,
    started_at INTEGER,
    settled_at INTEGER,
    fault_json TEXT,
    result_preview TEXT,
    dismissed INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    UNIQUE(host_id, host_incarnation, task_message_id),
    UNIQUE(host_id, host_incarnation, router_session_id, router_turn_id, tool_call_id)
);
CREATE INDEX IF NOT EXISTS runs_assignment ON delegation_runs(assignment_id, dispatch_seq DESC);
CREATE INDEX IF NOT EXISTS runs_target_session ON delegation_runs(target_session_id, accepted_at DESC);
CREATE INDEX IF NOT EXISTS runs_source ON delegation_runs(source_user_message_id, accepted_at);
CREATE INDEX IF NOT EXISTS runs_active ON delegation_runs(execution_status, delivery_status, updated_at);

CREATE TABLE IF NOT EXISTS reports (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL REFERENCES delegation_runs(id),
    assignment_id TEXT NOT NULL REFERENCES assignments(id),
    task_id TEXT NOT NULL REFERENCES tasks(id),
    session_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    summary TEXT NOT NULL,
    evidence TEXT,
    next_step TEXT,
    waiting_for TEXT,
    task_revision INTEGER NOT NULL,
    source_user_message_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE(run_id, turn_id, call_id)
);
CREATE INDEX IF NOT EXISTS reports_assignment ON reports(assignment_id, seq);
CREATE INDEX IF NOT EXISTS reports_task ON reports(task_id, seq);
CREATE INDEX IF NOT EXISTS reports_run ON reports(run_id, seq);

CREATE TABLE IF NOT EXISTS review_coverage (
    reviewer_report_id TEXT NOT NULL REFERENCES reports(id),
    target_report_id TEXT NOT NULL REFERENCES reports(id),
    PRIMARY KEY(reviewer_report_id, target_report_id)
);
CREATE INDEX IF NOT EXISTS review_coverage_target ON review_coverage(target_report_id);

CREATE TABLE IF NOT EXISTS task_review_grants (
    task_id TEXT PRIMARY KEY REFERENCES tasks(id),
    scope TEXT NOT NULL,
    authorized_revision INTEGER NOT NULL,
    reviewer_assignment_id TEXT NOT NULL REFERENCES assignments(id),
    reviewer_worker_session_id TEXT NOT NULL REFERENCES worker_sessions(id),
    reviewer_task_id TEXT NOT NULL REFERENCES tasks(id),
    reviewer_revision INTEGER NOT NULL,
    source_message_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','consumed','revoked')),
    consumed_report_id TEXT,
    consumed_reviewer_report_id TEXT,
    authorized_after_report_seq INTEGER NOT NULL DEFAULT 0,
    authorized_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_review_grants_reviewer ON task_review_grants(reviewer_assignment_id, status);

CREATE TABLE IF NOT EXISTS memory (
    scope TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    source TEXT,
    revision INTEGER NOT NULL,
    active INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(scope, key)
);
CREATE INDEX IF NOT EXISTS memory_scope_updated ON memory(scope, updated_at) WHERE active=1;

CREATE TABLE IF NOT EXISTS chat_calls (
    session_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    phase TEXT NOT NULL,
    args TEXT NOT NULL,
    result TEXT NOT NULL,
    PRIMARY KEY(session_id, turn_id, call_id, phase)
);

CREATE TABLE IF NOT EXISTS task_chat_sources (
    task_id TEXT NOT NULL REFERENCES tasks(id),
    message_id TEXT NOT NULL,
    PRIMARY KEY(task_id, message_id)
);
CREATE INDEX IF NOT EXISTS task_sources_message ON task_chat_sources(message_id);

CREATE TABLE IF NOT EXISTS chat_messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    direction TEXT NOT NULL CHECK(direction IN ('user','reply','report')),
    text TEXT NOT NULL,
    reply_to TEXT REFERENCES chat_messages(id),
    task_id TEXT,
    report_id TEXT,
    run_id TEXT REFERENCES delegation_runs(id),
    event_kind TEXT,
    host_result_message_id TEXT,
    bound_turn_id TEXT,
    wake_needed INTEGER NOT NULL DEFAULT 0,
    kind TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','claimed','handled','unknown')),
    claim_session TEXT,
    claim_turn TEXT,
    call_id TEXT,
    user_seq INTEGER,
    thread_id TEXT
);
CREATE INDEX IF NOT EXISTS chat_pending ON chat_messages(state, seq) WHERE direction!='reply';
CREATE INDEX IF NOT EXISTS chat_claim ON chat_messages(claim_session, claim_turn, state, seq);
CREATE INDEX IF NOT EXISTS chat_reply_parent ON chat_messages(reply_to, claim_session, claim_turn) WHERE direction='reply';
CREATE INDEX IF NOT EXISTS chat_reply_report ON chat_messages(report_id) WHERE direction='reply' AND report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS chat_reply_call ON chat_messages(claim_session, claim_turn, call_id) WHERE direction='reply';
CREATE INDEX IF NOT EXISTS chat_input_parent ON chat_messages(reply_to, seq);
CREATE INDEX IF NOT EXISTS chat_report_lookup ON chat_messages(report_id) WHERE report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS chat_report_event_dedupe
    ON chat_messages(event_kind, report_id)
    WHERE direction='report' AND report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS chat_run_event_dedupe
    ON chat_messages(event_kind, run_id)
    WHERE direction='report' AND report_id IS NULL AND run_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS agent_direct_messages (
    id TEXT PRIMARY KEY,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    source_thread_id TEXT,
    source_request_id TEXT,
    assignment_id_at_send TEXT,
    mode TEXT NOT NULL DEFAULT 'follow_up',
    text TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('accepted','bound','answered','failed','unknown')),
    host_request_id TEXT,
    bound_turn_id TEXT,
    error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    reply_text TEXT,
    reply_turn_id TEXT,
    answered_at INTEGER
);
CREATE INDEX IF NOT EXISTS direct_target ON agent_direct_messages(target_kind, target_id, created_at DESC);
CREATE INDEX IF NOT EXISTS direct_session ON agent_direct_messages(session_id, created_at DESC);

CREATE TABLE IF NOT EXISTS peer_observations (
    id TEXT PRIMARY KEY,
    project_scope TEXT NOT NULL,
    run_request_id TEXT,
    to_request_id TEXT,
    from_run_id TEXT REFERENCES delegation_runs(id),
    from_assignment_id TEXT NOT NULL REFERENCES assignments(id),
    from_task_id TEXT NOT NULL REFERENCES tasks(id),
    from_session_id TEXT NOT NULL,
    to_assignment_id TEXT NOT NULL REFERENCES assignments(id),
    to_task_id TEXT NOT NULL REFERENCES tasks(id),
    to_session_id TEXT NOT NULL,
    call_session TEXT NOT NULL,
    call_turn TEXT NOT NULL,
    call_id TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'follow_up',
    in_reply_to TEXT,
    host_message_id TEXT,
    bound_turn_id TEXT,
    history_position INTEGER,
    state TEXT NOT NULL CHECK(state IN ('gated','accepted','bound','rejected','unknown')),
    text TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    accepted_at INTEGER,
    bound_at INTEGER,
    UNIQUE(call_session, call_turn, call_id)
);
CREATE INDEX IF NOT EXISTS peer_obs_scope ON peer_observations(project_scope, created_at);
CREATE INDEX IF NOT EXISTS peer_obs_from ON peer_observations(from_assignment_id, created_at);
CREATE INDEX IF NOT EXISTS peer_obs_to ON peer_observations(to_assignment_id, created_at DESC);
CREATE INDEX IF NOT EXISTS peer_obs_target_msg ON peer_observations(to_session_id, host_message_id) WHERE host_message_id IS NOT NULL;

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

CREATE TABLE IF NOT EXISTS agent_profiles (
    agent_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
"#;

pub(crate) const LIVE_ASSIGNMENT_SQL: &str = "('active','retiring')";
const SETTLED_RUN_SQL: &str =
    "(execution_status IN ('completed','failed','cancelled','not_executed')
    AND delivery_status IN ('not_applicable','accepted','failed'))";
pub(crate) const STATES: [&str; 6] = [
    "backlog",
    "todo",
    "in_progress",
    "review",
    "done",
    "cancelled",
];
pub(crate) const REPORTS: [&str; 4] = ["progress", "paused", "ready", "failed"];
pub(crate) const WAITING_FOR: [&str; 4] = ["coordinator", "dependency", "external", "unspecified"];
pub(crate) const REPLY_KINDS: [&str; 3] = ["ack", "answer", "question"];
pub(crate) const MAX_SCOPE_BYTES: usize = 256;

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

pub(crate) fn project_thread_id(scope: &str) -> Option<String> {
    validate_project_scope(scope)
        .ok()
        .map(|s| format!("project:{s}"))
}

pub fn normalize_report_kind(raw: &str) -> &'static str {
    match raw {
        "completed" | "ready" => "ready",
        "waiting" | "question" | "blocked" | "paused" => "paused",
        "failed" => "failed",
        _ => "progress",
    }
}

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

pub(crate) fn current_report_sql() -> &'static str {
    "coalesce(\
        a.status='active' \
        AND r.task_revision = t.revision \
        AND NOT EXISTS (\
            SELECT 1 FROM delegation_runs d_new \
            JOIN delegation_runs d_old ON d_old.id = r.run_id \
            WHERE d_new.assignment_id = r.assignment_id \
              AND d_new.kind = 'worker' \
              AND d_new.dispatch_seq > d_old.dispatch_seq\
        ), 0)"
}

pub(crate) fn approvable_report_sql() -> String {
    format!(
        "(r.kind='ready' AND t.status='review' AND {} AND r.seq=(
            SELECT max(r2.seq) FROM reports r2 WHERE r2.assignment_id=r.assignment_id
            AND r2.kind!='progress' AND NOT (r2.kind='paused' AND r2.waiting_for IS 'dependency')))",
        current_report_sql()
    )
}

pub(crate) fn normalize_report_value(mut row: Value) -> Value {
    if let Some(raw) = row["kind"].as_str().map(str::to_owned) {
        let norm = normalize_report_kind(&raw);
        if raw != norm {
            row["raw_kind"] = json!(raw);
            row["kind"] = json!(norm);
        }
    }
    row
}

pub(crate) fn dispatchable_status(status: &str) -> bool {
    !matches!(status, "backlog" | "done" | "cancelled")
}

pub(crate) fn rotation_eligible(assignment_status: &str, task_status: &str) -> bool {
    assignment_status == "active" && dispatchable_status(task_status)
}

pub(crate) fn is_run_execution_terminal(status: &str) -> bool {
    matches!(
        status,
        "completed" | "failed" | "cancelled" | "not_executed"
    )
}

pub(crate) fn now() -> i64 {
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

pub(crate) fn uuid(id: &str) -> Db<String> {
    let x = id.replace('-', "");
    if id.len() > 36 || x.len() != 32 || !x.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid message_id: UUID required".into());
    }
    Ok(x.to_ascii_lowercase())
}

pub(crate) fn text(x: &str, name: &str, n: usize) -> Db<()> {
    if x.trim().is_empty() || x.len() > n {
        return Err(format!("invalid {name}").into());
    }
    Ok(())
}

pub(crate) fn bounded(n: usize, max: usize) -> Db<i64> {
    if !(1..=max).contains(&n) {
        return Err(format!("limit must be 1..{max}").into());
    }
    Ok(n as i64)
}

pub(crate) fn encode(x: &Value) -> Db<Option<String>> {
    if x.is_null() {
        return Ok(None);
    }
    let v = x.to_string();
    if v.len() > 32768 {
        return Err("JSON payload too large".into());
    }
    Ok(Some(v))
}

pub(crate) fn acceptance(x: &Value) -> Db<String> {
    Ok(encode(x)?.unwrap_or_else(|| "[]".into()))
}

pub(crate) fn s<'a>(v: &'a Value, k: &str) -> &'a str {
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
                        "source" | "acceptance" | "payload" | "result" | "evidence" | "fault_json"
                    ) =>
                {
                    serde_json::from_slice(b)?
                }
                ValueRef::Text(b) => json!(std::str::from_utf8(b)?),
                ValueRef::Integer(i)
                    if matches!(
                        *key,
                        "current" | "has_reply" | "pinned" | "enabled" | "dismissed" | "active"
                    ) =>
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

pub(crate) fn typed<T: DeserializeOwned>(c: &Connection, sql: &str, p: impl Params) -> Db<Vec<T>> {
    rows(c, sql, p)?
        .into_iter()
        .map(|v| Ok(serde_json::from_value(v)?))
        .collect()
}

pub(crate) fn required(v: Value, what: &str) -> Db<Value> {
    if v.is_null() {
        return Err(format!("{what} not found").into());
    }
    Ok(v)
}

pub(crate) fn by_id(c: &Connection, table: &str, id: &str) -> Db<Value> {
    required(
        one(c, &format!("SELECT * FROM {table} WHERE id=?"), [id])?,
        table,
    )
}

pub(crate) fn task_row(c: &Connection, id: &str) -> Db<Value> {
    required(one(c, "SELECT * FROM tasks WHERE id=?", [id])?, "tasks")
}

pub(crate) fn dupe(mut row: Value) -> Value {
    row["duplicate"] = json!(true);
    row
}

pub(crate) fn identity(ctx: &Value) -> Db<[&str; 3]> {
    let x = [s(ctx, "session_id"), s(ctx, "turn_id"), s(ctx, "call_id")];
    for key in x {
        text(key, "call identity", 512)?;
    }
    Ok(x)
}

pub(crate) fn turn(ctx: &Value) -> Db<[&str; 2]> {
    let x = [s(ctx, "session_id"), s(ctx, "turn_id")];
    for key in x {
        text(key, "turn identity", 512)?;
    }
    Ok(x)
}

fn replay_call(c: &Connection, keys: [&str; 4], args: &Value) -> Db<Option<Value>> {
    let saved: Option<(String, String)> = c
        .query_row(
            "SELECT args,result FROM chat_calls WHERE session_id=? AND turn_id=? AND call_id=? AND phase=?",
            keys,
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((old, result)) = saved {
        if serde_json::from_str::<Value>(&old)? != *args {
            return Err("conflicting retry for the same call identity".into());
        }
        return Ok(Some(dupe(serde_json::from_str(&result)?)));
    }
    Ok(None)
}

pub(crate) fn prior(c: &Connection, table: &str, source: &Value) -> Db<Value> {
    let [sid, tid, cid] = [
        s(source, "session_id"),
        s(source, "turn_id"),
        s(source, "call_id"),
    ];
    if sid.is_empty() || tid.is_empty() || cid.is_empty() {
        return Ok(Value::Null);
    }
    one(
        c,
        &format!(
            "SELECT * FROM {table} WHERE json_extract(source,'$.session_id')=? \
             AND json_extract(source,'$.turn_id')=? AND json_extract(source,'$.call_id')=?"
        ),
        [sid, tid, cid],
    )
}

pub(crate) fn link_task_source(c: &Connection, task_id: &str, source: &Value) -> Db<()> {
    let mid = s(source, "source_message_id");
    if source["chat_source"] == true && !mid.is_empty() {
        c.execute(
            "INSERT OR IGNORE INTO task_chat_sources VALUES(?,?)",
            [task_id, mid],
        )?;
    }
    Ok(())
}

pub(crate) fn ui_operator_source(action: &str) -> Value {
    json!({
        "channel": "ui_operator",
        "action": action,
        "at": now()
    })
}

pub(crate) fn claimed_owned(row: &Value, sid: &str, tid: &str) -> bool {
    row["claim_session"] == sid && row["claim_turn"] == tid && row["state"] == "claimed"
}

pub(crate) fn text_preview(text: &str) -> String {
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

pub(crate) fn clean_helper_preview(raw: &str, max_chars: usize) -> Option<String> {
    let text = helper_result_body(raw).replace("**", "").replace('`', "");
    let preview: String = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(|line| {
            let heading = line.trim_start_matches('#');
            let line = if heading.starts_with(char::is_whitespace) {
                heading.trim_start()
            } else {
                line
            };
            line.strip_prefix("- ")
                .or_else(|| line.strip_prefix("* "))
                .or_else(|| line.strip_prefix("> "))
                .unwrap_or(line)
        })
        .collect::<Vec<_>>()
        .join(" ");
    let cleaned = truncate_chars(&preview, max_chars);
    (!cleaned.is_empty()).then_some(cleaned)
}

pub(crate) fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (idx, ch) in text.chars().enumerate() {
        if idx >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

pub(crate) fn normalize_identity_field(
    raw: Option<&str>,
    name: &str,
    max_chars: usize,
) -> Db<Option<String>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err(format!("invalid {name}: control characters are not allowed").into());
    }
    if trimmed.chars().count() > max_chars {
        return Err(format!("invalid {name}: exceeds {max_chars} chars").into());
    }
    Ok(Some(trimmed.to_owned()))
}

pub(crate) fn normalize_worker_key(
    worker_key: Option<&str>,
    role: Option<&str>,
    label: Option<&str>,
    worker_profile: &str,
) -> Db<String> {
    let candidate = worker_key
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| label.map(str::trim).filter(|s| !s.is_empty()))
        .or_else(|| role.map(str::trim).filter(|s| !s.is_empty()))
        .unwrap_or(worker_profile);
    let mut key = String::new();
    let mut prev_dash = false;
    for ch in candidate.chars() {
        if ch.is_alphanumeric() {
            for lc in ch.to_lowercase() {
                key.push(lc);
            }
            prev_dash = false;
        } else if !key.is_empty() && !prev_dash {
            key.push('-');
            prev_dash = true;
        }
        if key.chars().count() >= 64 {
            break;
        }
    }
    let trimmed = key.trim_matches('-').to_owned();
    if trimmed.is_empty() {
        return Err("invalid worker_key".into());
    }
    Ok(trimmed)
}

pub(crate) fn normalize_meta_thread_id(thread_id: &str) -> String {
    if let Some(rest) = thread_id.strip_prefix("project:") {
        return format!("project:{}", rest.trim());
    }
    if let Some(rest) = thread_id.strip_prefix("adhoc:") {
        return format!("adhoc:{}", rest.trim());
    }
    thread_id.trim().to_owned()
}

pub(crate) fn revoke_review_grants_for_task(c: &Connection, task_id: &str, ts: i64) -> Db<()> {
    c.execute(
        "UPDATE task_review_grants SET status='revoked',updated_at=?1 \
         WHERE (task_id=?2 OR reviewer_task_id=?2) AND status='active'",
        params![ts, task_id],
    )?;
    Ok(())
}

pub(crate) fn revoke_review_grants_for_assignment(c: &Connection, aid: &str, ts: i64) -> Db<()> {
    c.execute(
        "UPDATE task_review_grants SET status='revoked',updated_at=?1 \
         WHERE status='active' AND (reviewer_assignment_id=?2 \
            OR task_id IN (SELECT task_id FROM assignments WHERE id=?2))",
        params![ts, aid],
    )?;
    Ok(())
}

pub(crate) fn revoke_review_grants_for_worker_session(
    c: &Connection,
    wsid: &str,
    ts: i64,
) -> Db<()> {
    c.execute(
        "UPDATE task_review_grants SET status='revoked',updated_at=?1 \
         WHERE status='active' AND (reviewer_worker_session_id=?2 \
            OR task_id IN (SELECT task_id FROM assignments WHERE worker_session_id=?2))",
        params![ts, wsid],
    )?;
    Ok(())
}

pub(crate) fn verify_claimed_router_user_in_tx(
    c: &Connection,
    sid: &str,
    tid: &str,
    src_mid: &str,
) -> Db<()> {
    let bound: Option<String> = c
        .query_row(
            "SELECT value FROM settings WHERE key='router_session'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if bound.as_deref() != Some(sid) {
        return Err("source_message_id requires the bound Router session".into());
    }
    let row = one(c, "SELECT * FROM chat_messages WHERE id=?", [src_mid])?;
    if row.is_null() || s(&row, "direction") != "user" || !claimed_owned(&row, sid, tid) {
        return Err(
            "source_message_id must be a claimed user chat input in the current turn".into(),
        );
    }
    Ok(())
}

pub(crate) fn assignment_has_live_run(c: &Connection, aid: &str) -> Db<bool> {
    let live: bool = c.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM delegation_runs WHERE assignment_id=?1 AND NOT {SETTLED_RUN_SQL})
             OR EXISTS(SELECT 1 FROM pending_agent_intents
                       WHERE assignment_id=?1 AND state IN ('prepared','gate_bound','unknown'))"
        ),
        [aid],
        |r| r.get(0),
    )?;
    Ok(live)
}

pub(crate) fn close_assignments_for_task(
    c: &Connection,
    task_id: &str,
    terminal_status: &str,
    ts: i64,
) -> Db<()> {
    let live_ids: Vec<String> = {
        let mut st = c.prepare(
            "SELECT id FROM assignments WHERE task_id=?1 AND status IN ('active','retiring')",
        )?;
        let rows_iter = st.query_map([task_id], |r| r.get::<_, String>(0))?;
        rows_iter.collect::<rusqlite::Result<Vec<_>>>()?
    };
    for aid in live_ids {
        revoke_review_grants_for_assignment(c, &aid, ts)?;
        if assignment_has_live_run(c, &aid)? {
            c.execute(
                "UPDATE assignments SET status='retiring',updated_at=?1 WHERE id=?2",
                params![ts, aid],
            )?;
        } else {
            c.execute(
                "UPDATE assignments SET status=?1,updated_at=?2,ended_at=coalesce(ended_at,?2) WHERE id=?3",
                params![terminal_status, ts, aid],
            )?;
        }
    }
    Ok(())
}

pub(crate) fn try_finalize_retiring_assignment(c: &Connection, aid: &str, ts: i64) -> Db<bool> {
    let row = one(
        c,
        "SELECT a.status, t.status task_status FROM assignments a JOIN tasks t ON t.id=a.task_id WHERE a.id=?",
        [aid],
    )?;
    if row.is_null() || s(&row, "status") != "retiring" {
        return Ok(false);
    }
    if assignment_has_live_run(c, aid)? {
        return Ok(false);
    }
    let final_status = if s(&row, "task_status") == "cancelled" {
        "cancelled"
    } else {
        "ended"
    };
    c.execute(
        "UPDATE assignments SET status=?1,updated_at=?2,ended_at=coalesce(ended_at,?2) WHERE id=?3",
        params![final_status, ts, aid],
    )?;
    Ok(true)
}

pub(crate) fn format_peer_identity(a: Option<&WorkerFlowRow>, aid: &str) -> String {
    let short: String = aid.chars().take(6).collect();
    let Some(w) = a else {
        return short;
    };
    if let Some(label) = w.label.as_deref().filter(|s| !s.trim().is_empty()) {
        return label.trim().to_owned();
    }
    if let Some(role) = w.role.as_deref().filter(|s| !s.trim().is_empty()) {
        return format!("{} ({short})", format_role_display(role));
    }
    short
}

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
        return Err(
            "read-only open refused: nonempty -wal exists without -shm; recover with read-write service first"
                .into(),
        );
    } else {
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

fn verify_v2_schema(c: &Connection, allow_empty: bool) -> Db<bool> {
    let tables = c
        .prepare(
            "SELECT lower(name) FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'",
        )?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<std::collections::HashSet<_>>>()?;
    if tables.is_empty() {
        if allow_empty {
            return Ok(false);
        }
        return Err("SuperAgent database is uninitialized (expected schema v2)".into());
    }
    for table in [
        "effects",
        "send_executions",
        "chat_helpers",
        "helper_dispatches",
        "task_revisions",
        "report_revisions",
        "peer_messages",
        "agent_messages",
        "task_events",
        "chat_sessions",
        "delegations",
        "workers",
        "chat_mutations",
    ] {
        if tables.contains(table) {
            return Err(format!("unsupported legacy table {table} (expected v2); use a new --db path or rebuild the database").into());
        }
    }
    for table in [
        "settings",
        "tasks",
        "worker_sessions",
        "assignments",
        "pending_agent_intents",
        "delegation_runs",
        "reports",
        "review_coverage",
        "task_review_grants",
        "memory",
        "chat_calls",
        "task_chat_sources",
        "chat_messages",
        "agent_direct_messages",
        "peer_observations",
        "thread_meta",
        "thread_bindings",
        "pruned_requests",
        "triggers",
        "agent_profiles",
    ] {
        if !tables.contains(table) {
            return Err(format!(
                "missing table {table} (expected v2); use a new --db path or rebuild the database"
            )
            .into());
        }
    }
    c.prepare(
        "SELECT m.bound_turn_id,m.wake_needed,c.phase,p.to_request_id
         FROM chat_messages m,chat_calls c,peer_observations p LIMIT 0",
    )?;
    let ver: Option<String> = c
        .query_row(
            "SELECT value FROM settings WHERE key='schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if ver.as_deref() != Some(SCHEMA_VERSION) {
        return Err(format!(
            "unsupported SuperAgent database schema version {:?} (expected v{SCHEMA_VERSION}); use a new --db path or rebuild the database",
            ver.as_deref().unwrap_or("legacy")
        )
        .into());
    }
    Ok(true)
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
        // Reject unsupported legacy schemas before PRAGMA journal_mode=WAL rewrites the DB header.
        verify_v2_schema(&db, true)?;
        db.query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))?;
        db.execute_batch("PRAGMA foreign_keys=ON;")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !verify_v2_schema(&tx, true)? {
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT OR REPLACE INTO settings(key,value) VALUES('schema_version',?1)",
                [SCHEMA_VERSION],
            )?;
        }
        tx.commit()?;
        Ok(Self {
            path: path.to_path_buf(),
            db: Arc::new(Mutex::new(db)),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn tx<T>(&self, f: impl FnOnce(&Connection) -> Db<T>) -> Result<T, String> {
        let mut db = self.db.lock().unwrap();
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        let out = f(&tx).map_err(err)?;
        tx.commit().map_err(err)?;
        Ok(out)
    }

    // assign.create binds an assignment and prepares an intent in separate transactions
    // under the same tool call. Each phase must replay its own immutable receipt.
    fn call_tx(
        &self,
        [sid, tid, cid]: [&str; 3],
        phase: &str,
        args: Value,
        write: impl FnOnce(&Connection) -> Db<Value>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            if let Some(old) = replay_call(c, [sid, tid, cid, phase], &args)? {
                return Ok(old);
            }
            let result = write(c)?;
            c.execute(
                "INSERT INTO chat_calls VALUES(?,?,?,?,?,?)",
                params![sid, tid, cid, phase, args.to_string(), result.to_string()],
            )?;
            Ok(result)
        })
    }

    fn mutation(
        &self,
        source: &Value,
        args: Value,
        write: impl FnOnce(&Connection) -> Db<Value>,
    ) -> Result<Value, String> {
        if source["chat_source"] != true {
            return self.tx(write);
        }
        self.call_tx(
            identity(source).map_err(err)?,
            "call",
            json!([source["source_message_id"], args]),
            write,
        )
    }

    pub(crate) fn read<T>(&self, f: impl FnOnce(&Connection) -> Db<T>) -> Result<T, String> {
        let db = self.db.lock().unwrap();
        f(&db).map_err(err)
    }

    pub fn setting(&self, key: &str) -> Result<Option<String>, String> {
        self.read(|c| {
            Ok(
                c.query_row("SELECT value FROM settings WHERE key=?", [key], |r| {
                    r.get(0)
                })
                .optional()?,
            )
        })
    }

    pub fn set_setting(&self, key: &str, value: &str) -> Result<(), String> {
        self.tx(|c| {
            c.execute(
                "INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)",
                [key, value],
            )?;
            Ok(())
        })
    }

    pub fn set_setting_if_absent(&self, key: &str, value: &str) -> Result<String, String> {
        self.tx(|c| {
            if let Some(existing) = c
                .query_row("SELECT value FROM settings WHERE key=?", [key], |r| {
                    r.get::<_, String>(0)
                })
                .optional()?
            {
                return Ok(existing);
            }
            c.execute("INSERT INTO settings(key,value) VALUES(?,?)", [key, value])?;
            Ok(value.to_owned())
        })
    }

    pub fn compare_and_set_router_session(
        &self,
        expected_old: &str,
        new_session_id: &str,
    ) -> Result<(), String> {
        self.tx(|c| {
            text(new_session_id, "Router session", 512)?;
            if c.execute(
                "UPDATE settings SET value=? WHERE key='router_session' AND value=?
                 AND NOT EXISTS (SELECT 1 FROM chat_messages WHERE direction!='reply' AND state IN ('pending','claimed'))",
                [new_session_id, expected_old],
            )? != 1
            {
                return Err("Router session changed or inbox has pending or claimed inputs".into());
            }
            Ok(())
        })
    }

    pub fn upsert_agent_profile(&self, agent_id: &str, name: &str) -> Result<(), String> {
        self.tx(|c| {
            text(agent_id, "agent_id", 256)?;
            text(name, "agent name", 256)?;
            c.execute(
                "INSERT INTO agent_profiles(agent_id,name,updated_at) VALUES(?1,?2,?3) \
                 ON CONFLICT(agent_id) DO UPDATE SET name=excluded.name,updated_at=excluded.updated_at",
                params![agent_id.trim(), name.trim(), now()],
            )?;
            Ok(())
        })
    }

    pub fn agent_profiles(&self) -> Result<HashMap<String, String>, String> {
        self.read(|c| {
            let mut st = c.prepare("SELECT agent_id,name FROM agent_profiles")?;
            let mut out = HashMap::new();
            for row in st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
                let (k, v) = row?;
                out.insert(k, v);
            }
            Ok(out)
        })
    }

    pub fn wal_checkpoint_passive(&self) -> Result<(), String> {
        let db = self.db.lock().unwrap();
        db.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))
            .map_err(err)
    }
}

pub struct ReadOnlyLedger {
    pub(crate) db: Connection,
}

impl ReadOnlyLedger {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let db = readonly(path.as_ref()).map_err(err)?;
        verify_v2_schema(&db, false).map_err(err)?;
        Ok(Self { db })
    }

    pub(crate) fn snapshot<T>(&self, f: impl FnOnce(&Connection) -> Db<T>) -> Result<T, String> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        f(&tx).map_err(err)
    }
}

pub(crate) fn sql_text_opt(v: Option<&str>) -> Sql {
    match v {
        Some(s) => Sql::Text(s.to_owned()),
        None => Sql::Null,
    }
}

// ============================================================================
// Public UI / Projection DTOs (shared between Store, ReadOnlyLedger, and UI)
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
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
    pub session_id: Option<String>,
    #[serde(default)]
    pub run_turn_id: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub task_message_id: Option<String>,
    #[serde(default)]
    pub delivery_status: Option<String>,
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
    #[serde(default)]
    pub seq: i64,
    pub id: String,
    #[serde(default)]
    pub run_id: Option<String>,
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
    #[serde(default)]
    pub reviewed_report_ids: Vec<String>,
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
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub event_kind: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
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
    #[serde(default)]
    pub source_thread_id: Option<String>,
    #[serde(default)]
    pub source_request_id: Option<String>,
    #[serde(default)]
    pub assignment_id_at_send: Option<String>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub bound_turn_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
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
    #[serde(default)]
    pub worker_session_id: Option<String>,
    #[serde(default)]
    pub worker_key: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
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
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub execution_status: Option<String>,
    #[serde(default)]
    pub delivery_status: Option<String>,
    #[serde(default)]
    pub execution_turn_id: Option<String>,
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
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub event_kind: Option<String>,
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
