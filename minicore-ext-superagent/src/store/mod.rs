//! SQLite is the authority for commitments and delivery, never for native execution.
use crate::common::{CallContext, MAIN_THREAD, Role, id, now_ms, text_size};
use anyhow::{Result, anyhow, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params, types::ValueRef};
use serde_json::{Value, json};
use std::path::Path;
mod chat;
mod dispatch;
mod result;
mod schedule;
mod tags;
mod tasks;
#[cfg(test)]
mod tests;
mod triggers;
mod views;
pub(crate) use tasks::normalize_executor;
pub(crate) use triggers::{current as automation_current, outcome as trigger_outcome};

pub struct Store {
    pub(crate) conn: Connection,
}
type Db<'a> = &'a Connection;
fn s<'a>(p: &'a Value, k: &str) -> Result<&'a str> {
    let v = p[k].as_str().ok_or_else(|| anyhow!("missing {k}"))?;
    text_size(v)?;
    Ok(v)
}
fn opt<'a>(p: &'a Value, k: &str) -> Option<&'a str> {
    p[k].as_str()
}
fn n(p: &Value, k: &str) -> Result<i64> {
    p[k].as_i64().ok_or_else(|| anyhow!("missing {k}"))
}
fn fields(p: &Value, names: &str) -> Result<()> {
    for key in p
        .as_object()
        .ok_or_else(|| anyhow!("expected an object"))?
        .keys()
    {
        ensure!(
            names.split_whitespace().any(|n| n == key),
            "unknown field: {key}"
        );
    }
    Ok(())
}
fn enum_in(v: &str, allowed: &str) -> Result<()> {
    ensure!(
        allowed.split_whitespace().any(|s| s == v),
        "unsupported value: {v}"
    );
    Ok(())
}
fn page_size(p: &Value) -> Result<i64> {
    let v = p["limit"].as_i64().unwrap_or(40);
    ensure!((1..=100).contains(&v), "limit must be 1..100");
    Ok(v)
}
fn jsonrows(c: Db<'_>, sql: &str, args: impl rusqlite::Params) -> Result<Vec<Value>> {
    let mut stmt = c.prepare(sql)?;
    let names: Vec<_> = stmt.column_names().into_iter().map(str::to_owned).collect();
    let rows = stmt.query_map(args, |r| {
        let mut out = serde_json::Map::new();
        for (i, name) in names.iter().enumerate() {
            let v = match r.get_ref(i)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(n) => json!(n),
                ValueRef::Real(n) => json!(n),
                ValueRef::Text(t) => Value::String(String::from_utf8_lossy(t).into()),
                ValueRef::Blob(_) => return Err(rusqlite::Error::InvalidQuery),
            };
            out.insert(name.clone(), v);
        }
        Ok(Value::Object(out))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
fn one(c: Db<'_>, sql: &str, args: impl rusqlite::Params) -> Result<Value> {
    jsonrows(c, sql, args)?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("record unavailable"))
}
fn receipt(
    c: Db<'_>,
    key: &str,
    args: &Value,
    supplied: Option<&str>,
    create: impl FnOnce() -> Result<Value>,
) -> Result<Value> {
    let existing: Option<(String, String, String)> = c
        .query_row(
            "SELECT operation_id,args,result FROM operations WHERE logical_key=?",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let args = serde_json::to_string(args)?;
    if let Some((op, original, result)) = existing {
        ensure!(
            supplied.is_none_or(|s| s == op) && original == args,
            "operation conflict"
        );
        return Ok(serde_json::from_str(&result)?);
    }
    let op = supplied.map(str::to_owned).unwrap_or_else(id);
    ensure!(!op.is_empty() && op.len() <= 128, "invalid operation_id");
    let mut result = create()?;
    result["operation_id"] = json!(op);
    c.execute(
        "INSERT INTO operations VALUES(?1,?2,?3,?4,?5)",
        params![op, key, args, result.to_string(), now_ms()],
    )?;
    Ok(result)
}
fn key(parts: &[&str]) -> String {
    serde_json::to_string(parts).expect("strings serialize")
}
fn without(p: &Value, keys: &[&str]) -> Value {
    let mut v = p.clone();
    if let Some(o) = v.as_object_mut() {
        for k in keys {
            o.remove(*k);
        }
    }
    v
}
fn stable(c: Db<'_>, key: &str, p: &Value, apply: impl FnOnce() -> Result<Value>) -> Result<Value> {
    if let Some(supplied) = opt(p, "operation_id") {
        ensure!(
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM operations WHERE logical_key=?1 AND operation_id=?2)",
                params![key, supplied],
                |r| r.get::<_, bool>(0)
            )?,
            "operation_id not allocated for this action"
        );
    }
    receipt(
        c,
        key,
        &without(p, &["operation_id", "finish_input"]),
        None,
        apply,
    )
}
fn router(ctx: &CallContext) -> Result<()> {
    ensure!(ctx.role == Role::Router, "router identity required");
    Ok(())
}
fn claimed(c: Db<'_>, ctx: &CallContext, event: &str) -> Result<Value> {
    router(ctx)?;
    one(
        c,
        "SELECT * FROM events WHERE id=?1 AND state='claimed' AND claim_host=?2 AND claim_session=?3 AND claim_turn=?4 AND deleted=0",
        params![event, ctx.host_incarnation, ctx.session_id, ctx.turn_id],
    )
}
fn item(c: Db<'_>, event: &str, i: Option<&str>) -> Result<()> {
    let valid = match i {
        Some(v) => c.query_row(
            "SELECT EXISTS(SELECT 1 FROM event_items WHERE event_id=? AND id=?)",
            params![event, v],
            |r| r.get(0),
        )?,
        None => !c.query_row(
            "SELECT EXISTS(SELECT 1 FROM event_items WHERE event_id=?)",
            [event],
            |r| r.get::<_, bool>(0),
        )?,
    };
    ensure!(valid, "item does not match origin");
    Ok(())
}
pub(crate) fn lookup_existing(c: Db<'_>, eid: &str) -> Result<Value> {
    one(
        c,
        "SELECT id AS event_id,seq,thread_id,state,kind FROM events WHERE id=?",
        [eid],
    )
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(2))?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        ensure!(matches!(version, 3..=7) || version==0 && conn.query_row("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",[],|r|r.get::<_,i64>(0))?==0,"unsupported database schema; original not modified");
        conn.execute_batch("PRAGMA journal_mode=WAL;")?;
        // Rebuild referenced tables only during an offline, atomic upgrade.
        let upgrading = matches!(version, 3 | 4);
        conn.pragma_update(None, "foreign_keys", !upgrading)?;
        // While rebuilding a table, a retained knowledge trigger may temporarily
        // refer to its old name. Do not rewrite/validate unrelated SQL objects
        // on RENAME. knowledge::init recreates triggers on the rebuilt tables.
        conn.pragma_update(None, "legacy_alter_table", upgrading)?;
        let tx = conn.transaction()?;
        if version == 0 {
            tx.execute_batch(include_str!("schema.sql"))?;
            tx.execute(
                "INSERT INTO threads VALUES(?1,'main_chat','Chat',?2)",
                params![MAIN_THREAD, now_ms()],
            )?;
        } else if version == 3 {
            tx.execute_batch(include_str!("migration_v3.sql"))?;
        }
        if upgrading {
            tx.execute_batch(include_str!("migration_v4.sql"))?;
        }
        if matches!(version, 3..=5) {
            tx.execute_batch(include_str!("migration_v5.sql"))?;
        }
        if version < 7 {
            tx.execute_batch(include_str!("migration_v6.sql"))?;
        }
        // Additive indexes apply to upgraded ledgers as well as new ones.
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS exec_active_session ON executions(host_id,host_incarnation,target_session_id)
             WHERE execution_status IN('queued','running') AND task_message_id IS NOT NULL;
             CREATE INDEX IF NOT EXISTS exec_native_origin ON executions(host_id,host_incarnation,router_session_id,router_turn_id,native_call_id);",
        )?;
        crate::knowledge::init(&tx)?;
        if upgrading {
            ensure!(
                tx.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                    .get::<_, i64>(
                    0
                ))? == 0,
                "invalid migrated foreign keys"
            );
        }
        tx.commit()?;
        conn.pragma_update(None, "legacy_alter_table", false)?;
        conn.pragma_update(None, "foreign_keys", true)?;
        Ok(Self { conn })
    }
    pub fn pending_count(&self) -> Result<i64> {
        Ok(self.conn.query_row(
            "SELECT count(*) FROM events WHERE state='pending' AND priority IN(1,2) AND consumer='router' AND deleted=0",
            [],
            |r| r.get(0),
        )?)
    }
    pub fn release_turn(&mut self, inc: &str, session: &str, turn: &str) -> Result<usize> {
        Ok(self.conn.execute("UPDATE events SET state='pending',claim_host=NULL,claim_session=NULL,claim_turn=NULL WHERE state='claimed' AND claim_host=?1 AND claim_session=?2 AND claim_turn=?3",params![inc,session,turn])?)
    }
    pub fn ipc(&mut self, action: &str, p: Value) -> Result<Value> {
        let tx = self.conn.transaction()?;
        let out = match action {
            "chat_send" => chat::send(&tx, &p)?,
            "decide" => chat::decide(&tx, &p)?,
            "task_action" => tasks::control(&tx, &p)?,
            "triggers" => triggers::list(&tx, &p)?,
            "trigger_action" => triggers::control(&tx, &p)?,
            "event_delete_preview" | "event_delete" => chat::delete(&tx, action, &p)?,
            _ => views::query(&tx, action, &p)?,
        };
        tx.commit()?;
        Ok(out)
    }
    pub(crate) fn answer(
        &mut self,
        ctx: &CallContext,
        p: &Value,
        knowledge: &crate::knowledge::Knowledge,
    ) -> Result<Value> {
        let tx = self.conn.transaction()?;
        let result = chat::reply(&tx, ctx, p, Some(knowledge))?;
        tx.commit()?;
        Ok(result)
    }
    pub fn tool(&mut self, ctx: &CallContext, tool: &str, p: Value) -> Result<Value> {
        let tx = self.conn.transaction()?;
        let out = match tool.strip_prefix("superagent_").unwrap_or(tool) {
            "inbox" => chat::inbox(&tx, ctx, &p)?,
            "reply" => chat::reply(&tx, ctx, &p, None)?,
            "task" => tasks::tool(&tx, ctx, &p)?,
            "assign" => dispatch::assign(&tx, ctx, &p)?,
            "report" => result::report(&tx, ctx, &p)?,
            _ => bail!("unsupported store tool"),
        };
        tx.commit()?;
        Ok(out)
    }
}
