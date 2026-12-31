//! The database owns business facts; a Markdown hit is only a pointer until its file is read.
use crate::{
    common::{CallContext, MAX_TEXT, Role, id, now_ms},
    store::Store,
};
use anyhow::{Result, anyhow, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    sync::Mutex,
};
mod batch;
mod candidates;
mod doc_index;
mod docs;
mod markdown;
mod recall;
pub mod semantic;
mod source;
pub use batch::{
    batch_context_current, batch_eligible, bind_batch, defer_batch, maintenance_epoch,
    maintenance_reuse_candidate, next_batch, record_candidates, requeue_deferred,
};
pub use recall::query_inputs;
pub use source::{capture_evidence, direct_ref_visible, evidence_current, report_evidence_current};
#[cfg(test)]
mod tests;

pub fn init(c: &Connection) -> Result<()> {
    c.execute_batch(include_str!("schema.sql"))?;
    Ok(())
}
pub struct Knowledge {
    root: PathBuf,
    managed: bool,
    writer: Mutex<()>,
    scan_after: Mutex<Option<String>>,
}
fn s<'a>(p: &'a Value, k: &str) -> Result<&'a str> {
    let v = p[k].as_str().ok_or_else(|| anyhow!("missing {k}"))?;
    ensure!(
        !v.is_empty() && v.len() <= MAX_TEXT && !v.contains('\0'),
        "invalid {k}"
    );
    Ok(v)
}
fn exact(p: &Value, k: &str) -> Result<i64> {
    p[k].as_i64()
        .filter(|v| *v >= 0)
        .ok_or_else(|| anyhow!("invalid {k}"))
}
fn tag<T: Hash>(s: T) -> String {
    let mut h = DefaultHasher::new();
    s.hash(&mut h);
    format!("{:016x}", h.finish())
}
fn refid(kind: &str, a: &str, b: &str) -> String {
    json!([kind, a, b]).to_string()
}
fn scope(p: &Value) -> Result<&str> {
    let scope = p["scope"].as_str().unwrap_or("owner");
    ensure!(!scope.is_empty() && scope.len() <= 160, "invalid scope");
    Ok(scope)
}
fn logical_op(p: &Value) -> Result<&str> {
    let op = s(p, "operation_id")?;
    ensure!(op.len() <= 2048, "operation id too long");
    Ok(op)
}
fn canonical(p: &Value) -> String {
    let mut args = p.clone();
    if matches!(
        p["action"].as_str(),
        Some("forget" | "doc_forget" | "suppress")
    ) && let Some(o) = args.as_object_mut()
    {
        for k in ["value", "observed_section", "reason", "target_section"] {
            o.remove(k);
        }
    }
    args.to_string()
}
fn prior(c: &Connection, p: &Value) -> Result<Option<Value>> {
    let op = logical_op(p)?;
    let row: Option<(Option<String>, String)> = c
        .query_row("SELECT args,result FROM k_receipts WHERE id=?", [op], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    row.map(|(sig, r)| {
        ensure!(
            sig.as_deref() == Some(canonical(p).as_str()),
            "operation retired or arguments conflict"
        );
        Ok(serde_json::from_str(&r)?)
    })
    .transpose()
}
fn receipt(c: &Connection, p: &Value, v: Value) -> Result<Value> {
    let target = v["source_ref"].as_str().unwrap_or("");
    if matches!(
        p["action"].as_str(),
        Some("forget" | "doc_forget" | "suppress")
    ) {
        c.execute("UPDATE k_receipts SET args=NULL WHERE target=?", [target])?;
    }
    c.execute(
        "INSERT INTO k_receipts VALUES(?,?,?,?,?)",
        params![
            logical_op(p)?,
            canonical(p),
            v.to_string(),
            target,
            p["source_event_id"].as_str().unwrap_or("")
        ],
    )?;
    Ok(v)
}
fn replace_index(
    c: &Connection,
    kind: &str,
    key: &str,
    scope: &str,
    body: Option<&str>,
) -> Result<()> {
    c.execute(
        "DELETE FROM k_vectors WHERE ref=? AND kind=?",
        params![key, kind],
    )?;
    c.execute(
        "DELETE FROM k_fts WHERE ref=? AND kind=?",
        params![key, kind],
    )?;
    if let Some(body) = body {
        c.execute(
            "INSERT INTO k_fts VALUES(?,?,?,?,?)",
            params![key, kind, scope, now_ms(), body],
        )?;
    }
    Ok(())
}
fn fence(c: &Connection) -> Result<()> {
    c.execute(
        "UPDATE k_maintenance_epoch SET epoch=epoch+1 WHERE id=1",
        [],
    )?;
    Ok(())
}
fn guard(
    c: &Connection,
    sc: &str,
    target: &str,
    source: &str,
    body: &str,
    kind: &str,
    why: &str,
) -> Result<()> {
    fence(c)?;
    c.execute("DELETE FROM k_vectors WHERE (scope=?1 AND (ref=?2 OR provenance=?3)) OR (?4='forget' AND provenance=?3)",params![sc,target,source,kind])?;
    c.execute("INSERT INTO k_guard VALUES(?,?,?,?,?,?,1) ON CONFLICT(scope,target,source,rejected) DO UPDATE SET active=1,kind=excluded.kind,reason_ref=excluded.reason_ref",params![sc,target,source,tag(body),kind,why])?;
    Ok(())
}
fn blocked(
    c: &Connection,
    sc: &str,
    target: &str,
    source: &str,
    body: &str,
    history: bool,
) -> Result<bool> {
    // The non-authoritative fingerprint identifies a previously erased Markdown section after a heading
    // rename without retaining its body. Same doc + scope only; never marks unrelated projects or terms.
    let doc = serde_json::from_str::<Value>(target)
        .ok()
        .filter(|v| v[0] == "doc")
        .map(|v| v[1].clone())
        .and_then(|v| v.as_str().map(str::to_owned));
    Ok(c.query_row("SELECT EXISTS(SELECT 1 FROM k_guard WHERE ((scope=?1 AND (active AND target=?2 OR (?7 IS NOT NULL AND target!=?2 AND json_valid(target) AND json_extract(target,'$[0]')='doc' AND json_extract(target,'$[1]')=?7 AND rejected=?5 AND ?4<>''))) OR (source<>'' AND source=?3 AND (scope=?1 OR kind='forget'))) AND (NOT ?6 OR kind='forget'))",params![sc,target,source,body,tag(body),history,doc],|r|r.get(0))?)
}
fn credible(c: &Connection, source: &str, sc: &str) -> Result<()> {
    let exists:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE id=?1 AND deleted=0 AND (visibility_scope=?2 OR (direction='user' AND thread_id='main')) UNION ALL SELECT 1 FROM reports r JOIN executions x ON x.id=r.execution_id JOIN assignments a ON a.id=x.assignment_id WHERE r.id=?1 AND a.scope=?2)",params![source,sc],|r|r.get(0))?;
    ensure!(exists, "source not available");
    Ok(())
}
impl Knowledge {
    pub fn new(root: &Path, mode: &str) -> Result<Self> {
        ensure!(root.is_absolute(), "notes_dir must be absolute");
        ensure!(
            matches!(mode, "managed" | "suggest"),
            "invalid notes_write_mode"
        );
        markdown::checked_path(root)?;
        crate::ipc::prepare_private_dir(root)?;
        Ok(Self {
            root: root.into(),
            managed: mode == "managed",
            writer: Mutex::new(()),
            scan_after: Mutex::new(None),
        })
    }
    pub fn ipc(&self, store: &mut Store, action: &str, p: Value) -> Result<Value> {
        let c = &store.conn;
        match action {
            "memory_page" | "search" => {
                if p["view"] == "guards" {
                    guard_page(c, &p)
                } else if p["view"] == "candidate" {
                    self.candidate_detail(c, s(&p, "candidate_id")?)
                } else if p["view"] == "candidates" {
                    candidates::page(c, &p)
                } else if p["source_ref"].is_string() {
                    self.get(c, None, &p)
                } else {
                    let mut out = self.search(c, None, &p, action == "memory_page")?;
                    if action == "memory_page" {
                        out["maintenance_summary"] = candidates::summary(c, &p)?;
                    }
                    Ok(out)
                }
            }
            "memory_change" if p["action"] == "review_candidate" => self.review_candidate(c, &p),
            "memory_change" => self.change(c, &p),
            "event_delete_preview" => store.ipc(action, p),
            "event_delete" => {
                let e = s(&p, "event_id")?.to_owned();
                let mut result = store.ipc(action, p)?;
                result["derived_files"] = self.clean_deleted_event(&store.conn, &e)?;
                Ok(result)
            }
            _ => bail!("unknown knowledge IPC method"),
        }
    }
    pub fn tool(
        &self,
        store: &mut Store,
        ctx: &CallContext,
        tool: &str,
        mut p: Value,
    ) -> Result<Value> {
        let c = &store.conn;
        let act = s(&p, "action")?.to_owned();
        if ctx.role != Role::Router {
            if let Some(sc) = p["scope"].as_str() {
                ensure!(sc == ctx.scope, "scope not permitted")
            }
            p["scope"] = json!(ctx.scope);
        }
        match (tool.trim_start_matches("superagent_"), act.as_str()) {
            ("recall", "search") => self.search(c, Some(ctx), &p, false),
            ("memory", "search") => self.search(c, Some(ctx), &p, true),
            ("recall", "get") => self.get(c, Some(ctx), &p),
            ("memory", "get") => {
                p["source_ref"] = json!(refid("memory", scope(&p)?, s(&p, "key")?));
                self.get(c, Some(ctx), &p)
            }
            ("memory", "propose_patch") => batch::propose(c, ctx, &p),
            ("memory", "put" | "forget" | "restore" | "doc_put" | "doc_forget" | "suppress") => {
                let user = s(&p, "source_event_id")?.to_owned();
                match ctx.role {
                    Role::Router => {
                        let ok:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE id=?1 AND deleted=0 AND direction='user' AND state='claimed' AND claim_host=?2 AND claim_session=?3 AND claim_turn=?4)",params![user,ctx.host_incarnation,ctx.session_id,ctx.turn_id],|r|r.get(0))?;
                        ensure!(ok, "current claimed user instruction required");
                    }
                    Role::Helper if act != "restore" => {
                        // The companion may perform precisely one entrusted user mutation,
                        // not infer permission from the prompt or its allowed read references.
                        let (execution,contract): (String,String)=c.query_row("SELECT x.id,x.contract FROM executions x JOIN assignments a ON a.id=x.assignment_id JOIN events e ON e.id=x.origin_event_id WHERE a.kind='helper' AND a.state='active' AND a.scope=?1 AND x.target_session_id=?2 AND x.task_message_id=?3 AND x.host_incarnation=?4 AND x.execution_turn_id=?5 AND x.execution_status='running' AND x.dispatch_status='accepted' AND x.task_id IS NULL AND e.id=?6 AND x.host_id=?7 AND a.agent_id=?8 AND e.direction='user' AND e.deleted=0",params![ctx.scope,ctx.session_id,ctx.task_message_id,ctx.host_incarnation,ctx.turn_id,user,ctx.host_id,ctx.agent_id],|r|Ok((r.get(0)?,r.get(1)?)))?;
                        ensure!(
                            Store::memory_mutation_current(c, &execution)?,
                            "entrusted memory request superseded"
                        );
                        let contract: Value = serde_json::from_str(&contract)?;
                        let mut requested = p.clone();
                        requested
                            .as_object_mut()
                            .ok_or_else(|| anyhow!("expected mutation object"))?
                            .remove("operation_id");
                        ensure!(
                            contract["memory_mutation"].is_object()
                                && contract["memory_mutation"] == requested,
                            "mutation differs from entrusted user request"
                        );
                    }
                    _ => bail!("user-directed mutation is not permitted"),
                }
                let stable = refid(
                    &user,
                    scope(&p)?,
                    &json!([act, p["key"], p["doc_ref"], p["heading_key"]]).to_string(),
                );
                let op = format!("router:{stable}");
                ensure!(
                    p["operation_id"].is_null() || p["operation_id"] == op,
                    "unrecognized operation id"
                );
                p["operation_id"] = json!(op);
                self.change(c, &p)
            }
            _ => bail!("unsupported knowledge tool/action"),
        }
    }
    /// Verify references against current authorized sources, not whether a natural-language claim follows.
    pub(crate) fn check_citations(&self, c: &Connection, refs: &Value) -> Result<()> {
        let refs = refs
            .as_array()
            .ok_or_else(|| anyhow!("expected evidence_refs array"))?;
        ensure!((1..=8).contains(&refs.len()), "provide 1..8 evidence refs");
        let mut seen = std::collections::BTreeSet::new();
        for cited in refs {
            let fields = cited
                .as_object()
                .ok_or_else(|| anyhow!("expected a source reference object"))?;
            ensure!(
                fields
                    .keys()
                    .all(|k| matches!(k.as_str(), "source_ref" | "revision" | "history")),
                "unknown evidence field"
            );
            let key = s(cited, "source_ref")?;
            ensure!(seen.insert(key), "duplicate evidence reference");
            if let Some(history) = cited.get("history") {
                ensure!(history.is_boolean(), "invalid historical evidence flag");
            }
            ensure!(
                self.citation_current(c, cited, true)?,
                "source unavailable, changed, or derivative; read and cite the original revision"
            );
        }
        Ok(())
    }
    fn change(&self, c: &Connection, p: &Value) -> Result<Value> {
        match s(p, "action")? {
            "put" | "forget" | "restore" if p["doc_ref"].is_null() => self.fact(c, p),
            "doc_put" | "doc_forget" | "suppress" | "restore" | "undo" | "pause_edit"
            | "resume_edit" | "refresh_notes" => self.mutate_doc(c, p, false),
            _ => bail!("unsupported memory action"),
        }
    }
    fn fact(&self, c: &Connection, p: &Value) -> Result<Value> {
        let tx = c.unchecked_transaction()?;
        if let Some(v) = prior(&tx, p)? {
            return Ok(v);
        }
        let sc = scope(p)?;
        let key = s(p, "key")?;
        ensure!(key.len() <= 256, "key too long");
        let source = s(p, "source_event_id").or_else(|_| logical_op(p))?;
        if p["source_event_id"].is_string() {
            credible(&tx, source, sc)?;
        }
        let target = refid("memory", sc, key);
        let op = s(p, "action")?;
        let old: Option<(i64, bool, String, String)> = tx
            .query_row(
                "SELECT revision,forgotten,source,value FROM k_memory WHERE scope=? AND key=?",
                params![sc, key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let rev = old.as_ref().map_or(0, |v| v.0);
        ensure!(rev == exact(p, "expected_revision")?, "stale fact revision");
        let forgotten = old.as_ref().is_some_and(|v| v.1);
        ensure!(
            !forgotten || op == "restore",
            "forgotten key requires explicit restore"
        );
        ensure!(op != "restore" || forgotten, "key is not forgotten");
        ensure!(op != "forget" || old.is_some(), "key not found");
        let del = op == "forget";
        let category = if del { "fact" } else { s(p, "category")? };
        ensure!(
            matches!(category, "fact" | "rule" | "preference"),
            "invalid category"
        );
        let new = if del { "" } else { s(p, "value")? };
        if let Some((_, _, src, b)) = &old
            && !b.is_empty()
        {
            guard(
                &tx,
                sc,
                &target,
                src,
                b,
                if del { "forget" } else { "correct" },
                source,
            )?;
        }
        if op == "restore" {
            fence(&tx)?;
        }
        if del {
            tx.execute(
                "UPDATE k_guard SET kind='forget' WHERE scope=? AND target=?",
                params![sc, target],
            )?;
        }
        if !del {
            let stale: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM k_guard WHERE scope=? AND target=? AND source=?)",
                params![sc, target, source],
                |r| r.get(0),
            )?;
            ensure!(!stale, "rejected source; new evidence required");
            tx.execute(
                "UPDATE k_guard SET active=0 WHERE scope=? AND target=?",
                params![sc, target],
            )?;
        }
        tx.execute("INSERT INTO k_memory VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(scope,key) DO UPDATE SET category=excluded.category,value=excluded.value,revision=excluded.revision,source=excluded.source,updated=excluded.updated,forgotten=excluded.forgotten",params![sc,key,category,new,rev+1,source,now_ms(),del])?;
        let indexed = format!("{key}\n{new}");
        replace_index(&tx, "memory", &target, sc, (!del).then_some(&indexed))?;
        let out = receipt(
            &tx,
            p,
            json!({"source_ref":target,"revision":rev+1,"status":if del{"forgotten"}else{"saved"}}),
        )?;
        tx.commit()?;
        Ok(out)
    }
}
pub fn deletion_preview(c: &Connection, e: &str) -> Result<Value> {
    let read = |sql: &str| -> Result<Vec<Value>> {
        Ok(c.prepare(sql)?.query_map([e],|r|Ok(json!({"scope":r.get::<_,String>(0)?,"target":r.get::<_,String>(1)?,"revision":r.get::<_,i64>(2)?})))?.collect::<rusqlite::Result<_>>()?)
    };
    Ok(
        json!({"facts":read("SELECT scope,key,revision FROM k_memory WHERE source=? AND forgotten=0 ORDER BY scope,key")?,"sections":read("SELECT d.scope,s.doc||'#'||s.heading,s.revision FROM k_sections s JOIN k_docs d ON d.doc=s.doc WHERE source=? AND body<>'' ORDER BY d.scope,s.doc,s.heading")?,"external":"Host history, independent reports, backups and external files are not deleted."}),
    )
}
pub fn forget_event_derivatives(c: &Connection, e: &str) -> Result<()> {
    fence(c)?;
    c.execute("UPDATE k_receipts SET args=NULL WHERE source=?", [e])?;
    let mut rows =
        c.prepare("SELECT scope,key,value FROM k_memory WHERE source=? AND forgotten=0")?;
    for row in rows.query_map([e], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })? {
        let (sc, k, v) = row?;
        let target = refid("memory", &sc, &k);
        guard(c, &sc, &target, e, &v, "forget", e)?;
        replace_index(c, "memory", &target, &sc, None)?;
    }
    c.execute("UPDATE k_memory SET forgotten=1,value='',revision=revision+1,updated=?2 WHERE source=?1 AND forgotten=0",params![e,now_ms()])?;
    let mut rows=c.prepare("SELECT d.scope,s.doc,s.heading,s.body FROM k_sections s JOIN k_docs d ON d.doc=s.doc WHERE s.source=?")?;
    for r in rows.query_map([e], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })? {
        let (sc, doc, h, b) = r?;
        let target = refid("doc", &doc, &h);
        guard(c, &sc, &target, e, &b, "forget", e)?;
        replace_index(c, "doc", &target, &sc, None)?;
        c.execute(
            "DELETE FROM k_docs_op WHERE doc=? AND heading=?",
            params![doc, h],
        )?;
    }
    c.execute(
        "UPDATE k_sections SET body='',updated=?2 WHERE source=?1",
        params![e, now_ms()],
    )?;
    c.execute("UPDATE k_candidates SET payload='{}',signature=id,proposal=NULL,status='forgotten' WHERE report IN (SELECT id FROM reports WHERE source_event_id=?1) OR EXISTS (SELECT 1 FROM json_each(k_candidates.payload,'$.evidence') WHERE value=?1)",[e])?;
    Ok(())
}

// The owner's inspection of a guard exposes identifiers and revisions, never the rejected value.
fn guard_page(c: &Connection, p: &Value) -> Result<Value> {
    let sc = p["scope"].as_str();
    let limit = p["limit"].as_i64().unwrap_or(40);
    ensure!((1..=100).contains(&limit), "invalid limit");
    let mut q=c.prepare("SELECT g.rowid,g.scope,g.target,g.kind,g.reason_ref,coalesce(m.revision,s.revision,0) FROM k_guard g LEFT JOIN k_memory m ON m.scope=g.scope AND json_extract(g.target,'$[0]')='memory' AND m.key=json_extract(g.target,'$[2]') LEFT JOIN k_sections s ON json_extract(g.target,'$[0]')='doc' AND s.doc=json_extract(g.target,'$[1]') AND s.heading=json_extract(g.target,'$[2]') WHERE g.active AND (?1 IS NULL OR g.scope=?1) AND g.rowid<?2 ORDER BY g.rowid DESC LIMIT ?3")?;
    let mut rows = q.query(params![sc, p["cursor"].as_i64().unwrap_or(i64::MAX), limit])?;
    let mut items = vec![];
    let mut last = None;
    while let Some(r) = rows.next()? {
        let target: String = r.get(2)?;
        let addr: Value = serde_json::from_str(&target)?;
        last = Some(r.get::<_, i64>(0)?);
        let mut item = json!({"source_type":"guard","source_ref":target,"scope":r.get::<_,String>(1)?,"status":r.get::<_,String>(3)?,"reason_ref":r.get::<_,String>(4)?,"revision":r.get::<_,i64>(5)?});
        if addr[0] == "doc" {
            item["doc_ref"] = addr[1].clone();
            item["heading_key"] = addr[2].clone();
        } else {
            item["key"] = addr[2].clone();
        }
        items.push(item);
    }
    Ok(json!({"items":items,"cursor":if items.len()==limit as usize{last}else{None}}))
}
