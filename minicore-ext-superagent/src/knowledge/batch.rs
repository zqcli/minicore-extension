use super::*;
// A retry may transfer ownership without changing the Task revision. Its predecessor
// remains valid history, not a license to promote new knowledge.
struct ReportContext {
    scope: String,
    current: bool,
    contract: Value,
    project: Option<String>,
}
fn report_context(c: &Connection, report: &str) -> Result<ReportContext> {
    type ProjectBinding = (
        String,
        bool,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        bool,
    );
    let (scope, current, contract, task, task_project, item_project, item_task, item_task_project, event_task, event_project, has_item): ProjectBinding = c.query_row(
        "SELECT a.scope, r.kind!='progress' AND (r.task_id IS NULL OR (t.revision IS r.task_revision AND t.current_execution_id IS x.id AND t.status!='cancelled' AND t.scope=a.scope)),x.contract,r.task_id,t.project_id,i.project_id,i.target_task_id,it.project_id,e.task_id,et.project_id,i.id IS NOT NULL FROM reports r JOIN executions x ON r.execution_id=x.id JOIN assignments a ON a.id=x.assignment_id JOIN events e ON e.id=x.origin_event_id LEFT JOIN tasks t ON t.id=r.task_id LEFT JOIN event_items i ON i.id=x.item_id AND i.event_id=e.id LEFT JOIN tasks it ON it.id=i.target_task_id LEFT JOIN tasks et ON et.id=e.task_id WHERE r.id=?",
        [report], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?,r.get(9)?,r.get(10)?))
    )?;
    let project = if let Some(task) = task {
        ensure!(
            item_task.as_ref().is_none_or(|v| v == &task),
            "candidate task differs from originating item"
        );
        task_project
    } else if item_task.is_some() {
        item_task_project
    } else if has_item {
        item_project.clone()
    } else if event_task.is_some() {
        event_project
    } else {
        None
    };
    ensure!(
        item_project
            .as_ref()
            .is_none_or(|v| Some(v) == project.as_ref()),
        "candidate project differs from originating item"
    );
    Ok(ReportContext {
        scope,
        current,
        contract: serde_json::from_str(&contract)?,
        project,
    })
}
fn target_allowed(c: &Connection, ctx: &ReportContext, doc: &str) -> Result<()> {
    ensure!(
        markdown::safe_parts(doc)? == ctx.project.as_deref()
            && doc_index::document_scope(c, doc)? == ctx.scope,
        "candidate target differs from originating project/scope"
    );
    Ok(())
}
fn evidence(c: &Connection, report: &str, p: &Value, sc: &str) -> Result<()> {
    let ctx = report_context(c, report)?;
    ensure!(
        ctx.scope == sc && ctx.current,
        "report superseded or wrong scope"
    );
    ensure!(
        source::report_evidence_current(c, sc, report)?,
        "report no longer eligible"
    );
    let ev = p["evidence"]
        .as_array()
        .ok_or_else(|| anyhow!("evidence refs required"))?;
    ensure!(!ev.is_empty() && ev.len() <= 20, "invalid evidence count");
    for e in ev {
        let id = e
            .as_str()
            .ok_or_else(|| anyhow!("expected evidence reference"))?;
        if id == report {
            continue;
        }
        ensure!(
            ctx.contract["allowed_refs"]
                .as_array()
                .is_some_and(|v| v.iter().any(|e| e == id)),
            "evidence not entrusted to this execution"
        );
        let captured = source::capture_evidence(c, sc, &json!([id]))?;
        ensure!(
            captured.as_array().is_some_and(|a| a.len() == 1)
                && ctx.contract["evidence_snapshot"]
                    .as_array()
                    .is_some_and(|snapshot| captured
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(|v| snapshot.contains(v))),
            "evidence was forgotten, changed or not versioned"
        );
    }
    Ok(())
}
pub(super) fn evidence_for_target(
    c: &Connection,
    report: &str,
    p: &Value,
    sc: &str,
    doc: &str,
) -> Result<()> {
    target_allowed(c, &report_context(c, report)?, doc)?;
    evidence(c, report, p, sc)
}
pub fn record_candidates(c: &Connection, report: &str, candidates: &Value) -> Result<()> {
    let arr = candidates
        .as_array()
        .ok_or_else(|| anyhow!("expected candidates array"))?;
    ensure!(arr.len() <= 3, "too many candidates");
    if arr.is_empty() {
        return Ok(());
    }
    let ctx = report_context(c, report)?;
    let sc = &ctx.scope;
    if !ctx.current {
        return Ok(());
    }
    for submitted in arr {
        // The report identifier does not exist in the model's context until AFTER registration.
        // Resolve this relative evidence ref from the real newly inserted report, never caller identity.
        let mut candidate = submitted.clone();
        if let Some(refs) = candidate["evidence"].as_array_mut() {
            for r in refs {
                if *r == "this_report" {
                    *r = json!(report);
                }
            }
        }
        let p = &candidate;
        let k = s(p, "candidate_kind")?;
        ensure!(
            matches!(k, "add" | "update" | "deprecate" | "lesson" | "workflow"),
            "invalid candidate intent"
        );
        let doc = s(p, "doc_ref")?;
        let h = s(p, "heading_key")?;
        target_allowed(c, &ctx, doc)?;
        ensure!(
            p["scope"].as_str().is_none_or(|a| a == sc.as_str()),
            "candidate crosses scope"
        );
        s(p, "reason")?;
        s(p, "claim")?;
        evidence(c, report, p, sc)?;
        let target = refid("doc", doc, h);
        ensure!(
            !blocked(c, sc, &target, report, s(p, "claim")?, false)?,
            "candidate is guarded"
        );
        let base = json!({"candidate_kind":k,"reason":p["reason"],"claim":p["claim"],"evidence":p["evidence"],"applicability":p["applicability"]});
        ensure!(base.to_string().len() <= MAX_TEXT, "candidate too large");
        c.execute("INSERT OR IGNORE INTO k_candidates(id,report,scope,signature,doc,heading,payload,status) VALUES(?,?,?,?,?,?,?,'pending')",params![id(),report,sc,json!([doc,h,base]).to_string(),doc,h,base.to_string()])?;
    }
    Ok(())
}
pub fn maintenance_epoch(c: &Connection) -> Result<i64> {
    Ok(c.query_row(
        "SELECT epoch FROM k_maintenance_epoch WHERE id=1",
        [],
        |r| r.get(0),
    )?)
}
pub fn batch_context_current(c: &Connection, batch: &str) -> Result<bool> {
    Ok(c.query_row("SELECT EXISTS(SELECT 1 FROM k_maintenance_context WHERE batch=? AND epoch=(SELECT epoch FROM k_maintenance_epoch WHERE id=1))", [batch], |r| r.get(0))?)
}
pub fn maintenance_reuse_candidate(
    c: &Connection,
    batch: &str,
    agent: &str,
) -> Result<Option<(String, String, String)>> {
    // Only the latest successfully settled batch for the session, and never one whose
    // private history has been superseded by another domain or unknown attempt.
    Ok(c.query_row("SELECT b.session_id,b.turn_id,b.incarnation FROM k_batches b JOIN k_maintenance_context x ON x.batch=b.id JOIN k_maintenance_context n ON n.batch=?1 AND n.domain=x.domain AND n.epoch=x.epoch WHERE b.status='settled' AND b.agent_id=?2 AND b.session_id IS NOT NULL AND b.turn_id IS NOT NULL AND b.incarnation IS NOT NULL AND x.epoch=(SELECT epoch FROM k_maintenance_epoch WHERE id=1) AND NOT EXISTS(SELECT 1 FROM k_batches later WHERE later.session_id=b.session_id AND later.rowid>b.rowid) ORDER BY b.rowid DESC LIMIT 1", params![batch,agent], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?)
}
pub fn batch_eligible(c: &Connection) -> Result<bool> {
    Ok(c.query_row("SELECT NOT EXISTS(SELECT 1 FROM k_batches WHERE status IN ('prepared','active','settling')) AND EXISTS(SELECT 1 FROM k_candidates k JOIN reports r ON r.id=k.report JOIN executions x ON x.id=r.execution_id WHERE k.status='pending' AND x.execution_status='completed' AND (x.delivery_status='accepted' OR(x.dispatch_origin='root' AND x.delivery_status='not_applicable')))", [], |r| r.get(0))?)
}
pub fn next_batch(c: &mut Connection) -> Result<Option<Value>> {
    let tx = c.transaction()?;
    if !batch_eligible(&tx)? {
        return Ok(None);
    }
    let first: Option<(String,String,String)> = tx.query_row("SELECT k.id,k.scope,k.doc FROM k_candidates k JOIN reports r ON r.id=k.report JOIN executions x ON x.id=r.execution_id WHERE k.status='pending' AND x.execution_status='completed' AND (x.delivery_status='accepted' OR(x.dispatch_origin='root' AND x.delivery_status='not_applicable')) ORDER BY k.rowid LIMIT 1", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((first_id, sc, doc)) = first else {
        return Ok(None);
    };
    let project = match markdown::safe_parts(&doc) {
        Ok(p) => p,
        Err(_) => {
            tx.execute(
                "UPDATE k_candidates SET status='stale' WHERE id=?",
                [first_id],
            )?;
            tx.commit()?;
            return Ok(None);
        }
    };
    let domain = json!([sc, project]).to_string();
    let docs = if let Some(p) = project {
        ["PROJECT.md", "LESSONS.md", "WORKFLOWS.md"].map(|f| format!("projects/{p}/{f}"))
    } else {
        ["MEMORY.md", "LESSONS.md", "WORKFLOWS.md"].map(String::from)
    };
    let mut q=tx.prepare("SELECT k.id,k.report,k.payload,k.doc,k.heading FROM k_candidates k JOIN reports r ON r.id=k.report JOIN executions x ON x.id=r.execution_id WHERE k.scope=?1 AND k.doc IN (SELECT value FROM json_each(?2)) AND k.status='pending' AND x.execution_status='completed' AND (x.delivery_status='accepted' OR(x.dispatch_origin='root' AND x.delivery_status='not_applicable')) ORDER BY k.rowid LIMIT 8")?;
    let v = q
        .query_map(params![sc, json!(docs).to_string()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(q);
    let batch = id();
    let mut items = vec![];
    for (cid, report, p, doc, h) in v {
        let p: Value = serde_json::from_str(&p)?;
        if evidence_for_target(&tx, &report, &p, &sc, &doc).is_err()
            || blocked(
                &tx,
                &sc,
                &refid("doc", &doc, &h),
                &report,
                p["claim"].as_str().unwrap_or(""),
                false,
            )?
        {
            tx.execute("UPDATE k_candidates SET status='stale' WHERE id=?", [cid])?;
            continue;
        }
        items.push(json!({"candidate_id":cid,"report_id":report,"scope":sc,"doc_ref":doc,"heading_key":h,"proposal":p}));
    }
    if items.is_empty() {
        tx.commit()?;
        return Ok(None);
    }
    let epoch = maintenance_epoch(&tx)?;
    tx.execute(
        "INSERT INTO k_batches(id,scope,status) VALUES(?,?,'prepared')",
        params![batch, sc],
    )?;
    tx.execute(
        "INSERT INTO k_maintenance_context VALUES(?,?,?)",
        params![batch, domain, epoch],
    )?;
    for i in &items {
        tx.execute(
            "UPDATE k_candidates SET batch=?,status='claimed' WHERE id=?",
            params![batch, i["candidate_id"].as_str()],
        )?;
    }
    tx.commit()?;
    Ok(Some(
        json!({"batch_id":batch,"scope":sc,"domain":domain,"epoch":epoch,"candidates":items}),
    ))
}
pub fn bind_batch(
    c: &Connection,
    batch_id: &str,
    session_id: &str,
    agent_id: &str,
    incarnation: &str,
) -> Result<()> {
    ensure!(
        [session_id, agent_id, incarnation]
            .into_iter()
            .all(|s| !s.is_empty()),
        "verified identity required"
    );
    ensure!(
        batch_context_current(c, batch_id)?,
        "maintenance context superseded"
    );
    ensure!(c.execute("UPDATE k_batches SET session_id=?,agent_id=?,incarnation=?,status='active' WHERE id=? AND status='prepared'",params![session_id,agent_id,incarnation,batch_id])?==1,"batch not prepared");
    Ok(())
}
pub fn defer_batch(c: &Connection, batch_id: &str, reason: &str) -> Result<()> {
    let tx = c.unchecked_transaction()?;
    ensure!(tx.execute("UPDATE k_batches SET status='deferred',note=? WHERE id=? AND status IN ('active','prepared','settling')",params![reason,batch_id])?==1,"batch not active");
    tx.execute("UPDATE k_candidates SET proposal=NULL,status='deferred' WHERE batch=? AND status='claimed'",[batch_id])?;
    tx.commit()?;
    Ok(())
}
pub fn requeue_deferred(c: &Connection) -> Result<usize> {
    Ok(c.execute("UPDATE k_candidates SET batch=NULL,proposal=NULL,status='pending' WHERE status='deferred' AND batch IN (SELECT id FROM k_batches WHERE status='deferred')", [])?)
}
// A staged auto patch survives a crash only if its exact candidate still has
// current authorized evidence. An old-context patch may reconcile an already
// replaced file, but must never replace a file after the context changed.
pub(super) fn patch_recovery(c: &Connection, op: &str, doc: &str) -> Result<Option<(bool, bool)>> {
    let Some(cid) = op.strip_prefix("patch:") else {
        return Ok(None);
    };
    let row: Option<(String,String,String,String)> = c.query_row("SELECT report,scope,payload,batch FROM k_candidates WHERE id=? AND doc=? AND status='claimed'",params![cid,doc],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((report, sc, p, batch)) = row else {
        return Ok(Some((false, false)));
    };
    let p: Value = serde_json::from_str(&p)?;
    Ok(Some((
        evidence_for_target(c, &report, &p, &sc, doc).is_ok(),
        batch_context_current(c, &batch)?,
    )))
}
pub(super) fn propose(c: &Connection, ctx: &CallContext, p: &Value) -> Result<Value> {
    ensure!(
        ctx.role == Role::Maintenance,
        "maintenance session required"
    );
    let ids = p["candidate_refs"]
        .as_array()
        .ok_or_else(|| anyhow!("candidate refs required"))?;
    ensure!(!ids.is_empty() && ids.len() <= 8, "invalid candidate count");
    let change = s(p, "change")?;
    ensure!(
        matches!(
            change,
            "add" | "update" | "deprecate" | "reject" | "no-op" | "conflict"
        ),
        "invalid patch disposition"
    );
    s(p, "reason")?;
    if matches!(change, "add" | "update" | "deprecate") {
        s(p, "target_section")?;
        exact(p, "observed_revision")?;
        ensure!(
            p["observed_section"].is_null() || p["observed_section"].is_string(),
            "invalid observed section"
        );
    }
    let tx = c.unchecked_transaction()?;
    let batch:String=tx.query_row("SELECT id FROM k_batches WHERE status='active' AND session_id=? AND agent_id=? AND incarnation=? AND scope=? AND (turn_id IS NULL OR turn_id=?)",params![ctx.session_id,ctx.agent_id,ctx.host_incarnation,ctx.scope,ctx.turn_id],|r|r.get(0))?;
    ensure!(
        batch_context_current(&tx, &batch)?,
        "maintenance context superseded"
    );
    for key in ids {
        let cid = key
            .as_str()
            .ok_or_else(|| anyhow!("invalid candidate id"))?;
        let (report,doc,h,record,prior):(String,String,String,String,Option<String>)=tx.query_row("SELECT report,doc,heading,payload,proposal FROM k_candidates WHERE id=? AND batch=? AND scope=? AND status='claimed'",params![cid,batch,ctx.scope],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        let orig: Value = serde_json::from_str(&record)?;
        evidence_for_target(&tx, &report, &orig, &ctx.scope, &doc)?;
        ensure!(
            p["doc_ref"] == doc && p["heading_key"] == h && scope(p)? == ctx.scope,
            "target differs from allowed candidate"
        );
        let p_ev = p["evidence"]
            .as_array()
            .ok_or_else(|| anyhow!("evidence required"))?;
        ensure!(
            !p_ev.is_empty()
                && p_ev
                    .iter()
                    .all(|e| orig["evidence"].as_array().is_some_and(|v| v.contains(e))),
            "patch evidence not in entrusted candidate"
        );
        let data=json!({"change":change,"target_section":p["target_section"],"observed_section":p["observed_section"],"observed_revision":p["observed_revision"],"reason":p["reason"],"evidence":p["evidence"]}).to_string();
        ensure!(
            data.len() <= MAX_TEXT && prior.as_deref().is_none_or(|v| v == data),
            "proposal conflict or too large"
        );
        tx.execute(
            "UPDATE k_candidates SET proposal=? WHERE id=?",
            params![data, cid],
        )?;
    }
    tx.execute(
        "UPDATE k_batches SET turn_id=? WHERE id=?",
        params![ctx.turn_id, batch],
    )?;
    tx.commit()?;
    Ok(json!({"status":"proposed","authority_changed":false,"batch_id":batch}))
}
impl Knowledge {
    pub fn settle_batch(
        &self,
        store: &mut Store,
        batch: &str,
        session: &str,
        turn: &str,
        succeeded: bool,
    ) -> Result<Value> {
        let c = &store.conn;
        let (sc, state, real_turn): (String, String, Option<String>) = c.query_row(
            "SELECT scope,status,turn_id FROM k_batches WHERE id=? AND session_id=?",
            params![batch, session],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        ensure!(
            matches!(state.as_str(), "settling" | "active" | "settled")
                && real_turn.as_deref().is_none_or(|v| v == turn),
            "turn/batch mismatch"
        );
        if state == "settled" {
            return Ok(json!({"status":"settled"}));
        }
        if !succeeded {
            defer_batch(c, batch, "actual turn failed")?;
            return Ok(json!({"status":"deferred"}));
        }
        if !batch_context_current(c, batch)? {
            defer_batch(c, batch, "maintenance context superseded")?;
            return Ok(json!({"status":"deferred","reason":"maintenance context superseded"}));
        }
        c.execute("UPDATE k_batches SET status='settling' WHERE id=?", [batch])?;
        let mut q=c.prepare("SELECT id,report,doc,heading,payload,proposal FROM k_candidates WHERE batch=? AND status='claimed' ORDER BY rowid")?;
        let rows = q
            .query_map([batch], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, Option<String>>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(q);
        for (cid, r, doc, h, raw, proposal) in rows {
            let orig: Value = serde_json::from_str(&raw)?;
            if !batch_context_current(c, batch)? {
                defer_batch(c, batch, "maintenance context superseded")?;
                return Ok(json!({"status":"deferred","reason":"maintenance context superseded"}));
            }
            let disposition = if evidence_for_target(c, &r, &orig, &sc, &doc).is_err() {
                "stale".into()
            } else if let Some(p) = proposal {
                let v: Value = serde_json::from_str(&p)?;
                match s(&v, "change")? {
                    "reject" | "no-op" | "conflict" => v["change"].as_str().unwrap().to_owned(),
                    "deprecate" => "review_required".into(),
                    _ if orig["candidate_kind"] == "workflow"
                        || doc.ends_with("WORKFLOWS.md")
                        || orig["candidate_kind"] == "deprecate" =>
                    {
                        "review_required".into()
                    }
                    _ => {
                        let op = json!({"action":"doc_put","doc_ref":doc,"heading_key":h,"scope":sc,"reason":v["reason"],"value":v["target_section"],"observed_section":v["observed_section"],"expected_revision":v["observed_revision"],"source_event_id":r,"operation_id":format!("patch:{cid}")});
                        match self.mutate_doc(c, &op, true) {
                            Ok(v) => v["status"].as_str().unwrap_or("unknown").to_owned(),
                            Err(e) => format!("deferred: {e}"),
                        }
                    }
                }
            } else {
                "no_proposal".into()
            };
            c.execute(
                "UPDATE k_candidates SET status=? WHERE id=?",
                params![disposition, cid],
            )?;
        }
        c.execute("UPDATE k_batches SET status='settled' WHERE id=?", [batch])?;
        Ok(json!({"status":"settled","batch_id":batch}))
    }
}
