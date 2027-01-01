use super::*;
use dispatch::{applicable, bound, pending_followup};

fn is_terminal(x: &Value) -> bool {
    x["dispatch_status"] == "accepted"
        && matches!(
            opt(x, "execution_status"),
            Some("completed" | "failed" | "cancelled" | "not_executed")
        )
}
fn final_slot_used(c: Db<'_>, x: &Value) -> Result<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM operations WHERE logical_key=?)",
        [key(&[
            "publish",
            s(x, "origin_event_id")?,
            opt(x, "item_id").unwrap_or(""),
            "answer",
            "",
        ])],
        |r| r.get(0),
    )?)
}
// A report is a business record, not authority to publish. A completed Host
// execution with a missing/unusable report is still an honest terminal status.
fn terminal_report(c: Db<'_>, x: &Value) -> Result<Option<Value>> {
    let k = match opt(x, "execution_status") {
        Some("completed") => "kind IN ('ready','helper_result')",
        Some("failed") => "kind='failed'",
        Some("not_executed" | "cancelled") if x["dispatch_origin"] == "command" => "kind='failed'",
        _ => return Ok(None),
    };
    let sql = format!(
        "SELECT * FROM reports WHERE execution_id=?1 AND source_event_id=?2 AND task_id IS ?3 AND task_revision IS ?4 AND {k} ORDER BY rowid DESC LIMIT 1"
    );
    Ok(jsonrows(
        c,
        &sql,
        params![
            s(x, "id")?,
            s(x, "origin_event_id")?,
            opt(x, "task_id"),
            x["task_revision"].as_i64()
        ],
    )?
    .pop())
}
fn usable_report(c: Db<'_>, x: &Value) -> Result<Option<Value>> {
    let Some(r) = terminal_report(c, x)? else {
        return Ok(None);
    };
    let contract: Value = serde_json::from_str(s(x, "contract")?)?;
    if crate::knowledge::report_evidence_current(c, s(&contract, "scope")?, s(&r, "id")?)? {
        Ok(Some(r))
    } else {
        Ok(None)
    }
}
// No result summary or native completion preview is injected into a claimed
// Router event. Old queued rows are projected through the same live check.
pub(super) fn live_trigger(c: Db<'_>, e: &Value) -> Result<Option<Value>> {
    let Some(xid) = opt(e, "execution_id") else {
        return Ok(None);
    };
    let Some(x) = jsonrows(c, "SELECT * FROM executions WHERE id=?", [xid])?.pop() else {
        return Ok(None);
    };
    if opt(e, "reply_to") != opt(&x, "origin_event_id")
        || opt(e, "item_id") != opt(&x, "item_id")
        || opt(e, "task_id") != opt(&x, "task_id")
        || !is_terminal(&x)
        || !applicable(c, &x)?
        || final_slot_used(c, &x)?
    {
        return Ok(None);
    }
    Ok(Some(x))
}
pub(super) fn trigger_payload(c: Db<'_>, x: &Value) -> Result<Value> {
    let r = usable_report(c, x)?;
    Ok(
        json!({"execution_id":x["id"],"report_id":r.as_ref().and_then(|r|opt(r,"id")),"execution_status":x["execution_status"],"delivery_status":x["delivery_status"],"report_available":r.is_some()}),
    )
}
// Both the deterministic result card and Router answer revalidate the same
// terminal execution and the exact current, usable Report at the publish gate.
pub(super) fn final_binding(
    c: Db<'_>,
    xid: &str,
    origin: &str,
    item: Option<&str>,
    task: Option<&str>,
    report: Option<&str>,
) -> Result<()> {
    let x = one(c, "SELECT * FROM executions WHERE id=?", [xid])?;
    ensure!(
        opt(&x, "origin_event_id") == Some(origin)
            && opt(&x, "item_id") == item
            && opt(&x, "task_id") == task
            && is_terminal(&x)
            && applicable(c, &x)?,
        "terminal execution no longer current"
    );
    ensure!(
        !pending_followup(c, xid)?,
        "newer linked user request awaits routing"
    );
    let r = usable_report(c, &x)?;
    ensure!(
        r.as_ref().and_then(|r| opt(r, "id")) == report,
        "report no longer current or available"
    );
    Ok(())
}
pub(super) fn report(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    fields(
        p,
        "kind summary evidence evidence_refs next_step waiting_for user_facing_answer result_ref knowledge_candidates outcome",
    )?;
    let x = bound(c, ctx)?;
    let kind = s(p, "kind")?;
    if ctx.role == Role::Worker {
        enum_in(kind, "progress paused ready failed")?;
    } else {
        enum_in(kind, "helper_result")?;
    }
    let evidence = p
        .get("evidence")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("evidence array required"))?;
    ensure!(evidence.len() <= 20, "too many evidence refs");
    if let Some(refs) = p.get("evidence_refs") {
        ensure!(
            refs.as_array().is_some_and(|a| a.len() <= 8
                && a.iter().all(|v| v.as_object().is_some_and(|m| m
                    .keys()
                    .all(|k| matches!(k.as_str(), "source_ref" | "revision" | "history")))
                    && v["source_ref"].is_string()
                    && v.get("revision").is_none_or(Value::is_i64)
                    && v.get("history").is_none_or(Value::is_boolean))),
            "invalid versioned report evidence refs"
        );
    }
    if kind == "ready" {
        ensure!(!evidence.is_empty(), "ready report requires evidence");
    }
    let contract: Value = serde_json::from_str(s(&x, "contract")?)?;
    if p.get("user_facing_answer").is_some() {
        ensure!(
            kind == "helper_result" && contract["mode"] == "user_facing_result",
            "not a user-facing contract"
        );
    }
    let xid = s(&x, "id")?;
    let eid = s(&x, "origin_event_id")?;
    let tid = opt(&x, "task_id");
    let rid = id();
    let ts = now_ms();
    if let Some(outcome) = opt(p, "outcome") {
        enum_in(outcome, "unchanged changed")?;
        ensure!(
            matches!(kind, "helper_result" | "ready"),
            "outcome requires a completed check"
        );
        one(
            c,
            "SELECT 1 FROM events e JOIN tasks t ON e.task_id=t.id WHERE e.id=? AND e.kind IN('scheduled','schedule_execute','external_execute') AND t.kind='ongoing'",
            [eid],
        )?;
    }
    let payload = without(p, &["knowledge_candidates"]);
    let prev = jsonrows(
        c,
        "SELECT id,details FROM reports WHERE execution_id=? AND turn_id=? AND report_call_id=?",
        params![xid, ctx.turn_id, ctx.tool_call_id],
    )?
    .pop();
    if let Some(record) = prev {
        ensure!(
            serde_json::from_str::<Value>(s(&record, "details")?)? == payload,
            "report identity conflict"
        );
        return Ok(json!({"report_id":record["id"],"execution_id":xid,"recorded":true}));
    }
    c.execute(
        "INSERT INTO reports VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        params![
            rid,
            tid,
            xid,
            x["task_revision"].as_i64(),
            eid,
            kind,
            s(p, "summary")?,
            p["evidence"].to_string(),
            payload.to_string(),
            ts,
            ctx.turn_id,
            ctx.tool_call_id
        ],
    )?;
    if applicable(c, &x)? {
        if kind == "ready" {
            c.execute("UPDATE tasks SET candidate_report_id=?,status=CASE WHEN kind='deliverable' THEN 'review' ELSE status END,updated_at=? WHERE id=? AND current_execution_id=?",params![rid,ts,tid,xid])?;
        }
        if let Some(candidates) = p.get("knowledge_candidates")
            && candidates.as_array().is_some_and(|a| !a.is_empty())
        {
            crate::knowledge::record_candidates(c, &rid, candidates)?;
        }
        maybe_deliver(c, &x)?;
    }
    Ok(json!({"report_id":rid,"execution_id":xid,"recorded":true}))
}
fn enqueue_result(c: Db<'_>, x: &Value) -> Result<()> {
    let xid = s(x, "id")?;
    let payload = trigger_payload(c, x)?;
    c.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,source_key,external_event_id,visibility_scope,received_at,reply_to,item_id,task_id,execution_id,report_id,priority,state) SELECT ?1,thread_id,'internal','trigger_result','执行结果待检查，请按实际来源与报告核对后处理',?2,'execution_result',?3,'owner',?4,id,?5,?6,?3,?7,2,'pending' FROM events WHERE id=?8 ON CONFLICT(source_key,external_event_id) WHERE external_event_id IS NOT NULL DO UPDATE SET report_id=excluded.report_id,payload=excluded.payload WHERE events.state='pending'",params![id(),payload.to_string(),xid,now_ms(),opt(x,"item_id"),opt(x,"task_id"),opt(&payload,"report_id"),s(x,"origin_event_id")?])?;
    Ok(())
}
fn settle_result_event(c: Db<'_>, xid: &str) -> Result<()> {
    c.execute("UPDATE events SET state='handled' WHERE source_key='execution_result' AND external_event_id=? AND state IN('pending','claimed')",[xid])?;
    Ok(())
}
fn direct_citations(
    c: Db<'_>,
    contract: &Value,
    details: &Value,
    report: &Value,
) -> Result<Option<Value>> {
    if contract["expected_result_type"] != "text" {
        return Ok(None);
    }
    let Some(refs) = details["evidence_refs"].as_array() else {
        return Ok(None);
    };
    let Some(actual) = details["evidence"].as_array() else {
        return Ok(None);
    };
    let Some(captured) = contract["evidence_snapshot"].as_array() else {
        return Ok(None);
    };
    if refs.is_empty() || refs.len() != actual.len() {
        return Ok(None);
    }
    let allowed = contract["allowed_refs"].as_array();
    if !allowed.is_some_and(|a| {
        a.iter().all(|r| {
            r.as_str().is_some_and(|r| {
                let r = r
                    .strip_prefix("event:")
                    .or_else(|| r.strip_prefix("report:"))
                    .unwrap_or(r);
                captured.iter().any(|ref_| ref_["source_ref"] == r)
            })
        })
    }) || !crate::knowledge::evidence_current(
        c,
        s(contract, "scope")?,
        &contract["evidence_snapshot"],
    )? {
        return Ok(None);
    }
    let mut ids = std::collections::BTreeSet::new();
    for cited in refs {
        let Some(source) = opt(cited, "source_ref") else {
            return Ok(None);
        };
        if !ids.insert(source)
            || !captured.contains(cited)
            || !actual.iter().any(|r| r.as_str() == Some(source))
        {
            return Ok(None);
        }
    }
    // An exact match to the frozen versioned authorization is required. Only
    // currently valid static evidence may bypass Router's file-aware checker.
    if !crate::knowledge::evidence_current(c, s(contract, "scope")?, &details["evidence_refs"])?
        || !crate::knowledge::report_evidence_current(c, s(contract, "scope")?, s(report, "id")?)?
    {
        return Ok(None);
    }
    Ok(Some(details["evidence_refs"].clone()))
}
pub(super) fn maybe_deliver(c: Db<'_>, x: &Value) -> Result<()> {
    let xid = s(x, "id")?;
    if !is_terminal(x) {
        return Ok(());
    }
    if !applicable(c, x)? || final_slot_used(c, x)? {
        return settle_result_event(c, xid);
    }
    // Execution can finish before Host has settled delivery of its native
    // result. Wait for that existing lifecycle event instead of waking the
    // Router (or publishing a card) on a transient pending snapshot.
    if x["delivery_status"] == "pending" {
        return Ok(());
    }
    let origin = s(x, "origin_event_id")?;
    let iid = opt(x, "item_id");
    let contract: Value = serde_json::from_str(s(x, "contract")?)?;
    let tid = opt(x, "task_id");
    if matches!(opt(x, "dispatch_origin"), Some("root" | "command")) {
        c.execute("UPDATE schedules SET last_checked_at=?,last_outcome=? WHERE (id,epoch)=(SELECT json_extract(payload,'$.schedule_id'),json_extract(payload,'$.epoch') FROM events WHERE id=? AND kind='schedule_execute')",params![now_ms(),s(x,"execution_status")?,origin])?;
        triggers::outcome(c, origin, s(x, "execution_status")?)?;
    }
    let Some(report) = usable_report(c, x)? else {
        return enqueue_result(c, x);
    };
    let rid = s(&report, "id")?;
    let details: Value = serde_json::from_str(s(&report, "details")?)?;
    if let Some(outcome) = opt(&details, "outcome")
        && x["execution_status"] == "completed"
        && (x["delivery_status"] == "accepted"
            || x["dispatch_origin"] == "root" && x["delivery_status"] == "not_applicable")
    {
        c.execute("UPDATE schedules SET last_checked_at=?,last_outcome=? WHERE task_id=? AND (id,epoch)=(SELECT json_extract(payload,'$.schedule_id'),json_extract(payload,'$.epoch') FROM events WHERE id=? AND kind IN('scheduled','schedule_execute'))",params![now_ms(),outcome,tid,origin])?;
        triggers::outcome(c, origin, outcome)?;
        if outcome == "unchanged" {
            return settle_result_event(c, xid);
        }
    }
    if pending_followup(c, xid)? {
        return enqueue_result(c, x);
    }
    let mut refs = None;
    let text = match (s(&contract, "mode")?, s(&report, "kind")?) {
        ("user_facing_result", "helper_result")
            if x["execution_status"] == "completed" && x["delivery_status"] == "accepted" =>
        {
            refs = direct_citations(c, &contract, &details, &report)?;
            refs.as_ref()
                .and_then(|_| opt(&details, "user_facing_answer"))
                .filter(|t| !t.trim().is_empty())
                .map(str::to_owned)
        }
        ("result_card", "ready") if x["execution_status"] == "completed" => {
            Some(format!("Report ready for review: {rid}"))
        }
        ("result_card", "failed") if x["execution_status"] == "failed" => {
            Some(format!("Execution failed. See report {rid}."))
        }
        _ => None,
    };
    if let Some(text) = text {
        let scope = s(&contract, "scope")?;
        let citations = refs
            .as_ref()
            .map(|r| chat::CitationCheck::Executor { scope, refs: r });
        chat::publish(
            c,
            chat::Publication {
                origin,
                item: iid,
                kind: if citations.is_some() {
                    "answer"
                } else {
                    "result_card"
                },
                target: None,
                choices: &[],
                text: &text,
                task: tid,
                exec: Some(xid),
                report: Some(rid),
                citations,
            },
        )?;
        settle_result_event(c, xid)?;
    } else {
        enqueue_result(c, x)?;
    }
    Ok(())
}

impl Store {
    pub(crate) fn command_started(&mut self, xid: &str) -> Result<()> {
        let c = self.conn.transaction()?;
        ensure!(c.execute("UPDATE executions SET dispatch_status='accepted',execution_status='running',delivery_status='not_applicable' WHERE id=? AND dispatch_origin='command' AND native_operation_id IS NOT NULL AND dispatch_status='prepared'",[xid])?==1,"command reservation changed");
        c.execute("UPDATE assignments SET state='active',updated_at=? WHERE id=(SELECT assignment_id FROM executions WHERE id=?)",params![now_ms(),xid])?;
        set_command_task(&c, xid)?;
        c.commit()?;
        Ok(())
    }
    /// Only the locally owned command runner calls this, never a model tool.
    pub(crate) fn command_settled(
        &mut self,
        xid: &str,
        status: &str,
        details: &Value,
    ) -> Result<()> {
        enum_in(status, "completed failed cancelled not_executed")?;
        let c = self.conn.transaction()?;
        let x = one(
            &c,
            "SELECT * FROM executions WHERE id=? AND dispatch_origin='command' AND native_operation_id IS NOT NULL",
            [xid],
        )?;
        if is_terminal(&x) {
            return Ok(());
        }
        ensure!(
            matches!(opt(&x, "dispatch_status"), Some("prepared" | "accepted")),
            "command execution already uncertain"
        );
        let ts = now_ms();
        let rid = id();
        let kind = if status == "completed" {
            "ready"
        } else {
            "failed"
        };
        let summary = format!(
            "Registered command {status} (exit code {})",
            details["exit_code"]
        );
        c.execute("UPDATE executions SET dispatch_status='accepted',execution_status=?2,delivery_status='not_applicable',settled_at=?3 WHERE id=?1",params![xid,status,ts])?;
        c.execute(
            "UPDATE assignments SET state='ended',updated_at=? WHERE id=?",
            (ts, s(&x, "assignment_id")?),
        )?;
        set_command_task(&c, xid)?;
        c.execute("INSERT INTO reports(id,task_id,execution_id,task_revision,source_event_id,kind,summary,evidence,details,created_at) VALUES(?,?,?,?,?,?,?,'[]',?,?)",params![rid,opt(&x,"task_id"),xid,x["task_revision"].as_i64(),s(&x,"origin_event_id")?,kind,summary,details.to_string(),ts])?;
        let updated = one(&c, "SELECT * FROM executions WHERE id=?", [xid])?;
        if applicable(&c, &updated)? && kind == "ready" {
            c.execute("UPDATE tasks SET candidate_report_id=?,status=CASE WHEN kind='deliverable' THEN 'review' ELSE status END,updated_at=? WHERE current_execution_id=?",params![rid,ts,xid])?;
        }
        maybe_deliver(&c, &updated)?;
        tasks::settle_monitoring(&c, opt(&x, "task_id"))?;
        c.commit()?;
        Ok(())
    }
}
fn set_command_task(c: Db<'_>, xid: &str) -> Result<()> {
    c.execute("UPDATE tasks SET current_execution_id=?1,candidate_report_id=CASE WHEN current_execution_id IS ?1 THEN candidate_report_id ELSE NULL END,status=CASE WHEN current_execution_id IS ?1 THEN status ELSE 'in_progress' END,updated_at=?2 WHERE id=(SELECT task_id FROM executions WHERE id=?1) AND revision=(SELECT task_revision FROM executions WHERE id=?1) AND status NOT IN('done','cancelled') AND (current_execution_id IS NULL OR (SELECT rowid FROM executions WHERE id=current_execution_id)<=(SELECT rowid FROM executions WHERE id=?1))",params![xid,now_ms()])?;
    Ok(())
}
