//! Join native receipts to an already authorized origin, never to model-supplied IDs.
use super::*;
use rusqlite::{Connection, OptionalExtension, params};
pub(super) fn init(c: &Connection, host: &str, router: &str, session: &str) -> Result<()> {
    c.execute_batch("CREATE TABLE IF NOT EXISTS sa_host_binding(id INTEGER PRIMARY KEY CHECK(id=1),host TEXT NOT NULL,router TEXT NOT NULL,session TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS sa_host_effects(slot TEXT PRIMARY KEY,native_id TEXT NOT NULL,status TEXT NOT NULL,receipt TEXT);")?;
    c.execute(
        "INSERT INTO sa_host_binding VALUES(1,?1,?2,?3) ON CONFLICT(id) DO NOTHING",
        params![host, router, session],
    )?;
    ensure!(
        c.query_row(
            "SELECT host=?1 AND router=?2 AND session=?3 FROM sa_host_binding",
            params![host, router, session],
            |r| r.get::<_, bool>(0)
        )?,
        "database belongs to another Host or Router session"
    );
    Ok(())
}
pub(super) fn effect(c: &Connection, slot: &str) -> Result<Option<Value>> {
    c.query_row("SELECT native_id,status,receipt FROM sa_host_effects WHERE slot=?1",[slot],|r|Ok(json!({"id":r.get::<_,String>(0)?,"status":r.get::<_,String>(1)?,"receipt":r.get::<_,Option<String>>(2)?}))).optional().map_err(Into::into)
}
pub(super) fn reserve(c: &Connection, slot: &str, id: &str) -> Result<bool> {
    Ok(c.execute("INSERT INTO sa_host_effects(slot,native_id,status) VALUES(?,?,'unknown') ON CONFLICT(slot) DO NOTHING",params![slot,id])?==1)
}
pub(super) fn settle(c: &Connection, slot: &str, id: &str, receipt: &Value) -> Result<()> {
    ensure!(c.execute("UPDATE sa_host_effects SET status='accepted',receipt=?3 WHERE slot=?1 AND native_id=?2",params![slot,id,receipt.to_string()])?==1,"effect changed");
    Ok(())
}
pub(super) fn active(c: &Connection, host: &str, inc: &str, sid: &str) -> Result<Value> {
    let mut stmt=c.prepare("SELECT a.kind,a.scope,a.agent_id,e.task_message_id,e.id,e.task_id,e.execution_turn_id,e.origin_event_id,e.contract FROM executions e JOIN assignments a ON a.id=e.assignment_id LEFT JOIN tasks t ON t.id=e.task_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.target_session_id=?3 AND e.execution_status IN('queued','running') AND e.task_message_id IS NOT NULL AND a.state='active' AND(e.task_id IS NULL OR(t.revision=e.task_revision AND t.current_execution_id=e.id)) LIMIT 2")?;
    let rows=stmt.query_map(params![host,inc,sid],|r|Ok(json!({"kind":r.get::<_,String>(0)?,"scope":r.get::<_,String>(1)?,"agent":r.get::<_,String>(2)?,"task_message_id":r.get::<_,String>(3)?,"id":r.get::<_,String>(4)?,"task_id":r.get::<_,Option<String>>(5)?,"turn_id":r.get::<_,Option<String>>(6)?,"origin":r.get::<_,String>(7)?,"contract":r.get::<_,String>(8)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
    ensure!(rows.len() == 1, "no unique active execution for session");
    Ok(rows[0].clone())
}
pub(super) fn bind_expected(
    store: &mut Store,
    eid: &str,
    agent: &str,
    target: Option<&str>,
    workspace: Option<&str>,
    policy: &Value,
) -> Result<String> {
    let tx = store.conn.transaction()?;
    Store::check_prepared_tx(&tx, eid)?;
    let (aid,old,old_target,contract):(String,Option<String>,Option<String>,String)=tx.query_row("SELECT a.id,a.agent_id,e.target_session_id,e.contract FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.id=?1 AND e.dispatch_status='prepared'",[eid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    ensure!(
        old.as_deref().is_none_or(|old| old == agent)
            && old_target.as_deref().is_none_or(|old| Some(old) == target),
        "prepared target changed"
    );
    if let Some(target) = target {
        let assigned:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.id!=?1 AND x.target_session_id=?2 AND x.execution_status IN ('queued','running','unknown') AND x.dispatch_status!='rejected' AND a.state!='retired' AND (x.native_call_id IS NOT NULL OR a.state='pending'))",params![eid,target],|r|r.get(0))?;
        ensure!(!assigned, "persistent Worker already assigned");
    }
    let mut contract: Value = serde_json::from_str(&contract)?;
    if let Some(w) = workspace {
        if let Some(expected) = contract["workspace"].as_str() {
            ensure!(expected == w, "workspace differs from authorized scope")
        }
        contract["workspace"] = json!(w);
    }
    let task = if let Some(task) = contract["task_id"].as_str() {
        tx.query_row("SELECT goal,constraints,acceptance FROM tasks WHERE id=?1 AND revision=?2",params![task,contract["task_revision"].as_i64()],|r|Ok(json!({"goal":r.get::<_,String>(0)?,"constraints":r.get::<_,String>(1)?,"acceptance":r.get::<_,String>(2)?})))?
    } else {
        Value::Null
    };
    let brief=json!({"instruction":contract["brief"],"origin_event_id":contract["origin_event_id"],"item_id":contract["item_id"],"task_id":contract["task_id"],"task_revision":contract["task_revision"],"task":task,"scope":contract["scope"],"allowed_evidence_refs":contract["allowed_refs"],"expected_result_type":contract["expected_result_type"],"memory_mutation":contract["memory_mutation"],"delivery_mode":contract["mode"],"workspace":workspace,"tools":policy["tools"],"approval":policy["approval"]}).to_string();
    ensure!(
        brief.len() <= 65536,
        "scoped execution brief too large; reduce the task or brief"
    );
    contract["native_brief"] = json!(brief);
    contract["native_policy"] = policy.clone();
    tx.execute("UPDATE assignments SET agent_id=?2,host_session_id=coalesce(host_session_id,?3),workspace=coalesce(workspace,?4) WHERE id=?1",params![aid,agent,target,workspace])?;
    tx.execute("UPDATE executions SET target_session_id=coalesce(target_session_id,?2),contract=?3 WHERE id=?1",params![eid,target,contract.to_string()])?;
    tx.commit()?;
    Ok(brief)
}
pub(super) fn gate_native(
    store: &mut Store,
    c: &CallContext,
    args: &Value,
    workspace: Option<&str>,
    policy: &Value,
) -> Result<()> {
    let is_worker = args["action"] == "delegate";
    let is_helper = args["action"] == "create";
    ensure!(is_helper || is_worker, "unsupported native dispatch");
    let tx = store.conn.transaction()?;
    let mut stmt=tx.prepare("SELECT e.id,e.contract,a.agent_id,e.target_session_id,e.native_call_id,a.kind FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.router_session_id=?3 AND e.router_turn_id=?4 AND e.dispatch_status='prepared'")?;
    type R = (
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        String,
    );
    let mut matches = Vec::new();
    for row in stmt.query_map(
        params![c.host_id, c.host_incarnation, c.session_id, c.turn_id],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )? {
        let (eid, raw, agent, target, bound, kind): R = row?;
        let plan: Value = serde_json::from_str(&raw)?;
        let Some(agent) = agent else { continue };
        if plan["native_policy"] != *policy || plan["native_brief"].as_str().is_none() {
            continue;
        }
        let expected = if kind == "helper" && is_helper {
            if args.get("workspace").is_some()
                && args["workspace"].as_str() != plan["workspace"].as_str()
            {
                continue;
            }
            if args.get("workspace").is_none() && plan["workspace"].as_str() != workspace {
                continue;
            }
            let mut v = json!({"action":"create","agent":agent,"alias":plan["alias"],"mode":"memory","allow_delegation":false,"text":plan["native_brief"]});
            if let Some(x) = args.get("workspace") {
                v["workspace"] = x.clone()
            }
            v
        } else if kind == "worker" && is_worker && target.is_some() {
            json!({"action":"delegate","target":target,"text":plan["native_brief"]})
        } else {
            continue;
        };
        if expected == *args && bound.as_deref().is_none_or(|x| x == c.tool_call_id) {
            matches.push(eid)
        }
    }
    drop(stmt);
    ensure!(
        matches.len() == 1,
        "native call does not match one current prepared execution"
    );
    Store::check_prepared_tx(&tx, &matches[0])?;
    let current:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM executions x JOIN events ev ON ev.id=x.origin_event_id WHERE x.id=?1 AND ev.state='claimed' AND ev.claim_host=?2 AND ev.claim_session=?3 AND ev.claim_turn=?4)",params![matches[0],c.host_incarnation,c.session_id,c.turn_id],|r|r.get(0))?;
    ensure!(current, "origin no longer owned by this Router turn");
    if let Some(root) = policy["write_root"].as_str() {
        check_write_slot(&tx, &matches[0], root)?;
    }

    tx.execute(
        "UPDATE executions SET native_call_id=?2 WHERE id=?1",
        params![matches[0], c.tool_call_id],
    )?;
    tx.commit()?;
    Ok(())
}
pub(super) fn merge(
    store: &mut Store,
    host: &str,
    inc: &str,
    router: &str,
    sid: &str,
    snap: &Value,
) -> Result<()> {
    ensure!(
        snap["host_id"] == host && snap["host_incarnation"] == inc,
        "foreign delegation snapshot"
    );
    if snap["caller"]["session_id"] != sid || snap["caller"]["agent_id"] != router {
        return Ok(());
    }
    let origin = &snap["origin"];
    let target = &snap["target"];
    let eid:Option<String>=store.conn.query_row("SELECT e.id FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.router_session_id=?3 AND e.router_turn_id=?4 AND e.native_call_id=?5 AND a.agent_id=?6 AND a.state!='retired' AND (e.target_session_id IS NULL OR e.target_session_id=?7) AND (e.task_message_id IS NULL OR e.task_message_id=?8)",
      params![host,inc,sid,field(origin,"turn_id")?,field(origin,"tool_call_id")?,field(target,"agent_id")?,field(target,"session_id")?,field(snap,"task_message_id")?],|r|r.get(0)).optional()?;
    if let Some(eid) = eid {
        store.record_delegation(&json!({"execution_id":eid,"host_id":host,"host_incarnation":inc,"target_session_id":target["session_id"],"task_message_id":snap["task_message_id"],"execution_turn_id":snap["execution"]["turn_id"],"host_revision":snap["revision"],"execution_status":snap["execution"]["status"],"delivery_status":snap["delivery"]["status"],"native_result_preview":snap["result_preview"]}))?;
    }
    Ok(())
}

pub(super) fn peers(own: &Value, other: &Value) -> bool {
    if own["scope"].as_str().is_none() || own["scope"] != other["scope"] {
        return false;
    }
    if (!own["task_id"].is_null() && own["task_id"] == other["task_id"])
        || (own["origin"].as_str().is_some() && own["origin"] == other["origin"])
    {
        return true;
    }
    let refs = |v: &Value| {
        v["contract"]
            .as_str()
            .and_then(|x| serde_json::from_str::<Value>(x).ok())
            .and_then(|x| x["allowed_refs"].as_array().cloned())
            .unwrap_or_default()
    };
    let right = refs(other);
    refs(own).iter().any(|r| r.is_string() && right.contains(r))
}

/// Acquire at the native gate, not at prepare: abandoned previews never lock a workspace.
pub(super) fn check_write_slot(c: &Connection, eid: &str, root: &str) -> Result<()> {
    let other:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.id!=?1 AND e.native_call_id IS NOT NULL AND e.dispatch_status!='rejected' AND a.state!='retired' AND e.execution_status IN('unknown','queued','running') AND json_extract(e.contract,'$.native_policy.write_root')=?2)",params![eid,root],|r|r.get(0))?;
    ensure!(
        !other,
        "write workspace occupied by another execution; wait for confirmed completion or select a distinct worktree"
    );
    Ok(())
}
