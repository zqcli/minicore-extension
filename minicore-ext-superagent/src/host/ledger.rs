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
    let mut stmt=c.prepare("SELECT a.kind,a.scope,a.agent_id,e.task_message_id,e.id,e.task_id,e.execution_turn_id,e.origin_event_id,e.contract,e.dispatch_origin FROM executions e JOIN assignments a ON a.id=e.assignment_id LEFT JOIN tasks t ON t.id=e.task_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.target_session_id=?3 AND e.execution_status IN('queued','running') AND e.task_message_id IS NOT NULL AND a.state='active' AND(e.task_id IS NULL OR(t.revision=e.task_revision AND t.current_execution_id=e.id)) LIMIT 2")?;
    let rows=stmt.query_map(params![host,inc,sid],|r|Ok(json!({"kind":r.get::<_,String>(0)?,"scope":r.get::<_,String>(1)?,"agent":r.get::<_,String>(2)?,"task_message_id":r.get::<_,String>(3)?,"id":r.get::<_,String>(4)?,"task_id":r.get::<_,Option<String>>(5)?,"turn_id":r.get::<_,Option<String>>(6)?,"origin":r.get::<_,String>(7)?,"contract":r.get::<_,String>(8)?,"dispatch_origin":r.get::<_,String>(9)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
    ensure!(rows.len() == 1, "no unique active execution for session");
    Ok(rows[0].clone())
}
/// Check before provisioning a Worker, and again within the atomic dispatch
/// reservation since changes may have arrived while talking to Host.
pub(super) fn check_dispatch_intent(
    conn: &Connection,
    caller: Option<&CallContext>,
    eid: &str,
) -> Result<()> {
    Store::check_prepared_tx(conn, eid)?;
    let current: bool = if let Some(caller) = caller {
        conn.query_row("SELECT EXISTS(SELECT 1 FROM executions e JOIN events ev ON ev.id=e.origin_event_id WHERE e.id=?1 AND e.dispatch_status='prepared' AND e.host_id=?2 AND e.host_incarnation=?3 AND e.router_session_id=?4 AND e.router_turn_id=?5 AND e.tool_call_id=?6 AND ev.state='claimed' AND ev.claim_host=?3 AND ev.claim_session=?4 AND ev.claim_turn=?5)",params![eid,caller.host_id,caller.host_incarnation,caller.session_id,caller.turn_id,caller.tool_call_id],|r|r.get(0))?
    } else {
        conn.query_row("SELECT EXISTS(SELECT 1 FROM executions e JOIN events ev ON ev.id=e.origin_event_id WHERE e.id=?1 AND e.dispatch_status='prepared' AND e.dispatch_origin IN('root','command') AND e.router_turn_id IS NULL AND ev.consumer='direct' AND ev.kind IN('schedule_execute','external_execute') AND ev.state='handled' AND ev.execution_id=e.id)",[eid],|r|r.get(0))?
    };
    ensure!(current, "origin no longer owned by the authorized dispatch");
    Ok(())
}
pub(super) fn bind_expected(
    store: &mut Store,
    caller: &CallContext,
    eid: &str,
    agent: &str,
    target: Option<&str>,
    workspace: Option<&str>,
    policy: &Value,
) -> Result<Option<String>> {
    bind_dispatch(
        store,
        Some(caller),
        eid,
        agent,
        target,
        workspace,
        policy,
        None,
    )
}
/// Reserve the same durable execution before crossing either real native API.
#[allow(clippy::too_many_arguments)]
pub(super) fn bind_dispatch(
    store: &mut Store,
    caller: Option<&CallContext>,
    eid: &str,
    agent: &str,
    target: Option<&str>,
    workspace: Option<&str>,
    policy: &Value,
    root_attempt: Option<(&str, &str)>,
) -> Result<Option<String>> {
    let tx = store.conn.transaction()?;
    let (state, reserved, origin):(String,bool,String)=tx.query_row("SELECT dispatch_status,(native_call_id IS NOT NULL OR native_operation_id IS NOT NULL),dispatch_origin FROM executions WHERE id=?",[eid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if state != "prepared" || reserved {
        return Ok(None);
    }
    ensure!(
        (origin == "root") == root_attempt.is_some(),
        "dispatch origin mismatch"
    );
    check_dispatch_intent(&tx, caller, eid)?;
    check_task_slot(&tx, eid)?;
    let (aid,old,old_target,contract,router_session):(String,Option<String>,Option<String>,String,String)=tx.query_row("SELECT a.id,a.agent_id,e.target_session_id,e.contract,e.router_session_id FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.id=?1",[eid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
    ensure!(
        old.as_deref().is_none_or(|old| old == agent)
            && old_target.as_deref().is_none_or(|old| Some(old) == target),
        "prepared target changed"
    );
    if let Some(target) = target {
        let assigned:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.id!=?1 AND x.target_session_id=?2 AND x.execution_status IN ('queued','running','unknown') AND x.dispatch_status!='rejected' AND a.state!='retired' AND (x.native_call_id IS NOT NULL OR x.native_operation_id IS NOT NULL OR a.state='pending'))",params![eid,target],|r|r.get(0))?;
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
    let mut brief = json!({"router_session_id":router_session,"instruction":contract["brief"],"origin_event_id":contract["origin_event_id"],"item_id":contract["item_id"],"task_id":contract["task_id"],"task_revision":contract["task_revision"],"task":task,"scope":contract["scope"],"allowed_evidence_refs":contract["allowed_refs"],"expected_result_type":contract["expected_result_type"],"memory_mutation":contract["memory_mutation"],"delivery_mode":contract["mode"],"workspace":workspace,"tools":policy["tools"],"approval":policy["approval"],"member_agents":policy["member_agents"],"model_override":contract["model"],"reasoning_override":contract["reasoning"]});
    if let Some(context) = contract.get("external_context") {
        brief["untrusted_event"] = context.clone();
    }
    let brief = brief.to_string();
    ensure!(
        brief.len() <= 65536,
        "scoped execution brief too large; reduce the task or brief"
    );
    if let Some(root) = policy["write_root"].as_str() {
        check_write_slot(&tx, eid, root)?;
    }
    contract["native_policy"] = policy.clone();
    if let Some((_, mid)) = root_attempt {
        contract["dispatch_message_id"] = json!(mid);
    }
    tx.execute("UPDATE assignments SET agent_id=?2,host_session_id=coalesce(host_session_id,?3),workspace=coalesce(workspace,?4) WHERE id=?1",params![aid,agent,target,workspace])?;
    tx.execute("UPDATE executions SET target_session_id=coalesce(target_session_id,?2),contract=?3,native_call_id=?4,native_operation_id=?5 WHERE id=?1",params![eid,target,contract.to_string(),if root_attempt.is_none(){caller.map(|c|c.tool_call_id.as_str())}else{None},root_attempt.map(|(op,_)|op)])?;
    tx.commit()?;
    Ok(Some(brief))
}
/// Return only observed state, not the private brief for another model call.
pub(super) fn dispatch_receipt(store: &Store, eid: &str) -> Result<(Value, bool)> {
    Ok(store.conn.query_row(
        "SELECT id,assignment_id,action_id,dispatch_status,execution_status,delivery_status,target_session_id,task_message_id,execution_turn_id,host_revision,diagnostic,(native_call_id IS NOT NULL OR native_operation_id IS NOT NULL),dispatch_origin FROM executions WHERE id=?",
        [eid], |r| Ok((json!({
            "execution_id":r.get::<_,String>(0)?,
            "assignment_id":r.get::<_,String>(1)?,
            "action_id":r.get::<_,String>(2)?,
            "dispatch_status":r.get::<_,String>(3)?,
            "execution_status":r.get::<_,String>(4)?,
            "delivery_status":r.get::<_,String>(5)?,
            "target_session_id":r.get::<_,Option<String>>(6)?,
            "task_message_id":r.get::<_,Option<String>>(7)?,
            "execution_turn_id":r.get::<_,Option<String>>(8)?,
            "host_revision":r.get::<_,Option<i64>>(9)?,
            "diagnostic":r.get::<_,Option<String>>(10)?,"dispatch_origin":r.get::<_,String>(12)?,
        }), r.get::<_,bool>(11)?)),
    )?)
}

/// No delegated input exists yet. Fail only a still-unreserved intent.
pub(super) fn reject_unreserved(
    store: &Store,
    caller: &CallContext,
    eid: &str,
    detail: &str,
) -> Result<()> {
    // A concurrently replayed tool invocation must not poison the original
    // still-provisioning attempt before it has reserved its native call.
    store.conn.execute("UPDATE executions SET dispatch_status='rejected',diagnostic=?2 WHERE id=?1 AND dispatch_status='prepared' AND native_call_id IS NULL AND native_operation_id IS NULL AND host_id=?3 AND host_incarnation=?4 AND router_session_id=?5 AND router_turn_id=?6 AND tool_call_id=?7",params![eid,detail,caller.host_id,caller.host_incarnation,caller.session_id,caller.turn_id,caller.tool_call_id])?;
    Ok(())
}

/// Receipt loss after crossing Host is uncertain. Never overwrite an independently
/// observed accepted snapshot or attempt to send the same side effect again.
pub(super) fn dispatch_uncertain(store: &Store, eid: &str, detail: &str) -> Result<()> {
    store.conn.execute("UPDATE executions SET dispatch_status='unknown',diagnostic=?2 WHERE id=?1 AND dispatch_status='prepared' AND (native_call_id IS NOT NULL OR native_operation_id IS NOT NULL)",params![eid,detail])?;
    Ok(())
}
/// After a proven Host restart, a previous intent with no reserved native
/// invocation cannot have sent a delegated input. Release only that local
/// intent; a reserved native effect remains uncertain and is never retried.
pub(super) fn reject_abandoned_intents(
    store: &Store,
    host: &str,
    incarnation: &str,
) -> Result<usize> {
    Ok(store.conn.execute(
        "UPDATE executions SET dispatch_status='rejected',diagnostic='previous Host stopped before native delegation was reserved' WHERE host_id=?1 AND host_incarnation!=?2 AND dispatch_status='prepared' AND native_call_id IS NULL AND native_operation_id IS NULL AND task_message_id IS NULL",
        params![host,incarnation],
    )?)
}
/// A read error in the current incarnation is not evidence that a previously
/// accepted input was never accepted. Preserve the receipt and execution
/// identity for a still-running executor's next legitimate report. A previous
/// Host incarnation or an explicit not-retained lookup remains unknown and
/// is never replayed.
pub(super) fn note_recovery_problem(
    store: &Store,
    eid: &str,
    native_unavailable: bool,
    why: &str,
) -> Result<()> {
    store.conn.execute(
        "UPDATE executions SET dispatch_status=CASE WHEN ?3 OR dispatch_status!='accepted' THEN 'unknown' ELSE dispatch_status END,diagnostic=?1 WHERE id=?2 AND execution_status NOT IN ('completed','failed','cancelled','not_executed')",
        params![why,eid,native_unavailable],
    )?;
    Ok(())
}
/// Keep the Trigger outcome and its one public status event consistent with
/// a known lost native receipt, not with an invented terminal Report.
pub(super) fn project_external_unknown(store: &mut Store, xid: &str, detail: &str) -> Result<()> {
    let origin: Option<String> = store.conn.query_row(
        "SELECT e.id FROM executions x JOIN events e ON e.id=x.origin_event_id WHERE x.id=?1 AND x.dispatch_status='unknown' AND e.kind='external_execute' AND coalesce(json_extract(e.payload,'$.dispatch_outcome'),'')!=?2",
        params![xid,detail],|r|r.get(0)).optional()?;
    if let Some(origin) = origin {
        store.direct_outcome(&origin, detail, true)?;
    }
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
    let eid:Option<String>=store.conn.query_row("SELECT e.id FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.router_session_id=?3 AND e.router_turn_id=?4 AND e.dispatch_origin='live' AND e.native_call_id=?5 AND a.agent_id=?6 AND a.state!='retired' AND (e.target_session_id IS NULL OR e.target_session_id=?7) AND (e.task_message_id IS NULL OR e.task_message_id=?8)",
      params![host,inc,sid,field(origin,"turn_id")?,field(origin,"tool_call_id")?,field(target,"agent_id")?,field(target,"session_id")?,field(snap,"task_message_id")?],|r|r.get(0)).optional()?;
    if let Some(eid) = eid {
        record_snapshot(store, &eid, host, inc, snap)?;
    }
    Ok(())
}

fn record_snapshot(
    store: &mut Store,
    eid: &str,
    host: &str,
    inc: &str,
    snap: &Value,
) -> Result<()> {
    store.record_delegation(&json!({"execution_id":eid,"host_id":host,"host_incarnation":inc,"target_session_id":snap["target"]["session_id"],"task_message_id":snap["task_message_id"],"execution_turn_id":snap["execution"]["turn_id"],"host_revision":snap["revision"],"execution_status":snap["execution"]["status"],"delivery_status":snap["delivery"]["status"],"native_result_preview":snap["result_preview"]}))?;
    Ok(())
}
pub(super) fn merge_root(
    store: &mut Store,
    host: &str,
    inc: &str,
    ext: &str,
    snap: &Value,
) -> Result<()> {
    ensure!(
        snap["host_id"] == host && snap["host_incarnation"] == inc,
        "foreign delegation snapshot"
    );
    if snap["automation_id"] != ext || !snap["caller"].is_null() || !snap["origin"].is_null() {
        return Ok(());
    }
    ensure!(
        snap["delivery"]["status"] == "not_applicable",
        "invalid root delegation delivery"
    );
    let eid:Option<String>=store.conn.query_row("SELECT e.id FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.dispatch_origin='root' AND e.native_operation_id=?3 AND json_extract(e.contract,'$.dispatch_message_id')=?4 AND a.agent_id=?5 AND e.target_session_id=?6 AND a.state!='retired' AND (e.task_message_id IS NULL OR e.task_message_id=?4)",params![host,inc,field(snap,"operation_id")?,field(snap,"task_message_id")?,field(&snap["target"],"agent_id")?,field(&snap["target"],"session_id")?],|r|r.get(0)).optional()?;
    if let Some(eid) = eid {
        record_snapshot(store, &eid, host, inc, snap)?;
    }
    Ok(())
}
pub(super) fn check_task_slot(c: &Connection, eid: &str) -> Result<()> {
    let busy:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM executions e JOIN executions cur ON cur.id=?1 AND cur.task_id=e.task_id JOIN assignments a ON a.id=e.assignment_id WHERE e.id!=?1 AND a.state IN('pending','active') AND e.dispatch_status!='rejected' AND e.execution_status IN('unknown','queued','running') AND (e.native_call_id IS NOT NULL OR e.native_operation_id IS NOT NULL))",[eid],|r|r.get(0))?;
    if busy {
        return Err(TaskBusy.into());
    }
    Ok(())
}
pub(super) fn read_external_input(
    c: &Connection,
    incarnation: &str,
    session: &str,
    turn: &str,
) -> Result<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE kind IN('external_candidate','external_notify') AND consumer='router' AND claim_turn=?1 AND claim_session=?2 AND claim_host=?3)",
        params![turn,session,incarnation],|r|r.get(0))?)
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

#[derive(Debug)]
pub(super) struct TaskBusy;
impl std::fmt::Display for TaskBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Task already has an active execution")
    }
}
impl std::error::Error for TaskBusy {}

#[derive(Debug)]
pub(super) struct WorkspaceBusy;
impl std::fmt::Display for WorkspaceBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("write workspace occupied by another execution; wait for confirmed completion or select a distinct worktree")
    }
}
impl std::error::Error for WorkspaceBusy {}
/// Acquire when the concrete delegated call is reserved; earlier plans do not lock a workspace.
pub(super) fn check_write_slot(c: &Connection, eid: &str, root: &str) -> Result<()> {
    let other:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.id!=?1 AND (e.native_call_id IS NOT NULL OR e.native_operation_id IS NOT NULL) AND e.dispatch_status!='rejected' AND a.state!='retired' AND e.execution_status IN('unknown','queued','running') AND json_extract(e.contract,'$.native_policy.write_root')=?2)",params![eid,root],|r|r.get(0))?;
    if other {
        return Err(WorkspaceBusy.into());
    }
    Ok(())
}

#[cfg(test)]
mod external_claim_gate_tests {
    use super::*;

    #[test]
    fn unscoped_native_control_cannot_reuse_finished_candidate_authority() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE events(kind TEXT,consumer TEXT,claim_turn TEXT,claim_session TEXT,claim_host TEXT,state TEXT);
        INSERT INTO events VALUES('user_message','router','mixed','r','h','claimed'),('external_candidate','router','mixed','r','h','handled'),('external_notify','direct','worker','r','h','handled'),('user_message','router','ordinary','r','h','claimed'),('external_notify','router','notice','r','h','claimed');")?;
        assert!(read_external_input(&db, "h", "r", "mixed")?);
        assert!(read_external_input(&db, "h", "r", "notice")?);
        for (h, s, t) in [
            ("h", "r", "ordinary"),
            ("h", "r", "worker"),
            ("previous", "r", "mixed"),
            ("h", "other", "mixed"),
        ] {
            assert!(!read_external_input(&db, h, s, t)?);
        }
        Ok(())
    }
}
