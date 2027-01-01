use super::*;
pub(super) fn assign(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    match s(p, "action")? {
        "lookup" => {
            fields(
                p,
                "action execution_id task_id project_id scope cursor limit mode",
            )?;
            if ctx.role != Role::Router {
                ensure!(
                    matches!(ctx.role, Role::Worker | Role::Helper) && p["mode"] == "peers",
                    "peer lookup only"
                );
                let own = bound(c, ctx)?;
                let rows = jsonrows(
                    c,
                    "SELECT a.host_session_id AS session_id,a.kind,a.scope,x.execution_status FROM assignments a JOIN executions x ON x.assignment_id=a.id WHERE a.state='active' AND a.scope=?1 AND (a.task_id IS NOT NULL AND a.task_id=?2 OR a.origin_event_id=?3 OR EXISTS(SELECT 1 FROM json_each(x.contract,'$.allowed_refs') authorized JOIN json_each(?6,'$.allowed_refs') own ON authorized.value=own.value AND authorized.type='text' AND own.type='text')) AND x.execution_status='running' AND a.host_session_id IS NOT NULL AND a.host_session_id!=?4 ORDER BY a.updated_at DESC LIMIT ?5",
                    params![
                        s(&own, "scope")?,
                        opt(&own, "task_id"),
                        s(&own, "origin_event_id")?,
                        ctx.session_id,
                        page_size(p)?,
                        s(&own, "contract")?
                    ],
                )?;
                return Ok(json!({"rows":rows}));
            }
            let out = jsonrows(
                c,
                "SELECT x.id AS execution_id,x.dispatch_status,x.execution_status,x.delivery_status,x.host_revision,x.task_id,x.target_session_id,x.execution_turn_id,x.task_message_id,x.dispatch_origin,x.diagnostic,a.kind,a.scope FROM executions x JOIN assignments a ON a.id=x.assignment_id LEFT JOIN tasks t ON t.id=x.task_id WHERE (?1 IS NULL OR x.id=?1) AND (?2 IS NULL OR x.task_id=?2) AND (?3 IS NULL OR a.scope=?3) AND (?4 IS NULL OR t.project_id=?4) ORDER BY x.rowid DESC LIMIT ?5",
                params![
                    opt(p, "execution_id"),
                    opt(p, "task_id"),
                    opt(p, "scope"),
                    opt(p, "project_id"),
                    page_size(p)?
                ],
            )?;
            Ok(json!({"rows":out}))
        }
        "dispatch" => {
            fields(
                p,
                "action event_id item_id task_id expected_revision executor_kind configured_profile_id brief delivery_mode expected_result_type allowed_refs allowed_visible_refs memory_mutation model reasoning operation_id",
            )?;
            let (ev, it) = tasks::authorize(c, ctx, p)?;
            let tid = opt(p, "task_id");
            let executor = s(p, "executor_kind")?;
            enum_in(executor, "worker helper command")?;
            let task_executor = if let Some(t) = tid {
                let row = one(
                    c,
                    "SELECT executor FROM tasks WHERE id=? AND revision=?",
                    params![t, p["expected_revision"].as_i64()],
                )?;
                let configured: Value = serde_json::from_str(s(&row, "executor")?)?;
                ensure!(
                    (executor == "command") == (configured["kind"] == "command")
                        && executor != "helper",
                    "formal execution must use the Task executor"
                );
                configured
            } else {
                Value::Null
            };
            ensure!(
                executor == "helper" || tid.is_some(),
                "formal executors require a task"
            );
            for key in ["model", "reasoning"] {
                if let Some(value) = p.get(key) {
                    ensure!(
                        executor == "worker"
                            && value.as_str().is_some_and(|v| !v.trim().is_empty()),
                        "model/reasoning override requires a Worker and a native string value"
                    );
                }
            }
            let mode = opt(p, "delivery_mode").unwrap_or("router");
            enum_in(mode, "router result_card user_facing_result")?;
            ensure!(
                mode != "user_facing_result" || executor == "helper",
                "only helpers can propose verbatim answers"
            );
            let brief = s(p, "brief")?;
            let rev = p["expected_revision"].as_i64();
            ensure!(
                tid.is_some() == rev.is_some(),
                "task revision required exactly for task execution"
            );
            let scope = if let Some(t) = tid {
                let row = one(
                    c,
                    "SELECT scope FROM tasks WHERE id=? AND revision=? AND status IN('todo','in_progress','review')",
                    params![t, rev],
                )?;
                let linked:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM task_inputs WHERE task_id=?1 AND event_id=?2 AND item_id IS ?3 UNION ALL SELECT 1 FROM event_items WHERE id=?3 AND target_task_id=?1 AND event_id=?2 UNION ALL SELECT 1 FROM events WHERE id=?2 AND task_id=?1)",params![t,ev,it],|r|r.get(0))?;
                ensure!(linked, "task not bound to current item");
                s(&row, "scope")?.to_owned()
            } else if let Some(i) = &it {
                let row = one(c, "SELECT scope FROM event_items WHERE id=?", [i])?;
                opt(&row, "scope").unwrap_or(&ctx.scope).to_owned()
            } else {
                ctx.scope.clone()
            };
            let mutation = p.get("memory_mutation");
            if let Some(mutation) = mutation {
                ensure!(
                    executor == "helper" && tid.is_none() && mutation.is_object(),
                    "assigned memory change requires an exact one-shot Helper contract"
                );
                one(
                    c,
                    "SELECT id FROM events WHERE id=? AND direction='user' AND deleted=0",
                    [&ev],
                )?;
                ensure!(
                    opt(mutation, "scope") == Some(scope.as_str())
                        && opt(mutation, "source_event_id") == Some(ev.as_str()),
                    "memory mutation scope or source differs from claimed input"
                );
                enum_in(
                    s(mutation, "action")?,
                    "put doc_put forget doc_forget suppress",
                )?;
                fields(
                    mutation,
                    "action scope source_event_id expected_revision key category value doc_ref heading_key reason observed_section",
                )?;
            }
            let explicit = opt(p, "expected_result_type");
            let mixed:bool=c.query_row("SELECT count(DISTINCT coalesce(scope,'owner'))>1 FROM event_items WHERE event_id=?",[&ev],|r|r.get(0))?;
            let mode = if mixed
                || mutation.is_some()
                || mode == "user_facing_result" && explicit != Some("text")
            {
                "router"
            } else {
                mode
            };
            let refs = p
                .get("allowed_refs")
                .or_else(|| p.get("allowed_visible_refs"))
                .cloned()
                .unwrap_or(json!([]));
            ensure!(
                refs.as_array()
                    .is_some_and(|a| a.len() <= 20 && a.iter().all(Value::is_string)),
                "expected at most 20 allowed_refs"
            );
            // Global owner chat is not an executor data source. A per-item brief is scoped;
            // forwarding the raw mixed input by reference would undo that boundary.
            for r in refs.as_array().unwrap() {
                let raw = r.as_str().unwrap();
                let ref_id = raw.strip_prefix("event:").unwrap_or(raw);
                ensure!(!c.query_row("SELECT EXISTS(SELECT 1 FROM event_items WHERE event_id=? LIMIT 1 OFFSET 1)",[ref_id],|r|r.get::<_,bool>(0))?,"mixed input cannot be an executor evidence reference");
            }
            let k = key(&[
                "prepare",
                &ev,
                it.as_deref().unwrap_or(""),
                tid.unwrap_or(""),
                &rev.unwrap_or(0).to_string(),
            ]);
            // The old operation identity is deliberately retained: an upgrade
            // cannot turn an already recorded prepare/assignment into new work.
            let mut canonical = p.clone();
            canonical["action"] = json!("prepare");
            stable(c, &k, &canonical, || {
                let profile = opt(p, "configured_profile_id");
                let snapshot = crate::knowledge::capture_evidence(c, &scope, &refs)?;
                let contract = json!({"origin_event_id":ev,"item_id":it,"task_id":tid,"task_revision":rev,"scope":scope,"mode":mode,"brief":brief,"allowed_refs":refs,"evidence_snapshot":snapshot,"memory_mutation":mutation,"expected_result_type":explicit,"profile_id":profile,"model":p["model"],"reasoning":p["reasoning"],"task_executor":task_executor});
                create_prepared(
                    c,
                    &ctx.host_id,
                    &ctx.host_incarnation,
                    &ctx.session_id,
                    Some(ctx),
                    executor,
                    contract,
                )
            })
        }
        _ => bail!("unknown assign action"),
    }
}
// Both owner conversation and an explicitly approved due occurrence create the
// same durable business execution. No synthetic Router Turn is needed.
fn create_prepared(
    c: Db<'_>,
    host: &str,
    incarnation: &str,
    router_session: &str,
    caller: Option<&CallContext>,
    executor: &str,
    mut contract: Value,
) -> Result<Value> {
    let a = id();
    let x = id();
    let op = id();
    let alias = format!("sa-{x}");
    let now = now_ms();
    contract["alias"] = json!(alias);
    let tid = opt(&contract, "task_id");
    let ev = s(&contract, "origin_event_id")?;
    let item = opt(&contract, "item_id");
    let scope = s(&contract, "scope")?;
    let rev = contract["task_revision"].as_i64();
    let profile = opt(&contract, "profile_id");
    let origin = match executor {
        "helper" => "live",
        "worker" => "root",
        "command" => "command",
        _ => bail!("invalid executor"),
    };
    c.execute("INSERT INTO assignments(id,task_id,kind,agent_id,scope,task_revision,origin_event_id,item_id,state,updated_at) VALUES(?,?,?,?,?,?,?,?,'pending',?)",params![a,tid,executor,profile,scope,rev,ev,item,now])?;
    c.execute("INSERT INTO executions(id,assignment_id,origin_event_id,item_id,task_id,task_revision,host_id,host_incarnation,router_session_id,router_turn_id,tool_call_id,action_id,dispatch_status,execution_status,delivery_status,contract,prepared_at,dispatch_origin) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'prepared','unknown','pending',?,?,?)",params![x,a,ev,item,tid,rev,host,incarnation,router_session,caller.map(|v|v.turn_id.as_str()),caller.map(|v|v.tool_call_id.as_str()),op,contract.to_string(),now,origin])?;
    Ok(
        json!({"execution_id":x,"action_id":op,"assignment_id":a,"alias":alias,"brief":contract["brief"],"configured_profile_id":profile,"executor_kind":executor,"delivery_mode":contract["mode"],"mode":if executor=="helper"{"memory"}else{"persistent"},"target_session_id":null}),
    )
}

impl Store {
    /// Claim a due event and create exactly one formal attempt from its frozen
    /// approval. The event ledger is the occurrence identity (schedule/epoch/due).
    pub(crate) fn prepare_due(
        &mut self,
        eid: &str,
        host: &str,
        inc: &str,
        router: &str,
        profile: Option<&str>,
    ) -> Result<Option<Value>> {
        let c = self.conn.transaction()?;
        let event = one(
            &c,
            "SELECT * FROM events WHERE id=? AND kind IN('schedule_execute','external_execute') AND consumer='direct' AND state='pending' AND deleted=0",
            [eid],
        )?;
        let tid = s(&event, "task_id")?;
        let payload: Value = serde_json::from_str(s(&event, "payload")?)?;
        let task = one(&c, "SELECT * FROM tasks WHERE id=?", [tid])?;
        let approved = payload["action"]["approved_revision"].as_i64();
        let prior = opt(&event, "execution_id");
        let busy:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.task_id=?1 AND (?2 IS NULL OR x.id!=?2) AND a.state IN('pending','active') AND x.dispatch_status!='rejected' AND x.execution_status IN('queued','running','unknown'))",params![tid,prior],|r|r.get(0))?;
        let external = event["kind"] == "external_execute";
        let valid = automation_current(&c, &event)?
            && approved == task["revision"].as_i64()
            && matches!(
                opt(&task, "status"),
                Some("todo" | "in_progress" | "review")
            );
        if valid && external {
            // A later external occurrence cannot overtake an earlier one or
            // replace the current Task execution while its final Report awaits delivery.
            let waiting:bool=c.query_row("SELECT EXISTS(
                SELECT 1 FROM events e WHERE e.task_id=?1 AND e.state='pending' AND e.deleted=0 AND e.kind='external_execute' AND e.seq<?2
                UNION ALL SELECT 1 FROM executions x WHERE x.id=?3 AND x.task_revision=?4 AND x.dispatch_status='accepted'
                AND (x.delivery_status='pending' OR EXISTS(SELECT 1 FROM events r WHERE r.execution_id=x.id AND r.kind='trigger_result' AND r.state IN('pending','claimed') AND r.deleted=0)))",
                params![tid,n(&event,"seq")?,opt(&task,"current_execution_id"),approved], |r|r.get(0))?;
            if busy || waiting {
                c.execute(
                    "UPDATE events SET payload=json_set(payload,'$.deferred_at',?2) WHERE id=?1",
                    params![eid, now_ms()],
                )?;
                c.commit()?;
                return Ok(None);
            }
        }
        if !valid || busy {
            let reason = if valid {
                "busy"
            } else {
                "approval_or_automation_changed"
            };
            c.execute("UPDATE events SET state='handled',payload=json_set(payload,'$.reason',?) WHERE id=?",params![reason,eid])?;
            if let Some(x) = prior {
                c.execute("UPDATE executions SET dispatch_status='rejected',diagnostic=?2 WHERE id=?1 AND dispatch_status='prepared' AND native_operation_id IS NULL",params![x,reason])?;
            }
            c.execute("UPDATE schedules SET last_checked_at=?,last_outcome=? WHERE (id,epoch)=(SELECT json_extract(payload,'$.schedule_id'),json_extract(payload,'$.epoch') FROM events WHERE id=?)",params![now_ms(),reason,eid])?;
            if external {
                triggers::outcome(&c, eid, reason)?;
            }
            c.commit()?;
            return Ok(None);
        }
        let executor: Value = serde_json::from_str(s(&task, "executor")?)?;
        let kind = if executor["kind"] == "command" {
            "command"
        } else {
            "worker"
        };
        let mut contract = json!({"origin_event_id":eid,"task_id":tid,"task_revision":task["revision"],"scope":task["scope"],"mode":"router","brief":task["goal"],"allowed_refs":[],"evidence_snapshot":[],"profile_id":profile,"model":executor["model"],"reasoning":executor["reasoning"],"task_executor":executor});
        if external && kind == "worker" {
            let mut evidence = serde_json::Map::new();
            for field in [
                "source_id",
                "external_event_id",
                "raw_event_id",
                "type",
                "subject",
                "summary",
            ] {
                if !payload[field].is_null() {
                    evidence.insert(field.into(), payload[field].clone());
                }
            }
            contract["external_context"] = Value::Object(evidence);
            let refs = json!([s(&payload, "raw_event_id")?]);
            contract["evidence_snapshot"] =
                crate::knowledge::capture_evidence(&c, s(&task, "scope")?, &refs)?;
            contract["allowed_refs"] = refs;
        }
        let out = if let Some(x) = prior {
            one(
                &c,
                "SELECT x.id AS execution_id,a.agent_id AS configured_profile_id FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.id=? AND x.host_id=? AND x.host_incarnation=? AND x.dispatch_status='prepared' AND x.native_operation_id IS NULL AND x.router_turn_id IS NULL",
                params![x, host, inc],
            )?
        } else {
            create_prepared(&c, host, inc, router, None, kind, contract)?
        };
        c.execute(
            "UPDATE events SET state='handled',execution_id=? WHERE id=? AND state='pending'",
            params![out["execution_id"].as_str(), eid],
        )?;
        c.commit()?;
        Ok(Some(out))
    }
    // A definitive pre-enqueue capacity rejection is not an unknown receipt.
    // Retain the same business execution and occurrence, and try after a later
    // scheduler tick. Never clear reservations for ambiguous outcomes.
    pub(crate) fn defer_due(&mut self, xid: &str, why: &str) -> Result<()> {
        let c = self.conn.transaction()?;
        ensure!(c.execute("UPDATE executions SET native_operation_id=NULL,contract=json_remove(contract,'$.dispatch_message_id'),diagnostic=?2 WHERE id=?1 AND dispatch_status='prepared' AND task_message_id IS NULL AND router_turn_id IS NULL",params![xid,why])?==1,"dispatch is no longer unaccepted");
        c.execute("UPDATE events SET state='pending',payload=json_set(payload,'$.deferred_at',?2) WHERE execution_id=?1 AND kind IN('schedule_execute','external_execute') AND state='handled'",params![xid,now_ms()])?;
        c.commit()?;
        Ok(())
    }
    pub(crate) fn direct_outcome(&mut self, eid: &str, outcome: &str, notify: bool) -> Result<()> {
        let c = self.conn.transaction()?;
        c.execute("UPDATE events SET state='handled',payload=json_set(payload,'$.dispatch_outcome',?2) WHERE id=?1",params![eid,outcome])?;
        c.execute("UPDATE schedules SET last_checked_at=?,last_outcome=? WHERE (id,epoch)=(SELECT json_extract(payload,'$.schedule_id'),json_extract(payload,'$.epoch') FROM events WHERE id=?)",params![now_ms(),outcome,eid])?;
        triggers::outcome(&c, eid, outcome)?;
        if notify {
            c.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,external_event_id,received_at,reply_to,task_id,priority,state) SELECT ?1,thread_id,'internal',CASE WHEN kind LIKE 'external_%' THEN 'external_status' ELSE 'schedule_status' END,?2,json_object('outcome',?2,'schedule_id',json_extract(payload,'$.schedule_id'),'trigger_id',json_extract(payload,'$.trigger_id')),visibility_scope,'automation_status',id,?3,id,task_id,2,'pending' FROM events WHERE id=?4 ON CONFLICT(source_key,external_event_id) WHERE external_event_id IS NOT NULL DO NOTHING",params![id(),outcome,now_ms(),eid])?;
        }
        c.commit()?;
        Ok(())
    }
}
pub(super) fn bound(c: Db<'_>, ctx: &CallContext) -> Result<Value> {
    let tm = ctx
        .task_message_id
        .as_ref()
        .ok_or_else(|| anyhow!("actual delegation required"))?;
    let row = one(
        c,
        "SELECT x.*,a.kind,a.scope,a.agent_id FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.host_id=? AND x.host_incarnation=? AND x.task_message_id=? AND x.target_session_id=? AND x.execution_turn_id=? AND a.agent_id=? AND a.scope=? AND a.state!='retired' AND x.dispatch_status='accepted'",
        params![
            ctx.host_id,
            ctx.host_incarnation,
            tm,
            ctx.session_id,
            ctx.turn_id,
            ctx.agent_id,
            ctx.scope
        ],
    )?;
    ensure!(
        matches!(
            (ctx.role, opt(&row, "kind")),
            (Role::Helper, Some("helper")) | (Role::Worker, Some("worker"))
        ),
        "mismatched executor identity"
    );
    Ok(row)
}
// Exactly addressed follow-ups can defer an older completion; an unrelated new
// input (or ambiguous reply to a multi-item original) never changes its authority.
// Shared with the inbox's P1-before-P2 selection in chat.rs.
pub(super) const LINKED_FOLLOWUP: &str = "u.direction='user' AND u.thread_id=o.thread_id AND u.seq>o.seq AND (
    (u.task_id IS NOT NULL AND u.task_id=x.task_id)
    OR (u.task_id IS NULL AND u.item_id IS NOT NULL AND u.item_id=x.item_id)
    OR (u.task_id IS NULL AND u.item_id IS NULL AND (
        (anchor.task_id IS NOT NULL AND anchor.task_id=x.task_id)
        OR (anchor.item_id IS NOT NULL AND anchor.item_id=x.item_id)
        OR (anchor.id=x.origin_event_id AND (SELECT count(*) FROM event_items WHERE event_id=x.origin_event_id)<=1)
        OR (anchor.reply_to=x.origin_event_id AND anchor.item_id IS x.item_id)
    ))
)";
pub(super) fn pending_followup(c: Db<'_>, xid: &str) -> Result<bool> {
    pending_followup_except(c, xid, None)
}
pub(super) fn pending_followup_except(c: Db<'_>, xid: &str, except: Option<&str>) -> Result<bool> {
    let sql = format!(
        "SELECT EXISTS(SELECT 1 FROM executions x JOIN events o ON o.id=x.origin_event_id JOIN events u INDEXED BY events_pending ON u.state IN('pending','claimed') LEFT JOIN events anchor ON anchor.id=u.reply_to WHERE x.id=?1 AND (?2 IS NULL OR u.id!=?2) AND u.deleted=0 AND {LINKED_FOLLOWUP})"
    );
    Ok(c.query_row(&sql, params![xid, except], |r| r.get(0))?)
}
fn changed_one_shot(c: Db<'_>, xid: &str) -> Result<bool> {
    // A routed and explicitly addressed change supersedes a one-shot result;
    // merely asking for its status or independently chatting does not.
    let sql = format!(
        "SELECT EXISTS(SELECT 1 FROM executions x JOIN events o ON o.id=x.origin_event_id JOIN events u ON u.direction='user' LEFT JOIN events anchor ON anchor.id=u.reply_to JOIN event_items i ON i.event_id=u.id AND i.intent='change' AND i.target_task_id IS NULL WHERE x.id=?1 AND u.state IN('claimed','handled') AND {LINKED_FOLLOWUP})"
    );
    Ok(c.query_row(&sql, [xid], |r| r.get(0))?)
}
pub(super) fn applicable(c: Db<'_>, x: &Value) -> Result<bool> {
    if serde_json::from_str::<Value>(s(x, "contract")?)?["legacy"] == true
        || !c.query_row(
            "SELECT EXISTS(SELECT 1 FROM assignments WHERE id=? AND state!='retired')",
            [s(x, "assignment_id")?],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(false);
    }
    if let Some(t) = opt(x, "task_id") {
        let active:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND revision=? AND current_execution_id=? AND status NOT IN('cancelled','done'))",params![t,n(x,"task_revision")?,s(x,"id")?],|r|r.get(0))?;
        if !active {
            return Ok(false);
        }
    } else if changed_one_shot(c, s(x, "id")?)? {
        return Ok(false);
    }
    let Some(event) = jsonrows(
        c,
        "SELECT * FROM events WHERE id=? AND deleted=0",
        [s(x, "origin_event_id")?],
    )?
    .pop() else {
        return Ok(false);
    };
    if event["kind"] == "external_execute" && x["dispatch_status"] == "accepted" {
        // Disabling a Trigger prevents future admissions; it cannot undo
        // an accepted effect or hide its still-current Task's real Report.
        Ok(true)
    } else {
        automation_current(c, &event)
    }
}
// Owner acknowledgement may release only an explicitly identified old
// unknown native execution. Its actual execution/dispatch outcome stays
// unknown; this is retirement of the assignment, not successful recovery.
const RETIRABLE: &str = "SELECT a.id AS assignment_id,x.id AS execution_id,x.execution_status,x.dispatch_status FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.id=?1 AND x.host_id=?2 AND (x.host_incarnation!=?3 OR x.dispatch_origin='command') AND x.dispatch_status='unknown' AND (x.native_call_id IS NOT NULL OR x.native_operation_id IS NOT NULL) AND x.execution_status IN ('unknown','queued','running') AND a.state IN ('pending','active')";
impl Store {
    pub fn memory_mutation_current(c: &Connection, xid: &str) -> Result<bool> {
        let Some(x) = jsonrows(c, "SELECT x.* FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.id=? AND a.kind='helper' AND a.state='active' AND x.task_id IS NULL AND x.dispatch_status='accepted' AND x.execution_status='running'", [xid])?.pop() else {
            return Ok(false);
        };
        let contract: Value = serde_json::from_str(s(&x, "contract")?)?;
        Ok(contract["memory_mutation"].is_object()
            && applicable(c, &x)?
            && !pending_followup(c, xid)?)
    }
    pub fn can_retire_unknown_execution(
        &self,
        execution_id: &str,
        current_host_id: &str,
        current_incarnation: &str,
    ) -> Result<bool> {
        let sql = format!("SELECT EXISTS({RETIRABLE})");
        Ok(self.conn.query_row(
            &sql,
            params![execution_id, current_host_id, current_incarnation],
            |r| r.get(0),
        )?)
    }
    pub fn retire_unknown_execution(
        &mut self,
        execution_id: &str,
        current_host_id: &str,
        current_incarnation: &str,
    ) -> Result<Value> {
        let tx = self.conn.transaction()?;
        let old = one(
            &tx,
            RETIRABLE,
            params![execution_id, current_host_id, current_incarnation],
        )?;
        ensure!(tx.execute("UPDATE assignments SET state='retired',updated_at=? WHERE id=? AND state IN ('pending','active')",params![now_ms(),s(&old,"assignment_id")?])?==1,"execution retirement changed");
        tx.commit()?;
        Ok(
            json!({"execution_id":execution_id,"retired":true,"execution_status":old["execution_status"],"dispatch_status":old["dispatch_status"]}),
        )
    }
    pub fn check_prepared_tx(c: &Connection, xid: &str) -> Result<()> {
        let x = one(
            c,
            "SELECT * FROM executions WHERE id=? AND dispatch_status='prepared'",
            [xid],
        )?;
        let origin = s(&x, "origin_event_id")?;
        let ev = one(c, "SELECT * FROM events WHERE id=? AND deleted=0", [origin])?;
        ensure!(automation_current(c, &ev)?, "automation obsolete");
        if let Some(t) = opt(&x, "task_id") {
            one(
                c,
                "SELECT id FROM tasks WHERE id=? AND revision=? AND status IN('todo','in_progress','review')",
                params![t, n(&x, "task_revision")?],
            )?;
        }
        ensure!(
            !pending_followup(c, xid)?,
            "newer explicit request awaits routing"
        );
        Ok(())
    }
    pub fn dispatch_outcome(&mut self, x: &str, state: &str, detail: &str) -> Result<()> {
        enum_in(state, "rejected unknown")?;
        let n=self.conn.execute("UPDATE executions SET dispatch_status=?,diagnostic=? WHERE id=? AND dispatch_status IN('prepared','unknown')",params![state,detail,x])?;
        ensure!(n == 1, "no unsettled dispatch");
        Ok(())
    }
    pub fn record_delegation(&mut self, o: &Value) -> Result<Value> {
        let c = self.conn.transaction()?;
        let xid = s(o, "execution_id")?;
        let x = one(
            &c,
            "SELECT x.*,a.host_session_id AS bound_session FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.id=? AND x.host_id=? AND x.host_incarnation=? AND a.state!='retired'",
            params![xid, s(o, "host_id")?, s(o, "host_incarnation")?],
        )?;
        let revision = n(o, "host_revision")?;
        let state = s(o, "execution_status")?;
        enum_in(
            state,
            "queued running completed failed cancelled not_executed",
        )?;
        let delivery = s(o, "delivery_status")?;
        enum_in(delivery, "pending accepted failed unknown not_applicable")?;
        let tm = s(o, "task_message_id")?;
        let target = s(o, "target_session_id")?;
        ensure!(
            opt(&x, "task_message_id").is_none_or(|v| v == tm)
                && opt(&x, "bound_session").is_none_or(|v| v == target)
                && opt(&x, "execution_turn_id")
                    .zip(opt(o, "execution_turn_id"))
                    .is_none_or(|(a, b)| a == b),
            "native execution identity conflict"
        );
        if x["host_revision"]
            .as_i64()
            .is_some_and(|last| revision <= last)
        {
            return Ok(json!({"execution_id":xid,"ignored":true}));
        }
        let native_preview =
            opt(o, "native_result_preview").map(|s| s.chars().take(1200).collect::<String>());
        let terminal = matches!(state, "completed" | "failed" | "cancelled" | "not_executed");
        c.execute("UPDATE executions SET native_result_preview=coalesce(?,native_result_preview),dispatch_status='accepted',target_session_id=?,task_message_id=?,execution_turn_id=coalesce(?,execution_turn_id),host_revision=?,execution_status=?,delivery_status=?,settled_at=CASE WHEN ? THEN coalesce(settled_at,?) ELSE settled_at END WHERE id=?",params![native_preview,target,tm,opt(o,"execution_turn_id"),revision,state,delivery,terminal,now_ms(),xid])?;
        c.execute(
            "UPDATE assignments SET host_session_id=?,state=?,updated_at=? WHERE id=?",
            params![
                target,
                if terminal { "ended" } else { "active" },
                now_ms(),
                s(&x, "assignment_id")?
            ],
        )?;
        if x["dispatch_status"] != "accepted" && x["task_id"].is_string() {
            c.execute("UPDATE tasks SET current_execution_id=?1,candidate_report_id=NULL,status=CASE WHEN ?4='queued' THEN 'todo' ELSE 'in_progress' END,updated_at=?5 WHERE id=?2 AND revision=?3 AND status NOT IN('done','cancelled') AND (current_execution_id IS NULL OR (SELECT rowid FROM executions WHERE id=current_execution_id)<(SELECT rowid FROM executions WHERE id=?1))",params![xid,opt(&x,"task_id"),x["task_revision"].as_i64(),state,now_ms()])?;
        } else if state == "running" {
            c.execute("UPDATE tasks SET status='in_progress',updated_at=? WHERE current_execution_id=? AND status='todo'",params![now_ms(),xid])?;
        }
        let updated = one(&c, "SELECT * FROM executions WHERE id=?", [xid])?;
        result::maybe_deliver(&c, &updated)?;
        tasks::settle_monitoring(&c, opt(&updated, "task_id"))?;
        c.commit()?;
        Ok(
            json!({"execution_id":xid,"execution_status":state,"delivery_status":delivery,"host_revision":revision}),
        )
    }
}
