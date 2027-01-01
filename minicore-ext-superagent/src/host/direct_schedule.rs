//! Execute approved due occurrences independently from Router inference.
//! The existing scheduler is the only timer; this bounded worker performs I/O.
use super::*;
use rusqlite::{OptionalExtension, params};
// Both release and receipt use the same persisted native identity. An old
// session name or a future turn in that session never qualifies.
const ACTIVE_NOTICE: &str = "EXISTS(SELECT 1 FROM executions x JOIN tasks t ON t.id=x.task_id JOIN assignments a ON a.id=x.assignment_id
    WHERE x.id=e.execution_id AND x.execution_turn_id=json_extract(e.payload,'$.notification_turn_id')
    AND x.target_session_id=json_extract(e.payload,'$.action.target.session_id') AND x.host_id=?1 AND x.host_incarnation=?2
    AND x.execution_status='running' AND x.dispatch_status='accepted' AND a.state='active' AND t.current_execution_id=x.id
    AND t.revision=x.task_revision AND t.status NOT IN('done','cancelled'))";
impl Running {
    pub(super) fn direct_schedule(self: &Arc<Self>) {
        if self.direct_dispatching.swap(true, Ordering::AcqRel) {
            return;
        }
        let app = self.clone();
        thread::spawn(move || {
            struct Clear<'a>(&'a AtomicBool);
            impl Drop for Clear<'_> {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _clear = Clear(&app.direct_dispatching);
            let result = app.dispatch_due();
            app.status.lock().unwrap()["direct_schedule_error"] =
                json!(result.err().map(|e| e.to_string()));
        });
    }
    // Timer ticks may skip a busy Task. An external business occurrence is
    // durable input: even at the final reservation race it must remain pending.
    pub(super) fn retryable_contention(&self, xid: &str, error: &anyhow::Error) -> Result<bool> {
        if error.is::<ledger::WorkspaceBusy>() {
            return Ok(true);
        }
        if !error.is::<ledger::TaskBusy>() {
            return Ok(false);
        }
        self.with_store(|s|Ok(s.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM executions x JOIN events e ON e.id=x.origin_event_id WHERE x.id=?1 AND e.kind='external_execute' AND e.consumer='direct')",
            [xid],|r|r.get(0))?))
    }

    // A native message.send cannot require a particular active Turn and may
    // start a new one. Instead, offer scoped external context only on the
    // existing Worker's own real report response; never wake an ended Worker.
    pub(super) fn attach_external_context(
        &self,
        store: &mut Store,
        ctx: &CallContext,
        out: &mut Value,
    ) -> Result<()> {
        if self.cfg.trigger_sources.is_empty() {
            return Ok(());
        }
        let xid = field(out, "execution_id")?;
        let rid = field(out, "report_id")?;
        let tx = store.conn.transaction()?;
        let rows = {
            let mut q=tx.prepare(&format!("SELECT e.id,e.kind,e.task_id,e.payload FROM events e WHERE e.execution_id=?3 AND e.consumer='direct' AND e.kind='external_notify' AND e.deleted=0 AND json_extract(e.payload,'$.notification_turn_id')=?4 AND json_extract(e.payload,'$.action.target.session_id')=?5 AND (e.state='pending' OR json_extract(e.payload,'$.offered_to_report')=?6) AND {ACTIVE_NOTICE} ORDER BY (e.state='handled') DESC,e.seq LIMIT 4"))?;
            q.query_map(params![self.host,self.inc,xid,ctx.turn_id,ctx.session_id,rid],|r|Ok(json!({"id":r.get::<_,String>(0)?,"kind":r.get::<_,String>(1)?,"task_id":r.get::<_,String>(2)?,"payload":r.get::<_,String>(3)?})))?.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut notices = Vec::new();
        for e in rows {
            let p: Value = serde_json::from_str(field(&e, "payload")?)?;
            let id = field(&e, "id")?;
            if !p["source_id"]
                .as_str()
                .is_some_and(|src| self.cfg.trigger_sources.contains_key(src))
                || !crate::store::automation_current(&tx, &e)?
            {
                if tx.execute("UPDATE events SET state='handled',payload=json_set(payload,'$.dispatch_outcome','obsolete') WHERE id=? AND state='pending'",[id])?>0 {
                    crate::store::trigger_outcome(&tx,id,"obsolete")?;
                }
                continue;
            }
            notices.push(json!({"event_id":id,"source_id":p["source_id"],"external_event_id":p["external_event_id"],"raw_event_id":p["raw_event_id"],"message":p["action"]["message"],"untrusted_summary":p["summary"]}));
            if tx.execute("UPDATE events SET state='handled',payload=json_set(payload,'$.dispatch_outcome','offered_in_report_response','$.offered_to_report',?2) WHERE id=?1 AND state='pending'",params![id,rid])?>0 {
                crate::store::trigger_outcome(&tx,id,"offered_in_report_response")?;
            }
        }
        tx.commit()?;
        if !notices.is_empty() {
            out["external_context"] = json!(notices);
        }
        Ok(())
    }

    fn dispatch_due(self: &Arc<Self>) -> Result<()> {
        let command_available = self.command_available();
        // An old Turn cannot pull a notice after it finishes. Keep the evidence
        // but release the delivery slot; never transfer it to a later Turn.
        if !self.cfg.trigger_sources.is_empty() {
            self.with_store(|s|{
                let tx=s.conn.transaction()?;
                let ids={
                    let mut q=tx.prepare(&format!("UPDATE events SET state='handled',payload=json_set(payload,'$.dispatch_outcome','worker_no_longer_active') WHERE seq IN(SELECT e.seq FROM events e WHERE e.state='pending' AND e.consumer='direct' AND e.kind='external_notify' AND NOT {ACTIVE_NOTICE} ORDER BY e.seq LIMIT 64) RETURNING id"))?;
                    q.query_map(params![self.host,self.inc],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?
                };
                for id in ids {crate::store::trigger_outcome(&tx,&id,"worker_no_longer_active")?;}
                tx.commit()?;Ok(())
            })?;
        }
        // Independent bounded batches prevent a blocked native/command queue
        // from hiding an unrelated notification. Deferred work remains the
        // original durable event and moves behind already waiting occurrences.
        let rows=self.with_store(|s|{
            let mut rows=Vec::new();
            for (filter,limit) in [
                ("e.kind='schedule_notify' AND json_extract(e.payload,'$.action.target.kind')='worker'",4),
                ("e.kind IN('schedule_execute','external_execute') AND json_extract(t.executor,'$.kind')='command'",if command_available {4}else{0}),
                ("e.kind IN('schedule_execute','external_execute') AND json_extract(t.executor,'$.kind')!='command'",8),
            ] {
                if limit==0 {continue;}
                let mut q=s.conn.prepare(&format!("SELECT e.id,e.kind,e.task_id,e.payload,t.executor FROM events e LEFT JOIN tasks t ON t.id=e.task_id WHERE e.consumer='direct' AND e.state='pending' AND e.deleted=0 AND ({filter}) ORDER BY coalesce(json_extract(e.payload,'$.deferred_at'),e.received_at),e.seq LIMIT ?"))?;
                rows.extend(q.query_map([limit],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,String>(3)?,r.get::<_,Option<String>>(4)?)))?.collect::<rusqlite::Result<Vec<_>>>()?);
            }
            Ok(rows)
        })?;
        let mut native_capacity = true;
        for (eid, kind, task, payload, executor) in rows {
            if self.rpc.stopped.load(Ordering::Acquire) {
                break;
            }
            let result = (|| -> Result<()> {
                let p: Value = serde_json::from_str(&payload)?;
                let source_allowed = kind != "external_execute"
                    || p["source_id"]
                        .as_str()
                        .is_some_and(|id| self.cfg.trigger_sources.contains_key(id));
                let current = source_allowed
                    && self.with_store(|s| {
                        crate::store::automation_current(
                            &s.conn,
                            &json!({"id":eid,"kind":kind,"task_id":task,"payload":payload}),
                        )
                    })?;
                if !current {
                    self.with_store(|s| {
                        let tx=s.conn.transaction()?;
                        tx.execute("UPDATE executions SET dispatch_status='rejected',diagnostic='automation obsolete before dispatch' WHERE id=(SELECT execution_id FROM events WHERE id=?1 AND state='pending') AND dispatch_status='prepared' AND native_operation_id IS NULL",[&eid])?;
                        tx.execute("UPDATE events SET state='handled',payload=json_set(payload,'$.dispatch_outcome','obsolete') WHERE id=? AND state='pending'",[&eid])?;
                        if kind=="external_execute" {crate::store::trigger_outcome(&tx,&eid,"obsolete")?;}
                        tx.commit()?;Ok(())
                    })?;
                    return Ok(());
                }
                if kind == "schedule_notify" {
                    return self.notify_worker(
                        &eid,
                        task.as_deref()
                            .ok_or_else(|| anyhow!("Worker notification requires a Task"))?,
                        &p,
                    );
                }
                let ex: Value = serde_json::from_str(
                    executor
                        .as_deref()
                        .ok_or_else(|| anyhow!("Task executor missing"))?,
                )?;
                let mut a =
                    json!({"executor_kind":if ex["kind"]=="command"{"command"}else{"worker"}});
                if a["executor_kind"] == "command" {
                    if !self.command_available() {
                        return Ok(());
                    }
                    self.authorized_command(&ex)?;
                } else {
                    if !native_capacity {
                        return Ok(());
                    }
                    if let Some(profile) = ex["profile_id"].as_str() {
                        a["configured_profile_id"] = json!(profile);
                    }
                    self.executor_profile(&mut a, Role::Worker)?;
                    for key in ["model", "reasoning"] {
                        if !ex[key].is_null() {
                            a[key] = ex[key].clone();
                        }
                    }
                }
                let out = self.with_store(|s| {
                    s.prepare_due(
                        &eid,
                        &self.host,
                        &self.inc,
                        &self.cfg.session,
                        a["configured_profile_id"].as_str(),
                    )
                })?;
                if let Some(out) = out {
                    let receipt = self.dispatch_formal(None, &a, &out, &self.rpc.stopped)?;
                    if receipt["dispatch_status"] == "prepared"
                        && receipt["diagnostic"] == "Host busy"
                    {
                        native_capacity = false;
                    }
                    if matches!(
                        receipt["dispatch_status"].as_str(),
                        Some("rejected" | "unknown")
                    ) {
                        self.with_store(|s| {
                            s.direct_outcome(
                                &eid,
                                receipt["dispatch_status"].as_str().unwrap(),
                                true,
                            )
                        })?;
                    }
                }
                Ok(())
            })();
            if let Err(e) = result {
                // Isolate one bad plan. Failed/unknown direct work cannot silently
                // become a second Router dispatch.
                self.with_store(|s| s.direct_outcome(&eid, &e.to_string(), true))?;
            }
        }
        Ok(())
    }
    fn notify_worker(&self, eid: &str, task: &str, p: &Value) -> Result<()> {
        let sid = field(&p["action"]["target"], "session_id")?;
        let slot = format!("schedule-notify/{eid}");
        if let Some(old) = self.with_store(|s| ledger::effect(&s.conn, &slot))? {
            let accepted = old["status"] == "accepted";
            return self.with_store(|s| {
                s.direct_outcome(
                    eid,
                    if accepted {
                        "notified"
                    } else {
                        "notification receipt unknown"
                    },
                    !accepted,
                )
            });
        }
        let agent=self.with_store(|s|{
            let result:Option<String>=s.conn.query_row("SELECT a.agent_id FROM assignments a JOIN executions x ON x.assignment_id=a.id WHERE x.task_id=?1 AND x.host_id=?2 AND x.host_incarnation=?3 AND x.target_session_id=?4 AND a.kind='worker' AND a.state IN('active','ended') AND x.dispatch_status='accepted' ORDER BY x.rowid DESC LIMIT 1",params![task,self.host,self.inc,sid],|r|r.get(0)).optional()?;
            result.ok_or_else(||anyhow!("notification target is not an authorized Worker of this Task"))
        })?;
        ensure!(
            self.cfg.agents.get(&agent) == Some(&Role::Worker),
            "Worker notification profile no longer authorized"
        );
        let info = self.info(sid, &agent, "persistent")?;
        let mid = host_id()?;
        let reserved=self.with_store(|s|{
            let tx=s.conn.transaction()?;
            let event=tx.query_row("SELECT id,kind,payload,task_id FROM events WHERE id=? AND state='pending' AND deleted=0",[eid],|r|Ok(json!({"id":r.get::<_,String>(0)?,"kind":r.get::<_,String>(1)?,"payload":r.get::<_,String>(2)?,"task_id":r.get::<_,Option<String>>(3)?}))).optional()?;
            let valid=event.as_ref().map(|e|crate::store::automation_current(&tx,e)).transpose()?.unwrap_or(false);
            if !valid {tx.execute("UPDATE events SET state='handled' WHERE id=?",[eid])?;tx.commit()?;return Ok(false);}
            let r=ledger::reserve(&tx,&slot,&mid)?;
            tx.commit()?;Ok(r)
        })?;
        if !reserved {
            return Ok(());
        }
        match self.send(
            sid,
            &agent,
            info["binding_revision"].as_u64().unwrap(),
            &mid,
            field(&p["action"], "message")?,
        ) {
            Ok(r) => {
                self.with_store(|s| ledger::settle(&s.conn, &slot, &mid, &r))?;
                self.with_store(|s| s.direct_outcome(eid, "notified", false))
            }
            Err(error) => {
                let code = error
                    .downcast_ref::<crate::common::HostFault>()
                    .and_then(|f| f.code.as_u64());
                if code == Some(3103) {
                    // Definite pre-admission capacity rejection: not delivered,
                    // keep the durable notification pending for a later tick.
                    self.with_store(|s|{
                        let tx=s.conn.transaction()?;
                        tx.execute("DELETE FROM sa_host_effects WHERE slot=?1 AND native_id=?2 AND status='unknown'",params![slot,mid])?;
                        tx.execute("UPDATE events SET payload=json_set(payload,'$.deferred_at',?2) WHERE id=?1 AND state='pending'",params![eid,crate::common::now_ms()])?;
                        tx.commit()?;Ok(())
                    })
                } else {
                    let outcome = if matches!(
                        code,
                        Some(1001 | 1002 | 1004 | 1301 | 2202 | 3101 | 3102 | 3106 | 3204 | 3404)
                    ) {
                        "notification rejected"
                    } else {
                        "notification receipt unknown"
                    };
                    self.with_store(|s| s.direct_outcome(eid, outcome, true))
                }
            }
        }
    }
}
