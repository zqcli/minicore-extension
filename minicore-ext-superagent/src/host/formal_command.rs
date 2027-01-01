//! Run a locally authorized command as the same formal Execution, without a fabricated Agent/Turn.
use super::*;
use rusqlite::{OptionalExtension, params};

const MAX_COMMANDS: usize = 4;
impl Running {
    pub(super) fn command_available(&self) -> bool {
        self.commands_inflight.lock().unwrap().len() < MAX_COMMANDS
    }
    pub(super) fn dispatch_command(
        self: &Arc<Self>,
        caller: Option<&CallContext>,
        eid: &str,
        cancel: &AtomicBool,
    ) -> Result<Value> {
        let preflight = (|| -> Result<command::CommandSpec> {
            let contract = self.with_store(|s| {
                let raw: String = s.conn.query_row(
                    "SELECT contract FROM executions WHERE id=? AND dispatch_origin='command'",
                    [eid],
                    |r| r.get(0),
                )?;
                Ok(serde_json::from_str::<Value>(&raw)?)
            })?;
            let spec = self.authorized_command(&contract["task_executor"])?;
            ensure!(
                spec.program.is_file(),
                "registered command program is unavailable"
            );
            ensure!(
                !cancel.load(Ordering::Acquire),
                "cancelled before script dispatch"
            );
            Ok(spec)
        })();
        let spec = match preflight {
            Ok(v) => v,
            Err(e) => {
                self.reject_formal(caller, eid, &e.to_string())?;
                return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
            }
        };
        let flag = Arc::new(AtomicBool::new(false));
        {
            let mut running = self.commands_inflight.lock().unwrap();
            if running.contains_key(eid) {
                drop(running);
                return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
            }
            if running.len() >= MAX_COMMANDS {
                drop(running);
                if caller.is_none() {
                    self.with_store(|s| s.defer_due(eid, "command capacity full"))?;
                } else {
                    self.reject_formal(caller, eid, "command capacity full")?;
                }
                return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
            }
            running.insert(eid.to_owned(), flag.clone());
        }
        let reserved = (|| -> Result<bool> {
            let op = host_id()?;
            let cwd = spec.cwd.canonicalize()?;
            let workspace = cwd
                .to_str()
                .ok_or_else(|| anyhow!("non-UTF8 command workspace"))?;
            self.with_store(|s|{
                let tx=s.conn.transaction()?;
                ledger::check_dispatch_intent(&tx,caller,eid)?;
                ledger::check_task_slot(&tx,eid)?;
                ledger::check_write_slot(&tx,eid,workspace)?;
                ensure!(!cancel.load(Ordering::Acquire),"cancelled before command reservation");
                let n=tx.execute("UPDATE executions SET native_operation_id=?2,contract=json_set(contract,'$.native_policy',json_object('write_root',?3)) WHERE id=?1 AND dispatch_origin='command' AND dispatch_status='prepared' AND native_operation_id IS NULL",params![eid,op,workspace])?;
                tx.execute("UPDATE assignments SET workspace=?2 WHERE id=(SELECT assignment_id FROM executions WHERE id=?1)",params![eid,workspace])?;
                tx.commit()?;Ok(n==1)
            })
        })();
        match reserved {
            Ok(true) => {}
            other => {
                self.commands_inflight.lock().unwrap().remove(eid);
                if let Err(e) = other {
                    if caller.is_none() && self.retryable_contention(eid, &e)? {
                        self.with_store(|s| s.defer_due(eid, &e.to_string()))?;
                    } else {
                        self.reject_formal(caller, eid, &e.to_string())?;
                    }
                }
                return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
            }
        }
        if cancel.load(Ordering::Acquire) {
            self.commands_inflight.lock().unwrap().remove(eid);
            self.with_store(|s| {
                s.dispatch_outcome(eid, "rejected", "cancelled before command spawn")
            })?;
            return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
        }
        // The child is created after durable reservation, outside SQLite. A
        // spawn/wrapper error can be ambiguous, so it never triggers a retry.
        let child = match spec.start() {
            Ok(c) => c,
            Err(e) => {
                self.commands_inflight.lock().unwrap().remove(eid);
                self.command_unknown(eid, &e.to_string())?;
                return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
            }
        };
        let start = self.with_store(|s| s.command_started(eid));
        let app = self.clone();
        let id = eid.to_owned();
        // On start-record failure, still own and stop the actual child.
        if start.is_err() {
            flag.store(true, Ordering::Release);
        }
        thread::spawn(move || {
            struct Clear<'a>(&'a Running, &'a str);
            impl Drop for Clear<'_> {
                fn drop(&mut self) {
                    self.0.commands_inflight.lock().unwrap().remove(self.1);
                    self.0.schedule();
                }
            }
            let _clear = Clear(&app, &id);
            let outcome = child
                .wait(|| flag.load(Ordering::Acquire) || app.rpc.stopped.load(Ordering::Acquire));
            let saved = match outcome {
                Ok(result) => {
                    let status = match result.status {
                        "timed_out" => "failed",
                        s => s,
                    };
                    serde_json::to_value(&result)
                        .map_err(Into::into)
                        .and_then(|details| {
                            app.with_store(|s| s.command_settled(&id, status, &details))
                        })
                }
                Err(e) => app.command_unknown(&id, &e.to_string()),
            };
            if let Err(e) = saved {
                let _ = app.command_unknown(&id, &e.to_string());
            }
        });
        start?;
        self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0))
    }
    fn command_unknown(&self, eid: &str, detail: &str) -> Result<()> {
        let event=self.with_store(|s|{
            s.conn.execute("UPDATE executions SET dispatch_status='unknown',execution_status='unknown',diagnostic=?2 WHERE id=?1 AND dispatch_origin='command' AND execution_status IN('queued','running','unknown')",params![eid,detail])?;
            // No terminal Report can be invented for a lost process receipt.
            // Tell Router once for the precise manually delegated execution.
            s.conn.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,external_event_id,received_at,reply_to,task_id,execution_id,priority,state) SELECT ?2,v.thread_id,'internal','execution_status','脚本执行结果未知，请核对实际记录，不要重复执行',json_object('execution_id',x.id,'status','unknown'),'owner','execution_unknown',x.id,?3,v.id,x.task_id,x.id,2,'pending' FROM executions x JOIN events v ON v.id=x.origin_event_id WHERE x.id=?1 AND x.dispatch_status='unknown' AND v.kind NOT IN('schedule_execute','external_execute') ON CONFLICT(source_key,external_event_id) WHERE external_event_id IS NOT NULL DO NOTHING",params![eid,crate::common::id(),crate::common::now_ms()])?;
            Ok(s.conn.query_row("SELECT e.origin_event_id FROM executions e JOIN events v ON v.id=e.origin_event_id WHERE e.id=?1 AND v.kind IN('schedule_execute','external_execute')",[eid],|r|r.get::<_,String>(0)).optional()?)
        })?;
        if let Some(e) = event {
            self.with_store(|s| s.direct_outcome(&e, "command receipt unknown", true))?;
        }
        Ok(())
    }
    pub(super) fn stop_commands(&self) -> Result<()> {
        let ids=self.with_store(|s|{
            let mut q=s.conn.prepare("SELECT id FROM executions WHERE dispatch_origin='command' AND stop_requested=1 AND execution_status='running'")?;
            Ok(q.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        let active = self.commands_inflight.lock().unwrap();
        for id in ids {
            if let Some(flag) = active.get(&id) {
                flag.store(true, Ordering::Release);
            }
        }
        Ok(())
    }
    pub(super) fn inspect_or_stop_command(&self, method: &str, p: &Value) -> Result<Option<Value>> {
        let eid = field(p, "execution_id")?;
        let row=self.with_store(|s|Ok(s.conn.query_row("SELECT execution_status,dispatch_status,diagnostic,(SELECT details FROM reports WHERE execution_id=?1 ORDER BY rowid DESC LIMIT 1) FROM executions WHERE id=?1 AND dispatch_origin='command'",[eid],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<String>>(3)?))).optional()?))?;
        let Some((status, dispatch, diagnostic, details)) = row else {
            return Ok(None);
        };
        let flag = self.commands_inflight.lock().unwrap().get(eid).cloned();
        let live = flag.is_some() && status == "running";
        let can_retire = flag.is_none()
            && dispatch == "unknown"
            && self.with_store(|s| s.can_retire_unknown_execution(eid, &self.host, &self.inc))?;

        if method == "stop_execution" {
            ensure!(
                p.get("expected_turn_id").is_some_and(Value::is_null) && live,
                "no owned running command to stop"
            );
            field(p, "operation_id")?;
            self.with_store(|s|{s.conn.execute("UPDATE executions SET stop_requested=1 WHERE id=? AND dispatch_origin='command' AND execution_status='running'",[eid])?;Ok(())})?;
            flag.unwrap().store(true, Ordering::Release);
            return Ok(Some(
                json!({"execution_id":eid,"status":"command_stop_requested","turn_id":null,"stop_requested":true}),
            ));
        }
        let details: Option<Value> = details.map(|v| serde_json::from_str(&v)).transpose()?;
        let rows = details
            .as_ref()
            .map(|v| vec![json!({"kind":"command_result","text":v.to_string()})])
            .unwrap_or_default();
        Ok(Some(
            json!({"execution_id":eid,"dispatch_origin":"command","role":"command","status":status,"execution_status":status,"dispatch_status":dispatch,"turn_id":null,"session_id":null,"is_live":live,"can_retire_unknown":can_retire,"details":details,"diagnostic":diagnostic,"rows":rows,"next_cursor":null,"read_only":true}),
        ))
    }
}
