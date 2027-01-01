//! Rejoin only Host-authored associations. A lost tool result is never permission to repeat it.
use super::*;
use rusqlite::{OptionalExtension, params};
impl Running {
    pub(super) fn reconcile_calls(&self, ended: Option<&str>) -> Result<()> {
        if ended.is_none() {
            self.with_store(|s| ledger::reject_abandoned_intents(s, &self.host, &self.inc))?;
        }
        // Upgraded legacy rows retain historical IDs, not executable work.
        let keys=self.with_store(|s|{let mut q=s.conn.prepare("SELECT e.id,e.task_message_id,e.host_incarnation,e.router_turn_id,e.native_call_id FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=?1 AND (?2 IS NULL OR (e.router_turn_id=?2 AND e.task_message_id IS NULL)) AND a.state!='retired' AND (e.execution_status NOT IN ('completed','failed','cancelled','not_executed') OR e.delivery_status='pending') AND e.dispatch_status!='rejected' AND e.native_call_id IS NOT NULL ORDER BY e.prepared_at")?;
            Ok(q.query_map(params![self.host,ended],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?)))?.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (eid, mid, inc, turn, call) in keys {
            if inc != self.inc {
                self.with_store(|s| {
                    ledger::note_recovery_problem(
                        s,
                        &eid,
                        true,
                        "old Host incarnation; not replayed",
                    )
                })?;
                continue;
            }
            // When a direct push was missed, the recorded parent tool_result may still expose
            // the genuine native ID. No text-parsing of model responses or positional guesses.
            let matched = (|| -> Result<()> {
                let mid = if let Some(mid) = mid {
                    mid
                } else {
                    let r = self.rpc.call(
                        "turn.result",
                        json!({"target":{"session_id":self.cfg.session},"turn_id":turn}),
                    )?;
                    self.match_session(&r, &self.cfg.session, &self.cfg.router)?;
                    ensure!(r["turn_id"] == turn, "wrong Router Turn");
                    let mid = association(&r, &self.cfg.session, &self.cfg.router, &call);
                    if let Some(mid) = mid {
                        mid
                    } else if denied_call(&r, &call) {
                        self.with_store(|s| {
                            s.dispatch_outcome(
                                &eid,
                                "rejected",
                                "Host denied the exact native tool call",
                            )
                        })?;
                        return Ok(());
                    } else {
                        bail!("native delegation not known; not replayed")
                    }
                };
                let r = self
                    .rpc
                    .call("session.delegations", json!({"task_message_id":mid}))?;
                ensure!(
                    r["host_id"] == self.host && r["host_incarnation"] == self.inc,
                    "foreign Host delegation lookup"
                );
                if r["lookup"]["status"] == "not_retained" {
                    self.with_store(|s| {
                        ledger::note_recovery_problem(
                            s,
                            &eid,
                            true,
                            "native delegation not retained",
                        )
                    })?;
                    return Ok(());
                }
                ensure!(
                    r["lookup"]["status"] == "found"
                        && r["lookup"]["delegation"]["task_message_id"] == mid,
                    "invalid delegation lookup"
                );
                self.observe_snapshot(&r["lookup"]["delegation"])
            })();
            if let Err(err) = matched {
                self.with_store(|s| {
                    ledger::note_recovery_problem(s, &eid, false, &err.to_string())
                })?;
            }
        }
        if ended.is_none() {
            self.reconcile_roots()?;
        }
        Ok(())
    }
    fn reconcile_roots(&self) -> Result<()> {
        let rows=self.with_store(|s|{
            let mut q=s.conn.prepare("SELECT e.id,e.native_operation_id,e.host_incarnation,json_extract(e.contract,'$.dispatch_message_id') FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=? AND e.dispatch_origin='root' AND e.native_operation_id IS NOT NULL AND e.dispatch_status!='rejected' AND e.execution_status IN('unknown','queued','running') AND a.state!='retired'")?;
            Ok(q.query_map([&self.host],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (eid, op, inc, mid) in rows {
            if inc != self.inc {
                self.with_store(|s| {
                    ledger::note_recovery_problem(
                        s,
                        &eid,
                        true,
                        "old native root incarnation; not replayed",
                    )?;
                    ledger::project_external_unknown(s, &eid, "native receipt unknown")
                })?;
                continue;
            }
            let result = (|| -> Result<()> {
                let r = self
                    .rpc
                    .call("session.delegations", json!({"task_message_id":mid}))?;
                ensure!(
                    r["host_id"] == self.host && r["host_incarnation"] == self.inc,
                    "foreign root delegation lookup"
                );
                if r["lookup"]["status"] == "not_retained" {
                    self.with_store(|s| {
                        ledger::note_recovery_problem(
                            s,
                            &eid,
                            true,
                            "root delegation receipt unknown; not replayed",
                        )?;
                        ledger::project_external_unknown(s, &eid, "native receipt unknown")
                    })?;
                    return Ok(());
                }
                let d = &r["lookup"]["delegation"];
                ensure!(
                    r["lookup"]["status"] == "found"
                        && d["automation_id"] == self.cfg.ext
                        && d["operation_id"] == op
                        && d["task_message_id"] == mid,
                    "root receipt mismatch"
                );
                self.observe_snapshot(d)
            })();
            if let Err(e) = result {
                self.with_store(|s| ledger::note_recovery_problem(s, &eid, false, &e.to_string()))?;
            }
        }
        Ok(())
    }
    pub(super) fn recover_maintenance(&self) -> Result<()> {
        // A lost creation or input is not replayable. Deferred candidates may later
        // be considered in a new scoped batch, not a resumed native side effect.
        self.with_store(|s|{
            let possible=s.conn.query_row("SELECT id FROM k_batches b WHERE (b.status='active' AND b.incarnation!=?1) OR (b.status='prepared' AND NOT EXISTS(SELECT 1 FROM sa_host_effects WHERE slot='maint-send/'||b.id)) LIMIT 1",[&self.inc],|r|r.get::<_,String>(0)).optional()?;
            if let Some(id)=possible{crate::knowledge::defer_batch(&s.conn,&id,"maintenance interrupted before settlement; requires a new explicit request")?}
            Ok(())
        })?;
        let row=self.with_store(|s|Ok(s.conn.query_row("SELECT id,session_id,agent_id,turn_id,incarnation,status FROM k_batches WHERE status IN ('active','settling') LIMIT 1",[],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?))).optional()?))?;
        let Some((bid, sid, agent, turn, inc, status)) = row else {
            return Ok(());
        };
        if status == "settling" {
            let tid = turn
                .as_deref()
                .ok_or_else(|| anyhow!("missing settled maintenance Turn"))?;
            self.with_store(|s| self.knowledge.settle_batch(s, &bid, &sid, tid, true))?;
            return Ok(());
        }
        ensure!(
            inc == self.inc,
            "maintenance session belonged to an earlier Host generation; not rerun"
        );
        let state = self.snapshot("session.state", &sid, &agent)?;
        let tid = turn
            .as_deref()
            .or_else(|| state["active_turn_id"].as_str())
            .or_else(|| state["last_result"]["turn_id"].as_str())
            .ok_or_else(|| anyhow!("maintenance turn not bound; not rerun"))?;
        let r = self.rpc.call(
            "turn.result",
            json!({"target":{"session_id":sid},"turn_id":tid}),
        )?;
        self.match_session(&r, &sid, &agent)?;
        ensure!(r["turn_id"] == tid, "wrong maintenance Turn");
        let effect = self
            .with_store(|s| ledger::effect(&s.conn, &format!("maint-send/{bid}")))?
            .ok_or_else(|| anyhow!("no known maintenance input"))?;
        ensure!(
            scheduler::has_bound_input(&r, field(&effect, "id")?, &self.cfg.ext),
            "no retained matching maintenance input"
        );
        self.with_store(|s| {
            s.conn.execute(
                "UPDATE k_batches SET turn_id=? WHERE id=? AND (turn_id IS NULL OR turn_id=?)",
                params![tid, bid, tid],
            )?;
            Ok(())
        })?;
        if let Some(outcome) = scheduler::terminal(&r) {
            self.with_store(|s| {
                self.knowledge
                    .settle_batch(s, &bid, &sid, tid, outcome == "completed")
            })?;
            self.schedule();
        }
        Ok(())
    }
    pub(super) fn recover_claims(&self, state: &Value) -> Result<()> {
        let txns=self.with_store(|s|{let mut q=s.conn.prepare("SELECT DISTINCT claim_host,claim_turn FROM events WHERE state='claimed' AND claim_session=?")?;
            Ok(q.query_map([&self.cfg.session],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?)})?;
        let mut first_error = None;
        for (inc, turn) in txns {
            if state["active_turn_id"] == turn {
                continue;
            }
            let checked = (|| -> Result<bool> {
                let result = self.rpc.call(
                    "turn.result",
                    json!({"target":{"session_id":self.cfg.session},"turn_id":turn}),
                )?;
                self.match_session(&result, &self.cfg.session, &self.cfg.router)?;
                Ok(result["turn_id"] == turn && scheduler::terminal(&result).is_some())
            })();
            match checked {
                Ok(true) => {
                    self.with_store(|s| s.release_turn(&inc, &self.cfg.session, &turn))?;
                }
                Ok(false) => {}
                // An unretained/invalid Turn is not a confirmed terminal Turn.
                // Keep its claim, but do not let it block other known terminal claims.
                Err(err) => {
                    first_error.get_or_insert(err);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}
pub(super) fn denied_call(r: &Value, call: &str) -> bool {
    r["records"].as_array().is_some_and(|rows| {
        rows.iter().any(|row| {
            row["kind"] == "tool_result"
                && row["name"] == "agent"
                && row["tool_call_id"] == call
                && row["result"]["outcome"] == "denied"
        })
    })
}
pub(super) fn association(r: &Value, sid: &str, agent: &str, call: &str) -> Option<String> {
    let turn = r["turn_id"].as_str()?;
    for row in r["records"].as_array()? {
        if row["kind"] != "tool_result"
            || row["tool_call_id"] != call
            || !matches!(row["name"].as_str(), Some("agent" | "superagent_assign"))
        {
            continue;
        }
        let mut links = row["delegations"].as_array()?.iter().filter(|v| {
            v["origin"]["turn_id"] == turn
                && v["origin"]["tool_call_id"] == call
                && v["parent"]["session_id"] == sid
                && v["parent"]["agent_id"] == agent
        });
        let first = links.next()?;
        if links.next().is_none() {
            return first["task_message_id"].as_str().map(str::to_owned);
        }
    }
    None
}
