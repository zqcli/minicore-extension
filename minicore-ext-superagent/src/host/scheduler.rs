//! Single, event-driven front Router. Host owns execution, SQLite owns input and business slots.
use super::*;
use rusqlite::{OptionalExtension, params};
use std::time::Instant;

impl Running {
    pub(super) fn run_scheduler(
        self: &Arc<Self>,
        rx: mpsc::Receiver<(String, Value)>,
    ) -> Result<()> {
        let mut sub = String::new();
        let mut next = Instant::now();
        let mut next_observation = next;
        let mut last_context = Instant::now().checked_sub(Duration::from_secs(90)).unwrap();
        let mut last_index = last_context;
        while !self.rpc.stopped.load(Ordering::Acquire) {
            if Instant::now() >= next {
                let result = (|| {
                    self.with_store(|s| s.fire_due(crate::common::now_ms()))?;
                    self.direct_schedule();
                    self.stop_commands()?;
                    let validated = self.verify_router_binding();
                    self.verified.store(validated.is_ok(), Ordering::Release);
                    let (info, state) = validated?;
                    self.remember_state(&json!({"kind":"session.state","host_id":self.host,"host_incarnation":self.inc,"agent_id":self.cfg.router,"session_id":self.cfg.session,"data":state}));
                    let idle = runtime::idle_native(&state);
                    // An unretained old Turn must not stop unrelated new inputs from being accepted or woken.
                    let recovered = self.recover_claims(&state);
                    self.status.lock().unwrap()["claim_recovery_error"] =
                        json!(recovered.err().map(|e| e.to_string()));
                    let ctx = if last_context.elapsed() >= Duration::from_secs(30) {
                        last_context = Instant::now();
                        Some(self.snapshot("session.context", &self.cfg.session, &self.cfg.router))
                    } else {
                        None
                    };
                    {
                        let mut status = self.status.lock().unwrap();
                        status["state"] = state["status"].clone();
                        status["active_turn_id"] = state["active_turn_id"].clone();
                        status["checked_at"] = json!(crate::common::now_ms());
                        status["pending_approvals"] =
                            json!(state["pending_interactions"].as_array().map(Vec::len));
                        status["error"] = Value::Null;
                        if let Some(ctx) = ctx {
                            match ctx {
                                Ok(v) => {
                                    status["context"] = v;
                                    status["context_error"] = Value::Null
                                }
                                Err(e) => {
                                    status["context"] = Value::Null;
                                    status["context_error"] = json!(e.to_string())
                                }
                            }
                        }
                    }
                    let pending = self.with_store(|s| s.pending_count())?;
                    // The durable inbox needs only the directly verified root
                    // and its actual idle state. A bounded observation baseline
                    // can fail to encode a long history even on a healthy Host.
                    // Never make that refresh a prerequisite for user input.
                    let wake = if pending > 0 && idle {
                        self.wake(&info, &state)
                    } else {
                        Ok(())
                    };
                    if (self.resync.load(Ordering::Acquire) || sub.is_empty())
                        && Instant::now() >= next_observation
                    {
                        self.refresh_observation(&mut sub);
                        // A high-frequency tool/IPC tick must not spin another
                        // expensive baseline request after an observation loss.
                        next_observation = Instant::now() + Duration::from_secs(3);
                    }
                    self.stop_requested()?;
                    if idle && pending == 0 && last_index.elapsed() >= Duration::from_secs(30) {
                        last_index = Instant::now();
                        let refresh = self.with_store(|s| self.knowledge.refresh_slice(s));
                        self.status.lock().unwrap()["knowledge_index_error"] =
                            json!(refresh.err().map(|e| e.to_string()));
                    }
                    // Without a fresh observation, we do not have a reliable
                    // foreground-busy projection for new maintenance admission.
                    if self.observation_current()
                        && let Err(e) = self.maintenance(idle, pending)
                    {
                        self.status.lock().unwrap()["maintenance_error"] = json!(e.to_string());
                    }
                    wake
                })();
                if let Err(e) = result {
                    self.verified.store(false, Ordering::Release);
                    self.status.lock().unwrap()["error"] = json!(e.to_string());
                }
                next = Instant::now()
                    + Duration::from_secs(if !self.verified.load(Ordering::Acquire) {
                        3
                    } else {
                        5
                    });
            }
            match rx.recv_timeout(
                next.saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(350)),
            ) {
                Ok((method, p)) => {
                    if method == "tick" {
                        next = Instant::now();
                        continue;
                    }
                    if p["subscription_id"] != sub || sub.is_empty() {
                        continue;
                    }
                    if method == "events.resync_required" {
                        self.resync.store(true, Ordering::Release);
                        note_observation_resync(&mut self.status.lock().unwrap(), &p);
                        next = Instant::now();
                        continue;
                    }
                    if method == "events.push" {
                        let e = &p["event"];
                        if let Err(err) = self.apply_observation_state(e) {
                            self.resync.store(true, Ordering::Release);
                            self.status.lock().unwrap()["observation_error"] =
                                json!(err.to_string());
                            next = Instant::now();
                        }
                        if e["kind"] == "delegation.state" && e["execution"]["status"] == "running"
                        {
                            next = Instant::now();
                        }
                        if (e["kind"] == "turn.finished" || e["kind"] == "message.bound")
                            && let Err(err) = self.maintenance_event(e)
                        {
                            self.status.lock().unwrap()["maintenance_error"] =
                                json!(err.to_string());
                        }
                        if e["kind"] == "turn.finished"
                            && e["session_id"] == self.cfg.session
                            && let Some(turn) = e["turn_id"].as_str()
                            && let Err(err) = self.reconcile_calls(Some(turn))
                        {
                            self.status.lock().unwrap()["dispatch_recovery_error"] =
                                json!(err.to_string());
                        }
                        if e["session_id"] == self.cfg.session
                            && (e["kind"] == "turn.finished"
                                || e["kind"] == "session.state" && e["data"]["status"] == "idle")
                        {
                            next = Instant::now();
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        while self.direct_dispatching.load(Ordering::Acquire)
            || !self.commands_inflight.lock().unwrap().is_empty()
        {
            thread::sleep(Duration::from_millis(40));
        }
        Ok(())
    }
    pub(super) fn observation_current(&self) -> bool {
        !self.resync.load(Ordering::Acquire)
            && self.status.lock().unwrap()["observation_ready"] == true
    }

    fn apply_observation_state(&self, e: &Value) -> Result<()> {
        match e["kind"].as_str() {
            Some("session.state") => self.remember_state(e),
            Some("delegation.state") => self.observe_snapshot(e)?,
            _ => {}
        }
        Ok(())
    }

    fn refresh_observation(&self, sub: &mut String) {
        self.status.lock().unwrap()["observation_ready"] = json!(false);
        self.resync.swap(false, Ordering::AcqRel);
        let observed = (|| {
            if !sub.is_empty() {
                self.rpc
                    .call("events.unsubscribe", json!({"subscription_id":sub}))?;
                sub.clear();
            }
            let r = self
                .rpc
                .call("events.subscribe", observation_request(&self.host))?;
            *sub = field(&r, "subscription_id")?.into();
            ensure!(
                r["initial_states"].is_array(),
                "invalid subscription baseline"
            );
            self.executor_states.lock().unwrap().clear();
            for state in r["initial_states"].as_array().unwrap() {
                self.apply_observation_state(state)?;
            }
            // Broad current state may omit an idle Router. Keep its exact
            // native observation rather than infer idle from that absence.
            if !self
                .executor_states
                .lock()
                .unwrap()
                .contains_key(&self.cfg.session)
            {
                let data = self.snapshot("session.state", &self.cfg.session, &self.cfg.router)?;
                self.remember_state(&json!({"kind":"session.state","host_id":self.host,"host_incarnation":self.inc,"agent_id":self.cfg.router,"session_id":self.cfg.session,"data":data}));
            }
            Ok::<(), anyhow::Error>(())
        })();
        // Absence from current state does not settle a business execution.
        // Reconcile only outstanding exact native receipts, regardless of
        // whether this observation succeeded. Do not fetch historical rosters.
        let recovered = self.reconcile_calls(None);
        // Existing maintenance may already have finished while observation
        // was unavailable. Exact recovery settles it; it does not admit a
        // new background batch on an incomplete foreground projection.
        if let Err(err) = self.recover_maintenance() {
            self.status.lock().unwrap()["maintenance_error"] = json!(err.to_string());
        }
        if observed.is_err() || recovered.is_err() {
            self.resync.store(true, Ordering::Release);
        }
        let mut status = self.status.lock().unwrap();
        status["observation_ready"] = json!(observed.is_ok() && recovered.is_ok());
        status["observation_error"] = json!(observed.err().map(|e| e.to_string()));
        status["dispatch_recovery_error"] = json!(recovered.err().map(|e| e.to_string()));
    }

    fn wake(&self, info: &Value, state: &Value) -> Result<()> {
        let key=self.with_store(|s|Ok(s.conn.query_row("SELECT e.id FROM events e LEFT JOIN sa_host_effects h ON h.slot='router-wake/'||e.id WHERE e.state='pending' AND e.priority IN(1,2) AND e.deleted=0 AND e.consumer='router' ORDER BY (h.slot IS NOT NULL),e.seq LIMIT 1",[],|r|r.get::<_,String>(0)).optional()?))?;
        let Some(eid) = key else { return Ok(()) };
        let mut slot = format!("router-wake/{eid}");
        let id = host_id()?;
        if let Some(prev) = self.with_store(|s| ledger::effect(&s.conn, &slot))? {
            let tid = state["last_result"]["turn_id"].as_str();
            if let Some(tid) = tid
                && prev["status"] == "accepted"
            {
                let end = self.rpc.call(
                    "turn.result",
                    json!({"target":{"session_id":self.cfg.session},"turn_id":tid}),
                )?;
                self.match_session(&end, &self.cfg.session, &self.cfg.router)?;
                if end["turn_id"] != tid
                    || terminal(&end).is_none()
                    || !has_bound_input(&end, field(&prev, "id")?, &self.cfg.ext)
                {
                    return Ok(());
                }
                // Retry once only for the specific confirmed terminal turn that consumed this wake.
                slot = format!("{slot}/after/{tid}");
            } else {
                self.status.lock().unwrap()["wake"] =
                    json!("previous wake outcome unknown; not resent");
                return Ok(());
            }
        }
        if !self.with_store(|s| ledger::reserve(&s.conn, &slot, &id))? {
            return Ok(());
        }
        let res=self.send(&self.cfg.session,&self.cfg.router,info["binding_revision"].as_u64().unwrap(),&id,"Superagent 收件箱唤醒。使用 superagent_inbox 领取待处理输入。此次唤醒本身不授予任何操作权限。")?;
        self.with_store(|s| ledger::settle(&s.conn, &slot, &id, &res))
    }
    fn stop_requested(&self) -> Result<()> {
        let rows=self.with_store(|s|{let mut q=s.conn.prepare("SELECT id,execution_turn_id FROM executions WHERE host_id=? AND host_incarnation=? AND execution_status='running' AND stop_requested=1 AND execution_turn_id IS NOT NULL ORDER BY prepared_at LIMIT 8")?;
            Ok(q.query_map(params![self.host,self.inc],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (id, tid) in rows {
            let p = json!({"execution_id":id,"expected_turn_id":tid,"operation_id":format!("task-cancel/{id}/{tid}")});
            if let Err(e) = self.inspect_or_stop("stop_execution", &p) {
                self.status.lock().unwrap()["stop_error"] = json!(e.to_string());
            }
        }
        Ok(())
    }
    pub(super) fn ipc(&self, method: &str, p: Value) -> Result<Value> {
        ensure!(
            !self.rpc.stopped.load(Ordering::Acquire),
            "backend stopping"
        );
        if method == "trigger_sources" {
            return Ok(self.trigger_sources());
        }
        if method == "trigger_action" && p["action"] == "resume" {
            self.validate_trigger_resume(&p)?;
        }
        if method == "active_executors" {
            return self.executors(&p);
        }
        if method == "retire_unknown_execution" {
            ensure!(
                p["confirm"] == true
                    && self.verified.load(Ordering::Acquire)
                    && self.observation_current(),
                "explicit confirmation and current Host required"
            );
            let id = field(&p, "execution_id")?;
            let result =
                self.with_store(|s| s.retire_unknown_execution(id, &self.host, &self.inc))?;
            self.schedule();
            return Ok(result);
        }
        if matches!(method, "inspect_execution" | "stop_execution") {
            if let Some(command) = self.inspect_or_stop_command(method, &p)? {
                return Ok(command);
            }
            return self.inspect_or_stop(method, &p);
        }
        if method == "memory_change" && p["action"] == "run_maintenance" {
            return self.request_maintenance(&p);
        }
        if method == "search" && p["search_mode"] == "hybrid" {
            return self.hybrid_recall(None, &p, None);
        }
        let mut result =
            self.with_store(|s| crate::tools::ipc_dispatch(s, &self.knowledge, method, p))?;
        if method == "task_detail"
            && result["execution"]["dispatch_origin"] == "command"
            && let Some(id) = result["execution"]["id"].as_str()
        {
            result["execution"]["is_live"] =
                json!(self.commands_inflight.lock().unwrap().contains_key(id));
        }
        if method == "status" {
            let mut host = self.status.lock().unwrap().clone();
            result["generation"] = json!(self.cfg.instance);
            result["host_id"] = json!(self.host);
            result["host_incarnation"] = json!(self.inc);
            result["host_ready"] = json!(self.verified.load(Ordering::Acquire));
            let observation_ready = self.observation_current();
            result["observation_ready"] = json!(observation_ready);
            host["observation_ready"] = json!(observation_ready);
            result["router"] = host;
            result["semantic_recall"] = self.semantic_status.lock().unwrap().clone();
        } else if matches!(
            method,
            "chat_send" | "decide" | "task_action" | "memory_change" | "trigger_action"
        ) {
            self.schedule()
        }
        Ok(result)
    }
    pub(super) fn owns_formal_delegation(&self, d: &Value, mid: &str) -> Result<bool> {
        self.with_store(|s|{
            let row=s.conn.query_row("SELECT dispatch_origin,native_operation_id FROM executions WHERE host_id=?1 AND host_incarnation=?2 AND task_message_id=?3",params![self.host,self.inc,mid],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?))).optional()?;
            Ok(match row {
                Some((kind,op)) if kind=="root" => d["automation_id"]==self.cfg.ext&&d["caller"].is_null()&&d["origin"].is_null()&&d["operation_id"].as_str()==op.as_deref(),
                Some((kind,_)) if kind=="live" => d["caller"]["agent_id"]==self.cfg.router&&d["caller"]["session_id"]==self.cfg.session,
                _=>false
            })
        })
    }
    fn match_queued(&self, d: &Value, sid: &str, agent: &str, mid: &str) -> Result<()> {
        ensure!(
            d["host_id"] == self.host
                && d["host_incarnation"] == self.inc
                && self.owns_formal_delegation(d, mid)?
                && queued_for(d, sid, agent, mid),
            "queued delegation changed; refresh execution before stopping"
        );
        Ok(())
    }
    fn inspect_or_stop(&self, m: &str, p: &Value) -> Result<Value> {
        let eid = field(p, "execution_id")?;
        if m == "inspect_execution"
            && self.verified.load(Ordering::Acquire)
            && self.observation_current()
            && self.with_store(|s| s.can_retire_unknown_execution(eid, &self.host, &self.inc))?
        {
            return Ok(
                json!({"execution_id":eid,"can_retire_unknown":true,"status":"unknown","rows":[],"next_cursor":Value::Null,"read_only":true}),
            );
        }
        let (agent,sid,turn,mid,execution_status)=self.with_store(|s|{
            Ok(s.conn.query_row("SELECT a.agent_id,e.target_session_id,e.execution_turn_id,e.task_message_id,e.execution_status FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.id=?3 AND e.dispatch_status='accepted'",params![self.host,self.inc,eid],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?)))?)
        })?;
        ensure!(sid != self.cfg.session, "refusing to target Router");
        if m == "inspect_execution" {
            let tid = turn.ok_or_else(|| anyhow!("no exact execution Turn available"))?;
            ensure!(
                p["turn_id"].as_str().is_none_or(|v| v == tid),
                "unknown execution Turn"
            );
            if matches!(execution_status.as_str(), "running" | "queued" | "unknown") {
                // turn.result only returns retained terminal Turns. First
                // establish the exact current delegation before presenting a
                // live read-only snapshot; a Session can have unrelated Turns.
                let snap = self
                    .rpc
                    .call("session.delegations", json!({"task_message_id":mid}))?;
                let d = &snap["lookup"]["delegation"];
                ensure!(
                    snap["lookup"]["status"] == "found"
                        && d["host_id"] == self.host
                        && d["host_incarnation"] == self.inc
                        && self.owns_formal_delegation(d, &mid)?
                        && d["task_message_id"] == mid
                        && d["target"]["session_id"] == sid
                        && d["target"]["agent_id"] == agent
                        && d["execution"]["turn_id"] == tid,
                    "exact delegation not available"
                );
                if d["execution"]["status"] == "running" {
                    let state = self.snapshot("session.state", &sid, &agent)?;
                    if state["active_turn_id"] == tid {
                        let mut out = inspect_records(&json!({"records":[]}), p)?;
                        out["execution_id"] = json!(eid);
                        out["turn_id"] = json!(tid);
                        out["session_id"] = json!(sid);
                        out["status"] = state["status"].clone();
                        out["execution_status"] = json!("running");
                        out["checked_at"] = json!(crate::common::now_ms());
                        out["pending_approvals"] =
                            json!(state["pending_interactions"].as_array().map(Vec::len));
                        out["records_available"] = json!(false);
                        out["note"] = json!(
                            "Turn is active; terminal records are unavailable. F6 returns to native observation."
                        );
                        return Ok(out);
                    }
                }
                // A Turn may have ended between the two exact reads. The
                // original Turn result (or its real fault) remains authoritative.
            }
            let result = self.rpc.call(
                "turn.result",
                json!({"target":{"session_id":sid},"turn_id":tid}),
            )?;
            self.match_session(&result, &sid, &agent)?;
            ensure!(result["turn_id"] == tid, "unrelated Turn");
            let mut out = inspect_records(&result, p)?;
            out["execution_id"] = json!(eid);
            out["turn_id"] = json!(tid);
            out["status"] = json!(terminal(&result));
            return Ok(out);
        }
        let op = field(p, "operation_id")?;
        ensure!(
            op.len() <= 256 && p.get("expected_turn_id").is_some(),
            "explicit stop binding and operation required"
        );
        if p["expected_turn_id"].is_null() {
            let slot = format!("queued-stop/{eid}/{op}");
            if let Some(done) = self.with_store(|s| ledger::effect(&s.conn, &slot))? {
                return Ok(serde_json::from_str(field(&done, "receipt")?)?);
            }
            ensure!(
                turn.is_none(),
                "queued execution already acquired a Turn; refresh"
            );
            let snap = self
                .rpc
                .call("session.delegations", json!({"task_message_id":mid}))?;
            let d = &snap["lookup"]["delegation"];
            self.match_queued(d, &sid, &agent, &mid)?;
            let ack = json!({"execution_id":eid,"status":"queued_stop_requested","turn_id":Value::Null,"turn_state":"queued","stop_requested":true});
            self.with_store(|s|{
                let tx=s.conn.transaction()?;
                if ledger::reserve(&tx,&slot,op)?{
                    let n=tx.execute("UPDATE executions SET stop_requested=1 WHERE id=?1 AND target_session_id=?2 AND task_message_id=?3 AND dispatch_status='accepted' AND execution_status='queued' AND execution_turn_id IS NULL",params![eid,sid,mid])?;
                    ensure!(n==1,"queued status changed; refresh execution before stopping");
                    ledger::settle(&tx,&slot,op,&ack)?;
                }
                tx.commit()?;Ok(())
            })?;
            self.schedule();
            return Ok(ack);
        }
        let tid = turn.ok_or_else(|| anyhow!("no exact execution Turn available"))?;
        ensure!(p["expected_turn_id"] == tid, "stop Turn no longer matches");
        let slot = format!("stop/{eid}/{tid}/{op}");
        if let Some(existing) = self.with_store(|s| ledger::effect(&s.conn, &slot))? {
            return if existing["status"] == "accepted" {
                Ok(serde_json::from_str(field(&existing, "receipt")?)?)
            } else {
                bail!("stop receipt unknown; not replaying")
            };
        }
        let snap = self
            .rpc
            .call("session.delegations", json!({"task_message_id":mid}))?;
        let d = &snap["lookup"]["delegation"];
        ensure!(
            snap["lookup"]["status"] == "found"
                && d["host_incarnation"] == self.inc
                && d["host_id"] == self.host
                && d["task_message_id"] == mid
                && self.owns_formal_delegation(d, &mid)?
                && d["target"]["session_id"] == sid
                && d["target"]["agent_id"] == agent
                && d["execution"]["status"] == "running"
                && d["execution"]["turn_id"] == tid,
            "exact delegation not running"
        );
        let state = self.snapshot("session.state", &sid, &agent)?;
        ensure!(
            state["active_turn_id"] == tid && state["binding_revision"].is_u64(),
            "target no longer running this Turn"
        );
        let opid = host_id()?;
        ensure!(
            self.with_store(|s| ledger::reserve(&s.conn, &slot, &opid))?,
            "stop already submitted"
        );
        let r=self.rpc.call("turn.cancel",json!({"target":{"session_id":sid},"turn_id":tid,"operation_id":opid,"binding":{"mode":"revision","binding_revision":state["binding_revision"]},"keep_inbox":true}))?;
        ensure!(
            r["host_id"] == self.host
                && r["host_incarnation"] == self.inc
                && r["session_id"] == sid
                && r["agent_id"] == agent
                && r["operation_id"] == opid
                && r["turn_id"] == tid,
            "cancellation receipt unknown"
        );
        let ack = json!({"execution_id":eid,"turn_id":tid,"cancel_claimed":r["result"]["cancel_claimed"],"turn_state":r["result"]["turn_state"]});
        self.with_store(|s| ledger::settle(&s.conn, &slot, &opid, &ack))?;
        Ok(ack)
    }
}
// The initial current baseline and all exact recovery remain unchanged.
pub(super) fn observation_request(host: &str) -> Value {
    json!({
        "scope":{"kind":"host","host_id":host},
        "categories":["state","completion","message"],
        "push_kinds":["session.state","delegation.state","turn.finished","message.bound"]
    })
}

pub(super) fn note_observation_resync(status: &mut Value, p: &Value) {
    let reason = p["fault"]["message"]
        .as_str()
        .unwrap_or("reason unavailable");
    status["observation_error"] = json!(format!(
        "events.resync_required: Host fault {}: {reason}",
        p["fault"]["code"]
    ));
    // Retain the last actual reason through a successful refresh. This is
    // diagnostic status only, not a durable event or a new recovery policy.
    status["last_observation_resync"] = json!({
        "code":p["fault"]["code"],
        "reason":reason,
        "subscription_id":p["subscription_id"],
        "checked_at":crate::common::now_ms()
    });
}

pub(super) fn queued_for(d: &Value, sid: &str, agent: &str, mid: &str) -> bool {
    d["task_message_id"] == mid
        && d["target"]["session_id"] == sid
        && d["target"]["agent_id"] == agent
        && d["execution"]["status"] == "queued"
        && d["execution"]["turn_id"].is_null()
}
pub(super) fn terminal(result: &Value) -> Option<&str> {
    let v = result["info"]["outcome"]
        .as_str()
        .or_else(|| result["terminal"]["outcome"].as_str())?;
    matches!(v, "completed" | "failed" | "cancelled").then_some(v)
}

pub(super) fn has_bound_input(result: &Value, id: &str, ext: &str) -> bool {
    result["records"].as_array().is_some_and(|rows| {
        rows.iter().any(|r| {
            r["kind"] == "user"
                && r["message_id"] == id
                && r["source"]["kind"] == "automation"
                && r["source"]["automation_id"] == ext
        })
    })
}

// Inspect is a scoped projection, not a copy of the model request, tool arguments or hidden reasoning.
pub(super) fn inspect_records(result: &Value, p: &Value) -> Result<Value> {
    let cursor = if let Some(c) = p.get("cursor") {
        Some(
            c.as_u64()
                .ok_or_else(|| anyhow!("invalid inspect cursor"))?,
        )
    } else {
        None
    };
    let limit = p
        .get("limit")
        .map(|l| {
            l.as_u64()
                .ok_or_else(|| anyhow!("invalid inspect page size"))
        })
        .transpose()?
        .unwrap_or(40);
    ensure!((1..=100).contains(&limit), "invalid inspect page size");
    let rows = result["records"]
        .as_array()
        .ok_or_else(|| anyhow!("Host turn history not retained"))?;
    let mut iter = rows.iter().filter(|r| {
        r["position"]
            .as_u64()
            .is_some_and(|n| cursor.is_none_or(|last| n > last))
    });
    let mut page = vec![];
    for r in iter.by_ref().take(limit as usize) {
        let kind = r["kind"].as_str().unwrap_or("unknown");
        let title = match kind {
            "tool_result" => format!(
                "{}: {}",
                r["name"].as_str().unwrap_or("Tool"),
                r["result"]["outcome"].as_str().unwrap_or("unknown")
            ),
            "assistant" => r["response"]["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|x| x["type"] == "text")
                .filter_map(|x| x["data"].as_str())
                .collect::<Vec<_>>()
                .join(" "),
            "turn_finished" => r["outcome"].as_str().unwrap_or("Turn finished").to_owned(),
            _ => kind.replace('_', " "),
        };
        let title: String = title
            .chars()
            .filter(|c| !c.is_control())
            .take(360)
            .collect();
        page.push(json!({"id":format!("record/{}",r["position"]),"position":r["position"],"kind":kind,"title":title}));
    }
    let next = if iter.next().is_some() {
        page.last().and_then(|r| r["position"].as_u64())
    } else {
        None
    };
    Ok(json!({"rows":page,"next_cursor":next,"read_only":true}))
}
