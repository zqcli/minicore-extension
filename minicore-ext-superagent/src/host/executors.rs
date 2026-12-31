//! Read-only projection of actual Host observations joined to authorized ledger identities.
use super::*;
use rusqlite::params;

#[derive(Clone)]
pub(super) struct ObservedSession {
    agent: String,
    state: String,
    seen: i64,
    busy: bool,
}

impl Running {
    pub(super) fn remember_state(&self, e: &Value) {
        if e["kind"] != "session.state"
            || e["host_id"] != self.host
            || e["host_incarnation"] != self.inc
        {
            return;
        }
        let (Some(sid), Some(agent)) = (e["session_id"].as_str(), e["agent_id"].as_str()) else {
            return;
        };
        if !self.cfg.agents.contains_key(agent) {
            return;
        }
        let data = &e["data"];
        let Some(status) = data["status"].as_str() else {
            return;
        };
        let mut map = self.executor_states.lock().unwrap();
        if data["lifecycle"] != "open" {
            map.remove(sid);
            return;
        }
        let busy = !runtime::idle_native(data);
        // The subscription is already restricted by Host grants. Keep only small state
        // summaries, not native session content or unrelated task histories.
        if !busy && sid != self.cfg.session {
            map.remove(sid);
        } else {
            map.insert(
                sid.into(),
                ObservedSession {
                    agent: agent.into(),
                    state: status.into(),
                    seen: crate::common::now_ms(),
                    busy,
                },
            );
        }
    }

    pub(super) fn foreground_busy(&self) -> Result<bool> {
        if self
            .executor_states
            .lock()
            .unwrap()
            .values()
            .any(|s| s.busy && self.cfg.agents.get(&s.agent) != Some(&Role::Maintenance))
        {
            return Ok(true);
        }
        self.with_store(|s| Ok(s.conn.query_row("SELECT EXISTS(SELECT 1 FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.dispatch_status='accepted' AND e.execution_status IN ('queued','running') AND a.state!='retired')",params![self.host,self.inc],|r| r.get(0))?))
    }

    pub(super) fn executors(&self, p: &Value) -> Result<Value> {
        let limit = p["limit"].as_u64().unwrap_or(40).clamp(1, 100) as usize;
        let offset = p["cursor"].as_u64().unwrap_or(0).min(100_000) as usize;
        let live = self.verified.load(Ordering::Acquire) && !self.resync.load(Ordering::Acquire);
        let cache = self.executor_states.lock().unwrap().clone();
        let make = |id: &str,
                    role: &str,
                    agent: &str,
                    sid: Option<&str>,
                    state: &str,
                    seen: Option<i64>,
                    current: bool| {
            let seen_native = sid.and_then(|v| cache.get(v)).filter(|v| v.agent == agent);
            let valid = live
                && current
                && state != "unknown"
                && (seen_native.is_some() || state == "queued");
            json!({"id":id,"role":role,"agent_id":agent,"session_id":sid,"state":if valid{state}else{"unknown"},"last_seen_at":seen_native.map(|v|v.seen).or(seen),"is_live":valid,"native_available":valid && seen_native.is_some()})
        };
        let router = cache.get(&self.cfg.session);
        let mut rows = vec![make(
            &self.cfg.session,
            "router",
            &self.cfg.router,
            Some(&self.cfg.session),
            router.map_or("unknown", |v| v.state.as_str()),
            None,
            true,
        )];
        self.with_store(|s| {
            if let Some((id,scope,status,agent,sid,tid,inc))=s.conn.query_row("SELECT id,scope,status,agent_id,session_id,turn_id,incarnation FROM k_batches WHERE status IN ('prepared','active','settling') LIMIT 1",[],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,Option<String>>(5)?,r.get::<_,Option<String>>(6)?))).optional()? {
                let a=agent.as_deref().or_else(||self.cfg.settings["knowledge_maintenance"]["helper_agent"].as_str()).unwrap_or("");
                let state=sid.as_ref().and_then(|v|cache.get(v)).map_or(if status=="prepared"{"queued"}else{"unknown"},|v|v.state.as_str());
                let mut row=make(&id,"maintenance",a,sid.as_deref(),state,None,inc.as_deref()==Some(self.inc.as_str()));
                row["scope"]=json!(scope);
                row["turn_id"]=json!(tid);
                rows.push(row);
            }
            // Include unresolved old executions as Unknown, never as active work.
            let mut q=s.conn.prepare("SELECT e.id,a.kind,a.agent_id,e.target_session_id,e.execution_status,a.scope,e.task_id,t.title,e.origin_event_id,e.execution_turn_id,e.task_message_id,a.updated_at,e.host_incarnation,e.dispatch_status,r.id,substr(r.summary,1,300),r.created_at FROM executions e JOIN assignments a ON a.id=e.assignment_id LEFT JOIN tasks t ON t.id=e.task_id LEFT JOIN reports r ON r.id=(SELECT rr.id FROM reports rr WHERE rr.execution_id=e.id ORDER BY rr.created_at DESC,rr.id DESC LIMIT 1) WHERE e.host_id=? AND a.state!='retired' AND (e.dispatch_status='unknown' OR(e.dispatch_status='accepted' AND e.execution_status IN ('queued','running','unknown'))) ORDER BY e.prepared_at DESC,e.id")?;
            for row in q.query_map([&self.host],|r|Ok((
                r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<String>>(3)?,
                r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,Option<String>>(6)?,r.get::<_,Option<String>>(7)?,
                r.get::<_,String>(8)?,r.get::<_,Option<String>>(9)?,r.get::<_,Option<String>>(10)?,r.get::<_,i64>(11)?,
                r.get::<_,String>(12)?,r.get::<_,String>(13)?,r.get::<_,Option<String>>(14)?,r.get::<_,Option<String>>(15)?,r.get::<_,Option<i64>>(16)?
            )))? {
                let (id,role,agent,sid,exec,scope,task,title,origin,tid,mid,seen,inc,dispatch,report,summary,report_at)=row?;
                let agent=agent.as_deref().unwrap_or("");
                let observed=sid.as_ref().and_then(|v|cache.get(v));
                let state=if dispatch=="unknown"||exec=="unknown"{"unknown"}else if exec=="queued"{"queued"}else{observed.map_or("unknown",|v|v.state.as_str())};
                let mut v=make(&id,&role,agent,sid.as_deref(),state,Some(seen),inc==self.inc);
                v["execution_id"]=json!(id);
                v["scope"]=json!(scope);
                v["task_id"]=json!(task);
                v["task_title"]=json!(title);
                v["source_event_id"]=json!(origin);
                v["turn_id"]=json!(tid);
                v["task_message_id"]=json!(mid);
                v["latest_report_id"]=json!(report);
                v["latest_report_summary"]=json!(summary);
                v["latest_report_at"]=json!(report_at);
                rows.push(v);
            }
            Ok(())
        })?;
        let total = rows.len();
        let rows: Vec<_> = rows.into_iter().skip(offset).take(limit).collect();
        Ok(
            json!({"rows":rows,"total":total,"next_cursor":if offset+rows.len()<total {Some(offset+rows.len())}else{None}}),
        )
    }
}
use rusqlite::OptionalExtension;
