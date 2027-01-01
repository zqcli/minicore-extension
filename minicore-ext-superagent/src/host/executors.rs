//! Read-only projection of actual Host observations joined to authorized ledger identities.
use super::*;
use rusqlite::params;

#[derive(Clone)]
pub(super) struct ObservedSession {
    agent: String,
    state: String,
    seen: i64,
    pub(super) busy: bool,
    open: bool,
    binding: u64,
    controller: u64,
    load: Option<String>,
    runner: u64,
}

// Full owner snapshots can be captured before a subscription's initial state.
// Keep a compact watermark even after an idle/closed update: discarding it
// would let a late earlier running snapshot resurrect a finished projection.
fn remember(
    map: &mut HashMap<String, ObservedSession>,
    cfg: &Config,
    host: &str,
    inc: &str,
    e: &Value,
) {
    if e["kind"] != "session.state" || e["host_id"] != host || e["host_incarnation"] != inc {
        return;
    }
    let (Some(sid), Some(agent)) = (e["session_id"].as_str(), e["agent_id"].as_str()) else {
        return;
    };
    if !cfg.agents.contains_key(agent) && !cfg.worker_members.contains(agent) {
        return;
    }
    let data = &e["data"];
    let (Some(status), Some(binding), Some(controller), Some(runner)) = (
        data["status"].as_str(),
        data["binding_revision"].as_u64(),
        data["controller_revision"].as_u64(),
        data["runner_revision"].as_u64(),
    ) else {
        return;
    };
    let load = data["load_id"].as_str();
    if let Some(old) = map.get(sid)
        && (binding < old.binding
            || binding == old.binding && agent != old.agent
            || controller < old.controller
            || (load.is_some() && load == old.load.as_deref() && runner < old.runner)
            || (load != old.load.as_deref() && controller == old.controller))
    {
        return;
    }
    let open = data["lifecycle"] == "open";
    map.insert(
        sid.into(),
        ObservedSession {
            agent: agent.into(),
            state: status.into(),
            seen: crate::common::now_ms(),
            busy: open && !runtime::idle_native(data),
            open,
            binding,
            controller,
            load: load.map(str::to_owned),
            runner,
        },
    );
}

impl Running {
    pub(super) fn remember_state(&self, e: &Value) {
        remember(
            &mut self.executor_states.lock().unwrap(),
            &self.cfg,
            &self.host,
            &self.inc,
            e,
        );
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
        let live = self.verified.load(Ordering::Acquire) && self.observation_current();
        let cache: HashMap<_, _> = self
            .executor_states
            .lock()
            .unwrap()
            .iter()
            .filter(|(sid, state)| *sid == &self.cfg.session || state.busy)
            .map(|(sid, state)| (sid.clone(), state.clone()))
            .collect();
        let make = |id: &str,
                    role: &str,
                    agent: &str,
                    sid: Option<&str>,
                    state: &str,
                    seen: Option<i64>,
                    current: bool| {
            let seen_native = sid
                .and_then(|v| cache.get(v))
                .filter(|v| v.open && v.agent == agent);
            let valid = live
                && current
                && state != "unknown"
                && (seen_native.is_some() || state == "queued");
            json!({"id":id,"role":role,"agent_id":agent,"session_id":sid,"state":if valid{state}else{"unknown"},"last_seen_at":seen_native.map(|v|v.seen).or(seen),"is_live":valid,"native_available":valid && seen_native.is_some()})
        };
        let live_commands: std::collections::HashSet<_> = self
            .commands_inflight
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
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
                if role=="command" {
                    let live=live_commands.contains(&id)&&exec=="running";
                    v["state"]=json!(if live{"running"}else{"unknown"});
                    v["is_live"]=json!(live);v["native_available"]=json!(false);
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_projection_rejects_older_owner_facts_even_after_idle() {
        let cfg = Config::parse(&json!({
            "ext_protocol_version":4,"grants":["automation","tools","hooks.before_toolcall"],
            "host_capabilities":["automation"],"extension_id":"superagent","instance_id":1,
            "settings":{"router_agent":"r","router_session":"root","worker_agents":["w"],"helper_agents":["h"]}
        })).unwrap();
        let mut map = HashMap::new();
        let event = |controller, runner, load, active: bool| {
            json!({
                "kind":"session.state","host_id":"host","host_incarnation":"inc","agent_id":"w","session_id":"s",
                "data":{"binding_revision":1,"controller_revision":controller,"runner_revision":runner,"load_id":load,
                    "lifecycle":"open","status":if active {"running"} else {"idle"},"active_turn_id":active.then_some("t"),
                    "next_step":[],"next_turn":[],"agent_next_step":[],"agent_next_turn":[],"pending_interactions":[]}
            })
        };
        let mut update = |v: &Value| {
            remember(&mut map, &cfg, "host", "inc", v);
            map.get("s").unwrap().clone()
        };
        assert!(update(&event(3, 8, "load-a", true)).busy);
        assert!(!update(&event(4, 9, "load-a", false)).busy);
        // Early push from before idle, or an older runner snapshot with the same controller.
        assert!(!update(&event(3, 8, "load-a", true)).busy);
        assert!(!update(&event(4, 8, "load-a", true)).busy);
        // A new load may restart the runner revision, but only a new controller revision admits it.
        assert!(!update(&event(4, 999, "load-z", true)).busy);
        assert!(update(&event(5, 1, "load-b", true)).busy);
        let mut idle = event(6, 2, "load-b", false);
        idle["data"]["lifecycle"] = json!("closed");
        assert!(!update(&idle).open);
        assert!(!update(&event(5, 1, "load-b", true)).open);
        let mut foreign = event(7, 3, "load-b", true);
        foreign["host_incarnation"] = json!("other");
        assert!(!update(&foreign).open);
        foreign["host_incarnation"] = json!("inc");
        foreign["host_id"] = json!("other-host");
        assert!(!update(&foreign).open);
        foreign["host_id"] = json!("host");
        foreign["agent_id"] = json!("not-granted");
        assert!(!update(&foreign).open);
        // Same revision under a different Agent is not the actual binding.
        foreign["agent_id"] = json!("h");
        assert!(!update(&foreign).open);
        foreign["data"]["binding_revision"] = json!(2);
        assert!(update(&foreign).busy);
        assert_eq!(update(&event(6, 2, "load-b", false)).agent, "h");
    }
}
