use super::*;
use rusqlite::{OptionalExtension, params};
use std::sync::atomic::Ordering;

impl Running {
    pub(super) fn identify(&self, c: &Value, cid: &str) -> Result<CallContext> {
        ensure!(c["host_id"] == self.host, "foreign Host");
        let sid = field(c, "session_id")?;
        let agent = field(c, "agent_id")?;
        let turn = field(c, "turn_id")?;
        let role = *self
            .cfg
            .agents
            .get(agent)
            .ok_or_else(|| anyhow!("unknown Agent"))?;
        let mid = c["task_message_id"].as_str();
        let (role, scope) = if role == Role::Router {
            ensure!(sid == self.cfg.session, "wrong Router session");
            (role, "owner".into())
        } else if let Some(scope) = self.maintenance_scope(agent, sid, turn)? {
            (Role::Maintenance, scope)
        } else {
            ensure!(
                role != Role::Maintenance,
                "maintenance Turn is not eligible"
            );
            if let Some(mid) = mid {
                let mapped = self
                    .with_store(|s| ledger::active(&s.conn, &self.host, &self.inc, sid))
                    .ok();
                if mapped
                    .as_ref()
                    .is_none_or(|r| r["task_message_id"] != mid || r["turn_id"] != turn)
                {
                    let res = self
                        .rpc
                        .call("session.delegations", json!({"task_message_id":mid}))?;
                    let l = &res["lookup"];
                    ensure!(
                        l["status"] == "found" && l["delegation"]["task_message_id"] == mid,
                        "delegation unavailable"
                    );
                    self.observe_snapshot(&l["delegation"])?;
                }
            }
            let row = self.with_store(|s| ledger::active(&s.conn, &self.host, &self.inc, sid))?;
            ensure!(
                row["agent"] == agent
                    && row["kind"].as_str()
                        == Some(if role == Role::Worker {
                            "worker"
                        } else {
                            "helper"
                        }),
                "Executor binding changed"
            );
            ensure!(
                bound_turn(&row, turn, mid),
                "unrelated or unbound executor Turn"
            );
            (role, field(&row, "scope")?.into())
        };
        Ok(CallContext {
            host_id: self.host.clone(),
            host_incarnation: self.inc.clone(),
            agent_id: agent.into(),
            session_id: sid.into(),
            turn_id: turn.into(),
            tool_call_id: cid.into(),
            task_message_id: mid.map(Into::into),
            role,
            scope,
        })
    }
    pub(super) fn observe_snapshot(&self, v: &Value) -> Result<()> {
        self.with_store(|s| {
            ledger::merge(
                s,
                &self.host,
                &self.inc,
                &self.cfg.router,
                &self.cfg.session,
                v,
            )
        })
    }
    pub(super) fn context_tool(&self, c: &CallContext, name: &str, a: &Value) -> Result<()> {
        let action = a["action"].as_str().unwrap_or("");
        let ordinary = match c.role {
            Role::Router => matches!(
                name,
                "superagent_inbox"
                    | "superagent_reply"
                    | "superagent_task"
                    | "superagent_assign"
                    | "superagent_recall"
                    | "superagent_memory"
                    | "find_history"
            ),
            Role::Worker | Role::Helper => match name {
                "superagent_report" => {
                    c.task_message_id.is_some()
                        && (a["kind"] == "helper_result") == (c.role == Role::Helper)
                }
                // Knowledge additionally verifies the precise owner-authorized mutation
                // against this actual Helper assignment, source and revision.
                "superagent_memory" if c.role == Role::Helper => matches!(
                    action,
                    "get" | "search" | "put" | "forget" | "doc_put" | "doc_forget" | "suppress"
                ),
                "superagent_memory" | "superagent_recall" => matches!(action, "get" | "search"),
                "superagent_assign" => action == "lookup",
                "read" | "find_history" => true,
                other
                    if c.role == Role::Helper
                        && !other.starts_with("superagent_")
                        && other != "agent" =>
                {
                    let conf = self.info(&c.session_id, &c.agent_id, "memory")?;
                    let effective = &conf["config"];
                    effective["execution"]["approval"] == "ask"
                        && effective["tools"]
                            .as_array()
                            .is_some_and(|a| a.iter().any(|t| t["name"] == other))
                }
                other => {
                    c.role == Role::Worker && other != "agent" && !other.starts_with("superagent_")
                }
            },
            Role::Maintenance => matches!(
                (name, action),
                ("superagent_recall", "get" | "search")
                    | ("superagent_memory", "get" | "search" | "propose_patch")
            ),
        };
        ensure!(ordinary, "role not permitted to use this tool/action");
        Ok(())
    }
    pub(super) fn gate(&self, p: &Value) -> Result<()> {
        ensure!(
            p["source"] == "native" && p["hook_id"] == self.cfg.hook_id(field(p, "agent_id")?)?,
            "invalid native Hook identity"
        );
        let c = self.identify(p, field(p, "tool_call_id")?)?;
        let name = field(p, "tool_name")?;
        let a = &p["arguments"];
        if name != "agent" {
            return self.context_tool(&c, name, a);
        }
        match c.role {
            Role::Router => {
                let eff = match a["action"].as_str() {
                    Some("delegate") => {
                        let sid = field(a, "target")?;
                        let agent=self.with_store(|s|Ok(s.conn.query_row("SELECT a.agent_id FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.router_session_id=?1 AND x.router_turn_id=?2 AND x.target_session_id=?3 AND x.dispatch_status='prepared' AND a.kind='worker' LIMIT 1",params![c.session_id,c.turn_id,sid],|r|r.get::<_,String>(0))?))?;
                        let info = self.info(sid, &agent, "persistent")?;
                        safe_tools(&info["config"], Role::Worker)?;
                        info["config"].clone()
                    }
                    Some("create") => {
                        let agent = field(a, "agent")?;
                        ensure!(
                            self.cfg.agents.get(agent) == Some(&Role::Helper),
                            "unknown Helper profile"
                        );
                        let mut eff = self.defaults(agent)?;
                        let parent = self.info(&c.session_id, &c.agent_id, "persistent")?;
                        eff["execution"] = parent["config"]["execution"].clone();
                        eff["workspace"] = parent["config"]["workspace"].clone();
                        safe_tools(&eff, Role::Helper)?;
                        eff
                    }
                    _ => return self.router_collaboration(a),
                };
                let policy = effective_policy(&eff)?;
                self.with_store(|s| ledger::gate_native(s, &c, a, p["workspace"].as_str(), &policy))
            }
            Role::Worker | Role::Helper => {
                ensure!(
                    a["action"] == "send"
                        && a.as_object().is_some_and(|m| m.keys().all(|k| matches!(
                            k.as_str(),
                            "action" | "target" | "mode" | "text" | "in_reply_to"
                        )))
                        && matches!(a["mode"].as_str(), Some("steer" | "follow_up")),
                    "only explicit native peer send permitted"
                );
                crate::common::text_size(field(a, "text")?)?;
                let target = field(a, "target")?;
                ensure!(target != c.session_id, "self not a peer");
                let peer = self.with_store(|s| {
                    let own = ledger::active(&s.conn, &self.host, &self.inc, &c.session_id)?;
                    let peer = ledger::active(&s.conn, &self.host, &self.inc, target)?;
                    ensure!(
                        ledger::peers(&own, &peer),
                        "peer not in an entrusted shared context"
                    );
                    Ok(peer)
                })?;
                let target_agent = field(&peer, "agent")?;
                self.info(
                    target,
                    target_agent,
                    if peer["kind"] == "worker" {
                        "persistent"
                    } else {
                        "memory"
                    },
                )?;
                Ok(())
            }
            _ => bail!("maintenance cannot dispatch"),
        }
    }
    // Native access still performs its own authorization, exact cancellation and
    // frozen-binding checks. Restrict the additional operations to this Router's
    // recorded sessions; formal assignments must still pass the prepare gate.
    fn router_target(&self, sid: &str, history: bool) -> Result<()> {
        let (agent, kind) = self.with_store(|s| Ok(s.conn.query_row(
            "SELECT a.agent_id,a.kind FROM executions e JOIN assignments a ON a.id=e.assignment_id LEFT JOIN tasks t ON t.id=e.task_id
             WHERE e.host_id=?1 AND e.host_incarnation=?2 AND e.router_session_id=?3 AND e.target_session_id=?4
               AND e.dispatch_status='accepted' AND a.state!='retired'
               AND (?5 OR (e.task_id IS NULL OR (t.revision=e.task_revision AND t.current_execution_id=e.id AND t.status!='cancelled')))
             ORDER BY e.rowid DESC LIMIT 1",
            params![self.host,self.inc,self.cfg.session,sid,history], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))
        )?))?;
        ensure!(
            matches!(
                (kind.as_str(), self.cfg.agents.get(&agent)),
                ("worker", Some(Role::Worker)) | ("helper", Some(Role::Helper))
            ),
            "unknown executor identity"
        );
        self.info(
            sid,
            &agent,
            if kind == "worker" {
                "persistent"
            } else {
                "memory"
            },
        )?;
        Ok(())
    }

    fn router_collaboration(&self, a: &Value) -> Result<()> {
        match field(a, "action")? {
            "inspect" => {
                let target = a["target"].as_str().unwrap_or("overview");
                if !matches!(target, "overview" | "self") && target != self.cfg.session {
                    self.router_target(target, true)?;
                }
            }
            "send" => {
                let target = field(a, "target")?;
                crate::common::text_size(field(a, "text")?)?;
                ensure!(
                    target != "children",
                    "send requires a specific relevant executor"
                );
                self.router_target(target, false)?;
            }
            "wait" => {
                if let Some(targets) = a["targets"].as_array() {
                    for t in targets {
                        self.router_target(
                            t.as_str().ok_or_else(|| anyhow!("invalid wait target"))?,
                            false,
                        )?;
                    }
                }
            }
            "control" => {
                let target = field(a, "target")?;
                ensure!(
                    matches!(field(a, "command")?, "cancel" | "close"),
                    "unsupported control command"
                );
                ensure!(
                    target != "children",
                    "control requires a specific relevant executor"
                );
                self.router_target(target, false)?;
            }
            _ => bail!("unknown native collaboration action"),
        }
        Ok(())
    }

    pub(super) fn invoke(&self, p: &Value, cancel: &AtomicBool) -> Result<Value> {
        let c = self.identify(&p["context"], field(p, "call_id")?)?;
        let name = field(p, "name")?;
        let mut a = p["arguments"].clone();
        self.context_tool(&c, name, &a)?;
        let prepare = name == "superagent_assign" && a["action"] == "prepare";
        if prepare {
            let kind = field(&a, "executor_kind")?;
            let role = match kind {
                "worker" => Role::Worker,
                "helper" => Role::Helper,
                _ => bail!("invalid executor kind"),
            };
            let candidates: Vec<_> = self
                .cfg
                .agents
                .iter()
                .filter(|(_, r)| **r == role)
                .map(|(k, _)| k)
                .collect();
            if a["configured_profile_id"].is_null() {
                ensure!(
                    candidates.len() == 1,
                    "select a specific configured executor profile"
                );
                a["configured_profile_id"] = json!(candidates[0])
            }
            ensure!(
                self.cfg.agents.get(field(&a, "configured_profile_id")?) == Some(&role),
                "profile not authorized for this role"
            );
        }
        ensure!(!cancel.load(Ordering::Acquire), "call cancelled");
        if name == "superagent_recall" && a["action"] == "search" && a["search_mode"] == "hybrid" {
            crate::tools::validate(name, &a)?;
            return self.hybrid_recall(Some(&c), &a, Some(cancel));
        }
        let mut out =
            self.with_store(|s| crate::tools::dispatch(s, &self.knowledge, &c, name, a.clone()))?;
        if prepare {
            self.prepare(&a, &mut out, cancel)?;
        }
        Ok(out)
    }
    // Verify live root binding from Host, not from an observation-cache state.
    pub(super) fn verify_router_binding(&self) -> Result<(Value, Value)> {
        let info = self.info(&self.cfg.session, &self.cfg.router, "persistent")?;
        ensure!(
            info["origin"]["kind"] == "user"
                || (info["origin"]["kind"] == "automation"
                    && info["origin"]["automation_id"] == self.cfg.ext),
            "Router must be own root session"
        );
        safe_tools(&info["config"], Role::Router)?;
        let state = self.snapshot("session.state", &self.cfg.session, &self.cfg.router)?;
        ensure!(
            state["binding_revision"] == info["binding_revision"] && state["lifecycle"] == "open",
            "Router binding unavailable or changed"
        );
        Ok((info, state))
    }
    pub(super) fn info(&self, sid: &str, agent: &str, mode: &str) -> Result<Value> {
        let i = self
            .rpc
            .call("session.get", json!({"target":{"session_id":sid}}))?;
        ensure!(
            i["id"] == sid
                && i["agent_id"] == agent
                && i["mode"] == mode
                && i["binding_revision"].is_u64(),
            "Session identity or binding mismatch"
        );
        ensure!(
            i["pending_reconcile_operation_id"].is_null() && i["forked_from"].is_null(),
            "ineligible session"
        );
        Ok(i)
    }
    pub(super) fn snapshot(&self, method: &str, sid: &str, agent: &str) -> Result<Value> {
        let r = self
            .rpc
            .call(method, json!({"target":{"session_id":sid}}))?;
        self.match_session(&r, sid, agent)?;
        r.get("data")
            .cloned()
            .ok_or_else(|| anyhow!("{method}: missing snapshot"))
    }
    pub(super) fn match_session(&self, v: &Value, sid: &str, agent: &str) -> Result<()> {
        ensure!(
            v["host_id"] == self.host
                && v["host_incarnation"] == self.inc
                && v["session_id"] == sid
                && v["agent_id"] == agent,
            "Host snapshot identity mismatch"
        );
        Ok(())
    }
    pub(super) fn create(&self, agent: &str, mode: &str, slot: &str) -> Result<String> {
        let native_id = host_id()?;
        if !self.with_store(|s| ledger::reserve(&s.conn, slot, &native_id))? {
            let old = self
                .with_store(|s| ledger::effect(&s.conn, slot))?
                .ok_or_else(|| anyhow!("missing reserved create"))?;
            ensure!(
                old["status"] == "accepted",
                "session.create receipt unknown; not replaying"
            );
            return Ok(serde_json::from_str::<String>(field(&old, "receipt")?)?);
        }
        let r=self.rpc.call("session.create",json!({"target":{"host_id":self.host,"agent_id":agent},"mode":mode,"operation_id":native_id}))?;
        ensure!(
            r["host_id"] == self.host
                && r["host_incarnation"] == self.inc
                && r["agent_id"] == agent
                && r["operation_id"] == native_id
                && r["result"]["steps"]["session"]["status"] == "succeeded",
            "session creation not confirmed"
        );
        let sid = field(&r, "session_id")?;
        self.with_store(|s| ledger::settle(&s.conn, slot, &native_id, &json!(sid)))?;
        Ok(sid.into())
    }
    pub(super) fn send(
        &self,
        sid: &str,
        agent: &str,
        revision: u64,
        mid: &str,
        text: &str,
    ) -> Result<Value> {
        let r=self.rpc.call("message.send",json!({"target":{"session_id":sid},"binding":{"mode":"revision","binding_revision":revision},"message_id":mid,"mode":"follow_up","text":text}))?;
        ensure!(
            r["host_id"] == self.host
                && r["host_incarnation"] == self.inc
                && r["agent_id"] == agent
                && r["session_id"] == sid
                && r["message_id"] == mid
                && r["result"]["delivery"] == "accepted"
                && r["result"]["start_error"].is_null(),
            "message acceptance not confirmed"
        );
        Ok(r)
    }
    fn defaults(&self, agent: &str) -> Result<Value> {
        let r = self.rpc.call(
            "agent.get",
            json!({"target":{"host_id":self.host,"agent_id":agent}}),
        )?;
        ensure!(
            r["id"] == agent
                && r["host_id"] == self.host
                && r["config"].get("source").is_none_or(|s| s == "native"),
            "invalid executor Agent"
        );
        Ok(r["config"]["session_defaults"].clone())
    }

    // Only consider an ended execution of the very same Task. An unrelated operator Turn,
    // active input, changed workspace/profile or missing identity never selects an old session.
    fn worker_session(&self, eid: &str, agent: &str, default: &Value) -> Result<String> {
        let (bound,candidate)=self.with_store(|s|{
            let bound=s.conn.query_row("SELECT target_session_id FROM executions WHERE id=?", [eid],|r|r.get::<_,Option<String>>(0))?;
            let past=s.conn.query_row("SELECT x.target_session_id,x.execution_turn_id FROM executions cur JOIN assignments ca ON ca.id=cur.assignment_id JOIN executions x ON x.task_id=cur.task_id AND x.host_id=cur.host_id AND x.host_incarnation=cur.host_incarnation JOIN assignments a ON a.id=x.assignment_id WHERE cur.id=?1 AND x.id!=cur.id AND a.kind='worker' AND a.state='ended' AND a.scope=ca.scope AND a.agent_id=?2 AND a.workspace IS ?3 AND x.execution_status='completed' AND x.delivery_status='accepted' AND x.execution_turn_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM executions other JOIN assignments oa ON oa.id=other.assignment_id WHERE other.id!=cur.id AND other.target_session_id=x.target_session_id AND other.execution_status IN('queued','running','unknown') AND other.dispatch_status!='rejected' AND oa.state!='retired') ORDER BY x.settled_at DESC LIMIT 1",params![eid,agent,default["workspace"]["path"].as_str()],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?;
            Ok((bound,past))
        })?;
        if let Some(bound) = bound {
            return Ok(bound);
        }
        if let Some((sid, prior)) = candidate {
            let info = self.info(&sid, agent, "persistent")?;
            if info["origin"]["kind"] == "automation"
                && info["origin"]["automation_id"] == self.cfg.ext
                && info["config_revision"] == 0
                && default.as_object().is_some_and(|defaults| {
                    defaults
                        .iter()
                        .all(|(k, v)| info["config"].get(k) == Some(v))
                })
            {
                let state = self.snapshot("session.state", &sid, agent)?;
                if idle_native(&state) && state["last_result"]["turn_id"] == prior {
                    return Ok(sid);
                }
            }
        }
        self.create(agent, "persistent", &format!("worker-create/{eid}"))
    }
    fn prepare(&self, a: &Value, out: &mut Value, cancel: &AtomicBool) -> Result<()> {
        let eid = field(out, "execution_id")?.to_owned();
        let agent = field(a, "configured_profile_id")?;
        let role = self.cfg.agents[agent];
        let mut eff = self.defaults(agent)?;
        ensure!(
            !cancel.load(Ordering::Acquire),
            "call cancelled before dispatch"
        );
        if role == Role::Worker {
            safe_tools(&eff, role)?;
            let id = self.worker_session(&eid, agent, &eff)?;
            let info = self.info(&id, agent, "persistent")?;
            safe_tools(&info["config"], role)?;
            let ws = info["config"]["workspace"]["path"].as_str();
            let policy = effective_policy(&info["config"])?;
            out["brief"] = json!(self.with_store(|s| ledger::bind_expected(
                s,
                &eid,
                agent,
                Some(&id),
                ws,
                &policy
            ))?);
            out["target_session_id"] = json!(id);
            out["native_call"] = json!({"action":"delegate","target":id,"text":out["brief"]});
        } else {
            let info = self.info(&self.cfg.session, &self.cfg.router, "persistent")?;
            eff["execution"] = info["config"]["execution"].clone();
            safe_tools(&eff, Role::Helper)?;
            let ws = info["config"]["workspace"]["path"].as_str();
            eff["workspace"] = info["config"]["workspace"].clone();
            let policy = effective_policy(&eff)?;
            out["brief"] = json!(
                self.with_store(|s| ledger::bind_expected(s, &eid, agent, None, ws, &policy))?
            );
            out["native_call"] = json!({"action":"create","agent":agent,"mode":"memory","alias":out["alias"],"allow_delegation":false,"text":out["brief"]});
        }
        Ok(())
    }
}

pub(super) fn effective_policy(eff: &Value) -> Result<Value> {
    let mut tools = eff["tools"]
        .as_array()
        .ok_or_else(|| anyhow!("missing native tools"))?
        .iter()
        .map(|t| field(t, "name"))
        .collect::<Result<Vec<_>>>()?;
    tools.sort_unstable();
    let writable = tools.iter().any(|n| {
        !matches!(
            *n,
            "agent"
                | "read"
                | "find_history"
                | "superagent_assign"
                | "superagent_report"
                | "superagent_recall"
                | "superagent_memory"
        )
    });
    let path = eff["workspace"]["path"].as_str();
    let key = if writable {
        let root = std::path::Path::new(path.ok_or_else(|| {
            anyhow!("write-capable profile requires an explicit local workspace")
        })?);
        ensure!(
            root.is_absolute() && root.is_dir(),
            "write workspace unavailable"
        );
        Some(
            root.canonicalize()?
                .into_os_string()
                .into_string()
                .map_err(|_| anyhow!("non-UTF8 workspace"))?,
        )
    } else {
        None
    };
    Ok(
        json!({"tools":tools,"approval":eff["execution"]["approval"],"workspace":path,"write_root":key}),
    )
}

pub(super) fn idle_native(state: &Value) -> bool {
    state["status"] == "idle"
        && state["active_turn_id"].is_null()
        && [
            "next_step",
            "next_turn",
            "agent_next_step",
            "agent_next_turn",
            "pending_interactions",
        ]
        .iter()
        .all(|k| state[*k].as_array().is_some_and(Vec::is_empty))
}

pub(super) fn bound_turn(row: &Value, turn: &str, mid: Option<&str>) -> bool {
    row["turn_id"] == turn && mid.is_none_or(|m| row["task_message_id"] == m)
}
