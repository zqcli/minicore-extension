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
            if v["automation_id"] == self.cfg.ext {
                return ledger::merge_root(s, &self.host, &self.inc, &self.cfg.ext, v);
            }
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
        if self.cfg.worker_members.contains(field(p, "agent_id")?) {
            return self.member_gate(p);
        }
        let c = self.identify(p, field(p, "tool_call_id")?)?;
        let name = field(p, "tool_name")?;
        let a = &p["arguments"];
        if name != "agent" {
            return self.context_tool(&c, name, a);
        }
        match c.role {
            Role::Router => {
                ensure!(
                    !matches!(a["action"].as_str(), Some("delegate" | "create")),
                    "formal work must use superagent_assign(action=dispatch)"
                );
                if matches!(a["action"].as_str(), Some("send" | "control")) {
                    // These native actions have no owner event ID. A Router
                    // Turn that read external input must use an owner-bound
                    // formal operation, or ask the user in another Turn.
                    let external = self.with_store(|s| {
                        ledger::read_external_input(
                            &s.conn,
                            &c.host_incarnation,
                            &c.session_id,
                            &c.turn_id,
                        )
                    })?;
                    ensure!(
                        !external,
                        "external input does not authorize native send/control"
                    );
                }
                self.router_collaboration(a)
            }
            Role::Worker | Role::Helper => {
                if c.role == Role::Worker && self.worker_collaboration(&c, a)? {
                    return Ok(());
                }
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
    // recorded sessions; formal assignments use the approved dispatch tool.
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

    pub(super) fn invoke(
        self: &Arc<Self>,
        p: &Value,
        invocation: &Value,
        cancel: &AtomicBool,
    ) -> Result<Value> {
        let c = self.identify(&p["context"], field(p, "call_id")?)?;
        let name = field(p, "name")?;
        let mut a = p["arguments"].clone();
        self.context_tool(&c, name, &a)?;
        if name == "superagent_task" {
            if a["action"] == "trigger_sources" {
                ensure!(!cancel.load(Ordering::Acquire), "call cancelled");
                crate::tools::validate(name, &a)?;
                ensure!(
                    c.role == Role::Router && a.as_object().is_some_and(|o| o.len() == 1),
                    "Router listing only"
                );
                return Ok(self.trigger_sources());
            }
            self.validate_task_executor(&mut a)?;
        }
        let dispatch_work = name == "superagent_assign" && a["action"] == "dispatch";
        if dispatch_work {
            if let Some(task) = a["task_id"].as_str() {
                let executor = self.with_store(|s| {
                    let raw: String = s.conn.query_row(
                        "SELECT executor FROM tasks WHERE id=? AND revision=?",
                        params![task, a["expected_revision"].as_i64()],
                        |r| r.get(0),
                    )?;
                    Ok(serde_json::from_str::<Value>(&raw)?)
                })?;
                let kind = if executor["kind"] == "command" {
                    "command"
                } else {
                    "worker"
                };
                ensure!(
                    a["executor_kind"].is_null() || a["executor_kind"] == kind,
                    "Task fixes its execution strategy"
                );
                a["executor_kind"] = json!(kind);
                if kind == "worker" {
                    if let Some(profile) = executor["profile_id"].as_str() {
                        ensure!(
                            a["configured_profile_id"].is_null()
                                || a["configured_profile_id"] == profile,
                            "Task specifies its Worker profile"
                        );
                        a["configured_profile_id"] = json!(profile);
                    }
                    for key in ["model", "reasoning"] {
                        if a[key].is_null() && !executor[key].is_null() {
                            a[key] = executor[key].clone();
                        }
                    }
                    self.executor_profile(&mut a, Role::Worker)?;
                } else {
                    ensure!(
                        a["configured_profile_id"].is_null()
                            && a["model"].is_null()
                            && a["reasoning"].is_null(),
                        "command Task does not select an Agent/model"
                    );
                    self.authorized_command(&executor)?;
                }
            } else {
                ensure!(
                    a["executor_kind"] == "helper",
                    "one-shot non-Task work uses a Helper"
                );
                self.executor_profile(&mut a, Role::Helper)?;
            }
        }
        ensure!(!cancel.load(Ordering::Acquire), "call cancelled");
        if name == "superagent_recall" && a["action"] == "search" && a["search_mode"] == "hybrid" {
            crate::tools::validate(name, &a)?;
            return self.hybrid_recall(Some(&c), &a, Some(cancel));
        }
        let out = self.with_store(|s| {
            let mut out = crate::tools::dispatch(s, &self.knowledge, &c, name, a.clone())?;
            if name == "superagent_report" && c.role == Role::Worker {
                self.attach_external_context(s, &c, &mut out)?;
            }
            Ok(out)
        })?;
        if dispatch_work {
            if a["executor_kind"] == "helper" {
                self.dispatch_work(&c, &a, &out, invocation, cancel)
            } else {
                self.dispatch_formal(Some(&c), &a, &out, cancel)
            }
        } else {
            Ok(out)
        }
    }
    pub(super) fn executor_profile(&self, a: &mut Value, role: Role) -> Result<()> {
        if a["configured_profile_id"].is_null() {
            let candidates: Vec<_> = self
                .cfg
                .agents
                .iter()
                .filter(|(_, r)| **r == role)
                .map(|(id, _)| id)
                .collect();
            ensure!(
                candidates.len() == 1,
                "select a specific configured executor profile"
            );
            a["configured_profile_id"] = json!(candidates[0]);
        }
        ensure!(
            self.cfg.agents.get(field(a, "configured_profile_id")?) == Some(&role),
            "profile not authorized for this role"
        );
        Ok(())
    }
    pub(super) fn authorized_command(&self, executor: &Value) -> Result<command::CommandSpec> {
        let id = field(executor, "command_id")?;
        let spec = self
            .cfg
            .commands
            .get(id)
            .ok_or_else(|| anyhow!("command is not registered"))?;
        ensure!(
            executor["approved_version"] == spec.revision
                && executor["approved_spec"] == serde_json::to_value(spec)?,
            "command configuration changed; approve the current Task executor again"
        );
        Ok(spec.clone())
    }
    pub(super) fn trigger_sources(&self) -> Value {
        let sources: Vec<_> = self
            .cfg
            .trigger_sources
            .iter()
            .map(|(id, grant)| json!({"source_id":id,"allow_candidates":grant.allow_candidates}))
            .collect();
        json!({"sources":sources})
    }

    // Recheck runtime-only capabilities on authoring and resume; the Store
    // independently verifies the real owner's input, DB references and epoch.
    fn validate_trigger_effect(&self, src: &str, task: Option<&str>, effect: &Value) -> Result<()> {
        ensure!(
            self.cfg.trigger_sources.contains_key(src),
            "unknown trigger source"
        );
        if effect["kind"] == "execute" {
            self.validate_task_command(task, effect["approved_revision"].as_i64())?;
        } else if effect["target"]["kind"] == "worker" {
            let sid = field(&effect["target"], "session_id")?;
            let agent=self.with_store(|s|Ok(s.conn.query_row("SELECT a.agent_id FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.task_id=?1 AND x.target_session_id=?2 AND x.host_id=?3 AND x.host_incarnation=?4 AND x.router_session_id=?5 AND a.kind='worker' AND a.state IN('active','ended') AND x.dispatch_status='accepted' ORDER BY x.rowid DESC LIMIT 1", params![task,sid,self.host,self.inc,self.cfg.session], |r|r.get::<_,String>(0)).optional()?))?;
            ensure!(
                agent.as_ref().and_then(|id| self.cfg.agents.get(id)) == Some(&Role::Worker),
                "notification target is not an authorized Worker of this Task"
            );
        }
        Ok(())
    }
    pub(super) fn validate_trigger_resume(&self, p: &Value) -> Result<()> {
        let row:Option<(String,Option<String>,String)> = self.with_store(|s|Ok(s.conn.query_row(
            "SELECT source_id,task_id,action FROM triggers WHERE id=? AND epoch=? AND revoked=0",
            params![field(p,"trigger_id")?,p["expected_epoch"].as_i64()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?))?;
        // A successful replay has already advanced the epoch. Let the Store
        // distinguish its recorded receipt from a genuinely stale new request.
        let Some((src, task, action)) = row else {
            return Ok(());
        };
        self.validate_trigger_effect(&src, task.as_deref(), &serde_json::from_str(&action)?)
    }
    fn validate_task_command(&self, task: Option<&str>, rev: Option<i64>) -> Result<()> {
        let ex = self.with_store(|s| {
            let raw: String = s.conn.query_row(
                "SELECT executor FROM tasks WHERE id=? AND revision=?",
                params![task, rev],
                |r| r.get(0),
            )?;
            Ok(serde_json::from_str::<Value>(&raw)?)
        })?;
        if ex["kind"] == "command" {
            self.authorized_command(&ex)?;
        }
        Ok(())
    }
    fn validate_task_executor(&self, a: &mut Value) -> Result<()> {
        if a["action"] == "schedule"
            && a["schedule_action"] == "set"
            && a["schedule_effect"]["kind"] == "execute"
        {
            self.validate_task_command(a["task_id"].as_str(), a["expected_revision"].as_i64())?;
        }
        if a["action"] == "triggers" {
            match a["trigger_action"].as_str() {
                Some("set") => self.validate_trigger_effect(
                    field(a, "source_id")?,
                    a["task_id"].as_str(),
                    &a["trigger_effect"],
                )?,
                Some("resume") => self.validate_trigger_resume(a)?,
                _ => {}
            }
        }
        if matches!(a["action"].as_str(), Some("create" | "update"))
            && let Some(value) = a.get_mut("executor")
        {
            ensure!(
                value.get("approved_spec").is_none(),
                "command configuration is supplied only by local registry"
            );
            let mut executor = crate::store::normalize_executor(Some(value))?;
            if executor["kind"] == "command" {
                let id = field(&executor, "command_id")?;
                let command = self
                    .cfg
                    .commands
                    .get(id)
                    .ok_or_else(|| anyhow!("command is not registered"))?;
                ensure!(
                    executor["approved_version"] == command.revision,
                    "command version is not the configured approved version"
                );
                executor["approved_spec"] = serde_json::to_value(command)?;
            } else if let Some(profile) = executor["profile_id"].as_str() {
                ensure!(
                    self.cfg.agents.get(profile) == Some(&Role::Worker),
                    "Task Worker profile is not authorized"
                );
            }
            *value = executor;
        }
        Ok(())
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
        self.info_modes(sid, agent, &[mode])
    }
    pub(super) fn info_modes(&self, sid: &str, agent: &str, modes: &[&str]) -> Result<Value> {
        let i = self
            .rpc
            .call("session.get", json!({"target":{"session_id":sid}}))?;
        ensure!(
            i["id"] == sid
                && i["agent_id"] == agent
                && i["mode"].as_str().is_some_and(|mode| modes.contains(&mode))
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
    pub(super) fn defaults(&self, agent: &str) -> Result<Value> {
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
            let past=s.conn.query_row("SELECT x.target_session_id,x.execution_turn_id FROM executions cur JOIN assignments ca ON ca.id=cur.assignment_id JOIN executions x ON x.task_id=cur.task_id AND x.host_id=cur.host_id AND x.host_incarnation=cur.host_incarnation JOIN assignments a ON a.id=x.assignment_id WHERE cur.id=?1 AND x.id!=cur.id AND a.kind='worker' AND a.state='ended' AND a.scope=ca.scope AND a.agent_id=?2 AND a.workspace IS ?3 AND x.execution_status='completed' AND (x.delivery_status='accepted' OR(x.dispatch_origin='root' AND x.delivery_status='not_applicable')) AND x.execution_turn_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM executions other JOIN assignments oa ON oa.id=other.assignment_id WHERE other.id!=cur.id AND other.target_session_id=x.target_session_id AND other.execution_status IN('queued','running','unknown') AND other.dispatch_status!='rejected' AND oa.state!='retired') ORDER BY x.settled_at DESC LIMIT 1",params![eid,agent,default["workspace"]["path"].as_str()],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?;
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
    fn dispatch_work(
        &self,
        caller: &CallContext,
        a: &Value,
        out: &Value,
        invocation: &Value,
        cancel: &AtomicBool,
    ) -> Result<Value> {
        let eid = field(out, "execution_id")?;
        let (previous, reserved) = self.with_store(|s| ledger::dispatch_receipt(s, eid))?;
        if previous["dispatch_status"] != "prepared" || reserved {
            return Ok(previous);
        }

        let prepared = self
            .with_store(|s| ledger::check_dispatch_intent(&s.conn, Some(caller), eid))
            .and_then(|()| self.prepare_native(caller, a, out, invocation, cancel));
        let params = match prepared {
            Ok(Some(p)) => p,
            Ok(None) => return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0)),
            Err(error) => {
                self.with_store(|s| ledger::reject_unreserved(s, caller, eid, &error.to_string()))?;
                return Err(error);
            }
        };
        // Cancellation here is before the request is sent. If cancellation races
        // after this check, Host's live invocation capability still governs it.
        if cancel.load(Ordering::Acquire) {
            self.with_store(|s| {
                s.dispatch_outcome(eid, "rejected", "call cancelled before delegation")
            })?;
            return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
        }
        let expected_target = params["target"]["session_id"].as_str().map(str::to_owned);
        let result = self.rpc.call("turn.delegate", params).and_then(|r| {
            if r["status"] == "rejected" {
                // The native method explicitly confirms the delegated input was
                // not accepted. A transport error cannot use this path.
                let code = r["fault"]["code"]
                    .as_u64()
                    .ok_or_else(|| anyhow!("invalid rejection receipt"))?;
                let detail = format!("turn.delegate: Host rejected delegated input ({code})");
                self.with_store(|s| s.dispatch_outcome(eid, "rejected", &detail))?;
                return Ok(());
            }
            let snap = &r["snapshot"];
            let mid = field(&r, "task_message_id")?;
            ensure!(
                r["accepted"]["result"]["delivery"] == "accepted"
                    && r["accepted"]["message_id"] == mid
                    && r["accepted"]["host_id"] == caller.host_id
                    && r["accepted"]["host_incarnation"] == caller.host_incarnation
                    && r["accepted"]["agent_id"] == snap["target"]["agent_id"]
                    && r["accepted"]["session_id"] == snap["target"]["session_id"]
                    && snap["task_message_id"] == mid
                    && snap["caller"]["session_id"] == caller.session_id
                    && snap["caller"]["agent_id"] == caller.agent_id
                    && snap["origin"]["turn_id"] == caller.turn_id
                    && snap["origin"]["tool_call_id"] == caller.tool_call_id
                    && snap["target"]["agent_id"] == a["configured_profile_id"]
                    && expected_target
                        .as_ref()
                        .is_none_or(|id| snap["target"]["session_id"] == *id),
                "unconfirmed delegation receipt"
            );
            self.observe_snapshot(snap)?;
            ensure!(
                self.with_store(|s| Ok(
                    ledger::dispatch_receipt(s, eid)?.0["dispatch_status"] == "accepted"
                ))?,
                "native delegation was not joined to its execution"
            );
            Ok(())
        });
        if let Err(error) = result {
            self.with_store(|s| ledger::dispatch_uncertain(s, eid, &error.to_string()))?;
        }
        let (receipt, _) = self.with_store(|s| ledger::dispatch_receipt(s, eid))?;
        ensure!(
            receipt["dispatch_status"] != "prepared",
            "native delegation was not recorded"
        );
        Ok(receipt)
    }

    // Independent formal Task dispatch. Both Router and the existing Scheduler
    // use this exact path; Host records a real root delegation, not a fake parent.
    pub(super) fn dispatch_formal(
        self: &Arc<Self>,
        caller: Option<&CallContext>,
        a: &Value,
        out: &Value,
        cancel: &AtomicBool,
    ) -> Result<Value> {
        let eid = field(out, "execution_id")?;
        let (previous, reserved) = self.with_store(|s| ledger::dispatch_receipt(s, eid))?;
        if previous["dispatch_status"] != "prepared" || reserved {
            return Ok(previous);
        }
        if a["executor_kind"] == "command" {
            return self.dispatch_command(caller, eid, cancel);
        }
        let prepared = (|| -> Result<Option<Value>> {
            self.with_store(|s| ledger::check_dispatch_intent(&s.conn, caller, eid))?;
            let agent = field(a, "configured_profile_id")?;
            let defaults = self.defaults(agent)?;
            safe_tools(&defaults, Role::Worker)?;
            let sid = self.worker_session(eid, agent, &defaults)?;
            let info = self.info(&sid, agent, "persistent")?;
            safe_tools(&info["config"], Role::Worker)?;
            let mut policy = effective_policy(&info["config"])?;
            policy["member_agents"] = json!(self.cfg.worker_members);
            let ws = info["config"]["workspace"]["path"].as_str();
            ensure!(
                !cancel.load(Ordering::Acquire),
                "call cancelled before dispatch"
            );
            let op = host_id()?;
            let mid = host_id()?;
            let brief = self.with_store(|s| {
                ledger::bind_dispatch(
                    s,
                    caller,
                    eid,
                    agent,
                    Some(&sid),
                    ws,
                    &policy,
                    Some((&op, &mid)),
                )
            })?;
            Ok(brief.map(|text|{
                let mut request=json!({"operation_id":op,"message_id":mid,"target":{"session_id":sid},"binding":{"mode":"revision","binding_revision":info["binding_revision"]},"text":text,"allow_delegation":!self.cfg.worker_members.is_empty()});
                for key in ["model","reasoning"] { if let Some(value)=a.get(key) && !value.is_null(){request[key]=value.clone();} }
                request
            }))
        })();
        let params = match prepared {
            Ok(Some(p)) => p,
            Ok(None) => return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0)),
            Err(err) => {
                if caller.is_none() && self.retryable_contention(eid, &err)? {
                    self.with_store(|s| s.defer_due(eid, &err.to_string()))?;
                } else {
                    self.reject_formal(caller, eid, &err.to_string())?;
                }
                return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
            }
        };
        if cancel.load(Ordering::Acquire) {
            self.with_store(|s| {
                s.dispatch_outcome(eid, "rejected", "call cancelled before delegation")
            })?;
            return self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0));
        }
        let response = self.rpc.call("session.delegate", params.clone());
        let merged = (|| -> Result<()> {
            let r = match response {
                Ok(r) => r,
                Err(e) => {
                    if let Some(f) = e.downcast_ref::<crate::common::HostFault>() {
                        // Business rejections before enqueue are definite. An
                        // internal/transport error is never evidence to retry.
                        if matches!(
                            f.code.as_u64(),
                            Some(
                                1001 | 1002
                                    | 1004
                                    | 1301
                                    | 1401
                                    | 2202
                                    | 3101
                                    | 3102
                                    | 3103
                                    | 3106
                                    | 3204
                                    | 3303
                                    | 3401
                                    | 3402
                                    | 3403
                                    | 3404
                            )
                        ) {
                            if caller.is_none() && f.code == 3103 {
                                self.with_store(|s| s.defer_due(eid, "Host busy"))?;
                            } else {
                                self.with_store(|s| {
                                    s.dispatch_outcome(eid, "rejected", &e.to_string())
                                })?;
                            }
                            return Ok(());
                        }
                    }
                    return Err(e);
                }
            };
            let snap = &r["result"]["snapshot"];
            let mid = &params["message_id"];
            ensure!(
                r["host_id"] == self.host
                    && r["host_incarnation"] == self.inc
                    && r["operation_id"] == params["operation_id"]
                    && r["agent_id"] == a["configured_profile_id"]
                    && r["session_id"] == params["target"]["session_id"]
                    && r["result"]["task_message_id"] == *mid
                    && r["result"]["accepted"]["delivery"] == "accepted"
                    && snap["task_message_id"] == *mid
                    && snap["operation_id"] == params["operation_id"]
                    && snap["automation_id"] == self.cfg.ext
                    && snap["caller"].is_null()
                    && snap["origin"].is_null()
                    && snap["target"]["agent_id"] == r["agent_id"]
                    && snap["target"]["session_id"] == r["session_id"],
                "unconfirmed root delegation receipt"
            );
            self.observe_snapshot(snap)?;
            ensure!(
                self.with_store(|s| Ok(
                    ledger::dispatch_receipt(s, eid)?.0["dispatch_status"] == "accepted"
                ))?,
                "native root delegation was not joined to execution"
            );
            Ok(())
        })();
        if let Err(e) = merged {
            self.with_store(|s| ledger::dispatch_uncertain(s, eid, &e.to_string()))?;
            self.resync.store(true, Ordering::Release);
        }
        self.with_store(|s| Ok(ledger::dispatch_receipt(s, eid)?.0))
    }
    pub(super) fn reject_formal(
        &self,
        caller: Option<&CallContext>,
        eid: &str,
        detail: &str,
    ) -> Result<()> {
        self.with_store(|s| {
            if let Some(c)=caller { ledger::reject_unreserved(s,c,eid,detail) }
            else {
                s.conn.execute("UPDATE executions SET dispatch_status='rejected',diagnostic=?2 WHERE id=?1 AND dispatch_status='prepared' AND native_operation_id IS NULL AND router_turn_id IS NULL",params![eid,detail])?;
                Ok(())
            }
        })
    }
    fn prepare_native(
        &self,
        caller: &CallContext,
        a: &Value,
        out: &Value,
        invocation: &Value,
        cancel: &AtomicBool,
    ) -> Result<Option<Value>> {
        let eid = field(out, "execution_id")?;
        let invocation_id = invocation
            .as_u64()
            .ok_or_else(|| anyhow!("missing Host tool invocation ID"))?;
        let agent = field(a, "configured_profile_id")?;
        let role = self.cfg.agents[agent];
        let mut eff = self.defaults(agent)?;
        ensure!(
            !cancel.load(Ordering::Acquire),
            "call cancelled before dispatch"
        );
        ensure!(role == Role::Helper, "live dispatch is for Helpers");
        let info = self.info(&self.cfg.session, &self.cfg.router, "persistent")?;
        eff["execution"] = info["config"]["execution"].clone();
        eff["workspace"] = info["config"]["workspace"].clone();
        safe_tools(&eff, Role::Helper)?;
        let ws = eff["workspace"]["path"].as_str();
        let policy = effective_policy(&eff)?;
        let brief =
            self.with_store(|s| ledger::bind_expected(s, caller, eid, agent, None, ws, &policy))?;
        Ok(brief.map(|text| {
            json!({
                "invocation_id":invocation_id,"action":"create","agent":agent,
                "mode":"memory","alias":out["alias"],"allow_delegation":false,"text":text
            })
        }))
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
