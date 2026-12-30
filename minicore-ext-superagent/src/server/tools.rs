use super::*;
use crate::recall::Recall;

fn check(cancel: &AtomicBool) -> Result<(), String> {
    if cancel.load(Ordering::Acquire) {
        Err("tool cancelled".into())
    } else {
        Ok(())
    }
}
pub(super) fn project(scope: &str) -> Result<&str, String> {
    crate::store::validate_project_scope(scope).map_err(|_| {
        "Worker tasks require a named project scope; use Helper for non-project work".into()
    })
}
fn helper_mid<'a>(a: &'a Value, helper: &str) -> Result<&'a str, String> {
    let args = a.as_object().ok_or("invalid agent arguments")?;
    let action = need(a, "action")?;
    let allowed: &[&str] = match action {
        "create" => &[
            "action",
            "agent",
            "mode",
            "allow_delegation",
            "member",
            "text",
        ],
        "send" => &["action", "target", "text", "mode"],
        _ => {
            return Err(
                "only configured memory Helper create or linked Helper send allowed".into(),
            );
        }
    };
    if let Some(key) = args.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(format!(
            "Helper {action}: field {key} not allowed (no overrides)"
        ));
    }
    if action == "create" {
        need(a, "member")?;
        if a["agent"] != helper || a["mode"] != "memory" || a["allow_delegation"] != false {
            return Err(
                "only configured memory Helper, delegation=false, no overrides allowed".into(),
            );
        }
    } else {
        need(a, "target")?;
        if args.contains_key("mode") && !matches!(a["mode"].as_str(), Some("steer" | "follow_up")) {
            return Err("Helper send mode must be steer or follow_up".into());
        }
    }
    let (mid, _) = need(a, "text")?
        .strip_prefix("Superagent helper ")
        .and_then(|v| v.split_once('\n'))
        .filter(|(id, body)| {
            let id = id.strip_prefix("report-").unwrap_or(id);
            id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                && !body.trim().is_empty()
        })
        .ok_or("invalid claimed user input prefix")?;
    Ok(mid)
}
fn preview(mut rows: Vec<Value>, fields: &str, clip: &[(&str, usize)]) -> Value {
    for r in &mut rows {
        if let Some(o) = r.as_object_mut() {
            o.retain(|k, _| fields.split_whitespace().any(|s| s == k));
        }
        for &(k, n) in clip {
            if let Some(s) = r[k].as_str() {
                let short: String = s.chars().take(n).collect();
                let truncated = s.len() > short.len();
                if k == "goal" {
                    r["goal_preview"] = short.into();
                    r.as_object_mut().unwrap().remove(k);
                } else if truncated {
                    r[k] = short.into()
                }
                if truncated || k == "goal" {
                    r[format!("{k}_truncated")] = truncated.into()
                }
            }
        }
    }
    Value::Array(rows)
}
impl App {
    pub(super) fn gate(&self, p: &Value) -> Result<(), String> {
        let helper = self
            .helper
            .as_deref()
            .filter(|_| self.ready())
            .ok_or("public chat role policy not ready")?;
        if p["host_id"] != self.host["host_id"] {
            return Err("Host identity mismatch".into());
        }
        let name = need(p, "tool_name")?;
        if p["hook_id"] == HELPER_HOOK && p["agent_id"] == helper {
            return if name == "agent"
                || decls()
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|d| d["name"] == name)
            {
                Err("Helper cannot delegate or use Superagent business tools".into())
            } else {
                Ok(())
            };
        }
        if p["hook_id"] != ROUTER_HOOK
            || p["agent_id"] != self.router
            || self
                .router_session
                .get()
                .is_none_or(|sid| p["session_id"] != *sid)
            || p["source"] != "native"
        {
            return Err("not the configured native Router session".into());
        }
        if matches!(
            name,
            "superagent_task"
                | "superagent_assign"
                | "superagent_inbox"
                | "superagent_reply"
                | "superagent_memory"
                | "superagent_recall"
                | "find_history"
        ) {
            return Ok(());
        }
        let a = &p["arguments"];
        if name != "agent" {
            return Err("Router cannot execute general tools".into());
        }
        if a["action"] == "inspect"
            && (a["target"].is_null() || a["target"] == "team")
            && a.as_object().is_some_and(|o| {
                o.keys()
                    .all(|k| matches!(k.as_str(), "action" | "target" | "limit" | "cursor"))
            })
        {
            return Ok(());
        }
        let mid = helper_mid(a, helper)?;
        let mut c = p.clone();
        c["call_id"] = need(p, "tool_call_id")?.into();
        let paused = mid.strip_prefix("report-");
        if let Some(rid) = paused {
            self.db().verify_helper_report(&c, rid)?;
        } else {
            self.db().source(&c, mid)?;
        }
        let direct = self.db().all("SELECT session_id,state FROM agent_direct_messages WHERE id=? AND target_kind='helper'",[mid])?;
        if a["action"] == "send" {
            let target = need(a, "target")?;
            let mut members = if let Some(inc) = self.host["host_incarnation"].as_str() {
                self.db().all(
                    "SELECT session_id FROM chat_helpers
                     WHERE member=?1 AND agent_id=?2
                       AND source_message_id NOT LIKE 'direct-%'
                       AND state!='dismissed'
                       AND host_incarnation=?3
                     LIMIT 2",
                    rusqlite::params![target, helper, inc],
                )?
            } else {
                Vec::new()
            };
            if members.is_empty() {
                members = self.db().all(
                    "SELECT session_id FROM chat_helpers
                     WHERE member=?1 AND agent_id=?2
                       AND source_message_id NOT LIKE 'direct-%'
                       AND state!='dismissed'
                       AND host_incarnation IS NULL
                     LIMIT 2",
                    [target, helper],
                )?;
            }
            if members.len() != 1 {
                return Err("unlinked or ambiguous Helper member".into());
            }
            self.db()
                .verify_helper_scope(need(&members[0], "session_id")?, paused)?;
            if let Some(d) = direct.first()
                && (d["state"] != "via_router" || d["session_id"] != members[0]["session_id"])
            {
                return Err("Helper follow-up target mismatch".into());
            }
        } else if !direct.is_empty() {
            return Err("Helper follow-up requires send to the linked member".into());
        }
        Ok(())
    }
    pub(super) fn history(
        &self,
        sid: &str,
        agent: &str,
        limit: usize,
        cancel: &AtomicBool,
        visit: impl FnMut(&Value) -> Result<bool, String>,
    ) -> Result<(), String> {
        self.scan_history(sid, agent, limit, cancel, visit)
            .map(|_| ())
    }
    pub(super) fn scan_history(
        &self,
        sid: &str,
        agent: &str,
        limit: usize,
        cancel: &AtomicBool,
        mut visit: impl FnMut(&Value) -> Result<bool, String>,
    ) -> Result<bool, String> {
        let mut req = json!({"limit":limit,"direction":"backward"});
        for _ in 0..8 {
            check(cancel)?;
            let page = self.history_page(sid, agent, req.clone(), cancel)?;
            for item in page["items"]
                .as_array()
                .ok_or("invalid history items")?
                .iter()
                .rev()
            {
                if visit(item)? {
                    return Ok(true);
                }
            }
            let Some(cursor) = page["next_cursor"].as_str().filter(|v| !v.is_empty()) else {
                return Ok(true);
            };
            req["cursor"] = cursor.into();
        }
        Ok(false)
    }
    pub(super) fn history_page(
        &self,
        sid: &str,
        agent: &str,
        req: Value,
        cancel: &AtomicBool,
    ) -> Result<Value, String> {
        let mut snap = self.rpc.call_cancellable(
            "session.history.read",
            json!({"target":{"session_id":sid},"request":req}),
            cancel,
        )?;
        if snap["session_id"] != sid
            || snap["agent_id"] != agent
            || snap
                .get("host_id")
                .is_some_and(|h| h != &self.host["host_id"])
        {
            return Err("history target identity mismatch".into());
        }
        Ok(snap["data"].take())
    }
    fn source(&self, c: &Value, a: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        if self.helper.is_some() {
            if !a["source_position"].is_null() {
                return Err("public chat requires source_message_id".into());
            }
            check(cancel)?;
            return self.db().source(c, need(a, "source_message_id")?);
        }
        let mut source = None;
        self.history(need(c,"session_id")?,need(c,"agent_id")?,32,cancel,|i|{
            if i["turn_id"]!=c["turn_id"]||i["kind"]!="user"{return Ok(false)}
            if i["source"]["kind"]!="user" || need(i,"message_id").is_err() || (!a["source_position"].is_null() && (a["source_position"].as_u64().is_none() || a["source_position"]!=i["position"])) {return Err("latest current-turn input is not the specified actual user request".into())}
            source=Some(json!({"host_id":c["host_id"],"agent_id":c["agent_id"],"session_id":c["session_id"],"turn_id":c["turn_id"],"call_id":c["call_id"],"position":i["position"],"recorded_at":i["recorded_at"],"message_id":i["message_id"]}));Ok(true)
        })?;
        check(cancel)?;
        source.ok_or_else(|| "no verifiable current user input".into())
    }
    pub(super) fn invoke(&self, p: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        check(cancel)?;
        let db = self.db();
        let chat = self.helper.is_some();
        let name = need(p, "name")?;
        let a = &p["arguments"];
        let mut c = p["context"].clone();
        let sid = need(&p["context"], "session_id")?;
        let agent = need(&p["context"], "agent_id")?;
        let turn = need(&p["context"], "turn_id")?;
        c["call_id"] = need(p, "call_id")?.into();
        if c["host_id"] != self.host["host_id"] {
            return Err("Host identity mismatch".into());
        }
        let schema = &decls()
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["name"] == name)
            .ok_or("unknown tool")?["input_schema"];
        for (key, v) in a.as_object().ok_or("invalid arguments")? {
            let spec = &schema["properties"][key];
            if !match spec["type"].as_str() {
                Some("string") => v.is_string(),
                Some("integer") => v.is_i64(),
                Some("array") => v.as_array().is_some_and(|x| x.iter().all(Value::is_string)),
                Some("boolean") => v.is_boolean(),
                Some("object") => v.is_object(),
                _ => false,
            } {
                return Err(format!("unknown or invalid argument: {key}"));
            }
            if let Some(allowed) = spec["enum"].as_array()
                && !allowed.contains(v)
            {
                return Err(format!("invalid enum argument: {key}"));
            }
            if spec["type"] == "object"
                && let (Some(props), Some(obj)) = (spec["properties"].as_object(), v.as_object())
            {
                for (nested_k, nested_v) in obj {
                    if let Some(allowed) = props.get(nested_k).and_then(|s| s["enum"].as_array())
                        && !allowed.contains(nested_v)
                    {
                        return Err(format!("invalid enum argument: {key}.{nested_k}"));
                    }
                }
            }
        }
        let action = a["action"].as_str().unwrap_or("");
        let router = db.get_router()?;
        let bound = agent == self.router
            && router.as_deref() == Some(sid)
            && (!chat || self.router_session.get().is_some_and(|s| s == sid));
        let bind = name == "superagent_task"
            && action == "bind"
            && agent == self.router
            && router.is_none();
        let worker = if bound || bind {
            Value::Null
        } else {
            let w = db.assignment_for_session(sid)?;
            if w["worker_profile"] != agent || !self.workers.contains(agent) {
                return Err("Session is not the bound Router or an assigned Worker".into());
            }
            w
        };
        let scope = a["scope"].as_str();
        let query = a["query"].as_str();
        let status = a["status"].as_str();
        let limit = |default| -> Result<usize, String> {
            a.get("limit").map_or(Ok(default), |v| {
                v.as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| "invalid limit".into())
            })
        };
        let task = || need(a, "task_id");
        let assignment = || need(a, "assignment_id");
        let local_write = matches!(
            (name, action),
            ("superagent_reply", _)
                | ("superagent_inbox", "finish")
                | (
                    "superagent_task",
                    "create" | "update" | "authorize_review" | "revoke_review"
                )
                | (
                    "superagent_assign",
                    "create" | "send" | "clarify" | "retire" | "broadcast" | "cancel"
                )
                | ("superagent_memory", "put" | "forget")
        );
        let _guard = (chat && local_write).then(|| self.mutation.lock().unwrap());
        check(cancel)?;
        // Reports and chained peer messages must use the same verified turn.
        let worker_turn_binding = |aid: &str| -> Result<Value, String> {
            if !chat || project(need(&db.get_task(need(&worker, "task_id")?)?, "scope")?).is_err() {
                return Ok(Value::Null);
            }
            let mut binding = Value::Null;
            let scan = self.history(sid, agent, 32, cancel, |i| {
                if i["turn_id"] != turn || i["kind"] != "user" || i["source"]["kind"] == "agent" {
                    return Ok(false);
                }
                if i["source"]["kind"] == "automation"
                    && i["source"]["automation_id"] == self.extension
                {
                    binding = db.report_binding(aid, need(i, "message_id")?)?;
                }
                Ok(true)
            });
            // Keep unverified evidence without granting task authority.
            Ok(if scan.is_ok() { binding } else { Value::Null })
        };
        if name == "superagent_report" {
            if worker.is_null() {
                return Err("only an assigned Worker may report".into());
            }
            let binding = worker_turn_binding(need(&worker, "id")?)?;
            check(cancel)?;
            let r = db.add_report_with_waiting(
                sid,
                turn,
                need(p, "call_id")?,
                need(a, "kind")?,
                need(a, "summary")?,
                &a["evidence"],
                a["next_step"].as_str(),
                a["waiting_for"].as_str(),
                &binding,
                chat,
            )?;
            self.wake();
            return Ok(r);
        }
        if name == "superagent_message" {
            if worker.is_null() {
                return Err("only an assigned active Worker may use superagent_message".into());
            }
            let aid = need(&worker, "id")?;
            let peer_action = a["action"].as_str().unwrap_or("send");
            match peer_action {
                "list" => {
                    let peers = db.list_project_peers(aid)?;
                    return Ok(json!({"peers": peers}));
                }
                "send" => {
                    let to = need(a, "to")?;
                    let body = need(a, "text")?;
                    let kind = a["kind"].as_str().unwrap_or("question");
                    let in_reply_to = a["in_reply_to"].as_str();
                    let binding = worker_turn_binding(aid)?;
                    let run_request_id = binding["source_message_id"]
                        .as_str()
                        .filter(|s| !s.starts_with("direct:"));
                    check(cancel)?;
                    let r = db.send_peer_with_mode(
                        aid,
                        to,
                        body,
                        kind,
                        in_reply_to,
                        run_request_id,
                        sid,
                        turn,
                        need(p, "call_id")?,
                        a["mode"].as_str().unwrap_or("follow_up"),
                    )?;
                    self.wake();
                    return Ok(r);
                }
                _ => return Err("invalid superagent_message action: must be list or send".into()),
            }
        }
        if !worker.is_null() {
            if name != "superagent_memory" || !matches!(action, "search" | "search_page" | "get") {
                return Err("only Router may use this action".into());
            }
            let t = db.get_task(need(&worker, "task_id")?)?;
            if scope != Some("global") && scope != Some(need(&t, "scope")?) {
                return Err("Worker memory limited to global or task scope".into());
            }
        }
        let source = || self.source(&c, a, cancel);
        match (name, action) {
            ("superagent_inbox" | "superagent_reply", _) if !chat => {
                Err("only bound public-chat Router may use this tool".into())
            }
            ("superagent_inbox", "claim" | "status") => {
                let mut r = json!({"helper_agent_id":self.helper,"worker_agent_ids":self.workers});
                if action == "claim" {
                    if let Err(e) = self.collect_helpers(true, cancel) {
                        r["helper_error"] = format!("Helper result not verified: {e}").into()
                    }
                    check(cancel)?;
                    let mut items = db.claim(&c, limit(8)?)?;
                    if let Some(err) = self.attach_thread_contexts(db, &mut items, cancel) {
                        r["thread_context_error"] = json!(err);
                    }
                    r["items"] = json!(items);
                    r["active_assignments"] = json!(db.active_assignments_brief(24)?);
                }
                let status = db.status()?;
                r.as_object_mut()
                    .unwrap()
                    .extend(status.as_object().ok_or("invalid chat status")?.clone());
                Ok(r)
            }
            ("superagent_inbox", "link_helper") => self.link_helper(&c, a, cancel),
            ("superagent_inbox", "finish") => {
                let mut r = db.finish(&c, need(a, "message_id")?)?;
                r["remaining_pending"] = db.status()?["pending"].clone();
                Ok(r)
            }
            ("superagent_reply", _) => {
                let tid = a["task_id"].as_str();
                let rid = a["report_id"].as_str();
                let reply_to = need(a, "reply_to")?;
                let body = need(a, "text")?;
                let kind = need(a, "kind")?;
                let reply_id = a["reply_id"].as_str();
                if a["finish"].as_bool() == Some(true) {
                    db.reply_and_finish(&c, reply_to, body, kind, tid, rid, reply_id)
                } else {
                    db.reply_checked(&c, reply_to, body, kind, tid, rid, reply_id)
                }
            }
            ("superagent_recall", "get" | "search" | "rebuild") => {
                let mut args = a.clone();
                if args["history_source"].is_null() {
                    args["history_source"] = if chat { "chat" } else { "host" }.into()
                }
                match args["history_source"].as_str() {
                    Some("chat") if chat && args["turn_id"].is_null() => {}
                    Some("host") if args["message_id"].is_null() => {
                        self.router_info(sid, cancel)?;
                    }
                    _ => return Err("invalid recall source or message/turn id".into()),
                }
                let mut context = c.clone();
                context["host_incarnation"] = self.host["host_incarnation"].clone();
                Recall::open(&self.path)?.run(db, &context, &args, |req| {
                    check(cancel)?;
                    self.rpc
                        .call_cancellable("session.history.read", req.clone(), cancel)
                })
            }
            ("superagent_task", "bind") if !chat => {
                source()?;
                self.router_info(sid, cancel)?;
                check(cancel)?;
                Ok(json!({"router_session":db.bind_router(sid)?}))
            }
            ("superagent_task", "search") => Ok(preview(
                db.list_tasks(query, status, limit(30)?, scope)?,
                "id title scope status blocked_reason updated_at role label last_report_kind waiting_for last_report_summary peer_msg_count",
                &[],
            )),
            ("superagent_task", "summary") => db.summarize_tasks(scope),
            ("superagent_task", "get") => db.get_task(task()?),
            ("superagent_task", "reports") => Ok(preview(
                db.list_reports(task()?, limit(20)?)?,
                "id kind assignment_id summary created_at",
                &[],
            )),
            ("superagent_task", "report") => {
                let id = need(a, "report_id")?;
                let r = db.get_report(id)?;
                db.ack_report(id)?;
                Ok(r)
            }
            ("superagent_task", "search_page" | "reports_page")
            | ("superagent_memory", "search_page") => {
                let k = if action == "reports_page" {
                    task()?;
                    "report"
                } else if name == "superagent_task" {
                    "task"
                } else {
                    "memory"
                };
                let mut page_args = a.clone();
                page_args["limit"] = limit(20)?.into();
                for f in ["since", "until"] {
                    if let Some(s) = a[f].as_str() {
                        let time = if s.len() == 10 {
                            format!("{s}T00:00:00Z")
                        } else {
                            s.into()
                        };
                        page_args[f] = time
                            .parse::<jiff::Timestamp>()
                            .map_err(|_| "invalid time filter")?
                            .as_millisecond()
                            .into()
                    }
                }
                let mut r = db.search_page(k, &page_args)?;
                let Value::Array(rows) = r["items"].take() else {
                    return Err("missing items".into());
                };
                r["items"] = match k {
                    "task" => preview(
                        rows,
                        "id title goal scope status blocked_reason created_at updated_at",
                        &[("goal", 512), ("blocked_reason", 512)],
                    ),
                    "report" => preview(
                        rows,
                        "id kind assignment_id assignment_status current task_status summary created_at",
                        &[("summary", 1024)],
                    ),
                    _ => preview(
                        rows,
                        "scope key value source active updated_at revision",
                        &[("value", 2048)],
                    ),
                };
                Ok(r)
            }
            ("superagent_task", "create") => {
                let s = status.unwrap_or("todo");
                if !matches!(s, "backlog" | "todo") {
                    return Err("new Task must start in backlog or todo".into());
                }
                db.create_task(
                    need(a, "title")?,
                    need(a, "goal")?,
                    &a["acceptance"],
                    if chat {
                        project(need(a, "scope")?)?
                    } else {
                        scope.unwrap_or("global")
                    },
                    &source()?,
                    s,
                )
            }
            ("superagent_task", "update") => {
                let mut changes = a["changes"].clone();
                if chat
                    && a["reviewer_report_id"].as_str().is_some()
                    && a["source_message_id"].is_null()
                {
                    let tid = task()?;
                    project(need(&db.get_task(tid)?, "scope")?)?;
                    return db.approve_task_via_review_grant(
                        &c,
                        tid,
                        need(a, "report_id")?,
                        need(a, "reviewer_report_id")?,
                        &changes,
                    );
                }
                if chat {
                    if changes.get("scope").is_some() {
                        changes["scope"] = project(need(&changes, "scope")?)?.into()
                    } else {
                        project(need(&db.get_task(task()?)?, "scope")?)?;
                    }
                }
                db.update_task(task()?, &changes, &source()?)
            }
            ("superagent_task", "authorize_review") => {
                if !chat {
                    return Err("authorize_review requires public-chat Router mode".into());
                }
                let tid = task()?;
                project(need(&db.get_task(tid)?, "scope")?)?;
                db.authorize_review(&c, tid, need(a, "reviewer_assignment_id")?, &source()?)
            }
            ("superagent_task", "revoke_review") => {
                if !chat {
                    return Err("revoke_review requires public-chat Router mode".into());
                }
                let tid = task()?;
                project(need(&db.get_task(tid)?, "scope")?)?;
                db.revoke_review(&c, tid, &source()?)
            }
            ("superagent_assign", "broadcast") => {
                let ctx = if chat { c.clone() } else { source()? };
                let r = db.broadcast(&ctx, a, chat)?;
                self.wake();
                Ok(r)
            }
            ("superagent_assign", "inspect") => {
                use crate::ipc::ChatIpcBackend;
                let aid = assignment()?;
                let assignment = db.get_assignment(aid)?;
                let n = limit(6)?;
                if !(1..=20).contains(&n) {
                    return Err("limit must be 1..20".into());
                }
                let Some(sid) = assignment["session_id"].as_str() else {
                    return Ok(
                        json!({"assignment_id":aid,"session_id":null,"status":assignment["status"]}),
                    );
                };
                let mut row = self.inspect_session("worker", sid, None, n)?;
                row["status"] = assignment["status"].clone();
                row["state"] =
                    self.snapshot("session.state", sid, need(&assignment, "worker_profile")?)?;
                Ok(row)
            }
            ("superagent_assign", "cancel") => {
                if let Some(saved) = db.replay_cancel(&c, a)? {
                    return Ok(saved);
                }
                let ctx = if chat { c.clone() } else { source()? };
                self.cancel_worker_turn(&ctx, a, chat)
            }
            ("superagent_assign", "get") => db.get_assignment(assignment()?),
            ("superagent_assign", "list") => Ok(json!(db.list_assignments(task()?, limit(20)?)?)),
            ("superagent_assign", "status") => {
                let mut rows = db.list_effects(status, limit(20)?)?;
                db.enrich_effects_assignment_status(&mut rows)?;
                for r in &mut rows {
                    r["host_request_id"] = r["payload"]["host_request_id"].clone()
                }
                Ok(preview(
                    rows,
                    "id kind assignment_id state result updated_at host_request_id role label last_report_kind waiting_for last_report_summary peer_msg_count",
                    &[],
                ))
            }
            ("superagent_assign", "reconcile") => self.reconcile(need(a, "effect_id")?, cancel),
            ("superagent_assign", "create" | "send") => {
                let src = source()?;
                let prompt = need(a, "prompt")?;
                let r = if action == "create" {
                    let profile = need(a, "worker_profile")?;
                    if !self.workers.contains(profile) {
                        return Err(format!(
                            "worker_profile not configured; configured worker_agent_ids={}",
                            self.workers.iter().cloned().collect::<Vec<_>>().join(",")
                        ));
                    }
                    if chat {
                        project(need(&db.get_task(task()?)?, "scope")?)?;
                    }
                    let role = match a.get("role") {
                        None | Some(Value::Null) => None,
                        Some(Value::String(s)) => Some(s.as_str()),
                        Some(_) => return Err("invalid role".into()),
                    };
                    let label = match a.get("label") {
                        None | Some(Value::Null) => None,
                        Some(Value::String(s)) => Some(s.as_str()),
                        Some(_) => return Err("invalid label".into()),
                    };
                    db.create_assignment_with_identity(task()?, profile, &src, prompt, role, label)?
                } else {
                    if chat {
                        project(need(
                            &db.get_task(need(&db.get_assignment(assignment()?)?, "task_id")?)?,
                            "scope",
                        )?)?;
                    }
                    let mut src = src;
                    if let Some(mode) = a.get("mode") {
                        src["mode"] = mode.clone();
                    }
                    db.queue_send(assignment()?, prompt, &src)?
                };
                self.wake();
                Ok(r)
            }
            ("superagent_assign", "clarify") => {
                if !chat {
                    return Err("clarify requires public-chat Router mode".into());
                }
                let aid = assignment()?;
                let rid = need(a, "report_id")?;
                let prompt = need(a, "prompt")?;
                project(need(
                    &db.get_task(need(&db.get_assignment(aid)?, "task_id")?)?,
                    "scope",
                )?)?;
                let mut ctx = c.clone();
                if let Some(mode) = a.get("mode") {
                    ctx["mode"] = mode.clone();
                }
                let r = db.queue_clarify_send(aid, rid, prompt, &ctx)?;
                self.wake();
                Ok(r)
            }
            ("superagent_assign", "retire") => {
                db.transition_assignment(assignment()?, "ended", &source()?)
            }
            ("superagent_memory", "get") => db.get_memory(need(a, "scope")?, need(a, "key")?),
            ("superagent_memory", "search") => {
                Ok(json!(db.search_memory(query, scope, limit(20)?)?))
            }
            ("superagent_memory", "put" | "forget") => {
                let scope = need(a, "scope")?;
                let key = need(a, "key")?;
                let rev = Some(a["expected_revision"].as_i64().unwrap_or(0));
                if action == "put" {
                    db.put_memory(scope, key, need(a, "value")?, &source()?, rev, true)
                } else {
                    db.forget_memory(scope, key, rev, &source()?)
                }
            }
            _ => Err("unknown action".into()),
        }
    }
}

impl App {
    fn attach_thread_contexts(
        &self,
        db: &Store,
        items: &mut [Value],
        cancel: &AtomicBool,
    ) -> Option<String> {
        let mut first_error: Option<String> = None;
        for item in items.iter_mut() {
            if item["direction"] != "user" {
                continue;
            }
            let explicit_tid = item["thread_id"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let reply_to = item["reply_to"].as_str().map(str::to_owned);
            let current_req_id = item["id"].as_str().map(str::to_owned);
            let tid = match explicit_tid {
                Some(tid) => Some(tid),
                None => match reply_to.as_deref() {
                    Some(parent) => match db.thread_id_for_message(parent) {
                        Ok(found) => found,
                        Err(err) => {
                            item["thread_context_error"] = json!(err);
                            if first_error.is_none() {
                                first_error = Some(err);
                            }
                            continue;
                        }
                    },
                    None => None,
                },
            };
            let Some(tid) = tid else {
                continue;
            };
            let mut tc = match db.thread_context_brief_for_request(&tid, current_req_id.as_deref())
            {
                Ok(Some(tc)) => tc,
                Ok(None) => continue,
                Err(err) => {
                    item["thread_context_error"] = json!(err);
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                    continue;
                }
            };
            if let Some(h_sid) = tc["previous_helper"]["session_id"]
                .as_str()
                .map(str::to_owned)
            {
                let live = self.is_helper_session_live(&h_sid, cancel);
                let live_val = live.map(Value::Bool).unwrap_or(Value::Null);
                tc["previous_helper"]["live"] = live_val.clone();
                tc["previous_helper"]["session_live"] = live_val;
                if live == Some(false) {
                    tc["re_dispatch_hint"] = json!(
                        "Previous memory Helper session is no longer live. Keep this Thread unchanged and dispatch a new memory Helper (same or new member name) carrying `prior_summary` as context."
                    );
                }
            }
            item["thread_context"] = tc;
        }
        first_error
    }
    fn link_helper(&self, c: &Value, a: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        let mid = need(a, "source_message_id")?;
        let child = need(a, "helper_session_id")?;
        let child_mid = need(a, "helper_message_id")?;
        let helper = self.helper.as_deref().ok_or("Helper not configured")?;
        self.db().source(c, mid)?;
        self.db().verify_helper_scope(child, None)?;
        #[derive(Clone, Copy)]
        enum LinkReceiptKind {
            Create,
            Send,
            SendActive,
        }
        struct LinkReceipt {
            tool_call_id: Value,
            kind: LinkReceiptKind,
            receipt_member: Option<String>,
            del_name: Option<String>,
            host_incarnation: Option<String>,
        }
        let mut receipt: Option<LinkReceipt> = None;
        let mut linked = None;
        self.history(need(c, "session_id")?, &self.router, 32, cancel, |i| {
            if i["turn_id"] != c["turn_id"] {
                return Ok(false);
            }
            if i["kind"] == "tool_result"
                && i["name"] == "agent"
                && i["result"]["outcome"] == "success"
            {
                let Some(r) = i["result"]["output"]["content"]
                    .as_str()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
                else {
                    return Ok(false);
                };
                let is_create = ["session", "message"]
                    .iter()
                    .all(|&k| r["result"]["steps"][k]["status"] == "succeeded");
                let is_send = r["result"]["delivery"] == "accepted";
                let matched_del = i["delegations"].as_array().and_then(|ds| {
                    ds.iter().find(|d| {
                        d["origin"]["turn_id"] == c["turn_id"]
                            && d["origin"]["tool_call_id"] == i["tool_call_id"]
                            && d["child"]["session_id"] == child
                            && d["child"]["agent_id"] == helper
                            && d["task_message_id"] == child_mid
                    })
                });
                if r["host_id"] == self.host["host_id"]
                    && r["agent_id"] == helper
                    && r["session_id"] == child
                    && r["message_id"] == child_mid
                    && need(i, "tool_call_id").is_ok()
                {
                    let kind = match (is_create, is_send, matched_del) {
                        (true, _, Some(_)) => Some(LinkReceiptKind::Create),
                        (false, true, Some(_)) => Some(LinkReceiptKind::Send),
                        (false, true, None) => Some(LinkReceiptKind::SendActive),
                        _ => None,
                    };
                    if let Some(kind) = kind {
                        receipt = Some(LinkReceipt {
                            tool_call_id: i["tool_call_id"].clone(),
                            kind,
                            receipt_member: r["member"].as_str().map(str::to_owned),
                            del_name: matched_del
                                .and_then(|del| del["name"].as_str().map(str::to_owned)),
                            host_incarnation: r["host_incarnation"].as_str().map(str::to_owned),
                        });
                    }
                }
            }
            if let Some(rec) = &receipt
                && i["kind"] == "assistant"
            {
                for part in i["response"]["content"].as_array().into_iter().flatten() {
                    let call = &part["data"];
                    if part["type"] != "tool_call"
                        || call["tool_call_id"] != rec.tool_call_id
                        || call["name"] != "agent"
                    {
                        continue;
                    }
                    let args = &call["arguments"];
                    if helper_mid(args, helper)? != mid {
                        return Err("native helper call does not match claimed input".into());
                    }
                    let (dispatch_kind, member) = match (args["action"].as_str(), rec.kind) {
                        (Some("create"), LinkReceiptKind::Create) => {
                            let rm = rec
                                .receipt_member
                                .as_deref()
                                .ok_or("missing member in helper create receipt")?;
                            if args["member"] != rm {
                                return Err(
                                    "native helper call does not match claimed input".into()
                                );
                            }
                            ("create", rm)
                        }
                        (Some("send"), LinkReceiptKind::Send | LinkReceiptKind::SendActive) => {
                            let target_member = need(args, "target")?;
                            if rec.del_name.as_deref().is_some_and(|n| n != target_member) {
                                return Err("native helper send member mismatch".into());
                            }
                            let existing = self.db().get_helper(child)?;
                            if existing.is_null()
                                || existing["agent_id"] != helper
                                || existing["member"] != target_member
                            {
                                return Err(
                                    "helper send target does not match linked helper".into()
                                );
                            }
                            let kind_str = if matches!(rec.kind, LinkReceiptKind::Send) {
                                "send"
                            } else {
                                "send_active"
                            };
                            (kind_str, target_member)
                        }
                        _ => return Err("native helper call does not match claimed input".into()),
                    };
                    let _guard = self.mutation.lock().unwrap();
                    check(cancel)?;
                    let src = self.db().source(c, mid)?;
                    let inc = rec
                        .host_incarnation
                        .as_deref()
                        .or_else(|| self.host["host_incarnation"].as_str());
                    linked = Some(self.db().link_helper_with_meta(
                        child,
                        helper,
                        child_mid,
                        member,
                        &src,
                        dispatch_kind,
                        inc,
                    )?);
                    self.wake();
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        linked.ok_or_else(|| "no verified current native helper creation receipt".into())
    }
    pub(super) fn collect_helpers(
        &self,
        force_scan: bool,
        cancel: &AtomicBool,
    ) -> Result<(), String> {
        let db = self.db();
        let (Some(router), Some(helper)) = (self.router_session.get(), &self.helper) else {
            return Ok(());
        };
        if !force_scan
            && db.all(
                "SELECT 1 FROM chat_helpers WHERE agent_id=?1 AND state IN ('dispatched','unknown') AND source_message_id NOT LIKE 'direct-%'
                 UNION ALL
                 SELECT 1 FROM helper_dispatches WHERE agent_id=?1 AND state IN ('dispatched','unknown')
                 UNION ALL
                 SELECT 1 FROM agent_direct_messages d
                  JOIN chat_helpers h ON h.session_id=d.session_id
                  WHERE d.target_kind='helper'
                    AND d.state='via_router'
                    AND h.agent_id=?1
                    AND NOT EXISTS(SELECT 1 FROM chat_messages m WHERE m.reply_to=d.id AND m.kind='helper_result')
                    AND NOT EXISTS(SELECT 1 FROM helper_dispatches hd WHERE hd.source_message_id=d.id AND hd.state IN ('returned','dismissed','pruned'))
                 LIMIT 1",
                [helper],
            )?
            .is_empty()
        {
            return Ok(());
        }

        // On a continued native member the Host issues a new task_message_id.
        // The result may precede its send receipt in the backward page stream.
        struct SeenDispatch {
            sid: String,
            receipt: String,
            del_name: Option<String>,
            has_delegation: bool,
            host_incarnation: Option<String>,
        }
        struct DiscoveredDispatch {
            router_ctx: Value,
            action: String,
            sid: String,
            receipt: String,
            member: String,
            mid: String,
            host_incarnation: Option<String>,
        }
        let mut results = vec![];
        let mut dispatches: HashMap<(String, String), SeenDispatch> = HashMap::new();
        let mut discovered_by_item: Vec<Vec<DiscoveredDispatch>> = vec![];
        self.history(router, &self.router, 32, cancel, |i| {
            let source = &i["source"];
            if i["kind"] == "user"
                && i["turn_id"].is_string()
                && source["kind"] == "agent"
                && source["relation"] == "child"
                && source["message_kind"] == "result"
                && source["source"]["agent_id"] == helper.as_str()
                && i["in_reply_to"].is_string()
            {
                results.push(i.clone());
            }
            if i["kind"] == "tool_result"
                && i["name"] == "agent"
                && i["result"]["outcome"] == "success"
            {
                let parsed_receipt = i["result"]["output"]["content"]
                    .as_str()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok());
                let receipt_member = parsed_receipt
                    .as_ref()
                    .and_then(|r| r["member"].as_str().map(str::to_owned));
                let receipt_incarnation = parsed_receipt
                    .as_ref()
                    .and_then(|r| r["host_incarnation"].as_str().map(str::to_owned));
                let mut matched_any_delegation = false;
                for d in i["delegations"].as_array().into_iter().flatten() {
                    if d["origin"]["turn_id"] == i["turn_id"]
                        && d["origin"]["tool_call_id"] == i["tool_call_id"]
                        && d["child"]["agent_id"] == helper.as_str()
                    {
                        matched_any_delegation = true;
                        let key = (
                            need(i, "turn_id")?.to_owned(),
                            need(i, "tool_call_id")?.to_owned(),
                        );
                        let del_name = d["name"]
                            .as_str()
                            .map(str::to_owned)
                            .or_else(|| receipt_member.clone());
                        dispatches.insert(
                            key,
                            SeenDispatch {
                                sid: need(&d["child"], "session_id")?.to_owned(),
                                receipt: need(d, "task_message_id")?.to_owned(),
                                del_name,
                                has_delegation: true,
                                host_incarnation: receipt_incarnation.clone(),
                            },
                        );
                    }
                }
                if !matched_any_delegation
                    && let Some(r) = parsed_receipt.as_ref()
                    && r["host_id"] == self.host["host_id"]
                    && r["agent_id"] == helper.as_str()
                    && r["result"]["delivery"] == "accepted"
                    && let (Some(rsid), Some(rmid)) =
                        (r["session_id"].as_str(), r["message_id"].as_str())
                    && let (Ok(tid), Ok(cid)) = (need(i, "turn_id"), need(i, "tool_call_id"))
                {
                    dispatches.insert(
                        (tid.to_owned(), cid.to_owned()),
                        SeenDispatch {
                            sid: rsid.to_owned(),
                            receipt: rmid.to_owned(),
                            del_name: receipt_member,
                            has_delegation: false,
                            host_incarnation: receipt_incarnation,
                        },
                    );
                }
            }
            if i["kind"] == "assistant" && !dispatches.is_empty() {
                let mut item_dispatches: Vec<DiscoveredDispatch> = Vec::new();
                for part in i["response"]["content"].as_array().into_iter().flatten() {
                    let call = &part["data"];
                    let args = &call["arguments"];
                    if part["type"] != "tool_call" || call["name"] != "agent" {
                        continue;
                    }
                    let Some(action) = args["action"].as_str() else {
                        continue;
                    };
                    if !matches!(action, "create" | "send") {
                        continue;
                    }
                    let key = (
                        need(i, "turn_id")?.to_owned(),
                        need(call, "tool_call_id")?.to_owned(),
                    );
                    if let Some(seen) = dispatches.remove(&key)
                        && let Ok(mid) = helper_mid(args, helper)
                    {
                        if action == "create" && !seen.has_delegation {
                            continue;
                        }
                        let member = if action == "create" {
                            need(args, "member")?
                        } else {
                            need(args, "target")?
                        };
                        if seen.del_name.as_deref().is_some_and(|n| n != member) {
                            continue;
                        }
                        let dispatch_kind = if action == "create" {
                            "create"
                        } else if seen.has_delegation {
                            "send"
                        } else {
                            "send_active"
                        };
                        item_dispatches.push(DiscoveredDispatch {
                            router_ctx: json!({"session_id":router,"turn_id":key.0,"call_id":key.1}),
                            action: dispatch_kind.to_owned(),
                            sid: seen.sid,
                            receipt: seen.receipt,
                            member: member.to_owned(),
                            mid: mid.to_owned(),
                            host_incarnation: seen.host_incarnation,
                        });
                    }
                }
                if !item_dispatches.is_empty() {
                    discovered_by_item.push(item_dispatches);
                }
            }
            Ok(false)
        })?;
        // A stale historical dispatch must not prevent collecting unrelated results.
        let mut dispatch_error = None;
        for d in discovered_by_item.into_iter().rev().flatten() {
            if let Err(e) = db.auto_record_helper_dispatch(
                &d.router_ctx,
                &d.sid,
                helper,
                &d.receipt,
                &d.member,
                &d.mid,
                &d.action,
                d.host_incarnation.as_deref(),
            ) {
                dispatch_error.get_or_insert(e);
            }
        }
        for i in results.into_iter().rev() {
            let sid = need(&i["source"]["source"], "session_id")?;
            let reply = need(&i, "in_reply_to")?;
            let rid = need(&i, "message_id")?;
            let text = i["text"]
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("Native helper returned without text");
            let mut end = text.len().min(28000);
            while !text.is_char_boundary(end) {
                end -= 1
            }
            let mut body = text[..end].to_owned();
            if end < text.len() {
                body.push_str("\n[Excerpt truncated; see native history.]")
            }
            // Dismissal, ownership check and inbox insertion share one writer transaction.
            let changed=db.with_db(|c|{
                use rusqlite::{params,OptionalExtension};
                let err=|e:rusqlite::Error|e.to_string();
                let tx=c.unchecked_transaction().map_err(err)?;
                let parent:Option<String>=tx.query_row(
                    "SELECT source_message_id FROM helper_dispatches WHERE session_id=?1 AND agent_id=?2 AND task_message_id=?3 AND parent_task_message_id IS NULL AND state IN ('dispatched','unknown')
                     UNION ALL
                     SELECT source_message_id FROM chat_helpers WHERE session_id=?1 AND agent_id=?2 AND message_id=?3 AND state IN ('unknown','dispatched') AND source_message_id NOT LIKE 'direct-%' AND NOT EXISTS(SELECT 1 FROM helper_dispatches hd WHERE hd.task_message_id=chat_helpers.message_id)
                     UNION ALL
                     SELECT d.id FROM agent_direct_messages d JOIN chat_helpers h ON d.session_id=h.session_id WHERE h.session_id=?1 AND h.agent_id=?2 AND d.host_request_id=?3 AND d.state='via_router'
                     LIMIT 1",
                    params![sid,helper,reply],|r|r.get(0)).optional().map_err(err)?;
                let Some(parent)=parent else{return Ok(false)};
                let n=tx.execute("INSERT INTO chat_messages(id,direction,text,reply_to,report_id,kind,created_at,state) VALUES(?,'report',?,?,?,'helper_result',?,'pending') ON CONFLICT(id) DO NOTHING",params![format!("report-helper-{rid}"),body,parent,format!("helper-{rid}"),scheduler::now()]).map_err(err)?;
                tx.execute(
                    "UPDATE helper_dispatches SET state='returned',result_message_id=?1
                     WHERE session_id=?3 AND agent_id=?4 AND state IN ('dispatched','unknown')
                       AND (task_message_id=?2 OR parent_task_message_id=?2)",
                    params![rid, reply, sid, helper],
                ).map_err(err)?;
                tx.execute(
                    "UPDATE chat_helpers SET result_message_id=?1
                     WHERE session_id=?2 AND agent_id=?3 AND state NOT IN ('dismissed','pruned')",
                    params![rid, sid, helper],
                ).map_err(err)?;
                crate::store::recompute_helper_state_in_tx(&tx, sid, Some(helper)).map_err(err)?;
                tx.commit().map_err(err)?;
                Ok(n>0)
            })?;
            if changed {
                self.wake()
            }
        }
        dispatch_error.map_or(Ok(()), Err)
    }
    fn reconcile(&self, id: &str, cancel: &AtomicBool) -> Result<Value, String> {
        let db = self.db();
        let e = db.get_effect(id)?;
        if e["kind"] != "send" || e["state"] != "unknown" {
            return Err("only unknown send receipts with known session can be reconciled".into());
        }
        let a = db.get_assignment(need(&e, "assignment_id")?)?;
        let sid = need(&a, "session_id")?;
        let profile = need(&a, "worker_profile")?;
        let is_task_send = e["payload"]["direct_message_id"].is_null()
            && e["payload"]["source"]["direct_message_id"].is_null()
            && e["payload"]["peer_message_id"].is_null()
            && e["payload"]["source"]["peer_message_id"].is_null();
        self.info(sid, profile, "persistent", cancel)?;
        let mut result = json!({"state":"unknown","reason":"no matching bound input in bounded history read; do not replay"});
        self.history(sid, profile, 64, cancel, |i| {
            if i["kind"] == "user"
                && i["message_id"] == e["payload"]["host_request_id"]
                && i["source"]["kind"] == "automation"
                && i["source"]["automation_id"] == self.extension
                && !i["turn_id"].is_null()
            {
                check(cancel)?;
                result = db.resolve_send(id, need(i, "message_id")?, need(i, "turn_id")?)?;
                if is_task_send {
                    self.request_worker_reconcile();
                } else {
                    self.wake();
                }
                return Ok(true);
            }
            Ok(false)
        })?;
        Ok(result)
    }
}
