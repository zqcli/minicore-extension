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
    let s = scope.trim();
    if s.is_empty() || s.eq_ignore_ascii_case("global") {
        Err("Worker tasks require a named project scope; use Helper for non-project work".into())
    } else {
        Ok(s)
    }
}
fn helper_mid<'a>(a: &'a Value, helper: &str) -> Result<&'a str, String> {
    let len = a.as_object().ok_or("invalid agent arguments")?.len();
    match a["action"].as_str(){
        Some("create") if len==6 && a["agent"]==helper && a["mode"]=="memory" && a["allow_delegation"]==false=>{need(a,"member")?;},
        Some("send") if len==3=>{need(a,"target")?;},
        _=>return Err("only configured memory Helper, delegation=false, no overrides, or linked Helper send allowed".into())
    }
    let (mid, _) = need(a, "text")?
        .strip_prefix("Superagent helper ")
        .and_then(|v| v.split_once('\n'))
        .filter(|(id, body)| {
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
            || p["session_id"].as_str() != self.router_session.as_deref()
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
            && a["target"] == "team"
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
        self.db().source(&c, mid)?;
        let direct = self.db().all("SELECT session_id,state FROM agent_direct_messages WHERE id=? AND target_kind='helper'",[mid])?;
        if a["action"] == "send" {
            let members = self.db().all("SELECT session_id FROM chat_helpers WHERE member=? AND agent_id=? AND source_message_id NOT LIKE 'direct-%' LIMIT 2",[need(a,"target")?,helper])?;
            if members.len() != 1 {
                return Err("unlinked or ambiguous Helper member".into());
            }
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
        mut visit: impl FnMut(&Value) -> Result<bool, String>,
    ) -> Result<(), String> {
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
                    return Ok(());
                }
            }
            let Some(cursor) = page["next_cursor"].as_str().filter(|v| !v.is_empty()) else {
                break;
            };
            req["cursor"] = cursor.into();
        }
        Ok(())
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
        }
        let action = a["action"].as_str().unwrap_or("");
        let router = db.get_router()?;
        let bound = agent == self.router && router.as_deref() == Some(sid);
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
                | ("superagent_task", "create" | "update")
                | ("superagent_assign", "create" | "send" | "retire")
                | ("superagent_memory", "put" | "forget")
        );
        let _guard = (chat && local_write).then(|| self.mutation.lock().unwrap());
        check(cancel)?;
        if name == "superagent_report" {
            if worker.is_null() {
                return Err("only an assigned Worker may report".into());
            }
            let mut binding = Value::Null;
            if chat && project(need(&db.get_task(need(&worker, "task_id")?)?, "scope")?).is_ok() {
                let scan = self.history(sid, agent, 32, cancel, |i| {
                    if i["turn_id"] != turn || i["kind"] != "user" || i["source"]["kind"] == "agent"
                    {
                        return Ok(false);
                    }
                    if i["source"]["kind"] == "automation"
                        && i["source"]["automation_id"] == self.extension
                    {
                        binding = db.report_binding(need(&worker, "id")?, need(i, "message_id")?)?
                    }
                    Ok(true)
                });
                if scan.is_err() {
                    binding = Value::Null
                }
            }
            check(cancel)?;
            let r = db.add_report(
                sid,
                turn,
                need(p, "call_id")?,
                need(a, "kind")?,
                need(a, "summary")?,
                &a["evidence"],
                a["next_step"].as_str(),
                &binding,
                chat,
            )?;
            self.wake();
            return Ok(r);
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
                    if let Err(e) = self.collect_helpers(cancel) {
                        r["helper_error"] = format!("Helper result not verified: {e}").into()
                    }
                    check(cancel)?;
                    let mut items = db.claim(&c, limit(8)?)?;
                    self.attach_thread_contexts(db, &mut items, cancel);
                    r["items"] = json!(items);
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
                if let Some(id) = rid {
                    if id.starts_with("helper-"){if tid.is_some()||db.chat_get(&format!("report-{id}"))?["kind"]!="helper_result"{return Err("helper result relation mismatch".into())}}
                else if db.get_assignment(need(&db.get_report(id)?,"assignment_id")?)?["task_id"].as_str()!=tid{return Err("report/task relation mismatch".into())}
                } else if let Some(id) = tid {
                    db.get_task(id)?;
                }
                db.reply(
                    &c,
                    need(a, "reply_to")?,
                    need(a, "text")?,
                    a["kind"].as_str().unwrap_or("answer"),
                    tid,
                    rid,
                    a["reply_id"].as_str(),
                )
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
                "id title scope status blocked_reason updated_at",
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
                if chat {
                    if changes.get("scope").is_some() {
                        changes["scope"] = project(need(&changes, "scope")?)?.into()
                    } else {
                        project(need(&db.get_task(task()?)?, "scope")?)?;
                    }
                }
                db.update_task(task()?, &changes, &source()?)
            }
            ("superagent_assign", "get") => db.get_assignment(assignment()?),
            ("superagent_assign", "list") => Ok(json!(db.list_assignments(task()?, limit(20)?)?)),
            ("superagent_assign", "status") => {
                let mut rows = db.list_effects(status, limit(20)?)?;
                for r in &mut rows {
                    r["host_request_id"] = r["payload"]["host_request_id"].clone()
                }
                Ok(preview(
                    rows,
                    "id kind assignment_id state result updated_at host_request_id",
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
                    db.create_assignment(task()?, profile, &src, prompt)?
                } else {
                    if chat {
                        project(need(
                            &db.get_task(need(&db.get_assignment(assignment()?)?, "task_id")?)?,
                            "scope",
                        )?)?;
                    }
                    db.queue_send(assignment()?, prompt, &src)?
                };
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
    fn attach_thread_contexts(&self, db: &Store, items: &mut [Value], cancel: &AtomicBool) {
        for item in items.iter_mut() {
            if item["direction"] != "user" {
                continue;
            }
            let tid = item["thread_id"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    item["reply_to"]
                        .as_str()
                        .and_then(|parent| db.thread_id_for_message(parent).ok().flatten())
                });
            let Some(tid) = tid else {
                continue;
            };
            let Ok(Some(mut tc)) = db.thread_context_brief(&tid) else {
                continue;
            };
            let helper_live = tc["previous_helper"]["session_id"]
                .as_str()
                .map(|h_sid| self.is_helper_session_live(h_sid, cancel));
            if let Some(live) = helper_live {
                tc["previous_helper"]["live"] = json!(live);
                if !live {
                    tc["re_dispatch_hint"] = json!(
                        "Previous memory Helper session is no longer live. Keep this Thread unchanged and dispatch a new memory Helper (same or new member name) carrying `prior_summary` as context."
                    );
                }
            }
            item["thread_context"] = tc;
        }
    }
    fn link_helper(&self, c: &Value, a: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        let mid = need(a, "source_message_id")?;
        let child = need(a, "helper_session_id")?;
        let child_mid = need(a, "helper_message_id")?;
        let helper = self.helper.as_deref().ok_or("Helper not configured")?;
        self.db().source(c, mid)?;
        let mut receipt = None;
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
                if r["host_id"] == self.host["host_id"]
                    && r["agent_id"] == helper
                    && r["session_id"] == child
                    && r["message_id"] == child_mid
                    && need(i, "tool_call_id").is_ok()
                    && ["session", "message"]
                        .iter()
                        .all(|&k| r["result"]["steps"][k]["status"] == "succeeded")
                    && i["delegations"].as_array().is_some_and(|ds| {
                        ds.iter().any(|d| {
                            d["origin"]["turn_id"] == c["turn_id"]
                                && d["origin"]["tool_call_id"] == i["tool_call_id"]
                                && d["child"]["session_id"] == child
                                && d["child"]["agent_id"] == helper
                                && d["task_message_id"] == child_mid
                        })
                    })
                {
                    receipt = Some((i["tool_call_id"].clone(), need(&r, "member")?.to_owned()));
                }
            }
            if let Some((id, member)) = &receipt
                && i["kind"] == "assistant"
            {
                for part in i["response"]["content"].as_array().into_iter().flatten() {
                    let call = &part["data"];
                    if part["type"] != "tool_call"
                        || &call["tool_call_id"] != id
                        || call["name"] != "agent"
                    {
                        continue;
                    }
                    let args = &call["arguments"];
                    if args["action"] != "create"
                        || helper_mid(args, helper)? != mid
                        || args["member"] != member.as_str()
                    {
                        return Err("native helper call does not match claimed input".into());
                    }
                    let _guard = self.mutation.lock().unwrap();
                    check(cancel)?;
                    let src = self.db().source(c, mid)?;
                    linked = Some(
                        self.db()
                            .link_helper(child, helper, child_mid, member, &src)?,
                    );
                    self.wake();
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        linked.ok_or_else(|| "no verified current native helper creation receipt".into())
    }
    pub(super) fn collect_helpers(&self, cancel: &AtomicBool) -> Result<(), String> {
        let db = self.db();
        let (Some(router), Some(helper)) = (&self.router_session, &self.helper) else {
            return Ok(());
        };
        if db.all("SELECT 1 FROM chat_helpers WHERE agent_id=?1 AND state IN ('dispatched','unknown') AND source_message_id NOT LIKE 'direct-%' UNION ALL SELECT 1 FROM agent_direct_messages d JOIN chat_helpers h ON h.session_id=d.session_id WHERE d.target_kind='helper' AND d.state='via_router' AND h.agent_id=?1 AND NOT EXISTS(SELECT 1 FROM chat_messages m WHERE m.reply_to=d.id AND m.kind='helper_result') LIMIT 1",[helper])?.is_empty(){return Ok(())}

        // On a continued native member the Host issues a new task_message_id.
        // The result may precede its send receipt in the backward page stream.
        let mut results = vec![];
        let mut sends = HashMap::new();
        self.history(router,&self.router,32,cancel,|i|{
            let source=&i["source"];
            if i["kind"]=="user" && i["turn_id"].is_string() && source["kind"]=="agent" && source["relation"]=="child" && source["message_kind"]=="result" && source["source"]["agent_id"]==helper.as_str() && i["in_reply_to"].is_string(){
                results.push(i.clone());
            }
            if i["kind"]=="tool_result" && i["name"]=="agent" && i["result"]["outcome"]=="success" {
                for d in i["delegations"].as_array().into_iter().flatten(){
                    if d["origin"]["turn_id"]==i["turn_id"] && d["origin"]["tool_call_id"]==i["tool_call_id"] && d["child"]["agent_id"]==helper.as_str() {
                        let key=(need(i,"turn_id")?.to_owned(),need(i,"tool_call_id")?.to_owned());
                        sends.insert(key,(need(&d["child"],"session_id")?.to_owned(),need(d,"task_message_id")?.to_owned()));
                    }
                }
            }
            if i["kind"]=="assistant" && !sends.is_empty(){
                for part in i["response"]["content"].as_array().into_iter().flatten(){
                    let call=&part["data"];let args=&call["arguments"];
                    if part["type"]!="tool_call" || call["name"]!="agent" || args["action"]!="send"{continue}
                    let key=(need(i,"turn_id")?.to_owned(),need(call,"tool_call_id")?.to_owned());
                    if let Some((sid,receipt))=sends.remove(&key) && let Ok(mid)=helper_mid(args,helper){
                        let member=need(args,"target")?;
                        db.with_db(|c|c.execute("UPDATE agent_direct_messages SET host_request_id=?1 WHERE id=?2 AND state='via_router' AND session_id=?3 AND EXISTS (SELECT 1 FROM chat_helpers WHERE session_id=?3 AND member=?4 AND agent_id=?5)",rusqlite::params![receipt,mid,sid,member,helper]).map_err(|e|e.to_string()))?;
                    }
                }
            }
            Ok(false)
        })?;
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
                let parent:Option<(String,bool)>=tx.query_row(
                    "SELECT source_message_id,1 FROM chat_helpers WHERE session_id=?1 AND agent_id=?2 AND message_id=?3 AND state IN ('unknown','dispatched') AND source_message_id NOT LIKE 'direct-%'
                     UNION ALL SELECT d.id,0 FROM agent_direct_messages d JOIN chat_helpers h ON d.session_id=h.session_id WHERE h.session_id=?1 AND h.agent_id=?2 AND d.host_request_id=?3 AND d.state='via_router' LIMIT 1",
                    params![sid,helper,reply],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(err)?;
                let Some((parent,initial))=parent else{return Ok(false)};
                let n=tx.execute("INSERT INTO chat_messages(id,direction,text,reply_to,report_id,kind,created_at,state) VALUES(?,'report',?,?,?,'helper_result',?,'pending') ON CONFLICT(id) DO NOTHING",params![format!("report-helper-{rid}"),body,parent,format!("helper-{rid}"),scheduler::now()]).map_err(err)?;
                if initial{tx.execute("UPDATE chat_helpers SET state='returned',result_message_id=?1 WHERE session_id=?2 AND NOT EXISTS(SELECT 1 FROM agent_direct_messages WHERE session_id=?2 AND target_kind='helper' AND state='direct')",[rid,sid]).map_err(err)?;}
                tx.commit().map_err(err)?;
                Ok(n>0)
            })?;
            if changed {
                self.wake()
            }
        }
        Ok(())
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
                self.wake();
                return Ok(true);
            }
            Ok(false)
        })?;
        Ok(result)
    }
}
