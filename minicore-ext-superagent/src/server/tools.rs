//! The gate runs on the Host reply reader: only local checks and ledger transactions here.
//! Automation round trips belong to tool workers, outside all mutation/ledger locks.
use super::*;
use crate::{
    recall::Recall,
    store::{self, validate_project_scope as project},
};

fn check(cancel: &AtomicBool) -> Result<(), String> {
    if cancel.load(Ordering::Acquire) {
        Err("tool cancelled".into())
    } else {
        Ok(())
    }
}

fn fields(a: &Value, allowed: &[&str]) -> Result<(), String> {
    let args = a.as_object().ok_or("invalid agent arguments")?;
    if args
        .keys()
        .any(|k| k != "action" && !allowed.contains(&k.as_str()))
    {
        return Err("unexpected agent field or unauthorized override".into());
    }
    Ok(())
}

impl App {
    fn router_authorized(&self, sid: &str, agent: &str, name: &str, args: &Value) -> bool {
        agent == self.router
            && match self.router_session() {
                Some(bound) => sid == bound,
                None => {
                    self.helper.is_none() && name == "superagent_task" && args["action"] == "bind"
                }
            }
    }

    pub(super) fn gate(&self, p: &Value) -> Result<(), String> {
        if !self.ready() || p["host_id"] != self.host_id {
            return Err("policy not ready or Host identity mismatch".into());
        }
        let agent = need(p, "agent_id")?;
        let name = need(p, "tool_name")?;
        let hook = need(p, "hook_id")?;
        if hook == HELPER_HOOK && self.helper.as_deref() == Some(agent) {
            return match name {
                "read" | "find_history" => Ok(()),
                _ => Err("Helper is read-only and cannot delegate or use Superagent tools".into()),
            };
        }
        if self.workers.contains(agent) && hook == worker_hook_id(agent) {
            return match name {
                "agent" => self.gate_peer(p, agent),
                "superagent_report" | "superagent_memory" | "superagent_message" => Ok(()),
                _ if name.starts_with("superagent_") => Err("Router-only tool".into()),
                _ => Ok(()),
            };
        }
        let sid = need(p, "session_id")?;
        if hook != ROUTER_HOOK
            || p["source"] != "native"
            || !self.router_authorized(sid, agent, name, &p["arguments"])
        {
            return Err("not the configured native Router session".into());
        }
        match name {
            "superagent_task" | "superagent_assign" | "superagent_inbox" | "superagent_reply"
            | "superagent_memory" | "superagent_recall" | "find_history" => Ok(()),
            "agent" => self.gate_router_agent(p, sid),
            _ => Err("Router cannot execute general tools".into()),
        }
    }

    fn active_worker(&self, sid: &str) -> Result<Value, String> {
        let row = self.db().active_assignment_for_host_session(sid)?;
        if row["status"] != "active"
            || row["host_id"] != self.host_id
            || !self.workers.contains(need(&row, "worker_profile")?)
        {
            return Err("exact host_session_id of an active Worker required".into());
        }
        Ok(row)
    }

    fn gate_peer(&self, p: &Value, agent: &str) -> Result<(), String> {
        let a = &p["arguments"];
        fields(a, &["target", "text", "mode", "in_reply_to"])?;
        if a["action"] != "send" {
            return Err("Workers may only send peer messages".into());
        }
        let mode = match a.get("mode").and_then(Value::as_str) {
            None | Some("steer") => "steer",
            Some("follow_up") => "follow_up",
            _ => {
                return Err(
                    "Workers may only send peer messages with mode=steer or follow_up".into(),
                );
            }
        };
        let sid = need(p, "session_id")?;
        let target = need(a, "target")?;
        if matches!(target, "parent" | "children" | "self" | "overview") {
            return Err("use an exact peer host_session_id".into());
        }
        let from = self.active_worker(sid)?;
        let to = self.active_worker(target)?;
        if from["worker_profile"] != agent || from["scope"] != to["scope"] || from["id"] == to["id"]
        {
            return Err("peer must be another active Worker in the same project".into());
        }
        // A peer/direct Turn need not have a delegation. Never infer one from a Session.
        let run = match p["task_message_id"].as_str() {
            Some(mid) => {
                self.db()
                    .get_run_by_task_message(&self.host_id, &self.host_incarnation, mid)?
            }
            None => Value::Null,
        };
        self.db().record_peer_gated(
            need(&from, "scope")?,
            run["source_user_message_id"].as_str(),
            run["id"].as_str(),
            need(&from, "id")?,
            need(&from, "task_id")?,
            sid,
            need(&to, "id")?,
            need(&to, "task_id")?,
            target,
            sid,
            need(p, "turn_id")?,
            need(p, "tool_call_id")?,
            mode,
            a.get("in_reply_to")
                .map(|_| need(a, "in_reply_to"))
                .transpose()?,
            need(a, "text")?,
        )?;
        Ok(())
    }

    fn known_target(&self, sid: &str, target: &str) -> Result<(), String> {
        let worker = self.db().get_worker_session_by_host_session(target)?;
        if worker["host_id"] == self.host_id
            && worker["lifecycle"] == "ready"
            && self.workers.contains(need(&worker, "worker_profile")?)
        {
            return Ok(());
        }
        let helper = self.db().find_helper_run_by_session(target)?;
        if helper["host_id"] == self.host_id
            && helper["host_incarnation"] == self.host_incarnation
            && helper["router_session_id"] == sid
            && self.helper.as_deref() == Some(need(&helper, "target_agent_id")?)
        {
            return Ok(());
        }
        Err("registered Worker or Helper host_session_id required".into())
    }

    fn gate_router_agent(&self, p: &Value, sid: &str) -> Result<(), String> {
        let a = &p["arguments"];
        let action = need(a, "action")?;
        let (target, alias, agent) = match action {
            "inspect" => {
                fields(a, &["target", "limit", "cursor"])?;
                if a.get("target").is_none() || a["target"] == "overview" || a["target"] == "self" {
                    return Ok(());
                }
                return self.known_target(sid, need(a, "target")?);
            }
            "wait" => {
                fields(a, &["targets", "timeout_ms"])?;
                if let Some(targets) = a.get("targets") {
                    for target in targets
                        .as_array()
                        .filter(|t| !t.is_empty())
                        .ok_or("nonempty targets required")?
                    {
                        self.known_target(sid, target.as_str().ok_or("invalid wait target")?)?;
                    }
                }
                return Ok(());
            }
            "control" => {
                fields(a, &["command", "target", "task_message_id"])?;
                if a["command"] != "cancel" {
                    return Err("only cancellation of an active delegation is allowed".into());
                }
                let target = need(a, "target")?;
                self.known_target(sid, target)?;
                let run = self.db().get_run_by_task_message(
                    &self.host_id,
                    &self.host_incarnation,
                    need(a, "task_message_id")?,
                )?;
                if run["target_session_id"] != target
                    || run["router_session_id"] != sid
                    || !matches!(run["execution_status"].as_str(), Some("queued" | "running"))
                {
                    return Err(
                        "task_message_id must identify this Router's active delegation to target"
                            .into(),
                    );
                }
                return Ok(());
            }
            "create" => {
                fields(a, &["agent", "mode", "allow_delegation", "alias", "text"])?;
                let helper = self.helper.as_deref().ok_or("Helper not configured")?;
                if a["agent"] != helper || a["mode"] != "memory" || a["allow_delegation"] != false {
                    return Err("only a memory Helper with allow_delegation=false may be created; use superagent_assign for Workers".into());
                }
                (None, Some(need(a, "alias")?), Some(helper))
            }
            "delegate" => {
                fields(a, &["target", "alias", "text", "allow_delegation"])?;
                if a.get("allow_delegation").is_some_and(|v| v != false) {
                    return Err("delegation override not allowed".into());
                }
                let target = need(a, "target")?;
                self.known_target(sid, target)?;
                let alias = a.get("alias").map(|_| need(a, "alias")).transpose()?;
                (Some(target), alias, None)
            }
            _ => {
                return Err(
                    "Router must prepare and delegate work; direct send is not allowed".into(),
                );
            }
        };
        need(a, "text")?;
        self.db().bind_intent_in_gate(
            &self.host_id,
            &self.host_incarnation,
            sid,
            need(p, "turn_id")?,
            need(p, "tool_call_id")?,
            action,
            target,
            alias,
            agent,
        )?;
        Ok(())
    }
}

fn validate_args(schema: &Value, a: &Value) -> Result<(), String> {
    let args = a.as_object().ok_or("invalid arguments")?;
    if let Some(required) = schema["required"].as_array() {
        for key in required.iter().filter_map(Value::as_str) {
            if !args.contains_key(key) {
                return Err(format!("{key} required"));
            }
        }
    }
    for (key, v) in args {
        let spec = &schema["properties"][key];
        let kind = match v {
            Value::Null => "null",
            Value::String(_) => "string",
            Value::Bool(_) => "boolean",
            Value::Number(_) if v.is_i64() => "integer",
            Value::Array(items) if items.iter().all(Value::is_string) => "array",
            Value::Object(_) => "object",
            _ => return Err(format!("invalid argument: {key}")),
        };
        if (spec["type"] != kind && !includes(&spec["type"], kind))
            || spec["enum"]
                .as_array()
                .is_some_and(|values| !values.contains(v))
        {
            return Err(format!("unknown or invalid argument: {key}"));
        }
        if v.is_object() {
            validate_args(spec, v)?;
        }
    }
    Ok(())
}

fn limit(a: &Value, default: usize) -> Result<usize, String> {
    a.get("limit").map_or(Ok(default), |v| {
        v.as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| "invalid limit".into())
    })
}

fn date(value: &Value) -> Result<Option<i64>, String> {
    let Some(s) = value.as_str() else {
        return Ok(None);
    };
    let time = if s.len() == 10 {
        format!("{s}T00:00:00Z")
    } else {
        s.to_owned()
    };
    Ok(Some(
        time.parse::<jiff::Timestamp>()
            .map_err(|_| "invalid time filter")?
            .as_millisecond(),
    ))
}

fn preview(mut rows: Vec<Value>, fields: &str, clip: &[(&str, usize)]) -> Value {
    for row in &mut rows {
        if let Some(o) = row.as_object_mut() {
            o.retain(|k, _| fields.split_whitespace().any(|s| s == k));
        }
        for &(k, n) in clip {
            if let Some(s) = row[k].as_str() {
                let short: String = s.chars().take(n).collect();
                let truncated = s.len() > short.len();
                if k == "goal" {
                    row["goal_preview"] = short.into();
                    row.as_object_mut().unwrap().remove(k);
                } else if truncated {
                    row[k] = short.into();
                }
                if truncated || k == "goal" {
                    row[format!("{k}_truncated")] = truncated.into();
                }
            }
        }
    }
    Value::Array(rows)
}

impl App {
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
            || snap.get("host_id").is_some_and(|h| h != &self.host_id)
        {
            return Err("history target identity mismatch".into());
        }
        Ok(snap["data"].take())
    }

    // Only the native (non-chat) Router needs transcript evidence of an operator input.
    fn source(&self, ctx: &Value, a: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        let mut source = ctx.clone();
        if self.helper.is_some() {
            if a.get("source_position").is_some() {
                return Err("public chat requires source_message_id".into());
            }
            source["source_message_id"] = need(a, "source_message_id")?.into();
            return Ok(source);
        }
        let mut req = json!({"anchor_turn_id":ctx["turn_id"],"direction":"backward","limit":64});
        loop {
            let page = self.history_page(need(ctx, "session_id")?, &self.router, req, cancel)?;
            let items = page["items"].as_array().ok_or("invalid history items")?;
            for item in items.iter().rev() {
                if item["turn_id"] != ctx["turn_id"] || item["kind"] != "user" {
                    continue;
                }
                if item["source"]["kind"] != "user"
                    || !item["position"].is_i64()
                    || a.get("source_position")
                        .is_some_and(|v| *v != item["position"])
                    || a.get("source_message_id")
                        .is_some_and(|v| *v != item["message_id"])
                {
                    return Err(
                        "latest current-turn input is not the specified actual user request".into(),
                    );
                }
                source["source_position"] = item["position"].clone();
                source["recorded_at"] = item["recorded_at"].clone();
                source["message_id"] = need(item, "message_id")?.into();
                return Ok(source);
            }
            let Some(cursor) = page["next_cursor"].as_str().filter(|s| !s.is_empty()) else {
                break;
            };
            if items.first().is_none_or(|i| i["turn_id"] != ctx["turn_id"]) {
                break;
            }
            req = json!({"cursor":cursor,"direction":"backward","limit":64});
        }
        Err("no verifiable current user input".into())
    }

    pub(super) fn invoke(&self, p: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        check(cancel)?;
        let c = &p["context"];
        if c["host_id"] != self.host_id {
            return Err("Host identity mismatch".into());
        }
        let sid = need(c, "session_id")?;
        let agent = need(c, "agent_id")?;
        let tid = need(c, "turn_id")?;
        let name = need(p, "name")?;
        let a = &p["arguments"];
        let chat = self.helper.is_some();
        let ctx = json!({"host_id":self.host_id,"agent_id":agent,"session_id":sid,"turn_id":tid,
            "call_id":need(p,"call_id")?,"chat_source":chat,"task_message_id":c["task_message_id"]});
        if name == "superagent_message" && a["action"] == "send" {
            return Err("use native agent(action=\"send\", target=<host_session_id>, mode=\"steer\", text=...)".into());
        }
        let tool = decls()
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["name"] == name)
            .ok_or("unknown tool")?;
        validate_args(&tool["input_schema"], a)?;
        let action = a["action"].as_str().unwrap_or_default();
        let db = self.db();
        let mut scope = a["scope"].as_str();
        if self.workers.contains(agent) {
            if name == "superagent_report" {
                return self.report(&ctx, a, cancel);
            }
            let worker = self.active_worker(sid)?;
            if worker["worker_profile"] != agent {
                return Err("Worker profile mismatch".into());
            }
            if name == "superagent_message" {
                return db.list_project_peers(sid);
            }
            if name != "superagent_memory" || !matches!(action, "search" | "search_page" | "get") {
                return Err("only Router may use this action".into());
            }
            if scope != Some("global") && scope != Some(need(&worker, "scope")?) {
                return Err("Worker memory limited to global or task scope".into());
            }
        } else if !self.router_authorized(sid, agent, name, a) {
            return Err("only the bound Router or a configured Worker may call this tool".into());
        }
        if matches!(name, "superagent_task" | "superagent_assign") {
            scope = scope.map(project).transpose()?;
        }
        let query = a["query"].as_str();
        let status = a["status"].as_str();
        let task = || need(a, "task_id");
        let assignment = || need(a, "assignment_id");
        let source = || self.source(&ctx, a, cancel);
        match (name, action) {
            ("superagent_inbox" | "superagent_reply", _) if !chat => {
                Err("only bound public-chat Router may use this tool".into())
            }
            ("superagent_inbox", "claim") => {
                let n = limit(a, 8)?;
                self.sync_router_turn_results(sid, tid, cancel)?;
                check(cancel)?;
                let mut batch = db.claim_inbox(
                    &ctx,
                    &self.host_id,
                    &self.host_incarnation,
                    self.helper.as_deref(),
                    n,
                )?;
                batch["worker_agent_ids"] = json!(self.workers);
                batch["helper_agent_id"] = json!(self.helper);
                for item in batch["items"].as_array_mut().ok_or("invalid inbox batch")? {
                    if let Some(thread) = item["thread_id"].as_str() {
                        let request = need(item, "source_user_message_id")?;
                        match db.thread_context_brief(thread, Some(request)) {
                            Ok(Some(brief)) => item["thread_context"] = brief,
                            Ok(None) => (),
                            Err(e) => item["thread_context_error"] = e.into(),
                        }
                    }
                }
                Ok(batch)
            }
            ("superagent_inbox", "status") => db.inbox_status(&ctx),
            ("superagent_inbox", "finish") => db.finish_inbox(&ctx, need(a, "message_id")?),
            ("superagent_reply", _) => db.reply_chat(
                &ctx,
                need(a, "reply_to")?,
                need(a, "text")?,
                need(a, "kind")?,
                a["task_id"].as_str(),
                a["report_id"].as_str(),
                a["reply_id"].as_str(),
                a["finish"] == true,
            ),
            ("superagent_recall", "get" | "search" | "rebuild") => {
                let mut args = a.clone();
                if args["history_source"].is_null() {
                    args["history_source"] = if chat { "chat" } else { "host" }.into();
                }
                match args["history_source"].as_str() {
                    Some("chat") if chat && args["turn_id"].is_null() => (),
                    Some("host") if args["message_id"].is_null() => {
                        self.router_info(sid, cancel)?;
                    }
                    _ => return Err("invalid recall source or message/turn id".into()),
                }
                let mut context = ctx;
                context["host_incarnation"] = json!(self.host_incarnation);
                Recall::open(&self.path)?.run(db, &context, &args, |req| {
                    self.rpc
                        .call_cancellable("session.history.read", req.clone(), cancel)
                })
            }
            ("superagent_task", "bind") if !chat => {
                source()?;
                self.router_info(sid, cancel)?;
                check(cancel)?;
                let _guard = self.mutation.lock().unwrap();
                if db.set_setting_if_absent("router_session", sid)? != sid {
                    return Err("another Router session is already bound".into());
                }
                self.set_router_session(sid.to_owned());
                self.request_resync();
                Ok(json!({"router_session":sid}))
            }
            ("superagent_task", "search") => Ok(preview(
                db.search_tasks(query, scope, status, limit(a, 30)?)?,
                "id title scope status revision blocked_reason updated_at assignment_id assignment_status worker_session_id host_session_id role label last_report_kind waiting_for last_report_summary peer_msg_count",
                &[],
            )),
            ("superagent_task", "summary") => db.task_summary(scope),
            ("superagent_task", "get") => db.get_task(task()?),
            ("superagent_task", "reports") => Ok(preview(
                db.list_reports(task()?, limit(a, 20)?)?,
                "id kind assignment_id run_id task_revision current summary waiting_for reviewed_report_ids created_at",
                &[],
            )),
            ("superagent_task", "report") => db.get_report(need(a, "report_id")?),
            ("superagent_task", "search_page" | "reports_page")
            | ("superagent_memory", "search_page") => {
                let since = date(&a["since"])?;
                let until = date(&a["until"])?;
                let order = a["order"].as_str().unwrap_or("desc");
                let cursor = a["cursor"].as_str();
                let n = limit(a, 20)?;
                let mut page = if action == "reports_page" {
                    db.reports_page(
                        a["task_id"].as_str(),
                        scope,
                        a["report_kind"].as_str(),
                        a["current_only"] == true,
                        a["approvable_only"] == true,
                        since,
                        until,
                        order,
                        cursor,
                        n,
                    )?
                } else if name == "superagent_task" {
                    db.search_tasks_page(query, scope, status, since, until, order, cursor, n)?
                } else {
                    db.list_memory_page(query, scope, since, until, order, cursor, n)?
                };
                let Value::Array(rows) = page["items"].take() else {
                    return Err("missing items".into());
                };
                page["items"] = match (name, action) {
                    (_, "reports_page") => preview(
                        rows,
                        "id kind task_id task_title assignment_id assignment_status run_id current approvable task_status task_revision summary waiting_for reviewed_report_ids created_at",
                        &[("summary", 1024)],
                    ),
                    ("superagent_task", _) => preview(
                        rows,
                        "id title goal scope status revision blocked_reason assignment_id host_session_id created_at updated_at",
                        &[("goal", 512), ("blocked_reason", 512)],
                    ),
                    _ => preview(
                        rows,
                        "scope key value source active updated_at revision",
                        &[("value", 2048)],
                    ),
                };
                Ok(page)
            }
            ("superagent_task", "create") => db.create_task(
                need(a, "title")?,
                need(a, "goal")?,
                &a["acceptance"],
                scope.ok_or("named project scope required")?,
                status.unwrap_or("todo"),
                &source()?,
            ),
            ("superagent_task", "update") => {
                let reviewer = a["reviewer_report_id"].as_str();
                let src = if reviewer.is_some() {
                    if !chat
                        || a.get("source_message_id").is_some()
                        || a.get("source_position").is_some()
                        || a["changes"] != json!({"status":"done"})
                    {
                        return Err("review-grant approval requires only status=done and both report IDs, without a user source".into());
                    }
                    need(a, "report_id")?;
                    ctx.clone()
                } else {
                    source()?
                };
                let _guard = self.mutation.lock().unwrap();
                check(cancel)?;
                db.update_task(
                    task()?,
                    &a["changes"],
                    a["report_id"].as_str(),
                    reviewer,
                    &src,
                )
            }
            ("superagent_task", "authorize_review") if chat => {
                db.authorize_review(task()?, need(a, "reviewer_assignment_id")?, &source()?)
            }
            ("superagent_task", "revoke_review") if chat => db.revoke_review(task()?, &source()?),
            ("superagent_assign", "workers") => Ok(json!(db.list_worker_sessions(scope, false)?)),
            ("superagent_assign", "get") => db.get_assignment(assignment()?),
            ("superagent_assign", "status") if a.get("assignment_id").is_some() => Ok(json!({
                "assignment":db.get_assignment(assignment()?)?,"runs":db.list_runs_for_assignment(assignment()?)?
            })),
            ("superagent_assign", "status" | "list") if a.get("task_id").is_some() => {
                db.active_assignment_for_task(task()?)
            }
            ("superagent_assign", "status" | "list") => {
                Ok(json!(db.list_assignments(scope, status, limit(a, 20)?)?))
            }
            ("superagent_assign", "create") => self.assign_worker(&source()?, a, cancel),
            ("superagent_assign", "prepare" | "clarify") => {
                let (src, kind, report) = if action == "clarify" {
                    (ctx.clone(), "clarify", Some(need(a, "report_id")?))
                } else if a.get("report_id").is_some() {
                    if a.get("source_message_id").is_some() {
                        return Err(
                            "prepare accepts either source_message_id or report_id, not both"
                                .into(),
                        );
                    }
                    (ctx.clone(), "worker_delegate", Some(need(a, "report_id")?))
                } else {
                    (source()?, "worker_delegate", None)
                };
                self.prepare_existing(&src, assignment()?, kind, report, cancel)
            }
            ("superagent_assign", "retire") => {
                let src = source()?;
                let _guard = self.mutation.lock().unwrap();
                check(cancel)?;
                db.retire_assignment(assignment()?, &src)
            }
            ("superagent_memory", "get") => db.get_memory(need(a, "scope")?, need(a, "key")?),
            ("superagent_memory", "search") => {
                Ok(json!(db.list_memory(query, scope, limit(a, 20)?)?))
            }
            ("superagent_memory", "put" | "forget") => {
                let scope = need(a, "scope")?;
                let key = need(a, "key")?;
                let rev = Some(a["expected_revision"].as_i64().unwrap_or(0));
                if action == "put" {
                    db.set_memory(scope, key, need(a, "value")?, &source()?, rev, true)
                } else {
                    db.forget_memory(scope, key, rev, &source()?)
                }
            }
            _ => Err("unsupported tool action or caller role".into()),
        }
    }

    fn report(&self, ctx: &Value, a: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        let mid = ctx["task_message_id"].as_str().filter(|s| !s.trim().is_empty())
            .ok_or("formal superagent_report requires an active Host delegation turn (missing task_message_id); reply directly or ask Router for a formal delegate")?;
        let reviewed: Vec<String> = a["reviewed_report_ids"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        let add = || {
            self.db().add_report(
                ctx,
                &self.host_id,
                &self.host_incarnation,
                mid,
                need(a, "kind")?,
                need(a, "summary")?,
                &a["evidence"],
                a["next_step"].as_str(),
                a["waiting_for"].as_str(),
                &reviewed,
            )
        };
        let result = match add() {
            Err(e) if e.starts_with("DELEGATION_RUN_NOT_FOUND:") => {
                // Execution can overtake the observation stream. The targeted query persists the snapshot.
                let _ = self.query_session_delegation_by_task(mid, cancel)?;
                check(cancel)?;
                add()?
            }
            other => other?,
        };
        self.wake();
        Ok(result)
    }

    fn assign_worker(&self, src: &Value, a: &Value, cancel: &AtomicBool) -> Result<Value, String> {
        let defer = match a.get("defer_dispatch") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return Err("defer_dispatch must be boolean".into()),
        };
        let db = self.db();
        let task_id = need(a, "task_id")?;
        let task = db.get_task(task_id)?;
        let scope = project(need(&task, "scope")?)?;
        if a["scope"].as_str().is_some_and(|s| s.trim() != scope)
            || !store::dispatchable_status(need(&task, "status")?)
        {
            return Err("task is not dispatchable in this project".into());
        }
        let profile = need(a, "worker_profile")?;
        if !self.workers.contains(profile) {
            return Err("worker_profile not configured".into());
        }
        let prompt = a["prompt"].as_str().unwrap_or_default();
        if prompt.len() > 32768 {
            return Err("assignment prompt too long".into());
        }
        let role =
            store::normalize_identity_field(a["role"].as_str(), "role", 32).map_err(store::err)?;
        let label = store::normalize_identity_field(a["label"].as_str(), "label", 48)
            .map_err(store::err)?;
        let (role, label) = (role.as_deref(), label.as_deref());
        let key = store::normalize_worker_key(a["worker_key"].as_str(), role, label, profile)
            .map_err(store::err)?;
        let op = new_host_id()?;
        let reservation = {
            let _guard = self.mutation.lock().unwrap();
            check(cancel)?;
            if self.helper.is_some() {
                db.verify_claimed_user(src, need(src, "source_message_id")?, Some(scope))?;
            }
            let live = db.active_assignment_for_task(task_id)?;
            if !live.is_null() && (live["worker_key"] != key || live["source"] != *src) {
                return Err("task already has a live assignment; use prepare or retire".into());
            }
            db.find_or_reserve_worker_session(
                &self.host_id,
                scope,
                &key,
                profile,
                role,
                label,
                &op,
            )?
        };
        let worker = self.provision_worker(reservation, &op, cancel)?;
        let _guard = self.mutation.lock().unwrap();
        check(cancel)?;
        if db.get_task(task_id)?["revision"] != task["revision"] {
            return Err("task changed while verifying Worker; refresh before binding".into());
        }
        let assignment = db.bind_assignment(
            task_id,
            need(&worker, "id")?,
            prompt,
            role,
            label,
            defer,
            src,
        )?;
        if defer {
            return Ok(json!({"assignment":assignment,"worker_session":worker,"deferred":true}));
        }
        let mut result = self.prepare_dispatch(src, assignment, "worker_delegate", None)?;
        result["worker_session"] = worker;
        Ok(result)
    }

    fn worker_workspace(&self, profile: &str) -> Result<String, String> {
        let obs = self.observations.lock().unwrap();
        if obs["configured"].is_null() {
            return Err("Worker profiles still loading".into());
        }
        if let Some(error) = obs["agent_profile_errors"][profile].as_str() {
            return Err(format!("Worker profile unavailable: {error}"));
        }
        need(&obs["configured"][profile]["workspace"], "path")
            .map(str::to_owned)
            .map_err(|_| "Worker profile missing session_defaults.workspace.path".into())
    }

    fn verify_worker_session_live(
        &self,
        expected_agent: &str,
        expected_workspace: &str,
        host_session_id: &str,
        expected_binding_rev: Option<i64>,
        cancel: &AtomicBool,
    ) -> Result<i64, String> {
        let info = self.info(host_session_id, expected_agent, "persistent", cancel)?;
        let revision = info["binding_revision"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("invalid binding_revision")?;
        if info["origin"]["kind"] != "automation"
            || info["origin"]["automation_id"] != self.extension
        {
            return Err("Worker session was not created by this automation".into());
        }
        if info["config"]["workspace"]["path"] != expected_workspace
            || expected_binding_rev.is_some_and(|expected| revision != expected)
        {
            return Err("Worker workspace or binding changed".into());
        }
        // Host 0.28 exposes lifecycle on session.state, not session.get.
        let state =
            self.snapshot_cancellable("session.state", host_session_id, expected_agent, cancel)?;
        if state["lifecycle"] != "open" || state["binding_revision"] != revision {
            return Err("Worker session closed or rebound".into());
        }
        Ok(revision)
    }

    fn verify_existing_worker(&self, worker: &Value, cancel: &AtomicBool) -> Result<(), String> {
        let profile = need(worker, "worker_profile")?;
        if worker["host_id"] != self.host_id
            || worker["lifecycle"] != "ready"
            || !self.workers.contains(profile)
        {
            return Err("Worker is not ready on this Host".into());
        }
        let workspace = self.worker_workspace(profile)?;
        if worker["workspace"] != workspace {
            return Err("Worker profile workspace changed".into());
        }
        let revision = worker["binding_revision"]
            .as_i64()
            .ok_or("invalid binding_revision")?;
        self.verify_worker_session_live(
            profile,
            &workspace,
            need(worker, "session_id")?,
            Some(revision),
            cancel,
        )?;
        Ok(())
    }

    fn provision_worker(
        &self,
        mut reservation: Value,
        op: &str,
        cancel: &AtomicBool,
    ) -> Result<Value, String> {
        let db = self.db();
        let worker = reservation["worker_session"].take();
        let id = need(&worker, "id")?;
        let profile = need(&worker, "worker_profile")?;
        match need(&reservation, "action")? {
            "reused" => {
                self.verify_existing_worker(&worker, cancel)?;
                Ok(worker)
            }
            "reserved" => {
                let workspace = match self.worker_workspace(profile) {
                    Ok(path) => path,
                    Err(e) => {
                        db.retire_worker_session(id, None)?;
                        return Err(e);
                    }
                };
                // Once submitted, finish recording the outcome even if the tool is cancelled.
                // create_session sends just operation_id, target and mode (profile defaults).
                let sid = match self.create_session(profile, "persistent", op) {
                    Ok(sid) => sid,
                    Err(e) if scheduler::uncertain(&e) => {
                        db.mark_worker_session_unknown(id, op)?;
                        return Err(format!(
                            "Worker creation outcome unknown (operation_id={op}); reconcile before retrying: {e}"
                        ));
                    }
                    Err(e) => {
                        db.retire_worker_session(id, None)?;
                        return Err(e);
                    }
                };
                let confirmed = self
                    .verify_worker_session_live(profile, &workspace, &sid, None, &BACKGROUND)
                    .and_then(|revision| {
                        db.confirm_worker_session(id, op, &sid, Some(&workspace), revision)
                    });
                confirmed.or_else(|e| {
                    db.mark_worker_session_unknown(id, op)?;
                    Err(format!("Worker {sid} created but binding unconfirmed (operation_id={op}); reconcile before retrying: {e}"))
                })
            }
            _ => Err("invalid Worker reservation".into()),
        }
    }

    fn prepare_existing(
        &self,
        src: &Value,
        aid: &str,
        kind: &str,
        report: Option<&str>,
        cancel: &AtomicBool,
    ) -> Result<Value, String> {
        let db = self.db();
        let assignment = db.get_assignment(aid)?;
        let wid = need(&assignment, "worker_session_id")?;
        let worker = db.get_worker_session(wid)?;
        if assignment["status"] != "active"
            || assignment["host_session_id"] != worker["session_id"]
            || assignment["worker_profile"] != worker["worker_profile"]
        {
            return Err("Worker assignment unavailable for delegation".into());
        }
        self.verify_existing_worker(&worker, cancel)?;

        // Serialize the recheck and intent transaction with task edits and rotation.
        let _guard = self.mutation.lock().unwrap();
        check(cancel)?;
        let current = db.get_assignment(aid)?;
        if current["status"] != "active"
            || current["task_revision"] != assignment["task_revision"]
            || current["worker_session_id"] != wid
            || current["host_session_id"] != worker["session_id"]
            || current["worker_profile"] != worker["worker_profile"]
            || db.get_worker_session(wid)? != worker
        {
            return Err("assignment changed while verifying Worker".into());
        }
        self.prepare_dispatch(src, current, kind, report)
    }

    fn prepare_dispatch(
        &self,
        src: &Value,
        assignment: Value,
        kind: &str,
        report: Option<&str>,
    ) -> Result<Value, String> {
        let aid = need(&assignment, "id")?;
        if !self.workers.contains(need(&assignment, "worker_profile")?) {
            return Err("assignment Worker profile no longer configured".into());
        }
        let intent = self
            .db()
            .prepare_worker_intent(
                &self.host_id,
                &self.host_incarnation,
                src,
                kind,
                aid,
                src["source_message_id"].as_str(),
                report,
            )
            .map_err(|e| format!("assignment_id={aid}; intent preparation failed: {e}"))?;
        let target = need(&intent, "host_session_id")?;
        Ok(json!({
            "assignment":assignment,"assignment_id":aid,"worker_session_id":intent["worker_session_id"],
            "host_session_id":target,"task_revision":intent["task_revision"],"intent":intent,
            "next_action":format!("call agent(action='delegate', target='{target}', text=...)")
        }))
    }
}
