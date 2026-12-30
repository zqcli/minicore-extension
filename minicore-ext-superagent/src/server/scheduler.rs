//! The reader merges Host facts synchronously. Only dispatcher/tool threads call the Host.
use super::*;
pub(super) use crate::store::now;
use crate::{ipc::ChatIpcServer, store::s};
use std::time::Instant;

pub(super) fn phase_label(phase: &str) -> Option<&str> {
    Some(match phase.trim() {
        "" => return None,
        "model" => "Model request",
        "tools" => "Running tools",
        "waiting_for_input" => "Waiting for input",
        "finalizing" => "Finalizing",
        other => other,
    })
}

pub(super) fn uncertain(e: &str) -> bool {
    let lower = e.to_ascii_lowercase();
    [
        "receipt",
        "not confirmed",
        "connection closing",
        "broken pipe",
        "cancel",
        "timeout",
        "timed out",
    ]
    .into_iter()
    .any(|p| lower.contains(p))
}

fn outcome(result: &Value) -> &'static str {
    match s(result, "outcome") {
        "denied" => "rejected",
        "failed" if !uncertain(s(&result["output"], "content")) => "rejected",
        _ => "unknown",
    }
}

fn items(v: &Value) -> &[Value] {
    v.as_array().map_or(&[], Vec::as_slice)
}

fn millis(v: &Value) -> Result<i64, String> {
    let ts: jiff::Timestamp = v
        .as_str()
        .ok_or("missing Host timestamp")?
        .parse()
        .map_err(crate::store::err)?;
    Ok(ts.as_millisecond())
}

fn child_result(source: &Value) -> bool {
    source["kind"] == "agent" && source["message_kind"] == "result" && source["relation"] == "child"
}

fn queued(data: &Value) -> usize {
    [
        "next_step",
        "next_turn",
        "agent_next_step",
        "agent_next_turn",
        "pending_interactions",
    ]
    .iter()
    .map(|k| items(&data[*k]).len())
    .sum()
}

fn set_turn(row: &mut Value, turn: &Value) {
    if row["active_turn_id"] != *turn || turn.is_null() {
        row["active_turn_id"] = turn.clone();
        for key in [
            "turn_started_at",
            "turn_phase",
            "live_activity",
            "active_call",
        ] {
            row[key] = Value::Null;
        }
    }
}

impl App {
    pub(super) fn info(
        &self,
        sid: &str,
        agent: &str,
        mode: &str,
        cancel: &AtomicBool,
    ) -> Result<Value, String> {
        let i = self.rpc.call_cancellable(
            "session.get",
            json!({"target":{"session_id":sid}}),
            cancel,
        )?;
        if i["id"] != sid
            || i["mode"] != mode
            || i["agent_id"] != agent
            || i.get("host_id").is_some_and(|h| h != &self.host_id)
        {
            return Err("Session binding changed; refusing send".into());
        }
        let cfg = &i["config"];
        self.observations.lock().unwrap()["sessions"][sid]["session_config"] =
            json!({"model":cfg["model"], "reasoning":cfg["reasoning"], "tools":cfg["tools"]});
        Ok(i)
    }

    pub(super) fn router_info(&self, sid: &str, cancel: &AtomicBool) -> Result<Value, String> {
        let i = self.info(sid, &self.router, "persistent", cancel)?;
        let origin = &i["origin"];
        if origin["kind"] != "user"
            && !(origin["kind"] == "automation" && origin["automation_id"] == self.extension)
        {
            return Err("Router must be a user or Superagent-created root Session".into());
        }
        if self.helper.is_some()
            && (i["config"].get("source").is_some_and(|v| v != "native")
                || i["config"]["web_search"] != "off")
        {
            return Err("public chat Router must be native with explicit web_search='off'".into());
        }
        Ok(i)
    }

    pub(super) fn bind_router(&self) -> Result<String, String> {
        let sid = match self
            .db()
            .setting("router_session")?
            .or_else(|| self.router_session())
        {
            Some(sid) => sid,
            None => {
                let page = self.rpc.call(
                    "session.list",
                    json!({
                        "target":{"host_id":self.host_id,"agent_id":self.router},
                        "mode":"persistent", "lifecycle":"open", "limit":2
                    }),
                )?;
                let [only] = items(&page["items"]) else {
                    return Err(
                        "configure router_session: expected exactly one open Router Session".into(),
                    );
                };
                if !page["next_cursor"].is_null() || only["agent_id"] != self.router {
                    return Err("ambiguous Router Session".into());
                }
                need(only, "id")?.to_owned()
            }
        };
        self.router_info(&sid, &BACKGROUND)?;
        let _guard = self.mutation.lock().unwrap();
        if self.db().set_setting_if_absent("router_session", &sid)? != sid {
            return Err("Router binding changed during discovery".into());
        }
        self.set_router_session(sid.clone());
        Ok(sid)
    }

    pub(super) fn create_session(
        &self,
        agent: &str,
        mode: &str,
        op: &str,
    ) -> Result<String, String> {
        let r = self.rpc.call("session.create", json!({"target":{"host_id":self.host_id,"agent_id":agent},"operation_id":op,"mode":mode}))?;
        if r["host_id"] != self.host_id || r["agent_id"] != agent || r["operation_id"] != op {
            return Err("invalid create receipt".into());
        }
        match r["result"]["steps"]["session"]["status"].as_str() {
            Some("failed") => Err("session.create rejected".into()),
            Some("succeeded") => need(&r, "session_id")
                .map(str::to_owned)
                .map_err(|_| "session creation not confirmed".into()),
            _ => Err("session creation not confirmed".into()),
        }
    }

    pub(super) fn send(
        &self,
        info: &Value,
        mid: &str,
        text: &str,
        source: &Value,
    ) -> Result<Value, String> {
        if info["binding_revision"].is_null() {
            return Err("missing session binding_revision".into());
        }
        let p = json!({"target":{"session_id":info["id"]},"binding":{"mode":"revision","binding_revision":info["binding_revision"]},
            "message_id":mid,"mode":source["mode"].as_str().unwrap_or("follow_up"),"text":text});
        let r = self.rpc.call("message.send", p)?;
        if r["host_id"] != self.host_id
            || r["session_id"] != info["id"]
            || r["agent_id"] != info["agent_id"]
            || r["message_id"] != mid
            || r["result"]["delivery"] != "accepted"
        {
            return Err("invalid message acceptance receipt".into());
        }
        Ok(json!({"message_id":mid,"queue":r["result"]["queue"]}))
    }

    fn merge_snapshot(&self, ev: &Value) -> Result<Option<Value>, String> {
        if ev["host_id"] != self.host_id || ev["host_incarnation"] != self.host_incarnation {
            return Err("delegation Host identity mismatch".into());
        }
        let changed = self.db().upsert_delegation_snapshot(ev)?;
        if let Some(run) = &changed {
            // The Store commits the failed delivery and its wake event together.
            if run["delivery_status"] == "failed" {
                self.request_wake_check();
            }
            if crate::store::is_run_execution_terminal(s(run, "execution_status")) {
                self.observations.lock().unwrap()["last_settled"] = json!({
                    "run_id":run["id"],"delivery":run["delivery_status"],"execution":run["execution_status"]
                });
            }
        }
        Ok(changed)
    }

    pub(super) fn query_session_delegation_by_task(
        &self,
        task_message_id: &str,
        cancel: &AtomicBool,
    ) -> Result<Option<Value>, String> {
        let reply = self.rpc.call_cancellable(
            "session.delegations",
            json!({"task_message_id":task_message_id}),
            cancel,
        )?;
        let lookup = &reply["lookup"];
        match s(lookup, "status") {
            "not_retained" => Ok(None),
            "found" => {
                let snap = &lookup["delegation"];
                if snap["task_message_id"] != task_message_id {
                    return Err("delegation lookup identity mismatch".into());
                }
                if let Some(run) = self.merge_snapshot(snap)? {
                    return Ok(Some(run));
                }
                // Duplicate revision: the authoritative row can already be newer than this receipt.
                let run = self.db().get_run_by_task_message(
                    &self.host_id,
                    &self.host_incarnation,
                    task_message_id,
                )?;
                if run.is_null() {
                    return Err("delegation has no matching Superagent intent".into());
                }
                Ok(Some(run))
            }
            _ => Err("invalid session.delegations lookup".into()),
        }
    }

    fn project_result(&self, sid: &str, input: &Value) -> Result<(), String> {
        let mid = need(input, "message_id")?;
        for a in items(&input["delegations"]) {
            let task = need(a, "task_message_id")?;
            if a["parent"]["session_id"] != sid
                || a["parent"]["agent_id"] != self.router
                || input["in_reply_to"].as_str().is_some_and(|id| id != task)
            {
                continue;
            }
            let db = self.db();
            let run = match db.recover_delegation_from_association(
                &self.host_id,
                &self.host_incarnation,
                a,
                "router_input",
                Some(mid),
            )? {
                Some(run) => run,
                None => db.get_run_by_task_message(&self.host_id, &self.host_incarnation, task)?,
            };
            if let Some(id) = run["id"].as_str() {
                db.project_native_result_event(
                    id,
                    Some(mid),
                    input["text"].as_str(),
                    input["turn_id"].as_str(),
                    false,
                )?;
            }
        }
        Ok(())
    }

    // A cursor freezes the window; page length is not an end marker (Host byte budget).
    fn visit_turn(
        &self,
        sid: &str,
        tid: &str,
        cancel: &AtomicBool,
        mut visit: impl FnMut(&Value) -> Result<bool, String>,
    ) -> Result<(), String> {
        let mut request = json!({"anchor_turn_id":tid,"limit":50,"direction":"forward"});
        let mut seen = BTreeSet::new();
        loop {
            let page = self.history_page(sid, &self.router, request, cancel)?;
            for item in page["items"].as_array().ok_or("invalid history page")? {
                if item["turn_id"].as_str().is_some_and(|id| id != tid) {
                    return Ok(());
                }
                if item["turn_id"] == tid && (visit(item)? || item["kind"] == "turn_finished") {
                    return Ok(());
                }
            }
            if page["next_cursor"].is_null() {
                return Ok(());
            }
            let cursor = need(&page, "next_cursor")?;
            if !seen.insert(cursor.to_owned()) {
                return Err("repeated history cursor".into());
            }
            request = json!({"cursor":cursor,"limit":50,"direction":"forward"});
        }
    }

    pub(super) fn sync_router_turn_results(
        &self,
        router_session_id: &str,
        router_turn_id: &str,
        cancel: &AtomicBool,
    ) -> Result<(), String> {
        if self.router_session().as_deref() != Some(router_session_id) {
            return Err("Router Session changed".into());
        }
        let cached = self.observations.lock().unwrap()["turn_results"]
            .as_object_mut()
            .and_then(|m| m.remove(router_turn_id));
        if let Some(cached) = cached {
            for input in items(&cached) {
                self.project_result(router_session_id, input)?;
            }
        }
        // A push only proves its own binding. Other inputs in this Turn may
        // already be in Host history while their events are still in flight.
        self.visit_turn(router_session_id, router_turn_id, cancel, |item| {
            if item["kind"] == "user" && child_result(&item["source"]) {
                self.project_result(router_session_id, item)?;
            }
            Ok(false)
        })
    }

    fn recover_origin(&self, row: &Value) -> Result<(), String> {
        let sid = need(row, "router_session_id")?;
        let tid = need(row, "router_turn_id")?;
        let cid = need(row, "tool_call_id")?;
        let inc = need(row, "host_incarnation")?;
        let db = self.db();
        let mut state = "unknown";
        let read = self.visit_turn(sid, tid, &BACKGROUND, |item| {
            if item["kind"] != "tool_result"
                || item["name"] != "agent"
                || item["tool_call_id"] != cid
            {
                return Ok(false);
            }
            for a in items(&item["delegations"]) {
                if a["origin"]["turn_id"] == tid
                    && a["origin"]["tool_call_id"] == cid
                    && a["parent"]["session_id"] == sid
                    && a["parent"]["agent_id"] == self.router
                    && row["task_message_id"]
                        .as_str()
                        .is_none_or(|mid| a["task_message_id"] == mid)
                {
                    db.recover_delegation_from_association(
                        &self.host_id,
                        inc,
                        a,
                        "router_origin",
                        None,
                    )?;
                    return Ok(true);
                }
            }
            if items(&item["delegations"]).is_empty() {
                state = outcome(&item["result"]);
            }
            Ok(true)
        });
        if let Err(e) = read
            && !e.contains("(3201)")
            && !e.contains("(2202)")
        {
            return Err(e);
        }
        if row["task_message_id"].is_string() {
            // Store only changes queued/running execution and pending delivery, preserving recovered terminals.
            db.mark_run_unknown(
                need(row, "id")?,
                "Host did not retain delegation settlement",
            )?;
        } else {
            db.resolve_intent_outcome(
                &self.host_id,
                inc,
                sid,
                tid,
                cid,
                state,
                Some("Router origin history"),
            )?;
        }
        Ok(())
    }

    fn reconcile_host_state(&self, sid: &str) -> Result<(), String> {
        let db = self.db();
        let reply = self
            .rpc
            .call("session.delegations", json!({"target":{"session_id":sid}}))?;
        for snap in items(&reply["outgoing"]) {
            self.merge_snapshot(snap)?;
        }
        for run in db.list_unsettled_runs(&self.host_id, None)? {
            if run["host_incarnation"] != self.host_incarnation
                || self
                    .query_session_delegation_by_task(need(&run, "task_message_id")?, &BACKGROUND)?
                    .is_none()
            {
                self.recover_origin(&run)?;
            }
        }
        for intent in db.list_unresolved_intents(&self.host_id, None)? {
            if intent["state"] != "prepared" {
                self.recover_origin(&intent)?;
            }
        }
        let state = self.snapshot("session.state", sid, &self.router)?;
        if !state["status"].is_string() || self.router_session().as_deref() != Some(sid) {
            return Err("Router state unavailable or binding changed".into());
        }
        let o = self.observations.lock().unwrap();
        let observed = &o["sessions"][sid];
        let latest =
            if observed["controller_revision"].as_u64() > state["controller_revision"].as_u64() {
                observed
            } else {
                &state
            };
        db.release_abandoned_claims(sid, latest["active_turn_id"].as_str())?;
        drop(o);
        // Settled runs can be absent from the new baseline. Recheck the durable inbox;
        // wake_router verifies that the Router is still idle before sending.
        self.request_wake_check();
        Ok(())
    }

    fn observe_tool(&self, event: &Value, sid: &str, agent: &str) -> Result<(), String> {
        let d = &event["data"];
        let tid = need(event, "turn_id")?;
        let cid = need(event, "tool_call_id")?;
        let finished = event["kind"] == "toolcall.finished";
        let done = finished || d["state"] == "finished";
        {
            let mut o = self.observations.lock().unwrap();
            let row = &mut o["sessions"][sid];
            if !done {
                set_turn(row, &event["turn_id"]);
                row["active_call"] = cid.into();
                row["live_activity"] = format!("running {}", s(d, "name")).into();
            } else if row["active_call"] == cid {
                row["active_call"] = Value::Null;
                row["live_activity"] = json!(phase_label(s(row, "turn_phase")));
            }
        }
        if !done || d.get("name").is_some_and(|name| name != "agent") {
            return Ok(());
        }
        let db = self.db();
        // toolcall.state carries associations, while toolcall.finished carries output but no name.
        // The persisted gate key, never a parsed tool name/text, authorizes the update.
        if agent == self.router && !items(&d["delegations"]).is_empty() {
            // Record acceptance before a subsequent cancellation receipt can reject the gate.
            for a in items(&d["delegations"]) {
                if a["parent"]["session_id"] == sid
                    && a["origin"]["turn_id"] == tid
                    && a["origin"]["tool_call_id"] == cid
                {
                    db.recover_delegation_from_association(
                        &self.host_id,
                        &self.host_incarnation,
                        a,
                        "toolcall_state",
                        None,
                    )?;
                }
            }
            return Ok(());
        }
        let result = if finished { &d["result"] } else { d };
        if result["outcome"] == "success" {
            if finished
                && self.workers.contains(agent)
                && let Ok(output) = serde_json::from_str::<Value>(s(&result["output"], "content"))
                && let Some(mid) = output["message_id"].as_str()
                && db.confirm_peer_tool_result(sid, tid, cid, Some(mid), true)?
            {
                let cached = self.observations.lock().unwrap()["peer_events"]
                    .as_object_mut()
                    .and_then(|m| m.remove(mid));
                if let Some(facts) = cached
                    && facts["from"] == sid
                {
                    self.confirm_peer(mid, &facts)?;
                }
            }
            return Ok(());
        }
        let state = if !finished && result["outcome"] == "failed" {
            "unknown"
        } else {
            outcome(result)
        };
        if agent == self.router {
            if db.resolve_intent_outcome(
                &self.host_id,
                &self.host_incarnation,
                sid,
                tid,
                cid,
                state,
                result["outcome"].as_str(),
            )? && state == "unknown"
                && finished
            {
                self.request_resync();
            }
        } else if self.workers.contains(agent) {
            db.mark_peer_state(sid, tid, cid, state)?;
        }
        Ok(())
    }

    fn confirm_peer(&self, mid: &str, facts: &Value) -> Result<bool, String> {
        let to = need(facts, "to")?;
        let accepted = self.db().confirm_peer_message_accepted(
            to,
            need(facts, "from")?,
            mid,
            millis(&facts["received_at"])?,
        )?;
        if let Some(tid) = facts["turn_id"].as_str() {
            return self.db().confirm_peer_message_bound(
                to,
                mid,
                tid,
                facts["position"].as_i64(),
                millis(&facts["recorded_at"])?,
            );
        }
        Ok(accepted)
    }

    fn observe_message(&self, ev: &Value, sid: &str) -> Result<(), String> {
        let data = &ev["data"];
        let source = &data["source"];
        let mid = need(ev, "message_id")?;
        if source["kind"] == "agent" && source["message_kind"] == "message" {
            let facts = json!({"to":sid,"from":source["source"]["session_id"],"turn_id":ev["turn_id"],
                "received_at":data["received_at"],"recorded_at":data["recorded_at"],"position":data["history_position"]});
            if !self.confirm_peer(mid, &facts)? {
                // Acceptance/binding may precede the caller's receipt with its generated MessageId.
                let mut o = self.observations.lock().unwrap();
                let cache = &mut o["peer_events"];
                if cache.as_object().is_some_and(|m| m.len() >= 128) {
                    *cache = json!({});
                }
                cache[mid] = facts;
            }
        } else if ev["kind"] == "message.bound" {
            let tid = need(ev, "turn_id")?;
            if source["kind"] == "automation"
                && source["automation_id"] == self.extension
                && ev["agent_id"] != self.router
            {
                if self.db().mark_direct_bound(sid, mid, tid)? {
                    self.observations.lock().unwrap()["direct_turns"][tid] =
                        json!({"session_id":sid});
                }
            } else if child_result(source)
                && self.router_session().as_deref() == Some(sid)
                && ev["agent_id"] == self.router
            {
                let input = json!({"message_id":mid,"turn_id":tid,"text":data["text"],"in_reply_to":data["in_reply_to"],"delegations":data["delegations"]});
                self.project_result(sid, &input)?;
                let mut o = self.observations.lock().unwrap();
                if o["sessions"][sid]["last_finished_turn_id"] == tid {
                    // A late binding missed the release pass. Reconcile against
                    // live state before touching a newer Turn's claims.
                    drop(o);
                    self.request_resync();
                    return Ok(());
                }
                let cache = &mut o["turn_results"];
                if cache
                    .as_object()
                    .is_some_and(|m| m.len() >= 16 && !m.contains_key(tid))
                {
                    *cache = json!({});
                }
                if cache.get(tid).is_none() {
                    cache[tid] = json!([]);
                }
                if let Some(batch) = cache[tid].as_array_mut()
                    && batch.len() < 32
                {
                    batch.push(input);
                }
            }
        }
        Ok(())
    }

    fn observe_turn(&self, ev: &Value, sid: &str) -> Result<(), String> {
        let tid = need(ev, "turn_id")?;
        let d = &ev["data"];
        let mut o = self.observations.lock().unwrap();
        if ev["kind"] == "model.response.finished" {
            if o["direct_turns"][tid]["session_id"] == sid {
                let text: String = items(&d["result"]["content"])
                    .iter()
                    .filter(|p| p["type"] == "text")
                    .filter_map(|p| p["data"].as_str())
                    .collect();
                o["direct_turns"][tid]["text"] = text.into();
            }
            return Ok(());
        }
        let row = &mut o["sessions"][sid];
        if ev["kind"] == "turn.state" && d["state"] != "finished" {
            set_turn(row, &ev["turn_id"]);
            row["turn_phase"] = d["phase"].clone();
            if d["state"] == "starting" && row["turn_started_at"].is_null() {
                row["turn_started_at"] = now().into();
            }
            if row["active_call"].is_null() {
                row["live_activity"] = json!(phase_label(s(d, "phase")));
            }
            return Ok(());
        }
        if row["active_turn_id"] == tid {
            set_turn(row, &Value::Null);
        }
        if ev["kind"] != "turn.finished" {
            return Ok(());
        }
        row["last_finished_turn_id"] = tid.into();
        let active = row["active_turn_id"].clone();
        if let Some(cache) = o["turn_results"].as_object_mut() {
            cache.remove(tid);
        }
        if let Some(direct) = o["direct_turns"]
            .as_object_mut()
            .and_then(|m| m.remove(tid))
            && direct["session_id"] == sid
            && let Some(text) = direct["text"].as_str().filter(|s| !s.trim().is_empty())
        {
            self.db().record_direct_reply(sid, tid, text)?;
        }
        drop(o);
        if ev["agent_id"] == self.router && self.router_session().as_deref() == Some(sid) {
            self.db().expire_prepared_intents_for_turn(sid, tid)?;
            self.db().release_abandoned_claims(sid, active.as_str())?;
            self.request_wake_check();
        }
        Ok(())
    }

    fn apply_event(&self, ev: &Value) -> Result<(), String> {
        if ev.get("host_id").is_some_and(|h| h != &self.host_id)
            || ev
                .get("host_incarnation")
                .is_some_and(|i| i != &self.host_incarnation)
        {
            return Ok(());
        }
        match s(ev, "kind") {
            "delegation.state" => {
                self.merge_snapshot(ev)?;
            }
            "session.state" | "session.closed" => {
                let sid = need(ev, "session_id")?;
                let d = &ev["data"];
                let mut o = self.observations.lock().unwrap();
                let row = &mut o["sessions"][sid];
                row["agent_id"] = ev["agent_id"].clone();
                for k in [
                    "lifecycle",
                    "binding_revision",
                    "controller_revision",
                    "pending_interactions",
                    "last_outcome",
                ] {
                    row[k] = d[k].clone();
                }
                row["host_status"] = d["status"].clone();
                row["queued"] = queued(d).into();
                row["observed_at"] = now().into();
                set_turn(row, &d["active_turn_id"]);
                if ev["agent_id"] == self.router && d["status"] == "idle" {
                    self.wake();
                }
            }
            "turn.state" | "turn.finished" | "model.response.finished" => {
                self.observe_turn(ev, need(ev, "session_id")?)?
            }
            "toolcall.state" | "toolcall.finished" => {
                self.observe_tool(ev, need(ev, "session_id")?, need(ev, "agent_id")?)?
            }
            "message.accepted" | "message.bound" => {
                self.observe_message(ev, need(ev, "session_id")?)?
            }
            _ => {}
        }
        Ok(())
    }

    fn apply_push(&self, p: &Value) -> Result<(), String> {
        if let Some(events) = p["events"].as_array() {
            for ev in events {
                self.apply_event(ev)?;
            }
            Ok(())
        } else {
            self.apply_event(&p["event"])
        }
    }

    pub(super) fn request_resync(&self) {
        self.observations.lock().unwrap()["resync_needed"] = true.into();
        self.wake();
    }

    // Only the dispatcher can issue wake RPCs; the stdio reader must remain
    // available to resolve them. Recheck even if the pending head is unchanged.
    fn request_wake_check(&self) {
        self.observations.lock().unwrap()["wake_check"] = true.into();
        self.wake();
    }

    pub(super) fn observe(&self, method: &str, p: &Value) -> Result<(), String> {
        let mut o = self.observations.lock().unwrap();
        if o["subscription"].is_string() && o["subscription"] != p["subscription_id"] {
            return Ok(());
        }
        if method == "events.resync_required" {
            o["subscription"] = Value::Null;
            o["subscription_error"] = "Host requested resynchronization".into();
            o["resync_needed"] = true.into();
            self.wake();
        } else if let Some(buffer) = o["early_pushes"].as_array_mut() {
            if buffer.len() < 128 {
                buffer.push(p.clone());
            } else {
                o["resync_needed"] = true.into();
                self.wake();
            }
        } else if o["subscription"].is_string() {
            drop(o);
            if let Err(e) = self.apply_push(p) {
                self.observations.lock().unwrap()["subscription_error"] = e.into();
                self.request_resync();
            }
        }
        Ok(())
    }

    fn subscribe(&self) -> Result<(), String> {
        let old = self.observations.lock().unwrap()["subscription"].clone();
        if old.is_string() {
            self.rpc
                .call("events.unsubscribe", json!({"subscription_id":old}))?;
        }
        {
            let mut o = self.observations.lock().unwrap();
            o["subscription"] = Value::Null;
            o["early_pushes"] = json!([]);
            o["turn_results"] = json!({});
            // Session state belongs to the old subscription. Keep independently queried configuration.
            for row in o["sessions"]
                .as_object_mut()
                .into_iter()
                .flat_map(|m| m.values_mut())
            {
                *row = json!({"session_config":row["session_config"].take()});
            }
        }
        let mut categories = vec!["state", "completion"];
        if self.message_events_granted {
            categories.push("message");
        }
        let reply = self.rpc.call(
            "events.subscribe",
            json!({"scope":{"kind":"host","host_id":self.host_id},"categories":categories}),
        )?;
        let id = need(&reply, "subscription_id")?;
        self.observations.lock().unwrap()["subscription"] = id.into();
        for ev in reply["initial_states"]
            .as_array()
            .ok_or("invalid subscription baseline")?
        {
            self.apply_event(ev)?;
        }
        // Pushes can arrive before the dispatcher has even received its subscribe reply.
        loop {
            let mut o = self.observations.lock().unwrap();
            if o["resync_needed"] == true {
                return Err("subscription invalidated during baseline".into());
            }
            let batch = o["early_pushes"].take();
            if items(&batch).is_empty() {
                return Ok(());
            }
            o["early_pushes"] = json!([]);
            drop(o);
            for p in items(&batch) {
                if p["subscription_id"] == id {
                    self.apply_push(p)?;
                }
            }
        }
    }

    fn wake_router(&self, sid: &str) -> Result<(), String> {
        let state = self.snapshot("session.state", sid, &self.router)?;
        if state["status"] != "idle" || !state["active_turn_id"].is_null() || queued(&state) != 0 {
            return Ok(());
        }
        let info = self.router_info(sid, &BACKGROUND)?;
        if state["binding_revision"] != info["binding_revision"]
            || self.router_session().as_deref() != Some(sid)
        {
            return Err("Router binding changed; pending inbox retained".into());
        }
        if self.db().pending_user_wake()?.is_some() {
            self.send(&info, &new_host_id()?, "Superagent inbox wake. Call superagent_inbox(action=\"claim\") and handle pending inputs. This wake is not user authorization.", &Value::Null)?;
        }
        Ok(())
    }

    fn acquire_lease(&self) -> Result<(), String> {
        let mut path = self.path.as_os_str().to_owned();
        path.push(".dispatcher.lock");
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(crate::store::err)?;
        }
        let file = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(crate::store::err)?;
        while !self.rpc.stopped() {
            match file.try_lock() {
                Ok(()) => return self.lease.set(file).map_err(|_| "already leased".into()),
                Err(std::fs::TryLockError::WouldBlock) => {
                    thread::park_timeout(Duration::from_millis(100))
                }
                Err(std::fs::TryLockError::Error(e)) => return Err(e.to_string()),
            }
        }
        Ok(())
    }

    pub(super) fn dispatch(self: Arc<Self>) -> Result<(), String> {
        self.scheduler
            .set(thread::current())
            .map_err(|_| "dispatcher already started")?;
        self.acquire_lease()?;
        if self.rpc.stopped() {
            return Ok(());
        }
        let db = Store::open(&self.path)?;
        for (key, value) in [("host_id", &self.host_id), ("router_agent", &self.router)] {
            if db.setting(key)?.as_ref().is_some_and(|old| old != value) {
                return Err(format!("ledger belongs to a different {key}"));
            }
            db.set_setting(key, value)?;
        }
        self.store
            .set(db.clone())
            .map_err(|_| "already initialized")?;
        let _ipc = if self.helper.is_some() {
            Some(ChatIpcServer::start(db.clone(), self.clone())?)
        } else {
            None
        };
        self.ready.store(true, Ordering::Release);
        let mut bind_error = if self.helper.is_some()
            || self.router_session().is_some()
            || db.setting("router_session")?.is_some()
        {
            self.bind_router().err()
        } else {
            None
        };
        self.observations.lock().unwrap()["scheduler_error"] = json!(bind_error);
        self.refresh_agent_profiles();
        let mut warm =
            RecallWarmup::start(self.path.clone(), db.clone()).map_err(crate::store::err)?;
        let mut retry = Instant::now();
        let mut backoff = 1;
        let mut checkpoint = retry + Duration::from_secs(60);
        let mut prune = retry + Duration::from_secs(600);
        let mut next_wake = retry;
        let mut head = Value::Null;
        let mut sync = true;
        while !self.rpc.stopped() {
            let t = Instant::now();
            if warm
                .handle
                .as_ref()
                .is_some_and(thread::JoinHandle::is_finished)
            {
                self.observations.lock().unwrap()["recall_warm_error"] = json!(warm.join().err());
            }
            if t >= retry && (sync || self.observations.lock().unwrap()["resync_needed"] == true) {
                let rebuild = {
                    let mut o = self.observations.lock().unwrap();
                    let rebuild = o["resync_needed"] == true || o["subscription"].is_null();
                    o["resync_needed"] = false.into();
                    rebuild
                };
                let result = (|| {
                    if rebuild {
                        self.subscribe()?;
                    }
                    if bind_error.is_some() {
                        bind_error = self.bind_router().err();
                        self.observations.lock().unwrap()["scheduler_error"] = json!(bind_error);
                        if let Some(e) = &bind_error {
                            return Err(e.clone());
                        }
                    }
                    self.router_session()
                        .map_or(Ok(()), |sid| self.reconcile_host_state(&sid))
                })();
                sync = result.is_err();
                let mut o = self.observations.lock().unwrap();
                if let Err(e) = result {
                    if o["early_pushes"].take().is_array() {
                        o["resync_needed"] = true.into();
                    }
                    o["subscription_error"] = e.into();
                    retry = Instant::now() + Duration::from_secs(backoff);
                    backoff = (backoff * 2).min(60);
                } else {
                    o["subscription_error"] = Value::Null;
                    backoff = 1;
                }
            }
            if self.helper.is_some()
                && bind_error.is_none()
                && let Some(sid) = self.router_session()
            {
                let pending = db
                    .pending_user_wake()?
                    .map_or(Value::Null, |v| v["id"].clone());
                let check = self.observations.lock().unwrap()["wake_check"].take() == true;
                if pending != head || check {
                    head = pending;
                    next_wake = t;
                }
                if !head.is_null() && t >= next_wake {
                    let result = self.wake_router(&sid);
                    next_wake = Instant::now() + Duration::from_secs(5);
                    self.observations.lock().unwrap()["wake_error"] = json!(result.err());
                }
            }
            if t >= prune {
                prune = t + Duration::from_secs(600);
                let error = db
                    .prune_expired_adhoc(now(), crate::store::adhoc_retention_ttl_ms())
                    .err();
                self.observations.lock().unwrap()["prune_error"] = json!(error);
            }
            if t >= checkpoint {
                checkpoint = t + Duration::from_secs(60);
                let error = db.wal_checkpoint_passive().err();
                self.observations.lock().unwrap()["checkpoint_error"] = json!(error);
            }
            thread::park_timeout(Duration::from_secs(1));
        }
        Ok(())
    }
}

struct RecallWarmup {
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<Result<(), String>>>,
}
impl RecallWarmup {
    fn start(path: PathBuf, store: Store) -> io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let cancelled = stop.clone();
        let handle = thread::Builder::new()
            .name("recall-warm".into())
            .spawn(move || {
                crate::recall::Recall::open(path)?.warm_public_until(&store, &cancelled)
            })?;
        Ok(Self {
            stop,
            handle: Some(handle),
        })
    }
    fn join(&mut self) -> Result<(), String> {
        if let Some(h) = self.handle.take() {
            return h.join().map_err(|_| "recall warmup panicked".to_string())?;
        }
        Ok(())
    }
}
impl Drop for RecallWarmup {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = self.join();
    }
}
