use super::tools::project;
use super::*;
use crate::ipc::ChatIpcServer;
use std::{collections::VecDeque, time::Instant};

pub(super) fn now() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}
pub(super) const ACTIVE: &[&str] = &[
    "bound",
    "waiting",
    "send_rejected",
    "pending",
    "dispatched",
    "unknown",
];
pub(super) fn phase_label(phase: &str) -> Option<&str> {
    let trimmed = phase.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(match trimmed {
        "model" => "Model request",
        "tools" => "Running tools",
        "waiting_for_input" => "Waiting for input",
        "finalizing" => "Finalizing",
        other => other,
    })
}
fn clear_turn_state(row: &mut Value) {
    row["live_activity"] = Value::Null;
    row["active_call"] = Value::Null;
    row["turn_phase"] = Value::Null;
    row["turn_started_at"] = Value::Null;
    row["turn_tool_count"] = Value::Null;
    row["counted_calls"] = Value::Null;
}
fn start_turn(row: &mut Value, turn_id: &str) {
    clear_turn_state(row);
    row["active_turn_id"] = turn_id.into();
    row["turn_started_at"] = now().into();
    row["turn_tool_count"] = 0.into();
    row["counted_calls"] = json!([]);
}
fn busy(v: &Value) -> bool {
    match v {
        Value::Null | Value::Bool(false) => false,
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
        Value::Number(n) => n.as_u64() != Some(0),
        _ => true,
    }
}
fn has_queued_input(d: &Value) -> bool {
    [
        "active_turn_id",
        "next_step",
        "next_turn",
        "agent_next_step",
        "agent_next_turn",
        "pending_interactions",
        "queued_inputs",
    ]
    .iter()
    .any(|&k| busy(&d[k]))
}
fn request_scan(o: &mut Value, force: bool) {
    let next = o["scan_epoch"].as_u64().unwrap_or(0).saturating_add(1);
    o["scan_epoch"] = next.into();
    if force {
        let next_force = o["force_scan_epoch"]
            .as_u64()
            .unwrap_or(0)
            .saturating_add(1);
        o["force_scan_epoch"] = next_force.into();
    }
}
// Never copy free-form provider diagnostics, request bodies or headers into chat.
fn worker_fault_reason(fault: &Value) -> Option<String> {
    match &fault["code"] {
        Value::Number(n) if n.as_u64().is_some_and(|v| v <= u16::MAX as u64) => Some(n.to_string()),
        Value::String(code)
            if !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)) =>
        {
            Some(code.clone())
        }
        _ => None,
    }
}
fn worker_completion(sid: &str, agent: &str, turn: &str, data: &Value) -> Option<Value> {
    let outcome = data["outcome"].as_str()?;
    if turn.trim().is_empty() || !matches!(outcome, "failed" | "cancelled" | "completed") {
        return None;
    }
    let mut event = json!({"session_id":sid,"agent_id":agent,"turn_id":turn,"outcome":outcome});
    // History only has a free-form `reason`; only live faults have a safe code.
    if let Some(reason) = worker_fault_reason(&data["fault"]) {
        event["reason"] = reason.into();
    }
    if let Some(ts) = data["finished_at"].as_i64().filter(|&v| v > 0) {
        event["finished_at"] = ts.into();
    }
    Some(event)
}
fn push_bounded(queue: &mut Value, event: Value, limit: usize) -> bool {
    if !queue.is_array() {
        *queue = json!([]);
    }
    let list = queue.as_array_mut().unwrap();
    list.push(event);
    if list.len() > limit {
        list.remove(0);
        return true;
    }
    false
}
fn reconcile_needed(o: &mut Value, error: Option<&str>) {
    o["worker_alert_reconcile"] = true.into();
    o["worker_alert_epoch"] = o["worker_alert_epoch"]
        .as_u64()
        .unwrap_or(0)
        .saturating_add(1)
        .into();
    if let Some(error) = error {
        o["worker_alert_error"] = error.into();
    }
}
#[derive(Default)]
struct WorkerHistory {
    sid: String,
    agent: String,
    cursor: Option<String>,
    pending: BTreeSet<String>,
    live: Option<Value>,
    messages: HashMap<String, Vec<String>>,
    finished: Vec<Value>,
    complete: bool,
    retry_at: Option<Instant>,
}
impl WorkerHistory {
    fn retry(&mut self, error: &str) {
        self.retry_at = Some(Instant::now() + Duration::from_secs(2));
        let message = error.to_ascii_lowercase();
        if self.cursor.is_some()
            && (message.contains("3503")
                || message.contains("cursor")
                || message.contains("generation"))
        {
            // A cursor is scoped to one Host history generation. Restore every
            // request consumed so far, and discard all evidence from that branch.
            if self.live.is_none() {
                self.pending
                    .extend(self.messages.values().flatten().cloned());
            }
            self.messages.clear();
            self.finished.clear();
            self.cursor = None;
            self.complete = false;
        }
    }
}
struct Poll {
    head: Option<i64>,
    attempts: u32,
    next: Instant,
    scan: Instant,
    context: Instant,
    retry: HashMap<String, Instant>,
    subscription_errors: std::collections::BTreeMap<String, String>,
    direct: Instant,
    last_helper: String,
    direct_worker: Instant,
    last_worker: String,
    refresh_candidates_at: Instant,
    worker_scans: VecDeque<WorkerHistory>,
    started_reconcile_epoch: u64,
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
            || (mode == "persistent" && !i["delegated_by"].is_null())
            || i.get("host_id").is_some_and(|h| h != &self.host["host_id"])
        {
            return Err("Session binding changed; refusing send".into());
        }
        if self.workers.contains(agent) {
            let cfg = &i["config"];
            let mut o = self.observations.lock().unwrap();
            let session = &mut o["sessions"][sid];
            session["session_config"] =
                json!({"model":cfg["model"],"reasoning":cfg["reasoning"],"tools":cfg["tools"]});
            session["config_polled"] = now().into();
            session["config_error"] = Value::Null;
        }
        Ok(i)
    }
    pub(super) fn check_idle(&self, sid: &str, agent: &str) -> Result<(), String> {
        let info = self.info(sid, agent, "persistent", &BACKGROUND)?;
        let state = self.snapshot("session.state", sid, agent)?;
        let owned = &state["owned_work"];
        if state["status"] != "idle"
            || !state["active_turn_id"].is_null()
            || !state["pending_reconcile_operation_id"].is_null()
            || !owned["compaction"].is_null()
            || [
                "model",
                "tools",
                "preparing",
                "tool_cleanup",
                "scope_cleanup",
                "result_handoff",
            ]
            .iter()
            .any(|&key| busy(&owned[key]))
            || has_queued_input(&state)
            || info["binding_revision"].is_null()
            || state["binding_revision"] != info["binding_revision"]
        {
            return Err(
                "session busy, queued input or binding changed; wait for idle before rotation"
                    .into(),
            );
        }
        Ok(())
    }
    pub(super) fn discover_router(&self, exclude: Option<&str>) -> Result<String, String> {
        let mut request = json!({"target":{"host_id":self.host["host_id"],"agent_id":self.router},"mode":"persistent","lifecycle":"active","limit":64});
        let mut candidates = Vec::new();
        let mut cursors = BTreeSet::new();
        loop {
            let page = self.rpc.call("session.list", request.clone())?;
            let items = page["items"]
                .as_array()
                .or_else(|| page["sessions"].as_array())
                .ok_or("invalid session.list response")?;
            for item in items {
                let Some(sid) = item["id"].as_str() else {
                    continue;
                };
                if Some(sid) == exclude
                    || item.get("agent_id").is_some_and(|a| a != &self.router)
                    || item.get("origin").is_some_and(|v| v["kind"] != "user")
                    || item.get("mode").is_some_and(|v| v != "persistent")
                {
                    continue;
                }
                let stamp = |key: &str| item[key].as_str()?.parse::<jiff::Timestamp>().ok();
                candidates.push((
                    stamp("created_at"),
                    stamp("last_activity_at"),
                    sid.to_owned(),
                ));
            }
            if page["next_cursor"].is_null() {
                break;
            }
            let cursor = need(&page, "next_cursor")?;
            if cursors.len() >= 7 || !cursors.insert(cursor.to_owned()) {
                return Err("session.list pagination incomplete".into());
            }
            request["cursor"] = cursor.into();
        }
        candidates.sort_unstable();
        let mut last_error = None;
        for (_, _, sid) in candidates.into_iter().rev() {
            match self.router_info(&sid, &BACKGROUND) {
                Ok(_) => return Ok(sid),
                Err(e) => last_error = Some(e),
            }
        }
        Err(format!(
            "Create an active user-owned persistent root Session for router_agent {} with native web_search='off', set router_session and restart. {}",
            self.router,
            last_error.unwrap_or_default()
        ))
    }
    fn auto_bind_router(&self, db: &Store) -> Result<(), String> {
        let saved = db.get_router()?;
        let sid = if let Some(old) = saved.as_deref() {
            match self.router_info(old, &BACKGROUND) {
                Ok(_) => old.to_owned(),
                Err(e) if super::backend::session_missing_error(&e) => {
                    let replacement = self.discover_router(Some(old))?;
                    db.bind_discovered_router(&replacement, Some(old))?
                }
                Err(e) => return Err(format!("saved Router {old} validation failed: {e}")),
            }
        } else {
            db.bind_router(&self.discover_router(None)?)?
        };
        self.router_session
            .set(sid)
            .map_err(|_| "Router already configured".into())
    }
    pub(super) fn router_info(&self, sid: &str, cancel: &AtomicBool) -> Result<Value, String> {
        let i = self.info(sid, &self.router, "persistent", cancel)?;
        if i["origin"]["kind"] != "user" {
            return Err("Router must be a user-created persistent root Session".into());
        }
        if self.helper.is_some()
            && (i["config"].get("source").is_some_and(|v| v != "native")
                || i["config"]["web_search"] != "off")
        {
            return Err("public chat Router must be native with explicit web_search='off'".into());
        }
        if i["config"].is_object() {
            let mut o = self.observations.lock().unwrap();
            o["sessions"][sid]["session_config"] = json!({
                "model": i["config"]["model"],
                "reasoning": i["config"]["reasoning"],
            });
        }
        Ok(i)
    }
    pub(super) fn create_session(
        &self,
        agent: &str,
        mode: &str,
        op: &str,
    ) -> Result<String, String> {
        let r=self.rpc.call("session.create",json!({"target":{"host_id":self.host["host_id"],"agent_id":agent},"operation_id":op,"mode":mode}))?;
        if r["host_id"] != self.host["host_id"] || r["agent_id"] != agent || r["operation_id"] != op
        {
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
        let mut p = json!({"target":{"session_id":info["id"]},"binding":{"mode":"revision","binding_revision":info["binding_revision"]},"message_id":mid,"mode":source["mode"].as_str().unwrap_or("follow_up"),"text":text});
        if source["session_id"] == info["id"] && source["message_id"].is_string() {
            p["in_reply_to"] = source["message_id"].clone()
        }
        let r = self.rpc.call("message.send", p)?;
        if r["host_id"] != self.host["host_id"]
            || r["session_id"] != info["id"]
            || r["agent_id"] != info["agent_id"]
            || r["message_id"] != mid
            || r["result"]["delivery"] != "accepted"
        {
            return Err("invalid message acceptance receipt".into());
        }
        Ok(json!({"message_id":mid,"queue":r["result"]["queue"]}))
    }
    fn effect(&self, e: &Value) -> Result<(), String> {
        let db = self.db();
        let aid = need(e, "assignment_id")?;
        let id = need(e, "id")?;
        let a = db.get_assignment(aid)?;
        let tid = need(&a, "task_id")?;
        let t = db.get_task(tid)?;
        let scope = need(&t, "scope")?;
        let profile = need(&a, "worker_profile")?;
        let kind = need(e, "kind")?;
        let p = &e["payload"];
        let op = need(p, "host_request_id")?;
        let chat = self.helper.is_some();
        let peer_mid = (kind == "send")
            .then(|| {
                p["peer_message_id"]
                    .as_str()
                    .or_else(|| p["source"]["peer_message_id"].as_str())
                    .filter(|s| !s.is_empty())
            })
            .flatten();
        let finish = |state: &str, result: Value| -> Result<(), String> {
            db.finish_effect(id, &self.owner, state, &result)?;
            Ok(())
        };
        if matches!(kind, "create" | "send") {
            if let Some(pm_id) = peer_mid
                && let Err(reason) = db.validate_peer_delivery(pm_id)
            {
                return finish("done", json!({"skipped": true, "reason": reason}));
            }
            if !ACTIVE.contains(&need(&a, "status")?)
                || matches!(t["status"].as_str(), Some("done" | "cancelled" | "backlog"))
            {
                return finish("done", json!({"skipped":"inactive"}));
            }
            if !self.workers.contains(profile) {
                return Err("worker profile no longer configured".into());
            }
            if peer_mid.is_none() && chat && project(scope).is_err() {
                finish("done", json!({"skipped":"named project scope required"}))?;
                db.transition_assignment(
                    aid,
                    if kind == "create" {
                        "failed"
                    } else {
                        "send_rejected"
                    },
                    &Value::Null,
                )?;
                return Ok(());
            }
        }
        match kind {
            "create" => {
                let sid = self.create_session(profile, "persistent", op)?;
                db.bind_assignment(aid, &sid, Some(id), Some(&self.owner))?;
                Ok(())
            }
            "send" => {
                if p["broadcast"] == true && t["status"] == "review" {
                    return finish("done", json!({"skipped":"review"}));
                }
                if p["session_id"] != a["session_id"] {
                    return finish("done", json!({"skipped":"inactive"}));
                }
                if peer_mid.is_none() && chat && p["revision"] != t["revision"] {
                    return finish("done", json!({"skipped":"superseded task revision"}));
                }
                let is_direct = p["direct_message_id"].as_str().is_some()
                    || p["source"]["direct_message_id"].as_str().is_some();
                let text = if let Some(pm_id) = peer_mid {
                    let from_aid = p["from_assignment_id"].as_str().unwrap_or_default();
                    let from_short: String = from_aid.chars().take(6).collect();
                    let from_title = p["from_task_title"].as_str().unwrap_or("peer");
                    let peer_kind = p["peer_kind"].as_str().unwrap_or("question");
                    let reply_hint = p["in_reply_to"]
                        .as_str()
                        .map(|r| format!(" (in_reply_to={r})"))
                        .unwrap_or_default();
                    format!(
                        "[Project Peer Message · id={pm_id} · kind={peer_kind}{reply_hint}]\nFrom: assignment #{from_short} ({from_title})\nTo reply, call superagent_message(action=\"send\", to=\"{from_aid}\", kind=\"reply\", in_reply_to=\"{pm_id}\", text=...). This is peer technical coordination, not new user authorization.\n\n{}",
                        need(p, "prompt")?
                    )
                } else {
                    let mut rules = vec![];
                    let mut truncated = vec![];
                    for s in std::iter::once("global").chain((scope != "global").then_some(scope)) {
                        let notes = db.search_memory(None, Some(s), 9)?;
                        if notes.len() > 8 {
                            truncated.push(s)
                        }
                        for n in notes.into_iter().take(8) {
                            rules.push(json!({"scope":s,"key":n["key"],"value":n["value"],"revision":n["revision"]}))
                        }
                    }
                    let snapshot = json!({"task_id":tid,"assignment_id":aid,"goal":t["goal"],"scope":scope,"acceptance":t["acceptance"],"revision":t["revision"],"rules":rules,"rules_truncated":truncated});
                    let peers_block = if !is_direct {
                        match db.list_project_peers(aid) {
                            Ok(peers) if !peers.is_empty() => {
                                let lines: Vec<String> = peers
                                    .iter()
                                    .map(|peer| {
                                        let mut meta = vec![
                                            format!(
                                                "task_id={}",
                                                peer["task_id"].as_str().unwrap_or("")
                                            ),
                                            format!(
                                                "status={}",
                                                peer["status"].as_str().unwrap_or("")
                                            ),
                                        ];
                                        if let Some(role) =
                                            peer["role"].as_str().filter(|s| !s.trim().is_empty())
                                        {
                                            meta.push(format!("role={role}"));
                                        }
                                        if let Some(label) =
                                            peer["label"].as_str().filter(|s| !s.trim().is_empty())
                                        {
                                            meta.push(format!("label={label}"));
                                        }
                                        format!(
                                            "- assignment #{} · {} ({})",
                                            peer["short_id"].as_str().unwrap_or(""),
                                            peer["task_title"].as_str().unwrap_or(""),
                                            meta.join(", ")
                                        )
                                    })
                                    .collect();
                                format!(
                                    "\n[Project Peers]\n{}\nFor technical coordination with these peers, use superagent_message(action=\"send\"|\"list\"). Never poll temporary files (.ready/.result) or sleep waiting for peers.",
                                    lines.join("\n")
                                )
                            }
                            _ => String::new(),
                        }
                    } else {
                        String::new()
                    };
                    format!(
                        "Superagent assignment. Use superagent_report for progress and evidence. The rules snapshot is bounded, not exhaustive: use superagent_memory search/get with global or task scope for current applicable rules, especially if rules_truncated lists that scope.\n{snapshot}\nRequest:\n{}{peers_block}",
                        need(p, "prompt")?
                    )
                };
                if text.len() > 256 * 1024 {
                    return Err("assignment context too large; shorten notes/request".into());
                }
                let info =
                    self.info(need(&a, "session_id")?, profile, "persistent", &BACKGROUND)?;
                if let Some(pm_id) = peer_mid {
                    if let Err(reason) = db.validate_peer_delivery(pm_id) {
                        return finish("done", json!({"skipped": true, "reason": reason}));
                    }
                } else {
                    let latest = db.get_task(tid)?;
                    let current = db.get_assignment(aid)?;
                    if current["session_id"] != p["session_id"]
                        || !ACTIVE.contains(&need(&current, "status")?)
                        || (p["broadcast"] == true
                            && (latest["status"] == "review" || latest["scope"] != p["scope"]))
                        || matches!(
                            latest["status"].as_str(),
                            Some("done" | "cancelled" | "backlog")
                        )
                        || (chat && p["revision"] != latest["revision"])
                    {
                        return finish("done", json!({"skipped":"assignment changed"}));
                    }
                }
                finish("sent", self.send(&info, op, &text, p)?)
            }
            "notify" => {
                let rid = need(p, "report_id")?;
                let r = db.get_report(rid)?;
                let ids = format!(
                    "task_id={tid} assignment_id={aid} report_id={rid} kind={}",
                    need(&r, "kind")?
                );
                if chat {
                    let provenance = db.report_provenance(rid)?;
                    let src_mid = provenance["source_message_id"].as_str();
                    let is_direct_src = src_mid.is_some_and(|s| s.starts_with("direct:"));
                    let explicitly_unverified = !provenance.is_null()
                        && provenance["revision"].is_null()
                        && provenance["source_message_id"].is_null();
                    let parent = if is_direct_src || explicitly_unverified {
                        None
                    } else {
                        src_mid.or(t["source"]["chat_message_id"].as_str())
                    };
                    let source_note = if let Some(s) = src_mid.filter(|s| s.starts_with("direct:"))
                    {
                        format!(" source={s}")
                    } else {
                        String::new()
                    };
                    let text = format!(
                        "Worker report available: {ids} revision={}{source_note}. Read the report and current task. Old/unverified revisions are evidence only; not user authority.",
                        provenance["revision"]
                            .as_i64()
                            .map_or_else(|| "None".to_owned(), |x| x.to_string())
                    );
                    db.enqueue_report(rid, &text, parent, Some(tid))?;
                    self.wake();
                    finish("done", json!({"chat_event":format!("report-{rid}")}))
                } else {
                    let info = self.router_info(
                        &db.get_router()?.ok_or("Router is not bound")?,
                        &BACKGROUND,
                    )?;
                    let text = format!(
                        "Superagent Worker report available (automation notice, not user authorization). {ids}. Read superagent_task action=report with report_id. Check current Task before acting; inform user as useful."
                    );
                    finish("sent", self.send(&info, op, &text, &t["source"])?)
                }
            }
            _ => Err("invalid effect kind".into()),
        }
    }
    pub(super) fn observe(&self, method: &str, p: &Value) -> Result<(), String> {
        self.observe_event(method, p, false)
    }
    fn observe_event(&self, method: &str, p: &Value, replay: bool) -> Result<(), String> {
        let Some(sub) = p["subscription_id"].as_str() else {
            return Ok(());
        };
        let mut o = self.observations.lock().unwrap();
        if method == "events.resync_required" {
            o["subscriptions"]
                .as_object_mut()
                .unwrap()
                .retain(|_, v| v.as_str() != Some(sub));
            o["sessions"] = json!({});
            o["worker_bound_messages"] = json!({});
            if let Some(pending) = o["pending_sub_events"].as_object_mut() {
                pending.remove(sub);
            }
            reconcile_needed(&mut o, None);
            request_scan(&mut o, true);
            o["resync"][sub] = true.into();
            self.wake();
            return Ok(());
        }
        let e = &p["event"];
        let (Some(agent), Some(sid)) = (e["agent_id"].as_str(), e["session_id"].as_str()) else {
            return Ok(());
        };
        if e["host_id"] != self.host["host_id"] || o["resync"][sub] == true {
            return Ok(());
        }
        if o["subscriptions"][agent] != sub || (!replay && o["replaying"] == sub) {
            // A push can race the subscribe receipt. Never replay a subscription
            // registered to a different Agent, or one invalidated by resync.
            if replay
                || (o["replaying"] != sub
                    && o["subscriptions"]
                        .as_object()
                        .unwrap()
                        .values()
                        .any(|v| v == sub))
            {
                return Ok(());
            }
            let pending = &mut o["pending_sub_events"];
            if (pending.get(sub).is_none() && pending.as_object().is_some_and(|m| m.len() >= 16))
                || push_bounded(&mut pending[sub], p.clone(), 256)
            {
                if let Some(map) = pending.as_object_mut() {
                    map.remove(sub);
                }
                o["resync"][sub] = true.into();
                o["worker_bound_messages"] = json!({});
                o["sessions"] = json!({});
                o["subscriptions"]
                    .as_object_mut()
                    .unwrap()
                    .retain(|_, v| v.as_str() != Some(sub));
                reconcile_needed(&mut o, Some("Subscription event buffer overflow"));
                self.wake();
            }
            return Ok(());
        }
        if o["sessions"].as_object().unwrap().len() >= 128 && o["sessions"].get(sid).is_none() {
            o["sessions"] = json!({})
        }
        if self.workers.contains(agent) && e["kind"] == "message.bound" {
            if self.own_automation(&e["data"]["source"])
                && let (Ok(turn), Ok(mid)) = (need(e, "turn_id"), need(e, "message_id"))
            {
                // During startup/replay the first visible binding can be a steer
                // on an already-running Turn, even if a snapshot reported idle.
                if !replay && o["sessions"][sid]["worker_idle"] == true {
                    o["sessions"][sid]["worker_bound_complete"] = turn.into();
                }
                o["sessions"][sid]["worker_idle"] = false.into();
                let cache = &mut o["worker_bound_messages"];
                if cache.get(sid).is_none() && cache.as_object().is_some_and(|m| m.len() >= 128) {
                    *cache = json!({});
                    for row in o["sessions"].as_object_mut().unwrap().values_mut() {
                        row["worker_bound_complete"] = Value::Null;
                    }
                }
                let turns = &mut o["worker_bound_messages"][sid];
                if turns.get(turn).is_none() && turns.as_object().is_some_and(|m| m.len() >= 32) {
                    *turns = json!({});
                    o["sessions"][sid]["worker_bound_complete"] = Value::Null;
                }
                let messages = &mut o["worker_bound_messages"][sid][turn];
                if !messages
                    .as_array()
                    .is_some_and(|ids| ids.iter().any(|id| id == mid))
                    && push_bounded(messages, mid.into(), 64)
                {
                    o["sessions"][sid]["worker_bound_complete"] = Value::Null;
                    reconcile_needed(&mut o, Some("Worker binding buffer overflow"));
                }
                let binding =
                    json!({"session_id":sid,"agent_id":agent,"message_id":mid,"turn_id":turn});
                if push_bounded(&mut o["worker_bindings"], binding, 256) {
                    // Direct history polling is the fallback for missed bindings.
                    o["direct_worker_scan"] = sid.into();
                    o["direct_worker_error"] = "Worker binding queue overflow".into();
                }
                self.wake();
            }
            return Ok(());
        }
        if self.helper.as_deref() == Some(agent)
            && (e["kind"] == "turn.finished"
                || (e["kind"] == "session.state" && e["data"]["status"] == "idle"))
        {
            o["direct_scan"] = sid.into();
        }
        if self.workers.contains(agent)
            && (e["kind"] == "turn.finished"
                || (e["kind"] == "session.state" && e["data"]["status"] == "idle"))
        {
            o["direct_worker_scan"] = sid.into();
        }
        let row = &mut o["sessions"][sid];
        let d = &e["data"];
        if self.workers.contains(agent) {
            if e["kind"] == "session.state" {
                row["worker_idle"] = (d["status"] == "idle").into();
            } else if e["kind"] == "turn.state" && d["state"] != "finished" {
                if !replay && (d["state"] == "started" || row["worker_idle"] == true) {
                    row["worker_bound_complete"] = e["turn_id"].clone();
                }
                row["worker_idle"] = false.into();
            }
        }
        if e["kind"] == "session.state" && !d["status"].is_null() {
            row["host_status"] = d["status"].clone();
            row["last_outcome"] = d["last_outcome"].clone();
            row["observed_at"] = now().into();
            let incoming_turn = d["active_turn_id"].as_str().filter(|s| !s.is_empty());
            if d["status"] == "idle" || incoming_turn.is_none() {
                clear_turn_state(row);
                row["active_turn_id"] = Value::Null;
            } else if let Some(tid) = incoming_turn
                && row["active_turn_id"].as_str() != Some(tid)
            {
                start_turn(row, tid);
            }
            row["polled"] = 0.into();
        } else if e["kind"] == "turn.state" && d["phase"].is_string() {
            if d["state"] != "finished" {
                if let Some(tid) = e["turn_id"].as_str().filter(|s| !s.is_empty())
                    && row["active_turn_id"].as_str() != Some(tid)
                {
                    start_turn(row, tid);
                }
                if let Some(phase) = d["phase"].as_str().and_then(phase_label) {
                    row["turn_phase"] = phase.into();
                    if row["active_call"].is_null() {
                        row["live_activity"] = phase.into();
                    }
                }
                row["observed_at"] = now().into();
            }
        } else if e["kind"] == "toolcall.state" && d["name"].is_string() {
            if d["state"] == "finished" {
                if !row["active_call"].is_null() && row["active_call"] == e["tool_call_id"] {
                    row["active_call"] = Value::Null;
                    let fallback = if row["turn_phase"].is_string() {
                        row["turn_phase"].clone()
                    } else {
                        Value::Null
                    };
                    row["live_activity"] = fallback;
                }
            } else {
                if let Some(tid) = e["turn_id"].as_str().filter(|s| !s.is_empty())
                    && row["active_turn_id"].as_str() != Some(tid)
                {
                    start_turn(row, tid);
                }
                let name = d["name"].as_str().unwrap_or_default();
                row["active_call"] = e["tool_call_id"].clone();
                row["live_activity"] = format!("running {name}").into();
                if let Some(call_id) = e["tool_call_id"].as_str().filter(|s| !s.is_empty()) {
                    if !row["counted_calls"].is_array() {
                        row["counted_calls"] = json!([]);
                    }
                    let already = row["counted_calls"]
                        .as_array()
                        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(call_id)));
                    if !already {
                        if let Some(arr) = row["counted_calls"].as_array_mut() {
                            arr.push(call_id.into());
                        }
                        let count = row["turn_tool_count"].as_u64().unwrap_or(0) + 1;
                        row["turn_tool_count"] = count.into();
                    }
                }
            }
            row["observed_at"] = now().into();
        } else if e["kind"] == "turn.finished" {
            if row["active_turn_id"].is_null()
                || e["turn_id"].is_null()
                || row["active_turn_id"] == e["turn_id"]
            {
                clear_turn_state(row);
                row["active_turn_id"] = Value::Null;
            }
            row["observed_at"] = now().into();
            row["polled"] = 0.into();
            if self.helper.is_some() && self.workers.contains(agent) && !sid.trim().is_empty() {
                if let Ok(turn) = need(e, "turn_id")
                    && let Some(mut event) = worker_completion(sid, agent, turn, d)
                {
                    event["bound_complete"] = (row["worker_bound_complete"] == turn).into();
                    event["bound_messages"] = o["worker_bound_messages"][sid][turn].clone();
                    if push_bounded(&mut o["worker_turn_finished"], event, 64) {
                        reconcile_needed(&mut o, Some("Worker completion queue overflow"));
                    }
                } else {
                    reconcile_needed(&mut o, None);
                }
            } else if agent == self.router
                && Some(sid) == self.router_session.get().map(String::as_str)
                && e["turn_id"].is_string()
            {
                request_scan(&mut o, true);
                drop(o);
                if let Some(db) = self.store.get() {
                    let _guard = self.mutation.lock().unwrap();
                    db.finish_turn(e)?;
                }
            }
        }
        self.wake();
        Ok(())
    }
    fn own_automation(&self, source: &Value) -> bool {
        source["kind"] == "automation" && source["automation_id"] == self.extension
    }
    fn live_worker_scan(&self, mut event: Value) -> WorkerHistory {
        let mut scan = WorkerHistory::default();
        let fields = event.as_object_mut().unwrap();
        let ids = fields.remove("bound_messages").unwrap_or_default();
        let complete = fields.remove("bound_complete") == Some(Value::Bool(true));
        scan.sid = event["session_id"].as_str().unwrap().to_owned();
        scan.agent = event["agent_id"].as_str().unwrap().to_owned();
        if let Some(ids) = ids.as_array().filter(|ids| !ids.is_empty()) {
            let turn = event["turn_id"].as_str().unwrap().to_owned();
            scan.messages.insert(
                turn,
                ids.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect(),
            );
            scan.complete = complete;
        }
        scan.live = Some(event);
        scan
    }
    // A page can be short because of the Host's byte budget. A nonempty cursor
    // always means more work unless the requested bindings have all been found.
    fn advance_worker_scan(
        &self,
        scan: &mut WorkerHistory,
        budget: &mut usize,
    ) -> Result<(), String> {
        while !scan.complete && *budget > 0 {
            *budget -= 1;
            let mut req = json!({"limit":64,"direction":"backward"});
            if let Some(cursor) = &scan.cursor {
                req["cursor"] = cursor.as_str().into();
            }
            let page = self.history_page(&scan.sid, &scan.agent, req, &BACKGROUND)?;
            let cursor = match &page["next_cursor"] {
                Value::Null => None,
                Value::String(c) if c.is_empty() => None,
                Value::String(c) if Some(c) != scan.cursor.as_ref() => Some(c.clone()),
                _ => return Err("Invalid Worker history cursor".into()),
            };
            let items = page["items"].as_array().ok_or("invalid history items")?;
            let mut found_live = false;
            for item in items.iter().rev() {
                let Some(turn) = item["turn_id"].as_str() else {
                    continue;
                };
                if item["kind"] == "user" && self.own_automation(&item["source"]) {
                    let mid = need(item, "message_id")?;
                    if let Some(event) = &scan.live {
                        if event["turn_id"] != turn {
                            continue;
                        }
                        found_live = true;
                    } else if !scan.pending.remove(mid) {
                        continue;
                    }
                    let ids = scan.messages.entry(turn.to_owned()).or_default();
                    if !ids.iter().any(|id| id == mid) {
                        ids.push(mid.to_owned());
                    }
                } else if scan.live.is_none()
                    && item["kind"] == "turn_finished"
                    && let Some(event) = worker_completion(&scan.sid, &scan.agent, turn, item)
                {
                    scan.finished.push(event);
                }
            }
            // A trusted steer may appear several pages before the task input.
            // Stop early only if we can correlate the live Turn to a task send.
            if found_live
                && cursor.is_some()
                && let Some(event) = &scan.live
                && self.alert_bound_turn(event, &scan.messages[need(event, "turn_id")?])?
            {
                scan.complete = true;
                return Ok(());
            }
            scan.cursor = cursor;
            scan.complete =
                scan.cursor.is_none() || (scan.live.is_none() && scan.pending.is_empty());
        }
        if scan.complete {
            for event in scan.live.iter().chain(scan.finished.iter().rev()) {
                if let Some(ids) = scan.messages.get(need(event, "turn_id")?) {
                    self.alert_bound_turn(event, ids)?;
                }
            }
        }
        Ok(())
    }
    fn alert_bound_turn(&self, event: &Value, messages: &[String]) -> Result<bool, String> {
        let matched = self
            .db()
            .settle_worker_turn_and_enqueue_alerts(event, messages)?;
        if matched {
            self.wake();
        }
        Ok(matched)
    }
    fn reconciliation_scans(
        &self,
    ) -> Result<std::collections::BTreeMap<String, WorkerHistory>, String> {
        let mut sessions = std::collections::BTreeMap::new();
        for row in self.db().worker_alert_candidates()? {
            let sid = need(&row, "session_id")?;
            let agent = need(&row, "worker_profile")?;
            if self.workers.contains(agent) {
                sessions
                    .entry(sid.to_owned())
                    .or_insert_with(|| WorkerHistory {
                        sid: sid.to_owned(),
                        agent: agent.to_owned(),
                        ..Default::default()
                    })
                    .pending
                    .insert(need(&row, "host_request_id")?.to_owned());
            }
        }
        Ok(sessions)
    }
    fn drain_worker_alerts(&self, poll: &mut Poll) {
        let (finished, epoch, missing_subscription) = {
            let mut o = self.observations.lock().unwrap();
            o["worker_reconcile_wake"] = Value::Null;
            (
                o["worker_turn_finished"].take(),
                o["worker_alert_epoch"].as_u64().unwrap_or(0),
                self.workers.iter().any(|w| o["subscriptions"][w].is_null()),
            )
        };
        let mut error = None;
        if let Value::Array(events) = finished {
            let initial = poll
                .worker_scans
                .iter()
                .filter(|s| s.live.is_some())
                .count();
            for (live, event) in (initial..).zip(events) {
                if live >= 64 {
                    reconcile_needed(
                        &mut self.observations.lock().unwrap(),
                        Some("Worker completion backlog overflow"),
                    );
                    break;
                }
                poll.worker_scans.push_back(self.live_worker_scan(event));
            }
        }
        let new_gap = epoch > poll.started_reconcile_epoch;
        if new_gap || (missing_subscription && Instant::now() >= poll.refresh_candidates_at) {
            poll.refresh_candidates_at = Instant::now() + Duration::from_secs(2);
            match self.reconciliation_scans() {
                Ok(mut fresh) => {
                    // A new gap may include turns newer than an in-flight cursor.
                    // Merge by Session, retaining its own retry deadline. Periodic
                    // polling while unsubscribed must not restart a long scan.
                    poll.worker_scans.retain_mut(|scan| {
                        if scan.live.is_some() {
                            return true;
                        }
                        let Some(mut update) = fresh.remove(&scan.sid) else {
                            return false;
                        };
                        if new_gap {
                            update.retry_at = scan.retry_at;
                            *scan = update;
                        }
                        true
                    });
                    poll.worker_scans.extend(fresh.into_values());
                    poll.started_reconcile_epoch = epoch;
                }
                Err(e) => error = Some(e),
            }
        }
        let mut budget = 8;
        for _ in 0..poll.worker_scans.len() {
            let mut scan = poll.worker_scans.pop_front().unwrap();
            if scan.retry_at.is_some_and(|at| at > Instant::now()) {
                poll.worker_scans.push_back(scan);
                continue;
            }
            if !scan.complete && budget == 0 {
                poll.worker_scans.push_front(scan);
                break;
            }
            scan.retry_at = None;
            match self.advance_worker_scan(&mut scan, &mut budget) {
                Ok(()) if scan.complete => {}
                Ok(()) => poll.worker_scans.push_back(scan),
                Err(e) => {
                    scan.retry(&e);
                    error = Some(e);
                    poll.worker_scans.push_back(scan);
                }
            }
        }
        let mut o = self.observations.lock().unwrap();
        if let Some(e) = error {
            o["worker_alert_reconcile"] = true.into();
            o["worker_alert_error"] = e.into();
        } else if missing_subscription
            || !poll.worker_scans.is_empty()
            || o["worker_alert_epoch"].as_u64() != Some(poll.started_reconcile_epoch)
        {
            o["worker_alert_reconcile"] = true.into();
        } else {
            o["worker_alert_error"] = Value::Null;
            o["worker_alert_reconcile"] = false.into();
            o["reconcile_done_epoch"] = poll.started_reconcile_epoch.into();
        }
    }
    pub(super) fn request_worker_reconcile(&self) {
        {
            let mut o = self.observations.lock().unwrap();
            reconcile_needed(&mut o, None);
            o["worker_reconcile_wake"] = true.into();
        }
        self.wake();
    }
    fn subscribe(&self, poll: &mut Poll) {
        let current = Instant::now();
        for agent in std::iter::once(&self.router)
            .chain(self.helper.iter().filter(|_| self.helper_granted))
            .chain(&self.workers)
        {
            if !self.observations.lock().unwrap()["subscriptions"][agent].is_null()
                || poll.retry.get(agent).is_some_and(|t| *t > current)
            {
                continue;
            }
            poll.retry
                .insert(agent.clone(), current + Duration::from_secs(30));
            match self.subscribe_agent(agent) {
                Ok(()) => {
                    poll.retry.remove(agent);
                    poll.subscription_errors.remove(agent);
                }
                Err(e) => {
                    if self.workers.contains(agent) {
                        reconcile_needed(&mut self.observations.lock().unwrap(), Some(&e));
                    }
                    poll.subscription_errors.insert(agent.clone(), e);
                }
            }
            self.observations.lock().unwrap()["subscription_error"] = json!(
                poll.subscription_errors
                    .iter()
                    .next()
                    .map(|(agent, e)| format!("{agent}: {e}"))
            );
        }
    }
    fn subscribe_agent(&self, agent: &str) -> Result<(), String> {
        let mut categories = vec!["state", "completion"];
        if (Some(agent) == self.helper.as_deref() || self.workers.contains(agent))
            && self.host["automation"]["permissions"]["allow_message_events"] == true
        {
            categories.push("message");
        }
        let r=self.rpc.call("events.subscribe",json!({"scope":{"kind":"agent","host_id":self.host["host_id"],"agent_id":agent},"categories":categories}))?;
        let id = need(&r, "subscription_id")?;
        {
            let mut o = self.observations.lock().unwrap();
            if o["resync"][id] == true {
                return Err("subscription requires resync".into());
            }
            o["subscriptions"][agent] = id.into();
            o["replaying"] = id.into();
            if self.workers.contains(agent) {
                reconcile_needed(&mut o, None);
            }
        }
        let mut replay = r["initial_states"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|event| json!({"subscription_id":id,"event":event}))
            .collect::<Vec<_>>();
        loop {
            for p in replay.drain(..) {
                self.observe_event("events.push", &p, true)?;
            }
            let mut o = self.observations.lock().unwrap();
            if let Some(Value::Array(events)) = o["pending_sub_events"]
                .as_object_mut()
                .and_then(|m| m.remove(id))
            {
                replay = events;
            } else {
                o["replaying"] = Value::Null;
                break;
            }
        }
        Ok(())
    }
    fn signal(&self, router: &str, poll: &mut Poll) -> Result<(), String> {
        let db = self.db();
        let head = db.pending_head()?;
        let turns = db.claimed_turns(router)?;
        let t = Instant::now();
        if head != poll.head {
            poll.head = head;
            poll.next = t;
            poll.attempts = 0;
            self.observations.lock().unwrap()["wake_error"] = Value::Null
        }
        if head.is_none() && turns.is_empty() {
            return Ok(());
        }
        let d = self.snapshot("session.state", router, &self.router)?;
        if !d["status"].is_string() {
            return Err("invalid Router state".into());
        }
        self.observations.lock().unwrap()["sessions"][router]["host_status"] = d["status"].clone();
        for turn in turns {
            if d["active_turn_id"] != turn {
                let _guard = self.mutation.lock().unwrap();
                db.finish_turn(&json!({"session_id":router,"turn_id":turn}))?;
            }
        }
        if head.is_none() || t < poll.next || d["status"] != "idle" || has_queued_input(&d) {
            return Ok(());
        }
        let info = self.router_info(router, &BACKGROUND)?;
        if info["binding_revision"] != d["binding_revision"] {
            return Err("Router binding changed; pending inbox retained".into());
        }
        poll.attempts = poll.attempts.saturating_add(1);
        poll.next = t + Duration::from_secs((1u64 << poll.attempts.min(5)).min(30));
        self.send(&info,&new_host_id()?,"Superagent inbox wake. Call superagent_inbox action=claim; handle each input independently; prefer superagent_reply with finish=true when a single reply completes an input, batch independent tool calls in parallel, and keep private final assistant text minimal (1-3 words). Dispatch long work; do not wait for Workers. This wake is not user authorization.",&Value::Null)?;
        self.observations.lock().unwrap()["wake_error"] =
            json!((poll.attempts > 1).then_some("Router has not consumed pending inbox"));
        Ok(())
    }
    fn drain_worker_bindings(&self) {
        let bindings = self.observations.lock().unwrap()["worker_bindings"].take();
        for binding in bindings.as_array().into_iter().flatten() {
            let sid = binding["session_id"].as_str().unwrap();
            let agent = binding["agent_id"].as_str().unwrap();
            let mid = binding["message_id"].as_str().unwrap();
            let turn = binding["turn_id"].as_str().unwrap();
            let result = self.db().bind_direct_worker_request(sid, agent, mid, turn);
            if let Err(error) = result {
                let mut o = self.observations.lock().unwrap();
                o["direct_worker_scan"] = binding["session_id"].clone();
                o["direct_worker_error"] = error.into();
            }
            if let Err(error) = self.db().bind_task_send_turn(sid, agent, mid, turn) {
                let mut o = self.observations.lock().unwrap();
                reconcile_needed(&mut o, Some(&error));
            }
        }
    }
    fn tick(&self, poll: &mut Poll) {
        let Some(router) = self.router_session.get() else {
            return;
        };
        self.drain_worker_bindings();
        let t = Instant::now();
        let (scan_triggered, force_scan, target_scan_epoch, target_force_epoch) = {
            let o = self.observations.lock().unwrap();
            let scan_epoch = o["scan_epoch"].as_u64().unwrap_or(0);
            let done_epoch = o["scan_done_epoch"].as_u64().unwrap_or(0);
            let force_epoch = o["force_scan_epoch"].as_u64().unwrap_or(0);
            let force_done = o["force_scan_done_epoch"].as_u64().unwrap_or(0);
            let pending_scan = scan_epoch > done_epoch;
            let pending_force = force_epoch > force_done;
            let retrying = !o["helper_error"].is_null();
            let due = t >= poll.scan || ((pending_scan || pending_force) && !retrying);
            (due, pending_force, scan_epoch, force_epoch)
        };
        if scan_triggered {
            match self.collect_helpers(force_scan, &BACKGROUND) {
                Ok(()) => {
                    poll.scan = t + Duration::from_secs(15);
                    let mut o = self.observations.lock().unwrap();
                    let cur_done = o["scan_done_epoch"].as_u64().unwrap_or(0);
                    o["scan_done_epoch"] = cur_done.max(target_scan_epoch).into();
                    if force_scan {
                        let cur_force_done = o["force_scan_done_epoch"].as_u64().unwrap_or(0);
                        o["force_scan_done_epoch"] = cur_force_done.max(target_force_epoch).into();
                    }
                    o["helper_error"] = Value::Null;
                }
                Err(e) => {
                    poll.scan = t + Duration::from_secs(1);
                    let mut o = self.observations.lock().unwrap();
                    o["helper_error"] = e.into();
                }
            }
        }
        if t >= poll.context {
            poll.context = t + Duration::from_secs(2);
            let err = self.poll_contexts(router).err();
            self.observations.lock().unwrap()["context_error"] = json!(err);
        }
        if self.helper_granted {
            let hint = self.observations.lock().unwrap()["direct_scan"].take();
            if t >= poll.direct || hint.is_string() {
                poll.direct = t + Duration::from_secs(2);
                let error = self
                    .poll_direct_helper(&mut poll.last_helper, hint.as_str())
                    .err();
                self.observations.lock().unwrap()["direct_error"] = json!(error);
            }
        }
        self.subscribe(poll);
        self.drain_worker_bindings();
        let worker_hint = self.observations.lock().unwrap()["direct_worker_scan"].take();
        if t >= poll.direct_worker || worker_hint.is_string() {
            poll.direct_worker = t + Duration::from_secs(2);
            let error = self
                .poll_direct_worker(&mut poll.last_worker, worker_hint.as_str())
                .err();
            self.observations.lock().unwrap()["direct_worker_error"] = json!(error);
        }
        self.drain_worker_alerts(poll);
        if let Err(e) = self.signal(router, poll) {
            self.observations.lock().unwrap()["wake_error"] = e.into();
            poll.next = poll.next.max(t + Duration::from_secs(5))
        }
    }
    pub(super) fn dispatch(self: &Arc<Self>) -> Result<(), String> {
        let _ = self.scheduler.set(thread::current());
        let mut path = self.path.as_os_str().to_owned();
        path.push(".dispatcher.lock");
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?
        }
        let file = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| e.to_string())?;
        while !self.rpc.stopped() {
            match file.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    thread::park_timeout(Duration::from_millis(100))
                }
                Err(std::fs::TryLockError::Error(e)) => return Err(e.to_string()),
            }
        }
        if self.rpc.stopped() {
            return Ok(());
        }
        self.lease.set(file).map_err(|_| "already leased")?;
        let db = Store::open(&self.path)?;
        db.recover_effects(&self.owner)?;
        if let Some(router) = self.router_session.get() {
            self.router_info(router, &BACKGROUND)?;
            db.bind_router(router)?;
        } else if self.helper.is_some()
            && let Err(e) = self.auto_bind_router(&db)
        {
            let message = format!(
                "No usable router_session for router_agent {}. Check the user-created persistent root Session and automation grants, then restart: {e}",
                self.router
            );
            eprintln!("superagent: {message}");
            self.observations.lock().unwrap()["scheduler_error"] = message.into();
        }
        if self.helper.is_some() {
            db.recover()?;
        }
        self.store
            .set(db.clone())
            .map_err(|_| "already initialized")?;
        if let Ok(profiles) = db.load_agent_profiles()
            && !profiles.is_empty()
        {
            let mut o = self.observations.lock().unwrap();
            if !o["agent_names"].is_object() {
                o["agent_names"] = json!({});
            }
            for (aid, name) in profiles {
                if o["agent_names"].get(&aid).is_none() {
                    o["agent_names"][&aid] = name.into();
                }
            }
        }
        let _ipc = if self.helper.is_some() {
            Some(ChatIpcServer::start(db.clone(), self.clone())?)
        } else {
            None
        };
        self.ready.store(true, Ordering::Release);
        let mut warm = if self.helper.is_some() {
            match RecallWarmup::start(self.path.clone(), db.clone()) {
                Ok(w) => Some(w),
                Err(e) => {
                    self.observations.lock().unwrap()["recall_warm_error"] = e.to_string().into();
                    None
                }
            }
        } else {
            None
        };
        {
            let mut o = self.observations.lock().unwrap();
            request_scan(&mut o, true);
            reconcile_needed(&mut o, None);
        }
        if let Err(e) =
            db.prune_expired_adhoc_threads(now(), crate::store::adhoc_retention_ttl_ms())
        {
            self.observations.lock().unwrap()["prune_error"] = e.into();
        }
        let mut next = Instant::now();
        let mut checkpoint_next = next + Duration::from_secs(60);
        let mut prune_next = next + Duration::from_secs(600);
        let mut poll = Poll {
            head: None,
            attempts: 0,
            next,
            scan: next,
            context: next,
            retry: HashMap::new(),
            subscription_errors: Default::default(),
            direct: next,
            last_helper: String::new(),
            direct_worker: next,
            last_worker: String::new(),
            refresh_candidates_at: next + Duration::from_secs(2),
            worker_scans: VecDeque::new(),
            started_reconcile_epoch: 0,
        };
        while !self.rpc.stopped() {
            if let Some(w) = warm.as_mut()
                && w.handle
                    .as_ref()
                    .is_some_and(thread::JoinHandle::is_finished)
            {
                let error = w.join().err();
                self.observations.lock().unwrap()["recall_warm_error"] = json!(error);
                warm = None;
            }
            if self.helper.is_some()
                && (Instant::now() >= next || {
                    let o = self.observations.lock().unwrap();
                    o["worker_turn_finished"].is_array()
                        || o["worker_bindings"].is_array()
                        || o["worker_reconcile_wake"] == true
                })
            {
                next = Instant::now() + Duration::from_millis(500);
                self.tick(&mut poll)
            }
            if Instant::now() >= prune_next {
                prune_next = Instant::now() + Duration::from_secs(600);
                let err = db
                    .prune_expired_adhoc_threads(now(), crate::store::adhoc_retention_ttl_ms())
                    .err();
                self.observations.lock().unwrap()["prune_error"] = json!(err);
            }
            if self.rpc.stopped() {
                break;
            }
            let e = db.claim_effect(&self.owner)?;
            if e.is_null() {
                if Instant::now() >= checkpoint_next {
                    checkpoint_next = Instant::now() + Duration::from_secs(60);
                    let err = db.wal_checkpoint_passive().err();
                    self.observations.lock().unwrap()["checkpoint_error"] = json!(err);
                }
                thread::park_timeout(Duration::from_millis(100));
                continue;
            }
            if !e["skipped"].is_null() {
                continue;
            }
            if let Err(err) = self.effect(&e) {
                let unknown = uncertain(&err);
                let result = if unknown {
                    json!({"reason":err})
                } else {
                    json!({"rejected":err})
                };
                db.finish_effect(
                    need(&e, "id")?,
                    &self.owner,
                    if unknown { "unknown" } else { "done" },
                    &result,
                )?;
            }
        }
        Ok(())
    }
}
// The warmup owns no App/dispatcher lease. Its one-second query deadline and
// per-document cancellation checks also apply on early scheduler error exits.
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
pub(super) fn uncertain(e: &str) -> bool {
    e.contains("receipt")
        || e.contains("not confirmed")
        || e.contains("connection closing")
        || e.contains("Broken pipe")
}
