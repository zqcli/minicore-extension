//! Gate authorization, Host facts, and Router inbox. Acceptance is recorded only
//! from a matching native snapshot or an explicit history association.
use super::*;

fn router_turn<'a>(c: &Connection, ctx: &'a Value) -> Db<[&'a str; 2]> {
    let keys = turn(ctx)?;
    if !c.query_row(
        "SELECT EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?)",
        [keys[0]],
        |r| r.get::<_, bool>(0),
    )? {
        return Err("only the bound Router may access the inbox".into());
    }
    Ok(keys)
}

fn eligible_pause(
    c: &Connection,
    sid: &str,
    tid: &str,
    rid: &str,
    assignment_id: Option<&str>,
) -> Db<Value> {
    one(
        c,
        &format!("SELECT r.* FROM reports r JOIN assignments a ON a.id=r.assignment_id
        JOIN tasks t ON t.id=r.task_id JOIN delegation_runs d ON d.id=r.run_id
        WHERE r.id=?1 AND r.kind='paused' AND r.waiting_for IS NOT 'dependency'
          AND (?2 IS NULL OR a.id=?2) AND a.status='active' AND t.status='in_progress' AND {}
          AND d.kind='worker' AND d.target_session_id=a.host_session_id AND d.task_revision=t.revision
          AND EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?3)
          AND r.seq=(SELECT max(seq) FROM reports WHERE assignment_id=a.id)
          AND EXISTS(SELECT 1 FROM chat_messages m LEFT JOIN delegation_runs h ON h.id=m.run_id
             WHERE m.direction='report' AND m.state='claimed' AND m.claim_session=?3 AND m.claim_turn=?4
             AND m.reply_to=r.source_user_message_id AND ((m.event_kind='worker_report' AND m.report_id=r.id)
               OR (m.event_kind='helper_result' AND h.kind='helper' AND h.clarified_report_id=r.id)))", current_report_sql()),
        params![rid, assignment_id, sid, tid],
    )
}

fn paused_authority(
    c: &Connection,
    sid: &str,
    tid: &str,
    rid: &str,
    aid: Option<&str>,
) -> Db<Value> {
    required(
        eligible_pause(c, sid, tid, rid, aid)?,
        "claimed current paused report or its Helper result",
    )
}

fn review_dispatch_authority(
    c: &Connection,
    sid: &str,
    tid: &str,
    rid: &str,
    assignment_id: &str,
) -> Db<Value> {
    required(
        one(c, &format!("SELECT r.* FROM reports r
            JOIN assignments a ON a.id=r.assignment_id AND a.task_id=r.task_id
            JOIN tasks t ON t.id=r.task_id
            JOIN task_review_grants g ON g.task_id=t.id AND g.status='active'
            JOIN assignments ra ON ra.id=g.reviewer_assignment_id
            JOIN tasks rt ON rt.id=ra.task_id AND rt.id=g.reviewer_task_id
            WHERE r.id=?1 AND ra.id=?2 AND ra.status='active' AND lower(ra.role)='reviewer'
              AND ra.worker_session_id=g.reviewer_worker_session_id
              AND rt.status IN ('todo','in_progress','review') AND rt.scope=g.scope AND rt.revision=g.reviewer_revision
              AND t.scope=g.scope AND t.revision=g.authorized_revision AND {}
              AND a.id!=ra.id AND a.worker_session_id!=ra.worker_session_id
              AND EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?3)
              AND EXISTS(SELECT 1 FROM chat_messages m WHERE m.direction='report' AND m.event_kind='worker_report'
                  AND m.state='claimed' AND m.claim_session=?3 AND m.claim_turn=?4
                  AND m.report_id=r.id AND m.reply_to=r.source_user_message_id)", approvable_report_sql()),
            [rid, assignment_id, sid, tid])?,
        "active review grant with claimed approvable ready report",
    )
}

fn worker_target(c: &Connection, host_id: &str, aid: &str) -> Db<Value> {
    let a = tasks::assignment(c, aid)?;
    if a["host_id"] != host_id || !rotation_eligible(s(&a, "status"), s(&a, "task_status")) {
        return Err("Worker assignment unavailable for delegation".into());
    }
    Ok(a)
}

fn intent_row(c: &Connection, id: &str) -> Db<Value> {
    required(
        one(
            c,
            "SELECT i.*,a.worker_session_id,a.task_id,a.host_session_id FROM pending_agent_intents i LEFT JOIN assignments a ON a.id=i.assignment_id WHERE i.id=?",
            [id],
        )?,
        "intent",
    )
}

#[allow(clippy::too_many_arguments)]
fn helper_intent(
    c: &Connection,
    host_id: &str,
    inc: &str,
    ctx: &Value,
    agent: &str,
    mid: &str,
    paused: Option<&str>,
    target: Option<&str>,
) -> Db<Value> {
    let [sid, tid] = router_turn(c, ctx)?;
    let router = s(ctx, "agent_id");
    text(router, "router agent", 512)?;
    text(agent, "helper agent", 512)?;
    if let Some(rid) = paused {
        if paused_authority(c, sid, tid, rid, None)?["source_user_message_id"] != mid {
            return Err("paused report source mismatch".into());
        }
    } else {
        verify_claimed_router_user_in_tx(c, sid, tid, mid)?;
    }
    if let Some(target) = target {
        let previous = required(
            one(
                c,
                "SELECT * FROM delegation_runs WHERE host_id=? AND target_session_id=? AND kind='helper' ORDER BY rowid DESC LIMIT 1",
                [host_id, target],
            )?,
            "Helper",
        )?;
        if previous["dismissed"] == true
            || previous["target_agent_id"] != agent
            || previous["clarified_report_id"].as_str() != paused
            || previous["router_session_id"] != sid
        {
            return Err("Helper scope or identity mismatch".into());
        }
    }
    let existing = one(
        c,
        "SELECT id FROM pending_agent_intents WHERE host_id=? AND host_incarnation=? AND router_session_id=? AND router_turn_id=? AND router_agent_id=?
        AND expected_agent_id=? AND source_user_message_id=? AND clarified_report_id IS ? AND expected_session_id IS ? AND state='prepared' AND kind IN ('helper_create','helper_delegate')",
        params![host_id, inc, sid, tid, router, agent, mid, paused, target],
    )?;
    if !existing.is_null() {
        return intent_row(c, s(&existing, "id"));
    }
    let id = random_hex::<16>()?;
    let alias = format!("h-{}", random_hex::<6>()?);
    let kind = if target.is_some() {
        "helper_delegate"
    } else {
        "helper_create"
    };
    let ts = now();
    c.execute(
        "INSERT INTO pending_agent_intents(id,host_id,host_incarnation,router_agent_id,router_session_id,router_turn_id,kind,source_user_message_id,expected_agent_id,expected_session_id,helper_alias,clarified_report_id,state,created_at,updated_at)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'prepared',?,?)",
        params![
            id, host_id, inc, router, sid, tid, kind, mid, agent, target, alias, paused, ts, ts
        ],
    )?;
    intent_row(c, &id)
}

impl Store {
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_worker_intent(
        &self,
        host_id: &str,
        host_incarnation: &str,
        ctx: &Value,
        kind: &str,
        assignment_id: &str,
        source_message_id: Option<&str>,
        report_id: Option<&str>,
    ) -> Result<Value, String> {
        let args = json!([
            host_id,
            host_incarnation,
            ctx["agent_id"],
            kind,
            assignment_id,
            source_message_id,
            report_id
        ]);
        self.call_tx(identity(ctx).map_err(err)?, "prepare", args, |c| {
            let [sid, tid] = router_turn(c, ctx)?;
            let router = s(ctx, "agent_id");
            text(router, "router agent", 512)?;
            let a = worker_target(c, host_id, assignment_id)?;
            let mid = match (kind, source_message_id, report_id) {
                ("worker_delegate", Some(mid), None) => {
                    verify_claimed_router_user_in_tx(c, sid, tid, mid)?;
                    tasks::verify_project(c, mid, s(&a, "scope"))?;
                    mid.to_owned()
                }
                ("worker_delegate", None, None) if ctx["chat_source"] != true => {
                    format!("native:{tid}")
                }
                ("worker_delegate", None, Some(rid)) => {
                    let report = review_dispatch_authority(c, sid, tid, rid, assignment_id)?;
                    let mid = s(&report, "source_user_message_id");
                    tasks::verify_project(c, mid, s(&a, "scope"))?;
                    mid.to_owned()
                }
                ("clarify", None, Some(rid)) => {
                    let mid = s(
                        &paused_authority(c, sid, tid, rid, Some(assignment_id))?,
                        "source_user_message_id",
                    )
                    .to_owned();
                    tasks::verify_project(c, &mid, s(&a, "scope"))?;
                    mid
                }
                _ => return Err("worker_delegate requires source_message_id or a review report_id; clarify requires report_id".into()),
            };
            if assignment_has_live_run(c, assignment_id)? {
                return Err("Worker already has a live run or unresolved intent".into());
            }
            let ts = now();
            let id = random_hex::<16>()?;
            c.execute(
                "INSERT INTO pending_agent_intents(id,host_id,host_incarnation,router_agent_id,router_session_id,router_turn_id,kind,source_user_message_id,assignment_id,task_revision,expected_agent_id,expected_session_id,clarified_report_id,state,created_at,updated_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'prepared',?,?)",
                params![
                    id,
                    host_id,
                    host_incarnation,
                    router,
                    sid,
                    tid,
                    kind,
                    mid,
                    assignment_id,
                    a["task_revision"].as_i64(),
                    s(&a, "worker_profile"),
                    s(&a, "host_session_id"),
                    report_id,
                    ts,
                    ts
                ],
            )?;
            c.execute("INSERT OR IGNORE INTO task_chat_sources(task_id,message_id) VALUES(?,?)", params![s(&a, "task_id"), mid])?;
            intent_row(c, &id)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_helper_intent(
        &self,
        host_id: &str,
        host_incarnation: &str,
        ctx: &Value,
        helper_agent_id: &str,
        source_user_message_id: &str,
        clarified_report_id: Option<&str>,
        target_session_id: Option<&str>,
    ) -> Result<Value, String> {
        let args = json!([
            host_id,
            host_incarnation,
            ctx["agent_id"],
            "helper",
            helper_agent_id,
            source_user_message_id,
            clarified_report_id,
            target_session_id
        ]);
        self.call_tx(identity(ctx).map_err(err)?, "prepare", args, |c| {
            helper_intent(
                c,
                host_id,
                host_incarnation,
                ctx,
                helper_agent_id,
                source_user_message_id,
                clarified_report_id,
                target_session_id,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn bind_intent_in_gate(
        &self,
        host_id: &str,
        host_incarnation: &str,
        router_session_id: &str,
        router_turn_id: &str,
        tool_call_id: &str,
        action_kind: &str,
        target_session_id: Option<&str>,
        alias: Option<&str>,
        target_agent_id: Option<&str>,
    ) -> Result<Value, String> {
        let keys = [router_session_id, router_turn_id, tool_call_id];
        let args = json!([
            "gate",
            host_id,
            host_incarnation,
            action_kind,
            target_session_id,
            alias,
            target_agent_id
        ]);
        self.call_tx(keys, "call", args, |c| {
            text(tool_call_id, "tool_call_id", 512)?;
            let create = match action_kind {
                "create" => true,
                "delegate" => false,
                _ => return Err("invalid gate action".into()),
            };
            if (create
                && (alias.is_none() || target_agent_id.is_none() || target_session_id.is_some()))
                || (!create && target_session_id.is_none())
            {
                return Err("incomplete gate target".into());
            }
            let candidates = rows(
                c,
                "SELECT * FROM pending_agent_intents WHERE host_id=?1 AND host_incarnation=?2 AND router_session_id=?3 AND router_turn_id=?4
                AND state='prepared' AND expected_session_id IS ?5 AND (?6 IS NULL OR helper_alias=?6) AND (?7 IS NULL OR expected_agent_id=?7)
                LIMIT 2",
                params![
                    host_id,
                    host_incarnation,
                    router_session_id,
                    router_turn_id,
                    target_session_id,
                    alias,
                    target_agent_id
                ],
            )?;
            let i = candidates.first().ok_or("no matching prepared intent for this Router turn")?;
            let id = s(i, "id");
            if candidates.len() != 1 || create != (i["kind"] == "helper_create") {
                return Err("ambiguous or mismatched delegation intent".into());
            }
            let aid = i["assignment_id"].as_str();
            let src_mid = s(i, "source_user_message_id");
            let is_native_turn = src_mid == format!("native:{router_turn_id}");
            if let Some(aid) = aid {
                let a = worker_target(c, host_id, aid)?;
                if a["task_revision"] != i["task_revision"]
                    || a["host_session_id"] != i["expected_session_id"]
                    || a["worker_profile"] != i["expected_agent_id"]
                {
                    return Err("Worker assignment or task revision changed before dispatch".into());
                }
                if !is_native_turn {
                    tasks::verify_project(c, src_mid, s(&a, "scope"))?;
                }
            }
            match (s(i, "kind"), i["clarified_report_id"].as_str()) {
                ("clarify", Some(rid)) => {
                    paused_authority(c, router_session_id, router_turn_id, rid, aid)?;
                }
                ("worker_delegate", Some(rid)) => {
                    let aid = aid.ok_or("review dispatch requires Reviewer assignment")?;
                    review_dispatch_authority(c, router_session_id, router_turn_id, rid, aid)?;
                }
                (_, Some(rid)) => {
                    paused_authority(c, router_session_id, router_turn_id, rid, None)?;
                }
                _ if !is_native_turn => {
                    verify_claimed_router_user_in_tx(c, router_session_id, router_turn_id, src_mid)?;
                }
                _ => (),
            }
            c.execute("UPDATE pending_agent_intents SET state='gate_bound',tool_call_id=?,updated_at=? WHERE id=? AND state='prepared'", params![tool_call_id, now(), id])?;
            intent_row(c, id)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn resolve_intent_outcome(
        &self,
        host_id: &str,
        host_incarnation: &str,
        router_session_id: &str,
        router_turn_id: &str,
        tool_call_id: &str,
        state: &str,
        error: Option<&str>,
    ) -> Result<bool, String> {
        if !matches!(state, "rejected" | "unknown") {
            return Err("invalid intent outcome".into());
        }
        self.tx(|c| {
            let ts = now();
            let row = one(
                c,
                "UPDATE pending_agent_intents SET state=?,error=?,updated_at=? WHERE host_id=? AND host_incarnation=? AND router_session_id=? AND router_turn_id=? AND tool_call_id=? AND state IN ('gate_bound','unknown') RETURNING assignment_id",
                params![
                    state,
                    error,
                    ts,
                    host_id,
                    host_incarnation,
                    router_session_id,
                    router_turn_id,
                    tool_call_id
                ],
            )?;
            if let Some(aid) = row["assignment_id"].as_str() {
                try_finalize_retiring_assignment(c, aid, ts)?;
            }
            Ok(!row.is_null())
        })
    }
    pub fn expire_prepared_intents_for_turn(
        &self,
        router_session_id: &str,
        router_turn_id: &str,
    ) -> Result<usize, String> {
        self.tx(|c| expire_prepared(c, router_session_id, Some(router_turn_id), false))
    }
    pub fn list_unresolved_intents(
        &self,
        host_id: &str,
        host_incarnation: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| {
            rows(
                c,
                "SELECT * FROM pending_agent_intents WHERE host_id=?1 AND (?2 IS NULL OR host_incarnation=?2) AND state IN ('prepared','gate_bound','unknown') ORDER BY rowid",
                params![host_id, host_incarnation],
            )
        })
    }
}

fn expire_prepared(c: &Connection, sid: &str, tid: Option<&str>, abandoned: bool) -> Db<usize> {
    let ts = now();
    let expired = rows(
        c,
        "UPDATE pending_agent_intents SET state='expired',updated_at=?1 WHERE state='prepared' AND router_session_id=?2 AND (router_turn_id IS ?3)!=?4 RETURNING assignment_id",
        params![ts, sid, tid, abandoned],
    )?;
    for i in &expired {
        if let Some(aid) = i["assignment_id"].as_str() {
            try_finalize_retiring_assignment(c, aid, ts)?;
        }
    }
    Ok(expired.len())
}

fn timestamp(v: &Value) -> Db<Option<i64>> {
    match v {
        Value::Null => Ok(None),
        Value::String(t) => Ok(Some(t.parse::<jiff::Timestamp>()?.as_millisecond())),
        _ => Ok(Some(v.as_i64().ok_or("invalid Host timestamp")?)),
    }
}

fn run_by_message(c: &Connection, host: &str, inc: &str, mid: &str) -> Db<Value> {
    one(
        c,
        "SELECT * FROM delegation_runs WHERE host_id=? AND host_incarnation=? AND task_message_id=?",
        [host, inc, mid],
    )
}

// History associations can prove execution or delivery, never a Host revision
// or acceptance timestamp. An accepted intent already names exactly one run.
fn observe(c: &Connection, snap: &Value, recovery: Option<&str>) -> Db<Option<Value>> {
    let host = s(snap, "host_id");
    let inc = s(snap, "host_incarnation");
    let mid = s(snap, "task_message_id");
    for key in [host, inc, mid] {
        text(key, "delegation identity", 512)?;
    }
    let old = run_by_message(c, host, inc, mid)?;
    let rev = if recovery.is_none() {
        let rev = snap["revision"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("invalid Host revision")?;
        if old["host_revision"].as_i64().is_some_and(|n| n >= rev) {
            return Ok(None);
        }
        Some(rev)
    } else {
        None
    };
    let caller = &snap["caller"];
    let origin = &snap["origin"];
    let target = &snap["target"];
    let sid = s(caller, "session_id");
    let router = s(caller, "agent_id");
    let tid = s(origin, "turn_id");
    let cid = s(origin, "tool_call_id");
    let agent = s(target, "agent_id");
    let session = s(target, "session_id");
    if old.is_null() && (caller.is_null() || origin.is_null()) {
        return Ok(None);
    }
    for key in [sid, router, tid, cid, session, agent] {
        text(key, "delegation origin or target", 512)?;
    }
    let ts = now();
    let id = if old.is_null() {
        let intent = one(
            c,
            "SELECT * FROM pending_agent_intents WHERE host_id=? AND host_incarnation=? AND router_session_id=? AND router_turn_id=? AND tool_call_id=? AND state IN ('gate_bound','unknown')",
            [host, inc, sid, tid, cid],
        )?;
        if intent.is_null() {
            return Ok(None);
        }
        if intent["router_agent_id"] != router
            || intent["expected_agent_id"] != agent
            || intent["expected_session_id"]
                .as_str()
                .is_some_and(|id| id != session)
        {
            return Err("delegation caller or target mismatches gate authorization".into());
        }
        let id = random_hex::<16>()?;
        let aid = intent["assignment_id"].as_str();
        let kind = if aid.is_some() { "worker" } else { "helper" };
        c.execute(
            "INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,parent_task_message_id,router_agent_id,router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
            kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,clarified_report_id,label,execution_status,delivery_status,updated_at)
            SELECT ?1,i.host_id,i.host_incarnation,?2,?3,i.router_agent_id,i.router_session_id,i.router_turn_id,i.tool_call_id,?4,?5,
            ?6,i.assignment_id,a.task_id,i.source_user_message_id,i.task_revision,
            CASE WHEN i.assignment_id IS NULL THEN 0 ELSE (SELECT coalesce(max(dispatch_seq),0)+1 FROM delegation_runs WHERE assignment_id=i.assignment_id) END,
            i.clarified_report_id,?7,'unknown','unknown',?8 FROM pending_agent_intents i LEFT JOIN assignments a ON a.id=i.assignment_id WHERE i.id=?9",
            params![
                id,
                mid,
                snap["parent_task_message_id"].as_str(),
                agent,
                session,
                kind,
                snap["label"].as_str(),
                ts,
                s(&intent, "id")
            ],
        )?;
        c.execute(
            "UPDATE pending_agent_intents SET state='accepted',updated_at=?,error=NULL WHERE id=?",
            params![ts, s(&intent, "id")],
        )?;
        if s(&intent, "kind") == "clarify" {
            c.execute(
                "UPDATE tasks SET blocked_reason=NULL,status='in_progress',updated_at=?1 WHERE status IN ('in_progress','todo') AND revision=?2
                AND id=(SELECT task_id FROM assignments WHERE id=?3 AND status='active')
                AND ?4=(SELECT id FROM reports WHERE assignment_id=?3 ORDER BY seq DESC LIMIT 1)",
                params![
                    ts,
                    intent["task_revision"].as_i64(),
                    aid,
                    intent["clarified_report_id"].as_str()
                ],
            )?;
        } else if s(&intent, "kind") == "worker_delegate"
            && intent["clarified_report_id"].is_string()
        {
            c.execute(
                "UPDATE tasks SET blocked_reason=NULL,updated_at=?1
                WHERE status IN ('in_progress','todo') AND revision=?2
                  AND id=(SELECT task_id FROM assignments WHERE id=?3 AND status='active')
                  AND blocked_reason=(
                    SELECT CASE WHEN kind='failed' THEN summary END
                    FROM reports WHERE assignment_id=?3 AND task_revision=?2 AND kind!='progress'
                    ORDER BY seq DESC LIMIT 1
                  )",
                params![ts, intent["task_revision"].as_i64(), aid],
            )?;
        }
        id
    } else {
        if old["router_agent_id"] != router
            || old["router_session_id"] != sid
            || old["router_turn_id"] != tid
            || old["tool_call_id"] != cid
            || old["target_agent_id"] != agent
            || old["target_session_id"] != session
        {
            return Err("delegation identity changed".into());
        }
        s(&old, "id").to_owned()
    };
    let exec = &snap["execution"];
    let delivery = &snap["delivery"];
    let mut status = s(exec, "status");
    let mut delivered = s(delivery, "status");
    let accepted = timestamp(&snap["accepted_at"])?;
    let result = delivery["message_id"].as_str();
    let turn_id = exec["turn_id"].as_str();
    if recovery.is_none() && (accepted.is_none() || status == "unknown" || delivered == "unknown") {
        return Err("incomplete Host snapshot".into());
    }
    if delivered == "accepted" && result.is_none_or(str::is_empty) {
        return Err("accepted result requires message_id".into());
    }
    if turn_id.is_some_and(|t| old["execution_turn_id"].as_str().is_some_and(|v| v != t))
        || result.is_some_and(|r| old["result_message_id"].as_str().is_some_and(|v| v != r))
    {
        return Err("conflicting execution turn or result identity".into());
    }
    if accepted
        .zip(old["accepted_at"].as_i64())
        .is_some_and(|(a, b)| a != b)
    {
        return Err("delegation acceptance timestamp changed".into());
    }
    // An association may have proved settlement before the first delayed
    // snapshot arrives. Do not resurrect such a run as queued or running.
    if is_run_execution_terminal(s(&old, "execution_status")) && !is_run_execution_terminal(status)
    {
        status = s(&old, "execution_status");
    }
    if old["delivery_status"] == "accepted" {
        delivered = "accepted";
    }
    if recovery.is_some() && !old.is_null() {
        if status == "unknown" || is_run_execution_terminal(s(&old, "execution_status")) {
            status = s(&old, "execution_status");
        }
        if delivered == "unknown" || old["delivery_status"] == "accepted" {
            delivered = s(&old, "delivery_status");
        }
        if old["execution_status"] == status && old["delivery_status"] == delivered {
            return Ok(None);
        }
    }
    let fault = match (snap["fault"].is_null(), delivery["fault"].is_null()) {
        (false, false) => json!({"execution":snap["fault"],"delivery":delivery["fault"]}),
        (true, _) => delivery["fault"].clone(),
        _ => snap["fault"].clone(),
    };
    c.execute(
        "UPDATE delegation_runs SET execution_status=?1,execution_turn_id=coalesce(?2,execution_turn_id),delivery_status=?3,result_message_id=coalesce(?4,result_message_id),
        host_revision=coalesce(?5,host_revision),recovery_source=?6,accepted_at=coalesce(?7,accepted_at),started_at=coalesce(?8,started_at),settled_at=coalesce(?9,settled_at),
        fault_json=CASE WHEN ?6 IS NULL THEN ?10 ELSE coalesce(?10,fault_json) END,result_preview=coalesce(?11,result_preview),updated_at=?12,
        label=coalesce(?13,label),parent_task_message_id=coalesce(?14,parent_task_message_id) WHERE id=?15",
        params![
            status,
            turn_id,
            delivered,
            result,
            rev,
            recovery,
            accepted,
            timestamp(&snap["started_at"])?,
            timestamp(&snap["settled_at"])?,
            encode(&fault)?,
            snap["result_preview"].as_str(),
            ts,
            snap["label"].as_str(),
            snap["parent_task_message_id"].as_str(),
            id
        ],
    )?;
    let run = by_id(c, "delegation_runs", &id)?;
    if is_run_execution_terminal(status) {
        if let Some(aid) = run["assignment_id"].as_str() {
            try_finalize_retiring_assignment(c, aid, ts)?;
        }
        if run["delivery_status"] == "failed" {
            project_native_result_event_in_tx(c, &id, None, None, None, true)?;
        }
    }
    Ok(Some(run))
}

impl Store {
    pub fn upsert_delegation_snapshot(&self, snap: &Value) -> Result<Option<Value>, String> {
        self.tx(|c| observe(c, snap, None))
    }
    pub fn recover_delegation_from_association(
        &self,
        host_id: &str,
        host_incarnation: &str,
        assoc: &Value,
        recovery_source: &str,
        result_message_id: Option<&str>,
    ) -> Result<Option<Value>, String> {
        self.tx(|c| {
            text(recovery_source, "recovery_source", 512)?;
            let term = &assoc["terminal"];
            let status = match s(term, "kind") {
                "executed" if matches!(s(term, "outcome"), "completed" | "cancelled" | "failed") => s(term, "outcome"),
                "not_executed" => "not_executed",
                _ if term.is_null() => "unknown",
                _ => return Err("invalid delegation terminal".into()),
            };
            let delivery = if result_message_id.is_some() { "accepted" } else { "unknown" };
            let snap = json!({
                "host_id": host_id, "host_incarnation": host_incarnation,
                "task_message_id": assoc["task_message_id"], "parent_task_message_id": assoc["parent_task_message_id"],
                "caller": assoc["parent"], "target": assoc["child"], "origin": assoc["origin"],
                "label": assoc["name"], "fault": term["fault"],
                "execution": {"status":status, "turn_id":term["turn_id"]},
                "delivery": {"status":delivery, "message_id":result_message_id}
            });
            observe(c, &snap, Some(recovery_source))
        })
    }
    pub fn mark_run_unknown(&self, run_id: &str, reason: &str) -> Result<bool, String> {
        self.tx(|c| {
            let ts = now();
            let changed = one(c,
                "UPDATE delegation_runs SET execution_status=CASE WHEN execution_status IN ('queued','running') THEN 'unknown' ELSE execution_status END,
            delivery_status=CASE WHEN delivery_status='pending' THEN 'unknown' ELSE delivery_status END,
            fault_json=?,updated_at=? WHERE id=? AND (execution_status IN ('queued','running') OR delivery_status='pending') RETURNING assignment_id",
                params![json!({"reason":reason}).to_string(), ts, run_id],
            )?;
            if let Some(aid) = changed["assignment_id"].as_str() {
                try_finalize_retiring_assignment(c, aid, ts)?;
            }
            Ok(!changed.is_null())
        })
    }
    pub fn list_unsettled_runs(
        &self,
        host_id: &str,
        host_incarnation: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| {
            rows(
                c,
                &format!("SELECT * FROM delegation_runs WHERE host_id=?1 AND (?2 IS NULL OR host_incarnation=?2) AND NOT {SETTLED_RUN_SQL} ORDER BY rowid"),
                params![host_id, host_incarnation],
            )
        })
    }
    pub fn get_run(&self, run_id: &str) -> Result<Value, String> {
        self.read(|c| by_id(c, "delegation_runs", run_id))
    }
    pub fn get_run_by_task_message(
        &self,
        host_id: &str,
        host_incarnation: &str,
        task_message_id: &str,
    ) -> Result<Value, String> {
        self.read(|c| run_by_message(c, host_id, host_incarnation, task_message_id))
    }
    pub fn list_runs_for_assignment(&self, assignment_id: &str) -> Result<Vec<Value>, String> {
        self.read(|c| {
            rows(
                c,
                "SELECT * FROM delegation_runs WHERE assignment_id=? ORDER BY dispatch_seq DESC",
                [assignment_id],
            )
        })
    }
    pub fn find_helper_run_by_session(&self, session_id: &str) -> Result<Value, String> {
        self.read(|c| one(c, "SELECT * FROM delegation_runs WHERE kind='helper' AND target_session_id=? AND dismissed=0 ORDER BY rowid DESC LIMIT 1", [session_id]))
    }
    pub fn dismiss_helper(&self, session_id: &str) -> Result<bool, String> {
        self.tx(|c| Ok(c.execute("UPDATE delegation_runs SET dismissed=1,updated_at=? WHERE target_session_id=? AND kind='helper' AND dismissed=0", params![now(), session_id])? > 0))
    }
}

fn public(mut row: Value) -> Value {
    if let Some(obj) = row.as_object_mut() {
        for key in ["claim_session", "claim_turn", "call_id"] {
            obj.remove(key);
        }
    }
    row
}

fn pending_count(c: &Connection) -> Db<i64> {
    Ok(c.query_row(
        "SELECT count(*) FROM chat_messages WHERE state='pending' AND direction!='reply'",
        [],
        |r| r.get(0),
    )?)
}

fn finish(c: &Connection, sid: &str, tid: &str, mid: &str) -> Db<Value> {
    let mut row = by_id(c, "chat_messages", mid)?;
    if row["direction"] == "reply" || !claimed_owned(&row, sid, tid) {
        return Err("input is not owned by this Router turn".into());
    }
    if row["direction"] == "user"
        && !c.query_row("SELECT EXISTS(SELECT 1 FROM chat_messages WHERE direction='reply' AND reply_to=? AND claim_session=? AND claim_turn=?)", [mid, sid, tid], |r| r.get::<_, bool>(0))?
    {
        return Err("user input requires a durable public reply before finish".into());
    }
    c.execute("UPDATE chat_messages SET state='handled' WHERE id=?", [mid])?;
    row["state"] = json!("handled");
    let mut row = public(row);
    row["remaining_pending"] = json!(pending_count(c)?);
    Ok(row)
}

fn canonical_id(groups: &[ThreadSummaryRow], id: &str) -> String {
    let id = normalize_meta_thread_id(id);
    if let Some(request) = id.strip_prefix("adhoc:")
        && let Some(group) = groups
            .iter()
            .find(|g| g.request_ids.iter().any(|r| r == request))
    {
        return group.id.clone();
    }
    id
}

fn input_thread(
    c: &Connection,
    mid: &str,
    body: &str,
    requested: Option<&str>,
    parent: Option<&str>,
) -> Db<String> {
    let requested = requested.map(str::trim).filter(|id| !id.is_empty());
    let prefix = body
        .trim_start()
        .strip_prefix("[Project:")
        .and_then(|s| s.split_once(']'))
        .map(|(p, _)| p.split_once('|').map_or(p, |(scope, _)| scope))
        .map(validate_project_scope)
        .transpose()?;
    let groups = if parent.is_some() || requested.is_some_and(|id| id.starts_with("adhoc:")) {
        projection::thread_summaries(c)?
    } else {
        Vec::new()
    };
    let mut thread = requested.map(|id| canonical_id(&groups, id));
    if let Some(pid) = parent {
        let p = by_id(c, "chat_messages", pid)?;
        let request = match s(&p, "direction") {
            "user" => pid,
            "reply" => s(&p, "reply_to"),
            _ => return Err("only public messages may be quoted".into()),
        };
        let inherited = groups
            .iter()
            .find(|g| g.request_ids.iter().any(|id| id == request))
            .ok_or("cannot resolve quoted message thread")?;
        if thread.as_ref().is_some_and(|id| id != &inherited.id) {
            return Err("quoted message belongs to a different thread".into());
        }
        thread = Some(inherited.id.clone());
    }
    if let Some(scope) = prefix {
        let project = format!("project:{scope}");
        if thread.as_ref().is_some_and(|id| id != &project) {
            return Err("project prefix conflicts with thread".into());
        }
        thread = Some(project);
    }
    let id = thread.unwrap_or_else(|| format!("adhoc:{mid}"));
    if let Some(scope) = id.strip_prefix("project:") {
        validate_project_scope(scope)?;
    } else if let Some(root) = id.strip_prefix("adhoc:") {
        text(root, "thread_id", MAX_SCOPE_BYTES)?;
    } else {
        return Err("invalid thread_id".into());
    }
    Ok(id)
}

impl Store {
    pub fn submit_in_thread_reply(
        &self,
        message_id: &str,
        body: &str,
        thread_id: Option<&str>,
        reply_to: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let mid = uuid(message_id)?;
            text(body, "text", 32768)?;
            let thread = input_thread(c, &mid, body, thread_id, reply_to)?;
            let old = one(c, "SELECT * FROM chat_messages WHERE id=?", [&mid])?;
            if !old.is_null() {
                if old["direction"] != "user"
                    || old["text"] != body
                    || old["reply_to"].as_str() != reply_to
                    || (old["thread_id"] != thread
                        && canonical_id(&projection::thread_summaries(c)?, s(&old, "thread_id"))
                            != thread)
                {
                    return Err("message id already used with different input".into());
                }
                return Ok(public(old));
            }
            c.execute("INSERT INTO chat_messages(id,direction,text,reply_to,thread_id,kind,created_at,state,user_seq)
                SELECT ?,'user',?,?,?,'input',?,'pending',coalesce(max(user_seq),0)+1 FROM chat_messages", params![mid, body, reply_to, thread, now()])?;
            Ok(public(by_id(c, "chat_messages", &mid)?))
        })
    }

    pub fn project_native_result_event(
        &self,
        run_id: &str,
        host_result_message_id: Option<&str>,
        result_text: Option<&str>,
        bound_turn_id: Option<&str>,
        wake_needed: bool,
    ) -> Result<Option<Value>, String> {
        self.tx(|c| {
            project_native_result_event_in_tx(
                c,
                run_id,
                host_result_message_id,
                result_text,
                bound_turn_id,
                wake_needed,
            )
        })
    }
}

fn project_native_result_event_in_tx(
    c: &Connection,
    run_id: &str,
    host_result_message_id: Option<&str>,
    result_text: Option<&str>,
    bound_turn_id: Option<&str>,
    wake_needed: bool,
) -> Db<Option<Value>> {
    let run = by_id(c, "delegation_runs", run_id)?;
    let result = run["result_message_id"].as_str();
    if result
        .zip(host_result_message_id)
        .is_some_and(|(a, b)| a != b)
    {
        return Err("native result message mismatch".into());
    }
    let result = host_result_message_id.or(result);
    let old = one(
        c,
        "SELECT * FROM chat_messages WHERE direction='report' AND run_id=?",
        [run_id],
    )?;
    if !old.is_null() {
        if old["host_result_message_id"]
            .as_str()
            .zip(result)
            .is_some_and(|(a, b)| a != b)
        {
            return Err("conflicting result event identity".into());
        }
        if (old["bound_turn_id"].is_null() && bound_turn_id.is_some())
            || (wake_needed && old["state"] == "pending" && old["wake_needed"] == 0)
            || (old["host_result_message_id"].is_null() && result.is_some())
        {
            let updated = one(
                c,
                "UPDATE chat_messages SET bound_turn_id=coalesce(bound_turn_id,?),
                 wake_needed=CASE WHEN ? AND state='pending' THEN 1 ELSE wake_needed END,
                 host_result_message_id=coalesce(host_result_message_id,?) WHERE id=? RETURNING *",
                params![bound_turn_id, wake_needed, result, s(&old, "id")],
            )?;
            return Ok(Some(public(updated)));
        }
        return Ok(Some(public(old)));
    }
    let execution = s(&run, "execution_status");
    if run["dismissed"] == true || !is_run_execution_terminal(execution) {
        return Ok(None);
    }
    let mid = s(&run, "source_user_message_id");
    let user = one(
        c,
        "SELECT thread_id FROM chat_messages WHERE direction='user' AND id=?1 AND NOT EXISTS(SELECT 1 FROM pruned_requests WHERE request_id=?1)",
        [mid],
    )?;
    if user.is_null() {
        return Ok(None);
    }
    let native = result_text
        .or(run["result_preview"].as_str())
        .map(helper_result_body)
        .filter(|s| !s.is_empty());
    let (kind, rid, body) = if run["kind"] == "helper" {
        (
            "helper_result",
            None,
            native.unwrap_or(execution).to_owned(),
        )
    } else {
        let r = one(
            c,
            "SELECT * FROM reports WHERE run_id=? AND kind!='progress' AND NOT (kind='paused' AND waiting_for IS 'dependency') ORDER BY seq DESC LIMIT 1",
            [run_id],
        )?;
        if !r.is_null() {
            (
                "worker_report",
                Some(s(&r, "id").to_owned()),
                s(&r, "summary").to_owned(),
            )
        } else {
            if execution == "completed"
                && c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM reports WHERE run_id=?)",
                    [run_id],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Ok(None);
            }
            (
                "worker_alert",
                None,
                format!(
                    "Worker {execution} without a formal deliverable: {}",
                    native.unwrap_or_default()
                ),
            )
        }
    };
    let id = rid
        .as_ref()
        .map_or_else(|| format!("run-{run_id}"), |id| format!("report-{id}"));
    c.execute(
        "INSERT INTO chat_messages(id,direction,text,reply_to,task_id,report_id,run_id,event_kind,host_result_message_id,kind,created_at,state,thread_id,bound_turn_id,wake_needed)
         VALUES(?1,'report',?2,?3,?4,?5,?6,?7,?8,?7,?9,'pending',?10,?11,?12)",
        params![
            id,
            body,
            mid,
            run["task_id"].as_str(),
            rid,
            run_id,
            kind,
            result,
            now(),
            user["thread_id"].as_str(),
            bound_turn_id,
            wake_needed
        ],
    )?;
    Ok(Some(public(by_id(c, "chat_messages", &id)?)))
}

impl Store {
    pub fn claim_inbox(
        &self,
        ctx: &Value,
        host_id: &str,
        host_incarnation: &str,
        helper_agent: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let [sid, tid] = router_turn(c, ctx)?;
            let limit = bounded(limit, 16)?;
            if c.query_row("SELECT EXISTS(SELECT 1 FROM chat_messages WHERE state='claimed' AND (claim_session IS NOT ? OR claim_turn IS NOT ?))", [sid, tid], |r| r.get::<_, bool>(0))? {
                return Err("previous Router claim not resolved".into());
            }
            c.execute("UPDATE chat_messages SET state='claimed',claim_session=?,claim_turn=?,wake_needed=0 WHERE seq IN
                (SELECT seq FROM chat_messages WHERE state='pending' AND direction!='reply' ORDER BY seq LIMIT ?)", params![sid, tid, limit])?;
            let mut items = rows(c, "SELECT m.*,coalesce(d.assignment_id,p.assignment_id) assignment_id,d.clarified_report_id,
                d.task_message_id,d.target_session_id,d.execution_status,d.delivery_status,r.kind report_kind,r.waiting_for,r.next_step
                FROM chat_messages m LEFT JOIN delegation_runs d ON d.id=m.run_id LEFT JOIN reports p ON p.id=d.clarified_report_id
                LEFT JOIN reports r ON r.id=m.report_id WHERE m.state='claimed' AND m.claim_session=? AND m.claim_turn=? ORDER BY m.seq", [sid, tid])?;
            for row in &mut items {
                *row = public(row.take());
                row["message_id"] = row["id"].clone();
                let user = row["direction"] == "user";
                let mid = s(row, if user { "id" } else { "reply_to" }).to_owned();
                row["source_user_message_id"] = json!(mid);
                if user {
                    let replies = rows(c, "SELECT id,kind,substr(text,1,120) preview,created_at FROM chat_messages
                        WHERE direction='reply' AND reply_to=? ORDER BY seq", [&mid])?;
                    let dispatches = rows(c, "SELECT id run_id,kind,task_id,target_session_id,execution_status FROM delegation_runs
                        WHERE source_user_message_id=? ORDER BY rowid", [&mid])?;
                    if !replies.is_empty() || !dispatches.is_empty() {
                        row["prior_replies"] = Value::Array(replies);
                        row["existing_dispatches"] = Value::Array(dispatches);
                    }
                }
                if user && let Some(pid) = row["reply_to"].as_str() {
                    let q = by_id(c, "chat_messages", pid)?;
                    row["quoted"] = json!({
                        "id": pid, "direction": q["direction"], "kind": q["kind"],
                        "preview": preview(&q["text"]), "thread_id": q["thread_id"]
                    });
                }
                if row["kind"] == "helper_result" && s(row, "text").chars().count() > 400 {
                    row["text"] = json!(truncate_chars(s(row, "text"), 400));
                    row["full_in_native_delegation_result"] = json!(true);
                }
                if let Some(agent) = helper_agent {
                    let paused = if row["report_kind"] == "paused"
                        && !eligible_pause(c, sid, tid, s(row, "report_id"), None)?.is_null()
                    { row["report_id"].as_str() } else { None };
                    if user || paused.is_some() {
                        let intent = helper_intent(c, host_id, host_incarnation, ctx, agent, &mid, paused, None)?;
                        row["helper_alias"] = intent["helper_alias"].clone();
                        row["helper_agent_id"] = json!(agent);
                    }
                }
            }
            Ok(json!({
                "items": items, "active_assignments": tasks::active_assignments(c, None, 100)?,
                "worker_sessions": tasks::roster(c, None, false)?, "remaining_pending": pending_count(c)?
            }))
        })
    }

    pub fn finish_inbox(&self, ctx: &Value, message_id: &str) -> Result<Value, String> {
        let args = json!(["finish", message_id]);
        self.call_tx(identity(ctx).map_err(err)?, "call", args, |c| {
            let [sid, tid] = router_turn(c, ctx)?;
            finish(c, sid, tid, message_id)
        })
    }
    pub fn inbox_status(&self, ctx: &Value) -> Result<Value, String> {
        self.read(|db| {
            let c = db.unchecked_transaction()?;
            let [sid, tid] = router_turn(&c, ctx)?;
            let items = rows(&c, "SELECT id,seq,direction,kind,task_id,report_id,run_id FROM chat_messages WHERE state='claimed' AND claim_session=? AND claim_turn=? ORDER BY seq", [sid, tid])?;
            Ok(json!({"claimed":items.len(),"items":items,"remaining_pending":pending_count(&c)?}))
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn reply_chat(
        &self,
        ctx: &Value,
        reply_to: &str,
        body: &str,
        kind: &str,
        task_id: Option<&str>,
        report_id: Option<&str>,
        reply_id: Option<&str>,
        finish_input: bool,
    ) -> Result<Value, String> {
        let keys = identity(ctx).map_err(err)?;
        let [sid, tid, cid] = keys;
        let args = json!([
            "reply",
            reply_to,
            body,
            kind,
            task_id,
            report_id,
            reply_id,
            finish_input
        ]);
        self.call_tx(keys, "call", args, |c| {
            router_turn(c, ctx)?;
            text(body, "text", 32768)?;
            if !REPLY_KINDS.contains(&kind) {
                return Err("invalid reply kind".into());
            }
            let mut authority = by_id(c, "chat_messages", reply_to)?;
            if authority["direction"] == "user"
                && claimed_owned(&authority, sid, tid)
                && let Some(rid) = report_id
            {
                authority = required(one(c, "SELECT * FROM chat_messages WHERE direction='report' AND report_id=? AND reply_to=?", [rid, reply_to])?, "matching report event")?;
            }
            if authority["direction"] == "reply" || !claimed_owned(&authority, sid, tid) {
                return Err("reply target is not an input owned by this Router turn".into());
            }
            let visible = if authority["direction"] == "report" {
                if authority["report_id"].as_str() != report_id
                    || authority["task_id"].as_str() != task_id
                {
                    return Err("report reply relation mismatch".into());
                }
                s(&authority, "reply_to")
            } else {
                if let Some(id) = task_id {
                    task_row(c, id)?;
                }
                reply_to
            };
            let id = match reply_id {
                Some(id) => uuid(id)?,
                None => random_hex::<16>()?,
            };
            let n = c.execute(
                "INSERT INTO chat_messages(id,direction,text,reply_to,task_id,report_id,run_id,event_kind,kind,created_at,state,claim_session,claim_turn,call_id,thread_id)
                VALUES(?,'reply',?,?,?,?,?,?,?,?,'handled',?,?,?,?) ON CONFLICT(id) DO NOTHING",
                params![
                    id,
                    body,
                    visible,
                    task_id,
                    report_id,
                    authority["run_id"].as_str(),
                    authority["event_kind"].as_str(),
                    kind,
                    now(),
                    sid,
                    tid,
                    cid,
                    authority["thread_id"].as_str()
                ],
            )?;
            let mut row = public(by_id(c, "chat_messages", &id)?);
            if n == 0 {
                if row["direction"] != "reply"
                    || row["text"] != body
                    || row["reply_to"] != visible
                    || row["kind"] != kind
                    || row["task_id"].as_str() != task_id
                    || row["report_id"].as_str() != report_id
                    || row["run_id"] != authority["run_id"]
                    || row["event_kind"] != authority["event_kind"]
                {
                    return Err("reply id reused with different arguments".into());
                }
                row = dupe(row);
            }
            if finish_input {
                let receipt = finish(c, sid, tid, s(&authority, "id"))?;
                row["finished"] = json!(true);
                row["remaining_pending"] = receipt["remaining_pending"].clone();
            }
            Ok(row)
        })
    }

    pub fn release_abandoned_claims(
        &self,
        router_session_id: &str,
        active_turn_id: Option<&str>,
    ) -> Result<usize, String> {
        self.tx(|c| {
            expire_prepared(c, router_session_id, active_turn_id, true)?;
            // A public ACK does not finish an input. A native result can also
            // outlive its bound Router turn without ever having been claimed.
            let released = c.execute("UPDATE chat_messages SET state='pending',claim_session=NULL,claim_turn=NULL,
                wake_needed=(direction='report') WHERE state='claimed' AND claim_session=? AND claim_turn IS NOT ?",
                params![router_session_id, active_turn_id])?;
            c.execute("UPDATE chat_messages SET wake_needed=1 WHERE direction='report' AND state='pending'
                AND wake_needed=0 AND bound_turn_id IS NOT NULL AND bound_turn_id IS NOT ?
                AND EXISTS(SELECT 1 FROM delegation_runs d WHERE d.id=chat_messages.run_id AND d.router_session_id=?)",
                params![active_turn_id, router_session_id])?;
            Ok(released)
        })
    }
    pub fn pending_user_wake(&self) -> Result<Option<Value>, String> {
        self.read(|c| {
            let row = one(c, "SELECT * FROM chat_messages WHERE state='pending' AND (direction='user' OR (direction='report' AND wake_needed=1)) ORDER BY seq LIMIT 1", [])?;
            Ok((!row.is_null()).then(|| public(row)))
        })
    }

    pub fn status(&self) -> Result<Value, String> {
        self.read(|db| {
            let c = db.unchecked_transaction()?;
            let mut counts = one(&c, "SELECT count(*) FILTER(WHERE state='pending') pending,count(*) FILTER(WHERE state='claimed') claimed,
                count(*) FILTER(WHERE state='handled') handled,count(*) FILTER(WHERE state='unknown') unknown,
                count(*) FILTER(WHERE state='unknown' AND direction='user') user_unknown,count(*) FILTER(WHERE state='unknown' AND direction='report') internal_unknown,
                (SELECT coalesce(max(seq),0) FROM chat_messages WHERE direction!='report') latest_seq FROM chat_messages WHERE direction!='reply'", [])?;
            for (key, users, limit) in [
                ("unknown_items", false, 16),
                ("user_unknown_items", true, 50),
            ] {
                let mut items = rows(&c, "SELECT m.seq,m.user_seq,m.id,m.direction,m.kind,m.task_id,m.report_id,m.run_id,m.text,m.created_at,
                    EXISTS(SELECT 1 FROM chat_messages r WHERE r.direction='reply' AND (r.reply_to=m.id OR r.run_id=m.run_id)) has_reply
                    FROM chat_messages m WHERE m.state='unknown' AND m.direction!='reply' AND (NOT ? OR m.direction='user') ORDER BY m.seq DESC LIMIT ?", params![users, limit])?;
                for row in &mut items {
                    row["preview"] = json!(preview(&row["text"]));
                    row.as_object_mut().unwrap().remove("text");
                }
                counts[key] = Value::Array(items);
            }
            Ok(counts)
        })
    }
}

fn thread_meta(c: &Connection, raw: &str) -> Db<String> {
    text(raw, "thread_id", MAX_SCOPE_BYTES + 8)?;
    let groups = projection::thread_summaries(c)?;
    let id = canonical_id(&groups, raw);
    let group = groups
        .iter()
        .find(|g| g.id == id)
        .ok_or("thread not found")?;
    c.execute(
        "INSERT INTO thread_meta(thread_id,pinned,custom_title,archived_at,updated_at) VALUES(?,?,?,?,?) ON CONFLICT(thread_id) DO NOTHING",
        params![
            id,
            group.pinned,
            group.custom_title,
            group.archived_at,
            now()
        ],
    )?;
    Ok(id)
}

impl Store {
    pub fn pin_thread(&self, thread_id: &str, pinned: bool) -> Result<bool, String> {
        self.tx(|c| {
            let id = thread_meta(c, thread_id)?;
            c.execute(
                "UPDATE thread_meta SET pinned=?,expires_at=NULL,updated_at=? WHERE thread_id=?",
                params![pinned, now(), id],
            )?;
            Ok(pinned)
        })
    }
    pub fn archive_thread(&self, thread_id: &str, archived: bool) -> Result<bool, String> {
        self.tx(|c| {
            let id = thread_meta(c, thread_id)?;
            let ts = now();
            c.execute("UPDATE thread_meta SET archived_at=?,expires_at=NULL,updated_at=? WHERE thread_id=?", params![archived.then_some(ts), ts, id])?;
            Ok(archived)
        })
    }
    pub fn rename_thread(&self, thread_id: &str, title: Option<&str>) -> Result<Value, String> {
        self.tx(|c| {
            let title = normalize_identity_field(title, "custom_title", 160)?;
            let id = thread_meta(c, thread_id)?;
            let mut row = one(
                c,
                "UPDATE thread_meta SET custom_title=?,updated_at=? WHERE thread_id=? RETURNING *",
                params![title, now(), id],
            )?;
            row["source"] = ui_operator_source("rename_thread");
            Ok(row)
        })
    }
    pub fn promote_thread(&self, thread_id: &str, scope: &str) -> Result<Value, String> {
        self.tx(|c| {
            let scope = validate_project_scope(scope)?;
            let target = format!("project:{scope}");
            let groups = projection::thread_summaries(c)?;
            let id = canonical_id(&groups, thread_id);
            let source = groups
                .iter()
                .find(|g| g.id == id)
                .ok_or("thread not found")?;
            if source.scope.as_deref().is_some_and(|s| s != scope) {
                return Err("thread already belongs to another project".into());
            }
            let ts = now();
            let dest = groups.iter().find(|g| g.id == target);
            let pinned = source.pinned || dest.is_some_and(|g| g.pinned);
            let title = dest
                .and_then(|g| g.custom_title.as_deref())
                .or(source.custom_title.as_deref());
            let requests: Vec<_> = groups
                .iter()
                .filter(|g| g.id == id || g.id == target)
                .flat_map(|g| &g.request_ids)
                .collect();
            let requests = serde_json::to_string(&requests)?;
            c.execute("INSERT INTO thread_bindings(request_id,project_scope,updated_at) SELECT value,?1,?2 FROM json_each(?3) WHERE true
                ON CONFLICT(request_id) DO UPDATE SET project_scope=excluded.project_scope,updated_at=excluded.updated_at", params![scope, ts, requests])?;
            c.execute("UPDATE triggers SET thread_id=?1,updated_at=?2 WHERE thread_id=?3 OR thread_id IN
                (SELECT thread_id FROM chat_messages WHERE id IN (SELECT value FROM json_each(?4)))", params![target, ts, id, requests])?;
            let row = one(c, "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,custom_title,updated_at)
                VALUES(?1,?2,?3,(SELECT context_summary FROM thread_meta WHERE thread_id=?4),?5,?6)
                ON CONFLICT(thread_id) DO UPDATE SET pinned=excluded.pinned,promoted_scope=excluded.promoted_scope,
                context_summary=coalesce(thread_meta.context_summary,excluded.context_summary),custom_title=excluded.custom_title,
                archived_at=NULL,expires_at=NULL,updated_at=excluded.updated_at RETURNING *", params![target, pinned, scope, id, title, ts])?;
            c.execute("DELETE FROM thread_meta WHERE thread_id!=?1 AND (thread_id=?2 OR thread_id IN (SELECT thread_id FROM chat_messages WHERE id IN (SELECT value FROM json_each(?3))))", params![target, id, requests])?;
            Ok(row)
        })
    }

    pub fn prune_expired_adhoc(&self, now_ms: i64, ttl_ms: i64) -> Result<usize, String> {
        if ttl_ms <= 0 {
            return Ok(0);
        }
        self.tx(|c| {
            let mut changed = 0;
            for group in projection::thread_summaries(c)? {
                if group.kind != ThreadKind::Adhoc
                    || group.pinned
                    || group.active
                    || group.needs_you
                    || now_ms.saturating_sub(group.archived_at.unwrap_or(group.updated_at)) < ttl_ms
                {
                    continue;
                }
                let reqs = serde_json::to_string(&group.request_ids)?;
                if c.query_row("SELECT EXISTS(SELECT 1 FROM triggers WHERE enabled=1 AND kind!='manual' AND thread_id=?1)
                    OR EXISTS(SELECT 1 FROM chat_messages WHERE direction='report' AND reply_to IN (SELECT value FROM json_each(?2)) AND state!='handled')
                    OR EXISTS(SELECT 1 FROM pending_agent_intents WHERE source_user_message_id IN (SELECT value FROM json_each(?2)) AND state IN ('prepared','gate_bound','unknown'))", params![group.id, reqs], |r| r.get::<_, bool>(0))? {
                    continue;
                }
                if group.archived_at.is_some() {
                    c.execute("INSERT OR IGNORE INTO pruned_requests(request_id,pruned_at) SELECT value,? FROM json_each(?)", params![now_ms, reqs])?;
                    c.execute("UPDATE delegation_runs SET dismissed=1 WHERE kind='helper' AND source_user_message_id IN (SELECT value FROM json_each(?))", [&reqs])?;
                    c.execute("DELETE FROM thread_meta WHERE thread_id=?", [&group.id])?;
                } else {
                    c.execute(
                        "INSERT INTO thread_meta(thread_id,archived_at,expires_at,updated_at) VALUES(?1,?2,?3,?2)
                        ON CONFLICT(thread_id) DO UPDATE SET archived_at=?2,expires_at=?3,updated_at=?2",
                        params![group.id, now_ms, now_ms.saturating_add(ttl_ms)],
                    )?;
                }
                changed += 1;
            }
            Ok(changed)
        })
    }
}
