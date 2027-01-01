use super::*;
pub(super) fn send(c: Db<'_>, p: &Value) -> Result<Value> {
    fields(
        p,
        "operation_id message_id text thread_id reply_to item_id task_id",
    )?;
    let eid = s(p, "message_id")?;
    ensure!(eid.len() <= 128, "invalid message_id");
    let text = s(p, "text")?;
    let op = s(p, "operation_id")?;
    let thread = opt(p, "thread_id").unwrap_or(MAIN_THREAD);
    ensure!(thread == MAIN_THREAD, "unknown chat thread");
    receipt(c, &key(&["client", op]), p, Some(op), || {
        if let Some(r) = opt(p, "reply_to") {
            one(
                c,
                "SELECT id FROM events WHERE id=? AND thread_id=? AND direction!='internal'",
                params![r, thread],
            )?;
        }
        if let Some(i) = opt(p, "item_id") {
            one(c, "SELECT id FROM event_items WHERE id=?", [i])?;
        }
        c.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,reply_to,task_id,item_id,state) VALUES(?1,?2,'user','user',?3,'owner','main_chat',?4,?5,?6,?7,'pending')",params![eid,thread,text,now_ms(),opt(p,"reply_to"),opt(p,"task_id"),opt(p,"item_id")])?;
        lookup_existing(c, eid)
    })
}
pub(super) fn inbox(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    router(ctx)?;
    match s(p, "action")? {
        "claim" => {
            fields(p, "action limit")?;
            let limit = p["limit"].as_i64().unwrap_or(1);
            ensure!((1..=4).contains(&limit), "claim limit 1..4");
            let existing = jsonrows(
                c,
                "SELECT * FROM events WHERE state='claimed' AND consumer='router' AND deleted=0 AND claim_host=?1 AND claim_session=?2 AND claim_turn=?3 ORDER BY seq LIMIT ?4",
                params![ctx.host_incarnation, ctx.session_id, ctx.turn_id, limit],
            )?;
            let mut picked = Vec::new();
            for mut v in existing {
                if refresh_trigger(c, &mut v)? {
                    picked.push(v);
                }
            }
            if picked.is_empty() {
                // Related P1 must precede an unpresented P2 result. Preserve the
                // existing same-task ordering for all other work and P1/P2 fairness.
                let link = dispatch::LINKED_FOLLOWUP;
                let sql=format!("SELECT * FROM events e WHERE state='pending' AND priority IN(1,2) AND e.consumer='router' AND e.deleted=0
                    AND (task_id IS NULL OR NOT EXISTS(SELECT 1 FROM events earlier WHERE earlier.task_id=e.task_id AND earlier.seq<e.seq AND earlier.state IN('pending','claimed') AND earlier.priority IN(1,2) AND earlier.consumer='router' AND earlier.deleted=0 AND NOT (e.direction='user' AND earlier.kind='trigger_result')))
                    AND NOT (e.kind='trigger_result' AND EXISTS(SELECT 1 FROM executions x JOIN events o ON o.id=x.origin_event_id JOIN events u INDEXED BY events_pending ON u.state IN('pending','claimed') LEFT JOIN events anchor ON anchor.id=u.reply_to WHERE x.id=e.execution_id AND u.deleted=0 AND {link}))
                    ORDER BY CASE WHEN (SELECT p1_count FROM queue_state)>=3 THEN -priority ELSE priority END,seq LIMIT 1");
                // Sweep a bounded number of obsolete rows without returning
                // their former report bodies to the model.
                for _ in 0..(limit + 16) {
                    if picked.len() >= limit as usize {
                        break;
                    }
                    let Some(mut rec) = jsonrows(c, &sql, [])?.pop() else {
                        break;
                    };
                    if !refresh_trigger(c, &mut rec)? {
                        continue;
                    }
                    let eid = s(&rec, "id")?;
                    c.execute("UPDATE events SET state='claimed',claim_host=?,claim_session=?,claim_turn=? WHERE id=? AND state='pending'",params![ctx.host_incarnation,ctx.session_id,ctx.turn_id,eid])?;
                    c.execute("UPDATE queue_state SET p1_count=CASE WHEN ?=1 THEN min(3,p1_count+1) ELSE 0 END",[n(&rec,"priority")?])?;
                    picked.push(rec);
                }
            }
            let mut items = Vec::new();
            for v in picked {
                let eid = s(&v, "id")?;
                items.push(json!({"event_id":eid,"kind":v["kind"],"text":v["text"],"reply_to":v["reply_to"],"task_id":v["task_id"],"payload":serde_json::from_str::<Value>(s(&v,"payload")?)?,"items":jsonrows(c,"SELECT id AS item_id,intent,label,target_task_id,project_id FROM event_items WHERE event_id=? ORDER BY ordinal",[eid])?,"replies":jsonrows(c,"SELECT id,kind,item_id FROM events WHERE reply_to=? AND direction='reply' ORDER BY seq",[eid])?,"dispatches":jsonrows(c,"SELECT id AS execution_id,item_id,dispatch_status FROM executions WHERE origin_event_id=?",[eid])?}));
            }
            Ok(json!({"items":items}))
        }
        "plan" => {
            fields(p, "action event_id items")?;
            let eid = s(p, "event_id")?;
            claimed(c, ctx, eid)?;
            let rows = p["items"]
                .as_array()
                .ok_or_else(|| anyhow!("items required"))?;
            ensure!(!rows.is_empty() && rows.len() <= 32, "1..32 items required");
            stable(c, &key(&["plan", eid]), p, || {
                let mut ids = Vec::new();
                for (ordinal, i) in rows.iter().enumerate() {
                    fields(
                        i,
                        "intent label target_task_id project_id scope relevant_scope",
                    )?;
                    let intent = s(i, "intent")?;
                    enum_in(intent, "direct lookup helper task change question ignore")?;
                    let iid = id();
                    c.execute(
                        "INSERT INTO event_items VALUES(?,?,?,?,?,?,?,?)",
                        params![
                            iid,
                            eid,
                            ordinal as i64,
                            intent,
                            s(i, "label")?,
                            opt(i, "target_task_id"),
                            opt(i, "project_id"),
                            opt(i, "relevant_scope").or_else(|| opt(i, "scope"))
                        ],
                    )?;
                    ids.push(json!({"item_id":iid,"ordinal":ordinal}));
                }
                Ok(json!({"items":ids}))
            })
        }
        "finish" => {
            fields(p, "action event_id")?;
            let eid = s(p, "event_id")?;
            let e = one(c, "SELECT * FROM events WHERE id=? AND deleted=0", [eid])?;
            if e["kind"] == "trigger_result"
                && e["state"] == "handled"
                && e["claim_host"] == ctx.host_incarnation
                && e["claim_session"] == ctx.session_id
                && e["claim_turn"] == ctx.turn_id
            {
                return Ok(json!({"event_id":eid,"state":"handled"}));
            }
            claimed(c, ctx, eid)?;
            finish(c, eid)
        }
        "resolve_question" => {
            fields(
                p,
                "action question_event_id response_event_id expected_task_revision",
            )?;
            let answer = s(p, "response_event_id")?;
            let e = claimed(c, ctx, answer)?;
            let q = s(p, "question_event_id")?;
            ensure!(
                e["direction"] == "user" && e["reply_to"] == q,
                "explicit matching question reply required"
            );
            resolve(c, q, answer, p["expected_task_revision"].as_i64())
        }
        _ => bail!("unknown inbox action"),
    }
}
fn handle_obsolete(c: Db<'_>, eid: &str) -> Result<()> {
    c.execute(
        "UPDATE events SET state='handled' WHERE id=? AND state IN ('pending','claimed')",
        [eid],
    )?;
    Ok(())
}
fn requeue_result(c: Db<'_>, eid: &str) -> Result<()> {
    c.execute("UPDATE events SET state='pending',claim_host=NULL,claim_session=NULL,claim_turn=NULL WHERE id=? AND kind='trigger_result' AND state='claimed'",[eid])?;
    Ok(())
}
fn refresh_trigger(c: Db<'_>, e: &mut Value) -> Result<bool> {
    let eid = s(e, "id")?.to_owned();
    if !automation_current(c, e)? {
        handle_obsolete(c, &eid)?;
        return Ok(false);
    }
    if e["kind"] != "trigger_result" {
        return Ok(true);
    }
    let Some(x) = result::live_trigger(c, e)? else {
        handle_obsolete(c, &eid)?;
        return Ok(false);
    };
    if dispatch::pending_followup(c, s(&x, "id")?)? {
        requeue_result(c, &eid)?;
        return Ok(false);
    }
    let p = result::trigger_payload(c, &x)?;
    let payload = p.to_string();
    c.execute("UPDATE events SET payload=?,report_id=?,text='执行结果待检查，请按实际来源与报告核对后处理' WHERE id=?",params![payload,opt(&p,"report_id"),eid])?;
    e["payload"] = json!(payload);
    e["report_id"] = p["report_id"].clone();
    e["text"] = json!("执行结果待检查，请按实际来源与报告核对后处理");
    Ok(true)
}
fn finish(c: Db<'_>, eid: &str) -> Result<Value> {
    let mut e = one(c, "SELECT * FROM events WHERE id=?", [eid])?;
    if e["kind"] == "trigger_result" && !refresh_trigger(c, &mut e)? {
        let row = one(c, "SELECT state FROM events WHERE id=?", [eid])?;
        return Ok(json!({"event_id":eid,"state":row["state"],"published":false}));
    }

    let unhandled:i64=c.query_row("SELECT count(*) FROM event_items i WHERE event_id=?1 AND intent!='ignore' AND NOT EXISTS(SELECT 1 FROM events e WHERE e.reply_to=?1 AND e.item_id=i.id AND e.direction='reply' AND e.kind!='ack') AND NOT EXISTS(SELECT 1 FROM task_inputs ti WHERE ti.event_id=?1 AND ti.item_id=i.id) AND NOT EXISTS(SELECT 1 FROM executions x WHERE x.origin_event_id=?1 AND x.item_id=i.id)",[eid],|r|r.get(0))?;
    ensure!(unhandled == 0, "some items have not been routed");
    let durable:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM event_items WHERE event_id=?1 UNION ALL SELECT 1 FROM events WHERE reply_to=?1 AND direction='reply' AND kind!='ack' UNION ALL SELECT 1 FROM questions WHERE resolution_event_id=?1 UNION ALL SELECT 1 FROM task_inputs WHERE event_id=?1 UNION ALL SELECT 1 FROM executions WHERE origin_event_id=?1 UNION ALL SELECT 1 FROM events e JOIN events orig ON orig.id=e.reply_to JOIN events r ON r.reply_to=orig.id AND r.direction='reply' AND r.kind!='ack' AND r.item_id IS e.item_id WHERE e.id=?1 AND e.direction='internal')",[eid],|r|r.get(0))?;
    ensure!(durable, "no persisted response or routing action");
    if e["kind"] == "schedule_notify" && schedule::current(c, &e)? {
        c.execute("UPDATE schedules SET last_checked_at=?,last_outcome='notified' WHERE (id,epoch)=(SELECT json_extract(payload,'$.schedule_id'),json_extract(payload,'$.epoch') FROM events WHERE id=?)",params![now_ms(),eid])?;
    }
    if e["kind"] == "external_notify" {
        triggers::outcome(c, eid, "notified")?;
    }
    c.execute("UPDATE events SET state='handled' WHERE id=?", [eid])?;
    Ok(json!({"event_id":eid,"state":"handled"}))
}
pub(super) fn resolve(c: Db<'_>, q: &str, answer: &str, expected: Option<i64>) -> Result<Value> {
    let n=c.execute("UPDATE questions SET state='resolved',resolution_event_id=?1 WHERE id=?2 AND state='open' AND (task_id IS NULL OR revision=?3 AND EXISTS(SELECT 1 FROM tasks t WHERE t.id=questions.task_id AND t.revision=questions.revision))",params![answer,q,expected])?;
    ensure!(n == 1, "question no longer current");
    let qrow = one(c, "SELECT task_id FROM questions WHERE id=?", [q])?;
    tasks::settle_monitoring(c, opt(&qrow, "task_id"))?;
    Ok(json!({"question_id":q,"state":"resolved","resolution_event_id":answer}))
}
pub(super) fn decide(c: Db<'_>, p: &Value) -> Result<Value> {
    fields(
        p,
        "question_id decision expected_task_revision operation_id",
    )?;
    let op = s(p, "operation_id")?;
    let q = s(p, "question_id")?;
    let decision = s(p, "decision")?;
    receipt(c, &key(&["client", op]), p, Some(op), || {
        let eid = id();
        let question = one(
            c,
            "SELECT * FROM questions WHERE id=? AND state='open'",
            [q],
        )?;
        let exact = serde_json::from_str::<Vec<String>>(s(&question, "choices")?)?
            .iter()
            .any(|v| v == decision);
        let rev = question["revision"].as_i64();
        ensure!(
            rev == p["expected_task_revision"].as_i64(),
            "question revision mismatch"
        );
        if let Some(t) = opt(&question, "task_id") {
            one(
                c,
                "SELECT id FROM tasks WHERE id=? AND revision=?",
                params![t, rev],
            )?;
        }
        let n=c.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,reply_to,item_id,task_id,state) SELECT ?1,thread_id,'user','control',?2,visibility_scope,'main_chat',?3,id,item_id,task_id,?5 FROM events WHERE id=?4 AND kind='question'",params![eid,decision,now_ms(),q,if exact{"handled"}else{"pending"}])?;
        ensure!(n == 1, "unknown question");
        if exact {
            resolve(c, q, &eid, rev)
        } else {
            Ok(json!({"question_id":q,"event_id":eid,"state":"pending"}))
        }
    })
}
// Only public assistant-message writer. Business and program paths share the same slot.
pub(super) enum CitationCheck<'a> {
    Router {
        knowledge: &'a crate::knowledge::Knowledge,
        refs: &'a Value,
    },
    Executor {
        scope: &'a str,
        refs: &'a Value,
    },
}
impl CitationCheck<'_> {
    fn refs(&self) -> &Value {
        match self {
            Self::Router { refs, .. } | Self::Executor { refs, .. } => refs,
        }
    }
    fn verify(&self, c: Db<'_>) -> Result<()> {
        match self {
            Self::Router { knowledge, refs } => knowledge.check_citations(c, refs),
            Self::Executor { scope, refs } => {
                ensure!(
                    crate::knowledge::evidence_current(c, scope, refs)?,
                    "executor evidence no longer current"
                );
                Ok(())
            }
        }
    }
}
pub(super) struct Publication<'a> {
    pub origin: &'a str,
    pub item: Option<&'a str>,
    pub kind: &'a str,
    pub target: Option<&'a str>,
    pub choices: &'a [String],
    pub text: &'a str,
    pub task: Option<&'a str>,
    pub exec: Option<&'a str>,
    pub report: Option<&'a str>,
    pub citations: Option<CitationCheck<'a>>,
}
pub(super) fn publish(c: Db<'_>, msg: Publication<'_>) -> Result<Value> {
    let Publication {
        origin,
        item: iid,
        kind,
        target,
        choices,
        text,
        task,
        exec,
        report,
        citations,
    } = msg;
    text_size(text)?;
    let source = one(c, "SELECT * FROM events WHERE id=? AND deleted=0", [origin])?;
    item(c, origin, iid)?;
    let slot = match kind {
        "answer" | "result_card" => "answer",
        "ack" => "ack",
        "question" => "question",
        _ => bail!("invalid publication kind"),
    };
    let target = if slot == "question" {
        target
            .filter(|t| !t.is_empty())
            .ok_or_else(|| anyhow!("question target required"))?
    } else {
        ""
    };
    let k = key(&["publish", origin, iid.unwrap_or(""), slot, target]);
    let mut body = json!({"text":text,"kind":kind,"task_id":task,"report_id":report,"execution_id":exec,"choices":choices});
    if let Some(ref citation) = citations {
        ensure!(kind == "answer", "only final answers can cite history");
        body["evidence_refs"] = citation.refs().clone();
    }
    receipt(c, &k, &body, None, || {
        if slot == "answer"
            && let Some(x) = exec
        {
            result::final_binding(c, x, origin, iid, task, report)?;
        }
        let payload = if let Some(ref citation) = citations {
            citation.verify(c)?;
            json!({"evidence_refs":citation.refs()})
        } else {
            json!({})
        };
        ensure!(
            (exec.is_some() && source["kind"] == "external_execute")
                || automation_current(c, &source)?,
            "obsolete automation source"
        );
        let eid = id();
        let rev = if let Some(t) = task {
            let current = one(
                c,
                "SELECT revision,status,current_execution_id FROM tasks WHERE id=?",
                [t],
            )?;
            ensure!(current["status"] != "cancelled", "task cancelled");
            if let Some(e) = exec {
                ensure!(current["current_execution_id"] == e, "execution superseded");
            }
            current["revision"].as_i64()
        } else {
            None
        };
        c.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,source_key,visibility_scope,received_at,reply_to,item_id,task_id,execution_id,report_id,state) VALUES(?,?,'reply',?,?,?,'backend','owner',?,?,?,?,?,?,'handled')",params![eid,s(&source,"thread_id")?,kind,text,payload.to_string(),now_ms(),origin,iid,task,exec,report])?;
        if slot == "question" {
            c.execute("INSERT INTO questions(id,item_id,task_id,revision,target,choices,state) VALUES(?,?,?,?,?,?,'open')",params![eid,iid,task,rev,target,serde_json::to_string(choices)?])?;
        }
        lookup_existing(c, &eid)
    })
}
pub(super) fn reply(
    c: Db<'_>,
    ctx: &CallContext,
    p: &Value,
    knowledge: Option<&crate::knowledge::Knowledge>,
) -> Result<Value> {
    fields(
        p,
        "event_id item_id kind text task_id report_id question target operation_id finish_input evidence_refs",
    )?;
    let eid = s(p, "event_id")?;
    router(ctx)?;
    // A lost tool receipt after finish may be recovered, but never create a new publication from a finished input.
    let claim = one(c, "SELECT * FROM events WHERE id=? AND deleted=0", [eid])?;
    let handled = claim["state"] == "handled";
    if !handled {
        claimed(c, ctx, eid)?;
    }
    let result_route = claim["kind"] == "trigger_result";
    if result_route && handled {
        // An obsolete result or a receipt from a separately completed fast
        // publication must not be turned into another response.
        return Ok(json!({"event_id":eid,"state":"handled","published":false}));
    }
    let origin = if result_route {
        s(&claim, "reply_to")?
    } else {
        eid
    };
    let iid = if result_route {
        let trusted = opt(&claim, "item_id");
        ensure!(
            opt(p, "item_id").is_none_or(|v| Some(v) == trusted),
            "item differs from result origin"
        );
        trusted
    } else {
        opt(p, "item_id")
    };
    let task = if result_route {
        let trusted = opt(&claim, "task_id");
        ensure!(
            opt(p, "task_id").is_none_or(|v| Some(v) == trusted),
            "task differs from result origin"
        );
        trusted
    } else {
        opt(p, "task_id").or_else(|| opt(&claim, "task_id"))
    };
    if let Some(t) = task {
        let bound:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM event_items WHERE event_id=?1 AND id IS ?2 AND target_task_id=?3 UNION ALL SELECT 1 FROM task_inputs WHERE task_id=?3 AND event_id=?1 AND item_id IS ?2 UNION ALL SELECT 1 FROM events WHERE id=?1 AND task_id=?3)",params![origin,iid,t],|r|r.get(0))?;
        ensure!(bound, "task not linked to this input");
    }
    let live_payload;
    let report = if result_route && !handled {
        let Some(x) = result::live_trigger(c, &claim)? else {
            handle_obsolete(c, eid)?;
            return Ok(json!({"event_id":eid,"state":"handled","published":false,"obsolete":true}));
        };
        if dispatch::pending_followup(c, s(&x, "id")?)? {
            requeue_result(c, eid)?;
            return Ok(json!({"event_id":eid,"state":"pending","published":false,"deferred":true}));
        }
        live_payload = result::trigger_payload(c, &x)?;
        // If the Host terminal/report/visibility changed since claim, re-read
        // before writing any prose based on the older result.
        let prior: Value = serde_json::from_str(s(&claim, "payload")?)?;
        if prior != live_payload {
            requeue_result(c, eid)?;
            return Ok(json!({"event_id":eid,"state":"pending","published":false,"deferred":true}));
        }
        let trusted = opt(&live_payload, "report_id");
        if p["kind"] == "answer" {
            ensure!(
                opt(p, "report_id") == trusted,
                "answer requires exact current report_id when available"
            );
        } else {
            ensure!(
                opt(p, "report_id").is_none_or(|r| Some(r) == trusted),
                "report differs from result trigger"
            );
        }
        trusted
    } else {
        let supplied = opt(p, "report_id");
        if let Some(r) = supplied {
            one(
                c,
                "SELECT x.id FROM reports r JOIN executions x ON x.id=r.execution_id WHERE r.id=?1 AND x.origin_event_id=?2 AND x.item_id IS ?3 AND x.task_id IS ?4 AND (x.task_id IS NULL OR EXISTS(SELECT 1 FROM tasks t WHERE t.id=x.task_id AND t.revision=x.task_revision AND t.current_execution_id=x.id))",
                params![r, origin, iid, task],
            )?;
        }
        supplied
    };
    let kind = s(p, "kind")?;
    if kind == "answer" && !result_route && !handled {
        let prepared:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM executions WHERE origin_event_id=?1 AND item_id IS ?2 AND dispatch_status!='rejected')",params![origin,iid],|r|r.get(0))?;
        ensure!(
            !prepared,
            "delegated item requires its result; an acknowledgement or question may be sent meanwhile"
        );
    }
    let question = p.get("question").filter(|v| v.is_object());
    let target = opt(p, "target")
        .or_else(|| opt(p, "question"))
        .or_else(|| question.and_then(|v| opt(v, "target")));
    let choices: Vec<String> = question
        .and_then(|v| v.get("choices"))
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    ensure!(
        choices.len() <= 12 && choices.iter().all(|v| !v.is_empty() && v.len() <= 150),
        "invalid question choices"
    );
    if handled {
        let slot = match kind {
            "answer" => "answer",
            "ack" => "ack",
            "question" => "question",
            _ => bail!("unsupported reply kind"),
        };
        let k = key(&[
            "publish",
            origin,
            iid.unwrap_or(""),
            slot,
            if slot == "question" {
                target.unwrap_or("")
            } else {
                ""
            },
        ]);
        ensure!(
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM operations WHERE logical_key=?)",
                [k],
                |r| r.get::<_, bool>(0)
            )?,
            "finished input has no such receipt"
        );
    }
    let out = publish(
        c,
        Publication {
            origin,
            item: iid,
            kind: s(p, "kind")?,
            text: s(p, "text")?,
            target,
            choices: &choices,
            task,
            report,
            citations: if let Some(refs) = p.get("evidence_refs") {
                Some(CitationCheck::Router {
                    knowledge: knowledge.ok_or_else(|| anyhow!("citation verifier unavailable"))?,
                    refs,
                })
            } else {
                None
            },
            exec: opt(&claim, "execution_id"),
        },
    )?;
    if !handled && p["finish_input"] == true {
        finish(c, eid)?;
    }
    Ok(out)
}
pub(super) fn delete(c: Db<'_>, action: &str, p: &Value) -> Result<Value> {
    let eid = s(p, "event_id")?;
    if action == "event_delete_preview" {
        fields(p, "event_id")?;
        let rec = one(
            c,
            "SELECT id,text,deleted,seq FROM events WHERE id=? AND direction IN('user','reply')",
            [eid],
        )?;
        ensure!(rec["deleted"] == 0, "already deleted");
        let derivatives = crate::knowledge::deletion_preview(c, eid)?;
        let token = id();
        let exp = now_ms() + 300_000;
        c.execute("DELETE FROM deletion_previews WHERE expires<?", [now_ms()])?;
        c.execute(
            "INSERT INTO deletion_previews(token,event_id,expires,affected) VALUES(?,?,?,?)",
            params![token, eid, exp, serde_json::to_string(&derivatives)?],
        )?;
        return Ok(
            json!({"event_id":eid,"text":rec["text"],"affected":derivatives,"preview_token":token,"expires_at":exp,"scope":"event body and local receipts; task and report records retained"}),
        );
    }
    fields(p, "event_id operation_id preview_token")?;
    let op = s(p, "operation_id")?;
    receipt(c, &key(&["client", op]), p, Some(op), || {
        let token = s(p, "preview_token")?;
        ensure!(
            c.execute(
                "DELETE FROM deletion_previews WHERE token=? AND event_id=? AND expires>=? AND affected=? AND EXISTS(SELECT 1 FROM events WHERE id=event_id AND deleted=0)",
                params![token, eid, now_ms(),serde_json::to_string(&crate::knowledge::deletion_preview(c,eid)?)?]
            )? == 1,
            "invalid or stale deletion preview; review affected records again"
        );
        c.execute("DELETE FROM deletion_previews WHERE event_id=?", [eid])?;
        crate::knowledge::forget_event_derivatives(c, eid)?;
        c.execute(
            "UPDATE events SET text='',payload='{}',deleted=1,state='handled' WHERE id=?",
            [eid],
        )?;
        c.execute("UPDATE operations SET args='null' WHERE json_extract(args,'$.message_id')=?1 OR json_extract(result,'$.event_id')=?1",[eid])?;
        Ok(json!({"event_id":eid,"deleted":true}))
    })
}
