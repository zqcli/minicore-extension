//! A Trigger is one owner's standing authorization for one authenticated source.
//! Source adapters decide which events to submit; payload text never selects a Task.
use super::*;

fn bounded<'a>(p: &'a Value, name: &str, max: usize) -> Result<&'a str> {
    let v = s(p, name)?;
    ensure!(!v.trim().is_empty() && v.len() <= max, "invalid {name}");
    Ok(v)
}

pub(crate) fn current(c: Db<'_>, e: &Value) -> Result<bool> {
    if !matches!(
        opt(e, "kind"),
        Some("external_candidate" | "external_execute" | "external_notify")
    ) {
        return schedule::current(c, e);
    }
    let p: Value = serde_json::from_str(s(e, "payload")?)?;
    // A derived occurrence must not outlive a logically deleted source. The
    // dispatcher also passes a projected row, so verify its link in the ledger.
    let raw_live: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM events d JOIN events raw ON raw.id=d.reply_to
         WHERE d.id=?1 AND d.deleted=0 AND d.source_key='external_ingress'
         AND d.external_event_id=raw.id AND raw.id=?2 AND raw.source_key=?3
         AND raw.external_event_id=?4 AND raw.direction='external'
         AND raw.kind='external_event' AND raw.deleted=0)",
        params![
            s(e, "id")?,
            s(&p, "raw_event_id")?,
            key(&["external", s(&p, "source_id")?]),
            s(&p, "external_event_id")?
        ],
        |r| r.get(0),
    )?;
    if !raw_live || e["kind"] == "external_candidate" {
        return Ok(raw_live);
    }
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM triggers g LEFT JOIN tasks t ON t.id=g.task_id
         WHERE g.id=?1 AND g.source_id=?2 AND g.epoch=?3 AND g.enabled=1 AND g.revoked=0 AND g.task_id IS ?4
         AND (t.id IS NULL OR (t.status NOT IN('done','cancelled') AND t.revision=?5))
         AND (json_extract(g.action,'$.kind')!='execute' OR t.revision=json_extract(g.action,'$.approved_revision')))",
        params![s(&p,"trigger_id")?,s(&p,"source_id")?,n(&p,"epoch")?,opt(e,"task_id"),p["task_revision"].as_i64()], |r|r.get(0)
    )?)
}

/// Never attribute an old occurrence to a newly edited Trigger.
pub(crate) fn outcome(c: Db<'_>, eid: &str, value: &str) -> Result<()> {
    c.execute("UPDATE triggers SET last_checked_at=?1,last_outcome=?2 WHERE (id,epoch)=(SELECT json_extract(payload,'$.trigger_id'),json_extract(payload,'$.epoch') FROM events WHERE id=?3 AND kind IN('external_execute','external_notify'))",
        params![now_ms(),value,eid])?;
    Ok(())
}

const ROW: &str = "SELECT g.*,g.id AS trigger_id,t.revision AS task_revision,t.status AS task_status,t.title AS task_title FROM triggers g LEFT JOIN tasks t ON t.id=g.task_id";

pub(super) fn list(c: Db<'_>, p: &Value) -> Result<Value> {
    fields(
        p,
        "action trigger_action task_id source_id query cursor limit",
    )?;
    let limit = page_size(p)?;
    let sql = format!("{ROW} WHERE (?1 IS NULL OR g.task_id=?1) AND (?2 IS NULL OR g.source_id=?2)
        AND (?3 IS NULL OR instr(lower(g.name||' '||g.description||' '||g.source_id||' '||g.id),lower(?3))>0)
        AND g.id>?4 ORDER BY g.id LIMIT ?5");
    let mut rows = jsonrows(
        c,
        &sql,
        params![
            opt(p, "task_id"),
            opt(p, "source_id"),
            opt(p, "query"),
            opt(p, "cursor").unwrap_or(""),
            limit + 1
        ],
    )?;
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    Ok(json!({"triggers":rows,"next_cursor":more.then(||rows.last().unwrap()["id"].clone())}))
}

fn toggle(c: Db<'_>, sub: &str, tid: &str, epoch: i64) -> Result<Value> {
    enum_in(sub, "pause resume revoke")?;
    let old = one(
        c,
        &format!("{ROW} WHERE g.id=? AND g.epoch=? AND g.revoked=0"),
        params![tid, epoch],
    )?;
    if sub == "resume" {
        ensure!(old["enabled"] == 0, "trigger is already enabled");
        ensure!(
            !matches!(opt(&old, "task_status"), Some("done" | "cancelled")),
            "associated task is closed"
        );
        schedule::normalize_effect(
            &serde_json::from_str(s(&old, "action")?)?,
            opt(&old, "task_id"),
            old["task_revision"].as_i64(),
        )?;
    } else if sub == "pause" {
        ensure!(old["enabled"] == 1, "trigger is already paused");
    }
    ensure!(c.execute("UPDATE triggers SET enabled=?,revoked=?,epoch=epoch+1,updated_at=? WHERE id=? AND epoch=? AND revoked=0",params![sub=="resume",sub=="revoke",now_ms(),tid,epoch])?==1,"trigger epoch conflict");
    Ok(
        json!({"trigger_id":tid,"task_id":old["task_id"],"enabled":sub=="resume","revoked":sub=="revoke","epoch":epoch+1}),
    )
}

pub(super) fn control(c: Db<'_>, p: &Value) -> Result<Value> {
    fields(p, "action trigger_id expected_epoch operation_id")?;
    let op = s(p, "operation_id")?;
    receipt(c, &key(&["client", op]), p, Some(op), || {
        let tid = s(p, "trigger_id")?;
        let sub = s(p, "action")?;
        let mut out = toggle(c, sub, tid, n(p, "expected_epoch")?)?;
        let eid = id();
        c.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,task_id,state) VALUES(?,?,'user','control',?,'owner','main_chat',?,?,'handled')",params![eid,MAIN_THREAD,format!("Trigger {tid}: {sub}"),now_ms(),opt(&out,"task_id")])?;
        out["event_id"] = json!(eid);
        Ok(out)
    })
}

pub(super) fn tool(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    router(ctx)?;
    let sub = s(p, "trigger_action")?;
    if sub == "list" {
        return list(c, p);
    }
    if sub == "get" {
        fields(p, "action trigger_action trigger_id")?;
        return one(c, &format!("{ROW} WHERE g.id=?"), [s(p, "trigger_id")?]);
    }
    enum_in(sub, "set pause resume revoke")?;
    fields(
        p,
        if sub == "set" {
            "action trigger_action trigger_id source_id name description task_id trigger_effect expected_epoch expected_revision event_id item_id operation_id"
        } else {
            "action trigger_action trigger_id expected_epoch event_id item_id operation_id"
        },
    )?;
    let (ev, item) = tasks::authorize(c, ctx, p)?;
    tasks::owner_input(c, &ev)?;
    let tid = opt(p, "trigger_id");
    ensure!(
        p.get("trigger_id")
            .is_none_or(|v| v.as_str().is_some_and(|s| !s.is_empty())),
        "invalid trigger_id"
    );
    ensure!(
        tid.is_some() == p["expected_epoch"].is_i64(),
        "expected_epoch required exactly for existing trigger"
    );
    let slot = if let Some(t) = tid {
        t.to_owned()
    } else {
        ensure!(sub == "set", "trigger_id required");
        json!([p["source_id"], p["name"], p["task_id"], p["trigger_effect"]]).to_string()
    };
    stable(
        c,
        &key(&["trigger", &ev, item.as_deref().unwrap_or(""), sub, &slot]),
        p,
        || {
            let old = tid
                .map(|t| {
                    one(
                        c,
                        "SELECT * FROM triggers WHERE id=? AND epoch=? AND revoked=0",
                        params![t, p["expected_epoch"].as_i64()],
                    )
                })
                .transpose()?;
            let bound:Option<String>=c.query_row("SELECT coalesce((SELECT target_task_id FROM event_items WHERE id=?2),task_id) FROM events WHERE id=?1",params![ev,item],|r|r.get(0))?;
            let context = item
                .as_deref()
                .map(|i| {
                    one(
                        c,
                        "SELECT scope,project_id FROM event_items WHERE id=?",
                        [i],
                    )
                })
                .transpose()?
                .unwrap_or(Value::Null);
            let scope = opt(&context, "scope").unwrap_or(&ctx.scope);
            let project = opt(&context, "project_id");
            if let Some(old) = &old {
                ensure!(
                    bound
                        .as_deref()
                        .is_none_or(|t| Some(t) == opt(old, "task_id")),
                    "trigger differs from source task"
                );
                if let Some(t) = opt(old, "task_id") {
                    one(
                        c,
                        "SELECT id FROM tasks WHERE id=?1 AND scope=?2 AND (?3 IS NULL OR project_id=?3)",
                        params![t, scope, project],
                    )?;
                }
            }
            if sub != "set" {
                return toggle(c, sub, s(p, "trigger_id")?, n(p, "expected_epoch")?);
            }
            let src = bounded(p, "source_id", 128)?;
            let name = bounded(p, "name", 256)?;
            let desc = p
                .get("description")
                .map(|v| v.as_str().ok_or_else(|| anyhow!("invalid description")))
                .transpose()?
                .unwrap_or("");
            ensure!(desc.len() <= 2048, "description too long");
            let task = opt(p, "task_id");
            ensure!(
                p["task_id"].is_null() || task.is_some_and(|t| !t.is_empty()),
                "invalid associated task"
            );
            ensure!(
                bound.as_deref().is_none_or(|t| Some(t) == task),
                "trigger association differs from source task"
            );
            let revision = p["expected_revision"].as_i64();
            ensure!(
                task.is_some() == revision.is_some()
                    && (p["expected_revision"].is_null() || revision.is_some()),
                "expected_revision required exactly for task-linked triggers"
            );
            if let Some(t) = task {
                one(
                    c,
                    "SELECT id FROM tasks WHERE id=?1 AND revision=?2 AND scope=?3 AND (?4 IS NULL OR project_id=?4) AND status NOT IN('cancelled','done')",
                    params![t, revision, scope, project],
                )?;
            }
            let action = schedule::normalize_effect(&p["trigger_effect"], task, revision)?;
            ensure!(
                action["kind"] != "legacy",
                "trigger effect must be notify or execute"
            );
            let now = now_ms();
            let (t, epoch) = if let Some(old) = old {
                ensure!(
                    old["source_id"] == src,
                    "trigger source is immutable; create a new trigger"
                );
                let t = s(&old, "id")?;
                let epoch = n(&old, "epoch")?;
                ensure!(c.execute("UPDATE triggers SET name=?,description=?,task_id=?,action=?,enabled=1,epoch=epoch+1,authorization_event_id=?,updated_at=?,last_checked_at=NULL,last_outcome=NULL WHERE id=? AND epoch=? AND revoked=0",params![name,desc,task,action.to_string(),ev,now,t,epoch])?==1,"trigger epoch conflict");
                (t.to_owned(), epoch + 1)
            } else {
                let t = id();
                c.execute("INSERT INTO triggers(id,name,description,source_id,task_id,action,enabled,epoch,authorization_event_id,created_at,updated_at) VALUES(?,?,?,?,?,?,1,1,?,?,?)",params![t,name,desc,src,task,action.to_string(),ev,now,now])?;
                (t, 1)
            };
            Ok(json!({"trigger_id":t,"source_id":src,"task_id":task,"epoch":epoch,"enabled":true}))
        },
    )
}

impl Store {
    /// Both rows commit before returning a receipt. The caller's retry ID is
    /// namespaced by authenticated source, not by target, text, or event type.
    pub(crate) fn ingest_external(
        &mut self,
        source_id: &str,
        allow_candidates: bool,
        p: &Value,
    ) -> Result<Value> {
        fields(p, "event_id type subject summary source_at trigger_id data")?;
        let external = bounded(p, "event_id", 256)?;
        let ty = bounded(p, "type", 128)?;
        let summary = bounded(p, "summary", 2048)?;
        let subject = p
            .get("subject")
            .map(|_| bounded(p, "subject", 512))
            .transpose()?;
        let trigger = p
            .get("trigger_id")
            .map(|_| bounded(p, "trigger_id", 128))
            .transpose()?;
        ensure!(
            p.get("source_at").is_none_or(Value::is_i64),
            "source_at must be integer milliseconds"
        );
        if let Some(data) = p.get("data") {
            ensure!(data.is_object(), "data must be an object");
            ensure!(data.to_string().len() <= 2048, "data exceeds 2 KiB");
        }
        let body = p.to_string();
        ensure!(body.len() <= 8192, "event exceeds 8 KiB");
        let source = key(&["external", source_id]);
        let tx = self.conn.transaction()?;
        let existing:Option<(String,String,String,String)>=tx.query_row("SELECT raw.id,raw.payload,e.id,coalesce(json_extract(e.payload,'$.admission'),'queued') FROM events raw JOIN events e ON e.reply_to=raw.id AND e.source_key='external_ingress' WHERE raw.source_key=? AND raw.external_event_id=?",params![source,external],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        let ack = |raw: &str, eid: &str, duplicate: bool, disposition: &str| json!({"disposition":disposition,"raw_event_id":raw,"event_id":eid,"external_event_id":external,"trigger_id":trigger,"duplicate":duplicate});
        if let Some((raw, prior, eid, disposition)) = existing {
            ensure!(prior == body, "external event ID conflict");
            return Ok(ack(&raw, &eid, true, &disposition));
        }
        let raw = id();
        let eid = id();
        let mut payload = json!({"source_id":source_id,"external_event_id":external,"raw_event_id":raw,"type":ty,"subject":subject,"summary":summary});
        let mut text = summary;
        let (kind, task, scope) = if let Some(tid) = trigger {
            let row = one(
                &tx,
                &format!("{ROW} WHERE g.id=? AND g.source_id=? AND g.enabled=1 AND g.revoked=0"),
                params![tid, source_id],
            )?;
            ensure!(
                !matches!(opt(&row, "task_status"), Some("done" | "cancelled")),
                "associated task is closed"
            );
            let action = schedule::normalize_effect(
                &serde_json::from_str(s(&row, "action")?)?,
                opt(&row, "task_id"),
                row["task_revision"].as_i64(),
            )?;
            let kind = if action["kind"] == "execute" {
                "external_execute"
            } else {
                "external_notify"
            };
            payload["trigger_id"] = json!(tid);
            payload["epoch"] = row["epoch"].clone();
            payload["task_revision"] = row["task_revision"].clone();
            payload["action"] = action;
            let task = opt(&row, "task_id").map(str::to_owned);
            let scope: Option<String> = task
                .as_deref()
                .map(|id| tx.query_row("SELECT scope FROM tasks WHERE id=?", [id], |r| r.get(0)))
                .transpose()?;
            (kind, task, scope)
        } else {
            ensure!(
                allow_candidates,
                "source is not authorized for unsolicited candidates"
            );
            ("external_candidate", None, None)
        };
        let mut execution = None;
        let mut admission = "queued";
        if kind == "external_notify" && payload["action"]["target"]["kind"] == "worker" {
            let active:Option<(String,String)>=tx.query_row("SELECT x.id,x.execution_turn_id FROM tasks t JOIN executions x ON x.id=t.current_execution_id AND x.task_id=t.id AND x.task_revision=t.revision JOIN assignments a ON a.id=x.assignment_id WHERE t.id=? AND x.target_session_id=? AND a.kind='worker' AND a.state='active' AND x.dispatch_status='accepted' AND x.execution_status='running' AND x.execution_turn_id IS NOT NULL",params![task,opt(&payload["action"]["target"],"session_id")],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((x, turn)) = active {
                execution = Some(x);
                payload["notification_turn_id"] = json!(turn);
            } else {
                admission = "no_active_worker";
                payload["admission"] = json!(admission);
                payload["dispatch_outcome"] = json!(admission);
            }
        }
        if kind == "external_notify" {
            text = s(&payload["action"], "message")?;
        }
        let scope = scope.as_deref().unwrap_or("owner");
        // A subject is a conversation grouping, never a routing target.
        let stream = key(&["external", source_id, subject.unwrap_or("")]);
        let thread: String = tx
            .query_row(
                "SELECT id FROM threads WHERE source_key=?",
                [&stream],
                |r| r.get(0),
            )
            .optional()?
            .map_or_else(
                || -> Result<_> {
                    let thread = id();
                    tx.execute(
                        "INSERT INTO threads VALUES(?,?,?,?)",
                        params![thread, stream, subject.unwrap_or(source_id), now_ms()],
                    )?;
                    Ok(thread)
                },
                Ok,
            )?;
        let now = now_ms();
        tx.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,external_event_id,source_at,received_at,priority,state) VALUES(?,?,'external','external_event',?,?,?,?,?,?,?,0,'handled')",params![raw,thread,summary,body,scope,source,external,p["source_at"].as_i64(),now])?;
        tx.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,external_event_id,received_at,reply_to,task_id,execution_id,priority,state) VALUES(?,?,'internal',?,?,?,?,'external_ingress',?,?,?,?,?,2,?)",params![eid,MAIN_THREAD,kind,text,payload.to_string(),scope,raw,now,raw,task,execution,if admission=="queued"{"pending"}else{"handled"}])?;
        outcome(&tx, &eid, admission)?;
        tx.commit()?;
        Ok(ack(&raw, &eid, false, admission))
    }
}
