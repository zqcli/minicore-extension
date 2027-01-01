use super::*;
const VALID_STATUS: &str = "backlog todo in_progress review done cancelled";

pub(crate) fn normalize_executor(v: Option<&Value>) -> Result<Value> {
    let Some(v) = v else {
        return Ok(json!({"kind":"agent"}));
    };
    match s(v, "kind")? {
        "agent" => {
            fields(v, "kind profile_id model reasoning")?;
            for name in ["profile_id", "model", "reasoning"] {
                if v.get(name).is_some() {
                    ensure!(!s(v, name)?.trim().is_empty(), "invalid {name}");
                }
            }
        }
        "command" => {
            fields(v, "kind command_id approved_version approved_spec")?;
            ensure!(
                v.get("approved_spec").is_none_or(Value::is_object),
                "invalid approved_spec"
            );
            for name in ["command_id", "approved_version"] {
                ensure!(!s(v, name)?.trim().is_empty(), "invalid {name}");
            }
        }
        _ => bail!("unknown task executor"),
    }
    Ok(v.clone())
}

fn task_input(
    c: Db<'_>,
    task: &str,
    event: &str,
    iid: Option<&str>,
    rev: i64,
    relation: &str,
) -> Result<()> {
    c.execute(
        "INSERT INTO task_inputs VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING",
        params![task, event, iid, rev, relation, now_ms()],
    )?;
    Ok(())
}
fn withdraw(c: Db<'_>, t: &str) -> Result<()> {
    c.execute(
        "UPDATE questions SET state='withdrawn' WHERE task_id=? AND state='open'",
        [t],
    )?;
    Ok(())
}
pub(super) fn authorize(
    c: Db<'_>,
    ctx: &CallContext,
    p: &Value,
) -> Result<(String, Option<String>)> {
    let eid = s(p, "event_id")?;
    let ev = claimed(c, ctx, eid)?;
    ensure!(
        ev["direction"] == "user" || ev["kind"] == "scheduled" && schedule::current(c, &ev)?,
        "explicit owner instruction or current schedule required"
    );
    let iid = opt(p, "item_id");
    item(c, eid, iid)?;
    Ok((eid.to_owned(), iid.map(str::to_owned)))
}
pub(super) fn owner_input(c: Db<'_>, event: &str) -> Result<()> {
    one(
        c,
        "SELECT id FROM events WHERE id=? AND direction='user' AND deleted=0",
        [event],
    )?;
    Ok(())
}
pub(super) fn valid_target(c: Db<'_>, eid: &str, iid: Option<&str>, t: &str) -> Result<()> {
    // A current Router may resolve an otherwise unbound user instruction, but never retarget a known item or source.
    let known = one(
        c,
        "SELECT coalesce((SELECT target_task_id FROM event_items WHERE id=?2),task_id) AS bound FROM events WHERE id=?1",
        params![eid, iid],
    )?;
    ensure!(
        opt(&known, "bound").is_none_or(|b| b == t),
        "task target differs from source"
    );
    Ok(())
}
fn cancel_task(c: Db<'_>, t: &str, rev: i64) -> Result<Value> {
    ensure!(c.execute("UPDATE tasks SET revision=revision+1,status='cancelled',candidate_report_id=NULL,updated_at=? WHERE id=? AND revision=? AND status NOT IN('done','cancelled')",params![now_ms(),t,rev])?==1,"task revision or status conflict");
    c.execute(
        "UPDATE schedules SET enabled=0,epoch=epoch+1,next_due_at=NULL WHERE task_id=?",
        [t],
    )?;
    c.execute("UPDATE executions SET stop_requested=1 WHERE task_id=? AND execution_status IN('running','queued','unknown')",[t])?;
    Ok(json!({"status":"cancelled","revision":rev+1,"execution_stop":"requested_not_confirmed"}))
}
pub(super) fn tool(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    router(ctx)?;
    match s(p, "action")? {
        "get" => {
            fields(p, "action task_id")?;
            views::detail(c, s(p, "task_id")?)
        }
        "search" => views::tasks_page(c, p),
        "list_tags" => views::tags_page(c, ctx, p),
        "tags" => tags::change(c, ctx, p),
        "report_list" => views::reports(c, p),
        "projects" => {
            let action = opt(p, "project_action")
                .or_else(|| opt(p, "operation"))
                .unwrap_or("list");
            match action {
                "list" => views::projects(c, p),
                "create" | "rename" => {
                    let (evt, _) = authorize(c, ctx, p)?;
                    let name = s(p, "name")?;
                    let scope = opt(p, "scope").unwrap_or(&ctx.scope);
                    stable(
                        c,
                        &key(&["project", &evt, action, opt(p, "id").unwrap_or("")]),
                        p,
                        || {
                            let pid = if action == "create" {
                                let pid = id();
                                c.execute(
                                    "INSERT INTO projects VALUES(?,?,?,?)",
                                    params![pid, name, scope, now_ms()],
                                )?;
                                pid
                            } else {
                                let pid = s(p, "id")?;
                                ensure!(c.execute("UPDATE projects SET name=?,updated_at=? WHERE id=? AND scope=?",params![name,now_ms(),pid,scope])?==1,"unknown project in scope");
                                pid.to_owned()
                            };
                            Ok(json!({"project_id":pid}))
                        },
                    )
                }
                _ => bail!("unknown project action"),
            }
        }
        "schedule" => schedule::tool(c, ctx, p),
        "triggers" => triggers::tool(c, ctx, p),
        "create" => {
            fields(
                p,
                "action event_id item_id operation_id title goal acceptance kind project_id scope status constraints executor tags",
            )?;
            let (evt, iid) = authorize(c, ctx, p)?;
            let tags = tags::names(p, "tags")?;
            let status = opt(p, "status").unwrap_or("todo");
            enum_in(status, "todo backlog")?;
            let kind = opt(p, "kind").unwrap_or("deliverable");
            enum_in(kind, "deliverable ongoing")?;
            let executor = normalize_executor(p.get("executor"))?;
            if executor["kind"] == "command" {
                owner_input(c, &evt)?;
            }
            stable(
                c,
                &key(&["task_create", &evt, iid.as_deref().unwrap_or("")]),
                p,
                || {
                    let tid = id();
                    let ts = now_ms();
                    let scope = opt(p, "scope").unwrap_or(&ctx.scope);
                    if let Some(pid) = opt(p, "project_id") {
                        one(
                            c,
                            "SELECT id FROM projects WHERE id=? AND scope=?",
                            params![pid, scope],
                        )?;
                    }
                    c.execute("INSERT INTO tasks(id,project_id,scope,title,goal,acceptance,constraints,kind,status,revision,origin_event_id,created_at,updated_at,executor) VALUES(?,?,?,?,?,?,?,?,?,1,?,?,?,?)",params![tid,opt(p,"project_id"),scope,s(p,"title")?,s(p,"goal")?,serde_json::to_string(&p.get("acceptance").cloned().unwrap_or(json!([])))?,serde_json::to_string(&p.get("constraints").cloned().unwrap_or(json!([])))?,kind,status,evt,ts,ts,executor.to_string()])?;
                    tags::add(c, &tid, &tags)?;
                    task_input(c, &tid, &evt, iid.as_deref(), 1, "create")?;
                    Ok(json!({"task_id":tid,"revision":1,"status":status,"tags":tags}))
                },
            )
        }
        "update" => {
            fields(
                p,
                "action event_id item_id task_id expected_revision operation_id title goal acceptance constraints status project_id executor",
            )?;
            let (evt, iid) = authorize(c, ctx, p)?;
            let t = s(p, "task_id")?;
            valid_target(c, &evt, iid.as_deref(), t)?;
            let expected = n(p, "expected_revision")?;
            stable(
                c,
                &key(&[
                    "update",
                    &evt,
                    iid.as_deref().unwrap_or(""),
                    t,
                    &expected.to_string(),
                ]),
                p,
                || {
                    let old = one(
                        c,
                        "SELECT * FROM tasks WHERE id=? AND revision=?",
                        params![t, expected],
                    )?;
                    let title = opt(p, "title").unwrap_or(s(&old, "title")?);
                    let goal = opt(p, "goal").unwrap_or(s(&old, "goal")?);
                    let pc = p
                        .get("project_id")
                        .map(|v| v.as_str())
                        .unwrap_or(opt(&old, "project_id"));
                    if let Some(pid) = pc {
                        one(
                            c,
                            "SELECT id FROM projects WHERE id=? AND scope=?",
                            params![pid, s(&old, "scope")?],
                        )?;
                    }
                    let accept = p
                        .get("acceptance")
                        .map(Value::to_string)
                        .unwrap_or(s(&old, "acceptance")?.into());
                    let limits = p
                        .get("constraints")
                        .map(Value::to_string)
                        .unwrap_or(s(&old, "constraints")?.into());
                    let old_executor: Value = serde_json::from_str(s(&old, "executor")?)?;
                    let executor = p
                        .get("executor")
                        .map(|v| normalize_executor(Some(v)))
                        .transpose()?
                        .unwrap_or(old_executor.clone());
                    if executor != old_executor {
                        owner_input(c, &evt)?;
                    }
                    let substantial = executor != old_executor
                        || goal != s(&old, "goal")?
                        || accept != s(&old, "acceptance")?
                        || limits != s(&old, "constraints")?
                        || pc != opt(&old, "project_id");
                    let oldstatus = s(&old, "status")?;
                    let requested = opt(p, "status");
                    if let Some(st) = requested {
                        enum_in(st, "todo backlog")?;
                        ensure!(
                            st == oldstatus
                                || oldstatus == "backlog" && st == "todo"
                                || (["done", "cancelled", "review"].contains(&oldstatus)
                                    && st == "todo"),
                            "invalid explicit transition"
                        );
                    }
                    let reopen =
                        matches!(oldstatus, "done" | "cancelled") && requested == Some("todo");
                    ensure!(
                        !matches!(oldstatus, "done" | "cancelled") || reopen || !substantial,
                        "explicit reopen required"
                    );
                    let changed = substantial || reopen;
                    let rev = expected + i64::from(changed);
                    let status = requested.unwrap_or(if changed && oldstatus != "backlog" {
                        "todo"
                    } else {
                        oldstatus
                    });
                    c.execute("UPDATE tasks SET title=?,goal=?,acceptance=?,constraints=?,project_id=?,status=?,revision=?,updated_at=?,executor=?,candidate_report_id=CASE WHEN ? THEN NULL ELSE candidate_report_id END,accepted_report_id=CASE WHEN ? THEN NULL ELSE accepted_report_id END,current_execution_id=CASE WHEN ? THEN NULL ELSE current_execution_id END WHERE id=?",params![title,goal,accept,limits,pc,status,rev,now_ms(),executor.to_string(),changed,changed,changed,t])?;
                    if changed {
                        withdraw(c, t)?;
                    }
                    task_input(c, t, &evt, iid.as_deref(), rev, "change")?;
                    Ok(json!({"task_id":t,"revision":rev,"status":status}))
                },
            )
        }
        "cancel" => {
            fields(
                p,
                "action event_id item_id operation_id task_id expected_revision",
            )?;
            let (evt, iid) = authorize(c, ctx, p)?;
            owner_input(c, &evt)?;
            let t = s(p, "task_id")?;
            valid_target(c, &evt, iid.as_deref(), t)?;
            let rev = n(p, "expected_revision")?;
            stable(
                c,
                &key(&[
                    "cancel",
                    &evt,
                    iid.as_deref().unwrap_or(""),
                    t,
                    &rev.to_string(),
                ]),
                p,
                || {
                    let mut out = cancel_task(c, t, rev)?;
                    task_input(c, t, &evt, iid.as_deref(), rev + 1, "cancel")?;
                    out["task_id"] = json!(t);
                    Ok(out)
                },
            )
        }
        "accept" => {
            fields(
                p,
                "action event_id item_id operation_id task_id expected_revision report_id",
            )?;
            let (evt, iid) = authorize(c, ctx, p)?;
            let t = s(p, "task_id")?;
            valid_target(c, &evt, iid.as_deref(), t)?;
            stable(
                c,
                &key(&["accept", &evt, iid.as_deref().unwrap_or(""), t]),
                p,
                || {
                    let report = s(p, "report_id")?;
                    let anchored:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM events e LEFT JOIN events replied ON replied.id=e.reply_to WHERE e.id=?1 AND e.direction='user' AND (e.task_id=?2 OR replied.task_id=?2 AND (replied.report_id IS NULL OR replied.report_id=?3)))",params![evt,t,report],|r|r.get(0))?;
                    if !anchored {
                        let count:i64=c.query_row("SELECT count(*) FROM tasks WHERE status='review' AND candidate_report_id IS NOT NULL",[],|r|r.get(0))?;
                        ensure!(
                            count == 1,
                            "ambiguous acceptance: reply to a specific result or select it in Work"
                        );
                    }
                    let out = accept(c, t, n(p, "expected_revision")?, report, Some(&evt))?;
                    task_input(
                        c,
                        t,
                        &evt,
                        iid.as_deref(),
                        n(p, "expected_revision")?,
                        "continue",
                    )?;
                    Ok(out)
                },
            )
        }
        _ => bail!("unknown task action"),
    }
}
fn accept(c: Db<'_>, tid: &str, rev: i64, report: &str, except: Option<&str>) -> Result<Value> {
    let binding = one(
        c,
        "SELECT t.scope, t.current_execution_id FROM tasks t JOIN reports r ON r.id=?2 AND r.execution_id=t.current_execution_id WHERE t.id=?1 AND t.revision=?3 AND t.candidate_report_id=r.id",
        params![tid, report, rev],
    )?;
    ensure!(
        crate::knowledge::report_evidence_current(c, s(&binding, "scope")?, report)?,
        "report evidence no longer current"
    );
    ensure!(
        !dispatch::pending_followup_except(c, s(&binding, "current_execution_id")?, except)?,
        "newer linked user request awaits routing"
    );
    let updated=c.execute("UPDATE tasks SET status='done',accepted_report_id=?1,updated_at=?4 WHERE id=?2 AND revision=?3 AND status='review' AND kind='deliverable' AND candidate_report_id=?1 AND EXISTS(SELECT 1 FROM executions x JOIN reports r ON r.execution_id=x.id WHERE x.id=tasks.current_execution_id AND r.id=?1 AND r.kind='ready' AND x.task_revision=?3 AND x.execution_status='completed')",params![report,tid,rev,now_ms()])?;
    ensure!(
        updated == 1,
        "report is not an accepted current terminal result"
    );
    Ok(json!({"task_id":tid,"revision":rev,"status":"done","report_id":report}))
}
pub(super) fn settle_monitoring(c: Db<'_>, task: Option<&str>) -> Result<()> {
    c.execute("UPDATE tasks SET status='done',updated_at=?2 WHERE id=?1 AND kind='ongoing' AND status NOT IN('cancelled','done') AND EXISTS(SELECT 1 FROM schedules s WHERE s.task_id=?1 AND s.end_requested=1) AND NOT EXISTS(SELECT 1 FROM schedules s WHERE s.task_id=?1 AND s.end_requested=0) AND NOT EXISTS(SELECT 1 FROM triggers g WHERE g.task_id=?1 AND g.revoked=0) AND NOT EXISTS(SELECT 1 FROM questions q WHERE q.task_id=?1 AND q.state='open' AND q.revision=tasks.revision) AND NOT EXISTS(SELECT 1 FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.task_id=?1 AND a.state!='retired' AND x.dispatch_status!='rejected' AND (x.execution_status IN('queued','running','unknown') OR x.delivery_status IN('pending','unknown')))",params![task,now_ms()])?;
    Ok(())
}
pub(super) fn control(c: Db<'_>, p: &Value) -> Result<Value> {
    fields(
        p,
        "task_id expected_revision action report_id reason text operation_id expected_epoch schedule_id",
    )?;
    let action = s(p, "action")?;
    if p["task_id"].is_null() {
        enum_in(action, "pause_schedule resume_schedule stop_schedule")?;
        let op = s(p, "operation_id")?;
        ensure!(
            p["expected_revision"].is_null(),
            "standalone reminder has no task revision"
        );
        return receipt(c, &key(&["client", op]), p, Some(op), || {
            let mut out = schedule::toggle(
                c,
                None,
                s(p, "schedule_id")?,
                n(p, "expected_epoch")?,
                action == "resume_schedule",
                now_ms(),
            )?;
            let eid = id();
            c.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state) VALUES(?,?,'user','control',?,'owner','main_chat',?,'handled')",params![eid,MAIN_THREAD,format!("{action}: {}",s(p,"schedule_id")?),now_ms()])?;
            out["event_id"] = json!(eid);
            Ok(out)
        });
    }
    let t = s(p, "task_id")?;
    let rev = n(p, "expected_revision")?;
    ensure!(
        p["schedule_id"].is_null()
            || matches!(
                action,
                "pause_schedule" | "resume_schedule" | "stop_schedule"
            ),
        "schedule_id is only valid for a single-schedule action"
    );
    let op = s(p, "operation_id")?;
    receipt(c, &key(&["client", op]), p, Some(op), || {
        let old = one(
            c,
            "SELECT * FROM tasks WHERE id=? AND revision=?",
            params![t, rev],
        )?;
        let eid = id();
        c.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,task_id,state) VALUES(?,?,'user','control',?,'owner','main_chat',?,?,'handled')",params![eid,MAIN_THREAD,opt(p,"text").or_else(||opt(p,"reason")).unwrap_or(action),now_ms(),t])?;
        let mut out = match action {
            "approve" => accept(c, t, rev, s(p, "report_id")?, None)?,
            "rework" => {
                let instruction = opt(p, "text")
                    .or_else(|| opt(p, "reason"))
                    .ok_or_else(|| anyhow!("rework instruction required"))?;
                text_size(instruction)?;
                c.execute("UPDATE events SET state='pending' WHERE id=?", [&eid])?;
                json!({"state":"pending","revision":rev})
            }
            "end_monitoring" => {
                ensure!(old["kind"] == "ongoing", "not monitoring");
                ensure!(c.execute("UPDATE schedules SET enabled=0,end_requested=1,epoch=epoch+1,next_due_at=NULL WHERE task_id=?",[t])?>0,"no schedule");
                settle_monitoring(c, Some(t))?;
                let current = one(c, "SELECT status FROM tasks WHERE id=?", [t])?;
                json!({"status":current["status"],"revision":rev,"future_checks":false})
            }
            "cancel" => cancel_task(c, t, rev)?,
            "pause_schedule" | "resume_schedule" | "stop_schedule" => schedule::toggle(
                c,
                Some(t),
                s(p, "schedule_id")?,
                n(p, "expected_epoch")?,
                action == "resume_schedule",
                now_ms(),
            )?,
            _ => bail!("unknown task control"),
        };
        out["event_id"] = json!(eid);
        out["task_id"] = json!(t);
        task_input(
            c,
            t,
            &eid,
            None,
            out["revision"].as_i64().unwrap_or(rev),
            "change",
        )?;
        Ok(out)
    })
}
pub(super) fn status(v: &str) -> Result<()> {
    enum_in(v, VALID_STATUS)
}
