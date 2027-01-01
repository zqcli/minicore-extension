use super::*;
use rusqlite::params_from_iter;
use rusqlite::types::Value as Sql;

fn encode(p: &Value, anchor: &str) -> Result<String> {
    let q = without(p, &["cursor", "limit"]);
    let cursor = crate::common::hex(json!([q, anchor]).to_string().as_bytes());
    text_size(&cursor)?;
    Ok(cursor)
}
fn after(p: &Value) -> Result<Option<String>> {
    let Some(cursor) = opt(p, "cursor") else {
        return Ok(None);
    };
    ensure!(
        cursor.len() <= crate::common::MAX_TEXT && cursor.is_ascii() && cursor.len() % 2 == 0,
        "invalid page cursor"
    );
    let bytes = (0..cursor.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&cursor[i..i + 2], 16))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let v: Value = serde_json::from_slice(&bytes)?;
    ensure!(
        v[0] == without(p, &["cursor", "limit"]),
        "cursor belongs to a different query"
    );
    Ok(Some(
        v[1].as_str()
            .ok_or_else(|| anyhow!("invalid page cursor"))?
            .into(),
    ))
}
fn pages(c: Db<'_>, p: &Value, sql: &str, query_params: Vec<Sql>) -> Result<Value> {
    let lim = page_size(p)?;
    let total: i64 = c.query_row(
        &format!("SELECT count(*) FROM ({sql})"),
        params_from_iter(query_params.iter()),
        |r| r.get(0),
    )?;
    let mut args = query_params;
    args.push(after(p)?.map(Sql::Text).unwrap_or(Sql::Null));
    let ix = args.len();
    args.push(Sql::Integer(lim + 1));
    let mut rows = jsonrows(
        c,
        &format!(
            "SELECT * FROM ({sql}) WHERE (?{ix} IS NULL OR page_anchor<?{ix}) ORDER BY page_anchor DESC LIMIT ?{}",
            ix + 1
        ),
        params_from_iter(args.iter()),
    )?;
    let more = rows.len() > lim as usize;
    rows.truncate(lim as usize);
    let cursor = more
        .then(|| encode(p, rows.last().unwrap()["page_anchor"].as_str().unwrap()))
        .transpose()?;
    for row in &mut rows {
        row.as_object_mut().unwrap().remove("page_anchor");
    }
    Ok(json!({"rows":rows,"total":total,"next_cursor":cursor}))
}
fn arg(p: &Value, key: &str) -> Sql {
    opt(p, key)
        .map(|s| Sql::Text(s.to_owned()))
        .unwrap_or(Sql::Null)
}
// All filters use the same normalized keys and reverse index. No tag scans
// of historical message text, and only load labels for returned task rows.
fn tag_filter(p: &Value, task: &str, args: &mut Vec<Sql>) -> Result<String> {
    let mut sql = String::new();
    for name in tags::names(p, "tags")? {
        sql.push_str(&format!(
            " AND {task} IN (SELECT task_id FROM task_tags WHERE tag=?)"
        ));
        args.push(Sql::Text(name));
    }
    Ok(sql)
}
fn label_rows(c: Db<'_>, rows: &mut [Value]) -> Result<()> {
    for row in rows {
        row["tags"] = match opt(row, "task_id") {
            Some(task) => tags::read(c, task)?,
            None => json!([]),
        };
    }
    Ok(())
}
pub(super) fn tags_page(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    fields(p, "action scope query cursor limit")?;
    pages(
        c,
        p,
        "SELECT tt.tag, count(*) AS task_count, tt.tag AS page_anchor FROM task_tags tt JOIN tasks t ON t.id=tt.task_id WHERE t.scope=?1 AND (?2 IS NULL OR instr(tt.tag,?2)>0) GROUP BY tt.tag",
        vec![
            Sql::Text(opt(p, "scope").unwrap_or(&ctx.scope).to_owned()),
            opt(p, "query")
                .map(tags::normalize)
                .transpose()?
                .map(Sql::Text)
                .unwrap_or(Sql::Null),
        ],
    )
}
pub(super) fn tasks_page(c: Db<'_>, p: &Value) -> Result<Value> {
    if let Some(status) = opt(p, "status") {
        tasks::status(status)?;
    }
    let view = opt(p, "view").unwrap_or("all");
    enum_in(view, "open scheduled all")?;
    // Generate only from fixed column names. Optional "OR ? IS NULL" predicates
    // otherwise prevent SQLite using its project index on the busiest view.
    let mut filters = vec!["1"];
    let mut args = Vec::<Sql>::new();
    for (key, predicate) in [
        ("scope", "scope=?"),
        ("project_id", "project_id=?"),
        ("status", "status=?"),
    ] {
        if let Some(v) = opt(p, key) {
            filters.push(predicate);
            args.push(Sql::Text(v.into()));
        }
    }
    if let Some(q) = opt(p, "search").or_else(|| opt(p, "query")) {
        filters.push("instr(lower(title || ' ' || goal),lower(?))>0");
        args.push(Sql::Text(q.into()));
    }
    if p["no_project"] == true {
        filters.push("project_id IS NULL");
    }
    if view == "open" {
        filters.push("status NOT IN('cancelled','done')");
    }
    if view == "scheduled" {
        filters.push("id IN (SELECT task_id FROM schedules WHERE enabled=1)");
    }
    let where_clause = filters.join(" AND ") + &tag_filter(p, "id", &mut args)?;
    let total: i64 = c.query_row(
        &format!("SELECT count(*) FROM tasks WHERE {where_clause}"),
        params_from_iter(args.iter()),
        |r| r.get(0),
    )?;
    let mut sql = format!(
        "SELECT id,id AS task_id,scope,project_id,title,substr(goal,1,240) AS goal,kind,status,revision,updated_at,current_execution_id,candidate_report_id FROM tasks WHERE {where_clause}"
    );
    if let Some(cursor) = after(p)? {
        let (at, id) = cursor
            .split_once(':')
            .ok_or_else(|| anyhow!("invalid task cursor"))?;
        args.push(Sql::Integer(at.parse()?));
        args.push(Sql::Text(id.into()));
        sql.push_str(" AND (updated_at,id)<(?,?)");
    }
    let lim = page_size(p)?;
    args.push(Sql::Integer(lim + 1));
    sql.push_str(" ORDER BY updated_at DESC,id DESC LIMIT ?");
    let mut rows = jsonrows(c, &sql, params_from_iter(args.iter()))?;
    let more = rows.len() > lim as usize;
    rows.truncate(lim as usize);
    let cursor = more
        .then(|| {
            let last = &rows[rows.len() - 1];
            encode(
                p,
                &format!("{}:{}", last["updated_at"], last["id"].as_str().unwrap()),
            )
        })
        .transpose()?;
    label_rows(c, &mut rows)?;
    Ok(json!({"rows":rows,"total":total,"next_cursor":cursor}))
}
fn attention(c: Db<'_>, p: &Value) -> Result<Value> {
    let sql="SELECT *,printf('%020d:%s',updated_at,id) AS page_anchor FROM (
SELECT q.id,'question' AS type,e.text AS title,q.task_id,q.revision,e.reply_to AS source_event_id,NULL AS report_id,e.execution_id,e.received_at AS updated_at,q.item_id,coalesce(t.scope,e.visibility_scope) AS scope FROM questions q JOIN events e ON e.id=q.id LEFT JOIN tasks t ON t.id=q.task_id WHERE q.state='open' AND (q.task_id IS NULL OR t.revision=q.revision)
UNION ALL SELECT t.candidate_report_id,'review',t.title,t.id,t.revision,t.origin_event_id,t.candidate_report_id,t.current_execution_id,t.updated_at,x.item_id,t.scope FROM tasks t JOIN executions x ON x.id=t.current_execution_id WHERE t.status='review' AND x.execution_status='completed'
UNION ALL SELECT x.id,'unknown','Unconfirmed execution',x.task_id,x.task_revision,x.origin_event_id,NULL,x.id,x.prepared_at,x.item_id,a.scope FROM executions x JOIN assignments a ON a.id=x.assignment_id
WHERE a.state!='retired' AND (x.dispatch_status='unknown' OR (x.dispatch_status='accepted' AND (x.execution_status='unknown' OR x.delivery_status='unknown')))) att WHERE (?1 IS NULL OR att.scope=?1) AND (?2 IS NULL OR EXISTS(SELECT 1 FROM tasks t WHERE t.id=att.task_id AND t.project_id=?2)) AND (?3 IS NULL OR EXISTS(SELECT 1 FROM tasks t WHERE t.id=att.task_id AND t.status=?3)) AND (?4 IS NULL OR instr(lower(att.title),lower(?4))>0)";
    let mut args = vec![
        arg(p, "scope"),
        arg(p, "project_id"),
        arg(p, "status"),
        arg(
            p,
            if p.get("search").is_some() {
                "search"
            } else {
                "query"
            },
        ),
    ];
    let sql = sql.to_owned() + &tag_filter(p, "att.task_id", &mut args)?;
    let mut page = pages(c, p, &sql, args)?;
    if let Some(rows) = page["rows"].as_array_mut() {
        label_rows(c, rows)?;
    }
    Ok(page)
}
pub(super) fn projects(c: Db<'_>, p: &Value) -> Result<Value> {
    pages(c, p, "SELECT *,id AS page_anchor FROM projects", vec![])
}
pub(super) fn reports(c: Db<'_>, p: &Value) -> Result<Value> {
    pages(
        c,
        p,
        "SELECT id,id AS report_id,source_event_id,execution_id,task_revision,kind,substr(summary,1,240) AS summary,created_at,printf('%020d:%s',created_at,id) AS page_anchor FROM reports WHERE task_id=?1",
        vec![Sql::Text(s(p, "task_id")?.into())],
    )
}
/// The existing Scheduled work filter is a list of actual plans, including
/// reminders without a task. Linked schedules retain their Task detail.
fn schedules_page(c: Db<'_>, p: &Value) -> Result<Value> {
    let status = "CASE WHEN s.end_requested=1 THEN 'ended' WHEN s.enabled=1 THEN 'active' ELSE 'inactive' END";
    let mut sql = format!(
        "SELECT s.*,s.id AS schedule_id,'schedule' AS type,t.title AS task_title,t.project_id,t.revision AS task_revision,t.status AS task_status,t.scope,coalesce(json_extract(s.action,'$.message'),t.title,'Reminder') AS title,{status} AS status,s.id AS page_anchor FROM schedules s LEFT JOIN tasks t ON t.id=s.task_id WHERE 1"
    );
    let mut args = vec![];
    for (key, field) in [("scope", "t.scope"), ("project_id", "t.project_id")] {
        if let Some(v) = opt(p, key) {
            sql.push_str(&format!(" AND {field}=?"));
            args.push(Sql::Text(v.into()));
        }
    }
    if p["no_project"] == true {
        sql.push_str(" AND t.project_id IS NULL");
    }
    if let Some(v) = opt(p, "status") {
        sql.push_str(&format!(" AND ({status}=? OR t.status=?)"));
        args.extend([Sql::Text(v.into()), Sql::Text(v.into())]);
    }
    if let Some(q) = opt(p, "search") {
        sql.push_str(" AND instr(lower(coalesce(t.title,'') || ' ' || coalesce(json_extract(s.action,'$.message'),'')),lower(?))>0");
        args.push(Sql::Text(q.into()));
    }
    sql.push_str(&tag_filter(p, "s.task_id", &mut args)?);
    let mut page = pages(c, p, &sql, args)?;
    if let Some(rows) = page["rows"].as_array_mut() {
        label_rows(c, rows)?;
        for row in rows {
            let effect: Value = serde_json::from_str(s(row, "action")?)?;
            let stale =
                effect["kind"] == "execute" && effect["approved_revision"] != row["task_revision"];
            row["actions"] = json!(if row["end_requested"] == 1
                || matches!(opt(row, "task_status"), Some("done" | "cancelled"))
            {
                vec![]
            } else if row["enabled"] == 1 {
                vec!["pause_schedule", "stop_schedule"]
            } else if stale {
                vec![]
            } else {
                vec!["resume_schedule"]
            });
        }
    }
    Ok(page)
}
pub(super) fn detail(c: Db<'_>, tid: &str) -> Result<Value> {
    let mut v = one(c, "SELECT *,id AS task_id FROM tasks WHERE id=?", [tid])?;
    v["tags"] = tags::read(c, tid)?;
    let mut actions = vec![];
    if v["status"] != "cancelled" && v["status"] != "done" {
        actions.push("cancel");
    }
    if let Some(x) = opt(&v, "current_execution_id") {
        let rec = one(
            c,
            "SELECT id,dispatch_status,execution_status,delivery_status,host_revision,execution_turn_id,target_session_id,stop_requested,dispatch_origin FROM executions WHERE id=?",
            [x],
        )?;
        if v["status"] == "review" && rec["execution_status"] == "completed" {
            actions.extend(["approve", "rework"]);
        }
        v["execution"] = rec;
    }
    let selected = opt(&v, "candidate_report_id")
        .or_else(|| opt(&v, "accepted_report_id"))
        .map(str::to_owned);
    let latest = if let Some(r) = selected {
        Some(one(
            c,
            "SELECT id,kind,summary,evidence,created_at FROM reports WHERE id=?",
            [r],
        )?)
    } else {
        jsonrows(c,"SELECT id,kind,summary,evidence,created_at FROM reports WHERE execution_id=? AND task_id=? AND task_revision=? ORDER BY created_at DESC,rowid DESC LIMIT 1",params![opt(&v,"current_execution_id"),tid,n(&v,"revision")?])?.pop()
    };
    v["latest_report"] = if let Some(mut r) = latest {
        let available =
            crate::knowledge::report_evidence_current(c, s(&v, "scope")?, s(&r, "id")?)?;
        r["available"] = json!(available);
        if available {
            r["evidence"] = serde_json::from_str(s(&r, "evidence")?)?;
        } else {
            r["summary"] =
                json!("Report evidence is no longer current; verify the original result.");
            r["evidence"] = json!([]);
            actions.retain(|action| *action != "approve");
        }
        r
    } else {
        Value::Null
    };
    for f in ["acceptance", "constraints", "executor"] {
        v[f] = serde_json::from_str(s(&v, f)?)?;
    }
    if let Some(executor) = v["executor"].as_object_mut() {
        executor.remove("approved_spec");
    }
    v["related"] = json!(jsonrows(
        c,
        "SELECT event_id,item_id,relation,task_revision FROM task_inputs WHERE task_id=? ORDER BY rowid DESC LIMIT 40",
        [tid]
    )?);
    let mut schedules = jsonrows(
        c,
        "SELECT id,spec,action,enabled,epoch,next_due_at,end_at,last_outcome,last_checked_at,end_requested FROM schedules WHERE task_id=? ORDER BY next_due_at IS NULL,next_due_at,id",
        [tid],
    )?;
    if v["status"] != "cancelled" && v["status"] != "done" && !schedules.is_empty() {
        if v["kind"] == "ongoing" && schedules.iter().any(|s| s["end_requested"] != 1) {
            actions.push("end_monitoring");
        }
        for schedule in &mut schedules {
            let effect: Value = serde_json::from_str(s(schedule, "action")?)?;
            let stale = effect["kind"] == "execute" && effect["approved_revision"] != v["revision"];
            let row_actions: &[&str] = if schedule["end_requested"] == 1 {
                &[]
            } else if schedule["enabled"] == 1 {
                &["pause_schedule", "stop_schedule"]
            } else if stale {
                &[]
            } else {
                &["resume_schedule"]
            };
            for action in row_actions {
                if !actions.contains(action) {
                    actions.push(action);
                }
            }
            schedule["actions"] = json!(row_actions);
        }
    } else {
        for schedule in &mut schedules {
            schedule["actions"] = json!([]);
        }
    }
    v["schedules"] = json!(schedules);
    v["trigger_count"] = json!(c.query_row(
        "SELECT count(*) FROM triggers WHERE task_id=?",
        [tid],
        |r| r.get::<_, i64>(0)
    )?);
    v["actions"] = json!(actions);
    Ok(v)
}
fn trace(c: Db<'_>, p: &Value) -> Result<Value> {
    let source = opt(p, "source_event_id");
    let task = opt(p, "task_id");
    let exec = opt(p, "execution_id").or_else(|| opt(p, "exec_id"));
    ensure!(
        [source, task, exec].iter().filter(|v| v.is_some()).count() == 1,
        "exactly one trace target required"
    );
    let sql="SELECT *,printf('%020d:%s',received_at,id) AS page_anchor FROM (
 SELECT id,kind AS type,substr(text,1,240) AS title,received_at,coalesce(reply_to,id) AS source_event_id,task_id,execution_id,NULL AS host_revision FROM events
 UNION ALL SELECT id,'execution',execution_status,prepared_at,origin_event_id,task_id,id,host_revision FROM executions
 UNION ALL SELECT id,'report',substr(summary,1,240),created_at,source_event_id,task_id,execution_id,NULL FROM reports) a WHERE (?1 IS NOT NULL AND (id=?1 OR source_event_id=?1)) OR (?2 IS NOT NULL AND (task_id=?2 OR id IN(SELECT event_id FROM task_inputs WHERE task_id=?2))) OR (?3 IS NOT NULL AND execution_id=?3)";
    pages(
        c,
        p,
        sql,
        [source, task, exec]
            .map(|v| v.map(|s| Sql::Text(s.into())).unwrap_or(Sql::Null))
            .to_vec(),
    )
}
pub(super) fn query(c: Db<'_>, action: &str, p: &Value) -> Result<Value> {
    match action {
        "chat_page" => {
            fields(p, "before_seq after_seq limit filter thread_id")?;
            ensure!(
                p["before_seq"].is_null() || p["after_seq"].is_null(),
                "choose one chat boundary"
            );
            let lim = page_size(p)?;
            let thread = opt(p, "thread_id").unwrap_or(MAIN_THREAD);
            let filter = opt(p, "filter");
            let cols = "id AS event_id,seq,thread_id,kind,direction,text,item_id,task_id,execution_id,report_id,received_at,reply_to,state,deleted,json_extract(payload,'$.evidence_refs') AS evidence_refs";
            let asc = p["after_seq"].as_i64().is_some();
            let mut args = vec![Sql::Text(thread.into())];
            let mut sql = format!(
                "SELECT {cols} FROM events WHERE thread_id=? AND direction IN('user','reply')"
            );
            // A concrete boundary allows SQLite to seek on events_thread.
            for (key, predicate) in [("before_seq", " AND seq<?"), ("after_seq", " AND seq>?")] {
                if let Some(seq) = p[key].as_i64() {
                    sql.push_str(predicate);
                    args.push(Sql::Integer(seq));
                }
            }
            if let Some(kind) = filter {
                sql.push_str(" AND kind=?");
                args.push(Sql::Text(kind.into()));
            }
            sql.push_str(if asc {
                " ORDER BY seq ASC LIMIT ?"
            } else {
                " ORDER BY seq DESC LIMIT ?"
            });
            args.push(Sql::Integer(lim + 1));
            let mut rows = jsonrows(c, &sql, params_from_iter(args.iter()))?;
            let more = rows.len() > lim as usize;
            rows.truncate(lim as usize);
            for row in &mut rows {
                if let Some(refs) = row["evidence_refs"].as_str() {
                    row["evidence_refs"] = serde_json::from_str(refs)?;
                } else {
                    row.as_object_mut().unwrap().remove("evidence_refs");
                }
            }
            if !asc {
                rows.reverse();
            }
            Ok(
                json!({"before_seq":rows.first().map(|r|&r["seq"]),"after_seq":rows.last().map(|r|&r["seq"]),"has_more":more,"rows":rows}),
            )
        }
        "work_page" => match opt(p, "mode").unwrap_or("tasks") {
            "tasks" => tasks_page(c, p),
            "schedules" => schedules_page(c, p),
            "attention" => attention(c, p),
            _ => bail!("unknown work mode"),
        },
        "projects" => projects(c, p),
        "status" => {
            let q = one(
                c,
                "SELECT count(CASE WHEN priority=1 THEN 1 END) AS p1,count(CASE WHEN priority=2 THEN 1 END) AS p2,min(CASE WHEN priority=2 THEN received_at END) AS oldest_must_deliver_at FROM events WHERE state='pending' AND priority IN(1,2)",
                [],
            )?;
            Ok(json!({"db":"ready","queue":q}))
        }
        "message_status" => {
            fields(p, "message_id operation_id")?;
            let row = if let Some(op) = opt(p, "operation_id") {
                let result: Option<String> = c
                    .query_row(
                        "SELECT result FROM operations WHERE logical_key=?",
                        [key(&["client", op])],
                        |r| r.get(0),
                    )
                    .optional()?;
                match result {
                    Some(v) => {
                        let mut v: Value = serde_json::from_str(&v)?;
                        if let Some(e) = opt(&v, "event_id") {
                            v["state"] = lookup_existing(c, e)?["state"].clone();
                        }
                        Some(v)
                    }
                    None => None,
                }
            } else {
                jsonrows(
                    c,
                    "SELECT id AS event_id,seq,thread_id,kind,state FROM events WHERE id=?",
                    [s(p, "message_id")?],
                )?
                .pop()
            };
            Ok(row.unwrap_or_else(|| json!({"state":"unknown"})))
        }
        "locate" => {
            let rf = &p["ref"];
            let id = s(rf, "id")?;
            match s(rf, "type")? {
                "message" | "event" | "question" => one(
                    c,
                    "SELECT id,thread_id,seq,item_id,task_id,execution_id,deleted FROM events WHERE id=?",
                    [id],
                ),
                "execution" => one(
                    c,
                    "SELECT id AS execution_id,task_id,origin_event_id AS source_event_id FROM executions WHERE id=?",
                    [id],
                ),
                "task" => one(c, "SELECT id AS task_id FROM tasks WHERE id=?", [id]),
                "report" => one(
                    c,
                    "SELECT id AS report_id,task_id,execution_id,source_event_id FROM reports WHERE id=?",
                    [id],
                ),
                _ => bail!("unsupported reference"),
            }
        }
        "report_list" => reports(c, p),
        "task_detail" => detail(c, s(p, "task_id")?),
        "trace_page" => trace(c, p),
        _ => bail!("unsupported IPC method: {action}"),
    }
}
