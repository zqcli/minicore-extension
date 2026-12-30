//! Task, roster and report mutations. Host I/O never runs inside these transactions.
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE};

pub(super) fn verify_project(c: &Connection, mid: &str, scope: &str) -> Db<()> {
    let project: Option<String> = c.query_row("SELECT coalesce(b.project_scope, CASE WHEN m.thread_id LIKE 'project:%' THEN substr(m.thread_id,9) END)
         FROM chat_messages m LEFT JOIN thread_bindings b ON b.request_id=m.id
         WHERE m.id=? AND m.direction='user'", [mid], |r| r.get(0))?;
    if project.as_deref().is_some_and(|p| p != scope) {
        return Err("authorization message belongs to a different project".into());
    }
    Ok(())
}

fn require_user(c: &Connection, source: &Value, scope: Option<&str>) -> Db<()> {
    if source["chat_source"] != true {
        return Err("claimed user source_message_id required".into());
    }
    let [sid, tid, _] = identity(source)?;
    let mid = s(source, "source_message_id");
    verify_claimed_router_user_in_tx(c, sid, tid, mid)?;
    if let Some(scope) = scope {
        verify_project(c, mid, scope)?;
    }
    Ok(())
}

fn require_source(c: &Connection, source: &Value, scope: Option<&str>) -> Db<()> {
    if source["chat_source"] == true {
        return require_user(c, source, scope);
    }
    if source["channel"] == "ui_operator" {
        return Ok(());
    }
    if source["source_position"].is_i64() {
        let _ = identity(source)?;
        return Ok(());
    }
    Err("claimed user source_message_id required".into())
}

// Within the current dispatch, progress and peer waiting do not replace a deliverable.
fn ready(c: &Connection, task_id: &str, expected: Option<&str>) -> Db<Value> {
    let r = one(
        c,
        &format!(
            "SELECT r.id,r.assignment_id,r.kind,a.worker_session_id
         FROM reports r JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=r.task_id
         WHERE t.id=? AND {}",
            approvable_report_sql()
        ),
        [task_id],
    )?;
    if r["kind"] != "ready" || expected.is_some_and(|id| r["id"] != id) {
        return Err("no matching current approvable ready report".into());
    }
    Ok(r)
}

fn approve(c: &Connection, task_id: &str, report: &Value, ts: i64) -> Db<Value> {
    c.execute(
        "UPDATE tasks SET status='done',blocked_reason=NULL,updated_at=?,accepted_assignment_id=?,accepted_report_id=? WHERE id=?",
        params![ts, s(report, "assignment_id"), s(report, "id"), task_id],
    )?;
    revoke_review_grants_for_task(c, task_id, ts)?;
    close_assignments_for_task(c, task_id, "ended", ts)?;
    task_row(c, task_id)
}

fn consume_grant(
    c: &Connection,
    task_id: &str,
    rid: &str,
    reviewer_rid: &str,
    source: &Value,
) -> Db<Value> {
    let [sid, tid, _] = identity(source)?;
    let grant = required(one(c, "SELECT g.* FROM task_review_grants g JOIN tasks t ON t.id=g.task_id
         JOIN assignments a ON a.id=g.reviewer_assignment_id JOIN tasks rt ON rt.id=a.task_id
         WHERE g.task_id=?1 AND g.status='active' AND g.scope=t.scope AND t.revision=g.authorized_revision
         AND a.status='active' AND lower(a.role)='reviewer' AND a.worker_session_id=g.reviewer_worker_session_id
         AND rt.id=g.reviewer_task_id AND rt.scope=g.scope AND rt.revision=g.reviewer_revision
         AND EXISTS(SELECT 1 FROM settings WHERE key='router_session' AND value=?2)
         AND EXISTS(SELECT 1 FROM chat_messages WHERE direction='report' AND event_kind='worker_report'
             AND claim_session=?2 AND claim_turn=?3 AND state='claimed' AND report_id IN (?4,?5))
         AND EXISTS(SELECT 1 FROM review_coverage v JOIN reports r ON r.id=v.reviewer_report_id
             JOIN delegation_runs d ON d.id=r.run_id
             WHERE v.reviewer_report_id=?5 AND v.target_report_id=?4 AND r.assignment_id=a.id
               AND r.seq>g.authorized_after_report_seq AND d.accepted_at>=g.authorized_at)",
        [task_id, sid, tid, rid, reviewer_rid])?, "active review grant with claimed trigger and explicit coverage")?;
    let target = ready(c, task_id, Some(rid))?;
    let reviewer_task_id = s(&grant, "reviewer_task_id");
    let reviewer = ready(c, reviewer_task_id, Some(reviewer_rid))?;
    if reviewer["assignment_id"] != grant["reviewer_assignment_id"]
        || target["worker_session_id"] == reviewer["worker_session_id"]
    {
        return Err(
            "review must come from a different authorized Worker dispatched after authorization"
                .into(),
        );
    }
    let ts = now();
    c.execute("UPDATE task_review_grants SET status='consumed',consumed_report_id=?,consumed_reviewer_report_id=?,updated_at=? WHERE task_id=? AND status='active'", params![rid, reviewer_rid, ts, task_id])?;
    // Approving the target can revoke the reverse edge of a legacy review cycle.
    let reviewer_has_own_grant: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_review_grants WHERE task_id=?1 AND status='active')",
        [reviewer_task_id],
        |row| row.get(0),
    )?;
    let approved = approve(c, task_id, &target, ts)?;
    let remaining: i64 = c.query_row(
        "SELECT count(*) FROM task_review_grants WHERE reviewer_assignment_id=?1 AND status='active'",
        [s(&grant, "reviewer_assignment_id")],
        |row| row.get(0),
    )?;
    // The grant and ready() above pin the independent reviewer's revision,
    // review status and current report throughout this write transaction.
    if remaining == 0 && !reviewer_has_own_grant {
        approve(c, reviewer_task_id, &reviewer, ts)?;
    }
    Ok(approved)
}

impl Store {
    pub fn create_task(
        &self,
        title: &str,
        goal: &str,
        acc: &Value,
        scope: &str,
        status: &str,
        source: &Value,
    ) -> Result<Value, String> {
        let args = json!(["task.create", title, goal, acc, scope, status]);
        self.mutation(source, args, |c| {
            text(title, "title", 512)?;
            text(goal, "goal", 16384)?;
            let scope = validate_project_scope(scope)?;
            if !matches!(status, "todo" | "backlog") {
                return Err("new tasks must be todo or backlog".into());
            }
            if source["chat_source"] == true {
                require_user(c, source, Some(scope))?;
            } else {
                let old = prior(c, "tasks", source)?;
                if !old.is_null() {
                    return Ok(dupe(old));
                }
            }
            let id = random_hex::<16>()?;
            let ts = now();
            c.execute(
                "INSERT INTO tasks(id,title,goal,acceptance,scope,status,source,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                params![
                    id,
                    title,
                    goal,
                    acceptance(acc)?,
                    scope,
                    status,
                    encode(source)?,
                    ts,
                    ts
                ],
            )?;
            link_task_source(c, &id, source)?;
            task_row(c, &id)
        })
    }

    pub fn update_task(
        &self,
        task_id: &str,
        changes: &Value,
        report_id: Option<&str>,
        reviewer_report_id: Option<&str>,
        source: &Value,
    ) -> Result<Value, String> {
        let args = json!([
            "task.update",
            task_id,
            changes,
            report_id,
            reviewer_report_id
        ]);
        self.mutation(source, args, |c| {
            if reviewer_report_id.is_some()
                || (source["chat_source"] == true && s(source, "source_message_id").is_empty())
            {
                if *changes != json!({"status":"done"})
                    || source["chat_source"] != true
                    || !s(source, "source_message_id").is_empty()
                {
                    return Err("only review-grant approval may omit source_message_id".into());
                }
                return consume_grant(
                    c,
                    task_id,
                    report_id.ok_or("report_id required")?,
                    reviewer_report_id.ok_or("reviewer_report_id required")?,
                    source,
                );
            }
            let old = task_row(c, task_id)?;
            require_source(c, source, Some(s(&old, "scope")))?;
            let fields = changes
                .as_object()
                .filter(|m| !m.is_empty())
                .ok_or("invalid task changes")?;
            let mut task = old.clone();
            for (k, v) in fields {
                task[k] = v.clone();
                match k.as_str() {
                    "acceptance" => {
                        if v.is_null() {
                            task[k] = json!([]);
                        }
                    }
                    "status" if STATES.contains(&s(changes, k)) => (),
                    "blocked_reason" if v.is_null() => (),
                    "scope" => task[k] = json!(validate_project_scope(s(changes, k))?),
                    "goal" => text(s(changes, k), k, 16384)?,
                    "title" => text(s(changes, k), k, 512)?,
                    "blocked_reason" => text(s(changes, k), k, 4096)?,
                    _ => return Err("invalid task changes".into()),
                }
            }
            let status = s(&task, "status");
            let changed = ["title", "goal", "scope", "acceptance"]
                .iter()
                .any(|&k| task[k] != old[k]);
            let reopened = old["status"] != status
                && dispatchable_status(status)
                && matches!(
                    s(&old, "status"),
                    "review" | "done" | "cancelled" | "backlog"
                );
            let bump =
                changed || reopened || (status == "cancelled" && old["status"] != "cancelled");
            let closed = matches!(status, "done" | "cancelled");
            let ts = now();
            link_task_source(c, task_id, source)?;
            if report_id.is_some() && (status != "done" || changed) {
                return Err("invalid approval report arguments".into());
            }
            if status == "done" && !changed && (old["status"] == "review" || report_id.is_some()) {
                return approve(c, task_id, &ready(c, task_id, report_id)?, ts);
            }
            c.execute(
                "UPDATE tasks SET title=?1,goal=?2,acceptance=?3,scope=?4,status=?5,blocked_reason=?6,
                revision=revision+?7,updated_at=?8,
                accepted_assignment_id=CASE WHEN ?5='done' AND ?7=0 THEN accepted_assignment_id END,
                accepted_report_id=CASE WHEN ?5='done' AND ?7=0 THEN accepted_report_id END WHERE id=?9",
                params![
                    s(&task, "title"),
                    s(&task, "goal"),
                    acceptance(&task["acceptance"])?,
                    s(&task, "scope"),
                    status,
                    task["blocked_reason"].as_str().filter(|_| !closed),
                    bump,
                    ts,
                    task_id
                ],
            )?;
            if bump || closed || status == "backlog" {
                revoke_review_grants_for_task(c, task_id, ts)?;
            }
            if closed || task["scope"] != old["scope"] || status == "backlog" {
                close_assignments_for_task(
                    c,
                    task_id,
                    if status == "cancelled" {
                        "cancelled"
                    } else {
                        "ended"
                    },
                    ts,
                )?;
            }
            task_row(c, task_id)
        })
    }

    pub fn authorize_review(
        &self,
        task_id: &str,
        reviewer_assignment_id: &str,
        source: &Value,
    ) -> Result<Value, String> {
        let args = json!(["task.authorize_review", task_id, reviewer_assignment_id]);
        self.mutation(source, args, |c| {
            let mid = s(source, "source_message_id");
            let task = task_row(c, task_id)?;
            let scope = validate_project_scope(s(&task, "scope"))?;
            require_user(c, source, Some(scope))?;
            let ts = now();
            let n = c.execute("INSERT INTO task_review_grants(task_id,scope,authorized_revision,reviewer_assignment_id,
                 reviewer_worker_session_id,reviewer_task_id,reviewer_revision,source_message_id,status,
                 authorized_after_report_seq,authorized_at,created_at,updated_at)
                 SELECT t.id,t.scope,t.revision,a.id,a.worker_session_id,rt.id,rt.revision,?3,'active',
                     (SELECT coalesce(max(seq),0) FROM reports),?4,?4,?4
                 FROM tasks t JOIN assignments ta ON ta.task_id=t.id JOIN assignments a ON a.id=?2
                 JOIN tasks rt ON rt.id=a.task_id
                 WHERE t.id=?1 AND t.scope=rt.scope AND a.status='active' AND ta.status='active'
                 AND lower(a.role)='reviewer' AND a.worker_session_id!=ta.worker_session_id
                 AND t.status IN ('todo','in_progress','review') AND rt.status IN ('todo','in_progress','review')
                 ON CONFLICT(task_id) DO UPDATE SET scope=excluded.scope,authorized_revision=excluded.authorized_revision,
                   reviewer_assignment_id=excluded.reviewer_assignment_id,reviewer_worker_session_id=excluded.reviewer_worker_session_id,
                   reviewer_task_id=excluded.reviewer_task_id,reviewer_revision=excluded.reviewer_revision,
                   source_message_id=excluded.source_message_id,status='active',consumed_report_id=NULL,consumed_reviewer_report_id=NULL,
                   authorized_after_report_seq=excluded.authorized_after_report_seq,authorized_at=?4,updated_at=?4", params![task_id, reviewer_assignment_id, mid, ts])?;
            if n != 1 {
                return Err("review requires distinct active Workers and an active reviewer in the same project".into());
            }
            let grant = one(c, "SELECT * FROM task_review_grants WHERE task_id=?", [task_id])?;
            // UNION also terminates when the ledger already contains a cycle.
            if c.query_row(
                "WITH RECURSIVE chain(tid) AS (
                    SELECT ?1 UNION
                    SELECT g.task_id FROM task_review_grants g JOIN chain c ON g.reviewer_task_id=c.tid
                    WHERE g.status='active'
                ) SELECT EXISTS(SELECT 1 FROM chain WHERE tid=?2)",
                [task_id, s(&grant, "reviewer_task_id")],
                |row| row.get::<_, bool>(0),
            )? {
                return Err("circular review authorization is forbidden".into());
            }
            Ok(grant)
        })
    }

    pub fn revoke_review(&self, task_id: &str, source: &Value) -> Result<Value, String> {
        self.mutation(source, json!(["task.revoke_review", task_id]), |c| {
            require_user(c, source, Some(s(&task_row(c, task_id)?, "scope")))?;
            let n = c.execute("UPDATE task_review_grants SET status='revoked',updated_at=? WHERE task_id=? AND status='active'", params![now(), task_id])?;
            Ok(json!({"task_id":task_id,"revoked":n==1}))
        })
    }

    pub fn approve_task_with_report(
        &self,
        task_id: &str,
        expected_revision: i64,
        report_id: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            if task_row(c, task_id)?["revision"] != expected_revision {
                return Err("task revision conflict".into());
            }
            let report = ready(c, task_id, report_id)?;
            let mut result = approve(c, task_id, &report, now())?;
            result["operator_source"] = ui_operator_source("approve_task");
            result["approved_report_id"] = report["id"].clone();
            Ok(result)
        })
    }

    pub fn cancel_task_ui(
        &self,
        task_id: &str,
        expected_revision: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let task = task_row(c, task_id)?;
            if expected_revision.is_some_and(|r| task["revision"] != r) {
                return Err("task revision conflict".into());
            }
            if matches!(s(&task, "status"), "done" | "cancelled") {
                return Err("task already in terminal status".into());
            }
            let targets = rows(c, "SELECT d.id run_id,d.host_id,d.host_incarnation,d.task_message_id,d.execution_turn_id,
                a.id assignment_id,a.host_session_id,a.worker_profile,w.binding_revision FROM delegation_runs d JOIN assignments a ON a.id=d.assignment_id
                JOIN worker_sessions w ON w.id=a.worker_session_id
                WHERE a.task_id=? AND a.status IN ('active','retiring') AND d.execution_status IN ('queued','running','unknown')", [task_id])?;
            let ts = now();
            c.execute("UPDATE tasks SET status='cancelled',blocked_reason=NULL,revision=revision+1,accepted_assignment_id=NULL,accepted_report_id=NULL,updated_at=? WHERE id=?", params![ts, task_id])?;
            revoke_review_grants_for_task(c, task_id, ts)?;
            close_assignments_for_task(c, task_id, "cancelled", ts)?;
            let mut task = task_row(c, task_id)?;
            task["operator_source"] = ui_operator_source("cancel_task");
            task["cancel_reason"] = json!(reason.map(|r| truncate_chars(r.trim(), 1024)));
            Ok(json!({"task":task,"cancel_targets":targets}))
        })
    }
}

// The same report and peer summary is used by task search, the inbox and the peer directory.
fn assignment_sql() -> String {
    format!("SELECT a.*,a.id assignment_id,a.status assignment_status,t.scope,t.title task_title,t.status task_status,
        t.revision task_revision,w.worker_key,w.host_id,r.kind last_report_kind,r.waiting_for,substr(r.summary,1,120) last_report_summary,
        (SELECT count(*) FROM peer_observations p WHERE (p.from_assignment_id=a.id OR p.to_assignment_id=a.id)
         AND p.state IN ('accepted','bound')) peer_msg_count
        FROM assignments a JOIN tasks t ON t.id=a.task_id JOIN worker_sessions w ON w.id=a.worker_session_id
        LEFT JOIN reports r ON r.seq=(SELECT r.seq FROM reports r WHERE r.assignment_id=a.id AND {} ORDER BY r.seq DESC LIMIT 1)", current_report_sql())
}

pub(super) fn assignment(c: &Connection, id: &str) -> Db<Value> {
    required(
        one(c, &format!("{} WHERE a.id=?", assignment_sql()), [id])?,
        "assignment",
    )
}

pub(super) fn active_assignments(
    c: &Connection,
    scope: Option<&str>,
    limit: i64,
) -> Db<Vec<Value>> {
    rows(
        c,
        &format!(
            "{} WHERE a.status='active' AND (?1 IS NULL OR t.scope=?1) ORDER BY a.updated_at DESC,a.rowid DESC LIMIT ?2",
            assignment_sql()
        ),
        params![scope, limit],
    )
}

fn enrich_task(c: &Connection, row: &mut Value) -> Db<()> {
    let latest = one(
        c,
        &format!(
            "{} WHERE a.task_id=? ORDER BY a.rowid DESC LIMIT 1",
            assignment_sql()
        ),
        [s(row, "id")],
    )?;
    for key in [
        "assignment_id",
        "assignment_status",
        "worker_session_id",
        "host_session_id",
        "worker_profile",
        "worker_key",
        "role",
        "label",
        "last_report_kind",
        "waiting_for",
        "last_report_summary",
        "peer_msg_count",
    ] {
        row[key] = latest[key].clone();
    }
    if latest.is_null() {
        row["peer_msg_count"] = json!(0);
    }
    Ok(())
}

pub(super) fn roster(c: &Connection, scope: Option<&str>, include_retired: bool) -> Db<Vec<Value>> {
    rows(c, "SELECT w.*,a.id assignment_id,a.task_id,a.status assignment_status FROM worker_sessions w
        LEFT JOIN assignments a ON a.worker_session_id=w.id AND a.status IN ('active','retiring')
        WHERE (?1 IS NULL OR w.project_scope=?1) AND (?2 OR w.lifecycle!='retired') ORDER BY w.project_scope,w.worker_key,w.rowid DESC", params![scope, include_retired])
}

impl Store {
    pub fn get_task(&self, task_id: &str) -> Result<Value, String> {
        self.read(|db| {
            let c = db.unchecked_transaction()?;
            let mut t = task_row(&c, task_id)?;
            enrich_task(&c, &mut t)?;
            Ok(t)
        })
    }

    pub fn search_tasks(
        &self,
        query: Option<&str>,
        scope: Option<&str>,
        status: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Value>, String> {
        self.read(|db| {
            validate_search(query, scope, status)?;
            let c = db.unchecked_transaction()?;
            let mut tasks = rows(
                &c,
                "SELECT * FROM tasks WHERE (?1 IS NULL OR scope=?1) AND (?2 IS NULL OR status=?2)
                AND (?3 IS NULL OR instr(lower(title),lower(?3)) OR instr(lower(goal),lower(?3)) OR id=?3)
                ORDER BY updated_at DESC,id DESC LIMIT ?4",
                params![scope, status, query, bounded(limit, 100)?],
            )?;
            for task in &mut tasks {
                enrich_task(&c, task)?;
            }
            Ok(tasks)
        })
    }

    pub fn task_summary(&self, scope: Option<&str>) -> Result<Value, String> {
        self.read(|db| {
            let c = db.unchecked_transaction()?;
            let counts = projection::task_counts(&c,scope,None)?;
            let mut data = serde_json::to_value(&counts)?;
            if let Some(obj) = data.as_object_mut() {obj.remove("total");obj.remove("blocked");}
            Ok(json!({"counts":data,"total":counts.total,"blocked":counts.blocked,"committed":counts.total-counts.backlog-counts.cancelled,
                "done":counts.done,"active_assignments":active_assignments(&c,scope,24)?}))
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn find_or_reserve_worker_session(
        &self,
        host_id: &str,
        project_scope: &str,
        worker_key: &str,
        worker_profile: &str,
        role: Option<&str>,
        label: Option<&str>,
        create_operation_id: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let scope = validate_project_scope(project_scope)?;
            text(host_id, "host_id", 512)?;
            text(worker_profile, "worker_profile", 256)?;
            text(create_operation_id, "create_operation_id", 512)?;
            let key = normalize_worker_key(Some(worker_key), role, label, worker_profile)?;
            let role = normalize_identity_field(role, "role", 64)?;
            let label = normalize_identity_field(label, "label", 128)?;
            let old = one(c, "SELECT * FROM worker_sessions WHERE host_id=? AND project_scope=? AND worker_key=? AND lifecycle!='retired'", [host_id, scope, &key])?;
            if !old.is_null() {
                if old["lifecycle"] != "ready" {
                    return Err(format!("Worker session is {}; reconcile before retrying", s(&old, "lifecycle")).into());
                }
                if old["worker_profile"] != worker_profile {
                    return Err("worker_key already bound to a different profile".into());
                }
                return Ok(json!({"action":"reused","worker_session":old}));
            }
            let id = random_hex::<16>()?;
            let ts = now();
            c.execute(
                "INSERT INTO worker_sessions(id,host_id,project_scope,worker_key,worker_profile,role,label,create_operation_id,lifecycle,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,'creating',?,?)",
                params![
                    id,
                    host_id,
                    scope,
                    key,
                    worker_profile,
                    role,
                    label,
                    create_operation_id,
                    ts,
                    ts
                ],
            )?;
            Ok(json!({"action":"reserved","worker_session":by_id(c,"worker_sessions",&id)?}))
        })
    }

    pub fn confirm_worker_session(
        &self,
        id: &str,
        create_operation_id: &str,
        host_session_id: &str,
        workspace: Option<&str>,
        binding_revision: i64,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(host_session_id, "host_session_id", 512)?;
            if binding_revision < 0 {
                return Err("invalid binding revision".into());
            }
            let n = c.execute(
                "UPDATE worker_sessions SET session_id=?,workspace=?,binding_revision=?,lifecycle='ready',updated_at=?
                WHERE id=? AND create_operation_id=? AND lifecycle IN ('creating','unknown')",
                params![
                    host_session_id,
                    workspace,
                    binding_revision,
                    now(),
                    id,
                    create_operation_id
                ],
            )?;
            if n != 1 {
                return Err("Worker reservation changed".into());
            }
            by_id(c, "worker_sessions", id)
        })
    }

    pub fn mark_worker_session_unknown(
        &self,
        id: &str,
        create_operation_id: &str,
    ) -> Result<(), String> {
        self.tx(|c| {
            if c.execute("UPDATE worker_sessions SET lifecycle='unknown',updated_at=? WHERE id=? AND create_operation_id=? AND lifecycle IN ('creating','unknown')", params![now(), id, create_operation_id])? != 1 {
                return Err("Worker reservation changed".into());
            }
            Ok(())
        })
    }

    pub fn retire_worker_session(
        &self,
        id_or_session_id: &str,
        expected_session_id: Option<&str>,
    ) -> Result<Value, String> {
        self.retire_worker(id_or_session_id, expected_session_id, None)
    }

    pub fn direct_watermark_for_session(&self, session_id: &str) -> Result<i64, String> {
        self.read(|c| {
            let (watermark, has_unknown): (i64, bool) = c.query_row(
                "SELECT coalesce(max(rowid), 0),
                        EXISTS(SELECT 1 FROM agent_direct_messages WHERE session_id=?1 AND state='unknown')
                 FROM agent_direct_messages WHERE session_id=?1",
                [session_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if has_unknown {
                return Err("Worker has an active or concurrent Direct send".into());
            }
            Ok(watermark)
        })
    }

    pub fn retire_worker_session_checked(
        &self,
        id_or_session_id: &str,
        expected_session_id: &str,
        expected_binding_revision: i64,
        expected_direct_watermark: i64,
    ) -> Result<Value, String> {
        self.retire_worker(
            id_or_session_id,
            Some(expected_session_id),
            Some((expected_binding_revision, expected_direct_watermark)),
        )
    }

    fn retire_worker(
        &self,
        id_or_session_id: &str,
        expected_session_id: Option<&str>,
        rotation_checks: Option<(i64, i64)>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let w = required(one(c, "SELECT * FROM worker_sessions WHERE id=?1 OR session_id=?1", [id_or_session_id])?, "worker session")?;
            if expected_session_id.is_some_and(|sid| w["session_id"] != sid)
                || rotation_checks.is_some_and(|(rev, _)| w["binding_revision"] != rev)
            {
                return Err("Worker session changed".into());
            }
            if w["lifecycle"] == "retired" {
                return Ok(dupe(w));
            }
            let id = s(&w, "id");
            let ts = now();
            let a = one(c, "SELECT * FROM assignments WHERE worker_session_id=? AND status IN ('active','retiring')", [id])?;
            if let Some((_, watermark)) = rotation_checks {
                if w["lifecycle"] != "ready" {
                    return Err("Worker session is not ready".into());
                }
                if (!a.is_null() && assignment_has_live_run(c, s(&a, "id"))?)
                    || c.query_row(
                        &format!("SELECT EXISTS(SELECT 1 FROM delegation_runs WHERE target_session_id=?1 AND NOT {SETTLED_RUN_SQL})
                            OR EXISTS(SELECT 1 FROM pending_agent_intents WHERE expected_session_id=?1 AND state IN ('prepared','gate_bound','unknown'))"),
                        [expected_session_id], |r| r.get::<_, bool>(0),
                    )?
                {
                    return Err("Worker has a live run or unresolved intent".into());
                }
                if c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM agent_direct_messages WHERE session_id=?1 AND state='unknown')
                        OR coalesce((SELECT max(rowid) FROM agent_direct_messages WHERE session_id=?1), 0) > ?2",
                    params![expected_session_id, watermark], |r| r.get::<_, bool>(0),
                )? {
                    return Err("Worker has an active or concurrent Direct send".into());
                }
            }
            if !a.is_null() {
                close_assignments_for_task(c, s(&a, "task_id"), "ended", ts)?;
            }
            revoke_review_grants_for_worker_session(c, id, ts)?;
            c.execute("UPDATE worker_sessions SET lifecycle='retired',updated_at=? WHERE id=?", params![ts, id])?;
            by_id(c, "worker_sessions", id)
        })
    }

    pub fn get_worker_session(&self, id: &str) -> Result<Value, String> {
        self.read(|c| by_id(c, "worker_sessions", id))
    }
    pub fn get_worker_session_by_host_session(
        &self,
        host_session_id: &str,
    ) -> Result<Value, String> {
        self.read(|c| {
            one(
                c,
                "SELECT * FROM worker_sessions WHERE session_id=?",
                [host_session_id],
            )
        })
    }
    pub fn find_worker_session(&self, id_or_session_id: &str) -> Result<Value, String> {
        self.read(|c| {
            one(
                c,
                "SELECT * FROM worker_sessions WHERE id=?1 OR session_id=?1",
                [id_or_session_id],
            )
        })
    }
    pub fn verify_claimed_user(
        &self,
        ctx: &Value,
        mid: &str,
        scope: Option<&str>,
    ) -> Result<(), String> {
        self.read(|c| {
            let [sid, tid] = turn(ctx)?;
            verify_claimed_router_user_in_tx(c, sid, tid, mid)?;
            if let Some(scope) = scope {
                verify_project(c, mid, scope)?;
            }
            Ok(())
        })
    }
    pub fn list_worker_sessions(
        &self,
        project_scope: Option<&str>,
        include_retired: bool,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| roster(c, project_scope, include_retired))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn bind_assignment(
        &self,
        task_id: &str,
        worker_session_id: &str,
        prompt: &str,
        role: Option<&str>,
        label: Option<&str>,
        defer_dispatch: bool,
        source: &Value,
    ) -> Result<Value, String> {
        let args = json!([
            "assignment.bind",
            task_id,
            worker_session_id,
            prompt,
            role,
            label,
            defer_dispatch
        ]);
        let write = |c: &Connection| -> Db<Value> {
            if prompt.len() > 32768 {
                return Err("assignment prompt too long".into());
            }
            if source["chat_source"] != true {
                let old = prior(c, "assignments", source)?;
                if !old.is_null() {
                    return Ok(dupe(assignment(c, s(&old, "id"))?));
                }
            }
            let task = task_row(c, task_id)?;
            if !dispatchable_status(s(&task, "status")) {
                return Err("task is not dispatchable".into());
            }
            let w = by_id(c, "worker_sessions", worker_session_id)?;
            if w["lifecycle"] != "ready" || w["project_scope"] != task["scope"] {
                return Err("a ready Worker in the task project is required".into());
            }
            if source["chat_source"] == true {
                require_user(c, source, Some(s(&task, "scope")))?;
            }
            let existing = one(
                c,
                "SELECT * FROM assignments WHERE status IN ('active','retiring') AND (task_id=? OR worker_session_id=?)",
                [task_id, worker_session_id],
            )?;
            if !existing.is_null() {
                return Err("task or Worker already has a live assignment".into());
            }
            let role = normalize_identity_field(role.or(w["role"].as_str()), "role", 64)?;
            let label = normalize_identity_field(label.or(w["label"].as_str()), "label", 128)?;
            let id = random_hex::<16>()?;
            let ts = now();
            c.execute(
                "INSERT INTO assignments(id,task_id,worker_session_id,host_session_id,worker_profile,role,label,prompt,source,source_user_message_id,status,created_at,updated_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,'active',?,?)",
                params![
                    id,
                    task_id,
                    worker_session_id,
                    s(&w, "session_id"),
                    s(&w, "worker_profile"),
                    role,
                    label,
                    prompt,
                    encode(source)?,
                    source["source_message_id"].as_str(),
                    ts,
                    ts
                ],
            )?;
            c.execute("UPDATE tasks SET status=CASE WHEN status='todo' THEN 'in_progress' ELSE status END,updated_at=? WHERE id=?", params![ts, task_id])?;
            link_task_source(c, task_id, source)?;
            assignment(c, &id)
        };
        // Both native and Chat tool calls bind before preparing an intent.
        // Only internal operations without a tool identity bypass the receipt.
        if source["chat_source"] != true
            && ["session_id", "turn_id", "call_id"]
                .iter()
                .any(|key| source[*key].is_null())
        {
            return self.tx(write);
        }
        self.call_tx(
            identity(source).map_err(err)?,
            "call",
            json!([source["source_message_id"], args]),
            write,
        )
    }

    pub fn retire_assignment(&self, assignment_id: &str, source: &Value) -> Result<Value, String> {
        self.mutation(source, json!(["assignment.retire", assignment_id]), |c| {
            let a = assignment(c, assignment_id)?;
            if source["chat_source"] == true {
                require_user(c, source, Some(s(&a, "scope")))?;
            }
            if a["status"] != "active" {
                return Ok(dupe(a));
            }
            close_assignments_for_task(c, s(&a, "task_id"), "ended", now())?;
            assignment(c, assignment_id)
        })
    }
    pub fn get_assignment(&self, id: &str) -> Result<Value, String> {
        self.read(|c| assignment(c, id))
    }
    pub fn active_assignment_for_task(&self, task_id: &str) -> Result<Value, String> {
        self.read(|c| {
            one(
                c,
                &format!(
                    "{} WHERE a.task_id=? AND a.status IN {LIVE_ASSIGNMENT_SQL}",
                    assignment_sql()
                ),
                [task_id],
            )
        })
    }
    pub fn active_assignment_for_host_session(
        &self,
        host_session_id: &str,
    ) -> Result<Value, String> {
        self.read(|c| {
            one(
                c,
                &format!(
                    "{} WHERE a.host_session_id=? AND a.status IN {LIVE_ASSIGNMENT_SQL}",
                    assignment_sql()
                ),
                [host_session_id],
            )
        })
    }
    pub fn list_assignments(
        &self,
        scope: Option<&str>,
        status: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| {
            rows(
                c,
                &format!("{} WHERE (?1 IS NULL OR t.scope=?1) AND (?2 IS NULL OR a.status=?2) ORDER BY a.updated_at DESC,a.rowid DESC LIMIT ?3", assignment_sql()),
                params![scope, status, bounded(limit, 100)?],
            )
        })
    }
    pub fn list_project_peers(&self, from_host_session_id: &str) -> Result<Value, String> {
        self.read(|db| {
            let c = db.unchecked_transaction()?;
            let from = required(one(&c,
                "SELECT a.id,w.project_scope,w.host_id FROM assignments a JOIN worker_sessions w ON w.id=a.worker_session_id
                 WHERE a.host_session_id=? AND a.status='active'", [from_host_session_id])?, "active assignment")?;
            let peers = rows(&c, &format!("SELECT assignment_id,task_id,task_title,host_session_id,role,label,last_report_kind,waiting_for FROM ({})
                WHERE status='active' AND scope=? AND host_id=? AND assignment_id!=? ORDER BY assignment_id", assignment_sql()),
                [s(&from, "project_scope"), s(&from, "host_id"), s(&from, "id")])?;
            Ok(json!({"project_scope":from["project_scope"],"assignment_id":from["id"],"peers":peers}))
        })
    }
}

fn report_sql() -> String {
    format!("SELECT r.*,r.task_revision revision,r.source_user_message_id source_message_id,
        t.title task_title,t.status task_status,a.status assignment_status,{} AS current,{} AS approvable,
        (SELECT json_group_array(target_report_id ORDER BY target_report_id) FROM review_coverage WHERE reviewer_report_id=r.id) reviewed_report_ids
        FROM reports r JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=r.task_id", current_report_sql(), approvable_report_sql())
}

pub(super) fn decode_report(row: &mut Value) -> Db<()> {
    row["approvable"] = json!(
        row["approvable"]
            .as_i64()
            .ok_or("invalid approvable flag")?
            != 0
    );
    row["reviewed_report_ids"] = serde_json::from_str(s(row, "reviewed_report_ids"))?;
    Ok(())
}

fn report(c: &Connection, id: &str) -> Db<Value> {
    let mut r = required(
        one(c, &format!("{} WHERE r.id=?", report_sql()), [id])?,
        "report",
    )?;
    decode_report(&mut r)?;
    Ok(r)
}

fn validate_search(query: Option<&str>, scope: Option<&str>, status: Option<&str>) -> Db<()> {
    if let Some(q) = query {
        text(q, "query", 1024)?;
    }
    if let Some(s) = scope {
        text(s, "scope", 512)?;
    }
    if status.is_some_and(|st| !STATES.contains(&st)) {
        return Err("invalid task status".into());
    }
    Ok(())
}

// Keyset pagination freezes the insertion high-water mark, including timestamp ties.
struct Page<'a> {
    since: Option<i64>,
    until: Option<i64>,
    order: &'a str,
    cursor: Option<&'a str>,
    limit: usize,
}
impl Page<'_> {
    fn load(
        self,
        c: &Connection,
        filters: Value,
        query: &str,
        mut p: Vec<Sql>,
        reports: bool,
    ) -> Db<Value> {
        let Self {
            since,
            until,
            order,
            cursor,
            limit,
        } = self;
        bounded(limit, 100)?;
        if !matches!(order, "asc" | "desc")
            || since.is_some_and(|n| n < 0)
            || until.is_some_and(|n| n < 0)
            || since.zip(until).is_some_and(|(a, b)| a >= b)
        {
            return Err("invalid ledger time range or order".into());
        }
        let mut sql = query.to_owned();
        for (cmp, at) in [(">=", since), ("<", until)] {
            if let Some(at) = at {
                sql.push_str(&format!(" AND r.created_at{cmp}?"));
                p.push(at.into());
            }
        }
        let top: i64 = if let Some(raw) = cursor {
            let invalid = "invalid or mismatched ledger cursor";
            if raw.len() > 24576 {
                return Err(invalid.into());
            }
            let (bounds, top, version, at, rid): (Value, i64, i64, i64, i64) =
                serde_json::from_slice(&URL_SAFE.decode(raw).map_err(|_| invalid)?)
                    .map_err(|_| invalid)?;
            if bounds != filters || version != 0 || top < rid || at < 0 || rid < 0 {
                return Err(invalid.into());
            }
            let cmp = if order == "desc" { "<" } else { ">" };
            sql.push_str(&format!(" AND (r.created_at,r.rowid){cmp}(?,?)"));
            p.extend([Sql::Integer(at), Sql::Integer(rid)]);
            top
        } else {
            let table = if reports { "reports" } else { "tasks" };
            c.query_row(
                &format!("SELECT coalesce(max(rowid),0) FROM {table}"),
                [],
                |r| r.get(0),
            )?
        };
        p.push(top.into());
        sql.push_str(&format!(
            " AND r.rowid<=? ORDER BY r.created_at {order},r.rowid {order} LIMIT {}",
            limit + 1
        ));
        let mut items = rows(c, &sql, rusqlite::params_from_iter(p))?;
        let next = if items.len() > limit {
            items.truncate(limit);
            let last = &items[limit - 1];
            let rid = if reports { &last["seq"] } else { &last["_rid"] };
            Some(URL_SAFE.encode(serde_json::to_vec(&json!([
                filters,
                top,
                0,
                last["created_at"],
                rid
            ]))?))
        } else {
            None
        };
        for item in &mut items {
            if reports {
                decode_report(item)?;
            } else {
                item.as_object_mut().unwrap().remove("_rid");
                enrich_task(c, item)?;
            }
        }
        Ok(json!({"items":items,"next_cursor":next}))
    }
}

impl Store {
    #[allow(clippy::too_many_arguments)]
    pub fn search_tasks_page(
        &self,
        query: Option<&str>,
        scope: Option<&str>,
        status: Option<&str>,
        since: Option<i64>,
        until: Option<i64>,
        order: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        self.read(|db| {
            validate_search(query, scope, status)?;
            let filters = json!([
                "task", query, scope, null, status, null, since, until, order, false
            ]);
            let c = db.unchecked_transaction()?;
            Page {
                since,
                until,
                order,
                cursor,
                limit,
            }
            .load(
                &c,
                filters,
                "SELECT r.*,r.rowid _rid FROM tasks r WHERE (?1 IS NULL OR r.scope=?1) AND (?2 IS NULL OR r.status=?2)
                 AND (?3 IS NULL OR instr(lower(r.title),lower(?3)) OR instr(lower(r.goal),lower(?3)) OR instr(lower(r.id),lower(?3))
                 OR instr(lower(r.acceptance),lower(?3)) OR instr(lower(r.blocked_reason),lower(?3)))",
                vec![
                    sql_text_opt(scope),
                    sql_text_opt(status),
                    sql_text_opt(query),
                ],
                false,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn reports_page(
        &self,
        task_id: Option<&str>,
        scope: Option<&str>,
        report_kind: Option<&str>,
        current_only: bool,
        approvable_only: bool,
        since: Option<i64>,
        until: Option<i64>,
        order: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        self.read(|db| {
            if task_id.is_none() && scope.is_none() {
                return Err("task_id or scope required".into());
            }
            if let Some(id) = task_id {
                text(id, "task_id", 512)?;
            }
            let scope = scope.map(validate_project_scope).transpose()?;
            if report_kind.is_some_and(|k| !REPORTS.contains(&k)) {
                return Err("invalid report kind".into());
            }
            let filters = json!([
                "report",
                null,
                scope,
                task_id,
                null,
                report_kind,
                since,
                until,
                order,
                current_only,
                approvable_only
            ]);
            let mut sql = format!(
                "{} WHERE (?1 IS NULL OR r.task_id=?1) AND (?2 IS NULL OR t.scope=?2) AND (?3 IS NULL OR r.kind=?3)",
                report_sql()
            );
            if approvable_only {
                sql.push_str(" AND ");
                sql.push_str(&approvable_report_sql());
            } else if current_only {
                sql.push_str(" AND ");
                sql.push_str(current_report_sql());
            }
            let c = db.unchecked_transaction()?;
            Page {
                since,
                until,
                order,
                cursor,
                limit,
            }
            .load(
                &c,
                filters,
                &sql,
                vec![sql_text_opt(task_id), sql_text_opt(scope), sql_text_opt(report_kind)],
                true,
            )
        })
    }

    pub fn get_report(&self, report_id: &str) -> Result<Value, String> {
        self.read(|c| report(c, report_id))
    }
    pub fn list_reports(&self, task_id: &str, limit: usize) -> Result<Vec<Value>, String> {
        self.read(|c| {
            let mut list = rows(
                c,
                &format!(
                    "{} WHERE r.task_id=? ORDER BY r.seq DESC LIMIT ?",
                    report_sql()
                ),
                params![task_id, bounded(limit, 100)?],
            )?;
            for row in &mut list {
                decode_report(row)?;
            }
            Ok(list)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_report(
        &self,
        ctx: &Value,
        host_id: &str,
        host_incarnation: &str,
        task_message_id: &str,
        kind: &str,
        summary: &str,
        evidence: &Value,
        next_step: Option<&str>,
        waiting_for: Option<&str>,
        reviewed_report_ids: &[String],
    ) -> Result<Value, String> {
        self.tx(|c| {
            let [sid, tid, cid] = identity(ctx)?;
            text(task_message_id, "task_message_id", 512)?;
            text(summary, "summary", 8192)?;
            if let Some(next) = next_step {
                text(next, "next_step", 4096)?;
            }
            if !REPORTS.contains(&kind)
                || waiting_for.is_some_and(|w| kind != "paused" || !WAITING_FOR.contains(&w))
            {
                return Err("invalid report kind or waiting_for".into());
            }
            let run = one(
                c,
                "SELECT * FROM delegation_runs WHERE host_id=? AND host_incarnation=? AND task_message_id=? AND kind='worker' AND target_session_id=? AND target_agent_id=?",
                [
                    host_id,
                    host_incarnation,
                    task_message_id,
                    sid,
                    s(ctx, "agent_id"),
                ],
            )?;
            if run.is_null() {
                return Err("DELEGATION_RUN_NOT_FOUND: no matching worker run".into());
            }
            let run_id = s(&run, "id");
            let mut covered = reviewed_report_ids.to_vec();
            covered.sort_unstable();
            covered.dedup();
            let old = one(c, "SELECT id FROM reports WHERE run_id=? AND turn_id=? AND call_id=?", [run_id, tid, cid])?;
            if !old.is_null() {
                let r = report(c, s(&old, "id"))?;
                if r["kind"] != kind
                    || r["summary"] != summary
                    || &r["evidence"] != evidence
                    || r["next_step"].as_str() != next_step
                    || r["waiting_for"].as_str() != waiting_for
                    || r["reviewed_report_ids"] != json!(covered)
                {
                    return Err("report call identity reused with different arguments".into());
                }
                return Ok(dupe(r));
            }
            let aid = s(&run, "assignment_id");
            let a = assignment(c, aid)?;
            if run["task_id"] != a["task_id"]
                || a["host_session_id"] != sid
                || run["execution_turn_id"].as_str().is_some_and(|t| t != tid)
                || run["execution_status"] == "not_executed"
            {
                return Err("stale or mismatched Worker run, assignment or task revision".into());
            }
            if a["status"] != "active" || matches!(s(&a, "task_status"), "cancelled" | "done") {
                return Err("stale or mismatched Worker assignment: assignment no longer active or task closed; stop work on this task and do not retry superagent_report".into());
            }
            if !dispatchable_status(s(&a, "task_status"))
                || run["task_revision"] != a["task_revision"]
                || c.query_row("SELECT EXISTS(SELECT 1 FROM delegation_runs WHERE assignment_id=? AND dispatch_seq>?)", params![aid, run["dispatch_seq"].as_i64()], |r| {
                    r.get::<_, bool>(0)
                })?
            {
                return Err("stale or mismatched Worker run, assignment or task revision".into());
            }
            let id = random_hex::<16>()?;
            let ts = now();
            let task_id = s(&a, "task_id");
            c.execute(
                "INSERT INTO reports(id,run_id,assignment_id,task_id,session_id,turn_id,call_id,kind,summary,evidence,next_step,waiting_for,task_revision,source_user_message_id,created_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                params![
                    id,
                    run_id,
                    aid,
                    task_id,
                    sid,
                    tid,
                    cid,
                    kind,
                    summary,
                    encode(evidence)?,
                    next_step,
                    waiting_for,
                    run["task_revision"].as_i64(),
                    s(&run, "source_user_message_id"),
                    ts
                ],
            )?;
            for target in covered {
                if c.execute(
                    "INSERT INTO review_coverage SELECT ?1,r.id FROM reports r JOIN assignments a ON a.id=r.assignment_id
                    JOIN worker_sessions w ON w.id=a.worker_session_id WHERE r.id=?2 AND w.project_scope=?3 AND w.id!=?4",
                    params![id, target, s(&a, "scope"), s(&a, "worker_session_id")],
                )? != 1
                {
                    return Err("review target must be a report from a different Worker in this project".into());
                }
            }
            match kind {
                "ready" => {
                    c.execute("UPDATE tasks SET status='review',blocked_reason=NULL,updated_at=? WHERE id=?", params![ts, task_id])?;
                }
                "paused" if waiting_for == Some("dependency") => (),
                "paused" | "failed" => {
                    c.execute("UPDATE tasks SET status=CASE WHEN status='review' THEN 'in_progress' ELSE status END,blocked_reason=?,updated_at=? WHERE id=?", params![summary, ts, task_id])?;
                }
                _ => (),
            }
            let mut r = report(c, &id)?;
            r["duplicate"] = json!(false);
            Ok(r)
        })
    }
}

fn memory(c: &Connection, scope: &str, key: &str) -> Db<Value> {
    one(
        c,
        "SELECT * FROM memory WHERE scope=? AND key=?",
        [scope, key],
    )
}

impl Store {
    pub fn set_memory(
        &self,
        scope: &str,
        key: &str,
        value: &str,
        source: &Value,
        expected: Option<i64>,
        explicit: bool,
    ) -> Result<Value, String> {
        self.write_memory(scope, key, Some(value), source, expected, explicit)
    }
    fn write_memory(
        &self,
        scope: &str,
        key: &str,
        value: Option<&str>,
        source: &Value,
        expected: Option<i64>,
        explicit: bool,
    ) -> Result<Value, String> {
        let args = json!(["memory.write", scope, key, value, expected, explicit]);
        self.mutation(source, args, |c| {
            text(scope, "scope", 512)?;
            text(key, "key", 512)?;
            if let Some(value) = value {
                text(value, "value", 8192)?;
            }
            if source.is_null() {
                return Err("memory source required".into());
            }
            let old = memory(c, scope, key)?;
            if source["chat_source"] == true {
                require_user(c, source, (scope != "global").then_some(scope))?;
            }
            if old.is_null() && value.is_none() {
                return Err("memory not found".into());
            }
            let actual = old["revision"].as_i64().unwrap_or(0);
            if expected.is_some_and(|r| r != actual) {
                return Err("memory revision conflict".into());
            }
            if old["active"] == false && value.is_some() && !explicit {
                return Err("forgotten memory cannot be automatically reinstated".into());
            }
            let audit = if value.is_some() || source["channel"] == "ui_operator" {
                encode(source)?
            } else {
                None
            };
            c.execute(
                "INSERT INTO memory(scope,key,value,source,revision,active,updated_at) VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(scope,key) DO UPDATE SET value=excluded.value,source=excluded.source,revision=excluded.revision,active=excluded.active,updated_at=excluded.updated_at",
                params![
                    scope,
                    key,
                    value.unwrap_or_default(),
                    audit,
                    actual + 1,
                    value.is_some(),
                    now()
                ],
            )?;
            memory(c, scope, key)
        })
    }
    pub fn forget_memory(
        &self,
        scope: &str,
        key: &str,
        expected: Option<i64>,
        source: &Value,
    ) -> Result<Value, String> {
        self.write_memory(scope, key, None, source, expected, true)
    }
    pub fn forget_memory_ui(
        &self,
        scope: &str,
        key: &str,
        expected_revision: Option<i64>,
    ) -> Result<Value, String> {
        self.forget_memory(
            scope,
            key,
            expected_revision,
            &ui_operator_source("forget_memory"),
        )
    }
    pub fn get_memory(&self, scope: &str, key: &str) -> Result<Value, String> {
        self.read(|c| memory(c, scope, key))
    }
    pub fn list_memory(
        &self,
        query: Option<&str>,
        scope: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Value>, String> {
        self.read(|c| {
            validate_search(query, scope, None)?;
            rows(c, "SELECT * FROM memory WHERE active=1 AND (?1 IS NULL OR scope=?1) AND (?2 IS NULL OR instr(lower(key),lower(?2)) OR instr(lower(value),lower(?2))) ORDER BY updated_at DESC,scope,key LIMIT ?3", params![scope, query, bounded(limit, 100)?])
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub fn list_memory_page(
        &self,
        query: Option<&str>,
        scope: Option<&str>,
        since: Option<i64>,
        until: Option<i64>,
        order: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        self.read(|db| {
            validate_search(query, scope, None)?;
            let order = match order {
                "asc" => "asc",
                "desc" => "desc",
                _ => return Err("order must be asc or desc".into()),
            };
            if let (Some(a), Some(b)) = (since, until)
                && a >= b
            {
                return Err("since must be earlier than until".into());
            }
            let limit = bounded(limit, 100)? as usize;
            let filters = json!(["memory", query, scope, since, until, order]);
            let mut sql = String::from(
                "SELECT * FROM memory WHERE active=1 AND (?1 IS NULL OR scope=?1) \
                 AND (?2 IS NULL OR instr(lower(key),lower(?2)) OR instr(lower(value),lower(?2)))",
            );
            let mut p = vec![sql_text_opt(scope), sql_text_opt(query)];
            if let Some(a) = since {
                sql.push_str(" AND updated_at>=?");
                p.push(Sql::Integer(a));
            }
            if let Some(b) = until {
                sql.push_str(" AND updated_at<?");
                p.push(Sql::Integer(b));
            }
            if let Some(raw) = cursor {
                let invalid = "invalid or mismatched ledger cursor";
                if raw.len() > 24576 {
                    return Err(invalid.into());
                }
                let (bounds, version, at, c_scope, c_key): (Value, i64, i64, String, String) =
                    serde_json::from_slice(&URL_SAFE.decode(raw).map_err(|_| invalid)?)
                        .map_err(|_| invalid)?;
                if bounds != filters || version != 0 || at < 0 {
                    return Err(invalid.into());
                }
                let cmp = if order == "desc" { "<" } else { ">" };
                sql.push_str(&format!(" AND (updated_at,scope,key){cmp}(?,?,?)"));
                p.extend([Sql::Integer(at), Sql::Text(c_scope), Sql::Text(c_key)]);
            }
            sql.push_str(&format!(
                " ORDER BY updated_at {order},scope {order},key {order} LIMIT {}",
                limit + 1
            ));
            let mut items = rows(db, &sql, rusqlite::params_from_iter(p))?;
            let next = if items.len() > limit {
                items.truncate(limit);
                let last = &items[limit - 1];
                Some(URL_SAFE.encode(serde_json::to_vec(&json!([
                    filters,
                    0,
                    last["updated_at"],
                    last["scope"],
                    last["key"]
                ]))?))
            } else {
                None
            };
            Ok(json!({"items": items, "next_cursor": next}))
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_peer_gated(
        &self,
        project_scope: &str,
        run_request_id: Option<&str>,
        from_run_id: Option<&str>,
        from_assignment_id: &str,
        from_task_id: &str,
        from_session_id: &str,
        to_assignment_id: &str,
        to_task_id: &str,
        to_session_id: &str,
        call_session: &str,
        call_turn: &str,
        call_id: &str,
        mode: &str,
        in_reply_to: Option<&str>,
        body: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(body, "peer message", 32768)?;
            if !matches!(mode, "steer" | "follow_up") {
                return Err("invalid peer mode".into());
            }
            if from_session_id != call_session || from_session_id == to_session_id {
                return Err("invalid peer sender or target".into());
            }
            let old = one(c, "SELECT * FROM peer_observations WHERE call_session=? AND call_turn=? AND call_id=?", [call_session, call_turn, call_id])?;
            if !old.is_null() {
                if old["from_assignment_id"] != from_assignment_id
                    || old["to_assignment_id"] != to_assignment_id
                    || old["text"] != body
                    || old["mode"] != mode
                    || old["in_reply_to"].as_str() != in_reply_to
                {
                    return Err("conflicting peer retry".into());
                }
                return Ok(dupe(old));
            }
            for (aid, task, sid) in [
                (from_assignment_id, from_task_id, from_session_id),
                (to_assignment_id, to_task_id, to_session_id),
            ] {
                let a = assignment(c, aid)?;
                if a["task_id"] != task
                    || a["host_session_id"] != sid
                    || a["status"] != "active"
                    || a["scope"] != project_scope
                {
                    return Err("peer assignment changed".into());
                }
            }
            let run = if let Some(run_id) = from_run_id {
                let run = by_id(c, "delegation_runs", run_id)?;
                if run["assignment_id"] != from_assignment_id
                    || run_request_id.is_some_and(|id| run["source_user_message_id"] != id)
                {
                    return Err("peer run mismatch".into());
                }
                run
            } else {
                Value::Null
            };
            // An independent Peer/Direct turn inherits only provable bound input:
            // explicit in_reply_to matches that exact bound message on this turn;
            // otherwise inherit only when every bound input on this turn shares one request.
            // Freeze the destination now, before another dispatch can reuse it.
            let explicit_run_request = run_request_id
                .or(run["source_user_message_id"].as_str())
                .map(str::to_owned);
            let frozen_run_request: Option<String> = if explicit_run_request.is_some() {
                explicit_run_request
            } else if let Some(reply_mid) = in_reply_to {
                c.query_row(
                    "SELECT coalesce(
                        (SELECT to_request_id FROM peer_observations
                         WHERE to_session_id=?1 AND bound_turn_id=?2 AND host_message_id=?3 AND to_request_id IS NOT NULL
                         ORDER BY bound_at DESC, rowid DESC LIMIT 1),
                        (SELECT source_request_id FROM agent_direct_messages
                         WHERE session_id=?1 AND bound_turn_id=?2 AND host_request_id=?3 AND source_request_id IS NOT NULL
                         ORDER BY rowid DESC LIMIT 1))",
                    params![from_session_id, call_turn, reply_mid],
                    |r| r.get(0),
                )?
            } else {
                c.query_row(
                    "WITH turn_sources(req_id) AS (
                        SELECT to_request_id FROM peer_observations
                        WHERE to_session_id=?1 AND bound_turn_id=?2
                        UNION ALL
                        SELECT source_request_id FROM agent_direct_messages
                        WHERE session_id=?1 AND bound_turn_id=?2
                    )
                    SELECT CASE
                        WHEN count(*) > 0 AND count(req_id) = count(*) AND count(DISTINCT req_id) = 1
                        THEN min(req_id)
                    END FROM turn_sources",
                    params![from_session_id, call_turn],
                    |r| r.get(0),
                )?
            };
            let frozen_to_request: Option<String> = c.query_row(
                "SELECT coalesce(
                    (SELECT source_user_message_id FROM delegation_runs
                     WHERE assignment_id=?1 AND target_session_id=?2 ORDER BY dispatch_seq DESC LIMIT 1),
                    (SELECT m.id FROM task_chat_sources s JOIN chat_messages m ON m.id=s.message_id
                     WHERE s.task_id=?3 AND m.direction='user' ORDER BY m.seq DESC LIMIT 1))",
                params![to_assignment_id, to_session_id, to_task_id],
                |r| r.get(0),
            )?;
            let id = random_hex::<16>()?;
            c.execute(
                "INSERT INTO peer_observations(id,project_scope,run_request_id,to_request_id,from_run_id,from_assignment_id,from_task_id,from_session_id,to_assignment_id,to_task_id,to_session_id,call_session,call_turn,call_id,mode,in_reply_to,text,state,created_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'gated',?)",
                params![
                    id,
                    project_scope,
                    frozen_run_request,
                    frozen_to_request,
                    from_run_id,
                    from_assignment_id,
                    from_task_id,
                    from_session_id,
                    to_assignment_id,
                    to_task_id,
                    to_session_id,
                    call_session,
                    call_turn,
                    call_id,
                    mode,
                    in_reply_to,
                    body,
                    now()
                ],
            )?;
            by_id(c, "peer_observations", &id)
        })
    }
    pub fn confirm_peer_tool_result(
        &self,
        call_session: &str,
        call_turn: &str,
        call_id: &str,
        host_message_id: Option<&str>,
        accepted: bool,
    ) -> Result<bool, String> {
        self.tx(|c| {
            Ok(c.execute(
                "UPDATE peer_observations SET host_message_id=coalesce(host_message_id,?1),
            state=CASE WHEN state='bound' THEN state WHEN ?2 THEN 'accepted' ELSE 'rejected' END,
            accepted_at=CASE WHEN ?2 THEN coalesce(accepted_at,?3) END
            WHERE call_session=?4 AND call_turn=?5 AND call_id=?6 AND (host_message_id IS NULL OR ?1 IS NULL OR host_message_id=?1)
            AND (state IN ('gated','unknown') OR (?2 AND state IN ('accepted','bound')))",
                params![
                    host_message_id,
                    accepted,
                    now(),
                    call_session,
                    call_turn,
                    call_id
                ],
            )? == 1)
        })
    }
    pub fn confirm_peer_message_accepted(
        &self,
        to_session_id: &str,
        from_session_id: &str,
        host_message_id: &str,
        accepted_at: i64,
    ) -> Result<bool, String> {
        self.tx(|c| {
            Ok(c.execute(
                "UPDATE peer_observations SET state=CASE WHEN state='bound' THEN state ELSE 'accepted' END,accepted_at=?
            WHERE to_session_id=? AND from_session_id=? AND host_message_id=? AND state!='rejected'",
                params![accepted_at, to_session_id, from_session_id, host_message_id],
            )? == 1)
        })
    }
    pub fn confirm_peer_message_bound(
        &self,
        to_session_id: &str,
        host_message_id: &str,
        bound_turn_id: &str,
        history_position: Option<i64>,
        bound_at: i64,
    ) -> Result<bool, String> {
        self.tx(|c| {
            Ok(c.execute(
                "UPDATE peer_observations SET state='bound',bound_turn_id=?1,history_position=coalesce(?2,history_position),bound_at=?3,
                to_request_id=coalesce((SELECT min(d.source_user_message_id) FROM delegation_runs d
                    WHERE d.assignment_id=peer_observations.to_assignment_id AND d.target_session_id=?4
                    AND d.execution_turn_id=?1 HAVING count(*)=1),to_request_id)
            WHERE to_session_id=?4 AND host_message_id=?5 AND (bound_turn_id IS NULL OR bound_turn_id=?1) AND state!='rejected'",
                params![
                    bound_turn_id,
                    history_position,
                    bound_at,
                    to_session_id,
                    host_message_id
                ],
            )? == 1)
        })
    }
    pub fn mark_peer_state(
        &self,
        call_session: &str,
        call_turn: &str,
        call_id: &str,
        state: &str,
    ) -> Result<bool, String> {
        if !matches!(state, "unknown" | "rejected") {
            return Err("expected unknown or rejected".into());
        }
        self.tx(|c| Ok(c.execute("UPDATE peer_observations SET state=? WHERE call_session=? AND call_turn=? AND call_id=? AND state IN ('gated','unknown')", [state, call_session, call_turn, call_id])? == 1))
    }

    const INSERT_DIRECT: &str = "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,
        source_thread_id,source_request_id,assignment_id_at_send,mode,text,state,host_request_id,error,created_at,updated_at)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

    #[allow(clippy::too_many_arguments)]
    fn existing_direct(
        c: &Connection,
        id: &str,
        target_kind: &str,
        target_id: &str,
        session_id: &str,
        source_thread_id: Option<&str>,
        assignment_id_at_send: Option<&str>,
        body: &str,
    ) -> Db<Value> {
        let old = one(c, "SELECT * FROM agent_direct_messages WHERE id=?", [id])?;
        if !old.is_null()
            && (old["target_kind"] != target_kind
                || old["target_id"] != target_id
                || old["session_id"] != session_id
                || old["text"] != body
                || old["source_thread_id"].as_str() != source_thread_id
                || old["assignment_id_at_send"].as_str() != assignment_id_at_send)
        {
            return Err("conflicting direct message retry".into());
        }
        Ok(old)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn reserve_direct_message(
        &self,
        id: &str,
        target_kind: &str,
        target_id: &str,
        session_id: &str,
        source_thread_id: Option<&str>,
        source_request_id: Option<&str>,
        assignment_id_at_send: Option<&str>,
        mode: &str,
        text: &str,
        host_request_id: &str,
    ) -> Result<Value, String> {
        self.tx(|c| {
            let old = Self::existing_direct(c, id, target_kind, target_id, session_id, source_thread_id, assignment_id_at_send, text)?;
            if !old.is_null() {
                return Ok(json!({"existing":true,"row":old}));
            }
            super::text(text, "text", 32768)?;
            super::text(session_id, "session_id", 512)?;
            super::text(host_request_id, "host_request_id", 512)?;
            let valid = match target_kind {
                "worker" => c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM worker_sessions w LEFT JOIN assignments a
                         ON a.worker_session_id=w.id AND a.status IN ('active','retiring')
                     WHERE w.lifecycle='ready' AND w.session_id=?1 AND ?2 IN (w.id,w.session_id,a.id)
                       AND a.id IS ?3 AND (a.id IS NULL OR (a.status='active' AND a.host_session_id=w.session_id)))",
                    params![session_id, target_id, assignment_id_at_send], |r| r.get::<_, bool>(0),
                )?,
                "helper" if assignment_id_at_send.is_none() => c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM delegation_runs WHERE kind='helper' AND target_session_id=? AND dismissed=0)",
                    [session_id], |r| r.get::<_, bool>(0),
                )?,
                _ => false,
            };
            if !valid {
                return Err("Direct target unavailable or assignment changed".into());
            }
            let ts = now();
            c.execute(Self::INSERT_DIRECT, params![
                id, target_kind, target_id, session_id, source_thread_id, source_request_id,
                assignment_id_at_send, mode, text, "unknown", host_request_id, None::<&str>, ts, ts
            ])?;
            let row = by_id(c, "agent_direct_messages", id)?;
            Ok(json!({"existing":false,"row":row}))
        })
    }

    pub fn finalize_direct_message(
        &self,
        id: &str,
        state: &str,
        error: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            if !matches!(state, "accepted" | "failed" | "unknown") {
                return Err("invalid Direct send outcome".into());
            }
            c.execute(
                "UPDATE agent_direct_messages SET state=?,error=?,updated_at=?
                WHERE id=? AND state NOT IN ('bound','answered')",
                params![state, error, now(), id],
            )?;
            by_id(c, "agent_direct_messages", id)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_direct_message(
        &self,
        id: &str,
        target_kind: &str,
        target_id: &str,
        session_id: &str,
        source_thread_id: Option<&str>,
        source_request_id: Option<&str>,
        assignment_id_at_send: Option<&str>,
        mode: &str,
        body: &str,
        state: &str,
        host_request_id: Option<&str>,
        error: Option<&str>,
    ) -> Result<Value, String> {
        self.tx(|c| {
            text(body, "text", 32768)?;
            text(session_id, "session_id", 512)?;
            let ts = now();
            let old = Self::existing_direct(c, id, target_kind, target_id, session_id, source_thread_id, assignment_id_at_send, body)?;
            if old.is_null() {
                c.execute(Self::INSERT_DIRECT, params![
                    id, target_kind, target_id, session_id, source_thread_id, source_request_id,
                    assignment_id_at_send, mode, body, state, host_request_id, error, ts, ts
                ])?;
                return by_id(c, "agent_direct_messages", id);
            }
            if old["mode"] != mode
                || old["source_request_id"].as_str() != source_request_id
            {
                return Err("conflicting direct message retry".into());
            }
            if old["state"] == "unknown" && matches!(state, "accepted" | "failed") {
                c.execute("UPDATE agent_direct_messages SET state=?,host_request_id=coalesce(?,host_request_id),error=?,updated_at=? WHERE id=?", params![state, host_request_id, error, ts, id])?;
                return by_id(c, "agent_direct_messages", id);
            }
            Ok(dupe(old))
        })
    }
    pub fn mark_direct_bound(
        &self,
        session_id: &str,
        host_message_id: &str,
        bound_turn_id: &str,
    ) -> Result<bool, String> {
        self.tx(|c| {
            Ok(c.execute(
                "UPDATE agent_direct_messages SET state='bound',bound_turn_id=?,updated_at=?,error=NULL WHERE session_id=? AND host_request_id=? AND state IN ('accepted','unknown')",
                params![bound_turn_id, now(), session_id, host_message_id],
            )? == 1)
        })
    }
    pub fn record_direct_reply(
        &self,
        session_id: &str,
        reply_turn_id: &str,
        reply_text: &str,
    ) -> Result<bool, String> {
        self.tx(|c| {
            Ok(c.execute("UPDATE agent_direct_messages SET state='answered',reply_turn_id=?1,reply_text=?2,answered_at=?3,updated_at=?3 WHERE session_id=?4 AND bound_turn_id=?1 AND state='bound'", params![reply_turn_id, reply_text, now(), session_id])? > 0)
        })
    }
    pub fn get_direct_message(&self, id: &str) -> Result<Value, String> {
        self.read(|c| by_id(c, "agent_direct_messages", id))
    }
    pub fn find_direct_message(&self, id: &str) -> Result<Value, String> {
        self.read(|c| one(c, "SELECT * FROM agent_direct_messages WHERE id=?", [id]))
    }
}
