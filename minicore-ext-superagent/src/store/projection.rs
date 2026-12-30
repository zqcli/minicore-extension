//! Read models for the v2 ledger. A workflow run is a user request; its Execute
//! steps are delegation facts, never reconstructed from a session's latest turn.

use super::*;
use rusqlite::params_from_iter;
use std::cmp::Reverse;

impl Store {
    pub fn history(
        &self,
        after_seq: Option<i64>,
        before_seq: Option<i64>,
        limit: usize,
    ) -> Result<Value, String> {
        self.read(|c| {
            Ok(serde_json::to_value(chat_page(
                c, after_seq, before_seq, limit,
            )?)?)
        })
    }

    pub fn locate_public(&self, message_id: &str) -> Result<Value, String> {
        self.read(|c| {
            text(message_id, "message_id", 512)?;
            let item = public_messages(c, "m.id=?", [message_id])?.pop();
            Ok(serde_json::to_value(item)?)
        })
    }

    pub fn thread_context_brief(
        &self,
        thread_id: &str,
        current_request_id: Option<&str>,
    ) -> Result<Option<Value>, String> {
        self.read(|c| {
            let tx = c.unchecked_transaction()?;
            context_brief(&tx, thread_id, current_request_id)
        })
    }
}

impl ReadOnlyLedger {
    pub fn direct_messages_by_ids(&self, ids: &[String]) -> Result<Vec<DirectMessage>, String> {
        direct_messages(&self.db, ids).map_err(err)
    }

    pub fn chat_page(
        &self,
        after: Option<i64>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<ChatPage, String> {
        chat_page(&self.db, after, before, limit).map_err(err)
    }

    pub fn board_projects(&self) -> Result<Vec<BoardProjectSummary>, String> {
        typed(
            &self.db,
            &format!(
                "SELECT t.scope,{} FROM tasks t GROUP BY t.scope ORDER BY t.scope",
                count_columns()
            ),
            [],
        )
        .map_err(err)
    }

    pub fn all_project_task_counts(&self) -> Result<HashMap<String, BoardCounts>, String> {
        self.snapshot(|c| {
            rows(
                c,
                &format!(
                    "SELECT t.scope,{} FROM tasks t GROUP BY t.scope",
                    count_columns()
                ),
                [],
            )?
            .into_iter()
            .map(|v| Ok((s(&v, "scope").to_owned(), serde_json::from_value(v)?)))
            .collect()
        })
    }

    pub fn board_snapshot(
        &self,
        scope: Option<&str>,
        search: Option<&str>,
        per_col_limit: usize,
    ) -> Result<BoardSnapshot, String> {
        self.snapshot(|c| {
            let counts = task_counts(c, scope, search)?;
            let totals = [
                counts.backlog,
                counts.todo,
                counts.in_progress,
                counts.review,
                counts.done,
                counts.cancelled,
            ];
            let (filter, args) = task_filter(scope, search);
            let mut columns = Vec::with_capacity(STATES.len());
            for (status, total) in STATES.into_iter().zip(totals) {
                let tasks = if total > 0 && per_col_limit > 0 {
                    let limit = per_col_limit.min(i64::MAX as usize);
                    task_rows(
                        c,
                        &format!("{filter} AND t.status='{status}'"),
                        params_from_iter(&args),
                        Some(limit),
                    )?
                } else {
                    Vec::new()
                };
                columns.push(BoardColumn {
                    status: status.into(),
                    total,
                    tasks,
                });
            }
            Ok(BoardSnapshot { counts, columns })
        })
    }

    pub fn board_task_detail(&self, id: &str) -> Result<Option<TaskDossier>, String> {
        self.snapshot(|c| {
            let Some(task) = task_rows(c, "t.id=?", [id], None)?.pop() else {
                return Ok(None);
            };
            let reports = reports(c, &[id], false)?;
            dossier(c, &task, &reports).map(Some)
        })
    }

    pub fn active_memories(
        &self,
        scope: Option<&str>,
        limit: usize,
    ) -> Result<Vec<MemoryRow>, String> {
        memories(&self.db, scope, limit).map_err(err)
    }

    pub fn flow_threads(&self) -> Result<Vec<ThreadSummaryRow>, String> {
        self.flow_threads_with_options(false)
    }

    pub fn flow_threads_with_options(
        &self,
        include_archived: bool,
    ) -> Result<Vec<ThreadSummaryRow>, String> {
        self.snapshot(|c| {
            let mut threads = thread_summaries(c)?;
            threads.retain(|t| visible(t, include_archived));
            Ok(threads)
        })
    }

    pub fn thread_workflow_detail(
        &self,
        thread_id: &str,
    ) -> Result<Option<ThreadWorkflowDetail>, String> {
        self.snapshot(|c| thread_detail(c, thread_id))
    }

    pub fn flow_threads_and_detail(
        &self,
        include_archived: bool,
        preferred_thread_id: Option<&str>,
    ) -> Result<(Vec<ThreadSummaryRow>, Option<ThreadWorkflowDetail>), String> {
        self.snapshot(|c| {
            let mut groups = groups(c)?;
            groups.retain(|g| visible(&g.row, include_archived));
            let selected = preferred_thread_id
                .and_then(|id| find_group(&groups, id))
                .or_else(|| groups.iter().find(|g| g.row.needs_you))
                .or_else(|| groups.iter().find(|g| g.row.active))
                .or_else(|| groups.iter().find(|g| g.row.archived_at.is_none()))
                .or_else(|| groups.first());
            let detail = selected.map(|g| detail(c, g)).transpose()?;
            Ok((groups.into_iter().map(|g| g.row).collect(), detail))
        })
    }

    pub fn thread_context_brief(
        &self,
        thread_id: &str,
        current_request_id: Option<&str>,
    ) -> Result<Option<Value>, String> {
        self.snapshot(|c| context_brief(c, thread_id, current_request_id))
    }
}

fn direct_messages(c: &Connection, ids: &[String]) -> Db<Vec<DirectMessage>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    typed(
        c,
        "SELECT d.* FROM json_each(?) j JOIN agent_direct_messages d ON d.id=j.value ORDER BY j.key",
        [serde_json::to_string(ids)?],
    )
}

fn memories(c: &Connection, scope: Option<&str>, limit: usize) -> Db<Vec<MemoryRow>> {
    typed(
        c,
        "SELECT scope,key,value,revision,active,updated_at FROM memory
              WHERE active=1 AND (?1 IS NULL OR scope=?1)
              ORDER BY updated_at DESC,scope,key LIMIT ?2",
        params![scope, limit.min(200) as i64],
    )
}

// Explicit bindings and project threads win. Only a single unambiguous named
// project may absorb an ad-hoc conversation through its linked tasks.
const REQUEST_THREADS: &str = "
    linked AS (
        SELECT coalesce(nullif(m.thread_id,''),'adhoc:'||m.id) root, min(t.scope) scope
        FROM task_chat_sources s JOIN tasks t ON t.id=s.task_id
        JOIN chat_messages m ON m.id=s.message_id AND m.direction='user'
        WHERE lower(trim(t.scope)) NOT IN ('','global')
          AND NOT EXISTS(SELECT 1 FROM pruned_requests WHERE request_id=m.id)
        GROUP BY root HAVING count(DISTINCT t.scope)=1
    ), roots AS (
        SELECT id,coalesce(nullif(thread_id,''),'adhoc:'||id) root FROM chat_messages WHERE direction='user'
    ), owners AS (
        SELECT r.id,r.root,coalesce('project:'||b.project_scope,
            CASE WHEN r.root LIKE 'project:%' THEN r.root END,
            'project:'||meta.promoted_scope,'project:'||l.scope,r.root) thread_id
        FROM roots r LEFT JOIN thread_bindings b ON b.request_id=r.id
        LEFT JOIN thread_meta meta ON meta.thread_id=r.root LEFT JOIN linked l ON l.root=r.root
    )";

fn public_messages(c: &Connection, filter: &str, args: impl Params) -> Db<Vec<ChatMessage>> {
    let sql = format!("WITH {REQUEST_THREADS}
        SELECT m.seq,m.id,m.user_seq,m.direction,m.text,m.reply_to,m.task_id,m.report_id,
               m.run_id,m.event_kind,m.kind,m.created_at,m.state,coalesce(o.thread_id,m.thread_id) thread_id,
               p.seq parent_seq,p.user_seq parent_user_seq,p.direction parent_direction,
               p.kind parent_kind,p.text parent_preview
        FROM chat_messages m LEFT JOIN chat_messages p ON p.id=m.reply_to AND p.direction!='report'
        LEFT JOIN owners o ON o.id=CASE WHEN m.direction='user' THEN m.id ELSE m.reply_to END
        WHERE m.direction!='report' AND {filter}");
    let mut items: Vec<ChatMessage> = typed(c, &sql, args)?;
    for m in &mut items {
        m.parent_preview = m.parent_preview.as_deref().map(text_preview);
    }
    Ok(items)
}

fn chat_page(
    c: &Connection,
    after: Option<i64>,
    before: Option<i64>,
    limit: usize,
) -> Db<ChatPage> {
    let n = bounded(limit, 50)?;
    if (after.is_some() && before.is_some()) || after.or(before).is_some_and(|i| i < 0) {
        return Err("invalid history cursor".into());
    }
    let filter = match (after, before) {
        (Some(_), _) => "m.seq>? ORDER BY m.seq LIMIT ?",
        (_, Some(_)) => "m.seq<? ORDER BY m.seq DESC LIMIT ?",
        _ => "m.seq>? ORDER BY m.seq DESC LIMIT ?",
    };
    let mut page = ChatPage {
        items: Vec::new(),
        has_more: false,
    };
    let mut bytes = 0;
    for m in public_messages(c, filter, [after.or(before).unwrap_or(0), n + 1])? {
        bytes += serde_json::to_vec(&m)?.len();
        if page.items.len() == limit || bytes > 1024 * 1024 {
            if page.items.is_empty() {
                return Err("public message exceeds history page size".into());
            }
            page.has_more = true;
            break;
        }
        page.items.push(m);
    }
    if after.is_none() {
        page.items.reverse();
    }
    Ok(page)
}

fn count_columns() -> String {
    let states = STATES
        .map(|s| format!("count(*) FILTER(WHERE t.status='{s}') {s}"))
        .join(",");
    format!(
        "count(*) total,count(*) FILTER(WHERE t.status NOT IN ('done','cancelled')
             AND coalesce(t.blocked_reason,'')!='') blocked,{states}"
    )
}

fn task_filter(scope: Option<&str>, search: Option<&str>) -> (String, Vec<Sql>) {
    let mut filter = String::from("1");
    let mut args = Vec::new();
    if let Some(scope) = scope {
        filter.push_str(" AND t.scope=?");
        args.push(Sql::Text(scope.into()));
    }
    if let Some(q) = search.filter(|q| !q.is_empty()) {
        filter.push_str(
            " AND (instr(lower(t.id),lower(?)) OR instr(lower(t.title),lower(?))
                    OR instr(lower(t.goal),lower(?)) OR instr(lower(t.scope),lower(?)))",
        );
        args.extend(vec![Sql::Text(q.into()); 4]);
    }
    (filter, args)
}

pub(super) fn task_counts(c: &Connection, scope: Option<&str>, q: Option<&str>) -> Db<TaskCounts> {
    let (filter, args) = task_filter(scope, q);
    let sql = format!("SELECT {} FROM tasks t WHERE {filter}", count_columns());
    Ok(serde_json::from_value(one(
        c,
        &sql,
        params_from_iter(args),
    )?)?)
}

// Keep task identity alongside each report; ReportRow itself carries assignment
// and run identity, but no task id. Rank by ledger sequence, never wall time.
struct TaskReport {
    task_id: String,
    report: ReportRow,
}

// Same decision boundary as tasks::ready: progress and peer waits do not
// supersede a deliverable. Freshness of a dispatch is a separate predicate.
const DECISIVE_REPORT: &str =
    "kind!='progress' AND NOT (kind='paused' AND waiting_for IS 'dependency')";

fn reports(c: &Connection, ids: &[&str], latest_only: bool) -> Db<Vec<TaskReport>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let select = if latest_only {
        "SELECT * FROM (SELECT *,row_number() OVER(PARTITION BY task_id ORDER BY current DESC, seq DESC) rn
            FROM candidates) WHERE rn=1"
    } else {
        "SELECT * FROM candidates"
    };
    let sql = format!("WITH candidates AS (
            SELECT r.seq,r.task_id,{} AS current,{} AS approvable FROM reports r
            JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=r.task_id
            WHERE r.task_id IN (SELECT value FROM json_each(?))
        ), chosen AS ({select})
        SELECT r.*,c.current,c.approvable,t.accepted_report_id,
               r.task_revision revision,r.source_user_message_id source_message_id,
               (SELECT json_group_array(target_report_id ORDER BY target_report_id)
                FROM review_coverage WHERE reviewer_report_id=r.id) reviewed_report_ids
        FROM chosen c JOIN reports r ON r.seq=c.seq JOIN tasks t ON t.id=r.task_id ORDER BY r.seq DESC",
        current_report_sql(), approvable_report_sql());
    rows(c, &sql, [serde_json::to_string(ids)?])?
        .into_iter()
        .map(|mut v| {
            let task_id = s(&v, "task_id").to_owned();
            let accepted = v["accepted_report_id"].as_str() == v["id"].as_str();
            tasks::decode_report(&mut v)?;
            let mut report: ReportRow = serde_json::from_value(normalize_report_value(v))?;
            report.accepted = accepted;
            Ok(TaskReport { task_id, report })
        })
        .collect()
}

const TASK_ASSIGNMENT: &str = "LEFT JOIN assignments a ON a.id=(
    SELECT x.id FROM assignments x WHERE x.task_id=t.id
    ORDER BY x.status IN ('active','retiring') DESC,x.created_at DESC,x.rowid DESC LIMIT 1)
    LEFT JOIN worker_sessions ws ON ws.id=a.worker_session_id";

fn task_rows(
    c: &Connection,
    filter: &str,
    args: impl Params,
    limit: Option<usize>,
) -> Db<Vec<TaskFlowRow>> {
    let limit = limit.map(|n| format!("LIMIT {n}")).unwrap_or_default();
    let sql = format!("WITH lane AS MATERIALIZED (
            SELECT id,title,goal,acceptance,scope,status,blocked_reason,revision,created_at,updated_at
            FROM tasks t WHERE {filter} ORDER BY t.updated_at DESC,t.id DESC {limit})
        SELECT t.*,a.id assignment_id,a.worker_profile,ws.session_id,a.status assignment_status,
               a.role worker_role,a.label worker_label
        FROM lane t {TASK_ASSIGNMENT} ORDER BY t.updated_at DESC,t.id DESC");
    let mut tasks = Vec::<TaskFlowRow>::new();
    for mut row in rows(c, &sql, args)? {
        let acceptance = row["acceptance"].take();
        let items = match &acceptance {
            Value::Array(items) => items.as_slice(),
            v => std::slice::from_ref(v),
        };
        row["acceptance"] = json!(
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        );
        tasks.push(serde_json::from_value(row)?);
    }
    let ids: Vec<_> = tasks.iter().map(|t| t.id.as_str()).collect();
    let mut latest: HashMap<_, _> = reports(c, &ids, true)?
        .into_iter()
        .map(|r| (r.task_id, r.report))
        .collect();
    for t in &mut tasks {
        t.latest_report = latest.remove(&t.id);
    }
    Ok(tasks)
}

fn workers(c: &Connection, filter: &str, args: impl Params) -> Db<Vec<WorkerFlowRow>> {
    typed(c, &format!("SELECT a.id,a.task_id,a.worker_profile,a.status,a.prompt,a.created_at,a.updated_at,
                   a.role,a.label,a.worker_session_id,ws.worker_key,ws.session_id,t.title task_title,
                   t.scope,t.status task_status
            FROM assignments a JOIN tasks t ON t.id=a.task_id
            JOIN worker_sessions ws ON ws.id=a.worker_session_id WHERE {filter}"), args)
}

fn dossier(c: &Connection, task: &TaskFlowRow, all_reports: &[TaskReport]) -> Db<TaskDossier> {
    let mut full = task_row(c, &task.id)?;
    let mut assignment = match &task.assignment_id {
        Some(id) => workers(c, "a.id=?", [id])?.pop(),
        None => None,
    };
    if let Some(w) = &mut assignment {
        w.last_direct = typed(
            c,
            "SELECT * FROM agent_direct_messages WHERE target_kind='worker'
            AND assignment_id_at_send=? ORDER BY created_at DESC,rowid DESC LIMIT 1",
            [&w.id],
        )?
        .pop();
    }
    let sources = typed(c, &format!("WITH {REQUEST_THREADS}
        SELECT m.id,m.seq,m.user_seq,m.text,m.state,m.created_at,m.reply_to,o.thread_id,
               (SELECT count(*) FROM task_chat_sources WHERE message_id=m.id) task_count,
               (SELECT count(*) FROM delegation_runs WHERE kind='helper' AND dismissed=0
                   AND source_user_message_id=m.id) helper_count
        FROM task_chat_sources s JOIN chat_messages m ON m.id=s.message_id JOIN owners o ON o.id=m.id
        WHERE s.task_id=? ORDER BY m.seq DESC"), [&task.id])?;
    Ok(TaskDossier {
        task: task.clone(),
        goal: task.goal.clone(),
        acceptance: full["acceptance"].take(),
        source: full["source"].take(),
        assignment,
        reports: all_reports
            .iter()
            .filter(|r| r.task_id == task.id)
            .map(|r| r.report.clone())
            .collect(),
        sources,
    })
}

// The inbox needs identifiers, counts and status facts only. Fetch prompts,
// report evidence, message bodies and results for the selected thread below.
#[derive(Deserialize)]
struct RequestHead {
    id: String,
    root: String,
    thread_id: String,
    user_seq: i64,
    state: String,
    preview: String,
    created_at: i64,
    updated_at: i64,
    reply_kind: Option<String>,
}

#[derive(Deserialize)]
struct TaskHead {
    id: String,
    scope: String,
    status: String,
    blocked_reason: Option<String>,
    assignment_id: Option<String>,
    session_id: Option<String>,
    updated_at: i64,
    report_count: usize,
}

#[derive(Deserialize)]
struct Execution {
    id: String,
    kind: String,
    source_user_message_id: String,
    target_session_id: String,
    execution_status: String,
    delivery_status: String,
    updated_at: i64,
    report_kind: Option<String>,
    report_id: Option<String>,
    waiting_for: Option<String>,
    accepted_report_id: Option<String>,
    task_status: Option<String>,
    current: bool,
}

const EXEC_COLUMNS: &str = "d.id,d.kind,d.source_user_message_id,d.target_session_id,d.execution_status,
    d.delivery_status,d.updated_at,r.kind report_kind,r.id report_id,r.waiting_for,t.accepted_report_id,
    t.status task_status,coalesce(d.kind='helper' OR (a.status='active'
        AND t.status NOT IN ('done','cancelled') AND d.task_revision=t.revision AND NOT EXISTS(
            SELECT 1 FROM delegation_runs n WHERE n.assignment_id=d.assignment_id AND n.dispatch_seq>d.dispatch_seq)),0) AS current";

fn execution_from() -> String {
    format!(
        "FROM delegation_runs d
        LEFT JOIN assignments a ON a.id=d.assignment_id LEFT JOIN tasks t ON t.id=d.task_id
        LEFT JOIN reports r ON r.seq=coalesce(
            (SELECT max(seq) FROM reports WHERE run_id=d.id AND {DECISIVE_REPORT}),
            (SELECT max(seq) FROM reports WHERE run_id=d.id))"
    )
}

impl Execution {
    fn is_resolved_paused(&self) -> bool {
        self.execution_status == "completed"
            && self.kind != "helper"
            && !self.current
            && self.report_kind.as_deref().map(normalize_report_kind) == Some("paused")
    }

    fn status(&self) -> &'static str {
        match self.execution_status.as_str() {
            "queued" => return "queued",
            "running" => return "running",
            "cancelled" => return "cancelled",
            "not_executed" | "failed" => return "failed",
            "completed" => (),
            _ => return "unknown",
        }
        if self.kind == "helper" {
            return match self.delivery_status.as_str() {
                "accepted" => "done",
                "failed" => "failed",
                "pending" => "queued",
                "not_applicable" => "ended",
                _ => "unknown",
            };
        }
        if self.is_resolved_paused() {
            return "done";
        }
        // A later wave may have finished the task. Only the accepted report's
        // own delegation is entitled to project that business completion.
        if self.task_status.as_deref() == Some("done")
            && self.report_id.is_some()
            && self.report_id == self.accepted_report_id
        {
            return "done";
        }
        match self.report_kind.as_deref().map(normalize_report_kind) {
            Some("ready") => "ready",
            Some("paused") if self.waiting_for.as_deref() == Some("dependency") => "waiting",
            Some("paused") => "paused",
            Some("failed") => "failed",
            _ => "ended",
        }
    }
}

fn direct_status(state: &str) -> &'static str {
    match state {
        "accepted" => "queued",
        "bound" => "running",
        "answered" => "done",
        "failed" => "failed",
        _ => "unknown",
    }
}

impl WorkflowRunRollup {
    fn count(&mut self, status: &str) {
        match status {
            "queued" => self.queued += 1,
            "running" => self.running += 1,
            "paused" => self.paused += 1,
            "ready" => self.ready += 1,
            "failed" => self.failed += 1,
            "done" => self.done += 1,
            "ended" => self.ended_no_delivery += 1,
            "cancelled" => self.cancelled += 1,
            "blocked" => self.blocked += 1,
            "waiting" => (),
            _ => self.unknown += 1,
        }
    }

    fn status(&self, waiting: bool) -> &'static str {
        match () {
            _ if self.running > 0 => "running",
            _ if self.queued > 0 => "queued",
            _ if self.failed > 0 => "failed",
            _ if self.blocked > 0 => "blocked",
            _ if self.paused > 0 => "paused",
            _ if self.unknown > 0 => "unknown",
            _ if self.ended_no_delivery > 0 => "ended",
            _ if waiting => "waiting",
            _ if self.ready > 0 => "ready",
            _ if self.cancelled > 0 && self.done == 0 => "cancelled",
            _ => "done",
        }
    }
}

#[derive(Default)]
struct Draft {
    requests: Vec<RequestHead>,
    tasks: Vec<TaskHead>,
    direct_ids: Vec<String>,
    triggers: Vec<ThreadTriggerRow>,
    helper_session: Option<String>,
    updated_at: i64,
    rollup: WorkflowRunRollup,
    waiting: bool,
}

struct Group {
    row: ThreadSummaryRow,
    triggers: Vec<ThreadTriggerRow>,
    direct_ids: Vec<String>,
}

fn visible(row: &ThreadSummaryRow, include_archived: bool) -> bool {
    include_archived || row.archived_at.is_none() || row.active
}

fn find_group<'a>(groups: &'a [Group], raw: &str) -> Option<&'a Group> {
    let id = normalize_meta_thread_id(raw);
    groups.iter().find(|g| g.row.id == id).or_else(|| {
        let request = id
            .strip_prefix("adhoc:")
            .or_else(|| id.strip_prefix("req:"))?;
        groups
            .iter()
            .find(|g| g.row.request_ids.iter().any(|r| r == request))
    })
}

pub(super) fn thread_summaries(c: &Connection) -> Db<Vec<ThreadSummaryRow>> {
    Ok(groups(c)?.into_iter().map(|g| g.row).collect())
}

fn groups(c: &Connection) -> Db<Vec<Group>> {
    let mut drafts = HashMap::<String, Draft>::new();
    let mut owners = HashMap::new();
    let mut roots = HashMap::new();
    let sql = format!("WITH {REQUEST_THREADS}
        SELECT m.id,o.root,o.thread_id,m.user_seq,m.state,substr(m.text,1,160) preview,m.created_at,
            coalesce((SELECT max(created_at) FROM chat_messages WHERE reply_to=m.id),m.created_at) updated_at,
            (SELECT kind FROM chat_messages WHERE reply_to=m.id AND direction='reply' AND kind!='ack'
             ORDER BY seq DESC LIMIT 1) reply_kind
        FROM chat_messages m JOIN owners o ON o.id=m.id
        WHERE NOT EXISTS(SELECT 1 FROM pruned_requests WHERE request_id=m.id) ORDER BY m.seq");
    for r in typed::<RequestHead>(c, &sql, [])? {
        owners.insert(r.id.clone(), r.thread_id.clone());
        roots.insert(r.root.clone(), r.thread_id.clone());
        let draft = drafts.entry(r.thread_id.clone()).or_default();
        draft.updated_at = draft.updated_at.max(r.created_at).max(r.updated_at);
        draft.requests.push(r);
    }

    let mut task_owners = HashMap::new();
    for link in rows(
        c,
        "SELECT s.task_id,s.message_id FROM task_chat_sources s
        JOIN chat_messages m ON m.id=s.message_id ORDER BY m.seq",
        [],
    )? {
        if let Some(owner) = owners.get(s(&link, "message_id")) {
            task_owners
                .entry(s(&link, "task_id").to_owned())
                .or_insert_with(|| owner.clone());
        }
    }
    let sql = format!(
        "SELECT t.id,t.scope,t.status,t.blocked_reason,a.id assignment_id,ws.session_id,
        max(t.updated_at,coalesce(a.updated_at,t.updated_at)) updated_at,
        (SELECT count(*) FROM reports WHERE task_id=t.id) report_count
        FROM tasks t {TASK_ASSIGNMENT}
        ORDER BY CASE t.status WHEN 'in_progress' THEN 0 WHEN 'review' THEN 1 WHEN 'todo' THEN 2
            WHEN 'backlog' THEN 3 WHEN 'done' THEN 4 ELSE 5 END,t.updated_at DESC,t.id DESC"
    );
    for t in typed::<TaskHead>(c, &sql, [])? {
        let Some(owner) = project_thread_id(&t.scope).or_else(|| task_owners.get(&t.id).cloned())
        else {
            continue;
        };
        task_owners.insert(t.id.clone(), owner.clone());
        let draft = drafts.entry(owner).or_default();
        draft.updated_at = draft.updated_at.max(t.updated_at);
        draft.tasks.push(t);
    }

    let sql = format!(
        "SELECT {EXEC_COLUMNS} {} WHERE d.dismissed=0
        ORDER BY coalesce(d.accepted_at,d.updated_at),d.rowid",
        execution_from()
    );
    for e in typed::<Execution>(c, &sql, [])? {
        let Some(g) = owners
            .get(&e.source_user_message_id)
            .and_then(|id| drafts.get_mut(id))
        else {
            continue;
        };
        g.updated_at = g.updated_at.max(e.updated_at);
        if e.current || matches!(e.execution_status.as_str(), "queued" | "running") {
            g.rollup.count(e.status());
            g.waiting |= e.status() == "waiting";
        }
        if e.kind == "helper" {
            g.helper_session = Some(e.target_session_id);
        }
    }

    // Never look up a Direct message by a worker's current session assignment.
    // A pruned source request cannot reappear in another thread after rebinding.
    for d in rows(
        c,
        "SELECT d.id,d.source_thread_id,d.source_request_id,d.state,d.updated_at,a.task_id
        FROM agent_direct_messages d LEFT JOIN assignments a ON a.id=d.assignment_id_at_send
        ORDER BY d.created_at,d.rowid",
        [],
    )? {
        let explicit = d["source_thread_id"]
            .as_str()
            .map(|id| roots.get(id).map_or(id, String::as_str));
        let owner = if let Some(req) = d["source_request_id"].as_str() {
            let Some(id) = owners.get(req) else { continue };
            if explicit.is_some_and(|tid| tid != id) {
                continue;
            }
            id.as_str()
        } else if let Some(id) =
            explicit.or_else(|| task_owners.get(s(&d, "task_id")).map(String::as_str))
        {
            id
        } else {
            continue;
        };
        if let Some(g) = drafts.get_mut(owner) {
            g.direct_ids.push(s(&d, "id").to_owned());
            g.updated_at = g
                .updated_at
                .max(serde_json::from_value(d["updated_at"].clone())?);
            g.rollup.count(direct_status(s(&d, "state")));
        }
    }
    for tr in rows(
        c,
        "SELECT * FROM triggers WHERE thread_id IS NOT NULL ORDER BY created_at,id",
        [],
    )? {
        let id = s(&tr, "thread_id");
        if let Some(g) = drafts.get_mut(roots.get(id).map_or(id, String::as_str)) {
            g.triggers.push(serde_json::from_value(tr)?);
        }
    }
    let meta: HashMap<_, _> = rows(c, "SELECT * FROM thread_meta", [])?
        .into_iter()
        .map(|v| (s(&v, "thread_id").to_owned(), v))
        .collect();
    let ttl = adhoc_retention_ttl_ms();
    let mut groups = Vec::with_capacity(drafts.len());
    for (id, draft) in drafts {
        let metadata = meta
            .get(&id)
            .or_else(|| draft.requests.iter().find_map(|r| meta.get(&r.root)));
        groups.push(draft.finish(id, metadata.unwrap_or(&Value::Null), ttl));
    }
    let priority = |g: &Group| {
        (
            g.row.archived_at.is_some() && !g.row.active,
            !g.row.pinned,
            !g.row.active,
            !g.row.needs_you,
            Reverse(g.row.updated_at),
            Reverse(g.row.last_user_seq),
        )
    };
    groups.sort_by(|a, b| {
        priority(a)
            .cmp(&priority(b))
            .then_with(|| a.row.id.cmp(&b.row.id))
    });
    Ok(groups)
}

impl Draft {
    fn finish(mut self, id: String, meta: &Value, ttl: i64) -> Group {
        let scope = id.strip_prefix("project:").map(str::to_owned);
        let kind = if scope.is_some() {
            ThreadKind::Project
        } else {
            ThreadKind::Adhoc
        };
        let first = self.requests.first();
        let last = self.requests.last();
        let task = self.tasks.first();
        let custom_title = meta["custom_title"].as_str().map(str::to_owned);
        let title = custom_title
            .clone()
            .or_else(|| scope.clone())
            .or_else(|| first.map(|r| truncate_chars(&text_preview(&r.preview), 72)))
            .unwrap_or_else(|| id.clone());
        let pinned = meta["pinned"] == true;
        let updated_at = self
            .updated_at
            .max(meta["updated_at"].as_i64().unwrap_or(self.updated_at));
        let pending = self.requests.iter().rev().find(|r| r.state != "handled");
        let blocked = self.tasks.iter().any(|t| {
            !matches!(t.status.as_str(), "done" | "cancelled")
                && t.blocked_reason.as_deref().is_some_and(|v| !v.is_empty())
        });
        let review = self.tasks.iter().any(|t| t.status == "review");
        let active = pending.is_some() || self.rollup.running + self.rollup.queued > 0;
        let needs_you = blocked
            || review
            || self.rollup.failed + self.rollup.unknown > 0
            || self.requests.iter().any(|r| r.state == "unknown")
            || last.and_then(|r| r.reply_kind.as_deref()) == Some("question");
        let execution = self.rollup.status(self.waiting);
        let status = if let Some(req) = pending {
            req.state.as_str()
        } else if blocked {
            "blocked"
        } else if review {
            "review"
        } else if execution != "done" {
            execution
        } else {
            task.map_or("done", |t| t.status.as_str())
        };
        if self.triggers.is_empty() {
            self.triggers.push(ThreadTriggerRow {
                id: "manual".into(),
                kind: "manual".into(),
                label: "Manual (on-demand)".into(),
                spec_json: "{}".into(),
                enabled: true,
                next_run_at: None,
                last_fired_at: last.map(|r| r.created_at),
                last_status: last.map(|r| r.state.clone()),
            });
        }
        let trigger_kind = self
            .triggers
            .iter()
            .find(|t| t.enabled)
            .unwrap_or(&self.triggers[0])
            .kind
            .clone();
        let protected = scope.is_some()
            || pinned
            || active
            || needs_you
            || ttl <= 0
            || self
                .triggers
                .iter()
                .any(|t| t.enabled && t.kind != "manual");
        let expires_at = (!protected).then(|| {
            meta["expires_at"]
                .as_i64()
                .unwrap_or_else(|| updated_at.saturating_add(ttl))
        });
        let executor = if self.tasks.iter().any(|t| t.assignment_id.is_some()) {
            "Worker"
        } else if self.helper_session.is_some() {
            "Helper·mem"
        } else {
            "Direct"
        };
        let row = ThreadSummaryRow {
            id,
            kind,
            title,
            scope,
            status: status.into(),
            active,
            needs_you,
            pinned,
            expires_at,
            trigger_kind,
            trigger_count: self.triggers.len() as i64,
            run_count: self.requests.len() + self.direct_ids.len(),
            report_count: self.tasks.iter().map(|t| t.report_count).sum(),
            latest_request_id: last.map(|r| r.id.clone()).unwrap_or_default(),
            first_user_seq: first.map_or(0, |r| r.user_seq),
            last_user_seq: last.map_or(0, |r| r.user_seq),
            primary_task_id: task.map(|t| t.id.clone()),
            primary_worker_id: task.and_then(|t| t.assignment_id.clone()),
            primary_worker_session_id: task.and_then(|t| t.session_id.clone()),
            primary_helper_session_id: self.helper_session,
            executor_label: executor.into(),
            updated_at,
            request_ids: self.requests.into_iter().map(|r| r.id).collect(),
            task_ids: self.tasks.into_iter().map(|t| t.id).collect(),
            custom_title,
            archived_at: meta["archived_at"].as_i64(),
        };
        Group {
            row,
            triggers: self.triggers,
            direct_ids: self.direct_ids,
        }
    }
}

fn thread_detail(c: &Connection, id: &str) -> Db<Option<ThreadWorkflowDetail>> {
    find_group(&groups(c)?, id)
        .map(|g| detail(c, g))
        .transpose()
}

fn detail(c: &Connection, g: &Group) -> Db<ThreadWorkflowDetail> {
    let thread = &g.row;
    let ids = serde_json::to_string(&thread.task_ids)?;
    let mut tasks = task_rows(c, "t.id IN (SELECT value FROM json_each(?))", [&ids], None)?;
    let order: HashMap<_, _> = thread
        .task_ids
        .iter()
        .enumerate()
        .map(|(n, k)| (k, n))
        .collect();
    tasks.sort_by_key(|t| order[&t.id]);
    let task_ids: Vec<_> = tasks.iter().map(|t| t.id.as_str()).collect();
    let reports = reports(c, &task_ids, false)?;
    let task_dossier = tasks.first().map(|t| dossier(c, t, &reports)).transpose()?;
    let memories = match thread.scope.as_deref() {
        Some(scope) => memories(c, Some(scope), 32)?,
        None => vec![],
    };
    let direct = direct_messages(c, &g.direct_ids)?;
    let (runs, helpers) = workflow(c, thread, &reports, &direct)?;
    Ok(ThreadWorkflowDetail {
        thread: thread.clone(),
        triggers: g.triggers.clone(),
        task_dossier,
        tasks,
        helpers,
        runs,
        memories,
        reports: reports.into_iter().map(|r| r.report).collect(),
    })
}

fn short(id: &str) -> String {
    id.chars().take(6).collect()
}

impl WorkflowStepRow {
    fn new(stage: StepStage, id: String, kind: &str, status: &str, title: &str, at: i64) -> Self {
        Self {
            id,
            stage,
            status: status.into(),
            title: title.into(),
            summary: String::new(),
            target_kind: kind.into(),
            target_ref: None,
            secondary_ref: None,
            timestamp_ms: Some(at),
            duration_ms: None,
            badge: None,
            detail_text: None,
            session_id: None,
            run_turn_id: None,
            run_id: None,
            task_message_id: None,
            delivery_status: None,
            is_ack: false,
            linked_report_id: None,
            parent_executor_id: None,
            executor_short_id: None,
            executor_name: None,
            task_title: None,
            to_label: None,
            semantic_kind: None,
            direction: None,
            from_label: None,
            resolved: false,
            executor_role: None,
            executor_label: None,
            peer_task_title: None,
        }
    }

    fn body(&mut self, text: &str) {
        self.summary = text_preview(text);
        self.detail_text = Some(text.into());
    }

    fn worker(&mut self, w: &WorkerFlowRow) {
        self.executor_short_id = Some(short(&w.id));
        self.executor_name = Some(w.worker_profile.clone());
        self.executor_role = w.role.clone();
        self.executor_label = w.label.clone();
        self.task_title = Some(w.task_title.clone());
    }
}

#[derive(Deserialize)]
struct Delegation {
    #[serde(flatten)]
    exec: Execution,
    target_agent_id: String,
    agent_name: String,
    task_message_id: String,
    assignment_id: Option<String>,
    execution_turn_id: Option<String>,
    label: Option<String>,
    result_message_id: Option<String>,
    result_preview: Option<String>,
    event_id: Option<String>,
    event_text: Option<String>,
    event_at: Option<i64>,
    created_at: i64,
    started_at: Option<i64>,
    settled_at: Option<i64>,
    user_seq: Option<i64>,
    source_preview: String,
}

impl Delegation {
    fn member(&self) -> String {
        self.label.clone().unwrap_or_else(|| short(&self.exec.id))
    }

    fn bind(&self, step: &mut WorkflowStepRow) {
        let e = &self.exec;
        // The assignment can have multiple dispatches even in a single request.
        // Nest reports and peer observations under the exact Execute identity.
        step.parent_executor_id = Some(e.id.clone());
        step.session_id = Some(e.target_session_id.clone());
        step.run_id = Some(e.id.clone());
        step.task_message_id = Some(self.task_message_id.clone());
        step.run_turn_id = self.execution_turn_id.clone();
        step.executor_name = Some(self.agent_name.clone());
    }

    fn execute(&self, worker: Option<&WorkerFlowRow>) -> WorkflowStepRow {
        let e = &self.exec;
        let status = e.status();
        let helper = e.kind == "helper";
        let title = if helper { "Helper" } else { "Worker" };
        let mut step = WorkflowStepRow::new(
            StepStage::Execute,
            format!("run:{}", e.id),
            &e.kind,
            status,
            title,
            self.created_at,
        );
        if let Some(w) = worker {
            step.worker(w);
            step.body(&w.prompt);
            step.summary = w.task_title.clone();
        } else if helper {
            step.summary = self.member();
            step.executor_short_id = Some(short(&e.id));
            step.executor_label = Some(self.member());
        }
        self.bind(&mut step);
        step.target_ref = Some(e.target_session_id.clone());
        step.delivery_status = Some(e.delivery_status.clone());
        step.secondary_ref = if helper {
            Some(e.id.clone())
        } else {
            self.assignment_id.clone()
        };
        step.duration_ms = self.settled_at.and_then(|end| {
            u64::try_from(end.saturating_sub(self.started_at.unwrap_or(self.created_at))).ok()
        });
        step.semantic_kind = Some(e.kind.clone());
        step.resolved = e.is_resolved_paused();
        step.badge = Some(
            match status {
                "done" if step.resolved => "resolved",
                "ended" => "ended_no_delivery",
                "waiting" => "waiting_peer",
                "failed" if e.execution_status == "not_executed" => "not_executed",
                s => s,
            }
            .into(),
        );
        step
    }

    fn helper(&self, direct: &[DirectMessage]) -> HelperFlowRow {
        let e = &self.exec;
        let last_direct = direct
            .iter()
            .rev()
            .find(|d| {
                d.target_kind == "helper"
                    && d.session_id.as_deref() == Some(&e.target_session_id)
                    && (d.target_id == e.id
                        || (d.target_id == e.target_session_id
                            && d.source_request_id.as_deref() == Some(&e.source_user_message_id)))
            })
            .cloned();
        HelperFlowRow {
            session_id: e.target_session_id.clone(),
            agent_id: self.target_agent_id.clone(),
            message_id: self.task_message_id.clone(),
            source_message_id: e.source_user_message_id.clone(),
            member: self.member(),
            state: e.execution_status.clone(),
            result_message_id: self.result_message_id.clone(),
            created_at: self.created_at,
            source_user_seq: self.user_seq,
            source_preview: Some(text_preview(&self.source_preview)),
            result_preview: self
                .result_preview
                .as_deref()
                .or(self.event_text.as_deref())
                .and_then(|s| clean_helper_preview(s, 400)),
            last_direct,
            run_id: Some(e.id.clone()),
            execution_status: Some(e.execution_status.clone()),
            delivery_status: Some(e.delivery_status.clone()),
            execution_turn_id: self.execution_turn_id.clone(),
        }
    }

    fn result_step(&self, worker: Option<&WorkerFlowRow>) -> Option<WorkflowStepRow> {
        let e = &self.exec;
        let helper = e.kind == "helper";
        let text = if helper {
            helper_result_body(
                self.event_text
                    .as_deref()
                    .or(self.result_preview.as_deref())?,
            )
            .trim()
        } else {
            self.event_text.as_deref()?
        };
        if text.is_empty() {
            return None;
        }
        let kind = if helper { "helper_result" } else { "alert" };
        let mut step = WorkflowStepRow::new(
            StepStage::Report,
            format!("{kind}:{}", e.id),
            if helper { "report" } else { "alert" },
            if helper { e.status() } else { "alert" },
            if helper {
                "Helper Result"
            } else {
                "Worker Alert"
            },
            self.event_at.or(self.settled_at).unwrap_or(e.updated_at),
        );
        if let Some(w) = worker {
            step.worker(w);
            step.secondary_ref = Some(w.task_id.clone());
        }
        self.bind(&mut step);
        step.body(text);
        step.target_ref = self
            .event_id
            .clone()
            .or_else(|| self.result_message_id.clone());
        if helper {
            step.executor_label = Some(self.member());
        }
        step.resolved = !helper && !e.current;
        step.badge = Some(if helper { kind } else { e.status() }.into());
        step.semantic_kind = Some(kind.into());
        step.to_label = Some("Router".into());
        Some(step)
    }

    fn report(&self, row: &TaskReport, worker: Option<&WorkerFlowRow>) -> WorkflowStepRow {
        let r = &row.report;
        let resolved =
            r.kind == "paused" && (!r.current || self.exec.report_id.as_ref() != Some(&r.id));
        let waiting = r.kind == "paused" && r.waiting_for.as_deref() == Some("dependency");
        let status = match r.kind.as_str() {
            "paused" if resolved => "done",
            "paused" if waiting => "waiting",
            "progress"
                if self.exec.execution_status == "running"
                    && self.exec.report_id.as_ref() == Some(&r.id) =>
            {
                "running"
            }
            "paused" | "failed" | "ready" => &r.kind,
            _ => "done",
        };
        let mut step = WorkflowStepRow::new(
            StepStage::Report,
            format!("report:{}", r.id),
            "report",
            status,
            &format!("Worker Report · {}", r.kind),
            r.created_at,
        );
        if let Some(w) = worker {
            step.worker(w);
        }
        self.bind(&mut step);
        step.target_ref = Some(r.id.clone());
        step.secondary_ref = Some(row.task_id.clone());
        step.resolved = resolved;
        step.badge = Some(
            if resolved {
                "resolved"
            } else if r.current {
                "✓ current"
            } else {
                "stale"
            }
            .into(),
        );
        step.from_label = step.task_title.clone();
        step.to_label = (!waiting).then(|| "Router".into());
        step.direction = Some("out".into());
        step.semantic_kind = Some(if waiting {
            "waiting_peer".into()
        } else {
            r.kind.clone()
        });
        let mut body = r.summary.clone();
        let evidence = match &r.evidence {
            Value::Null => None,
            Value::Array(a) if a.is_empty() => None,
            Value::Object(o) if o.is_empty() => None,
            Value::String(s) => Some(s.clone()),
            v => Some(v.to_string()),
        };
        if let Some(ev) = evidence.filter(|s| !s.trim().is_empty()) {
            body.push_str(&format!("\n\nEvidence:\n{ev}"));
        }
        if let Some(next) = &r.next_step {
            body.push_str(&format!("\n\nNext step:\n{next}"));
        }
        step.summary = text_preview(&r.summary);
        step.detail_text = Some(body);
        step
    }
}

#[derive(Deserialize)]
struct Request {
    id: String,
    user_seq: i64,
    text: String,
    created_at: i64,
    state: String,
    claim_turn: Option<String>,
    reply_to: Option<String>,
    parent_text: Option<String>,
    parent_kind: Option<String>,
    parent_user_seq: Option<i64>,
}

impl Request {
    fn start(self) -> WorkflowRunRow {
        let label = format!("User #U{}", self.user_seq);
        let mut trigger = WorkflowStepRow::new(
            StepStage::Trigger,
            format!("trigger:{}", self.id),
            "chat",
            "done",
            &label,
            self.created_at,
        );
        trigger.body(&self.text);
        trigger.target_ref = Some(self.id.clone());
        let status = match self.state.as_str() {
            "pending" => "pending",
            "claimed" => "running",
            "handled" => "done",
            _ => "unknown",
        };
        let mut route = WorkflowStepRow::new(
            StepStage::Route,
            format!("route:{}", self.id),
            "router",
            status,
            "Router",
            self.created_at,
        );
        route.target_ref = self.claim_turn;
        route.executor_name = Some("Router".into());
        route.summary = match status {
            "pending" => "Queued for Router",
            "running" => "Router routing…",
            "unknown" => "Delivery unconfirmed",
            _ => "Routed",
        }
        .into();
        let reply_to_label = self.parent_user_seq.map(|n| format!("#U{n}")).or_else(|| {
            self.parent_kind.map(|kind| match kind.as_str() {
                "answer" => "Router · Final".into(),
                "question" => "Router · Decision".into(),
                _ => format!("Router · {kind}"),
            })
        });
        WorkflowRunRow {
            run_seq: 0,
            request_id: self.id,
            user_seq: self.user_seq,
            trigger_kind: "user".into(),
            trigger_label: label,
            status: self.state,
            started_at: self.created_at,
            finished_at: None,
            steps: vec![trigger, route],
            rollup: WorkflowRunRollup::default(),
            reply_to: self.reply_to,
            reply_to_label,
            reply_to_preview: self.parent_text.as_deref().map(text_preview),
        }
    }
}

impl WorkflowRunRow {
    fn reply(&mut self, reply: ChatMessage, latest: bool) {
        let ack = reply.kind == "ack";
        if ack && !self.steps[1].is_ack {
            let route = &mut self.steps[1];
            route.body(&reply.text);
            route.is_ack = true;
            route.semantic_kind = Some(reply.kind);
            route.secondary_ref = Some(reply.id);
            route.timestamp_ms = Some(reply.created_at);
            return;
        }
        if latest && !ack {
            self.rollup.decision_needed = reply.kind == "question";
        }
        let mut step = WorkflowStepRow::new(
            StepStage::Deliver,
            format!("deliver:{}", reply.id),
            if ack { "chat_reply" } else { "deliver" },
            "done",
            "Reply",
            reply.created_at,
        );
        step.body(&reply.text);
        step.is_ack = ack;
        step.target_ref = Some(reply.id);
        step.secondary_ref = reply.task_id.or_else(|| reply.report_id.clone());
        step.run_id = reply.run_id;
        step.linked_report_id = reply.report_id;
        step.executor_name = Some("Router".into());
        step.semantic_kind = Some(reply.kind);
        step.to_label = Some("User".into());
        self.steps.push(step);
    }

    fn finish(&mut self) {
        let waiting = self
            .steps
            .iter()
            .any(|s| s.stage == StepStage::Execute && s.status == "waiting");
        self.status = match self.status.as_str() {
            "pending" | "claimed" => "running",
            "unknown" => "unknown",
            _ => self.rollup.status(waiting),
        }
        .to_owned();
        if matches!(
            self.status.as_str(),
            "running" | "queued" | "waiting" | "unknown"
        ) {
            self.finished_at = None;
        } else {
            self.finished_at = self
                .steps
                .iter()
                .filter_map(|s| s.timestamp_ms)
                .chain(self.finished_at)
                .max();
        }
    }
}

fn direct_run(d: &DirectMessage) -> WorkflowRunRow {
    let label = if d.target_kind == "worker" {
        "Direct → Worker"
    } else {
        "Direct → Helper"
    };
    let status = direct_status(&d.state);
    let mut trigger = WorkflowStepRow::new(
        StepStage::Trigger,
        format!("direct:{}", d.id),
        "direct",
        status,
        label,
        d.created_at,
    );
    trigger.body(&d.text);
    trigger.target_ref = Some(d.id.clone());
    trigger.secondary_ref = d
        .assignment_id_at_send
        .clone()
        .or_else(|| Some(d.target_id.clone()));
    trigger.run_turn_id = d.bound_turn_id.clone();
    trigger.badge = Some(d.state.clone());
    trigger.semantic_kind = Some("direct".into());
    let mut steps = vec![trigger];
    let finished_at = matches!(d.state.as_str(), "answered" | "failed")
        .then(|| d.answered_at.unwrap_or(d.updated_at));
    if let Some(at) = finished_at {
        let mut reply = WorkflowStepRow::new(
            StepStage::Deliver,
            format!("direct-reply:{}", d.id),
            "direct_reply",
            status,
            "Direct reply",
            at,
        );
        if let Some(text) = d.reply_text.as_ref().or(d.error.as_ref()) {
            reply.body(text);
        }
        reply.target_ref = Some(d.id.clone());
        reply.secondary_ref = d.session_id.clone();
        reply.run_turn_id = d.reply_turn_id.clone();
        reply.semantic_kind = Some("direct".into());
        steps.push(reply);
    }
    let mut rollup = WorkflowRunRollup::default();
    rollup.count(status);
    WorkflowRunRow {
        run_seq: 0,
        request_id: format!("direct:{}", d.id),
        user_seq: 0,
        trigger_kind: "direct".into(),
        trigger_label: label.into(),
        status: status.into(),
        started_at: d.created_at,
        finished_at,
        steps,
        rollup,
        reply_to: d.source_request_id.clone(),
        reply_to_preview: None,
        reply_to_label: None,
    }
}

#[derive(Deserialize)]
struct Peer {
    id: String,
    request_id: Option<String>,
    from_run_id: Option<String>,
    from_session_id: String,
    call_turn: String,
    from_assignment_id: String,
    to_assignment_id: String,
    to_run_id: Option<String>,
    to_request_id: Option<String>,
    to_session_id: String,
    bound_turn_id: Option<String>,
    state: String,
    mode: String,
    text: String,
    created_at: i64,
    bound_at: Option<i64>,
}

impl Peer {
    fn step(&self, incoming: bool, workers: &HashMap<String, WorkerFlowRow>) -> WorkflowStepRow {
        let from = workers.get(&self.from_assignment_id);
        let to = workers.get(&self.to_assignment_id);
        let prefix = if incoming { "peer-in" } else { "peer" };
        let at = if incoming {
            self.bound_at.unwrap_or(self.created_at)
        } else {
            self.created_at
        };
        let mut step = WorkflowStepRow::new(
            StepStage::Peer,
            format!("{prefix}:{}", self.id),
            "peer",
            &self.state,
            "Peer",
            at,
        );
        if let Some(worker) = if incoming { to } else { from } {
            step.worker(worker);
        }
        step.peer_task_title = if incoming { from } else { to }.map(|w| w.task_title.clone());
        step.body(&self.text);
        step.from_label = Some(format_peer_identity(from, &self.from_assignment_id));
        step.to_label = Some(format_peer_identity(to, &self.to_assignment_id));
        step.target_ref = Some(self.id.clone());
        step.secondary_ref = Some(self.to_assignment_id.clone());
        step.direction = Some(if incoming { "in" } else { "out" }.into());
        step.badge = Some(self.state.clone());
        step.semantic_kind = Some(self.mode.clone());
        step
    }
}

fn resolve_assignment_exec<'a>(list: &[&'a Delegation], ts: i64) -> Option<&'a Delegation> {
    let count = list.partition_point(|d| d.created_at <= ts);
    count.checked_sub(1).and_then(|i| list.get(i).copied())
}

fn workflow(
    c: &Connection,
    thread: &ThreadSummaryRow,
    reports: &[TaskReport],
    direct: &[DirectMessage],
) -> Db<(Vec<WorkflowRunRow>, Vec<HelperFlowRow>)> {
    let ids = serde_json::to_string(&thread.request_ids)?;
    let mut runs: Vec<_> = typed::<Request>(
        c,
        "SELECT m.id,m.user_seq,m.text,m.created_at,m.state,m.claim_turn,m.reply_to,
        p.text parent_text,p.kind parent_kind,p.user_seq parent_user_seq
        FROM chat_messages m LEFT JOIN chat_messages p ON p.id=m.reply_to AND p.direction!='report'
        WHERE m.direction='user' AND m.id IN (SELECT value FROM json_each(?)) ORDER BY m.seq",
        [&ids],
    )?
    .into_iter()
    .map(Request::start)
    .collect();
    let index: HashMap<_, _> = thread
        .request_ids
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), i))
        .collect();
    let workers: HashMap<_, _> = workers(
        c,
        "a.task_id IN (SELECT value FROM json_each(?))",
        [serde_json::to_string(&thread.task_ids)?],
    )?
    .into_iter()
    .map(|w| (w.id.clone(), w))
    .collect();
    let delegations = typed::<Delegation>(
        c,
        &format!(
            "SELECT {EXEC_COLUMNS},d.target_agent_id,d.task_message_id,
        d.assignment_id,d.execution_turn_id,d.label,d.result_message_id,d.result_preview,
        coalesce(d.accepted_at,d.updated_at) created_at,d.started_at,d.settled_at,
        coalesce(p.name,d.target_agent_id) agent_name,m.user_seq,substr(m.text,1,240) source_preview,
        ev.id event_id,ev.text event_text,ev.created_at event_at
        {} JOIN chat_messages m ON m.id=d.source_user_message_id
        LEFT JOIN agent_profiles p ON p.agent_id=d.target_agent_id
        LEFT JOIN chat_messages ev ON ev.run_id=d.id AND ev.direction='report' AND ev.report_id IS NULL
            AND ev.event_kind=CASE d.kind WHEN 'helper' THEN 'helper_result' ELSE 'worker_alert' END
        WHERE d.source_user_message_id IN (SELECT value FROM json_each(?)) AND d.dismissed=0
        ORDER BY created_at,d.rowid", execution_from()
        ),
        [&ids],
    )?;
    let mut by_id = HashMap::new();
    // The query orders each assignment's dispatches by creation time, then rowid.
    let mut by_assignment = HashMap::new();
    let mut helpers = Vec::new();
    for d in &delegations {
        let e = &d.exec;
        by_id.insert(e.id.as_str(), d);
        if let Some(a) = d.assignment_id.as_deref() {
            by_assignment
                .entry((e.source_user_message_id.as_str(), a))
                .or_insert_with(Vec::new)
                .push(d);
        }
        let run = &mut runs[index[e.source_user_message_id.as_str()]];
        let worker = d.assignment_id.as_ref().and_then(|a| workers.get(a));
        run.steps.push(d.execute(worker));
        run.rollup.count(e.status());
        run.finished_at = run.finished_at.max(d.settled_at);
        if e.kind == "helper" {
            helpers.push(d.helper(direct));
        }
    }
    helpers.reverse();

    // Only a unique turn match can override the request frozen at Gate.
    let peers = typed::<Peer>(c, "WITH observations AS (
        SELECT p.id,p.run_request_id request_id,p.from_run_id,p.from_assignment_id,p.to_assignment_id,
            p.from_session_id,p.call_turn,p.to_session_id,p.bound_turn_id,p.state,p.mode,p.text,p.created_at,p.bound_at,dest.id to_run_id,
            CASE WHEN p.state='bound' AND p.bound_turn_id IS NOT NULL
                THEN coalesce(dest.source_user_message_id,p.to_request_id) END to_request_id
        FROM peer_observations p
        LEFT JOIN delegation_runs dest ON dest.id=(
            SELECT min(d.id) FROM delegation_runs d WHERE p.state='bound' AND d.assignment_id=p.to_assignment_id
            AND d.target_session_id=p.to_session_id AND d.execution_turn_id=p.bound_turn_id HAVING count(*)=1)
        ) SELECT * FROM observations WHERE request_id IN (SELECT value FROM json_each(?1))
           OR to_request_id IN (SELECT value FROM json_each(?1))
        ORDER BY created_at,id", [&ids])?;
    for p in peers {
        for (incoming, request, run_id, assignment) in [
            (false, &p.request_id, &p.from_run_id, &p.from_assignment_id),
            (true, &p.to_request_id, &p.to_run_id, &p.to_assignment_id),
        ] {
            let Some(&i) = request.as_deref().and_then(|id| index.get(id)) else {
                continue;
            };
            let mut step = p.step(incoming, &workers);
            if let Some(d) = run_id.as_deref().and_then(|id| by_id.get(id)) {
                d.bind(&mut step);
            } else {
                // A standalone turn can nest under an Execute without sharing its identity.
                if incoming {
                    step.session_id = Some(p.to_session_id.clone());
                    step.run_turn_id = p.bound_turn_id.clone();
                } else {
                    step.session_id = Some(p.from_session_id.clone());
                    step.run_turn_id = Some(p.call_turn.clone());
                }
                if run_id.is_none() {
                    step.parent_executor_id = by_assignment
                        .get(&(runs[i].request_id.as_str(), assignment.as_str()))
                        .and_then(|list| {
                            resolve_assignment_exec(list, step.timestamp_ms.unwrap_or(p.created_at))
                        })
                        .map(|d| d.exec.id.clone());
                }
            }
            runs[i].steps.push(step);
        }
    }
    for row in reports.iter().rev() {
        let Some(d) = row.report.run_id.as_deref().and_then(|id| by_id.get(id)) else {
            continue;
        };
        let run = &mut runs[index[d.exec.source_user_message_id.as_str()]];
        run.steps
            .push(d.report(row, workers.get(&row.report.assignment_id)));
    }
    for d in &delegations {
        if let Some(result) = d.result_step(d.assignment_id.as_ref().and_then(|a| workers.get(a))) {
            runs[index[d.exec.source_user_message_id.as_str()]]
                .steps
                .push(result);
        }
    }
    for reply in typed::<ChatMessage>(
        c,
        "SELECT * FROM chat_messages WHERE direction='reply'
        AND reply_to IN (SELECT value FROM json_each(?)) ORDER BY seq",
        [&ids],
    )? {
        if let Some(&i) = reply.reply_to.as_deref().and_then(|id| index.get(id)) {
            runs[i].reply(reply, i + 1 == index.len());
        }
    }
    for run in &mut runs {
        run.finish();
    }
    if !direct.is_empty() {
        runs.extend(direct.iter().map(direct_run));
        runs.sort_by_key(|r| (r.started_at, r.trigger_kind == "direct"));
    }
    for (i, run) in runs.iter_mut().enumerate() {
        run.run_seq = i + 1;
    }
    Ok((runs, helpers))
}

fn context_field(
    run: &WorkflowRunRow,
    predicate: impl Fn(&WorkflowStepRow) -> bool,
) -> Option<String> {
    let text = run
        .steps
        .iter()
        .filter(|s| predicate(s))
        .map(|s| s.detail_text.as_deref().unwrap_or(&s.summary))
        .filter(|s| !s.trim().is_empty())
        .collect::<Vec<_>>()
        .join(" | ");
    (!text.is_empty()).then(|| truncate_chars(text.trim(), 400))
}

fn context_brief(c: &Connection, id: &str, current: Option<&str>) -> Db<Option<Value>> {
    let Some(detail) = thread_detail(c, id)? else {
        return Ok(None);
    };
    let thread = &detail.thread;
    let mut prior = Vec::new();
    let mut lines = Vec::new();
    let mut omitted = 0usize;
    let mut bytes = 2;
    let mut chars = 0;
    for run in detail.runs.iter().rev() {
        if current == Some(&run.request_id) || run.finished_at.is_none() {
            continue;
        }
        if prior.len() == 6 || omitted > 0 {
            omitted += 1;
            continue;
        }
        let request = truncate_chars(&run.steps[0].summary, 200);
        let helper = context_field(run, |s| s.badge.as_deref() == Some("helper_result"));
        let reply = context_field(run, |s| {
            s.stage == StepStage::Deliver && !s.is_ack && s.status == "done"
        })
        .or_else(|| context_field(run, |s| s.is_ack));
        let entry = json!({"run_seq":run.run_seq,"user_seq":run.user_seq,"request_id":run.request_id,
            "request":request,"helper_result":helper,"reply":reply});
        bytes += serde_json::to_vec(&entry)?.len() + usize::from(!prior.is_empty());
        if bytes > 4096 {
            omitted += 1;
            continue;
        }
        prior.push(entry);
        let mut line = if run.trigger_kind == "direct" {
            format!("[{}]: {request}", run.trigger_label)
        } else {
            format!("#U{}: {request}", run.user_seq)
        };
        if let Some(h) = helper {
            line.push_str(&format!(" | helper: {}", truncate_chars(&h, 260)));
        }
        if let Some(r) = reply {
            line.push_str(&format!(" | reply: {}", truncate_chars(&r, 260)));
        }
        chars += line.chars().count() + usize::from(!lines.is_empty());
        if chars <= 2000 {
            lines.push(line);
        }
    }
    prior.reverse();
    lines.reverse();
    let helper = detail
        .helpers
        .iter()
        .find(|h| current != Some(&h.source_message_id))
        .map(|h| {
            json!({
                "member":h.member,"session_id":h.session_id,"state":h.state,"run_id":h.run_id,
            })
        });
    let tasks: Vec<_> = detail
        .tasks
        .iter()
        .take(12)
        .map(|t| {
            json!({
                "id":t.id,"title":t.title,"status":t.status,"scope":t.scope,
            })
        })
        .collect();
    let active: Vec<_> = detail.tasks.iter().filter(|t| !matches!(t.status.as_str(), "done" | "cancelled")
        && t.assignment_status.as_deref() == Some("active")).take(12).map(|t| json!({
        "task_id":t.id,"task_title":t.title,"assignment_id":t.assignment_id,
        "worker_profile":t.worker_profile,"session_id":t.session_id,"status":t.assignment_status,
    })).collect();
    let mut brief = json!({
        "thread_id":thread.id,"kind":thread.kind,"title":thread.title,"scope":thread.scope,
        "tasks":tasks,"prior_runs":prior,"prior_summary":lines.join("\n"),
        "previous_helper":helper,"active_workers":active,
    });
    if omitted > 0 {
        brief["omitted_prior_runs"] = json!(omitted);
    }
    Ok(Some(brief))
}
