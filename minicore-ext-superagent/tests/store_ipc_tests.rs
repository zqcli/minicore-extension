//! Host 0.28.0 / schema v2: exercise the same intent, gate, snapshot and inbox
//! boundaries as the service, without a live Host or wall-clock synchronization.
use minicore_ext_superagent::{
    ipc::{ChatClient, ChatIpcBackend, ChatIpcServer},
    recall::Recall,
    store::{ReadOnlyLedger, ReportRow, StepStage, Store, ThreadWorkflowDetail},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{fs, sync::Arc};
use tempfile::{TempDir, tempdir};

const USER: &str = "0123456789abcdef0123456789abcdef";
const OTHER: &str = "abcdef0123456789abcdef0123456789";
const THREAD: &str = "project:alpha";
const STOP_REPORT: &str = "stale or mismatched Worker assignment: assignment no longer active or task closed; stop work on this task and do not retry superagent_report";
type Receipt = Result<Value, String>;

fn field<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key]
        .as_str()
        .unwrap_or_else(|| panic!("missing {key}: {row}"))
}

fn id(row: &Value) -> &str {
    field(row, "id")
}

fn task_id(assignment: &Value) -> &str {
    field(assignment, "task_id")
}

#[track_caller]
fn rejected<T>(result: Result<T, String>, reason: &str) {
    let error = result.err().expect("unexpected success");
    assert!(error.contains(reason), "expected {reason:?} in {error:?}");
}

fn router(call: &str) -> Value {
    json!({"host_id":"host", "host_incarnation":"inc", "agent_id":"router-agent",
        "session_id":"router", "turn_id":"turn", "call_id":call, "chat_source":true})
}

fn source(call: &str) -> Value {
    let mut ctx = router(call);
    ctx["source_message_id"] = json!(USER);
    ctx
}

fn claim(db: &Store) -> Value {
    db.claim_inbox(&router("claim"), "host", "inc", None, 16)
        .unwrap()
}

fn fixture() -> (TempDir, Store) {
    let dir = tempdir().unwrap();
    let db = Store::open(dir.path().join("ledger")).unwrap();
    db.set_setting("router_session", "router").unwrap();
    db.submit_in_thread_reply(USER, "Build a sundial", Some(THREAD), None)
        .unwrap();
    let inbox = claim(&db);
    assert_eq!(inbox["items"][0]["id"], USER);
    assert_eq!(inbox["items"][0]["state"], "claimed");
    (dir, db)
}

fn task(db: &Store, name: &str) -> Value {
    db.create_task(
        name,
        "goal",
        &json!(["verified"]),
        "alpha",
        "todo",
        &source(&format!("task-{name}")),
    )
    .unwrap()
}

fn bind(db: &Store, task: &str, worker: &str, role: &str) -> Receipt {
    db.bind_assignment(
        task,
        worker,
        "work",
        Some(role),
        None,
        false,
        &source(&format!("bind-{task}")),
    )
}

fn worker(db: &Store, session: &str, role: &str) -> Value {
    let reserved = db
        .find_or_reserve_worker_session(
            "host",
            "alpha",
            session,
            "worker",
            Some(role),
            None,
            session,
        )
        .unwrap();
    assert_eq!(reserved["action"], "reserved");
    db.confirm_worker_session(id(&reserved["worker_session"]), session, session, None, 1)
        .unwrap()
}

fn assign(db: &Store, session: &str, role: &str) -> Value {
    let worker = worker(db, session, role);
    bind(db, id(&task(db, session)), id(&worker), role).unwrap()
}

fn prepare(db: &Store, a: &Value, mid: &str) -> Value {
    let intent = db
        .prepare_worker_intent(
            "host",
            "inc",
            &router(&format!("prepare-{mid}")),
            "worker_delegate",
            id(a),
            Some(USER),
            None,
        )
        .unwrap();
    assert_eq!(intent["state"], "prepared");
    intent
}

// Bind the actual intent, then construct the native observation separately so
// tests can interleave late acceptance, missing facts, and business mutations.
fn gate(db: &Store, intent: &Value, mid: &str) -> Value {
    let session = intent["expected_session_id"].as_str();
    let agent = field(intent, "expected_agent_id");
    let call = format!("delegate-{mid}");
    let bound = db
        .bind_intent_in_gate(
            "host",
            "inc",
            "router",
            "turn",
            &call,
            if session.is_some() {
                "delegate"
            } else {
                "create"
            },
            session,
            intent["helper_alias"].as_str(),
            Some(agent),
        )
        .unwrap();
    assert_eq!(id(&bound), id(intent));
    assert_eq!(bound["state"], "gate_bound");
    json!({
        "host_id":"host", "host_incarnation":"inc", "task_message_id":mid,
        "caller":{"agent_id":"router-agent","session_id":"router"},
        "origin":{"turn_id":"turn","tool_call_id":call},
        "target":{"agent_id":agent,"session_id":session.unwrap_or("helper-session")},
        "revision":1, "accepted_at":10,
        "execution":{"status":"running","turn_id":format!("exec-{mid}")},
        "delivery":{"status":"pending"}
    })
}

fn observe(db: &Store, snap: &Value) -> Value {
    db.upsert_delegation_snapshot(snap)
        .unwrap()
        .expect("new Host revision")
}

fn start(db: &Store, a: &Value, mid: &str) -> Value {
    let snap = gate(db, &prepare(db, a, mid), mid);
    let run = observe(db, &snap);
    assert_eq!(run["assignment_id"], id(a));
    assert_eq!(run["execution_status"], "running");
    snap
}

fn helper(db: &Store) -> Value {
    let intent = db
        .prepare_helper_intent("host", "inc", &router("helper"), "helper", USER, None, None)
        .unwrap();
    let snap = gate(db, &intent, "help");
    assert_eq!(observe(db, &snap)["kind"], "helper");
    snap
}

fn settle(db: &Store, snap: &Value, outcome: &str) -> Value {
    let mut last = snap.clone();
    last["revision"] = json!(3);
    last["execution"]["status"] = json!(outcome);
    let result = format!("result-{}", field(snap, "task_message_id"));
    last["delivery"] = json!({"status":"accepted", "message_id":result});
    let run = observe(db, &last);
    assert_eq!(run["execution_status"], outcome);
    assert_eq!(run["delivery_status"], "accepted");
    run
}

fn recover(db: &Store, snap: &Value) -> Value {
    let assoc = json!({
        "task_message_id":snap["task_message_id"], "origin":snap["origin"],
        "parent":snap["caller"], "child":snap["target"],
        "terminal":{"kind":"executed", "outcome":"completed", "turn_id":snap["execution"]["turn_id"]}
    });
    db.recover_delegation_from_association("host", "inc", &assoc, "history", None)
        .unwrap()
        .unwrap()
}

fn report(db: &Store, snap: &Value, kind: &str, call: &str, covers: &[String]) -> Receipt {
    let mut ctx = snap["target"].clone();
    ctx["turn_id"] = snap["execution"]["turn_id"].clone();
    ctx["call_id"] = json!(call);
    db.add_report(
        &ctx,
        "host",
        "inc",
        field(snap, "task_message_id"),
        kind,
        call,
        &json!(["proof"]),
        None,
        (kind == "paused").then_some("coordinator"),
        covers,
    )
}

fn ready(db: &Store, snap: &Value) -> Value {
    report(db, snap, "ready", "deliver", &[]).unwrap()
}

fn event(db: &Store, run: &Value) -> Value {
    db.project_native_result_event(
        id(run),
        run["result_message_id"].as_str(),
        None,
        None,
        false,
    )
    .unwrap()
    .unwrap()
}

fn view(db: &Store) -> ReadOnlyLedger {
    ReadOnlyLedger::open(db.path()).unwrap()
}

fn flow(db: &Store) -> ThreadWorkflowDetail {
    view(db).thread_workflow_detail(THREAD).unwrap().unwrap()
}

fn projected(db: &Store, r: &Value) -> ReportRow {
    let row = view(db)
        .board_task_detail(task_id(r))
        .unwrap()
        .unwrap()
        .reports
        .into_iter()
        .find(|row| row.id == id(r))
        .unwrap();
    assert_eq!(db.get_report(id(r)).unwrap()["current"], row.current);
    row
}

#[test]
fn fresh_ledger_is_v2_and_read_only_open_never_creates_a_database() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    assert!(ReadOnlyLedger::open(&path).is_err());
    assert!(!path.exists());
    let db = Store::open(&path).unwrap();
    assert_eq!(db.setting("schema_version").unwrap().as_deref(), Some("2"));
    drop(db);
    assert!(
        ReadOnlyLedger::open(&path)
            .unwrap()
            .flow_threads()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn legacy_ledgers_are_refused_by_both_openers_without_changing_a_byte() {
    for schema in [
        "CREATE TABLE effects(id TEXT); INSERT INTO effects VALUES('preserve');",
        "CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT);",
        "CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT); INSERT INTO settings VALUES('schema_version','1');",
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("legacy");
        Connection::open(&path)
            .unwrap()
            .execute_batch(schema)
            .unwrap();
        let original = fs::read(&path).unwrap();
        rejected(ReadOnlyLedger::open(&path), "expected v2");
        assert_eq!(fs::read(&path).unwrap(), original);
        rejected(Store::open(&path), "expected v2");
        assert_eq!(fs::read(&path).unwrap(), original);
    }
}

fn assert_invalid_v2_untouched(sql: &str, reason: &str) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    drop(Store::open(&path).unwrap());
    let c = Connection::open(&path).unwrap();
    let mode: String = c
        .query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
    c.execute_batch(sql).unwrap();
    drop(c);
    let original = fs::read(&path).unwrap();
    rejected(Store::open(&path), reason);
    assert_eq!(fs::read(&path).unwrap(), original);
    rejected(ReadOnlyLedger::open(&path), reason);
    assert_eq!(fs::read(&path).unwrap(), original);
}

#[test]
fn mixed_v2_ledger_is_refused_before_wal() {
    assert_invalid_v2_untouched("CREATE TABLE effects(id TEXT)", "legacy table effects");
}

#[test]
fn incomplete_v2_ledger_is_refused_before_wal() {
    assert_invalid_v2_untouched(
        "DROP TABLE delegation_runs",
        "missing table delegation_runs",
    );
    assert_invalid_v2_untouched(
        "ALTER TABLE peer_observations DROP COLUMN to_request_id",
        "to_request_id",
    );
}

#[test]
fn fixed_roster_reconciles_unknown_creation_and_isolates_profiles_and_projects() {
    let (_dir, db) = fixture();
    let reserve = |scope, profile, op| {
        db.find_or_reserve_worker_session("host", scope, "build", profile, None, None, op)
    };
    let first = reserve("alpha", "worker", "op").unwrap();
    assert_eq!(first["action"], "reserved");
    let worker = id(&first["worker_session"]);
    rejected(reserve("alpha", "worker", "retry"), "creating");
    db.mark_worker_session_unknown(worker, "op").unwrap();
    rejected(reserve("alpha", "worker", "retry"), "unknown");
    rejected(
        db.confirm_worker_session(worker, "retry", "a", None, 1),
        "reservation changed",
    );
    let confirmed = db
        .confirm_worker_session(worker, "op", "a", None, 1)
        .unwrap();
    assert_eq!(confirmed["lifecycle"], "ready");
    let reused = reserve("alpha", "worker", "retry").unwrap();
    assert_eq!(reused["action"], "reused");
    assert_eq!(reused["worker_session"], confirmed);
    rejected(reserve("alpha", "other", "retry"), "different profile");
    let beta = reserve("beta", "worker", "beta-op").unwrap();
    assert_eq!(beta["action"], "reserved");
    let other = id(&beta["worker_session"]);
    assert_ne!(other, worker);
    db.confirm_worker_session(other, "beta-op", "b", None, 1)
        .unwrap();
    rejected(
        bind(&db, id(&task(&db, "alpha-only")), other, "dev"),
        "task project",
    );
    for (scope, expected) in [("alpha", worker), ("beta", other)] {
        let roster = db.list_worker_sessions(Some(scope), false).unwrap();
        assert_eq!(roster.len(), 1);
        assert_eq!(id(&roster[0]), expected);
    }
}

#[test]
fn g11_reused_worker_rejects_late_a_report_while_b_is_running() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let worker = field(&a, "worker_session_id");
    let b_task = task(&db, "second");
    let bind_b = || bind(&db, id(&b_task), worker, "dev");
    rejected(bind_b(), "live assignment");
    let first = start(&db, &a, "A");
    let r = ready(&db, &first);
    settle(&db, &first, "completed");
    db.approve_task_with_report(task_id(&a), 1, Some(id(&r)))
        .unwrap();
    assert_eq!(db.get_assignment(id(&a)).unwrap()["status"], "ended");
    let b = bind_b().unwrap();
    assert_eq!(b["host_session_id"], a["host_session_id"]);
    let second = start(&db, &b, "B");
    let before = db.get_task(id(&b_task)).unwrap();
    assert_eq!(before["status"], "in_progress");
    rejected(report(&db, &first, "failed", "late", &[]), STOP_REPORT);
    assert_eq!(db.get_task(id(&b_task)).unwrap(), before);
    assert!(db.list_reports(id(&b_task), 10).unwrap().is_empty());
    assert_eq!(db.list_reports(task_id(&a), 10).unwrap().len(), 1);
    assert_eq!(ready(&db, &second)["assignment_id"], id(&b));
}

fn assert_retiring(db: &Store, a: &Value, next: &Value) {
    let row = db.get_assignment(id(a)).unwrap();
    assert_eq!(row["status"], "retiring");
    assert!(row["ended_at"].is_null());
    rejected(
        bind(db, id(next), field(a, "worker_session_id"), "dev"),
        "live assignment",
    );
}

fn assert_released(db: &Store, a: &Value, next: &Value) {
    let row = db.get_assignment(id(a)).unwrap();
    assert_eq!(row["status"], "ended");
    assert!(row["ended_at"].is_i64());
    let b = bind(db, id(next), field(a, "worker_session_id"), "dev").unwrap();
    assert_eq!(b["status"], "active");
}

fn close(db: &Store, a: &Value) {
    let done = db
        .update_task(
            task_id(a),
            &json!({"status":"done"}),
            None,
            None,
            &source("close"),
        )
        .unwrap();
    assert_eq!(done["status"], "done");
}

#[test]
fn retiring_waits_for_execution_and_delivery_and_ignores_stale_revisions() {
    for state in ["queued", "running", "unknown", "completed"] {
        let (_dir, db) = fixture();
        let a = assign(&db, "builder", "dev");
        let next = task(&db, "next");
        let mut snap = gate(&db, &prepare(&db, &a, "job"), "job");
        if state != "unknown" {
            snap["execution"]["status"] = json!(state);
        }
        if state == "queued" {
            snap["execution"]["turn_id"] = Value::Null;
        }
        let run = observe(&db, &snap);
        if state == "unknown" {
            assert!(db.mark_run_unknown(id(&run), "Host lost").unwrap());
        }
        assert_eq!(db.get_run(id(&run)).unwrap()["execution_status"], state);
        close(&db, &a);
        assert_retiring(&db, &a, &next);
        let mut pending = snap.clone();
        pending["revision"] = json!(2);
        pending["execution"] = json!({"status":"completed", "turn_id":"exec-job"});
        assert_eq!(observe(&db, &pending)["delivery_status"], "pending");
        assert_retiring(&db, &a, &next);
        assert!(db.mark_run_unknown(id(&run), "lost delivery").unwrap());
        assert_eq!(db.get_run(id(&run)).unwrap()["delivery_status"], "unknown");
        assert_retiring(&db, &a, &next);
        let settled = settle(&db, &pending, "completed");
        assert_released(&db, &a, &next);
        assert!(db.upsert_delegation_snapshot(&snap).unwrap().is_none());
        assert_eq!(db.get_run(id(&run)).unwrap(), settled);
    }
}

#[test]
fn terminal_history_holds_retiring_worker_until_delivery_settles() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let next = task(&db, "next");
    let snap = gate(&db, &prepare(&db, &a, "history"), "history");
    close(&db, &a);
    assert_retiring(&db, &a, &next);
    let row = recover(&db, &snap);
    assert_eq!(row["execution_status"], "completed");
    assert_eq!(row["delivery_status"], "unknown");
    assert!(row["accepted_at"].is_null());
    assert_eq!(db.list_unsettled_runs("host", None).unwrap(), vec![row]);
    assert_retiring(&db, &a, &next);
    settle(&db, &snap, "completed");
    assert!(db.list_unsettled_runs("host", None).unwrap().is_empty());
    assert_released(&db, &a, &next);
}

fn sql_text(db: &Store, sql: &str, key: &str) -> String {
    Connection::open(db.path())
        .unwrap()
        .query_row(sql, [key], |row| row.get(0))
        .unwrap()
}

#[test]
fn retiring_worker_keeps_history_but_cannot_report_or_be_approved() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let reviewer = assign(&db, "reviewer", "reviewer");
    let snap = start(&db, &a, "build");
    let r = ready(&db, &snap);
    assert!(projected(&db, &r).approvable);
    authorize(&db, &r, &reviewer);
    let retired = db.retire_assignment(id(&a), &source("retire")).unwrap();
    assert_eq!(retired["status"], "retiring");
    assert_eq!(grant_state(&db, &r), "revoked");
    rejected(report(&db, &snap, "ready", "late", &[]), STOP_REPORT);
    assert_eq!(id(&ready(&db, &snap)), id(&r));
    let history = flow(&db).reports;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id, id(&r));
    assert!(!history[0].current && !history[0].approvable);
    assert!(!projected(&db, &r).current);
    rejected(
        db.approve_task_with_report(task_id(&a), 1, Some(id(&r))),
        "no matching current",
    );
    rejected(
        db.authorize_review(task_id(&a), id(&reviewer), &source("renew")),
        "distinct active Workers",
    );
}

#[test]
fn cancellation_freezes_binding_and_stops_only_the_matching_turn() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let mut snap = start(&db, &a, "build");
    let saved = ready(&db, &snap);
    let result = db.cancel_task_ui(task_id(&a), Some(1), None).unwrap();
    assert_eq!(result["task"]["revision"], 2);
    assert_eq!(result["cancel_targets"][0]["binding_revision"], 1);
    rejected(report(&db, &snap, "failed", "late", &[]), STOP_REPORT);
    let replay = ready(&db, &snap);
    assert_eq!(id(&replay), id(&saved));
    assert_eq!(replay["duplicate"], true);
    snap["execution"]["turn_id"] = json!("wrong");
    assert_eq!(
        report(&db, &snap, "ready", "deliver", &[]).unwrap_err(),
        "stale or mismatched Worker run, assignment or task revision"
    );
}

#[test]
fn checked_worker_rotation_rechecks_binding_intents_and_delivery() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let worker = field(&a, "worker_session_id");
    let retire = |watermark| db.retire_worker_session_checked(worker, "builder", 1, watermark);
    let before = db.direct_watermark_for_session("builder").unwrap();
    assert_eq!(before, 0);
    rejected(
        db.retire_worker_session_checked(worker, "other", 1, before),
        "changed",
    );
    rejected(
        db.retire_worker_session_checked(worker, "builder", 0, before),
        "changed",
    );
    let intent = prepare(&db, &a, "build");
    rejected(retire(before), "unresolved intent");
    let snap = gate(&db, &intent, "build");
    rejected(retire(before), "unresolved intent");
    recover(&db, &snap);
    rejected(retire(before), "live run");
    assert_eq!(db.get_assignment(id(&a)).unwrap()["status"], "active");
    settle(&db, &snap, "completed");

    let sender = Store::open(db.path()).unwrap();
    sender
        .reserve_direct_message(
            OTHER,
            "worker",
            worker,
            "builder",
            Some(THREAD),
            Some(USER),
            Some(id(&a)),
            "follow_up",
            "status?",
            "direct-host-id",
        )
        .unwrap();
    assert_eq!(db.direct_watermark_for_session("other").unwrap(), 0);
    // A pre-reserved unknown Direct blocks rotation immediately at watermark read.
    rejected(
        db.direct_watermark_for_session("builder"),
        "active or concurrent Direct",
    );
    rejected(retire(before), "active or concurrent Direct");
    sender
        .finalize_direct_message(OTHER, "accepted", None)
        .unwrap();
    let after = db.direct_watermark_for_session("builder").unwrap();
    assert!(after > before);
    assert!(
        sender
            .mark_direct_bound("builder", "direct-host-id", "direct-turn")
            .unwrap()
    );
    assert!(
        sender
            .record_direct_reply("builder", "direct-turn", "done")
            .unwrap()
    );
    rejected(retire(before), "active or concurrent Direct");
    assert_eq!(db.get_assignment(id(&a)).unwrap()["status"], "active");
    assert_eq!(retire(after).unwrap()["lifecycle"], "retired");
    assert_eq!(db.get_assignment(id(&a)).unwrap()["status"], "ended");
}

#[test]
fn only_prepared_intents_expire_and_all_unresolved_states_hold_the_worker() {
    for (state, outcome) in [
        ("prepared", "expired"),
        ("gate_bound", "rejected"),
        ("unknown", "accepted"),
    ] {
        let (_dir, db) = fixture();
        let a = assign(&db, "builder", "dev");
        let next = task(&db, "next");
        let intent = prepare(&db, &a, "job");
        let snap = (state != "prepared").then(|| gate(&db, &intent, "job"));
        let resolve = |outcome| {
            db.resolve_intent_outcome(
                "host",
                "inc",
                "router",
                "turn",
                "delegate-job",
                outcome,
                Some("transport"),
            )
            .unwrap()
        };
        if state == "unknown" {
            assert!(resolve("unknown"));
        }
        let open = db.list_unresolved_intents("host", Some("inc")).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0]["state"], state);
        close(&db, &a);
        assert_retiring(&db, &a, &next);
        assert_eq!(
            db.expire_prepared_intents_for_turn("router", "turn")
                .unwrap(),
            usize::from(state == "prepared")
        );
        if let Some(snap) = snap {
            assert_retiring(&db, &a, &next);
            if outcome == "rejected" {
                assert!(resolve("rejected"));
                assert!(db.upsert_delegation_snapshot(&snap).unwrap().is_none());
            } else {
                observe(&db, &snap);
                assert_retiring(&db, &a, &next);
                settle(&db, &snap, "completed");
            }
        }
        assert!(!resolve("unknown"));
        assert_eq!(
            sql_text(
                &db,
                "SELECT state FROM pending_agent_intents WHERE id=?",
                id(&intent)
            ),
            outcome
        );
        assert!(db.list_unresolved_intents("host", None).unwrap().is_empty());
        assert_released(&db, &a, &next);
    }
}

#[test]
fn g13_only_the_matching_worker_delegation_turn_can_report() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let snap = start(&db, &a, "job");
    let submit = |s: &Value| report(&db, s, "ready", "attempt", &[]);
    for mid in ["", "missing"] {
        let mut invalid = snap.clone();
        invalid["task_message_id"] = json!(mid);
        rejected(
            submit(&invalid),
            if mid.is_empty() {
                "invalid task_message_id"
            } else {
                "DELEGATION_RUN_NOT_FOUND:"
            },
        );
    }
    for key in ["session_id", "agent_id"] {
        let mut invalid = snap.clone();
        invalid["target"][key] = json!("wrong");
        rejected(submit(&invalid), "DELEGATION_RUN_NOT_FOUND:");
    }
    let mut wrong_turn = snap.clone();
    wrong_turn["execution"]["turn_id"] = json!("direct-turn");
    rejected(submit(&wrong_turn), "stale or mismatched");
    rejected(submit(&helper(&db)), "DELEGATION_RUN_NOT_FOUND:");
    assert!(db.list_reports(task_id(&a), 10).unwrap().is_empty());
    let original = submit(&snap).unwrap();
    let replay = submit(&snap).unwrap();
    assert_eq!(id(&original), id(&replay));
    assert_eq!(replay["duplicate"], true);
    rejected(
        report(&db, &snap, "failed", "attempt", &[]),
        "different arguments",
    );
}

fn authorize(db: &Store, target: &Value, reviewer: &Value) -> Value {
    let grant = db
        .authorize_review(
            task_id(target),
            id(reviewer),
            &source(&format!("grant-{}-{}", id(reviewer), task_id(target))),
        )
        .unwrap();
    assert_eq!(grant["status"], "active");
    assert_eq!(
        grant["reviewer_worker_session_id"],
        reviewer["worker_session_id"]
    );
    grant
}

fn grant_state(db: &Store, target: &Value) -> String {
    sql_text(
        db,
        "SELECT status FROM task_review_grants WHERE task_id=?",
        task_id(target),
    )
}

fn consume(db: &Store, target: &Value, review: &Value, call: &str) -> Receipt {
    db.update_task(
        task_id(target),
        &json!({"status":"done"}),
        Some(id(target)),
        Some(id(review)),
        &router(call),
    )
}

fn review_snapshot(db: &Store, reviewer: &Value, grant: &Value, mid: &str) -> Value {
    let mut snap = gate(db, &prepare(db, reviewer, mid), mid);
    snap["accepted_at"] = json!(grant["authorized_at"].as_i64().unwrap() + 1);
    observe(db, &snap);
    snap
}

fn review_report(db: &Store, snap: &Value, target: &Value) -> Value {
    let r = report(db, snap, "ready", "verified", &[id(target).into()]).unwrap();
    assert_eq!(r["reviewed_report_ids"], json!([id(target)]));
    r
}

#[test]
fn g15_self_review_is_rejected_at_authorization_coverage_and_consumption() {
    let (_dir, db) = fixture();
    let a = assign(&db, "auditor", "reviewer");
    rejected(
        db.authorize_review(task_id(&a), id(&a), &source("self")),
        "distinct active Workers",
    );
    let snap = start(&db, &a, "self");
    let target = ready(&db, &snap);
    rejected(
        report(&db, &snap, "ready", "self-review", &[id(&target).into()]),
        "different Worker",
    );
    assert_eq!(db.list_reports(task_id(&a), 10).unwrap().len(), 1);
    event(&db, &settle(&db, &snap, "completed"));
    claim(&db);
    // The ordinary writers prevent these rows. Seed an inconsistent ledger to
    // exercise the independent consumption check after all SQL predicates pass.
    Connection::open(db.path()).unwrap().execute_batch(
        "INSERT INTO review_coverage SELECT id,id FROM reports;
         INSERT INTO task_review_grants(task_id,scope,authorized_revision,reviewer_assignment_id,
           reviewer_worker_session_id,reviewer_task_id,reviewer_revision,source_message_id,status,
           authorized_after_report_seq,authorized_at,created_at,updated_at)
         SELECT t.id,t.scope,t.revision,a.id,a.worker_session_id,t.id,t.revision,a.source_user_message_id,
           'active',0,1,1,1 FROM tasks t JOIN assignments a ON a.task_id=t.id;"
    ).unwrap();
    rejected(
        consume(&db, &target, &target, "self-approve"),
        "different authorized Worker",
    );
    assert_eq!(grant_state(&db, &target), "active");
    assert_eq!(db.get_task(task_id(&a)).unwrap()["status"], "review");
}

#[test]
fn g15_reusing_reviewer_session_neither_transfers_grant_nor_revalidates_old_report() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let target = ready(&db, &start(&db, &a, "build"));
    let old = assign(&db, "audit", "reviewer");
    let grant = authorize(&db, &target, &old);
    let snap = review_snapshot(&db, &old, &grant, "review-a");
    let review = review_report(&db, &snap, &target);
    event(&db, &settle(&db, &snap, "completed"));
    claim(&db);
    db.approve_task_with_report(task_id(&old), 1, Some(id(&review)))
        .unwrap();
    assert_eq!(grant_state(&db, &target), "revoked");
    let new = bind(
        &db,
        id(&task(&db, "next")),
        field(&old, "worker_session_id"),
        "reviewer",
    )
    .unwrap();
    assert_eq!(new["host_session_id"], old["host_session_id"]);
    rejected(
        consume(&db, &target, &review, "old-grant"),
        "active review grant",
    );
    let fresh = authorize(&db, &target, &new);
    rejected(
        consume(&db, &target, &review, "old-report"),
        "active review grant",
    );
    let snap = review_snapshot(&db, &new, &fresh, "review-b");
    let next = review_report(&db, &snap, &target);
    event(&db, &settle(&db, &snap, "completed"));
    claim(&db);
    assert_eq!(
        consume(&db, &target, &next, "approve").unwrap()["status"],
        "done"
    );
}

#[test]
fn g15_either_task_revision_or_project_change_revokes_grant_immediately() {
    for reviewer_side in [false, true] {
        for change in [json!({"goal":"changed"}), json!({"scope":"beta"})] {
            let (_dir, db) = fixture();
            let a = assign(&db, "builder", "dev");
            let b = assign(&db, "audit", "reviewer");
            authorize(&db, &a, &b);
            let subject = if reviewer_side { &b } else { &a };
            let updated = db
                .update_task(task_id(subject), &change, None, None, &source("edit"))
                .unwrap();
            assert_eq!(updated["revision"], 2);
            assert_eq!(grant_state(&db, &a), "revoked");
        }
    }
}

#[test]
fn g16_late_ready_cannot_rescue_pre_authorization_or_undated_reviewer_run() {
    for history in [false, true] {
        let (_dir, db) = fixture();
        let a = assign(&db, "builder", "dev");
        let target = ready(&db, &start(&db, &a, "build"));
        let b = assign(&db, "audit", "reviewer");
        let snap = gate(&db, &prepare(&db, &b, "review"), "review");
        let run = if history {
            recover(&db, &snap)
        } else {
            observe(&db, &snap)
        };
        let grant = authorize(&db, &target, &b);
        if history {
            assert!(run["accepted_at"].is_null());
        } else {
            assert!(
                run["accepted_at"].as_i64().unwrap() < grant["authorized_at"].as_i64().unwrap()
            );
        }
        let r = review_report(&db, &snap, &target);
        assert!(
            r["seq"].as_i64().unwrap() > grant["authorized_after_report_seq"].as_i64().unwrap()
        );
        let terminal = if history {
            run
        } else {
            settle(&db, &snap, "completed")
        };
        assert_eq!(event(&db, &terminal)["report_id"], id(&r));
        claim(&db);
        assert!(projected(&db, &r).approvable);
        rejected(consume(&db, &target, &r, "late"), "active review grant");
        assert_eq!(grant_state(&db, &target), "active");
        assert_eq!(db.get_task(task_id(&a)).unwrap()["status"], "review");
    }
}

#[test]
fn g16_explicit_coverage_and_fresh_claim_are_required_for_atomic_grant_consumption() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let build = start(&db, &a, "build");
    let target = ready(&db, &build);
    settle(&db, &build, "completed");
    let b = assign(&db, "audit", "reviewer");
    let grant = authorize(&db, &target, &b);
    let first = review_snapshot(&db, &b, &grant, "without-coverage");
    let missing = ready(&db, &first);
    assert_eq!(missing["reviewed_report_ids"], json!([]));
    let trigger = event(&db, &settle(&db, &first, "completed"));
    claim(&db);
    rejected(
        consume(&db, &target, &missing, "uncovered"),
        "explicit coverage",
    );
    db.finish_inbox(&router("finish"), id(&trigger)).unwrap();
    let second = review_snapshot(&db, &b, &grant, "covered");
    let r = review_report(&db, &second, &target);
    assert_eq!(
        event(&db, &settle(&db, &second, "completed"))["report_id"],
        id(&r)
    );
    rejected(consume(&db, &target, &r, "approve"), "claimed trigger");
    assert_eq!(grant_state(&db, &target), "active");
    assert_eq!(db.get_task(task_id(&a)).unwrap()["status"], "review");
    claim(&db);
    let done = consume(&db, &target, &r, "approve").unwrap();
    assert_eq!(done["status"], "done");
    assert_eq!(done["accepted_report_id"], id(&target));
    assert_eq!(done["accepted_assignment_id"], id(&a));
    assert_eq!(grant_state(&db, &target), "consumed");
    assert_eq!(
        sql_text(
            &db,
            "SELECT consumed_reviewer_report_id FROM task_review_grants WHERE task_id=?",
            task_id(&a)
        ),
        id(&r)
    );
    assert!(projected(&db, &target).accepted);
    rejected(
        consume(&db, &target, &r, "consume-again"),
        "active review grant",
    );
}

#[test]
fn claimed_result_can_dispatch_only_its_preauthorized_reviewer_after_user_ack() {
    let (_dir, db) = fixture();
    let dev = assign(&db, "builder", "dev");
    let reviewer = assign(&db, "auditor", "reviewer");
    let other = assign(&db, "other", "reviewer");
    authorize(&db, &dev, &reviewer);
    let snap = start(&db, &dev, "build");
    db.reply_chat(
        &router("ack"),
        USER,
        "started",
        "ack",
        None,
        None,
        None,
        true,
    )
    .unwrap();
    let target = ready(&db, &snap);
    event(&db, &settle(&db, &snap, "completed"));
    let mut ctx = router("prepare-review");
    ctx["turn_id"] = json!("result-turn");
    let dispatch = |a: &Value| {
        db.prepare_worker_intent(
            "host",
            "inc",
            &ctx,
            "worker_delegate",
            id(a),
            None,
            Some(id(&target)),
        )
    };
    let denied = "active review grant with claimed approvable ready report";
    rejected(dispatch(&reviewer), denied);
    let inbox = db.claim_inbox(&ctx, "host", "inc", None, 16).unwrap();
    assert_eq!(inbox["items"].as_array().unwrap().len(), 1);
    assert_eq!(inbox["items"][0]["report_id"], id(&target));
    rejected(dispatch(&dev), denied);
    rejected(dispatch(&other), denied);
    let intent = dispatch(&reviewer).unwrap();
    assert_eq!(intent["source_user_message_id"], USER);
    assert_eq!(intent["clarified_report_id"], id(&target));
    let bound = db
        .bind_intent_in_gate(
            "host",
            "inc",
            "router",
            "result-turn",
            "audit",
            "delegate",
            Some("auditor"),
            None,
            Some(field(&intent, "expected_agent_id")),
        )
        .unwrap();
    assert_eq!(id(&bound), id(&intent));
    assert_eq!(bound["state"], "gate_bound");
}

#[test]
fn review_retry_clears_only_its_own_failure_on_first_host_acceptance() {
    for expected in [Value::Null, json!("manual hold")] {
        let (_dir, db) = fixture();
        let dev = assign(&db, "builder", "dev");
        let reviewer = assign(&db, "auditor", "reviewer");
        authorize(&db, &dev, &reviewer);
        let build = start(&db, &dev, "build");
        let target = ready(&db, &build);
        event(&db, &settle(&db, &build, "completed"));
        claim(&db);
        let dispatch = |call| {
            db.prepare_worker_intent(
                "host",
                "inc",
                &router(call),
                "worker_delegate",
                id(&reviewer),
                None,
                Some(id(&target)),
            )
            .unwrap()
        };
        let task = task_id(&reviewer);
        let blocked = || db.get_task(task).unwrap()["blocked_reason"].clone();
        let set_reason = |reason: &str| {
            let changes = json!({"blocked_reason":reason});
            db.update_task(task, &changes, None, None, &source(reason))
                .unwrap();
        };
        let first = gate(&db, &dispatch("first"), "audit");
        observe(&db, &first);
        report(&db, &first, "failed", "audit failed", &[]).unwrap();
        report(&db, &first, "progress", "details", &[]).unwrap();
        settle(&db, &first, "completed");
        assert_eq!(blocked(), "audit failed");
        let intent = dispatch("retry");
        assert_eq!(blocked(), "audit failed");
        let retry = gate(&db, &intent, "retry");
        assert_eq!(blocked(), "audit failed");
        if let Some(reason) = expected.as_str() {
            set_reason(reason);
        }
        observe(&db, &retry);
        assert_eq!(blocked(), expected);
        set_reason("audit failed");
        assert!(db.upsert_delegation_snapshot(&retry).unwrap().is_none());
        settle(&db, &retry, "completed");
        assert_eq!(blocked(), "audit failed");
    }
}

#[test]
fn ordinary_redispatch_preserves_coordinator_pause_and_failure() {
    for kind in ["paused", "failed"] {
        let (_dir, db) = fixture();
        let dev = assign(&db, "builder", "dev");
        let snap = start(&db, &dev, "build");
        report(&db, &snap, kind, "need input", &[]).unwrap();
        settle(&db, &snap, "completed");
        let intent = prepare(&db, &dev, "retry");
        assert!(intent["clarified_report_id"].is_null());
        observe(&db, &gate(&db, &intent, "retry"));
        let task = db.get_task(task_id(&dev)).unwrap();
        assert_eq!(task["blocked_reason"], "need input");
    }
}

#[test]
fn review_dispatch_rechecks_grant_and_latest_decision_at_gate() {
    for change in ["revoked", "failed", "paused"] {
        let (_dir, db) = fixture();
        let dev = assign(&db, "builder", "dev");
        let reviewer = assign(&db, "auditor", "reviewer");
        authorize(&db, &dev, &reviewer);
        let snap = start(&db, &dev, "build");
        let target = ready(&db, &snap);
        event(&db, &settle(&db, &snap, "completed"));
        claim(&db);
        let dispatch = |call| {
            db.prepare_worker_intent(
                "host",
                "inc",
                &router(call),
                "worker_delegate",
                id(&reviewer),
                None,
                Some(id(&target)),
            )
        };
        let intent = dispatch("prepare-review").unwrap();
        if change == "revoked" {
            db.revoke_review(task_id(&dev), &source("revoke")).unwrap();
        } else {
            report(&db, &snap, change, "replacement", &[]).unwrap();
        }
        let denied = "active review grant with claimed approvable ready report";
        rejected(dispatch("prepare-again"), denied);
        rejected(
            db.bind_intent_in_gate(
                "host",
                "inc",
                "router",
                "turn",
                "audit",
                "delegate",
                Some("auditor"),
                None,
                Some(field(&intent, "expected_agent_id")),
            ),
            denied,
        );
    }
}

#[test]
fn review_authorization_rejects_direct_and_transitive_cycles() {
    let (_dir, db) = fixture();
    let a = assign(&db, "a", "reviewer");
    let b = assign(&db, "b", "reviewer");
    let c = assign(&db, "c", "reviewer");
    let circular = "circular review authorization is forbidden";
    authorize(&db, &a, &b);
    rejected(
        db.authorize_review(task_id(&b), id(&a), &source("reverse")),
        circular,
    );
    authorize(&db, &b, &c);
    rejected(
        db.authorize_review(task_id(&c), id(&a), &source("cycle")),
        circular,
    );
    // Revoking the middle edge breaks the chain and permits the same request.
    db.revoke_review(task_id(&b), &source("break-chain"))
        .unwrap();
    db.authorize_review(task_id(&c), id(&a), &source("cycle"))
        .unwrap();
    assert_eq!(grant_state(&db, &c), "active");
}

#[test]
fn legacy_mutual_review_cannot_auto_approve_both_tasks() {
    let (_dir, db) = fixture();
    let a = assign(&db, "a", "reviewer");
    let b = assign(&db, "b", "reviewer");
    let grant = authorize(&db, &a, &b);
    // Seed the reverse edge from an older ledger, bypassing the new cycle guard.
    Connection::open(db.path()).unwrap().execute(
        "INSERT INTO task_review_grants(task_id,scope,authorized_revision,reviewer_assignment_id,
          reviewer_worker_session_id,reviewer_task_id,reviewer_revision,source_message_id,status,
          authorized_after_report_seq,authorized_at,created_at,updated_at)
         SELECT reviewer_task_id,scope,reviewer_revision,?1,?2,task_id,authorized_revision,
          source_message_id,status,authorized_after_report_seq,authorized_at,created_at,updated_at
         FROM task_review_grants WHERE task_id=?3",
        [id(&a), field(&a, "worker_session_id"), task_id(&a)],
    ).unwrap();
    let build = start(&db, &a, "build");
    let target = ready(&db, &build);
    settle(&db, &build, "completed");
    let audit = review_snapshot(&db, &b, &grant, "audit");
    let review = review_report(&db, &audit, &target);
    event(&db, &settle(&db, &audit, "completed"));
    claim(&db);
    assert_eq!(
        consume(&db, &target, &review, "accept").unwrap()["status"],
        "done"
    );
    assert_eq!(grant_state(&db, &b), "revoked");
    assert_eq!(db.get_task(task_id(&b)).unwrap()["status"], "review");
    assert_eq!(db.get_assignment(id(&b)).unwrap()["status"], "active");
}

#[test]
fn accepting_nested_review_first_leaves_the_original_target_unapproved() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let b = assign(&db, "auditor", "reviewer");
    let c = assign(&db, "independent", "reviewer");
    let grant = authorize(&db, &a, &b);
    let nested = authorize(&db, &b, &c);
    let build = start(&db, &a, "build");
    let target = ready(&db, &build);
    settle(&db, &build, "completed");
    let audit = review_snapshot(&db, &b, &grant, "audit");
    let review = review_report(&db, &audit, &target);
    event(&db, &settle(&db, &audit, "completed"));
    let last = review_snapshot(&db, &c, &nested, "audit-2");
    let final_review = review_report(&db, &last, &review);
    event(&db, &settle(&db, &last, "completed"));
    claim(&db);
    consume(&db, &review, &final_review, "accept-review").unwrap();
    assert_eq!(grant_state(&db, &a), "revoked");
    rejected(
        consume(&db, &target, &review, "accept-target"),
        "active review grant",
    );
    let original = db.get_task(task_id(&a)).unwrap();
    assert_eq!(original["status"], "review");
    assert!(original["accepted_report_id"].is_null());
}

#[test]
fn reviewer_with_its_own_pending_review_requires_independent_approval() {
    let (_dir, db) = fixture();
    let dev = assign(&db, "builder", "dev");
    let reviewer = assign(&db, "auditor", "reviewer");
    let second = assign(&db, "independent", "reviewer");
    let grant = authorize(&db, &dev, &reviewer);
    let nested = authorize(&db, &reviewer, &second);
    let build = start(&db, &dev, "build");
    let target = ready(&db, &build);
    settle(&db, &build, "completed");
    let first = review_snapshot(&db, &reviewer, &grant, "first-review");
    let review = review_report(&db, &first, &target);
    event(&db, &settle(&db, &first, "completed"));
    claim(&db);
    consume(&db, &target, &review, "accept-build").unwrap();
    assert_eq!(grant_state(&db, &reviewer), "active");
    assert_eq!(db.get_task(task_id(&reviewer)).unwrap()["status"], "review");
    assert_eq!(
        db.get_assignment(id(&reviewer)).unwrap()["status"],
        "active"
    );
    let last = review_snapshot(&db, &second, &nested, "second-review");
    let final_review = review_report(&db, &last, &review);
    event(&db, &settle(&db, &last, "completed"));
    claim(&db);
    consume(&db, &review, &final_review, "accept-review").unwrap();
    assert_eq!(grant_state(&db, &reviewer), "consumed");
    for report in [&review, &final_review] {
        let done = db.get_task(task_id(report)).unwrap();
        assert_eq!(done["status"], "done");
        assert_eq!(done["accepted_report_id"], id(report));
    }
}

#[test]
fn reviewer_closes_only_after_the_last_active_grant_is_consumed() {
    let (_dir, db) = fixture();
    let deliver = |name| {
        let worker = assign(&db, name, "dev");
        let snap = start(&db, &worker, name);
        let target = ready(&db, &snap);
        settle(&db, &snap, "completed");
        target
    };
    let a = deliver("first");
    let b = deliver("second");
    let reviewer = assign(&db, "auditor", "reviewer");
    authorize(&db, &a, &reviewer);
    let grant = authorize(&db, &b, &reviewer);
    let snap = review_snapshot(&db, &reviewer, &grant, "audit");
    let review = report(
        &db,
        &snap,
        "ready",
        "verified",
        &[id(&a).into(), id(&b).into()],
    )
    .unwrap();
    event(&db, &settle(&db, &snap, "completed"));
    claim(&db);

    let first = consume(&db, &a, &review, "accept-first").unwrap();
    assert_eq!(first["accepted_report_id"], id(&a));
    assert_eq!(grant_state(&db, &b), "active");
    assert_eq!(db.get_task(task_id(&reviewer)).unwrap()["status"], "review");
    assert_eq!(
        db.get_assignment(id(&reviewer)).unwrap()["status"],
        "active"
    );

    let second = consume(&db, &b, &review, "accept-second").unwrap();
    assert_eq!(second["accepted_report_id"], id(&b));
    assert_eq!(grant_state(&db, &b), "consumed");
    let done = db.get_task(task_id(&reviewer)).unwrap();
    assert_eq!(done["status"], "done");
    assert_eq!(done["accepted_report_id"], id(&review));
    assert_eq!(db.get_assignment(id(&reviewer)).unwrap()["status"], "ended");
}

#[test]
fn g17_ready_report_and_failed_execution_are_independent_facts() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let snap = start(&db, &a, "job");
    let r = ready(&db, &snap);
    let failed = settle(&db, &snap, "failed");
    assert_eq!(event(&db, &failed)["report_id"], id(&r));
    let task = db.get_task(task_id(&a)).unwrap();
    assert_eq!(task["status"], "review");
    assert!(task["accepted_report_id"].is_null());
    let detail = flow(&db);
    let steps = &detail.runs[0].steps;
    for (stage, status) in [(StepStage::Execute, "failed"), (StepStage::Report, "ready")] {
        let step = steps.iter().find(|s| s.stage == stage).unwrap();
        assert_eq!(step.status, status);
        assert_eq!(step.run_id.as_deref(), Some(id(&failed)));
    }
    assert!(projected(&db, &r).approvable);
}

#[test]
fn g17_new_dispatch_invalidates_ready_even_before_the_new_run_reports() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let first = start(&db, &a, "first");
    let old = ready(&db, &first);
    settle(&db, &first, "completed");
    assert!(projected(&db, &old).approvable);
    let second = start(&db, &a, "second");
    let runs = db.list_runs_for_assignment(id(&a)).unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["dispatch_seq"], 2);
    assert_eq!(runs[1]["dispatch_seq"], 1);
    let stale = projected(&db, &old);
    assert!(!stale.current && !stale.approvable);
    rejected(
        db.approve_task_with_report(task_id(&a), 1, Some(id(&old))),
        "no matching current",
    );
    rejected(
        report(&db, &first, "ready", "late", &[]),
        "stale or mismatched",
    );
    let new = ready(&db, &second);
    assert!(projected(&db, &new).approvable);
    assert_eq!(
        db.approve_task_with_report(task_id(&a), 1, Some(id(&new)))
            .unwrap()["status"],
        "done"
    );
}

#[test]
fn reports_page_filters_current_deliveries_by_project_and_binds_the_cursor() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let old = start(&db, &a, "old");
    ready(&db, &old);
    settle(&db, &old, "completed");
    let first = ready(&db, &start(&db, &a, "new"));
    let b = assign(&db, "designer", "dev");
    let second = ready(&db, &start(&db, &b, "design"));
    let page = |task, scope, cursor, limit| {
        db.reports_page(
            task,
            scope,
            Some("ready"),
            true,
            false,
            None,
            None,
            "asc",
            cursor,
            limit,
        )
    };
    rejected(page(None, None, None, 10), "task_id or scope required");
    let all = page(None, Some("alpha"), None, 10).unwrap();
    let items = all["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    for (item, report, title) in [
        (&items[0], &first, "builder"),
        (&items[1], &second, "designer"),
    ] {
        assert_eq!(id(item), id(report));
        assert_eq!(task_id(item), task_id(report));
        assert_eq!(item["task_title"], title);
    }
    assert_eq!(
        page(None, Some("beta"), None, 10).unwrap()["items"],
        json!([])
    );
    assert_eq!(
        page(Some(task_id(&a)), Some("beta"), None, 10).unwrap()["items"],
        json!([])
    );
    let head = page(None, Some("alpha"), None, 1).unwrap();
    let cursor = Some(field(&head, "next_cursor"));
    assert_eq!(
        page(None, Some("alpha"), cursor, 1).unwrap()["items"][0]["id"],
        id(&second)
    );
    rejected(
        page(None, Some("beta"), cursor, 1),
        "mismatched ledger cursor",
    );
    rejected(
        page(Some(task_id(&a)), Some("alpha"), cursor, 1),
        "mismatched ledger cursor",
    );
}

#[test]
fn reports_page_distinguishes_current_from_approvable_within_a_dispatch() {
    let (_dir, db) = fixture();
    for change in ["failed", "paused", "progress"] {
        let dev = assign(&db, change, "dev");
        let snap = start(&db, &dev, change);
        ready(&db, &snap);
        report(&db, &snap, change, "later", &[]).unwrap();
    }
    let page = |only, cursor, limit| {
        db.reports_page(
            None,
            Some("alpha"),
            Some("ready"),
            true,
            only,
            None,
            None,
            "asc",
            cursor,
            limit,
        )
    };
    let all = page(false, None, 10).unwrap();
    let items = all["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    for item in items {
        assert_eq!(item["current"], true);
        assert_eq!(item["approvable"], item["task_title"] == "progress");
    }
    let filtered = page(true, None, 10).unwrap();
    assert_eq!(filtered["items"].as_array().unwrap().len(), 1);
    assert_eq!(filtered["items"][0]["task_title"], "progress");
    let first = page(false, None, 1).unwrap();
    rejected(
        page(true, Some(field(&first, "next_cursor")), 1),
        "mismatched ledger cursor",
    );
}

#[test]
fn g17_only_latest_decisive_ready_on_the_same_dispatch_is_approvable() {
    for kind in ["ready", "paused", "failed", "progress"] {
        let (_dir, db) = fixture();
        let a = assign(&db, "builder", "dev");
        let snap = start(&db, &a, "job");
        let first = ready(&db, &snap);
        let later = report(&db, &snap, kind, "later", &[]).unwrap();
        let row = projected(&db, &first);
        assert!(row.current);
        assert_eq!(row.approvable, kind == "progress");
        assert_eq!(projected(&db, &later).approvable, kind == "ready");
        let approve = |r: &Value| db.approve_task_with_report(task_id(&a), 1, Some(id(r)));
        if kind == "progress" {
            assert_eq!(approve(&first).unwrap()["accepted_report_id"], id(&first));
        } else {
            rejected(approve(&first), "no matching current");
            if kind == "ready" {
                assert_eq!(approve(&later).unwrap()["accepted_report_id"], id(&later));
            }
        }
    }
}

#[test]
fn g18_reclaimed_helper_result_survives_reopen_and_dismissal_only_hides_it() {
    let (dir, db) = fixture();
    let mut snap = helper(&db);
    let body = "Historical helper evidence. ".repeat(10) + "end";
    snap["result_preview"] = json!(body);
    let run = settle(&db, &snap, "completed");
    let result = event(&db, &run);
    assert_eq!(result["event_kind"], "helper_result");
    assert_eq!(result["text"], body);
    assert_eq!(event(&db, &run), result);
    drop(db);
    let db = Store::open(dir.path().join("ledger")).unwrap();
    let detail = flow(&db);
    assert_eq!(detail.helpers.len(), 1);
    let h = &detail.helpers[0];
    assert_eq!(h.session_id, "helper-session");
    assert_eq!(h.run_id.as_deref(), Some(id(&run)));
    assert_eq!(h.result_preview.as_deref(), Some(body.as_str()));
    let step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.semantic_kind.as_deref() == Some("helper_result"))
        .unwrap();
    assert_eq!(step.stage, StepStage::Report);
    assert_eq!(step.status, "done");
    assert_eq!(step.detail_text.as_deref(), Some(body.as_str()));
    assert_eq!(step.target_ref.as_deref(), Some(id(&result)));
    assert!(db.dismiss_helper(&h.session_id).unwrap());
    assert!(flow(&db).helpers.is_empty());
    assert!(
        db.find_helper_run_by_session(&h.session_id)
            .unwrap()
            .is_null()
    );
    assert_eq!(db.get_run(id(&run)).unwrap()["result_preview"], body);
    assert_eq!(
        sql_text(
            &db,
            "SELECT text FROM chat_messages WHERE id=? AND event_kind='helper_result'",
            id(&result)
        ),
        body
    );
}

#[test]
fn direct_reservation_survives_reopen_and_preserves_early_host_events() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let reserve = |store: &Store, mid, aid, body, host| {
        store.reserve_direct_message(
            mid,
            "worker",
            "builder",
            "builder",
            Some(THREAD),
            Some(USER),
            Some(aid),
            "follow_up",
            body,
            host,
        )
    };
    rejected(
        reserve(&db, OTHER, "stale", "hi", "h1"),
        "assignment changed",
    );
    let first = reserve(&db, OTHER, id(&a), "hi", "h1").unwrap();
    assert_eq!(first["existing"], false);
    assert_eq!(first["row"]["state"], "unknown");
    let other = Store::open(db.path()).unwrap();
    let retry = reserve(&other, OTHER, id(&a), "hi", "h2").unwrap();
    assert_eq!(retry["existing"], true);
    assert_eq!(retry["row"], first["row"]);
    rejected(
        reserve(&other, OTHER, id(&a), "changed", "h2"),
        "conflicting",
    );
    assert!(other.mark_direct_bound("builder", "h1", "early").unwrap());
    let bound = db
        .finalize_direct_message(OTHER, "failed", Some("late"))
        .unwrap();
    assert_eq!(bound["state"], "bound");
    assert!(bound["error"].is_null());
    assert!(other.record_direct_reply("builder", "early", "ok").unwrap());
    let answered = db.finalize_direct_message(OTHER, "accepted", None).unwrap();
    assert_eq!(answered["state"], "answered");
    assert_eq!(answered["reply_text"], "ok");
    let reserve_helper = || {
        db.reserve_direct_message(
            USER,
            "helper",
            "helper-session",
            "helper-session",
            Some(THREAD),
            Some(USER),
            None,
            "follow_up",
            "hello",
            "hh",
        )
    };
    rejected(reserve_helper(), "unavailable");
    helper(&db);
    assert_eq!(reserve_helper().unwrap()["existing"], false);
    assert_eq!(
        db.finalize_direct_message(USER, "accepted", None).unwrap()["state"],
        "accepted"
    );
}

#[test]
fn g19_direct_receipts_reconcile_unknown_and_bind_answers_to_exact_turn() {
    let (_dir, db) = fixture();
    let record = |mid, body, state, host, error| {
        db.record_direct_message(
            mid,
            "worker",
            "target",
            "session",
            Some(THREAD),
            Some(USER),
            Some("assignment"),
            "follow_up",
            body,
            state,
            host,
            error,
        )
    };
    assert_eq!(db.find_direct_message("absent").unwrap(), Value::Null);
    let unknown = || record("m", "hello", "unknown", None, Some("timeout"));
    assert_eq!(unknown().unwrap()["state"], "unknown");
    assert_eq!(unknown().unwrap()["duplicate"], true);
    rejected(
        record("m", "changed", "accepted", Some("h"), None),
        "conflicting direct",
    );
    assert_eq!(db.get_direct_message("m").unwrap()["state"], "unknown");
    let accepted = record("m", "hello", "accepted", Some("h"), None).unwrap();
    assert_eq!(accepted["state"], "accepted");
    assert_eq!(accepted["host_request_id"], "h");
    assert!(accepted["error"].is_null());
    assert!(!db.mark_direct_bound("other", "h", "t").unwrap());
    assert!(db.mark_direct_bound("session", "h", "t").unwrap());
    assert_eq!(db.get_direct_message("m").unwrap()["state"], "bound");
    assert!(
        !db.record_direct_reply("session", "wrong", "ignore")
            .unwrap()
    );
    assert!(db.record_direct_reply("session", "t", "answer").unwrap());
    assert_eq!(unknown().unwrap()["state"], "answered");
    record("n", "second", "unknown", None, Some("timeout")).unwrap();
    let failed = record("n", "second", "failed", None, Some("rejected")).unwrap();
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["error"], "rejected");
    let rows = view(&db)
        .direct_messages_by_ids(&["n".into(), "absent".into(), "m".into()])
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].state, "failed");
    assert_eq!(rows[1].state, "answered");
    assert_eq!(rows[1].reply_text.as_deref(), Some("answer"));
    assert_eq!(rows[1].reply_turn_id.as_deref(), Some("t"));
    assert_eq!(rows[1].assignment_id_at_send.as_deref(), Some("assignment"));
}

#[test]
fn g14_peer_five_states_count_only_receipts_and_project_inbound_by_exact_turn() {
    let (_dir, db) = fixture();
    let a = assign(&db, "sender", "dev");
    let b = assign(&db, "receiver", "dev");
    start(&db, &a, "send");
    let receive = start(&db, &b, "receive");
    let run = |mid| db.get_run_by_task_message("host", "inc", mid).unwrap();
    let from = run("send");
    let to = run("receive");
    let states = [
        "gated",
        "accepted",
        "bound",
        "rejected",
        "unknown",
        "unmatched",
    ];
    for call in states {
        let peer = db
            .record_peer_gated(
                "alpha",
                Some(USER),
                Some(id(&from)),
                id(&a),
                task_id(&a),
                "sender",
                id(&b),
                task_id(&b),
                "receiver",
                "sender",
                "exec-send",
                call,
                if call == "bound" {
                    "steer"
                } else {
                    "follow_up"
                },
                None,
                call,
            )
            .unwrap();
        assert_eq!(peer["state"], "gated");
        match call {
            "gated" => continue,
            "unknown" => assert!(
                db.mark_peer_state("sender", "exec-send", call, "unknown")
                    .unwrap()
            ),
            _ => assert!(
                db.confirm_peer_tool_result(
                    "sender",
                    "exec-send",
                    call,
                    Some(call),
                    call != "rejected"
                )
                .unwrap()
            ),
        }
    }
    assert_eq!(db.get_assignment(id(&a)).unwrap()["peer_msg_count"], 3);
    for mid in ["accepted", "bound", "unmatched"] {
        assert!(
            db.confirm_peer_message_accepted("receiver", "sender", mid, 20)
                .unwrap()
        );
    }
    assert!(
        !db.confirm_peer_message_accepted("receiver", "sender", "rejected", 20)
            .unwrap()
    );
    for (mid, turn) in [("bound", "exec-receive"), ("unmatched", "peer-turn-b1")] {
        assert!(
            db.confirm_peer_message_bound("receiver", mid, turn, Some(7), 30)
                .unwrap()
        );
    }
    assert!(
        !db.confirm_peer_message_bound("receiver", "bound", "other-turn", None, 31)
            .unwrap()
    );
    // Same assignment, same request: a later wave must not adopt the earlier Peer turn.
    settle(&db, &receive, "completed");
    let mut later = gate(&db, &prepare(&db, &b, "later"), "later");
    later["accepted_at"] = json!(40);
    observe(&db, &later);
    let detail = flow(&db);
    let peers: Vec<_> = detail.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Peer)
        .collect();
    assert_eq!(peers.len(), states.len() + 2);
    for call in states {
        let out = peers
            .iter()
            .find(|s| s.direction.as_deref() == Some("out") && s.summary == call)
            .unwrap();
        assert_eq!(out.status, if call == "unmatched" { "bound" } else { call });
        assert_eq!(out.run_id.as_deref(), Some(id(&from)));
    }
    let incoming = peers
        .iter()
        .find(|s| s.direction.as_deref() == Some("in") && s.summary == "bound")
        .unwrap();
    assert_eq!(incoming.summary, "bound");
    assert_eq!(incoming.status, "bound");
    assert_eq!(incoming.run_id.as_deref(), Some(id(&to)));
    assert_eq!(incoming.parent_executor_id.as_deref(), Some(id(&to)));
    assert_eq!(incoming.semantic_kind.as_deref(), Some("steer"));
    assert_eq!(incoming.run_turn_id.as_deref(), Some("exec-receive"));
    let independent = peers
        .iter()
        .find(|s| s.direction.as_deref() == Some("in") && s.summary == "unmatched")
        .unwrap();
    assert_eq!(independent.status, "bound");
    assert_eq!(independent.session_id.as_deref(), Some("receiver"));
    assert_eq!(independent.run_turn_id.as_deref(), Some("peer-turn-b1"));
    assert_eq!(independent.run_id, None);
    assert_eq!(independent.parent_executor_id.as_deref(), Some(id(&to)));
    assert_eq!(independent.task_message_id, None);
    for a in [&a, &b] {
        assert_eq!(db.get_assignment(id(a)).unwrap()["peer_msg_count"], 3);
        assert_eq!(db.get_task(task_id(a)).unwrap()["peer_msg_count"], 3);
    }
}

#[test]
fn peer_to_an_undispatched_assignment_has_no_execute_parent() {
    let (_dir, db) = fixture();
    let a = assign(&db, "sender", "dev");
    let b = assign(&db, "idle", "dev");
    start(&db, &a, "send");
    let from = db.get_run_by_task_message("host", "inc", "send").unwrap();
    let send = |mode, call| {
        db.record_peer_gated(
            "alpha",
            Some(USER),
            Some(id(&from)),
            id(&a),
            task_id(&a),
            "sender",
            id(&b),
            task_id(&b),
            "idle",
            "sender",
            "exec-send",
            call,
            mode,
            None,
            call,
        )
    };
    rejected(send("invalid", "call"), "invalid peer mode");
    send("follow_up", "call").unwrap();
    assert!(
        db.confirm_peer_tool_result("sender", "exec-send", "call", Some("ping"), true)
            .unwrap()
    );
    assert!(
        db.confirm_peer_message_bound("idle", "ping", "peer-turn", None, 30)
            .unwrap()
    );
    let detail = flow(&db);
    let incoming = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.direction.as_deref() == Some("in"))
        .unwrap();
    assert_eq!(incoming.run_id, None);
    assert_eq!(incoming.parent_executor_id, None);
    assert_eq!(incoming.session_id.as_deref(), Some("idle"));
    assert_eq!(incoming.run_turn_id.as_deref(), Some("peer-turn"));

    let mut snap = gate(&db, &prepare(&db, &b, "future"), "future");
    snap["accepted_at"] = json!(40);
    let future = observe(&db, &snap);
    send("follow_up", "later").unwrap();
    assert!(
        db.confirm_peer_tool_result("sender", "exec-send", "later", Some("later"), true)
            .unwrap()
    );
    assert!(
        db.confirm_peer_message_bound("idle", "later", "peer-later", None, 40)
            .unwrap()
    );
    let detail = flow(&db);
    for (turn, parent) in [("peer-turn", None), ("peer-later", Some(id(&future)))] {
        let step = detail.runs[0]
            .steps
            .iter()
            .find(|s| s.run_turn_id.as_deref() == Some(turn))
            .unwrap();
        assert_eq!(step.run_id, None);
        assert_eq!(step.parent_executor_id.as_deref(), parent);
    }
}

#[test]
fn peer_turn_and_its_reply_stay_with_the_request_before_redispatch() {
    let (_dir, db) = fixture();
    let a = assign(&db, "sender", "dev");
    let b = assign(&db, "receiver", "dev");
    start(&db, &a, "send");
    let from = db.get_run_by_task_message("host", "inc", "send").unwrap();
    let first = start(&db, &b, "first");
    for call in ["independent", "exact"] {
        let peer = db
            .record_peer_gated(
                "alpha",
                None,
                Some(id(&from)),
                id(&a),
                task_id(&a),
                "sender",
                id(&b),
                task_id(&b),
                "receiver",
                "sender",
                "exec-send",
                call,
                "follow_up",
                None,
                call,
            )
            .unwrap();
        assert_eq!(peer["run_request_id"], USER);
        assert_eq!(peer["to_request_id"], USER);
        assert!(
            db.confirm_peer_tool_result("sender", "exec-send", call, Some(call), true)
                .unwrap()
        );
    }
    assert!(
        db.confirm_peer_message_bound("receiver", "independent", "peer-turn-b1", Some(7), 30)
            .unwrap()
    );
    let first_run = settle(&db, &first, "completed");
    db.submit_in_thread_reply(OTHER, "Another pass", Some(THREAD), None)
        .unwrap();
    claim(&db);
    let next = db
        .prepare_worker_intent(
            "host",
            "inc",
            &router("prepare-next"),
            "worker_delegate",
            id(&b),
            Some(OTHER),
            None,
        )
        .unwrap();
    let second = observe(&db, &gate(&db, &next, "next"));
    assert_eq!(second["dispatch_seq"], 2);
    assert_eq!(second["source_user_message_id"], OTHER);

    // A delayed binding can override the Gate source only with an exact run turn.
    assert!(
        db.confirm_peer_message_bound("receiver", "exact", "exec-next", Some(8), 40)
            .unwrap()
    );
    let reply = |turn, call, in_reply_to| {
        db.record_peer_gated(
            "alpha",
            None,
            None,
            id(&b),
            task_id(&b),
            "receiver",
            id(&a),
            task_id(&a),
            "sender",
            "receiver",
            turn,
            call,
            "follow_up",
            in_reply_to,
            call,
        )
        .unwrap()
    };
    let back = reply("peer-turn-b1", "reply", None);
    assert_eq!(back["run_request_id"], USER);
    assert!(back["from_run_id"].is_null());
    assert_eq!(
        reply("exec-next", "exact reply", None)["run_request_id"],
        OTHER
    );
    assert!(reply("unrelated", "no source", None)["run_request_id"].is_null());

    // Two distinct requests (USER via "independent" + OTHER via "mid-b") batched into one
    // standalone Peer turn ("peer-turn-b1") require explicit in_reply_to to disambiguate.
    let gate_other = db
        .record_peer_gated(
            "alpha",
            Some(OTHER),
            None,
            id(&a),
            task_id(&a),
            "sender",
            id(&b),
            task_id(&b),
            "receiver",
            "sender",
            "ta-batch2",
            "call-batch-b",
            "follow_up",
            None,
            "batch-b",
        )
        .unwrap();
    assert_eq!(gate_other["to_request_id"], OTHER);
    assert!(
        db.confirm_peer_tool_result("sender", "ta-batch2", "call-batch-b", Some("mid-b"), true)
            .unwrap()
    );
    assert!(
        db.confirm_peer_message_bound("receiver", "mid-b", "peer-turn-b1", Some(12), 50)
            .unwrap()
    );
    assert_eq!(
        reply("peer-turn-b1", "reply-to-a", Some("independent"))["run_request_id"],
        USER
    );
    assert_eq!(
        reply("peer-turn-b1", "reply-to-b", Some("mid-b"))["run_request_id"],
        OTHER
    );
    assert!(reply("peer-turn-b1", "reply-ambiguous", None)["run_request_id"].is_null());
    assert!(
        reply("peer-turn-b1", "reply-unknown-mid", Some("no-such-mid"))["run_request_id"].is_null()
    );
    let detail = flow(&db);
    for (direction, body) in [("in", "independent"), ("out", "reply")] {
        let step = detail.runs[0]
            .steps
            .iter()
            .find(|s| s.direction.as_deref() == Some(direction) && s.summary == body)
            .unwrap();
        assert_eq!(step.parent_executor_id.as_deref(), Some(id(&first_run)));
        assert_eq!(step.run_id, None);
        assert_eq!(step.session_id.as_deref(), Some("receiver"));
        assert_eq!(step.run_turn_id.as_deref(), Some("peer-turn-b1"));
    }
    let owners = |direction: &str, body: &str| {
        detail
            .runs
            .iter()
            .filter(|r| {
                r.steps.iter().any(|s| {
                    s.stage == StepStage::Peer
                        && s.direction.as_deref() == Some(direction)
                        && s.summary == body
                })
            })
            .map(|r| r.request_id.as_str())
            .collect::<Vec<_>>()
    };
    assert_eq!(owners("in", "independent"), [USER]);
    assert_eq!(owners("out", "reply"), [USER]);
    assert_eq!(owners("in", "exact"), [OTHER]);
    assert_eq!(owners("out", "exact reply"), [OTHER]);
    assert!(owners("out", "no source").is_empty());
    assert_eq!(owners("out", "reply-to-a"), [USER]);
    assert_eq!(owners("out", "reply-to-b"), [OTHER]);
    assert!(owners("out", "reply-ambiguous").is_empty());
    assert!(owners("out", "reply-unknown-mid").is_empty());
}

fn check_assignment_replay(ctx: &Value) {
    for deferred in [false, true] {
        let (_dir, db) = fixture();
        let worker = worker(&db, "builder", "dev");
        let task = task(&db, "build");
        let bind = |defer| {
            db.bind_assignment(
                id(&task),
                id(&worker),
                "work",
                Some("dev"),
                None,
                defer,
                ctx,
            )
        };
        let original = bind(deferred).unwrap();
        let replay = bind(deferred).unwrap();
        assert_eq!(id(&original), id(&replay));
        assert_eq!(replay["duplicate"], true);
        rejected(
            bind(!deferred),
            "conflicting retry for the same call identity",
        );
        let count: i64 = Connection::open(db.path())
            .unwrap()
            .query_row("SELECT count(*) FROM assignments", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }
}

#[test]
fn assignment_replay_requires_the_original_dispatch_choice() {
    check_assignment_replay(&source("bind"));
}

#[test]
fn native_assignment_replay_requires_the_original_dispatch_choice() {
    let mut ctx = json!({"session_id":"native", "turn_id":"turn", "call_id":"bind"});
    check_assignment_replay(&ctx);
    ctx["chat_source"] = json!(false);
    check_assignment_replay(&ctx);
}

#[test]
fn handled_input_replays_completed_calls_but_grants_no_new_authority() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let reviewer = assign(&db, "auditor", "reviewer");
    let snap = start(&db, &reviewer, "review");
    let report = ready(&db, &snap);
    let task = task_id(&a);
    let prepare_call = format!("bind-{task}");
    let dispatch = |call| {
        db.prepare_worker_intent(
            "host",
            "inc",
            &router(call),
            "worker_delegate",
            id(&a),
            Some(USER),
            None,
        )
    };
    let intent = dispatch(&prepare_call).unwrap();
    let reply = |call| {
        db.reply_chat(
            &router(call),
            USER,
            "done",
            "answer",
            None,
            None,
            None,
            true,
        )
    };
    let answer = reply("answer").unwrap();
    assert_eq!(answer["finished"], true);
    assert_eq!(db.inbox_status(&router("status")).unwrap()["claimed"], 0);
    let claimed = "claimed user chat input";
    rejected(
        db.create_task("late", "goal", &json!([]), "alpha", "todo", &source("new")),
        claimed,
    );
    rejected(
        db.update_task(task, &json!({"goal":"late"}), None, None, &source("update")),
        claimed,
    );
    rejected(
        db.set_memory("alpha", "key", "value", &source("remember"), None, true),
        claimed,
    );
    rejected(
        db.authorize_review(task, id(&reviewer), &source("grant")),
        claimed,
    );
    rejected(db.revoke_review(task, &source("revoke")), claimed);
    rejected(db.retire_assignment(id(&a), &source("retire")), claimed);
    rejected(
        db.bind_assignment(
            task,
            field(&a, "worker_session_id"),
            "work",
            None,
            None,
            false,
            &source("bind"),
        ),
        claimed,
    );
    rejected(dispatch("dispatch"), claimed);
    rejected(
        db.bind_intent_in_gate(
            "host",
            "inc",
            "router",
            "turn",
            "gate",
            "delegate",
            Some("builder"),
            None,
            Some("worker"),
        ),
        claimed,
    );
    rejected(reply("extra"), "not an input owned");
    rejected(db.finish_inbox(&router("extra-finish"), USER), "not owned");
    let result = event(&db, &settle(&db, &snap, "completed"));
    assert_eq!(claim(&db)["items"][0]["id"], id(&result));
    rejected(
        db.reply_chat(
            &router("stale-target"),
            USER,
            "done",
            "answer",
            Some(task_id(&reviewer)),
            Some(id(&report)),
            None,
            true,
        ),
        "not an input owned",
    );
    assert_eq!(id(&reply("answer").unwrap()), id(&answer));
    assert_eq!(id(&dispatch(&prepare_call).unwrap()), id(&intent));
    let original = db
        .create_task(
            "builder",
            "goal",
            &json!(["verified"]),
            "alpha",
            "todo",
            &source("task-builder"),
        )
        .unwrap();
    assert_eq!(original["duplicate"], true);
    assert_eq!(original["status"], "todo");
    assert_eq!(db.get_task(task).unwrap()["status"], "in_progress");
    assert_eq!(
        db.list_unresolved_intents("host", None).unwrap()[0]["state"],
        "prepared"
    );
}

#[test]
fn abandoned_ack_requeues_user_with_prior_replies_and_dispatches() {
    let (_dir, db) = fixture();
    let snap = helper(&db);
    let run = db
        .get_run_by_task_message("host", "inc", field(&snap, "task_message_id"))
        .unwrap();
    let ack = db
        .reply_chat(
            &router("ack"),
            USER,
            "on it",
            "ack",
            None,
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(
        db.release_abandoned_claims("router", Some("turn")).unwrap(),
        0
    );
    assert_eq!(db.release_abandoned_claims("router", None).unwrap(), 1);
    let pending = db.pending_user_wake().unwrap().unwrap();
    assert_eq!(pending["id"], USER);
    assert_eq!(pending["state"], "pending");
    let mut next = router("claim");
    next["turn_id"] = json!("next");
    let inbox = db.claim_inbox(&next, "host", "inc", None, 16).unwrap();
    let item = &inbox["items"][0];
    assert_eq!(item["id"], USER);
    assert_eq!(
        item["prior_replies"],
        json!([{"id":id(&ack),"kind":"ack","preview":"on it","created_at":ack["created_at"]}])
    );
    assert_eq!(
        item["existing_dispatches"],
        json!([{"run_id":id(&run),"kind":"helper","task_id":null,"target_session_id":"helper-session","execution_status":"running"}])
    );
    assert!(db.pending_user_wake().unwrap().is_none());
}

#[test]
fn failed_delivery_snapshot_and_wake_commit_together_and_retry_once() {
    let (_dir, db) = fixture();
    let mut snap = helper(&db);
    let before = db.get_run_by_task_message("host", "inc", "help").unwrap();
    snap["revision"] = json!(2);
    snap["execution"]["status"] = json!("completed");
    snap["delivery"] = json!({"status":"failed"});
    let path = db.path().to_owned();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_wake BEFORE INSERT ON chat_messages WHEN NEW.direction='report'
         BEGIN SELECT RAISE(ABORT, 'wake insertion failed'); END;",
    )
    .unwrap();
    rejected(
        db.upsert_delegation_snapshot(&snap),
        "wake insertion failed",
    );
    assert_eq!(db.get_run(id(&before)).unwrap(), before);
    assert!(db.pending_user_wake().unwrap().is_none());
    conn.execute_batch("DROP TRIGGER fail_wake").unwrap();
    drop(conn);

    let run = db.upsert_delegation_snapshot(&snap).unwrap().unwrap();
    assert_eq!(run["delivery_status"], "failed");
    drop(db);
    let db = Store::open(&path).unwrap();
    let wake = db.pending_user_wake().unwrap().unwrap();
    assert_eq!(wake["run_id"], id(&before));
    assert_eq!(wake["event_kind"], "helper_result");
    assert_eq!(wake["wake_needed"], 1);
    assert!(db.upsert_delegation_snapshot(&snap).unwrap().is_none());
    assert_eq!(db.pending_user_wake().unwrap().unwrap(), wake);
    assert_eq!(db.status().unwrap()["pending"], 1);
}

#[test]
fn bound_results_wake_after_abandonment_and_retain_helper_reply_origin() {
    let (_dir, db) = fixture();
    let rotate = |old| db.compare_and_set_router_session(old, "new-router");
    rejected(rotate("router"), "claimed");
    let run = settle(&db, &helper(&db), "completed");
    db.reply_chat(&router("sent"), USER, "sent", "ack", None, None, None, true)
        .unwrap();
    let e = event(&db, &run);
    let project = |turn, wake| {
        db.project_native_result_event(id(&run), None, None, turn, wake)
            .unwrap()
            .unwrap()
    };
    assert_eq!(project(Some("turn"), false)["bound_turn_id"], "turn");
    rejected(rotate("router"), "pending");
    db.release_abandoned_claims("router", Some("turn")).unwrap();
    db.release_abandoned_claims("another", None).unwrap();
    assert!(db.pending_user_wake().unwrap().is_none());
    db.release_abandoned_claims("router", None).unwrap();
    assert_eq!(db.pending_user_wake().unwrap().unwrap()["id"], id(&e));
    let claimed = claim(&db);
    assert_eq!(claimed["items"][0]["wake_needed"], 0);
    assert_eq!(project(None, true)["wake_needed"], 0);
    assert_eq!(db.release_abandoned_claims("router", None).unwrap(), 1);
    assert_eq!(db.pending_user_wake().unwrap().unwrap()["id"], id(&e));
    claim(&db);
    let reply = db
        .reply_chat(
            &router("answer"),
            id(&e),
            "done",
            "answer",
            None,
            None,
            None,
            true,
        )
        .unwrap();
    let page = view(&db).chat_page(None, None, 10).unwrap();
    let public = page.items.iter().find(|m| m.id == id(&reply)).unwrap();
    assert_eq!(public.event_kind.as_deref(), Some("helper_result"));
    assert_eq!(public.run_id.as_deref(), Some(id(&run)));
    assert_eq!(project(None, true)["wake_needed"], 0);
    assert!(db.pending_user_wake().unwrap().is_none());
    rejected(rotate("stale"), "changed");
    rotate("router").unwrap();
    assert_eq!(
        db.setting("router_session").unwrap().as_deref(),
        Some("new-router")
    );
}

#[test]
fn inbox_appends_native_result_to_claimed_user_and_replies_finish_exactly_one_input() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let snap = start(&db, &a, "job");
    let r = ready(&db, &snap);
    let e = event(&db, &settle(&db, &snap, "completed"));
    let status = db.inbox_status(&router("status")).unwrap();
    assert_eq!(status["claimed"], 1);
    assert_eq!(status["remaining_pending"], 1);
    let inbox = claim(&db);
    assert_eq!(inbox["items"].as_array().unwrap().len(), 2);
    assert_eq!(inbox["items"][0]["id"], USER);
    assert_eq!(inbox["items"][1]["id"], id(&e));
    assert_eq!(inbox["items"][1]["report_id"], id(&r));
    assert_eq!(inbox["remaining_pending"], 0);
    rejected(
        db.finish_inbox(&router("early"), USER),
        "durable public reply",
    );
    let answer = |rid: &str| {
        db.reply_chat(
            &router("answer"),
            id(&e),
            "Complete",
            "answer",
            Some(task_id(&a)),
            Some(rid),
            Some(OTHER),
            true,
        )
    };
    rejected(answer("wrong"), "relation mismatch");
    assert!(db.locate_public(OTHER).unwrap().is_null());
    assert_eq!(db.inbox_status(&router("check")).unwrap()["claimed"], 2);
    let reply = answer(id(&r)).unwrap();
    assert_eq!(reply["reply_to"], USER);
    assert_eq!(reply["finished"], true);
    assert_eq!(id(&answer(id(&r)).unwrap()), OTHER);
    let status = db.inbox_status(&router("check")).unwrap();
    assert_eq!(status["claimed"], 1);
    assert_eq!(status["items"][0]["id"], USER);
    assert_eq!(
        db.finish_inbox(&router("finish"), USER).unwrap()["state"],
        "handled"
    );
    assert_eq!(db.inbox_status(&router("check")).unwrap()["claimed"], 0);
    assert_eq!(view(&db).chat_page(None, None, 10).unwrap().items.len(), 2);
}

#[test]
fn clarify_requires_claimed_pause_and_unblocks_only_on_host_acceptance() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let snap = start(&db, &a, "job");
    let pause = report(&db, &snap, "paused", "need input", &[]).unwrap();
    event(&db, &settle(&db, &snap, "completed"));
    let check_pause = |resolved: bool| {
        let detail = flow(&db);
        let run = &detail.runs[0];
        let step = run
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute && s.task_message_id.as_deref() == Some("job"))
            .unwrap();
        assert_eq!(step.resolved, resolved);
        if resolved {
            assert_eq!(step.status, "done");
            assert_eq!(step.badge.as_deref(), Some("resolved"));
            assert_eq!(run.rollup.paused, 0);
            assert_ne!(run.status, "paused");
        } else {
            assert_eq!(step.status, "paused");
            assert_eq!(run.rollup.paused, 1);
        }
    };
    check_pause(false);
    let clarify = |call| {
        db.prepare_worker_intent(
            "host",
            "inc",
            &router(call),
            "clarify",
            id(&a),
            None,
            Some(id(&pause)),
        )
    };
    let blocked = || db.get_task(task_id(&a)).unwrap()["blocked_reason"].clone();
    rejected(clarify("clarify"), "claimed current paused report");
    claim(&db);
    let intent = clarify("clarify").unwrap();
    assert_eq!(intent["clarified_report_id"], id(&pause));
    assert_eq!(blocked(), "need input");
    let snap = gate(&db, &intent, "clarify");
    assert_eq!(blocked(), "need input");
    let mut wrong = snap.clone();
    wrong["target"]["session_id"] = json!("wrong");
    rejected(db.upsert_delegation_snapshot(&wrong), "mismatches gate");
    assert_eq!(blocked(), "need input");
    assert_eq!(observe(&db, &snap)["clarified_report_id"], id(&pause));
    assert!(blocked().is_null());
    assert!(!projected(&db, &pause).current);
    check_pause(true);
    assert_eq!(id(&clarify("clarify").unwrap()), id(&intent));
    rejected(clarify("again"), "claimed current paused report");
}

#[test]
fn recall_pairs_public_replies_excludes_private_events_and_isolates_current_turn() {
    let (_dir, db) = fixture();
    let recall = Recall::open(db.path()).unwrap();
    recall.warm_public(&db).unwrap();
    let mut snap = helper(&db);
    snap["result_preview"] = json!("internal-only");
    event(&db, &settle(&db, &snap, "completed"));
    let ctx = router("answer");
    let body = "🤝 中文路径/src/lib.rs";
    let answer = db
        .reply_chat(&ctx, USER, body, "answer", None, None, None, true)
        .unwrap();
    let page = recall.search_public(&db, "中文", 10).unwrap();
    let hit = &page["items"][0];
    assert_eq!(hit["matched_id"], id(&answer));
    assert_eq!(hit["message_id"], USER);
    assert_eq!(hit["matched_char_offset"], 2);
    assert_eq!(hit["matched_char_len"], 2);
    assert_eq!(
        recall.search_public(&db, "internal-only", 10).unwrap()["items"],
        json!([])
    );
    let query = json!({"action":"search", "query":"lib.rs"});
    let search = |ctx: &Value| recall.run(&db, ctx, &query, |_| unreachable!()).unwrap();
    assert_eq!(search(&ctx)["items"], json!([]));
    let mut later = router("search");
    later["turn_id"] = json!("later");
    assert_eq!(search(&later)["items"][0]["message_id"], USER);
    let get = json!({"action":"get", "message_id":id(&answer)});
    let episode = recall.run(&db, &later, &get, |_| unreachable!()).unwrap();
    assert_eq!(episode["item"]["assistant"], body);
}

#[test]
fn host_recall_checks_snapshot_identity_and_excludes_the_calling_turn() {
    let (_dir, db) = fixture();
    let recall = Recall::open(db.path()).unwrap();
    let ctx = router("recall");
    let args = json!({"history_source":"host", "action":"search", "query":"native"});
    let mut page = json!({
        "host_id":"host", "host_incarnation":"inc", "session_id":"router", "agent_id":"router-agent",
        "data":{"upper_bound":2, "next_cursor":null, "items":[
            {"position":0, "recorded_at":12, "turn_id":"old", "kind":"user",
             "source":{"kind":"agent", "message_kind":"result"}, "text":"native result"},
            {"position":1, "recorded_at":13, "turn_id":"turn", "kind":"user",
             "source":{"kind":"user"}, "text":"native request"}
        ]}
    });
    let result = recall
        .run(&db, &ctx, &args, |req| {
            assert_eq!(req["target"]["session_id"], "router");
            assert_eq!(req["request"]["direction"], "backward");
            Ok(page.clone())
        })
        .unwrap();
    assert_eq!(result["coverage"]["episodes"], 1);
    assert_eq!(result["items"].as_array().unwrap().len(), 1);
    assert_eq!(result["items"][0]["turn_id"], "old");
    assert_eq!(result["items"][0]["mem_result"], "native result");
    page["host_incarnation"] = json!("other");
    rejected(
        recall.run(&db, &ctx, &args, |_| Ok(page.clone())),
        "snapshot identity changed",
    );
}

// Echo backend parameters across the real framing/dispatch boundary. Search
// deliberately delegates to the actual index; approval is handled by Store.
struct Backend(Store);

impl ChatIpcBackend for Backend {
    fn rotate_session(&self, kind: &str, target: &str, expected: Option<&str>) -> Receipt {
        Ok(json!([kind, target, expected]))
    }
    fn status_extra(&self) -> Value {
        json!({"online":true})
    }
    fn wake(&self) {}
    fn search_public(&self, query: &str, limit: usize) -> Receipt {
        Recall::open(self.0.path())?.search_public(&self.0, query, limit)
    }
    fn inspect_session(
        &self,
        kind: &str,
        session: &str,
        cursor: Option<&str>,
        turn: Option<&str>,
        run: Option<&str>,
        limit: usize,
    ) -> Receipt {
        Ok(json!([kind, session, cursor, turn, run, limit]))
    }
    fn send_agent(
        &self,
        kind: &str,
        target: &str,
        mid: &str,
        body: &str,
        thread: Option<&str>,
        assignment: Option<&str>,
    ) -> Receipt {
        Ok(json!([kind, target, mid, body, thread, assignment]))
    }
    fn cancel_target(
        &self,
        kind: &str,
        target: &str,
        revision: Option<i64>,
        run: Option<&str>,
        turn: Option<&str>,
        reason: Option<&str>,
    ) -> Receipt {
        Ok(json!([kind, target, revision, run, turn, reason]))
    }
}

#[test]
fn loopback_ipc_preserves_anchors_checks_report_identity_and_searches_recall() {
    let (_dir, db) = fixture();
    let a = assign(&db, "builder", "dev");
    let snap = start(&db, &a, "job");
    let r = ready(&db, &snap);
    let run = settle(&db, &snap, "completed");
    let server = ChatIpcServer::start(db.clone(), Arc::new(Backend(db.clone()))).unwrap();
    let client = ChatClient::new(db.path());
    assert_eq!(client.status().unwrap()["online"], true);
    assert_eq!(
        client
            .inspect_session_anchored(
                "worker",
                "builder",
                Some("cursor"),
                Some("exec-job"),
                Some(id(&run)),
                7
            )
            .unwrap(),
        json!(["worker", "builder", "cursor", "exec-job", id(&run), 7])
    );
    assert_eq!(
        client
            .send_agent_with_context(
                "worker",
                "builder",
                OTHER,
                "hello",
                Some(THREAD),
                Some(id(&a))
            )
            .unwrap(),
        json!(["worker", "builder", OTHER, "hello", THREAD, id(&a)])
    );
    assert_eq!(
        client
            .cancel_target_checked(
                "task",
                task_id(&a),
                Some(1),
                Some(id(&run)),
                Some("exec-job"),
                Some("stop")
            )
            .unwrap(),
        json!(["task", task_id(&a), 1, id(&run), "exec-job", "stop"])
    );
    assert_eq!(
        client
            .rotate_session_checked("worker", id(&a), Some("builder"))
            .unwrap(),
        json!(["worker", id(&a), "builder"])
    );
    rejected(
        client.approve_task_report(task_id(&a), 2, Some(id(&r))),
        "revision conflict",
    );
    rejected(
        client.approve_task_report(task_id(&a), 1, Some("wrong")),
        "no matching current",
    );
    let done = client
        .approve_task_report(task_id(&a), 1, Some(id(&r)))
        .unwrap();
    assert_eq!(done["approved_report_id"], id(&r));
    assert_eq!(db.get_task(task_id(&a)).unwrap()["status"], "done");
    let hit = client.search("SUNDIAL", 1).unwrap();
    assert_eq!(hit["coverage"]["status"], "complete");
    assert_eq!(hit["items"][0]["matched_id"], USER);
    drop(server);
    assert!(client.status().is_err());
}
