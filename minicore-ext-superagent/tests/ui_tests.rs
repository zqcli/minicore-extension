//! Host 0.28 / schema v2: project real ledger rows, drive UiApp, and inspect the
//! terminal buffer and the requests that actually crossed the loopback socket.
//! The tests pump the synchronous data-worker entry points; no TTY or timers.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use jiff::tz::TimeZone;
use minicore_ext_superagent::ipc::{ChatClient, ChatIpcBackend, ChatIpcServer};
use minicore_ext_superagent::store::{
    ReadOnlyLedger, StepStage, Store, ThreadWorkflowDetail, WorkflowStepRow,
};
use minicore_ext_superagent::ui::{
    BoardFocus, ComposerTarget, DataSnapshot, DraftTargetKey, FlowFocus, ProcessFilter,
    ProcessFoldMode, ProcessPaneMode, SLASH_COMMANDS, SessionTranscript, StreamItemKind,
    ThemeBundle, ToastLevel, TranscriptCache, UiApp, UiMode, WorkerEvent, WorkerRequest,
    execute_request, flow_composer_target, inspector_session_target, is_helper_step_expired,
    is_run_active_now, is_worker_step_live, load_snapshot, load_snapshot_with_cache,
    resolve_exact_approvable_report_id_by_task_id,
};
use minicore_ui_kit::theme::ThemeKind;
use ratatui::{Terminal, backend::TestBackend};
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

const THREAD: &str = "project:atlas";

// Pin the Host facts and ledger ordering independently of a scheduler. A and B
// deliberately share the roster entry, Host session, and Worker profile.
const TWO_WAVES: &str = r#"
INSERT INTO chat_messages(id,direction,text,kind,created_at,state,user_seq,thread_id,claim_turn)
VALUES ('req1','user','First wave','user',100,'handled',1,'project:atlas','route1'),
       ('req2','user','Second wave','user',200,'handled',2,'project:atlas','route2');
INSERT INTO tasks(id,title,scope,goal,acceptance,status,revision,created_at,updated_at,
                  accepted_assignment_id,accepted_report_id)
VALUES ('alpha','Task Alpha','atlas','Design','[]','done',3,101,160,'bindA','readyA'),
       ('beta','Task Beta','atlas','Build','["tests"]','in_progress',7,201,220,NULL,NULL);
INSERT INTO task_chat_sources(task_id,message_id) VALUES ('alpha','req1'),('beta','req2');
INSERT INTO worker_sessions(id,host_id,project_scope,worker_key,worker_profile,
                            session_id,lifecycle,created_at,updated_at)
VALUES ('slot','host','atlas','build','builder','fixed','ready',102,202);
INSERT INTO assignments(id,task_id,worker_session_id,host_session_id,worker_profile,
                        source_user_message_id,status,created_at,updated_at,ended_at)
VALUES ('bindA','alpha','slot','fixed','builder','req1','ended',103,160,160),
       ('bindB','beta','slot','fixed','builder','req2','active',203,220,NULL);
INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
    router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
    kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
    execution_status,execution_turn_id,delivery_status,accepted_at,started_at,settled_at,updated_at)
VALUES ('run1','host','inc','msg1','router','root','route1','call1','builder','fixed',
        'worker','bindA','alpha','req1',3,1,'completed','turn1','accepted',110,111,150,150),
       ('run2','host','inc','msg2','router','root','route2','call2','builder','fixed',
        'worker','bindB','beta','req2',7,1,'running','turn2','not_applicable',210,211,NULL,220);
INSERT INTO reports(id,run_id,assignment_id,task_id,session_id,turn_id,call_id,kind,
                    summary,task_revision,source_user_message_id,created_at)
VALUES ('readyA','run1','bindA','alpha','fixed','turn1','report1','ready','Design shipped',3,'req1',140);
"#;

const REVIEWER: &str = r#"
INSERT INTO tasks(id,title,scope,goal,acceptance,status,revision,created_at,updated_at)
VALUES ('audit','Release audit','atlas','Verify','[]','review',9,230,270);
INSERT INTO task_chat_sources(task_id,message_id) VALUES ('audit','req2');
INSERT INTO worker_sessions(id,host_id,project_scope,worker_key,worker_profile,
                            session_id,lifecycle,created_at,updated_at)
VALUES ('reviewer','host','atlas','audit','reviewer','review-sid','ready',231,231);
INSERT INTO assignments(id,task_id,worker_session_id,host_session_id,worker_profile,role,
                        source_user_message_id,status,created_at,updated_at)
VALUES ('bindR','audit','reviewer','review-sid','reviewer','reviewer','req2','active',232,270);
INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
    router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
    kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
    execution_status,execution_turn_id,delivery_status,accepted_at,settled_at,updated_at)
VALUES ('runR','host','inc','msgR','router','root','route2','callR','reviewer','review-sid',
        'worker','bindR','audit','req2',9,1,'completed','turnR','accepted',234,270,270);
INSERT INTO reports(id,run_id,assignment_id,task_id,session_id,turn_id,call_id,kind,
                    summary,task_revision,source_user_message_id,created_at)
VALUES ('readyB','run2','bindB','beta','fixed','turn2','report2','ready','Build checked',7,'req2',225),
       ('prior','runR','bindR','audit','review-sid','turnR','first','ready','Initial audit',9,'req2',250),
       ('final','runR','bindR','audit','review-sid','turnR','last','ready','Final audit',9,'req2',250);
INSERT INTO review_coverage(reviewer_report_id,target_report_id)
VALUES ('final','readyA'),('final','readyB');
"#;

const HELPER: &str = r#"
INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
    router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
    kind,source_user_message_id,label,execution_status,execution_turn_id,delivery_status,
    accepted_at,settled_at,result_message_id,result_preview,updated_at)
VALUES ('runH','host','inc','msgH','router','root','route2','callH','researcher','mem',
        'helper','req2','Scout','completed','turnH','accepted',221,240,'native42','Preserved evidence',241);
"#;

#[derive(Default)]
struct Backend {
    status: Mutex<Value>,
    calls: Mutex<Vec<Value>>,
    task_cancel: Mutex<Value>,
    next_receipt: Mutex<Option<Value>>,
}

impl Backend {
    fn take_calls(&self) -> Vec<Value> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    fn record(&self, request: Value) {
        self.calls.lock().unwrap().push(request);
    }
}

impl ChatIpcBackend for Backend {
    fn status_extra(&self) -> Value {
        self.status.lock().unwrap().clone()
    }

    fn wake(&self) {}

    fn search_public(&self, _: &str, _: usize) -> Result<Value, String> {
        Err("unexpected search".into())
    }

    fn inspect_session(
        &self,
        kind: &str,
        sid: &str,
        cursor: Option<&str>,
        anchor: Option<&str>,
        run: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        self.record(json!(["inspect", kind, sid, cursor, anchor, run, limit]));
        // Overlapping page positions catch duplicate rendering. Unanchored
        // reads must not silently succeed by returning a session-wide tail.
        let page = match (sid, cursor, anchor, run) {
            ("fixed", None, Some("turn1"), Some("run1")) => json!({
                "items":[{"kind":"assistant","position":10,"text":"Alpha transcript"}],
                "next_cursor":"opaque-1", "turn_settled":true
            }),
            ("fixed", Some("opaque-1"), None, None) => json!({
                "items":[{"kind":"assistant","position":10,"text":"Alpha transcript"},
                         {"kind":"assistant","position":11,"text":"Alpha continuation"}]
            }),
            ("fixed", None, Some("turn2"), Some("run2")) => json!({
                "items":[{"kind":"assistant","position":20,"text":"Beta transcript"}],
                "turn_settled":self.status.lock().unwrap()["sessions"][sid]["host_status"] == "idle"
            }),
            ("fixed", None, Some("turn3"), Some("run3")) => json!({
                "items":[{"kind":"assistant","position":30,"text":"Gamma transcript"}],
                "turn_settled":true
            }),
            ("mem", None, Some("turnH"), Some("runH")) => json!({
                "items":[{"kind":"assistant","position":1,"text":"Scout transcript"}],
                "turn_settled":true
            }),
            _ => return Err("unexpected session, anchor or cursor".into()),
        };
        Ok(page)
    }

    fn send_agent(
        &self,
        kind: &str,
        sid: &str,
        id: &str,
        text: &str,
        thread: Option<&str>,
        assignment: Option<&str>,
    ) -> Result<Value, String> {
        self.record(json!(["send", kind, sid, id, text, thread, assignment]));
        if let Some(receipt) = self.next_receipt.lock().unwrap().take() {
            return Ok(receipt);
        }
        Ok(json!({"delivery":"accepted","message_id":id,"session_id":sid}))
    }

    fn cancel_target(
        &self,
        kind: &str,
        target: &str,
        revision: Option<i64>,
        run: Option<&str>,
        turn: Option<&str>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        self.record(json!(["cancel", kind, target, revision, run, turn, reason]));
        if kind == "task" {
            Ok(self.task_cancel.lock().unwrap().clone())
        } else {
            Ok(
                json!({"session_id":target,"turn_id":turn,"cancel_claimed":true,
                      "turn_state":"cancelling","host_cancel":"claimed"}),
            )
        }
    }

    fn rotate_session(
        &self,
        kind: &str,
        target: &str,
        expected: Option<&str>,
    ) -> Result<Value, String> {
        self.record(json!(["rotate", kind, target, expected]));
        if kind == "worker" {
            Ok(
                json!({"rotated":true,"old_session_id":expected,"assignment_id":target,"host_close":"closed"}),
            )
        } else {
            Ok(json!({"rotated":true,"old_session_id":expected,"session_id":"replacement"}))
        }
    }
}

struct Fixture {
    _server: ChatIpcServer,
    backend: Arc<Backend>,
    client: ChatClient,
    path: PathBuf,
    _dir: TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let path = dir.path().join("v2.sqlite");
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store.setting("schema_version").unwrap().as_deref(),
            Some("2")
        );
        let backend = Arc::new(Backend::default());
        *backend.status.lock().unwrap() = json!({
            "router_session":"root", "router_state":"idle", "scheduler_ready":true,
            "sessions":{"fixed":{"host_status":"running","active_turn_id":"turn2",
                "session_live":true, "direct_chat_capable":true}}
        });
        let fixture = Self {
            _server: ChatIpcServer::start(store, backend.clone()).unwrap(),
            backend,
            client: ChatClient::new(&path),
            path,
            _dir: dir,
        };
        fixture.seed(TWO_WAVES);
        fixture
    }

    fn seed(&self, sql: &str) {
        let db = Connection::open(&self.path).unwrap();
        db.execute_batch("PRAGMA foreign_keys=ON; BEGIN;").unwrap();
        db.execute_batch(sql).unwrap();
        db.execute_batch("COMMIT;").unwrap();
    }

    fn settle_beta(&self) {
        self.seed("UPDATE delegation_runs SET execution_status='completed', delivery_status='accepted', settled_at=260 WHERE id='run2';");
        self.backend.status.lock().unwrap()["sessions"]["fixed"] =
            json!({"host_status":"idle","session_live":true,"direct_chat_capable":true});
    }

    fn threads(&self) -> UiApp {
        let mut app = ui(false);
        app.selected_thread_id = Some(THREAD.into());
        self.refresh(&mut app);
        assert_eq!(
            app.snapshot.router_status.router_session.as_deref(),
            Some("root")
        );
        assert_eq!(
            app.explicit_selected_thread_detail().unwrap().thread.id,
            THREAD
        );
        app
    }

    fn refresh(&self, app: &mut UiApp) {
        let snapshot = load_snapshot(&self.path, Some(&self.client), &app.current_query());
        deliver(app, snapshot);
    }

    fn execute(&self, app: &UiApp, request: WorkerRequest) -> Vec<WorkerEvent> {
        execute_request(
            &self.path,
            Some(&self.client),
            request,
            &mut app.current_query(),
        )
    }
}

fn ui(readonly: bool) -> UiApp {
    let mut app = UiApp::new(
        readonly,
        None,
        ThemeBundle::from_kind(ThemeKind::Dark, false),
    );
    app.display_tz = TimeZone::UTC;
    app
}

fn deliver(app: &mut UiApp, snapshot: DataSnapshot) {
    assert!(snapshot.ledger_ok, "{:?}", snapshot.ledger_error);
    if !app.readonly_board {
        assert!(
            snapshot.router_status.connected,
            "{:?}",
            snapshot.router_status.error
        );
        assert_eq!(snapshot.router_status.error, None);
    }
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(snapshot)));
}

fn render_at(app: &mut UiApp, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| {
            let _ = app.draw(frame);
        })
        .unwrap();
    let buf = terminal.backend().buffer();
    let mut text = String::new();
    for y in 0..height {
        let mut row = String::new();
        for x in 0..width {
            row.push_str(buf[(x, y)].symbol());
        }
        text.push_str(row.trim_end());
        text.push('\n');
    }
    text
}

fn render(app: &mut UiApp) -> String {
    render_at(app, 206, 72)
}

fn shows(screen: &str, fragments: &[&str]) {
    for fragment in fragments {
        assert!(screen.contains(fragment), "missing {fragment:?}:\n{screen}");
    }
}

fn row<'a>(screen: &'a str, label: &str, subject: &str) -> &'a str {
    screen
        .lines()
        .find(|line| line.contains(label) && line.contains(subject))
        .unwrap_or_else(|| panic!("no {label:?} row for {subject:?}:\n{screen}"))
}

fn key(app: &mut UiApp, code: KeyCode) {
    app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
}

fn submit(app: &mut UiApp, text: &str) {
    assert!(
        app.composer.is_empty(),
        "unexpected draft: {}",
        app.composer.text()
    );
    app.handle_event(Event::Paste(text.into()));
    assert_eq!(app.flow_focus, FlowFocus::Composer);
    key(app, KeyCode::Enter);
}

// Refreshes are pumped explicitly via current_query(). Do not discard any
// unexpected writes or local actions when checking the outbound queue.
fn actions(app: &mut UiApp) -> Vec<WorkerRequest> {
    app.drain_requests()
        .into_iter()
        .filter(|req| {
            !matches!(
                req,
                WorkerRequest::UpdateQuery(_) | WorkerRequest::RefreshNow
            )
        })
        .collect()
}

fn only_action(app: &mut UiApp) -> WorkerRequest {
    let mut queue = actions(app);
    assert_eq!(
        queue.len(),
        1,
        "{queue:?}; toast: {:?}",
        app.toast.as_ref().map(|t| &t.text)
    );
    queue.pop().unwrap()
}

fn step<'a>(detail: &'a ThreadWorkflowDetail, id: &str) -> &'a WorkflowStepRow {
    detail
        .runs
        .iter()
        .flat_map(|run| &run.steps)
        .find(|s| s.id == id)
        .unwrap_or_else(|| panic!("missing step {id}"))
}

fn inspect(app: &mut UiApp, id: &str) {
    let detail = app.explicit_selected_thread_detail().unwrap();
    let (seq, step) = detail
        .runs
        .iter()
        .find_map(|run| {
            run.steps
                .iter()
                .find(|s| s.id == id)
                .map(|s| (run.run_seq, s.clone()))
        })
        .unwrap_or_else(|| panic!("missing step {id}"));
    app.open_inspector(THREAD.into(), seq, step);
}

#[test]
fn readonly_board_tracks_review_coverage_and_the_exact_approved_report() {
    let f = Fixture::new();
    f.seed(REVIEWER);
    let mut board = ui(true);
    f.refresh(&mut board);
    assert_eq!(board.mode, UiMode::Board);
    assert!(!board.snapshot.router_status.connected);
    let counts = &board.snapshot.board.as_ref().unwrap().counts;
    assert_eq!(
        (counts.total, counts.in_progress, counts.review, counts.done),
        (3, 1, 1, 1)
    );
    let screen = render(&mut board);
    shows(
        &screen,
        &[
            "Backlog 0",
            "Todo 0",
            "Doing 1",
            "Review 1",
            "Done 1",
            "Release audit",
        ],
    );
    assert!(!screen.contains("[Open Thread"));
    assert_eq!(board.board.selected_task_id.as_deref(), Some("beta"));
    key(&mut board, KeyCode::Right);
    key(&mut board, KeyCode::Enter);
    assert_eq!(board.board.focus, BoardFocus::Detail);
    f.refresh(&mut board);
    let dossier = board.snapshot.board_task_dossier.as_ref().unwrap();
    assert_eq!(dossier.task.id, "audit");
    let [latest, prior] = dossier.reports.as_slice() else {
        panic!("{:?}", dossier.reports)
    };
    assert_eq!(latest.id, "final");
    assert_eq!(latest.reviewed_report_ids, ["readyA", "readyB"]);
    assert!(latest.approvable && !latest.accepted);
    assert!(prior.current && !prior.approvable && !prior.accepted);
    assert_eq!(prior.kind, "ready");
    let screen = render(&mut board);
    shows(
        &screen,
        &[
            "Final audit",
            "Initial audit",
            "reviewed 2 reports · approvable",
        ],
    );
    assert_eq!(screen.matches("approvable").count(), 1);
    assert!(actions(&mut board).is_empty());

    // Approval is issued from the interactive Thread, never the standalone Board.
    let mut app = f.threads();
    submit(&mut app, "/approve #audit");
    let request = only_action(&mut app);
    assert!(matches!(&request, WorkerRequest::ApproveTask {
        task_id, expected_revision:9, report_id:Some(report)
    } if task_id == "audit" && report == "final"));
    let events = f.execute(&app, request);
    assert!(
        matches!(&events[0], WorkerEvent::ApproveTaskResult {result: Ok(v), ..} if v["approved_report_id"] == "final"),
        "{events:?}"
    );
    for event in events {
        app.apply_worker_event(event);
    }
    let detail = app.explicit_selected_thread_detail().unwrap();
    assert_eq!(
        resolve_exact_approvable_report_id_by_task_id(detail, "audit"),
        None
    );

    f.refresh(&mut board);
    assert_eq!(board.board.selected_col, 4);
    assert_eq!(board.board.selected_task_id.as_deref(), Some("audit"));
    let dossier = board.snapshot.board_task_dossier.as_ref().unwrap();
    assert_eq!(dossier.task.status, "done");
    assert!(dossier.reports[0].accepted && !dossier.reports[1].accepted);
    assert!(dossier.reports.iter().all(|r| !r.approvable));
    let screen = render(&mut board);
    shows(
        &screen,
        &[
            "Review 0",
            "Done 2",
            "ready (accepted ✓)",
            "reviewed 2 reports",
        ],
    );
    assert_eq!(screen.matches("accepted ✓").count(), 1);
    assert!(!screen.contains("approvable"));
}

#[test]
fn superseded_dispatch_cannot_be_approved_even_if_revision_matches() {
    let f = Fixture::new();
    f.seed(REVIEWER);
    f.seed(
        r#"
        INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
            router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
            kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
            execution_status,delivery_status,accepted_at,updated_at)
        SELECT 'retry',host_id,host_incarnation,'msg-retry',router_agent_id,router_session_id,
            router_turn_id,'retry',target_agent_id,target_session_id,kind,assignment_id,task_id,
            source_user_message_id,task_revision,dispatch_seq+1,'queued','not_applicable',280,280
        FROM delegation_runs WHERE id='runR';
    "#,
    );
    let ledger = ReadOnlyLedger::open(&f.path).unwrap();
    let dossier = ledger.board_task_detail("audit").unwrap().unwrap();
    assert_eq!(dossier.reports.len(), 2);
    assert!(dossier.reports.iter().all(|r| !r.current && !r.approvable));
    let mut board = ui(true);
    board.board.selected_task_id = Some("audit".into());
    f.refresh(&mut board);
    let screen = render(&mut board);
    shows(&screen, &["stale (rev 9)", "reviewed 2 reports"]);
    assert!(!screen.contains("approvable"));
    let mut app = f.threads();
    submit(&mut app, "/approve #audit");
    assert!(actions(&mut app).is_empty());
    assert_eq!(app.composer.text(), "/approve #audit");
    shows(&render(&mut app), &["No approvable ready report"]);
}

#[test]
fn board_filter_is_read_only_even_when_the_ledger_is_missing() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("closed.sqlite");
    let mut app = ui(true);
    let missing = load_snapshot(&path, None, &app.current_query());
    assert!(missing.loaded && !missing.ledger_ok && missing.ledger_error.is_some());
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(missing)));
    shows(&render(&mut app), &["! Ledger:"]);
    assert!(!path.exists());

    drop(Store::open(&path).unwrap());
    Connection::open(&path)
        .unwrap()
        .execute_batch(TWO_WAVES)
        .unwrap();
    let before = std::fs::read(&path).unwrap();
    key(&mut app, KeyCode::Char('/'));
    app.handle_event(Event::Paste("Alpha".into()));
    key(&mut app, KeyCode::Enter);
    let snapshot = load_snapshot(&path, None, &app.current_query());
    deliver(&mut app, snapshot);
    let screen = render_at(&mut app, 80, 24);
    shows(&screen, &["Doing 0", "Done 1", "Alpha"]);
    assert!(!screen.contains("Beta"));
    assert!(!app.board.projects_visible);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn fixed_worker_busy_on_beta_never_revives_alpha() {
    let f = Fixture::new();
    let mut app = f.threads();
    let detail = app.explicit_selected_thread_detail().unwrap();
    assert_eq!(detail.runs.len(), 2);
    for (index, run_id, binding, turn, status) in [
        (0, "run1", "bindA", "turn1", "done"),
        (1, "run2", "bindB", "turn2", "running"),
    ] {
        let run = &detail.runs[index];
        let mut executes = run.steps.iter().filter(|s| s.stage == StepStage::Execute);
        let exec = executes.next().unwrap();
        assert!(executes.next().is_none());
        assert_eq!(exec.id, format!("run:{run_id}"));
        assert_eq!(exec.run_id.as_deref(), Some(run_id));
        assert_eq!(exec.run_turn_id.as_deref(), Some(turn));
        assert_eq!(exec.secondary_ref.as_deref(), Some(binding));
        assert_eq!(exec.target_ref.as_deref(), Some("fixed"));
        assert_eq!(exec.status, status);
        assert_eq!(is_run_active_now(&app, detail, run), index == 1);
        assert_eq!(is_worker_step_live(&app, Some(detail), exec), index == 1);
    }
    app.process_pane_mode = ProcessPaneMode::Expanded;
    let screen = render(&mut app);
    let alpha = row(&screen, "Execute", "Task Alpha");
    shows(alpha, &["done · Task Alpha"]);
    assert!(!alpha.contains("running"), "{alpha}");
    shows(
        row(&screen, "Execute", "Task Beta"),
        &["running · Task Beta"],
    );
    inspect(&mut app, "run:run1");
    assert!(!matches!(
        flow_composer_target(&app),
        ComposerTarget::DirectWorker { .. }
    ));
    let screen = render(&mut app);
    let header = row(&screen, "Execute · Worker", "done");
    assert!(!header.contains("running"), "{header}");
    key(&mut app, KeyCode::Esc);
    assert!(app.inspector.is_none());
    inspect(&mut app, "run:run2");
    let screen = render(&mut app);
    row(&screen, "Execute · Worker", "running");
}

#[test]
fn host_turn_mismatch_refreshes_process_and_never_enables_wrong_cancel() {
    let f = Fixture::new();
    let mut app = f.threads();
    shows(&render(&mut app), &["running · Task Beta"]);
    f.backend.status.lock().unwrap()["sessions"]["fixed"]["active_turn_id"] = json!("different");
    f.refresh(&mut app);
    shows(&render(&mut app), &["unconfirmed · Task Beta"]);
    inspect(&mut app, "run:run2");
    submit(&mut app, "/cancel run");
    assert!(actions(&mut app).is_empty());
    shows(&render(&mut app), &["Inspected Execute is not running"]);
}

#[test]
fn peer_states_are_visible_under_their_sender_and_only_bound_creates_a_receipt() {
    let f = Fixture::new();
    f.seed(REVIEWER);
    let store = Store::open(&f.path).unwrap();
    let states = [
        ("gated", "◌"),
        ("accepted", "◇"),
        ("bound", "✓"),
        ("rejected", "×"),
        ("unknown", "?"),
    ];
    for (call, _) in states {
        store
            .record_peer_gated(
                "atlas",
                Some("req2"),
                Some("run2"),
                "bindB",
                "beta",
                "fixed",
                "bindR",
                "audit",
                "review-sid",
                "fixed",
                "turn2",
                call,
                "follow_up",
                None,
                &format!("payload-{call}"),
            )
            .unwrap();
        match call {
            "gated" => continue,
            "unknown" => assert!(
                store
                    .mark_peer_state("fixed", "turn2", call, "unknown")
                    .unwrap()
            ),
            _ => {
                let accepted = call != "rejected";
                let message = accepted.then_some(call);
                assert!(
                    store
                        .confirm_peer_tool_result("fixed", "turn2", call, message, accepted)
                        .unwrap()
                );
            }
        }
    }
    let mut app = f.threads();
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.process_fold_mode = ProcessFoldMode::ExpandedAll;
    app.set_process_filter(ProcessFilter::Peers);
    let before = render(&mut app);
    shows(
        row(&before, "Peer", "payload-bound"),
        &["◇ ↗ to", "(follow-up · accepted)"],
    );
    assert!(!before.contains("↙ from"));

    // Host follow_up starts its own Turn, independent of the review delegation.
    let peer_turn = "review-peer-turn";
    assert!(
        store
            .confirm_peer_message_bound("review-sid", "bound", peer_turn, Some(7), app.now_ms)
            .unwrap()
    );
    f.settle_beta();
    f.backend.status.lock().unwrap()["sessions"]["review-sid"] =
        json!({"host_status":"running","active_turn_id":peer_turn,"session_live":true});
    f.refresh(&mut app);
    let screen = render(&mut app);
    let detail = app.explicit_selected_thread_detail().unwrap();
    let run = &detail.runs[1];
    assert_eq!(run.request_id, "req2");
    assert!(!is_run_active_now(&app, detail, run));
    let receiver = step(detail, "run:runR");
    assert_eq!(receiver.run_turn_id.as_deref(), Some("turnR"));
    let peers: Vec<_> = run
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Peer)
        .collect();
    assert_eq!(peers.len(), states.len() + 1);
    let incoming = peers
        .iter()
        .find(|s| s.direction.as_deref() == Some("in"))
        .unwrap();
    assert_eq!(incoming.summary, "payload-bound");
    assert_eq!(incoming.status, "bound");
    assert_eq!(incoming.session_id.as_deref(), Some("review-sid"));
    assert_eq!(incoming.run_turn_id.as_deref(), Some(peer_turn));
    assert_eq!(incoming.run_id, None);
    assert_eq!(incoming.parent_executor_id.as_deref(), Some("runR"));
    assert!(!is_worker_step_live(&app, Some(detail), incoming));
    assert_eq!(inspector_session_target(incoming), None);
    let receipt_id = incoming.id.clone();
    assert_eq!(screen.matches("↙ from").count(), 1);
    shows(
        row(&screen, "↙ from", "payload-bound"),
        &["Peer", "✓ ↙ from", "(follow-up)"],
    );
    for (state, glyph) in states {
        let payload = format!("payload-{state}");
        let outgoing = peers
            .iter()
            .find(|s| s.direction.as_deref() == Some("out") && s.summary == payload)
            .unwrap();
        assert_eq!(outgoing.status, state);
        assert_eq!(outgoing.parent_executor_id.as_deref(), Some("run2"));
        if state == "bound" {
            assert_eq!(incoming.target_ref, outgoing.target_ref);
            let observation = outgoing.target_ref.as_deref().unwrap();
            assert_eq!(receipt_id, format!("peer-in:{observation}"));
            shows(
                row(&screen, "↗ to", &payload),
                &["Peer", "✓ ↗ to", "(follow-up)"],
            );
        } else {
            shows(
                row(&screen, "↗ to", &payload),
                &[
                    "Peer",
                    &format!("{glyph} ↗ to"),
                    &format!("(follow-up · {state})"),
                ],
            );
        }
    }
    let rejected_id = peers
        .iter()
        .find(|s| s.status == "rejected")
        .unwrap()
        .id
        .clone();
    assert!(
        app.flow_nodes
            .iter()
            .filter(|node| {
                node.step_id
                    .as_deref()
                    .is_some_and(|id| id.starts_with("peer"))
            })
            .all(|node| node.exec_step_id.is_some())
    );
    app.flow_focus = FlowFocus::Process;
    app.selected_flow_node = app
        .flow_nodes
        .iter()
        .position(|node| node.step_id.as_ref() == Some(&receipt_id))
        .unwrap();
    assert_eq!(
        app.flow_nodes[app.selected_flow_node]
            .exec_step_id
            .as_deref(),
        Some("run:runR")
    );
    key(&mut app, KeyCode::Enter);
    let expanded = render(&mut app);
    shows(
        &expanded,
        &["Session: review-sid", peer_turn, "(peer turn)", "[Full ↗]"],
    );
    key(&mut app, KeyCode::Char('f'));
    assert_eq!(app.inspector.as_ref().unwrap().step.id, receipt_id);
    shows(
        &render(&mut app),
        &["✓ bound", "payload-bound", "Session: review-sid", peer_turn],
    );
    inspect(&mut app, &rejected_id);
    let rejected = render(&mut app);
    shows(&rejected, &["× rejected", "payload-rejected"]);
    assert!(!rejected.contains("✓ bound"));
}

#[test]
fn peer_receipt_and_reply_render_under_the_original_request_after_redispatch() {
    let f = Fixture::new();
    f.seed(REVIEWER);
    let store = Store::open(&f.path).unwrap();
    store
        .record_peer_gated(
            "atlas",
            Some("req2"),
            Some("run2"),
            "bindB",
            "beta",
            "fixed",
            "bindR",
            "audit",
            "review-sid",
            "fixed",
            "turn2",
            "ask",
            "follow_up",
            None,
            "audit question",
        )
        .unwrap();
    assert!(
        store
            .confirm_peer_tool_result("fixed", "turn2", "ask", Some("question"), true)
            .unwrap()
    );
    assert!(
        store
            .confirm_peer_message_bound("review-sid", "question", "peer-turn-b1", Some(7), 275)
            .unwrap()
    );
    let mut app = f.threads();
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.process_fold_mode = ProcessFoldMode::ExpandedAll;
    app.set_process_filter(ProcessFilter::Peers);
    let receipt = app.explicit_selected_thread_detail().unwrap().runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Peer && s.direction.as_deref() == Some("in"))
        .unwrap()
        .id
        .clone();
    let reply = store
        .record_peer_gated(
            "atlas",
            None,
            None,
            "bindR",
            "audit",
            "review-sid",
            "bindB",
            "beta",
            "fixed",
            "review-sid",
            "peer-turn-b1",
            "reply",
            "follow_up",
            Some("question"),
            "audit answer",
        )
        .unwrap();
    assert_eq!(reply["run_request_id"], "req2");
    assert!(
        store
            .confirm_peer_tool_result("review-sid", "peer-turn-b1", "reply", Some("answer"), true)
            .unwrap()
    );
    // The reviewer first worked on req2; req3 reuses that same assignment.
    f.seed(r#"
        INSERT INTO chat_messages(id,direction,text,kind,created_at,state,user_seq,thread_id,claim_turn)
        VALUES ('req3','user','Review again','user',300,'handled',3,'project:atlas','route3');
        INSERT INTO task_chat_sources(task_id,message_id) VALUES ('audit','req3');
        INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
            router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
            kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
            execution_status,execution_turn_id,delivery_status,accepted_at,updated_at)
        VALUES ('runR2','host','inc','msgR2','router','root','route3','callR2','reviewer','review-sid',
            'worker','bindR','audit','req3',9,2,'running','turnR2','pending',310,310);
    "#);
    f.refresh(&mut app);
    let detail = app.explicit_selected_thread_detail().unwrap();
    let original = &detail.runs[1];
    assert_eq!(original.request_id, "req2");
    let incoming = original.steps.iter().find(|s| s.id == receipt).unwrap();
    assert_eq!(incoming.run_turn_id.as_deref(), Some("peer-turn-b1"));
    assert_eq!(incoming.run_id, None);
    assert_eq!(incoming.parent_executor_id.as_deref(), Some("runR"));
    let outgoing = original
        .steps
        .iter()
        .find(|s| s.summary == "audit answer")
        .unwrap();
    assert_eq!(outgoing.direction.as_deref(), Some("out"));
    assert_eq!(outgoing.run_id, None);
    assert_eq!(outgoing.parent_executor_id.as_deref(), Some("runR"));
    assert_eq!(detail.runs[2].request_id, "req3");
    assert!(
        detail.runs[2]
            .steps
            .iter()
            .all(|s| s.stage != StepStage::Peer)
    );
    let screen = render(&mut app);
    shows(
        row(&screen, "↙ from", "audit question"),
        &["✓ ↙ from", "(follow-up)"],
    );
    shows(
        row(&screen, "↗ to", "audit answer"),
        &["◇ ↗ to", "(follow-up · accepted)"],
    );
}

#[test]
fn evicted_helper_preserves_result_without_enabling_direct() {
    let f = Fixture::new();
    f.seed(HELPER);
    f.backend.status.lock().unwrap()["sessions"]["mem"] = json!({"lifecycle":"closed"});
    let mut app = f.threads();
    let detail = app.explicit_selected_thread_detail().unwrap();
    let [helper] = detail.helpers.as_slice() else {
        panic!("{:?}", detail.helpers)
    };
    assert_eq!(helper.run_id.as_deref(), Some("runH"));
    assert_eq!(helper.execution_status.as_deref(), Some("completed"));
    assert_eq!(helper.delivery_status.as_deref(), Some("accepted"));
    assert_eq!(helper.result_message_id.as_deref(), Some("native42"));
    assert_eq!(helper.result_preview.as_deref(), Some("Preserved evidence"));
    let exec = step(detail, "run:runH");
    assert!(is_helper_step_expired(&app, &detail.thread, exec));
    assert_eq!(
        step(detail, "helper_result:runH")
            .parent_executor_id
            .as_deref(),
        Some("runH")
    );
    inspect(&mut app, "run:runH");
    let screen = render(&mut app);
    shows(
        &screen,
        &[
            "HELPER MEMORY SESSION EXPIRED",
            "PRESERVED RESULT",
            "Preserved evidence",
        ],
    );
    assert!(!matches!(
        flow_composer_target(&app),
        ComposerTarget::DirectHelper { .. }
    ));
}

#[test]
fn chat_helper_labels_use_event_or_kind_not_report_id_prefixes() {
    let f = Fixture::new();
    let store = Store::open(&f.path).unwrap();
    store.set_setting("router_session", "root").unwrap();
    let router = |call: &str| {
        json!({"host_id":"host","host_incarnation":"inc","agent_id":"router",
            "session_id":"root","turn_id":"router-turn","call_id":call,"chat_source":true})
    };
    let user = "0123456789abcdef0123456789abcdef";
    store
        .submit_in_thread_reply(user, "Check the evidence", Some(THREAD), None)
        .unwrap();
    let inbox = store
        .claim_inbox(&router("claim"), "host", "inc", Some("researcher"), 16)
        .unwrap();
    let request = &inbox["items"][0];
    assert_eq!(request["id"], user);
    store
        .bind_intent_in_gate(
            "host",
            "inc",
            "root",
            "router-turn",
            "create-helper",
            "create",
            None,
            request["helper_alias"].as_str(),
            Some("researcher"),
        )
        .unwrap();
    let run = store
        .upsert_delegation_snapshot(&json!({
            "host_id":"host", "host_incarnation":"inc", "task_message_id":"msgH",
            "caller":{"agent_id":"router","session_id":"root"},
            "origin":{"turn_id":"router-turn","tool_call_id":"create-helper"},
            "target":{"agent_id":"researcher","session_id":"mem"},
            "revision":2, "accepted_at":request["created_at"],
            "execution":{"status":"completed","turn_id":"turnH"},
            "delivery":{"status":"accepted","message_id":"native42"}
        }))
        .unwrap()
        .unwrap();
    assert_eq!(run["kind"], "helper");
    let run_id = run["id"].as_str().unwrap();
    store
        .reply_chat(
            &router("ordinary"),
            user,
            "helper-misleading ordinary response",
            "answer",
            None,
            None,
            None,
            true,
        )
        .unwrap();
    let helper = store
        .project_native_result_event(
            run_id,
            Some("native42"),
            Some("Private result"),
            Some("router-turn"),
            false,
        )
        .unwrap()
        .unwrap();
    let worker = store
        .project_native_result_event("run1", Some("nativeA"), None, Some("router-turn"), false)
        .unwrap()
        .unwrap();
    let inbox = store
        .claim_inbox(&router("claim-results"), "host", "inc", None, 16)
        .unwrap();
    for (index, (event, kind, body)) in [
        (&helper, "helper_result", "Helper evidence"),
        (&worker, "worker_report", "Worker evidence"),
    ]
    .into_iter()
    .enumerate()
    {
        let claimed = &inbox["items"][index];
        assert_eq!(claimed["id"], event["id"]);
        assert_eq!(claimed["event_kind"], kind);
        assert_eq!(claimed["state"], "claimed");
        store
            .reply_chat(
                &router(kind),
                claimed["id"].as_str().unwrap(),
                body,
                "answer",
                claimed["task_id"].as_str(),
                claimed["report_id"].as_str(),
                None,
                true,
            )
            .unwrap();
    }
    let mut app = f.threads();
    key(&mut app, KeyCode::Char('0'));
    assert!(app.all_chat_selected);
    f.refresh(&mut app);
    let messages = app.snapshot.chat_messages.as_slice();
    let [_, _, _, ordinary, reply, worker] = messages else {
        panic!("unexpected public messages: {messages:?}");
    };
    assert_eq!(ordinary.event_kind, None);
    assert_eq!(ordinary.run_id, None);
    assert_eq!(reply.kind, "answer");
    assert_eq!(reply.reply_to.as_deref(), Some(user));
    assert_eq!(reply.run_id.as_deref(), Some(run_id));
    assert_eq!(reply.event_kind.as_deref(), Some("helper_result"));
    assert_eq!(reply.report_id, None);
    assert_eq!(worker.event_kind.as_deref(), Some("worker_report"));
    let screen = render(&mut app);
    assert!(!screen.contains("Private result"));
    let (ordinary, replies) = screen.split_once("Helper evidence").unwrap();
    shows(
        ordinary,
        &["helper-misleading ordinary response", "router ·"],
    );
    assert!(!ordinary.contains("router · helper (mem)"));
    let (helper, worker) = replies.split_once("Worker evidence").unwrap();
    shows(helper, &["router · helper (mem)"]);
    assert!(!helper.contains("router · worker report"));
    shows(worker, &["router · worker report"]);
    assert!(!worker.contains("router · helper (mem)"));
}

#[test]
fn inspector_anchors_and_paginates_two_settled_turns_of_one_worker() {
    let f = Fixture::new();
    f.settle_beta();
    let mut app = f.threads();
    let mut cache = TranscriptCache::default();
    let poll = |app: &mut UiApp, cache: &mut TranscriptCache| {
        let snap = load_snapshot_with_cache(&f.path, Some(&f.client), &app.current_query(), cache);
        deliver(app, snap);
    };
    inspect(&mut app, "run:run1");
    let first = inspector_session_target(&app.inspector.as_ref().unwrap().step).unwrap();
    assert_eq!(app.active_inspect_targets(), std::slice::from_ref(&first));
    poll(&mut app, &mut cache);
    poll(&mut app, &mut cache);
    assert_eq!(cache.len(), 1);
    assert_eq!(
        f.backend.take_calls(),
        [json!([
            "inspect", "worker", "fixed", null, "turn1", "run1", 40
        ])]
    );
    let screen = render(&mut app);
    shows(&screen, &["Alpha transcript", "[Load more history]"]);
    assert!(!screen.contains("Beta transcript"));
    key(&mut app, KeyCode::Home);
    key(&mut app, KeyCode::PageUp);
    key(&mut app, KeyCode::PageUp);
    let request = only_action(&mut app);
    assert!(
        matches!(&request, WorkerRequest::LoadOlderInspector {kind,session_id,cursor,..}
        if kind == &first.0 && session_id == &first.1 && cursor == "opaque-1")
    );
    let events = f.execute(&app, request);
    assert_eq!(
        f.backend.take_calls(),
        [json!([
            "inspect", "worker", "fixed", "opaque-1", null, null, 40
        ])]
    );
    for event in events {
        app.apply_worker_event(event);
    }
    assert!(app.has_loaded_older_inspector(&first.0, &first.1));
    let screen = render(&mut app);
    shows(&screen, &["No more history", "Alpha continuation"]);
    assert_eq!(screen.matches("Alpha transcript").count(), 1);
    assert!(screen.find("Alpha transcript").unwrap() < screen.find("Alpha continuation").unwrap());

    inspect(&mut app, "run:run2");
    let second = inspector_session_target(&app.inspector.as_ref().unwrap().step).unwrap();
    assert_ne!(first, second);
    assert!(!app.has_loaded_older_inspector(&second.0, &second.1));
    assert!(!render(&mut app).contains("Alpha transcript"));
    poll(&mut app, &mut cache);
    assert_eq!(cache.len(), 2);
    assert_eq!(
        f.backend.take_calls(),
        [json!([
            "inspect", "worker", "fixed", null, "turn2", "run2", 40
        ])]
    );
    let screen = render(&mut app);
    shows(&screen, &["Beta transcript"]);
    assert!(!screen.contains("Alpha transcript") && !screen.contains("Alpha continuation"));
    inspect(&mut app, "run:run1");
    poll(&mut app, &mut cache);
    let screen = render(&mut app);
    shows(&screen, &["Alpha transcript", "Alpha continuation"]);
    assert!(!screen.contains("Beta transcript"));
    assert_eq!(
        f.backend.take_calls(),
        [json!([
            "inspect", "worker", "fixed", null, "turn1", "run1", 40
        ])]
    );
}

#[test]
fn late_page_and_stale_snapshot_do_not_replace_the_new_inspector() {
    let f = Fixture::new();
    f.settle_beta();
    let mut app = f.threads();
    inspect(&mut app, "run:run1");
    f.refresh(&mut app);
    let stale = app.snapshot.clone();
    let first = inspector_session_target(&app.inspector.as_ref().unwrap().step).unwrap();
    key(&mut app, KeyCode::PageUp);
    let request = only_action(&mut app);
    let delayed = f.execute(&app, request);
    assert!(matches!(
        delayed.as_slice(),
        [WorkerEvent::OlderInspectorLoaded { result: Ok(_), .. }]
    ));
    inspect(&mut app, "run:run2");
    f.refresh(&mut app);
    assert!(stale.query_gen < app.current_query().query_gen);
    assert!(!app.apply_worker_event_dirty(WorkerEvent::Snapshot(Box::new(stale))));
    for event in delayed {
        app.apply_worker_event(event);
    }
    assert!(!app.has_loaded_older_inspector(&first.0, &first.1));
    let screen = render(&mut app);
    shows(&screen, &["Beta transcript"]);
    assert!(!screen.contains("Alpha continuation") && !screen.contains("Alpha transcript"));
    assert!(!app.inspector_loading_older);
}

#[test]
fn active_turn_is_polled_until_settled_then_reused_until_offline() {
    let f = Fixture::new();
    let mut app = f.threads();
    inspect(&mut app, "run:run2");
    let query = app.current_query();
    let mut cache = TranscriptCache::default();
    let call = json!(["inspect", "worker", "fixed", null, "turn2", "run2", 40]);
    for _ in 0..2 {
        let snap = load_snapshot_with_cache(&f.path, Some(&f.client), &query, &mut cache);
        deliver(&mut app, snap);
        assert!(cache.is_empty());
        assert_eq!(f.backend.take_calls(), std::slice::from_ref(&call));
    }
    f.settle_beta();
    for _ in 0..2 {
        let snap = load_snapshot_with_cache(&f.path, Some(&f.client), &query, &mut cache);
        deliver(&mut app, snap);
        assert_eq!(cache.len(), 1);
    }
    assert_eq!(f.backend.take_calls(), [call]);
    shows(&render(&mut app), &["Beta transcript"]);
    let disconnected = load_snapshot_with_cache(&f.path, None, &query, &mut cache);
    assert!(disconnected.ledger_ok && !disconnected.router_status.connected);
    assert!(cache.is_empty() && disconnected.session_transcripts.is_empty());
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(disconnected)));
    let screen = render(&mut app);
    shows(
        &screen,
        &["Live transcript unavailable while Router IPC is offline"],
    );
    assert!(!screen.contains("Beta transcript"));
}

#[test]
fn structured_user_sources_render_sender_relation_and_unmodified_bodies() {
    let f = Fixture::new();
    let mut app = f.threads();
    inspect(&mut app, "run:run1");
    let target = inspector_session_target(&app.inspector.as_ref().unwrap().step).unwrap();
    let cases = [
        ("parent", "task", "Router", "Delegation"),
        ("parent", "delegation", "Lead", "Delegation"),
        ("child", "result", "Scout", "Result"),
        ("parent", "message", "Chief", "Parent message"),
        ("child", "message", "Junior", "Child message"),
        ("peer", "message", "Reviewer", "Peer"),
    ];
    let mut items: Vec<_> = cases
        .iter()
        .map(|(relation, kind, name, _)| {
            json!({
                "kind":"user", "source":"agent", "text":format!("Superagent helper {name} body"),
                "source_detail":{"agent_name":name,"relation":relation,"message_kind":kind}
            })
        })
        .collect();
    items.extend([
        json!({"kind":"user","source":"automation","automation_id":"audit","text":"Scheduled check"}),
        json!({"kind":"user","source":"user","text":"Superagent assignment. Plain text"}),
        json!({"kind":"user","text":"Superagent helper literal text"}),
        json!({"kind":"assistant","text":"Superagent assignment. Assistant body"}),
    ]);
    let tr = SessionTranscript::from_ipc_value(&target.0, &target.1, &json!({"items":items}));
    for (idx, (relation, kind, name, _)) in cases.iter().enumerate() {
        let StreamItemKind::User {
            agent_sender_name,
            agent_relation,
            agent_message_kind,
            ..
        } = &tr.items[idx].kind
        else {
            panic!("missing agent user entry")
        };
        assert_eq!(agent_sender_name.as_deref(), Some(*name));
        assert_eq!(agent_relation.as_deref(), Some(*relation));
        assert_eq!(agent_message_kind.as_deref(), Some(*kind));
    }
    app.snapshot.session_transcripts.insert(target, tr);
    let screen = render(&mut app);
    for (_, _, name, label) in cases {
        shows(
            &screen,
            &[&format!(
                "← {label} from {name} · Superagent helper {name} body"
            )],
        );
    }
    shows(
        &screen,
        &[
            "← From [auto:audit] · Scheduled check",
            "Superagent assignment. Plain text",
            "Superagent helper literal text",
            "Superagent assignment. Assistant body",
        ],
    );
    assert_eq!(screen.matches("[auto:").count(), 1);
}

#[test]
fn flow_cache_tracks_run_delivery_and_helper_execution_without_revision_shortcuts() {
    let f = Fixture::new();
    f.seed(HELPER);
    f.settle_beta();
    let mut app = f.threads();
    app.process_pane_mode = ProcessPaneMode::Expanded;
    render(&mut app);
    let counts = (app.results_doc_rebuilds, app.process_doc_rebuilds);
    assert!(app.has_results_doc_cache() && app.has_process_doc_cache());
    render(&mut app);
    assert_eq!((app.results_doc_rebuilds, app.process_doc_rebuilds), counts);

    // Hold snapshot_rev, geometry, wall time, overlays, and all other fields
    // constant. Each change must invalidate both the equality and hash paths.
    for field in [
        "run_id",
        "session_id",
        "delivery_status",
        "helper_run_id",
        "helper_delivery",
        "execution_status",
    ] {
        let mut next = app.snapshot.clone();
        let detail = Arc::make_mut(next.selected_thread_detail.as_mut().unwrap());
        let exec = detail.runs[1]
            .steps
            .iter_mut()
            .find(|s| s.id == "run:runH")
            .unwrap();
        match field {
            "run_id" => exec.run_id = Some("new-run".into()),
            "session_id" => exec.session_id = Some("new-session".into()),
            "delivery_status" => exec.delivery_status = Some("failed".into()),
            "helper_run_id" => detail.helpers[0].run_id = Some("new-run".into()),
            "helper_delivery" => detail.helpers[0].delivery_status = Some("failed".into()),
            "execution_status" => detail.helpers[0].execution_status = Some("not_executed".into()),
            _ => unreachable!(),
        }
        assert!(!next.logical_eq(&app.snapshot), "{field}");
        let before = (app.results_doc_rebuilds, app.process_doc_rebuilds);
        app.snapshot = next;
        let screen = render(&mut app);
        assert_eq!(app.results_doc_rebuilds, before.0 + 1, "{field}");
        assert_eq!(app.process_doc_rebuilds, before.1 + 1, "{field}");
        if field == "delivery_status" {
            shows(row(&screen, "Execute", "Scout"), &["delivery failed"]);
        }
    }
}

#[test]
fn helper_delivery_transition_updates_an_open_inspector_on_the_next_snapshot() {
    let f = Fixture::new();
    f.seed(HELPER);
    f.seed("UPDATE delegation_runs SET delivery_status='pending' WHERE id='runH';");
    let mut app = f.threads();
    inspect(&mut app, "run:runH");
    shows(&render(&mut app), &["delivery pending"]);
    let rev = app.snapshot.snapshot_rev;
    f.seed("UPDATE delegation_runs SET delivery_status='accepted' WHERE id='runH';");
    f.refresh(&mut app);
    assert!(app.snapshot.snapshot_rev > rev);
    let screen = render(&mut app);
    shows(&screen, &["Scout transcript"]);
    assert!(!screen.contains("delivery pending"));
    assert_eq!(app.inspector.as_ref().unwrap().step.status, "done");
}

fn worker_draft(assignment: &str, session: &str) -> DraftTargetKey {
    DraftTargetKey::DirectWorker {
        assignment_id: assignment.into(),
        session_id: Some(session.into()),
    }
}

#[test]
fn direct_drafts_follow_both_assignment_and_session_across_rebinding_and_rotation() {
    let f = Fixture::new();
    let mut app = f.threads();
    inspect(&mut app, "run:run2");
    assert_eq!(
        app.current_draft_target_key(),
        worker_draft("bindB", "fixed")
    );
    app.handle_event(Event::Paste("private beta draft".into()));
    app.close_inspector();
    assert!(app.composer.is_empty());
    inspect(&mut app, "run:run2");
    assert_eq!(app.composer.text(), "private beta draft");

    // Reuse the same Host session for the next task, keeping Beta inspectable.
    f.settle_beta();
    f.seed(
        r#"
        UPDATE tasks SET status='cancelled' WHERE id='beta';
        UPDATE assignments SET status='ended',ended_at=261 WHERE id='bindB';
        INSERT INTO tasks(id,title,scope,goal,acceptance,status,revision,created_at,updated_at)
        VALUES ('gamma','Task Gamma','atlas','Check','[]','in_progress',1,270,275);
        INSERT INTO task_chat_sources(task_id,message_id) VALUES ('gamma','req2');
        INSERT INTO assignments(id,task_id,worker_session_id,host_session_id,worker_profile,
                                source_user_message_id,status,created_at,updated_at)
        VALUES ('bindC','gamma','slot','fixed','builder','req2','active',271,275);
        INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
            router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
            kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
            execution_status,execution_turn_id,delivery_status,accepted_at,settled_at,updated_at)
        VALUES ('run3','host','inc','msg3','router','root','route2','call3','builder','fixed',
                'worker','bindC','gamma','req2',1,1,'completed','turn3','accepted',272,275,275);
    "#,
    );
    f.refresh(&mut app);
    assert!(app.composer.is_empty());
    inspect(&mut app, "run:run3");
    assert_eq!(
        app.current_draft_target_key(),
        worker_draft("bindC", "fixed")
    );
    assert!(app.composer.is_empty());
    app.handle_event(Event::Paste("pre-rotation draft".into()));
    // Deliberately hold the assignment constant while changing the session:
    // an assignment-only draft key would pass the previous check.
    f.seed(r#"
        UPDATE worker_sessions SET session_id='replacement',binding_revision=binding_revision+1 WHERE id='slot';
        UPDATE assignments SET host_session_id='replacement' WHERE id='bindC';
        INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
            router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
            kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
            execution_status,execution_turn_id,delivery_status,accepted_at,updated_at)
        SELECT 'run4',host_id,host_incarnation,'msg4',router_agent_id,router_session_id,
            router_turn_id,'call4',target_agent_id,'replacement',kind,assignment_id,task_id,
            source_user_message_id,task_revision,2,'running','turn4','not_applicable',280,281
        FROM delegation_runs WHERE id='run3';
    "#);
    f.backend.status.lock().unwrap()["sessions"]["replacement"] =
        json!({"host_status":"running","active_turn_id":"turn4","direct_chat_capable":true});
    f.refresh(&mut app);
    assert!(app.composer.is_empty());
    inspect(&mut app, "run:run4");
    assert_eq!(
        app.current_draft_target_key(),
        worker_draft("bindC", "replacement")
    );
    assert!(app.composer.is_empty());
    assert!(!render(&mut app).contains("pre-rotation draft"));
    key(&mut app, KeyCode::Enter);
    assert!(actions(&mut app).is_empty());
}

#[test]
fn direct_ipc_pins_the_visible_worker_or_registered_native_helper() {
    let f = Fixture::new();
    f.seed(HELPER);
    f.backend.status.lock().unwrap()["sessions"]["mem"] = json!({
        "lifecycle":"open", "host_status":"idle", "direct_chat_capable":true
    });
    let mut app = f.threads();
    for (id, kind, sid, binding) in [
        ("run:run2", "worker", "fixed", Some("bindB")),
        ("run:runH", "helper", "mem", None),
    ] {
        inspect(&mut app, id);
        let expected = binding.map_or_else(
            || DraftTargetKey::DirectHelper(sid.into()),
            |a| worker_draft(a, sid),
        );
        assert_eq!(app.current_draft_target_key(), expected);
        submit(&mut app, "direct follow-up");
        let request = only_action(&mut app);
        let WorkerRequest::SendAgent {
            message_id,
            thread_id,
            expected_assignment_id,
            ..
        } = &request
        else {
            panic!("{request:?}")
        };
        assert_eq!(thread_id.as_deref(), Some(THREAD));
        assert_eq!(expected_assignment_id.as_deref(), binding);
        assert!(!message_id.is_empty());
        let expected = json!([
            "send",
            kind,
            sid,
            message_id,
            "direct follow-up",
            THREAD,
            binding
        ]);
        let events = f.execute(&app, request);
        assert!(
            matches!(&events[0], WorkerEvent::SendResult {result: Ok(ack), ..}
            if ack.delivery == "accepted" && ack.session_id.as_deref() == Some(sid)),
            "{events:?}"
        );
        let calls = f.backend.take_calls();
        assert_eq!(calls[0], expected);
        assert_eq!(calls.iter().filter(|c| c[0] == "send").count(), 1);
        for event in events {
            app.apply_worker_event(event);
        }
        app.close_inspector();
    }
}

#[test]
fn unconfirmed_direct_requires_the_same_thread_session_and_assignment_to_reconcile() {
    let f = Fixture::new();
    let mut app = f.threads();
    inspect(&mut app, "run:run2");
    submit(&mut app, "verify receipt");
    let request = only_action(&mut app);
    let WorkerRequest::SendAgent { message_id, .. } = &request else {
        panic!("{request:?}")
    };
    let id = message_id.clone();
    *f.backend.next_receipt.lock().unwrap() = Some(json!({
        "delivery":"accepted", "message_id":id, "session_id":"wrong-session"
    }));
    for event in f.execute(&app, request) {
        app.apply_worker_event(event);
    }
    assert_eq!(
        app.current_query().unconfirmed_direct_ids,
        std::slice::from_ref(&id)
    );
    assert_eq!(
        app.local_unconfirmed[0].origin_draft_key,
        worker_draft("bindB", "fixed")
    );
    shows(&render(&mut app), &["Unconfirmed (not resent)"]);

    let store = Store::open(&f.path).unwrap();
    store
        .record_direct_message(
            &id,
            "worker",
            "fixed",
            "fixed",
            Some(THREAD),
            Some("req2"),
            Some("bindB"),
            "follow_up",
            "verify receipt",
            "accepted",
            Some("host-id"),
            None,
        )
        .unwrap();
    let correct = load_snapshot(&f.path, Some(&f.client), &app.current_query());
    assert_eq!(correct.direct_receipts.len(), 1);
    for field in ["assignment", "session", "thread"] {
        let mut other = correct.clone();
        let receipt = &mut other.direct_receipts[0];
        match field {
            "assignment" => receipt.assignment_id_at_send = Some("bindA".into()),
            "session" => receipt.session_id = Some("replacement".into()),
            "thread" => receipt.source_thread_id = Some("project:other".into()),
            _ => unreachable!(),
        }
        deliver(&mut app, other);
        assert_eq!(app.local_unconfirmed.len(), 1, "{field}");
    }
    deliver(&mut app, correct);
    assert!(app.local_unconfirmed.is_empty());
    assert!(actions(&mut app).is_empty());
    assert_eq!(
        f.backend
            .take_calls()
            .iter()
            .filter(|c| c[0] == "send")
            .count(),
        1
    );
}

#[test]
fn no_standalone_helper_command_or_unregistered_direct_target() {
    let f = Fixture::new();
    let mut app = f.threads();
    assert!(!SLASH_COMMANDS.iter().any(|s| s.name.contains("helper")));
    submit(&mut app, "/helper invent-session");
    shows(&render(&mut app), &["Unknown command", "/helper"]);
    assert!(actions(&mut app).is_empty());
    assert!(f.backend.take_calls().is_empty());

    let mut fake = step(app.explicit_selected_thread_detail().unwrap(), "run:run2").clone();
    fake.target_kind = "helper".into();
    app.open_inspector(THREAD.into(), 2, fake);
    assert!(!matches!(
        flow_composer_target(&app),
        ComposerTarget::DirectHelper { .. }
    ));
}

#[test]
fn worker_direct_missing_binding_or_thread_never_reaches_ipc() {
    let f = Fixture::new();
    let app = f.threads();
    for (thread, assignment) in [(None, Some("bindB")), (Some(THREAD), None)] {
        let events = f.execute(
            &app,
            WorkerRequest::SendAgent {
                target_kind: "worker".into(),
                target_id: "fixed".into(),
                message_id: "direct-id".into(),
                text: "unsafe to route".into(),
                thread_id: thread.map(str::to_owned),
                expected_assignment_id: assignment.map(str::to_owned),
            },
        );
        assert!(matches!(
            events.as_slice(),
            [WorkerEvent::SendResult { result: Err(_), .. }]
        ));
    }
    assert!(f.backend.take_calls().is_empty());
}

#[test]
fn cancel_inspected_execute_carries_run_and_turn_and_rejects_historical_selection() {
    let f = Fixture::new();
    let mut old = f.threads();
    inspect(&mut old, "run:run1");
    submit(&mut old, "/cancel run");
    assert!(actions(&mut old).is_empty());
    shows(&render(&mut old), &["Inspected Execute is not running"]);
    let mut app = f.threads();
    inspect(&mut app, "run:run2");
    submit(&mut app, "/cancel run");
    let request = only_action(&mut app);
    assert!(matches!(&request, WorkerRequest::CancelTarget {
        target_kind, target_id, expected_revision:None, run_id:Some(run), expected_turn_id:Some(turn), reason:None
    } if target_kind == "worker" && target_id == "fixed" && run == "run2" && turn == "turn2"));
    let events = f.execute(&app, request);
    assert_eq!(
        f.backend.take_calls()[0],
        json!(["cancel", "worker", "fixed", null, "run2", "turn2", null])
    );
    for event in events {
        app.apply_worker_event(event);
    }
    shows(&render(&mut app), &["Cancel requested for session"]);
}

#[test]
fn cancelling_task_distinguishes_local_success_from_host_queue_without_a_turn() {
    let f = Fixture::new();
    for (outcome, level, text) in [
        ("not_required", ToastLevel::Success, "Cancelled task #beta"),
        (
            "pending_queued_no_turn",
            ToastLevel::Warning,
            "cancelled in ledger; Host cancel: pending_queued_no_turn",
        ),
    ] {
        let mut app = f.threads();
        *f.backend.task_cancel.lock().unwrap() =
            json!({"cancelled_locally":true,"host_cancel":outcome});
        submit(&mut app, "/cancel #beta superseded");
        let request = only_action(&mut app);
        assert!(matches!(&request, WorkerRequest::CancelTarget {
            target_kind, target_id, expected_revision:Some(7), run_id:None, expected_turn_id:None, reason:Some(reason)
        } if target_kind == "task" && target_id == "beta" && reason == "superseded"));
        for event in f.execute(&app, request) {
            app.apply_worker_event(event);
        }
        assert_eq!(
            f.backend.take_calls(),
            [json!([
                "cancel",
                "task",
                "beta",
                7,
                null,
                null,
                "superseded"
            ])]
        );
        assert_eq!(app.toast.as_ref().unwrap().level, level);
        let screen = render(&mut app);
        shows(&screen, &[text]);
        assert!(!screen.contains("Cancelled active Host turn"));
    }
}

#[test]
fn rotate_session_checks_expected_host_identity_and_rejects_unknown_targets() {
    let f = Fixture::new();
    f.settle_beta();
    let mut app = f.threads();
    for (arg, kind, target, expected) in [
        ("bindB", "worker", "bindB", "fixed"),
        ("router", "router", "", "root"),
    ] {
        submit(&mut app, &format!("/rotate-session {arg}"));
        let request = only_action(&mut app);
        assert!(matches!(&request, WorkerRequest::RotateSession {
            target_kind, target_id, expected_session_id:Some(sid)
        } if target_kind == kind && target_id == target && sid == expected));
        for event in f.execute(&app, request) {
            app.apply_worker_event(event);
        }
        assert_eq!(
            f.backend.take_calls(),
            [json!(["rotate", kind, target, expected])]
        );
        shows(&render(&mut app), &[&format!("Rotated {kind} session")]);
    }
    submit(&mut app, "/rotate-session nonexistent");
    assert!(actions(&mut app).is_empty());
    shows(&render(&mut app), &["Worker binding unavailable"]);
}

#[test]
fn peer_steer_interleaves_chronologically_and_hides_unattached_peers_from_run_root() {
    let f = Fixture::new();
    f.seed(REVIEWER);
    // Add a teammate with an active assignment in the project but NO Execute in req2.
    f.seed(
        r#"
        INSERT INTO tasks(id,title,scope,goal,acceptance,status,revision,created_at,updated_at)
        VALUES ('gamma','Task Gamma','atlas','Assist','[]','in_progress',1,205,205);
        INSERT INTO task_chat_sources(task_id,message_id) VALUES ('gamma','req2');
        INSERT INTO worker_sessions(id,host_id,project_scope,worker_key,worker_profile,
                                    session_id,lifecycle,created_at,updated_at)
        VALUES ('helper-slot','host','atlas','assist','builder','gamma-sid','ready',206,206);
        INSERT INTO assignments(id,task_id,worker_session_id,host_session_id,worker_profile,
                                source_user_message_id,status,created_at,updated_at)
        VALUES ('bindG','gamma','helper-slot','gamma-sid','builder','req1','active',207,207);
        "#,
    );
    let store = Store::open(&f.path).unwrap();
    // 1) Outgoing steer from run2 -> audit (placed BEFORE readyB report at 225).
    store
        .record_peer_gated(
            "atlas",
            Some("req2"),
            Some("run2"),
            "bindB",
            "beta",
            "fixed",
            "bindR",
            "audit",
            "review-sid",
            "fixed",
            "turn2",
            "steer-out",
            "steer",
            None,
            "steer-before-report",
        )
        .unwrap();
    assert!(
        store
            .confirm_peer_tool_result("fixed", "turn2", "steer-out", Some("m-out"), true)
            .unwrap()
    );
    assert!(
        store
            .confirm_peer_message_bound("review-sid", "m-out", "turnR", Some(3), 221)
            .unwrap()
    );
    // 2) Incoming steer from runR -> beta/run2 (placed AFTER readyB report at 225).
    store
        .record_peer_gated(
            "atlas",
            Some("req2"),
            Some("runR"),
            "bindR",
            "audit",
            "review-sid",
            "bindB",
            "beta",
            "fixed",
            "review-sid",
            "turnR",
            "steer-in",
            "steer",
            None,
            "steer-after-report",
        )
        .unwrap();
    assert!(
        store
            .confirm_peer_tool_result("review-sid", "turnR", "steer-in", Some("m-in"), true)
            .unwrap()
    );
    assert!(
        store
            .confirm_peer_message_bound("fixed", "m-in", "turn2", Some(4), 230)
            .unwrap()
    );
    // 3) Outgoing steer from run2 -> gamma (no Execute in req2; bound to standalone peer turn).
    store
        .record_peer_gated(
            "atlas",
            Some("req2"),
            Some("run2"),
            "bindB",
            "beta",
            "fixed",
            "bindG",
            "gamma",
            "gamma-sid",
            "fixed",
            "turn2",
            "steer-orphan",
            "steer",
            None,
            "steer-to-no-exec",
        )
        .unwrap();
    assert!(
        store
            .confirm_peer_tool_result("fixed", "turn2", "steer-orphan", Some("m-orphan"), true)
            .unwrap()
    );
    assert!(
        store
            .confirm_peer_message_bound("gamma-sid", "m-orphan", "gamma-peer-turn", Some(5), 240)
            .unwrap()
    );
    f.seed(
        r#"
        UPDATE peer_observations SET created_at = 220 WHERE call_id = 'steer-out';
        UPDATE peer_observations SET created_at = 228 WHERE call_id = 'steer-in';
        UPDATE peer_observations SET created_at = 235 WHERE call_id = 'steer-orphan';
        "#,
    );
    let mut app = f.threads();
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.process_fold_mode = ProcessFoldMode::ExpandedAll;
    let screen = render(&mut app);

    // Attached peers: 3 under run2 (out audit, in audit, out gamma) + 2 under runR = 5 attached;
    // gamma's incoming peer has no Execute in req2, so it is NOT rendered outside Run and NOT counted in [Peers (N)].
    shows(&screen, &["[Peers (5)]"]);
    let (_, process) = screen.split_once("[Peers (5)]").unwrap();
    shows(
        row(process, "↗ to", "steer-before-report"),
        &["✓ ↗ to", "(steer)"],
    );
    shows(
        row(process, "↙ from", "steer-after-report"),
        &["✓ ↙ from", "(steer)"],
    );
    shows(
        row(process, "↗ to", "steer-to-no-exec"),
        &["✓ ↗ to", "(steer)"],
    );
    assert!(
        !process
            .lines()
            .any(|line| line.contains("↙ from") && line.contains("steer-to-no-exec")),
        "unattached peer receipt must not render outside Execute:\n{screen}"
    );
    assert!(
        app.flow_nodes
            .iter()
            .filter(|node| {
                node.step_id
                    .as_deref()
                    .is_some_and(|id| id.starts_with("peer"))
            })
            .all(|node| node.exec_step_id.is_some())
    );
    // Chronological interleaving under run2: steer-out (220) < readyB report (225) < steer-in (230) < steer-orphan (235).
    let p_out = process.find("steer-before-report").unwrap();
    let p_rep = process.find("Build checked").unwrap();
    let p_in = process.find("steer-after-report").unwrap();
    let p_orphan = process.find("steer-to-no-exec").unwrap();
    assert!(p_out < p_rep && p_rep < p_in && p_in < p_orphan);

    // Adding gamma's first Execute in req2 later (t=260 > peer bound_at=240) must NOT
    // retroactively attach the earlier standalone peer, render it outside Run, or count it.
    f.seed(
        r#"
        INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
            router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
            kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
            execution_status,execution_turn_id,delivery_status,accepted_at,started_at,settled_at,updated_at)
        VALUES ('runG','host','inc','msgG','router','root','route2','callG','builder','gamma-sid',
                'worker','bindG','gamma','req2',1,1,'completed','turnG','accepted',260,261,270,270);
        "#,
    );
    f.refresh(&mut app);
    let detail = app.explicit_selected_thread_detail().unwrap();
    let early_peer = detail.runs[1]
        .steps
        .iter()
        .find(|s| {
            s.stage == StepStage::Peer
                && s.direction.as_deref() == Some("in")
                && s.summary == "steer-to-no-exec"
        })
        .unwrap();
    assert_eq!(early_peer.run_id, None);
    assert_eq!(early_peer.parent_executor_id, None);

    let after = render(&mut app);
    shows(&after, &["[Peers (5)]"]);
    let (_, process_after) = after.split_once("[Peers (5)]").unwrap();
    assert!(
        !process_after
            .lines()
            .any(|line| line.contains("↙ from") && line.contains("steer-to-no-exec")),
        "pre-execute standalone peer must not attach to future Execute or render outside Run:\n{after}"
    );
    assert!(
        app.flow_nodes
            .iter()
            .filter(|node| {
                node.step_id
                    .as_deref()
                    .is_some_and(|id| id.starts_with("peer"))
            })
            .all(|node| node.exec_step_id.is_some())
    );
}

#[test]
fn historical_paused_execute_is_resolved_when_superseded_by_new_wave_or_completion() {
    let f = Fixture::new();
    f.seed(
        r#"
        UPDATE delegation_runs
        SET execution_status = 'completed', delivery_status = 'accepted', settled_at = 225, updated_at = 225
        WHERE id = 'run2';
        INSERT INTO reports(id,run_id,assignment_id,task_id,session_id,turn_id,call_id,kind,
                            summary,task_revision,source_user_message_id,created_at)
        VALUES ('pauseB','run2','bindB','beta','fixed','turn2','pause-call','paused','Need credentials',7,'req2',224);
        INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,
            router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,
            kind,assignment_id,task_id,source_user_message_id,task_revision,dispatch_seq,
            execution_status,execution_turn_id,delivery_status,accepted_at,started_at,settled_at,updated_at)
        VALUES ('run2b','host','inc','msg2b','router','root','route2','call2b','builder','fixed',
                'worker','bindB','beta','req2',8,2,'completed','turn2b','accepted',240,241,260,260);
        INSERT INTO reports(id,run_id,assignment_id,task_id,session_id,turn_id,call_id,kind,
                            summary,task_revision,source_user_message_id,created_at)
        VALUES ('readyB2','run2b','bindB','beta','fixed','turn2b','ready-call','ready','Build finished',8,'req2',255);
        UPDATE tasks
        SET status = 'done', revision = 8, accepted_assignment_id = 'bindB', accepted_report_id = 'readyB2', updated_at = 260
        WHERE id = 'beta';
        "#,
    );
    f.backend.status.lock().unwrap()["sessions"]["fixed"] =
        json!({"host_status":"idle","session_live":true,"direct_chat_capable":true});
    let mut app = f.threads();
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.process_fold_mode = ProcessFoldMode::ExpandedAll;
    let detail = app.explicit_selected_thread_detail().unwrap();
    let run = &detail.runs[1];
    assert_eq!(run.request_id, "req2");
    assert_ne!(run.status, "paused");
    assert_eq!(run.rollup.paused, 0);
    let old_exec = step(detail, "run:run2");
    assert_eq!(old_exec.status, "done");
    assert!(old_exec.resolved);
    assert_eq!(old_exec.badge.as_deref(), Some("resolved"));

    let screen = render(&mut app);
    let (_, process) = screen.split_once("[All]").unwrap();
    let run_hdr = row(process, "Run #2", "2 done");
    assert!(
        !run_hdr.contains("paused"),
        "Run header should not be paused:\n{screen}"
    );
    let exec_rows: Vec<&str> = process
        .lines()
        .filter(|line| line.contains("Execute") && line.contains("Task Beta"))
        .collect();
    assert_eq!(exec_rows.len(), 2, "expected both waves:\n{screen}");
    for exec_line in exec_rows {
        assert!(
            !exec_line.contains("paused"),
            "Execute row should not show paused:\n{exec_line}"
        );
        assert!(
            exec_line.contains("done") || exec_line.contains("resolved"),
            "Execute row should show done/resolved:\n{exec_line}"
        );
    }
    shows(
        row(process, "Report", "Need credentials"),
        &["paused → resolved"],
    );
}
