//! End-to-end V8 UI rendering and interaction regression tests using `TestBackend`,
//! real temporary SQLite (`Store` / `ReadOnlyLedger`), and real `ChatIpcServer` /
//! `ChatClient` (zero TTY required).

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use jiff::tz::TimeZone;
use minicore_ext_superagent::ipc::{ChatClient, ChatIpcBackend, ChatIpcServer};
use minicore_ext_superagent::recall::Recall;
use minicore_ext_superagent::store::{
    ReadOnlyLedger, StepStage, Store, ThreadKind, WorkflowStepRow,
};
use minicore_ext_superagent::ui::{
    BoardFocus, ComposerTarget, DataWorker, DetailActionKind, FlowFocus, FlowItemKey, HitTarget,
    RefreshQuery, SPINNER_FRAMES, SendFailureKind, ShutdownReport, ThemeBundle, ThreadFilterTab,
    UiApp, UiMode, WorkerEvent, WorkerRequest, build_list_entries, build_working_spans,
    classify_send_error, clean_tool_summary, execute_request, flow_composer_target,
    format_live_activity_label, is_helper_step_expired, is_session_busy, load_snapshot,
    split_scoped_message, strip_delegation_xml,
};
use minicore_ui_kit::theme::{Palette, SurfaceTheme, ThemeKind};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::style::Color;
use serde_json::{Value, json};
use tempfile::tempdir;

const U1: &str = "0123456789abcdef0123456789abcdef";
const U2: &str = "abcdef0123456789abcdef0123456789";
const U3: &str = "11223344556677889900aabbccddeeff";

fn router_ctx(call: &str) -> Value {
    router_ctx_turn("turn-1", call)
}

fn router_ctx_turn(turn_id: &str, call: &str) -> Value {
    json!({
        "host_id": "host",
        "host_incarnation": "inc",
        "agent_id": "router-agent",
        "session_id": "router",
        "turn_id": turn_id,
        "call_id": call
    })
}

#[derive(Default)]
struct TestIpcState {
    sent_agents: Vec<(String, String, String, String)>,
    inspected_calls: Vec<(String, String)>,
    worker_items: Vec<Value>,
    helper_items: Vec<Value>,
    router_items: Vec<Value>,
    helper_items_by_sid: HashMap<String, Vec<Value>>,
    helper_errors_by_sid: HashMap<String, String>,
    helper_automation: bool,
    status_workers: Vec<Value>,
    status_helpers: Vec<Value>,
    next_send_error: Option<String>,
    send_entered: Option<Arc<AtomicBool>>,
    send_delay_release: Option<Arc<AtomicBool>>,
    send_finished: Option<Arc<AtomicBool>>,
    router_state: Option<String>,
    router_live_activity: Option<String>,
    router_turn_started_at: Option<i64>,
    router_tool_count: Option<i64>,
    router_model: String,
    router_reasoning: String,
    router_used_tokens: u64,
    router_window_tokens: u64,
    worker_inspect_override: Option<Value>,
    helper_inspect_override: Option<Value>,
    router_inspect_override: Option<Value>,
}

struct TestBackendIpc {
    store: Store,
    db_path: PathBuf,
    state: Mutex<TestIpcState>,
}

impl TestBackendIpc {
    fn new(store: Store, db_path: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            store,
            db_path,
            state: Mutex::new(TestIpcState {
                helper_automation: true,
                router_model: "gpt-5.4".to_owned(),
                router_reasoning: "high".to_owned(),
                router_used_tokens: 32000,
                router_window_tokens: 128000,
                ..TestIpcState::default()
            }),
        })
    }
}

impl ChatIpcBackend for TestBackendIpc {
    fn status_extra(&self) -> Value {
        let st = self.state.lock().unwrap();
        json!({
            "router_state": st.router_state.as_deref().unwrap_or("idle"),
            "router_live_activity": st.router_live_activity,
            "router_turn_started_at": st.router_turn_started_at,
            "router_tool_count": st.router_tool_count,
            "scheduler_alive": true,
            "scheduler_ready": true,
            "helper_automation": st.helper_automation,
            "helper_agent_id": "helper-agent",
            "router_info": {
                "session_id": "router",
                "agent_id": "router-agent",
                "model": st.router_model,
                "reasoning": st.router_reasoning
            },
            "router_context": {
                "model": st.router_model,
                "reasoning": st.router_reasoning,
                "used_tokens": st.router_used_tokens,
                "window_tokens": st.router_window_tokens,
                "input_tokens": 12000,
                "output_tokens": 2400,
                "cache_read_tokens": 8000
            },
            "workers": st.status_workers,
            "recent_workers": [],
            "helpers": st.status_helpers,
        })
    }

    fn wake(&self) {}

    fn search_public(&self, query: &str, limit: usize) -> Result<Value, String> {
        Recall::open(&self.db_path)?.search_public(&self.store, query, limit)
    }

    fn inspect_session(
        &self,
        kind: &str,
        session_id: &str,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> Result<Value, String> {
        let mut st = self.state.lock().unwrap();
        st.inspected_calls
            .push((kind.to_owned(), session_id.to_owned()));
        if kind == "router" {
            if let Some(mut over) = st.router_inspect_override.clone() {
                over["kind"] = json!(kind);
                over["session_id"] = json!(session_id);
                return Ok(over);
            }
            return Ok(json!({
                "kind": "router",
                "session_id": session_id,
                "host_status": "idle",
                "context": {
                    "model": st.router_model,
                    "reasoning": st.router_reasoning,
                    "used_tokens": st.router_used_tokens,
                    "window_tokens": st.router_window_tokens,
                },
                "items": st.router_items.clone(),
            }));
        }
        if kind == "worker"
            && let Some(mut over) = st.worker_inspect_override.clone()
        {
            over["kind"] = json!(kind);
            over["session_id"] = json!(session_id);
            return Ok(over);
        }
        if kind == "helper" {
            if let Some(err) = st.helper_errors_by_sid.get(session_id) {
                return Err(err.clone());
            }
            if let Some(mut over) = st.helper_inspect_override.clone() {
                over["kind"] = json!(kind);
                over["session_id"] = json!(session_id);
                return Ok(over);
            }
            let items = st
                .helper_items_by_sid
                .get(session_id)
                .cloned()
                .unwrap_or_else(|| st.helper_items.clone());
            return Ok(json!({
                "kind": "helper",
                "session_id": session_id,
                "host_status": "idle",
                "direct_chat_capable": true,
                "context": {
                    "model": "claude-sonnet-4",
                    "reasoning": "medium",
                    "used_tokens": 18000,
                    "window_tokens": 200000,
                },
                "items": items
            }));
        }
        Ok(json!({
            "kind": kind,
            "session_id": session_id,
            "host_status": "running",
            "live_activity": "Running cargo check",
            "direct_chat_capable": true,
            "context": {
                "model": "claude-sonnet-4",
                "reasoning": "medium",
                "used_tokens": 48000,
                "window_tokens": 200000,
                "input_tokens": 9000,
                "output_tokens": 1500,
                "reasoning_tokens": 600
            },
            "items": st.worker_items.clone()
        }))
    }

    fn send_agent(
        &self,
        target_kind: &str,
        target_id: &str,
        message_id: &str,
        text: &str,
    ) -> Result<Value, String> {
        struct SetFlagOnDrop(Option<Arc<AtomicBool>>);
        impl Drop for SetFlagOnDrop {
            fn drop(&mut self) {
                if let Some(flag) = &self.0 {
                    flag.store(true, Ordering::Release);
                }
            }
        }

        let (entered, delay_release, finished) = {
            let st = self.state.lock().unwrap();
            (
                st.send_entered.clone(),
                st.send_delay_release.clone(),
                st.send_finished.clone(),
            )
        };
        let _finish_guard = SetFlagOnDrop(finished);
        if let Some(flag) = entered {
            flag.store(true, Ordering::Release);
        }
        if let Some(release) = delay_release {
            let start = Instant::now();
            while !release.load(Ordering::Acquire) && start.elapsed() < Duration::from_millis(500) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        let mut st = self.state.lock().unwrap();
        if let Some(err) = st.next_send_error.take() {
            return Err(err);
        }
        st.sent_agents.push((
            target_kind.to_owned(),
            target_id.to_owned(),
            message_id.to_owned(),
            text.to_owned(),
        ));
        if target_kind == "worker" {
            st.worker_items.push(json!({
                "kind": "user",
                "source": "direct",
                "state": "queued_effect",
                "text": text,
                "timestamp": 1_700_000_200_000_i64
            }));
            Ok(json!({
                "delivery": "queued_effect",
                "state": "queued_effect",
                "message_id": message_id,
                "session_id": "worker-sess-1"
            }))
        } else {
            st.helper_items.push(json!({
                "kind": "user",
                "source": "direct",
                "state": "direct",
                "text": text,
                "timestamp": 1_700_000_250_000_i64
            }));
            Ok(json!({
                "delivery": "direct",
                "state": "direct",
                "message_id": message_id,
                "session_id": target_id
            }))
        }
    }
}

fn key(code: KeyCode) -> Event {
    Event::Key(KeyEvent::new(code, KeyModifiers::NONE))
}

fn key_mod(code: KeyCode, modifiers: KeyModifiers) -> Event {
    Event::Key(KeyEvent::new(code, modifiers))
}

fn type_str(app: &mut UiApp, text: &str) {
    for ch in text.chars() {
        app.handle_event(key(KeyCode::Char(ch)));
    }
}

fn click_at(app: &mut UiApp, col: u16, row: u16) {
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: col,
        row,
        modifiers: KeyModifiers::NONE,
    }));
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: col,
        row,
        modifiers: KeyModifiers::NONE,
    }));
}

fn render_lines(app: &mut UiApp, width: u16, height: u16) -> (Terminal<TestBackend>, Vec<String>) {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|f| {
            let _ = app.draw(f);
        })
        .unwrap();
    let buf = terminal.backend().buffer();
    let mut lines = Vec::with_capacity(usize::from(height));
    for y in 0..height {
        let mut row = String::new();
        for x in 0..width {
            row.push_str(buf[(x, y)].symbol());
        }
        lines.push(row);
    }
    (terminal, lines)
}

fn flush_requests(
    app: &mut UiApp,
    db_path: &std::path::Path,
    client: Option<&ChatClient>,
    query: &mut RefreshQuery,
) {
    let mut guard = 0;
    loop {
        let reqs = app.drain_requests();
        if reqs.is_empty() || guard > 12 {
            break;
        }
        guard += 1;
        for req in reqs {
            for ev in execute_request(db_path, client, req, query) {
                app.apply_worker_event(ev);
            }
        }
    }
}

fn refresh(app: &mut UiApp, db_path: &std::path::Path, client: Option<&ChatClient>) {
    let mut q = app.current_query();
    let snap = load_snapshot(db_path, client, &q);
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(snap)));
    flush_requests(app, db_path, client, &mut q);
}

fn new_utc_app(readonly_board: bool, scope: Option<String>, theme: ThemeBundle) -> UiApp {
    let mut app = UiApp::new(readonly_board, scope, theme);
    app.display_tz = TimeZone::UTC;
    app
}

// ============================================================================
// V7 Dedicated Workflow & Node Inspector Tests
// ============================================================================

#[test]
fn v7_threads_chronological_runs_top_to_bottom_and_dynamic_steps() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Run #1: Project task created + Worker dispatched + Report submitted + Reply delivered.
    store
        .submit(U1, "在 demo-calc 创建任务并派发 Worker 实现加减法")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-r1", "claim-1"), 8)
        .unwrap();
    let src1 = store
        .source(&router_ctx_turn("turn-r1", "src-1"), U1)
        .unwrap();
    let task = store
        .create_task(
            "实现加减法模块",
            "在 demo-calc 中实现 add/sub 并补充单元测试",
            &json!(["add/sub 导出清晰", "单测全部通过"]),
            "demo-calc",
            &src1,
            "review",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assign_src = store
        .source(&router_ctx_turn("turn-r1", "src-a1"), U1)
        .unwrap();
    let assign = store
        .create_assignment(&tid, "rust-worker", &assign_src, "Implement add/sub")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff_create = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(
            &aid,
            "worker-sess-calc",
            eff_create["id"].as_str(),
            Some("owner"),
        )
        .unwrap();
    let eff_send = store.claim_effect("owner").unwrap();
    let binding = store
        .report_binding(
            &aid,
            eff_send["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    store
        .finish_effect(
            eff_send["id"].as_str().unwrap(),
            "owner",
            "sent",
            &json!({}),
        )
        .unwrap();
    let rep = store
        .add_report(
            "worker-sess-calc",
            "wturn-1",
            "wcall-1",
            "ready",
            "已实现 add/sub 并通过 4 个单元测试",
            &json!({"commands": ["cargo test -p demo-calc"]}),
            Some("等待验收"),
            &binding,
            true,
        )
        .unwrap();
    let rid = rep["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-r1", "reply-1-ack"),
            U1,
            "已派发 Worker 执行 demo-calc 任务。",
            "progress",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-r1", "fin-1"), U1)
        .unwrap();
    store
        .enqueue_report(
            &rid,
            "已实现 add/sub 并通过 4 个单元测试",
            Some(U1),
            Some(&tid),
        )
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-r1-rep", "claim-1-rep"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-r1-rep", "reply-1"),
            &format!("report-{rid}"),
            "已进入 Review，附实测命令 `cargo test -p demo-calc`。",
            "answer",
            Some(&tid),
            Some(&rid),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("turn-r1-rep", "fin-1-rep"),
            &format!("report-{rid}"),
        )
        .unwrap();

    // Run #2: Direct follow-up on the SAME task thread (no new Worker/Report — dynamic steps only!).
    let thread_id = format!("task:{tid}");
    store
        .submit_in_thread(
            U2,
            &format!(
                "[Project: demo-calc | Task: #{}]\n补充一下性能说明",
                &tid[..8]
            ),
            Some(&thread_id),
        )
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-r2", "claim-2"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-r2", "reply-2"),
            U2,
            "加减法均为 O(1) 无堆分配。",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-r2", "fin-2"), U2)
        .unwrap();

    // Separate Ad-hoc direct-reply Thread (dynamic steps: Trigger -> Route -> Deliver only!).
    store
        .submit(U3, "Quick question: what is the default TTL?")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-r3", "claim-3"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-r3", "reply-3"),
            U3,
            "Default retention is 7 days.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-r3", "fin-3"), U3)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // Single task with 2 runs must be merged into one Project Thread!
    let proj_thread = app
        .snapshot
        .threads
        .iter()
        .find(|t| t.id == thread_id)
        .expect("task thread present");
    assert_eq!(proj_thread.kind, ThreadKind::Project);
    assert_eq!(proj_thread.run_count, 2);

    // Select the Project Thread and render full 140x42 screen.
    app.selected_thread_id = Some(thread_id.clone());
    refresh(&mut app, &db_path, Some(&client));
    let (_, lines) = render_lines(&mut app, 140, 42);
    let screen = lines.join("\n");

    // Fixed header shows Latest (Run #2) pipeline and Watching summary.
    assert!(
        screen.contains("Latest (Run #2):"),
        "Expected Latest (Run #2) pipeline header:\n{screen}"
    );
    assert!(
        screen.contains("Watching: Manual (on-demand)"),
        "Expected Thread-level Watching summary:\n{screen}"
    );
    // Review task auto-expands Task Contract at top.
    assert!(
        screen.contains("Task Contract") && screen.contains("READY FOR REVIEW"),
        "Expected auto-expanded Task Contract for review task:\n{screen}"
    );

    // Strict chronological top-to-bottom order: Run #1 strictly ABOVE Run #2 in the canvas!
    let r1_row = lines
        .iter()
        .position(|l| l.contains("── Run #1"))
        .expect("Run #1 section row");
    let r2_row = lines
        .iter()
        .position(|l| l.contains("── Run #2"))
        .expect("Run #2 section row");
    assert!(
        r1_row < r2_row,
        "Run #1 (row {r1_row}) must appear ABOVE Run #2 (row {r2_row})!\n{screen}"
    );

    // Verify dynamic steps: direct-reply Ad-hoc thread has ZERO fabricated Execute/Report steps.
    let direct_tid = app
        .snapshot
        .threads
        .iter()
        .find(|t| t.kind == ThreadKind::Adhoc)
        .expect("adhoc direct thread")
        .id
        .clone();
    app.selected_thread_id = Some(direct_tid);
    refresh(&mut app, &db_path, Some(&client));
    let detail = app.matching_thread_detail().expect("adhoc detail");
    assert_eq!(detail.runs.len(), 1);
    let stages: Vec<StepStage> = detail.runs[0].steps.iter().map(|s| s.stage).collect();
    assert!(!stages.contains(&StepStage::Execute));
    assert!(!stages.contains(&StepStage::Report));
    let (_, adhoc_lines) = render_lines(&mut app, 136, 34);
    let adhoc_screen = adhoc_lines.join("\n");
    assert!(adhoc_screen.contains("Trigger") && adhoc_screen.contains("Deliver"));
    assert!(!adhoc_screen.contains("Execute") && !adhoc_screen.contains("Report "));
}

#[test]
fn v7_threads_node_inspector_drilldown_execute_route_report_and_esc_return() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Build parser and run tests").unwrap();
    store
        .claim(&router_ctx_turn("turn-route-42", "claim-1"), 8)
        .unwrap();
    let src = store
        .source(&router_ctx_turn("turn-route-42", "src-1"), U1)
        .unwrap();
    let task = store
        .create_task(
            "Parser implementation",
            "Implement zero-copy parser",
            &json!(["Zero warnings", "All parser tests green"]),
            "parser-lib",
            &src,
            "review",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assign_src = store
        .source(&router_ctx_turn("turn-route-42", "src-a1"), U1)
        .unwrap();
    let assign = store
        .create_assignment(&tid, "rust-worker", &assign_src, "Write parser")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(
            &aid,
            "worker-sess-parser",
            eff1["id"].as_str(),
            Some("owner"),
        )
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let binding = store
        .report_binding(&aid, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let rep = store
        .add_report(
            "worker-sess-parser",
            "wturn-p",
            "wcall-p",
            "ready",
            "Zero-copy parser complete with 12 passing tests.",
            &json!({"tests": "cargo test -p parser-lib (12 passed)"}),
            Some("Ready to merge"),
            &binding,
            true,
        )
        .unwrap();
    let rid = rep["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-route-42", "reply-p-ack"),
            U1,
            "Dispatched worker for parser-lib.",
            "progress",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-route-42", "fin-1"), U1)
        .unwrap();
    store
        .enqueue_report(
            &rid,
            "Zero-copy parser complete with 12 passing tests.",
            Some(U1),
            Some(&tid),
        )
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-route-42-rep", "claim-rep"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-route-42-rep", "reply-1"),
            &format!("report-{rid}"),
            "Parser ready for review.",
            "answer",
            Some(&tid),
            Some(&rid),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("turn-route-42-rep", "fin-rep"),
            &format!("report-{rid}"),
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers.push(json!({
            "session_id": "worker-sess-parser",
            "host_status": "idle",
            "direct_chat_capable": true,
            "context": {
                "model": "claude-sonnet-4",
                "reasoning": "high",
                "used_tokens": 24000,
                "window_tokens": 200000
            }
        }));
        st.worker_items = vec![
            json!({
                "kind": "user",
                "source": "automation",
                "automation_id": "superagent",
                "text": "Superagent assignment.\nWrite parser",
                "timestamp": 1_700_000_000_000_i64
            }),
            json!({
                "kind": "tool_call",
                "tool_name": "bash",
                "summary": "Run parser tests",
                "subject": "cargo test -p parser-lib",
                "expanded_input": "cargo test -p parser-lib",
                "tool_call_id": "tc-1",
                "timestamp": 1_700_000_002_000_i64
            }),
            json!({
                "kind": "tool_result",
                "tool_name": "bash",
                "outcome": "succeeded",
                "stdout": "test result: ok. 12 passed; 0 failed",
                "exit_code": 0,
                "duration_ms": 1400,
                "tool_call_id": "tc-1",
                "timestamp": 1_700_000_003_400_i64
            }),
            json!({
                "kind": "assistant",
                "model": "claude-sonnet-4",
                "text": "Parser implemented and verified.",
                "timestamp": 1_700_000_005_000_i64
            }),
        ];
        st.router_items = vec![
            json!({
                "kind": "tool_call",
                "tool_name": "task_create",
                "summary": "Create parser task",
                "subject": "parser-lib · Parser implementation",
                "tool_call_id": "rt-1",
                "timestamp": 1_700_000_000_500_i64
            }),
            json!({
                "kind": "tool_result",
                "tool_name": "task_create",
                "outcome": "succeeded",
                "output_preview": "created task",
                "tool_call_id": "rt-1",
                "timestamp": 1_700_000_000_600_i64
            }),
            json!({
                "kind": "assistant",
                "model": "gpt-5.4",
                "text": "Dispatched rust-worker to parser-lib.",
                "timestamp": 1_700_000_000_900_i64
            }),
        ];
    }

    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // Move focus to Detail and render so `flow_nodes` are populated.
    app.flow_focus = FlowFocus::Detail;
    let _ = render_lines(&mut app, 136, 40);
    assert!(
        app.flow_nodes.len() >= 5,
        "Expected TaskContract + Run + steps in flow_nodes, got {:?}",
        app.flow_nodes
    );

    // Helper: step cursor via `↓` / `↑` to reach a target step stage.
    let navigate_to_stage = |app: &mut UiApp, target_stage: StepStage| {
        let detail = app.matching_thread_detail().unwrap().clone();
        let step_id = detail.runs[0]
            .steps
            .iter()
            .find(|s| s.stage == target_stage)
            .expect("stage present")
            .id
            .clone();
        let target_idx = app
            .flow_nodes
            .iter()
            .position(|n| {
                matches!(
                    &n.action,
                    DetailActionKind::ToggleStepInline { step_id: id, .. } if id == &step_id
                )
            })
            .expect("node in flow_nodes");
        while app.selected_flow_node < target_idx {
            app.handle_event(key(KeyCode::Down));
        }
        while app.selected_flow_node > target_idx {
            app.handle_event(key(KeyCode::Up));
        }
        assert_eq!(app.selected_flow_node, target_idx);
    };

    // 1. Expand Execute (Worker) in place with Enter, then open Full Inspector via `f`!
    navigate_to_stage(&mut app, StepStage::Execute);
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.inspector.is_none());
    let (_, inline_exec_lines) = render_lines(&mut app, 136, 38);
    let inline_exec_screen = inline_exec_lines.join("\n");
    assert!(
        inline_exec_screen.contains("Worked")
            && inline_exec_screen.contains("[Direct]")
            && inline_exec_screen.contains("[Full ↗]"),
        "Inline expanded live Execute must show Worked, [Direct], and [Full ↗]:\n{inline_exec_screen}"
    );

    // Press `f` -> opens full-pane Worker Inspector with DirectWorker Composer!
    app.handle_event(key(KeyCode::Char('f')));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.inspector.is_some());
    assert!(matches!(
        flow_composer_target(&app),
        ComposerTarget::DirectWorker { .. }
    ));
    let (_, exec_lines) = render_lines(&mut app, 136, 38);
    let exec_screen = exec_lines.join("\n");
    assert!(
        exec_screen.contains("[← Flow]") && exec_screen.contains("Worked"),
        "Worker Node Inspector must show [← Flow] and native Worked group:\n{exec_screen}"
    );
    assert!(
        exec_screen.contains("Direct to Worker · rust-worker"),
        "Live Worker Inspector must switch Composer to Direct to Worker:\n{exec_screen}"
    );
    // Press Enter inside Worker Inspector -> expands Worked group showing bash command!
    app.handle_event(key(KeyCode::Enter));
    let (_, exec_exp_lines) = render_lines(&mut app, 136, 38);
    assert!(
        exec_exp_lines
            .join("\n")
            .contains("cargo test -p parser-lib"),
        "Expanding Worked in Worker Inspector must show bash subject"
    );

    // Press Esc -> instant return to Workflow Overview preserving cursor!
    app.handle_event(key(KeyCode::Esc));
    assert!(app.inspector.is_none());
    // Collapse Execute inline before navigating to Route.
    app.expanded_steps.clear();
    let _ = render_lines(&mut app, 136, 38);

    // 2. Expand Route inline -> invokes inspect_session("router", "turn:turn-route-42"), then `f` -> Full Inspector!
    navigate_to_stage(&mut app, StepStage::Route);
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.inspector.is_none());
    assert!(matches!(
        flow_composer_target(&app),
        ComposerTarget::ThreadFollowUp { .. }
    ));
    {
        let st = backend.state.lock().unwrap();
        assert!(
            st.inspected_calls
                .iter()
                .any(|(k, s)| k == "router" && s == "turn:turn-route-42"),
            "Route expansion must call inspect_session(\"router\", \"turn:turn-route-42\"), got: {:?}",
            st.inspected_calls
        );
    }
    let (_, inline_route_lines) = render_lines(&mut app, 136, 38);
    assert!(
        inline_route_lines
            .join("\n")
            .contains("Dispatched rust-worker"),
        "Inline Route must render Router turn transcript"
    );
    app.handle_event(key(KeyCode::Char('f')));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.inspector.is_some());
    let (_, route_lines) = render_lines(&mut app, 136, 38);
    let route_screen = route_lines.join("\n");
    assert!(
        route_screen.contains("[← Flow]") && route_screen.contains("Dispatched rust-worker"),
        "Route Inspector must render Router turn transcript:\n{route_screen}"
    );
    app.handle_event(key(KeyCode::Esc));
    assert!(app.inspector.is_none());
    app.expanded_steps.clear();
    let _ = render_lines(&mut app, 136, 38);

    // 3. Expand Report inline -> structured acceptance dossier right inside the workflow tree!
    navigate_to_stage(&mut app, StepStage::Report);
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.inspector.is_none());
    assert!(matches!(
        flow_composer_target(&app),
        ComposerTarget::ThreadFollowUp { .. }
    ));
    let (_, rep_lines) = render_lines(&mut app, 136, 42);
    let rep_screen = rep_lines.join("\n");
    assert!(
        rep_screen.contains("✓ current")
            && rep_screen.contains("SUMMARY")
            && rep_screen.contains("Zero-copy parser complete")
            && rep_screen.contains("EVIDENCE")
            && rep_screen.contains("Trigger next run on this Thread"),
        "Inline Report must render structured acceptance dossier and ThreadFollowUp Composer:\n{rep_screen}"
    );
}

#[test]
fn v7_threads_adhoc_ttl_badge_pin_promote_and_helper_rotation() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Run #1: Ad-hoc Helper #1 (`mem-helper-old`) which later expires.
    store.submit(U1, "Analyze hot SQL query plan").unwrap();
    store
        .claim(&router_ctx_turn("turn-h1", "claim-h1"), 8)
        .unwrap();
    let hsrc1 = store
        .source(&router_ctx_turn("turn-h1", "hsrc-1"), U1)
        .unwrap();
    store
        .link_helper(
            "mem-helper-old",
            "helper-agent",
            "hmsg-old",
            "sql-helper-1",
            &hsrc1,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-h1", "rep-h1-ack"),
            U1,
            "Dispatched sql-helper-1 to analyze query plan.",
            "progress",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-h1", "fin-h1"), U1)
        .unwrap();
    store
        .enqueue_helper("hres-old", "Index scan missing on created_at.", U1)
        .unwrap();
    store
        .helper_returned("mem-helper-old", "Index scan missing on created_at.")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-h1-rep", "claim-h1-rep"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-h1-rep", "rep-h1"),
            "report-hres-old",
            "Found missing index on created_at.",
            "answer",
            None,
            Some("hres-old"),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("turn-h1-rep", "fin-h1-rep"),
            "report-hres-old",
        )
        .unwrap();

    // Run #2: Follow-up on the SAME Ad-hoc thread spawns fresh Helper #2 (`mem-helper-new`, live!).
    let thread_id = "helper:mem-helper-old".to_owned();
    store
        .submit_in_thread(
            U2,
            "Draft the exact CREATE INDEX statement",
            Some(&thread_id),
        )
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-h2", "claim-h2"), 8)
        .unwrap();
    let hsrc2 = store
        .source(&router_ctx_turn("turn-h2", "hsrc-2"), U2)
        .unwrap();
    store
        .link_helper(
            "mem-helper-new",
            "helper-agent",
            "hmsg-new",
            "sql-helper-2",
            &hsrc2,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-h2", "rep-h2"),
            U2,
            "Dispatched fresh Helper for DDL.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-h2", "fin-h2"), U2)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        // Only the newer Helper is alive in host overlays; old Helper was evicted!
        st.status_helpers.push(json!({
            "session_id": "mem-helper-new",
            "host_status": "idle",
            "direct_chat_capable": true,
            "session_live": true,
            "context": {
                "model": "claude-sonnet-4",
                "reasoning": "medium",
                "used_tokens": 9000,
                "window_tokens": 200000
            }
        }));
        st.helper_errors_by_sid.insert(
            "mem-helper-old".to_owned(),
            "helper session evicted from host memory".to_owned(),
        );
        st.helper_items_by_sid.insert(
            "mem-helper-new".to_owned(),
            vec![json!({
                "kind": "assistant",
                "model": "claude-sonnet-4",
                "text": "CREATE INDEX idx_events_created_at ON events(created_at);",
                "timestamp": 1_700_000_400_000_i64
            })],
        );
    }

    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // Verify Ad-hoc thread renders `mem` badge, TTL / Ad-hoc metadata, `[Pin]`, `[→ Proj]`,
    // and rotated older helper honestly as `expired`.
    let (_, lines) = render_lines(&mut app, 140, 38);
    let screen = lines.join("\n");
    assert!(
        screen.contains("mem") && screen.contains("[Pin]") && screen.contains("[→ Proj]"),
        "Ad-hoc thread must show mem badge, [Pin], and [→ Proj]:\n{screen}"
    );
    assert!(
        screen.contains("expired"),
        "Rotated older Helper must honestly show expired:\n{screen}"
    );

    // 1. Inspect expired Helper #1 -> honest expired notice + ThreadFollowUp Composer (NOT DirectHelper!).
    let detail = app.matching_thread_detail().unwrap().clone();
    let old_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| {
            s.stage == StepStage::Execute && s.target_ref.as_deref() == Some("mem-helper-old")
        })
        .expect("old helper step")
        .clone();
    app.open_inspector(detail.thread.id.clone(), 1, old_step);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(matches!(
        flow_composer_target(&app),
        ComposerTarget::ThreadFollowUp { .. }
    ));
    let (_, exp_lines) = render_lines(&mut app, 140, 36);
    assert!(
        exp_lines
            .join("\n")
            .contains("Helper memory session expired"),
        "Expired Helper inspector must explain eviction honestly:\n{}",
        exp_lines.join("\n")
    );
    app.handle_event(key(KeyCode::Esc));

    // 2. Inspect live Helper #2 -> live transcript + DirectHelper Composer!
    let new_step = detail.runs[1]
        .steps
        .iter()
        .find(|s| {
            s.stage == StepStage::Execute && s.target_ref.as_deref() == Some("mem-helper-new")
        })
        .expect("new helper step")
        .clone();
    app.open_inspector(detail.thread.id.clone(), 2, new_step);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(matches!(
        flow_composer_target(&app),
        ComposerTarget::DirectHelper { ref session_id, .. } if session_id == "mem-helper-new"
    ));
    let (_, live_lines) = render_lines(&mut app, 140, 36);
    let live_screen = live_lines.join("\n");
    assert!(
        live_screen.contains("CREATE INDEX idx_events_created_at")
            && live_screen.contains("Direct to Helper·mem"),
        "Live Helper inspector must render transcript and Direct to Helper·mem Composer:\n{live_screen}"
    );
    app.handle_event(key(KeyCode::Esc));
    let _ = render_lines(&mut app, 140, 38);

    // 3. Click `[Pin]` -> real IPC `pin_thread` persists `pinned = true` and updates UI to `[Unpin]` + `★ pinned`!
    let pin_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::PinThread { pinned: true, .. })
            )
        })
        .expect("[Pin] button hit rect");
    click_at(&mut app, pin_rect.x, pin_rect.y);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.selected_thread_row().unwrap().pinned);
    let (_, pinned_lines) = render_lines(&mut app, 140, 38);
    let pinned_screen = pinned_lines.join("\n");
    assert!(
        pinned_screen.contains("[Unpin]") && pinned_screen.contains("★ pinned"),
        "Pinned thread must show [Unpin] and ★ pinned:\n{pinned_screen}"
    );

    // 4. Click `[→ Proj]`, type `"demo-promoted"`, Enter -> real IPC `promote_thread` converts to Project Thread!
    let promote_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartPromoteThread(_))
            )
        })
        .expect("[→ Proj] button hit rect");
    click_at(&mut app, promote_rect.x, promote_rect.y);
    let (_, prompt_lines) = render_lines(&mut app, 140, 38);
    assert!(
        prompt_lines.join("\n").contains("Promote to project:"),
        "Inline promote prompt must render in header"
    );
    type_str(&mut app, "demo-promoted");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    let promoted = app.selected_thread_row().expect("promoted thread");
    assert_eq!(promoted.kind, ThreadKind::Project);
    assert_eq!(promoted.scope.as_deref(), Some("demo-promoted"));
    let (_, proj_lines) = render_lines(&mut app, 140, 38);
    let proj_screen = proj_lines.join("\n");
    assert!(
        proj_screen.contains("demo-promoted") && proj_screen.contains("[Board ↗]"),
        "Promoted thread must show Project scope and [Board ↗]:\n{proj_screen}"
    );
}

#[test]
fn v7_three_tab_topbar_board_to_thread_and_thread_to_chat_loops() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Ship release checklist").unwrap();
    store.claim(&router_ctx("claim-1"), 8).unwrap();
    let src = store.source(&router_ctx("src-1"), U1).unwrap();
    let task = store
        .create_task(
            "Release checklist",
            "Verify release artifacts",
            &json!(["Tag verified"]),
            "release",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx("rep-1"),
            U1,
            "Created release checklist task.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("fin-1"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // 1. Top bar renders ONLY the 2 V8 domain tabs (`Threads │ Board`), zero Chat/legacy tabs!
    let (_, lines) = render_lines(&mut app, 120, 32);
    let top_row = &lines[0];
    assert!(
        top_row.contains("Threads") && top_row.contains("Board"),
        "Topbar must contain Threads and Board: {top_row}"
    );
    assert!(
        !top_row.contains("Chat")
            && !top_row.contains("Workers")
            && !top_row.contains("Helpers·mem")
            && !top_row.contains("Router"),
        "Topbar must not render Chat or legacy 4-pane tabs: {top_row}"
    );

    // 2. Tab to TopBar + Right/Left cycles both modes (`Threads ↔ Board`); Ctrl+Right/Left also toggles!
    app.flow_focus = FlowFocus::TopBar;
    app.handle_event(key(KeyCode::Right));
    assert_eq!(app.mode, UiMode::Board);
    assert_eq!(app.board.focus, BoardFocus::TopBar);
    app.handle_event(key(KeyCode::Right));
    assert_eq!(app.mode, UiMode::Threads);
    assert_eq!(app.flow_focus, FlowFocus::TopBar);

    app.handle_event(key_mod(KeyCode::Right, KeyModifiers::CONTROL));
    assert_eq!(app.mode, UiMode::Board);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    // 3. Board -> [Open Thread ↗] / Enter in BoardFocus::Detail -> Threads -> Esc returns to Board!
    let (_, board_lines) = render_lines(&mut app, 130, 34);
    assert!(
        board_lines.join("\n").contains("[Open Thread ↗]"),
        "Board detail header must show [Open Thread ↗]"
    );
    app.board.focus = BoardFocus::Detail;
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.mode, UiMode::Threads);
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(format!("task:{tid}").as_str())
    );

    // Esc returns cleanly back to Board!
    app.handle_event(key(KeyCode::Esc));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.mode, UiMode::Board);

    // 4. Threads -> [Chat ↗] -> selects pinned AllChat with `[← Back to Thread]` -> Esc returns to Thread!
    app.handle_event(key_mod(KeyCode::Left, KeyModifiers::CONTROL));
    assert_eq!(app.mode, UiMode::Threads);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    let _ = render_lines(&mut app, 130, 34);
    let chat_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::OpenChat(_))))
        .expect("[Chat ↗] hit rect");
    click_at(&mut app, chat_btn.x, chat_btn.y);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.mode, UiMode::Threads);
    assert!(app.all_chat_selected);
    assert!(app.has_thread_return_target());
    let (_, chat_lines) = render_lines(&mut app, 130, 34);
    let chat_screen = chat_lines.join("\n");
    assert!(
        chat_screen.contains("[← Back to Thread]")
            && chat_screen.contains("#U1")
            && chat_screen.contains("Ship release checklist"),
        "Chat jump from Thread must show [← Back to Thread] and #U1:\n{chat_screen}"
    );
    assert_eq!(app.chat.highlighted_message_id.as_deref(), Some(U1));

    // Esc in Chat Stream returns straight back to the exact Thread!
    app.handle_event(key(KeyCode::Esc));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.mode, UiMode::Threads);
    assert!(!app.all_chat_selected);
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(format!("task:{tid}").as_str())
    );
}

// ============================================================================
// Preserved High-Value Safety, Correctness & Rendering Regression Tests
// ============================================================================

#[test]
fn unconfirmed_router_message_never_auto_resends_and_retries_same_uuid() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // IPC offline -> send fails as Unconfirmed (NEVER auto-resent!).
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Critical non-duplicate command");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    assert_eq!(app.local_unconfirmed.len(), 1);
    let orig_uuid = app.local_unconfirmed[0].message_id.clone();

    // Multiple refreshes must NEVER auto-resend or clear unconfirmed entry!
    for _ in 0..3 {
        refresh(&mut app, &db_path, Some(&client));
    }
    assert_eq!(app.local_unconfirmed.len(), 1);
    assert_eq!(app.local_unconfirmed[0].message_id, orig_uuid);

    // Bring server online -> manual [Retry same ID] delivers with the EXACT same UUID!
    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let _ = render_lines(&mut app, 130, 34);
    let retry_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::RetryUnconfirmed(id)) if id == &orig_uuid
            )
        })
        .expect("[Retry same ID] rect");
    click_at(&mut app, retry_rect.x, retry_rect.y);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    assert!(app.local_unconfirmed.is_empty());
    let ledger = ReadOnlyLedger::open(&db_path).unwrap();
    let threads = ledger.flow_threads().unwrap();
    assert!(
        threads
            .iter()
            .any(|t| t.request_ids.iter().any(|r| r == &orig_uuid)),
        "Retried message must be persisted under exact original UUID {orig_uuid}"
    );
}

#[test]
fn direct_message_reconciliation_checks_authoritative_state_across_dispatching_unknown_failed_and_delivered()
 {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(U1, "Seed authoritative direct reconciliation")
        .unwrap();
    store.claim(&router_ctx("claim-h4"), 8).unwrap();
    let src = store.source(&router_ctx("src-h4"), U1).unwrap();
    let task = store
        .create_task(
            "Authoritative receipts",
            "Reconcile by DirectMessage.state",
            &Value::Null,
            "core",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assign_src = store.source(&router_ctx("src-h4-assign"), U1).unwrap();
    let assign = store
        .create_assignment(&tid, "rust-worker", &assign_src, "Work")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "worker-sess-h4", eff["id"].as_str(), Some("owner"))
        .unwrap();
    store
        .reply(
            &router_ctx("rep-h4"),
            U1,
            "Seeded.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("fin-h4"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    backend.state.lock().unwrap().status_workers.push(json!({
        "session_id": "worker-sess-h4",
        "host_status": "idle",
        "direct_chat_capable": true,
    }));
    let _server = ChatIpcServer::start(store.clone(), backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    assert_eq!(
        classify_send_error("delivery in progress or unconfirmed; no replay"),
        SendFailureKind::Unconfirmed
    );

    // Drill into live Worker Execute step so Composer routes directly to Worker.
    let detail = app.matching_thread_detail().unwrap().clone();
    let wstep = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.target_kind == "worker")
        .unwrap()
        .clone();
    app.open_inspector(detail.thread.id.clone(), 1, wstep);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    backend.state.lock().unwrap().next_send_error = Some("chat IPC timeout".to_owned());
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Inspect allocator contention");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    assert_eq!(app.local_unconfirmed.len(), 1);
    let worker_mid = app.local_unconfirmed[0].message_id.clone();

    // 1. Pre-registered `dispatching` MUST NOT clear on refresh.
    store
        .register_direct_message(
            &worker_mid,
            "worker",
            &aid,
            Some("worker-sess-h4"),
            "Inspect allocator contention",
            Some("host-req-w1"),
        )
        .unwrap();
    refresh(&mut app, &db_path, Some(&client));
    assert_eq!(app.local_unconfirmed.len(), 1);

    // 2. `unknown` keeps it in `local_unconfirmed` and surfaces error note.
    store
        .update_direct_message(&worker_mid, "unknown", Some("host receipt not confirmed"))
        .unwrap();
    refresh(&mut app, &db_path, Some(&client));
    assert_eq!(app.local_unconfirmed.len(), 1);
    assert!(
        app.local_unconfirmed[0]
            .error
            .contains("host receipt not confirmed")
    );

    // 3. `failed` removes from `local_unconfirmed` and restores draft back into Composer!
    store
        .update_direct_message(&worker_mid, "failed", Some("worker session closed"))
        .unwrap();
    refresh(&mut app, &db_path, Some(&client));
    assert!(app.local_unconfirmed.is_empty());
    assert!(
        app.composer
            .display()
            .contains("Inspect allocator contention")
    );

    // 4. Explicit rejection on send restores draft immediately without adding to `local_unconfirmed`.
    backend.state.lock().unwrap().next_send_error = Some("assignment not available".to_owned());
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.local_unconfirmed.is_empty());
    assert!(
        app.composer
            .display()
            .contains("Inspect allocator contention")
    );

    // 5. `direct` / `queued_effect` authoritative receipt reconciles & clears unconfirmed.
    backend.state.lock().unwrap().next_send_error = Some("chat IPC timeout".to_owned());
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.local_unconfirmed.len(), 1);
    let mid2 = app.local_unconfirmed[0].message_id.clone();
    store
        .register_direct_message(
            &mid2,
            "worker",
            &aid,
            Some("worker-sess-h4"),
            "Inspect allocator contention",
            Some("host-req-w2"),
        )
        .unwrap();
    store
        .update_direct_message(&mid2, "queued_effect", None)
        .unwrap();
    refresh(&mut app, &db_path, Some(&client));
    assert!(app.local_unconfirmed.is_empty());
}

#[test]
fn data_worker_shutdown_reports_clean_failed_and_timed_out_writes() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();

    // 1. Clean flush: queued SubmitRouter succeeds -> pending_writes == 0 && failed_writes empty.
    {
        let mut worker = DataWorker::spawn(db_path.clone(), false, RefreshQuery::default());
        worker.send(WorkerRequest::SubmitRouter {
            message_id: U1.to_owned(),
            text: "Clean shutdown flush".to_owned(),
            thread_id: None,
        });
        let report: ShutdownReport = worker.shutdown_with_timeout(Duration::from_secs(5));
        assert!(
            report.is_clean(),
            "Expected clean shutdown, got: {report:?}"
        );
        assert_eq!(
            worker.shutdown_with_timeout(Duration::from_millis(1)),
            report
        );
    }
    let ledger = ReadOnlyLedger::open(&db_path).unwrap();
    let threads = ledger.flow_threads().unwrap();
    assert!(
        threads
            .iter()
            .any(|t| t.request_ids.iter().any(|r| r == U1))
    );

    // 2. Failing IPC write during shutdown -> honestly reported in `failed_writes`.
    {
        backend.state.lock().unwrap().next_send_error =
            Some("simulated shutdown write error".to_owned());
        let mut worker = DataWorker::spawn(db_path.clone(), false, RefreshQuery::default());
        worker.send(WorkerRequest::SendAgent {
            target_kind: "worker".to_owned(),
            target_id: "assign-fail".to_owned(),
            message_id: U2.to_owned(),
            text: "Fail during shutdown".to_owned(),
        });
        let report = worker.shutdown_with_timeout(Duration::from_secs(5));
        assert_eq!(report.pending_writes, 0);
        assert!(
            report
                .failed_writes
                .iter()
                .any(|m| m.contains("simulated shutdown write error") && m.contains(U2)),
            "Expected failure summary, got: {report:?}"
        );
    }

    // 3. Slow in-flight IPC write exceeding timeout -> honestly reports `pending_writes >= 1`.
    {
        let release = Arc::new(AtomicBool::new(false));
        backend.state.lock().unwrap().send_delay_release = Some(release.clone());
        let mut worker = DataWorker::spawn(db_path.clone(), false, RefreshQuery::default());
        worker.send(WorkerRequest::SendAgent {
            target_kind: "worker".to_owned(),
            target_id: "assign-slow".to_owned(),
            message_id: U2.to_owned(),
            text: "Slow write during shutdown".to_owned(),
        });
        let report = worker.shutdown_with_timeout(Duration::from_millis(50));
        release.store(true, Ordering::Release);
        backend.state.lock().unwrap().send_delay_release = None;
        assert!(
            report.pending_writes >= 1,
            "Timed-out shutdown must report pending_writes >= 1: {report:?}"
        );
    }
}

#[test]
fn data_worker_consumed_historical_write_error_not_rereported_on_clean_shutdown() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();

    backend.state.lock().unwrap().next_send_error =
        Some("historical transient send error".to_owned());
    let mut worker = DataWorker::spawn(db_path.clone(), false, RefreshQuery::default());
    worker.send(WorkerRequest::SendAgent {
        target_kind: "worker".to_owned(),
        target_id: "assign-hist".to_owned(),
        message_id: U1.to_owned(),
        text: "Historical failing write".to_owned(),
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_err = false;
    while Instant::now() < deadline {
        if let Some(WorkerEvent::SendResult {
            result: Err(err), ..
        }) = worker.try_recv()
            && err.contains("historical transient send error")
        {
            saw_err = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(saw_err);
    let report = worker.shutdown_with_timeout(Duration::from_secs(5));
    assert!(
        report.is_clean(),
        "Consumed historical write error must not be re-reported on shutdown: {report:?}"
    );
}

#[test]
fn board_five_columns_search_revision_reports_and_strict_readonly_zero_bytes() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    let t1 = store
        .create_task(
            "API rate limiter",
            "Implement token bucket",
            &json!(["Under 1ms p99"]),
            "api",
            &Value::Null,
            "in_progress",
        )
        .unwrap();
    let tid = t1["id"].as_str().unwrap().to_owned();
    let assign = store
        .create_assignment(&tid, "rust-worker", &Value::Null, "Build limiter")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-board", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let binding = store
        .report_binding(&aid, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-board",
            "bt1",
            "bc1",
            "ready",
            "Token bucket verified under load.",
            &Value::Null,
            None,
            &binding,
            true,
        )
        .unwrap();
    drop(store);

    // Snapshot file bytes & dir entries before opening read-only Board!
    let before_bytes = fs::read(&db_path).unwrap();
    let before_files: Vec<String> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();

    let mut app = new_utc_app(true, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, None);
    let (_, lines) = render_lines(&mut app, 140, 36);
    let screen = lines.join("\n");

    assert!(screen.contains("SuperAgent Board"));
    assert!(screen.contains("Backlog") && screen.contains("Todo") && screen.contains("Doing"));
    assert!(screen.contains("Review") && screen.contains("Done"));
    assert!(screen.contains("API rate limiter"));
    assert!(screen.contains("✓ current"));
    assert!(
        !screen.contains("[Open Thread ↗]"),
        "Readonly board must omit interactive jump"
    );

    // Verify strictly zero bytes modified and zero sidecar files created!
    let after_bytes = fs::read(&db_path).unwrap();
    let after_files: Vec<String> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(before_bytes, after_bytes);
    assert_eq!(before_files, after_files);
}

#[test]
fn chat_numbering_reply_quote_jump_search_mermaid_2d_and_deep_history() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "First architecture question").unwrap();
    store.claim(&router_ctx("c1"), 8).unwrap();
    store
        .reply(
            &router_ctx("r1"),
            U1,
            "Here is the flow:\n```mermaid\ngraph LR\n  A[User] --> B[Router]\n```",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("f1"), U1).unwrap();

    // Seed > 100 filler pairs so U1 falls beyond default 80-message window!
    for i in 0..90 {
        let mid = format!("{:032x}", i + 100);
        store.submit(&mid, &format!("Filler message {i}")).unwrap();
    }

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.select_all_chat(true);
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // Search for deep message #U1 via `/`!
    app.handle_event(key(KeyCode::Char('/')));
    assert!(app.chat.search_open);
    type_str(&mut app, "architecture");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(!app.chat.search_hits.is_empty());

    // Enter again jumps to #U1 via `LocateChatMessage`!
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    let (_, lines) = render_lines(&mut app, 120, 34);
    let screen = lines.join("\n");
    assert!(
        screen.contains("#U1") && screen.contains("First architecture question"),
        "Deep search jump must locate and render #U1:\n{screen}"
    );

    // Open Mermaid 2D overlay via clickable Mermaid preview hit!
    let mermaid_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::OpenMermaid(_))))
        .expect("Mermaid preview hit rect");
    click_at(&mut app, mermaid_rect.x, mermaid_rect.y);
    assert!(app.mermaid.is_some());
    let (_, m_lines) = render_lines(&mut app, 120, 34);
    assert!(m_lines.join("\n").contains("Mermaid"));
    app.handle_event(key(KeyCode::Esc));
    assert!(app.mermaid.is_none());
}

#[test]
fn mouse_drag_selection_extracts_clean_text_without_rails_or_chrome() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();
    store.submit(U1, "Copy this clean sentence").unwrap();
    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.select_all_chat(true);
    refresh(&mut app, &db_path, Some(&client));
    let (_, lines) = render_lines(&mut app, 110, 30);

    let target_row = lines
        .iter()
        .position(|l| l.contains("Copy this clean sentence"))
        .expect("message row") as u16;
    let start_col = app.chat.viewport.area.x;
    let end_col = app.chat.viewport.area.right().saturating_sub(2);
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: start_col,
        row: target_row,
        modifiers: KeyModifiers::NONE,
    }));
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Drag(MouseButton::Left),
        column: end_col,
        row: target_row,
        modifiers: KeyModifiers::NONE,
    }));
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: end_col,
        row: target_row,
        modifiers: KeyModifiers::NONE,
    }));
    let copied = app.take_pending_copy().expect("copied text");
    assert!(copied.contains("Copy this clean sentence"));
    assert!(!copied.contains('▎') && !copied.contains('│'));
}

#[test]
fn v62_spinner_three_tier_working_line_and_footer_keeps_telemetry() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();
    store.submit(U1, "Run full validation suite").unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.router_state = Some("running".to_owned());
        st.router_live_activity = Some("running task_create".to_owned());
        st.router_turn_started_at = Some(1_700_000_000_000_i64);
        st.router_tool_count = Some(2);
    }
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.now_ms = 1_700_000_120_000_i64;
    refresh(&mut app, &db_path, Some(&client));

    assert!(app.has_active_spinner());
    let spans = build_working_spans(
        SPINNER_FRAMES[0],
        "Router",
        Some("running task_create"),
        None,
        Some(2),
        Some(1_700_000_000_000_i64),
        1_700_000_120_000_i64,
        &TimeZone::UTC,
        app.theme.styles,
    );
    assert_eq!(spans[0].style, app.theme.styles.accent());
    assert_eq!(spans[1].style, app.theme.styles.dim());
    assert!(
        spans
            .iter()
            .skip(2)
            .all(|s| s.style == app.theme.styles.meta())
    );

    let (_, lines) = render_lines(&mut app, 130, 32);
    let footer = lines.last().unwrap();
    assert!(
        footer.contains("32.0k/128.0k") && footer.contains("25%"),
        "Footer must retain token telemetry while busy without double-spinning: {footer}"
    );
    assert!(
        !SPINNER_FRAMES.iter().any(|g| footer.contains(g)),
        "Footer must NOT render a duplicate spinner: {footer}"
    );
    assert_eq!(
        format_live_activity_label(Some("running bash"), "Working", Some(1), None, 0),
        "Working · running bash · 1 tool"
    );
    assert!(!is_session_busy(Some("idle"), None, "bound"));
    assert!(is_session_busy(Some("running"), None, "bound"));
}

#[test]
fn themes_dark_light_no_color_and_narrow_80x24_master_detail() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();
    store.submit(U1, "Compact narrow layout check").unwrap();
    store.claim(&router_ctx("c-n"), 8).unwrap();
    store
        .reply(
            &router_ctx("r-n"),
            U1,
            "Looks crisp on 80x24.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("f-n"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    for (kind, plain) in [
        (ThemeKind::Dark, false),
        (ThemeKind::Light, false),
        (ThemeKind::Dark, true),
    ] {
        let theme = ThemeBundle::from_kind(kind, plain);
        if plain {
            assert_eq!(theme.styles.accent().fg, None);
            assert_eq!(Palette::plain().accent, Color::Reset);
            assert_eq!(theme.surface.tag_mem_fg_style().fg, None);
            assert_eq!(SurfaceTheme::plain().tag_mem_fg, Color::Reset);
        }
        let mut app = new_utc_app(false, None, theme);
        refresh(&mut app, &db_path, Some(&client));

        // 80x24 narrow master-detail: starts on List, Enter opens Detail with [← List], Esc closes!
        let (term, lines) = render_lines(&mut app, 80, 24);
        assert!(lines[0].contains("Threads") && lines[0].contains("Board"));
        if plain {
            let buf = term.backend().buffer();
            for y in 0..24 {
                for x in 0..80 {
                    assert!(
                        matches!(buf[(x, y)].fg, Color::Reset),
                        "NO_COLOR must emit zero ANSI foreground colors"
                    );
                }
            }
        }
        app.handle_event(key(KeyCode::Enter));
        assert!(app.narrow_detail_open);
        let (_, det_lines) = render_lines(&mut app, 80, 24);
        assert!(det_lines.join("\n").contains("[← List]"));
        app.handle_event(key(KeyCode::Esc));
        assert!(!app.narrow_detail_open);
    }

    // Sanity check utility exports.
    assert_eq!(clean_tool_summary("bash", "", "  run  tests "), "run tests");
    assert_eq!(
        split_scoped_message("[Project: demo | Task: #12345678]\nHello").1,
        "Hello"
    );
    assert_eq!(
        strip_delegation_xml("<delegation-result member=\"h1\">Clean</delegation-result>"),
        "Clean"
    );
    assert_eq!(ThreadFilterTab::ALL.len(), 4);
    let empty_entries = build_list_entries(&new_utc_app(
        false,
        None,
        ThemeBundle::from_kind(ThemeKind::Dark, false),
    ));
    assert_eq!(empty_entries.len(), 1);
    assert_eq!(empty_entries[0].key, FlowItemKey::AllChat);
}

#[test]
fn v7_helper_session_live_vs_direct_chat_capable_semantics() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(U1, "Inspect slow query in memory helper")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-hlive", "claim-hlive"), 8)
        .unwrap();
    let hsrc = store
        .source(&router_ctx_turn("turn-hlive", "hsrc-hlive"), U1)
        .unwrap();
    store
        .link_helper(
            "mem-helper-live",
            "helper-agent",
            "hmsg-live",
            "sql-helper",
            &hsrc,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-hlive", "rep-hlive"),
            U1,
            "Dispatched memory helper.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-hlive", "fin-hlive"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        // Default production config: helper direct automation NOT granted, so
        // `direct_chat_capable: false`, while `session_live: true` and actively running!
        st.helper_automation = false;
        st.status_helpers.push(json!({
            "session_id": "mem-helper-live",
            "host_status": "running",
            "live_activity": "running bash",
            "direct_chat_capable": false,
            "session_live": true,
        }));
    }
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    let detail = app.matching_thread_detail().expect("helper detail").clone();
    let helper_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.target_kind == "helper")
        .expect("helper step")
        .clone();

    // 1. `helper_automation: false` + `direct_chat_capable: false` + `session_live: true`:
    //    MUST NOT be marked expired, and active spinner must stay alive!
    assert!(
        !is_helper_step_expired(&app, &detail.thread, &helper_step),
        "Live Helper with direct_chat_capable=false and session_live=true must not be expired"
    );
    assert!(
        app.has_active_spinner(),
        "Running Helper with direct_chat_capable=false and session_live=true must keep spinning"
    );
    let (_, live_lines) = render_lines(&mut app, 136, 36);
    let live_screen = live_lines.join("\n");
    assert!(
        !live_screen.contains("expired") && live_screen.contains("running bash"),
        "Running Helper must show live activity, not expired:\n{live_screen}"
    );

    // 2. Just-dispatched Helper before first Host observation (`session_live: false`,
    //    `host_status: None`, `context_error: None`, `status: "dispatched"` / `"running"`):
    //    MUST NOT be falsely marked expired and MUST stay spinning!
    {
        let mut st = backend.state.lock().unwrap();
        st.status_helpers = vec![json!({
            "session_id": "mem-helper-live",
            "direct_chat_capable": false,
            "session_live": false,
        })];
    }
    refresh(&mut app, &db_path, Some(&client));
    let dispatched_step = WorkflowStepRow {
        status: "dispatched".to_owned(),
        ..helper_step.clone()
    };
    assert!(
        !is_helper_step_expired(&app, &detail.thread, &helper_step),
        "Freshly dispatched running Helper without host observation must not be expired"
    );
    assert!(
        !is_helper_step_expired(&app, &detail.thread, &dispatched_step),
        "Freshly dispatched Helper (`status: dispatched`) without error must not be expired"
    );
    assert!(app.has_active_spinner());

    // 3. `session_live: false` with `status: "returned"` -> genuinely expired (evicted/restarted)!
    let returned_step = WorkflowStepRow {
        status: "returned".to_owned(),
        ..helper_step.clone()
    };
    assert!(
        is_helper_step_expired(&app, &detail.thread, &returned_step),
        "Returned Helper with session_live=false must be treated as expired"
    );

    // 4. `context_error` reporting missing session or `host_status: "missing"` -> expired!
    {
        let mut st = backend.state.lock().unwrap();
        st.status_helpers = vec![json!({
            "session_id": "mem-helper-live",
            "direct_chat_capable": false,
            "session_live": true,
            "context_error": "session not found on host",
        })];
    }
    refresh(&mut app, &db_path, Some(&client));
    assert!(
        is_helper_step_expired(&app, &detail.thread, &helper_step),
        "Helper with missing-session context_error must be treated as expired"
    );
}

#[test]
fn v7_polish_dedup_cjk_rel_time_markdown_strip_and_opaque_id() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // 1. Project Thread whose title already includes `demo-calc · `, opaque 20-char Worker ID,
    //    and Markdown-formatted reply summary.
    store
        .submit(U1, "在 demo-calc 实现最小计算器脚本并跑通单元测试")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-p1", "claim-p1"), 8)
        .unwrap();
    let src1 = store
        .source(&router_ctx_turn("turn-p1", "src-p1"), U1)
        .unwrap();
    let task = store
        .create_task(
            "demo-calc · 实现最小计算器脚本并跑通单元测试",
            "实现 calc.py 并跑通单测",
            &json!(["5 项单元测试全部通过"]),
            "demo-calc",
            &src1,
            "review",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let asrc = store
        .source(&router_ctx_turn("turn-p1", "src-pa1"), U1)
        .unwrap();
    let assign = store
        .create_assignment(&tid, "bkrq3eeycmdxsyhfyv6x", &asrc, "Implement calc.py")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "worker-sess-pol", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let binding = store
        .report_binding(&aid, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let rep = store
        .add_report(
            "worker-sess-pol",
            "wturn-pol",
            "wcall-pol",
            "ready",
            "**5 项单元测试全部通过** (`demo-calc`)",
            &Value::Null,
            None,
            &binding,
            true,
        )
        .unwrap();
    let rid = rep["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-p1", "rep-p1-ack"),
            U1,
            "已派发 Worker 处理 demo-calc。",
            "progress",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-p1", "fin-p1"), U1)
        .unwrap();
    store
        .enqueue_report(&rid, "Report ready", Some(U1), Some(&tid))
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-p1-r", "claim-p1-r"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-p1-r", "rep-p1-r"),
            &format!("report-{rid}"),
            "## 完成摘要\n**5 项单元测试全部通过**，产物位于 `demo-calc`。",
            "answer",
            Some(&tid),
            Some(&rid),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("turn-p1-r", "fin-p1-r"),
            &format!("report-{rid}"),
        )
        .unwrap();

    // 2. Ad-hoc Helper Thread with long CJK title to verify right-aligned rel_time,
    //    `mem · Helper` (no `Helper·mem`), and `Ad-hoc · <ttl>` (no `expires in ... left`).
    store
        .submit(
            U2,
            "hostmods · 继续看host项目，梳理所有扩展模块的接口与生命周期细节",
        )
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-p2", "claim-p2"), 8)
        .unwrap();
    let hsrc = store
        .source(&router_ctx_turn("turn-p2", "hsrc-p2"), U2)
        .unwrap();
    store
        .link_helper(
            "mem-helper-pol",
            "helper-agent",
            "hmsg-pol",
            "hostmods",
            &hsrc,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-p2", "rep-p2-ack"),
            U2,
            "已派发 hostmods Helper 梳理模块接口。",
            "progress",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-p2", "fin-p2"), U2)
        .unwrap();
    store
        .enqueue_helper("hres-pol", "Host modules inspected.", U2)
        .unwrap();
    store
        .helper_returned("mem-helper-pol", "Host modules inspected.")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-p2-r", "claim-p2-r"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-p2-r", "rep-p2-r"),
            "report-hres-pol",
            "已梳理完成。",
            "answer",
            None,
            Some("hres-pol"),
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-p2-r", "fin-p2-r"), "report-hres-pol")
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // Select Project Thread first and render at 136x40.
    app.selected_thread_id = Some(format!("task:{tid}"));
    refresh(&mut app, &db_path, Some(&client));
    let (_, proj_lines) = render_lines(&mut app, 136, 40);

    // #1: Project header must NOT duplicate `demo-calc` twice!
    let hdr_row = proj_lines
        .iter()
        .filter_map(|l| l.split_once('│').map(|(_, right)| right))
        .find(|r| r.contains("demo-calc") && r.contains("[Board ↗]"))
        .expect("project detail header row");
    assert_eq!(
        hdr_row.matches("demo-calc").count(),
        1,
        "Project header must not duplicate scope:\n{hdr_row}"
    );

    // #5: Overview single-line step summaries strip raw Markdown (`**`, `` ` ``, `##`).
    let deliver_row = proj_lines
        .iter()
        .find(|l| l.contains("Deliver") && l.contains('▸'))
        .expect("deliver step row");
    assert!(
        !deliver_row.contains("**") && !deliver_row.contains('`') && !deliver_row.contains("##"),
        "Single-line Deliver summary must strip raw Markdown markers:\n{deliver_row}"
    );

    // #6: Execute step replaces opaque 20-char Host ID with `agent #bkrq3eey`.
    let exec_row = proj_lines
        .iter()
        .find(|l| l.contains("Execute") && l.contains('▸'))
        .expect("execute step row");
    assert!(
        !exec_row.contains("bkrq3eeycmdxsyhfyv6x") && exec_row.contains("agent #bkrq3eey"),
        "Opaque 20-char Host agent ID must be compacted to agent #<short>:\n{exec_row}"
    );

    // #6b: Inspector header avoids `Worker · Worker #...` and `Report · Worker Report · ...`.
    let detail = app.matching_thread_detail().unwrap().clone();
    let exec_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap()
        .clone();
    app.open_inspector(detail.thread.id.clone(), 1, exec_step);
    let (_, exec_insp_lines) = render_lines(&mut app, 136, 36);
    let exec_insp_screen = exec_insp_lines.join("\n");
    assert!(
        exec_insp_screen.contains("Execute · Worker #")
            && !exec_insp_screen.contains("Worker · Worker #"),
        "Worker Inspector header must avoid duplicate Worker prefix:\n{exec_insp_screen}"
    );
    app.close_inspector();

    let rep_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report)
        .unwrap()
        .clone();
    app.open_inspector(detail.thread.id.clone(), 1, rep_step);
    let (_, rep_insp_lines) = render_lines(&mut app, 136, 36);
    let rep_insp_screen = rep_insp_lines.join("\n");
    assert!(
        rep_insp_screen.contains("Report · ready")
            && !rep_insp_screen.contains("Report · Worker Report"),
        "Report Inspector header must render `Report · ready`:\n{rep_insp_screen}"
    );
    app.close_inspector();

    // #2, #3, #4: Select Ad-hoc Helper thread with long CJK title -> verify `rel_time` stays
    // visible on left list row, `mem · Helper` without `Helper·mem`, and `Ad-hoc · <ttl>` without `expires in`.
    let adhoc_tid = app
        .snapshot
        .threads
        .iter()
        .find(|t| t.kind == ThreadKind::Adhoc)
        .expect("adhoc thread")
        .id
        .clone();
    app.selected_thread_id = Some(adhoc_tid);
    refresh(&mut app, &db_path, Some(&client));
    let (_, adhoc_lines) = render_lines(&mut app, 136, 36);
    let adhoc_screen = adhoc_lines.join("\n");
    assert!(
        !adhoc_screen.contains("expires in"),
        "Ad-hoc watching header must not repeat `expires in ... left`:\n{adhoc_screen}"
    );
    assert!(
        !adhoc_screen.contains("mem · Helper·mem"),
        "Ad-hoc left list subtitle must not duplicate `mem · Helper·mem`:\n{adhoc_screen}"
    );
    // Left inbox column on the long CJK thread row must STILL contain right-aligned `now`!
    let cjk_left_row = adhoc_lines
        .iter()
        .filter_map(|l| l.split_once('│').map(|(left, _)| left))
        .find(|left| left.contains("hostmods"))
        .expect("CJK thread row in left list");
    assert!(
        cjk_left_row.contains("now"),
        "Long CJK thread row must keep right-aligned relative time:\n{cjk_left_row}"
    );
}

// ============================================================================
// V8 Dedicated Tests: Pinned Chat, Forced Thread Follow-Up & Inline Stage Trees
// ============================================================================

#[test]
fn v8_pinned_chat_in_threads_sidebar_and_two_tab_topbar() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Deploy billing service").unwrap();
    store.claim(&router_ctx("v8-c1"), 8).unwrap();
    let src = store.source(&router_ctx("v8-s1"), U1).unwrap();
    let task = store
        .create_task(
            "Billing deploy",
            "Roll out billing service",
            &json!(["Healthcheck green"]),
            "billing",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx("v8-r1"),
            U1,
            "Created billing rollout task.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("v8-f1"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // 1. Topbar shows ONLY `Threads` and `Board` (no independent `Chat` tab).
    let (_, lines) = render_lines(&mut app, 130, 34);
    assert!(
        lines[0].contains("Threads") && lines[0].contains("Board") && !lines[0].contains("Chat"),
        "V8 topbar must render only Threads and Board:\n{}",
        lines[0]
    );
    let screen = lines.join("\n");
    assert!(
        screen.contains("Chat · All Messages") && screen.contains("All messages · new thread"),
        "Pinned Chat entry must render at top of Threads left sidebar:\n{screen}"
    );

    // 2. Pinned Chat NEVER disappears under `Proj` filter OR non-matching `/` text filter!
    app.thread_filter = ThreadFilterTab::Project;
    app.list_filter = "nonexistent-filter-xyz".to_owned();
    let (_, filtered_lines) = render_lines(&mut app, 130, 34);
    let filtered_screen = filtered_lines.join("\n");
    assert!(
        filtered_screen.contains("Chat · All Messages"),
        "Pinned Chat must never be hidden by Proj tab or / text filter:\n{filtered_screen}"
    );
    assert!(
        app.hits
            .find_rect(|h| matches!(h, HitTarget::FlowPinnedChat))
            .is_some(),
        "Pinned Chat click target must stay registered"
    );
    app.list_filter.clear();
    app.thread_filter = ThreadFilterTab::All;

    // 3. Pressing `0` in non-input mode jumps straight to pinned Chat stream & enables `/` search!
    app.flow_focus = FlowFocus::List;
    app.handle_event(key(KeyCode::Char('0')));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.mode, UiMode::Threads);
    assert!(app.all_chat_selected);
    assert_eq!(app.flow_focus, FlowFocus::Detail);
    let (_, chat_lines) = render_lines(&mut app, 130, 34);
    let chat_screen = chat_lines.join("\n");
    assert!(
        chat_screen.contains("#U1")
            && chat_screen.contains("Deploy billing service")
            && chat_screen.contains("Message Router · New Thread"),
        "Pinned Chat right pane must render native Chat stream + RouterNewThread Composer:\n{chat_screen}"
    );
    // `/` in FlowFocus::Detail opens on-demand Chat history search!
    app.handle_event(key(KeyCode::Char('/')));
    assert!(app.chat.search_open);
    app.handle_event(key(KeyCode::Esc));
    assert!(!app.chat.search_open);

    // 4. Switch back to Thread, click `[Chat ↗]` -> `[← Back to Thread]` -> `Esc` returns to Thread!
    app.flow_focus = FlowFocus::List;
    app.handle_event(key(KeyCode::Down));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(!app.all_chat_selected);
    let _ = render_lines(&mut app, 130, 34);
    let chat_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::OpenChat(_))))
        .expect("[Chat ↗] button on Thread header");
    click_at(&mut app, chat_btn.x, chat_btn.y);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(app.all_chat_selected);
    assert!(app.has_thread_return_target());
    let (_, back_lines) = render_lines(&mut app, 130, 34);
    assert!(
        back_lines.join("\n").contains("[← Back to Thread]"),
        "Jumping from Thread via [Chat ↗] must show [← Back to Thread]:\n{}",
        back_lines.join("\n")
    );
    app.handle_event(key(KeyCode::Esc));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(!app.all_chat_selected);
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(format!("task:{tid}").as_str())
    );
}

#[test]
fn v8_thread_composer_binds_thread_and_project_scope_without_detach() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Create an Ad-hoc thread and promote it to a Project Thread with `primary_task_id: None`
    // (multi-task / promoted Project Thread scenario).
    store.submit(U1, "Initial architecture audit").unwrap();
    store.claim(&router_ctx("v8p-c1"), 8).unwrap();
    store
        .reply(
            &router_ctx("v8p-r1"),
            U1,
            "Audit summary complete.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("v8p-f1"), U1).unwrap();
    let thread_id = format!("req:{U1}");
    store.promote_thread(&thread_id, "demo-multi").unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store.clone(), backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    let selected = app.selected_thread_row().expect("promoted thread selected");
    assert_eq!(selected.kind, ThreadKind::Project);
    assert_eq!(selected.scope.as_deref(), Some("demo-multi"));
    assert!(selected.primary_task_id.is_none());

    // Composer MUST bind to ThreadFollowUp with scope="demo-multi" and ZERO `[× new]` button!
    assert_eq!(
        flow_composer_target(&app),
        ComposerTarget::ThreadFollowUp {
            thread_id: thread_id.clone(),
            title: selected.title.clone(),
            scope: Some("demo-multi".to_owned()),
            primary_task_id: None,
        }
    );
    let (_, before_lines) = render_lines(&mut app, 130, 34);
    assert!(
        !before_lines.join("\n").contains("[× new]"),
        "V8 must completely remove [× new] detach button"
    );

    // Send a follow-up from the Thread Composer -> must carry thread_id AND `[Project: demo-multi]`!
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Add metrics endpoint");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    // Verify in SQLite that the follow-up message was submitted with `[Project: demo-multi]`
    // on the exact same thread, creating Run #2 in place while remaining ThreadKind::Project!
    let ledger = ReadOnlyLedger::open(&db_path).unwrap();
    let detail = ledger
        .thread_workflow_detail(&thread_id)
        .unwrap()
        .expect("thread detail present");
    assert_eq!(detail.thread.kind, ThreadKind::Project);
    assert_eq!(detail.thread.scope.as_deref(), Some("demo-multi"));
    assert_eq!(
        detail.runs.len(),
        2,
        "Follow-up must append Run #2 in place on the same Thread without creating a ghost bucket"
    );
    let run2_trigger = detail.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Trigger)
        .expect("Run #2 Trigger step");
    let trigger_body = run2_trigger
        .detail_text
        .as_deref()
        .unwrap_or(&run2_trigger.summary);
    assert!(
        trigger_body.contains("[Project: demo-multi]")
            && trigger_body.contains("Add metrics endpoint"),
        "Follow-up on multi-task Project Thread must prepend [Project: demo-multi]: {trigger_body}"
    );

    let (_, after_lines) = render_lines(&mut app, 130, 34);
    let after_screen = after_lines.join("\n");
    assert!(
        after_screen.contains("Run #2") && after_screen.contains("demo-multi"),
        "UI must display newly appended Run #2 in place on the Project Thread:\n{after_screen}"
    );
}

#[test]
fn v8_inline_expand_all_stages_matches_native_tui_tool_cards_and_spacing() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Seed a complete Run with all 5 stages: Trigger -> Route -> Execute -> Report -> Deliver.
    store
        .submit(U1, "Build V8 inline workflow verification")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-v8-route", "v8-c1"), 8)
        .unwrap();
    let src = store
        .source(&router_ctx_turn("turn-v8-route", "v8-s1"), U1)
        .unwrap();
    let task = store
        .create_task(
            "V8 inline workflow",
            "Verify native TUI rendering inside expanded workflow steps",
            &json!(["All 5 stages expand cleanly"]),
            "demo-v8",
            &src,
            "review",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assign_src = store
        .source(&router_ctx_turn("turn-v8-route", "v8-sa1"), U1)
        .unwrap();
    let assign = store
        .create_assignment(&tid, "rust-worker", &assign_src, "Run demo-v8 checks")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "worker-sess-v8", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let binding = store
        .report_binding(&aid, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let rep = store
        .add_report(
            "worker-sess-v8",
            "wt-v8",
            "wc-v8",
            "ready",
            "All V8 checks green.",
            &json!({"commands": ["cargo test -p demo-v8"]}),
            Some("Ready for merge"),
            &binding,
            true,
        )
        .unwrap();
    let rid = rep["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-v8-route", "v8-ack"),
            U1,
            "Dispatched worker for demo-v8.",
            "progress",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v8-route", "v8-fin1"), U1)
        .unwrap();
    store
        .enqueue_report(&rid, "All V8 checks green.", Some(U1), Some(&tid))
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-v8-rep", "v8-c2"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-v8-rep", "v8-deliver"),
            &format!("report-{rid}"),
            "## Delivery Summary\n\n- Inline expansion verified cleanly.\n- Copyable clean markdown sentence.",
            "answer",
            Some(&tid),
            Some(&rid),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("turn-v8-rep", "v8-fin2"),
            &format!("report-{rid}"),
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers.push(json!({
            "session_id": "worker-sess-v8",
            "host_status": "idle",
            "direct_chat_capable": true
        }));
        st.router_items = vec![
            json!({
                "kind": "tool_call",
                "tool_name": "task",
                "summary": "Create task",
                "subject": "demo-v8 · V8 inline workflow",
                "tool_call_id": "rt-v8-1",
                "timestamp": 1_700_000_001_000_i64
            }),
            json!({
                "kind": "tool_result",
                "tool_name": "task",
                "outcome": "succeeded",
                "output_preview": "task created",
                "tool_call_id": "rt-v8-1",
                "timestamp": 1_700_000_001_500_i64
            }),
            json!({
                "kind": "assistant",
                "model": "gpt-5.4",
                "text": "Routed demo-v8 to rust-worker.",
                "timestamp": 1_700_000_002_000_i64
            }),
        ];
        st.worker_items = vec![
            json!({
                "kind": "user",
                "source": "automation",
                "automation_id": "superagent",
                "text": "Superagent assignment.\nRun demo-v8 checks",
                "timestamp": 1_700_000_003_000_i64
            }),
            json!({
                "kind": "tool_call",
                "tool_name": "bash",
                "summary": "Run demo-v8 test suite",
                "subject": "cargo test -p demo-v8",
                "expanded_input": "cargo test -p demo-v8",
                "tool_call_id": "wt-v8-1",
                "timestamp": 1_700_000_004_000_i64
            }),
            json!({
                "kind": "tool_result",
                "tool_name": "bash",
                "outcome": "succeeded",
                "stdout": "test result: ok. 9 passed; 0 failed",
                "exit_code": 0,
                "duration_ms": 820,
                "tool_call_id": "wt-v8-1",
                "timestamp": 1_700_000_004_820_i64
            }),
            json!({
                "kind": "assistant",
                "model": "claude-sonnet-4",
                "text": "Worker execution completed cleanly.",
                "timestamp": 1_700_000_006_000_i64
            }),
        ];
    }

    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // Expand ALL 5 stages in Run #1 simultaneously via `e`!
    app.flow_focus = FlowFocus::Detail;
    let _ = render_lines(&mut app, 144, 90);
    app.handle_event(key(KeyCode::Char('e')));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    let detail = app.matching_thread_detail().unwrap().clone();
    let route_step_id = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap()
        .id
        .clone();
    let exec_step_id = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap()
        .id
        .clone();

    // Both Route and Execute transcripts must be fetched concurrently into `session_transcripts`!
    assert!(
        app.snapshot.session_transcripts.len() >= 2,
        "Expanding Route + Execute concurrently must fetch both transcripts, got: {:?}",
        app.snapshot.session_transcripts.keys().collect::<Vec<_>>()
    );

    // Expand Execute's `▸ Worked` group (card_idx 0) WITHOUT expanding Route's `▸ Worked` (card_idx 0)
    // to verify scoped zero-collision!
    app.expanded_tool_cards.insert((exec_step_id.clone(), 0));
    let (_, lines_work_open) = render_lines(&mut app, 144, 110);
    let screen_work_open = lines_work_open.join("\n");
    assert!(
        screen_work_open.contains("bash   cargo test -p demo-v8"),
        "Execute expanded Worked must show 6-col tool name `bash  ` + command subject:\n{screen_work_open}"
    );
    assert!(
        !screen_work_open.contains("task   demo-v8 · V8 inline workflow"),
        "Route Worked group must remain collapsed when only Execute Worked is toggled:\n{screen_work_open}"
    );

    // Verify strictly 1 blank breathing row directly below `▾ Worked` inside Execute!
    let worked_idx = lines_work_open
        .iter()
        .position(|l| l.contains("▾ Worked"))
        .expect("▾ Worked row");
    let bash_idx = lines_work_open
        .iter()
        .position(|l| l.contains("bash   cargo test -p demo-v8"))
        .expect("bash tool row");
    assert_eq!(
        bash_idx,
        worked_idx + 2,
        "Must have strictly 1 blank breathing row between `▾ Worked` and its first tool step"
    );

    // Expand Execute's `$ bash` tool step (`step_idx 0`) -> verifies native `CardFrame::indented`!
    app.expanded_tool_steps.insert((exec_step_id.clone(), 0));
    // Also expand Route's `▸ Worked` -> both coexist with zero collision!
    app.expanded_tool_cards.insert((route_step_id, 0));
    let (_, full_lines) = render_lines(&mut app, 144, 130);
    let full_screen = full_lines.join("\n");
    assert!(
        full_screen.contains("Build V8 inline workflow verification")
            && full_screen.contains("Routed demo-v8 to rust-worker.")
            && full_screen.contains("task   demo-v8 · V8 inline workflow")
            && full_screen.contains("$ cargo test -p demo-v8")
            && full_screen.contains("test result: ok. 9 passed; 0 failed")
            && full_screen.contains("All V8 checks green.")
            && full_screen.contains("Delivery Summary")
            && full_screen.contains("Copyable clean markdown sentence.")
            && full_screen.contains("router · "),
        "All 5 stages expanded inline must render full native TUI cards, Markdown, and quiet metadata:\n{full_screen}"
    );

    // Test `[Direct]` -> `DirectWorker` -> `[× Thread]` -> `ThreadFollowUp` roundtrip!
    let direct_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ActivateDirectAgent { .. })
            )
        })
        .expect("[Direct] button hit rect on expanded live Execute step");
    click_at(&mut app, direct_rect.x, direct_rect.y);
    assert!(matches!(
        flow_composer_target(&app),
        ComposerTarget::DirectWorker { .. }
    ));
    let _ = render_lines(&mut app, 144, 130);
    let clear_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ComposerClearDirectAgent))
        .expect("[× Thread] button hit rect in Composer");
    click_at(&mut app, clear_rect.x, clear_rect.y);
    assert!(matches!(
        flow_composer_target(&app),
        ComposerTarget::ThreadFollowUp { .. }
    ));

    // Test lossless mouse drag selection across expanded Execute `$ bash` card & Deliver Markdown:
    // must strip both outer tree rail `│` and inner card rail `▎`!
    let (_, copy_lines) = render_lines(&mut app, 144, 130);
    let bash_cmd_row = copy_lines
        .iter()
        .position(|l| l.contains("$ cargo test -p demo-v8"))
        .expect("expanded bash command row") as u16;
    let start_x = app.detail_doc.area.x;
    let end_x = app.detail_doc.area.right().saturating_sub(2);
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: start_x,
        row: bash_cmd_row,
        modifiers: KeyModifiers::NONE,
    }));
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Drag(MouseButton::Left),
        column: end_x,
        row: bash_cmd_row,
        modifiers: KeyModifiers::NONE,
    }));
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: end_x,
        row: bash_cmd_row,
        modifiers: KeyModifiers::NONE,
    }));
    let copied = app.take_pending_copy().expect("copied expanded bash line");
    assert!(
        copied.contains("$ cargo test -p demo-v8")
            && !copied.contains('│')
            && !copied.contains('▎'),
        "Mouse drag copy inside expanded step must strip tree rail `│` and card rail `▎`, got: {copied:?}"
    );
}
