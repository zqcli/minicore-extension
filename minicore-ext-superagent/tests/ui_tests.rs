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
    ChatMessage, DirectMessage, MemoryRow, ReadOnlyLedger, ReportRow, StepStage, Store,
    TaskFlowRow, ThreadKind, ThreadSummaryRow, ThreadTriggerRow, ThreadWorkflowDetail,
    WorkflowRunRollup, WorkflowRunRow, WorkflowStepRow,
};
use minicore_ext_superagent::ui::{
    BoardFocus, ComposerTarget, ContextTelemetry, CopyMethod, DataSnapshot, DataWorker,
    DetailActionKind, DraftTargetKey, FlowFocus, FlowItemKey, FrameWriter, HitTarget,
    MAX_INSPECT_TARGETS, MAX_TRANSCRIPT_CACHE_ENTRIES, MermaidSource, ProcessFilter,
    ProcessFoldMode, ProcessPaneMode, RefreshQuery, ReplyTarget, ResultsFoldMode,
    RouterConfigDrift, RouterStatus, SLASH_COMMANDS, SPINNER_FRAME_MS, SPINNER_FRAMES,
    SYNC_OUTPUT_BEGIN, SYNC_OUTPUT_END, SendAck, SendFailureKind, SessionLiveOverlay,
    SessionTranscript, SharedFrameWriter, ShutdownReport, ThemeBundle, ThreadFilterTab, ToastLevel,
    TranscriptCache, UiApp, UiMode, UsageSummary, WorkerConfigDrift, WorkerEvent, WorkerRequest,
    build_list_entries, build_working_spans, classify_send_error, clean_tool_summary,
    draw_frame_synchronized, execute_request, execute_request_with_cache, flow_composer_target,
    format_agent_label, format_live_activity_label, inline_inspect_session_target,
    inline_inspect_session_target_for_run, inspector_session_target, is_helper_step_expired,
    is_run_active_now, is_run_expanded, is_session_busy, is_worker_step_live, load_snapshot,
    load_snapshot_with_cache, overlay_session_id, overlay_turn_conflicts, spinner_glyph,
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

fn empty_rollup() -> WorkflowRunRollup {
    WorkflowRunRollup {
        running: 0,
        queued: 0,
        paused: 0,
        ready: 0,
        failed: 0,
        done: 0,
        ended_no_delivery: 0,
        unknown: 0,
        blocked: 0,
        cancelled: 0,
        decision_needed: false,
    }
}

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
    cancelled_targets: Vec<(String, String, Option<i64>, Option<String>)>,
    next_cancel_error: Option<String>,
    inspected_calls: Vec<(String, String)>,
    worker_items: Vec<Value>,
    worker_items_by_sid: HashMap<String, Vec<Value>>,
    worker_turn_settled_by_sid: HashMap<String, bool>,
    helper_items: Vec<Value>,
    router_items: Vec<Value>,
    helper_items_by_sid: HashMap<String, Vec<Value>>,
    helper_errors_by_sid: HashMap<String, String>,
    helper_automation: bool,
    status_workers: Vec<Value>,
    status_helpers: Vec<Value>,
    agent_names: HashMap<String, String>,
    router_config_drift: Option<Value>,
    worker_config_drifts: Vec<Value>,
    rotate_session_calls: Vec<(String, String)>,
    next_rotate_error: Option<String>,
    next_rotate_response: Option<Value>,
    next_send_error: Option<String>,
    send_entered: Option<Arc<AtomicBool>>,
    send_delay_release: Option<Arc<AtomicBool>>,
    send_finished: Option<Arc<AtomicBool>>,
    router_state: Option<String>,
    router_live_activity: Option<String>,
    router_turn_started_at: Option<i64>,
    router_tool_count: Option<i64>,
    status_error: Option<String>,
    router_model: String,
    router_reasoning: String,
    router_used_tokens: u64,
    router_window_tokens: u64,
    worker_inspect_override: Option<Value>,
    helper_inspect_override: Option<Value>,
    router_inspect_override: Option<Value>,
    next_cancel_response: Option<Value>,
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
            "status_error": st.status_error,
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
            "agent_names": st.agent_names,
            "router_config_drift": st.router_config_drift,
            "worker_config_drifts": st.worker_config_drifts,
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
        let worker_items = st
            .worker_items_by_sid
            .get(session_id)
            .cloned()
            .unwrap_or_else(|| st.worker_items.clone());
        let base_sid = overlay_session_id(kind, session_id);
        let worker_overlay = st
            .status_workers
            .iter()
            .find(|w| w["session_id"].as_str() == Some(base_sid));
        let host_status = worker_overlay
            .and_then(|w| w["host_status"].as_str())
            .unwrap_or("running");
        let live_activity = worker_overlay
            .map(|w| w["live_activity"].clone())
            .unwrap_or_else(|| json!("Running cargo check"));
        let turn_settled = st.worker_turn_settled_by_sid.get(session_id).copied();
        Ok(json!({
            "kind": kind,
            "session_id": session_id,
            "host_status": host_status,
            "live_activity": live_activity,
            "direct_chat_capable": true,
            "turn_settled": turn_settled,
            "context": {
                "model": "claude-sonnet-4",
                "reasoning": "medium",
                "used_tokens": 48000,
                "window_tokens": 200000,
                "input_tokens": 9000,
                "output_tokens": 1500,
                "reasoning_tokens": 600
            },
            "items": worker_items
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

    fn cancel_target(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_revision: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        let mut st = self.state.lock().unwrap();
        if let Some(err) = st.next_cancel_error.take() {
            return Err(err);
        }
        st.cancelled_targets.push((
            target_kind.to_owned(),
            target_id.to_owned(),
            expected_revision,
            reason.map(str::to_owned),
        ));
        if let Some(custom) = st.next_cancel_response.take() {
            return Ok(custom);
        }
        Ok(json!({
            "cancelled": true,
            "target_kind": target_kind,
            "target_id": target_id,
            "expected_revision": expected_revision,
            "reason": reason,
            "turn_cancelled": target_kind == "session",
            "ledger_cancelled": target_kind == "task"
        }))
    }

    fn rotate_session(&self, target_kind: &str, target_id: &str) -> Result<Value, String> {
        let mut st = self.state.lock().unwrap();
        if let Some(err) = st.next_rotate_error.take() {
            return Err(err);
        }
        st.rotate_session_calls
            .push((target_kind.to_owned(), target_id.to_owned()));
        if let Some(custom) = st.next_rotate_response.take() {
            return Ok(custom);
        }
        if target_kind == "router" {
            Ok(json!({
                "rotated": false,
                "candidate_session_id": "router-candidate-1",
                "note": "Eligible Router router-candidate-1. Restart with fresh ledger binding to apply."
            }))
        } else {
            Ok(json!({
                "rotated": true,
                "assignment_id": target_id,
                "old_session_id": "ws-old-session",
                "note": "new Worker session queued with current agent config"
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
        let mut x = 0;
        while x < width {
            let sym = buf[(x, y)].symbol();
            row.push_str(sym);
            let step = minicore_ui_kit::wrap::width(sym).max(1) as u16;
            if step > 1 && x + 1 < width && buf[(x + 1, y)].symbol() == " " {
                x += step;
            } else {
                x += 1;
            }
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
            "ack",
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
    let thread_id = "project:demo-calc".to_owned();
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

    // V10 Plan A header shows Project badge, compact Tasks drawer toggle, and no legacy Task Contract / Watching chrome.
    assert!(
        screen.contains("Project") && screen.contains("Tasks (1"),
        "Expected V10 compact Project header + Tasks drawer toggle:\n{screen}"
    );
    assert!(
        !screen.contains("Watching: Manual (on-demand)") && !screen.contains("Task Contract"),
        "V10 must omit legacy Watching and Task Contract headers:\n{screen}"
    );
    // Default tail-follow shows latest result + action buttons + PROCESS divider.
    assert!(
        screen.contains("[✓ Approve]") && screen.contains("PROCESS ·"),
        "Expected review action button in RESULTS and PROCESS divider:\n{screen}"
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

    // Scrolling RESULTS to the top reveals Run #1's full review Report card header.
    app.results_doc.jump_to_top();
    let (_, top_lines) = render_lines(&mut app, 140, 42);
    let top_screen = top_lines.join("\n");
    assert!(
        top_screen.contains("ready") && top_screen.contains("[✓ Approve]"),
        "Expected full review ready report block at top of RESULTS:\n{top_screen}"
    );
    app.results_doc.jump_to_bottom();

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
    assert!(stages.contains(&StepStage::Trigger) && stages.contains(&StepStage::Deliver));
    assert!(!stages.contains(&StepStage::Execute));
    assert!(!stages.contains(&StepStage::Report));
    let (_, adhoc_lines) = render_lines(&mut app, 136, 34);
    let adhoc_screen = adhoc_lines.join("\n");
    assert!(
        adhoc_screen.contains("Default retention is 7 days.")
            && adhoc_screen.contains("Trigger")
            && adhoc_screen.contains("Route"),
        "Direct-reply Ad-hoc thread must render answer in RESULTS and Trigger/Route in PROCESS:\n{adhoc_screen}"
    );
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
            "ack",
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

    // Move focus to Process and render so `flow_nodes` are populated.
    app.flow_focus = FlowFocus::Process;
    let _ = render_lines(&mut app, 136, 40);
    assert!(
        app.flow_nodes.len() >= 4,
        "Expected Run + process steps in flow_nodes, got {:?}",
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
                ) || (target_stage == StepStage::Execute
                    && n.is_exec_group
                    && n.step_id.as_deref() == Some(step_id.as_str()))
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

    // 1. Expand Execute group with Enter, descend to Session child & expand inline, then open Full Inspector via `f`!
    navigate_to_stage(&mut app, StepStage::Execute);
    app.handle_event(key(KeyCode::Enter));
    let _ = render_lines(&mut app, 136, 38);
    app.handle_event(key(KeyCode::Down));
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
    app.process_session_expanded.clear();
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
            "ack",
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

    // Verify Ad-hoc thread renders `mem` badge, `[📌 Pin]` (no legacy `[→ Proj]` button),
    // and rotated older helper honestly as `expired`.
    let (_, lines) = render_lines(&mut app, 140, 38);
    let screen = lines.join("\n");
    assert!(
        screen.contains("mem") && screen.contains("[📌 Pin]") && !screen.contains("[→ Proj]"),
        "Ad-hoc thread must show mem badge and [📌 Pin] (without legacy [→ Proj]):\n{screen}"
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

    // 3. Click `[📌 Pin]` -> real IPC `pin_thread` persists `pinned = true` and updates UI to `[✓ Pinned]` + `pinned`!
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
        pinned_screen.contains("[✓ Pinned]") && pinned_screen.contains("pinned"),
        "Pinned thread must show [✓ Pinned] and pinned:\n{pinned_screen}"
    );

    // 4. Autocomplete `/prom` via Tab -> `/promote `, then execute `/promote demo-promoted` -> canonical `project:demo-promoted`!
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/prom");
    app.handle_event(key(KeyCode::Tab));
    assert_eq!(
        app.composer.text(),
        "/promote ",
        "Tab must autocomplete `/prom` to `/promote ` with trailing space"
    );
    type_str(&mut app, "demo-promoted");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    let promoted = app.selected_thread_row().expect("promoted thread");
    assert_eq!(promoted.kind, ThreadKind::Project);
    assert_eq!(promoted.id, "project:demo-promoted");
    assert_eq!(promoted.scope.as_deref(), Some("demo-promoted"));
    let (_, proj_lines) = render_lines(&mut app, 140, 38);
    let proj_screen = proj_lines.join("\n");
    assert!(
        proj_screen.contains("demo-promoted") && proj_screen.contains("Project"),
        "Promoted thread must show Project scope and Project badge:\n{proj_screen}"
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
    assert_eq!(app.selected_thread_id.as_deref(), Some("project:release"));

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
    assert_eq!(app.selected_thread_id.as_deref(), Some("project:release"));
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
            reply_to: None,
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
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::OpenMermaid { .. })
            )
        })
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
            "ack",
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
            "ack",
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
    app.selected_thread_id = Some("project:demo-calc".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let (_, proj_lines) = render_lines(&mut app, 136, 40);

    // #1: Project header must NOT duplicate `demo-calc` twice!
    let hdr_row = proj_lines
        .iter()
        .filter_map(|l| l.split_once('│').map(|(_, right)| right))
        .find(|r| r.contains("demo-calc") && r.contains("[Chat ↗]"))
        .expect("project detail header row");
    assert_eq!(
        hdr_row.matches("demo-calc").count(),
        1,
        "Project header must not duplicate scope:\n{hdr_row}"
    );

    // #5: Final delivery in RESULTS renders clean Markdown (zero raw `**` / `##` markers).
    let proj_screen = proj_lines.join("\n");
    let result_row = proj_lines
        .iter()
        .find(|l| l.contains("5 项单元测试全部通过"))
        .expect("rendered result row");
    assert!(
        !result_row.contains("**")
            && !result_row.contains("##")
            && !result_row.contains('`')
            && !proj_screen.contains("## 完成摘要"),
        "Rendered result must strip raw Markdown markers:\n{proj_screen}"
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
    assert_eq!(app.flow_focus, FlowFocus::Results);
    let (_, chat_lines) = render_lines(&mut app, 130, 34);
    let chat_screen = chat_lines.join("\n");
    assert!(
        chat_screen.contains("#U1")
            && chat_screen.contains("Deploy billing service")
            && chat_screen.contains("Message Router · New Thread"),
        "Pinned Chat right pane must render native Chat stream + RouterNewThread Composer:\n{chat_screen}"
    );
    // `/` in FlowFocus::Results opens on-demand Chat history search!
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
    assert_eq!(app.selected_thread_id.as_deref(), Some("project:billing"));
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
    let orig_tid = format!("req:{U1}");
    store.promote_thread(&orig_tid, "demo-multi").unwrap();
    let thread_id = "project:demo-multi".to_owned();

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

    // Send a follow-up from the Thread Composer -> must carry thread_id WITHOUT forging `[Project: ...]` text prefix!
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Add metrics endpoint");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    // Verify in SQLite that the follow-up message was submitted cleanly (no `[Project: ...]` prefix)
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
        !trigger_body.contains("[Project:") && trigger_body.contains("Add metrics endpoint"),
        "Follow-up on multi-task Project Thread must submit clean body without forged [Project:] prefix: {trigger_body}"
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
            "ack",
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

    // Expand all process stages in Run #1 simultaneously via `e` in PROCESS focus!
    app.flow_focus = FlowFocus::Process;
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
            && full_screen.contains("Copyable clean markdown sentence."),
        "Dual-viewport Results + expanded Process stages must render full native TUI cards and Markdown:\n{full_screen}"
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

    // Test lossless mouse drag selection across expanded Execute `$ bash` card in PROCESS:
    // must strip both outer tree rail `│` and inner card rail `▎`!
    let (_, copy_lines) = render_lines(&mut app, 144, 130);
    let bash_cmd_row = copy_lines
        .iter()
        .position(|l| l.contains("$ cargo test -p demo-v8"))
        .expect("expanded bash command row") as u16;
    let start_x = app.process_doc.area.x;
    let end_x = app.process_doc.area.right().saturating_sub(2);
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

// ============================================================================
// V8.1 TUI Alignment, Reliability & Interaction Regression Tests
// ============================================================================

#[test]
fn v81_mouse_wheel_left_list_viewport_right_detail_and_narrow_hidden_guard() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Create 10 distinct ad-hoc threads so left sidebar overflows and shows a scrollbar.
    for i in 1..=10 {
        let mid = format!("000000000000000000000000000000{i:02}");
        store
            .submit(&mid, &format!("Thread topic #{i} with enough detail"))
            .unwrap();
        let ctx_c = router_ctx_turn(&format!("turn-w{i}"), &format!("c-w{i}"));
        store.claim(&ctx_c, 8).unwrap();
        let long_reply = (1..=30)
            .map(|line| format!("Line {line} of thread #{i} detailed response"))
            .collect::<Vec<_>>()
            .join("\n");
        store
            .reply(
                &router_ctx_turn(&format!("turn-w{i}"), &format!("r-w{i}")),
                &mid,
                &long_reply,
                "answer",
                None,
                None,
                None,
            )
            .unwrap();
        store
            .finish(
                &router_ctx_turn(&format!("turn-w{i}"), &format!("f-w{i}")),
                &mid,
            )
            .unwrap();
    }

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // Wide layout (120x20): left list overflows (10 items x 2 rows = 20 rows > ~10 available rows).
    let _ = render_lines(&mut app, 120, 20);
    assert!(app.is_wide_layout);
    assert!(!app.list_area.is_empty());
    assert!(!app.right_pane_area.is_empty());
    let initial_thread = app.selected_thread_id.clone().expect("selected thread");
    let initial_target = flow_composer_target(&app);
    assert_eq!(app.list_first, 0);
    assert!(!app.list_free_scroll);

    // 1. Scroll wheel over left list -> scrolls list_first, sets list_free_scroll, NEVER switches Thread!
    let list_col = app.list_area.x + 2;
    let list_row = app.list_rows_area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: list_col,
        row: list_row,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(app.list_free_scroll);
    assert!(app.list_first > 0, "Left list wheel must scroll viewport");
    assert_eq!(
        app.selected_thread_id,
        Some(initial_thread.clone()),
        "Wheel over left list must NEVER change selected thread"
    );
    assert_eq!(flow_composer_target(&app), initial_target);

    // Keyboard navigation resets list_free_scroll back to following selection.
    app.handle_event(key(KeyCode::Down));
    assert!(!app.list_free_scroll);
    let after_key_thread = app.selected_thread_id.clone().expect("thread after Down");
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 120, 20);

    // 2. Scroll wheel over top bar & composer -> NEVER switches Thread!
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: 4,
        row: 0,
        modifiers: KeyModifiers::NONE,
    }));
    assert_eq!(app.selected_thread_id, Some(after_key_thread.clone()));
    if !app.composer_area.is_empty() {
        app.handle_event(Event::Mouse(MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: app.composer_area.x + 1,
            row: app.composer_area.y,
            modifiers: KeyModifiers::NONE,
        }));
        assert_eq!(app.selected_thread_id, Some(after_key_thread.clone()));
    }

    // 3. Scroll wheel over right RESULTS viewport!
    app.flow_focus = FlowFocus::Results;
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 120, 20);
    app.results_doc.scroll_top = 0;
    let right_col = app.results_doc.area.x + 2;
    let right_row = app.results_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: right_col,
        row: right_row,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        app.results_doc.scroll_top > 0,
        "Wheel over right RESULTS pane must scroll results_doc"
    );
    assert_eq!(app.selected_thread_id, Some(after_key_thread.clone()));

    // 4. Narrow list-only mode clears hidden right_pane_area, results_doc.area & process_doc.area!
    app.narrow_detail_open = false;
    app.flow_focus = FlowFocus::List;
    let _ = render_lines(&mut app, 80, 20);
    assert!(!app.is_wide_layout);
    assert!(app.right_pane_area.is_empty());
    assert!(app.results_doc.area.is_empty());
    assert!(app.process_doc.area.is_empty());
    assert!(app.chat.viewport.area.is_empty());
    let detail_scroll_before = app.results_doc.scroll_top;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: 70,
        row: 12,
        modifiers: KeyModifiers::NONE,
    }));
    assert_eq!(
        app.results_doc.scroll_top, detail_scroll_before,
        "Wheel in narrow list-only mode must never scroll hidden results_doc"
    );
    assert_eq!(app.selected_thread_id, Some(after_key_thread));
}

#[test]
fn v81_run_header_unified_rules_zero_shift_and_zero_double_caret() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(U1, "Verify Run header visual alignment")
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-rh1", "claim-rh1"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-rh1", "rep-rh1"),
            U1,
            "Run 1 complete.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-rh1", "fin-rh1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    app.flow_focus = FlowFocus::Process;
    app.selected_flow_node = 0;

    // Render expanded Run #1 while focused in Process.
    let (_, exp_lines) = render_lines(&mut app, 130, 32);
    let exp_row = exp_lines
        .iter()
        .find(|l| l.contains("── Run #1"))
        .expect("expanded Run #1 header")
        .clone();
    assert!(
        exp_row.contains("▾ ── Run #1"),
        "Expanded Run #1 must use unified `▾ ── Run #1`: {exp_row}"
    );
    assert!(
        !exp_row.contains("▸ ▾") && !exp_row.contains("▸ ▸"),
        "Focused expanded Run #1 must never render double carets: {exp_row}"
    );
    let exp_col = exp_row.find("Run #1").unwrap();

    // Collapse Run #1 via Enter while focused on it.
    app.handle_event(key(KeyCode::Enter));
    let (_, col_lines) = render_lines(&mut app, 130, 32);
    let col_row = col_lines
        .iter()
        .find(|l| l.contains("── Run #1"))
        .expect("collapsed Run #1 header")
        .clone();
    assert!(
        col_row.contains("▸ ── Run #1"),
        "Collapsed Run #1 must use unified `▸ ── Run #1`: {col_row}"
    );
    assert!(
        !col_row.contains("▸ ▸"),
        "Focused collapsed Run #1 must NEVER render double `▸ ▸`: {col_row}"
    );
    assert!(
        col_row.contains("──"),
        "Collapsed Run #1 must retain consistent horizontal rule: {col_row}"
    );
    let col_col = col_row.find("Run #1").unwrap();
    assert_eq!(
        exp_col, col_col,
        "Run #1 title column must not shift between collapsed and expanded states!\nexp: {exp_row}\ncol: {col_row}"
    );
}

#[test]
fn v81_width_96_97_98_layout_boundary_and_narrow_shift_tab_esc_sync() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();
    store.submit(U1, "Boundary width check").unwrap();
    store.claim(&router_ctx("c-bw"), 8).unwrap();
    store
        .reply(&router_ctx("r-bw"), U1, "Done.", "answer", None, None, None)
        .unwrap();
    store.finish(&router_ctx("f-bw"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // At total width 96 and 97, 1-col horizontal margins make body.width = 94 and 95 (< 96 => narrow).
    for narrow_w in [95u16, 96, 97] {
        let _ = render_lines(&mut app, narrow_w, 24);
        assert!(
            !app.is_wide_layout,
            "Total width {narrow_w} (body {}) must consistently be narrow",
            narrow_w - 2
        );
    }
    // At total width 98, body.width = 96 (>= 96 => wide).
    let _ = render_lines(&mut app, 98, 24);
    assert!(app.is_wide_layout, "Total width 98 (body 96) must be wide");

    // In narrow mode (96 cols): Enter opens detail, Shift+Tab back to List resets narrow_detail_open!
    let _ = render_lines(&mut app, 96, 24);
    app.flow_focus = FlowFocus::List;
    app.handle_event(key(KeyCode::Enter));
    assert!(app.narrow_detail_open);
    assert_eq!(app.flow_focus, FlowFocus::Results);

    app.handle_event(key(KeyCode::BackTab));
    assert_eq!(app.flow_focus, FlowFocus::List);
    assert!(
        !app.narrow_detail_open,
        "Shift+Tab back to List in narrow mode must close narrow_detail_open"
    );

    // Re-enter detail then Esc closes narrow_detail_open too.
    app.handle_event(key(KeyCode::Enter));
    assert!(app.narrow_detail_open);
    app.handle_event(key(KeyCode::Esc));
    assert_eq!(app.flow_focus, FlowFocus::List);
    assert!(!app.narrow_detail_open);

    // Narrow Board (<82 cols): hidden Projects sidebar is skipped by Tab / Shift+Tab.
    app.mode = UiMode::Board;
    app.board.focus = BoardFocus::TopBar;
    let _ = render_lines(&mut app, 76, 24);
    assert!(!app.board.projects_visible);
    app.handle_event(key(KeyCode::Tab));
    assert_eq!(app.board.focus, BoardFocus::Kanban);
    app.handle_event(key(KeyCode::BackTab));
    assert_eq!(app.board.focus, BoardFocus::TopBar);
}

#[test]
fn v81_async_ack_no_focus_hijack_req_upgrade_migration_and_ledger_error_unavailable() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "First thread").unwrap();
    store.claim(&router_ctx("c-a1"), 8).unwrap();
    store
        .reply(
            &router_ctx("r-a1"),
            U1,
            "Reply 1",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("f-a1"), U1).unwrap();

    store.submit(U2, "Second thread").unwrap();
    store.claim(&router_ctx("c-a2"), 8).unwrap();
    store
        .reply(
            &router_ctx("r-a2"),
            U2,
            "Reply 2",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx("f-a2"), U2).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store.clone(), backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // 1. Start sending on Thread 1, then immediately switch user focus to Thread 2 before ACK arrives.
    let t1_id = app.snapshot.threads[0].id.clone();
    let t2_id = app.snapshot.threads[1].id.clone();
    app.selected_thread_id = Some(t1_id.clone());
    app.flow_focus = FlowFocus::Composer;
    app.composer.insert("Follow up on T1");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    let sent_mid = reqs
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SubmitRouter { message_id, .. } => Some(message_id.clone()),
            _ => None,
        })
        .expect("queued SubmitRouter");

    // User switches to Thread 2 before delayed ACK returns.
    app.selected_thread_id = Some(t2_id.clone());
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: sent_mid,
        result: Ok(SendAck {
            delivery: "submitted".to_owned(),
            user_seq: Some(3),
            session_id: None,
            message_id: "ack-mid".to_owned(),
        }),
    });
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(t2_id.as_str()),
        "Delayed SendResult must NOT hijack focus away from Thread 2 back to Thread 1"
    );

    // 2. `req:<mid>` upgrade to canonical `task:<tid>` atomically migrates draft & overrides!
    store.submit(U3, "Promote me into task").unwrap();
    refresh(&mut app, &db_path, Some(&client));

    let old_req_tid = format!("req:{U3}");
    app.selected_thread_id = Some(old_req_tid.clone());
    app.sync_composer_draft_target();
    app.composer.insert("Unsent follow-up draft");
    app.tasks_drawer_open.insert(old_req_tid.clone(), true);
    app.run_collapse_overrides
        .insert((old_req_tid.clone(), 1), false);

    store.claim(&router_ctx_turn("turn-u3", "c-u3"), 8).unwrap();
    let src3 = store
        .source(&router_ctx_turn("turn-u3", "s-u3"), U3)
        .unwrap();
    let task3 = store
        .create_task("Upgraded task", "Goal", &json!([]), "demo", &src3, "todo")
        .unwrap();
    let task3_id = task3["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-u3", "r-u3"),
            U3,
            "Task created.",
            "answer",
            Some(&task3_id),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-u3", "f-u3"), U3)
        .unwrap();

    let new_task_tid = "project:demo".to_owned();
    refresh(&mut app, &db_path, Some(&client));
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(new_task_tid.as_str()),
        "req:<mid> must upgrade smoothly to project:<scope>"
    );
    assert_eq!(
        app.composer.text(),
        "Unsent follow-up draft",
        "Composer draft must survive req:<mid> -> project:<scope> upgrade"
    );
    assert_eq!(app.tasks_drawer_open.get(&new_task_tid), Some(&true));
    assert_eq!(
        app.run_collapse_overrides.get(&(new_task_tid.clone(), 1)),
        Some(&false)
    );

    // 3. `!ledger_ok` error snapshot preserves selection & draft, sets ComposerTarget::Unavailable!
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(DataSnapshot {
        query_gen: 0,
        loaded: true,
        ledger_ok: false,
        ledger_error: Some("SQLITE_BUSY".to_owned()),
        ..DataSnapshot::default()
    })));
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(new_task_tid.as_str()),
        "Error snapshot must preserve selected_thread_id"
    );
    assert!(
        matches!(
            flow_composer_target(&app),
            ComposerTarget::Unavailable { .. }
        ),
        "Ledger failure must disable Composer instead of silently downgrading to RouterNewThread"
    );
    app.flow_focus = FlowFocus::Composer;
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests()
            .into_iter()
            .all(|r| !matches!(r, WorkerRequest::SubmitRouter { .. })),
        "Unavailable Composer must not submit to RouterNewThread"
    );
    assert_eq!(
        app.composer.text(),
        "Unsent follow-up draft",
        "Draft must remain intact when sending is blocked by ledger error"
    );
}

#[test]
fn v81_transcript_cache_terminal_only_rerun_invalidation_and_strict_tool_call_id() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Cache lifecycle test").unwrap();
    store.claim(&router_ctx_turn("turn-c1", "c-c1"), 8).unwrap();
    let src = store
        .source(&router_ctx_turn("turn-c1", "s-c1"), U1)
        .unwrap();
    store
        .link_helper("h-cache-1", "helper-agent", "hm-1", "cache-helper", &src)
        .unwrap();
    store
        .helper_returned("h-cache-1", "Helper completed inspection")
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-c1", "r-c1"),
            U1,
            "Helper finished",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-c1", "f-c1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        // ToolCall call-2 has NO matching ToolResult, while ToolResult has call-1 (same name "bash")!
        st.helper_items = vec![
            json!({"kind": "tool_call", "tool_name": "bash", "tool_call_id": "call-1", "summary": "ls"}),
            json!({"kind": "tool_result", "tool_name": "bash", "tool_call_id": "call-1", "outcome": "ok", "output_preview": "ok"}),
            json!({"kind": "tool_call", "tool_name": "bash", "tool_call_id": "call-2", "summary": "cargo test"}),
        ];
        // Missing authoritative overlay initially!
        st.status_helpers.clear();
    }
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut cache = TranscriptCache::default();
    let mut query = RefreshQuery {
        mode: UiMode::Threads,
        inspect_targets: vec![("helper".to_owned(), "h-cache-1".to_owned())],
        ..RefreshQuery::default()
    };

    // 1. Missing overlay + unmatched tool_call_id => must NOT cache (both polls call inspect_session).
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &query, &mut cache);
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &query, &mut cache);
    assert_eq!(cache.len(), 0);
    assert_eq!(backend.state.lock().unwrap().inspected_calls.len(), 2);

    // 2. Add settled idle overlay, STILL keep call-2 unmatched => strict tool_call_id prevents caching!
    {
        let mut st = backend.state.lock().unwrap();
        st.status_helpers = vec![json!({
            "session_id": "h-cache-1",
            "host_status": "idle",
            "session_live": true,
            "tool_count": 2,
        })];
    }
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &query, &mut cache);
    assert_eq!(
        cache.len(),
        0,
        "Unmatched tool_call_id call-2 must NOT be satisfied by call-1 result of same tool name"
    );

    // 3. Complete call-2 with matching tool_call_id => now settled & cacheable!
    {
        let mut st = backend.state.lock().unwrap();
        st.helper_items.push(json!({
            "kind": "tool_result",
            "tool_name": "bash",
            "tool_call_id": "call-2",
            "outcome": "ok",
            "output_preview": "passed"
        }));
        st.inspected_calls.clear();
    }
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &query, &mut cache);
    assert_eq!(cache.len(), 1);
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        1,
        "Second idle poll with unchanged fingerprint must reuse cached settled transcript"
    );

    // 4. Transition to running, then back to idle -> forces invalidation and fresh fetch on idle!
    {
        let mut st = backend.state.lock().unwrap();
        st.status_helpers = vec![json!({
            "session_id": "h-cache-1",
            "host_status": "running",
            "live_activity": "Running new check",
            "session_live": true,
            "tool_count": 3,
        })];
    }
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &query, &mut cache);
    assert_eq!(cache.len(), 0);
    {
        let mut st = backend.state.lock().unwrap();
        st.status_helpers = vec![json!({
            "session_id": "h-cache-1",
            "host_status": "idle",
            "session_live": true,
            "tool_count": 3,
        })];
    }
    let calls_before = backend.state.lock().unwrap().inspected_calls.len();
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        calls_before + 1,
        "Run->idle transition must fetch final settled transcript"
    );

    // 5. Explicit SendAgent invalidates cached transcript.
    let _ = execute_request_with_cache(
        &db_path,
        Some(&client),
        WorkerRequest::SendAgent {
            target_kind: "helper".to_owned(),
            target_id: "h-cache-1".to_owned(),
            message_id: "dm-1".to_owned(),
            text: "re-check".to_owned(),
        },
        &mut query,
        &mut cache,
    );
    assert!(
        cache.len() <= MAX_TRANSCRIPT_CACHE_ENTRIES,
        "Cache must remain bounded"
    );
}

#[test]
fn v81_board_cross_column_exact_jump_multi_task_thread_lookup_mermaid_sources_and_narrow_merge() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Thread 1 owns TWO tasks: task_doing (`in_progress`) and task_done (`done`).
    store.submit(U1, "Build multi-task project").unwrap();
    store.claim(&router_ctx_turn("turn-b1", "c-b1"), 8).unwrap();
    let src1 = store
        .source(&router_ctx_turn("turn-b1", "s-b1"), U1)
        .unwrap();
    let t_doing = store
        .create_task(
            "Active task in Doing",
            "Goal diagram:\n```mermaid\ngraph LR\n  G1-->G2\n```",
            &json!(["Done cleanly"]),
            "demo-board",
            &src1,
            "in_progress",
        )
        .unwrap();
    let doing_id = t_doing["id"].as_str().unwrap().to_owned();

    let src2 = store
        .source(&router_ctx_turn("turn-b1", "s-b2"), U1)
        .unwrap();
    let t_done = store
        .create_task(
            "Shipped task in Done",
            "Goal Mermaid:\n```mermaid\ngraph TD\n  LeftA-->LeftB\n```",
            &json!(["Shipped"]),
            "demo-board",
            &src2,
            "in_progress",
        )
        .unwrap();
    let done_id = t_done["id"].as_str().unwrap().to_owned();

    // Attach report with its own Mermaid diagram to `t_done`, then transition to `done`.
    let src3 = store
        .source(&router_ctx_turn("turn-b1", "s-b3"), U1)
        .unwrap();
    let assign = store
        .create_assignment(&done_id, "rust-worker", &src3, "Ship it")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-done", eff1["id"].as_str(), Some("owner"))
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
            "ws-done",
            "rt1",
            "rc1",
            "ready",
            "Report Mermaid:\n```mermaid\ngraph LR\n  RightX-->RightY\n```",
            &Value::Null,
            None,
            &binding,
            true,
        )
        .unwrap();
    let src4 = store
        .source(&router_ctx_turn("turn-b1", "s-b4"), U1)
        .unwrap();
    store
        .update_task(&done_id, &json!({"status": "done"}), &src4)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-b1", "r-b1"),
            U1,
            "Both tasks tracked.",
            "answer",
            Some(&doing_id),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-b1", "f-b1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // 1. Jump directly to `done_id` while `Doing` column (col 2) is non-empty -> must land on col 4 (Done)!
    app.mode = UiMode::Board;
    app.board.selected_col = 2;
    app.board.selected_task_id = Some(done_id.clone());
    refresh(&mut app, &db_path, Some(&client));
    assert_eq!(
        app.board.selected_col, 4,
        "Cross-column jump to Done task must not be hijacked by non-empty Doing column"
    );
    assert_eq!(
        app.board.selected_task_id.as_deref(),
        Some(done_id.as_str())
    );

    // 2. Wide Board detail: left doc has MermaidSource::BoardLeft, right doc has MermaidSource::BoardRight!
    let _ = render_lines(&mut app, 130, 36);
    assert!(!app.board.detail_narrow_combined);
    let right_m_row = app.board.right_doc.doc.mermaid_rows[0].0;
    app.board.right_doc.jump_to_row(right_m_row);
    let _ = render_lines(&mut app, 130, 36);
    let right_mermaid = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::OpenMermaid {
                    source: MermaidSource::BoardRight,
                    ..
                })
            )
        })
        .expect("BoardRight Mermaid hit rect");
    click_at(&mut app, right_mermaid.x, right_mermaid.y);
    let mermaid_view = app.mermaid.as_ref().expect("opened BoardRight Mermaid");
    assert!(
        mermaid_view.source.contains("RightX-->RightY"),
        "Clicking BoardRight Mermaid must open report diagram, got: {}",
        mermaid_view.source
    );
    app.handle_event(key(KeyCode::Esc));

    // 3. Narrow Board (<60 cols): combined doc preserves BOTH Mermaids via append_doc with BoardCombined!
    let _ = render_lines(&mut app, 56, 40);
    assert!(app.board.detail_narrow_combined);
    assert_eq!(
        app.board.left_doc.doc.mermaid_blocks.len(),
        2,
        "Narrow Board merge must preserve both Goal and Report Mermaid blocks"
    );
    let report_mermaid_row = app.board.left_doc.doc.mermaid_rows[1].0;
    app.board.left_doc.jump_to_row(report_mermaid_row);
    let _ = render_lines(&mut app, 56, 40);
    let combined_report_mermaid = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::OpenMermaid {
                    source: MermaidSource::BoardCombined,
                    index: 1
                })
            )
        })
        .expect("BoardCombined second Mermaid hit rect");
    click_at(
        &mut app,
        combined_report_mermaid.x,
        combined_report_mermaid.y,
    );
    let combined_view = app
        .mermaid
        .as_ref()
        .expect("opened combined report Mermaid");
    assert!(
        combined_view.source.contains("RightX-->RightY"),
        "Second combined Mermaid must open report diagram, got: {}",
        combined_view.source
    );
    app.handle_event(key(KeyCode::Esc));

    // 4. Board -> Thread reverse lookup matches secondary task via `task_ids`!
    let _ = render_lines(&mut app, 130, 36);
    if let Some(thread) = app.snapshot.threads.first_mut() {
        thread.primary_task_id = Some(doing_id);
        thread.task_ids = vec![thread.primary_task_id.clone().unwrap(), done_id.clone()];
    }
    let open_thread_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::BoardViewInThreads(id) if id == &done_id))
        .expect("[Open Thread ↗] hit rect");
    click_at(&mut app, open_thread_btn.x, open_thread_btn.y);
    assert_eq!(app.mode, UiMode::Threads);
    assert!(
        app.selected_thread_id.is_some(),
        "Secondary task in thread.task_ids must resolve to owning Thread"
    );

    // 5. Missing Thread lookup stays on Board with honest warning toast instead of fabricating ghost bucket!
    app.mode = UiMode::Board;
    app.snapshot.threads.clear();
    let _ = render_lines(&mut app, 130, 36);
    let open_btn2 = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::BoardViewInThreads(_)))
        .expect("[Open Thread ↗] hit rect");
    click_at(&mut app, open_btn2.x, open_btn2.y);
    assert_eq!(app.mode, UiMode::Board);
    assert!(
        app.toast
            .as_ref()
            .is_some_and(|t| t.level == ToastLevel::Warning && t.text.contains("No Thread found"))
    );
}

#[test]
fn v81_offscreen_enter_guard_expand_budget_honest_copy_long_user_and_source_user() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Long (>12 line) user message in Chat + Mermaid diagram far above in history.
    let long_user_msg = (1..=18)
        .map(|i| format!("User requirement line {i:02}: verify verbatim folding"))
        .collect::<Vec<_>>()
        .join("\n");
    store.submit(U1, &long_user_msg).unwrap();
    store.claim(&router_ctx_turn("turn-u1", "c-u1"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("turn-u1", "r-u1"),
            U1,
            "Top diagram:\n```mermaid\ngraph LR\n  A-->B\n```\n",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-u1", "f-u1"), U1)
        .unwrap();

    // Add filler replies to push Mermaid off-screen above the viewport.
    for i in 2..=8 {
        let mid = format!("222222222222222222222222222222{i:02}");
        store.submit(&mid, &format!("Filler question {i}")).unwrap();
        let ctx_c = router_ctx_turn(&format!("turn-f{i}"), &format!("cf-{i}"));
        store.claim(&ctx_c, 8).unwrap();
        store
            .reply(
                &router_ctx_turn(&format!("turn-f{i}"), &format!("rf-{i}")),
                &mid,
                &format!("Filler reply {i}\nwith\nmultiple\nlines\nof\ntext"),
                "answer",
                None,
                None,
                None,
            )
            .unwrap();
        store
            .finish(
                &router_ctx_turn(&format!("turn-f{i}"), &format!("ff-{i}")),
                &mid,
            )
            .unwrap();
    }

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        // Verify `source: "user"` with `"Superagent assignment."` prefix is NOT misclassified as automation!
        st.helper_items = vec![
            json!({
                "kind": "user",
                "source": "user",
                "text": "Superagent assignment. Actually typed by a human user!",
                "position": 1
            }),
            json!({
                "kind": "assistant",
                "text": "Understood.",
                "position": 2
            }),
        ];
        // Tri-state `session_live: null` (unknown) must NEVER mark helper expired!
        st.status_helpers = vec![json!({
            "session_id": "h-tristate",
            "host_status": null,
            "session_live": null,
        })];
    }
    let _server = ChatIpcServer::start(store.clone(), backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.select_all_chat(true);
    refresh(&mut app, &db_path, Some(&client));

    // 1. At bottom of Chat, off-screen Mermaid at top must NOT open on Enter!
    let _ = render_lines(&mut app, 110, 22);
    assert!(
        app.chat.viewport.visible_mermaid_index().is_none(),
        "Off-screen Mermaid must not be returned by visible_mermaid_index"
    );
    // Add an unconfirmed Router message -> global Enter must NEVER trigger RetryUnconfirmed!
    app.local_unconfirmed
        .push(minicore_ext_superagent::ui::UnconfirmedMessage {
            target_kind: "router".to_owned(),
            target_id: "router".to_owned(),
            target_label: "Router".to_owned(),
            message_id: "unconf-guard-1".to_owned(),
            thread_id: None,
            origin_draft_key: DraftTargetKey::RouterNewThread,
            reply_target: None,
            text: "Do not auto retry on global Enter".to_owned(),
            draft_entry: None,
            error: "timeout".to_owned(),
            created_at: 1_700_000_000_000,
        });
    let _ = render_lines(&mut app, 110, 22);
    assert!(
        !matches!(
            app.chat.viewport.visible_primary_action(),
            Some(DetailActionKind::RetryUnconfirmed(_) | DetailActionKind::DismissUnconfirmed(_))
        ),
        "visible_primary_action must never return RetryUnconfirmed or DismissUnconfirmed"
    );
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests()
            .into_iter()
            .all(|r| !matches!(r, WorkerRequest::SubmitRouter { .. })),
        "Global Enter must never trigger RetryUnconfirmed"
    );
    assert!(app.mermaid.is_none());

    // 2. Scroll to top to see long (>12 line) user message #U1 and toggle it open & closed!
    app.local_unconfirmed.clear();
    app.chat.viewport.jump_to_top();
    let (_, top_lines) = render_lines(&mut app, 110, 26);
    let top_screen = top_lines.join("\n");
    assert!(
        top_screen.contains("more lines") && !top_screen.contains("User requirement line 18"),
        "Long user message (>12 rows) should fold by default:\n{top_screen}"
    );
    let toggle_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleUserMessage(_))
            )
        })
        .expect("ToggleUserMessage hit rect");
    click_at(&mut app, toggle_rect.x, toggle_rect.y);
    let (_, expanded_lines) = render_lines(&mut app, 110, 32);
    let expanded_screen = expanded_lines.join("\n");
    assert!(
        expanded_screen.contains("User requirement line 18"),
        "Clicking folded long user message must expand all lines in place:\n{expanded_screen}"
    );

    // 3. Honest clipboard copy callback: drag sets pending_copy without prematurely faking "Copied".
    app.toast = None;
    let copy_row = expanded_lines
        .iter()
        .position(|l| l.contains("User requirement line 01"))
        .expect("user line 01") as u16;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: app.chat.viewport.area.x,
        row: copy_row,
        modifiers: KeyModifiers::NONE,
    }));
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Drag(MouseButton::Left),
        column: app.chat.viewport.area.right().saturating_sub(2),
        row: copy_row,
        modifiers: KeyModifiers::NONE,
    }));
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: app.chat.viewport.area.right().saturating_sub(2),
        row: copy_row,
        modifiers: KeyModifiers::NONE,
    }));
    let pending = app.take_pending_copy().expect("pending_copy queued");
    assert!(
        app.toast.is_none(),
        "UiApp must not fake 'Copied' toast before clipboard command actually completes"
    );
    let pending_chars = pending.chars().count();
    app.on_copy_result(pending_chars, Err("pbcopy failed".to_owned()));
    assert!(
        app.toast
            .as_ref()
            .is_some_and(|t| t.level == ToastLevel::Error && t.text.contains("Copy failed"))
    );
    app.on_copy_result(pending_chars, Ok(CopyMethod::Osc52));
    assert!(app.toast.as_ref().is_some_and(|t| {
        t.level == ToastLevel::Info && t.text == format!("Sent {pending_chars} chars via OSC 52")
    }));
    app.on_copy_result(pending_chars, Ok(CopyMethod::Native));
    assert!(app.toast.as_ref().is_some_and(|t| {
        t.level == ToastLevel::Success && t.text == format!("Copied {pending_chars} chars")
    }));

    // 4. `source: "user"` with `"Superagent assignment."` renders as User card (NOT automation `← From [auto:...]`),
    //    AND tri-state `session_live: None` does NOT mark helper expired!
    let mut tr_doc = minicore_ext_superagent::ui::layout::RenderedDoc::default();
    let tr = minicore_ext_superagent::ui::data::SessionTranscript {
        kind: "helper".to_owned(),
        session_id: "h-tristate".to_owned(),
        items: vec![minicore_ext_superagent::ui::StreamItem {
            kind: minicore_ext_superagent::ui::StreamItemKind::User {
                source: Some("user".to_owned()),
                automation_id: None,
                text: "Superagent assignment. Actually typed by a human user!".to_owned(),
                state: None,
            },
            position: Some(1),
            timestamp_ms: Some(1_700_000_000_000),
        }],
        ..Default::default()
    };
    let empty_g = std::collections::HashSet::new();
    let empty_u = std::collections::HashSet::new();
    minicore_ext_superagent::ui::stream::render_session_transcript_into(
        &mut tr_doc,
        &tr,
        80,
        false,
        "test-scope",
        &empty_g,
        &empty_g,
        &empty_g,
        &empty_u,
        &TimeZone::UTC,
        &app.theme,
    );
    let tr_text = tr_doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !tr_text.contains("← From [auto"),
        "Explicit source='user' must NEVER be misclassified as automation:\n{tr_text}"
    );
    assert!(tr_text.contains("Actually typed by a human user!"));

    // Tri-state session_live: None -> NOT expired!
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "h-tristate".to_owned(),
            SessionLiveOverlay {
                host_status: None,
                session_live: None,
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };
    let dummy_thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "helper:h-tristate".to_owned(),
        kind: ThreadKind::Adhoc,
        title: "Tri-state helper".to_owned(),
        scope: None,
        status: "done".to_owned(),
        needs_you: false,
        active: false,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 1,
        report_count: 0,
        latest_request_id: U1.to_owned(),
        first_user_seq: 1,
        last_user_seq: 1,
        primary_task_id: None,
        primary_worker_id: None,
        primary_worker_session_id: None,
        primary_helper_session_id: Some("h-tristate".to_owned()),
        executor_label: "Helper".to_owned(),
        updated_at: 1_700_000_000_000,
        request_ids: vec![U1.to_owned()],
        task_ids: Vec::new(),
        custom_title: None,
        archived_at: None,
    };
    let dummy_step = WorkflowStepRow {
        id: "step-h-tristate".to_owned(),
        stage: StepStage::Execute,
        title: "Helper".to_owned(),
        summary: "done".to_owned(),
        status: "returned".to_owned(),
        badge: None,
        target_kind: "helper".to_owned(),
        target_ref: Some("h-tristate".to_owned()),
        secondary_ref: Some("mem".to_owned()),
        timestamp_ms: Some(1_700_000_000_000),
        duration_ms: None,
        detail_text: None,
        run_turn_id: None,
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
    };
    assert!(
        !is_helper_step_expired(&app, &dummy_thread, &dummy_step),
        "session_live=None (unknown) must NEVER be marked expired"
    );

    // 5. 7+ expanded steps exceed MAX_INSPECT_TARGETS (6): budget-exceeded step shows honest limit notice!
    let mut runs = Vec::new();
    for i in 1..=7 {
        let sid = format!("h-budget-{i}");
        let step_id = format!("step-budget-{i}");
        app.expanded_steps.insert(step_id.clone());
        runs.push(minicore_ext_superagent::store::WorkflowRunRow {
            run_seq: i,
            request_id: format!("req-b-{i}"),
            user_seq: i as i64,
            trigger_kind: "manual".to_owned(),
            trigger_label: format!("Run {i}"),
            status: "done".to_owned(),
            started_at: 1_700_000_000_000 + (i as i64 * 1000),
            finished_at: Some(1_700_000_000_500 + (i as i64 * 1000)),
            steps: vec![WorkflowStepRow {
                id: step_id,
                stage: StepStage::Execute,
                title: format!("Helper {i}"),
                summary: "ok".to_owned(),
                status: "done".to_owned(),
                badge: None,
                target_kind: "helper".to_owned(),
                target_ref: Some(sid),
                secondary_ref: None,
                timestamp_ms: Some(1_700_000_000_000),
                duration_ms: None,
                detail_text: None,
                run_turn_id: None,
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
            }],
            rollup: empty_rollup(),
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        });
        // Force all 7 runs expanded so all 7 steps are visible!
        app.run_collapse_overrides
            .insert(("thread-budget".to_owned(), i), true);
    }
    let budget_thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "thread-budget".to_owned(),
        run_count: 7,
        primary_helper_session_id: None,
        ..dummy_thread
    };
    assert!(is_run_expanded(&app, "thread-budget", &runs[0], 7));
    app.all_chat_selected = false;
    app.selected_thread_id = Some("thread-budget".to_owned());
    app.snapshot.threads = vec![budget_thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(
        minicore_ext_superagent::store::ThreadWorkflowDetail {
            thread: budget_thread,
            triggers: Vec::new(),
            task_dossier: None,
            tasks: Vec::new(),
            helpers: Vec::new(),
            runs,
            memories: Vec::new(),
            reports: Vec::new(),
        },
    ));
    app.snapshot.session_transcripts.clear();
    assert_eq!(app.active_inspect_targets().len(), MAX_INSPECT_TARGETS);
    assert!(
        !app.is_inspect_target_budgeted("helper", "h-budget-1"),
        "Oldest 7th expanded step must fall outside MAX_INSPECT_TARGETS=6 budget"
    );
    app.process_doc.scroll_top = 0;
    let (_, budget_lines) = render_lines(&mut app, 130, 60);
    let budget_screen = budget_lines.join("\n");
    assert!(
        budget_screen.contains("Expand limit reached"),
        "Budget-exceeded expanded step must show honest expand limit message instead of permanent Loading:\n{budget_screen}"
    );
}

#[test]
fn v81_review_closure_clipboard_return_stack_upgrade_strict_selection_tristate_and_cache_reentry() {
    // 1. Finding #1: Honest clipboard outcome distinguishes Native vs Osc52 vs Error.
    let mut copy_app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    copy_app.on_copy_result(42, Ok(CopyMethod::Native));
    assert_eq!(
        copy_app.toast.as_ref().map(|t| (t.level, t.text.as_str())),
        Some((ToastLevel::Success, "Copied 42 chars"))
    );
    copy_app.on_copy_result(42, Ok(CopyMethod::Osc52));
    assert_eq!(
        copy_app.toast.as_ref().map(|t| (t.level, t.text.as_str())),
        Some((ToastLevel::Info, "Sent 42 chars via OSC 52"))
    );
    copy_app.on_copy_result(
        42,
        Err("clipboard unavailable in embedded panel (no DISPLAY/WAYLAND_DISPLAY)".to_owned()),
    );
    assert!(copy_app.toast.as_ref().is_some_and(|t| {
        t.level == ToastLevel::Error
            && t.text.contains("Copy failed:")
            && t.text.contains("embedded panel")
    }));

    // 2. Finding #3: A (req:<U1>) -> AllChat -> A upgrades to task:<tid> while in AllChat -> Esc
    //    migrates return_stack and lands on upgraded task:<tid> (not stale req:<U1> or Thread B);
    //    AND an explicit missing selected_thread_id NEVER falls back to another Thread!
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Seed Thread B first (completed task) so there is always another high-priority Thread present.
    store.submit(U2, "Thread B unrelated task").unwrap();
    store.claim(&router_ctx_turn("turn-b", "c-b"), 8).unwrap();
    let src_b = store.source(&router_ctx_turn("turn-b", "s-b"), U2).unwrap();
    let task_b = store
        .create_task(
            "Thread B task",
            "Goal B",
            &json!([]),
            "proj-b",
            &src_b,
            "todo",
        )
        .unwrap();
    let task_b_id = task_b["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-b", "r-b"),
            U2,
            "Thread B ready.",
            "answer",
            Some(&task_b_id),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("turn-b", "f-b"), U2).unwrap();

    // Submit Thread A (initially bucketed as req:<U1>).
    store.submit(U1, "Thread A pending upgrade").unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store.clone(), backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    let old_req_tid = format!("req:{U1}");
    app.selected_thread_id = Some(old_req_tid.clone());
    app.all_chat_selected = false;
    app.sync_composer_draft_target();
    app.composer.insert("Follow-up draft for Thread A");
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 130, 36);

    // Jump from Thread A to AllChat via the real `[Chat ↗]` trigger action (pushes FlowReturn::Thread(old_req_tid)).
    let open_chat_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::OpenChat(_))))
        .expect("OpenChat hit rect on Thread A");
    click_at(&mut app, open_chat_rect.x, open_chat_rect.y);
    assert!(app.all_chat_selected, "Must enter AllChat");
    assert!(
        app.has_thread_return_target(),
        "return_stack must hold Thread A"
    );

    // While the user is in AllChat, Thread A upgrades from `req:<U1>` to `task:<task_a_id>`.
    store.claim(&router_ctx_turn("turn-a", "c-a"), 8).unwrap();
    let src_a = store.source(&router_ctx_turn("turn-a", "s-a"), U1).unwrap();
    let task_a = store
        .create_task(
            "Thread A upgraded",
            "Goal A",
            &json!([]),
            "proj-a",
            &src_a,
            "todo",
        )
        .unwrap();
    let task_a_id = task_a["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-a", "r-a"),
            U1,
            "Upgraded Thread A.",
            "answer",
            Some(&task_a_id),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("turn-a", "f-a"), U1).unwrap();
    let new_task_a_tid = "project:proj-a".to_owned();

    // Authoritative snapshot arrives WHILE still viewing AllChat — must migrate return_stack & drafts!
    refresh(&mut app, &db_path, Some(&client));
    assert!(app.all_chat_selected, "Snapshot must keep user in AllChat");

    // Press Esc to return from AllChat -> must land on upgraded `task:<task_a_id>` with draft intact!
    app.handle_event(key(KeyCode::Esc));
    assert!(!app.all_chat_selected, "Esc must return from AllChat");
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(new_task_a_tid.as_str()),
        "Esc return from AllChat must land on upgraded canonical task:<id>, never stale req:<mid> or Thread B"
    );
    assert_eq!(
        app.selected_thread_row().map(|t| t.id.as_str()),
        Some(new_task_a_tid.as_str())
    );
    assert_eq!(
        app.composer.text(),
        "Follow-up draft for Thread A",
        "Unsent draft for Thread A must survive background upgrade while in AllChat"
    );

    // Explicit missing selected_thread_id must NEVER fall back to Thread B and must block sending!
    app.selected_thread_id = Some("task:nonexistent-thread".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some("task:nonexistent-thread"),
        "reconcile_after_snapshot must not silently overwrite explicit missing thread ID with another thread"
    );
    assert!(
        app.selected_thread_row().is_none(),
        "selected_thread_row must return None for explicit missing ID instead of falling back to Thread B"
    );
    assert!(
        matches!(
            flow_composer_target(&app),
            ComposerTarget::Unavailable { .. }
        ),
        "Missing explicit Thread selection must disable Composer as Unavailable"
    );
    app.flow_focus = FlowFocus::Composer;
    app.composer.insert("Do not misroute to Thread B");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests()
            .into_iter()
            .all(|r| !matches!(r, WorkerRequest::SubmitRouter { .. })),
        "Must never submit message to another Thread when selected_thread_id is missing"
    );

    // 3. Finding #4 (Frontend): session_live == None + transport context_error ("connection closed")
    //    must NOT mark helper expired, whereas explicit "session not found" or session_live == Some(false) does.
    let helper_thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "helper:h-conn-err".to_owned(),
        kind: ThreadKind::Adhoc,
        title: "Transport error helper".to_owned(),
        scope: None,
        status: "done".to_owned(),
        needs_you: false,
        active: false,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 1,
        report_count: 0,
        latest_request_id: U1.to_owned(),
        first_user_seq: 1,
        last_user_seq: 1,
        primary_task_id: None,
        primary_worker_id: None,
        primary_worker_session_id: None,
        primary_helper_session_id: Some("h-conn-err".to_owned()),
        executor_label: "Helper".to_owned(),
        updated_at: 1_700_000_000_000,
        request_ids: vec![U1.to_owned()],
        task_ids: Vec::new(),
        custom_title: None,
        archived_at: None,
    };
    let helper_step = WorkflowStepRow {
        id: "step-h-conn-err".to_owned(),
        stage: StepStage::Execute,
        title: "Helper".to_owned(),
        summary: "done".to_owned(),
        status: "returned".to_owned(),
        badge: None,
        target_kind: "helper".to_owned(),
        target_ref: Some("h-conn-err".to_owned()),
        secondary_ref: Some("mem".to_owned()),
        timestamp_ms: Some(1_700_000_000_000),
        duration_ms: None,
        detail_text: None,
        run_turn_id: None,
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
    };
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "h-conn-err".to_owned(),
            SessionLiveOverlay {
                host_status: None,
                session_live: None,
                context_error: Some("connection closed".to_owned()),
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };
    assert!(
        !is_helper_step_expired(&app, &helper_thread, &helper_step),
        "session_live=None with generic 'connection closed' transport error must NOT mark helper expired"
    );
    app.snapshot
        .router_status
        .session_overlays
        .get_mut("h-conn-err")
        .unwrap()
        .context_error = Some("session not found".to_owned());
    assert!(
        is_helper_step_expired(&app, &helper_thread, &helper_step),
        "Explicit 'session not found' error must mark helper expired"
    );

    // 4. Finding #5: Re-entering an inspect target forces an authoritative refresh,
    //    and offline/status_error clears TranscriptCache so reconnect refetches.
    {
        let mut st = backend.state.lock().unwrap();
        st.helper_items = vec![json!({
            "kind": "assistant",
            "text": "Settled helper summary"
        })];
        st.status_helpers = vec![json!({
            "session_id": "h-reentry",
            "host_status": "idle",
            "session_live": true,
            "tool_count": 1,
        })];
        st.inspected_calls.clear();
    }
    let mut cache = TranscriptCache::default();
    let target_query = RefreshQuery {
        mode: UiMode::Threads,
        inspect_targets: vec![("helper".to_owned(), "h-reentry".to_owned())],
        ..RefreshQuery::default()
    };
    let empty_query = RefreshQuery {
        mode: UiMode::Threads,
        inspect_targets: Vec::new(),
        ..RefreshQuery::default()
    };

    // Initial entry -> authoritative fetch (1) and cached.
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &target_query, &mut cache);
    assert_eq!(cache.len(), 1);
    assert_eq!(backend.state.lock().unwrap().inspected_calls.len(), 1);

    // Steady poll while staying in inspect_targets -> cache hit (still 1).
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &target_query, &mut cache);
    assert_eq!(backend.state.lock().unwrap().inspected_calls.len(), 1);

    // Collapse / leave target, then re-enter -> MUST bypass cache for authoritative first read (2)!
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &empty_query, &mut cache);
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &target_query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        2,
        "Re-entering an inspect target after leaving must force an authoritative refresh"
    );
    // Subsequent steady poll hits cache again (still 2).
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &target_query, &mut cache);
    assert_eq!(backend.state.lock().unwrap().inspected_calls.len(), 2);

    // Status error clears cache immediately; recovery refetches (3).
    backend.state.lock().unwrap().status_error = Some("host unreachable".to_owned());
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &target_query, &mut cache);
    assert_eq!(
        cache.len(),
        0,
        "Router status error must clear TranscriptCache"
    );
    backend.state.lock().unwrap().status_error = None;
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &target_query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        3,
        "Reconnecting after status error must fetch fresh transcript"
    );
    assert_eq!(cache.len(), 1);

    // Offline (`client: None`) also clears cache; next online poll refetches (4).
    let _ = load_snapshot_with_cache(&db_path, None, &target_query, &mut cache);
    assert_eq!(
        cache.len(),
        0,
        "Offline snapshot (`client: None`) must clear TranscriptCache"
    );
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &target_query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        4,
        "Online poll after offline gap must fetch fresh transcript"
    );
}

#[test]
fn v9_done_task_shows_accepted_report_never_stale_and_no_manual_watching_row() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Ship calculator library").unwrap();
    store
        .claim(&router_ctx_turn("turn-v9-done", "c1"), 8)
        .unwrap();
    let src = store
        .source(&router_ctx_turn("turn-v9-done", "s1"), U1)
        .unwrap();
    let task = store
        .create_task(
            "Calculator core",
            "Implement add/sub",
            &json!(["Unit tests pass"]),
            "calc-done",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assign_src = store
        .source(&router_ctx_turn("turn-v9-done", "a1"), U1)
        .unwrap();
    let assign = store
        .create_assignment(&tid, "sa-worker", &assign_src, "Build calc")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-v9-done", eff1["id"].as_str(), Some("owner"))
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
            "ws-v9-done",
            "turn-w-done",
            "call-w-done",
            "ready",
            "All calculator tests pass.",
            &json!(["cargo test ok"]),
            None,
            &binding,
            true,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-v9-done", "r1"),
            U1,
            "Ready for review.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v9-done", "f1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);
    // Approve via locked IPC contract with expected_revision -> transitions to `done` while report stays current!
    let ledger_pre = ReadOnlyLedger::open(&db_path).unwrap();
    let task_rev = ledger_pre
        .board_task_detail(&tid)
        .unwrap()
        .unwrap()
        .task
        .revision;
    client.approve_task(&tid, task_rev).unwrap();

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread_id = "project:calc-done".to_owned();
    app.selected_thread_id = Some(thread_id.clone());
    refresh(&mut app, &db_path, Some(&client));

    // Done task Report card in RESULTS must show `(accepted ✓)` and never `(stale)`,
    // and omit legacy `Watching: Manual (on-demand)` and `Task Contract`.
    let (_, lines) = render_lines(&mut app, 140, 36);
    let screen = lines.join("\n");
    assert!(
        screen.contains("(accepted ✓)"),
        "Done task must show accepted report badge:\n{screen}"
    );
    assert!(
        !screen.contains("(stale)"),
        "Done task with current ready report must NOT falsely show (stale):\n{screen}"
    );
    assert!(
        !screen.contains("Watching: Manual (on-demand)") && !screen.contains("Task Contract"),
        "Thread with empty triggers must omit Watching: Manual (on-demand):\n{screen}"
    );

    // Expanding the Tasks drawer + individual task item must also show accepted report (never stale).
    app.tasks_drawer_open.insert(thread_id, true);
    app.expanded_task_ids.insert(tid.clone());
    let (_, exp_lines) = render_lines(&mut app, 140, 42);
    let exp_screen = exp_lines.join("\n");
    assert!(
        exp_screen.contains("Latest Report: ready (accepted ✓)") && !exp_screen.contains("stale"),
        "Expanded Tasks drawer item on done task must show accepted badge without stale:\n{exp_screen}"
    );

    // Board detail report pane must also render `Latest Report: ready (accepted ✓)` and never `stale`.
    app.mode = UiMode::Board;
    app.board.selected_task_id = Some(tid);
    refresh(&mut app, &db_path, Some(&client));
    let (_, board_lines) = render_lines(&mut app, 140, 36);
    let board_screen = board_lines.join("\n");
    assert!(
        board_screen.contains("Latest Report: ready (accepted ✓)")
            && !board_screen.contains("stale"),
        "Board detail for done task must show accepted badge without stale:\n{board_screen}"
    );
}

#[test]
fn v9_multi_task_contract_clean_composer_submit_and_one_click_approve_rework() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Build auth + billing services").unwrap();
    store
        .claim(&router_ctx_turn("turn-v9-multi", "c1"), 8)
        .unwrap();
    let src1 = store
        .source(&router_ctx_turn("turn-v9-multi", "s1"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Auth service",
            "JWT verification",
            &json!(["Validates RS256"]),
            "suite-v9",
            &src1,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let assign_src1 = store
        .source(&router_ctx_turn("turn-v9-multi", "a1"), U1)
        .unwrap();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &assign_src1, "Build auth")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-v9-m1", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let bind1 = store
        .report_binding(&aid1, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-v9-m1",
            "t-m1",
            "c-m1",
            "ready",
            "Auth verified.",
            &Value::Null,
            None,
            &bind1,
            true,
        )
        .unwrap();

    let src2 = store
        .source(&router_ctx_turn("turn-v9-multi", "s2"), U1)
        .unwrap();
    let t2 = store
        .create_task(
            "Billing ledger",
            "Double-entry accounting",
            &json!(["Balanced tx"]),
            "suite-v9",
            &src2,
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("turn-v9-multi", "r1"),
            U1,
            "Created both tasks.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v9-multi", "f1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // Multi-task Project Thread must show `Tasks (2 · ◆1 review)` drawer toggle,
    // expanding lists both tasks with `[✓ Approve]` and `[↺ Rework]` buttons!
    let (_, lines) = render_lines(&mut app, 140, 40);
    let screen = lines.join("\n");
    assert!(
        !screen.contains("Task Contract")
            && screen.contains("Tasks (2")
            && screen.contains("◆1 review"),
        "Multi-task header must show Tasks drawer toggle and review badge (zero Task Contract):\n{screen}"
    );
    let tasks_btn = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleTasksDrawer)
            )
        })
        .expect("▸ Tasks drawer hit rect");
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    let (_, drawer_lines) = render_lines(&mut app, 140, 42);
    let drawer_screen = drawer_lines.join("\n");
    assert!(
        drawer_screen.contains("TASKS (2)")
            && drawer_screen.contains("Auth service")
            && drawer_screen.contains("Billing ledger"),
        "Expanded Tasks drawer must list all associated tasks:\n{drawer_screen}"
    );
    assert!(
        drawer_screen.contains("[✓ Approve]") && drawer_screen.contains("[↺ Rework]"),
        "Review task must expose one-click [✓ Approve] and [↺ Rework] buttons:\n{drawer_screen}"
    );

    // Clicking `[↺ Rework]` focuses Composer and pre-fills context draft for the review task.
    let rework_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ReworkTask { task_id }) if task_id == &tid1
            )
        })
        .expect("[↺ Rework] hit rect");
    click_at(&mut app, rework_rect.x + 1, rework_rect.y);
    assert_eq!(app.flow_focus, FlowFocus::Composer);
    let prefill = app.composer.display();
    assert!(
        prefill.contains(&tid1[..8]) && prefill.contains("Rework"),
        "Rework action must prefill concise rework prompt in Composer: {prefill}"
    );
    // Clear rework draft and test clean ThreadFollowUp submission (NO `[Project: ...]` prefix).
    app.composer.clear();
    type_str(&mut app, "Please add retry jitter");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    let submit_req = reqs
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SubmitRouter {
                text, thread_id, ..
            } => Some((text.clone(), thread_id.clone())),
            _ => None,
        })
        .expect("SubmitRouter request emitted");
    assert_eq!(submit_req.0, "Please add retry jitter");
    assert!(
        !submit_req.0.contains("[Project:"),
        "Composer follow-up must NEVER forge [Project: ...] text prefix"
    );
    assert!(submit_req.1.is_some());

    // Clicking `[✓ Approve]` dispatches `WorkerRequest::ApproveTask` and transitions task to `done`!
    let (_, _) = render_lines(&mut app, 140, 40);
    let approve_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ApproveTask {
                    task_id,
                    expected_revision,
                    ..
                }) if task_id == &tid1 && *expected_revision >= 1
            )
        })
        .expect("[✓ Approve] hit rect");
    click_at(&mut app, approve_rect.x + 1, approve_rect.y);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    let ledger = ReadOnlyLedger::open(&db_path).unwrap();
    let dos = ledger.board_task_detail(&tid1).unwrap().unwrap();
    assert_eq!(
        dos.task.status, "done",
        "[✓ Approve] must approve review task to done via IPC"
    );
    assert!(
        !tid2.is_empty(),
        "Second task remains tracked on the same thread"
    );
}

#[test]
fn v9_composer_slash_commands_unknown_interception_and_double_slash_escape() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Slash command test thread").unwrap();
    store
        .claim(&router_ctx_turn("turn-v9-slash", "c1"), 8)
        .unwrap();
    let src = store
        .source(&router_ctx_turn("turn-v9-slash", "s1"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Slash review task",
            "Goal",
            &json!(["Done"]),
            "slash-proj",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = t1["id"].as_str().unwrap().to_owned();
    let assign_src = store
        .source(&router_ctx_turn("turn-v9-slash", "a1"), U1)
        .unwrap();
    let a1 = store
        .create_assignment(&tid, "sa-worker", &assign_src, "Work")
        .unwrap();
    let aid = a1["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-slash", eff1["id"].as_str(), Some("owner"))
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
            "ws-slash",
            "t-sl",
            "c-sl",
            "ready",
            "Ready",
            &Value::Null,
            None,
            &binding,
            true,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-v9-slash", "r1"),
            U1,
            "Ready.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v9-slash", "f1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let _ = app.drain_requests();
    app.flow_focus = FlowFocus::Composer;

    // 1. Unknown `/foo` is intercepted, NEVER emits SubmitRouter, restores draft, and warns!
    type_str(&mut app, "/foo bar");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        !reqs
            .iter()
            .any(|r| matches!(r, WorkerRequest::SubmitRouter { .. })),
        "Unknown slash command must never be sent to Router"
    );
    assert_eq!(
        app.composer.display().trim(),
        "/foo bar",
        "Unknown slash command must be restored into Composer"
    );
    assert_eq!(
        app.toast.as_ref().map(|t| t.level),
        Some(ToastLevel::Warning)
    );
    assert!(
        app.toast
            .as_ref()
            .unwrap()
            .text
            .contains("Unknown command '/foo'"),
        "Warning toast must explain unknown command"
    );

    // 2. `/clear` empties Composer without sending to Router.
    app.composer.clear();
    type_str(&mut app, "/clear");
    app.handle_event(key(KeyCode::Enter));
    assert!(app.composer.is_empty());
    assert!(app.drain_requests().is_empty());

    // 3. `/board` switches to Board; `/chat` switches back to pinned All Chat.
    type_str(&mut app, "/board");
    app.handle_event(key(KeyCode::Enter));
    assert_eq!(app.mode, UiMode::Board);
    assert!(
        !app.drain_requests()
            .iter()
            .any(|r| matches!(r, WorkerRequest::SubmitRouter { .. }))
    );

    app.mode = UiMode::Threads;
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/chat");
    app.handle_event(key(KeyCode::Enter));
    assert!(app.all_chat_selected);
    assert!(
        !app.drain_requests()
            .iter()
            .any(|r| matches!(r, WorkerRequest::SubmitRouter { .. }))
    );

    // Select the project thread again to test thread-scoped slash commands.
    app.all_chat_selected = false;
    app.selected_thread_id = Some("project:slash-proj".to_owned());
    app.flow_focus = FlowFocus::Composer;
    let _ = app.drain_requests();

    // 4. `/approve` dispatches ApproveTask with exact expected_revision (not SubmitRouter).
    type_str(&mut app, "/approve");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::ApproveTask {
                task_id,
                expected_revision,
                ..
            } if task_id == &tid && *expected_revision >= 1
        )),
        "/approve must dispatch ApproveTask: {reqs:?}"
    );
    assert!(
        !reqs
            .iter()
            .any(|r| matches!(r, WorkerRequest::SubmitRouter { .. }))
    );

    // 5. `/rename Custom Title` dispatches RenameThread.
    type_str(&mut app, "/rename Custom Title");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::RenameThread { title: Some(t), .. } if t == "Custom Title"
        )),
        "/rename must dispatch RenameThread: {reqs:?}"
    );

    // 6. `/archive` dispatches ArchiveThread(archived: true) and `/archived` toggles include_archived.
    type_str(&mut app, "/archive");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        reqs.iter()
            .any(|r| matches!(r, WorkerRequest::ArchiveThread { archived: true, .. })),
        "/archive must dispatch ArchiveThread(true): {reqs:?}"
    );
    assert!(!app.include_archived);
    type_str(&mut app, "/archived");
    app.handle_event(key(KeyCode::Enter));
    assert!(app.include_archived);
    let _ = app.drain_requests();

    // 7. `//literal /cmd` strips ONLY the first `/` and sends `/literal /cmd` to Router!
    type_str(&mut app, "//literal /cmd");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SubmitRouter { text, .. } if text == "/literal /cmd"
        )),
        "`//` escape must strip first slash and send literal text: {reqs:?}"
    );

    // 8. `/quit` sets should_quit = true without sending to Router.
    assert!(!app.should_quit);
    type_str(&mut app, "/quit");
    app.handle_event(key(KeyCode::Enter));
    assert!(app.should_quit);
    assert!(
        !app.drain_requests()
            .iter()
            .any(|r| matches!(r, WorkerRequest::SubmitRouter { .. }))
    );
}

#[test]
fn v9_project_memory_in_threads_and_board_forget_and_readonly_guard() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Build API gateway").unwrap();
    store
        .claim(&router_ctx_turn("turn-v9-mem", "c1"), 8)
        .unwrap();
    let src = store
        .source(&router_ctx_turn("turn-v9-mem", "s1"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Gateway routing",
            "Proxy HTTP/2",
            &json!(["Zero panics"]),
            "gw-mem",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = t1["id"].as_str().unwrap().to_owned();
    let msrc1 = store
        .source(&router_ctx_turn("turn-v9-mem", "m1"), U1)
        .unwrap();
    store
        .put_memory(
            "gw-mem",
            "style",
            "Always use rustfmt 2024",
            &msrc1,
            None,
            true,
        )
        .unwrap();
    let msrc2 = store
        .source(&router_ctx_turn("turn-v9-mem", "m2"), U1)
        .unwrap();
    store
        .put_memory(
            "gw-mem",
            "timeout",
            "Default upstream timeout 5s",
            &msrc2,
            None,
            true,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-v9-mem", "r1"),
            U1,
            "Started gateway task.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v9-mem", "f1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread_id = "project:gw-mem".to_owned();
    app.selected_thread_id = Some(thread_id);
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // Threads view: collapsed `▸ Memory (2 rules)` drawer toggle in header.
    let (_, lines) = render_lines(&mut app, 140, 38);
    let screen = lines.join("\n");
    assert!(
        screen.contains("▸ Memory (2 rules)"),
        "Project thread with memories must render collapsed Memory drawer toggle:\n{screen}"
    );

    // Click `Memory` header toggle to expand and verify rules + `[Forget]`.
    let mem_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleMemorySection)
            )
        })
        .expect("ToggleMemorySection hit rect");
    click_at(&mut app, mem_rect.x + 2, mem_rect.y);
    let (_, exp_lines) = render_lines(&mut app, 140, 38);
    let exp_screen = exp_lines.join("\n");
    assert!(
        exp_screen.contains("▾ Memory (2 rules)")
            && exp_screen.contains("style:")
            && exp_screen.contains("Always use rustfmt 2024")
            && exp_screen.contains("[Forget]"),
        "Expanded Project Memory must display rules and [Forget]:\n{exp_screen}"
    );

    // Click `[Forget]` for `style` -> dispatches ForgetMemory and removes it from SQLite!
    let forget_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ForgetMemory { scope, key, .. })
                    if scope == "gw-mem" && key == "style"
            )
        })
        .expect("[Forget] hit rect for style");
    click_at(&mut app, forget_rect.x + 1, forget_rect.y);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);

    let ledger = ReadOnlyLedger::open(&db_path).unwrap();
    let remaining = ledger.active_memories(Some("gw-mem"), 32).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].key, "timeout");

    // Interactive Board shows `MEMORY (1)` with `[Forget]`.
    app.mode = UiMode::Board;
    app.board.selected_scope = Some("gw-mem".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let (_, board_lines) = render_lines(&mut app, 140, 36);
    let board_screen = board_lines.join("\n");
    assert!(
        board_screen.contains("MEMORY (1)")
            && board_screen.contains("timeout:")
            && board_screen.contains("[Forget]"),
        "Interactive Board must render MEMORY (1) and [Forget]:\n{board_screen}"
    );

    // Read-only Board shows `MEMORY (1)` but strictly HIDES `[Forget]` and emits zero write requests!
    let mut ro_app = new_utc_app(
        true,
        Some("gw-mem".to_owned()),
        ThemeBundle::from_kind(ThemeKind::Dark, false),
    );
    refresh(&mut ro_app, &db_path, None);
    let (_, ro_lines) = render_lines(&mut ro_app, 140, 36);
    let ro_screen = ro_lines.join("\n");
    assert!(
        ro_screen.contains("MEMORY (1)") && ro_screen.contains("timeout:"),
        "Read-only Board must still display active memories:\n{ro_screen}"
    );
    assert!(
        !ro_screen.contains("[Forget]"),
        "Read-only Board must strictly hide [Forget] write button:\n{ro_screen}"
    );
}

#[test]
fn v9_thread_rename_prompt_archive_shortcut_and_archived_toggle() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Original thread prompt").unwrap();
    store
        .claim(&router_ctx_turn("turn-v9-ra", "c1"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-v9-ra", "r1"),
            U1,
            "Answered.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v9-ra", "f1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // V10 removes single-letter `r`/`x`/`H`: rename, archive, and archived toggle work cleanly via slash commands!
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/rename Release Checklist");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    let (_, renamed_lines) = render_lines(&mut app, 130, 32);
    let renamed_screen = renamed_lines.join("\n");
    assert!(
        renamed_screen.contains("Release Checklist"),
        "Renamed thread title must render in sidebar and header:\n{renamed_screen}"
    );

    // Run `/archive` -> archives thread (hidden when include_archived == false).
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/archive");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert!(
        app.snapshot.threads.is_empty(),
        "Archived thread must be hidden when include_archived is false"
    );

    // Run `/archived` -> toggles include_archived = true, shows `Archived on` badge and archived thread!
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/archived");
    app.handle_event(key(KeyCode::Enter));
    assert!(app.include_archived);
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.snapshot.threads.len(), 1);
    assert!(app.snapshot.threads[0].archived_at.is_some());
    let (_, arch_lines) = render_lines(&mut app, 130, 32);
    let arch_screen = arch_lines.join("\n");
    assert!(
        arch_screen.contains("Archived on")
            && arch_screen.contains("Release Checklist")
            && arch_screen.contains("archived"),
        "/archived toggle must display Archived on badge and archived thread label:\n{arch_screen}"
    );
}

#[test]
fn v9_friendly_agent_names_router_drift_alert_and_chat_spinner_convergence() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();
    let raw_worker_id = "bkrq3eeycmdxsyhfyv6x";

    store.submit(U1, "Refactor cache engine").unwrap();
    store
        .claim(&router_ctx_turn("turn-v9-ag", "c1"), 8)
        .unwrap();
    let src = store
        .source(&router_ctx_turn("turn-v9-ag", "s1"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Cache engine",
            "Improve hit ratio",
            &json!(["Tests pass"]),
            "mini-todo",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = t1["id"].as_str().unwrap().to_owned();
    let assign_src = store
        .source(&router_ctx_turn("turn-v9-ag", "a1"), U1)
        .unwrap();
    let a1 = store
        .create_assignment(&tid, raw_worker_id, &assign_src, "Work on cache")
        .unwrap();
    let aid = a1["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-v9-ag", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-v9-ag", "r1"),
            U1,
            "Dispatched worker.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v9-ag", "f1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.agent_names
            .insert(raw_worker_id.to_owned(), "sa-worker".to_owned());
        st.router_config_drift = Some(json!({
            "configured_model": "gpt-5.4",
            "configured_reasoning": "high",
            "session_model": "gpt-5.2",
            "session_reasoning": "medium"
        }));
        // Simulate lagging router_state="running" while pending=0, claimed=0, live_activity=None:
        // Chat spinner MUST converge immediately to idle `◎`!
        st.router_state = Some("running".to_owned());
        st.router_live_activity = None;
    }
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // 1. Friendly agent name helper & RouterStatus parsing.
    assert_eq!(
        app.snapshot.router_status.agent_display_name(raw_worker_id),
        Some("sa-worker")
    );
    assert_eq!(
        format_agent_label(&app.snapshot.router_status.agent_names, raw_worker_id),
        "sa-worker"
    );
    assert_eq!(
        format_agent_label(&HashMap::new(), raw_worker_id),
        "agent #bkrq3eey"
    );

    // 2. Chat spinner convergence: zero pending/claimed + no live activity -> NOT routing!
    assert!(
        !app.router_is_routing(),
        "Router with pending=0, claimed=0, live_activity=None must converge to non-routing"
    );
    let entries = build_list_entries(&app);
    assert_eq!(entries[0].glyph, "◎");

    // 3. Thread Execute row shows `sa-worker` instead of 20-char raw ID!
    let (_, thread_lines) = render_lines(&mut app, 140, 36);
    let thread_screen = thread_lines.join("\n");
    assert!(
        thread_screen.contains("sa-worker") && !thread_screen.contains(raw_worker_id),
        "Thread Execute step must display friendly agent name sa-worker:\n{thread_screen}"
    );

    // 4. Board card & Board detail Worker row display `sa-worker` instead of raw ID!
    app.mode = UiMode::Board;
    refresh(&mut app, &db_path, Some(&client));
    let (_, board_lines) = render_lines(&mut app, 140, 36);
    let board_screen = board_lines.join("\n");
    assert!(
        board_screen.contains("sa-worker") && !board_screen.contains(raw_worker_id),
        "Board cards and Worker detail must display friendly sa-worker:\n{board_screen}"
    );

    // 5. Router config drift alert in Chat · All Messages (and Footer when room permits),
    //    and zero row height when drift is None!
    app.mode = UiMode::Threads;
    app.select_all_chat(true);
    refresh(&mut app, &db_path, Some(&client));
    let (_, chat_drift_lines) = render_lines(&mut app, 140, 34);
    let chat_drift_screen = chat_drift_lines.join("\n");
    assert!(
        chat_drift_screen.contains("⚠ Router session uses gpt-5.2/medium · config is gpt-5.4/high"),
        "Chat view must render honest router config drift alert:\n{chat_drift_screen}"
    );
    let stream_y_with_drift = app.chat.viewport.area.y;

    // Clear drift -> zero row height consumed!
    backend.state.lock().unwrap().router_config_drift = None;
    refresh(&mut app, &db_path, Some(&client));
    assert_eq!(app.snapshot.router_status.router_config_drift, None);
    let (_, chat_clean_lines) = render_lines(&mut app, 140, 34);
    let chat_clean_screen = chat_clean_lines.join("\n");
    assert!(
        !chat_clean_screen.contains("Router session uses"),
        "No drift alert should appear when router_config_drift is None:\n{chat_clean_screen}"
    );
    assert_eq!(
        stream_y_with_drift,
        app.chat.viewport.area.y + 1,
        "Drift alert must consume 0 rows when absent and exactly 1 row when present"
    );
    assert_eq!(
        RouterConfigDrift::from_json(&json!({"configured_model": "m1", "session_model": "m2"}))
            .unwrap()
            .session_label(),
        "m2"
    );
}

#[test]
fn v9_worker_turn_id_slicing_cache_and_direct_run_rendering() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Seed a real SQLite Project Thread where Worker submitted a `ready` report (Run=review,
    // Execute=done) while Host turn `turn-r1` is STILL running (`turn_settled == Some(false)`).
    store.submit(U1, "Build feature with turn slicing").unwrap();
    store
        .claim(&router_ctx_turn("turn-v9-slice", "c1"), 8)
        .unwrap();
    let tsrc = store
        .source(&router_ctx_turn("turn-v9-slice", "s1"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Turn sliced task",
            "Verify per-turn cache safety",
            &json!(["Done"]),
            "slice-proj",
            &tsrc,
            "in_progress",
        )
        .unwrap();
    let tid = t1["id"].as_str().unwrap().to_owned();
    let asrc = store
        .source(&router_ctx_turn("turn-v9-slice", "a1"), U1)
        .unwrap();
    let a1 = store
        .create_assignment(&tid, "sa-worker", &asrc, "Work on feature")
        .unwrap();
    let aid = a1["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-shared", eff1["id"].as_str(), Some("owner"))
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
            "ws-shared",
            "turn-r1",
            "call-r1",
            "ready",
            "Submitted ready report while turn still wrapping up.",
            &Value::Null,
            None,
            &binding,
            true,
        )
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-v9-slice", "r1"),
            U1,
            "Ready for review.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-v9-slice", "f1"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        // Worker is STILL running on Host even though `ready` report put the task in `review`!
        st.status_workers.push(json!({
            "session_id": "ws-shared",
            "host_status": "running",
            "live_activity": "Finalizing cleanup",
            "turn_started_at": 1_700_000_000_000_i64,
            "tool_count": 1,
            "direct_chat_capable": true,
            "session_live": true
        }));
        st.worker_turn_settled_by_sid
            .insert("turn:ws-shared:turn-r1".to_owned(), false);
        st.worker_items_by_sid.insert(
            "turn:ws-shared:turn-r1".to_owned(),
            vec![json!({
                "kind": "assistant",
                "model": "claude-sonnet-4",
                "text": "Run 1 isolated output only.",
                "timestamp": 1_700_000_010_000_i64
            })],
        );
        st.worker_items_by_sid.insert(
            "turn:ws-shared:turn-r2".to_owned(),
            vec![json!({
                "kind": "assistant",
                "model": "claude-sonnet-4",
                "text": "Run 2 isolated output only.",
                "timestamp": 1_700_000_020_000_i64
            })],
        );
    }
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let step_r1 = WorkflowStepRow {
        id: "run-1-worker-a1".to_owned(),
        stage: StepStage::Execute,
        status: "done".to_owned(),
        title: "Worker #a1".to_owned(),
        summary: "sa-worker · Build feature".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-shared".to_owned()),
        secondary_ref: Some("a1".to_owned()),
        timestamp_ms: Some(1_700_000_000_000),
        duration_ms: Some(5_000),
        badge: Some("completed".to_owned()),
        detail_text: None,
        run_turn_id: Some("turn-r1".to_owned()),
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
    };
    let step_r2 = WorkflowStepRow {
        id: "run-2-worker-a1".to_owned(),
        stage: StepStage::Execute,
        status: "done".to_owned(),
        title: "Worker #a1".to_owned(),
        summary: "sa-worker · Direct follow-up".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-shared".to_owned()),
        secondary_ref: Some("a1".to_owned()),
        timestamp_ms: Some(1_700_000_015_000),
        duration_ms: Some(3_000),
        badge: Some("completed".to_owned()),
        detail_text: None,
        run_turn_id: Some("turn-r2".to_owned()),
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
    };

    // 1. Inline target uses `turn:<sid>:<tid>` while Full Inspector keeps `<sid>`!
    assert_eq!(
        inline_inspect_session_target(&step_r1),
        Some(("worker".to_owned(), "turn:ws-shared:turn-r1".to_owned()))
    );
    assert_eq!(
        inspector_session_target(&step_r1),
        Some(("worker".to_owned(), "ws-shared".to_owned()))
    );
    assert_eq!(
        overlay_session_id("worker", "turn:ws-shared:turn-r1"),
        "ws-shared"
    );

    // 2. M3: With a real selected Thread in `review`, while `turn_settled == Some(false)` and
    //    Host is still `running`, TranscriptCache MUST NOT freeze the unfinished turn slice!
    let mut cache = TranscriptCache::default();
    let turn_query = RefreshQuery {
        mode: UiMode::Threads,
        selected_thread_id: Some("project:slice-proj".to_owned()),
        inspect_targets: vec![("worker".to_owned(), "turn:ws-shared:turn-r1".to_owned())],
        ..RefreshQuery::default()
    };
    let snap1 = load_snapshot_with_cache(&db_path, Some(&client), &turn_query, &mut cache);
    assert!(snap1.selected_thread_detail.is_some());
    assert!(
        snap1
            .session_transcripts
            .contains_key(&("worker".to_owned(), "turn:ws-shared:turn-r1".to_owned()))
    );
    assert_eq!(
        cache.len(),
        0,
        "Unsettled turn_settled=false worker turn MUST NOT be cached even when task is in review"
    );
    assert_eq!(backend.state.lock().unwrap().inspected_calls.len(), 1);
    let _snap2 = load_snapshot_with_cache(&db_path, Some(&client), &turn_query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        2,
        "Second poll while turn_settled=false MUST refetch from inspect_session"
    );
    assert_eq!(cache.len(), 0);

    // Once Host records `turn_finished` (`turn_settled == Some(true)`), fetch & freeze in LRU cache!
    {
        let mut st = backend.state.lock().unwrap();
        st.worker_turn_settled_by_sid
            .insert("turn:ws-shared:turn-r1".to_owned(), true);
        st.status_workers[0]["host_status"] = json!("idle");
        st.status_workers[0]["live_activity"] = Value::Null;
    }
    let snap3 = load_snapshot_with_cache(&db_path, Some(&client), &turn_query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        3,
        "Settling from was_busy must force one authoritative refresh"
    );
    assert_eq!(cache.len(), 1);
    // Steady poll hits cache (still 3 calls).
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &turn_query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        3,
        "Settled turn_settled=true worker slice must hit TranscriptCache on steady poll"
    );
    // Even if the same persistent worker later starts Turn #2 (`host_status = running`),
    // the already-settled Turn #1 slice remains safely cached!
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers[0]["host_status"] = json!("running");
        st.status_workers[0]["live_activity"] = json!("Running turn 2");
    }
    let _ = load_snapshot_with_cache(&db_path, Some(&client), &turn_query, &mut cache);
    assert_eq!(
        backend.state.lock().unwrap().inspected_calls.len(),
        3,
        "Settled historical Turn #1 slice must stay cached even when worker runs Turn #2"
    );
    let _ = load_snapshot_with_cache(&db_path, None, &turn_query, &mut cache);
    assert_eq!(cache.len(), 0, "Offline poll must clear TranscriptCache");

    // 3. Render Thread with Run #1 (normal) + Run #2 (`trigger_kind == "direct"`), both expanded:
    //    Run #1 renders Run 1 output WITHOUT shared-log banner, and Run #2 renders `Direct → Worker` + direct reply!
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "task:t-direct".to_owned(),
        kind: ThreadKind::Project,
        title: "Build feature".to_owned(),
        scope: Some("direct-proj".to_owned()),
        status: "done".to_owned(),
        needs_you: false,
        active: false,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 2,
        report_count: 0,
        latest_request_id: U1.to_owned(),
        first_user_seq: 1,
        last_user_seq: 2,
        primary_task_id: Some("t-direct".to_owned()),
        primary_worker_id: Some("a1".to_owned()),
        primary_worker_session_id: Some("ws-shared".to_owned()),
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_020_000,
        request_ids: vec![U1.to_owned()],
        task_ids: vec!["t-direct".to_owned()],
        custom_title: None,
        archived_at: None,
    };
    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: U1.to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Build feature".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_005_000),
        steps: vec![step_r1.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "dm-1".to_owned(),
        user_seq: 2,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct to Worker".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_015_000,
        finished_at: Some(1_700_000_018_000),
        steps: vec![
            WorkflowStepRow {
                id: "run-2-trigger-dm1".to_owned(),
                stage: StepStage::Trigger,
                status: "done".to_owned(),
                title: "Direct message".to_owned(),
                summary: "Can you also add docs?".to_owned(),
                target_kind: "worker".to_owned(),
                target_ref: Some("dm-1".to_owned()),
                secondary_ref: None,
                timestamp_ms: Some(1_700_000_015_000),
                duration_ms: None,
                badge: None,
                detail_text: Some("Can you also add docs?".to_owned()),
                run_turn_id: None,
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
            },
            step_r2.clone(),
            WorkflowStepRow {
                id: "run-2-deliver-dm1".to_owned(),
                stage: StepStage::Deliver,
                status: "done".to_owned(),
                title: "Worker Reply".to_owned(),
                summary: "Added README docs.".to_owned(),
                target_kind: "worker".to_owned(),
                target_ref: Some("dm-1".to_owned()),
                secondary_ref: None,
                timestamp_ms: Some(1_700_000_018_000),
                duration_ms: None,
                badge: None,
                detail_text: Some("Added README docs for the new endpoint.".to_owned()),
                run_turn_id: Some("turn-r2".to_owned()),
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
            },
        ],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    app.selected_thread_id = Some(thread.id.clone());
    app.expanded_steps.insert(step_r1.id.clone());
    app.expanded_steps.insert("run-2-deliver-dm1".to_owned());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(
        minicore_ext_superagent::store::ThreadWorkflowDetail {
            thread,
            triggers: Vec::new(),
            task_dossier: None,
            tasks: Vec::new(),
            helpers: Vec::new(),
            runs: vec![run1, run2],
            memories: vec![MemoryRow {
                scope: "direct-proj".to_owned(),
                key: "doc".to_owned(),
                value: "Keep docs concise".to_owned(),
                revision: 1,
                active: true,
                updated_at: 1_700_000_000_000,
            }],
            reports: Vec::new(),
        },
    ));
    app.snapshot.session_transcripts = snap3.session_transcripts;

    // Verify active_inspect_targets requests the exact `turn:<sid>:<tid>` key for Run #1!
    assert_eq!(
        app.active_inspect_targets(),
        vec![("worker".to_owned(), "turn:ws-shared:turn-r1".to_owned())]
    );

    let (_, lines) = render_lines(&mut app, 140, 44);
    let screen = lines.join("\n");
    assert!(
        screen.contains("Run 1 isolated output only."),
        "Run #1 must render its exact turn_id slice:\n{screen}"
    );
    assert!(
        !screen.contains("Latest worker session log (reused across runs)"),
        "When run_turn_id is present, shared-log reuse banner must NOT appear:\n{screen}"
    );
    assert!(
        screen.contains("Direct → Worker")
            && screen.contains("Added README docs for the new endpoint."),
        "Direct Run must render Direct → Worker badge and worker direct reply in RESULTS:\n{screen}"
    );
}

#[test]
fn v9_audit_h1_slash_command_guards_multiline_extra_args_and_multi_review_disambiguation() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(U1, "Ship two review tasks on one thread")
        .unwrap();
    store.claim(&router_ctx_turn("turn-h1", "c1"), 8).unwrap();

    // Task 1 in review
    let s1 = store.source(&router_ctx_turn("turn-h1", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Task Alpha",
            "Alpha",
            &json!(["Ok"]),
            "h1-proj",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1s = store.source(&router_ctx_turn("turn-h1", "a1"), U1).unwrap();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &a1s, "Work alpha")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-h1-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-h1-1",
            "t-h1-1",
            "c-h1-1",
            "ready",
            "Alpha ready",
            &Value::Null,
            None,
            &b1,
            true,
        )
        .unwrap();
    // Drain the queued "notify" effect emitted by Task 1's ready report before claiming Task 2's "create" effect.
    let n1 = store.claim_effect("owner").unwrap();
    assert_eq!(n1["kind"], "notify");
    store
        .finish_effect(n1["id"].as_str().unwrap(), "owner", "done", &json!({}))
        .unwrap();

    // Task 2 in review on the SAME thread
    let s2 = store.source(&router_ctx_turn("turn-h1", "s2"), U1).unwrap();
    let t2 = store
        .create_task(
            "Task Beta",
            "Beta",
            &json!(["Ok"]),
            "h1-proj",
            &s2,
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2s = store.source(&router_ctx_turn("turn-h1", "a2"), U1).unwrap();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &a2s, "Work beta")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let e3 = store.claim_effect("owner").unwrap();
    assert_eq!(e3["kind"], "create");
    store
        .bind_assignment(&aid2, "ws-h1-2", e3["id"].as_str(), Some("owner"))
        .unwrap();
    let e4 = store.claim_effect("owner").unwrap();
    let b2 = store
        .report_binding(&aid2, e4["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e4["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-h1-2",
            "t-h1-2",
            "c-h1-2",
            "ready",
            "Beta ready",
            &Value::Null,
            None,
            &b2,
            true,
        )
        .unwrap();

    store
        .reply(
            &router_ctx_turn("turn-h1", "r1"),
            U1,
            "Both tasks ready.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("turn-h1", "f1"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let thread_id = app.snapshot.threads[0].id.clone();
    let rev2 = ReadOnlyLedger::open(&db_path)
        .unwrap()
        .board_task_detail(&tid2)
        .unwrap()
        .unwrap()
        .task
        .revision;

    // 1. In `All Messages` (pinned Chat), `/approve` MUST NEVER approve a background Thread's task!
    app.select_all_chat(false);
    app.flow_focus = FlowFocus::Composer;
    let _ = app.drain_requests();
    type_str(&mut app, "/approve");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "/approve from All Messages must not emit ApproveTask or SubmitRouter"
    );
    assert_eq!(app.composer.display().trim(), "/approve");
    assert_eq!(
        app.toast.as_ref().map(|t| t.level),
        Some(ToastLevel::Warning)
    );

    // 2. Multi-line `/approve\nplease check` MUST be rejected and restored cleanly!
    app.all_chat_selected = false;
    app.selected_thread_id = Some(thread_id.clone());
    refresh(&mut app, &db_path, Some(&client));
    let _ = app.drain_requests();
    app.flow_focus = FlowFocus::Composer;
    app.composer.clear();
    app.composer.insert("/approve\nplease check");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "Multiline slash input must never execute as slash command or send to LLM"
    );
    assert_eq!(app.composer.display(), "/approve\nplease check");
    assert!(app.toast.as_ref().unwrap().text.contains("single-line"));

    // 3. Zero-arg commands with extra args (`/quit now`, `/board extra`) must be rejected & restored!
    app.composer.clear();
    type_str(&mut app, "/quit now");
    app.handle_event(key(KeyCode::Enter));
    assert!(!app.should_quit, "/quit with extra arg must not quit");
    assert_eq!(app.composer.display().trim(), "/quit now");
    assert!(app.drain_requests().is_empty());

    // 4. Multi-review Thread header must show `Tasks (2 · ◆2 review)` and NO ambiguous header-level `[✓ Approve]` button!
    let (_, lines) = render_lines(&mut app, 140, 40);
    let drawer_line = lines
        .iter()
        .find(|l| l.contains("Tasks (2"))
        .expect("Tasks drawer header line");
    assert!(
        drawer_line.contains("◆2 review") && !drawer_line.contains("[✓ Approve]"),
        "Header with >=2 review tasks must NOT show ambiguous [✓ Approve] button:\n{drawer_line}"
    );

    // 5. Bare `/approve` on Thread with 2 review tasks MUST refuse & restore draft!
    app.composer.clear();
    type_str(&mut app, "/approve");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "Bare /approve must not silently approve when >=2 review tasks exist"
    );
    assert_eq!(app.composer.display().trim(), "/approve");
    assert!(
        app.toast
            .as_ref()
            .unwrap()
            .text
            .contains("Multiple review tasks")
    );

    // 6. Targeted `/approve #<short_tid2>` approves ONLY tid2 with exact expected_revision!
    app.composer.clear();
    type_str(&mut app, &format!("/approve #{}", &tid2[..8]));
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::ApproveTask {
                task_id,
                expected_revision,
                ..
            } if task_id == &tid2 && *expected_revision == rev2
        )),
        "/approve #<short> must target tid2 with exact revision {rev2}: {reqs:?}"
    );
}

#[test]
fn v9_audit_h8_direct_receipt_answered_turn_failed_and_double_slash_draft_restore() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;

    // 1. User types `//approve` in Composer -> sends `/approve` -> times out -> retries -> server rejects!
    //    Restored draft MUST still be `//approve` (never `/approve`)!
    app.all_chat_selected = true;
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "//approve");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    let (mid, sent_text) = reqs
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SubmitRouter {
                message_id, text, ..
            } => Some((message_id.clone(), text.clone())),
            _ => None,
        })
        .expect("SubmitRouter emitted for //approve");
    assert_eq!(sent_text, "/approve");

    // Transport timeout -> moves into local_unconfirmed retaining original `//approve` draft_entry.
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: mid.clone(),
        result: Err("chat IPC timeout".to_owned()),
    });
    assert_eq!(app.local_unconfirmed.len(), 1);

    // Click `[Retry same ID]` -> sends `/approve` again with same UUID, then explicit rejection!
    let (_, _) = render_lines(&mut app, 130, 32);
    let retry_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::RetryUnconfirmed(id)) if id == &mid))
        .expect("[Retry same ID] hit rect");
    click_at(&mut app, retry_rect.x + 1, retry_rect.y);
    let retry_reqs = app.drain_requests();
    assert!(retry_reqs.iter().any(|r| matches!(
        r,
        WorkerRequest::SubmitRouter { message_id, text, .. } if message_id == &mid && text == "/approve"
    )));
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: mid,
        result: Err("invalid text: rejected".to_owned()),
    });
    assert!(app.local_unconfirmed.is_empty());
    assert_eq!(
        app.composer.display(),
        "//approve",
        "Rejected //approve must restore verbatim with '//' prefix so Enter cannot trigger /approve"
    );

    // 2. Direct receipts reconciliation: `answered` clears without restoring; `turn_failed` clears + warns
    //    without restoring; `failed` clears AND restores escaped `//approve`!
    app.composer.clear();
    app.local_unconfirmed = vec![
        minicore_ext_superagent::ui::UnconfirmedMessage {
            target_kind: "worker".to_owned(),
            target_id: "a-ans".to_owned(),
            target_label: "Worker a-ans".to_owned(),
            message_id: "dm-ans".to_owned(),
            thread_id: None,
            origin_draft_key: DraftTargetKey::DirectWorker("a-ans".to_owned()),
            reply_target: None,
            text: "status?".to_owned(),
            draft_entry: None,
            error: "timeout".to_owned(),
            created_at: 1_700_000_000_000,
        },
        minicore_ext_superagent::ui::UnconfirmedMessage {
            target_kind: "worker".to_owned(),
            target_id: "a-tf".to_owned(),
            target_label: "Worker a-tf".to_owned(),
            message_id: "dm-tf".to_owned(),
            thread_id: None,
            origin_draft_key: DraftTargetKey::DirectWorker("a-tf".to_owned()),
            reply_target: None,
            text: "run deploy".to_owned(),
            draft_entry: None,
            error: "timeout".to_owned(),
            created_at: 1_700_000_000_100,
        },
    ];
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(DataSnapshot {
        loaded: true,
        ledger_ok: true,
        direct_receipts: vec![
            DirectMessage {
                id: "dm-ans".to_owned(),
                target_kind: "worker".to_owned(),
                target_id: "a-ans".to_owned(),
                session_id: Some("ws-ans".to_owned()),
                text: "status?".to_owned(),
                state: "answered".to_owned(),
                host_request_id: None,
                error: None,
                created_at: 1_700_000_000_000,
                updated_at: 1_700_000_001_000,
                reply_text: Some("All green".to_owned()),
                reply_turn_id: Some("turn-ans".to_owned()),
                answered_at: Some(1_700_000_001_000),
            },
            DirectMessage {
                id: "dm-tf".to_owned(),
                target_kind: "worker".to_owned(),
                target_id: "a-tf".to_owned(),
                session_id: Some("ws-tf".to_owned()),
                text: "run deploy".to_owned(),
                state: "turn_failed".to_owned(),
                host_request_id: None,
                error: Some("cancelled by host".to_owned()),
                created_at: 1_700_000_000_100,
                updated_at: 1_700_000_002_000,
                reply_text: None,
                reply_turn_id: None,
                answered_at: None,
            },
        ],
        ..DataSnapshot::default()
    })));
    assert!(
        app.local_unconfirmed.is_empty(),
        "Both answered and turn_failed must clear local_unconfirmed"
    );
    assert!(
        app.composer.is_empty(),
        "turn_failed must NEVER restore delivered message back as an unsent draft"
    );
    assert_eq!(
        app.toast.as_ref().map(|t| t.level),
        Some(ToastLevel::Warning)
    );
    assert!(
        app.toast
            .as_ref()
            .unwrap()
            .text
            .contains("Direct message delivered, but target turn ended unsuccessfully")
    );

    // 3. `failed` receipt with leading `/` text restores safely escaped with `//`!
    app.local_unconfirmed
        .push(minicore_ext_superagent::ui::UnconfirmedMessage {
            target_kind: "worker".to_owned(),
            target_id: "a-fail".to_owned(),
            target_label: "Worker a-fail".to_owned(),
            message_id: "dm-fail".to_owned(),
            thread_id: None,
            origin_draft_key: DraftTargetKey::DirectWorker("a-fail".to_owned()),
            reply_target: None,
            text: "/approve".to_owned(),
            draft_entry: None,
            error: "timeout".to_owned(),
            created_at: 1_700_000_000_200,
        });
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(DataSnapshot {
        loaded: true,
        ledger_ok: true,
        direct_receipts: vec![DirectMessage {
            id: "dm-fail".to_owned(),
            target_kind: "worker".to_owned(),
            target_id: "a-fail".to_owned(),
            session_id: Some("ws-fail".to_owned()),
            text: "/approve".to_owned(),
            state: "failed".to_owned(),
            host_request_id: None,
            error: Some("rejected before delivery".to_owned()),
            created_at: 1_700_000_000_200,
            updated_at: 1_700_000_003_000,
            reply_text: None,
            reply_turn_id: None,
            answered_at: None,
        }],
        ..DataSnapshot::default()
    })));
    assert!(app.local_unconfirmed.is_empty());
    assert_eq!(app.toast.as_ref().map(|t| t.level), Some(ToastLevel::Error));
}

#[test]
fn v9_audit_m6_closing_status_marks_helper_expired_and_worker_not_live() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([
            (
                "h-closing".to_owned(),
                SessionLiveOverlay {
                    host_status: Some("closing".to_owned()),
                    session_live: Some(true),
                    ..SessionLiveOverlay::default()
                },
            ),
            (
                "w-closing".to_owned(),
                SessionLiveOverlay {
                    host_status: Some("closing".to_owned()),
                    direct_chat_capable: Some(true),
                    session_live: Some(true),
                    ..SessionLiveOverlay::default()
                },
            ),
        ]),
        ..RouterStatus::default()
    };
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "helper:h-closing".to_owned(),
        kind: ThreadKind::Adhoc,
        title: "Closing check".to_owned(),
        scope: None,
        status: "running".to_owned(),
        needs_you: false,
        active: true,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 1,
        report_count: 0,
        latest_request_id: U1.to_owned(),
        first_user_seq: 1,
        last_user_seq: 1,
        primary_task_id: None,
        primary_worker_id: None,
        primary_worker_session_id: None,
        primary_helper_session_id: Some("h-closing".to_owned()),
        executor_label: "Helper".to_owned(),
        updated_at: 1_700_000_000_000,
        request_ids: vec![U1.to_owned()],
        task_ids: Vec::new(),
        custom_title: None,
        archived_at: None,
    };
    let helper_step = WorkflowStepRow {
        id: "step-h-closing".to_owned(),
        stage: StepStage::Execute,
        title: "Helper".to_owned(),
        summary: "working".to_owned(),
        status: "running".to_owned(),
        badge: None,
        target_kind: "helper".to_owned(),
        target_ref: Some("h-closing".to_owned()),
        secondary_ref: Some("mem".to_owned()),
        timestamp_ms: Some(1_700_000_000_000),
        duration_ms: None,
        detail_text: None,
        run_turn_id: None,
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
    };
    let worker_step = WorkflowStepRow {
        id: "step-w-closing".to_owned(),
        stage: StepStage::Execute,
        title: "Worker".to_owned(),
        summary: "working".to_owned(),
        status: "running".to_owned(),
        badge: None,
        target_kind: "worker".to_owned(),
        target_ref: Some("w-closing".to_owned()),
        secondary_ref: Some("a-closing".to_owned()),
        timestamp_ms: Some(1_700_000_000_000),
        duration_ms: None,
        detail_text: None,
        run_turn_id: None,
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
    };
    assert!(
        is_helper_step_expired(&app, &thread, &helper_step),
        "Helper with host_status=closing must be treated as expired/non-live"
    );
    assert!(
        !is_worker_step_live(&app, None, &worker_step),
        "Worker with host_status=closing must not be considered live/messageable"
    );
}

// ============================================================================
// V10 Plan A Dual-Viewport, Project Grouping, & Slash Autocomplete Tests
// ============================================================================

#[test]
fn v10_dual_viewport_results_always_visible_and_process_modes_scroll_independent() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Seed a Thread with 4 runs and rich replies so both RESULTS and PROCESS overflow cleanly.
    for idx in 1..=4usize {
        let mid = format!("{:032x}", idx + 0x100);
        let tid = format!("turn-dv-{idx}");
        let prompt = format!("Question #{idx}: explain module {idx}");
        let reply = format!(
            "Answer #{idx} headline.\n\n{}",
            (1..=6)
                .map(|line| format!("- Detail bullet {idx}.{line} for results scroll"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        if idx == 1 {
            store.submit(&mid, &prompt).unwrap();
        } else {
            store
                .submit_in_thread(&mid, &prompt, Some(&format!("req:{:032x}", 0x101)))
                .unwrap();
        }
        store
            .claim(&router_ctx_turn(&tid, &format!("c-{idx}")), 8)
            .unwrap();
        store
            .reply(
                &router_ctx_turn(&tid, &format!("r-{idx}")),
                &mid,
                &reply,
                "answer",
                None,
                None,
                None,
            )
            .unwrap();
        store
            .finish(&router_ctx_turn(&tid, &format!("f-{idx}")), &mid)
            .unwrap();
    }

    // Second thread to verify wheel scrolling NEVER switches selected Thread.
    let other_mid = format!("{:032x}", 0x999);
    store.submit(&other_mid, "Separate thread").unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let primary_tid = format!("req:{:032x}", 0x101);
    app.selected_thread_id = Some(primary_tid.clone());
    refresh(&mut app, &db_path, Some(&client));

    // 1. Default `Split`: BOTH RESULTS and PROCESS viewports render simultaneously!
    assert_eq!(app.process_pane_mode, ProcessPaneMode::Split);
    let (_, split_lines) = render_lines(&mut app, 136, 36);
    let split_screen = split_lines.join("\n");
    assert!(!app.results_doc.area.is_empty());
    assert!(!app.process_doc.area.is_empty());
    assert!(
        app.results_doc.area.bottom() < app.process_doc.area.y,
        "RESULTS must sit strictly above PROCESS divider"
    );
    assert!(
        split_screen.contains("PROCESS ·")
            && !split_screen.contains("执行过程")
            && split_screen.contains("[▾ Hide]")
            && split_screen.contains("[⤢ Expand]"),
        "Split mode must render PROCESS divider with fold/expand buttons:\n{split_screen}"
    );
    assert!(
        split_screen.contains("Trace ↗") && !split_screen.contains("[▸ Trace]"),
        "Delivered results must expose Trace ↗ link:\n{split_screen}"
    );

    // 2. Independent wheel scrolling: wheel over RESULTS scrolls ONLY results_doc,
    //    wheel over PROCESS scrolls ONLY process_doc, and NEITHER switches Thread!
    app.results_doc.scroll_top = 0;
    app.results_doc.following = false;
    app.process_doc.scroll_top = 0;
    app.process_doc.following = false;
    let _ = render_lines(&mut app, 136, 36);

    let res_col = app.results_doc.area.x + 2;
    let res_row = app.results_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: res_col,
        row: res_row,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        app.results_doc.scroll_top > 0,
        "Wheel over RESULTS must scroll results_doc"
    );
    assert_eq!(
        app.process_doc.scroll_top, 0,
        "Wheel over RESULTS must NOT scroll process_doc"
    );
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(primary_tid.as_str())
    );

    let res_scroll_saved = app.results_doc.scroll_top;
    let proc_col = app.process_doc.area.x + 2;
    let proc_row = app.process_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: proc_col,
        row: proc_row,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        app.process_doc.scroll_top > 0,
        "V12.4: Wheel over PROCESS must scroll process_doc"
    );
    assert_eq!(
        app.results_doc.scroll_top, res_scroll_saved,
        "Wheel over PROCESS must NOT scroll results_doc"
    );
    assert_eq!(
        app.selected_thread_id.as_deref(),
        Some(primary_tid.as_str())
    );
    // Keyboard scrolling in PROCESS still works when focused.
    app.flow_focus = FlowFocus::Process;
    app.handle_event(key(KeyCode::PageDown));
    assert!(
        app.process_doc.scroll_top > 0,
        "Keyboard PageDown in FlowFocus::Process must still scroll process_doc"
    );

    // 3. Click `[⤢ Expand]` -> `Expanded`: PROCESS enlarges while RESULTS STILL retains >=4 visible rows!
    let _ = render_lines(&mut app, 136, 36);
    let expand_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ProcessPaneToggleExpand))
        .expect("[⤢ Expand] button rect");
    click_at(&mut app, expand_btn.x + 1, expand_btn.y);
    assert_eq!(app.process_pane_mode, ProcessPaneMode::Expanded);
    let (_, exp_lines) = render_lines(&mut app, 136, 36);
    assert!(
        app.results_doc.area.height >= 4,
        "RESULTS must always remain visible (>=4 rows) even in Expanded mode, got {}",
        app.results_doc.area.height
    );
    assert!(
        app.process_doc.area.height > app.results_doc.area.height,
        "Expanded mode must allocate majority height to PROCESS"
    );
    assert!(exp_lines.join("\n").contains("[⊟ Split]"));

    // 4. Click `[▾ Hide]` -> `Collapsed`: process_doc hidden, Tab skips Process!
    let fold_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ProcessPaneToggleCollapse))
        .expect("[▾ Hide] button rect");
    click_at(&mut app, fold_btn.x + 1, fold_btn.y);
    assert_eq!(app.process_pane_mode, ProcessPaneMode::Collapsed);
    let _ = render_lines(&mut app, 136, 36);
    assert!(app.process_doc.area.is_empty());
    assert!(!app.process_pane_focusable());
    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Tab));
    assert_eq!(
        app.flow_focus,
        FlowFocus::Composer,
        "Tab from Results must skip collapsed Process pane"
    );

    // 5. Clicking `Trace ↗` in RESULTS restores PROCESS from Collapsed -> Split and focuses Process!
    app.results_doc.jump_to_bottom();
    let _ = render_lines(&mut app, 136, 36);
    let trace_btn = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::JumpToRunTrace(_))
            )
        })
        .expect("Trace ↗ hit rect");
    click_at(&mut app, trace_btn.x + 1, trace_btn.y);
    assert_eq!(app.process_pane_mode, ProcessPaneMode::Split);
    assert_eq!(app.flow_focus, FlowFocus::Process);
    let _ = render_lines(&mut app, 136, 36);
    assert!(!app.process_doc.area.is_empty());
}

#[test]
fn v10_no_double_deliver_route_ack_and_review_acceptance_in_results() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // 1. Async dispatch Run: Router sends dispatch Ack (no report_id) + creates Worker assignment.
    store.submit(U1, "Implement CSV export with tests").unwrap();
    store
        .claim(&router_ctx_turn("turn-ack-1", "c1"), 8)
        .unwrap();
    let src = store
        .source(&router_ctx_turn("turn-ack-1", "s1"), U1)
        .unwrap();
    let task = store
        .create_task(
            "CSV export",
            "Export monthly ledger to RFC 4180 CSV",
            &json!(["Escapes embedded commas", "Includes UTF-8 header row"]),
            "fin-app",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let asrc = store
        .source(&router_ctx_turn("turn-ack-1", "a1"), U1)
        .unwrap();
    let assign = store
        .create_assignment(&tid, "sa-worker", &asrc, "Implement CSV export")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-csv-1", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let bind = store
        .report_binding(&aid, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    // Dispatch Ack reply (no report_id on async dispatch Run -> Route step with is_ack == true!).
    store
        .reply(
            &router_ctx_turn("turn-ack-1", "ack-1"),
            U1,
            "已派发给 Worker 处理 CSV 导出任务。",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("turn-ack-1", "f-ack"), U1)
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![json!({
            "session_id": "ws-csv-1",
            "host_status": "running",
            "live_activity": "Running cargo test csv",
            "turn_started_at": 1_700_000_000_000_i64
        })];
    }
    let _server = ChatIpcServer::start(store.clone(), backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:fin-app".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    let detail_running = app.matching_thread_detail().expect("running detail");
    let route_step = detail_running.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .expect("Route step");
    assert!(
        route_step.is_ack,
        "Async dispatch Ack must be tagged is_ack=true on Route step"
    );
    assert!(
        !detail_running.runs[0]
            .steps
            .iter()
            .any(|s| s.stage == StepStage::Deliver),
        "Before final reply, Run must NOT emit a Deliver step for the dispatch Ack"
    );

    // Expand 2. Route in PROCESS -> shows full DISPATCH ACK!
    app.expanded_steps.insert(route_step.id.clone());
    let (_, running_lines) = render_lines(&mut app, 140, 40);
    let running_screen = running_lines.join("\n");
    assert!(
        running_screen.contains("Working · Worker running")
            && running_screen.contains("Router · Ack")
            && running_screen.contains("已派发给 Worker")
            && running_screen.contains("DISPATCH ACK"),
        "Running async run must show Working + dim Ack in RESULTS and DISPATCH ACK in PROCESS:\n{running_screen}"
    );

    // 2. Worker submits ready Report -> task moves to `review`; Router sends ONE final Deliver reply!
    backend.state.lock().unwrap().status_workers.clear();
    let rep = store
        .add_report(
            "ws-csv-1",
            "t-csv-1",
            "c-csv-1",
            "ready",
            "CSV exporter implemented and 14 tests pass.",
            &json!({"tests": "14 passed"}),
            None,
            &bind,
            true,
        )
        .unwrap();
    let rid = rep["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&rid, "Report ready", Some(U1), Some(&tid))
        .unwrap();
    store
        .claim(&router_ctx_turn("turn-fin-1", "c-fin"), 8)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("turn-fin-1", "r-fin"),
            &format!("report-{rid}"),
            "最终交付：CSV 导出功能已完成并等待验收。",
            "answer",
            Some(&tid),
            Some(&rid),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("turn-fin-1", "f-fin"),
            &format!("report-{rid}"),
        )
        .unwrap();

    app.expanded_steps.clear();
    refresh(&mut app, &db_path, Some(&client));
    let (_, done_lines) = render_lines(&mut app, 140, 44);
    let done_screen = done_lines.join("\n");

    // RESULTS shows formal Report card with inline Acceptance checklist + action buttons + single final Deliver!
    assert!(
        done_screen.contains("ready")
            && done_screen.contains("▾")
            && done_screen.contains("CSV exporter implemented")
            && done_screen.contains("Escapes embedded commas")
            && done_screen.contains("Includes UTF-8 header row")
            && done_screen.contains("[✓ Approve]")
            && done_screen.contains("[↺ Rework]")
            && done_screen.contains("[✕ Cancel]")
            && !done_screen.contains("[▸ Full Report]")
            && !done_screen.contains("[▾ Full Report]"),
        "Review Report card in RESULTS must embed Acceptance checklist and action buttons:\n{done_screen}"
    );
    assert_eq!(
        done_screen.matches("最终交付：CSV 导出功能已完成").count(),
        1,
        "Final delivery prose must render ONCE in RESULTS (never duplicated in PROCESS):\n{done_screen}"
    );
}

#[test]
fn v10_project_sidebar_grouping_tasks_drawer_per_task_goal_acceptance() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Project 1 (`alpha-app`) with 2 distinct tasks (different goals, acceptance, statuses).
    store.submit(U1, "Build alpha-app milestones").unwrap();
    store.claim(&router_ctx_turn("t-g1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-g1", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Auth flow",
            "Implement OAuth PKCE login",
            &json!(["PKCE verifier checked", "Refresh token rotated"]),
            "alpha-app",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1_src = store.source(&router_ctx_turn("t-g1", "a1"), U1).unwrap();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &a1_src, "Build auth")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-a1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-a1",
            "ta1",
            "ca1",
            "ready",
            "OAuth PKCE green.",
            &Value::Null,
            None,
            &b1,
            true,
        )
        .unwrap();

    let s1_t2 = store.source(&router_ctx_turn("t-g1", "s2"), U1).unwrap();
    let t2 = store
        .create_task(
            "Export PDF",
            "Generate printable PDF invoice",
            &json!(["A4 margins exact"]),
            "alpha-app",
            &s1_t2,
            "todo",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("t-g1", "r1"),
            U1,
            "Created alpha tasks.",
            "answer",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-g1", "f1"), U1).unwrap();

    // Project 2 (`beta-lib`) with 1 task.
    store.submit(U2, "Release beta-lib").unwrap();
    store.claim(&router_ctx_turn("t-g2", "c2"), 8).unwrap();
    let s2 = store.source(&router_ctx_turn("t-g2", "s2"), U2).unwrap();
    let t3 = store
        .create_task(
            "Core API",
            "Stabilize API",
            &json!(["Semver clean"]),
            "beta-lib",
            &s2,
            "todo",
        )
        .unwrap();
    let tid3 = t3["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("t-g2", "r2"),
            U2,
            "Tracked beta-lib.",
            "answer",
            Some(&tid3),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-g2", "f2"), U2).unwrap();

    // Ad-hoc thread.
    store.submit(U3, "Quick timezone question").unwrap();
    store.claim(&router_ctx_turn("t-g3", "c3"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-g3", "r3"),
            U3,
            "Use UTC timestamps.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-g3", "f3"), U3).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));

    // 1. Canonical 1 Project = 1 Thread IDs + sidebar `Projects` & `Ad-hoc (7d)` grouping.
    assert!(
        app.snapshot
            .threads
            .iter()
            .any(|t| t.id == "project:alpha-app")
    );
    assert!(
        app.snapshot
            .threads
            .iter()
            .any(|t| t.id == "project:beta-lib")
    );
    app.selected_thread_id = Some("project:alpha-app".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let (_, lines) = render_lines(&mut app, 140, 38);
    let screen = lines.join("\n");
    assert!(
        screen.contains("Projects") && screen.contains("Ad-hoc (7d)"),
        "All tab sidebar must render Projects and Ad-hoc (7d) group headers:\n{screen}"
    );
    assert!(
        !screen.contains("Task Contract"),
        "V10 must completely remove legacy Task Contract heading:\n{screen}"
    );

    // Clicking a group header row is a strict no-op (never changes selection).
    let proj_hdr_row = lines
        .iter()
        .position(|l| l.contains("Projects") && !l.contains("Project ·"))
        .expect("Projects header row") as u16;
    click_at(&mut app, 2, proj_hdr_row);
    assert_eq!(app.selected_thread_id.as_deref(), Some("project:alpha-app"));

    // Single-category filter (`Proj`) omits redundant `Projects` / `Ad-hoc (7d)` group headers.
    app.thread_filter = ThreadFilterTab::Project;
    let (_, proj_only_lines) = render_lines(&mut app, 140, 38);
    let proj_only_left: String = proj_only_lines
        .iter()
        .filter_map(|l| l.split_once('│').map(|(left, _)| left))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!proj_only_left.contains("Ad-hoc (7d)"));
    app.thread_filter = ThreadFilterTab::All;

    // 2. Click `▸ Tasks (2 · ◆1 review)` drawer -> expand each task individually for its own Goal & Acceptance!
    let _ = render_lines(&mut app, 140, 42);
    let tasks_btn = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleTasksDrawer)
            )
        })
        .expect("Tasks drawer button");
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    let _ = render_lines(&mut app, 140, 44);

    let t2_row_rect = app
        .hits
        .find_rect(|h| {
            matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleTaskDrawerItem(id)) if id == &tid2)
        })
        .expect("task 2 toggle row");
    click_at(&mut app, t2_row_rect.x + 2, t2_row_rect.y);
    let (_, t2_exp_lines) = render_lines(&mut app, 140, 46);
    let t2_screen = t2_exp_lines.join("\n");
    assert!(
        t2_screen.contains("Generate printable PDF invoice")
            && t2_screen.contains("A4 margins exact")
            && !t2_screen.contains("Implement OAuth PKCE login"),
        "Expanding task #2 must show ONLY task #2's own Goal & Acceptance:\n{t2_screen}"
    );

    // 3. Board -> `[Open Thread ↗]` jumps directly to unique `project:alpha-app`!
    app.mode = UiMode::Board;
    app.board.selected_scope = Some("alpha-app".to_owned());
    app.board.selected_task_id = Some(tid2.clone());
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 140, 36);
    let open_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::BoardViewInThreads(id) if id == &tid2))
        .expect("[Open Thread ↗] hit rect");
    click_at(&mut app, open_btn.x + 1, open_btn.y);
    assert_eq!(app.mode, UiMode::Threads);
    assert_eq!(app.selected_thread_id.as_deref(), Some("project:alpha-app"));
}

#[test]
fn v10_slash_autocomplete_palette_keyboard_mouse_and_no_single_letter_mutations() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(U1, "Test slash palette and key safety")
        .unwrap();
    store.claim(&router_ctx_turn("t-sp1", "c1"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-sp1", "r1"),
            U1,
            "Ready.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-sp1", "f1"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let _ = app.drain_requests();

    // 1. Single-letter mutation keys (`r`, `x`, `p`, `m`, `H`, `a`) in List and Process MUST do nothing;
    //    in Results, `x`, `p`, `m`, `H`, `a` do nothing and `r` only enters safe quote-reply draft mode
    //    with zero write requests (cleared cleanly by `Esc`).
    for focus in [FlowFocus::List, FlowFocus::Process] {
        app.flow_focus = focus;
        for ch in ['r', 'x', 'p', 'm', 'H', 'a'] {
            app.handle_event(key(KeyCode::Char(ch)));
        }
        assert!(
            app.drain_requests().is_empty(),
            "Single-letter keys must never dispatch writes in {focus:?}"
        );
        assert!(
            !app.include_archived,
            "Single-letter 'H' must not toggle archived"
        );
    }
    app.flow_focus = FlowFocus::Results;
    for ch in ['x', 'p', 'm', 'H', 'a'] {
        app.handle_event(key(KeyCode::Char(ch)));
    }
    assert!(
        app.drain_requests().is_empty(),
        "Single-letter keys must never dispatch writes in Results"
    );
    assert!(
        !app.include_archived,
        "Single-letter 'H' must not toggle archived"
    );
    app.handle_event(key(KeyCode::Char('r')));
    assert!(
        app.drain_requests().is_empty(),
        "Single-letter 'r' in Results must only enter safe reply draft mode with zero writes"
    );
    app.handle_event(key(KeyCode::Esc));
    assert!(app.reply_target.is_none());
    assert!(app.composer.is_empty());

    // 2. Press `i` -> jumps straight to Composer; type `/` -> real-time autocomplete palette opens!
    app.flow_focus = FlowFocus::List;
    app.handle_event(key(KeyCode::Char('i')));
    assert_eq!(app.flow_focus, FlowFocus::Composer);
    type_str(&mut app, "/");
    assert!(app.is_slash_palette_open());
    assert_eq!(app.slash_palette_matches().len(), SLASH_COMMANDS.len());
    let (_, pal_lines) = render_lines(&mut app, 136, 34);
    let pal_screen = pal_lines.join("\n");
    assert!(!app.slash_palette_area.is_empty());
    assert!(
        pal_screen.contains("Slash commands")
            && pal_screen.contains("/approve")
            && pal_screen.contains("/cancel"),
        "Slash palette must render directly above Composer:\n{pal_screen}"
    );

    // 3. `↑`/`↓` wrap-around navigation in palette + `Esc` dismisses while keeping draft!
    assert_eq!(app.slash_palette_selected, 0);
    app.handle_event(key(KeyCode::Up));
    assert_eq!(app.slash_palette_selected, SLASH_COMMANDS.len() - 1);
    app.handle_event(key(KeyCode::Down));
    assert_eq!(app.slash_palette_selected, 0);
    app.handle_event(key(KeyCode::Esc));
    assert!(!app.is_slash_palette_open());
    assert_eq!(app.composer.text(), "/");

    // 4. Filter to `/pr` -> `promote` (requires_arg) & `process`; Enter on `promote` completes `/promote ` without sending!
    type_str(&mut app, "pr");
    let matches = app.slash_palette_matches();
    assert_eq!(matches.len(), 2);
    assert_eq!(matches[0].name, "promote");
    assert!(matches[0].requires_arg);
    app.handle_event(key(KeyCode::Enter));
    assert_eq!(app.composer.text(), "/promote ");
    assert!(
        app.drain_requests().is_empty(),
        "Enter on requires_arg slash command must complete into Composer and NEVER send to Router"
    );

    // 5. `Tab` completes `/ren` -> `/rename `!
    app.composer.clear();
    type_str(&mut app, "/ren");
    assert!(app.is_slash_palette_open());
    app.handle_event(key(KeyCode::Tab));
    assert_eq!(app.composer.text(), "/rename ");
    assert!(!app.is_slash_palette_open());

    // 6. Mouse click on palette item `/board` executes immediately!
    app.composer.clear();
    type_str(&mut app, "/bo");
    let _ = render_lines(&mut app, 136, 34);
    let board_item = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::SlashPaletteItem(0)))
        .expect("SlashPaletteItem(0) hit rect");
    click_at(&mut app, board_item.x + 2, board_item.y);
    assert_eq!(app.mode, UiMode::Board);
}

#[test]
fn v10_slash_cancel_rework_dismiss_memory_tasks_process_commands_and_guards() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Manage multi-task project ops").unwrap();
    store.claim(&router_ctx_turn("t-ops", "c1"), 8).unwrap();
    let src = store.source(&router_ctx_turn("t-ops", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Task One",
            "Goal 1",
            &json!(["Acc 1"]),
            "ops-proj",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1_src = store.source(&router_ctx_turn("t-ops", "a1"), U1).unwrap();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &a1_src, "Work 1")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-ops-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-ops-1",
            "to1",
            "co1",
            "ready",
            "Task One ready.",
            &Value::Null,
            None,
            &b1,
            true,
        )
        .unwrap();

    let src2 = store.source(&router_ctx_turn("t-ops", "s2"), U1).unwrap();
    let t2 = store
        .create_task(
            "Task Two",
            "Goal 2",
            &json!(["Acc 2"]),
            "ops-proj",
            &src2,
            "todo",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();

    // Add project memory rule and an unknown Helper alert on this thread.
    let msrc = store.source(&router_ctx_turn("t-ops", "m1"), U1).unwrap();
    store
        .put_memory(
            "ops-proj",
            "deploy_window",
            "Weekdays 10:00 UTC",
            &msrc,
            None,
            true,
        )
        .unwrap();
    let hsrc = store.source(&router_ctx_turn("t-ops", "h1"), U1).unwrap();
    store
        .link_helper("h-unk-1", "helper-agent", "hmsg-unk-1", "ops-helper", &hsrc)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("t-ops", "r1"),
            U1,
            "Ops tasks tracked.",
            "answer",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-ops", "f1"), U1).unwrap();
    // Simulate host restart recovery so the dispatched Helper becomes `unknown`.
    store.recover().unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![json!({
            "session_id": "ws-ops-1",
            "host_status": "running",
            "live_activity": "Running ops script"
        })];
    }
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let proj_tid = "project:ops-proj".to_owned();
    app.selected_thread_id = Some(proj_tid.clone());
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // 1. Strict All Messages guard: thread commands MUST refuse when viewing Chat · All Messages!
    app.select_all_chat(false);
    app.flow_focus = FlowFocus::Composer;
    let _ = app.drain_requests();
    for cmd in [
        "/cancel", "/rework", "/dismiss", "/memory", "/tasks", "/process",
    ] {
        app.composer.clear();
        type_str(&mut app, cmd);
        app.handle_event(key(KeyCode::Enter));
        assert!(
            app.drain_requests().is_empty(),
            "{cmd} in All Messages must emit zero requests"
        );
        assert_eq!(
            app.toast.as_ref().map(|t| t.level),
            Some(ToastLevel::Warning)
        );
    }

    // Select project thread for active slash commands.
    app.all_chat_selected = false;
    app.selected_thread_id = Some(proj_tid.clone());
    refresh(&mut app, &db_path, Some(&client));
    app.flow_focus = FlowFocus::Composer;
    let _ = app.drain_requests();

    // 2. `/tasks` & `/process` toggle UI panes cleanly.
    app.composer.clear();
    type_str(&mut app, "/tasks");
    app.handle_event(key(KeyCode::Enter));
    assert_eq!(app.tasks_drawer_open.get(&proj_tid), Some(&true));

    type_str(&mut app, "/process full");
    app.handle_event(key(KeyCode::Enter));
    assert_eq!(app.process_pane_mode, ProcessPaneMode::Expanded);
    type_str(&mut app, "/process toggle");
    app.handle_event(key(KeyCode::Enter));
    assert_eq!(app.process_pane_mode, ProcessPaneMode::Collapsed);

    // 3. `/memory` toggles memory drawer; `/memory forget deploy_window` dispatches ForgetMemory!
    type_str(&mut app, "/memory");
    app.handle_event(key(KeyCode::Enter));
    assert_eq!(app.memory_expanded_override.get(&proj_tid), Some(&true));
    type_str(&mut app, "/memory forget deploy_window");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    let ledger = ReadOnlyLedger::open(&db_path).unwrap();
    assert!(
        ledger
            .active_memories(Some("ops-proj"), 16)
            .unwrap()
            .is_empty()
    );

    // 4. `/dismiss` dismisses the single unknown Helper!
    type_str(&mut app, "/dismiss");
    app.handle_event(key(KeyCode::Enter));
    let dismiss_reqs = app.drain_requests();
    assert!(
        dismiss_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::DismissHelper { session_id } if session_id == "h-unk-1"
        )),
        "/dismiss must dispatch DismissHelper for unknown helper: {dismiss_reqs:?}"
    );

    // 5. `/rework` without text prefills Composer; `/rework fix edge case` submits clean ThreadFollowUp!
    type_str(&mut app, "/rework");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.composer
            .text()
            .starts_with(&format!("Rework #{}", &tid1[..8])),
        "Bare /rework must prefill Composer: {:?}",
        app.composer.text()
    );
    app.composer.clear();
    type_str(&mut app, "/rework fix edge case");
    app.handle_event(key(KeyCode::Enter));
    let rework_reqs = app.drain_requests();
    assert!(
        rework_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SubmitRouter { text, thread_id: Some(t), .. }
                if t == &proj_tid && text.contains("Please rework task") && text.contains("fix edge case")
        )),
        "/rework <feedback> must submit clean rework follow-up on current thread: {rework_reqs:?}"
    );

    // 6. `/cancel run` cancels running Host session via IPC `cancel_target`!
    type_str(&mut app, "/cancel run");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    {
        let st = backend.state.lock().unwrap();
        assert!(
            st.cancelled_targets
                .iter()
                .any(|(k, id, rev, _)| k == "session" && id == "ws-ops-1" && rev.is_none()),
            "/cancel run must call IPC cancel_target(session, ws-ops-1): {:?}",
            st.cancelled_targets
        );
    }

    // 7. With no running session and 2 active tasks, bare `/cancel` refuses blind guess;
    //    `/cancel #<short_tid2> superseded` cancels ONLY tid2 with exact expected_revision & reason!
    backend.state.lock().unwrap().status_workers.clear();
    refresh(&mut app, &db_path, Some(&client));
    let _ = app.drain_requests();
    app.composer.clear();
    type_str(&mut app, "/cancel");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "Bare /cancel with 2 active tasks must refuse blind guess"
    );
    assert!(
        app.toast
            .as_ref()
            .unwrap()
            .text
            .contains("Multiple active tasks")
    );

    app.composer.clear();
    type_str(&mut app, &format!("/cancel #{} superseded", &tid2[..8]));
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    {
        let st = backend.state.lock().unwrap();
        assert!(
            st.cancelled_targets.iter().any(|(k, id, rev, reason)| {
                k == "task"
                    && id == &tid2
                    && *rev == Some(1)
                    && reason.as_deref() == Some("superseded")
            }),
            "/cancel #<id> <reason> must call IPC cancel_target(task, tid2): {:?}",
            st.cancelled_targets
        );
    }
}

// ============================================================================
// V10 Audit Closure Tests: H3 UI, H4, H7, M2 UI, M4, M6
// ============================================================================

#[test]
fn v10_audit_h3_secondary_task_historical_report_no_impersonation_and_strict_review_guard() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Primary Task A (`in_progress`) so Task B is a non-primary task outside `task_dossier`.
    store.submit(U1, "Setup primary Task A").unwrap();
    store.claim(&router_ctx_turn("t-h3-a", "c-a"), 8).unwrap();
    let sa = store.source(&router_ctx_turn("t-h3-a", "s-a"), U1).unwrap();
    let ta = store
        .create_task(
            "Primary task A",
            "Keep running as primary dossier task",
            &json!(["Primary criterion"]),
            "proj-h3",
            &sa,
            "in_progress",
        )
        .unwrap();
    let tid_a = ta["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("t-h3-a", "r-a"),
            U1,
            "Task A created.",
            "answer",
            Some(&tid_a),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-h3-a", "f-a"), U1).unwrap();

    // Secondary Task B: Run #1 submits a `progress` report R1, Run #2 submits a `ready` report R2 (`review`).
    store.submit(U2, "Start secondary Task B").unwrap();
    store.claim(&router_ctx_turn("t-h3-b1", "c-b1"), 8).unwrap();
    let sb = store
        .source(&router_ctx_turn("t-h3-b1", "s-b1"), U2)
        .unwrap();
    let tb = store
        .create_task(
            "Secondary task B",
            "Deliver schema migration",
            &json!(["Schema migrated", "Zero regressions"]),
            "proj-h3",
            &sb,
            "in_progress",
        )
        .unwrap();
    let tid_b = tb["id"].as_str().unwrap().to_owned();
    let ab_src = store.source(&router_ctx_turn("t-h3-b1", "ab"), U2).unwrap();
    let ab = store
        .create_assignment(&tid_b, "sa-worker", &ab_src, "Run schema migration")
        .unwrap();
    let aid_b = ab["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid_b, "ws-h3-b", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    let bind_b = store
        .report_binding(&aid_b, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply(
            &router_ctx_turn("t-h3-b1", "ack-b1"),
            U2,
            "Dispatched Task B.",
            "ack",
            Some(&tid_b),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("t-h3-b1", "f-b1"), U2)
        .unwrap();

    // Run #1 report: R1 (`progress`).
    let r1 = store
        .add_report(
            "ws-h3-b",
            "turn-b-1",
            "call-b-1",
            "progress",
            "R1 milestone halfway",
            &json!({"step": "halfway"}),
            None,
            &bind_b,
            true,
        )
        .unwrap();
    let r1_id = r1["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&r1_id, "Progress update", Some(U2), Some(&tid_b))
        .unwrap();
    store.claim(&router_ctx_turn("t-h3-r1", "c-r1"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-h3-r1", "rep-r1"),
            &format!("report-{r1_id}"),
            "Midpoint progress relayed.",
            "answer",
            Some(&tid_b),
            Some(&r1_id),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("t-h3-r1", "f-r1"),
            &format!("report-{r1_id}"),
        )
        .unwrap();

    // Run #2 on Task B: R2 (`ready` -> Task B moves to `review`).
    store.submit(U3, "Finish secondary Task B").unwrap();
    store.claim(&router_ctx_turn("t-h3-b2", "c-b2"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-h3-b2", "ack-b2"),
            U3,
            "Continuing Task B.",
            "ack",
            Some(&tid_b),
            None,
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("t-h3-b2", "f-b2"), U3)
        .unwrap();

    let r2 = store
        .add_report(
            "ws-h3-b",
            "turn-b-2",
            "call-b-2",
            "ready",
            "R2 final deliverable complete",
            &json!({"tests": "all green"}),
            None,
            &bind_b,
            true,
        )
        .unwrap();
    let r2_id = r2["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&r2_id, "Ready for review", Some(U3), Some(&tid_b))
        .unwrap();
    store.claim(&router_ctx_turn("t-h3-r2", "c-r2"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-h3-r2", "rep-r2"),
            &format!("report-{r2_id}"),
            "Task B ready for acceptance.",
            "answer",
            Some(&tid_b),
            Some(&r2_id),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("t-h3-r2", "f-r2"),
            &format!("report-{r2_id}"),
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:proj-h3".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    // Render tall Collapsed view so ALL RESULTS cards (R1 + R2) are visible simultaneously.
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, lines) = render_lines(&mut app, 140, 72);
    let screen = lines.join("\n");

    assert!(
        screen.contains("R1 milestone halfway")
            && screen.contains("R2 final deliverable complete")
            && screen.contains("Schema migrated")
            && screen.contains("Zero regressions"),
        "RESULTS must show both R1's own summary and R2's summary + Acceptance:\n{screen}"
    );
    // R1 (progress / historical) MUST NOT impersonate R2 or attach [✓ Approve]!
    assert_eq!(
        screen.matches("R2 final deliverable complete").count(),
        1,
        "R1 card must NEVER impersonate R2's summary:\n{screen}"
    );
    assert_eq!(
        screen.matches("[✓ Approve]").count(),
        1,
        "Only current ready report R2 may render [✓ Approve] (never historical progress R1):\n{screen}"
    );
    let r1_row = lines
        .iter()
        .position(|l| l.contains("R1 milestone halfway"))
        .expect("R1 summary row");
    let r2_row = lines
        .iter()
        .position(|l| l.contains("R2 final deliverable complete"))
        .expect("R2 summary row");
    let approve_row = lines
        .iter()
        .position(|l| l.contains("[✓ Approve]"))
        .expect("R2 approve row");
    assert!(
        r1_row < r2_row && r2_row < approve_row,
        "Single [✓ Approve] must belong strictly to R2 (r1={r1_row}, r2={r2_row}, approve={approve_row}):\n{screen}"
    );

    // Missing exact report record test: even if R1 is missing from `detail.reports` while
    // `task_b.latest_report == Some(R2)`, R1 must NEVER fall back to R2 or render [✓ Approve]!
    if let Some(detail) = app
        .snapshot
        .selected_thread_detail
        .as_mut()
        .map(Arc::make_mut)
    {
        detail.reports.retain(|r| r.id != r1_id);
    }
    let (_, missing_lines) = render_lines(&mut app, 140, 72);
    let missing_screen = missing_lines.join("\n");
    assert_eq!(
        missing_screen
            .matches("R2 final deliverable complete")
            .count(),
        1,
        "Missing exact R1 record must NEVER fall back to task.latest_report (R2):\n{missing_screen}"
    );
    assert_eq!(
        missing_screen.matches("[✓ Approve]").count(),
        1,
        "Missing exact R1 record must NEVER attach [✓ Approve]:\n{missing_screen}"
    );
    assert!(
        missing_screen.contains("(record unavailable)"),
        "Missing exact R1 record must honestly label unavailability:\n{missing_screen}"
    );

    // Also verify non-primary task B works with zero reliance on `task_dossier` (`task_dossier = None`):
    refresh(&mut app, &db_path, Some(&client));
    if let Some(detail) = app
        .snapshot
        .selected_thread_detail
        .as_mut()
        .map(Arc::make_mut)
    {
        detail.task_dossier = None;
    }
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, no_dos_lines) = render_lines(&mut app, 140, 72);
    let no_dos_screen = no_dos_lines.join("\n");
    assert!(
        no_dos_screen.contains("R1 milestone halfway")
            && no_dos_screen.contains("R2 final deliverable complete")
            && no_dos_screen.contains("Schema migrated")
            && no_dos_screen.matches("[✓ Approve]").count() == 1,
        "Non-primary task reports must resolve strictly from detail.reports without task_dossier:\n{no_dos_screen}"
    );
}

#[test]
fn v10_audit_h4_cancel_multi_session_disambiguation_and_host_truth() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Create 2 concurrent active Worker tasks + 1 Helper on the same Project thread.
    store.submit(U1, "Run parallel workers on proj-h4").unwrap();
    store.claim(&router_ctx_turn("t-h4-1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-h4-1", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Worker task 1",
            "G1",
            &json!([]),
            "proj-h4",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1s = store.source(&router_ctx_turn("t-h4-1", "a1"), U1).unwrap();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &a1s, "Do W1")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-h4-aaa111", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e1b = store.claim_effect("owner").unwrap();
    store
        .finish_effect(e1b["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    let s2 = store.source(&router_ctx_turn("t-h4-1", "s2"), U1).unwrap();
    let t2 = store
        .create_task(
            "Worker task 2",
            "G2",
            &json!([]),
            "proj-h4",
            &s2,
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2s = store.source(&router_ctx_turn("t-h4-1", "a2"), U1).unwrap();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &a2s, "Do W2")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let e2 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid2, "ws-h4-bbb222", e2["id"].as_str(), Some("owner"))
        .unwrap();
    let e2b = store.claim_effect("owner").unwrap();
    store
        .finish_effect(e2b["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    let hs = store.source(&router_ctx_turn("t-h4-1", "hs"), U1).unwrap();
    store
        .link_helper("h-h4-ccc333", "helper-agent", "hmsg-h4", "scout", &hs)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("t-h4-1", "r1"),
            U1,
            "Dispatched parallel workers.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-h4-1", "f1"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![
            json!({"session_id": "ws-h4-aaa111", "host_status": "running", "live_activity": "Running W1"}),
            json!({"session_id": "ws-h4-bbb222", "host_status": "running", "live_activity": "Running W2"}),
        ];
        st.status_helpers = vec![json!({"session_id": "h-h4-ccc333", "host_status": "idle"})];
    }
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:proj-h4".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();
    let _ = app.drain_requests();
    app.flow_focus = FlowFocus::Composer;

    // 1. Two running Workers -> BOTH `/cancel` and `/cancel run` MUST refuse blind `.first()`!
    type_str(&mut app, "/cancel");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "Bare /cancel with 2 running Workers must refuse blind cancel"
    );
    assert_eq!(
        app.toast.as_ref().map(|t| t.level),
        Some(ToastLevel::Warning)
    );
    assert!(
        app.toast
            .as_ref()
            .unwrap()
            .text
            .contains("Multiple running sessions")
    );

    app.composer.clear();
    type_str(&mut app, "/cancel run");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "Bare /cancel run with 2 running Workers must refuse blind cancel"
    );
    assert!(
        app.toast
            .as_ref()
            .unwrap()
            .text
            .contains("Multiple running sessions")
    );

    // 2. Explicit `/cancel run ws-h4-bbb` dispatches ONLY `ws-h4-bbb222`!
    app.composer.clear();
    type_str(&mut app, "/cancel run ws-h4-bbb");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    {
        let st = backend.state.lock().unwrap();
        assert_eq!(st.cancelled_targets.len(), 1);
        assert_eq!(st.cancelled_targets[0].0, "session");
        assert_eq!(st.cancelled_targets[0].1, "ws-h4-bbb222");
    }

    // 3. Worker 2 becomes Host `idle`, Helper `scout` becomes Host `running`:
    //    idle Worker 2 must NOT be a candidate, leaving 2 candidates (Worker 1 + Helper scout).
    {
        let mut st = backend.state.lock().unwrap();
        st.cancelled_targets.clear();
        st.status_workers = vec![
            json!({"session_id": "ws-h4-aaa111", "host_status": "running", "live_activity": "Running W1"}),
            json!({"session_id": "ws-h4-bbb222", "host_status": "idle"}),
        ];
        st.status_helpers = vec![
            json!({"session_id": "h-h4-ccc333", "host_status": "running", "live_activity": "Inspecting"}),
        ];
    }
    refresh(&mut app, &db_path, Some(&client));
    let _ = app.drain_requests();
    app.composer.clear();
    type_str(&mut app, "/cancel run");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "1 Worker + 1 Helper running must require explicit disambiguation"
    );
    let warn_text = app.toast.as_ref().unwrap().text.clone();
    assert!(
        warn_text.contains("ws-h4-aa")
            && warn_text.contains("scout")
            && !warn_text.contains("ws-h4-bb"),
        "Disambiguation prompt must list only truly running sessions (excluding idle Worker 2): {warn_text}"
    );

    // Explicit `/cancel run scout` targets the Helper session cleanly!
    app.composer.clear();
    type_str(&mut app, "/cancel run scout");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    {
        let st = backend.state.lock().unwrap();
        assert_eq!(st.cancelled_targets.len(), 1);
        assert_eq!(st.cancelled_targets[0].0, "session");
        assert_eq!(st.cancelled_targets[0].1, "h-h4-ccc333");
    }

    // 4. All sessions Host `idle` -> `/cancel run` must NEVER treat stale ledger state as running!
    {
        let mut st = backend.state.lock().unwrap();
        st.cancelled_targets.clear();
        st.status_workers = vec![
            json!({"session_id": "ws-h4-aaa111", "host_status": "idle"}),
            json!({"session_id": "ws-h4-bbb222", "host_status": "idle"}),
        ];
        st.status_helpers = vec![json!({"session_id": "h-h4-ccc333", "host_status": "idle"})];
    }
    refresh(&mut app, &db_path, Some(&client));
    let _ = app.drain_requests();
    app.composer.clear();
    type_str(&mut app, "/cancel run");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "Host-idle sessions must never be cancelled by /cancel run"
    );
    assert!(
        app.toast
            .as_ref()
            .unwrap()
            .text
            .contains("No running Worker or Helper session")
    );
}

#[test]
fn v10_audit_h7_slash_palette_mask_blocks_header_click_fallthrough() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Review task whose [✓ Approve] / [✕ Cancel] row sits in RESULTS where Slash palette opens.
    store.submit(U1, "Ship release for proj-h7").unwrap();
    store.claim(&router_ctx_turn("t-h7-1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-h7-1", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Release H7",
            "Ship safely",
            &json!(["Verified"]),
            "proj-h7",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid = t1["id"].as_str().unwrap().to_owned();
    let asrc = store.source(&router_ctx_turn("t-h7-1", "a1"), U1).unwrap();
    let assign = store
        .create_assignment(&tid, "sa-worker", &asrc, "Build release")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-h7-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    let bind = store
        .report_binding(&aid, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-h7-1", "rf-1"),
            U1,
            "Dispatched build release.",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    let rep = store
        .add_report(
            "ws-h7-1",
            "turn-h7",
            "call-h7",
            "ready",
            "Release artifacts verified.\n\n- Check 1\n- Check 2\n- Check 3\n- Check 4",
            &json!({}),
            None,
            &bind,
            true,
        )
        .unwrap();
    let rid = rep["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&rid, "Report ready", Some(U1), Some(&tid))
        .unwrap();
    store.claim(&router_ctx_turn("t-h7-r", "c-r"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-h7-r", "r-r"),
            &format!("report-{rid}"),
            "Ready to approve.\n\n- Tail 1\n- Tail 2\n- Tail 3\n- Tail 4\n- Tail 5\n- Tail 6\n- Tail 7\n- Tail 8\n- Tail 9\n- Tail 10",
            "answer",
            Some(&tid),
            Some(&rid),
            None,
        )
        .unwrap();
    store
        .finish(&router_ctx_turn("t-h7-r", "f-r"), &format!("report-{rid}"))
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:proj-h7".to_owned());
    // Collapse PROCESS so RESULTS extends right down to the Composer, directly behind Slash palette.
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    refresh(&mut app, &db_path, Some(&client));

    // 1. Open Slash palette (`/`): its 9-row overlay covers the bottom of RESULTS; read real `header_y`.
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/");
    let _ = render_lines(&mut app, 136, 26);
    assert!(!app.slash_palette_area.is_empty());
    let header_y = app.slash_palette_area.y;

    // 2. Temporarily dismiss palette and scan `results_doc.scroll_top` so `[✓ Approve]` lands EXACTLY on `header_y`!
    app.slash_palette_dismissed = true;
    app.results_doc.following = false;
    let mut aligned_approve = None;
    for top in 0..=40 {
        app.results_doc.scroll_top = top;
        let _ = render_lines(&mut app, 136, 26);
        if let Some(rect) = app.hits.find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ApproveTask { .. })
            )
        }) && rect.y == header_y
        {
            aligned_approve = Some(rect);
            break;
        }
    }
    let aligned_approve = aligned_approve.expect(
        "[✓ Approve] must be alignable to exact slash_palette_area.y via results_doc scroll",
    );
    assert_eq!(
        aligned_approve.y, header_y,
        "[✓ Approve] must align exactly on slash_palette_area.y before re-opening palette"
    );

    // 3. Re-open palette over the exact same scroll_top and verify header mask blocks fall-through!
    app.slash_palette_dismissed = false;
    let _ = render_lines(&mut app, 136, 26);
    let _ = app.drain_requests();

    // Hit-test at `(aligned_approve.x + 2, header_y)` MUST return `SlashPaletteMask` (never `ApproveTask`)!
    assert_eq!(
        app.hits.hit(aligned_approve.x + 2, header_y),
        Some(HitTarget::SlashPaletteMask),
        "Palette header row must mask underlying [✓ Approve] hit target"
    );
    // Clicking the palette header row right over [✓ Approve] must dispatch ZERO write requests!
    click_at(&mut app, aligned_approve.x + 2, header_y);
    let reqs = app.drain_requests();
    assert!(
        !reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::ApproveTask { .. } | WorkerRequest::CancelTarget { .. }
        )),
        "Clicking Slash palette header row must NEVER fall through to ApproveTask/CancelTarget: {reqs:?}"
    );

    // Dismiss palette via Esc -> the exact same coordinate immediately hits `ApproveTask` again!
    app.handle_event(key(KeyCode::Esc));
    let _ = render_lines(&mut app, 136, 26);
    assert!(
        matches!(
            app.hits.hit(aligned_approve.x + 2, header_y),
            Some(HitTarget::DetailAction(
                DetailActionKind::ApproveTask { .. }
            ))
        ),
        "After dismissing Slash palette via Esc, underlying [✓ Approve] must be hit-testable again"
    );
}

#[test]
fn v10_audit_m2_target_cancelled_honest_feedback_for_unclaimed_and_notes() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Long job on proj-m2").unwrap();
    store.claim(&router_ctx_turn("t-m2-1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-m2-1", "s1"), U1).unwrap();
    let t1 = store
        .create_task("Long job", "Run", &json!([]), "proj-m2", &s1, "in_progress")
        .unwrap();
    let tid = t1["id"].as_str().unwrap().to_owned();
    let asrc = store.source(&router_ctx_turn("t-m2-1", "a1"), U1).unwrap();
    let assign = store
        .create_assignment(&tid, "sa-worker", &asrc, "Do work")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-m2-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply(
            &router_ctx_turn("t-m2-1", "r1"),
            U1,
            "Dispatched.",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-m2-1", "f1"), U1).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    backend.state.lock().unwrap().status_workers = vec![
        json!({"session_id": "ws-m2-1", "host_status": "running", "live_activity": "Finalizing"}),
    ];
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:proj-m2".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();
    app.flow_focus = FlowFocus::Composer;

    // 1. Session cancel with `cancel_claimed: false` (finalizing) -> honest Warning toast!
    backend.state.lock().unwrap().next_cancel_response = Some(json!({
        "target_kind": "session",
        "target_id": "ws-m2-1",
        "turn_cancelled": false,
        "cancel_claimed": false,
        "turn_state": "finalizing",
        "cancel_note": "Turn already finalizing"
    }));
    type_str(&mut app, "/cancel run");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    let t_sess = app.toast.as_ref().expect("session cancel toast");
    assert_eq!(t_sess.level, ToastLevel::Warning);
    assert!(
        t_sess.text.contains("not claimed")
            && t_sess.text.contains("finalizing")
            && t_sess.text.contains("Turn already finalizing"),
        "Unclaimed session cancel must surface turn_state and cancel_note: {}",
        t_sess.text
    );

    // 2. Task cancel with `cancel_note` -> Warning toast explaining ledger cancelled + Host note!
    backend.state.lock().unwrap().next_cancel_response = Some(json!({
        "target_kind": "task",
        "target_id": tid,
        "ledger_cancelled": true,
        "turn_cancelled": false,
        "cancel_claimed": false,
        "turn_state": "finalizing",
        "cancel_note": "Host turn could not be interrupted"
    }));
    app.composer.clear();
    type_str(&mut app, &format!("/cancel #{}", &tid[..8]));
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    let t_task = app.toast.as_ref().expect("task cancel toast");
    assert_eq!(t_task.level, ToastLevel::Warning);
    assert!(
        t_task.text.contains("cancelled in ledger")
            && t_task.text.contains("Host turn could not be interrupted"),
        "Task cancel with cancel_note must warn honestly: {}",
        t_task.text
    );
}

#[test]
fn v10_audit_m4_promote_into_existing_project_preserves_target_draft() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Existing Project Thread `project:proj-m4`.
    store.submit(U1, "Init proj-m4").unwrap();
    store.claim(&router_ctx_turn("t-m4-p", "c1"), 8).unwrap();
    let sp = store.source(&router_ctx_turn("t-m4-p", "s1"), U1).unwrap();
    let tp = store
        .create_task("Proj M4", "Goal", &json!([]), "proj-m4", &sp, "todo")
        .unwrap();
    let tid = tp["id"].as_str().unwrap().to_owned();
    store
        .reply(
            &router_ctx_turn("t-m4-p", "r1"),
            U1,
            "Project ready.",
            "answer",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-m4-p", "f1"), U1).unwrap();

    // Separate Ad-hoc Thread A (`req:<U2>`).
    store.submit(U2, "Adhoc discussion to promote").unwrap();
    store.claim(&router_ctx_turn("t-m4-a", "c2"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-m4-a", "r2"),
            U2,
            "Quick adhoc reply.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-m4-a", "f2"), U2).unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    // 1. Select `project:proj-m4` and write an unsent draft `"Draft on P"`.
    app.selected_thread_id = Some("project:proj-m4".to_owned());
    app.all_chat_selected = false;
    app.sync_composer_draft_target();
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Draft on P");
    assert_eq!(app.composer.text(), "Draft on P");

    // 2. Switch to Ad-hoc Thread A (stashes `"Draft on P"` under `project:proj-m4`).
    let adhoc_tid = format!("req:{U2}");
    app.selected_thread_id = Some(adhoc_tid);
    refresh(&mut app, &db_path, Some(&client));
    app.sync_composer_draft_target();
    assert!(app.composer.is_empty());

    // 3. Execute `/promote proj-m4` -> merges into `project:proj-m4` and restores `"Draft on P"`!
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/promote proj-m4");
    app.handle_event(key(KeyCode::Enter));
    flush_requests(&mut app, &db_path, Some(&client), &mut query);
    assert_eq!(app.selected_thread_id.as_deref(), Some("project:proj-m4"));
    assert_eq!(
        app.composer.text(),
        "Draft on P",
        "Promoting into an existing Project must immediately restore that Project's saved draft"
    );

    // 4. Switch to All Messages and back to `project:proj-m4` -> `"Draft on P"` MUST remain intact!
    app.select_all_chat(false);
    assert!(app.composer.is_empty());
    app.all_chat_selected = false;
    app.selected_thread_id = Some("project:proj-m4".to_owned());
    app.sync_composer_draft_target();
    assert_eq!(
        app.composer.text(),
        "Draft on P",
        "Draft on target Project must survive All Messages round-trip after /promote merge"
    );
}

#[test]
fn v10_audit_m6_dismiss_empty_hash_and_duplicate_member_disambiguation() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Link TWO unknown Helpers with the SAME member name `"scout"` on the same Thread.
    store.submit(U1, "Inspect logs with helpers").unwrap();
    store.claim(&router_ctx_turn("t-m6-1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-m6-1", "s1"), U1).unwrap();
    store
        .link_helper("h-m6-aaa111", "helper-agent", "hm-1", "scout", &s1)
        .unwrap();
    let s2 = store.source(&router_ctx_turn("t-m6-1", "s2"), U1).unwrap();
    store
        .link_helper("h-m6-bbb222", "helper-agent", "hm-2", "scout", &s2)
        .unwrap();
    store
        .reply(
            &router_ctx_turn("t-m6-1", "r1"),
            U1,
            "Helpers went unknown.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-m6-1", "f1"), U1).unwrap();
    // Host restart recovery marks both dispatched Helpers `unknown`.
    store.recover().unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let tid = app.snapshot.threads[0].id.clone();
    app.selected_thread_id = Some(tid);
    refresh(&mut app, &db_path, Some(&client));
    assert_eq!(
        app.matching_thread_detail()
            .unwrap()
            .helpers
            .iter()
            .filter(|h| h.state == "unknown")
            .count(),
        2,
        "Both same-name Helpers must be unknown on the selected Thread"
    );
    let _ = app.drain_requests();
    app.flow_focus = FlowFocus::Composer;

    // 1. `/dismiss #` (empty needle after stripping `#`) must reject with ZERO dispatches!
    type_str(&mut app, "/dismiss #");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "/dismiss # must NEVER dismiss any Helper"
    );
    assert_eq!(
        app.toast.as_ref().map(|t| t.level),
        Some(ToastLevel::Warning)
    );

    // 2. `/dismiss scout` with 2 same-name `scout` unknown Helpers must reject and ask for `#<session_id>`!
    app.composer.clear();
    type_str(&mut app, "/dismiss scout");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "/dismiss scout with duplicate member names must refuse blind first-match"
    );
    let dup_toast = app.toast.as_ref().unwrap();
    assert_eq!(dup_toast.level, ToastLevel::Warning);
    assert!(
        dup_toast.text.contains("Multiple unknown Helpers")
            && dup_toast.text.contains("h-m6-aaa")
            && dup_toast.text.contains("h-m6-bbb"),
        "Duplicate member warning must list both short session IDs: {}",
        dup_toast.text
    );

    // 3. Ambiguous session prefix `/dismiss #h-m6-` must also reject!
    app.composer.clear();
    type_str(&mut app, "/dismiss #h-m6-");
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.drain_requests().is_empty(),
        "Ambiguous session prefix must reject"
    );
    assert_eq!(
        app.toast.as_ref().map(|t| t.level),
        Some(ToastLevel::Warning)
    );

    // 4. Unique session prefix `/dismiss #h-m6-b` dispatches ONLY `h-m6-bbb222`!
    app.composer.clear();
    type_str(&mut app, "/dismiss #h-m6-b");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::DismissHelper { session_id } if session_id == "h-m6-bbb222"
        )),
        "/dismiss #h-m6-b must uniquely dispatch DismissHelper(h-m6-bbb222): {reqs:?}"
    );
}

#[test]
fn v10_audit_h2_shared_helper_inspector_never_leaks_last_direct() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Project A (`proj-a`) creates Task A and links Helper session `h-shared`.
    store.submit(U1, "Investigate proj-a metrics").unwrap();
    store.claim(&router_ctx_turn("t-h2-a", "c-a"), 8).unwrap();
    let sa = store.source(&router_ctx_turn("t-h2-a", "s-a"), U1).unwrap();
    let ta = store
        .create_task("Task A", "Goal A", &json!([]), "proj-a", &sa, "todo")
        .unwrap();
    let tid_a = ta["id"].as_str().unwrap().to_owned();
    let ha = store.source(&router_ctx_turn("t-h2-a", "h-a"), U1).unwrap();
    store
        .link_helper("h-shared", "helper-agent", "hm-a", "scout", &ha)
        .unwrap();
    store
        .enqueue_helper("helper-res-a", "Helper answer for A", U1)
        .unwrap();
    store.helper_returned("h-shared", "res-a").unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-h2-a", "ra"),
            U1,
            "Ack A",
            "ack",
            Some(&tid_a),
            None,
            None,
        )
        .unwrap();

    // Project B (`proj-b`) creates Task B and reuses the SAME Helper session `h-shared`.
    store.submit(U2, "Investigate proj-b traces").unwrap();
    store.claim(&router_ctx_turn("t-h2-b", "c-b"), 8).unwrap();
    let sb = store.source(&router_ctx_turn("t-h2-b", "s-b"), U2).unwrap();
    let tb = store
        .create_task("Task B", "Goal B", &json!([]), "proj-b", &sb, "todo")
        .unwrap();
    let tid_b = tb["id"].as_str().unwrap().to_owned();
    store
        .with_db(|c| {
            c.execute(
                "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
                 VALUES('hm-b','h-shared','helper-agent','scout',?1,'send','returned','res-b',200,'hm-a')",
                [U2],
            )
            .map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();
    store
        .enqueue_helper("helper-res-b", "Helper answer for B", U2)
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-h2-b", "rb"),
            U2,
            "Ack B",
            "ack",
            Some(&tid_b),
            None,
            None,
        )
        .unwrap();

    // Direct message + answered reply targeting the shared Helper `h-shared`.
    store
        .register_direct_message(
            "dm-h2-shared",
            "helper",
            "h-shared",
            Some("h-shared"),
            "Direct question to shared helper",
            Some("req-h2-shared"),
        )
        .unwrap();
    store
        .with_db(|c| {
            c.execute(
                "UPDATE agent_direct_messages
                 SET state='answered', reply_text='Secret shared direct answer',
                     answered_at=created_at+100, updated_at=created_at+100
                 WHERE id='dm-h2-shared'",
                [],
            )
            .map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, Some(&client));
    let mut query = app.current_query();

    for proj_tid in ["project:proj-a", "project:proj-b"] {
        app.close_inspector();
        app.expanded_steps.clear();
        app.all_chat_selected = false;
        app.selected_thread_id = Some(proj_tid.to_owned());
        refresh(&mut app, &db_path, Some(&client));

        let detail = app
            .matching_thread_detail()
            .unwrap_or_else(|| panic!("missing workflow detail for {proj_tid}"))
            .clone();
        let helper = detail
            .helpers
            .iter()
            .find(|h| h.session_id == "h-shared")
            .unwrap_or_else(|| panic!("missing shared helper row in {proj_tid}"));
        assert!(
            helper.last_direct.is_none(),
            "Shared helper h-shared on {proj_tid} must NEVER populate last_direct: {:?}",
            helper.last_direct
        );

        let (run_seq, exec_step) = detail
            .runs
            .iter()
            .find_map(|r| {
                r.steps
                    .iter()
                    .find(|s| {
                        s.stage == StepStage::Execute && s.target_ref.as_deref() == Some("h-shared")
                    })
                    .map(|s| (r.run_seq, s.clone()))
            })
            .unwrap_or_else(|| panic!("missing h-shared Execute step in {proj_tid}"));

        // 1. Inline expanded Execute step in PROCESS must never leak the shared direct answer.
        app.expanded_steps.insert(exec_step.id.clone());
        let (_, inline_lines) = render_lines(&mut app, 136, 40);
        let inline_screen = inline_lines.join("\n");
        assert!(
            !inline_screen.contains("Secret shared direct answer")
                && !inline_screen.contains("Direct question to shared helper"),
            "Inline Execute step on {proj_tid} leaked shared helper direct message:\n{inline_screen}"
        );

        // 2. Full Execute Inspector for `h-shared` must never leak the shared direct answer.
        app.open_inspector(detail.thread.id.clone(), run_seq, exec_step);
        flush_requests(&mut app, &db_path, Some(&client), &mut query);
        let (_, insp_lines) = render_lines(&mut app, 136, 36);
        let insp_screen = insp_lines.join("\n");
        assert!(
            !insp_screen.contains("Secret shared direct answer")
                && !insp_screen.contains("Direct question to shared helper"),
            "Execute Inspector on {proj_tid} leaked shared helper direct message:\n{insp_screen}"
        );
    }
}

#[test]
fn v11_frame_writer_dec2026_spinner_cadence_and_idle_snapshot_dirty_gate() {
    use ratatui::backend::CrosstermBackend;
    use ratatui::layout::{Position, Rect};
    use ratatui::style::Style;
    use ratatui::{TerminalOptions, Viewport};
    use std::io::Write;

    assert_eq!(SPINNER_FRAME_MS, 80, "V12.3 spinner cadence must be 80ms");

    #[derive(Default)]
    struct CountingBuf {
        bytes: Vec<u8>,
        writes: usize,
        flushes: usize,
    }
    impl Write for CountingBuf {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.writes += 1;
            self.bytes.extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.flushes += 1;
            Ok(())
        }
    }

    let fw = Arc::new(Mutex::new(FrameWriter::new(CountingBuf::default())));
    let backend = CrosstermBackend::new(SharedFrameWriter::new(Arc::clone(&fw)));
    let mut term = Terminal::with_options(
        backend,
        TerminalOptions {
            viewport: Viewport::Fixed(Rect::new(0, 0, 40, 8)),
        },
    )
    .unwrap();
    draw_frame_synchronized(&mut term, &fw, |frame| {
        frame
            .buffer_mut()
            .set_string(2, 2, "V11 atomic frame", Style::default());
        Some(Position::new(18, 2))
    })
    .unwrap();
    {
        let guard = fw.lock().unwrap();
        assert_eq!(guard.inner().writes, 1, "exactly one underlying write_all");
        assert_eq!(guard.inner().flushes, 1, "exactly one underlying flush");
        assert!(guard.inner().bytes.starts_with(SYNC_OUTPUT_BEGIN));
        assert!(guard.inner().bytes.ends_with(SYNC_OUTPUT_END));
        let raw = String::from_utf8_lossy(&guard.inner().bytes);
        assert!(raw.contains("\x1b[?25l") && raw.contains("\x1b[?25h"));
        // Parse the single atomic DEC 2026 payload through vt100 so ratatui's
        // space-skipping cursor moves (`MoveTo`) reconstruct the exact screen & caret.
        let inner_payload = &guard.inner().bytes
            [SYNC_OUTPUT_BEGIN.len()..guard.inner().bytes.len() - SYNC_OUTPUT_END.len()];
        let mut parser = vt100::Parser::new(
            std::num::NonZeroU16::new(8).unwrap(),
            std::num::NonZeroU16::new(40).unwrap(),
            0,
        );
        parser.process(inner_payload);
        assert!(
            parser.screen().contents().contains("V11 atomic frame"),
            "vt100 parsed frame must contain rendered text: {:?}",
            parser.screen().contents()
        );
        assert_eq!(
            parser.screen().cursor_position(),
            (2, 18),
            "cursor must settle at returned caret position inside the same atomic frame"
        );
    }

    // Idle unchanged snapshot must NOT dirty the UI loop; any real change MUST dirty it.
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();
    store.submit(U1, "Idle dirty gate check").unwrap();
    store.claim(&router_ctx_turn("t-idle-1", "c1"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-idle-1", "r1"),
            U1,
            "Done idle reply.",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store.clone(), backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let snap1 = load_snapshot(&db_path, Some(&client), &app.current_query());
    assert!(
        app.apply_worker_event_dirty(WorkerEvent::Snapshot(Box::new(snap1))),
        "First loaded snapshot must mark dirty"
    );
    assert!(!app.has_active_spinner());
    // Re-load once to stabilize selected_thread_detail for auto-selected thread.
    let snap2 = load_snapshot(&db_path, Some(&client), &app.current_query());
    let _ = app.apply_worker_event_dirty(WorkerEvent::Snapshot(Box::new(snap2)));

    let snap_idle_same = load_snapshot(&db_path, Some(&client), &app.current_query());
    assert!(
        !app.apply_worker_event_dirty(WorkerEvent::Snapshot(Box::new(snap_idle_same))),
        "Identical idle snapshot must NOT mark dirty"
    );

    // Change router status / message -> MUST return true!
    store.submit(U2, "New message arrives").unwrap();
    let snap_changed = load_snapshot(&db_path, Some(&client), &app.current_query());
    assert!(
        app.apply_worker_event_dirty(WorkerEvent::Snapshot(Box::new(snap_changed))),
        "Snapshot with new message must mark dirty"
    );
}

#[test]
fn v11_results_unified_timeline_ack_progress_deliver_ready_and_persistent_working() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(U1, "Build V11 unified timeline feature")
        .unwrap();
    store.claim(&router_ctx_turn("t-tl-1", "c1"), 8).unwrap();
    let src = store.source(&router_ctx_turn("t-tl-1", "s1"), U1).unwrap();
    let task = store
        .create_task(
            "Timeline task",
            "Implement full timeline",
            &json!(["Progress collapsible", "Final ready approves"]),
            "v11-proj",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let asrc = store.source(&router_ctx_turn("t-tl-1", "a1"), U1).unwrap();
    let assign = store
        .create_assignment(&tid, "sa-worker", &asrc, "Implement timeline")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-tl-1", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let bind = store
        .report_binding(&aid, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    // Multi-line Dispatch Ack (collapsed to single-line `▸ Router · Ack` by default).
    store
        .reply(
            &router_ctx_turn("t-tl-1", "ack-1"),
            U1,
            "Ack line 1: 已派发给 Worker 处理。\nAck line 2: 正在检查当前架构。\nAck line 3: 第三行完整补充说明。\nAck line 4: 第四行收尾备注。",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-tl-1", "f1"), U1).unwrap();

    // Intermediate `progress` report + Router forwarding Deliver(progress), while Worker is STILL running!
    let r1 = store
        .add_report(
            "ws-tl-1",
            "turn-prog-1",
            "call-prog-1",
            "progress",
            "Milestone 1 schema done",
            &json!({"files": "2 modified", "checks": "passed"}),
            Some("Proceeding to UI timeline"),
            &bind,
            true,
        )
        .unwrap();
    let r1_id = r1["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&r1_id, "Progress milestone 1", Some(U1), Some(&tid))
        .unwrap();
    store.claim(&router_ctx_turn("t-tl-p1", "cp1"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-tl-p1", "rp1"),
            &format!("report-{r1_id}"),
            "阶段进展播报：已完成第一阶段 schema 改造。",
            "answer",
            Some(&tid),
            Some(&r1_id),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("t-tl-p1", "fp1"),
            &format!("report-{r1_id}"),
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![json!({
            "session_id": "ws-tl-1",
            "host_status": "running",
            "live_activity": "Editing src/ui/flow.rs",
            "tool_count": 3,
            "turn_started_at": 1_700_000_000_000_i64
        })];
    }
    let _server = ChatIpcServer::start(store.clone(), backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:v11-proj".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    // Render mid-flight state: Ack + collapsed Progress + Deliver(progress) + persistent Working!
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    let (_, mid_lines) = render_lines(&mut app, 136, 48);
    let mid_screen = mid_lines.join("\n");
    assert!(
        mid_screen.contains("▸ Router · Ack")
            && mid_screen.contains("Ack line 1")
            && !mid_screen.contains("[▸ more]"),
        "Collapsed multi-line Ack must show unified `▸ Router · Ack` single-line preview without [▸ more]:\n{mid_screen}"
    );
    assert!(
        mid_screen.contains("progress") && mid_screen.contains("Milestone 1 schema done"),
        "Progress report must render as collapsed 1-line timeline entry:\n{mid_screen}"
    );
    assert!(
        !mid_screen.contains("Evidence") && !mid_screen.contains("[✓ Approve]"),
        "Collapsed progress report must not render milestone card or Approve buttons:\n{mid_screen}"
    );
    assert!(
        mid_screen.contains("阶段进展播报：已完成第一阶段 schema 改造。"),
        "Progress deliver must appear in RESULTS timeline:\n{mid_screen}"
    );
    assert!(
        mid_screen.contains("Working · Worker running")
            && mid_screen.contains("Editing src/ui/flow.rs")
            && mid_screen.contains("3 tools"),
        "Even after progress Report + Deliver, active Run must STILL render Working row at bottom:\n{mid_screen}"
    );

    // Click Progress line -> expands evidence & next step inline!
    let prog_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleReportProgress(_))
            )
        })
        .expect("ToggleReportProgress hit rect");
    click_at(&mut app, prog_rect.x + 2, prog_rect.y);
    let (_, exp_prog_lines) = render_lines(&mut app, 136, 48);
    let exp_prog_screen = exp_prog_lines.join("\n");
    assert!(
        exp_prog_screen.contains("progress")
            && exp_prog_screen.contains("Evidence")
            && exp_prog_screen.contains("2 modified")
            && exp_prog_screen.contains("passed")
            && exp_prog_screen.contains("Proceeding to UI timeline"),
        "Clicking Progress entry must expand full summary, evidence, and next step:\n{exp_prog_screen}"
    );
    // Collapse Progress back.
    let prog_rect2 = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleReportProgress(_))
            )
        })
        .expect("ToggleReportProgress rect when expanded");
    click_at(&mut app, prog_rect2.x + 2, prog_rect2.y);

    // Now Worker finishes with `ready` report (R2) + Router sends final Deliver(answer)!
    backend.state.lock().unwrap().status_workers.clear();
    let r2 = store
        .add_report(
            "ws-tl-1",
            "turn-ready-2",
            "call-ready-2",
            "ready",
            "All V11 timeline deliverables verified",
            &json!({"tests": "all green"}),
            None,
            &bind,
            true,
        )
        .unwrap();
    let r2_id = r2["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&r2_id, "Ready for review", Some(U1), Some(&tid))
        .unwrap();
    store.claim(&router_ctx_turn("t-tl-r2", "cr2"), 8).unwrap();
    store
        .reply(
            &router_ctx_turn("t-tl-r2", "rr2"),
            &format!("report-{r2_id}"),
            "最终交付总结：V11 时间线全部验收就绪。",
            "answer",
            Some(&tid),
            Some(&r2_id),
            None,
        )
        .unwrap();
    store
        .finish(
            &router_ctx_turn("t-tl-r2", "fr2"),
            &format!("report-{r2_id}"),
        )
        .unwrap();

    refresh(&mut app, &db_path, Some(&client));
    app.results_doc.jump_to_top();
    let (_, final_lines) = render_lines(&mut app, 136, 60);
    let final_screen = final_lines.join("\n");

    let user_row = final_lines
        .iter()
        .position(|l| l.contains("Build V11 unified timeline feature"))
        .expect("User card row");
    let ack_row = final_lines
        .iter()
        .position(|l| l.contains("Router · Ack"))
        .expect("Persistent Ack row after final deliver");
    let prog_rep_row = final_lines
        .iter()
        .position(|l| l.contains("progress") && l.contains("Milestone 1 schema done"))
        .expect("Progress report row");
    let prog_deliv_row = final_lines
        .iter()
        .position(|l| l.contains("阶段进展播报：已完成第一阶段 schema 改造。"))
        .expect("Progress deliver row");
    let ready_rep_row = final_lines
        .iter()
        .position(|l| l.contains("▾") && l.contains("ready"))
        .expect("Expanded Ready report header row");
    let ready_body_row = final_lines
        .iter()
        .position(|l| l.contains("All V11 timeline deliverables verified"))
        .expect("Ready report body row inside expanded card");
    let approve_row = final_lines
        .iter()
        .position(|l| l.contains("[✓ Approve]"))
        .expect("Approve button row");
    let final_deliv_row = final_lines
        .iter()
        .position(|l| l.contains("最终交付总结：V11 时间线全部验收就绪。"))
        .expect("Final deliver row");

    assert!(
        user_row < ack_row
            && ack_row < prog_rep_row
            && prog_rep_row < ready_rep_row
            && ready_rep_row < ready_body_row
            && ready_body_row < approve_row
            && approve_row < prog_deliv_row
            && prog_deliv_row < final_deliv_row,
        "V12.1 5-section order must unify Worker reports inside 1 Executor block before Router Delivers \
         (got user={user_row}, ack={ack_row}, prog={prog_rep_row}, ready={ready_rep_row}, rbody={ready_body_row}, app={approve_row}, pdel={prog_deliv_row}, fdel={final_deliv_row}):\n{final_screen}"
    );
    assert!(
        final_screen.contains("Progress collapsible")
            && final_screen.contains("Final ready approves")
            && final_screen.matches("[✓ Approve]").count() == 1
            && !final_screen.contains("Working · Worker running"),
        "Final settled timeline must keep Acceptance + single [✓ Approve] and drop Working:\n{final_screen}"
    );
}

#[test]
fn v11_working_row_ack_expand_and_process_live_subrow_click_without_snapback() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Run #1 (completed historical run on project `v11-live`).
    store.submit(U1, "Initial project setup").unwrap();
    store.claim(&router_ctx_turn("t-lv-1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-lv-1", "s1"), U1).unwrap();
    let t1 = store
        .create_task("Setup", "Init repo", &json!([]), "v11-live", &s1, "done")
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    store
        .reply_and_finish(
            &router_ctx_turn("t-lv-1", "r1"),
            U1,
            "Setup completed.",
            "answer",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    // Run #2 (actively running Worker with multi-line Ack and live activity sub-row).
    store.submit(U2, "Run heavy benchmark suite").unwrap();
    store.claim(&router_ctx_turn("t-lv-2", "c2"), 8).unwrap();
    let s2 = store.source(&router_ctx_turn("t-lv-2", "s2"), U2).unwrap();
    let t2 = store
        .create_task(
            "Benchmarks",
            "Run bench",
            &json!([]),
            "v11-live",
            &s2,
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2src = store.source(&router_ctx_turn("t-lv-2", "a2"), U2).unwrap();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &a2src, "Run benchmark")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid2, "ws-bench-2", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-lv-2", "ack2"),
            U2,
            "Ack 1: Started benchmark worker.\nAck 2: Profiling hot path.\nAck 3: Full detailed Ack body paragraph!",
            "ack",
            Some(&tid2),
            None,
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![json!({
            "session_id": "ws-bench-2",
            "host_status": "running",
            "live_activity": "Running criterion bench",
            "tool_count": 4,
            "turn_started_at": 1_700_000_000_000_i64
        })];
    }
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:v11-live".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    // 1. Initial entry into active Thread automatically positions PROCESS to show active Run #2!
    let (_, init_lines) = render_lines(&mut app, 136, 30);
    let init_screen = init_lines.join("\n");
    assert!(
        init_screen.contains("Run #2") && init_screen.contains("Running criterion bench"),
        "First render of active Thread must show active Run #2 in PROCESS:\n{init_screen}"
    );

    // 2. Collapse PROCESS, click LEFT side of RESULTS `Working` row (not just `Trace ↗`!) ->
    //    opens PROCESS, focuses Process, expands Run #2, and sets `process_doc.following = false`!
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    let (_, col_lines) = render_lines(&mut app, 136, 34);
    let working_y = col_lines
        .iter()
        .position(|l| l.contains("Working · Worker running"))
        .expect("Working row in RESULTS") as u16;
    let working_x = app.results_doc.area.x + 5;
    assert!(
        matches!(
            app.hits.hit(working_x, working_y),
            Some(HitTarget::DetailAction(DetailActionKind::JumpToRunTrace(2)))
        ),
        "Left text of Working row must carry JumpToRunTrace(2)"
    );
    click_at(&mut app, working_x, working_y);
    assert_eq!(app.process_pane_mode, ProcessPaneMode::Split);
    assert_eq!(app.flow_focus, FlowFocus::Process);
    assert!(!app.process_doc.following);

    // 3. Click Ack preview in RESULTS -> expands full Ack Markdown body!
    let _ = render_lines(&mut app, 136, 36);
    let ack_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleAck(_))))
        .expect("Ack hit rect");
    click_at(&mut app, ack_rect.x + 3, ack_rect.y);
    let (_, ack_exp_lines) = render_lines(&mut app, 136, 36);
    let ack_exp_screen = ack_exp_lines.join("\n");
    assert!(
        ack_exp_screen.contains("▾ Router · Ack")
            && !ack_exp_screen.contains("[▾ less]")
            && ack_exp_screen.contains("Ack 3: Full detailed Ack body")
            && ack_exp_screen.contains("paragraph!"),
        "Clicking Ack bar must expand full Ack Markdown body:\n{ack_exp_screen}"
    );

    // 4. Click live activity sub-row under collapsed Execute step in PROCESS ->
    //    expands the Execute step AND keeps `process_doc.following == false` across refreshes!
    app.process_doc.following = true;
    let (_, proc_lines) = render_lines(&mut app, 136, 36);
    let live_subrow_y = proc_lines
        .iter()
        .enumerate()
        .find(|&(y, l)| {
            y >= usize::from(app.process_doc.area.y)
                && y < usize::from(app.process_doc.area.bottom())
                && l.contains("Running criterion bench")
        })
        .map(|(y, _)| y as u16)
        .expect("Live activity sub-row inside PROCESS");
    let exec_step_id = app
        .matching_thread_detail()
        .unwrap()
        .runs
        .iter()
        .find(|r| r.run_seq == 2)
        .unwrap()
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap()
        .id
        .clone();
    let live_x = app.process_doc.area.x + 8;
    assert_eq!(
        app.hits.hit(live_x, live_subrow_y),
        Some(HitTarget::DetailAction(
            DetailActionKind::ToggleProcessSessionInline {
                run_seq: 2,
                step_id: exec_step_id.clone(),
            }
        )),
        "Session child row under active Execute step must carry ToggleProcessSessionInline"
    );
    click_at(&mut app, live_x, live_subrow_y);
    assert!(
        app.process_session_expanded.contains(&exec_step_id),
        "Clicking Session row must expand active Execute inline session"
    );
    assert!(
        !app.process_doc.following,
        "Manual step expand must disable process_doc.following to prevent snap-back"
    );
    let _ = render_lines(&mut app, 136, 36);
    assert!(
        !app.process_doc.following,
        "Subsequent render after manual expand must keep process_doc.following == false"
    );
}

#[test]
fn v11_running_worker_inline_inspect_uses_live_session_not_stale_turn() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "project:v11-stream".to_owned(),
        kind: ThreadKind::Project,
        title: "v11-stream".to_owned(),
        scope: Some("v11-stream".to_owned()),
        status: "in_progress".to_owned(),
        needs_you: false,
        active: true,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 2,
        report_count: 0,
        latest_request_id: "req-2".to_owned(),
        first_user_seq: 1,
        last_user_seq: 2,
        primary_task_id: Some("t-live".to_owned()),
        primary_worker_id: Some("a-live".to_owned()),
        primary_worker_session_id: Some("ws-live".to_owned()),
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_020_000,
        request_ids: vec!["req-1".to_owned(), "req-2".to_owned()],
        task_ids: vec!["t-live".to_owned()],
        custom_title: None,
        archived_at: None,
    };
    let step_hist = WorkflowStepRow {
        id: "run-1-worker".to_owned(),
        stage: StepStage::Execute,
        status: "done".to_owned(),
        title: "Worker".to_owned(),
        summary: "sa-worker · Run 1".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-live".to_owned()),
        secondary_ref: Some("a-live".to_owned()),
        timestamp_ms: Some(1_700_000_001_000),
        duration_ms: Some(4_000),
        badge: Some("completed".to_owned()),
        detail_text: None,
        run_turn_id: Some("turn-hist-1".to_owned()),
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
    };
    let step_running = WorkflowStepRow {
        id: "run-2-worker".to_owned(),
        stage: StepStage::Execute,
        status: "running".to_owned(),
        title: "Worker".to_owned(),
        summary: "sa-worker · Run 2".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-live".to_owned()),
        secondary_ref: Some("a-live".to_owned()),
        timestamp_ms: Some(1_700_000_010_000),
        duration_ms: None,
        badge: None,
        detail_text: None,
        run_turn_id: Some("turn-prog-2".to_owned()),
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
    };
    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-1".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run 1".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_005_000),
        steps: vec![step_hist.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-2".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run 2".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![step_running.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let detail = minicore_ext_superagent::store::ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run1.clone(), run2.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "ws-live".to_owned(),
            SessionLiveOverlay {
                host_status: Some("running".to_owned()),
                live_activity: Some("Running live tests".to_owned()),
                session_live: Some(true),
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };

    // Running Worker step must resolve to live ("worker", "ws-live"), NOT pinned to early progress turn!
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run2, &step_running),
        Some(("worker".to_owned(), "ws-live".to_owned()))
    );
    // Settled historical Worker step stays turn-isolated!
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run1, &step_hist),
        Some(("worker".to_owned(), "turn:ws-live:turn-hist-1".to_owned()))
    );

    // Expand both and confirm current_query().inspect_targets matches flow.rs lookup 1:1.
    app.expanded_steps.insert(step_hist.id.clone());
    app.expanded_steps.insert(step_running.id.clone());
    let q = app.current_query();
    assert!(
        q.inspect_targets
            .contains(&("worker".to_owned(), "ws-live".to_owned()))
            && q.inspect_targets
                .contains(&("worker".to_owned(), "turn:ws-live:turn-hist-1".to_owned())),
        "current_query().inspect_targets must match live & historical targets: {:?}",
        q.inspect_targets
    );

    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-live".to_owned()),
        minicore_ext_superagent::ui::SessionTranscript::from_ipc_value(
            "worker",
            "ws-live",
            &json!({
                "items": [{"kind": "assistant", "position": 10, "text": "LIVE_STREAM_TOKEN_V11"}]
            }),
        ),
    );
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "turn:ws-live:turn-hist-1".to_owned()),
        minicore_ext_superagent::ui::SessionTranscript::from_ipc_value(
            "worker",
            "turn:ws-live:turn-hist-1",
            &json!({
                "items": [{"kind": "assistant", "position": 1, "text": "HIST_TURN_TOKEN_V11"}]
            }),
        ),
    );
    app.process_pane_mode = ProcessPaneMode::Expanded;
    let (_, lines) = render_lines(&mut app, 136, 48);
    let screen = lines.join("\n");
    assert!(
        screen.contains("LIVE_STREAM_TOKEN_V11") && screen.contains("HIST_TURN_TOKEN_V11"),
        "Running step must render live session stream while historical step keeps turn slice:\n{screen}"
    );
}

#[test]
fn v11_click_drift_tolerance_for_readonly_and_strict_guard_for_writes() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Review click guard test").unwrap();
    store.claim(&router_ctx_turn("t-cg-1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-cg-1", "s1"), U1).unwrap();
    let task = store
        .create_task(
            "Guard task",
            "Verify click guard",
            &json!(["Strict writes"]),
            "v11-guard",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let asrc = store.source(&router_ctx_turn("t-cg-1", "a1"), U1).unwrap();
    let assign = store
        .create_assignment(&tid, "sa-worker", &asrc, "Do work")
        .unwrap();
    let aid = assign["id"].as_str().unwrap().to_owned();
    let eff1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-cg-1", eff1["id"].as_str(), Some("owner"))
        .unwrap();
    let eff2 = store.claim_effect("owner").unwrap();
    let bind = store
        .report_binding(&aid, eff2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(eff2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-cg-1", "ack1"),
            U1,
            "Dispatched worker for guard test.",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    let rep = store
        .add_report(
            "ws-cg-1",
            "turn-cg-1",
            "call-cg-1",
            "ready",
            "Ready to approve",
            &json!({}),
            None,
            &bind,
            true,
        )
        .unwrap();
    let rid = rep["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&rid, "Ready", Some(U1), Some(&tid))
        .unwrap();
    store.claim(&router_ctx_turn("t-cg-2", "c2"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-cg-2", "r2"),
            &format!("report-{rid}"),
            "Done.",
            "answer",
            Some(&tid),
            Some(&rid),
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:v11-guard".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 136, 42);

    // 1. Read-only ToggleStepInline with 1-cell drift (no Drag event) inside PROCESS -> still triggers!
    let step_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleStepInline { .. })
            )
        })
        .expect("ToggleStepInline rect");
    let target_step_id = match app.hits.hit(step_rect.x + 2, step_rect.y) {
        Some(HitTarget::DetailAction(DetailActionKind::ToggleStepInline { step_id, .. })) => {
            step_id
        }
        other => panic!("unexpected hit: {other:?}"),
    };
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: step_rect.x + 2,
        row: step_rect.y,
        modifiers: KeyModifiers::NONE,
    }));
    // Release 1 row away (same PROCESS pane, manhattan == 1, no Drag) -> must still toggle!
    let drift_row = if step_rect.y + 1 < app.process_doc.area.bottom() {
        step_rect.y + 1
    } else {
        step_rect.y.saturating_sub(1)
    };
    assert_eq!(drift_row.abs_diff(step_rect.y), 1);
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: step_rect.x + 2,
        row: drift_row,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        app.expanded_steps.contains(&target_step_id),
        "Read-only ToggleStepInline must tolerate <=1-cell drift within PROCESS"
    );

    // 2. Write button [✓ Approve] with 1-cell drift -> STRICTLY REFUSED!
    let _ = render_lines(&mut app, 136, 42);
    let approve_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ApproveTask { .. })
            )
        })
        .expect("[✓ Approve] rect");
    let _ = app.drain_requests();
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: approve_rect.x + 1,
        row: approve_rect.y,
        modifiers: KeyModifiers::NONE,
    }));
    // Simulate redraw clearing/moving the button before MouseUp at the same cell, or 1-row drift!
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: approve_rect.x + 1,
        row: approve_rect.y.saturating_add(1),
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        !app.drain_requests()
            .iter()
            .any(|r| matches!(r, WorkerRequest::ApproveTask { .. })),
        "Write button [✓ Approve] must NEVER trigger when release target differs"
    );

    // 3. Write button [✕ Cancel] with redraw-shifted HitMap -> STRICTLY REFUSED!
    let cancel_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::CancelTask { .. })
            )
        })
        .expect("[✕ Cancel] rect");
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: cancel_rect.x + 1,
        row: cancel_rect.y,
        modifiers: KeyModifiers::NONE,
    }));
    app.hits.clear();
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: cancel_rect.x + 1,
        row: cancel_rect.y,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        !app.drain_requests()
            .iter()
            .any(|r| matches!(r, WorkerRequest::CancelTarget { .. })),
        "Write button [✕ Cancel] must NEVER trigger when redraw shifted it away"
    );

    // 4. Exact [✓ Approve] click (up_hit == down_hit) still works normally!
    let _ = render_lines(&mut app, 136, 42);
    let approve_exact = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ApproveTask { .. })
            )
        })
        .expect("[✓ Approve] exact rect");
    click_at(&mut app, approve_exact.x + 1, approve_exact.y);
    assert!(
        app.drain_requests()
            .iter()
            .any(|r| matches!(r, WorkerRequest::ApproveTask { .. })),
        "Exact click on [✓ Approve] must still queue ApproveTask"
    );
}

#[test]
fn v11_process_pane_ignores_mouse_wheel_while_keeping_results_wheel_and_keyboard_scroll() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    for i in 1..=6 {
        let mid = format!("{i:032x}");
        let turn = format!("t-whl-{i}");
        store
            .submit(&mid, &format!("Wheel check message #{i}\nLine 2\nLine 3"))
            .unwrap();
        store.claim(&router_ctx_turn(&turn, "c"), 8).unwrap();
        let src = store.source(&router_ctx_turn(&turn, "s"), &mid).unwrap();
        let t = store
            .create_task(
                &format!("Wheel task {i}"),
                "Verify scroll rules",
                &json!([]),
                "v11-wheel",
                &src,
                "done",
            )
            .unwrap();
        let tid = t["id"].as_str().unwrap().to_owned();
        store
            .reply_and_finish(
                &router_ctx_turn(&turn, "r"),
                &mid,
                &format!("Answer #{i}\n\nDetails line A\nDetails line B"),
                "answer",
                Some(&tid),
                None,
                None,
            )
            .unwrap();
    }

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:v11-wheel".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    app.results_doc.scroll_top = 0;
    app.results_doc.following = false;
    app.process_doc.scroll_top = 0;
    app.process_doc.following = false;
    let _ = render_lines(&mut app, 136, 30);
    assert!(app.results_doc.max_scroll() > 0);
    assert!(app.process_doc.max_scroll() > 0);

    // V12.4: Wheel Down & Up over PROCESS -> scrolls ONLY process_doc (never results_doc or thread selection)!
    let initial_thread = app.selected_thread_id.clone();
    let px = app.process_doc.area.x + 3;
    let py = app.process_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: px,
        row: py,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        app.process_doc.scroll_top > 0,
        "V12.4: Wheel Down over PROCESS must scroll process_doc"
    );
    assert_eq!(
        app.results_doc.scroll_top, 0,
        "Scrolling PROCESS must never scroll RESULTS"
    );
    assert_eq!(
        app.selected_thread_id, initial_thread,
        "Scrolling PROCESS must never switch the selected Thread"
    );
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollUp,
        column: px,
        row: py,
        modifiers: KeyModifiers::NONE,
    }));
    assert_eq!(app.process_doc.scroll_top, 0);
    assert_eq!(app.results_doc.scroll_top, 0);

    // Wheel Down over RESULTS -> scrolls results_doc normally!
    let rx = app.results_doc.area.x + 3;
    let ry = app.results_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: rx,
        row: ry,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(app.results_doc.scroll_top > 0);
    assert_eq!(app.process_doc.scroll_top, 0);

    // Keyboard navigation after Tab into FlowFocus::Process scrolls process_doc normally!
    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Tab));
    assert_eq!(app.flow_focus, FlowFocus::Process);
    app.handle_event(key(KeyCode::PageDown));
    assert!(
        app.process_doc.scroll_top > 0,
        "Keyboard scrolling in FlowFocus::Process must still work"
    );
}

#[test]
fn v11_audit_m2_historical_waiting_blocked_failed_worker_runs_stay_isolated() {
    use minicore_ext_superagent::ui::flow::is_step_running_now;

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "project:v11-m2".to_owned(),
        kind: ThreadKind::Project,
        title: "v11-m2".to_owned(),
        scope: Some("v11-m2".to_owned()),
        status: "in_progress".to_owned(),
        needs_you: false,
        active: true,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 4,
        report_count: 0,
        latest_request_id: "dm-4".to_owned(),
        first_user_seq: 1,
        last_user_seq: 4,
        primary_task_id: Some("t-m2".to_owned()),
        primary_worker_id: Some("a-m2".to_owned()),
        primary_worker_session_id: Some("ws-shared-m2".to_owned()),
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_040_000,
        request_ids: vec!["req-1".to_owned(), "req-2".to_owned(), "req-3".to_owned()],
        task_ids: vec!["t-m2".to_owned()],
        custom_title: None,
        archived_at: None,
    };
    let make_worker_step =
        |id: &str, status: &str, turn_id: Option<&str>, ts: i64| WorkflowStepRow {
            id: id.to_owned(),
            stage: StepStage::Execute,
            status: status.to_owned(),
            title: "Worker #m2".to_owned(),
            summary: "sa-worker · Shared session".to_owned(),
            target_kind: "worker".to_owned(),
            target_ref: Some("ws-shared-m2".to_owned()),
            secondary_ref: Some("a-m2".to_owned()),
            timestamp_ms: Some(ts),
            duration_ms: None,
            badge: None,
            detail_text: None,
            run_turn_id: turn_id.map(str::to_owned),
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
        };
    let step1 = make_worker_step("r1-w", "waiting", Some("turn-wait-1"), 1_700_000_010_000);
    let step2 = make_worker_step("r2-w", "blocked", Some("turn-blk-2"), 1_700_000_020_000);
    let step3 = make_worker_step("r3-w", "failed", Some("turn-fail-3"), 1_700_000_030_000);
    let step4 = make_worker_step("r4-w", "running", None, 1_700_000_040_000);

    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-1".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run 1 waiting".to_owned(),
        status: "waiting".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![step1.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-2".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run 2 blocked".to_owned(),
        status: "blocked".to_owned(),
        started_at: 1_700_000_020_000,
        finished_at: None,
        steps: vec![step2.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let run3 = WorkflowRunRow {
        run_seq: 3,
        request_id: "req-3".to_owned(),
        user_seq: 3,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run 3 failed without report".to_owned(),
        status: "failed".to_owned(),
        started_at: 1_700_000_030_000,
        finished_at: Some(1_700_000_035_000),
        steps: vec![step3.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let run4 = WorkflowRunRow {
        run_seq: 4,
        request_id: "dm-4".to_owned(),
        user_seq: 4,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct follow-up".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_040_000,
        finished_at: None,
        steps: vec![step4.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let detail = minicore_ext_superagent::store::ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run1.clone(), run2.clone(), run3.clone(), run4.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "ws-shared-m2".to_owned(),
            SessionLiveOverlay {
                host_status: Some("running".to_owned()),
                live_activity: Some("Running direct follow-up".to_owned()),
                session_live: Some(true),
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };

    assert!(!is_step_running_now(&app, &detail, &run1, &step1));
    assert!(!is_step_running_now(&app, &detail, &run2, &step2));
    assert!(!is_step_running_now(&app, &detail, &run3, &step3));
    assert!(is_step_running_now(&app, &detail, &run4, &step4));

    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run1, &step1),
        Some((
            "worker".to_owned(),
            "turn:ws-shared-m2:turn-wait-1".to_owned()
        ))
    );
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run2, &step2),
        Some((
            "worker".to_owned(),
            "turn:ws-shared-m2:turn-blk-2".to_owned()
        ))
    );
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run3, &step3),
        Some((
            "worker".to_owned(),
            "turn:ws-shared-m2:turn-fail-3".to_owned()
        ))
    );
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run4, &step4),
        Some(("worker".to_owned(), "ws-shared-m2".to_owned()))
    );

    // Expand all 4 runs/steps and verify query inspect_targets stay strictly turn-isolated for Runs #1-#3.
    for seq in 1..=4 {
        app.run_collapse_overrides
            .insert(("project:v11-m2".to_owned(), seq), true);
    }
    for sid in ["r1-w", "r2-w", "r3-w", "r4-w"] {
        app.expanded_steps.insert(sid.to_owned());
    }
    let q = app.current_query();
    for expected in [
        ("worker", "turn:ws-shared-m2:turn-wait-1"),
        ("worker", "turn:ws-shared-m2:turn-blk-2"),
        ("worker", "turn:ws-shared-m2:turn-fail-3"),
        ("worker", "ws-shared-m2"),
    ] {
        assert!(
            q.inspect_targets
                .contains(&(expected.0.to_owned(), expected.1.to_owned())),
            "missing expected inspect target {expected:?} in {:?}",
            q.inspect_targets
        );
    }

    // Only the live Direct Run #4 may render `Working · Worker running` in RESULTS!
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, lines) = render_lines(&mut app, 136, 56);
    let screen = lines.join("\n");
    assert_eq!(
        screen.matches("Working · Worker running").count(),
        1,
        "Historical waiting/blocked/failed runs must NEVER show Working:\n{screen}"
    );
}

#[test]
fn v11_audit_m3_cancelled_run_with_stale_progress_report_never_spins_or_shows_working() {
    use minicore_ext_superagent::store::ReportRow;
    use minicore_ext_superagent::ui::flow::is_step_running_now;

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "project:v11-m3".to_owned(),
        kind: ThreadKind::Project,
        title: "v11-m3".to_owned(),
        scope: Some("v11-m3".to_owned()),
        status: "cancelled".to_owned(),
        needs_you: false,
        active: false,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 1,
        report_count: 1,
        latest_request_id: "req-m3".to_owned(),
        first_user_seq: 1,
        last_user_seq: 1,
        primary_task_id: Some("t-m3".to_owned()),
        primary_worker_id: Some("a-m3".to_owned()),
        primary_worker_session_id: Some("ws-m3".to_owned()),
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_020_000,
        request_ids: vec!["req-m3".to_owned()],
        task_ids: vec!["t-m3".to_owned()],
        custom_title: None,
        archived_at: None,
    };
    let exec_step = WorkflowStepRow {
        id: "run-1-exec-m3".to_owned(),
        stage: StepStage::Execute,
        status: "cancelled".to_owned(),
        title: "Worker #m3".to_owned(),
        summary: "sa-worker · Cancelled task".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-m3".to_owned()),
        secondary_ref: Some("a-m3".to_owned()),
        timestamp_ms: Some(1_700_000_010_000),
        duration_ms: Some(5_000),
        badge: Some("cancelled".to_owned()),
        detail_text: None,
        run_turn_id: Some("turn-m3".to_owned()),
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
    };
    // Deliberately retain a stale `status: "running"` on a progress Report step!
    let stale_prog_report = WorkflowStepRow {
        id: "run-1-rep-m3".to_owned(),
        stage: StepStage::Report,
        status: "running".to_owned(),
        title: "Worker Report · progress".to_owned(),
        summary: "Halfway before cancel".to_owned(),
        target_kind: "report".to_owned(),
        target_ref: Some("rep-m3".to_owned()),
        secondary_ref: Some("t-m3".to_owned()),
        timestamp_ms: Some(1_700_000_012_000),
        duration_ms: None,
        badge: Some("✓ current".to_owned()),
        detail_text: Some("Halfway before cancel".to_owned()),
        run_turn_id: None,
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
    };
    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m3".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Cancelled work".to_owned(),
        status: "cancelled".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: Some(1_700_000_015_000),
        steps: vec![exec_step.clone(), stale_prog_report.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let detail = minicore_ext_superagent::store::ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run.clone()],
        tasks: Vec::new(),
        reports: vec![ReportRow {
            id: "rep-m3".to_owned(),
            assignment_id: "a-m3".to_owned(),
            session_id: "ws-m3".to_owned(),
            turn_id: "turn-m3".to_owned(),
            call_id: "call-m3".to_owned(),
            kind: "progress".to_owned(),
            summary: "Halfway before cancel".to_owned(),
            evidence: json!({}),
            next_step: None,
            created_at: 1_700_000_012_000,
            revision: Some(1),
            source_message_id: Some("req-m3".to_owned()),
            current: true,
            raw_kind: None,
            waiting_for: None,
            approvable: false,
            accepted: false,
        }],
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "ws-m3".to_owned(),
            SessionLiveOverlay {
                host_status: Some("running".to_owned()),
                session_live: Some(true),
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };

    assert!(
        !is_step_running_now(&app, &detail, &run, &stale_prog_report),
        "StepStage::Report must NEVER be considered actively running"
    );
    assert!(
        !is_step_running_now(&app, &detail, &run, &exec_step),
        "Cancelled Execute step must NEVER be considered actively running"
    );
    assert!(
        !app.has_active_spinner(),
        "Cancelled run with stale progress report must NOT spin"
    );

    app.process_pane_mode = ProcessPaneMode::Split;
    let (_, lines) = render_lines(&mut app, 136, 36);
    let screen = lines.join("\n");
    assert!(
        !screen.contains("Working"),
        "Cancelled run must NOT render Working row in RESULTS:\n{screen}"
    );
    assert!(
        !SPINNER_FRAMES.iter().any(|g| screen.contains(g)),
        "Cancelled run must NOT render any Braille spinner glyph in RESULTS or PROCESS:\n{screen}"
    );
}

#[test]
fn v11_audit_m5_idle_tick_refreshes_on_minute_bucket_and_ttl_expiry_only() {
    // 1_700_000_040_000 ms is an exact multiple of 60_000 ms (minute bucket M = 28_333_334).
    const BASE_MIN: i64 = 1_700_000_040_000;
    let t0 = BASE_MIN + 10_000; // M + 10s
    let exp = BASE_MIN + 100_000; // M + 100s (in minute M+1, rem = 90s at t0)

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "req:adhoc-m5".to_owned(),
        kind: ThreadKind::Adhoc,
        title: "Quick ad-hoc check".to_owned(),
        scope: None,
        status: "done".to_owned(),
        needs_you: false,
        active: false,
        pinned: false,
        expires_at: Some(exp),
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 1,
        report_count: 0,
        latest_request_id: "adhoc-m5".to_owned(),
        first_user_seq: 1,
        last_user_seq: 1,
        primary_task_id: None,
        primary_worker_id: None,
        primary_worker_session_id: None,
        primary_helper_session_id: None,
        executor_label: "Direct".to_owned(),
        updated_at: t0,
        request_ids: vec!["adhoc-m5".to_owned()],
        task_ids: Vec::new(),
        custom_title: None,
        archived_at: None,
    };
    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.now_ms = t0;
    let (_, init_lines) = render_lines(&mut app, 136, 28);
    let init_screen = init_lines.join("\n");
    assert_eq!(app.last_drawn_now_ms, t0);
    assert!(
        init_screen.contains("now") && init_screen.contains("1m left"),
        "Initial idle screen must show `now` and `1m left`:\n{init_screen}"
    );

    // 1. Same minute bucket, no TTL crossing (`rem = 75s >= 60s`) -> returns false (zero idle redraw).
    assert!(
        !app.tick_at_dirty(BASE_MIN + 25_000),
        "Same-minute idle tick without TTL boundary must NOT mark dirty"
    );

    // 2. Same minute bucket, crosses `< 60s` TTL threshold (`rem = 55s`) -> returns true.
    assert!(
        app.tick_at_dirty(BASE_MIN + 45_000),
        "Crossing <60s Ad-hoc TTL threshold must mark dirty"
    );
    let _ = render_lines(&mut app, 136, 28);
    assert_eq!(app.last_drawn_now_ms, BASE_MIN + 45_000);
    assert!(
        !app.tick_at_dirty(BASE_MIN + 55_000),
        "After redraw, subsequent same-minute tick before expiry must return false"
    );

    // 3. Crosses minute bucket (M -> M+1, `diff_ms = 65s` -> `now` becomes `1m`) -> returns true!
    assert!(
        app.tick_at_dirty(BASE_MIN + 75_000),
        "Crossing minute boundary with visible threads must mark dirty"
    );
    let (_, min1_lines) = render_lines(&mut app, 136, 28);
    let min1_screen = min1_lines.join("\n");
    assert_eq!(app.last_drawn_now_ms, BASE_MIN + 75_000);
    assert!(
        min1_screen.contains("1m"),
        "Redraw after minute rollover must advance relative time to `1m`:\n{min1_screen}"
    );
    assert!(
        !app.tick_at_dirty(BASE_MIN + 85_000),
        "Same minute after minute-rollover redraw must return false"
    );

    // 4. Same minute (M+1), crosses Ad-hoc TTL expiry (`now_ms == exp`) -> returns true!
    assert!(
        app.tick_at_dirty(exp),
        "Crossing Ad-hoc TTL expiry boundary must mark dirty immediately"
    );
    let (_, exp_lines) = render_lines(&mut app, 136, 28);
    let exp_screen = exp_lines.join("\n");
    assert_eq!(app.last_drawn_now_ms, exp);
    assert!(
        exp_screen.contains("expired"),
        "Redraw after TTL expiry must display `expired`:\n{exp_screen}"
    );
    assert!(
        !app.tick_at_dirty(BASE_MIN + 110_000),
        "Same minute after expiry redraw must return false"
    );
}

#[test]
fn v11_audit_m2_queued_or_failed_direct_run_never_steals_live_running_worker() {
    use minicore_ext_superagent::ui::flow::is_step_running_now;

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "project:v11-m2-queued".to_owned(),
        kind: ThreadKind::Project,
        title: "v11-m2-queued".to_owned(),
        scope: Some("v11-m2-queued".to_owned()),
        status: "in_progress".to_owned(),
        needs_you: false,
        active: true,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 2,
        report_count: 1,
        latest_request_id: "dm-q2".to_owned(),
        first_user_seq: 1,
        last_user_seq: 2,
        primary_task_id: Some("t-q".to_owned()),
        primary_worker_id: Some("a-q".to_owned()),
        primary_worker_session_id: Some("ws-q".to_owned()),
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_020_000,
        request_ids: vec!["req-q1".to_owned()],
        task_ids: vec!["t-q".to_owned()],
        custom_title: None,
        archived_at: None,
    };

    // Run #1: Actively running Worker with an early progress `run_turn_id`.
    let step1 = WorkflowStepRow {
        id: "run-1-worker-q".to_owned(),
        stage: StepStage::Execute,
        status: "running".to_owned(),
        title: "Worker #q".to_owned(),
        summary: "sa-worker · Main task".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-q".to_owned()),
        secondary_ref: Some("a-q".to_owned()),
        timestamp_ms: Some(1_700_000_010_000),
        duration_ms: None,
        badge: Some("dispatched".to_owned()),
        detail_text: None,
        run_turn_id: Some("turn-prog-1".to_owned()),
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
    };
    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-q1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "Implement core module".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![step1.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Scenario 1: Direct Run #2 is queued behind Run #1 (`badge = "queued_effect"`, `run_turn_id = None`).
    let step2_queued = WorkflowStepRow {
        id: "direct-exec-q2".to_owned(),
        stage: StepStage::Execute,
        status: "running".to_owned(),
        title: "Worker #q".to_owned(),
        summary: "sa-worker · Follow-up".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-q".to_owned()),
        secondary_ref: Some("a-q".to_owned()),
        timestamp_ms: Some(1_700_000_015_000),
        duration_ms: None,
        badge: Some("queued_effect".to_owned()),
        detail_text: Some("Please also add unit tests".to_owned()),
        run_turn_id: None,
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
    };
    let run2_queued = WorkflowRunRow {
        run_seq: 2,
        request_id: "dm-q2".to_owned(),
        user_seq: 2,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_015_000,
        finished_at: None,
        steps: vec![step2_queued.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let detail_queued = minicore_ext_superagent::store::ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run1.clone(), run2_queued.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail_queued.clone()));
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "ws-q".to_owned(),
            SessionLiveOverlay {
                host_status: Some("running".to_owned()),
                live_activity: Some("Running cargo test".to_owned()),
                tool_count: Some(2),
                session_live: Some(true),
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };

    // Run #1 stays live, streams live ("worker", "ws-q"), and owns Working; queued Run #2 does NOT steal it!
    assert!(is_step_running_now(&app, &detail_queued, &run1, &step1));
    assert!(is_worker_step_live(&app, Some(&detail_queued), &step1));
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail_queued, &run1, &step1),
        Some(("worker".to_owned(), "ws-q".to_owned())),
        "Queued direct follow-up must NOT pin still-running Run #1 back to old progress turn"
    );
    assert!(
        !is_step_running_now(&app, &detail_queued, &run2_queued, &step2_queued),
        "Queued direct follow-up must NOT steal active running status from Run #1"
    );
    assert!(
        !is_worker_step_live(&app, Some(&detail_queued), &step2_queued),
        "Queued direct follow-up must NOT be marked live while Run #1 still owns the Worker turn"
    );

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, queued_lines) = render_lines(&mut app, 136, 44);
    let queued_screen = queued_lines.join("\n");
    assert_eq!(
        queued_screen.matches("Working · Worker running").count(),
        1,
        "Only Run #1 may display `Working · Worker running` while Run #2 is queued:\n{queued_screen}"
    );
    assert!(
        queued_screen.contains("Running cargo test")
            && queued_screen.contains("Queued · waiting for active Worker turn"),
        "RESULTS must keep live activity on Run #1 and show honest queued status on Run #2:\n{queued_screen}"
    );

    // Scenario 2: Direct Run #2 fails delivery (`badge = "failed"`, `run_turn_id = None`) ->
    // Run #1 MUST still stay live and inspect real-time ("worker", "ws-q")!
    let step2_failed = WorkflowStepRow {
        status: "failed".to_owned(),
        badge: Some("failed".to_owned()),
        run_turn_id: None,
        ..step2_queued.clone()
    };
    let run2_failed = WorkflowRunRow {
        status: "failed".to_owned(),
        steps: vec![step2_failed.clone()],
        ..run2_queued.clone()
    };
    let detail_failed = minicore_ext_superagent::store::ThreadWorkflowDetail {
        runs: vec![run1.clone(), run2_failed.clone()],
        ..detail_queued.clone()
    };
    app.snapshot.selected_thread_detail = Some(Arc::new(detail_failed.clone()));
    assert!(is_step_running_now(&app, &detail_failed, &run1, &step1));
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail_failed, &run1, &step1),
        Some(("worker".to_owned(), "ws-q".to_owned())),
        "Failed direct delivery without bound turn must NOT demote still-running Run #1"
    );
    assert!(!is_step_running_now(
        &app,
        &detail_failed,
        &run2_failed,
        &step2_failed
    ));

    // Scenario 3: Once Direct Run #2 actually binds a new Turn (`run_turn_id = Some("turn-direct")`),
    // Run #1 enters historical turn-isolated mode (`turn:ws-q:turn-prog-1`) and Run #2 owns live stream!
    let step2_bound = WorkflowStepRow {
        status: "running".to_owned(),
        badge: Some("direct".to_owned()),
        run_turn_id: Some("turn-direct".to_owned()),
        ..step2_queued
    };
    let run2_bound = WorkflowRunRow {
        status: "running".to_owned(),
        steps: vec![step2_bound.clone()],
        ..run2_queued
    };
    let detail_bound = minicore_ext_superagent::store::ThreadWorkflowDetail {
        runs: vec![run1.clone(), run2_bound.clone()],
        ..detail_queued
    };
    app.snapshot.selected_thread_detail = Some(Arc::new(detail_bound.clone()));
    assert!(
        !is_step_running_now(&app, &detail_bound, &run1, &step1),
        "Once Direct Run #2 binds a real new Turn, Run #1 must transition to historical"
    );
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail_bound, &run1, &step1),
        Some(("worker".to_owned(), "turn:ws-q:turn-prog-1".to_owned())),
        "Superseded Run #1 must isolate to its historical turn slice"
    );
    assert!(is_step_running_now(
        &app,
        &detail_bound,
        &run2_bound,
        &step2_bound
    ));
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail_bound, &run2_bound, &step2_bound),
        Some(("worker".to_owned(), "ws-q".to_owned())),
        "Active Direct Run #2 with bound turn must own the live session stream"
    );
}

#[test]
fn v11_audit_unbound_direct_runs_never_borrow_transcript_or_render_duplicate_working() {
    use minicore_ext_superagent::ui::flow::is_step_running_now;

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "project:v11-unbound-dm".to_owned(),
        kind: ThreadKind::Project,
        title: "v11-unbound-dm".to_owned(),
        scope: Some("v11-unbound-dm".to_owned()),
        status: "in_progress".to_owned(),
        needs_you: false,
        active: true,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 4,
        report_count: 0,
        latest_request_id: "dm-unk".to_owned(),
        first_user_seq: 1,
        last_user_seq: 4,
        primary_task_id: Some("t-u".to_owned()),
        primary_worker_id: Some("a-u".to_owned()),
        primary_worker_session_id: Some("ws-u".to_owned()),
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_040_000,
        request_ids: vec!["req-u1".to_owned()],
        task_ids: vec!["t-u".to_owned()],
        custom_title: None,
        archived_at: None,
    };

    let step1 = WorkflowStepRow {
        id: "run-1-exec-u".to_owned(),
        stage: StepStage::Execute,
        status: "running".to_owned(),
        title: "Worker #u".to_owned(),
        summary: "sa-worker · Active run".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-u".to_owned()),
        secondary_ref: Some("a-u".to_owned()),
        timestamp_ms: Some(1_700_000_010_000),
        duration_ms: None,
        badge: Some("dispatched".to_owned()),
        detail_text: None,
        run_turn_id: Some("turn-prog-u1".to_owned()),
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
    };
    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-u1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "Main active task".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![step1.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let make_direct_step =
        |id: &str, status: &str, badge: &str, detail_text: &str, ts: i64| WorkflowStepRow {
            id: id.to_owned(),
            stage: StepStage::Execute,
            status: status.to_owned(),
            title: "Worker #u".to_owned(),
            summary: "sa-worker · Direct".to_owned(),
            target_kind: "worker".to_owned(),
            target_ref: Some("ws-u".to_owned()),
            secondary_ref: Some("a-u".to_owned()),
            timestamp_ms: Some(ts),
            duration_ms: None,
            badge: Some(badge.to_owned()),
            detail_text: Some(detail_text.to_owned()),
            run_turn_id: None,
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
        };

    let step_queued = make_direct_step(
        "dm-exec-queued",
        "running",
        "queued_effect",
        "Queued follow-up prompt",
        1_700_000_020_000,
    );
    let run_queued = WorkflowRunRow {
        run_seq: 2,
        request_id: "dm-q".to_owned(),
        user_seq: 2,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_020_000,
        finished_at: None,
        steps: vec![step_queued.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let step_failed = make_direct_step(
        "dm-exec-failed",
        "failed",
        "failed",
        "IPC refused direct send",
        1_700_000_030_000,
    );
    let run_failed = WorkflowRunRow {
        run_seq: 3,
        request_id: "dm-f".to_owned(),
        user_seq: 3,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "failed".to_owned(),
        started_at: 1_700_000_030_000,
        finished_at: Some(1_700_000_031_000),
        steps: vec![step_failed.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let step_unknown = make_direct_step(
        "dm-exec-unknown",
        "unknown",
        "unknown",
        "Transport EOF before ack",
        1_700_000_040_000,
    );
    let run_unknown = WorkflowRunRow {
        run_seq: 4,
        request_id: "dm-unk".to_owned(),
        user_seq: 4,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "unknown".to_owned(),
        started_at: 1_700_000_040_000,
        finished_at: None,
        steps: vec![step_unknown.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let detail = minicore_ext_superagent::store::ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![
            run1.clone(),
            run_queued.clone(),
            run_failed.clone(),
            run_unknown.clone(),
        ],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "ws-u".to_owned(),
            SessionLiveOverlay {
                host_status: Some("running".to_owned()),
                live_activity: Some("Compiling worker crate".to_owned()),
                session_live: Some(true),
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-u".to_owned()),
        minicore_ext_superagent::ui::SessionTranscript::from_ipc_value(
            "worker",
            "ws-u",
            &json!({
                "items": [{"kind": "assistant", "position": 1, "text": "RUN1_PRIVATE_LIVE_TRANSCRIPT"}]
            }),
        ),
    );

    // 1. Only Run #1 is running/live; queued, failed, and unknown unbound Direct runs return false & None!
    assert!(is_step_running_now(&app, &detail, &run1, &step1));
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run1, &step1),
        Some(("worker".to_owned(), "ws-u".to_owned()))
    );
    for (r, s, label) in [
        (&run_queued, &step_queued, "queued_effect"),
        (&run_failed, &step_failed, "failed"),
        (&run_unknown, &step_unknown, "unknown"),
    ] {
        assert!(
            !is_step_running_now(&app, &detail, r, s),
            "{label} unbound direct step must NOT be considered running"
        );
        assert!(
            !is_worker_step_live(&app, Some(&detail), s),
            "{label} unbound direct step must NOT be considered live"
        );
        assert_eq!(
            inline_inspect_session_target_for_run(&app, &detail, r, s),
            None,
            "{label} unbound direct step must NOT request shared worker session transcript"
        );
    }

    // 2. Expand ONLY the 3 unbound Direct steps -> current_query().inspect_targets MUST be empty!
    for seq in 1..=4 {
        app.run_collapse_overrides
            .insert(("project:v11-unbound-dm".to_owned(), seq), true);
    }
    app.expanded_steps.insert(step_queued.id.clone());
    app.expanded_steps.insert(step_failed.id.clone());
    app.expanded_steps.insert(step_unknown.id.clone());
    assert!(
        app.current_query().inspect_targets.is_empty(),
        "Expanding unbound queued/failed/unknown Direct steps must NOT fetch shared worker transcript: {:?}",
        app.current_query().inspect_targets
    );

    // 3. Render PROCESS expanded -> honest status notices shown, ZERO leak of Run #1 live transcript!
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.process_doc.scroll_top = 0;
    app.process_doc.following = false;
    let (_, proc_lines) = render_lines(&mut app, 136, 60);
    let proc_screen = proc_lines.join("\n");
    assert!(
        proc_screen.contains("Queued · waiting for active Worker turn to finish.")
            && proc_screen.contains("Delivery failed before Worker turn started.")
            && proc_screen.contains("IPC refused direct send")
            && proc_screen
                .contains("Delivery unconfirmed (unknown receipt) · no Worker turn bound yet.")
            && proc_screen.contains("Transport EOF before ack"),
        "Expanded unbound Direct steps must render honest delivery status notices:\n{proc_screen}"
    );
    assert!(
        !proc_screen.contains("RUN1_PRIVATE_LIVE_TRANSCRIPT"),
        "Expanded unbound Direct steps must NEVER leak Run #1's shared worker transcript:\n{proc_screen}"
    );

    // 4. RESULTS shows exactly ONE Working row (Run #1 only) — unknown Direct Run never renders a 2nd Working!
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, res_lines) = render_lines(&mut app, 136, 56);
    let res_screen = res_lines.join("\n");
    assert_eq!(
        res_screen.matches("Working").count(),
        1,
        "RESULTS must show strictly ONE Working row (Run #1), never on unknown/queued/failed Direct runs:\n{res_screen}"
    );
    assert!(
        res_screen.contains("! Delivery unconfirmed"),
        "Unknown Direct Run in RESULTS must honestly render Delivery unconfirmed:\n{res_screen}"
    );

    // 5. Now also expand active Run #1 -> inspect_targets contains ONLY Run #1's ("worker", "ws-u")!
    app.expanded_steps.insert(step1.id.clone());
    assert_eq!(
        app.current_query().inspect_targets,
        vec![("worker".to_owned(), "ws-u".to_owned())],
        "Only active Run #1 should request the live worker session target"
    );
}

#[test]
fn v11_audit_unbound_queued_direct_after_unknown_barrier_without_running_worker() {
    use minicore_ext_superagent::ui::flow::{is_step_running_now, is_unbound_direct_worker_step};

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = minicore_ext_superagent::store::ThreadSummaryRow {
        id: "project:v11-barrier".to_owned(),
        kind: ThreadKind::Project,
        title: "v11-barrier".to_owned(),
        scope: Some("v11-barrier".to_owned()),
        status: "review".to_owned(),
        needs_you: true,
        active: false,
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 3,
        report_count: 1,
        latest_request_id: "dm-d2".to_owned(),
        first_user_seq: 1,
        last_user_seq: 3,
        primary_task_id: Some("t-a".to_owned()),
        primary_worker_id: Some("a-a".to_owned()),
        primary_worker_session_id: Some("ws-barrier".to_owned()),
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_030_000,
        request_ids: vec!["req-a".to_owned()],
        task_ids: vec!["t-a".to_owned()],
        custom_title: None,
        archived_at: None,
    };

    // Run #1: Task A already finished (`review`) — NO earlier running Worker!
    let step_a = WorkflowStepRow {
        id: "run-1-exec-a".to_owned(),
        stage: StepStage::Execute,
        status: "done".to_owned(),
        title: "Worker #a".to_owned(),
        summary: "sa-worker · Task A".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-barrier".to_owned()),
        secondary_ref: Some("a-a".to_owned()),
        timestamp_ms: Some(1_700_000_010_000),
        duration_ms: Some(5_000),
        badge: Some("completed".to_owned()),
        detail_text: None,
        run_turn_id: Some("turn-task-a".to_owned()),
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
    };
    let run_a = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-a".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "Task A".to_owned(),
        status: "review".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: Some(1_700_000_015_000),
        steps: vec![step_a],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Run #2 (Direct D1): `unknown` barrier (`run_turn_id = None`).
    let step_d1 = WorkflowStepRow {
        id: "dm-exec-d1".to_owned(),
        stage: StepStage::Execute,
        status: "unknown".to_owned(),
        title: "Worker #a".to_owned(),
        summary: "sa-worker · Direct D1".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-barrier".to_owned()),
        secondary_ref: Some("a-a".to_owned()),
        timestamp_ms: Some(1_700_000_020_000),
        duration_ms: None,
        badge: Some("unknown".to_owned()),
        detail_text: Some("Host receipt lost".to_owned()),
        run_turn_id: None,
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
    };
    let run_d1 = WorkflowRunRow {
        run_seq: 2,
        request_id: "dm-d1".to_owned(),
        user_seq: 2,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "unknown".to_owned(),
        started_at: 1_700_000_020_000,
        finished_at: None,
        steps: vec![step_d1],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Run #3 (Direct D2): `queued_effect` behind D1's unknown barrier (no earlier running Worker!).
    let step_d2 = WorkflowStepRow {
        id: "dm-exec-d2".to_owned(),
        stage: StepStage::Execute,
        status: "running".to_owned(),
        title: "Worker #a".to_owned(),
        summary: "sa-worker · Direct D2".to_owned(),
        target_kind: "worker".to_owned(),
        target_ref: Some("ws-barrier".to_owned()),
        secondary_ref: Some("a-a".to_owned()),
        timestamp_ms: Some(1_700_000_030_000),
        duration_ms: None,
        badge: Some("queued_effect".to_owned()),
        detail_text: Some("Follow-up D2 queued behind unknown barrier".to_owned()),
        run_turn_id: None,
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
    };
    let run_d2 = WorkflowRunRow {
        run_seq: 3,
        request_id: "dm-d2".to_owned(),
        user_seq: 3,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_030_000,
        finished_at: None,
        steps: vec![step_d2.clone()],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let detail = minicore_ext_superagent::store::ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run_a, run_d1, run_d2.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));
    app.snapshot.router_status = RouterStatus {
        connected: true,
        session_overlays: HashMap::from([(
            "ws-barrier".to_owned(),
            SessionLiveOverlay {
                host_status: Some("idle".to_owned()),
                session_live: Some(true),
                ..SessionLiveOverlay::default()
            },
        )]),
        ..RouterStatus::default()
    };
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-barrier".to_owned()),
        minicore_ext_superagent::ui::SessionTranscript::from_ipc_value(
            "worker",
            "ws-barrier",
            &json!({
                "items": [{"kind": "assistant", "position": 1, "text": "TASK_A_HISTORICAL_TRANSCRIPT_SECRET"}]
            }),
        ),
    );

    // 1. D2 must be isolated even with zero earlier running Workers!
    assert!(is_unbound_direct_worker_step(&run_d2, &step_d2));
    assert!(!is_step_running_now(&app, &detail, &run_d2, &step_d2));
    assert!(!is_worker_step_live(&app, Some(&detail), &step_d2));
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run_d2, &step_d2),
        None
    );
    assert!(!app.has_active_spinner());

    // 2. RESULTS must NEVER render `Working` and MUST display honest `waiting for dispatch`.
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, res_lines) = render_lines(&mut app, 136, 48);
    let res_screen = res_lines.join("\n");
    assert!(
        !res_screen.contains("Working"),
        "Queued D2 without running Worker must NEVER render Working:\n{res_screen}"
    );
    assert!(
        res_screen.contains("Queued · waiting for dispatch"),
        "RESULTS must render honest `waiting for dispatch` for D2:\n{res_screen}"
    );

    // 3. Expand D2 in PROCESS: zero inspect target fetched, no `[Full ↗]`, honest body, zero Task A leak!
    for seq in 1..=3 {
        app.run_collapse_overrides
            .insert(("project:v11-barrier".to_owned(), seq), true);
    }
    app.expanded_steps.insert(step_d2.id.clone());
    assert!(
        app.current_query().inspect_targets.is_empty(),
        "Expanding queued D2 must NOT fetch shared worker transcript: {:?}",
        app.current_query().inspect_targets
    );

    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.process_doc.scroll_top = 0;
    app.process_doc.following = false;
    let (_, proc_lines) = render_lines(&mut app, 136, 52);
    let proc_screen = proc_lines.join("\n");
    assert!(
        proc_screen.contains("awaiting Host dispatch and Worker turn binding"),
        "Expanded D2 must explain it is awaiting Host dispatch:\n{proc_screen}"
    );
    assert!(
        !proc_screen.contains("TASK_A_HISTORICAL_TRANSCRIPT_SECRET"),
        "Expanded D2 must NEVER leak Task A's historical transcript:\n{proc_screen}"
    );
    let run3_slice = proc_screen
        .split_once("Run #3")
        .map(|(_, tail)| tail)
        .expect("Run #3 section in PROCESS");
    assert!(
        !run3_slice.contains("[Full ↗]")
            && app
                .hits
                .find_rect(|h| {
                    matches!(
                        h,
                        HitTarget::DetailAction(DetailActionKind::OpenStepFullInspector {
                            run_seq: 3,
                            ..
                        })
                    )
                })
                .is_none(),
        "Unbound queued Direct step D2 (Run #3) must NOT render or register [Full ↗]:\n{proc_screen}"
    );
    assert!(
        proc_screen.contains("Run #3 · ◌ Queued")
            && !proc_screen.contains("Run #3 · ● Running")
            && !proc_screen.contains("Running"),
        "PROCESS Run #3 header for queued unbound Direct Run must render `◌ Queued` (never `Running`):\n{proc_screen}"
    );
    assert!(
        proc_screen.contains("◌ Worker #a") && proc_screen.contains("queued"),
        "PROCESS Execute step row for queued unbound Direct Run must render `◌` / `queued`:\n{proc_screen}"
    );

    // 4. Attempting to open full inspector via `f` on D2 must also be refused.
    if let Some(node_idx) = app
        .flow_nodes
        .iter()
        .position(|n| n.step_id.as_deref() == Some(step_d2.id.as_str()))
    {
        app.flow_focus = FlowFocus::Process;
        app.selected_flow_node = node_idx;
        app.handle_event(key(KeyCode::Char('f')));
        assert!(
            app.inspector.is_none(),
            "Pressing `f` on unbound queued Direct step D2 must NOT open shared session Inspector"
        );
    } else {
        panic!("missing D2 flow node in PROCESS");
    }

    // 5. Transition state: once backend persists `run_turn_id = Some("turn-direct-live")`
    //    on that same `badge = "queued_effect"`, `status = "running"` Direct Run (bound &
    //    executing before report/turn_finished), isolation lifts immediately!
    let step_d2_bound = WorkflowStepRow {
        run_turn_id: Some("turn-direct-live".to_owned()),
        ..step_d2
    };
    let run_d2_bound = WorkflowRunRow {
        steps: vec![step_d2_bound.clone()],
        ..run_d2
    };
    let detail_bound = minicore_ext_superagent::store::ThreadWorkflowDetail {
        runs: vec![
            detail.runs[0].clone(),
            detail.runs[1].clone(),
            run_d2_bound.clone(),
        ],
        ..detail
    };
    app.snapshot.selected_thread_detail = Some(Arc::new(detail_bound.clone()));
    app.snapshot.router_status.session_overlays.insert(
        "ws-barrier".to_owned(),
        SessionLiveOverlay {
            host_status: Some("running".to_owned()),
            live_activity: Some("Executing direct follow-up D2".to_owned()),
            session_live: Some(true),
            ..SessionLiveOverlay::default()
        },
    );
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-barrier".to_owned()),
        minicore_ext_superagent::ui::SessionTranscript::from_ipc_value(
            "worker",
            "ws-barrier",
            &json!({
                "items": [{"kind": "assistant", "position": 2, "text": "D2_LIVE_BOUND_STREAM_OUTPUT"}]
            }),
        ),
    );

    assert!(!is_unbound_direct_worker_step(
        &run_d2_bound,
        &step_d2_bound
    ));
    assert!(is_step_running_now(
        &app,
        &detail_bound,
        &run_d2_bound,
        &step_d2_bound
    ));
    assert!(is_worker_step_live(
        &app,
        Some(&detail_bound),
        &step_d2_bound
    ));
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail_bound, &run_d2_bound, &step_d2_bound),
        Some(("worker".to_owned(), "ws-barrier".to_owned()))
    );
    assert_eq!(
        app.current_query().inspect_targets,
        vec![("worker".to_owned(), "ws-barrier".to_owned())]
    );

    app.process_pane_mode = ProcessPaneMode::Split;
    app.results_doc.jump_to_bottom();
    app.process_doc.jump_to_bottom();
    let (_, bound_lines) = render_lines(&mut app, 136, 48);
    let bound_screen = bound_lines.join("\n");
    assert!(
        bound_screen.contains("Working · Worker running")
            && bound_screen.contains("Executing direct follow-up D2"),
        "Bound D2 must immediately show Working · Worker running in RESULTS:\n{bound_screen}"
    );
    assert!(
        bound_screen.contains("[Full ↗]") && bound_screen.contains("D2_LIVE_BOUND_STREAM_OUTPUT"),
        "Bound D2 must restore [Full ↗] and live transcript inspection in PROCESS:\n{bound_screen}"
    );
}

// ============================================================================
// V12 UI/UX Overhaul Regression Tests
// ============================================================================

fn v12_test_thread(id: &str, title: &str, scope: Option<&str>, status: &str) -> ThreadSummaryRow {
    ThreadSummaryRow {
        id: id.to_owned(),
        kind: if scope.is_some() {
            ThreadKind::Project
        } else {
            ThreadKind::Adhoc
        },
        title: title.to_owned(),
        scope: scope.map(str::to_owned),
        status: status.to_owned(),
        needs_you: status == "review" || status == "paused",
        active: status == "running",
        pinned: false,
        expires_at: None,
        trigger_kind: "manual".to_owned(),
        trigger_count: 1,
        run_count: 1,
        report_count: 0,
        latest_request_id: "req-v12".to_owned(),
        first_user_seq: 1,
        last_user_seq: 1,
        primary_task_id: None,
        primary_worker_id: None,
        primary_worker_session_id: None,
        primary_helper_session_id: None,
        executor_label: "sa-worker".to_owned(),
        updated_at: 1_700_000_100_000,
        request_ids: vec!["req-v12".to_owned()],
        task_ids: Vec::new(),
        custom_title: None,
        archived_at: None,
    }
}

fn v12_step(
    id: &str,
    stage: StepStage,
    status: &str,
    title: &str,
    summary: &str,
) -> WorkflowStepRow {
    WorkflowStepRow {
        id: id.to_owned(),
        stage,
        status: status.to_owned(),
        title: title.to_owned(),
        summary: summary.to_owned(),
        target_kind: "router".to_owned(),
        target_ref: None,
        secondary_ref: None,
        timestamp_ms: Some(1_700_000_010_000),
        duration_ms: None,
        badge: None,
        detail_text: None,
        run_turn_id: None,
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

#[test]
fn v12_results_router_callouts_and_english_chrome() {
    // 1. Verify all built-in slash command metadata is 100% English (no Chinese chrome).
    for cmd in SLASH_COMMANDS {
        assert!(
            !cmd.description
                .chars()
                .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
                && !cmd
                    .args
                    .chars()
                    .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
            "SLASH_COMMANDS entry /{} must use English chrome: args={:?} desc={:?}",
            cmd.name,
            cmd.args,
            cmd.description
        );
    }

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread(
        "project:v12-callout",
        "v12-callout",
        Some("v12-callout"),
        "review",
    );

    let mut trigger = v12_step(
        "v12-c-trig",
        StepStage::Trigger,
        "done",
        "User request",
        "Coordinate DB migration strategy",
    );
    trigger.detail_text = Some("Coordinate DB migration strategy".to_owned());

    let mut ack = v12_step(
        "v12-c-ack",
        StepStage::Route,
        "done",
        "Route",
        "Ack preview line",
    );
    ack.is_ack = true;
    ack.detail_text = Some(
        "Ack line 1: Dispatched migration analysis to Worker.\n\
         Ack line 2: Checking schema compatibility.\n\
         Ack line 3: Full detailed ack paragraph hidden until clicked."
            .to_owned(),
    );
    ack.timestamp_ms = Some(1_700_000_012_000);

    let mut decision = v12_step(
        "v12-c-dec",
        StepStage::Deliver,
        "done",
        "Router Decision",
        "Should we drop legacy columns now or keep a 2-release compatibility window?",
    );
    decision.semantic_kind = Some("question".to_owned());
    decision.detail_text = Some(
        "Please decide between:\n\
         - Option A: Drop legacy columns immediately\n\
         - Option B: Keep a 2-release compatibility window"
            .to_owned(),
    );
    decision.timestamp_ms = Some(1_700_000_020_000);

    let mut rollup = empty_rollup();
    rollup.decision_needed = true;

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-v12".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Coordinate DB migration strategy".to_owned(),
        status: "waiting".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![trigger, ack, decision],
        rollup,
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.process_pane_mode = ProcessPaneMode::Split;
    app.results_doc.jump_to_top();

    let (_, lines) = render_lines(&mut app, 136, 44);
    let screen = lines.join("\n");

    // Unified Router callout chrome (`▸ Router · Ack` + `▾ ? Router · Decision`) and English PROCESS divider.
    assert!(
        screen.contains("▸ Router · Ack")
            && !screen.contains("[▸ more]")
            && screen.contains("▾ ? Router · Decision")
            && screen.contains("Option A: Drop legacy columns immediately")
            && screen.contains("Option B: Keep a 2-release compatibility window"),
        "RESULTS must render unified Router Ack (compact) and Router Decision (fully expanded):\n{screen}"
    );
    assert!(
        screen.contains("PROCESS · 1 run")
            && screen.contains("[▾ Hide]")
            && screen.contains("[⤢ Expand]")
            && !screen.contains("执行过程")
            && !screen.contains("切区")
            && !screen.contains("折叠")
            && !screen.contains("放大"),
        "All UI chrome labels and PROCESS divider must be English:\n{screen}"
    );

    // Clicking Router Ack callout expands full Ack text with `▾ Router · Ack` (no `[▾ less]`).
    let ack_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleAck(_))))
        .expect("Router Ack click rect");
    click_at(&mut app, ack_rect.x + 2, ack_rect.y);
    let (_, exp_lines) = render_lines(&mut app, 136, 44);
    let exp_screen = exp_lines.join("\n");
    assert!(
        exp_screen.contains("▾ Router · Ack")
            && !exp_screen.contains("[▾ less]")
            && exp_screen.contains("Full detailed ack paragraph hidden until clicked."),
        "Clicking Router Ack must expand full body:\n{exp_screen}"
    );
}

#[test]
fn v12_results_plan1_parallel_executor_swimlanes_expanded() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.snapshot
        .router_status
        .agent_names
        .insert("opaqueagentid123456".to_owned(), "sa-worker".to_owned());

    let thread = v12_test_thread("project:xiaoman", "xiaoman", Some("xiaoman"), "review");

    let mut exec_a = v12_step("exec-a", StepStage::Execute, "paused", "Worker A", "backup");
    exec_a.target_kind = "worker".to_owned();
    exec_a.target_ref = Some("ws-a".to_owned());
    exec_a.secondary_ref = Some("assign-a".to_owned());
    exec_a.parent_executor_id = Some("assign-a".to_owned());
    exec_a.executor_short_id = Some("e8bff0".to_owned());
    exec_a.executor_name = Some("opaqueagentid123456".to_owned());
    exec_a.task_title = Some("账本备份与恢复".to_owned());
    exec_a.semantic_kind = Some("worker".to_owned());

    let mut exec_b = v12_step("exec-b", StepStage::Execute, "ready", "Worker B", "budget");
    exec_b.target_kind = "worker".to_owned();
    exec_b.target_ref = Some("ws-b".to_owned());
    exec_b.secondary_ref = Some("assign-b".to_owned());
    exec_b.parent_executor_id = Some("assign-b".to_owned());
    exec_b.executor_short_id = Some("0c9824".to_owned());
    exec_b.executor_name = Some("sa-worker".to_owned());
    exec_b.task_title = Some("分类月预算".to_owned());
    exec_b.semantic_kind = Some("worker".to_owned());

    let mut rep_a_prog = v12_step(
        "rep-a-1",
        StepStage::Report,
        "progress",
        "Progress",
        "确认 app.js getState 仅返回快照",
    );
    rep_a_prog.target_ref = Some("r-a-1".to_owned());
    rep_a_prog.parent_executor_id = Some("assign-a".to_owned());
    rep_a_prog.executor_short_id = Some("e8bff0".to_owned());
    rep_a_prog.executor_name = Some("opaqueagentid123456".to_owned());
    rep_a_prog.task_title = Some("账本备份与恢复".to_owned());
    rep_a_prog.semantic_kind = Some("progress".to_owned());
    rep_a_prog.timestamp_ms = Some(1_700_000_020_000);

    let mut rep_b_ready = v12_step(
        "rep-b-1",
        StepStage::Report,
        "ready",
        "Ready",
        "分类月预算已完成，交 Review",
    );
    rep_b_ready.target_ref = Some("r-b-1".to_owned());
    rep_b_ready.secondary_ref = Some("task-b".to_owned());
    rep_b_ready.parent_executor_id = Some("assign-b".to_owned());
    rep_b_ready.executor_short_id = Some("0c9824".to_owned());
    rep_b_ready.executor_name = Some("sa-worker".to_owned());
    rep_b_ready.task_title = Some("分类月预算".to_owned());
    rep_b_ready.to_label = Some("Router".to_owned());
    rep_b_ready.semantic_kind = Some("ready".to_owned());
    rep_b_ready.timestamp_ms = Some(1_700_000_025_000);

    let mut rep_a_paused = v12_step(
        "rep-a-2",
        StepStage::Report,
        "paused",
        "Paused",
        "全量 31/31 测试通过，等待复验超时",
    );
    rep_a_paused.target_ref = Some("r-a-2".to_owned());
    rep_a_paused.parent_executor_id = Some("assign-a".to_owned());
    rep_a_paused.executor_short_id = Some("e8bff0".to_owned());
    rep_a_paused.executor_name = Some("opaqueagentid123456".to_owned());
    rep_a_paused.task_title = Some("账本备份与恢复".to_owned());
    rep_a_paused.to_label = Some("Router".to_owned());
    rep_a_paused.semantic_kind = Some("paused".to_owned());
    rep_a_paused.timestamp_ms = Some(1_700_000_030_000);

    let mut rep_a_alert = v12_step(
        "rep-a-3",
        StepStage::Report,
        "failed",
        "Alert",
        "Host Turn failed without report",
    );
    rep_a_alert.parent_executor_id = Some("assign-a".to_owned());
    rep_a_alert.executor_short_id = Some("e8bff0".to_owned());
    rep_a_alert.executor_name = Some("opaqueagentid123456".to_owned());
    rep_a_alert.task_title = Some("账本备份与恢复".to_owned());
    rep_a_alert.to_label = Some("Router".to_owned());
    rep_a_alert.semantic_kind = Some("alert".to_owned());
    rep_a_alert.timestamp_ms = Some(1_700_000_035_000);

    // Peer message MUST NOT leak into RESULTS!
    let mut peer_step = v12_step(
        "peer-1",
        StepStage::Peer,
        "delivered",
        "Peer question",
        "SECRET_PEER_ONLY_SCHEMA_QUESTION",
    );
    peer_step.parent_executor_id = Some("assign-a".to_owned());
    peer_step.to_label = Some("分类月预算".to_owned());
    peer_step.semantic_kind = Some("question".to_owned());
    peer_step.timestamp_ms = Some(1_700_000_028_000);

    let mut legacy_prog = v12_step(
        "deliv-legacy",
        StepStage::Deliver,
        "done",
        "Router update",
        "Legacy progress status ping",
    );
    legacy_prog.semantic_kind = Some("legacy_progress".to_owned());
    legacy_prog.timestamp_ms = Some(1_700_000_040_000);

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-v12".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Parallel sprint".to_owned(),
        status: "paused".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![
            v12_step(
                "trig-1",
                StepStage::Trigger,
                "done",
                "User",
                "Parallel sprint",
            ),
            exec_a,
            exec_b,
            rep_a_prog,
            rep_b_ready,
            peer_step,
            rep_a_paused,
            rep_a_alert,
            legacy_prog,
        ],
        rollup: WorkflowRunRollup {
            running: 0,
            queued: 0,
            paused: 1,
            ready: 1,
            failed: 1,
            done: 0,
            ended_no_delivery: 0,
            unknown: 0,
            blocked: 0,
            cancelled: 0,
            decision_needed: false,
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let rep_b_row = ReportRow {
        id: "r-b-1".to_owned(),
        assignment_id: "assign-b".to_owned(),
        session_id: "ws-b".to_owned(),
        turn_id: "turn-b".to_owned(),
        call_id: "call-b".to_owned(),
        kind: "ready".to_owned(),
        summary: "分类月预算已完成，交 Review".to_owned(),
        evidence: json!({"tests": "12/12"}),
        next_step: None,
        created_at: 1_700_000_025_000,
        revision: Some(1),
        source_message_id: Some("req-v12".to_owned()),
        current: true,
        raw_kind: Some("ready".to_owned()),
        waiting_for: None,
        approvable: true,
        accepted: false,
    };
    let task_b = TaskFlowRow {
        id: "task-b".to_owned(),
        title: "分类月预算".to_owned(),
        scope: "xiaoman".to_owned(),
        status: "review".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_010_000,
        updated_at: 1_700_000_025_000,
        revision: 1,
        assignment_id: Some("assign-b".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-b".to_owned()),
        assignment_status: Some("ready".to_owned()),
        goal: "Monthly category budget".to_owned(),
        acceptance: vec!["Budget totals match ledger".to_owned()],
        latest_report: Some(rep_b_row.clone()),
        worker_role: None,
        worker_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: vec![task_b],
        reports: vec![rep_b_row],
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();

    let (_, lines) = render_lines(&mut app, 140, 48);
    let screen = lines.join("\n");

    // Swimlane A: live `agent_names` resolves `opaqueagentid123456` -> `sa-worker`, plus `#e8bff0`, task title, `paused`.
    assert!(
        screen.contains("sa-worker #e8bff0")
            && screen.contains("账本备份与恢复")
            && screen.contains("progress")
            && screen.contains("↗ to Router (paused)")
            && screen.contains("↗ to Router (alert)")
            && screen.contains("Host Turn failed without report"),
        "Swimlane A must render expanded with resolved name, #short_id, task title, and all reports:\n{screen}"
    );
    // Swimlane B: `#0c9824`, `↗ to Router (ready)`, inline Acceptance + `[✓ Approve]`.
    assert!(
        screen.contains("sa-worker #0c9824")
            && screen.contains("分类月预算")
            && screen.contains("↗ to Router (ready)")
            && screen.contains("Budget totals match ledger")
            && screen.contains("[✓ Approve]"),
        "Swimlane B must render expanded with ↗ to Router (ready) and inline Acceptance + [✓ Approve]:\n{screen}"
    );
    // Legacy Router progress renders quietly (`Router · update`) and Peer stays OUT of RESULTS.
    assert!(
        screen.contains("Router · update")
            && screen.contains("Legacy progress status ping")
            && !screen.contains("SECRET_PEER_ONLY_SCHEMA_QUESTION"),
        "RESULTS must render quiet Router · update and exclude StepStage::Peer:\n{screen}"
    );
}

#[test]
fn v12_exact_approvable_guard_and_report_id_dispatch() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v12-appr", "v12-appr", Some("v12-appr"), "review");

    let old_rep = ReportRow {
        id: "rep-old-1".to_owned(),
        assignment_id: "assign-1".to_owned(),
        session_id: "ws-1".to_owned(),
        turn_id: "t-old".to_owned(),
        call_id: "c-old".to_owned(),
        kind: "ready".to_owned(),
        summary: "Old deliverable rev 1".to_owned(),
        evidence: json!({}),
        next_step: None,
        created_at: 1_700_000_015_000,
        revision: Some(1),
        source_message_id: Some("req-v12".to_owned()),
        current: false,
        raw_kind: Some("ready".to_owned()),
        waiting_for: None,
        approvable: false,
        accepted: false,
    };
    let cur_rep = ReportRow {
        id: "rep-cur-2".to_owned(),
        assignment_id: "assign-1".to_owned(),
        session_id: "ws-1".to_owned(),
        turn_id: "t-cur".to_owned(),
        call_id: "c-cur".to_owned(),
        kind: "ready".to_owned(),
        summary: "Current deliverable rev 2".to_owned(),
        evidence: json!({"tests": "ok"}),
        next_step: None,
        created_at: 1_700_000_025_000,
        revision: Some(2),
        source_message_id: Some("req-v12".to_owned()),
        current: true,
        raw_kind: Some("ready".to_owned()),
        waiting_for: None,
        approvable: true,
        accepted: false,
    };
    let done_rep = ReportRow {
        id: "rep-done-3".to_owned(),
        assignment_id: "assign-2".to_owned(),
        session_id: "ws-2".to_owned(),
        turn_id: "t-done".to_owned(),
        call_id: "c-done".to_owned(),
        kind: "ready".to_owned(),
        summary: "Already accepted deliverable".to_owned(),
        evidence: json!({}),
        next_step: None,
        created_at: 1_700_000_030_000,
        revision: Some(1),
        source_message_id: Some("req-v12".to_owned()),
        current: true,
        raw_kind: Some("ready".to_owned()),
        waiting_for: None,
        approvable: false,
        accepted: true,
    };

    let task_rev = TaskFlowRow {
        id: "task-review".to_owned(),
        title: "Review Task".to_owned(),
        scope: "v12-appr".to_owned(),
        status: "review".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_010_000,
        updated_at: 1_700_000_025_000,
        revision: 2,
        assignment_id: Some("assign-1".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-1".to_owned()),
        assignment_status: Some("ready".to_owned()),
        goal: "Ship rev 2".to_owned(),
        acceptance: vec!["All checks green".to_owned()],
        latest_report: Some(cur_rep.clone()),
        worker_role: None,
        worker_label: None,
    };
    let task_done = TaskFlowRow {
        id: "task-done".to_owned(),
        title: "Done Task".to_owned(),
        scope: "v12-appr".to_owned(),
        status: "done".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_010_000,
        updated_at: 1_700_000_030_000,
        revision: 1,
        assignment_id: Some("assign-2".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-2".to_owned()),
        assignment_status: Some("done".to_owned()),
        goal: "Done".to_owned(),
        acceptance: Vec::new(),
        latest_report: Some(done_rep.clone()),
        worker_role: None,
        worker_label: None,
    };

    let mut step_old = v12_step(
        "s-old",
        StepStage::Report,
        "ready",
        "Ready",
        "Old deliverable rev 1",
    );
    step_old.target_ref = Some("rep-old-1".to_owned());
    step_old.secondary_ref = Some("task-review".to_owned());
    step_old.parent_executor_id = Some("assign-1".to_owned());
    step_old.executor_short_id = Some("aa1111".to_owned());
    step_old.executor_name = Some("sa-worker".to_owned());
    step_old.task_title = Some("Review Task".to_owned());
    step_old.to_label = Some("Router".to_owned());
    step_old.semantic_kind = Some("ready".to_owned());
    step_old.timestamp_ms = Some(1_700_000_015_000);

    let mut step_cur = v12_step(
        "s-cur",
        StepStage::Report,
        "ready",
        "Ready",
        "Current deliverable rev 2",
    );
    step_cur.target_ref = Some("rep-cur-2".to_owned());
    step_cur.secondary_ref = Some("task-review".to_owned());
    step_cur.parent_executor_id = Some("assign-1".to_owned());
    step_cur.executor_short_id = Some("aa1111".to_owned());
    step_cur.executor_name = Some("sa-worker".to_owned());
    step_cur.task_title = Some("Review Task".to_owned());
    step_cur.to_label = Some("Router".to_owned());
    step_cur.semantic_kind = Some("ready".to_owned());
    step_cur.timestamp_ms = Some(1_700_000_025_000);

    let mut step_done = v12_step(
        "s-done",
        StepStage::Report,
        "ready",
        "Ready",
        "Already accepted deliverable",
    );
    step_done.target_ref = Some("rep-done-3".to_owned());
    step_done.secondary_ref = Some("task-done".to_owned());
    step_done.parent_executor_id = Some("assign-2".to_owned());
    step_done.executor_short_id = Some("bb2222".to_owned());
    step_done.executor_name = Some("sa-worker".to_owned());
    step_done.task_title = Some("Done Task".to_owned());
    step_done.to_label = Some("Router".to_owned());
    step_done.semantic_kind = Some("ready".to_owned());
    step_done.timestamp_ms = Some(1_700_000_030_000);

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-v12".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Deliverables".to_owned(),
        status: "review".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![step_old, step_cur, step_done],
        rollup: WorkflowRunRollup {
            running: 0,
            queued: 0,
            paused: 0,
            ready: 1,
            failed: 0,
            done: 1,
            ended_no_delivery: 0,
            unknown: 0,
            blocked: 0,
            cancelled: 0,
            decision_needed: false,
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: vec![task_rev, task_done],
        reports: vec![old_rep, cur_rep, done_rep],
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();

    let (_, lines) = render_lines(&mut app, 140, 44);
    let screen = lines.join("\n");

    assert!(
        screen.contains("(historical)")
            && screen.contains("(accepted ✓)")
            && screen.matches("[✓ Approve]").count() == 1,
        "Only the exact `approvable == true` report may render [✓ Approve]; historical and accepted must not:\n{screen}"
    );

    let approve_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ApproveTask {
                    task_id,
                    expected_revision: 2,
                    report_id: Some(rid),
                }) if task_id == "task-review" && rid == "rep-cur-2"
            )
        })
        .expect("Exact ApproveTask hit rect carrying report_id=Some(\"rep-cur-2\")");
    click_at(&mut app, approve_rect.x + 1, approve_rect.y);
    let reqs = app.drain_requests();
    assert!(
        reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::ApproveTask {
                task_id,
                expected_revision: 2,
                report_id: Some(rid),
            } if task_id == "task-review" && rid == "rep-cur-2"
        )),
        "Clicking [✓ Approve] must dispatch exact report_id=Some(\"rep-cur-2\"): {reqs:?}"
    );
}

#[test]
fn v12_honest_rollup_no_fake_running_on_paused_failed_run() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:xiaoman-r13", "xiaoman", Some("xiaoman"), "paused");

    let mut e1 = v12_step("e-1", StepStage::Execute, "paused", "Worker 1", "w1");
    e1.target_kind = "worker".to_owned();
    e1.target_ref = Some("ws-p1".to_owned());
    e1.parent_executor_id = Some("a-p1".to_owned());
    e1.executor_short_id = Some("e8bff0".to_owned());
    e1.executor_name = Some("sa-worker".to_owned());
    e1.task_title = Some("Task 1".to_owned());

    let mut e2 = v12_step("e-2", StepStage::Execute, "failed", "Worker 2", "w2");
    e2.target_kind = "worker".to_owned();
    e2.target_ref = Some("ws-p2".to_owned());
    e2.parent_executor_id = Some("a-p2".to_owned());
    e2.executor_short_id = Some("0c9824".to_owned());
    e2.executor_name = Some("sa-worker".to_owned());
    e2.task_title = Some("Task 2".to_owned());

    // Even if a stale overlay says host_status="running", a `paused` or `failed` Execute step
    // MUST NOT be treated as running!
    app.snapshot.router_status.connected = true;
    app.snapshot.router_status.session_overlays.insert(
        "ws-p1".to_owned(),
        SessionLiveOverlay {
            host_status: Some("running".to_owned()),
            live_activity: Some("Stale busy text".to_owned()),
            ..SessionLiveOverlay::default()
        },
    );

    let run13 = WorkflowRunRow {
        run_seq: 13,
        request_id: "req-13".to_owned(),
        user_seq: 13,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run 13 sprint".to_owned(),
        status: "paused".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![
            v12_step("t-13", StepStage::Trigger, "done", "User", "Run 13 sprint"),
            e1.clone(),
            e2.clone(),
        ],
        rollup: WorkflowRunRollup {
            running: 0,
            queued: 0,
            paused: 3,
            ready: 0,
            failed: 1,
            done: 0,
            ended_no_delivery: 0,
            unknown: 0,
            blocked: 0,
            cancelled: 0,
            decision_needed: true,
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let detail = ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run13.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));

    assert!(
        !is_run_active_now(&app, &detail, &run13),
        "Paused + failed Run #13 with rollup.running=0 must NEVER be active"
    );
    assert!(
        !app.has_active_spinner(),
        "Paused + failed Run #13 must NEVER spin Braille spinner"
    );

    app.process_pane_mode = ProcessPaneMode::Split;
    let (_, lines) = render_lines(&mut app, 140, 40);
    let screen = lines.join("\n");

    assert!(
        screen.contains("⏸ 3 paused · 1 failed · Decision needed")
            && !screen.contains("Working ·")
            && !screen.contains("✓ Run #13")
            && !screen.contains("(1 active)")
            && !screen.contains("Running"),
        "RESULTS and PROCESS must display honest static rollup and NEVER fake Running/Working:\n{screen}"
    );
}

#[test]
fn v12_process_groups_report_alert_peer_under_execute_and_expands() {
    use minicore_ext_superagent::ui::{SessionTranscript, StreamItem, StreamItemKind};

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v12-tree", "v12-tree", Some("v12-tree"), "paused");

    let trig = v12_step(
        "t-1",
        StepStage::Trigger,
        "done",
        "User request",
        "Fix recurring bills",
    );
    let route = v12_step("r-1", StepStage::Route, "done", "Router", "Dispatched");

    let mut exec = v12_step(
        "exec-1",
        StepStage::Execute,
        "paused",
        "Worker",
        "sa-worker",
    );
    exec.target_kind = "worker".to_owned();
    exec.target_ref = Some("ws-tree-1".to_owned());
    exec.secondary_ref = Some("assign-tree-1".to_owned());
    exec.parent_executor_id = Some("assign-tree-1".to_owned());
    exec.executor_short_id = Some("0c9824".to_owned());
    exec.executor_name = Some("sa-worker".to_owned());
    exec.task_title = Some("周期账单提醒".to_owned());
    exec.semantic_kind = Some("worker".to_owned());

    let mut rep_prog = v12_step(
        "rep-p1",
        StepStage::Report,
        "progress",
        "Progress",
        "已复现并修复双击跳过两期",
    );
    rep_prog.parent_executor_id = Some("assign-tree-1".to_owned());
    rep_prog.semantic_kind = Some("progress".to_owned());
    rep_prog.timestamp_ms = Some(1_700_000_020_000);

    let mut peer = v12_step(
        "peer-p1",
        StepStage::Peer,
        "delivered",
        "Peer ask",
        "Confirm reminders schema",
    );
    peer.parent_executor_id = Some("assign-tree-1".to_owned());
    peer.executor_name = Some("sa-worker".to_owned());
    peer.executor_short_id = Some("0c9824".to_owned());
    peer.to_label = Some("账本备份".to_owned());
    peer.semantic_kind = Some("question".to_owned());
    peer.detail_text = Some("Does backup serialize `reminders_v2` table verbatim?".to_owned());
    peer.timestamp_ms = Some(1_700_000_025_000);

    let mut rep_paused = v12_step(
        "rep-p2",
        StepStage::Report,
        "paused",
        "Paused",
        "等待独立复验超时",
    );
    rep_paused.parent_executor_id = Some("assign-tree-1".to_owned());
    rep_paused.to_label = Some("Router".to_owned());
    rep_paused.semantic_kind = Some("paused".to_owned());
    rep_paused.timestamp_ms = Some(1_700_000_030_000);

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-v12".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Fix recurring bills".to_owned(),
        status: "paused".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![trig, route, exec, rep_prog, peer, rep_paused],
        rollup: WorkflowRunRollup {
            running: 0,
            queued: 0,
            paused: 1,
            ready: 0,
            failed: 0,
            done: 0,
            ended_no_delivery: 0,
            unknown: 0,
            blocked: 0,
            cancelled: 0,
            decision_needed: false,
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-tree-1".to_owned()),
        SessionTranscript {
            kind: "worker".to_owned(),
            session_id: "ws-tree-1".to_owned(),
            items: vec![StreamItem {
                kind: StreamItemKind::Assistant {
                    model: Some("test-model".to_owned()),
                    text: "HOST_TRANSCRIPT_VERIFIED_OUTPUT".to_owned(),
                    reasoning: None,
                    partial: false,
                },
                position: Some(1),
                timestamp_ms: Some(1_700_000_022_000),
            }],
            ..SessionTranscript::default()
        },
    );
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.process_doc.jump_to_top();

    let (_, lines) = render_lines(&mut app, 140, 42);
    let screen = lines.join("\n");

    // Verify nested tree layout: Execute header with name+#id+title+status, and nested Report & Peer children!
    assert!(
        screen.contains("3. Execute")
            && screen.contains("sa-worker #0c9824 · 周期账单提醒 · paused")
            && screen.contains("├─ ▸ Report")
            && screen.contains("progress")
            && screen.contains("├─ ▸ Peer")
            && screen.contains("↗ to 账本备份 (ask)")
            && screen.contains("└─ ▸ Report")
            && screen.contains("↗ to Router (paused)"),
        "PROCESS must nest Report & Peer under Execute with exact tree hierarchy:\n{screen}"
    );

    // 1. Click nested Peer step -> expands full Peer Question metadata & Markdown body!
    let peer_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleStepInline { step_id, .. })
                    if step_id == "peer-p1"
            )
        })
        .expect("Nested Peer step click rect");
    click_at(&mut app, peer_rect.x + 2, peer_rect.y);
    let (_, peer_exp_lines) = render_lines(&mut app, 140, 44);
    let peer_exp_screen = peer_exp_lines.join("\n");
    assert!(
        peer_exp_screen.contains("↗ to 账本备份 (ask)")
            && !peer_exp_screen.contains("· ·")
            && peer_exp_screen.contains("reminders_v2"),
        "Expanding nested Peer step must show bidirectional Peer header without `· ·` and body:\n{peer_exp_screen}"
    );

    // 2. Click Execute's Session child row -> expands Host session transcript inline & exposes `[Full ↗]`!
    let sess_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleProcessSessionInline { step_id, .. })
                    if step_id == "exec-1"
            )
        })
        .expect("Execute Session child click rect");
    click_at(&mut app, sess_rect.x + 2, sess_rect.y);
    let (_, exec_exp_lines) = render_lines(&mut app, 140, 48);
    let exec_exp_screen = exec_exp_lines.join("\n");
    assert!(
        exec_exp_screen.contains("[Full ↗]")
            && exec_exp_screen.contains("HOST_TRANSCRIPT_VERIFIED_OUTPUT"),
        "Clicking Session child row must open Host transcript inline with [Full ↗]:\n{exec_exp_screen}"
    );
    // 3. Clicking owning Execute group header collapses all children cleanly!
    let exec_grp_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleProcessExecutorGroup(k))
                    if k.ends_with(":exec-1")
            )
        })
        .expect("Execute group header click rect");
    click_at(&mut app, exec_grp_rect.x + 2, exec_grp_rect.y);
    let (_, exec_col_lines) = render_lines(&mut app, 140, 48);
    let exec_col_screen = exec_col_lines.join("\n");
    assert!(
        !exec_col_screen.contains("HOST_TRANSCRIPT_VERIFIED_OUTPUT")
            && exec_col_screen.contains("1 peer · 2 report"),
        "Collapsing Execute group must hide children and show child count summary:\n{exec_col_screen}"
    );
}

#[test]
fn v12_session_overlay_active_turn_id_mismatch_isolation() {
    use minicore_ext_superagent::ui::flow::is_step_running_now;

    // 1. Verify RouterStatus::from_ipc_value parses `active_turn_id` from `session_overlays[sid]`.
    let ipc_val = json!({
        "router_state": "idle",
        "workers": [
            {
                "session_id": "ws-turn-iso",
                "host_status": "running",
                "live_activity": "Running cargo build",
                "tool_count": 7,
                "turn_started_at": 1_700_000_050_000i64
            }
        ],
        "session_overlays": {
            "ws-turn-iso": {
                "active_turn_id": "turn-new"
            }
        }
    });
    let rs = RouterStatus::from_ipc_value(&ipc_val);
    let ov = rs
        .session_overlays
        .get("ws-turn-iso")
        .expect("parsed session overlay");
    assert_eq!(ov.active_turn_id.as_deref(), Some("turn-new"));
    assert!(overlay_turn_conflicts(Some("turn-old"), ov));
    assert!(!overlay_turn_conflicts(Some("turn-new"), ov));
    assert!(!overlay_turn_conflicts(None, ov));

    // 2. A step bound to `turn-old` MUST NOT borrow `turn-new`'s running state / live_activity / tool_count.
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.snapshot.router_status = rs;
    let thread = v12_test_thread("project:v12-turn", "v12-turn", Some("v12-turn"), "running");

    let mut old_exec = v12_step(
        "exec-old",
        StepStage::Execute,
        "running",
        "Worker",
        "Old turn",
    );
    old_exec.target_kind = "worker".to_owned();
    old_exec.target_ref = Some("ws-turn-iso".to_owned());
    old_exec.run_turn_id = Some("turn-old".to_owned());
    old_exec.parent_executor_id = Some("assign-turn-old".to_owned());
    old_exec.executor_name = Some("sa-worker".to_owned());
    old_exec.executor_short_id = Some("111111".to_owned());
    old_exec.task_title = Some("Old Turn Task".to_owned());

    let mut old_ack = v12_step(
        "ack-old",
        StepStage::Route,
        "done",
        "Route",
        "Dispatched old turn",
    );
    old_ack.is_ack = true;

    let mut old_prog = v12_step(
        "rep-old-prog",
        StepStage::Report,
        "progress",
        "Progress",
        "Initial step completed on old turn",
    );
    old_prog.parent_executor_id = Some("assign-turn-old".to_owned());
    old_prog.executor_name = Some("sa-worker".to_owned());
    old_prog.executor_short_id = Some("111111".to_owned());
    old_prog.task_title = Some("Old Turn Task".to_owned());
    old_prog.semantic_kind = Some("progress".to_owned());

    let run_old = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-old".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Old run".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![old_ack, old_exec.clone(), old_prog],
        // Real backend rollup has running=1 while Execute is still in ledger status="running":
        // active_turn_id mismatch MUST still suppress active/Working/Running!
        rollup: WorkflowRunRollup {
            running: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let detail_old = ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run_old.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };
    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail_old.clone()));

    assert!(
        !is_step_running_now(&app, &detail_old, &run_old, &old_exec),
        "Mismatched active_turn_id ('turn-new' != 'turn-old') must NOT mark old step running"
    );
    assert!(
        !is_run_active_now(&app, &detail_old, &run_old),
        "Mismatched active_turn_id must suppress is_run_active_now even when rollup.running == 1"
    );
    assert!(
        !app.has_active_spinner(),
        "Mismatched active_turn_id must not spin Braille spinner"
    );
    app.process_pane_mode = ProcessPaneMode::Split;
    app.results_doc.jump_to_top();
    let (_, old_lines) = render_lines(&mut app, 140, 44);
    let old_screen = old_lines.join("\n");
    let old_lane_line = old_lines
        .iter()
        .find(|l| l.contains("sa-worker #111111") && l.contains("Old Turn Task"))
        .expect("Old turn swimlane header in RESULTS");
    assert!(
        old_lane_line.contains("unconfirmed") && !old_lane_line.contains("running"),
        "Turn-conflicted swimlane header must show `unconfirmed` and NEVER `running`:\n{old_screen}"
    );
    assert!(
        !old_screen.contains("Running cargo build")
            && !old_screen.contains("7 tools")
            && !old_screen.contains("Working")
            && !old_screen.contains("Running")
            && !old_screen.contains("1 running")
            && !old_screen.contains("✓ Run")
            && old_screen.contains("1 unconfirmed"),
        "Mismatched Turn overlay must show `1 unconfirmed` and NEVER Working/Running/✓ Run:\n{old_screen}"
    );
    // Expanding the conflicted Execute step must mark it non-active for this turn.
    app.expanded_steps.insert(old_exec.id.clone());
    let (_, exp_old_lines) = render_lines(&mut app, 136, 40);
    let exp_old_screen = exp_old_lines.join("\n");
    assert!(
        exp_old_screen.contains("different Turn")
            && !exp_old_screen.contains("Running cargo build"),
        "Expanded Turn-conflicted Execute step must honestly state it is a different Turn:\n{exp_old_screen}"
    );
    app.expanded_steps.clear();

    // 3. Matching `run_turn_id: Some("turn-new")` DOES reflect live_activity and tool_count!
    let mut new_exec = old_exec;
    new_exec.id = "exec-new".to_owned();
    new_exec.run_turn_id = Some("turn-new".to_owned());
    let run_new = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-new".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "New run".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_050_000,
        finished_at: None,
        steps: vec![new_exec.clone()],
        rollup: WorkflowRunRollup {
            running: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let detail_new = ThreadWorkflowDetail {
        thread,
        runs: vec![run_new.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };
    app.snapshot.selected_thread_detail = Some(Arc::new(detail_new.clone()));
    assert!(
        is_step_running_now(&app, &detail_new, &run_new, &new_exec),
        "Matching active_turn_id ('turn-new') must mark current step running"
    );
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    let (_, new_lines) = render_lines(&mut app, 136, 36);
    let new_screen = new_lines.join("\n");
    assert!(
        new_screen.contains("Working · Worker running")
            && new_screen.contains("Running cargo build")
            && new_screen.contains("7 tools"),
        "Matching Turn overlay must display live_activity and tool_count:\n{new_screen}"
    );
}

#[test]
fn v12_audit_m1_real_store_worker_alert_e2e_results_and_process() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Run ledger migration").unwrap();
    store.claim(&router_ctx_turn("t-m1-r", "c1"), 8).unwrap();
    let src = |call: &str| store.source(&router_ctx_turn("t-m1-r", call), U1).unwrap();
    let task = store
        .create_task(
            "Migrate ledger",
            "Migrate safely",
            &json!(["Verified"]),
            "proj-alert",
            &src("task"),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assignment = store
        .create_assignment(&tid, "sa-worker", &src("assign"), "Run migration")
        .unwrap();
    let aid = assignment["id"].as_str().unwrap().to_owned();
    let create = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-alert", create["id"].as_str(), Some("owner"))
        .unwrap();
    let send = store.claim_effect("owner").unwrap();
    let bind = store
        .report_binding(&aid, send["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(send["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let host_mid = send["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    // Worker submits a `progress` report with distinct evidence BEFORE the turn fails with an alert!
    store
        .add_report(
            "ws-alert",
            "wt-alert",
            "call-prog-m1",
            "progress",
            "Started schema scan",
            &json!({"detail": "Progress-only evidence E1"}),
            None,
            &bind,
            true,
        )
        .unwrap();
    let mut body = store
        .worker_turn_alert_targets("ws-alert", "wt-alert", &[host_mid], "failed")
        .unwrap()
        .pop()
        .expect("worker_turn_alert_targets entry");
    body["session_id"] = "ws-alert".into();
    body["turn_id"] = "wt-alert".into();
    body["outcome"] = "failed".into();
    body["notice"] = "Host Turn failed without report".into();

    store
        .reply_and_finish(
            &router_ctx_turn("t-m1-r", "ack"),
            U1,
            "Dispatched migration worker.",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    store
        .enqueue_worker_alert(
            &format!("worker-alert-{aid}-wt-alert"),
            &body.to_string(),
            Some(U1),
            Some(&tid),
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:proj-alert".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    // Verify real Store projection emits a StepStage::Report alert linked to Execute via parent_executor_id.
    let detail = app.matching_thread_detail().expect("proj-alert detail");
    let run = &detail.runs[0];
    let alert_step = run
        .steps
        .iter()
        .find(|s| {
            s.stage == StepStage::Report
                && s.semantic_kind.as_deref() == Some("alert")
                && s.parent_executor_id.as_deref() == Some(aid.as_str())
                && s.to_label.as_deref() == Some("Router")
        })
        .cloned()
        .unwrap_or_else(|| {
            panic!(
                "Real Store::enqueue_worker_alert must project an alert Report step linked to assignment {aid}: {:?}",
                run.steps
            )
        });

    // Render Split view -> real alert appears in BOTH RESULTS swimlane and nested under Execute in PROCESS!
    app.process_pane_mode = ProcessPaneMode::Split;
    app.results_doc.jump_to_top();
    app.process_doc.jump_to_top();
    let (_, lines) = render_lines(&mut app, 140, 48);
    let screen = lines.join("\n");

    let res_end = usize::from(app.results_doc.area.bottom());
    let res_text = lines[usize::from(app.results_doc.area.y)..res_end].join("\n");
    let proc_start = usize::from(app.process_doc.area.y);
    let proc_end = usize::from(app.process_doc.area.bottom());
    let proc_text = lines[proc_start..proc_end].join("\n");

    assert!(
        res_text.contains("Migrate ledger")
            && res_text.contains("↗ to Router (alert)")
            && !res_text.contains("{\"assignment_id\":"),
        "Real worker_alert must render readable summary (NEVER raw JSON) in RESULTS swimlane:\n{screen}"
    );
    assert!(
        proc_text.contains("Execute")
            && proc_text.contains("└─ ▸ Report")
            && proc_text.contains("↗ to Router (alert)"),
        "Real worker_alert must nest under Execute in PROCESS:\n{screen}"
    );

    // Expand Alert in BOTH RESULTS and PROCESS -> must show structured Worker Alert details
    // (Outcome / failed) and NEVER fall back to the progress report's evidence or `(accepted ✓)`!
    let alert_res_key = alert_step
        .target_ref
        .as_deref()
        .map(|id| format!("rep:{id}"))
        .unwrap_or_else(|| format!("rep-step:{}", alert_step.id));
    app.expanded_progress_reports.insert(alert_res_key);
    app.expanded_steps.insert(alert_step.id.clone());
    let (_, exp_lines) = render_lines(&mut app, 140, 62);
    let exp_res = exp_lines
        [usize::from(app.results_doc.area.y)..usize::from(app.results_doc.area.bottom())]
        .join("\n");
    let exp_proc = exp_lines
        [usize::from(app.process_doc.area.y)..usize::from(app.process_doc.area.bottom())]
        .join("\n");
    assert!(
        exp_res.contains("Worker Alert")
            && exp_res.contains("Outcome: failed")
            && !exp_res.contains("Progress-only evidence E1")
            && !exp_res.contains("(accepted ✓)")
            && !exp_res.contains("{\"assignment_id\":"),
        "Expanded Alert in RESULTS must render structured alert info without leaking progress evidence:\n{exp_res}"
    );
    assert!(
        exp_proc.contains("Worker Alert")
            && exp_proc.contains("Outcome: failed")
            && !exp_proc.contains("Progress-only evidence E1")
            && !exp_proc.contains("(accepted ✓)"),
        "Expanded Alert in PROCESS must use dedicated alert subdoc without falling back to progress report:\n{exp_proc}"
    );
}

#[test]
fn v12_audit_h2_same_revision_dual_ready_only_approved_marked_accepted() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Deliver auth module").unwrap();
    store.claim(&router_ctx_turn("t-h2-r", "c1"), 8).unwrap();
    let src = |call: &str| store.source(&router_ctx_turn("t-h2-r", call), U1).unwrap();
    let task = store
        .create_task(
            "Auth module",
            "Implement auth",
            &json!(["Tests pass"]),
            "proj-h2-acc",
            &src("task"),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assignment = store
        .create_assignment(&tid, "sa-worker", &src("assign"), "Implement auth")
        .unwrap();
    let aid = assignment["id"].as_str().unwrap().to_owned();
    let create = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-h2-acc", create["id"].as_str(), Some("owner"))
        .unwrap();
    let send = store.claim_effect("owner").unwrap();
    let bind = store
        .report_binding(&aid, send["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(send["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-h2-r", "ack"),
            U1,
            "Dispatched auth worker.",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();

    // Submit TWO `ready` reports on the EXACT SAME revision 1 (r0 superseded by r1).
    let r0 = store
        .add_report(
            "ws-h2-acc",
            "turn-r0",
            "call-r0",
            "ready",
            "Draft deliverable R0",
            &json!({}),
            None,
            &bind,
            true,
        )
        .unwrap();
    let r0_id = r0["id"].as_str().unwrap().to_owned();
    let r1 = store
        .add_report(
            "ws-h2-acc",
            "turn-r1",
            "call-r1",
            "ready",
            "Final deliverable R1",
            &json!({"tests": "all green"}),
            None,
            &bind,
            true,
        )
        .unwrap();
    let r1_id = r1["id"].as_str().unwrap().to_owned();

    // Approve strictly `r1`.
    store
        .approve_task_with_report(&tid, 1, Some(&r1_id))
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:proj-h2-acc".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    // Verify Store sets `accepted == true` strictly on `r1` and `false` on `r0`.
    let detail = app.matching_thread_detail().expect("proj-h2-acc detail");
    let rep0 = detail.reports.iter().find(|r| r.id == r0_id).expect("r0");
    let rep1 = detail.reports.iter().find(|r| r.id == r1_id).expect("r1");
    assert!(!rep0.accepted && rep1.accepted);

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, lines) = render_lines(&mut app, 140, 44);
    let screen = lines.join("\n");

    let r0_line = lines
        .iter()
        .find(|l| l.contains("Draft deliverable R0"))
        .expect("R0 line in RESULTS");
    let r1_line = lines
        .iter()
        .find(|l| l.contains("Final deliverable R1"))
        .expect("R1 line in RESULTS");

    assert!(
        r1_line.contains("(accepted ✓)")
            && !r0_line.contains("(accepted ✓)")
            && r0_line.contains("(historical)")
            && screen.matches("(accepted ✓)").count() == 1
            && !screen.contains("[✓ Approve]"),
        "Only exact approved report R1 may display `(accepted ✓)`; same-rev R0 must display `(historical)`:\n{screen}"
    );
}

#[test]
fn v12_audit_h3_approve_never_dispatches_none_report_id() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v12-h3", "v12-h3", Some("v12-h3"), "review");

    // Case 1: Review task with NO approvable report -> TASKS drawer hides [✓ Approve] and `/approve` rejects!
    let task_no_rep = TaskFlowRow {
        id: "task-h3-none".to_owned(),
        title: "Missing Ready Report".to_owned(),
        scope: "v12-h3".to_owned(),
        status: "review".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_010_000,
        updated_at: 1_700_000_020_000,
        revision: 1,
        assignment_id: Some("assign-h3-1".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-h3".to_owned()),
        assignment_status: Some("ready".to_owned()),
        goal: "Goal".to_owned(),
        acceptance: Vec::new(),
        latest_report: None,
        worker_role: None,
        worker_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.tasks_drawer_open.insert(thread.id.clone(), true);
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: Vec::new(),
        tasks: vec![task_no_rep.clone()],
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.process_pane_mode = ProcessPaneMode::Collapsed;

    let (_, lines) = render_lines(&mut app, 140, 36);
    let screen = lines.join("\n");
    assert!(
        !screen.contains("[✓ Approve]")
            && screen.contains("[↺ Rework]")
            && screen.contains("[✕ Cancel]"),
        "TASKS drawer must hide [✓ Approve] when no exact approvable report exists:\n{screen}"
    );

    // `/approve` must reject cleanly and NEVER enqueue `ApproveTask { report_id: None }`!
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/approve");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    assert!(
        !reqs
            .iter()
            .any(|r| matches!(r, WorkerRequest::ApproveTask { .. })),
        "/approve must NEVER dispatch ApproveTask without an exact approvable report_id: {reqs:?}"
    );
    assert!(
        app.toast
            .as_ref()
            .is_some_and(|t| t.text.contains("No approvable ready report")),
        "Expected clear English rejection toast, got: {:?}",
        app.toast
    );

    // Case 2: Approvable report exists in `detail.reports` (even with `task.latest_report == None`):
    // unified resolver finds it -> TASKS drawer shows `[✓ Approve]` with `Some("rep-exact-h3")` and `/approve` submits it!
    let exact_rep = ReportRow {
        id: "rep-exact-h3".to_owned(),
        assignment_id: "assign-h3-1".to_owned(),
        session_id: "ws-h3".to_owned(),
        turn_id: "turn-h3".to_owned(),
        call_id: "call-h3".to_owned(),
        kind: "ready".to_owned(),
        summary: "Exact ready report in detail.reports".to_owned(),
        evidence: json!({}),
        next_step: None,
        created_at: 1_700_000_020_000,
        revision: Some(1),
        source_message_id: Some("req-h3".to_owned()),
        current: true,
        raw_kind: Some("ready".to_owned()),
        waiting_for: None,
        approvable: true,
        accepted: false,
    };
    app.snapshot
        .selected_thread_detail
        .as_mut()
        .map(Arc::make_mut)
        .unwrap()
        .reports
        .push(exact_rep);

    let (_, ok_lines) = render_lines(&mut app, 140, 36);
    let ok_screen = ok_lines.join("\n");
    assert!(
        ok_screen.contains("[✓ Approve]"),
        "TASKS drawer must render [✓ Approve] when exact approvable report resolves from detail.reports:\n{ok_screen}"
    );
    assert!(
        app.hits
            .find_rect(|h| {
                matches!(
                    h,
                    HitTarget::DetailAction(DetailActionKind::ApproveTask {
                        task_id,
                        report_id: Some(rid),
                        ..
                    }) if task_id == "task-h3-none" && rid == "rep-exact-h3"
                )
            })
            .is_some(),
        "TASKS drawer [✓ Approve] must carry exact report_id=Some(\"rep-exact-h3\")"
    );

    app.composer.clear();
    type_str(&mut app, "/approve");
    app.handle_event(key(KeyCode::Enter));
    let reqs2 = app.drain_requests();
    assert!(
        reqs2.iter().any(|r| matches!(
            r,
            WorkerRequest::ApproveTask {
                task_id,
                expected_revision: 1,
                report_id: Some(rid),
            } if task_id == "task-h3-none" && rid == "rep-exact-h3"
        )),
        "/approve must submit exact report_id=Some(\"rep-exact-h3\"): {reqs2:?}"
    );
}

#[test]
fn v12_audit_m3_queued_run_in_results_never_falls_through_to_checkmark_run() {
    use minicore_ext_superagent::ui::flow::is_step_running_now;
    use minicore_ext_superagent::ui::{SessionTranscript, StreamItem, StreamItemKind};

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v12-m3", "v12-m3", Some("v12-m3"), "queued");

    // Shared Worker session `ws-shared-q` is actively busy running Run #1 (`wt-1`).
    app.snapshot.router_status.connected = true;
    app.snapshot.router_status.session_overlays.insert(
        "ws-shared-q".to_owned(),
        SessionLiveOverlay {
            host_status: Some("running".to_owned()),
            live_activity: Some("Running old turn T1".to_owned()),
            tool_count: Some(5),
            active_turn_id: Some("wt-1".to_owned()),
            ..SessionLiveOverlay::default()
        },
    );
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-shared-q".to_owned()),
        SessionTranscript {
            kind: "worker".to_owned(),
            session_id: "ws-shared-q".to_owned(),
            items: vec![StreamItem {
                kind: StreamItemKind::Assistant {
                    model: Some("test-model".to_owned()),
                    text: "T1_LIVE_STREAM_SECRET".to_owned(),
                    reasoning: None,
                    partial: false,
                },
                position: Some(1),
                timestamp_ms: Some(1_700_000_012_000),
            }],
            ..SessionTranscript::default()
        },
    );

    let mut exec_r1 = v12_step("exec-m3-r1", StepStage::Execute, "running", "Worker", "T1");
    exec_r1.target_kind = "worker".to_owned();
    exec_r1.target_ref = Some("ws-shared-q".to_owned());
    exec_r1.run_turn_id = Some("wt-1".to_owned());
    exec_r1.executor_name = Some("sa-worker".to_owned());
    exec_r1.executor_short_id = Some("r11111".to_owned());
    exec_r1.task_title = Some("Active Task T1".to_owned());
    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m3-r1".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run T1".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_005_000,
        finished_at: None,
        steps: vec![
            v12_step("trig-m3-1", StepStage::Trigger, "done", "User", "Run T1"),
            exec_r1,
        ],
        rollup: WorkflowRunRollup {
            running: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Regular (non-direct!) queued task Run #2 on the SAME busy Worker session `ws-shared-q`.
    let mut ack = v12_step("ack-m3", StepStage::Route, "done", "Route", "Queued task");
    ack.is_ack = true;
    let mut exec = v12_step("exec-m3", StepStage::Execute, "queued", "Worker", "Queued");
    exec.target_kind = "worker".to_owned();
    exec.target_ref = Some("ws-shared-q".to_owned());
    exec.badge = Some("queued_effect".to_owned());
    exec.executor_name = Some("sa-worker".to_owned());
    exec.executor_short_id = Some("q11111".to_owned());
    exec.task_title = Some("Queued task".to_owned());

    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-m3-q".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Queue task".to_owned(),
        status: "queued".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![
            v12_step("trig-m3", StepStage::Trigger, "done", "User", "Queue task"),
            ack,
            exec.clone(),
        ],
        rollup: WorkflowRunRollup {
            queued: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let detail = ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run1, run2.clone()],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));

    // Queued normal task Run #2 MUST NEVER borrow Run #1's busy overlay or live transcript!
    assert!(
        !is_step_running_now(&app, &detail, &run2, &exec),
        "Queued regular Execute step must NEVER borrow same-session busy overlay"
    );
    assert!(
        !is_run_active_now(&app, &detail, &run2),
        "Queued regular Run #2 must NEVER be marked active"
    );
    assert_eq!(
        inline_inspect_session_target_for_run(&app, &detail, &run2, &exec),
        None,
        "Queued regular Execute step must NEVER request shared session live transcript"
    );

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    let (_, lines) = render_lines(&mut app, 136, 44);
    let screen = lines.join("\n");
    assert!(
        screen.contains("◌ 1 queued")
            && !screen.contains("✓ Run #2")
            && screen.matches("Working ·").count() == 1,
        "Only active Run #1 may show Working; queued Run #2 must show `◌ 1 queued` and NEVER `✓ Run #2`:\n{screen}"
    );

    // Expanding queued Run #2's Execute step in PROCESS must show honest queued notice and NOT T1's transcript.
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.expanded_steps.insert(exec.id.clone());
    let (_, proc_lines) = render_lines(&mut app, 136, 44);
    let proc_screen = proc_lines.join("\n");
    assert!(
        proc_screen.contains("Queued · waiting for active Worker turn")
            && !proc_screen.contains("T1_LIVE_STREAM_SECRET"),
        "Expanded queued Execute step must NOT borrow T1's live transcript:\n{proc_screen}"
    );
}

#[test]
fn v12_audit_m4_failed_peer_does_not_pollute_sender_results_status() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v12-m4", "v12-m4", Some("v12-m4"), "review");

    let mut exec = v12_step("exec-m4", StepStage::Execute, "done", "Worker", "Done");
    exec.target_kind = "worker".to_owned();
    exec.parent_executor_id = Some("assign-m4".to_owned());
    exec.executor_name = Some("sa-worker".to_owned());
    exec.executor_short_id = Some("m41111".to_owned());
    exec.task_title = Some("Sender Task".to_owned());

    let mut failed_peer = v12_step(
        "peer-m4-fail",
        StepStage::Peer,
        "failed",
        "Peer question",
        "Peer delivery timed out",
    );
    failed_peer.parent_executor_id = Some("assign-m4".to_owned());
    failed_peer.to_label = Some("Peer B".to_owned());
    failed_peer.semantic_kind = Some("question".to_owned());

    let mut ready_rep = v12_step(
        "rep-m4-ready",
        StepStage::Report,
        "done",
        "Ready",
        "Sender task completed independently",
    );
    ready_rep.parent_executor_id = Some("assign-m4".to_owned());
    ready_rep.executor_name = Some("sa-worker".to_owned());
    ready_rep.executor_short_id = Some("m41111".to_owned());
    ready_rep.task_title = Some("Sender Task".to_owned());
    ready_rep.to_label = Some("Router".to_owned());
    ready_rep.semantic_kind = Some("ready".to_owned());

    let mut deliver = v12_step(
        "deliv-m4",
        StepStage::Deliver,
        "done",
        "Router Answer",
        "Sender task is ready for review.",
    );
    deliver.semantic_kind = Some("answer".to_owned());

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m4".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Complete sender task".to_owned(),
        status: "review".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: Some(1_700_000_030_000),
        steps: vec![
            v12_step(
                "trig-m4",
                StepStage::Trigger,
                "done",
                "User",
                "Complete sender task",
            ),
            exec,
            failed_peer,
            ready_rep,
            deliver,
        ],
        rollup: WorkflowRunRollup {
            ready: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.process_pane_mode = ProcessPaneMode::Split;
    app.results_doc.jump_to_top();

    let (_, lines) = render_lines(&mut app, 140, 44);
    let screen = lines.join("\n");
    let res_text = lines
        [usize::from(app.results_doc.area.y)..usize::from(app.results_doc.area.bottom())]
        .join("\n");

    assert!(
        res_text.contains("Sender task completed independently")
            && res_text.contains("✓ Run #1")
            && !res_text.contains("! Failed")
            && !res_text.contains("✕ Failed")
            && !res_text.contains("Peer delivery timed out"),
        "Failed StepStage::Peer must NEVER pollute sender's RESULTS status:\n{screen}"
    );
}

#[test]
fn v12_audit_r2_mixed_blocked_worker_never_shows_checkmark_run_or_done() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v12-blk", "v12-blk", Some("v12-blk"), "blocked");

    // Run #1: Worker A blocked (`send_rejected`) + Worker B done (`blocked + done`).
    let mut exec_a1 = v12_step(
        "exec-blk-a1",
        StepStage::Execute,
        "blocked",
        "Worker A",
        "send_rejected",
    );
    exec_a1.target_kind = "worker".to_owned();
    exec_a1.parent_executor_id = Some("a-blk-1".to_owned());
    exec_a1.executor_name = Some("sa-worker".to_owned());
    exec_a1.executor_short_id = Some("ba1111".to_owned());
    exec_a1.task_title = Some("Blocked Task A".to_owned());

    let mut exec_b1 = v12_step(
        "exec-blk-b1",
        StepStage::Execute,
        "done",
        "Worker B",
        "done",
    );
    exec_b1.target_kind = "worker".to_owned();
    exec_b1.parent_executor_id = Some("a-blk-2".to_owned());
    exec_b1.executor_name = Some("sa-worker".to_owned());
    exec_b1.executor_short_id = Some("bb2222".to_owned());
    exec_b1.task_title = Some("Done Task B".to_owned());

    let mut deliv1 = v12_step(
        "deliv-blk-1",
        StepStage::Deliver,
        "done",
        "Router",
        "Partial delivery",
    );
    deliv1.semantic_kind = Some("answer".to_owned());

    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-blk-1".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Mixed blocked + done".to_owned(),
        status: "blocked".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: None,
        steps: vec![
            v12_step(
                "trig-blk-1",
                StepStage::Trigger,
                "done",
                "User",
                "Mixed blocked + done",
            ),
            exec_a1,
            exec_b1,
            deliv1,
        ],
        rollup: WorkflowRunRollup {
            blocked: 1,
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Run #2: Worker C blocked + Worker D ready + Ack (`blocked + ready + Ack`).
    let mut ack2 = v12_step(
        "ack-blk-2",
        StepStage::Route,
        "done",
        "Route",
        "Dispatched C and D",
    );
    ack2.is_ack = true;
    let mut exec_c2 = v12_step(
        "exec-blk-c2",
        StepStage::Execute,
        "blocked",
        "Worker C",
        "blocked",
    );
    exec_c2.target_kind = "worker".to_owned();
    exec_c2.parent_executor_id = Some("a-blk-3".to_owned());
    exec_c2.executor_name = Some("sa-worker".to_owned());
    exec_c2.executor_short_id = Some("bc3333".to_owned());
    exec_c2.task_title = Some("Blocked Task C".to_owned());

    let mut exec_d2 = v12_step(
        "exec-blk-d2",
        StepStage::Execute,
        "done",
        "Worker D",
        "ready",
    );
    exec_d2.target_kind = "worker".to_owned();
    exec_d2.parent_executor_id = Some("a-blk-4".to_owned());
    exec_d2.executor_name = Some("sa-worker".to_owned());
    exec_d2.executor_short_id = Some("bd4444".to_owned());
    exec_d2.task_title = Some("Ready Task D".to_owned());

    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-blk-2".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Mixed blocked + ready".to_owned(),
        status: "blocked".to_owned(),
        started_at: 1_700_000_020_000,
        finished_at: None,
        steps: vec![
            v12_step(
                "trig-blk-2",
                StepStage::Trigger,
                "done",
                "User",
                "Mixed blocked + ready",
            ),
            ack2,
            exec_c2,
            exec_d2,
        ],
        rollup: WorkflowRunRollup {
            blocked: 1,
            ready: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run1, run2],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.process_pane_mode = ProcessPaneMode::Split;
    app.results_doc.jump_to_top();
    app.process_doc.jump_to_top();

    let (_, lines) = render_lines(&mut app, 140, 56);
    let screen = lines.join("\n");
    let res_text = lines
        [usize::from(app.results_doc.area.y)..usize::from(app.results_doc.area.bottom())]
        .join("\n");
    let proc_text = lines
        [usize::from(app.process_doc.area.y)..usize::from(app.process_doc.area.bottom())]
        .join("\n");

    assert!(
        res_text.contains("! 1 blocked · 1 done")
            && res_text.contains("! 1 blocked · 1 ready")
            && !res_text.contains("✓ Run #1")
            && !res_text.contains("✓ Run #2"),
        "Mixed blocked runs in RESULTS must display `! 1 blocked · 1 done` / `! 1 blocked · 1 ready` and NEVER `✓ Run`:\n{screen}"
    );
    assert!(
        proc_text.contains("! 1 blocked · 1 done")
            && proc_text.contains("! 1 blocked · 1 ready")
            && !proc_text.contains("✓ 1 done")
            && !proc_text.contains("✓ Completed"),
        "Mixed blocked runs in PROCESS must display `! 1 blocked · 1 done` / `! 1 blocked · 1 ready` and NEVER `✓ 1 done`:\n{screen}"
    );
}

#[test]
fn v12_audit_m3_full_4stage_real_store_and_defense_in_depth() {
    use minicore_ext_superagent::ui::flow::{
        is_step_running_now, is_unbound_step_blocked_by_earlier_active_turn,
    };

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Run #1: dispatch S1 and bind active turn `wt-1` on session `ws-m3-e2e`.
    store.submit(U1, "[Project: m3-e2e]\nRun task 1").unwrap();
    store.claim(&router_ctx_turn("t-m3-r1", "c1"), 8).unwrap();
    let src1 = |call: &str| store.source(&router_ctx_turn("t-m3-r1", call), U1).unwrap();
    let task = store
        .create_task(
            "Task M3",
            "Goal M3",
            &json!([]),
            "m3-e2e",
            &src1("task"),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assignment = store
        .create_assignment(&tid, "sa-worker", &src1("assign"), "Step 1")
        .unwrap();
    let aid = assignment["id"].as_str().unwrap().to_owned();
    let create_eff = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid, "ws-m3-e2e", create_eff["id"].as_str(), Some("owner"))
        .unwrap();
    let s1_eff = store.claim_effect("owner").unwrap();
    let s1_id = s1_eff["id"].as_str().unwrap().to_owned();
    let host_mid1 = s1_eff["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .finish_effect(&s1_id, "owner", "sent", &json!({}))
        .unwrap();
    store
        .record_send_turn_binding(&s1_id, &aid, "ws-m3-e2e", Some(&host_mid1), "wt-1")
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-m3-r1", "ack1"),
            U1,
            "Dispatched run 1",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();

    // Run #2: queue follow-up S2 on the SAME assignment while `wt-1` is still running!
    store
        .submit(U2, "[Project: m3-e2e]\nRun follow-up 2")
        .unwrap();
    store.claim(&router_ctx_turn("t-m3-r2", "c2"), 8).unwrap();
    let s2_queued = store
        .queue_send(
            &aid,
            "Follow-up step 2",
            &store.source(&router_ctx_turn("t-m3-r2", "s2"), U2).unwrap(),
        )
        .unwrap();
    let s2_id = s2_queued["id"].as_str().unwrap().to_owned();
    let host_mid2 = s2_queued["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .reply_and_finish(
            &router_ctx_turn("t-m3-r2", "ack2"),
            U2,
            "Queued run 2",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![json!({
            "session_id": "ws-m3-e2e",
            "host_status": "running",
            "active_turn_id": "wt-1",
            "live_activity": "Editing T1_SECRET.rs",
            "tool_count": 4,
            "turn_started_at": 1_700_000_010_000i64
        })];
        st.worker_items_by_sid.insert(
            "ws-m3-e2e".to_owned(),
            vec![json!({
                "kind": "assistant",
                "model": "test-model",
                "text": "T1_LIVE_STREAM_SECRET",
                "timestamp": 1_700_000_011_000i64
            })],
        );
    }
    let _server = ChatIpcServer::start(store.clone(), backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:m3-e2e".to_owned());

    let assert_run2_isolated = |app: &mut UiApp, stage_label: &str| {
        let detail = app.matching_thread_detail().expect("m3-e2e detail").clone();
        assert_eq!(detail.runs.len(), 2, "{stage_label}: expected 2 runs");
        let run2 = &detail.runs[1];
        let exec2 = run2
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .expect("Run #2 Execute step")
            .clone();
        assert!(
            !is_step_running_now(app, &detail, run2, &exec2),
            "{stage_label}: Run #2 Execute must NOT be running"
        );
        assert!(
            !is_run_active_now(app, &detail, run2),
            "{stage_label}: Run #2 must NOT be active"
        );
        assert_eq!(
            inline_inspect_session_target_for_run(app, &detail, run2, &exec2),
            None,
            "{stage_label}: Run #2 must NOT request live session transcript"
        );

        // Render RESULTS: Run #2 shows `◌ 1 queued`, zero `✓ Run #2`, and Run #2 slice has no Working / T1 telemetry.
        app.expanded_steps.clear();
        app.expanded_steps.insert(exec2.id.clone());
        app.process_pane_mode = ProcessPaneMode::Collapsed;
        app.results_doc.jump_to_top();
        let (_, res_lines) = render_lines(app, 140, 48);
        let res_screen = res_lines.join("\n");
        let r2_start = res_lines
            .iter()
            .position(|l| l.contains("Run follow-up 2"))
            .unwrap_or_else(|| panic!("{stage_label}: Run #2 user card missing:\n{res_screen}"));
        let r2_slice = res_lines[r2_start..].join("\n");
        assert!(
            r2_slice.contains("◌ 1 queued")
                && !r2_slice.contains("Working")
                && !r2_slice.contains("✓ Run #2")
                && !r2_slice.contains("T1_SECRET.rs")
                && !r2_slice.contains("4 tools"),
            "{stage_label}: RESULTS Run #2 must show `◌ 1 queued` with zero Working/T1 leakage:\n{r2_slice}"
        );

        // Render PROCESS: expanded exec2 shows Queued notice, zero [Full ↗] hit, zero T1 transcript!
        app.process_pane_mode = ProcessPaneMode::Expanded;
        app.process_doc.jump_to_top();
        let (_, proc_lines) = render_lines(app, 140, 48);
        let proc_screen = proc_lines.join("\n");
        assert!(
            proc_screen.contains("Queued")
                && !proc_screen.contains("T1_LIVE_STREAM_SECRET")
                && app
                    .hits
                    .find_rect(|h| {
                        matches!(
                            h,
                            HitTarget::DetailAction(DetailActionKind::OpenStepFullInspector {
                                run_seq: 2,
                                ..
                            })
                        )
                    })
                    .is_none(),
            "{stage_label}: PROCESS Run #2 must isolate Queued step without [Full ↗] or T1 transcript:\n{proc_screen}"
        );

        // Pressing `f` on Run #2 Execute node must NOT open Full Inspector!
        if let Some(idx) = app
            .flow_nodes
            .iter()
            .position(|n| n.step_id.as_deref() == Some(exec2.id.as_str()))
        {
            app.flow_focus = FlowFocus::Process;
            app.selected_flow_node = idx;
            app.handle_event(key(KeyCode::Char('f')));
            assert!(
                app.inspector.is_none(),
                "{stage_label}: pressing `f` on queued Run #2 Execute must NOT open Inspector"
            );
        }
    };

    // Stage 1: S2 = pending
    refresh(&mut app, &db_path, Some(&client));
    assert_run2_isolated(&mut app, "Stage 1 (S2=pending)");

    // Stage 2: S2 = dispatching (`claim_effect`)
    let s2_claimed = store.claim_effect("owner").unwrap();
    assert_eq!(s2_claimed["id"], s2_id);
    refresh(&mut app, &db_path, Some(&client));
    assert_run2_isolated(&mut app, "Stage 2 (S2=dispatching)");

    // Stage 3: S2 = sent (waiting for wt-2 while wt-1 is still active)
    store
        .finish_effect(&s2_id, "owner", "sent", &json!({}))
        .unwrap();
    refresh(&mut app, &db_path, Some(&client));
    assert_run2_isolated(&mut app, "Stage 3 (S2=sent/waiting_turn)");

    // Stage 3b: UI Defense-in-Depth — simulate legacy/synthetic Run #2 (`status="running"`,
    // `badge="dispatched"`, `run_turn_id=None`, `rollup.running=1`) while `overlay.active_turn_id="wt-1"`
    // belongs to Run #1!
    {
        let detail = app
            .snapshot
            .selected_thread_detail
            .as_mut()
            .map(Arc::make_mut)
            .unwrap();
        let run2 = &mut detail.runs[1];
        run2.status = "running".to_owned();
        run2.rollup = WorkflowRunRollup {
            running: 1,
            ..empty_rollup()
        };
        let exec2 = run2
            .steps
            .iter_mut()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap();
        exec2.status = "running".to_owned();
        exec2.badge = Some("dispatched".to_owned());
        exec2.run_turn_id = None;
    }
    {
        let detail = app.matching_thread_detail().unwrap();
        let run2 = &detail.runs[1];
        let exec2 = run2
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap();
        assert!(
            is_unbound_step_blocked_by_earlier_active_turn(
                run2,
                exec2,
                detail,
                &app.snapshot.router_status,
            ),
            "Defense-in-depth must detect wt-1 owned by Run #1"
        );
    }
    assert_run2_isolated(&mut app, "Stage 3b (Defense-in-Depth legacy dispatched)");

    // Stage 3.5: wt-1 has settled ("completed"), while S2 is `sent` and NOT YET bound to `wt-2`!
    store
        .record_send_turn_settlement(
            "ws-m3-e2e",
            "wt-1",
            &[host_mid1],
            "completed",
            1_700_000_020_000,
        )
        .unwrap();

    // Stage 3.5a: `idle` overlay (`host_status = "idle"`, `active_turn_id = None`).
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![json!({
            "session_id": "ws-m3-e2e",
            "host_status": "idle",
            "active_turn_id": Value::Null
        })];
    }
    refresh(&mut app, &db_path, Some(&client));
    {
        let detail = app.matching_thread_detail().expect("stage 3.5a detail");
        let run2 = &detail.runs[1];
        let exec2 = run2
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .expect("stage 3.5a Run #2 Execute");
        assert_eq!(exec2.status, "queued");
        assert_eq!(exec2.badge.as_deref(), Some("waiting_turn"));
        assert_eq!(exec2.run_turn_id, None);
        assert_eq!(run2.rollup.running, 0);
        assert_eq!(run2.rollup.queued, 1);
    }
    assert_run2_isolated(
        &mut app,
        "Stage 3.5a (wt-1 settled, S2 unbound, idle overlay)",
    );

    // Stage 3.5b: no overlay for `ws-m3-e2e` (empty `session_overlays`).
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers.clear();
    }
    refresh(&mut app, &db_path, Some(&client));
    assert!(
        !app.snapshot
            .router_status
            .session_overlays
            .contains_key("ws-m3-e2e"),
        "Stage 3.5b must have no overlay for ws-m3-e2e"
    );
    {
        let detail = app.matching_thread_detail().expect("stage 3.5b detail");
        let run2 = &detail.runs[1];
        let exec2 = run2
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .expect("stage 3.5b Run #2 Execute");
        assert_eq!(exec2.status, "queued");
        assert_eq!(exec2.badge.as_deref(), Some("waiting_turn"));
        assert_eq!(exec2.run_turn_id, None);
        assert_eq!(run2.rollup.running, 0);
        assert_eq!(run2.rollup.queued, 1);
    }
    assert_run2_isolated(
        &mut app,
        "Stage 3.5b (wt-1 settled, S2 unbound, no overlay)",
    );

    // Stage 4: S2 binds `wt-2` + overlay switches to `active_turn_id = Some("wt-2")`!
    store
        .record_send_turn_binding(&s2_id, &aid, "ws-m3-e2e", Some(&host_mid2), "wt-2")
        .unwrap();
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers = vec![json!({
            "session_id": "ws-m3-e2e",
            "host_status": "running",
            "active_turn_id": "wt-2",
            "live_activity": "Editing T2_ACTIVE.rs",
            "tool_count": 2,
            "turn_started_at": 1_700_000_021_000i64
        })];
        st.worker_items_by_sid.insert(
            "ws-m3-e2e".to_owned(),
            vec![json!({
                "kind": "assistant",
                "model": "test-model",
                "text": "T2_LIVE_BOUND_OUTPUT",
                "timestamp": 1_700_000_022_000i64
            })],
        );
    }
    app.expanded_steps.clear();
    refresh(&mut app, &db_path, Some(&client));
    let detail4 = app
        .matching_thread_detail()
        .expect("stage 4 detail")
        .clone();
    let run2_s4 = &detail4.runs[1];
    let exec2_s4 = run2_s4
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .expect("Stage 4 Run #2 Execute")
        .clone();
    assert!(
        is_step_running_now(&app, &detail4, run2_s4, &exec2_s4)
            && is_run_active_now(&app, &detail4, run2_s4)
            && inline_inspect_session_target_for_run(&app, &detail4, run2_s4, &exec2_s4).is_some(),
        "Stage 4: Once wt-1 settles and S2 binds wt-2, Run #2 must become live and inspectable"
    );

    app.expanded_steps.insert(exec2_s4.id.clone());
    refresh(&mut app, &db_path, Some(&client));
    app.process_pane_mode = ProcessPaneMode::Split;
    app.results_doc.jump_to_bottom();
    app.process_doc.jump_to_bottom();
    let (_, s4_lines) = render_lines(&mut app, 140, 48);
    let s4_screen = s4_lines.join("\n");
    assert!(
        s4_screen.contains("Working · Worker running")
            && s4_screen.contains("Editing T2_ACTIVE.rs")
            && s4_screen.contains("2 tools")
            && s4_screen.contains("[Full ↗]")
            && s4_screen.contains("T2_LIVE_BOUND_OUTPUT"),
        "Stage 4: Bound Run #2 must display Working, T2 live telemetry, [Full ↗], and T2 transcript:\n{s4_screen}"
    );
}

fn results_doc_lines(app: &UiApp) -> Vec<String> {
    app.results_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect()
}

fn claim_effect_of_kind(store: &Store, owner: &str, kind: &str) -> Value {
    loop {
        let eff = store.claim_effect(owner).unwrap();
        assert!(!eff.is_null(), "expected pending `{kind}` effect");
        if eff["kind"].as_str() == Some(kind) {
            return eff;
        }
        store
            .finish_effect(eff["id"].as_str().unwrap(), owner, "done", &json!({}))
            .unwrap();
    }
}

#[test]
fn v121_single_run_unique_executor_dedup_xiaoman_r13_e2e() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Reproduce Xiaoman Run #13: 3 parallel dev Workers + interleaved legacy `Router · update`
    // progress replies + 1 failed reviewer Worker (`↗ to Router (alert)`) + `Router · Decision`.
    store
        .submit(U1, "[Project: xiaoman-r13]\n并行修复 3 项并安排独立复验")
        .unwrap();
    store.claim(&router_ctx_turn("t-r13-0", "c0"), 8).unwrap();
    let src = |call: &str| store.source(&router_ctx_turn("t-r13-0", call), U1).unwrap();

    let mk_worker = |title: &str, sid: &str, call: &str| -> (String, String, Value, String) {
        let task = store
            .create_task(
                title,
                title,
                &json!(["All checks pass"]),
                "xiaoman-r13",
                &src(&format!("t-{call}")),
                "in_progress",
            )
            .unwrap();
        let tid = task["id"].as_str().unwrap().to_owned();
        let assign = store
            .create_assignment(&tid, "sa-worker", &src(&format!("a-{call}")), title)
            .unwrap();
        let aid = assign["id"].as_str().unwrap().to_owned();
        let create = store.claim_effect("owner").unwrap();
        store
            .bind_assignment(&aid, sid, create["id"].as_str(), Some("owner"))
            .unwrap();
        let send = store.claim_effect("owner").unwrap();
        let host_mid = send["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let bind = store.report_binding(&aid, &host_mid).unwrap();
        store
            .finish_effect(send["id"].as_str().unwrap(), "owner", "sent", &json!({}))
            .unwrap();
        (tid, aid, bind, host_mid)
    };

    let (tid_a, aid_a, bind_a, _) = mk_worker("账本备份与恢复", "ws-r13-a", "a");
    let (tid_b, aid_b, bind_b, _) = mk_worker("提醒周期", "ws-r13-b", "b");
    let (tid_c, aid_c, bind_c, _) = mk_worker("分类月预算", "ws-r13-c", "c");
    let (tid_d, aid_d, _bind_d, host_mid_d) = mk_worker("独立复验", "ws-r13-d", "d");

    store
        .reply_and_finish(
            &router_ctx_turn("t-r13-0", "ack"),
            U1,
            "已将 3 项并行派给对应 Worker 修复，并安排独立复验。",
            "ack",
            Some(&tid_a),
            None,
            None,
        )
        .unwrap();

    // Interleaved progress reports + linked `legacy_progress` (`Router · update`) on Worker A and Worker B.
    let ra1 = store
        .add_report(
            "ws-r13-a",
            "wt-a-1",
            "ca-1",
            "progress",
            "A 阶段 1：已定位旧标签页导出缺单备份",
            &json!({}),
            None,
            &bind_a,
            true,
        )
        .unwrap();
    let ra1_id = ra1["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&ra1_id, "Progress A1", Some(U1), Some(&tid_a))
        .unwrap();
    store.claim(&router_ctx_turn("t-r13-p1", "cp1"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-r13-p1", "rp1"),
            &format!("report-{ra1_id}"),
            "Router 转发进展 A1",
            "answer",
            Some(&tid_a),
            Some(&ra1_id),
            None,
        )
        .unwrap();

    let rb1 = store
        .add_report(
            "ws-r13-b",
            "wt-b-1",
            "cb-1",
            "progress",
            "B 阶段 1：已定位双击跳过两期提醒",
            &json!({}),
            None,
            &bind_b,
            true,
        )
        .unwrap();
    let rb1_id = rb1["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&rb1_id, "Progress B1", Some(U1), Some(&tid_b))
        .unwrap();
    store.claim(&router_ctx_turn("t-r13-p2", "cp2"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-r13-p2", "rp2"),
            &format!("report-{rb1_id}"),
            "Router 转发进展 B1",
            "answer",
            Some(&tid_b),
            Some(&rb1_id),
            None,
        )
        .unwrap();
    // Rewrite those two historical replies in SQLite to legacy `kind = 'progress'`
    // (V12 write API forbids creating new `progress` replies, while reader remains compatible).
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE chat_messages SET kind = 'progress' WHERE direction = 'reply' AND report_id IN (?1, ?2)",
            rusqlite::params![&ra1_id, &rb1_id],
        )
        .unwrap();
    }

    // Second wave: paused reports on Worker A and Worker B, ready+approved on Worker C.
    store
        .add_report_with_waiting(
            "ws-r13-a",
            "wt-a-2",
            "ca-2",
            "paused",
            "A 暂停轮询等待独立复验",
            &json!({"tests": "31/31 passed"}),
            Some("等待 backup.result"),
            Some("coordinator"),
            &bind_a,
            true,
        )
        .unwrap();
    store
        .add_report_with_waiting(
            "ws-r13-b",
            "wt-b-2",
            "cb-2",
            "paused",
            "B 暂停轮询等待独立复验",
            &json!({"tests": "reminders passed"}),
            Some("等待 reminders.result"),
            Some("coordinator"),
            &bind_b,
            true,
        )
        .unwrap();
    let rc1 = store
        .add_report(
            "ws-r13-c",
            "wt-c-1",
            "cc-1",
            "ready",
            "分类月预算已自测通过",
            &json!({"tests": "12/12"}),
            None,
            &bind_c,
            true,
        )
        .unwrap();
    let rc1_id = rc1["id"].as_str().unwrap().to_owned();
    store
        .approve_task_with_report(&tid_c, 1, Some(&rc1_id))
        .unwrap();

    // Worker D fails with real worker_alert, then Router asks Decision (`question`).
    let mut alert_body = store
        .worker_turn_alert_targets("ws-r13-d", "wt-d-fail", &[host_mid_d], "failed")
        .unwrap()
        .pop()
        .expect("alert target for reviewer worker D");
    alert_body["session_id"] = "ws-r13-d".into();
    alert_body["turn_id"] = "wt-d-fail".into();
    alert_body["outcome"] = "failed".into();
    alert_body["notice"] = "Worker turn failed without terminal report".into();
    let alert_id = format!("worker-alert-{aid_d}-wt-d-fail");
    store
        .enqueue_worker_alert(&alert_id, &alert_body.to_string(), Some(U1), Some(&tid_d))
        .unwrap();
    store
        .claim(&router_ctx_turn("t-r13-dec", "cdec"), 8)
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-r13-dec", "rdec"),
            &format!("report-{alert_id}"),
            "独立评审 Worker 本轮执行失败。\n\n你要我现在重新派一次独立复验吗？",
            "question",
            Some(&tid_d),
            Some(&alert_id),
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:xiaoman-r13".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, lines) = render_lines(&mut app, 140, 64);
    let screen = lines.join("\n");
    let doc_lines = results_doc_lines(&app);

    let short_a: String = aid_a.chars().take(6).collect();
    let short_b: String = aid_b.chars().take(6).collect();
    let short_c: String = aid_c.chars().take(6).collect();
    let short_d: String = aid_d.chars().take(6).collect();

    for (tag, label) in [
        (&short_a, "Worker A (账本备份与恢复)"),
        (&short_b, "Worker B (提醒周期)"),
        (&short_c, "Worker C (分类月预算)"),
        (&short_d, "Worker D (独立复验)"),
    ] {
        let hdr_count = doc_lines
            .iter()
            .filter(|l| {
                (l.starts_with("▾ ") || l.starts_with("▸ ")) && l.contains(&format!("#{tag}"))
            })
            .count();
        assert_eq!(
            hdr_count, 1,
            "{label} (#{tag}) must appear strictly ONCE as an Executor group header in RESULTS:\n{screen}"
        );
    }

    assert!(
        screen.contains("Router · update")
            && screen.contains("Router 转发进展 A1")
            && screen.contains("Router 转发进展 B1")
            && screen.contains("↗ to Router (alert)")
            && !screen.contains("{\"assignment_id\":")
            && screen.contains("▾ ? Router · Decision")
            && screen.contains("Trace ↗")
            && !screen.contains("[▸ Trace]")
            && !screen.contains("[▸ more]")
            && !screen.contains("[▾ less]")
            && !screen.contains("[▸ Full Report]")
            && !screen.contains("[▾ Full Report]"),
        "Run #13 RESULTS must merge paired legacy updates, show alert cleanly, show Decision, and use Trace ↗:\n{screen}"
    );

    let last_exec_row = doc_lines
        .iter()
        .rposition(|l| l.starts_with("▾ ") && l.contains(&format!("#{short_d}")))
        .expect("Worker D header row");
    let decision_row = doc_lines
        .iter()
        .position(|l| l.contains("▾ ? Router · Decision"))
        .expect("Router Decision row");
    assert!(
        last_exec_row < decision_row,
        "Router Decision must appear after all Executor groups:\n{screen}"
    );
}

#[test]
fn v121_executor_header_toggle_and_historical_done_default_collapsed() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Run #1: Historical settled `done` run with 2 reports (progress + accepted ready).
    store
        .submit(U1, "[Project: hist-fold]\nRun 1 initial build")
        .unwrap();
    store.claim(&router_ctx_turn("t-hf-1", "c1"), 8).unwrap();
    let s1_t = store
        .source(&router_ctx_turn("t-hf-1", "s1-t"), U1)
        .unwrap();
    let s1_a = store
        .source(&router_ctx_turn("t-hf-1", "s1-a"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Historical Build",
            "Build module",
            &json!(["Green"]),
            "hist-fold",
            &s1_t,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &s1_a, "Build module")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid1, "ws-hf-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = claim_effect_of_kind(&store, "owner", "send");
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-hf-1",
            "wt-hf-1a",
            "c-1a",
            "progress",
            "HIST_RUN1_HIDDEN_PROGRESS",
            &json!({}),
            None,
            &b1,
            true,
        )
        .unwrap();
    let r1_ready = store
        .add_report(
            "ws-hf-1",
            "wt-hf-1b",
            "c-1b",
            "ready",
            "HIST_RUN1_ACCEPTED_READY",
            &json!({"tests": "ok"}),
            None,
            &b1,
            true,
        )
        .unwrap();
    let r1_id = r1_ready["id"].as_str().unwrap().to_owned();
    store
        .approve_task_with_report(&tid1, 1, Some(&r1_id))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-hf-1", "r1"),
            U1,
            "Run 1 completed and approved.",
            "answer",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    // Run #2: Current paused run needing attention.
    store
        .submit(U2, "[Project: hist-fold]\nRun 2 active follow-up")
        .unwrap();
    store.claim(&router_ctx_turn("t-hf-2", "c2"), 8).unwrap();
    let s2_t = store
        .source(&router_ctx_turn("t-hf-2", "s2-t"), U2)
        .unwrap();
    let s2_a = store
        .source(&router_ctx_turn("t-hf-2", "s2-a"), U2)
        .unwrap();
    let t2 = store
        .create_task(
            "Follow-up Check",
            "Verify integration",
            &json!([]),
            "hist-fold",
            &s2_t,
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &s2_a, "Verify integration")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let e3 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid2, "ws-hf-2", e3["id"].as_str(), Some("owner"))
        .unwrap();
    let e4 = claim_effect_of_kind(&store, "owner", "send");
    let b2 = store
        .report_binding(&aid2, e4["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e4["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report_with_waiting(
            "ws-hf-2",
            "wt-hf-2a",
            "c-2a",
            "paused",
            "RUN2_PAUSED_VISIBLE_DETAIL",
            &json!({}),
            None,
            Some("coordinator"),
            &b2,
            true,
        )
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-hf-2", "ack2"),
            U2,
            "Dispatched Run 2 verification.",
            "ack",
            Some(&tid2),
            None,
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:hist-fold".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, lines) = render_lines(&mut app, 140, 56);
    let screen = lines.join("\n");
    let doc_lines = results_doc_lines(&app);

    let short1: String = aid1.chars().take(6).collect();
    let short2: String = aid2.chars().take(6).collect();

    // Historical `done` Run #1 Executor defaults to collapsed (`▸`); Run #2 defaults to open (`▾`).
    let run1_hdr = doc_lines
        .iter()
        .find(|l| l.contains(&format!("#{short1}")))
        .expect("Run #1 Executor header");
    let run2_hdr = doc_lines
        .iter()
        .find(|l| l.contains(&format!("#{short2}")))
        .expect("Run #2 Executor header");
    assert!(
        run1_hdr.starts_with("▸ ")
            && run1_hdr.contains("2 updates")
            && !screen.contains("HIST_RUN1_HIDDEN_PROGRESS")
            && !screen.contains("HIST_RUN1_ACCEPTED_READY"),
        "Historical done Run #1 Executor must default collapsed (▸):\n{screen}"
    );
    assert!(
        run2_hdr.starts_with("▾ ")
            && run2_hdr.contains("1 update")
            && screen.contains("RUN2_PAUSED_VISIBLE_DETAIL"),
        "Active/paused Run #2 Executor must default expanded (▾):\n{screen}"
    );

    // Click Run #1 collapsed Executor header -> expands in place without resetting scroll!
    let r1_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleExecutorLane(k))
                    if k.contains(&aid1)
            )
        })
        .expect("Run #1 ToggleExecutorLane rect");
    let saved_scroll = app.results_doc.scroll_top;
    click_at(&mut app, r1_rect.x + 2, r1_rect.y);
    let (_, exp_lines) = render_lines(&mut app, 140, 56);
    let exp_screen = exp_lines.join("\n");
    let exp_doc = results_doc_lines(&app);
    assert_eq!(app.results_doc.scroll_top, saved_scroll);
    assert!(
        exp_doc
            .iter()
            .any(|l| l.starts_with("▾ ") && l.contains(&format!("#{short1}")))
            && exp_screen.contains("HIST_RUN1_HIDDEN_PROGRESS")
            && exp_screen.contains("HIST_RUN1_ACCEPTED_READY"),
        "Clicking collapsed Run #1 Executor header must expand its reports in place:\n{exp_screen}"
    );

    // Click Run #2 expanded Executor header -> collapses in place!
    let r2_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleExecutorLane(k))
                    if k.contains(&aid2)
            )
        })
        .expect("Run #2 ToggleExecutorLane rect");
    click_at(&mut app, r2_rect.x + 2, r2_rect.y);
    let (_, col_lines) = render_lines(&mut app, 140, 56);
    let col_screen = col_lines.join("\n");
    let col_doc = results_doc_lines(&app);
    assert!(
        col_doc
            .iter()
            .any(|l| l.starts_with("▸ ") && l.contains(&format!("#{short2}")))
            && !col_screen.contains("RUN2_PAUSED_VISIBLE_DETAIL"),
        "Clicking expanded Run #2 Executor header must collapse it to single line:\n{col_screen}"
    );
}

#[test]
fn v121_report_alert_expand_zero_duplication_and_no_legacy_fold_tips() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(
            U1,
            "[Project: zero-dup]\nCheck paused, ready, and alert expansion",
        )
        .unwrap();
    store.claim(&router_ctx_turn("t-zd-1", "c1"), 8).unwrap();
    let src = |call: &str| store.source(&router_ctx_turn("t-zd-1", call), U1).unwrap();

    // Worker 1: paused report with waiting_for, evidence, next_step.
    let t1 = store
        .create_task(
            "Backup Flow",
            "Backup",
            &json!([]),
            "zero-dup",
            &src("t1"),
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &src("a1"), "Backup")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid1, "ws-zd-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = claim_effect_of_kind(&store, "owner", "send");
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let paused_rep = store
        .add_report_with_waiting(
            "ws-zd-1",
            "wt-zd-1",
            "c-zd-1",
            "paused",
            "PausedUniqueMarker_P2 waiting for review artifact",
            &json!({"tests": "31/31 passed"}),
            Some("Continue bounded wait for backup.result"),
            Some("coordinator"),
            &b1,
            true,
        )
        .unwrap();
    let paused_rep_id = paused_rep["id"].as_str().unwrap().to_owned();

    // Worker 2: approvable `ready` report in `review`.
    let t2 = store
        .create_task(
            "Monthly Budget",
            "Budget",
            &json!(["Category totals verified"]),
            "zero-dup",
            &src("t2"),
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &src("a2"), "Budget")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let e3 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid2, "ws-zd-2", e3["id"].as_str(), Some("owner"))
        .unwrap();
    let e4 = claim_effect_of_kind(&store, "owner", "send");
    let b2 = store
        .report_binding(&aid2, e4["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e4["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let ready_rep = store
        .add_report(
            "ws-zd-2",
            "wt-zd-2",
            "c-zd-2",
            "ready",
            "ReadyUniqueMarker_R3 budget chart shipped",
            &json!({"tests": "18/18 green"}),
            Some("Ready for user sign-off"),
            &b2,
            true,
        )
        .unwrap();
    let ready_rep_id = ready_rep["id"].as_str().unwrap().to_owned();

    // Worker 3: alert failure.
    let t3 = store
        .create_task(
            "Independent Audit",
            "Audit",
            &json!([]),
            "zero-dup",
            &src("t3"),
            "in_progress",
        )
        .unwrap();
    let tid3 = t3["id"].as_str().unwrap().to_owned();
    let a3 = store
        .create_assignment(&tid3, "sa-worker", &src("a3"), "Audit")
        .unwrap();
    let aid3 = a3["id"].as_str().unwrap().to_owned();
    let e5 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid3, "ws-zd-3", e5["id"].as_str(), Some("owner"))
        .unwrap();
    let e6 = claim_effect_of_kind(&store, "owner", "send");
    let host_mid3 = e6["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .finish_effect(e6["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let mut alert_body = store
        .worker_turn_alert_targets("ws-zd-3", "wt-zd-3", &[host_mid3], "failed")
        .unwrap()
        .pop()
        .expect("alert target");
    alert_body["session_id"] = "ws-zd-3".into();
    alert_body["turn_id"] = "wt-zd-3".into();
    alert_body["outcome"] = "failed".into();
    alert_body["notice"] = "AlertUniqueMarker_A4 turn aborted".into();
    store
        .reply_and_finish(
            &router_ctx_turn("t-zd-1", "ack"),
            U1,
            "Dispatched all 3 workers.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();
    store
        .enqueue_worker_alert(
            &format!("worker-alert-{aid3}-wt-zd-3"),
            &alert_body.to_string(),
            Some(U1),
            Some(&tid3),
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:zero-dup".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, lines0) = render_lines(&mut app, 140, 64);
    let screen0 = lines0.join("\n");
    let doc0 = results_doc_lines(&app);

    // 1. Review `ready` report defaults expanded (`▾`), zero preview on header, body appears ONCE!
    let ready_hdr = doc0
        .iter()
        .find(|l| l.contains("│ ▾") && l.contains("↗ to Router (ready)"))
        .expect("Expanded ↗ to Router (ready) header");
    assert!(
        !ready_hdr.contains("ReadyUniqueMarker_R3"),
        "Expanded ready header must NOT duplicate preview text: {ready_hdr}"
    );
    assert_eq!(
        screen0.matches("ReadyUniqueMarker_R3").count(),
        1,
        "Expanded ready summary must appear strictly ONCE (inside ▎ card):\n{screen0}"
    );
    assert!(
        screen0.contains("│   ▎ ReadyUniqueMarker_R3")
            && screen0.contains("Category totals verified")
            && screen0.contains("[✓ Approve]")
            && screen0.contains("[↺ Rework]")
            && screen0.contains("[✕ Cancel]")
            && !screen0.contains("[▸ Full Report]")
            && !screen0.contains("[▾ Full Report]")
            && !screen0.contains("[▸ more]")
            && !screen0.contains("[▾ less]"),
        "Expanded ready card must show Acceptance + actions with zero legacy fold tips:\n{screen0}"
    );

    // 2. Click `↗ to Router (paused)` -> expands with ZERO header preview duplication and body ONCE!
    let paused_key = format!("rep:{paused_rep_id}");
    let paused_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleReportProgress(k))
                    if k == &paused_key
            )
        })
        .expect("paused ToggleReportProgress rect");
    click_at(&mut app, paused_rect.x + 4, paused_rect.y);
    let (_, lines1) = render_lines(&mut app, 140, 64);
    let screen1 = lines1.join("\n");
    let doc1 = results_doc_lines(&app);
    let paused_hdr = doc1
        .iter()
        .find(|l| l.contains("│ ▾") && l.contains("↗ to Router (paused)"))
        .expect("Expanded ↗ to Router (paused) header");
    assert!(
        !paused_hdr.contains("PausedUniqueMarker_P2"),
        "Expanded paused header must NOT duplicate preview text: {paused_hdr}"
    );
    assert_eq!(
        screen1.matches("PausedUniqueMarker_P2").count(),
        1,
        "Expanded paused summary must appear strictly ONCE:\n{screen1}"
    );
    assert!(
        screen1.contains("│   ▎ PausedUniqueMarker_P2")
            && screen1.contains("│   ▎ Waiting for")
            && screen1.contains("coordinator")
            && screen1.contains("│   ▎ Evidence")
            && screen1.contains("31/31 passed")
            && screen1.contains("│   ▎ Next step"),
        "Expanded paused card must display ▎ card with compact Waiting for / Evidence / Next step:\n{screen1}"
    );

    // 3. Click `↗ to Router (alert)` -> expands structured Worker Alert without raw JSON or preview dup!
    let alert_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleReportProgress(k))
                    if k != &paused_key
            )
        })
        .expect("alert ToggleReportProgress rect");
    click_at(&mut app, alert_rect.x + 4, alert_rect.y);
    let (_, lines2) = render_lines(&mut app, 140, 68);
    let screen2 = lines2.join("\n");
    let doc2 = results_doc_lines(&app);
    let alert_hdr = doc2
        .iter()
        .find(|l| l.contains("│ ▾") && l.contains("↗ to Router (alert)"))
        .expect("Expanded ↗ to Router (alert) header");
    assert!(
        !alert_hdr.contains("AlertUniqueMarker_A4") && !alert_hdr.contains('{'),
        "Expanded alert header must contain metadata only: {alert_hdr}"
    );
    assert!(
        screen2.contains("│   ▎ ! Worker Alert")
            && screen2.contains("│   ▎ Outcome: failed")
            && !screen2.contains("{\"assignment_id\":"),
        "Expanded alert card must render structured Worker Alert inside ▎ card without raw JSON:\n{screen2}"
    );

    // 4. Click expanded `↗ to Router (ready)` header -> collapses entire review card to 1 line `▸`!
    let ready_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleFullReport(k))
                    if k == &format!("rep:{ready_rep_id}")
            )
        })
        .expect("ready ToggleFullReport rect");
    click_at(&mut app, ready_rect.x + 4, ready_rect.y);
    let (_, lines3) = render_lines(&mut app, 140, 68);
    let screen3 = lines3.join("\n");
    let doc3 = results_doc_lines(&app);
    assert!(
        doc3.iter().any(|l| l.contains("│ ▸")
            && l.contains("↗ to Router (ready)")
            && l.contains("ReadyUniqueMarker_R3"))
            && !screen3.contains("[✓ Approve]"),
        "Clicking expanded ready header must collapse review card cleanly to single ▸ line:\n{screen3}"
    );
}

#[test]
fn v121_ack_compact_no_blank_rail_lines_and_decision_collapsible() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(
            U1,
            "[Project: callout-tight]\nCheck compact Ack and collapsible Decision",
        )
        .unwrap();
    store.claim(&router_ctx_turn("t-ct-1", "c1"), 8).unwrap();
    let s1_t = store
        .source(&router_ctx_turn("t-ct-1", "s1-t"), U1)
        .unwrap();
    let s1_a = store
        .source(&router_ctx_turn("t-ct-1", "s1-a"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Callout Task",
            "Goal",
            &json!([]),
            "callout-tight",
            &s1_t,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &s1_a, "Work")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-ct-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    // Multi-paragraph + bullet list Ack.
    store
        .reply_and_finish(
            &router_ctx_turn("t-ct-1", "ack1"),
            U1,
            "Ack paragraph one: 已将通过独立评审的 3 项标记为 Done。\n\nAck paragraph two: 另外 3 项已转回开发并行修复：\n\n- 修复项目 A\n- 修复项目 B",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    // Trigger a worker report so Router sends a multi-paragraph Decision (`question`).
    let r1 = store
        .add_report_with_waiting(
            "ws-ct-1",
            "wt-ct-1",
            "c-ct-1",
            "paused",
            "Need user confirmation",
            &json!({}),
            None,
            Some("coordinator"),
            &b1,
            true,
        )
        .unwrap();
    let r1_id = r1["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&r1_id, "Paused", Some(U1), Some(&tid1))
        .unwrap();
    store.claim(&router_ctx_turn("t-ct-2", "c2"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-ct-2", "q1"),
            &format!("report-{r1_id}"),
            "Decision paragraph one: 独立评审失败。\n\nDecision paragraph two: 你要我现在重新派一次独立复验吗？\n\n- 方案 A：重派复验\n- 方案 B：跳过复验",
            "question",
            Some(&tid1),
            Some(&r1_id),
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:callout-tight".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_doc.jump_to_top();
    let (_, lines0) = render_lines(&mut app, 140, 56);
    let screen0 = lines0.join("\n");
    let doc0 = results_doc_lines(&app);

    // 1. Default: Ack collapsed to single line (`▸ Router · Ack`), Decision expanded (`▾ ? Router · Decision`) with ZERO blank `┃` rows!
    assert!(
        screen0.contains("▸ Router · Ack")
            && !screen0.contains("Ack paragraph two")
            && !screen0.contains("[▸ more]")
            && screen0.contains("▾ ? Router · Decision")
            && screen0.contains("Decision paragraph one")
            && screen0.contains("Decision paragraph two")
            && screen0.contains("方案 A：重派复验"),
        "Default state must show single-line Ack and expanded compact Decision:\n{screen0}"
    );
    assert!(
        doc0.iter().all(|l| l.trim() != "┃"),
        "Expanded Decision must contain ZERO hollow blank `┃` separator lines:\n{screen0}"
    );

    // 2. Click Ack header -> expands with ZERO hollow blank `┃` lines and ZERO header preview duplication!
    let ack_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleAck(_))))
        .expect("Ack hit rect");
    click_at(&mut app, ack_rect.x + 2, ack_rect.y);
    let (_, lines1) = render_lines(&mut app, 140, 56);
    let screen1 = lines1.join("\n");
    let doc1 = results_doc_lines(&app);
    let ack_hdr = doc1
        .iter()
        .find(|l| l.contains("▾ Router · Ack"))
        .expect("Expanded Ack header");
    assert!(
        !ack_hdr.contains("Ack paragraph one")
            && !screen1.contains("[▾ less]")
            && screen1.contains("Ack paragraph one")
            && screen1.contains("Ack paragraph two")
            && screen1.contains("修复项目 A")
            && screen1.contains("修复项目 B"),
        "Expanded Ack must render compact paragraphs and list items without header duplication:\n{screen1}"
    );
    assert!(
        doc1.iter().all(|l| l.trim() != "┃"),
        "Expanded Ack and Decision must contain ZERO hollow blank `┃` lines:\n{screen1}"
    );

    // 3. Click Decision header -> collapses to single line `▸ ? Router · Decision`!
    let dec_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleDecision(_))
            )
        })
        .expect("Decision hit rect");
    click_at(&mut app, dec_rect.x + 2, dec_rect.y);
    let (_, lines2) = render_lines(&mut app, 140, 56);
    let screen2 = lines2.join("\n");
    assert!(
        screen2.contains("▸ ? Router · Decision")
            && screen2.contains("Decision paragraph one")
            && !screen2.contains("Decision paragraph two"),
        "Clicking Decision header must collapse it to single line `▸ ? Router · Decision`:\n{screen2}"
    );

    // 4. Click Decision header again -> expands back!
    let dec_rect2 = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleDecision(_))
            )
        })
        .expect("Collapsed Decision hit rect");
    click_at(&mut app, dec_rect2.x + 2, dec_rect2.y);
    let (_, lines3) = render_lines(&mut app, 140, 56);
    let screen3 = lines3.join("\n");
    assert!(
        screen3.contains("▾ ? Router · Decision") && screen3.contains("Decision paragraph two"),
        "Clicking collapsed Decision header must expand it back:\n{screen3}"
    );
}

#[test]
fn v121_ctrl_o_three_state_fold_cycle_and_trace_arrow() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(
            U1,
            "[Project: fold-cycle]\nVerify Ctrl+O 3-state fold cycle",
        )
        .unwrap();
    store.claim(&router_ctx_turn("t-fc-1", "c1"), 8).unwrap();
    let s1_t = store
        .source(&router_ctx_turn("t-fc-1", "s1-t"), U1)
        .unwrap();
    let s1_a = store
        .source(&router_ctx_turn("t-fc-1", "s1-a"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Fold Task",
            "Goal",
            &json!([]),
            "fold-cycle",
            &s1_t,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &s1_a, "Work")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-fc-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = store.claim_effect("owner").unwrap();
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-fc-1", "ack"),
            U1,
            "Ack line one.\n\nAck second detail paragraph.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();
    let rep = store
        .add_report_with_waiting(
            "ws-fc-1",
            "wt-fc-1",
            "c-fc-1",
            "paused",
            "Paused report headline",
            &json!({"checks": "all green"}),
            Some("Wait for confirmation"),
            Some("coordinator"),
            &b1,
            true,
        )
        .unwrap();
    let rep_id = rep["id"].as_str().unwrap().to_owned();
    store
        .enqueue_report(&rep_id, "Paused", Some(U1), Some(&tid1))
        .unwrap();
    store.claim(&router_ctx_turn("t-fc-2", "c2"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-fc-2", "q1"),
            &format!("report-{rep_id}"),
            "Decision headline.\n\nDecision second paragraph detail.",
            "question",
            Some(&tid1),
            Some(&rep_id),
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:fold-cycle".to_owned());
    refresh(&mut app, &db_path, Some(&client));

    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.flow_focus = FlowFocus::Results;
    app.results_doc.jump_to_top();
    let short1: String = aid1.chars().take(6).collect();

    // Default: `GroupsOpen` — Ack collapsed, Executor expanded, Report collapsed, Decision expanded.
    assert_eq!(app.results_fold_mode, ResultsFoldMode::GroupsOpen);
    let (_, g0_lines) = render_lines(&mut app, 140, 56);
    let g0 = g0_lines.join("\n");
    let g0_doc = results_doc_lines(&app);
    assert!(
        g0.contains("▸ Router · Ack")
            && g0_doc
                .iter()
                .any(|l| l.starts_with("▾ ") && l.contains(&format!("#{short1}")))
            && g0.contains("│ ▸")
            && g0.contains("▾ ? Router · Decision")
            && g0.contains("Trace ↗"),
        "GroupsOpen default mismatch:\n{g0}"
    );

    // Add a manual override (collapse Decision manually) to verify `Ctrl+O` clears all overrides.
    let dec_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleDecision(_))
            )
        })
        .expect("Decision rect");
    click_at(&mut app, dec_rect.x + 2, dec_rect.y);
    assert!(!app.decision_fold_overrides.is_empty());

    // 1st Ctrl+O: `GroupsOpen` -> `AllExpanded` (Ack, Executor, Report, Decision all expanded!).
    app.handle_event(key_mod(KeyCode::Char('o'), KeyModifiers::CONTROL));
    assert_eq!(app.results_fold_mode, ResultsFoldMode::AllExpanded);
    assert!(app.decision_fold_overrides.is_empty());
    let (_, all_lines) = render_lines(&mut app, 140, 60);
    let all_s = all_lines.join("\n");
    let all_doc = results_doc_lines(&app);
    assert!(
        all_s.contains("▾ Router · Ack")
            && all_s.contains("Ack second detail paragraph.")
            && all_doc
                .iter()
                .any(|l| l.starts_with("▾ ") && l.contains(&format!("#{short1}")))
            && all_s.contains("│ ▾")
            && all_s.contains("│   ▎ Waiting for")
            && all_s.contains("▾ ? Router · Decision")
            && all_s.contains("Decision second paragraph detail.")
            && all_s.contains("Trace ↗"),
        "AllExpanded mode must expand Ack, Executor, Report, and Decision:\n{all_s}"
    );

    // 2nd Ctrl+O: `AllExpanded` -> `Compact` (Ack, Executor, Report, Decision all collapsed to 1-line!).
    app.handle_event(key_mod(KeyCode::Char('o'), KeyModifiers::CONTROL));
    assert_eq!(app.results_fold_mode, ResultsFoldMode::Compact);
    let (_, cmp_lines) = render_lines(&mut app, 140, 56);
    let cmp_s = cmp_lines.join("\n");
    let cmp_doc = results_doc_lines(&app);
    assert!(
        cmp_s.contains("▸ Router · Ack")
            && !cmp_s.contains("Ack second detail paragraph.")
            && cmp_doc
                .iter()
                .any(|l| l.starts_with("▸ ") && l.contains(&format!("#{short1}")))
            && !cmp_s.contains("Paused report headline")
            && cmp_s.contains("▸ ? Router · Decision")
            && !cmp_s.contains("Decision second paragraph detail.")
            && cmp_s.contains("Trace ↗"),
        "Compact mode must collapse Ack, Executor, Report, and Decision:\n{cmp_s}"
    );

    // 3rd Ctrl+O: `Compact` -> `GroupsOpen`.
    app.handle_event(key_mod(KeyCode::Char('o'), KeyModifiers::CONTROL));
    assert_eq!(app.results_fold_mode, ResultsFoldMode::GroupsOpen);
    let (_, back_lines) = render_lines(&mut app, 140, 56);
    let back_s = back_lines.join("\n");
    let back_doc = results_doc_lines(&app);
    assert!(
        back_s.contains("▸ Router · Ack")
            && back_doc
                .iter()
                .any(|l| l.starts_with("▾ ") && l.contains(&format!("#{short1}")))
            && back_s.contains("│ ▸")
            && !back_s.contains("│   ▎ Waiting for")
            && back_s.contains("▾ ? Router · Decision")
            && back_s.contains("Decision second paragraph detail.")
            && back_s.contains("Trace ↗"),
        "Cycling back to GroupsOpen must restore default fold states:\n{back_s}"
    );

    // Keyboard Enter in FlowFocus::Results toggles the first visible fold control (Ack).
    app.handle_event(key(KeyCode::Enter));
    let (_, enter_lines) = render_lines(&mut app, 140, 56);
    let enter_s = enter_lines.join("\n");
    assert!(
        enter_s.contains("▾ Router · Ack") && enter_s.contains("Ack second detail paragraph."),
        "Pressing Enter in FlowFocus::Results must toggle the first visible fold control:\n{enter_s}"
    );
}

#[test]
fn v121_audit_h1_narrow_write_buttons_wrap_and_never_register_clipped_hits() {
    use minicore_ext_superagent::ui::layout::{DocViewport, RenderedDoc};
    use ratatui::buffer::Buffer;
    use ratatui::layout::Rect;
    use ratatui::text::Line;

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(U1, "[Project: h1-narrow]\nShip narrow approval test")
        .unwrap();
    store.claim(&router_ctx_turn("t-h1-1", "c1"), 8).unwrap();
    let s1_t = store
        .source(&router_ctx_turn("t-h1-1", "s1-t"), U1)
        .unwrap();
    let s1_a = store
        .source(&router_ctx_turn("t-h1-1", "s1-a"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "Narrow Review",
            "Verify narrow approve guard",
            &json!(["Checks green"]),
            "h1-narrow",
            &s1_t,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &s1_a, "Implement")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid1, "ws-h1-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = claim_effect_of_kind(&store, "owner", "send");
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let rep = store
        .add_report(
            "ws-h1-1",
            "wt-h1-1",
            "c-h1-1",
            "ready",
            "Ready deliverable for narrow screen check",
            &json!({"tests": "ok"}),
            None,
            &b1,
            true,
        )
        .unwrap();
    let rep_id = rep["id"].as_str().unwrap().to_owned();
    store
        .reply_and_finish(
            &router_ctx_turn("t-h1-1", "ack"),
            U1,
            "Dispatched task.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:h1-narrow".to_owned());
    app.narrow_detail_open = true;
    app.flow_focus = FlowFocus::Results;
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    refresh(&mut app, &db_path, Some(&client));

    // 1. Ultra-narrow RESULTS (< 19 cols): `[✓ Approve]` (11 cols) does not fit inside
    //    `width - 8` -> NEVER rendered truncated, ZERO ApproveTask hit targets, and clicking
    //    across the card rows NEVER enqueues `ApproveTask`!
    app.results_doc.jump_to_top();
    let (_, narrow_lines) = render_lines(&mut app, 20, 48);
    let narrow_screen = narrow_lines.join("\n");
    assert!(
        app.results_doc.area.width < 19,
        "Expected narrow RESULTS width < 19, got {}",
        app.results_doc.area.width
    );
    assert!(
        !narrow_screen.contains("[✓ Approve]")
            && app
                .hits
                .find_rect(|h| matches!(
                    h,
                    HitTarget::DetailAction(DetailActionKind::ApproveTask { .. })
                ))
                .is_none(),
        "RESULTS width < 19 must never draw or register clipped ApproveTask button:\n{narrow_screen}"
    );
    // Click every column in the visible RESULTS viewport -> zero ApproveTask dispatched!
    let area = app.results_doc.area;
    for y in area.y..area.bottom() {
        for x in (area.x..area.right()).step_by(3) {
            click_at(&mut app, x, y);
        }
    }
    let reqs = app.drain_requests();
    assert!(
        !reqs
            .iter()
            .any(|r| matches!(r, WorkerRequest::ApproveTask { .. })),
        "Clicking narrow RESULTS (<19 cols) must NEVER dispatch ApproveTask: {reqs:?}"
    );

    // Even narrower (< 18 cols): none of Approve/Rework/Cancel fit -> plain text slash hint shown!
    app.report_fold_overrides.clear();
    app.expanded_full_reports.clear();
    app.expanded_progress_reports.clear();
    app.executor_lane_overrides.clear();
    app.results_doc.jump_to_top();
    let (_, tiny_lines) = render_lines(&mut app, 18, 48);
    let tiny_doc = results_doc_lines(&app).join("\n");
    assert!(
        app.results_doc.area.width < 18
            && tiny_doc.contains("/approve")
            && app
                .hits
                .find_rect(|h| {
                    matches!(
                        h,
                        HitTarget::DetailAction(
                            DetailActionKind::ApproveTask { .. }
                                | DetailActionKind::ReworkTask { .. }
                                | DetailActionKind::CancelTask { .. }
                        )
                    )
                })
                .is_none(),
        "Ultra-narrow RESULTS (<18 cols) must replace write buttons with plain text hint:\n{tiny_doc}\n{}",
        tiny_lines.join("\n")
    );

    // 2. Critical narrow width (~25 terminal cols -> ~22 RESULTS cols): buttons wrap onto
    //    distinct rows and each complete button is accurately clickable!
    app.report_fold_overrides.clear();
    app.expanded_full_reports.clear();
    app.expanded_progress_reports.clear();
    app.executor_lane_overrides.clear();
    app.results_doc.jump_to_top();
    let (_, wrap_lines) = render_lines(&mut app, 25, 54);
    let wrap_screen = wrap_lines.join("\n");
    let appr_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ApproveTask {
                    report_id: Some(rid),
                    ..
                }) if rid == &rep_id
            )
        })
        .unwrap_or_else(|| {
            panic!("Wrapped [✓ Approve] hit rect missing at width 25:\n{wrap_screen}")
        });
    let rework_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ReworkTask { .. })
            )
        })
        .expect("Wrapped [↺ Rework] hit rect");
    let cancel_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::CancelTask { .. })
            )
        })
        .expect("Wrapped [✕ Cancel] hit rect");
    assert!(
        appr_rect.y < rework_rect.y && rework_rect.y < cancel_rect.y,
        "At ~22 RESULTS cols, Approve/Rework/Cancel must wrap onto distinct rows (got y={}, {}, {}):\n{wrap_screen}",
        appr_rect.y,
        rework_rect.y,
        cancel_rect.y
    );
    click_at(&mut app, appr_rect.x + 2, appr_rect.y);
    let reqs2 = app.drain_requests();
    assert!(
        reqs2.iter().any(|r| matches!(
            r,
            WorkerRequest::ApproveTask {
                report_id: Some(rid),
                ..
            } if rid == &rep_id
        )),
        "Clicking wrapped [✓ Approve] must dispatch exact ApproveTask: {reqs2:?}"
    );

    // 3. Defense-in-depth in `DocViewport::render`: a manually over-wide write action
    //    (`col_end > area.width`) is strictly refused from `HitMap`.
    let mut vp = DocViewport::default();
    let mut doc = RenderedDoc::default();
    doc.push_line(Line::from("[✓ Approve]"));
    doc.push_inline_action(
        0,
        0,
        11,
        DetailActionKind::ApproveTask {
            task_id: tid1,
            expected_revision: 1,
            report_id: Some(rep_id),
        },
    );
    vp.set_doc(doc, false);
    let mut buf = Buffer::empty(Rect::new(0, 0, 8, 2));
    let mut hits = minicore_ext_superagent::ui::HitMap::default();
    let theme = ThemeBundle::from_kind(ThemeKind::Dark, false);
    vp.render(
        &mut buf,
        Rect::new(0, 0, 8, 2),
        8,
        false,
        &theme,
        &mut hits,
        HitTarget::ResultsViewport,
    );
    assert!(
        hits.find_rect(|h| matches!(
            h,
            HitTarget::DetailAction(DetailActionKind::ApproveTask { .. })
        ))
        .is_none(),
        "DocViewport::render must refuse registering any clipped write action (`col_end > area.width`)"
    );
}

#[test]
fn v121_audit_m1_results_keyboard_focus_independent_and_no_mermaid_preemption() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(
            U1,
            "[Project: m1-kb]\nKeyboard navigation without Mermaid preemption",
        )
        .unwrap();
    store.claim(&router_ctx_turn("t-m1k-1", "c1"), 8).unwrap();
    let s1_t = store
        .source(&router_ctx_turn("t-m1k-1", "s1-t"), U1)
        .unwrap();
    let s1_a = store
        .source(&router_ctx_turn("t-m1k-1", "s1-a"), U1)
        .unwrap();
    let t1 = store
        .create_task(
            "KB Task",
            "Goal",
            &json!(["Done"]),
            "m1-kb",
            &s1_t,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &s1_a, "Work")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid1, "ws-m1k-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = claim_effect_of_kind(&store, "owner", "send");
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-m1k-1", "ack"),
            U1,
            "KB Ack line one.\n\nKB Ack hidden second paragraph.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    // Progress report (collapsed) + approvable ready report (expanded with write buttons!).
    let r_prog = store
        .add_report(
            "ws-m1k-1",
            "wt-m1k-1",
            "c-1",
            "progress",
            "KB progress summary",
            &json!({"step": "KB_EVIDENCE_DETAIL"}),
            Some("KB next step"),
            &b1,
            true,
        )
        .unwrap();
    let r_prog_id = r_prog["id"].as_str().unwrap().to_owned();
    let r_ready = store
        .add_report(
            "ws-m1k-1",
            "wt-m1k-2",
            "c-2",
            "ready",
            "KB ready deliverable",
            &json!({}),
            None,
            &b1,
            true,
        )
        .unwrap();
    let r_ready_id = r_ready["id"].as_str().unwrap().to_owned();

    // Decision (`question`) + Final Answer containing a Mermaid diagram on the SAME screen!
    store
        .enqueue_report(&r_prog_id, "Prog", Some(U1), Some(&tid1))
        .unwrap();
    store.claim(&router_ctx_turn("t-m1k-2", "c2"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-m1k-2", "q1"),
            &format!("report-{r_prog_id}"),
            "KB Decision line one.\n\nKB Decision hidden paragraph.",
            "question",
            Some(&tid1),
            Some(&r_prog_id),
            None,
        )
        .unwrap();

    store
        .enqueue_report(&r_ready_id, "Ready", Some(U1), Some(&tid1))
        .unwrap();
    store.claim(&router_ctx_turn("t-m1k-3", "c3"), 8).unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-m1k-3", "a3"),
            &format!("report-{r_ready_id}"),
            "Architecture diagram:\n\n```mermaid\ngraph TD\n  A[Router] --> B[Worker]\n```",
            "answer",
            Some(&tid1),
            Some(&r_ready_id),
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:m1-kb".to_owned());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.flow_focus = FlowFocus::Results;
    refresh(&mut app, &db_path, Some(&client));

    app.results_doc.jump_to_top();
    let _ = render_lines(&mut app, 140, 72);
    assert!(
        !app.results_doc.doc.mermaid_blocks.is_empty(),
        "Test fixture must render a visible Mermaid preview on the same screen"
    );

    // 1. Pressing Enter with Mermaid ALSO visible on screen must toggle Ack (first in doc order),
    //    NOT be preempted by Mermaid!
    app.handle_event(key(KeyCode::Enter));
    assert!(
        app.mermaid.is_none(),
        "Visible Mermaid preview must NOT preempt Enter on earlier fold controls"
    );
    let (_, ack_open_lines) = render_lines(&mut app, 140, 72);
    let ack_open = ack_open_lines.join("\n");
    assert!(
        ack_open.contains("▾ Router · Ack")
            && ack_open.contains("KB Ack hidden second paragraph.")
            && app.results_doc.doc.highlighted_row.is_some(),
        "Enter must expand Ack and highlight focused row:\n{ack_open}"
    );
    // Collapse Ack back via Space.
    app.handle_event(key(KeyCode::Char(' ')));
    let (_, ack_col_lines) = render_lines(&mut app, 140, 72);
    assert!(ack_col_lines.join("\n").contains("▸ Router · Ack"));

    // 2. Step with `]` to Executor -> toggle collapse & re-expand!
    app.handle_event(key(KeyCode::Char(']')));
    let _ = render_lines(&mut app, 140, 72);
    assert!(
        app.results_focused_action
            .as_deref()
            .is_some_and(|k| k.starts_with("exec:")),
        "First `]` after Ack must focus Executor lane, got {:?}",
        app.results_focused_action
    );
    app.handle_event(key(KeyCode::Enter));
    let _ = render_lines(&mut app, 140, 72);
    assert!(
        results_doc_lines(&app)
            .iter()
            .any(|l| l.starts_with("▸ ") && l.contains("KB Task")),
        "Enter on focused Executor must collapse it"
    );
    // Re-expand Executor so child reports become navigable.
    app.handle_event(key(KeyCode::Enter));
    let _ = render_lines(&mut app, 140, 72);

    // 3. Step with `]` to progress report -> expand it via Space!
    app.handle_event(key(KeyCode::Char(']')));
    let _ = render_lines(&mut app, 140, 72);
    assert!(
        app.results_focused_action
            .as_deref()
            .is_some_and(|k| k.starts_with("prog:")),
        "Next `]` must focus progress report, got {:?}",
        app.results_focused_action
    );
    app.handle_event(key(KeyCode::Char(' ')));
    let (_, prog_exp) = render_lines(&mut app, 140, 72);
    assert!(
        prog_exp.join("\n").contains("KB_EVIDENCE_DETAIL"),
        "Space on focused progress report must expand its card"
    );

    // 4. Keep stepping with `]` until Decision, collapse & expand; then step to Mermaid & open!
    let mut saw_decision = false;
    let mut saw_mermaid = false;
    for _ in 0..12 {
        app.handle_event(key(KeyCode::Char(']')));
        let _ = render_lines(&mut app, 140, 72);
        if app
            .results_focused_action
            .as_deref()
            .is_some_and(|k| k.starts_with("dec:"))
            && !saw_decision
        {
            saw_decision = true;
            app.handle_event(key(KeyCode::Enter));
            let (_, dec_col) = render_lines(&mut app, 140, 72);
            assert!(
                dec_col.join("\n").contains("▸ ? Router · Decision")
                    && !dec_col.join("\n").contains("KB Decision hidden paragraph."),
                "Enter on focused Decision must collapse it"
            );
            app.handle_event(key(KeyCode::Enter));
            let _ = render_lines(&mut app, 140, 72);
        } else if app
            .results_focused_action
            .as_deref()
            .is_some_and(|k| k.starts_with("mermaid:"))
        {
            saw_mermaid = true;
            app.handle_event(key(KeyCode::Enter));
            assert!(
                app.mermaid.is_some(),
                "Enter on focused Mermaid preview must open Mermaid overlay"
            );
            app.handle_event(key(KeyCode::Esc));
            assert!(app.mermaid.is_none());
            break;
        }
    }
    assert!(
        saw_decision && saw_mermaid,
        "Keyboard `]` must reach both Decision and Mermaid (saw_decision={saw_decision}, saw_mermaid={saw_mermaid})"
    );

    // Step backward with `[` and confirm ZERO write requests were ever emitted!
    let prev_focus = app.results_focused_action.clone();
    app.handle_event(key(KeyCode::Char('[')));
    assert_ne!(app.results_focused_action, prev_focus);
    let reqs = app.drain_requests();
    assert!(
        !reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::ApproveTask { .. } | WorkerRequest::CancelTarget { .. }
        )),
        "Keyboard focus/Enter/Space must NEVER emit write actions: {reqs:?}"
    );
}

#[test]
fn v121_audit_m2_stable_fold_keys_across_upgrade_promote_merge_and_direct_reorder() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));

    // Part A: Unselected background thread holding legacy thread-prefixed keys migrates
    // cleanly via `migrate_all_held_thread_ids()` when snapshot upgrades `req:bg-u1` -> `project:bg-proj`.
    app.all_chat_selected = true;
    app.selected_thread_id = None;
    app.ack_fold_overrides
        .insert("ack:req:bg-u1:1".to_owned(), true);
    app.executor_lane_overrides
        .insert("exec:req:bg-u1:1:assign-bg".to_owned(), false);
    app.decision_fold_overrides
        .insert("dec:req:bg-u1:1:dec-step".to_owned(), false);
    app.expanded_user_messages
        .insert("res-user:req:bg-u1:1".to_owned());

    let mut upgraded_thread =
        v12_test_thread("project:bg-proj", "bg-proj", Some("bg-proj"), "done");
    upgraded_thread.request_ids = vec!["bg-u1".to_owned()];
    let snap = DataSnapshot {
        loaded: true,
        ledger_ok: true,
        threads: vec![upgraded_thread],
        ..Default::default()
    };
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(snap)));

    assert_eq!(
        app.ack_fold_overrides.get("ack:project:bg-proj:1"),
        Some(&true)
    );
    assert_eq!(
        app.executor_lane_overrides
            .get("exec:project:bg-proj:1:assign-bg"),
        Some(&false)
    );
    assert_eq!(
        app.decision_fold_overrides
            .get("dec:project:bg-proj:1:dec-step"),
        Some(&false)
    );
    assert!(
        app.expanded_user_messages
            .contains("res-user:project:bg-proj:1")
    );

    // Part B: Promote-merge & Direct-Run insertion reorder (Run #1 of ad-hoc B becomes Run #3
    // inside existing project A, with a Direct Run inserted at Run #2) — zero state loss or cross-bleed!
    let make_run = |seq: usize, req_id: &str, tag: &str| -> WorkflowRunRow {
        let mut ack = v12_step(
            &format!("ack-{tag}"),
            StepStage::Route,
            "done",
            "Ack",
            &format!("Ack {tag} line 1.\n\nAck {tag} second paragraph."),
        );
        ack.is_ack = true;
        ack.target_ref = Some(format!("msg-ack-{tag}"));
        let mut exec = v12_step(
            &format!("exec-{tag}"),
            StepStage::Execute,
            "paused",
            "Worker",
            "paused",
        );
        exec.target_kind = "worker".to_owned();
        exec.parent_executor_id = Some(format!("assign-{tag}"));
        exec.executor_short_id = Some(format!("{tag}1111"));
        exec.executor_name = Some("sa-worker".to_owned());
        exec.task_title = Some(format!("Task {tag}"));
        let mut rep = v12_step(
            &format!("rep-{tag}"),
            StepStage::Report,
            "paused",
            "Paused",
            &format!("Report body {tag}"),
        );
        rep.target_ref = Some(format!("r-{tag}"));
        rep.parent_executor_id = Some(format!("assign-{tag}"));
        rep.executor_short_id = Some(format!("{tag}1111"));
        rep.executor_name = Some("sa-worker".to_owned());
        rep.to_label = Some("Router".to_owned());
        rep.semantic_kind = Some("paused".to_owned());
        let mut dec = v12_step(
            &format!("dec-{tag}"),
            StepStage::Deliver,
            "done",
            "Decision",
            &format!("Decision {tag} line 1.\n\nDecision {tag} second paragraph."),
        );
        dec.target_ref = Some(format!("msg-dec-{tag}"));
        dec.semantic_kind = Some("question".to_owned());
        WorkflowRunRow {
            run_seq: seq,
            request_id: req_id.to_owned(),
            user_seq: seq as i64,
            trigger_kind: "manual".to_owned(),
            trigger_label: format!("Run {tag}"),
            status: "paused".to_owned(),
            started_at: 1_700_000_010_000 + (seq as i64) * 10_000,
            finished_at: None,
            steps: vec![
                v12_step(
                    &format!("trig-{tag}"),
                    StepStage::Trigger,
                    "done",
                    "User",
                    &format!("Run {tag}"),
                ),
                ack,
                exec,
                rep,
                dec,
            ],
            rollup: WorkflowRunRollup {
                paused: 1,
                decision_needed: true,
                ..empty_rollup()
            },
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        }
    };

    // Start viewing Ad-hoc B (`run_seq = 1`, `request_id = "req-B"`).
    let thread_b = v12_test_thread("req:req-B", "Ad-hoc B", None, "paused");
    app.all_chat_selected = false;
    app.selected_thread_id = Some(thread_b.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.threads = vec![thread_b.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: thread_b,
        runs: vec![make_run(1, "req-B", "B")],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.results_doc.jump_to_top();
    let _ = render_lines(&mut app, 140, 56);

    // User manually toggles B's Ack open, B's Executor collapsed, B's Decision collapsed.
    let ack_b = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleAck(_))))
        .expect("B Ack rect");
    click_at(&mut app, ack_b.x + 2, ack_b.y);
    let _ = render_lines(&mut app, 140, 56);
    let exec_b = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleExecutorLane(_))
            )
        })
        .expect("B Executor rect");
    click_at(&mut app, exec_b.x + 2, exec_b.y);
    let _ = render_lines(&mut app, 140, 56);
    let dec_b = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleDecision(_))
            )
        })
        .expect("B Decision rect");
    click_at(&mut app, dec_b.x + 2, dec_b.y);

    // Now simulate `/promote` merging B into existing `project:existing` (A is Run #1,
    // Direct Run is inserted at Run #2, and B shifts to Run #3)!
    let thread_a = v12_test_thread("project:existing", "existing", Some("existing"), "paused");
    let dm_mid = WorkflowRunRow {
        run_seq: 2,
        request_id: "dm-mid-2".to_owned(),
        user_seq: 2,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct ping".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_025_000,
        finished_at: Some(1_700_000_026_000),
        steps: vec![v12_step(
            "trig-dm",
            StepStage::Trigger,
            "done",
            "User",
            "Direct ping",
        )],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    app.selected_thread_id = Some(thread_a.id.clone());
    app.snapshot.threads = vec![thread_a.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: thread_a,
        runs: vec![make_run(1, "req-A", "A"), dm_mid, make_run(3, "req-B", "B")],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.results_doc.jump_to_top();
    let _ = render_lines(&mut app, 140, 80);
    let merged_doc = results_doc_lines(&app);
    let merged = merged_doc.join("\n");

    // Run #1 (A) MUST keep untouched defaults (Ack collapsed, Executor open, Decision open) — zero bleed!
    assert!(
        !merged.contains("Ack A second paragraph.")
            && merged_doc
                .iter()
                .any(|l| l.starts_with("▾ ") && l.contains("#A1111"))
            && merged.contains("Report body A")
            && merged.contains("Decision A second paragraph."),
        "Run A (#1) must remain untouched after merging Run B:\n{merged}"
    );
    // Run #3 (B, promoted & shifted from #1 -> #3) MUST keep ALL 3 manual fold states!
    assert!(
        merged.contains("Ack B second paragraph.")
            && merged_doc
                .iter()
                .any(|l| l.starts_with("▸ ") && l.contains("#B1111"))
            && !merged.contains("Report body B")
            && !merged.contains("Decision B second paragraph."),
        "Run B (shifted from seq #1 to #3) must retain its exact Ack/Executor/Decision fold states:\n{merged}"
    );
}

#[test]
fn v121_audit_m3_lane_strict_chronological_order_helper_mix_and_standalone_legacy() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:m3-order", "m3-order", Some("m3-order"), "paused");
    let base = 1_700_000_000_000_i64;

    let mut exec_w = v12_step("exec-w", StepStage::Execute, "paused", "Worker", "paused");
    exec_w.target_kind = "worker".to_owned();
    exec_w.parent_executor_id = Some("assign-m3".to_owned());
    exec_w.executor_short_id = Some("aa3333".to_owned());
    exec_w.executor_name = Some("sa-worker".to_owned());
    exec_w.task_title = Some("Ordered Task".to_owned());

    let mut exec_h = v12_step("exec-h", StepStage::Execute, "paused", "Helper", "paused");
    exec_h.target_kind = "helper".to_owned();
    exec_h.target_ref = Some("helper-sess-1".to_owned());
    exec_h.parent_executor_id = Some("helper-sess-1".to_owned());
    exec_h.secondary_ref = Some("researcher".to_owned());
    exec_h.executor_short_id = Some("hh4444".to_owned());
    exec_h.executor_name = Some("Helper (researcher)".to_owned());

    let mut rep_a = v12_step(
        "rep-a",
        StepStage::Report,
        "progress",
        "Prog",
        "REPORT_A_1000",
    );
    rep_a.target_ref = Some("r-a".to_owned());
    rep_a.parent_executor_id = Some("assign-m3".to_owned());
    rep_a.to_label = Some("Router".to_owned());
    rep_a.semantic_kind = Some("progress".to_owned());
    rep_a.timestamp_ms = Some(base);

    let mut rep_b = v12_step(
        "rep-b",
        StepStage::Report,
        "progress",
        "Prog",
        "REPORT_B_1001",
    );
    rep_b.target_ref = Some("r-b".to_owned());
    rep_b.parent_executor_id = Some("assign-m3".to_owned());
    rep_b.to_label = Some("Router".to_owned());
    rep_b.semantic_kind = Some("progress".to_owned());
    rep_b.timestamp_ms = Some(base + 60_000);

    // Linked to Report A (`r-a`) but timestamped LATER (10:02) than Report B (10:01)!
    let mut legacy_a = v12_step(
        "leg-a",
        StepStage::Deliver,
        "done",
        "Update",
        "LINKED_LEGACY_A_1002",
    );
    legacy_a.target_ref = Some("msg-leg-a".to_owned());
    legacy_a.linked_report_id = Some("r-a".to_owned());
    legacy_a.semantic_kind = Some("legacy_progress".to_owned());
    legacy_a.timestamp_ms = Some(base + 120_000);

    // Two same-timestamp reports at 10:03 -> must preserve `orig_idx` tie-break order.
    let mut rep_c1 = v12_step(
        "rep-c1",
        StepStage::Report,
        "progress",
        "Prog",
        "SAME_TS_FIRST_1003",
    );
    rep_c1.target_ref = Some("r-c1".to_owned());
    rep_c1.parent_executor_id = Some("assign-m3".to_owned());
    rep_c1.to_label = Some("Router".to_owned());
    rep_c1.semantic_kind = Some("progress".to_owned());
    rep_c1.timestamp_ms = Some(base + 180_000);

    let mut rep_c2 = v12_step(
        "rep-c2",
        StepStage::Report,
        "paused",
        "Paused",
        "SAME_TS_SECOND_1003",
    );
    rep_c2.target_ref = Some("r-c2".to_owned());
    rep_c2.parent_executor_id = Some("assign-m3".to_owned());
    rep_c2.to_label = Some("Router".to_owned());
    rep_c2.semantic_kind = Some("paused".to_owned());
    rep_c2.timestamp_ms = Some(base + 180_000);

    // Standalone unlinked legacy update -> must render after Executors and before Final Answer.
    let mut standalone = v12_step(
        "leg-standalone",
        StepStage::Deliver,
        "done",
        "Update",
        "STANDALONE_UNLINKED_UPDATE",
    );
    standalone.target_ref = Some("msg-leg-standalone".to_owned());
    standalone.semantic_kind = Some("legacy_progress".to_owned());
    standalone.timestamp_ms = Some(base + 200_000);

    let mut answer = v12_step(
        "deliv-final",
        StepStage::Deliver,
        "done",
        "Answer",
        "FINAL_ANSWER_AFTER_STANDALONE",
    );
    answer.semantic_kind = Some("answer".to_owned());
    answer.timestamp_ms = Some(base + 240_000);

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m3-ord".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Check ordering".to_owned(),
        status: "paused".to_owned(),
        started_at: base,
        finished_at: None,
        steps: vec![
            v12_step(
                "trig-m3",
                StepStage::Trigger,
                "done",
                "User",
                "Check ordering",
            ),
            exec_w,
            exec_h,
            rep_a,
            rep_b,
            legacy_a,
            rep_c1,
            rep_c2,
            standalone,
            answer,
        ],
        rollup: WorkflowRunRollup {
            paused: 2,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.results_doc.jump_to_top();
    let _ = render_lines(&mut app, 140, 60);
    let doc = results_doc_lines(&app);
    let joined = doc.join("\n");

    let pos = |needle: &str| -> usize {
        doc.iter()
            .position(|l| l.contains(needle))
            .unwrap_or_else(|| panic!("Missing `{needle}` in:\n{joined}"))
    };
    let p_a = pos("REPORT_A_1000");
    let p_b = pos("REPORT_B_1001");
    let p_leg = pos("LINKED_LEGACY_A_1002");
    let p_c1 = pos("SAME_TS_FIRST_1003");
    let p_c2 = pos("SAME_TS_SECOND_1003");
    let p_helper = pos("#hh4444");
    let p_stand = pos("STANDALONE_UNLINKED_UPDATE");
    let p_ans = pos("FINAL_ANSWER_AFTER_STANDALONE");

    assert!(
        p_a < p_b
            && p_b < p_leg
            && p_leg < p_c1
            && p_c1 < p_c2
            && p_c2 < p_helper
            && p_helper < p_stand
            && p_stand < p_ans,
        "Strict chronological lane order + Helper + standalone + Final Answer violated (got {p_a},{p_b},{p_leg},{p_c1},{p_c2},{p_helper},{p_stand},{p_ans}):\n{joined}"
    );
}

#[test]
fn v121_audit_m4_lossless_narrow_fields_and_long_alert_wrap_and_copy() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(
            U1,
            "[Project: m4-wrap]\nCheck narrow wrap and long alert copy",
        )
        .unwrap();
    store.claim(&router_ctx_turn("t-m4w-1", "c1"), 8).unwrap();
    let src = |call: &str| store.source(&router_ctx_turn("t-m4w-1", call), U1).unwrap();

    // Worker 1: paused report with long evidence + next_step for 24-col narrow wrap check.
    let t1 = store
        .create_task(
            "Wrap Task",
            "Goal",
            &json!([]),
            "m4-wrap",
            &src("t1"),
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &src("a1"), "Work")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid1, "ws-m4w-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e2 = claim_effect_of_kind(&store, "owner", "send");
    let b1 = store
        .report_binding(&aid1, e2["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    store
        .finish_effect(e2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    // Worker 2: >220-char alert notice.
    let t2 = store
        .create_task(
            "Long Alert",
            "Goal",
            &json!([]),
            "m4-wrap",
            &src("t2"),
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &src("a2"), "Audit")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let e3 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid2, "ws-m4w-2", e3["id"].as_str(), Some("owner"))
        .unwrap();
    let e4 = claim_effect_of_kind(&store, "owner", "send");
    let host_mid2 = e4["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .finish_effect(e4["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    store
        .add_report_with_waiting(
            "ws-m4w-1",
            "wt-m4w-1",
            "c-1",
            "paused",
            "Paused narrow field check",
            &json!({"checks": "START_EV_MARKER middle verification tokens END_EV_MARKER"}),
            Some("START_NEXT_MARKER proceed carefully after verification END_NEXT_MARKER"),
            Some("external"),
            &b1,
            true,
        )
        .unwrap();

    // Worker 3: short error code alert (`summary == reason == "RATE_LIMITED"`).
    let t3 = store
        .create_task(
            "Short Code Alert",
            "Goal",
            &json!([]),
            "m4-wrap",
            &src("t3"),
            "in_progress",
        )
        .unwrap();
    let tid3 = t3["id"].as_str().unwrap().to_owned();
    let a3 = store
        .create_assignment(&tid3, "sa-worker", &src("a3"), "Quota check")
        .unwrap();
    let aid3 = a3["id"].as_str().unwrap().to_owned();
    let e5 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid3, "ws-m4w-3", e5["id"].as_str(), Some("owner"))
        .unwrap();
    let e6 = claim_effect_of_kind(&store, "owner", "send");
    let host_mid3 = e6["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .finish_effect(e6["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    // Worker 4: distinct `message` (summary) + `reason`.
    let t4 = store
        .create_task(
            "Distinct Alert",
            "Goal",
            &json!([]),
            "m4-wrap",
            &src("t4"),
            "in_progress",
        )
        .unwrap();
    let tid4 = t4["id"].as_str().unwrap().to_owned();
    let a4 = store
        .create_assignment(&tid4, "sa-worker", &src("a4"), "Upstream check")
        .unwrap();
    let aid4 = a4["id"].as_str().unwrap().to_owned();
    let e7 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid4, "ws-m4w-4", e7["id"].as_str(), Some("owner"))
        .unwrap();
    let e8 = claim_effect_of_kind(&store, "owner", "send");
    let host_mid4 = e8["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .finish_effect(e8["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    let long_reason = format!(
        "AlertUniqueMarker_A4 {} ALERT_TAIL_END_MARKER_Z9",
        "detailed diagnostic context segment ".repeat(7)
    );
    assert!(long_reason.len() > 220);
    let mut alert_body = store
        .worker_turn_alert_targets("ws-m4w-2", "wt-m4w-2", &[host_mid2], "failed")
        .unwrap()
        .pop()
        .expect("alert target");
    alert_body["session_id"] = "ws-m4w-2".into();
    alert_body["turn_id"] = "wt-m4w-2".into();
    alert_body["outcome"] = "failed".into();
    alert_body["reason"] = long_reason.into();

    let mut short_alert_body = store
        .worker_turn_alert_targets("ws-m4w-3", "wt-m4w-3", &[host_mid3], "failed")
        .unwrap()
        .pop()
        .expect("short alert target");
    short_alert_body["session_id"] = "ws-m4w-3".into();
    short_alert_body["turn_id"] = "wt-m4w-3".into();
    short_alert_body["outcome"] = "failed".into();
    short_alert_body["reason"] = "RATE_LIMITED".into();

    let mut distinct_alert_body = store
        .worker_turn_alert_targets("ws-m4w-4", "wt-m4w-4", &[host_mid4], "failed")
        .unwrap()
        .pop()
        .expect("distinct alert target");
    distinct_alert_body["session_id"] = "ws-m4w-4".into();
    distinct_alert_body["turn_id"] = "wt-m4w-4".into();
    distinct_alert_body["outcome"] = "failed".into();
    distinct_alert_body["message"] = "Distinct worker failure summary".into();
    distinct_alert_body["reason"] = "UPSTREAM_503".into();

    store
        .reply_and_finish(
            &router_ctx_turn("t-m4w-1", "ack"),
            U1,
            "Dispatched workers.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();
    store
        .enqueue_worker_alert(
            &format!("worker-alert-{aid2}-wt-m4w-2"),
            &alert_body.to_string(),
            Some(U1),
            Some(&tid2),
        )
        .unwrap();
    store
        .enqueue_worker_alert(
            &format!("worker-alert-{aid3}-wt-m4w-3"),
            &short_alert_body.to_string(),
            Some(U1),
            Some(&tid3),
        )
        .unwrap();
    store
        .enqueue_worker_alert(
            &format!("worker-alert-{aid4}-wt-m4w-4"),
            &distinct_alert_body.to_string(),
            Some(U1),
            Some(&tid4),
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:m4-wrap".to_owned());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_fold_mode = ResultsFoldMode::AllExpanded;
    app.narrow_detail_open = true;
    refresh(&mut app, &db_path, Some(&client));

    // 1. 24-col narrow RESULTS: both Evidence & Next step start/end markers survive losslessly!
    let _ = render_lines(&mut app, 26, 80);
    let narrow_lines = results_doc_lines(&app);
    let narrow_doc = narrow_lines.join("\n");
    let narrow_card_unwrapped: String = narrow_lines
        .iter()
        .filter_map(|l| l.strip_prefix("  │   ▎ "))
        .map(str::trim_end)
        .collect();
    assert!(
        narrow_card_unwrapped.contains("START_EV_MARKER")
            && narrow_card_unwrapped.contains("END_EV_MARKER")
            && narrow_card_unwrapped.contains("START_NEXT_MARKER")
            && narrow_card_unwrapped.contains("END_NEXT_MARKER"),
        "Narrow 24-col RESULTS must wrap Evidence & Next step losslessly without clipping (unwrapped={narrow_card_unwrapped:?}):\n{narrow_doc}"
    );

    // 2. Normal 136-col RESULTS: >220-char Alert wraps losslessly, `AlertUniqueMarker_A4` appears
    //    strictly ONCE, and drag-selection copies BOTH start and tail markers!
    let _ = render_lines(&mut app, 136, 70);
    let wide_lines = results_doc_lines(&app);
    let wide_doc = wide_lines.join("\n");
    assert_eq!(
        wide_doc.matches("AlertUniqueMarker_A4").count(),
        1,
        "Expanded long alert must display AlertUniqueMarker_A4 strictly ONCE (no truncated Summary dup):\n{wide_doc}"
    );
    assert!(
        wide_doc.contains("ALERT_TAIL_END_MARKER_Z9"),
        "Expanded >220-char alert must wrap losslessly to show tail marker:\n{wide_doc}"
    );
    let start_row = wide_lines
        .iter()
        .position(|l| l.contains("AlertUniqueMarker_A4"))
        .expect("Alert start row");
    let end_row = wide_lines
        .iter()
        .position(|l| l.contains("ALERT_TAIL_END_MARKER_Z9"))
        .expect("Alert end row");
    app.results_doc.selection_anchor = Some((start_row, 0));
    app.results_doc.selection_end = Some((end_row, 200));
    let copied = app
        .results_doc
        .selected_text()
        .expect("selected alert text");
    assert!(
        copied.contains("AlertUniqueMarker_A4")
            && copied.contains("ALERT_TAIL_END_MARKER_Z9")
            && !copied.contains('▎'),
        "Copied alert text must contain full wrapped alert without rails:\n{copied}"
    );

    // 3. Short error code Alert (`summary == reason == "RATE_LIMITED"`): must NOT vanish on expand,
    //    must appear strictly ONCE in `Reason: RATE_LIMITED`, and copy cleanly!
    assert_eq!(
        wide_doc.matches("RATE_LIMITED").count(),
        1,
        "Expanded short-code alert (`summary == reason`) must render RATE_LIMITED strictly ONCE:\n{wide_doc}"
    );
    assert!(
        wide_doc.contains("Reason: RATE_LIMITED"),
        "Expanded short-code alert must render `Reason: RATE_LIMITED`:\n{wide_doc}"
    );
    let rate_row = wide_lines
        .iter()
        .position(|l| l.contains("RATE_LIMITED"))
        .expect("RATE_LIMITED row");
    app.results_doc.selection_anchor = Some((rate_row, 0));
    app.results_doc.selection_end = Some((rate_row, 200));
    let copied_rate = app
        .results_doc
        .selected_text()
        .expect("selected short alert text");
    assert!(
        copied_rate.contains("RATE_LIMITED") && !copied_rate.contains('▎'),
        "Copied short alert text must contain RATE_LIMITED without rails:\n{copied_rate}"
    );

    // 4. Distinct `message` + `reason`: BOTH `Summary:` and `Reason:` render and copy cleanly!
    assert!(
        wide_doc.contains("Summary: Distinct worker failure summary")
            && wide_doc.contains("Reason: UPSTREAM_503"),
        "Expanded alert with distinct message & reason must display both Summary and Reason:\n{wide_doc}"
    );
    let dist_start = wide_lines
        .iter()
        .position(|l| l.contains("Distinct worker failure summary"))
        .expect("Distinct summary row");
    let dist_end = wide_lines
        .iter()
        .position(|l| l.contains("UPSTREAM_503"))
        .expect("Distinct reason row");
    app.results_doc.selection_anchor = Some((dist_start, 0));
    app.results_doc.selection_end = Some((dist_end, 200));
    let copied_dist = app
        .results_doc
        .selected_text()
        .expect("selected distinct alert text");
    assert!(
        copied_dist.contains("Distinct worker failure summary")
            && copied_dist.contains("UPSTREAM_503")
            && !copied_dist.contains('▎'),
        "Copied distinct alert text must preserve both summary and reason without rails:\n{copied_dist}"
    );
}

#[test]
fn v121_audit_m5_compact_markdown_preserves_code_block_blanks_display_and_copy() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:m5-code", "m5-code", Some("m5-code"), "paused");

    let ack_md = concat!(
        "Prose paragraph one.\n\n",
        "Prose paragraph two.\n\n",
        "```rust\n",
        "let alpha = 1;\n\n",
        "let beta = 2;\n",
        "```\n\n",
        "- List item with nested code:\n\n",
        "  ```sh\n",
        "  echo first_cmd\n\n",
        "  echo second_cmd\n",
        "  ```\n\n",
        "- ```sh\n",
        "  echo ulist_1\n\n",
        "  echo ulist_2\n",
        "  ```\n\n",
        "1. ```sh\n",
        "   echo olist_1\n\n",
        "   echo olist_2\n",
        "   ```\n\n",
        "> ```sh\n",
        "> echo quote_1\n",
        ">\n",
        "> echo quote_2\n",
        "> ```\n\n",
        "Trailing prose one.\n\n",
        "Trailing prose two."
    );
    let mut ack = v12_step("ack-m5", StepStage::Route, "done", "Ack", ack_md);
    ack.is_ack = true;
    ack.target_ref = Some("msg-ack-m5".to_owned());
    ack.detail_text = Some(ack_md.to_owned());

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m5".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Show code blocks".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: Some(1_700_000_011_000),
        steps: vec![
            v12_step(
                "trig-m5",
                StepStage::Trigger,
                "done",
                "User",
                "Show code blocks",
            ),
            ack,
        ],
        rollup: empty_rollup(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.results_fold_mode = ResultsFoldMode::AllExpanded;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.results_doc.jump_to_top();
    let _ = render_lines(&mut app, 140, 60);
    let doc = results_doc_lines(&app);
    let joined = doc.join("\n");

    // 1. Ordinary prose paragraphs have ZERO hollow blank `┃` lines between them!
    let p1 = doc
        .iter()
        .position(|l| l.contains("Prose paragraph one."))
        .expect("Prose paragraph one");
    let p2 = doc
        .iter()
        .position(|l| l.contains("Prose paragraph two."))
        .expect("Prose paragraph two");
    assert_eq!(
        p2,
        p1 + 1,
        "Prose paragraphs in compact Ack must stay tight with zero blank ┃ lines:\n{joined}"
    );

    // 2. Top-level fenced code block keeps visible blank line AND preserves `\n\n` in `selected_text()`.
    let r_alpha = doc
        .iter()
        .position(|l| l.contains("let alpha = 1;"))
        .expect("let alpha row");
    let r_beta = doc
        .iter()
        .position(|l| l.contains("let beta = 2;"))
        .expect("let beta row");
    assert!(
        r_beta >= r_alpha + 2,
        "Top-level fenced code block must preserve real blank line visually (alpha={r_alpha}, beta={r_beta}):\n{joined}"
    );
    app.results_doc.selection_anchor = Some((r_alpha, 0));
    app.results_doc.selection_end = Some((r_beta, 200));
    let copied_top = app.results_doc.selected_text().expect("copied top code");
    assert!(
        copied_top.contains("let alpha = 1;\n\nlet beta = 2;"),
        "Copied top-level code block must preserve blank line:\n{copied_top:?}"
    );

    // 3. List-indented fenced code block keeps visible blank line AND preserves `\n\n` in `selected_text()`.
    let r_first = doc
        .iter()
        .position(|l| l.contains("echo first_cmd"))
        .expect("echo first_cmd row");
    let r_second = doc
        .iter()
        .position(|l| l.contains("echo second_cmd"))
        .expect("echo second_cmd row");
    assert!(
        r_second >= r_first + 2,
        "List-indented fenced code block must preserve real blank line visually (first={r_first}, second={r_second}):\n{joined}"
    );
    app.results_doc.selection_anchor = Some((r_first, 0));
    app.results_doc.selection_end = Some((r_second, 200));
    let copied_nested = app.results_doc.selected_text().expect("copied nested code");
    let copied_nested_lines: Vec<&str> = copied_nested.lines().collect();
    assert!(
        copied_nested_lines.len() == 3
            && copied_nested_lines[0].trim() == "echo first_cmd"
            && copied_nested_lines[1].is_empty()
            && copied_nested_lines[2].trim() == "echo second_cmd",
        "Copied list-indented code block must preserve blank line:\n{copied_nested:?}"
    );

    // 4. Unordered list marker directly opening fence (`- ```sh`) keeps visible & copied blank line.
    let r_u1 = doc
        .iter()
        .position(|l| l.contains("echo ulist_1"))
        .expect("echo ulist_1 row");
    let r_u2 = doc
        .iter()
        .position(|l| l.contains("echo ulist_2"))
        .expect("echo ulist_2 row");
    assert!(
        r_u2 >= r_u1 + 2,
        "Unordered list direct-opened fence must preserve blank line visually (u1={r_u1}, u2={r_u2}):\n{joined}"
    );
    app.results_doc.selection_anchor = Some((r_u1, 0));
    app.results_doc.selection_end = Some((r_u2, 200));
    let copied_ulist = app.results_doc.selected_text().expect("copied ulist code");
    let copied_ulist_lines: Vec<&str> = copied_ulist.lines().collect();
    assert!(
        copied_ulist_lines.len() == 3
            && copied_ulist_lines[0].trim() == "echo ulist_1"
            && copied_ulist_lines[1].is_empty()
            && copied_ulist_lines[2].trim() == "echo ulist_2",
        "Copied `- ```sh` code block must preserve blank line:\n{copied_ulist:?}"
    );

    // 5. Ordered list marker directly opening fence (`1. ```sh`) keeps visible & copied blank line.
    let r_o1 = doc
        .iter()
        .position(|l| l.contains("echo olist_1"))
        .expect("echo olist_1 row");
    let r_o2 = doc
        .iter()
        .position(|l| l.contains("echo olist_2"))
        .expect("echo olist_2 row");
    assert!(
        r_o2 >= r_o1 + 2,
        "Ordered list direct-opened fence must preserve blank line visually (o1={r_o1}, o2={r_o2}):\n{joined}"
    );
    app.results_doc.selection_anchor = Some((r_o1, 0));
    app.results_doc.selection_end = Some((r_o2, 200));
    let copied_olist = app.results_doc.selected_text().expect("copied olist code");
    let copied_olist_lines: Vec<&str> = copied_olist.lines().collect();
    assert!(
        copied_olist_lines.len() == 3
            && copied_olist_lines[0].trim() == "echo olist_1"
            && copied_olist_lines[1].is_empty()
            && copied_olist_lines[2].trim() == "echo olist_2",
        "Copied `1. ```sh` code block must preserve blank line:\n{copied_olist:?}"
    );

    // 6. Blockquote container opening fence (`> ```sh`) keeps visible & copied blank line.
    let r_q1 = doc
        .iter()
        .position(|l| l.contains("echo quote_1"))
        .expect("echo quote_1 row");
    let r_q2 = doc
        .iter()
        .position(|l| l.contains("echo quote_2"))
        .expect("echo quote_2 row");
    assert!(
        r_q2 >= r_q1 + 2,
        "Blockquote fenced code block must preserve blank line visually (q1={r_q1}, q2={r_q2}):\n{joined}"
    );
    app.results_doc.selection_anchor = Some((r_q1, 0));
    app.results_doc.selection_end = Some((r_q2, 200));
    let copied_quote = app.results_doc.selected_text().expect("copied quote code");
    let copied_quote_lines: Vec<&str> = copied_quote.lines().collect();
    assert!(
        copied_quote_lines.len() == 3
            && copied_quote_lines[0].trim().ends_with("echo quote_1")
            && copied_quote_lines[1].is_empty()
            && copied_quote_lines[2].trim().ends_with("echo quote_2"),
        "Copied `> ```sh` code block must preserve blank line:\n{copied_quote:?}"
    );

    // 7. Trailing prose paragraphs AFTER all container code blocks close stay tightly packed!
    let tp1 = doc
        .iter()
        .position(|l| l.contains("Trailing prose one."))
        .expect("Trailing prose one");
    let tp2 = doc
        .iter()
        .position(|l| l.contains("Trailing prose two."))
        .expect("Trailing prose two");
    assert_eq!(
        tp2,
        tp1 + 1,
        "Trailing prose paragraphs after fenced code blocks must have zero blank ┃ lines:\n{joined}"
    );

    // Every bare `┃` line in the entire compact Ack must lie strictly inside a protected
    // fenced code block (zero hollow prose separator `┃` lines!).
    let bare_rail_rows: Vec<usize> = doc
        .iter()
        .enumerate()
        .filter_map(|(idx, l)| (l.trim() == "┃").then_some(idx))
        .collect();
    assert!(
        bare_rail_rows.iter().all(|&idx| {
            (r_first < idx && idx < r_second)
                || (r_u1 < idx && idx < r_u2)
                || (r_o1 < idx && idx < r_o2)
                || (r_q1 < idx && idx < r_q2)
                || (r_alpha < idx && idx < r_beta)
        }),
        "Compact Ack must contain zero hollow prose `┃` blank lines outside code blocks (bare rows={bare_rail_rows:?}):\n{joined}"
    );

    // 8. Early list-container termination (unclosed `- ```sh` followed by `- Second item...`)
    //    AND 4-space indented closing-fence literal inside a top-level fenced code block.
    let edge_ack_md = concat!(
        "- ```sh\n",
        "  echo unclosed_first\n",
        "- Second item paragraph one.\n\n",
        "  Second item paragraph two.\n\n",
        "```rust\n",
        "let lit_a = 1;\n",
        "    ```\n\n",
        "let lit_b = 2;\n",
        "```\n\n",
        "After literal fence one.\n\n",
        "After literal fence two."
    );
    let mut ack2 = v12_step("ack-m5-edge", StepStage::Route, "done", "Ack", edge_ack_md);
    ack2.is_ack = true;
    ack2.detail_text = Some(edge_ack_md.to_owned());
    let run2 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m5-edge".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Show edge container code blocks".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_020_000,
        finished_at: Some(1_700_000_021_000),
        steps: vec![
            v12_step(
                "trig-m5-edge",
                StepStage::Trigger,
                "done",
                "User",
                "Show edge container code blocks",
            ),
            ack2,
        ],
        rollup: WorkflowRunRollup::default(),
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let mut app2 = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread2 = v12_test_thread("project:m5-edge", "m5-edge", Some("m5-edge"), "done");
    app2.selected_thread_id = Some(thread2.id.clone());
    app2.results_fold_mode = ResultsFoldMode::AllExpanded;
    app2.process_pane_mode = ProcessPaneMode::Collapsed;
    app2.snapshot.loaded = true;
    app2.snapshot.ledger_ok = true;
    app2.snapshot.threads = vec![thread2.clone()];
    app2.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: thread2,
        runs: vec![run2],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app2.results_doc.jump_to_top();
    let _ = render_lines(&mut app2, 140, 80);
    let doc2 = results_doc_lines(&app2);
    let joined2 = doc2.join("\n");

    // 8a. Early list termination must close the fence so the 2nd list item's two paragraphs
    //     stay tightly packed AND copy losslessly without dropping any prose!
    let sp1 = doc2
        .iter()
        .position(|l| l.contains("Second item paragraph one."))
        .expect("Second item paragraph one row");
    let sp2 = doc2
        .iter()
        .position(|l| l.contains("Second item paragraph two."))
        .expect("Second item paragraph two row");
    assert_eq!(
        sp2,
        sp1 + 1,
        "Second list item after early-closed fence must have zero blank ┃ lines:\n{joined2}"
    );
    app2.results_doc.selection_anchor = Some((sp1, 0));
    app2.results_doc.selection_end = Some((sp2, 200));
    let copied_second_item = app2
        .results_doc
        .selected_text()
        .expect("copied second list item");
    assert!(
        copied_second_item.contains("Second item paragraph one.")
            && copied_second_item.contains("Second item paragraph two."),
        "Copying prose after early-ended list fence must lose ZERO text:\n{copied_second_item:?}"
    );

    // 8b. 4-space indented ``` literal inside top-level rust fence must NOT prematurely close
    //     the fence: literal line + following blank line must both render & copy intact.
    let r_lita = doc2
        .iter()
        .position(|l| l.contains("let lit_a = 1;"))
        .expect("lit_a row");
    let r_litb = doc2
        .iter()
        .position(|l| l.contains("let lit_b = 2;"))
        .expect("lit_b row");
    assert!(
        r_litb >= r_lita + 3,
        "4-space indented fence literal + real blank line must stay inside code block (a={r_lita}, b={r_litb}):\n{joined2}"
    );
    app2.results_doc.selection_anchor = Some((r_lita, 0));
    app2.results_doc.selection_end = Some((r_litb, 200));
    let copied_lit = app2
        .results_doc
        .selected_text()
        .expect("copied literal fence code");
    let lit_lines: Vec<&str> = copied_lit.lines().collect();
    assert!(
        lit_lines.len() == 4
            && lit_lines[0].trim() == "let lit_a = 1;"
            && lit_lines[1].contains("```")
            && lit_lines[2].is_empty()
            && lit_lines[3].trim() == "let lit_b = 2;",
        "Copied code with 4-space fence literal must keep literal + real blank line:\n{copied_lit:?}"
    );

    // 8c. Prose after the real closing ``` stays tightly packed and copyable.
    let ap1 = doc2
        .iter()
        .position(|l| l.contains("After literal fence one."))
        .expect("After literal fence one row");
    let ap2 = doc2
        .iter()
        .position(|l| l.contains("After literal fence two."))
        .expect("After literal fence two row");
    assert_eq!(
        ap2,
        ap1 + 1,
        "Prose after closed literal fence must stay tightly packed:\n{joined2}"
    );
    app2.results_doc.selection_anchor = Some((ap1, 0));
    app2.results_doc.selection_end = Some((ap2, 200));
    let copied_after = app2
        .results_doc
        .selected_text()
        .expect("copied trailing prose");
    assert!(
        copied_after.contains("After literal fence one.")
            && copied_after.contains("After literal fence two."),
        "Trailing prose after literal fence must copy losslessly:\n{copied_after:?}"
    );
}

#[test]
fn v121_audit_l1_l2_resolved_decision_done_collapse_first_click_matrix_scroll_preserve_and_preview_edges()
 {
    use minicore_ext_superagent::ui::flow::first_line_fold_preview;
    use minicore_ui_kit::wrap;

    // 1. L2 `first_line_fold_preview` boundary matrix (0/1/2-cell, CJK, leading blanks, single/multi-line).
    assert_eq!(first_line_fold_preview("A\nB", 0), "");
    assert_eq!(first_line_fold_preview("A\nB", 1), "…");
    assert_eq!(first_line_fold_preview("AB\nC", 2), "A…");
    assert_eq!(first_line_fold_preview("中文\n第二行", 2), "…");
    assert_eq!(first_line_fold_preview("中文\n第二行", 3), "中…");
    assert_eq!(first_line_fold_preview("*\u{FE0F}\nB", 2), "…");
    assert_eq!(first_line_fold_preview("👨‍👩‍👧‍👦\nB", 2), "…");
    assert_eq!(first_line_fold_preview("👨‍👩‍👧‍👦\nB", 3), "👨‍👩‍👧‍👦…");
    assert_eq!(
        first_line_fold_preview("\n\n  First line\nSecond line", 40),
        "First line…"
    );
    assert_eq!(
        first_line_fold_preview("Single line only", 40),
        "Single line only"
    );
    for sample in [
        "A\nB",
        "AB\nC",
        "中文\n第二行",
        "*\u{FE0F}\nB",
        "👨‍👩‍👧‍👦\nB",
        "Single",
        "*\u{FE0F}",
    ] {
        for max_cells in 0..=6 {
            let out = first_line_fold_preview(sample, max_cells);
            assert!(
                wrap::width(&out) <= max_cells,
                "first_line_fold_preview({sample:?}, {max_cells}) exceeded budget: {out:?} (w={})",
                wrap::width(&out)
            );
        }
    }

    // 2. L1: Historical `done` Run #1 with a resolved earlier `question` (`rollup.decision_needed == false`)
    //    must still collapse its Executor (`▸`) by default in `GroupsOpen`!
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:l1-mat", "l1-mat", Some("l1-mat"), "paused");

    let mut exec1 = v12_step("exec-1", StepStage::Execute, "done", "Worker", "done");
    exec1.target_kind = "worker".to_owned();
    exec1.parent_executor_id = Some("assign-1".to_owned());
    exec1.executor_short_id = Some("d11111".to_owned());
    exec1.executor_name = Some("sa-worker".to_owned());
    exec1.task_title = Some("Resolved Done Task".to_owned());
    let mut rep1 = v12_step(
        "rep-1",
        StepStage::Report,
        "ready",
        "Ready",
        "DONE_RUN1_BODY",
    );
    rep1.target_ref = Some("r-1".to_owned());
    rep1.parent_executor_id = Some("assign-1".to_owned());
    rep1.to_label = Some("Router".to_owned());
    rep1.semantic_kind = Some("ready".to_owned());
    let mut old_q = v12_step(
        "dec-old-1",
        StepStage::Deliver,
        "done",
        "Question",
        "Old question already answered",
    );
    old_q.target_ref = Some("msg-old-q".to_owned());
    old_q.semantic_kind = Some("question".to_owned());
    let mut ans1 = v12_step(
        "ans-1",
        StepStage::Deliver,
        "done",
        "Answer",
        "Settled answer 1.",
    );
    ans1.semantic_kind = Some("answer".to_owned());
    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-l1-1".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Line 1\nLine 2\nLine 3\nLine 4\nLine 5\nLine 6".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: Some(1_700_000_020_000),
        steps: vec![
            v12_step(
                "t-1",
                StepStage::Trigger,
                "done",
                "User",
                "Line 1\nLine 2\nLine 3\nLine 4\nLine 5\nLine 6",
            ),
            exec1,
            rep1,
            old_q,
            ans1,
        ],
        rollup: WorkflowRunRollup {
            done: 1,
            decision_needed: false,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Run #2: active/paused run with Ack + Executor(Report + Alert) + Decision for first-click matrix.
    let mut ack2 = v12_step(
        "ack-2",
        StepStage::Route,
        "done",
        "Ack",
        "Ack2 L1\n\nAck2 L2",
    );
    ack2.is_ack = true;
    ack2.target_ref = Some("msg-ack-2".to_owned());
    let mut exec2 = v12_step("exec-2", StepStage::Execute, "paused", "Worker", "paused");
    exec2.target_kind = "worker".to_owned();
    exec2.parent_executor_id = Some("assign-2".to_owned());
    exec2.executor_short_id = Some("p22222".to_owned());
    exec2.executor_name = Some("sa-worker".to_owned());
    exec2.task_title = Some("Current Task".to_owned());
    let mut rep2 = v12_step(
        "rep-2",
        StepStage::Report,
        "paused",
        "Paused",
        "REP2_BODY_L1\nREP2_BODY_L2",
    );
    rep2.target_ref = Some("r-2".to_owned());
    rep2.parent_executor_id = Some("assign-2".to_owned());
    rep2.to_label = Some("Router".to_owned());
    rep2.semantic_kind = Some("paused".to_owned());
    let mut alert2 = v12_step("alert-2", StepStage::Report, "alert", "Alert", "ALERT2_MSG");
    alert2.parent_executor_id = Some("assign-2".to_owned());
    alert2.to_label = Some("Router".to_owned());
    alert2.semantic_kind = Some("alert".to_owned());
    alert2.detail_text = Some(json!({"outcome": "failed", "notice": "ALERT2_MSG"}).to_string());
    let mut dec2 = v12_step(
        "dec-2",
        StepStage::Deliver,
        "done",
        "Decision",
        "Dec2 L1\n\nDec2 L2",
    );
    dec2.target_ref = Some("msg-dec-2".to_owned());
    dec2.semantic_kind = Some("question".to_owned());
    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-l1-2".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run 2".to_owned(),
        status: "paused".to_owned(),
        started_at: 1_700_000_030_000,
        finished_at: None,
        steps: vec![
            v12_step("t-2", StepStage::Trigger, "done", "User", "Run 2"),
            ack2,
            exec2,
            rep2,
            alert2,
            dec2,
        ],
        rollup: WorkflowRunRollup {
            paused: 1,
            decision_needed: true,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run1, run2],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    app.results_doc.jump_to_top();
    let _ = render_lines(&mut app, 140, 60);
    let doc = results_doc_lines(&app);
    assert!(
        doc.iter()
            .any(|l| l.starts_with("▸ ") && l.contains("#d11111"))
            && !doc.join("\n").contains("DONE_RUN1_BODY"),
        "L1: Historical done Run #1 with resolved question must default Executor collapsed (▸):\n{}",
        doc.join("\n")
    );

    // 3. First-click flip matrix across ALL 3 fold modes (`GroupsOpen`, `AllExpanded`, `Compact`).
    for mode in [
        ResultsFoldMode::GroupsOpen,
        ResultsFoldMode::AllExpanded,
        ResultsFoldMode::Compact,
    ] {
        app.results_fold_mode = mode;
        app.ack_fold_overrides.clear();
        app.executor_lane_overrides.clear();
        app.decision_fold_overrides.clear();
        app.report_fold_overrides.clear();
        app.expanded_acks.clear();
        app.expanded_full_reports.clear();
        app.expanded_progress_reports.clear();
        app.results_doc.jump_to_top();
        let _ = render_lines(&mut app, 140, 64);

        // Ack first-click flips state immediately.
        let before_ack = app.is_ack_expanded("ack:req-l1-2");
        let ack_r = app
            .hits
            .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleAck(k)) if k == "ack:req-l1-2"))
            .expect("Ack2 rect");
        click_at(&mut app, ack_r.x + 2, ack_r.y);
        assert_eq!(
            app.is_ack_expanded("ack:req-l1-2"),
            !before_ack,
            "Ack first-click failed in {mode:?}"
        );

        // Decision first-click flips state immediately.
        let _ = render_lines(&mut app, 140, 64);
        let before_dec = app.is_decision_expanded("dec:msg-dec-2");
        let dec_r = app
            .hits
            .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleDecision(k)) if k == "dec:msg-dec-2"))
            .expect("Dec2 rect");
        click_at(&mut app, dec_r.x + 2, dec_r.y);
        assert_eq!(
            app.is_decision_expanded("dec:msg-dec-2"),
            !before_dec,
            "Decision first-click failed in {mode:?}"
        );

        // Executor first-click flips state immediately.
        let _ = render_lines(&mut app, 140, 64);
        let exec_key = "exec:req-l1-2:assign-2";
        let before_exec = app.is_executor_lane_expanded(exec_key, true);
        let exec_r = app
            .hits
            .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleExecutorLane(k)) if k == exec_key))
            .expect("Exec2 rect");
        click_at(&mut app, exec_r.x + 2, exec_r.y);
        assert_eq!(
            app.is_executor_lane_expanded(exec_key, true),
            !before_exec,
            "Executor first-click failed in {mode:?}"
        );

        // Ensure Executor is open, then verify Report & Alert each flip on first click!
        if !app.is_executor_lane_expanded(exec_key, true) {
            let _ = render_lines(&mut app, 140, 64);
            let exec_r2 = app
                .hits
                .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleExecutorLane(k)) if k == exec_key))
                .expect("Exec2 reopen rect");
            click_at(&mut app, exec_r2.x + 2, exec_r2.y);
        }
        let _ = render_lines(&mut app, 140, 64);
        let before_rep = app.is_report_item_expanded("rep:r-2", false);
        let rep_r = app
            .hits
            .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleReportProgress(k)) if k == "rep:r-2"))
            .expect("Rep2 rect");
        click_at(&mut app, rep_r.x + 2, rep_r.y);
        assert_eq!(
            app.is_report_item_expanded("rep:r-2", false),
            !before_rep,
            "Report first-click failed in {mode:?}"
        );

        let _ = render_lines(&mut app, 140, 64);
        let before_alert = app.is_report_item_expanded("rep-step:alert-2", false);
        let alert_r = app
            .hits
            .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleReportProgress(k)) if k == "rep-step:alert-2"))
            .expect("Alert2 rect");
        click_at(&mut app, alert_r.x + 2, alert_r.y);
        assert_eq!(
            app.is_report_item_expanded("rep-step:alert-2", false),
            !before_alert,
            "Alert first-click failed in {mode:?}"
        );
    }

    // 4. Non-zero `scroll_top` preservation: clicking a fold control at scroll_top > 0 stays anchored!
    app.results_fold_mode = ResultsFoldMode::GroupsOpen;
    app.ack_fold_overrides.clear();
    app.executor_lane_overrides.clear();
    app.decision_fold_overrides.clear();
    app.report_fold_overrides.clear();
    let _ = render_lines(&mut app, 140, 22);
    let fold_row = app
        .results_doc
        .doc
        .inline_actions
        .iter()
        .filter(|a| {
            matches!(
                a.action,
                DetailActionKind::ToggleAck(_)
                    | DetailActionKind::ToggleExecutorLane(_)
                    | DetailActionKind::ToggleDecision(_)
                    | DetailActionKind::ToggleReportProgress(_)
            )
        })
        .map(|a| a.row)
        .find(|&r| r >= 4)
        .expect("Fold control below row 4");
    let target_scroll = fold_row.saturating_sub(1).min(app.results_doc.max_scroll());
    assert!(
        target_scroll >= 4,
        "Expected non-zero scroll_top >= 4 (got {target_scroll}, fold_row={fold_row}, max_scroll={})",
        app.results_doc.max_scroll()
    );
    app.results_doc.following = false;
    app.results_doc.scroll_top = target_scroll;
    let _ = render_lines(&mut app, 140, 22);
    assert_eq!(app.results_doc.scroll_top, target_scroll);
    let visible_fold = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(
                    DetailActionKind::ToggleAck(_)
                        | DetailActionKind::ToggleExecutorLane(_)
                        | DetailActionKind::ToggleDecision(_)
                        | DetailActionKind::ToggleReportProgress(_)
                )
            )
        })
        .expect("Visible fold control at non-zero scroll_top");
    click_at(&mut app, visible_fold.x + 2, visible_fold.y);
    let _ = render_lines(&mut app, 140, 22);
    assert_eq!(
        app.results_doc.scroll_top, target_scroll,
        "Toggling fold control at non-zero scroll_top must preserve scroll position"
    );
}

#[test]
fn v121_audit_m2_same_turn_dual_requests_have_distinct_ack_keys_and_keyboard_nav() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(
            U1,
            "[Project: dual-ack]\nFirst request claimed in shared turn",
        )
        .unwrap();
    store
        .submit(
            U2,
            "[Project: dual-ack]\nSecond request claimed in shared turn",
        )
        .unwrap();

    // One Router Turn claims BOTH U1 and U2 in a single batch (`claim_turn == "t-dual-1"`),
    // dispatches a Worker for each request, and sends an async Ack for each.
    store
        .claim(&router_ctx_turn("t-dual-1", "claim-batch"), 8)
        .unwrap();
    let src_u = |call: &str, msg: &str| {
        store
            .source(&router_ctx_turn("t-dual-1", call), msg)
            .unwrap()
    };
    let t1 = store
        .create_task(
            "Dual Task One",
            "Goal 1",
            &json!([]),
            "dual-ack",
            &src_u("t1", U1),
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &src_u("a1", U1), "Work 1")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let c1 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid1, "ws-dual-1", c1["id"].as_str(), Some("owner"))
        .unwrap();
    let s1 = claim_effect_of_kind(&store, "owner", "send");
    store
        .finish_effect(s1["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    let t2 = store
        .create_task(
            "Dual Task Two",
            "Goal 2",
            &json!([]),
            "dual-ack",
            &src_u("t2", U2),
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &src_u("a2", U2), "Work 2")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let c2 = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid2, "ws-dual-2", c2["id"].as_str(), Some("owner"))
        .unwrap();
    let s2 = claim_effect_of_kind(&store, "owner", "send");
    store
        .finish_effect(s2["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();

    store
        .reply_and_finish(
            &router_ctx_turn("t-dual-1", "ack-u1"),
            U1,
            "Ack U1 headline.\n\nAck U1 hidden second paragraph.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-dual-1", "ack-u2"),
            U2,
            "Ack U2 headline.\n\nAck U2 hidden second paragraph.",
            "ack",
            Some(&tid2),
            None,
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:dual-ack".to_owned());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    refresh(&mut app, &db_path, Some(&client));

    // Confirm the real Store indeed produced two Runs whose Route Ack steps share `target_ref == "t-dual-1"`.
    let detail = app
        .snapshot
        .selected_thread_detail
        .as_ref()
        .expect("selected thread detail");
    assert_eq!(detail.runs.len(), 2, "Expected 2 runs in project:dual-ack");
    let route_targets: Vec<Option<&str>> = detail
        .runs
        .iter()
        .map(|r| {
            r.steps
                .iter()
                .find(|s| s.stage == StepStage::Route && s.is_ack)
                .and_then(|s| s.target_ref.as_deref())
        })
        .collect();
    assert_eq!(
        route_targets,
        vec![Some("t-dual-1"), Some("t-dual-1")],
        "Both Runs must share the same claim_turn target_ref from real Store"
    );

    app.results_doc.jump_to_top();
    let _ = render_lines(&mut app, 140, 64);

    // 1. Both Ack controls must receive distinct fold keys (`ack:{run_key}`).
    let ack_keys: Vec<String> = app
        .results_doc
        .doc
        .inline_actions
        .iter()
        .filter_map(|a| match &a.action {
            DetailActionKind::ToggleAck(k) => Some(k.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        ack_keys.len(),
        2,
        "Expected 2 ToggleAck controls, got: {ack_keys:?}"
    );
    assert_ne!(
        ack_keys[0], ack_keys[1],
        "Same-turn dual-request Runs must NOT collide on Ack fold key: {ack_keys:?}"
    );

    // 2. Clicking Run #1 Ack must expand ONLY Run #1 Ack (leaving Run #2 Ack collapsed!).
    let ack1_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleAck(k)) if *k == ack_keys[0]))
        .expect("Ack1 rect");
    click_at(&mut app, ack1_rect.x + 2, ack1_rect.y);
    let _ = render_lines(&mut app, 140, 64);
    let after_click = results_doc_lines(&app).join("\n");
    assert!(
        after_click.contains("Ack U1 hidden second paragraph.")
            && !after_click.contains("Ack U2 hidden second paragraph."),
        "Expanding U1 Ack must NEVER flip U2 Ack:\n{after_click}"
    );

    // 3. Keyboard `]` navigation in FlowFocus::Results walks ALL safe actions monotonically
    //    from U1 Ack -> U1 Trace -> U2 Ack -> U2 Trace with zero loop-back on U2 Ack!
    app.flow_focus = FlowFocus::Results;
    app.results_focused_action = None;
    let expected_keys: Vec<String> = app
        .results_doc
        .safe_actions_in_doc_order()
        .into_iter()
        .map(|(_, k, _)| k)
        .collect();
    assert!(
        expected_keys.len() >= 4,
        "Expected at least 4 safe actions (2 Acks + 2 Traces), got: {expected_keys:?}"
    );
    let mut visited = Vec::with_capacity(expected_keys.len());
    for _ in 0..expected_keys.len() {
        app.handle_event(key(KeyCode::Char(']')));
        let _ = render_lines(&mut app, 140, 64);
        visited.push(
            app.results_focused_action
                .clone()
                .expect("focused safe action after `]`"),
        );
    }
    assert_eq!(
        visited, expected_keys,
        "Keyboard `]` must step monotonically across U1 Ack -> U1 Trace -> U2 Ack -> U2 Trace without looping back"
    );
}

// ============================================================================
// V12.2 UI/UX & Performance Regression Tests
// ============================================================================

#[test]
fn v122_rendered_doc_cache_hits_on_pure_scroll_and_invalidates_on_fold_width_snapshot() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread(
        "project:v122-cache",
        "v122-cache",
        Some("v122-cache"),
        "done",
    );
    let mut runs = Vec::new();
    for seq in 1..=18usize {
        let ts = 1_700_000_000_000i64 + (seq as i64) * 60_000;
        let trig = v12_step(
            &format!("run-{seq}-trig"),
            StepStage::Trigger,
            "done",
            &format!("User request #{seq}"),
            &format!("Please compute milestone #{seq} with details"),
        );
        let mut ack = v12_step(
            &format!("run-{seq}-ack"),
            StepStage::Route,
            "done",
            "Ack",
            &format!("Ack #{seq} line 1\n\nAck #{seq} hidden paragraph."),
        );
        ack.is_ack = true;
        let deliv = v12_step(
            &format!("run-{seq}-deliv"),
            StepStage::Deliver,
            "done",
            "Deliver",
            &format!("Deliverable #{seq} line one.\n\nDeliverable #{seq} line two with details."),
        );
        runs.push(WorkflowRunRow {
            run_seq: seq,
            request_id: format!("req-{seq:03}"),
            user_seq: seq as i64,
            trigger_kind: "manual".to_owned(),
            trigger_label: format!("Milestone #{seq}"),
            status: "done".to_owned(),
            started_at: ts,
            finished_at: Some(ts + 3_000),
            steps: vec![trig, ack, deliv],
            rollup: WorkflowRunRollup {
                done: 1,
                ..empty_rollup()
            },
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        });
    }

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs,
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        triggers: Vec::new(),
        memories: Vec::new(),
    }));

    // 1. First frame builds RESULTS and PROCESS once and populates both caches.
    let _ = render_lines(&mut app, 140, 42);
    assert_eq!(app.results_doc_rebuilds, 1);
    assert_eq!(app.process_doc_rebuilds, 1);
    assert!(app.has_results_doc_cache());
    assert!(app.has_process_doc_cache());
    assert!(
        app.results_doc.max_scroll() > 10,
        "RESULTS doc must overflow viewport for scroll test (max_scroll={})",
        app.results_doc.max_scroll()
    );
    assert!(
        app.process_doc.max_scroll() > 5,
        "PROCESS doc must overflow viewport for scroll test (max_scroll={})",
        app.process_doc.max_scroll()
    );

    // 2. Pure scrolling in RESULTS (Home / PageDown / Down / PageUp / Up) = ZERO rebuilds,
    //    and visible inline action hit targets remain registered accurately!
    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Home));
    let _ = render_lines(&mut app, 140, 42);
    assert_eq!(app.results_doc.scroll_top, 0);
    app.handle_event(key(KeyCode::PageDown));
    let _ = render_lines(&mut app, 140, 42);
    let after_pgdn = app.results_doc.scroll_top;
    assert!(after_pgdn > 0, "PageDown must advance RESULTS scroll_top");
    app.handle_event(key(KeyCode::Down));
    let _ = render_lines(&mut app, 140, 42);
    assert_eq!(app.results_doc.scroll_top, after_pgdn + 1);
    app.handle_event(key(KeyCode::Up));
    let _ = render_lines(&mut app, 140, 42);
    assert_eq!(app.results_doc.scroll_top, after_pgdn);
    app.handle_event(key(KeyCode::PageUp));
    let _ = render_lines(&mut app, 140, 42);
    assert_eq!(
        app.results_doc_rebuilds, 1,
        "Pure RESULTS scrolling must achieve 100% cache hit (zero rebuilds)"
    );
    assert_eq!(
        app.process_doc_rebuilds, 1,
        "Pure RESULTS scrolling must not rebuild PROCESS"
    );
    assert!(
        app.hits
            .find_rect(|h| matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::JumpToRunTrace(_))
            ))
            .is_some(),
        "Cached RESULTS render must still register clickable inline action hit rects"
    );

    // 3. Pure scrolling & cursor navigation in PROCESS = ZERO rebuilds!
    app.flow_focus = FlowFocus::Process;
    app.handle_event(key(KeyCode::PageDown));
    let _ = render_lines(&mut app, 140, 42);
    app.handle_event(key(KeyCode::Down));
    let _ = render_lines(&mut app, 140, 42);
    app.handle_event(key(KeyCode::Up));
    let _ = render_lines(&mut app, 140, 42);
    app.handle_event(key(KeyCode::PageUp));
    let _ = render_lines(&mut app, 140, 42);
    assert_eq!(
        app.results_doc_rebuilds, 1,
        "Pure PROCESS scrolling must not rebuild RESULTS"
    );
    assert_eq!(
        app.process_doc_rebuilds, 1,
        "Pure PROCESS scrolling/navigation must achieve 100% cache hit (zero rebuilds)"
    );

    // 4. Ctrl+O fold mode cycle invalidates ONLY RESULTS (leaving PROCESS cache intact!).
    app.flow_focus = FlowFocus::Results;
    let prev_results_fold_rev = app.results_fold_rev;
    let prev_process_fold_rev = app.process_fold_rev;
    app.handle_event(key_mod(KeyCode::Char('o'), KeyModifiers::CONTROL));
    let _ = render_lines(&mut app, 140, 42);
    assert!(app.results_fold_rev > prev_results_fold_rev);
    assert_eq!(app.process_fold_rev, prev_process_fold_rev);
    assert_eq!(
        app.results_doc_rebuilds, 2,
        "Ctrl+O fold cycle must invalidate RESULTS cache"
    );
    assert_eq!(
        app.process_doc_rebuilds, 1,
        "Ctrl+O RESULTS fold cycle must NOT invalidate PROCESS cache"
    );

    // 5. Viewport width change invalidates BOTH RESULTS and PROCESS caches.
    let _ = render_lines(&mut app, 120, 42);
    assert_eq!(
        app.results_doc_rebuilds, 3,
        "Width change must invalidate RESULTS cache"
    );
    assert_eq!(
        app.process_doc_rebuilds, 2,
        "Width change must invalidate PROCESS cache"
    );

    // 6. Snapshot revision increment invalidates BOTH RESULTS and PROCESS caches.
    app.snapshot.snapshot_rev += 1;
    let _ = render_lines(&mut app, 120, 42);
    assert_eq!(
        app.results_doc_rebuilds, 4,
        "snapshot_rev bump must invalidate RESULTS cache"
    );
    assert_eq!(
        app.process_doc_rebuilds, 3,
        "snapshot_rev bump must invalidate PROCESS cache"
    );

    // 7. Collapsing PROCESS releases PROCESS cache memory immediately.
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    let _ = render_lines(&mut app, 120, 42);
    assert!(
        !app.has_process_doc_cache() && app.process_doc.doc.lines.is_empty(),
        "Collapsing PROCESS must release process_doc cache"
    );

    // 8. Switching away to Chat · All Messages releases remaining thread doc cache.
    app.select_all_chat(false);
    assert!(
        !app.has_results_doc_cache() && app.results_doc.doc.lines.is_empty(),
        "Switching away from a thread must release results_doc cache"
    );
}

#[test]
fn v122_cancelled_task_renders_cancelled_not_failed() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    // Run #1: Pure cancelled single Worker task.
    store
        .submit(U1, "Start cancellable job on proj-cancel")
        .unwrap();
    store.claim(&router_ctx_turn("t-c1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-c1", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Cancelled solo task",
            "Goal 1",
            &json!([]),
            "proj-cancel",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1s = store.source(&router_ctx_turn("t-c1", "a1"), U1).unwrap();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &a1s, "Run task 1")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = claim_effect_of_kind(&store, "owner", "create");
    assert_eq!(e1["assignment_id"].as_str(), Some(aid1.as_str()));
    store
        .bind_assignment(&aid1, "ws-cancel-1", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e1b = claim_effect_of_kind(&store, "owner", "send");
    assert_eq!(e1b["assignment_id"].as_str(), Some(aid1.as_str()));
    store
        .finish_effect(e1b["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .cancel_task_ui(&tid1, None, Some("user cancelled solo task"))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-c1", "f1"),
            U1,
            "Dispatched cancellable task.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    // Run #2: Mixed 1 done + 1 cancelled in the same Project thread.
    store
        .submit_in_thread(
            U2,
            "Run two tasks in proj-cancel",
            Some("project:proj-cancel"),
        )
        .unwrap();
    store.claim(&router_ctx_turn("t-c2", "c2"), 8).unwrap();
    let s2a = store.source(&router_ctx_turn("t-c2", "s2a"), U2).unwrap();
    let t2a = store
        .create_task(
            "Finished sibling task",
            "Goal 2a",
            &json!([]),
            "proj-cancel",
            &s2a,
            "in_progress",
        )
        .unwrap();
    let tid2a = t2a["id"].as_str().unwrap().to_owned();
    let a2as = store.source(&router_ctx_turn("t-c2", "a2a"), U2).unwrap();
    let a2a = store
        .create_assignment(&tid2a, "sa-worker", &a2as, "Run task 2a")
        .unwrap();
    let aid2a = a2a["id"].as_str().unwrap().to_owned();
    let e2a = claim_effect_of_kind(&store, "owner", "create");
    assert_eq!(e2a["assignment_id"].as_str(), Some(aid2a.as_str()));
    store
        .bind_assignment(&aid2a, "ws-done-2a", e2a["id"].as_str(), Some("owner"))
        .unwrap();
    let e2ab = claim_effect_of_kind(&store, "owner", "send");
    assert_eq!(e2ab["assignment_id"].as_str(), Some(aid2a.as_str()));
    let host_mid_2a = e2ab["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let bind_2a = store.report_binding(&aid2a, &host_mid_2a).unwrap();
    store
        .finish_effect(e2ab["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .add_report(
            "ws-done-2a",
            "wt-2a",
            "c-2a",
            "ready",
            "Task 2a completed cleanly",
            &json!({}),
            None,
            &bind_2a,
            true,
        )
        .unwrap();
    let u2a = store.source(&router_ctx_turn("t-c2", "u2a"), U2).unwrap();
    store
        .update_task(&tid2a, &json!({"status": "done"}), &u2a)
        .unwrap();

    let s2b = store.source(&router_ctx_turn("t-c2", "s2b"), U2).unwrap();
    let t2b = store
        .create_task(
            "Cancelled sibling task",
            "Goal 2b",
            &json!([]),
            "proj-cancel",
            &s2b,
            "in_progress",
        )
        .unwrap();
    let tid2b = t2b["id"].as_str().unwrap().to_owned();
    let a2bs = store.source(&router_ctx_turn("t-c2", "a2b"), U2).unwrap();
    let a2b = store
        .create_assignment(&tid2b, "sa-worker", &a2bs, "Run task 2b")
        .unwrap();
    let aid2b = a2b["id"].as_str().unwrap().to_owned();
    let e2b = claim_effect_of_kind(&store, "owner", "create");
    assert_eq!(e2b["assignment_id"].as_str(), Some(aid2b.as_str()));
    store
        .bind_assignment(&aid2b, "ws-cancel-2b", e2b["id"].as_str(), Some("owner"))
        .unwrap();
    let e2bb = claim_effect_of_kind(&store, "owner", "send");
    assert_eq!(e2bb["assignment_id"].as_str(), Some(aid2b.as_str()));
    store
        .finish_effect(e2bb["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .cancel_task_ui(&tid2b, None, Some("sibling no longer needed"))
        .unwrap();
    store
        .reply(
            &router_ctx_turn("t-c2", "r2"),
            U2,
            "Finished task 2a; task 2b was cancelled.",
            "answer",
            Some(&tid2a),
            None,
            None,
        )
        .unwrap();
    store.finish(&router_ctx_turn("t-c2", "f2"), U2).unwrap();

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.process_pane_mode = ProcessPaneMode::Split;
    refresh(&mut app, &db_path, None);

    let detail = app
        .matching_thread_detail()
        .expect("proj-cancel detail loaded")
        .clone();
    assert_eq!(detail.runs.len(), 2);
    assert_eq!(detail.runs[0].rollup.cancelled, 1);
    assert_eq!(detail.runs[0].rollup.failed, 0);
    assert_eq!(detail.runs[1].rollup.done, 1);
    assert_eq!(detail.runs[1].rollup.cancelled, 1);
    assert_eq!(detail.runs[1].rollup.failed, 0);

    // Expand both Runs in PROCESS to verify both Run headers and Execute step rows.
    app.run_collapse_overrides
        .insert((detail.thread.id.clone(), 1), true);
    app.run_collapse_overrides
        .insert((detail.thread.id.clone(), 2), true);
    let _ = render_lines(&mut app, 150, 56);

    let results_text = results_doc_lines(&app).join("\n");
    let process_text: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");

    assert!(
        results_text.contains("⊘")
            && results_text.contains("1 cancelled")
            && results_text.contains("1 done · 1 cancelled"),
        "RESULTS must show neutral cancelled glyph and honest cancelled rollups:\n{results_text}"
    );
    assert!(
        !results_text.contains("! 1 failed")
            && !results_text.contains("· failed")
            && !results_text.contains("✕ Failed"),
        "RESULTS must NEVER render cancelled tasks as failed:\n{results_text}"
    );
    assert!(
        process_text.contains("⊘ 1 cancelled")
            && process_text.contains("1 done · 1 cancelled")
            && process_text.contains("⊘ "),
        "PROCESS must show neutral cancelled glyph and mixed rollup honestly:\n{process_text}"
    );
    assert!(
        !process_text.contains("! 1 failed") && !process_text.contains("· failed"),
        "PROCESS must NEVER render cancelled tasks as failed:\n{process_text}"
    );
}

#[test]
fn v122_worker_config_drift_banner_and_rotate_session_command() {
    // 1. Unit-verify RouterStatus::from_ipc_value parsing of worker_config_drifts.
    let parsed = RouterStatus::from_ipc_value(&json!({
        "router_state": "idle",
        "worker_config_drifts": [
            {
                "session_id": "ws-drift-session-01",
                "agent_id": "sa-worker",
                "task_id": "task-drift-1",
                "assignment_id": "asgn-drift-123456",
                "missing_tools": ["superagent_message"],
                "session_model": "gpt-5.2",
                "configured_model": "gpt-5.4"
            }
        ]
    }));
    assert_eq!(
        parsed.worker_config_drifts,
        vec![WorkerConfigDrift {
            session_id: "ws-drift-session-01".to_owned(),
            agent_id: "sa-worker".to_owned(),
            task_id: "task-drift-1".to_owned(),
            assignment_id: "asgn-drift-123456".to_owned(),
            missing_tools: vec!["superagent_message".to_owned()],
            extra_tools: Vec::new(),
            session_model: Some("gpt-5.2".to_owned()),
            configured_model: Some("gpt-5.4".to_owned()),
            rotatable: true,
        }]
    );

    // 2. End-to-end thread-scoped banner + /rotate-session command dispatch.
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Work on proj-drift").unwrap();
    store.claim(&router_ctx_turn("t-d1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-d1", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Drifted worker task",
            "Goal drift",
            &json!([]),
            "proj-drift",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    let a1s = store.source(&router_ctx_turn("t-d1", "a1"), U1).unwrap();
    let a1 = store
        .create_assignment(&tid1, "sa-worker", &a1s, "Run drifted")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap().to_owned();
    let e1 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid1, "ws-drift-999999", e1["id"].as_str(), Some("owner"))
        .unwrap();
    let e1b = store.claim_effect("owner").unwrap();
    store
        .finish_effect(e1b["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-d1", "f1"),
            U1,
            "Dispatched drifted worker task.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    store.submit(U2, "Work on proj-clean").unwrap();
    store.claim(&router_ctx_turn("t-d2", "c2"), 8).unwrap();
    let s2 = store.source(&router_ctx_turn("t-d2", "s2"), U2).unwrap();
    let t2 = store
        .create_task(
            "Clean worker task",
            "Goal clean",
            &json!([]),
            "proj-clean",
            &s2,
            "in_progress",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap().to_owned();
    let a2s = store.source(&router_ctx_turn("t-d2", "a2"), U2).unwrap();
    let a2 = store
        .create_assignment(&tid2, "sa-worker", &a2s, "Run clean")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap().to_owned();
    let e2 = store.claim_effect("owner").unwrap();
    store
        .bind_assignment(&aid2, "ws-clean-888888", e2["id"].as_str(), Some("owner"))
        .unwrap();
    let e2b = store.claim_effect("owner").unwrap();
    store
        .finish_effect(e2b["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-d2", "f2"),
            U2,
            "Dispatched clean worker task.",
            "ack",
            Some(&tid2),
            None,
            None,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    {
        let mut st = backend.state.lock().unwrap();
        st.worker_config_drifts = vec![json!({
            "session_id": "ws-drift-999999",
            "agent_id": "sa-worker",
            "task_id": tid1,
            "assignment_id": aid1,
            "missing_tools": ["superagent_message"],
            "session_model": null,
            "configured_model": null
        })];
    }
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:proj-drift".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 150, 40);
    let drift_results = results_doc_lines(&app).join("\n");
    assert!(
        drift_results.contains("⚠ 1 outdated Worker session (missing superagent_message)")
            && drift_results.contains("/rotate-session"),
        "Drifted thread must render compact worker_config_drifts banner:\n{drift_results}"
    );

    // Clean thread must NOT show the drift banner.
    app.selected_thread_id = Some("project:proj-clean".to_owned());
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 150, 40);
    let clean_results = results_doc_lines(&app).join("\n");
    assert!(
        !clean_results.contains("outdated Worker session"),
        "Clean thread without matching drift must NOT render worker drift banner:\n{clean_results}"
    );

    // Slash command catalog includes /rotate-session.
    assert!(
        SLASH_COMMANDS.iter().any(|c| c.name == "rotate-session"),
        "SLASH_COMMANDS must include rotate-session"
    );

    // Dispatch `/rotate-session router`.
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "/rotate-session router");
    app.handle_event(key(KeyCode::Enter));
    let mut q = app.current_query();
    flush_requests(&mut app, &db_path, Some(&client), &mut q);
    {
        let st = backend.state.lock().unwrap();
        assert_eq!(
            st.rotate_session_calls,
            vec![("router".to_owned(), String::new())]
        );
    }
    assert!(
        app.toast
            .as_ref()
            .is_some_and(|t| t.text.contains("Eligible Router")),
        "Router rotate-session toast must surface backend note: {:?}",
        app.toast
    );

    // Dispatch `/rotate-session #<aid1>`.
    type_str(&mut app, &format!("/rotate-session #{aid1}"));
    app.handle_event(key(KeyCode::Enter));
    let mut q = app.current_query();
    flush_requests(&mut app, &db_path, Some(&client), &mut q);
    {
        let st = backend.state.lock().unwrap();
        assert_eq!(
            st.rotate_session_calls.last(),
            Some(&("worker".to_owned(), aid1.clone()))
        );
    }
    assert!(
        app.toast.as_ref().is_some_and(|t| {
            t.level == ToastLevel::Success && t.text.contains("new Worker session queued")
        }),
        "Worker rotate-session toast must report queued new session: {:?}",
        app.toast
    );

    // Error feedback when Worker is busy.
    backend.state.lock().unwrap().next_rotate_error = Some("Worker session is busy".to_owned());
    type_str(&mut app, &format!("/rotate-session {aid1}"));
    app.handle_event(key(KeyCode::Enter));
    let mut q = app.current_query();
    flush_requests(&mut app, &db_path, Some(&client), &mut q);
    assert!(
        app.toast.as_ref().is_some_and(|t| {
            t.level == ToastLevel::Error && t.text.contains("Worker session is busy")
        }),
        "Busy worker rotate-session must surface error toast: {:?}",
        app.toast
    );
}

#[test]
fn v122_board_narrow_column_subtitle_avoids_truncated_agent_garbage() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store.submit(U1, "Board stress-calc task").unwrap();
    store.claim(&router_ctx_turn("t-b1", "c1"), 8).unwrap();
    let s1 = store.source(&router_ctx_turn("t-b1", "s1"), U1).unwrap();
    let t1 = store
        .create_task(
            "Stress calc job",
            "Goal stress",
            &json!([]),
            "stress-calc",
            &s1,
            "in_progress",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap().to_owned();
    // Bump revision to 2 so `r2` is unambiguous.
    let u1 = store.source(&router_ctx_turn("t-b1", "u1"), U1).unwrap();
    store
        .update_task(&tid1, &json!({"goal": "Goal stress rev 2"}), &u1)
        .unwrap();
    let a1s = store.source(&router_ctx_turn("t-b1", "a1"), U1).unwrap();
    // Opaque 20-char worker ID -> format_agent_label produces `agent #bkrq3eey` (15 cells).
    store
        .create_assignment(&tid1, "bkrq3eey1234567890ab", &a1s, "Run stress calc")
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-b1", "f1"),
            U1,
            "Dispatched stress calc task.",
            "ack",
            Some(&tid1),
            None,
            None,
        )
        .unwrap();

    let mut app = new_utc_app(true, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    refresh(&mut app, &db_path, None);

    // 1. Narrow 5-column Kanban (140 cols -> ~21 cells per column): must show `stress-calc · r2`
    //    cleanly instead of truncated garbage `stress-calc · age…`.
    let (_, narrow_lines) = render_lines(&mut app, 140, 36);
    let narrow_screen = narrow_lines.join("\n");
    assert!(
        narrow_screen.contains("stress-calc · r2"),
        "Narrow Board card must fall back cleanly to `stress-calc · r2`:\n{narrow_screen}"
    );
    assert!(
        !narrow_screen.contains("· age…") && !narrow_screen.contains("· ag…"),
        "Narrow Board card must NEVER render half-truncated agent garbage:\n{narrow_screen}"
    );

    // 2. Wide Kanban (240 cols): enough room to display full `stress-calc · agent #bkrq3eey`.
    let (_, wide_lines) = render_lines(&mut app, 240, 36);
    let wide_screen = wide_lines.join("\n");
    assert!(
        wide_screen.contains("stress-calc · agent #bkrq3eey"),
        "Wide Board card must display full worker label when column width permits:\n{wide_screen}"
    );

    // 3. Single-project Board filter with verbose `SuperAgent Worker` display name compacts cleanly.
    app.board.selected_scope = Some("stress-calc".to_owned());
    app.snapshot.router_status.agent_names.insert(
        "bkrq3eey1234567890ab".to_owned(),
        "SuperAgent Worker".to_owned(),
    );
    let (_, scoped_lines) = render_lines(&mut app, 140, 36);
    let scoped_screen = scoped_lines.join("\n");
    assert!(
        scoped_screen.contains("Worker · r2"),
        "Single-project narrow Board card must compact `SuperAgent Worker` to `Worker · r2`:\n{scoped_screen}"
    );
}

#[test]
fn v122_audit_m1_worker_drift_extra_tools_and_rotatable_guard() {
    // 1. Parse `extra_tools`, `worker_profile` fallback, and `rotatable` from IPC status JSON.
    let parsed = RouterStatus::from_ipc_value(&json!({
        "router_state": "idle",
        "worker_config_drifts": [
            {
                "session_id": "ws-hist-000001",
                "worker_profile": "sa-worker",
                "task_id": "task-m1-hist",
                "assignment_id": "asgn-hist-111111",
                "missing_tools": [],
                "extra_tools": ["bash", "write"],
                "session_model": "gpt-5.4",
                "configured_model": "gpt-5.4",
                "rotatable": false
            },
            {
                "session_id": "ws-live-000002",
                "worker_profile": "sa-worker",
                "task_id": "task-m1-live",
                "assignment_id": "asgn-live-222222",
                "missing_tools": ["superagent_message"],
                "extra_tools": ["bash"],
                "session_model": "gpt-5.2",
                "configured_model": "gpt-5.4",
                "rotatable": true
            }
        ]
    }));
    assert_eq!(parsed.worker_config_drifts.len(), 2);
    assert_eq!(parsed.worker_config_drifts[0].agent_id, "sa-worker");
    assert_eq!(
        parsed.worker_config_drifts[0].extra_tools,
        vec!["bash".to_owned(), "write".to_owned()]
    );
    assert!(!parsed.worker_config_drifts[0].rotatable);
    assert_eq!(
        parsed.worker_config_drifts[0].reason_summary(),
        "extra bash, write"
    );
    assert!(parsed.worker_config_drifts[1].rotatable);
    assert!(
        parsed.worker_config_drifts[1]
            .reason_summary()
            .contains("missing superagent_message")
            && parsed.worker_config_drifts[1]
                .reason_summary()
                .contains("extra bash")
            && parsed.worker_config_drifts[1]
                .reason_summary()
                .contains("model gpt-5.2 ≠ gpt-5.4")
    );

    // 2. Historical-only drift (`rotatable == false`) shows read-only notice & NEVER `/rotate-session`.
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let mut thread = v12_test_thread("project:m1-drift", "m1-drift", Some("m1-drift"), "done");
    thread.task_ids = vec!["task-m1-hist".to_owned(), "task-m1-live".to_owned()];
    let detail = ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: Vec::new(),
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        triggers: Vec::new(),
        memories: Vec::new(),
    };
    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail));
    app.snapshot.router_status.connected = true;
    app.snapshot.router_status.worker_config_drifts = vec![parsed.worker_config_drifts[0].clone()];

    let _ = render_lines(&mut app, 160, 40);
    let hist_text = results_doc_lines(&app).join("\n");
    assert!(
        hist_text.contains("Historical Worker config drift")
            && hist_text.contains("extra bash, write"),
        "Non-rotatable drift must display historical extra_tools notice:\n{hist_text}"
    );
    assert!(
        !hist_text.contains("/rotate-session"),
        "Non-rotatable historical Worker drift must NEVER prompt /rotate-session:\n{hist_text}"
    );

    // 3. Mixed historical (`rotatable == false`, first in slice) + active (`rotatable == true`)
    //    must prompt `/rotate-session` targeting ONLY the active rotatable assignment!
    app.snapshot.router_status.worker_config_drifts = parsed.worker_config_drifts;
    let _ = render_lines(&mut app, 180, 40);
    let mixed_text = results_doc_lines(&app).join("\n");
    assert!(
        mixed_text.contains("⚠ 1 outdated Worker session")
            && mixed_text.contains("/rotate-session asgn-liv"),
        "Mixed drift banner must target the rotatable active Worker, not historical one:\n{mixed_text}"
    );
    assert!(
        !mixed_text.contains("/rotate-session asgn-his"),
        "Mixed drift banner must NEVER point /rotate-session at historical assignment:\n{mixed_text}"
    );
}

#[test]
fn v122_audit_m3_process_cache_inspect_budget_eviction_and_unconfirmed_target_label() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:m3-budget", "m3-budget", Some("m3-budget"), "done");
    let mut steps = Vec::new();
    for i in 1..=7usize {
        let mut s = v12_step(
            &format!("exec-{i}"),
            StepStage::Execute,
            "done",
            &format!("Worker #{i}"),
            &format!("Task #{i}"),
        );
        s.target_kind = "worker".to_owned();
        s.target_ref = Some(format!("ws-m3-{i:02}"));
        s.secondary_ref = Some(format!("asgn-m3-{i:02}"));
        s.executor_name = Some("sa-worker".to_owned());
        s.executor_short_id = Some(format!("m3{i:02}"));
        s.task_title = Some(format!("Job {i}"));
        steps.push(s);
    }
    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m3-budget".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Parallel 7".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_010_000),
        steps,
        rollup: WorkflowRunRollup {
            done: 7,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let detail = ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        triggers: Vec::new(),
        memories: Vec::new(),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.flow_focus = FlowFocus::Process;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::new(detail));

    // Expand steps 1..=6 (within MAX_INSPECT_TARGETS = 6).
    for i in 1..=6usize {
        app.expanded_steps.insert(format!("exec-{i}"));
    }
    // Pin spinner frame deterministically so rebuild checks isolate inspect-budget invalidation.
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 60);
    let base_rebuilds = app.process_doc_rebuilds;
    let idx_exec1 = app
        .flow_nodes
        .iter()
        .position(|n| n.step_id.as_deref() == Some("exec-1"))
        .expect("exec-1 node");
    let idx_exec5 = app
        .flow_nodes
        .iter()
        .position(|n| n.step_id.as_deref() == Some("exec-5"))
        .expect("exec-5 node");
    app.selected_flow_node = idx_exec1;
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 60);
    app.selected_flow_node = idx_exec5;
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 60);
    assert_eq!(
        app.process_doc_rebuilds, base_rebuilds,
        "Moving cursor among <=6 expanded steps keeps identical inspect budget set (zero rebuilds)"
    );

    // Now expand step 7 (exceeding MAX_INSPECT_TARGETS = 6): step 7 initially shows Expand limit reached.
    app.expanded_steps.insert("exec-7".to_owned());
    app.selected_flow_node = idx_exec1;
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 60);
    assert!(
        app.is_inspect_target_budgeted("worker", "ws-m3-06")
            && !app.is_inspect_target_budgeted("worker", "ws-m3-07"),
        "Before selecting step 7, steps 1..6 occupy the 6-slot budget and step 7 is outside"
    );
    let before_proc: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(
        before_proc.matches("Expand limit reached").count(),
        1,
        "Exactly step 7 should display Expand limit reached:\n{before_proc}"
    );
    let rebuilds_before_move = app.process_doc_rebuilds;

    // Move cursor to step 7 in the SAME snapshot & SAME spinner frame:
    // budget membership changes (step 7 admitted, step 6 evicted) -> PROCESS cache MUST rebuild!
    let idx_exec7 = app
        .flow_nodes
        .iter()
        .position(|n| n.step_id.as_deref() == Some("exec-7"))
        .expect("exec-7 node");
    app.selected_flow_node = idx_exec7;
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 60);
    assert_eq!(
        app.process_doc_rebuilds,
        rebuilds_before_move + 1,
        "Budget eviction on moving cursor to 7th expanded step must invalidate PROCESS cache"
    );
    assert!(
        app.is_inspect_target_budgeted("worker", "ws-m3-07")
            && !app.is_inspect_target_budgeted("worker", "ws-m3-06"),
        "Selecting step 7 must admit ws-m3-07 and evict ws-m3-06"
    );
    let proc_lines: Vec<String> = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect();
    let row6 = app
        .flow_nodes
        .iter()
        .find(|n| n.step_id.as_deref() == Some("exec-6"))
        .unwrap()
        .doc_row;
    let row7 = app
        .flow_nodes
        .iter()
        .find(|n| n.step_id.as_deref() == Some("exec-7"))
        .unwrap()
        .doc_row;
    let slice6 = proc_lines[row6..row7].join("\n");
    let slice7 = proc_lines[row7..].join("\n");
    assert!(
        slice6.contains("Expand limit reached") && !slice7.contains("Expand limit reached"),
        "Evicted step 6 must show Expand limit reached while newly selected step 7 loads:\n[6]:{slice6}\n[7]:{slice7}"
    );

    // 2. UnconfirmedMessage.target_label mutation must invalidate RESULTS cache.
    app.local_unconfirmed
        .push(minicore_ext_superagent::ui::UnconfirmedMessage {
            target_kind: "router".to_owned(),
            target_id: "router".to_owned(),
            target_label: "Initial Target Label".to_owned(),
            message_id: "unconf-m3-1".to_owned(),
            thread_id: Some("project:m3-budget".to_owned()),
            origin_draft_key: DraftTargetKey::ThreadFollowUp("project:m3-budget".to_owned()),
            reply_target: None,
            text: "Hello".to_owned(),
            draft_entry: None,
            error: "timeout".to_owned(),
            created_at: 1_700_000_020_000,
        });
    let _ = render_lines(&mut app, 150, 60);
    let res_rebuilds = app.results_doc_rebuilds;
    assert!(
        results_doc_lines(&app)
            .join("\n")
            .contains("Initial Target Label")
    );

    app.local_unconfirmed[0].target_label = "Updated Target Label".to_owned();
    let _ = render_lines(&mut app, 150, 60);
    assert_eq!(
        app.results_doc_rebuilds,
        res_rebuilds + 1,
        "Mutating UnconfirmedMessage.target_label must invalidate RESULTS cache"
    );
    assert!(
        results_doc_lines(&app)
            .join("\n")
            .contains("Updated Target Label")
    );
}

#[test]
fn v122_audit_m4_cancelled_sidebar_header_consistency_and_legacy_failed_cancelled() {
    // 1. Sidebar & Header must both display `1 done · 1 cancelled` for mixed projects.
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let mut thread = v12_test_thread("project:m4-mix", "m4-mix", Some("m4-mix"), "done");
    thread.task_ids = vec!["t-m4-done".to_owned(), "t-m4-cancel".to_owned()];
    let task_done = TaskFlowRow {
        id: "t-m4-done".to_owned(),
        title: "Done task".to_owned(),
        scope: "m4-mix".to_owned(),
        status: "done".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_005_000,
        revision: 1,
        assignment_id: Some("a-done".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-done".to_owned()),
        assignment_status: Some("ended".to_owned()),
        goal: "Done".to_owned(),
        acceptance: Vec::new(),
        latest_report: None,
        worker_role: None,
        worker_label: None,
    };
    let task_cancelled = TaskFlowRow {
        id: "t-m4-cancel".to_owned(),
        title: "Cancelled task".to_owned(),
        scope: "m4-mix".to_owned(),
        status: "cancelled".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_006_000,
        revision: 1,
        assignment_id: Some("a-cancel".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-cancel".to_owned()),
        assignment_status: Some("cancelled".to_owned()),
        goal: "Cancel".to_owned(),
        acceptance: Vec::new(),
        latest_report: None,
        worker_role: None,
        worker_label: None,
    };

    // Run #1: Legacy cancelled-only data (`step.status="failed", badge=Some("cancelled"), run.status="failed"`, no Deliver/Reports).
    let mut legacy_exec = v12_step(
        "legacy-exec-1",
        StepStage::Execute,
        "failed",
        "Worker #legacy",
        "Legacy cancelled job",
    );
    legacy_exec.target_kind = "worker".to_owned();
    legacy_exec.badge = Some("cancelled".to_owned());
    legacy_exec.executor_name = Some("sa-worker".to_owned());
    legacy_exec.executor_short_id = Some("leg001".to_owned());
    legacy_exec.task_title = Some("Legacy cancelled job".to_owned());
    let run1_legacy = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-m4-legacy".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Legacy cancel".to_owned(),
        status: "failed".to_owned(),
        started_at: 1_700_000_001_000,
        finished_at: Some(1_700_000_002_000),
        steps: vec![legacy_exec],
        rollup: WorkflowRunRollup {
            failed: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Run #2: Genuine mixed `failed + cancelled`.
    let mut real_fail = v12_step(
        "real-fail-1",
        StepStage::Execute,
        "failed",
        "Worker #fail",
        "Real failing job",
    );
    real_fail.target_kind = "worker".to_owned();
    real_fail.badge = Some("failed".to_owned());
    real_fail.executor_name = Some("sa-worker".to_owned());
    real_fail.executor_short_id = Some("fal001".to_owned());
    real_fail.task_title = Some("Real failing job".to_owned());

    let mut real_cancel = v12_step(
        "real-cancel-2",
        StepStage::Execute,
        "cancelled",
        "Worker #can",
        "Cancelled sibling",
    );
    real_cancel.target_kind = "worker".to_owned();
    real_cancel.badge = Some("cancelled".to_owned());
    real_cancel.executor_name = Some("sa-worker".to_owned());
    real_cancel.executor_short_id = Some("can002".to_owned());
    real_cancel.task_title = Some("Cancelled sibling".to_owned());

    let run2_mixed = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-m4-mixed".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Mixed fail + cancel".to_owned(),
        status: "failed".to_owned(),
        started_at: 1_700_000_010_000,
        finished_at: Some(1_700_000_020_000),
        steps: vec![real_fail, real_cancel],
        rollup: WorkflowRunRollup {
            failed: 1,
            cancelled: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.project_task_counts.insert(
        "m4-mix".to_owned(),
        minicore_ext_superagent::store::TaskCounts {
            total: 2,
            done: 1,
            cancelled: 1,
            ..Default::default()
        },
    );
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run1_legacy, run2_mixed],
        tasks: vec![task_done, task_cancelled],
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        triggers: Vec::new(),
        memories: Vec::new(),
    }));

    // Sidebar list entry must carry `1 done · 1 cancelled`.
    let entries = build_list_entries(&app);
    let proj_entry = entries
        .iter()
        .find(|e| e.key == FlowItemKey::Thread("project:m4-mix".to_owned()))
        .expect("project:m4-mix sidebar entry");
    assert!(
        proj_entry.subtitle.contains("1 done · 1 cancelled"),
        "Sidebar subtitle must display mixed `1 done · 1 cancelled`, got: {:?}",
        proj_entry.subtitle
    );

    // Render full screen and inspect Header, RESULTS, and PROCESS.
    let (_, screen_lines) = render_lines(&mut app, 160, 56);
    let header_area = screen_lines[..8].join("\n");
    assert!(
        header_area.contains("1 done · 1 cancelled"),
        "Overview Header must display mixed `1 done · 1 cancelled`:\n{header_area}"
    );

    let results_text = results_doc_lines(&app).join("\n");
    let process_text: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");

    // Legacy cancelled-only Run #1 must render `⊘ 1 cancelled`, NOT `✕ Failed` or `! Failed`.
    assert!(
        results_text.contains("⊘ 1 cancelled")
            && !results_text.contains("✕ Failed")
            && !results_text.contains("! Failed"),
        "Legacy failed+badge=cancelled Run must render as cancelled, never Failed:\n{results_text}"
    );
    // Genuine mixed Run #2 must preserve BOTH `1 failed · 1 cancelled` in RESULTS and PROCESS.
    assert!(
        results_text.contains("1 failed · 1 cancelled"),
        "Genuine failed + cancelled Run must display both in RESULTS:\n{results_text}"
    );
    assert!(
        process_text.contains("⊘ 1 cancelled") && process_text.contains("1 failed · 1 cancelled"),
        "PROCESS must show legacy cancelled Run as `⊘ 1 cancelled` and mixed Run as `1 failed · 1 cancelled`:\n{process_text}"
    );
}

#[test]
fn v122_audit_l2_hot_thread_scroll_zero_deep_clone_and_zero_rehash() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:l2-hot", "l2-hot", Some("l2-hot"), "done");
    let mut runs = Vec::with_capacity(120);
    for seq in 1..=120usize {
        let ts = 1_700_000_000_000i64 + (seq as i64) * 60_000;
        let trig = v12_step(
            &format!("l2-trig-{seq}"),
            StepStage::Trigger,
            "done",
            &format!("Req #{seq}"),
            &format!("Compute batch #{seq}"),
        );
        let deliv = v12_step(
            &format!("l2-deliv-{seq}"),
            StepStage::Deliver,
            "done",
            "Deliver",
            &format!("Batch #{seq} deliverable completed cleanly."),
        );
        runs.push(WorkflowRunRow {
            run_seq: seq,
            request_id: format!("req-l2-{seq:03}"),
            user_seq: seq as i64,
            trigger_kind: "manual".to_owned(),
            trigger_label: format!("Batch #{seq}"),
            status: "done".to_owned(),
            started_at: ts,
            finished_at: Some(ts + 2_000),
            steps: vec![trig, deliv],
            rollup: WorkflowRunRollup {
                done: 1,
                ..empty_rollup()
            },
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        });
    }

    let detail_arc = Arc::new(ThreadWorkflowDetail {
        thread: thread.clone(),
        runs,
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        triggers: Vec::new(),
        memories: Vec::new(),
    });
    let orig_ptr = Arc::as_ptr(&detail_arc);

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread];
    app.snapshot.selected_thread_detail = Some(Arc::clone(&detail_arc));

    // First render computes detail fingerprint ONCE and builds RESULTS + PROCESS ONCE.
    let _ = render_lines(&mut app, 150, 44);
    assert_eq!(app.results_doc_rebuilds, 1);
    assert_eq!(app.process_doc_rebuilds, 1);
    assert_eq!(
        app.detail_fp_recomputes, 1,
        "First frame must hash ThreadWorkflowDetail once (shared between RESULTS and PROCESS)"
    );

    // 12 consecutive pure scroll frames across RESULTS and PROCESS:
    // ZERO doc rebuilds, ZERO ThreadWorkflowDetail deep clones, ZERO detail re-hashes!
    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Home));
    let _ = render_lines(&mut app, 150, 44);
    for _ in 0..5 {
        app.handle_event(key(KeyCode::PageDown));
        let _ = render_lines(&mut app, 150, 44);
    }
    for _ in 0..3 {
        app.handle_event(key(KeyCode::Down));
        let _ = render_lines(&mut app, 150, 44);
    }
    app.flow_focus = FlowFocus::Process;
    for _ in 0..2 {
        app.handle_event(key(KeyCode::PageDown));
        let _ = render_lines(&mut app, 150, 44);
    }
    app.handle_event(key(KeyCode::Up));
    let _ = render_lines(&mut app, 150, 44);

    assert_eq!(app.results_doc_rebuilds, 1);
    assert_eq!(app.process_doc_rebuilds, 1);
    assert_eq!(
        app.detail_fp_recomputes, 1,
        "Pure scroll frames must hit Arc::ptr_eq detail fingerprint cache with ZERO re-hashing"
    );
    assert_eq!(
        Arc::as_ptr(&app.matching_thread_detail_arc().unwrap()),
        orig_ptr,
        "matching_thread_detail_arc must share exact Arc pointer without deep cloning"
    );

    // Verify zero-alloc DataSnapshot::logical_eq detects deep field mutations accurately.
    let snap_a = app.snapshot.clone();
    let mut snap_b = app.snapshot.clone();
    assert!(snap_a.logical_eq(&snap_b));
    Arc::make_mut(snap_b.selected_thread_detail.as_mut().unwrap()).runs[0].status =
        "cancelled".to_owned();
    assert!(
        !snap_a.logical_eq(&snap_b),
        "Direct-field DataSnapshot::logical_eq must detect nested run mutations without json_eq"
    );
}

#[test]
fn v122_audit_h3_rotated_history_inspector_readonly_and_direct_session_pinning() {
    use minicore_ext_superagent::store::{TaskDossier, WorkerFlowRow};
    use minicore_ext_superagent::ui::{
        DirectAgentTarget, DraftTargetKey, SessionTranscript, StreamItem, StreamItemKind,
    };

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let mut thread = v12_test_thread("project:h3-rot", "h3-rot", Some("h3-rot"), "running");
    thread.primary_task_id = Some("task-h3".to_owned());
    thread.primary_worker_id = Some("asgn-h3".to_owned());
    thread.primary_worker_session_id = Some("sB".to_owned());

    let make_task_row = |sid: &str| TaskFlowRow {
        id: "task-h3".to_owned(),
        title: "Rotated worker task".to_owned(),
        scope: "h3-rot".to_owned(),
        status: "in_progress".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_010_000,
        revision: 2,
        assignment_id: Some("asgn-h3".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some(sid.to_owned()),
        assignment_status: Some("bound".to_owned()),
        goal: "Goal h3".to_owned(),
        acceptance: Vec::new(),
        latest_report: None,
        worker_role: None,
        worker_label: None,
    };
    let make_dossier = |sid: &str| TaskDossier {
        task: make_task_row(sid),
        goal: "Goal h3".to_owned(),
        acceptance: json!([]),
        source: json!({}),
        assignment: Some(WorkerFlowRow {
            id: "asgn-h3".to_owned(),
            task_id: "task-h3".to_owned(),
            worker_profile: "sa-worker".to_owned(),
            session_id: Some(sid.to_owned()),
            status: "bound".to_owned(),
            prompt: "Do h3".to_owned(),
            created_at: 1_700_000_000_000,
            updated_at: 1_700_000_010_000,
            task_title: "Rotated worker task".to_owned(),
            scope: "h3-rot".to_owned(),
            task_status: "in_progress".to_owned(),
            last_direct: None,
            role: None,
            label: None,
        }),
        reports: Vec::new(),
        sources: Vec::new(),
    };

    let mut exec_old = v12_step(
        "run-1-exec-sb",
        StepStage::Execute,
        "done",
        "Worker #sB",
        "Old session sB run",
    );
    exec_old.target_kind = "worker".to_owned();
    exec_old.target_ref = Some("sB".to_owned());
    exec_old.secondary_ref = Some("asgn-h3".to_owned());
    exec_old.badge = Some("done".to_owned());
    exec_old.executor_name = Some("sa-worker".to_owned());
    exec_old.executor_short_id = Some("old001".to_owned());
    exec_old.task_title = Some("Rotated worker task".to_owned());

    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-h3-1".to_owned(),
        user_seq: 1,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run on sB".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_001_000,
        finished_at: Some(1_700_000_005_000),
        steps: vec![exec_old.clone()],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    // Stage 1: Pre-rotation snapshot (assignment bound to `sB`).
    let pre_snap = DataSnapshot {
        loaded: true,
        ledger_ok: true,
        threads: vec![thread.clone()],
        selected_thread_detail: Some(Arc::new(ThreadWorkflowDetail {
            thread: thread.clone(),
            runs: vec![run1.clone()],
            tasks: vec![make_task_row("sB")],
            reports: Vec::new(),
            task_dossier: Some(make_dossier("sB")),
            helpers: Vec::new(),
            triggers: Vec::new(),
            memories: Vec::new(),
        })),
        router_status: RouterStatus {
            connected: true,
            session_overlays: HashMap::from([(
                "sB".to_owned(),
                SessionLiveOverlay {
                    host_status: Some("idle".to_owned()),
                    direct_chat_capable: Some(true),
                    ..SessionLiveOverlay::default()
                },
            )]),
            ..RouterStatus::default()
        },
        ..DataSnapshot::default()
    };
    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(pre_snap)));
    let _ = app.drain_requests();

    // Activate Direct to `sB`, send an unconfirmed message (must pin target_id="sB"),
    // and leave an unsent draft for `sB` in the Composer.
    app.active_direct_agent = Some(DirectAgentTarget {
        thread_id: thread.id.clone(),
        target_kind: "worker".to_owned(),
        target_id: "asgn-h3".to_owned(),
        session_id: Some("sB".to_owned()),
        label: "sa-worker".to_owned(),
    });
    app.sync_composer_draft_target();
    assert_eq!(
        app.current_draft_target_key(),
        DraftTargetKey::DirectWorker("sB".to_owned())
    );
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Queued direct to sB");
    app.handle_event(key(KeyCode::Enter));
    let reqs = app.drain_requests();
    let (pinned_mid, pinned_tid) = reqs
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SendAgent {
                target_kind,
                target_id,
                message_id,
                ..
            } if target_kind == "worker" => Some((message_id.clone(), target_id.clone())),
            _ => None,
        })
        .expect("DirectWorker SendAgent request");
    assert_eq!(
        pinned_tid, "sB",
        "DirectWorker must send pinned session_id `sB`, never raw assignment_id `asgn-h3`"
    );
    // Simulate transport timeout so it stays as UnconfirmedMessage pinned to `sB`.
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "worker".to_owned(),
        target_id: "sB".to_owned(),
        message_id: pinned_mid.clone(),
        result: Err("chat IPC timeout".to_owned()),
    });
    assert_eq!(app.local_unconfirmed.len(), 1);
    assert_eq!(app.local_unconfirmed[0].target_id, "sB");
    // Leave an unsent draft in `sB`'s Composer before rotation happens.
    type_str(&mut app, "Old draft for sB only");
    assert!(app.composer.display().contains("Old draft for sB only"));

    // Stage 2: Assignment rotates from `sB` -> `newB` (Run #2 bound to `newB`, Dossier -> `newB`,
    // and NO overlay for old `sB` so the dossier fallback path is exercised!).
    let mut thread_after = thread.clone();
    thread_after.primary_worker_session_id = Some("newB".to_owned());
    let mut exec_new = v12_step(
        "run-2-exec-newb",
        StepStage::Execute,
        "running",
        "Worker #newB",
        "New session newB run",
    );
    exec_new.target_kind = "worker".to_owned();
    exec_new.target_ref = Some("newB".to_owned());
    exec_new.secondary_ref = Some("asgn-h3".to_owned());
    exec_new.badge = Some("bound".to_owned());
    exec_new.executor_name = Some("sa-worker".to_owned());
    exec_new.executor_short_id = Some("new002".to_owned());
    exec_new.task_title = Some("Rotated worker task".to_owned());

    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-h3-2".to_owned(),
        user_seq: 2,
        trigger_kind: "manual".to_owned(),
        trigger_label: "Run on newB".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_020_000,
        finished_at: None,
        steps: vec![exec_new.clone()],
        rollup: WorkflowRunRollup {
            running: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let detail_after = ThreadWorkflowDetail {
        thread: thread_after.clone(),
        runs: vec![run1, run2],
        tasks: vec![make_task_row("newB")],
        reports: Vec::new(),
        task_dossier: Some(make_dossier("newB")),
        helpers: Vec::new(),
        triggers: Vec::new(),
        memories: Vec::new(),
    };
    let mut transcripts = HashMap::new();
    transcripts.insert(
        ("worker".to_owned(), "sB".to_owned()),
        SessionTranscript {
            kind: "worker".to_owned(),
            session_id: "sB".to_owned(),
            items: vec![StreamItem {
                kind: StreamItemKind::Assistant {
                    model: Some("gpt-5.4".to_owned()),
                    text: "Historical output from session sB".to_owned(),
                    reasoning: None,
                    partial: false,
                },
                position: Some(1),
                timestamp_ms: Some(1_700_000_003_000),
            }],
            ..SessionTranscript::default()
        },
    );
    let post_snap = DataSnapshot {
        loaded: true,
        ledger_ok: true,
        threads: vec![thread_after],
        selected_thread_detail: Some(Arc::new(detail_after.clone())),
        router_status: RouterStatus {
            connected: true,
            session_overlays: HashMap::from([(
                "newB".to_owned(),
                SessionLiveOverlay {
                    host_status: Some("idle".to_owned()),
                    direct_chat_capable: Some(true),
                    ..SessionLiveOverlay::default()
                },
            )]),
            ..RouterStatus::default()
        },
        session_transcripts: transcripts,
        ..DataSnapshot::default()
    };
    app.apply_worker_event(WorkerEvent::Snapshot(Box::new(post_snap)));
    let _ = app.drain_requests();

    // 1. Old Run #1 (`sB`) MUST NOT be live; new Run #2 (`newB`) MUST be live!
    assert!(
        !is_worker_step_live(&app, Some(&detail_after), &exec_old),
        "Rotated historical step `sB` must NOT be live when assignment now points to `newB`"
    );
    assert!(
        is_worker_step_live(&app, Some(&detail_after), &exec_new),
        "Current active step `newB` must remain live"
    );

    // 2. Pre-rotation `active_direct_agent` (`sB`) is auto-cleared & old draft is isolated!
    assert!(
        app.active_direct_agent.is_none(),
        "Rotating `sB` -> `newB` must auto-clear stale active_direct_agent"
    );
    assert!(
        !app.composer.display().contains("Old draft for sB only"),
        "Old draft for `sB` must be isolated and NOT remain active after rotation"
    );

    // 3. Expand BOTH steps in PROCESS: `[Direct]` appears ONLY on `newB`, NEVER on `sB`!
    app.expanded_steps.insert(exec_old.id.clone());
    app.expanded_steps.insert(exec_new.id.clone());
    app.run_collapse_overrides
        .insert((detail_after.thread.id.clone(), 1), true);
    app.run_collapse_overrides
        .insert((detail_after.thread.id.clone(), 2), true);
    app.process_pane_mode = ProcessPaneMode::Expanded;
    let _ = render_lines(&mut app, 150, 60);
    let direct_sessions: Vec<Option<String>> = app
        .process_doc
        .doc
        .inline_actions
        .iter()
        .filter_map(|a| match &a.action {
            DetailActionKind::ActivateDirectAgent {
                target_kind,
                session_id,
                ..
            } if target_kind == "worker" => Some(session_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        direct_sessions,
        vec![Some("newB".to_owned())],
        "Only live rotated session `newB` may render [Direct]; old `sB` must be read-only"
    );

    // 4. Opening Full Inspector on historical `sB` reads `sB` transcript,
    //    but Composer target MUST NOT be DirectWorker!
    app.open_inspector(detail_after.thread.id.clone(), 1, exec_old.clone());
    assert!(
        !matches!(
            flow_composer_target(&app),
            ComposerTarget::DirectWorker { .. }
        ),
        "Historical rotated `sB` Inspector must stay read-only (Composer must NOT be DirectWorker): {:?}",
        flow_composer_target(&app)
    );
    let (_, insp_lines) = render_lines(&mut app, 150, 50);
    let insp_screen = insp_lines.join("\n");
    assert!(
        insp_screen.contains("Historical output from session sB"),
        "Historical `sB` Inspector must still render readable `sB` transcript:\n{insp_screen}"
    );

    // 5. Retrying pre-rotation UnconfirmedMessage stays pinned to `sB` (never `asgn-h3` or `newB`)!
    let retry_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::RetryUnconfirmed(mid)) if *mid == pinned_mid
            )
        })
        .expect("RetryUnconfirmed button on historical `sB` inspector");
    click_at(&mut app, retry_rect.x + 1, retry_rect.y);
    let retry_reqs = app.drain_requests();
    assert!(
        retry_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SendAgent {
                target_kind,
                target_id,
                message_id,
                ..
            } if target_kind == "worker" && target_id == "sB" && message_id == &pinned_mid
        )),
        "Retrying pre-rotation unconfirmed direct message must stay pinned to `sB`, got: {retry_reqs:?}"
    );
    assert_eq!(
        classify_send_error("unknown worker session"),
        SendFailureKind::Rejected
    );

    // 6. Close Inspector, activate `[Direct]` on Run #2 (`newB`):
    //    composer is clean (no leaked `sB` draft) and sends strictly to `target_id = "newB"`!
    app.close_inspector();
    app.active_direct_agent = Some(DirectAgentTarget {
        thread_id: detail_after.thread.id.clone(),
        target_kind: "worker".to_owned(),
        target_id: "asgn-h3".to_owned(),
        session_id: Some("newB".to_owned()),
        label: "sa-worker".to_owned(),
    });
    app.sync_composer_draft_target();
    assert!(
        app.composer.is_empty(),
        "Activating Direct on new session `newB` must NOT inherit old `sB` draft: {:?}",
        app.composer.display()
    );
    assert_eq!(
        app.current_draft_target_key(),
        DraftTargetKey::DirectWorker("newB".to_owned())
    );
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Hello newB");
    app.handle_event(key(KeyCode::Enter));
    let new_reqs = app.drain_requests();
    assert!(
        new_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SendAgent {
                target_kind,
                target_id,
                text,
                ..
            } if target_kind == "worker" && target_id == "newB" && text == "Hello newB"
        )),
        "Direct send to Run #2 must target `newB` precisely, got: {new_reqs:?}"
    );

    // 7. Reverse order: activate `[Direct]` on live `newB` first (leaving an unsent draft),
    //    then open historical `sB` Full Inspector WITHOUT manually clearing Direct:
    //    - `open_inspector` saves `newB`'s draft and clears `active_direct_agent`;
    //    - `flow_composer_target` returns `ThreadFollowUp` (even if `active_direct_agent`
    //      still points to `newB`!) so submitting text NEVER sends `SendAgent` to `newB`!
    type_str(&mut app, "Unsent draft for newB");
    assert!(app.composer.display().contains("Unsent draft for newB"));
    app.open_inspector(detail_after.thread.id.clone(), 1, exec_old.clone());
    assert!(
        app.active_direct_agent.is_none(),
        "Opening historical `sB` Execute Inspector must clear active_direct_agent for `newB`"
    );
    assert!(
        matches!(
            flow_composer_target(&app),
            ComposerTarget::ThreadFollowUp { .. }
        ),
        "Historical `sB` Inspector must route Composer to ThreadFollowUp, got: {:?}",
        flow_composer_target(&app)
    );
    assert!(
        !app.composer.display().contains("Unsent draft for newB"),
        "Historical `sB` Inspector must not carry `newB`'s unsent draft"
    );
    // Defense-in-depth: even if `active_direct_agent` still points to `newB` while historical
    // `sB` Execute Inspector is open, `flow_composer_target` must still short-circuit to ThreadFollowUp!
    app.active_direct_agent = Some(DirectAgentTarget {
        thread_id: detail_after.thread.id.clone(),
        target_kind: "worker".to_owned(),
        target_id: "asgn-h3".to_owned(),
        session_id: Some("newB".to_owned()),
        label: "sa-worker".to_owned(),
    });
    assert!(
        matches!(
            flow_composer_target(&app),
            ComposerTarget::ThreadFollowUp { .. }
        ),
        "flow_composer_target must NEVER fall back to active_direct_agent while historical Execute Inspector is open"
    );
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Follow-up from historical sB inspector");
    app.handle_event(key(KeyCode::Enter));
    let rev_reqs = app.drain_requests();
    assert!(
        !rev_reqs
            .iter()
            .any(|r| matches!(r, WorkerRequest::SendAgent { .. })),
        "Submitting inside historical `sB` Inspector must NEVER emit SendAgent to `newB`: {rev_reqs:?}"
    );
    assert!(
        rev_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SubmitRouter {
                thread_id: Some(tid),
                text,
                ..
            } if tid == "project:h3-rot" && text == "Follow-up from historical sB inspector"
        )),
        "Submitting inside historical `sB` Inspector must route to ThreadFollowUp: {rev_reqs:?}"
    );

    // 8. Defense-in-depth: cross-session `last_direct` (`session_id = Some("sB")`) attached to
    //    `newB`'s dossier must NOT render inside `newB`'s Execute subdoc / Inspector!
    app.close_inspector();
    if let Some(d) = app
        .snapshot
        .selected_thread_detail
        .as_mut()
        .map(Arc::make_mut)
        && let Some(dos) = d.task_dossier.as_mut()
        && let Some(asgn) = dos.assignment.as_mut()
    {
        asgn.last_direct = Some(DirectMessage {
            id: "dm-stale-sb".to_owned(),
            target_kind: "worker".to_owned(),
            target_id: "sB".to_owned(),
            session_id: Some("sB".to_owned()),
            text: "Question meant for sB".to_owned(),
            state: "answered".to_owned(),
            host_request_id: Some("hr-sb".to_owned()),
            error: None,
            created_at: 1_700_000_004_000,
            updated_at: 1_700_000_004_500,
            reply_text: Some("Stale reply from old sB".to_owned()),
            reply_turn_id: Some("wt-sb".to_owned()),
            answered_at: Some(1_700_000_004_500),
        });
    }
    app.open_inspector(detail_after.thread.id.clone(), 2, exec_new);
    let (_, newb_insp_lines) = render_lines(&mut app, 150, 50);
    let newb_insp_screen = newb_insp_lines.join("\n");
    assert!(
        !newb_insp_screen.contains("Stale reply from old sB")
            && !newb_insp_screen.contains("Question meant for sB")
            && !newb_insp_screen.contains("Latest direct message"),
        "Cross-session last_direct from `sB` must NEVER render inside `newB` Inspector:\n{newb_insp_screen}"
    );
}

// ============================================================================
// V12.3 UI/UX Upgrade Regression Tests
// ============================================================================

#[test]
fn v123_results_ack_decision_worker_column_zero_alignment() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v123-align", "v123-align", Some("align"), "paused");

    let mut trig = v12_step("t-1", StepStage::Trigger, "done", "User #U1", "Check align");
    trig.target_ref = Some("req-align-1".to_owned());
    trig.detail_text = Some("Check align".to_owned());

    let mut ack = v12_step("r-1", StepStage::Route, "done", "Router", "Ack preview");
    ack.is_ack = true;
    ack.secondary_ref = Some("m-ack-1".to_owned());
    ack.detail_text = Some("Ack first line.\n\nAck second paragraph.".to_owned());

    let mut exec = v12_step("e-1", StepStage::Execute, "paused", "Worker", "Working");
    exec.target_kind = "worker".to_owned();
    exec.target_ref = Some("ws-align-1".to_owned());
    exec.secondary_ref = Some("assign-align-1".to_owned());
    exec.parent_executor_id = Some("assign-align-1".to_owned());
    exec.executor_name = Some("sa-worker".to_owned());
    exec.executor_short_id = Some("e8bff0".to_owned());
    exec.task_title = Some("Align layout".to_owned());

    let mut rep = v12_step(
        "rep-1",
        StepStage::Report,
        "done",
        "Worker Report",
        "Halfway",
    );
    rep.target_kind = "report".to_owned();
    rep.target_ref = Some("r-align-1".to_owned());
    rep.parent_executor_id = Some("assign-align-1".to_owned());
    rep.executor_name = Some("sa-worker".to_owned());
    rep.executor_short_id = Some("e8bff0".to_owned());
    rep.task_title = Some("Align layout".to_owned());
    rep.semantic_kind = Some("progress".to_owned());
    rep.timestamp_ms = Some(1_700_000_020_000);

    let mut dec = v12_step("d-1", StepStage::Deliver, "done", "Decision", "Pick option");
    dec.target_kind = "deliver".to_owned();
    dec.target_ref = Some("m-dec-1".to_owned());
    dec.semantic_kind = Some("question".to_owned());
    dec.detail_text = Some("Decision line one.\n\nDecision option A.".to_owned());
    dec.timestamp_ms = Some(1_700_000_030_000);

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-align-1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "paused".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: None,
        steps: vec![trig, ack, exec, rep, dec],
        rollup: WorkflowRunRollup {
            paused: 1,
            decision_needed: true,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    let _ = render_lines(&mut app, 140, 48);
    let doc0 = results_doc_lines(&app);

    // All 3 top-level foldable nodes strictly start at column 0 (`▸` / `▾`).
    assert!(
        doc0.iter().any(|l| l.starts_with("▸ Router · Ack")),
        "Collapsed Router · Ack must align caret at col 0:\n{}",
        doc0.join("\n")
    );
    assert!(
        doc0.iter().any(|l| l.starts_with("▾ sa-worker #e8bff0")),
        "Expanded Worker group header must align caret at col 0:\n{}",
        doc0.join("\n")
    );
    assert!(
        doc0.iter().any(|l| l.starts_with("▾ ? Router · Decision")),
        "Expanded Router · Decision must align caret at col 0:\n{}",
        doc0.join("\n")
    );
    // Expanded children / body indent to column 2 (`  │ ` and `  ┃ `).
    assert!(
        doc0.iter()
            .any(|l| l.starts_with("  │ ") && l.contains("Halfway")),
        "Expanded Worker child must indent rail to col 2 (`  │ `):\n{}",
        doc0.join("\n")
    );
    assert!(
        doc0.iter()
            .any(|l| l.starts_with("  ┃ ") && l.contains("Decision line one.")),
        "Expanded Decision body must indent rail to col 2 (`  ┃ `):\n{}",
        doc0.join("\n")
    );

    // Expanding Ack places `▾ Router · Ack` at col 0 and body at col 2 (`  ┃ `).
    let ack_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::DetailAction(DetailActionKind::ToggleAck(_))))
        .expect("Ack hit rect");
    click_at(&mut app, ack_rect.x + 2, ack_rect.y);
    let _ = render_lines(&mut app, 140, 48);
    let doc1 = results_doc_lines(&app);
    assert!(
        doc1.iter().any(|l| l.starts_with("▾ Router · Ack")),
        "Expanded Router · Ack must keep caret at col 0:\n{}",
        doc1.join("\n")
    );
    assert!(
        doc1.iter()
            .any(|l| l.starts_with("  ┃ ") && l.contains("Ack second paragraph.")),
        "Expanded Ack body must indent rail to col 2 (`  ┃ `):\n{}",
        doc1.join("\n")
    );
}

#[test]
fn v123_spinner_frame_interval_80ms() {
    assert_eq!(
        SPINNER_FRAME_MS, 80,
        "Working spinner cadence must match native minicore-tui (80ms / 12.5 FPS)"
    );
    assert_eq!(spinner_glyph(0), SPINNER_FRAMES[0]);
    assert_eq!(spinner_glyph(79), SPINNER_FRAMES[0]);
    assert_eq!(spinner_glyph(80), SPINNER_FRAMES[1]);
    assert_eq!(spinner_glyph(160), SPINNER_FRAMES[2]);
    assert_eq!(spinner_glyph(799), SPINNER_FRAMES[9]);
    assert_eq!(spinner_glyph(800), SPINNER_FRAMES[0]);
}

#[test]
fn v123_tasks_and_triggers_drawer_preserve_results_scroll() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread(
        "project:v123-drawer",
        "v123-drawer",
        Some("drawer"),
        "review",
    );

    let mut runs = Vec::new();
    for seq in 1..=12usize {
        let mut trig = v12_step(
            &format!("t-{seq}"),
            StepStage::Trigger,
            "done",
            &format!("User #U{seq}"),
            &format!("Run {seq} prompt line 1\nRun {seq} prompt line 2"),
        );
        trig.detail_text = Some(format!("Run {seq} prompt line 1\nRun {seq} prompt line 2"));
        let mut del = v12_step(
            &format!("d-{seq}"),
            StepStage::Deliver,
            "done",
            "Final",
            &format!("Delivered answer for Run #{seq}"),
        );
        del.target_kind = "deliver".to_owned();
        del.target_ref = Some(format!("msg-fin-{seq}"));
        del.semantic_kind = Some("final".to_owned());
        del.detail_text = Some(format!(
            "Delivered answer for Run #{seq}.\n\nDetailed notes paragraph for Run #{seq}."
        ));
        runs.push(WorkflowRunRow {
            run_seq: seq,
            request_id: format!("req-drawer-{seq}"),
            user_seq: seq as i64,
            trigger_kind: "user".to_owned(),
            trigger_label: format!("User #U{seq}"),
            status: "done".to_owned(),
            started_at: 1_700_000_000_000 + (seq as i64) * 60_000,
            finished_at: Some(1_700_000_030_000 + (seq as i64) * 60_000),
            steps: vec![trig, del],
            rollup: WorkflowRunRollup {
                done: 1,
                ..empty_rollup()
            },
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        });
    }

    let rep_review = ReportRow {
        id: "rep-drawer-1".to_owned(),
        assignment_id: "asgn-drawer-1".to_owned(),
        session_id: "ws-drawer-1".to_owned(),
        turn_id: "wt-drawer-1".to_owned(),
        call_id: "c-drawer-1".to_owned(),
        kind: "ready".to_owned(),
        summary: "Ready for approval".to_owned(),
        evidence: json!({}),
        next_step: None,
        created_at: 1_700_000_100_000,
        revision: Some(1),
        source_message_id: Some("req-drawer-1".to_owned()),
        current: true,
        raw_kind: Some("ready".to_owned()),
        waiting_for: None,
        approvable: true,
        accepted: false,
    };
    let task1 = TaskFlowRow {
        id: "task-drawer-1".to_owned(),
        title: "Drawer task alpha".to_owned(),
        scope: "drawer".to_owned(),
        status: "review".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_100_000,
        revision: 1,
        assignment_id: Some("asgn-drawer-1".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-drawer-1".to_owned()),
        assignment_status: Some("ready".to_owned()),
        goal: "Ship drawer".to_owned(),
        acceptance: vec!["Scroll preserved".to_owned()],
        latest_report: Some(rep_review.clone()),
        worker_role: None,
        worker_label: None,
    };
    let task2 = TaskFlowRow {
        id: "task-drawer-2".to_owned(),
        title: "Drawer task beta".to_owned(),
        scope: "drawer".to_owned(),
        status: "in_progress".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_050_000,
        revision: 1,
        assignment_id: None,
        worker_profile: Some("sa-worker".to_owned()),
        session_id: None,
        assignment_status: None,
        goal: "Second task".to_owned(),
        acceptance: Vec::new(),
        latest_report: None,
        worker_role: None,
        worker_label: None,
    };
    let trig1 = ThreadTriggerRow {
        id: "trig-1".to_owned(),
        kind: "schedule".to_owned(),
        label: "Daily sync".to_owned(),
        spec_json: "{}".to_owned(),
        enabled: true,
        next_run_at: Some(1_700_003_600_000),
        last_fired_at: None,
        last_status: Some("ok".to_owned()),
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs,
        tasks: vec![task1, task2],
        reports: vec![rep_review],
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: vec![trig1],
    }));

    // 1. Manually scroll to a middle Run (`following == false`).
    let _ = render_lines(&mut app, 140, 36);
    app.results_doc.following = false;
    app.results_doc.scroll_top = 15;
    let _ = render_lines(&mut app, 140, 36);
    assert_eq!(app.results_doc.scroll_top, 15);
    assert!(!app.results_doc.following);
    let rebuilds_before = app.results_doc_rebuilds;

    // 2. Open `[Tasks]` drawer: fixed above RESULTS, zero RESULTS scroll reset & zero rebuild!
    let tasks_btn = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleTasksDrawer)
            )
        })
        .expect("Tasks toggle button");
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    let (_, lines_tasks) = render_lines(&mut app, 140, 36);
    let screen_tasks = lines_tasks.join("\n");
    assert_eq!(
        app.results_doc.scroll_top, 15,
        "Opening Tasks drawer must NEVER reset results_doc.scroll_top"
    );
    assert!(
        !app.results_doc.following,
        "Opening Tasks drawer must NEVER alter results_doc.following"
    );
    assert_eq!(
        app.results_doc_rebuilds, rebuilds_before,
        "Toggling Tasks drawer must cause ZERO RESULTS doc rebuilds"
    );
    assert!(!app.drawer_doc.area.is_empty());
    assert!(
        app.drawer_doc.area.bottom() <= app.results_doc.area.y,
        "Fixed drawer must render between Header and RESULTS viewport"
    );
    assert!(
        screen_tasks.contains("TASKS (2)")
            && screen_tasks.contains("Drawer task alpha")
            && screen_tasks.contains("[✓ Approve]"),
        "Tasks drawer must show tasks and action buttons:\n{screen_tasks}"
    );

    // 3. Open `[Triggers]` drawer too: still preserves results_doc.scroll_top == 15!
    let trig_btn = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleTriggersDrawer)
            )
        })
        .expect("Triggers toggle button");
    click_at(&mut app, trig_btn.x + 1, trig_btn.y);
    let (_, lines_both) = render_lines(&mut app, 140, 36);
    let screen_both = lines_both.join("\n");
    assert_eq!(app.results_doc.scroll_top, 15);
    assert!(!app.results_doc.following);
    assert_eq!(app.results_doc_rebuilds, rebuilds_before);
    assert!(
        screen_both.contains("TRIGGERS (1)") && screen_both.contains("Daily sync"),
        "Triggers drawer must render inside the fixed header drawer:\n{screen_both}"
    );

    // 4. Close both drawers: scroll_top remains 15.
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    click_at(&mut app, trig_btn.x + 1, trig_btn.y);
    let _ = render_lines(&mut app, 140, 36);
    assert_eq!(app.results_doc.scroll_top, 15);
    assert!(app.drawer_doc.area.is_empty());

    // 5. Tail-following (`following == true`) stays pinned to bottom when opening Tasks drawer
    //    and restores exact original `scroll_top` when closing!
    app.results_doc.jump_to_bottom();
    let _ = render_lines(&mut app, 140, 36);
    let tail_scroll_before = app.results_doc.scroll_top;
    assert!(app.results_doc.following);
    assert!(tail_scroll_before > 0);
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    let (_, tail_open_lines) = render_lines(&mut app, 140, 36);
    let tail_open_screen = tail_open_lines.join("\n");
    assert!(
        app.results_doc.following,
        "Tail-following RESULTS must remain following when Tasks drawer opens"
    );
    assert_eq!(app.results_doc.scroll_top, app.results_doc.max_scroll());
    assert!(
        tail_open_screen.contains("Delivered answer for Run #12"),
        "Latest bottom Run must stay visible while Tasks drawer is open:\n{tail_open_screen}"
    );
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    let _ = render_lines(&mut app, 140, 36);
    assert!(app.results_doc.following);
    assert_eq!(
        app.results_doc.scroll_top, tail_scroll_before,
        "Closing Tasks drawer while tail-following must restore exact pre-open scroll_top"
    );

    // 6. Opening drawer, manually scrolling to end (`following == false` at max_scroll), then
    //    closing drawer smoothly clamps to new max_scroll without jumping back to row 0.
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    let _ = render_lines(&mut app, 140, 36);
    app.results_doc.following = false;
    app.results_doc.scroll_top = app.results_doc.max_scroll();
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    let _ = render_lines(&mut app, 140, 36);
    assert_eq!(app.results_doc.scroll_top, app.results_doc.max_scroll());
    assert!(
        app.results_doc.scroll_top > 0,
        "Closing drawer from bottom must clamp smoothly, never jump to row 0"
    );

    // 7. Short terminals with Tasks drawer open: zero panic, RESULTS never collapses to 0 rows.
    click_at(&mut app, tasks_btn.x + 1, tasks_btn.y);
    // 7a. Very short detail views (100x14 and 80x14, body.height < 12 single-column mode):
    //     drawer auto-yields (`drawer_doc.area.is_empty()`) so RESULTS retains >= 1 row with zero panic.
    app.narrow_detail_open = true;
    app.flow_focus = FlowFocus::Results;
    let _ = render_lines(&mut app, 100, 14);
    assert!(app.drawer_doc.area.is_empty());
    assert!(
        app.results_doc.area.height >= 1,
        "RESULTS viewport must keep usable height on short 100x14 terminal, got {:?}",
        app.results_doc.area
    );
    let _ = render_lines(&mut app, 80, 14);
    assert!(app.drawer_doc.area.is_empty());
    assert!(
        app.results_doc.area.height >= 1,
        "RESULTS viewport must keep usable height on short 80x14 detail view, got {:?}",
        app.results_doc.area
    );
    // 7b. Wide split minimum-height threshold (100x15, body.height == 12): RESULTS >= 2 rows.
    let _ = render_lines(&mut app, 100, 15);
    assert!(
        app.is_wide_layout && app.results_doc.area.height >= 2,
        "Short wide 100x15 terminal must stay split and keep RESULTS >= 2 rows (wide={}, results={:?})",
        app.is_wide_layout,
        app.results_doc.area
    );
    // 7c. Short wide terminal (100x18) where drawer fits: bounded drawer + RESULTS >= 3 rows.
    let _ = render_lines(&mut app, 100, 18);
    assert!(
        !app.drawer_doc.area.is_empty()
            && app.drawer_doc.area.bottom() < app.results_doc.area.y
            && app.results_doc.area.height >= 3,
        "Short 100x18 terminal must bound drawer and keep RESULTS >= 3 rows (drawer={:?}, results={:?})",
        app.drawer_doc.area,
        app.results_doc.area
    );
}

#[test]
fn v123_universal_reply_to_chat_and_results_stays_in_chat() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let proj_tid = "project:xiaoman".to_owned();
    let thread = v12_test_thread(&proj_tid, "xiaoman", Some("xiaoman"), "paused");

    // --- Part A: Chat · All Messages universal Reply to all 4 message types ---
    app.all_chat_selected = true;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.chat_messages = vec![
        ChatMessage {
            id: "m-u1".to_owned(),
            seq: 1,
            user_seq: Some(12),
            direction: "user".to_owned(),
            text: "Build ledger backup".to_owned(),
            reply_to: None,
            task_id: None,
            report_id: None,
            kind: "user".to_owned(),
            created_at: 1_700_000_000_000,
            state: "done".to_owned(),
            parent_seq: None,
            parent_user_seq: None,
            parent_preview: None,
            parent_direction: None,
            parent_kind: None,
            thread_id: Some(proj_tid.clone()),
        },
        ChatMessage {
            id: "m-ack".to_owned(),
            seq: 2,
            user_seq: None,
            direction: "reply".to_owned(),
            text: "Got it, dispatching worker now.".to_owned(),
            reply_to: Some("m-u1".to_owned()),
            task_id: None,
            report_id: None,
            kind: "ack".to_owned(),
            created_at: 1_700_000_005_000,
            state: "done".to_owned(),
            parent_seq: Some(1),
            parent_user_seq: Some(12),
            parent_preview: Some("Build ledger backup".to_owned()),
            parent_direction: Some("user".to_owned()),
            parent_kind: Some("user".to_owned()),
            thread_id: Some(proj_tid.clone()),
        },
        ChatMessage {
            id: "m-dec".to_owned(),
            seq: 3,
            user_seq: None,
            direction: "reply".to_owned(),
            text: "Choose format A or B?".to_owned(),
            reply_to: Some("m-u1".to_owned()),
            task_id: None,
            report_id: None,
            kind: "question".to_owned(),
            created_at: 1_700_000_010_000,
            state: "done".to_owned(),
            parent_seq: Some(1),
            parent_user_seq: Some(12),
            parent_preview: Some("Build ledger backup".to_owned()),
            parent_direction: Some("user".to_owned()),
            parent_kind: Some("user".to_owned()),
            thread_id: Some(proj_tid.clone()),
        },
        ChatMessage {
            id: "m-u2".to_owned(),
            seq: 4,
            user_seq: Some(13),
            direction: "user".to_owned(),
            text: "Go with format A".to_owned(),
            reply_to: Some("m-dec".to_owned()),
            task_id: None,
            report_id: None,
            kind: "user".to_owned(),
            created_at: 1_700_000_015_000,
            state: "done".to_owned(),
            parent_seq: Some(3),
            parent_user_seq: None,
            parent_preview: Some("Choose format A or B?".to_owned()),
            parent_direction: Some("reply".to_owned()),
            parent_kind: Some("question".to_owned()),
            thread_id: Some(proj_tid.clone()),
        },
        ChatMessage {
            id: "m-fin".to_owned(),
            seq: 5,
            user_seq: None,
            direction: "reply".to_owned(),
            text: "Backup completed in format A.".to_owned(),
            reply_to: Some("m-u2".to_owned()),
            task_id: None,
            report_id: None,
            kind: "final".to_owned(),
            created_at: 1_700_000_020_000,
            state: "done".to_owned(),
            parent_seq: Some(4),
            parent_user_seq: Some(13),
            parent_preview: Some("Go with format A".to_owned()),
            parent_direction: Some("user".to_owned()),
            parent_kind: Some("user".to_owned()),
            thread_id: Some(proj_tid.clone()),
        },
    ];

    let (_, chat_lines) = render_lines(&mut app, 140, 52);
    let chat_screen = chat_lines.join("\n");
    assert!(
        chat_screen.contains("╭ ↩ #U12 · Build ledger backup")
            && chat_screen.contains("╭ ↩ Router · Decision · Choose format A or B?"),
        "Chat must render universal quote headers for both user and Router replies:\n{chat_screen}"
    );
    // All 4 message types expose StartReply actions in Chat.
    for expected_id in ["m-u1", "m-ack", "m-dec", "m-fin"] {
        assert!(
            app.chat.viewport.doc.inline_actions.iter().any(|a| {
                matches!(
                    &a.action,
                    DetailActionKind::StartReply { message_id, .. } if message_id == expected_id
                )
            }),
            "Chat must expose [↩ Reply] for message {expected_id}"
        );
    }

    // Click `[↩ Reply]` on Router · Ack -> Composer chip appears, Esc clears it.
    let ack_reply_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartReply { message_id, .. })
                    if message_id == "m-ack"
            )
        })
        .expect("Ack [↩ Reply] hit rect");
    click_at(&mut app, ack_reply_rect.x + 1, ack_reply_rect.y);
    assert_eq!(
        app.reply_target,
        Some(ReplyTarget {
            message_id: "m-ack".to_owned(),
            thread_id: Some(proj_tid.clone()),
            label: "Router · Ack".to_owned(),
            preview: "Got it, dispatching worker now.".to_owned(),
        })
    );
    let (_, chip_lines) = render_lines(&mut app, 140, 52);
    let chip_screen = chip_lines.join("\n");
    assert!(
        chip_screen.contains("↩ Reply to Router · Ack") && chip_screen.contains("[×]"),
        "Composer must render cancellable reply chip:\n{chip_screen}"
    );
    app.handle_event(key(KeyCode::Esc));
    assert!(
        app.reply_target.is_none(),
        "Esc must clear active reply_target"
    );

    // Keyboard `r` in Chat selects latest visible message into reply mode, `[×]` clears it.
    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Char('r')));
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-fin")
    );
    let _ = render_lines(&mut app, 140, 52);
    let clear_chip = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ComposerClearReply))
        .expect("[×] clear chip hit rect");
    click_at(&mut app, clear_chip.x + 1, clear_chip.y);
    assert!(app.reply_target.is_none());

    // Reply to project Decision from Chat and send -> emits SubmitRouter{thread_id, reply_to},
    // clears reply_target, STAYS in Chat · All Messages, and shows Thread delivery toast!
    let dec_reply_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartReply { message_id, .. })
                    if message_id == "m-dec"
            )
        })
        .expect("Decision [↩ Reply] hit rect");
    click_at(&mut app, dec_reply_rect.x + 1, dec_reply_rect.y);
    type_str(&mut app, "Approved option A");
    app.handle_event(key(KeyCode::Enter));
    assert!(app.reply_target.is_none());
    let reqs = app.drain_requests();
    let sent_mid = reqs
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SubmitRouter {
                message_id,
                text,
                thread_id,
                reply_to,
            } if text == "Approved option A"
                && thread_id.as_deref() == Some("project:xiaoman")
                && reply_to.as_deref() == Some("m-dec") =>
            {
                Some(message_id.clone())
            }
            _ => None,
        })
        .expect("SubmitRouter with thread_id and reply_to");
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: sent_mid,
        result: Ok(SendAck {
            delivery: "submitted".to_owned(),
            user_seq: Some(14),
            session_id: None,
            message_id: "m-new".to_owned(),
        }),
    });
    assert!(
        app.all_chat_selected,
        "Sending a quoted reply from Chat · All Messages must STAY in Chat · All Messages"
    );
    assert!(
        app.toast
            .as_ref()
            .is_some_and(|t| t.text.contains("Sent reply → project:xiaoman")),
        "Toast must confirm delivery to target Thread, got: {:?}",
        app.toast
    );

    // --- Part B: Thread · RESULTS quote header + universal Reply on User/Ack/Decision/Final ---
    let mut trig1 = v12_step(
        "t-r1",
        StepStage::Trigger,
        "done",
        "User #U12",
        "Start backup",
    );
    trig1.target_ref = Some("m-u1".to_owned());
    trig1.detail_text = Some("Start backup".to_owned());
    let mut ack1 = v12_step("a-r1", StepStage::Route, "done", "Router", "Ack msg");
    ack1.is_ack = true;
    ack1.secondary_ref = Some("m-ack".to_owned());
    ack1.detail_text = Some("Got it, dispatching worker now.".to_owned());
    let mut dec1 = v12_step("d-r1", StepStage::Deliver, "done", "Decision", "Pick A/B");
    dec1.target_kind = "deliver".to_owned();
    dec1.target_ref = Some("m-dec".to_owned());
    dec1.semantic_kind = Some("question".to_owned());
    dec1.detail_text = Some("Choose format A or B?".to_owned());
    let mut fin1 = v12_step("f-r1", StepStage::Deliver, "done", "Final", "Done A");
    fin1.target_kind = "deliver".to_owned();
    fin1.target_ref = Some("m-fin".to_owned());
    fin1.semantic_kind = Some("final".to_owned());
    fin1.detail_text = Some("Backup completed in format A.".to_owned());

    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "m-u1".to_owned(),
        user_seq: 12,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U12".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_020_000),
        steps: vec![trig1, ack1, dec1, fin1],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let mut trig2 = v12_step("t-r2", StepStage::Trigger, "done", "User #U13", "Follow-up");
    trig2.target_ref = Some("m-u2".to_owned());
    trig2.detail_text = Some("Follow-up on ack".to_owned());
    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "m-u2".to_owned(),
        user_seq: 13,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U13".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_030_000,
        finished_at: Some(1_700_000_040_000),
        steps: vec![trig2],
        rollup: empty_rollup(),
        reply_to: Some("m-ack".to_owned()),
        reply_to_preview: Some("Got it, dispatching worker now.".to_owned()),
        reply_to_label: Some("Router · Ack".to_owned()),
    };

    app.all_chat_selected = false;
    app.selected_thread_id = Some(proj_tid.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run1, run2],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    let (_, res_lines) = render_lines(&mut app, 140, 52);
    let res_screen = res_lines.join("\n");
    assert!(
        res_screen.contains("╭ ↩ Router · Ack · Got it, dispatching worker now."),
        "RESULTS Run User card must render quote header when run.reply_to is set:\n{res_screen}"
    );
    for expected_id in ["m-u1", "m-ack", "m-dec", "m-fin", "m-u2"] {
        assert!(
            app.results_doc.doc.inline_actions.iter().any(|a| {
                matches!(
                    &a.action,
                    DetailActionKind::StartReply { message_id, .. } if message_id == expected_id
                )
            }),
            "RESULTS must expose [↩ Reply] for message {expected_id}"
        );
    }
    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Char('r')));
    assert!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()) == Some("m-u2")
            && app.flow_focus == FlowFocus::Composer,
        "Pressing `r` in RESULTS must start reply to exact visible message `m-u2` and focus Composer, got: {:?}",
        app.reply_target
    );
}

#[test]
fn v123_process_and_results_to_from_clarify_and_paused_resolved() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v123-rel", "v123-rel", Some("rel"), "paused");

    let mut exec = v12_step("exec-1", StepStage::Execute, "paused", "Worker", "Work");
    exec.target_kind = "worker".to_owned();
    exec.target_ref = Some("ws-rel-1".to_owned());
    exec.secondary_ref = Some("assign-rel-1".to_owned());
    exec.parent_executor_id = Some("assign-rel-1".to_owned());
    exec.executor_name = Some("sa-worker".to_owned());
    exec.executor_short_id = Some("e8bff0".to_owned());
    exec.task_title = Some("Sync ledger".to_owned());

    let mut peer_out = v12_step("peer-out", StepStage::Peer, "done", "Peer", "Need schema?");
    peer_out.target_kind = "peer".to_owned();
    peer_out.parent_executor_id = Some("assign-rel-1".to_owned());
    peer_out.direction = Some("out".to_owned());
    peer_out.from_label = Some("sa-worker #e8bff0".to_owned());
    peer_out.to_label = Some("sa-worker #b2c3d4".to_owned());
    peer_out.semantic_kind = Some("ask".to_owned());
    peer_out.timestamp_ms = Some(1_700_000_010_000);

    let mut peer_in = v12_step("peer-in", StepStage::Peer, "done", "Peer", "Schema v3 OK");
    peer_in.target_kind = "peer".to_owned();
    peer_in.parent_executor_id = Some("assign-rel-1".to_owned());
    peer_in.direction = Some("in".to_owned());
    peer_in.from_label = Some("sa-worker #b2c3d4".to_owned());
    peer_in.to_label = Some("sa-worker #e8bff0".to_owned());
    peer_in.semantic_kind = Some("reply".to_owned());
    peer_in.timestamp_ms = Some(1_700_000_015_000);

    let mut rep_resolved = v12_step(
        "rep-old-paused",
        StepStage::Report,
        "done",
        "Worker Report · paused",
        "Need timezone convention",
    );
    rep_resolved.target_kind = "report".to_owned();
    rep_resolved.target_ref = Some("r-old-p".to_owned());
    rep_resolved.parent_executor_id = Some("assign-rel-1".to_owned());
    rep_resolved.executor_name = Some("sa-worker".to_owned());
    rep_resolved.executor_short_id = Some("e8bff0".to_owned());
    rep_resolved.to_label = Some("Router".to_owned());
    rep_resolved.semantic_kind = Some("paused".to_owned());
    rep_resolved.badge = Some("resolved".to_owned());
    rep_resolved.resolved = true;
    rep_resolved.timestamp_ms = Some(1_700_000_020_000);

    let mut clarify = v12_step(
        "clarify-1",
        StepStage::Peer,
        "done",
        "Router Clarify",
        "Use UTC timestamps",
    );
    clarify.target_kind = "clarify".to_owned();
    clarify.parent_executor_id = Some("assign-rel-1".to_owned());
    clarify.linked_report_id = Some("r-old-p".to_owned());
    clarify.direction = Some("in".to_owned());
    clarify.from_label = Some("Router".to_owned());
    clarify.to_label = Some("sa-worker #e8bff0".to_owned());
    clarify.semantic_kind = Some("clarify".to_owned());
    clarify.detail_text = Some("Use UTC timestamps for all ledgers.".to_owned());
    clarify.timestamp_ms = Some(1_700_000_025_000);

    let mut broadcast = v12_step(
        "bcast-1",
        StepStage::Peer,
        "done",
        "Router Broadcast",
        "Freeze schema changes",
    );
    broadcast.target_kind = "broadcast".to_owned();
    broadcast.parent_executor_id = Some("assign-rel-1".to_owned());
    broadcast.direction = Some("in".to_owned());
    broadcast.from_label = Some("Router".to_owned());
    broadcast.to_label = Some("sa-worker #e8bff0".to_owned());
    broadcast.semantic_kind = Some("broadcast".to_owned());
    broadcast.detail_text = Some("Freeze schema changes until release.".to_owned());
    broadcast.timestamp_ms = Some(1_700_000_028_000);

    let mut rep_active_paused = v12_step(
        "rep-live-paused",
        StepStage::Report,
        "paused",
        "Worker Report · paused",
        "Waiting for API key",
    );
    rep_active_paused.target_kind = "report".to_owned();
    rep_active_paused.target_ref = Some("r-live-p".to_owned());
    rep_active_paused.parent_executor_id = Some("assign-rel-1".to_owned());
    rep_active_paused.executor_name = Some("sa-worker".to_owned());
    rep_active_paused.executor_short_id = Some("e8bff0".to_owned());
    rep_active_paused.to_label = Some("Router".to_owned());
    rep_active_paused.semantic_kind = Some("paused".to_owned());
    rep_active_paused.resolved = false;
    rep_active_paused.timestamp_ms = Some(1_700_000_030_000);

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-rel-1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "paused".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: None,
        steps: vec![
            exec,
            peer_out,
            peer_in,
            rep_resolved,
            clarify,
            broadcast,
            rep_active_paused,
        ],
        rollup: WorkflowRunRollup {
            paused: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    let _ = render_lines(&mut app, 150, 56);
    let res_text = results_doc_lines(&app).join("\n");
    let proc_text = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");

    // 1. PROCESS shows clear bidirectional to/from, clarify, broadcast, resolved vs active paused.
    assert!(
        proc_text.contains("↗ to sa-worker #b2c3d4 (ask)")
            && proc_text.contains("↙ from sa-worker #b2c3d4 (reply)")
            && proc_text.contains("↙ from Router (clarify)")
            && proc_text.contains("↙ from Router (broadcast)")
            && proc_text.contains("✓ ↗ to Router (paused → resolved)")
            && proc_text.contains("⏸ ↗ to Router (paused)"),
        "PROCESS must render bidirectional to/from, clarify, broadcast, and resolved vs paused:\n{proc_text}"
    );

    // 2. RESULTS Worker group shows clarify, broadcast, resolved paused (calm) vs active paused (warning).
    assert!(
        res_text.contains("↙ from Router (clarify)")
            && res_text.contains("↙ from Router (broadcast)")
            && res_text.contains("✓ ↗ to Router (paused → resolved)")
            && res_text.contains("⏸ ↗ to Router (paused)"),
        "RESULTS Worker group must render clarify, broadcast, and paused -> resolved:\n{res_text}"
    );

    // Resolved paused row uses calm dim style (never warning), active paused uses warning style.
    let resolved_line = app
        .results_doc
        .doc
        .lines
        .iter()
        .find(|l| l.to_string().contains("paused → resolved"))
        .expect("resolved paused line");
    let active_line = app
        .results_doc
        .doc
        .lines
        .iter()
        .find(|l| l.to_string().contains("⏸ ↗ to Router (paused)"))
        .expect("active paused line");
    let resolved_span = resolved_line
        .spans
        .iter()
        .find(|s| s.content.contains("paused → resolved"))
        .expect("resolved span");
    let active_span = active_line
        .spans
        .iter()
        .find(|s| s.content.contains("⏸ ↗ to Router (paused)"))
        .expect("active span");
    assert_eq!(resolved_span.style, app.theme.styles.dim());
    assert_ne!(resolved_span.style, active_span.style);

    // Clicking `↙ from Router (clarify)` in RESULTS expands full clarify instruction body.
    let clarify_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleReportProgress(k))
                    if k.contains("clarify-1")
            )
        })
        .expect("RESULTS clarify row hit rect");
    click_at(&mut app, clarify_rect.x + 4, clarify_rect.y);
    let _ = render_lines(&mut app, 150, 56);
    let res_expanded = results_doc_lines(&app).join("\n");
    assert!(
        res_expanded.contains("Use UTC timestamps for all ledgers."),
        "Expanding clarify row in RESULTS must reveal full directive body:\n{res_expanded}"
    );

    // 3. stream.rs helper UUID prefix cleanup covers `Superagent helper report-<32-hex>`.
    let cleaned = clean_tool_summary(
        "agent.create",
        &format!("Superagent helper report-{U1}\nverify ledger"),
        "agent.create",
    );
    assert_eq!(cleaned, "verify ledger");
    assert!(!cleaned.contains(U1));
}

#[test]
fn v123_executor_footer_usage_and_cache_hit_rate() {
    // 1. JSON parsing of extended ContextTelemetry and UsageSummary.
    let ctx = ContextTelemetry::from_json(&json!({
        "model": "gpt-6.3-astra",
        "reasoning": "medium",
        "used_tokens": 72_000,
        "window_tokens": 272_000,
        "cache_read_tokens": 2_737_414,
        "cache_write_tokens": 512,
        "provider_input_tokens": 2_868_607,
        "provider_output_tokens": 10_709
    }))
    .expect("parsed ContextTelemetry");
    assert_eq!(ctx.cache_write_tokens, Some(512));
    assert_eq!(ctx.provider_input_tokens, Some(2_868_607));
    assert_eq!(ctx.provider_output_tokens, Some(10_709));

    let usage_full = UsageSummary::from_json(&json!({
        "requests": 65,
        "input_tokens": 131_193,
        "cache_read_tokens": 2_737_414,
        "cache_write_tokens": 0,
        "total_input_tokens": 2_868_607,
        "output_tokens": 10_709,
        "reasoning_tokens": 88,
        "cache_hit_pct": 95.4,
        "complete": true
    }))
    .expect("parsed UsageSummary");
    assert_eq!(usage_full.requests, 65);
    assert_eq!(usage_full.cache_hit_pct, Some(95.4));
    assert!(usage_full.complete);
    assert!(UsageSummary::from_json(&Value::Null).is_none());
    // M5-ui: requests == 0 or all token counts == 0 must return None; missing/null cache_hit_pct stays None.
    assert!(
        UsageSummary::from_json(&json!({
            "requests": 0,
            "input_tokens": 100,
            "total_input_tokens": 100,
            "output_tokens": 20,
            "cache_hit_pct": 50.0,
            "complete": true
        }))
        .is_none(),
        "requests == 0 must be rejected as None"
    );
    assert!(
        UsageSummary::from_json(&json!({
            "requests": 4,
            "input_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "total_input_tokens": 0,
            "output_tokens": 0,
            "reasoning_tokens": 0,
            "cache_hit_pct": null,
            "complete": false
        }))
        .is_none(),
        "All-zero token counts must be rejected as None"
    );
    let usage_no_cache = UsageSummary::from_json(&json!({
        "requests": 2,
        "input_tokens": 1_200,
        "total_input_tokens": 1_200,
        "output_tokens": 300,
        "cache_hit_pct": null,
        "complete": false
    }))
    .expect("valid usage without cache_hit_pct");
    assert_eq!(usage_no_cache.cache_hit_pct, None);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v123-usage", "v123-usage", Some("usage"), "running");
    let mut exec = v12_step("exec-u1", StepStage::Execute, "done", "Worker", "Work");
    exec.target_kind = "worker".to_owned();
    exec.target_ref = Some("ws-usage-1".to_owned());
    exec.secondary_ref = Some("asgn-usage-1".to_owned());

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-usage-1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_010_000),
        steps: vec![exec.clone()],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-usage-1".to_owned()),
        SessionTranscript {
            kind: "worker".to_owned(),
            session_id: "ws-usage-1".to_owned(),
            context: Some(ctx.clone()),
            usage_summary: Some(usage_full.clone()),
            ..SessionTranscript::default()
        },
    );
    app.open_inspector(thread.id.clone(), 1, exec.clone());

    // 2. Wide Worker Inspector footer shows model -> ctx -> in/out -> cache % directly after model,
    //    and Inspector header telemetry row also includes in/out & cache %.
    let (_, wide_lines) = render_lines(&mut app, 150, 32);
    let wide_footer = wide_lines.last().expect("footer row");
    let wide_screen = wide_lines.join("\n");
    assert!(
        wide_footer.contains("gpt-6.3-astra/medium")
            && wide_footer.contains("ctx 72.0k/272.0k (26%)")
            && wide_footer.contains("in 2.9M / out 10.7k")
            && wide_footer.contains("cache 95.4%"),
        "Wide Worker Inspector footer must show ctx, in/out, and cache hit rate behind model:\n{wide_footer}"
    );
    let model_pos = wide_footer.find("gpt-6.3-astra/medium").unwrap();
    let cache_pos = wide_footer.find("cache 95.4%").unwrap();
    assert!(
        cache_pos > model_pos,
        "Usage & cache rate must appear right after model name:\n{wide_footer}"
    );
    assert!(
        wide_screen.contains("in 2.9M / out 10.7k · cache 95.4%"),
        "Inspector inline telemetry header must include usage & cache rate:\n{wide_screen}"
    );

    // 3. Narrower footer gracefully drops ctx while keeping model + cache 95.4%.
    let (_, narrow_lines) = render_lines(&mut app, 82, 32);
    let narrow_footer = narrow_lines.last().expect("narrow footer");
    assert!(
        narrow_footer.contains("gpt-6.3-astra/medium") && narrow_footer.contains("cache 95.4%"),
        "Narrow footer must keep model and cache rate cleanly:\n{narrow_footer}"
    );

    // 4. Incomplete usage (`complete == false`) displays `~` prefix; `cache_hit_pct == None` never forges `0%`.
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-usage-1".to_owned()),
        SessionTranscript {
            kind: "worker".to_owned(),
            session_id: "ws-usage-1".to_owned(),
            context: Some(ctx.clone()),
            usage_summary: Some(UsageSummary {
                requests: 3,
                input_tokens: 120_000,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                total_input_tokens: 120_000,
                output_tokens: 3_200,
                reasoning_tokens: 0,
                cache_hit_pct: None,
                complete: false,
            }),
            ..SessionTranscript::default()
        },
    );
    let (_, partial_lines) = render_lines(&mut app, 150, 32);
    let partial_footer = partial_lines.last().expect("partial footer");
    assert!(
        partial_footer.contains("~in 120.0k / out 3.2k") && !partial_footer.contains("cache 0"),
        "Incomplete usage must show `~` prefix and NEVER forge `cache 0%` when cache_hit_pct is None:\n{partial_footer}"
    );

    // 5. Strict isolation: Worker with `usage_summary == None` must NEVER borrow Router's usage_summary!
    app.snapshot.session_transcripts.insert(
        ("router".to_owned(), "router".to_owned()),
        SessionTranscript {
            kind: "router".to_owned(),
            session_id: "router".to_owned(),
            usage_summary: Some(UsageSummary {
                requests: 10,
                input_tokens: 500_000,
                cache_read_tokens: 495_500,
                cache_write_tokens: 0,
                total_input_tokens: 500_000,
                output_tokens: 4_000,
                reasoning_tokens: 0,
                cache_hit_pct: Some(99.1),
                complete: true,
            }),
            ..SessionTranscript::default()
        },
    );
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-usage-1".to_owned()),
        SessionTranscript {
            kind: "worker".to_owned(),
            session_id: "ws-usage-1".to_owned(),
            context: Some(ctx),
            usage_summary: None,
            ..SessionTranscript::default()
        },
    );
    let (_, iso_lines) = render_lines(&mut app, 150, 32);
    let iso_footer = iso_lines.last().expect("isolated footer");
    assert!(
        iso_footer.contains("ctx 72.0k/272.0k (26%)")
            && !iso_footer.contains("99.1%")
            && !iso_footer.contains("in 0")
            && !iso_footer.contains("cache 0"),
        "Worker Inspector with usage_summary=None must NEVER borrow Router usage or forge zeros:\n{iso_footer}"
    );
}

#[test]
fn v123_audit_h5_reply_target_isolated_per_draft_target_and_migrated() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread_a = v12_test_thread("project:alpha", "alpha", Some("alpha"), "running");
    let mut exec_a = v12_step("exec-a", StepStage::Execute, "running", "Worker", "Work A");
    exec_a.target_kind = "worker".to_owned();
    exec_a.target_ref = Some("ws-alpha".to_owned());
    exec_a.secondary_ref = Some("asgn-alpha".to_owned());
    let mut trig_a = v12_step("trig-a", StepStage::Trigger, "done", "User #U1", "Prompt A");
    trig_a.target_ref = Some("m-alpha-1".to_owned());
    trig_a.detail_text = Some("Prompt A".to_owned());
    let run_a = WorkflowRunRow {
        run_seq: 1,
        request_id: "m-alpha-1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: None,
        steps: vec![trig_a, exec_a],
        rollup: WorkflowRunRollup {
            running: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let detail_a = Arc::new(ThreadWorkflowDetail {
        thread: thread_a.clone(),
        runs: vec![run_a],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    });

    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.threads = vec![thread_a.clone()];
    app.snapshot.selected_thread_detail = Some(detail_a);
    app.snapshot.chat_messages = vec![ChatMessage {
        id: "m-chat-1".to_owned(),
        seq: 1,
        user_seq: Some(1),
        direction: "user".to_owned(),
        text: "Chat hello".to_owned(),
        reply_to: None,
        task_id: None,
        report_id: None,
        kind: "user".to_owned(),
        created_at: 1_700_000_000_000,
        state: "done".to_owned(),
        parent_seq: None,
        parent_user_seq: None,
        parent_preview: None,
        parent_direction: None,
        parent_kind: None,
        thread_id: Some("req:chat-1".to_owned()),
    }];

    // 1. Seed draft "Draft B" in Chat · All Messages.
    app.select_all_chat(false);
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Draft B");

    // 2. Switch to Thread A and click [↩ Reply] on Thread A's message `m-alpha-1`.
    app.all_chat_selected = false;
    app.selected_thread_id = Some(thread_a.id.clone());
    app.sync_composer_draft_target();
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    let _ = render_lines(&mut app, 140, 40);
    let alpha_reply = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartReply { message_id, .. })
                    if message_id == "m-alpha-1"
            )
        })
        .expect("Thread A [↩ Reply] hit rect");
    click_at(&mut app, alpha_reply.x + 1, alpha_reply.y);
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-alpha-1")
    );

    // 3. Switch back to Chat · All Messages and press Enter to submit "Draft B":
    //    MUST NOT carry Thread A's reply_target!
    app.select_all_chat(false);
    assert!(
        app.reply_target.is_none(),
        "Switching to Chat must isolate away Thread A's reply_target"
    );
    assert_eq!(app.composer.text(), "Draft B");
    app.flow_focus = FlowFocus::Composer;
    app.handle_event(key(KeyCode::Enter));
    let chat_reqs = app.drain_requests();
    assert!(
        chat_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SubmitRouter {
                text,
                thread_id: None,
                reply_to: None,
                ..
            } if text == "Draft B"
        )),
        "Chat submit must emit reply_to: None without Thread A leakage: {chat_reqs:?}"
    );

    // 4. Set a reply + draft in Chat, switch to Thread A (Thread A's reply restores!),
    //    then switch back to Chat (Chat's reply + draft both restore!).
    let _ = render_lines(&mut app, 140, 40);
    let chat_reply = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartReply { message_id, .. })
                    if message_id == "m-chat-1"
            )
        })
        .expect("Chat [↩ Reply] hit rect");
    click_at(&mut app, chat_reply.x + 1, chat_reply.y);
    type_str(&mut app, "Chat quoted draft");
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-chat-1")
    );

    // Switch to Thread A -> Thread A's saved reply_target (`m-alpha-1`) restores cleanly!
    app.all_chat_selected = false;
    app.selected_thread_id = Some(thread_a.id.clone());
    app.sync_composer_draft_target();
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-alpha-1"),
        "Thread A's own reply_target must be preserved across Chat round-trip"
    );

    // Switch back to Chat -> Chat's saved reply_target (`m-chat-1`) and draft both restore!
    app.select_all_chat(false);
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-chat-1")
    );
    assert_eq!(app.composer.text(), "Chat quoted draft");

    // 5. Switch to Thread A then Direct Worker -> reply_target isolated to None and never sent!
    app.all_chat_selected = false;
    app.selected_thread_id = Some(thread_a.id.clone());
    app.sync_composer_draft_target();
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-alpha-1")
    );
    app.active_direct_agent = Some(minicore_ext_superagent::ui::DirectAgentTarget {
        thread_id: thread_a.id.clone(),
        target_kind: "worker".to_owned(),
        target_id: "asgn-alpha".to_owned(),
        session_id: Some("ws-alpha".to_owned()),
        label: "sa-worker".to_owned(),
    });
    app.sync_composer_draft_target();
    assert!(
        app.reply_target.is_none(),
        "Direct Worker mode must isolate reply_target to None"
    );
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Direct ping");
    app.handle_event(key(KeyCode::Enter));
    let direct_reqs = app.drain_requests();
    assert!(
        direct_reqs
            .iter()
            .any(|r| matches!(r, WorkerRequest::SendAgent { text, .. } if text == "Direct ping"))
            && !direct_reqs
                .iter()
                .any(|r| matches!(r, WorkerRequest::SubmitRouter { .. })),
        "Direct Worker submit must emit SendAgent without touching Router reply_target: {direct_reqs:?}"
    );
    app.active_direct_agent = None;
    app.sync_composer_draft_target();
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-alpha-1"),
        "Leaving Direct Worker must restore Thread A's saved reply_target"
    );

    // 6. Promote/migrate thread ID -> active & saved reply_target migrate cleanly to new project ID.
    app.apply_worker_event(WorkerEvent::PromoteThreadResult {
        thread_id: "project:alpha".to_owned(),
        scope: "alpha-v2".to_owned(),
        result: Ok(json!({ "thread_id": "project:alpha-v2" })),
    });
    assert_eq!(
        app.reply_target
            .as_ref()
            .and_then(|rt| rt.thread_id.as_deref()),
        Some("project:alpha-v2"),
        "migrate_thread_id must update reply_target.thread_id to new canonical Thread ID"
    );
}

#[test]
fn v123_audit_m6_direct_run_never_exposes_reply_or_shortcut() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:direct-only", "direct-only", Some("direct"), "done");

    let mut trig = v12_step("t-dir", StepStage::Trigger, "done", "Direct", "Direct q");
    trig.target_kind = "direct_message".to_owned();
    trig.target_ref = Some("dm-1".to_owned());
    trig.detail_text = Some("Direct question to worker".to_owned());

    let mut exec = v12_step("e-dir", StepStage::Execute, "done", "Worker", "Answered");
    exec.target_kind = "worker".to_owned();
    exec.target_ref = Some("ws-dir-1".to_owned());
    exec.secondary_ref = Some("asgn-dir-1".to_owned());
    exec.badge = Some("answered".to_owned());

    let mut del = v12_step(
        "d-dir",
        StepStage::Deliver,
        "done",
        "Direct Reply",
        "Answer",
    );
    del.target_kind = "direct_reply".to_owned();
    del.target_ref = Some("dm-1".to_owned());
    del.semantic_kind = Some("direct".to_owned());
    del.detail_text = Some("Direct worker answer body.".to_owned());

    let direct_run = WorkflowRunRow {
        run_seq: 1,
        request_id: "dm-1".to_owned(),
        user_seq: 0,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_010_000),
        steps: vec![trig, exec, del],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![direct_run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    let (_, lines) = render_lines(&mut app, 140, 40);
    let screen = lines.join("\n");
    assert!(
        !app.results_doc
            .doc
            .inline_actions
            .iter()
            .any(|a| matches!(a.action, DetailActionKind::StartReply { .. })),
        "Direct Run must NEVER register public StartReply inline actions"
    );
    assert!(
        !screen.contains("[↩ Reply]") && !screen.contains("[↩]"),
        "Direct Run must NEVER render [↩ Reply] chrome:\n{screen}"
    );

    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Char('r')));
    assert!(
        app.reply_target.is_none(),
        "Pressing `r` on a Direct-only Thread must NEVER produce an illegal reply_target"
    );
    assert_eq!(app.flow_focus, FlowFocus::Results);
}

#[test]
fn v123_audit_m7_attention_run_final_reply_and_multi_ack_exact_identity() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:m7-ack", "m7-ack", Some("m7"), "paused");

    let mut trig = v12_step("t-m7", StepStage::Trigger, "done", "User #U1", "Start M7");
    trig.target_ref = Some("m-u-m7".to_owned());
    trig.detail_text = Some("Start M7".to_owned());

    // Two distinct public Ack steps on the same Run!
    let mut ack1 = v12_step(
        "ack-step-1",
        StepStage::Route,
        "done",
        "Router",
        "First ack",
    );
    ack1.is_ack = true;
    ack1.secondary_ref = Some("m-ack-first".to_owned());
    ack1.detail_text = Some("First ack dispatching worker A.".to_owned());
    ack1.timestamp_ms = Some(1_700_000_005_000);

    let mut ack2 = v12_step(
        "ack-step-2",
        StepStage::Deliver,
        "done",
        "Router",
        "Second ack",
    );
    ack2.is_ack = true;
    ack2.target_kind = "deliver".to_owned();
    ack2.target_ref = Some("m-ack-second".to_owned());
    ack2.semantic_kind = Some("ack".to_owned());
    ack2.detail_text = Some("Second ack adding worker B.".to_owned());
    ack2.timestamp_ms = Some(1_700_000_008_000);

    // Plus a paused worker (rollup_has_attention == true) AND a public Router · Final deliver!
    let mut exec_p = v12_step("exec-p", StepStage::Execute, "paused", "Worker", "Paused");
    exec_p.target_kind = "worker".to_owned();
    exec_p.target_ref = Some("ws-m7-p".to_owned());
    exec_p.secondary_ref = Some("asgn-m7-p".to_owned());

    let mut fin = v12_step(
        "fin-m7",
        StepStage::Deliver,
        "done",
        "Final",
        "Partial final summary",
    );
    fin.target_kind = "deliver".to_owned();
    fin.target_ref = Some("m-fin-attn".to_owned());
    fin.semantic_kind = Some("final".to_owned());
    fin.detail_text = Some("Partial final summary while worker B waits.".to_owned());
    fin.timestamp_ms = Some(1_700_000_020_000);

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "m-u-m7".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "paused".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: None,
        steps: vec![trig, ack1, ack2, exec_p, fin],
        rollup: WorkflowRunRollup {
            paused: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    let (_, lines) = render_lines(&mut app, 140, 48);
    let screen = lines.join("\n");

    // 1. Even with `rollup_has_attention == true` (`paused: 1`), public Final MUST expose `[↩ Reply]`!
    let fin_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartReply { message_id, label, .. })
                    if message_id == "m-fin-attn" && label == "Router · Final"
            )
        })
        .expect("Attention Run Final must still expose clickable [↩ Reply]");
    click_at(&mut app, fin_rect.x + 1, fin_rect.y);
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-fin-attn")
    );

    // 2. Both distinct Ack steps render independently with exact message_id & preview!
    //    Verified end-to-end via real SQLite `Store` + `ReadOnlyLedger::thread_workflow_detail`
    //    writing 2 real `kind = "ack"` public replies on an async-dispatched Run.
    let _ = screen;
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("m7_multi_ack.sqlite");
    let store = Store::open(&db_path).unwrap();
    store.submit(U1, "Launch parallel workers for M7").unwrap();
    store.claim(&router_ctx("claim-m7-ack"), 8).unwrap();
    let src = store.source(&router_ctx("src-m7-ack"), U1).unwrap();
    let task = store
        .create_task(
            "M7 Multi-Ack Task",
            "Verify two public acks retain exact message IDs",
            &Value::Null,
            "m7-scope",
            &src,
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assign_src = store.source(&router_ctx("src-m7-assign"), U1).unwrap();
    let _assign = store
        .create_assignment(&tid, "rust-worker", &assign_src, "Run worker A")
        .unwrap();
    let ack1_val = store
        .reply(
            &router_ctx("ack-m7-1"),
            U1,
            "First ack dispatching worker A.",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    let ack1_id = ack1_val["id"].as_str().unwrap().to_owned();
    let ack2_val = store
        .reply(
            &router_ctx("ack-m7-2"),
            U1,
            "Second ack adding worker B.",
            "ack",
            Some(&tid),
            None,
            None,
        )
        .unwrap();
    let ack2_id = ack2_val["id"].as_str().unwrap().to_owned();
    assert_ne!(ack1_id, ack2_id);

    let ledger = ReadOnlyLedger::open(&db_path).unwrap();
    let threads = ledger.flow_threads().unwrap();
    assert!(!threads.is_empty(), "Real Store must project a Thread");
    let real_thread_id = threads[0].id.clone();
    let real_detail = ledger
        .thread_workflow_detail(&real_thread_id)
        .unwrap()
        .expect("Real ThreadWorkflowDetail present");
    assert_eq!(real_detail.runs.len(), 1);
    let real_ack_steps: Vec<&WorkflowStepRow> = real_detail.runs[0]
        .steps
        .iter()
        .filter(|s| matches!(s.stage, StepStage::Route | StepStage::Deliver) && s.is_ack)
        .collect();
    assert_eq!(
        real_ack_steps.len(),
        2,
        "Real Store projection must emit 2 distinct Ack steps (Route + Deliver): {:?}",
        real_detail.runs[0].steps
    );
    assert_eq!(real_ack_steps[0].stage, StepStage::Route);
    assert_eq!(
        real_ack_steps[0].secondary_ref.as_deref(),
        Some(ack1_id.as_str())
    );
    assert_eq!(real_ack_steps[1].stage, StepStage::Deliver);
    assert_eq!(
        real_ack_steps[1].target_ref.as_deref(),
        Some(ack2_id.as_str())
    );

    let mut real_app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    real_app.selected_thread_id = Some(real_thread_id);
    real_app.process_pane_mode = ProcessPaneMode::Collapsed;
    real_app.snapshot.loaded = true;
    real_app.snapshot.ledger_ok = true;
    real_app.snapshot.threads = threads;
    real_app.snapshot.selected_thread_detail = Some(Arc::new(real_detail));

    let (_, real_lines) = render_lines(&mut real_app, 140, 48);
    let real_screen = real_lines.join("\n");
    assert!(
        real_screen.contains("First ack dispatching worker A.")
            && real_screen.contains("Second ack adding worker B."),
        "Real Store multi-Ack projection must render both distinct Ack blocks:\n{real_screen}"
    );
    let ack1_rect = real_app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartReply { message_id, .. })
                    if message_id == &ack1_id
            )
        })
        .expect("Real Store First Ack [↩ Reply] hit rect");
    click_at(&mut real_app, ack1_rect.x + 1, ack1_rect.y);
    assert_eq!(
        real_app
            .reply_target
            .as_ref()
            .map(|rt| (rt.message_id.as_str(), rt.preview.as_str())),
        Some((ack1_id.as_str(), "First ack dispatching worker A."))
    );

    let _ = render_lines(&mut real_app, 140, 48);
    let ack2_rect = real_app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::StartReply { message_id, .. })
                    if message_id == &ack2_id
            )
        })
        .expect("Real Store Second Ack [↩ Reply] hit rect");
    click_at(&mut real_app, ack2_rect.x + 1, ack2_rect.y);
    assert_eq!(
        real_app
            .reply_target
            .as_ref()
            .map(|rt| (rt.message_id.as_str(), rt.preview.as_str())),
        Some((ack2_id.as_str(), "Second ack adding worker B."))
    );
}

#[test]
fn v123_audit_l1_r_shortcut_checks_viewport_visibility_in_results_and_chat() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:l1-vis", "l1-vis", Some("l1"), "done");

    // Part A: RESULTS — focused Ack on Run #1 scrolled off-screen; `r` picks visible Run #10!
    let mut runs = Vec::new();
    for seq in 1..=10usize {
        let mut trig = v12_step(
            &format!("t-l1-{seq}"),
            StepStage::Trigger,
            "done",
            &format!("User #U{seq}"),
            &format!("Run {seq} prompt\nSecond line for Run {seq}"),
        );
        trig.target_ref = Some(format!("m-u-l1-{seq}"));
        trig.detail_text = Some(format!("Run {seq} prompt\nSecond line for Run {seq}"));

        let mut ack = v12_step(
            &format!("a-l1-{seq}"),
            StepStage::Route,
            "done",
            "Router",
            &format!("Ack {seq}"),
        );
        ack.is_ack = true;
        ack.secondary_ref = Some(format!("m-ack-l1-{seq}"));
        ack.detail_text = Some(format!("Ack for run {seq}."));

        let mut fin = v12_step(
            &format!("f-l1-{seq}"),
            StepStage::Deliver,
            "done",
            "Final",
            &format!("Final {seq}"),
        );
        fin.target_kind = "deliver".to_owned();
        fin.target_ref = Some(format!("m-fin-l1-{seq}"));
        fin.semantic_kind = Some("final".to_owned());
        fin.detail_text = Some(format!("Final answer for run {seq}."));

        runs.push(WorkflowRunRow {
            run_seq: seq,
            request_id: format!("m-u-l1-{seq}"),
            user_seq: seq as i64,
            trigger_kind: "user".to_owned(),
            trigger_label: format!("User #U{seq}"),
            status: "done".to_owned(),
            started_at: 1_700_000_000_000 + (seq as i64) * 60_000,
            finished_at: Some(1_700_000_010_000 + (seq as i64) * 60_000),
            steps: vec![trig, ack, fin],
            rollup: WorkflowRunRollup {
                done: 1,
                ..empty_rollup()
            },
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        });
    }

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Collapsed;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs,
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    let _ = render_lines(&mut app, 140, 24);
    // Focus Run #1's Ack at the top, then scroll RESULTS all the way down so Run #1 is off-screen.
    app.results_focused_action = Some("ack:m-u-l1-1".to_owned());
    app.results_doc.jump_to_bottom();
    let _ = render_lines(&mut app, 140, 24);
    assert!(app.results_doc.scroll_top > 10);

    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Char('r')));
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-fin-l1-10"),
        "Pressing `r` in RESULTS must skip off-screen focused Run #1 Ack and pick visible Run #10 Final"
    );

    // Part B: Chat · All Messages — highlighted `m-c1` scrolled off-screen; `r` picks visible `m-c12`!
    app.snapshot.chat_messages = (1..=12i64)
        .map(|i| ChatMessage {
            id: format!("m-c{i}"),
            seq: i,
            user_seq: Some(i),
            direction: "user".to_owned(),
            text: format!("Chat line {i} alpha\nChat line {i} beta"),
            reply_to: None,
            task_id: None,
            report_id: None,
            kind: "user".to_owned(),
            created_at: 1_700_000_000_000 + i * 10_000,
            state: "done".to_owned(),
            parent_seq: None,
            parent_user_seq: None,
            parent_preview: None,
            parent_direction: None,
            parent_kind: None,
            thread_id: Some(format!("req:c{i}")),
        })
        .collect();
    app.select_all_chat(false);
    app.chat.highlighted_message_id = Some("m-c1".to_owned());
    app.chat.viewport.jump_to_bottom();
    let _ = render_lines(&mut app, 140, 24);
    assert!(app.chat.viewport.scroll_top > 10);

    app.flow_focus = FlowFocus::Results;
    app.handle_event(key(KeyCode::Char('r')));
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-c12"),
        "Pressing `r` in Chat must skip off-screen highlighted `m-c1` and pick visible `m-c12`"
    );

    // Part C: Long public reply whose middle body is visible while its `[↩ Reply]` button
    //         scrolled below the viewport (and an earlier message's `[↩ Reply]` is visible above).
    //         Pressing `r` MUST pick the visible long reply (`m-long-fin`), NOT the earlier message!
    let long_thread = v12_test_thread("project:l1-long", "l1-long", Some("l1-long"), "done");
    let mut short_trig = v12_step("t-s1", StepStage::Trigger, "done", "User #U1", "Short Q1");
    short_trig.target_ref = Some("m-short-u1".to_owned());
    short_trig.detail_text = Some("Short Q1".to_owned());
    let mut short_fin = v12_step("f-s1", StepStage::Deliver, "done", "Final", "Short A1");
    short_fin.target_kind = "deliver".to_owned();
    short_fin.target_ref = Some("m-short-fin".to_owned());
    short_fin.semantic_kind = Some("final".to_owned());
    short_fin.detail_text = Some("Short answer 1.".to_owned());
    let run_short = WorkflowRunRow {
        run_seq: 1,
        request_id: "m-short-u1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_005_000),
        steps: vec![short_trig, short_fin],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let long_body = (1..=32)
        .map(|i| format!("Long final detail paragraph line {i:02} with analysis."))
        .collect::<Vec<_>>()
        .join("\n\n");
    let mut long_trig = v12_step("t-l2", StepStage::Trigger, "done", "User #U2", "Long Q2");
    long_trig.target_ref = Some("m-long-u2".to_owned());
    long_trig.detail_text = Some("Long Q2".to_owned());
    let mut long_fin = v12_step("f-l2", StepStage::Deliver, "done", "Final", "Long A2");
    long_fin.target_kind = "deliver".to_owned();
    long_fin.target_ref = Some("m-long-fin".to_owned());
    long_fin.semantic_kind = Some("final".to_owned());
    long_fin.detail_text = Some(long_body.clone());
    let run_long = WorkflowRunRow {
        run_seq: 2,
        request_id: "m-long-u2".to_owned(),
        user_seq: 2,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U2".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_060_000,
        finished_at: Some(1_700_000_080_000),
        steps: vec![long_trig, long_fin],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    let mut long_app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    long_app.selected_thread_id = Some(long_thread.id.clone());
    long_app.process_pane_mode = ProcessPaneMode::Collapsed;
    long_app.snapshot.loaded = true;
    long_app.snapshot.ledger_ok = true;
    long_app.snapshot.threads = vec![long_thread.clone()];
    long_app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: long_thread,
        runs: vec![run_short.clone(), run_long],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    let _ = render_lines(&mut long_app, 140, 24);
    let long_fin_span = long_app
        .results_doc
        .doc
        .reply_message_spans
        .iter()
        .find(|(_, _, rt)| rt.message_id == "m-long-fin")
        .map(|(s, e, _)| (*s, *e))
        .expect("Long final span recorded");
    let short_fin_btn_row = long_app
        .results_doc
        .doc
        .inline_actions
        .iter()
        .find(|a| matches!(&a.action, DetailActionKind::StartReply { message_id, .. } if message_id == "m-short-fin"))
        .map(|a| a.row)
        .expect("Short final [↩ Reply] row");
    let vis_rows = long_app.results_doc.visible_content_rows();
    // Position viewport so `short_fin_btn_row` is visible near top AND `long_fin`'s top body rows
    // are visible inside the viewport, while `long_fin`'s closing `[↩ Reply]` row is BELOW viewport!
    long_app.results_doc.following = false;
    long_app.results_doc.scroll_top = short_fin_btn_row;
    let _ = render_lines(&mut long_app, 140, 24);
    let view_end = long_app.results_doc.scroll_top + vis_rows;
    assert!(
        long_fin_span.0 < view_end && long_fin_span.1 > view_end,
        "Expected long final body visible while its bottom button is off-screen: span={long_fin_span:?}, view={}..{view_end}",
        long_app.results_doc.scroll_top
    );
    long_app.flow_focus = FlowFocus::Results;
    long_app.handle_event(key(KeyCode::Char('r')));
    assert_eq!(
        long_app
            .reply_target
            .as_ref()
            .map(|rt| rt.message_id.as_str()),
        Some("m-long-fin"),
        "Pressing `r` while reading long reply middle body must quote `m-long-fin`, not earlier `m-short-fin`"
    );

    // Part D: Mixed Public Run #1 + long Direct Run #2; scroll so ONLY Direct Run #2 rows are visible.
    //         Pressing `r` MUST be a strict no-op (never fall back off-screen to Public Run #1!).
    let mixed_thread = v12_test_thread("project:l1-mixed", "l1-mixed", Some("l1-mix"), "done");
    let mut dir_trig = v12_step("t-dm", StepStage::Trigger, "done", "Direct", "Direct q");
    dir_trig.target_kind = "direct_message".to_owned();
    dir_trig.target_ref = Some("dm-l1".to_owned());
    dir_trig.detail_text = Some("Direct prompt to worker".to_owned());
    let mut dir_del = v12_step(
        "d-dm",
        StepStage::Deliver,
        "done",
        "Direct Reply",
        "Direct a",
    );
    dir_del.target_kind = "direct_reply".to_owned();
    dir_del.target_ref = Some("dm-l1".to_owned());
    dir_del.semantic_kind = Some("direct".to_owned());
    dir_del.detail_text = Some(long_body);
    let run_direct = WorkflowRunRow {
        run_seq: 2,
        request_id: "dm-l1".to_owned(),
        user_seq: 0,
        trigger_kind: "direct".to_owned(),
        trigger_label: "Direct → Worker".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_090_000,
        finished_at: Some(1_700_000_100_000),
        steps: vec![dir_trig, dir_del],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let mut mixed_app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    mixed_app.selected_thread_id = Some(mixed_thread.id.clone());
    mixed_app.process_pane_mode = ProcessPaneMode::Collapsed;
    mixed_app.snapshot.loaded = true;
    mixed_app.snapshot.ledger_ok = true;
    mixed_app.snapshot.threads = vec![mixed_thread.clone()];
    mixed_app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: mixed_thread,
        runs: vec![run_short, run_direct],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    let _ = render_lines(&mut mixed_app, 140, 24);
    mixed_app.results_doc.jump_to_bottom();
    let _ = render_lines(&mut mixed_app, 140, 24);
    let last_pub_end = mixed_app
        .results_doc
        .doc
        .reply_message_spans
        .iter()
        .map(|(_, e, _)| *e)
        .max()
        .unwrap_or(0);
    assert!(
        mixed_app.results_doc.scroll_top >= last_pub_end,
        "Viewport must show only Direct Run rows (scroll_top={} < last_pub_end={last_pub_end})",
        mixed_app.results_doc.scroll_top
    );
    mixed_app.flow_focus = FlowFocus::Results;
    mixed_app.handle_event(key(KeyCode::Char('r')));
    assert!(
        mixed_app.reply_target.is_none(),
        "Pressing `r` when only Direct Run rows are visible MUST be a no-op, got: {:?}",
        mixed_app.reply_target
    );
}

#[test]
fn v123_audit_h5_async_rejection_conflict_migration_retry_and_mismatch_block() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread_a = v12_test_thread("project:alpha", "alpha", Some("alpha"), "done");
    let thread_b = v12_test_thread("project:beta", "beta", Some("beta"), "done");
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.threads = vec![thread_a.clone(), thread_b.clone()];
    app.snapshot.chat_messages = vec![
        ChatMessage {
            id: "m-alpha-src".to_owned(),
            seq: 1,
            user_seq: Some(1),
            direction: "user".to_owned(),
            text: "Alpha prompt".to_owned(),
            reply_to: None,
            task_id: None,
            report_id: None,
            kind: "user".to_owned(),
            created_at: 1_700_000_000_000,
            state: "done".to_owned(),
            parent_seq: None,
            parent_user_seq: None,
            parent_preview: None,
            parent_direction: None,
            parent_kind: None,
            thread_id: Some("project:alpha".to_owned()),
        },
        ChatMessage {
            id: "m-beta-src".to_owned(),
            seq: 2,
            user_seq: Some(2),
            direction: "user".to_owned(),
            text: "Beta prompt".to_owned(),
            reply_to: None,
            task_id: None,
            report_id: None,
            kind: "user".to_owned(),
            created_at: 1_700_000_010_000,
            state: "done".to_owned(),
            parent_seq: None,
            parent_user_seq: None,
            parent_preview: None,
            parent_direction: None,
            parent_kind: None,
            thread_id: Some("project:beta".to_owned()),
        },
    ];

    // 1. Chat async interleaved rejection:
    //    Quote Project A + send "Body A" -> before receipt, quote Project B + type "Body B"
    //    -> A is Rejected -> Composer MUST keep only "Body B" + B's quote, A stays isolated
    //    in `rejected_reply_conflicts`, and Enter sends only "Body B" with `reply_to == Some("m-beta-src")`!
    app.select_all_chat(false);
    app.reply_target = Some(ReplyTarget {
        message_id: "m-alpha-src".to_owned(),
        thread_id: Some("project:alpha".to_owned()),
        label: "#U1".to_owned(),
        preview: "Alpha prompt".to_owned(),
    });
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Body A");
    app.handle_event(key(KeyCode::Enter));
    let reqs_a = app.drain_requests();
    let mid_a = reqs_a
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SubmitRouter {
                message_id,
                text,
                thread_id,
                reply_to,
            } if text == "Body A"
                && thread_id.as_deref() == Some("project:alpha")
                && reply_to.as_deref() == Some("m-alpha-src") =>
            {
                Some(message_id.clone())
            }
            _ => None,
        })
        .expect("Initial SubmitRouter for Body A");

    // Before receipt arrives, user starts quoting Project B and types "Body B".
    app.reply_target = Some(ReplyTarget {
        message_id: "m-beta-src".to_owned(),
        thread_id: Some("project:beta".to_owned()),
        label: "#U2".to_owned(),
        preview: "Beta prompt".to_owned(),
    });
    type_str(&mut app, "Body B");

    // Now A returns Rejected!
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: mid_a,
        result: Err("quoted message belongs to a different thread".to_owned()),
    });
    assert_eq!(
        app.composer.text(),
        "Body B",
        "Rejected A must NEVER append into active draft B"
    );
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-beta-src"),
        "Active draft B quote must remain untouched"
    );
    assert_eq!(app.rejected_reply_conflicts.len(), 1);
    assert_eq!(app.rejected_reply_conflicts[0].text, "Body A");
    assert_eq!(
        app.rejected_reply_conflicts[0].draft_key,
        DraftTargetKey::RouterNewThread
    );
    assert_eq!(
        app.rejected_reply_conflicts[0]
            .reply_target
            .as_ref()
            .map(|rt| rt.message_id.as_str()),
        Some("m-alpha-src")
    );
    assert!(
        app.toast.as_ref().is_some_and(|t| {
            t.level == ToastLevel::Warning
                && t.text.contains(
                    "Previous reply to #U1 rejected; kept separate from your current draft",
                )
        }),
        "Conflict must emit clear Warning toast, got: {:?}",
        app.toast
    );

    // Conflict bar MUST render visibly above Composer with real clickable [↩ Restore] & [× Dismiss]!
    let (_, conflict_lines) = render_lines(&mut app, 140, 40);
    let conflict_screen = conflict_lines.join("\n");
    assert!(
        conflict_screen.contains("! Rejected draft (#U1)")
            && conflict_screen.contains("Body A")
            && conflict_screen.contains("[↩ Restore]")
            && conflict_screen.contains("[× Dismiss]"),
        "Conflict recovery bar must render visibly above Composer:\n{conflict_screen}"
    );

    // Clicking [↩ Restore] while Draft B is still active MUST losslessly swap A <-> B!
    let restore_a_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ComposerRestoreRejectedConflict(0)))
        .expect("[↩ Restore] hit rect for Body A");
    click_at(&mut app, restore_a_rect.x + 1, restore_a_rect.y);
    assert_eq!(app.composer.text(), "Body A");
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-alpha-src")
    );
    assert_eq!(app.rejected_reply_conflicts.len(), 1);
    assert_eq!(app.rejected_reply_conflicts[0].text, "Body B");
    assert_eq!(
        app.rejected_reply_conflicts[0]
            .reply_target
            .as_ref()
            .map(|rt| rt.message_id.as_str()),
        Some("m-beta-src")
    );

    // Re-render & click [↩ Restore] again -> losslessly swaps back to Draft B!
    let (_, swapped_lines) = render_lines(&mut app, 140, 40);
    let swapped_screen = swapped_lines.join("\n");
    assert!(
        swapped_screen.contains("! Rejected draft (#U2)") && swapped_screen.contains("Body B"),
        "Swapped conflict bar must surface preserved Draft B:\n{swapped_screen}"
    );
    let restore_b_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ComposerRestoreRejectedConflict(0)))
        .expect("[↩ Restore] hit rect for Body B");
    click_at(&mut app, restore_b_rect.x + 1, restore_b_rect.y);
    assert_eq!(app.composer.text(), "Body B");
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-beta-src")
    );
    assert_eq!(app.rejected_reply_conflicts.len(), 1);
    assert_eq!(app.rejected_reply_conflicts[0].text, "Body A");

    // Submitting B now emits strictly Body B with reply_to = Some("m-beta-src").
    app.handle_event(key(KeyCode::Enter));
    let reqs_b = app.drain_requests();
    assert!(
        reqs_b.iter().any(|r| matches!(
            r,
            WorkerRequest::SubmitRouter {
                text,
                thread_id,
                reply_to,
                ..
            } if text == "Body B"
                && thread_id.as_deref() == Some("project:beta")
                && reply_to.as_deref() == Some("m-beta-src")
        )),
        "Draft B submit must send cleanly without Body A contamination: {reqs_b:?}"
    );

    // With Composer empty, clicking [↩ Restore] restores Body A + quote A and removes the conflict!
    let _ = render_lines(&mut app, 140, 40);
    let restore_a_final = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ComposerRestoreRejectedConflict(0)))
        .expect("[↩ Restore] hit rect for Body A after B sent");
    click_at(&mut app, restore_a_final.x + 1, restore_a_final.y);
    assert!(app.rejected_reply_conflicts.is_empty());
    assert_eq!(app.composer.text(), "Body A");
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-alpha-src")
    );
    // Pressing Enter now accurately sends restored Body A with A's thread & reply_to!
    app.handle_event(key(KeyCode::Enter));
    let reqs_a2 = app.drain_requests();
    let mid_a2 = reqs_a2
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SubmitRouter {
                message_id,
                text,
                thread_id,
                reply_to,
            } if text == "Body A"
                && thread_id.as_deref() == Some("project:alpha")
                && reply_to.as_deref() == Some("m-alpha-src") =>
            {
                Some(message_id.clone())
            }
            _ => None,
        })
        .expect("Restored Body A must submit with exact project:alpha and m-alpha-src");

    // Trigger one more conflict, then click [× Dismiss] to clear the conflict bar cleanly!
    app.reply_target = Some(ReplyTarget {
        message_id: "m-beta-src".to_owned(),
        thread_id: Some("project:beta".to_owned()),
        label: "#U2".to_owned(),
        preview: "Beta prompt".to_owned(),
    });
    type_str(&mut app, "Keep B draft");
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: mid_a2,
        result: Err("quoted message belongs to a different thread".to_owned()),
    });
    assert_eq!(app.rejected_reply_conflicts.len(), 1);
    let _ = render_lines(&mut app, 140, 40);
    let dismiss_rect = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ComposerDismissRejectedConflict(0)))
        .expect("[× Dismiss] hit rect for conflict bar");
    click_at(&mut app, dismiss_rect.x + 1, dismiss_rect.y);
    assert!(app.rejected_reply_conflicts.is_empty());
    assert_eq!(app.composer.text(), "Keep B draft");
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-beta-src")
    );
    assert!(
        app.toast
            .as_ref()
            .is_some_and(|t| t.level == ToastLevel::Info && t.text == "Dismissed rejected draft"),
        "Dismiss click must emit Info toast, got: {:?}",
        app.toast
    );
    let (_, after_dismiss_lines) = render_lines(&mut app, 140, 40);
    let after_dismiss_screen = after_dismiss_lines.join("\n");
    assert!(
        !after_dismiss_screen.contains("! Rejected draft")
            && !after_dismiss_screen.contains("[↩ Restore]"),
        "Dismissed conflict bar must disappear on next render:\n{after_dismiss_screen}"
    );
    app.composer.clear();
    app.reply_target = None;

    // 2. In-flight migration -> Unconfirmed -> RetryUnconfirmed -> Rejected restore preserves
    //    exact `origin_draft_key`, migrated `thread_id`, `reply_target`, and `reply_to`!
    app.reply_target = Some(ReplyTarget {
        message_id: "m-upg-src".to_owned(),
        thread_id: Some("req:upg-1".to_owned()),
        label: "Router · Ack".to_owned(),
        preview: "Working on upgrade".to_owned(),
    });
    type_str(&mut app, "Retryable reply");
    app.handle_event(key(KeyCode::Enter));
    let upg_reqs = app.drain_requests();
    let mid_upg = upg_reqs
        .iter()
        .find_map(|r| match r {
            WorkerRequest::SubmitRouter {
                message_id,
                text,
                thread_id,
                reply_to,
            } if text == "Retryable reply"
                && thread_id.as_deref() == Some("req:upg-1")
                && reply_to.as_deref() == Some("m-upg-src") =>
            {
                Some(message_id.clone())
            }
            _ => None,
        })
        .expect("Initial SubmitRouter for upgrade reply");

    // Promote thread while send is in-flight!
    app.apply_worker_event(WorkerEvent::PromoteThreadResult {
        thread_id: "req:upg-1".to_owned(),
        scope: "upgraded".to_owned(),
        result: Ok(json!({ "thread_id": "project:upgraded" })),
    });
    // Transport timeout -> Unconfirmed preserves origin_draft_key & migrated reply_target!
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: mid_upg.clone(),
        result: Err("ipc transport timeout waiting for receipt".to_owned()),
    });
    assert_eq!(app.local_unconfirmed.len(), 1);
    assert_eq!(
        app.local_unconfirmed[0].origin_draft_key,
        DraftTargetKey::RouterNewThread
    );
    assert_eq!(
        app.local_unconfirmed[0].thread_id.as_deref(),
        Some("project:upgraded")
    );
    assert_eq!(
        app.local_unconfirmed[0]
            .reply_target
            .as_ref()
            .and_then(|rt| rt.thread_id.as_deref()),
        Some("project:upgraded")
    );

    // RetryUnconfirmed MUST keep original UUID, migrated thread_id, and exact reply_to!
    let _ = render_lines(&mut app, 140, 48);
    let retry_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::RetryUnconfirmed(id)) if id == &mid_upg
            )
        })
        .expect("Unconfirmed [Retry same ID] hit rect in Chat");
    click_at(&mut app, retry_rect.x + 1, retry_rect.y);
    let retry_reqs = app.drain_requests();
    assert!(
        retry_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SubmitRouter {
                message_id,
                text,
                thread_id,
                reply_to,
            } if message_id == &mid_upg
                && text == "Retryable reply"
                && thread_id.as_deref() == Some("project:upgraded")
                && reply_to.as_deref() == Some("m-upg-src")
        )),
        "RetryUnconfirmed must preserve original UUID, migrated thread_id, and reply_to: {retry_reqs:?}"
    );

    // If retry is Rejected while Chat slot is empty -> restores into Chat with migrated reply_target!
    app.apply_worker_event(WorkerEvent::SendResult {
        target_kind: "router".to_owned(),
        target_id: "router".to_owned(),
        message_id: mid_upg,
        result: Err("rejected: invalid reply_to state".to_owned()),
    });
    assert_eq!(app.composer.text(), "Retryable reply");
    assert_eq!(
        app.reply_target
            .as_ref()
            .map(|rt| (rt.message_id.as_str(), rt.thread_id.as_deref())),
        Some(("m-upg-src", Some("project:upgraded")))
    );

    // 3. Mismatched `reply_target` on ThreadFollowUp MUST block send (never silently drop quote)!
    app.all_chat_selected = false;
    app.selected_thread_id = Some("project:alpha".to_owned());
    app.sync_composer_draft_target();
    app.reply_target = Some(ReplyTarget {
        message_id: "m-beta-src".to_owned(),
        thread_id: Some("project:beta".to_owned()),
        label: "#U2".to_owned(),
        preview: "Beta prompt".to_owned(),
    });
    app.flow_focus = FlowFocus::Composer;
    type_str(&mut app, "Must block mismatched quote");
    app.handle_event(key(KeyCode::Enter));
    let blocked_reqs = app.drain_requests();
    assert!(
        blocked_reqs
            .iter()
            .all(|r| !matches!(r, WorkerRequest::SubmitRouter { .. })),
        "Mismatched ThreadFollowUp reply_target must block SubmitRouter: {blocked_reqs:?}"
    );
    assert_eq!(app.composer.text(), "Must block mismatched quote");
    assert_eq!(
        app.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
        Some("m-beta-src"),
        "Blocked submit must preserve reply_target until user presses Esc"
    );
    assert!(
        app.toast.as_ref().is_some_and(|t| {
            t.level == ToastLevel::Warning
                && t.text
                    .contains("Reply target belongs to another thread — press Esc to clear quote")
        }),
        "Blocked submit must show mismatch Warning toast, got: {:?}",
        app.toast
    );
    // Clearing quote with Esc unblocks clean submission on project:alpha!
    app.handle_event(key(KeyCode::Esc));
    assert!(app.reply_target.is_none());
    app.handle_event(key(KeyCode::Enter));
    let unblocked_reqs = app.drain_requests();
    assert!(
        unblocked_reqs.iter().any(|r| matches!(
            r,
            WorkerRequest::SubmitRouter {
                text,
                thread_id,
                reply_to: None,
                ..
            } if text == "Must block mismatched quote"
                && thread_id.as_deref() == Some("project:alpha")
        )),
        "After Esc clears quote, Enter must submit cleanly: {unblocked_reqs:?}"
    );
}

#[test]
fn v124_process_mouse_wheel_scrolls_independently_without_switching_thread() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let th_a = v12_test_thread("project:v124-whl-a", "Wheel Alpha", Some("whl-a"), "done");
    let th_b = v12_test_thread("project:v124-whl-b", "Wheel Beta", Some("whl-b"), "done");

    let mut runs = Vec::new();
    for i in 1..=8usize {
        let mut trig = v12_step(
            &format!("t-{i}"),
            StepStage::Trigger,
            "done",
            &format!("User #U{i}"),
            &format!("Prompt #{i}"),
        );
        trig.timestamp_ms = Some(1_700_000_000_000 + (i as i64) * 10_000);
        let mut exec = v12_step(
            &format!("exec-{i}"),
            StepStage::Execute,
            "done",
            "Worker",
            "Done",
        );
        exec.target_kind = "worker".to_owned();
        exec.parent_executor_id = Some(format!("asgn-{i}"));
        exec.executor_role = Some("dev".to_owned());
        exec.executor_label = Some(format!("Dev·Task{i}"));
        exec.executor_short_id = Some(format!("aa000{i}"));
        exec.task_title = Some(format!("Feature #{i}"));
        exec.timestamp_ms = Some(1_700_000_001_000 + (i as i64) * 10_000);
        let mut deliv = v12_step(
            &format!("deliv-{i}"),
            StepStage::Deliver,
            "done",
            "Final",
            &format!("Final answer #{i}\n\nParagraph A for run {i}\nParagraph B for run {i}"),
        );
        deliv.detail_text = Some(format!(
            "Final answer #{i}\n\nParagraph A for run {i}\nParagraph B for run {i}"
        ));
        deliv.timestamp_ms = Some(1_700_000_005_000 + (i as i64) * 10_000);
        runs.push(WorkflowRunRow {
            run_seq: i,
            request_id: format!("req-whl-{i}"),
            user_seq: i as i64,
            trigger_kind: "user".to_owned(),
            trigger_label: format!("User #U{i}"),
            status: "done".to_owned(),
            started_at: 1_700_000_000_000 + (i as i64) * 10_000,
            finished_at: Some(1_700_000_005_000 + (i as i64) * 10_000),
            steps: vec![trig, exec, deliv],
            rollup: WorkflowRunRollup {
                done: 1,
                ..empty_rollup()
            },
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        });
    }

    app.selected_thread_id = Some(th_a.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![th_a.clone(), th_b];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread: th_a.clone(),
        runs,
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.results_doc.scroll_top = 0;
    app.results_doc.following = false;
    app.process_doc.scroll_top = 0;
    app.process_doc.following = false;

    let _ = render_lines(&mut app, 140, 30);
    assert!(app.results_doc.max_scroll() > 0);
    assert!(app.process_doc.max_scroll() > 0);
    let initial_target = flow_composer_target(&app);

    // 1. Default wheel Down over PROCESS scrolls by 3 lines without touching RESULTS or Thread.
    let px = app.process_doc.area.x + 4;
    let py = app.process_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: px,
        row: py,
        modifiers: KeyModifiers::NONE,
    }));
    assert_eq!(
        app.process_doc.scroll_top,
        3.min(app.process_doc.max_scroll())
    );
    assert_eq!(app.results_doc.scroll_top, 0);
    assert_eq!(app.selected_thread_id.as_deref(), Some(th_a.id.as_str()));
    assert_eq!(flow_composer_target(&app), initial_target);

    // 2. Alt+wheel Down over PROCESS scrolls by 9 lines.
    let before_alt = app.process_doc.scroll_top;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: px,
        row: py,
        modifiers: KeyModifiers::ALT,
    }));
    assert_eq!(
        app.process_doc.scroll_top,
        (before_alt + 9).min(app.process_doc.max_scroll())
    );
    assert_eq!(app.results_doc.scroll_top, 0);

    // 3. Wheel Down over RESULTS scrolls ONLY RESULTS, leaving PROCESS scroll intact.
    let proc_pos = app.process_doc.scroll_top;
    let rx = app.results_doc.area.x + 4;
    let ry = app.results_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: rx,
        row: ry,
        modifiers: KeyModifiers::NONE,
    }));
    assert_eq!(
        app.results_doc.scroll_top,
        3.min(app.results_doc.max_scroll())
    );
    assert_eq!(app.process_doc.scroll_top, proc_pos);
    assert_eq!(app.selected_thread_id.as_deref(), Some(th_a.id.as_str()));
}

#[test]
fn v124_process_executor_group_fold_session_child_and_tree_key_navigation() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread(
        "project:v124-tree",
        "Multi-Worker Tree",
        Some("tree"),
        "in_progress",
    );

    // Historical Run #1: settled done Execute with 1 peer + 1 report (defaults collapsed in SmartDefault).
    let mut r1_exec = v12_step("r1-exec", StepStage::Execute, "done", "Worker", "Done");
    r1_exec.target_kind = "worker".to_owned();
    r1_exec.target_ref = Some("ws-r1".to_owned());
    r1_exec.secondary_ref = Some("asgn-r1".to_owned());
    r1_exec.parent_executor_id = Some("asgn-r1".to_owned());
    r1_exec.executor_role = Some("dev".to_owned());
    r1_exec.executor_label = Some("Dev·基础".to_owned());
    r1_exec.executor_short_id = Some("111aaa".to_owned());
    r1_exec.task_title = Some("Foundation".to_owned());
    let mut r1_peer = v12_step("r1-peer", StepStage::Peer, "done", "Peer", "R1_HIDDEN_PEER");
    r1_peer.parent_executor_id = Some("asgn-r1".to_owned());
    r1_peer.direction = Some("out".to_owned());
    r1_peer.to_label = Some("Reviewer #adc513".to_owned());
    r1_peer.semantic_kind = Some("ask".to_owned());
    let mut r1_rep = v12_step(
        "r1-rep",
        StepStage::Report,
        "done",
        "Ready",
        "R1_HIDDEN_REPORT",
    );
    r1_rep.parent_executor_id = Some("asgn-r1".to_owned());
    r1_rep.semantic_kind = Some("ready".to_owned());
    r1_rep.to_label = Some("Router".to_owned());

    // Latest Run #2:
    // - Worker A (running) -> defaults EXPANDED showing Session + Peer + Report!
    // - Worker B (done) -> defaults COLLAPSED showing `(2 peer · 1 report)`!
    let mut r2_exec_a = v12_step(
        "r2-exec-a",
        StepStage::Execute,
        "running",
        "Worker",
        "Running",
    );
    r2_exec_a.target_kind = "worker".to_owned();
    r2_exec_a.target_ref = Some("ws-r2-a".to_owned());
    r2_exec_a.secondary_ref = Some("asgn-r2-a".to_owned());
    r2_exec_a.parent_executor_id = Some("asgn-r2-a".to_owned());
    r2_exec_a.executor_role = Some("dev".to_owned());
    r2_exec_a.executor_label = Some("Dev·日历".to_owned());
    r2_exec_a.executor_short_id = Some("268d70".to_owned());
    r2_exec_a.task_title = Some("Calendar Sync".to_owned());
    let mut r2_a_peer = v12_step("r2-a-peer", StepStage::Peer, "done", "Peer", "R2A_PEER_ASK");
    r2_a_peer.parent_executor_id = Some("asgn-r2-a".to_owned());
    r2_a_peer.direction = Some("out".to_owned());
    r2_a_peer.to_label = Some("Reviewer #adc513".to_owned());
    r2_a_peer.semantic_kind = Some("ask".to_owned());
    let mut r2_a_rep = v12_step(
        "r2-a-rep",
        StepStage::Report,
        "done",
        "Progress",
        "R2A_PROGRESS",
    );
    r2_a_rep.parent_executor_id = Some("asgn-r2-a".to_owned());
    r2_a_rep.semantic_kind = Some("progress".to_owned());
    r2_a_rep.to_label = Some("Router".to_owned());

    let mut r2_exec_b = v12_step("r2-exec-b", StepStage::Execute, "done", "Worker", "Done");
    r2_exec_b.target_kind = "worker".to_owned();
    r2_exec_b.target_ref = Some("ws-r2-b".to_owned());
    r2_exec_b.secondary_ref = Some("asgn-r2-b".to_owned());
    r2_exec_b.parent_executor_id = Some("asgn-r2-b".to_owned());
    r2_exec_b.executor_role = Some("reviewer".to_owned());
    r2_exec_b.executor_label = Some("Reviewer".to_owned());
    r2_exec_b.executor_short_id = Some("adc513".to_owned());
    r2_exec_b.task_title = Some("Independent Review".to_owned());
    let mut r2_b_p1 = v12_step("r2-b-p1", StepStage::Peer, "done", "Peer", "R2B_PEER_ONE");
    r2_b_p1.parent_executor_id = Some("asgn-r2-b".to_owned());
    r2_b_p1.direction = Some("in".to_owned());
    r2_b_p1.from_label = Some("Dev·日历 #268d70".to_owned());
    r2_b_p1.semantic_kind = Some("ask".to_owned());
    let mut r2_b_p2 = v12_step("r2-b-p2", StepStage::Peer, "done", "Peer", "R2B_PEER_TWO");
    r2_b_p2.parent_executor_id = Some("asgn-r2-b".to_owned());
    r2_b_p2.direction = Some("out".to_owned());
    r2_b_p2.to_label = Some("Dev·日历 #268d70".to_owned());
    r2_b_p2.semantic_kind = Some("reply".to_owned());
    let mut r2_b_rep = v12_step(
        "r2-b-rep",
        StepStage::Report,
        "done",
        "Ready",
        "R2B_READY_REP",
    );
    r2_b_rep.parent_executor_id = Some("asgn-r2-b".to_owned());
    r2_b_rep.semantic_kind = Some("ready".to_owned());
    r2_b_rep.to_label = Some("Router".to_owned());

    let run1 = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-tree-1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: Some(1_700_000_010_000),
        steps: vec![r1_exec, r1_peer, r1_rep],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };
    let run2 = WorkflowRunRow {
        run_seq: 2,
        request_id: "req-tree-2".to_owned(),
        user_seq: 2,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U2".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_020_000,
        finished_at: None,
        steps: vec![
            r2_exec_a, r2_a_peer, r2_a_rep, r2_exec_b, r2_b_p1, r2_b_p2, r2_b_rep,
        ],
        rollup: WorkflowRunRollup {
            running: 1,
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.flow_focus = FlowFocus::Process;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.router_status.session_overlays.insert(
        "ws-r2-a".to_owned(),
        SessionLiveOverlay {
            host_status: Some("running".to_owned()),
            live_activity: Some("Running cargo test".to_owned()),
            tool_count: Some(3),
            session_live: Some(true),
            ..SessionLiveOverlay::default()
        },
    );
    app.snapshot.session_transcripts.insert(
        ("worker".to_owned(), "ws-r2-a".to_owned()),
        SessionTranscript {
            kind: "worker".to_owned(),
            session_id: "ws-r2-a".to_owned(),
            items: vec![minicore_ext_superagent::ui::StreamItem {
                kind: minicore_ext_superagent::ui::StreamItemKind::Assistant {
                    model: Some("claude-sonnet-4".to_owned()),
                    text: "V124_WORKER_A_TRANSCRIPT".to_owned(),
                    reasoning: None,
                    partial: false,
                },
                position: Some(1),
                timestamp_ms: Some(1_700_000_025_000),
            }],
            ..SessionTranscript::default()
        },
    );
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run1, run2],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    // 1. SmartDefault initial state: Run #1 Execute collapsed, Run #2 running Worker A expanded,
    //    Run #2 done Worker B collapsed with child count summary `(2 peer · 1 report)`.
    let _ = render_lines(&mut app, 150, 52);
    let proc0: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !proc0.contains("R1_HIDDEN_PEER")
            && !proc0.contains("R1_HIDDEN_REPORT")
            && proc0.contains("1 peer · 1 report"),
        "Historical Run #1 Execute must default collapsed with count summary:\n{proc0}"
    );
    assert!(
        proc0.contains("Session")
            && proc0.contains("Running cargo test")
            && proc0.contains("R2A_PEER_ASK")
            && proc0.contains("R2A_PROGRESS"),
        "Latest Run #2 running Worker A must default expanded with Session + Peer + Report:\n{proc0}"
    );
    assert!(
        !proc0.contains("R2B_PEER_ONE")
            && !proc0.contains("R2B_READY_REP")
            && proc0.contains("2 peer · 1 report"),
        "Latest Run #2 done Worker B must default collapsed with (2 peer · 1 report):\n{proc0}"
    );

    // 2. Click Worker A's Session child -> expands inline execution transcript without affecting children.
    let sess_a_rect = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::ToggleProcessSessionInline { step_id, .. })
                    if step_id == "r2-exec-a"
            )
        })
        .expect("Worker A Session child rect");
    click_at(&mut app, sess_a_rect.x + 2, sess_a_rect.y);
    let _ = render_lines(&mut app, 150, 52);
    let proc_sess: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_sess.contains("V124_WORKER_A_TRANSCRIPT") && proc_sess.contains("R2A_PEER_ASK"),
        "Expanding Session child must splice inline transcript while keeping Peer children:\n{proc_sess}"
    );

    // 3. Tree keyboard navigation on collapsed Worker B: `→` expands, `→` descends to Session,
    //    `↓` moves to Peer, `f` opens Full Inspector for Worker B via `exec_step_id`,
    //    `←` jumps back to Worker B Execute header, `←` collapses Worker B!
    let idx_b = app
        .flow_nodes
        .iter()
        .position(|n| n.is_exec_group && n.step_id.as_deref() == Some("r2-exec-b"))
        .expect("Worker B exec group node");
    app.selected_flow_node = idx_b;
    app.handle_event(key(KeyCode::Right));
    let _ = render_lines(&mut app, 150, 52);
    let proc_b_open: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_b_open.contains("R2B_PEER_ONE") && proc_b_open.contains("R2B_READY_REP"),
        "Pressing Right on collapsed Worker B must expand its children:\n{proc_b_open}"
    );
    // Second `→` descends into 1st child (Session).
    app.handle_event(key(KeyCode::Right));
    assert!(
        matches!(
            &app.flow_nodes[app.selected_flow_node].action,
            DetailActionKind::ToggleProcessSessionInline { step_id, .. } if step_id == "r2-exec-b"
        ),
        "Pressing Right on expanded Execute must descend into Session child"
    );
    // `↓` moves to Peer child `r2-b-p1`.
    app.handle_event(key(KeyCode::Down));
    assert_eq!(
        app.flow_nodes[app.selected_flow_node].step_id.as_deref(),
        Some("r2-b-p1")
    );
    assert_eq!(
        app.flow_nodes[app.selected_flow_node]
            .exec_step_id
            .as_deref(),
        Some("r2-exec-b")
    );
    // `f` on Peer child penetrates to owning Execute (`r2-exec-b`) Full Inspector!
    app.handle_event(key(KeyCode::Char('f')));
    assert_eq!(
        app.inspector.as_ref().map(|i| i.step.id.as_str()),
        Some("r2-exec-b"),
        "Pressing `f` on Peer child must open owning Execute Full Inspector"
    );
    app.handle_event(key(KeyCode::Esc));
    assert!(app.inspector.is_none());

    // `←` on collapsed Peer child jumps straight back to parent Execute (`r2-exec-b`)!
    app.handle_event(key(KeyCode::Left));
    assert!(
        app.flow_nodes[app.selected_flow_node].is_exec_group
            && app.flow_nodes[app.selected_flow_node].step_id.as_deref() == Some("r2-exec-b"),
        "Pressing Left on collapsed child must jump cursor back to parent Execute node"
    );
    // Second `←` collapses Worker B!
    app.handle_event(key(KeyCode::Left));
    let _ = render_lines(&mut app, 150, 52);
    let proc_b_closed: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !proc_b_closed.contains("R2B_PEER_ONE"),
        "Second Left on Execute must collapse the group:\n{proc_b_closed}"
    );

    // 4. `[` jumps backward to previous group node (`r2-exec-a`); `]` jumps forward back to `r2-exec-b`.
    app.handle_event(key(KeyCode::Char('[')));
    assert_eq!(
        app.flow_nodes[app.selected_flow_node].step_id.as_deref(),
        Some("r2-exec-a")
    );
    app.handle_event(key(KeyCode::Char(']')));
    assert_eq!(
        app.flow_nodes[app.selected_flow_node].step_id.as_deref(),
        Some("r2-exec-b")
    );

    // 5. `Ctrl+O` in `FlowFocus::Process` cycles `SmartDefault -> ExpandedAll -> Collapsed -> SmartDefault`
    //    without ever rebuilding `RESULTS`!
    // Pin spinner frame deterministically so rebuild checks isolate PROCESS fold caching from 80ms ticks.
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 52);
    let res_rebuilds_before = app.results_doc_rebuilds;
    assert_eq!(app.process_fold_mode, ProcessFoldMode::SmartDefault);
    app.handle_event(key_mod(KeyCode::Char('o'), KeyModifiers::CONTROL));
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 52);
    assert_eq!(app.process_fold_mode, ProcessFoldMode::ExpandedAll);
    assert_eq!(app.results_doc_rebuilds, res_rebuilds_before);
    app.handle_event(key_mod(KeyCode::Char('o'), KeyModifiers::CONTROL));
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 52);
    assert_eq!(app.process_fold_mode, ProcessFoldMode::Collapsed);
    assert_eq!(app.results_doc_rebuilds, res_rebuilds_before);
    app.handle_event(key_mod(KeyCode::Char('o'), KeyModifiers::CONTROL));
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 150, 52);
    assert_eq!(app.process_fold_mode, ProcessFoldMode::SmartDefault);
    assert_eq!(app.results_doc_rebuilds, res_rebuilds_before);
}

#[test]
fn v124_process_filter_bar_all_reports_peers_and_collapse_button() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread(
        "project:v124-filter",
        "Filter Bar",
        Some("flt"),
        "in_progress",
    );

    let mut exec = v12_step(
        "exec-f1",
        StepStage::Execute,
        "running",
        "Worker",
        "Working",
    );
    exec.target_kind = "worker".to_owned();
    exec.target_ref = Some("ws-f1".to_owned());
    exec.secondary_ref = Some("asgn-f1".to_owned());
    exec.parent_executor_id = Some("asgn-f1".to_owned());
    exec.executor_role = Some("dev".to_owned());
    exec.executor_label = Some("Dev·账本".to_owned());
    exec.executor_short_id = Some("f10001".to_owned());
    exec.task_title = Some("Filter Stress".to_owned());

    let mut steps = vec![exec];
    for i in 1..=3usize {
        let mut p = v12_step(
            &format!("peer-f-{i}"),
            StepStage::Peer,
            "done",
            "Peer",
            &format!("FILTER_PEER_ITEM_{i}"),
        );
        p.parent_executor_id = Some("asgn-f1".to_owned());
        p.direction = Some("out".to_owned());
        p.to_label = Some("Reviewer #adc513".to_owned());
        p.semantic_kind = Some("ask".to_owned());
        p.timestamp_ms = Some(1_700_000_000_000 + (i as i64) * 1_000);
        steps.push(p);
    }
    for i in 1..=2usize {
        let mut r = v12_step(
            &format!("rep-f-{i}"),
            StepStage::Report,
            "done",
            "Progress",
            &format!("FILTER_REPORT_ITEM_{i}"),
        );
        r.parent_executor_id = Some("asgn-f1".to_owned());
        r.semantic_kind = Some("progress".to_owned());
        r.to_label = Some("Router".to_owned());
        r.timestamp_ms = Some(1_700_000_010_000 + (i as i64) * 1_000);
        steps.push(r);
    }

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-f-1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "running".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: None,
        steps,
        rollup: WorkflowRunRollup {
            running: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Expanded;
    app.flow_focus = FlowFocus::Process;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.router_status.connected = true;
    app.snapshot.router_status.session_overlays.insert(
        "ws-f1".to_owned(),
        SessionLiveOverlay {
            host_status: Some("running".to_owned()),
            live_activity: Some("Running filter checks".to_owned()),
            session_live: Some(true),
            ..SessionLiveOverlay::default()
        },
    );
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs: vec![run],
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));

    // 1. Toolbar renders pinned above process_doc with exact counts and `[▸ Collapse]`.
    app.started_at = Instant::now();
    let (_, lines0) = render_lines(&mut app, 140, 40);
    let toolbar_y = app.process_doc.area.y.saturating_sub(1);
    let toolbar_line = &lines0[usize::from(toolbar_y)];
    assert!(
        toolbar_line.contains("[All]")
            && toolbar_line.contains("[Reports (2)]")
            && toolbar_line.contains("[Peers (3)]")
            && toolbar_line.contains("[▸ Collapse]"),
        "Fixed PROCESS toolbar must show filter chips with counts and Collapse button:\n{toolbar_line}"
    );
    let res_rebuilds0 = app.results_doc_rebuilds;

    // 2. Click `[Reports (2)]` -> keeps Session & Reports, hides all Peers, zero RESULTS rebuild!
    let rep_chip = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ProcessSetFilter(ProcessFilter::Reports)))
        .expect("[Reports] chip hit rect");
    click_at(&mut app, rep_chip.x + 1, rep_chip.y);
    app.started_at = Instant::now();
    let _ = render_lines(&mut app, 140, 40);
    assert_eq!(app.process_filter, ProcessFilter::Reports);
    assert_eq!(app.results_doc_rebuilds, res_rebuilds0);
    let proc_rep: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_rep.contains("Session")
            && proc_rep.contains("FILTER_REPORT_ITEM_1")
            && !proc_rep.contains("FILTER_PEER_ITEM_1"),
        "Reports filter must keep Session + Reports and hide Peers:\n{proc_rep}"
    );

    // 3. Click `[Peers (3)]` -> keeps Session & Peers, hides all Reports!
    let peer_chip = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ProcessSetFilter(ProcessFilter::Peers)))
        .expect("[Peers] chip hit rect");
    click_at(&mut app, peer_chip.x + 1, peer_chip.y);
    let _ = render_lines(&mut app, 140, 40);
    assert_eq!(app.process_filter, ProcessFilter::Peers);
    let proc_peer: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_peer.contains("Session")
            && proc_peer.contains("FILTER_PEER_ITEM_1")
            && !proc_peer.contains("FILTER_REPORT_ITEM_1"),
        "Peers filter must keep Session + Peers and hide Reports:\n{proc_peer}"
    );

    // 4. Press `v` cycles `Peers -> All`.
    app.handle_event(key(KeyCode::Char('v')));
    assert_eq!(app.process_filter, ProcessFilter::All);
    let _ = render_lines(&mut app, 140, 40);

    // 5. Click `[▸ Collapse]` -> collapses all Execute groups & flips button to `[▾ Expand]`.
    let col_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ProcessToggleCollapseAll))
        .expect("[▸ Collapse] button rect");
    click_at(&mut app, col_btn.x + 1, col_btn.y);
    let (_, lines_col) = render_lines(&mut app, 140, 40);
    let toolbar_col = &lines_col[usize::from(app.process_doc.area.y.saturating_sub(1))];
    assert_eq!(app.process_fold_mode, ProcessFoldMode::Collapsed);
    assert!(
        toolbar_col.contains("[▾ Expand]"),
        "After collapsing all groups, toolbar button must flip to [▾ Expand]:\n{toolbar_col}"
    );
    let exp_btn = app
        .hits
        .find_rect(|h| matches!(h, HitTarget::ProcessToggleCollapseAll))
        .expect("[▾ Expand] button rect");
    click_at(&mut app, exp_btn.x + 1, exp_btn.y);
    let _ = render_lines(&mut app, 140, 40);
    assert_eq!(app.process_fold_mode, ProcessFoldMode::ExpandedAll);

    // 6. Extreme short & narrow viewports must degrade gracefully without panic!
    let _ = render_lines(&mut app, 32, 12);
    let _ = render_lines(&mut app, 20, 8);
}

#[test]
fn v124_worker_role_label_peer_identity_and_silent_waiting_peer_rendering() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread(
        "project:v124-role",
        "Role & Silent Wait",
        Some("role"),
        "done",
    );

    let mut exec_rev = v12_step("exec-rev", StepStage::Execute, "done", "Worker", "Reviewed");
    exec_rev.target_kind = "worker".to_owned();
    exec_rev.target_ref = Some("ws-rev".to_owned());
    exec_rev.secondary_ref = Some("asgn-rev".to_owned());
    exec_rev.parent_executor_id = Some("asgn-rev".to_owned());
    exec_rev.executor_name = Some("sa-worker".to_owned());
    exec_rev.executor_short_id = Some("adc513".to_owned());
    exec_rev.executor_role = Some("reviewer".to_owned());
    exec_rev.executor_label = Some("Reviewer".to_owned());
    exec_rev.task_title = Some("独立评审账本统计与查账增强功能".to_owned());

    let mut exec_dev = v12_step(
        "exec-dev",
        StepStage::Execute,
        "waiting",
        "Worker",
        "Waiting",
    );
    exec_dev.target_kind = "worker".to_owned();
    exec_dev.target_ref = Some("ws-dev".to_owned());
    exec_dev.secondary_ref = Some("asgn-dev".to_owned());
    exec_dev.parent_executor_id = Some("asgn-dev".to_owned());
    exec_dev.executor_name = Some("sa-worker".to_owned());
    exec_dev.executor_short_id = Some("268d70".to_owned());
    exec_dev.executor_role = Some("dev".to_owned());
    exec_dev.executor_label = Some("Dev·日历".to_owned());
    exec_dev.task_title = Some("月历热力图与每日明细".to_owned());

    let mut peer_ask = v12_step(
        "peer-ask",
        StepStage::Peer,
        "done",
        "Peer",
        "请独立复验边界日期",
    );
    peer_ask.parent_executor_id = Some("asgn-dev".to_owned());
    peer_ask.direction = Some("out".to_owned());
    peer_ask.from_label = Some("Dev·日历 #268d70".to_owned());
    peer_ask.to_label = Some("Reviewer #adc513".to_owned());
    peer_ask.semantic_kind = Some("ask".to_owned());
    peer_ask.peer_task_title = Some("独立评审账本统计与查账增强功能".to_owned());
    peer_ask.detail_text = Some("请核对跨年闰月汇总逻辑".to_owned());
    peer_ask.timestamp_ms = Some(1_700_000_010_000);

    let mut rep_wait_active = v12_step(
        "rep-wp-open",
        StepStage::Report,
        "waiting",
        "Worker Report · waiting_peer",
        "等待 Reviewer 复验完成",
    );
    rep_wait_active.target_kind = "report".to_owned();
    rep_wait_active.target_ref = Some("r-wp-open".to_owned());
    rep_wait_active.parent_executor_id = Some("asgn-dev".to_owned());
    rep_wait_active.executor_name = Some("sa-worker".to_owned());
    rep_wait_active.executor_short_id = Some("268d70".to_owned());
    rep_wait_active.executor_role = Some("dev".to_owned());
    rep_wait_active.executor_label = Some("Dev·日历".to_owned());
    rep_wait_active.to_label = None;
    rep_wait_active.semantic_kind = Some("waiting_peer".to_owned());
    rep_wait_active.resolved = false;
    rep_wait_active.timestamp_ms = Some(1_700_000_015_000);

    let mut rep_wait_done = v12_step(
        "rep-wp-done",
        StepStage::Report,
        "done",
        "Worker Report · waiting_peer",
        "已收到 Reviewer 反馈",
    );
    rep_wait_done.target_kind = "report".to_owned();
    rep_wait_done.target_ref = Some("r-wp-done".to_owned());
    rep_wait_done.parent_executor_id = Some("asgn-rev".to_owned());
    rep_wait_done.executor_name = Some("sa-worker".to_owned());
    rep_wait_done.executor_short_id = Some("adc513".to_owned());
    rep_wait_done.executor_role = Some("reviewer".to_owned());
    rep_wait_done.executor_label = Some("Reviewer".to_owned());
    rep_wait_done.to_label = None;
    rep_wait_done.semantic_kind = Some("waiting_peer".to_owned());
    rep_wait_done.resolved = true;
    rep_wait_done.timestamp_ms = Some(1_700_000_020_000);

    let report_open = ReportRow {
        id: "r-wp-open".to_owned(),
        assignment_id: "asgn-dev".to_owned(),
        session_id: "ws-dev".to_owned(),
        turn_id: "wt-dev-1".to_owned(),
        call_id: "c-dev-1".to_owned(),
        kind: "paused".to_owned(),
        summary: "等待 Reviewer 复验完成".to_owned(),
        evidence: json!({"tests": "24/24 green"}),
        next_step: Some("收到复验后收尾".to_owned()),
        created_at: 1_700_000_015_000,
        revision: Some(1),
        source_message_id: None,
        current: true,
        raw_kind: Some("paused".to_owned()),
        waiting_for: Some("dependency".to_owned()),
        approvable: false,
        accepted: false,
    };
    let task_rev = TaskFlowRow {
        id: "task-rev-1".to_owned(),
        title: "独立评审账本统计与查账增强功能".to_owned(),
        scope: "role".to_owned(),
        status: "done".to_owned(),
        blocked_reason: None,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_020_000,
        revision: 1,
        assignment_id: Some("asgn-rev".to_owned()),
        worker_profile: Some("sa-worker".to_owned()),
        session_id: Some("ws-rev".to_owned()),
        assignment_status: Some("idle".to_owned()),
        goal: "Review ledger".to_owned(),
        acceptance: Vec::new(),
        latest_report: None,
        worker_role: Some("reviewer".to_owned()),
        worker_label: Some("Reviewer".to_owned()),
    };

    let run = WorkflowRunRow {
        run_seq: 1,
        request_id: "req-role-1".to_owned(),
        user_seq: 1,
        trigger_kind: "user".to_owned(),
        trigger_label: "User #U1".to_owned(),
        status: "done".to_owned(),
        started_at: 1_700_000_000_000,
        finished_at: None,
        steps: vec![exec_rev, rep_wait_done, exec_dev, peer_ask, rep_wait_active],
        rollup: WorkflowRunRollup {
            done: 1,
            ..empty_rollup()
        },
        reply_to: None,
        reply_to_preview: None,
        reply_to_label: None,
    };

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    let mut detail = ThreadWorkflowDetail {
        thread: thread.clone(),
        runs: vec![run],
        tasks: vec![task_rev],
        reports: vec![report_open],
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    };
    app.snapshot.selected_thread_detail = Some(Arc::new(detail.clone()));

    // 1. In SmartDefault, `waiting_peer`-only Execute defaults COLLAPSED in PROCESS (not escalated!).
    let _ = render_lines(&mut app, 150, 56);
    let proc_default: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_default.contains("Reviewer #adc513")
            && proc_default.contains("Dev·日历 #268d70")
            && !proc_default.contains("↗ to Router (paused)")
            && !proc_default.contains("请独立复验边界日期"),
        "SmartDefault PROCESS must show role labels and keep waiting_peer-only Execute collapsed:\n{proc_default}"
    );

    // 2. RESULTS displays role/label identities, `⏳ waiting peer` (calm meta style), and `✓ waiting peer` (faint style).
    let res_text = results_doc_lines(&app).join("\n");
    assert!(
        res_text.contains("Reviewer #adc513")
            && res_text.contains("Dev·日历 #268d70")
            && res_text.contains("⏳ waiting peer")
            && res_text.contains("✓ waiting peer")
            && !res_text.contains("↗ to Router (paused)"),
        "RESULTS must render role labels and calm waiting peer (never paused to Router):\n{res_text}"
    );
    let wait_open_line = app
        .results_doc
        .doc
        .lines
        .iter()
        .find(|l| l.to_string().contains("⏳ waiting peer"))
        .expect("waiting peer open line");
    let wait_open_span = wait_open_line
        .spans
        .iter()
        .find(|s| s.content.contains("⏳ waiting peer"))
        .expect("waiting peer open span");
    assert_eq!(wait_open_span.style, app.theme.styles.meta());
    let wait_done_line = app
        .results_doc
        .doc
        .lines
        .iter()
        .find(|l| l.to_string().contains("✓ waiting peer"))
        .expect("waiting peer done line");
    let wait_done_span = wait_done_line
        .spans
        .iter()
        .find(|s| s.content.contains("✓ waiting peer"))
        .expect("waiting peer done span");
    assert_eq!(wait_done_span.style, app.theme.styles.faint());

    // Reviewer label uses accented bold style distinct from Dev bold style.
    let rev_line = app
        .results_doc
        .doc
        .lines
        .iter()
        .find(|l| l.to_string().contains("Reviewer") && l.to_string().contains("#adc513"))
        .expect("Reviewer header line");
    let rev_span = rev_line
        .spans
        .iter()
        .find(|s| s.content.as_ref() == "Reviewer")
        .expect("Reviewer identity span");
    assert_eq!(
        rev_span.style,
        app.theme
            .styles
            .accent()
            .add_modifier(ratatui::style::Modifier::BOLD)
    );

    // 3. Expand all PROCESS groups + expand Peer card -> shows `Task: 独立评审账本统计与查账增强功能`
    //    and calm `⏳ waiting peer` / `✓ waiting peer`!
    app.process_fold_mode = ProcessFoldMode::ExpandedAll;
    app.expanded_steps.insert("peer-ask".to_owned());
    app.bump_process_fold_rev();
    let _ = render_lines(&mut app, 150, 56);
    let proc_exp: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_exp.contains("↗ to Reviewer #adc513 (ask)")
            && proc_exp.contains("Task: 独立评审账本统计与查账增强功能")
            && proc_exp.contains("⏳ waiting peer")
            && proc_exp.contains("✓ waiting peer")
            && !proc_exp.contains("↗ to Router (paused)"),
        "Expanded PROCESS must show peer Task metadata and calm waiting peer:\n{proc_exp}"
    );

    // 4. Updating `executor_label` invalidates both RESULTS and PROCESS caches cleanly!
    let res_before = app.results_doc_rebuilds;
    let proc_before = app.process_doc_rebuilds;
    detail.runs[0].steps[2].executor_label = Some("Dev·年度".to_owned());
    detail.runs[0].steps[4].executor_label = Some("Dev·年度".to_owned());
    app.snapshot.selected_thread_detail = Some(Arc::new(detail));
    let _ = render_lines(&mut app, 150, 56);
    assert!(app.results_doc_rebuilds > res_before);
    assert!(app.process_doc_rebuilds > proc_before);
    let res_updated = results_doc_lines(&app).join("\n");
    assert!(
        res_updated.contains("Dev·年度 #268d70"),
        "Updated executor_label must invalidate cache and render immediately:\n{res_updated}"
    );
}

#[test]
fn v124_audit_m2_store_e2e_waiting_peer_and_role_label_no_overlay_and_idle_overlay() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let store = Store::open(&db_path).unwrap();

    store
        .submit(
            U1,
            "[Project: m2-e2e]\nVerify real Store waiting_peer and role/label identity",
        )
        .unwrap();
    store.claim(&router_ctx_turn("t-m2-1", "c1"), 8).unwrap();
    let src = |call: &str| store.source(&router_ctx_turn("t-m2-1", call), U1).unwrap();

    // Worker 1 (Reviewer): completed task.
    let t_rev = store
        .create_task(
            "独立评审账本统计与查账增强功能",
            "Independent review",
            &json!([]),
            "m2-e2e",
            &src("t-rev"),
            "in_progress",
        )
        .unwrap();
    let tid_rev = t_rev["id"].as_str().unwrap().to_owned();
    let a_rev = store
        .create_assignment_with_identity(
            &tid_rev,
            "sa-worker",
            &src("a-rev"),
            "Review ledger changes",
            Some("reviewer"),
            Some("Reviewer"),
        )
        .unwrap();
    let aid_rev = a_rev["id"].as_str().unwrap().to_owned();
    let e_rev_c = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid_rev, "ws-m2-rev", e_rev_c["id"].as_str(), Some("owner"))
        .unwrap();
    let e_rev_s = claim_effect_of_kind(&store, "owner", "send");
    let e_rev_s_id = e_rev_s["id"].as_str().unwrap().to_owned();
    let host_req_rev = e_rev_s["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .finish_effect(&e_rev_s_id, "owner", "sent", &json!({}))
        .unwrap();
    store
        .record_send_turn_binding(
            &e_rev_s_id,
            &aid_rev,
            "ws-m2-rev",
            Some(&host_req_rev),
            "wt-rev-1",
        )
        .unwrap();

    // Worker 2 (Dev·日历): sends peer question to Reviewer, submits paused(waiting_for="dependency"),
    // and settles turn cleanly.
    let t_dev = store
        .create_task(
            "月历热力图与每日明细",
            "Calendar heatmap",
            &json!([]),
            "m2-e2e",
            &src("t-dev"),
            "in_progress",
        )
        .unwrap();
    let tid_dev = t_dev["id"].as_str().unwrap().to_owned();
    let a_dev = store
        .create_assignment_with_identity(
            &tid_dev,
            "sa-worker",
            &src("a-dev"),
            "Build calendar heatmap",
            Some("dev"),
            Some("Dev·日历"),
        )
        .unwrap();
    let aid_dev = a_dev["id"].as_str().unwrap().to_owned();
    let e_dev_c = claim_effect_of_kind(&store, "owner", "create");
    store
        .bind_assignment(&aid_dev, "ws-m2-dev", e_dev_c["id"].as_str(), Some("owner"))
        .unwrap();
    let e_dev_s = claim_effect_of_kind(&store, "owner", "send");
    let e_dev_s_id = e_dev_s["id"].as_str().unwrap().to_owned();
    let host_req_dev = e_dev_s["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    store
        .finish_effect(&e_dev_s_id, "owner", "sent", &json!({}))
        .unwrap();
    store
        .record_send_turn_binding(
            &e_dev_s_id,
            &aid_dev,
            "ws-m2-dev",
            Some(&host_req_dev),
            "wt-dev-1",
        )
        .unwrap();
    store
        .reply_and_finish(
            &router_ctx_turn("t-m2-1", "ack-u1"),
            U1,
            "Dispatched Reviewer and Dev·日历.",
            "ack",
            Some(&tid_dev),
            None,
            None,
        )
        .unwrap();
    store
        .send_peer_message(
            &aid_dev,
            &aid_rev,
            "请独立复验跨年闰月汇总逻辑",
            "question",
            None,
            Some(U1),
            "ws-m2-dev",
            "wt-dev-1",
            "pc-m2-1",
        )
        .unwrap();
    // Complete and approve Reviewer task after peer ask has been dispatched.
    let b_rev = store.report_binding(&aid_rev, &host_req_rev).unwrap();
    let r_rev = store
        .add_report(
            "ws-m2-rev",
            "wt-rev-1",
            "c-rev-1",
            "ready",
            "Reviewer baseline ready",
            &json!({"checks": "ok"}),
            None,
            &b_rev,
            true,
        )
        .unwrap();
    let r_rev_id = r_rev["id"].as_str().unwrap().to_owned();
    store
        .approve_task_with_report(&tid_rev, 1, Some(&r_rev_id))
        .unwrap();
    store
        .record_send_turn_settlement(
            "ws-m2-rev",
            "wt-rev-1",
            std::slice::from_ref(&host_req_rev),
            "completed",
            1_700_000_020_000,
        )
        .unwrap();
    let b_dev = store.report_binding(&aid_dev, &host_req_dev).unwrap();
    store
        .add_report_with_waiting(
            "ws-m2-dev",
            "wt-dev-1",
            "c-dev-wp",
            "paused",
            "等待 Reviewer 独立复验完成",
            &json!({"tests": "24/24 passed"}),
            Some("收到复验后继续"),
            Some("dependency"),
            &b_dev,
            true,
        )
        .unwrap();
    store
        .record_send_turn_settlement(
            "ws-m2-dev",
            "wt-dev-1",
            std::slice::from_ref(&host_req_dev),
            "completed",
            1_700_000_050_000,
        )
        .unwrap();

    let backend = TestBackendIpc::new(store.clone(), db_path.clone());
    let _server = ChatIpcServer::start(store, backend.clone()).unwrap();
    let client = ChatClient::new(&db_path);

    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    app.selected_thread_id = Some("project:m2-e2e".to_owned());
    app.process_pane_mode = ProcessPaneMode::Split;

    let short_rev: String = aid_rev.chars().take(6).collect();
    let short_dev: String = aid_dev.chars().take(6).collect();

    // Phase 1: Real Store with NO Host overlay.
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 150, 56);
    let res_no_ov = results_doc_lines(&app).join("\n");
    let proc_no_ov: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        res_no_ov.contains(&format!("Dev·日历 #{short_dev}"))
            && res_no_ov.contains(&format!("Reviewer #{short_rev}"))
            && res_no_ov.contains("⏳ waiting peer")
            && !res_no_ov.contains("Working")
            && !res_no_ov.contains("unconfirmed")
            && !res_no_ov.contains("↗ to Router (paused)"),
        "Real Store (no overlay) RESULTS must show calm waiting without Working/unconfirmed/paused:\n{res_no_ov}"
    );
    assert!(
        proc_no_ov.contains(&format!("Dev·日历 #{short_dev}"))
            && proc_no_ov.contains("⏳")
            && proc_no_ov.contains("waiting")
            && !proc_no_ov.contains("Working")
            && !proc_no_ov.contains("unconfirmed")
            && !proc_no_ov.contains("↗ to Router (paused)")
            && !proc_no_ov.contains("请独立复验跨年闰月汇总逻辑"),
        "Real Store (no overlay) PROCESS SmartDefault must default-collapse waiting_peer Execute:\n{proc_no_ov}"
    );

    // Expand Dev·日历 Execute + Peer step -> shows Reviewer #<short6> and `Task: <peer_task_title>`.
    let peer_step_id = app.matching_thread_detail().unwrap().runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Peer)
        .expect("real Store Peer step")
        .id
        .clone();
    app.process_fold_mode = ProcessFoldMode::ExpandedAll;
    app.expanded_steps.insert(peer_step_id);
    app.bump_process_fold_rev();
    let _ = render_lines(&mut app, 150, 56);
    let proc_exp: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_exp.contains(&format!("↗ to Reviewer #{short_rev} (ask)"))
            && proc_exp.contains("Task: 独立评审账本统计与查账增强功能"),
        "Expanded real Store Peer card must show Reviewer #<short6> and full Task title:\n{proc_exp}"
    );

    // Phase 2: Real Store with `idle` Host live overlays -> still calm waiting & collapsed in SmartDefault.
    {
        let mut st = backend.state.lock().unwrap();
        st.status_workers.push(json!({
            "session_id": "ws-m2-dev",
            "host_status": "idle",
            "session_live": true,
        }));
        st.status_workers.push(json!({
            "session_id": "ws-m2-rev",
            "host_status": "idle",
            "session_live": true,
        }));
    }
    app.process_fold_mode = ProcessFoldMode::SmartDefault;
    app.process_exec_overrides.clear();
    app.expanded_steps.clear();
    app.bump_process_fold_rev();
    refresh(&mut app, &db_path, Some(&client));
    let _ = render_lines(&mut app, 150, 56);
    let res_idle = results_doc_lines(&app).join("\n");
    let proc_idle: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        res_idle.contains("⏳ waiting peer")
            && !res_idle.contains("Working")
            && !res_idle.contains("unconfirmed")
            && !res_idle.contains("↗ to Router (paused)"),
        "Real Store (idle overlay) RESULTS must stay calm waiting:\n{res_idle}"
    );
    assert!(
        proc_idle.contains(&format!("Dev·日历 #{short_dev}"))
            && proc_idle.contains("waiting")
            && !proc_idle.contains("Working")
            && !proc_idle.contains("unconfirmed")
            && !proc_idle.contains("请独立复验跨年闰月汇总逻辑"),
        "Real Store (idle overlay) PROCESS SmartDefault must stay collapsed and calm:\n{proc_idle}"
    );

    // Phase 3: Legacy pre-fix snapshot (`status="running", badge=Some("waiting_peer")`) + role `"qa"` formatting via store::format_role_display.
    let mut legacy_detail = (*app
        .snapshot
        .selected_thread_detail
        .as_ref()
        .unwrap()
        .clone())
    .clone();
    for step in &mut legacy_detail.runs[0].steps {
        if step.stage == StepStage::Execute
            && step.secondary_ref.as_deref() == Some(aid_dev.as_str())
        {
            step.status = "running".to_owned();
            step.badge = Some("waiting_peer".to_owned());
            step.executor_role = Some("qa".to_owned());
            step.executor_label = None;
        }
    }
    legacy_detail.runs[0].rollup.running = 1;
    app.snapshot.selected_thread_detail = Some(Arc::new(legacy_detail));
    let _ = render_lines(&mut app, 150, 56);
    let proc_legacy: String = app
        .process_doc
        .doc
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        proc_legacy.contains(&format!("QA #{short_dev}"))
            && proc_legacy.contains("waiting")
            && !proc_legacy.contains("unconfirmed")
            && !proc_legacy.contains("Working"),
        "Legacy waiting_peer Execute must stay calm waiting (never unconfirmed/Working) and format role `qa` as `QA`:\n{proc_legacy}"
    );
}

#[test]
fn v124_audit_m3_same_frame_wheel_and_scrollbar_drag_cancel_ensure_selected_node_visible() {
    let mut app = new_utc_app(false, None, ThemeBundle::from_kind(ThemeKind::Dark, false));
    let thread = v12_test_thread("project:v124-m3", "Same-Frame Scroll", Some("m3"), "done");

    let mut runs = Vec::new();
    for i in 1..=14usize {
        let mut trig = v12_step(
            &format!("t-m3-{i}"),
            StepStage::Trigger,
            "done",
            &format!("User #U{i}"),
            &format!("Prompt #{i}"),
        );
        trig.timestamp_ms = Some(1_700_000_000_000 + (i as i64) * 10_000);
        let mut exec = v12_step(
            &format!("exec-m3-{i}"),
            StepStage::Execute,
            "done",
            "Worker",
            "Done",
        );
        exec.target_kind = "worker".to_owned();
        exec.parent_executor_id = Some(format!("asgn-m3-{i}"));
        exec.executor_role = Some("dev".to_owned());
        exec.executor_label = Some(format!("Dev·M{i}"));
        exec.executor_short_id = Some(format!("m300{i:02}"));
        exec.task_title = Some(format!("Task #{i}"));
        let mut deliv = v12_step(
            &format!("deliv-m3-{i}"),
            StepStage::Deliver,
            "done",
            "Final",
            &format!("Delivered answer #{i}"),
        );
        deliv.detail_text = Some(format!("Delivered answer #{i}"));
        deliv.timestamp_ms = Some(1_700_000_005_000 + (i as i64) * 10_000);
        runs.push(WorkflowRunRow {
            run_seq: i,
            request_id: format!("req-m3-{i}"),
            user_seq: i as i64,
            trigger_kind: "user".to_owned(),
            trigger_label: format!("User #U{i}"),
            status: "done".to_owned(),
            started_at: 1_700_000_000_000 + (i as i64) * 10_000,
            finished_at: Some(1_700_000_005_000 + (i as i64) * 10_000),
            steps: vec![trig, exec, deliv],
            rollup: WorkflowRunRollup {
                done: 1,
                ..empty_rollup()
            },
            reply_to: None,
            reply_to_preview: None,
            reply_to_label: None,
        });
    }

    app.selected_thread_id = Some(thread.id.clone());
    app.process_pane_mode = ProcessPaneMode::Split;
    app.flow_focus = FlowFocus::Process;
    app.snapshot.loaded = true;
    app.snapshot.ledger_ok = true;
    app.snapshot.threads = vec![thread.clone()];
    app.snapshot.selected_thread_detail = Some(Arc::new(ThreadWorkflowDetail {
        thread,
        runs,
        tasks: Vec::new(),
        reports: Vec::new(),
        task_dossier: None,
        helpers: Vec::new(),
        memories: Vec::new(),
        triggers: Vec::new(),
    }));
    app.results_doc.scroll_top = 0;
    app.results_doc.following = false;
    app.process_doc.scroll_top = 0;
    app.process_doc.following = false;
    let _ = render_lines(&mut app, 140, 34);
    assert!(
        app.process_doc.max_scroll() >= 10,
        "Need scrollable PROCESS viewport, got max_scroll={}",
        app.process_doc.max_scroll()
    );

    // 1. Same-frame tree nav (`ensure_selected_node_visible = true`) + Mouse Wheel -> NO snap-back!
    app.selected_flow_node = 0;
    app.process_doc.scroll_top = 0;
    app.handle_event(key(KeyCode::Down));
    assert!(
        app.ensure_selected_node_visible,
        "Keyboard node navigation must arm ensure_selected_node_visible"
    );
    let px = app.process_doc.area.x + 4;
    let py = app.process_doc.area.y + 1;
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: px,
        row: py,
        modifiers: KeyModifiers::ALT,
    }));
    assert!(
        !app.ensure_selected_node_visible,
        "Same-frame PROCESS mouse wheel must cancel pending ensure_selected_node_visible"
    );
    let wheel_top = app.process_doc.scroll_top;
    assert!(wheel_top > 0);
    let _ = render_lines(&mut app, 140, 34);
    assert_eq!(
        app.process_doc.scroll_top, wheel_top,
        "Render after same-frame wheel must preserve scrolled position without snapping back"
    );

    // 2. Same-frame tree nav (`ensure_selected_node_visible = true`) + Scrollbar Down/Drag -> NO snap-back!
    app.selected_flow_node = 0;
    app.process_doc.scroll_top = 0;
    let _ = render_lines(&mut app, 140, 34);
    app.handle_event(key(KeyCode::Down));
    assert!(app.ensure_selected_node_visible);
    let geom = app
        .process_doc
        .scrollbar
        .expect("PROCESS scrollbar geometry");
    let (thumb_start, _thumb_len) = geom.thumb().expect("PROCESS scrollbar thumb");
    let bar_x = geom.scrollbar_x;
    let thumb_y = geom.origin_y.saturating_add(thumb_start as u16);
    let drag_y = geom
        .origin_y
        .saturating_add(geom.height.saturating_sub(1) as u16);
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: bar_x,
        row: thumb_y,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        !app.ensure_selected_node_visible,
        "Same-frame PROCESS scrollbar press must cancel pending ensure_selected_node_visible"
    );
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Drag(MouseButton::Left),
        column: bar_x,
        row: drag_y,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(!app.ensure_selected_node_visible);
    let dragged_top = app.process_doc.scroll_top;
    assert!(
        dragged_top > 0,
        "Dragging PROCESS scrollbar to bottom must scroll process_doc"
    );
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: bar_x,
        row: drag_y,
        modifiers: KeyModifiers::NONE,
    }));
    let _ = render_lines(&mut app, 140, 34);
    assert_eq!(
        app.process_doc.scroll_top, dragged_top,
        "Render after same-frame scrollbar drag must preserve dragged scroll_top without snapping back"
    );

    // 3. Same-frame `JumpToRunTrace(1)` (`pending_scroll_process_run = Some(1)`) + Mouse Wheel -> NO snap-back!
    app.results_doc.scroll_top = 0;
    app.results_doc.following = false;
    app.process_doc.scroll_top = 0;
    app.process_doc.following = false;
    let _ = render_lines(&mut app, 140, 34);
    let trace_r1 = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::JumpToRunTrace(1))
            )
        })
        .expect("Run #1 Trace ↗ hit rect in RESULTS");
    click_at(&mut app, trace_r1.x + 1, trace_r1.y);
    assert_eq!(
        app.pending_scroll_process_run,
        Some(1),
        "Clicking Trace ↗ must arm pending_scroll_process_run"
    );
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: px,
        row: py,
        modifiers: KeyModifiers::ALT,
    }));
    assert!(
        app.pending_scroll_process_run.is_none(),
        "Same-frame PROCESS mouse wheel must cancel pending_scroll_process_run"
    );
    let trace_wheel_top = app.process_doc.scroll_top;
    assert!(trace_wheel_top > 0);
    let _ = render_lines(&mut app, 140, 34);
    assert_eq!(
        app.process_doc.scroll_top, trace_wheel_top,
        "Render after same-frame Trace ↗ + wheel must preserve scrolled position without snapping back to Run #1"
    );

    // 4. Same-frame `JumpToRunTrace(1)` + Scrollbar Down/Drag -> NO snap-back!
    app.results_doc.scroll_top = 0;
    app.process_doc.scroll_top = 0;
    let _ = render_lines(&mut app, 140, 34);
    let trace_r1_b = app
        .hits
        .find_rect(|h| {
            matches!(
                h,
                HitTarget::DetailAction(DetailActionKind::JumpToRunTrace(1))
            )
        })
        .expect("Run #1 Trace ↗ hit rect in RESULTS");
    click_at(&mut app, trace_r1_b.x + 1, trace_r1_b.y);
    assert_eq!(app.pending_scroll_process_run, Some(1));
    let geom_b = app
        .process_doc
        .scrollbar
        .expect("PROCESS scrollbar geometry");
    let (thumb_start_b, _) = geom_b.thumb().expect("PROCESS scrollbar thumb");
    let thumb_y_b = geom_b.origin_y.saturating_add(thumb_start_b as u16);
    let drag_y_b = geom_b
        .origin_y
        .saturating_add(geom_b.height.saturating_sub(1) as u16);
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: geom_b.scrollbar_x,
        row: thumb_y_b,
        modifiers: KeyModifiers::NONE,
    }));
    assert!(
        app.pending_scroll_process_run.is_none(),
        "Same-frame PROCESS scrollbar press must cancel pending_scroll_process_run"
    );
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Drag(MouseButton::Left),
        column: geom_b.scrollbar_x,
        row: drag_y_b,
        modifiers: KeyModifiers::NONE,
    }));
    let trace_drag_top = app.process_doc.scroll_top;
    assert!(trace_drag_top > 0);
    app.handle_event(Event::Mouse(MouseEvent {
        kind: MouseEventKind::Up(MouseButton::Left),
        column: geom_b.scrollbar_x,
        row: drag_y_b,
        modifiers: KeyModifiers::NONE,
    }));
    let _ = render_lines(&mut app, 140, 34);
    assert_eq!(
        app.process_doc.scroll_top, trace_drag_top,
        "Render after same-frame Trace ↗ + scrollbar drag must preserve dragged position without snapping back"
    );
}
