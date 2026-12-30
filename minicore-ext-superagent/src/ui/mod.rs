//! SuperAgent interactive terminal UI built on `minicore-ui-kit` and `ratatui`.
//!
//! - [`run_chat_panel`]: full interactive workspace (`Threads` / `Board`, with
//!   `Chat · All Messages` permanently pinned at the top of the `Threads` sidebar).
//! - [`run_board_panel`]: standalone read-only Kanban & task detail modal.
//!
//! All SQLite reads and IPC calls run off the render path in [`data::DataWorker`];
//! [`UiApp::draw`] is strictly pure memory rendering.

pub mod app;
pub mod board;
pub mod chat;
pub mod data;
pub mod flow;
pub mod layout;
pub mod stream;
pub mod terminal;

use std::path::Path;
use std::time::{Duration, Instant};

use crossterm::event;

pub use app::{
    BoardState, ChatReturnEntry, ChatState, DirectAgentTarget, DraftTargetKey, FlowFocus,
    ProcessFoldMode, RejectedDraft, ReplyTarget, ResultsFoldMode, SLASH_COMMANDS, SlashCommandSpec,
    UiApp, UnconfirmedMessage,
};
pub use board::{BOARD_COLUMNS, BoardFocus};
pub use data::{
    ContextTelemetry, DataSnapshot, DataWorker, MAX_INSPECT_TARGETS, MAX_TRANSCRIPT_CACHE_ENTRIES,
    RefreshQuery, RouterConfigDrift, RouterStatus, SPINNER_FRAME_MS, SPINNER_FRAMES, SearchHit,
    SendAck, SendFailureKind, SessionLiveOverlay, SessionTranscript, ShutdownReport, StreamItem,
    StreamItemKind, TranscriptCache, UiMode, UsageSummary, WorkerConfigDrift, WorkerEvent,
    WorkerRequest, build_working_spans, classify_send_error, execute_request,
    execute_request_with_cache, first_priority_thread_id, format_agent_label,
    format_elapsed_minutes, format_live_activity_label, is_session_busy, load_snapshot,
    load_snapshot_with_cache, overlay_session_id, overlay_turn_conflicts, parse_worker_turn_target,
    spinner_glyph, thread_priority_bucket,
};
pub use flow::{
    ActiveInspector, ComposerTarget, FlowItemKey, FlowListEntry, FlowNodeItem, ProcessPaneMode,
    ThreadFilterTab, build_list_entries, flow_composer_target, inline_inspect_session_target,
    inline_inspect_session_target_for_run, inspector_session_target, is_helper_step_expired,
    is_run_active_now, is_run_expanded, is_worker_step_live, resolve_exact_approvable_report_id,
    resolve_exact_approvable_report_id_by_task_id,
};
pub use layout::{
    DetailActionKind, DocViewport, HitMap, HitTarget, MermaidSource, ProcessFilter, ThemeBundle,
    Toast, ToastLevel, format_duration_ms, format_ttl_remaining, split_scoped_message,
    strip_delegation_xml,
};
pub use stream::clean_tool_summary;
pub use terminal::{
    CopyMethod, FrameWriter, SYNC_OUTPUT_BEGIN, SYNC_OUTPUT_END, SharedFrameWriter,
    draw_frame_synchronized,
};

/// Launches the full interactive SuperAgent workspace (`Threads` / `Board`).
pub fn run_chat_panel(db_path: &Path) -> Result<(), String> {
    run_loop(db_path, false, None)
}

/// Launches the standalone read-only SuperAgent Board panel (`ReadOnlyLedger` only;
/// never mutates SQLite or calls IPC).
pub fn run_board_panel(db_path: &Path, scope: Option<&str>) -> Result<(), String> {
    run_loop(db_path, true, scope.map(str::to_owned))
}

fn run_loop(db_path: &Path, readonly_board: bool, scope: Option<String>) -> Result<(), String> {
    let theme = ThemeBundle::detect();
    let mut app = UiApp::new(readonly_board, scope, theme);
    let mut worker = DataWorker::spawn(db_path.to_owned(), readonly_board, app.current_query());
    let mut guard =
        terminal::Guard::enter().map_err(|e| format!("failed to enter terminal: {e}"))?;

    const SPINNER_FRAME: Duration = Duration::from_millis(SPINNER_FRAME_MS);
    let mut dirty = true;
    let mut last_tick = Instant::now();
    let mut next_spinner_at: Option<Instant> = None;

    while !app.should_quit {
        while let Some(ev) = worker.try_recv() {
            if app.apply_worker_event_dirty(ev) {
                dirty = true;
            }
        }
        for req in app.drain_requests() {
            worker.send(req);
        }
        if let Some(copy_text) = app.take_pending_copy() {
            let chars = copy_text.chars().count();
            let res = terminal::copy_to_clipboard(&copy_text);
            app.on_copy_result(chars, res);
            dirty = true;
        }

        if dirty {
            guard
                .draw(|frame| app.draw(frame))
                .map_err(|e| format!("terminal render failed: {e}"))?;
            dirty = false;
        }

        let animating = app.has_active_spinner();
        if animating {
            if next_spinner_at.is_none() {
                next_spinner_at = Some(Instant::now() + SPINNER_FRAME);
            }
        } else {
            next_spinner_at = None;
        }
        let poll_timeout = if let Some(deadline) = next_spinner_at {
            deadline.saturating_duration_since(Instant::now())
        } else if app.toast.is_some() {
            Duration::from_millis(100)
        } else {
            Duration::from_millis(250)
        };

        if event::poll(poll_timeout).map_err(|e| format!("event poll failed: {e}"))? {
            loop {
                let ev = event::read().map_err(|e| format!("event read failed: {e}"))?;
                app.handle_event(ev);
                dirty = true;
                if app.should_quit {
                    break;
                }
                if !event::poll(Duration::from_millis(0)).unwrap_or(false) {
                    break;
                }
            }
            for req in app.drain_requests() {
                worker.send(req);
            }
            if let Some(copy_text) = app.take_pending_copy() {
                let chars = copy_text.chars().count();
                let res = terminal::copy_to_clipboard(&copy_text);
                app.on_copy_result(chars, res);
                dirty = true;
            }
        }

        if last_tick.elapsed() >= Duration::from_millis(250) {
            if app.tick_dirty() {
                dirty = true;
            }
            last_tick = Instant::now();
        }

        if app.has_active_spinner() {
            if let Some(deadline) = next_spinner_at {
                let now = Instant::now();
                if now >= deadline {
                    dirty = true;
                    let mut next = deadline + SPINNER_FRAME;
                    while next <= now {
                        next += SPINNER_FRAME;
                    }
                    next_spinner_at = Some(next);
                }
            }
        } else {
            next_spinner_at = None;
        }
    }

    // Flush any requests queued on the final iteration before shutting down.
    for req in app.drain_requests() {
        worker.send(req);
    }
    drop(guard);
    let report = worker.shutdown_with_timeout(Duration::from_secs(5));
    drop(worker);
    if report.pending_writes > 0 || !report.failed_writes.is_empty() {
        let mut details = Vec::new();
        if report.pending_writes > 0 {
            details.push(format!(
                "{} pending write(s) did not complete before shutdown timeout",
                report.pending_writes
            ));
        }
        if !report.failed_writes.is_empty() {
            details.push(format!(
                "{} write(s) failed during shutdown: {}",
                report.failed_writes.len(),
                report.failed_writes.join("; ")
            ));
        }
        return Err(format!(
            "SuperAgent UI shutdown incomplete: {}",
            details.join("; ")
        ));
    }
    Ok(())
}
