//! Pure-memory V8 UI state machine ([`UiApp`]) handling rendering, keyboard/mouse
//! interaction, pinned `Chat · All Messages` in the `Threads` sidebar, forced
//! in-place Thread continuation, multi-stage in-place workflow tree expansion,
//! optional `[Full ↗]` inspector, multi-agent Composer dispatch, inline Pin/Promote
//! actions, Mermaid 2D overlay, return stacks, and unconfirmed-message
//! reconciliation with zero I/O in `draw`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use jiff::tz::TimeZone;
use minicore_ui_kit::chrome;
use minicore_ui_kit::composer::{self, Composer, Entry};
use minicore_ui_kit::mermaid::{self, MermaidState};
use minicore_ui_kit::wrap;
use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::Modifier;
use ratatui::text::Span;

use crate::store::{
    StepStage, ThreadSummaryRow, ThreadWorkflowDetail, WorkflowStepRow, random_hex,
};
use crate::ui::board::{self, BOARD_COLUMNS, BoardFocus};
use crate::ui::data::{
    ContextTelemetry, DataSnapshot, MAX_INSPECT_TARGETS, RefreshQuery, SearchHit, SendFailureKind,
    UiMode, WorkerEvent, WorkerRequest, classify_send_error, first_priority_thread_id,
    spinner_glyph,
};
use crate::ui::flow::{
    self, ActiveInspector, ComposerTarget, FlowItemKey, FlowNodeItem, ThreadFilterTab,
};
use crate::ui::layout::{
    DetailActionKind, DocViewport, HitMap, HitTarget, ThemeBundle, Toast, ToastLevel,
    WIDE_BREAKPOINT, draw_footer, draw_top_bar, format_tokens, set_text_clipped, short_id,
    single_line_preview, split_chrome,
};

/// 4-stop focus cycle inside `Threads` (`TopBar` → `List` → `Detail` → `Composer`),
/// plus `ListFilter` entered on demand via `/` or clicking the filter prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlowFocus {
    TopBar,
    List,
    ListFilter,
    Detail,
    Composer,
}

impl FlowFocus {
    pub fn next(self) -> Self {
        match self {
            Self::TopBar => Self::List,
            Self::List | Self::ListFilter => Self::Detail,
            Self::Detail => Self::Composer,
            Self::Composer => Self::TopBar,
        }
    }

    pub fn prev(self) -> Self {
        match self {
            Self::TopBar => Self::Composer,
            Self::List | Self::ListFilter => Self::TopBar,
            Self::Detail => Self::List,
            Self::Composer => Self::Detail,
        }
    }
}

/// Stable identity of a Composer destination used to isolate unsent drafts
/// across modes, threads, workers, and helpers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DraftTargetKey {
    RouterNewThread,
    ThreadFollowUp(String),
    DirectWorker(String),
    DirectHelper(String),
}

/// Locally retained submission (Router, Worker, or Helper) whose receipt was
/// not confirmed by IPC (e.g. transport timeout, EOF, or uncertain delivery).
/// Never auto-resent; user explicitly clicks/confirms `[Retry same ID]` or `[Dismiss]`.
#[derive(Clone, Debug)]
pub struct UnconfirmedMessage {
    pub target_kind: String,
    pub target_id: String,
    pub target_label: String,
    pub message_id: String,
    pub thread_id: Option<String>,
    pub text: String,
    pub error: String,
    pub created_at: i64,
}

#[derive(Clone, Debug)]
struct InFlightSend {
    target_label: String,
    draft_key: DraftTargetKey,
    sent_text: String,
    draft_entry: Option<Entry>,
    thread_id: Option<String>,
    created_at: i64,
}

#[derive(Clone, Debug)]
enum FlowReturn {
    Thread(String),
    Board {
        task_id: Option<String>,
        scope: Option<String>,
    },
}

#[derive(Clone, Debug)]
pub struct BoardState {
    pub focus: BoardFocus,
    pub selected_scope: Option<String>,
    pub search_query: String,
    pub selected_col: usize,
    pub selected_row: usize,
    pub selected_task_id: Option<String>,
    pub left_doc: DocViewport,
    pub right_doc: DocViewport,
}

impl Default for BoardState {
    fn default() -> Self {
        Self {
            focus: BoardFocus::Kanban,
            selected_scope: None,
            search_query: String::new(),
            selected_col: 2,
            selected_row: 0,
            selected_task_id: None,
            left_doc: DocViewport::default(),
            right_doc: DocViewport::default(),
        }
    }
}

/// Active explicit `[Direct]` Composer routing target bound to a live Worker or
/// Helper Execute step inside a Thread (cleared via `[× Thread]` or Thread switch).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectAgentTarget {
    pub thread_id: String,
    pub target_kind: String,
    pub target_id: String,
    pub session_id: Option<String>,
    pub label: String,
}

#[derive(Clone, Debug)]
pub struct ChatState {
    pub search_open: bool,
    pub search_query: String,
    pub last_searched_query: String,
    pub search_hits: Vec<SearchHit>,
    pub search_selected: usize,
    pub search_error: Option<String>,
    pub viewport: DocViewport,
    pub message_rows: Vec<(String, usize)>,
    pub highlighted_message_id: Option<String>,
    pub return_stack: Vec<usize>,
    pub chat_limit: usize,
    pub anchor_seq: Option<i64>,
    pub pending_jump_id: Option<String>,
}

impl Default for ChatState {
    fn default() -> Self {
        Self {
            search_open: false,
            search_query: String::new(),
            last_searched_query: String::new(),
            search_hits: Vec::new(),
            search_selected: 0,
            search_error: None,
            viewport: DocViewport {
                following: true,
                ..DocViewport::default()
            },
            message_rows: Vec::new(),
            highlighted_message_id: None,
            return_stack: Vec::new(),
            chat_limit: 80,
            anchor_seq: None,
            pending_jump_id: None,
        }
    }
}

/// Complete pure-memory UI application state.
pub struct UiApp {
    pub readonly_board: bool,
    pub mode: UiMode,
    pub theme: ThemeBundle,
    pub snapshot: DataSnapshot,
    pub should_quit: bool,
    pub now_ms: i64,
    pub display_tz: TimeZone,
    pub started_at: Instant,

    // Unified Threads state
    pub flow_focus: FlowFocus,
    pub thread_filter: ThreadFilterTab,
    pub list_filter: String,
    pub list_first: usize,
    pub narrow_detail_open: bool,
    pub all_chat_selected: bool,
    pub selected_thread_id: Option<String>,
    pub selected_unconfirmed_id: Option<String>,
    pub active_direct_agent: Option<DirectAgentTarget>,

    // Workflow Overview & Node Inspector state
    pub inspector: Option<ActiveInspector>,
    pub promote_input: Option<String>,
    pub promote_thread_id: Option<String>,
    pub flow_nodes: Vec<FlowNodeItem>,
    pub selected_flow_node: usize,
    pub ensure_selected_node_visible: bool,
    pub contract_expanded_override: HashMap<String, bool>,
    pub run_collapse_overrides: HashMap<(String, usize), bool>,

    pub detail_doc: DocViewport,
    pub expanded_steps: HashSet<String>,
    pub expanded_tool_cards: HashSet<(String, usize)>,
    pub expanded_tool_steps: HashSet<(String, usize)>,
    pub expanded_auto_prompts: HashSet<(String, usize)>,

    // Shared Composer & per-target isolated drafts
    pub composer: Composer,
    pub composer_area: Rect,
    composer_dragging: bool,
    active_draft_target: DraftTargetKey,
    drafts_by_target: HashMap<DraftTargetKey, Entry>,
    pub local_unconfirmed: Vec<UnconfirmedMessage>,
    in_flight_sends: HashMap<String, InFlightSend>,

    // Board & Chat views
    pub board: BoardState,
    pub chat: ChatState,

    // Overlays & navigation stacks
    pub mermaid: Option<MermaidState>,
    return_stack: Vec<FlowReturn>,
    pub toast: Option<Toast>,
    pub hits: HitMap,
    pub last_area: Rect,
    pending_copy: Option<String>,
    pending_requests: VecDeque<WorkerRequest>,
    last_query: RefreshQuery,
}

impl UiApp {
    pub fn new(readonly_board: bool, scope: Option<String>, theme: ThemeBundle) -> Self {
        let mode = if readonly_board {
            UiMode::Board
        } else {
            UiMode::Threads
        };
        let board = BoardState {
            selected_scope: scope,
            ..BoardState::default()
        };
        let mut app = Self {
            readonly_board,
            mode,
            theme,
            snapshot: DataSnapshot::default(),
            should_quit: false,
            now_ms: now_ms(),
            display_tz: TimeZone::system(),
            started_at: Instant::now(),

            flow_focus: FlowFocus::List,
            thread_filter: ThreadFilterTab::All,
            list_filter: String::new(),
            list_first: 0,
            narrow_detail_open: false,
            all_chat_selected: false,
            selected_thread_id: None,
            selected_unconfirmed_id: None,
            active_direct_agent: None,

            inspector: None,
            promote_input: None,
            promote_thread_id: None,
            flow_nodes: Vec::new(),
            selected_flow_node: 0,
            ensure_selected_node_visible: false,
            contract_expanded_override: HashMap::new(),
            run_collapse_overrides: HashMap::new(),

            detail_doc: DocViewport {
                following: true,
                ..DocViewport::default()
            },
            expanded_steps: HashSet::new(),
            expanded_tool_cards: HashSet::new(),
            expanded_tool_steps: HashSet::new(),
            expanded_auto_prompts: HashSet::new(),

            composer: Composer::new(),
            composer_area: Rect::default(),
            composer_dragging: false,
            active_draft_target: DraftTargetKey::RouterNewThread,
            drafts_by_target: HashMap::new(),
            local_unconfirmed: Vec::new(),
            in_flight_sends: HashMap::new(),

            board,
            chat: ChatState::default(),

            mermaid: None,
            return_stack: Vec::new(),
            toast: None,
            hits: HitMap::default(),
            last_area: Rect::default(),
            pending_copy: None,
            pending_requests: VecDeque::new(),
            last_query: RefreshQuery::default(),
        };
        app.last_query = app.current_query();
        app
    }

    pub fn display_time_zone(&self) -> &TimeZone {
        &self.display_tz
    }

    pub fn current_draft_target_key(&self) -> DraftTargetKey {
        match flow::flow_composer_target(self) {
            ComposerTarget::RouterNewThread => DraftTargetKey::RouterNewThread,
            ComposerTarget::ThreadFollowUp { thread_id, .. } => {
                DraftTargetKey::ThreadFollowUp(thread_id)
            }
            ComposerTarget::DirectWorker { assignment_id, .. } => {
                DraftTargetKey::DirectWorker(assignment_id)
            }
            ComposerTarget::DirectHelper { session_id, .. } => {
                DraftTargetKey::DirectHelper(session_id)
            }
        }
    }

    pub fn sync_composer_draft_target(&mut self) {
        if self.readonly_board {
            return;
        }
        let next = self.current_draft_target_key();
        if next != self.active_draft_target {
            let prev = std::mem::replace(&mut self.active_draft_target, next.clone());
            let draft = self.composer.take_draft();
            if draft.text().is_empty() {
                self.drafts_by_target.remove(&prev);
            } else {
                self.drafts_by_target.insert(prev, draft);
            }
            if let Some(saved) = self.drafts_by_target.remove(&next) {
                self.composer.restore_submission(saved);
            }
        }
    }

    fn restore_rejected_draft(&mut self, key: DraftTargetKey, mut entry: Entry) {
        if entry.text().trim().is_empty() {
            return;
        }
        self.sync_composer_draft_target();
        if self.active_draft_target == key {
            if self.composer.is_empty() {
                self.composer.restore_submission(entry);
            } else {
                let current = self.composer.take_draft();
                entry.discard_rollback();
                entry.append_text(current.text());
                self.composer.restore_submission(entry);
            }
        } else {
            entry.discard_rollback();
            if let Some(existing) = self.drafts_by_target.get_mut(&key) {
                existing.append_text(entry.text());
            } else {
                self.drafts_by_target.insert(key, entry);
            }
        }
    }

    pub fn current_query(&self) -> RefreshQuery {
        let mut inspect_targets: Vec<(String, String)> = Vec::new();
        if self.mode == UiMode::Threads && !self.all_chat_selected {
            let mut push_unique = |target: (String, String)| {
                if inspect_targets.len() < MAX_INSPECT_TARGETS && !inspect_targets.contains(&target)
                {
                    inspect_targets.push(target);
                }
            };
            if let Some(insp) = self.inspector.as_ref()
                && let Some(target) = flow::inspector_session_target(&insp.step)
            {
                push_unique(target);
            }
            if let Some(detail) = self.matching_thread_detail() {
                for run in detail.runs.iter().rev() {
                    for step in &run.steps {
                        if self.expanded_steps.contains(&step.id)
                            && let Some(target) = flow::inspector_session_target(step)
                        {
                            push_unique(target);
                        }
                    }
                }
            }
        }
        let load_chat_stream = self.mode == UiMode::Threads
            && (self.all_chat_selected || self.chat.pending_jump_id.is_some());
        let unconfirmed_direct_ids = self
            .local_unconfirmed
            .iter()
            .filter(|u| u.target_kind != "router")
            .map(|u| u.message_id.clone())
            .collect();
        RefreshQuery {
            mode: self.mode,
            readonly_board: self.readonly_board,
            selected_thread_id: self.selected_thread_id.clone(),
            inspect_targets,
            load_chat_stream,
            board_scope: self.board.selected_scope.clone(),
            board_search: (!self.board.search_query.trim().is_empty())
                .then(|| self.board.search_query.clone()),
            board_selected_task_id: self.board.selected_task_id.clone(),
            chat_limit: self.chat.chat_limit,
            chat_anchor_seq: self.chat.anchor_seq,
            unconfirmed_direct_ids,
        }
    }

    fn sync_query_if_changed(&mut self) {
        let next = self.current_query();
        if next != self.last_query {
            self.last_query = next.clone();
            self.pending_requests
                .push_back(WorkerRequest::UpdateQuery(next));
        }
    }

    pub fn drain_requests(&mut self) -> Vec<WorkerRequest> {
        self.pending_requests.drain(..).collect()
    }

    pub fn take_pending_copy(&mut self) -> Option<String> {
        self.pending_copy.take()
    }

    pub fn set_toast(&mut self, text: impl Into<String>, level: ToastLevel) {
        self.toast = Some(Toast {
            text: text.into(),
            level,
            ticks_left: 24,
        });
    }

    pub fn tick(&mut self) {
        self.now_ms = now_ms();
        if let Some(toast) = &mut self.toast {
            if toast.ticks_left <= 1 {
                self.toast = None;
            } else {
                toast.ticks_left -= 1;
            }
        }
    }

    pub fn needs_you_count(&self) -> i64 {
        let thread_needs = self.snapshot.threads.iter().filter(|t| t.needs_you).count() as i64;
        thread_needs + self.local_unconfirmed.len() as i64
    }

    pub fn selected_unconfirmed(&self) -> Option<&UnconfirmedMessage> {
        let id = self.selected_unconfirmed_id.as_deref()?;
        self.local_unconfirmed
            .iter()
            .find(|u| u.target_kind == "router" && u.message_id == id)
    }

    pub fn unconfirmed_for_target(
        &self,
        target_kind: &str,
        target_id: &str,
    ) -> Vec<UnconfirmedMessage> {
        self.local_unconfirmed
            .iter()
            .filter(|u| u.target_kind == target_kind && u.target_id == target_id)
            .cloned()
            .collect()
    }

    pub fn selected_thread_row(&self) -> Option<&ThreadSummaryRow> {
        if self.selected_unconfirmed_id.is_some() {
            return None;
        }
        self.selected_thread_id
            .as_deref()
            .and_then(|id| self.snapshot.threads.iter().find(|t| t.id == id))
            .or_else(|| {
                first_priority_thread_id(&self.snapshot.threads)
                    .and_then(|id| self.snapshot.threads.iter().find(|t| t.id == id))
            })
            .or_else(|| self.snapshot.threads.first())
    }

    pub fn matching_thread_detail(&self) -> Option<&ThreadWorkflowDetail> {
        let expected_id = self
            .selected_thread_id
            .as_deref()
            .or_else(|| self.selected_thread_row().map(|t| t.id.as_str()))?;
        self.snapshot
            .selected_thread_detail
            .as_ref()
            .filter(|d| d.thread.id == expected_id)
    }

    /// Current Braille spinner glyph derived from monotonic uptime (zero I/O).
    pub fn spinner_glyph(&self) -> &'static str {
        spinner_glyph(self.started_at.elapsed().as_millis() as u64)
    }

    /// Returns `true` when Router is currently routing a turn.
    pub fn router_is_routing(&self) -> bool {
        self.snapshot.router_status.connected
            && self.snapshot.router_status.state_label() == "routing"
    }

    /// Returns `true` only when an animated Braille spinner is visibly active on screen.
    pub fn has_active_spinner(&self) -> bool {
        if self.readonly_board {
            return false;
        }
        if self.router_is_routing() {
            return true;
        }
        if self.mode == UiMode::Threads && !self.all_chat_selected {
            if let Some(insp) = self.inspector.as_ref()
                && let Some(d) = self.matching_thread_detail()
            {
                if let Some(r) = d.runs.iter().find(|r| r.run_seq == insp.run_seq)
                    && flow::is_step_running_now(self, d, r, &insp.step)
                {
                    return true;
                }
                if self.snapshot.router_status.connected
                    && let Some(key) = flow::inspector_session_target(&insp.step)
                    && !self.snapshot.session_transcripts.contains_key(&key)
                {
                    return true;
                }
            } else if let Some(d) = self.matching_thread_detail() {
                if d.runs.iter().any(|r| {
                    r.steps
                        .iter()
                        .any(|s| flow::is_step_running_now(self, d, r, s))
                }) {
                    return true;
                }
                if self.snapshot.router_status.connected
                    && d.runs.iter().flat_map(|r| r.steps.iter()).any(|s| {
                        self.expanded_steps.contains(&s.id)
                            && flow::inspector_session_target(s).is_some_and(|k| {
                                !self.snapshot.session_transcripts.contains_key(&k)
                            })
                    })
                {
                    return true;
                }
            }
        }
        false
    }

    pub fn has_thread_return_target(&self) -> bool {
        self.mode == UiMode::Threads
            && self.all_chat_selected
            && matches!(self.return_stack.last(), Some(FlowReturn::Thread(_)))
    }

    pub fn open_inspector(&mut self, thread_id: String, run_seq: usize, step: WorkflowStepRow) {
        self.inspector = Some(ActiveInspector {
            thread_id,
            run_seq,
            step,
        });
        self.promote_input = None;
        self.promote_thread_id = None;
        self.detail_doc.clear_selection();
        self.detail_doc.scroll_top = 0;
        self.detail_doc.following = false;
        self.flow_focus = FlowFocus::Detail;
        self.sync_composer_draft_target();
        self.sync_query_if_changed();
    }

    pub fn close_inspector(&mut self) {
        if self.inspector.take().is_some() {
            self.detail_doc.clear_selection();
            self.ensure_selected_node_visible = true;
            self.flow_focus = FlowFocus::Detail;
            self.sync_composer_draft_target();
            self.sync_query_if_changed();
        }
    }

    /// Applies an asynchronous [`WorkerEvent`] delivered by [`crate::ui::data::DataWorker`].
    pub fn apply_worker_event(&mut self, event: WorkerEvent) {
        self.now_ms = now_ms();
        match event {
            WorkerEvent::Snapshot(snap) => {
                self.snapshot = *snap;
                self.reconcile_after_snapshot();
                self.sync_composer_draft_target();
                self.sync_query_if_changed();
            }
            WorkerEvent::SendResult {
                target_kind,
                target_id,
                message_id,
                result,
            } => match result {
                Ok(ack) => {
                    let sent = self.in_flight_sends.remove(&message_id);
                    self.local_unconfirmed
                        .retain(|u| u.message_id != message_id);
                    if self.selected_unconfirmed_id.as_deref() == Some(message_id.as_str()) {
                        self.selected_unconfirmed_id = None;
                    }
                    if target_kind == "router" && self.mode == UiMode::Threads {
                        if self.all_chat_selected {
                            // Stay in pinned `Chat · All Messages` for natural conversation.
                            self.chat.anchor_seq = None;
                            self.chat.viewport.following = true;
                        } else if let Some(tid) = sent.as_ref().and_then(|s| s.thread_id.clone()) {
                            self.selected_thread_id = Some(tid);
                            self.detail_doc.following = true;
                            self.detail_doc.jump_to_bottom();
                        } else {
                            self.selected_thread_id = Some(format!("req:{}", ack.message_id));
                            self.inspector = None;
                            self.active_direct_agent = None;
                            self.detail_doc.following = true;
                        }
                    }
                    let msg = match target_kind.as_str() {
                        "router" => match ack.user_seq {
                            Some(seq) => format!("Sent to Router as #U{seq}"),
                            None => "Sent to Router".to_owned(),
                        },
                        "worker" => format!("Sent to Worker ({})", ack.delivery),
                        "helper" => format!("Sent to Helper ({})", ack.delivery),
                        _ => "Message sent".to_owned(),
                    };
                    self.set_toast(msg, ToastLevel::Success);
                    self.sync_query_if_changed();
                }
                Err(err) => {
                    let in_flight = self.in_flight_sends.remove(&message_id);
                    match classify_send_error(&err) {
                        SendFailureKind::Rejected => {
                            self.local_unconfirmed
                                .retain(|u| u.message_id != message_id);
                            if self.selected_unconfirmed_id.as_deref() == Some(message_id.as_str())
                            {
                                self.selected_unconfirmed_id = None;
                            }
                            if let Some(sent) = in_flight {
                                let entry = sent
                                    .draft_entry
                                    .unwrap_or_else(|| Entry::new(sent.sent_text));
                                self.restore_rejected_draft(sent.draft_key, entry);
                            }
                            self.set_toast(
                                format!("Send rejected (draft restored): {err}"),
                                ToastLevel::Error,
                            );
                        }
                        SendFailureKind::Unconfirmed => {
                            let (target_label, sent_text, thread_id, created_at) = match in_flight {
                                Some(sent) => (
                                    sent.target_label,
                                    sent.sent_text,
                                    sent.thread_id,
                                    sent.created_at,
                                ),
                                None => (
                                    default_target_label(&target_kind, &target_id),
                                    String::new(),
                                    None,
                                    now_ms(),
                                ),
                            };
                            if let Some(existing) = self
                                .local_unconfirmed
                                .iter_mut()
                                .find(|u| u.message_id == message_id)
                            {
                                existing.error = err.clone();
                            } else if !sent_text.is_empty() {
                                self.local_unconfirmed.insert(
                                    0,
                                    UnconfirmedMessage {
                                        target_kind: target_kind.clone(),
                                        target_id: target_id.clone(),
                                        target_label,
                                        message_id: message_id.clone(),
                                        thread_id,
                                        text: sent_text,
                                        error: err.clone(),
                                        created_at,
                                    },
                                );
                            }
                            if target_kind == "router" && self.mode == UiMode::Threads {
                                self.selected_unconfirmed_id = Some(message_id);
                                self.inspector = None;
                            }
                            self.set_toast(
                                format!("Unconfirmed (not resent): {err}"),
                                ToastLevel::Warning,
                            );
                        }
                    }
                    self.sync_query_if_changed();
                }
            },
            WorkerEvent::DismissResult { session_id, result } => match result {
                Ok(true) => self.set_toast(
                    format!("Dismissed Helper {}", short_id(&session_id)),
                    ToastLevel::Success,
                ),
                Ok(false) => self.set_toast("Helper was already dismissed", ToastLevel::Info),
                Err(err) => self.set_toast(format!("Dismiss failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::PinThreadResult {
                thread_id: _,
                pinned,
                result,
            } => match result {
                Ok(_) => {
                    let msg = if pinned {
                        "Pinned thread (protected from TTL expiry)"
                    } else {
                        "Unpinned thread"
                    };
                    self.set_toast(msg, ToastLevel::Success);
                }
                Err(err) => self.set_toast(format!("Pin failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::PromoteThreadResult {
                thread_id: _,
                scope,
                result,
            } => match result {
                Ok(val) => {
                    if let Some(new_tid) = val["thread_id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        self.selected_thread_id = Some(new_tid.to_owned());
                    }
                    self.set_toast(format!("Promoted to project {scope}"), ToastLevel::Success);
                    self.sync_query_if_changed();
                }
                Err(err) => self.set_toast(format!("Promote failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::SearchResult { query, result } => {
                self.chat.last_searched_query = query;
                match result {
                    Ok(hits) => {
                        self.chat.search_hits = hits;
                        self.chat.search_selected = 0;
                        self.chat.search_error = None;
                    }
                    Err(err) => {
                        self.chat.search_hits.clear();
                        self.chat.search_error = Some(err);
                    }
                }
            }
            WorkerEvent::LocateResult { message_id, result } => match result {
                Ok(Some(seq)) => {
                    self.chat.anchor_seq = Some(seq);
                    self.chat.pending_jump_id = Some(message_id);
                    self.sync_query_if_changed();
                }
                Ok(None) => self.set_toast("Message not found in history", ToastLevel::Warning),
                Err(err) => self.set_toast(format!("Locate failed: {err}"), ToastLevel::Error),
            },
        }
    }

    fn reconcile_after_snapshot(&mut self) {
        if !self.snapshot.ledger_ok {
            return;
        }

        // Reconcile locally unconfirmed messages against authoritative ledger state:
        // - Router messages confirm once their message_id appears in any Thread's `request_ids`.
        // - Worker / Helper direct messages reconcile strictly via `snapshot.direct_receipts`
        //   (`DirectMessage.state`). Never auto-resend anything.
        enum DirectReceiptOutcome {
            Delivered,
            Failed(Option<String>),
            Unknown(Option<String>),
            Pending,
        }

        let mut failed_restores: Vec<(DraftTargetKey, String, String)> = Vec::new();
        let mut idx = 0;
        while idx < self.local_unconfirmed.len() {
            match self.local_unconfirmed[idx].target_kind.as_str() {
                "router" => {
                    let mid = &self.local_unconfirmed[idx].message_id;
                    let confirmed = self
                        .snapshot
                        .threads
                        .iter()
                        .any(|t| t.request_ids.iter().any(|r| r == mid));
                    if confirmed {
                        let removed = self.local_unconfirmed.remove(idx);
                        self.in_flight_sends.remove(&removed.message_id);
                    } else {
                        idx += 1;
                    }
                }
                "worker" | "helper" => {
                    let outcome = match self.snapshot.direct_receipts.iter().find(|dm| {
                        dm.id == self.local_unconfirmed[idx].message_id
                            && dm.target_kind == self.local_unconfirmed[idx].target_kind
                            && dm.target_id == self.local_unconfirmed[idx].target_id
                    }) {
                        Some(dm)
                            if matches!(
                                dm.state.as_str(),
                                "direct" | "via_router" | "queued_effect"
                            ) =>
                        {
                            DirectReceiptOutcome::Delivered
                        }
                        Some(dm) if dm.state == "failed" => {
                            DirectReceiptOutcome::Failed(dm.error.clone())
                        }
                        Some(dm) if dm.state == "unknown" => {
                            DirectReceiptOutcome::Unknown(dm.error.clone())
                        }
                        _ => DirectReceiptOutcome::Pending,
                    };
                    match outcome {
                        DirectReceiptOutcome::Delivered => {
                            let removed = self.local_unconfirmed.remove(idx);
                            self.in_flight_sends.remove(&removed.message_id);
                        }
                        DirectReceiptOutcome::Failed(dm_error) => {
                            let removed = self.local_unconfirmed.remove(idx);
                            self.in_flight_sends.remove(&removed.message_id);
                            let key = draft_target_key_for_unconfirmed(
                                &removed.target_kind,
                                &removed.target_id,
                                removed.thread_id.as_deref(),
                            );
                            let reason = dm_error
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                                .unwrap_or_else(|| "delivery failed on server".to_owned());
                            failed_restores.push((key, removed.text, reason));
                        }
                        DirectReceiptOutcome::Unknown(dm_error) => {
                            let status_note = dm_error
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                                .unwrap_or_else(|| {
                                    "Server delivery state unknown; inspect target session before dismissing"
                                        .to_owned()
                                });
                            self.local_unconfirmed[idx].error = status_note;
                            idx += 1;
                        }
                        DirectReceiptOutcome::Pending => {
                            idx += 1;
                        }
                    }
                }
                _ => {
                    idx += 1;
                }
            }
        }

        if let Some(uid) = self.selected_unconfirmed_id.as_deref()
            && !self
                .local_unconfirmed
                .iter()
                .any(|u| u.target_kind == "router" && u.message_id == *uid)
        {
            self.selected_unconfirmed_id = None;
        }

        // Preserve explicit Thread selection when still present; otherwise pick top priority Thread.
        // Smoothly follow `req:<mid>` when backend upgrades it to `task:<tid>` or `helper:<sid>`.
        if !self.all_chat_selected && self.selected_unconfirmed_id.is_none() {
            let valid = self
                .selected_thread_id
                .as_deref()
                .is_some_and(|id| self.snapshot.threads.iter().any(|t| t.id == id));
            if !valid {
                let upgraded = self
                    .selected_thread_id
                    .as_deref()
                    .and_then(|id| {
                        id.strip_prefix("req:")
                            .or_else(|| id.strip_prefix("active:"))
                    })
                    .and_then(|mid| {
                        self.snapshot
                            .threads
                            .iter()
                            .find(|t| t.request_ids.iter().any(|r| r == mid))
                            .map(|t| t.id.clone())
                    });
                if let Some(new_tid) = upgraded {
                    self.selected_thread_id = Some(new_tid);
                } else {
                    let next = first_priority_thread_id(&self.snapshot.threads)
                        .map(str::to_owned)
                        .or_else(|| self.snapshot.threads.first().map(|t| t.id.clone()));
                    if self.selected_thread_id != next {
                        self.selected_thread_id = next;
                        self.clear_thread_view_state();
                    }
                }
            }
        }

        // Clear active direct agent if the selected thread changed.
        if let Some(da) = self.active_direct_agent.as_ref()
            && self.selected_thread_id.as_deref() != Some(da.thread_id.as_str())
        {
            self.active_direct_agent = None;
        }

        // Keep live step status fresh inside an open Node Inspector.
        if let Some(insp) = self.inspector.as_mut()
            && let Some(detail) = self
                .snapshot
                .selected_thread_detail
                .as_ref()
                .filter(|d| d.thread.id == insp.thread_id)
            && let Some(run) = detail.runs.iter().find(|r| r.run_seq == insp.run_seq)
            && let Some(fresh_step) = run.steps.iter().find(|s| s.id == insp.step.id)
        {
            insp.step = fresh_step.clone();
        }

        // Keep Board selection synced to populated columns.
        if let Some(board_snap) = self.snapshot.board.as_ref() {
            let (tasks, _) = board::column_tasks_in(Some(board_snap), self.board.selected_col);
            let current_valid = self
                .board
                .selected_task_id
                .as_deref()
                .is_some_and(|id| tasks.iter().any(|t| t.id == id));
            if !current_valid {
                if let Some(first) = tasks.first() {
                    self.board.selected_row = 0;
                    self.board.selected_task_id = Some(first.id.clone());
                } else if let Some((col_idx, row_idx, id)) =
                    find_first_board_task(board_snap, self.board.selected_task_id.as_deref())
                {
                    self.board.selected_col = col_idx;
                    self.board.selected_row = row_idx;
                    self.board.selected_task_id = Some(id);
                } else {
                    self.board.selected_row = 0;
                    self.board.selected_task_id = None;
                }
            } else if let Some(id) = self.board.selected_task_id.as_deref()
                && let Some(pos) = tasks.iter().position(|t| t.id == id)
            {
                self.board.selected_row = pos;
            }
        }

        for (key, text, reason) in failed_restores {
            self.restore_rejected_draft(key, Entry::new(text));
            self.set_toast(
                format!("Direct message failed (draft restored): {reason}"),
                ToastLevel::Error,
            );
        }
    }

    /// Pure-memory rendering entry point (strictly zero SQLite / IPC / FS I/O).
    pub fn draw(&mut self, frame: &mut Frame) -> Option<Position> {
        let area = frame.area();
        self.draw_buffer(frame.buffer_mut(), area)
    }

    /// Pure-memory buffer render helper (also directly usable in headless tests).
    pub fn draw_buffer(&mut self, buf: &mut Buffer, area: Rect) -> Option<Position> {
        self.last_area = area;
        self.hits.clear();
        if area.is_empty() {
            return None;
        }
        let theme = self.theme;
        let chrome = split_chrome(area);
        let top_hints = self.current_top_hints();
        let topbar_focused = self.is_topbar_focused();

        let readonly_board_counts = self.snapshot.board.as_ref().map(|b| {
            (
                b.counts.total,
                b.counts.done,
                b.counts.backlog,
                b.counts.cancelled,
            )
        });
        let threads_total = self.snapshot.threads.len()
            + self
                .local_unconfirmed
                .iter()
                .filter(|u| u.target_kind == "router")
                .count();

        draw_top_bar(
            buf,
            &chrome,
            self.readonly_board,
            self.board.selected_scope.as_deref(),
            readonly_board_counts,
            self.mode,
            threads_total,
            self.needs_you_count(),
            top_hints,
            topbar_focused,
            &theme,
            &mut self.hits,
        );

        let caret = if self.mermaid.is_some() {
            self.draw_mermaid_overlay(buf, chrome.body);
            None
        } else {
            match self.mode {
                UiMode::Threads => flow::draw_flow(buf, chrome.body, chrome.scrollbar_x, self),
                UiMode::Board => board::draw_board(buf, chrome.body, chrome.scrollbar_x, self),
            }
        };

        let left_spans = self.build_footer_left_spans();
        let right_spans = self.build_footer_right_spans();
        draw_footer(buf, chrome.footer, left_spans, right_spans);

        caret
    }

    fn inspected_session_context(&self) -> Option<&ContextTelemetry> {
        if self.all_chat_selected {
            return None;
        }
        let target = if let Some(insp) = self.inspector.as_ref() {
            flow::inspector_session_target(&insp.step)
        } else if let Some(da) = self.active_direct_agent.as_ref() {
            da.session_id
                .as_ref()
                .map(|sid| (da.target_kind.clone(), sid.clone()))
        } else {
            None
        };
        let (kind, sid) = target?;
        let tr_ctx = self
            .snapshot
            .session_transcripts
            .get(&(kind, sid.clone()))
            .and_then(|t| t.context.as_ref());
        let ov_ctx = self
            .snapshot
            .router_status
            .session_overlays
            .get(&sid)
            .and_then(|o| o.context.as_ref());
        tr_ctx.or(ov_ctx)
    }

    fn has_active_footer_telemetry(&self) -> bool {
        let ctx = self.inspected_session_context().or(self
            .snapshot
            .router_status
            .router_context
            .as_ref());
        ctx.is_some_and(|c| !format_footer_telemetry_spans(c, &self.theme).is_empty())
    }

    fn build_footer_left_spans(&self) -> Vec<Span<'static>> {
        let theme = &self.theme;
        let accent = theme.styles.accent();
        let text = theme.styles.text();
        let bold = theme.styles.bold();
        let sep = || Span::styled(" · ", theme.styles.meta());

        let mut spans = vec![Span::styled("▸ ", accent), Span::styled("superagent", text)];

        if let Some(view) = &self.mermaid {
            let mode_label = if view.showing_source {
                "Source"
            } else {
                "Diagram"
            };
            spans.push(sep());
            spans.push(Span::styled("Mermaid", bold));
            spans.push(sep());
            spans.push(Span::styled(mode_label, theme.styles.dim()));
            return spans;
        }

        match self.mode {
            UiMode::Threads => {
                spans.push(sep());
                if self.all_chat_selected {
                    spans.push(Span::styled("Threads · Chat", bold));
                    if let Some(mr) = self.snapshot.router_status.model_reasoning() {
                        spans.push(sep());
                        push_footer_model_spans(&mut spans, &mr, theme);
                    }
                    if self.has_active_footer_telemetry() {
                        spans.push(sep());
                        spans.push(Span::styled(
                            self.snapshot.router_status.state_label(),
                            theme.styles.dim(),
                        ));
                    }
                } else if let Some(insp) = &self.inspector {
                    let stage_label = match insp.step.stage {
                        StepStage::Trigger => "Trigger",
                        StepStage::Route => "Route",
                        StepStage::Execute => match insp.step.target_kind.as_str() {
                            "worker" => "Worker",
                            "helper" => "Helper·mem",
                            _ => "Execute",
                        },
                        StepStage::Report => "Report",
                        StepStage::Deliver => "Deliver",
                    };
                    spans.push(Span::styled(format!("Threads · {stage_label}"), bold));
                    if let Some(mr) = self
                        .inspected_session_context()
                        .and_then(ContextTelemetry::model_reasoning)
                        .or_else(|| self.snapshot.router_status.model_reasoning())
                    {
                        spans.push(sep());
                        push_footer_model_spans(&mut spans, &mr, theme);
                    }
                } else {
                    spans.push(Span::styled("Threads", bold));
                    if let Some(t) = self.selected_thread_row()
                        && let Some(sc) = t.scope.as_deref().filter(|s| !s.trim().is_empty())
                    {
                        spans.push(sep());
                        spans.push(Span::styled(
                            sc.to_owned(),
                            theme.surface.tag_project_style(),
                        ));
                    }
                    if let Some(mr) = self.snapshot.router_status.model_reasoning() {
                        spans.push(sep());
                        push_footer_model_spans(&mut spans, &mr, theme);
                    }
                }
            }
            UiMode::Board => {
                spans.push(sep());
                spans.push(Span::styled(
                    if self.readonly_board {
                        "Board (read-only)"
                    } else {
                        "Board"
                    },
                    bold,
                ));
                if let Some(sc) = &self.board.selected_scope {
                    spans.push(sep());
                    spans.push(Span::styled(sc.clone(), theme.surface.tag_project_style()));
                }
                if !self.readonly_board
                    && let Some(mr) = self.snapshot.router_status.model_reasoning()
                {
                    spans.push(sep());
                    push_footer_model_spans(&mut spans, &mr, theme);
                }
            }
        }

        spans
    }

    fn build_footer_right_spans(&self) -> Vec<Span<'static>> {
        let theme = &self.theme;
        if let Some(toast) = &self.toast {
            let style = match toast.level {
                ToastLevel::Info => theme.styles.accent(),
                ToastLevel::Success => theme.styles.success(),
                ToastLevel::Warning => theme.styles.warning(),
                ToastLevel::Error => theme.styles.failure(),
            };
            return vec![Span::styled(toast.text.clone(), style)];
        }
        if !self.snapshot.ledger_ok
            && let Some(err) = &self.snapshot.ledger_error
        {
            return vec![Span::styled(
                format!("! Ledger: {}", single_line_preview(err, 42)),
                theme.styles.failure(),
            )];
        }
        if self.readonly_board {
            let label = if let Some(b) = &self.snapshot.board {
                format!("{} tasks · read-only", b.counts.total)
            } else {
                "read-only".to_owned()
            };
            return vec![Span::styled(label, theme.styles.dim())];
        }

        let rs = &self.snapshot.router_status;
        let active_ctx = self.inspected_session_context().or(self
            .snapshot
            .router_status
            .router_context
            .as_ref());

        if let Some(ctx) = active_ctx {
            let tele = format_footer_telemetry_spans(ctx, theme);
            if !tele.is_empty() {
                return tele;
            }
        }

        if !rs.connected {
            vec![
                Span::styled("○ ", theme.styles.warning()),
                Span::styled("Router offline", theme.styles.dim()),
            ]
        } else {
            let state = rs.state_label();
            let (dot, dot_style) = match state {
                "routing" => ("● ", theme.styles.accent()),
                "queued" => ("◌ ", theme.styles.warning()),
                _ => ("● ", theme.styles.success()),
            };
            vec![
                Span::styled(dot, dot_style),
                Span::styled(format!("Router {state}"), theme.styles.dim()),
            ]
        }
    }

    fn draw_mermaid_overlay(&mut self, buf: &mut Buffer, body: Rect) {
        let Some(view) = self.mermaid.as_mut() else {
            return;
        };
        if body.is_empty() || body.height < 3 {
            return;
        }
        let theme = self.theme;
        let hdr = Rect::new(body.x, body.y, body.width, 1);

        let title = if view.showing_source {
            "Mermaid Source"
        } else {
            "Mermaid Diagram (2D pan)"
        };
        set_text_clipped(
            buf,
            hdr.x,
            hdr.y,
            hdr.width.saturating_sub(24),
            title,
            theme.styles.title(),
        );

        let back = "[← Back]";
        let bw = wrap::width(back) as u16;
        let bx = hdr.right().saturating_sub(bw);
        if hdr.width > bw + 4 {
            buf.set_string(
                bx,
                hdr.y,
                back,
                theme.styles.accent().add_modifier(Modifier::BOLD),
            );
            let back_rect = Rect::new(bx, hdr.y, bw, 1);
            view.back = back_rect;
            self.hits.push(back_rect, HitTarget::MermaidClose);
        }

        if !view.lines.is_empty() {
            let toggle = if view.showing_source {
                "[Diagram]"
            } else {
                "[Source]"
            };
            let tw = wrap::width(toggle) as u16;
            let tx = bx.saturating_sub(tw + 2);
            if tx > hdr.x + 14 {
                buf.set_string(tx, hdr.y, toggle, theme.styles.dim());
                self.hits
                    .push(Rect::new(tx, hdr.y, tw, 1), HitTarget::MermaidToggleSource);
            }
        }

        chrome::draw_rule(buf, body.x, body.y + 1, body.width, true, theme.styles);

        let content = Rect::new(
            body.x,
            body.y + 2,
            body.width,
            body.height.saturating_sub(2),
        );
        mermaid::render_mermaid_body(buf, content, theme.styles, view);
    }

    fn current_top_hints(&self) -> &'static [(&'static str, &'static str)] {
        if self.mermaid.is_some() {
            return &[("←→↑↓", "pan"), ("s", "source"), ("esc", "close")];
        }
        if self.promote_input.is_some() {
            return &[("enter", "promote"), ("esc", "cancel")];
        }
        if self.is_topbar_focused() {
            return &[("←→", "switch view"), ("↓/enter", "open"), ("tab", "focus")];
        }
        match self.mode {
            UiMode::Threads => match self.flow_focus {
                FlowFocus::TopBar => {
                    &[("←→", "switch view"), ("↓/enter", "open"), ("tab", "focus")]
                }
                FlowFocus::ListFilter => &[("enter", "apply"), ("esc", "clear")],
                FlowFocus::List => &[
                    ("tab", "focus"),
                    ("0", "chat"),
                    ("/", "filter"),
                    ("enter", "expand"),
                    ("ctrl+←/→", "view"),
                ],
                FlowFocus::Detail => {
                    if self.all_chat_selected {
                        if self.chat.search_open {
                            &[("↑↓", "select"), ("enter", "jump"), ("esc", "close")]
                        } else {
                            &[
                                ("/", "search"),
                                ("↑↓", "scroll"),
                                ("tab", "focus"),
                                ("ctrl+←/→", "view"),
                            ]
                        }
                    } else if self.inspector.is_some() {
                        &[
                            ("↑↓", "scroll"),
                            ("enter", "toggle"),
                            ("esc", "back to flow"),
                            ("tab", "focus"),
                        ]
                    } else {
                        &[
                            ("↑↓", "node"),
                            ("enter", "expand"),
                            ("e", "all"),
                            ("f", "full"),
                            ("tab", "focus"),
                        ]
                    }
                }
                FlowFocus::Composer => &[
                    ("enter", "send"),
                    ("tab", "focus"),
                    ("ctrl+←/→", "view"),
                    ("esc", "list"),
                ],
            },
            UiMode::Board => match self.board.focus {
                BoardFocus::TopBar => {
                    &[("←→", "switch view"), ("↓/enter", "open"), ("tab", "focus")]
                }
                BoardFocus::Search => &[("enter", "apply"), ("esc", "close")],
                BoardFocus::Detail => {
                    if self.readonly_board {
                        &[("↑↓", "scroll"), ("tab", "focus"), ("esc", "board")]
                    } else {
                        &[
                            ("↑↓", "scroll"),
                            ("enter", "open thread"),
                            ("tab", "focus"),
                            ("esc", "board"),
                        ]
                    }
                }
                _ => {
                    if self.readonly_board {
                        &[
                            ("/", "filter"),
                            ("←→", "col"),
                            ("↑↓", "card"),
                            ("esc", "close"),
                        ]
                    } else {
                        &[
                            ("/", "filter"),
                            ("←→", "col"),
                            ("↑↓", "card"),
                            ("enter", "open thread"),
                        ]
                    }
                }
            },
        }
    }

    fn is_topbar_focused(&self) -> bool {
        if self.readonly_board {
            return false;
        }
        match self.mode {
            UiMode::Threads => self.flow_focus == FlowFocus::TopBar,
            UiMode::Board => self.board.focus == BoardFocus::TopBar,
        }
    }

    fn switch_mode(&mut self, mode: UiMode) {
        if self.readonly_board && mode != UiMode::Board {
            return;
        }
        self.promote_input = None;
        self.promote_thread_id = None;
        self.mode = mode;
    }

    fn handle_topbar_key(&mut self, key: KeyEvent) {
        match key.code {
            KeyCode::Right => {
                let next = self.mode.next();
                self.switch_mode(next);
                self.set_topbar_focus_for_mode();
            }
            KeyCode::Left => {
                let prev = self.mode.prev();
                self.switch_mode(prev);
                self.set_topbar_focus_for_mode();
            }
            KeyCode::Down | KeyCode::Enter => match self.mode {
                UiMode::Threads => self.flow_focus = FlowFocus::List,
                UiMode::Board => self.board.focus = BoardFocus::Kanban,
            },
            KeyCode::Esc => match self.mode {
                UiMode::Threads => self.flow_focus = FlowFocus::List,
                UiMode::Board => self.board.focus = BoardFocus::Kanban,
            },
            _ => {}
        }
    }

    fn set_topbar_focus_for_mode(&mut self) {
        match self.mode {
            UiMode::Threads => self.flow_focus = FlowFocus::TopBar,
            UiMode::Board => self.board.focus = BoardFocus::TopBar,
        }
    }

    /// Processes one crossterm terminal event (key, mouse, paste, or resize).
    pub fn handle_event(&mut self, event: Event) {
        self.now_ms = now_ms();
        self.sync_composer_draft_target();
        match event {
            Event::Key(key) => self.handle_key(key),
            Event::Mouse(mouse) => self.handle_mouse(mouse),
            Event::Paste(text) => self.handle_paste(&text),
            Event::Resize(_, _) => {}
            _ => {}
        }
        self.sync_composer_draft_target();
        self.sync_query_if_changed();
    }

    fn handle_paste(&mut self, text: &str) {
        if self.mermaid.is_some() {
            return;
        }
        if let Some(buf) = self.promote_input.as_mut() {
            let clean = wrap::sanitize(text).replace('\n', " ").trim().to_owned();
            buf.push_str(&clean);
            return;
        }
        if self.mode == UiMode::Threads && self.flow_focus == FlowFocus::ListFilter {
            let clean = wrap::sanitize(text).replace('\n', " ").trim().to_owned();
            self.list_filter.push_str(&clean);
            self.snap_flow_selection_to_filtered();
            return;
        }
        if self.mode == UiMode::Board && self.board.focus == BoardFocus::Search {
            let clean = wrap::sanitize(text).replace('\n', " ").trim().to_owned();
            self.board.search_query.push_str(&clean);
            return;
        }
        if self.mode == UiMode::Threads
            && self.all_chat_selected
            && self.flow_focus == FlowFocus::Detail
            && self.chat.search_open
        {
            let clean = wrap::sanitize(text).replace('\n', " ").trim().to_owned();
            self.chat.search_query.push_str(&clean);
            return;
        }
        if self.readonly_board {
            return;
        }
        if self.mode == UiMode::Threads {
            self.flow_focus = FlowFocus::Composer;
            self.composer.insert(text);
        }
    }

    fn handle_key(&mut self, key: KeyEvent) {
        if key.kind == KeyEventKind::Release {
            return;
        }

        if self.mermaid.is_some() {
            self.handle_mermaid_key(key);
            return;
        }

        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('q' | 'Q'))
        {
            self.should_quit = true;
            return;
        }

        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c' | 'C'))
        {
            if self.copy_active_selection() {
                return;
            }
            if !self.readonly_board && !self.composer.is_empty() {
                self.composer.clear();
                self.set_toast("Cleared draft", ToastLevel::Info);
                return;
            }
            self.should_quit = true;
            return;
        }

        // Inline `[→ Proj]` promotion input intercepts keys cleanly.
        if self.promote_input.is_some() {
            self.handle_promote_input_key(key);
            return;
        }

        // Global Ctrl+Left / Ctrl+Right toggles the 2 domain views: Threads ↔ Board.
        if !self.readonly_board && key.modifiers.contains(KeyModifiers::CONTROL) {
            match key.code {
                KeyCode::Right => {
                    let next = self.mode.next();
                    self.switch_mode(next);
                    return;
                }
                KeyCode::Left => {
                    let prev = self.mode.prev();
                    self.switch_mode(prev);
                    return;
                }
                _ => {}
            }
        }

        match self.mode {
            UiMode::Threads => self.handle_threads_key(key),
            UiMode::Board => self.handle_board_key(key),
        }
    }

    fn handle_promote_input_key(&mut self, key: KeyEvent) {
        match key.code {
            KeyCode::Esc => {
                self.promote_input = None;
                self.promote_thread_id = None;
            }
            KeyCode::Enter => {
                let scope = self
                    .promote_input
                    .take()
                    .unwrap_or_default()
                    .trim()
                    .to_owned();
                let tid = self
                    .promote_thread_id
                    .take()
                    .or_else(|| self.selected_thread_id.clone());
                if scope.is_empty() {
                    self.set_toast("Project name cannot be empty", ToastLevel::Warning);
                    return;
                }
                if let Some(thread_id) = tid {
                    self.pending_requests
                        .push_back(WorkerRequest::PromoteThread { thread_id, scope });
                    self.set_toast("Promoting thread to project…", ToastLevel::Info);
                }
            }
            KeyCode::Backspace => {
                if let Some(buf) = self.promote_input.as_mut() {
                    buf.pop();
                }
            }
            KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                if let Some(buf) = self.promote_input.as_mut() {
                    buf.push(ch);
                }
            }
            _ => {}
        }
    }

    fn handle_mermaid_key(&mut self, key: KeyEvent) {
        if key.code == KeyCode::Esc {
            self.mermaid = None;
            return;
        }
        let Some(view) = self.mermaid.as_mut() else {
            return;
        };
        let page = (usize::from(view.body.height).saturating_sub(2)).max(4) as isize;
        match key.code {
            KeyCode::Char('s' | 'S') => {
                view.toggle_source();
            }
            KeyCode::Left | KeyCode::Char('h') => view.pan_by(-4, 0),
            KeyCode::Right | KeyCode::Char('l') => view.pan_by(4, 0),
            KeyCode::Up | KeyCode::Char('k') => view.pan_by(0, -1),
            KeyCode::Down | KeyCode::Char('j') => view.pan_by(0, 1),
            KeyCode::PageUp => view.pan_by(0, -page),
            KeyCode::PageDown => view.pan_by(0, page),
            KeyCode::Home => {
                view.x = 0;
                view.y = 0;
            }
            _ => {}
        }
    }

    fn handle_threads_key(&mut self, key: KeyEvent) {
        if self.flow_focus == FlowFocus::ListFilter {
            match key.code {
                KeyCode::Enter => {
                    self.flow_focus = FlowFocus::List;
                }
                KeyCode::Esc => {
                    if !self.list_filter.is_empty() {
                        self.list_filter.clear();
                        self.snap_flow_selection_to_filtered();
                    }
                    self.flow_focus = FlowFocus::List;
                }
                KeyCode::Backspace => {
                    self.list_filter.pop();
                    self.snap_flow_selection_to_filtered();
                }
                KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    self.list_filter.push(ch);
                    self.snap_flow_selection_to_filtered();
                }
                KeyCode::Tab => {
                    self.flow_focus = FlowFocus::Detail;
                }
                KeyCode::BackTab => {
                    self.flow_focus = FlowFocus::TopBar;
                }
                _ => {}
            }
            return;
        }

        if key.code == KeyCode::Tab && !key.modifiers.contains(KeyModifiers::CONTROL) {
            self.chat.search_open = false;
            self.flow_focus = self.flow_focus.next();
            return;
        }
        if key.code == KeyCode::BackTab {
            self.chat.search_open = false;
            self.flow_focus = self.flow_focus.prev();
            return;
        }

        // Shortcut `0` in non-input states jumps straight to pinned `Chat · All Messages`.
        if !matches!(self.flow_focus, FlowFocus::Composer | FlowFocus::ListFilter)
            && !(self.all_chat_selected && self.chat.search_open)
            && key.code == KeyCode::Char('0')
            && !key.modifiers.contains(KeyModifiers::CONTROL)
        {
            self.select_all_chat(true);
            return;
        }

        match self.flow_focus {
            FlowFocus::TopBar => self.handle_topbar_key(key),
            FlowFocus::List => match key.code {
                KeyCode::Char('/') if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    self.flow_focus = FlowFocus::ListFilter;
                }
                KeyCode::Up => self.move_flow_selection(-1),
                KeyCode::Down => self.move_flow_selection(1),
                KeyCode::Left => self.step_thread_filter(-1),
                KeyCode::Right => self.step_thread_filter(1),
                KeyCode::Enter => {
                    let narrow = self.last_area.width > 0 && self.last_area.width < WIDE_BREAKPOINT;
                    if narrow {
                        self.narrow_detail_open = true;
                    }
                    self.flow_focus = FlowFocus::Detail;
                }
                KeyCode::Esc if !self.pop_flow_return() && !self.list_filter.is_empty() => {
                    self.list_filter.clear();
                    self.snap_flow_selection_to_filtered();
                }
                _ => {}
            },
            FlowFocus::Detail => {
                if self.all_chat_selected {
                    self.handle_all_chat_detail_key(key);
                    return;
                }
                let page =
                    (usize::from(self.detail_doc.area.height).saturating_sub(2)).max(4) as isize;
                if self.inspector.is_some() {
                    // Full-pane Node Inspector mode: scroll transcript / toggle worked cards / Esc back to flow.
                    match key.code {
                        KeyCode::Up => self.detail_doc.scroll_by(-1),
                        KeyCode::Down => self.detail_doc.scroll_by(1),
                        KeyCode::PageUp => self.detail_doc.scroll_by(-page),
                        KeyCode::PageDown => self.detail_doc.scroll_by(page),
                        KeyCode::Home => self.detail_doc.jump_to_top(),
                        KeyCode::End => self.detail_doc.jump_to_bottom(),
                        KeyCode::Enter | KeyCode::Char(' ') => {
                            if let Some(m_idx) = self.detail_doc.visible_mermaid_index() {
                                self.open_mermaid_from_detail(m_idx);
                            } else if let Some(act) = self.detail_doc.visible_primary_action() {
                                self.trigger_detail_action(act);
                            }
                        }
                        KeyCode::Esc => {
                            if self.detail_doc.has_selection() {
                                self.detail_doc.clear_selection();
                            } else {
                                self.close_inspector();
                            }
                        }
                        _ => {}
                    }
                } else {
                    // Workflow Overview mode: smart `↑`/`↓` moves node cursor or scrolls long blocks,
                    // `Enter`/`Space` expands/collapses in place, `e` toggles all steps in current Run,
                    // `f` opens full-pane Inspector on Route/Execute.
                    match key.code {
                        KeyCode::Up => {
                            self.navigate_flow_detail(-1);
                        }
                        KeyCode::Down => {
                            self.navigate_flow_detail(1);
                        }
                        KeyCode::PageUp => {
                            self.detail_doc.scroll_by(-page);
                            self.sync_node_cursor_to_viewport();
                        }
                        KeyCode::PageDown => {
                            self.detail_doc.scroll_by(page);
                            self.sync_node_cursor_to_viewport();
                        }
                        KeyCode::Home => {
                            self.selected_flow_node = 0;
                            self.detail_doc.jump_to_top();
                        }
                        KeyCode::End => {
                            if !self.flow_nodes.is_empty() {
                                self.selected_flow_node = self.flow_nodes.len() - 1;
                            }
                            self.detail_doc.jump_to_bottom();
                        }
                        KeyCode::Enter | KeyCode::Char(' ') => {
                            if let Some(node) =
                                self.flow_nodes.get(self.selected_flow_node).cloned()
                            {
                                self.trigger_detail_action(node.action);
                            } else if let Some(m_idx) = self.detail_doc.visible_mermaid_index() {
                                self.open_mermaid_from_detail(m_idx);
                            } else if let Some(act) = self.detail_doc.visible_primary_action() {
                                self.trigger_detail_action(act);
                            }
                        }
                        KeyCode::Char('e' | 'E')
                            if !key.modifiers.contains(KeyModifiers::CONTROL) =>
                        {
                            self.toggle_expand_all_in_current_run();
                        }
                        KeyCode::Char('f' | 'F')
                            if !key.modifiers.contains(KeyModifiers::CONTROL) =>
                        {
                            self.open_full_inspector_for_current_node();
                        }
                        KeyCode::Esc => {
                            if self.detail_doc.has_selection() {
                                self.detail_doc.clear_selection();
                            } else if !self.pop_flow_return() {
                                self.narrow_detail_open = false;
                                self.flow_focus = FlowFocus::List;
                            }
                        }
                        _ => {}
                    }
                }
            }
            FlowFocus::Composer => {
                if key.code == KeyCode::Esc {
                    if self.composer.selection().is_some() {
                        self.composer.clear_selection();
                    } else if self.all_chat_selected || self.inspector.is_some() {
                        self.flow_focus = FlowFocus::Detail;
                    } else {
                        self.flow_focus = FlowFocus::List;
                    }
                    return;
                }
                if key.code == KeyCode::Enter && key.modifiers.is_empty() {
                    self.submit_composer();
                    return;
                }
                self.handle_composer_key(key);
            }
            FlowFocus::ListFilter => unreachable!(),
        }
    }

    fn navigate_flow_detail(&mut self, dir: isize) {
        if self.flow_nodes.is_empty() {
            self.detail_doc.scroll_by(dir * 3);
            return;
        }
        let vh = usize::from(self.detail_doc.area.height).max(1);
        let view_top = self.detail_doc.scroll_top;
        let view_bottom = view_top + vh;
        let cur = self.selected_flow_node.min(self.flow_nodes.len() - 1);

        if dir > 0 {
            if let Some(next_node) = self.flow_nodes.get(cur + 1) {
                if next_node.doc_row < view_bottom.saturating_add(4)
                    || self.detail_doc.scroll_top >= self.detail_doc.max_scroll()
                {
                    self.selected_flow_node = cur + 1;
                    self.ensure_selected_node_visible = true;
                } else {
                    self.detail_doc.scroll_by(3);
                }
            } else {
                self.detail_doc.scroll_by(3);
            }
        } else {
            let cur_row = self.flow_nodes[cur].doc_row;
            if cur_row.saturating_add(4) < view_top {
                self.detail_doc.scroll_by(-3);
            } else if cur > 0 {
                let prev_node = &self.flow_nodes[cur - 1];
                if prev_node.doc_row.saturating_add(4) >= view_top
                    || self.detail_doc.scroll_top == 0
                {
                    self.selected_flow_node = cur - 1;
                    self.ensure_selected_node_visible = true;
                } else {
                    self.detail_doc.scroll_by(-3);
                }
            } else {
                self.detail_doc.scroll_by(-3);
            }
        }
    }

    fn toggle_expand_all_in_current_run(&mut self) {
        let Some(detail) = self.matching_thread_detail().cloned() else {
            return;
        };
        let run_seq = self
            .flow_nodes
            .get(self.selected_flow_node)
            .and_then(|n| n.run_seq)
            .or_else(|| detail.runs.last().map(|r| r.run_seq));
        let Some(seq) = run_seq else {
            return;
        };
        let Some(run) = detail.runs.iter().find(|r| r.run_seq == seq) else {
            return;
        };
        self.run_collapse_overrides
            .insert((detail.thread.id.clone(), seq), true);
        let all_expanded = run
            .steps
            .iter()
            .all(|s| self.expanded_steps.contains(&s.id));
        if all_expanded {
            for step in &run.steps {
                self.expanded_steps.remove(&step.id);
            }
        } else {
            for step in &run.steps {
                self.expanded_steps.insert(step.id.clone());
            }
        }
    }

    fn open_full_inspector_for_current_node(&mut self) {
        let Some(detail) = self.matching_thread_detail().cloned() else {
            return;
        };
        let Some(node) = self.flow_nodes.get(self.selected_flow_node).cloned() else {
            return;
        };
        let (Some(run_seq), Some(step_id)) = (node.run_seq, node.step_id) else {
            return;
        };
        if let Some(run) = detail.runs.iter().find(|r| r.run_seq == run_seq)
            && let Some(step) = run.steps.iter().find(|s| s.id == step_id).cloned()
            && matches!(step.stage, StepStage::Route | StepStage::Execute)
        {
            self.open_inspector(detail.thread.id, run_seq, step);
        }
    }

    fn clear_thread_view_state(&mut self) {
        self.inspector = None;
        self.active_direct_agent = None;
        self.promote_input = None;
        self.promote_thread_id = None;
        self.selected_flow_node = 0;
        self.expanded_steps.clear();
        self.expanded_tool_cards.clear();
        self.expanded_tool_steps.clear();
        self.expanded_auto_prompts.clear();
    }

    /// Selects the permanently pinned `Chat · All Messages` entry in `Threads`.
    pub fn select_all_chat(&mut self, focus_detail: bool) {
        self.mode = UiMode::Threads;
        self.all_chat_selected = true;
        self.selected_unconfirmed_id = None;
        self.inspector = None;
        self.active_direct_agent = None;
        self.promote_input = None;
        self.promote_thread_id = None;
        self.detail_doc.clear_selection();
        if focus_detail {
            self.flow_focus = FlowFocus::Detail;
            if self.last_area.width > 0 && self.last_area.width < WIDE_BREAKPOINT {
                self.narrow_detail_open = true;
            }
        }
    }

    fn sync_node_cursor_to_viewport(&mut self) {
        if self.flow_nodes.is_empty() {
            return;
        }
        let top = self.detail_doc.scroll_top;
        if let Some(idx) = self.flow_nodes.iter().position(|n| n.doc_row >= top) {
            self.selected_flow_node = idx;
        } else {
            self.selected_flow_node = self.flow_nodes.len() - 1;
        }
    }

    fn move_flow_selection(&mut self, delta: isize) {
        let entries = flow::build_list_entries(self);
        if entries.is_empty() {
            return;
        }
        let cur = entries
            .iter()
            .position(|e| flow::entry_is_selected(self, &e.key))
            .unwrap_or(0);
        let next = (cur as isize + delta).clamp(0, entries.len() as isize - 1) as usize;
        self.select_flow_key(&entries[next].key);
    }

    fn select_flow_key(&mut self, key: &FlowItemKey) {
        self.detail_doc.clear_selection();
        self.promote_input = None;
        self.promote_thread_id = None;
        match key {
            FlowItemKey::AllChat => {
                self.all_chat_selected = true;
                self.selected_unconfirmed_id = None;
                self.inspector = None;
                self.active_direct_agent = None;
            }
            FlowItemKey::Thread(id) => {
                let changed = self.selected_thread_id.as_deref() != Some(id.as_str())
                    || self.selected_unconfirmed_id.is_some()
                    || self.all_chat_selected;
                self.all_chat_selected = false;
                self.chat.search_open = false;
                self.selected_unconfirmed_id = None;
                self.selected_thread_id = Some(id.clone());
                if changed {
                    self.clear_thread_view_state();
                    let is_active = self
                        .snapshot
                        .threads
                        .iter()
                        .find(|t| t.id == *id)
                        .is_some_and(|t| t.active);
                    self.detail_doc.following = is_active;
                    if !is_active {
                        self.detail_doc.scroll_top = 0;
                    }
                }
            }
            FlowItemKey::Unconfirmed(id) => {
                self.all_chat_selected = false;
                self.chat.search_open = false;
                self.selected_unconfirmed_id = Some(id.clone());
                self.clear_thread_view_state();
                self.detail_doc.following = false;
                self.detail_doc.scroll_top = 0;
            }
        }
    }

    fn snap_flow_selection_to_filtered(&mut self) {
        let entries = flow::build_list_entries(self);
        if !entries.is_empty()
            && !entries
                .iter()
                .any(|e| flow::entry_is_selected(self, &e.key))
        {
            // Prefer the first matching Thread after pinned `AllChat` if any exist.
            let fallback = entries.get(1).unwrap_or(&entries[0]);
            self.select_flow_key(&fallback.key);
        }
    }

    fn step_thread_filter(&mut self, delta: isize) {
        let len = ThreadFilterTab::ALL.len();
        let next = if delta < 0 {
            (self.thread_filter.index() + len - 1) % len
        } else {
            (self.thread_filter.index() + 1) % len
        };
        self.set_thread_filter_index(next);
    }

    fn set_thread_filter_index(&mut self, idx: usize) {
        self.thread_filter = ThreadFilterTab::from_index(idx);
        self.snap_flow_selection_to_filtered();
    }

    fn pop_flow_return(&mut self) -> bool {
        let Some(ret) = self.return_stack.pop() else {
            return false;
        };
        match ret {
            FlowReturn::Thread(tid) => {
                self.mode = UiMode::Threads;
                self.all_chat_selected = false;
                self.chat.search_open = false;
                self.chat.highlighted_message_id = None;
                self.chat.pending_jump_id = None;
                self.chat.anchor_seq = None;
                self.selected_unconfirmed_id = None;
                self.selected_thread_id = Some(tid);
                self.active_direct_agent = None;
                self.flow_focus = FlowFocus::Detail;
            }
            FlowReturn::Board { task_id, scope } => {
                self.switch_mode(UiMode::Board);
                self.board.focus = BoardFocus::Kanban;
                self.board.selected_scope = scope;
                self.board.selected_task_id = task_id.clone();
                if let Some(board_snap) = self.snapshot.board.as_ref()
                    && let Some((col_idx, row_idx, id)) =
                        find_first_board_task(board_snap, task_id.as_deref())
                {
                    self.board.selected_col = col_idx;
                    self.board.selected_row = row_idx;
                    self.board.selected_task_id = Some(id);
                }
            }
        }
        true
    }

    fn open_board_task_in_threads(&mut self, tid: String) {
        self.return_stack.push(FlowReturn::Board {
            task_id: Some(tid.clone()),
            scope: self.board.selected_scope.clone(),
        });
        self.switch_mode(UiMode::Threads);
        self.narrow_detail_open = false;
        self.all_chat_selected = false;
        self.chat.search_open = false;
        self.clear_thread_view_state();
        self.thread_filter = ThreadFilterTab::All;
        self.list_filter.clear();
        self.selected_unconfirmed_id = None;

        let resolved_tid = self
            .snapshot
            .threads
            .iter()
            .find(|t| {
                t.primary_task_id.as_deref() == Some(tid.as_str()) || t.id == format!("task:{tid}")
            })
            .map(|t| t.id.clone())
            .unwrap_or_else(|| format!("task:{tid}"));
        self.selected_thread_id = Some(resolved_tid);
        self.selected_flow_node = 0;
        self.detail_doc.scroll_top = 0;
        self.detail_doc.following = false;
        self.flow_focus = FlowFocus::Detail;
    }

    fn handle_board_key(&mut self, key: KeyEvent) {
        if self.board.focus == BoardFocus::Search {
            match key.code {
                KeyCode::Enter => {
                    self.board.focus = BoardFocus::Kanban;
                }
                KeyCode::Esc => {
                    if !self.board.search_query.is_empty() {
                        self.board.search_query.clear();
                    }
                    self.board.focus = BoardFocus::Kanban;
                }
                KeyCode::Backspace => {
                    self.board.search_query.pop();
                }
                KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    self.board.search_query.push(ch);
                }
                _ => {}
            }
            return;
        }

        if key.code == KeyCode::Tab {
            self.board.focus = self.board.focus.next_with_topbar(!self.readonly_board);
            return;
        }
        if key.code == KeyCode::BackTab {
            self.board.focus = self.board.focus.prev_with_topbar(!self.readonly_board);
            return;
        }
        if key.code == KeyCode::Char('/') && !key.modifiers.contains(KeyModifiers::CONTROL) {
            self.board.focus = BoardFocus::Search;
            return;
        }
        if self.readonly_board
            && matches!(key.code, KeyCode::Char('q'))
            && !key.modifiers.contains(KeyModifiers::CONTROL)
        {
            self.should_quit = true;
            return;
        }

        match self.board.focus {
            BoardFocus::TopBar => self.handle_topbar_key(key),
            BoardFocus::Projects => match key.code {
                KeyCode::Up => self.move_board_project(-1),
                KeyCode::Down => self.move_board_project(1),
                KeyCode::Enter | KeyCode::Right => self.board.focus = BoardFocus::Kanban,
                KeyCode::Esc if self.readonly_board => self.should_quit = true,
                _ => {}
            },
            BoardFocus::Kanban => match key.code {
                KeyCode::Left => {
                    self.board.selected_col = self.board.selected_col.saturating_sub(1);
                    self.clamp_board_row();
                }
                KeyCode::Right => {
                    self.board.selected_col =
                        (self.board.selected_col + 1).min(BOARD_COLUMNS.len() - 1);
                    self.clamp_board_row();
                }
                KeyCode::Up => {
                    self.board.selected_row = self.board.selected_row.saturating_sub(1);
                    self.clamp_board_row();
                }
                KeyCode::Down => {
                    let (tasks, _) = board::column_tasks_in(
                        self.snapshot.board.as_ref(),
                        self.board.selected_col,
                    );
                    if !tasks.is_empty() {
                        let next = (self.board.selected_row + 1).min(tasks.len() - 1);
                        let id = tasks[next].id.clone();
                        self.board.selected_row = next;
                        self.board.selected_task_id = Some(id);
                    }
                }
                KeyCode::Enter => self.board.focus = BoardFocus::Detail,
                KeyCode::Esc if self.readonly_board => self.should_quit = true,
                _ => {}
            },
            BoardFocus::Detail => {
                let page = (usize::from(self.board.left_doc.area.height).saturating_sub(1)).max(3)
                    as isize;
                match key.code {
                    KeyCode::Up => {
                        self.board.left_doc.scroll_by(-1);
                        self.board.right_doc.scroll_by(-1);
                    }
                    KeyCode::Down => {
                        self.board.left_doc.scroll_by(1);
                        self.board.right_doc.scroll_by(1);
                    }
                    KeyCode::PageUp => {
                        self.board.left_doc.scroll_by(-page);
                        self.board.right_doc.scroll_by(-page);
                    }
                    KeyCode::PageDown => {
                        self.board.left_doc.scroll_by(page);
                        self.board.right_doc.scroll_by(page);
                    }
                    KeyCode::Enter if !self.readonly_board => {
                        if let Some(tid) = board::selected_board_task(self)
                            .map(|t| t.id.clone())
                            .or_else(|| self.board.selected_task_id.clone())
                        {
                            self.open_board_task_in_threads(tid);
                        }
                    }
                    KeyCode::Esc => {
                        self.board.focus = BoardFocus::Kanban;
                    }
                    _ => {}
                }
            }
            BoardFocus::Search => unreachable!(),
        }
    }

    fn move_board_project(&mut self, delta: isize) {
        let mut scopes: Vec<Option<String>> = vec![None];
        for p in &self.snapshot.projects {
            scopes.push(Some(p.scope.clone()));
        }
        let cur = scopes
            .iter()
            .position(|s| *s == self.board.selected_scope)
            .unwrap_or(0);
        let next = (cur as isize + delta).clamp(0, scopes.len() as isize - 1) as usize;
        self.board.selected_scope = scopes[next].clone();
        self.board.selected_row = 0;
        self.board.selected_task_id = None;
    }

    fn clamp_board_row(&mut self) {
        let (tasks, _) =
            board::column_tasks_in(self.snapshot.board.as_ref(), self.board.selected_col);
        if tasks.is_empty() {
            self.board.selected_row = 0;
            self.board.selected_task_id = None;
        } else {
            let next = self.board.selected_row.min(tasks.len() - 1);
            let id = tasks[next].id.clone();
            self.board.selected_row = next;
            self.board.selected_task_id = Some(id);
        }
    }

    fn handle_all_chat_detail_key(&mut self, key: KeyEvent) {
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('f' | 'F'))
        {
            self.chat.search_open = true;
            return;
        }

        if self.chat.search_open {
            match key.code {
                KeyCode::Esc => {
                    self.chat.search_open = false;
                }
                KeyCode::Up => {
                    self.chat.search_selected = self.chat.search_selected.saturating_sub(1);
                }
                KeyCode::Down => {
                    if !self.chat.search_hits.is_empty() {
                        self.chat.search_selected =
                            (self.chat.search_selected + 1).min(self.chat.search_hits.len() - 1);
                    }
                }
                KeyCode::Enter => {
                    let q = self.chat.search_query.trim().to_owned();
                    if q.is_empty() {
                        self.chat.search_open = false;
                    } else if q == self.chat.last_searched_query
                        && !self.chat.search_hits.is_empty()
                    {
                        self.jump_to_chat_search_hit(self.chat.search_selected);
                    } else {
                        self.pending_requests
                            .push_back(WorkerRequest::SearchChat { query: q });
                    }
                }
                KeyCode::Backspace => {
                    self.chat.search_query.pop();
                }
                KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    self.chat.search_query.push(ch);
                }
                _ => {}
            }
            return;
        }

        let page = (usize::from(self.chat.viewport.area.height).saturating_sub(2)).max(4) as isize;
        match key.code {
            KeyCode::Char('/') if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.chat.search_open = true;
            }
            KeyCode::Up => self.chat.viewport.scroll_by(-1),
            KeyCode::Down => self.chat.viewport.scroll_by(1),
            KeyCode::PageUp => self.chat.viewport.scroll_by(-page),
            KeyCode::PageDown => self.chat.viewport.scroll_by(page),
            KeyCode::Home => self.chat.viewport.jump_to_top(),
            KeyCode::End => self.chat.viewport.jump_to_bottom(),
            KeyCode::Enter => {
                if let Some(m_idx) = self.chat.viewport.visible_mermaid_index() {
                    self.open_mermaid_from_chat(m_idx);
                } else if let Some(act) = self.chat.viewport.visible_primary_action() {
                    self.trigger_detail_action(act);
                }
            }
            KeyCode::Backspace => {
                self.pop_chat_or_thread_return();
            }
            KeyCode::Esc => {
                if self.chat.viewport.has_selection() {
                    self.chat.viewport.clear_selection();
                } else if !self.pop_chat_or_thread_return() {
                    self.narrow_detail_open = false;
                    self.flow_focus = FlowFocus::List;
                }
            }
            _ => {}
        }
    }

    fn handle_composer_key(&mut self, key: KeyEvent) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        match key.code {
            KeyCode::Enter => self.composer.newline(),
            KeyCode::Backspace => {
                if ctrl || alt {
                    self.composer.delete_word_left();
                } else {
                    self.composer.backspace();
                }
            }
            KeyCode::Delete => {
                if ctrl || alt {
                    self.composer.delete_word_right();
                } else {
                    self.composer.delete();
                }
            }
            KeyCode::Left => {
                if shift {
                    self.composer.extend_selection(Composer::move_left);
                } else if ctrl || alt {
                    self.composer.move_word_left();
                } else {
                    self.composer.move_left();
                }
            }
            KeyCode::Right => {
                if shift {
                    self.composer.extend_selection(Composer::move_right);
                } else if ctrl || alt {
                    self.composer.move_word_right();
                } else {
                    self.composer.move_right();
                }
            }
            KeyCode::Home => {
                if shift {
                    self.composer.extend_selection(Composer::move_home);
                } else {
                    self.composer.move_home();
                }
            }
            KeyCode::End => {
                if shift {
                    self.composer.extend_selection(Composer::move_end);
                } else {
                    self.composer.move_end();
                }
            }
            KeyCode::Up => {
                if !self.composer.move_up() {
                    self.composer.history_prev();
                }
            }
            KeyCode::Down => {
                if !self.composer.move_down() {
                    self.composer.history_next();
                }
            }
            KeyCode::Char('a') if ctrl => self.composer.move_home(),
            KeyCode::Char('e') if ctrl => self.composer.move_end(),
            KeyCode::Char('u') if ctrl => self.composer.delete_to_line_start(),
            KeyCode::Char('k') if ctrl => self.composer.delete_to_line_end(),
            KeyCode::Char('w') if ctrl => self.composer.delete_word_left(),
            KeyCode::Char('z') if ctrl => {
                let _ = self.composer.undo();
            }
            KeyCode::Char('y') if ctrl => {
                let _ = self.composer.redo();
            }
            KeyCode::Char(ch) if !ctrl && !alt => self.composer.type_char(ch),
            _ => {}
        }
    }

    fn submit_composer(&mut self) {
        if self.readonly_board {
            return;
        }
        let target = flow::flow_composer_target(self);
        let draft_key = self.current_draft_target_key();
        let entry = self.composer.take_submission();
        let trimmed = entry.text().trim().to_owned();
        if trimmed.is_empty() {
            return;
        }
        self.composer.remember(entry.clone());
        let msg_id = random_hex::<16>().unwrap_or_else(|_| format!("msg-{}", now_ms()));
        let created_at = now_ms();

        match target {
            ComposerTarget::RouterNewThread => {
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: "Router · New Thread".to_owned(),
                        draft_key,
                        sent_text: trimmed.clone(),
                        draft_entry: Some(entry),
                        thread_id: None,
                        created_at,
                    },
                );
                if self.all_chat_selected {
                    self.chat.anchor_seq = None;
                }
                self.pending_requests
                    .push_back(WorkerRequest::SubmitRouter {
                        message_id: msg_id,
                        text: trimmed,
                        thread_id: None,
                    });
                self.set_toast("Starting new Thread…", ToastLevel::Info);
            }
            ComposerTarget::ThreadFollowUp {
                thread_id,
                title,
                scope,
                primary_task_id,
            } => {
                let body = match (scope.as_deref(), primary_task_id.as_deref()) {
                    (Some(sc), Some(task_id)) => {
                        format!("[Project: {sc} | Task: #{}]\n{trimmed}", short_id(task_id))
                    }
                    (Some(sc), None) => format!("[Project: {sc}]\n{trimmed}"),
                    _ => trimmed.clone(),
                };
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: format!("Thread · {}", single_line_preview(&title, 28)),
                        draft_key,
                        sent_text: body.clone(),
                        draft_entry: Some(entry),
                        thread_id: Some(thread_id.clone()),
                        created_at,
                    },
                );
                self.pending_requests
                    .push_back(WorkerRequest::SubmitRouter {
                        message_id: msg_id,
                        text: body,
                        thread_id: Some(thread_id),
                    });
                self.set_toast("Triggering next run on Thread…", ToastLevel::Info);
            }
            ComposerTarget::DirectWorker {
                assignment_id,
                worker_profile,
                thread_title,
                ..
            } => {
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: format!("Worker · {thread_title} ({worker_profile})"),
                        draft_key,
                        sent_text: trimmed.clone(),
                        draft_entry: Some(entry),
                        thread_id: None,
                        created_at,
                    },
                );
                self.pending_requests.push_back(WorkerRequest::SendAgent {
                    target_kind: "worker".to_owned(),
                    target_id: assignment_id,
                    message_id: msg_id,
                    text: trimmed,
                });
                self.set_toast("Sending direct message to Worker…", ToastLevel::Info);
            }
            ComposerTarget::DirectHelper { session_id, member } => {
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: format!("Helper · {member}"),
                        draft_key,
                        sent_text: trimmed.clone(),
                        draft_entry: Some(entry),
                        thread_id: None,
                        created_at,
                    },
                );
                self.pending_requests.push_back(WorkerRequest::SendAgent {
                    target_kind: "helper".to_owned(),
                    target_id: session_id,
                    message_id: msg_id,
                    text: trimmed,
                });
                self.set_toast("Sending direct message to Helper (mem)…", ToastLevel::Info);
            }
        }
    }

    fn handle_mouse(&mut self, mouse: MouseEvent) {
        if self.mermaid.is_some() {
            if matches!(mouse.kind, MouseEventKind::Down(MouseButton::Left)) {
                match self.hits.hit(mouse.column, mouse.row) {
                    Some(HitTarget::MermaidClose) => {
                        self.mermaid = None;
                        return;
                    }
                    Some(HitTarget::MermaidToggleSource) => {
                        if let Some(view) = self.mermaid.as_mut() {
                            view.toggle_source();
                        }
                        return;
                    }
                    _ => {}
                }
            }
            if let Some(view) = self.mermaid.as_mut() {
                view.handle_mouse(mouse);
            }
            return;
        }

        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                self.composer_dragging = false;
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && let Some(geom) = self.detail_doc.scrollbar
                    && let Some((start, len)) = geom.hit_thumb((mouse.column, mouse.row))
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.detail_doc.dragging_scrollbar = Some(grab);
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.detail_doc.scroll_top = top;
                        self.detail_doc.following = top >= self.detail_doc.max_scroll();
                    }
                    return;
                }
                if self.mode == UiMode::Threads
                    && self.all_chat_selected
                    && let Some(geom) = self.chat.viewport.scrollbar
                    && let Some((start, len)) = geom.hit_thumb((mouse.column, mouse.row))
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.chat.viewport.dragging_scrollbar = Some(grab);
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.chat.viewport.scroll_top = top;
                        self.chat.viewport.following = top >= self.chat.viewport.max_scroll();
                    }
                    return;
                }

                let Some(hit) = self.hits.hit(mouse.column, mouse.row) else {
                    return;
                };
                self.handle_hit_click(hit, mouse.column, mouse.row);
            }
            MouseEventKind::Drag(MouseButton::Left) => {
                if self.composer_dragging && !self.composer_area.is_empty() {
                    let at = composer::hit_test_rect(
                        &self.composer,
                        self.composer_area,
                        mouse.column,
                        mouse.row,
                    );
                    self.composer.place_cursor(at, true);
                    return;
                }
                if self.mode == UiMode::Threads {
                    if self.all_chat_selected {
                        if let (Some(grab), Some(geom)) = (
                            self.chat.viewport.dragging_scrollbar,
                            self.chat.viewport.scrollbar,
                        ) {
                            if let Some(top) = geom.drag_top(mouse.row, grab) {
                                self.chat.viewport.scroll_top = top;
                                self.chat.viewport.following =
                                    top >= self.chat.viewport.max_scroll();
                            }
                            return;
                        }
                        self.chat.viewport.update_selection(mouse.column, mouse.row);
                    } else {
                        if let (Some(grab), Some(geom)) = (
                            self.detail_doc.dragging_scrollbar,
                            self.detail_doc.scrollbar,
                        ) {
                            if let Some(top) = geom.drag_top(mouse.row, grab) {
                                self.detail_doc.scroll_top = top;
                                self.detail_doc.following = top >= self.detail_doc.max_scroll();
                            }
                            return;
                        }
                        self.detail_doc.update_selection(mouse.column, mouse.row);
                    }
                }
            }
            MouseEventKind::Up(MouseButton::Left) => {
                self.composer_dragging = false;
                self.detail_doc.dragging_scrollbar = None;
                self.chat.viewport.dragging_scrollbar = None;
                if self.mode == UiMode::Threads
                    && ((!self.all_chat_selected && self.detail_doc.has_selection())
                        || (self.all_chat_selected && self.chat.viewport.has_selection()))
                {
                    self.copy_active_selection();
                }
            }
            MouseEventKind::ScrollUp => self.handle_mouse_scroll(-3, mouse.column, mouse.row),
            MouseEventKind::ScrollDown => self.handle_mouse_scroll(3, mouse.column, mouse.row),
            _ => {}
        }
    }

    fn handle_mouse_scroll(&mut self, delta: isize, col: u16, row: u16) {
        let pos = (col, row).into();
        match self.mode {
            UiMode::Threads => {
                if self.all_chat_selected && self.chat.viewport.area.contains(pos) {
                    self.chat.viewport.scroll_by(delta);
                } else if !self.all_chat_selected && self.detail_doc.area.contains(pos) {
                    self.detail_doc.scroll_by(delta);
                } else {
                    let step = if delta < 0 { -1 } else { 1 };
                    self.move_flow_selection(step);
                }
            }
            UiMode::Board => {
                if self.board.left_doc.area.contains(pos) {
                    self.board.left_doc.scroll_by(delta);
                } else if self.board.right_doc.area.contains(pos) {
                    self.board.right_doc.scroll_by(delta);
                } else {
                    let (tasks, _) = board::column_tasks_in(
                        self.snapshot.board.as_ref(),
                        self.board.selected_col,
                    );
                    if !tasks.is_empty() {
                        let next = (self.board.selected_row as isize
                            + if delta < 0 { -1 } else { 1 })
                        .clamp(0, tasks.len() as isize - 1)
                            as usize;
                        self.board.selected_row = next;
                        self.board.selected_task_id = Some(tasks[next].id.clone());
                    }
                }
            }
        }
    }

    fn handle_hit_click(&mut self, hit: HitTarget, col: u16, row: u16) {
        match hit {
            HitTarget::SwitchMode(mode) => {
                self.switch_mode(mode);
            }
            HitTarget::FlowFilterInput => {
                self.flow_focus = FlowFocus::ListFilter;
            }
            HitTarget::FlowPinnedChat => {
                self.select_all_chat(false);
                self.flow_focus = FlowFocus::List;
                if self.last_area.width > 0 && self.last_area.width < WIDE_BREAKPOINT {
                    self.narrow_detail_open = true;
                    self.flow_focus = FlowFocus::Detail;
                }
            }
            HitTarget::FlowFilter(idx) => {
                self.set_thread_filter_index(idx);
                self.flow_focus = FlowFocus::List;
            }
            HitTarget::FlowListRow(idx) => {
                let entries = flow::build_list_entries(self);
                if let Some(entry) = entries.get(idx) {
                    self.select_flow_key(&entry.key);
                    self.flow_focus = FlowFocus::List;
                    if self.last_area.width > 0 && self.last_area.width < WIDE_BREAKPOINT {
                        self.narrow_detail_open = true;
                        self.flow_focus = FlowFocus::Detail;
                    }
                }
            }
            HitTarget::FlowBackToList => {
                self.narrow_detail_open = false;
                self.flow_focus = FlowFocus::List;
            }
            HitTarget::DetailAction(action) => {
                if let Some(pos) = self.flow_nodes.iter().position(|n| n.action == action) {
                    self.selected_flow_node = pos;
                }
                self.trigger_detail_action(action);
            }
            HitTarget::DetailViewport => {
                if self.mode == UiMode::Threads {
                    self.flow_focus = FlowFocus::Detail;
                    self.detail_doc.start_selection(col, row);
                } else if self.mode == UiMode::Board {
                    self.board.focus = BoardFocus::Detail;
                }
            }
            HitTarget::ComposerClearDirectAgent => {
                self.active_direct_agent = None;
                if self.inspector.is_some() {
                    self.inspector = None;
                }
                self.flow_focus = FlowFocus::Composer;
            }
            HitTarget::ComposerArea => {
                if !self.readonly_board {
                    if self.mode == UiMode::Threads {
                        self.flow_focus = FlowFocus::Composer;
                    }
                    if !self.composer_area.is_empty() {
                        let at =
                            composer::hit_test_rect(&self.composer, self.composer_area, col, row);
                        self.composer.place_cursor(at, false);
                        self.composer_dragging = true;
                    }
                }
            }
            HitTarget::BoardProject(idx) => {
                if idx == 0 {
                    self.board.selected_scope = None;
                } else if let Some(p) = self.snapshot.projects.get(idx - 1) {
                    self.board.selected_scope = Some(p.scope.clone());
                }
                self.board.selected_row = 0;
                self.board.selected_task_id = None;
                self.board.focus = BoardFocus::Projects;
            }
            HitTarget::BoardSearchToggle => {
                self.board.focus = BoardFocus::Search;
            }
            HitTarget::BoardColumnTask { col, row } => {
                self.board.selected_col = col;
                self.board.selected_row = row;
                self.clamp_board_row();
                self.board.focus = BoardFocus::Kanban;
            }
            HitTarget::BoardViewInThreads(tid) => {
                if !self.readonly_board {
                    self.open_board_task_in_threads(tid);
                }
            }
            HitTarget::ChatSearchToggle => {
                self.chat.search_open = !self.chat.search_open;
                if self.chat.search_open {
                    self.flow_focus = FlowFocus::Detail;
                }
            }
            HitTarget::ChatSearchHit(idx) => {
                self.jump_to_chat_search_hit(idx);
            }
            HitTarget::ChatReturnBack => {
                self.pop_chat_or_thread_return();
            }
            HitTarget::ChatViewport => {
                self.flow_focus = FlowFocus::Detail;
                self.chat.viewport.start_selection(col, row);
            }
            HitTarget::MermaidToggleSource => {
                if let Some(view) = self.mermaid.as_mut() {
                    view.toggle_source();
                }
            }
            HitTarget::MermaidClose => {
                self.mermaid = None;
            }
        }
    }

    fn trigger_detail_action(&mut self, action: DetailActionKind) {
        match action {
            DetailActionKind::OpenBoard(task_id) => {
                if let Some(tid) = task_id {
                    self.board.selected_task_id = Some(tid);
                }
                if let Some(sc) = self.selected_thread_row().and_then(|t| t.scope.clone()) {
                    self.board.selected_scope = Some(sc);
                }
                self.switch_mode(UiMode::Board);
                self.board.focus = BoardFocus::Kanban;
            }
            DetailActionKind::OpenChat(target_msg_id) => {
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && let Some(tid) = self.selected_thread_row().map(|t| t.id.clone())
                {
                    self.return_stack.push(FlowReturn::Thread(tid));
                }
                self.select_all_chat(true);
                if let Some(mid) = target_msg_id {
                    let loaded = self.snapshot.chat_messages.iter().any(|m| m.id == mid);
                    if loaded
                        && let Some(&(_, row)) =
                            self.chat.message_rows.iter().find(|(id, _)| id == &mid)
                    {
                        self.chat.viewport.jump_to_row(row);
                        self.chat.highlighted_message_id = Some(mid);
                    } else {
                        self.chat.pending_jump_id = Some(mid.clone());
                        self.pending_requests
                            .push_back(WorkerRequest::LocateChatMessage { message_id: mid });
                    }
                }
            }
            DetailActionKind::PinThread { thread_id, pinned } => {
                self.pending_requests
                    .push_back(WorkerRequest::PinThread { thread_id, pinned });
                self.set_toast(
                    if pinned {
                        "Pinning thread…"
                    } else {
                        "Unpinning thread…"
                    },
                    ToastLevel::Info,
                );
            }
            DetailActionKind::StartPromoteThread(thread_id) => {
                self.promote_thread_id = Some(thread_id);
                self.promote_input = Some(String::new());
                self.flow_focus = FlowFocus::Detail;
            }
            DetailActionKind::ToggleTaskContract => {
                if let Some(detail) = self.matching_thread_detail().cloned()
                    && let Some(dos) = detail.task_dossier.as_ref()
                {
                    let tid = detail.thread.id;
                    let cur = self
                        .contract_expanded_override
                        .get(&tid)
                        .copied()
                        .unwrap_or_else(|| {
                            let blocked = dos
                                .task
                                .blocked_reason
                                .as_deref()
                                .is_some_and(|r| !r.trim().is_empty())
                                && !flow::is_task_terminal(&dos.task.status);
                            blocked || dos.task.status == "review"
                        });
                    self.contract_expanded_override.insert(tid, !cur);
                }
            }
            DetailActionKind::ToggleRunCollapse(run_seq) => {
                if let Some(detail) = self.matching_thread_detail().cloned() {
                    let tid = detail.thread.id;
                    let total_runs = detail.runs.len();
                    if let Some(run) = detail.runs.iter().find(|r| r.run_seq == run_seq) {
                        let key = (tid, run_seq);
                        let cur = self
                            .run_collapse_overrides
                            .get(&key)
                            .copied()
                            .unwrap_or_else(|| {
                                if total_runs <= 3 {
                                    true
                                } else {
                                    let active_or_attn = matches!(
                                        run.status.as_str(),
                                        "running"
                                            | "pending"
                                            | "claimed"
                                            | "review"
                                            | "blocked"
                                            | "unknown"
                                            | "active"
                                    );
                                    active_or_attn || run.run_seq > total_runs.saturating_sub(2)
                                }
                            });
                        self.run_collapse_overrides.insert(key, !cur);
                    }
                }
            }
            DetailActionKind::ToggleStepInline {
                run_seq: _,
                step_id,
            } => {
                if !self.expanded_steps.remove(&step_id) {
                    self.expanded_steps.insert(step_id);
                }
                self.ensure_selected_node_visible = true;
            }
            DetailActionKind::OpenStepFullInspector { run_seq, step_id } => {
                if let Some(detail) = self.matching_thread_detail().cloned()
                    && let Some(run) = detail.runs.iter().find(|r| r.run_seq == run_seq)
                    && let Some(step) = run.steps.iter().find(|s| s.id == step_id).cloned()
                {
                    self.open_inspector(detail.thread.id, run_seq, step);
                }
            }
            DetailActionKind::ActivateDirectAgent {
                target_kind,
                target_id,
                session_id,
                label,
            } => {
                if let Some(tid) = self.selected_thread_row().map(|t| t.id.clone()) {
                    self.active_direct_agent = Some(DirectAgentTarget {
                        thread_id: tid,
                        target_kind,
                        target_id,
                        session_id,
                        label,
                    });
                    self.flow_focus = FlowFocus::Composer;
                }
            }
            DetailActionKind::CloseInspector => {
                self.close_inspector();
            }
            DetailActionKind::RetryUnconfirmed(mid) => {
                if let Some(item) = self
                    .local_unconfirmed
                    .iter()
                    .find(|u| u.message_id == mid)
                    .cloned()
                {
                    let draft_key = draft_target_key_for_unconfirmed(
                        &item.target_kind,
                        &item.target_id,
                        item.thread_id.as_deref(),
                    );
                    self.in_flight_sends.insert(
                        item.message_id.clone(),
                        InFlightSend {
                            target_label: item.target_label.clone(),
                            draft_key,
                            sent_text: item.text.clone(),
                            draft_entry: Some(Entry::new(item.text.clone())),
                            thread_id: item.thread_id.clone(),
                            created_at: item.created_at,
                        },
                    );
                    match item.target_kind.as_str() {
                        "router" => {
                            self.pending_requests
                                .push_back(WorkerRequest::SubmitRouter {
                                    message_id: item.message_id,
                                    text: item.text,
                                    thread_id: item.thread_id,
                                });
                        }
                        "worker" | "helper" => {
                            self.pending_requests.push_back(WorkerRequest::SendAgent {
                                target_kind: item.target_kind,
                                target_id: item.target_id,
                                message_id: item.message_id,
                                text: item.text,
                            });
                        }
                        _ => {}
                    }
                    self.set_toast("Retrying with original UUID…", ToastLevel::Info);
                }
            }
            DetailActionKind::DismissUnconfirmed(mid) => {
                self.local_unconfirmed.retain(|u| u.message_id != mid);
                if self.selected_unconfirmed_id.as_deref() == Some(mid.as_str()) {
                    self.selected_unconfirmed_id = None;
                }
                self.set_toast("Dismissed unconfirmed draft", ToastLevel::Info);
            }
            DetailActionKind::DismissHelper(sid) => {
                self.pending_requests
                    .push_back(WorkerRequest::DismissHelper { session_id: sid });
                self.set_toast("Dismissing Helper…", ToastLevel::Info);
            }
            DetailActionKind::ToggleToolCard { scope, card_idx } => {
                let key = (scope, card_idx);
                if !self.expanded_tool_cards.remove(&key) {
                    self.expanded_tool_cards.insert(key);
                }
            }
            DetailActionKind::ToggleToolStep { scope, step_idx } => {
                let key = (scope, step_idx);
                if !self.expanded_tool_steps.remove(&key) {
                    self.expanded_tool_steps.insert(key);
                }
            }
            DetailActionKind::ToggleAutomationPrompt { scope, item_idx } => {
                let key = (scope, item_idx);
                if !self.expanded_auto_prompts.remove(&key) {
                    self.expanded_auto_prompts.insert(key);
                }
            }
            DetailActionKind::OpenMermaid(idx) => {
                if self.all_chat_selected {
                    self.open_mermaid_from_chat(idx);
                } else {
                    self.open_mermaid_from_detail(idx);
                }
            }
            DetailActionKind::ChatReplyQuote {
                target_id,
                return_scroll,
            } => {
                self.chat.return_stack.push(return_scroll);
                if let Some(&(_, row)) = self
                    .chat
                    .message_rows
                    .iter()
                    .find(|(id, _)| id == &target_id)
                {
                    self.chat.viewport.jump_to_row(row);
                    self.chat.highlighted_message_id = Some(target_id);
                } else {
                    self.pending_requests
                        .push_back(WorkerRequest::LocateChatMessage {
                            message_id: target_id,
                        });
                }
            }
            DetailActionKind::JumpToLatest => {
                if self.all_chat_selected {
                    self.chat.anchor_seq = None;
                    self.chat.pending_jump_id = None;
                    self.chat.highlighted_message_id = None;
                    self.chat.viewport.jump_to_bottom();
                } else {
                    self.detail_doc.jump_to_bottom();
                }
            }
        }
    }

    fn jump_to_chat_search_hit(&mut self, idx: usize) {
        let Some(hit) = self.chat.search_hits.get(idx).cloned() else {
            return;
        };
        let target_id = hit.matched_id;
        self.chat.return_stack.push(self.chat.viewport.scroll_top);
        self.chat.search_open = false;
        self.flow_focus = FlowFocus::Detail;
        if let Some(&(_, row)) = self
            .chat
            .message_rows
            .iter()
            .find(|(id, _)| id == &target_id)
        {
            self.chat.viewport.jump_to_row(row);
            self.chat.highlighted_message_id = Some(target_id);
        } else {
            self.chat.pending_jump_id = Some(target_id.clone());
            self.pending_requests
                .push_back(WorkerRequest::LocateChatMessage {
                    message_id: target_id,
                });
        }
    }

    fn pop_chat_return(&mut self) -> bool {
        let Some(scroll) = self.chat.return_stack.pop() else {
            return false;
        };
        if self.chat.return_stack.is_empty() {
            self.chat.anchor_seq = None;
        }
        self.chat.pending_jump_id = None;
        self.chat.viewport.scroll_top = scroll.min(self.chat.viewport.max_scroll());
        self.chat.viewport.following =
            self.chat.viewport.scroll_top >= self.chat.viewport.max_scroll();
        self.chat.highlighted_message_id = None;
        true
    }

    fn pop_chat_or_thread_return(&mut self) -> bool {
        if self.pop_chat_return() {
            return true;
        }
        if self.has_thread_return_target() {
            self.chat.highlighted_message_id = None;
            self.chat.pending_jump_id = None;
            self.chat.anchor_seq = None;
            return self.pop_flow_return();
        }
        false
    }

    fn open_mermaid_from_detail(&mut self, idx: usize) {
        if let Some(source) = self.detail_doc.doc.mermaid_blocks.get(idx).cloned() {
            self.mermaid = Some(MermaidState::new(source));
        }
    }

    fn open_mermaid_from_chat(&mut self, idx: usize) {
        if let Some(source) = self.chat.viewport.doc.mermaid_blocks.get(idx).cloned() {
            self.mermaid = Some(MermaidState::new(source));
        }
    }

    fn copy_active_selection(&mut self) -> bool {
        let text = if self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.detail_doc.has_selection()
        {
            let t = self.detail_doc.selected_text();
            self.detail_doc.clear_selection();
            t
        } else if self.mode == UiMode::Threads
            && self.all_chat_selected
            && self.chat.viewport.has_selection()
        {
            let t = self.chat.viewport.selected_text();
            self.chat.viewport.clear_selection();
            t
        } else if let Some(t) = self.composer.selected_text().map(str::to_owned) {
            self.composer.clear_selection();
            Some(t)
        } else {
            None
        };
        let Some(copied) = text else {
            return false;
        };
        let lines = copied.lines().count();
        let label = if lines > 1 {
            format!("Copied {lines} lines")
        } else {
            format!("Copied {} chars", copied.chars().count())
        };
        self.pending_copy = Some(copied);
        self.set_toast(label, ToastLevel::Success);
        true
    }
}

fn push_footer_model_spans(
    spans: &mut Vec<Span<'static>>,
    model_reasoning: &str,
    theme: &ThemeBundle,
) {
    if let Some((model, reasoning)) = model_reasoning.rsplit_once('/') {
        spans.push(Span::styled(wrap::truncate(model, 28), theme.styles.text()));
        if !reasoning.is_empty() {
            spans.push(Span::styled(format!("/{reasoning}"), theme.styles.meta()));
        }
    } else {
        spans.push(Span::styled(
            wrap::truncate(model_reasoning, 28),
            theme.styles.text(),
        ));
    }
}

fn format_footer_telemetry_spans(
    ctx: &ContextTelemetry,
    theme: &ThemeBundle,
) -> Vec<Span<'static>> {
    let mut spans: Vec<Span<'static>> = Vec::new();
    if let (Some(used), Some(win)) = (ctx.used_tokens, ctx.window_tokens) {
        let pct_text = ctx.pct().map(|p| format!(" ({p:.0}%)")).unwrap_or_default();
        let style = ctx
            .pct()
            .map(|p| theme.styles.ctx_bar(p))
            .unwrap_or_else(|| theme.styles.dim());
        spans.push(Span::styled(
            format!("{}/{}{pct_text}", format_tokens(used), format_tokens(win)),
            style,
        ));
    }
    if let Some(out) = ctx.output_tokens {
        if !spans.is_empty() {
            spans.push(Span::raw(" "));
        }
        spans.push(Span::styled(
            format!("↓{}", format_tokens(out)),
            theme.styles.user_rail(),
        ));
    }
    if let Some(cache) = ctx.cache_read_tokens.filter(|&c| c > 0) {
        if !spans.is_empty() {
            spans.push(Span::raw(" "));
        }
        spans.push(Span::styled(
            format!("R{}", format_tokens(cache)),
            theme.styles.reasoning_rail(),
        ));
    }
    spans
}

fn find_first_board_task(
    board: &crate::store::BoardSnapshot,
    preferred_id: Option<&str>,
) -> Option<(usize, usize, String)> {
    if let Some(pref) = preferred_id {
        for (col_idx, &(status, _)) in BOARD_COLUMNS.iter().enumerate() {
            if let Some(col) = board.columns.iter().find(|c| c.status == status)
                && let Some(row_idx) = col.tasks.iter().position(|t| t.id == pref)
            {
                return Some((col_idx, row_idx, col.tasks[row_idx].id.clone()));
            }
        }
    }
    for (col_idx, &(status, _)) in BOARD_COLUMNS.iter().enumerate() {
        if let Some(col) = board.columns.iter().find(|c| c.status == status)
            && let Some(first) = col.tasks.first()
        {
            return Some((col_idx, 0, first.id.clone()));
        }
    }
    None
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn draft_target_key_for_unconfirmed(
    target_kind: &str,
    target_id: &str,
    thread_id: Option<&str>,
) -> DraftTargetKey {
    match target_kind {
        "worker" => DraftTargetKey::DirectWorker(target_id.to_owned()),
        "helper" => DraftTargetKey::DirectHelper(target_id.to_owned()),
        _ => match thread_id {
            Some(tid) => DraftTargetKey::ThreadFollowUp(tid.to_owned()),
            None => DraftTargetKey::RouterNewThread,
        },
    }
}

fn default_target_label(target_kind: &str, target_id: &str) -> String {
    match target_kind {
        "worker" => format!("Worker {}", short_id(target_id)),
        "helper" => format!("Helper {}", short_id(target_id)),
        _ => "Router".to_owned(),
    }
}
