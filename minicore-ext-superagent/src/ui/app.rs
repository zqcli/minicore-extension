//! Pure-memory V10 UI state machine ([`UiApp`]) implementing Plan A (dual
//! `RESULTS` + `PROCESS` viewports), `Projects` / `Ad-hoc (7d)` grouped sidebar,
//! pinned `Chat · All Messages`, real-time `/` slash command autocomplete
//! palette, complete slash command set with strict guards, optional `[Full ↗]`
//! inspector, multi-agent Composer dispatch, Mermaid 2D overlay, return stacks,
//! and unconfirmed-message reconciliation with zero I/O in `draw`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use jiff::tz::TimeZone;
use minicore_ui_kit::chrome;
use minicore_ui_kit::composer::{self, Composer, Entry};
use minicore_ui_kit::mermaid::{self, MermaidState};
use minicore_ui_kit::scrollbar::ScrollbarGeom;
use minicore_ui_kit::wrap;
use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::Span;

use crate::store::{
    StepStage, ThreadKind, ThreadSummaryRow, ThreadWorkflowDetail, WorkflowStepRow, random_hex,
};
use crate::ui::board::{self, BOARD_COLUMNS, BoardFocus};
use crate::ui::data::{
    ContextTelemetry, DataSnapshot, MAX_INSPECT_TARGETS, RefreshQuery, SPINNER_FRAME_MS,
    SPINNER_FRAMES, SearchHit, SendFailureKind, SessionTranscript, StreamItem, UiMode,
    UsageSummary, WorkerEvent, WorkerRequest, classify_send_error, first_priority_thread_id,
    overlay_session_id, overlay_turn_conflicts, spinner_glyph,
};
use crate::ui::flow::{
    self, ActiveInspector, ComposerTarget, FlowDocCacheKey, FlowItemKey, FlowNodeItem,
    ProcessPaneMode, ThreadFilterTab,
};
pub use crate::ui::layout::ReplyTarget;
use crate::ui::layout::{
    DetailActionKind, DocViewport, HitMap, HitTarget, MermaidSource, ProcessFilter, RenderedDoc,
    ThemeBundle, Toast, ToastLevel, draw_footer, draw_top_bar, format_router_kind_label,
    format_tokens, set_text_clipped, short_id, single_line_preview, split_chrome,
    split_scoped_message,
};
use crate::ui::terminal::CopyMethod;

/// Specification of one built-in Composer `/` slash command (single source of
/// truth shared by the real-time autocomplete palette and command dispatcher).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlashCommandSpec {
    pub name: &'static str,
    pub args: &'static str,
    pub description: &'static str,
    pub requires_arg: bool,
}

/// Complete ordered catalog of built-in V10 Composer `/` slash commands.
pub const SLASH_COMMANDS: &[SlashCommandSpec] = &[
    SlashCommandSpec {
        name: "approve",
        args: "[#id]",
        description: "Approve current or specified review task",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "rework",
        args: "[#id] [feedback]",
        description: "Request rework on a review task with feedback",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "cancel",
        args: "[#id | run [id]]",
        description: "Cancel a task or abort an active Host turn",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "dismiss",
        args: "[helper]",
        description: "Dismiss unknown or expired Helper alert",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "rotate-session",
        args: "<worker_id|session_id|router>",
        description: "Rotate an outdated Worker or Router Host session",
        requires_arg: true,
    },
    SlashCommandSpec {
        name: "rename",
        args: "<title | --clear>",
        description: "Rename current Thread (--clear resets auto title)",
        requires_arg: true,
    },
    SlashCommandSpec {
        name: "pin",
        args: "",
        description: "Pin current Thread (exempts Ad-hoc from 7-day expiry)",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "unpin",
        args: "",
        description: "Unpin current Thread",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "promote",
        args: "<project>",
        description: "Promote Ad-hoc Thread into a Project",
        requires_arg: true,
    },
    SlashCommandSpec {
        name: "archive",
        args: "",
        description: "Archive current Thread",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "unarchive",
        args: "",
        description: "Restore archived Thread",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "archived",
        args: "",
        description: "Toggle archived Threads in sidebar",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "memory",
        args: "[forget <key>]",
        description: "Toggle Project memory drawer or forget a key",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "tasks",
        args: "",
        description: "Toggle Project tasks drawer (Goal & Acceptance)",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "process",
        args: "[toggle|full]",
        description: "Collapse, split, or expand Process pane (Runs)",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "board",
        args: "",
        description: "Switch to Board Kanban view",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "chat",
        args: "",
        description: "Switch to pinned Chat · All Messages",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "clear",
        args: "",
        description: "Clear composer draft",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "help",
        args: "",
        description: "Show all commands and keybindings",
        requires_arg: false,
    },
    SlashCommandSpec {
        name: "quit",
        args: "",
        description: "Quit panel (/exit also works)",
        requires_arg: false,
    },
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlashOutcome {
    ExecutedClear,
    ExecutedKeepComposer,
    Rejected,
}

/// Focus cycle inside `Threads` (`TopBar` → `List` → `Results` → `Process` → `Composer`),
/// plus `ListFilter` entered on demand via `/` or clicking the filter prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlowFocus {
    TopBar,
    List,
    ListFilter,
    Results,
    Process,
    Composer,
}

impl FlowFocus {
    pub fn next(self) -> Self {
        self.next_with_process(true)
    }

    pub fn prev(self) -> Self {
        self.prev_with_process(true)
    }

    pub fn next_with_process(self, include_process: bool) -> Self {
        match self {
            Self::TopBar => Self::List,
            Self::List | Self::ListFilter => Self::Results,
            Self::Results => {
                if include_process {
                    Self::Process
                } else {
                    Self::Composer
                }
            }
            Self::Process => Self::Composer,
            Self::Composer => Self::TopBar,
        }
    }

    pub fn prev_with_process(self, include_process: bool) -> Self {
        match self {
            Self::TopBar => Self::Composer,
            Self::List | Self::ListFilter => Self::TopBar,
            Self::Results => Self::List,
            Self::Process => Self::Results,
            Self::Composer => {
                if include_process {
                    Self::Process
                } else {
                    Self::Results
                }
            }
        }
    }
}

/// Stable identity of a Composer destination used to isolate unsent drafts
/// across modes, threads, workers, and helpers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DraftTargetKey {
    RouterNewThread,
    ThreadFollowUp(String),
    DirectWorker {
        assignment_id: String,
        session_id: Option<String>,
    },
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
    pub origin_draft_key: DraftTargetKey,
    pub reply_target: Option<ReplyTarget>,
    pub text: String,
    pub draft_entry: Option<Entry>,
    pub error: String,
    pub created_at: i64,
}

/// Rejected submission kept separate when its originating draft slot already
/// holds an active draft bound to a different quote-reply target.
#[derive(Clone, Debug)]
pub struct RejectedDraft {
    pub draft_key: DraftTargetKey,
    pub text: String,
    pub entry: Entry,
    pub reply_target: Option<ReplyTarget>,
    pub error: String,
}

#[derive(Clone, Debug)]
struct InFlightSend {
    target_label: String,
    draft_key: DraftTargetKey,
    sent_text: String,
    draft_entry: Option<Entry>,
    thread_id: Option<String>,
    reply_to: Option<String>,
    reply_target: Option<ReplyTarget>,
    origin_mode: UiMode,
    origin_all_chat: bool,
    origin_thread_id: Option<String>,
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
    pub pending_open_task_id: Option<String>,
    pub projects_area: Rect,
    pub projects_scroll: usize,
    pub projects_free_scroll: bool,
    pub projects_visible: bool,
    pub col_areas: [Rect; 5],
    pub col_scrolls: [usize; 5],
    pub col_free_scroll: [bool; 5],
    pub detail_narrow_combined: bool,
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
            pending_open_task_id: None,
            projects_area: Rect::default(),
            projects_scroll: 0,
            projects_free_scroll: false,
            projects_visible: true,
            col_areas: [Rect::default(); 5],
            col_scrolls: [0; 5],
            col_free_scroll: [false; 5],
            detail_narrow_combined: false,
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

/// Saved Chat scroll position for return-stack restoration across anchored windows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChatReturnEntry {
    pub anchor_seq: Option<i64>,
    pub message_id: Option<String>,
    pub scroll_offset: usize,
}

#[derive(Clone, Debug)]
pub struct ChatState {
    pub search_open: bool,
    pub search_query: String,
    pub last_searched_query: String,
    pub search_hits: Vec<SearchHit>,
    pub search_selected: usize,
    pub search_scroll: usize,
    pub search_free_scroll: bool,
    pub search_dropdown_area: Rect,
    pub search_gen: u64,
    pub locate_gen: u64,
    pub search_error: Option<String>,
    pub viewport: DocViewport,
    pub message_rows: Vec<(String, usize)>,
    pub highlighted_message_id: Option<String>,
    pub return_stack: Vec<ChatReturnEntry>,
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
            search_scroll: 0,
            search_free_scroll: false,
            search_dropdown_area: Rect::default(),
            search_gen: 0,
            locate_gen: 0,
            search_error: None,
            viewport: DocViewport {
                following: true,
                allow_follow: true,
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

#[derive(Clone, Debug, Default)]
struct InspectorOlderHistory {
    items: Vec<StreamItem>,
    next_cursor: Option<String>,
}

/// Host walks forward from a Turn anchor and backward from a session tail.
/// One Host position can expand into several stream items on the same page.
fn merge_inspector_pages(
    key: &str,
    mut first: Vec<StreamItem>,
    mut next: Vec<StreamItem>,
) -> Vec<StreamItem> {
    if !key.starts_with("turn:") && !key.starts_with("run:") {
        std::mem::swap(&mut first, &mut next);
    }
    let seen: HashSet<i64> = first.iter().filter_map(|i| i.position).collect();
    first.extend(
        next.into_iter()
            .filter(|i| i.position.is_none_or(|p| !seen.contains(&p))),
    );
    first
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PressSurface {
    HeaderDrawer,
    ThreadResults,
    ThreadProcess,
    Chat,
    BoardLeft,
    BoardRight,
    Composer,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClickPane {
    List,
    ThreadResults,
    ThreadProcess,
    Chat,
    BoardLeft,
    BoardRight,
    Composer,
    Other,
}

#[derive(Clone, Debug)]
struct MousePressState {
    down_col: u16,
    down_row: u16,
    hit: Option<HitTarget>,
    surface: PressSurface,
    dragged: bool,
}

/// Global fold mode for the `RESULTS` pane, cycled via `Ctrl+O`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResultsFoldMode {
    /// Collapse Acks, Executors, Reports/Alerts, and Decisions to compact single lines.
    Compact,
    /// Default: open current/attention Executors (and any Executor with approvable
    /// `ready(review)`), collapse historical settled `done` Executors, collapse Acks
    /// to single line, and keep Decisions expanded.
    #[default]
    GroupsOpen,
    /// Expand all Acks, Executors, Decisions, and Report/Alert details.
    AllExpanded,
}

impl ResultsFoldMode {
    pub fn next(self) -> Self {
        match self {
            Self::GroupsOpen => Self::AllExpanded,
            Self::AllExpanded => Self::Compact,
            Self::Compact => Self::GroupsOpen,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Compact => "Compact",
            Self::GroupsOpen => "Groups",
            Self::AllExpanded => "Expanded",
        }
    }
}

/// Global fold mode for the `PROCESS` pane, cycled via `Ctrl+O` or `e`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ProcessFoldMode {
    /// Collapse all `Execute` groups to 1-line skeletons and collapse step details.
    Collapsed,
    /// Default: collapse historical Runs' `Execute` groups and settled `done` /
    /// `waiting_peer` groups; expand active / queued / real-paused / failed /
    /// blocked / alert `Execute` groups in the latest Run.
    #[default]
    SmartDefault,
    /// Expand all `Execute` groups and step details.
    ExpandedAll,
}

impl ProcessFoldMode {
    pub fn next(self) -> Self {
        match self {
            Self::SmartDefault => Self::ExpandedAll,
            Self::ExpandedAll => Self::Collapsed,
            Self::Collapsed => Self::SmartDefault,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Collapsed => "Collapsed",
            Self::SmartDefault => "Smart",
            Self::ExpandedAll => "Expanded",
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
    pub last_drawn_now_ms: i64,
    pub display_tz: TimeZone,
    pub started_at: Instant,

    // Unified Threads state
    pub flow_focus: FlowFocus,
    pub thread_filter: ThreadFilterTab,
    pub list_filter: String,
    pub include_archived: bool,
    pub list_first: usize,
    pub list_free_scroll: bool,
    pub list_area: Rect,
    pub list_rows_area: Rect,
    pub list_total_items: usize,
    pub list_total_rows: usize,
    pub list_scrollbar_grab: Option<usize>,
    pub right_pane_area: Rect,
    pub is_wide_layout: bool,
    pub narrow_detail_open: bool,
    pub all_chat_selected: bool,
    pub selected_thread_id: Option<String>,
    pub selected_unconfirmed_id: Option<String>,
    pub active_direct_agent: Option<DirectAgentTarget>,

    // Workflow Overview & Node Inspector state
    pub inspector: Option<ActiveInspector>,
    pub inspector_loading_older: bool,
    inspector_older_pages: HashMap<(String, String), InspectorOlderHistory>,
    pub flow_nodes: Vec<FlowNodeItem>,
    pub selected_flow_node: usize,
    pub ensure_selected_node_visible: bool,
    pub tasks_drawer_open: HashMap<String, bool>,
    pub expanded_task_ids: HashSet<String>,
    pub triggers_drawer_open: HashMap<String, bool>,
    pub expanded_full_reports: HashSet<String>,
    pub expanded_acks: HashSet<String>,
    pub expanded_progress_reports: HashSet<String>,
    pub results_fold_mode: ResultsFoldMode,
    pub executor_lane_overrides: HashMap<String, bool>,
    pub ack_fold_overrides: HashMap<String, bool>,
    pub decision_fold_overrides: HashMap<String, bool>,
    pub report_fold_overrides: HashMap<String, bool>,
    pub results_focused_action: Option<String>,
    pub memory_expanded_override: HashMap<String, bool>,
    pub run_collapse_overrides: HashMap<(String, usize), bool>,
    pub process_filter: ProcessFilter,
    pub process_fold_mode: ProcessFoldMode,
    pub process_exec_overrides: HashMap<String, bool>,
    pub process_session_expanded: HashSet<String>,

    pub drawer_doc: DocViewport,
    pub results_doc: DocViewport,
    pub process_doc: DocViewport,
    pub process_pane_mode: ProcessPaneMode,
    pub effective_process_mode: ProcessPaneMode,
    pub process_run_rows: HashMap<usize, usize>,
    pub pending_scroll_process_run: Option<usize>,
    pub(crate) process_auto_positioned_thread: Option<String>,
    pub results_fold_rev: u64,
    pub process_fold_rev: u64,
    pub results_doc_rebuilds: u64,
    pub process_doc_rebuilds: u64,
    pub detail_fp_recomputes: u64,
    snapshot_rev_counter: u64,
    pub(crate) detail_fp_cache: Option<(Arc<ThreadWorkflowDetail>, u64)>,
    pub(crate) results_doc_cache_key: Option<FlowDocCacheKey>,
    pub(crate) process_doc_cache_key: Option<FlowDocCacheKey>,
    pub expanded_steps: HashSet<String>,
    pub expanded_tool_cards: HashSet<(String, usize)>,
    pub expanded_tool_steps: HashSet<(String, usize)>,
    pub expanded_auto_prompts: HashSet<(String, usize)>,
    pub expanded_user_messages: HashSet<String>,

    // Shared Composer & per-target isolated drafts
    pub composer: Composer,
    pub composer_area: Rect,
    pub reply_target: Option<ReplyTarget>,
    pub slash_palette_selected: usize,
    pub slash_palette_scroll: usize,
    pub slash_palette_dismissed: bool,
    pub slash_palette_area: Rect,
    composer_dragging: bool,
    mouse_press: Option<MousePressState>,
    active_draft_target: DraftTargetKey,
    drafts_by_target: HashMap<DraftTargetKey, Entry>,
    draft_replies: HashMap<DraftTargetKey, ReplyTarget>,
    pub local_unconfirmed: Vec<UnconfirmedMessage>,
    unconfirmed_reply_to: HashMap<String, String>,
    pub rejected_reply_conflicts: Vec<RejectedDraft>,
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
    query_gen: u64,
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
        let initial_now_ms = now_ms();
        let mut app = Self {
            readonly_board,
            mode,
            theme,
            snapshot: DataSnapshot::default(),
            should_quit: false,
            now_ms: initial_now_ms,
            last_drawn_now_ms: initial_now_ms,
            display_tz: TimeZone::system(),
            started_at: Instant::now(),

            flow_focus: FlowFocus::List,
            thread_filter: ThreadFilterTab::All,
            list_filter: String::new(),
            include_archived: false,
            list_first: 0,
            list_free_scroll: false,
            list_area: Rect::default(),
            list_rows_area: Rect::default(),
            list_total_items: 0,
            list_total_rows: 0,
            list_scrollbar_grab: None,
            right_pane_area: Rect::default(),
            is_wide_layout: true,
            narrow_detail_open: false,
            all_chat_selected: false,
            selected_thread_id: None,
            selected_unconfirmed_id: None,
            active_direct_agent: None,

            inspector: None,
            inspector_loading_older: false,
            inspector_older_pages: HashMap::new(),
            flow_nodes: Vec::new(),
            selected_flow_node: 0,
            ensure_selected_node_visible: false,
            tasks_drawer_open: HashMap::new(),
            expanded_task_ids: HashSet::new(),
            triggers_drawer_open: HashMap::new(),
            expanded_full_reports: HashSet::new(),
            expanded_acks: HashSet::new(),
            expanded_progress_reports: HashSet::new(),
            results_fold_mode: ResultsFoldMode::default(),
            executor_lane_overrides: HashMap::new(),
            ack_fold_overrides: HashMap::new(),
            decision_fold_overrides: HashMap::new(),
            report_fold_overrides: HashMap::new(),
            results_focused_action: None,
            memory_expanded_override: HashMap::new(),
            run_collapse_overrides: HashMap::new(),
            process_filter: ProcessFilter::default(),
            process_fold_mode: ProcessFoldMode::default(),
            process_exec_overrides: HashMap::new(),
            process_session_expanded: HashSet::new(),

            drawer_doc: DocViewport::default(),
            results_doc: DocViewport {
                following: true,
                allow_follow: true,
                ..DocViewport::default()
            },
            process_doc: DocViewport::default(),
            process_pane_mode: ProcessPaneMode::Split,
            effective_process_mode: ProcessPaneMode::Split,
            process_run_rows: HashMap::new(),
            pending_scroll_process_run: None,
            process_auto_positioned_thread: None,
            results_fold_rev: 0,
            process_fold_rev: 0,
            results_doc_rebuilds: 0,
            process_doc_rebuilds: 0,
            detail_fp_recomputes: 0,
            snapshot_rev_counter: 0,
            detail_fp_cache: None,
            results_doc_cache_key: None,
            process_doc_cache_key: None,
            expanded_steps: HashSet::new(),
            expanded_tool_cards: HashSet::new(),
            expanded_tool_steps: HashSet::new(),
            expanded_auto_prompts: HashSet::new(),
            expanded_user_messages: HashSet::new(),

            composer: Composer::new(),
            composer_area: Rect::default(),
            reply_target: None,
            slash_palette_selected: 0,
            slash_palette_scroll: 0,
            slash_palette_dismissed: false,
            slash_palette_area: Rect::default(),
            composer_dragging: false,
            mouse_press: None,
            active_draft_target: DraftTargetKey::RouterNewThread,
            drafts_by_target: HashMap::new(),
            draft_replies: HashMap::new(),
            local_unconfirmed: Vec::new(),
            unconfirmed_reply_to: HashMap::new(),
            rejected_reply_conflicts: Vec::new(),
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
            query_gen: 1,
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
            ComposerTarget::DirectWorker {
                assignment_id,
                session_id,
                ..
            } => DraftTargetKey::DirectWorker {
                assignment_id,
                session_id,
            },
            ComposerTarget::DirectHelper { session_id, .. } => {
                DraftTargetKey::DirectHelper(session_id)
            }
            ComposerTarget::Unavailable { .. } => self.active_draft_target.clone(),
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
                self.drafts_by_target.insert(prev.clone(), draft);
            }
            if let Some(prev_reply) = self.reply_target.take()
                && draft_key_supports_reply(&prev)
            {
                self.draft_replies.insert(prev, prev_reply);
            } else {
                self.draft_replies.remove(&prev);
            }
            if let Some(saved) = self.drafts_by_target.remove(&next) {
                self.composer.restore_submission(saved);
            }
            self.reply_target = if draft_key_supports_reply(&next) {
                self.draft_replies.remove(&next)
            } else {
                None
            };
        } else if !draft_key_supports_reply(&next) {
            self.reply_target = None;
        }
    }

    /// Restores a rejected draft into `key` only when the destination slot is empty
    /// (with no conflicting quote) or bound to the same `reply_target`. When the
    /// destination slot already holds text or a different quote target, preserves the
    /// current draft untouched and stores the rejected submission separately in
    /// `self.rejected_reply_conflicts`, returning `false`.
    fn restore_rejected_draft(
        &mut self,
        key: DraftTargetKey,
        mut entry: Entry,
        reply_target: Option<ReplyTarget>,
        error: &str,
    ) -> bool {
        if entry.text().trim().is_empty() {
            return true;
        }
        self.sync_composer_draft_target();
        let reply_for_slot = reply_target.filter(|_| draft_key_supports_reply(&key));
        let (slot_has_text, slot_reply_id) = if self.active_draft_target == key {
            (
                !self.composer.is_empty(),
                self.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
            )
        } else {
            (
                self.drafts_by_target
                    .get(&key)
                    .is_some_and(|e| !e.text().is_empty()),
                self.draft_replies
                    .get(&key)
                    .map(|rt| rt.message_id.as_str()),
            )
        };
        let rejected_reply_id = reply_for_slot.as_ref().map(|rt| rt.message_id.as_str());
        let same_reply_target = slot_reply_id == rejected_reply_id;
        if (slot_has_text || slot_reply_id.is_some()) && !same_reply_target {
            let label = reply_for_slot
                .as_ref()
                .map(|rt| rt.label.as_str())
                .unwrap_or("message")
                .to_owned();
            entry.discard_rollback();
            let text = entry.text().to_owned();
            self.rejected_reply_conflicts.push(RejectedDraft {
                draft_key: key,
                text,
                entry,
                reply_target: reply_for_slot,
                error: error.to_owned(),
            });
            self.set_toast(
                format!(
                    "Previous reply to {label} rejected; kept separate from your current draft"
                ),
                ToastLevel::Warning,
            );
            return false;
        }
        if self.active_draft_target == key {
            if self.composer.is_empty() {
                self.composer.restore_submission(entry);
            } else {
                let current = self.composer.take_draft();
                entry.discard_rollback();
                entry.append_text(current.text());
                self.composer.restore_submission(entry);
            }
            if let Some(rt) = reply_for_slot {
                self.reply_target = Some(rt);
            }
        } else {
            entry.discard_rollback();
            if let Some(existing) = self.drafts_by_target.get_mut(&key) {
                existing.append_text(entry.text());
            } else {
                self.drafts_by_target.insert(key.clone(), entry);
            }
            if let Some(rt) = reply_for_slot {
                self.draft_replies.insert(key, rt);
            }
        }
        true
    }

    /// Returns the index and reference to the latest rejected reply conflict
    /// matching the currently active Composer draft target, if any.
    pub fn active_rejected_conflict(&self) -> Option<(usize, &RejectedDraft)> {
        let key = self.current_draft_target_key();
        self.rejected_reply_conflicts
            .iter()
            .enumerate()
            .rev()
            .find(|(_, c)| c.draft_key == key)
    }

    /// Restores a previously separated rejected reply conflict back into its
    /// originating draft slot. When that slot already holds a non-empty draft bound
    /// to a different quote target, losslessly swaps the current draft into
    /// `self.rejected_reply_conflicts` so neither draft is merged or lost.
    pub fn restore_rejected_conflict(&mut self, idx: usize) -> bool {
        if idx >= self.rejected_reply_conflicts.len() {
            return false;
        }
        self.sync_composer_draft_target();
        let conflict = self.rejected_reply_conflicts.remove(idx);
        let key = conflict.draft_key.clone();
        let conflict_reply_id = conflict
            .reply_target
            .as_ref()
            .map(|rt| rt.message_id.as_str());
        let (slot_has_text, slot_reply_id) = if self.active_draft_target == key {
            (
                !self.composer.is_empty(),
                self.reply_target.as_ref().map(|rt| rt.message_id.as_str()),
            )
        } else {
            (
                self.drafts_by_target
                    .get(&key)
                    .is_some_and(|e| !e.text().is_empty()),
                self.draft_replies
                    .get(&key)
                    .map(|rt| rt.message_id.as_str()),
            )
        };
        let needs_swap =
            (slot_has_text || slot_reply_id.is_some()) && slot_reply_id != conflict_reply_id;
        if needs_swap {
            let (mut prev_entry, prev_reply) = if self.active_draft_target == key {
                (self.composer.take_draft(), self.reply_target.take())
            } else {
                (
                    self.drafts_by_target
                        .remove(&key)
                        .unwrap_or_else(|| Entry::new(String::new())),
                    self.draft_replies.remove(&key),
                )
            };
            let prev_had_text = !prev_entry.text().trim().is_empty();
            if prev_had_text {
                prev_entry.discard_rollback();
                let prev_text = prev_entry.text().to_owned();
                self.rejected_reply_conflicts.push(RejectedDraft {
                    draft_key: key.clone(),
                    text: prev_text,
                    entry: prev_entry,
                    reply_target: prev_reply,
                    error: "swapped draft".to_owned(),
                });
            }
            let reply_for_slot = conflict
                .reply_target
                .filter(|_| draft_key_supports_reply(&key));
            if self.active_draft_target == key {
                self.composer.restore_submission(conflict.entry);
                self.reply_target = reply_for_slot;
                self.set_flow_focus(FlowFocus::Composer);
            } else {
                self.drafts_by_target.insert(key.clone(), conflict.entry);
                if let Some(rt) = reply_for_slot {
                    self.draft_replies.insert(key, rt);
                }
            }
            self.set_toast(
                if prev_had_text {
                    "Swapped rejected draft into Composer (previous draft kept separate)"
                } else {
                    "Restored rejected draft"
                },
                ToastLevel::Info,
            );
            return true;
        }
        let restored = self.restore_rejected_draft(
            conflict.draft_key,
            conflict.entry,
            conflict.reply_target,
            &conflict.error,
        );
        if restored {
            if self.active_draft_target == key {
                self.set_flow_focus(FlowFocus::Composer);
            }
            self.set_toast("Restored rejected draft", ToastLevel::Info);
        }
        restored
    }

    pub fn dismiss_rejected_conflict(&mut self, idx: usize) -> bool {
        if idx >= self.rejected_reply_conflicts.len() {
            return false;
        }
        self.rejected_reply_conflicts.remove(idx);
        self.set_toast("Dismissed rejected draft", ToastLevel::Info);
        true
    }

    /// Computes prioritized `inspect_targets` (up to `MAX_INSPECT_TARGETS`):
    /// 1. Active full-pane Inspector target
    /// 2. Currently selected expanded step (if inside an expanded Run)
    /// 3. Remaining expanded Route/Execute steps inside **expanded** Runs only
    ///    (skipping all steps under collapsed Runs so hidden steps never starve visible ones).
    pub fn active_inspect_targets(&self) -> Vec<(String, String)> {
        let mut inspect_targets: Vec<(String, String)> = Vec::new();
        if self.mode == UiMode::Threads && !self.all_chat_selected {
            let mut push_unique = |target: (String, String)| {
                if inspect_targets.len() < MAX_INSPECT_TARGETS && !inspect_targets.contains(&target)
                {
                    inspect_targets.push(target);
                }
            };
            if let Some(insp) = self.inspector.as_ref()
                && !self.is_inspector_unbound_direct(insp)
                && let Some(target) = flow::inspector_session_target(&insp.step)
            {
                push_unique(target);
            }
            if let Some(detail) = self.matching_thread_detail() {
                let total_runs = detail.runs.len();
                // Prioritize the currently selected flow node's step when expanded & visible.
                if let Some(sel_node) = self.flow_nodes.get(self.selected_flow_node)
                    && let (Some(sel_run_seq), Some(sel_step_id)) = (
                        sel_node.run_seq,
                        sel_node
                            .exec_step_id
                            .as_deref()
                            .or(sel_node.step_id.as_deref()),
                    )
                    && let Some(run) = detail.runs.iter().find(|r| r.run_seq == sel_run_seq)
                    && flow::is_run_expanded(self, &detail.thread.id, run, total_runs)
                    && let Some(step) = run.steps.iter().find(|s| s.id == sel_step_id)
                    && (if step.stage == StepStage::Execute {
                        self.is_process_session_expanded(&step.id)
                            && flow::is_process_execute_group_expanded_in_run(
                                self, detail, run, step,
                            )
                    } else {
                        self.expanded_steps.contains(&step.id)
                    })
                    && let Some(target) =
                        flow::inline_inspect_session_target_for_run(self, detail, run, step)
                {
                    push_unique(target);
                }
                for run in detail.runs.iter().rev() {
                    if !flow::is_run_expanded(self, &detail.thread.id, run, total_runs) {
                        continue;
                    }
                    for step in &run.steps {
                        let step_inline_open = if step.stage == StepStage::Execute {
                            self.is_process_session_expanded(&step.id)
                                && flow::is_process_execute_group_expanded_in_run(
                                    self, detail, run, step,
                                )
                        } else {
                            self.expanded_steps.contains(&step.id)
                        };
                        if step_inline_open
                            && let Some(target) =
                                flow::inline_inspect_session_target_for_run(self, detail, run, step)
                        {
                            push_unique(target);
                        }
                    }
                }
            }
        }
        inspect_targets
    }

    pub fn is_inspect_target_budgeted(&self, kind: &str, session_id: &str) -> bool {
        self.active_inspect_targets()
            .iter()
            .any(|(k, s)| k == kind && s == session_id)
    }

    pub fn current_query(&self) -> RefreshQuery {
        let inspect_targets = self.active_inspect_targets();
        let load_chat_stream = self.mode == UiMode::Threads
            && (self.all_chat_selected || self.chat.pending_jump_id.is_some());
        let unconfirmed_direct_ids = self
            .local_unconfirmed
            .iter()
            .filter(|u| u.target_kind != "router")
            .map(|u| u.message_id.clone())
            .collect();
        RefreshQuery {
            query_gen: self.query_gen,
            mode: self.mode,
            readonly_board: self.readonly_board,
            include_archived: self.include_archived,
            selected_thread_id: self.selected_thread_id.clone(),
            inspect_targets,
            load_chat_stream,
            board_scope: self.board.selected_scope.clone(),
            board_search: (!self.board.search_query.trim().is_empty())
                .then(|| self.board.search_query.clone()),
            board_memory_scope: self.board.selected_scope.clone(),
            board_selected_task_id: self.board.selected_task_id.clone(),
            chat_limit: self.chat.chat_limit,
            chat_anchor_seq: self.chat.anchor_seq,
            unconfirmed_direct_ids,
        }
    }

    fn sync_query_if_changed(&mut self) {
        let mut next = self.current_query();
        if !next.logical_eq(&self.last_query) {
            self.query_gen = self.query_gen.wrapping_add(1).max(1);
            next.query_gen = self.query_gen;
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

    /// Honest clipboard write outcome callback invoked by the terminal loop.
    pub fn on_copy_result(&mut self, chars: usize, result: Result<CopyMethod, String>) {
        match result {
            Ok(CopyMethod::Native) => {
                self.set_toast(format!("Copied {chars} chars"), ToastLevel::Success);
            }
            Ok(CopyMethod::Osc52) => {
                self.set_toast(format!("Sent {chars} chars via OSC 52"), ToastLevel::Info);
            }
            Err(err) => {
                self.set_toast(format!("Copy failed: {err}"), ToastLevel::Error);
            }
        }
    }

    pub fn has_loaded_older_inspector(&self, kind: &str, session_id: &str) -> bool {
        self.inspector_older_pages
            .contains_key(&(kind.to_owned(), session_id.to_owned()))
    }

    pub fn inspector_next_cursor(&self, kind: &str, session_id: &str) -> Option<String> {
        let key = (kind.to_owned(), session_id.to_owned());
        if let Some(older) = self.inspector_older_pages.get(&key) {
            return older.next_cursor.clone();
        }
        self.snapshot
            .session_transcripts
            .get(&key)
            .and_then(|t| t.next_cursor.clone())
    }

    /// Combines explicitly paginated history with the current first page.
    pub fn merged_inspector_transcript(
        &self,
        kind: &str,
        session_id: &str,
    ) -> Option<SessionTranscript> {
        let key = (kind.to_owned(), session_id.to_owned());
        let older = self.inspector_older_pages.get(&key)?;
        let live = self.snapshot.session_transcripts.get(&key);
        let mut combined = live.cloned().unwrap_or_else(|| SessionTranscript {
            kind: kind.to_owned(),
            session_id: session_id.to_owned(),
            ..SessionTranscript::default()
        });
        combined.items = merge_inspector_pages(session_id, combined.items, older.items.clone());
        combined.next_cursor = older.next_cursor.clone();
        Some(combined)
    }

    pub fn set_toast(&mut self, text: impl Into<String>, level: ToastLevel) {
        self.toast = Some(Toast {
            text: text.into(),
            level,
            ticks_left: 24,
        });
    }

    pub fn tick(&mut self) {
        let _ = self.tick_at_dirty(now_ms());
    }

    /// Advances the UI clock and toast countdown, returning `true` only when
    /// the frame should refresh (toast expired, visible relative-time minute
    /// bucket changed, or an Ad-hoc TTL / trigger countdown crossed its expiry
    /// or `< 60s` boundary).
    pub fn tick_dirty(&mut self) -> bool {
        self.tick_at_dirty(now_ms())
    }

    /// Deterministic variant of [`Self::tick_dirty`] taking an explicit
    /// `current_now_ms` timestamp so relative-time and TTL boundaries can be
    /// verified without sleeping.
    pub fn tick_at_dirty(&mut self, current_now_ms: i64) -> bool {
        self.now_ms = current_now_ms;
        let had_toast = self.toast.is_some();
        if let Some(toast) = &mut self.toast {
            if toast.ticks_left <= 1 {
                self.toast = None;
            } else {
                toast.ticks_left -= 1;
            }
        }
        if had_toast && self.toast.is_none() {
            return true;
        }
        let prev = self.last_drawn_now_ms;
        let has_timed_content = !self.snapshot.threads.is_empty()
            || !self.local_unconfirmed.is_empty()
            || !self.snapshot.chat_messages.is_empty()
            || self.snapshot.board_task_dossier.is_some()
            || self
                .snapshot
                .board
                .as_ref()
                .is_some_and(|b| b.counts.total > 0);
        if !has_timed_content {
            return false;
        }
        if current_now_ms.div_euclid(60_000) != prev.div_euclid(60_000) {
            return true;
        }
        let crossed_countdown = |target_ts: i64| -> bool {
            let prev_rem = target_ts.saturating_sub(prev);
            let cur_rem = target_ts.saturating_sub(current_now_ms);
            (prev_rem > 0 && cur_rem <= 0) || (prev_rem >= 60_000 && cur_rem < 60_000)
        };
        if self
            .snapshot
            .threads
            .iter()
            .filter_map(|t| t.expires_at)
            .any(crossed_countdown)
        {
            return true;
        }
        if let Some(detail) = self.snapshot.selected_thread_detail.as_ref() {
            if detail.thread.expires_at.is_some_and(crossed_countdown) {
                return true;
            }
            if detail
                .triggers
                .iter()
                .filter_map(|t| t.next_run_at)
                .any(crossed_countdown)
            {
                return true;
            }
        }
        false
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
        if let Some(id) = self.selected_thread_id.as_deref() {
            // Strict exact match: when an explicit Thread ID is selected, NEVER
            // silently fall back to another Thread (which would misroute replies).
            return self.snapshot.threads.iter().find(|t| t.id == id);
        }
        first_priority_thread_id(&self.snapshot.threads)
            .and_then(|id| self.snapshot.threads.iter().find(|t| t.id == id))
            .or_else(|| self.snapshot.threads.first())
    }

    pub fn matching_thread_detail(&self) -> Option<&ThreadWorkflowDetail> {
        let expected_id = self
            .selected_thread_id
            .as_deref()
            .or_else(|| self.selected_thread_row().map(|t| t.id.as_str()))?;
        self.snapshot
            .selected_thread_detail
            .as_deref()
            .filter(|d| d.thread.id == expected_id)
    }

    /// Zero-deep-copy `Arc` handle to the matching selected Thread workflow detail.
    pub fn matching_thread_detail_arc(&self) -> Option<Arc<ThreadWorkflowDetail>> {
        let expected_id = self
            .selected_thread_id
            .as_deref()
            .or_else(|| self.selected_thread_row().map(|t| t.id.as_str()))?;
        self.snapshot
            .selected_thread_detail
            .as_ref()
            .filter(|d| d.thread.id == expected_id)
            .map(Arc::clone)
    }

    /// Strictly returns the currently explicitly selected Thread row (`Threads` mode,
    /// NOT `Chat · All Messages`, NOT an unconfirmed message, and matching `selected_thread_id`).
    /// Never falls back to a default/first Thread.
    pub fn explicit_selected_thread_row(&self) -> Option<&ThreadSummaryRow> {
        if self.mode != UiMode::Threads
            || self.all_chat_selected
            || self.selected_unconfirmed_id.is_some()
        {
            return None;
        }
        let sel_id = self.selected_thread_id.as_deref()?;
        self.snapshot.threads.iter().find(|t| t.id == sel_id)
    }

    /// Strictly returns the currently explicitly selected Thread workflow detail
    /// (`Threads` mode, NOT `Chat · All Messages`, NOT an unconfirmed message, and
    /// `selected_thread_id` exactly matching `selected_thread_detail.thread.id`).
    /// Never falls back to a default/first Thread.
    pub fn explicit_selected_thread_detail(&self) -> Option<&ThreadWorkflowDetail> {
        if self.mode != UiMode::Threads
            || self.all_chat_selected
            || self.selected_unconfirmed_id.is_some()
        {
            return None;
        }
        let sel_id = self.selected_thread_id.as_deref()?;
        self.snapshot
            .selected_thread_detail
            .as_deref()
            .filter(|d| d.thread.id == sel_id)
    }

    /// Zero-deep-copy `Arc` handle to the explicitly selected Thread workflow detail.
    pub fn explicit_selected_thread_detail_arc(&self) -> Option<Arc<ThreadWorkflowDetail>> {
        if self.mode != UiMode::Threads
            || self.all_chat_selected
            || self.selected_unconfirmed_id.is_some()
        {
            return None;
        }
        let sel_id = self.selected_thread_id.as_deref()?;
        self.snapshot
            .selected_thread_detail
            .as_ref()
            .filter(|d| d.thread.id == sel_id)
            .map(Arc::clone)
    }

    /// Current Braille spinner glyph derived from monotonic uptime (zero I/O).
    pub fn spinner_glyph(&self) -> &'static str {
        spinner_glyph(self.started_at.elapsed().as_millis() as u64)
    }

    /// Current Braille spinner frame index (`0..SPINNER_FRAMES.len()`).
    pub fn spinner_frame_index(&self) -> usize {
        ((self.started_at.elapsed().as_millis() as u64 / SPINNER_FRAME_MS) as usize)
            % SPINNER_FRAMES.len()
    }

    /// Increments the `RESULTS` fold revision counter without invalidating `PROCESS`.
    pub fn bump_results_fold_rev(&mut self) {
        self.results_fold_rev = self.results_fold_rev.wrapping_add(1);
    }

    /// Increments the `PROCESS` fold revision counter without invalidating `RESULTS`.
    pub fn bump_process_fold_rev(&mut self) {
        self.process_fold_rev = self.process_fold_rev.wrapping_add(1);
    }

    /// Returns `true` while a cached `RESULTS` document is retained for the active thread.
    pub fn has_results_doc_cache(&self) -> bool {
        self.results_doc_cache_key.is_some()
    }

    /// Returns `true` while a cached `PROCESS` document is retained for the active thread.
    pub fn has_process_doc_cache(&self) -> bool {
        self.process_doc_cache_key.is_some()
    }

    /// Releases both `RESULTS` and `PROCESS` cached documents to bound RSS on view/thread switches.
    pub fn clear_flow_doc_caches(&mut self) {
        self.detail_fp_cache = None;
        self.results_doc_cache_key = None;
        self.process_doc_cache_key = None;
        self.results_doc.doc = RenderedDoc::default();
        self.process_doc.doc = RenderedDoc::default();
        self.flow_nodes.clear();
        self.process_run_rows.clear();
    }

    /// Releases only the `PROCESS` cached document (e.g. when the `PROCESS` pane collapses).
    pub fn clear_process_doc_cache(&mut self) {
        self.process_doc_cache_key = None;
        self.process_doc.doc = RenderedDoc::default();
        self.flow_nodes.clear();
        self.process_run_rows.clear();
    }

    /// Returns `true` when Router is currently routing a turn.
    /// Converges immediately to `false` once `router_state == Some("idle")` or
    /// when there are zero pending/claimed messages and no live Router activity.
    pub fn router_is_routing(&self) -> bool {
        let rs = &self.snapshot.router_status;
        if !rs.connected {
            return false;
        }
        if rs
            .router_state
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("idle"))
        {
            return false;
        }
        if rs.pending == 0 && rs.claimed == 0 && rs.router_live_activity.is_none() {
            return false;
        }
        rs.state_label() == "routing"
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
            if self.inspector.is_some() && self.inspector_loading_older {
                return true;
            }
            if let Some(insp) = self.inspector.as_ref()
                && let Some(d) = self.matching_thread_detail()
            {
                if let Some(r) = d.runs.iter().find(|r| r.run_seq == insp.run_seq)
                    && flow::is_step_running_now(self, d, r, &insp.step)
                {
                    return true;
                }
                if self.snapshot.router_status.connected
                    && !self.is_inspector_unbound_direct(insp)
                    && let Some(key) = flow::inspector_session_target(&insp.step)
                    && !self.snapshot.session_transcripts.contains_key(&key)
                {
                    return true;
                }
            } else if let Some(d) = self.matching_thread_detail() {
                if d.runs.iter().any(|r| flow::is_run_active_now(self, d, r)) {
                    return true;
                }
                if self.snapshot.router_status.connected {
                    let budgeted = self.active_inspect_targets();
                    if budgeted
                        .iter()
                        .any(|k| !self.snapshot.session_transcripts.contains_key(k))
                    {
                        return true;
                    }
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

    fn is_inspector_unbound_direct(&self, insp: &ActiveInspector) -> bool {
        self.matching_thread_detail()
            .and_then(|d| {
                d.runs
                    .iter()
                    .find(|r| r.run_seq == insp.run_seq)
                    .map(|r| (d, r))
            })
            .is_some_and(|(d, r)| flow::is_unbound_worker_step_in_context(self, d, r, &insp.step))
    }

    pub fn open_inspector(&mut self, thread_id: String, run_seq: usize, step: WorkflowStepRow) {
        self.sync_composer_draft_target();
        let is_historical_execute = step.stage == StepStage::Execute
            && !((step.target_kind == "worker"
                && flow::is_worker_step_live(self, self.matching_thread_detail(), &step))
                || (step.target_kind == "helper"
                    && self
                        .selected_thread_row()
                        .is_some_and(|t| !flow::is_helper_step_expired(self, t, &step))));
        if is_historical_execute {
            self.active_direct_agent = None;
        }
        self.inspector = Some(ActiveInspector {
            thread_id,
            run_seq,
            step,
        });
        self.inspector_loading_older = false;
        self.results_doc.clear_selection();
        self.process_doc.clear_selection();
        self.results_doc.scroll_top = 0;
        self.results_doc.following = false;
        self.set_flow_focus(FlowFocus::Results);
        self.sync_composer_draft_target();
        self.sync_query_if_changed();
    }

    pub fn close_inspector(&mut self) {
        if self.inspector.take().is_some() {
            self.inspector_loading_older = false;
            self.results_doc.clear_selection();
            self.process_doc.clear_selection();
            self.ensure_selected_node_visible = true;
            if self.process_pane_mode != ProcessPaneMode::Collapsed {
                self.effective_process_mode = self.process_pane_mode;
                self.set_flow_focus(FlowFocus::Process);
            } else {
                self.set_flow_focus(FlowFocus::Results);
            }
            self.sync_composer_draft_target();
            self.sync_query_if_changed();
        }
    }

    /// Returns `true` when the lower `PROCESS` viewport is currently part of the Tab cycle.
    pub fn process_pane_focusable(&self) -> bool {
        self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.inspector.is_none()
            && self.selected_unconfirmed_id.is_none()
            && self.effective_process_mode != ProcessPaneMode::Collapsed
    }

    /// Returns matching built-in slash command specs when Composer is in `/` command-name
    /// autocomplete mode (single-line, leading `/`, not `//`, no whitespace yet).
    pub fn slash_palette_matches(&self) -> Vec<&'static SlashCommandSpec> {
        if self.readonly_board
            || self.mode != UiMode::Threads
            || self.flow_focus != FlowFocus::Composer
            || self.slash_palette_dismissed
        {
            return Vec::new();
        }
        let text = self.composer.text();
        if text.contains('\n') || text.contains('\r') {
            return Vec::new();
        }
        let Some(after_slash) = text.strip_prefix('/') else {
            return Vec::new();
        };
        if after_slash.starts_with('/') || after_slash.chars().any(char::is_whitespace) {
            return Vec::new();
        }
        let prefix = after_slash.to_ascii_lowercase();
        SLASH_COMMANDS
            .iter()
            .filter(|spec| spec.name.starts_with(&prefix))
            .collect()
    }

    pub fn is_slash_palette_open(&self) -> bool {
        !self.slash_palette_matches().is_empty()
    }

    fn reset_slash_palette_cursor(&mut self) {
        self.slash_palette_dismissed = false;
        self.slash_palette_selected = 0;
        self.slash_palette_scroll = 0;
    }

    fn set_composer_text(&mut self, text: &str) {
        self.composer.clear();
        if !text.is_empty() {
            self.composer.insert(text);
        }
    }

    fn toggle_process_pane_collapse(&mut self) {
        self.process_pane_mode = match self.process_pane_mode {
            ProcessPaneMode::Collapsed => ProcessPaneMode::Split,
            ProcessPaneMode::Split | ProcessPaneMode::Expanded => ProcessPaneMode::Collapsed,
        };
        self.effective_process_mode = self.process_pane_mode;
        if self.process_pane_mode == ProcessPaneMode::Collapsed
            && self.flow_focus == FlowFocus::Process
        {
            self.flow_focus = FlowFocus::Results;
        }
        if self.process_pane_mode == ProcessPaneMode::Collapsed {
            self.clear_process_doc_cache();
        }
    }

    fn toggle_process_pane_expand(&mut self) {
        self.process_pane_mode = match self.process_pane_mode {
            ProcessPaneMode::Expanded => ProcessPaneMode::Split,
            ProcessPaneMode::Split | ProcessPaneMode::Collapsed => ProcessPaneMode::Expanded,
        };
        self.effective_process_mode = self.process_pane_mode;
    }

    /// Atomically migrates UI state (selection, drafts, inspector, return stack,
    /// expanded run/step/contract overrides, direct agent, and in-flight/unconfirmed
    /// thread references) when a thread ID upgrades (e.g. `req:<mid>` -> `task:<tid>`
    /// or `helper:<sid>`, or ad-hoc promotion).
    fn migrate_thread_id(&mut self, old_id: &str, new_id: &str) {
        if old_id == new_id {
            return;
        }
        if self.selected_thread_id.as_deref() == Some(old_id) {
            self.selected_thread_id = Some(new_id.to_owned());
            self.results_doc_cache_key = None;
            self.process_doc_cache_key = None;
        }
        let old_key = DraftTargetKey::ThreadFollowUp(old_id.to_owned());
        let new_key = DraftTargetKey::ThreadFollowUp(new_id.to_owned());
        if self.active_draft_target == old_key {
            self.active_draft_target = new_key.clone();
            // Preserve any existing draft on the target Project thread instead of letting an
            // empty Composer overwrite/delete it on the next target switch.
            if let Some(mut existing_target) = self.drafts_by_target.remove(&new_key) {
                if self.composer.is_empty() {
                    self.composer.restore_submission(existing_target);
                } else {
                    let current = self.composer.take_draft();
                    merge_draft_entries(&mut existing_target, current);
                    self.composer.restore_submission(existing_target);
                }
            }
            if let Some(old_saved) = self.drafts_by_target.remove(&old_key) {
                if self.composer.is_empty() {
                    self.composer.restore_submission(old_saved);
                } else {
                    let mut current = self.composer.take_draft();
                    merge_draft_entries(&mut current, old_saved);
                    self.composer.restore_submission(current);
                }
            }
            if let Some(existing_reply) = self.draft_replies.remove(&new_key)
                && self.reply_target.is_none()
            {
                self.reply_target = Some(existing_reply);
            }
            if let Some(old_reply) = self.draft_replies.remove(&old_key)
                && self.reply_target.is_none()
            {
                self.reply_target = Some(old_reply);
            }
        } else if let Some(saved) = self.drafts_by_target.remove(&old_key) {
            if self.active_draft_target == new_key {
                if self.composer.is_empty() {
                    self.composer.restore_submission(saved);
                } else {
                    let mut current = self.composer.take_draft();
                    merge_draft_entries(&mut current, saved);
                    self.composer.restore_submission(current);
                }
            } else if let Some(existing) = self.drafts_by_target.get_mut(&new_key) {
                merge_draft_entries(existing, saved);
            } else {
                self.drafts_by_target.insert(new_key.clone(), saved);
            }
        }
        if let Some(saved_reply) = self.draft_replies.remove(&old_key) {
            if self.active_draft_target == new_key {
                if self.reply_target.is_none() {
                    self.reply_target = Some(saved_reply);
                }
            } else {
                self.draft_replies.entry(new_key).or_insert(saved_reply);
            }
        }
        if let Some(rt) = self.reply_target.as_mut()
            && rt.thread_id.as_deref() == Some(old_id)
        {
            rt.thread_id = Some(new_id.to_owned());
        }
        for rt in self.draft_replies.values_mut() {
            if rt.thread_id.as_deref() == Some(old_id) {
                rt.thread_id = Some(new_id.to_owned());
            }
        }
        if let Some(insp) = self.inspector.as_mut()
            && insp.thread_id == old_id
        {
            insp.thread_id = new_id.to_owned();
        }
        if let Some(da) = self.active_direct_agent.as_mut()
            && da.thread_id == old_id
        {
            da.thread_id = new_id.to_owned();
        }
        for ret in &mut self.return_stack {
            if let FlowReturn::Thread(tid) = ret
                && tid == old_id
            {
                *tid = new_id.to_owned();
            }
        }
        if let Some(val) = self.tasks_drawer_open.remove(old_id) {
            self.tasks_drawer_open
                .entry(new_id.to_owned())
                .or_insert(val);
        }
        if let Some(val) = self.triggers_drawer_open.remove(old_id) {
            self.triggers_drawer_open
                .entry(new_id.to_owned())
                .or_insert(val);
        }
        if let Some(val) = self.memory_expanded_override.remove(old_id) {
            self.memory_expanded_override
                .entry(new_id.to_owned())
                .or_insert(val);
        }
        let old_run_keys: Vec<(String, usize)> = self
            .run_collapse_overrides
            .keys()
            .filter(|(tid, _)| tid == old_id)
            .cloned()
            .collect();
        for (tid, seq) in old_run_keys {
            if let Some(val) = self.run_collapse_overrides.remove(&(tid, seq)) {
                self.run_collapse_overrides
                    .entry((new_id.to_owned(), seq))
                    .or_insert(val);
            }
        }
        let old_prefix = format!("{old_id}:");
        let matching_steps: Vec<String> = self
            .expanded_steps
            .iter()
            .filter(|s| s.starts_with(&old_prefix))
            .cloned()
            .collect();
        for old_step in matching_steps {
            self.expanded_steps.remove(&old_step);
            let suffix = &old_step[old_prefix.len()..];
            self.expanded_steps.insert(format!("{new_id}:{suffix}"));
        }
        let matching_proc_sessions: Vec<String> = self
            .process_session_expanded
            .iter()
            .filter(|s| s.starts_with(&old_prefix))
            .cloned()
            .collect();
        for old_step in matching_proc_sessions {
            self.process_session_expanded.remove(&old_step);
            let suffix = &old_step[old_prefix.len()..];
            self.process_session_expanded
                .insert(format!("{new_id}:{suffix}"));
        }
        let old_ack_prefix = format!("ack:{old_id}:");
        let matching_acks: Vec<String> = self
            .expanded_acks
            .iter()
            .filter(|k| k.starts_with(&old_ack_prefix))
            .cloned()
            .collect();
        for old_ack in matching_acks {
            self.expanded_acks.remove(&old_ack);
            let suffix = &old_ack[old_ack_prefix.len()..];
            self.expanded_acks.insert(format!("ack:{new_id}:{suffix}"));
        }
        let migrate_prefixed_map =
            |map: &mut HashMap<String, bool>, old_prefix: &str, new_prefix: &str| {
                let keys: Vec<String> = map
                    .keys()
                    .filter(|k| k.starts_with(old_prefix))
                    .cloned()
                    .collect();
                for old_k in keys {
                    if let Some(val) = map.remove(&old_k) {
                        let suffix = &old_k[old_prefix.len()..];
                        map.entry(format!("{new_prefix}{suffix}")).or_insert(val);
                    }
                }
            };
        migrate_prefixed_map(
            &mut self.ack_fold_overrides,
            &format!("ack:{old_id}:"),
            &format!("ack:{new_id}:"),
        );
        migrate_prefixed_map(
            &mut self.executor_lane_overrides,
            &format!("exec:{old_id}:"),
            &format!("exec:{new_id}:"),
        );
        migrate_prefixed_map(
            &mut self.decision_fold_overrides,
            &format!("dec:{old_id}:"),
            &format!("dec:{new_id}:"),
        );
        let old_user_prefix = format!("res-user:{old_id}:");
        let matching_users: Vec<String> = self
            .expanded_user_messages
            .iter()
            .filter(|k| k.starts_with(&old_user_prefix))
            .cloned()
            .collect();
        for old_u in matching_users {
            self.expanded_user_messages.remove(&old_u);
            let suffix = &old_u[old_user_prefix.len()..];
            self.expanded_user_messages
                .insert(format!("res-user:{new_id}:{suffix}"));
        }
        if self.process_auto_positioned_thread.as_deref() == Some(old_id) {
            self.process_auto_positioned_thread = Some(new_id.to_owned());
        }
        for item in &mut self.local_unconfirmed {
            // Direct replay compares the original source_thread_id byte-for-byte.
            if item.target_kind == "router" && item.thread_id.as_deref() == Some(old_id) {
                item.thread_id = Some(new_id.to_owned());
            }
            if item.origin_draft_key == DraftTargetKey::ThreadFollowUp(old_id.to_owned()) {
                item.origin_draft_key = DraftTargetKey::ThreadFollowUp(new_id.to_owned());
            }
            if let Some(rt) = item.reply_target.as_mut()
                && rt.thread_id.as_deref() == Some(old_id)
            {
                rt.thread_id = Some(new_id.to_owned());
            }
        }
        for sent in self.in_flight_sends.values_mut() {
            if draft_key_supports_reply(&sent.draft_key)
                && sent.thread_id.as_deref() == Some(old_id)
            {
                sent.thread_id = Some(new_id.to_owned());
            }
            if sent.origin_thread_id.as_deref() == Some(old_id) {
                sent.origin_thread_id = Some(new_id.to_owned());
            }
            if sent.draft_key == DraftTargetKey::ThreadFollowUp(old_id.to_owned()) {
                sent.draft_key = DraftTargetKey::ThreadFollowUp(new_id.to_owned());
            }
            if let Some(rt) = sent.reply_target.as_mut()
                && rt.thread_id.as_deref() == Some(old_id)
            {
                rt.thread_id = Some(new_id.to_owned());
            }
        }
        for conflict in &mut self.rejected_reply_conflicts {
            if conflict.draft_key == DraftTargetKey::ThreadFollowUp(old_id.to_owned()) {
                conflict.draft_key = DraftTargetKey::ThreadFollowUp(new_id.to_owned());
            }
            if let Some(rt) = conflict.reply_target.as_mut()
                && rt.thread_id.as_deref() == Some(old_id)
            {
                rt.thread_id = Some(new_id.to_owned());
            }
        }
    }

    /// Resolves a stale/pre-upgrade Thread ID (e.g. `req:<mid>`, `active:<mid>`,
    /// `task:<tid>`, `helper:<sid>`) to its unique canonical Thread ID in the
    /// latest snapshot. Returns `None` if `old_id` is still present as-is or if
    /// no unique canonical replacement exists.
    fn resolve_upgraded_thread_id(&self, old_id: &str) -> Option<String> {
        if self.snapshot.threads.iter().any(|t| t.id == old_id) {
            return None;
        }
        let mut matches = if let Some(mid) = old_id
            .strip_prefix("req:")
            .or_else(|| old_id.strip_prefix("active:"))
        {
            self.snapshot
                .threads
                .iter()
                .filter(|t| t.request_ids.iter().any(|r| r == mid))
                .map(|t| t.id.as_str())
                .collect::<Vec<_>>()
        } else if let Some(tid) = old_id.strip_prefix("task:") {
            self.snapshot
                .threads
                .iter()
                .filter(|t| {
                    t.primary_task_id.as_deref() == Some(tid)
                        || t.task_ids.iter().any(|id| id == tid)
                })
                .map(|t| t.id.as_str())
                .collect::<Vec<_>>()
        } else {
            let sid = old_id.strip_prefix("helper:")?;
            self.snapshot
                .threads
                .iter()
                .filter(|t| t.primary_helper_session_id.as_deref() == Some(sid))
                .map(|t| t.id.as_str())
                .collect::<Vec<_>>()
        };
        if matches.len() == 1 {
            let new_id = matches.pop()?;
            (new_id != old_id).then(|| new_id.to_owned())
        } else {
            None
        }
    }

    /// Scans every Thread ID reference held anywhere in UI state (regardless of
    /// whether the user is currently viewing `AllChat`, another Thread, or `Board`)
    /// and migrates any ID that upgraded to a unique canonical Thread ID in the
    /// latest authoritative snapshot.
    fn migrate_all_held_thread_ids(&mut self) {
        let mut held: HashSet<String> = HashSet::new();
        if let Some(id) = &self.selected_thread_id {
            held.insert(id.clone());
        }
        if let Some(da) = &self.active_direct_agent {
            held.insert(da.thread_id.clone());
        }
        if let Some(insp) = &self.inspector {
            held.insert(insp.thread_id.clone());
        }
        for ret in &self.return_stack {
            if let FlowReturn::Thread(tid) = ret {
                held.insert(tid.clone());
            }
        }
        if let DraftTargetKey::ThreadFollowUp(tid) = &self.active_draft_target {
            held.insert(tid.clone());
        }
        for key in self.drafts_by_target.keys() {
            if let DraftTargetKey::ThreadFollowUp(tid) = key {
                held.insert(tid.clone());
            }
        }
        if let Some(tid) = self
            .reply_target
            .as_ref()
            .and_then(|rt| rt.thread_id.as_ref())
        {
            held.insert(tid.clone());
        }
        for (key, rt) in &self.draft_replies {
            if let DraftTargetKey::ThreadFollowUp(tid) = key {
                held.insert(tid.clone());
            }
            if let Some(tid) = rt.thread_id.as_ref() {
                held.insert(tid.clone());
            }
        }
        for tid in self.tasks_drawer_open.keys() {
            held.insert(tid.clone());
        }
        for tid in self.triggers_drawer_open.keys() {
            held.insert(tid.clone());
        }
        for tid in self.memory_expanded_override.keys() {
            held.insert(tid.clone());
        }
        for (tid, _) in self.run_collapse_overrides.keys() {
            held.insert(tid.clone());
        }
        for key in self
            .expanded_steps
            .iter()
            .chain(self.process_session_expanded.iter())
        {
            if let Some(tid) = extract_held_thread_id(key, "") {
                held.insert(tid);
            }
        }
        for key in self
            .expanded_acks
            .iter()
            .chain(self.ack_fold_overrides.keys())
        {
            if let Some(tid) = extract_held_thread_id(key, "ack:") {
                held.insert(tid);
            }
        }
        for key in self.executor_lane_overrides.keys() {
            if let Some(tid) = extract_held_thread_id(key, "exec:") {
                held.insert(tid);
            }
        }
        for key in self.decision_fold_overrides.keys() {
            if let Some(tid) = extract_held_thread_id(key, "dec:") {
                held.insert(tid);
            }
        }
        for key in &self.expanded_user_messages {
            if let Some(tid) = extract_held_thread_id(key, "res-user:") {
                held.insert(tid);
            }
        }
        for item in &self.local_unconfirmed {
            if let Some(tid) = &item.thread_id {
                held.insert(tid.clone());
            }
            if let DraftTargetKey::ThreadFollowUp(tid) = &item.origin_draft_key {
                held.insert(tid.clone());
            }
            if let Some(tid) = item
                .reply_target
                .as_ref()
                .and_then(|rt| rt.thread_id.as_ref())
            {
                held.insert(tid.clone());
            }
        }
        for sent in self.in_flight_sends.values() {
            if let Some(tid) = &sent.thread_id {
                held.insert(tid.clone());
            }
            if let Some(tid) = &sent.origin_thread_id {
                held.insert(tid.clone());
            }
            if let DraftTargetKey::ThreadFollowUp(tid) = &sent.draft_key {
                held.insert(tid.clone());
            }
            if let Some(tid) = sent
                .reply_target
                .as_ref()
                .and_then(|rt| rt.thread_id.as_ref())
            {
                held.insert(tid.clone());
            }
        }
        for conflict in &self.rejected_reply_conflicts {
            if let DraftTargetKey::ThreadFollowUp(tid) = &conflict.draft_key {
                held.insert(tid.clone());
            }
            if let Some(tid) = conflict
                .reply_target
                .as_ref()
                .and_then(|rt| rt.thread_id.as_ref())
            {
                held.insert(tid.clone());
            }
        }

        let migrations: Vec<(String, String)> = held
            .into_iter()
            .filter_map(|old_id| {
                let new_id = self.resolve_upgraded_thread_id(&old_id)?;
                Some((old_id, new_id))
            })
            .collect();
        for (old_id, new_id) in migrations {
            self.migrate_thread_id(&old_id, &new_id);
        }
    }

    /// Applies an asynchronous [`WorkerEvent`] delivered by [`crate::ui::data::DataWorker`].
    pub fn apply_worker_event(&mut self, event: WorkerEvent) {
        self.now_ms = now_ms();
        match event {
            WorkerEvent::Snapshot(mut snap) => {
                // Generation isolation: drop stale snapshots produced for an older query,
                // while accepting current-gen snapshots and synthetic test snapshots (`0`).
                if snap.query_gen != 0 && snap.query_gen < self.query_gen {
                    return;
                }
                if self.snapshot.router_status.router_session != snap.router_status.router_session {
                    self.inspector_older_pages
                        .retain(|(kind, _), _| kind != "router");
                }
                let changed = !self.snapshot.logical_eq(&snap)
                    || (snap.snapshot_rev != 0 && snap.snapshot_rev != self.snapshot.snapshot_rev);
                if changed {
                    self.snapshot_rev_counter = self
                        .snapshot_rev_counter
                        .wrapping_add(1)
                        .max(snap.snapshot_rev);
                    snap.snapshot_rev = self.snapshot_rev_counter;
                } else {
                    snap.snapshot_rev = self.snapshot.snapshot_rev;
                    snap.selected_thread_detail = self.snapshot.selected_thread_detail.clone();
                }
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
                    self.unconfirmed_reply_to.remove(&message_id);
                    if self.selected_unconfirmed_id.as_deref() == Some(message_id.as_str()) {
                        self.selected_unconfirmed_id = None;
                    }
                    let still_on_origin = sent.as_ref().is_none_or(|s| {
                        self.mode == s.origin_mode
                            && self.all_chat_selected == s.origin_all_chat
                            && self.selected_thread_id == s.origin_thread_id
                    });
                    if still_on_origin && target_kind == "router" && self.mode == UiMode::Threads {
                        if self.all_chat_selected {
                            // Stay in pinned `Chat · All Messages` for natural conversation.
                            self.chat.anchor_seq = None;
                            self.chat.viewport.following = true;
                        } else if let Some(tid) = sent.as_ref().and_then(|s| s.thread_id.clone()) {
                            if self.selected_thread_id.as_deref() != Some(tid.as_str()) {
                                self.clear_flow_doc_caches();
                            }
                            self.selected_thread_id = Some(tid);
                            self.results_doc.following = true;
                            self.results_doc.jump_to_bottom();
                            self.process_doc.following = true;
                        } else {
                            self.clear_flow_doc_caches();
                            self.selected_thread_id = Some(format!("req:{}", ack.message_id));
                            self.inspector = None;
                            self.active_direct_agent = None;
                            self.results_doc.following = true;
                            self.process_doc.following = true;
                        }
                    }
                    let msg = match target_kind.as_str() {
                        "router" => {
                            if sent.as_ref().is_some_and(|s| s.reply_to.is_some()) {
                                if let Some(tid) = sent
                                    .as_ref()
                                    .and_then(|s| s.thread_id.as_deref())
                                    .filter(|s| !s.trim().is_empty())
                                {
                                    format!("Sent reply → {tid}")
                                } else {
                                    "Sent reply → Thread".to_owned()
                                }
                            } else {
                                match ack.user_seq {
                                    Some(seq) => format!("Sent to Router as #U{seq}"),
                                    None => "Sent to Router".to_owned(),
                                }
                            }
                        }
                        "worker" => format!("Sent to Worker ({})", ack.delivery),
                        "helper" => format!("Sent to Helper ({})", ack.delivery),
                        _ => "Message sent".to_owned(),
                    };
                    self.set_toast(msg, ToastLevel::Success);
                    self.sync_query_if_changed();
                }
                Err(err) => {
                    let in_flight = self.in_flight_sends.remove(&message_id);
                    let still_on_origin = in_flight.as_ref().is_none_or(|s| {
                        self.mode == s.origin_mode
                            && self.all_chat_selected == s.origin_all_chat
                            && self.selected_thread_id == s.origin_thread_id
                    });
                    match classify_send_error(&err) {
                        SendFailureKind::Rejected => {
                            self.local_unconfirmed
                                .retain(|u| u.message_id != message_id);
                            self.unconfirmed_reply_to.remove(&message_id);
                            if self.selected_unconfirmed_id.as_deref() == Some(message_id.as_str())
                            {
                                self.selected_unconfirmed_id = None;
                            }
                            let restored_directly = if let Some(sent) = in_flight {
                                let entry = sent.draft_entry.unwrap_or_else(|| {
                                    Entry::new(escape_draft_if_leading_slash(&sent.sent_text))
                                });
                                self.restore_rejected_draft(
                                    sent.draft_key,
                                    entry,
                                    sent.reply_target,
                                    &err,
                                )
                            } else {
                                true
                            };
                            if restored_directly {
                                self.set_toast(
                                    format!("Send rejected (draft restored): {err}"),
                                    ToastLevel::Error,
                                );
                            }
                        }
                        SendFailureKind::Unconfirmed => {
                            let reply_to_saved =
                                in_flight.as_ref().and_then(|s| s.reply_to.clone());
                            if let Some(rt) = reply_to_saved {
                                self.unconfirmed_reply_to.insert(message_id.clone(), rt);
                            }
                            if let Some(existing) = self
                                .local_unconfirmed
                                .iter_mut()
                                .find(|u| u.message_id == message_id)
                            {
                                existing.error = err.clone();
                            } else if let Some(sent) = in_flight.filter(|s| !s.sent_text.is_empty())
                            {
                                self.local_unconfirmed.insert(
                                    0,
                                    UnconfirmedMessage {
                                        target_kind: target_kind.clone(),
                                        target_id: target_id.clone(),
                                        target_label: sent.target_label,
                                        message_id: message_id.clone(),
                                        thread_id: sent.thread_id,
                                        origin_draft_key: sent.draft_key,
                                        reply_target: sent.reply_target,
                                        text: sent.sent_text,
                                        draft_entry: sent.draft_entry,
                                        error: err.clone(),
                                        created_at: sent.created_at,
                                    },
                                );
                            }
                            if still_on_origin
                                && target_kind == "router"
                                && self.mode == UiMode::Threads
                            {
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
                thread_id,
                scope,
                result,
            } => match result {
                Ok(val) => {
                    if let Some(new_tid) = val["thread_id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        self.migrate_thread_id(&thread_id, new_tid);
                    }
                    self.set_toast(format!("Promoted to project {scope}"), ToastLevel::Success);
                    self.sync_composer_draft_target();
                    self.sync_query_if_changed();
                }
                Err(err) => self.set_toast(format!("Promote failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::RenameThreadResult {
                thread_id: _,
                title,
                result,
            } => match result {
                Ok(_) => {
                    self.set_toast(
                        if title.is_some() {
                            "Thread renamed"
                        } else {
                            "Restored automatic thread title"
                        },
                        ToastLevel::Success,
                    );
                    self.sync_query_if_changed();
                }
                Err(err) => self.set_toast(format!("Rename failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::ArchiveThreadResult {
                thread_id: _,
                archived,
                result,
            } => match result {
                Ok(_) => {
                    self.set_toast(
                        if archived {
                            "Thread archived (use /archived to view)"
                        } else {
                            "Thread restored"
                        },
                        ToastLevel::Success,
                    );
                    self.sync_query_if_changed();
                }
                Err(err) => self.set_toast(format!("Archive failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::ApproveTaskResult { task_id, result } => match result {
                Ok(_) => {
                    self.set_toast(
                        format!("Approved task #{}", short_id(&task_id)),
                        ToastLevel::Success,
                    );
                    self.sync_query_if_changed();
                }
                Err(err) => self.set_toast(format!("Approve failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::TargetCancelled {
                target_kind,
                target_id,
                result,
            } => match result {
                Ok(val) => {
                    let turn_cancelled = val["turn_cancelled"].as_bool().unwrap_or(false);
                    let cancel_claimed = val["cancel_claimed"].as_bool();
                    let turn_state = val["turn_state"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let cancel_note = val["cancel_note"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty());

                    let (msg, level) = if target_kind == "task" && val["cancelled_locally"] == true
                    {
                        let short = short_id(&target_id);
                        match val["host_cancel"].as_str() {
                            Some("not_required") => {
                                (format!("Cancelled task #{short}"), ToastLevel::Success)
                            }
                            Some("claimed") => (
                                format!("Task #{short} cancelled in ledger; Host cancel claimed"),
                                ToastLevel::Info,
                            ),
                            outcome => (
                                format!(
                                    "Task #{short} cancelled in ledger; Host cancel: {}",
                                    outcome.unwrap_or("unknown")
                                ),
                                ToastLevel::Warning,
                            ),
                        }
                    } else if target_kind != "task" {
                        if turn_cancelled {
                            ("Cancelled active Host turn".to_owned(), ToastLevel::Info)
                        } else if cancel_claimed == Some(false) {
                            let mut detail = String::from("Host turn cancel not claimed");
                            if let Some(st) = turn_state {
                                detail.push_str(&format!(" (state: {st})"));
                            }
                            if let Some(note) = cancel_note {
                                detail.push_str(&format!(": {note}"));
                            }
                            (detail, ToastLevel::Warning)
                        } else if let Some(note) = cancel_note {
                            (format!("Host turn cancel: {note}"), ToastLevel::Warning)
                        } else {
                            (
                                format!("Cancel requested for session #{}", short_id(&target_id)),
                                ToastLevel::Info,
                            )
                        }
                    } else {
                        let short = short_id(&target_id);
                        if let Some(note) = cancel_note {
                            let mut detail = format!("Task #{short} cancelled in ledger");
                            if let Some(st) = turn_state {
                                detail.push_str(&format!(" (Host turn {st})"));
                            }
                            detail.push_str(&format!(" — {note}"));
                            (detail, ToastLevel::Warning)
                        } else if cancel_claimed == Some(false) {
                            let st_part = turn_state
                                .map(|st| format!(" (state: {st})"))
                                .unwrap_or_default();
                            (
                                format!(
                                    "Task #{short} cancelled in ledger, but Host turn cancel was not claimed{st_part}"
                                ),
                                ToastLevel::Warning,
                            )
                        } else if turn_cancelled {
                            (
                                format!("Cancelled task #{short} and running Host turn"),
                                ToastLevel::Success,
                            )
                        } else {
                            (format!("Cancelled task #{short}"), ToastLevel::Success)
                        }
                    };
                    self.set_toast(msg, level);
                    self.sync_query_if_changed();
                }
                Err(err) => self.set_toast(format!("Cancel failed: {err}"), ToastLevel::Error),
            },
            WorkerEvent::ForgetMemoryResult { scope, key, result } => match result {
                Ok(_) => {
                    self.set_toast(format!("Forgot memory {scope}/{key}"), ToastLevel::Success);
                    self.sync_query_if_changed();
                }
                Err(err) => {
                    self.set_toast(format!("Forget memory failed: {err}"), ToastLevel::Error);
                }
            },
            WorkerEvent::SessionRotated {
                target_kind,
                target_id,
                result,
            } => match result {
                Ok(val) => {
                    let rotated = val["rotated"].as_bool().unwrap_or(false);
                    let note = val["note"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let (msg, level) = if rotated {
                        if target_kind == "worker" {
                            let old_sid = val["old_session_id"]
                                .as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            let aid = val["assignment_id"]
                                .as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            if let Some(da) = self.active_direct_agent.as_ref()
                                && da.target_kind == "worker"
                                && (aid.is_some_and(|a| da.target_id == a)
                                    || old_sid.is_some_and(|s| da.session_id.as_deref() == Some(s))
                                    || da.target_id == target_id
                                    || da.session_id.as_deref() == Some(target_id.as_str()))
                            {
                                self.active_direct_agent = None;
                                self.sync_composer_draft_target();
                            }
                        }
                        let text = match note {
                            Some(n) => format!("Rotated {target_kind} session: {n}"),
                            None => format!("Rotated {target_kind} session"),
                        };
                        match val["close_error"].as_str() {
                            Some(error) => (
                                format!("{text}; closing retired session failed: {error}"),
                                ToastLevel::Warning,
                            ),
                            None => (text, ToastLevel::Success),
                        }
                    } else {
                        let text = note.map(str::to_owned).unwrap_or_else(|| {
                            format!("Session rotation checked for {target_kind}")
                        });
                        (text, ToastLevel::Info)
                    };
                    self.set_toast(msg, level);
                    self.sync_query_if_changed();
                }
                Err(err) => {
                    self.set_toast(format!("Rotate session failed: {err}"), ToastLevel::Error);
                }
            },
            WorkerEvent::SearchResult {
                query,
                search_gen,
                result,
            } => {
                if search_gen != self.chat.search_gen {
                    return;
                }
                self.chat.last_searched_query = query;
                match result {
                    Ok(hits) => {
                        self.chat.search_hits = hits;
                        self.chat.search_selected = 0;
                        self.chat.search_scroll = 0;
                        self.chat.search_free_scroll = false;
                        self.chat.search_error = None;
                    }
                    Err(err) => {
                        self.chat.search_hits.clear();
                        self.chat.search_selected = 0;
                        self.chat.search_scroll = 0;
                        self.chat.search_error = Some(err);
                    }
                }
            }
            WorkerEvent::LocateResult {
                message_id,
                locate_gen,
                result,
            } => {
                if locate_gen != self.chat.locate_gen {
                    return;
                }
                match result {
                    Ok(Some(seq)) => {
                        self.chat.anchor_seq = Some(seq);
                        self.chat.pending_jump_id = Some(message_id);
                        self.sync_query_if_changed();
                    }
                    Ok(None) => {
                        if self.chat.pending_jump_id.as_deref() == Some(message_id.as_str()) {
                            self.chat.pending_jump_id = None;
                        }
                        self.set_toast("Message not found in history", ToastLevel::Warning);
                    }
                    Err(err) => {
                        if self.chat.pending_jump_id.as_deref() == Some(message_id.as_str()) {
                            self.chat.pending_jump_id = None;
                        }
                        self.set_toast(format!("Locate failed: {err}"), ToastLevel::Error);
                    }
                }
            }
            WorkerEvent::OlderInspectorLoaded {
                kind,
                session_id,
                cursor,
                result,
            } => {
                let key = (kind, session_id);
                if self
                    .inspector
                    .as_ref()
                    .and_then(|i| flow::inspector_session_target(&i.step))
                    .as_ref()
                    != Some(&key)
                {
                    return;
                }
                self.inspector_loading_older = false;
                if self.inspector_next_cursor(&key.0, &key.1).as_ref() != Some(&cursor) {
                    return;
                }
                match result {
                    Ok(page) => {
                        let page = *page;
                        let entry = self.inspector_older_pages.entry(key).or_default();
                        entry.items = merge_inspector_pages(
                            &page.session_id,
                            std::mem::take(&mut entry.items),
                            page.items,
                        );
                        entry.next_cursor = page.next_cursor;
                    }
                    Err(err) => {
                        self.set_toast(format!("Load history failed: {err}"), ToastLevel::Error);
                    }
                }
            }
        }
    }

    /// Applies an asynchronous [`WorkerEvent`] and returns `true` only when the
    /// visible UI state changed (or a spinner is active / transitioned).
    /// Unchanged periodic snapshots while idle return `false` so the terminal
    /// loop avoids redundant redraws.
    pub fn apply_worker_event_dirty(&mut self, event: WorkerEvent) -> bool {
        let WorkerEvent::Snapshot(snap) = event else {
            self.apply_worker_event(event);
            return true;
        };
        if snap.query_gen != 0 && snap.query_gen < self.query_gen {
            return false;
        }
        let was_spinning = self.has_active_spinner();
        let snapshot_unchanged = self.snapshot.logical_eq(&snap);
        let prev_selected_thread = self.selected_thread_id.clone();
        let prev_selected_unconfirmed = self.selected_unconfirmed_id.clone();
        let prev_unconfirmed_sig: Vec<(String, String)> = self
            .local_unconfirmed
            .iter()
            .map(|u| (u.message_id.clone(), u.error.clone()))
            .collect();
        let prev_toast = self.toast.as_ref().map(|t| (t.text.clone(), t.level));
        let prev_board = (
            self.board.selected_task_id.clone(),
            self.board.selected_col,
            self.board.selected_row,
        );
        let prev_direct_agent = self.active_direct_agent.clone();
        let prev_inspector = self
            .inspector
            .as_ref()
            .map(|i| (i.thread_id.clone(), i.run_seq, i.step.clone()));
        let prev_query_gen = self.query_gen;

        self.apply_worker_event(WorkerEvent::Snapshot(snap));

        let is_spinning = self.has_active_spinner();
        if was_spinning || is_spinning || !snapshot_unchanged {
            return true;
        }
        let unconfirmed_changed = self.local_unconfirmed.len() != prev_unconfirmed_sig.len()
            || self
                .local_unconfirmed
                .iter()
                .zip(prev_unconfirmed_sig.iter())
                .any(|(u, (id, err))| u.message_id != *id || u.error != *err);
        let toast_changed = self.toast.as_ref().map(|t| (t.text.clone(), t.level)) != prev_toast;
        let board_changed = (
            self.board.selected_task_id.clone(),
            self.board.selected_col,
            self.board.selected_row,
        ) != prev_board;
        let inspector_changed = self
            .inspector
            .as_ref()
            .map(|i| (i.thread_id.clone(), i.run_seq, i.step.clone()))
            != prev_inspector;

        self.selected_thread_id != prev_selected_thread
            || self.selected_unconfirmed_id != prev_selected_unconfirmed
            || unconfirmed_changed
            || toast_changed
            || board_changed
            || self.active_direct_agent != prev_direct_agent
            || inspector_changed
            || self.query_gen != prev_query_gen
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
            TurnFailed(Option<String>),
            Failed(Option<String>),
            Unknown(Option<String>),
            Pending,
        }

        let mut failed_restores: Vec<(DraftTargetKey, Entry, String)> = Vec::new();
        let mut turn_failed_toasts: Vec<Option<String>> = Vec::new();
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
                    let pending = &self.local_unconfirmed[idx];
                    let outcome = match self.snapshot.direct_receipts.iter().find(|dm| {
                        dm.id == pending.message_id
                            && dm.target_kind == pending.target_kind
                            && dm.session_id.as_ref() == Some(&pending.target_id)
                            && dm.source_thread_id == pending.thread_id
                            && match &pending.origin_draft_key {
                                DraftTargetKey::DirectWorker { assignment_id, .. } => {
                                    dm.assignment_id_at_send.as_ref() == Some(assignment_id)
                                }
                                DraftTargetKey::DirectHelper(_) => {
                                    dm.assignment_id_at_send.is_none()
                                }
                                _ => false,
                            }
                    }) {
                        Some(dm)
                            if matches!(dm.state.as_str(), "accepted" | "bound" | "answered") =>
                        {
                            DirectReceiptOutcome::Delivered
                        }
                        Some(dm) if dm.state == "failed" && dm.bound_turn_id.is_some() => {
                            DirectReceiptOutcome::TurnFailed(dm.error.clone())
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
                        DirectReceiptOutcome::TurnFailed(dm_error) => {
                            let removed = self.local_unconfirmed.remove(idx);
                            self.in_flight_sends.remove(&removed.message_id);
                            turn_failed_toasts.push(dm_error);
                        }
                        DirectReceiptOutcome::Failed(dm_error) => {
                            let removed = self.local_unconfirmed.remove(idx);
                            self.in_flight_sends.remove(&removed.message_id);
                            let key = removed.origin_draft_key;
                            let reason = dm_error
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                                .unwrap_or_else(|| "delivery failed on server".to_owned());
                            let entry = removed.draft_entry.unwrap_or_else(|| {
                                Entry::new(escape_draft_if_leading_slash(&removed.text))
                            });
                            failed_restores.push((key, entry, reason));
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

        // Unconditionally migrate ALL held Thread ID references (selection,
        // return_stack, drafts, inspector, collapse overrides, direct agent,
        // in-flight/unconfirmed sends) on every authoritative snapshot — even
        // when currently viewing `AllChat`, another Thread, or `Board`.
        self.migrate_all_held_thread_ids();

        // Only auto-pick the initial Thread when no explicit Thread ID has been
        // selected yet (`selected_thread_id.is_none()`). Never silently overwrite
        // an explicit `Some(id)` with a different Thread if it is missing from
        // the snapshot; `flow_composer_target` will surface `Unavailable`.
        if !self.all_chat_selected
            && self.selected_unconfirmed_id.is_none()
            && self.selected_thread_id.is_none()
        {
            let next = first_priority_thread_id(&self.snapshot.threads)
                .map(str::to_owned)
                .or_else(|| self.snapshot.threads.first().map(|t| t.id.clone()));
            if self.selected_thread_id != next {
                self.selected_thread_id = next;
                self.clear_thread_view_state();
            }
        }

        // Clear active direct agent if the selected thread changed or if its bound
        // Worker session was rotated to a newer session.
        let mut rotated_direct_cleared = false;
        if let Some(da) = self.active_direct_agent.as_ref() {
            if self.selected_thread_id.as_deref() != Some(da.thread_id.as_str()) {
                self.active_direct_agent = None;
            } else if da.target_kind == "worker"
                && let Some(detail) = self.matching_thread_detail()
                && !worker_binding_visible(detail, &da.target_id, da.session_id.as_deref())
            {
                self.active_direct_agent = None;
                rotated_direct_cleared = true;
            }
        }
        if rotated_direct_cleared {
            self.set_toast(
                "Worker session or assignment changed; returned Composer to Thread target",
                ToastLevel::Info,
            );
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
            if flow::inspector_session_target(&insp.step)
                != flow::inspector_session_target(fresh_step)
            {
                self.inspector_loading_older = false;
            }
            insp.step = fresh_step.clone();
        }

        // Keep Board selection synced cleanly: ALWAYS scan ALL 5 columns for an
        // exact `selected_task_id` match before falling back to any other card!
        let mut missing_board_task_toast: Option<String> = None;
        if let Some(board_snap) = self.snapshot.board.as_ref() {
            let prev_id = self.board.selected_task_id.clone();
            if let Some(wanted_id) = prev_id.as_deref() {
                if let Some((col_idx, row_idx)) = find_board_task_exact(board_snap, wanted_id) {
                    self.board.selected_col = col_idx;
                    self.board.selected_row = row_idx;
                    self.board.pending_open_task_id = None;
                } else {
                    if let Some(pending) = self.board.pending_open_task_id.take()
                        && pending == wanted_id
                    {
                        missing_board_task_toast = Some(format!(
                            "Task #{} not found in current board view",
                            short_id(wanted_id)
                        ));
                    }
                    let (tasks, _) =
                        board::column_tasks_in(Some(board_snap), self.board.selected_col);
                    if let Some(first) = tasks.first() {
                        self.board.selected_row = 0;
                        self.board.selected_task_id = Some(first.id.clone());
                    } else if let Some((col_idx, row_idx, id)) =
                        find_first_board_task(board_snap, None)
                    {
                        self.board.selected_col = col_idx;
                        self.board.selected_row = row_idx;
                        self.board.selected_task_id = Some(id);
                    } else {
                        self.board.selected_row = 0;
                        self.board.selected_task_id = None;
                    }
                    if self.board.selected_task_id != prev_id {
                        self.reset_board_detail_viewports();
                    }
                }
            } else {
                let (tasks, _) = board::column_tasks_in(Some(board_snap), self.board.selected_col);
                if let Some(first) = tasks.first() {
                    self.board.selected_row = 0;
                    self.board.selected_task_id = Some(first.id.clone());
                } else if let Some((col_idx, row_idx, id)) = find_first_board_task(board_snap, None)
                {
                    self.board.selected_col = col_idx;
                    self.board.selected_row = row_idx;
                    self.board.selected_task_id = Some(id);
                } else {
                    self.board.selected_row = 0;
                    self.board.selected_task_id = None;
                }
                if self.board.selected_task_id != prev_id {
                    self.reset_board_detail_viewports();
                }
            }
        }
        if let Some(msg) = missing_board_task_toast {
            self.set_toast(msg, ToastLevel::Warning);
        }

        for dm_error in turn_failed_toasts {
            let msg = match dm_error.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(detail) => format!(
                    "Direct message delivered, but target turn ended unsuccessfully: {detail}"
                ),
                None => "Direct message delivered, but target turn ended unsuccessfully".to_owned(),
            };
            self.set_toast(msg, ToastLevel::Warning);
        }

        for (key, entry, reason) in failed_restores {
            if self.restore_rejected_draft(key, entry, None, &reason) {
                self.set_toast(
                    format!("Direct message failed (draft restored): {reason}"),
                    ToastLevel::Error,
                );
            }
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
        self.last_drawn_now_ms = self.now_ms;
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

        let right_spans = self.build_footer_right_spans();
        let mut left_spans = self.build_footer_left_spans(chrome.footer.width, &right_spans);
        if !self.readonly_board
            && self.mermaid.is_none()
            && !self.inspecting_non_router_session()
            && let Some(drift) = self.snapshot.router_status.router_config_drift.as_ref()
        {
            let left_w = chrome::spans_width(&left_spans);
            let right_w = chrome::spans_width(&right_spans);
            let avail = usize::from(chrome.footer.width).saturating_sub(left_w + right_w + 5);
            let full = drift.format_alert();
            let compact = drift.format_compact_alert();
            let pick = if wrap::width(&full) <= avail {
                Some(full)
            } else if wrap::width(&compact) <= avail {
                Some(compact)
            } else {
                None
            };
            if let Some(alert) = pick {
                left_spans.push(Span::styled(" · ", theme.styles.meta()));
                left_spans.push(Span::styled(
                    alert,
                    theme.surface.warning_on_surface_style(),
                ));
            }
        }
        draw_footer(buf, chrome.footer, left_spans, right_spans);

        caret
    }

    /// Returns `true` when the footer represents a non-Router Worker/Helper
    /// session (open Execute Inspector or explicit Direct Worker/Helper target)
    /// whose telemetry must NEVER silently borrow Router telemetry.
    fn inspecting_non_router_session(&self) -> bool {
        if self.mode != UiMode::Threads || self.all_chat_selected {
            return false;
        }
        if let Some(insp) = self.inspector.as_ref() {
            return insp.step.stage == StepStage::Execute;
        }
        self.active_direct_agent.is_some()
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
        // Never show a different turn's live telemetry in a historical inspector.
        let ov_ctx = self
            .snapshot
            .router_status
            .session_overlays
            .get(overlay_session_id(&kind, &sid))
            .filter(|o| {
                !self
                    .inspector
                    .as_ref()
                    .is_some_and(|i| overlay_turn_conflicts(i.step.run_turn_id.as_deref(), o))
            })
            .and_then(|o| o.context.as_ref());
        let tr_ctx = self
            .snapshot
            .session_transcripts
            .get(&(kind, sid.clone()))
            .and_then(|t| t.context.as_ref());
        ov_ctx.or(tr_ctx)
    }

    fn inspected_session_usage_summary(&self) -> Option<&UsageSummary> {
        if self.all_chat_selected {
            return None;
        }
        if let Some(insp) = self.inspector.as_ref() {
            if let Some((kind, sid)) = flow::inspector_session_target(&insp.step)
                && let Some(u) = self
                    .snapshot
                    .session_transcripts
                    .get(&(kind, sid))
                    .and_then(|t| t.usage_summary.as_ref())
            {
                return Some(u);
            }
            // Honest isolation: ONLY Route Inspector may fall back to ("router", "router");
            // Worker/Helper Execute sessions NEVER borrow Router usage_summary!
            if insp.step.stage == StepStage::Route {
                return self
                    .snapshot
                    .session_transcripts
                    .get(&("router".to_owned(), "router".to_owned()))
                    .and_then(|t| t.usage_summary.as_ref());
            }
            return None;
        }
        if let Some(da) = self.active_direct_agent.as_ref()
            && let Some(sid) = da.session_id.as_ref()
        {
            return self
                .snapshot
                .session_transcripts
                .get(&(da.target_kind.clone(), sid.clone()))
                .and_then(|t| t.usage_summary.as_ref());
        }
        None
    }

    fn is_executor_or_route_inspector(&self) -> bool {
        self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.mermaid.is_none()
            && self.inspector.as_ref().is_some_and(|insp| {
                matches!(insp.step.stage, StepStage::Execute | StepStage::Route)
            })
    }

    fn has_active_footer_telemetry(&self) -> bool {
        let ctx = if self.inspecting_non_router_session() {
            self.inspected_session_context()
        } else {
            self.inspected_session_context()
                .or(self.snapshot.router_status.router_context.as_ref())
        };
        ctx.is_some_and(|c| !format_footer_telemetry_spans(c, &self.theme).is_empty())
    }

    fn build_footer_left_spans(
        &self,
        footer_width: u16,
        right_spans: &[Span<'static>],
    ) -> Vec<Span<'static>> {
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
                        StepStage::Peer => "Peer",
                        StepStage::Report => "Report",
                        StepStage::Deliver => "Deliver",
                    };
                    spans.push(Span::styled(format!("Threads · {stage_label}"), bold));
                    if insp.step.stage == StepStage::Execute {
                        // Honest telemetry: never borrow Router model for Worker/Helper!
                        spans.push(sep());
                        if let Some(mr) = self
                            .inspected_session_context()
                            .and_then(ContextTelemetry::model_reasoning)
                        {
                            push_footer_model_spans(&mut spans, &mr, theme);
                        } else {
                            spans.push(Span::styled("—", theme.styles.dim()));
                        }
                        let right_w = chrome::spans_width(right_spans);
                        let right_reserve = if right_w > 0 { right_w + 2 } else { 0 };
                        let avail = usize::from(footer_width)
                            .saturating_sub(chrome::spans_width(&spans) + right_reserve);
                        append_inspector_footer_usage_spans(
                            &mut spans,
                            self.inspected_session_context(),
                            self.inspected_session_usage_summary(),
                            avail,
                            theme,
                        );
                    } else if let Some(mr) = self
                        .inspected_session_context()
                        .and_then(ContextTelemetry::model_reasoning)
                        .or_else(|| self.snapshot.router_status.model_reasoning())
                    {
                        spans.push(sep());
                        push_footer_model_spans(&mut spans, &mr, theme);
                        if insp.step.stage == StepStage::Route {
                            let right_w = chrome::spans_width(right_spans);
                            let right_reserve = if right_w > 0 { right_w + 2 } else { 0 };
                            let avail = usize::from(footer_width)
                                .saturating_sub(chrome::spans_width(&spans) + right_reserve);
                            let route_ctx = self.inspected_session_context().or(self
                                .snapshot
                                .router_status
                                .router_context
                                .as_ref());
                            append_inspector_footer_usage_spans(
                                &mut spans,
                                route_ctx,
                                self.inspected_session_usage_summary(),
                                avail,
                                theme,
                            );
                        }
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

        if self.inspecting_non_router_session() {
            // Honest Inspector/Direct telemetry: show ONLY that session's own telemetry
            // or `—`, never fabricating Worker/Helper telemetry from Router!
            let ctx = self.inspected_session_context();
            let usage = self.inspected_session_usage_summary();
            if self.is_executor_or_route_inspector() {
                if ctx.is_some() || usage.is_some() {
                    return Vec::new();
                }
                return vec![Span::styled(
                    "Telemetry unavailable · —",
                    theme.styles.dim(),
                )];
            }
            if let Some(ctx) = ctx {
                let tele = format_footer_telemetry_spans(ctx, theme);
                if !tele.is_empty() {
                    return tele;
                }
            }
            return vec![Span::styled(
                "Telemetry unavailable · —",
                theme.styles.dim(),
            )];
        }

        if self.is_executor_or_route_inspector() {
            let route_ctx = self.inspected_session_context().or(self
                .snapshot
                .router_status
                .router_context
                .as_ref());
            let route_usage = self.inspected_session_usage_summary();
            if route_ctx.is_some() || route_usage.is_some() {
                return Vec::new();
            }
        }

        if let Some(err) = rs.error.as_deref().filter(|e| !e.trim().is_empty()) {
            return vec![
                Span::styled("! ", theme.styles.failure().add_modifier(Modifier::BOLD)),
                Span::styled(
                    format!("Router: {}", single_line_preview(err, 42)),
                    theme.styles.warning(),
                ),
            ];
        }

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
                    ("i", "compose"),
                    ("/", "filter"),
                    ("enter", "open"),
                    ("0", "chat"),
                    ("ctrl+←/→", "view"),
                ],
                FlowFocus::Results => {
                    if self.all_chat_selected {
                        if self.chat.search_open {
                            &[("↑↓", "select"), ("enter", "jump"), ("esc", "close")]
                        } else {
                            &[
                                ("/", "search"),
                                ("↑↓", "scroll"),
                                ("i", "compose"),
                                ("tab", "focus"),
                                ("ctrl+←/→", "view"),
                            ]
                        }
                    } else if self.inspector.is_some() {
                        &[
                            ("↑↓", "scroll"),
                            ("enter", "toggle"),
                            ("esc", "back"),
                            ("tab", "focus"),
                        ]
                    } else {
                        &[
                            ("↑↓", "scroll"),
                            ("[/]", "item"),
                            ("enter", "toggle"),
                            ("ctrl+o", "fold"),
                            ("i", "compose"),
                            ("tab", "focus"),
                            ("ctrl+←/→", "view"),
                        ]
                    }
                }
                FlowFocus::Process => &[
                    ("↑↓/←→", "tree"),
                    ("[/]", "group"),
                    ("enter", "toggle"),
                    ("v", "filter"),
                    ("ctrl+o", "fold"),
                    ("f", "full"),
                    ("tab", "focus"),
                ],
                FlowFocus::Composer => {
                    if self.is_slash_palette_open() {
                        &[
                            ("↑↓", "select"),
                            ("tab", "complete"),
                            ("enter", "run"),
                            ("esc", "close"),
                        ]
                    } else {
                        &[
                            ("/", "commands"),
                            ("enter", "send"),
                            ("tab", "focus"),
                            ("esc", "leave"),
                        ]
                    }
                }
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
                            ("enter", "inspect"),
                            ("esc", "close"),
                        ]
                    } else {
                        &[
                            ("/", "filter"),
                            ("←→", "col"),
                            ("↑↓", "card"),
                            ("enter", "inspect"),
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
        if mode == UiMode::Board && self.mode != UiMode::Board {
            self.clear_flow_doc_caches();
        }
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
                UiMode::Threads => self.set_flow_focus(FlowFocus::List),
                UiMode::Board => self.board.focus = BoardFocus::Kanban,
            },
            KeyCode::Esc => match self.mode {
                UiMode::Threads => self.set_flow_focus(FlowFocus::List),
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
        if self.mode == UiMode::Threads && self.flow_focus == FlowFocus::ListFilter {
            let clean = wrap::sanitize(text).replace('\n', " ").trim().to_owned();
            self.list_filter.push_str(&clean);
            self.list_free_scroll = false;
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
            && self.flow_focus == FlowFocus::Results
            && self.chat.search_open
        {
            let clean = wrap::sanitize(text).replace('\n', " ").trim().to_owned();
            self.chat.search_query.push_str(&clean);
            self.invalidate_chat_search_results();
            return;
        }
        if self.readonly_board {
            return;
        }
        if self.mode == UiMode::Threads {
            self.set_flow_focus(FlowFocus::Composer);
            self.composer.insert(text);
            self.reset_slash_palette_cursor();
        }
    }

    fn is_inline_text_input_active(&self) -> bool {
        match self.mode {
            UiMode::Threads => {
                matches!(self.flow_focus, FlowFocus::Composer | FlowFocus::ListFilter)
                    || (self.all_chat_selected
                        && self.flow_focus == FlowFocus::Results
                        && self.chat.search_open)
            }
            UiMode::Board => self.board.focus == BoardFocus::Search,
        }
    }

    fn set_flow_focus(&mut self, focus: FlowFocus) {
        self.flow_focus = focus;
        if !self.is_wide_layout {
            match focus {
                FlowFocus::List | FlowFocus::ListFilter | FlowFocus::TopBar => {
                    self.narrow_detail_open = false;
                }
                FlowFocus::Results | FlowFocus::Process | FlowFocus::Composer => {
                    self.narrow_detail_open = true;
                }
            }
        }
    }

    fn invalidate_chat_search_results(&mut self) {
        self.chat.search_gen = self.chat.search_gen.wrapping_add(1);
        self.chat.search_hits.clear();
        self.chat.search_error = None;
        self.chat.last_searched_query.clear();
        self.chat.search_selected = 0;
        self.chat.search_scroll = 0;
        self.chat.search_free_scroll = false;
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
            if !self.readonly_board
                && self.mode == UiMode::Threads
                && self.flow_focus == FlowFocus::Composer
                && !self.composer.is_empty()
            {
                self.composer.clear();
                self.reset_slash_palette_cursor();
                self.set_toast("Cleared draft", ToastLevel::Info);
                return;
            }
            self.should_quit = true;
            return;
        }

        // Global Ctrl+Left / Ctrl+Right toggles the 2 domain views: Threads ↔ Board,
        // EXCEPT when an inline text input (Composer, filter, search) owns cursor motion.
        if !self.readonly_board
            && !self.is_inline_text_input_active()
            && key.modifiers.contains(KeyModifiers::CONTROL)
        {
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

        // Global Ctrl+O cycles fold mode in Threads detail view:
        // - When `FlowFocus::Process`: cycles `ProcessFoldMode` (`Smart` -> `Expanded` -> `Collapsed`).
        // - Otherwise: cycles `ResultsFoldMode` (`GroupsOpen` -> `AllExpanded` -> `Compact`).
        if self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.inspector.is_none()
            && self.flow_focus != FlowFocus::ListFilter
            && key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('o' | 'O'))
        {
            if self.flow_focus == FlowFocus::Process {
                self.cycle_process_fold_mode();
            } else {
                self.cycle_results_fold_mode();
            }
            return;
        }

        match self.mode {
            UiMode::Threads => self.handle_threads_key(key),
            UiMode::Board => self.handle_board_key(key),
        }
    }

    pub fn is_ack_expanded(&self, key: &str) -> bool {
        if let Some(&ov) = self.ack_fold_overrides.get(key) {
            return ov;
        }
        if self.expanded_acks.contains(key) {
            return true;
        }
        matches!(self.results_fold_mode, ResultsFoldMode::AllExpanded)
    }

    pub fn is_decision_expanded(&self, key: &str) -> bool {
        if let Some(&ov) = self.decision_fold_overrides.get(key) {
            return ov;
        }
        matches!(
            self.results_fold_mode,
            ResultsFoldMode::GroupsOpen | ResultsFoldMode::AllExpanded
        )
    }

    pub fn is_executor_lane_expanded(&self, key: &str, default_groups_open: bool) -> bool {
        if let Some(&ov) = self.executor_lane_overrides.get(key) {
            return ov;
        }
        match self.results_fold_mode {
            ResultsFoldMode::Compact => false,
            ResultsFoldMode::GroupsOpen => default_groups_open,
            ResultsFoldMode::AllExpanded => true,
        }
    }

    pub fn is_report_item_expanded(&self, key: &str, can_review_report: bool) -> bool {
        if let Some(&ov) = self.report_fold_overrides.get(key) {
            return ov;
        }
        if self.expanded_progress_reports.contains(key) || self.expanded_full_reports.contains(key)
        {
            return true;
        }
        match self.results_fold_mode {
            ResultsFoldMode::AllExpanded => true,
            ResultsFoldMode::GroupsOpen => can_review_report,
            ResultsFoldMode::Compact => false,
        }
    }

    pub fn cycle_results_fold_mode(&mut self) {
        self.results_fold_mode = self.results_fold_mode.next();
        self.executor_lane_overrides.clear();
        self.ack_fold_overrides.clear();
        self.decision_fold_overrides.clear();
        self.report_fold_overrides.clear();
        self.expanded_acks.clear();
        self.expanded_full_reports.clear();
        self.expanded_progress_reports.clear();
        self.results_focused_action = None;
        self.results_doc.following = false;
        self.bump_results_fold_rev();
        let toast = match self.results_fold_mode {
            ResultsFoldMode::Compact => "Results fold: Compact (Ctrl+O to cycle)",
            ResultsFoldMode::GroupsOpen => "Results fold: Groups (Ctrl+O to cycle)",
            ResultsFoldMode::AllExpanded => "Results fold: All expanded (Ctrl+O to cycle)",
        };
        self.set_toast(toast, ToastLevel::Info);
    }

    pub fn is_process_session_expanded(&self, step_id: &str) -> bool {
        self.process_session_expanded.contains(step_id) || self.expanded_steps.contains(step_id)
    }

    pub fn cycle_process_fold_mode(&mut self) {
        self.process_fold_mode = self.process_fold_mode.next();
        self.process_exec_overrides.clear();
        self.process_session_expanded.clear();
        self.expanded_steps.clear();
        self.process_doc.following = false;
        if self.process_fold_mode == ProcessFoldMode::ExpandedAll
            && let Some(detail) = self.matching_thread_detail_arc()
        {
            let tid = detail.thread.id.clone();
            let target_run_seq = self
                .flow_nodes
                .get(self.selected_flow_node)
                .and_then(|n| n.run_seq)
                .or_else(|| detail.runs.last().map(|r| r.run_seq));
            for run in &detail.runs {
                if target_run_seq.is_none_or(|seq| run.run_seq == seq) {
                    self.run_collapse_overrides
                        .insert((tid.clone(), run.run_seq), true);
                    for step in &run.steps {
                        if step.stage == StepStage::Deliver && !step.is_ack {
                            continue;
                        }
                        if step.stage == StepStage::Execute {
                            self.process_session_expanded.insert(step.id.clone());
                        } else {
                            self.expanded_steps.insert(step.id.clone());
                        }
                    }
                }
            }
        }
        self.bump_process_fold_rev();
        let toast = match self.process_fold_mode {
            ProcessFoldMode::Collapsed => "Process fold: Collapsed (Ctrl+O / e to cycle)",
            ProcessFoldMode::SmartDefault => "Process fold: Smart default (Ctrl+O / e to cycle)",
            ProcessFoldMode::ExpandedAll => "Process fold: All expanded (Ctrl+O / e to cycle)",
        };
        self.set_toast(toast, ToastLevel::Info);
    }

    pub fn toggle_process_collapse_all(&mut self) {
        let all_collapsed = self
            .matching_thread_detail()
            .map(|d| flow::is_process_effectively_all_collapsed(self, d))
            .unwrap_or(self.process_fold_mode == ProcessFoldMode::Collapsed);
        self.process_exec_overrides.clear();
        if all_collapsed {
            self.process_fold_mode = ProcessFoldMode::ExpandedAll;
            self.set_toast("Process: Expanded worker groups", ToastLevel::Info);
        } else {
            self.process_fold_mode = ProcessFoldMode::Collapsed;
            self.process_session_expanded.clear();
            self.expanded_steps.clear();
            self.set_toast("Process: Collapsed worker groups", ToastLevel::Info);
        }
        self.process_doc.following = false;
        self.bump_process_fold_rev();
    }

    pub fn set_process_filter(&mut self, filter: ProcessFilter) {
        if self.process_filter != filter {
            self.process_filter = filter;
            self.process_doc.following = false;
            self.bump_process_fold_rev();
        }
    }

    pub fn cycle_process_filter(&mut self) {
        let next = self.process_filter.next();
        self.process_filter = next;
        self.process_doc.following = false;
        self.bump_process_fold_rev();
        self.set_toast(
            format!("Process filter: {} (v to cycle)", next.label()),
            ToastLevel::Info,
        );
    }

    fn toggle_include_archived(&mut self) {
        self.include_archived = !self.include_archived;
        self.list_free_scroll = false;
        self.sync_query_if_changed();
        self.set_toast(
            if self.include_archived {
                "Showing archived threads (/archived to hide)"
            } else {
                "Hiding archived threads"
            },
            ToastLevel::Info,
        );
    }

    fn show_help_toast(&mut self) {
        self.set_toast(
            "Commands (/): /approve /rework /cancel /dismiss /rotate-session /rename /pin /promote /archive /memory /tasks /process /board /chat · Keys: Tab focus · [/] item · Enter toggle · Ctrl+O fold · i compose · Ctrl+Q quit",
            ToastLevel::Info,
        );
    }

    fn step_results_focus(&mut self, delta: isize) {
        let items = self.results_doc.safe_actions_in_doc_order();
        if items.is_empty() {
            self.results_focused_action = None;
            return;
        }
        let visible = self.results_doc.visible_content_rows();
        let view_top = self.results_doc.scroll_top;
        let view_end = view_top + visible;
        let next_idx = if let Some(ref cur_key) = self.results_focused_action
            && let Some(cur) = items.iter().position(|(_, k, _)| k == cur_key)
        {
            if delta > 0 {
                (cur + 1).min(items.len() - 1)
            } else {
                cur.saturating_sub(1)
            }
        } else if delta >= 0 {
            items
                .iter()
                .position(|(row, _, _)| *row >= view_top && *row < view_end)
                .unwrap_or(0)
        } else {
            items
                .iter()
                .rposition(|(row, _, _)| *row >= view_top && *row < view_end)
                .unwrap_or(items.len() - 1)
        };
        let (row, ref key, _) = items[next_idx];
        self.results_focused_action = Some(key.clone());
        self.results_doc.ensure_row_visible(row);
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
            let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
            match key.code {
                KeyCode::Enter => {
                    self.set_flow_focus(FlowFocus::List);
                }
                KeyCode::Esc => {
                    if !self.list_filter.is_empty() {
                        self.list_filter.clear();
                        self.list_free_scroll = false;
                        self.snap_flow_selection_to_filtered();
                    }
                    self.set_flow_focus(FlowFocus::List);
                }
                KeyCode::Char('u' | 'U') if ctrl => {
                    self.list_filter.clear();
                    self.list_free_scroll = false;
                    self.snap_flow_selection_to_filtered();
                }
                KeyCode::Char('w' | 'W') if ctrl => {
                    pop_word_left(&mut self.list_filter);
                    self.list_free_scroll = false;
                    self.snap_flow_selection_to_filtered();
                }
                KeyCode::Char('a' | 'A' | 'e' | 'E') if ctrl => {}
                KeyCode::Left | KeyCode::Right if ctrl => {}
                KeyCode::Backspace => {
                    self.list_filter.pop();
                    self.list_free_scroll = false;
                    self.snap_flow_selection_to_filtered();
                }
                KeyCode::Char(ch) if !ctrl => {
                    self.list_filter.push(ch);
                    self.list_free_scroll = false;
                    self.snap_flow_selection_to_filtered();
                }
                KeyCode::Tab => {
                    self.set_flow_focus(FlowFocus::Results);
                }
                KeyCode::BackTab => {
                    self.set_flow_focus(FlowFocus::TopBar);
                }
                _ => {}
            }
            return;
        }

        // Intercept Slash autocomplete palette keys BEFORE global Tab/Enter when Composer is focused.
        if self.flow_focus == FlowFocus::Composer {
            let palette_matches = self.slash_palette_matches();
            if !palette_matches.is_empty() {
                let len = palette_matches.len();
                let sel = self.slash_palette_selected.min(len - 1);
                match key.code {
                    KeyCode::Up => {
                        self.slash_palette_selected = if sel == 0 { len - 1 } else { sel - 1 };
                        return;
                    }
                    KeyCode::Down => {
                        self.slash_palette_selected = (sel + 1) % len;
                        return;
                    }
                    KeyCode::Tab if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                        self.complete_slash_palette_index(sel);
                        return;
                    }
                    KeyCode::Enter if key.modifiers.is_empty() => {
                        self.activate_slash_palette_index(sel);
                        return;
                    }
                    KeyCode::Esc => {
                        self.slash_palette_dismissed = true;
                        return;
                    }
                    _ => {}
                }
            }
        }

        if key.code == KeyCode::Tab && !key.modifiers.contains(KeyModifiers::CONTROL) {
            self.chat.search_open = false;
            let include_process = self.process_pane_focusable();
            let next = self.flow_focus.next_with_process(include_process);
            self.set_flow_focus(next);
            return;
        }
        if key.code == KeyCode::BackTab {
            self.chat.search_open = false;
            let include_process = self.process_pane_focusable();
            let prev = self.flow_focus.prev_with_process(include_process);
            self.set_flow_focus(prev);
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

        let no_mods = !key.modifiers.contains(KeyModifiers::CONTROL)
            && !key.modifiers.contains(KeyModifiers::ALT);

        match self.flow_focus {
            FlowFocus::TopBar => self.handle_topbar_key(key),
            FlowFocus::List => {
                let list_page = (usize::from(self.list_rows_area.height) / 2).max(1) as isize;
                match key.code {
                    KeyCode::Char('/') if no_mods => {
                        self.set_flow_focus(FlowFocus::ListFilter);
                    }
                    KeyCode::Char('i') if no_mods && !self.readonly_board => {
                        self.set_flow_focus(FlowFocus::Composer);
                    }
                    KeyCode::Char('?') if no_mods => {
                        self.show_help_toast();
                    }
                    KeyCode::Up => self.move_flow_selection(-1),
                    KeyCode::Down => self.move_flow_selection(1),
                    KeyCode::Char('k') if no_mods => self.move_flow_selection(-1),
                    KeyCode::Char('j') if no_mods => self.move_flow_selection(1),
                    KeyCode::PageUp => self.move_flow_selection(-list_page),
                    KeyCode::PageDown => self.move_flow_selection(list_page),
                    KeyCode::Home => {
                        let entries = flow::build_list_entries(self);
                        if let Some(first) = entries.first() {
                            self.list_free_scroll = false;
                            self.list_first = 0;
                            self.select_flow_key(&first.key);
                        }
                    }
                    KeyCode::End => {
                        let entries = flow::build_list_entries(self);
                        if let Some(last) = entries.last() {
                            self.list_free_scroll = false;
                            self.select_flow_key(&last.key);
                        }
                    }
                    KeyCode::Left => self.step_thread_filter(-1),
                    KeyCode::Right => self.step_thread_filter(1),
                    KeyCode::Enter => {
                        self.set_flow_focus(FlowFocus::Results);
                    }
                    KeyCode::Esc if !self.pop_flow_return() && !self.list_filter.is_empty() => {
                        self.list_filter.clear();
                        self.list_free_scroll = false;
                        self.snap_flow_selection_to_filtered();
                    }
                    _ => {}
                }
            }
            FlowFocus::Results => {
                if self.all_chat_selected {
                    self.handle_all_chat_detail_key(key);
                    return;
                }
                let page =
                    (usize::from(self.results_doc.area.height).saturating_sub(2)).max(4) as isize;
                if self.inspector.is_some() {
                    // Full-pane Node Inspector mode: scroll transcript / toggle worked cards / Esc back.
                    match key.code {
                        KeyCode::Up | KeyCode::Char('k') if key.code == KeyCode::Up || no_mods => {
                            if self.results_doc.scroll_top == 0 {
                                self.maybe_load_older_inspector();
                            } else {
                                self.results_doc.scroll_by(-1);
                            }
                        }
                        KeyCode::Down | KeyCode::Char('j')
                            if key.code == KeyCode::Down || no_mods =>
                        {
                            self.results_doc.scroll_by(1);
                        }
                        KeyCode::PageUp => {
                            if self.results_doc.scroll_top == 0 {
                                self.maybe_load_older_inspector();
                            } else {
                                self.results_doc.scroll_by(-page);
                            }
                        }
                        KeyCode::PageDown => self.results_doc.scroll_by(page),
                        KeyCode::Home => self.results_doc.jump_to_top(),
                        KeyCode::End => self.results_doc.jump_to_bottom(),
                        KeyCode::Char('i') if no_mods && !self.readonly_board => {
                            self.set_flow_focus(FlowFocus::Composer);
                        }
                        KeyCode::Char('?') if no_mods => {
                            self.show_help_toast();
                        }
                        KeyCode::Enter | KeyCode::Char(' ') => {
                            if let Some(m_idx) = self.results_doc.visible_mermaid_index() {
                                self.open_mermaid_from_source(MermaidSource::ThreadDetail, m_idx);
                            } else if let Some(act) = self.results_doc.visible_primary_action() {
                                self.trigger_detail_action(act);
                            }
                        }
                        KeyCode::Esc => {
                            if self.results_doc.has_selection() {
                                self.results_doc.clear_selection();
                            } else {
                                self.close_inspector();
                            }
                        }
                        _ => {}
                    }
                } else {
                    // Upper RESULTS viewport: pure read/scroll/navigation (zero single-letter mutations).
                    match key.code {
                        KeyCode::Up => self.results_doc.scroll_by(-1),
                        KeyCode::Down => self.results_doc.scroll_by(1),
                        KeyCode::Char('k') if no_mods => self.results_doc.scroll_by(-1),
                        KeyCode::Char('j') if no_mods => self.results_doc.scroll_by(1),
                        KeyCode::PageUp => self.results_doc.scroll_by(-page),
                        KeyCode::PageDown => self.results_doc.scroll_by(page),
                        KeyCode::Home => self.results_doc.jump_to_top(),
                        KeyCode::End => self.results_doc.jump_to_bottom(),
                        KeyCode::Char(']' | 'n') if no_mods => self.step_results_focus(1),
                        KeyCode::Char('[' | 'p') if no_mods => self.step_results_focus(-1),
                        KeyCode::Char('r') if no_mods && !self.readonly_board => {
                            self.start_reply_from_results_focus();
                        }
                        KeyCode::Char('i') if no_mods && !self.readonly_board => {
                            self.set_flow_focus(FlowFocus::Composer);
                        }
                        KeyCode::Char('?') if no_mods => {
                            self.show_help_toast();
                        }
                        KeyCode::Enter | KeyCode::Char(' ') => {
                            let visible = self.results_doc.visible_content_rows();
                            let end = self.results_doc.scroll_top + visible;
                            let focused = self
                                .results_focused_action
                                .as_deref()
                                .and_then(|k| self.results_doc.find_safe_action_by_key(k))
                                .filter(|(row, _)| {
                                    *row >= self.results_doc.scroll_top && *row < end
                                });
                            if let Some((_, act)) = focused {
                                self.trigger_detail_action(act);
                            } else if let Some((_, key, act)) =
                                self.results_doc.first_visible_safe_action()
                            {
                                self.results_focused_action = Some(key);
                                self.trigger_detail_action(act);
                            }
                        }
                        KeyCode::Esc => {
                            if self.results_doc.has_selection() {
                                self.results_doc.clear_selection();
                            } else if self.reply_target.is_some() {
                                self.reply_target = None;
                                self.set_toast("Cleared reply reference", ToastLevel::Info);
                            } else if !self.pop_flow_return() {
                                self.set_flow_focus(FlowFocus::List);
                            }
                        }
                        _ => {}
                    }
                }
            }
            FlowFocus::Process => {
                let page =
                    (usize::from(self.process_doc.area.height).saturating_sub(2)).max(4) as isize;
                match key.code {
                    KeyCode::Up => self.navigate_flow_detail(-1),
                    KeyCode::Down => self.navigate_flow_detail(1),
                    KeyCode::Char('k') if no_mods => self.navigate_flow_detail(-1),
                    KeyCode::Char('j') if no_mods => self.navigate_flow_detail(1),
                    KeyCode::Right if no_mods => self.expand_or_descend_process_node(),
                    KeyCode::Char('l') if no_mods => self.expand_or_descend_process_node(),
                    KeyCode::Left if no_mods => self.collapse_or_ascend_process_node(),
                    KeyCode::Char('h') if no_mods => self.collapse_or_ascend_process_node(),
                    KeyCode::Char('[') if no_mods => self.jump_process_group_node(-1),
                    KeyCode::Char(']') if no_mods => self.jump_process_group_node(1),
                    KeyCode::Char('v' | 'V') if no_mods => self.cycle_process_filter(),
                    KeyCode::PageUp => {
                        self.cancel_process_auto_scroll();
                        self.process_doc.scroll_by(-page);
                        self.sync_node_cursor_to_viewport();
                    }
                    KeyCode::PageDown => {
                        self.cancel_process_auto_scroll();
                        self.process_doc.scroll_by(page);
                        self.sync_node_cursor_to_viewport();
                    }
                    KeyCode::Home => {
                        self.cancel_process_auto_scroll();
                        self.selected_flow_node = 0;
                        self.process_doc.jump_to_top();
                    }
                    KeyCode::End => {
                        self.cancel_process_auto_scroll();
                        if !self.flow_nodes.is_empty() {
                            self.selected_flow_node = self.flow_nodes.len() - 1;
                        }
                        self.process_doc.jump_to_bottom();
                    }
                    KeyCode::Enter | KeyCode::Char(' ') => {
                        if let Some(node) = self.flow_nodes.get(self.selected_flow_node).cloned() {
                            self.trigger_detail_action(node.action);
                        } else if let Some(m_idx) = self.process_doc.visible_mermaid_index() {
                            self.open_mermaid_from_source(MermaidSource::ThreadProcess, m_idx);
                        } else if let Some(act) = self.process_doc.visible_primary_action() {
                            self.trigger_detail_action(act);
                        }
                    }
                    KeyCode::Char('e' | 'E') if no_mods => {
                        self.cycle_process_fold_mode();
                    }
                    KeyCode::Char('f' | 'F') if no_mods => {
                        self.open_full_inspector_for_current_node();
                    }
                    KeyCode::Char('i') if no_mods && !self.readonly_board => {
                        self.set_flow_focus(FlowFocus::Composer);
                    }
                    KeyCode::Char('?') if no_mods => {
                        self.show_help_toast();
                    }
                    KeyCode::Esc => {
                        if self.process_doc.has_selection() {
                            self.process_doc.clear_selection();
                        } else if !self.pop_flow_return() {
                            self.set_flow_focus(FlowFocus::Results);
                        }
                    }
                    _ => {}
                }
            }
            FlowFocus::Composer => {
                if key.code == KeyCode::Esc {
                    if self.composer.selection().is_some() {
                        self.composer.clear_selection();
                    } else if self.reply_target.is_some() {
                        self.reply_target = None;
                        self.set_toast("Cleared reply reference", ToastLevel::Info);
                    } else {
                        self.set_flow_focus(FlowFocus::Results);
                    }
                    return;
                }
                if key.code == KeyCode::Enter && key.modifiers.is_empty() {
                    self.submit_composer();
                    return;
                }
                let before_text = self.composer.text().to_owned();
                self.handle_composer_key(key);
                if self.composer.text() != before_text {
                    self.reset_slash_palette_cursor();
                }
            }
            FlowFocus::ListFilter => unreachable!(),
        }
    }

    fn complete_slash_palette_index(&mut self, idx: usize) {
        let matches = self.slash_palette_matches();
        let Some(&spec) = matches.get(idx) else {
            return;
        };
        let completed = if spec.requires_arg || !spec.args.is_empty() {
            format!("/{} ", spec.name)
        } else {
            format!("/{}", spec.name)
        };
        self.set_composer_text(&completed);
        self.reset_slash_palette_cursor();
    }

    fn activate_slash_palette_index(&mut self, idx: usize) {
        let matches = self.slash_palette_matches();
        let Some(&spec) = matches.get(idx) else {
            return;
        };
        if spec.requires_arg {
            self.set_composer_text(&format!("/{} ", spec.name));
            self.reset_slash_palette_cursor();
            self.set_toast(
                format!("Usage: /{} {}", spec.name, spec.args),
                ToastLevel::Info,
            );
            return;
        }
        let cmd_str = format!("/{}", spec.name);
        let entry = self.composer.take_submission();
        match self.handle_composer_slash_command(&cmd_str) {
            SlashOutcome::ExecutedClear | SlashOutcome::ExecutedKeepComposer => {
                self.reset_slash_palette_cursor();
            }
            SlashOutcome::Rejected => {
                self.composer.restore_submission(entry);
                self.slash_palette_dismissed = true;
            }
        }
    }

    /// Cancels any pending one-shot `PROCESS` auto-scroll (`ensure_selected_node_visible`
    /// or `pending_scroll_process_run`) so explicit manual scrolling / dragging is never
    /// overridden on the next frame.
    fn cancel_process_auto_scroll(&mut self) {
        self.ensure_selected_node_visible = false;
        self.pending_scroll_process_run = None;
    }

    fn navigate_flow_detail(&mut self, dir: isize) {
        if self.flow_nodes.is_empty() {
            self.cancel_process_auto_scroll();
            self.process_doc.scroll_by(dir * 3);
            return;
        }
        let vh = usize::from(self.process_doc.area.height).max(1);
        let view_top = self.process_doc.scroll_top;
        let view_bottom = view_top + vh;
        let cur = self.selected_flow_node.min(self.flow_nodes.len() - 1);

        if dir > 0 {
            if let Some(next_node) = self.flow_nodes.get(cur + 1) {
                if next_node.doc_row < view_bottom.saturating_add(4)
                    || self.process_doc.scroll_top >= self.process_doc.max_scroll()
                {
                    self.selected_flow_node = cur + 1;
                    self.ensure_selected_node_visible = true;
                } else {
                    self.cancel_process_auto_scroll();
                    self.process_doc.scroll_by(3);
                }
            } else {
                self.cancel_process_auto_scroll();
                self.process_doc.scroll_by(3);
            }
        } else {
            let cur_row = self.flow_nodes[cur].doc_row;
            if cur_row.saturating_add(4) < view_top {
                self.cancel_process_auto_scroll();
                self.process_doc.scroll_by(-3);
            } else if cur > 0 {
                let prev_node = &self.flow_nodes[cur - 1];
                if prev_node.doc_row.saturating_add(4) >= view_top
                    || self.process_doc.scroll_top == 0
                {
                    self.selected_flow_node = cur - 1;
                    self.ensure_selected_node_visible = true;
                } else {
                    self.cancel_process_auto_scroll();
                    self.process_doc.scroll_by(-3);
                }
            } else {
                self.cancel_process_auto_scroll();
                self.process_doc.scroll_by(-3);
            }
        }
    }

    pub(crate) fn is_flow_node_expanded(&self, node: &FlowNodeItem) -> bool {
        match &node.action {
            DetailActionKind::ToggleRunCollapse(run_seq) => {
                if let Some(detail) = self.matching_thread_detail()
                    && let Some(run) = detail.runs.iter().find(|r| r.run_seq == *run_seq)
                {
                    flow::is_run_expanded(self, &detail.thread.id, run, detail.runs.len())
                } else {
                    false
                }
            }
            DetailActionKind::ToggleProcessExecutorGroup(key) => self
                .process_exec_overrides
                .get(key)
                .copied()
                .unwrap_or_else(|| {
                    self.process_doc
                        .doc
                        .fold_defaults
                        .get(key)
                        .copied()
                        .unwrap_or(false)
                }),
            DetailActionKind::ToggleProcessSessionInline { step_id, .. } => {
                self.is_process_session_expanded(step_id)
            }
            DetailActionKind::ToggleStepInline { step_id, .. } => {
                self.expanded_steps.contains(step_id)
            }
            DetailActionKind::ToggleToolCard { scope, card_idx } => self
                .expanded_tool_cards
                .contains(&(scope.clone(), *card_idx)),
            DetailActionKind::ToggleToolStep { scope, step_idx } => self
                .expanded_tool_steps
                .contains(&(scope.clone(), *step_idx)),
            DetailActionKind::ToggleAutomationPrompt { scope, item_idx } => self
                .expanded_auto_prompts
                .contains(&(scope.clone(), *item_idx)),
            DetailActionKind::ToggleUserMessage(key) => self.expanded_user_messages.contains(key),
            _ => false,
        }
    }

    fn expand_or_descend_process_node(&mut self) {
        let Some(node) = self.flow_nodes.get(self.selected_flow_node).cloned() else {
            return;
        };
        if !self.is_flow_node_expanded(&node) {
            self.trigger_detail_action(node.action);
            return;
        }
        let cur = self.selected_flow_node;
        if let Some(first_child) = self
            .flow_nodes
            .iter()
            .position(|n| n.parent_node_idx == Some(cur))
        {
            self.selected_flow_node = first_child;
            self.ensure_selected_node_visible = true;
        }
    }

    fn collapse_or_ascend_process_node(&mut self) {
        let Some(node) = self.flow_nodes.get(self.selected_flow_node).cloned() else {
            return;
        };
        if self.is_flow_node_expanded(&node) {
            self.trigger_detail_action(node.action);
            return;
        }
        if let Some(parent_idx) = node.parent_node_idx
            && parent_idx < self.flow_nodes.len()
        {
            self.selected_flow_node = parent_idx;
            self.ensure_selected_node_visible = true;
        }
    }

    fn jump_process_group_node(&mut self, dir: isize) {
        if self.flow_nodes.is_empty() {
            return;
        }
        let cur = self.selected_flow_node.min(self.flow_nodes.len() - 1);
        let is_group = |n: &FlowNodeItem| {
            n.is_exec_group || matches!(n.action, DetailActionKind::ToggleRunCollapse(_))
        };
        let target = if dir > 0 {
            ((cur + 1)..self.flow_nodes.len()).find(|&i| is_group(&self.flow_nodes[i]))
        } else {
            (0..cur).rev().find(|&i| is_group(&self.flow_nodes[i]))
        };
        if let Some(idx) = target {
            self.selected_flow_node = idx;
            self.ensure_selected_node_visible = true;
        }
    }

    fn open_full_inspector_for_current_node(&mut self) {
        let Some(detail) = self.matching_thread_detail_arc() else {
            return;
        };
        let Some(node) = self.flow_nodes.get(self.selected_flow_node).cloned() else {
            return;
        };
        let Some(run_seq) = node.run_seq else {
            return;
        };
        let Some(run) = detail.runs.iter().find(|r| r.run_seq == run_seq) else {
            return;
        };
        let mut candidates = Vec::with_capacity(2);
        if let Some(sid) = node.step_id {
            candidates.push(sid);
        }
        if let Some(eid) = node.exec_step_id
            && !candidates.iter().any(|s| s == &eid)
        {
            candidates.push(eid);
        }
        for step_id in candidates {
            if let Some(step) = run.steps.iter().find(|s| s.id == step_id).cloned()
                && flow::has_full_process_inspector(&step)
                && !flow::is_unbound_worker_step_in_context(self, &detail, run, &step)
            {
                self.open_inspector(detail.thread.id.clone(), run_seq, step);
                return;
            }
        }
    }

    fn clear_thread_view_state(&mut self) {
        self.inspector = None;
        self.inspector_loading_older = false;
        self.inspector_older_pages.clear();
        self.active_direct_agent = None;
        self.drawer_doc.scroll_top = 0;
        self.drawer_doc.clear_selection();
        self.selected_flow_node = 0;
        self.cancel_process_auto_scroll();
        self.results_focused_action = None;
        self.process_auto_positioned_thread = None;
        self.expanded_steps.clear();
        self.process_session_expanded.clear();
        self.process_exec_overrides.clear();
        self.process_filter = ProcessFilter::All;
        self.process_fold_mode = ProcessFoldMode::SmartDefault;
        self.expanded_tool_cards.clear();
        self.expanded_tool_steps.clear();
        self.expanded_auto_prompts.clear();
        self.clear_flow_doc_caches();
        self.bump_results_fold_rev();
        self.bump_process_fold_rev();
    }

    /// Selects the permanently pinned `Chat · All Messages` entry in `Threads`.
    pub fn select_all_chat(&mut self, focus_detail: bool) {
        self.mode = UiMode::Threads;
        self.all_chat_selected = true;
        self.selected_unconfirmed_id = None;
        self.inspector = None;
        self.active_direct_agent = None;
        self.results_focused_action = None;
        self.drawer_doc.clear_selection();
        self.results_doc.clear_selection();
        self.process_doc.clear_selection();
        self.clear_flow_doc_caches();
        self.list_free_scroll = false;
        if focus_detail {
            self.set_flow_focus(FlowFocus::Results);
        }
        self.sync_composer_draft_target();
        self.sync_query_if_changed();
    }

    fn sync_node_cursor_to_viewport(&mut self) {
        if self.flow_nodes.is_empty() {
            return;
        }
        let top = self.process_doc.scroll_top;
        if let Some(idx) = self.flow_nodes.iter().position(|n| n.doc_row >= top) {
            self.selected_flow_node = idx;
        } else {
            self.selected_flow_node = self.flow_nodes.len() - 1;
        }
    }

    fn scroll_threads_list_by(&mut self, delta: isize) {
        let view_h = usize::from(self.list_rows_area.height).max(1);
        let max_first = self.list_total_rows.saturating_sub(view_h);
        self.list_first = self.list_first.saturating_add_signed(delta).min(max_first);
        self.list_free_scroll = true;
    }

    fn handle_list_scrollbar_pointer(
        &mut self,
        (col, row): (u16, u16),
        grab: Option<usize>,
    ) -> bool {
        let area = self.list_rows_area;
        if area.is_empty() || self.list_total_rows == 0 {
            return false;
        }
        let bar_x = area.right().saturating_sub(1);
        if grab.is_none() && (col != bar_x || row < area.y || row >= area.bottom()) {
            return false;
        }
        let view_h = usize::from(area.height);
        let geom = ScrollbarGeom {
            origin_y: area.y,
            height: view_h,
            total: self.list_total_rows,
            top: self.list_first,
            scrollbar_x: bar_x,
        };
        let Some((start, len)) = geom.thumb() else {
            return false;
        };
        let offset = match grab {
            Some(offset) => offset,
            None if (start..start + len).contains(&(row.saturating_sub(area.y) as usize)) => {
                self.list_scrollbar_grab = Some(geom.grab_offset(row, start, len));
                return true;
            }
            None => len / 2,
        };
        self.list_scrollbar_grab = Some(offset);
        let Some(top) = geom.drag_top(row, offset) else {
            return false;
        };
        let max_first = self.list_total_rows.saturating_sub(view_h);
        self.list_first = top.min(max_first);
        self.list_free_scroll = true;
        true
    }

    fn move_flow_selection(&mut self, delta: isize) {
        let entries = flow::build_list_entries(self);
        if entries.is_empty() {
            return;
        }
        self.list_free_scroll = false;
        let cur = entries
            .iter()
            .position(|e| flow::entry_is_selected(self, &e.key))
            .unwrap_or(0);
        let next = (cur as isize + delta).clamp(0, entries.len() as isize - 1) as usize;
        self.select_flow_key(&entries[next].key);
    }

    fn select_flow_key(&mut self, key: &FlowItemKey) {
        self.drawer_doc.clear_selection();
        self.results_doc.clear_selection();
        self.process_doc.clear_selection();
        self.list_free_scroll = false;
        match key {
            FlowItemKey::AllChat => {
                self.all_chat_selected = true;
                self.selected_unconfirmed_id = None;
                self.inspector = None;
                self.active_direct_agent = None;
                self.clear_flow_doc_caches();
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
                    // Selecting a new Thread defaults RESULTS to tail so latest deliveries show immediately.
                    self.results_doc.following = true;
                    self.process_doc.following = is_active;
                    if !is_active {
                        self.process_doc.scroll_top = 0;
                    }
                }
            }
            FlowItemKey::Unconfirmed(id) => {
                self.all_chat_selected = false;
                self.chat.search_open = false;
                self.selected_unconfirmed_id = Some(id.clone());
                self.clear_thread_view_state();
                self.results_doc.following = false;
                self.results_doc.scroll_top = 0;
                self.process_doc.following = false;
                self.process_doc.scroll_top = 0;
            }
        }
        self.sync_composer_draft_target();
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
        self.list_free_scroll = false;
        self.snap_flow_selection_to_filtered();
    }

    fn pop_flow_return(&mut self) -> bool {
        let Some(ret) = self.return_stack.pop() else {
            return false;
        };
        match ret {
            FlowReturn::Thread(tid) => {
                let resolved = if let Some(upgraded) = self.resolve_upgraded_thread_id(&tid) {
                    self.migrate_thread_id(&tid, &upgraded);
                    upgraded
                } else {
                    tid
                };
                self.mode = UiMode::Threads;
                self.all_chat_selected = false;
                self.chat.search_open = false;
                self.chat.highlighted_message_id = None;
                self.chat.pending_jump_id = None;
                self.chat.anchor_seq = None;
                self.selected_unconfirmed_id = None;
                if self.selected_thread_id.as_deref() != Some(resolved.as_str()) {
                    self.clear_flow_doc_caches();
                }
                self.selected_thread_id = Some(resolved);
                self.active_direct_agent = None;
                self.flow_focus = FlowFocus::Results;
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
        let task_scope = self
            .snapshot
            .board
            .as_ref()
            .and_then(|b| {
                b.columns
                    .iter()
                    .flat_map(|c| c.tasks.iter())
                    .find(|t| t.id == tid)
                    .map(|t| t.scope.as_str())
            })
            .or_else(|| {
                self.snapshot
                    .board_task_dossier
                    .as_ref()
                    .filter(|d| d.task.id == tid)
                    .map(|d| d.task.scope.as_str())
            });

        let resolved_tid = task_scope
            .and_then(|sc| {
                let canonical = format!("project:{sc}");
                self.snapshot
                    .threads
                    .iter()
                    .find(|t| {
                        t.id == canonical
                            || (t.kind == ThreadKind::Project && t.scope.as_deref() == Some(sc))
                    })
                    .map(|t| t.id.clone())
            })
            .or_else(|| {
                self.snapshot
                    .threads
                    .iter()
                    .find(|t| {
                        t.task_ids.iter().any(|id| id == &tid)
                            || t.primary_task_id.as_deref() == Some(tid.as_str())
                            || t.id == format!("task:{tid}")
                    })
                    .map(|t| t.id.clone())
            });

        let Some(resolved_tid) = resolved_tid else {
            self.set_toast(
                format!("No Thread found for task #{}", short_id(&tid)),
                ToastLevel::Warning,
            );
            return;
        };

        self.return_stack.push(FlowReturn::Board {
            task_id: Some(tid),
            scope: self.board.selected_scope.clone(),
        });
        self.switch_mode(UiMode::Threads);
        self.all_chat_selected = false;
        self.chat.search_open = false;
        self.clear_thread_view_state();
        self.thread_filter = ThreadFilterTab::All;
        self.list_filter.clear();
        self.list_free_scroll = false;
        self.selected_unconfirmed_id = None;

        self.selected_thread_id = Some(resolved_tid);
        self.selected_flow_node = 0;
        self.results_doc.following = true;
        self.process_doc.scroll_top = 0;
        self.process_doc.following = false;
        self.set_flow_focus(FlowFocus::Results);
    }

    fn open_board_task(&mut self, task_id: Option<String>) {
        if let Some(sc) = self.selected_thread_row().and_then(|t| t.scope.clone()) {
            self.board.selected_scope = Some(sc);
        }
        if let Some(tid) = task_id {
            self.board.selected_task_id = Some(tid.clone());
            self.board.pending_open_task_id = Some(tid.clone());
            if let Some(board_snap) = self.snapshot.board.as_ref()
                && let Some((col_idx, row_idx)) = find_board_task_exact(board_snap, &tid)
            {
                self.board.selected_col = col_idx;
                self.board.selected_row = row_idx;
                self.board.col_free_scroll[col_idx] = false;
                self.board.pending_open_task_id = None;
                self.reset_board_detail_viewports();
            }
        }
        self.switch_mode(UiMode::Board);
        self.board.focus = BoardFocus::Kanban;
    }

    fn reset_board_detail_viewports(&mut self) {
        self.board.left_doc.scroll_top = 0;
        self.board.left_doc.following = false;
        self.board.left_doc.clear_selection();
        self.board.right_doc.scroll_top = 0;
        self.board.right_doc.following = false;
        self.board.right_doc.clear_selection();
    }

    fn handle_board_key(&mut self, key: KeyEvent) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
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
                KeyCode::Char('u' | 'U') if ctrl => {
                    self.board.search_query.clear();
                }
                KeyCode::Char('w' | 'W') if ctrl => {
                    pop_word_left(&mut self.board.search_query);
                }
                KeyCode::Char('a' | 'A' | 'e' | 'E') if ctrl => {}
                KeyCode::Left | KeyCode::Right if ctrl => {}
                KeyCode::Backspace => {
                    self.board.search_query.pop();
                }
                KeyCode::Char(ch) if !ctrl => {
                    self.board.search_query.push(ch);
                }
                _ => {}
            }
            return;
        }

        if key.code == KeyCode::Tab {
            self.board.focus = self
                .board
                .focus
                .next_for_layout(!self.readonly_board, self.board.projects_visible);
            return;
        }
        if key.code == KeyCode::BackTab {
            self.board.focus = self
                .board
                .focus
                .prev_for_layout(!self.readonly_board, self.board.projects_visible);
            return;
        }
        if key.code == KeyCode::Char('/') && !ctrl {
            self.board.focus = BoardFocus::Search;
            return;
        }
        if self.readonly_board && matches!(key.code, KeyCode::Char('q')) && !ctrl {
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
                    self.board.col_free_scroll[self.board.selected_col] = false;
                    self.clamp_board_row();
                }
                KeyCode::Right => {
                    self.board.selected_col =
                        (self.board.selected_col + 1).min(BOARD_COLUMNS.len() - 1);
                    self.board.col_free_scroll[self.board.selected_col] = false;
                    self.clamp_board_row();
                }
                KeyCode::Up => {
                    self.board.selected_row = self.board.selected_row.saturating_sub(1);
                    self.board.col_free_scroll[self.board.selected_col] = false;
                    self.clamp_board_row();
                }
                KeyCode::Down => {
                    let prev_id = self.board.selected_task_id.clone();
                    let (tasks, _) = board::column_tasks_in(
                        self.snapshot.board.as_ref(),
                        self.board.selected_col,
                    );
                    if !tasks.is_empty() {
                        let next = (self.board.selected_row + 1).min(tasks.len() - 1);
                        let id = tasks[next].id.clone();
                        self.board.selected_row = next;
                        self.board.selected_task_id = Some(id);
                        self.board.col_free_scroll[self.board.selected_col] = false;
                        if self.board.selected_task_id != prev_id {
                            self.reset_board_detail_viewports();
                        }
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
                    KeyCode::Enter => {
                        if let Some(m_idx) = self.board.left_doc.visible_mermaid_index() {
                            let src = if self.board.detail_narrow_combined {
                                MermaidSource::BoardCombined
                            } else {
                                MermaidSource::BoardLeft
                            };
                            self.open_mermaid_from_source(src, m_idx);
                        } else if !self.board.detail_narrow_combined
                            && let Some(m_idx) = self.board.right_doc.visible_mermaid_index()
                        {
                            self.open_mermaid_from_source(MermaidSource::BoardRight, m_idx);
                        } else if !self.readonly_board
                            && let Some(tid) = board::selected_board_task(self)
                                .map(|t| t.id.clone())
                                .or_else(|| self.board.selected_task_id.clone())
                        {
                            self.open_board_task_in_threads(tid);
                        }
                    }
                    KeyCode::Esc => {
                        if self.board.left_doc.has_selection()
                            || self.board.right_doc.has_selection()
                        {
                            self.board.left_doc.clear_selection();
                            self.board.right_doc.clear_selection();
                        } else {
                            self.board.focus = BoardFocus::Kanban;
                        }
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
        if self.board.selected_scope != scopes[next] {
            self.board.selected_scope = scopes[next].clone();
            self.board.selected_row = 0;
            self.board.selected_task_id = None;
            self.board.col_scrolls = [0; 5];
            self.board.col_free_scroll = [false; 5];
            self.reset_board_detail_viewports();
        }
        self.board.projects_free_scroll = false;
    }

    fn clamp_board_row(&mut self) {
        let prev_id = self.board.selected_task_id.clone();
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
        if self.board.selected_task_id != prev_id {
            self.reset_board_detail_viewports();
        }
    }

    fn handle_all_chat_detail_key(&mut self, key: KeyEvent) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let no_mods = !ctrl && !alt;
        if self.chat.search_open {
            match key.code {
                KeyCode::Esc => {
                    self.chat.search_open = false;
                }
                KeyCode::Enter => {
                    let q = self.chat.search_query.trim().to_owned();
                    if q.is_empty() {
                        self.chat.search_open = false;
                    } else if !self.chat.search_hits.is_empty()
                        && q == self.chat.last_searched_query
                    {
                        let idx = self
                            .chat
                            .search_selected
                            .min(self.chat.search_hits.len() - 1);
                        self.jump_to_chat_search_hit(idx);
                    } else {
                        self.chat.search_gen = self.chat.search_gen.wrapping_add(1);
                        let search_gen = self.chat.search_gen;
                        self.chat.search_error = None;
                        self.pending_requests.push_back(WorkerRequest::SearchChat {
                            query: q,
                            search_gen,
                        });
                    }
                }
                KeyCode::Up => {
                    if !self.chat.search_hits.is_empty() {
                        self.chat.search_free_scroll = false;
                        self.chat.search_selected = self.chat.search_selected.saturating_sub(1);
                    }
                }
                KeyCode::Down => {
                    if !self.chat.search_hits.is_empty() {
                        self.chat.search_free_scroll = false;
                        self.chat.search_selected =
                            (self.chat.search_selected + 1).min(self.chat.search_hits.len() - 1);
                    }
                }
                KeyCode::Char('u' | 'U') if ctrl => {
                    if !self.chat.search_query.is_empty() {
                        self.chat.search_query.clear();
                        self.invalidate_chat_search_results();
                    }
                }
                KeyCode::Char('w' | 'W') if ctrl => {
                    if pop_word_left(&mut self.chat.search_query) {
                        self.invalidate_chat_search_results();
                    }
                }
                KeyCode::Char('a' | 'A' | 'e' | 'E') if ctrl => {}
                KeyCode::Left | KeyCode::Right if ctrl => {}
                KeyCode::Backspace => {
                    if self.chat.search_query.pop().is_some() {
                        self.invalidate_chat_search_results();
                    }
                }
                KeyCode::Char(ch) if !ctrl => {
                    self.chat.search_query.push(ch);
                    self.invalidate_chat_search_results();
                }
                _ => {}
            }
            return;
        }

        let page = (usize::from(self.chat.viewport.area.height).saturating_sub(2)).max(4) as isize;
        match key.code {
            KeyCode::Char('/') if no_mods => {
                self.chat.search_open = true;
            }
            KeyCode::Char('r') if no_mods && !self.readonly_board => {
                self.start_reply_from_chat_view();
            }
            KeyCode::Char('i') if no_mods && !self.readonly_board => {
                self.set_flow_focus(FlowFocus::Composer);
            }
            KeyCode::Char('?') if no_mods => {
                self.show_help_toast();
            }
            KeyCode::Up => self.chat.viewport.scroll_by(-1),
            KeyCode::Down => self.chat.viewport.scroll_by(1),
            KeyCode::Char('k') if no_mods => self.chat.viewport.scroll_by(-1),
            KeyCode::Char('j') if no_mods => self.chat.viewport.scroll_by(1),
            KeyCode::PageUp => self.chat.viewport.scroll_by(-page),
            KeyCode::PageDown => self.chat.viewport.scroll_by(page),
            KeyCode::Home => self.chat.viewport.jump_to_top(),
            KeyCode::End => self.jump_chat_to_latest(),
            KeyCode::Enter => {
                if let Some(m_idx) = self.chat.viewport.visible_mermaid_index() {
                    self.open_mermaid_from_source(MermaidSource::Chat, m_idx);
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
                } else if self.reply_target.is_some() {
                    self.reply_target = None;
                    self.set_toast("Cleared reply reference", ToastLevel::Info);
                } else if !self.pop_chat_or_thread_return() {
                    self.set_flow_focus(FlowFocus::List);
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
        let draft_key = self.current_draft_target_key();
        let entry = self.composer.take_submission();
        let trimmed = entry.text().trim().to_owned();
        if trimmed.is_empty() {
            return;
        }
        if trimmed.starts_with('/') && !trimmed.starts_with("//") {
            if trimmed.contains('\n') || trimmed.contains('\r') {
                self.composer.restore_submission(entry);
                self.set_toast(
                    "Slash commands must be single-line (prefix with '//' to send literally)",
                    ToastLevel::Warning,
                );
                return;
            }
            match self.handle_composer_slash_command(&trimmed) {
                SlashOutcome::ExecutedClear => {
                    self.reset_slash_palette_cursor();
                }
                SlashOutcome::ExecutedKeepComposer => {
                    self.reset_slash_palette_cursor();
                }
                SlashOutcome::Rejected => {
                    self.composer.restore_submission(entry);
                }
            }
            return;
        }
        let target = flow::flow_composer_target(self);
        if let ComposerTarget::Unavailable { reason } = &target {
            self.composer.restore_submission(entry);
            self.set_toast(format!("Cannot send: {reason}"), ToastLevel::Warning);
            return;
        }
        if self.active_draft_target != draft_key || !self.direct_binding_visible(&draft_key) {
            self.composer.restore_submission(entry);
            self.set_toast(
                "Target changed or unavailable; refresh and reselect before sending",
                ToastLevel::Warning,
            );
            return;
        }
        if let ComposerTarget::ThreadFollowUp { thread_id, .. } = &target
            && let Some(rt) = self.reply_target.as_ref()
            && let Some(rt_tid) = rt
                .thread_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            && rt_tid != thread_id.as_str()
        {
            self.composer.restore_submission(entry);
            self.set_toast(
                "Reply target belongs to another thread — press Esc to clear quote",
                ToastLevel::Warning,
            );
            return;
        }
        let send_text = if let Some(rest) = trimmed.strip_prefix("//") {
            format!("/{rest}")
        } else {
            trimmed
        };
        self.composer.remember(entry.clone());
        let msg_id = random_hex::<16>().unwrap_or_else(|_| format!("msg-{}", now_ms()));
        let created_at = now_ms();
        let origin_mode = self.mode;
        let origin_all_chat = self.all_chat_selected;
        let origin_thread_id = self.selected_thread_id.clone();

        match target {
            ComposerTarget::Unavailable { .. } => unreachable!(),
            ComposerTarget::RouterNewThread => {
                let reply_target = self.reply_target.take();
                let reply_to = reply_target.as_ref().map(|rt| rt.message_id.clone());
                let effective_thread_id = reply_target.as_ref().and_then(|rt| rt.thread_id.clone());
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: "Router · New Thread".to_owned(),
                        draft_key,
                        sent_text: send_text.clone(),
                        draft_entry: Some(entry),
                        thread_id: effective_thread_id.clone(),
                        reply_to: reply_to.clone(),
                        reply_target: reply_target.clone(),
                        origin_mode,
                        origin_all_chat,
                        origin_thread_id,
                        created_at,
                    },
                );
                if self.all_chat_selected {
                    self.chat.anchor_seq = None;
                }
                self.pending_requests
                    .push_back(WorkerRequest::SubmitRouter {
                        message_id: msg_id,
                        text: send_text,
                        thread_id: effective_thread_id,
                        reply_to,
                    });
                self.set_toast(
                    if reply_target.is_some() {
                        "Sending reply…"
                    } else {
                        "Starting new Thread…"
                    },
                    ToastLevel::Info,
                );
            }
            ComposerTarget::ThreadFollowUp {
                thread_id, title, ..
            } => {
                let reply_target = self.reply_target.take();
                let reply_to = reply_target.as_ref().map(|rt| rt.message_id.clone());
                let effective_thread_id = thread_id;
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: format!("Thread · {}", single_line_preview(&title, 28)),
                        draft_key,
                        sent_text: send_text.clone(),
                        draft_entry: Some(entry),
                        thread_id: Some(effective_thread_id.clone()),
                        reply_to: reply_to.clone(),
                        reply_target,
                        origin_mode,
                        origin_all_chat,
                        origin_thread_id,
                        created_at,
                    },
                );
                self.pending_requests
                    .push_back(WorkerRequest::SubmitRouter {
                        message_id: msg_id,
                        text: send_text,
                        thread_id: Some(effective_thread_id),
                        reply_to,
                    });
                self.set_toast("Triggering next run on Thread…", ToastLevel::Info);
            }
            ComposerTarget::DirectWorker {
                assignment_id,
                session_id,
                worker_profile,
                thread_title,
            } => {
                let Some(target_id) = session_id else {
                    self.composer.restore_submission(entry);
                    self.set_toast("Worker session unavailable", ToastLevel::Warning);
                    return;
                };
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: format!("Worker · {thread_title} ({worker_profile})"),
                        draft_key,
                        sent_text: send_text.clone(),
                        draft_entry: Some(entry),
                        thread_id: origin_thread_id.clone(),
                        reply_to: None,
                        reply_target: None,
                        origin_mode,
                        origin_all_chat,
                        origin_thread_id,
                        created_at,
                    },
                );
                self.pending_requests.push_back(WorkerRequest::SendAgent {
                    target_kind: "worker".to_owned(),
                    target_id,
                    message_id: msg_id,
                    text: send_text,
                    thread_id: self.selected_thread_id.clone(),
                    expected_assignment_id: Some(assignment_id),
                });
                self.set_toast("Sending direct message to Worker…", ToastLevel::Info);
            }
            ComposerTarget::DirectHelper { session_id, member } => {
                self.in_flight_sends.insert(
                    msg_id.clone(),
                    InFlightSend {
                        target_label: format!("Helper · {member}"),
                        draft_key,
                        sent_text: send_text.clone(),
                        draft_entry: Some(entry),
                        thread_id: origin_thread_id.clone(),
                        reply_to: None,
                        reply_target: None,
                        origin_mode,
                        origin_all_chat,
                        origin_thread_id,
                        created_at,
                    },
                );
                self.pending_requests.push_back(WorkerRequest::SendAgent {
                    target_kind: "helper".to_owned(),
                    target_id: session_id,
                    message_id: msg_id,
                    text: send_text,
                    thread_id: self.selected_thread_id.clone(),
                    expected_assignment_id: None,
                });
                self.set_toast("Sending direct message to Helper…", ToastLevel::Info);
            }
        }
    }

    fn direct_binding_visible(&self, key: &DraftTargetKey) -> bool {
        let detail = self
            .matching_thread_detail()
            .filter(|d| self.selected_thread_id.as_ref() == Some(&d.thread.id));
        match key {
            DraftTargetKey::DirectWorker {
                assignment_id,
                session_id,
            } => detail
                .is_some_and(|d| worker_binding_visible(d, assignment_id, session_id.as_deref())),
            DraftTargetKey::DirectHelper(sid) => {
                !sid.trim().is_empty()
                    && detail.is_some_and(|d| {
                        d.helpers.iter().any(|h| {
                            h.session_id == *sid
                                && h.run_id
                                    .as_deref()
                                    .is_some_and(|run| !run.trim().is_empty())
                        })
                    })
            }
            _ => true,
        }
    }

    // Only an Execute owns a cancellable run. A live session on a task row may
    // already be running a different assignment or a Direct follow-up.
    fn running_sessions_on_thread(
        &self,
        detail: &ThreadWorkflowDetail,
    ) -> Vec<RunningSessionCandidate> {
        let mut out = Vec::new();
        for run in detail.runs.iter().rev() {
            for step in run.steps.iter().rev() {
                if step.stage == StepStage::Execute
                    && matches!(step.target_kind.as_str(), "worker" | "helper")
                    && let Some(sid) = step.target_ref.as_deref().map(str::trim)
                    && !sid.is_empty()
                    && (flow::is_step_running_now(self, detail, run, step)
                        || (step.status == "running"
                            && !self
                                .snapshot
                                .router_status
                                .session_overlays
                                .contains_key(sid)))
                {
                    let member = detail
                        .helpers
                        .iter()
                        .find(|h| {
                            step.target_kind == "helper"
                                && h.session_id == sid
                                && h.run_id == step.run_id
                        })
                        .map(|h| h.member.clone());
                    let label = match &member {
                        Some(m) => format!("helper {m}"),
                        None => step.target_kind.clone(),
                    };
                    out.push(RunningSessionCandidate {
                        target_kind: step.target_kind.clone(),
                        session_id: sid.to_owned(),
                        run_id: step.run_id.clone(),
                        expected_turn_id: step.run_turn_id.clone(),
                        label,
                        member,
                    });
                }
            }
        }
        out
    }

    fn cancel_run(
        &mut self,
        cand: &RunningSessionCandidate,
        reason: Option<String>,
    ) -> SlashOutcome {
        if !self.snapshot.router_status.connected {
            self.set_toast(
                "Router/Host offline — cannot verify or cancel running Host turn",
                ToastLevel::Warning,
            );
            return SlashOutcome::Rejected;
        }
        if cand.run_id.is_none() && cand.expected_turn_id.is_none() {
            self.set_toast(
                "Run identity unavailable; refresh before cancelling",
                ToastLevel::Warning,
            );
            return SlashOutcome::Rejected;
        }
        self.pending_requests
            .push_back(WorkerRequest::CancelTarget {
                target_kind: cand.target_kind.clone(),
                target_id: cand.session_id.clone(),
                expected_revision: None,
                run_id: cand.run_id.clone(),
                expected_turn_id: cand.expected_turn_id.clone(),
                reason,
            });
        self.set_toast(
            format!("Cancelling {} #{}…", cand.label, short_id(&cand.session_id)),
            ToastLevel::Info,
        );
        SlashOutcome::ExecutedClear
    }

    fn collect_thread_review_tasks(detail: &ThreadWorkflowDetail) -> Vec<(String, String, i64)> {
        let mut review_tasks: Vec<(String, String, i64)> = detail
            .tasks
            .iter()
            .filter(|t| t.status == "review")
            .map(|t| (t.id.clone(), t.title.clone(), t.revision))
            .collect();
        if let Some(dos) = detail.task_dossier.as_ref()
            && dos.task.status == "review"
            && !review_tasks.iter().any(|(id, _, _)| id == &dos.task.id)
        {
            review_tasks.push((
                dos.task.id.clone(),
                dos.task.title.clone(),
                dos.task.revision,
            ));
        }
        review_tasks
    }

    fn collect_thread_active_tasks(detail: &ThreadWorkflowDetail) -> Vec<(String, String, i64)> {
        let mut tasks: Vec<(String, String, i64)> = detail
            .tasks
            .iter()
            .filter(|t| !flow::is_task_terminal(&t.status))
            .map(|t| (t.id.clone(), t.title.clone(), t.revision))
            .collect();
        if let Some(dos) = detail.task_dossier.as_ref()
            && !flow::is_task_terminal(&dos.task.status)
            && !tasks.iter().any(|(id, _, _)| id == &dos.task.id)
        {
            tasks.push((
                dos.task.id.clone(),
                dos.task.title.clone(),
                dos.task.revision,
            ));
        }
        tasks
    }

    fn submit_thread_follow_up_text(
        &mut self,
        thread_id: String,
        thread_title: String,
        text: String,
    ) {
        let msg_id = random_hex::<16>().unwrap_or_else(|_| format!("msg-{}", now_ms()));
        let created_at = now_ms();
        let draft_key = DraftTargetKey::ThreadFollowUp(thread_id.clone());
        self.in_flight_sends.insert(
            msg_id.clone(),
            InFlightSend {
                target_label: format!("Thread · {}", single_line_preview(&thread_title, 28)),
                draft_key,
                sent_text: text.clone(),
                draft_entry: Some(Entry::new(escape_draft_if_leading_slash(&text))),
                thread_id: Some(thread_id.clone()),
                reply_to: None,
                reply_target: None,
                origin_mode: self.mode,
                origin_all_chat: self.all_chat_selected,
                origin_thread_id: self.selected_thread_id.clone(),
                created_at,
            },
        );
        self.pending_requests
            .push_back(WorkerRequest::SubmitRouter {
                message_id: msg_id,
                text,
                thread_id: Some(thread_id),
                reply_to: None,
            });
    }

    /// Executes a local Composer `/command` with strict H1 guards (explicit Thread
    /// selection required for Thread commands, single-line enforced by caller, extra
    /// args rejected on no-arg commands, and zero blind guessing on multi-target ops).
    fn handle_composer_slash_command(&mut self, raw: &str) -> SlashOutcome {
        let mut parts = raw.splitn(2, char::is_whitespace);
        let cmd_raw = parts.next().unwrap_or("");
        let cmd = cmd_raw.to_ascii_lowercase();
        let arg = parts.next().map(str::trim).unwrap_or("");

        let reject_extra_args = |app: &mut Self, name: &str| -> bool {
            if !arg.is_empty() {
                app.set_toast(
                    format!(
                        "Command '{name}' takes no arguments — use '{name}' or prefix with '//' to send literally"
                    ),
                    ToastLevel::Warning,
                );
                return true;
            }
            false
        };

        match cmd.as_str() {
            "/quit" | "/exit" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                self.should_quit = true;
                SlashOutcome::ExecutedClear
            }
            "/clear" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                self.composer.clear();
                self.set_toast("Cleared draft", ToastLevel::Info);
                SlashOutcome::ExecutedClear
            }
            "/help" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                self.show_help_toast();
                SlashOutcome::ExecutedClear
            }
            "/board" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                self.switch_mode(UiMode::Board);
                SlashOutcome::ExecutedClear
            }
            "/chat" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                self.select_all_chat(true);
                SlashOutcome::ExecutedClear
            }
            "/archived" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                self.toggle_include_archived();
                SlashOutcome::ExecutedClear
            }
            "/pin" | "/unpin" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                let pinned = cmd == "/pin";
                if let Some(t) = self.explicit_selected_thread_row().cloned() {
                    self.pending_requests.push_back(WorkerRequest::PinThread {
                        thread_id: t.id,
                        pinned,
                    });
                    self.set_toast(
                        if pinned {
                            "Pinning thread…"
                        } else {
                            "Unpinning thread…"
                        },
                        ToastLevel::Info,
                    );
                    SlashOutcome::ExecutedClear
                } else {
                    self.set_toast(
                        "Select a specific Thread first to pin/unpin",
                        ToastLevel::Warning,
                    );
                    SlashOutcome::Rejected
                }
            }
            "/promote" => {
                let Some(t) = self.explicit_selected_thread_row().cloned() else {
                    self.set_toast(
                        "Select a specific Ad-hoc Thread first to promote",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                if t.kind != ThreadKind::Adhoc {
                    self.set_toast("Thread is already a Project thread", ToastLevel::Warning);
                    return SlashOutcome::Rejected;
                }
                if arg.is_empty() {
                    self.set_toast("Usage: /promote <project_name>", ToastLevel::Warning);
                    return SlashOutcome::Rejected;
                }
                self.pending_requests
                    .push_back(WorkerRequest::PromoteThread {
                        thread_id: t.id,
                        scope: arg.to_owned(),
                    });
                self.set_toast("Promoting thread to project…", ToastLevel::Info);
                SlashOutcome::ExecutedClear
            }
            "/rename" => {
                let Some(t) = self.explicit_selected_thread_row().cloned() else {
                    self.set_toast(
                        "Select a specific Thread first to rename",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                if arg.is_empty() {
                    self.set_toast("Usage: /rename <title | --clear>", ToastLevel::Warning);
                    return SlashOutcome::Rejected;
                }
                if arg == "--clear" {
                    self.pending_requests
                        .push_back(WorkerRequest::RenameThread {
                            thread_id: t.id,
                            title: None,
                        });
                    self.set_toast("Restoring automatic thread title…", ToastLevel::Info);
                } else {
                    self.pending_requests
                        .push_back(WorkerRequest::RenameThread {
                            thread_id: t.id,
                            title: Some(arg.to_owned()),
                        });
                    self.set_toast("Renaming thread…", ToastLevel::Info);
                }
                SlashOutcome::ExecutedClear
            }
            "/archive" | "/unarchive" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                let archived = cmd == "/archive";
                if let Some(t) = self.explicit_selected_thread_row().cloned() {
                    self.pending_requests
                        .push_back(WorkerRequest::ArchiveThread {
                            thread_id: t.id,
                            archived,
                        });
                    self.set_toast(
                        if archived {
                            "Archiving thread… (use /archived to view)"
                        } else {
                            "Restoring archived thread…"
                        },
                        ToastLevel::Info,
                    );
                    SlashOutcome::ExecutedClear
                } else {
                    self.set_toast(
                        "Select a specific Thread first to archive/unarchive",
                        ToastLevel::Warning,
                    );
                    SlashOutcome::Rejected
                }
            }
            "/approve" => {
                let Some(detail) = self.explicit_selected_thread_detail_arc() else {
                    self.set_toast(
                        "Select a specific Thread first (cannot run /approve outside a Thread)",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                let review_tasks = Self::collect_thread_review_tasks(&detail);
                if arg.is_empty() {
                    match review_tasks.as_slice() {
                        [] => {
                            self.set_toast(
                                "No review task on current Thread to approve",
                                ToastLevel::Warning,
                            );
                            SlashOutcome::Rejected
                        }
                        [(task_id, _, rev)] => {
                            let Some(rid) = flow::resolve_exact_approvable_report_id_by_task_id(
                                &detail, task_id,
                            ) else {
                                self.set_toast(
                                    format!(
                                        "No approvable ready report for #{}",
                                        short_id(task_id)
                                    ),
                                    ToastLevel::Warning,
                                );
                                return SlashOutcome::Rejected;
                            };
                            self.pending_requests.push_back(WorkerRequest::ApproveTask {
                                task_id: task_id.clone(),
                                expected_revision: *rev,
                                report_id: Some(rid),
                            });
                            self.set_toast(
                                format!("Approving task #{}…", short_id(task_id)),
                                ToastLevel::Info,
                            );
                            SlashOutcome::ExecutedClear
                        }
                        _ => {
                            let ids: Vec<String> = review_tasks
                                .iter()
                                .map(|(id, _, _)| format!("#{}", short_id(id)))
                                .collect();
                            self.set_toast(
                                format!(
                                    "Multiple review tasks ({}) — run /approve #<id> or click [✓ Approve]",
                                    ids.join(", ")
                                ),
                                ToastLevel::Warning,
                            );
                            SlashOutcome::Rejected
                        }
                    }
                } else {
                    if arg.split_whitespace().count() > 1 {
                        self.set_toast(
                            "Usage: /approve [#<task_id>] (prefix with '//' to send literally)",
                            ToastLevel::Warning,
                        );
                        return SlashOutcome::Rejected;
                    }
                    let needle = arg.strip_prefix('#').unwrap_or(arg).trim();
                    if needle.is_empty() {
                        self.set_toast("Usage: /approve [#<task_id>]", ToastLevel::Warning);
                        return SlashOutcome::Rejected;
                    }
                    match match_task_by_needle(&review_tasks, needle) {
                        TaskMatch::Unique(task_id, _, rev) => {
                            let Some(rid) = flow::resolve_exact_approvable_report_id_by_task_id(
                                &detail, &task_id,
                            ) else {
                                self.set_toast(
                                    format!(
                                        "No approvable ready report for #{}",
                                        short_id(&task_id)
                                    ),
                                    ToastLevel::Warning,
                                );
                                return SlashOutcome::Rejected;
                            };
                            self.pending_requests.push_back(WorkerRequest::ApproveTask {
                                task_id: task_id.clone(),
                                expected_revision: rev,
                                report_id: Some(rid),
                            });
                            self.set_toast(
                                format!("Approving task #{}…", short_id(&task_id)),
                                ToastLevel::Info,
                            );
                            SlashOutcome::ExecutedClear
                        }
                        TaskMatch::None => {
                            self.set_toast(
                                format!("No review task matching '#{needle}' on current Thread"),
                                ToastLevel::Warning,
                            );
                            SlashOutcome::Rejected
                        }
                        TaskMatch::Ambiguous => {
                            self.set_toast(
                                format!(
                                    "Ambiguous task prefix '#{needle}' — specify more characters"
                                ),
                                ToastLevel::Warning,
                            );
                            SlashOutcome::Rejected
                        }
                    }
                }
            }
            "/rework" => {
                let Some(detail) = self.explicit_selected_thread_detail_arc() else {
                    self.set_toast(
                        "Select a specific Thread first (cannot run /rework outside a Thread)",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                let review_tasks = Self::collect_thread_review_tasks(&detail);
                if review_tasks.is_empty() {
                    self.set_toast(
                        "No review task on current Thread to rework",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                }
                let resolved: Result<(String, String, String), String> = if arg.is_empty() {
                    if review_tasks.len() == 1 {
                        let (id, title, _) = &review_tasks[0];
                        Ok((id.clone(), title.clone(), String::new()))
                    } else {
                        let ids: Vec<String> = review_tasks
                            .iter()
                            .map(|(id, _, _)| format!("#{}", short_id(id)))
                            .collect();
                        Err(format!(
                            "Multiple review tasks ({}) — run /rework #<id> [feedback]",
                            ids.join(", ")
                        ))
                    }
                } else {
                    let mut sp = arg.splitn(2, char::is_whitespace);
                    let first_tok = sp.next().unwrap_or("");
                    let rest = sp.next().map(str::trim).unwrap_or("");
                    let explicit_id = first_tok.starts_with('#');
                    let needle = first_tok.strip_prefix('#').unwrap_or(first_tok).trim();
                    if explicit_id || review_tasks.len() > 1 {
                        if needle.is_empty() {
                            Err("Usage: /rework [#<task_id>] [feedback]".to_owned())
                        } else {
                            match match_task_by_needle(&review_tasks, needle) {
                                TaskMatch::Unique(id, title, _) => Ok((id, title, rest.to_owned())),
                                TaskMatch::None => Err(format!(
                                    "No review task matching '#{needle}' on current Thread"
                                )),
                                TaskMatch::Ambiguous => Err(format!(
                                    "Ambiguous task prefix '#{needle}' — specify more characters"
                                )),
                            }
                        }
                    } else {
                        // Single review task & no leading `#`: check if first token matches ID, else entire arg is feedback.
                        let (id, title, _) = &review_tasks[0];
                        if needle.len() >= 4
                            && (id.eq_ignore_ascii_case(needle)
                                || id
                                    .to_ascii_lowercase()
                                    .starts_with(&needle.to_ascii_lowercase()))
                        {
                            Ok((id.clone(), title.clone(), rest.to_owned()))
                        } else {
                            Ok((id.clone(), title.clone(), arg.to_owned()))
                        }
                    }
                };
                match resolved {
                    Err(msg) => {
                        self.set_toast(msg, ToastLevel::Warning);
                        SlashOutcome::Rejected
                    }
                    Ok((task_id, title, feedback)) if feedback.is_empty() => {
                        self.inspector = None;
                        self.active_direct_agent = None;
                        self.sync_composer_draft_target();
                        self.set_flow_focus(FlowFocus::Composer);
                        self.set_composer_text(&format!(
                            "Rework #{} ({title}): ",
                            short_id(&task_id)
                        ));
                        self.set_toast(
                            format!("Drafting rework feedback for #{}", short_id(&task_id)),
                            ToastLevel::Info,
                        );
                        SlashOutcome::ExecutedKeepComposer
                    }
                    Ok((task_id, title, feedback)) => {
                        let clean_msg = format!(
                            "Please rework task #{} ({title}): {feedback}",
                            short_id(&task_id)
                        );
                        self.submit_thread_follow_up_text(
                            detail.thread.id.clone(),
                            detail.thread.title.clone(),
                            clean_msg,
                        );
                        self.set_toast(
                            format!("Requested rework for task #{}…", short_id(&task_id)),
                            ToastLevel::Info,
                        );
                        SlashOutcome::ExecutedClear
                    }
                }
            }
            "/cancel" => {
                let Some(detail) = self.explicit_selected_thread_detail_arc() else {
                    self.set_toast(
                        "Select a specific Thread first (cannot run /cancel outside a Thread)",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                let running_sessions = self.running_sessions_on_thread(&detail);
                let active_tasks = Self::collect_thread_active_tasks(&detail);

                if (arg.is_empty() || arg.eq_ignore_ascii_case("run"))
                    && let Some(insp) = self
                        .inspector
                        .as_ref()
                        .filter(|i| i.step.stage == StepStage::Execute)
                {
                    let Some(cand) = running_sessions.iter().find(|c| {
                        c.target_kind == insp.step.target_kind
                            && Some(&c.session_id) == insp.step.target_ref.as_ref()
                            && c.run_id == insp.step.run_id
                            && c.expected_turn_id == insp.step.run_turn_id
                    }) else {
                        self.set_toast(
                            "Inspected Execute is not running; refresh or specify a task ID",
                            ToastLevel::Warning,
                        );
                        return SlashOutcome::Rejected;
                    };
                    return self.cancel_run(cand, None);
                }

                if arg.is_empty() {
                    match running_sessions.as_slice() {
                        [] => match active_tasks.as_slice() {
                            [] => {
                                self.set_toast(
                                    "No running turn or active task on current Thread to cancel",
                                    ToastLevel::Warning,
                                );
                                SlashOutcome::Rejected
                            }
                            [(task_id, _, rev)] => {
                                self.pending_requests
                                    .push_back(WorkerRequest::CancelTarget {
                                        target_kind: "task".to_owned(),
                                        target_id: task_id.clone(),
                                        expected_revision: Some(*rev),
                                        run_id: None,
                                        expected_turn_id: None,
                                        reason: None,
                                    });
                                self.set_toast(
                                    format!("Cancelling task #{}…", short_id(task_id)),
                                    ToastLevel::Info,
                                );
                                SlashOutcome::ExecutedClear
                            }
                            _ => {
                                let ids: Vec<String> = active_tasks
                                    .iter()
                                    .map(|(id, _, _)| format!("#{}", short_id(id)))
                                    .collect();
                                self.set_toast(
                                    format!(
                                        "Multiple active tasks ({}) — run /cancel #<id> or /cancel run",
                                        ids.join(", ")
                                    ),
                                    ToastLevel::Warning,
                                );
                                SlashOutcome::Rejected
                            }
                        },
                        [cand] => self.cancel_run(cand, None),
                        many => {
                            self.set_toast(
                                format!(
                                    "Multiple running sessions ({}) — specify /cancel run <id> or /cancel #<task_id>",
                                    format_running_sessions(many)
                                ),
                                ToastLevel::Warning,
                            );
                            SlashOutcome::Rejected
                        }
                    }
                } else {
                    let mut sp = arg.splitn(2, char::is_whitespace);
                    let first_tok = sp.next().unwrap_or("");
                    let rest = sp.next().map(str::trim).filter(|s| !s.is_empty());
                    if first_tok.eq_ignore_ascii_case("run") {
                        if running_sessions.is_empty() {
                            self.set_toast(
                                "No running Worker or Helper session on current Thread",
                                ToastLevel::Warning,
                            );
                            return SlashOutcome::Rejected;
                        }
                        let (target_cand, run_reason) = if let Some(run_arg) = rest {
                            let mut rsp = run_arg.splitn(2, char::is_whitespace);
                            let target_tok = rsp.next().unwrap_or("");
                            let run_reason = rsp
                                .next()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned);
                            let needle = target_tok.strip_prefix('#').unwrap_or(target_tok).trim();
                            if needle.is_empty() {
                                self.set_toast(
                                    "Usage: /cancel run [<run_id | session_id | helper_member> [reason]]",
                                    ToastLevel::Warning,
                                );
                                return SlashOutcome::Rejected;
                            }
                            match match_running_session(&running_sessions, needle) {
                                RunningSessionMatch::Unique(cand) => (cand, run_reason),
                                RunningSessionMatch::None => {
                                    self.set_toast(
                                        format!(
                                            "No running session matching '{needle}' (active: {})",
                                            format_running_sessions(&running_sessions)
                                        ),
                                        ToastLevel::Warning,
                                    );
                                    return SlashOutcome::Rejected;
                                }
                                RunningSessionMatch::Ambiguous(hits) => {
                                    self.set_toast(
                                        format!(
                                            "Ambiguous session '{needle}' ({}) — specify a longer session ID prefix",
                                            format_running_sessions(&hits)
                                        ),
                                        ToastLevel::Warning,
                                    );
                                    return SlashOutcome::Rejected;
                                }
                            }
                        } else {
                            match running_sessions.as_slice() {
                                [cand] => (cand.clone(), None),
                                many => {
                                    self.set_toast(
                                        format!(
                                            "Multiple running sessions ({}) — specify /cancel run <id>",
                                            format_running_sessions(many)
                                        ),
                                        ToastLevel::Warning,
                                    );
                                    return SlashOutcome::Rejected;
                                }
                            }
                        };
                        self.cancel_run(&target_cand, run_reason)
                    } else {
                        let reason = rest.map(str::to_owned);
                        let needle = first_tok.strip_prefix('#').unwrap_or(first_tok).trim();
                        if needle.is_empty() {
                            self.set_toast(
                                "Usage: /cancel [#<task_id> [reason] | run [id]]",
                                ToastLevel::Warning,
                            );
                            return SlashOutcome::Rejected;
                        }
                        match match_task_by_needle(&active_tasks, needle) {
                            TaskMatch::Unique(task_id, _, rev) => {
                                self.pending_requests
                                    .push_back(WorkerRequest::CancelTarget {
                                        target_kind: "task".to_owned(),
                                        target_id: task_id.clone(),
                                        expected_revision: Some(rev),
                                        run_id: None,
                                        expected_turn_id: None,
                                        reason,
                                    });
                                self.set_toast(
                                    format!("Cancelling task #{}…", short_id(&task_id)),
                                    ToastLevel::Info,
                                );
                                SlashOutcome::ExecutedClear
                            }
                            TaskMatch::None => {
                                self.set_toast(
                                    format!(
                                        "No active task matching '#{needle}' on current Thread"
                                    ),
                                    ToastLevel::Warning,
                                );
                                SlashOutcome::Rejected
                            }
                            TaskMatch::Ambiguous => {
                                self.set_toast(
                                    format!(
                                        "Ambiguous task prefix '#{needle}' — specify more characters"
                                    ),
                                    ToastLevel::Warning,
                                );
                                SlashOutcome::Rejected
                            }
                        }
                    }
                }
            }
            "/dismiss" => {
                let Some(detail) = self.explicit_selected_thread_detail_arc() else {
                    self.set_toast(
                        "Select a specific Thread first (cannot run /dismiss outside a Thread)",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                let unknown_helpers: Vec<&crate::store::HelperFlowRow> = detail
                    .helpers
                    .iter()
                    .filter(|h| h.state == "unknown")
                    .collect();
                if unknown_helpers.is_empty() {
                    self.set_toast(
                        "No unknown Helper alert on current Thread to dismiss",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                }
                if arg.is_empty() {
                    if unknown_helpers.len() == 1 {
                        let sid = unknown_helpers[0].session_id.clone();
                        self.pending_requests
                            .push_back(WorkerRequest::DismissHelper { session_id: sid });
                        self.set_toast("Dismissing Helper alert…", ToastLevel::Info);
                        SlashOutcome::ExecutedClear
                    } else {
                        let labels: Vec<String> = unknown_helpers
                            .iter()
                            .map(|h| format!("{} (#{})", h.member, short_id(&h.session_id)))
                            .collect();
                        self.set_toast(
                            format!(
                                "Multiple unknown Helpers ({}) — run /dismiss <helper>",
                                labels.join(", ")
                            ),
                            ToastLevel::Warning,
                        );
                        SlashOutcome::Rejected
                    }
                } else {
                    if arg.split_whitespace().count() > 1 {
                        self.set_toast("Usage: /dismiss [<helper>]", ToastLevel::Warning);
                        return SlashOutcome::Rejected;
                    }
                    let needle = arg.strip_prefix('#').unwrap_or(arg).trim();
                    if needle.is_empty() {
                        self.set_toast(
                            "Usage: /dismiss [<helper_member | #session_id>]",
                            ToastLevel::Warning,
                        );
                        return SlashOutcome::Rejected;
                    }
                    let needle_low = needle.to_ascii_lowercase();
                    let format_helpers = |helpers: &[&crate::store::HelperFlowRow]| -> String {
                        helpers
                            .iter()
                            .map(|h| format!("{} (#{})", h.member, short_id(&h.session_id)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    // Priority 1: Exact full `session_id` match.
                    let exact_sid: Vec<&crate::store::HelperFlowRow> = unknown_helpers
                        .iter()
                        .copied()
                        .filter(|h| h.session_id.eq_ignore_ascii_case(needle))
                        .collect();
                    let matched = if exact_sid.len() == 1 {
                        Some(exact_sid[0].session_id.clone())
                    } else {
                        // Priority 2: Exact `member` match (ONLY when uniquely identifying 1 session).
                        let exact_member: Vec<&crate::store::HelperFlowRow> = unknown_helpers
                            .iter()
                            .copied()
                            .filter(|h| h.member.eq_ignore_ascii_case(needle))
                            .collect();
                        match exact_member.len() {
                            1 => Some(exact_member[0].session_id.clone()),
                            n if n > 1 => {
                                self.set_toast(
                                    format!(
                                        "Multiple unknown Helpers named '{needle}' ({}) — specify /dismiss #<session_id>",
                                        format_helpers(&exact_member)
                                    ),
                                    ToastLevel::Warning,
                                );
                                return SlashOutcome::Rejected;
                            }
                            _ => {
                                // Priority 3: Unique `session_id` prefix match (or unique `member` prefix match).
                                let sid_hits: Vec<&crate::store::HelperFlowRow> = unknown_helpers
                                    .iter()
                                    .copied()
                                    .filter(|h| {
                                        h.session_id.to_ascii_lowercase().starts_with(&needle_low)
                                    })
                                    .collect();
                                let prefix_hits = if !sid_hits.is_empty() {
                                    sid_hits
                                } else {
                                    unknown_helpers
                                        .iter()
                                        .copied()
                                        .filter(|h| {
                                            h.member.to_ascii_lowercase().starts_with(&needle_low)
                                        })
                                        .collect()
                                };
                                match prefix_hits.len() {
                                    1 => Some(prefix_hits[0].session_id.clone()),
                                    0 => {
                                        self.set_toast(
                                            format!(
                                                "No unknown Helper matching '{needle}' on current Thread"
                                            ),
                                            ToastLevel::Warning,
                                        );
                                        return SlashOutcome::Rejected;
                                    }
                                    _ => {
                                        self.set_toast(
                                            format!(
                                                "Ambiguous Helper '{needle}' ({}) — specify a longer session ID prefix",
                                                format_helpers(&prefix_hits)
                                            ),
                                            ToastLevel::Warning,
                                        );
                                        return SlashOutcome::Rejected;
                                    }
                                }
                            }
                        }
                    };
                    if let Some(sid) = matched {
                        self.pending_requests
                            .push_back(WorkerRequest::DismissHelper { session_id: sid });
                        self.set_toast("Dismissing Helper alert…", ToastLevel::Info);
                        SlashOutcome::ExecutedClear
                    } else {
                        SlashOutcome::Rejected
                    }
                }
            }
            "/memory" => {
                let Some(detail) = self.explicit_selected_thread_detail_arc() else {
                    self.set_toast(
                        "Select a specific Thread first (cannot run /memory outside a Thread)",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                if arg.is_empty() {
                    if detail.memories.is_empty() {
                        self.set_toast(
                            "No active project memories on current Thread",
                            ToastLevel::Warning,
                        );
                        return SlashOutcome::Rejected;
                    }
                    let tid = detail.thread.id.clone();
                    let cur = self
                        .memory_expanded_override
                        .get(&tid)
                        .copied()
                        .unwrap_or(false);
                    let next = !cur;
                    self.memory_expanded_override.insert(tid, next);
                    self.bump_results_fold_rev();
                    if next {
                        self.results_doc.scroll_top = 0;
                        self.results_doc.following = false;
                    }
                    SlashOutcome::ExecutedClear
                } else {
                    let tokens: Vec<&str> = arg.split_whitespace().collect();
                    if tokens.len() != 2 || !tokens[0].eq_ignore_ascii_case("forget") {
                        self.set_toast("Usage: /memory [forget <key>]", ToastLevel::Warning);
                        return SlashOutcome::Rejected;
                    }
                    let key = tokens[1];
                    let Some(mem) = detail.memories.iter().find(|m| m.key == key) else {
                        self.set_toast(
                            format!("No active memory matching key '{key}' on current Thread"),
                            ToastLevel::Warning,
                        );
                        return SlashOutcome::Rejected;
                    };
                    self.pending_requests
                        .push_back(WorkerRequest::ForgetMemory {
                            scope: mem.scope.clone(),
                            key: mem.key.clone(),
                            expected_revision: Some(mem.revision),
                        });
                    self.set_toast(
                        format!("Forgetting memory {}/{}…", mem.scope, mem.key),
                        ToastLevel::Info,
                    );
                    SlashOutcome::ExecutedClear
                }
            }
            "/tasks" => {
                if reject_extra_args(self, &cmd) {
                    return SlashOutcome::Rejected;
                }
                let Some(detail) = self.explicit_selected_thread_detail_arc() else {
                    self.set_toast(
                        "Select a specific Thread first (cannot run /tasks outside a Thread)",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                };
                if detail.tasks.is_empty() && detail.task_dossier.is_none() {
                    self.set_toast("No tasks on current Thread", ToastLevel::Warning);
                    return SlashOutcome::Rejected;
                }
                let tid = detail.thread.id.clone();
                let cur = self.tasks_drawer_open.get(&tid).copied().unwrap_or(false);
                let next = !cur;
                self.tasks_drawer_open.insert(tid, next);
                if next {
                    self.drawer_doc.scroll_top = 0;
                }
                SlashOutcome::ExecutedClear
            }
            "/process" => {
                if self.explicit_selected_thread_row().is_none() {
                    self.set_toast(
                        "Select a specific Thread first to adjust the PROCESS pane",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                }
                match arg.to_ascii_lowercase().as_str() {
                    "" | "toggle" => {
                        self.toggle_process_pane_collapse();
                        SlashOutcome::ExecutedClear
                    }
                    "full" | "expand" => {
                        self.toggle_process_pane_expand();
                        SlashOutcome::ExecutedClear
                    }
                    "collapse" | "hide" => {
                        self.process_pane_mode = ProcessPaneMode::Collapsed;
                        self.effective_process_mode = ProcessPaneMode::Collapsed;
                        if self.flow_focus == FlowFocus::Process {
                            self.flow_focus = FlowFocus::Results;
                        }
                        self.clear_process_doc_cache();
                        SlashOutcome::ExecutedClear
                    }
                    "split" => {
                        self.process_pane_mode = ProcessPaneMode::Split;
                        self.effective_process_mode = ProcessPaneMode::Split;
                        SlashOutcome::ExecutedClear
                    }
                    _ => {
                        self.set_toast("Usage: /process [toggle|full]", ToastLevel::Warning);
                        SlashOutcome::Rejected
                    }
                }
            }
            "/rotate-session" => {
                let target = arg.trim().trim_start_matches('#');
                if target.is_empty() || target.split_whitespace().count() > 1 {
                    self.set_toast(
                        "Usage: /rotate-session <worker_id|session_id|router>",
                        ToastLevel::Warning,
                    );
                    return SlashOutcome::Rejected;
                }
                if target.eq_ignore_ascii_case("router") {
                    self.pending_requests
                        .push_back(WorkerRequest::RotateSession {
                            target_kind: "router".to_owned(),
                            target_id: String::new(),
                            expected_session_id: self.snapshot.router_status.router_session.clone(),
                        });
                    self.set_toast("Checking Router session rotation…", ToastLevel::Info);
                } else {
                    let Some(session_id) = self
                        .worker_session_for_rotation(target)
                        .filter(|s| !s.trim().is_empty())
                    else {
                        self.set_toast("Worker binding unavailable; refresh and select a visible Worker session", ToastLevel::Warning);
                        return SlashOutcome::Rejected;
                    };
                    self.pending_requests
                        .push_back(WorkerRequest::RotateSession {
                            target_kind: "worker".to_owned(),
                            target_id: target.to_owned(),
                            expected_session_id: Some(session_id),
                        });
                    self.set_toast(
                        format!("Rotating Worker session #{}…", short_id(target)),
                        ToastLevel::Info,
                    );
                }
                SlashOutcome::ExecutedClear
            }
            _ => {
                self.set_toast(
                    format!(
                        "Unknown command '{cmd_raw}' — use /help or start with '//' to send literally"
                    ),
                    ToastLevel::Warning,
                );
                SlashOutcome::Rejected
            }
        }
    }

    fn worker_session_for_rotation(&self, target: &str) -> Option<String> {
        if let Some(detail) = self.matching_thread_detail() {
            if let Some(worker) = detail
                .task_dossier
                .as_ref()
                .and_then(|d| d.assignment.as_ref())
                && (worker.id == target
                    || worker.worker_session_id.as_deref() == Some(target)
                    || worker.session_id.as_deref() == Some(target))
            {
                return worker.session_id.clone();
            }
            if let Some(task) = detail.tasks.iter().find(|t| {
                t.assignment_id.as_deref() == Some(target)
                    || t.session_id.as_deref() == Some(target)
            }) {
                return task.session_id.clone();
            }
        }
        self.snapshot
            .router_status
            .worker_config_drifts
            .iter()
            .find(|w| w.rotatable && (w.assignment_id == target || w.session_id == target))
            .map(|w| w.session_id.clone())
            .or_else(|| {
                self.snapshot
                    .threads
                    .iter()
                    .find(|t| {
                        t.primary_worker_id.as_deref() == Some(target)
                            || t.primary_worker_session_id.as_deref() == Some(target)
                    })?
                    .primary_worker_session_id
                    .clone()
            })
    }

    fn clear_all_selections(&mut self) {
        self.drawer_doc.clear_selection();
        self.results_doc.clear_selection();
        self.process_doc.clear_selection();
        self.chat.viewport.clear_selection();
        self.board.left_doc.clear_selection();
        self.board.right_doc.clear_selection();
        self.composer.clear_selection();
    }

    fn surface_at(&self, col: u16, row: u16) -> PressSurface {
        let pos = (col, row).into();
        match self.mode {
            UiMode::Threads => {
                if self.is_slash_palette_open() && self.slash_palette_area.contains(pos) {
                    return PressSurface::None;
                }
                if self.all_chat_selected && self.chat.viewport.area.contains(pos) {
                    PressSurface::Chat
                } else if !self.all_chat_selected && self.drawer_doc.area.contains(pos) {
                    PressSurface::HeaderDrawer
                } else if !self.all_chat_selected && self.results_doc.area.contains(pos) {
                    PressSurface::ThreadResults
                } else if !self.all_chat_selected && self.process_doc.area.contains(pos) {
                    PressSurface::ThreadProcess
                } else {
                    PressSurface::None
                }
            }
            UiMode::Board => {
                if self.board.left_doc.area.contains(pos) {
                    PressSurface::BoardLeft
                } else if self.board.right_doc.area.contains(pos) {
                    PressSurface::BoardRight
                } else {
                    PressSurface::None
                }
            }
        }
    }

    fn click_pane_at(&self, col: u16, row: u16) -> ClickPane {
        let pos = (col, row).into();
        if !self.composer_area.is_empty() && self.composer_area.contains(pos) {
            return ClickPane::Composer;
        }
        match self.mode {
            UiMode::Threads => {
                if self.list_area.contains(pos) {
                    ClickPane::List
                } else if self.all_chat_selected && self.chat.viewport.area.contains(pos) {
                    ClickPane::Chat
                } else if !self.all_chat_selected
                    && (self.drawer_doc.area.contains(pos) || self.results_doc.area.contains(pos))
                {
                    ClickPane::ThreadResults
                } else if !self.all_chat_selected && self.process_doc.area.contains(pos) {
                    ClickPane::ThreadProcess
                } else {
                    ClickPane::Other
                }
            }
            UiMode::Board => {
                if self.board.left_doc.area.contains(pos) {
                    ClickPane::BoardLeft
                } else if self.board.right_doc.area.contains(pos) {
                    ClickPane::BoardRight
                } else {
                    ClickPane::Other
                }
            }
        }
    }

    fn viewport_for_surface_mut(&mut self, surface: PressSurface) -> Option<&mut DocViewport> {
        match surface {
            PressSurface::HeaderDrawer => Some(&mut self.drawer_doc),
            PressSurface::ThreadResults => Some(&mut self.results_doc),
            PressSurface::ThreadProcess => Some(&mut self.process_doc),
            PressSurface::Chat => Some(&mut self.chat.viewport),
            PressSurface::BoardLeft => Some(&mut self.board.left_doc),
            PressSurface::BoardRight => Some(&mut self.board.right_doc),
            PressSurface::Composer | PressSurface::None => None,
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

        let cell = (mouse.column, mouse.row);
        let pos = cell.into();
        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                self.composer_dragging = false;
                self.mouse_press = None;
                self.list_scrollbar_grab = None;
                self.drawer_doc.dragging_scrollbar = None;
                self.results_doc.dragging_scrollbar = None;
                self.process_doc.dragging_scrollbar = None;
                self.chat.viewport.dragging_scrollbar = None;
                self.board.left_doc.dragging_scrollbar = None;
                self.board.right_doc.dragging_scrollbar = None;
                self.clear_all_selections();

                // 0. Slash autocomplete popup is modal over underlying viewports/scrollbars:
                //    consume any click inside `slash_palette_area` so header/border clicks
                //    can NEVER fall through to underlying Approve/Cancel/Rework buttons.
                if self.mode == UiMode::Threads
                    && self.is_slash_palette_open()
                    && self.slash_palette_area.contains(pos)
                {
                    let palette_hit = match self.hits.hit(mouse.column, mouse.row) {
                        Some(HitTarget::SlashPaletteItem(idx)) => {
                            Some(HitTarget::SlashPaletteItem(idx))
                        }
                        _ => Some(HitTarget::SlashPaletteMask),
                    };
                    self.mouse_press = Some(MousePressState {
                        down_col: mouse.column,
                        down_row: mouse.row,
                        hit: palette_hit,
                        surface: PressSurface::None,
                        dragged: false,
                    });
                    return;
                }

                // 1. Check scrollbars first (left Threads list, right detail/chat, Board detail).
                if self.mode == UiMode::Threads && self.handle_list_scrollbar_pointer(cell, None) {
                    return;
                }
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && let Some(geom) = self.drawer_doc.scrollbar
                    && let Some((start, len)) = geom.hit_thumb(cell)
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.drawer_doc.dragging_scrollbar = Some(grab);
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.drawer_doc.scroll_top = top;
                        self.drawer_doc.following = false;
                    }
                    return;
                }
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && let Some(geom) = self.results_doc.scrollbar
                    && let Some((start, len)) = geom.hit_thumb(cell)
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.results_doc.dragging_scrollbar = Some(grab);
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.results_doc.scroll_top = top;
                        self.results_doc.following =
                            self.results_doc.allow_follow && top >= self.results_doc.max_scroll();
                    }
                    return;
                }
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && let Some(geom) = self.process_doc.scrollbar
                    && let Some((start, len)) = geom.hit_thumb(cell)
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.process_doc.dragging_scrollbar = Some(grab);
                    self.cancel_process_auto_scroll();
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.process_doc.scroll_top = top;
                        self.process_doc.following =
                            self.process_doc.allow_follow && top >= self.process_doc.max_scroll();
                        self.sync_node_cursor_to_viewport();
                    }
                    return;
                }
                if self.mode == UiMode::Threads
                    && self.all_chat_selected
                    && let Some(geom) = self.chat.viewport.scrollbar
                    && let Some((start, len)) = geom.hit_thumb(cell)
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.chat.viewport.dragging_scrollbar = Some(grab);
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.chat.viewport.scroll_top = top;
                        self.chat.viewport.following = self.chat.viewport.allow_follow
                            && top >= self.chat.viewport.max_scroll();
                    }
                    return;
                }
                if self.mode == UiMode::Board
                    && let Some(geom) = self.board.left_doc.scrollbar
                    && let Some((start, len)) = geom.hit_thumb(cell)
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.board.left_doc.dragging_scrollbar = Some(grab);
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.board.left_doc.scroll_top = top;
                        self.board.left_doc.following = false;
                    }
                    return;
                }
                if self.mode == UiMode::Board
                    && let Some(geom) = self.board.right_doc.scrollbar
                    && let Some((start, len)) = geom.hit_thumb(cell)
                {
                    let grab = geom.grab_offset(mouse.row, start, len);
                    self.board.right_doc.dragging_scrollbar = Some(grab);
                    if let Some(top) = geom.drag_top(mouse.row, grab) {
                        self.board.right_doc.scroll_top = top;
                        self.board.right_doc.following = false;
                    }
                    return;
                }

                // 2. Composer click/drag starts immediately so cursor & drag highlight respond.
                let hit = self.hits.hit(mouse.column, mouse.row);
                if matches!(hit, Some(HitTarget::ComposerArea)) && !self.readonly_board {
                    if self.mode == UiMode::Threads {
                        self.set_flow_focus(FlowFocus::Composer);
                    }
                    if !self.composer_area.is_empty() {
                        let at = composer::hit_test_rect(
                            &self.composer,
                            self.composer_area,
                            mouse.column,
                            mouse.row,
                        );
                        self.composer.place_cursor(at, false);
                        self.composer_dragging = true;
                        self.mouse_press = Some(MousePressState {
                            down_col: mouse.column,
                            down_row: mouse.row,
                            hit,
                            surface: PressSurface::Composer,
                            dragged: false,
                        });
                    }
                    return;
                }

                // 3. Record press gesture for clean click-vs-drag disambiguation on release.
                let surface = self.surface_at(mouse.column, mouse.row);
                match surface {
                    PressSurface::HeaderDrawer
                    | PressSurface::ThreadResults
                    | PressSurface::Chat => {
                        self.set_flow_focus(FlowFocus::Results);
                    }
                    PressSurface::ThreadProcess => {
                        self.set_flow_focus(FlowFocus::Process);
                    }
                    PressSurface::BoardLeft | PressSurface::BoardRight => {
                        self.board.focus = BoardFocus::Detail;
                    }
                    PressSurface::Composer | PressSurface::None => {}
                }
                self.mouse_press = Some(MousePressState {
                    down_col: mouse.column,
                    down_row: mouse.row,
                    hit,
                    surface,
                    dragged: false,
                });
            }
            MouseEventKind::Drag(MouseButton::Left) => {
                if self.mode == UiMode::Threads
                    && self.is_slash_palette_open()
                    && (self.slash_palette_area.contains(pos)
                        || matches!(
                            self.mouse_press.as_ref().and_then(|p| p.hit.as_ref()),
                            Some(HitTarget::SlashPaletteMask | HitTarget::SlashPaletteItem(_))
                        ))
                {
                    if let Some(press) = self.mouse_press.as_mut()
                        && (mouse.column, mouse.row) != (press.down_col, press.down_row)
                    {
                        press.dragged = true;
                    }
                    return;
                }
                if let Some(grab) = self.list_scrollbar_grab {
                    self.handle_list_scrollbar_pointer(cell, Some(grab));
                    return;
                }
                if self.composer_dragging && !self.composer_area.is_empty() {
                    if let Some(press) = self.mouse_press.as_mut()
                        && (mouse.column, mouse.row) != (press.down_col, press.down_row)
                    {
                        press.dragged = true;
                    }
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
                    if self.all_chat_selected
                        && let (Some(grab), Some(geom)) = (
                            self.chat.viewport.dragging_scrollbar,
                            self.chat.viewport.scrollbar,
                        )
                    {
                        if let Some(top) = geom.drag_top(mouse.row, grab) {
                            self.chat.viewport.scroll_top = top;
                            self.chat.viewport.following = self.chat.viewport.allow_follow
                                && top >= self.chat.viewport.max_scroll();
                        }
                        return;
                    }
                    if !self.all_chat_selected
                        && let (Some(grab), Some(geom)) = (
                            self.drawer_doc.dragging_scrollbar,
                            self.drawer_doc.scrollbar,
                        )
                    {
                        if let Some(top) = geom.drag_top(mouse.row, grab) {
                            self.drawer_doc.scroll_top = top;
                            self.drawer_doc.following = false;
                        }
                        return;
                    }
                    if !self.all_chat_selected
                        && let (Some(grab), Some(geom)) = (
                            self.results_doc.dragging_scrollbar,
                            self.results_doc.scrollbar,
                        )
                    {
                        if let Some(top) = geom.drag_top(mouse.row, grab) {
                            self.results_doc.scroll_top = top;
                            self.results_doc.following = self.results_doc.allow_follow
                                && top >= self.results_doc.max_scroll();
                        }
                        return;
                    }
                    if !self.all_chat_selected
                        && let (Some(grab), Some(geom)) = (
                            self.process_doc.dragging_scrollbar,
                            self.process_doc.scrollbar,
                        )
                    {
                        self.cancel_process_auto_scroll();
                        if let Some(top) = geom.drag_top(mouse.row, grab) {
                            self.process_doc.scroll_top = top;
                            self.process_doc.following = self.process_doc.allow_follow
                                && top >= self.process_doc.max_scroll();
                            self.sync_node_cursor_to_viewport();
                        }
                        return;
                    }
                } else if self.mode == UiMode::Board {
                    if let (Some(grab), Some(geom)) = (
                        self.board.left_doc.dragging_scrollbar,
                        self.board.left_doc.scrollbar,
                    ) {
                        if let Some(top) = geom.drag_top(mouse.row, grab) {
                            self.board.left_doc.scroll_top = top;
                            self.board.left_doc.following = false;
                        }
                        return;
                    }
                    if let (Some(grab), Some(geom)) = (
                        self.board.right_doc.dragging_scrollbar,
                        self.board.right_doc.scrollbar,
                    ) {
                        if let Some(top) = geom.drag_top(mouse.row, grab) {
                            self.board.right_doc.scroll_top = top;
                            self.board.right_doc.following = false;
                        }
                        return;
                    }
                }

                // Transition any press inside a scrollable document surface into text drag selection
                // once pointer moves >= 1 col/row (even if the press began on a clickable row/header).
                let drag_action = if let Some(press) = self.mouse_press.as_mut()
                    && !matches!(press.surface, PressSurface::None | PressSurface::Composer)
                {
                    let moved = (mouse.column, mouse.row) != (press.down_col, press.down_row);
                    if moved && !press.dragged {
                        press.dragged = true;
                        Some((press.surface, Some((press.down_col, press.down_row))))
                    } else if press.dragged {
                        Some((press.surface, None))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((surf, start_anchor)) = drag_action
                    && let Some(vp) = self.viewport_for_surface_mut(surf)
                {
                    if let Some((dc, dr)) = start_anchor {
                        vp.start_selection(dc, dr);
                    }
                    vp.update_selection(mouse.column, mouse.row);
                }
            }
            MouseEventKind::Up(MouseButton::Left) => {
                let was_composer_drag = self.composer_dragging;
                self.composer_dragging = false;
                self.list_scrollbar_grab = None;
                self.drawer_doc.dragging_scrollbar = None;
                self.results_doc.dragging_scrollbar = None;
                self.process_doc.dragging_scrollbar = None;
                self.chat.viewport.dragging_scrollbar = None;
                self.board.left_doc.dragging_scrollbar = None;
                self.board.right_doc.dragging_scrollbar = None;

                let press = self.mouse_press.take();
                if was_composer_drag {
                    if !self.composer_area.is_empty()
                        && press.as_ref().is_some_and(|p| {
                            p.dragged || (mouse.column, mouse.row) != (p.down_col, p.down_row)
                        })
                    {
                        let at = composer::hit_test_rect(
                            &self.composer,
                            self.composer_area,
                            mouse.column,
                            mouse.row,
                        );
                        self.composer.place_cursor(at, true);
                    }
                    if self.composer.selected_text().is_some() {
                        self.copy_active_selection();
                    }
                    return;
                }

                let Some(mut press) = press else {
                    return;
                };
                if matches!(
                    press.hit,
                    Some(HitTarget::SlashPaletteMask | HitTarget::SlashPaletteItem(_))
                ) || (self.mode == UiMode::Threads
                    && self.is_slash_palette_open()
                    && self.slash_palette_area.contains(pos))
                {
                    self.clear_all_selections();
                    if !press.dragged
                        && let Some(HitTarget::SlashPaletteItem(idx)) = press.hit
                        && self.hits.hit(mouse.column, mouse.row)
                            == Some(HitTarget::SlashPaletteItem(idx))
                    {
                        self.activate_slash_palette_index(idx);
                    }
                    return;
                }
                let moved = (mouse.column, mouse.row) != (press.down_col, press.down_row);
                let manhattan =
                    mouse.column.abs_diff(press.down_col) + mouse.row.abs_diff(press.down_row);
                let up_hit = self.hits.hit(mouse.column, mouse.row);
                let masked_by_palette = (self.mode == UiMode::Threads
                    && self.is_slash_palette_open()
                    && self.slash_palette_area.contains(pos))
                    || matches!(
                        up_hit,
                        Some(HitTarget::SlashPaletteMask | HitTarget::SlashPaletteItem(_))
                    );
                let same_pane = self.click_pane_at(press.down_col, press.down_row)
                    == self.click_pane_at(mouse.column, mouse.row);
                let readonly_drift_click = !press.dragged
                    && manhattan <= 1
                    && same_pane
                    && !masked_by_palette
                    && press.hit.as_ref().is_some_and(is_readonly_click_hit);

                if !matches!(press.surface, PressSurface::None | PressSurface::Composer)
                    && (press.dragged || (moved && !readonly_drift_click))
                {
                    if !press.dragged {
                        press.dragged = true;
                        let (dc, dr, surf) = (press.down_col, press.down_row, press.surface);
                        if let Some(vp) = self.viewport_for_surface_mut(surf) {
                            vp.start_selection(dc, dr);
                        }
                    }
                    if let Some(vp) = self.viewport_for_surface_mut(press.surface) {
                        vp.update_selection(mouse.column, mouse.row);
                    }
                    let has_sel = self
                        .viewport_for_surface_mut(press.surface)
                        .is_some_and(|vp| vp.has_selection());
                    if has_sel {
                        self.copy_active_selection();
                    } else {
                        self.clear_all_selections();
                    }
                    return;
                }

                // Pure click (no drag): clear any stale selection and fire hit action.
                // Read-only expand/navigation actions tolerate <=1-cell redraw drift inside
                // the same pane when unmasked; write actions strictly require exact up == down.
                self.clear_all_selections();
                if let Some(down_hit) = press.hit
                    && (up_hit.as_ref() == Some(&down_hit) || readonly_drift_click)
                {
                    self.handle_hit_click(down_hit, mouse.column, mouse.row);
                }
            }
            MouseEventKind::ScrollUp => {
                let alt = mouse.modifiers.contains(KeyModifiers::ALT);
                self.handle_mouse_scroll(-1, mouse.column, mouse.row, alt);
            }
            MouseEventKind::ScrollDown => {
                let alt = mouse.modifiers.contains(KeyModifiers::ALT);
                self.handle_mouse_scroll(1, mouse.column, mouse.row, alt);
            }
            _ => {}
        }
    }

    /// Strict region-scoped mouse wheel dispatch aligned with `minicore-tui`:
    /// NEVER changes the selected Thread or Composer target on wheel!
    fn handle_mouse_scroll(&mut self, dir: isize, col: u16, row: u16, alt: bool) {
        let pos = (col, row).into();
        let list_step = if alt { 5 } else { 1 } * dir;
        let doc_step = if alt { 9 } else { 3 } * dir;

        match self.mode {
            UiMode::Threads => {
                if self.is_slash_palette_open() && self.slash_palette_area.contains(pos) {
                    let len = self.slash_palette_matches().len();
                    if len > 0 {
                        let cur = self.slash_palette_selected.min(len - 1);
                        self.slash_palette_selected =
                            (cur as isize + dir).clamp(0, len as isize - 1) as usize;
                    }
                } else if self.all_chat_selected
                    && self.chat.search_open
                    && self.chat.search_dropdown_area.contains(pos)
                {
                    let visible = usize::from(self.chat.search_dropdown_area.height).max(1);
                    let max_first = self.chat.search_hits.len().saturating_sub(visible);
                    self.chat.search_scroll = self
                        .chat
                        .search_scroll
                        .saturating_add_signed(list_step)
                        .min(max_first);
                    self.chat.search_free_scroll = true;
                } else if self.list_area.contains(pos) {
                    self.scroll_threads_list_by(list_step);
                } else if self.right_pane_area.contains(pos) {
                    if self.all_chat_selected {
                        if !self.chat.viewport.area.is_empty() {
                            self.chat.viewport.scroll_by(doc_step);
                        }
                    } else if !self.drawer_doc.area.is_empty() && self.drawer_doc.area.contains(pos)
                    {
                        self.drawer_doc.scroll_by(doc_step);
                    } else if self.results_doc.area.contains(pos) {
                        self.results_doc.scroll_by(doc_step);
                    } else if self.process_doc.area.contains(pos) {
                        self.cancel_process_auto_scroll();
                        self.process_doc.scroll_by(doc_step);
                    }
                }
            }
            UiMode::Board => {
                if self.board.projects_visible && self.board.projects_area.contains(pos) {
                    let visible = usize::from(self.board.projects_area.height).max(1);
                    let total = self.snapshot.projects.len().saturating_add(1);
                    let max_first = total.saturating_sub(visible);
                    self.board.projects_scroll = self
                        .board
                        .projects_scroll
                        .saturating_add_signed(list_step)
                        .min(max_first);
                    self.board.projects_free_scroll = true;
                } else if self.board.left_doc.area.contains(pos) {
                    self.board.left_doc.scroll_by(doc_step);
                } else if self.board.right_doc.area.contains(pos) {
                    self.board.right_doc.scroll_by(doc_step);
                } else if let Some(col_idx) = self
                    .board
                    .col_areas
                    .iter()
                    .position(|rect| rect.contains(pos))
                {
                    let (tasks, _) = board::column_tasks_in(self.snapshot.board.as_ref(), col_idx);
                    let body_h =
                        usize::from(self.board.col_areas[col_idx].height.saturating_sub(2));
                    let stride = if body_h >= 4 {
                        3
                    } else if body_h >= 2 {
                        2
                    } else {
                        1
                    };
                    let visible_cards = if stride == 3 {
                        (body_h + 1) / 3
                    } else {
                        body_h / stride
                    }
                    .max(1);
                    let max_scroll = tasks.len().saturating_sub(visible_cards);
                    self.board.col_scrolls[col_idx] = self.board.col_scrolls[col_idx]
                        .saturating_add_signed(list_step)
                        .min(max_scroll);
                    self.board.col_free_scroll[col_idx] = true;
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
                self.set_flow_focus(FlowFocus::ListFilter);
            }
            HitTarget::FlowPinnedChat => {
                self.select_all_chat(false);
                if self.is_wide_layout {
                    self.set_flow_focus(FlowFocus::List);
                } else {
                    self.set_flow_focus(FlowFocus::Results);
                }
            }
            HitTarget::FlowFilter(idx) => {
                self.set_thread_filter_index(idx);
                self.set_flow_focus(FlowFocus::List);
            }
            HitTarget::FlowListRow(idx) => {
                let entries = flow::build_list_entries(self);
                if let Some(entry) = entries.get(idx) {
                    self.select_flow_key(&entry.key);
                    if self.is_wide_layout {
                        self.set_flow_focus(FlowFocus::List);
                    } else {
                        self.set_flow_focus(FlowFocus::Results);
                    }
                }
            }
            HitTarget::FlowBackToList => {
                self.set_flow_focus(FlowFocus::List);
            }
            HitTarget::DetailAction(action) => {
                if let Some(pos) = self.flow_nodes.iter().position(|n| n.action == action) {
                    self.selected_flow_node = pos;
                }
                self.trigger_detail_action(action);
            }
            HitTarget::ResultsViewport => {
                if self.mode == UiMode::Threads {
                    self.set_flow_focus(FlowFocus::Results);
                } else if self.mode == UiMode::Board {
                    self.board.focus = BoardFocus::Detail;
                }
            }
            HitTarget::HeaderDrawerViewport => {
                if self.mode == UiMode::Threads {
                    self.set_flow_focus(FlowFocus::Results);
                }
            }
            HitTarget::ProcessViewport => {
                if self.mode == UiMode::Threads {
                    self.set_flow_focus(FlowFocus::Process);
                }
            }
            HitTarget::ProcessPaneDivider | HitTarget::ProcessPaneToggleCollapse => {
                self.toggle_process_pane_collapse();
            }
            HitTarget::ProcessPaneToggleExpand => {
                self.toggle_process_pane_expand();
            }
            HitTarget::ProcessSetFilter(filter) => {
                self.set_process_filter(filter);
                self.set_flow_focus(FlowFocus::Process);
            }
            HitTarget::ProcessToggleCollapseAll => {
                self.toggle_process_collapse_all();
                self.set_flow_focus(FlowFocus::Process);
            }
            HitTarget::SlashPaletteMask => {}
            HitTarget::SlashPaletteItem(idx) => {
                self.activate_slash_palette_index(idx);
            }
            HitTarget::BoardDetailLeftViewport | HitTarget::BoardDetailRightViewport => {
                self.board.focus = BoardFocus::Detail;
            }
            HitTarget::ComposerClearDirectAgent => {
                self.active_direct_agent = None;
                if self.inspector.is_some() {
                    self.inspector = None;
                }
                self.sync_composer_draft_target();
                self.set_flow_focus(FlowFocus::Composer);
            }
            HitTarget::ComposerClearReply => {
                self.reply_target = None;
                let cur_key = self.active_draft_target.clone();
                self.draft_replies.remove(&cur_key);
            }
            HitTarget::ComposerRestoreRejectedConflict(idx) => {
                self.restore_rejected_conflict(idx);
            }
            HitTarget::ComposerDismissRejectedConflict(idx) => {
                self.dismiss_rejected_conflict(idx);
            }
            HitTarget::ComposerArea => {
                if !self.readonly_board {
                    if self.mode == UiMode::Threads {
                        self.set_flow_focus(FlowFocus::Composer);
                    }
                    if !self.composer_area.is_empty() {
                        let at =
                            composer::hit_test_rect(&self.composer, self.composer_area, col, row);
                        self.composer.place_cursor(at, false);
                    }
                }
            }
            HitTarget::BoardProject(idx) => {
                let next_scope = if idx == 0 {
                    None
                } else {
                    self.snapshot.projects.get(idx - 1).map(|p| p.scope.clone())
                };
                if self.board.selected_scope != next_scope {
                    self.board.selected_scope = next_scope;
                    self.board.selected_row = 0;
                    self.board.selected_task_id = None;
                    self.board.col_scrolls = [0; 5];
                    self.board.col_free_scroll = [false; 5];
                    self.reset_board_detail_viewports();
                }
                self.board.projects_free_scroll = false;
                self.board.focus = BoardFocus::Projects;
            }
            HitTarget::BoardSearchToggle => {
                self.board.focus = BoardFocus::Search;
            }
            HitTarget::BoardColumnTask { col, row } => {
                self.board.selected_col = col;
                self.board.selected_row = row;
                self.board.col_free_scroll[col] = false;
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
                    self.set_flow_focus(FlowFocus::Results);
                }
            }
            HitTarget::ChatSearchInput => {
                self.chat.search_open = true;
                self.set_flow_focus(FlowFocus::Results);
            }
            HitTarget::ChatSearchHit(idx) => {
                self.jump_to_chat_search_hit(idx);
            }
            HitTarget::ChatReturnBack => {
                self.pop_chat_or_thread_return();
            }
            HitTarget::ChatViewport => {
                self.set_flow_focus(FlowFocus::Results);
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
        if self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.inspector.is_none()
            && let Some(fk) = action.safe_focus_key()
        {
            self.results_focused_action = Some(fk);
        }
        match action {
            DetailActionKind::OpenBoard(task_id) => {
                self.open_board_task(task_id);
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
                        self.chat.locate_gen = self.chat.locate_gen.wrapping_add(1);
                        let locate_gen = self.chat.locate_gen;
                        self.chat.pending_jump_id = Some(mid.clone());
                        self.pending_requests
                            .push_back(WorkerRequest::LocateChatMessage {
                                message_id: mid,
                                locate_gen,
                            });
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
            DetailActionKind::ArchiveThread {
                thread_id,
                archived,
            } => {
                if self.readonly_board {
                    return;
                }
                self.pending_requests
                    .push_back(WorkerRequest::ArchiveThread {
                        thread_id,
                        archived,
                    });
                self.set_toast(
                    if archived {
                        "Archiving thread… (use /archived to view)"
                    } else {
                        "Restoring archived thread…"
                    },
                    ToastLevel::Info,
                );
            }
            DetailActionKind::ToggleTasksDrawer => {
                if let Some(detail) = self.matching_thread_detail_arc()
                    && (detail.task_dossier.is_some() || !detail.tasks.is_empty())
                {
                    let tid = detail.thread.id.clone();
                    let cur = self.tasks_drawer_open.get(&tid).copied().unwrap_or(false);
                    let next = !cur;
                    self.tasks_drawer_open.insert(tid, next);
                    if next {
                        self.drawer_doc.scroll_top = 0;
                    }
                }
            }
            DetailActionKind::ToggleTaskDrawerItem(task_id) => {
                if !self.expanded_task_ids.remove(&task_id) {
                    self.expanded_task_ids.insert(task_id);
                }
            }
            DetailActionKind::ToggleTriggersDrawer => {
                if let Some(detail) = self.matching_thread_detail_arc()
                    && detail.triggers.iter().any(|t| t.kind != "manual")
                {
                    let tid = detail.thread.id.clone();
                    let cur = self
                        .triggers_drawer_open
                        .get(&tid)
                        .copied()
                        .unwrap_or(false);
                    let next = !cur;
                    self.triggers_drawer_open.insert(tid, next);
                    if next {
                        self.drawer_doc.scroll_top = 0;
                    }
                }
            }
            DetailActionKind::ApproveTask {
                task_id,
                expected_revision,
                report_id,
            } => {
                if self.readonly_board {
                    return;
                }
                let resolved_rid = report_id.filter(|s| !s.trim().is_empty()).or_else(|| {
                    self.matching_thread_detail().and_then(|d| {
                        flow::resolve_exact_approvable_report_id_by_task_id(d, &task_id)
                    })
                });
                let Some(rid) = resolved_rid else {
                    self.set_toast(
                        format!("No approvable ready report for #{}", short_id(&task_id)),
                        ToastLevel::Warning,
                    );
                    return;
                };
                self.pending_requests.push_back(WorkerRequest::ApproveTask {
                    task_id: task_id.clone(),
                    expected_revision,
                    report_id: Some(rid),
                });
                self.set_toast(
                    format!("Approving task #{}…", short_id(&task_id)),
                    ToastLevel::Info,
                );
            }
            DetailActionKind::ReworkTask { task_id } => {
                if self.readonly_board {
                    return;
                }
                let title = self.matching_thread_detail().and_then(|d| {
                    d.tasks
                        .iter()
                        .find(|t| t.id == task_id)
                        .map(|t| t.title.clone())
                        .or_else(|| {
                            d.task_dossier
                                .as_ref()
                                .filter(|dos| dos.task.id == task_id)
                                .map(|dos| dos.task.title.clone())
                        })
                });
                self.inspector = None;
                self.active_direct_agent = None;
                self.sync_composer_draft_target();
                self.set_flow_focus(FlowFocus::Composer);
                if self.composer.is_empty() {
                    let prefill = match title {
                        Some(t) if !t.trim().is_empty() => {
                            format!("Rework #{} ({t}): ", short_id(&task_id))
                        }
                        _ => format!("Rework #{}: ", short_id(&task_id)),
                    };
                    self.composer.insert(&prefill);
                }
                self.set_toast(
                    format!("Drafting rework feedback for #{}", short_id(&task_id)),
                    ToastLevel::Info,
                );
            }
            DetailActionKind::CancelTask {
                task_id,
                expected_revision,
            } => {
                if self.readonly_board {
                    return;
                }
                self.pending_requests
                    .push_back(WorkerRequest::CancelTarget {
                        target_kind: "task".to_owned(),
                        target_id: task_id.clone(),
                        expected_revision: Some(expected_revision),
                        run_id: None,
                        expected_turn_id: None,
                        reason: None,
                    });
                self.set_toast(
                    format!("Cancelling task #{}…", short_id(&task_id)),
                    ToastLevel::Info,
                );
            }
            DetailActionKind::ToggleMemorySection => {
                if let Some(detail) = self.matching_thread_detail_arc()
                    && !detail.memories.is_empty()
                {
                    let tid = detail.thread.id.clone();
                    let cur = self
                        .memory_expanded_override
                        .get(&tid)
                        .copied()
                        .unwrap_or(false);
                    let next = !cur;
                    self.memory_expanded_override.insert(tid, next);
                    self.bump_results_fold_rev();
                    if next {
                        self.results_doc.scroll_top = 0;
                        self.results_doc.following = false;
                    }
                }
            }
            DetailActionKind::ForgetMemory {
                scope,
                key,
                revision,
            } => {
                if self.readonly_board {
                    return;
                }
                self.pending_requests
                    .push_back(WorkerRequest::ForgetMemory {
                        scope: scope.clone(),
                        key: key.clone(),
                        expected_revision: revision,
                    });
                self.set_toast(
                    format!("Forgetting memory {scope}/{key}…"),
                    ToastLevel::Info,
                );
            }
            DetailActionKind::ToggleRunCollapse(run_seq) => {
                if let Some(detail) = self.matching_thread_detail_arc() {
                    let tid = detail.thread.id.clone();
                    let total_runs = detail.runs.len();
                    if let Some(run) = detail.runs.iter().find(|r| r.run_seq == run_seq) {
                        let cur = flow::is_run_expanded(self, &tid, run, total_runs);
                        self.run_collapse_overrides.insert((tid, run_seq), !cur);
                        self.bump_process_fold_rev();
                    }
                }
                self.process_doc.following = false;
                if let Some(node_idx) = self
                    .flow_nodes
                    .iter()
                    .position(|n| n.run_seq == Some(run_seq) && n.step_id.is_none())
                {
                    self.selected_flow_node = node_idx;
                }
            }
            DetailActionKind::ToggleStepInline { run_seq, step_id } => {
                self.process_doc.following = false;
                if let Some(node_idx) = self.flow_nodes.iter().position(|n| {
                    n.run_seq == Some(run_seq) && n.step_id.as_deref() == Some(step_id.as_str())
                }) {
                    self.selected_flow_node = node_idx;
                }
                if !self.expanded_steps.remove(&step_id) {
                    self.expanded_steps.insert(step_id);
                }
                self.bump_process_fold_rev();
                self.ensure_selected_node_visible = true;
            }
            DetailActionKind::ToggleProcessExecutorGroup(key) => {
                self.process_doc.following = false;
                if let Some(node_idx) = self.flow_nodes.iter().position(|n| {
                    matches!(
                        &n.action,
                        DetailActionKind::ToggleProcessExecutorGroup(k) if k == &key
                    )
                }) {
                    self.selected_flow_node = node_idx;
                }
                let fallback = self
                    .process_doc
                    .doc
                    .fold_defaults
                    .get(&key)
                    .copied()
                    .unwrap_or(false);
                let cur = self
                    .process_exec_overrides
                    .get(&key)
                    .copied()
                    .unwrap_or(fallback);
                self.process_exec_overrides.insert(key, !cur);
                self.bump_process_fold_rev();
                self.ensure_selected_node_visible = true;
            }
            DetailActionKind::ToggleProcessSessionInline { run_seq, step_id } => {
                self.process_doc.following = false;
                if let Some(node_idx) = self.flow_nodes.iter().position(|n| {
                    matches!(
                        &n.action,
                        DetailActionKind::ToggleProcessSessionInline {
                            run_seq: r,
                            step_id: s,
                        } if *r == run_seq && s == &step_id
                    )
                }) {
                    self.selected_flow_node = node_idx;
                }
                if self.is_process_session_expanded(&step_id) {
                    self.process_session_expanded.remove(&step_id);
                    self.expanded_steps.remove(&step_id);
                } else {
                    self.process_session_expanded.insert(step_id);
                }
                self.bump_process_fold_rev();
                self.ensure_selected_node_visible = true;
            }
            DetailActionKind::OpenStepFullInspector { run_seq, step_id } => {
                if let Some(detail) = self.matching_thread_detail_arc()
                    && let Some(run) = detail.runs.iter().find(|r| r.run_seq == run_seq)
                    && let Some(step) = run.steps.iter().find(|s| s.id == step_id).cloned()
                    && !flow::is_unbound_worker_step_in_context(self, &detail, run, &step)
                {
                    self.open_inspector(detail.thread.id.clone(), run_seq, step);
                }
            }
            DetailActionKind::ActivateDirectAgent {
                target_kind,
                target_id,
                session_id,
                label,
            } => {
                let key = match target_kind.as_str() {
                    "worker" => DraftTargetKey::DirectWorker {
                        assignment_id: target_id.clone(),
                        session_id: session_id.clone(),
                    },
                    "helper" => DraftTargetKey::DirectHelper(target_id.clone()),
                    _ => return,
                };
                if !self.direct_binding_visible(&key) {
                    self.set_toast(
                        "Direct target unavailable; refresh before sending",
                        ToastLevel::Warning,
                    );
                    return;
                }
                if let Some(tid) = self.explicit_selected_thread_row().map(|t| t.id.clone()) {
                    self.active_direct_agent = Some(DirectAgentTarget {
                        thread_id: tid,
                        target_kind,
                        target_id,
                        session_id,
                        label,
                    });
                    self.sync_composer_draft_target();
                    self.set_flow_focus(FlowFocus::Composer);
                }
            }
            DetailActionKind::ToggleFullReport(key) => {
                let default_open = self
                    .results_doc
                    .doc
                    .fold_defaults
                    .get(&key)
                    .copied()
                    .unwrap_or(false);
                let next = !self.is_report_item_expanded(&key, default_open);
                self.report_fold_overrides.insert(key.clone(), next);
                if next {
                    self.expanded_full_reports.insert(key.clone());
                    self.expanded_progress_reports.insert(key);
                } else {
                    self.expanded_full_reports.remove(&key);
                    self.expanded_progress_reports.remove(&key);
                }
                self.results_doc.following = false;
                self.bump_results_fold_rev();
            }
            DetailActionKind::ToggleAck(key) => {
                let next = !self.is_ack_expanded(&key);
                self.ack_fold_overrides.insert(key.clone(), next);
                if next {
                    self.expanded_acks.insert(key);
                } else {
                    self.expanded_acks.remove(&key);
                }
                self.results_doc.following = false;
                self.bump_results_fold_rev();
            }
            DetailActionKind::ToggleDecision(key) => {
                let next = !self.is_decision_expanded(&key);
                self.decision_fold_overrides.insert(key, next);
                self.results_doc.following = false;
                self.bump_results_fold_rev();
            }
            DetailActionKind::ToggleReportProgress(key) => {
                let default_open = self
                    .results_doc
                    .doc
                    .fold_defaults
                    .get(&key)
                    .copied()
                    .unwrap_or(false);
                let next = !self.is_report_item_expanded(&key, default_open);
                self.report_fold_overrides.insert(key.clone(), next);
                if next {
                    self.expanded_progress_reports.insert(key.clone());
                    self.expanded_full_reports.insert(key);
                } else {
                    self.expanded_progress_reports.remove(&key);
                    self.expanded_full_reports.remove(&key);
                }
                self.results_doc.following = false;
                self.bump_results_fold_rev();
            }
            DetailActionKind::ToggleExecutorLane(key) => {
                let default_open = self
                    .results_doc
                    .doc
                    .fold_defaults
                    .get(&key)
                    .copied()
                    .unwrap_or(true);
                let next = !self.is_executor_lane_expanded(&key, default_open);
                self.executor_lane_overrides.insert(key, next);
                self.results_doc.following = false;
                self.bump_results_fold_rev();
            }
            DetailActionKind::JumpToRunTrace(run_seq) => {
                if let Some(detail) = self.matching_thread_detail_arc() {
                    if self.process_pane_mode == ProcessPaneMode::Collapsed {
                        self.process_pane_mode = ProcessPaneMode::Split;
                        self.effective_process_mode = ProcessPaneMode::Split;
                    }
                    self.run_collapse_overrides
                        .insert((detail.thread.id.clone(), run_seq), true);
                    self.process_doc.following = false;
                    self.pending_scroll_process_run = Some(run_seq);
                    self.set_flow_focus(FlowFocus::Process);
                    self.bump_process_fold_rev();
                }
            }
            DetailActionKind::CloseInspector => {
                self.close_inspector();
            }
            DetailActionKind::LoadOlderInspector {
                kind,
                session_id,
                cursor,
            } => {
                if self
                    .inspector
                    .as_ref()
                    .and_then(|i| flow::inspector_session_target(&i.step))
                    .is_some_and(|(k, sid)| k == kind && sid == session_id)
                    && self.inspector_next_cursor(&kind, &session_id).as_ref() == Some(&cursor)
                {
                    self.maybe_load_older_inspector();
                }
            }
            DetailActionKind::RetryUnconfirmed(mid) => {
                if let Some(item) = self
                    .local_unconfirmed
                    .iter()
                    .find(|u| u.message_id == mid)
                    .cloned()
                {
                    let reply_to = item
                        .reply_target
                        .as_ref()
                        .map(|rt| rt.message_id.clone())
                        .or_else(|| self.unconfirmed_reply_to.get(&item.message_id).cloned());
                    let draft_key = item.origin_draft_key.clone();
                    let expected_assignment_id = match (&draft_key, item.target_kind.as_str()) {
                        (
                            DraftTargetKey::DirectWorker {
                                assignment_id,
                                session_id: Some(sid),
                            },
                            "worker",
                        ) if sid == &item.target_id && !assignment_id.trim().is_empty() => {
                            Some(assignment_id.clone())
                        }
                        (DraftTargetKey::DirectHelper(sid), "helper") if sid == &item.target_id => {
                            None
                        }
                        (_, "router") => None,
                        _ => {
                            self.set_toast(
                                "Original Direct target unavailable; refresh before retrying",
                                ToastLevel::Warning,
                            );
                            return;
                        }
                    };
                    if item.target_kind != "router"
                        && (item.target_id.trim().is_empty()
                            || item.thread_id.is_none()
                            || (item.thread_id == self.selected_thread_id
                                && !self.direct_binding_visible(&draft_key)))
                    {
                        self.set_toast(
                            "Direct binding changed; refresh before retrying",
                            ToastLevel::Warning,
                        );
                        return;
                    }
                    self.in_flight_sends.insert(
                        item.message_id.clone(),
                        InFlightSend {
                            target_label: item.target_label.clone(),
                            draft_key,
                            sent_text: item.text.clone(),
                            draft_entry: item.draft_entry.clone().or_else(|| {
                                Some(Entry::new(escape_draft_if_leading_slash(&item.text)))
                            }),
                            thread_id: item.thread_id.clone(),
                            reply_to: reply_to.clone(),
                            reply_target: item.reply_target.clone(),
                            origin_mode: self.mode,
                            origin_all_chat: self.all_chat_selected,
                            origin_thread_id: self.selected_thread_id.clone(),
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
                                    reply_to,
                                });
                        }
                        "worker" | "helper" => {
                            self.pending_requests.push_back(WorkerRequest::SendAgent {
                                target_kind: item.target_kind,
                                target_id: item.target_id,
                                message_id: item.message_id,
                                text: item.text,
                                thread_id: item.thread_id,
                                expected_assignment_id,
                            });
                        }
                        _ => {}
                    }
                    self.set_toast("Retrying with original UUID…", ToastLevel::Info);
                }
            }
            DetailActionKind::DismissUnconfirmed(mid) => {
                self.local_unconfirmed.retain(|u| u.message_id != mid);
                self.unconfirmed_reply_to.remove(&mid);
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
                self.bump_process_fold_rev();
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && self.inspector.is_none()
                {
                    self.process_doc.following = false;
                }
            }
            DetailActionKind::ToggleToolStep { scope, step_idx } => {
                let key = (scope, step_idx);
                if !self.expanded_tool_steps.remove(&key) {
                    self.expanded_tool_steps.insert(key);
                }
                self.bump_process_fold_rev();
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && self.inspector.is_none()
                {
                    self.process_doc.following = false;
                }
            }
            DetailActionKind::ToggleAutomationPrompt { scope, item_idx } => {
                let key = (scope, item_idx);
                if !self.expanded_auto_prompts.remove(&key) {
                    self.expanded_auto_prompts.insert(key);
                }
                self.bump_process_fold_rev();
                if self.mode == UiMode::Threads
                    && !self.all_chat_selected
                    && self.inspector.is_none()
                {
                    self.process_doc.following = false;
                }
            }
            DetailActionKind::ToggleUserMessage(key) => {
                if !self.expanded_user_messages.remove(&key) {
                    self.expanded_user_messages.insert(key);
                }
                self.bump_results_fold_rev();
                self.bump_process_fold_rev();
                if self.mode == UiMode::Threads && !self.all_chat_selected {
                    self.results_doc.following = false;
                }
            }
            DetailActionKind::OpenMermaid { source, index } => {
                self.open_mermaid_from_source(source, index);
            }
            DetailActionKind::ChatReplyQuote { target_id } => {
                self.push_chat_return();
                if let Some(&(_, row)) = self
                    .chat
                    .message_rows
                    .iter()
                    .find(|(id, _)| id == &target_id)
                {
                    self.chat.viewport.jump_to_row(row);
                    self.chat.highlighted_message_id = Some(target_id);
                } else {
                    self.chat.locate_gen = self.chat.locate_gen.wrapping_add(1);
                    let locate_gen = self.chat.locate_gen;
                    self.chat.pending_jump_id = Some(target_id.clone());
                    self.pending_requests
                        .push_back(WorkerRequest::LocateChatMessage {
                            message_id: target_id,
                            locate_gen,
                        });
                }
            }
            DetailActionKind::StartReply {
                message_id,
                thread_id,
                label,
                preview,
            } => {
                if self.readonly_board {
                    return;
                }
                self.active_direct_agent = None;
                self.inspector = None;
                self.sync_composer_draft_target();
                self.reply_target = Some(ReplyTarget {
                    message_id,
                    thread_id,
                    label,
                    preview,
                });
                self.set_flow_focus(FlowFocus::Composer);
            }
            DetailActionKind::JumpToLatest => {
                if self.all_chat_selected {
                    self.jump_chat_to_latest();
                } else {
                    self.results_doc.jump_to_bottom();
                }
            }
            DetailActionKind::JumpToLatestProcess => {
                self.cancel_process_auto_scroll();
                self.process_doc.jump_to_bottom();
            }
        }
    }

    fn maybe_load_older_inspector(&mut self) {
        if self.inspector_loading_older {
            return;
        }
        let Some(insp) = self.inspector.as_ref() else {
            return;
        };
        let Some((kind, sid)) = flow::inspector_session_target(&insp.step) else {
            return;
        };
        if let Some(cursor) = self.inspector_next_cursor(&kind, &sid) {
            self.inspector_loading_older = true;
            self.pending_requests
                .push_back(WorkerRequest::LoadOlderInspector {
                    kind,
                    session_id: sid,
                    router_session: self.snapshot.router_status.router_session.clone(),
                    cursor,
                });
        }
    }

    fn push_chat_return(&mut self) {
        let top = self.chat.viewport.scroll_top;
        let visible_msg_id = self
            .chat
            .message_rows
            .iter()
            .rfind(|(_, row)| *row <= top.saturating_add(2))
            .or_else(|| self.chat.message_rows.first())
            .map(|(id, _)| id.clone());
        self.chat.return_stack.push(ChatReturnEntry {
            anchor_seq: self.chat.anchor_seq,
            message_id: visible_msg_id,
            scroll_offset: top,
        });
    }

    pub fn jump_chat_to_latest(&mut self) {
        self.chat.anchor_seq = None;
        self.chat.pending_jump_id = None;
        self.chat.highlighted_message_id = None;
        self.chat.viewport.following = true;
        self.chat.viewport.jump_to_bottom();
        self.sync_query_if_changed();
    }

    fn jump_to_chat_search_hit(&mut self, idx: usize) {
        let Some(hit) = self.chat.search_hits.get(idx).cloned() else {
            return;
        };
        let target_id = hit.matched_id;
        self.push_chat_return();
        self.chat.search_open = false;
        self.set_flow_focus(FlowFocus::Results);
        if let Some(&(_, row)) = self
            .chat
            .message_rows
            .iter()
            .find(|(id, _)| id == &target_id)
        {
            self.chat.viewport.jump_to_row(row);
            self.chat.highlighted_message_id = Some(target_id);
        } else {
            self.chat.locate_gen = self.chat.locate_gen.wrapping_add(1);
            let locate_gen = self.chat.locate_gen;
            self.chat.pending_jump_id = Some(target_id.clone());
            self.pending_requests
                .push_back(WorkerRequest::LocateChatMessage {
                    message_id: target_id,
                    locate_gen,
                });
        }
    }

    fn pop_chat_return(&mut self) -> bool {
        let Some(entry) = self.chat.return_stack.pop() else {
            return false;
        };
        let anchor_changed = self.chat.anchor_seq != entry.anchor_seq;
        self.chat.anchor_seq = entry.anchor_seq;
        self.chat.highlighted_message_id = None;
        if anchor_changed {
            self.chat.pending_jump_id = entry.message_id;
            if self.chat.pending_jump_id.is_none() {
                self.chat.viewport.scroll_top = entry.scroll_offset;
                self.chat.viewport.following = entry.anchor_seq.is_none()
                    && entry.scroll_offset >= self.chat.viewport.max_scroll();
            }
            self.sync_query_if_changed();
        } else {
            self.chat.pending_jump_id = None;
            if let Some(mid) = entry.message_id.as_deref()
                && let Some(&(_, row)) = self.chat.message_rows.iter().find(|(id, _)| id == mid)
            {
                self.chat.viewport.jump_to_row(row);
            } else {
                self.chat.viewport.scroll_top =
                    entry.scroll_offset.min(self.chat.viewport.max_scroll());
                self.chat.viewport.following = self.chat.viewport.allow_follow
                    && self.chat.viewport.scroll_top >= self.chat.viewport.max_scroll();
            }
        }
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

    fn open_mermaid_from_source(&mut self, source: MermaidSource, idx: usize) {
        let block = match source {
            MermaidSource::ThreadDetail => self.results_doc.doc.mermaid_blocks.get(idx),
            MermaidSource::ThreadProcess => self.process_doc.doc.mermaid_blocks.get(idx),
            MermaidSource::Chat => self.chat.viewport.doc.mermaid_blocks.get(idx),
            MermaidSource::BoardLeft | MermaidSource::BoardCombined => {
                self.board.left_doc.doc.mermaid_blocks.get(idx)
            }
            MermaidSource::BoardRight => self.board.right_doc.doc.mermaid_blocks.get(idx),
        };
        if let Some(src) = block.cloned() {
            self.mermaid = Some(MermaidState::new(src));
        }
    }

    fn start_reply_from_results_focus(&mut self) {
        if !self.results_doc.area.is_empty() {
            let visible = self.results_doc.visible_content_rows();
            if visible == 0 {
                return;
            }
            let top = self.results_doc.scroll_top;
            let end = top.saturating_add(visible);

            // 1. Prefer the currently focused RESULTS row's public replyable message ONLY when visible.
            if let Some(focus_key) = self.results_focused_action.as_deref()
                && let Some((row, _)) = self.results_doc.find_safe_action_by_key(focus_key)
                && row >= top
                && row < end
            {
                if let Some(rt) = self
                    .results_doc
                    .doc
                    .reply_message_spans
                    .iter()
                    .rev()
                    .find(|(s, e, _)| row >= *s && row < *e && *s < end && *e > top)
                    .map(|(_, _, rt)| rt.clone())
                {
                    self.trigger_detail_action(DetailActionKind::StartReply {
                        message_id: rt.message_id,
                        thread_id: rt.thread_id,
                        label: rt.label,
                        preview: rt.preview,
                    });
                    return;
                }
                if let Some(act) = self
                    .results_doc
                    .doc
                    .inline_actions
                    .iter()
                    .find(|a| {
                        a.row == row && matches!(a.action, DetailActionKind::StartReply { .. })
                    })
                    .map(|a| a.action.clone())
                {
                    self.trigger_detail_action(act);
                    return;
                }
            }

            // 2. Otherwise pick the last public replyable message whose rendered row span
            //    intersects `[top, end)` (handles long replies whose `[↩ Reply]` button
            //    scrolled below the viewport while body rows remain visible).
            if let Some(rt) = self
                .results_doc
                .doc
                .reply_message_spans
                .iter()
                .rev()
                .find(|(s, e, _)| *s < end && *e > top)
                .map(|(_, _, rt)| rt.clone())
            {
                self.trigger_detail_action(DetailActionKind::StartReply {
                    message_id: rt.message_id,
                    thread_id: rt.thread_id,
                    label: rt.label,
                    preview: rt.preview,
                });
            }
            // 3. No public replyable message intersects `[top, end)` (e.g. only Direct Run rows
            //    are visible) -> strict no-op; never fall back off-screen.
            return;
        }

        // Only before first render (`area.is_empty()`): fall back to latest public (non-Direct) Run.
        if let Some(detail) = self.matching_thread_detail_arc()
            && let Some(run) = detail.runs.iter().rev().find(|r| {
                r.trigger_kind != "direct"
                    && !r.request_id.trim().is_empty()
                    && !r.steps.iter().any(|s| {
                        s.stage == StepStage::Trigger
                            && matches!(
                                s.target_kind.as_str(),
                                "direct_message" | "direct" | "worker" | "helper"
                            )
                    })
            })
        {
            let label = if run.user_seq > 0 {
                format!("#U{}", run.user_seq)
            } else {
                format!("Run #{}", run.run_seq)
            };
            let preview = run
                .steps
                .iter()
                .find(|s| s.stage == StepStage::Trigger)
                .and_then(|s| s.detail_text.as_deref())
                .unwrap_or(&run.trigger_label);
            self.trigger_detail_action(DetailActionKind::StartReply {
                message_id: run.request_id.clone(),
                thread_id: Some(detail.thread.id.clone()),
                label,
                preview: single_line_preview(preview, 80),
            });
        }
    }

    fn start_reply_from_chat_view(&mut self) {
        if !self.chat.viewport.area.is_empty() {
            let visible = self.chat.viewport.visible_content_rows();
            if visible == 0 {
                return;
            }
            let top = self.chat.viewport.scroll_top;
            let end = top.saturating_add(visible);

            // 1. Prefer highlighted chat message ONLY when its span intersects `[top, end)`.
            if let Some(hid) = self.chat.highlighted_message_id.as_deref()
                && let Some(rt) = self
                    .chat
                    .viewport
                    .doc
                    .reply_message_spans
                    .iter()
                    .find(|(s, e, rt)| rt.message_id == hid && *s < end && *e > top)
                    .map(|(_, _, rt)| rt.clone())
            {
                self.trigger_detail_action(DetailActionKind::StartReply {
                    message_id: rt.message_id,
                    thread_id: rt.thread_id,
                    label: rt.label,
                    preview: rt.preview,
                });
                return;
            }

            // 2. Otherwise pick the last public message whose rendered row span intersects `[top, end)`.
            if let Some(rt) = self
                .chat
                .viewport
                .doc
                .reply_message_spans
                .iter()
                .rev()
                .find(|(s, e, _)| *s < end && *e > top)
                .map(|(_, _, rt)| rt.clone())
            {
                self.trigger_detail_action(DetailActionKind::StartReply {
                    message_id: rt.message_id,
                    thread_id: rt.thread_id,
                    label: rt.label,
                    preview: rt.preview,
                });
            }
            // 3. No public message intersects `[top, end)` -> strict no-op; never fall back off-screen.
            return;
        }

        // Only before first render (`area.is_empty()`): fall back to latest snapshot message.
        if let Some(msg) = self.snapshot.chat_messages.last() {
            let (_, body) = split_scoped_message(&msg.text);
            let clean = if body.trim().is_empty() {
                msg.text.as_str()
            } else {
                body
            };
            let label = if msg.direction == "user" {
                msg.user_seq
                    .map(|n| format!("#U{n}"))
                    .unwrap_or_else(|| format!("#{}", msg.seq))
            } else {
                format_router_kind_label(Some(msg.kind.as_str()))
            };
            self.trigger_detail_action(DetailActionKind::StartReply {
                message_id: msg.id.clone(),
                thread_id: msg.thread_id.clone(),
                label,
                preview: single_line_preview(clean, 80),
            });
        }
    }

    fn copy_active_selection(&mut self) -> bool {
        let text = if self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.drawer_doc.has_selection()
        {
            let t = self.drawer_doc.selected_text();
            self.drawer_doc.clear_selection();
            t
        } else if self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.results_doc.has_selection()
        {
            let t = self.results_doc.selected_text();
            self.results_doc.clear_selection();
            t
        } else if self.mode == UiMode::Threads
            && !self.all_chat_selected
            && self.process_doc.has_selection()
        {
            let t = self.process_doc.selected_text();
            self.process_doc.clear_selection();
            t
        } else if self.mode == UiMode::Threads
            && self.all_chat_selected
            && self.chat.viewport.has_selection()
        {
            let t = self.chat.viewport.selected_text();
            self.chat.viewport.clear_selection();
            t
        } else if self.mode == UiMode::Board && self.board.left_doc.has_selection() {
            let t = self.board.left_doc.selected_text();
            self.board.left_doc.clear_selection();
            t
        } else if self.mode == UiMode::Board && self.board.right_doc.has_selection() {
            let t = self.board.right_doc.selected_text();
            self.board.right_doc.clear_selection();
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
        // Do NOT claim `"Copied"` prematurely: `ui/mod.rs` invokes `on_copy_result`
        // once the actual system clipboard / OSC 52 write succeeds or fails.
        self.pending_copy = Some(copied);
        true
    }
}

fn pop_word_left(buf: &mut String) -> bool {
    let orig_len = buf.len();
    while buf.chars().last().is_some_and(char::is_whitespace) {
        buf.pop();
    }
    while buf.chars().last().is_some_and(|c| !char::is_whitespace(c)) {
        buf.pop();
    }
    buf.len() != orig_len
}

enum TaskMatch {
    Unique(String, String, i64),
    None,
    Ambiguous,
}

#[derive(Clone, Debug)]
struct RunningSessionCandidate {
    target_kind: String,
    session_id: String,
    run_id: Option<String>,
    expected_turn_id: Option<String>,
    label: String,
    member: Option<String>,
}

enum RunningSessionMatch {
    Unique(RunningSessionCandidate),
    None,
    Ambiguous(Vec<RunningSessionCandidate>),
}

fn format_running_sessions(cands: &[RunningSessionCandidate]) -> String {
    cands
        .iter()
        .map(|c| {
            format!(
                "{} #{}",
                c.label,
                short_id(c.run_id.as_deref().unwrap_or(&c.session_id))
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn match_running_session(cands: &[RunningSessionCandidate], needle: &str) -> RunningSessionMatch {
    let exact_sid: Vec<RunningSessionCandidate> = cands
        .iter()
        .filter(|c| {
            c.session_id.eq_ignore_ascii_case(needle)
                || c.run_id
                    .as_deref()
                    .is_some_and(|r| r.eq_ignore_ascii_case(needle))
        })
        .cloned()
        .collect();
    if exact_sid.len() == 1 {
        return RunningSessionMatch::Unique(exact_sid.into_iter().next().unwrap());
    } else if !exact_sid.is_empty() {
        return RunningSessionMatch::Ambiguous(exact_sid);
    }
    let exact_member: Vec<RunningSessionCandidate> = cands
        .iter()
        .filter(|c| {
            c.member
                .as_deref()
                .is_some_and(|m| m.eq_ignore_ascii_case(needle))
        })
        .cloned()
        .collect();
    match exact_member.len() {
        1 => return RunningSessionMatch::Unique(exact_member.into_iter().next().unwrap()),
        n if n > 1 => return RunningSessionMatch::Ambiguous(exact_member),
        _ => {}
    }
    let needle_low = needle.to_ascii_lowercase();
    let sid_prefix: Vec<RunningSessionCandidate> = cands
        .iter()
        .filter(|c| {
            c.session_id.to_ascii_lowercase().starts_with(&needle_low)
                || c.run_id
                    .as_deref()
                    .is_some_and(|r| r.to_ascii_lowercase().starts_with(&needle_low))
        })
        .cloned()
        .collect();
    let prefix_hits = if !sid_prefix.is_empty() {
        sid_prefix
    } else {
        cands
            .iter()
            .filter(|c| {
                c.member
                    .as_deref()
                    .is_some_and(|m| m.to_ascii_lowercase().starts_with(&needle_low))
            })
            .cloned()
            .collect()
    };
    match prefix_hits.len() {
        1 => RunningSessionMatch::Unique(prefix_hits.into_iter().next().unwrap()),
        0 => RunningSessionMatch::None,
        _ => RunningSessionMatch::Ambiguous(prefix_hits),
    }
}

fn merge_draft_entries(existing: &mut Entry, incoming: Entry) {
    let incoming_text = incoming.text();
    if incoming_text.is_empty() {
        return;
    }
    if existing.text().is_empty() {
        *existing = incoming;
        return;
    }
    existing.discard_rollback();
    let sep = if existing.text().ends_with('\n') || incoming_text.starts_with('\n') {
        "\n"
    } else {
        "\n\n"
    };
    let merged = format!("{sep}{incoming_text}");
    existing.append_text(&merged);
}

fn match_task_by_needle(tasks: &[(String, String, i64)], needle: &str) -> TaskMatch {
    if let Some((id, title, rev)) = tasks
        .iter()
        .find(|(id, _, _)| id.eq_ignore_ascii_case(needle))
    {
        return TaskMatch::Unique(id.clone(), title.clone(), *rev);
    }
    let needle_low = needle.to_ascii_lowercase();
    let hits: Vec<&(String, String, i64)> = tasks
        .iter()
        .filter(|(id, _, _)| id.to_ascii_lowercase().starts_with(&needle_low))
        .collect();
    match hits.len() {
        1 => TaskMatch::Unique(hits[0].0.clone(), hits[0].1.clone(), hits[0].2),
        0 => TaskMatch::None,
        _ => TaskMatch::Ambiguous,
    }
}

fn find_board_task_exact(
    board: &crate::store::BoardSnapshot,
    wanted_id: &str,
) -> Option<(usize, usize)> {
    for (col_idx, &(status, _)) in BOARD_COLUMNS.iter().enumerate() {
        if let Some(col) = board.columns.iter().find(|c| c.status == status)
            && let Some(row_idx) = col.tasks.iter().position(|t| t.id == wanted_id)
        {
            return Some((col_idx, row_idx));
        }
    }
    None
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

fn append_inspector_footer_usage_spans(
    spans: &mut Vec<Span<'static>>,
    ctx: Option<&ContextTelemetry>,
    usage: Option<&UsageSummary>,
    avail_width: usize,
    theme: &ThemeBundle,
) {
    if avail_width < 8 || (ctx.is_none() && usage.is_none()) {
        return;
    }
    let ctx_full = ctx.and_then(|c| {
        let used = c.used_tokens?;
        let win = c.window_tokens.filter(|&w| w > 0)?;
        let pct = c.pct()?;
        Some((
            format!(
                "ctx {}/{} ({pct:.0}%)",
                format_tokens(used),
                format_tokens(win)
            ),
            theme.styles.ctx_bar(pct),
        ))
    });
    let ctx_short = ctx
        .and_then(|c| c.pct())
        .map(|pct| (format!("ctx {pct:.0}%"), theme.styles.ctx_bar(pct)));
    let io_full = usage.map(|u| {
        let in_toks = if u.total_input_tokens > 0 {
            u.total_input_tokens
        } else {
            u.input_tokens
        };
        let tilde = if u.complete { "" } else { "~" };
        (
            format!(
                "{tilde}in {} / out {}",
                format_tokens(in_toks),
                format_tokens(u.output_tokens)
            ),
            theme.styles.dim(),
        )
    });
    let io_compact = usage.map(|u| {
        let in_toks = if u.total_input_tokens > 0 {
            u.total_input_tokens
        } else {
            u.input_tokens
        };
        let tilde = if u.complete { "" } else { "~" };
        (
            format!(
                "{tilde}in {}/{}",
                format_tokens(in_toks),
                format_tokens(u.output_tokens)
            ),
            theme.styles.dim(),
        )
    });
    let cache_seg = usage
        .and_then(|u| u.cache_hit_pct)
        .map(|pct| (format!("cache {pct:.1}%"), theme.styles.reasoning_rail()));

    let try_fit = |items: &[Option<&(String, Style)>]| -> Option<Vec<(String, Style)>> {
        let picked: Vec<(String, Style)> = items.iter().filter_map(|o| (*o).cloned()).collect();
        if picked.is_empty() {
            return None;
        }
        let needed: usize = picked.iter().map(|(s, _)| 3 + wrap::width(s)).sum();
        (needed <= avail_width).then_some(picked)
    };

    let chosen = try_fit(&[ctx_full.as_ref(), io_full.as_ref(), cache_seg.as_ref()])
        .or_else(|| try_fit(&[io_full.as_ref(), cache_seg.as_ref()]))
        .or_else(|| try_fit(&[io_compact.as_ref(), cache_seg.as_ref()]))
        .or_else(|| try_fit(&[cache_seg.as_ref()]))
        .or_else(|| try_fit(&[io_full.as_ref()]))
        .or_else(|| try_fit(&[io_compact.as_ref()]))
        .or_else(|| try_fit(&[ctx_full.as_ref()]))
        .or_else(|| try_fit(&[ctx_short.as_ref()]));

    if let Some(parts) = chosen {
        for (text, style) in parts {
            spans.push(Span::styled(" · ", theme.styles.meta()));
            spans.push(Span::styled(text, style));
        }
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

pub(super) fn worker_binding_visible(
    detail: &ThreadWorkflowDetail,
    assignment_id: &str,
    session_id: Option<&str>,
) -> bool {
    let Some(sid) = session_id.filter(|s| !s.trim().is_empty()) else {
        return false;
    };
    !assignment_id.trim().is_empty()
        && detail
            .tasks
            .iter()
            .chain(detail.task_dossier.iter().map(|d| &d.task))
            .any(|task| {
                task.assignment_id.as_deref() == Some(assignment_id)
                    && task.session_id.as_deref() == Some(sid)
                    && !flow::is_task_terminal(&task.status)
                    && task.assignment_status.as_deref() == Some("active")
            })
}

fn draft_key_supports_reply(key: &DraftTargetKey) -> bool {
    matches!(
        key,
        DraftTargetKey::RouterNewThread | DraftTargetKey::ThreadFollowUp(_)
    )
}

/// Escapes a leading `/` when restoring raw `sent_text` into the Composer so
/// retrying or re-submitting a previously `//`-escaped message never triggers
/// a local slash command accidentally.
fn escape_draft_if_leading_slash(text: &str) -> String {
    if text.trim_start().starts_with('/') {
        format!("/{text}")
    } else {
        text.to_owned()
    }
}

/// Extracts a legacy thread ID prefix (`req:<id>`, `active:<id>`, `task:<id>`,
/// `helper:<id>`, `project:<id>`) embedded inside an older prefixed fold key.
fn extract_held_thread_id(raw: &str, prefix: &str) -> Option<String> {
    let rest = raw.strip_prefix(prefix)?;
    let first_colon = rest.find(':')?;
    let kind = &rest[..first_colon];
    if !matches!(kind, "req" | "active" | "task" | "helper" | "project") {
        return None;
    }
    let after_kind = &rest[first_colon + 1..];
    let end = after_kind.find(':')?;
    let tid = &rest[..first_colon + 1 + end];
    (!tid.is_empty()).then(|| tid.to_owned())
}
/// Classifies read-only expand/collapse/navigation click targets that may
/// tolerate <=1-cell redraw drift within the same pane. Write / mutation /
/// confirmation targets return `false` and strictly require `up_hit == down_hit`.
fn is_readonly_click_hit(hit: &HitTarget) -> bool {
    match hit {
        HitTarget::FlowPinnedChat
        | HitTarget::FlowFilter(_)
        | HitTarget::FlowListRow(_)
        | HitTarget::FlowBackToList
        | HitTarget::ProcessPaneDivider
        | HitTarget::ProcessPaneToggleCollapse
        | HitTarget::ProcessPaneToggleExpand
        | HitTarget::ProcessSetFilter(_)
        | HitTarget::ProcessToggleCollapseAll
        | HitTarget::BoardProject(_)
        | HitTarget::BoardColumnTask { .. }
        | HitTarget::BoardViewInThreads(_)
        | HitTarget::ChatSearchHit(_)
        | HitTarget::ChatReturnBack => true,
        HitTarget::DetailAction(act) => matches!(
            act,
            DetailActionKind::OpenBoard(_)
                | DetailActionKind::OpenChat(_)
                | DetailActionKind::ToggleTasksDrawer
                | DetailActionKind::ToggleTaskDrawerItem(_)
                | DetailActionKind::ToggleTriggersDrawer
                | DetailActionKind::ToggleMemorySection
                | DetailActionKind::ToggleRunCollapse(_)
                | DetailActionKind::ToggleStepInline { .. }
                | DetailActionKind::ToggleProcessExecutorGroup(_)
                | DetailActionKind::ToggleProcessSessionInline { .. }
                | DetailActionKind::OpenStepFullInspector { .. }
                | DetailActionKind::ToggleFullReport(_)
                | DetailActionKind::ToggleAck(_)
                | DetailActionKind::ToggleDecision(_)
                | DetailActionKind::ToggleReportProgress(_)
                | DetailActionKind::ToggleExecutorLane(_)
                | DetailActionKind::JumpToRunTrace(_)
                | DetailActionKind::CloseInspector
                | DetailActionKind::LoadOlderInspector { .. }
                | DetailActionKind::ToggleToolCard { .. }
                | DetailActionKind::ToggleToolStep { .. }
                | DetailActionKind::ToggleAutomationPrompt { .. }
                | DetailActionKind::ToggleUserMessage(_)
                | DetailActionKind::OpenMermaid { .. }
                | DetailActionKind::ChatReplyQuote { .. }
                | DetailActionKind::StartReply { .. }
                | DetailActionKind::JumpToLatest
                | DetailActionKind::JumpToLatestProcess
        ),
        HitTarget::SwitchMode(_)
        | HitTarget::FlowFilterInput
        | HitTarget::ResultsViewport
        | HitTarget::HeaderDrawerViewport
        | HitTarget::ProcessViewport
        | HitTarget::SlashPaletteMask
        | HitTarget::SlashPaletteItem(_)
        | HitTarget::BoardDetailLeftViewport
        | HitTarget::BoardDetailRightViewport
        | HitTarget::ComposerClearDirectAgent
        | HitTarget::ComposerClearReply
        | HitTarget::ComposerRestoreRejectedConflict(_)
        | HitTarget::ComposerDismissRejectedConflict(_)
        | HitTarget::ComposerArea
        | HitTarget::BoardSearchToggle
        | HitTarget::ChatSearchToggle
        | HitTarget::ChatSearchInput
        | HitTarget::ChatViewport
        | HitTarget::MermaidToggleSource
        | HitTarget::MermaidClose => false,
    }
}
