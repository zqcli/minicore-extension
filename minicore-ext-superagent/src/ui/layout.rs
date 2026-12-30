//! Unified design system, global frame chrome, hit-test registry, typography,
//! and scrollable document viewport with lossless mouse selection.

use std::collections::HashMap;

use jiff::tz::TimeZone;
use minicore_ui_kit::chrome::{self, highlight_line, spans_width};
use minicore_ui_kit::markdown;
use minicore_ui_kit::rails;
use minicore_ui_kit::scrollbar::{self, ScrollbarGeom};
use minicore_ui_kit::split;
use minicore_ui_kit::theme::{Palette, Styles, SurfaceTheme, ThemeKind};
use minicore_ui_kit::wrap;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use unicode_segmentation::UnicodeSegmentation;

use crate::ui::data::UiMode;

/// Terminal width threshold below which Flow switches to single-column master-detail.
pub const WIDE_BREAKPOINT: u16 = split::MIN_SPLIT_WIDTH;

/// Combined base styles and layered surface tokens (`Obsidian Slate` dark,
/// `Daylight Paper` light, or colorless `NO_COLOR`).
#[derive(Clone, Copy, Debug)]
pub struct ThemeBundle {
    pub kind: ThemeKind,
    pub styles: Styles,
    pub surface: SurfaceTheme,
}

impl ThemeBundle {
    pub fn detect() -> Self {
        let kind = ThemeKind::detect_from_env();
        Self {
            kind,
            styles: Styles::of(Palette::for_kind(kind)),
            surface: SurfaceTheme::for_kind(kind),
        }
    }

    pub fn from_kind(kind: ThemeKind, plain: bool) -> Self {
        if plain {
            return Self {
                kind,
                styles: Styles::of(Palette::plain()),
                surface: SurfaceTheme::plain(),
            };
        }
        let (palette, surface) = match kind {
            ThemeKind::Dark => (Palette::dark(), SurfaceTheme::dark()),
            ThemeKind::Light => (Palette::light(), SurfaceTheme::light()),
        };
        Self {
            kind,
            styles: Styles::of(palette),
            surface,
        }
    }

    pub fn cache_key(&self) -> (ThemeKind, bool) {
        (self.kind, self.styles.accent() == Style::default())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToastLevel {
    Info,
    Success,
    Warning,
    Error,
}

#[derive(Clone, Debug)]
pub struct Toast {
    pub text: String,
    pub level: ToastLevel,
    pub ticks_left: u8,
}

/// Identifies which scrollable document owns a clickable Mermaid preview.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MermaidSource {
    ThreadDetail,
    ThreadProcess,
    Chat,
    BoardLeft,
    BoardRight,
    BoardCombined,
}

/// Filter chips shown in the fixed 1-row toolbar above the `PROCESS` viewport.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ProcessFilter {
    #[default]
    All,
    Reports,
    Peers,
}

impl ProcessFilter {
    pub fn next(self) -> Self {
        match self {
            Self::All => Self::Reports,
            Self::Reports => Self::Peers,
            Self::Peers => Self::All,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Reports => "Reports",
            Self::Peers => "Peers",
        }
    }
}

/// Interactive actions embedded inside detail panes and transcript rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DetailActionKind {
    OpenBoard(Option<String>),
    OpenChat(Option<String>),
    PinThread {
        thread_id: String,
        pinned: bool,
    },
    ArchiveThread {
        thread_id: String,
        archived: bool,
    },
    ToggleTasksDrawer,
    ToggleTaskDrawerItem(String),
    ToggleTriggersDrawer,
    ApproveTask {
        task_id: String,
        expected_revision: i64,
        report_id: Option<String>,
    },
    ReworkTask {
        task_id: String,
    },
    CancelTask {
        task_id: String,
        expected_revision: i64,
    },
    ToggleMemorySection,
    ForgetMemory {
        scope: String,
        key: String,
        revision: Option<i64>,
    },
    ToggleRunCollapse(usize),
    ToggleStepInline {
        run_seq: usize,
        step_id: String,
    },
    ToggleProcessExecutorGroup(String),
    ToggleProcessSessionInline {
        run_seq: usize,
        step_id: String,
    },
    OpenStepFullInspector {
        run_seq: usize,
        step_id: String,
    },
    ActivateDirectAgent {
        target_kind: String,
        target_id: String,
        session_id: Option<String>,
        label: String,
    },
    ToggleFullReport(String),
    ToggleAck(String),
    ToggleDecision(String),
    ToggleReportProgress(String),
    ToggleExecutorLane(String),
    JumpToRunTrace(usize),
    CloseInspector,
    LoadOlderInspector {
        kind: String,
        session_id: String,
        cursor: String,
    },
    RetryUnconfirmed(String),
    DismissUnconfirmed(String),
    DismissHelper(String),
    ToggleToolCard {
        scope: String,
        card_idx: usize,
    },
    ToggleToolStep {
        scope: String,
        step_idx: usize,
    },
    ToggleAutomationPrompt {
        scope: String,
        item_idx: usize,
    },
    ToggleUserMessage(String),
    OpenMermaid {
        source: MermaidSource,
        index: usize,
    },
    ChatReplyQuote {
        target_id: String,
    },
    StartReply {
        message_id: String,
        thread_id: Option<String>,
        label: String,
        preview: String,
    },
    JumpToLatest,
    JumpToLatestProcess,
}

impl DetailActionKind {
    /// Returns `true` for state-mutating / destructive actions whose inline hit
    /// rectangles must never be registered if horizontally clipped at viewport edges.
    pub fn is_write_action(&self) -> bool {
        matches!(
            self,
            Self::ApproveTask { .. }
                | Self::ReworkTask { .. }
                | Self::CancelTask { .. }
                | Self::ForgetMemory { .. }
                | Self::ArchiveThread { .. }
                | Self::PinThread { .. }
                | Self::RetryUnconfirmed(_)
                | Self::DismissUnconfirmed(_)
                | Self::DismissHelper(_)
        )
    }

    /// Stable focus key for safe, non-mutating keyboard-navigable controls in `RESULTS`.
    /// Strictly excludes all write / destructive actions.
    pub fn safe_focus_key(&self) -> Option<String> {
        match self {
            Self::ToggleExecutorLane(k) => Some(format!("exec:{k}")),
            Self::ToggleAck(k) => Some(format!("ack:{k}")),
            Self::ToggleDecision(k) => Some(format!("dec:{k}")),
            Self::ToggleReportProgress(k) => Some(format!("prog:{k}")),
            Self::ToggleFullReport(k) => Some(format!("full:{k}")),
            Self::ToggleUserMessage(k) => Some(format!("user:{k}")),
            Self::ToggleTasksDrawer => Some("drawer:tasks".to_owned()),
            Self::ToggleTaskDrawerItem(k) => Some(format!("task:{k}")),
            Self::ToggleTriggersDrawer => Some("drawer:triggers".to_owned()),
            Self::ToggleMemorySection => Some("drawer:memory".to_owned()),
            Self::JumpToRunTrace(seq) => Some(format!("trace:{seq}")),
            Self::OpenMermaid { source, index } => Some(format!("mermaid:{source:?}:{index}")),
            Self::ToggleToolCard { scope, card_idx } => {
                Some(format!("tool-card:{scope}:{card_idx}"))
            }
            Self::ToggleToolStep { scope, step_idx } => {
                Some(format!("tool-step:{scope}:{step_idx}"))
            }
            Self::ToggleAutomationPrompt { scope, item_idx } => {
                Some(format!("auto-prompt:{scope}:{item_idx}"))
            }
            Self::LoadOlderInspector {
                kind,
                session_id,
                cursor,
            } => Some(format!("older:{kind}:{session_id}:{cursor}")),
            _ => None,
        }
    }
}

/// Screen hit targets rebuilt cleanly on every frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HitTarget {
    SwitchMode(UiMode),
    FlowFilterInput,
    FlowPinnedChat,
    FlowFilter(usize),
    FlowListRow(usize),
    FlowBackToList,
    DetailAction(DetailActionKind),
    ResultsViewport,
    HeaderDrawerViewport,
    ProcessViewport,
    ProcessPaneDivider,
    ProcessPaneToggleCollapse,
    ProcessPaneToggleExpand,
    ProcessSetFilter(ProcessFilter),
    ProcessToggleCollapseAll,
    SlashPaletteMask,
    SlashPaletteItem(usize),
    BoardDetailLeftViewport,
    BoardDetailRightViewport,
    ComposerClearDirectAgent,
    ComposerClearReply,
    ComposerRestoreRejectedConflict(usize),
    ComposerDismissRejectedConflict(usize),
    ComposerArea,
    BoardProject(usize),
    BoardSearchToggle,
    BoardColumnTask { col: usize, row: usize },
    BoardViewInThreads(String),
    ChatSearchToggle,
    ChatSearchInput,
    ChatSearchHit(usize),
    ChatReturnBack,
    ChatViewport,
    MermaidToggleSource,
    MermaidClose,
}

/// Per-frame clickable target registry (cleared before every `draw`).
#[derive(Default, Debug)]
pub struct HitMap {
    entries: Vec<(Rect, HitTarget)>,
}

impl HitMap {
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn push(&mut self, rect: Rect, target: HitTarget) {
        if !rect.is_empty() {
            self.entries.push((rect, target));
        }
    }

    /// Last-registered overlapping target wins so inline buttons override their container.
    pub fn hit(&self, col: u16, row: u16) -> Option<HitTarget> {
        let pos = (col, row).into();
        self.entries
            .iter()
            .rev()
            .find(|(rect, _)| rect.contains(pos))
            .map(|(_, target)| target.clone())
    }

    pub fn find_rect(&self, pred: impl Fn(&HitTarget) -> bool) -> Option<Rect> {
        self.entries
            .iter()
            .rev()
            .find(|(_, target)| pred(target))
            .map(|(rect, _)| *rect)
    }
}

/// Document-row-relative clickable span inside a [`RenderedDoc`].
#[derive(Clone, Debug)]
pub struct InlineAction {
    pub row: usize,
    pub col_start: usize,
    pub col_end: usize,
    pub action: DetailActionKind,
}

/// Active quote-reply target attached to the Composer (`↩ Reply to <label>: "<preview>"`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplyTarget {
    pub message_id: String,
    pub thread_id: Option<String>,
    pub label: String,
    pub preview: String,
}

/// Optional per-line copy-selection metadata used when splicing nested subdocs
/// behind tree rails (`│   ` / `    `) so mouse selection skips outer rails,
/// inner card rails, and chrome spans cleanly.
#[derive(Clone, Debug, Default)]
pub struct LineChrome {
    pub content: Option<std::ops::Range<u16>>,
    pub is_blank_separator: bool,
}

/// Pure styled document rendered inside any scrollable detail/transcript viewport.
#[derive(Clone, Debug, Default)]
pub struct RenderedDoc {
    pub lines: Vec<Line<'static>>,
    pub line_chrome: Vec<LineChrome>,
    pub mermaid_blocks: Vec<String>,
    pub mermaid_rows: Vec<(usize, usize)>,
    pub inline_actions: Vec<InlineAction>,
    pub highlighted_row: Option<usize>,
    pub fold_defaults: HashMap<String, bool>,
    /// Rendered row spans `[start_row, end_row)` for every public replyable message
    /// (User / Ack / Decision / Final; strictly excluding Direct Runs).
    pub reply_message_spans: Vec<(usize, usize, ReplyTarget)>,
}

impl RenderedDoc {
    pub fn push_blank(&mut self) {
        if !self.lines.is_empty()
            && !self
                .lines
                .last()
                .is_some_and(|line| line.spans.is_empty() || line.to_string().trim().is_empty())
        {
            self.lines.push(Line::default());
            self.line_chrome.push(LineChrome {
                content: None,
                is_blank_separator: true,
            });
        }
    }

    /// Normalizes trailing whitespace lines to strictly one blank line when `self`
    /// is non-empty, preventing both missing gaps and double blank lines.
    pub fn ensure_single_blank(&mut self) {
        while self
            .lines
            .last()
            .is_some_and(|line| line.spans.is_empty() || line.to_string().trim().is_empty())
        {
            self.lines.pop();
            self.line_chrome.pop();
        }
        if !self.lines.is_empty() {
            self.lines.push(Line::default());
            self.line_chrome.push(LineChrome {
                content: None,
                is_blank_separator: true,
            });
        }
    }

    pub fn push_line(&mut self, line: Line<'static>) {
        self.lines.push(line);
        self.line_chrome.push(LineChrome::default());
    }

    pub fn push_chrome(&mut self, line: Line<'static>) {
        self.lines.push(rails::chrome(line));
        self.line_chrome.push(LineChrome::default());
    }

    pub fn push_line_with_chrome(&mut self, line: Line<'static>, chrome: LineChrome) {
        self.lines.push(line);
        self.line_chrome.push(chrome);
    }

    /// Copyable cell range for `row`, honoring explicit `line_chrome` overrides
    /// (from spliced subdocuments) before falling back to `rails::content_cells`.
    pub fn content_cells(&self, row: usize) -> std::ops::Range<u16> {
        if let Some(meta) = self.line_chrome.get(row)
            && let Some(range) = meta.content.clone()
        {
            return range;
        }
        self.lines
            .get(row)
            .map(rails::content_cells)
            .unwrap_or(0..0)
    }

    pub fn is_blank_separator(&self, row: usize) -> bool {
        self.line_chrome
            .get(row)
            .is_some_and(|m| m.is_blank_separator)
    }

    pub fn push_inline_action(
        &mut self,
        row: usize,
        col_start: usize,
        col_end: usize,
        action: DetailActionKind,
    ) {
        if col_end > col_start {
            self.inline_actions.push(InlineAction {
                row,
                col_start,
                col_end,
                action,
            });
        }
    }

    pub fn push_reply_message_span(
        &mut self,
        start_row: usize,
        end_row: usize,
        target: ReplyTarget,
    ) {
        if end_row > start_row {
            self.reply_message_spans.push((start_row, end_row, target));
        }
    }

    /// Tags every [`DetailActionKind::OpenMermaid`] inside this document with
    /// its owning [`MermaidSource`] so clicks always open the right diagram.
    pub fn with_mermaid_source(mut self, source: MermaidSource) -> Self {
        self.set_mermaid_source(source);
        self
    }

    pub fn set_mermaid_source(&mut self, source: MermaidSource) {
        for act in &mut self.inline_actions {
            if let DetailActionKind::OpenMermaid { source: slot, .. } = &mut act.action {
                *slot = source;
            }
        }
    }

    /// Concatenates `other` onto `self`, preserving and remapping `line_chrome`,
    /// `mermaid_blocks`, `mermaid_rows`, and `inline_actions` row & Mermaid
    /// index offsets losslessly (used for narrow single-column Board detail).
    pub fn append_doc(&mut self, other: RenderedDoc) {
        let base_row = self.lines.len();
        let mermaid_offset = self.mermaid_blocks.len();
        self.line_chrome.resize(base_row, LineChrome::default());

        let added_len = other.lines.len();
        self.lines.extend(other.lines);
        let mut other_chrome = other.line_chrome;
        other_chrome.resize(added_len, LineChrome::default());
        self.line_chrome.extend(other_chrome);

        self.mermaid_blocks.extend(other.mermaid_blocks);
        for (row, idx) in other.mermaid_rows {
            self.mermaid_rows
                .push((base_row + row, mermaid_offset + idx));
        }
        for mut act in other.inline_actions {
            act.row += base_row;
            if let DetailActionKind::OpenMermaid { index, .. } = &mut act.action {
                *index += mermaid_offset;
            }
            self.inline_actions.push(act);
        }
        self.fold_defaults.extend(other.fold_defaults);
    }
}

/// Scrollable document viewport with tracked scrollbar, auto-follow tail mode,
/// jump-to-latest pill, inline button hit registration, and lossless mouse drag selection.
#[derive(Clone, Debug, Default)]
pub struct DocViewport {
    pub doc: RenderedDoc,
    pub scroll_top: usize,
    pub following: bool,
    pub allow_follow: bool,
    pub jump_label_active: bool,
    pub area: Rect,
    pub scrollbar: Option<ScrollbarGeom>,
    pub selection_anchor: Option<(usize, u16)>,
    pub selection_end: Option<(usize, u16)>,
    pub dragging_scrollbar: Option<usize>,
}

impl DocViewport {
    /// Replaces the displayed document. When `allow_follow` is `false` (static
    /// overview, Board detail, or finished Inspector), tail-following is
    /// strictly disabled instead of inheriting `following = true` from a prior
    /// streaming document.
    pub fn set_doc(&mut self, doc: RenderedDoc, allow_follow: bool) {
        self.doc = doc;
        self.sync_follow(allow_follow);
    }

    /// Updates tail-following and clamps `scroll_top` without replacing `self.doc`.
    pub fn sync_follow(&mut self, allow_follow: bool) {
        self.allow_follow = allow_follow;
        if !allow_follow {
            self.following = false;
            self.clamp_scroll();
        } else if self.following {
            self.jump_to_bottom();
        } else {
            self.clamp_scroll();
        }
    }

    pub fn visible_content_rows(&self) -> usize {
        let height = usize::from(self.area.height);
        if self.jump_label_active && height > 1 {
            height - 1
        } else {
            height
        }
    }

    pub fn max_scroll(&self) -> usize {
        self.doc
            .lines
            .len()
            .saturating_sub(usize::from(self.area.height))
    }

    pub fn clamp_scroll(&mut self) {
        let max = self.max_scroll();
        if self.scroll_top > max {
            self.scroll_top = max;
        }
    }

    pub fn scroll_by(&mut self, delta: isize) {
        let max = self.max_scroll();
        let next = self.scroll_top.saturating_add_signed(delta).min(max);
        self.scroll_top = next;
        self.following = self.allow_follow && next >= max;
    }

    pub fn jump_to_top(&mut self) {
        self.scroll_top = 0;
        self.following = self.allow_follow && self.max_scroll() == 0;
    }

    pub fn jump_to_bottom(&mut self) {
        self.scroll_top = self.max_scroll();
        self.following = self.allow_follow;
    }

    pub fn jump_to_row(&mut self, row: usize) {
        let max = self.max_scroll();
        self.scroll_top = row.saturating_sub(2).min(max);
        self.following = self.allow_follow && self.scroll_top >= max;
    }

    pub fn has_selection(&self) -> bool {
        matches!((self.selection_anchor, self.selection_end), (Some(a), Some(b)) if a != b)
    }

    pub fn clear_selection(&mut self) {
        self.selection_anchor = None;
        self.selection_end = None;
    }

    fn content_bottom_y(&self) -> u16 {
        if self.jump_label_active && self.area.height > 1 {
            self.area.bottom().saturating_sub(1)
        } else {
            self.area.bottom()
        }
    }

    pub fn screen_to_doc(&self, col: u16, row: u16) -> Option<(usize, u16)> {
        if !self.area.contains((col, row).into())
            || row >= self.content_bottom_y()
            || self.doc.lines.is_empty()
        {
            return None;
        }
        let rel_row = usize::from(row - self.area.y);
        let doc_row = (self.scroll_top + rel_row).min(self.doc.lines.len().saturating_sub(1));
        let rel_col = col.saturating_sub(self.area.x);
        Some((doc_row, rel_col))
    }

    pub fn start_selection(&mut self, col: u16, row: u16) {
        if let Some(pt) = self.screen_to_doc(col, row) {
            self.selection_anchor = Some(pt);
            self.selection_end = Some(pt);
        }
    }

    pub fn update_selection(&mut self, col: u16, row: u16) {
        if self.selection_anchor.is_none() || self.doc.lines.is_empty() {
            return;
        }
        let bottom = self.content_bottom_y().saturating_sub(1).max(self.area.y);
        let clamped_row = row.clamp(self.area.y, bottom);
        let clamped_col = col.clamp(self.area.x, self.area.right().saturating_sub(1));
        let rel_row = usize::from(clamped_row.saturating_sub(self.area.y));
        let doc_row = (self.scroll_top + rel_row).min(self.doc.lines.len().saturating_sub(1));
        let rel_col = clamped_col.saturating_sub(self.area.x);
        self.selection_end = Some((doc_row, rel_col));
    }

    pub fn normalized_selection(&self) -> Option<((usize, u16), (usize, u16))> {
        let a = self.selection_anchor?;
        let b = self.selection_end?;
        if a == b {
            return None;
        }
        if a <= b { Some((a, b)) } else { Some((b, a)) }
    }

    /// Extracts lossless text from the active drag selection, skipping rails and chrome.
    pub fn selected_text(&self) -> Option<String> {
        let ((start_row, start_col), (end_row, end_col)) = self.normalized_selection()?;
        let last = end_row.min(self.doc.lines.len().saturating_sub(1));
        let mut out = Vec::new();
        for row in start_row..=last {
            let line = &self.doc.lines[row];
            let content = self.doc.content_cells(row);
            if content.is_empty() {
                if (line.spans.is_empty() || self.doc.is_blank_separator(row)) && !out.is_empty() {
                    out.push(String::new());
                }
                continue;
            }
            let from = if row == start_row {
                start_col.max(content.start)
            } else {
                content.start
            };
            let to = if row == end_row {
                end_col.min(content.end)
            } else {
                content.end
            };
            if from < to {
                out.push(slice_line_cells(line, from, to));
            }
        }
        while out.last().is_some_and(String::is_empty) {
            out.pop();
        }
        let joined = out.join("\n");
        (!joined.is_empty()).then_some(joined)
    }

    /// First Mermaid block strictly visible inside the current content rows
    /// (excluding any detached-tail Jump pill row). Never falls back off-screen.
    pub fn visible_mermaid_index(&self) -> Option<usize> {
        let visible = self.visible_content_rows();
        if visible == 0 {
            return None;
        }
        let end = self.scroll_top + visible;
        self.doc
            .mermaid_rows
            .iter()
            .find(|&&(row, _)| row >= self.scroll_top && row < end)
            .map(|&(_, idx)| idx)
    }

    /// First safe, strictly visible actionable inline control in the current
    /// viewport (excluding any Jump pill row). Never falls back off-screen and
    /// never triggers destructive / retry actions (`RetryUnconfirmed`,
    /// `DismissUnconfirmed`, `DismissHelper`) via global `Enter`.
    pub fn visible_primary_action(&self) -> Option<DetailActionKind> {
        let visible = self.visible_content_rows();
        if visible == 0 {
            return None;
        }
        let end = self.scroll_top + visible;
        let is_safe_primary = |a: &InlineAction| !a.action.is_write_action();
        let visible_iter = || {
            self.doc
                .inline_actions
                .iter()
                .filter(|a| a.row >= self.scroll_top && a.row < end && is_safe_primary(a))
        };
        if let Some(act) = visible_iter().find(|a| {
            matches!(
                a.action,
                DetailActionKind::ToggleToolCard { .. } | DetailActionKind::ToggleToolStep { .. }
            )
        }) {
            return Some(act.action.clone());
        }
        if let Some(act) = visible_iter().find(|a| {
            matches!(
                a.action,
                DetailActionKind::ToggleExecutorLane(_)
                    | DetailActionKind::ToggleAck(_)
                    | DetailActionKind::ToggleDecision(_)
                    | DetailActionKind::ToggleReportProgress(_)
                    | DetailActionKind::ToggleFullReport(_)
                    | DetailActionKind::ToggleUserMessage(_)
                    | DetailActionKind::LoadOlderInspector { .. }
            )
        }) {
            return Some(act.action.clone());
        }
        visible_iter().next().map(|a| a.action.clone())
    }

    /// Returns all safe, keyboard-navigable actions in strict document `(row, col_start)` order,
    /// including fold controls, Trace jumps, and Mermaid previews without Mermaid preemption.
    pub fn safe_actions_in_doc_order(&self) -> Vec<(usize, String, DetailActionKind)> {
        let mut items: Vec<(usize, usize, String, DetailActionKind)> = self
            .doc
            .inline_actions
            .iter()
            .filter_map(|a| {
                let key = a.action.safe_focus_key()?;
                Some((a.row, a.col_start, key, a.action.clone()))
            })
            .collect();
        items.sort_by_key(|(row, col, _, _)| (*row, *col));
        let mut out: Vec<(usize, String, DetailActionKind)> = Vec::with_capacity(items.len());
        for (row, _, key, act) in items {
            if out.last().is_some_and(|(r, k, _)| *r == row && *k == key) {
                continue;
            }
            out.push((row, key, act));
        }
        out
    }

    /// Finds a safe action by its [`DetailActionKind::safe_focus_key`].
    pub fn find_safe_action_by_key(&self, focus_key: &str) -> Option<(usize, DetailActionKind)> {
        self.safe_actions_in_doc_order()
            .into_iter()
            .find(|(_, k, _)| k == focus_key)
            .map(|(row, _, act)| (row, act))
    }

    /// Returns the first safe action strictly visible inside the current content viewport
    /// ordered by document row (Mermaid participates on equal footing with fold controls).
    pub fn first_visible_safe_action(&self) -> Option<(usize, String, DetailActionKind)> {
        let visible = self.visible_content_rows();
        if visible == 0 {
            return None;
        }
        let end = self.scroll_top + visible;
        self.safe_actions_in_doc_order()
            .into_iter()
            .find(|(row, _, _)| *row >= self.scroll_top && *row < end)
    }

    /// Minimally adjusts `scroll_top` so `row` is visible inside the viewport.
    pub fn ensure_row_visible(&mut self, row: usize) {
        let visible = self.visible_content_rows();
        if visible == 0 {
            return;
        }
        self.following = false;
        if row < self.scroll_top {
            self.scroll_top = row;
        } else if row >= self.scroll_top + visible {
            self.scroll_top = (row + 1).saturating_sub(visible);
        }
        self.clamp_scroll();
    }

    #[allow(clippy::too_many_arguments)]
    pub fn render(
        &mut self,
        buf: &mut Buffer,
        area: Rect,
        scrollbar_x: u16,
        show_jump_label: bool,
        theme: &ThemeBundle,
        hits: &mut HitMap,
        viewport_target: HitTarget,
    ) {
        self.area = area;
        self.scrollbar = None;
        self.jump_label_active = false;
        if area.is_empty() {
            return;
        }
        let height = usize::from(area.height);
        let total = self.doc.lines.len();
        let is_process_vp = viewport_target == HitTarget::ProcessViewport;
        if self.following && self.allow_follow {
            self.scroll_top = total.saturating_sub(height);
        } else {
            self.clamp_scroll();
        }

        hits.push(area, viewport_target);

        let selection = self.normalized_selection();
        let jump_active = show_jump_label && !self.following && total > height;
        self.jump_label_active = jump_active;
        let visible_rows = if jump_active && height > 1 {
            height - 1
        } else {
            height
        };

        for rel in 0..visible_rows {
            let doc_row = self.scroll_top + rel;
            let Some(line) = self.doc.lines.get(doc_row) else {
                break;
            };
            let y = area.y + rel as u16;
            if let Some(((s_row, s_col), (e_row, e_col))) = selection
                && (s_row..=e_row).contains(&doc_row)
            {
                let content = self.doc.content_cells(doc_row);
                if !content.is_empty() {
                    let from = if doc_row == s_row {
                        s_col.max(content.start)
                    } else {
                        content.start
                    };
                    let to = if doc_row == e_row {
                        e_col.min(content.end)
                    } else {
                        content.end
                    };
                    if from < to {
                        let hl = highlight_line(line, from, to);
                        buf.set_line(area.x, y, &hl, area.width);
                    } else {
                        buf.set_line(area.x, y, line, area.width);
                    }
                } else {
                    buf.set_line(area.x, y, line, area.width);
                }
            } else {
                buf.set_line(area.x, y, line, area.width);
                if self.doc.highlighted_row == Some(doc_row) {
                    buf.set_style(
                        Rect::new(area.x, y, area.width, 1),
                        theme.styles.selection(),
                    );
                }
            }

            // Register inline interactive hits for visible row.
            // Defense-in-depth (H1): never register a write/mutating action if
            // its rendered span was horizontally clipped by the viewport edge.
            let area_w = usize::from(area.width);
            for act in &self.doc.inline_actions {
                if act.row == doc_row {
                    if act.action.is_write_action() && act.col_end > area_w {
                        continue;
                    }
                    let start = (act.col_start as u16).min(area.width);
                    let end = (act.col_end as u16).min(area.width);
                    if end > start {
                        hits.push(
                            Rect::new(area.x + start, y, end - start, 1),
                            HitTarget::DetailAction(act.action.clone()),
                        );
                    }
                }
            }
        }

        if jump_active
            && let Some(pill_rect) = scrollbar::draw_jump_label_buf(buf, area, theme.styles)
        {
            let jump_act = if is_process_vp {
                DetailActionKind::JumpToLatestProcess
            } else {
                DetailActionKind::JumpToLatest
            };
            hits.push(pill_rect, HitTarget::DetailAction(jump_act));
        }

        let geom = ScrollbarGeom {
            origin_y: area.y,
            height,
            total,
            top: self.scroll_top,
            scrollbar_x,
        };
        if let Some(thumb) = geom.thumb() {
            scrollbar::draw_scrollbar(buf, scrollbar_x, area.y, height, thumb, theme.styles);
            self.scrollbar = Some(geom);
        }
    }
}

fn slice_line_cells(line: &Line<'_>, from: u16, to: u16) -> String {
    let mut col = 0u16;
    let mut out = String::new();
    for span in &line.spans {
        for g in span.content.graphemes(true) {
            let w = (wrap::width(g) as u16).max(1);
            if col + w > from && col < to {
                out.push_str(g);
            }
            col = col.saturating_add(w);
            if col >= to {
                return out.trim_end().to_owned();
            }
        }
    }
    out.trim_end().to_owned()
}

/// Top-level frame geometry: Row 0 header, Row 1 full-width rule (when height >= 4),
/// body rows, Row H-1 footer, with 1-col horizontal breathing margin.
#[derive(Clone, Copy, Debug)]
pub struct FrameChrome {
    pub header: Rect,
    pub header_rule: Rect,
    pub top_area: Rect,
    pub body: Rect,
    pub footer: Rect,
    pub scrollbar_x: u16,
}

pub fn split_chrome(area: Rect) -> FrameChrome {
    let margin = u16::from(area.width >= 6);
    let content_x = area.x + margin;
    let content_w = area.width.saturating_sub(margin * 2);
    let scrollbar_x = area.right().saturating_sub(1);

    if area.height < 3 {
        return FrameChrome {
            header: Rect::new(content_x, area.y, content_w, area.height.min(1)),
            header_rule: Rect::default(),
            top_area: Rect::new(content_x, area.y, content_w, area.height),
            body: Rect::default(),
            footer: Rect::default(),
            scrollbar_x,
        };
    }
    let top_rows = chrome::top_chrome_rows(area.height);
    FrameChrome {
        header: Rect::new(content_x, area.y, content_w, 1),
        header_rule: if top_rows >= 2 {
            Rect::new(content_x, area.y + 1, content_w, 1)
        } else {
            Rect::default()
        },
        top_area: Rect::new(content_x, area.y, content_w, area.height),
        body: Rect::new(
            content_x,
            area.y + top_rows,
            content_w,
            area.height.saturating_sub(top_rows + 1),
        ),
        footer: Rect::new(content_x, area.bottom() - 1, content_w, 1),
        scrollbar_x,
    }
}

/// Renders the flat 2-row native top bar (V8):
/// - Workspace mode: 2 clean domain tabs (`[Threads N · ◆M] │  Board`)
///   + right-aligned `chrome::fitted_hints`
///   + full-width `chrome::draw_rule` on Row 1.
/// - Read-only Board mode: native `chrome::sidebar_chrome_buf` title + hints + rule.
#[allow(clippy::too_many_arguments)]
pub fn draw_top_bar(
    buf: &mut Buffer,
    frame_chrome: &FrameChrome,
    readonly_board: bool,
    board_scope: Option<&str>,
    readonly_board_counts: Option<(i64, i64, i64, i64)>,
    mode: UiMode,
    threads_total: usize,
    needs_you_count: i64,
    top_hints: &[(&str, &str)],
    topbar_focused: bool,
    theme: &ThemeBundle,
    hits: &mut HitMap,
) {
    let area = frame_chrome.header;
    if area.is_empty() {
        return;
    }
    if readonly_board {
        let scope = board_scope.unwrap_or("All projects");
        let title = if let Some((total, done, backlog, cancelled)) = readonly_board_counts
            && total > 0
        {
            let committed = (total - backlog - cancelled).max(0);
            format!("SuperAgent Board · {scope} · Done {done}/{committed}")
        } else {
            format!("SuperAgent Board · {scope}")
        };
        chrome::sidebar_chrome_buf(buf, frame_chrome.top_area, theme.styles, &title, top_hints);
        return;
    }

    if !frame_chrome.header_rule.is_empty() {
        chrome::draw_rule(
            buf,
            frame_chrome.header_rule.x,
            frame_chrome.header_rule.y,
            frame_chrome.header_rule.width,
            topbar_focused,
            theme.styles,
        );
    }

    let mut threads_full = if threads_total > 0 {
        format!("Threads {threads_total}")
    } else {
        "Threads".to_owned()
    };
    if needs_you_count > 0 {
        threads_full.push_str(&format!(" · ◆{needs_you_count}"));
    }

    let full_width = (wrap::width(&threads_full) + 2)
        + 3
        + (wrap::width("Board") + 2)
        + usize::from(topbar_focused);
    let threads_label = if full_width <= usize::from(area.width) {
        threads_full.as_str()
    } else {
        "Threads"
    };

    let y = area.y;
    let mut x = area.x;
    if x < area.right() {
        let active = mode == UiMode::Threads;
        let tab_start = x;
        if topbar_focused && active && x < area.right() {
            let marker = Span::styled("▸", theme.styles.accent().add_modifier(Modifier::BOLD));
            buf.set_span(x, y, &marker, 1);
            x = x.saturating_add(1);
        }
        if x < area.right() {
            let span = chrome::tab_span(threads_label, active, theme.styles);
            let w = wrap::width(&span.content).min(usize::from(area.right() - x)) as u16;
            buf.set_span(x, y, &span, w);
            x = x.saturating_add(w);
        }
        hits.push(
            Rect::new(tab_start, y, x.saturating_sub(tab_start), 1),
            HitTarget::SwitchMode(UiMode::Threads),
        );
    }

    if x.saturating_add(3) <= area.right() {
        let sep = Span::styled(" │ ", theme.styles.faint());
        buf.set_span(x, y, &sep, 3);
        x = x.saturating_add(3);
    }

    if x < area.right() {
        let active = mode == UiMode::Board;
        let tab_start = x;
        if topbar_focused && active && x < area.right() {
            let marker = Span::styled("▸", theme.styles.accent().add_modifier(Modifier::BOLD));
            buf.set_span(x, y, &marker, 1);
            x = x.saturating_add(1);
        }
        if x < area.right() {
            let span = chrome::tab_span("Board", active, theme.styles);
            let w = wrap::width(&span.content).min(usize::from(area.right() - x)) as u16;
            buf.set_span(x, y, &span, w);
            x = x.saturating_add(w);
        }
        hits.push(
            Rect::new(tab_start, y, x.saturating_sub(tab_start), 1),
            HitTarget::SwitchMode(UiMode::Board),
        );
    }

    let room = usize::from(area.right().saturating_sub(x.saturating_add(2)));
    if room > 0 && !top_hints.is_empty() {
        let hints_line = chrome::fitted_hints(top_hints, room, theme.styles);
        let hw = (hints_line.width() as u16).min(area.right().saturating_sub(x));
        if hw > 0 {
            let hx = area.right().saturating_sub(hw);
            buf.set_line(hx, y, &hints_line, hw);
            if mode == UiMode::Threads {
                let rendered = hints_line.to_string();
                if let Some(byte_idx) = rendered.find("/ search") {
                    let prefix_w = wrap::width(&rendered[..byte_idx]) as u16;
                    let token_w = wrap::width("/ search") as u16;
                    let sx = hx.saturating_add(prefix_w);
                    if sx.saturating_add(token_w) <= area.right() {
                        hits.push(Rect::new(sx, y, token_w, 1), HitTarget::ChatSearchToggle);
                    }
                }
            }
        }
    }
}

/// Renders Row H-1 standard `minicore-tui` split footer via `chrome::draw_split_footer_buf`.
pub fn draw_footer(
    buf: &mut Buffer,
    area: Rect,
    left_spans: Vec<Span<'static>>,
    right_spans: Vec<Span<'static>>,
) {
    chrome::draw_split_footer_buf(buf, area, left_spans, right_spans);
}

/// Draws sanitized, clipped text at `(x, y)` up to `max_w` cells; returns written cell width.
pub fn set_text_clipped(
    buf: &mut Buffer,
    x: u16,
    y: u16,
    max_w: u16,
    text: &str,
    style: Style,
) -> u16 {
    if max_w == 0 || x >= buf.area.right() || y >= buf.area.bottom() {
        return 0;
    }
    let clean = wrap::sanitize(text);
    let clipped = wrap::truncate(&clean, usize::from(max_w));
    let w = (wrap::width(&clipped) as u16).min(max_w);
    buf.set_string(x, y, &clipped, style);
    w
}

/// Draws styled spans clipped to `max_w` cells; returns written cell width.
pub fn set_spans_clipped(
    buf: &mut Buffer,
    x: u16,
    y: u16,
    max_w: u16,
    spans: Vec<Span<'static>>,
) -> u16 {
    if max_w == 0 || x >= buf.area.right() || y >= buf.area.bottom() {
        return 0;
    }
    let clipped = rails::clip(spans, usize::from(max_w));
    let w = (spans_width(&clipped) as u16).min(max_w);
    buf.set_line(x, y, &Line::from(clipped), max_w);
    w
}

/// Formats epoch milliseconds as `HH:MM` using the pre-resolved [`TimeZone`]
/// (strictly zero filesystem I/O on the rendering path).
pub fn format_time_hhmm(ms: i64, tz: &TimeZone) -> String {
    let Ok(ts) = jiff::Timestamp::from_millisecond(ms) else {
        return "--:--".to_owned();
    };
    ts.to_zoned(tz.clone()).strftime("%H:%M").to_string()
}

/// Formats epoch milliseconds as a compact relative duration (`now`, `5m`, `2h`, `3d`)
/// against cached `now_ms`, falling back to `HH:MM` when out of range (strictly zero I/O).
pub fn format_relative_time(ms: i64, now_ms: i64, tz: &TimeZone) -> String {
    if ms <= 0 || now_ms <= 0 {
        return format_time_hhmm(ms, tz);
    }
    let diff_ms = now_ms - ms;
    if !(-60_000..=365 * 86_400_000).contains(&diff_ms) {
        return format_time_hhmm(ms, tz);
    }
    if diff_ms < 60_000 {
        "now".to_owned()
    } else if diff_ms < 3_600_000 {
        format!("{}m", diff_ms / 60_000)
    } else if diff_ms < 86_400_000 {
        format!("{}h", diff_ms / 3_600_000)
    } else {
        format!("{}d", diff_ms / 86_400_000)
    }
}

/// Compact duration formatting (`450ms`, `38s`, `2m15s`, `1h5m`).
pub fn format_duration_ms(ms: u64) -> String {
    if ms < 1_000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{}s", ms / 1_000)
    } else if ms < 3_600_000 {
        let mins = ms / 60_000;
        let secs = (ms % 60_000) / 1_000;
        if secs == 0 {
            format!("{mins}m")
        } else {
            format!("{mins}m{secs}s")
        }
    } else {
        let hours = ms / 3_600_000;
        let mins = (ms % 3_600_000) / 60_000;
        format!("{hours}h{mins}m")
    }
}

/// Formats remaining retention TTL (`6d left`, `14h left`, `expiring soon`, `expired`).
pub fn format_ttl_remaining(expires_at: i64, now_ms: i64) -> String {
    let rem = expires_at.saturating_sub(now_ms);
    if rem <= 0 {
        "expired".to_owned()
    } else if rem < 3_600_000 {
        let mins = (rem / 60_000).max(1);
        format!("{mins}m left")
    } else if rem < 86_400_000 {
        format!("{}h left", (rem / 3_600_000).max(1))
    } else {
        format!("{}d left", (rem / 86_400_000).max(1))
    }
}

/// Compact token formatting (`420`, `12.4k`, `1.2M`).
pub fn format_tokens(count: u64) -> String {
    if count >= 1_000_000 {
        format!("{:.1}M", count as f64 / 1_000_000.0)
    } else if count >= 1_000 {
        format!("{:.1}k", count as f64 / 1_000.0)
    } else {
        count.to_string()
    }
}

/// Safe short prefix (8 chars) of an ID.
pub fn short_id(id: &str) -> String {
    id.chars().take(8).collect()
}

/// Sanitizes, collapses whitespace/newlines, and truncates to `max_cells`.
pub fn single_line_preview(text: &str, max_cells: usize) -> String {
    let clean = wrap::sanitize(text);
    let collapsed = clean.split_whitespace().collect::<Vec<_>>().join(" ");
    wrap::truncate(&collapsed, max_cells)
}

/// Formats a Router reply `kind` (`"ack"`, `"question"`, `"decision"`, `"final"`, ...)
/// into a consistent English UI label (`"Router · Ack"`, `"Router · Decision"`, `"Router · Final"`).
pub fn format_router_kind_label(kind: Option<&str>) -> String {
    match kind.map(str::trim).filter(|s| !s.is_empty()) {
        Some("ack") => "Router · Ack".to_owned(),
        Some("question" | "decision") => "Router · Decision".to_owned(),
        Some("final" | "reply" | "direct") | None => "Router · Final".to_owned(),
        Some(other) => {
            let mut chars = other.chars();
            match chars.next() {
                Some(first) => {
                    format!("Router · {}{}", first.to_ascii_uppercase(), chars.as_str())
                }
                None => "Router · Final".to_owned(),
            }
        }
    }
}

/// Locates the exact terminal cell column range `(start, end)` of `needle` inside
/// a rendered [`Line`], returning `None` if not found inside a single span.
pub fn find_substring_col_range(line: &Line<'_>, needle: &str) -> Option<(usize, usize)> {
    if needle.is_empty() {
        return None;
    }
    let mut col = 0usize;
    for span in &line.spans {
        if let Some(byte_idx) = span.content.find(needle) {
            let start = col + wrap::width(&span.content[..byte_idx]);
            let end = start + wrap::width(needle);
            return Some((start, end));
        }
        col += wrap::width(&span.content);
    }
    None
}

/// Parses an optional leading `[Project: <scope> | Task: #<short>]` or
/// `[Project: <scope>]` scope prefix from a user message, returning
/// `(Some((scope, optional_task_short)), clean_body)` or `(None, text)`.
pub fn split_scoped_message(text: &str) -> (Option<(String, Option<String>)>, &str) {
    let trimmed = text.trim_start();
    let Some(after_open) = trimmed.strip_prefix("[Project:") else {
        return (None, text);
    };
    let Some(close_idx) = after_open.find(']') else {
        return (None, text);
    };
    let header = &after_open[..close_idx];
    if header.contains('\n') || header.contains('\r') {
        return (None, text);
    }
    let (scope_raw, task_raw) = match header.split_once('|') {
        Some((s, rest)) => (s.trim(), Some(rest.trim())),
        None => (header.trim(), None),
    };
    if scope_raw.is_empty() {
        return (None, text);
    }
    let task_short = task_raw.and_then(|raw| {
        let after_label = raw
            .strip_prefix("Task:")
            .or_else(|| raw.strip_prefix("task:"))
            .unwrap_or(raw)
            .trim();
        let clean = after_label.strip_prefix('#').unwrap_or(after_label).trim();
        (!clean.is_empty()).then(|| clean.to_owned())
    });
    let rest = &after_open[close_idx + 1..];
    let body = rest.trim_start_matches([' ', '\t', '\r', '\n']);
    (Some((scope_raw.to_owned(), task_short)), body)
}

fn strip_parent_message_id_prefix(line: &str) -> &str {
    let trimmed = line.trim_start();
    let after_label = trimmed
        .strip_prefix("父消息 ID：")
        .or_else(|| trimmed.strip_prefix("父消息 ID:"))
        .or_else(|| trimmed.strip_prefix("父消息ID："))
        .or_else(|| trimmed.strip_prefix("父消息ID:"))
        .or_else(|| {
            let prefix = trimmed.get(..18)?;
            prefix
                .eq_ignore_ascii_case("parent message id:")
                .then(|| &trimmed[18..])
        })
        .or_else(|| {
            let prefix = trimmed.get(..18)?;
            prefix
                .eq_ignore_ascii_case("parent_message_id:")
                .then(|| &trimmed[18..])
        });
    let Some(rest) = after_label else {
        return line;
    };
    let rest = rest.trim_start();
    if rest.is_empty() {
        return "";
    }
    let mut tail = match rest.find(char::is_whitespace) {
        Some(idx) => rest[idx..].trim_start(),
        None => return "",
    };
    if let Some(after_paren) = tail.strip_prefix('(')
        && let Some((_, after_close)) = after_paren.split_once(')')
    {
        tail = after_close.trim_start();
    }
    tail.trim_start_matches(['|', '·', '—', '-', ':', '：', ' '])
}

/// Defensively strips historical `<delegation-result ...>` / `</delegation-result>`
/// XML wrappers and leading `父消息 ID：...` metadata from Helper replies.
pub fn strip_delegation_xml(raw: &str) -> String {
    let mut s = raw.trim();
    let owned;
    if let Some(rest) = s.strip_prefix("<delegation-result") {
        if let Some((_, after_gt)) = rest.split_once('>') {
            s = after_gt;
        } else {
            return String::new();
        }
    } else if let Some(start) = s.find("<delegation-result") {
        let before = s[..start].trim_end();
        let tail = &s[start + "<delegation-result".len()..];
        let after = tail.split_once('>').map_or("", |(_, a)| a.trim_start());
        owned = if before.is_empty() {
            after.to_owned()
        } else if after.is_empty() {
            before.to_owned()
        } else {
            format!("{before}\n{after}")
        };
        s = owned.as_str();
    }
    let without_close = match s.rsplit_once("</delegation-result>") {
        Some((before, after)) if after.trim().is_empty() => before.to_owned(),
        Some(_) => s.replace("</delegation-result>", ""),
        None => s.to_owned(),
    };
    let mut lines = Vec::new();
    let mut saw_content = false;
    for line in without_close.lines() {
        let cleaned = strip_parent_message_id_prefix(line);
        if cleaned.trim().is_empty() {
            if saw_content {
                lines.push("");
            }
        } else {
            saw_content = true;
            lines.push(cleaned);
        }
    }
    while lines.last().is_some_and(|l| l.trim().is_empty()) {
        lines.pop();
    }
    lines.join("\n")
}

/// Produces a clean single-line summary for Helper list subtitles after
/// stripping XML wrappers, parent-message metadata, and raw Markdown syntax.
pub fn clean_helper_preview_line(raw: &str, max_cells: usize) -> Option<String> {
    let stripped = strip_delegation_xml(raw);
    let mut parts = Vec::new();
    for line in stripped.lines() {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        let no_heading = t.trim_start_matches('#');
        let t = if no_heading.is_empty() {
            continue;
        } else if no_heading.starts_with(char::is_whitespace) {
            no_heading.trim_start()
        } else {
            t
        };
        let t = t
            .strip_prefix("- ")
            .or_else(|| t.strip_prefix("* "))
            .unwrap_or(t);
        let cleaned = t.replace("**", "").replace('`', "");
        let cleaned = cleaned.trim().trim_end_matches('#').trim();
        if !cleaned.is_empty() {
            parts.push(cleaned.to_owned());
        }
    }
    if parts.is_empty() {
        return None;
    }
    let joined = parts.join(" ");
    let preview = single_line_preview(&joined, max_cells);
    (!preview.trim().is_empty()).then_some(preview)
}

/// Unified status glyph + role color shared across Banner, Flow Lists, Detail Headers, and Board.
pub fn status_glyph_and_style(
    status: &str,
    blocked: bool,
    theme: &ThemeBundle,
) -> (&'static str, Style) {
    if blocked {
        return ("!", theme.styles.failure().add_modifier(Modifier::BOLD));
    }
    match status {
        "blocked" | "failed" | "unknown" | "alert" => {
            ("!", theme.styles.failure().add_modifier(Modifier::BOLD))
        }
        "paused" => ("⏸", theme.styles.warning()),
        "queued" => ("◌", theme.styles.warning()),
        "review" | "waiting" | "pending" | "needs_you" => ("◆", theme.styles.warning()),
        "ended_no_delivery" => ("·", theme.styles.warning()),
        "in_progress" | "running" | "routing" | "dispatched" | "bound" | "claimed" | "active" => {
            ("●", theme.styles.accent())
        }
        "done" | "handled" | "returned" | "completed" | "ready" => ("✓", theme.styles.success()),
        "cancelled" => ("⊘", theme.styles.meta()),
        "ended" | "dismissed" | "backlog" | "expired" | "skipped" => ("·", theme.styles.faint()),
        "todo" => ("○", theme.styles.dim()),
        _ => ("·", theme.styles.dim()),
    }
}

/// Renders Markdown (including `boxmaid` Mermaid diagram previews) into `doc`
/// and registers every clickable `↗ Mermaid preview` line into `doc.mermaid_blocks`.
pub fn append_markdown_to_doc(
    doc: &mut RenderedDoc,
    text: &str,
    width: usize,
    inset: usize,
    base: Style,
    theme: &ThemeBundle,
) {
    // Reserve 3 columns of right-edge breathing clearance before the viewport
    // scrollbar so wide Markdown tables never touch the scrollbar (`┐│`).
    let render_w = width.saturating_sub(inset + 3).max(4);
    let (mut lines, _links) =
        markdown::render_with_links(text, render_w, &theme.styles, base, true);
    while lines
        .last()
        .is_some_and(|line| line.spans.is_empty() || line.to_string().trim().is_empty())
    {
        lines.pop();
    }
    let mut local_mermaid_idx = 0usize;
    for line in lines {
        let row_idx = doc.lines.len();
        let preview_cols = markdown::preview_columns(&line);
        let final_line = if inset == 0 {
            line
        } else {
            rails::indent(line, inset)
        };
        if let Some(cols) = preview_cols
            && let Some(source) = markdown::preview_source(text, local_mermaid_idx)
        {
            let global_idx = doc.mermaid_blocks.len();
            doc.mermaid_blocks.push(source);
            doc.mermaid_rows.push((row_idx, global_idx));
            doc.push_inline_action(
                row_idx,
                cols.start + inset,
                cols.end + inset,
                DetailActionKind::OpenMermaid {
                    source: MermaidSource::ThreadDetail,
                    index: global_idx,
                },
            );
            local_mermaid_idx += 1;
        }
        doc.push_line(final_line);
    }
}

/// Single CommonMark enclosing container layer active when a fenced code block opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FenceContainer {
    Blockquote,
    ListIndent(usize),
}

/// Active fenced code block state tracked during compact-Markdown blank-line
/// protection, including enclosing CommonMark container nesting (`>` blockquotes
/// and list-item content indentation).
struct CompactFenceState {
    ch: char,
    len: usize,
    is_mermaid: bool,
    containers: Vec<FenceContainer>,
    blank_prefix: String,
}

/// Consumes leading spaces/tabs up to `target_cols` visual columns (tabs expand
/// to 4-column stops per CommonMark). Returns `Some(remainder)` if at least
/// `target_cols` columns of leading whitespace were present.
fn consume_indent_cols(s: &str, target_cols: usize) -> Option<&str> {
    if target_cols == 0 {
        return Some(s);
    }
    let mut cols = 0usize;
    for (b_idx, ch) in s.char_indices() {
        match ch {
            ' ' => cols += 1,
            '\t' => cols += 4 - (cols % 4),
            _ => break,
        }
        if cols >= target_cols {
            return Some(&s[b_idx + 1..]);
        }
    }
    None
}

/// Counts leading spaces (with tabs expanded to 4-column stops) and returns
/// `(cols, byte_offset)` before the first non-whitespace byte.
fn leading_ws_cols(s: &str) -> (usize, usize) {
    let mut cols = 0usize;
    let mut idx = 0usize;
    for (b_idx, ch) in s.char_indices() {
        match ch {
            ' ' => {
                cols += 1;
                idx = b_idx + 1;
            }
            '\t' => {
                cols += 4 - (cols % 4);
                idx = b_idx + 1;
            }
            _ => break,
        }
    }
    (cols, idx)
}

/// Strips one optional CommonMark blockquote marker (`0..=3` leading spaces, `>`,
/// optional single space) from `s`.
fn strip_one_blockquote(s: &str) -> Option<(usize, &str)> {
    let (sp, idx) = leading_ws_cols(s);
    if sp > 3 || s.as_bytes().get(idx) != Some(&b'>') {
        return None;
    }
    let after_gt = &s[idx + 1..];
    let rest = after_gt.strip_prefix(' ').unwrap_or(after_gt);
    Some((sp, rest))
}

/// Attempts to strip one CommonMark unordered or ordered list item marker
/// (`0..=3` leading spaces + `-`/`*`/`+` or `1..=9` digits + `.`/`)` + whitespace/EOL).
/// Returns `(content_indent_cols, remainder)` per CommonMark list-item continuation rules.
fn strip_one_list_marker(s: &str) -> Option<(usize, &str)> {
    let (sp, idx) = leading_ws_cols(s);
    if sp > 3 {
        return None;
    }
    let after_sp = &s[idx..];
    let bytes = after_sp.as_bytes();
    let marker_len = if matches!(bytes.first(), Some(b'-' | b'*' | b'+')) {
        1usize
    } else {
        let digits = after_sp.bytes().take_while(u8::is_ascii_digit).count();
        if (1..=9).contains(&digits) && matches!(bytes.get(digits), Some(b'.' | b')')) {
            digits + 1
        } else {
            return None;
        }
    };
    let after_marker = &after_sp[marker_len..];
    if after_marker.is_empty() {
        return Some((sp + marker_len + 1, after_marker));
    }
    let (post_cols, post_idx) = leading_ws_cols(after_marker);
    if post_cols == 0 {
        return None;
    }
    if after_marker[post_idx..].is_empty() {
        return Some((sp + marker_len + 1, &after_marker[post_idx..]));
    }
    if post_cols <= 4 {
        Some((sp + marker_len + post_cols, &after_marker[post_idx..]))
    } else {
        // CommonMark indented-code-in-list rule: >4 spaces after marker means
        // list continuation indent is marker width + 1, leaving >=4 spaces for content.
        let rest = consume_indent_cols(after_marker, 1).unwrap_or(after_marker);
        Some((sp + marker_len + 1, rest))
    }
}

/// Checks whether `line` remains inside all enclosing `containers` of an active
/// fenced code block.
/// - For a blank line (only whitespace after matching blockquote prefixes), list
///   indentation is NOT required per CommonMark; returns `Ok((true, after_bq))`.
/// - For a non-blank line, every `Blockquote` and `ListIndent` layer MUST match;
///   otherwise returns `Err(())`, meaning the enclosing container closed and the
///   fenced code block has terminated before `line`.
fn match_fence_containers<'a>(
    line: &'a str,
    containers: &[FenceContainer],
) -> Result<(bool, &'a str), ()> {
    let mut rest = line;
    let mut idx = 0usize;
    while idx < containers.len() {
        match containers[idx] {
            FenceContainer::Blockquote => {
                let (_, next) = strip_one_blockquote(rest).ok_or(())?;
                rest = next;
            }
            FenceContainer::ListIndent(cols) => {
                if rest.trim().is_empty() {
                    // Blank line inside list item: still requires no deeper blockquotes
                    // after this point (if there are deeper blockquotes, they must match).
                    if containers[idx + 1..]
                        .iter()
                        .any(|c| matches!(c, FenceContainer::Blockquote))
                    {
                        return Err(());
                    }
                    return Ok((true, rest));
                }
                rest = consume_indent_cols(rest, cols).ok_or(())?;
            }
        }
        idx += 1;
    }
    Ok((rest.trim().is_empty(), rest))
}

/// Tracks active enclosing container stack (blockquotes + list continuation
/// indents) across non-fence lines so indented fenced code blocks opened inside
/// a list item (e.g. `- Header\n  ```sh`) inherit their list continuation indent.
fn advance_open_containers(line: &str, active: &[FenceContainer]) -> Vec<FenceContainer> {
    if line.trim().is_empty() {
        return active.to_vec();
    }
    // Keep the maximal prefix of `active` containers still matched by `line`.
    let mut kept = Vec::new();
    let mut rest = line;
    for &c in active {
        match c {
            FenceContainer::Blockquote => {
                if let Some((_, next)) = strip_one_blockquote(rest) {
                    kept.push(c);
                    rest = next;
                } else {
                    break;
                }
            }
            FenceContainer::ListIndent(cols) => {
                if let Some(next) = consume_indent_cols(rest, cols) {
                    kept.push(c);
                    rest = next;
                } else {
                    break;
                }
            }
        }
    }
    // Append any newly opened blockquote or list-item markers on this line.
    loop {
        if let Some((_, next)) = strip_one_blockquote(rest) {
            kept.push(FenceContainer::Blockquote);
            rest = next;
            continue;
        }
        if let Some((indent, next)) = strip_one_list_marker(rest) {
            kept.push(FenceContainer::ListIndent(indent));
            rest = next;
            continue;
        }
        break;
    }
    kept
}

/// Attempts to parse a CommonMark opening code fence (`>= 3` backticks with no
/// backtick in info string, or `>= 3` tildes) from `line`, respecting enclosing
/// `active_containers` and CommonMark's `<= 3` relative indentation limit.
fn parse_compact_fence_open(
    line: &str,
    active_containers: &[FenceContainer],
) -> Option<CompactFenceState> {
    let mut rest = line;
    let mut containers = Vec::new();
    let mut blank_prefix = String::new();

    // First match any continuing outer containers (blockquotes / list items).
    for &c in active_containers {
        match c {
            FenceContainer::Blockquote => {
                if let Some((sp, next)) = strip_one_blockquote(rest) {
                    containers.push(c);
                    blank_prefix.push_str(&" ".repeat(sp));
                    blank_prefix.push_str("> ");
                    rest = next;
                } else {
                    break;
                }
            }
            FenceContainer::ListIndent(cols) => {
                if let Some(next) = consume_indent_cols(rest, cols) {
                    containers.push(c);
                    blank_prefix.push_str(&" ".repeat(cols));
                    rest = next;
                } else {
                    break;
                }
            }
        }
    }

    // Then consume any newly opened blockquote or list-item containers on this line.
    loop {
        if let Some((sp, next)) = strip_one_blockquote(rest) {
            containers.push(FenceContainer::Blockquote);
            blank_prefix.push_str(&" ".repeat(sp));
            blank_prefix.push_str("> ");
            rest = next;
            continue;
        }
        if let Some((indent, next)) = strip_one_list_marker(rest) {
            containers.push(FenceContainer::ListIndent(indent));
            blank_prefix.push_str(&" ".repeat(indent));
            rest = next;
            continue;
        }
        break;
    }

    // CommonMark: opening fence may be indented at most 3 columns inside its container.
    let (rel_sp, rel_idx) = leading_ws_cols(rest);
    if rel_sp > 3 {
        return None;
    }
    if rel_sp > 0 {
        blank_prefix.push_str(&" ".repeat(rel_sp));
    }
    let fence_rest = &rest[rel_idx..];
    let ch = fence_rest
        .chars()
        .next()
        .filter(|&c| c == '`' || c == '~')?;
    let count = fence_rest.chars().take_while(|&c| c == ch).count();
    if count < 3 {
        return None;
    }
    let info = fence_rest[count..].trim();
    if ch == '`' && info.contains('`') {
        return None;
    }
    let lang = info.split_whitespace().next().unwrap_or("");
    let is_mermaid = lang.eq_ignore_ascii_case("mermaid");
    Some(CompactFenceState {
        ch,
        len: count,
        is_mermaid,
        containers,
        blank_prefix,
    })
}

/// Renders Markdown compactly into `doc`, stripping blank separator lines
/// between paragraphs and lists while preserving inline styles, real line
/// breaks, list items, fenced code-block blank lines (both visually and in
/// drag-copy selection), Mermaid previews, and wrapping (used inside
/// `Router · Ack`, `Router · Decision`, and expanded Worker report cards so
/// vertical rails never display hollow blank lines between prose paragraphs).
pub fn append_compact_markdown_to_doc(
    doc: &mut RenderedDoc,
    text: &str,
    width: usize,
    inset: usize,
    base: Style,
    theme: &ThemeBundle,
) {
    // Pick a Private-Use sentinel absent from `text` to preserve real blank lines
    // inside non-mermaid fenced code blocks (including list/quote container code blocks).
    let mut sentinel_cp = 0xE000u32;
    while let Some(ch) = char::from_u32(sentinel_cp) {
        if !text.contains(ch) {
            break;
        }
        sentinel_cp += 1;
    }
    let sentinel = char::from_u32(sentinel_cp).unwrap_or('\u{E000}');

    let mut active_containers: Vec<FenceContainer> = Vec::new();
    let mut in_fence: Option<CompactFenceState> = None;
    let mut has_protected_blank = false;
    let mut preprocessed: Vec<String> = Vec::new();
    for raw_line in text.split('\n') {
        let line_no_cr = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let mut handled = false;
        if let Some(fence) = in_fence.as_ref() {
            match match_fence_containers(line_no_cr, &fence.containers) {
                Err(()) => {
                    // Enclosing blockquote or list container ended before this line;
                    // terminate the fenced code block and re-evaluate `line_no_cr`.
                    in_fence = None;
                }
                Ok((is_blank, after_containers)) => {
                    if is_blank {
                        if !fence.is_mermaid {
                            has_protected_blank = true;
                            let mut protected = fence.blank_prefix.clone();
                            protected.push(sentinel);
                            preprocessed.push(protected);
                        } else {
                            preprocessed.push(line_no_cr.to_owned());
                        }
                    } else {
                        // CommonMark: closing fence must be indented <= 3 columns
                        // relative to its enclosing container.
                        let (rel_sp, rel_idx) = leading_ws_cols(after_containers);
                        let candidate = &after_containers[rel_idx..];
                        let count = candidate.chars().take_while(|&c| c == fence.ch).count();
                        if rel_sp <= 3 && count >= fence.len && candidate[count..].trim().is_empty()
                        {
                            in_fence = None;
                        }
                        preprocessed.push(line_no_cr.to_owned());
                    }
                    handled = true;
                }
            }
        }
        if !handled {
            if let Some(opened) = parse_compact_fence_open(line_no_cr, &active_containers) {
                active_containers = opened.containers.clone();
                in_fence = Some(opened);
            } else {
                active_containers = advance_open_containers(line_no_cr, &active_containers);
            }
            preprocessed.push(line_no_cr.to_owned());
        }
    }
    let render_input_owned;
    let render_input = if has_protected_blank {
        render_input_owned = preprocessed.join("\n");
        render_input_owned.as_str()
    } else {
        text
    };

    let render_w = width.saturating_sub(inset + 3).max(4);
    let (lines, _links) =
        markdown::render_with_links(render_input, render_w, &theme.styles, base, true);
    let mut local_mermaid_idx = 0usize;
    for line in lines {
        let had_sentinel =
            has_protected_blank && line.spans.iter().any(|s| s.content.contains(sentinel));
        if had_sentinel {
            let mut cleaned_line = line;
            for span in &mut cleaned_line.spans {
                if span.content.contains(sentinel) {
                    span.content = span.content.replace(sentinel, "").into();
                }
            }
            // Defense in depth: only mark a sentinel line as a copyable blank code
            // separator when stripping the sentinel leaves zero real prose/code
            // characters (allowing only whitespace and vertical code/quote rails).
            // If real content remains on the line, preserve normal copyable text!
            let has_real_content = cleaned_line.spans.iter().any(|s| {
                s.content
                    .chars()
                    .any(|c| !c.is_whitespace() && c != '│' && c != '▎')
            });
            if !has_real_content {
                let final_line = if inset == 0 {
                    cleaned_line
                } else {
                    rails::indent(cleaned_line, inset)
                };
                doc.push_line_with_chrome(
                    final_line,
                    LineChrome {
                        content: Some(0..0),
                        is_blank_separator: true,
                    },
                );
                continue;
            }
            let final_line = if inset == 0 {
                cleaned_line
            } else {
                rails::indent(cleaned_line, inset)
            };
            doc.push_line(final_line);
            continue;
        }
        if line.spans.is_empty() || line.to_string().trim().is_empty() {
            continue;
        }
        let row_idx = doc.lines.len();
        let preview_cols = markdown::preview_columns(&line);
        let final_line = if inset == 0 {
            line
        } else {
            rails::indent(line, inset)
        };
        if let Some(cols) = preview_cols
            && let Some(source) = markdown::preview_source(text, local_mermaid_idx)
        {
            let global_idx = doc.mermaid_blocks.len();
            doc.mermaid_blocks.push(source);
            doc.mermaid_rows.push((row_idx, global_idx));
            doc.push_inline_action(
                row_idx,
                cols.start + inset,
                cols.end + inset,
                DetailActionKind::OpenMermaid {
                    source: MermaidSource::ThreadDetail,
                    index: global_idx,
                },
            );
            local_mermaid_idx += 1;
        }
        doc.push_line(final_line);
    }
}

/// Counts wrapped body rows inside a flush `rails::render_user_card` so Chat
/// and Stream renderers can detect long user messages (`> 12` rows) and attach
/// in-place expand/collapse toggles matching `minicore-tui`.
pub fn count_user_card_rows(text: &str, width: usize) -> usize {
    let inner = rails::text_width(width.max(rails::MIN_WIDTH));
    let sanitized = wrap::sanitize(text);
    sanitized
        .split('\n')
        .map(|logical| wrap::breaks(logical, inner).len())
        .sum()
}

/// Appends a compact transparent callout (`▎` rail on terminal canvas) into `doc`.
#[allow(clippy::too_many_arguments)]
pub fn append_callout(
    doc: &mut RenderedDoc,
    width: usize,
    title: &str,
    body: &str,
    rail_style: Style,
    title_style: Style,
    text_style: Style,
) {
    let w = width.max(8);
    let inner = w.saturating_sub(3).max(4);
    doc.push_line(rails::rail_row(
        rail_style,
        vec![Span::raw(" "), Span::styled(title.to_owned(), title_style)],
        w,
    ));
    if !body.trim().is_empty() {
        let clean = wrap::sanitize(body);
        for wrapped in wrap::wrap(&clean, inner) {
            doc.push_line(rails::rail_row(
                rail_style,
                vec![Span::raw(" "), Span::styled(wrapped, text_style)],
                w,
            ));
        }
    }
}
