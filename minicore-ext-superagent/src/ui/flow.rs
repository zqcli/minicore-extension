//! Unified V10 `Threads` workspace (Plan A — Results + Process dual viewports):
//! - Left column: searchable unified Thread inbox with permanently pinned
//!   `◎ Chat · All Messages` at Rows 2–3 above `All | Attn | Proj | Ad-hoc`
//!   and cleanly grouped `Projects` / `Ad-hoc (7d)` 2-row Thread items.
//! - Right column:
//!   - When pinned `Chat` is selected: full native `chat.rs` stream + search.
//!   - When a Thread is selected: compact 2–3 row header with on-demand
//!     `Tasks` / `Memory` / `Triggers` drawers, upper `RESULTS` viewport (always
//!     visible even when `PROCESS` is expanded), 1-row clickable `PROCESS`
//!     divider bar (`Split` / `Collapsed` / `Expanded`), lower `PROCESS` tree
//!     viewport (`Trigger → Route (w/ Ack) → Execute → Report`), and optional
//!     `[Full ↗]` focus inspector for long `Route`/`Execute` transcripts.
//! - Bottom docked Composer: always binds to `ThreadFollowUp` on a Thread
//!   (with `[Project: scope]` scoping), `RouterNewThread` on pinned `Chat`, or
//!   `DirectWorker` / `DirectHelper` when explicitly activated via `[Direct]`
//!   (with one-click `[× Thread]` return), plus real-time `/` slash command
//!   autocomplete palette floating directly above the Composer.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use jiff::tz::TimeZone;
use minicore_ui_kit::chrome;
use minicore_ui_kit::composer::{self, MIN_ROWS};
use minicore_ui_kit::rails::{self, UserCardOptions};
use minicore_ui_kit::scrollbar;
use minicore_ui_kit::split;
use minicore_ui_kit::theme::ThemeKind;
use minicore_ui_kit::wrap;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use serde_json::Value;

use crate::store::{
    HelperFlowRow, ReportRow, StepStage, TaskCounts, TaskDossier, TaskFlowRow, ThreadKind,
    ThreadSummaryRow, ThreadWorkflowDetail, WorkerFlowRow, WorkflowRunRollup, WorkflowRunRow,
    WorkflowStepRow,
};
use crate::ui::app::{FlowFocus, ProcessFoldMode, ResultsFoldMode, UiApp, UnconfirmedMessage};
use crate::ui::chat;
use crate::ui::data::{
    RouterStatus, SessionLiveOverlay, SessionTranscript, StreamItemKind, WorkerConfigDrift,
    build_working_spans, format_agent_label, is_session_busy, overlay_turn_conflicts,
    thread_priority_bucket,
};
use crate::ui::layout::{
    DetailActionKind, HitMap, HitTarget, LineChrome, MermaidSource, ProcessFilter, RenderedDoc,
    ReplyTarget, ThemeBundle, append_callout, append_compact_markdown_to_doc,
    append_markdown_to_doc, count_user_card_rows, find_substring_col_range, format_duration_ms,
    format_relative_time, format_time_hhmm, format_tokens, format_ttl_remaining, set_spans_clipped,
    set_text_clipped, short_id, single_line_preview, split_scoped_message, status_glyph_and_style,
    strip_delegation_xml,
};
use crate::ui::stream;

/// Display mode for the lower `PROCESS` (Runs) viewport in Plan A.
/// Even in `Expanded`, the upper `RESULTS` viewport retains >=25% (min 4 rows).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ProcessPaneMode {
    #[default]
    Split,
    Collapsed,
    Expanded,
}

/// Single-row left inbox filter tabs (guaranteed zero truncation inside 32 cols).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadFilterTab {
    All,
    Attn,
    Project,
    Adhoc,
}

impl ThreadFilterTab {
    pub const ALL: [Self; 4] = [Self::All, Self::Attn, Self::Project, Self::Adhoc];

    pub fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Attn => "Attn",
            Self::Project => "Proj",
            Self::Adhoc => "Ad-hoc",
        }
    }

    pub fn index(self) -> usize {
        match self {
            Self::All => 0,
            Self::Attn => 1,
            Self::Project => 2,
            Self::Adhoc => 3,
        }
    }

    pub fn from_index(idx: usize) -> Self {
        Self::ALL[idx % Self::ALL.len()]
    }
}

/// Stable identifier of one left-column inbox entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlowItemKey {
    AllChat,
    Thread(String),
    Unconfirmed(String),
}

/// Pure view-model row for the unified `Threads` inbox list.
#[derive(Clone, Debug)]
pub struct FlowListEntry {
    pub key: FlowItemKey,
    pub kind: Option<ThreadKind>,
    pub title: String,
    pub subtitle: String,
    pub subtitle_prefix: Option<(String, Style)>,
    pub glyph: &'static str,
    pub glyph_style: Style,
    pub right_badge: Option<(String, Style)>,
    pub search_haystack: String,
    pub archived: bool,
}

/// Interactive row inside the Workflow Overview canvas navigable with `↑`/`↓`/`Enter`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowNodeItem {
    pub doc_row: usize,
    pub action: DetailActionKind,
    pub label: String,
    pub run_seq: Option<usize>,
    pub step_id: Option<String>,
    pub parent_node_idx: Option<usize>,
    pub is_exec_group: bool,
    pub exec_step_id: Option<String>,
}

/// Exact cache key guarding zero-rebuild reuse of a thread's `RESULTS` or `PROCESS` [`RenderedDoc`].
/// Pure scrolling, focus shifts, and cursor movement leave every field unchanged (100% cache hit).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FlowDocCacheKey {
    pub thread_id: String,
    pub viewport_width: u16,
    pub snapshot_rev: u64,
    pub fold_rev: u64,
    pub theme_kind: ThemeKind,
    pub theme_plain: bool,
    pub spinner_frame: Option<usize>,
    pub minute_bucket: i64,
    pub tz_fingerprint: u64,
    pub detail_fingerprint: u64,
    pub router_status_fingerprint: u64,
    pub transcripts_fingerprint: u64,
    pub fold_state_fingerprint: u64,
    pub inspect_targets_fingerprint: u64,
}

struct FnvHasher(u64);

impl FnvHasher {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;

    fn new() -> Self {
        Self(Self::OFFSET_BASIS)
    }
}

impl Hasher for FnvHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.0;
        for &b in bytes {
            h ^= u64::from(b);
            h = h.wrapping_mul(Self::PRIME);
        }
        self.0 = h;
    }
}

fn hash_json_value(h: &mut FnvHasher, v: &Value) {
    match v {
        Value::Null => 0u8.hash(h),
        Value::Bool(b) => {
            1u8.hash(h);
            b.hash(h);
        }
        Value::Number(n) => {
            2u8.hash(h);
            if let Some(i) = n.as_i64() {
                0u8.hash(h);
                i.hash(h);
            } else if let Some(u) = n.as_u64() {
                1u8.hash(h);
                u.hash(h);
            } else if let Some(f) = n.as_f64() {
                2u8.hash(h);
                f.to_bits().hash(h);
            }
        }
        Value::String(s) => {
            3u8.hash(h);
            s.hash(h);
        }
        Value::Array(arr) => {
            4u8.hash(h);
            arr.len().hash(h);
            for item in arr {
                hash_json_value(h, item);
            }
        }
        Value::Object(map) => {
            5u8.hash(h);
            map.len().hash(h);
            for (k, val) in map {
                k.hash(h);
                hash_json_value(h, val);
            }
        }
    }
}

fn hash_direct_message(h: &mut FnvHasher, dm: &crate::store::DirectMessage) {
    dm.id.hash(h);
    dm.target_kind.hash(h);
    dm.target_id.hash(h);
    dm.session_id.hash(h);
    dm.text.hash(h);
    dm.state.hash(h);
    dm.error.hash(h);
    dm.created_at.hash(h);
    dm.updated_at.hash(h);
    dm.reply_text.hash(h);
    dm.reply_turn_id.hash(h);
    dm.answered_at.hash(h);
}

fn hash_report_row(h: &mut FnvHasher, r: &ReportRow) {
    r.id.hash(h);
    r.assignment_id.hash(h);
    r.session_id.hash(h);
    r.turn_id.hash(h);
    r.call_id.hash(h);
    r.kind.hash(h);
    r.raw_kind.hash(h);
    r.summary.hash(h);
    hash_json_value(h, &r.evidence);
    r.next_step.hash(h);
    r.waiting_for.hash(h);
    r.created_at.hash(h);
    r.revision.hash(h);
    r.source_message_id.hash(h);
    r.current.hash(h);
    r.approvable.hash(h);
    r.accepted.hash(h);
}

fn hash_task_row(h: &mut FnvHasher, t: &TaskFlowRow) {
    t.id.hash(h);
    t.title.hash(h);
    t.scope.hash(h);
    t.status.hash(h);
    t.blocked_reason.hash(h);
    t.created_at.hash(h);
    t.updated_at.hash(h);
    t.revision.hash(h);
    t.assignment_id.hash(h);
    t.worker_profile.hash(h);
    t.worker_role.hash(h);
    t.worker_label.hash(h);
    t.session_id.hash(h);
    t.assignment_status.hash(h);
    t.goal.hash(h);
    t.acceptance.hash(h);
    t.latest_report.is_some().hash(h);
    if let Some(r) = t.latest_report.as_ref() {
        hash_report_row(h, r);
    }
}

fn fingerprint_thread_detail(detail: &ThreadWorkflowDetail) -> u64 {
    let mut h = FnvHasher::new();
    let th = &detail.thread;
    th.id.hash(&mut h);
    (th.kind as u8).hash(&mut h);
    th.title.hash(&mut h);
    th.scope.hash(&mut h);
    th.status.hash(&mut h);
    th.needs_you.hash(&mut h);
    th.active.hash(&mut h);
    th.pinned.hash(&mut h);
    th.expires_at.hash(&mut h);
    th.trigger_kind.hash(&mut h);
    th.trigger_count.hash(&mut h);
    th.run_count.hash(&mut h);
    th.report_count.hash(&mut h);
    th.latest_request_id.hash(&mut h);
    th.primary_task_id.hash(&mut h);
    th.primary_worker_id.hash(&mut h);
    th.primary_worker_session_id.hash(&mut h);
    th.primary_helper_session_id.hash(&mut h);
    th.executor_label.hash(&mut h);
    th.updated_at.hash(&mut h);
    th.custom_title.hash(&mut h);
    th.archived_at.hash(&mut h);
    th.task_ids.hash(&mut h);

    detail.runs.len().hash(&mut h);
    for run in &detail.runs {
        run.run_seq.hash(&mut h);
        run.request_id.hash(&mut h);
        run.user_seq.hash(&mut h);
        run.trigger_kind.hash(&mut h);
        run.trigger_label.hash(&mut h);
        run.status.hash(&mut h);
        run.started_at.hash(&mut h);
        run.finished_at.hash(&mut h);
        run.reply_to.hash(&mut h);
        run.reply_to_preview.hash(&mut h);
        run.reply_to_label.hash(&mut h);
        let r = &run.rollup;
        (
            r.running,
            r.queued,
            r.paused,
            r.ready,
            r.failed,
            r.done,
            r.ended_no_delivery,
            r.unknown,
            r.blocked,
            r.cancelled,
            r.decision_needed,
        )
            .hash(&mut h);
        run.steps.len().hash(&mut h);
        for step in &run.steps {
            step.id.hash(&mut h);
            (step.stage as u8).hash(&mut h);
            step.status.hash(&mut h);
            step.title.hash(&mut h);
            step.summary.hash(&mut h);
            step.target_kind.hash(&mut h);
            step.target_ref.hash(&mut h);
            step.secondary_ref.hash(&mut h);
            step.timestamp_ms.hash(&mut h);
            step.duration_ms.hash(&mut h);
            step.badge.hash(&mut h);
            step.detail_text.hash(&mut h);
            step.run_turn_id.hash(&mut h);
            step.is_ack.hash(&mut h);
            step.linked_report_id.hash(&mut h);
            step.parent_executor_id.hash(&mut h);
            step.executor_short_id.hash(&mut h);
            step.executor_name.hash(&mut h);
            step.executor_role.hash(&mut h);
            step.executor_label.hash(&mut h);
            step.task_title.hash(&mut h);
            step.peer_task_title.hash(&mut h);
            step.to_label.hash(&mut h);
            step.semantic_kind.hash(&mut h);
            step.direction.hash(&mut h);
            step.from_label.hash(&mut h);
            step.resolved.hash(&mut h);
        }
    }

    detail.tasks.len().hash(&mut h);
    for t in &detail.tasks {
        hash_task_row(&mut h, t);
    }

    detail.reports.len().hash(&mut h);
    for r in &detail.reports {
        hash_report_row(&mut h, r);
    }

    detail.task_dossier.is_some().hash(&mut h);
    if let Some(dos) = detail.task_dossier.as_ref() {
        hash_task_row(&mut h, &dos.task);
        dos.goal.hash(&mut h);
        hash_json_value(&mut h, &dos.acceptance);
        dos.assignment.is_some().hash(&mut h);
        if let Some(a) = dos.assignment.as_ref() {
            a.id.hash(&mut h);
            a.task_id.hash(&mut h);
            a.worker_profile.hash(&mut h);
            a.role.hash(&mut h);
            a.label.hash(&mut h);
            a.session_id.hash(&mut h);
            a.status.hash(&mut h);
            a.updated_at.hash(&mut h);
            a.last_direct.is_some().hash(&mut h);
            if let Some(dm) = a.last_direct.as_ref() {
                hash_direct_message(&mut h, dm);
            }
        }
        dos.reports.len().hash(&mut h);
        for r in &dos.reports {
            hash_report_row(&mut h, r);
        }
    }

    detail.memories.len().hash(&mut h);
    for m in &detail.memories {
        m.scope.hash(&mut h);
        m.key.hash(&mut h);
        m.value.hash(&mut h);
        m.revision.hash(&mut h);
        m.active.hash(&mut h);
        m.updated_at.hash(&mut h);
    }

    detail.triggers.len().hash(&mut h);
    for tr in &detail.triggers {
        tr.id.hash(&mut h);
        tr.kind.hash(&mut h);
        tr.label.hash(&mut h);
        tr.enabled.hash(&mut h);
        tr.next_run_at.hash(&mut h);
        tr.last_fired_at.hash(&mut h);
        tr.last_status.hash(&mut h);
    }

    detail.helpers.len().hash(&mut h);
    for hl in &detail.helpers {
        hl.session_id.hash(&mut h);
        hl.agent_id.hash(&mut h);
        hl.member.hash(&mut h);
        hl.state.hash(&mut h);
        hl.result_preview.hash(&mut h);
        hl.last_direct.is_some().hash(&mut h);
        if let Some(dm) = hl.last_direct.as_ref() {
            hash_direct_message(&mut h, dm);
        }
    }

    h.finish()
}

fn fingerprint_router_status(rs: &RouterStatus) -> u64 {
    let mut h = FnvHasher::new();
    rs.connected.hash(&mut h);
    rs.error.hash(&mut h);
    rs.router_state.hash(&mut h);
    rs.router_live_activity.hash(&mut h);
    rs.router_turn_started_at.hash(&mut h);
    rs.router_tool_count.hash(&mut h);
    rs.pending.hash(&mut h);
    rs.claimed.hash(&mut h);
    if let Some(d) = rs.router_config_drift.as_ref() {
        1u8.hash(&mut h);
        d.configured_model.hash(&mut h);
        d.configured_reasoning.hash(&mut h);
        d.session_model.hash(&mut h);
        d.session_reasoning.hash(&mut h);
    } else {
        0u8.hash(&mut h);
    }
    rs.worker_config_drifts.len().hash(&mut h);
    for wd in &rs.worker_config_drifts {
        wd.session_id.hash(&mut h);
        wd.agent_id.hash(&mut h);
        wd.task_id.hash(&mut h);
        wd.assignment_id.hash(&mut h);
        wd.missing_tools.hash(&mut h);
        wd.extra_tools.hash(&mut h);
        wd.session_model.hash(&mut h);
        wd.configured_model.hash(&mut h);
        wd.rotatable.hash(&mut h);
    }
    let mut names_acc = 0u64;
    for (k, v) in &rs.agent_names {
        let mut eh = FnvHasher::new();
        k.hash(&mut eh);
        v.hash(&mut eh);
        names_acc = names_acc.wrapping_add(eh.finish());
    }
    rs.agent_names.len().hash(&mut h);
    names_acc.hash(&mut h);

    let mut ov_acc = 0u64;
    for (sid, ov) in &rs.session_overlays {
        let mut eh = FnvHasher::new();
        sid.hash(&mut eh);
        ov.host_status.hash(&mut eh);
        ov.last_outcome.hash(&mut eh);
        ov.live_activity.hash(&mut eh);
        ov.turn_started_at.hash(&mut eh);
        ov.tool_count.hash(&mut eh);
        ov.active_turn_id.hash(&mut eh);
        ov.direct_chat_capable.hash(&mut eh);
        ov.session_live.hash(&mut eh);
        ov.context_error.hash(&mut eh);
        if let Some(ctx) = ov.context.as_ref() {
            1u8.hash(&mut eh);
            ctx.model.hash(&mut eh);
            ctx.reasoning.hash(&mut eh);
            ctx.used_tokens.hash(&mut eh);
            ctx.window_tokens.hash(&mut eh);
            ctx.input_tokens.hash(&mut eh);
            ctx.output_tokens.hash(&mut eh);
            ctx.cache_read_tokens.hash(&mut eh);
            ctx.cache_write_tokens.hash(&mut eh);
            ctx.reasoning_tokens.hash(&mut eh);
            ctx.provider_input_tokens.hash(&mut eh);
            ctx.provider_output_tokens.hash(&mut eh);
        }
        ov_acc = ov_acc.wrapping_add(eh.finish());
    }
    rs.session_overlays.len().hash(&mut h);
    ov_acc.hash(&mut h);
    h.finish()
}

fn fingerprint_transcripts(transcripts: &HashMap<(String, String), SessionTranscript>) -> u64 {
    let mut acc = 0u64;
    for ((kind, sid), tr) in transcripts {
        let mut eh = FnvHasher::new();
        kind.hash(&mut eh);
        sid.hash(&mut eh);
        tr.next_cursor.hash(&mut eh);
        tr.host_status.hash(&mut eh);
        tr.live_activity.hash(&mut eh);
        tr.turn_started_at.hash(&mut eh);
        tr.tool_count.hash(&mut eh);
        tr.direct_chat_capable.hash(&mut eh);
        tr.turn_settled.hash(&mut eh);
        tr.source.hash(&mut eh);
        tr.notice.hash(&mut eh);
        tr.history_source.hash(&mut eh);
        tr.note.hash(&mut eh);
        tr.error.hash(&mut eh);
        tr.context_error.hash(&mut eh);
        if let Some(ctx) = tr.context.as_ref() {
            1u8.hash(&mut eh);
            ctx.model.hash(&mut eh);
            ctx.reasoning.hash(&mut eh);
            ctx.used_tokens.hash(&mut eh);
            ctx.window_tokens.hash(&mut eh);
        }
        if let Some(u) = tr.usage_summary.as_ref() {
            1u8.hash(&mut eh);
            u.requests.hash(&mut eh);
            u.input_tokens.hash(&mut eh);
            u.cache_read_tokens.hash(&mut eh);
            u.cache_write_tokens.hash(&mut eh);
            u.total_input_tokens.hash(&mut eh);
            u.output_tokens.hash(&mut eh);
            u.reasoning_tokens.hash(&mut eh);
            u.cache_hit_pct.map(f64::to_bits).hash(&mut eh);
            u.complete.hash(&mut eh);
        }
        tr.items.len().hash(&mut eh);
        for item in &tr.items {
            item.position.hash(&mut eh);
            item.timestamp_ms.hash(&mut eh);
            match &item.kind {
                StreamItemKind::User {
                    source,
                    automation_id,
                    text,
                    state,
                } => {
                    0u8.hash(&mut eh);
                    source.hash(&mut eh);
                    automation_id.hash(&mut eh);
                    text.hash(&mut eh);
                    state.hash(&mut eh);
                }
                StreamItemKind::Assistant {
                    model,
                    text,
                    reasoning,
                    partial,
                } => {
                    1u8.hash(&mut eh);
                    model.hash(&mut eh);
                    text.hash(&mut eh);
                    reasoning.hash(&mut eh);
                    partial.hash(&mut eh);
                }
                StreamItemKind::ToolCall {
                    name,
                    summary,
                    subject,
                    args_preview,
                    expanded_input,
                    tool_call_id,
                    outcome,
                } => {
                    2u8.hash(&mut eh);
                    name.hash(&mut eh);
                    summary.hash(&mut eh);
                    subject.hash(&mut eh);
                    args_preview.hash(&mut eh);
                    expanded_input.hash(&mut eh);
                    tool_call_id.hash(&mut eh);
                    outcome.hash(&mut eh);
                }
                StreamItemKind::ToolResult {
                    name,
                    outcome,
                    output_preview,
                    stdout,
                    stderr,
                    exit_code,
                    command_status,
                    error,
                    output_lines,
                    duration_ms,
                    tool_call_id,
                } => {
                    3u8.hash(&mut eh);
                    name.hash(&mut eh);
                    outcome.hash(&mut eh);
                    output_preview.hash(&mut eh);
                    stdout.hash(&mut eh);
                    stderr.hash(&mut eh);
                    exit_code.hash(&mut eh);
                    command_status.hash(&mut eh);
                    error.hash(&mut eh);
                    output_lines.hash(&mut eh);
                    duration_ms.hash(&mut eh);
                    tool_call_id.hash(&mut eh);
                }
                StreamItemKind::Compaction { text } => {
                    4u8.hash(&mut eh);
                    text.hash(&mut eh);
                }
            }
        }
        acc = acc.wrapping_add(eh.finish());
    }
    let mut h = FnvHasher::new();
    transcripts.len().hash(&mut h);
    acc.hash(&mut h);
    h.finish()
}

fn hash_str_set(h: &mut FnvHasher, set: &HashSet<String>) {
    let mut acc = 0u64;
    for item in set {
        let mut eh = FnvHasher::new();
        item.hash(&mut eh);
        acc = acc.wrapping_add(eh.finish());
    }
    set.len().hash(h);
    acc.hash(h);
}

fn hash_str_bool_map(h: &mut FnvHasher, map: &HashMap<String, bool>) {
    let mut acc = 0u64;
    for (k, v) in map {
        let mut eh = FnvHasher::new();
        k.hash(&mut eh);
        v.hash(&mut eh);
        acc = acc.wrapping_add(eh.finish());
    }
    map.len().hash(h);
    acc.hash(h);
}

fn hash_tuple_set(h: &mut FnvHasher, set: &HashSet<(String, usize)>) {
    let mut acc = 0u64;
    for item in set {
        let mut eh = FnvHasher::new();
        item.hash(&mut eh);
        acc = acc.wrapping_add(eh.finish());
    }
    set.len().hash(h);
    acc.hash(h);
}

fn fingerprint_fold_state(app: &UiApp, detail: &ThreadWorkflowDetail, for_process: bool) -> u64 {
    let mut h = FnvHasher::new();
    let tid = &detail.thread.id;
    if !for_process {
        app.readonly_board.hash(&mut h);
        match app.results_fold_mode {
            ResultsFoldMode::Compact => 0u8.hash(&mut h),
            ResultsFoldMode::GroupsOpen => 1u8.hash(&mut h),
            ResultsFoldMode::AllExpanded => 2u8.hash(&mut h),
        }
        app.memory_expanded_override
            .get(tid)
            .copied()
            .unwrap_or(false)
            .hash(&mut h);
        hash_str_set(&mut h, &app.expanded_full_reports);
        hash_str_set(&mut h, &app.expanded_acks);
        hash_str_set(&mut h, &app.expanded_progress_reports);
        hash_str_bool_map(&mut h, &app.executor_lane_overrides);
        hash_str_bool_map(&mut h, &app.ack_fold_overrides);
        hash_str_bool_map(&mut h, &app.decision_fold_overrides);
        hash_str_bool_map(&mut h, &app.report_fold_overrides);
        hash_str_set(&mut h, &app.expanded_user_messages);
    } else {
        let mut run_ov_acc = 0u64;
        let mut run_ov_cnt = 0usize;
        for ((rtid, seq), v) in &app.run_collapse_overrides {
            if rtid == tid {
                let mut eh = FnvHasher::new();
                seq.hash(&mut eh);
                v.hash(&mut eh);
                run_ov_acc = run_ov_acc.wrapping_add(eh.finish());
                run_ov_cnt += 1;
            }
        }
        run_ov_cnt.hash(&mut h);
        run_ov_acc.hash(&mut h);
        app.process_filter.hash(&mut h);
        app.process_fold_mode.hash(&mut h);
        hash_str_bool_map(&mut h, &app.process_exec_overrides);
        hash_str_set(&mut h, &app.process_session_expanded);
        hash_str_set(&mut h, &app.expanded_steps);
        hash_tuple_set(&mut h, &app.expanded_tool_cards);
        hash_tuple_set(&mut h, &app.expanded_tool_steps);
        hash_tuple_set(&mut h, &app.expanded_auto_prompts);
        hash_str_set(&mut h, &app.expanded_user_messages);
        if let Some(da) = app.active_direct_agent.as_ref() {
            1u8.hash(&mut h);
            da.thread_id.hash(&mut h);
            da.target_kind.hash(&mut h);
            da.target_id.hash(&mut h);
            da.session_id.hash(&mut h);
        } else {
            0u8.hash(&mut h);
        }
    }
    app.local_unconfirmed.len().hash(&mut h);
    for u in &app.local_unconfirmed {
        u.target_kind.hash(&mut h);
        u.target_id.hash(&mut h);
        u.target_label.hash(&mut h);
        u.message_id.hash(&mut h);
        u.thread_id.hash(&mut h);
        u.text.hash(&mut h);
        u.error.hash(&mut h);
    }
    h.finish()
}

fn fingerprint_inspect_targets(targets: &[(String, String)]) -> u64 {
    // Order-independent set hash: `is_inspect_target_budgeted` checks membership only,
    // so cursor movement within <= MAX_INSPECT_TARGETS expanded steps keeps the exact
    // same set fingerprint (zero PROCESS rebuilds), while budget eviction invalidates it.
    let mut acc = 0u64;
    for (kind, sid) in targets {
        let mut eh = FnvHasher::new();
        kind.hash(&mut eh);
        sid.hash(&mut eh);
        acc = acc.wrapping_add(eh.finish());
    }
    let mut h = FnvHasher::new();
    targets.len().hash(&mut h);
    acc.hash(&mut h);
    h.finish()
}

fn cached_detail_fingerprint(app: &mut UiApp, detail: &Arc<ThreadWorkflowDetail>) -> u64 {
    if let Some((cached, fp)) = app.detail_fp_cache.as_ref()
        && Arc::ptr_eq(cached, detail)
    {
        return *fp;
    }
    let fp = fingerprint_thread_detail(detail);
    app.detail_fp_recomputes = app.detail_fp_recomputes.wrapping_add(1);
    app.detail_fp_cache = Some((Arc::clone(detail), fp));
    fp
}

fn fingerprint_tz(tz: &TimeZone, now_ms: i64) -> u64 {
    let mut h = FnvHasher::new();
    tz.iana_name().hash(&mut h);
    let ts = jiff::Timestamp::from_millisecond(now_ms).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    tz.to_offset(ts).seconds().hash(&mut h);
    h.finish()
}

#[allow(clippy::too_many_arguments)]
fn build_flow_doc_cache_key(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    viewport_width: u16,
    for_process: bool,
    detail_fingerprint: u64,
    router_status_fingerprint: u64,
    transcripts_fingerprint: u64,
) -> FlowDocCacheKey {
    let (theme_kind, theme_plain) = app.theme.cache_key();
    let has_active_run = detail
        .runs
        .iter()
        .any(|r| is_run_active_now(app, detail, r));
    let (has_spinner, inspect_targets_fingerprint) = if for_process {
        let has_expanded_inline =
            !app.expanded_steps.is_empty() || !app.process_session_expanded.is_empty();
        let budgeted = if has_expanded_inline || app.inspector.is_some() {
            app.active_inspect_targets()
        } else {
            Vec::new()
        };
        let loading_budgeted = app.snapshot.router_status.connected
            && has_expanded_inline
            && budgeted
                .iter()
                .any(|k| !app.snapshot.session_transcripts.contains_key(k));
        (
            has_active_run || loading_budgeted,
            fingerprint_inspect_targets(&budgeted),
        )
    } else {
        (has_active_run, 0)
    };
    FlowDocCacheKey {
        thread_id: detail.thread.id.clone(),
        viewport_width,
        snapshot_rev: app.snapshot.snapshot_rev,
        fold_rev: if for_process {
            app.process_fold_rev
        } else {
            app.results_fold_rev
        },
        theme_kind,
        theme_plain,
        spinner_frame: has_spinner.then(|| app.spinner_frame_index()),
        minute_bucket: app.now_ms.div_euclid(60_000),
        tz_fingerprint: fingerprint_tz(app.display_time_zone(), app.now_ms),
        detail_fingerprint,
        router_status_fingerprint,
        transcripts_fingerprint,
        fold_state_fingerprint: fingerprint_fold_state(app, detail, for_process),
        inspect_targets_fingerprint,
    }
}

/// Returns outdated Worker sessions (`worker_config_drifts`) belonging to `detail`,
/// matched by task ID, assignment ID, or Worker session ID (deduped).
fn matching_thread_worker_drifts<'a>(
    detail: &ThreadWorkflowDetail,
    drifts: &'a [WorkerConfigDrift],
) -> Vec<&'a WorkerConfigDrift> {
    if drifts.is_empty() {
        return Vec::new();
    }
    let mut task_ids: HashSet<&str> = HashSet::new();
    let mut assignment_ids: HashSet<&str> = HashSet::new();
    let mut session_ids: HashSet<&str> = HashSet::new();

    for id in &detail.thread.task_ids {
        if !id.is_empty() {
            task_ids.insert(id.as_str());
        }
    }
    if let Some(id) = detail.thread.primary_task_id.as_deref()
        && !id.is_empty()
    {
        task_ids.insert(id);
    }
    if let Some(id) = detail.thread.primary_worker_id.as_deref()
        && !id.is_empty()
    {
        assignment_ids.insert(id);
    }
    if let Some(id) = detail.thread.primary_worker_session_id.as_deref()
        && !id.is_empty()
    {
        session_ids.insert(id);
    }
    for t in &detail.tasks {
        if !t.id.is_empty() {
            task_ids.insert(t.id.as_str());
        }
        if let Some(aid) = t.assignment_id.as_deref()
            && !aid.is_empty()
        {
            assignment_ids.insert(aid);
        }
        if let Some(sid) = t.session_id.as_deref()
            && !sid.is_empty()
        {
            session_ids.insert(sid);
        }
    }
    if let Some(dos) = detail.task_dossier.as_ref() {
        if !dos.task.id.is_empty() {
            task_ids.insert(dos.task.id.as_str());
        }
        if let Some(a) = dos.assignment.as_ref() {
            if !a.id.is_empty() {
                assignment_ids.insert(a.id.as_str());
            }
            if let Some(sid) = a.session_id.as_deref()
                && !sid.is_empty()
            {
                session_ids.insert(sid);
            }
        }
    }
    for rep in &detail.reports {
        if !rep.assignment_id.is_empty() {
            assignment_ids.insert(rep.assignment_id.as_str());
        }
        if !rep.session_id.is_empty() {
            session_ids.insert(rep.session_id.as_str());
        }
    }
    for run in &detail.runs {
        for step in &run.steps {
            if step.stage == StepStage::Execute && step.target_kind == "worker" {
                if let Some(sid) = step.target_ref.as_deref()
                    && !sid.is_empty()
                {
                    session_ids.insert(sid);
                }
                if let Some(aid) = step.secondary_ref.as_deref()
                    && !aid.is_empty()
                {
                    assignment_ids.insert(aid);
                }
            }
        }
    }

    let mut seen: HashSet<(&str, &str)> = HashSet::new();
    let mut matched = Vec::new();
    for d in drifts {
        let hits = (!d.task_id.is_empty() && task_ids.contains(d.task_id.as_str()))
            || (!d.assignment_id.is_empty() && assignment_ids.contains(d.assignment_id.as_str()))
            || (!d.session_id.is_empty() && session_ids.contains(d.session_id.as_str()));
        if hits && seen.insert((d.session_id.as_str(), d.assignment_id.as_str())) {
            matched.push(d);
        }
    }
    matched
}

/// Active in-place Node Inspector state (right column State ②).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveInspector {
    pub thread_id: String,
    pub run_seq: usize,
    pub step: WorkflowStepRow,
}

/// Composer destination derived from current view, Thread selection, and Node Inspector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ComposerTarget {
    /// Start a new Thread via Router (pinned `Chat · All Messages`, or empty workspace).
    RouterNewThread,
    /// Trigger the next run on the currently selected Thread.
    ThreadFollowUp {
        thread_id: String,
        title: String,
        scope: Option<String>,
        primary_task_id: Option<String>,
    },
    /// Direct message to a live Worker while inspecting its Execute step.
    DirectWorker {
        assignment_id: String,
        session_id: Option<String>,
        worker_profile: String,
        thread_title: String,
    },
    /// Direct message to a live memory Helper while inspecting its Execute step.
    DirectHelper { session_id: String, member: String },
    /// Sending disabled because the ledger or selected thread state is unavailable.
    Unavailable { reason: String },
}

pub fn is_task_terminal(status: &str) -> bool {
    matches!(status, "done" | "cancelled")
}

/// Computes the `(kind, session_id)` key to request from `inspect_session` for a workflow step.
pub fn inspector_session_target(step: &WorkflowStepRow) -> Option<(String, String)> {
    match step.stage {
        StepStage::Execute if step.target_kind == "worker" => step
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|sid| ("worker".to_owned(), sid.to_owned())),
        StepStage::Execute if step.target_kind == "helper" => step
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|sid| ("helper".to_owned(), sid.to_owned())),
        StepStage::Route => step
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|turn| {
                let sid = if turn.starts_with("turn:") {
                    turn.to_owned()
                } else {
                    format!("turn:{turn}")
                };
                ("router".to_owned(), sid)
            }),
        _ => None,
    }
}

/// Computes the `(kind, session_id)` key used when expanding a step inline
/// inside the Thread Workflow Overview. When a Worker Execute step records a
/// `run_turn_id`, requests the per-run slice `"turn:<sid>:<tid>"` so reused
/// persistent workers never leak later runs into earlier runs.
pub fn inline_inspect_session_target(step: &WorkflowStepRow) -> Option<(String, String)> {
    if step.stage == StepStage::Execute
        && step.target_kind == "worker"
        && let Some(sid) = step
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        && let Some(tid) = step
            .run_turn_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        return Some(("worker".to_owned(), format!("turn:{sid}:{tid}")));
    }
    inspector_session_target(step)
}

/// Computes the inline inspect target `(kind, session_id)` for a step inside a
/// specific workflow run. While a Worker `Execute` step is actively running,
/// returns the live session target `("worker", sid)` instead of pinning to an
/// earlier `progress` report's `run_turn_id`. Once settled, delegates to
/// [`inline_inspect_session_target`] so historical runs stay turn-isolated.
pub fn inline_inspect_session_target_for_run(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> Option<(String, String)> {
    if is_unbound_worker_step_in_context(app, detail, run, step) {
        return None;
    }
    if step.stage == StepStage::Execute
        && step.target_kind == "worker"
        && is_step_running_now(app, detail, run, step)
    {
        return inspector_session_target(step);
    }
    inline_inspect_session_target(step)
}

/// Returns `true` when an `Execute` Helper step represents an expired/evicted memory session.
pub fn is_helper_step_expired(
    app: &UiApp,
    thread: &ThreadSummaryRow,
    step: &WorkflowStepRow,
) -> bool {
    if step.stage != StepStage::Execute || step.target_kind != "helper" {
        return false;
    }
    if matches!(
        step.status.as_str(),
        "expired" | "dismissed" | "cancelled" | "failed" | "closing"
    ) {
        return true;
    }
    if matches!(
        step.badge.as_deref(),
        Some("expired" | "dismissed" | "closed" | "closing" | "evicted")
    ) {
        return true;
    }
    let Some(sid) = step.target_ref.as_deref().filter(|s| !s.trim().is_empty()) else {
        return true;
    };
    if let Some(ov) = app.snapshot.router_status.session_overlays.get(sid) {
        if ov.host_status.as_deref().is_some_and(|hs| {
            matches!(
                hs.to_ascii_lowercase().as_str(),
                "expired"
                    | "evicted"
                    | "closed"
                    | "closing"
                    | "dismissed"
                    | "ended"
                    | "missing"
                    | "deleted"
            )
        }) {
            return true;
        }
        if ov
            .context_error
            .as_deref()
            .is_some_and(is_explicit_session_gone_error)
        {
            return true;
        }
        if ov.session_live == Some(true) {
            return false;
        }
        if ov.session_live == Some(false) {
            if matches!(step.status.as_str(), "dispatched" | "running" | "active")
                && ov.host_status.is_none()
                && ov.context_error.is_none()
            {
                return false;
            }
            return true;
        }
        return false;
    }
    // Check if the inspected transcript explicitly reports an evicted/missing helper.
    if let Some(tr) = app
        .snapshot
        .session_transcripts
        .get(&("helper".to_owned(), sid.to_owned()))
        && tr.items.is_empty()
        && tr
            .error
            .as_deref()
            .is_some_and(is_explicit_session_gone_error)
    {
        return true;
    }
    // If this Thread rotated to a newer Helper session and this older session is
    // absent from live host overlays while Router IPC is connected, it is expired.
    if app.snapshot.router_status.connected
        && thread.primary_helper_session_id.as_deref().is_some()
        && thread.primary_helper_session_id.as_deref() != Some(sid)
    {
        return true;
    }
    false
}

/// Matches explicit Host session-missing / session-expired errors while
/// ignoring generic transport/connection/permission errors (e.g. `"connection closed"`).
fn is_explicit_session_gone_error(err: &str) -> bool {
    let low = err.trim().to_ascii_lowercase();
    low.contains("session not found")
        || low.contains("session closed")
        || low.contains("session expired")
        || low.contains("session evicted")
        || low.contains("unknown session")
        || low.contains("no such session")
        || low.contains("unknown helper")
        || low.contains("helper expired")
        || low.contains("helper evicted")
}

/// Returns the current bound `session_id` for `assignment_id` from authoritative
/// dossier / task rows (falling back to the newest Execute step for that assignment).
pub(crate) fn current_assignment_session_id<'a>(
    detail: Option<&'a ThreadWorkflowDetail>,
    assignment_id: &str,
) -> Option<&'a str> {
    let d = detail?;
    if let Some(sid) = d
        .task_dossier
        .as_ref()
        .and_then(|dos| dos.assignment.as_ref())
        .filter(|w| w.id == assignment_id)
        .and_then(|w| w.session_id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(sid);
    }
    if let Some(sid) = d
        .tasks
        .iter()
        .find(|t| t.assignment_id.as_deref() == Some(assignment_id))
        .and_then(|t| t.session_id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(sid);
    }
    d.runs
        .iter()
        .rev()
        .flat_map(|r| r.steps.iter().rev())
        .find(|s| {
            s.stage == StepStage::Execute
                && s.target_kind == "worker"
                && s.secondary_ref.as_deref() == Some(assignment_id)
                && s.target_ref
                    .as_deref()
                    .is_some_and(|sid| !sid.trim().is_empty())
        })
        .and_then(|s| s.target_ref.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Returns `true` when `session_id` no longer matches the current session bound
/// to `assignment_id` (i.e., the assignment has been rotated to a newer session).
pub(crate) fn is_worker_session_rotated(
    detail: Option<&ThreadWorkflowDetail>,
    assignment_id: &str,
    session_id: &str,
) -> bool {
    let trimmed = session_id.trim();
    if trimmed.is_empty() {
        return false;
    }
    current_assignment_session_id(detail, assignment_id)
        .is_some_and(|current_sid| current_sid != trimmed)
}

/// Returns `true` when an `Execute` Worker step belongs to a live, messageable Worker.
pub fn is_worker_step_live(
    app: &UiApp,
    detail: Option<&ThreadWorkflowDetail>,
    step: &WorkflowStepRow,
) -> bool {
    if step.stage != StepStage::Execute || step.target_kind != "worker" {
        return false;
    }
    if matches!(
        step.badge.as_deref(),
        Some("ended" | "failed" | "cancelled" | "dismissed" | "expired" | "closing")
    ) {
        return false;
    }
    if let (Some(aid), Some(sid)) = (
        step.secondary_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        step.target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) && is_worker_session_rotated(detail, aid, sid)
    {
        return false;
    }
    if let Some(d) = detail
        && let Some(owner_run) = d
            .runs
            .iter()
            .find(|r| r.steps.iter().any(|s| s.id == step.id))
        && is_unbound_direct_worker_step(owner_run, step)
    {
        return false;
    }
    if let Some(sid) = step.target_ref.as_deref()
        && let Some(ov) = app.snapshot.router_status.session_overlays.get(sid)
    {
        if ov.direct_chat_capable == Some(false) {
            return false;
        }
        if ov.host_status.as_deref().is_some_and(|hs| {
            matches!(
                hs.to_ascii_lowercase().as_str(),
                "ended" | "closed" | "closing" | "expired" | "dismissed" | "failed"
            )
        }) {
            return false;
        }
        return true;
    }
    if let Some(aid) = step.secondary_ref.as_deref()
        && let Some(w) = detail
            .and_then(|d| d.task_dossier.as_ref())
            .and_then(|dos| dos.assignment.as_ref())
            .filter(|w| w.id == aid)
    {
        return !matches!(
            w.status.as_str(),
            "ended" | "failed" | "cancelled" | "dismissed"
        );
    }
    matches!(
        step.status.as_str(),
        "running" | "active" | "waiting" | "pending" | "bound" | "blocked"
    )
}

/// Returns the live session overlay for `step` only when `step.run_turn_id`
/// does not conflict with `overlay.active_turn_id`.
fn step_matching_overlay<'a>(
    app: &'a UiApp,
    step: &WorkflowStepRow,
) -> Option<&'a SessionLiveOverlay> {
    let sid = step.target_ref.as_deref()?;
    let ov = app.snapshot.router_status.session_overlays.get(sid)?;
    if overlay_turn_conflicts(step.run_turn_id.as_deref(), ov) {
        return None;
    }
    Some(ov)
}

/// Returns `true` when `step` is bound to a session whose live overlay reports
/// a different `active_turn_id` than `step.run_turn_id`.
fn step_has_turn_conflict(app: &UiApp, step: &WorkflowStepRow) -> bool {
    let Some(sid) = step.target_ref.as_deref() else {
        return false;
    };
    let Some(ov) = app.snapshot.router_status.session_overlays.get(sid) else {
        return false;
    };
    overlay_turn_conflicts(step.run_turn_id.as_deref(), ov)
}

/// Returns `true` when `rollup` carries any non-zero count or `decision_needed`.
fn rollup_has_any(r: &WorkflowRunRollup) -> bool {
    r.running > 0
        || r.queued > 0
        || r.paused > 0
        || r.ready > 0
        || r.failed > 0
        || r.done > 0
        || r.ended_no_delivery > 0
        || r.unknown > 0
        || r.blocked > 0
        || r.cancelled > 0
        || r.decision_needed
}

/// Returns `true` when `rollup` has non-running attention states (`queued`, `blocked`,
/// `paused`, `failed`, `ended_no_delivery`, `unknown`, or `decision_needed`).
fn rollup_has_attention(r: &WorkflowRunRollup) -> bool {
    r.queued > 0
        || r.blocked > 0
        || r.paused > 0
        || r.failed > 0
        || r.ended_no_delivery > 0
        || r.unknown > 0
        || r.decision_needed
}

/// Formats concise English status segments from `WorkflowRunRollup`, including
/// optional `unconfirmed` count for Execute steps downgraded from stale `running`.
fn format_rollup_parts(r: &WorkflowRunRollup, unconfirmed: usize) -> Vec<String> {
    let mut parts = Vec::new();
    if r.running > 0 {
        parts.push(format!("{} running", r.running));
    }
    if r.queued > 0 {
        parts.push(format!("{} queued", r.queued));
    }
    if r.blocked > 0 {
        parts.push(format!("{} blocked", r.blocked));
    }
    if r.paused > 0 {
        parts.push(format!("{} paused", r.paused));
    }
    if r.failed > 0 {
        parts.push(format!("{} failed", r.failed));
    }
    if r.ended_no_delivery > 0 {
        parts.push(format!("{} ended", r.ended_no_delivery));
    }
    if r.unknown > 0 {
        parts.push(format!("{} unknown", r.unknown));
    }
    if unconfirmed > 0 {
        parts.push(format!("{unconfirmed} unconfirmed"));
    }
    if r.ready > 0 {
        parts.push(format!("{} ready", r.ready));
    }
    let has_non_done_attention = r.blocked > 0
        || r.failed > 0
        || r.paused > 0
        || r.queued > 0
        || r.ended_no_delivery > 0
        || r.unknown > 0
        || unconfirmed > 0;
    if r.done > 0 && (parts.is_empty() || has_non_done_attention || r.cancelled > 0) {
        parts.push(format!("{} done", r.done));
    }
    if r.cancelled > 0 {
        parts.push(format!("{} cancelled", r.cancelled));
    }
    if r.decision_needed {
        parts.push("Decision needed".to_owned());
    }
    parts
}

fn rollup_glyph_and_style(
    r: &WorkflowRunRollup,
    unconfirmed: usize,
    theme: &ThemeBundle,
) -> (&'static str, Style) {
    if r.blocked > 0 {
        ("!", theme.styles.failure().add_modifier(Modifier::BOLD))
    } else if r.failed > 0 || r.unknown > 0 {
        if r.paused > 0 {
            ("⏸", theme.styles.warning().add_modifier(Modifier::BOLD))
        } else {
            ("!", theme.styles.failure().add_modifier(Modifier::BOLD))
        }
    } else if r.paused > 0 {
        ("⏸", theme.styles.warning().add_modifier(Modifier::BOLD))
    } else if unconfirmed > 0 {
        ("!", theme.styles.warning().add_modifier(Modifier::BOLD))
    } else if r.queued > 0 {
        ("◌", theme.styles.warning())
    } else if r.decision_needed || r.ready > 0 || r.ended_no_delivery > 0 {
        ("◆", theme.styles.warning())
    } else if r.cancelled > 0 && r.done == 0 {
        ("⊘", theme.styles.meta())
    } else {
        ("✓", theme.styles.success())
    }
}

fn is_alert_step(step: &WorkflowStepRow) -> bool {
    step.semantic_kind.as_deref() == Some("alert") || step.target_kind == "alert"
}

/// Returns `true` when the Host live overlay explicitly reports this `Execute`
/// step's session as actively executing (without a `run_turn_id` conflict).
fn is_execute_overlay_running_now(app: &UiApp, step: &WorkflowStepRow) -> bool {
    let Some(sid) = step.target_ref.as_deref() else {
        return false;
    };
    let Some(ov) = app.snapshot.router_status.session_overlays.get(sid) else {
        return false;
    };
    if overlay_turn_conflicts(step.run_turn_id.as_deref(), ov) {
        return false;
    }
    is_session_busy(
        ov.host_status.as_deref(),
        ov.live_activity.as_deref(),
        "idle",
    )
}

/// Single authoritative predicate for whether an `Execute` step is currently in a
/// silent `waiting_peer` wait (`status="waiting", badge=Some("waiting_peer")`,
/// legacy `badge=Some("waiting_peer")`, or waiting_peer-only reports) while the
/// Host live overlay is NOT actively executing this session+turn.
fn is_execute_waiting_peer_step(
    app: &UiApp,
    _detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    if step.stage != StepStage::Execute {
        return false;
    }
    let marked_waiting_peer = step.badge.as_deref() == Some("waiting_peer")
        || (matches!(step.status.as_str(), "waiting" | "paused")
            && is_waiting_peer_only_execute(run, step));
    if !marked_waiting_peer {
        return false;
    }
    !is_execute_overlay_running_now(app, step)
}

/// Unified Execute status correction shared by RESULTS swimlanes, RESULTS footer,
/// and PROCESS rows. When a ledger step says `running`/`working` yet live truth
/// (`is_step_running_now`) is false (e.g. Turn conflict or Host idle without
/// settlement), downgrades to `"unconfirmed"` instead of falsely showing `"running"`.
fn effective_execute_status<'a>(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &'a WorkflowStepRow,
) -> &'a str {
    if step.status == "cancelled"
        || step
            .badge
            .as_deref()
            .is_some_and(|b| b.eq_ignore_ascii_case("cancelled"))
    {
        return "cancelled";
    }
    if is_execute_step_queued_in_context(app, detail, run, step) {
        return "queued";
    }
    if step.target_kind == "helper" && is_helper_step_expired(app, &detail.thread, step) {
        return match step.status.as_str() {
            "failed" => "failed",
            "cancelled" => "cancelled",
            "dismissed" => "dismissed",
            _ => "expired",
        };
    }
    if is_step_running_now(app, detail, run, step) {
        return "running";
    }
    if is_execute_waiting_peer_step(app, detail, run, step) {
        return "waiting";
    }
    if matches!(
        step.status.as_str(),
        "running" | "active" | "dispatched" | "working" | "in_progress"
    ) {
        return "unconfirmed";
    }
    normalize_executor_status_label(&step.status)
}

/// Computes the effective inactive rollup and count of unconfirmed (downgraded
/// stale `running`) Execute steps for a Run, guaranteeing consistent state across
/// RESULTS footer and PROCESS Run header.
fn effective_run_rollup(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    is_active: bool,
) -> (WorkflowRunRollup, usize) {
    let mut eff = run.rollup.clone();
    if eff.blocked == 0
        && (run.status == "blocked"
            || run
                .steps
                .iter()
                .any(|s| s.stage == StepStage::Execute && s.status == "blocked"))
    {
        eff.blocked = run
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Execute && s.status == "blocked")
            .count()
            .max(1);
    }
    let queued_execs = run
        .steps
        .iter()
        .filter(|s| {
            s.stage == StepStage::Execute && is_execute_step_queued_in_context(app, detail, run, s)
        })
        .count();
    let extra_queued = queued_execs.saturating_sub(eff.queued);
    if extra_queued > 0 {
        eff.queued += extra_queued;
        eff.running = eff.running.saturating_sub(extra_queued);
    }
    let cancelled_execs = run
        .steps
        .iter()
        .filter(|s| {
            s.stage == StepStage::Execute
                && (s.status == "cancelled"
                    || s.badge
                        .as_deref()
                        .is_some_and(|b| b.eq_ignore_ascii_case("cancelled")))
        })
        .count();
    let extra_cancelled = cancelled_execs.saturating_sub(eff.cancelled);
    if extra_cancelled > 0 {
        eff.cancelled += extra_cancelled;
        let legacy_failed_cancelled = run
            .steps
            .iter()
            .filter(|s| {
                s.stage == StepStage::Execute
                    && s.status == "failed"
                    && s.badge
                        .as_deref()
                        .is_some_and(|b| b.eq_ignore_ascii_case("cancelled"))
            })
            .count();
        eff.failed = eff
            .failed
            .saturating_sub(extra_cancelled.min(legacy_failed_cancelled));
    }
    let waiting_peer_legacy_running = run
        .steps
        .iter()
        .filter(|s| {
            s.stage == StepStage::Execute
                && matches!(
                    s.status.as_str(),
                    "running" | "active" | "dispatched" | "working" | "in_progress"
                )
                && is_execute_waiting_peer_step(app, detail, run, s)
        })
        .count();
    if waiting_peer_legacy_running > 0 {
        eff.running = eff.running.saturating_sub(waiting_peer_legacy_running);
    }
    let unconfirmed_execs = run
        .steps
        .iter()
        .filter(|s| {
            s.stage == StepStage::Execute
                && effective_execute_status(app, detail, run, s) == "unconfirmed"
        })
        .count();
    let unconfirmed = if !is_active {
        let stale_running = eff.running;
        eff.running = 0;
        unconfirmed_execs.max(stale_running)
    } else {
        unconfirmed_execs
    };
    (eff, unconfirmed)
}

fn normalize_executor_status_label(status: &str) -> &str {
    match status {
        "waiting" => "paused",
        "completed" => "done",
        "ended_no_delivery" => "ended",
        "in_progress" | "active" | "dispatched" => "running",
        other => other,
    }
}

/// Returns `true` when a workflow step is actively executing right now (drives Braille spinner).
pub fn is_step_running_now(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    match step.stage {
        StepStage::Route => {
            if matches!(
                step.status.as_str(),
                "done"
                    | "completed"
                    | "handled"
                    | "paused"
                    | "ended"
                    | "ended_no_delivery"
                    | "failed"
                    | "cancelled"
                    | "blocked"
            ) {
                return false;
            }
            step.status == "running"
                || (app.router_is_routing()
                    && detail.runs.last().is_some_and(|r| r.run_seq == run.run_seq)
                    && matches!(run.status.as_str(), "running" | "pending" | "claimed"))
        }
        StepStage::Execute => {
            if step.target_kind == "helper" && is_helper_step_expired(app, &detail.thread, step) {
                return false;
            }
            if is_execute_step_queued_in_context(app, detail, run, step) {
                return false;
            }
            if step.target_kind == "worker"
                && (is_historical_settled_worker_run(detail, run, step)
                    || is_unbound_direct_worker_step(run, step))
            {
                return false;
            }
            if is_execute_waiting_peer_step(app, detail, run, step) {
                return false;
            }
            if matches!(
                step.status.as_str(),
                "done"
                    | "completed"
                    | "paused"
                    | "ended"
                    | "ended_no_delivery"
                    | "failed"
                    | "blocked"
                    | "cancelled"
                    | "dismissed"
                    | "expired"
                    | "unknown"
                    | "queued"
            ) {
                return false;
            }
            if let Some(sid) = step.target_ref.as_deref()
                && let Some(ov) = app.snapshot.router_status.session_overlays.get(sid)
            {
                if overlay_turn_conflicts(step.run_turn_id.as_deref(), ov) {
                    return false;
                }
                return is_session_busy(
                    ov.host_status.as_deref(),
                    ov.live_activity.as_deref(),
                    &step.status,
                );
            }
            matches!(step.status.as_str(), "running" | "active" | "dispatched")
        }
        StepStage::Report | StepStage::Peer | StepStage::Trigger | StepStage::Deliver => false,
    }
}

/// Single source of truth for whether a Run is actively executing right now.
/// Never marks a `paused` / `failed` / `ended_no_delivery` / settled Run active.
pub fn is_run_active_now(app: &UiApp, detail: &ThreadWorkflowDetail, run: &WorkflowRunRow) -> bool {
    if is_queued_unbound_direct_run(run) {
        return false;
    }
    // When Execute steps exist on this Run, rely strictly on per-step live truth
    // (which enforces `active_turn_id` conflict isolation, Host idle suppression,
    // expired helper checks, and settled-step guards) — never let a stale
    // `rollup.running > 0` override a Turn-mismatched or Host-idle Execute step.
    if run.steps.iter().any(|s| s.stage == StepStage::Execute) {
        return run
            .steps
            .iter()
            .any(|s| is_step_running_now(app, detail, run, s));
    }
    if run
        .steps
        .iter()
        .any(|s| is_step_running_now(app, detail, run, s))
    {
        return true;
    }
    if run.rollup.running > 0 {
        return true;
    }
    if rollup_has_any(&run.rollup) {
        return false;
    }
    matches!(
        run.status.as_str(),
        "running" | "active" | "pending" | "claimed"
    )
}

/// Returns `true` when `step` is a persistent Worker Execute step belonging to
/// a historical settled or superseded Run (not the latest run on the Thread and
/// either reused by a later Run/Direct Run or already settled in a non-active
/// status including `waiting`/`blocked`), so a later Run never falsely marks
/// this historical Run live or leaks the live session stream into it.
fn is_historical_settled_worker_run(
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    if step.stage != StepStage::Execute || step.target_kind != "worker" {
        return false;
    }
    let is_not_latest = detail
        .runs
        .last()
        .is_some_and(|latest| latest.run_seq != run.run_seq);
    let run_settled = matches!(
        run.status.as_str(),
        "done"
            | "completed"
            | "handled"
            | "failed"
            | "cancelled"
            | "review"
            | "waiting"
            | "blocked"
    );
    let step_not_active = !matches!(step.status.as_str(), "running" | "active" | "dispatched");
    let reused_later = worker_reused_in_later_run(detail, run, step);
    is_not_latest && (reused_later || (run_settled && step_not_active))
}

/// Returns `true` when `step` is a Direct Worker follow-up with no bound Turn
/// whose delivery is queued (`queued_effect` / `dispatching` / `pending` /
/// `queued`), failed (`failed`), or unconfirmed (`unknown`). Such steps never
/// claim live execution status, never open `[Full ↗]` against the shared
/// Worker session, and never borrow another Run's transcript.
pub fn is_unbound_direct_worker_step(run: &WorkflowRunRow, step: &WorkflowStepRow) -> bool {
    run.trigger_kind == "direct"
        && step.stage == StepStage::Execute
        && step.target_kind == "worker"
        && step
            .run_turn_id
            .as_deref()
            .is_none_or(|t| t.trim().is_empty())
        && (matches!(
            step.badge.as_deref(),
            Some(
                "queued_effect" | "dispatching" | "pending" | "waiting_turn" | "failed" | "unknown"
            )
        ) || matches!(
            step.status.as_str(),
            "failed" | "unknown" | "pending" | "queued"
        ))
}

/// Returns `true` when `step` is a Direct Worker follow-up that is still queued
/// (`queued_effect` / `dispatching` / `pending` / `waiting_turn`) and has not bound a new Turn yet.
fn is_queued_direct_worker_step(run: &WorkflowRunRow, step: &WorkflowStepRow) -> bool {
    run.trigger_kind == "direct"
        && step.stage == StepStage::Execute
        && step.target_kind == "worker"
        && step
            .run_turn_id
            .as_deref()
            .is_none_or(|t| t.trim().is_empty())
        && (matches!(
            step.badge.as_deref(),
            Some("queued_effect" | "dispatching" | "pending" | "waiting_turn")
        ) || matches!(step.status.as_str(), "pending" | "queued"))
}

/// Returns `true` when an Execute step (regular task or direct follow-up) is
/// queued/pending without a bound Turn — must NEVER borrow another Turn's live
/// session busy state or transcript.
pub fn is_queued_execute_step(run: &WorkflowRunRow, step: &WorkflowStepRow) -> bool {
    if step.stage != StepStage::Execute {
        return false;
    }
    if is_queued_direct_worker_step(run, step) {
        return true;
    }
    if step.status == "queued" {
        return true;
    }
    let has_turn = step
        .run_turn_id
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty());
    !has_turn
        && matches!(
            step.badge.as_deref(),
            Some("queued_effect" | "dispatching" | "pending" | "queued" | "waiting_turn")
        )
}

/// Returns `true` when a Worker Execute step has no bound Turn yet (unbound
/// Direct follow-up OR queued regular task) and must stay isolated from the
/// shared Worker session's live transcript and `[Full ↗]` inspector.
pub fn is_unbound_worker_step(run: &WorkflowRunRow, step: &WorkflowStepRow) -> bool {
    is_unbound_direct_worker_step(run, step)
        || (step.target_kind == "worker" && is_queued_execute_step(run, step))
}

/// UI defense-in-depth: returns `true` when an unbound Execute step (`run_turn_id.is_none()`)
/// targets a session whose live overlay reports an `active_turn_id` that already belongs
/// to an earlier Run (`other.run_seq < run.run_seq`) on the same session (via Execute or
/// Report steps). Prevents a later unbound Run from ever borrowing an earlier Run's live
/// state or transcript even on legacy/synthetic records without `waiting_turn` badges.
pub fn is_unbound_step_blocked_by_earlier_active_turn(
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
    detail: &ThreadWorkflowDetail,
    status: &RouterStatus,
) -> bool {
    if step.stage != StepStage::Execute {
        return false;
    }
    if step
        .run_turn_id
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty())
    {
        return false;
    }
    let Some(sid) = step
        .target_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    let Some(active_tid) = status
        .session_overlays
        .get(sid)
        .and_then(|ov| ov.active_turn_id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    detail.runs.iter().any(|earlier| {
        earlier.run_seq < run.run_seq
            && earlier.steps.iter().any(|s| match s.stage {
                StepStage::Execute => {
                    s.target_ref.as_deref().map(str::trim) == Some(sid)
                        && s.run_turn_id.as_deref().map(str::trim) == Some(active_tid)
                }
                StepStage::Report => {
                    let rep_matches = s.run_turn_id.as_deref().map(str::trim) == Some(active_tid)
                        || s.target_ref.as_deref().map(str::trim).is_some_and(|rid| {
                            detail.reports.iter().any(|r| {
                                r.id == rid
                                    && r.session_id.trim() == sid
                                    && r.turn_id.trim() == active_tid
                            })
                        });
                    rep_matches
                        && (s.parent_executor_id.is_none()
                            || earlier.steps.iter().any(|ex| {
                                ex.stage == StepStage::Execute
                                    && ex.target_ref.as_deref().map(str::trim) == Some(sid)
                            }))
                }
                _ => false,
            })
    })
}

fn is_execute_step_queued_in_context(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    is_queued_execute_step(run, step)
        || is_unbound_step_blocked_by_earlier_active_turn(
            run,
            step,
            detail,
            &app.snapshot.router_status,
        )
}

pub fn is_unbound_worker_step_in_context(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    is_unbound_worker_step(run, step)
        || (step.target_kind == "worker"
            && is_unbound_step_blocked_by_earlier_active_turn(
                run,
                step,
                detail,
                &app.snapshot.router_status,
            ))
}

/// Returns `true` when an earlier Run (`run_seq < run.run_seq`) on the same
/// Thread still has an active, un-settled Execute step on the same Worker session.
fn has_earlier_running_worker_step(
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    let Some(sid) = step
        .target_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    detail.runs.iter().any(|earlier| {
        earlier.run_seq < run.run_seq
            && !matches!(
                earlier.status.as_str(),
                "done"
                    | "completed"
                    | "handled"
                    | "failed"
                    | "cancelled"
                    | "review"
                    | "waiting"
                    | "blocked"
            )
            && earlier.steps.iter().any(|s| {
                s.stage == StepStage::Execute
                    && s.target_kind == "worker"
                    && s.target_ref.as_deref().map(str::trim) == Some(sid)
                    && matches!(s.status.as_str(), "running" | "active" | "dispatched")
            })
    })
}

/// Returns `true` when a Direct Run is queued without a bound Worker Turn yet
/// (regardless of whether an earlier Worker Run is still running or already
/// settled behind an `unknown` barrier / dispatch queue).
fn is_queued_unbound_direct_run(run: &WorkflowRunRow) -> bool {
    run.steps
        .iter()
        .any(|s| is_queued_direct_worker_step(run, s))
}

/// Returns `true` strictly when a later Run (`run_seq > run.run_seq`) on the
/// same Thread has actually started/executed against the exact same persistent
/// Worker session (`target_ref`). Queued or failed-to-deliver Direct follow-ups
/// without a bound Turn never supersede an earlier still-running Worker Run.
fn worker_reused_in_later_run(
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    if step.stage != StepStage::Execute || step.target_kind != "worker" {
        return false;
    }
    let Some(sid) = step
        .target_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    detail.runs.iter().any(|later| {
        later.run_seq > run.run_seq
            && later.steps.iter().any(|s| {
                if s.stage != StepStage::Execute
                    || s.target_kind != "worker"
                    || s.target_ref.as_deref().map(str::trim) != Some(sid)
                {
                    return false;
                }
                let has_turn = s
                    .run_turn_id
                    .as_deref()
                    .is_some_and(|t| !t.trim().is_empty());
                if later.trigger_kind == "direct" {
                    has_turn
                        || matches!(
                            s.badge.as_deref(),
                            Some("answered" | "turn_failed" | "direct")
                        )
                } else {
                    has_turn
                        || (!matches!(s.status.as_str(), "pending" | "queued")
                            && !matches!(
                                s.badge.as_deref(),
                                Some("pending" | "queued" | "queued_effect" | "dispatching")
                            ))
                }
            })
    })
}

/// Computes the active Composer target based on current mode, Thread, and Node Inspector.
pub fn flow_composer_target(app: &UiApp) -> ComposerTarget {
    if app.snapshot.loaded && !app.snapshot.ledger_ok {
        return ComposerTarget::Unavailable {
            reason: "Ledger unavailable".to_owned(),
        };
    }
    if app.all_chat_selected {
        return ComposerTarget::RouterNewThread;
    }

    let detail = app.matching_thread_detail();
    let thread = app.selected_thread_row();

    if app.selected_unconfirmed_id.is_none() && app.selected_thread_id.is_some() && thread.is_none()
    {
        return ComposerTarget::Unavailable {
            reason: "Selected thread unavailable".to_owned(),
        };
    }

    // In Node Inspector: only live Worker / live Helper Execute steps switch Composer to Direct!
    if let Some(insp) = app.inspector.as_ref()
        && insp.step.stage == StepStage::Execute
    {
        if insp.step.target_kind == "worker"
            && is_worker_step_live(app, detail, &insp.step)
            && let Some(aid) = insp
                .step
                .secondary_ref
                .clone()
                .or_else(|| thread.and_then(|t| t.primary_worker_id.clone()))
        {
            let raw_profile = detail
                .and_then(|d| d.task_dossier.as_ref())
                .and_then(|dos| dos.assignment.as_ref())
                .filter(|w| w.id == aid)
                .map(|w| w.worker_profile.clone())
                .unwrap_or_else(|| insp.step.title.clone());
            let worker_profile =
                format_agent_label(&app.snapshot.router_status.agent_names, &raw_profile);
            let thread_title = thread
                .map(|t| t.title.clone())
                .unwrap_or_else(|| insp.step.title.clone());
            return ComposerTarget::DirectWorker {
                assignment_id: aid,
                session_id: insp.step.target_ref.clone(),
                worker_profile,
                thread_title,
            };
        }
        if insp.step.target_kind == "helper"
            && let Some(t) = thread
            && !is_helper_step_expired(app, t, &insp.step)
            && let Some(sid) = insp
                .step
                .target_ref
                .as_deref()
                .filter(|s| !s.trim().is_empty())
        {
            let member = insp
                .step
                .secondary_ref
                .clone()
                .or_else(|| {
                    detail
                        .and_then(|d| d.helpers.iter().find(|h| h.session_id == sid))
                        .map(|h| h.member.clone())
                })
                .unwrap_or_else(|| short_id(sid));
            return ComposerTarget::DirectHelper {
                session_id: sid.to_owned(),
                member,
            };
        }
    }

    // Explicit inline `[Direct]` activation on a live Execute step.
    // Never fall through to an unrelated `active_direct_agent` while a historical/non-live
    // Execute Inspector is open (would misroute messages written in old-session context).
    let inspector_on_execute = app
        .inspector
        .as_ref()
        .is_some_and(|insp| insp.step.stage == StepStage::Execute);
    if !inspector_on_execute
        && let Some(da) = app.active_direct_agent.as_ref()
        && let Some(t) = thread
        && da.thread_id == t.id
    {
        let step_live = detail.is_some_and(|d| {
            d.runs.iter().flat_map(|r| r.steps.iter()).any(|s| {
                if s.stage != StepStage::Execute || s.target_kind != da.target_kind {
                    return false;
                }
                if da.target_kind == "worker" {
                    let matches_id = if let Some(expected_sid) = da
                        .session_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        !is_worker_session_rotated(detail, &da.target_id, expected_sid)
                            && s.target_ref.as_deref().map(str::trim) == Some(expected_sid)
                    } else {
                        s.secondary_ref.as_deref() == Some(da.target_id.as_str())
                    };
                    matches_id && is_worker_step_live(app, detail, s)
                } else {
                    s.target_ref.as_deref() == Some(da.target_id.as_str())
                        && !is_helper_step_expired(app, t, s)
                }
            })
        });
        if step_live {
            if da.target_kind == "worker" {
                let friendly =
                    format_agent_label(&app.snapshot.router_status.agent_names, &da.label);
                return ComposerTarget::DirectWorker {
                    assignment_id: da.target_id.clone(),
                    session_id: da.session_id.clone(),
                    worker_profile: friendly,
                    thread_title: t.title.clone(),
                };
            }
            if da.target_kind == "helper" {
                return ComposerTarget::DirectHelper {
                    session_id: da.target_id.clone(),
                    member: da.label.clone(),
                };
            }
        }
    }

    // Mandatory in-place Thread continuation whenever a Thread is selected.
    if app.selected_unconfirmed_id.is_none()
        && let Some(t) = thread
    {
        let scope = if t.kind == ThreadKind::Project {
            t.scope
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        let primary_task_id = if scope.is_some() {
            t.primary_task_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        return ComposerTarget::ThreadFollowUp {
            thread_id: t.id.clone(),
            title: t.title.clone(),
            scope,
            primary_task_id,
        };
    }

    ComposerTarget::RouterNewThread
}

/// Computes desired Composer height matching native `minicore-tui` (`MIN_ROWS = 4`).
pub fn desired_composer_rows(comp: &composer::Composer, width: u16, avail_h: u16) -> u16 {
    let min_h = if avail_h >= 12 {
        MIN_ROWS
    } else {
        MIN_ROWS.min(usize::from(avail_h.saturating_sub(3)).max(2))
    };
    let max_h = composer::max_rows(avail_h)
        .min(usize::from(avail_h / 3).max(min_h))
        .max(min_h);
    if comp.is_empty() {
        return min_h as u16;
    }
    let inner = usize::from(width).saturating_sub(3).max(4);
    let wrapped = wrap::wrap(&comp.display(), inner).len();
    wrapped.saturating_add(2).clamp(min_h, max_h) as u16
}

/// Returns `true` if `key` matches the current selection in `Threads`.
pub fn entry_is_selected(app: &UiApp, key: &FlowItemKey) -> bool {
    match key {
        FlowItemKey::AllChat => app.all_chat_selected,
        FlowItemKey::Unconfirmed(id) => {
            !app.all_chat_selected && app.selected_unconfirmed_id.as_deref() == Some(id.as_str())
        }
        FlowItemKey::Thread(id) => {
            !app.all_chat_selected
                && app.selected_unconfirmed_id.is_none()
                && app.selected_thread_row().is_some_and(|t| t.id == *id)
        }
    }
}

/// Builds the ordered, filtered unified Thread inbox list entries with
/// [`FlowItemKey::AllChat`] permanently pinned at index `0` (never hidden by
/// category filters or `/` text search).
pub fn build_list_entries(app: &UiApp) -> Vec<FlowListEntry> {
    let theme = &app.theme;
    let tz = app.display_time_zone();

    // 0. Permanently pinned `Chat · All Messages` entry at index 0.
    let unconf_router_count = app
        .local_unconfirmed
        .iter()
        .filter(|u| u.target_kind == "router")
        .count();
    let latest_chat_ts = app
        .snapshot
        .chat_messages
        .last()
        .map(|m| m.created_at)
        .or_else(|| app.snapshot.threads.iter().map(|t| t.updated_at).max());
    let chat_glyph = if app.router_is_routing() {
        app.spinner_glyph()
    } else {
        "◎"
    };
    let chat_sub = if unconf_router_count > 0 {
        format!("⚠ {unconf_router_count} unconfirmed · not resent")
    } else {
        "All messages · new thread".to_owned()
    };
    let mut out = vec![FlowListEntry {
        key: FlowItemKey::AllChat,
        kind: None,
        title: "Chat · All Messages".to_owned(),
        subtitle: chat_sub,
        subtitle_prefix: None,
        glyph: chat_glyph,
        glyph_style: theme.styles.accent(),
        right_badge: latest_chat_ts.map(|ts| {
            (
                format_relative_time(ts, app.now_ms, tz),
                theme.styles.meta(),
            )
        }),
        search_haystack: "chat all messages router new thread".to_owned(),
        archived: false,
    }];

    let mut body = Vec::new();

    // 1. Local unconfirmed Router messages pinned at top in All / Attn tabs.
    if matches!(
        app.thread_filter,
        ThreadFilterTab::All | ThreadFilterTab::Attn
    ) {
        for item in app
            .local_unconfirmed
            .iter()
            .filter(|u| u.target_kind == "router")
        {
            let (_, body_text) = split_scoped_message(&item.text);
            let title = single_line_preview(
                if body_text.is_empty() {
                    &item.text
                } else {
                    body_text
                },
                64,
            );
            let rel = format_relative_time(item.created_at, app.now_ms, tz);
            let haystack = format!("unconfirmed {} {}", item.text, item.error).to_ascii_lowercase();
            body.push(FlowListEntry {
                key: FlowItemKey::Unconfirmed(item.message_id.clone()),
                kind: None,
                title,
                subtitle: "Unconfirmed · not auto-resent".to_owned(),
                subtitle_prefix: None,
                glyph: "!",
                glyph_style: theme.styles.failure().add_modifier(Modifier::BOLD),
                right_badge: Some((rel, theme.styles.failure())),
                search_haystack: haystack,
                archived: false,
            });
        }
    }

    // 2. Partition threads into `Projects` (1 Project = 1 Thread) and `Ad-hoc (7d)`,
    //    each bucketed by priority (`needs_you` -> `active` -> `pinned` -> rest).
    let mut project_buckets: [Vec<FlowListEntry>; 4] = Default::default();
    let mut adhoc_buckets: [Vec<FlowListEntry>; 4] = Default::default();
    for thread in &app.snapshot.threads {
        let include = match app.thread_filter {
            ThreadFilterTab::All => true,
            ThreadFilterTab::Attn => thread.needs_you || thread.active,
            ThreadFilterTab::Project => thread.kind == ThreadKind::Project,
            ThreadFilterTab::Adhoc => thread.kind == ThreadKind::Adhoc,
        };
        if !include {
            continue;
        }
        let bucket = usize::from(thread_priority_bucket(thread)).min(3);
        let entry = format_thread_entry(
            thread,
            &app.snapshot.router_status.agent_names,
            &app.snapshot.project_task_counts,
            app.now_ms,
            tz,
            theme,
        );
        match thread.kind {
            ThreadKind::Project => project_buckets[bucket].push(entry),
            ThreadKind::Adhoc => adhoc_buckets[bucket].push(entry),
        }
    }
    for bucket in project_buckets {
        body.extend(bucket);
    }
    for bucket in adhoc_buckets {
        body.extend(bucket);
    }

    let needle = app.list_filter.trim().to_ascii_lowercase();
    if !needle.is_empty() {
        body.retain(|e| e.search_haystack.contains(&needle));
    }
    out.extend(body);
    out
}

fn format_task_counts_summary(counts: &TaskCounts) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if counts.blocked > 0 {
        parts.push(format!("{} blocked", counts.blocked));
    }
    if counts.in_progress > 0 {
        parts.push(format!("{} doing", counts.in_progress));
    }
    if counts.todo > 0 {
        parts.push(format!("{} todo", counts.todo));
    }
    if counts.review > 0 {
        parts.push(format!("{} review", counts.review));
    }
    if counts.done > 0 {
        parts.push(format!("{} done", counts.done));
    }
    if parts.is_empty() && counts.backlog > 0 {
        parts.push(format!("{} backlog", counts.backlog));
    }
    if counts.cancelled > 0 {
        parts.push(format!("{} cancelled", counts.cancelled));
    }
    (!parts.is_empty()).then(|| parts.join(" · "))
}

fn task_counts_from_rows(tasks: &[TaskFlowRow]) -> TaskCounts {
    let mut counts = TaskCounts::default();
    for t in tasks {
        counts.total += 1;
        let is_blocked = t
            .blocked_reason
            .as_deref()
            .is_some_and(|r| !r.trim().is_empty())
            && !is_task_terminal(&t.status);
        if is_blocked || t.status == "blocked" {
            counts.blocked += 1;
        }
        match t.status.as_str() {
            "backlog" => counts.backlog += 1,
            "todo" => counts.todo += 1,
            "in_progress" => counts.in_progress += 1,
            "review" => counts.review += 1,
            "done" => counts.done += 1,
            "cancelled" => counts.cancelled += 1,
            _ => {}
        }
    }
    counts
}

fn format_thread_entry(
    thread: &ThreadSummaryRow,
    agent_names: &HashMap<String, String>,
    project_task_counts: &HashMap<String, TaskCounts>,
    now_ms: i64,
    tz: &TimeZone,
    theme: &ThemeBundle,
) -> FlowListEntry {
    let archived = thread.archived_at.is_some();
    let (glyph, glyph_style) = if archived {
        ("·", theme.styles.faint())
    } else if thread.needs_you && thread.status == "blocked" {
        status_glyph_and_style("blocked", true, theme)
    } else if thread.needs_you {
        ("◆", theme.styles.warning())
    } else if thread.active {
        ("●", theme.styles.accent())
    } else {
        status_glyph_and_style(&thread.status, false, theme)
    };
    let rel_time = format_relative_time(thread.updated_at, now_ms, tz);
    let runs_label = if thread.run_count == 1 {
        "1 run".to_owned()
    } else {
        format!("{} runs", thread.run_count)
    };
    let base_title = thread
        .custom_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&thread.title);
    let friendly_executor = if thread.executor_label.trim().is_empty() {
        String::new()
    } else {
        format_agent_label(agent_names, &thread.executor_label)
    };

    let (title, subtitle_prefix, mut subtitle) = match thread.kind {
        ThreadKind::Project => {
            let scope = thread
                .scope
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let title = match scope {
                Some(sc) => {
                    let lower_t = base_title.to_ascii_lowercase();
                    let lower_sc = sc.to_ascii_lowercase();
                    if thread.custom_title.is_some() || lower_t.starts_with(&lower_sc) {
                        base_title.to_owned()
                    } else {
                        format!("{sc} · {base_title}")
                    }
                }
                None => base_title.to_owned(),
            };
            let prefix = thread
                .pinned
                .then(|| ("★".to_owned(), theme.styles.warning()));
            let counts = scope.and_then(|sc| project_task_counts.get(sc));
            let sub = if thread.active {
                let active_n = counts
                    .map(|c| c.in_progress)
                    .filter(|&n| n > 0)
                    .unwrap_or(1);
                let exec = if friendly_executor.is_empty() {
                    "Worker"
                } else {
                    friendly_executor.as_str()
                };
                format!("{active_n} active · {exec}")
            } else if let Some(summary) = counts.and_then(format_task_counts_summary) {
                summary
            } else {
                let mid = if !friendly_executor.is_empty() && friendly_executor != thread.status {
                    format!("{} · {}", thread.status, friendly_executor)
                } else {
                    thread.status.clone()
                };
                format!("{mid} · {runs_label}")
            };
            (title, prefix, sub)
        }
        ThreadKind::Adhoc => {
            let raw_exec = friendly_executor.trim();
            let exec = if raw_exec.is_empty() {
                "Direct"
            } else {
                raw_exec
                    .strip_suffix("·mem")
                    .or_else(|| raw_exec.strip_suffix(" · mem"))
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(raw_exec)
            };
            let tail = if thread.active {
                "● live".to_owned()
            } else if thread.pinned {
                "pinned".to_owned()
            } else if let Some(exp) = thread.expires_at {
                format_ttl_remaining(exp, now_ms)
            } else {
                runs_label
            };
            (
                base_title.to_owned(),
                Some(("mem".to_owned(), theme.surface.tag_mem_fg_style())),
                format!("{exec} · {tail}"),
            )
        }
    };
    if archived {
        subtitle.push_str(" · archived");
    }

    let haystack = format!(
        "{} {} {} {} {} {} {} #u{} #u{} {} {}",
        base_title,
        thread.title,
        thread.scope.as_deref().unwrap_or(""),
        thread.trigger_kind,
        thread.executor_label,
        thread.status,
        match thread.kind {
            ThreadKind::Project => "proj project",
            ThreadKind::Adhoc => "ad-hoc adhoc mem",
        },
        thread.first_user_seq,
        thread.last_user_seq,
        thread.id,
        if archived { "archived" } else { "" },
    )
    .to_ascii_lowercase();

    FlowListEntry {
        key: FlowItemKey::Thread(thread.id.clone()),
        kind: Some(thread.kind),
        title,
        subtitle,
        subtitle_prefix,
        glyph,
        glyph_style,
        right_badge: Some((rel_time, theme.styles.meta())),
        search_haystack: haystack,
        archived,
    }
}

/// Renders the unified `Threads` split workspace inside `body`.
pub fn draw_flow(
    buf: &mut Buffer,
    body: Rect,
    scrollbar_x: u16,
    app: &mut UiApp,
) -> Option<Position> {
    app.list_area = Rect::default();
    app.list_rows_area = Rect::default();
    app.list_total_items = 0;
    app.list_total_rows = 0;
    app.right_pane_area = Rect::default();
    app.slash_palette_area = Rect::default();
    app.is_wide_layout = false;

    if body.is_empty() || body.height < 5 {
        app.composer_area = Rect::default();
        app.results_doc.area = Rect::default();
        app.results_doc.scrollbar = None;
        app.process_doc.area = Rect::default();
        app.process_doc.scrollbar = None;
        app.chat.viewport.area = Rect::default();
        app.chat.viewport.scrollbar = None;
        app.chat.search_dropdown_area = Rect::default();
        return None;
    }
    let theme = app.theme;
    let wide = split::is_split(body.width, body.height);
    app.is_wide_layout = wide;
    let detail_focused = matches!(
        app.flow_focus,
        FlowFocus::Results | FlowFocus::Process | FlowFocus::Composer
    );

    if wide {
        let list_w = split::list_column_width(body.width);
        let right_w = body.width.saturating_sub(list_w + 3);
        let composer_h = desired_composer_rows(&app.composer, right_w, body.height);
        let has_reply_chip = app.reply_target.is_some()
            && matches!(
                flow_composer_target(app),
                ComposerTarget::RouterNewThread | ComposerTarget::ThreadFollowUp { .. }
            );
        let has_conflict_bar = !app.readonly_board && app.active_rejected_conflict().is_some();
        let base_above: u16 = if body.height >= composer_h.saturating_add(6) {
            2
        } else {
            1
        };
        let above_rows: u16 = base_above
            .saturating_add(u16::from(has_reply_chip))
            .saturating_add(u16::from(has_conflict_bar));
        let reserve = above_rows
            .saturating_add(composer_h)
            .min(body.height.saturating_sub(4));

        let regions = split::layout_panes_with_detail_bottom_buf(
            buf,
            body,
            list_w,
            app.narrow_detail_open,
            detail_focused,
            reserve,
            theme.styles,
        );

        if let Some(list_rect) = regions.list {
            draw_left_list(buf, list_rect, app);
        }
        if let Some(detail_rect) = regions.detail {
            app.right_pane_area = detail_rect;
            draw_right_pane(buf, detail_rect, scrollbar_x, false, app);
            let dock_y = detail_rect.bottom();
            let dock_h = body.bottom().saturating_sub(dock_y);
            let dock_rect = Rect::new(detail_rect.x, dock_y, detail_rect.width, dock_h);
            let caret = draw_docked_composer(buf, dock_rect, above_rows, composer_h, app);
            draw_slash_palette(buf, detail_rect, app);
            return caret;
        }
        app.composer_area = Rect::default();
        None
    } else {
        let show_detail = app.narrow_detail_open || detail_focused;
        if show_detail {
            let composer_h = desired_composer_rows(&app.composer, body.width, body.height);
            let has_reply_chip = app.reply_target.is_some()
                && matches!(
                    flow_composer_target(app),
                    ComposerTarget::RouterNewThread | ComposerTarget::ThreadFollowUp { .. }
                );
            let has_conflict_bar = !app.readonly_board && app.active_rejected_conflict().is_some();
            let base_above: u16 = if body.height >= composer_h.saturating_add(6) {
                2
            } else {
                1
            };
            let above_rows: u16 = base_above
                .saturating_add(u16::from(has_reply_chip))
                .saturating_add(u16::from(has_conflict_bar));
            let reserve = above_rows
                .saturating_add(composer_h)
                .min(body.height.saturating_sub(3));
            let detail_rect = Rect::new(
                body.x,
                body.y,
                body.width,
                body.height.saturating_sub(reserve),
            );
            let dock_rect = Rect::new(
                body.x,
                detail_rect.bottom(),
                body.width,
                body.bottom().saturating_sub(detail_rect.bottom()),
            );
            app.right_pane_area = detail_rect;
            draw_right_pane(buf, detail_rect, scrollbar_x, true, app);
            let caret = draw_docked_composer(buf, dock_rect, above_rows, composer_h, app);
            draw_slash_palette(buf, detail_rect, app);
            caret
        } else {
            app.composer_area = Rect::default();
            app.drawer_doc.area = Rect::default();
            app.drawer_doc.scrollbar = None;
            app.results_doc.area = Rect::default();
            app.results_doc.scrollbar = None;
            app.process_doc.area = Rect::default();
            app.process_doc.scrollbar = None;
            app.chat.viewport.area = Rect::default();
            app.chat.viewport.scrollbar = None;
            app.chat.search_dropdown_area = Rect::default();
            draw_left_list(buf, body, app);
            None
        }
    }
}

/// Draws the left `Threads` inbox pane:
/// - Row 0: `/ filter threads…`
/// - Row 1: horizontal rule
/// - Rows 2–3: permanently pinned `◎ Chat · All Messages` entry
/// - Row 4: horizontal rule
/// - Row 5: `All N  Attn M  Proj P  Ad-hoc A`
/// - Row 6: horizontal rule
/// - Rows 7..bottom: scrollable unconfirmed + filtered Threads list
fn draw_left_list(buf: &mut Buffer, area: Rect, app: &mut UiApp) {
    if area.is_empty() {
        return;
    }
    app.list_area = area;
    let theme = app.theme;
    let filter_focused = app.flow_focus == FlowFocus::ListFilter;
    let list_focused = matches!(app.flow_focus, FlowFocus::List | FlowFocus::ListFilter);

    // Row 0: `/ filter threads…` (+ optional `Archived on` indicator)
    let archived_badge = if app.include_archived {
        Some("Archived on")
    } else {
        None
    };
    let badge_w = archived_badge.map(|b| wrap::width(b) as u16).unwrap_or(0);
    let show_badge = badge_w > 0 && area.width > badge_w + 10;
    let filter_w = if show_badge {
        area.width.saturating_sub(badge_w + 1)
    } else {
        area.width
    };
    let filter_line = chrome::filter_line(
        &app.list_filter,
        "filter threads…",
        filter_focused,
        usize::from(filter_w),
        theme.styles,
    );
    buf.set_line(area.x, area.y, &filter_line, filter_w);
    if let Some(badge) = archived_badge.filter(|_| show_badge) {
        let bx = area.right().saturating_sub(badge_w);
        buf.set_string(bx, area.y, badge, theme.styles.warning());
    }
    app.hits.push(
        Rect::new(area.x, area.y, filter_w.max(1), 1),
        HitTarget::FlowFilterInput,
    );

    if area.height < 2 {
        return;
    }

    // Row 1: rule below filter prompt.
    chrome::draw_rule(
        buf,
        area.x,
        area.y + 1,
        area.width,
        filter_focused,
        theme.styles,
    );

    let entries = build_list_entries(app);

    if area.height < 3 {
        return;
    }

    // Rows 2–3: permanently pinned `Chat · All Messages` entry.
    let pinned_h = area.height.saturating_sub(2).min(2);
    let pinned_rect = Rect::new(area.x, area.y + 2, area.width, pinned_h);
    if let Some(chat_entry) = entries.first() {
        let chat_selected = entry_is_selected(app, &chat_entry.key);
        app.hits.push(pinned_rect, HitTarget::FlowPinnedChat);
        draw_sidebar_item(buf, pinned_rect, chat_entry, chat_selected, &theme);
    }

    if area.height < 5 {
        return;
    }

    // Row 4: rule below pinned Chat.
    chrome::draw_rule(buf, area.x, area.y + 4, area.width, false, theme.styles);

    if area.height < 6 {
        return;
    }

    // Row 5: `All N  Attn M  Proj P  Ad-hoc A`
    let tab_y = area.y + 5;
    let (tab_labels, active_idx) = build_filter_tab_labels(app, usize::from(area.width));
    let tab_items: Vec<(usize, &str)> = tab_labels
        .iter()
        .enumerate()
        .map(|(i, s)| (i, s.as_str()))
        .collect();
    let (_, tab_hits) = chrome::render_tabs(
        buf,
        area.x,
        tab_y,
        area.right(),
        &tab_items,
        active_idx,
        theme.styles,
    );
    for (rect, idx) in tab_hits {
        app.hits.push(rect, HitTarget::FlowFilter(idx));
    }

    if area.height < 7 {
        return;
    }

    // Row 6: focus-aware horizontal rule above scrollable Threads list.
    chrome::draw_rule(
        buf,
        area.x,
        area.y + 6,
        area.width,
        list_focused,
        theme.styles,
    );

    let list_body = Rect::new(
        area.x,
        area.y.saturating_add(7),
        area.width,
        area.height.saturating_sub(7),
    );
    app.list_rows_area = list_body;
    if list_body.is_empty() {
        return;
    }

    let thread_entries = if entries.len() > 1 {
        &entries[1..]
    } else {
        &[]
    };
    app.list_total_items = thread_entries.len();
    if thread_entries.is_empty() {
        app.list_first = 0;
        app.list_total_rows = 0;
        let msg = if !app.snapshot.loaded {
            "Loading…"
        } else if !app.snapshot.ledger_ok {
            "Ledger unavailable"
        } else if !app.list_filter.trim().is_empty() {
            "No matching threads"
        } else {
            "No threads yet — use Chat above"
        };
        set_text_clipped(
            buf,
            list_body.x,
            list_body.y,
            list_body.width,
            msg,
            theme.styles.dim(),
        );
        return;
    }

    // Build virtual sidebar rows with optional 1-row non-selectable group headers
    // (`Projects` / `Ad-hoc (7d)`) when viewing combined tabs (`All` / `Attn`).
    enum SidebarRow {
        Header(&'static str),
        Item { sub_idx: usize },
    }
    let show_group_headers = matches!(
        app.thread_filter,
        ThreadFilterTab::All | ThreadFilterTab::Attn
    );
    let mut rows: Vec<(usize, usize, SidebarRow)> = Vec::new(); // (y_start, height, kind)
    let mut cur_y = 0usize;
    let mut emitted_projects_hdr = false;
    let mut emitted_adhoc_hdr = false;
    let mut selected_item_span: Option<(usize, usize)> = None;

    for (sub_idx, entry) in thread_entries.iter().enumerate() {
        if show_group_headers {
            match entry.kind {
                Some(ThreadKind::Project) if !emitted_projects_hdr => {
                    rows.push((cur_y, 1, SidebarRow::Header("Projects")));
                    cur_y += 1;
                    emitted_projects_hdr = true;
                }
                Some(ThreadKind::Adhoc) if !emitted_adhoc_hdr => {
                    rows.push((cur_y, 1, SidebarRow::Header("Ad-hoc (7d)")));
                    cur_y += 1;
                    emitted_adhoc_hdr = true;
                }
                _ => {}
            }
        }
        let item_y = cur_y;
        if entry_is_selected(app, &entry.key) {
            // Include immediately preceding group header if this is the first item in a group.
            let top_y = rows
                .last()
                .filter(|(_, _, k)| matches!(k, SidebarRow::Header(_)))
                .map(|(hy, _, _)| *hy)
                .unwrap_or(item_y);
            selected_item_span = Some((top_y, item_y + 2));
        }
        rows.push((item_y, 2, SidebarRow::Item { sub_idx }));
        cur_y += 2;
    }

    let total_rows = cur_y;
    app.list_total_rows = total_rows;
    let view_h = usize::from(list_body.height);
    let max_first = total_rows.saturating_sub(view_h);
    let mut first = app.list_first.min(max_first);
    if !app.list_free_scroll
        && let Some((sel_top, sel_bot)) = selected_item_span
    {
        if sel_top < first {
            first = sel_top;
        } else if sel_bot > first + view_h {
            first = sel_bot.saturating_sub(view_h);
        }
    }
    first = first.min(max_first);
    app.list_first = first;

    let thumb = scrollbar::thumb(view_h, total_rows, first);
    let content_w = if thumb.is_some() {
        list_body.width.saturating_sub(2)
    } else {
        list_body.width
    };

    for (row_y, row_h, kind) in rows {
        let row_end = row_y + row_h;
        if row_end <= first || row_y >= first + view_h {
            continue;
        }
        match kind {
            SidebarRow::Header(label) => {
                let screen_y = list_body.y + (row_y - first) as u16;
                set_text_clipped(
                    buf,
                    list_body.x + 1,
                    screen_y,
                    content_w.saturating_sub(1),
                    label,
                    theme.styles.meta().add_modifier(Modifier::DIM),
                );
                // Deliberately register NO HitTarget so clicking a group header is a no-op.
            }
            SidebarRow::Item { sub_idx } => {
                let entry = &thread_entries[sub_idx];
                let selected = entry_is_selected(app, &entry.key);
                let vis_start = row_y.max(first);
                let vis_end = row_end.min(first + view_h);
                let vis_h = (vis_end - vis_start) as u16;
                let screen_y = list_body.y + (vis_start - first) as u16;
                let item_rect = Rect::new(list_body.x, screen_y, content_w, vis_h);
                // Global index in `entries` is `sub_idx + 1` (index 0 is pinned `AllChat`).
                app.hits
                    .push(item_rect, HitTarget::FlowListRow(sub_idx + 1));
                if row_y >= first {
                    draw_sidebar_item(buf, item_rect, entry, selected, &theme);
                } else {
                    // Top row scrolled above viewport: render only the 2nd subtitle row cleanly.
                    draw_sidebar_item_row2_only(buf, item_rect, entry, selected, &theme);
                }
            }
        }
    }

    if let Some(thumb) = thumb {
        scrollbar::draw_scrollbar(
            buf,
            list_body.right().saturating_sub(1),
            list_body.y,
            view_h,
            thumb,
            theme.styles,
        );
    }
}

fn draw_sidebar_item_row2_only(
    buf: &mut Buffer,
    item_rect: Rect,
    entry: &FlowListEntry,
    selected: bool,
    theme: &ThemeBundle,
) {
    if item_rect.is_empty() {
        return;
    }
    let sub_budget = usize::from(item_rect.width.saturating_sub(3)).max(4);
    let sub_style = if entry.archived {
        theme.styles.faint()
    } else {
        theme.styles.dim()
    };
    let mut row2_spans = vec![Span::raw("   ")];
    if let Some((prefix, pstyle)) = &entry.subtitle_prefix {
        let pw = wrap::width(prefix);
        if pw + 3 < sub_budget {
            row2_spans.push(Span::styled(prefix.clone(), *pstyle));
            if !entry.subtitle.is_empty() {
                let rest = single_line_preview(&entry.subtitle, sub_budget.saturating_sub(pw + 3));
                if !rest.is_empty() {
                    row2_spans.push(Span::styled(" · ", sub_style));
                    row2_spans.push(Span::styled(rest, sub_style));
                }
            }
        } else {
            row2_spans.push(Span::styled(wrap::truncate(prefix, sub_budget), *pstyle));
        }
    } else {
        row2_spans.push(Span::styled(
            single_line_preview(&entry.subtitle, sub_budget),
            sub_style,
        ));
    }
    let line2 = Line::from(row2_spans);
    buf.set_line(item_rect.x, item_rect.y, &line2, item_rect.width);
    if selected {
        buf.set_style(item_rect, theme.styles.selection());
        let rail_style = theme
            .styles
            .selection()
            .patch(theme.styles.accent().add_modifier(Modifier::BOLD));
        buf.set_string(item_rect.x, item_rect.y, rails::RAIL, rail_style);
    }
}

/// Renders one 2-row left-sidebar item (shared pixel-for-pixel by the pinned
/// `Chat` entry and every Thread / Unconfirmed item below):
/// col 0 `▎` + full-width `theme.styles.selection()` when selected.
fn draw_sidebar_item(
    buf: &mut Buffer,
    item_rect: Rect,
    entry: &FlowListEntry,
    selected: bool,
    theme: &ThemeBundle,
) {
    if item_rect.is_empty() {
        return;
    }
    let y = item_rect.y;
    let avail_h = item_rect.height;

    // Row 1: `<glyph> <title>` + right-aligned relative time.
    let total_w = usize::from(item_rect.width);
    let prefix_w = 2 + wrap::width(entry.glyph);
    let badge_w = entry
        .right_badge
        .as_ref()
        .map(|(txt, _)| wrap::width(txt))
        .unwrap_or(0);
    let badge_reserve = if badge_w > 0 && total_w > prefix_w + badge_w + 1 {
        badge_w + 1
    } else {
        0
    };
    let title_budget = total_w.saturating_sub(prefix_w + badge_reserve);
    let mut title_text = single_line_preview(&entry.title, title_budget);
    if wrap::width(&title_text) > title_budget {
        title_text = wrap::truncate(&title_text, title_budget);
    }
    let title_style = if selected {
        theme.styles.bold()
    } else if entry.archived {
        theme.styles.dim()
    } else {
        theme.styles.text()
    };

    let mut row1_spans = vec![
        Span::raw(" "),
        Span::styled(entry.glyph.to_owned(), entry.glyph_style),
        Span::raw(" "),
        Span::styled(title_text, title_style),
    ];
    if let Some((badge, bstyle)) = &entry.right_badge {
        let used = row1_spans
            .iter()
            .map(|s| wrap::width(&s.content))
            .sum::<usize>();
        let bw = wrap::width(badge);
        if total_w > used + bw {
            row1_spans.push(Span::raw(" ".repeat(total_w - used - bw)));
            row1_spans.push(Span::styled(badge.clone(), *bstyle));
        }
    }
    let line1 = Line::from(row1_spans);
    buf.set_line(item_rect.x, y, &line1, item_rect.width);

    // Row 2: optional foreground prefix (`Proj` / `mem`) + subtitle.
    if avail_h >= 2 {
        let sub_budget = usize::from(item_rect.width.saturating_sub(3)).max(4);
        let sub_style = if entry.key == FlowItemKey::AllChat && entry.subtitle.starts_with('⚠') {
            theme.surface.warning_on_surface_style()
        } else if entry.archived {
            theme.styles.faint()
        } else {
            theme.styles.dim()
        };
        let mut row2_spans = vec![Span::raw("   ")];
        if let Some((prefix, pstyle)) = &entry.subtitle_prefix {
            let pw = wrap::width(prefix);
            if pw + 3 < sub_budget {
                row2_spans.push(Span::styled(prefix.clone(), *pstyle));
                if !entry.subtitle.is_empty() {
                    let rest =
                        single_line_preview(&entry.subtitle, sub_budget.saturating_sub(pw + 3));
                    if !rest.is_empty() {
                        row2_spans.push(Span::styled(" · ", sub_style));
                        row2_spans.push(Span::styled(rest, sub_style));
                    }
                }
            } else {
                row2_spans.push(Span::styled(wrap::truncate(prefix, sub_budget), *pstyle));
            }
        } else {
            let sub_text = single_line_preview(&entry.subtitle, sub_budget);
            row2_spans.push(Span::styled(sub_text, sub_style));
        }
        let line2 = Line::from(row2_spans);
        buf.set_line(item_rect.x, y + 1, &line2, item_rect.width);
    }

    if selected {
        buf.set_style(item_rect, theme.styles.selection());
        let rail_style = theme
            .styles
            .selection()
            .patch(theme.styles.accent().add_modifier(Modifier::BOLD));
        for r in item_rect.y..item_rect.bottom() {
            buf.set_string(item_rect.x, r, rails::RAIL, rail_style);
        }
    }
}

fn build_filter_tab_labels(app: &UiApp, budget: usize) -> (Vec<String>, usize) {
    let unconf = app
        .local_unconfirmed
        .iter()
        .filter(|u| u.target_kind == "router")
        .count() as i64;
    let all_cnt = app.snapshot.threads.len() as i64 + unconf;
    let attn_cnt = app
        .snapshot
        .threads
        .iter()
        .filter(|t| t.needs_you || t.active)
        .count() as i64
        + unconf;
    let proj_cnt = app
        .snapshot
        .threads
        .iter()
        .filter(|t| t.kind == ThreadKind::Project)
        .count() as i64;
    let adhoc_cnt = app
        .snapshot
        .threads
        .iter()
        .filter(|t| t.kind == ThreadKind::Adhoc)
        .count() as i64;

    let with_counts = vec![
        fmt_tab_count("All", all_cnt),
        fmt_tab_count("Attn", attn_cnt),
        fmt_tab_count("Proj", proj_cnt),
        fmt_tab_count("Ad-hoc", adhoc_cnt),
    ];
    let bare = vec![
        "All".to_owned(),
        "Attn".to_owned(),
        "Proj".to_owned(),
        "Ad-hoc".to_owned(),
    ];
    let active = app.thread_filter.index();
    let count_refs: Vec<&str> = with_counts.iter().map(String::as_str).collect();
    if usize::from(chrome::tabs_width(&count_refs)) <= budget {
        (with_counts, active)
    } else {
        (bare, active)
    }
}

fn fmt_tab_count(label: &str, count: i64) -> String {
    if count > 0 {
        format!("{label} {count}")
    } else {
        label.to_owned()
    }
}

/// Draws the right pane: pinned `Chat · All Messages`, full-pane Node Inspector
/// (`[Full ↗]`), or the default Workflow Overview with inline step expansion.
fn draw_right_pane(
    buf: &mut Buffer,
    area: Rect,
    scrollbar_x: u16,
    narrow_mode: bool,
    app: &mut UiApp,
) {
    if area.is_empty() || area.height < 3 {
        return;
    }

    if app.all_chat_selected {
        app.flow_nodes.clear();
        app.process_run_rows.clear();
        app.drawer_doc.area = Rect::default();
        app.drawer_doc.scrollbar = None;
        app.results_doc.area = Rect::default();
        app.results_doc.scrollbar = None;
        app.process_doc.area = Rect::default();
        app.process_doc.scrollbar = None;
        app.effective_process_mode = ProcessPaneMode::Collapsed;
        chat::draw_chat_pane(buf, area, scrollbar_x, narrow_mode, app);
    } else if let Some(insp) = app.inspector.clone() {
        app.chat.viewport.area = Rect::default();
        app.chat.viewport.scrollbar = None;
        app.chat.search_dropdown_area = Rect::default();
        app.drawer_doc.area = Rect::default();
        app.drawer_doc.scrollbar = None;
        app.process_doc.area = Rect::default();
        app.process_doc.scrollbar = None;
        app.process_run_rows.clear();
        app.effective_process_mode = ProcessPaneMode::Collapsed;
        draw_inspector_pane(buf, area, scrollbar_x, narrow_mode, &insp, app);
    } else {
        app.chat.viewport.area = Rect::default();
        app.chat.viewport.scrollbar = None;
        app.chat.search_dropdown_area = Rect::default();
        draw_overview_pane(buf, area, scrollbar_x, narrow_mode, app);
    }
}

#[allow(clippy::too_many_arguments)]
fn draw_rich_header_with_links(
    buf: &mut Buffer,
    area: Rect,
    title_spans: Vec<Span<'static>>,
    meta_rows: &[Line<'static>],
    right_links: &[(String, Style, HitTarget)],
    rule_focused: bool,
    theme: &ThemeBundle,
    hits: &mut HitMap,
) -> Rect {
    let links_w: u16 = right_links
        .iter()
        .map(|(label, _, _)| wrap::width(label) as u16)
        .sum::<u16>()
        .saturating_add(right_links.len().saturating_sub(1) as u16);
    let title_budget = usize::from(area.width.saturating_sub(links_w.saturating_add(2)).max(6));
    let title_line = Line::from(rails::clip(title_spans, title_budget));

    let body = split::draw_rich_detail_header_buf(
        buf,
        area,
        theme.styles,
        &title_line,
        meta_rows,
        rule_focused,
    );

    let mut rx = area.right();
    for (label, style, target) in right_links.iter().rev() {
        let bw = wrap::width(label) as u16;
        if bw == 0 || rx <= area.x + 6 {
            break;
        }
        let bx = rx.saturating_sub(bw);
        if bx <= area.x + 4 {
            break;
        }
        buf.set_string(bx, area.y, label, *style);
        hits.push(Rect::new(bx, area.y, bw, 1), target.clone());
        rx = bx.saturating_sub(1);
    }

    body
}

/// Renders State ①: Plan A dual-viewport Thread view:
/// - Compact 2–3 row borderless header (with clickable `Tasks` / `Memory` / `Triggers` drawers)
/// - Upper `RESULTS` viewport (ALWAYS visible, even when `PROCESS` is expanded)
/// - 1-row clickable `PROCESS` divider bar (`Split` / `Collapsed` / `Expanded`)
/// - Lower `PROCESS` (Runs) viewport (pure process tree without duplicating final Deliver prose)
fn draw_overview_pane(
    buf: &mut Buffer,
    area: Rect,
    scrollbar_x: u16,
    narrow_mode: bool,
    app: &mut UiApp,
) {
    let theme = app.theme;
    let body_rect = draw_overview_header(buf, area, narrow_mode, app);
    if body_rect.is_empty() {
        app.drawer_doc.area = Rect::default();
        app.drawer_doc.scrollbar = None;
        app.results_doc.area = Rect::default();
        app.results_doc.scrollbar = None;
        app.process_doc.area = Rect::default();
        app.process_doc.scrollbar = None;
        app.results_doc_cache_key = None;
        app.clear_process_doc_cache();
        app.effective_process_mode = ProcessPaneMode::Collapsed;
        return;
    }

    // Unconfirmed message, loading, unavailable, or empty workspace: single results viewport.
    if let Some(unconf) = app.selected_unconfirmed().cloned() {
        app.drawer_doc.area = Rect::default();
        app.drawer_doc.scrollbar = None;
        let mut doc = RenderedDoc::default();
        append_unconfirmed_card(&mut doc, &unconf, usize::from(body_rect.width), &theme);
        doc.set_mermaid_source(MermaidSource::ThreadDetail);
        app.results_doc_cache_key = None;
        app.clear_process_doc_cache();
        app.process_doc.area = Rect::default();
        app.process_doc.scrollbar = None;
        app.effective_process_mode = ProcessPaneMode::Collapsed;
        app.results_doc.area = body_rect;
        app.results_doc.set_doc(doc, false);
        app.results_doc.render(
            buf,
            body_rect,
            scrollbar_x,
            false,
            &theme,
            &mut app.hits,
            HitTarget::ResultsViewport,
        );
        return;
    }

    let Some(detail) = app.matching_thread_detail_arc() else {
        app.drawer_doc.area = Rect::default();
        app.drawer_doc.scrollbar = None;
        let mut doc = RenderedDoc::default();
        if let Some(thread) = app.selected_thread_row().cloned() {
            doc.push_line(Line::from(Span::styled(
                format!("{} · {}", thread.title, thread.status),
                theme.styles.text(),
            )));
            doc.push_blank();
            doc.push_line(Line::from(Span::styled(
                "Loading workflow details…",
                theme.styles.dim(),
            )));
        } else if app.selected_thread_id.is_some() {
            doc.push_line(Line::from(Span::styled(
                "Selected thread is unavailable in the current snapshot. Select another Thread on the left.",
                theme.styles.dim(),
            )));
        } else {
            doc.push_line(Line::from(Span::styled(
                "Select a Thread on the left or send a message below to start a new Thread.",
                theme.styles.dim(),
            )));
        }
        app.results_doc_cache_key = None;
        app.clear_process_doc_cache();
        app.process_doc.area = Rect::default();
        app.process_doc.scrollbar = None;
        app.effective_process_mode = ProcessPaneMode::Collapsed;
        app.results_doc.area = body_rect;
        app.results_doc.set_doc(doc, false);
        app.results_doc.render(
            buf,
            body_rect,
            scrollbar_x,
            false,
            &theme,
            &mut app.hits,
            HitTarget::ResultsViewport,
        );
        return;
    };

    // 0. Fixed bounded [Tasks] / [Triggers] drawer directly below Header (never
    //    modifies `results_doc.scroll_top` or `results_doc.following`).
    let mut content_rect = body_rect;
    if body_rect.height >= 6 {
        let drawer_doc = build_header_drawer_doc(&detail, usize::from(body_rect.width), app);
        if !drawer_doc.lines.is_empty() {
            let max_drawer_h = ((usize::from(body_rect.height) * 40) / 100)
                .min(10)
                .min(usize::from(body_rect.height.saturating_sub(5)))
                .max(1);
            let drawer_h = drawer_doc.lines.len().min(max_drawer_h) as u16;
            let drawer_rect = Rect::new(body_rect.x, body_rect.y, body_rect.width, drawer_h);
            let sep_y = drawer_rect.bottom();
            app.drawer_doc.area = drawer_rect;
            app.drawer_doc.set_doc(drawer_doc, false);
            app.drawer_doc.render(
                buf,
                drawer_rect,
                scrollbar_x,
                false,
                &theme,
                &mut app.hits,
                HitTarget::HeaderDrawerViewport,
            );
            if sep_y < body_rect.bottom() {
                chrome::draw_rule(
                    buf,
                    body_rect.x,
                    sep_y,
                    body_rect.width,
                    false,
                    theme.styles,
                );
                let next_y = sep_y.saturating_add(1);
                content_rect = Rect::new(
                    body_rect.x,
                    next_y,
                    body_rect.width,
                    body_rect.bottom().saturating_sub(next_y),
                );
            } else {
                content_rect = Rect::default();
            }
        } else {
            app.drawer_doc.area = Rect::default();
            app.drawer_doc.scrollbar = None;
            app.drawer_doc.scroll_top = 0;
        }
    } else {
        app.drawer_doc.area = Rect::default();
        app.drawer_doc.scrollbar = None;
    }

    // Compute Plan A vertical split: RESULTS (always visible) + 1-row divider + PROCESS.
    let effective_mode = if content_rect.height < 12 {
        ProcessPaneMode::Collapsed
    } else {
        app.process_pane_mode
    };
    app.effective_process_mode = effective_mode;
    if effective_mode == ProcessPaneMode::Collapsed && app.flow_focus == FlowFocus::Process {
        app.flow_focus = FlowFocus::Results;
    }

    let (results_rect, divider_rect, process_rect) =
        compute_dual_viewport_rects(content_rect, effective_mode, &detail);

    let detail_fp = cached_detail_fingerprint(app, &detail);
    let router_status_fp = fingerprint_router_status(&app.snapshot.router_status);
    let transcripts_fp = fingerprint_transcripts(&app.snapshot.session_transcripts);

    // 1. Upper RESULTS viewport (always visible, cached across pure scroll & focus shifts).
    let results_key = build_flow_doc_cache_key(
        app,
        &detail,
        results_rect.width,
        false,
        detail_fp,
        router_status_fp,
        transcripts_fp,
    );
    app.results_doc.area = results_rect;
    if app.results_doc_cache_key.as_ref() != Some(&results_key) {
        let mut results_doc = RenderedDoc::default();
        build_results_doc(
            &mut results_doc,
            &detail,
            usize::from(results_rect.width),
            app,
        );
        results_doc.set_mermaid_source(MermaidSource::ThreadDetail);
        app.results_doc_rebuilds = app.results_doc_rebuilds.wrapping_add(1);
        app.results_doc.set_doc(results_doc, true);
        app.results_doc_cache_key = Some(results_key);
    } else {
        app.results_doc.sync_follow(true);
    }
    let mut results_highlight = None;
    if let Some(ref focus_key) = app.results_focused_action {
        if let Some(row) = app
            .results_doc
            .doc
            .inline_actions
            .iter()
            .find(|a| a.action.safe_focus_key().as_deref() == Some(focus_key.as_str()))
            .map(|a| a.row)
        {
            if app.flow_focus == FlowFocus::Results {
                results_highlight = Some(row);
            }
        } else {
            app.results_focused_action = None;
        }
    }
    app.results_doc.doc.highlighted_row = results_highlight;
    app.results_doc.render(
        buf,
        results_rect,
        scrollbar_x,
        true,
        &theme,
        &mut app.hits,
        HitTarget::ResultsViewport,
    );

    // 2. Middle 1-row clickable PROCESS divider bar.
    if !divider_rect.is_empty() {
        draw_process_divider(buf, divider_rect, &detail, effective_mode, app);
    }

    // 3. Lower PROCESS viewport (pure process Runs tree).
    if process_rect.is_empty() {
        app.process_doc.area = Rect::default();
        app.process_doc.scrollbar = None;
        app.clear_process_doc_cache();
        app.selected_flow_node = 0;
        return;
    }

    let (toolbar_rect, proc_view_rect) = if process_rect.height >= 3 && process_rect.width >= 24 {
        (
            Rect::new(process_rect.x, process_rect.y, process_rect.width, 1),
            Rect::new(
                process_rect.x,
                process_rect.y.saturating_add(1),
                process_rect.width,
                process_rect.height.saturating_sub(1),
            ),
        )
    } else {
        (Rect::default(), process_rect)
    };
    if !toolbar_rect.is_empty() {
        draw_process_toolbar(buf, toolbar_rect, &detail, app);
    }

    let proc_w = usize::from(proc_view_rect.width);
    let process_key = build_flow_doc_cache_key(
        app,
        &detail,
        proc_view_rect.width,
        true,
        detail_fp,
        router_status_fp,
        transcripts_fp,
    );
    if app.process_doc_cache_key.as_ref() != Some(&process_key) {
        let mut proc_doc = RenderedDoc::default();
        let mut nodes: Vec<FlowNodeItem> = Vec::new();
        let mut run_rows: HashMap<usize, usize> = HashMap::new();
        build_process_doc(
            &mut proc_doc,
            &mut nodes,
            &mut run_rows,
            &detail,
            proc_w,
            app,
        );
        proc_doc.set_mermaid_source(MermaidSource::ThreadProcess);
        app.process_doc_rebuilds = app.process_doc_rebuilds.wrapping_add(1);
        app.flow_nodes = nodes;
        app.process_run_rows = run_rows;
        app.process_doc.doc = proc_doc;
        app.process_doc_cache_key = Some(process_key);
    }

    let active_run_seq = detail
        .runs
        .iter()
        .rev()
        .find(|r| is_run_active_now(app, &detail, r))
        .map(|r| r.run_seq);
    let follow_process = detail.thread.active || active_run_seq.is_some();

    app.process_doc.area = proc_view_rect;
    let mut jumped_to_run = false;
    if let Some(target_run_seq) = app.pending_scroll_process_run.take() {
        app.process_auto_positioned_thread = Some(detail.thread.id.clone());
        if let Some(node_idx) = app
            .flow_nodes
            .iter()
            .position(|n| n.run_seq == Some(target_run_seq) && n.step_id.is_none())
        {
            app.selected_flow_node = node_idx;
        }
        if let Some(&row) = app.process_run_rows.get(&target_run_seq) {
            app.process_doc.sync_follow(follow_process);
            app.process_doc.jump_to_row(row);
            app.ensure_selected_node_visible = false;
            jumped_to_run = true;
        }
    } else if app.process_auto_positioned_thread.as_deref() != Some(detail.thread.id.as_str()) {
        app.process_auto_positioned_thread = Some(detail.thread.id.clone());
        if app.process_doc.scroll_top == 0
            && !app.process_doc.following
            && let Some(arun_seq) = active_run_seq
        {
            if detail
                .runs
                .last()
                .is_some_and(|last| last.run_seq == arun_seq)
            {
                app.process_doc.following = true;
            } else if let Some(&row) = app.process_run_rows.get(&arun_seq) {
                app.process_doc.sync_follow(follow_process);
                app.process_doc.jump_to_row(row);
                jumped_to_run = true;
            }
        }
    }

    if !app.flow_nodes.is_empty() {
        if app.selected_flow_node >= app.flow_nodes.len() {
            app.selected_flow_node = app.flow_nodes.len() - 1;
        }
        app.process_doc.doc.highlighted_row = if app.flow_focus == FlowFocus::Process {
            Some(app.flow_nodes[app.selected_flow_node].doc_row)
        } else {
            None
        };
    } else {
        app.selected_flow_node = 0;
        app.process_doc.doc.highlighted_row = None;
    }

    if jumped_to_run {
        app.process_doc.allow_follow = follow_process;
        app.process_doc.clamp_scroll();
    } else {
        app.process_doc.sync_follow(follow_process);
    }
    if app.ensure_selected_node_visible {
        app.ensure_selected_node_visible = false;
        if let Some(node) = app.flow_nodes.get(app.selected_flow_node) {
            let h = usize::from(proc_view_rect.height).max(1);
            if node.doc_row < app.process_doc.scroll_top {
                app.process_doc.scroll_top = node.doc_row.saturating_sub(1);
                app.process_doc.following = false;
            } else if node.doc_row >= app.process_doc.scroll_top + h {
                app.process_doc.scroll_top = node
                    .doc_row
                    .saturating_add(2)
                    .saturating_sub(h)
                    .min(app.process_doc.max_scroll());
                app.process_doc.following = false;
            } else if app.is_flow_node_expanded(node) {
                // Gently reveal an expanded node's rendered body if it extends below
                // the viewport bottom, while keeping the node header itself visible.
                let sel = app.selected_flow_node;
                let is_descendant = |mut idx: usize| -> bool {
                    while let Some(p) = app.flow_nodes[idx].parent_node_idx {
                        if p == sel {
                            return true;
                        }
                        if p >= idx {
                            break;
                        }
                        idx = p;
                    }
                    false
                };
                let next_sibling_row = ((sel + 1)..app.flow_nodes.len())
                    .find(|&i| !is_descendant(i) && app.flow_nodes[i].doc_row > node.doc_row)
                    .map(|i| app.flow_nodes[i].doc_row)
                    .unwrap_or(app.process_doc.doc.lines.len());
                let content_end = next_sibling_row.min(app.process_doc.doc.lines.len());
                if content_end > app.process_doc.scroll_top + h {
                    let target_top = content_end
                        .saturating_sub(h)
                        .min(node.doc_row)
                        .min(app.process_doc.max_scroll());
                    if target_top > app.process_doc.scroll_top {
                        app.process_doc.scroll_top = target_top;
                        app.process_doc.following = false;
                    }
                }
            }
        }
    }

    app.process_doc.render(
        buf,
        proc_view_rect,
        scrollbar_x,
        follow_process,
        &theme,
        &mut app.hits,
        HitTarget::ProcessViewport,
    );
}

fn compute_dual_viewport_rects(
    body: Rect,
    mode: ProcessPaneMode,
    detail: &ThreadWorkflowDetail,
) -> (Rect, Rect, Rect) {
    if body.height <= 1 {
        return (body, Rect::default(), Rect::default());
    }
    match mode {
        ProcessPaneMode::Collapsed => {
            let results_h = body.height.saturating_sub(1).max(1);
            let results_rect = Rect::new(body.x, body.y, body.width, results_h);
            let divider_rect = Rect::new(body.x, results_rect.bottom(), body.width, 1);
            (results_rect, divider_rect, Rect::default())
        }
        ProcessPaneMode::Split => {
            let avail = body.height.saturating_sub(1);
            let has_active = detail.thread.active
                || detail.runs.iter().any(|r| {
                    matches!(
                        r.status.as_str(),
                        "running" | "active" | "pending" | "claimed"
                    )
                });
            let pct = if has_active { 55usize } else { 62usize };
            let raw_h = ((usize::from(avail) * pct) / 100) as u16;
            let results_h = raw_h.max(5).min(avail.saturating_sub(4).max(4));
            let results_rect = Rect::new(body.x, body.y, body.width, results_h);
            let divider_rect = Rect::new(body.x, results_rect.bottom(), body.width, 1);
            let process_h = body.bottom().saturating_sub(divider_rect.bottom());
            let process_rect = Rect::new(body.x, divider_rect.bottom(), body.width, process_h);
            (results_rect, divider_rect, process_rect)
        }
        ProcessPaneMode::Expanded => {
            let avail = body.height.saturating_sub(1);
            // Guarantee RESULTS always retains >=25% (at least 4 visible rows!).
            let raw_h = ((usize::from(avail) * 25) / 100) as u16;
            let results_h = raw_h.max(4).min(avail.saturating_sub(4).max(4));
            let results_rect = Rect::new(body.x, body.y, body.width, results_h);
            let divider_rect = Rect::new(body.x, results_rect.bottom(), body.width, 1);
            let process_h = body.bottom().saturating_sub(divider_rect.bottom());
            let process_rect = Rect::new(body.x, divider_rect.bottom(), body.width, process_h);
            (results_rect, divider_rect, process_rect)
        }
    }
}

fn draw_process_divider(
    buf: &mut Buffer,
    rect: Rect,
    detail: &ThreadWorkflowDetail,
    mode: ProcessPaneMode,
    app: &mut UiApp,
) {
    if rect.is_empty() {
        return;
    }
    let theme = app.theme;
    let focused = app.flow_focus == FlowFocus::Process;
    let total_runs = detail.runs.len();
    let active_runs = detail
        .runs
        .iter()
        .filter(|r| is_run_active_now(app, detail, r))
        .count();

    let caret = if mode == ProcessPaneMode::Collapsed {
        "▸"
    } else {
        "▾"
    };
    let runs_str = if total_runs == 1 {
        "1 run".to_owned()
    } else {
        format!("{total_runs} runs")
    };
    let active_str = if active_runs > 0 {
        format!(" ({active_runs} active)")
    } else {
        String::new()
    };

    let collapse_lbl = if mode == ProcessPaneMode::Collapsed {
        "[▸ Show]"
    } else {
        "[▾ Hide]"
    };
    let expand_lbl = if mode == ProcessPaneMode::Expanded {
        "[⊟ Split]"
    } else {
        "[⤢ Expand]"
    };
    let collapse_w = wrap::width(collapse_lbl) as u16;
    let expand_w = wrap::width(expand_lbl) as u16;

    let show_buttons = rect.width > collapse_w + expand_w + 18;
    let right_reserve = if show_buttons {
        collapse_w + expand_w + 3
    } else {
        0
    };

    let rule_style = if focused {
        theme.styles.accent()
    } else {
        theme.styles.card_rail()
    };
    let title_style = if focused {
        theme.styles.accent().add_modifier(Modifier::BOLD)
    } else {
        theme.styles.meta().add_modifier(Modifier::BOLD)
    };

    let label = format!(" {caret} PROCESS · {runs_str}{active_str} ");
    let left_budget = usize::from(rect.width.saturating_sub(right_reserve));
    let mut spans = vec![
        Span::styled("──", rule_style),
        Span::styled(
            single_line_preview(&label, left_budget.saturating_sub(2)),
            title_style,
        ),
    ];
    let used: usize = spans.iter().map(|s| wrap::width(&s.content)).sum();
    if left_budget > used {
        spans.push(Span::styled("─".repeat(left_budget - used), rule_style));
    }

    // Register whole divider as fallback click target first; right buttons override it.
    app.hits.push(rect, HitTarget::ProcessPaneDivider);
    set_spans_clipped(
        buf,
        rect.x,
        rect.y,
        rect.width.saturating_sub(right_reserve),
        spans,
    );

    if show_buttons {
        let exp_x = rect.right().saturating_sub(expand_w);
        let col_x = exp_x.saturating_sub(collapse_w + 1);
        if col_x > rect.x + 2 {
            buf.set_string(col_x.saturating_sub(1), rect.y, " ", rule_style);
            buf.set_string(col_x, rect.y, collapse_lbl, theme.styles.accent());
            app.hits.push(
                Rect::new(col_x, rect.y, collapse_w, 1),
                HitTarget::ProcessPaneToggleCollapse,
            );
            buf.set_string(col_x + collapse_w, rect.y, " ", rule_style);
            buf.set_string(exp_x, rect.y, expand_lbl, theme.styles.accent());
            app.hits.push(
                Rect::new(exp_x, rect.y, expand_w, 1),
                HitTarget::ProcessPaneToggleExpand,
            );
        }
    }
}

fn draw_process_toolbar(
    buf: &mut Buffer,
    rect: Rect,
    detail: &ThreadWorkflowDetail,
    app: &mut UiApp,
) {
    if rect.is_empty() {
        return;
    }
    let theme = app.theme;
    let total_runs = detail.runs.len();
    let mut report_count = 0usize;
    let mut peer_count = 0usize;
    for run in &detail.runs {
        if !is_run_expanded(app, &detail.thread.id, run, total_runs) {
            continue;
        }
        for step in &run.steps {
            match step.stage {
                StepStage::Report => report_count += 1,
                StepStage::Peer => peer_count += 1,
                _ => {}
            }
        }
    }

    let all_collapsed = is_process_effectively_all_collapsed(app, detail);
    let collapse_lbl = if all_collapsed {
        "[▾ Expand]"
    } else {
        "[▸ Collapse]"
    };
    let collapse_w = wrap::width(collapse_lbl) as u16;
    let show_collapse_btn = rect.width >= collapse_w.saturating_add(16);
    let right_x = if show_collapse_btn {
        rect.right().saturating_sub(collapse_w)
    } else {
        rect.right()
    };
    let left_limit = if show_collapse_btn {
        right_x.saturating_sub(1)
    } else {
        rect.right()
    };

    let chips = [
        (ProcessFilter::All, "[All]".to_owned()),
        (
            ProcessFilter::Reports,
            format!("[Reports ({report_count})]"),
        ),
        (ProcessFilter::Peers, format!("[Peers ({peer_count})]")),
    ];
    let mut x = rect.x;
    for (idx, (filter, label)) in chips.into_iter().enumerate() {
        let w = wrap::width(&label) as u16;
        let gap = u16::from(idx > 0);
        if x.saturating_add(gap).saturating_add(w) > left_limit {
            break;
        }
        x = x.saturating_add(gap);
        let active = app.process_filter == filter;
        let style = if active {
            theme.styles.accent().add_modifier(Modifier::BOLD)
        } else {
            theme.styles.meta()
        };
        buf.set_string(x, rect.y, &label, style);
        app.hits.push(
            Rect::new(x, rect.y, w, 1),
            HitTarget::ProcessSetFilter(filter),
        );
        x = x.saturating_add(w);
    }

    let hint = " (v)";
    let hint_w = wrap::width(hint) as u16;
    if x.saturating_add(hint_w) <= left_limit {
        buf.set_string(x, rect.y, hint, theme.styles.faint());
    }

    if show_collapse_btn && right_x >= rect.x {
        buf.set_string(right_x, rect.y, collapse_lbl, theme.styles.accent());
        app.hits.push(
            Rect::new(right_x, rect.y, collapse_w, 1),
            HitTarget::ProcessToggleCollapseAll,
        );
    }
}

fn draw_overview_header(buf: &mut Buffer, area: Rect, narrow: bool, app: &mut UiApp) -> Rect {
    let theme = app.theme;
    let results_focused = app.flow_focus == FlowFocus::Results;
    let mut links: Vec<(String, Style, HitTarget)> = Vec::new();
    if narrow {
        links.push((
            "[← List]".to_owned(),
            theme.styles.accent(),
            HitTarget::FlowBackToList,
        ));
    }

    if let Some(unconf) = app.selected_unconfirmed().cloned() {
        let title_spans = vec![
            Span::styled("! ", theme.styles.failure().add_modifier(Modifier::BOLD)),
            Span::styled("Unconfirmed Message", theme.styles.bold()),
        ];
        let meta = vec![Line::from(Span::styled(
            format!("UUID {} · not auto-resent", short_id(&unconf.message_id)),
            theme.styles.meta(),
        ))];
        return draw_rich_header_with_links(
            buf,
            area,
            title_spans,
            &meta,
            &links,
            results_focused,
            &theme,
            &mut app.hits,
        );
    }

    let Some(thread) = app.selected_thread_row().cloned() else {
        let title_spans = vec![Span::styled("Threads", theme.styles.bold())];
        let meta = vec![Line::from(Span::styled(
            "No thread selected",
            theme.styles.meta(),
        ))];
        return draw_rich_header_with_links(
            buf,
            area,
            title_spans,
            &meta,
            &links,
            results_focused,
            &theme,
            &mut app.hits,
        );
    };

    let detail = app.matching_thread_detail_arc();

    // Right-aligned compact action capsules: [📌 Pin]/[✓ Pinned], [Dismiss] (if unknown Helper), [Chat ↗].
    if !app.readonly_board {
        let pin_label = if thread.pinned {
            "[✓ Pinned]"
        } else {
            "[📌 Pin]"
        };
        links.push((
            pin_label.to_owned(),
            if thread.pinned {
                theme.styles.warning()
            } else {
                theme.styles.accent()
            },
            HitTarget::DetailAction(DetailActionKind::PinThread {
                thread_id: thread.id.clone(),
                pinned: !thread.pinned,
            }),
        ));
        if let Some(unknown_helper) = detail
            .as_ref()
            .and_then(|d| d.helpers.iter().find(|h| h.state == "unknown"))
        {
            links.push((
                "[Dismiss]".to_owned(),
                theme.styles.warning().add_modifier(Modifier::BOLD),
                HitTarget::DetailAction(DetailActionKind::DismissHelper(
                    unknown_helper.session_id.clone(),
                )),
            ));
        }
    }
    links.push((
        "[Chat ↗]".to_owned(),
        theme.styles.accent(),
        HitTarget::DetailAction(DetailActionKind::OpenChat(Some(
            thread.latest_request_id.clone(),
        ))),
    ));

    let (glyph, gstyle) = if thread.needs_you && thread.status == "blocked" {
        status_glyph_and_style("blocked", true, &theme)
    } else if thread.needs_you {
        ("◆", theme.styles.warning())
    } else if thread.active {
        ("●", theme.styles.accent())
    } else {
        status_glyph_and_style(&thread.status, false, &theme)
    };

    let display_title = thread
        .custom_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&thread.title);
    let mut title_spans = vec![
        Span::styled(format!("{glyph} "), gstyle),
        Span::styled(display_title.to_owned(), theme.styles.bold()),
        Span::styled(" · ", theme.styles.faint()),
    ];

    match thread.kind {
        ThreadKind::Project => {
            title_spans.push(Span::styled("Project", theme.surface.tag_project_style()));
            let counts = detail
                .as_ref()
                .filter(|d| !d.tasks.is_empty())
                .map(|d| task_counts_from_rows(&d.tasks))
                .or_else(|| {
                    thread
                        .scope
                        .as_deref()
                        .and_then(|sc| app.snapshot.project_task_counts.get(sc).cloned())
                });
            if let Some(summary) = counts.as_ref().and_then(format_task_counts_summary) {
                title_spans.push(Span::styled(format!(" · {summary}"), theme.styles.meta()));
            } else {
                let runs_label = if thread.run_count == 1 {
                    "1 run".to_owned()
                } else {
                    format!("{} runs", thread.run_count)
                };
                title_spans.push(Span::styled(
                    format!(" · {runs_label}"),
                    theme.styles.meta(),
                ));
            }
        }
        ThreadKind::Adhoc => {
            let tag = if thread.pinned {
                "Ad-hoc · pinned".to_owned()
            } else if let Some(exp) = thread.expires_at {
                let rem = format_ttl_remaining(exp, app.now_ms);
                let short_rem = rem.strip_suffix(" left").unwrap_or(&rem);
                format!("Ad-hoc ({short_rem})")
            } else {
                "Ad-hoc".to_owned()
            };
            title_spans.push(Span::styled(tag, theme.surface.tag_mem_fg_style()));
            let runs_label = if thread.run_count == 1 {
                "1 run".to_owned()
            } else {
                format!("{} runs", thread.run_count)
            };
            title_spans.push(Span::styled(
                format!(" · {runs_label}"),
                theme.styles.meta(),
            ));
        }
    }
    if thread.archived_at.is_some() {
        title_spans.push(Span::styled(" · archived", theme.styles.faint()));
    }

    // Row 2 (optional): inline clickable drawer toggles (`▸ Tasks (...)`, `▸ Memory (...)`, `▸ Triggers (...)`).
    let mut drawer_buttons: Vec<(Vec<Span<'static>>, DetailActionKind)> = Vec::new();
    if let Some(d) = detail.as_ref() {
        let tasks = collect_thread_tasks(d);
        if d.thread.kind == ThreadKind::Project && !tasks.is_empty() {
            let open = app
                .tasks_drawer_open
                .get(&d.thread.id)
                .copied()
                .unwrap_or(false);
            let caret = if open { "▾" } else { "▸" };
            let review_n = tasks.iter().filter(|t| t.status == "review").count();
            let blocked_n = tasks
                .iter()
                .filter(|t| {
                    !is_task_terminal(&t.status)
                        && (t.status == "blocked"
                            || t.blocked_reason
                                .as_deref()
                                .is_some_and(|r| !r.trim().is_empty()))
                })
                .count();
            let mut spans = vec![Span::styled(
                format!("{caret} Tasks ({}", tasks.len()),
                theme.styles.accent(),
            )];
            if review_n > 0 {
                spans.push(Span::styled(" · ", theme.styles.faint()));
                spans.push(Span::styled(
                    format!("◆{review_n} review"),
                    theme.styles.warning(),
                ));
            }
            if blocked_n > 0 {
                spans.push(Span::styled(" · ", theme.styles.faint()));
                spans.push(Span::styled(
                    format!("!{blocked_n} blocked"),
                    theme.styles.failure(),
                ));
            }
            spans.push(Span::styled(")", theme.styles.accent()));
            drawer_buttons.push((spans, DetailActionKind::ToggleTasksDrawer));
        }
        if d.thread.kind == ThreadKind::Project && !d.memories.is_empty() {
            let open = app
                .memory_expanded_override
                .get(&d.thread.id)
                .copied()
                .unwrap_or(false);
            let caret = if open { "▾" } else { "▸" };
            let n = d.memories.len();
            let noun = if n == 1 { "rule" } else { "rules" };
            drawer_buttons.push((
                vec![Span::styled(
                    format!("{caret} Memory ({n} {noun})"),
                    theme.styles.accent(),
                )],
                DetailActionKind::ToggleMemorySection,
            ));
        }
        let non_manual_count = d.triggers.iter().filter(|t| t.kind != "manual").count();
        if non_manual_count > 0 {
            let open = app
                .triggers_drawer_open
                .get(&d.thread.id)
                .copied()
                .unwrap_or(false);
            let caret = if open { "▾" } else { "▸" };
            drawer_buttons.push((
                vec![Span::styled(
                    format!("{caret} Triggers ({non_manual_count})"),
                    theme.styles.accent(),
                )],
                DetailActionKind::ToggleTriggersDrawer,
            ));
        }
    }

    let mut meta_rows: Vec<Line<'static>> = Vec::new();
    let mut drawer_hit_spans: Vec<(u16, u16, DetailActionKind)> = Vec::new();
    if !drawer_buttons.is_empty() {
        let mut row_spans: Vec<Span<'static>> = Vec::new();
        let mut col = 0u16;
        let max_w = area.width;
        for (idx, (btn_spans, act)) in drawer_buttons.into_iter().enumerate() {
            if idx > 0 {
                let sep = "   ";
                let sw = wrap::width(sep) as u16;
                if col + sw >= max_w {
                    break;
                }
                row_spans.push(Span::raw(sep));
                col += sw;
            }
            let bw: u16 = btn_spans
                .iter()
                .map(|s| wrap::width(&s.content) as u16)
                .sum();
            if col + bw > max_w && idx > 0 {
                break;
            }
            let start = col;
            let end = (col + bw).min(max_w);
            drawer_hit_spans.push((start, end, act));
            row_spans.extend(btn_spans);
            col = end;
        }
        meta_rows.push(Line::from(rails::clip(row_spans, usize::from(area.width))));
    }

    let body = draw_rich_header_with_links(
        buf,
        area,
        title_spans,
        &meta_rows,
        &links,
        results_focused,
        &theme,
        &mut app.hits,
    );
    if !drawer_hit_spans.is_empty() && area.height >= 2 {
        let drawer_y = area.y + 1;
        for (c0, c1, act) in drawer_hit_spans {
            if c1 > c0 {
                app.hits.push(
                    Rect::new(area.x + c0, drawer_y, c1 - c0, 1),
                    HitTarget::DetailAction(act),
                );
            }
        }
    }
    body
}

fn pipeline_step_label(step: &WorkflowStepRow) -> &'static str {
    match step.stage {
        StepStage::Trigger => "Trigger",
        StepStage::Route => "Route",
        StepStage::Execute => match step.target_kind.as_str() {
            "worker" => "Worker",
            "helper" => "Helper",
            _ => "Execute",
        },
        StepStage::Peer => "Peer",
        StepStage::Report => "Report",
        StepStage::Deliver => "Deliver",
    }
}

fn step_live_activity<'a>(app: &'a UiApp, step: &WorkflowStepRow) -> Option<&'a str> {
    match step.stage {
        StepStage::Route => app
            .snapshot
            .router_status
            .router_live_activity
            .as_deref()
            .filter(|s| !s.trim().is_empty()),
        StepStage::Execute => step_matching_overlay(app, step)
            .and_then(|ov| ov.live_activity.as_deref())
            .filter(|s| !s.trim().is_empty()),
        _ => None,
    }
}

fn step_tool_count(app: &UiApp, step: &WorkflowStepRow) -> Option<i64> {
    match step.stage {
        StepStage::Route => app.snapshot.router_status.router_tool_count,
        StepStage::Execute => step_matching_overlay(app, step).and_then(|ov| ov.tool_count),
        _ => None,
    }
}

fn step_turn_started_at(app: &UiApp, step: &WorkflowStepRow) -> Option<i64> {
    match step.stage {
        StepStage::Route => app.snapshot.router_status.router_turn_started_at,
        StepStage::Execute => step_matching_overlay(app, step).and_then(|ov| ov.turn_started_at),
        _ => None,
    }
}

fn collect_thread_tasks(detail: &ThreadWorkflowDetail) -> Vec<&TaskFlowRow> {
    let mut out: Vec<&TaskFlowRow> = detail.tasks.iter().collect();
    if let Some(dos) = detail.task_dossier.as_ref()
        && !out.iter().any(|t| t.id == dos.task.id)
    {
        out.push(&dos.task);
    }
    out
}

fn task_goal_text<'a>(task: &'a TaskFlowRow, dossier: Option<&'a TaskDossier>) -> &'a str {
    if !task.goal.trim().is_empty() {
        task.goal.trim()
    } else if let Some(d) = dossier.filter(|d| d.task.id == task.id) {
        d.goal.trim()
    } else {
        ""
    }
}

fn task_acceptance_items(task: &TaskFlowRow, dossier: Option<&TaskDossier>) -> Vec<String> {
    if !task.acceptance.is_empty() {
        return task
            .acceptance
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
    }
    if let Some(d) = dossier.filter(|d| d.task.id == task.id) {
        return match &d.acceptance {
            Value::Array(items) => items
                .iter()
                .filter_map(|v| match v {
                    Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
                    other if !other.is_null() => Some(other.to_string()),
                    _ => None,
                })
                .collect(),
            Value::String(s) => s
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .map(|l| {
                    l.strip_prefix("- ")
                        .or_else(|| l.strip_prefix("* "))
                        .unwrap_or(l)
                        .to_owned()
                })
                .collect(),
            _ => Vec::new(),
        };
    }
    Vec::new()
}

fn task_latest_report<'a>(
    task: &'a TaskFlowRow,
    dossier: Option<&'a TaskDossier>,
) -> Option<&'a ReportRow> {
    task.latest_report.as_ref().or_else(|| {
        dossier.filter(|d| d.task.id == task.id).and_then(|d| {
            d.reports
                .iter()
                .find(|r| r.current)
                .or_else(|| d.reports.first())
        })
    })
}

/// Single source of truth for resolving the exact `approvable` report ID for a
/// task across `detail.reports`, `detail.task_dossier.reports`, and `task.latest_report`.
pub fn resolve_exact_approvable_report_id(
    detail: Option<&ThreadWorkflowDetail>,
    task: &TaskFlowRow,
) -> Option<String> {
    if task.status != "review" {
        return None;
    }
    if let Some(d) = detail {
        if let Some(rep) = d.reports.iter().find(|r| {
            r.approvable
                && (task.assignment_id.as_deref() == Some(r.assignment_id.as_str())
                    || task.latest_report.as_ref().is_some_and(|lr| lr.id == r.id)
                    || d.runs.iter().any(|run| {
                        run.steps.iter().any(|s| {
                            s.stage == StepStage::Report
                                && s.secondary_ref.as_deref() == Some(task.id.as_str())
                                && s.target_ref.as_deref() == Some(r.id.as_str())
                        })
                    }))
        }) {
            return Some(rep.id.clone());
        }
        if let Some(dos) = d.task_dossier.as_ref().filter(|dos| dos.task.id == task.id) {
            if let Some(rep) = dos.reports.iter().find(|r| r.approvable) {
                return Some(rep.id.clone());
            }
            if let Some(rep) = dos.task.latest_report.as_ref().filter(|r| r.approvable) {
                return Some(rep.id.clone());
            }
        }
    }
    task.latest_report
        .as_ref()
        .filter(|r| r.approvable)
        .map(|r| r.id.clone())
}

/// Resolves the exact `approvable` report ID for `task_id` on `detail`.
pub fn resolve_exact_approvable_report_id_by_task_id(
    detail: &ThreadWorkflowDetail,
    task_id: &str,
) -> Option<String> {
    if let Some(task) = detail.tasks.iter().find(|t| t.id == task_id) {
        return resolve_exact_approvable_report_id(Some(detail), task);
    }
    if let Some(dos) = detail
        .task_dossier
        .as_ref()
        .filter(|dos| dos.task.id == task_id)
    {
        return resolve_exact_approvable_report_id(Some(detail), &dos.task);
    }
    None
}

/// Builds the fixed bounded `[Tasks]` / `[Triggers]` drawer document rendered
/// directly between the Thread Header and `RESULTS` viewport.
fn build_header_drawer_doc(
    detail: &ThreadWorkflowDetail,
    width: usize,
    app: &UiApp,
) -> RenderedDoc {
    let mut doc = RenderedDoc::default();
    let theme = &app.theme;
    let w = width.max(1);

    if app
        .tasks_drawer_open
        .get(&detail.thread.id)
        .copied()
        .unwrap_or(false)
    {
        append_tasks_drawer(&mut doc, detail, w, theme, app);
    }

    let non_manual_triggers: Vec<_> = detail
        .triggers
        .iter()
        .filter(|t| t.kind != "manual")
        .collect();
    if !non_manual_triggers.is_empty()
        && app
            .triggers_drawer_open
            .get(&detail.thread.id)
            .copied()
            .unwrap_or(false)
    {
        if !doc.lines.is_empty() {
            doc.push_blank();
        }
        doc.push_chrome(Line::from(Span::styled(
            format!("TRIGGERS ({})", non_manual_triggers.len()),
            theme.styles.meta().add_modifier(Modifier::BOLD),
        )));
        for trig in non_manual_triggers {
            let status_part = trig
                .last_status
                .as_deref()
                .map(|s| format!(" · last {s}"))
                .unwrap_or_default();
            let next_part = trig
                .next_run_at
                .map(|ts| format!(" · next {}", format_ttl_remaining(ts, app.now_ms)))
                .unwrap_or_default();
            let state_badge = if trig.enabled { "enabled" } else { "paused" };
            doc.push_line(rails::rail_row(
                if trig.enabled {
                    theme.styles.accent()
                } else {
                    theme.styles.faint()
                },
                vec![
                    Span::raw(" "),
                    Span::styled("⏱ ", theme.styles.accent()),
                    Span::styled(
                        format!("{} ({})", trig.label, trig.kind),
                        theme.styles.bold(),
                    ),
                    Span::styled(
                        format!(" · {state_badge}{next_part}{status_part}"),
                        theme.styles.meta(),
                    ),
                ],
                w,
            ));
        }
    }
    doc
}

/// Builds the upper `RESULTS` document:
/// - Optional expanded `Memory` drawer
/// - Optional `router_config_drift` compact warning banner
/// - Chronological per-Run delivery stream (user card, column-0 aligned Router Ack /
///   Decision callouts, Worker/Helper Executor groups with Router clarify directives,
///   and final Markdown Deliver answer with lightweight closing metadata + `Trace ↗`).
fn build_results_doc(
    doc: &mut RenderedDoc,
    detail: &ThreadWorkflowDetail,
    width: usize,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let w = width.max(1);

    // 1. Optional expanded Memory drawer.
    if !detail.memories.is_empty()
        && app
            .memory_expanded_override
            .get(&detail.thread.id)
            .copied()
            .unwrap_or(false)
    {
        append_memory_drawer(doc, detail, w, theme, app.readonly_board);
        doc.push_blank();
    }

    // 4. Compact single-line Router config drift alert banner (if present).
    if let Some(drift) = app.snapshot.router_status.router_config_drift.as_ref() {
        let alert = single_line_preview(&drift.format_alert(), w.saturating_sub(4));
        doc.push_chrome(rails::rail_row(
            theme.surface.callout_attn_rail_style(),
            vec![
                Span::raw(" "),
                Span::styled(
                    alert,
                    theme
                        .surface
                        .warning_on_surface_style()
                        .add_modifier(Modifier::BOLD),
                ),
            ],
            w,
        ));
        doc.push_blank();
    }

    // 4b. Compact single-line Worker config drift alert banner (scoped to this thread).
    let worker_drifts =
        matching_thread_worker_drifts(detail, &app.snapshot.router_status.worker_config_drifts);
    let rotatable_drifts: Vec<&WorkerConfigDrift> = worker_drifts
        .iter()
        .copied()
        .filter(|d| d.rotatable)
        .collect();
    if let Some(first) = rotatable_drifts.first() {
        let count = rotatable_drifts.len();
        let noun = if count == 1 {
            "outdated Worker session"
        } else {
            "outdated Worker sessions"
        };
        let target_id = if !first.assignment_id.is_empty() {
            first.assignment_id.as_str()
        } else {
            first.session_id.as_str()
        };
        let raw_alert = format!(
            "⚠ {count} {noun} ({}) · /rotate-session {}",
            first.reason_summary(),
            short_id(target_id)
        );
        let alert = single_line_preview(&raw_alert, w.saturating_sub(4));
        doc.push_chrome(rails::rail_row(
            theme.surface.callout_attn_rail_style(),
            vec![
                Span::raw(" "),
                Span::styled(
                    alert,
                    theme
                        .surface
                        .warning_on_surface_style()
                        .add_modifier(Modifier::BOLD),
                ),
            ],
            w,
        ));
        doc.push_blank();
    } else if let Some(first) = worker_drifts.first() {
        let count = worker_drifts.len();
        let raw_alert = if count == 1 {
            format!(
                "ⓘ Historical Worker config drift ({})",
                first.reason_summary()
            )
        } else {
            format!(
                "ⓘ {count} historical Worker config drifts ({})",
                first.reason_summary()
            )
        };
        let alert = single_line_preview(&raw_alert, w.saturating_sub(4));
        doc.push_chrome(rails::rail_row(
            theme.styles.card_rail(),
            vec![Span::raw(" "), Span::styled(alert, theme.styles.meta())],
            w,
        ));
        doc.push_blank();
    }

    // 5. Chronological per-Run delivery stream (oldest at top -> newest at bottom).
    let mut rendered_report_task_ids: HashSet<String> = HashSet::new();
    if detail.runs.is_empty() {
        doc.push_line(Line::from(Span::styled(
            "No results yet on this Thread.",
            theme.styles.dim(),
        )));
    } else {
        for run in &detail.runs {
            append_result_run_block(doc, detail, run, w, tz, &mut rendered_report_task_ids, app);
            doc.ensure_single_blank();
        }
    }

    // Ensure any review task with a current/latest report not tied to a Run step
    // still surfaces its actionable Worker Report + Acceptance card in RESULTS.
    for task in collect_thread_tasks(detail) {
        if task.status == "review"
            && !rendered_report_task_ids.contains(&task.id)
            && let Some(rep) = task_latest_report(task, detail.task_dossier.as_ref())
            && rep.approvable
        {
            append_worker_report_result_card(
                doc,
                Some(task),
                Some(rep),
                None,
                detail.task_dossier.as_ref(),
                &format!("task:{}", task.id),
                w,
                tz,
                app,
            );
            doc.push_blank();
        }
    }

    // 6. Local unconfirmed Router messages targeting this thread (never auto-resent).
    let thread_unconf: Vec<_> = app
        .local_unconfirmed
        .iter()
        .filter(|u| {
            u.target_kind == "router" && u.thread_id.as_deref() == Some(detail.thread.id.as_str())
        })
        .collect();
    for item in thread_unconf {
        append_unconfirmed_card(doc, item, w, theme);
    }
}

fn append_tasks_drawer(
    doc: &mut RenderedDoc,
    detail: &ThreadWorkflowDetail,
    width: usize,
    theme: &ThemeBundle,
    app: &UiApp,
) {
    let tasks = collect_thread_tasks(detail);
    if tasks.is_empty() {
        return;
    }
    let dossier = detail.task_dossier.as_ref();
    doc.push_chrome(Line::from(Span::styled(
        format!("TASKS ({})", tasks.len()),
        theme.styles.meta().add_modifier(Modifier::BOLD),
    )));

    let target_w = width.saturating_sub(2).max(16);
    for task in tasks {
        let row_idx = doc.lines.len();
        let expanded = app.expanded_task_ids.contains(&task.id);
        let caret = if expanded { "▾ " } else { "▸ " };
        let is_blocked = task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| !r.trim().is_empty())
            && !is_task_terminal(&task.status);
        let (tglyph, tstyle) = status_glyph_and_style(&task.status, is_blocked, theme);
        let short = short_id(&task.id);

        let mut buttons: Vec<(&str, Style, DetailActionKind)> = Vec::new();
        if !app.readonly_board {
            if task.status == "review" {
                if let Some(rid) = resolve_exact_approvable_report_id(Some(detail), task) {
                    buttons.push((
                        "[✓ Approve]",
                        theme.styles.success().add_modifier(Modifier::BOLD),
                        DetailActionKind::ApproveTask {
                            task_id: task.id.clone(),
                            expected_revision: task.revision,
                            report_id: Some(rid),
                        },
                    ));
                }
                buttons.push((
                    "[↺ Rework]",
                    theme.styles.warning(),
                    DetailActionKind::ReworkTask {
                        task_id: task.id.clone(),
                    },
                ));
                buttons.push((
                    "[✕ Cancel]",
                    theme.styles.dim(),
                    DetailActionKind::CancelTask {
                        task_id: task.id.clone(),
                        expected_revision: task.revision,
                    },
                ));
            } else if !is_task_terminal(&task.status) {
                buttons.push((
                    "[✕ Cancel]",
                    theme.styles.dim(),
                    DetailActionKind::CancelTask {
                        task_id: task.id.clone(),
                        expected_revision: task.revision,
                    },
                ));
            }
        }

        let btn_total_w: usize = buttons
            .iter()
            .map(|(l, _, _)| wrap::width(l))
            .sum::<usize>()
            .saturating_add(buttons.len().saturating_sub(1));
        let worker_badge = if task.worker_label.is_some() || task.worker_role.is_some() {
            let id = resolve_worker_display_identity(
                task.worker_label.as_deref(),
                task.worker_role.as_deref(),
                None,
                &app.snapshot.router_status.agent_names,
                "",
            );
            (!id.is_empty()).then_some(id)
        } else {
            None
        };
        let badge_w = worker_badge
            .as_deref()
            .map(|wb| wrap::width(wb) + 3)
            .unwrap_or(0);
        let prefix = format!("  {caret}{tglyph} #{short} ");
        let status_tag = format!(" ({})", task.status);
        let prefix_w = wrap::width(&prefix) + badge_w;
        let status_w = wrap::width(&status_tag);
        let fit_btns = !buttons.is_empty() && prefix_w + 8 + status_w + 2 + btn_total_w <= target_w;
        let btn_reserve = if fit_btns { btn_total_w + 2 } else { 0 };
        let title_budget = target_w
            .saturating_sub(prefix_w + status_w + btn_reserve)
            .max(4);
        let title_clip = single_line_preview(&task.title, title_budget);
        let title_w = wrap::width(&title_clip);

        let mut spans = vec![
            Span::raw("  "),
            Span::styled(caret, theme.styles.accent()),
            Span::styled(format!("{tglyph} "), tstyle),
            Span::styled(format!("#{short} "), theme.styles.meta()),
        ];
        if let Some(wb) = worker_badge {
            let wb_style = worker_role_identity_style(
                task.worker_role.as_deref(),
                task.worker_label.as_deref(),
                theme,
            );
            spans.push(Span::styled(wb, wb_style));
            spans.push(Span::styled(" · ", theme.styles.faint()));
        }
        spans.extend([
            Span::styled(
                title_clip,
                if expanded || task.status == "review" {
                    theme.styles.bold()
                } else {
                    theme.styles.text()
                },
            ),
            Span::styled(status_tag, theme.styles.meta()),
        ]);
        let left_end = prefix_w + title_w + status_w;
        // Clicking anywhere on the task title toggles expanding Goal/Acceptance/Report.
        doc.push_inline_action(
            row_idx,
            0,
            left_end.min(target_w),
            DetailActionKind::ToggleTaskDrawerItem(task.id.clone()),
        );
        if fit_btns {
            let pad = target_w.saturating_sub(left_end + btn_total_w).max(1);
            let mut col = left_end + pad;
            spans.push(Span::raw(" ".repeat(pad)));
            for (idx, (lbl, style, act)) in buttons.iter().enumerate() {
                if idx > 0 {
                    spans.push(Span::raw(" "));
                    col += 1;
                }
                let bw = wrap::width(lbl);
                spans.push(Span::styled((*lbl).to_owned(), *style));
                doc.push_inline_action(row_idx, col, col + bw, act.clone());
                col += bw;
            }
        }
        doc.push_line(Line::from(rails::clip(spans, width)));

        if expanded {
            // Overflow action buttons onto a sub-row if terminal is narrow.
            if !fit_btns && !buttons.is_empty() {
                let act_row = doc.lines.len();
                let mut col = 4usize;
                let mut aspans = vec![Span::raw("    ")];
                for (idx, (lbl, style, act)) in buttons.into_iter().enumerate() {
                    if idx > 0 {
                        aspans.push(Span::raw(" "));
                        col += 1;
                    }
                    let bw = wrap::width(lbl);
                    aspans.push(Span::styled(lbl.to_owned(), style));
                    doc.push_inline_action(act_row, col, col + bw, act);
                    col += bw;
                }
                doc.push_chrome(Line::from(rails::clip(aspans, width)));
            }

            let goal = task_goal_text(task, dossier);
            if !goal.is_empty() {
                doc.push_chrome(Line::from(vec![
                    Span::raw("    "),
                    Span::styled("Goal", theme.styles.meta().add_modifier(Modifier::BOLD)),
                ]));
                append_markdown_to_doc(doc, goal, width, 6, theme.styles.text(), theme);
            }

            let acc = task_acceptance_items(task, dossier);
            if !acc.is_empty() {
                doc.push_chrome(Line::from(vec![
                    Span::raw("    "),
                    Span::styled(
                        "Acceptance",
                        theme.styles.meta().add_modifier(Modifier::BOLD),
                    ),
                ]));
                for item in acc {
                    let clean = single_line_preview(&item, width.saturating_sub(8));
                    doc.push_line(Line::from(vec![
                        Span::raw("      "),
                        Span::styled("· ", theme.styles.accent()),
                        Span::styled(clean, theme.styles.dim()),
                    ]));
                }
            }

            if is_blocked && let Some(reason) = task.blocked_reason.as_deref() {
                doc.push_line(Line::from(vec![
                    Span::raw("    "),
                    Span::styled(
                        "! Blocked: ",
                        theme.styles.failure().add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        single_line_preview(reason, width.saturating_sub(16)),
                        theme.styles.text(),
                    ),
                ]));
            }

            if let Some(rep) = task_latest_report(task, dossier) {
                let is_accepted = rep.accepted;
                let badge = if is_accepted {
                    format!("Latest Report: {} (accepted ✓)", rep.kind)
                } else if rep.current {
                    format!("Latest Report: {} ✓", rep.kind)
                } else {
                    format!("Latest Report: {} (stale)", rep.kind)
                };
                doc.push_chrome(Line::from(vec![
                    Span::raw("    "),
                    Span::styled(
                        badge,
                        if rep.current {
                            theme.styles.success()
                        } else {
                            theme.styles.faint()
                        },
                    ),
                ]));
                if !rep.summary.trim().is_empty() {
                    append_markdown_to_doc(doc, &rep.summary, width, 6, theme.styles.dim(), theme);
                }
            }
            doc.push_blank();
        }
    }
}

fn append_memory_drawer(
    doc: &mut RenderedDoc,
    detail: &ThreadWorkflowDetail,
    width: usize,
    theme: &ThemeBundle,
    readonly_board: bool,
) {
    if detail.memories.is_empty() {
        return;
    }
    doc.push_chrome(Line::from(Span::styled(
        format!("MEMORY ({})", detail.memories.len()),
        theme.styles.meta().add_modifier(Modifier::BOLD),
    )));
    let target_w = width.saturating_sub(2).max(16);
    let forget_lbl = "[Forget]";
    let forget_w = wrap::width(forget_lbl);
    for mem in &detail.memories {
        let mrow = doc.lines.len();
        let key_prefix = format!("  • {}: ", mem.key);
        let key_w = wrap::width(&key_prefix);
        let btn_reserve = if !readonly_board && target_w > key_w + forget_w + 4 {
            forget_w + 2
        } else {
            0
        };
        let val_budget = target_w.saturating_sub(key_w + btn_reserve).max(4);
        let val_preview = single_line_preview(&mem.value, val_budget);
        let val_w = wrap::width(&val_preview);
        let mut spans = vec![
            Span::styled(key_prefix, theme.styles.bold()),
            Span::styled(val_preview, theme.styles.text()),
        ];
        if btn_reserve > 0 {
            let pad = target_w.saturating_sub(key_w + val_w + forget_w).max(1);
            let col = key_w + val_w + pad;
            spans.push(Span::raw(" ".repeat(pad)));
            spans.push(Span::styled(forget_lbl, theme.styles.warning()));
            doc.push_inline_action(
                mrow,
                col,
                col + forget_w,
                DetailActionKind::ForgetMemory {
                    scope: mem.scope.clone(),
                    key: mem.key.clone(),
                    revision: Some(mem.revision),
                },
            );
        }
        doc.push_line(Line::from(rails::clip(spans, width)));
    }
}

#[allow(clippy::too_many_arguments)]
fn append_result_run_block(
    doc: &mut RenderedDoc,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    width: usize,
    tz: &TimeZone,
    rendered_report_task_ids: &mut HashSet<String>,
    app: &UiApp,
) {
    let theme = &app.theme;

    // 1. User Card (`rails::render_user_card`, matching native `minicore-tui`).
    let trigger_step = run.steps.iter().find(|s| s.stage == StepStage::Trigger);
    let raw_user_text = trigger_step
        .and_then(|s| s.detail_text.as_deref().filter(|t| !t.trim().is_empty()))
        .or_else(|| {
            trigger_step
                .map(|s| s.summary.as_str())
                .filter(|t| !t.trim().is_empty())
        })
        .unwrap_or(&run.trigger_label);
    let (scoped, body) = split_scoped_message(raw_user_text);
    let display_body = if body.trim().is_empty() {
        raw_user_text
    } else {
        body
    };
    let mut prefix_rows: Vec<Vec<Span<'static>>> = Vec::new();
    if run
        .reply_to
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
    {
        let qlabel = run
            .reply_to_label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("parent");
        let qprefix = format!("╭ ↩ {qlabel}");
        let mut qspans = vec![Span::styled(qprefix.clone(), theme.styles.accent())];
        if let Some(prev) = run
            .reply_to_preview
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let budget = width.saturating_sub(wrap::width(&qprefix) + 8).max(8);
            qspans.push(Span::styled(
                format!(" · {}", single_line_preview(prev, budget)),
                theme.styles.dim(),
            ));
        }
        prefix_rows.push(qspans);
    }
    if let Some((scope, task_short)) = scoped {
        let label = match task_short {
            Some(short) => format!("↪ {scope} · #{short}"),
            None => format!("↪ {scope}"),
        };
        prefix_rows.push(vec![Span::styled(label, theme.surface.tag_project_style())]);
    }
    let mut meta_parts: Vec<String> = Vec::new();
    let user_reply_label = if run.user_seq > 0 {
        let tag = format!("#U{}", run.user_seq);
        meta_parts.push(tag.clone());
        tag
    } else {
        format!("Run #{}", run.run_seq)
    };
    if run.trigger_kind == "direct" {
        let is_helper = run.steps.iter().any(|s| s.target_kind == "helper")
            || run.trigger_label.to_ascii_lowercase().contains("helper");
        meta_parts.push(if is_helper {
            "Direct → Helper".to_owned()
        } else {
            "Direct → Worker".to_owned()
        });
    }
    meta_parts.push(format_time_hhmm(run.started_at, tz));
    let card_w = width.max(rails::MIN_WIDTH);
    let is_direct_run = run.trigger_kind == "direct"
        || trigger_step.is_some_and(|s| {
            matches!(
                s.target_kind.as_str(),
                "direct_message" | "direct" | "worker" | "helper"
            )
        });
    let user_msg_id = trigger_step
        .and_then(|s| s.target_ref.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(run.request_id.trim());
    let user_reply_btn = if app.readonly_board || is_direct_run || user_msg_id.is_empty() {
        None
    } else if card_w >= 44 {
        Some("[↩ Reply]")
    } else if card_w >= 26 {
        Some("[↩]")
    } else {
        None
    };
    if let Some(btn) = user_reply_btn {
        meta_parts.push(btn.to_owned());
    }
    let meta_str = meta_parts.join(" · ");
    let run_key = stable_run_key(run);
    let msg_key = format!("res-user:{run_key}");
    let long_user = count_user_card_rows(display_body, card_w) > 12;
    let user_expanded = !long_user || app.expanded_user_messages.contains(&msg_key);
    let card_start = doc.lines.len();
    let opts = UserCardOptions {
        styles: theme.styles,
        width: card_w,
        meta_text: Some(meta_str.as_str()),
        prefix_rows: &prefix_rows,
        max_collapsed_rows: Some(12),
        expanded: user_expanded,
        rail_override: None,
    };
    for line in rails::render_user_card(display_body, &opts, |_, _, _| {}) {
        doc.push_line(line);
    }
    if long_user && doc.lines.len() > card_start + 1 {
        let toggle_row = if !user_expanded {
            (card_start..doc.lines.len())
                .rev()
                .find(|&r| doc.lines[r].to_string().contains("more lines"))
                .unwrap_or_else(|| doc.lines.len().saturating_sub(2))
        } else {
            doc.lines.len().saturating_sub(2)
        };
        doc.push_inline_action(
            toggle_row,
            0,
            card_w,
            DetailActionKind::ToggleUserMessage(msg_key),
        );
    }
    if let Some(btn) = user_reply_btn {
        for row in (card_start..doc.lines.len()).rev() {
            if let Some((c0, c1)) = find_substring_col_range(&doc.lines[row], btn) {
                doc.push_inline_action(
                    row,
                    c0,
                    c1,
                    DetailActionKind::StartReply {
                        message_id: user_msg_id.to_owned(),
                        thread_id: Some(detail.thread.id.clone()),
                        label: user_reply_label.clone(),
                        preview: single_line_preview(display_body, 80),
                    },
                );
                break;
            }
        }
    }
    if !app.readonly_board && !is_direct_run && !user_msg_id.is_empty() {
        doc.push_reply_message_span(
            card_start,
            doc.lines.len(),
            ReplyTarget {
                message_id: user_msg_id.to_owned(),
                thread_id: Some(detail.thread.id.clone()),
                label: user_reply_label.clone(),
                preview: single_line_preview(display_body, 80),
            },
        );
    }
    doc.ensure_single_blank();

    // 2. Unified Router Ack callout(s) directly below the User card.
    //    Preserve every distinct public Ack step with its own exact message_id & [↩ Reply]
    //    (single-Ack Runs keep the legacy `ack:{run_key}` fold key; multi-Ack Runs use
    //    `ack:{run_key}:{msg_id}` so each Ack folds and quotes independently).
    let mut ack_steps: Vec<&WorkflowStepRow> = Vec::new();
    let mut seen_ack_ids: HashSet<&str> = HashSet::new();
    for step in &run.steps {
        if matches!(step.stage, StepStage::Route | StepStage::Deliver) && step.is_ack {
            let msg_id = ack_step_message_id(step);
            if seen_ack_ids.insert(msg_id) {
                ack_steps.push(step);
            }
        }
    }
    let multi_ack = ack_steps.len() > 1;
    for ack in &ack_steps {
        let ack_key = if multi_ack {
            format!("ack:{run_key}:{}", ack_step_message_id(ack))
        } else {
            format!("ack:{run_key}")
        };
        append_router_callout_block(
            doc,
            ack,
            RouterCalloutKind::Ack,
            &ack_key,
            &detail.thread.id,
            !is_direct_run,
            width,
            tz,
            app,
        );
    }

    // Compute run attention / rollup status up-front so Executors default-fold policy
    // and Run Footer share a single honest source of truth.
    let is_latest_run = detail.runs.last().is_some_and(|r| r.run_seq == run.run_seq);
    let running_step = run
        .steps
        .iter()
        .rev()
        .find(|s| {
            matches!(s.stage, StepStage::Execute | StepStage::Route)
                && is_step_running_now(app, detail, run, s)
        })
        .or_else(|| {
            run.steps
                .iter()
                .rev()
                .find(|s| is_step_running_now(app, detail, run, s))
        });
    let queued_direct_step = run
        .steps
        .iter()
        .find(|s| is_queued_direct_worker_step(run, s));
    let is_active = is_run_active_now(app, detail, run);
    let has_rollup = rollup_has_any(&run.rollup);
    let (eff_rollup, unconfirmed_count) = effective_run_rollup(app, detail, run, is_active);
    let has_real_failed_step = run.steps.iter().any(|s| {
        matches!(
            s.stage,
            StepStage::Route | StepStage::Execute | StepStage::Deliver
        ) && !(s.stage == StepStage::Execute
            && effective_execute_status(app, detail, run, s) == "cancelled")
            && matches!(
                s.status.as_str(),
                "failed" | "blocked" | "unknown" | "alert"
            )
    });
    let is_legacy_cancelled_only_run = run.status == "failed"
        && eff_rollup.cancelled > 0
        && eff_rollup.failed == 0
        && eff_rollup.blocked == 0
        && eff_rollup.unknown == 0
        && !has_real_failed_step;
    let is_failed = if has_rollup {
        eff_rollup.failed > 0
            || eff_rollup.blocked > 0
            || eff_rollup.unknown > 0
            || (!is_legacy_cancelled_only_run
                && matches!(run.status.as_str(), "failed" | "blocked" | "unknown"))
    } else {
        (!is_legacy_cancelled_only_run
            && matches!(run.status.as_str(), "failed" | "blocked" | "unknown"))
            || has_real_failed_step
    };
    let has_paused_execute = run.steps.iter().any(|s| {
        s.stage == StepStage::Execute
            && matches!(s.status.as_str(), "paused" | "waiting")
            && !is_execute_waiting_peer_step(app, detail, run, s)
    });
    let has_waiting_peer_execute = run
        .steps
        .iter()
        .any(|s| is_execute_waiting_peer_step(app, detail, run, s));
    let has_queued_execute = run.steps.iter().any(|s| {
        s.stage == StepStage::Execute && is_execute_step_queued_in_context(app, detail, run, s)
    });
    let has_decision_deliver = if has_rollup {
        eff_rollup.decision_needed
    } else {
        !matches!(
            run.status.as_str(),
            "done" | "completed" | "handled" | "cancelled" | "ended"
        ) && run
            .steps
            .iter()
            .rev()
            .filter(|s| {
                s.stage == StepStage::Deliver
                    && !s.is_ack
                    && s.semantic_kind.as_deref() != Some("legacy_progress")
            })
            .find_map(|s| s.semantic_kind.as_deref())
            == Some("question")
    };
    let run_only_waiting_peer = has_waiting_peer_execute
        && !is_active
        && queued_direct_step.is_none()
        && !rollup_has_attention(&eff_rollup)
        && unconfirmed_count == 0
        && eff_rollup.ready == 0
        && !eff_rollup.decision_needed
        && !is_failed
        && !has_paused_execute
        && !has_queued_execute
        && !has_decision_deliver;
    let run_needs_attention = is_active
        || queued_direct_step.is_some()
        || rollup_has_attention(&eff_rollup)
        || unconfirmed_count > 0
        || eff_rollup.ready > 0
        || eff_rollup.decision_needed
        || is_failed
        || has_paused_execute
        || has_queued_execute
        || has_decision_deliver
        || (!is_legacy_cancelled_only_run
            && !run_only_waiting_peer
            && matches!(
                run.status.as_str(),
                "running"
                    | "pending"
                    | "queued"
                    | "claimed"
                    | "paused"
                    | "waiting"
                    | "failed"
                    | "blocked"
                    | "unknown"
                    | "review"
                    | "ended_no_delivery"
                    | "active"
            ));

    // 3. Deduplicated Executors section: each unique Worker/Helper (`parent_executor_id`)
    //    appears at most ONCE per Run, merging all of its Reports, Alerts, and linked
    //    `legacy_progress` updates in chronological order. `StepStage::Peer` stays
    //    strictly out of RESULTS (M4 isolation).
    let mut exec_by_id: HashMap<&str, &WorkflowStepRow> = HashMap::new();
    for step in &run.steps {
        if step.stage == StepStage::Execute {
            if let Some(pid) = step
                .parent_executor_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                exec_by_id.entry(pid).or_insert(step);
            }
            if let Some(sec) = step
                .secondary_ref
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                exec_by_id.entry(sec).or_insert(step);
            }
            if let Some(tref) = step
                .target_ref
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                exec_by_id.entry(tref).or_insert(step);
            }
            exec_by_id.entry(step.id.as_str()).or_insert(step);
        }
    }

    let report_entries: Vec<(usize, &WorkflowStepRow)> = run
        .steps
        .iter()
        .enumerate()
        .filter(|(_, s)| {
            s.stage == StepStage::Report
                && s.semantic_kind.as_deref() != Some("helper_result")
                && s.badge.as_deref() != Some("helper_result")
        })
        .collect();
    let directive_entries: Vec<(usize, &WorkflowStepRow)> = run
        .steps
        .iter()
        .enumerate()
        .filter(|(_, s)| {
            s.stage == StepStage::Peer && matches!(s.target_kind.as_str(), "clarify" | "broadcast")
        })
        .collect();
    let deliver_entries: Vec<(usize, &WorkflowStepRow)> = run
        .steps
        .iter()
        .enumerate()
        .filter(|(_, s)| s.stage == StepStage::Deliver && !s.is_ack)
        .collect();

    let mut report_idx_by_id: HashMap<&str, usize> = HashMap::new();
    for (r_idx, (_, rep_step)) in report_entries.iter().enumerate() {
        if let Some(rid) = rep_step
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            report_idx_by_id.entry(rid).or_insert(r_idx);
        }
    }

    let mut paired_legacy_updates: Vec<Vec<(usize, &WorkflowStepRow)>> =
        vec![Vec::new(); report_entries.len()];
    let mut standalone_legacy_updates: Vec<(usize, &WorkflowStepRow)> = Vec::new();
    let mut final_delivers: Vec<(usize, &WorkflowStepRow)> = Vec::new();
    for (orig_idx, d_step) in deliver_entries {
        if d_step.semantic_kind.as_deref() == Some("legacy_progress") {
            let linked_idx = d_step
                .linked_report_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|rid| report_idx_by_id.get(rid).copied());
            if let Some(r_idx) = linked_idx {
                paired_legacy_updates[r_idx].push((orig_idx, d_step));
            } else {
                standalone_legacy_updates.push((orig_idx, d_step));
            }
        } else {
            final_delivers.push((orig_idx, d_step));
        }
    }
    for list in &mut paired_legacy_updates {
        list.sort_by_key(|(orig_idx, s)| (s.timestamp_ms.unwrap_or(i64::MAX), *orig_idx));
    }
    standalone_legacy_updates
        .sort_by_key(|(orig_idx, s)| (s.timestamp_ms.unwrap_or(i64::MAX), *orig_idx));
    final_delivers.sort_by_key(|(orig_idx, s)| (s.timestamp_ms.unwrap_or(i64::MAX), *orig_idx));

    let tasks = collect_thread_tasks(detail);
    let dossier = detail.task_dossier.as_ref();

    let rendered_executor_lanes = append_result_executor_lanes(
        doc,
        detail,
        run,
        &run_key,
        &report_entries,
        &directive_entries,
        &paired_legacy_updates,
        &tasks,
        dossier,
        &exec_by_id,
        is_latest_run,
        run_needs_attention,
        rendered_report_task_ids,
        width,
        tz,
        app,
    );

    let mut last_rendered_deliver: Option<&WorkflowStepRow> = None;

    // Unlinked legacy_progress updates appear after Executors and before Final Answer / Decision.
    if !standalone_legacy_updates.is_empty() {
        for (_, d_step) in standalone_legacy_updates {
            append_standalone_legacy_update_line(doc, d_step, &run_key, width, tz, app);
            last_rendered_deliver = Some(d_step);
        }
        doc.ensure_single_blank();
    }

    // 4. Router Decision (`question`) & Final Answer / Direct replies in chronological order.
    let will_render_clean_meta_row = !is_active
        && queued_direct_step.is_none()
        && !rollup_has_attention(&eff_rollup)
        && unconfirmed_count == 0
        && !has_paused_execute
        && !has_queued_execute
        && !is_failed;
    let final_delivers_len = final_delivers.len();
    let mut last_final_span_idx: Option<usize> = None;
    for (f_idx, (_, d_step)) in final_delivers.into_iter().enumerate() {
        let sem = d_step.semantic_kind.as_deref();
        if sem == Some("question") {
            let dec_key = d_step
                .target_ref
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|id| format!("dec:{id}"))
                .unwrap_or_else(|| format!("dec:{run_key}:{}", d_step.id));
            append_router_callout_block(
                doc,
                d_step,
                RouterCalloutKind::Decision,
                &dec_key,
                &detail.thread.id,
                !is_direct_run,
                width,
                tz,
                app,
            );
        } else if is_direct_run || d_step.target_kind == "direct_reply" || sem == Some("direct") {
            append_direct_speaker_header(doc, run, d_step, &exec_by_id, width, app);
            append_result_deliver_markdown(doc, d_step, width, theme);
        } else {
            let body_start = doc.lines.len();
            append_result_deliver_markdown(doc, d_step, width, theme);
            let will_use_run_meta_row =
                f_idx + 1 == final_delivers_len && will_render_clean_meta_row;
            let mut span_end = if doc
                .lines
                .last()
                .is_some_and(|l| l.spans.is_empty() || l.to_string().trim().is_empty())
            {
                doc.lines.len().saturating_sub(1)
            } else {
                doc.lines.len()
            };
            if !will_use_run_meta_row
                && !app.readonly_board
                && let Some(reply_row) =
                    append_final_deliver_reply_row(doc, d_step, &detail.thread.id, width, tz, theme)
            {
                span_end = reply_row + 1;
            }
            if !app.readonly_board && is_public_replyable_final_deliver(run, d_step) {
                let msg_id = d_step
                    .target_ref
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(d_step.id.as_str());
                let raw = d_step
                    .detail_text
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(&d_step.summary);
                let idx = doc.reply_message_spans.len();
                doc.push_reply_message_span(
                    body_start,
                    span_end,
                    ReplyTarget {
                        message_id: msg_id.to_owned(),
                        thread_id: Some(detail.thread.id.clone()),
                        label: "Router · Final".to_owned(),
                        preview: single_line_preview(raw, 80),
                    },
                );
                if will_use_run_meta_row && doc.reply_message_spans.len() > idx {
                    last_final_span_idx = Some(idx);
                }
            }
        }
        last_rendered_deliver = Some(d_step);
    }

    // 5. Honest Run status bottom bar:
    //    - Spinner `Working` ONLY when `is_run_active_now` is true
    //    - Static honest rollup bar when paused / failed / ended_no_delivery / decision_needed
    //    - Clean `✓ Run #N` only when settled cleanly
    if is_active {
        let lead = match running_step.map(|s| (s.stage, s.target_kind.as_str())) {
            Some((StepStage::Execute, "worker")) => "Working · Worker running…",
            Some((StepStage::Execute, "helper")) => "Working · Helper running…",
            Some((StepStage::Route, _)) => "Working · Router routing…",
            _ => "Working…",
        };
        let live_act = running_step.and_then(|s| step_live_activity(app, s));
        let tool_cnt = running_step.and_then(|s| step_tool_count(app, s));
        let started_at = running_step
            .and_then(|s| step_turn_started_at(app, s))
            .or(Some(run.started_at));
        let mut wspans = vec![Span::raw("  ")];
        wspans.extend(build_working_spans(
            app.spinner_glyph(),
            lead,
            live_act,
            None,
            tool_cnt,
            started_at,
            app.now_ms,
            tz,
            theme.styles,
        ));
        let trace_lbl = "Trace ↗";
        let status_row = doc.lines.len();
        let used: usize = wspans.iter().map(|s| wrap::width(&s.content)).sum();
        let tw = wrap::width(trace_lbl);
        if used + 3 + tw <= width {
            wspans.push(Span::styled(" · ", theme.styles.faint()));
            wspans.push(Span::styled(trace_lbl, theme.styles.accent()));
        }
        doc.push_chrome(Line::from(rails::clip(wspans, width)));
        doc.push_inline_action(
            status_row,
            0,
            width,
            DetailActionKind::JumpToRunTrace(run.run_seq),
        );
    } else if let Some(qstep) = queued_direct_step {
        let label = if has_earlier_running_worker_step(detail, run, qstep) {
            "Queued · waiting for active Worker turn"
        } else {
            "Queued · waiting for dispatch"
        };
        let row = doc.lines.len();
        let trace_lbl = "Trace ↗";
        let spans = vec![
            Span::raw("  "),
            Span::styled("◌ ", theme.styles.warning()),
            Span::styled(label, theme.styles.dim()),
            Span::styled(" · ", theme.styles.faint()),
            Span::styled(trace_lbl, theme.styles.accent()),
        ];
        doc.push_chrome(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(row, 0, width, DetailActionKind::JumpToRunTrace(run.run_seq));
    } else if rollup_has_attention(&eff_rollup) || unconfirmed_count > 0 {
        let (glyph, gstyle) = rollup_glyph_and_style(&eff_rollup, unconfirmed_count, theme);
        let summary = format_rollup_parts(&eff_rollup, unconfirmed_count).join(" · ");
        let row = doc.lines.len();
        let trace_lbl = "Trace ↗";
        let spans = vec![
            Span::raw("  "),
            Span::styled(format!("{glyph} {summary}"), gstyle),
            Span::styled(" · ", theme.styles.faint()),
            Span::styled(trace_lbl, theme.styles.accent()),
        ];
        doc.push_chrome(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(row, 0, width, DetailActionKind::JumpToRunTrace(run.run_seq));
    } else if is_failed && last_rendered_deliver.is_none() && report_entries.is_empty() {
        let fail_step = run.steps.iter().rev().find(|s| {
            s.stage != StepStage::Peer
                && matches!(s.status.as_str(), "failed" | "blocked" | "unknown")
        });
        let msg = if run.status == "unknown" || fail_step.is_some_and(|s| s.status == "unknown") {
            "! Delivery unconfirmed".to_owned()
        } else {
            let reason = fail_step
                .map(|s| s.summary.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("run ended without reply");
            format!(
                "✕ Failed: {}",
                single_line_preview(reason, width.saturating_sub(24))
            )
        };
        let row = doc.lines.len();
        let trace_lbl = "Trace ↗";
        let spans = vec![
            Span::raw("  "),
            Span::styled(msg, theme.styles.failure().add_modifier(Modifier::BOLD)),
            Span::styled(" · ", theme.styles.faint()),
            Span::styled(trace_lbl, theme.styles.accent()),
        ];
        doc.push_chrome(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(row, 0, width, DetailActionKind::JumpToRunTrace(run.run_seq));
    } else if has_paused_execute || has_queued_execute || is_failed {
        let (glyph, label, gstyle) = if is_failed {
            (
                "!",
                "Failed",
                theme.styles.failure().add_modifier(Modifier::BOLD),
            )
        } else if has_paused_execute {
            (
                "⏸",
                "Paused",
                theme.styles.warning().add_modifier(Modifier::BOLD),
            )
        } else {
            ("◌", "Queued", theme.styles.warning())
        };
        let row = doc.lines.len();
        let trace_lbl = "Trace ↗";
        let spans = vec![
            Span::raw("  "),
            Span::styled(format!("{glyph} {label}"), gstyle),
            Span::styled(" · ", theme.styles.faint()),
            Span::styled(trace_lbl, theme.styles.accent()),
        ];
        doc.push_chrome(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(row, 0, width, DetailActionKind::JumpToRunTrace(run.run_seq));
    } else if eff_rollup.cancelled > 0
        && eff_rollup.done == 0
        && last_rendered_deliver.is_none()
        && report_entries.is_empty()
    {
        let (glyph, gstyle) = rollup_glyph_and_style(&eff_rollup, 0, theme);
        let summary = format_rollup_parts(&eff_rollup, 0).join(" · ");
        let row = doc.lines.len();
        let trace_lbl = "Trace ↗";
        let spans = vec![
            Span::raw("  "),
            Span::styled(format!("{glyph} {summary}"), gstyle),
            Span::styled(" · ", theme.styles.faint()),
            Span::styled(trace_lbl, theme.styles.accent()),
        ];
        doc.push_chrome(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(row, 0, width, DetailActionKind::JumpToRunTrace(run.run_seq));
    } else if last_rendered_deliver.is_some()
        || !report_entries.is_empty()
        || rendered_executor_lanes
    {
        append_run_result_meta_line(doc, detail, run, last_rendered_deliver, width, tz, app);
        if let Some(idx) = last_final_span_idx {
            doc.reply_message_spans[idx].1 = doc.lines.len();
        }
    } else if !ack_steps.is_empty() {
        append_run_result_meta_line(doc, detail, run, None, width, tz, app);
    }
}

fn ack_step_message_id(step: &WorkflowStepRow) -> &str {
    if step.stage == StepStage::Route {
        step.secondary_ref.as_deref().or(step.target_ref.as_deref())
    } else {
        step.target_ref.as_deref()
    }
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .unwrap_or(step.id.as_str())
}

fn is_public_replyable_final_deliver(run: &WorkflowRunRow, s: &WorkflowStepRow) -> bool {
    run.trigger_kind != "direct"
        && s.stage == StepStage::Deliver
        && !s.is_ack
        && s.target_kind != "direct_reply"
        && !matches!(
            s.semantic_kind.as_deref(),
            Some("question" | "legacy_progress" | "direct")
        )
}

fn append_result_deliver_markdown(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    width: usize,
    theme: &ThemeBundle,
) {
    let raw = step
        .detail_text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&step.summary);
    let cleaned = strip_delegation_xml(raw);
    let display = if cleaned.trim().is_empty() {
        raw
    } else {
        cleaned.as_str()
    };
    append_markdown_to_doc(
        doc,
        display,
        width,
        rails::INSET,
        theme.styles.text(),
        theme,
    );
    doc.ensure_single_blank();
}

fn splice_rail_subdoc(
    parent: &mut RenderedDoc,
    subdoc: RenderedDoc,
    rail_prefix: &str,
    rail_style: Style,
) {
    let prefix_cols = wrap::width(rail_prefix);
    let base_row = parent.lines.len();
    let mermaid_offset = parent.mermaid_blocks.len();

    for (sub_row, line) in subdoc.lines.iter().enumerate() {
        let inner_content = subdoc.content_cells(sub_row);
        let is_blank = line.spans.is_empty() || subdoc.is_blank_separator(sub_row);
        let prefix_span = rails::chrome_span(Span::styled(rail_prefix.to_owned(), rail_style));
        let mut new_spans = Vec::with_capacity(line.spans.len() + 1);
        new_spans.push(prefix_span);
        new_spans.extend(line.spans.iter().cloned());
        let spliced_line = Line {
            style: line.style,
            spans: new_spans,
            alignment: line.alignment,
        };
        let shifted_content = if inner_content.is_empty() {
            0..0
        } else {
            let off = prefix_cols as u16;
            (inner_content.start.saturating_add(off))..(inner_content.end.saturating_add(off))
        };
        parent.push_line_with_chrome(
            spliced_line,
            LineChrome {
                content: Some(shifted_content),
                is_blank_separator: is_blank,
            },
        );
    }

    parent.mermaid_blocks.extend(subdoc.mermaid_blocks);
    for (sub_row, sub_midx) in subdoc.mermaid_rows {
        parent
            .mermaid_rows
            .push((base_row + sub_row, mermaid_offset + sub_midx));
    }
    for act in subdoc.inline_actions {
        let remapped = match act.action {
            DetailActionKind::OpenMermaid { source, index } => DetailActionKind::OpenMermaid {
                source,
                index: mermaid_offset + index,
            },
            other => other,
        };
        parent.push_inline_action(
            base_row + act.row,
            act.col_start + prefix_cols,
            act.col_end + prefix_cols,
            remapped,
        );
    }
    parent.fold_defaults.extend(subdoc.fold_defaults);
    for (s, e, rt) in subdoc.reply_message_spans {
        parent
            .reply_message_spans
            .push((base_row + s, base_row + e, rt));
    }
}

fn splice_nested_card_subdoc(
    parent: &mut RenderedDoc,
    subdoc: RenderedDoc,
    outer_prefix: &str,
    outer_style: Style,
    inner_prefix: &str,
    inner_style: Style,
) {
    let prefix_cols = wrap::width(outer_prefix) + wrap::width(inner_prefix);
    let base_row = parent.lines.len();
    let mermaid_offset = parent.mermaid_blocks.len();

    for (sub_row, line) in subdoc.lines.iter().enumerate() {
        let inner_content = subdoc.content_cells(sub_row);
        let is_blank = line.spans.is_empty() || subdoc.is_blank_separator(sub_row);
        let mut new_spans = Vec::with_capacity(line.spans.len() + 2);
        new_spans.push(rails::chrome_span(Span::styled(
            outer_prefix.to_owned(),
            outer_style,
        )));
        new_spans.push(rails::chrome_span(Span::styled(
            inner_prefix.to_owned(),
            inner_style,
        )));
        new_spans.extend(line.spans.iter().cloned());
        let spliced_line = Line {
            style: line.style,
            spans: new_spans,
            alignment: line.alignment,
        };
        let shifted_content = if inner_content.is_empty() {
            0..0
        } else {
            let off = prefix_cols as u16;
            (inner_content.start.saturating_add(off))..(inner_content.end.saturating_add(off))
        };
        parent.push_line_with_chrome(
            spliced_line,
            LineChrome {
                content: Some(shifted_content),
                is_blank_separator: is_blank,
            },
        );
    }

    parent.mermaid_blocks.extend(subdoc.mermaid_blocks);
    for (sub_row, sub_midx) in subdoc.mermaid_rows {
        parent
            .mermaid_rows
            .push((base_row + sub_row, mermaid_offset + sub_midx));
    }
    for act in subdoc.inline_actions {
        let remapped = match act.action {
            DetailActionKind::OpenMermaid { source, index } => DetailActionKind::OpenMermaid {
                source,
                index: mermaid_offset + index,
            },
            other => other,
        };
        parent.push_inline_action(
            base_row + act.row,
            act.col_start + prefix_cols,
            act.col_end + prefix_cols,
            remapped,
        );
    }
    parent.fold_defaults.extend(subdoc.fold_defaults);
    for (s, e, rt) in subdoc.reply_message_spans {
        parent
            .reply_message_spans
            .push((base_row + s, base_row + e, rt));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RouterCalloutKind {
    Ack,
    Decision,
}

/// Extracts only the first non-empty line (cleaned of inline Markdown markers)
/// for collapsed `Router · Ack` / `Router · Decision` single-line previews so
/// subsequent paragraphs or list items never bleed into the collapsed row.
/// Appends `…` within `max_cells` when additional non-empty lines exist
/// (respecting 0/1/2-cell and 2-cell CJK boundaries).
pub fn first_line_fold_preview(raw: &str, max_cells: usize) -> String {
    if max_cells == 0 {
        return String::new();
    }
    let mut non_empty = raw
        .lines()
        .map(clean_inline_markdown_preview)
        .filter(|s| !s.is_empty());
    let Some(first) = non_empty.next() else {
        return String::new();
    };
    let has_more = non_empty.next().is_some();
    let clean = wrap::sanitize(&first);
    let collapsed = clean.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return if has_more {
            "…".to_owned()
        } else {
            String::new()
        };
    }
    if !has_more {
        return wrap::truncate(&collapsed, max_cells);
    }
    if max_cells == 1 {
        return "…".to_owned();
    }
    if collapsed.ends_with('…') && wrap::width(&collapsed) <= max_cells {
        return collapsed;
    }
    if wrap::width(&collapsed) < max_cells {
        return format!("{collapsed}…");
    }
    let truncated = wrap::truncate(&format!("{collapsed} "), max_cells);
    let prefix = truncated.trim_end_matches('…').trim_end_matches(' ');
    format!("{prefix}…")
}

/// Unified visual callout for Router-to-user coordination messages (V12.3 col-0 aligned):
/// - Header `▸` / `▾` strictly aligned at column 0 (matching Worker/Helper group headers)
/// - Expanded body indented to column 2 with `"  ┃ "` left rail (matching Executor `"  │ "`)
/// - Lightweight `[↩ Reply]` (or `[↩]` on narrow width) inline reply button
#[allow(clippy::too_many_arguments)]
fn append_router_callout_block(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    kind: RouterCalloutKind,
    callout_key: &str,
    thread_id: &str,
    allow_reply: bool,
    width: usize,
    tz: &TimeZone,
    app: &UiApp,
) {
    let theme = &app.theme;
    let raw = step
        .detail_text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&step.summary);
    let cleaned = strip_delegation_xml(raw);
    let display = if cleaned.trim().is_empty() {
        raw
    } else {
        cleaned.as_str()
    };
    if display.trim().is_empty() {
        return;
    }

    let ts_part = step
        .timestamp_ms
        .map(|ts| format!(" · {}", format_time_hhmm(ts, tz)))
        .unwrap_or_default();
    let reply_msg_id = match kind {
        RouterCalloutKind::Ack => ack_step_message_id(step),
        RouterCalloutKind::Decision => step
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(step.id.as_str()),
    };
    let reply_label = match kind {
        RouterCalloutKind::Ack => "Router · Ack",
        RouterCalloutKind::Decision => "Router · Decision",
    };
    let reply_btn = if app.readonly_board || !allow_reply {
        None
    } else if width >= 48 {
        Some("[↩ Reply]")
    } else if width >= 30 {
        Some("[↩]")
    } else {
        None
    };
    let reply_btn_reserve = reply_btn.map(|b| wrap::width(b) + 2).unwrap_or(0);

    match kind {
        RouterCalloutKind::Decision => {
            let expanded = app.is_decision_expanded(callout_key);
            let rail_style = theme.styles.warning().add_modifier(Modifier::BOLD);
            let hdr_row = doc.lines.len();
            let mut hdr_spans = vec![
                Span::styled(if expanded { "▾ " } else { "▸ " }, rail_style),
                Span::styled("? Router · Decision", rail_style),
            ];
            if !ts_part.is_empty() {
                hdr_spans.push(Span::styled(ts_part.clone(), theme.styles.meta()));
            }
            if !expanded {
                let used: usize = hdr_spans.iter().map(|s| wrap::width(&s.content)).sum();
                let preview_budget = width.saturating_sub(used + 2 + reply_btn_reserve);
                if preview_budget > 0 {
                    let preview = first_line_fold_preview(display, preview_budget);
                    if !preview.is_empty() {
                        hdr_spans.push(Span::raw("  "));
                        hdr_spans.push(Span::styled(preview, theme.styles.text()));
                    }
                }
            }
            let mut reply_cols: Option<(usize, usize)> = None;
            if let Some(btn) = reply_btn {
                let used: usize = hdr_spans.iter().map(|s| wrap::width(&s.content)).sum();
                let bw = wrap::width(btn);
                if used + 2 + bw <= width {
                    let c0 = used + 2;
                    hdr_spans.push(Span::raw("  "));
                    hdr_spans.push(Span::styled(btn, theme.styles.accent()));
                    reply_cols = Some((c0, c0 + bw));
                }
            }
            doc.push_chrome(Line::from(rails::clip(hdr_spans, width)));
            doc.push_inline_action(
                hdr_row,
                0,
                width,
                DetailActionKind::ToggleDecision(callout_key.to_owned()),
            );
            if let Some((c0, c1)) = reply_cols {
                doc.push_inline_action(
                    hdr_row,
                    c0,
                    c1,
                    DetailActionKind::StartReply {
                        message_id: reply_msg_id.to_owned(),
                        thread_id: Some(thread_id.to_owned()),
                        label: reply_label.to_owned(),
                        preview: single_line_preview(display, 80),
                    },
                );
            }

            if expanded {
                let inner_w = width.saturating_sub(4).max(4);
                let mut subdoc = RenderedDoc::default();
                append_compact_markdown_to_doc(
                    &mut subdoc,
                    display,
                    inner_w,
                    0,
                    theme.styles.text(),
                    theme,
                );
                if !subdoc.lines.is_empty() {
                    splice_rail_subdoc(doc, subdoc, "  ┃ ", rail_style);
                }
            }
            if !app.readonly_board && allow_reply {
                doc.push_reply_message_span(
                    hdr_row,
                    doc.lines.len(),
                    ReplyTarget {
                        message_id: reply_msg_id.to_owned(),
                        thread_id: Some(thread_id.to_owned()),
                        label: reply_label.to_owned(),
                        preview: single_line_preview(display, 80),
                    },
                );
            }
            doc.ensure_single_blank();
        }
        RouterCalloutKind::Ack => {
            let expanded = app.is_ack_expanded(callout_key);
            let rail_style = theme.styles.card_rail();
            let title_style = theme.styles.meta().add_modifier(Modifier::BOLD);

            let hdr_row = doc.lines.len();
            let mut hdr_spans = vec![
                Span::styled(if expanded { "▾ " } else { "▸ " }, theme.styles.accent()),
                Span::styled("Router · Ack", title_style),
            ];
            if !ts_part.is_empty() {
                hdr_spans.push(Span::styled(ts_part.clone(), theme.styles.faint()));
            }
            if !expanded {
                let used: usize = hdr_spans.iter().map(|s| wrap::width(&s.content)).sum();
                let preview_budget = width.saturating_sub(used + 2 + reply_btn_reserve);
                if preview_budget > 0 {
                    let preview = first_line_fold_preview(display, preview_budget);
                    if !preview.is_empty() {
                        hdr_spans.push(Span::raw("  "));
                        hdr_spans.push(Span::styled(preview, theme.styles.dim()));
                    }
                }
            }
            let mut reply_cols: Option<(usize, usize)> = None;
            if let Some(btn) = reply_btn {
                let used: usize = hdr_spans.iter().map(|s| wrap::width(&s.content)).sum();
                let bw = wrap::width(btn);
                if used + 2 + bw <= width {
                    let c0 = used + 2;
                    hdr_spans.push(Span::raw("  "));
                    hdr_spans.push(Span::styled(btn, theme.styles.accent()));
                    reply_cols = Some((c0, c0 + bw));
                }
            }
            doc.push_chrome(Line::from(rails::clip(hdr_spans, width)));
            doc.push_inline_action(
                hdr_row,
                0,
                width,
                DetailActionKind::ToggleAck(callout_key.to_owned()),
            );
            if let Some((c0, c1)) = reply_cols {
                doc.push_inline_action(
                    hdr_row,
                    c0,
                    c1,
                    DetailActionKind::StartReply {
                        message_id: reply_msg_id.to_owned(),
                        thread_id: Some(thread_id.to_owned()),
                        label: reply_label.to_owned(),
                        preview: single_line_preview(display, 80),
                    },
                );
            }

            if expanded {
                let inner_w = width.saturating_sub(4).max(4);
                let mut subdoc = RenderedDoc::default();
                append_compact_markdown_to_doc(
                    &mut subdoc,
                    display,
                    inner_w,
                    0,
                    theme.styles.dim(),
                    theme,
                );
                if !subdoc.lines.is_empty() {
                    splice_rail_subdoc(doc, subdoc, "  ┃ ", rail_style);
                }
            }
            if !app.readonly_board && allow_reply {
                doc.push_reply_message_span(
                    hdr_row,
                    doc.lines.len(),
                    ReplyTarget {
                        message_id: reply_msg_id.to_owned(),
                        thread_id: Some(thread_id.to_owned()),
                        label: reply_label.to_owned(),
                        preview: single_line_preview(display, 80),
                    },
                );
            }
            doc.ensure_single_blank();
        }
    }
}

fn append_final_deliver_reply_row(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    thread_id: &str,
    width: usize,
    tz: &TimeZone,
    theme: &ThemeBundle,
) -> Option<usize> {
    let ts_part = step
        .timestamp_ms
        .map(|ts| format!(" · {}", format_time_hhmm(ts, tz)))
        .unwrap_or_default();
    let lead = format!("  Router · Final{ts_part}");
    let lead_w = wrap::width(&lead);
    let avail = width.saturating_sub(lead_w);
    let btn = if avail >= 11 {
        "[↩ Reply]"
    } else if avail >= 5 {
        "[↩]"
    } else {
        return None;
    };
    let bw = wrap::width(btn);
    let c0 = lead_w + 2;
    let row = doc.lines.len();
    doc.push_chrome(Line::from(rails::clip(
        vec![
            Span::styled(lead, theme.styles.meta()),
            Span::raw("  "),
            Span::styled(btn, theme.styles.accent()),
        ],
        width,
    )));
    let msg_id = step
        .target_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(step.id.as_str());
    let raw = step
        .detail_text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&step.summary);
    doc.push_inline_action(
        row,
        c0,
        c0 + bw,
        DetailActionKind::StartReply {
            message_id: msg_id.to_owned(),
            thread_id: Some(thread_id.to_owned()),
            label: "Router · Final".to_owned(),
            preview: single_line_preview(raw, 80),
        },
    );
    doc.ensure_single_blank();
    Some(row)
}

fn append_standalone_legacy_update_line(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    run_key: &str,
    width: usize,
    tz: &TimeZone,
    app: &UiApp,
) {
    let theme = &app.theme;
    let raw = step
        .detail_text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&step.summary);
    let cleaned = strip_delegation_xml(raw);
    let display = if cleaned.trim().is_empty() {
        raw
    } else {
        cleaned.as_str()
    };
    if display.trim().is_empty() {
        return;
    }
    let key = step
        .target_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|id| format!("legacy:{id}"))
        .unwrap_or_else(|| format!("legacy:{run_key}:{}", step.id));
    doc.fold_defaults.insert(key.clone(), false);
    let expanded = app.is_report_item_expanded(&key, false);
    let hhmm = step
        .timestamp_ms
        .map(|ts| format_time_hhmm(ts, tz))
        .unwrap_or_else(|| "     ".to_owned());
    let label = "Router · update";
    let label_pad = if width >= 72 {
        18usize.saturating_sub(wrap::width(label)).max(2)
    } else {
        2
    };
    let row = doc.lines.len();
    let mut spans = vec![
        Span::raw("  "),
        Span::styled(if expanded { "▾ " } else { "▸ " }, theme.styles.accent()),
        Span::styled(format!("{hhmm}  "), theme.styles.faint()),
        Span::styled(label, theme.styles.meta()),
    ];
    if !expanded {
        let fixed_w = 4 + wrap::width(&hhmm) + 2 + wrap::width(label) + label_pad;
        let preview_budget = width.saturating_sub(fixed_w).max(8);
        let preview = single_line_preview(&clean_inline_markdown_preview(display), preview_budget);
        if !preview.is_empty() {
            spans.push(Span::raw(" ".repeat(label_pad)));
            spans.push(Span::styled(preview, theme.styles.dim()));
        }
    }
    doc.push_line(Line::from(rails::clip(spans, width)));
    doc.push_inline_action(row, 0, width, DetailActionKind::ToggleReportProgress(key));
    if expanded {
        let inner_w = width.saturating_sub(6).max(4);
        let mut subdoc = RenderedDoc::default();
        append_compact_markdown_to_doc(&mut subdoc, display, inner_w, 0, theme.styles.dim(), theme);
        if !subdoc.lines.is_empty() {
            splice_rail_subdoc(doc, subdoc, "    ▎ ", theme.styles.card_rail());
        }
    }
}

fn append_direct_speaker_header<'a>(
    doc: &mut RenderedDoc,
    run: &'a WorkflowRunRow,
    deliver_step: &'a WorkflowStepRow,
    exec_by_id: &HashMap<&str, &'a WorkflowStepRow>,
    width: usize,
    app: &UiApp,
) {
    let theme = &app.theme;
    let exec_step = deliver_step
        .parent_executor_id
        .as_deref()
        .and_then(|id| exec_by_id.get(id.trim()).copied())
        .or_else(|| run.steps.iter().find(|s| s.stage == StepStage::Execute));
    let is_helper = deliver_step.target_kind == "helper"
        || exec_step.is_some_and(|s| s.target_kind == "helper");
    let mut spans = vec![Span::raw("  "), Span::styled("● ", theme.styles.accent())];
    if is_helper {
        let member = deliver_step
            .executor_name
            .as_deref()
            .or_else(|| exec_step.and_then(|s| s.executor_name.as_deref()))
            .or_else(|| exec_step.and_then(|s| s.secondary_ref.as_deref()))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let label = match member {
            Some(m) => format!("Helper ({m})"),
            None => "Helper".to_owned(),
        };
        spans.push(Span::styled(label, theme.styles.bold()));
    } else {
        let exec_label = deliver_step
            .executor_label
            .as_deref()
            .or_else(|| exec_step.and_then(|s| s.executor_label.as_deref()));
        let exec_role = deliver_step
            .executor_role
            .as_deref()
            .or_else(|| exec_step.and_then(|s| s.executor_role.as_deref()));
        let raw_name = deliver_step
            .executor_name
            .as_deref()
            .or_else(|| exec_step.and_then(|s| s.executor_name.as_deref()))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Worker");
        let name = resolve_worker_display_identity(
            exec_label,
            exec_role,
            Some(raw_name),
            &app.snapshot.router_status.agent_names,
            "Worker",
        );
        let name_style = worker_role_identity_style(exec_role, exec_label, theme);
        let short_opt = deliver_step
            .executor_short_id
            .as_deref()
            .or_else(|| exec_step.and_then(|s| s.executor_short_id.as_deref()))
            .map(|s| s.trim().trim_start_matches('#'))
            .filter(|s| !s.is_empty());
        let show_short = short_opt.is_some_and(|sid| !name.contains(&format!("#{sid}")));
        spans.push(Span::styled(name, name_style));
        if show_short && let Some(sid) = short_opt {
            spans.push(Span::styled(format!(" #{sid}"), theme.styles.meta()));
        }
        if let Some(tt) = deliver_step
            .task_title
            .as_deref()
            .or_else(|| exec_step.and_then(|s| s.task_title.as_deref()))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            spans.push(Span::styled(" · ", theme.styles.faint()));
            spans.push(Span::styled(
                single_line_preview(tt, width.saturating_sub(28).max(8)),
                theme.styles.dim(),
            ));
        }
    }
    doc.push_chrome(Line::from(rails::clip(spans, width)));
}

fn stable_run_key(run: &WorkflowRunRow) -> String {
    let rid = run.request_id.trim();
    if !rid.is_empty() {
        rid.to_owned()
    } else {
        format!("seq:{}", run.run_seq)
    }
}

fn canonical_exec_key(step: &WorkflowStepRow) -> &str {
    step.parent_executor_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            step.secondary_ref
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            step.target_ref
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or(step.id.as_str())
}

fn append_wrapped_action_buttons(
    subdoc: &mut RenderedDoc,
    btns: Vec<(&str, Style, DetailActionKind)>,
    inner_w: usize,
    theme: &ThemeBundle,
) {
    if btns.is_empty() {
        return;
    }
    let mut rendered_any = false;
    let mut row_spans: Vec<Span<'static>> = Vec::new();
    let mut row_actions: Vec<(usize, usize, DetailActionKind)> = Vec::new();
    let mut col = 0usize;

    let flush_row = |subdoc: &mut RenderedDoc,
                     row_spans: &mut Vec<Span<'static>>,
                     row_actions: &mut Vec<(usize, usize, DetailActionKind)>,
                     col: &mut usize| {
        if row_spans.is_empty() {
            return;
        }
        let btn_row = subdoc.lines.len();
        subdoc.push_chrome(Line::from(std::mem::take(row_spans)));
        for (s, e, act) in row_actions.drain(..) {
            subdoc.push_inline_action(btn_row, s, e, act);
        }
        *col = 0;
    };

    for (lbl, style, act) in btns {
        let bw = wrap::width(lbl);
        // H1: never draw or register a horizontally clipped write button.
        if bw == 0 || bw > inner_w {
            continue;
        }
        if col > 0 && col + 2 + bw > inner_w {
            flush_row(subdoc, &mut row_spans, &mut row_actions, &mut col);
        }
        if col > 0 {
            row_spans.push(Span::raw("  "));
            col += 2;
        }
        row_spans.push(Span::styled(lbl.to_owned(), style));
        row_actions.push((col, col + bw, act));
        col += bw;
        rendered_any = true;
    }
    flush_row(subdoc, &mut row_spans, &mut row_actions, &mut col);

    if !rendered_any {
        for wrapped in wrap::wrap("Use /approve · /rework · /cancel", inner_w.max(1)) {
            if !wrapped.trim().is_empty() {
                subdoc.push_chrome(Line::from(Span::styled(wrapped, theme.styles.dim())));
            }
        }
    }
}

fn append_compact_card_field(
    doc: &mut RenderedDoc,
    label: &str,
    label_style: Style,
    value: &str,
    val_style: Style,
    width: usize,
) {
    if value.trim().is_empty() {
        return;
    }
    const LABEL_COL: usize = 13;
    let label_w = wrap::width(label);
    let pad = LABEL_COL.saturating_sub(label_w).max(2);
    let col_w = label_w + pad;
    if width < col_w + 8 {
        // Narrow mode (M4): stack label on its own line and wrap value losslessly across full width.
        let full_w = width.max(1);
        doc.push_line(Line::from(rails::clip(
            vec![Span::styled(label.to_owned(), label_style)],
            full_w,
        )));
        for raw_line in value.lines() {
            let clean = wrap::sanitize(raw_line);
            let trimmed = clean.trim();
            if trimmed.is_empty() {
                continue;
            }
            for wrapped in wrap::wrap(trimmed, full_w) {
                if !wrapped.trim().is_empty() {
                    doc.push_line(Line::from(Span::styled(wrapped, val_style)));
                }
            }
        }
        return;
    }
    let val_w = width - col_w;
    let mut first = true;
    for raw_line in value.lines() {
        let clean = wrap::sanitize(raw_line);
        let trimmed = clean.trim();
        if trimmed.is_empty() {
            continue;
        }
        for wrapped in wrap::wrap(trimmed, val_w) {
            if wrapped.trim().is_empty() {
                continue;
            }
            if first {
                doc.push_line(Line::from(rails::clip(
                    vec![
                        Span::styled(label.to_owned(), label_style),
                        Span::raw(" ".repeat(pad)),
                        Span::styled(wrapped, val_style),
                    ],
                    width,
                )));
                first = false;
            } else {
                doc.push_line(Line::from(rails::clip(
                    vec![
                        Span::raw(" ".repeat(col_w)),
                        Span::styled(wrapped, val_style),
                    ],
                    width,
                )));
            }
        }
    }
}

fn format_evidence_compact(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.trim().to_owned(),
        Value::Array(items) => items
            .iter()
            .filter_map(|v| match v {
                Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
                Value::Object(map) => {
                    let parts: Vec<String> = map
                        .iter()
                        .filter_map(|(k, val)| {
                            let s = match val {
                                Value::String(s) => s.trim().to_owned(),
                                Value::Null => return None,
                                other => other.to_string(),
                            };
                            (!s.is_empty()).then(|| format!("{k}: {s}"))
                        })
                        .collect();
                    (!parts.is_empty()).then(|| parts.join(", "))
                }
                other if !other.is_null() => Some(other.to_string()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("; "),
        Value::Object(map) => map
            .iter()
            .filter_map(|(k, val)| {
                if val.is_null() {
                    return None;
                }
                let formatted = match val {
                    Value::String(s) => s.trim().to_owned(),
                    Value::Array(arr) => arr
                        .iter()
                        .filter_map(|v| v.as_str().map(|s| s.trim().to_owned()))
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                        .join(", "),
                    other => other.to_string(),
                };
                (!formatted.is_empty()).then(|| format!("{k}: {formatted}"))
            })
            .collect::<Vec<_>>()
            .join("; "),
        other => other.to_string(),
    }
}

fn is_resolved_paused_report(step: &WorkflowStepRow) -> bool {
    step.resolved
        && (step.semantic_kind.as_deref() == Some("paused")
            || step.badge.as_deref() == Some("resolved"))
}

fn is_waiting_peer_step(step: &WorkflowStepRow) -> bool {
    step.semantic_kind.as_deref() == Some("waiting_peer")
}

fn step_belongs_to_execute(child: &WorkflowStepRow, exec_step: &WorkflowStepRow) -> bool {
    let Some(pid) = child
        .parent_executor_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    [
        exec_step.parent_executor_id.as_deref(),
        exec_step.secondary_ref.as_deref(),
        exec_step.target_ref.as_deref(),
    ]
    .into_iter()
    .flatten()
    .map(str::trim)
    .any(|cand| !cand.is_empty() && cand == pid)
}

fn is_waiting_peer_only_execute(run: &WorkflowRunRow, exec_step: &WorkflowStepRow) -> bool {
    let mut saw_waiting_peer = false;
    for s in &run.steps {
        if s.stage != StepStage::Report || !step_belongs_to_execute(s, exec_step) {
            continue;
        }
        if is_waiting_peer_step(s) {
            saw_waiting_peer = true;
        } else if !s.resolved
            && (is_alert_step(s)
                || matches!(
                    s.semantic_kind.as_deref(),
                    Some("paused" | "failed" | "blocked" | "alert")
                )
                || matches!(s.status.as_str(), "paused" | "failed" | "blocked"))
        {
            return false;
        }
    }
    saw_waiting_peer
}

/// Resolves the preferred Worker display identity:
/// 1. explicit `label` (e.g. `"Reviewer"`, `"Dev·日历"`)
/// 2. explicit `role` formatted (`"reviewer"` -> `"Reviewer"`, `"qa"` -> `"QA"`, `"dev"` -> `"Dev"`)
/// 3. fallback `raw_name` via `format_agent_label`.
pub(crate) fn resolve_worker_display_identity(
    label: Option<&str>,
    role: Option<&str>,
    raw_name: Option<&str>,
    agent_names: &HashMap<String, String>,
    fallback: &str,
) -> String {
    if let Some(lbl) = label.map(str::trim).filter(|s| !s.is_empty()) {
        return lbl.to_owned();
    }
    if let Some(r) = role.map(str::trim).filter(|s| !s.is_empty()) {
        let formatted = crate::store::format_role_display(r);
        if !formatted.is_empty() {
            return formatted;
        }
    }
    if let Some(raw) = raw_name.map(str::trim).filter(|s| !s.is_empty()) {
        return format_agent_label(agent_names, raw);
    }
    fallback.to_owned()
}

/// Role-aware styling for Worker identity badges.
/// Highlights `reviewer` / `qa` in bold accent to distinguish them from `dev` workers.
pub(crate) fn worker_role_identity_style(
    role: Option<&str>,
    label: Option<&str>,
    theme: &ThemeBundle,
) -> Style {
    let is_review_role = role.map(str::trim).is_some_and(|r| {
        r.eq_ignore_ascii_case("reviewer")
            || r.eq_ignore_ascii_case("qa")
            || r.eq_ignore_ascii_case("audit")
            || r.eq_ignore_ascii_case("auditor")
    }) || label.map(str::trim).is_some_and(|l| {
        let low = l.to_ascii_lowercase();
        low == "reviewer" || low.starts_with("reviewer") || low == "qa" || low.starts_with("qa·")
    });
    if is_review_role {
        theme.styles.accent().add_modifier(Modifier::BOLD)
    } else {
        theme.styles.bold()
    }
}

fn peer_semantic_verb(step: &WorkflowStepRow) -> &str {
    match step.semantic_kind.as_deref() {
        Some("question" | "ask") => "ask",
        Some("reply") => "reply",
        Some("clarify") => "clarify",
        Some("broadcast") => "broadcast",
        Some("note") => "note",
        _ => match step.target_kind.as_str() {
            "clarify" => "clarify",
            "broadcast" => "broadcast",
            _ => "note",
        },
    }
}

fn format_peer_relation_label(step: &WorkflowStepRow) -> String {
    let verb = peer_semantic_verb(step);
    if matches!(step.target_kind.as_str(), "clarify" | "broadcast") {
        let from = step
            .from_label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Router");
        return format!("↙ from {from} ({verb})");
    }
    if step.direction.as_deref() == Some("in") {
        let from = step
            .from_label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("peer");
        format!("↙ from {from} ({verb})")
    } else {
        let to = step
            .to_label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("peer");
        format!("↗ to {to} ({verb})")
    }
}

/// Renders deduplicated per-Run Executor groups (`▾`/`▸` first-class collapsible
/// group headers, L1 `  │ ▸`/`  │ ▾` report/alert/legacy rows with zero preview
/// duplication on expand, and L2 `  │   ▎ ` compact expanded cards). Returns
/// `true` when at least one Executor block was rendered.
#[allow(clippy::too_many_arguments)]
fn append_result_executor_lanes<'a>(
    doc: &mut RenderedDoc,
    detail: &'a ThreadWorkflowDetail,
    run: &'a WorkflowRunRow,
    run_key: &str,
    report_entries: &[(usize, &'a WorkflowStepRow)],
    directive_entries: &[(usize, &'a WorkflowStepRow)],
    paired_legacy_updates: &[Vec<(usize, &'a WorkflowStepRow)>],
    tasks: &[&'a TaskFlowRow],
    dossier: Option<&'a TaskDossier>,
    exec_by_id: &HashMap<&str, &'a WorkflowStepRow>,
    is_latest_run: bool,
    run_needs_attention: bool,
    rendered_report_task_ids: &mut HashSet<String>,
    width: usize,
    tz: &TimeZone,
    app: &UiApp,
) -> bool {
    let theme = &app.theme;

    struct LaneReportItem<'a> {
        step: &'a WorkflowStepRow,
        report: Option<&'a ReportRow>,
        task: Option<&'a TaskFlowRow>,
        sem_kind: &'a str,
        report_key: String,
        missing_exact_report: bool,
    }

    enum LaneEntry<'a> {
        Report(LaneReportItem<'a>),
        LegacyUpdate(&'a WorkflowStepRow),
        RouterDirective(&'a WorkflowStepRow),
    }

    struct TimedLaneEntry<'a> {
        timestamp_ms: Option<i64>,
        orig_idx: usize,
        entry: LaneEntry<'a>,
    }

    struct ResultExecutorLane<'a> {
        key: String,
        exec_step: Option<&'a WorkflowStepRow>,
        entries: Vec<TimedLaneEntry<'a>>,
    }

    let resolve_report_lane_key =
        |report_step: &'a WorkflowStepRow, matched_report: Option<&'a ReportRow>| -> String {
            for cand in [
                report_step.parent_executor_id.as_deref(),
                matched_report.map(|r| r.assignment_id.as_str()),
                matched_report.map(|r| r.session_id.as_str()),
                report_step.secondary_ref.as_deref(),
            ] {
                if let Some(c) = cand.map(str::trim).filter(|s| !s.is_empty())
                    && let Some(es) = exec_by_id.get(c).copied()
                {
                    return canonical_exec_key(es).to_owned();
                }
            }
            report_step
                .parent_executor_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    matched_report
                        .map(|r| r.assignment_id.trim())
                        .filter(|s| !s.is_empty())
                })
                .or_else(|| {
                    report_step
                        .secondary_ref
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or(report_step.id.as_str())
                .to_owned()
        };

    // Resolve all reports & sort chronologically so items inside each Executor lane
    // preserve exact timeline order.
    let mut resolved_reports: Vec<(usize, usize, String, LaneReportItem<'a>)> =
        Vec::with_capacity(report_entries.len());
    let mut report_lane_by_id: HashMap<&str, String> = HashMap::new();
    let mut keys_with_reports: HashSet<String> = HashSet::new();
    for (r_idx, &(orig_idx, report_step)) in report_entries.iter().enumerate() {
        let rep_id = report_step
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let is_alert = is_alert_step(report_step);
        // Alerts are synthetic host/scheduler failure events, NEVER `reports` table rows.
        let matched_report = if is_alert {
            None
        } else {
            rep_id.and_then(|rid| {
                detail
                    .reports
                    .iter()
                    .find(|r| r.id == rid)
                    .or_else(|| dossier.and_then(|d| d.reports.iter().find(|r| r.id == rid)))
                    .or_else(|| {
                        tasks
                            .iter()
                            .filter_map(|t| t.latest_report.as_ref())
                            .find(|r| r.id == rid)
                    })
            })
        };
        let matched_task = report_step
            .secondary_ref
            .as_deref()
            .and_then(|tid| tasks.iter().copied().find(|t| t.id == tid))
            .or_else(|| {
                matched_report.and_then(|rep| {
                    tasks
                        .iter()
                        .copied()
                        .find(|t| t.assignment_id.as_deref() == Some(rep.assignment_id.as_str()))
                })
            })
            .or_else(|| {
                rep_id.and_then(|rid| {
                    tasks
                        .iter()
                        .copied()
                        .find(|t| t.latest_report.as_ref().is_some_and(|r| r.id == rid))
                })
            })
            .or_else(|| {
                dossier
                    .filter(|d| rep_id.is_none_or(|rid| d.reports.iter().any(|r| r.id == rid)))
                    .map(|d| &d.task)
            });

        let sem_kind = report_step
            .semantic_kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| matched_report.map(|r| r.kind.as_str()))
            .unwrap_or(match report_step.status.as_str() {
                "waiting" | "blocked" => "paused",
                "completed" => "ready",
                other => other,
            });
        let report_key = rep_id
            .map(|id| format!("rep:{id}"))
            .unwrap_or_else(|| format!("rep-step:{}", report_step.id));
        let missing_exact_report =
            matched_report.is_none() && rep_id.is_some() && sem_kind != "alert";
        let lane_key = resolve_report_lane_key(report_step, matched_report);
        keys_with_reports.insert(lane_key.clone());
        if let Some(rid) = rep_id {
            report_lane_by_id
                .entry(rid)
                .or_insert_with(|| lane_key.clone());
        }
        resolved_reports.push((
            r_idx,
            orig_idx,
            lane_key,
            LaneReportItem {
                step: report_step,
                report: matched_report,
                task: matched_task,
                sem_kind,
                report_key,
                missing_exact_report,
            },
        ));
    }
    resolved_reports.sort_by_key(|(_, orig_idx, _, item)| {
        let ts = item
            .report
            .map(|r| r.created_at)
            .or(item.step.timestamp_ms)
            .unwrap_or(i64::MAX);
        (ts, *orig_idx)
    });

    // Resolve Router clarify/broadcast directives onto their owning Executor lane.
    let mut resolved_directives: Vec<(usize, String, &'a WorkflowStepRow)> =
        Vec::with_capacity(directive_entries.len());
    for &(orig_idx, d_step) in directive_entries {
        let lane_key = d_step
            .parent_executor_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|c| {
                exec_by_id
                    .get(c)
                    .copied()
                    .map(|es| canonical_exec_key(es).to_owned())
            })
            .or_else(|| {
                d_step
                    .linked_report_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|rid| report_lane_by_id.get(rid).cloned())
            })
            .or_else(|| {
                [
                    d_step.secondary_ref.as_deref(),
                    d_step.target_ref.as_deref(),
                ]
                .into_iter()
                .flatten()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .find_map(|c| {
                    exec_by_id
                        .get(c)
                        .copied()
                        .map(|es| canonical_exec_key(es).to_owned())
                })
            })
            .or_else(|| {
                d_step
                    .parent_executor_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });
        if let Some(lk) = lane_key {
            keys_with_reports.insert(lk.clone());
            resolved_directives.push((orig_idx, lk, d_step));
        }
    }

    // Seed unique Executor lanes in first-appearance order across Execute steps
    // (retaining zero-report Executors when active/queued/paused/blocked/failed/unconfirmed).
    let mut lanes: Vec<ResultExecutorLane<'a>> = Vec::new();
    for step in &run.steps {
        if step.stage != StepStage::Execute {
            continue;
        }
        let key = canonical_exec_key(step).to_owned();
        let eff = effective_execute_status(app, detail, run, step);
        let keep_zero_report = matches!(
            eff,
            "running"
                | "queued"
                | "paused"
                | "waiting"
                | "failed"
                | "blocked"
                | "cancelled"
                | "unknown"
                | "unconfirmed"
                | "review"
                | "ended_no_delivery"
                | "pending"
                | "claimed"
                | "dispatched"
                | "in_progress"
                | "active"
                | "alert"
        );
        if !keys_with_reports.contains(&key) && !keep_zero_report {
            continue;
        }
        if let Some(existing) = lanes.iter_mut().find(|l| l.key == key) {
            existing.exec_step = Some(step);
        } else {
            lanes.push(ResultExecutorLane {
                key,
                exec_step: Some(step),
                entries: Vec::new(),
            });
        }
    }

    // Attach all reports + paired legacy_progress updates into their unique Executor lane.
    for (r_idx, rep_orig_idx, lane_key, item) in resolved_reports {
        let lane_idx = if let Some(idx) = lanes.iter().position(|l| l.key == lane_key) {
            idx
        } else {
            let idx = lanes.len();
            let exec_step = exec_by_id.get(lane_key.as_str()).copied();
            lanes.push(ResultExecutorLane {
                key: lane_key,
                exec_step,
                entries: Vec::new(),
            });
            idx
        };
        let rep_ts = item.report.map(|r| r.created_at).or(item.step.timestamp_ms);
        lanes[lane_idx].entries.push(TimedLaneEntry {
            timestamp_ms: rep_ts,
            orig_idx: rep_orig_idx,
            entry: LaneEntry::Report(item),
        });
        if let Some(paired) = paired_legacy_updates.get(r_idx) {
            for &(u_orig_idx, u_step) in paired {
                lanes[lane_idx].entries.push(TimedLaneEntry {
                    timestamp_ms: u_step.timestamp_ms,
                    orig_idx: u_orig_idx,
                    entry: LaneEntry::LegacyUpdate(u_step),
                });
            }
        }
    }
    for (d_orig_idx, lane_key, d_step) in resolved_directives {
        let lane_idx = if let Some(idx) = lanes.iter().position(|l| l.key == lane_key) {
            idx
        } else {
            let idx = lanes.len();
            let exec_step = exec_by_id.get(lane_key.as_str()).copied();
            lanes.push(ResultExecutorLane {
                key: lane_key,
                exec_step,
                entries: Vec::new(),
            });
            idx
        };
        lanes[lane_idx].entries.push(TimedLaneEntry {
            timestamp_ms: d_step.timestamp_ms,
            orig_idx: d_orig_idx,
            entry: LaneEntry::RouterDirective(d_step),
        });
    }

    if lanes.is_empty() {
        return false;
    }

    // M3: strictly sort every Executor lane's merged entries chronologically by
    // `(timestamp_ms, original_step_idx)` so linked legacy updates never invert order.
    for lane in &mut lanes {
        lane.entries
            .sort_by_key(|e| (e.timestamp_ms.unwrap_or(i64::MAX), e.orig_idx));
    }

    let rail_style = theme.styles.card_rail();
    for lane in lanes {
        let exec_step = lane.exec_step;
        let is_helper_lane = exec_step.is_some_and(|s| s.target_kind == "helper")
            || lane.entries.iter().any(|e| match &e.entry {
                LaneEntry::Report(i) => i.step.target_kind == "helper",
                LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => false,
            });
        let raw_exec_name = lane
            .entries
            .iter()
            .find_map(|e| match &e.entry {
                LaneEntry::Report(i) => i
                    .step
                    .executor_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
            })
            .or_else(|| {
                exec_step.and_then(|s| {
                    s.executor_name
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
            })
            .or_else(|| {
                lane.entries.iter().find_map(|e| match &e.entry {
                    LaneEntry::Report(i) => i
                        .task
                        .and_then(|t| t.worker_profile.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty()),
                    LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
                })
            })
            .or_else(|| {
                is_helper_lane
                    .then(|| {
                        exec_step.and_then(|s| {
                            s.secondary_ref
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                        })
                    })
                    .flatten()
            })
            .unwrap_or(if is_helper_lane { "Helper" } else { "Worker" });
        let exec_label = lane
            .entries
            .iter()
            .find_map(|e| match &e.entry {
                LaneEntry::Report(i) => i
                    .step
                    .executor_label
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
            })
            .or_else(|| {
                exec_step.and_then(|s| {
                    s.executor_label
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
            })
            .or_else(|| {
                lane.entries.iter().find_map(|e| match &e.entry {
                    LaneEntry::Report(i) => i
                        .task
                        .and_then(|t| t.worker_label.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty()),
                    LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
                })
            });
        let exec_role = lane
            .entries
            .iter()
            .find_map(|e| match &e.entry {
                LaneEntry::Report(i) => i
                    .step
                    .executor_role
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
            })
            .or_else(|| {
                exec_step.and_then(|s| {
                    s.executor_role
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
            })
            .or_else(|| {
                lane.entries.iter().find_map(|e| match &e.entry {
                    LaneEntry::Report(i) => i
                        .task
                        .and_then(|t| t.worker_role.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty()),
                    LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
                })
            });
        let exec_name = resolve_worker_display_identity(
            exec_label,
            exec_role,
            Some(raw_exec_name),
            &app.snapshot.router_status.agent_names,
            if is_helper_lane { "Helper" } else { "Worker" },
        );
        let exec_name_style = worker_role_identity_style(exec_role, exec_label, theme);

        let short_tag = lane
            .entries
            .iter()
            .find_map(|e| match &e.entry {
                LaneEntry::Report(i) => i
                    .step
                    .executor_short_id
                    .as_deref()
                    .map(|s| s.trim().trim_start_matches('#'))
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
            })
            .or_else(|| {
                exec_step.and_then(|s| {
                    s.executor_short_id
                        .as_deref()
                        .map(|s| s.trim().trim_start_matches('#'))
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
            })
            .unwrap_or_else(|| short_id(&lane.key));

        let task_title = lane
            .entries
            .iter()
            .find_map(|e| match &e.entry {
                LaneEntry::Report(i) => i
                    .step
                    .task_title
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
            })
            .or_else(|| {
                exec_step.and_then(|s| {
                    s.task_title
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
            })
            .or_else(|| {
                lane.entries.iter().find_map(|e| match &e.entry {
                    LaneEntry::Report(i) => {
                        i.task.map(|t| t.title.trim()).filter(|s| !s.is_empty())
                    }
                    LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
                })
            });

        let lane_status = if let Some(es) = exec_step {
            effective_execute_status(app, detail, run, es)
        } else if lane.entries.iter().any(
            |e| matches!(&e.entry, LaneEntry::Report(i) if i.task.is_some_and(|t| t.status == "done")),
        ) {
            "done"
        } else {
            lane.entries
                .iter()
                .rev()
                .find_map(|e| match &e.entry {
                    LaneEntry::Report(i) => Some(if is_resolved_paused_report(i.step) {
                        "done"
                    } else if i.sem_kind == "waiting_peer" {
                        if i.step.resolved {
                            "done"
                        } else {
                            "waiting_peer"
                        }
                    } else {
                        i.sem_kind
                    }),
                    LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => None,
                })
                .unwrap_or("progress")
        };
        let lane_only_waiting_peer = exec_step
            .is_some_and(|es| is_execute_waiting_peer_step(app, detail, run, es))
            || (!lane.entries.is_empty()
                && lane.entries.iter().any(
                    |e| matches!(&e.entry, LaneEntry::Report(i) if i.sem_kind == "waiting_peer"),
                )
                && lane.entries.iter().all(|e| match &e.entry {
                    LaneEntry::Report(i) => {
                        i.sem_kind == "waiting_peer"
                            || i.sem_kind == "progress"
                            || i.step.resolved
                            || i.report.is_some_and(|r| r.accepted)
                    }
                    LaneEntry::LegacyUpdate(_) | LaneEntry::RouterDirective(_) => true,
                }));
        let lane_status_display = if lane_only_waiting_peer
            && matches!(lane_status, "paused" | "waiting" | "waiting_peer")
        {
            "waiting"
        } else {
            lane_status
        };
        let (lane_glyph, lane_status_style) = if lane_status == "unconfirmed" {
            ("!", theme.styles.warning())
        } else if lane_only_waiting_peer && lane_status_display == "waiting" {
            ("⏳", theme.styles.meta())
        } else {
            status_glyph_and_style(lane_status, lane_status == "blocked", theme)
        };
        let show_short_tag = !exec_name.contains(&format!("#{short_tag}"));

        // Track any approvable review tasks in this lane even when collapsed so
        // build_results_doc never renders a duplicate fallback card at the bottom.
        let mut lane_has_approvable_review = false;
        for timed in &lane.entries {
            if let LaneEntry::Report(i) = &timed.entry
                && i.task.is_some_and(|t| t.status == "review")
                && i.report.is_some_and(|r| r.approvable)
            {
                lane_has_approvable_review = true;
                if let Some(t) = i.task {
                    rendered_report_task_ids.insert(t.id.clone());
                }
            }
        }

        // Zero-report active/queued/blocked/failed Executor: clean static 1-line status row.
        if lane.entries.is_empty() {
            let mut hdr_spans = vec![
                Span::styled(format!("{lane_glyph} "), lane_status_style),
                Span::styled(exec_name, exec_name_style),
            ];
            if show_short_tag {
                hdr_spans.push(Span::styled(format!(" #{short_tag}"), theme.styles.meta()));
            }
            if let Some(title) = task_title {
                let used: usize = hdr_spans.iter().map(|s| wrap::width(&s.content)).sum();
                let reserve = used + 3 + wrap::width(lane_status) + 4;
                let title_clip = single_line_preview(title, width.saturating_sub(reserve).max(10));
                hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
                hdr_spans.push(Span::styled(title_clip, theme.styles.text()));
            }
            hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
            hdr_spans.push(Span::styled(lane_status.to_owned(), lane_status_style));
            doc.push_chrome(Line::from(rails::clip(hdr_spans, width)));
            doc.ensure_single_blank();
            continue;
        }

        let total_entries = lane.entries.len();
        let all_alerts = lane
            .entries
            .iter()
            .all(|e| matches!(&e.entry, LaneEntry::Report(i) if is_alert_step(i.step)));
        let count_label = if all_alerts {
            if total_entries == 1 {
                "1 alert".to_owned()
            } else {
                format!("{total_entries} alerts")
            }
        } else if total_entries == 1 {
            "1 update".to_owned()
        } else {
            format!("{total_entries} updates")
        };
        let latest_hhmm = lane
            .entries
            .iter()
            .filter_map(|e| e.timestamp_ms)
            .max()
            .or_else(|| exec_step.and_then(|s| s.timestamp_ms))
            .map(|ts| format_time_hhmm(ts, tz));

        let lane_needs_attention = !lane_only_waiting_peer
            && matches!(
                lane_status,
                "running"
                    | "queued"
                    | "paused"
                    | "waiting"
                    | "failed"
                    | "blocked"
                    | "unknown"
                    | "unconfirmed"
                    | "review"
                    | "ended_no_delivery"
                    | "alert"
            );
        let lane_default_open = lane_has_approvable_review
            || run_needs_attention
            || lane_needs_attention
            || is_latest_run;
        let lane_toggle_key = format!("exec:{run_key}:{}", lane.key);
        doc.fold_defaults
            .insert(lane_toggle_key.clone(), lane_default_open);
        let lane_expanded = app.is_executor_lane_expanded(&lane_toggle_key, lane_default_open);

        // L0 first-class collapsible Executor header:
        //   ▾ sa-worker #e8bff0 · 账本备份与恢复 · paused · 4 updates
        //   ▸ sa-worker #e8bff0 · 账本备份与恢复 · paused · 4 updates · 20:33
        let hdr_row = doc.lines.len();
        let mut hdr_spans = vec![
            Span::styled(
                if lane_expanded { "▾ " } else { "▸ " },
                theme.styles.accent(),
            ),
            Span::styled(exec_name, exec_name_style),
        ];
        if show_short_tag {
            hdr_spans.push(Span::styled(format!(" #{short_tag}"), theme.styles.meta()));
        }
        if let Some(title) = task_title {
            let tail_w = 3
                + wrap::width(lane_status_display)
                + 3
                + wrap::width(&count_label)
                + if !lane_expanded && latest_hhmm.is_some() {
                    8
                } else {
                    0
                };
            let used: usize = hdr_spans.iter().map(|s| wrap::width(&s.content)).sum();
            let title_budget = width.saturating_sub(used + 3 + tail_w).max(10);
            let title_clip = single_line_preview(title, title_budget);
            hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
            hdr_spans.push(Span::styled(title_clip, theme.styles.text()));
        }
        hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
        hdr_spans.push(Span::styled(
            lane_status_display.to_owned(),
            lane_status_style,
        ));
        hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
        hdr_spans.push(Span::styled(count_label, theme.styles.meta()));
        if !lane_expanded && let Some(hhmm) = latest_hhmm {
            hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
            hdr_spans.push(Span::styled(hhmm, theme.styles.faint()));
        }
        doc.push_chrome(Line::from(rails::clip(hdr_spans, width)));
        doc.push_inline_action(
            hdr_row,
            0,
            width,
            DetailActionKind::ToggleExecutorLane(lane_toggle_key),
        );

        if !lane_expanded {
            doc.ensure_single_blank();
            continue;
        }

        // Render L1 child rows (0 blank lines between sibling rows inside the group).
        for timed in lane.entries {
            match timed.entry {
                LaneEntry::LegacyUpdate(u_step) => {
                    let raw = u_step
                        .detail_text
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or(&u_step.summary);
                    let cleaned = strip_delegation_xml(raw);
                    let display = if cleaned.trim().is_empty() {
                        raw
                    } else {
                        cleaned.as_str()
                    };
                    if display.trim().is_empty() {
                        continue;
                    }
                    let key = u_step
                        .target_ref
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|id| format!("legacy:{id}"))
                        .unwrap_or_else(|| format!("legacy:{run_key}:{}", u_step.id));
                    doc.fold_defaults.insert(key.clone(), false);
                    let u_expanded = app.is_report_item_expanded(&key, false);
                    let hhmm = u_step
                        .timestamp_ms
                        .map(|ts| format_time_hhmm(ts, tz))
                        .unwrap_or_else(|| "     ".to_owned());
                    let label = "Router · update";
                    let label_pad = if width >= 72 {
                        18usize.saturating_sub(wrap::width(label)).max(2)
                    } else {
                        2
                    };
                    let row_idx = doc.lines.len();
                    let mut spans = vec![
                        rails::chrome_span(Span::styled("  │ ", rail_style)),
                        Span::styled(if u_expanded { "▾ " } else { "▸ " }, theme.styles.accent()),
                        Span::styled(format!("{hhmm}  "), theme.styles.faint()),
                        Span::styled(label, theme.styles.meta()),
                    ];
                    if !u_expanded {
                        let prefix_w = 6 + wrap::width(&hhmm) + 2 + wrap::width(label) + label_pad;
                        let preview_budget = width.saturating_sub(prefix_w).max(8);
                        let preview = single_line_preview(
                            &clean_inline_markdown_preview(display),
                            preview_budget,
                        );
                        if !preview.is_empty() {
                            spans.push(Span::raw(" ".repeat(label_pad)));
                            spans.push(Span::styled(preview, theme.styles.dim()));
                        }
                    }
                    doc.push_line(Line::from(rails::clip(spans, width)));
                    doc.push_inline_action(
                        row_idx,
                        0,
                        width,
                        DetailActionKind::ToggleReportProgress(key),
                    );
                    if u_expanded {
                        let inner_w = width.saturating_sub(8).max(8);
                        let mut subdoc = RenderedDoc::default();
                        append_compact_markdown_to_doc(
                            &mut subdoc,
                            display,
                            inner_w,
                            0,
                            theme.styles.dim(),
                            theme,
                        );
                        if !subdoc.lines.is_empty() {
                            splice_nested_card_subdoc(
                                doc, subdoc, "  │   ", rail_style, "▎ ", rail_style,
                            );
                        }
                    }
                }
                LaneEntry::RouterDirective(d_step) => {
                    let raw = d_step
                        .detail_text
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or(&d_step.summary);
                    let cleaned = strip_delegation_xml(raw);
                    let display = if cleaned.trim().is_empty() {
                        raw
                    } else {
                        cleaned.as_str()
                    };
                    let key = format!("dir:{run_key}:{}", d_step.id);
                    doc.fold_defaults.insert(key.clone(), false);
                    let d_expanded = app.is_report_item_expanded(&key, false);
                    let hhmm = d_step
                        .timestamp_ms
                        .map(|ts| format_time_hhmm(ts, tz))
                        .unwrap_or_else(|| "     ".to_owned());
                    let rel_label = format_peer_relation_label(d_step);
                    let rel_style = if d_step.status == "failed" {
                        theme.styles.failure().add_modifier(Modifier::BOLD)
                    } else {
                        theme.styles.accent()
                    };
                    let row_idx = doc.lines.len();
                    let mut spans = vec![
                        rails::chrome_span(Span::styled("  │ ", rail_style)),
                        Span::styled(if d_expanded { "▾ " } else { "▸ " }, theme.styles.accent()),
                        Span::styled(format!("{hhmm}  "), theme.styles.faint()),
                        Span::styled(rel_label.clone(), rel_style),
                    ];
                    if !d_expanded && !display.trim().is_empty() {
                        let prefix_w = 6 + wrap::width(&hhmm) + 2 + wrap::width(&rel_label) + 3;
                        let preview_budget = width.saturating_sub(prefix_w).max(8);
                        let preview = single_line_preview(
                            &clean_inline_markdown_preview(display),
                            preview_budget,
                        );
                        if !preview.is_empty() {
                            spans.push(Span::styled(" · ", theme.styles.faint()));
                            spans.push(Span::styled(preview, theme.styles.dim()));
                        }
                    }
                    doc.push_line(Line::from(rails::clip(spans, width)));
                    doc.push_inline_action(
                        row_idx,
                        0,
                        width,
                        DetailActionKind::ToggleReportProgress(key),
                    );
                    if d_expanded && !display.trim().is_empty() {
                        let inner_w = width.saturating_sub(8).max(8);
                        let mut subdoc = RenderedDoc::default();
                        append_compact_markdown_to_doc(
                            &mut subdoc,
                            display,
                            inner_w,
                            0,
                            theme.styles.text(),
                            theme,
                        );
                        if !subdoc.lines.is_empty() {
                            splice_nested_card_subdoc(
                                doc,
                                subdoc,
                                "  │   ",
                                rail_style,
                                "▎ ",
                                theme.styles.accent(),
                            );
                        }
                    }
                }
                LaneEntry::Report(item) => {
                    let hhmm = item
                        .report
                        .map(|r| r.created_at)
                        .or(item.step.timestamp_ms)
                        .map(|ts| format_time_hhmm(ts, tz))
                        .unwrap_or_else(|| "     ".to_owned());
                    let to_label = item
                        .step
                        .to_label
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let is_waiting_peer = item.sem_kind == "waiting_peer";
                    let is_resolved_paused = is_resolved_paused_report(item.step);
                    let kind_target = if is_waiting_peer {
                        if item.step.resolved {
                            "✓ waiting peer".to_owned()
                        } else {
                            "⏳ waiting peer".to_owned()
                        }
                    } else if is_resolved_paused {
                        match to_label {
                            Some(to) => format!("✓ ↗ to {to} (paused → resolved)"),
                            None => "✓ paused → resolved".to_owned(),
                        }
                    } else if item.sem_kind == "paused" {
                        match to_label {
                            Some(to) => format!("⏸ ↗ to {to} (paused)"),
                            None => "⏸ paused".to_owned(),
                        }
                    } else {
                        match to_label {
                            Some(to) => format!("↗ to {to} ({})", item.sem_kind),
                            None => item.sem_kind.to_owned(),
                        }
                    };
                    let can_review_report = item.task.is_some_and(|t| t.status == "review")
                        && item.report.is_some_and(|r| r.approvable);
                    let is_accepted = item.report.is_some_and(|r| r.accepted);
                    let is_historical = item.sem_kind == "ready"
                        && !can_review_report
                        && !is_accepted
                        && item
                            .report
                            .is_some_and(|r| !r.accepted && (!r.current || !r.approvable));

                    let kind_style = if is_waiting_peer {
                        if item.step.resolved {
                            theme.styles.faint()
                        } else {
                            theme.styles.meta()
                        }
                    } else if is_resolved_paused {
                        theme.styles.dim()
                    } else {
                        match item.sem_kind {
                            "progress" => theme.styles.dim(),
                            "paused" => theme.styles.warning().add_modifier(Modifier::BOLD),
                            "ready" => {
                                if is_accepted {
                                    theme.styles.success().add_modifier(Modifier::BOLD)
                                } else if can_review_report {
                                    theme.styles.warning().add_modifier(Modifier::BOLD)
                                } else {
                                    theme.styles.dim()
                                }
                            }
                            "failed" | "alert" => {
                                theme.styles.failure().add_modifier(Modifier::BOLD)
                            }
                            _ => status_glyph_and_style(item.sem_kind, false, theme).1,
                        }
                    };

                    let alert_step = is_alert_step(item.step);
                    let alert_fallback_summary;
                    let summary_raw: &str = if alert_step {
                        let s = item.step.summary.trim();
                        if !s.is_empty() && !s.starts_with('{') {
                            s
                        } else {
                            alert_fallback_summary = extract_alert_human_summary(item.step);
                            alert_fallback_summary.as_str()
                        }
                    } else {
                        item.report
                            .map(|r| r.summary.as_str())
                            .filter(|s| !s.trim().is_empty())
                            .or_else(|| {
                                item.step
                                    .detail_text
                                    .as_deref()
                                    .filter(|s| !s.trim().is_empty())
                            })
                            .unwrap_or(&item.step.summary)
                    };

                    let suffix_tag: Option<(&str, Style)> = if is_accepted {
                        Some((" (accepted ✓)", theme.styles.success()))
                    } else if item.missing_exact_report {
                        Some((" (record unavailable)", theme.styles.meta()))
                    } else if is_historical {
                        Some((" (historical)", theme.styles.meta()))
                    } else {
                        None
                    };

                    doc.fold_defaults
                        .insert(item.report_key.clone(), can_review_report);
                    let item_expanded =
                        app.is_report_item_expanded(&item.report_key, can_review_report);

                    let row_idx = doc.lines.len();
                    let mut row_spans = vec![
                        rails::chrome_span(Span::styled("  │ ", rail_style)),
                        Span::styled(
                            if item_expanded { "▾ " } else { "▸ " },
                            theme.styles.accent(),
                        ),
                        Span::styled(format!("{hhmm}  "), theme.styles.faint()),
                        Span::styled(kind_target.clone(), kind_style),
                    ];
                    if item_expanded {
                        // Expanded header carries metadata ONLY — zero duplicate preview text!
                        if let Some((tag, tstyle)) = suffix_tag {
                            row_spans.push(Span::styled(tag, tstyle));
                        }
                    } else {
                        let cleaned_inline = clean_inline_markdown_preview(summary_raw);
                        let suffix_w = suffix_tag.map(|(s, _)| wrap::width(s)).unwrap_or(0);
                        let kt_w = wrap::width(&kind_target);
                        let pad_w = if width >= 72 {
                            18usize.saturating_sub(kt_w).max(2)
                        } else {
                            2
                        };
                        let prefix_w = 6 + wrap::width(&hhmm) + 2 + kt_w + pad_w;
                        let sum_budget = width.saturating_sub(prefix_w + suffix_w).max(8);
                        let sum_preview = single_line_preview(&cleaned_inline, sum_budget);
                        let summary_style = if item.sem_kind == "progress"
                            || is_historical
                            || is_resolved_paused
                            || is_waiting_peer
                        {
                            theme.styles.dim()
                        } else {
                            theme.styles.text()
                        };
                        row_spans.push(Span::raw(" ".repeat(pad_w)));
                        row_spans.push(Span::styled(sum_preview, summary_style));
                        if let Some((tag, tstyle)) = suffix_tag {
                            row_spans.push(Span::styled(tag, tstyle));
                        }
                    }
                    doc.push_line(Line::from(rails::clip(row_spans, width)));

                    let toggle_action = if item.sem_kind == "ready" {
                        DetailActionKind::ToggleFullReport(item.report_key.clone())
                    } else {
                        DetailActionKind::ToggleReportProgress(item.report_key.clone())
                    };
                    doc.push_inline_action(row_idx, 0, width, toggle_action);

                    if !item_expanded {
                        continue;
                    }

                    let inner_w = width.saturating_sub(8).max(1);
                    let btn_inner_w = width.saturating_sub(8);
                    let mut subdoc = RenderedDoc::default();
                    let card_rail_style =
                        if alert_step || matches!(item.sem_kind, "failed" | "blocked") {
                            theme.styles.failure().add_modifier(Modifier::BOLD)
                        } else if is_accepted {
                            theme.styles.success()
                        } else if can_review_report
                            || (item.sem_kind == "paused" && !is_resolved_paused)
                        {
                            theme.styles.warning()
                        } else {
                            rail_style
                        };

                    if alert_step {
                        build_alert_subdoc_inner(&mut subdoc, item.step, inner_w, app, true);
                    } else {
                        if !summary_raw.trim().is_empty() {
                            append_compact_markdown_to_doc(
                                &mut subdoc,
                                summary_raw,
                                inner_w,
                                0,
                                theme.styles.text(),
                                theme,
                            );
                        }
                        if let Some(rep) = item.report {
                            if let Some(wf) =
                                rep.waiting_for.as_deref().filter(|s| !s.trim().is_empty())
                            {
                                append_compact_card_field(
                                    &mut subdoc,
                                    "Waiting for",
                                    theme.styles.warning().add_modifier(Modifier::BOLD),
                                    wf,
                                    theme.styles.text(),
                                    inner_w,
                                );
                            }
                            let ev = format_evidence_compact(&rep.evidence);
                            if !ev.is_empty() {
                                append_compact_card_field(
                                    &mut subdoc,
                                    "Evidence",
                                    theme.styles.meta().add_modifier(Modifier::BOLD),
                                    &ev,
                                    theme.styles.dim(),
                                    inner_w,
                                );
                            }
                            if let Some(next) =
                                rep.next_step.as_deref().filter(|s| !s.trim().is_empty())
                            {
                                append_compact_card_field(
                                    &mut subdoc,
                                    "Next step",
                                    theme.styles.meta().add_modifier(Modifier::BOLD),
                                    next,
                                    theme.styles.text(),
                                    inner_w,
                                );
                            }
                        }
                        if can_review_report && let Some(t) = item.task {
                            let acc = task_acceptance_items(t, dossier);
                            if !acc.is_empty() {
                                subdoc.push_chrome(Line::from(Span::styled(
                                    "Acceptance",
                                    theme.styles.meta().add_modifier(Modifier::BOLD),
                                )));
                                for a in acc {
                                    let clean = single_line_preview(&a, inner_w.saturating_sub(2));
                                    subdoc.push_line(Line::from(vec![
                                        Span::styled("· ", theme.styles.accent()),
                                        Span::styled(clean, theme.styles.dim()),
                                    ]));
                                }
                            }
                            if !app.readonly_board {
                                let mut btns: Vec<(&str, Style, DetailActionKind)> = Vec::new();
                                if let Some(rep) = item.report.filter(|r| r.approvable) {
                                    btns.push((
                                        "[✓ Approve]",
                                        theme.styles.success().add_modifier(Modifier::BOLD),
                                        DetailActionKind::ApproveTask {
                                            task_id: t.id.clone(),
                                            expected_revision: t.revision,
                                            report_id: Some(rep.id.clone()),
                                        },
                                    ));
                                }
                                btns.push((
                                    "[↺ Rework]",
                                    theme.styles.warning(),
                                    DetailActionKind::ReworkTask {
                                        task_id: t.id.clone(),
                                    },
                                ));
                                btns.push((
                                    "[✕ Cancel]",
                                    theme.styles.dim(),
                                    DetailActionKind::CancelTask {
                                        task_id: t.id.clone(),
                                        expected_revision: t.revision,
                                    },
                                ));
                                append_wrapped_action_buttons(
                                    &mut subdoc,
                                    btns,
                                    btn_inner_w,
                                    theme,
                                );
                            }
                        }
                    }

                    if !subdoc.lines.is_empty() {
                        splice_nested_card_subdoc(
                            doc,
                            subdoc,
                            "  │   ",
                            rail_style,
                            "▎ ",
                            card_rail_style,
                        );
                    }
                }
            }
        }
        doc.ensure_single_blank();
    }
    true
}

/// Extracts a concise human-readable alert summary from `step` without ever
/// dumping raw JSON into a single-line preview.
fn extract_alert_human_summary(step: &WorkflowStepRow) -> String {
    if let Some(raw) = step.detail_text.as_deref().map(str::trim)
        && let Ok(val) = serde_json::from_str::<Value>(raw)
        && let Some(obj) = val.as_object()
    {
        let pick = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        if let Some(reason) = pick("reason")
            .or_else(|| pick("error"))
            .or_else(|| pick("notice"))
        {
            return reason.to_owned();
        }
        if let Some(outcome) = pick("outcome") {
            return format!("Worker turn ended ({outcome}) without report");
        }
    }
    let s = step.summary.trim();
    if !s.is_empty() && !s.starts_with('{') {
        s.to_owned()
    } else {
        "Worker turn alert".to_owned()
    }
}

#[allow(clippy::too_many_arguments)]
fn append_worker_report_result_card(
    doc: &mut RenderedDoc,
    task: Option<&TaskFlowRow>,
    report: Option<&ReportRow>,
    step: Option<&WorkflowStepRow>,
    dossier: Option<&TaskDossier>,
    report_key: &str,
    width: usize,
    tz: &TimeZone,
    app: &UiApp,
) {
    let theme = &app.theme;
    let missing_exact_report = report.is_none()
        && step
            .and_then(|s| s.target_ref.as_deref())
            .is_some_and(|s| !s.trim().is_empty());
    let kind = report
        .map(|r| r.kind.as_str())
        .or_else(|| step.map(|s| s.status.as_str()))
        .unwrap_or("ready");
    let is_accepted = report.is_some_and(|r| r.accepted);
    let can_review_report =
        task.is_some_and(|t| t.status == "review") && report.is_some_and(|r| r.approvable);
    let is_historical = report.is_some_and(|r| !r.accepted && (!r.current || !r.approvable));
    let (glyph, rail_style) = if is_accepted {
        ("✓", theme.styles.success())
    } else if kind == "blocked" {
        ("!", theme.styles.failure().add_modifier(Modifier::BOLD))
    } else if missing_exact_report || is_historical || kind == "progress" {
        ("·", theme.styles.dim())
    } else {
        ("◆", theme.styles.warning())
    };

    let hdr_label = if missing_exact_report {
        let step_title = step
            .map(|s| s.title.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or("Report");
        format!("{glyph} {step_title}")
    } else {
        format!("{glyph} Report {kind}")
    };
    doc.fold_defaults
        .insert(report_key.to_owned(), can_review_report);
    let expanded = app.is_report_item_expanded(report_key, can_review_report);
    let hdr_row = doc.lines.len();
    let mut hdr_spans = vec![
        Span::raw(" "),
        Span::styled(if expanded { "▾ " } else { "▸ " }, theme.styles.accent()),
        Span::styled(hdr_label, rail_style.add_modifier(Modifier::BOLD)),
    ];
    if let Some(t) = task {
        hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
        hdr_spans.push(Span::styled(
            format!("#{} ", short_id(&t.id)),
            theme.styles.meta(),
        ));
        hdr_spans.push(Span::styled(
            single_line_preview(&t.title, width.saturating_sub(36)),
            theme.styles.bold(),
        ));
    }
    if is_accepted {
        hdr_spans.push(Span::styled(" (accepted ✓)", theme.styles.success()));
    } else if missing_exact_report {
        hdr_spans.push(Span::styled(" (record unavailable)", theme.styles.meta()));
    } else if let Some(r) = report {
        if !r.current {
            hdr_spans.push(Span::styled(" (historical)", theme.styles.meta()));
        }
        hdr_spans.push(Span::styled(
            format!(" · {}", format_time_hhmm(r.created_at, tz)),
            theme.styles.meta(),
        ));
    }
    doc.push_line(rails::rail_row(rail_style, hdr_spans, width));
    doc.push_inline_action(
        hdr_row,
        0,
        width,
        DetailActionKind::ToggleFullReport(report_key.to_owned()),
    );
    if !expanded {
        return;
    }

    // Report summary body.
    let summary_text = report
        .map(|r| r.summary.as_str())
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            step.and_then(|s| s.detail_text.as_deref())
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| step.map(|s| s.summary.as_str()))
        .unwrap_or("");
    let inner_w = width.saturating_sub(2).max(1);
    let btn_inner_w = width.saturating_sub(2);
    let mut subdoc = RenderedDoc::default();
    if !summary_text.trim().is_empty() {
        append_compact_markdown_to_doc(
            &mut subdoc,
            summary_text,
            inner_w,
            0,
            theme.styles.text(),
            theme,
        );
    }

    if let Some(rep) = report {
        let ev = format_evidence_compact(&rep.evidence);
        if !ev.is_empty() {
            append_compact_card_field(
                &mut subdoc,
                "Evidence",
                theme.styles.meta().add_modifier(Modifier::BOLD),
                &ev,
                theme.styles.dim(),
                inner_w,
            );
        }
        if let Some(next) = rep.next_step.as_deref().filter(|s| !s.trim().is_empty()) {
            append_compact_card_field(
                &mut subdoc,
                "Next step",
                theme.styles.meta().add_modifier(Modifier::BOLD),
                next,
                theme.styles.text(),
                inner_w,
            );
        }
    }

    // CORE UX: Only when this exact Report is the current, revision-matched `ready`/`completed`
    // deliverable of a `review` task, display Acceptance checklist & review action buttons!
    if let Some(t) = task
        && can_review_report
    {
        let acc = task_acceptance_items(t, dossier);
        if !acc.is_empty() {
            subdoc.push_chrome(Line::from(Span::styled(
                "Acceptance",
                theme.styles.meta().add_modifier(Modifier::BOLD),
            )));
            for item in acc {
                let clean = single_line_preview(&item, inner_w.saturating_sub(2));
                subdoc.push_line(Line::from(vec![
                    Span::styled("· ", theme.styles.accent()),
                    Span::styled(clean, theme.styles.dim()),
                ]));
            }
        }
    }

    // Inline action bar: [✓ Approve] [↺ Rework] [✕ Cancel] (on review only; zero Full Report chrome).
    let mut btns: Vec<(&str, Style, DetailActionKind)> = Vec::new();
    if let Some(t) = task
        && can_review_report
        && !app.readonly_board
    {
        if let Some(rep) = report.filter(|r| r.approvable) {
            btns.push((
                "[✓ Approve]",
                theme.styles.success().add_modifier(Modifier::BOLD),
                DetailActionKind::ApproveTask {
                    task_id: t.id.clone(),
                    expected_revision: t.revision,
                    report_id: Some(rep.id.clone()),
                },
            ));
        }
        btns.push((
            "[↺ Rework]",
            theme.styles.warning(),
            DetailActionKind::ReworkTask {
                task_id: t.id.clone(),
            },
        ));
        btns.push((
            "[✕ Cancel]",
            theme.styles.dim(),
            DetailActionKind::CancelTask {
                task_id: t.id.clone(),
                expected_revision: t.revision,
            },
        ));
    }

    append_wrapped_action_buttons(&mut subdoc, btns, btn_inner_w, theme);
    if !subdoc.lines.is_empty() {
        splice_rail_subdoc(doc, subdoc, "▎ ", rail_style);
    }
}

fn append_run_result_meta_line(
    doc: &mut RenderedDoc,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    deliver_step: Option<&WorkflowStepRow>,
    width: usize,
    tz: &TimeZone,
    app: &UiApp,
) {
    let theme = &app.theme;
    let role = if run
        .steps
        .iter()
        .any(|s| s.stage == StepStage::Execute && s.target_kind == "worker")
        || deliver_step.is_some_and(|s| s.target_kind == "worker")
    {
        "Worker"
    } else if run
        .steps
        .iter()
        .any(|s| s.stage == StepStage::Execute && s.target_kind == "helper")
        || deliver_step.is_some_and(|s| s.target_kind == "helper")
    {
        "Helper"
    } else {
        "Router"
    };
    let ts = deliver_step
        .and_then(|s| s.timestamp_ms)
        .or(run.finished_at)
        .unwrap_or(run.started_at);
    let hhmm = format_time_hhmm(ts, tz);
    let dur_part = run
        .finished_at
        .and_then(|fin| fin.checked_sub(run.started_at))
        .filter(|&d| d > 0)
        .map(|d| format!(" · {}", format_duration_ms(d as u64)))
        .unwrap_or_default();
    let (eff_rollup, _) = effective_run_rollup(app, detail, run, false);
    let pure_cancelled =
        run.status == "cancelled" || (eff_rollup.cancelled > 0 && eff_rollup.done == 0);
    let lead_glyph = if pure_cancelled { "⊘" } else { "✓" };
    let rollup_part = if eff_rollup.cancelled > 0 {
        let summary = format_rollup_parts(&eff_rollup, 0).join(" · ");
        if summary.is_empty() {
            String::new()
        } else {
            format!(" · {summary}")
        }
    } else if pure_cancelled {
        " · cancelled".to_owned()
    } else {
        String::new()
    };
    let lead = format!(
        "  {lead_glyph} Run #{} · {role}{rollup_part} · {hhmm}{dur_part} · ",
        run.run_seq
    );
    let trace_lbl = "Trace ↗";
    let row = doc.lines.len();
    let col = wrap::width(&lead);
    let tw = wrap::width(trace_lbl);
    let mut spans = vec![
        Span::styled(lead, theme.styles.meta()),
        Span::styled(trace_lbl, theme.styles.accent()),
    ];
    let final_reply_step = deliver_step.filter(|s| is_public_replyable_final_deliver(run, s));
    let mut reply_action_cols: Option<(usize, usize, &WorkflowStepRow)> = None;
    if !app.readonly_board
        && let Some(fstep) = final_reply_step
    {
        let avail = width.saturating_sub(col + tw);
        let btn = if avail >= 11 {
            Some("[↩ Reply]")
        } else if avail >= 5 {
            Some("[↩]")
        } else {
            None
        };
        if let Some(btn) = btn {
            let c0 = col + tw + 2;
            let bw = wrap::width(btn);
            spans.push(Span::raw("  "));
            spans.push(Span::styled(btn, theme.styles.accent()));
            reply_action_cols = Some((c0, c0 + bw, fstep));
        }
    }
    doc.push_chrome(Line::from(rails::clip(spans, width)));
    if col + tw <= width {
        doc.push_inline_action(
            row,
            col,
            col + tw,
            DetailActionKind::JumpToRunTrace(run.run_seq),
        );
    }
    if let Some((c0, c1, fstep)) = reply_action_cols {
        let msg_id = fstep
            .target_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(fstep.id.as_str());
        let raw = fstep
            .detail_text
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&fstep.summary);
        doc.push_inline_action(
            row,
            c0,
            c1,
            DetailActionKind::StartReply {
                message_id: msg_id.to_owned(),
                thread_id: Some(detail.thread.id.clone()),
                label: "Router · Final".to_owned(),
                preview: single_line_preview(raw, 80),
            },
        );
    }
}

/// Builds the lower `PROCESS` (Runs) chronological workflow tree document
/// (`Run #1` oldest at top → `Run #N` newest at bottom) without duplicating final `Deliver` prose.
fn build_process_doc(
    doc: &mut RenderedDoc,
    nodes: &mut Vec<FlowNodeItem>,
    run_rows: &mut HashMap<usize, usize>,
    detail: &ThreadWorkflowDetail,
    width: usize,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let w = width.max(16);

    if detail.runs.is_empty() {
        doc.push_line(Line::from(Span::styled(
            "No runs recorded yet on this Thread.",
            theme.styles.dim(),
        )));
        return;
    }

    let total_runs = detail.runs.len();
    for (run_idx, run) in detail.runs.iter().enumerate() {
        let is_latest_run = run_idx + 1 == total_runs;
        let expanded = is_run_expanded(app, &detail.thread.id, run, total_runs);
        append_workflow_run(
            doc,
            nodes,
            run_rows,
            detail,
            run,
            expanded,
            is_latest_run,
            w,
            tz,
            app,
        );
        doc.push_blank();
    }
}

fn process_exec_group_key(run: &WorkflowRunRow, step: &WorkflowStepRow) -> String {
    format!("proc-exec:{}:{}", stable_run_key(run), step.id)
}

fn is_process_execute_default_open(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
    children: &[&WorkflowStepRow],
    is_latest_run: bool,
) -> bool {
    if !is_latest_run {
        return false;
    }
    if is_execute_waiting_peer_step(app, detail, run, step) {
        return false;
    }
    if is_step_running_now(app, detail, run, step)
        || is_execute_step_queued_in_context(app, detail, run, step)
    {
        return true;
    }
    let eff = effective_execute_status(app, detail, run, step);
    if matches!(
        eff,
        "running" | "queued" | "failed" | "blocked" | "alert" | "unknown" | "unconfirmed"
    ) {
        return true;
    }
    let has_unresolved_real_paused = children.iter().any(|c| {
        c.stage == StepStage::Report
            && !c.resolved
            && !is_waiting_peer_step(c)
            && (c.semantic_kind.as_deref() == Some("paused") || c.status == "paused")
    });
    let has_failed_blocked_alert_child = children.iter().any(|c| {
        c.stage == StepStage::Report
            && (is_alert_step(c)
                || matches!(
                    c.semantic_kind.as_deref(),
                    Some("failed" | "blocked" | "alert")
                )
                || matches!(c.status.as_str(), "failed" | "blocked"))
    });
    if has_unresolved_real_paused || has_failed_blocked_alert_child {
        return true;
    }
    if eff == "paused" {
        let has_only_waiting_peer_reports = !children.is_empty()
            && children
                .iter()
                .filter(|c| c.stage == StepStage::Report)
                .all(|c| {
                    is_waiting_peer_step(c)
                        || c.resolved
                        || matches!(c.semantic_kind.as_deref(), Some("progress" | "ready"))
                });
        return !has_only_waiting_peer_reports;
    }
    false
}

pub(crate) fn is_process_execute_group_expanded_in_run(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    let group_key = process_exec_group_key(run, step);
    if let Some(&ov) = app.process_exec_overrides.get(&group_key) {
        return ov;
    }
    if app.is_process_session_expanded(&step.id) {
        return true;
    }
    match app.process_fold_mode {
        ProcessFoldMode::Collapsed => false,
        ProcessFoldMode::ExpandedAll => true,
        ProcessFoldMode::SmartDefault => {
            let is_latest_run = detail.runs.last().is_some_and(|r| r.run_seq == run.run_seq);
            let children: Vec<&WorkflowStepRow> = run
                .steps
                .iter()
                .filter(|c| {
                    matches!(c.stage, StepStage::Report | StepStage::Peer)
                        && step_belongs_to_execute(c, step)
                })
                .collect();
            is_process_execute_default_open(app, detail, run, step, &children, is_latest_run)
        }
    }
}

pub(crate) fn is_process_effectively_all_collapsed(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
) -> bool {
    let total_runs = detail.runs.len();
    let mut saw_exec = false;
    for run in &detail.runs {
        if !is_run_expanded(app, &detail.thread.id, run, total_runs) {
            continue;
        }
        for step in &run.steps {
            if step.stage == StepStage::Execute {
                saw_exec = true;
                if is_process_execute_group_expanded_in_run(app, detail, run, step) {
                    return false;
                }
            }
        }
    }
    if saw_exec {
        true
    } else {
        app.process_fold_mode == ProcessFoldMode::Collapsed
    }
}

fn build_process_session_summary(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
    running: bool,
    queued: bool,
    expired: bool,
) -> String {
    if queued {
        return "◌ queued · waiting for worker turn".to_owned();
    }
    let mut parts: Vec<String> = Vec::new();
    let live_act = if running {
        step_live_activity(app, step)
    } else {
        None
    };
    if let Some(act) = live_act {
        parts.push(format!("{} {act}", app.spinner_glyph()));
    } else if running {
        parts.push(format!("{} running", app.spinner_glyph()));
    }
    let lookup_target = inline_inspect_session_target_for_run(app, detail, run, step);
    let transcript = lookup_target
        .as_ref()
        .and_then(|key| app.snapshot.session_transcripts.get(key));
    let tool_cnt = step_tool_count(app, step).or_else(|| {
        transcript.and_then(|tr| {
            i64::try_from(
                tr.items
                    .iter()
                    .filter(|it| matches!(it.kind, StreamItemKind::ToolCall { .. }))
                    .count(),
            )
            .ok()
        })
    });
    if let Some(c) = tool_cnt.filter(|&c| c > 0) {
        parts.push(if c == 1 {
            "1 tool".to_owned()
        } else {
            format!("{c} tools")
        });
    }
    if !running {
        if expired {
            parts.push("expired".to_owned());
        } else {
            let eff = effective_execute_status(app, detail, run, step);
            if !eff.is_empty() {
                parts.push(eff.to_owned());
            }
        }
    }
    if let Some(dur) = step.duration_ms.filter(|&d| d > 0) {
        parts.push(format_duration_ms(dur));
    }
    if let Some(u) = transcript.and_then(|t| t.usage_summary.as_ref()) {
        let in_toks = if u.total_input_tokens > 0 {
            u.total_input_tokens
        } else {
            u.input_tokens
        };
        let tilde = if u.complete { "" } else { "~" };
        parts.push(format!(
            "{tilde}in {} / out {}",
            format_tokens(in_toks),
            format_tokens(u.output_tokens)
        ));
        if let Some(pct) = u.cache_hit_pct {
            parts.push(format!("cache {pct:.1}%"));
        }
    }
    if parts.is_empty() {
        "transcript".to_owned()
    } else {
        parts.join(" · ")
    }
}

fn build_execute_direct_buttons(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    step: &WorkflowStepRow,
    expired: bool,
) -> Vec<(String, Style, Option<DetailActionKind>)> {
    let theme = &app.theme;
    let mut buttons: Vec<(String, Style, Option<DetailActionKind>)> = Vec::new();
    if step.target_kind == "worker"
        && is_worker_step_live(app, Some(detail), step)
        && let Some(aid) = step
            .secondary_ref
            .clone()
            .or_else(|| detail.thread.primary_worker_id.clone())
    {
        let dossier_assignment = detail
            .task_dossier
            .as_ref()
            .and_then(|dos| dos.assignment.as_ref())
            .filter(|w| w.id == aid);
        let profile = resolve_worker_display_identity(
            step.executor_label
                .as_deref()
                .or_else(|| dossier_assignment.and_then(|w| w.label.as_deref())),
            step.executor_role
                .as_deref()
                .or_else(|| dossier_assignment.and_then(|w| w.role.as_deref())),
            dossier_assignment
                .map(|w| w.worker_profile.as_str())
                .or(step.executor_name.as_deref()),
            &app.snapshot.router_status.agent_names,
            step.title.trim(),
        );
        let active = app.active_direct_agent.as_ref().is_some_and(|da| {
            da.target_kind == "worker"
                && da.target_id == aid
                && da.session_id.as_deref().is_none_or(|sid| {
                    let trimmed = sid.trim();
                    trimmed.is_empty() || step.target_ref.as_deref().map(str::trim) == Some(trimmed)
                })
        });
        buttons.push((
            if active { "[Direct ●]" } else { "[Direct]" }.to_owned(),
            if active {
                theme.styles.accent().add_modifier(Modifier::BOLD)
            } else {
                theme.styles.accent()
            },
            Some(DetailActionKind::ActivateDirectAgent {
                target_kind: "worker".to_owned(),
                target_id: aid,
                session_id: step.target_ref.clone(),
                label: profile,
            }),
        ));
    } else if step.target_kind == "helper"
        && !expired
        && let Some(sid) = step.target_ref.as_deref().filter(|s| !s.trim().is_empty())
    {
        let member = step
            .secondary_ref
            .clone()
            .or_else(|| {
                detail
                    .helpers
                    .iter()
                    .find(|h| h.session_id == sid)
                    .map(|h| h.member.clone())
            })
            .unwrap_or_else(|| short_id(sid));
        let active = app
            .active_direct_agent
            .as_ref()
            .is_some_and(|da| da.target_kind == "helper" && da.target_id == sid);
        buttons.push((
            if active { "[Direct ●]" } else { "[Direct]" }.to_owned(),
            if active {
                theme.styles.accent().add_modifier(Modifier::BOLD)
            } else {
                theme.styles.accent()
            },
            Some(DetailActionKind::ActivateDirectAgent {
                target_kind: "helper".to_owned(),
                target_id: sid.to_owned(),
                session_id: Some(sid.to_owned()),
                label: member,
            }),
        ));
    }
    buttons
}

fn is_run_attention_or_active(run: &WorkflowRunRow) -> bool {
    if run.rollup.running > 0
        || run.rollup.queued > 0
        || run.rollup.blocked > 0
        || run.rollup.paused > 0
        || run.rollup.ready > 0
        || run.rollup.unknown > 0
        || run.rollup.decision_needed
    {
        return true;
    }
    let legacy_cancelled_execs = run
        .steps
        .iter()
        .filter(|s| {
            s.stage == StepStage::Execute
                && s.status == "failed"
                && s.badge
                    .as_deref()
                    .is_some_and(|b| b.eq_ignore_ascii_case("cancelled"))
        })
        .count();
    let real_failed_rollup = run.rollup.failed.saturating_sub(legacy_cancelled_execs);
    if real_failed_rollup > 0 {
        return true;
    }
    let has_non_cancelled_attention_step = run.steps.iter().any(|s| {
        if s.stage == StepStage::Peer
            || is_waiting_peer_step(s)
            || (s.stage == StepStage::Execute && s.badge.as_deref() == Some("waiting_peer"))
            || (s.stage == StepStage::Report && matches!(s.status.as_str(), "running" | "active"))
            || (s.stage == StepStage::Execute
                && (s.status == "cancelled"
                    || s.badge
                        .as_deref()
                        .is_some_and(|b| b.eq_ignore_ascii_case("cancelled"))))
        {
            return false;
        }
        matches!(
            s.status.as_str(),
            "running" | "review" | "paused" | "blocked" | "failed" | "unknown" | "active"
        )
    });
    let legacy_cancelled_only = run.status == "failed"
        && legacy_cancelled_execs > 0
        && real_failed_rollup == 0
        && !has_non_cancelled_attention_step;
    (!legacy_cancelled_only
        && matches!(
            run.status.as_str(),
            "running"
                | "pending"
                | "queued"
                | "claimed"
                | "review"
                | "paused"
                | "blocked"
                | "failed"
                | "unknown"
                | "active"
        ))
        || has_non_cancelled_attention_step
}

pub fn is_run_expanded(
    app: &UiApp,
    thread_id: &str,
    run: &WorkflowRunRow,
    total_runs: usize,
) -> bool {
    if let Some(&ov) = app
        .run_collapse_overrides
        .get(&(thread_id.to_owned(), run.run_seq))
    {
        return ov;
    }
    if total_runs <= 3 {
        return true;
    }
    if is_run_attention_or_active(run) {
        return true;
    }
    run.run_seq > total_runs.saturating_sub(2)
}

#[allow(clippy::too_many_arguments)]
fn build_run_header_line(
    run: &WorkflowRunRow,
    run_status_label: &str,
    expanded: bool,
    r_glyph: &str,
    r_style: Style,
    hhmm: &str,
    dur_str: &str,
    width: usize,
    theme: &ThemeBundle,
) -> Line<'static> {
    let caret = if expanded { "▾ " } else { "▸ " };
    let mut spans = vec![
        Span::styled(caret, theme.styles.faint()),
        Span::styled("── ", theme.styles.card_rail()),
        Span::styled(format!("Run #{}", run.run_seq), theme.styles.bold()),
        Span::styled(" · ", theme.styles.faint()),
        Span::styled(format!("{r_glyph} {run_status_label}"), r_style),
        Span::styled(format!(" · {hhmm}{dur_str}"), theme.styles.meta()),
    ];
    if run.trigger_kind == "direct" {
        let is_helper = run.steps.iter().any(|s| s.target_kind == "helper")
            || run.trigger_label.to_ascii_lowercase().contains("helper");
        let direct_tag = if is_helper {
            "Direct → Helper"
        } else {
            "Direct → Worker"
        };
        spans.push(Span::styled(" · ", theme.styles.faint()));
        spans.push(Span::styled(direct_tag, theme.styles.accent()));
    }
    let mut used: usize = spans.iter().map(|s| wrap::width(&s.content)).sum();

    if !expanded {
        let summary_text = if run.steps.is_empty() {
            run.trigger_label.clone()
        } else {
            let chain_str = run
                .steps
                .iter()
                .map(pipeline_step_label)
                .collect::<Vec<_>>()
                .join(" → ");
            let step_count_str = if run.steps.len() == 1 {
                "1 step".to_owned()
            } else {
                format!("{} steps", run.steps.len())
            };
            if used + 3 + wrap::width(&chain_str) + 4 <= width {
                chain_str
            } else {
                step_count_str
            }
        };
        if !summary_text.is_empty() && used + 3 + 6 <= width {
            let max_sum = width.saturating_sub(used + 3 + 4);
            if max_sum >= 4 {
                let preview = single_line_preview(&summary_text, max_sum);
                if !preview.is_empty() {
                    spans.push(Span::styled(" · ", theme.styles.faint()));
                    used += 3;
                    used += wrap::width(&preview);
                    spans.push(Span::styled(preview, theme.styles.dim()));
                }
            }
        }
    }

    let fill_w = width.saturating_sub(used.saturating_add(3));
    if fill_w > 0 {
        spans.push(Span::raw(" "));
        spans.push(Span::styled("─".repeat(fill_w), theme.styles.card_rail()));
    }

    Line::from(rails::clip(spans, width))
}

#[allow(clippy::too_many_arguments)]
fn append_workflow_run(
    doc: &mut RenderedDoc,
    nodes: &mut Vec<FlowNodeItem>,
    run_rows: &mut HashMap<usize, usize>,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    expanded: bool,
    is_latest_run: bool,
    width: usize,
    tz: &TimeZone,
    app: &UiApp,
) {
    let theme = &app.theme;
    let hdr_row = doc.lines.len();
    run_rows.insert(run.run_seq, hdr_row);

    let queued_direct_run = is_queued_unbound_direct_run(run);
    let run_active_now = is_run_active_now(app, detail, run);
    let (eff_rollup, unconfirmed_count) = effective_run_rollup(app, detail, run, run_active_now);
    let has_waiting_peer_exec = run
        .steps
        .iter()
        .any(|s| is_execute_waiting_peer_step(app, detail, run, s));
    let (r_glyph, r_style, r_status_label) = if queued_direct_run {
        ("◌", theme.styles.warning(), "Queued".to_owned())
    } else if run_active_now {
        (
            app.spinner_glyph(),
            theme.styles.accent(),
            "Running".to_owned(),
        )
    } else if rollup_has_any(&eff_rollup) || unconfirmed_count > 0 {
        let (g, st) = rollup_glyph_and_style(&eff_rollup, unconfirmed_count, theme);
        let parts = format_rollup_parts(&eff_rollup, unconfirmed_count);
        let label = if parts.is_empty() {
            capitalize_status(&run.status)
        } else {
            parts.join(" · ")
        };
        (g, st, label)
    } else if has_waiting_peer_exec {
        ("⏳", theme.styles.meta(), "Waiting".to_owned())
    } else if matches!(
        run.status.as_str(),
        "running" | "active" | "pending" | "claimed"
    ) {
        ("·", theme.styles.dim(), "Idle".to_owned())
    } else {
        let (g, st) = status_glyph_and_style(&run.status, run.status == "blocked", theme);
        (g, st, capitalize_status(&run.status))
    };
    let hhmm = format_time_hhmm(run.started_at, tz);
    let dur_str = run
        .finished_at
        .and_then(|fin| fin.checked_sub(run.started_at))
        .filter(|&d| d > 0)
        .map(|d| format!(" ({})", format_duration_ms(d as u64)))
        .unwrap_or_default();

    let header_line = build_run_header_line(
        run,
        &r_status_label,
        expanded,
        r_glyph,
        r_style,
        &hhmm,
        &dur_str,
        width,
        theme,
    );
    doc.push_line(header_line);
    doc.push_inline_action(
        hdr_row,
        0,
        width,
        DetailActionKind::ToggleRunCollapse(run.run_seq),
    );
    let run_node_idx = nodes.len();
    nodes.push(FlowNodeItem {
        doc_row: hdr_row,
        action: DetailActionKind::ToggleRunCollapse(run.run_seq),
        label: format!("Run #{}", run.run_seq),
        run_seq: Some(run.run_seq),
        step_id: None,
        parent_node_idx: None,
        is_exec_group: false,
        exec_step_id: None,
    });
    if !expanded {
        return;
    }

    // In `PROCESS`, preserve the `Trigger -> Route -> Execute` skeleton and nest
    // `Report`, `Alert`, and `Peer` steps underneath their owning `Execute` step
    // by `parent_executor_id` (falling back to top-level orphan tail so nothing is lost).
    let all_process_steps: Vec<&WorkflowStepRow> = run
        .steps
        .iter()
        .filter(|s| !(s.stage == StepStage::Deliver && !s.is_ack))
        .collect();

    let mut top_steps: Vec<&WorkflowStepRow> = Vec::new();
    let mut exec_slot_by_id: HashMap<&str, usize> = HashMap::new();
    for &step in &all_process_steps {
        if !matches!(step.stage, StepStage::Report | StepStage::Peer) {
            let slot = top_steps.len();
            top_steps.push(step);
            if step.stage == StepStage::Execute {
                if let Some(pid) = step
                    .parent_executor_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    exec_slot_by_id.entry(pid).or_insert(slot);
                }
                if let Some(sec) = step
                    .secondary_ref
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    exec_slot_by_id.entry(sec).or_insert(slot);
                }
                if let Some(tref) = step
                    .target_ref
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    exec_slot_by_id.entry(tref).or_insert(slot);
                }
            }
        }
    }
    let mut children_by_slot: Vec<Vec<&WorkflowStepRow>> = vec![Vec::new(); top_steps.len()];
    let mut orphan_steps: Vec<&WorkflowStepRow> = Vec::new();
    for &step in &all_process_steps {
        if matches!(step.stage, StepStage::Report | StepStage::Peer) {
            let slot = step
                .parent_executor_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|eid| exec_slot_by_id.get(eid).copied());
            if let Some(s_idx) = slot {
                children_by_slot[s_idx].push(step);
            } else {
                orphan_steps.push(step);
            }
        }
    }
    for orphan in orphan_steps {
        let keep = match app.process_filter {
            ProcessFilter::All => true,
            ProcessFilter::Reports => orphan.stage == StepStage::Report,
            ProcessFilter::Peers => orphan.stage == StepStage::Peer,
        };
        if keep {
            top_steps.push(orphan);
            children_by_slot.push(Vec::new());
        }
    }
    for list in &mut children_by_slot {
        list.sort_by_key(|s| s.timestamp_ms.unwrap_or(i64::MAX));
    }

    let step_count = top_steps.len();
    for (idx, step) in top_steps.into_iter().enumerate() {
        let is_last = idx + 1 == step_count;
        let children = &children_by_slot[idx];
        let step_row = doc.lines.len();

        let running = is_step_running_now(app, detail, run, step);
        let expired = is_helper_step_expired(app, &detail.thread, step);
        let queued_direct_step = is_execute_step_queued_in_context(app, detail, run, step);
        let branch = if is_last { "└─" } else { "├─" };
        let target_w = width.saturating_sub(2).max(16);

        if step.stage == StepStage::Execute {
            let group_key = process_exec_group_key(run, step);
            let default_smart =
                is_process_execute_default_open(app, detail, run, step, children, is_latest_run);
            let group_no_override = if app.is_process_session_expanded(&step.id) {
                true
            } else {
                match app.process_fold_mode {
                    ProcessFoldMode::Collapsed => false,
                    ProcessFoldMode::SmartDefault => default_smart,
                    ProcessFoldMode::ExpandedAll => true,
                }
            };
            doc.fold_defaults
                .insert(group_key.clone(), group_no_override);
            let group_expanded = app
                .process_exec_overrides
                .get(&group_key)
                .copied()
                .unwrap_or(group_no_override);
            let caret = if group_expanded { "▾" } else { "▸" };
            let eff_step_status = effective_execute_status(app, detail, run, step);
            let (sglyph, sstyle) = if queued_direct_step {
                ("◌", theme.styles.warning())
            } else if running {
                (app.spinner_glyph(), theme.styles.accent())
            } else if expired {
                ("·", theme.styles.faint())
            } else if eff_step_status == "cancelled" {
                status_glyph_and_style("cancelled", false, theme)
            } else if eff_step_status == "waiting"
                || (eff_step_status == "paused" && is_waiting_peer_only_execute(run, step))
            {
                ("⏳", theme.styles.meta())
            } else {
                status_glyph_and_style(&step.status, step.status == "blocked", theme)
            };

            let mut right_buttons: Vec<(String, Style, Option<DetailActionKind>)> = Vec::new();
            if step.target_kind == "helper"
                && step.status == "unknown"
                && let Some(sid) = step.target_ref.clone()
            {
                right_buttons.push((
                    "[Dismiss]".to_owned(),
                    theme.styles.warning(),
                    Some(DetailActionKind::DismissHelper(sid)),
                ));
            }
            if expired {
                right_buttons.push(("expired".to_owned(), theme.styles.faint(), None));
            }
            if !is_unbound_worker_step_in_context(app, detail, run, step) {
                right_buttons.push((
                    "[Full ↗]".to_owned(),
                    theme.styles.accent(),
                    Some(DetailActionKind::OpenStepFullInspector {
                        run_seq: run.run_seq,
                        step_id: step.id.clone(),
                    }),
                ));
            }

            let peer_cnt = children
                .iter()
                .filter(|c| c.stage == StepStage::Peer)
                .count();
            let report_cnt = children
                .iter()
                .filter(|c| c.stage == StepStage::Report)
                .count();
            let counts_tag = if !group_expanded {
                let mut cparts: Vec<String> = Vec::new();
                if peer_cnt > 0 {
                    cparts.push(format!("{peer_cnt} peer"));
                }
                if report_cnt > 0 {
                    cparts.push(format!("{report_cnt} report"));
                }
                if !cparts.is_empty() {
                    Some(format!("({})", cparts.join(" · ")))
                } else {
                    None
                }
            } else if app.process_filter == ProcessFilter::Reports && peer_cnt > 0 {
                Some(format!("({peer_cnt} peer hidden)"))
            } else if app.process_filter == ProcessFilter::Peers && report_cnt > 0 {
                Some(format!("({report_cnt} report hidden)"))
            } else {
                None
            };
            let collapsed_live = if !group_expanded && running {
                step_live_activity(app, step).map(str::to_owned)
            } else {
                None
            };

            let prefix_str = format!("{branch} {caret} {}. Execute  {sglyph} ", idx + 1);
            let prefix_w = wrap::width(&prefix_str);
            let right_total_w: usize = right_buttons
                .iter()
                .map(|(lbl, _, _)| wrap::width(lbl))
                .sum::<usize>()
                .saturating_add(right_buttons.len().saturating_sub(1));
            let min_desc = if target_w > prefix_w + 10 { 8 } else { 0 };
            let inline_buttons = if !right_buttons.is_empty()
                && prefix_w + min_desc + 2 + right_total_w <= target_w
            {
                right_buttons
            } else {
                Vec::new()
            };
            let inline_total_w: usize = inline_buttons
                .iter()
                .map(|(lbl, _, _)| wrap::width(lbl))
                .sum::<usize>()
                .saturating_add(inline_buttons.len().saturating_sub(1));
            let right_reserve = if inline_total_w > 0 {
                inline_total_w + 2
            } else {
                0
            };
            let desc_budget = target_w.saturating_sub(prefix_w + right_reserve);

            let mut spans = vec![
                Span::styled(format!("{branch} "), theme.styles.card_rail()),
                Span::styled(
                    format!("{caret} "),
                    if group_expanded {
                        theme.styles.accent()
                    } else {
                        theme.styles.meta()
                    },
                ),
                Span::styled(format!("{}. Execute  ", idx + 1), theme.styles.meta()),
                Span::styled(format!("{sglyph} "), sstyle),
            ];

            let has_v12_exec_meta = step.executor_label.is_some()
                || step.executor_role.is_some()
                || step.executor_name.is_some()
                || step.executor_short_id.is_some()
                || step.task_title.is_some();
            let mut desc_w = 0usize;
            if has_v12_exec_meta {
                let id_name = resolve_worker_display_identity(
                    step.executor_label.as_deref(),
                    step.executor_role.as_deref(),
                    step.executor_name
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .or_else(|| Some(step.title.trim())),
                    &app.snapshot.router_status.agent_names,
                    "Worker",
                );
                let id_style = if expired {
                    theme.styles.faint()
                } else {
                    worker_role_identity_style(
                        step.executor_role.as_deref(),
                        step.executor_label.as_deref(),
                        theme,
                    )
                };
                let short_opt = step
                    .executor_short_id
                    .as_deref()
                    .map(|s| s.trim().trim_start_matches('#'))
                    .filter(|s| !s.is_empty());
                let show_short =
                    short_opt.is_some_and(|short| !id_name.contains(&format!("#{short}")));

                let id_clip = if desc_budget > 0 {
                    single_line_preview(&id_name, desc_budget)
                } else {
                    String::new()
                };
                if !id_clip.is_empty() {
                    desc_w += wrap::width(&id_clip);
                    spans.push(Span::styled(id_clip, id_style));
                }
                if show_short && let Some(short) = short_opt {
                    let s_txt = format!(" #{short}");
                    let sw = wrap::width(&s_txt);
                    if desc_w + sw <= desc_budget {
                        desc_w += sw;
                        spans.push(Span::styled(s_txt, theme.styles.meta()));
                    }
                }
                let mut tail_parts: Vec<String> = Vec::new();
                if let Some(tt) = step
                    .task_title
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    tail_parts.push(tt.to_owned());
                }
                let status_display = if eff_step_status == "waiting"
                    || (eff_step_status == "paused" && is_waiting_peer_only_execute(run, step))
                {
                    "waiting"
                } else {
                    eff_step_status
                };
                tail_parts.push(status_display.to_owned());
                if let Some(dur) = step.duration_ms.filter(|&d| d > 0) {
                    tail_parts.push(format_duration_ms(dur));
                }
                if let Some(ct) = counts_tag {
                    tail_parts.push(ct);
                }
                if let Some(act) = collapsed_live {
                    tail_parts.push(act);
                }
                let tail_joined = tail_parts.join(" · ");
                if !tail_joined.is_empty() && desc_budget > desc_w + 3 {
                    let rem = desc_budget.saturating_sub(desc_w + 3);
                    let tail_clip = single_line_preview(&tail_joined, rem);
                    if !tail_clip.is_empty() {
                        desc_w += 3 + wrap::width(&tail_clip);
                        spans.push(Span::styled(" · ", theme.styles.faint()));
                        spans.push(Span::styled(
                            tail_clip,
                            if expired {
                                theme.styles.faint()
                            } else if running || group_expanded {
                                theme.styles.text()
                            } else {
                                theme.styles.dim()
                            },
                        ));
                    }
                }
            } else {
                let mut desc_parts: Vec<String> = Vec::new();
                if !step.title.trim().is_empty() {
                    desc_parts.push(step.title.trim().to_owned());
                }
                if !step.summary.trim().is_empty() && step.summary.trim() != step.title.trim() {
                    let cleaned = clean_inline_markdown_preview(&step.summary);
                    let display_summary =
                        format_execute_summary(&app.snapshot.router_status.agent_names, &cleaned);
                    if !display_summary.is_empty() && display_summary != step.title.trim() {
                        desc_parts.push(display_summary);
                    }
                }
                if let Some(dur) = step.duration_ms.filter(|&d| d > 0) {
                    desc_parts.push(format_duration_ms(dur));
                }
                if queued_direct_step {
                    desc_parts.push("queued".to_owned());
                } else if let Some(badge) = step.badge.as_deref().filter(|b| {
                    !b.trim().is_empty()
                        && !expired
                        && !desc_parts
                            .iter()
                            .any(|p| p.to_ascii_lowercase().contains(&b.to_ascii_lowercase()))
                }) {
                    desc_parts.push(badge.to_owned());
                }
                if let Some(ct) = counts_tag {
                    desc_parts.push(ct);
                }
                if let Some(act) = collapsed_live {
                    desc_parts.push(act);
                }
                let desc_joined = desc_parts.join(" · ");
                let clipped = if desc_budget > 0 {
                    single_line_preview(&desc_joined, desc_budget)
                } else {
                    String::new()
                };
                desc_w = wrap::width(&clipped);
                spans.push(Span::styled(
                    clipped,
                    if expired {
                        theme.styles.faint()
                    } else if running || group_expanded {
                        theme.styles.bold()
                    } else {
                        theme.styles.text()
                    },
                ));
            }

            let exec_action = DetailActionKind::ToggleProcessExecutorGroup(group_key);
            let mut button_hits: Vec<(usize, usize, DetailActionKind)> = Vec::new();
            if !inline_buttons.is_empty() {
                let pad = target_w
                    .saturating_sub(prefix_w + desc_w + inline_total_w)
                    .max(1);
                let mut col = prefix_w + desc_w + pad;
                if col + inline_total_w <= width {
                    spans.push(Span::raw(" ".repeat(pad)));
                    for (b_idx, (lbl, style, act)) in inline_buttons.into_iter().enumerate() {
                        if b_idx > 0 {
                            spans.push(Span::raw(" "));
                            col += 1;
                        }
                        let bw = wrap::width(&lbl);
                        if col + bw <= width {
                            if let Some(a) = act {
                                button_hits.push((col, col + bw, a));
                            }
                            spans.push(Span::styled(lbl, style));
                            col += bw;
                        }
                    }
                }
            }

            doc.push_line(Line::from(rails::clip(spans, width)));
            doc.push_inline_action(step_row, 0, target_w, exec_action.clone());
            for (c0, c1, act) in button_hits {
                doc.push_inline_action(step_row, c0, c1, act);
            }
            let exec_node_idx = nodes.len();
            nodes.push(FlowNodeItem {
                doc_row: step_row,
                action: exec_action,
                label: format!("Run #{} · {}", run.run_seq, step.title),
                run_seq: Some(run.run_seq),
                step_id: Some(step.id.clone()),
                parent_node_idx: Some(run_node_idx),
                is_exec_group: true,
                exec_step_id: Some(step.id.clone()),
            });

            if !group_expanded {
                continue;
            }

            // Expanded Execute group: render compact 1st child `Session` row,
            // followed by chronologically ordered filtered `Peer` / `Report` / `Alert` rows.
            let cont_rail = if is_last { "   " } else { "│  " };
            let visible_children: Vec<&WorkflowStepRow> = children
                .iter()
                .copied()
                .filter(|c| match app.process_filter {
                    ProcessFilter::All => true,
                    ProcessFilter::Reports => c.stage == StepStage::Report,
                    ProcessFilter::Peers => c.stage == StepStage::Peer,
                })
                .collect();

            let sess_row = doc.lines.len();
            let sess_is_last = visible_children.is_empty();
            let sess_branch = if sess_is_last { "└─" } else { "├─" };
            let session_expanded = app.is_process_session_expanded(&step.id);
            let sess_caret = if session_expanded { "▾" } else { "▸" };
            let sess_summary = build_process_session_summary(
                app,
                detail,
                run,
                step,
                running,
                queued_direct_step,
                expired,
            );

            let mut sess_buttons = build_execute_direct_buttons(app, detail, step, expired);
            if !is_unbound_worker_step_in_context(app, detail, run, step) {
                sess_buttons.push((
                    "[Full ↗]".to_owned(),
                    theme.styles.accent(),
                    Some(DetailActionKind::OpenStepFullInspector {
                        run_seq: run.run_seq,
                        step_id: step.id.clone(),
                    }),
                ));
            }
            let sess_prefix_w = wrap::width(cont_rail)
                + wrap::width(sess_branch)
                + 1
                + wrap::width(sess_caret)
                + 1
                + 9;
            let sess_btn_total_w: usize = sess_buttons
                .iter()
                .map(|(lbl, _, _)| wrap::width(lbl))
                .sum::<usize>()
                .saturating_add(sess_buttons.len().saturating_sub(1));
            let sess_min_desc = if target_w > sess_prefix_w + 10 { 8 } else { 0 };
            let sess_btns_fit = !sess_buttons.is_empty()
                && sess_prefix_w + sess_min_desc + 2 + sess_btn_total_w <= target_w;
            let (sess_inline_btns, sess_overflow_btns) = if sess_btns_fit {
                (sess_buttons, Vec::new())
            } else if session_expanded {
                (Vec::new(), sess_buttons)
            } else {
                (Vec::new(), Vec::new())
            };
            let sess_inline_w: usize = sess_inline_btns
                .iter()
                .map(|(lbl, _, _)| wrap::width(lbl))
                .sum::<usize>()
                .saturating_add(sess_inline_btns.len().saturating_sub(1));
            let sess_right_reserve = if sess_inline_w > 0 {
                sess_inline_w + 2
            } else {
                0
            };
            let sess_sum_budget = target_w.saturating_sub(sess_prefix_w + sess_right_reserve);
            let sess_sum_clip = if sess_sum_budget > 0 {
                single_line_preview(&sess_summary, sess_sum_budget)
            } else {
                String::new()
            };
            let sess_sum_w = wrap::width(&sess_sum_clip);

            let mut sess_spans = vec![
                rails::chrome_span(Span::styled(cont_rail, theme.styles.card_rail())),
                Span::styled(format!("{sess_branch} "), theme.styles.card_rail()),
                Span::styled(
                    format!("{sess_caret} "),
                    if session_expanded {
                        theme.styles.accent()
                    } else {
                        theme.styles.meta()
                    },
                ),
                Span::styled(
                    "Session  ",
                    if session_expanded {
                        theme.styles.bold()
                    } else {
                        theme.styles.meta()
                    },
                ),
                Span::styled(
                    sess_sum_clip,
                    if running {
                        theme.styles.accent()
                    } else if session_expanded {
                        theme.styles.text()
                    } else {
                        theme.styles.dim()
                    },
                ),
            ];
            let mut sess_btn_hits: Vec<(usize, usize, DetailActionKind)> = Vec::new();
            if !sess_inline_btns.is_empty() {
                let pad = target_w
                    .saturating_sub(sess_prefix_w + sess_sum_w + sess_inline_w)
                    .max(1);
                let mut col = sess_prefix_w + sess_sum_w + pad;
                if col + sess_inline_w <= width {
                    sess_spans.push(Span::raw(" ".repeat(pad)));
                    for (b_idx, (lbl, style, act)) in sess_inline_btns.into_iter().enumerate() {
                        if b_idx > 0 {
                            sess_spans.push(Span::raw(" "));
                            col += 1;
                        }
                        let bw = wrap::width(&lbl);
                        if col + bw <= width {
                            if let Some(a) = act {
                                sess_btn_hits.push((col, col + bw, a));
                            }
                            sess_spans.push(Span::styled(lbl, style));
                            col += bw;
                        }
                    }
                }
            }
            let session_action = DetailActionKind::ToggleProcessSessionInline {
                run_seq: run.run_seq,
                step_id: step.id.clone(),
            };
            doc.push_line(Line::from(rails::clip(sess_spans, width)));
            doc.push_inline_action(sess_row, 0, target_w, session_action.clone());
            for (c0, c1, act) in sess_btn_hits {
                doc.push_inline_action(sess_row, c0, c1, act);
            }
            let session_node_idx = nodes.len();
            nodes.push(FlowNodeItem {
                doc_row: sess_row,
                action: session_action,
                label: format!("Run #{} · {} · Session", run.run_seq, step.title),
                run_seq: Some(run.run_seq),
                step_id: Some(step.id.clone()),
                parent_node_idx: Some(exec_node_idx),
                is_exec_group: false,
                exec_step_id: Some(step.id.clone()),
            });

            if !sess_overflow_btns.is_empty() {
                let rail_prefix =
                    format!("{cont_rail}{}", if sess_is_last { "    " } else { "│   " });
                let action_row = doc.lines.len();
                let mut col = wrap::width(&rail_prefix);
                let mut act_spans = vec![rails::chrome_span(Span::styled(
                    rail_prefix,
                    theme.styles.card_rail(),
                ))];
                let mut act_hits = Vec::new();
                let mut drawn_any = false;
                for (lbl, style, act) in sess_overflow_btns {
                    let bw = wrap::width(&lbl);
                    let gap = usize::from(drawn_any);
                    if col + gap + bw > width {
                        continue;
                    }
                    if drawn_any {
                        act_spans.push(Span::raw(" "));
                        col += 1;
                    }
                    if let Some(a) = act {
                        act_hits.push((col, col + bw, a));
                    }
                    act_spans.push(Span::styled(lbl, style));
                    col += bw;
                    drawn_any = true;
                }
                if drawn_any {
                    doc.push_chrome(Line::from(act_spans));
                    for (c0, c1, act) in act_hits {
                        doc.push_inline_action(action_row, c0, c1, act);
                    }
                }
            }

            if session_expanded {
                let sub_prefix =
                    format!("{cont_rail}{}", if sess_is_last { "    " } else { "│   " });
                let sub_empty = if sess_is_last {
                    cont_rail.trim_end().to_owned()
                } else {
                    format!("{cont_rail}│")
                };
                let inner_w = width
                    .saturating_sub(wrap::width(&sub_prefix))
                    .max(rails::MIN_WIDTH);
                let mut subdoc = RenderedDoc::default();
                build_execute_subdoc(
                    &mut subdoc,
                    step,
                    Some(&detail.thread),
                    Some(detail),
                    Some(run),
                    inner_w,
                    true,
                    None,
                    app,
                );
                splice_step_subdoc_with_prefix(
                    doc,
                    nodes,
                    subdoc,
                    &sub_prefix,
                    &sub_empty,
                    !sess_is_last || !is_last,
                    run.run_seq,
                    &step.id,
                    Some(session_node_idx),
                    Some(step.id.as_str()),
                    theme,
                );
            }

            for (c_idx, &child) in visible_children.iter().enumerate() {
                let is_last_child = c_idx + 1 == visible_children.len();
                let child_branch = if is_last_child { "└─" } else { "├─" };
                let child_row = doc.lines.len();
                let child_expanded = app.expanded_steps.contains(&child.id);
                let child_caret = if child_expanded { "▾" } else { "▸" };
                let child_stage_name = match child.stage {
                    StepStage::Peer => "Peer  ",
                    _ => "Report",
                };
                let (cglyph, cstyle, kind_target) = match child.stage {
                    StepStage::Peer => {
                        let kt = format_peer_relation_label(child);
                        let (g, st) =
                            if matches!(child.target_kind.as_str(), "clarify" | "broadcast") {
                                match child.status.as_str() {
                                    "failed" | "blocked" => {
                                        ("!", theme.styles.failure().add_modifier(Modifier::BOLD))
                                    }
                                    "pending" | "queued" => ("◌", theme.styles.warning()),
                                    _ => ("✓", theme.styles.accent()),
                                }
                            } else {
                                match child.status.as_str() {
                                    "failed" | "blocked" => {
                                        ("!", theme.styles.failure().add_modifier(Modifier::BOLD))
                                    }
                                    _ => ("", theme.styles.accent()),
                                }
                            };
                        (g, st, kt)
                    }
                    _ => {
                        let sem = child
                            .semantic_kind
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| normalize_executor_status_label(&child.status));
                        let waiting_peer = sem == "waiting_peer";
                        let resolved_paused = is_resolved_paused_report(child);
                        let (g, st) = if waiting_peer {
                            if child.resolved {
                                ("✓", theme.styles.faint())
                            } else {
                                ("⏳", theme.styles.meta())
                            }
                        } else if resolved_paused {
                            ("✓", theme.styles.dim())
                        } else {
                            match sem {
                                "progress" => ("·", theme.styles.dim()),
                                "paused" | "waiting" => {
                                    ("⏸", theme.styles.warning().add_modifier(Modifier::BOLD))
                                }
                                "ready" | "completed" | "helper_result" => {
                                    ("✓", theme.styles.success())
                                }
                                "failed" | "blocked" | "alert" => {
                                    ("!", theme.styles.failure().add_modifier(Modifier::BOLD))
                                }
                                _ => status_glyph_and_style(
                                    &child.status,
                                    child.status == "blocked",
                                    theme,
                                ),
                            }
                        };
                        let to_opt = child
                            .to_label
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        let kt = if waiting_peer {
                            "waiting peer".to_owned()
                        } else if resolved_paused {
                            match to_opt {
                                Some(to) => format!("↗ to {to} (paused → resolved)"),
                                None => "paused → resolved".to_owned(),
                            }
                        } else {
                            match to_opt {
                                Some(to) => format!("↗ to {to} ({sem})"),
                                None => sem.to_owned(),
                            }
                        };
                        (g, st, kt)
                    }
                };

                let kt_w = wrap::width(&kind_target);
                let kt_pad = if width >= 76 {
                    26usize.saturating_sub(kt_w).max(2)
                } else {
                    2
                };
                let hhmm_part = child
                    .timestamp_ms
                    .map(|ts| format!("{} · ", format_time_hhmm(ts, tz)))
                    .unwrap_or_default();
                let sum_clean = clean_inline_markdown_preview(&child.summary);
                let glyph_with_space = if cglyph.is_empty() {
                    String::new()
                } else {
                    format!("{cglyph} ")
                };
                let prefix_cols = wrap::width(cont_rail)
                    + wrap::width(child_branch)
                    + 1
                    + wrap::width(child_caret)
                    + 1
                    + wrap::width(child_stage_name)
                    + 2
                    + wrap::width(&glyph_with_space)
                    + kt_w
                    + kt_pad
                    + wrap::width(&hhmm_part);
                let sum_budget = target_w.saturating_sub(prefix_cols);
                let sum_clip = if sum_budget > 0 {
                    single_line_preview(&sum_clean, sum_budget)
                } else {
                    String::new()
                };

                let mut child_spans = vec![
                    rails::chrome_span(Span::styled(cont_rail, theme.styles.card_rail())),
                    Span::styled(format!("{child_branch} "), theme.styles.card_rail()),
                    Span::styled(
                        format!("{child_caret} "),
                        if child_expanded {
                            theme.styles.accent()
                        } else {
                            theme.styles.meta()
                        },
                    ),
                    Span::styled(format!("{child_stage_name}  "), theme.styles.meta()),
                ];
                if !glyph_with_space.is_empty() {
                    child_spans.push(Span::styled(glyph_with_space, cstyle));
                }
                child_spans.extend([
                    Span::styled(
                        kind_target,
                        if child_expanded {
                            cstyle.add_modifier(Modifier::BOLD)
                        } else {
                            cstyle
                        },
                    ),
                    Span::raw(" ".repeat(kt_pad)),
                    Span::styled(hhmm_part, theme.styles.faint()),
                    Span::styled(
                        sum_clip,
                        if child_expanded {
                            theme.styles.bold()
                        } else {
                            theme.styles.dim()
                        },
                    ),
                ]);
                let child_action = DetailActionKind::ToggleStepInline {
                    run_seq: run.run_seq,
                    step_id: child.id.clone(),
                };
                doc.push_line(Line::from(rails::clip(child_spans, width)));
                doc.push_inline_action(child_row, 0, target_w, child_action.clone());
                let child_node_idx = nodes.len();
                nodes.push(FlowNodeItem {
                    doc_row: child_row,
                    action: child_action,
                    label: format!("Run #{} · {}", run.run_seq, child.title),
                    run_seq: Some(run.run_seq),
                    step_id: Some(child.id.clone()),
                    parent_node_idx: Some(exec_node_idx),
                    is_exec_group: false,
                    exec_step_id: Some(step.id.clone()),
                });

                if child_expanded {
                    let sub_prefix =
                        format!("{cont_rail}{}", if is_last_child { "    " } else { "│   " });
                    let sub_empty = if is_last_child {
                        cont_rail.trim_end().to_owned()
                    } else {
                        format!("{cont_rail}│")
                    };
                    let inner_w = width
                        .saturating_sub(wrap::width(&sub_prefix))
                        .max(rails::MIN_WIDTH);
                    let mut subdoc = RenderedDoc::default();
                    match child.stage {
                        StepStage::Peer => build_peer_subdoc(&mut subdoc, child, inner_w, app),
                        StepStage::Report if is_alert_step(child) => {
                            build_alert_subdoc(&mut subdoc, child, inner_w, app)
                        }
                        _ => build_report_subdoc(
                            &mut subdoc,
                            child,
                            Some(detail),
                            inner_w,
                            false,
                            app,
                        ),
                    }
                    splice_step_subdoc_with_prefix(
                        doc,
                        nodes,
                        subdoc,
                        &sub_prefix,
                        &sub_empty,
                        !is_last_child || !is_last,
                        run.run_seq,
                        &child.id,
                        Some(child_node_idx),
                        Some(step.id.as_str()),
                        theme,
                    );
                }
            }
            continue;
        }

        let step_expanded = app.expanded_steps.contains(&step.id);
        let caret = if step_expanded { "▾" } else { "▸" };
        let stage_name = match step.stage {
            StepStage::Trigger => "Trigger",
            StepStage::Route => "Route  ",
            StepStage::Execute => "Execute",
            StepStage::Peer => "Peer   ",
            StepStage::Report => "Report ",
            StepStage::Deliver => "Deliver",
        };
        let eff_step_status = step.status.as_str();
        let (sglyph, sstyle) = if queued_direct_step {
            ("◌", theme.styles.warning())
        } else if running {
            (app.spinner_glyph(), theme.styles.accent())
        } else if expired {
            ("·", theme.styles.faint())
        } else if eff_step_status == "cancelled" {
            status_glyph_and_style("cancelled", false, theme)
        } else if step.stage == StepStage::Report && is_waiting_peer_step(step) {
            if step.resolved {
                ("✓", theme.styles.faint())
            } else {
                ("⏳", theme.styles.meta())
            }
        } else if step.stage == StepStage::Report && is_resolved_paused_report(step) {
            ("✓", theme.styles.dim())
        } else {
            status_glyph_and_style(&step.status, step.status == "blocked", theme)
        };

        // Right-aligned inline action buttons (shown when step is expanded,
        // plus honest `expired` tag on collapsed expired helpers).
        let mut right_buttons: Vec<(String, Style, Option<DetailActionKind>)> = Vec::new();
        if step_expanded {
            match step.stage {
                StepStage::Trigger | StepStage::Deliver => {
                    if run.trigger_kind != "direct" {
                        right_buttons.push((
                            "[Chat ↗]".to_owned(),
                            theme.styles.accent(),
                            Some(DetailActionKind::OpenChat(step.target_ref.clone())),
                        ));
                    }
                }
                StepStage::Route => {
                    right_buttons.push((
                        "[Full ↗]".to_owned(),
                        theme.styles.accent(),
                        Some(DetailActionKind::OpenStepFullInspector {
                            run_seq: run.run_seq,
                            step_id: step.id.clone(),
                        }),
                    ));
                }
                StepStage::Execute | StepStage::Report | StepStage::Peer => {}
            }
        } else if expired {
            right_buttons.push(("expired".to_owned(), theme.styles.faint(), None));
        };

        let mut desc_parts: Vec<String> = Vec::new();
        if step.stage == StepStage::Peer {
            desc_parts.push(format_peer_relation_label(step));
            if !step.summary.trim().is_empty() {
                desc_parts.push(clean_inline_markdown_preview(&step.summary));
            }
        } else if step.stage == StepStage::Report && is_waiting_peer_step(step) {
            desc_parts.push("waiting peer".to_owned());
            if !step.summary.trim().is_empty() {
                desc_parts.push(clean_inline_markdown_preview(&step.summary));
            }
        } else {
            if step.is_ack {
                desc_parts.push("Ack".to_owned());
            }
            if !step.title.trim().is_empty() {
                desc_parts.push(step.title.trim().to_owned());
            }
            if !step.summary.trim().is_empty() && step.summary.trim() != step.title.trim() {
                let cleaned = clean_inline_markdown_preview(&step.summary);
                if !cleaned.is_empty() && cleaned != step.title.trim() {
                    desc_parts.push(cleaned);
                }
            }
            if let Some(dur) = step.duration_ms.filter(|&d| d > 0) {
                desc_parts.push(format_duration_ms(dur));
            }
            if queued_direct_step {
                desc_parts.push("queued".to_owned());
            } else if let Some(badge) = step.badge.as_deref().filter(|b| {
                !b.trim().is_empty()
                    && !expired
                    && !desc_parts
                        .iter()
                        .any(|p| p.to_ascii_lowercase().contains(&b.to_ascii_lowercase()))
            }) {
                desc_parts.push(badge.to_owned());
            }
        }
        let desc_joined = desc_parts.join(" · ");
        let right_total_w: usize = right_buttons
            .iter()
            .map(|(lbl, _, _)| wrap::width(lbl))
            .sum::<usize>()
            .saturating_add(right_buttons.len().saturating_sub(1));
        let prefix_str = format!("{branch} {caret} {}. {stage_name}  {sglyph} ", idx + 1);
        let prefix_w = wrap::width(&prefix_str);

        // Fit right-aligned action buttons cleanly without ever clipping a button
        // mid-label. If all buttons fit alongside at least 8 cells of description,
        // keep them right-aligned on the step row; otherwise overflow clickable
        // actions onto a dedicated indented action sub-row when expanded (or drop
        // non-fitting tags when collapsed) so hit rects match rendered glyphs 1:1.
        type StepActionButton = (String, Style, Option<DetailActionKind>);
        let min_desc = if target_w > prefix_w + 10 { 8 } else { 0 };
        let buttons_fit_inline =
            !right_buttons.is_empty() && prefix_w + min_desc + 2 + right_total_w <= target_w;
        let (inline_buttons, overflow_buttons): (Vec<StepActionButton>, Vec<StepActionButton>) =
            if buttons_fit_inline {
                (right_buttons, Vec::new())
            } else if step_expanded {
                (Vec::new(), right_buttons)
            } else {
                // Collapsed non-clickable tags (e.g. `expired`) only draw if they fit completely.
                let fits: Vec<_> = right_buttons
                    .into_iter()
                    .filter(|(lbl, _, _)| prefix_w + 2 + wrap::width(lbl) <= target_w)
                    .collect();
                (fits, Vec::new())
            };

        let inline_total_w: usize = inline_buttons
            .iter()
            .map(|(lbl, _, _)| wrap::width(lbl))
            .sum::<usize>()
            .saturating_add(inline_buttons.len().saturating_sub(1));
        let right_reserve = if inline_total_w > 0 {
            inline_total_w + 2
        } else {
            0
        };
        let desc_budget = target_w.saturating_sub(prefix_w + right_reserve);
        let clipped_desc = if desc_budget > 0 {
            single_line_preview(&desc_joined, desc_budget)
        } else {
            String::new()
        };
        let desc_w = wrap::width(&clipped_desc);

        let mut spans = vec![
            Span::styled(format!("{branch} "), theme.styles.card_rail()),
            Span::styled(
                format!("{caret} "),
                if step_expanded {
                    theme.styles.accent()
                } else {
                    theme.styles.meta()
                },
            ),
            Span::styled(format!("{}. {stage_name}  ", idx + 1), theme.styles.meta()),
            Span::styled(format!("{sglyph} "), sstyle),
            Span::styled(
                clipped_desc,
                if expired {
                    theme.styles.faint()
                } else if running || step_expanded {
                    theme.styles.bold()
                } else {
                    theme.styles.text()
                },
            ),
        ];

        let step_action = DetailActionKind::ToggleStepInline {
            run_seq: run.run_seq,
            step_id: step.id.clone(),
        };

        let mut button_hits: Vec<(usize, usize, DetailActionKind)> = Vec::new();
        if !inline_buttons.is_empty() {
            let pad = target_w
                .saturating_sub(prefix_w + desc_w + inline_total_w)
                .max(1);
            let mut col = prefix_w + desc_w + pad;
            if col + inline_total_w <= width {
                spans.push(Span::raw(" ".repeat(pad)));
                for (b_idx, (lbl, style, act)) in inline_buttons.into_iter().enumerate() {
                    if b_idx > 0 {
                        spans.push(Span::raw(" "));
                        col += 1;
                    }
                    let bw = wrap::width(&lbl);
                    if col + bw <= width {
                        if let Some(a) = act {
                            button_hits.push((col, col + bw, a));
                        }
                        spans.push(Span::styled(lbl, style));
                        col += bw;
                    }
                }
            }
        }

        doc.push_line(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(step_row, 0, target_w, step_action.clone());
        for (c0, c1, act) in button_hits {
            doc.push_inline_action(step_row, c0, c1, act);
        }
        let step_node_idx = nodes.len();
        nodes.push(FlowNodeItem {
            doc_row: step_row,
            action: step_action,
            label: format!("Run #{} · {}", run.run_seq, step.title),
            run_seq: Some(run.run_seq),
            step_id: Some(step.id.clone()),
            parent_node_idx: Some(run_node_idx),
            is_exec_group: false,
            exec_step_id: None,
        });

        if !overflow_buttons.is_empty() {
            let rail_prefix = if is_last { "    " } else { "│   " };
            let action_row = doc.lines.len();
            let mut act_spans = vec![rails::chrome_span(Span::styled(
                rail_prefix,
                theme.styles.card_rail(),
            ))];
            let mut col = 4usize;
            let mut act_hits = Vec::new();
            let mut drawn_any = false;
            for (lbl, style, act) in overflow_buttons {
                let bw = wrap::width(&lbl);
                let gap = usize::from(drawn_any);
                if col + gap + bw > width {
                    continue;
                }
                if drawn_any {
                    act_spans.push(Span::raw(" "));
                    col += 1;
                }
                if let Some(a) = act {
                    act_hits.push((col, col + bw, a));
                }
                act_spans.push(Span::styled(lbl, style));
                col += bw;
                drawn_any = true;
            }
            if drawn_any {
                doc.push_chrome(Line::from(act_spans));
                for (c0, c1, act) in act_hits {
                    doc.push_inline_action(action_row, c0, c1, act);
                }
            }
        }

        if step_expanded {
            let (sub_prefix, sub_empty, trailing_sep) = if !children.is_empty() {
                if is_last {
                    ("   │ ", "   │", true)
                } else {
                    ("│  │ ", "│  │", true)
                }
            } else if is_last {
                ("    ", "", false)
            } else {
                ("│   ", "│", true)
            };
            let inner_w = width
                .saturating_sub(wrap::width(sub_prefix))
                .max(rails::MIN_WIDTH);
            let mut subdoc = RenderedDoc::default();
            match step.stage {
                StepStage::Trigger => {
                    build_trigger_subdoc(&mut subdoc, step, Some(run), inner_w, false, app);
                }
                StepStage::Route => {
                    build_route_subdoc(&mut subdoc, step, inner_w, None, app);
                }
                StepStage::Execute => {
                    build_execute_subdoc(
                        &mut subdoc,
                        step,
                        Some(&detail.thread),
                        Some(detail),
                        Some(run),
                        inner_w,
                        true,
                        None,
                        app,
                    );
                }
                StepStage::Peer => {
                    build_peer_subdoc(&mut subdoc, step, inner_w, app);
                }
                StepStage::Report if is_alert_step(step) => {
                    build_alert_subdoc(&mut subdoc, step, inner_w, app);
                }
                StepStage::Report => {
                    build_report_subdoc(&mut subdoc, step, Some(detail), inner_w, false, app);
                }
                StepStage::Deliver => {
                    build_deliver_subdoc(&mut subdoc, step, inner_w, true, app);
                }
            }
            splice_step_subdoc_with_prefix(
                doc,
                nodes,
                subdoc,
                sub_prefix,
                sub_empty,
                trailing_sep,
                run.run_seq,
                &step.id,
                Some(step_node_idx),
                None,
                theme,
            );
        } else if running {
            // Subtle live hint row under a collapsed actively executing step.
            let live_act = step_live_activity(app, step);
            let tool_cnt = step_tool_count(app, step);
            if live_act.is_some() || tool_cnt.is_some_and(|c| c > 0) {
                let mut hint_parts = Vec::new();
                if let Some(a) = live_act {
                    hint_parts.push(a.to_owned());
                }
                if let Some(c) = tool_cnt.filter(|&c| c > 0) {
                    hint_parts.push(if c == 1 {
                        "1 tool".to_owned()
                    } else {
                        format!("{c} tools")
                    });
                }
                let rail_ch = if !children.is_empty() {
                    if is_last { "   │" } else { "│  │" }
                } else if is_last {
                    "   "
                } else {
                    "│  "
                };
                let hint_row = doc.lines.len();
                doc.push_chrome(Line::from(vec![
                    Span::styled(rail_ch, theme.styles.card_rail()),
                    Span::styled(
                        format!(
                            "   {} {}",
                            app.spinner_glyph(),
                            single_line_preview(&hint_parts.join(" · "), width.saturating_sub(12))
                        ),
                        theme.styles.meta(),
                    ),
                ]));
                doc.push_inline_action(
                    hint_row,
                    0,
                    width,
                    DetailActionKind::ToggleStepInline {
                        run_seq: run.run_seq,
                        step_id: step.id.clone(),
                    },
                );
            }
        }
    }
}

/// Splices a child [`RenderedDoc`] back into the parent workflow tree document
/// under an arbitrary tree-rail prefix (4-col for top-level steps, 5–7-col for
/// nested Execute/Report/Peer children), preserving spacing, inline actions,
/// Mermaid blocks, `nodes` navigation, and copy-clean `LineChrome`.
#[allow(clippy::too_many_arguments)]
fn splice_step_subdoc_with_prefix(
    parent: &mut RenderedDoc,
    nodes: &mut Vec<FlowNodeItem>,
    subdoc: RenderedDoc,
    rail_prefix: &str,
    empty_rail: &str,
    trailing_separator: bool,
    run_seq: usize,
    step_id: &str,
    parent_node_idx: Option<usize>,
    exec_step_id: Option<&str>,
    theme: &ThemeBundle,
) {
    let prefix_cols = wrap::width(rail_prefix);
    let rail_style = theme.styles.card_rail();
    let empty_rail_line = || -> Line<'static> {
        if empty_rail.is_empty() {
            Line::default()
        } else {
            Line::from(rails::chrome_span(Span::styled(
                empty_rail.to_owned(),
                rail_style,
            )))
        }
    };

    // 1 empty tree-rail breathing row below the expanded step header.
    parent.push_chrome(empty_rail_line());

    let base_row = parent.lines.len();
    let mermaid_offset = parent.mermaid_blocks.len();

    for (sub_row, line) in subdoc.lines.iter().enumerate() {
        let inner_content = subdoc.content_cells(sub_row);
        let is_blank = line.spans.is_empty() || subdoc.is_blank_separator(sub_row);
        let prefix_span = if rail_prefix.trim().is_empty() {
            rails::chrome_span(Span::raw(rail_prefix.to_owned()))
        } else {
            rails::chrome_span(Span::styled(rail_prefix.to_owned(), rail_style))
        };
        let mut new_spans = Vec::with_capacity(line.spans.len() + 1);
        new_spans.push(prefix_span);
        new_spans.extend(line.spans.iter().cloned());
        let spliced_line = Line {
            style: line.style,
            spans: new_spans,
            alignment: line.alignment,
        };
        let shifted_content = if inner_content.is_empty() {
            0..0
        } else {
            let off = prefix_cols as u16;
            (inner_content.start.saturating_add(off))..(inner_content.end.saturating_add(off))
        };
        parent.push_line_with_chrome(
            spliced_line,
            LineChrome {
                content: Some(shifted_content),
                is_blank_separator: is_blank,
            },
        );
    }

    parent.mermaid_blocks.extend(subdoc.mermaid_blocks);
    for (sub_row, sub_midx) in subdoc.mermaid_rows {
        parent
            .mermaid_rows
            .push((base_row + sub_row, mermaid_offset + sub_midx));
    }

    let mut sub_nodes: Vec<FlowNodeItem> = Vec::new();
    for act in subdoc.inline_actions {
        let remapped = match act.action {
            DetailActionKind::OpenMermaid { source, index } => DetailActionKind::OpenMermaid {
                source,
                index: mermaid_offset + index,
            },
            other => other,
        };
        let doc_row = base_row + act.row;
        let col_start = act.col_start + prefix_cols;
        let col_end = act.col_end + prefix_cols;
        parent.push_inline_action(doc_row, col_start, col_end, remapped.clone());

        let node_label = match &remapped {
            DetailActionKind::ToggleToolCard { .. } => Some("Worked group"),
            DetailActionKind::ToggleToolStep { .. } => Some("Tool step"),
            DetailActionKind::ToggleAutomationPrompt { .. } => Some("Automation prompt"),
            DetailActionKind::ToggleUserMessage(_) => Some("User message"),
            DetailActionKind::OpenMermaid { .. } => Some("Mermaid preview"),
            _ => None,
        };
        if let Some(label) = node_label
            && !sub_nodes.iter().any(|n| n.doc_row == doc_row)
        {
            sub_nodes.push(FlowNodeItem {
                doc_row,
                action: remapped,
                label: label.to_owned(),
                run_seq: Some(run_seq),
                step_id: Some(step_id.to_owned()),
                parent_node_idx,
                is_exec_group: false,
                exec_step_id: exec_step_id.map(str::to_owned),
            });
        }
    }
    sub_nodes.sort_by_key(|n| n.doc_row);
    nodes.extend(sub_nodes);

    // 1 empty tree-rail row separating this expanded step from the next sibling.
    if trailing_separator {
        parent.push_chrome(empty_rail_line());
    }
}

fn capitalize_status(s: &str) -> String {
    match s {
        "done" | "handled" | "completed" => "Completed".to_owned(),
        "running" | "active" | "in_progress" => "Running".to_owned(),
        "review" => "Review".to_owned(),
        "paused" => "Paused".to_owned(),
        "ready" => "Ready".to_owned(),
        "ended" | "ended_no_delivery" => "Ended".to_owned(),
        "blocked" => "Blocked".to_owned(),
        "queued" => "Queued".to_owned(),
        "pending" | "waiting" => "Waiting".to_owned(),
        "claimed" => "Routing".to_owned(),
        "failed" => "Failed".to_owned(),
        "alert" => "Alert".to_owned(),
        "unknown" => "Needs Check".to_owned(),
        other => other.to_owned(),
    }
}

/// Strips raw inline Markdown markers (`**`, `__`, `` ` ``, leading `# ` / `> `)
/// for single-line workflow overview step previews without mutating full `detail_text`.
fn clean_inline_markdown_preview(raw: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    for line in raw.lines() {
        let mut t = line.trim();
        if t.is_empty() {
            continue;
        }
        while let Some(rest) = t.strip_prefix('>') {
            t = rest.trim_start();
        }
        let trimmed_hashes = t.trim_start_matches('#');
        if trimmed_hashes.len() < t.len()
            && (trimmed_hashes.is_empty() || trimmed_hashes.starts_with(char::is_whitespace))
        {
            t = trimmed_hashes.trim_start();
        }
        let cleaned = t.replace("**", "").replace("__", "").replace('`', "");
        let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
        if !collapsed.is_empty() {
            parts.push(collapsed);
        }
    }
    parts.join(" ")
}

/// Resolves agent IDs in ` · `-separated Execute step summaries via `agent_names`
/// (`sa-worker`, `sa-helper`, …), falling back to compact `agent #<8-char>` labels.
fn format_execute_summary(agent_names: &HashMap<String, String>, raw: &str) -> String {
    raw.split(" · ")
        .map(|seg| format_agent_label(agent_names, seg.trim()))
        .collect::<Vec<_>>()
        .join(" · ")
}

/// Renders State ②: In-place Node Inspector (left Thread list remains visible!).
fn draw_inspector_pane(
    buf: &mut Buffer,
    area: Rect,
    scrollbar_x: u16,
    narrow_mode: bool,
    insp: &ActiveInspector,
    app: &mut UiApp,
) {
    app.results_doc_cache_key = None;
    app.clear_process_doc_cache();
    let theme = app.theme;
    let doc_rect = draw_inspector_header(buf, area, narrow_mode, insp, app);
    if doc_rect.is_empty() {
        return;
    }

    let doc_w = usize::from(doc_rect.width);
    let mut doc = RenderedDoc::default();
    let detail = app.matching_thread_detail_arc();
    let thread = app.selected_thread_row().cloned();

    let follow_tail = matches!(insp.step.stage, StepStage::Execute | StepStage::Route)
        && detail.as_deref().is_some_and(|d| {
            d.runs
                .iter()
                .find(|r| r.run_seq == insp.run_seq)
                .is_some_and(|r| is_step_running_now(app, d, r, &insp.step))
        });

    let insp_run = detail
        .as_deref()
        .and_then(|d| d.runs.iter().find(|r| r.run_seq == insp.run_seq));

    let insp_unbound_direct = detail
        .as_deref()
        .zip(insp_run)
        .is_some_and(|(d, r)| is_unbound_worker_step_in_context(app, d, r, &insp.step));

    let merged_override = (!insp_unbound_direct)
        .then(|| inspector_session_target(&insp.step))
        .flatten()
        .and_then(|(kind, sid)| app.merged_inspector_transcript(&kind, &sid));

    if !insp_unbound_direct && let Some((kind, sid)) = inspector_session_target(&insp.step) {
        if let Some(cursor) = app.inspector_next_cursor(&kind, &sid) {
            let row = doc.lines.len();
            if app.inspector_loading_older {
                doc.push_chrome(Line::from(vec![
                    Span::raw("  "),
                    Span::styled(
                        format!("{} Loading older history…", app.spinner_glyph()),
                        theme.styles.dim(),
                    ),
                ]));
            } else {
                let btn = "[↑ Load older history]";
                doc.push_chrome(Line::from(vec![
                    Span::raw("  "),
                    Span::styled(btn, theme.styles.accent().add_modifier(Modifier::BOLD)),
                ]));
                doc.push_inline_action(
                    row,
                    2,
                    2 + wrap::width(btn),
                    DetailActionKind::LoadOlderInspector {
                        kind,
                        session_id: sid,
                        cursor,
                    },
                );
            }
            doc.push_blank();
        } else if app.has_loaded_older_inspector(&kind, &sid) {
            doc.push_chrome(Line::from(Span::styled(
                "  ── Beginning of session history ──",
                theme.styles.faint(),
            )));
            doc.push_blank();
        }
    }

    match insp.step.stage {
        StepStage::Execute => {
            build_execute_subdoc(
                &mut doc,
                &insp.step,
                thread.as_ref(),
                detail.as_deref(),
                insp_run,
                doc_w,
                false,
                merged_override.as_ref(),
                app,
            );
        }
        StepStage::Route => {
            build_route_subdoc(&mut doc, &insp.step, doc_w, merged_override.as_ref(), app);
        }
        StepStage::Peer => {
            build_peer_subdoc(&mut doc, &insp.step, doc_w, app);
        }
        StepStage::Report if is_alert_step(&insp.step) => {
            build_alert_subdoc(&mut doc, &insp.step, doc_w, app);
        }
        StepStage::Report => {
            build_report_subdoc(&mut doc, &insp.step, detail.as_deref(), doc_w, true, app);
        }
        StepStage::Trigger => {
            build_trigger_subdoc(&mut doc, &insp.step, insp_run, doc_w, true, app);
        }
        StepStage::Deliver => {
            build_deliver_subdoc(&mut doc, &insp.step, doc_w, false, app);
        }
    }

    doc.set_mermaid_source(MermaidSource::ThreadDetail);
    app.flow_nodes.clear();
    app.results_doc.area = doc_rect;
    app.results_doc.set_doc(doc, follow_tail);
    app.results_doc.render(
        buf,
        doc_rect,
        scrollbar_x,
        follow_tail,
        &theme,
        &mut app.hits,
        HitTarget::ResultsViewport,
    );
}

fn draw_inspector_header(
    buf: &mut Buffer,
    area: Rect,
    narrow: bool,
    insp: &ActiveInspector,
    app: &mut UiApp,
) -> Rect {
    let theme = app.theme;
    let detail_focused = app.flow_focus == FlowFocus::Results;
    let thread = app.selected_thread_row();
    let detail = app.matching_thread_detail();
    let expired = thread.is_some_and(|t| is_helper_step_expired(app, t, &insp.step));

    let back_btn = "[← Flow]";
    let back_w = wrap::width(back_btn) as u16;
    let stage_name = match insp.step.stage {
        StepStage::Trigger => "Trigger",
        StepStage::Route => "Route",
        StepStage::Execute => "Execute",
        StepStage::Peer => "Peer",
        StepStage::Report => "Report",
        StepStage::Deliver => "Deliver",
    };
    let inspector_title = match insp.step.stage {
        StepStage::Report => insp
            .step
            .title
            .strip_prefix("Worker Report · ")
            .unwrap_or(&insp.step.title)
            .to_owned(),
        _ => insp.step.title.clone(),
    };
    let (glyph, gstyle) = if expired {
        ("·", theme.styles.faint())
    } else {
        status_glyph_and_style(&insp.step.status, insp.step.status == "blocked", &theme)
    };
    let status_label = if expired {
        "expired"
    } else {
        insp.step.status.as_str()
    };

    let title_spans = vec![
        Span::styled(
            back_btn.to_owned(),
            theme.styles.accent().add_modifier(Modifier::BOLD),
        ),
        Span::raw("  "),
        Span::styled(format!("{stage_name} · "), theme.styles.meta()),
        Span::styled(inspector_title, theme.styles.bold()),
        Span::raw("  "),
        Span::styled(format!("{glyph} {status_label}"), gstyle),
    ];

    let mut right_links: Vec<(String, Style, HitTarget)> = Vec::new();
    if narrow {
        right_links.push((
            "[← List]".to_owned(),
            theme.styles.accent(),
            HitTarget::FlowBackToList,
        ));
    }
    if matches!(insp.step.stage, StepStage::Trigger | StepStage::Deliver) {
        right_links.push((
            "[Chat ↗]".to_owned(),
            theme.styles.accent(),
            HitTarget::DetailAction(DetailActionKind::OpenChat(insp.step.target_ref.clone())),
        ));
    }
    if insp.step.stage == StepStage::Execute
        && insp.step.target_kind == "helper"
        && insp.step.status == "unknown"
        && let Some(sid) = insp.step.target_ref.clone()
    {
        right_links.push((
            "[Dismiss]".to_owned(),
            theme.styles.warning(),
            HitTarget::DetailAction(DetailActionKind::DismissHelper(sid)),
        ));
    }
    right_links.push((
        "Esc back to flow".to_owned(),
        theme.styles.meta(),
        HitTarget::DetailAction(DetailActionKind::CloseInspector),
    ));

    let row1 = build_inspector_context_row(insp, detail, expired, app);
    let meta_rows = [row1];
    let body = draw_rich_header_with_links(
        buf,
        area,
        title_spans,
        &meta_rows,
        &right_links,
        detail_focused,
        &theme,
        &mut app.hits,
    );

    // Register clickable `[← Flow]` button at left edge of Row 0.
    if area.width >= back_w {
        app.hits.push(
            Rect::new(area.x, area.y, back_w, 1),
            HitTarget::DetailAction(DetailActionKind::CloseInspector),
        );
    }

    body
}

fn build_inspector_context_row(
    insp: &ActiveInspector,
    detail: Option<&ThreadWorkflowDetail>,
    expired: bool,
    app: &UiApp,
) -> Line<'static> {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let step = &insp.step;
    let mut spans: Vec<Span<'static>> = vec![Span::styled(
        format!("Run #{} · ", insp.run_seq),
        theme.styles.meta(),
    )];

    match step.stage {
        StepStage::Execute if step.target_kind == "helper" => {
            spans.push(Span::styled("mem", theme.surface.tag_mem_fg_style()));
            if let Some(member) = step.secondary_ref.as_deref() {
                spans.push(Span::styled(format!(" · {member}"), theme.styles.dim()));
            }
            if let Some(sid) = step.target_ref.as_deref() {
                spans.push(Span::styled(
                    format!(" · session {}", short_id(sid)),
                    theme.styles.meta(),
                ));
                if expired {
                    spans.push(Span::styled(" · expired", theme.styles.faint()));
                } else {
                    append_overlay_telemetry_spans(&mut spans, app, "helper", sid, theme);
                }
            }
        }
        StepStage::Execute => {
            if let Some(sid) = step.target_ref.as_deref() {
                spans.push(Span::styled(
                    format!("session {}", short_id(sid)),
                    theme.styles.meta(),
                ));
                append_overlay_telemetry_spans(&mut spans, app, "worker", sid, theme);
            } else {
                spans.push(Span::styled("session binding…", theme.styles.warning()));
            }
            if let Some(aid) = step.secondary_ref.as_deref() {
                spans.push(Span::styled(
                    format!(" · assignment #{}", short_id(aid)),
                    theme.styles.meta(),
                ));
            }
        }
        StepStage::Route => {
            if let Some(turn) = step.target_ref.as_deref() {
                let clean_turn = turn.strip_prefix("turn:").unwrap_or(turn);
                spans.push(Span::styled(
                    format!("Router turn {}", short_id(clean_turn)),
                    theme.styles.dim(),
                ));
            } else {
                spans.push(Span::styled("Router turn", theme.styles.dim()));
            }
            if let Some(mr) = app.snapshot.router_status.model_reasoning() {
                spans.push(Span::styled(format!(" · {mr}"), theme.styles.meta()));
            }
            if let Some(target_key) = inspector_session_target(step)
                && let Some(u) = app
                    .snapshot
                    .session_transcripts
                    .get(&target_key)
                    .and_then(|t| t.usage_summary.as_ref())
            {
                append_usage_summary_inline_spans(&mut spans, u, theme);
            }
        }
        StepStage::Peer => {
            spans.push(Span::styled(
                format_peer_relation_label(step),
                theme.styles.accent(),
            ));
            if let Some(ts) = step.timestamp_ms {
                spans.push(Span::styled(
                    format!(" · {}", format_time_hhmm(ts, tz)),
                    theme.styles.meta(),
                ));
            }
        }
        StepStage::Report => {
            if let Some(badge) = step.badge.as_deref() {
                let bstyle = if badge.contains("current") {
                    theme.styles.success()
                } else {
                    theme.styles.faint()
                };
                spans.push(Span::styled(badge.to_owned(), bstyle));
            }
            if let Some(dos) = detail.and_then(|d| d.task_dossier.as_ref()) {
                spans.push(Span::styled(
                    format!(
                        " · task #{} (rev {})",
                        short_id(&dos.task.id),
                        dos.task.revision
                    ),
                    theme.styles.meta(),
                ));
            }
            if let Some(ts) = step.timestamp_ms {
                spans.push(Span::styled(
                    format!(" · {}", format_time_hhmm(ts, tz)),
                    theme.styles.meta(),
                ));
            }
        }
        StepStage::Trigger | StepStage::Deliver => {
            if let Some(ts) = step.timestamp_ms {
                spans.push(Span::styled(format_time_hhmm(ts, tz), theme.styles.meta()));
            }
            if !step.summary.trim().is_empty() {
                spans.push(Span::styled(
                    format!(" · {}", single_line_preview(&step.summary, 48)),
                    theme.styles.dim(),
                ));
            }
        }
    }

    Line::from(spans)
}

fn append_overlay_telemetry_spans(
    spans: &mut Vec<Span<'static>>,
    app: &UiApp,
    kind: &str,
    sid: &str,
    theme: &ThemeBundle,
) {
    let ov: Option<&SessionLiveOverlay> = app.snapshot.router_status.session_overlays.get(sid);
    let tr = app
        .snapshot
        .session_transcripts
        .get(&(kind.to_owned(), sid.to_owned()));
    let host_status = ov
        .and_then(|o| o.host_status.as_deref())
        .or_else(|| tr.and_then(|t| t.host_status.as_deref()));
    if let Some(hs) = host_status {
        spans.push(Span::styled(format!(" · {hs}"), theme.styles.dim()));
    }
    let ctx = ov
        .and_then(|o| o.context.as_ref())
        .or_else(|| tr.and_then(|t| t.context.as_ref()));
    if let Some(c) = ctx {
        if let Some(mr) = c.model_reasoning() {
            spans.push(Span::styled(format!(" · {mr}"), theme.styles.meta()));
        }
        if let Some(pct) = c.pct() {
            let used = c.used_tokens.map(format_tokens).unwrap_or_default();
            let win = c.window_tokens.map(format_tokens).unwrap_or_default();
            spans.push(Span::styled(
                format!(" · {used}/{win} ({pct:.0}%)"),
                theme.styles.meta(),
            ));
        }
    }
    if let Some(u) = tr.and_then(|t| t.usage_summary.as_ref()) {
        append_usage_summary_inline_spans(spans, u, theme);
    }
}

fn append_usage_summary_inline_spans(
    spans: &mut Vec<Span<'static>>,
    u: &crate::ui::data::UsageSummary,
    theme: &ThemeBundle,
) {
    let in_toks = if u.total_input_tokens > 0 {
        u.total_input_tokens
    } else {
        u.input_tokens
    };
    let tilde = if u.complete { "" } else { "~" };
    spans.push(Span::styled(
        format!(
            " · {tilde}in {} / out {}",
            format_tokens(in_toks),
            format_tokens(u.output_tokens)
        ),
        theme.styles.meta(),
    ));
    if let Some(pct) = u.cache_hit_pct {
        spans.push(Span::styled(
            format!(" · cache {pct:.1}%"),
            theme.styles.reasoning_rail(),
        ));
    }
}

#[allow(clippy::too_many_arguments)]
fn build_execute_subdoc(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    thread: Option<&ThreadSummaryRow>,
    detail: Option<&ThreadWorkflowDetail>,
    run: Option<&WorkflowRunRow>,
    width: usize,
    inline: bool,
    transcript_override: Option<&SessionTranscript>,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let kind = step.target_kind.as_str();
    let sid = step.target_ref.as_deref();

    if let (Some(d), Some(r)) = (detail, run)
        && is_unbound_worker_step_in_context(app, d, r, step)
    {
        let (rail_style, title_style, status_msg) =
            if matches!(step.badge.as_deref(), Some("failed")) || step.status == "failed" {
                (
                    theme.styles.failure(),
                    theme.styles.failure().add_modifier(Modifier::BOLD),
                    "Delivery failed before Worker turn started.",
                )
            } else if matches!(step.badge.as_deref(), Some("unknown")) || step.status == "unknown" {
                (
                    theme.surface.callout_attn_rail_style(),
                    theme
                        .surface
                        .callout_attn_rail_style()
                        .add_modifier(Modifier::BOLD),
                    "Delivery unconfirmed (unknown receipt) · no Worker turn bound yet.",
                )
            } else if step.badge.as_deref() == Some("waiting_turn") {
                (
                    theme.styles.warning(),
                    theme.styles.warning().add_modifier(Modifier::BOLD),
                    "Queued — accepted by Host, waiting for worker turn…",
                )
            } else if has_earlier_running_worker_step(d, r, step)
                || is_unbound_step_blocked_by_earlier_active_turn(
                    r,
                    step,
                    d,
                    &app.snapshot.router_status,
                )
            {
                (
                    theme.styles.warning(),
                    theme.styles.warning().add_modifier(Modifier::BOLD),
                    "Queued · waiting for active Worker turn to finish.",
                )
            } else {
                (
                    theme.styles.warning(),
                    theme.styles.warning().add_modifier(Modifier::BOLD),
                    "Queued · awaiting Host dispatch and Worker turn binding (not executing yet).",
                )
            };
        let detail_body = step
            .detail_text
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("");
        append_callout(
            doc,
            width,
            status_msg,
            detail_body,
            rail_style,
            title_style,
            theme.styles.dim(),
        );
        return;
    }

    let lookup_target = if inline {
        if let (Some(d), Some(r)) = (detail, run) {
            inline_inspect_session_target_for_run(app, d, r, step)
        } else {
            inline_inspect_session_target(step)
        }
    } else {
        inspector_session_target(step)
    };
    let has_turn_slice = inline
        && kind == "worker"
        && lookup_target
            .as_ref()
            .is_some_and(|(_, sid_key)| sid_key.starts_with("turn:"));
    let expired = thread.is_some_and(|t| is_helper_step_expired(app, t, step));
    let historical_settled_worker = detail
        .zip(run)
        .is_some_and(|(d, r)| is_historical_settled_worker_run(d, r, step));
    let queued_direct_waiting = detail
        .zip(run)
        .is_some_and(|(d, r)| is_unbound_worker_step_in_context(app, d, r, step));
    let reused_in_later_run = !has_turn_slice
        && historical_settled_worker
        && detail
            .zip(run)
            .is_some_and(|(d, r)| worker_reused_in_later_run(d, r, step));

    let transcript = transcript_override.or_else(|| {
        lookup_target
            .as_ref()
            .and_then(|key| app.snapshot.session_transcripts.get(key))
    });

    if kind == "helper" && expired {
        let has_live_items = transcript.is_some_and(|tr| !tr.items.is_empty());
        append_callout(
            doc,
            width,
            "HELPER MEMORY SESSION EXPIRED",
            "Helper memory session expired (host restarted or evicted). New runs on this Thread will auto-dispatch a fresh Helper with preserved context.",
            theme.surface.callout_attn_rail_style(),
            theme
                .surface
                .callout_attn_rail_style()
                .add_modifier(Modifier::BOLD),
            theme.styles.text(),
        );
        if !has_live_items {
            if let Some(snap) = step
                .detail_text
                .as_deref()
                .map(strip_delegation_xml)
                .filter(|s| !s.trim().is_empty())
            {
                doc.push_blank();
                doc.push_chrome(Line::from(Span::styled(
                    "PRESERVED SNAPSHOT",
                    theme.styles.meta().add_modifier(Modifier::BOLD),
                )));
                append_markdown_to_doc(doc, &snap, width, 2, theme.styles.text(), theme);
            } else if let Some(h) = detail.and_then(|d| {
                d.helpers
                    .iter()
                    .find(|h| Some(h.session_id.as_str()) == sid)
            }) && let Some(raw) = h.result_preview.as_deref()
            {
                let cleaned = strip_delegation_xml(raw);
                if !cleaned.trim().is_empty() {
                    doc.push_blank();
                    doc.push_chrome(Line::from(Span::styled(
                        "PRESERVED RESULT",
                        theme.styles.meta().add_modifier(Modifier::BOLD),
                    )));
                    append_markdown_to_doc(doc, &cleaned, width, 2, theme.styles.text(), theme);
                }
            }
            return;
        }
        doc.push_blank();
    }

    if kind == "helper" && step.status == "unknown" {
        append_callout(
            doc,
            width,
            "! HELPER STATE UNKNOWN",
            "Helper execution was interrupted before reporting back. Use [Dismiss] in the header if no longer needed.",
            theme.surface.callout_attn_rail_style(),
            theme
                .surface
                .callout_attn_rail_style()
                .add_modifier(Modifier::BOLD),
            theme.styles.text(),
        );
        doc.push_blank();
    }

    let turn_conflict = step_has_turn_conflict(app, step);
    let step_settled = matches!(
        step.status.as_str(),
        "done"
            | "completed"
            | "paused"
            | "ended"
            | "ended_no_delivery"
            | "failed"
            | "blocked"
            | "cancelled"
            | "dismissed"
            | "expired"
            | "unknown"
            | "queued"
    );
    let is_busy =
        if historical_settled_worker || queued_direct_waiting || step_settled || turn_conflict {
            false
        } else {
            step_matching_overlay(app, step)
                .map(|ov| {
                    is_session_busy(
                        ov.host_status.as_deref(),
                        ov.live_activity.as_deref(),
                        &step.status,
                    )
                })
                .unwrap_or_else(|| matches!(step.status.as_str(), "running" | "active"))
        };

    if turn_conflict {
        doc.push_chrome(Line::from(vec![
            Span::raw("  "),
            Span::styled(
                "Session is running a different Turn (not active for this step)",
                theme.styles.meta(),
            ),
        ]));
        doc.push_blank();
    }

    if let Some(tr) = transcript {
        if reused_in_later_run {
            doc.push_chrome(Line::from(vec![
                Span::raw("  "),
                Span::styled(
                    "Latest worker session log (reused across runs)",
                    theme.styles.meta(),
                ),
            ]));
            doc.push_blank();
        }
        stream::render_session_transcript_into(
            doc,
            tr,
            width,
            is_busy,
            &step.id,
            &app.expanded_tool_cards,
            &app.expanded_tool_steps,
            &app.expanded_auto_prompts,
            &app.expanded_user_messages,
            tz,
            theme,
        );
    }

    let transcript_has_body = transcript.is_some_and(|tr| {
        tr.items.iter().any(|item| {
            matches!(
                &item.kind,
                StreamItemKind::Assistant { text, .. } if !strip_delegation_xml(text).trim().is_empty()
            ) || matches!(&item.kind, StreamItemKind::ToolCall { .. })
        })
    });

    if !transcript_has_body {
        if sid.is_none() {
            doc.push_line(Line::from(Span::styled(
                "◌ Waiting for session to bind…",
                theme.styles.warning(),
            )));
            doc.push_blank();
        } else if !app.snapshot.router_status.connected {
            doc.push_line(Line::from(Span::styled(
                "Live transcript unavailable while Router IPC is offline.",
                theme.styles.dim(),
            )));
            doc.push_blank();
        } else if transcript.is_none() {
            let requested = lookup_target
                .as_ref()
                .is_some_and(|(k, s)| app.is_inspect_target_budgeted(k, s));
            if requested {
                doc.push_line(Line::from(Span::styled(
                    format!("{} Loading session transcript…", app.spinner_glyph()),
                    theme.styles.dim(),
                )));
            } else {
                doc.push_line(Line::from(Span::styled(
                    "Expand limit reached — click [Full ↗] or collapse another step",
                    theme.styles.warning(),
                )));
            }
            doc.push_blank();
        }
        if let Some(detail_txt) = step.detail_text.as_deref().filter(|s| !s.trim().is_empty()) {
            doc.push_chrome(Line::from(Span::styled(
                "DISPATCH / SNAPSHOT",
                theme.styles.meta().add_modifier(Modifier::BOLD),
            )));
            append_markdown_to_doc(doc, detail_txt, width, 2, theme.styles.dim(), theme);
        }
    }

    // Show latest direct message + unconfirmed direct messages for this target.
    if kind == "worker" {
        if let Some(aid) = step.secondary_ref.as_deref() {
            let rotated = sid.is_some_and(|s| is_worker_session_rotated(detail, aid, s));
            if !rotated
                && let Some(w) = detail
                    .and_then(|d| d.task_dossier.as_ref())
                    .and_then(|dos| dos.assignment.as_ref())
                    .filter(|w| w.id == aid)
            {
                append_worker_last_direct(doc, w, sid, width, tz, theme);
            }
            if let Some(wsid) = sid {
                for item in app.unconfirmed_for_target("worker", wsid) {
                    append_unconfirmed_card(doc, &item, width, theme);
                }
                if !rotated && wsid != aid {
                    for item in app.unconfirmed_for_target("worker", aid) {
                        append_unconfirmed_card(doc, &item, width, theme);
                    }
                }
            } else {
                for item in app.unconfirmed_for_target("worker", aid) {
                    append_unconfirmed_card(doc, &item, width, theme);
                }
            }
        } else if let Some(wsid) = sid {
            for item in app.unconfirmed_for_target("worker", wsid) {
                append_unconfirmed_card(doc, &item, width, theme);
            }
        }
    } else if kind == "helper"
        && let Some(hsid) = sid
    {
        if let Some(h) = detail.and_then(|d| d.helpers.iter().find(|h| h.session_id == hsid)) {
            append_helper_last_direct(doc, h, width, tz, theme);
        }
        for item in app.unconfirmed_for_target("helper", hsid) {
            append_unconfirmed_card(doc, &item, width, theme);
        }
    }
}

fn append_worker_last_direct(
    doc: &mut RenderedDoc,
    w: &WorkerFlowRow,
    expected_session_id: Option<&str>,
    width: usize,
    tz: &TimeZone,
    theme: &ThemeBundle,
) {
    if let Some(dm) = &w.last_direct {
        if let (Some(exp), Some(dm_sid)) = (
            expected_session_id.map(str::trim).filter(|s| !s.is_empty()),
            dm.session_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        ) && exp != dm_sid
        {
            return;
        }
        doc.push_blank();
        doc.push_chrome(rails::rail_row(
            theme.styles.user_rail(),
            vec![
                Span::raw(" "),
                Span::styled(
                    "Latest direct message",
                    theme.styles.meta().add_modifier(Modifier::BOLD),
                ),
                Span::styled(format!(" · {}", dm.state), theme.styles.accent()),
                Span::styled(
                    format!(" · {}", format_time_hhmm(dm.created_at, tz)),
                    theme.styles.meta(),
                ),
            ],
            width,
        ));
        doc.push_line(rails::rail_row(
            theme.styles.user_rail(),
            vec![
                Span::raw(" "),
                Span::styled(
                    single_line_preview(&dm.text, width.saturating_sub(4)),
                    theme.styles.text(),
                ),
            ],
            width,
        ));
        if let Some(reply) = dm.reply_text.as_deref().filter(|s| !s.trim().is_empty()) {
            doc.push_line(rails::rail_row(
                theme.styles.accent(),
                vec![
                    Span::raw(" "),
                    Span::styled("↳ ", theme.styles.accent()),
                    Span::styled(
                        single_line_preview(reply, width.saturating_sub(6)),
                        theme.styles.text(),
                    ),
                ],
                width,
            ));
        }
    }
}

fn append_helper_last_direct(
    doc: &mut RenderedDoc,
    h: &HelperFlowRow,
    width: usize,
    tz: &TimeZone,
    theme: &ThemeBundle,
) {
    if let Some(dm) = &h.last_direct {
        doc.push_blank();
        doc.push_chrome(rails::rail_row(
            theme.styles.user_rail(),
            vec![
                Span::raw(" "),
                Span::styled(
                    "Latest direct message",
                    theme.styles.meta().add_modifier(Modifier::BOLD),
                ),
                Span::styled(format!(" · {}", dm.state), theme.styles.accent()),
                Span::styled(
                    format!(" · {}", format_time_hhmm(dm.created_at, tz)),
                    theme.styles.meta(),
                ),
            ],
            width,
        ));
        doc.push_line(rails::rail_row(
            theme.styles.user_rail(),
            vec![
                Span::raw(" "),
                Span::styled(
                    single_line_preview(&dm.text, width.saturating_sub(4)),
                    theme.styles.text(),
                ),
            ],
            width,
        ));
        if let Some(reply) = dm.reply_text.as_deref().filter(|s| !s.trim().is_empty()) {
            doc.push_line(rails::rail_row(
                theme.styles.accent(),
                vec![
                    Span::raw(" "),
                    Span::styled("↳ ", theme.styles.accent()),
                    Span::styled(
                        single_line_preview(reply, width.saturating_sub(6)),
                        theme.styles.text(),
                    ),
                ],
                width,
            ));
        }
    }
}

fn build_route_subdoc(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    width: usize,
    transcript_override: Option<&SessionTranscript>,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    if step.is_ack {
        let ack_text = step
            .detail_text
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&step.summary);
        if !ack_text.trim().is_empty() {
            doc.push_chrome(Line::from(Span::styled(
                "DISPATCH ACK",
                theme.styles.meta().add_modifier(Modifier::BOLD),
            )));
            append_markdown_to_doc(doc, ack_text, width, 2, theme.styles.text(), theme);
            doc.push_blank();
        }
    }
    let expected_sid = inspector_session_target(step).map(|(_, s)| s);
    let transcript = transcript_override.or_else(|| {
        expected_sid.as_deref().and_then(|sid| {
            app.snapshot
                .session_transcripts
                .get(&("router".to_owned(), sid.to_owned()))
        })
    });

    if let Some(tr) = transcript {
        let is_active = app.snapshot.router_status.connected
            && app.snapshot.router_status.state_label() == "routing"
            && step.status == "running";
        stream::render_session_transcript_into(
            doc,
            tr,
            width,
            is_active,
            &step.id,
            &app.expanded_tool_cards,
            &app.expanded_tool_steps,
            &app.expanded_auto_prompts,
            &app.expanded_user_messages,
            tz,
            theme,
        );
    }

    if doc.lines.is_empty() {
        if let Some(sid) = expected_sid.as_deref()
            && app.snapshot.router_status.connected
            && transcript.is_none()
        {
            if app.is_inspect_target_budgeted("router", sid) {
                doc.push_line(Line::from(Span::styled(
                    format!("{} Loading Router turn…", app.spinner_glyph()),
                    theme.styles.dim(),
                )));
            } else {
                doc.push_line(Line::from(Span::styled(
                    "Expand limit reached — click [Full ↗] or collapse another step",
                    theme.styles.warning(),
                )));
            }
            return;
        }
        doc.push_chrome(Line::from(Span::styled(
            "ROUTING SUMMARY",
            theme.styles.meta().add_modifier(Modifier::BOLD),
        )));
        let summary_text = step
            .detail_text
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&step.summary);
        if summary_text.trim().is_empty() {
            doc.push_line(Line::from(Span::styled(
                "No detailed Router turn trace recorded for this step.",
                theme.styles.dim(),
            )));
        } else {
            append_markdown_to_doc(doc, summary_text, width, 2, theme.styles.text(), theme);
        }
    }
}

fn build_report_subdoc(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    detail: Option<&ThreadWorkflowDetail>,
    width: usize,
    include_contract_ref: bool,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let dossier = detail.and_then(|d| d.task_dossier.as_ref());

    let exact_rid = step
        .target_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let matched_report: Option<&ReportRow> = if let Some(rid) = exact_rid {
        detail
            .and_then(|d| d.reports.iter().find(|r| r.id == rid))
            .or_else(|| dossier.and_then(|dos| dos.reports.iter().find(|r| r.id == rid)))
            .or_else(|| {
                detail.and_then(|d| {
                    d.tasks
                        .iter()
                        .filter_map(|t| t.latest_report.as_ref())
                        .find(|r| r.id == rid)
                })
            })
    } else {
        step.secondary_ref
            .as_deref()
            .and_then(|tid| {
                detail.and_then(|d| {
                    d.tasks
                        .iter()
                        .find(|t| t.id == tid)
                        .and_then(|t| t.latest_report.as_ref())
                })
            })
            .or_else(|| dossier.and_then(|dos| dos.reports.first()))
    };
    let missing_exact_report = exact_rid.is_some()
        && matched_report.is_none()
        && step.badge.as_deref() != Some("helper_result");

    if let Some(report) = matched_report
        && step.badge.as_deref() != Some("helper_result")
    {
        let waiting_peer = is_waiting_peer_step(step);
        let (glyph, gstyle, kind_label) = if waiting_peer {
            if step.resolved {
                ("✓", theme.styles.faint(), "waiting peer")
            } else {
                ("⏳", theme.styles.meta(), "waiting peer")
            }
        } else {
            let (g, st) = status_glyph_and_style(&report.kind, report.kind == "blocked", theme);
            (g, st, report.kind.as_str())
        };
        let is_accepted = report.accepted;
        let freshness = if is_accepted {
            Span::styled(
                format!(
                    "(accepted ✓ · rev {})",
                    report
                        .revision
                        .or_else(|| dossier.map(|d| d.task.revision))
                        .unwrap_or(0)
                ),
                theme.styles.success().add_modifier(Modifier::BOLD),
            )
        } else if report.current {
            Span::styled(
                format!(
                    "✓ current (rev {})",
                    report
                        .revision
                        .or_else(|| dossier.map(|d| d.task.revision))
                        .unwrap_or(0)
                ),
                theme.styles.success().add_modifier(Modifier::BOLD),
            )
        } else {
            Span::styled(
                format!(
                    "stale (rev {} ≠ {})",
                    report
                        .revision
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "?".to_owned()),
                    dossier.map(|d| d.task.revision).unwrap_or(0)
                ),
                theme.styles.faint(),
            )
        };
        doc.push_line(rails::rail_row(
            if report.current {
                gstyle
            } else {
                theme.styles.faint()
            },
            vec![
                Span::raw(" "),
                Span::styled(format!("{glyph} Report · {kind_label}  "), gstyle),
                freshness,
                Span::styled(
                    format!(" · {}", format_time_hhmm(report.created_at, tz)),
                    theme.styles.meta(),
                ),
            ],
            width,
        ));
        doc.push_blank();

        doc.push_chrome(Line::from(Span::styled(
            "SUMMARY",
            theme.styles.meta().add_modifier(Modifier::BOLD),
        )));
        append_markdown_to_doc(doc, &report.summary, width, 2, theme.styles.text(), theme);

        let ev_md = format_evidence_markdown(&report.evidence);
        if !ev_md.is_empty() {
            doc.push_blank();
            doc.push_chrome(Line::from(Span::styled(
                "EVIDENCE & VERIFICATION",
                theme.styles.meta().add_modifier(Modifier::BOLD),
            )));
            append_markdown_to_doc(doc, &ev_md, width, 2, theme.styles.dim(), theme);
        }

        if let Some(next) = report.next_step.as_deref().filter(|s| !s.trim().is_empty()) {
            doc.push_blank();
            doc.push_chrome(Line::from(Span::styled(
                "NEXT STEP",
                theme.styles.meta().add_modifier(Modifier::BOLD),
            )));
            append_markdown_to_doc(doc, next, width, 2, theme.styles.text(), theme);
        }
        if let Some(wf) = report
            .waiting_for
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            doc.push_blank();
            doc.push_chrome(Line::from(Span::styled(
                "WAITING FOR",
                if waiting_peer {
                    theme.styles.meta().add_modifier(Modifier::BOLD)
                } else {
                    theme.styles.warning().add_modifier(Modifier::BOLD)
                },
            )));
            append_markdown_to_doc(doc, wf, width, 2, theme.styles.text(), theme);
        }
    } else {
        // Helper Result report or snapshot fallback.
        let hdr = if missing_exact_report {
            "REPORT RESULT (record unavailable)"
        } else {
            "REPORT RESULT"
        };
        doc.push_chrome(Line::from(Span::styled(
            hdr,
            theme.styles.meta().add_modifier(Modifier::BOLD),
        )));
        let raw = step
            .detail_text
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&step.summary);
        let cleaned = strip_delegation_xml(raw);
        let display = if cleaned.trim().is_empty() {
            raw
        } else {
            cleaned.as_str()
        };
        append_markdown_to_doc(doc, display, width, 2, theme.styles.text(), theme);
    }

    // Side reference to Project Task Contract (GOAL + ACCEPTANCE) so user can approve right here.
    if include_contract_ref && let Some(dos) = dossier {
        doc.push_blank();
        doc.push_chrome(Line::from(Span::styled(
            "TASK CONTRACT · GOAL",
            theme.styles.meta().add_modifier(Modifier::BOLD),
        )));
        if !dos.goal.trim().is_empty() {
            append_markdown_to_doc(doc, &dos.goal, width, 2, theme.styles.dim(), theme);
        }
        let acc = format_acceptance_markdown(&dos.acceptance);
        if !acc.is_empty() {
            doc.push_blank();
            doc.push_chrome(Line::from(Span::styled(
                "TASK CONTRACT · ACCEPTANCE",
                theme.styles.meta().add_modifier(Modifier::BOLD),
            )));
            append_markdown_to_doc(doc, &acc, width, 2, theme.styles.dim(), theme);
        }
    }
}

fn build_alert_subdoc(doc: &mut RenderedDoc, step: &WorkflowStepRow, width: usize, app: &UiApp) {
    build_alert_subdoc_inner(doc, step, width, app, false);
}

fn build_alert_subdoc_inner(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    width: usize,
    app: &UiApp,
    compact_card: bool,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let parsed_json: Option<Value> = step
        .detail_text
        .as_deref()
        .map(str::trim)
        .filter(|s| s.starts_with('{'))
        .and_then(|s| serde_json::from_str::<Value>(s).ok());
    let obj = parsed_json.as_ref().and_then(Value::as_object);
    let pick = |k: &str| -> Option<String> {
        obj.and_then(|m| m.get(k))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };

    let outcome = pick("outcome");
    let reason = pick("reason")
        .or_else(|| pick("error"))
        .or_else(|| pick("notice"));
    let turn_id = pick("turn_id").or_else(|| {
        step.run_turn_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });
    let assignment_id = pick("assignment_id").or_else(|| {
        step.parent_executor_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });
    let task_id = pick("task_id").or_else(|| {
        step.secondary_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });

    let rail_style = theme.styles.failure().add_modifier(Modifier::BOLD);
    let mut hdr_spans = if compact_card {
        vec![Span::styled("! Worker Alert", rail_style)]
    } else {
        vec![Span::raw(" "), Span::styled("! Worker Alert", rail_style)]
    };
    if let Some(ref out) = outcome {
        hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
        hdr_spans.push(Span::styled(out.clone(), theme.styles.failure()));
    }
    if let Some(to) = step
        .to_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        hdr_spans.push(Span::styled(format!(" → {to}"), theme.styles.dim()));
    }
    if let Some(ts) = step.timestamp_ms {
        hdr_spans.push(Span::styled(
            format!(" · {}", format_time_hhmm(ts, tz)),
            theme.styles.meta(),
        ));
    }
    if compact_card {
        doc.push_line(Line::from(rails::clip(hdr_spans, width)));
    } else {
        doc.push_line(rails::rail_row(rail_style, hdr_spans, width));
        doc.push_blank();
    }

    let mut push_kv = |label: &str, val: &str| {
        let lead = if compact_card { "" } else { "  " };
        let lead_w = wrap::width(lead);
        let label_text = format!("{label}: ");
        let label_style = theme.styles.meta().add_modifier(Modifier::BOLD);
        let prefix_w = lead_w + wrap::width(&label_text);
        let clean_all = wrap::sanitize(val);
        let trimmed_all = clean_all.trim();
        if trimmed_all.is_empty() {
            return;
        }
        if !trimmed_all.contains('\n') && prefix_w + wrap::width(trimmed_all) <= width {
            let mut spans = Vec::with_capacity(3);
            if !lead.is_empty() {
                spans.push(Span::raw(lead));
            }
            spans.push(Span::styled(label_text, label_style));
            spans.push(Span::styled(trimmed_all.to_owned(), theme.styles.text()));
            doc.push_line(Line::from(spans));
            return;
        }
        if width >= prefix_w + 8 {
            let val_w = width - prefix_w;
            let mut first = true;
            for raw_line in trimmed_all.lines() {
                let t = raw_line.trim();
                if t.is_empty() {
                    continue;
                }
                for wrapped in wrap::wrap(t, val_w) {
                    if wrapped.trim().is_empty() {
                        continue;
                    }
                    let mut spans = Vec::with_capacity(3);
                    if first {
                        if !lead.is_empty() {
                            spans.push(Span::raw(lead));
                        }
                        spans.push(Span::styled(label_text.clone(), label_style));
                        first = false;
                    } else {
                        spans.push(Span::raw(" ".repeat(prefix_w)));
                    }
                    spans.push(Span::styled(wrapped, theme.styles.text()));
                    doc.push_line(Line::from(spans));
                }
            }
        } else {
            let full_w = width.saturating_sub(lead_w).max(1);
            let mut lspans = Vec::with_capacity(2);
            if !lead.is_empty() {
                lspans.push(Span::raw(lead));
            }
            lspans.push(Span::styled(format!("{label}:"), label_style));
            doc.push_line(Line::from(rails::clip(lspans, width)));
            for raw_line in trimmed_all.lines() {
                let t = raw_line.trim();
                if t.is_empty() {
                    continue;
                }
                for wrapped in wrap::wrap(t, full_w) {
                    if wrapped.trim().is_empty() {
                        continue;
                    }
                    let mut spans = Vec::with_capacity(2);
                    if !lead.is_empty() {
                        spans.push(Span::raw(lead));
                    }
                    spans.push(Span::styled(wrapped, theme.styles.text()));
                    doc.push_line(Line::from(spans));
                }
            }
        }
    };

    if let Some(ref out) = outcome {
        push_kv("Outcome", out);
    }
    let summary = step.summary.trim();
    if let Some(ref r) = reason {
        let stripped = summary.trim_end_matches('…').trim_end_matches("...").trim();
        let summary_covered_by_reason = summary.is_empty()
            || summary.starts_with('{')
            || r.as_str() == summary
            || (!stripped.is_empty() && r.starts_with(stripped));
        if !summary_covered_by_reason {
            push_kv("Summary", summary);
        }
        push_kv("Reason", r);
    } else if !summary.is_empty() && !summary.starts_with('{') {
        push_kv("Summary", summary);
    }
    if let Some(ref tid) = turn_id {
        push_kv("Turn", tid);
    }
    if let Some(ref aid) = assignment_id {
        push_kv("Assignment", aid);
    }
    if let Some(tt) = step
        .task_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let task_val = match task_id.as_deref() {
            Some(tid) => format!("{tt} (#{})", short_id(tid)),
            None => tt.to_owned(),
        };
        push_kv("Task", &task_val);
    } else if let Some(ref tid) = task_id {
        push_kv("Task", &format!("#{}", short_id(tid)));
    }

    // Non-JSON plain text detail_text fallback.
    if obj.is_none()
        && let Some(raw) = step
            .detail_text
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != summary)
    {
        doc.push_blank();
        append_markdown_to_doc(doc, raw, width, 2, theme.styles.text(), theme);
    }
}

fn build_peer_subdoc(doc: &mut RenderedDoc, step: &WorkflowStepRow, width: usize, app: &UiApp) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let rel_lbl = format_peer_relation_label(step);
    let mut hdr_spans = vec![
        Span::raw(" "),
        Span::styled(rel_lbl, theme.styles.accent().add_modifier(Modifier::BOLD)),
    ];
    let status_trim = step.status.trim();
    if !status_trim.is_empty() {
        let (sg, sst) = status_glyph_and_style(status_trim, status_trim == "blocked", theme);
        let status_label = if sg.is_empty() || sg == "·" {
            status_trim.to_owned()
        } else {
            format!("{sg} {status_trim}")
        };
        hdr_spans.push(Span::styled(" · ", theme.styles.faint()));
        hdr_spans.push(Span::styled(status_label, sst));
    }
    if let Some(ts) = step.timestamp_ms {
        hdr_spans.push(Span::styled(
            format!(" · {}", format_time_hhmm(ts, tz)),
            theme.styles.meta(),
        ));
    }
    doc.push_line(rails::rail_row(theme.styles.accent(), hdr_spans, width));
    if let Some(peer_task) = step
        .peer_task_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let already_in_rel = step
            .from_label
            .as_deref()
            .is_some_and(|l| l.contains(peer_task))
            || step
                .to_label
                .as_deref()
                .is_some_and(|l| l.contains(peer_task));
        if !already_in_rel {
            let task_preview = single_line_preview(peer_task, width.saturating_sub(10).max(8));
            doc.push_line(rails::rail_row(
                theme.styles.card_rail(),
                vec![
                    Span::raw(" "),
                    Span::styled("Task: ", theme.styles.meta()),
                    Span::styled(task_preview, theme.styles.dim()),
                ],
                width,
            ));
        }
    }
    doc.push_blank();

    let raw = step
        .detail_text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&step.summary);
    let cleaned = strip_delegation_xml(raw);
    let display = if cleaned.trim().is_empty() {
        raw
    } else {
        cleaned.as_str()
    };
    if !display.trim().is_empty() {
        append_markdown_to_doc(doc, display, width, 2, theme.styles.text(), theme);
    }
}

fn build_trigger_subdoc(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    run: Option<&WorkflowRunRow>,
    width: usize,
    include_footer_chat_link: bool,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();

    let raw_text = step
        .detail_text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&step.summary);
    let (scoped, body) = split_scoped_message(raw_text);
    let display_body = if body.trim().is_empty() {
        raw_text
    } else {
        body
    };

    let mut prefix_rows: Vec<Vec<Span<'static>>> = Vec::new();
    if let Some((scope, task_short)) = scoped {
        let label = match task_short {
            Some(short) => format!("↪ {scope} · #{short}"),
            None => format!("↪ {scope}"),
        };
        prefix_rows.push(vec![Span::styled(label, theme.surface.tag_project_style())]);
    }

    let mut meta_parts: Vec<String> = Vec::new();
    if let Some(r) = run {
        if r.user_seq > 0 {
            meta_parts.push(format!("#U{}", r.user_seq));
        }
        meta_parts.push(r.trigger_kind.clone());
    }
    if let Some(ts) = step.timestamp_ms {
        meta_parts.push(format_time_hhmm(ts, tz));
    }
    let meta = meta_parts.join(" · ");

    let card_w = width.max(rails::MIN_WIDTH);
    let opts = UserCardOptions {
        styles: theme.styles,
        width: card_w,
        meta_text: (!meta.is_empty()).then_some(meta.as_str()),
        prefix_rows: &prefix_rows,
        max_collapsed_rows: None,
        expanded: true,
        rail_override: None,
    };
    for line in rails::render_user_card(display_body, &opts, |_, _, _| {}) {
        doc.push_line(line);
    }

    if include_footer_chat_link {
        doc.push_blank();
        let chat_row = doc.lines.len();
        let link = "[Open in Chat ↗]";
        doc.push_line(Line::from(Span::styled(
            link,
            theme.styles.accent().add_modifier(Modifier::BOLD),
        )));
        doc.push_inline_action(
            chat_row,
            0,
            wrap::width(link),
            DetailActionKind::OpenChat(step.target_ref.clone()),
        );
    }
}

fn build_deliver_subdoc(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    width: usize,
    inline: bool,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let raw = step
        .detail_text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&step.summary);
    let cleaned = strip_delegation_xml(raw);
    let display = if cleaned.trim().is_empty() {
        raw
    } else {
        cleaned.as_str()
    };

    append_markdown_to_doc(
        doc,
        display,
        width,
        rails::INSET,
        theme.styles.text(),
        theme,
    );
    doc.ensure_single_blank();

    if inline {
        let sender = match step.target_kind.as_str() {
            "worker" => "worker (direct)",
            "helper" => "helper (direct)",
            _ => "router",
        };
        let meta = match step.timestamp_ms {
            Some(ts) => format!("{sender} · {}", format_time_hhmm(ts, tz)),
            None => sender.to_owned(),
        };
        doc.push_chrome(Line::from(vec![
            Span::raw("  "),
            Span::styled(meta, theme.styles.meta()),
        ]));
    } else {
        let meta_row = doc.lines.len();
        let ts_part = step
            .timestamp_ms
            .map(|ts| format!(" · {}", format_time_hhmm(ts, tz)))
            .unwrap_or_default();
        let open_link = "[Open in Chat ↗]";
        let lead = format!("  delivered{ts_part}  ");
        let lead_w = wrap::width(&lead);
        doc.push_chrome(Line::from(vec![
            Span::styled(lead, theme.styles.meta()),
            Span::styled(open_link, theme.styles.accent()),
        ]));
        doc.push_inline_action(
            meta_row,
            lead_w,
            lead_w + wrap::width(open_link),
            DetailActionKind::OpenChat(step.target_ref.clone()),
        );
    }
}

fn append_unconfirmed_card(
    doc: &mut RenderedDoc,
    item: &UnconfirmedMessage,
    width: usize,
    theme: &ThemeBundle,
) {
    doc.push_blank();
    append_callout(
        doc,
        width,
        &format!(
            "! DELIVERY UNCONFIRMED · {} (NOT AUTO-RESENT)",
            item.target_label
        ),
        &format!(
            "{}\nOriginal UUID {} is preserved so retrying uses the exact same idempotency key.",
            item.error, item.message_id
        ),
        theme.surface.callout_block_rail_style(),
        theme
            .surface
            .callout_block_rail_style()
            .add_modifier(Modifier::BOLD),
        theme.styles.text(),
    );
    doc.push_blank();
    let btn_row = doc.lines.len();
    let retry = "[Retry same ID]";
    let dismiss = "[Dismiss]";
    doc.push_line(Line::from(vec![
        Span::styled(retry, theme.styles.accent().add_modifier(Modifier::BOLD)),
        Span::raw("   "),
        Span::styled(dismiss, theme.styles.dim()),
    ]));
    doc.push_inline_action(
        btn_row,
        0,
        wrap::width(retry),
        DetailActionKind::RetryUnconfirmed(item.message_id.clone()),
    );
    let d_start = wrap::width(retry) + 3;
    doc.push_inline_action(
        btn_row,
        d_start,
        d_start + wrap::width(dismiss),
        DetailActionKind::DismissUnconfirmed(item.message_id.clone()),
    );
    doc.push_blank();
    doc.push_chrome(Line::from(Span::styled(
        "ORIGINAL MESSAGE",
        theme.styles.meta().add_modifier(Modifier::BOLD),
    )));
    append_markdown_to_doc(doc, &item.text, width, 2, theme.styles.text(), theme);
}

/// Draws the right-column docked Composer with 12.5fps 3-tier activity row.
fn draw_docked_composer(
    buf: &mut Buffer,
    dock: Rect,
    above_rows: u16,
    composer_h: u16,
    app: &mut UiApp,
) -> Option<Position> {
    if dock.is_empty() {
        app.composer_area = Rect::default();
        return None;
    }
    let theme = app.theme;
    let target = flow_composer_target(app);
    let focused = app.flow_focus == FlowFocus::Composer;

    let reply_chip = matches!(
        target,
        ComposerTarget::RouterNewThread | ComposerTarget::ThreadFollowUp { .. }
    )
    .then(|| app.reply_target.clone())
    .flatten();
    let conflict_bar = (!app.readonly_board)
        .then(|| {
            app.active_rejected_conflict().map(|(idx, c)| {
                let label = c
                    .reply_target
                    .as_ref()
                    .map(|rt| rt.label.clone())
                    .unwrap_or_else(|| "message".to_owned());
                (idx, label, c.text.clone())
            })
        })
        .flatten();
    let has_chip = reply_chip.is_some() && dock.height >= composer_h.saturating_add(2);
    let has_conflict = conflict_bar.is_some()
        && dock.height
            >= composer_h
                .saturating_add(2)
                .saturating_add(u16::from(has_chip));
    let extra_rows = u16::from(has_chip).saturating_add(u16::from(has_conflict));
    let base_above = above_rows.saturating_sub(extra_rows);
    let target_y = if base_above >= 2 && dock.height > composer_h.saturating_add(extra_rows) {
        dock.y.saturating_add(1)
    } else {
        dock.y
    };
    let mut next_y = target_y.saturating_add(1);
    let conflict_y = if has_conflict {
        let y = next_y.min(dock.bottom());
        next_y = y.saturating_add(1);
        Some(y)
    } else {
        None
    };
    let chip_y = if has_chip {
        let y = next_y.min(dock.bottom());
        next_y = y.saturating_add(1);
        Some(y)
    } else {
        None
    };
    let editor_y = next_y.min(dock.bottom());
    let editor_rect = Rect::new(
        dock.x,
        editor_y,
        dock.width,
        dock.bottom().saturating_sub(editor_y),
    );

    let target_unconf_count = match &target {
        ComposerTarget::RouterNewThread | ComposerTarget::ThreadFollowUp { .. } => app
            .local_unconfirmed
            .iter()
            .filter(|u| u.target_kind == "router")
            .count(),
        ComposerTarget::DirectWorker { assignment_id, .. } => app
            .local_unconfirmed
            .iter()
            .filter(|u| u.target_kind == "worker" && u.target_id == *assignment_id)
            .count(),
        ComposerTarget::DirectHelper { session_id, .. } => app
            .local_unconfirmed
            .iter()
            .filter(|u| u.target_kind == "helper" && u.target_id == *session_id)
            .count(),
        ComposerTarget::Unavailable { .. } => 0,
    };

    if target_y < editor_y && dock.width > 4 {
        let mut right_reserved: u16 = 0;
        if target_unconf_count > 0 {
            let warn = format!("⚠ {target_unconf_count} unconfirmed");
            let ww = (wrap::width(&warn) as u16).min(dock.width);
            if dock.width > ww + 8 {
                let wx = dock.right().saturating_sub(ww);
                buf.set_string(
                    wx,
                    target_y,
                    &warn,
                    theme
                        .surface
                        .warning_on_surface_style()
                        .add_modifier(Modifier::BOLD),
                );
                right_reserved = ww + 2;
            }
        }

        let left_budget = dock.width.saturating_sub(right_reserved);
        let arrow = Span::styled(
            "→ ",
            if focused {
                theme.styles.accent()
            } else {
                theme.styles.meta()
            },
        );
        let label_style = if focused {
            theme.styles.dim()
        } else {
            theme.styles.meta()
        };

        match &target {
            ComposerTarget::RouterNewThread => {
                let rs = &app.snapshot.router_status;
                let spans = if app.router_is_routing() {
                    let mut s = vec![arrow];
                    s.extend(build_working_spans(
                        app.spinner_glyph(),
                        "Router",
                        rs.router_live_activity.as_deref(),
                        Some("routing…"),
                        rs.router_tool_count,
                        rs.router_turn_started_at,
                        app.now_ms,
                        app.display_time_zone(),
                        theme.styles,
                    ));
                    s
                } else {
                    vec![
                        arrow,
                        Span::styled("Message Router · New Thread", label_style),
                    ]
                };
                set_spans_clipped(buf, dock.x, target_y, left_budget, spans);
            }
            ComposerTarget::ThreadFollowUp { title, .. } => {
                let rs = &app.snapshot.router_status;
                let spans = if app.router_is_routing() {
                    let mut s = vec![arrow];
                    s.extend(build_working_spans(
                        app.spinner_glyph(),
                        "Router",
                        rs.router_live_activity.as_deref(),
                        Some("routing…"),
                        rs.router_tool_count,
                        rs.router_turn_started_at,
                        app.now_ms,
                        app.display_time_zone(),
                        theme.styles,
                    ));
                    s
                } else {
                    let title_cap = usize::from(left_budget.saturating_sub(34).max(6));
                    vec![
                        arrow,
                        Span::styled("Trigger next run on this Thread · ↪ ", label_style),
                        Span::styled(single_line_preview(title, title_cap), label_style),
                    ]
                };
                set_spans_clipped(buf, dock.x, target_y, left_budget, spans);
            }
            ComposerTarget::DirectWorker {
                session_id,
                worker_profile,
                ..
            } => {
                let back = " [× Thread]";
                let back_w = wrap::width(back) as u16;
                let text_budget = left_budget.saturating_sub(back_w);
                let mut spans = vec![
                    arrow,
                    Span::styled(format!("Direct to Worker · {worker_profile}"), label_style),
                ];
                if let Some(sid) = session_id.as_deref()
                    && let Some(ov) = app.snapshot.router_status.session_overlays.get(sid)
                    && is_session_busy(
                        ov.host_status.as_deref(),
                        ov.live_activity.as_deref(),
                        "idle",
                    )
                {
                    spans.push(Span::styled(" · ", theme.styles.faint()));
                    spans.extend(build_working_spans(
                        app.spinner_glyph(),
                        "Working",
                        ov.live_activity.as_deref(),
                        None,
                        ov.tool_count,
                        ov.turn_started_at,
                        app.now_ms,
                        app.display_time_zone(),
                        theme.styles,
                    ));
                }
                let written = set_spans_clipped(buf, dock.x, target_y, text_budget, spans);
                let bx = dock.x.saturating_add(written);
                if dock.x.saturating_add(left_budget) >= bx.saturating_add(back_w) {
                    buf.set_string(bx, target_y, back, theme.styles.accent());
                    app.hits.push(
                        Rect::new(bx, target_y, back_w, 1),
                        HitTarget::ComposerClearDirectAgent,
                    );
                }
            }
            ComposerTarget::DirectHelper { session_id, member } => {
                let back = " [× Thread]";
                let back_w = wrap::width(back) as u16;
                let text_budget = left_budget.saturating_sub(back_w);
                let mut spans = vec![
                    arrow,
                    Span::styled("Direct to Helper·", label_style),
                    Span::styled("mem", theme.surface.tag_mem_fg_style()),
                    Span::styled(format!(" · {member}"), label_style),
                ];
                if let Some(ov) = app.snapshot.router_status.session_overlays.get(session_id)
                    && is_session_busy(
                        ov.host_status.as_deref(),
                        ov.live_activity.as_deref(),
                        "idle",
                    )
                {
                    spans.push(Span::styled(" · ", theme.styles.faint()));
                    spans.extend(build_working_spans(
                        app.spinner_glyph(),
                        "Working",
                        ov.live_activity.as_deref(),
                        None,
                        ov.tool_count,
                        ov.turn_started_at,
                        app.now_ms,
                        app.display_time_zone(),
                        theme.styles,
                    ));
                }
                let written = set_spans_clipped(buf, dock.x, target_y, text_budget, spans);
                let bx = dock.x.saturating_add(written);
                if dock.x.saturating_add(left_budget) >= bx.saturating_add(back_w) {
                    buf.set_string(bx, target_y, back, theme.styles.accent());
                    app.hits.push(
                        Rect::new(bx, target_y, back_w, 1),
                        HitTarget::ComposerClearDirectAgent,
                    );
                }
            }
            ComposerTarget::Unavailable { reason } => {
                let spans = vec![
                    Span::styled("! ", theme.styles.failure().add_modifier(Modifier::BOLD)),
                    Span::styled(
                        format!("{reason} · sending disabled (draft preserved)"),
                        theme.styles.warning(),
                    ),
                ];
                set_spans_clipped(buf, dock.x, target_y, left_budget, spans);
            }
        }
    }

    if let (Some(cy), Some((c_idx, label, preview_text))) = (conflict_y, conflict_bar.as_ref())
        && cy < editor_y
        && dock.width > 4
    {
        let (restore_lbl, dismiss_lbl) = if dock.width >= 36 {
            ("[↩ Restore]", "[× Dismiss]")
        } else {
            ("[↩]", "[×]")
        };
        let restore_w = wrap::width(restore_lbl) as u16;
        let dismiss_w = wrap::width(dismiss_lbl) as u16;
        let buttons_w = restore_w.saturating_add(2).saturating_add(dismiss_w);
        let text_budget = dock.width.saturating_sub(buttons_w.saturating_add(2));
        let lead = format!("! Rejected draft ({label})");
        let mut spans = vec![Span::styled(
            lead.clone(),
            theme.styles.warning().add_modifier(Modifier::BOLD),
        )];
        if !preview_text.trim().is_empty() && usize::from(text_budget) > wrap::width(&lead) + 5 {
            let prev_budget = usize::from(text_budget)
                .saturating_sub(wrap::width(&lead) + 4)
                .max(4);
            spans.push(Span::styled(
                format!(": \"{}\"", single_line_preview(preview_text, prev_budget)),
                theme.styles.dim(),
            ));
        }
        let written = if text_budget > 0 {
            set_spans_clipped(buf, dock.x, cy, text_budget, spans)
        } else {
            0
        };
        let rx = if text_budget > 0
            && dock
                .x
                .saturating_add(written)
                .saturating_add(2)
                .saturating_add(buttons_w)
                <= dock.right()
        {
            dock.x.saturating_add(written).saturating_add(2)
        } else {
            dock.right().saturating_sub(buttons_w)
        };
        if rx >= dock.x && rx.saturating_add(restore_w) <= dock.right() {
            buf.set_string(
                rx,
                cy,
                restore_lbl,
                theme.styles.accent().add_modifier(Modifier::BOLD),
            );
            app.hits.push(
                Rect::new(rx, cy, restore_w, 1),
                HitTarget::ComposerRestoreRejectedConflict(*c_idx),
            );
        }
        let dx = rx.saturating_add(restore_w).saturating_add(2);
        if dx >= dock.x && dx.saturating_add(dismiss_w) <= dock.right() {
            buf.set_string(dx, cy, dismiss_lbl, theme.styles.dim());
            app.hits.push(
                Rect::new(dx, cy, dismiss_w, 1),
                HitTarget::ComposerDismissRejectedConflict(*c_idx),
            );
        }
    }

    if let (Some(cy), Some(rt)) = (chip_y, reply_chip.as_ref())
        && cy < editor_y
        && dock.width > 4
    {
        let close_lbl = "[×]";
        let close_w = wrap::width(close_lbl) as u16;
        let text_budget = dock.width.saturating_sub(close_w + 2);
        let lead = format!("↩ Reply to {}", rt.label);
        let mut spans = vec![Span::styled(
            lead.clone(),
            theme.styles.accent().add_modifier(Modifier::BOLD),
        )];
        if !rt.preview.trim().is_empty() {
            let prev_budget = usize::from(text_budget)
                .saturating_sub(wrap::width(&lead) + 4)
                .max(4);
            if usize::from(text_budget) > wrap::width(&lead) + 5 {
                spans.push(Span::styled(
                    format!(": \"{}\"", single_line_preview(&rt.preview, prev_budget)),
                    theme.styles.dim(),
                ));
            }
        }
        let written = set_spans_clipped(buf, dock.x, cy, text_budget, spans);
        let close_x = dock.x.saturating_add(written).saturating_add(2);
        if close_x.saturating_add(close_w) <= dock.right() {
            buf.set_string(close_x, cy, close_lbl, theme.styles.accent());
            app.hits.push(
                Rect::new(close_x, cy, close_w, 1),
                HitTarget::ComposerClearReply,
            );
        } else if dock.width >= close_w {
            let rx = dock.right().saturating_sub(close_w);
            buf.set_string(rx, cy, close_lbl, theme.styles.accent());
            app.hits
                .push(Rect::new(rx, cy, close_w, 1), HitTarget::ComposerClearReply);
        }
    }

    app.composer_area = editor_rect;
    app.hits.push(editor_rect, HitTarget::ComposerArea);
    let placeholder = match &target {
        ComposerTarget::RouterNewThread => {
            if focused {
                "Message Router · New Thread… · enter send · shift+enter newline"
            } else {
                "Message Router · New Thread… (tab or click)"
            }
        }
        ComposerTarget::ThreadFollowUp { .. } => {
            if focused {
                "Trigger next run on this Thread… · enter send · shift+enter newline"
            } else {
                "Trigger next run on this Thread… (tab or click)"
            }
        }
        ComposerTarget::DirectWorker { .. } => {
            if focused {
                "Message this Worker directly… · enter send"
            } else {
                "Message this Worker directly… (tab or click)"
            }
        }
        ComposerTarget::DirectHelper { .. } => {
            if focused {
                "Follow up with this memory Helper… · enter send"
            } else {
                "Follow up with this memory Helper… (tab or click)"
            }
        }
        ComposerTarget::Unavailable { .. } => {
            "Target unavailable — sending disabled while draft is preserved"
        }
    };

    let caret = composer::draw_with_placeholder(
        buf,
        editor_rect,
        &app.composer,
        theme.styles,
        placeholder,
        !focused,
    );
    if !editor_rect.is_empty() {
        let rail_style = if focused {
            theme.styles.accent()
        } else {
            theme.styles.card_rail()
        };
        for row in editor_rect.y..editor_rect.bottom() {
            buf.set_string(editor_rect.x, row, rails::RAIL, rail_style);
        }
    }
    focused.then_some(caret).flatten()
}

/// Draws the real-time `/` slash command autocomplete palette directly above
/// the docked Composer (up to 8 visible rows + 1 top header/rule row, matching
/// native `minicore-tui` style).
fn draw_slash_palette(buf: &mut Buffer, detail_rect: Rect, app: &mut UiApp) {
    app.slash_palette_area = Rect::default();
    if detail_rect.is_empty() || detail_rect.height < 2 {
        return;
    }
    let matches = app.slash_palette_matches();
    if matches.is_empty() {
        return;
    }

    const MAX_VISIBLE: usize = 8;
    let total = matches.len();
    let sel = app.slash_palette_selected.min(total - 1);
    app.slash_palette_selected = sel;

    let max_body_rows = usize::from(detail_rect.height.saturating_sub(1)).min(MAX_VISIBLE);
    if max_body_rows == 0 {
        return;
    }
    let vis_rows = total.min(max_body_rows);
    let mut scroll = app.slash_palette_scroll.min(total.saturating_sub(vis_rows));
    if sel < scroll {
        scroll = sel;
    } else if sel >= scroll + vis_rows {
        scroll = sel + 1 - vis_rows;
    }
    app.slash_palette_scroll = scroll;

    let popup_h = (vis_rows as u16).saturating_add(1);
    let popup_y = detail_rect.bottom().saturating_sub(popup_h);
    let popup_rect = Rect::new(detail_rect.x, popup_y, detail_rect.width, popup_h);
    app.slash_palette_area = popup_rect;
    // Register full-rectangle mask BEFORE item rows so clicks on the header rule or
    // padding never fall through to underlying RESULTS/PROCESS action buttons.
    app.hits.push(popup_rect, HitTarget::SlashPaletteMask);

    let theme = app.theme;
    // Clear background cells inside popup so underlying text never bleeds through.
    for y in popup_rect.y..popup_rect.bottom() {
        for x in popup_rect.x..popup_rect.right() {
            if let Some(cell) = buf.cell_mut((x, y)) {
                cell.set_symbol(" ");
                cell.set_style(theme.styles.text());
            }
        }
    }

    // Row 0 of palette: top rule with title + match counter (`sel+1/total`).
    chrome::draw_rule(
        buf,
        popup_rect.x,
        popup_rect.y,
        popup_rect.width,
        true,
        theme.styles,
    );
    let hdr_left = " Slash commands ";
    let hdr_right = format!(" {}/{total} · ↑↓ Tab Enter Esc ", sel + 1);
    let lw = wrap::width(hdr_left) as u16;
    let rw = wrap::width(&hdr_right) as u16;
    if popup_rect.width > lw + 4 {
        buf.set_string(
            popup_rect.x + 2,
            popup_rect.y,
            hdr_left,
            theme.styles.accent().add_modifier(Modifier::BOLD),
        );
    }
    if popup_rect.width > lw + rw + 6 {
        let rx = popup_rect.right().saturating_sub(rw + 1);
        buf.set_string(rx, popup_rect.y, &hdr_right, theme.styles.meta());
    }

    let cmd_col_w = usize::from(popup_rect.width).clamp(14, 28);
    for (vis_idx, match_idx) in (scroll..scroll + vis_rows).enumerate() {
        let spec = matches[match_idx];
        let y = popup_rect.y + 1 + vis_idx as u16;
        let is_sel = match_idx == sel;
        let row_rect = Rect::new(popup_rect.x, y, popup_rect.width, 1);

        let name_str = format!("/{}", spec.name);
        let args_str = if spec.args.is_empty() {
            String::new()
        } else {
            format!(" {}", spec.args)
        };
        let name_w = wrap::width(&name_str);
        let args_budget = cmd_col_w.saturating_sub(3 + name_w);
        let args_clip = if args_budget > 0 && !args_str.is_empty() {
            single_line_preview(&args_str, args_budget)
        } else {
            String::new()
        };
        let left_used = 2 + name_w + wrap::width(&args_clip);
        let pad = cmd_col_w.saturating_sub(left_used).max(1);
        let desc_budget = usize::from(popup_rect.width).saturating_sub(left_used + pad + 1);
        let desc_clip = single_line_preview(spec.description, desc_budget);

        let spans = vec![
            Span::raw("  "),
            Span::styled(name_str, theme.styles.accent().add_modifier(Modifier::BOLD)),
            Span::styled(args_clip, theme.styles.meta()),
            Span::raw(" ".repeat(pad)),
            Span::styled(desc_clip, theme.styles.dim()),
        ];
        let line = Line::from(rails::clip(spans, usize::from(popup_rect.width)));
        buf.set_line(popup_rect.x, y, &line, popup_rect.width);

        if is_sel {
            buf.set_style(row_rect, theme.styles.selection());
            let rail_style = theme
                .styles
                .selection()
                .patch(theme.styles.accent().add_modifier(Modifier::BOLD));
            buf.set_string(popup_rect.x, y, rails::RAIL, rail_style);
        }
        app.hits
            .push(row_rect, HitTarget::SlashPaletteItem(match_idx));
    }
}

pub fn format_acceptance_markdown(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.trim().to_owned(),
        Value::Array(items) => items
            .iter()
            .filter_map(|v| match v {
                Value::String(s) if !s.trim().is_empty() => Some(format!("- {}", s.trim())),
                other if !other.is_null() => Some(format!("- {other}")),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        other => other.to_string(),
    }
}

fn format_evidence_markdown(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.trim().to_owned(),
        Value::Array(items) => items
            .iter()
            .filter_map(|v| match v {
                Value::String(s) if !s.trim().is_empty() => Some(format!("- `{}`", s.trim())),
                Value::Object(map) => {
                    let parts: Vec<String> = map
                        .iter()
                        .filter_map(|(k, val)| {
                            let s = match val {
                                Value::String(s) => s.trim().to_owned(),
                                Value::Null => return None,
                                other => other.to_string(),
                            };
                            (!s.is_empty()).then(|| format!("**{k}**: {s}"))
                        })
                        .collect();
                    (!parts.is_empty()).then(|| format!("- {}", parts.join(" · ")))
                }
                other if !other.is_null() => Some(format!("- {other}")),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Object(map) => map
            .iter()
            .filter_map(|(k, val)| {
                if val.is_null() {
                    return None;
                }
                let formatted = match val {
                    Value::String(s) => s.trim().to_owned(),
                    Value::Array(arr) => arr
                        .iter()
                        .filter_map(|v| v.as_str().map(|s| format!("`{}`", s.trim())))
                        .collect::<Vec<_>>()
                        .join(", "),
                    other => other.to_string(),
                };
                (!formatted.is_empty()).then(|| format!("- **{k}**: {formatted}"))
            })
            .collect::<Vec<_>>()
            .join("\n"),
        other => other.to_string(),
    }
}
