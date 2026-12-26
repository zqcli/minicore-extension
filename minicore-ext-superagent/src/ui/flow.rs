//! Unified V8 `Threads` workspace:
//! - Left column: searchable unified Thread inbox with permanently pinned
//!   `◎ Chat · All Messages` at Rows 2–3 above `All | Attn | Proj | Ad-hoc`
//!   and constant 2-row Thread items.
//! - Right column:
//!   - When pinned `Chat` is selected: full native `chat.rs` stream + search.
//!   - When a Thread is selected: Workflow Overview with 1:1 native `minicore-tui`
//!     in-place tree expansion for all 5 stages (`Trigger`, `Route`, `Execute`,
//!     `Report`, `Deliver`) and optional `[Full ↗]` focus inspector for long
//!     `Route`/`Execute` transcripts.
//! - Bottom docked Composer: always binds to `ThreadFollowUp` on a Thread
//!   (with `[Project: scope]` scoping), `RouterNewThread` on pinned `Chat`, or
//!   `DirectWorker` / `DirectHelper` when explicitly activated via `[Direct]`
//!   (with one-click `[× Thread]` return).

use jiff::tz::TimeZone;
use minicore_ui_kit::chrome;
use minicore_ui_kit::composer::{self, MIN_ROWS};
use minicore_ui_kit::rails::{self, UserCardOptions};
use minicore_ui_kit::split;
use minicore_ui_kit::wrap;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use serde_json::Value;

use crate::store::{
    HelperFlowRow, ReportRow, StepStage, TaskDossier, ThreadKind, ThreadSummaryRow,
    ThreadWorkflowDetail, WorkerFlowRow, WorkflowRunRow, WorkflowStepRow,
};
use crate::ui::app::{FlowFocus, UiApp, UnconfirmedMessage};
use crate::ui::chat;
use crate::ui::data::{
    SessionLiveOverlay, StreamItemKind, build_working_spans, is_session_busy,
    thread_priority_bucket,
};
use crate::ui::layout::{
    DetailActionKind, HitMap, HitTarget, LineChrome, RenderedDoc, ThemeBundle, append_callout,
    append_markdown_to_doc, format_duration_ms, format_relative_time, format_time_hhmm,
    format_tokens, format_ttl_remaining, set_spans_clipped, set_text_clipped, short_id,
    single_line_preview, split_scoped_message, status_glyph_and_style, strip_delegation_xml,
};
use crate::ui::stream;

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
    pub title: String,
    pub subtitle: String,
    pub subtitle_prefix: Option<(String, Style)>,
    pub glyph: &'static str,
    pub glyph_style: Style,
    pub right_badge: Option<(String, Style)>,
    pub search_haystack: String,
}

/// Interactive row inside the Workflow Overview canvas navigable with `↑`/`↓`/`Enter`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowNodeItem {
    pub doc_row: usize,
    pub action: DetailActionKind,
    pub label: String,
    pub run_seq: Option<usize>,
    pub step_id: Option<String>,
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
        "expired" | "dismissed" | "cancelled" | "failed"
    ) {
        return true;
    }
    if matches!(
        step.badge.as_deref(),
        Some("expired" | "dismissed" | "closed" | "evicted")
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
                "expired" | "evicted" | "closed" | "dismissed" | "ended" | "missing" | "deleted"
            )
        }) {
            return true;
        }
        if ov.context_error.as_deref().is_some_and(|err| {
            let low = err.to_ascii_lowercase();
            low.contains("not found")
                || low.contains("unknown session")
                || low.contains("no such session")
                || low.contains("closed")
                || low.contains("expired")
                || low.contains("evicted")
                || low.contains("gone")
        }) {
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
        && tr.error.as_deref().is_some_and(|err| {
            let low = err.to_ascii_lowercase();
            low.contains("expired")
                || low.contains("evicted")
                || low.contains("not found")
                || low.contains("unknown helper")
                || low.contains("closed")
        })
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
        Some("ended" | "failed" | "cancelled" | "dismissed" | "expired")
    ) {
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
                "ended" | "closed" | "expired" | "dismissed" | "failed"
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

/// Returns `true` when a workflow step is actively executing right now (drives Braille spinner).
pub fn is_step_running_now(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    step: &WorkflowStepRow,
) -> bool {
    match step.stage {
        StepStage::Route => {
            step.status == "running"
                || (app.snapshot.router_status.connected
                    && app.snapshot.router_status.state_label() == "routing"
                    && detail.runs.last().is_some_and(|r| r.run_seq == run.run_seq)
                    && matches!(run.status.as_str(), "running" | "pending" | "claimed"))
        }
        StepStage::Execute => {
            if step.target_kind == "helper" && is_helper_step_expired(app, &detail.thread, step) {
                return false;
            }
            if let Some(sid) = step.target_ref.as_deref()
                && let Some(ov) = app.snapshot.router_status.session_overlays.get(sid)
            {
                return is_session_busy(
                    ov.host_status.as_deref(),
                    ov.live_activity.as_deref(),
                    &step.status,
                );
            }
            matches!(step.status.as_str(), "running" | "active" | "dispatched")
        }
        _ => matches!(step.status.as_str(), "running" | "active" | "dispatched"),
    }
}

/// Computes the active Composer target based on current mode, Thread, and Node Inspector.
pub fn flow_composer_target(app: &UiApp) -> ComposerTarget {
    if app.all_chat_selected {
        return ComposerTarget::RouterNewThread;
    }

    let detail = app.matching_thread_detail();
    let thread = app.selected_thread_row();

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
            let worker_profile = detail
                .and_then(|d| d.task_dossier.as_ref())
                .and_then(|dos| dos.assignment.as_ref())
                .filter(|w| w.id == aid)
                .map(|w| w.worker_profile.clone())
                .unwrap_or_else(|| insp.step.title.clone());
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
    if let Some(da) = app.active_direct_agent.as_ref()
        && let Some(t) = thread
        && da.thread_id == t.id
    {
        let step_live = detail.is_some_and(|d| {
            d.runs.iter().flat_map(|r| r.steps.iter()).any(|s| {
                if s.stage != StepStage::Execute || s.target_kind != da.target_kind {
                    return false;
                }
                if da.target_kind == "worker" {
                    let matches_id = s.secondary_ref.as_deref() == Some(da.target_id.as_str())
                        || (da.session_id.is_some() && s.target_ref == da.session_id);
                    matches_id && is_worker_step_live(app, detail, s)
                } else {
                    s.target_ref.as_deref() == Some(da.target_id.as_str())
                        && !is_helper_step_expired(app, t, s)
                }
            })
        });
        if step_live {
            if da.target_kind == "worker" {
                return ComposerTarget::DirectWorker {
                    assignment_id: da.target_id.clone(),
                    session_id: da.session_id.clone(),
                    worker_profile: da.label.clone(),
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
                title,
                subtitle: "Unconfirmed · not auto-resent".to_owned(),
                subtitle_prefix: None,
                glyph: "!",
                glyph_style: theme.styles.failure().add_modifier(Modifier::BOLD),
                right_badge: Some((rel, theme.styles.failure())),
                search_haystack: haystack,
            });
        }
    }

    // 2. Bucket threads by priority (`needs_you` -> `active` -> `pinned` -> rest).
    let mut buckets: [Vec<FlowListEntry>; 4] = Default::default();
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
        buckets[bucket].push(format_thread_entry(thread, app.now_ms, tz, theme));
    }
    for bucket in buckets {
        body.extend(bucket);
    }

    let needle = app.list_filter.trim().to_ascii_lowercase();
    if !needle.is_empty() {
        body.retain(|e| e.search_haystack.contains(&needle));
    }
    out.extend(body);
    out
}

fn format_thread_entry(
    thread: &ThreadSummaryRow,
    now_ms: i64,
    tz: &TimeZone,
    theme: &ThemeBundle,
) -> FlowListEntry {
    let (glyph, glyph_style) = if thread.needs_you && thread.status == "blocked" {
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

    let (title, subtitle_prefix, subtitle) = match thread.kind {
        ThreadKind::Project => {
            let scope = thread
                .scope
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let title = match scope {
                Some(sc) => {
                    let lower_t = thread.title.to_ascii_lowercase();
                    let lower_sc = sc.to_ascii_lowercase();
                    if lower_t.starts_with(&lower_sc) {
                        thread.title.clone()
                    } else {
                        format!("{sc} · {}", thread.title)
                    }
                }
                None => thread.title.clone(),
            };
            let prefix = if thread.pinned {
                ("★ Proj".to_owned(), theme.surface.tag_project_style())
            } else {
                ("Proj".to_owned(), theme.surface.tag_project_style())
            };
            let mid = if !thread.executor_label.trim().is_empty()
                && thread.executor_label != thread.status
            {
                format!("{} · {}", thread.status, thread.executor_label)
            } else {
                thread.status.clone()
            };
            (title, Some(prefix), format!("{mid} · {runs_label}"))
        }
        ThreadKind::Adhoc => {
            let raw_exec = thread.executor_label.trim();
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
                "★ pinned".to_owned()
            } else if let Some(exp) = thread.expires_at {
                format_ttl_remaining(exp, now_ms)
            } else {
                runs_label
            };
            (
                thread.title.clone(),
                Some(("mem".to_owned(), theme.surface.tag_mem_fg_style())),
                format!("{exec} · {tail}"),
            )
        }
    };

    let haystack = format!(
        "{} {} {} {} {} {} #u{} #u{} {}",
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
    )
    .to_ascii_lowercase();

    FlowListEntry {
        key: FlowItemKey::Thread(thread.id.clone()),
        title,
        subtitle,
        subtitle_prefix,
        glyph,
        glyph_style,
        right_badge: Some((rel_time, theme.styles.meta())),
        search_haystack: haystack,
    }
}

/// Renders the unified `Threads` split workspace inside `body`.
pub fn draw_flow(
    buf: &mut Buffer,
    body: Rect,
    scrollbar_x: u16,
    app: &mut UiApp,
) -> Option<Position> {
    if body.is_empty() || body.height < 5 {
        app.composer_area = Rect::default();
        return None;
    }
    let theme = app.theme;
    let wide = body.width >= crate::ui::layout::WIDE_BREAKPOINT;
    let detail_focused = matches!(app.flow_focus, FlowFocus::Detail | FlowFocus::Composer);

    if wide {
        let list_w = split::list_column_width(body.width);
        let right_w = body.width.saturating_sub(list_w + 3);
        let composer_h = desired_composer_rows(&app.composer, right_w, body.height);
        let above_rows: u16 = if body.height >= composer_h.saturating_add(6) {
            2
        } else {
            1
        };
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
            draw_right_pane(buf, detail_rect, scrollbar_x, false, app);
            let dock_y = detail_rect.bottom();
            let dock_h = body.bottom().saturating_sub(dock_y);
            let dock_rect = Rect::new(detail_rect.x, dock_y, detail_rect.width, dock_h);
            return draw_docked_composer(buf, dock_rect, above_rows, composer_h, app);
        }
        app.composer_area = Rect::default();
        None
    } else {
        let show_detail = app.narrow_detail_open || detail_focused;
        if show_detail {
            let composer_h = desired_composer_rows(&app.composer, body.width, body.height);
            let above_rows: u16 = if body.height >= composer_h.saturating_add(6) {
                2
            } else {
                1
            };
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
            draw_right_pane(buf, detail_rect, scrollbar_x, true, app);
            draw_docked_composer(buf, dock_rect, above_rows, composer_h, app)
        } else {
            app.composer_area = Rect::default();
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
    let theme = app.theme;
    let filter_focused = app.flow_focus == FlowFocus::ListFilter;
    let list_focused = matches!(app.flow_focus, FlowFocus::List | FlowFocus::ListFilter);

    // Row 0: `/ filter threads…`
    let filter_line = chrome::filter_line(
        &app.list_filter,
        "filter threads…",
        filter_focused,
        usize::from(area.width),
        theme.styles,
    );
    buf.set_line(area.x, area.y, &filter_line, area.width);
    app.hits.push(
        Rect::new(area.x, area.y, area.width, 1),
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
    if list_body.is_empty() {
        return;
    }

    let thread_entries = if entries.len() > 1 {
        &entries[1..]
    } else {
        &[]
    };
    if thread_entries.is_empty() {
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

    let selected_idx = thread_entries
        .iter()
        .position(|entry| entry_is_selected(app, &entry.key));
    let (first, slots) = split::list_window(
        selected_idx,
        thread_entries.len(),
        usize::from(list_body.height),
        2,
        app.list_first,
    );
    app.list_first = first;

    for (slot, sub_idx) in (first..thread_entries.len()).take(slots).enumerate() {
        let y = list_body.y.saturating_add((slot * 2) as u16);
        let avail_h = list_body.bottom().saturating_sub(y).min(2);
        if avail_h == 0 {
            break;
        }
        let entry = &thread_entries[sub_idx];
        let selected = entry_is_selected(app, &entry.key);
        let item_rect = Rect::new(list_body.x, y, list_body.width, avail_h);
        // Global index in `entries` is `sub_idx + 1` (index 0 is pinned `AllChat`).
        app.hits
            .push(item_rect, HitTarget::FlowListRow(sub_idx + 1));
        draw_sidebar_item(buf, item_rect, entry, selected, &theme);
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
        chat::draw_chat_pane(buf, area, scrollbar_x, narrow_mode, app);
    } else if let Some(insp) = app.inspector.clone() {
        draw_inspector_pane(buf, area, scrollbar_x, narrow_mode, &insp, app);
    } else {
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

/// Renders State ①: Thread Workflow Overview (3-row borderless header + chronological Runs).
fn draw_overview_pane(
    buf: &mut Buffer,
    area: Rect,
    scrollbar_x: u16,
    narrow_mode: bool,
    app: &mut UiApp,
) {
    let theme = app.theme;
    let doc_rect = draw_overview_header(buf, area, narrow_mode, app);
    if doc_rect.is_empty() {
        return;
    }

    let doc_w = usize::from(doc_rect.width);
    let mut doc = RenderedDoc::default();
    let mut nodes: Vec<FlowNodeItem> = Vec::new();
    let mut follow_tail = false;

    if let Some(unconf) = app.selected_unconfirmed().cloned() {
        append_unconfirmed_card(&mut doc, &unconf, doc_w, &theme);
    } else if let Some(detail) = app.matching_thread_detail().cloned() {
        follow_tail = detail.thread.active;
        build_workflow_overview_doc(&mut doc, &mut nodes, &detail, doc_w, app);
    } else if let Some(thread) = app.selected_thread_row().cloned() {
        doc.push_line(Line::from(Span::styled(
            format!("{} · {}", thread.title, thread.status),
            theme.styles.text(),
        )));
        doc.push_blank();
        doc.push_line(Line::from(Span::styled(
            "Loading workflow details…",
            theme.styles.dim(),
        )));
    } else {
        doc.push_line(Line::from(Span::styled(
            "Select a Thread on the left or send a message below to start a new Thread.",
            theme.styles.dim(),
        )));
    }

    app.flow_nodes = nodes;
    if !app.flow_nodes.is_empty() {
        if app.selected_flow_node >= app.flow_nodes.len() {
            app.selected_flow_node = app.flow_nodes.len() - 1;
        }
        if app.flow_focus == FlowFocus::Detail {
            let row = app.flow_nodes[app.selected_flow_node].doc_row;
            doc.highlighted_row = Some(row);
        }
    } else {
        app.selected_flow_node = 0;
    }

    app.detail_doc.area = doc_rect;
    app.detail_doc.set_doc(doc, follow_tail);
    if app.ensure_selected_node_visible {
        app.ensure_selected_node_visible = false;
        if let Some(node) = app.flow_nodes.get(app.selected_flow_node) {
            let h = usize::from(doc_rect.height).max(1);
            if node.doc_row < app.detail_doc.scroll_top {
                app.detail_doc.scroll_top = node.doc_row.saturating_sub(1);
                app.detail_doc.following = false;
            } else if node.doc_row >= app.detail_doc.scroll_top + h {
                app.detail_doc.scroll_top = node
                    .doc_row
                    .saturating_add(2)
                    .saturating_sub(h)
                    .min(app.detail_doc.max_scroll());
                app.detail_doc.following = app.detail_doc.scroll_top >= app.detail_doc.max_scroll();
            }
        }
    }

    app.detail_doc.render(
        buf,
        doc_rect,
        scrollbar_x,
        follow_tail,
        &theme,
        &mut app.hits,
        HitTarget::DetailViewport,
    );
}

fn draw_overview_header(buf: &mut Buffer, area: Rect, narrow: bool, app: &mut UiApp) -> Rect {
    let theme = app.theme;
    let detail_focused = app.flow_focus == FlowFocus::Detail;
    let composer_focused = app.flow_focus == FlowFocus::Composer;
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
            detail_focused,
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
            detail_focused,
            &theme,
            &mut app.hits,
        );
    };

    let detail = app.matching_thread_detail().cloned();

    // Right-aligned compact action buttons (omitted while inline promote input is open).
    if app.promote_input.is_none() {
        match thread.kind {
            ThreadKind::Project => {
                links.push((
                    "[Board ↗]".to_owned(),
                    theme.styles.accent(),
                    HitTarget::DetailAction(DetailActionKind::OpenBoard(
                        thread.primary_task_id.clone(),
                    )),
                ));
                links.push((
                    "[Chat ↗]".to_owned(),
                    theme.styles.accent(),
                    HitTarget::DetailAction(DetailActionKind::OpenChat(Some(
                        thread.latest_request_id.clone(),
                    ))),
                ));
            }
            ThreadKind::Adhoc => {
                let pin_label = if thread.pinned { "[Unpin]" } else { "[Pin]" };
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
                links.push((
                    "[→ Proj]".to_owned(),
                    theme.styles.accent(),
                    HitTarget::DetailAction(DetailActionKind::StartPromoteThread(
                        thread.id.clone(),
                    )),
                ));
                links.push((
                    "[Chat ↗]".to_owned(),
                    theme.styles.accent(),
                    HitTarget::DetailAction(DetailActionKind::OpenChat(Some(
                        thread.latest_request_id.clone(),
                    ))),
                ));
            }
        }
    }

    let (glyph, gstyle) = if thread.needs_you && thread.status == "blocked" {
        status_glyph_and_style("blocked", true, &theme)
    } else if thread.needs_you {
        ("◆", theme.styles.warning())
    } else if thread.active {
        ("●", theme.styles.accent())
    } else {
        status_glyph_and_style(&thread.status, false, &theme)
    };

    let mut title_spans = vec![
        Span::styled(format!("{glyph} "), gstyle),
        Span::styled(thread.title.clone(), theme.styles.bold()),
    ];
    if let Some(sc) = thread.scope.as_deref().filter(|s| !s.trim().is_empty()) {
        let prefix = format!("{sc} · ");
        if thread.title != sc && !thread.title.starts_with(&prefix) {
            title_spans.push(Span::styled(
                format!(" · {sc}"),
                theme.surface.tag_project_style(),
            ));
        }
    }
    if detail_focused {
        title_spans.push(Span::styled(" · scrolling", theme.styles.accent()));
    } else if composer_focused {
        title_spans.push(Span::styled(" · messaging", theme.styles.accent()));
    }

    // Row 1: Inline promote input OR Latest Run 1-line live Pipeline.
    let row1 = if let Some(input) = app.promote_input.as_deref() {
        Line::from(vec![
            Span::styled(
                "Promote to project: ",
                theme.styles.accent().add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!("{input}█"), theme.styles.bold()),
            Span::styled("  · enter confirm · esc cancel", theme.styles.meta()),
        ])
    } else if let Some(d) = detail.as_ref()
        && let Some(latest_run) = d.runs.last()
    {
        build_pipeline_line(app, d, latest_run, usize::from(area.width), &theme)
    } else {
        Line::from(Span::styled(
            "Latest: loading pipeline…",
            theme.styles.meta(),
        ))
    };

    // Row 2: Thread-level persistent trigger & summary line.
    let row2 = build_watching_summary_line(&thread, detail.as_ref(), app.now_ms, &theme);

    let meta_rows = [row1, row2];
    draw_rich_header_with_links(
        buf,
        area,
        title_spans,
        &meta_rows,
        &links,
        detail_focused || app.promote_input.is_some(),
        &theme,
        &mut app.hits,
    )
}

fn build_pipeline_line(
    app: &UiApp,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    width: usize,
    theme: &ThemeBundle,
) -> Line<'static> {
    let mut spans: Vec<Span<'static>> = vec![Span::styled(
        format!("Latest (Run #{}): ", run.run_seq),
        theme.styles.meta(),
    )];
    if run.steps.is_empty() {
        spans.push(Span::styled(
            format!("{} {}", run.status, run.trigger_label),
            theme.styles.dim(),
        ));
        return Line::from(rails::clip(spans, width));
    }
    for (idx, step) in run.steps.iter().enumerate() {
        if idx > 0 {
            spans.push(Span::styled(" ─▶ ", theme.styles.faint()));
        }
        let running = is_step_running_now(app, detail, run, step);
        let expired = is_helper_step_expired(app, &detail.thread, step);
        let (glyph, gstyle) = if running {
            (app.spinner_glyph(), theme.styles.accent())
        } else if expired {
            ("·", theme.styles.faint())
        } else {
            status_glyph_and_style(&step.status, step.status == "blocked", theme)
        };
        let stage_label = pipeline_step_label(step);
        spans.push(Span::styled(format!("{glyph} "), gstyle));
        spans.push(Span::styled(
            stage_label.to_owned(),
            if running {
                theme.styles.bold()
            } else if expired {
                theme.styles.faint()
            } else {
                theme.styles.dim()
            },
        ));
        if running && let Some(act) = step_live_activity(app, step) {
            spans.push(Span::styled(
                format!(" ({})", single_line_preview(act, 24)),
                theme.styles.meta(),
            ));
        }
    }
    Line::from(rails::clip(spans, width))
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
        StepStage::Execute => step
            .target_ref
            .as_deref()
            .and_then(|sid| app.snapshot.router_status.session_overlays.get(sid))
            .and_then(|ov| ov.live_activity.as_deref())
            .filter(|s| !s.trim().is_empty()),
        _ => None,
    }
}

fn build_watching_summary_line(
    thread: &ThreadSummaryRow,
    detail: Option<&ThreadWorkflowDetail>,
    now_ms: i64,
    theme: &ThemeBundle,
) -> Line<'static> {
    let mut spans: Vec<Span<'static>> = vec![Span::styled("Watching: ", theme.styles.meta())];

    let non_manual = detail.and_then(|d| {
        d.triggers
            .iter()
            .find(|t| t.kind != "manual" && t.enabled)
            .or_else(|| d.triggers.iter().find(|t| t.kind != "manual"))
    });
    if let Some(trig) = non_manual {
        let mut tstr = format!("⏱ {} {}", trig.kind, trig.label);
        if let Some(next_at) = trig.next_run_at {
            tstr.push_str(&format!(
                " · next {}",
                format_ttl_remaining(next_at, now_ms)
            ));
        }
        spans.push(Span::styled(tstr, theme.styles.accent()));
    } else {
        spans.push(Span::styled("Manual (on-demand)", theme.styles.dim()));
    }

    let runs_str = if thread.run_count == 1 {
        " · 1 run".to_owned()
    } else {
        format!(" · {} runs", thread.run_count)
    };
    spans.push(Span::styled(runs_str, theme.styles.meta()));

    if thread.report_count > 0 {
        let has_current = detail
            .and_then(|d| d.task_dossier.as_ref())
            .is_some_and(|dos| dos.reports.iter().any(|r| r.current));
        let rep_noun = if thread.report_count == 1 {
            "report"
        } else {
            "reports"
        };
        if has_current {
            spans.push(Span::styled(
                format!(" · {} {rep_noun} (", thread.report_count),
                theme.styles.meta(),
            ));
            spans.push(Span::styled("✓ current", theme.styles.success()));
            spans.push(Span::styled(")", theme.styles.meta()));
        } else {
            spans.push(Span::styled(
                format!(" · {} {rep_noun}", thread.report_count),
                theme.styles.meta(),
            ));
        }
    }

    if thread.kind == ThreadKind::Adhoc {
        spans.push(Span::styled(" · ", theme.styles.faint()));
        if thread.pinned {
            spans.push(Span::styled("★ pinned", theme.styles.warning()));
        } else if let Some(exp) = thread.expires_at {
            spans.push(Span::styled("Ad-hoc", theme.surface.tag_mem_fg_style()));
            spans.push(Span::styled(
                format!(" · {}", format_ttl_remaining(exp, now_ms)),
                theme.styles.meta(),
            ));
        } else {
            spans.push(Span::styled("Ad-hoc", theme.surface.tag_mem_fg_style()));
        }
    } else if thread.pinned {
        spans.push(Span::styled(" · ★ pinned", theme.styles.warning()));
    }

    Line::from(spans)
}

/// Builds the chronological Workflow Overview document (`Run #1` oldest at top → `Run #N` newest at bottom).
fn build_workflow_overview_doc(
    doc: &mut RenderedDoc,
    nodes: &mut Vec<FlowNodeItem>,
    detail: &ThreadWorkflowDetail,
    width: usize,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let w = width.max(16);

    // 1. Thread-level fixed Task Contract (only Project Threads with a TaskDossier).
    if detail.thread.kind == ThreadKind::Project
        && let Some(dossier) = detail.task_dossier.as_ref()
    {
        append_task_contract_section(doc, nodes, &detail.thread, dossier, w, app);
        doc.push_blank();
    }

    // 2. Thread-level non-manual Triggers (only when non-manual triggers exist).
    let non_manual_triggers: Vec<_> = detail
        .triggers
        .iter()
        .filter(|t| t.kind != "manual")
        .collect();
    if !non_manual_triggers.is_empty() {
        doc.push_chrome(Line::from(Span::styled(
            "SCHEDULED TRIGGERS",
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
        doc.push_blank();
    }

    // 3. Per-Run chronological workflow tree (`Run #1` oldest at top → `Run #N` newest at bottom).
    if detail.runs.is_empty() {
        doc.push_line(Line::from(Span::styled(
            "No runs recorded yet on this Thread.",
            theme.styles.dim(),
        )));
    } else {
        let total_runs = detail.runs.len();
        for run in &detail.runs {
            let expanded = is_run_expanded(app, &detail.thread.id, run, total_runs);
            append_workflow_run(doc, nodes, detail, run, expanded, w, tz, app);
            doc.push_blank();
        }
    }

    // 4. Local unconfirmed Router messages targeting this thread (if any).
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

fn is_task_contract_expanded(app: &UiApp, thread_id: &str, dossier: &TaskDossier) -> bool {
    if let Some(&override_val) = app.contract_expanded_override.get(thread_id) {
        return override_val;
    }
    let blocked = dossier
        .task
        .blocked_reason
        .as_deref()
        .is_some_and(|r| !r.trim().is_empty())
        && !is_task_terminal(&dossier.task.status);
    blocked || dossier.task.status == "review"
}

fn is_run_attention_or_active(run: &WorkflowRunRow) -> bool {
    matches!(
        run.status.as_str(),
        "running" | "pending" | "claimed" | "review" | "blocked" | "unknown" | "active"
    ) || run.steps.iter().any(|s| {
        matches!(
            s.status.as_str(),
            "running" | "review" | "blocked" | "unknown" | "active"
        )
    })
}

fn is_run_expanded(app: &UiApp, thread_id: &str, run: &WorkflowRunRow, total_runs: usize) -> bool {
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

fn count_acceptance_items(val: &Value) -> usize {
    match val {
        Value::Array(items) => items.len(),
        Value::String(s) => s.lines().filter(|l| !l.trim().is_empty()).count(),
        Value::Null => 0,
        _ => 1,
    }
}

fn append_task_contract_section(
    doc: &mut RenderedDoc,
    nodes: &mut Vec<FlowNodeItem>,
    thread: &ThreadSummaryRow,
    dossier: &TaskDossier,
    width: usize,
    app: &UiApp,
) {
    let theme = &app.theme;
    let expanded = is_task_contract_expanded(app, &thread.id, dossier);
    let node_idx = nodes.len();
    let is_cursor = app.flow_focus == FlowFocus::Detail && app.selected_flow_node == node_idx;
    let row_idx = doc.lines.len();

    let acc_count = count_acceptance_items(&dossier.acceptance);
    let latest_current = dossier.reports.iter().find(|r| r.current);
    let report_hint = if let Some(rep) = latest_current {
        format!(" · Latest Report: {} ✓", rep.kind)
    } else if let Some(rep) = dossier.reports.first() {
        format!(" · Latest Report: {} (stale)", rep.kind)
    } else {
        String::new()
    };

    let caret = if expanded { "▾" } else { "▸" };
    let cursor_prefix = if is_cursor { "▸ " } else { "" };
    let header_spans = vec![
        Span::styled(
            cursor_prefix,
            theme.styles.accent().add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!("{caret} "), theme.styles.accent()),
        Span::styled("Task Contract", theme.styles.bold()),
        Span::styled(
            format!(
                " · #{} · {} acceptance",
                short_id(&dossier.task.id),
                acc_count
            ),
            theme.styles.meta(),
        ),
        Span::styled(
            report_hint,
            if latest_current.is_some() {
                theme.styles.success()
            } else {
                theme.styles.meta()
            },
        ),
    ];
    doc.push_line(Line::from(rails::clip(header_spans, width)));
    doc.push_inline_action(row_idx, 0, width, DetailActionKind::ToggleTaskContract);
    nodes.push(FlowNodeItem {
        doc_row: row_idx,
        action: DetailActionKind::ToggleTaskContract,
        label: "Task Contract".to_owned(),
        run_seq: None,
        step_id: None,
    });

    if !expanded {
        return;
    }

    doc.push_blank();
    if let Some(reason) = dossier
        .task
        .blocked_reason
        .as_deref()
        .filter(|r| !r.trim().is_empty() && !is_task_terminal(&dossier.task.status))
    {
        append_callout(
            doc,
            width,
            "! BLOCKED",
            reason,
            theme.surface.callout_block_rail_style(),
            theme
                .surface
                .callout_block_rail_style()
                .add_modifier(Modifier::BOLD),
            theme.styles.text(),
        );
        doc.push_blank();
    } else if dossier.task.status == "review" {
        append_callout(
            doc,
            width,
            "◆ READY FOR REVIEW",
            "Review acceptance criteria and the latest report below, then reply in the Composer to approve or request changes.",
            theme.surface.callout_attn_rail_style(),
            theme
                .surface
                .callout_attn_rail_style()
                .add_modifier(Modifier::BOLD),
            theme.styles.text(),
        );
        doc.push_blank();
    }

    doc.push_chrome(Line::from(Span::styled(
        "  GOAL",
        theme.styles.meta().add_modifier(Modifier::BOLD),
    )));
    if dossier.goal.trim().is_empty() {
        doc.push_line(Line::from(Span::styled(
            "  No goal recorded.",
            theme.styles.dim(),
        )));
    } else {
        append_markdown_to_doc(doc, &dossier.goal, width, 2, theme.styles.text(), theme);
    }

    let acc_md = format_acceptance_markdown(&dossier.acceptance);
    if !acc_md.is_empty() {
        doc.push_blank();
        doc.push_chrome(Line::from(Span::styled(
            "  ACCEPTANCE",
            theme.styles.meta().add_modifier(Modifier::BOLD),
        )));
        append_markdown_to_doc(doc, &acc_md, width, 2, theme.styles.dim(), theme);
    }

    if let Some(rep) = latest_current.or_else(|| dossier.reports.first()) {
        doc.push_blank();
        let rev_tag = if rep.current {
            format!(
                "✓ current (rev {})",
                rep.revision.unwrap_or(dossier.task.revision)
            )
        } else {
            "stale".to_owned()
        };
        doc.push_chrome(Line::from(vec![
            Span::styled(
                "  LATEST REPORT · ",
                theme.styles.meta().add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                rev_tag,
                if rep.current {
                    theme.styles.success()
                } else {
                    theme.styles.faint()
                },
            ),
        ]));
        append_markdown_to_doc(doc, &rep.summary, width, 2, theme.styles.text(), theme);
    }
}

#[allow(clippy::too_many_arguments)]
fn append_workflow_run(
    doc: &mut RenderedDoc,
    nodes: &mut Vec<FlowNodeItem>,
    detail: &ThreadWorkflowDetail,
    run: &WorkflowRunRow,
    expanded: bool,
    width: usize,
    tz: &TimeZone,
    app: &UiApp,
) {
    let theme = &app.theme;
    let run_node_idx = nodes.len();
    let run_is_cursor =
        app.flow_focus == FlowFocus::Detail && app.selected_flow_node == run_node_idx;
    let hdr_row = doc.lines.len();

    let (r_glyph, r_style) = if run
        .steps
        .iter()
        .any(|s| is_step_running_now(app, detail, run, s))
    {
        (app.spinner_glyph(), theme.styles.accent())
    } else {
        status_glyph_and_style(&run.status, run.status == "blocked", theme)
    };
    let hhmm = format_time_hhmm(run.started_at, tz);
    let dur_str = run
        .finished_at
        .and_then(|fin| fin.checked_sub(run.started_at))
        .filter(|&d| d > 0)
        .map(|d| format!(" ({})", format_duration_ms(d as u64)))
        .unwrap_or_default();

    let cursor_prefix = if run_is_cursor { "▸ " } else { "" };
    if !expanded {
        let chain: Vec<&str> = run.steps.iter().map(pipeline_step_label).collect();
        let summary_chain = if chain.is_empty() {
            run.trigger_label.clone()
        } else {
            chain.join(" → ")
        };
        let spans = vec![
            Span::styled(
                cursor_prefix,
                theme.styles.accent().add_modifier(Modifier::BOLD),
            ),
            Span::styled("▸ ", theme.styles.faint()),
            Span::styled(format!("Run #{}", run.run_seq), theme.styles.bold()),
            Span::styled(" · ", theme.styles.faint()),
            Span::styled(format!("{r_glyph} "), r_style),
            Span::styled(format!("{hhmm}{dur_str} · "), theme.styles.meta()),
            Span::styled(
                single_line_preview(&summary_chain, width.saturating_sub(34).max(8)),
                theme.styles.dim(),
            ),
        ];
        doc.push_line(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(
            hdr_row,
            0,
            width,
            DetailActionKind::ToggleRunCollapse(run.run_seq),
        );
        nodes.push(FlowNodeItem {
            doc_row: hdr_row,
            action: DetailActionKind::ToggleRunCollapse(run.run_seq),
            label: format!("Run #{}", run.run_seq),
            run_seq: Some(run.run_seq),
            step_id: None,
        });
        return;
    }

    let status_cap = capitalize_status(&run.status);
    let lead = format!(
        "{cursor_prefix}▾ ── Run #{} · {r_glyph} {status_cap} · {hhmm}{dur_str} ",
        run.run_seq
    );
    let lead_w = wrap::width(&lead);
    let fill_w = width.saturating_sub(lead_w.saturating_add(2));
    let mut hdr_spans = vec![
        Span::styled(
            cursor_prefix,
            theme.styles.accent().add_modifier(Modifier::BOLD),
        ),
        Span::styled("▾ ", theme.styles.faint()),
        Span::styled("── ", theme.styles.card_rail()),
        Span::styled(format!("Run #{}", run.run_seq), theme.styles.bold()),
        Span::styled(" · ", theme.styles.faint()),
        Span::styled(format!("{r_glyph} {status_cap}"), r_style),
        Span::styled(format!(" · {hhmm}{dur_str} "), theme.styles.meta()),
    ];
    if fill_w > 0 {
        hdr_spans.push(Span::styled("─".repeat(fill_w), theme.styles.card_rail()));
    }
    doc.push_line(Line::from(rails::clip(hdr_spans, width)));
    doc.push_inline_action(
        hdr_row,
        0,
        width,
        DetailActionKind::ToggleRunCollapse(run.run_seq),
    );
    nodes.push(FlowNodeItem {
        doc_row: hdr_row,
        action: DetailActionKind::ToggleRunCollapse(run.run_seq),
        label: format!("Run #{}", run.run_seq),
        run_seq: Some(run.run_seq),
        step_id: None,
    });

    // Render ONLY actual steps recorded in `run.steps` (zero fabricated empty steps!).
    let step_count = run.steps.len();
    for (idx, step) in run.steps.iter().enumerate() {
        let is_last = idx + 1 == step_count;
        let step_node_idx = nodes.len();
        let step_is_cursor =
            app.flow_focus == FlowFocus::Detail && app.selected_flow_node == step_node_idx;
        let step_row = doc.lines.len();

        let running = is_step_running_now(app, detail, run, step);
        let expired = is_helper_step_expired(app, &detail.thread, step);
        let step_expanded = app.expanded_steps.contains(&step.id);

        let branch = if is_last { "└─" } else { "├─" };
        let caret = if step_expanded { "▾" } else { "▸" };
        let stage_name = match step.stage {
            StepStage::Trigger => "Trigger",
            StepStage::Route => "Route  ",
            StepStage::Execute => "Execute",
            StepStage::Report => "Report ",
            StepStage::Deliver => "Deliver",
        };
        let (sglyph, sstyle) = if running {
            (app.spinner_glyph(), theme.styles.accent())
        } else if expired {
            ("·", theme.styles.faint())
        } else {
            status_glyph_and_style(&step.status, step.status == "blocked", theme)
        };

        // Right-aligned inline action buttons (shown when step is expanded,
        // plus honest `expired` tag on collapsed expired helpers).
        let mut right_buttons: Vec<(String, Style, Option<DetailActionKind>)> = Vec::new();
        if step_expanded {
            match step.stage {
                StepStage::Trigger | StepStage::Deliver => {
                    right_buttons.push((
                        "[Chat ↗]".to_owned(),
                        theme.styles.accent(),
                        Some(DetailActionKind::OpenChat(step.target_ref.clone())),
                    ));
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
                StepStage::Execute => {
                    if step.target_kind == "worker"
                        && is_worker_step_live(app, Some(detail), step)
                        && let Some(aid) = step
                            .secondary_ref
                            .clone()
                            .or_else(|| detail.thread.primary_worker_id.clone())
                    {
                        let profile = detail
                            .task_dossier
                            .as_ref()
                            .and_then(|dos| dos.assignment.as_ref())
                            .filter(|w| w.id == aid)
                            .map(|w| w.worker_profile.clone())
                            .unwrap_or_else(|| step.title.clone());
                        let active = app
                            .active_direct_agent
                            .as_ref()
                            .is_some_and(|da| da.target_kind == "worker" && da.target_id == aid);
                        right_buttons.push((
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
                        && let Some(sid) =
                            step.target_ref.as_deref().filter(|s| !s.trim().is_empty())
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
                        right_buttons.push((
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
                    right_buttons.push((
                        "[Full ↗]".to_owned(),
                        theme.styles.accent(),
                        Some(DetailActionKind::OpenStepFullInspector {
                            run_seq: run.run_seq,
                            step_id: step.id.clone(),
                        }),
                    ));
                }
                StepStage::Report => {}
            }
        } else if expired {
            right_buttons.push(("expired".to_owned(), theme.styles.faint(), None));
        };

        // Compose concise step description: `<title>` + ` · <summary>` + optional badge/duration.
        let mut desc_parts: Vec<String> = Vec::new();
        if !step.title.trim().is_empty() {
            desc_parts.push(step.title.trim().to_owned());
        }
        if !step.summary.trim().is_empty() && step.summary.trim() != step.title.trim() {
            let cleaned = clean_inline_markdown_preview(&step.summary);
            let display_summary = if step.stage == StepStage::Execute {
                sanitize_execute_summary(&cleaned)
            } else {
                cleaned
            };
            if !display_summary.is_empty() && display_summary != step.title.trim() {
                desc_parts.push(display_summary);
            }
        }
        if let Some(dur) = step.duration_ms.filter(|&d| d > 0) {
            desc_parts.push(format_duration_ms(dur));
        }
        if let Some(badge) = step.badge.as_deref().filter(|b| {
            !b.trim().is_empty()
                && !expired
                && !desc_parts
                    .iter()
                    .any(|p| p.to_ascii_lowercase().contains(&b.to_ascii_lowercase()))
        }) {
            desc_parts.push(badge.to_owned());
        }
        let desc_joined = desc_parts.join(" · ");

        let target_w = width.saturating_sub(2).max(16);
        let right_total_w: usize = right_buttons
            .iter()
            .map(|(lbl, _, _)| wrap::width(lbl))
            .sum::<usize>()
            .saturating_add(right_buttons.len().saturating_sub(1));
        let prefix_str = format!("{branch} {caret} {}. {stage_name}  {sglyph} ", idx + 1);
        let prefix_w = wrap::width(&prefix_str);
        let right_reserve = if right_total_w > 0 {
            right_total_w + 2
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
            Span::styled(
                format!("{branch} "),
                if step_is_cursor {
                    theme.styles.accent().add_modifier(Modifier::BOLD)
                } else {
                    theme.styles.card_rail()
                },
            ),
            Span::styled(
                format!("{caret} "),
                if step_expanded || step_is_cursor {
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
                } else if running || step_is_cursor || step_expanded {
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
        if !right_buttons.is_empty() {
            let pad = target_w
                .saturating_sub(prefix_w + desc_w + right_total_w)
                .max(1);
            spans.push(Span::raw(" ".repeat(pad)));
            let mut col = prefix_w + desc_w + pad;
            for (b_idx, (lbl, style, act)) in right_buttons.into_iter().enumerate() {
                if b_idx > 0 {
                    spans.push(Span::raw(" "));
                    col += 1;
                }
                let bw = wrap::width(&lbl);
                if let Some(a) = act {
                    button_hits.push((col, col + bw, a));
                }
                spans.push(Span::styled(lbl, style));
                col += bw;
            }
        }

        doc.push_line(Line::from(rails::clip(spans, width)));
        doc.push_inline_action(step_row, 0, target_w, step_action.clone());
        for (c0, c1, act) in button_hits {
            doc.push_inline_action(step_row, c0, c1, act);
        }
        nodes.push(FlowNodeItem {
            doc_row: step_row,
            action: step_action,
            label: format!("Run #{} · {}", run.run_seq, step.title),
            run_seq: Some(run.run_seq),
            step_id: Some(step.id.clone()),
        });

        if step_expanded {
            let inner_w = width.saturating_sub(4).max(rails::MIN_WIDTH);
            let mut subdoc = RenderedDoc::default();
            match step.stage {
                StepStage::Trigger => {
                    build_trigger_subdoc(&mut subdoc, step, Some(run), inner_w, false, app);
                }
                StepStage::Route => {
                    build_route_subdoc(&mut subdoc, step, inner_w, app);
                }
                StepStage::Execute => {
                    build_execute_subdoc(
                        &mut subdoc,
                        step,
                        Some(&detail.thread),
                        Some(detail),
                        inner_w,
                        app,
                    );
                }
                StepStage::Report => {
                    build_report_subdoc(&mut subdoc, step, Some(detail), inner_w, false, app);
                }
                StepStage::Deliver => {
                    build_deliver_subdoc(&mut subdoc, step, inner_w, true, app);
                }
            }
            splice_step_subdoc(doc, nodes, subdoc, is_last, run.run_seq, &step.id, theme);
        } else if running {
            // Subtle live hint row under a collapsed actively executing step.
            let live_act = step_live_activity(app, step);
            let tool_cnt = match step.stage {
                StepStage::Route => app.snapshot.router_status.router_tool_count,
                StepStage::Execute => step
                    .target_ref
                    .as_deref()
                    .and_then(|sid| app.snapshot.router_status.session_overlays.get(sid))
                    .and_then(|ov| ov.tool_count),
                _ => None,
            };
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
                let rail_ch = if is_last { "   " } else { "│  " };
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
            }
        }
    }
}

/// Splices a child [`RenderedDoc`] rendered at `inner_w = width - 4` back into
/// the parent workflow tree document under a 4-column tree-rail prefix
/// (`│   ` for non-last steps, `    ` for the last step), preserving 1:1
/// `minicore-tui` spacing, merging inline actions/Mermaid blocks with exact
/// offsets, recording interactive sub-nodes into `nodes`, and setting
/// `line_chrome` so drag-selection copies 100% pure text with zero rails.
#[allow(clippy::too_many_arguments)]
fn splice_step_subdoc(
    parent: &mut RenderedDoc,
    nodes: &mut Vec<FlowNodeItem>,
    subdoc: RenderedDoc,
    is_last: bool,
    run_seq: usize,
    step_id: &str,
    theme: &ThemeBundle,
) {
    const TREE_PREFIX_COLS: usize = 4;
    let rail_style = theme.styles.card_rail();
    let empty_rail_line = || -> Line<'static> {
        if is_last {
            Line::default()
        } else {
            Line::from(rails::chrome_span(Span::styled("│", rail_style)))
        }
    };

    // 1 empty tree-rail breathing row below the expanded step header.
    parent.push_chrome(empty_rail_line());

    let base_row = parent.lines.len();
    let mermaid_offset = parent.mermaid_blocks.len();

    for (sub_row, line) in subdoc.lines.iter().enumerate() {
        let inner_content = subdoc.content_cells(sub_row);
        let is_blank = line.spans.is_empty() || subdoc.is_blank_separator(sub_row);
        let prefix_span = if is_last {
            rails::chrome_span(Span::raw("    "))
        } else {
            rails::chrome_span(Span::styled("│   ", rail_style))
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
            let off = TREE_PREFIX_COLS as u16;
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
            DetailActionKind::OpenMermaid(idx) => {
                DetailActionKind::OpenMermaid(mermaid_offset + idx)
            }
            other => other,
        };
        let doc_row = base_row + act.row;
        let col_start = act.col_start + TREE_PREFIX_COLS;
        let col_end = act.col_end + TREE_PREFIX_COLS;
        parent.push_inline_action(doc_row, col_start, col_end, remapped.clone());

        let node_label = match &remapped {
            DetailActionKind::ToggleToolCard { .. } => Some("Worked group"),
            DetailActionKind::ToggleToolStep { .. } => Some("Tool step"),
            DetailActionKind::ToggleAutomationPrompt { .. } => Some("Automation prompt"),
            DetailActionKind::OpenMermaid(_) => Some("Mermaid preview"),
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
            });
        }
    }
    sub_nodes.sort_by_key(|n| n.doc_row);
    nodes.extend(sub_nodes);

    // 1 empty tree-rail row separating this expanded step from the next sibling.
    if !is_last {
        parent.push_chrome(empty_rail_line());
    }
}

fn capitalize_status(s: &str) -> String {
    match s {
        "done" | "handled" | "completed" => "Completed".to_owned(),
        "running" | "active" | "in_progress" => "Running".to_owned(),
        "review" => "Review".to_owned(),
        "blocked" => "Blocked".to_owned(),
        "pending" | "waiting" => "Waiting".to_owned(),
        "claimed" => "Routing".to_owned(),
        "failed" => "Failed".to_owned(),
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

/// Replaces opaque alphanumeric Host agent IDs (`len >= 16`) in ` · `-separated
/// Execute step summaries with compact `agent #<8-char>` labels.
fn sanitize_execute_summary(raw: &str) -> String {
    raw.split(" · ")
        .map(|seg| {
            let t = seg.trim();
            if t.len() >= 16 && t.chars().all(|c| c.is_ascii_alphanumeric()) {
                format!("agent #{}", short_id(t))
            } else {
                t.to_owned()
            }
        })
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
    let theme = app.theme;
    let doc_rect = draw_inspector_header(buf, area, narrow_mode, insp, app);
    if doc_rect.is_empty() {
        return;
    }

    let doc_w = usize::from(doc_rect.width);
    let mut doc = RenderedDoc::default();
    let detail = app.matching_thread_detail().cloned();
    let thread = app.selected_thread_row().cloned();

    let follow_tail = matches!(insp.step.stage, StepStage::Execute | StepStage::Route)
        && detail.as_ref().is_some_and(|d| {
            d.runs
                .iter()
                .find(|r| r.run_seq == insp.run_seq)
                .is_some_and(|r| is_step_running_now(app, d, r, &insp.step))
        });

    match insp.step.stage {
        StepStage::Execute => {
            build_execute_subdoc(
                &mut doc,
                &insp.step,
                thread.as_ref(),
                detail.as_ref(),
                doc_w,
                app,
            );
        }
        StepStage::Route => {
            build_route_subdoc(&mut doc, &insp.step, doc_w, app);
        }
        StepStage::Report => {
            build_report_subdoc(&mut doc, &insp.step, detail.as_ref(), doc_w, true, app);
        }
        StepStage::Trigger => {
            let run = detail
                .as_ref()
                .and_then(|d| d.runs.iter().find(|r| r.run_seq == insp.run_seq));
            build_trigger_subdoc(&mut doc, &insp.step, run, doc_w, true, app);
        }
        StepStage::Deliver => {
            build_deliver_subdoc(&mut doc, &insp.step, doc_w, false, app);
        }
    }

    app.flow_nodes.clear();
    app.detail_doc.area = doc_rect;
    app.detail_doc.set_doc(doc, follow_tail);
    app.detail_doc.render(
        buf,
        doc_rect,
        scrollbar_x,
        follow_tail,
        &theme,
        &mut app.hits,
        HitTarget::DetailViewport,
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
    let detail_focused = app.flow_focus == FlowFocus::Detail;
    let thread = app.selected_thread_row();
    let detail = app.matching_thread_detail();
    let expired = thread.is_some_and(|t| is_helper_step_expired(app, t, &insp.step));

    let back_btn = "[← Flow]";
    let back_w = wrap::width(back_btn) as u16;
    let stage_name = match insp.step.stage {
        StepStage::Trigger => "Trigger",
        StepStage::Route => "Route",
        StepStage::Execute => "Execute",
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
}

fn build_execute_subdoc(
    doc: &mut RenderedDoc,
    step: &WorkflowStepRow,
    thread: Option<&ThreadSummaryRow>,
    detail: Option<&ThreadWorkflowDetail>,
    width: usize,
    app: &UiApp,
) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let kind = step.target_kind.as_str();
    let sid = step.target_ref.as_deref();
    let expired = thread.is_some_and(|t| is_helper_step_expired(app, t, step));

    let transcript = sid.and_then(|id| {
        app.snapshot
            .session_transcripts
            .get(&(kind.to_owned(), id.to_owned()))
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

    let is_busy = sid
        .and_then(|id| app.snapshot.router_status.session_overlays.get(id))
        .map(|ov| {
            is_session_busy(
                ov.host_status.as_deref(),
                ov.live_activity.as_deref(),
                &step.status,
            )
        })
        .unwrap_or_else(|| matches!(step.status.as_str(), "running" | "active"));

    if let Some(tr) = transcript {
        stream::render_session_transcript_into(
            doc,
            tr,
            width,
            is_busy,
            &step.id,
            &app.expanded_tool_cards,
            &app.expanded_tool_steps,
            &app.expanded_auto_prompts,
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
            doc.push_line(Line::from(Span::styled(
                format!("{} Loading session transcript…", app.spinner_glyph()),
                theme.styles.dim(),
            )));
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
            if let Some(w) = detail
                .and_then(|d| d.task_dossier.as_ref())
                .and_then(|dos| dos.assignment.as_ref())
                .filter(|w| w.id == aid)
            {
                append_worker_last_direct(doc, w, width, tz, theme);
            }
            for item in app.unconfirmed_for_target("worker", aid) {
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
    width: usize,
    tz: &TimeZone,
    theme: &ThemeBundle,
) {
    if let Some(dm) = &w.last_direct {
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
    }
}

fn build_route_subdoc(doc: &mut RenderedDoc, step: &WorkflowStepRow, width: usize, app: &UiApp) {
    let theme = &app.theme;
    let tz = app.display_time_zone();
    let expected_sid = inspector_session_target(step).map(|(_, s)| s);
    let transcript = expected_sid.as_deref().and_then(|sid| {
        app.snapshot
            .session_transcripts
            .get(&("router".to_owned(), sid.to_owned()))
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
            tz,
            theme,
        );
    }

    if doc.lines.is_empty() {
        if expected_sid.is_some() && app.snapshot.router_status.connected && transcript.is_none() {
            doc.push_line(Line::from(Span::styled(
                format!("{} Loading Router turn…", app.spinner_glyph()),
                theme.styles.dim(),
            )));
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

    let matched_report: Option<&ReportRow> = dossier.and_then(|dos| {
        step.target_ref
            .as_deref()
            .and_then(|rid| dos.reports.iter().find(|r| r.id == rid))
            .or_else(|| dos.reports.first())
    });

    if let Some(report) = matched_report
        && step.badge.as_deref() != Some("helper_result")
    {
        let (glyph, gstyle) = status_glyph_and_style(&report.kind, report.kind == "blocked", theme);
        let freshness = if report.current {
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
                Span::styled(format!("{glyph} Report · {}  ", report.kind), gstyle),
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
    } else {
        // Helper Result report or snapshot fallback.
        doc.push_chrome(Line::from(Span::styled(
            "REPORT RESULT",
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
        let meta = match step.timestamp_ms {
            Some(ts) => format!("router · {}", format_time_hhmm(ts, tz)),
            None => "router".to_owned(),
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

    let target_y = if above_rows >= 2 && dock.height > composer_h {
        dock.y.saturating_add(1)
    } else {
        dock.y
    };
    let editor_y = target_y.saturating_add(1).min(dock.bottom());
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
                let spans = if rs.connected && rs.state_label() == "routing" {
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
                let spans = if rs.connected && rs.state_label() == "routing" {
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
        }
    }

    app.composer_area = editor_rect;
    app.hits.push(editor_rect, HitTarget::ComposerArea);
    let placeholder = match &target {
        ComposerTarget::RouterNewThread => {
            if focused {
                "Message Router · New Thread… · enter send · shift+enter newline"
            } else {
                "Message Router · New Thread… (enter or click)"
            }
        }
        ComposerTarget::ThreadFollowUp { .. } => {
            if focused {
                "Trigger next run on this Thread… · enter send · shift+enter newline"
            } else {
                "Trigger next run on this Thread… (enter or click)"
            }
        }
        ComposerTarget::DirectWorker { .. } => {
            if focused {
                "Message this Worker directly… · enter send"
            } else {
                "Message this Worker directly… (enter or click)"
            }
        }
        ComposerTarget::DirectHelper { .. } => {
            if focused {
                "Follow up with this memory Helper… · enter send"
            } else {
                "Follow up with this memory Helper… (enter or click)"
            }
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
