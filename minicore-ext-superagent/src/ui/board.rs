//! Classic Board view (both workspace tab and standalone read-only `run_board_panel`):
//! Left searchable Projects sidebar (`chrome::filter_line` + `chrome::draw_rule` +
//! Projects list) + Top 5-column Kanban (`Backlog | Todo | Doing | Review | Done`,
//! borderless column headers with focus-aware rules) + Bottom 2-column detail
//! (`Goal & Acceptance` │ `Worker & Revision-Verified Reports`).

use std::collections::HashMap;

use jiff::tz::TimeZone;
use minicore_ui_kit::chrome;
use minicore_ui_kit::rails;
use minicore_ui_kit::scrollbar;
use minicore_ui_kit::split;
use minicore_ui_kit::wrap;
use ratatui::buffer::Buffer;
use ratatui::layout::{Position, Rect};
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};

use crate::store::{BoardColumn, BoardSnapshot, MemoryRow, TaskDossier, TaskFlowRow};
use crate::ui::app::UiApp;
use crate::ui::flow::{
    format_acceptance_markdown, resolve_worker_display_identity, worker_role_identity_style,
};
use crate::ui::layout::{
    DetailActionKind, HitTarget, MermaidSource, RenderedDoc, ThemeBundle, append_callout,
    append_markdown_to_doc, format_time_hhmm, set_spans_clipped, set_text_clipped,
    single_line_preview, status_glyph_and_style,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoardFocus {
    TopBar,
    Projects,
    Kanban,
    Detail,
    Search,
}

impl BoardFocus {
    pub fn next(self) -> Self {
        self.next_with_topbar(true)
    }

    pub fn prev(self) -> Self {
        self.prev_with_topbar(true)
    }

    pub fn next_with_topbar(self, include_topbar: bool) -> Self {
        self.next_for_layout(include_topbar, true)
    }

    pub fn prev_with_topbar(self, include_topbar: bool) -> Self {
        self.prev_for_layout(include_topbar, true)
    }

    pub fn next_for_layout(self, include_topbar: bool, show_projects: bool) -> Self {
        match self {
            Self::TopBar => {
                if show_projects {
                    Self::Projects
                } else {
                    Self::Kanban
                }
            }
            Self::Projects => Self::Kanban,
            Self::Kanban => Self::Detail,
            Self::Detail => {
                if include_topbar {
                    Self::TopBar
                } else if show_projects {
                    Self::Projects
                } else {
                    Self::Kanban
                }
            }
            Self::Search => Self::Kanban,
        }
    }

    pub fn prev_for_layout(self, include_topbar: bool, show_projects: bool) -> Self {
        match self {
            Self::TopBar => Self::Detail,
            Self::Projects => {
                if include_topbar {
                    Self::TopBar
                } else {
                    Self::Detail
                }
            }
            Self::Kanban => {
                if show_projects {
                    Self::Projects
                } else if include_topbar {
                    Self::TopBar
                } else {
                    Self::Detail
                }
            }
            Self::Detail => Self::Kanban,
            Self::Search => Self::Kanban,
        }
    }
}

/// The 5 classic Kanban columns shown on the board.
pub const BOARD_COLUMNS: [(&str, &str); 5] = [
    ("backlog", "Backlog"),
    ("todo", "Todo"),
    ("in_progress", "Doing"),
    ("review", "Review"),
    ("done", "Done"),
];

/// Returns the tasks belonging to Kanban column index `0..5`.
pub fn column_tasks_in(board: Option<&BoardSnapshot>, col_idx: usize) -> (&[TaskFlowRow], i64) {
    let Some(board) = board else {
        return (&[], 0);
    };
    let Some(&(status, _)) = BOARD_COLUMNS.get(col_idx) else {
        return (&[], 0);
    };
    if let Some(col) = board.columns.iter().find(|c| c.status == status) {
        (&col.tasks, col.total)
    } else {
        (&[], 0)
    }
}

pub fn column_tasks(app: &UiApp, col_idx: usize) -> (&[TaskFlowRow], i64) {
    column_tasks_in(app.snapshot.board.as_ref(), col_idx)
}

/// Currently selected task row on the Kanban board, if any.
pub fn selected_board_task(app: &UiApp) -> Option<&TaskFlowRow> {
    let (tasks, _) = column_tasks(app, app.board.selected_col);
    tasks.get(app.board.selected_row).or_else(|| {
        let id = app.board.selected_task_id.as_deref()?;
        app.snapshot
            .board
            .as_ref()?
            .columns
            .iter()
            .flat_map(|c| c.tasks.iter())
            .find(|t| t.id == id)
    })
}

/// Renders Board mode inside `body`.
pub fn draw_board(
    buf: &mut Buffer,
    body: Rect,
    scrollbar_x: u16,
    app: &mut UiApp,
) -> Option<Position> {
    app.board.projects_area = Rect::default();
    app.board.projects_visible = false;
    app.board.col_areas = [Rect::default(); 5];
    app.board.detail_narrow_combined = false;
    app.board.left_doc.area = Rect::default();
    app.board.left_doc.scrollbar = None;
    app.board.right_doc.area = Rect::default();
    app.board.right_doc.scrollbar = None;

    if body.is_empty() || body.height < 6 {
        return None;
    }
    let theme = app.theme;

    let show_sidebar = body.width >= 82;
    app.board.projects_visible = show_sidebar;
    if !show_sidebar && app.board.focus == BoardFocus::Projects {
        app.board.focus = BoardFocus::Kanban;
    }
    let right_rect = if show_sidebar {
        let side_w = (body.width / 5).clamp(22, 26);
        let side_rect = Rect::new(body.x, body.y, side_w, body.height);
        draw_projects_sidebar(buf, side_rect, app);
        let div_x = side_rect.right().saturating_add(1);
        let div_style = if matches!(app.board.focus, BoardFocus::Kanban | BoardFocus::Detail) {
            theme.styles.accent()
        } else {
            theme.styles.card_rail()
        };
        if div_x < body.right() {
            for row in body.y..body.bottom() {
                buf.set_string(div_x, row, "│", div_style);
            }
        }
        let rx = div_x.saturating_add(2);
        Rect::new(rx, body.y, body.right().saturating_sub(rx), body.height)
    } else if app.board.focus == BoardFocus::Search || !app.board.search_query.is_empty() {
        let search_focused = app.board.focus == BoardFocus::Search;
        let line = chrome::filter_line(
            &app.board.search_query,
            "filter board…",
            search_focused,
            usize::from(body.width),
            theme.styles,
        );
        app.hits.push(
            Rect::new(body.x, body.y, body.width, 1),
            HitTarget::BoardSearchToggle,
        );
        chrome::draw_filter_header_buf(buf, body, line, search_focused, theme.styles)
    } else {
        body
    };

    if right_rect.is_empty() || right_rect.height < 4 {
        return None;
    }

    // Split right area vertically: Top ~60% (>=12 rows when room allows) 5-col Kanban,
    // 1-row focus-aware rule, Bottom ~38-40% (clamped 8..=14) 2-column detail.
    let kanban_h = if right_rect.height >= 22 {
        let detail_target = ((usize::from(right_rect.height) * 38) / 100).clamp(8, 14) as u16;
        right_rect
            .height
            .saturating_sub(detail_target.saturating_add(1))
            .max(12)
    } else {
        let target_kanban = ((usize::from(right_rect.height) * 60) / 100).max(4) as u16;
        target_kanban.min(right_rect.height.saturating_sub(3).max(2))
    };
    let kanban_rect = Rect::new(right_rect.x, right_rect.y, right_rect.width, kanban_h);
    draw_kanban(buf, kanban_rect, app);

    let rule_y = kanban_rect.bottom();
    if rule_y < right_rect.bottom() {
        chrome::draw_rule(
            buf,
            right_rect.x,
            rule_y,
            right_rect.width,
            app.board.focus == BoardFocus::Detail,
            theme.styles,
        );
    }

    let detail_y = rule_y.saturating_add(1);
    let detail_h = right_rect.bottom().saturating_sub(detail_y);
    if detail_h >= 2 {
        let detail_rect = Rect::new(right_rect.x, detail_y, right_rect.width, detail_h);
        draw_board_detail(buf, detail_rect, scrollbar_x, app);
    }

    None
}

fn draw_projects_sidebar(buf: &mut Buffer, area: Rect, app: &mut UiApp) {
    if area.is_empty() {
        return;
    }
    let theme = app.theme;
    let search_focused = app.board.focus == BoardFocus::Search;
    let projects_focused = app.board.focus == BoardFocus::Projects;

    // Row 0: native `/ filter board…` prompt integrated into left sidebar.
    let filter_line = chrome::filter_line(
        &app.board.search_query,
        "filter board…",
        search_focused,
        usize::from(area.width),
        theme.styles,
    );
    app.hits.push(
        Rect::new(area.x, area.y, area.width, 1),
        HitTarget::BoardSearchToggle,
    );
    let body = chrome::draw_filter_header_buf(
        buf,
        area,
        filter_line,
        search_focused || projects_focused,
        theme.styles,
    );
    if body.is_empty() {
        return;
    }

    set_text_clipped(
        buf,
        body.x,
        body.y,
        body.width,
        "PROJECTS",
        theme.styles.meta().add_modifier(Modifier::BOLD),
    );

    let total_all: i64 = app.snapshot.projects.iter().map(|p| p.total).sum();
    let total_blocked: i64 = app.snapshot.projects.iter().map(|p| p.blocked).sum();

    let mut rows: Vec<(Option<String>, String, i64, i64)> =
        Vec::with_capacity(app.snapshot.projects.len() + 1);
    rows.push((None, "All projects".to_owned(), total_all, total_blocked));
    for p in &app.snapshot.projects {
        rows.push((Some(p.scope.clone()), p.scope.clone(), p.total, p.blocked));
    }

    let list_y = body.y.saturating_add(1);
    let max_rows = usize::from(body.bottom().saturating_sub(list_y));
    let inner_w = body.width;
    if inner_w == 0 || max_rows == 0 {
        return;
    }
    let list_rect = Rect::new(body.x, list_y, inner_w, max_rows as u16);
    app.board.projects_area = list_rect;

    let selected_idx = rows
        .iter()
        .position(|(scope_opt, ..)| app.board.selected_scope == *scope_opt)
        .unwrap_or(0);
    let (first, slots) = split::list_window(
        (!app.board.projects_free_scroll).then_some(selected_idx),
        rows.len(),
        max_rows,
        1,
        app.board.projects_scroll,
    );
    app.board.projects_scroll = first;
    let thumb = scrollbar::thumb(max_rows, rows.len(), first);
    let content_w = if thumb.is_some() {
        inner_w.saturating_sub(2)
    } else {
        inner_w
    };

    for (slot, idx) in (first..rows.len()).take(slots).enumerate() {
        let (scope_opt, label, total, blocked) = &rows[idx];
        let y = list_y + slot as u16;
        let selected = app.board.selected_scope == *scope_opt;
        let row_rect = Rect::new(body.x, y, content_w, 1);
        app.hits.push(row_rect, HitTarget::BoardProject(idx));

        if selected {
            let rail_style = if projects_focused {
                theme.styles.accent().add_modifier(Modifier::BOLD)
            } else {
                theme.styles.card_rail()
            };
            buf.set_string(row_rect.x, y, rails::RAIL, rail_style);
        }

        let suffix = if *blocked > 0 {
            format!("!{blocked} {total}")
        } else {
            format!("{total}")
        };
        let suf_w = wrap::width(&suffix) as u16;
        let text_x = body.x.saturating_add(2);
        let name_budget = content_w.saturating_sub(suf_w + 3);
        let name_style = if selected {
            theme.styles.bold()
        } else {
            theme.styles.text()
        };
        set_text_clipped(buf, text_x, y, name_budget, label, name_style);
        if content_w > suf_w + 3 {
            let sx = row_rect.right().saturating_sub(suf_w);
            let suf_style = if *blocked > 0 {
                theme.styles.failure()
            } else {
                theme.styles.meta()
            };
            set_text_clipped(buf, sx, y, suf_w, &suffix, suf_style);
        }

        if selected {
            buf.set_style(row_rect, theme.styles.selection());
        }
    }

    if let Some(thumb) = thumb {
        scrollbar::draw_scrollbar(
            buf,
            list_rect.right().saturating_sub(1),
            list_rect.y,
            max_rows,
            thumb,
            theme.styles,
        );
    }
}

fn draw_kanban(buf: &mut Buffer, area: Rect, app: &mut UiApp) {
    if area.is_empty() || area.height < 2 {
        return;
    }
    let theme = app.theme;
    let gap: u16 = if area.width >= 90 { 2 } else { 1 };
    let total_gaps = gap * 4;
    let usable = area.width.saturating_sub(total_gaps);
    let base_w = usable / 5;
    let rem = usable % 5;
    let focused = app.board.focus == BoardFocus::Kanban;
    let show_scope = app.board.selected_scope.is_none();

    let columns: Vec<Option<BoardColumn>> = BOARD_COLUMNS
        .iter()
        .map(|&(status, _)| {
            app.snapshot
                .board
                .as_ref()
                .and_then(|b| b.columns.iter().find(|c| c.status == status).cloned())
        })
        .collect();

    let mut x = area.x;
    for (col_idx, &(_, title)) in BOARD_COLUMNS.iter().enumerate() {
        let w = base_w + u16::from((col_idx as u16) < rem);
        if w < 4 {
            x = x.saturating_add(w + gap);
            continue;
        }
        let col_rect = Rect::new(x, area.y, w, area.height);
        app.board.col_areas[col_idx] = col_rect;
        let active_col = col_idx == app.board.selected_col;
        let col_data = columns[col_idx].as_ref();
        let total = col_data.map(|c| c.total).unwrap_or(0);

        // Row 0: clean borderless column header (zero solid gray brick!).
        let count_str = format!(" {total}");
        let hdr_spans = if active_col {
            vec![
                Span::styled(
                    rails::RAIL,
                    if focused {
                        theme.styles.accent().add_modifier(Modifier::BOLD)
                    } else {
                        theme.styles.card_rail()
                    },
                ),
                Span::raw(" "),
                Span::styled(
                    title.to_owned(),
                    theme.styles.accent().add_modifier(Modifier::BOLD),
                ),
                Span::styled(count_str, theme.styles.meta()),
            ]
        } else {
            vec![
                Span::styled(title.to_owned(), theme.styles.dim()),
                Span::styled(count_str, theme.styles.faint()),
            ]
        };
        set_spans_clipped(buf, col_rect.x, col_rect.y, col_rect.width, hdr_spans);

        // Row 1: focus-aware horizontal rule under each column header.
        chrome::draw_rule(
            buf,
            col_rect.x,
            col_rect.y + 1,
            col_rect.width,
            active_col && focused,
            theme.styles,
        );

        // Column cards starting at Row 2.
        let body_y = col_rect.y.saturating_add(2);
        let body_h = usize::from(col_rect.bottom().saturating_sub(body_y));
        if body_h == 0 {
            x = col_rect.right().saturating_add(gap);
            continue;
        }

        let tasks = col_data.map(|c| c.tasks.as_slice()).unwrap_or(&[]);
        if tasks.is_empty() {
            set_text_clipped(
                buf,
                col_rect.x + 2,
                body_y,
                col_rect.width.saturating_sub(2),
                "—",
                theme.styles.faint(),
            );
            x = col_rect.right().saturating_add(gap);
            continue;
        }

        // 3-row card rhythm: 2 content rows (Title + Subtitle) + 1 blank breathing row.
        let card_content_h: usize = if body_h >= 2 { 2 } else { 1 };
        let card_stride: usize = if body_h >= 4 { 3 } else { card_content_h };
        let visible_cards = if card_stride == 3 {
            (body_h + 1) / 3
        } else {
            body_h / card_stride
        }
        .max(1);
        let selected_row = if active_col {
            app.board.selected_row.min(tasks.len().saturating_sub(1))
        } else {
            0
        };
        let max_scroll = tasks.len().saturating_sub(visible_cards);
        let mut scroll = app.board.col_scrolls[col_idx].min(max_scroll);
        if active_col && !app.board.col_free_scroll[col_idx] {
            if selected_row < scroll {
                scroll = selected_row;
            } else if selected_row >= scroll + visible_cards {
                scroll = (selected_row + 1).saturating_sub(visible_cards);
            }
        }
        app.board.col_scrolls[col_idx] = scroll;

        for (offset, task) in tasks.iter().enumerate().skip(scroll).take(visible_cards) {
            let y = body_y + ((offset - scroll) * card_stride) as u16;
            let row_h = (card_content_h as u16).min(col_rect.bottom().saturating_sub(y));
            if row_h == 0 {
                break;
            }
            let selected = active_col && offset == app.board.selected_row;
            let card_rect = Rect::new(col_rect.x, y, col_rect.width, row_h);
            app.hits.push(
                card_rect,
                HitTarget::BoardColumnTask {
                    col: col_idx,
                    row: offset,
                },
            );

            if selected {
                let rail_style = if focused {
                    theme.styles.accent().add_modifier(Modifier::BOLD)
                } else {
                    theme.styles.card_rail()
                };
                for r in card_rect.y..card_rect.bottom() {
                    buf.set_string(card_rect.x, r, rails::RAIL, rail_style);
                }
            }

            let blocked = task
                .blocked_reason
                .as_deref()
                .is_some_and(|r| !r.trim().is_empty())
                && !matches!(task.status.as_str(), "done" | "cancelled");
            // Uniform 2-col left prefix (`▎ ` on selected, `  ` on unselected)
            // keeps every title and subtitle aligned on the exact same baseline.
            let text_x = col_rect.x.saturating_add(2);
            let text_w = col_rect.width.saturating_sub(2);
            let mut spans = Vec::new();
            if blocked {
                spans.push(Span::styled(
                    "! ",
                    theme.styles.failure().add_modifier(Modifier::BOLD),
                ));
            }
            let title_budget = usize::from(text_w).saturating_sub(if blocked { 2 } else { 0 });
            spans.push(Span::styled(
                single_line_preview(&task.title, title_budget),
                if selected {
                    theme.styles.bold()
                } else {
                    theme.styles.text()
                },
            ));
            set_spans_clipped(buf, text_x, y, text_w, spans);

            if row_h >= 2 {
                let resolved_wp = resolve_worker_display_identity(
                    task.worker_label.as_deref(),
                    task.worker_role.as_deref(),
                    task.worker_profile.as_deref(),
                    &app.snapshot.router_status.agent_names,
                    "",
                );
                let friendly_wp = (!resolved_wp.is_empty()).then_some(resolved_wp);
                let sub = format_board_card_subtitle(
                    &task.scope,
                    task.revision,
                    friendly_wp.as_deref(),
                    show_scope,
                    usize::from(text_w),
                );
                set_text_clipped(buf, text_x, y + 1, text_w, &sub, theme.styles.meta());
            }

            if selected {
                buf.set_style(card_rect, theme.styles.selection());
            }
        }

        x = col_rect.right().saturating_add(gap);
    }
}

fn compact_board_worker_label(wp: &str) -> &str {
    let trimmed = wp.trim();
    if trimmed.eq_ignore_ascii_case("SuperAgent Worker") {
        "Worker"
    } else {
        trimmed
    }
}

fn format_board_card_subtitle(
    scope: &str,
    revision: i64,
    friendly_wp: Option<&str>,
    show_scope: bool,
    max_w: usize,
) -> String {
    let rev_short = format!("r{revision}");
    let wp = friendly_wp
        .map(compact_board_worker_label)
        .filter(|s| !s.is_empty());
    if show_scope {
        if let Some(wp) = wp {
            let with_wp = format!("{scope} · {wp}");
            if wrap::width(&with_wp) <= max_w {
                return with_wp;
            }
        }
        return format!("{scope} · {rev_short}");
    }
    if let Some(wp) = wp {
        let full = format!("{wp} · {rev_short}");
        if wrap::width(&full) <= max_w {
            return full;
        }
        if wrap::width(wp) <= max_w {
            return wp.to_owned();
        }
        return rev_short;
    }
    let rev_long = format!("rev {revision}");
    if wrap::width(&rev_long) <= max_w {
        rev_long
    } else {
        rev_short
    }
}

fn draw_board_detail(buf: &mut Buffer, area: Rect, scrollbar_x: u16, app: &mut UiApp) {
    if area.is_empty() || area.height < 2 {
        return;
    }
    let theme = app.theme;
    let detail_focused = app.board.focus == BoardFocus::Detail;
    let hdr_rect = Rect::new(area.x, area.y, area.width, 1);

    let fallback_row = selected_board_task(app).cloned();
    let expected_task_id = fallback_row
        .as_ref()
        .map(|row| row.id.as_str())
        .or(app.board.selected_task_id.as_deref());
    let dossier = app
        .snapshot
        .board_task_dossier
        .as_ref()
        .filter(|d| expected_task_id == Some(d.task.id.as_str()))
        .cloned();

    let matching_memories: Vec<MemoryRow> = app
        .snapshot
        .board_memories
        .iter()
        .filter(|m| {
            m.active
                && app
                    .board
                    .selected_scope
                    .as_deref()
                    .is_none_or(|sc| m.scope == sc)
        })
        .cloned()
        .collect();
    let show_memory_scope = app.board.selected_scope.is_none();

    let (title, scope, status, rev, task_id, blocked) = if let Some(d) = dossier.as_ref() {
        let blk = d
            .task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| !r.trim().is_empty())
            && !matches!(d.task.status.as_str(), "done" | "cancelled");
        (
            d.task.title.clone(),
            d.task.scope.clone(),
            d.task.status.clone(),
            d.task.revision,
            Some(d.task.id.clone()),
            blk,
        )
    } else if let Some(row) = fallback_row.as_ref() {
        let blk = row
            .blocked_reason
            .as_deref()
            .is_some_and(|r| !r.trim().is_empty())
            && !matches!(row.status.as_str(), "done" | "cancelled");
        (
            row.title.clone(),
            row.scope.clone(),
            row.status.clone(),
            row.revision,
            Some(row.id.clone()),
            blk,
        )
    } else {
        set_text_clipped(
            buf,
            hdr_rect.x,
            hdr_rect.y,
            hdr_rect.width,
            "No task selected",
            theme.styles.dim(),
        );
        if !matching_memories.is_empty() && area.height >= 3 {
            let body_y = hdr_rect.bottom().saturating_add(1);
            let body_h = area.bottom().saturating_sub(body_y);
            let mut mem_doc = RenderedDoc::default();
            append_board_memories_section(
                &mut mem_doc,
                &matching_memories,
                usize::from(area.width),
                show_memory_scope,
                app.readonly_board,
                &theme,
            );
            app.board.left_doc.set_doc(mem_doc, false);
            app.board.left_doc.render(
                buf,
                Rect::new(area.x, body_y, area.width, body_h),
                scrollbar_x,
                false,
                &theme,
                &mut app.hits,
                HitTarget::BoardDetailLeftViewport,
            );
        }
        return;
    };

    let mut right_used: u16 = 0;
    if !app.readonly_board
        && let Some(tid) = &task_id
    {
        let btn = "[Open Thread ↗]";
        let bw = wrap::width(btn) as u16;
        if hdr_rect.width > bw + 10 {
            let bx = hdr_rect.right().saturating_sub(bw);
            buf.set_string(
                bx,
                hdr_rect.y,
                btn,
                theme.styles.accent().add_modifier(Modifier::BOLD),
            );
            app.hits.push(
                Rect::new(bx, hdr_rect.y, bw, 1),
                HitTarget::BoardViewInThreads(tid.clone()),
            );
            right_used = bw + 2;
        }
    }

    let (glyph, gstyle) = status_glyph_and_style(&status, blocked, &theme);
    let mut hdr_spans = vec![
        Span::styled(format!("{glyph} "), gstyle),
        Span::styled(title, theme.styles.bold()),
        Span::styled(format!(" · {scope}"), theme.surface.tag_project_style()),
        Span::styled(format!(" · {status} · rev {rev}"), theme.styles.meta()),
    ];
    if detail_focused {
        hdr_spans.push(Span::styled(" · scrolling", theme.styles.accent()));
    }
    set_spans_clipped(
        buf,
        hdr_rect.x,
        hdr_rect.y,
        hdr_rect.width.saturating_sub(right_used),
        hdr_spans,
    );

    let body_y = hdr_rect.bottom().saturating_add(1);
    let body_h = area.bottom().saturating_sub(body_y);
    if body_h == 0 {
        return;
    }

    let Some(dossier) = dossier else {
        set_text_clipped(
            buf,
            area.x,
            body_y,
            area.width,
            "Loading details…",
            theme.styles.dim(),
        );
        return;
    };

    let tz = app.display_time_zone().clone();
    let agent_names = &app.snapshot.router_status.agent_names;
    let readonly_board = app.readonly_board;
    if area.width >= 60 {
        app.board.detail_narrow_combined = false;
        let left_w = (area.width.saturating_sub(3)) / 2;
        let left_rect = Rect::new(area.x, body_y, left_w, body_h);
        let div_x = left_rect.right().saturating_add(1);
        for row in body_y..area.bottom() {
            buf.set_string(div_x, row, "│", theme.styles.card_rail());
        }
        let rx = div_x.saturating_add(2);
        let right_rect = Rect::new(rx, body_y, area.right().saturating_sub(rx), body_h);

        let left_doc = build_board_goal_doc(&dossier, usize::from(left_rect.width), &theme)
            .with_mermaid_source(MermaidSource::BoardLeft);
        let right_doc = build_board_reports_doc(
            &dossier,
            agent_names,
            &matching_memories,
            show_memory_scope,
            readonly_board,
            usize::from(right_rect.width),
            &tz,
            &theme,
        )
        .with_mermaid_source(MermaidSource::BoardRight);

        app.board.left_doc.set_doc(left_doc, false);
        app.board.left_doc.render(
            buf,
            left_rect,
            div_x.saturating_sub(1),
            false,
            &theme,
            &mut app.hits,
            HitTarget::BoardDetailLeftViewport,
        );

        app.board.right_doc.set_doc(right_doc, false);
        app.board.right_doc.render(
            buf,
            right_rect,
            scrollbar_x,
            false,
            &theme,
            &mut app.hits,
            HitTarget::BoardDetailRightViewport,
        );
    } else {
        app.board.detail_narrow_combined = true;
        let mut combined = build_board_goal_doc(&dossier, usize::from(area.width), &theme);
        combined.push_blank();
        let reports = build_board_reports_doc(
            &dossier,
            agent_names,
            &matching_memories,
            show_memory_scope,
            readonly_board,
            usize::from(area.width),
            &tz,
            &theme,
        );
        combined.append_doc(reports);
        combined.set_mermaid_source(MermaidSource::BoardCombined);
        app.board.left_doc.set_doc(combined, false);
        app.board.left_doc.render(
            buf,
            Rect::new(area.x, body_y, area.width, body_h),
            scrollbar_x,
            false,
            &theme,
            &mut app.hits,
            HitTarget::BoardDetailLeftViewport,
        );
        app.board.right_doc.area = Rect::default();
        app.board.right_doc.scrollbar = None;
    }
}

fn build_board_goal_doc(dossier: &TaskDossier, width: usize, theme: &ThemeBundle) -> RenderedDoc {
    let mut doc = RenderedDoc::default();
    if let Some(reason) = dossier.task.blocked_reason.as_deref().filter(|r| {
        !r.trim().is_empty() && !matches!(dossier.task.status.as_str(), "done" | "cancelled")
    }) {
        append_callout(
            &mut doc,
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
    }
    doc.push_chrome(Line::from(Span::styled(
        "GOAL & ACCEPTANCE",
        theme.styles.meta().add_modifier(Modifier::BOLD),
    )));
    if dossier.goal.trim().is_empty() {
        doc.push_line(Line::from(Span::styled(
            "No goal recorded.",
            theme.styles.dim(),
        )));
    } else {
        append_markdown_to_doc(
            &mut doc,
            &dossier.goal,
            width,
            0,
            theme.styles.text(),
            theme,
        );
    }
    let acc = format_acceptance_markdown(&dossier.acceptance);
    if !acc.is_empty() {
        doc.push_blank();
        append_markdown_to_doc(&mut doc, &acc, width, 0, theme.styles.dim(), theme);
    }
    doc
}

#[allow(clippy::too_many_arguments)]
fn build_board_reports_doc(
    dossier: &TaskDossier,
    agent_names: &HashMap<String, String>,
    memories: &[MemoryRow],
    show_memory_scope: bool,
    readonly_board: bool,
    width: usize,
    tz: &TimeZone,
    theme: &ThemeBundle,
) -> RenderedDoc {
    let mut doc = RenderedDoc::default();
    doc.push_chrome(Line::from(Span::styled(
        "WORKER & REVISION-VERIFIED REPORTS",
        theme.styles.meta().add_modifier(Modifier::BOLD),
    )));
    if let Some(w) = &dossier.assignment {
        let (glyph, gstyle) = status_glyph_and_style(&w.status, false, theme);
        let worker_label = resolve_worker_display_identity(
            w.label.as_deref(),
            w.role.as_deref(),
            Some(&w.worker_profile),
            agent_names,
            "Worker",
        );
        let worker_style = worker_role_identity_style(w.role.as_deref(), w.label.as_deref(), theme);
        doc.push_line(Line::from(vec![
            Span::styled(format!("{glyph} Worker: "), gstyle),
            Span::styled(worker_label, worker_style),
            Span::styled(format!(" · {}", w.status), theme.styles.dim()),
        ]));
    } else {
        doc.push_line(Line::from(Span::styled("Unassigned", theme.styles.dim())));
    }
    doc.push_blank();
    if dossier.reports.is_empty() {
        doc.push_line(Line::from(Span::styled(
            "No reports submitted yet.",
            theme.styles.dim(),
        )));
    } else {
        for (idx, r) in dossier.reports.iter().enumerate() {
            let (glyph, gstyle) = status_glyph_and_style(&r.kind, false, theme);
            let mut row_spans = if r.accepted {
                let label = if idx == 0 {
                    format!("{glyph} Latest Report: {} (accepted ✓)", r.kind)
                } else {
                    format!("{glyph} {} (accepted ✓)", r.kind)
                };
                vec![
                    Span::raw(" "),
                    Span::styled(label, theme.styles.success()),
                    Span::styled(
                        format!(" · {}", format_time_hhmm(r.created_at, tz)),
                        theme.styles.meta(),
                    ),
                ]
            } else {
                let rev = if r.current {
                    Span::styled(
                        format!(
                            "✓ current (rev {})",
                            r.revision.unwrap_or(dossier.task.revision)
                        ),
                        theme.styles.success(),
                    )
                } else {
                    Span::styled(
                        format!(
                            "stale (rev {})",
                            r.revision
                                .map(|v| v.to_string())
                                .unwrap_or_else(|| "?".to_owned())
                        ),
                        theme.styles.faint(),
                    )
                };
                vec![
                    Span::raw(" "),
                    Span::styled(format!("{glyph} {} ", r.kind), gstyle),
                    rev,
                    Span::styled(
                        format!(" · {}", format_time_hhmm(r.created_at, tz)),
                        theme.styles.meta(),
                    ),
                ]
            };
            if !r.reviewed_report_ids.is_empty() {
                row_spans.push(Span::styled(
                    format!(
                        " · reviewed {}",
                        rails::plural(r.reviewed_report_ids.len() as u64, "report")
                    ),
                    theme.styles.meta(),
                ));
            }
            if r.approvable {
                row_spans.push(Span::styled(" · approvable", theme.styles.success()));
            }
            doc.push_line(rails::rail_row(
                if r.current {
                    gstyle
                } else {
                    theme.styles.faint()
                },
                row_spans,
                width,
            ));
            let st = if r.current {
                theme.styles.text()
            } else {
                theme.styles.dim()
            };
            append_markdown_to_doc(&mut doc, &r.summary, width, 2, st, theme);
            doc.push_blank();
        }
    }
    if !memories.is_empty() {
        doc.push_blank();
        append_board_memories_section(
            &mut doc,
            memories,
            width,
            show_memory_scope,
            readonly_board,
            theme,
        );
    }
    doc
}

fn append_board_memories_section(
    doc: &mut RenderedDoc,
    memories: &[MemoryRow],
    width: usize,
    show_scope: bool,
    readonly_board: bool,
    theme: &ThemeBundle,
) {
    if memories.is_empty() {
        return;
    }
    doc.push_chrome(Line::from(Span::styled(
        format!("MEMORY ({})", memories.len()),
        theme.styles.meta().add_modifier(Modifier::BOLD),
    )));
    let target_w = width.saturating_sub(2).max(12);
    let forget_lbl = "[Forget]";
    let forget_w = wrap::width(forget_lbl);
    for mem in memories {
        let row_idx = doc.lines.len();
        let key_prefix = if show_scope {
            format!("• {}/{}: ", mem.scope, mem.key)
        } else {
            format!("• {}: ", mem.key)
        };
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
                row_idx,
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
