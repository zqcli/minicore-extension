mod detail;
mod overview;
mod theme;

#[cfg(not(test))]
use theme::Theme;
#[cfg(test)]
pub(super) use theme::{Theme, cell, format_reset, percentage, truncate};
use theme::{pad_line, profile_health, row_rect, truncate as clip};

use super::{
    app::{App, Profile, ViewMode},
    probe::ProfileStatus,
};
use jiff::Timestamp;
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
};
use unicode_width::UnicodeWidthStr;

fn tab_style(active: bool, theme: &Theme) -> Style {
    if !active {
        return Style::default();
    }
    if theme.plain {
        Style::default().add_modifier(Modifier::REVERSED | Modifier::BOLD)
    } else {
        Style::default()
            .bg(theme.pill_bg)
            .add_modifier(Modifier::BOLD)
    }
}

fn build_profile_tab(
    profile: &Profile,
    active: bool,
    width: usize,
    max_label: usize,
    theme: &Theme,
) -> (Vec<Span<'static>>, usize) {
    let (dot, dot_color, pct_or_stale) = profile_health(profile, theme);
    let base = tab_style(active, theme);
    let pad = usize::from(width >= 20);
    let show_mark = active && (theme.plain || width < 24);
    let is_stale = profile.previous.is_some();
    let suffix = match (&profile.status, is_stale, pct_or_stale) {
        (_, true, Some(tag)) if width >= 28 => Some((format!(" {tag}"), theme.warning)),
        (ProfileStatus::Error(_) | ProfileStatus::Unavailable(_), false, _) if width >= 44 => {
            Some((" err".to_owned(), theme.failure))
        }
        (_, false, Some(p)) if width >= 28 => Some((format!(" {p}"), dot_color)),
        _ => None,
    };
    let label = clip(&profile.label, max_label);
    let mut spans = Vec::with_capacity(6);
    if pad > 0 {
        spans.push(Span::styled(" ", base));
    }
    if show_mark {
        let mark_style = if theme.plain {
            base
        } else {
            base.fg(theme.accent)
        };
        spans.push(Span::styled("› ", mark_style));
    }
    let dot_style = if theme.plain {
        base
    } else {
        base.fg(dot_color)
    };
    spans.push(Span::styled(format!("{dot} "), dot_style));
    let label_style = if theme.plain {
        base
    } else if active {
        base.fg(theme.text)
    } else {
        base.fg(theme.dim)
    };
    spans.push(Span::styled(label, label_style));
    if let Some((text, color)) = suffix {
        let s = if theme.plain { base } else { base.fg(color) };
        spans.push(Span::styled(text, s));
    }
    if pad > 0 {
        spans.push(Span::styled(" ", base));
    }
    let total_width = spans.iter().map(Span::width).sum();
    (spans, total_width)
}

struct TabFlags {
    showed_updated: bool,
    showed_stale: bool,
}

fn right_status_candidates(app: &App, theme: &Theme) -> (Vec<(String, bool, bool)>, Color) {
    let total = app.profiles.len();
    let done = app
        .profiles
        .iter()
        .filter(|p| matches!(p.status, ProfileStatus::Ready(_) | ProfileStatus::Empty))
        .count();
    if app.mode == ViewMode::Overview {
        let any_stale = app.profiles.iter().any(|p| p.previous.is_some());
        let any_loading = app
            .profiles
            .iter()
            .any(|p| matches!(p.status, ProfileStatus::Loading));
        let (list, color) = if any_stale {
            (
                vec![
                    (format!("{done}/{total} ready · stale"), false, true),
                    (format!("{done}/{total} · stale"), false, true),
                    ("stale".into(), false, true),
                ],
                theme.warning,
            )
        } else if any_loading {
            (
                vec![
                    (format!("{done}/{total} ready · loading"), false, false),
                    (format!("{done}/{total}"), false, false),
                ],
                theme.meta,
            )
        } else {
            (
                vec![
                    (format!("{done}/{total} ready"), false, false),
                    (format!("{done}/{total}"), false, false),
                ],
                theme.meta,
            )
        };
        return (list, color);
    }
    let profile = &app.profiles[app.selected];
    let state = match profile.status {
        ProfileStatus::Loading => "Loading",
        ProfileStatus::Ready(_) => "Ready",
        ProfileStatus::Empty => "Empty",
        ProfileStatus::Unavailable(_) => "Unavailable",
        ProfileStatus::Error(_) => "Error",
    };
    if profile.previous.is_some() {
        let mut items = Vec::new();
        if let Some(upd) = &profile.updated {
            items.push((format!("{state} · stale · {upd}"), true, true));
            items.push((format!("stale · {upd}"), true, true));
        } else {
            items.push((format!("{state} · stale"), false, true));
        }
        items.push(("stale".into(), false, true));
        return (items, theme.warning);
    }
    match profile.status {
        ProfileStatus::Unavailable(_) | ProfileStatus::Error(_) => {
            (vec![(state.into(), false, false)], theme.failure)
        }
        ProfileStatus::Loading => (vec![("Loading…".into(), false, false)], theme.meta),
        ProfileStatus::Ready(_) | ProfileStatus::Empty => {
            let mut items = Vec::new();
            if let Some(upd) = &profile.updated {
                if total > 1 {
                    items.push((format!("updated {upd} · {done}/{total}"), true, false));
                    items.push((format!("{upd} · {done}/{total}"), true, false));
                } else {
                    items.push((format!("updated {upd}"), true, false));
                }
                items.push((upd.clone(), true, false));
            } else if total > 1 {
                items.push((format!("{done}/{total}"), false, false));
            }
            (items, theme.meta)
        }
    }
}

fn draw_tabs(frame: &mut Frame<'_>, app: &mut App, area: Rect, y: u16, theme: &Theme) -> TabFlags {
    let width = usize::from(area.width);
    let mut x = area.x;
    if width < 12 {
        let label = format!("› {}", app.profiles[app.selected].label);
        let style = tab_style(true, theme);
        let line = pad_line(
            Line::from(Span::styled(clip(&label, width), style)),
            width,
            style,
        );
        app.tab_hits.push((row_rect(area, y), Some(app.selected)));
        frame.render_widget(line, row_rect(area, y));
        return TabFlags {
            showed_updated: false,
            showed_stale: false,
        };
    }

    let multiple = app.profiles.len() > 1;
    let show_all = multiple && width >= 20;
    let all_text = " All ";
    let all_w = if show_all { all_text.width() } else { 0 };
    let reserve_all = if show_all { all_w + 1 } else { 0 };
    let budget = width.saturating_sub(reserve_all);
    let max_label = if multiple {
        (budget / 2).saturating_sub(6).clamp(4, 20)
    } else {
        budget.saturating_sub(6).clamp(4, 28)
    };
    let built: Vec<(Vec<Span<'static>>, usize)> = app
        .profiles
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let active = app.mode == ViewMode::Detail && i == app.selected;
            build_profile_tab(p, active, width, max_label, theme)
        })
        .collect();

    let mut start = app.selected;
    let mut end = app.selected + 1;
    let mut used = built[start].1;
    loop {
        let mut grew = false;
        if start > 0 && used + 1 + built[start - 1].1 <= budget {
            start -= 1;
            used += 1 + built[start].1;
            grew = true;
        }
        if end < built.len() && used + 1 + built[end].1 <= budget {
            used += 1 + built[end].1;
            end += 1;
            grew = true;
        }
        if !grew {
            break;
        }
    }

    let mut spans = Vec::new();
    for (i, (tab_spans, tab_w)) in built.into_iter().enumerate().take(end).skip(start) {
        if i > start {
            spans.push(Span::raw(" "));
            x = x.saturating_add(1);
        }
        let clipped_w = tab_w.min(usize::from(area.right().saturating_sub(x)));
        if clipped_w > 0 {
            app.tab_hits
                .push((Rect::new(x, y, clipped_w as u16, 1), Some(i)));
            x = x.saturating_add(clipped_w as u16);
        }
        spans.extend(tab_spans);
    }

    if show_all && usize::from(x.saturating_sub(area.x)) + 1 + all_w <= width {
        spans.push(Span::raw(" "));
        x = x.saturating_add(1);
        let active = app.mode == ViewMode::Overview;
        let base = tab_style(active, theme);
        let style = if theme.plain {
            base
        } else if active {
            base.fg(theme.accent)
        } else {
            base.fg(theme.dim)
        };
        app.tab_hits.push((Rect::new(x, y, all_w as u16, 1), None));
        spans.push(Span::styled(all_text, style));
        x = x.saturating_add(all_w as u16);
    }

    let left_used = usize::from(x.saturating_sub(area.x));
    let (candidates, status_color) = right_status_candidates(app, theme);
    let mut flags = TabFlags {
        showed_updated: false,
        showed_stale: false,
    };
    if let Some((status, has_updated, has_stale)) = candidates
        .into_iter()
        .find(|(text, _, _)| left_used + 2 + text.width() <= width)
    {
        let pad = width.saturating_sub(left_used + status.width());
        if pad > 0 {
            spans.push(Span::raw(" ".repeat(pad)));
        }
        spans.push(Span::styled(status, theme.fg(status_color)));
        flags.showed_updated = has_updated;
        flags.showed_stale = has_stale;
    }

    frame.render_widget(Line::from(spans), row_rect(area, y));
    flags
}

fn draw_hints(frame: &mut Frame<'_>, app: &App, area: Rect, y: u16, theme: &Theme) {
    let width = usize::from(area.width);
    let multiple = app.profiles.len() > 1;
    let right_pair: (&str, &str) = if width >= 12 {
        ("esc/F6", "close")
    } else if width >= 8 {
        ("F6", "close")
    } else if width >= 6 {
        ("esc/F6", "")
    } else {
        ("F6", "")
    };
    let right_raw = if right_pair.1.is_empty() {
        right_pair.0.to_owned()
    } else {
        format!("{} {}", right_pair.0, right_pair.1)
    };
    let right_w = right_raw.width().min(width);

    let profile_key = multiple.then(|| format!("Tab/1-{}", app.profiles.len().min(9)));
    let left_items: Vec<(&str, &str)> = match app.mode {
        ViewMode::Detail => {
            let mut items = Vec::new();
            if let Some(key) = profile_key.as_deref() {
                items.push((key, "profile"));
                items.push(("a", "overview"));
            }
            items.push(("r", "refresh"));
            items.push(("↑↓", "scroll"));
            items
        }
        ViewMode::Overview => vec![
            ("↑↓", "select"),
            ("Enter", "open"),
            ("a", "detail"),
            ("r", "refresh"),
        ],
    };

    let mut left_spans = Vec::new();
    let mut left_w = 0;
    let max_left = width.saturating_sub(right_w + usize::from(right_w > 0) * 2);
    for (key, action) in left_items {
        let gap = if left_w == 0 { 0 } else { 2 };
        let item_w = key.width() + 1 + action.width();
        if left_w + gap + item_w > max_left {
            continue;
        }
        if gap > 0 {
            left_spans.push(Span::raw("  "));
            left_w += gap;
        }
        left_spans.push(Span::styled(key.to_owned(), theme.fg(theme.accent)));
        left_spans.push(Span::styled(format!(" {action}"), theme.fg(theme.meta)));
        left_w += item_w;
    }

    let gap = width.saturating_sub(left_w + right_w);
    if gap > 0 {
        left_spans.push(Span::raw(" ".repeat(gap)));
    }
    if width < 6 {
        left_spans.push(Span::styled(
            clip(&right_raw, width),
            theme.fg(theme.accent),
        ));
    } else {
        left_spans.push(Span::styled(right_pair.0, theme.fg(theme.accent)));
        if !right_pair.1.is_empty() {
            left_spans.push(Span::styled(
                format!(" {}", right_pair.1),
                theme.fg(theme.meta),
            ));
        }
    }
    frame.render_widget(Line::from(left_spans), row_rect(area, y));
}

fn draw_rule(frame: &mut Frame<'_>, area: Rect, y: u16, theme: &Theme) {
    let text = "─".repeat(usize::from(area.width));
    frame.render_widget(Line::styled(text, theme.fg(theme.rule)), row_rect(area, y));
}

pub(super) fn draw_with_theme(frame: &mut Frame<'_>, app: &mut App, theme: &Theme, now: Timestamp) {
    app.tab_hits.clear();
    app.overview_hits.clear();
    let area = frame.area();
    if area.is_empty() {
        return;
    }
    let mut y = area.y;
    let flags = draw_tabs(frame, app, area, y, theme);
    if area.height < 2 {
        return;
    }
    let bottom = area.bottom() - 1;
    draw_hints(frame, app, area, bottom, theme);
    y += 1;

    let body_bottom = if area.height >= 5 {
        draw_rule(frame, area, y, theme);
        y += 1;
        draw_rule(frame, area, bottom - 1, theme);
        bottom - 1
    } else {
        bottom
    };

    if let Some(notice) = app.notice
        && y < body_bottom
    {
        frame.render_widget(
            Line::styled(
                clip(notice, usize::from(area.width)),
                theme.fg(theme.warning),
            ),
            row_rect(area, y),
        );
        y += 1;
    }
    if y >= body_bottom {
        return;
    }

    let body = Rect::new(area.x, y, area.width, body_bottom - y);
    match app.mode {
        ViewMode::Detail => detail::draw(
            frame,
            app,
            body,
            theme,
            now,
            flags.showed_updated,
            flags.showed_stale,
        ),
        ViewMode::Overview => overview::draw(frame, app, body, theme, now),
    }
}

pub(super) fn draw(frame: &mut Frame<'_>, app: &mut App) {
    let theme = Theme::detect();
    draw_with_theme(frame, app, &theme, Timestamp::now());
}
