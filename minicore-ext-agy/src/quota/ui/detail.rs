use super::theme::{
    GroupHealth, Theme, cell, format_pct, format_reset_fit, group_health, pad_line,
    percentage_themed, row_rect, truncate,
};
use crate::quota::{
    app::{App, Profile},
    probe::{Bucket, Group, ProfileStatus},
};
use jiff::Timestamp;
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
};
use unicode_width::UnicodeWidthStr;

struct DetailLayout {
    name: usize,
    val: usize,
    bar: usize,
    gap: usize,
    reset: usize,
}

impl DetailLayout {
    fn new(width: usize) -> Self {
        let indent = 2;
        let val = 6;
        if width < 46 {
            let gap = usize::from(width >= 24);
            let avail = width.saturating_sub(indent + val + gap * 2);
            let name = (avail * 3 / 5).clamp(avail.min(6), avail.min(12));
            let reset = avail.saturating_sub(name);
            return Self {
                name,
                val,
                bar: 0,
                gap,
                reset,
            };
        }
        let (name, bar, gap) = if width >= 84 {
            (14, width.saturating_sub(60).clamp(16, 24), 2)
        } else if width >= 68 {
            (10, 16, 2)
        } else if width >= 56 {
            (9, 12, 1)
        } else {
            (8, 10, 1)
        };
        let fixed = indent + name + gap + val + 1 + bar + gap;
        let reset = width.saturating_sub(fixed);
        Self {
            name,
            val,
            bar,
            gap,
            reset,
        }
    }
}

fn format_models(models: &[String]) -> Option<String> {
    if models.is_empty() {
        return None;
    }
    let prefix = if models.len() >= 2 {
        models[0]
            .split_once(' ')
            .map(|(word, _)| format!("{word} "))
            .filter(|p| {
                models.iter().all(|m| {
                    m.strip_prefix(p.as_str())
                        .is_some_and(|rest| !rest.is_empty())
                })
            })
    } else {
        None
    };
    let joined = models
        .iter()
        .map(|m| {
            prefix
                .as_deref()
                .and_then(|p| m.strip_prefix(p))
                .unwrap_or(m.as_str())
        })
        .collect::<Vec<_>>()
        .join(" · ");
    (!joined.is_empty()).then_some(joined)
}

fn is_redundant_window(name: &str, window: &str) -> bool {
    let lower_name = name.to_ascii_lowercase();
    let lower_win = window.to_ascii_lowercase();
    (lower_win == "weekly" && lower_name.contains("weekly"))
        || (lower_win == "5h"
            && (lower_name.contains("5-hour")
                || lower_name.contains("5h")
                || lower_name.contains("five hour")))
        || (lower_win == "daily" && lower_name.contains("daily"))
}

fn bucket_label(bucket: &Bucket) -> String {
    let stripped = bucket
        .name
        .strip_suffix(" Remaining")
        .unwrap_or(&bucket.name)
        .trim();
    let short = match stripped {
        "Weekly Limit" => "Weekly",
        "Five Hour Limit" => "5-Hour",
        other => other,
    };
    let win = bucket.window.trim();
    if win.is_empty() || short.eq_ignore_ascii_case(win) || is_redundant_window(short, win) {
        short.to_owned()
    } else {
        format!("{short} · {win}")
    }
}

fn group_badge(group: &Group, theme: &Theme) -> (&'static str, Color) {
    match group_health(group) {
        GroupHealth::Empty => ("Empty", theme.dim),
        GroupHealth::Paused => ("Paused", theme.dim),
        GroupHealth::Exhausted { weekly: true } => ("Weekly exhausted", theme.failure),
        GroupHealth::Exhausted { weekly: false } => ("Exhausted", theme.failure),
        GroupHealth::Critical => ("Critical", theme.failure),
        GroupHealth::Low => ("Low", theme.warning),
        GroupHealth::Partial => ("Partial", theme.dim),
        GroupHealth::Unknown => ("Unknown", theme.dim),
        GroupHealth::Available => ("Available", theme.success),
    }
}

fn disabled_reason(bucket: &Bucket) -> &'static str {
    if bucket
        .description
        .as_deref()
        .is_some_and(|d| d.to_ascii_lowercase().contains("weekly"))
    {
        "weekly limit active"
    } else {
        "disabled"
    }
}

fn group_header(group: &Group, width: usize, theme: &Theme) -> Line<'static> {
    let (badge, badge_color) = group_badge(group, theme);
    let badge_w = badge.width();
    let title_style = theme.fg(theme.text).add_modifier(Modifier::BOLD);
    if width <= badge_w + 4 {
        return Line::from(Span::styled(truncate(&group.name, width), title_style));
    }
    let name_budget = width.saturating_sub(badge_w + 2);
    let title = truncate(&group.name, name_budget);
    let mut used = title.width();
    let mut spans = vec![Span::styled(title, title_style)];
    if let Some(models) = format_models(&group.models) {
        let avail = name_budget.saturating_sub(used + 2);
        if avail >= 4 {
            let trimmed = truncate(&models, avail);
            used += 2 + trimmed.width();
            spans.push(Span::raw("  "));
            spans.push(Span::styled(trimmed, theme.fg(theme.meta)));
        }
    }
    let gap = width.saturating_sub(used + badge_w);
    if gap > 0 {
        spans.push(Span::raw(" ".repeat(gap)));
    }
    spans.push(Span::styled(badge, theme.fg(badge_color)));
    Line::from(spans)
}

fn bucket_row(
    bucket: &Bucket,
    layout: &DetailLayout,
    theme: &Theme,
    now: Timestamp,
) -> Line<'static> {
    let gap = " ".repeat(layout.gap);
    let mut spans = vec![
        Span::raw("  "),
        Span::styled(
            cell(&bucket_label(bucket), layout.name),
            theme.fg(theme.text),
        ),
        Span::raw(gap.clone()),
    ];
    if bucket.disabled {
        spans.push(Span::styled(
            format!("{:>w$}", "paused", w = layout.val),
            theme.fg(theme.faint),
        ));
        if layout.bar > 0 {
            spans.push(Span::raw(" "));
            spans.push(Span::styled("─".repeat(layout.bar), theme.fg(theme.faint)));
        }
        if layout.reset > 0 {
            spans.push(Span::raw(gap));
            spans.push(Span::styled(
                truncate(disabled_reason(bucket), layout.reset),
                theme.fg(theme.meta),
            ));
        }
        return Line::from(spans);
    }

    let (label, color) = percentage_themed(bucket.remaining, theme);
    spans.push(Span::styled(
        format!("{label:>w$}", w = layout.val),
        theme.fg(color),
    ));
    if layout.bar > 0 {
        spans.push(Span::raw(" "));
        match bucket.remaining {
            Some(value) => {
                let filled = ((value * layout.bar as f64).round() as usize).min(layout.bar);
                if filled > 0 {
                    spans.push(Span::styled("█".repeat(filled), theme.fg(color)));
                }
                if filled < layout.bar {
                    spans.push(Span::styled(
                        "░".repeat(layout.bar - filled),
                        theme.fg(theme.faint),
                    ));
                }
            }
            None => spans.push(Span::styled("·".repeat(layout.bar), theme.fg(theme.faint))),
        }
    }
    if layout.reset > 0 {
        let reset = format_reset_fit(
            bucket.reset.as_deref(),
            bucket.reset_at,
            now,
            bucket.remaining,
            layout.reset,
        );
        spans.push(Span::raw(gap));
        spans.push(Span::styled(reset, theme.fg(theme.meta)));
    }
    Line::from(spans)
}

fn find_switch_tip(app: &App) -> Option<(String, String)> {
    let cur = &app.profiles[app.selected];
    if cur.previous.is_some() {
        return None;
    }
    let ProfileStatus::Ready(cur_groups) = &cur.status else {
        return None;
    };
    let total = app.profiles.len();
    for group in cur_groups {
        let has_exhausted = group
            .buckets
            .iter()
            .any(|b| !b.disabled && b.remaining.is_some_and(|v| v <= 0.0));
        if !has_exhausted {
            continue;
        }
        let best = app
            .profiles
            .iter()
            .enumerate()
            .filter(|(idx, _)| *idx != app.selected)
            .filter_map(|(idx, profile)| {
                if profile.previous.is_some() {
                    return None;
                }
                let ProfileStatus::Ready(groups) = &profile.status else {
                    return None;
                };
                let other_group = groups.iter().find(|g| g.name == group.name)?;
                let active: Vec<&Bucket> =
                    other_group.buckets.iter().filter(|b| !b.disabled).collect();
                if active.is_empty() || active.iter().any(|b| b.remaining.is_none()) {
                    return None;
                }
                let min_val = active
                    .iter()
                    .filter_map(|b| b.remaining)
                    .min_by(f64::total_cmp)?;
                if (min_val * 100.0).round() as u8 <= 15 {
                    return None;
                }
                Some((min_val, idx, profile.label.as_str()))
            })
            .max_by(|a, b| a.0.total_cmp(&b.0));
        if let Some((min_val, other_idx, other_label)) = best {
            let pct = format_pct(min_val);
            let short_group = group.name.strip_suffix(" Models").unwrap_or(&group.name);
            let is_next = other_idx == (app.selected + 1) % total;
            let (wide_action, narrow_action) = if is_next && other_idx < 9 {
                let num = (other_idx + 1).to_string();
                (
                    format!("press Tab or {num} for {other_label} ({pct})"),
                    format!("press {num} for {other_label} ({pct})"),
                )
            } else if is_next {
                (
                    format!("press Tab for {other_label} ({pct})"),
                    format!("press Tab for {other_label} ({pct})"),
                )
            } else if other_idx < 9 {
                let num = (other_idx + 1).to_string();
                (
                    format!("press {num} for {other_label} ({pct})"),
                    format!("press {num} for {other_label} ({pct})"),
                )
            } else {
                (
                    format!("press a, select {other_label} ({pct})"),
                    format!("a: select {other_label} ({pct})"),
                )
            };
            let wide = format!(
                " ℹ  {} exhausted on {} · {wide_action} ",
                group.name, cur.label
            );
            let narrow = format!(" ℹ  {short_group} exhausted · {narrow_action} ");
            return Some((wide, narrow));
        }
    }
    None
}

fn items_fit(
    items: &[(usize, Option<usize>)],
    start: usize,
    max_rows: usize,
    use_sep: bool,
) -> usize {
    let mut rows = 0usize;
    let mut prev_group = None;
    let mut count = 0usize;
    for &(group_idx, _) in &items[start..] {
        if prev_group != Some(group_idx) {
            if prev_group.is_some() && use_sep {
                if rows + 2 > max_rows {
                    break;
                }
                rows += 1;
            }
            if rows + 1 > max_rows {
                break;
            }
            rows += 1;
            prev_group = Some(group_idx);
        }
        if rows + 1 > max_rows {
            break;
        }
        rows += 1;
        count += 1;
    }
    count
}

fn compute_max_scroll(items: &[(usize, Option<usize>)], max_rows: usize, use_sep: bool) -> usize {
    let total = items.len();
    if total == 0 || max_rows == 0 {
        return 0;
    }
    if items_fit(items, 0, max_rows, use_sep) == total {
        return 0;
    }
    let mut best = total - 1;
    for start in (0..total).rev() {
        if start + items_fit(items, start, max_rows, use_sep) == total {
            best = start;
        } else {
            break;
        }
    }
    best
}

pub(super) fn draw(
    frame: &mut Frame<'_>,
    app: &mut App,
    body: Rect,
    theme: &Theme,
    now: Timestamp,
    showed_updated: bool,
    showed_stale: bool,
) {
    let width = usize::from(body.width);
    let mut y = body.y;
    let mut body_bottom = body.bottom();
    let selected = app.selected;
    let tip = find_switch_tip(app);
    let Profile {
        status,
        previous,
        updated,
        scroll: profile_scroll,
        ..
    } = &mut app.profiles[selected];
    let problem = match status {
        ProfileStatus::Unavailable(msg) => Some(("Unavailable", *msg)),
        ProfileStatus::Error(msg) => Some(("Error", *msg)),
        _ => None,
    };

    if let Some((state, message)) = problem
        && y < body_bottom
    {
        let text = if previous.is_some() {
            if !showed_stale {
                match updated.as_deref().filter(|_| !showed_updated) {
                    Some(upd) => format!("stale · {state} · {upd} · {message} · r retry"),
                    None => format!("stale · {state} · {message} · r retry"),
                }
            } else {
                match updated.as_deref().filter(|_| !showed_updated) {
                    Some(upd) => format!("{state} · stale · {upd} · {message} · r retry"),
                    None => format!("{state} · stale · {message} · r retry"),
                }
            }
        } else {
            format!("{state}: {message} · r retry")
        };
        frame.render_widget(
            Line::styled(truncate(&text, width), theme.fg(theme.warning)),
            row_rect(body, y),
        );
        y += 1;
        if previous.is_some() && !showed_stale && width < 5 {
            return;
        }
    } else if previous.is_some() && (!showed_updated || !showed_stale) && y < body_bottom {
        let text = if !showed_stale {
            match updated {
                Some(upd) => format!("stale · Refreshing ({upd})"),
                None => "stale · Refreshing".into(),
            }
        } else {
            match updated {
                Some(upd) => format!("Refreshing · stale ({upd})"),
                None => "Refreshing · stale".into(),
            }
        };
        frame.render_widget(
            Line::styled(truncate(&text, width), theme.fg(theme.warning)),
            row_rect(body, y),
        );
        y += 1;
        if !showed_stale && width < 5 {
            return;
        }
    }

    if y >= body_bottom {
        return;
    }

    let groups = match previous.as_ref().unwrap_or(status) {
        ProfileStatus::Ready(groups) => groups,
        ProfileStatus::Loading => {
            frame.render_widget(
                Line::styled(truncate("Loading quota…", width), theme.fg(theme.meta)),
                row_rect(body, y),
            );
            return;
        }
        ProfileStatus::Empty => {
            frame.render_widget(
                Line::styled(
                    truncate("Empty · No quota groups · r retry", width),
                    theme.fg(theme.meta),
                ),
                row_rect(body, y),
            );
            if !showed_updated
                && let Some(updated) = updated
                && y + 1 < body_bottom
            {
                frame.render_widget(
                    Line::styled(
                        truncate(&format!("updated {updated}"), width),
                        theme.fg(theme.dim),
                    ),
                    row_rect(body, y + 1),
                );
            }
            return;
        }
        _ => return,
    };

    let render_tip = tip.filter(|_| body_bottom - y >= 2);
    if render_tip.is_some() {
        body_bottom -= 1;
    }

    let items: Vec<(usize, Option<usize>)> = groups
        .iter()
        .enumerate()
        .flat_map(|(gi, g)| {
            if g.buckets.is_empty() {
                vec![(gi, None)]
            } else {
                (0..g.buckets.len()).map(move |bi| (gi, Some(bi))).collect()
            }
        })
        .collect();

    let max_rows = usize::from(body_bottom - y);
    let use_sep = max_rows >= 6;
    let max_scroll = compute_max_scroll(&items, max_rows, use_sep);
    let scroll = (*profile_scroll).min(max_scroll);
    *profile_scroll = scroll;
    app.page = items_fit(&items, scroll, max_rows, use_sep).max(1);

    let layout = DetailLayout::new(width);
    let mut prev_group = None;
    for &(group_idx, bucket_idx) in &items[scroll..] {
        let group = &groups[group_idx];
        if prev_group != Some(group_idx) {
            if prev_group.is_some() && use_sep {
                if y + 2 > body_bottom {
                    break;
                }
                let rule = "─".repeat(width);
                frame.render_widget(Line::styled(rule, theme.fg(theme.rule)), row_rect(body, y));
                y += 1;
            }
            if y >= body_bottom {
                break;
            }
            frame.render_widget(group_header(group, width, theme), row_rect(body, y));
            y += 1;
            prev_group = Some(group_idx);
        }
        if y >= body_bottom {
            break;
        }
        let line = match bucket_idx {
            Some(bi) => bucket_row(&group.buckets[bi], &layout, theme, now),
            None => Line::styled("  No buckets", theme.fg(theme.dim)),
        };
        frame.render_widget(line, row_rect(body, y));
        y += 1;
    }

    if let Some((wide, narrow)) = render_tip {
        let text = if wide.width() <= width { wide } else { narrow };
        let style = if theme.plain {
            Style::default()
        } else {
            Style::default().fg(theme.warning).bg(theme.tip_bg)
        };
        let line = pad_line(
            Line::from(Span::styled(truncate(&text, width), style)),
            width,
            style,
        );
        frame.render_widget(line, row_rect(body, body_bottom));
    }
}
