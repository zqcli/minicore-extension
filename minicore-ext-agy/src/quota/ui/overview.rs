use super::theme::{
    GroupHealth, Theme, cell, countdown, format_pct, group_health, pad_line, pct_color,
    profile_health, row_rect, truncate,
};
use crate::quota::{
    app::App,
    probe::{Group, ProfileStatus},
};
use jiff::Timestamp;
use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
};
use unicode_width::UnicodeWidthStr;

fn group_summary_spans(
    groups: &[Group],
    max_width: usize,
    base: Style,
    theme: &Theme,
    now: Timestamp,
) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let mut used = 0usize;
    for (idx, group) in groups.iter().enumerate() {
        let sep = if idx == 0 { "" } else { " · " };
        let sep_w = sep.width();
        let short = group.name.strip_suffix(" Models").unwrap_or(&group.name);
        let (text, color) = match group_health(group) {
            GroupHealth::Empty | GroupHealth::Unknown => (format!("{short} —"), theme.dim),
            GroupHealth::Paused => (format!("{short} paused"), theme.faint),
            GroupHealth::Partial => (format!("{short} partial"), theme.dim),
            GroupHealth::Exhausted { .. }
            | GroupHealth::Critical
            | GroupHealth::Low
            | GroupHealth::Available => {
                let has_unknown = group
                    .buckets
                    .iter()
                    .any(|b| !b.disabled && b.remaining.is_none());
                let tightest = group
                    .buckets
                    .iter()
                    .filter(|b| !b.disabled)
                    .filter_map(|b| b.remaining.map(|v| (v, b.reset_at)))
                    .min_by(|a, b| {
                        a.0.total_cmp(&b.0)
                            .then_with(|| b.1.is_some().cmp(&a.1.is_some()))
                            .then_with(|| a.1.cmp(&b.1))
                    });
                match tightest {
                    Some((value, reset_at)) => {
                        let pct = format_pct(value);
                        let suffix = if value <= 0.50
                            && let Some(at) = reset_at
                        {
                            match countdown(at, now) {
                                Some(rel) => format!(" ({rel})"),
                                None => " (due)".into(),
                            }
                        } else {
                            String::new()
                        };
                        let mark = if has_unknown { " ?" } else { "" };
                        (
                            format!("{short} {pct}{suffix}{mark}"),
                            pct_color(value, theme),
                        )
                    }
                    None => (format!("{short} —"), theme.dim),
                }
            }
        };
        let avail = max_width.saturating_sub(used);
        if avail <= sep_w {
            break;
        }
        if sep_w > 0 {
            spans.push(Span::styled(
                sep,
                if theme.plain {
                    base
                } else {
                    base.fg(theme.faint)
                },
            ));
            used += sep_w;
        }
        let seg = truncate(&text, max_width.saturating_sub(used));
        used += seg.width();
        spans.push(Span::styled(
            seg,
            if theme.plain { base } else { base.fg(color) },
        ));
        if used >= max_width {
            break;
        }
    }
    spans
}

pub(super) fn draw(
    frame: &mut Frame<'_>,
    app: &mut App,
    body: Rect,
    theme: &Theme,
    now: Timestamp,
) {
    let width = usize::from(body.width);
    let cap = usize::from(body.height);
    if cap == 0 || width == 0 {
        return;
    }
    let total = app.profiles.len();
    app.page = cap.max(1);
    let start = if total <= cap {
        0
    } else {
        app.selected.saturating_sub(cap / 2).min(total - cap)
    };
    let end = (start + cap).min(total);
    let label_col = app
        .profiles
        .iter()
        .map(|p| p.label.width())
        .max()
        .unwrap_or(6)
        .min((width / 3).clamp(6, 18));

    for (y, (idx, profile)) in (body.y..).zip(app.profiles.iter().enumerate().take(end).skip(start))
    {
        let selected = idx == app.selected;
        let rect = row_rect(body, y);
        app.overview_hits.push((rect, idx));

        let base = if selected && theme.plain {
            Style::default().add_modifier(Modifier::REVERSED | Modifier::BOLD)
        } else if selected {
            Style::default().bg(theme.pill_bg)
        } else {
            Style::default()
        };
        let (dot, dot_color, _) = profile_health(profile, theme);
        let pointer = if selected { "› " } else { "  " };
        let pointer_style = if theme.plain {
            base
        } else if selected {
            base.fg(theme.accent).add_modifier(Modifier::BOLD)
        } else {
            base.fg(theme.dim)
        };
        let dot_style = if theme.plain {
            base
        } else {
            base.fg(dot_color)
        };
        let name_style = if theme.plain {
            base
        } else if selected {
            base.fg(theme.text).add_modifier(Modifier::BOLD)
        } else {
            base.fg(theme.dim)
        };

        let mut spans = vec![
            Span::styled(pointer, pointer_style),
            Span::styled(format!("{dot} "), dot_style),
            Span::styled(cell(&profile.label, label_col), name_style),
        ];
        let used: usize = spans.iter().map(Span::width).sum();
        let avail = width.saturating_sub(used + 2);
        if avail > 0 {
            spans.push(Span::styled("  ", base));
            let tag_style = if theme.plain {
                base
            } else {
                base.fg(theme.warning)
            };
            match (&profile.status, profile.previous.as_ref()) {
                (ProfileStatus::Unavailable(msg), Some(prev))
                | (ProfileStatus::Error(msg), Some(prev)) => {
                    let kind = if matches!(profile.status, ProfileStatus::Unavailable(_)) {
                        "unavail"
                    } else {
                        "err"
                    };
                    let ctx = StaleCtx {
                        base,
                        tag: tag_style,
                        theme,
                        now,
                    };
                    render_stale_row(&mut spans, kind, Some(*msg), prev, avail, &ctx);
                }
                (ProfileStatus::Loading, Some(prev)) => {
                    let ctx = StaleCtx {
                        base,
                        tag: tag_style,
                        theme,
                        now,
                    };
                    render_stale_row(&mut spans, "loading", None, prev, avail, &ctx);
                }
                _ => match &profile.status {
                    ProfileStatus::Ready(groups) => {
                        spans.extend(group_summary_spans(groups, avail, base, theme, now));
                    }
                    ProfileStatus::Loading => {
                        let s = if theme.plain {
                            base
                        } else {
                            base.fg(theme.meta)
                        };
                        spans.push(Span::styled(truncate("Loading…", avail), s));
                    }
                    ProfileStatus::Empty => {
                        let s = if theme.plain {
                            base
                        } else {
                            base.fg(theme.dim)
                        };
                        spans.push(Span::styled(truncate("Empty · No quota groups", avail), s));
                    }
                    ProfileStatus::Unavailable(msg) => {
                        let s = if theme.plain {
                            base
                        } else {
                            base.fg(theme.failure)
                        };
                        spans.push(Span::styled(
                            truncate(&format!("Unavailable · {msg}"), avail),
                            s,
                        ));
                    }
                    ProfileStatus::Error(msg) => {
                        let s = if theme.plain {
                            base
                        } else {
                            base.fg(theme.failure)
                        };
                        spans.push(Span::styled(truncate(&format!("Error · {msg}"), avail), s));
                    }
                },
            }
        }
        frame.render_widget(pad_line(Line::from(spans), width, base), rect);
    }
}

struct StaleCtx<'a> {
    base: Style,
    tag: Style,
    theme: &'a Theme,
    now: Timestamp,
}

fn render_stale_row(
    spans: &mut Vec<Span<'static>>,
    kind: &str,
    msg: Option<&str>,
    prev: &ProfileStatus,
    avail: usize,
    ctx: &StaleCtx<'_>,
) {
    let prefix = format!("{kind}/stale · ");
    let prefix_w = prefix.width();
    let fallback = format!("{kind}/stale");
    match prev {
        ProfileStatus::Ready(groups) => {
            if avail >= prefix_w + 4 {
                spans.push(Span::styled(prefix, ctx.tag));
                let rem = avail.saturating_sub(prefix_w);
                spans.extend(group_summary_spans(
                    groups, rem, ctx.base, ctx.theme, ctx.now,
                ));
            } else if avail >= fallback.width() {
                let full = match msg {
                    Some(m) if avail >= fallback.width() + 4 => format!("{fallback} · {m}"),
                    _ => fallback,
                };
                spans.push(Span::styled(truncate(&full, avail), ctx.tag));
            } else {
                spans.push(Span::styled(truncate("stale", avail), ctx.tag));
            }
        }
        ProfileStatus::Empty => {
            let text = match msg {
                Some(m) => {
                    let full = format!("{fallback} · empty · {m}");
                    let mid = format!("{fallback} · empty");
                    if full.width() <= avail {
                        full
                    } else if mid.width() <= avail {
                        mid
                    } else if fallback.width() <= avail {
                        fallback
                    } else {
                        "stale".into()
                    }
                }
                None => {
                    let mid = format!("{fallback} · empty");
                    if mid.width() <= avail {
                        mid
                    } else if fallback.width() <= avail {
                        fallback
                    } else {
                        "stale".into()
                    }
                }
            };
            spans.push(Span::styled(truncate(&text, avail), ctx.tag));
        }
        _ => {
            let text = if avail < fallback.width() {
                "stale".to_owned()
            } else if let Some(m) = msg
                && avail >= fallback.width() + 4
            {
                format!("{fallback} · {m}")
            } else {
                fallback
            };
            spans.push(Span::styled(truncate(&text, avail), ctx.tag));
        }
    }
}
