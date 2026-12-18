use super::{
    app::App,
    probe::{Bucket, ProfileStatus},
};
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

const MUTED: Color = Color::Rgb(140, 145, 160);
const BLUE: Color = Color::Rgb(137, 180, 250);
const YELLOW: Color = Color::Rgb(249, 226, 175);
const RED: Color = Color::Rgb(243, 139, 168);
const HINT: &str = "r refresh · Tab/←→ profile · ↑↓/PgUp/Dn scroll · F6 close";

fn cell(text: &str, width: usize) -> String {
    let mut used = 0;
    let mut output = String::new();
    let cap = width.saturating_sub(usize::from(text.width() > width));
    for c in text.chars() {
        let w = c.width().unwrap_or_default();
        if used + w > cap {
            if width > 0 {
                output.push('…');
                used += 1;
            }
            break;
        }
        output.push(c);
        used += w;
    }
    output.push_str(&" ".repeat(width.saturating_sub(used)));
    output
}

pub(super) fn percentage(fraction: Option<f64>) -> (String, Color) {
    let Some(value) = fraction else {
        return ("—".into(), MUTED);
    };
    let percent = (value * 100.0).round() as u8;
    let label = if value > 0.0 && value < 0.01 {
        "<1%".into()
    } else if value > 0.99 && value < 1.0 {
        ">99%".into()
    } else {
        format!("{percent}%")
    };
    match percent {
        0..=15 => (format!("! {label}"), RED),
        16..=35 => (label, YELLOW),
        _ => (label, BLUE),
    }
}

fn tabs(app: &App, width: usize, info: String) -> Line<'static> {
    let mut left = width.saturating_sub(info.width() + 1);
    let mut spans = Vec::new();
    let mut used = 0;
    let mut start = app.selected;
    for index in (0..=app.selected).rev() {
        let size = app.profiles[index].label.width() + (index + 1).to_string().len() + 6;
        if used + size > left {
            break;
        }
        used += size;
        start = index;
    }
    for (index, profile) in app.profiles.iter().enumerate().skip(start) {
        let selected = index == app.selected;
        let prefix = format!("[{}] ", index + 1);
        let mut label = format!("{prefix}{}", profile.label);
        if label.width() + 1 > left && !selected {
            break;
        }
        if selected {
            label = cell(&label, label.width().min(left.saturating_sub(1)));
            label.push('*');
        }
        let gap = left.saturating_sub(label.width()).min(2);
        left = left.saturating_sub(label.width() + gap);
        label.push_str(&" ".repeat(gap));
        let style = if selected {
            Style::default().fg(BLUE).add_modifier(Modifier::BOLD)
        } else {
            Style::default()
        };
        spans.push(Span::styled(label, style));
    }
    spans.push(Span::raw(" ".repeat(left + 1)));
    spans.push(Span::styled(info, MUTED));
    Line::from(spans)
}

struct Columns {
    group: usize,
    bucket: usize,
    remaining: usize,
    bar: usize,
    fold: bool,
}
impl Columns {
    fn new(width: usize) -> Self {
        let fold = width < 70;
        let bar = if width >= 82 { (width - 72).min(24) } else { 0 };
        let remaining = (bar + 7).max(9);
        let text = width.saturating_sub(remaining + 6 + if fold { 0 } else { 17 });
        let group = (text * 2 / 5).min(24);
        Self {
            group,
            bucket: text - group,
            remaining,
            bar,
            fold,
        }
    }
    fn line(
        &self,
        group: &str,
        bucket: &str,
        remaining: &str,
        reset: &str,
        color: Color,
    ) -> Line<'static> {
        let mut spans = vec![
            Span::raw(cell(group, self.group)),
            Span::styled(" │ ", MUTED),
            Span::raw(cell(bucket, self.bucket)),
            Span::styled(" │ ", MUTED),
            Span::styled(cell(remaining, self.remaining), color),
        ];
        if !self.fold {
            spans.push(Span::styled(format!(" │ {reset}"), MUTED));
        }
        Line::from(spans)
    }
    fn row(&self, group: &str, bucket: &Bucket) -> Line<'static> {
        let (mut label, color) = percentage(bucket.remaining);
        if self.bar > 0
            && let Some(value) = bucket.remaining
        {
            let filled = (value * self.bar as f64).round() as usize;
            label = format!(
                "{label:<6} {}{}",
                "█".repeat(filled),
                "░".repeat(self.bar - filled)
            );
        }
        let name = bucket
            .name
            .strip_suffix(" Remaining")
            .unwrap_or(&bucket.name);
        let title = if bucket.window.is_empty() || name == bucket.window {
            name.to_owned()
        } else {
            format!("{name} / {}", bucket.window)
        };
        self.line(
            group,
            &title,
            &label,
            bucket.reset.as_deref().unwrap_or("—"),
            color,
        )
    }
}

pub fn draw(frame: &mut Frame<'_>, app: &mut App) {
    let area = frame.area();
    if area.is_empty() {
        return;
    }
    let width = usize::from(area.width);
    let profile = &app.profiles[app.selected];
    let (state, problem) = match &profile.status {
        ProfileStatus::Loading => ("Loading", None),
        ProfileStatus::Ready(_) => ("Ready", None),
        ProfileStatus::Empty => ("Empty", None),
        ProfileStatus::Unavailable(message) => ("Unavailable", Some(*message)),
        ProfileStatus::Error(message) => ("Error", Some(*message)),
    };
    let stale = if profile.previous.is_some() {
        " · stale"
    } else {
        ""
    };
    let updated = profile.updated.as_deref().unwrap_or("—");
    let mut info = format!("local config · {state}{stale} · updated {updated}");
    if info.width() + 12 > width {
        info = format!("{state}{stale} · updated {updated}");
    }
    if info.width() + 12 > width {
        info = format!("{state}{stale}");
    }
    let mut y = area.y;
    let row = |y| Rect::new(area.x, y, area.width, 1);
    frame.render_widget(tabs(app, width, info), row(y));
    if area.height < 2 {
        return;
    }
    let bottom = area.bottom() - 1;
    frame.render_widget(Line::styled(HINT, MUTED), row(bottom));
    y += 1;
    if let Some(notice) = app.notice
        && y < bottom
    {
        frame.render_widget(Line::styled(notice, YELLOW), row(y));
        y += 1;
    }
    if let Some(message) = problem
        && y < bottom
    {
        frame.render_widget(
            Line::styled(format!("{state}: {message} · r retry"), YELLOW),
            row(y),
        );
        y += 1;
    }
    if y >= bottom {
        return;
    }
    let profile = &mut app.profiles[app.selected];
    let groups = match profile.previous.as_ref().unwrap_or(&profile.status) {
        ProfileStatus::Ready(groups) => groups,
        ProfileStatus::Loading => {
            frame.render_widget(Line::styled("Loading quota…", MUTED), row(y));
            return;
        }
        ProfileStatus::Empty => {
            frame.render_widget(
                Line::styled("Empty · No quota groups · r retry", MUTED),
                row(y),
            );
            return;
        }
        _ => return,
    };
    let cols = Columns::new(width);
    frame.render_widget(
        cols.line(
            "Group",
            "Bucket / Window",
            "Remaining",
            "Resets (local)",
            MUTED,
        )
        .style(Style::default().fg(MUTED)),
        row(y),
    );
    y += 1;
    let height = if cols.fold { 2 } else { 1 };
    app.page = (usize::from(bottom - y) / height).max(1);
    let count: usize = groups.iter().map(|g| g.buckets.len().max(1)).sum();
    profile.scroll = profile.scroll.min(count.saturating_sub(app.page));
    let mut skip = profile.scroll;
    let mut first = true;
    for group in groups {
        for index in 0..group.buckets.len().max(1) {
            if skip > 0 {
                skip -= 1;
                continue;
            }
            if y >= bottom {
                return;
            }
            let name = if index == 0 || first {
                group.name.as_str()
            } else {
                ""
            };
            first = false;
            let bucket = group.buckets.get(index);
            let line = match bucket {
                Some(b) => cols.row(name, b),
                None => cols.line(name, "No buckets", "—", "—", MUTED),
            };
            frame.render_widget(line, row(y));
            y += 1;
            if cols.fold && y < bottom {
                let reset = bucket.and_then(|b| b.reset.as_deref()).unwrap_or("—");
                frame.render_widget(
                    Line::styled(format!("  Resets (local)  {reset}"), MUTED),
                    row(y),
                );
                y += 1;
            }
        }
    }
}
