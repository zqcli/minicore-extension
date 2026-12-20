use super::super::{
    app::Profile,
    probe::{Bucket, Group, ProfileStatus},
};
use jiff::Timestamp;
use ratatui::{
    layout::Rect,
    style::{Color, Style},
    text::{Line, Span},
};
use unicode_width::UnicodeWidthStr;

#[derive(Clone, Copy, Debug)]
pub(in crate::quota) struct Theme {
    pub(in crate::quota) plain: bool,
    pub(super) text: Color,
    pub(super) dim: Color,
    pub(super) meta: Color,
    pub(super) faint: Color,
    pub(super) rule: Color,
    pub(super) accent: Color,
    pub(super) success: Color,
    pub(super) warning: Color,
    pub(super) failure: Color,
    pub(super) pill_bg: Color,
    pub(super) tip_bg: Color,
}

impl Theme {
    pub(in crate::quota) const fn dark() -> Self {
        Self {
            plain: false,
            text: Color::Rgb(217, 222, 237),
            dim: Color::Rgb(166, 173, 200),
            meta: Color::Rgb(131, 139, 167),
            faint: Color::Rgb(98, 104, 128),
            rule: Color::Rgb(88, 91, 112),
            accent: Color::Rgb(137, 180, 250),
            success: Color::Rgb(166, 227, 161),
            warning: Color::Rgb(249, 226, 175),
            failure: Color::Rgb(243, 139, 168),
            pill_bg: Color::Rgb(54, 62, 92),
            tip_bg: Color::Rgb(37, 40, 58),
        }
    }

    pub(in crate::quota) const fn plain() -> Self {
        Self {
            plain: true,
            text: Color::Reset,
            dim: Color::Reset,
            meta: Color::Reset,
            faint: Color::Reset,
            rule: Color::Reset,
            accent: Color::Reset,
            success: Color::Reset,
            warning: Color::Reset,
            failure: Color::Reset,
            pill_bg: Color::Reset,
            tip_bg: Color::Reset,
        }
    }

    pub(in crate::quota) fn detect() -> Self {
        if std::env::var_os("NO_COLOR").is_some() {
            Self::plain()
        } else {
            Self::dark()
        }
    }

    pub(super) fn fg(self, color: Color) -> Style {
        if self.plain {
            Style::default()
        } else {
            Style::default().fg(color)
        }
    }
}

pub(super) fn row_rect(area: Rect, y: u16) -> Rect {
    Rect::new(area.x, y, area.width, 1)
}

pub(in crate::quota) fn truncate(text: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    let span = Span::raw(text);
    let total: usize = span
        .styled_graphemes(Style::default())
        .map(|g| g.symbol.width())
        .sum();
    if total <= width {
        return span
            .styled_graphemes(Style::default())
            .map(|g| g.symbol)
            .collect();
    }
    let cap = width.saturating_sub(1);
    let mut used = 0;
    let mut output = String::new();
    for g in span.styled_graphemes(Style::default()) {
        let w = g.symbol.width();
        if used + w > cap {
            break;
        }
        output.push_str(g.symbol);
        used += w;
    }
    output.push('…');
    output
}

pub(in crate::quota) fn cell(text: &str, width: usize) -> String {
    let mut output = truncate(text, width);
    let used: usize = Span::raw(output.as_str())
        .styled_graphemes(Style::default())
        .map(|g| g.symbol.width())
        .sum();
    let pad = width.saturating_sub(used);
    if pad > 0 {
        output.push_str(&" ".repeat(pad));
    }
    output
}

pub(super) fn pad_line(mut line: Line<'static>, width: usize, style: Style) -> Line<'static> {
    let pad = width.saturating_sub(line.width());
    if pad > 0 {
        line.spans.push(Span::styled(" ".repeat(pad), style));
    }
    line
}

pub(super) fn format_pct(value: f64) -> String {
    if value > 0.0 && value < 0.01 {
        "<1%".into()
    } else if value > 0.99 && value < 1.0 {
        ">99%".into()
    } else {
        format!("{}%", (value * 100.0).round() as u8)
    }
}

pub(super) fn pct_color(value: f64, theme: &Theme) -> Color {
    let percent = (value * 100.0).round() as u8;
    match percent {
        0..=15 => theme.failure,
        16..=50 => theme.warning,
        _ => theme.success,
    }
}

pub(super) fn percentage_themed(fraction: Option<f64>, theme: &Theme) -> (String, Color) {
    let Some(value) = fraction else {
        return ("—".into(), theme.dim);
    };
    let percent = (value * 100.0).round() as u8;
    let label = format_pct(value);
    let color = pct_color(value, theme);
    if percent <= 15 {
        (format!("! {label}"), color)
    } else {
        (label, color)
    }
}

#[cfg(test)]
pub(in crate::quota) fn percentage(fraction: Option<f64>) -> (String, Color) {
    percentage_themed(fraction, &Theme::dark())
}

pub(super) fn is_weekly(bucket: &Bucket) -> bool {
    bucket.window.eq_ignore_ascii_case("weekly")
        || bucket.name.to_ascii_lowercase().contains("weekly")
}

pub(super) enum GroupHealth {
    Empty,
    Paused,
    Exhausted { weekly: bool },
    Critical,
    Low,
    Partial,
    Unknown,
    Available,
}

pub(super) fn group_health(group: &Group) -> GroupHealth {
    if group.buckets.is_empty() {
        return GroupHealth::Empty;
    }
    if group.buckets.iter().all(|b| b.disabled) {
        return GroupHealth::Paused;
    }
    let mut has_unknown = false;
    let mut min_known: Option<f64> = None;
    let mut exhausted_weekly: Option<bool> = None;
    for bucket in group.buckets.iter().filter(|b| !b.disabled) {
        if let Some(value) = bucket.remaining {
            if value <= 0.0 {
                let weekly = is_weekly(bucket);
                exhausted_weekly = Some(exhausted_weekly.unwrap_or(false) || weekly);
            }
            min_known = Some(min_known.map_or(value, |cur| cur.min(value)));
        } else {
            has_unknown = true;
        }
    }
    if let Some(weekly) = exhausted_weekly {
        return GroupHealth::Exhausted { weekly };
    }
    match min_known {
        Some(value) if (value * 100.0).round() as u8 <= 15 => GroupHealth::Critical,
        Some(value) if (value * 100.0).round() as u8 <= 50 => GroupHealth::Low,
        Some(_) if has_unknown => GroupHealth::Partial,
        Some(_) => GroupHealth::Available,
        None => GroupHealth::Unknown,
    }
}

pub(super) fn countdown(reset_at: Timestamp, now: Timestamp) -> Option<String> {
    let dur = reset_at.duration_since(now);
    if dur.is_negative() || dur.is_zero() {
        return None;
    }
    let secs = dur.as_secs();
    if secs < 60 {
        return Some("<1m".into());
    }
    let total_mins = secs / 60;
    let days = total_mins / (24 * 60);
    let hours = (total_mins / 60) % 24;
    let mins = total_mins % 60;
    Some(if days > 0 {
        if hours > 0 {
            format!("{days}d {hours}h")
        } else {
            format!("{days}d")
        }
    } else if hours > 0 {
        if mins > 0 {
            format!("{hours}h {mins}m")
        } else {
            format!("{hours}h")
        }
    } else {
        format!("{mins}m")
    })
}

pub(in crate::quota) fn format_reset(
    reset: Option<&str>,
    reset_at: Option<Timestamp>,
    now: Timestamp,
    remaining: Option<f64>,
    compact: bool,
) -> String {
    if let Some(at) = reset_at {
        return match countdown(at, now) {
            Some(rel) if compact => format!("in {rel}"),
            Some(rel) => match reset {
                Some(local) => format!("resets in {rel} ({local})"),
                None => format!("resets in {rel}"),
            },
            None if compact => "due".into(),
            None => match reset {
                Some(local) => format!("due ({local})"),
                None => "due".into(),
            },
        };
    }
    if let Some(local) = reset {
        return local.to_owned();
    }
    if remaining == Some(1.0) {
        return if compact {
            "full".into()
        } else {
            "full · no reset timer".into()
        };
    }
    "—".into()
}

pub(super) fn format_reset_fit(
    reset: Option<&str>,
    reset_at: Option<Timestamp>,
    now: Timestamp,
    remaining: Option<f64>,
    max_width: usize,
) -> String {
    let full = format_reset(reset, reset_at, now, remaining, false);
    if full.width() <= max_width {
        return full;
    }
    if reset_at.is_some()
        && let Some(medium) = full.strip_prefix("resets ")
        && medium.width() <= max_width
    {
        return medium.to_owned();
    }
    let compact = format_reset(reset, reset_at, now, remaining, true);
    if compact.width() <= max_width {
        return compact;
    }
    truncate(&compact, max_width)
}

pub(super) fn profile_health(
    profile: &Profile,
    theme: &Theme,
) -> (&'static str, Color, Option<String>) {
    if profile.previous.is_some() {
        return match profile.status {
            ProfileStatus::Unavailable(_) | ProfileStatus::Error(_) => {
                ("!", theme.failure, Some("stale".into()))
            }
            _ => ("◐", theme.warning, Some("stale".into())),
        };
    }
    match &profile.status {
        ProfileStatus::Loading => ("◐", theme.accent, None),
        ProfileStatus::Empty => ("○", theme.dim, None),
        ProfileStatus::Unavailable(_) | ProfileStatus::Error(_) => ("!", theme.failure, None),
        ProfileStatus::Ready(groups) => ready_health(groups, theme),
    }
}

fn ready_health(groups: &[Group], theme: &Theme) -> (&'static str, Color, Option<String>) {
    let mut has_unknown = false;
    let mut min_val: Option<f64> = None;
    for bucket in groups
        .iter()
        .flat_map(|g| g.buckets.iter())
        .filter(|b| !b.disabled)
    {
        match bucket.remaining {
            Some(value) => min_val = Some(min_val.map_or(value, |cur| cur.min(value))),
            None => has_unknown = true,
        }
    }
    if let Some(value) = min_val
        && (value * 100.0).round() as u8 <= 50
    {
        return ("●", pct_color(value, theme), Some(format_pct(value)));
    }
    if has_unknown {
        return ("◐", theme.dim, None);
    }
    match min_val {
        Some(value) => ("●", pct_color(value, theme), Some(format_pct(value))),
        None => ("○", theme.dim, None),
    }
}
