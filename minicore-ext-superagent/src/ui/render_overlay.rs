//! Shared panel overlays, keeping confirmation and editing surfaces consistent.
use super::*;
use ratatui::{
    layout::Position,
    widgets::{Block, Borders, Clear},
};

impl Paint {
    pub(super) fn overlay(&mut self, f: &mut Frame<'_>, outer: Rect, o: &Overlay, s: Styles) {
        self.hits.clear();
        let w = outer.width.saturating_sub(2).clamp(1, 76);
        let h = outer.height.saturating_sub(2).clamp(1, 18);
        let area = r(
            outer.x + (outer.width.saturating_sub(w)) / 2,
            outer.y + (outer.height.saturating_sub(h)) / 2,
            w.min(outer.width),
            h.min(outer.height),
        );
        f.render_widget(Clear, area);
        let (title, body) = match o {
            Overlay::Filter(t) => ("Filter / Search", t.clone()),
            Overlay::Edit(t, _, v) => (t.as_str(), v.clone()),
            Overlay::Confirm(t, _) => ("Confirm this action", t.clone()),
            Overlay::Menu(..) => ("Actions", String::new()),
            Overlay::Info(t, b) => (t.as_str(), b.clone()),
        };
        let block = Block::default()
            .borders(Borders::ALL)
            .title(format!(" {title} "))
            .border_style(s.border());
        let inside = block.inner(area);
        f.render_widget(block, area);
        if inside.is_empty() {
            return;
        }
        let y = inside.y;
        if let Overlay::Menu(opts, selected) = o {
            let visible = inside.height.saturating_sub(1) as usize;
            let start = (selected + 1).saturating_sub(visible);
            for (i, n) in opts.iter().enumerate().skip(start).take(visible) {
                let yy = y + (i - start) as u16;
                text(
                    f,
                    inside,
                    yy,
                    &format!("{} {}", if i == *selected { "›" } else { " " }, n.title()),
                    if i == *selected {
                        s.selection()
                    } else {
                        s.text()
                    },
                );
                self.hits
                    .push((r(inside.x, yy, inside.width, 1), Hit::Menu(i)))
            }
        } else {
            let lines = wrap::wrapped(
                &wrap::sanitize(&body),
                inside.width.max(1) as usize,
                s.text(),
            );
            let visible = inside.height.saturating_sub(1) as usize;
            let start = if matches!(o, Overlay::Filter(_) | Overlay::Edit(..)) {
                lines.len().saturating_sub(visible)
            } else {
                0
            };
            for (i, l) in lines.iter().skip(start).take(visible).enumerate() {
                line(f, inside, y + i as u16, l.clone())
            }
            if matches!(o, Overlay::Filter(_) | Overlay::Edit(..)) {
                let row = lines
                    .len()
                    .saturating_sub(1 + start)
                    .min(visible.saturating_sub(1));
                let col = lines
                    .last()
                    .map_or(0, |l| l.width())
                    .min(inside.width.saturating_sub(1) as usize);
                f.set_cursor_position(Position::new(inside.x + col as u16, y + row as u16));
            }
        }
        let mut x = inside.x;
        let footer = inside.bottom() - 1;
        self.btn(
            f,
            inside,
            (&mut x, footer),
            " Esc Back ",
            s.dim(),
            Hit::Cancel,
        );
        self.btn(
            f,
            inside,
            (&mut x, footer),
            if matches!(o, Overlay::Confirm(..)) {
                " Confirm ↵ "
            } else {
                " Enter "
            },
            s.accent(),
            Hit::Accept,
        );
    }
}
