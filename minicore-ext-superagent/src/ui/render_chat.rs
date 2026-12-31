//! User messages, independent replies, local composer and optional summary rail.
use super::*;
use crate::ui::executor::native_available;
impl Paint {
    pub(super) fn chat(&mut self, f: &mut Frame<'_>, a: &mut App, body: Rect, s: Styles) {
        let side = if a.wide_summary && body.width >= 100 && body.height >= 12 {
            34
        } else {
            0
        };
        let main = r(body.x, body.y, body.width - side, body.height);
        if side > 0 {
            let area = r(main.right() + 1, body.y, side - 1, body.height);
            self.summary(f, a, area, s);
            for y in body.y..body.bottom() {
                text(f, r(main.right(), y, 1, 1), y, "│", s.border());
            }
        }
        let edit_height = (composer::max_rows(body.height) as u16)
            .min(6)
            .min(body.height.saturating_sub(3));
        let ed = r(
            main.x,
            main.bottom().saturating_sub(edit_height),
            main.width,
            edit_height,
        );
        let bar_y = ed.y.saturating_sub(1).max(main.y);
        let hist = r(
            main.x,
            main.y,
            main.width.saturating_sub(1),
            bar_y.saturating_sub(main.y),
        );
        self.transcript = hist;
        let changed = self.cache_stamp != (a.chat_epoch, hist.width);
        self.timeline(a, s, hist.width);
        if changed {
            a.last_chat_rows.clone_from(&self.row_ids)
        }
        a.win_height = hist.height as usize;
        if let Some(id) = a.center_on.take()
            && let Some(i) = self.row_ids.iter().position(|v| v.0 == id)
        {
            a.anchor = self
                .row_ids
                .get(i.saturating_sub(a.win_height / 2))
                .cloned();
        }
        let n = self.lines.len();
        let mx = n.saturating_sub(a.win_height);
        let off = a
            .anchor
            .as_ref()
            .and_then(|anchor| {
                self.row_ids
                    .iter()
                    .position(|k| k == anchor)
                    .or_else(|| self.row_ids.iter().position(|k| k.0 == anchor.0))
            })
            .unwrap_or(mx)
            .min(mx);
        for (y, i) in (off..n).take(a.win_height).enumerate() {
            let yy = hist.y + y as u16;
            line(f, hist, yy, self.lines[i].clone());
            let key = &self.row_ids[i];
            if a.chat_focus && a.chat_pick == key.0 && key.1 == 0 {
                text(f, r(hist.x, yy, 1, 1), yy, "›", s.accent())
            }
            self.hits.push((
                r(hist.x, yy, hist.width, 1),
                Hit::A(Act::Event(key.0.clone())),
            ))
        }
        if n == 0 {
            let empty = if a.offline.is_some() {
                "Backend unavailable. Your draft stays here."
            } else if !a.chat_loaded {
                "Loading conversation…"
            } else {
                "Start a conversation. Your replies will appear here."
            };
            text(f, hist, hist.y, empty, s.dim())
        }
        if let Some(th) = scrollbar::thumb(hist.height as usize, n, off) {
            scrollbar::draw_scrollbar(
                f.buffer_mut(),
                hist.right(),
                hist.y,
                hist.height as usize,
                th,
                s,
            )
        }
        let mut x = main.x;
        if a.new_count > 0 || a.anchor.is_some() {
            self.btn(
                f,
                main,
                (&mut x, bar_y),
                &format!(" ↓ Latest ({}) ", a.new_count),
                s.accent(),
                Hit::A(Act::Latest),
            )
        }
        if let Some(reference) = &a.reference {
            self.btn(
                f,
                main,
                (&mut x, bar_y),
                &format!(" ↳ {}  [×] ", wrap::truncate(&reference.title, 25)),
                s.meta(),
                Hit::A(Act::Command("Clear reference".into())),
            )
        } else if a.chat_focus {
            self.btn(
                f,
                main,
                (&mut x, bar_y),
                " Reply ",
                s.accent(),
                Hit::A(Act::Reply),
            );
            self.btn(
                f,
                main,
                (&mut x, bar_y),
                " Actions ",
                s.meta(),
                Hit::A(Act::Actions),
            )
        }
        if !a.outbox.is_empty() {
            self.btn(
                f,
                main,
                (&mut x, bar_y),
                &format!(" Outbox {} ", a.outbox.len()),
                s.warning(),
                Hit::A(Act::Open(View::Outbox)),
            )
        }
        self.btn(
            f,
            main,
            (&mut x, bar_y),
            " Send ↵ ",
            s.accent(),
            Hit::A(Act::Submit),
        );
        if body.width >= 100 {
            self.btn(
                f,
                main,
                (&mut x, bar_y),
                if side > 0 {
                    " Hide rail "
                } else {
                    " Show rail "
                },
                s.dim(),
                Hit::A(Act::ToggleRail),
            )
        }
        let cur = composer::draw_with_placeholder(
            f.buffer_mut(),
            ed,
            &a.composer,
            s,
            "Message Super-agent…",
            a.chat_focus,
        );
        if !a.chat_focus
            && a.overlay.is_none()
            && let Some(p) = cur
        {
            f.set_cursor_position(p)
        }
        self.hits.push((ed, Hit::Edit(ed)));
    }
    fn timeline(&mut self, a: &App, s: Styles, width: u16) {
        if self.cache_stamp == (a.chat_epoch, width) {
            return;
        }
        self.cache_stamp = (a.chat_epoch, width);
        self.lines.clear();
        self.row_ids.clear();
        let w = width as usize;
        for v in a.events.values() {
            let id = field(v, "event_id");
            let text = if v["deleted"] == true || v["deleted"] == 1 {
                "[Deleted message]"
            } else {
                field(v, "text")
            };
            let user = field(v, "direction") == "user";
            let heading = format!(
                " {}  {}   {}",
                if user { "You" } else { "Super-agent" },
                clock(&v["received_at"]),
                if user { "Received" } else { field(v, "kind") }
            );
            let start = self.lines.len();
            self.lines.push(Line::styled(
                heading,
                if user { s.user_rail() } else { s.title() },
            ));
            if let Some(parent) = v["reply_to"].as_str() {
                let source = a.events.values().find(|v| v["event_id"] == parent);
                let desc = source.map(label).unwrap_or_else(|| parent.into());
                self.lines.push(Line::styled(
                    format!("  ↳ {}", wrap::truncate(&desc, w.saturating_sub(6))),
                    s.meta(),
                ))
            }
            if user {
                for row in
                    wrap::wrapped(&wrap::sanitize(text), w.saturating_sub(3).max(1), s.text())
                {
                    self.lines
                        .push(rails::rail_row(s.user_rail(), row.spans, w))
                }
            } else {
                self.lines.extend(markdown::render_reply(
                    &wrap::sanitize(text),
                    w.max(1),
                    &s,
                    s.text(),
                ))
            }
            self.lines.push(Line::default());
            self.row_ids
                .extend((0..self.lines.len() - start).map(|i| (id.into(), i)))
        }
    }
    fn executor_rail(
        &mut self,
        f: &mut Frame<'_>,
        a: &App,
        rect: Rect,
        mut y: u16,
        s: Styles,
    ) -> u16 {
        let mut x = rect.x;
        self.btn(
            f,
            rect,
            (&mut x, y),
            " ACTIVE EXECUTORS ›",
            s.heading(),
            Hit::A(Act::Open(View::Executors)),
        );
        y += 1;
        if let Some(v) = &a.executors {
            let entries = rows(v);
            if entries.is_empty() {
                text(
                    f,
                    rect,
                    y,
                    if online(a) {
                        " No observed active executors"
                    } else {
                        " Observation unavailable"
                    },
                    s.dim(),
                );
                y += 1;
            }
            for row in entries.iter().take(3) {
                if y >= rect.bottom() {
                    break;
                }
                let state = executor_state(a, row);
                let mut x = rect.x;
                self.btn(
                    f,
                    rect,
                    (&mut x, y),
                    &format!(
                        " › {}",
                        wrap::truncate(
                            &format!("{state} · {}", executor_label(row)),
                            rect.width.saturating_sub(3) as usize
                        )
                    ),
                    if state == "Unknown" {
                        s.warning()
                    } else {
                        s.text()
                    },
                    Hit::A(Act::Executor(row.clone())),
                );
                y += 1;
                if state == "Unknown" {
                    let seen = stamp(&row["last_seen_at"]).map_or_else(
                        || " Last seen unavailable".into(),
                        |t| format!(" Last seen {t}"),
                    );
                    text(f, rect, y, &seen, s.dim());
                    y += 1;
                } else if let Some(report) = row["latest_report_id"].as_str() {
                    let name = row["latest_report_summary"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("Open");
                    let mut x = rect.x;
                    self.btn(
                        f,
                        rect,
                        (&mut x, y),
                        &format!(
                            "   Report: {}",
                            wrap::truncate(name, rect.width.saturating_sub(12) as usize)
                        ),
                        s.meta(),
                        Hit::A(Act::Open(View::Note(
                            report.into(),
                            field(row, "scope").into(),
                        ))),
                    );
                    y += 1;
                } else if native_available(a, row) {
                    text(f, rect, y, "   Native session available", s.dim());
                    y += 1;
                }
            }
        } else {
            text(
                f,
                rect,
                y,
                if a.executors_loading {
                    " Loading…"
                } else {
                    " Unavailable"
                },
                s.dim(),
            );
            y += 1;
        }
        y.saturating_add(1)
    }
    pub(super) fn memory_summary(
        &mut self,
        f: &mut Frame<'_>,
        a: &App,
        rect: Rect,
        mut y: u16,
        s: Styles,
    ) -> u16 {
        let state = a
            .status
            .as_ref()
            .filter(|_| online(a))
            .and_then(|v| v["router"]["maintenance"]["state"].as_str());
        let counts = &a.p.detail["maintenance_summary"];
        let pending = counts["pending_count"]
            .as_u64()
            .map_or_else(|| "—".into(), |n| n.to_string());
        let review = counts["review_count"]
            .as_u64()
            .map_or_else(|| "—".into(), |n| n.to_string());
        let qualifier = if a.offline.is_some() || a.p.fault.is_some() {
            "Last recorded · "
        } else {
            ""
        };
        text(
            f,
            rect,
            y,
            &format!(
                " Maintenance: {} · {qualifier}Pending {pending} · Review {review}",
                state.unwrap_or("Unavailable")
            ),
            s.meta(),
        );
        y += 1;
        if let Some(change) = a.memory_last_change() {
            let target = ["heading_key", "doc_ref", "source_ref"]
                .iter()
                .map(|k| field(change, k))
                .find(|s| !s.is_empty())
                .unwrap_or("Unknown");
            let time = stamp(&change["changed_at"]).unwrap_or_else(|| "Time unavailable".into());
            let label = format!(
                " Last change: {} · {time} · {target}",
                field(change, "status")
            );
            let mut x = rect.x;
            self.btn(
                f,
                rect,
                (&mut x, y),
                &label,
                s.meta(),
                Hit::A(Act::Command("Last memory change".into())),
            );
            y += 1;
        }
        y
    }
    fn summary(&mut self, f: &mut Frame<'_>, a: &App, rect: Rect, s: Styles) {
        let mut y = rect.y;
        for (name, d, filter) in [
            ("NEEDS YOU", &a.attention, Filter::Attention),
            ("ACTIVE WORK", &a.active, Filter::Open),
        ] {
            let title = if let Some(n) = d.as_ref().and_then(|v| v["total"].as_u64()) {
                format!(" {name} · {n}")
            } else {
                format!(" {name}")
            };
            let mut x = rect.x;
            self.btn(
                f,
                rect,
                (&mut x, y),
                &title,
                s.heading(),
                Hit::A(Act::Work(filter)),
            );
            y += 1;
            if let Some(v) = d {
                let rr = rows(v);
                if rr.is_empty() {
                    text(
                        f,
                        rect,
                        y,
                        if filter == Filter::Attention {
                            " No action needed"
                        } else {
                            " No active tasks"
                        },
                        s.dim(),
                    );
                    y += 1
                } else {
                    for v in rr.iter().take(3) {
                        let mut x = rect.x;
                        let target = if field(v, "type") == "unknown"
                            && let Some(x) = v["execution_id"].as_str()
                        {
                            Act::Open(View::Inspect(x.into()))
                        } else if let Some(t) = v["task_id"].as_str() {
                            Act::Open(View::Detail(t.into()))
                        } else {
                            Act::Work(filter)
                        };
                        self.btn(
                            f,
                            rect,
                            (&mut x, y),
                            &format!(
                                " › {}",
                                wrap::truncate(&label(v), rect.width.saturating_sub(3) as usize)
                            ),
                            s.text(),
                            Hit::A(target),
                        );
                        y += 1
                    }
                }
            } else {
                text(f, rect, y, " Unavailable", s.dim());
                y += 1
            }
            y += 1;
            if filter == Filter::Attention {
                y = self.executor_rail(f, a, rect, y, s);
            }
        }
        let recent = a
            .events
            .values()
            .rev()
            .filter(|v| {
                field(v, "direction") == "reply"
                    && matches!(field(v, "kind"), "answer" | "result_card")
            })
            .take(2)
            .collect::<Vec<_>>();
        if !recent.is_empty() {
            text(f, rect, y, " RECENT RESULTS", s.heading());
            y += 1;
            for msg in recent {
                let mut x = rect.x;
                self.btn(
                    f,
                    rect,
                    (&mut x, y),
                    &format!(
                        " › {}",
                        wrap::truncate(field(msg, "text"), rect.width.saturating_sub(3) as usize)
                    ),
                    s.text(),
                    Hit::A(Act::Command(format!("locate:{}", field(msg, "event_id")))),
                );
                y += 1;
            }
            y += 1;
        }
        let mut x = rect.x;
        self.btn(
            f,
            rect,
            (&mut x, y),
            " Usage › ",
            s.meta(),
            Hit::A(Act::Command("Usage".into())),
        );
        y += 2;
        let mut x = rect.x;
        self.btn(
            f,
            rect,
            (&mut x, y),
            " Open Work → ",
            s.accent(),
            Hit::A(Act::Open(View::Work)),
        );
    }
}
