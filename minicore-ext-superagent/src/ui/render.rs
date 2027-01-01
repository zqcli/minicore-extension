//! Pure screen projection. Reuse the same MiniCore primitives as the native editor and transcript.
use super::{
    executor::{executor_detail, executor_label, executor_state, online, stamp},
    input::{Act, display_record},
    knowledge::proposal_text,
    model::*,
};
use minicore_ui_kit::{chrome, composer, markdown, rails, scrollbar, theme::Styles, wrap};
use ratatui::{Frame, layout::Rect, style::Style, text::Line};
use serde_json::Value;

const HELP: &str = "One conversation with Super-agent. Inspecting a worker never changes where you send.\n\nF2  Switch Chat / Work\nCtrl+K  Search sources\nCtrl+E  Active Executors\nTab  Chat editor / transcript\nEnter  Send message / open selected item\nCtrl+J  New line · paste preserves line breaks\nPage Up / Down  Scroll; End jumps to latest\nCtrl+O  Trace this message or task\na / Enter  Selected message actions\na  Selected task or memory actions\n/  Filter the current list; submit empty to clear\n   Work syntax: project:id status:todo scope:owner tag:windows tag:ui\n1–4  Needs you / Open / Automations / All\nTab  Automations: Schedules / Triggers\n[ / ]  Previous / next list page\nm  Open Memory   F8  Pending drafts\nEsc  Back   Ctrl+Q  Close panel   F6  Native MiniCore\n\nComposer: /chat /work /executors /search /memory /outbox /help.\nObserved execution is read-only. Native approvals and /usage remain in MiniCore.";
#[derive(Clone)]
pub(super) enum Hit {
    A(Act),
    Edit(Rect),
    Menu(usize),
    Accept,
    Cancel,
}
#[derive(Default)]
pub(super) struct Paint {
    pub hits: Vec<(Rect, Hit)>,
    pub transcript: Rect,
    pub(super) cache_stamp: (u64, u16),
    pub(super) lines: Vec<Line<'static>>,
    pub(super) row_ids: Vec<(String, usize)>,
}
pub(super) fn r(x: u16, y: u16, w: u16, h: u16) -> Rect {
    Rect::new(x, y, w, h)
}
pub(super) fn line(f: &mut Frame<'_>, a: Rect, y: u16, l: Line<'_>) {
    if y < a.bottom() && a.width > 0 {
        f.buffer_mut().set_line(a.x, y, &l, a.width);
    }
}
pub(super) fn text(f: &mut Frame<'_>, a: Rect, y: u16, s: &str, style: Style) {
    line(f, a, y, Line::styled(wrap::sanitize(s).into_owned(), style))
}
fn shade(v: &Value, s: Styles) -> Style {
    match field(v, "status") {
        "done" | "completed" => s.success(),
        "failed" | "unknown" => s.failure(),
        "review" | "blocked" => s.warning(),
        _ => s.accent(),
    }
}
pub(super) fn clock(v: &Value) -> String {
    v.as_i64()
        .and_then(|n| jiff::Timestamp::from_millisecond(n).ok())
        .map(|t| {
            t.to_zoned(jiff::tz::TimeZone::system())
                .strftime("%H:%M")
                .to_string()
        })
        .unwrap_or_default()
}
fn tag_text(v: &Value) -> String {
    v["tags"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|tag| format!("#{tag}"))
        .collect::<Vec<_>>()
        .join(" ")
}
fn detail_text(v: &Value, k: &str) -> String {
    match &v[k] {
        Value::Array(a) => a
            .iter()
            .map(|x| match x {
                Value::Object(_) => label(x),
                _ => strval(x),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Object(_) => display_record(&v[k]),
        x => strval(x),
    }
}
impl Paint {
    pub(super) fn btn(
        &mut self,
        f: &mut Frame<'_>,
        a: Rect,
        (x, y): (&mut u16, u16),
        s: &str,
        st: Style,
        h: Hit,
    ) {
        if *x >= a.right() || y >= a.bottom() {
            return;
        }
        let w = (wrap::width(s).min(u16::MAX as usize) as u16).min(a.right() - *x);
        if w > 0 {
            let rect = r(*x, y, w, 1);
            text(f, rect, y, s, st);
            self.hits.push((rect, h));
            *x += w;
        }
    }
    pub fn draw(&mut self, f: &mut Frame<'_>, app: &mut App, s: Styles) {
        self.hits.clear();
        let full = f.area();
        if full.is_empty() {
            return;
        }
        let mut x = full.x;
        let y = full.y;
        self.btn(
            f,
            full,
            (&mut x, y),
            " Super-agent  ",
            s.title(),
            Hit::A(Act::Open(View::Chat)),
        );
        for (name, act, on) in [
            ("Chat", Act::Open(View::Chat), app.p.view == View::Chat),
            ("Work", Act::Switch, app.p.view == View::Work),
            (
                "Executors",
                Act::Open(View::Executors),
                app.p.view == View::Executors,
            ),
            ("Search", Act::Search, app.p.view == View::Search),
            (
                "Memory",
                Act::Open(View::Memory),
                app.p.view == View::Memory,
            ),
        ] {
            let lbl = if on {
                format!("[{name}] ")
            } else {
                format!(" {name}  ")
            };
            let act = if name == "Work" {
                Act::Open(View::Work)
            } else {
                act
            };
            self.btn(
                f,
                full,
                (&mut x, y),
                &lbl,
                if on { s.accent() } else { s.dim() },
                Hit::A(act),
            )
        }
        if full.width > 75 {
            let host = if app.offline.is_some() {
                "Backend offline"
            } else if app.status.is_none() {
                "Connecting…"
            } else if app.status.as_ref().is_some_and(|v| v["host_ready"] == true) {
                if app
                    .status
                    .as_ref()
                    .is_some_and(|v| v["observation_ready"] == false)
                {
                    "Host ready · view stale"
                } else {
                    "Host ready"
                }
            } else {
                "Host not ready"
            };
            let w = wrap::width(host) as u16;
            let rr = r(full.right().saturating_sub(w + 1), y, w, 1);
            text(f, rr, y, host, s.meta());
        }
        if full.height < 3 {
            return;
        }
        let bottom = full.bottom() - 1;
        let top = full.y + 2;
        chrome::draw_rule(f.buffer_mut(), full.x, full.y + 1, full.width, false, s);
        let body = r(full.x, top, full.width, bottom.saturating_sub(top));
        match app.p.view {
            View::Chat => self.chat(f, app, body, s),
            _ => self.page(f, app, body, s),
        }
        let footer = if let Some(err) = &app.offline {
            format!("Offline · {err}")
        } else if !app.notices.is_empty() {
            app.notices.clone()
        } else if app.p.view == View::Chat {
            "Enter Send · Tab History · F2 Work · Ctrl+E Executors · F6 MiniCore".into()
        } else if app.p.view == View::Executors {
            "Enter Details · [ ] Pages · Esc Back · F6 MiniCore".into()
        } else {
            "Enter Open · a Actions · / Filter · [ ] Pages · Esc Back · F6 MiniCore".into()
        };
        text(
            f,
            full,
            bottom,
            &footer,
            if app.offline.is_some() {
                s.warning()
            } else {
                s.dim()
            },
        );
        if let Some(ov) = &app.overlay {
            self.overlay(f, full, ov, s)
        }
    }
    fn page(&mut self, f: &mut Frame<'_>, a: &mut App, rect: Rect, s: Styles) {
        if rect.height == 0 {
            return;
        }
        let title = match &a.p.view {
            View::Work => "Work",
            View::Executors => "Active Executors",
            View::Projects => "Projects",
            View::Candidates => "Knowledge candidates",
            View::Candidate(_) => "Review proposal",
            View::Guards => "Memory controls · removed / corrected",
            View::Reports(_) => "Report history",
            View::Search => "Search",
            View::Detail(_) => "Task details",
            View::Trace(..) => "Trace",
            View::Inspect(_) => "Execution · read-only",
            View::Memory => "Memory",
            View::Note(..) => "Knowledge source",
            View::Outbox => "Unconfirmed drafts",
            View::Help => "Workspace guide",
            View::Chat => return,
        };
        let mut x = rect.x;
        self.btn(
            f,
            rect,
            (&mut x, rect.y),
            " ‹ ",
            s.accent(),
            Hit::A(Act::Back),
        );
        self.btn(
            f,
            rect,
            (&mut x, rect.y),
            &format!(" {title}   "),
            s.title(),
            Hit::A(Act::Back),
        );
        self.btn(
            f,
            rect,
            (&mut x, rect.y),
            " Actions ",
            s.meta(),
            Hit::A(Act::Actions),
        );
        if a.p.view == View::Work || a.p.view == View::Memory || a.p.view == View::Search {
            self.btn(
                f,
                rect,
                (&mut x, rect.y),
                " / Filter ",
                s.accent(),
                Hit::A(Act::Filter),
            )
        }
        let mut y = rect.y + 1;
        if a.p.view == View::Work {
            let mut x = rect.x;
            for (i, t) in [
                Filter::Attention,
                Filter::Open,
                Filter::Scheduled,
                Filter::All,
            ]
            .into_iter()
            .enumerate()
            {
                self.btn(
                    f,
                    rect,
                    (&mut x, y),
                    &format!(" {} {} ", i + 1, t.title()),
                    if a.p.filter == t || (t == Filter::Scheduled && a.p.filter == Filter::Triggers)
                    {
                        s.selection()
                    } else {
                        s.dim()
                    },
                    Hit::A(Act::Work(t)),
                )
            }
            y += 1;
            if a.p.filter.automation() {
                let mut x = rect.x;
                for (tab, name) in [
                    (Filter::Scheduled, " Schedules "),
                    (Filter::Triggers, " Triggers "),
                ] {
                    self.btn(
                        f,
                        rect,
                        (&mut x, y),
                        name,
                        if tab == a.p.filter {
                            s.selection()
                        } else {
                            s.dim()
                        },
                        Hit::A(Act::Work(tab)),
                    );
                }
                text(
                    f,
                    r(x, y, rect.right().saturating_sub(x), 1),
                    y,
                    "Tab switch",
                    s.dim(),
                );
                y += 1;
            }
        }
        if !a.p.query.is_empty() {
            text(
                f,
                rect,
                y,
                &format!(" Filter: {}  (/ to change)", a.p.query),
                s.meta(),
            );
            y += 1
        }
        if a.p.view == View::Memory {
            y = self.memory_summary(f, a, rect, y, s);
        }
        let last = rect.bottom().saturating_sub(1);
        if y >= last {
            return;
        }
        let body = r(rect.x, y, rect.width, last - y);
        if let Some(e) = &a.p.fault {
            text(f, body, y, &format!("Unavailable · {e}"), s.failure());
            return;
        }
        if a.p.loading && a.p.rows.is_empty() && a.p.detail.is_null() {
            text(f, body, y, " Loading…", s.dim());
            return;
        }
        match &a.p.view {
            View::Help => self.paragraph(f, body, HELP, &mut a.p.top, s),
            View::Detail(_) => {
                let v = &a.p.detail;
                let mut parts = vec![
                    label(v),
                    format!(
                        "{}   rev {}   {}",
                        field(v, "status"),
                        strval(&v["revision"]),
                        field(v, "project_id")
                    ),
                ];
                let tags = tag_text(v);
                if !tags.is_empty() {
                    parts.push(format!("Tags · {tags}"));
                }
                let executor = &v["executor"];
                if executor["kind"] == "command" {
                    parts.push(format!(
                        "Command · {} @ {}",
                        field(executor, "command_id"),
                        field(executor, "approved_version")
                    ));
                } else if executor["kind"] == "agent" {
                    parts.push(format!(
                        "Agent · {} {}",
                        field(executor, "profile_id"),
                        field(executor, "model")
                    ));
                }
                for (k, n) in [
                    ("goal", "GOAL"),
                    ("constraints", "CONSTRAINTS"),
                    ("acceptance", "ACCEPTANCE"),
                    ("latest_report", "LATEST REPORT"),
                    ("execution", "EXECUTION · LAST RECORDED"),
                    ("needs_you", "NEEDS YOU"),
                    ("related", "RELATED INPUTS"),
                ] {
                    let b = detail_text(v, k);
                    if !b.is_empty() {
                        parts.push(format!("\n{n}\n{b}"))
                    }
                }
                if let Some(rows) = v["schedules"].as_array().filter(|rows| !rows.is_empty()) {
                    parts.push(format!("\nSCHEDULES ({}) · a to manage", rows.len()));
                    parts.extend(rows.iter().map(super::schedules::summary));
                }
                if let Some(n) = v["trigger_count"].as_u64().filter(|&n| n > 0) {
                    parts.push(format!("\nEXTERNAL TRIGGERS ({n}) · a → Linked triggers"));
                }
                self.paragraph(f, body, &parts.join("\n"), &mut a.p.top, s);
                let mut x = rect.x;
                self.btn(
                    f,
                    rect,
                    (&mut x, last),
                    " Message ",
                    s.accent(),
                    Hit::A(Act::Reply),
                );
                self.btn(
                    f,
                    rect,
                    (&mut x, last),
                    " Trace ",
                    s.accent(),
                    Hit::A(Act::Trace),
                );
                self.btn(
                    f,
                    rect,
                    (&mut x, last),
                    " Original ",
                    s.meta(),
                    Hit::A(Act::Origin),
                );
            }
            View::Note(..) | View::Inspect(_) | View::Candidate(_) => {
                let val = &a.p.detail;
                let txt = if val.is_null() {
                    "Source unavailable".into()
                } else if matches!(a.p.view, View::Candidate(_)) {
                    proposal_text(val)
                } else {
                    display_record(val)
                };
                self.paragraph(f, body, &txt, &mut a.p.top, s)
            }
            _ => {
                let items = &a.p.rows;
                let count = items.len();
                if count == 0 {
                    text(
                        f,
                        body,
                        y,
                        match a.p.view {
                            View::Outbox => " No pending drafts.",
                            View::Search if a.p.query.is_empty() => {
                                " Enter a query to search the current evidence."
                            }
                            View::Trace(..) => " No recorded activity for this source.",
                            View::Executors => {
                                if online(a) {
                                    " No observed active executors."
                                } else {
                                    " Executor observation unavailable."
                                }
                            }
                            View::Work if a.p.filter == Filter::Attention => " No action needed.",
                            View::Work
                                if a.p.filter == Filter::Triggers && a.p.query.is_empty() =>
                            {
                                " No external triggers. Ask the Router to create one."
                            }
                            _ => " No matches.",
                        },
                        s.dim(),
                    );
                } else {
                    let executor = a.p.view == View::Executors;
                    let wide = (a.p.view == View::Work || executor) && body.width >= 100;
                    let list = if wide {
                        r(body.x, body.y, body.width * 5 / 10, body.height)
                    } else {
                        body
                    };
                    let sel = a.p.index();
                    let window = (body.height as usize / 2).max(1);
                    let top =
                        a.p.top
                            .min(count.saturating_sub(window))
                            .min(sel)
                            .max(sel.saturating_sub(window - 1));
                    a.p.top = top;
                    for (i, row) in items.iter().enumerate().skip(top).take(window) {
                        let yy = y + ((i - top) * 2) as u16;
                        let picked = sel == i;
                        let flag = ["type", "status", "source_type", "kind", "state"]
                            .iter()
                            .map(|k| field(row, k))
                            .find(|x| !x.is_empty())
                            .unwrap_or("");
                        let title = if executor {
                            executor_label(row)
                        } else {
                            label(row)
                        };
                        text(
                            f,
                            list,
                            yy,
                            &format!(
                                "{} {}",
                                if picked { "›" } else { " " },
                                wrap::truncate(&title, list.width.saturating_sub(3) as usize)
                            ),
                            if picked { s.selection() } else { s.text() },
                        );
                        let tags = tag_text(row);
                        let status = if a.p.view == View::Work && a.p.filter == Filter::Triggers {
                            super::triggers::caption(row)
                        } else if field(row, "type") == "schedule" {
                            format!("{}  {tags}", super::schedules::summary(row))
                        } else if executor {
                            format!(
                                "  {} · Last seen {}",
                                executor_state(a, row),
                                stamp(&row["last_seen_at"]).unwrap_or_else(|| "unavailable".into())
                            )
                        } else {
                            format!(
                                "  {flag}  {}{}  {}",
                                if tags.is_empty() {
                                    String::new()
                                } else {
                                    format!("{tags}  ")
                                },
                                field(row, "project_id"),
                                clock(&row["updated_at"])
                            )
                        };
                        text(
                            f,
                            list,
                            yy + 1,
                            &status,
                            if executor && executor_state(a, row) == "Unknown" {
                                s.warning()
                            } else {
                                shade(row, s)
                            },
                        );
                        self.hits.push((
                            r(list.x, yy, list.width, 2.min(list.bottom() - yy)),
                            Hit::A(Act::OpenRow(i)),
                        ))
                    }
                    if wide {
                        let right = r(
                            list.right() + 1,
                            body.y,
                            body.right() - list.right() - 1,
                            body.height,
                        );
                        let v = &items[sel];
                        let tags = tag_text(v);
                        let mut txt = if executor {
                            executor_detail(a, v)
                        } else if a.p.view == View::Work && a.p.filter == Filter::Triggers {
                            super::triggers::details(v)
                        } else if field(v, "type") == "schedule" {
                            format!(
                                "{}\n\n{}\n\nEnter for details and available actions.",
                                label(v),
                                super::schedules::summary(v)
                            )
                        } else {
                            format!(
                                "{}\n\n{}\n\n{}\n\nEnter for details and available actions.",
                                label(v),
                                field(v, "status"),
                                field(v, "goal")
                            )
                        };
                        if !tags.is_empty() {
                            txt.push_str(&format!("\n\nTags · {tags}"));
                        }
                        self.paragraph(f, right, &txt, &mut 0, s)
                    }
                }
                let mut x = rect.x;
                if !a.p.prev.is_empty() {
                    self.btn(
                        f,
                        rect,
                        (&mut x, last),
                        " ‹ Previous ",
                        s.accent(),
                        Hit::A(Act::Next(false)),
                    )
                }
                if !a.p.next.is_null() {
                    self.btn(
                        f,
                        rect,
                        (&mut x, last),
                        " Next › ",
                        s.accent(),
                        Hit::A(Act::Next(true)),
                    )
                }
                if let Some(n) = a.p.detail["total"].as_u64() {
                    text(
                        f,
                        r(x, last, rect.right().saturating_sub(x), 1),
                        last,
                        &format!(" {n} records"),
                        s.dim(),
                    )
                }
            }
        }
    }
    fn paragraph(&self, f: &mut Frame<'_>, a: Rect, text0: &str, off: &mut usize, s: Styles) {
        let lines = wrap::wrapped(
            &wrap::sanitize(text0),
            a.width.saturating_sub(2).max(1) as usize,
            s.text(),
        );
        *off = (*off).min(lines.len().saturating_sub(a.height as usize));
        for (i, l) in lines
            .into_iter()
            .skip(*off)
            .take(a.height as usize)
            .enumerate()
        {
            line(f, a, a.y + i as u16, l)
        }
    }
}

#[path = "render_chat.rs"]
mod chat;

#[path = "render_overlay.rs"]
mod overlay;
