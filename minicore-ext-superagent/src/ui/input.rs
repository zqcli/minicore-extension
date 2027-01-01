//! Navigation is not authority: inspecting a row never redirects the Router composer.
use super::model::*;
use crate::common::{MAX_TEXT, id};
use crossterm::event::{KeyCode as K, KeyEvent, KeyEventKind, KeyModifiers as M};
use serde_json::{Value, json};

#[derive(Debug, Clone)]
pub(super) enum Act {
    Switch,
    Open(View),
    Back,
    Search,
    Filter,
    Work(Filter),
    OpenRow(usize),
    Executor(Value),
    Event(String),
    Reply,
    Trace,
    Origin,
    Actions,
    Command(String),
    Latest,
    Check,
    Retry,
    Next(bool),
    ToggleRail,
    Submit,
}
impl App {
    pub fn action(&mut self, a: Act) {
        self.dirty = true;
        match a {
            Act::Switch => self.switch(),
            Act::Open(v) => self.enter(v),
            Act::Back => self.back(),
            Act::Search => {
                self.enter(View::Search);
                self.overlay = Some(Overlay::Filter(String::new()))
            }
            Act::Filter => self.overlay = Some(Overlay::Filter(self.p.query.clone())),
            Act::Work(f) => {
                if self.p.view != View::Work {
                    self.enter(View::Work)
                }
                if (self.p.filter == Filter::Triggers) != (f == Filter::Triggers) {
                    self.p.query.clear();
                }
                self.p.filter = f;
                self.p.rows.clear();
                self.p.next = Value::Null;
                self.p.detail = Value::Null;
                self.p.top = 0;
                self.p.fault = None;
                self.p.prev.clear();
                self.p.cursor = Value::Null;
                self.p.selected.clear();
                self.refresh()
            }
            Act::OpenRow(i) => {
                self.p.select(i);
                self.open_row()
            }
            Act::Executor(v) => self.inspect_executor(&v),
            Act::Event(e) => {
                self.chat_pick = e;
                self.chat_focus = true
            }
            Act::Reply => {
                let r = match &self.p.view {
                    View::Chat => self.selected_event().map(|v| Reference {
                        event: v["event_id"].as_str().map(str::to_owned),
                        item: v["item_id"].as_str().map(str::to_owned),
                        task: v["task_id"].as_str().map(str::to_owned),
                        title: label(v),
                    }),
                    View::Detail(t) => Some(Reference {
                        task: Some(t.clone()),
                        title: label(&self.p.detail),
                        ..Reference::default()
                    }),
                    _ => None,
                };
                if let Some(r) = r {
                    self.set_reply(r)
                }
            }
            Act::Trace => match &self.p.view {
                View::Chat => {
                    if let Some(e) = self.selected_event() {
                        let source = e["reply_to"].as_str().or_else(|| e["event_id"].as_str());
                        if let Some(s) = source {
                            self.enter(View::Trace("source_event_id", s.to_owned()))
                        }
                    }
                }
                View::Detail(t) => self.enter(View::Trace("task_id", t.clone())),
                View::Trace(..) => self.back(),
                _ => {}
            },
            Act::Origin => {
                let v = if self.p.view == View::Chat {
                    self.selected_event()
                } else if matches!(self.p.view, View::Detail(_)) {
                    Some(&self.p.detail)
                } else {
                    self.p.selection()
                };
                if let Some(r) = v.and_then(|v| {
                    v["reply_to"]
                        .as_str()
                        .or_else(|| v["origin_event_id"].as_str())
                        .or_else(|| v["source_event_id"].as_str())
                }) {
                    let r = r.to_owned();
                    self.locate("message", &r)
                }
            }
            Act::Actions => {
                // Keep read-only executor menu actions anchored to that row, not to a
                // different first row if an in-flight refresh drops the selected executor.
                if (self.p.view == View::Executors
                    || (self.p.view == View::Work && self.p.filter == Filter::Triggers))
                    && self.p.loading
                {
                    self.version += 1;
                    self.p.loading = false;
                }
                let options = self.options();
                if options.is_empty() {
                    self.notices = "No actions on this record".into()
                } else {
                    self.overlay = Some(Overlay::Menu(
                        options.into_iter().map(MenuEntry::Command).collect(),
                        0,
                    ))
                }
            }
            Act::Command(cmd) => self.command(&cmd),
            Act::Latest => {
                self.anchor = None;
                self.new_count = 0;
                self.chat_focus = false;
                self.chat_loading = true;
                self.req(Route::ChatLatest, "chat_page", json!({"limit":LIMIT}))
            }
            Act::Check => {
                if let Some(d) = self.p.selection() {
                    let op = identity(d).to_owned();
                    self.retry_lookup(&op)
                }
            }
            Act::Retry => {
                if let Some(d) = self
                    .p
                    .selection()
                    .and_then(|v| self.outbox.iter().find(|d| d.op == identity(v)))
                {
                    self.overlay = Some(Overlay::Confirm(
                        format!(
                            "Retry local delivery of this exact draft? Same message and operation ID.\n{}",
                            d.text
                        ),
                        Call {
                            route: Route::Send(d.op.clone()),
                            method: "chat_send",
                            params: d.params(),
                        },
                    ))
                }
            }
            Act::Next(f) => {
                if self.p.next_page(f) {
                    self.refresh()
                }
            }
            Act::ToggleRail => self.wide_summary = !self.wide_summary,
            Act::Submit => self.submit(),
        }
    }
    fn submit(&mut self) {
        match self.composer.text().trim() {
            "/chat" | "/work" | "/executors" | "/search" | "/memory" | "/help" | "/outbox" => {
                let cmd = self.composer.submit();
                self.draft_dirty = true;
                match cmd.trim() {
                    "/chat" => {
                        if self.p.view != View::Chat {
                            self.enter(View::Chat)
                        }
                    }
                    "/work" => self.action(Act::Switch),
                    "/executors" => self.enter(View::Executors),
                    "/search" => self.action(Act::Search),
                    "/memory" => self.enter(View::Memory),
                    "/help" => self.enter(View::Help),
                    _ => self.enter(View::Outbox),
                }
            }
            _ => self.send(),
        }
    }
    pub(super) fn accept_overlay(&mut self) {
        if let Some(o) = self.overlay.take() {
            match o {
                Overlay::Filter(q) => {
                    self.p.query = q;
                    self.p.cursor = Value::Null;
                    self.p.prev.clear();
                    self.p.selected.clear();
                    self.p.top = 0;
                    if self.p.view == View::Search && self.p.query.is_empty() {
                        self.version += 1;
                        self.p.rows.clear();
                        self.p.detail = Value::Null;
                        self.p.next = Value::Null;
                        self.p.fault = None;
                        self.p.loading = false;
                    } else {
                        self.refresh()
                    }
                }
                Overlay::Menu(o, i) => match o.into_iter().nth(i) {
                    Some(MenuEntry::Command(c)) => self.command(&c),
                    Some(MenuEntry::Schedule(title, mut p)) => {
                        p["operation_id"] = json!(id());
                        self.confirm(format!("{title}?\nSchedule: {}\nOnly this schedule is affected; the task and its other schedules are unchanged.", field(&p,"schedule_id")), "task_action", p);
                    }
                    None => {}
                },
                Overlay::Confirm(_, call) => {
                    self.calls.push(call);
                    self.notices = "Submitted · waiting for receipt".into()
                }
                Overlay::Edit(title, mut p, v) => {
                    let method = if field(&p, "action") == "rework" {
                        "task_action"
                    } else {
                        "memory_change"
                    };
                    p[if method == "task_action" {
                        "text"
                    } else {
                        "value"
                    }] = json!(v);
                    self.confirm(title, method, p)
                }
                Overlay::Info(..) => {}
            }
        }
    }
    pub fn key(&mut self, e: KeyEvent) {
        if e.kind == KeyEventKind::Release {
            return;
        }
        self.dirty = true;
        let ctrl = e.modifiers.contains(M::CONTROL);
        if e.code == K::F(6) {
            return;
        } // Owned by the parent TUI.
        if self.overlay.is_some() {
            match e.code {
                K::Esc => self.overlay = None,
                K::Enter => self.accept_overlay(),
                K::Up | K::Down => {
                    if let Some(Overlay::Menu(o, i)) = self.overlay.as_mut() {
                        *i = if e.code == K::Up {
                            i.saturating_sub(1)
                        } else {
                            (*i + 1).min(o.len().saturating_sub(1))
                        }
                    }
                }
                K::Char(c) if !ctrl => {
                    if let Some(Overlay::Filter(s) | Overlay::Edit(_, _, s)) = self.overlay.as_mut()
                    {
                        s.push(c)
                    }
                }
                K::Backspace => {
                    if let Some(Overlay::Filter(s) | Overlay::Edit(_, _, s)) = self.overlay.as_mut()
                    {
                        unicode_segmentation::UnicodeSegmentation::grapheme_indices(
                            s.as_str(),
                            true,
                        )
                        .next_back()
                        .map(|(at, _)| at)
                        .into_iter()
                        .for_each(|at| s.truncate(at))
                    }
                }
                _ => {}
            }
            return;
        }
        match (e.code, ctrl) {
            (K::F(2), _) => self.action(Act::Switch),
            (K::Char('k'), true) => self.action(Act::Search),
            (K::Char('e'), true) => self.enter(View::Executors),
            (K::Char('o'), true) => self.action(Act::Trace),
            (K::F(1), _) => self.enter(View::Help),
            (K::F(8), _) => self.enter(View::Outbox),
            (K::Esc, _) => self.back(),
            (K::Char('q'), true) => self.exit = true,
            (K::Tab | K::BackTab, _) if self.p.view == View::Work && self.p.filter.automation() => {
                self.action(Act::Work(if self.p.filter == Filter::Scheduled {
                    Filter::Triggers
                } else {
                    Filter::Scheduled
                }));
            }
            (K::Tab | K::BackTab, _) if self.p.view == View::Chat => {
                self.chat_focus = !self.chat_focus
            }
            _ if self.p.view == View::Chat
                && !self.chat_focus
                && !matches!(e.code, K::PageUp | K::PageDown) =>
            {
                match (e.code, ctrl) {
                    (K::Enter, false) => self.submit(),
                    (K::Char('j') | K::Enter, true) => self.composer.newline(),
                    (K::Char('z'), true) => {
                        self.composer.undo();
                    }
                    (K::Char('y'), true) => {
                        self.composer.redo();
                    }
                    (K::Char(c), false) => self.composer.type_char(c),
                    (K::Backspace, _) => self.composer.backspace(),
                    (K::Delete, _) => self.composer.delete(),
                    (K::Left, _) => self.composer.move_left(),
                    (K::Right, _) => self.composer.move_right(),
                    (K::Up, _) => {
                        self.composer.move_up();
                    }
                    (K::Down, _) => {
                        self.composer.move_down();
                    }
                    (K::Home, _) => self.composer.move_home(),
                    (K::End, _) => self.composer.move_end(),
                    _ => {}
                }
                self.draft_dirty = true
            }
            (K::Up | K::Down | K::PageUp | K::PageDown, _) => {
                let d = match e.code {
                    K::Up => -1isize,
                    K::Down => 1,
                    K::PageUp => -10,
                    _ => 10,
                };
                if self.p.view == View::Chat {
                    self.scroll_chat(d)
                } else if matches!(
                    self.p.view,
                    View::Detail(_)
                        | View::Note(..)
                        | View::Candidate(_)
                        | View::Inspect(_)
                        | View::Help
                ) {
                    self.p.top = self.p.top.saturating_add_signed(d)
                } else {
                    let n = self
                        .p
                        .index()
                        .saturating_add_signed(d)
                        .min(self.p.rows.len().saturating_sub(1));
                    self.p.select(n)
                }
            }
            (K::Enter, _) => {
                if self.p.view == View::Chat {
                    self.action(Act::Actions)
                } else {
                    self.open_row()
                }
            }
            (K::End, _) if self.p.view == View::Chat => self.action(Act::Latest),
            (K::Char('/'), _) if self.p.view != View::Executors => self.action(Act::Filter),
            (K::Char('a'), _) => self.action(Act::Actions),
            (K::Char('r'), _) => self.refresh(),
            (K::Char('m'), _) => self.enter(View::Memory),
            (K::Char(']'), _) => self.action(Act::Next(true)),
            (K::Char('['), _) => self.action(Act::Next(false)),
            (K::Char(c @ '1'..='4'), _) if self.p.view == View::Work => self.action(Act::Work(
                [
                    Filter::Attention,
                    Filter::Open,
                    Filter::Scheduled,
                    Filter::All,
                ][c as usize - '1' as usize],
            )),
            _ => {}
        }
    }
    pub fn paste(&mut self, s: &str) {
        if let Some(Overlay::Filter(q) | Overlay::Edit(_, _, q)) = &mut self.overlay {
            q.push_str(s)
        } else if self.p.view == View::Chat && self.overlay.is_none() && !self.chat_focus {
            if !self.composer.insert_bounded(s, MAX_TEXT) {
                self.notices = "Paste exceeds message size limit".into()
            }
            self.draft_dirty = true
        }
        self.dirty = true
    }
    pub fn menu_click(&mut self, index: usize) {
        if let Some(Overlay::Menu(_, sel)) = &mut self.overlay {
            *sel = index;
        }
        self.accept_overlay()
    }
}
pub(super) fn display_record(v: &Value) -> String {
    if let Some(o) = v.as_object() {
        o.iter()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| format!("{}  {}", k.replace('_', " "), strval(v)))
            .collect::<Vec<_>>()
            .join("\n")
    } else {
        strval(v)
    }
}

#[path = "actions.rs"]
mod actions;
