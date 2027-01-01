//! Pure panel state: selection, editor and immutable send snapshots have separate lifetimes.
use crate::common::{MAX_TEXT, id};
use minicore_ui_kit::composer::Composer;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};

pub(super) const LIMIT: usize = 40;
pub(super) fn field<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}
pub(super) fn strval(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        v => v.to_string(),
    }
}
pub(super) fn rows(v: &Value) -> Vec<Value> {
    v["rows"]
        .as_array()
        .or_else(|| v["items"].as_array())
        .or_else(|| v["triggers"].as_array())
        .cloned()
        .unwrap_or_default()
}
pub(super) fn label(v: &Value) -> String {
    [
        "title",
        "name",
        "summary",
        "candidate_id",
        "goal",
        "heading_key",
        "key",
        "label",
        "snippet",
        "text",
        "source_ref",
        "id",
        "event_id",
    ]
    .iter()
    .map(|k| field(v, k))
    .find(|s| !s.is_empty())
    .unwrap_or("Untitled")
    .into()
}
pub(super) fn identity(v: &Value) -> &str {
    [
        "id",
        "event_id",
        "source_ref",
        "task_id",
        "execution_id",
        "session_id",
    ]
    .iter()
    .map(|k| field(v, k))
    .find(|s| !s.is_empty())
    .unwrap_or("")
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum View {
    Chat,
    Work,
    Executors,
    Projects,
    Reports(String),
    Candidates,
    Candidate(String),
    Guards,
    Search,
    Memory,
    Detail(String),
    Trace(&'static str, String),
    Inspect(String),
    Note(String, String),
    Help,
    Outbox,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Filter {
    Attention,
    Open,
    Scheduled,
    Triggers,
    All,
}
impl Filter {
    pub fn automation(self) -> bool {
        matches!(self, Self::Scheduled | Self::Triggers)
    }
    pub fn title(self) -> &'static str {
        match self {
            Self::Attention => "Needs you",
            Self::Open => "Open",
            Self::Scheduled | Self::Triggers => "Automations",
            Self::All => "All",
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Reference {
    pub task: Option<String>,
    pub event: Option<String>,
    pub item: Option<String>,
    pub title: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Draft {
    pub op: String,
    pub msg: String,
    pub text: String,
    pub target: Option<Reference>,
}
impl Draft {
    pub fn params(&self) -> Value {
        let mut p = json!({"operation_id":self.op,"message_id":self.msg,"text":self.text});
        if let Some(r) = &self.target {
            for (k, val) in [
                ("task_id", &r.task),
                ("reply_to", &r.event),
                ("item_id", &r.item),
            ] {
                if let Some(id) = val {
                    p[k] = json!(id)
                }
            }
        }
        p
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Saved {
    pub text: String,
    pub target: Option<Reference>,
    pub outbox: Vec<Draft>,
}
#[derive(Debug, Clone)]
pub(super) struct Page {
    pub view: View,
    pub rows: Vec<Value>,
    pub next: Value,
    pub prev: Vec<Value>,
    pub cursor: Value,
    pub selected: String,
    pub top: usize,
    pub query: String,
    pub filter: Filter,
    pub detail: Value,
    pub loading: bool,
    pub fault: Option<String>,
}
impl Page {
    pub fn new(view: View) -> Self {
        Self {
            view,
            rows: vec![],
            next: Value::Null,
            prev: vec![],
            cursor: Value::Null,
            selected: String::new(),
            top: 0,
            query: String::new(),
            filter: Filter::Attention,
            detail: Value::Null,
            loading: false,
            fault: None,
        }
    }
    pub fn index(&self) -> usize {
        self.rows
            .iter()
            .position(|v| identity(v) == self.selected)
            .unwrap_or(0)
    }
    pub fn select(&mut self, idx: usize) {
        if let Some(v) = self.rows.get(idx) {
            self.selected = identity(v).into()
        }
    }
    pub fn selection(&self) -> Option<&Value> {
        self.rows.get(self.index())
    }
    pub fn next_page(&mut self, forward: bool) -> bool {
        if forward {
            if self.next.is_null() {
                return false;
            }
            self.prev.push(self.cursor.clone());
            self.cursor = self.next.clone()
        } else if let Some(c) = self.prev.pop() {
            self.cursor = c
        } else {
            return false;
        };
        self.selected.clear();
        self.top = 0;
        true
    }
    pub fn params(&self) -> Option<(&'static str, Value)> {
        let mut p = json!({"limit":LIMIT});
        if !self.cursor.is_null() {
            p["cursor"] = self.cursor.clone()
        }
        let method = match &self.view {
            View::Work if self.filter == Filter::Triggers => {
                let mut words = vec![];
                for word in self.query.split_whitespace() {
                    if let Some(id) = word.strip_prefix("task:") {
                        p["task_id"] = json!(id);
                    } else if let Some(id) = word.strip_prefix("source:") {
                        p["source_id"] = json!(id);
                    } else {
                        words.push(word);
                    }
                }
                if !words.is_empty() {
                    p["query"] = json!(words.join(" "));
                }
                "triggers"
            }
            View::Work => {
                p["mode"] = json!(match self.filter {
                    Filter::Attention => "attention",
                    Filter::Scheduled => "schedules",
                    _ => "tasks",
                });
                if self.filter == Filter::Open {
                    p["view"] = json!("open")
                };
                if !self.query.is_empty() {
                    let mut terms = vec![];
                    let mut tags = vec![];
                    for word in self.query.split_whitespace() {
                        if let Some(id) = word.strip_prefix("project:") {
                            if id == "none" {
                                p["no_project"] = json!(true)
                            } else {
                                p["project_id"] = json!(id)
                            }
                        } else if let Some(v) = word.strip_prefix("status:") {
                            p["status"] = json!(v)
                        } else if let Some(v) = word.strip_prefix("scope:") {
                            p["scope"] = json!(v)
                        } else if let Some(v) = word.strip_prefix("tag:") {
                            tags.push(v);
                        } else {
                            terms.push(word)
                        }
                    }
                    if !tags.is_empty() {
                        p["tags"] = json!(tags);
                    }
                    if !terms.is_empty() {
                        p["search"] = json!(terms.join(" "))
                    }
                };
                "work_page"
            }
            View::Memory => {
                if !self.query.is_empty() {
                    p["query"] = json!(self.query)
                };
                "memory_page"
            }
            View::Note(r, scope) => {
                p = json!({"source_ref":r});
                if !scope.is_empty() {
                    p["scope"] = json!(scope)
                };
                "memory_page"
            }
            View::Search if !self.query.trim().is_empty() => {
                p["query"] = json!(self.query);
                "search"
            }
            View::Projects => "projects",
            View::Executors => "active_executors",
            View::Guards => {
                p["view"] = json!("guards");
                "memory_page"
            }
            View::Candidate(id) => {
                p = json!({"view":"candidate","candidate_id":id});
                "memory_page"
            }
            View::Candidates => {
                p["view"] = json!("candidates");
                "memory_page"
            }
            View::Reports(t) => {
                p["task_id"] = json!(t);
                "report_list"
            }
            View::Detail(t) => {
                p = json!({"task_id":t});
                "task_detail"
            }
            View::Trace(kind, v) => {
                p[*kind] = json!(v);
                "trace_page"
            }
            View::Inspect(e) => {
                p["execution_id"] = json!(e);
                "inspect_execution"
            }
            _ => return None,
        };
        Some((method, p))
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Route {
    Status,
    ChatLatest,
    ChatAfter(i64),
    ChatBefore(i64),
    Around(i64, u64),
    Send(String),
    Check(String),
    Page(u64),
    Locate(u64, u64),
    Action,
    DeletePreview(String),
    Summary(bool),
    ExecutorSummary,
}
#[derive(Debug, Clone)]
pub(super) struct Call {
    pub route: Route,
    pub method: &'static str,
    pub params: Value,
}
#[derive(Debug, Clone)]
pub(super) enum MenuEntry {
    Command(String),
    Schedule(String, Value),
}
impl MenuEntry {
    pub fn title(&self) -> &str {
        match self {
            Self::Command(s) => match s.as_str() {
                "pause_schedule" => "Pause a schedule…",
                "resume_schedule" => "Resume a schedule…",
                "stop_schedule" => "Stop a schedule…",
                "end_monitoring" => "End monitoring for this task",
                s => s,
            },
            Self::Schedule(s, _) => s,
        }
    }
}
#[derive(Debug, Clone)]
pub(super) enum Overlay {
    Menu(Vec<MenuEntry>, usize),
    Filter(String),
    Confirm(String, Call),
    Edit(String, Value, String),
    Info(String, String),
}
pub(super) struct ViewFrame {
    pub page: Page,
    pub anchor: Option<(String, usize)>,
    pub seq: Option<i64>,
    pub selected: String,
    pub chat_focus: bool,
}
pub(super) struct App {
    pub p: Page,
    pub stack: Vec<ViewFrame>,
    pub version: u64,
    pub composer: Composer,
    pub reference: Option<Reference>,
    pub outbox: Vec<Draft>,
    pub unknown: HashMap<String, String>,
    pub events: BTreeMap<i64, Value>,
    pub anchor: Option<(String, usize)>,
    pub new_count: usize,
    pub chat_focus: bool,
    pub status: Option<Value>,
    pub offline: Option<String>,
    pub attention: Option<Value>,
    pub active: Option<Value>,
    pub executors: Option<Value>,
    pub notices: String,
    pub wide_summary: bool,
    pub overlay: Option<Overlay>,
    pub calls: Vec<Call>,
    pub chat_epoch: u64,
    pub tail_seq: i64,
    pub center_on: Option<String>,
    pub work_cache: Option<Page>,
    pub latest_locate: u64,
    pub chat_loaded: bool,
    pub chat_loading: bool,
    pub status_loading: bool,
    pub summary_loading: [bool; 2],
    pub executors_loading: bool,
    pub exhausted_before: Option<i64>,
    pub exit: bool,
    pub dirty: bool,
    pub draft_dirty: bool,
    pub chat_pick: String,
    pub last_chat_rows: Vec<(String, usize)>,
    pub win_height: usize,
}
impl App {
    pub fn new(saved: Saved) -> Self {
        let mut composer = Composer::new();
        composer.restore_text(&saved.text);
        let unknown = saved
            .outbox
            .iter()
            .map(|d| (d.op.clone(), "Receipt not checked".into()))
            .collect();
        Self {
            p: Page::new(View::Chat),
            stack: vec![],
            version: 0,
            composer,
            reference: saved.target,
            outbox: saved.outbox,
            unknown,
            events: BTreeMap::new(),
            anchor: None,
            new_count: 0,
            chat_focus: false,
            status: None,
            offline: None,
            attention: None,
            active: None,
            executors: None,
            notices: String::new(),
            wide_summary: true,
            overlay: None,
            calls: vec![],
            chat_epoch: 1,
            tail_seq: 0,
            center_on: None,
            work_cache: None,
            latest_locate: 0,
            chat_loaded: false,
            chat_loading: false,
            status_loading: false,
            summary_loading: [false, false],
            executors_loading: false,
            exhausted_before: None,
            exit: false,
            dirty: true,
            draft_dirty: false,
            chat_pick: String::new(),
            last_chat_rows: vec![],
            win_height: 0,
        }
    }
    pub fn saved(&self) -> Saved {
        Saved {
            text: self.composer.text().into(),
            target: self.reference.clone(),
            outbox: self.outbox.clone(),
        }
    }
    pub fn req(&mut self, route: Route, method: &'static str, params: Value) {
        self.calls.push(Call {
            route,
            method,
            params,
        })
    }
    pub fn refresh(&mut self) {
        if self.p.view == View::Chat {
            self.refresh_chat();
            return;
        }
        if self.p.view == View::Outbox {
            self.p.rows = self
                .outbox
                .iter()
                .map(|d| json!({"id":d.op,"title":d.text}))
                .collect();
            return;
        }
        if let Some((m, p)) = self.p.params() {
            self.version += 1;
            self.p.loading = true;
            self.req(Route::Page(self.version), m, p)
        }
    }
    pub fn refresh_chat(&mut self) {
        if self.chat_loading {
            return;
        }
        self.chat_loading = true;
        if self.tail_seq > 0 {
            let last = self.tail_seq;
            self.req(
                Route::ChatAfter(last),
                "chat_page",
                json!({"after_seq":last,"limit":LIMIT}),
            )
        } else {
            self.req(Route::ChatLatest, "chat_page", json!({"limit":LIMIT}))
        }
    }
    pub fn status(&mut self) {
        if !self.status_loading {
            self.status_loading = true;
            self.req(Route::Status, "status", json!({}))
        }
    }
    pub fn summaries(&mut self) {
        for a in [true, false] {
            let i = a as usize;
            if !self.summary_loading[i] {
                self.summary_loading[i] = true;
                let p = if a {
                    json!({"mode":"attention","limit":3})
                } else {
                    json!({"mode":"tasks","view":"open","limit":3})
                };
                self.req(Route::Summary(a), "work_page", p)
            }
        }
        if !self.executors_loading {
            self.executors_loading = true;
            self.req(
                Route::ExecutorSummary,
                "active_executors",
                json!({"limit":3}),
            );
        }
    }
    pub fn send(&mut self) {
        let text = self.composer.text().to_owned();
        if text.trim().is_empty() {
            return;
        }
        if text.len() > MAX_TEXT {
            self.notices = format!("Message exceeds {MAX_TEXT} UTF-8 bytes");
            return;
        }
        let d = Draft {
            op: id(),
            msg: id(),
            text,
            target: self.reference.take(),
        };
        self.composer.clear();
        self.outbox.push(d.clone());
        self.req(Route::Send(d.op.clone()), "chat_send", d.params());
        self.notices = "Submitting · not yet confirmed".into();
        self.draft_dirty = true
    }
    pub fn set_reply(&mut self, r: Reference) {
        if self.p.view != View::Chat {
            self.enter(View::Chat)
        }
        self.chat_focus = false;
        self.reference = Some(r);
        self.draft_dirty = true
    }
    pub fn load_older(&mut self) {
        let Some(first) = self.events.keys().next().copied() else {
            return;
        };
        if !self.chat_loading && self.exhausted_before != Some(first) {
            self.chat_loading = true;
            self.req(
                Route::ChatBefore(first),
                "chat_page",
                json!({"before_seq":first,"limit":LIMIT}),
            )
        }
    }
    pub fn scroll_chat(&mut self, d: isize) {
        let r = &self.last_chat_rows;
        let max = r.len().saturating_sub(self.win_height);
        let pos = self
            .anchor
            .as_ref()
            .and_then(|a| r.iter().position(|v| v == a))
            .unwrap_or(max);
        let to = pos.saturating_add_signed(d).min(max);
        if d > 0 && to >= max {
            self.anchor = None;
            self.new_count = 0
        } else if let Some(a) = r.get(to) {
            self.anchor = Some(a.clone());
            self.chat_pick = a.0.clone()
        }
        if to == 0 && d < 0 {
            self.load_older()
        }
    }
    pub fn retry_lookup(&mut self, op: &str) {
        if let Some(d) = self.outbox.iter().find(|d| d.op == op) {
            self.req(
                Route::Check(op.into()),
                "message_status",
                json!({"message_id":d.msg}),
            )
        }
    }
    pub fn selected_event(&self) -> Option<&Value> {
        self.events
            .values()
            .find(|e| field(e, "event_id") == self.chat_pick)
            .or_else(|| self.events.values().next_back())
    }
    pub fn locate(&mut self, kind: &str, id: &str) {
        self.latest_locate += 1;
        self.req(
            Route::Locate(self.latest_locate, self.version),
            "locate",
            json!({"ref":{"type":kind,"id":id}}),
        )
    }
}
