//! Scoped UI commands, confirmations and source navigation.
use super::*;
use crate::ui::{executor::can_inspect, knowledge::proposal_matches};
fn stop_target(detail: &Value) -> Option<(&str, Option<&str>)> {
    let execution = &detail["execution"];
    let id = detail["current_execution_id"].as_str()?;
    if execution["id"] != id
        || matches!(execution["stop_requested"], Value::Bool(true))
        || execution["stop_requested"] == 1
    {
        return None;
    }
    match (
        execution["execution_status"].as_str()?,
        execution["execution_turn_id"].as_str(),
    ) {
        ("queued", None) => Some((id, None)),
        ("running", Some(t)) => Some((id, Some(t))),
        ("running", None)
            if execution["dispatch_origin"] == "command" && execution["is_live"] == true =>
        {
            Some((id, None))
        }
        _ => None,
    }
}
fn can_review(id: &str, v: &Value) -> bool {
    v["source_ref"] == id
        && v["status"] == "review_required"
        && v["current_revision"].as_i64().is_some()
        && v.get("current_section")
            .is_some_and(|s| s.is_null() || s.is_string())
        && v["proposal"].is_object()
}
impl App {
    pub(super) fn open_row(&mut self) {
        let Some(v) = self.p.selection().cloned() else {
            return;
        };
        match self.p.view {
            View::Work => {
                if self.p.filter == Filter::Triggers {
                    self.command("Trigger details");
                } else if field(&v, "type") == "schedule" {
                    self.action(Act::Actions);
                } else if field(&v, "type") == "question" {
                    self.overlay = Some(Overlay::Menu(
                        vec![
                            MenuEntry::Command("Reply to question".into()),
                            MenuEntry::Command("Open source".into()),
                        ],
                        0,
                    ))
                } else if field(&v, "type") == "unknown"
                    && let Some(x) = v["execution_id"].as_str()
                {
                    self.enter(View::Inspect(x.into()))
                } else if let Some(t) = v["task_id"].as_str() {
                    self.enter(View::Detail(t.into()))
                } else if let Some(x) = v["execution_id"].as_str() {
                    self.enter(View::Inspect(x.into()))
                }
            }
            View::Executors => self.action(Act::Actions),
            View::Projects => {
                let q = format!("project:{}", identity(&v));
                self.enter(View::Work);
                self.p.filter = Filter::All;
                self.p.query = q;
                self.p.cursor = Value::Null;
                self.p.prev.clear();
                self.refresh();
            }
            View::Candidates => {
                if let Some(id) = v["source_ref"].as_str() {
                    self.enter(View::Candidate(id.into()));
                }
            }
            View::Candidate(_) => self.action(Act::Actions),
            View::Guards => self.action(Act::Actions),
            View::Reports(_) => {
                let r = field(&v, "report_id");
                if !r.is_empty() {
                    self.enter(View::Note(r.into(), String::new()))
                }
            }
            View::Memory => self.enter(View::Note(
                field(&v, "source_ref").into(),
                field(&v, "scope").into(),
            )),
            View::Search => {
                let kind = field(&v, "source_type");
                match kind {
                    "candidate" => self.enter(View::Candidate(field(&v, "source_ref").into())),
                    "doc" | "memory" => self.enter(View::Note(
                        field(&v, "source_ref").into(),
                        field(&v, "scope").into(),
                    )),
                    "task" => {
                        let r = field(&v, "source_ref");
                        self.locate("task", r)
                    }
                    _ => {
                        if let Some(r) = v["ref"].as_object() {
                            if let (Some(k), Some(i)) = (r["type"].as_str(), r["id"].as_str()) {
                                self.locate(k, i)
                            }
                        } else {
                            self.locate(
                                if kind == "report" {
                                    "report"
                                } else {
                                    "message"
                                },
                                field(&v, "source_ref"),
                            )
                        }
                    }
                }
            }
            View::Trace(..) => {
                if let Some(x) = v["execution_id"].as_str() {
                    self.enter(View::Inspect(x.into()))
                } else {
                    self.overlay = Some(Overlay::Info(label(&v), display_record(&v)))
                }
            }
            View::Outbox => self.action(Act::Actions),
            _ => {}
        }
    }
    pub fn options(&self) -> Vec<String> {
        let opts: Vec<&str> = match &self.p.view {
            View::Chat if self.selected_event().is_some() => {
                vec!["Reply", "Open source", "Trace", "Delete message"]
            }
            View::Detail(_) => {
                let mut o = vec!["Message", "Open source", "Trace", "Report history"];
                if self.p.detail["trigger_count"].as_u64().unwrap_or(0) > 0 {
                    o.push("Linked triggers");
                }
                if let Some(a) = self.p.detail["actions"].as_array() {
                    o.extend(a.iter().filter_map(Value::as_str).filter(|s| {
                        matches!(
                            *s,
                            "approve"
                                | "cancel"
                                | "rework"
                                | "pause_schedule"
                                | "resume_schedule"
                                | "stop_schedule"
                                | "end_monitoring"
                        )
                    }))
                }
                if self.p.detail["current_execution_id"].is_string() {
                    o.push("Inspect execution")
                }
                if stop_target(&self.p.detail).is_some() {
                    o.push("Stop execution")
                }
                o
            }
            View::Work if self.p.filter == Filter::Triggers => self
                .p
                .selection()
                .map(crate::ui::triggers::options)
                .unwrap_or_default(),
            View::Work if self.p.filter == Filter::Scheduled => {
                if let Some(v) = self.p.selection() {
                    let mut o = vec!["Schedule details"];
                    if v["task_id"].is_string() {
                        o.push("Open task");
                    }
                    if let Some(actions) = v["actions"].as_array() {
                        o.extend(actions.iter().filter_map(Value::as_str));
                    }
                    o
                } else {
                    vec![]
                }
            }
            View::Work
                if self
                    .p
                    .selection()
                    .is_some_and(|r| field(r, "type") == "question") =>
            {
                vec!["Reply to question", "Open source"]
            }
            View::Executors => {
                if let Some(v) = self.p.selection() {
                    let mut o = vec!["Executor details"];
                    if can_inspect(self, v) {
                        o.push("Inspect executor")
                    }
                    if v["task_id"].is_string() {
                        o.push("Open task")
                    }
                    if v["latest_report_id"].is_string() {
                        o.push("Open latest report")
                    }
                    if v["source_event_id"].is_string() {
                        o.push("Open source")
                    }
                    o
                } else {
                    vec![]
                }
            }
            View::Outbox => vec!["Check receipt", "Retry same draft"],
            View::Work => vec!["Projects", "No project", "All projects"],
            View::Guards
                if self
                    .p
                    .selection()
                    .is_some_and(|v| field(v, "status") == "forget") =>
            {
                vec!["Restore with new text"]
            }
            View::Guards => vec!["Inspect guard"],
            View::Candidates
                if self
                    .p
                    .selection()
                    .is_some_and(|v| v["status"] == "review_required") =>
            {
                vec!["Review proposal"]
            }
            View::Candidate(id)
                if can_review(id, &self.p.detail) && !self.p.loading && self.p.fault.is_none() =>
            {
                if proposal_matches(&self.p.detail) {
                    vec![
                        if self.p.detail["proposal"]["change"] == "deprecate" {
                            "Retire / stop recall"
                        } else {
                            "Apply proposal"
                        },
                        "Reject proposal",
                    ]
                } else {
                    vec!["Reject proposal"]
                }
            }
            View::Memory => {
                let mut o = vec![
                    "Removed / corrected",
                    "Candidates",
                    "Maintenance status",
                    "Refresh notes",
                    "Run maintenance",
                ];
                if let Some(v) = self.memory_last_change() {
                    o.insert(0, "Last memory change");
                    if v["status"] == "saved" && v["source_ref"].is_string() {
                        o.insert(1, "Open changed source")
                    }
                }
                o
            }
            View::Inspect(id)
                if self.p.detail["execution_id"].as_str() == Some(id.as_str())
                    && self.p.detail["is_live"] == true
                    && self.p.detail["dispatch_origin"] == "command"
                    && !self.p.loading
                    && self.p.fault.is_none() =>
            {
                vec!["Stop execution"]
            }
            View::Inspect(id)
                if self.p.detail["execution_id"].as_str() == Some(id.as_str())
                    && self.p.detail["can_retire_unknown"] == true
                    && !self.p.loading
                    && self.p.fault.is_none() =>
            {
                vec!["Release old unknown execution"]
            }
            View::Note(..) if self.p.detail["source_type"] == "doc" => {
                let mut o = vec!["Edit value", "Stop using", "Forget"];
                if self.p.detail["mode"] == "managed" {
                    o.push("Undo latest change");
                    o.push(if self.p.detail["paused"] == true {
                        "Resume external editing"
                    } else {
                        "Pause external editing"
                    })
                }
                o
            }
            View::Note(..) if self.p.detail["source_type"] == "memory" => {
                vec!["Edit value", "Forget"]
            }
            _ => vec![],
        };
        opts.into_iter().map(str::to_owned).collect()
    }
    pub(super) fn command(&mut self, cmd: &str) {
        if let Some(id) = cmd.strip_prefix("locate:") {
            self.locate("message", id);
            return;
        }
        match cmd {
            "Linked triggers" => {
                if let View::Detail(t) = &self.p.view {
                    let query = format!("task:{t}");
                    self.enter(View::Work);
                    self.p = Page::new(View::Work);
                    self.p.filter = Filter::Triggers;
                    self.p.query = query;
                    self.refresh();
                }
            }
            "Open task" | "Trigger details" | "Pause trigger" | "Resume trigger"
            | "Revoke trigger"
                if self.p.view == View::Work && self.p.filter == Filter::Triggers =>
            {
                self.trigger_command(cmd);
            }
            "Open task" | "Schedule details"
                if self.p.view == View::Work && self.p.filter == Filter::Scheduled =>
            {
                if let Some(v) = self.p.selection().cloned() {
                    if cmd == "Open task" {
                        if let Some(t) = v["task_id"].as_str() {
                            self.enter(View::Detail(t.into()));
                        }
                    } else {
                        self.overlay =
                            Some(Overlay::Info(label(&v), crate::ui::schedules::summary(&v)));
                    }
                }
            }
            "Executor details" | "Inspect executor" | "Open task" | "Open latest report"
                if self.p.view == View::Executors =>
            {
                if let Some(v) = self.p.selection().cloned() {
                    match cmd {
                        "Executor details" => self.executor_info(&v),
                        "Inspect executor" => self.inspect_executor(&v),
                        "Open task" => {
                            if let Some(t) = v["task_id"].as_str() {
                                self.enter(View::Detail(t.into()))
                            }
                        }
                        "Open latest report" => {
                            if let Some(r) = v["latest_report_id"].as_str() {
                                self.enter(View::Note(r.into(), field(&v, "scope").into()))
                            }
                        }
                        _ => {}
                    }
                }
            }
            "Last memory change" if self.p.view == View::Memory => {
                if let Some(v) = self.memory_last_change() {
                    self.overlay = Some(Overlay::Info(
                        "Last memory change".into(),
                        display_record(v),
                    ));
                }
            }
            "Open changed source" if self.p.view == View::Memory => {
                if let Some(v) = self.memory_last_change()
                    && v["status"] == "saved"
                    && let Some(r) = v["source_ref"].as_str()
                {
                    self.enter(View::Note(r.into(), field(v, "scope").into()))
                }
            }
            "Projects" => self.enter(View::Projects),
            "All projects" | "No project" => {
                self.p.query = if cmd == "No project" {
                    "project:none".into()
                } else {
                    String::new()
                };
                self.p.filter = Filter::All;
                self.p.prev.clear();
                self.p.cursor = Value::Null;
                self.refresh()
            }
            "Report history" => {
                if let View::Detail(t) = &self.p.view {
                    self.enter(View::Reports(t.clone()))
                }
            }
            "Candidates" => self.enter(View::Candidates),
            "Review proposal" if self.p.view == View::Candidates => self.open_row(),
            "Apply proposal" | "Retire / stop recall" | "Reject proposal" => {
                if let View::Candidate(candidate) = &self.p.view
                    && can_review(candidate, &self.p.detail)
                    && !self.p.loading
                    && self.p.fault.is_none()
                    && (cmd == "Reject proposal" || proposal_matches(&self.p.detail))
                    && (cmd == "Reject proposal"
                        || (cmd == "Retire / stop recall")
                            == (self.p.detail["proposal"]["change"] == "deprecate"))
                {
                    let v = &self.p.detail;
                    let decision = if cmd != "Reject proposal" {
                        "apply"
                    } else {
                        "reject"
                    };
                    let params = json!({"action":"review_candidate","candidate_id":candidate,"expected_revision":v["current_revision"],"observed_section":v["current_section"],"decision":decision,"operation_id":id()});
                    self.confirm(
                        format!(
                            "{cmd}?
{} / {}
Scope: {} · revision {}

Only this candidate is affected. {}",
                            field(v, "doc_ref"),
                            field(v, "heading_key"),
                            field(v, "scope"),
                            v["current_revision"],
                            if cmd == "Retire / stop recall" {
                                "Stop current recall; retain historical section. This does not forget or delete it."
                            } else { "Suggest mode does not change the file." }
                        ),
                        "memory_change",
                        params,
                    );
                }
            }
            "Removed / corrected" => self.enter(View::Guards),
            "Inspect guard" => {
                if let Some(v) = self.p.selection() {
                    self.overlay = Some(Overlay::Info(
                        "Memory control (no removed text)".into(),
                        display_record(v),
                    ))
                }
            }
            "Restore with new text" => {
                if let Some(v) = self.p.selection()
                    && field(v, "status") == "forget"
                {
                    let mut params = json!({"action":"restore","scope":v["scope"],"expected_revision":v["revision"],"operation_id":id(),"reason":"Explicit owner restoration"});
                    if v["doc_ref"].is_string() {
                        params["doc_ref"] = v["doc_ref"].clone();
                        params["heading_key"] = v["heading_key"].clone();
                    } else {
                        params["category"] = json!("fact");
                        params["key"] = v["key"].clone();
                    }
                    self.overlay = Some(Overlay::Edit(
                        format!(
                            "Restore {} · enter new text (old text is not available)",
                            field(v, "source_ref")
                        ),
                        params,
                        String::new(),
                    ));
                }
            }
            "Maintenance status" => {
                let v = self
                    .status
                    .as_ref()
                    .map(|v| &v["router"]["maintenance"])
                    .filter(|v| !v.is_null() && self.offline.is_none());
                self.overlay = Some(Overlay::Info(
                    "Maintenance".into(),
                    v.map(display_record)
                        .unwrap_or_else(|| "Unavailable".into()),
                ))
            }
            "Clear reference" => {
                self.reference = None;
                self.draft_dirty = true
            }
            "Usage" => {
                let value = self
                    .status
                    .as_ref()
                    .and_then(|v| v.get("router"))
                    .and_then(|v| v.get("context"))
                    .filter(|v| !v.is_null());
                self.overlay = Some(Overlay::Info(
                    "Usage · scoped Host snapshot".into(),
                    value
                        .filter(|_| self.offline.is_none())
                        .map(display_record)
                        .unwrap_or_else(|| "Unavailable. Use F6 → native /usage.".into()),
                ))
            }
            "Reply" | "Message" => self.action(Act::Reply),
            "Open source" => self.action(Act::Origin),
            "Trace" => self.action(Act::Trace),
            "Delete message" => {
                if let Some(v) = self.selected_event() {
                    let e = field(v, "event_id").to_owned();
                    self.req(
                        Route::DeletePreview(e.clone()),
                        "event_delete_preview",
                        json!({"event_id":e}),
                    )
                }
            }
            "Reply to question" => {
                if let Some(v) = self.p.selection() {
                    let e = v["question_id"].as_str().unwrap_or(identity(v));
                    self.set_reply(Reference {
                        event: Some(e.into()),
                        task: v["task_id"].as_str().map(str::to_owned),
                        title: label(v),
                        ..Default::default()
                    })
                }
            }
            "Check receipt" => self.action(Act::Check),
            "Retry same draft" => self.action(Act::Retry),
            "Inspect execution" => {
                if let Some(x) = self.p.detail["current_execution_id"].as_str() {
                    self.enter(View::Inspect(x.into()))
                }
            }
            "Release old unknown execution" => {
                if let View::Inspect(eid) = &self.p.view
                    && self.p.detail["execution_id"].as_str() == Some(eid.as_str())
                    && self.p.detail["can_retire_unknown"] == true
                    && !self.p.loading
                    && self.p.fault.is_none()
                {
                    self.confirm(
                        format!("Release execution {eid}? Only confirm after checking its external effects and files. Its outcome remains unknown; this never resumes the task."),
                        "retire_unknown_execution",
                        json!({"execution_id":eid,"confirm":true}),
                    )
                }
            }
            "Stop execution" => {
                if let View::Inspect(x) = &self.p.view
                    && self.p.detail["execution_id"].as_str() == Some(x.as_str())
                    && self.p.detail["is_live"] == true
                    && self.p.detail["dispatch_origin"] == "command"
                    && !self.p.loading
                    && self.p.fault.is_none()
                {
                    self.confirm(format!("Request a stop of command execution {x}? This does not cancel the task."),"stop_execution",json!({"execution_id":x,"expected_turn_id":null,"operation_id":id()}));
                } else if let Some((x, t)) = stop_target(&self.p.detail) {
                    let when = t
                        .map(|id| format!("for its exact running turn {id}"))
                        .unwrap_or_else(|| {
                            "when its own queued turn is verified (no turn has been cancelled)"
                                .into()
                        });
                    self.confirm(
                        format!(
                            "Request a stop of execution {x} {when}? This does not cancel the task."
                        ),
                        "stop_execution",
                        json!({"execution_id":x,"expected_turn_id":t,"operation_id":id()}),
                    )
                }
            }
            "pause_schedule" | "resume_schedule" | "stop_schedule" => self.choose_schedule(cmd),
            "approve" | "cancel" | "rework" | "end_monitoring" => {
                if let View::Detail(t) = &self.p.view {
                    let v = &self.p.detail;
                    let mut p = json!({"task_id":t,"expected_revision":v["revision"],"operation_id":id(),"action":cmd});
                    if cmd == "approve" {
                        if !v["candidate_report_id"].is_string() {
                            return;
                        }
                        p["report_id"] = v["candidate_report_id"].clone()
                    }
                    if cmd == "rework" {
                        self.overlay =
                            Some(Overlay::Edit("Request rework".into(), p, String::new()))
                    } else {
                        self.confirm(format!("{cmd} · {} · revision {}{}?\nThis applies to the entire task, not to unrelated tasks.",label(v),v["revision"],if p["report_id"].is_string(){format!(" · report {}",p["report_id"])}else{String::new()}),"task_action",p)
                    }
                }
            }
            "Refresh notes"
            | "Run maintenance"
            | "Pause external editing"
            | "Resume external editing" => {
                let a = match cmd {
                    "Refresh notes" => "refresh_notes",
                    "Run maintenance" => "run_maintenance",
                    "Pause external editing" => "pause_edit",
                    _ => "resume_edit",
                };
                let mut p = json!({"action":a,"scope":"owner","operation_id":id()});
                if let View::Note(..) = self.p.view {
                    p["doc_ref"] = self.p.detail["doc_ref"].clone();
                    p["scope"] = self.p.detail["scope"].clone()
                }
                self.confirm(
                    format!("{cmd}? Wait for the writer receipt before editing files externally."),
                    "memory_change",
                    p,
                )
            }
            "Edit value" | "Forget" | "Stop using" | "Undo latest change"
                if !self.p.detail.is_null() =>
            {
                let v = &self.p.detail;
                let doc = field(v, "source_type") == "doc";
                let a = match cmd {
                    "Edit value" if doc => "doc_put",
                    "Edit value" => "put",
                    "Forget" if doc => "doc_forget",
                    "Forget" => "forget",
                    "Stop using" => "suppress",
                    _ => "undo",
                };
                let mut p = json!({"action":a,"scope":v["scope"],"expected_revision":v["revision"],"operation_id":id(),"reason":"Explicit action in owner panel"});
                for k in ["key", "doc_ref", "heading_key", "category"] {
                    if !v[k].is_null() {
                        p[k] = v[k].clone()
                    }
                }
                let summary = format!(
                    "{cmd}: {} · revision {}. Check the writer receipt for the actual change.",
                    label(v),
                    v["revision"]
                );
                if cmd == "Edit value" {
                    if let Some(body) = v["text"].as_str() {
                        self.overlay = Some(Overlay::Edit(summary, p, body.into()))
                    } else {
                        self.notices = "Full source unavailable; not editing a snippet.".into()
                    }
                } else {
                    self.confirm(summary, "memory_change", p)
                }
            }
            _ => {}
        }
    }
    pub(in crate::ui) fn confirm(&mut self, title: String, method: &'static str, p: Value) {
        self.overlay = Some(Overlay::Confirm(
            title,
            Call {
                route: Route::Action,
                method,
                params: p,
            },
        ))
    }
}
