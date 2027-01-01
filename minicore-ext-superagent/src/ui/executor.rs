//! Read-only executor and maintenance projections. No inferred activity or task control.
use super::model::*;
use serde_json::Value;

pub(super) fn online(a: &App) -> bool {
    a.offline.is_none() && a.status.as_ref().is_none_or(|v| v["host_ready"] == true)
}
pub(super) fn native_available(a: &App, row: &Value) -> bool {
    online(a) && row["is_live"] == true && row["native_available"] == true
}
pub(super) fn can_inspect(a: &App, row: &Value) -> bool {
    row["execution_id"].is_string()
        && (native_available(a, row) && row["turn_id"].is_string()
            || online(a) && row["role"] == "command")
}
pub(super) fn executor_label(row: &Value) -> String {
    let role = match field(row, "role") {
        "router" => "Router",
        "worker" => "Worker",
        "helper" => "Helper",
        "maintenance" => "Maintenance",
        "command" => "Command",
        _ => "Executor",
    };
    let subject = ["task_title", "agent_id"]
        .iter()
        .map(|k| field(row, k))
        .find(|v| !v.is_empty());
    subject.map_or_else(|| role.into(), |v| format!("{role} · {v}"))
}
pub(super) fn executor_state(a: &App, row: &Value) -> String {
    if !online(a) || row["is_live"] != true {
        return "Unknown".into();
    }
    match field(row, "state") {
        "running" => "Running".into(),
        "queued" => "Queued".into(),
        "waiting" | "waiting_input" => "Waiting".into(),
        "paused" => "Paused".into(),
        "blocked" => "Blocked".into(),
        "idle" => "Idle".into(),
        "" | "unknown" => "Unknown".into(),
        v => v.replace('_', " "),
    }
}
pub(super) fn stamp(v: &Value) -> Option<String> {
    let t = jiff::Timestamp::from_millisecond(v.as_i64()?).ok()?;
    Some(
        t.to_zoned(jiff::tz::TimeZone::system())
            .strftime("%m-%d %H:%M")
            .to_string(),
    )
}
pub(super) fn executor_detail(a: &App, row: &Value) -> String {
    let mut parts = vec![executor_label(row), executor_state(a, row)];
    if let Some(t) = stamp(&row["last_seen_at"]) {
        parts.push(format!("Last seen {t}"))
    } else if executor_state(a, row) == "Unknown" {
        parts.push("Last seen unavailable".into())
    }
    if let Some(session) = row["session_id"].as_str() {
        parts.push(format!("Native session: {session}"))
    }
    parts.push(if row["role"] == "command" {
        "Local script execution; no native Agent session.".into()
    } else if native_available(a, row) {
        "F6 → native MiniCore to observe this session (ID above).".into()
    } else {
        "Native observation unavailable. F6 returns to MiniCore.".into()
    });
    for (k, title) in [
        ("agent_id", "Agent"),
        ("scope", "Scope"),
        ("task_id", "Task"),
        ("source_event_id", "Original message"),
        ("execution_id", "Execution"),
        ("turn_id", "Turn"),
        ("latest_report_id", "Latest report"),
    ] {
        if let Some(value) = row[k].as_str().filter(|v| !v.is_empty()) {
            parts.push(format!("{title}: {value}"))
        }
    }
    if let Some(t) = stamp(&row["latest_report_at"]) {
        parts.push(format!("Report time: {t}"))
    }
    if let Some(summary) = row["latest_report_summary"].as_str() {
        parts.push(summary.into())
    }
    parts.join("\n")
}
impl App {
    pub(super) fn inspect_executor(&mut self, row: &Value) {
        if can_inspect(self, row) {
            self.enter(View::Inspect(field(row, "execution_id").into()))
        } else {
            self.executor_info(row)
        }
    }
    pub(super) fn executor_info(&mut self, row: &Value) {
        self.overlay = Some(Overlay::Info(
            "Executor · read-only".into(),
            executor_detail(self, row),
        ))
    }
}
