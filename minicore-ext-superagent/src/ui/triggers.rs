//! Inspect the owner-approved definition; an adapter's event and a UI selection carry no grant.
use super::model::*;
use crate::common::id;
use serde_json::{Value, json};

fn on(v: &Value) -> bool {
    *v == true || *v == 1
}
fn state(row: &Value) -> &'static str {
    if on(&row["revoked"]) {
        "revoked"
    } else if on(&row["enabled"]) {
        "enabled"
    } else {
        "paused"
    }
}
fn effect(row: &Value) -> Value {
    serde_json::from_str(field(row, "action")).unwrap_or_default()
}
fn action(e: &Value) -> String {
    match field(e, "kind") {
        "execute" => format!(
            "Execute Task (approved revision {})",
            e["approved_revision"]
        ),
        "notify" => format!("Notify {}", field(&e["target"], "kind")),
        _ => "Unknown action".into(),
    }
}
pub(super) fn caption(row: &Value) -> String {
    format!(
        "  {} · {} · {}",
        state(row),
        field(row, "source_id"),
        action(&effect(row))
    )
}
pub(super) fn details(row: &Value) -> String {
    let e = effect(row);
    let mut text = format!(
        "{}\nTrigger ID: {}\nSource: {}\nState: {} · epoch {}\nAction: {}\nTask: {}\nLast outcome: {}",
        label(row),
        identity(row),
        field(row, "source_id"),
        state(row),
        row["epoch"],
        action(&e),
        row["task_id"].as_str().unwrap_or("none"),
        row["last_outcome"].as_str().unwrap_or("none recorded"),
    );
    if row["task_status"] == "cancelled" || row["task_status"] == "done" {
        text.push_str("\nLinked task is closed.");
    } else if e["kind"] == "execute" && e["approved_revision"] != row["task_revision"] {
        text.push_str("\nTask changed; owner must approve the current revision.");
    }
    for (key, val) in [
        ("Worker", field(&e["target"], "session_id")),
        ("Message", field(&e, "message")),
        ("Description", field(row, "description")),
    ] {
        if !val.is_empty() {
            text.push_str(&format!("\n{key}: {val}"));
        }
    }
    text
}
pub(super) fn options(row: &Value) -> Vec<&'static str> {
    let mut opts = vec!["Trigger details"];
    if row["task_id"].is_string() {
        opts.push("Open task");
    }
    if !on(&row["revoked"]) && row["epoch"].as_u64().is_some() {
        if on(&row["enabled"]) {
            opts.push("Pause trigger");
        } else {
            let e = effect(row);
            if row["task_status"] != "cancelled"
                && row["task_status"] != "done"
                && (e["kind"] != "execute" || e["approved_revision"] == row["task_revision"])
            {
                opts.push("Resume trigger");
            }
        }
        opts.push("Revoke trigger");
    }
    opts
}
impl App {
    pub(super) fn trigger_command(&mut self, cmd: &str) {
        let Some(row) = self.p.selection() else {
            return;
        };
        if self.p.fault.is_some() || !options(row).contains(&cmd) {
            return;
        }
        match cmd {
            "Open task" => {
                if let Some(t) = row["task_id"].as_str() {
                    self.enter(View::Detail(t.into()));
                }
            }
            "Trigger details" => {
                self.overlay = Some(Overlay::Info("External trigger".into(), details(row)))
            }
            _ => {
                let action = match cmd {
                    "Pause trigger" => "pause",
                    "Resume trigger" => "resume",
                    "Revoke trigger" => "revoke",
                    _ => return,
                };
                let params = json!({"action":action,"trigger_id":row["id"],"expected_epoch":row["epoch"],"operation_id":id()});
                let note = if action == "revoke" {
                    "This cannot be undone. "
                } else {
                    ""
                };
                self.confirm(format!("{cmd}: {}?\nTrigger ID: {}\nSource: {}\n{note}Only this trigger changes, not the task or other automations.", label(row), identity(row),field(row,"source_id")), "trigger_action", params);
            }
        }
    }
}
