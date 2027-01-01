//! A task's timer rows, with controls pinned to the row actually shown to the user.
use super::{executor::stamp, model::*};
use serde_json::{Value, json};

fn caption(row: &Value) -> String {
    let spec = serde_json::from_str::<Value>(field(row, "spec")).unwrap_or(Value::Null);
    let when = match field(&spec, "mode") {
        "once" => format!("Once · {} local", stamp(&spec["at"]).unwrap_or_default()),
        "interval" => format!("Every {}s", spec["interval_seconds"]),
        mode @ ("daily" | "weekly") => {
            let prefix = if mode == "weekly" {
                let day = spec["weekday"]
                    .as_u64()
                    .and_then(|n| {
                        ["", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"].get(n as usize)
                    })
                    .copied()
                    .unwrap_or("?");
                format!("Weekly {day}")
            } else {
                "Daily".into()
            };
            format!(
                "{prefix} {} {}",
                field(&spec, "local_time"),
                field(&spec, "timezone")
            )
        }
        _ => "Unknown schedule".into(),
    };
    let effect = serde_json::from_str::<Value>(field(row, "action")).unwrap_or(Value::Null);
    let kind = match field(&effect, "kind") {
        "notify" => format!("Notify {} · ", field(&effect["target"], "kind")),
        "execute" => "Execute · ".into(),
        _ => String::new(),
    };
    format!(
        "#{} · {kind}{when}",
        field(row, "id").chars().take(8).collect::<String>()
    )
}
pub(super) fn summary(row: &Value) -> String {
    let state = if row["end_requested"] == 1 {
        "ended"
    } else if row["enabled"] == 1 {
        "active"
    } else {
        "inactive"
    };
    let mut result = format!("{} · {state}", caption(row));
    for (field, label) in [
        ("next_due_at", "next"),
        ("last_checked_at", "checked"),
        ("end_at", "until"),
    ] {
        if let Some(t) = stamp(&row[field]) {
            result.push_str(&format!(" · {label} {t} local"));
        }
    }
    if let Some(outcome) = row["last_outcome"].as_str() {
        result.push_str(&format!(" · {outcome}"));
    }
    result
}
impl App {
    pub(super) fn choose_schedule(&mut self, action: &str) {
        let (rows, task, revision) = match &self.p.view {
            View::Detail(task) => {
                let Some(rows) = self.p.detail["schedules"].as_array() else {
                    return;
                };
                (rows.clone(), json!(task), self.p.detail["revision"].clone())
            }
            View::Work if self.p.filter == Filter::Scheduled => {
                let Some(row) = self.p.selection() else {
                    return;
                };
                (
                    vec![row.clone()],
                    row["task_id"].clone(),
                    row["task_revision"].clone(),
                )
            }
            _ => return,
        };
        let verb = action.trim_end_matches("_schedule");
        let entries: Vec<_> = rows
            .iter()
            .filter(|row| {
                row["actions"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|s| s == action))
            })
            .map(|row| {
                MenuEntry::Schedule(
                    format!("{verb} {}", caption(row)),
                    json!({
                        "task_id":task,"schedule_id":row["id"],"expected_epoch":row["epoch"],
                        "expected_revision":revision,"action":action
                    }),
                )
            })
            .collect();
        if !entries.is_empty() {
            self.overlay = Some(Overlay::Menu(entries, 0));
        }
    }
}
