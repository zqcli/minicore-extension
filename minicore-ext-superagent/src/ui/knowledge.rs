//! Knowledge review and change metadata for the owner-facing panel.
use super::model::*;
use serde_json::Value;

pub(super) fn proposal_matches(v: &Value) -> bool {
    v["current_revision"] == v["proposal"]["observed_revision"]
        && v["current_section"] == v["proposal"]["observed_section"]
}
pub(super) fn proposal_text(v: &Value) -> String {
    let p = &v["proposal"];
    if v["status"] != "review_required" {
        return format!(
            "{} · candidate history\n{} / {}\nScope: {}\n\n{}\nReport {}",
            field(v, "status"),
            field(v, "doc_ref"),
            field(v, "heading_key"),
            field(v, "scope"),
            field(&v["candidate"], "claim"),
            field(v, "report_id")
        );
    }
    let conflict = if proposal_matches(v) {
        ""
    } else {
        "\nBase changed. Request a fresh proposal before applying.\n"
    };
    let current = if v["current_section"].is_null() {
        "[no current section]"
    } else {
        field(v, "current_section")
    };
    let retired = p["change"] == "deprecate";
    let after = if retired {
        "[Retired: stop current recall; retain the historical section]"
    } else if p["target_section"].is_null() {
        "[no section proposed]"
    } else {
        field(p, "target_section")
    };
    format!(
        "{} · {}\n{} / {}\nScope: {} · current revision {}{conflict}\n\nBEFORE (CURRENT)\n{}\n\n{}\n{}\n\nREASON\n{}\n\nEVIDENCE\n{}\nReport {}\n\nPress a for available actions.",
        field(v, "status"),
        if retired {
            "retirement awaits approval"
        } else {
            "not active until saved"
        },
        field(v, "doc_ref"),
        field(v, "heading_key"),
        field(v, "scope"),
        v["current_revision"],
        current,
        if retired {
            "AFTER (RETIREMENT)"
        } else {
            "AFTER (PROPOSED)"
        },
        after,
        field(p, "reason"),
        strval(&p["evidence"]),
        field(v, "report_id")
    )
}
impl App {
    pub(super) fn memory_last_change(&self) -> Option<&Value> {
        self.p.detail["maintenance_summary"]["last_change"]
            .as_object()
            .map(|_| &self.p.detail["maintenance_summary"]["last_change"])
    }
}
