//! Pure-data UI snapshots and background data/IPC worker thread.
//!
//! The rendering path never touches SQLite, IPC sockets, or the filesystem.
//! All reads and IPC calls execute either via [`DataWorker`] in a dedicated
//! background thread or via the pure synchronous helpers ([`load_snapshot`],
//! [`execute_request`]) used by deterministic tests.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use jiff::tz::TimeZone;
use minicore_ui_kit::theme::Styles;
use minicore_ui_kit::wrap;
use ratatui::text::Span;
use serde_json::Value;

use crate::ipc::ChatClient;
use crate::store::{
    BoardColumn, BoardProjectSummary, BoardSnapshot, ChatMessage, DirectMessage, MemoryRow,
    ReadOnlyLedger, ReportRow, TaskCounts, TaskDossier, TaskFlowRow, ThreadSummaryRow,
    ThreadWorkflowDetail, UserRequestRow, WorkflowStepRow,
};

/// Top-level workspace modes (`Threads` │ `Board`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UiMode {
    Threads,
    Board,
}

impl UiMode {
    pub const ALL: [Self; 2] = [Self::Threads, Self::Board];

    pub fn label(self) -> &'static str {
        match self {
            Self::Threads => "Threads",
            Self::Board => "Board",
        }
    }

    pub fn next(self) -> Self {
        match self {
            Self::Threads => Self::Board,
            Self::Board => Self::Threads,
        }
    }

    pub fn prev(self) -> Self {
        match self {
            Self::Threads => Self::Board,
            Self::Board => Self::Threads,
        }
    }
}

/// Live model and token telemetry observed from a session.
/// Unknown metrics stay `None` and are never forged as zero.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContextTelemetry {
    pub model: Option<String>,
    pub reasoning: Option<String>,
    pub used_tokens: Option<u64>,
    pub window_tokens: Option<u64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub provider_input_tokens: Option<u64>,
    pub provider_output_tokens: Option<u64>,
}

impl ContextTelemetry {
    pub fn from_json(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        let pick_str = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let pick_u64 = |k: &str| obj.get(k).and_then(Value::as_u64);
        let ctx = Self {
            model: pick_str("model"),
            reasoning: pick_str("reasoning"),
            used_tokens: pick_u64("used_tokens"),
            window_tokens: pick_u64("window_tokens"),
            input_tokens: pick_u64("input_tokens").or_else(|| pick_u64("latest_prompt_tokens")),
            output_tokens: pick_u64("output_tokens")
                .or_else(|| pick_u64("latest_generated_tokens")),
            cache_read_tokens: pick_u64("cache_read_tokens"),
            cache_write_tokens: pick_u64("cache_write_tokens"),
            reasoning_tokens: pick_u64("reasoning_tokens"),
            provider_input_tokens: pick_u64("provider_input_tokens"),
            provider_output_tokens: pick_u64("provider_output_tokens"),
        };
        if ctx.model.is_none()
            && ctx.reasoning.is_none()
            && ctx.used_tokens.is_none()
            && ctx.window_tokens.is_none()
            && ctx.input_tokens.is_none()
            && ctx.output_tokens.is_none()
            && ctx.cache_read_tokens.is_none()
            && ctx.cache_write_tokens.is_none()
            && ctx.provider_input_tokens.is_none()
            && ctx.provider_output_tokens.is_none()
        {
            return None;
        }
        Some(ctx)
    }

    pub fn pct(&self) -> Option<f64> {
        let used = self.used_tokens?;
        let window = self.window_tokens.filter(|&w| w > 0)?;
        Some((used as f64 / window as f64) * 100.0)
    }

    pub fn model_reasoning(&self) -> Option<String> {
        match (&self.model, &self.reasoning) {
            (Some(m), Some(r)) => Some(format!("{m}/{r}")),
            (Some(m), None) => Some(m.clone()),
            (None, Some(r)) => Some(r.clone()),
            (None, None) => None,
        }
    }
}

/// Cumulative session token usage & prompt cache hit-rate summary returned by
/// `inspect_session` (`usage_summary`). Absent (`None`) when no authoritative
/// usage data exists — never forged as zero.
#[derive(Clone, Debug, Default)]
pub struct UsageSummary {
    pub requests: u64,
    pub input_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub total_input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub cache_hit_pct: Option<f64>,
    pub complete: bool,
}

impl PartialEq for UsageSummary {
    fn eq(&self, other: &Self) -> bool {
        let norm = |v: Option<f64>| {
            v.map(|x| {
                if x == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    x.to_bits()
                }
            })
        };
        self.requests == other.requests
            && self.input_tokens == other.input_tokens
            && self.cache_read_tokens == other.cache_read_tokens
            && self.cache_write_tokens == other.cache_write_tokens
            && self.total_input_tokens == other.total_input_tokens
            && self.output_tokens == other.output_tokens
            && self.reasoning_tokens == other.reasoning_tokens
            && norm(self.cache_hit_pct) == norm(other.cache_hit_pct)
            && self.complete == other.complete
    }
}

impl Eq for UsageSummary {}

impl UsageSummary {
    pub fn from_json(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        let pick_u64 = |k: &str| obj.get(k).and_then(Value::as_u64).unwrap_or(0);
        let summary = Self {
            requests: pick_u64("requests"),
            input_tokens: pick_u64("input_tokens"),
            cache_read_tokens: pick_u64("cache_read_tokens"),
            cache_write_tokens: pick_u64("cache_write_tokens"),
            total_input_tokens: pick_u64("total_input_tokens"),
            output_tokens: pick_u64("output_tokens"),
            reasoning_tokens: pick_u64("reasoning_tokens"),
            cache_hit_pct: obj
                .get("cache_hit_pct")
                .and_then(Value::as_f64)
                .filter(|v| v.is_finite()),
            complete: obj
                .get("complete")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        };
        let all_tokens_zero = summary.input_tokens == 0
            && summary.cache_read_tokens == 0
            && summary.cache_write_tokens == 0
            && summary.total_input_tokens == 0
            && summary.output_tokens == 0
            && summary.reasoning_tokens == 0;
        if summary.requests == 0 || all_tokens_zero {
            return None;
        }
        Some(summary)
    }
}

/// Native 10-frame Braille spinner matching `minicore-tui/src/ui/status/working.rs`.
pub const SPINNER_FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

/// Spinner frame duration in milliseconds (`80ms/frame`, 12.5 FPS, matching `minicore-tui`).
pub const SPINNER_FRAME_MS: u64 = 80;

/// Returns the current Braille spinner glyph derived from `elapsed_ms`.
pub fn spinner_glyph(elapsed_ms: u64) -> &'static str {
    let frame = (elapsed_ms / SPINNER_FRAME_MS) as usize;
    SPINNER_FRAMES[frame % SPINNER_FRAMES.len()]
}

/// Whole elapsed minutes (`0m`, `12m`, `1h5m`), matching `minicore-tui`.
pub fn format_elapsed_minutes(started_at_ms: i64, now_ms: i64) -> String {
    let secs = now_ms.saturating_sub(started_at_ms).max(0) / 1000;
    let mins = secs / 60;
    if mins >= 60 {
        format!("{}h{}m", mins / 60, mins % 60)
    } else {
        format!("{mins}m")
    }
}

fn format_clock_hms(ms: i64, tz: &TimeZone) -> Option<String> {
    if ms <= 0 {
        return None;
    }
    let ts = jiff::Timestamp::from_millisecond(ms).ok()?;
    Some(ts.to_zoned(tz.clone()).strftime("%H:%M:%S").to_string())
}

/// Builds the 3-tier working activity line aligned 1:1 with
/// `minicore-tui/src/ui/status/working.rs`:
/// - Spinner glyph in `styles.accent()`
/// - Lead label (`Router` / `Working`) in `styles.dim()`
/// - All trailing details (` · HH:MM:SS · 0m · running <tool> · N tools`) in `styles.meta()`
#[allow(clippy::too_many_arguments)]
pub fn build_working_spans(
    spinner: &str,
    lead: &str,
    activity: Option<&str>,
    fallback_detail: Option<&str>,
    tool_count: Option<i64>,
    turn_started_at: Option<i64>,
    now_ms: i64,
    tz: &TimeZone,
    styles: Styles,
) -> Vec<Span<'static>> {
    let mut spans = vec![
        Span::styled(format!("{spinner} "), styles.accent()),
        Span::styled(lead.to_owned(), styles.dim()),
    ];
    if let Some(started) = turn_started_at.filter(|&ts| ts > 0) {
        let elapsed = format_elapsed_minutes(started, now_ms);
        if let Some(hms) = format_clock_hms(started, tz) {
            spans.push(Span::styled(format!(" · {hms} · {elapsed}"), styles.meta()));
        } else {
            spans.push(Span::styled(format!(" · {elapsed}"), styles.meta()));
        }
    }
    let detail = activity
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| fallback_detail.map(str::trim).filter(|s| !s.is_empty()));
    if let Some(text) = detail {
        spans.push(Span::styled(
            format!(" · {}", wrap::sanitize(text)),
            styles.meta(),
        ));
    }
    if let Some(count) = tool_count.filter(|&c| c > 0) {
        let label = if count == 1 {
            " · 1 tool".to_owned()
        } else {
            format!(" · {count} tools")
        };
        spans.push(Span::styled(label, styles.meta()));
    }
    spans
}

/// Formats a unified live activity label combining role prefix, active step/tool,
/// tool count, and elapsed whole minutes, e.g.:
/// - `Router · running superagent_task · 0m`
/// - `Router · Model request · 0m`
/// - `Router · running agent · 2 tools · 1m`
/// - `Working · running bash · 0m`
///
/// When `activity` is absent, falls back cleanly to `fallback` (appending tool
/// count and elapsed minutes if available).
pub fn format_live_activity_label(
    activity: Option<&str>,
    fallback: &str,
    tool_count: Option<i64>,
    turn_started_at: Option<i64>,
    now_ms: i64,
) -> String {
    let clean_act = activity.map(str::trim).filter(|s| !s.is_empty());
    let mut parts: Vec<String> = Vec::new();
    if let Some(act) = clean_act {
        let lead = fallback.split(" · ").next().unwrap_or(fallback).trim();
        if !lead.is_empty() && !act.starts_with(lead) {
            parts.push(lead.to_owned());
        }
        parts.push(act.to_owned());
    } else if !fallback.trim().is_empty() {
        parts.push(fallback.trim().to_owned());
    }
    if let Some(count) = tool_count.filter(|&c| c > 0) {
        if count == 1 {
            parts.push("1 tool".to_owned());
        } else {
            parts.push(format!("{count} tools"));
        }
    }
    if let Some(started) = turn_started_at.filter(|&ts| ts > 0) {
        parts.push(format_elapsed_minutes(started, now_ms));
    }
    parts.join(" · ")
}

/// Determines whether a Worker or Helper session is actively executing a turn on
/// the Host (distinct from merely holding a live assignment while sitting `idle`).
pub fn is_session_busy(
    host_status: Option<&str>,
    live_activity: Option<&str>,
    assignment_status: &str,
) -> bool {
    if live_activity.is_some_and(|a| !a.trim().is_empty()) {
        return true;
    }
    match host_status.map(str::trim).filter(|s| !s.is_empty()) {
        Some(hs) => matches!(
            hs.to_ascii_lowercase().as_str(),
            "busy" | "running" | "active" | "working" | "routing"
        ),
        None => matches!(
            assignment_status,
            "pending" | "bound" | "running" | "dispatched"
        ),
    }
}

/// Per-session live overlay merged from IPC `status`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionLiveOverlay {
    pub host_status: Option<String>,
    pub last_outcome: Option<String>,
    pub live_activity: Option<String>,
    pub turn_started_at: Option<i64>,
    pub tool_count: Option<i64>,
    pub active_turn_id: Option<String>,
    pub direct_chat_capable: Option<bool>,
    pub session_live: Option<bool>,
    pub context: Option<ContextTelemetry>,
    pub context_error: Option<String>,
}

/// Returns `true` when `step_turn_id` and `overlay.active_turn_id` are both
/// populated and differ, indicating the session overlay describes another Turn
/// and must not be attached to this step's running state or telemetry.
pub fn overlay_turn_conflicts(step_turn_id: Option<&str>, overlay: &SessionLiveOverlay) -> bool {
    let Some(st) = step_turn_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let Some(at) = overlay
        .active_turn_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    st != at
}

/// Drift between configured Router model/reasoning and the currently bound Router session.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RouterConfigDrift {
    pub configured_model: String,
    pub configured_reasoning: Option<String>,
    pub session_model: String,
    pub session_reasoning: Option<String>,
}

impl RouterConfigDrift {
    pub fn from_json(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        let pick_str = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let configured_model = pick_str("configured_model")?;
        let session_model = pick_str("session_model")?;
        Some(Self {
            configured_model,
            configured_reasoning: pick_str("configured_reasoning"),
            session_model,
            session_reasoning: pick_str("session_reasoning"),
        })
    }

    pub fn session_label(&self) -> String {
        match self.session_reasoning.as_deref() {
            Some(r) => format!("{}/{r}", self.session_model),
            None => self.session_model.clone(),
        }
    }

    pub fn configured_label(&self) -> String {
        match self.configured_reasoning.as_deref() {
            Some(r) => format!("{}/{r}", self.configured_model),
            None => self.configured_model.clone(),
        }
    }

    pub fn format_alert(&self) -> String {
        format!(
            "⚠ Router session uses {} · config is {} (recreate/rebind Router session to apply)",
            self.session_label(),
            self.configured_label()
        )
    }

    pub fn format_compact_alert(&self) -> String {
        format!(
            "⚠ Router drift: {} ≠ {}",
            self.session_label(),
            self.configured_label()
        )
    }
}

/// Outdated Worker Host session detected by IPC `status` (`worker_config_drifts`).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkerConfigDrift {
    pub session_id: String,
    pub agent_id: String,
    pub task_id: String,
    pub assignment_id: String,
    #[serde(default)]
    pub missing_tools: Vec<String>,
    #[serde(default)]
    pub extra_tools: Vec<String>,
    pub session_model: Option<String>,
    pub configured_model: Option<String>,
    #[serde(default = "default_drift_rotatable")]
    pub rotatable: bool,
}

fn default_drift_rotatable() -> bool {
    true
}

impl Default for WorkerConfigDrift {
    fn default() -> Self {
        Self {
            session_id: String::new(),
            agent_id: String::new(),
            task_id: String::new(),
            assignment_id: String::new(),
            missing_tools: Vec::new(),
            extra_tools: Vec::new(),
            session_model: None,
            configured_model: None,
            rotatable: true,
        }
    }
}

impl WorkerConfigDrift {
    pub fn from_json(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        let pick_str = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let session_id = pick_str("session_id").unwrap_or_default();
        let agent_id = pick_str("agent_id")
            .or_else(|| pick_str("worker_profile"))
            .unwrap_or_default();
        let task_id = pick_str("task_id").unwrap_or_default();
        let assignment_id = pick_str("assignment_id").unwrap_or_default();
        if session_id.is_empty() && assignment_id.is_empty() {
            return None;
        }
        let parse_tools = |k: &str| {
            obj.get(k)
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        };
        let missing_tools = parse_tools("missing_tools");
        let extra_tools = parse_tools("extra_tools");
        let rotatable = obj
            .get("rotatable")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        Some(Self {
            session_id,
            agent_id,
            task_id,
            assignment_id,
            missing_tools,
            extra_tools,
            session_model: pick_str("session_model"),
            configured_model: pick_str("configured_model"),
            rotatable,
        })
    }

    pub fn reason_summary(&self) -> String {
        let mut parts = Vec::new();
        if !self.missing_tools.is_empty() {
            parts.push(format!("missing {}", self.missing_tools.join(", ")));
        }
        if !self.extra_tools.is_empty() {
            parts.push(format!("extra {}", self.extra_tools.join(", ")));
        }
        if let (Some(sm), Some(cm)) = (&self.session_model, &self.configured_model)
            && !sm.eq_ignore_ascii_case(cm)
            && !cm.eq_ignore_ascii_case("default")
        {
            parts.push(format!("model {sm} ≠ {cm}"));
        }
        if parts.is_empty() {
            "config changed".to_owned()
        } else {
            parts.join(" · ")
        }
    }
}

/// Resolves an agent ID via `agent_names` (`sa-worker`, `sa-helper`, …),
/// falling back to `agent #<short>` for opaque host IDs when unknown.
pub fn format_agent_label(agent_names: &HashMap<String, String>, agent_id: &str) -> String {
    let trimmed = agent_id.trim();
    if let Some(name) = agent_names.get(trimmed).filter(|s| !s.trim().is_empty()) {
        return name.clone();
    }
    if trimmed.is_empty() {
        return "agent".to_owned();
    }
    let is_opaque = trimmed.len() >= 16 && trimmed.bytes().all(|b| b.is_ascii_alphanumeric());
    if is_opaque {
        let short: String = trimmed.chars().take(8).collect();
        format!("agent #{short}")
    } else {
        trimmed.to_owned()
    }
}

/// Live Router + dispatcher status parsed from IPC `status`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RouterStatus {
    pub connected: bool,
    pub error: Option<String>,
    pub router_session: Option<String>,
    pub router_state: Option<String>,
    pub router_live_activity: Option<String>,
    pub router_turn_started_at: Option<i64>,
    pub router_tool_count: Option<i64>,
    pub scheduler_ready: Option<bool>,
    pub helper_automation: bool,
    pub helper_agent_id: Option<String>,
    pub router_info_model: Option<String>,
    pub router_info_reasoning: Option<String>,
    pub router_context: Option<ContextTelemetry>,
    pub pending: i64,
    pub claimed: i64,
    pub user_unknown: i64,
    pub internal_unknown: i64,
    pub session_overlays: HashMap<String, SessionLiveOverlay>,
    pub agent_names: HashMap<String, String>,
    pub router_config_drift: Option<RouterConfigDrift>,
    pub worker_config_drifts: Vec<WorkerConfigDrift>,
}

impl RouterStatus {
    pub fn offline(error: String) -> Self {
        Self {
            connected: false,
            error: Some(error),
            ..Self::default()
        }
    }

    pub fn from_ipc_value(value: &Value) -> Self {
        let str_opt = |v: &Value| {
            v.as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let mut overlays = HashMap::new();
        for key in ["workers", "recent_workers", "helpers"] {
            if let Some(arr) = value[key].as_array() {
                for row in arr {
                    let Some(sid) = str_opt(&row["session_id"]) else {
                        continue;
                    };
                    let overlay = SessionLiveOverlay {
                        host_status: str_opt(&row["host_status"]),
                        last_outcome: str_opt(&row["last_outcome"]),
                        live_activity: str_opt(&row["live_activity"]),
                        turn_started_at: row["turn_started_at"].as_i64(),
                        tool_count: row["tool_count"].as_i64(),
                        active_turn_id: str_opt(&row["active_turn_id"]),
                        direct_chat_capable: row["direct_chat_capable"].as_bool(),
                        session_live: row["session_live"].as_bool(),
                        context: ContextTelemetry::from_json(&row["context"]),
                        context_error: str_opt(&row["context_error"]),
                    };
                    overlays.insert(sid, overlay);
                }
            }
        }
        if let Some(map) = value["sessions"]
            .as_object()
            .or_else(|| value["session_overlays"].as_object())
        {
            for (sid, row) in map {
                let sid_trim = sid.trim();
                if sid_trim.is_empty() {
                    continue;
                }
                let entry = overlays.entry(sid_trim.to_owned()).or_default();
                if let Some(v) = str_opt(&row["host_status"]) {
                    entry.host_status = Some(v);
                }
                if let Some(v) = str_opt(&row["last_outcome"]) {
                    entry.last_outcome = Some(v);
                }
                if let Some(v) = str_opt(&row["live_activity"]) {
                    entry.live_activity = Some(v);
                }
                if let Some(v) = row["turn_started_at"].as_i64() {
                    entry.turn_started_at = Some(v);
                }
                if let Some(v) = row["tool_count"].as_i64() {
                    entry.tool_count = Some(v);
                }
                if let Some(v) = str_opt(&row["active_turn_id"]) {
                    entry.active_turn_id = Some(v);
                }
                if let Some(v) = row["direct_chat_capable"].as_bool() {
                    entry.direct_chat_capable = Some(v);
                }
                if let Some(v) =
                    row["session_live"]
                        .as_bool()
                        .or_else(|| match row["lifecycle"].as_str() {
                            Some("open") => Some(true),
                            Some("closing" | "closed") => Some(false),
                            _ => None,
                        })
                {
                    entry.session_live = Some(v);
                }
                if let Some(ctx) = ContextTelemetry::from_json(&row["context"]) {
                    entry.context = Some(ctx);
                }
                if let Some(v) = str_opt(&row["context_error"]) {
                    entry.context_error = Some(v);
                }
            }
        }
        let info = &value["router_info"];
        let mut agent_names = HashMap::new();
        if let Some(map) = value["agent_profiles"]
            .as_object()
            .or_else(|| value["agent_names"].as_object())
        {
            for (k, v) in map {
                if let Some(name) = str_opt(v) {
                    agent_names.insert(k.clone(), name);
                }
            }
        }
        let router_config_drift = RouterConfigDrift::from_json(&value["router_config_drift"]);
        let worker_config_drifts = value["worker_config_drifts"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(WorkerConfigDrift::from_json)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let router_session = str_opt(&value["router_session"]);
        let router = router_session.as_ref().and_then(|sid| overlays.get(sid));
        Self {
            connected: true,
            error: str_opt(&value["status_error"])
                .or_else(|| str_opt(&value["scheduler_error"]))
                .or_else(|| str_opt(&value["wake_error"])),
            router_session,
            router_state: router
                .and_then(|o| o.host_status.clone())
                .or_else(|| str_opt(&value["router_state"])),
            router_live_activity: router
                .and_then(|o| o.live_activity.clone())
                .or_else(|| str_opt(&value["router_live_activity"])),
            router_turn_started_at: router
                .and_then(|o| o.turn_started_at)
                .or_else(|| value["router_turn_started_at"].as_i64()),
            router_tool_count: router
                .and_then(|o| o.tool_count)
                .or_else(|| value["router_tool_count"].as_i64()),
            scheduler_ready: value["scheduler_ready"]
                .as_bool()
                .or_else(|| value["scheduler_alive"].as_bool()),
            helper_automation: value["helper_automation"].as_bool().unwrap_or(false),
            helper_agent_id: str_opt(&value["helper_agent"]),
            router_info_model: str_opt(&info["model"]),
            router_info_reasoning: str_opt(&info["reasoning"]),
            router_context: ContextTelemetry::from_json(&value["router_context"]),
            pending: value["pending"].as_i64().unwrap_or(0),
            claimed: value["claimed"].as_i64().unwrap_or(0),
            user_unknown: value["user_unknown"].as_i64().unwrap_or(0),
            internal_unknown: value["internal_unknown"].as_i64().unwrap_or(0),
            session_overlays: overlays,
            agent_names,
            router_config_drift,
            worker_config_drifts,
        }
    }

    pub fn agent_display_name(&self, agent_id: &str) -> Option<&str> {
        self.agent_names.get(agent_id).map(String::as_str)
    }

    pub fn model_reasoning(&self) -> Option<String> {
        let model = self
            .router_context
            .as_ref()
            .and_then(|c| c.model.as_deref())
            .or(self.router_info_model.as_deref());
        let reasoning = self
            .router_context
            .as_ref()
            .and_then(|c| c.reasoning.as_deref())
            .or(self.router_info_reasoning.as_deref());
        match (model, reasoning) {
            (Some(m), Some(r)) => Some(format!("{m}/{r}")),
            (Some(m), None) => Some(m.to_owned()),
            (None, Some(r)) => Some(r.to_owned()),
            (None, None) => None,
        }
    }

    pub fn state_label(&self) -> &'static str {
        if !self.connected {
            return "offline";
        }
        if self
            .router_state
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("idle"))
        {
            return if self.pending > 0 { "queued" } else { "idle" };
        }
        if self.claimed > 0
            || self.router_live_activity.is_some()
            || (matches!(
                self.router_state.as_deref(),
                Some("running" | "routing" | "busy" | "active")
            ) && (self.pending > 0 || self.claimed > 0 || self.router_live_activity.is_some()))
        {
            "routing"
        } else if self.pending > 0 {
            "queued"
        } else {
            "idle"
        }
    }
}

/// Parsed entry from `ChatClient::inspect_session`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamItemKind {
    User {
        source: Option<String>,
        automation_id: Option<String>,
        agent_sender_name: Option<String>,
        agent_relation: Option<String>,
        agent_message_kind: Option<String>,
        text: String,
        state: Option<String>,
    },
    Assistant {
        model: Option<String>,
        text: String,
        reasoning: Option<String>,
        partial: bool,
    },
    ToolCall {
        name: String,
        summary: String,
        subject: Option<String>,
        args_preview: String,
        expanded_input: Option<String>,
        tool_call_id: Option<String>,
        outcome: Option<String>,
    },
    ToolResult {
        name: String,
        outcome: Option<String>,
        output_preview: String,
        stdout: Option<String>,
        stderr: Option<String>,
        exit_code: Option<i64>,
        command_status: Option<String>,
        error: Option<String>,
        output_lines: Option<u64>,
        duration_ms: Option<u64>,
        tool_call_id: Option<String>,
    },
    Compaction {
        text: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamItem {
    pub kind: StreamItemKind,
    pub position: Option<i64>,
    pub timestamp_ms: Option<i64>,
}

/// Live or delegated transcript of one Worker or Helper session.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionTranscript {
    pub kind: String,
    pub session_id: String,
    pub items: Vec<StreamItem>,
    pub next_cursor: Option<String>,
    pub context: Option<ContextTelemetry>,
    pub context_error: Option<String>,
    pub usage_summary: Option<UsageSummary>,
    pub host_status: Option<String>,
    pub live_activity: Option<String>,
    pub turn_started_at: Option<i64>,
    pub tool_count: Option<i64>,
    pub direct_chat_capable: Option<bool>,
    pub turn_settled: Option<bool>,
    pub source: Option<String>,
    pub notice: Option<String>,
    pub history_source: Option<String>,
    pub note: Option<String>,
    pub error: Option<String>,
}

impl SessionTranscript {
    pub fn from_ipc_value(kind: &str, session_id: &str, value: &Value) -> Self {
        let str_opt = |v: &Value| {
            v.as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let mut items = Vec::new();
        if let Some(arr) = value["items"].as_array() {
            for entry in arr {
                if let Some(parsed) = parse_stream_item(entry) {
                    items.push(parsed);
                }
            }
        }
        Self {
            kind: kind.to_owned(),
            session_id: session_id.to_owned(),
            items,
            next_cursor: str_opt(&value["next_cursor"]),
            context: ContextTelemetry::from_json(&value["context"]),
            context_error: str_opt(&value["context_error"]),
            usage_summary: UsageSummary::from_json(&value["usage_summary"]),
            host_status: str_opt(&value["host_status"]),
            live_activity: str_opt(&value["live_activity"]),
            turn_started_at: value["turn_started_at"].as_i64(),
            tool_count: value["tool_count"].as_i64(),
            direct_chat_capable: value["direct_chat_capable"].as_bool(),
            turn_settled: value["turn_settled"].as_bool(),
            source: str_opt(&value["source"]),
            notice: str_opt(&value["notice"]),
            history_source: str_opt(&value["history_source"]),
            note: str_opt(&value["note"]),
            error: str_opt(&value["error"]),
        }
    }
}

fn parse_timestamp_ms(value: &Value) -> Option<i64> {
    if let Some(ms) = value.as_i64() {
        return Some(ms);
    }
    value
        .as_str()
        .and_then(|text| text.parse::<jiff::Timestamp>().ok())
        .map(|ts| ts.as_millisecond())
}

fn parse_stream_item(value: &Value) -> Option<StreamItem> {
    let kind_str = value["kind"].as_str()?;
    let position = value["position"].as_i64();
    let timestamp_ms = parse_timestamp_ms(&value["timestamp"]);
    let str_opt = |v: &Value| {
        v.as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let raw_nonempty = |v: &Value| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned);
    let detail = &value["source_detail"];
    let kind = match kind_str {
        "user" => StreamItemKind::User {
            source: str_opt(&value["source"]),
            automation_id: str_opt(&value["automation_id"]),
            agent_sender_name: str_opt(&detail["agent_name"])
                .or_else(|| str_opt(&detail["role"]))
                .or_else(|| str_opt(&detail["source"]["agent_id"])),
            agent_relation: str_opt(&detail["relation"]),
            agent_message_kind: str_opt(&detail["message_kind"]),
            text: value["text"].as_str().unwrap_or_default().to_owned(),
            state: str_opt(&value["state"]),
        },
        "assistant" => StreamItemKind::Assistant {
            model: str_opt(&value["model"]),
            text: value["text"].as_str().unwrap_or_default().to_owned(),
            reasoning: str_opt(&value["reasoning"]),
            partial: value["partial"].as_bool().unwrap_or(false),
        },
        "tool_call" => {
            let name = str_opt(&value["tool_name"])
                .or_else(|| str_opt(&value["name"]))
                .unwrap_or_else(|| "tool".to_owned());
            let args_preview = value["args_preview"]
                .as_str()
                .or_else(|| value["args"].as_str())
                .or_else(|| value["text"].as_str())
                .unwrap_or_default()
                .to_owned();
            let summary = str_opt(&value["summary"]).unwrap_or_else(|| name.clone());
            StreamItemKind::ToolCall {
                name,
                summary,
                subject: str_opt(&value["subject"]),
                args_preview,
                expanded_input: raw_nonempty(&value["expanded_input"]),
                tool_call_id: str_opt(&value["tool_call_id"]),
                outcome: str_opt(&value["outcome"]),
            }
        }
        "tool_result" => {
            let name = str_opt(&value["tool_name"])
                .or_else(|| str_opt(&value["name"]))
                .unwrap_or_else(|| "tool".to_owned());
            let output_preview = value["output_preview"]
                .as_str()
                .or_else(|| value["text"].as_str())
                .unwrap_or_default()
                .to_owned();
            StreamItemKind::ToolResult {
                name,
                outcome: str_opt(&value["outcome"]),
                output_preview,
                stdout: value["stdout"].as_str().map(str::to_owned),
                stderr: value["stderr"].as_str().map(str::to_owned),
                exit_code: value["exit_code"].as_i64(),
                command_status: str_opt(&value["command_status"]),
                error: str_opt(&value["error"]),
                output_lines: value["output_lines"].as_u64(),
                duration_ms: value["duration_ms"].as_u64(),
                tool_call_id: str_opt(&value["tool_call_id"]),
            }
        }
        "compaction" | "external_compaction" => StreamItemKind::Compaction {
            text: value["text"].as_str().unwrap_or_default().to_owned(),
        },
        _ => return None,
    };
    Some(StreamItem {
        kind,
        position,
        timestamp_ms,
    })
}

/// Public chat history search hit returned by `ChatClient::search`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchHit {
    pub seq: i64,
    pub message_id: String,
    pub matched_id: String,
    pub matched_seq: i64,
    pub matched_user_seq: Option<i64>,
    pub matched_direction: String,
    pub user_excerpt: String,
    pub assistant_excerpt: String,
    pub timestamp_ms: i64,
    pub parent_user_seq: Option<i64>,
    pub parent_preview: Option<String>,
}

impl SearchHit {
    pub fn parse_list(value: &Value) -> Vec<Self> {
        let Some(items) = value["items"].as_array() else {
            return Vec::new();
        };
        items
            .iter()
            .filter_map(|item| {
                let message_id = item["message_id"].as_str()?.to_owned();
                let matched_id = item["matched_id"]
                    .as_str()
                    .unwrap_or(&message_id)
                    .to_owned();
                Some(Self {
                    seq: item["seq"].as_i64().unwrap_or(0),
                    message_id,
                    matched_id,
                    matched_seq: item["matched_seq"]
                        .as_i64()
                        .or_else(|| item["seq"].as_i64())
                        .unwrap_or(0),
                    matched_user_seq: item["matched_user_seq"].as_i64(),
                    matched_direction: item["matched_direction"]
                        .as_str()
                        .unwrap_or("user")
                        .to_owned(),
                    user_excerpt: item["user"].as_str().unwrap_or_default().to_owned(),
                    assistant_excerpt: item["assistant"].as_str().unwrap_or_default().to_owned(),
                    timestamp_ms: item["timestamp_ms"].as_i64().unwrap_or(0),
                    parent_user_seq: item["parent_user_seq"].as_i64(),
                    parent_preview: item["parent_preview"].as_str().map(str::to_owned),
                })
            })
            .collect()
    }
}

/// Successful send acknowledgement from Router, Worker, or Helper.
#[derive(Clone, Debug)]
pub struct SendAck {
    pub delivery: String,
    pub user_seq: Option<i64>,
    pub session_id: Option<String>,
    pub message_id: String,
}

/// Classifies an IPC send failure into an explicit server business rejection
/// (safe to restore back into the Composer draft) vs. an unconfirmed/uncertain
/// failure (must retain the original UUID in `local_unconfirmed` for manual
/// idempotent retry).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendFailureKind {
    Rejected,
    Unconfirmed,
}

/// Classifies a `ChatClient` send error string. Defaults fail-safe to
/// [`SendFailureKind::Unconfirmed`] whenever acceptance on the server cannot be
/// ruled out with certainty.
pub fn classify_send_error(err: &str) -> SendFailureKind {
    let lower = err.to_ascii_lowercase();
    let uncertain_or_transport = [
        "timeout",
        "timed out",
        "incomplete chat ipc",
        "invalid local chat endpoint",
        "invalid chat ipc frame",
        "invalid chat ipc response",
        "connection refused",
        "connection reset",
        "connection aborted",
        "connection closed",
        "connection closing",
        "broken pipe",
        "eof",
        "end of file",
        "would block",
        "temporarily unavailable",
        "interrupted",
        "no such file",
        "os error",
        "unconfirmed",
        "not confirmed",
        "uncertain",
        "in progress",
        "no replay",
        "database is locked",
        "sqlite_busy",
    ];
    if uncertain_or_transport
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return SendFailureKind::Unconfirmed;
    }

    let explicit_rejection = [
        "requires automation grant",
        "not granted",
        "assignment not available",
        "worker assignment changed",
        "worker is not ready on this host",
        "direct session binding changed",
        "invalid direct target",
        "helper does not belong to the current host",
        "unknown worker session",
        "unknown worker",
        "unknown helper session",
        "unknown target",
        "extension not ready",
        "no helper configured",
        "forbidden",
        "permission denied",
        "denied",
        "unauthorized",
        "authentication failed",
        "not found",
        "invalid message_id",
        "invalid text",
        "invalid target",
        "invalid parameter",
        "invalid chat ipc parameters",
        "invalid thread_id",
        "invalid reply_to",
        "cannot resolve quoted message thread",
        "project prefix conflicts with quoted message thread",
        "quoted message belongs to a different thread",
        "message id already used with different input",
        "read-only",
        "too large",
        "rejected",
        "already dismissed",
        "already closed",
        "already ended",
        "session closed",
        "call identity reused",
    ];
    if explicit_rejection
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return SendFailureKind::Rejected;
    }

    SendFailureKind::Unconfirmed
}

/// Returns the display priority bucket for a Thread in the `Threads` inbox:
/// `0` = needs your attention (`needs_you`),
/// `1` = actively running (`active`),
/// `2` = pinned,
/// `3` = recent / completed.
pub fn thread_priority_bucket(thread: &ThreadSummaryRow) -> u8 {
    if thread.needs_you {
        0
    } else if thread.active {
        1
    } else if thread.pinned {
        2
    } else {
        3
    }
}

/// Picks the highest-priority Thread ID matching the top visible row in `Threads`
/// (preserving the existing relative order within the same bucket).
pub fn first_priority_thread_id(threads: &[ThreadSummaryRow]) -> Option<&str> {
    (0u8..=3)
        .find_map(|bucket| threads.iter().find(|t| thread_priority_bucket(t) == bucket))
        .map(|t| t.id.as_str())
}

/// Maximum number of simultaneously expanded session transcripts fetched per refresh.
pub const MAX_INSPECT_TARGETS: usize = 6;

/// Bounded LRU capacity for settled historical transcripts retained in memory.
pub const MAX_TRANSCRIPT_CACHE_ENTRIES: usize = 24;

/// Complete read-only UI snapshot delivered off-thread into [`crate::ui::UiApp`].
#[derive(Clone, Debug, Default)]
pub struct DataSnapshot {
    pub query_gen: u64,
    pub snapshot_rev: u64,
    pub loaded: bool,
    pub ledger_ok: bool,
    pub ledger_error: Option<String>,
    pub projects: Vec<BoardProjectSummary>,
    pub project_task_counts: HashMap<String, TaskCounts>,
    pub threads: Vec<ThreadSummaryRow>,
    pub selected_thread_detail: Option<Arc<ThreadWorkflowDetail>>,
    pub direct_receipts: Vec<DirectMessage>,
    pub board: Option<BoardSnapshot>,
    pub board_task_dossier: Option<TaskDossier>,
    pub board_memories: Vec<MemoryRow>,
    pub chat_messages: Vec<ChatMessage>,
    pub chat_has_more: bool,
    pub router_status: RouterStatus,
    pub session_transcripts: HashMap<(String, String), SessionTranscript>,
}

fn slice_eq<T>(a: &[T], b: &[T], eq: impl Fn(&T, &T) -> bool) -> bool {
    a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| eq(x, y))
}

fn opt_eq<T>(a: &Option<T>, b: &Option<T>, eq: impl Fn(&T, &T) -> bool) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => eq(x, y),
        _ => false,
    }
}

fn task_counts_eq(a: &TaskCounts, b: &TaskCounts) -> bool {
    a.total == b.total
        && a.blocked == b.blocked
        && a.review == b.review
        && a.in_progress == b.in_progress
        && a.todo == b.todo
        && a.backlog == b.backlog
        && a.done == b.done
        && a.cancelled == b.cancelled
}

fn board_project_summary_eq(a: &BoardProjectSummary, b: &BoardProjectSummary) -> bool {
    a.scope == b.scope && a.total == b.total && a.blocked == b.blocked && a.done == b.done
}

fn report_row_eq(a: &ReportRow, b: &ReportRow) -> bool {
    a.id == b.id
        && a.seq == b.seq
        && a.run_id == b.run_id
        && a.reviewed_report_ids == b.reviewed_report_ids
        && a.assignment_id == b.assignment_id
        && a.session_id == b.session_id
        && a.turn_id == b.turn_id
        && a.call_id == b.call_id
        && a.kind == b.kind
        && a.summary == b.summary
        && a.evidence == b.evidence
        && a.next_step == b.next_step
        && a.created_at == b.created_at
        && a.revision == b.revision
        && a.source_message_id == b.source_message_id
        && a.current == b.current
        && a.raw_kind == b.raw_kind
        && a.waiting_for == b.waiting_for
        && a.approvable == b.approvable
        && a.accepted == b.accepted
}

fn task_flow_row_eq(a: &TaskFlowRow, b: &TaskFlowRow) -> bool {
    a.id == b.id
        && a.title == b.title
        && a.scope == b.scope
        && a.status == b.status
        && a.blocked_reason == b.blocked_reason
        && a.created_at == b.created_at
        && a.updated_at == b.updated_at
        && a.revision == b.revision
        && a.assignment_id == b.assignment_id
        && a.worker_profile == b.worker_profile
        && a.worker_role == b.worker_role
        && a.worker_label == b.worker_label
        && a.session_id == b.session_id
        && a.assignment_status == b.assignment_status
        && a.goal == b.goal
        && a.acceptance == b.acceptance
        && opt_eq(&a.latest_report, &b.latest_report, report_row_eq)
}

fn user_request_row_eq(a: &UserRequestRow, b: &UserRequestRow) -> bool {
    a.id == b.id
        && a.seq == b.seq
        && a.user_seq == b.user_seq
        && a.text == b.text
        && a.state == b.state
        && a.created_at == b.created_at
        && a.task_count == b.task_count
        && a.helper_count == b.helper_count
        && a.reply_to == b.reply_to
        && a.thread_id == b.thread_id
}

fn task_dossier_eq(a: &TaskDossier, b: &TaskDossier) -> bool {
    task_flow_row_eq(&a.task, &b.task)
        && a.goal == b.goal
        && a.acceptance == b.acceptance
        && a.source == b.source
        && a.assignment == b.assignment
        && slice_eq(&a.reports, &b.reports, report_row_eq)
        && slice_eq(&a.sources, &b.sources, user_request_row_eq)
}

fn board_column_eq(a: &BoardColumn, b: &BoardColumn) -> bool {
    a.status == b.status && a.total == b.total && slice_eq(&a.tasks, &b.tasks, task_flow_row_eq)
}

fn board_snapshot_eq(a: &BoardSnapshot, b: &BoardSnapshot) -> bool {
    task_counts_eq(&a.counts, &b.counts) && slice_eq(&a.columns, &b.columns, board_column_eq)
}

fn chat_message_eq(a: &ChatMessage, b: &ChatMessage) -> bool {
    a.id == b.id
        && a.seq == b.seq
        && a.user_seq == b.user_seq
        && a.direction == b.direction
        && a.text == b.text
        && a.reply_to == b.reply_to
        && a.task_id == b.task_id
        && a.report_id == b.report_id
        && a.run_id == b.run_id
        && a.event_kind == b.event_kind
        && a.kind == b.kind
        && a.created_at == b.created_at
        && a.state == b.state
        && a.parent_seq == b.parent_seq
        && a.parent_user_seq == b.parent_user_seq
        && a.parent_preview == b.parent_preview
        && a.parent_direction == b.parent_direction
        && a.parent_kind == b.parent_kind
        && a.thread_id == b.thread_id
}

fn thread_workflow_detail_eq(a: &ThreadWorkflowDetail, b: &ThreadWorkflowDetail) -> bool {
    a.thread == b.thread
        && a.triggers == b.triggers
        && a.runs == b.runs
        && a.memories == b.memories
        && opt_eq(&a.task_dossier, &b.task_dossier, task_dossier_eq)
        && slice_eq(&a.tasks, &b.tasks, task_flow_row_eq)
        && a.helpers == b.helpers
        && slice_eq(&a.reports, &b.reports, report_row_eq)
}

impl DataSnapshot {
    /// Compares all visible snapshot data while ignoring `query_gen` and `snapshot_rev`.
    /// Any change in threads, workflow details, reports, messages, board,
    /// router status, session overlays, transcripts, or errors returns `false`.
    pub fn logical_eq(&self, other: &Self) -> bool {
        self.loaded == other.loaded
            && self.ledger_ok == other.ledger_ok
            && self.ledger_error == other.ledger_error
            && self.chat_has_more == other.chat_has_more
            && self.router_status == other.router_status
            && self.session_transcripts == other.session_transcripts
            && self.threads == other.threads
            && self.board_memories == other.board_memories
            && self.project_task_counts.len() == other.project_task_counts.len()
            && self.project_task_counts.iter().all(|(k, v)| {
                other
                    .project_task_counts
                    .get(k)
                    .is_some_and(|ov| task_counts_eq(v, ov))
            })
            && slice_eq(&self.projects, &other.projects, board_project_summary_eq)
            && match (&self.selected_thread_detail, &other.selected_thread_detail) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b) || thread_workflow_detail_eq(a, b),
                _ => false,
            }
            && self.direct_receipts == other.direct_receipts
            && opt_eq(&self.board, &other.board, board_snapshot_eq)
            && opt_eq(
                &self.board_task_dossier,
                &other.board_task_dossier,
                task_dossier_eq,
            )
            && slice_eq(&self.chat_messages, &other.chat_messages, chat_message_eq)
    }
}

/// Parameters controlling what the background worker loads on each refresh cycle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshQuery {
    pub query_gen: u64,
    pub mode: UiMode,
    pub readonly_board: bool,
    pub include_archived: bool,
    pub selected_thread_id: Option<String>,
    pub inspect_targets: Vec<(String, String)>,
    pub load_chat_stream: bool,
    pub board_scope: Option<String>,
    pub board_search: Option<String>,
    pub board_memory_scope: Option<String>,
    pub board_selected_task_id: Option<String>,
    pub chat_limit: usize,
    pub chat_anchor_seq: Option<i64>,
    pub unconfirmed_direct_ids: Vec<String>,
}

impl RefreshQuery {
    /// Compares all logical query fields while ignoring `query_gen`.
    pub fn logical_eq(&self, other: &Self) -> bool {
        self.mode == other.mode
            && self.readonly_board == other.readonly_board
            && self.include_archived == other.include_archived
            && self.selected_thread_id == other.selected_thread_id
            && self.inspect_targets == other.inspect_targets
            && self.load_chat_stream == other.load_chat_stream
            && self.board_scope == other.board_scope
            && self.board_search == other.board_search
            && self.board_memory_scope == other.board_memory_scope
            && self.board_selected_task_id == other.board_selected_task_id
            && self.chat_limit == other.chat_limit
            && self.chat_anchor_seq == other.chat_anchor_seq
            && self.unconfirmed_direct_ids == other.unconfirmed_direct_ids
    }
}

impl Default for RefreshQuery {
    fn default() -> Self {
        Self {
            query_gen: 0,
            mode: UiMode::Threads,
            readonly_board: false,
            include_archived: false,
            selected_thread_id: None,
            inspect_targets: Vec::new(),
            load_chat_stream: false,
            board_scope: None,
            board_search: None,
            board_memory_scope: None,
            board_selected_task_id: None,
            chat_limit: 80,
            chat_anchor_seq: None,
            unconfirmed_direct_ids: Vec::new(),
        }
    }
}

/// Commands pushed from [`crate::ui::UiApp`] to [`DataWorker`].
#[derive(Clone, Debug)]
pub enum WorkerRequest {
    UpdateQuery(RefreshQuery),
    RefreshNow,
    SubmitRouter {
        message_id: String,
        text: String,
        thread_id: Option<String>,
        reply_to: Option<String>,
    },
    SendAgent {
        target_kind: String,
        target_id: String,
        message_id: String,
        text: String,
        thread_id: Option<String>,
        expected_assignment_id: Option<String>,
    },
    DismissHelper {
        session_id: String,
    },
    PinThread {
        thread_id: String,
        pinned: bool,
    },
    PromoteThread {
        thread_id: String,
        scope: String,
    },
    RenameThread {
        thread_id: String,
        title: Option<String>,
    },
    ArchiveThread {
        thread_id: String,
        archived: bool,
    },
    ApproveTask {
        task_id: String,
        expected_revision: i64,
        report_id: Option<String>,
    },
    CancelTarget {
        target_kind: String,
        target_id: String,
        expected_revision: Option<i64>,
        run_id: Option<String>,
        expected_turn_id: Option<String>,
        reason: Option<String>,
    },
    ForgetMemory {
        scope: String,
        key: String,
        expected_revision: Option<i64>,
    },
    RotateSession {
        target_kind: String,
        target_id: String,
        expected_session_id: Option<String>,
    },
    SearchChat {
        query: String,
        search_gen: u64,
    },
    LocateChatMessage {
        message_id: String,
        locate_gen: u64,
    },
    LoadOlderInspector {
        kind: String,
        session_id: String,
        router_session: Option<String>,
        cursor: String,
    },
    Shutdown,
}

/// Asynchronous results delivered from [`DataWorker`] back to [`crate::ui::UiApp`].
#[derive(Debug)]
pub enum WorkerEvent {
    Snapshot(Box<DataSnapshot>),
    SendResult {
        target_kind: String,
        target_id: String,
        message_id: String,
        result: Result<SendAck, String>,
    },
    DismissResult {
        session_id: String,
        result: Result<bool, String>,
    },
    PinThreadResult {
        thread_id: String,
        pinned: bool,
        result: Result<bool, String>,
    },
    PromoteThreadResult {
        thread_id: String,
        scope: String,
        result: Result<Value, String>,
    },
    RenameThreadResult {
        thread_id: String,
        title: Option<String>,
        result: Result<Value, String>,
    },
    ArchiveThreadResult {
        thread_id: String,
        archived: bool,
        result: Result<bool, String>,
    },
    ApproveTaskResult {
        task_id: String,
        result: Result<Value, String>,
    },
    TargetCancelled {
        target_kind: String,
        target_id: String,
        result: Result<Value, String>,
    },
    ForgetMemoryResult {
        scope: String,
        key: String,
        result: Result<Value, String>,
    },
    SessionRotated {
        target_kind: String,
        target_id: String,
        result: Result<Value, String>,
    },
    SearchResult {
        query: String,
        search_gen: u64,
        result: Result<Vec<SearchHit>, String>,
    },
    LocateResult {
        message_id: String,
        locate_gen: u64,
        result: Result<Option<i64>, String>,
    },
    OlderInspectorLoaded {
        kind: String,
        session_id: String,
        cursor: String,
        result: Result<Box<SessionTranscript>, String>,
    },
}

fn load_chat_window_before(
    ledger: &ReadOnlyLedger,
    mut before: Option<i64>,
    limit: usize,
) -> Result<(Vec<ChatMessage>, bool), String> {
    let target = limit.clamp(1, 500);
    let mut collected = Vec::new();
    let mut has_more = false;
    while collected.len() < target {
        let batch = (target - collected.len()).min(50);
        let page = ledger.chat_page(None, before, batch)?;
        has_more = page.has_more;
        if page.items.is_empty() {
            break;
        }
        before = page.items.first().map(|m| m.seq);
        let mut chunk = page.items;
        chunk.extend(collected);
        collected = chunk;
        if !has_more {
            break;
        }
    }
    Ok((collected, has_more))
}

fn load_chat_messages(
    ledger: &ReadOnlyLedger,
    limit: usize,
    anchor_seq: Option<i64>,
) -> Result<(Vec<ChatMessage>, bool), String> {
    let (tail, tail_has_more) = load_chat_window_before(ledger, None, limit)?;
    let Some(anchor) = anchor_seq else {
        return Ok((tail, tail_has_more));
    };
    if tail.first().is_some_and(|first| anchor >= first.seq) {
        return Ok((tail, tail_has_more));
    }
    let before = Some(anchor.max(0).saturating_add(41));
    let (mut anchored, anchored_has_more) = load_chat_window_before(ledger, before, 120)?;
    if let (Some(last_a), Some(first_t)) = (anchored.last(), tail.first())
        && last_a.seq >= first_t.seq
    {
        let cut = last_a.seq;
        anchored.extend(tail.into_iter().filter(|m| m.seq > cut));
    }
    Ok((anchored, anchored_has_more))
}

fn populate_ledger_snapshot(
    db_path: &Path,
    query: &RefreshQuery,
    snap: &mut DataSnapshot,
) -> Result<(), String> {
    let ledger = ReadOnlyLedger::open(db_path)?;
    snap.projects = ledger.board_projects()?;
    snap.project_task_counts = ledger.all_project_task_counts()?;
    if query.readonly_board {
        let search = query
            .board_search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let board = ledger.board_snapshot(query.board_scope.as_deref(), search, 60)?;
        let pick_id = query
            .board_selected_task_id
            .clone()
            .or_else(|| default_board_pick_id(&board));
        if let Some(id) = pick_id {
            snap.board_task_dossier = ledger.board_task_detail(&id)?;
        }
        snap.board = Some(board);
        snap.board_memories = ledger.active_memories(query.board_memory_scope.as_deref(), 32)?;
        return Ok(());
    }

    let (threads, detail) = ledger
        .flow_threads_and_detail(query.include_archived, query.selected_thread_id.as_deref())?;
    snap.threads = threads;
    snap.selected_thread_detail = detail.map(Arc::new);
    snap.direct_receipts = ledger.direct_messages_by_ids(&query.unconfirmed_direct_ids)?;

    if query.mode == UiMode::Board {
        let search = query
            .board_search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let board = ledger.board_snapshot(query.board_scope.as_deref(), search, 60)?;
        let pick_id = query
            .board_selected_task_id
            .clone()
            .or_else(|| default_board_pick_id(&board));
        if let Some(id) = pick_id {
            snap.board_task_dossier = ledger.board_task_detail(&id)?;
        }
        snap.board = Some(board);
        snap.board_memories = ledger.active_memories(query.board_memory_scope.as_deref(), 32)?;
    }

    if query.load_chat_stream {
        let (messages, has_more) =
            load_chat_messages(&ledger, query.chat_limit, query.chat_anchor_seq)?;
        snap.chat_messages = messages;
        snap.chat_has_more = has_more;
    }

    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TranscriptCacheFingerprint {
    router_session: Option<String>,
    thread_updated_at: Option<i64>,
    thread_run_count: Option<usize>,
    host_status: Option<String>,
    last_outcome: Option<String>,
    turn_started_at: Option<i64>,
    tool_count: Option<i64>,
}

#[derive(Clone, Debug)]
struct CachedTranscript {
    transcript: SessionTranscript,
    fingerprint: TranscriptCacheFingerprint,
    last_used_seq: u64,
}

/// Bounded LRU in-memory transcript cache with strict terminal-state gating,
/// observation fingerprinting, re-entry authoritative refresh, offline clearing,
/// and running-to-idle transition invalidation.
#[derive(Default, Debug)]
pub struct TranscriptCache {
    entries: HashMap<(String, String), CachedTranscript>,
    was_busy: HashSet<(String, String)>,
    active_targets: BTreeSet<(String, String)>,
    seq: u64,
}

impl TranscriptCache {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.was_busy.clear();
        self.active_targets.clear();
    }

    pub fn remove(&mut self, key: &(String, String)) {
        self.entries.remove(key);
        self.was_busy.insert(key.clone());
    }

    pub fn invalidate_kind(&mut self, kind: &str) {
        let keys: Vec<(String, String)> = self
            .entries
            .keys()
            .filter(|(k, _)| k == kind)
            .cloned()
            .collect();
        for key in keys {
            self.entries.remove(&key);
            self.was_busy.insert(key);
        }
    }

    fn has_settled_turn(&self, key: &(String, String)) -> bool {
        self.entries
            .get(key)
            .is_some_and(|e| e.transcript.turn_settled == Some(true))
    }

    fn get_if_fresh(
        &mut self,
        key: &(String, String),
        expected_fp: &TranscriptCacheFingerprint,
    ) -> Option<SessionTranscript> {
        self.seq = self.seq.wrapping_add(1);
        let seq = self.seq;
        let entry = self.entries.get_mut(key)?;
        if &entry.fingerprint != expected_fp {
            return None;
        }
        entry.last_used_seq = seq;
        Some(entry.transcript.clone())
    }

    fn insert(
        &mut self,
        key: (String, String),
        transcript: SessionTranscript,
        fingerprint: TranscriptCacheFingerprint,
    ) {
        if !self.entries.contains_key(&key)
            && self.entries.len() >= MAX_TRANSCRIPT_CACHE_ENTRIES
            && let Some(evict_key) = self
                .entries
                .iter()
                .min_by_key(|(_, v)| v.last_used_seq)
                .map(|(k, _)| k.clone())
        {
            self.entries.remove(&evict_key);
        }
        self.seq = self.seq.wrapping_add(1);
        self.entries.insert(
            key,
            CachedTranscript {
                transcript,
                fingerprint,
                last_used_seq: self.seq,
            },
        );
    }
}

fn is_settled_host_status(status: Option<&str>) -> bool {
    let Some(s) = status else {
        return false;
    };
    matches!(
        s.to_ascii_lowercase().as_str(),
        "idle"
            | "completed"
            | "done"
            | "handled"
            | "ended"
            | "closed"
            | "expired"
            | "evicted"
            | "failed"
            | "cancelled"
            | "dismissed"
    )
}

/// Parses `"turn:<session_id>:<turn_id>"` into `(<session_id>, <turn_id>)`.
pub fn parse_worker_turn_target(sid: &str) -> Option<(&str, &str)> {
    let rest = sid.strip_prefix("turn:")?;
    let (session_id, turn_id) = rest.split_once(':')?;
    if session_id.is_empty() || turn_id.is_empty() {
        return None;
    }
    Some((session_id, turn_id))
}

/// UI keys only: the wire always receives the underlying Host session ID.
/// A run can precede its turn binding, so keep both in the cache identity.
pub fn execute_inspect_target(step: &WorkflowStepRow) -> Option<(String, String)> {
    if step.stage != crate::store::StepStage::Execute
        || !matches!(step.target_kind.as_str(), "worker" | "helper")
    {
        return None;
    }
    let sid = step.target_ref.as_deref()?.trim();
    if sid.is_empty() {
        return None;
    }
    let turn = step.run_turn_id.as_deref().unwrap_or_default().trim();
    let key = match step.run_id.as_deref().map(str::trim) {
        Some(run) if !run.is_empty() => format!("run:{sid}:{run}:{turn}"),
        _ if !turn.is_empty() => format!("turn:{sid}:{turn}"),
        _ => sid.to_owned(),
    };
    Some((step.target_kind.clone(), key))
}

struct InspectTarget<'a> {
    session: &'a str,
    run: Option<&'a str>,
    turn: Option<&'a str>,
}

impl<'a> InspectTarget<'a> {
    fn from_key(kind: &str, key: &'a str) -> Self {
        if matches!(kind, "worker" | "helper") {
            if let Some(rest) = key.strip_prefix("run:")
                && let Some((session, rest)) = rest.split_once(':')
                && let Some((run, turn)) = rest.split_once(':')
            {
                return Self {
                    session,
                    run: Some(run),
                    turn: (!turn.is_empty()).then_some(turn),
                };
            }
            if let Some((session, turn)) = parse_worker_turn_target(key) {
                return Self {
                    session,
                    run: None,
                    turn: Some(turn),
                };
            }
        }
        Self {
            session: key,
            run: None,
            turn: None,
        }
    }
}

pub fn overlay_session_id<'a>(kind: &str, sid: &'a str) -> &'a str {
    InspectTarget::from_key(kind, sid).session
}

fn inspect_page(
    ipc: &ChatClient,
    kind: &str,
    key: &str,
    router_session: Option<&str>,
    cursor: Option<&str>,
) -> Result<SessionTranscript, String> {
    let target = if kind == "router" {
        InspectTarget {
            session: router_session.ok_or("Router session unavailable")?,
            turn: key.strip_prefix("turn:"),
            run: None,
        }
    } else {
        InspectTarget::from_key(kind, key)
    };
    // A Host cursor already identifies the page; never re-anchor a continuation.
    let (turn, run) = if cursor.is_none() {
        (target.turn, target.run)
    } else {
        (None, None)
    };
    ipc.inspect_session_anchored(kind, target.session, cursor, turn, run, 40)
        .map(|val| SessionTranscript::from_ipc_value(kind, key, &val))
}

fn settled_turn_fingerprint() -> TranscriptCacheFingerprint {
    TranscriptCacheFingerprint {
        router_session: None,
        thread_updated_at: None,
        thread_run_count: None,
        host_status: Some("turn_settled".to_owned()),
        last_outcome: None,
        turn_started_at: None,
        tool_count: None,
    }
}

fn step_is_active_for_target(snap: &DataSnapshot, kind: &str, sid: &str) -> bool {
    let Some(detail) = snap.selected_thread_detail.as_deref() else {
        return false;
    };
    for run in &detail.runs {
        let run_active = matches!(
            run.status.as_str(),
            "running" | "pending" | "claimed" | "dispatched" | "active"
        );
        for step in &run.steps {
            let step_active = matches!(
                step.status.as_str(),
                "running" | "pending" | "claimed" | "dispatched" | "active"
            );
            if !run_active && !step_active {
                continue;
            }
            if kind == "router" && step.stage == crate::store::StepStage::Route {
                let target_sid = step.target_ref.as_deref().map(|t| {
                    if t.starts_with("turn:") {
                        t.to_owned()
                    } else {
                        format!("turn:{t}")
                    }
                });
                if target_sid.as_deref() == Some(sid) {
                    return true;
                }
            } else if step.stage == crate::store::StepStage::Execute && step.target_kind == kind {
                let target = InspectTarget::from_key(kind, sid);
                if step.target_ref.as_deref() == Some(target.session)
                    && target
                        .run
                        .is_none_or(|run| step.run_id.as_deref() == Some(run))
                    && target
                        .turn
                        .is_none_or(|turn| step.run_turn_id.as_deref() == Some(turn))
                {
                    return true;
                }
            }
        }
    }
    false
}

fn target_is_currently_busy(kind: &str, sid: &str, snap: &DataSnapshot) -> bool {
    let rs = &snap.router_status;
    if !rs.connected {
        return true;
    }
    if step_is_active_for_target(snap, kind, sid) {
        return true;
    }
    if kind == "router" {
        return matches!(rs.state_label(), "routing" | "queued")
            || rs.pending > 0
            || rs.claimed > 0
            || rs.router_live_activity.is_some();
    }
    let overlay_sid = overlay_session_id(kind, sid);
    match rs.session_overlays.get(overlay_sid) {
        Some(ov) => {
            if overlay_turn_conflicts(InspectTarget::from_key(kind, sid).turn, ov) {
                return false;
            }
            is_session_busy(
                ov.host_status.as_deref(),
                ov.live_activity.as_deref(),
                "idle",
            )
        }
        None => false,
    }
}

fn compute_transcript_fingerprint(
    kind: &str,
    sid: &str,
    snap: &DataSnapshot,
) -> Option<TranscriptCacheFingerprint> {
    let rs = &snap.router_status;
    if !rs.connected {
        return None;
    }
    let thread_updated_at = snap
        .selected_thread_detail
        .as_ref()
        .map(|d| d.thread.updated_at);
    let thread_run_count = snap.selected_thread_detail.as_ref().map(|d| d.runs.len());
    if kind == "router" {
        if matches!(rs.state_label(), "routing" | "queued")
            || rs.pending > 0
            || rs.claimed > 0
            || rs.router_live_activity.is_some()
        {
            return None;
        }
        return Some(TranscriptCacheFingerprint {
            router_session: rs.router_session.clone(),
            thread_updated_at,
            thread_run_count,
            host_status: rs.router_state.clone(),
            last_outcome: None,
            turn_started_at: rs.router_turn_started_at,
            tool_count: rs.router_tool_count,
        });
    }
    // Require authoritative live overlay before caching non-router sessions.
    let overlay_sid = overlay_session_id(kind, sid);
    let ov = rs.session_overlays.get(overlay_sid)?;
    if !is_settled_host_status(ov.host_status.as_deref())
        || is_session_busy(
            ov.host_status.as_deref(),
            ov.live_activity.as_deref(),
            "idle",
        )
    {
        return None;
    }
    Some(TranscriptCacheFingerprint {
        router_session: None,
        thread_updated_at,
        thread_run_count,
        host_status: ov.host_status.clone(),
        last_outcome: ov.last_outcome.clone(),
        turn_started_at: ov.turn_started_at,
        tool_count: ov.tool_count,
    })
}

/// Returns `true` when a transcript belongs to an inactive, settled historical
/// session with no transient errors, partial responses, or unfinished tool
/// calls — safe to reuse across idle polls without redundant Host RPCs.
///
/// Tool call pairing is strict: when a `ToolCall` carries a `tool_call_id`,
/// only a `ToolResult` with the exact same `tool_call_id` satisfies it (never a
/// same-name result with a different or missing ID).
fn transcript_is_cacheable_inactive(
    kind: &str,
    sid: &str,
    tr: &SessionTranscript,
    snap: &DataSnapshot,
) -> bool {
    if tr.error.is_some() || tr.items.is_empty() {
        return false;
    }
    let is_turn_slice = InspectTarget::from_key(kind, sid).turn.is_some();
    if is_turn_slice && tr.turn_settled == Some(false) {
        return false;
    }
    let host_confirmed_turn_settled = is_turn_slice && tr.turn_settled == Some(true);
    if host_confirmed_turn_settled {
        if !snap.router_status.connected {
            return false;
        }
    } else if target_is_currently_busy(kind, sid, snap) {
        return false;
    }
    let router_status = &snap.router_status;
    if kind != "router" && !host_confirmed_turn_settled {
        let overlay_sid = overlay_session_id(kind, sid);
        let Some(ov) = router_status.session_overlays.get(overlay_sid) else {
            return false;
        };
        if !is_settled_host_status(ov.host_status.as_deref()) {
            return false;
        }
        if is_session_busy(
            tr.host_status.as_deref(),
            tr.live_activity.as_deref(),
            "idle",
        ) {
            return false;
        }
    }

    let mut finished_call_ids: HashSet<&str> = HashSet::new();
    let mut anon_results: Vec<(usize, &str)> = Vec::new();
    for (ridx, item) in tr.items.iter().enumerate() {
        match &item.kind {
            StreamItemKind::Assistant { partial: true, .. } => return false,
            StreamItemKind::ToolResult {
                tool_call_id: Some(cid),
                ..
            } => {
                finished_call_ids.insert(cid.as_str());
            }
            StreamItemKind::ToolResult {
                name,
                tool_call_id: None,
                ..
            } => {
                anon_results.push((ridx, name.as_str()));
            }
            _ => {}
        }
    }

    let mut used_anon: HashSet<usize> = HashSet::new();
    for (idx, item) in tr.items.iter().enumerate() {
        if let StreamItemKind::ToolCall {
            name,
            tool_call_id,
            outcome: None,
            ..
        } = &item.kind
        {
            let matched = if let Some(cid) = tool_call_id.as_deref() {
                finished_call_ids.contains(cid)
            } else if let Some((ridx, _)) = anon_results
                .iter()
                .find(|&&(ridx, rn)| {
                    ridx > idx && rn == name.as_str() && !used_anon.contains(&ridx)
                })
                .copied()
            {
                used_anon.insert(ridx);
                true
            } else {
                false
            };
            if !matched {
                return false;
            }
        }
    }
    true
}

/// Pure synchronous snapshot loader. Safe to run on a background thread or
/// directly inside deterministic tests. Never mutates SQLite.
pub fn load_snapshot(
    db_path: &Path,
    client: Option<&ChatClient>,
    query: &RefreshQuery,
) -> DataSnapshot {
    let mut ephemeral_cache = TranscriptCache::default();
    load_snapshot_with_cache(db_path, client, query, &mut ephemeral_cache)
}

pub fn load_snapshot_with_cache(
    db_path: &Path,
    client: Option<&ChatClient>,
    query: &RefreshQuery,
    transcript_cache: &mut TranscriptCache,
) -> DataSnapshot {
    let mut snap = DataSnapshot {
        query_gen: query.query_gen,
        loaded: true,
        ..DataSnapshot::default()
    };

    match populate_ledger_snapshot(db_path, query, &mut snap) {
        Ok(()) => {
            snap.ledger_ok = true;
            snap.ledger_error = None;
        }
        Err(err) => {
            snap.ledger_ok = false;
            snap.ledger_error = Some(err);
        }
    }

    if query.readonly_board {
        return snap;
    }

    if let Some(ipc) = client {
        snap.router_status = match ipc.status() {
            Ok(val) => RouterStatus::from_ipc_value(&val),
            Err(err) => RouterStatus::offline(err),
        };
        if !snap.router_status.connected || snap.router_status.error.is_some() {
            transcript_cache.clear();
            return snap;
        }
        if query.mode == UiMode::Threads {
            let current_targets: BTreeSet<(String, String)> = query
                .inspect_targets
                .iter()
                .take(MAX_INSPECT_TARGETS)
                .cloned()
                .collect();
            // Re-entering a target always refetches, so do not retain busy
            // markers for every previously inspected run on a fixed Worker.
            transcript_cache
                .was_busy
                .retain(|key| current_targets.contains(key));
            for (kind, sid) in query.inspect_targets.iter().take(MAX_INSPECT_TARGETS) {
                let key = (kind.clone(), sid.clone());
                if snap.session_transcripts.contains_key(&key) {
                    continue;
                }
                let newly_entered = !transcript_cache.active_targets.contains(&key);
                let is_turn_slice = InspectTarget::from_key(kind, sid).turn.is_some();
                let cached_turn_settled = is_turn_slice && transcript_cache.has_settled_turn(&key);
                let busy = if cached_turn_settled {
                    false
                } else {
                    target_is_currently_busy(kind, sid, &snap)
                };
                let fp = if cached_turn_settled {
                    Some(settled_turn_fingerprint())
                } else {
                    compute_transcript_fingerprint(kind, sid, &snap)
                };
                let transitioned_from_busy = if busy {
                    transcript_cache.was_busy.insert(key.clone());
                    transcript_cache.entries.remove(&key);
                    false
                } else {
                    transcript_cache.was_busy.remove(&key)
                };
                if !newly_entered
                    && !busy
                    && !transitioned_from_busy
                    && let Some(ref expected_fp) = fp
                    && let Some(cached) = transcript_cache.get_if_fresh(&key, expected_fp)
                    && transcript_is_cacheable_inactive(kind, sid, &cached, &snap)
                {
                    snap.session_transcripts.insert(key, cached);
                    continue;
                }
                let fetched = match inspect_page(
                    ipc,
                    kind,
                    sid,
                    snap.router_status.router_session.as_deref(),
                    None,
                ) {
                    Ok(tr) => tr,
                    Err(err) => SessionTranscript {
                        kind: kind.clone(),
                        session_id: sid.clone(),
                        error: Some(err),
                        ..SessionTranscript::default()
                    },
                };
                if is_turn_slice && fetched.turn_settled == Some(false) {
                    transcript_cache.was_busy.insert(key.clone());
                    transcript_cache.entries.remove(&key);
                } else if is_turn_slice
                    && fetched.turn_settled == Some(true)
                    && transcript_is_cacheable_inactive(kind, sid, &fetched, &snap)
                {
                    transcript_cache.insert(
                        key.clone(),
                        fetched.clone(),
                        settled_turn_fingerprint(),
                    );
                } else if let Some(expected_fp) = fp
                    && transcript_is_cacheable_inactive(kind, sid, &fetched, &snap)
                {
                    transcript_cache.insert(key.clone(), fetched.clone(), expected_fp);
                } else {
                    transcript_cache.entries.remove(&key);
                }
                snap.session_transcripts.insert(key, fetched);
            }
            transcript_cache.active_targets = current_targets;
        } else {
            transcript_cache.active_targets.clear();
        }
    } else {
        transcript_cache.clear();
    }
    snap
}

fn default_board_pick_id(board: &crate::store::BoardSnapshot) -> Option<String> {
    board
        .columns
        .iter()
        .find(|col| col.status == "in_progress")
        .and_then(|col| col.tasks.first())
        .or_else(|| board.columns.iter().flat_map(|col| col.tasks.iter()).next())
        .map(|t| t.id.clone())
}

/// Executes one [`WorkerRequest`] synchronously and returns resulting [`WorkerEvent`]s.
/// Useful both inside [`DataWorker`] and in deterministic integration tests.
pub fn execute_request(
    db_path: &Path,
    client: Option<&ChatClient>,
    req: WorkerRequest,
    query: &mut RefreshQuery,
) -> Vec<WorkerEvent> {
    let mut ephemeral_cache = TranscriptCache::default();
    execute_request_with_cache(db_path, client, req, query, &mut ephemeral_cache)
}

// Normal dispatch and shutdown draining must enforce the same pinned binding.
// The backend verifies registration and the active assignment under its lock.
fn send_direct(
    client: Option<&ChatClient>,
    kind: &str,
    sid: &str,
    message_id: &str,
    text: &str,
    thread: Option<&str>,
    assignment: Option<&str>,
) -> Result<SendAck, String> {
    let ipc = client.ok_or("Agent IPC unavailable in read-only mode")?;
    let valid = match kind {
        "worker" => assignment.is_some_and(|id| !id.trim().is_empty()),
        "helper" => assignment.is_none(),
        _ => false,
    };
    if !valid || sid.trim().is_empty() || thread.is_none_or(|id| id.trim().is_empty()) {
        return Err("Invalid Direct target or missing thread binding".into());
    }
    let val = ipc.send_agent_with_context(kind, sid, message_id, text, thread, assignment)?;
    if val["message_id"] != message_id || val["session_id"] != sid || val["delivery"] != "accepted"
    {
        return Err("Direct unconfirmed: invalid delivery receipt".into());
    }
    Ok(SendAck {
        delivery: "accepted".to_owned(),
        user_seq: val["user_seq"].as_i64(),
        session_id: Some(sid.to_owned()),
        message_id: message_id.to_owned(),
    })
}

pub fn execute_request_with_cache(
    db_path: &Path,
    client: Option<&ChatClient>,
    req: WorkerRequest,
    query: &mut RefreshQuery,
    transcript_cache: &mut TranscriptCache,
) -> Vec<WorkerEvent> {
    let mut events = Vec::new();
    match req {
        WorkerRequest::UpdateQuery(next) => {
            *query = next;
            events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                db_path,
                client,
                query,
                transcript_cache,
            ))));
        }
        WorkerRequest::RefreshNow => {
            transcript_cache.clear();
            events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                db_path,
                client,
                query,
                transcript_cache,
            ))));
        }
        WorkerRequest::SubmitRouter {
            message_id,
            text,
            thread_id,
            reply_to,
        } => {
            let result = match client {
                Some(ipc) => ipc
                    .submit_in_thread_reply(
                        &message_id,
                        &text,
                        thread_id.as_deref(),
                        reply_to.as_deref(),
                    )
                    .map(|val| SendAck {
                        delivery: "submitted".to_owned(),
                        user_seq: val["user_seq"].as_i64(),
                        session_id: None,
                        message_id: val["id"].as_str().unwrap_or(&message_id).to_owned(),
                    }),
                None => Err("Router IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            if ok {
                transcript_cache.invalidate_kind("router");
            }
            events.push(WorkerEvent::SendResult {
                target_kind: "router".to_owned(),
                target_id: "router".to_owned(),
                message_id,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::SendAgent {
            target_kind,
            target_id,
            message_id,
            text,
            thread_id,
            expected_assignment_id,
        } => {
            let result = send_direct(
                client,
                &target_kind,
                &target_id,
                &message_id,
                &text,
                thread_id.as_deref(),
                expected_assignment_id.as_deref(),
            );
            let ok = result.is_ok();
            if ok {
                transcript_cache.invalidate_kind(&target_kind);
            }
            events.push(WorkerEvent::SendResult {
                target_kind,
                target_id,
                message_id,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::DismissHelper { session_id } => {
            let result = match client {
                Some(ipc) => ipc.dismiss_helper(&session_id),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            if ok {
                transcript_cache.remove(&("helper".to_owned(), session_id.clone()));
            }
            events.push(WorkerEvent::DismissResult { session_id, result });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::PinThread { thread_id, pinned } => {
            let result = match client {
                Some(ipc) => ipc.pin_thread(&thread_id, pinned),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            events.push(WorkerEvent::PinThreadResult {
                thread_id,
                pinned,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::PromoteThread { thread_id, scope } => {
            let result = match client {
                Some(ipc) => ipc.promote_thread(&thread_id, &scope),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            if let Ok(val) = &result
                && query.selected_thread_id.as_deref() == Some(thread_id.as_str())
                && let Some(new_tid) = val["thread_id"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                query.selected_thread_id = Some(new_tid.to_owned());
            }
            events.push(WorkerEvent::PromoteThreadResult {
                thread_id,
                scope,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::RenameThread { thread_id, title } => {
            let result = match client {
                Some(ipc) => ipc.rename_thread(&thread_id, title.as_deref()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            events.push(WorkerEvent::RenameThreadResult {
                thread_id,
                title,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::ArchiveThread {
            thread_id,
            archived,
        } => {
            let result = match client {
                Some(ipc) => ipc.archive_thread(&thread_id, archived),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            events.push(WorkerEvent::ArchiveThreadResult {
                thread_id,
                archived,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::ApproveTask {
            task_id,
            expected_revision,
            report_id,
        } => {
            let result = match client {
                Some(ipc) => {
                    ipc.approve_task_report(&task_id, expected_revision, report_id.as_deref())
                }
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            events.push(WorkerEvent::ApproveTaskResult { task_id, result });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::CancelTarget {
            target_kind,
            target_id,
            expected_revision,
            run_id,
            expected_turn_id,
            reason,
        } => {
            let result = match client {
                Some(ipc) => ipc.cancel_target_checked(
                    &target_kind,
                    &target_id,
                    expected_revision,
                    run_id.as_deref(),
                    expected_turn_id.as_deref(),
                    reason.as_deref(),
                ),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            if ok {
                transcript_cache.invalidate_kind("worker");
                transcript_cache.invalidate_kind("helper");
            }
            events.push(WorkerEvent::TargetCancelled {
                target_kind,
                target_id,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::ForgetMemory {
            scope,
            key,
            expected_revision,
        } => {
            let result = match client {
                Some(ipc) => ipc.forget_memory(&scope, &key, expected_revision),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            events.push(WorkerEvent::ForgetMemoryResult { scope, key, result });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::RotateSession {
            target_kind,
            target_id,
            expected_session_id,
        } => {
            let result = match client {
                Some(ipc) => ipc.rotate_session_checked(
                    &target_kind,
                    &target_id,
                    expected_session_id.as_deref(),
                ),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            if ok {
                if !target_id.is_empty() {
                    transcript_cache.remove(&(target_kind.clone(), target_id.clone()));
                }
                transcript_cache.invalidate_kind(&target_kind);
            }
            events.push(WorkerEvent::SessionRotated {
                target_kind,
                target_id,
                result,
            });
            if ok {
                events.push(WorkerEvent::Snapshot(Box::new(load_snapshot_with_cache(
                    db_path,
                    client,
                    query,
                    transcript_cache,
                ))));
            }
        }
        WorkerRequest::SearchChat {
            query: q,
            search_gen,
        } => {
            let result = match client {
                Some(ipc) => ipc.search(&q, 15).map(|v| SearchHit::parse_list(&v)),
                None => Err("Search IPC unavailable in read-only mode".to_owned()),
            };
            events.push(WorkerEvent::SearchResult {
                query: q,
                search_gen,
                result,
            });
        }
        WorkerRequest::LocateChatMessage {
            message_id,
            locate_gen,
        } => {
            let result = match client {
                Some(ipc) => ipc.locate_public(&message_id).map(|v| v["seq"].as_i64()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            events.push(WorkerEvent::LocateResult {
                message_id,
                locate_gen,
                result,
            });
        }
        WorkerRequest::LoadOlderInspector {
            kind,
            session_id,
            router_session,
            cursor,
        } => {
            let result = match client {
                Some(ipc) => inspect_page(
                    ipc,
                    &kind,
                    &session_id,
                    router_session.as_deref(),
                    Some(&cursor),
                )
                .map(Box::new),
                None => Err("Inspector IPC unavailable in read-only mode".to_owned()),
            };
            events.push(WorkerEvent::OlderInspectorLoaded {
                kind,
                session_id,
                cursor,
                result,
            });
        }
        WorkerRequest::Shutdown => {}
    }
    events
}

fn is_write_request(req: &WorkerRequest) -> bool {
    matches!(
        req,
        WorkerRequest::SubmitRouter { .. }
            | WorkerRequest::SendAgent { .. }
            | WorkerRequest::DismissHelper { .. }
            | WorkerRequest::PinThread { .. }
            | WorkerRequest::PromoteThread { .. }
            | WorkerRequest::RenameThread { .. }
            | WorkerRequest::ArchiveThread { .. }
            | WorkerRequest::ApproveTask { .. }
            | WorkerRequest::CancelTarget { .. }
            | WorkerRequest::ForgetMemory { .. }
            | WorkerRequest::RotateSession { .. }
    )
}

/// Summary returned by [`DataWorker::shutdown_with_timeout`] reporting any
/// write requests that failed during shutdown flushing or remained unfinished
/// when the shutdown timeout elapsed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShutdownReport {
    pub pending_writes: usize,
    pub failed_writes: Vec<String>,
}

impl ShutdownReport {
    pub fn is_clean(&self) -> bool {
        self.pending_writes == 0 && self.failed_writes.is_empty()
    }
}

const WORKER_WRITE_PANIC_MSG: &str = "UI data worker panicked during write execution";
const WORKER_THREAD_PANIC_MSG: &str = "UI data worker thread panicked";

#[derive(Default)]
struct WriteTracker {
    unfinished_writes: usize,
    shutting_down: bool,
    unconsumed_failures: Vec<String>,
}

struct WriteFinishGuard<'a> {
    tracker: &'a Mutex<WriteTracker>,
    completed: bool,
    failure: Option<String>,
}

impl<'a> WriteFinishGuard<'a> {
    fn new(tracker: &'a Mutex<WriteTracker>) -> Self {
        Self {
            tracker,
            completed: false,
            failure: None,
        }
    }

    fn complete(mut self, failure: Option<String>) {
        self.completed = true;
        self.failure = failure;
    }
}

impl Drop for WriteFinishGuard<'_> {
    fn drop(&mut self) {
        let mut tr = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        if !self.completed {
            tr.unconsumed_failures
                .push(WORKER_WRITE_PANIC_MSG.to_owned());
        } else if let Some(msg) = self.failure.take() {
            tr.unconsumed_failures.push(msg);
        }
        tr.unfinished_writes = tr.unfinished_writes.saturating_sub(1);
    }
}

fn is_shutting_down(tracker: &Mutex<WriteTracker>) -> bool {
    tracker
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .shutting_down
}

fn format_direct_write_failure(
    target_kind: &str,
    target_id: &str,
    message_id: &str,
    err: &str,
) -> String {
    if target_kind == "router" {
        format!("router ({message_id}): {err}")
    } else {
        format!("{target_kind}:{target_id} ({message_id}): {err}")
    }
}

fn format_dismiss_failure(session_id: &str, err: &str) -> String {
    format!("helper:{session_id} (dismiss): {err}")
}

fn format_pin_failure(thread_id: &str, err: &str) -> String {
    format!("thread:{thread_id} (pin): {err}")
}

fn format_promote_failure(thread_id: &str, err: &str) -> String {
    format!("thread:{thread_id} (promote): {err}")
}

fn format_rename_failure(thread_id: &str, err: &str) -> String {
    format!("thread:{thread_id} (rename): {err}")
}

fn format_archive_failure(thread_id: &str, err: &str) -> String {
    format!("thread:{thread_id} (archive): {err}")
}

fn format_approve_failure(task_id: &str, err: &str) -> String {
    format!("task:{task_id} (approve): {err}")
}

fn format_cancel_failure(target_kind: &str, target_id: &str, err: &str) -> String {
    format!("{target_kind}:{target_id} (cancel): {err}")
}

fn format_forget_memory_failure(scope: &str, key: &str, err: &str) -> String {
    format!("memory:{scope}/{key} (forget): {err}")
}

fn format_rotate_session_failure(target_kind: &str, target_id: &str, err: &str) -> String {
    if target_id.is_empty() {
        format!("{target_kind} (rotate-session): {err}")
    } else {
        format!("{target_kind}:{target_id} (rotate-session): {err}")
    }
}

fn unread_event_write_failure(ev: &WorkerEvent) -> Option<String> {
    match ev {
        WorkerEvent::SendResult {
            target_kind,
            target_id,
            message_id,
            result: Err(err),
        } => Some(format_direct_write_failure(
            target_kind,
            target_id,
            message_id,
            err,
        )),
        WorkerEvent::DismissResult {
            session_id,
            result: Err(err),
        } => Some(format_dismiss_failure(session_id, err)),
        WorkerEvent::PinThreadResult {
            thread_id,
            result: Err(err),
            ..
        } => Some(format_pin_failure(thread_id, err)),
        WorkerEvent::PromoteThreadResult {
            thread_id,
            result: Err(err),
            ..
        } => Some(format_promote_failure(thread_id, err)),
        WorkerEvent::RenameThreadResult {
            thread_id,
            result: Err(err),
            ..
        } => Some(format_rename_failure(thread_id, err)),
        WorkerEvent::ArchiveThreadResult {
            thread_id,
            result: Err(err),
            ..
        } => Some(format_archive_failure(thread_id, err)),
        WorkerEvent::ApproveTaskResult {
            task_id,
            result: Err(err),
        } => Some(format_approve_failure(task_id, err)),
        WorkerEvent::TargetCancelled {
            target_kind,
            target_id,
            result: Err(err),
        } => Some(format_cancel_failure(target_kind, target_id, err)),
        WorkerEvent::ForgetMemoryResult {
            scope,
            key,
            result: Err(err),
        } => Some(format_forget_memory_failure(scope, key, err)),
        WorkerEvent::SessionRotated {
            target_kind,
            target_id,
            result: Err(err),
        } => Some(format_rotate_session_failure(target_kind, target_id, err)),
        _ => None,
    }
}

fn execute_write_for_shutdown(
    client: Option<&ChatClient>,
    req: WorkerRequest,
    tracker: &Mutex<WriteTracker>,
) {
    let guard = WriteFinishGuard::new(tracker);
    let mut failure_msg = None;
    match req {
        WorkerRequest::SubmitRouter {
            message_id,
            text,
            thread_id,
            reply_to,
        } => {
            let res = match client {
                Some(ipc) => ipc
                    .submit_in_thread_reply(
                        &message_id,
                        &text,
                        thread_id.as_deref(),
                        reply_to.as_deref(),
                    )
                    .map(|_| ()),
                None => Err("Router IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_direct_write_failure(
                    "router",
                    "router",
                    &message_id,
                    &err,
                ));
            }
        }
        WorkerRequest::SendAgent {
            target_kind,
            target_id,
            message_id,
            text,
            thread_id,
            expected_assignment_id,
        } => {
            let res = send_direct(
                client,
                &target_kind,
                &target_id,
                &message_id,
                &text,
                thread_id.as_deref(),
                expected_assignment_id.as_deref(),
            );
            if let Err(err) = res {
                failure_msg = Some(format_direct_write_failure(
                    &target_kind,
                    &target_id,
                    &message_id,
                    &err,
                ));
            }
        }
        WorkerRequest::DismissHelper { session_id } => {
            let res = match client {
                Some(ipc) => ipc.dismiss_helper(&session_id).map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_dismiss_failure(&session_id, &err));
            }
        }
        WorkerRequest::PinThread { thread_id, pinned } => {
            let res = match client {
                Some(ipc) => ipc.pin_thread(&thread_id, pinned).map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_pin_failure(&thread_id, &err));
            }
        }
        WorkerRequest::PromoteThread { thread_id, scope } => {
            let res = match client {
                Some(ipc) => ipc.promote_thread(&thread_id, &scope).map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_promote_failure(&thread_id, &err));
            }
        }
        WorkerRequest::RenameThread { thread_id, title } => {
            let res = match client {
                Some(ipc) => ipc.rename_thread(&thread_id, title.as_deref()).map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_rename_failure(&thread_id, &err));
            }
        }
        WorkerRequest::ArchiveThread {
            thread_id,
            archived,
        } => {
            let res = match client {
                Some(ipc) => ipc.archive_thread(&thread_id, archived).map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_archive_failure(&thread_id, &err));
            }
        }
        WorkerRequest::ApproveTask {
            task_id,
            expected_revision,
            report_id,
        } => {
            let res = match client {
                Some(ipc) => ipc
                    .approve_task_report(&task_id, expected_revision, report_id.as_deref())
                    .map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_approve_failure(&task_id, &err));
            }
        }
        WorkerRequest::CancelTarget {
            target_kind,
            target_id,
            expected_revision,
            run_id,
            expected_turn_id,
            reason,
        } => {
            let res = match client {
                Some(ipc) => ipc
                    .cancel_target_checked(
                        &target_kind,
                        &target_id,
                        expected_revision,
                        run_id.as_deref(),
                        expected_turn_id.as_deref(),
                        reason.as_deref(),
                    )
                    .map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_cancel_failure(&target_kind, &target_id, &err));
            }
        }
        WorkerRequest::ForgetMemory {
            scope,
            key,
            expected_revision,
        } => {
            let res = match client {
                Some(ipc) => ipc
                    .forget_memory(&scope, &key, expected_revision)
                    .map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_forget_memory_failure(&scope, &key, &err));
            }
        }
        WorkerRequest::RotateSession {
            target_kind,
            target_id,
            expected_session_id,
        } => {
            let res = match client {
                Some(ipc) => ipc
                    .rotate_session_checked(
                        &target_kind,
                        &target_id,
                        expected_session_id.as_deref(),
                    )
                    .map(|_| ()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            if let Err(err) = res {
                failure_msg = Some(format_rotate_session_failure(
                    &target_kind,
                    &target_id,
                    &err,
                ));
            }
        }
        _ => {}
    }
    guard.complete(failure_msg);
}

fn drain_pending_writes_before_shutdown(
    req_rx: &Receiver<WorkerRequest>,
    client: Option<&ChatClient>,
    tracker: &Mutex<WriteTracker>,
) {
    while let Ok(req) = req_rx.try_recv() {
        if matches!(req, WorkerRequest::Shutdown) {
            break;
        }
        if is_write_request(&req) {
            execute_write_for_shutdown(client, req, tracker);
        }
    }
}

fn snapshot_is_active(snap: &DataSnapshot) -> bool {
    if snap.router_status.connected && snap.router_status.state_label() == "routing" {
        return true;
    }
    if snap.threads.iter().any(|t| t.active) {
        return true;
    }
    if snap.router_status.session_overlays.values().any(|ov| {
        is_session_busy(
            ov.host_status.as_deref(),
            ov.live_activity.as_deref(),
            "idle",
        )
    }) {
        return true;
    }
    false
}

const ACTIVE_POLL_INTERVAL: Duration = Duration::from_millis(300);
const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(900);

/// Dedicated background thread handling SQLite reads and IPC requests so the
/// UI draw loop remains 100% I/O-free and responsive.
pub struct DataWorker {
    tx: Sender<WorkerRequest>,
    rx: Receiver<WorkerEvent>,
    done_rx: Option<Receiver<()>>,
    thread: Option<JoinHandle<()>>,
    tracker: Arc<Mutex<WriteTracker>>,
    shutdown_report: Option<ShutdownReport>,
}

impl DataWorker {
    pub fn spawn(db_path: PathBuf, readonly_board: bool, initial_query: RefreshQuery) -> Self {
        let (req_tx, req_rx) = mpsc::channel::<WorkerRequest>();
        let (ev_tx, ev_rx) = mpsc::channel::<WorkerEvent>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let tracker = Arc::new(Mutex::new(WriteTracker::default()));
        let worker_tracker = tracker.clone();
        let handle = thread::Builder::new()
            .name("superagent-ui-data".into())
            .spawn(move || {
                let _done_tx = done_tx;
                let client = (!readonly_board).then(|| ChatClient::new(&db_path));
                let mut query = initial_query;
                let mut transcript_cache = TranscriptCache::default();
                if is_shutting_down(&worker_tracker) {
                    drain_pending_writes_before_shutdown(&req_rx, client.as_ref(), &worker_tracker);
                    return;
                }
                let snap = load_snapshot_with_cache(
                    &db_path,
                    client.as_ref(),
                    &query,
                    &mut transcript_cache,
                );
                let mut is_active = snapshot_is_active(&snap);
                if ev_tx.send(WorkerEvent::Snapshot(Box::new(snap))).is_err() {
                    drain_pending_writes_before_shutdown(&req_rx, client.as_ref(), &worker_tracker);
                    return;
                }
                let mut last_poll = Instant::now();
                loop {
                    let poll_interval = if is_active {
                        ACTIVE_POLL_INTERVAL
                    } else {
                        IDLE_POLL_INTERVAL
                    };
                    let wait = poll_interval.saturating_sub(last_poll.elapsed());
                    match req_rx.recv_timeout(wait) {
                        Ok(WorkerRequest::Shutdown) => break,
                        Ok(first_req) => {
                            // Coalesce bursty query updates while preserving every write request
                            // in order. `Shutdown` acts as an ordered barrier: flush every write
                            // request queued before it before exiting.
                            let mut batch = vec![first_req];
                            let mut shutdown_seen = false;
                            while let Ok(more) = req_rx.try_recv() {
                                if matches!(more, WorkerRequest::Shutdown) {
                                    shutdown_seen = true;
                                    break;
                                }
                                if matches!(more, WorkerRequest::UpdateQuery(_))
                                    && matches!(batch.last(), Some(WorkerRequest::UpdateQuery(_)))
                                {
                                    *batch.last_mut().unwrap() = more;
                                } else {
                                    batch.push(more);
                                }
                            }
                            if shutdown_seen {
                                for req in batch {
                                    if is_write_request(&req) {
                                        execute_write_for_shutdown(
                                            client.as_ref(),
                                            req,
                                            &worker_tracker,
                                        );
                                    }
                                }
                                break;
                            }
                            let mut ev_disconnected = false;
                            let mut shutdown_during_batch = false;
                            for req in batch {
                                if ev_disconnected
                                    || shutdown_during_batch
                                    || is_shutting_down(&worker_tracker)
                                {
                                    shutdown_during_batch = true;
                                    if is_write_request(&req) {
                                        execute_write_for_shutdown(
                                            client.as_ref(),
                                            req,
                                            &worker_tracker,
                                        );
                                    }
                                    continue;
                                }
                                let write = is_write_request(&req);
                                let guard = write.then(|| WriteFinishGuard::new(&worker_tracker));
                                let out = execute_request_with_cache(
                                    &db_path,
                                    client.as_ref(),
                                    req,
                                    &mut query,
                                    &mut transcript_cache,
                                );
                                if let Some(g) = guard {
                                    let failure_msg =
                                        out.iter().find_map(unread_event_write_failure);
                                    g.complete(failure_msg);
                                }
                                for ev in out {
                                    if let WorkerEvent::Snapshot(s) = &ev {
                                        is_active = snapshot_is_active(s);
                                    }
                                    if ev_tx.send(ev).is_err() {
                                        ev_disconnected = true;
                                        break;
                                    }
                                }
                            }
                            if ev_disconnected || shutdown_during_batch {
                                drain_pending_writes_before_shutdown(
                                    &req_rx,
                                    client.as_ref(),
                                    &worker_tracker,
                                );
                                break;
                            }
                            last_poll = Instant::now();
                        }
                        Err(RecvTimeoutError::Timeout) => {
                            if is_shutting_down(&worker_tracker) {
                                drain_pending_writes_before_shutdown(
                                    &req_rx,
                                    client.as_ref(),
                                    &worker_tracker,
                                );
                                break;
                            }
                            let snap = load_snapshot_with_cache(
                                &db_path,
                                client.as_ref(),
                                &query,
                                &mut transcript_cache,
                            );
                            is_active = snapshot_is_active(&snap);
                            if ev_tx.send(WorkerEvent::Snapshot(Box::new(snap))).is_err() {
                                drain_pending_writes_before_shutdown(
                                    &req_rx,
                                    client.as_ref(),
                                    &worker_tracker,
                                );
                                break;
                            }
                            last_poll = Instant::now();
                        }
                        Err(RecvTimeoutError::Disconnected) => break,
                    }
                }
            })
            .expect("spawn superagent UI background thread");
        Self {
            tx: req_tx,
            rx: ev_rx,
            done_rx: Some(done_rx),
            thread: Some(handle),
            tracker,
            shutdown_report: None,
        }
    }

    pub fn send(&self, req: WorkerRequest) {
        let write_fail_desc = match &req {
            WorkerRequest::SubmitRouter { message_id, .. } => Some(format_direct_write_failure(
                "router",
                "router",
                message_id,
                "worker channel disconnected",
            )),
            WorkerRequest::SendAgent {
                target_kind,
                target_id,
                message_id,
                ..
            } => Some(format_direct_write_failure(
                target_kind,
                target_id,
                message_id,
                "worker channel disconnected",
            )),
            WorkerRequest::DismissHelper { session_id } => Some(format_dismiss_failure(
                session_id,
                "worker channel disconnected",
            )),
            WorkerRequest::PinThread { thread_id, .. } => {
                Some(format_pin_failure(thread_id, "worker channel disconnected"))
            }
            WorkerRequest::PromoteThread { thread_id, .. } => Some(format_promote_failure(
                thread_id,
                "worker channel disconnected",
            )),
            WorkerRequest::RenameThread { thread_id, .. } => Some(format_rename_failure(
                thread_id,
                "worker channel disconnected",
            )),
            WorkerRequest::ArchiveThread { thread_id, .. } => Some(format_archive_failure(
                thread_id,
                "worker channel disconnected",
            )),
            WorkerRequest::ApproveTask { task_id, .. } => Some(format_approve_failure(
                task_id,
                "worker channel disconnected",
            )),
            WorkerRequest::CancelTarget {
                target_kind,
                target_id,
                ..
            } => Some(format_cancel_failure(
                target_kind,
                target_id,
                "worker channel disconnected",
            )),
            WorkerRequest::RotateSession {
                target_kind,
                target_id,
                ..
            } => Some(format_rotate_session_failure(
                target_kind,
                target_id,
                "worker channel disconnected",
            )),
            WorkerRequest::ForgetMemory { scope, key, .. } => Some(format_forget_memory_failure(
                scope,
                key,
                "worker channel disconnected",
            )),
            _ => None,
        };
        if write_fail_desc.is_some() {
            let mut tr = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            tr.unfinished_writes += 1;
        }
        if self.tx.send(req).is_err()
            && let Some(msg) = write_fail_desc
        {
            let mut tr = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            tr.unfinished_writes = tr.unfinished_writes.saturating_sub(1);
            tr.unconsumed_failures.push(msg);
        }
    }

    pub fn try_recv(&self) -> Option<WorkerEvent> {
        let ev = self.rx.try_recv().ok()?;
        if let Some(msg) = unread_event_write_failure(&ev) {
            let mut tr = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(pos) = tr.unconsumed_failures.iter().position(|m| *m == msg) {
                tr.unconsumed_failures.remove(pos);
            }
        }
        Some(ev)
    }

    /// Sends a [`WorkerRequest::Shutdown`] barrier and waits up to `timeout`
    /// for all previously queued write requests to finish before joining.
    /// Returns a [`ShutdownReport`] detailing any writes still pending after
    /// `timeout` or unconsumed write failures. Idempotent across calls.
    pub fn shutdown_with_timeout(&mut self, timeout: Duration) -> ShutdownReport {
        if let Some(report) = &self.shutdown_report {
            return report.clone();
        }
        let _ = self.tx.send(WorkerRequest::Shutdown);
        {
            let mut tr = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            tr.shutting_down = true;
        }
        let finished = match self.done_rx.take() {
            Some(done_rx) => !matches!(
                done_rx.recv_timeout(timeout),
                Err(RecvTimeoutError::Timeout)
            ),
            None => true,
        };
        let mut worker_panicked = false;
        if let Some(handle) = self.thread.take()
            && (finished || handle.is_finished())
        {
            worker_panicked = handle.join().is_err();
        }
        // Drain internal `self.rx` directly (without `self.try_recv()`) so any
        // write failures never consumed by the active UI loop remain intact in
        // `WriteTracker::unconsumed_failures`.
        while self.rx.try_recv().is_ok() {}
        let report = {
            let mut tr = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
            if worker_panicked
                && !tr
                    .unconsumed_failures
                    .iter()
                    .any(|m| m.as_str() == WORKER_WRITE_PANIC_MSG)
            {
                tr.unconsumed_failures
                    .push(WORKER_THREAD_PANIC_MSG.to_owned());
            }
            ShutdownReport {
                pending_writes: tr.unfinished_writes,
                failed_writes: tr.unconsumed_failures.clone(),
            }
        };
        self.shutdown_report = Some(report.clone());
        report
    }
}

impl Drop for DataWorker {
    fn drop(&mut self) {
        let _ = self.shutdown_with_timeout(Duration::from_secs(5));
    }
}
