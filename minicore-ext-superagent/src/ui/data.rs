//! Pure-data UI snapshots and background data/IPC worker thread.
//!
//! The rendering path never touches SQLite, IPC sockets, or the filesystem.
//! All reads and IPC calls execute either via [`DataWorker`] in a dedicated
//! background thread or via the pure synchronous helpers ([`load_snapshot`],
//! [`execute_request`]) used by deterministic tests.

use std::collections::HashMap;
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
    BoardProjectSummary, BoardSnapshot, ChatMessage, DirectMessage, ReadOnlyLedger, TaskDossier,
    ThreadSummaryRow, ThreadWorkflowDetail,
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
    pub reasoning_tokens: Option<u64>,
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
            reasoning_tokens: pick_u64("reasoning_tokens"),
        };
        if ctx.model.is_none()
            && ctx.reasoning.is_none()
            && ctx.used_tokens.is_none()
            && ctx.window_tokens.is_none()
            && ctx.input_tokens.is_none()
            && ctx.output_tokens.is_none()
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

/// Native 10-frame Braille spinner matching `minicore-tui/src/ui/status/working.rs`.
pub const SPINNER_FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

/// Spinner frame duration in milliseconds (`80ms/frame`).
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
#[derive(Clone, Debug, Default)]
pub struct SessionLiveOverlay {
    pub host_status: Option<String>,
    pub last_outcome: Option<String>,
    pub live_activity: Option<String>,
    pub turn_started_at: Option<i64>,
    pub tool_count: Option<i64>,
    pub direct_chat_capable: Option<bool>,
    pub session_live: Option<bool>,
    pub context: Option<ContextTelemetry>,
    pub context_error: Option<String>,
}

/// Live Router + dispatcher status parsed from IPC `status`.
#[derive(Clone, Debug, Default)]
pub struct RouterStatus {
    pub connected: bool,
    pub error: Option<String>,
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
                        direct_chat_capable: row["direct_chat_capable"].as_bool(),
                        session_live: row["session_live"].as_bool(),
                        context: ContextTelemetry::from_json(&row["context"]),
                        context_error: str_opt(&row["context_error"]),
                    };
                    overlays.insert(sid, overlay);
                }
            }
        }
        let info = &value["router_info"];
        Self {
            connected: true,
            error: str_opt(&value["status_error"])
                .or_else(|| str_opt(&value["scheduler_error"]))
                .or_else(|| str_opt(&value["wake_error"])),
            router_state: str_opt(&value["router_state"]),
            router_live_activity: str_opt(&value["router_live_activity"]),
            router_turn_started_at: value["router_turn_started_at"].as_i64(),
            router_tool_count: value["router_tool_count"].as_i64(),
            scheduler_ready: value["scheduler_ready"]
                .as_bool()
                .or_else(|| value["scheduler_alive"].as_bool()),
            helper_automation: value["helper_automation"].as_bool().unwrap_or(false),
            helper_agent_id: str_opt(&value["helper_agent_id"]),
            router_info_model: str_opt(&info["model"]),
            router_info_reasoning: str_opt(&info["reasoning"]),
            router_context: ContextTelemetry::from_json(&value["router_context"]),
            pending: value["pending"].as_i64().unwrap_or(0),
            claimed: value["claimed"].as_i64().unwrap_or(0),
            user_unknown: value["user_unknown"].as_i64().unwrap_or(0),
            internal_unknown: value["internal_unknown"].as_i64().unwrap_or(0),
            session_overlays: overlays,
        }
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
        if self.claimed > 0
            || self.router_live_activity.is_some()
            || matches!(
                self.router_state.as_deref(),
                Some("running" | "routing" | "busy" | "active")
            )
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
#[derive(Clone, Debug)]
pub enum StreamItemKind {
    User {
        source: Option<String>,
        automation_id: Option<String>,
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

#[derive(Clone, Debug)]
pub struct StreamItem {
    pub kind: StreamItemKind,
    pub position: Option<i64>,
    pub timestamp_ms: Option<i64>,
}

/// Live or delegated transcript of one Worker or Helper session.
#[derive(Clone, Debug, Default)]
pub struct SessionTranscript {
    pub kind: String,
    pub session_id: String,
    pub items: Vec<StreamItem>,
    pub next_cursor: Option<String>,
    pub context: Option<ContextTelemetry>,
    pub context_error: Option<String>,
    pub host_status: Option<String>,
    pub live_activity: Option<String>,
    pub turn_started_at: Option<i64>,
    pub tool_count: Option<i64>,
    pub direct_chat_capable: Option<bool>,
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
            host_status: str_opt(&value["host_status"]),
            live_activity: str_opt(&value["live_activity"]),
            turn_started_at: value["turn_started_at"].as_i64(),
            tool_count: value["tool_count"].as_i64(),
            direct_chat_capable: value["direct_chat_capable"].as_bool(),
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
    let kind = match kind_str {
        "user" => StreamItemKind::User {
            source: str_opt(&value["source"]),
            automation_id: str_opt(&value["automation_id"]),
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
#[derive(Clone, Debug)]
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

/// Complete read-only UI snapshot delivered off-thread into [`crate::ui::UiApp`].
#[derive(Clone, Debug, Default)]
pub struct DataSnapshot {
    pub loaded: bool,
    pub ledger_ok: bool,
    pub ledger_error: Option<String>,
    pub projects: Vec<BoardProjectSummary>,
    pub threads: Vec<ThreadSummaryRow>,
    pub selected_thread_detail: Option<ThreadWorkflowDetail>,
    pub direct_receipts: Vec<DirectMessage>,
    pub board: Option<BoardSnapshot>,
    pub board_task_dossier: Option<TaskDossier>,
    pub chat_messages: Vec<ChatMessage>,
    pub chat_has_more: bool,
    pub router_status: RouterStatus,
    pub session_transcripts: HashMap<(String, String), SessionTranscript>,
}

/// Parameters controlling what the background worker loads on each refresh cycle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshQuery {
    pub mode: UiMode,
    pub readonly_board: bool,
    pub selected_thread_id: Option<String>,
    pub inspect_targets: Vec<(String, String)>,
    pub load_chat_stream: bool,
    pub board_scope: Option<String>,
    pub board_search: Option<String>,
    pub board_selected_task_id: Option<String>,
    pub chat_limit: usize,
    pub chat_anchor_seq: Option<i64>,
    pub unconfirmed_direct_ids: Vec<String>,
}

impl Default for RefreshQuery {
    fn default() -> Self {
        Self {
            mode: UiMode::Threads,
            readonly_board: false,
            selected_thread_id: None,
            inspect_targets: Vec::new(),
            load_chat_stream: false,
            board_scope: None,
            board_search: None,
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
    },
    SendAgent {
        target_kind: String,
        target_id: String,
        message_id: String,
        text: String,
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
    SearchChat {
        query: String,
    },
    LocateChatMessage {
        message_id: String,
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
    SearchResult {
        query: String,
        result: Result<Vec<SearchHit>, String>,
    },
    LocateResult {
        message_id: String,
        result: Result<Option<i64>, String>,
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
        return Ok(());
    }

    let threads = ledger.flow_threads()?;
    let pick_thread = query
        .selected_thread_id
        .as_deref()
        .filter(|id| threads.iter().any(|t| t.id == *id))
        .or_else(|| first_priority_thread_id(&threads));
    if let Some(id) = pick_thread {
        snap.selected_thread_detail = ledger.thread_workflow_detail(id)?;
    }
    snap.threads = threads;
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
    }

    if query.load_chat_stream {
        let (messages, has_more) =
            load_chat_messages(&ledger, query.chat_limit, query.chat_anchor_seq)?;
        snap.chat_messages = messages;
        snap.chat_has_more = has_more;
    }

    Ok(())
}

/// Returns `true` when a cached transcript belongs to an inactive, settled
/// historical session with no transient errors, partial responses, or unfinished
/// tool calls — safe to reuse across idle polls without redundant Host RPCs.
fn transcript_is_cacheable_inactive(
    kind: &str,
    sid: &str,
    tr: &SessionTranscript,
    router_status: &RouterStatus,
) -> bool {
    if tr.error.is_some() || tr.items.is_empty() {
        return false;
    }
    if kind == "router" {
        if router_status.connected && matches!(router_status.state_label(), "routing" | "queued") {
            return false;
        }
    } else {
        if let Some(ov) = router_status.session_overlays.get(sid)
            && is_session_busy(
                ov.host_status.as_deref(),
                ov.live_activity.as_deref(),
                "idle",
            )
        {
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
    let mut finished_call_ids: Vec<&str> = Vec::new();
    for item in &tr.items {
        match &item.kind {
            StreamItemKind::Assistant { partial: true, .. } => return false,
            StreamItemKind::ToolResult {
                tool_call_id: Some(cid),
                ..
            } => finished_call_ids.push(cid.as_str()),
            _ => {}
        }
    }
    for (idx, item) in tr.items.iter().enumerate() {
        if let StreamItemKind::ToolCall {
            name,
            tool_call_id,
            outcome: None,
            ..
        } = &item.kind
        {
            let matched_by_id = tool_call_id
                .as_deref()
                .is_some_and(|cid| finished_call_ids.contains(&cid));
            let matched_after = tr.items[idx + 1..].iter().any(|next| {
                matches!(&next.kind, StreamItemKind::ToolResult { name: rn, .. } if rn == name)
            });
            if !matched_by_id && !matched_after {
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
    let mut ephemeral_cache = HashMap::new();
    load_snapshot_with_cache(db_path, client, query, &mut ephemeral_cache)
}

fn load_snapshot_with_cache(
    db_path: &Path,
    client: Option<&ChatClient>,
    query: &RefreshQuery,
    transcript_cache: &mut HashMap<(String, String), SessionTranscript>,
) -> DataSnapshot {
    let mut snap = DataSnapshot {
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
        if query.mode == UiMode::Threads && snap.router_status.connected {
            for (kind, sid) in query.inspect_targets.iter().take(MAX_INSPECT_TARGETS) {
                let key = (kind.clone(), sid.clone());
                if snap.session_transcripts.contains_key(&key) {
                    continue;
                }
                if let Some(cached) = transcript_cache.get(&key)
                    && transcript_is_cacheable_inactive(kind, sid, cached, &snap.router_status)
                {
                    snap.session_transcripts.insert(key, cached.clone());
                    continue;
                }
                let fetched = match ipc.inspect_session(kind, sid, None, 40) {
                    Ok(val) => SessionTranscript::from_ipc_value(kind, sid, &val),
                    Err(err) => SessionTranscript {
                        kind: kind.clone(),
                        session_id: sid.clone(),
                        error: Some(err),
                        ..SessionTranscript::default()
                    },
                };
                if fetched.error.is_none() {
                    transcript_cache.insert(key.clone(), fetched.clone());
                } else {
                    transcript_cache.remove(&key);
                }
                snap.session_transcripts.insert(key, fetched);
            }
        }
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
    let mut ephemeral_cache = HashMap::new();
    execute_request_with_cache(db_path, client, req, query, &mut ephemeral_cache)
}

fn execute_request_with_cache(
    db_path: &Path,
    client: Option<&ChatClient>,
    req: WorkerRequest,
    query: &mut RefreshQuery,
    transcript_cache: &mut HashMap<(String, String), SessionTranscript>,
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
        } => {
            let result = match client {
                Some(ipc) => ipc
                    .submit_in_thread(&message_id, &text, thread_id.as_deref())
                    .map(|val| SendAck {
                        delivery: "submitted".to_owned(),
                        user_seq: val["user_seq"].as_i64(),
                        session_id: None,
                        message_id: val["id"].as_str().unwrap_or(&message_id).to_owned(),
                    }),
                None => Err("Router IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            if ok && let Some(tid) = thread_id {
                query.selected_thread_id = Some(tid);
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
        } => {
            let result = match client {
                Some(ipc) => ipc
                    .send_agent(&target_kind, &target_id, &message_id, &text)
                    .map(|val| SendAck {
                        delivery: val["delivery"]
                            .as_str()
                            .or_else(|| val["state"].as_str())
                            .unwrap_or("sent")
                            .to_owned(),
                        user_seq: val["user_seq"].as_i64(),
                        session_id: val["session_id"].as_str().map(str::to_owned),
                        message_id: val["message_id"]
                            .as_str()
                            .or_else(|| val["id"].as_str())
                            .unwrap_or(&message_id)
                            .to_owned(),
                    }),
                None => Err("Agent IPC unavailable in read-only mode".to_owned()),
            };
            let ok = result.is_ok();
            if let Ok(ack) = &result {
                transcript_cache.remove(&(target_kind.clone(), target_id.clone()));
                if let Some(sid) = ack.session_id.as_ref() {
                    transcript_cache.remove(&(target_kind.clone(), sid.clone()));
                }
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
        WorkerRequest::SearchChat { query: q } => {
            let result = match client {
                Some(ipc) => ipc.search(&q, 15).map(|v| SearchHit::parse_list(&v)),
                None => Err("Search IPC unavailable in read-only mode".to_owned()),
            };
            events.push(WorkerEvent::SearchResult { query: q, result });
        }
        WorkerRequest::LocateChatMessage { message_id } => {
            let result = match client {
                Some(ipc) => ipc.locate_public(&message_id).map(|v| v["seq"].as_i64()),
                None => Err("IPC unavailable in read-only mode".to_owned()),
            };
            events.push(WorkerEvent::LocateResult { message_id, result });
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
        } => {
            let res = match client {
                Some(ipc) => ipc
                    .submit_in_thread(&message_id, &text, thread_id.as_deref())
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
        } => {
            let res = match client {
                Some(ipc) => ipc
                    .send_agent(&target_kind, &target_id, &message_id, &text)
                    .map(|_| ()),
                None => Err("Agent IPC unavailable in read-only mode".to_owned()),
            };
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
                let mut transcript_cache: HashMap<(String, String), SessionTranscript> =
                    HashMap::new();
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
