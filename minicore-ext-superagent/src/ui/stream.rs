//! Native execution stream renderer shared by Worker and Helper live detail panes.
//!
//! Aligns 1:1 with `minicore-tui`:
//! - Collapses automation dispatch prompts (`source == "automation"` or
//!   `"Superagent assignment."`) into native single-line `│ ← From [auto:…]`
//!   strips that expand in place to full indented cards.
//! - Renders direct/prompt user messages via `minicore_ui_kit::rails::render_user_card`.
//! - Collapses consecutive reasoning + tool calls into native `▸ Worked` work groups
//!   (`rails::worked_group_row`), with 1 blank row below `▾ Worked`, 2-column step
//!   indentation (`GROUP_INDENT`), 1 blank row between adjacent steps, fixed 6-column
//!   left-aligned tool names, full-width dynamic subjects, right-aligned metadata
//!   (`duration` / `output_lines` / `running` / `failed`), live 3-row output previews,
//!   and structured `CardFrame::indented` cards (with top/bottom spacers and clean
//!   `$ command` / `stdout` / `── stderr ──` / footer layout, never dumping raw JSON).
//! - Renders assistant replies through `minicore-ui-kit` Markdown + `boxmaid`
//!   Mermaid previews with strictly 1 blank line before quiet closing metadata.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use jiff::tz::TimeZone;
use minicore_ui_kit::chrome;
use minicore_ui_kit::rails::{self, CardFrame, UserCardOptions};
use minicore_ui_kit::wrap;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use serde_json::Value;

use crate::ui::data::{SessionTranscript, StreamItem, StreamItemKind};
use crate::ui::layout::{
    DetailActionKind, RenderedDoc, ThemeBundle, append_callout, append_markdown_to_doc,
    count_user_card_rows, format_time_hhmm, single_line_preview, split_scoped_message,
    strip_delegation_xml,
};

/// Step indentation inside an expanded `▾ Worked` group (matches `minicore-tui`).
const GROUP_INDENT: usize = 2;

/// Live output lines shown under a folded running tool step (matches `minicore-tui`).
const LIVE_ROWS: usize = 3;

/// Max content rows shown inside an expanded tool card before overflow hint.
const EXPANDED_ROWS: usize = 24;

/// Max wrapped rows shown for a tool error block inside an expanded card.
const ERROR_ROWS: usize = 8;

struct ToolStep<'a> {
    step_idx: usize,
    name: &'a str,
    summary: &'a str,
    subject: Option<&'a str>,
    args_preview: &'a str,
    expanded_input: Option<&'a str>,
    outcome: Option<&'a str>,
    output_preview: Option<&'a str>,
    stdout: Option<&'a str>,
    stderr: Option<&'a str>,
    exit_code: Option<i64>,
    command_status: Option<&'a str>,
    error: Option<&'a str>,
    output_lines: Option<u64>,
    duration_ms: Option<u64>,
    timestamp_ms: Option<i64>,
}

enum WorkStep<'a> {
    Reasoning { text: &'a str },
    Tool(Box<ToolStep<'a>>),
}

#[derive(Default)]
struct WorkGroup<'a> {
    steps: Vec<WorkStep<'a>>,
    first_ts: Option<i64>,
    last_ts: Option<i64>,
}

impl<'a> WorkGroup<'a> {
    fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    fn record_ts(&mut self, ts: Option<i64>) {
        if let Some(t) = ts {
            if self.first_ts.is_none() {
                self.first_ts = Some(t);
            }
            self.last_ts = Some(t);
        }
    }

    fn push_reasoning(&mut self, text: &'a str, ts: Option<i64>) {
        if !text.trim().is_empty() {
            self.record_ts(ts);
            self.steps.push(WorkStep::Reasoning { text });
        }
    }

    fn push_tool(&mut self, step: ToolStep<'a>) {
        self.record_ts(step.timestamp_ms);
        self.steps.push(WorkStep::Tool(Box::new(step)));
    }
}

struct ResolvedToolOutput {
    stdout: Option<String>,
    stderr: Option<String>,
    exit_code: Option<i64>,
    command_status: Option<String>,
    error: Option<String>,
    output_lines: Option<u64>,
    duration_ms: Option<u64>,
    plain_output: Option<String>,
}

/// Renders a [`SessionTranscript`] into `doc` using native `minicore-tui`
/// automation prompt folding, `render_user_card`, collapsible `▸ Worked` work
/// groups, expandable `CardFrame::indented` tool output cards, and
/// Markdown/Mermaid replies with quiet closing metadata separated by strictly
/// 1 blank line. Every interactive toggle is namespaced by `scope` so multiple
/// steps expanded concurrently in the same Run never collide.
#[allow(clippy::too_many_arguments)]
pub fn render_session_transcript_into(
    doc: &mut RenderedDoc,
    transcript: &SessionTranscript,
    width: usize,
    session_is_active: bool,
    scope: &str,
    expanded_groups: &HashSet<(String, usize)>,
    expanded_steps: &HashSet<(String, usize)>,
    expanded_auto_prompts: &HashSet<(String, usize)>,
    expanded_user_messages: &HashSet<String>,
    tz: &TimeZone,
    theme: &ThemeBundle,
) {
    let w = width.max(12);
    let scope_key = scope.to_owned();

    let is_legacy_forbidden = transcript.error.as_deref().is_some_and(|e| {
        let lower = e.to_ascii_lowercase();
        lower.contains("forbidden") && (lower.contains("-32000") || lower.contains("history.read"))
    });
    let is_delegated_router = transcript.source.as_deref() == Some("delegated_router")
        || transcript.history_source.as_deref() == Some("router")
        || transcript.notice.is_some()
        || transcript.note.is_some()
        || (transcript.kind == "helper" && is_legacy_forbidden);

    if is_delegated_router {
        let raw_notice = transcript
            .notice
            .as_deref()
            .or(transcript.note.as_deref())
            .unwrap_or("Delegated via Router · showing Router-captured prompt & result");
        let display_notice = if raw_notice.contains("Delegated via Router") {
            "Delegated via Router · showing Router-captured prompt & result".to_owned()
        } else {
            raw_notice.to_owned()
        };
        doc.push_blank();
        doc.push_chrome(Line::from(vec![
            Span::raw("  "),
            Span::styled(
                single_line_preview(&display_notice, w.saturating_sub(2)),
                theme.styles.meta(),
            ),
        ]));
    }

    if let Some(err) = &transcript.error
        && !(is_delegated_router && (is_legacy_forbidden || !transcript.items.is_empty()))
    {
        doc.push_blank();
        append_callout(
            doc,
            w,
            "! TRANSCRIPT UNAVAILABLE",
            err,
            theme.surface.callout_block_rail_style(),
            theme
                .surface
                .callout_block_rail_style()
                .add_modifier(Modifier::BOLD),
            theme.styles.text(),
        );
    }

    if transcript.items.is_empty() {
        return;
    }

    // Index tool results by `tool_call_id` so each call pairs cleanly with its result.
    let mut results_by_id: HashMap<&str, usize> = HashMap::new();
    for (idx, item) in transcript.items.iter().enumerate() {
        if let StreamItemKind::ToolResult {
            tool_call_id: Some(cid),
            ..
        } = &item.kind
        {
            results_by_id.insert(cid.as_str(), idx);
        }
    }

    let mut consumed_results: HashSet<usize> = HashSet::new();
    let mut pending_group = WorkGroup::default();
    let mut group_counter: usize = 0;
    let mut step_counter: usize = 0;
    let mut auto_prompt_counter: usize = 0;

    let flush_group =
        |doc: &mut RenderedDoc, group: &mut WorkGroup<'_>, group_counter: &mut usize| {
            if group.is_empty() {
                return;
            }
            let gidx = *group_counter;
            *group_counter += 1;
            let taken = std::mem::take(group);
            render_work_group(
                doc,
                &taken,
                scope,
                gidx,
                session_is_active,
                expanded_groups.contains(&(scope_key.clone(), gidx)),
                expanded_steps,
                w,
                tz,
                theme,
            );
        };

    for (idx, item) in transcript.items.iter().enumerate() {
        match &item.kind {
            StreamItemKind::User {
                source,
                automation_id,
                text,
                state,
            } => {
                if text.trim().is_empty() {
                    continue;
                }
                flush_group(doc, &mut pending_group, &mut group_counter);
                doc.push_blank();

                let is_automation = match source.as_deref() {
                    Some("automation") => true,
                    Some("user") => false,
                    _ => text.trim_start().starts_with("Superagent assignment."),
                };

                if is_automation {
                    let pidx = auto_prompt_counter;
                    auto_prompt_counter += 1;
                    render_automation_prompt(
                        doc,
                        scope,
                        pidx,
                        automation_id.as_deref(),
                        text,
                        item.timestamp_ms,
                        expanded_auto_prompts.contains(&(scope_key.clone(), pidx)),
                        w,
                        tz,
                        theme,
                    );
                    continue;
                }

                let (scoped, body) = split_scoped_message(text);
                let display_body = if body.trim().is_empty() {
                    text.as_str()
                } else {
                    body
                };
                let mut prefix_rows: Vec<Vec<Span<'static>>> = Vec::new();
                if let Some((scope, task_short)) = scoped {
                    let label = match task_short {
                        Some(short) => format!("↪ {scope} · #{short}"),
                        None => format!("↪ {scope}"),
                    };
                    prefix_rows.push(vec![Span::styled(label, theme.surface.tag_project_style())]);
                }

                let mut meta_parts: Vec<String> = Vec::new();
                if source.as_deref() == Some("direct") {
                    meta_parts.push("direct".to_owned());
                }
                if let Some(ts) = item.timestamp_ms {
                    meta_parts.push(format_time_hhmm(ts, tz));
                }
                if let Some(st) = state.as_deref()
                    && !st.eq_ignore_ascii_case("delivered")
                    && !st.eq_ignore_ascii_case("direct")
                {
                    meta_parts.push(st.to_owned());
                }
                let card_w = w.max(rails::MIN_WIDTH);
                let is_long_user = count_user_card_rows(display_body, card_w) > 12;
                let msg_key = match item.position {
                    Some(pos) => format!("stream:{scope}:pos:{pos}"),
                    None => format!("stream:{scope}:idx:{idx}"),
                };
                let user_expanded = is_long_user && expanded_user_messages.contains(&msg_key);
                if user_expanded {
                    meta_parts.push("▴ collapse".to_owned());
                }
                let meta_joined = meta_parts.join(" · ");
                let card_start = doc.lines.len();
                let opts = UserCardOptions {
                    styles: theme.styles,
                    width: card_w,
                    meta_text: (!meta_joined.is_empty()).then_some(meta_joined.as_str()),
                    prefix_rows: &prefix_rows,
                    max_collapsed_rows: Some(12),
                    expanded: user_expanded,
                    rail_override: None,
                };
                for line in rails::render_user_card(display_body, &opts, |_, _, _| {}) {
                    doc.push_line(line);
                }
                if is_long_user {
                    let toggle_row = if !user_expanded {
                        (card_start..doc.lines.len())
                            .find(|&r| doc.lines[r].to_string().contains("more lines"))
                            .unwrap_or_else(|| doc.lines.len().saturating_sub(2))
                    } else {
                        doc.lines.len().saturating_sub(2)
                    };
                    doc.push_inline_action(
                        toggle_row,
                        0,
                        card_w,
                        DetailActionKind::ToggleUserMessage(msg_key),
                    );
                }
            }
            StreamItemKind::Assistant {
                model,
                text,
                reasoning,
                partial,
            } => {
                let cleaned_text = strip_delegation_xml(text);
                let has_text = !cleaned_text.trim().is_empty();
                let has_reasoning = reasoning.as_deref().is_some_and(|r| !r.trim().is_empty());
                if !has_reasoning && !has_text && !*partial {
                    continue;
                }

                if let Some(thought) = reasoning.as_deref()
                    && has_reasoning
                {
                    pending_group.push_reasoning(thought, item.timestamp_ms);
                }

                if !has_text && !*partial {
                    // Reasoning-only turn stays folded inside the active WorkGroup.
                    continue;
                }

                flush_group(doc, &mut pending_group, &mut group_counter);
                doc.push_blank();

                if has_text {
                    append_markdown_to_doc(
                        doc,
                        &cleaned_text,
                        w,
                        rails::INSET,
                        theme.styles.text(),
                        theme,
                    );
                    // Strictly 1 blank row between reply body and closing metadata.
                    doc.ensure_single_blank();
                }

                // Quiet closing metadata row after the assistant reply (no repetitive pre-header).
                let mut closing: Vec<String> = Vec::new();
                if *partial {
                    closing.push("● streaming…".to_owned());
                } else if let Some(m) = model.as_deref().filter(|m| !m.trim().is_empty()) {
                    closing.push(m.to_owned());
                } else {
                    closing.push("completed".to_owned());
                }
                if let Some(ts) = item.timestamp_ms {
                    closing.push(format_time_hhmm(ts, tz));
                }
                if is_delegated_router {
                    closing.push("delegated via Router".to_owned());
                }
                let style = if *partial {
                    theme.styles.accent()
                } else {
                    theme.styles.meta()
                };
                doc.push_chrome(Line::from(vec![
                    Span::raw("  "),
                    Span::styled(
                        single_line_preview(&closing.join(" · "), w.saturating_sub(2)),
                        style,
                    ),
                ]));
            }
            StreamItemKind::ToolCall {
                name,
                summary,
                subject,
                args_preview,
                expanded_input,
                tool_call_id,
                outcome: call_outcome,
            } => {
                let matched = if let Some(cid) = tool_call_id.as_deref() {
                    results_by_id.get(cid).copied()
                } else {
                    find_adjacent_result(&transcript.items, idx, name, &consumed_results)
                };
                let (
                    outcome,
                    output_preview,
                    stdout,
                    stderr,
                    exit_code,
                    command_status,
                    error,
                    output_lines,
                    duration_ms,
                ) = if let Some(ridx) = matched {
                    consumed_results.insert(ridx);
                    match &transcript.items[ridx].kind {
                        StreamItemKind::ToolResult {
                            outcome,
                            output_preview,
                            stdout,
                            stderr,
                            exit_code,
                            command_status,
                            error,
                            output_lines,
                            duration_ms,
                            ..
                        } => (
                            outcome.as_deref().or(call_outcome.as_deref()),
                            Some(output_preview.as_str()),
                            stdout.as_deref(),
                            stderr.as_deref(),
                            *exit_code,
                            command_status.as_deref(),
                            error.as_deref(),
                            *output_lines,
                            *duration_ms,
                        ),
                        _ => (
                            call_outcome.as_deref(),
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                        ),
                    }
                } else {
                    (
                        call_outcome.as_deref(),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                };
                let step_idx = step_counter;
                step_counter += 1;
                pending_group.push_tool(ToolStep {
                    step_idx,
                    name,
                    summary,
                    subject: subject.as_deref(),
                    args_preview,
                    expanded_input: expanded_input.as_deref(),
                    outcome,
                    output_preview,
                    stdout,
                    stderr,
                    exit_code,
                    command_status,
                    error,
                    output_lines,
                    duration_ms,
                    timestamp_ms: item.timestamp_ms,
                });
            }
            StreamItemKind::ToolResult {
                name,
                outcome,
                output_preview,
                stdout,
                stderr,
                exit_code,
                command_status,
                error,
                output_lines,
                duration_ms,
                ..
            } => {
                if consumed_results.contains(&idx) {
                    continue;
                }
                let step_idx = step_counter;
                step_counter += 1;
                pending_group.push_tool(ToolStep {
                    step_idx,
                    name,
                    summary: name,
                    subject: None,
                    args_preview: "",
                    expanded_input: None,
                    outcome: outcome.as_deref(),
                    output_preview: Some(output_preview.as_str()),
                    stdout: stdout.as_deref(),
                    stderr: stderr.as_deref(),
                    exit_code: *exit_code,
                    command_status: command_status.as_deref(),
                    error: error.as_deref(),
                    output_lines: *output_lines,
                    duration_ms: *duration_ms,
                    timestamp_ms: item.timestamp_ms,
                });
            }
            StreamItemKind::Compaction { text } => {
                flush_group(doc, &mut pending_group, &mut group_counter);
                doc.push_blank();
                let preview = single_line_preview(text, w.saturating_sub(24).max(8));
                doc.push_chrome(Line::from(vec![
                    Span::styled("  ── Context compacted ", theme.styles.faint()),
                    Span::styled(preview, theme.styles.meta()),
                    Span::styled(" ──", theme.styles.faint()),
                ]));
            }
        }
    }

    flush_group(doc, &mut pending_group, &mut group_counter);
}

#[allow(clippy::too_many_arguments)]
fn render_automation_prompt(
    doc: &mut RenderedDoc,
    scope: &str,
    prompt_idx: usize,
    automation_id: Option<&str>,
    text: &str,
    timestamp_ms: Option<i64>,
    expanded: bool,
    width: usize,
    tz: &TimeZone,
    theme: &ThemeBundle,
) {
    let handle = format!("[auto:{}]", automation_id.unwrap_or("superagent"));
    let clean_handle = wrap::sanitize(&handle).into_owned();
    let preview = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(one_line)
        .unwrap_or_default();
    let line_count = text.lines().count();

    let mut left = vec![
        rails::chrome_span(Span::styled("│ ", theme.styles.amber())),
        Span::styled(
            format!("← From {clean_handle}"),
            theme.styles.amber().add_modifier(Modifier::BOLD),
        ),
    ];
    if !preview.is_empty() {
        left.push(Span::styled(" · ", theme.styles.meta()));
        left.push(Span::styled(preview, theme.styles.text()));
    }

    let mut right = Vec::new();
    if line_count > 1 {
        right.push(Span::styled(
            rails::plural(line_count as u64, "line"),
            theme.styles.meta(),
        ));
    }
    if let Some(ts) = timestamp_ms {
        if !right.is_empty() {
            right.push(Span::styled(" · ", theme.styles.meta()));
        }
        right.push(Span::styled(format_time_hhmm(ts, tz), theme.styles.meta()));
    }

    let header_row = doc.lines.len();
    doc.push_line(Line::from(row_spans(left, right, width)));
    doc.push_inline_action(
        header_row,
        0,
        width.max(1),
        DetailActionKind::ToggleAutomationPrompt {
            scope: scope.to_owned(),
            item_idx: prompt_idx,
        },
    );

    if !expanded {
        return;
    }

    if let Some(frame) = CardFrame::indented(width, theme.styles.card_rail(), theme.styles.card()) {
        doc.push_line(frame.spacer());
        let mut card_header = vec![Span::styled(
            format!(
                "← From {}",
                wrap::truncate(&clean_handle, frame.inner.saturating_sub(14))
            ),
            theme.styles.amber().add_modifier(Modifier::BOLD),
        )];
        if let Some(ts) = timestamp_ms {
            card_header.push(Span::styled(" · ", theme.styles.meta()));
            card_header.push(Span::styled(format_time_hhmm(ts, tz), theme.styles.meta()));
        }
        doc.push_line(frame.row(card_header));
        if !text.trim().is_empty() {
            doc.push_line(frame.spacer());
            let sanitized = wrap::sanitize(text);
            for logical in sanitized.split('\n') {
                for wrapped in wrap::wrap_line(logical, frame.inner) {
                    doc.push_line(frame.row(vec![Span::styled(wrapped, theme.styles.text())]));
                }
            }
        }
        doc.push_line(frame.spacer());
    } else {
        let meta = timestamp_ms.map(|ts| format!("{clean_handle} · {}", format_time_hhmm(ts, tz)));
        let opts = UserCardOptions {
            styles: theme.styles,
            width: width.max(rails::MIN_WIDTH),
            meta_text: meta.as_deref(),
            prefix_rows: &[],
            max_collapsed_rows: None,
            expanded: true,
            rail_override: Some(theme.styles.amber()),
        };
        for line in rails::render_user_card(text, &opts, |_, _, _| {}) {
            doc.push_line(line);
        }
    }
}

fn find_adjacent_result(
    items: &[StreamItem],
    call_idx: usize,
    call_name: &str,
    consumed: &HashSet<usize>,
) -> Option<usize> {
    let limit = (call_idx + 4).min(items.len());
    for (idx, item) in items.iter().enumerate().take(limit).skip(call_idx + 1) {
        if consumed.contains(&idx) {
            continue;
        }
        if let StreamItemKind::ToolResult {
            name,
            tool_call_id: None,
            ..
        } = &item.kind
            && name == call_name
        {
            return Some(idx);
        }
    }
    None
}

fn resolve_tool_output(step: &ToolStep<'_>) -> ResolvedToolOutput {
    let mut stdout = step.stdout.map(str::to_owned);
    let mut stderr = step.stderr.map(str::to_owned);
    let mut exit_code = step.exit_code;
    let mut command_status = step.command_status.map(str::to_owned);
    let mut error = step.error.map(str::to_owned);
    let mut output_lines = step.output_lines;
    let mut duration_ms = step.duration_ms;
    let mut recognized_command_json = false;

    if let Some(raw) = step.output_preview.map(str::trim).filter(|s| !s.is_empty())
        && raw.starts_with('{')
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(raw)
    {
        let status_val = map
            .get("status")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let has_cmd_status = status_val.is_some_and(|s| {
            matches!(
                s.to_ascii_lowercase().as_str(),
                "exited"
                    | "timed_out"
                    | "failed"
                    | "running"
                    | "cancelled"
                    | "interrupted"
                    | "denied"
            )
        });
        let has_cmd_fields = map.contains_key("stdout")
            || map.contains_key("stderr")
            || map.contains_key("exit_code")
            || has_cmd_status;

        if has_cmd_fields {
            recognized_command_json = true;
            if stdout.is_none()
                && let Some(s) = map.get("stdout").and_then(Value::as_str)
            {
                stdout = Some(s.to_owned());
            }
            if stderr.is_none()
                && let Some(s) = map.get("stderr").and_then(Value::as_str)
            {
                stderr = Some(s.to_owned());
            }
            if exit_code.is_none() {
                exit_code = map.get("exit_code").and_then(Value::as_i64);
            }
            if command_status.is_none() && has_cmd_status {
                command_status = status_val.map(str::to_owned);
            }
            if error.is_none()
                && let Some(e) = map
                    .get("error")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                error = Some(e.to_owned());
            }
            if duration_ms.is_none() {
                duration_ms = map.get("duration_ms").and_then(Value::as_u64);
            }
            if output_lines.is_none() {
                output_lines = map.get("output_lines").and_then(Value::as_u64);
            }
        }
    }

    let plain_output = if recognized_command_json || stdout.is_some() || stderr.is_some() {
        None
    } else {
        step.output_preview
            .filter(|s| !s.trim().is_empty())
            .map(|out| {
                let cleaned = strip_delegation_xml(out);
                if cleaned.trim().is_empty() {
                    out.to_owned()
                } else {
                    cleaned
                }
            })
    };

    if output_lines.is_none() {
        let count = stdout
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(count_nonempty_trailing_lines)
            .unwrap_or(0)
            + stderr
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(count_nonempty_trailing_lines)
                .unwrap_or(0)
            + plain_output
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(count_nonempty_trailing_lines)
                .unwrap_or(0);
        if count > 0 {
            output_lines = Some(count as u64);
        }
    }

    ResolvedToolOutput {
        stdout,
        stderr,
        exit_code,
        command_status,
        error,
        output_lines,
        duration_ms,
        plain_output,
    }
}

fn count_nonempty_trailing_lines(text: &str) -> usize {
    let lines: Vec<&str> = text.lines().collect();
    let mut n = lines.len();
    while n > 0 && lines[n - 1].is_empty() {
        n -= 1;
    }
    n
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StepStatus {
    Running,
    Succeeded,
    Stopped,
    Failed,
}

fn classify_step_status(
    step: &ToolStep<'_>,
    resolved: &ResolvedToolOutput,
    session_is_active: bool,
) -> StepStatus {
    let outcome_lower = step.outcome.map(str::to_ascii_lowercase);
    let cmd_lower = resolved
        .command_status
        .as_deref()
        .map(str::to_ascii_lowercase);

    if matches!(
        outcome_lower.as_deref(),
        Some("denied" | "cancelled" | "interrupted")
    ) || matches!(
        cmd_lower.as_deref(),
        Some("denied" | "cancelled" | "interrupted")
    ) {
        return StepStatus::Stopped;
    }

    let failed = resolved.error.is_some()
        || matches!(
            outcome_lower.as_deref(),
            Some("error" | "failed" | "failure" | "timeout" | "timed_out")
        )
        || matches!(cmd_lower.as_deref(), Some("timed_out" | "failed"))
        || resolved.exit_code.is_some_and(|code| code != 0);
    if failed {
        return StepStatus::Failed;
    }

    let finished = step.outcome.is_some()
        || step.output_preview.is_some()
        || resolved.stdout.is_some()
        || resolved.stderr.is_some()
        || resolved.exit_code.is_some()
        || resolved.command_status.is_some()
        || resolved.error.is_some();

    if !finished && session_is_active {
        StepStatus::Running
    } else {
        StepStatus::Succeeded
    }
}

fn is_file_write_tool(name: &str) -> bool {
    matches!(name, "write" | "edit" | "apply_patch")
}

#[allow(clippy::too_many_arguments)]
fn render_work_group(
    doc: &mut RenderedDoc,
    group: &WorkGroup<'_>,
    scope: &str,
    group_idx: usize,
    session_is_active: bool,
    expanded: bool,
    expanded_steps: &HashSet<(String, usize)>,
    width: usize,
    tz: &TimeZone,
    theme: &ThemeBundle,
) {
    doc.push_blank();

    let mut tool_count = 0u64;
    let mut thought_count = 0u64;
    let mut failed_count = 0u64;
    let mut active_tool: Option<String> = None;

    for step in &group.steps {
        match step {
            WorkStep::Reasoning { .. } => thought_count += 1,
            WorkStep::Tool(t) => {
                tool_count += 1;
                let resolved = resolve_tool_output(t);
                match classify_step_status(t, &resolved, session_is_active) {
                    StepStatus::Failed => failed_count += 1,
                    StepStatus::Running => {
                        let subj = resolve_tool_subject(t);
                        active_tool = Some(if subj.is_empty() {
                            t.name.to_owned()
                        } else {
                            format!("{} {subj}", t.name)
                        });
                    }
                    StepStatus::Succeeded | StepStatus::Stopped => {}
                }
            }
        }
    }

    let label = if active_tool.is_some() {
        "● Working"
    } else {
        "Worked"
    };

    let mut meta_parts: Vec<String> = Vec::new();
    // Use opening clock (`first_ts`) so the timestamp stays steady while running
    // (aligned with `minicore-tui/src/ui/blocks/group.rs:100-121`).
    if let Some(ts) = group.first_ts.or(group.last_ts) {
        meta_parts.push(format_time_hhmm(ts, tz));
    }
    let group_dur_ms = match (group.first_ts, group.last_ts) {
        (Some(first), Some(last)) if last > first => Some((last - first) as u64),
        _ => {
            let sum: u64 = group
                .steps
                .iter()
                .filter_map(|s| match s {
                    WorkStep::Tool(t) => t.duration_ms,
                    WorkStep::Reasoning { .. } => None,
                })
                .sum();
            (sum > 0).then_some(sum)
        }
    };
    if let Some(dur) = group_dur_ms {
        meta_parts.push(format_duration_ms(dur));
    }
    if tool_count > 0 {
        meta_parts.push(rails::plural(tool_count, "tool"));
    } else if thought_count > 0 {
        meta_parts.push(rails::plural(thought_count, "thought"));
    }
    if failed_count > 0 {
        meta_parts.push(format!("{failed_count} failed"));
    }
    if let Some(active) = active_tool {
        meta_parts.push(single_line_preview(&active, 32));
    }
    let meta = meta_parts.join(" · ");

    let header_row = doc.lines.len();
    doc.push_chrome(rails::worked_group_row(
        expanded,
        label,
        &meta,
        theme.styles,
        width.max(rails::MIN_WIDTH),
    ));
    doc.push_inline_action(
        header_row,
        0,
        width.saturating_sub(2).max(1),
        DetailActionKind::ToggleToolCard {
            scope: scope.to_owned(),
            card_idx: group_idx,
        },
    );

    if !expanded {
        return;
    }

    // Native `minicore-tui` vertical rhythm: 1 blank row directly under `▾ Worked`,
    // and strictly 1 blank row between adjacent steps inside the group.
    doc.push_blank();

    let step_width = width.saturating_sub(GROUP_INDENT).max(rails::MIN_WIDTH);
    for (step_i, step) in group.steps.iter().enumerate() {
        if step_i > 0 {
            doc.push_blank();
        }
        match step {
            WorkStep::Reasoning { text } => {
                render_indented_reasoning(doc, text, step_width, theme);
            }
            WorkStep::Tool(t) => {
                render_work_tool_step(
                    doc,
                    t,
                    scope,
                    session_is_active,
                    expanded_steps.contains(&(scope.to_owned(), t.step_idx)),
                    width,
                    step_width,
                    theme,
                );
            }
        }
    }
}

fn render_indented_reasoning(
    doc: &mut RenderedDoc,
    text: &str,
    step_width: usize,
    theme: &ThemeBundle,
) {
    let clean = wrap::sanitize(text);
    let inner = step_width.saturating_sub(4).max(8);
    let lines = wrap::wrap_prefix(&clean, inner, 6);
    for (idx, line) in lines.into_iter().enumerate() {
        let lead = if idx == 0 { "∴ " } else { "  " };
        let style = if idx == 0 {
            theme.styles.reasoning_rail()
        } else {
            theme.styles.faint()
        };
        let rendered = Line::from(vec![
            Span::styled(lead, style),
            Span::styled(line, theme.styles.faint()),
        ]);
        doc.push_chrome(rails::indent(rendered, GROUP_INDENT));
    }
}

#[allow(clippy::too_many_arguments)]
fn render_work_tool_step(
    doc: &mut RenderedDoc,
    step: &ToolStep<'_>,
    scope: &str,
    session_is_active: bool,
    step_expanded: bool,
    full_width: usize,
    step_width: usize,
    theme: &ThemeBundle,
) {
    let resolved = resolve_tool_output(step);
    let status = classify_step_status(step, &resolved, session_is_active);

    let (glyph, glyph_style, rail_style, bg_style) = match status {
        StepStatus::Running => (
            "●",
            theme.styles.accent(),
            theme.styles.card_rail(),
            theme.styles.card(),
        ),
        StepStatus::Succeeded => (
            "✓",
            theme.styles.success(),
            theme.styles.card_success_rail(),
            theme.styles.card_success(),
        ),
        StepStatus::Stopped => (
            "⊘",
            theme.styles.meta(),
            theme.styles.card_rail(),
            theme.styles.card(),
        ),
        StepStatus::Failed => (
            "✗",
            theme.styles.failure(),
            theme.styles.card_failure_rail(),
            theme.styles.card_failure(),
        ),
    };

    let subject = resolve_tool_subject(step);
    let subject_one_line = one_line(subject.trim_start_matches("$ "));

    let right = tool_header_meta(step, &resolved, status, theme);
    let padded_name = format!("{:<6}", step.name);
    let mut left = vec![
        rails::chrome_span(Span::styled(format!("{glyph} "), glyph_style)),
        Span::styled(padded_name, theme.styles.tool_title()),
    ];
    if !subject_one_line.is_empty() {
        left.push(Span::raw(" "));
        left.push(Span::styled(subject_one_line, theme.styles.tool_output()));
    }

    let header_line = Line::from(row_spans(left, right, step_width));
    let header_clipped = header_line
        .spans
        .iter()
        .any(|span| span.content.ends_with('…'));

    let row_idx = doc.lines.len();
    doc.push_line(rails::indent(header_line, GROUP_INDENT));
    doc.push_inline_action(
        row_idx,
        0,
        full_width.max(1),
        DetailActionKind::ToggleToolStep {
            scope: scope.to_owned(),
            step_idx: step.step_idx,
        },
    );

    // Folded running tool: show up to 3 newest live output lines (`    │ <line>`).
    if !step_expanded {
        if status == StepStatus::Running {
            let live_lines = collect_output_lines(&resolved);
            let start = live_lines.len().saturating_sub(LIVE_ROWS);
            for line in &live_lines[start..] {
                let row = Line::from(vec![
                    rails::chrome_span(Span::styled("  │ ", theme.styles.meta())),
                    Span::styled(
                        wrap::truncate(&one_line(line), step_width.saturating_sub(5)),
                        theme.styles.tool_output(),
                    ),
                ]);
                doc.push_line(rails::indent(row, GROUP_INDENT));
            }
        }
        return;
    }

    // Expanded tool card: `CardFrame::indented` inside `step_width`, then shifted
    // by `GROUP_INDENT` so the rail sits at col 4 under the tool name (1:1 native).
    let Some(frame) = CardFrame::indented(step_width, rail_style, bg_style) else {
        return;
    };
    let push_card = |doc: &mut RenderedDoc, line: Line<'static>| {
        doc.push_line(rails::indent(line, GROUP_INDENT));
    };

    push_card(doc, frame.spacer());
    let mut wrote_section = false;

    if step.name == "bash" {
        let cmd = resolve_bash_command(step, &subject);
        if !cmd.is_empty() {
            let cmd_display = format!("$ {}", cmd.trim_start_matches("$ ").trim());
            for line in cmd_display
                .lines()
                .take(EXPANDED_ROWS)
                .flat_map(|l| wrap::wrap_line(&wrap::sanitize(l), frame.inner))
            {
                push_card(
                    doc,
                    frame.row(vec![Span::styled(
                        line,
                        theme.styles.tool_output().add_modifier(Modifier::BOLD),
                    )]),
                );
                wrote_section = true;
            }
        }

        let stdout_clean = resolved
            .stdout
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                resolved
                    .plain_output
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
            });
        let stderr_clean = resolved.stderr.as_deref().filter(|s| !s.trim().is_empty());

        if let Some(out) = stdout_clean {
            if wrote_section {
                push_card(doc, frame.spacer());
            }
            push_truncated_lines(
                doc,
                &frame,
                out,
                theme.styles.tool_output(),
                EXPANDED_ROWS,
                true,
                theme,
            );
            wrote_section = true;
        }

        if let Some(err_out) = stderr_clean {
            if wrote_section {
                push_card(doc, frame.spacer());
            }
            push_card(
                doc,
                frame.chrome_row(vec![Span::styled("── stderr ──", theme.styles.meta())]),
            );
            let err_style = if status == StepStatus::Failed {
                theme.styles.failure()
            } else {
                theme.styles.tool_output()
            };
            push_truncated_lines(doc, &frame, err_out, err_style, 16, false, theme);
            wrote_section = true;
        }

        if let Some(err) = resolved.error.as_deref()
            && stderr_clean.is_none_or(|s| !s.contains(err))
            && stdout_clean.is_none_or(|s| !s.contains(err))
        {
            if wrote_section {
                push_card(doc, frame.spacer());
            }
            push_error_rows(doc, &frame, [err], theme);
            wrote_section = true;
        }

        if !wrote_section
            || (status == StepStatus::Running && stdout_clean.is_none() && stderr_clean.is_none())
        {
            if wrote_section {
                push_card(doc, frame.spacer());
            }
            let msg = if status == StepStatus::Running {
                "running…"
            } else {
                step.outcome.unwrap_or("completed")
            };
            push_card(
                doc,
                frame.chrome_row(vec![Span::styled(msg.to_owned(), theme.styles.meta())]),
            );
        }

        // Bash footer: `Took 0.3s · exit 1` / `timed out`.
        let mut footer: Vec<Span<'static>> = Vec::new();
        if let Some(ms) = resolved.duration_ms {
            footer.push(Span::styled(
                format!("Took {}", format_duration_ms(ms)),
                theme.styles.meta(),
            ));
        }
        let end_label = command_end_label(&resolved);
        if let Some(label) = end_label {
            if !footer.is_empty() {
                footer.push(Span::styled(" · ", theme.styles.meta()));
            }
            footer.push(Span::styled(label, theme.styles.failure()));
        } else if resolved
            .command_status
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("failed"))
        {
            if !footer.is_empty() {
                footer.push(Span::styled(" · ", theme.styles.meta()));
            }
            footer.push(Span::styled("failed", theme.styles.failure()));
        }
        if !footer.is_empty() {
            push_card(doc, frame.spacer());
            push_card(doc, frame.chrome_row(footer));
        }
    } else {
        // Non-bash tools: patch/diff input, write input, or long arguments + clean output/error.
        let is_patch = matches!(step.name, "apply_patch" | "edit");
        let is_write = step.name == "write";
        let failed = status == StepStatus::Failed;

        let patch_source = if is_patch {
            step.expanded_input
                .map(str::to_owned)
                .or_else(|| extract_json_multiline_field(step.args_preview, "patch"))
        } else {
            None
        };

        let mut showed_input_body = false;
        if let Some(patch_text) = patch_source.as_deref()
            && (!failed || resolved.plain_output.is_none() && resolved.error.is_none())
        {
            let mut filtered = patch_text.lines().filter(|line| !is_patch_noise(line));
            let shown: Vec<&str> = filtered.by_ref().take(EXPANDED_ROWS).collect();
            let hidden = filtered.count();
            for line in shown {
                let style = if is_patch_header(line) {
                    theme.styles.dim()
                } else {
                    theme.styles.patch(line)
                };
                let text = wrap::truncate(&wrap::sanitize(line), frame.inner);
                push_card(doc, frame.row(vec![Span::styled(text, style)]));
                wrote_section = true;
                showed_input_body = true;
            }
            if hidden > 0 {
                push_card(
                    doc,
                    frame.chrome_row(vec![Span::styled(
                        format!("… {}", rails::plural(hidden as u64, "more line")),
                        theme.styles.meta(),
                    )]),
                );
            }
        } else if is_write
            && let Some(content) = step.expanded_input
            && (!failed || resolved.plain_output.is_none() && resolved.error.is_none())
        {
            push_truncated_lines(
                doc,
                &frame,
                content,
                theme.styles.tool_output(),
                EXPANDED_ROWS,
                false,
                theme,
            );
            wrote_section = true;
            showed_input_body = true;
        }

        if !showed_input_body {
            let arg_text = resolve_non_bash_arguments(step, &subject, header_clipped);
            if let Some(args) = arg_text {
                push_card(
                    doc,
                    frame.chrome_row(vec![Span::styled("Arguments", theme.styles.meta())]),
                );
                let mut rows = args
                    .lines()
                    .flat_map(|l| wrap::wrap_line(&wrap::sanitize(l), frame.inner));
                for line in rows.by_ref().take(12) {
                    push_card(
                        doc,
                        frame.row(vec![Span::styled(line, theme.styles.tool_output())]),
                    );
                }
                if rows.next().is_some() {
                    push_card(
                        doc,
                        frame.chrome_row(vec![Span::styled(
                            "… more arguments",
                            theme.styles.meta(),
                        )]),
                    );
                }
                wrote_section = true;
            }
        }

        if let Some(err) = resolved.error.as_deref() {
            if wrote_section {
                push_card(doc, frame.spacer());
            }
            push_error_rows(doc, &frame, [err], theme);
            wrote_section = true;
        }

        let output_text = resolved
            .stdout
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                resolved
                    .plain_output
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
            });
        if let Some(out) = output_text {
            if wrote_section {
                push_card(doc, frame.spacer());
            }
            if failed {
                push_error_rows(doc, &frame, out.lines(), theme);
            } else {
                push_truncated_lines(
                    doc,
                    &frame,
                    out,
                    theme.styles.tool_output(),
                    EXPANDED_ROWS,
                    false,
                    theme,
                );
            }
            wrote_section = true;
        }

        if let Some(err_out) = resolved.stderr.as_deref().filter(|s| !s.trim().is_empty()) {
            if wrote_section {
                push_card(doc, frame.spacer());
            }
            push_card(
                doc,
                frame.chrome_row(vec![Span::styled("── stderr ──", theme.styles.meta())]),
            );
            push_error_rows(doc, &frame, err_out.lines(), theme);
            wrote_section = true;
        }

        if !wrote_section {
            let msg = if status == StepStatus::Running {
                "running…"
            } else {
                step.outcome.unwrap_or("completed")
            };
            push_card(
                doc,
                frame.chrome_row(vec![Span::styled(msg.to_owned(), theme.styles.meta())]),
            );
        }
    }

    push_card(doc, frame.spacer());
}

fn push_truncated_lines(
    doc: &mut RenderedDoc,
    frame: &CardFrame,
    text: &str,
    style: Style,
    limit: usize,
    tail: bool,
    theme: &ThemeBundle,
) {
    let all: Vec<&str> = text.lines().collect();
    let mut count = all.len();
    while count > 0 && all[count - 1].is_empty() {
        count -= 1;
    }
    let slice = &all[..count];
    let shown = limit.min(count);
    let hidden = count.saturating_sub(shown);
    let visible = if tail {
        &slice[count - shown..]
    } else {
        &slice[..shown]
    };

    if tail && hidden > 0 {
        let hint = format!("… {}", rails::plural(hidden as u64, "earlier line"));
        doc.push_line(rails::indent(
            frame.chrome_row(vec![Span::styled(
                wrap::truncate(&hint, frame.inner),
                theme.styles.meta(),
            )]),
            GROUP_INDENT,
        ));
    }

    for line in visible {
        let text = wrap::truncate(&wrap::sanitize(line), frame.inner);
        doc.push_line(rails::indent(
            frame.row(vec![Span::styled(text, style)]),
            GROUP_INDENT,
        ));
    }

    if !tail && hidden > 0 {
        let hint = format!("… {}", rails::plural(hidden as u64, "more line"));
        doc.push_line(rails::indent(
            frame.chrome_row(vec![Span::styled(
                wrap::truncate(&hint, frame.inner),
                theme.styles.meta(),
            )]),
            GROUP_INDENT,
        ));
    }
}

fn push_error_rows(
    doc: &mut RenderedDoc,
    frame: &CardFrame,
    source: impl IntoIterator<Item = impl AsRef<str>>,
    theme: &ThemeBundle,
) {
    let mut count = 0usize;
    let mut clipped = false;
    for line in source {
        for wrapped in wrap::wrapped(
            &wrap::sanitize(line.as_ref()),
            frame.inner,
            theme.styles.failure(),
        ) {
            if count >= ERROR_ROWS {
                clipped = true;
                break;
            }
            doc.push_line(rails::indent(frame.row(wrapped.spans), GROUP_INDENT));
            count += 1;
        }
        if clipped {
            break;
        }
    }
    if clipped {
        doc.push_line(rails::indent(
            frame.chrome_row(vec![Span::styled(
                wrap::truncate("… error truncated", frame.inner),
                theme.styles.meta(),
            )]),
            GROUP_INDENT,
        ));
    }
}

fn tool_header_meta(
    step: &ToolStep<'_>,
    resolved: &ResolvedToolOutput,
    status: StepStatus,
    theme: &ThemeBundle,
) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let push_meta = |spans: &mut Vec<Span<'static>>, text: Cow<'static, str>, style: Style| {
        if !spans.is_empty() {
            spans.push(Span::styled(" · ", theme.styles.meta()));
        }
        spans.push(Span::styled(text, style));
    };

    if let Some(ms) = resolved.duration_ms.filter(|&ms| ms >= 50) {
        push_meta(
            &mut spans,
            format_duration_ms(ms).into(),
            theme.styles.meta(),
        );
    }

    let end = command_end_label(resolved);
    let outcome_lower = step.outcome.map(str::to_ascii_lowercase);
    match outcome_lower.as_deref() {
        Some("denied") => push_meta(&mut spans, "denied".into(), theme.styles.meta()),
        Some("interrupted") => push_meta(&mut spans, "interrupted".into(), theme.styles.meta()),
        Some("cancelled") => push_meta(&mut spans, "cancelled".into(), theme.styles.meta()),
        _ => {}
    }
    if let Some(label) = end {
        push_meta(&mut spans, label, theme.styles.failure());
    }

    if status == StepStatus::Succeeded
        && !is_file_write_tool(step.name)
        && let Some(lines) = resolved.output_lines.filter(|&n| n > 0)
    {
        push_meta(
            &mut spans,
            rails::plural(lines, "line").into(),
            theme.styles.meta(),
        );
    }

    if status == StepStatus::Running && spans.is_empty() {
        push_meta(&mut spans, "running".into(), theme.styles.meta());
    }
    if status == StepStatus::Failed && spans.is_empty() {
        push_meta(&mut spans, "failed".into(), theme.styles.failure());
    }
    spans
}

fn command_end_label(resolved: &ResolvedToolOutput) -> Option<Cow<'static, str>> {
    if resolved
        .command_status
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case("timed_out"))
    {
        Some("timed out".into())
    } else {
        resolved
            .exit_code
            .filter(|&code| code != 0)
            .map(|code| format!("exit {code}").into())
    }
}

fn format_duration_ms(ms: u64) -> String {
    if ms >= 60_000 {
        let secs = ms / 1000;
        format!("{}m{:02}s", secs / 60, secs % 60)
    } else {
        format!("{:.1}s", ms as f64 / 1000.0)
    }
}

fn collect_output_lines(resolved: &ResolvedToolOutput) -> Vec<&str> {
    let mut out = Vec::new();
    if let Some(s) = resolved.stdout.as_deref() {
        out.extend(s.lines().filter(|l| !l.trim().is_empty()));
    }
    if let Some(s) = resolved.stderr.as_deref() {
        out.extend(s.lines().filter(|l| !l.trim().is_empty()));
    }
    if let Some(s) = resolved.plain_output.as_deref() {
        out.extend(s.lines().filter(|l| !l.trim().is_empty()));
    }
    out
}

/// Aligns `left` from col 0 and `right` flush with `width - 1` (reserving the
/// rightmost column for the scrollbar), truncating the last `left` span first
/// when both do not fit (1:1 port of `minicore-tui/src/ui/blocks/tool/mod.rs`).
fn row_spans(
    mut left: Vec<Span<'static>>,
    right: Vec<Span<'static>>,
    width: usize,
) -> Vec<Span<'static>> {
    let room = width.saturating_sub(1);
    let right_width = chrome::spans_width(&right);
    let left_room = if right_width > 0 {
        room.saturating_sub(right_width + 2)
    } else {
        room
    };
    let mut used = 0usize;
    for span in &mut left {
        let own = wrap::width(&span.content);
        if used + own > left_room {
            let keep = left_room.saturating_sub(used);
            *span = Span::styled(wrap::truncate(&span.content, keep), span.style);
        }
        used += wrap::width(&span.content);
    }
    let mut spans = left;
    if right_width > 0 && used + right_width + 2 <= room {
        spans.push(rails::chrome_span(Span::raw(
            " ".repeat(room - used - right_width),
        )));
        spans.extend(right);
    }
    spans
}

fn one_line(text: &str) -> String {
    wrap::sanitize(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_patch_header(line: &str) -> bool {
    ["--- ", "+++ ", "diff --git", "index ", "@@", "*** "]
        .iter()
        .any(|prefix| line.starts_with(prefix))
}

fn is_patch_noise(line: &str) -> bool {
    matches!(line.trim_end(), "*** Begin Patch" | "*** End Patch" | "@@")
}

fn resolve_tool_subject(step: &ToolStep<'_>) -> String {
    if let Some(subj) = step.subject.map(str::trim).filter(|s| !s.is_empty()) {
        return strip_helper_uuid_noise(subj);
    }
    if step.name == "apply_patch"
        && let Some(paths) = step
            .expanded_input
            .and_then(extract_patch_paths)
            .or_else(|| extract_patch_paths(step.args_preview))
            .or_else(|| extract_patch_paths(step.summary))
    {
        return paths;
    }
    clean_tool_summary_unbounded(step.name, step.args_preview, step.summary)
}

fn resolve_bash_command(step: &ToolStep<'_>, subject: &str) -> String {
    if let Some(inp) = step.expanded_input.filter(|s| !s.trim().is_empty()) {
        return inp.to_owned();
    }
    if let Some(cmd) = extract_json_multiline_field(step.args_preview, "command")
        .or_else(|| extract_json_multiline_field(step.args_preview, "cmd"))
    {
        return cmd;
    }
    subject.to_owned()
}

fn resolve_non_bash_arguments(
    step: &ToolStep<'_>,
    subject: &str,
    header_clipped: bool,
) -> Option<String> {
    if let Some(inp) = step.expanded_input.map(str::trim).filter(|s| !s.is_empty()) {
        let multiline = inp.lines().skip(1).any(|l| !l.trim().is_empty());
        if multiline || header_clipped || inp != subject.trim() {
            return Some(inp.to_owned());
        }
    }
    let raw = step.args_preview.trim();
    if raw.is_empty() || raw == "{}" || raw == "null" {
        return None;
    }
    if raw.starts_with('{')
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(raw)
    {
        let mut lines = Vec::new();
        for (k, v) in &map {
            if matches!(
                k.as_str(),
                "tool_call_id" | "session_id" | "turn_id" | "call_id" | "host_id"
            ) {
                continue;
            }
            let rendered = match v {
                Value::String(s) => s.trim().to_owned(),
                other => other.to_string(),
            };
            if rendered.is_empty() || rendered == "null" {
                continue;
            }
            if map.len() == 1 && rendered == subject.trim() && !header_clipped {
                return None;
            }
            lines.push(format!("{k}: {rendered}"));
        }
        if !lines.is_empty() && (header_clipped || lines.len() > 1 || lines[0].len() > 48) {
            return Some(lines.join("\n"));
        }
        return None;
    }
    if header_clipped || raw.contains('\n') {
        return Some(raw.to_owned());
    }
    None
}

fn extract_json_multiline_field(raw: &str, key: &str) -> Option<String> {
    let trimmed = raw.trim();
    if !trimmed.starts_with('{') {
        return None;
    }
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed)
        && let Some(s) = map.get(key).and_then(Value::as_str)
        && !s.trim().is_empty()
    {
        return Some(s.to_owned());
    }
    scan_json_string_field_raw(trimmed, key)
}

/// Extracts target file path(s) from an `apply_patch` payload (raw patch or JSON
/// `{"patch": "..."}`), handling `*** Add File:`, `*** Update File:`, and
/// `*** Delete File:` directives.
fn extract_patch_paths(raw: &str) -> Option<String> {
    let text_owned: String;
    let source = if raw.trim_start().starts_with('{') {
        if let Some(patch) = extract_json_multiline_field(raw, "patch")
            .or_else(|| extract_json_multiline_field(raw, "input"))
        {
            text_owned = patch;
            text_owned.as_str()
        } else {
            raw
        }
    } else {
        raw
    };

    let mut paths: Vec<String> = Vec::new();
    for line in source.lines() {
        let trimmed = line.trim();
        let file = trimmed
            .strip_prefix("*** Update File:")
            .or_else(|| trimmed.strip_prefix("*** Add File:"))
            .or_else(|| trimmed.strip_prefix("*** Delete File:"));
        if let Some(path) = file.map(str::trim).filter(|p| !p.is_empty()) {
            // Strip any trailing JSON quote/brace if scanned from truncated raw JSON.
            let clean = path.trim_end_matches(['"', '}', '\\']).trim();
            if !clean.is_empty() && !paths.iter().any(|p| p == clean) {
                paths.push(clean.to_owned());
            }
        }
    }
    if paths.is_empty() {
        None
    } else {
        Some(paths.join(", "))
    }
}

/// Cleans raw JSON tool arguments and strips `Superagent helper <32-hex-UUID>`
/// noise into a concise human-readable argument summary (e.g. `src/auth/refresh.rs`,
/// `hostapi`, `git status -s`).
pub fn clean_tool_summary(name: &str, args_preview: &str, summary: &str) -> String {
    let cleaned = clean_tool_summary_unbounded(name, args_preview, summary);
    single_line_preview(&cleaned, 64)
}

fn clean_tool_summary_unbounded(name: &str, args_preview: &str, summary: &str) -> String {
    if name == "apply_patch"
        && let Some(paths) =
            extract_patch_paths(args_preview).or_else(|| extract_patch_paths(summary))
    {
        return paths;
    }

    let raw = if !args_preview.trim().is_empty() {
        args_preview.trim()
    } else {
        summary
            .strip_prefix(name)
            .unwrap_or(summary)
            .trim()
            .trim_start_matches([':', '·', '-', ' '])
    };
    if raw.is_empty() {
        return String::new();
    }

    let extracted = extract_semantic_arg(raw).unwrap_or_else(|| raw.to_owned());
    let cleaned = strip_helper_uuid_noise(&extracted);
    let collapsed = one_line(&cleaned);
    if collapsed.is_empty() || collapsed == "{}" || collapsed == "null" {
        String::new()
    } else {
        collapsed
    }
}

const ARG_PRIORITY_KEYS: &[&str] = &[
    "member",
    "path",
    "file_path",
    "file",
    "command",
    "cmd",
    "query",
    "pattern",
    "title",
    "target",
    "url",
    "scope",
    "key",
    "text",
    "prompt",
    "task_id",
    "name",
    "id",
];

fn extract_semantic_arg(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.starts_with('{') {
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed) {
            if let Some(patch) = map.get("patch").and_then(Value::as_str)
                && let Some(paths) = extract_patch_paths(patch)
            {
                return Some(paths);
            }
            for &key in ARG_PRIORITY_KEYS {
                if let Some(val) = map.get(key).and_then(Value::as_str) {
                    let v = val.trim();
                    if !v.is_empty() {
                        return Some(format_extracted_field(key, v));
                    }
                }
            }
            for (key, val) in &map {
                if matches!(
                    key.as_str(),
                    "tool_call_id" | "session_id" | "turn_id" | "call_id" | "host_id" | "action"
                ) {
                    continue;
                }
                if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    return Some(format_extracted_field(key, s));
                }
            }
            if let Some(act) = map
                .get("action")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(act.to_owned());
            }
            return Some(String::new());
        }

        // Truncated or partial JSON object: check patch paths or priority keys directly.
        if let Some(patch) = scan_json_string_field_raw(trimmed, "patch")
            && let Some(paths) = extract_patch_paths(&patch)
        {
            return Some(paths);
        }
        for &key in ARG_PRIORITY_KEYS {
            if let Some(val) = scan_json_string_field(trimmed, key) {
                let v = val.trim();
                if !v.is_empty() {
                    return Some(format_extracted_field(key, v));
                }
            }
        }
    }
    None
}

fn format_extracted_field(key: &str, value: &str) -> String {
    match key {
        "path" | "file_path" | "file" => chrome::elide_path_left(value, 48),
        "command" | "cmd" => value
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or(value)
            .to_owned(),
        _ => value.to_owned(),
    }
}

fn scan_json_string_field(raw: &str, key: &str) -> Option<String> {
    let raw_val = scan_json_string_field_raw(raw, key)?;
    let collapsed = raw_val.replace(['\n', '\t'], " ");
    (!collapsed.trim().is_empty()).then_some(collapsed)
}

fn scan_json_string_field_raw(raw: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\"");
    let start = raw.find(&needle)?;
    let rest = raw[start + needle.len()..].trim_start();
    let rest = rest.strip_prefix(':')?.trim_start();
    let rest = rest.strip_prefix('"')?;
    let mut out = String::new();
    let mut escaped = false;
    for ch in rest.chars() {
        if escaped {
            match ch {
                'n' => out.push('\n'),
                'r' => {}
                't' => out.push('\t'),
                other => out.push(other),
            }
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            break;
        } else {
            out.push(ch);
        }
    }
    (!out.is_empty()).then_some(out)
}

fn strip_helper_uuid_noise(input: &str) -> String {
    const PREFIX: &str = "superagent helper";
    let mut s = input.trim();
    while s
        .get(..PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(PREFIX))
    {
        let rest = s[PREFIX.len()..].trim_start();
        let rest = strip_leading_uuid_token(rest);
        s = rest.trim_start_matches([':', '·', '-', '—', '|', ' ']);
    }
    // Also strip inline `Superagent helper <32-hex-uuid>` occurrences inside text.
    const INLINE: &[u8] = b"superagent helper ";
    let mut out = s.to_owned();
    while let Some(pos) = out
        .as_bytes()
        .windows(INLINE.len())
        .position(|w| w.eq_ignore_ascii_case(INLINE))
    {
        if !out.is_char_boundary(pos) || !out.is_char_boundary(pos + INLINE.len()) {
            break;
        }
        let before = out[..pos].trim_end();
        let after_prefix = &out[pos + INLINE.len()..];
        let after_uuid = strip_leading_uuid_token(after_prefix)
            .trim_start_matches([':', '·', '-', '—', '|', ' ']);
        out = if before.is_empty() {
            after_uuid.to_owned()
        } else if after_uuid.is_empty() {
            before.to_owned()
        } else {
            format!("{before} {after_uuid}")
        };
    }
    out
}

fn strip_leading_uuid_token(s: &str) -> &str {
    let candidate = s
        .get(..7)
        .filter(|p| p.eq_ignore_ascii_case("report-"))
        .map_or(s, |_| &s[7..]);
    let token_end = candidate
        .find(|c: char| !c.is_ascii_hexdigit() && c != '-')
        .unwrap_or(candidate.len());
    let token = &candidate[..token_end];
    let hex_len = token.bytes().filter(|b| b.is_ascii_hexdigit()).count();
    if hex_len == 32 && token.len() <= 36 {
        candidate[token_end..].trim_start()
    } else {
        s
    }
}
