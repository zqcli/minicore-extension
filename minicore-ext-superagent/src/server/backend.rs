//! Local IPC projections and direct delivery. Never hold the ledger across Host I/O.
use super::scheduler::{now, phase_label, uncertain};
use super::*;
use crate::{ipc::ChatIpcBackend, recall::Recall, store::helper_result_body};
use rusqlite::params;
use std::collections::HashSet;

const WORKERS: &str = "SELECT a.id assignment_id,a.worker_profile,a.session_id,a.status state,a.updated_at,t.id task_id,t.title,t.scope,t.status task_status,count(*) OVER() total FROM assignments a JOIN tasks t ON t.id=a.task_id";
const ACTIVE_SQL: &str = "(a.status IN ('bound','pending','dispatched','waiting','send_rejected','unknown') AND t.status NOT IN ('done','cancelled'))";
fn parse_agent_display_name(details: &Value, agent_id: &str) -> String {
    let candidates = [
        details["data"]["configuration"]["key"].as_str(),
        details["configuration"]["key"].as_str(),
        details["config"]["key"].as_str(),
        details["data"]["name"].as_str(),
        details["name"].as_str(),
        details["data"]["key"].as_str(),
        details["key"].as_str(),
    ];
    candidates
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|s| !s.is_empty())
        .unwrap_or(agent_id)
        .to_owned()
}
fn context(v: &Value) -> Value {
    let a = &v["active_turn"];
    let o = &v["occupancy"];
    let last = &v["history"]["latest_response"];
    let u = &last["usage"];
    let num = |vs: &[&Value]| vs.iter().find_map(|v| v.as_u64());
    let mut ctx = json!({"model":a["model"]["model"].as_str().or(v["model"].as_str()).or(last["model"].as_str()),"reasoning":a["reasoning"].as_str().or(v["reasoning"].as_str()),
        "used_tokens":num(&[&o["used_tokens"],&a["context_used_tokens"]]),"window_tokens":num(&[&o["window_tokens"],&a["context_window_tokens"],&a["model"]["context_window"]]),
        "source":o["source"].as_str().unwrap_or("unknown"),"latest_prompt_tokens":num(&[&last["prompt_tokens"],&u["provider_input_tokens"],&u["input_tokens"]]),
        "latest_generated_tokens":num(&[&last["generated_tokens"],&u["provider_output_tokens"],&u["output_tokens"]]),"observed_at":now()});
    for k in [
        "input_tokens",
        "output_tokens",
        "cache_read_tokens",
        "cache_write_tokens",
        "provider_input_tokens",
        "provider_output_tokens",
        "reasoning_tokens",
    ] {
        ctx[k] = json!(u[k].as_u64())
    }
    for k in [
        "valid_for_current_context",
        "covered_by_compaction",
        "scope",
    ] {
        ctx[k] = last[k].clone()
    }
    ctx
}
struct Usage {
    requests: usize,
    input: u64,
    read: u64,
    write: u64,
    output: u64,
    reasoning: u64,
    total: u64,
    all_reported_cache: bool,
}
impl Default for Usage {
    fn default() -> Self {
        Self {
            requests: 0,
            input: 0,
            read: 0,
            write: 0,
            output: 0,
            reasoning: 0,
            total: 0,
            all_reported_cache: true,
        }
    }
}
impl Usage {
    fn add(&mut self, item: &Value) {
        if item["kind"] != "assistant" {
            return;
        }
        let u = &item["response"]["usage"];
        let u = if u.is_object() { u } else { &item["usage"] };
        if ![
            "input_tokens",
            "provider_input_tokens",
            "cache_read_tokens",
            "cache_write_tokens",
            "output_tokens",
            "provider_output_tokens",
            "reasoning_tokens",
        ]
        .iter()
        .any(|k| u[*k].as_u64().is_some())
        {
            return;
        }
        let count = |key: &str| u[key].as_u64().unwrap_or_default();
        self.requests += 1;
        self.input += count("input_tokens");
        self.read += count("cache_read_tokens");
        self.write += count("cache_write_tokens");
        self.output += u["output_tokens"]
            .as_u64()
            .unwrap_or_else(|| count("provider_output_tokens"));
        self.reasoning += count("reasoning_tokens");
        // Provider totals already include cached prompt tokens.
        let input = u["provider_input_tokens"].as_u64().unwrap_or_else(|| {
            count("input_tokens") + count("cache_read_tokens") + count("cache_write_tokens")
        });
        self.total += input;
        if (u["provider_input_tokens"].as_u64().is_none() && u["input_tokens"].as_u64().is_none())
            || u["cache_read_tokens"].as_u64().is_none()
        {
            self.all_reported_cache = false;
        }
    }
    fn summary(&self, complete: bool) -> Value {
        if self.requests == 0 {
            return Value::Null;
        }
        let pct = (self.all_reported_cache && self.total > 0)
            .then(|| (self.read as f64 / self.total as f64 * 1000.0).round() / 10.0);
        json!({
            "requests":self.requests, "input_tokens":self.input,
            "cache_read_tokens":self.read, "cache_write_tokens":self.write,
            "total_input_tokens":self.total, "output_tokens":self.output,
            "reasoning_tokens":self.reasoning, "cache_hit_pct":pct, "complete":complete
        })
    }
}
impl App {
    fn session_usage(&self, sid: &str, agent: &str, first: &Value, row: &mut Value) {
        let mut usage = Usage::default();
        let mut page = first;
        let mut next;
        for idx in 0..8 {
            let Some(items) = page["items"].as_array() else {
                row["usage_error"] = "invalid history page".into();
                break;
            };
            for item in items {
                usage.add(item);
            }
            let Some(cursor) = page["next_cursor"].as_str().filter(|c| !c.is_empty()) else {
                row["usage_summary"] = usage.summary(true);
                return;
            };
            if idx == 7 {
                break;
            }
            match self.history_page(
                sid,
                agent,
                json!({"limit":64,"direction":"backward","cursor":cursor}),
                &BACKGROUND,
            ) {
                Ok(p) => next = p,
                Err(e) => {
                    row["usage_error"] = e.into();
                    break;
                }
            }
            page = &next;
        }
        row["usage_summary"] = usage.summary(false);
    }
}
fn clipped(text: &str, n: usize) -> String {
    let mut s: String = text.chars().take(n).collect();
    if s.len() < text.len() {
        s.push('…')
    }
    s
}
fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}
fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}
fn patch_paths(patch: &str) -> Vec<&str> {
    let mut paths = Vec::new();
    for line in patch.lines() {
        let path = [
            "*** Add File: ",
            "*** Update File: ",
            "*** Delete File: ",
            "*** Move to: ",
        ]
        .iter()
        .find_map(|prefix| line.strip_prefix(prefix))
        .map(str::trim)
        .filter(|s| !s.is_empty());
        if let Some(path) = path
            && !paths.contains(&path)
        {
            paths.push(path);
        }
    }
    paths
}
fn tool_subject(name: &str, args: &Value) -> Option<String> {
    let raw = match name {
        "bash" => {
            let cmd = args.get("command").and_then(Value::as_str)?;
            let collapsed = collapse_whitespace(cmd);
            let stripped = collapsed.strip_prefix("$ ").unwrap_or(&collapsed).trim();
            if stripped.is_empty() {
                return None;
            }
            stripped.to_owned()
        }
        "apply_patch" => {
            let patch = args.get("patch").and_then(Value::as_str)?;
            let paths = patch_paths(patch);
            if paths.is_empty() {
                return None;
            }
            paths.join(", ")
        }
        "read" | "write" | "edit" => {
            let path = str_field(args, "path")?;
            if name == "read"
                && let Some(offset) = args.get("offset").and_then(Value::as_u64)
            {
                format!("{path}:{offset}")
            } else {
                path.to_owned()
            }
        }
        "agent" => {
            let action = str_field(args, "action");
            let target = str_field(args, "member")
                .or_else(|| str_field(args, "target"))
                .map(str::to_owned)
                .or_else(|| {
                    args.get("members")
                        .and_then(Value::as_array)
                        .and_then(|arr| {
                            let names: Vec<&str> = arr
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .collect();
                            (!names.is_empty()).then(|| names.join(", "))
                        })
                })
                .or_else(|| (action == Some("inspect")).then(|| "team".to_owned()))
                .or_else(|| {
                    (args.get("scope") == Some(&Value::Bool(true))).then(|| "scope".to_owned())
                });
            match (action, target) {
                (Some(a), Some(t)) => format!("{a} {t}"),
                (Some(a), None) => a.to_owned(),
                (None, Some(t)) => t,
                (None, None) => return None,
            }
        }
        _ => {
            if let Some(s) = args.as_str() {
                let cleaned = collapse_whitespace(s);
                if cleaned.is_empty() {
                    return None;
                }
                cleaned
            } else {
                let action = str_field(args, "action").map(collapse_whitespace);
                let mut details: Vec<String> = Vec::new();
                for key in ["title", "scope", "query", "kind", "path", "url"] {
                    if let Some(val) = str_field(args, key) {
                        let cleaned = collapse_whitespace(val);
                        if !cleaned.is_empty()
                            && action.as_deref() != Some(cleaned.as_str())
                            && !details.contains(&cleaned)
                        {
                            details.push(cleaned);
                            if details.len() >= 2 {
                                break;
                            }
                        }
                    }
                }
                match (action, details.is_empty()) {
                    (Some(a), true) => a,
                    (Some(a), false) => format!("{a} {}", details.join(" · ")),
                    (None, false) => details.join(" · "),
                    (None, true) => return None,
                }
            }
        }
    };
    Some(clipped(&raw, 320))
}
fn tool_expanded_input(name: &str, args: &Value) -> Option<String> {
    match name {
        "bash" => {
            if let Some(cmd) = args.get("command").and_then(Value::as_str)
                && !cmd.is_empty()
            {
                return Some(clipped(cmd, 4000));
            }
        }
        "apply_patch" => {
            if let Some(patch) = args.get("patch").and_then(Value::as_str)
                && !patch.is_empty()
            {
                return Some(clipped(patch, 4000));
            }
        }
        _ => {}
    }
    if args.as_object().is_some_and(|m| !m.is_empty()) {
        serde_json::to_string_pretty(args)
            .ok()
            .map(|s| clipped(&s, 4000))
    } else if let Some(s) = args.as_str()
        && !s.is_empty()
    {
        Some(clipped(s, 4000))
    } else {
        None
    }
}
fn extract_stream(v: &Value) -> Option<&str> {
    v.get("output")
        .and_then(|o| o.get("data"))
        .and_then(Value::as_str)
        .or_else(|| v.get("data").and_then(Value::as_str))
        .or_else(|| v.as_str())
}
fn format_dir_entries(eff: &Value) -> Option<String> {
    let entries = eff.get("entries")?.as_array()?;
    let mut out = String::new();
    for entry in entries {
        out.push_str(entry["name"].as_str().unwrap_or("?"));
        if entry["kind"] == "directory" {
            out.push('/');
        }
        out.push('\n');
    }
    if let Some(next) = eff["next_offset"].as_u64() {
        out.push_str(&format!("… more from offset {next}\n"));
    }
    Some(out)
}
fn entries(item: &Value, out: &mut Vec<Value>) {
    let stamp = ["received_at", "recorded_at", "created_at"]
        .iter()
        .find_map(|&k| item.get(k));
    let pos = &item["position"];
    let turn_id = &item["turn_id"];
    match item["kind"].as_str().unwrap_or("") {
        "user" | "compaction" | "external_compaction" => out.push(json!({
            "kind": item["kind"],
            "position": pos,
            "turn_id": turn_id,
            "text": clipped(item["text"].as_str().unwrap_or_default(), 6000),
            "timestamp": stamp,
            "source": item["source"]["kind"],
            "automation_id": item["source"]["automation_id"].as_str().filter(|s| !s.is_empty()),
        })),
        k @ ("assistant" | "partial") => {
            let b = &item[if k == "assistant" {
                "response"
            } else {
                "partial"
            }];
            let mut texts = vec![];
            let mut reasons = vec![];
            let mut calls = vec![];
            for part in b["content"].as_array().into_iter().flatten() {
                let d = &part["data"];
                match part["type"].as_str() {
                    Some("text") => {
                        if let Some(s) = d.as_str() {
                            texts.push(s)
                        }
                    }
                    Some("reasoning") => {
                        if let Some(s) = d["summary"].as_str().or(d["text"].as_str()) {
                            reasons.push(s)
                        }
                    }
                    Some("tool_call" | "web_search") if calls.len() < 16 => {
                        let name = d["name"]
                            .as_str()
                            .or(part["type"].as_str())
                            .unwrap_or("tool");
                        let args = d.get("arguments").unwrap_or(&d["query"]);
                        let preview = clipped(&args.to_string(), 4000);
                        let subject = tool_subject(name, args);
                        let expanded_input = tool_expanded_input(name, args);
                        calls.push(json!({
                            "kind": "tool_call",
                            "name": name,
                            "tool_name": name,
                            "summary": clipped(&format!("{name} {preview}"), 160),
                            "subject": subject,
                            "expanded_input": expanded_input,
                            "args_preview": preview,
                            "args": preview,
                            "position": pos,
                            "turn_id": turn_id,
                            "timestamp": stamp,
                            "tool_call_id": d["tool_call_id"],
                        }));
                    }
                    _ => {}
                }
            }
            out.push(json!({
                "kind": "assistant",
                "model": b["model"],
                "text": clipped(&texts.join("\n\n"), 6000),
                "reasoning": clipped(&reasons.join("\n"), 800),
                "partial": k == "partial",
                "tool_calls": calls,
                "position": pos,
                "turn_id": turn_id,
                "timestamp": stamp,
            }));
            out.extend(calls);
        }
        "tool_result" => {
            let r = &item["result"];
            let o = &r["output"];
            let tool_name = item["name"].as_str().unwrap_or_default();
            let raw_text = o.as_str().or_else(|| {
                if o.get("stdout").is_some() || o.get("stderr").is_some() {
                    None
                } else {
                    o.get("content")
                        .and_then(Value::as_str)
                        .or_else(|| o.get("text").and_then(Value::as_str))
                }
            });
            let parsed_inner = raw_text.and_then(|s| {
                let trimmed = s.trim();
                if trimmed.starts_with('{') {
                    serde_json::from_str::<Value>(trimmed)
                        .ok()
                        .filter(Value::is_object)
                } else {
                    None
                }
            });
            let eff = parsed_inner.as_ref().unwrap_or(o);
            let duration_ms = r["duration_ms"]
                .as_u64()
                .or_else(|| o["duration_ms"].as_u64())
                .or_else(|| o["elapsed_ms"].as_u64())
                .or_else(|| eff["duration_ms"].as_u64())
                .or_else(|| eff["elapsed_ms"].as_u64());
            let error = r["error"]
                .as_str()
                .or_else(|| r["error"]["message"].as_str())
                .or_else(|| eff["error"].as_str())
                .or_else(|| eff["error"]["message"].as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| clipped(s, 4000));

            let mut stdout: Option<String> = None;
            let mut stderr: Option<String> = None;
            let mut exit_code: Option<i64> = None;
            let mut command_status: Option<String> = None;
            let output_lines: u64;
            let preview: String;

            if eff.get("stdout").is_some() || eff.get("stderr").is_some() {
                let out_raw = eff.get("stdout").and_then(extract_stream).unwrap_or("");
                let err_raw = eff.get("stderr").and_then(extract_stream).unwrap_or("");
                exit_code = eff["exit_code"].as_i64();
                command_status = eff["status"].as_str().map(str::to_owned);
                output_lines = (out_raw.lines().count() + err_raw.lines().count()) as u64;
                if !out_raw.is_empty() {
                    stdout = Some(clipped(out_raw, 4000));
                }
                if !err_raw.is_empty() {
                    stderr = Some(clipped(err_raw, 4000));
                }
                preview = if !out_raw.trim().is_empty() {
                    clipped(out_raw, 4000)
                } else if !err_raw.is_empty() {
                    clipped(err_raw, 4000)
                } else if !out_raw.is_empty() {
                    clipped(out_raw, 4000)
                } else {
                    match (command_status.as_deref(), exit_code) {
                        (Some(st), Some(code)) => format!("{st} (exit {code})"),
                        (Some(st), None) => st.to_owned(),
                        (None, Some(code)) => format!("exit {code}"),
                        (None, None) => String::new(),
                    }
                };
            } else if tool_name == "read"
                && eff["status"] == "ok"
                && eff["kind"] == "file"
                && let Some(file_text) = eff["text"].as_str()
            {
                output_lines = file_text.lines().count() as u64;
                preview = clipped(file_text, 4000);
                if !preview.is_empty() {
                    stdout = Some(preview.clone());
                }
            } else if tool_name == "read"
                && eff["status"] == "ok"
                && eff["kind"] == "directory"
                && let Some(listing) = format_dir_entries(eff)
            {
                output_lines = listing.lines().count() as u64;
                preview = clipped(&listing, 4000);
                if !preview.is_empty() {
                    stdout = Some(preview.clone());
                }
            } else if let Some(raw) = raw_text
                && parsed_inner.is_none()
            {
                output_lines = raw.lines().count() as u64;
                preview = clipped(raw, 4000);
                if !preview.is_empty() {
                    stdout = Some(preview.clone());
                }
            } else if eff.is_object() {
                let raw = if eff["status"] == "failed"
                    && let Some(msg) = eff["error"]["message"]
                        .as_str()
                        .or_else(|| eff["error"].as_str())
                        .filter(|s| !s.trim().is_empty())
                {
                    msg.to_owned()
                } else if let Some(s) = eff["summary"].as_str().filter(|s| !s.trim().is_empty()) {
                    s.to_owned()
                } else if let Some(s) = eff["message"].as_str().filter(|s| !s.trim().is_empty()) {
                    s.to_owned()
                } else if eff.as_object().is_some_and(|m| m.len() == 1)
                    && let Some(s) = eff["status"].as_str().filter(|s| !s.trim().is_empty())
                {
                    s.to_owned()
                } else {
                    serde_json::to_string_pretty(eff).unwrap_or_else(|_| eff.to_string())
                };
                output_lines = raw.lines().count() as u64;
                preview = clipped(&raw, 4000);
                if !preview.is_empty() {
                    stdout = Some(preview.clone());
                }
            } else if o.is_null() {
                let fallback = error.clone().unwrap_or_default();
                output_lines = fallback.lines().count() as u64;
                preview = fallback;
            } else {
                let raw = serde_json::to_string_pretty(o).unwrap_or_else(|_| o.to_string());
                output_lines = raw.lines().count() as u64;
                preview = clipped(&raw, 4000);
                if !preview.is_empty() {
                    stdout = Some(preview.clone());
                }
            }

            out.push(json!({
                "kind": "tool_result",
                "name": item["name"],
                "tool_name": item["name"],
                "outcome": r["outcome"],
                "text": preview,
                "output_preview": preview,
                "stdout": stdout,
                "stderr": stderr,
                "exit_code": exit_code,
                "command_status": command_status,
                "error": error,
                "output_lines": output_lines,
                "duration_ms": duration_ms,
                "timestamp": stamp,
                "position": pos,
                "turn_id": turn_id,
                "tool_call_id": item["tool_call_id"],
            }));
        }
        _ => {}
    }
}
fn norm_reasoning(v: Option<&str>) -> String {
    match v.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => s.to_ascii_lowercase(),
        None => "auto".to_owned(),
    }
}
fn router_config_drift(configured: &Value, ctx: &Value, session_cfg: &Value) -> Value {
    if !configured.is_object() {
        return Value::Null;
    }
    let cfg_model = configured["model"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let cfg_reasoning = configured["reasoning"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if cfg_model.is_none() && cfg_reasoning.is_none() {
        return Value::Null;
    }
    let sess_model = ctx["model"]
        .as_str()
        .or_else(|| session_cfg["model"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let sess_reasoning = ctx["reasoning"]
        .as_str()
        .or_else(|| session_cfg["reasoning"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if sess_model.is_none() && sess_reasoning.is_none() {
        return Value::Null;
    }
    let model_drift = match (cfg_model, sess_model) {
        (Some(cm), Some(sm)) if !cm.eq_ignore_ascii_case("default") => !cm.eq_ignore_ascii_case(sm),
        _ => false,
    };
    let reasoning_drift =
        cfg_reasoning.is_some() && norm_reasoning(cfg_reasoning) != norm_reasoning(sess_reasoning);
    if model_drift || reasoning_drift {
        json!({
            "configured_model": cfg_model,
            "configured_reasoning": cfg_reasoning,
            "session_model": sess_model,
            "session_reasoning": sess_reasoning,
        })
    } else {
        Value::Null
    }
}
fn worker_config_drift(row: &Value, o: &Value) -> Option<Value> {
    let rotatable =
        crate::store::rotation_eligible(row["state"].as_str()?, row["task_status"].as_str()?);
    let sid = row["session_id"].as_str()?;
    let agent = row["worker_profile"].as_str()?;
    let configured = &o["worker_configured"][agent];
    let actual = &o["sessions"][sid]["session_config"];
    let names = |tools: &Value| {
        tools.as_array().map(|a| {
            a.iter()
                .filter_map(|t| t.as_str().or_else(|| t["name"].as_str()))
                .map(str::to_owned)
                .collect::<BTreeSet<_>>()
        })
    };
    let (missing, extra) = match (names(&configured["tools"]), names(&actual["tools"])) {
        (Some(required), Some(have)) => (
            required.difference(&have).cloned().collect::<Vec<_>>(),
            have.difference(&required).cloned().collect::<Vec<_>>(),
        ),
        _ => (vec![], vec![]),
    };
    let model_changed = matches!((configured["model"].as_str(),actual["model"].as_str()),(Some(c),Some(a)) if !c.eq_ignore_ascii_case("default") && !c.eq_ignore_ascii_case(a));
    (model_changed || !missing.is_empty() || !extra.is_empty()).then(||json!({
        "session_id":sid,"agent_id":agent,"task_id":row["task_id"],"assignment_id":row["assignment_id"],
        "missing_tools":missing,"extra_tools":extra,"rotatable":rotatable,
        "session_model":actual["model"],"configured_model":configured["model"]
    }))
}
pub(super) fn session_missing_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    if lower.contains("forbidden")
        || lower.contains("unauthorized")
        || lower.contains("not authorized")
    {
        return false;
    }
    lower.contains("session not found")
        || lower.contains("unknown session")
        || lower.contains("no such session")
        || lower.contains("session closed")
        || lower.contains("session expired")
        || lower.contains("session evicted")
        || lower.contains("session gone")
}
fn is_terminal_host_status(status: &str) -> bool {
    matches!(
        status,
        "closed" | "closing" | "ended" | "expired" | "evicted" | "missing" | "deleted"
    )
}
fn item_timestamp_ms(item: &Value) -> Option<i64> {
    for key in ["received_at", "recorded_at", "finished_at", "timestamp"] {
        match item.get(key) {
            Some(Value::Number(n)) => {
                if let Some(ms) = n.as_i64() {
                    return Some(ms);
                }
            }
            Some(Value::String(s)) => {
                if let Ok(ts) = s.trim().parse::<jiff::Timestamp>() {
                    return Some(ts.as_millisecond());
                }
            }
            _ => {}
        }
    }
    None
}
struct SettledDirect {
    state: &'static str,
    body: Option<String>,
    turn_id: String,
    error: Option<String>,
}
enum DirectDeliverErr {
    BeforeAccept(String),
    AfterAccept {
        target_state: &'static str,
        error: String,
    },
}
fn handle_post_accept_with(
    mut update: impl FnMut(&'static str, Option<&str>) -> Result<Value, String>,
    target_state: &'static str,
    first_err: String,
) -> Result<Value, String> {
    if let Ok(updated) = update(target_state, None) {
        return Ok(updated);
    }
    let msg = format!(
        "message accepted by Host but ledger update failed (post-acceptance outcome uncertain; do not replay): {first_err}"
    );
    let _ = update("unknown", Some(&msg));
    Err(msg)
}
fn handle_post_accept_failure(
    db: &Store,
    mid: &str,
    target_state: &'static str,
    first_err: String,
) -> Result<Value, String> {
    handle_post_accept_with(
        |state, err| db.update_direct_message(mid, state, err),
        target_state,
        first_err,
    )
}
fn session_live_from_obs(session: &Value, db_state: Option<&str>) -> Option<bool> {
    if db_state == Some("dismissed") {
        return Some(false);
    }
    let host_status = session["host_status"].as_str().unwrap_or("");
    let ctx_err = session["context_error"].as_str();
    if ctx_err.is_some_and(session_missing_error) {
        return Some(false);
    }
    if is_terminal_host_status(host_status) {
        return Some(false);
    }
    if !host_status.is_empty() || (session["context"].is_object() && ctx_err.is_none()) {
        return Some(true);
    }
    None
}
impl App {
    fn helper_incarnation_mismatch(&self, db_incarnation: Option<&str>) -> bool {
        match (
            db_incarnation.map(str::trim).filter(|s| !s.is_empty()),
            self.host["host_incarnation"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        ) {
            (Some(recorded), Some(current)) => recorded != current,
            _ => false,
        }
    }
    pub(super) fn is_helper_session_live(&self, sid: &str, cancel: &AtomicBool) -> Option<bool> {
        if sid.trim().is_empty() {
            return None;
        }
        let helper_row = self.db().get_helper(sid).ok();
        let db_state = helper_row
            .as_ref()
            .and_then(|row| row["state"].as_str().map(str::to_owned));
        if db_state.as_deref() == Some("dismissed") {
            return Some(false);
        }
        let db_incarnation = helper_row
            .as_ref()
            .and_then(|row| row["host_incarnation"].as_str());
        if self.helper_incarnation_mismatch(db_incarnation) {
            return Some(false);
        }
        {
            let o = self.observations.lock().unwrap();
            let session = &o["sessions"][sid];
            if let Some(live) = session_live_from_obs(session, db_state.as_deref()) {
                return Some(live);
            }
        }
        if cancel.load(Ordering::Acquire) {
            return None;
        }
        if self.helper_granted
            && let Some(agent) = self.helper.as_deref()
        {
            match self.info(sid, agent, "memory", cancel) {
                Ok(info) => {
                    let st = info["status"].as_str().unwrap_or("idle");
                    let live = !is_terminal_host_status(st);
                    let mut o = self.observations.lock().unwrap();
                    let session = &mut o["sessions"][sid];
                    session["host_status"] = st.into();
                    session["context_error"] = Value::Null;
                    session["observed_at"] = now().into();
                    return Some(live);
                }
                Err(e) => {
                    if cancel.load(Ordering::Acquire) || e == "tool cancelled" {
                        return None;
                    }
                    let missing = session_missing_error(&e);
                    let mut o = self.observations.lock().unwrap();
                    let session = &mut o["sessions"][sid];
                    if missing {
                        session["host_status"] = Value::Null;
                    }
                    session["context_error"] = e.into();
                    session["observed_at"] = now().into();
                    return if missing { Some(false) } else { None };
                }
            }
        }
        None
    }
    pub(super) fn snapshot(&self, method: &str, sid: &str, agent: &str) -> Result<Value, String> {
        let mut r = self
            .rpc
            .call(method, json!({"target":{"session_id":sid}}))?;
        if r["host_id"] != self.host["host_id"]
            || r["session_id"] != sid
            || r["agent_id"] != agent
            || !r["data"].is_object()
        {
            return Err(format!("{method} identity or data mismatch"));
        }
        Ok(r["data"].take())
    }
    fn live_context(&self, sid: &str, agent: &str) -> Result<Value, String> {
        let helper = self.helper.as_deref() == Some(agent);
        if helper && self.observations.lock().unwrap()["sessions"][sid]["context_forbidden"] == true
        {
            return Ok(Value::Null);
        }
        let result = self.snapshot("session.context", sid, agent);
        let mut o = self.observations.lock().unwrap();
        let session = &mut o["sessions"][sid];
        session["polled"] = now().into();
        match result {
            Ok(data) => {
                let ctx = context(&data);
                session["context"] = ctx.clone();
                session["context_error"] = Value::Null;
                let a = &data["active_turn"];
                if a.is_object() {
                    if session["live_activity"].is_null() {
                        session["live_activity"] = a["activity"]
                            .as_str()
                            .or_else(|| a["phase"].as_str().and_then(phase_label))
                            .or(a["status"].as_str())
                            .unwrap_or("running")
                            .into();
                    }
                    if session["active_turn_id"].is_null()
                        && let Some(tid) = a["turn_id"]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    {
                        session["active_turn_id"] = tid.into();
                    }
                }
                if Some(agent) == self.helper.as_deref() {
                    session["direct_chat_capable"] = true.into()
                }
                Ok(ctx)
            }
            Err(e) => {
                session["context"] = Value::Null;
                if helper && (e.contains("(1004)") || e.to_ascii_lowercase().contains("forbidden"))
                {
                    session["context_forbidden"] = true.into();
                    session["context_error"] = Value::Null;
                    return Ok(Value::Null);
                }
                session["context_error"] = e.clone().into();
                if e.contains("rejected") {
                    session["direct_chat_capable"] = false.into()
                }
                Err(e)
            }
        }
    }
    // Probe one session per tick, rotating even when a particular Host read fails.
    // Events are hints only: a delayed completion must not settle a newer send.
    pub(super) fn poll_direct_helper(
        &self,
        last: &mut String,
        hint: Option<&str>,
    ) -> Result<(), String> {
        let agent = self.helper.as_deref().ok_or("no Helper configured")?;
        let sessions = self.db().all(
            "SELECT DISTINCT d.session_id
             FROM agent_direct_messages d
             JOIN chat_helpers h ON h.session_id = d.session_id
             WHERE d.target_kind='helper'
               AND d.state='direct'
               AND d.reply_text IS NULL
               AND d.session_id IS NOT NULL
               AND d.host_request_id IS NOT NULL
               AND h.agent_id=?1
             ORDER BY d.session_id IS ?2 DESC, d.session_id>?3 DESC, d.session_id
             LIMIT 1",
            params![agent, hint, last.as_str()],
        )?;
        let Some(sess_row) = sessions.first() else {
            return Ok(());
        };
        let sid = need(sess_row, "session_id")?;
        *last = sid.to_owned();
        let pending = self.db().all(
            "SELECT id, host_request_id, created_at
             FROM agent_direct_messages
             WHERE target_kind='helper'
               AND session_id=?1
               AND state='direct'
               AND reply_text IS NULL
               AND host_request_id IS NOT NULL
             ORDER BY created_at ASC, rowid ASC
             LIMIT 16",
            [sid],
        )?;
        if pending.is_empty() {
            return Ok(());
        }
        let state = self.snapshot("session.state", sid, agent)?;
        let idle = state["status"] == "idle" && state["active_turn_id"].is_null();
        let mut by_request: HashSet<String> = HashSet::with_capacity(pending.len());
        for row in &pending {
            by_request.insert(need(row, "host_request_id")?.to_owned());
        }
        let mut replies = HashMap::new();
        let mut finished = HashMap::new();
        let mut matched: HashMap<String, SettledDirect> = HashMap::new();
        let mut req_payload = json!({"limit": 64, "direction": "backward"});
        let mut pages_scanned = 0usize;
        let mut has_more_pages = false;
        let mut earliest_item_ts: Option<i64> = None;
        for _ in 0..8 {
            let page = self.history_page(sid, agent, req_payload.clone(), &BACKGROUND)?;
            pages_scanned += 1;
            let items = page["items"].as_array().ok_or("invalid history items")?;
            for item in items.iter().rev() {
                if let Some(ts) = item_timestamp_ms(item) {
                    earliest_item_ts = Some(earliest_item_ts.map_or(ts, |prev| prev.min(ts)));
                }
                let Some(turn) = item["turn_id"].as_str() else {
                    continue;
                };
                match item["kind"].as_str() {
                    Some("turn_finished") => {
                        finished.insert(
                            turn.to_owned(),
                            item["outcome"].as_str().unwrap_or("finished").to_owned(),
                        );
                    }
                    Some("assistant") if !replies.contains_key(turn) => {
                        let parts = item["response"]["content"]
                            .as_array()
                            .ok_or("invalid Helper response")?;
                        if !parts.iter().any(|p| p["type"] == "tool_call") {
                            let text = parts
                                .iter()
                                .filter(|p| p["type"] == "text")
                                .filter_map(|p| p["data"].as_str())
                                .collect::<Vec<_>>()
                                .join("\n");
                            if !text.trim().is_empty() {
                                replies.insert(turn.to_owned(), clipped(&text, 8000));
                            }
                        }
                    }
                    Some("user")
                        if item["source"]["kind"] == "automation"
                            && item["source"]["automation_id"] == self.extension =>
                    {
                        let Some(mid) = item["message_id"].as_str() else {
                            continue;
                        };
                        if !by_request.contains(mid) || matched.contains_key(mid) {
                            continue;
                        }
                        let outcome = finished.remove(turn);
                        let reply = replies.remove(turn);
                        match outcome.as_deref() {
                            Some(status) if !matches!(status, "completed" | "finished") => {
                                let msg = format!("Helper turn: {status}");
                                matched.insert(
                                    mid.to_owned(),
                                    SettledDirect {
                                        state: "turn_failed",
                                        body: Some(msg.clone()),
                                        turn_id: turn.to_owned(),
                                        error: Some(msg),
                                    },
                                );
                            }
                            Some(status) => {
                                let body = reply
                                    .unwrap_or_else(|| format!("Helper turn: {status} (no text)"));
                                matched.insert(
                                    mid.to_owned(),
                                    SettledDirect {
                                        state: "answered",
                                        body: Some(body),
                                        turn_id: turn.to_owned(),
                                        error: None,
                                    },
                                );
                            }
                            None if idle => {
                                if let Some(body) = reply {
                                    matched.insert(
                                        mid.to_owned(),
                                        SettledDirect {
                                            state: "answered",
                                            body: Some(body),
                                            turn_id: turn.to_owned(),
                                            error: None,
                                        },
                                    );
                                }
                            }
                            None => {}
                        }
                    }
                    _ => {}
                }
            }
            if matched.len() == by_request.len() {
                has_more_pages = false;
                break;
            }
            let Some(cursor) = page["next_cursor"].as_str().filter(|v| !v.is_empty()) else {
                has_more_pages = false;
                break;
            };
            has_more_pages = true;
            req_payload["cursor"] = cursor.into();
        }
        for row in &pending {
            let dm_id = need(row, "id")?;
            let req_id = need(row, "host_request_id")?;
            let created_at = row["created_at"].as_i64().unwrap_or(0);
            if let Some(s) = matched.remove(req_id) {
                self.db().complete_direct_helper_message(
                    dm_id,
                    sid,
                    agent,
                    req_id,
                    s.state,
                    s.body.as_deref(),
                    Some(&s.turn_id),
                    s.error.as_deref(),
                )?;
            } else if idle
                && pages_scanned >= 8
                && has_more_pages
                && earliest_item_ts.is_some_and(|ets| ets > created_at)
            {
                self.db().complete_direct_helper_message(
                    dm_id,
                    sid,
                    agent,
                    req_id,
                    "unknown",
                    None,
                    None,
                    Some("direct turn outside bounded history window"),
                )?;
            }
        }
        Ok(())
    }
    pub(super) fn poll_direct_worker(
        &self,
        last: &mut String,
        hint: Option<&str>,
    ) -> Result<(), String> {
        let sessions = self.db().all(
            "SELECT d.session_id, a.worker_profile
             FROM agent_direct_messages d
             JOIN assignments a ON a.id=d.target_id OR (d.target_id=d.session_id AND
                 (a.session_id=d.session_id OR EXISTS(
                    SELECT 1 FROM effects e WHERE e.assignment_id=a.id AND e.kind='send'
                      AND json_extract(e.payload,'$.session_id')=d.session_id)))
             WHERE d.target_kind = 'worker'
               AND d.state IN ('queued_effect', 'direct')
               AND d.reply_text IS NULL
               AND d.session_id IS NOT NULL
               AND d.host_request_id IS NOT NULL
             GROUP BY d.session_id, a.worker_profile
             ORDER BY d.session_id IS ?1 DESC, d.session_id > ?2 DESC, d.session_id
             LIMIT 1",
            params![hint, last.as_str()],
        )?;
        let Some(sess_row) = sessions.first() else {
            return Ok(());
        };
        let sid = need(sess_row, "session_id")?;
        let agent = need(sess_row, "worker_profile")?;
        if !self.workers.contains(agent) {
            return Ok(());
        }
        *last = sid.to_owned();
        let pending = self.db().all(
            "SELECT d.id, d.host_request_id, d.created_at, d.reply_turn_id,
                    (SELECT e.state FROM effects e
                     WHERE e.kind='send'
                       AND (json_extract(e.payload,'$.source.direct_message_id')=d.id
                            OR json_extract(e.payload,'$.host_request_id')=d.host_request_id)
                     ORDER BY e.rowid DESC LIMIT 1) AS effect_state
             FROM agent_direct_messages d
             WHERE d.target_kind='worker'
               AND d.session_id=?1
               AND d.state IN ('queued_effect','direct')
               AND d.reply_text IS NULL
               AND d.host_request_id IS NOT NULL
             ORDER BY d.created_at ASC, d.rowid ASC
             LIMIT 16",
            [sid],
        )?;
        if pending.is_empty() {
            return Ok(());
        }
        let state = self.snapshot("session.state", sid, agent)?;
        let idle = state["status"] == "idle" && state["active_turn_id"].is_null();
        let mut by_request: HashSet<String> = HashSet::with_capacity(pending.len());
        let mut bound = HashMap::new();
        for row in &pending {
            let mid = need(row, "host_request_id")?;
            by_request.insert(mid.to_owned());
            if let Some(turn) = row["reply_turn_id"].as_str().filter(|t| !t.is_empty()) {
                bound.insert(mid.to_owned(), turn.to_owned());
            }
        }
        let mut final_replies = HashMap::new();
        let mut any_replies = HashMap::new();
        let mut finished = HashMap::new();
        let mut seen_turns = HashSet::new();
        let mut req_payload = json!({"limit": 64, "direction": "backward"});
        let mut pages_scanned = 0usize;
        let mut has_more_pages = false;
        let mut earliest_item_ts: Option<i64> = None;
        for _ in 0..8 {
            let page = self.history_page(sid, agent, req_payload.clone(), &BACKGROUND)?;
            pages_scanned += 1;
            let items = page["items"].as_array().ok_or("invalid history items")?;
            for item in items.iter().rev() {
                if let Some(ts) = item_timestamp_ms(item) {
                    earliest_item_ts = Some(earliest_item_ts.map_or(ts, |prev| prev.min(ts)));
                }
                let Some(turn) = item["turn_id"].as_str().filter(|t| !t.trim().is_empty()) else {
                    continue;
                };
                seen_turns.insert(turn.to_owned());
                match item["kind"].as_str() {
                    Some("turn_finished") => {
                        finished.insert(
                            turn.to_owned(),
                            item["outcome"].as_str().unwrap_or("finished").to_owned(),
                        );
                    }
                    Some("assistant") => {
                        let parts = item["response"]["content"]
                            .as_array()
                            .ok_or("invalid Worker response")?;
                        let text = parts
                            .iter()
                            .filter(|p| p["type"] == "text")
                            .filter_map(|p| p["data"].as_str())
                            .collect::<Vec<_>>()
                            .join("\n");
                        if !text.trim().is_empty() {
                            let clipped_text = clipped(&text, 8000);
                            if !any_replies.contains_key(turn) {
                                any_replies.insert(turn.to_owned(), clipped_text.clone());
                            }
                            if !parts.iter().any(|p| p["type"] == "tool_call")
                                && !final_replies.contains_key(turn)
                            {
                                final_replies.insert(turn.to_owned(), clipped_text);
                            }
                        }
                    }
                    Some("user")
                        if item["source"]["kind"] == "automation"
                            && item["source"]["automation_id"] == self.extension =>
                    {
                        let Some(mid) = item["message_id"].as_str() else {
                            continue;
                        };
                        if !by_request.remove(mid) {
                            continue;
                        }
                        if !bound.contains_key(mid) {
                            if !finished.contains_key(turn) {
                                self.db()
                                    .bind_direct_worker_request(sid, agent, mid, turn)?;
                            }
                            bound.insert(mid.to_owned(), turn.to_owned());
                        }
                    }
                    _ => {}
                }
            }
            if by_request.is_empty() {
                has_more_pages = false;
                break;
            }
            let Some(cursor) = page["next_cursor"].as_str().filter(|v| !v.is_empty()) else {
                has_more_pages = false;
                break;
            };
            has_more_pages = true;
            req_payload["cursor"] = cursor.into();
        }
        for row in &pending {
            let direct_id = need(row, "id")?;
            let req_id = need(row, "host_request_id")?;
            let created_at = row["created_at"].as_i64().unwrap_or(0);
            let effect_state = row["effect_state"].as_str();
            // For long Turns the original input may already have left the
            // bounded history window. Its persisted binding is sufficient to
            // correlate the finish; idle or partial assistant text alone is not.
            let bound_turn = bound.get(req_id).map(String::as_str);
            if let Some(turn) = bound_turn
                && let Some(outcome) = finished.get(turn)
            {
                let ok = matches!(outcome.as_str(), "completed" | "finished");
                let body = if ok {
                    final_replies
                        .get(turn)
                        .or_else(|| any_replies.get(turn))
                        .cloned()
                        .unwrap_or_else(|| format!("Worker turn: {outcome} (no text)"))
                } else {
                    format!("Worker turn: {outcome}")
                };
                self.db().complete_direct_worker(
                    direct_id,
                    if ok { "answered" } else { "turn_failed" },
                    Some(&body),
                    Some(turn),
                    (!ok).then_some(body.as_str()),
                )?;
            } else if idle
                && by_request.contains(req_id)
                && bound_turn.is_none_or(|turn| !seen_turns.contains(turn))
                && pages_scanned >= 8
                && has_more_pages
                && !matches!(effect_state, Some("pending" | "dispatching"))
                && earliest_item_ts.is_some_and(|ets| ets > created_at)
            {
                self.db().complete_direct_worker(
                    direct_id,
                    "unknown",
                    None,
                    bound_turn,
                    Some("direct turn outside bounded history window"),
                )?;
            }
        }
        Ok(())
    }
    pub(super) fn refresh_agent_metadata(&self) {
        let mut candidates: Vec<String> = vec![self.router.clone()];
        if let Some(h) = &self.helper {
            candidates.push(h.clone());
        }
        candidates.extend(self.workers.iter().cloned());
        let ts = now();
        let due: Vec<String> = {
            let o = self.observations.lock().unwrap();
            let polled = &o["agent_meta_polled"];
            candidates
                .into_iter()
                .filter(|id| {
                    let ttl = if id == &self.router { 30_000 } else { 60_000 };
                    ts - polled[id.as_str()].as_i64().unwrap_or(0) >= ttl
                })
                .collect()
        };
        for agent_id in due {
            let resp = self.rpc.call(
                "agent.get",
                json!({"target":{"host_id":self.host["host_id"],"agent_id":agent_id}}),
            );
            let mut persisted_name: Option<String> = None;
            {
                let mut o = self.observations.lock().unwrap();
                if !o["agent_meta_polled"].is_object() {
                    o["agent_meta_polled"] = json!({});
                }
                o["agent_meta_polled"][&agent_id] = now().into();
                if let Err(e) = &resp
                    && self.workers.contains(&agent_id)
                {
                    o["worker_configured"][&agent_id] = Value::Null;
                    o["worker_metadata_errors"][&agent_id] = json!(e);
                }
                if let Ok(details) = resp {
                    let name = parse_agent_display_name(&details, &agent_id);
                    if !o["agent_names"].is_object() {
                        o["agent_names"] = json!({});
                    }
                    o["agent_names"][&agent_id] = name.clone().into();
                    persisted_name = Some(name);
                    if agent_id == self.router || self.workers.contains(&agent_id) {
                        let sd = if details["data"]["configuration"]["session_defaults"].is_object()
                        {
                            &details["data"]["configuration"]["session_defaults"]
                        } else if details["config"]["session_defaults"].is_object() {
                            &details["config"]["session_defaults"]
                        } else {
                            &details["session_defaults"]
                        };
                        let cfg_model = sd["model"]
                            .as_str()
                            .or_else(|| details["data"]["configuration"]["model"].as_str())
                            .or_else(|| details["config"]["model"].as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        let cfg_reasoning = sd["reasoning"]
                            .as_str()
                            .or_else(|| details["data"]["configuration"]["reasoning"].as_str())
                            .or_else(|| details["config"]["reasoning"].as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        if self.workers.contains(&agent_id) {
                            o["worker_configured"][&agent_id] = json!({"model":cfg_model,"reasoning":cfg_reasoning,"tools":sd["tools"]});
                            o["worker_metadata_errors"][&agent_id] = Value::Null;
                        } else if cfg_model.is_some() || cfg_reasoning.is_some() {
                            o["router_configured"] = json!({
                                "model": cfg_model,
                                "reasoning": cfg_reasoning,
                            });
                        }
                    }
                }
            }
            if let (Some(name), Some(db)) = (persisted_name, self.store.get()) {
                let _ = db.upsert_agent_profile(&agent_id, &name);
            }
        }
    }
    pub(super) fn poll_contexts(&self, router: &str) -> Result<(), String> {
        self.refresh_agent_metadata();
        let db = self.db();
        let mut targets=db.all(&format!("SELECT a.session_id,a.worker_profile agent_id FROM assignments a JOIN tasks t ON t.id=a.task_id WHERE a.session_id IS NOT NULL AND {ACTIVE_SQL} ORDER BY a.updated_at DESC,a.id"),[])?;
        let recent=db.all(&format!("SELECT a.session_id,a.worker_profile agent_id FROM assignments a JOIN tasks t ON t.id=a.task_id WHERE a.session_id IS NOT NULL AND NOT {ACTIVE_SQL} ORDER BY a.updated_at DESC,a.id LIMIT 8"),[])?;
        // Bound Host work per tick, not the set of Workers eligible for refresh.
        // Oldest first prevents a stale prefix from starving the rest.
        let mut due = {
            let o = self.observations.lock().unwrap();
            let ts = now();
            targets
                .iter()
                .chain(&recent)
                .filter_map(|row| {
                    let sid = row["session_id"].as_str()?;
                    if !self.workers.contains(row["agent_id"].as_str()?) {
                        return None;
                    }
                    let last = o["sessions"][sid]["config_polled"].as_i64().unwrap_or(0);
                    (ts - last >= 60_000).then_some((last, row))
                })
                .collect::<Vec<_>>()
        };
        due.sort_by_key(|(last, _)| *last);
        for (_, r) in due.into_iter().take(8) {
            let sid = need(r, "session_id")?;
            let agent = need(r, "agent_id")?;
            if let Err(e) = self.info(sid, agent, "persistent", &BACKGROUND) {
                let mut o = self.observations.lock().unwrap();
                let session = &mut o["sessions"][sid];
                session["config_polled"] = now().into();
                session["session_config"] = Value::Null;
                session["config_error"] = e.into();
            }
        }
        if self.helper_granted {
            targets.extend(db.all("SELECT session_id,agent_id FROM chat_helpers WHERE agent_id=? AND state IN ('dispatched','unknown') ORDER BY created_at DESC LIMIT 16",[self.helper.as_deref()])?)
        }
        let (poll_router, next) = {
            let o = self.observations.lock().unwrap();
            let sessions = &o["sessions"];
            (
                now() - sessions[router]["polled"].as_i64().unwrap_or(0) >= 10000,
                targets
                    .iter()
                    .filter(|r| {
                        sessions[r["session_id"].as_str().unwrap_or_default()]["context_forbidden"]
                            != true
                    })
                    .min_by_key(|r| {
                        sessions[r["session_id"].as_str().unwrap_or("")]["polled"]
                            .as_i64()
                            .unwrap_or(0)
                    })
                    .filter(|r| {
                        now()
                            - sessions[r["session_id"].as_str().unwrap_or("")]["polled"]
                                .as_i64()
                                .unwrap_or(0)
                            >= 4000
                    }),
            )
        };
        if poll_router {
            self.live_context(router, &self.router)?;
        }
        if let Some(r) = next {
            let sid = need(r, "session_id")?;
            let agent = need(r, "agent_id")?;
            self.live_context(sid, agent)?;
        }
        Ok(())
    }
    fn status(&self) -> Result<Value, String> {
        let db = self.db();
        let mut active = db.all(
            &format!("{WORKERS} WHERE {ACTIVE_SQL} ORDER BY a.updated_at DESC,a.id"),
            [],
        )?;
        let mut recent=db.all(&format!("{WORKERS} WHERE a.session_id IS NOT NULL AND NOT {ACTIVE_SQL} ORDER BY a.updated_at DESC,a.id LIMIT 8"),[])?;
        let mut helpers=db.all("SELECT h.member,h.session_id,h.agent_id,h.source_message_id,h.state,h.host_incarnation,m.user_seq source_user_seq,count(*) OVER() total,sum(h.state IN ('dispatched','unknown')) OVER() active FROM chat_helpers h LEFT JOIN chat_messages m ON m.id=h.source_message_id ORDER BY h.state IN ('dispatched','unknown') DESC,h.created_at DESC LIMIT 16",[])?;
        let o = self.observations.lock().unwrap();
        let sessions = &o["sessions"];
        let router = self
            .router_session
            .get()
            .map(String::as_str)
            .unwrap_or_default();
        let r = &sessions[router];
        let ctx = &r["context"];
        let mut session_overlays = serde_json::Map::new();
        for row in active.iter_mut().chain(&mut recent).chain(&mut helpers) {
            let sid = row["session_id"].as_str().unwrap_or("").to_owned();
            let session = &sessions[sid.as_str()];
            for k in [
                "host_status",
                "config_error",
                "last_outcome",
                "observed_at",
                "context",
                "context_error",
                "live_activity",
                "turn_started_at",
                "active_turn_id",
            ] {
                row[k] = session[k].clone()
            }
            row["tool_count"] = session["turn_tool_count"].clone();
            if row.get("member").is_some() {
                row["direct_chat_capable"] = if self.helper_granted {
                    session["direct_chat_capable"].clone()
                } else {
                    false.into()
                };
                row["session_live"] =
                    if self.helper_incarnation_mismatch(row["host_incarnation"].as_str()) {
                        json!(false)
                    } else {
                        match session_live_from_obs(session, row["state"].as_str()) {
                            Some(live) => json!(live),
                            None => Value::Null,
                        }
                    };
            }
            if !sid.is_empty() {
                let mut ov = json!({
                    "host_status": row["host_status"],
                    "last_outcome": row["last_outcome"],
                    "observed_at": row["observed_at"],
                    "context": row["context"],
                    "context_error": row["context_error"],
                    "live_activity": row["live_activity"],
                    "turn_started_at": row["turn_started_at"],
                    "tool_count": row["tool_count"],
                    "active_turn_id": row["active_turn_id"],
                });
                if row.get("member").is_some() {
                    ov["direct_chat_capable"] = row["direct_chat_capable"].clone();
                    ov["session_live"] = row["session_live"].clone();
                }
                session_overlays.insert(sid, ov);
            }
        }
        let mut agent_names_map = serde_json::Map::new();
        if let Ok(persisted) = db.load_agent_profiles() {
            for (k, v) in persisted {
                agent_names_map.insert(k, v.into());
            }
        }
        if let Some(live_names) = o.get("agent_names").and_then(Value::as_object) {
            for (k, v) in live_names {
                agent_names_map.insert(k.clone(), v.clone());
            }
        }
        let agent_names = Value::Object(agent_names_map);
        let worker_drifts: Vec<_> = active
            .iter()
            .chain(&recent)
            .filter_map(|row| worker_config_drift(row, &o))
            .collect();
        let drift = router_config_drift(&o["router_configured"], ctx, &r["session_config"]);
        Ok(
            json!({"workers":active,"workers_total":active.first().map_or(0,|v|v["total"].as_i64().unwrap_or_default()),"recent_workers":recent,"helpers":helpers,"helpers_total":helpers.first().map_or(0,|v|v["total"].as_i64().unwrap_or_default()),"helpers_active":helpers.first().map_or(0,|v|v["active"].as_i64().unwrap_or_default()),"session_overlays":Value::Object(session_overlays),"helper_error":o["direct_error"].as_str().or(o["helper_error"].as_str()),"helper_agent_id":self.helper,"helper_automation":self.helper_granted,
            "worker_config_drifts":worker_drifts,"worker_metadata_errors":o["worker_metadata_errors"],
            "checkpoint_error":o["checkpoint_error"],"recall_warm_error":o["recall_warm_error"],
            "worker_alert_error":o["worker_alert_error"],
            "router_state":r["host_status"],"router_active_turn_id":r["active_turn_id"],"router_live_activity":r["live_activity"],"router_turn_started_at":r["turn_started_at"],"router_tool_count":r["turn_tool_count"],"router_info":{"session_id":self.router_session.get(),"agent_id":self.router,"model":ctx["model"],"reasoning":ctx["reasoning"]},"router_context":ctx,"agent_names":agent_names,"router_config_drift":drift,"wake_error":o["wake_error"],"scheduler_alive":self.ready(),"scheduler_ready":self.ready() && self.router_session.get().is_some(),"scheduler_error":o["scheduler_error"],"observed_at":now(),"context_error":o["context_error"],"subscription_error":o["subscription_error"]}),
        )
    }
    fn delegated_history(&self, h: &Value, items: &mut Vec<Value>) -> Result<(), String> {
        let sid = need(h, "session_id")?;
        let member = need(h, "member")?;
        let db = self.db();
        for m in db.all(
            "SELECT text,created_at FROM chat_messages WHERE direction='user' AND id=?",
            [need(h, "source_message_id")?],
        )? {
            items.push(
                json!({"kind":"user","source":"user","text":m["text"],"timestamp":m["created_at"]}),
            )
        }
        let mut transcript = vec![];
        let scan=self.history(self.router_session.get().map(String::as_str).ok_or("Router not configured")?,&self.router,32,&BACKGROUND,|i|{
            if i["kind"]=="user" && i["source"]["relation"]=="child" && i["source"]["message_kind"]=="result" && i["source"]["source"]["session_id"]==sid && i["source"]["source"]["agent_id"]==h["agent_id"]{
                transcript.push(json!({"kind":"assistant","position":i["position"],"partial":false,"text":clipped(helper_result_body(i["text"].as_str().unwrap_or_default()),6000),"timestamp":i["received_at"]}));
            }else if i["kind"]=="assistant"{
                for p in i["response"]["content"].as_array().into_iter().flatten(){let d=&p["data"];let a=&d["arguments"];
                    if p["type"]=="tool_call" && d["name"]=="agent" && ((a["action"]=="create" && a["member"]==member && a["agent"]==h["agent_id"])||(a["action"]=="send"&&a["target"]==member)){
                        let text=clipped(a["text"].as_str().unwrap_or_default(),6000);let name=format!("agent.{}",need(a,"action")?);
                        transcript.push(json!({"kind":"tool_call","name":name,"tool_name":name,"tool_call_id":d["tool_call_id"],"position":i["position"],"timestamp":i["recorded_at"],"summary":name,"args_preview":text,"text":text}));
                    }
                }
            }Ok(transcript.len()>=60)
        });
        let completed = matches!(h["state"].as_str(), Some("returned" | "done"))
            || transcript.iter().any(|item| item["kind"] == "assistant");
        for item in transcript.into_iter().rev() {
            let result = (completed && item["name"] == "agent.create").then(|| {
                json!({
                    "kind": "tool_result", "tool_name": "agent.create", "name": "agent.create",
                    "tool_call_id": item["tool_call_id"], "outcome": "completed"
                })
            });
            items.push(item);
            items.extend(result);
        }
        for row in db.all("SELECT id,text,state,created_at FROM (SELECT * FROM agent_direct_messages WHERE target_kind='helper' AND session_id=? ORDER BY created_at DESC LIMIT 60) ORDER BY created_at",[sid])?{
            items.push(json!({"kind":"user","source":"direct","id":row["id"],"state":row["state"],"text":clipped(row["text"].as_str().unwrap_or_default(),6000),"timestamp":row["created_at"]}));
        }
        scan
    }
    // Historical evidence is read-only: never fall back to this resolver for
    // send, cancellation or rotation of a current assignment.
    fn inspect_worker(&self, sid: &str) -> Result<Value, String> {
        let mut rows=self.db().all(
            "WITH history AS (
                SELECT assignment_id FROM send_executions WHERE session_id=?1
                UNION SELECT assignment_id FROM effects WHERE kind='send' AND json_extract(payload,'$.session_id')=?1
                UNION SELECT assignment_id FROM reports WHERE session_id=?1)
             SELECT a.id assignment_id,a.worker_profile,a.status worker_state,?1 session_id,
                    t.id task_id,t.scope,t.title,t.status task_status
             FROM assignments a JOIN tasks t ON t.id=a.task_id
             WHERE a.session_id=?1 OR a.id IN (SELECT assignment_id FROM history) LIMIT 2",[sid])?;
        if rows.len() != 1 || !self.workers.contains(need(&rows[0], "worker_profile")?) {
            return Err("unknown worker session".into());
        }
        Ok(rows.remove(0))
    }
    fn worker(&self, target: &str) -> Result<Value, String> {
        let rows=self.db().all("SELECT a.id assignment_id,a.worker_profile,a.status worker_state,a.session_id,t.id task_id,t.scope,t.title,t.status task_status FROM assignments a JOIN tasks t ON t.id=a.task_id WHERE a.id=?1 OR a.session_id=?1",[target])?;
        if rows.len() != 1 || !self.workers.contains(need(&rows[0], "worker_profile")?) {
            return Err("unknown worker session".into());
        }
        Ok(rows.into_iter().next().unwrap())
    }
}
impl ChatIpcBackend for App {
    fn rotate_session(&self, kind: &str, target: &str) -> Result<Value, String> {
        let db = self.db();
        if kind == "router" {
            let current = self.router_session.get().map(String::as_str);
            if let Some(sid) = current {
                self.check_idle(sid, &self.router)?;
            }
            let status = db.status()?;
            if status["pending"] != 0 || status["claimed"] != 0 {
                return Err("Router busy: pending or claimed inbox messages".into());
            }
            let sid = self.discover_router(current)?;
            return Ok(
                json!({"rotated":false,"candidate_session_id":sid,"note":format!("Eligible Router {sid}. To switch, set router_session on a fresh ledger and restart; the current ledger binding was not changed.")}),
            );
        }
        if kind != "worker" {
            return Err("rotation requires worker or router".into());
        }
        let candidates = db.all(
            "SELECT id,session_id,worker_profile,status,
                    (SELECT id FROM effects e WHERE e.assignment_id=a.id AND kind='send'
                     ORDER BY rowid DESC LIMIT 1) last_send,
                    EXISTS(SELECT 1 FROM effects e WHERE e.assignment_id=a.id
                           AND state IN ('pending','dispatching','unknown')) busy
             FROM assignments a
             WHERE id=?1 OR session_id=?1 OR (length(?1)>=6 AND
                   (substr(id,1,length(?1))=?1 OR substr(session_id,1,length(?1))=?1))
             ORDER BY (id=?1 OR session_id=?1) DESC LIMIT 2",
            [target],
        )?;
        let row = candidates.first().ok_or(
            "unknown Worker; use assignment/session ID or unique prefix of at least six characters",
        )?;
        if candidates.len() > 1
            && (row["id"] != target && row["session_id"] != target
                || candidates[1]["id"] == target
                || candidates[1]["session_id"] == target)
        {
            return Err("ambiguous Worker id".into());
        }
        if !super::scheduler::ACTIVE.contains(&need(row, "status")?) {
            return Err("Worker assignment is no longer active".into());
        }
        if row["busy"] != 0 {
            return Err("Worker busy: unresolved effects".into());
        }
        let aid = need(row, "id")?;
        let sid = need(row, "session_id")?;
        let agent = need(row, "worker_profile")?;
        if !self.workers.contains(agent) {
            return Err("Worker not configured".into());
        }
        self.check_idle(sid, agent)?;
        db.rotate_worker(aid, sid, row["last_send"].as_str())?;
        self.wake();
        Ok(
            json!({"rotated":true,"assignment_id":aid,"old_session_id":sid,"note":"new Worker session queued with current agent config"}),
        )
    }
    fn status_extra(&self) -> Value {
        self.status().unwrap_or_else(|e|json!({"scheduler_alive":self.ready(),"scheduler_ready":self.ready(),"status_error":e}))
    }
    fn wake(&self) {
        App::wake(self)
    }
    fn search_public(&self, query: &str, limit: usize) -> Result<Value, String> {
        Recall::open(&self.path)?.search_public(self.db(), query, limit)
    }
    fn inspect_session(
        &self,
        kind: &str,
        sid: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        if !(1..=60).contains(&limit) || cursor.is_some_and(str::is_empty) || sid.trim().is_empty()
        {
            return Err("invalid session inspection arguments".into());
        }
        if kind == "router" {
            let router_sid = self
                .router_session
                .get()
                .map(String::as_str)
                .ok_or("Router not configured")?;
            let turn_id = sid
                .strip_prefix("turn:")
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if sid.starts_with("turn:") && turn_id.is_none() {
                return Err("invalid router turn_id".into());
            }
            let mut row = json!({
                "session_id": router_sid,
                "agent_id": self.router,
                "turn_id": turn_id,
            });
            let mut items = vec![];
            if let Some(tid) = turn_id {
                let mut matched = vec![];
                let mut seen_turn = false;
                let scan = self.scan_history(router_sid, &self.router, 32, &BACKGROUND, |item| {
                    if item["turn_id"].as_str() == Some(tid) {
                        seen_turn = true;
                        matched.push(item.clone());
                    } else if seen_turn && item["turn_id"].is_string() {
                        return Ok(true);
                    }
                    Ok(false)
                });
                match scan {
                    Ok(complete) => {
                        let mut usage = Usage::default();
                        for i in &matched {
                            usage.add(i);
                        }
                        row["usage_summary"] = usage.summary(complete);
                        matched.reverse();
                        for i in &matched {
                            entries(i, &mut items);
                        }
                        row["next_cursor"] = Value::Null;
                    }
                    Err(e) => row["error"] = e.into(),
                }
            } else {
                let mut req = json!({"limit": limit, "direction": "backward"});
                if let Some(c) = cursor {
                    req["cursor"] = c.into();
                }
                match self.history_page(router_sid, &self.router, req, &BACKGROUND) {
                    Ok(page) => {
                        if cursor.is_none() {
                            self.session_usage(router_sid, &self.router, &page, &mut row);
                        }
                        for i in page["items"].as_array().ok_or("invalid history page")? {
                            entries(i, &mut items);
                        }
                        row["next_cursor"] = page["next_cursor"].clone();
                    }
                    Err(e) => row["error"] = e.into(),
                }
            }
            match self.live_context(router_sid, &self.router) {
                Ok(v) => row["context"] = v,
                Err(e) => row["context_error"] = e.into(),
            }
            let o = self.observations.lock().unwrap();
            let snap = &o["sessions"][router_sid];
            for k in [
                "host_status",
                "last_outcome",
                "live_activity",
                "turn_started_at",
            ] {
                row[k] = snap[k].clone();
            }
            row["tool_count"] = snap["turn_tool_count"].clone();
            row["items"] = Value::Array(items);
            row["kind"] = "router".into();
            row["observed_at"] = now().into();
            return Ok(row);
        }
        let (real_sid, worker_turn_id): (&str, Option<&str>) = if kind == "worker" {
            if let Some(rest) = sid.strip_prefix("turn:") {
                let Some((s, t)) = rest.split_once(':') else {
                    return Err("invalid worker turn session_id".into());
                };
                let (s, t) = (s.trim(), t.trim());
                if s.is_empty() || t.is_empty() {
                    return Err("invalid worker turn session_id".into());
                }
                (s, Some(t))
            } else {
                (sid, None)
            }
        } else {
            (sid, None)
        };
        let mut row = match kind {
            "worker" => {
                let mut w = self.inspect_worker(real_sid)?;
                w["agent_id"] = w["worker_profile"].clone();
                if let Some(tid) = worker_turn_id {
                    w["turn_id"] = tid.into();
                }
                w
            }
            "helper" => {
                let h = self.db().get_helper(sid)?;
                if h["session_id"] != sid || h["agent_id"].as_str() != self.helper.as_deref() {
                    return Err("unknown helper session".into());
                }
                h
            }
            _ => return Err("invalid session kind".into()),
        };
        let agent = need(&row, "agent_id")?.to_owned();
        let mut items = vec![];
        let mut req = json!({"limit":limit,"direction":"backward"});
        if let Some(c) = cursor {
            req["cursor"] = c.into()
        }
        let mut fallback = kind == "helper" && !self.helper_granted;
        if let Some(tid) = worker_turn_id {
            let mut matched = vec![];
            let mut seen_turn = false;
            let mut turn_settled = false;
            let scan = self.scan_history(real_sid, &agent, 32, &BACKGROUND, |item| {
                if item["turn_id"].as_str() == Some(tid) {
                    seen_turn = true;
                    if item["kind"] == "turn_finished" {
                        turn_settled = true;
                    }
                    matched.push(item.clone());
                } else if seen_turn && item["turn_id"].is_string() {
                    return Ok(true);
                }
                Ok(false)
            });
            match scan {
                Ok(complete) => {
                    let mut usage = Usage::default();
                    for i in &matched {
                        usage.add(i);
                    }
                    row["usage_summary"] = usage.summary(complete);
                    matched.reverse();
                    for i in &matched {
                        entries(i, &mut items);
                    }
                    row["next_cursor"] = Value::Null;
                    row["turn_settled"] = json!(turn_settled);
                }
                Err(e) => {
                    row["error"] = e.into();
                    row["turn_settled"] = json!(false);
                }
            }
            match self.live_context(real_sid, &agent) {
                Ok(v) => row["context"] = v,
                Err(e) => row["context_error"] = e.into(),
            }
        } else if !fallback {
            match self.history_page(real_sid, &agent, req, &BACKGROUND) {
                Ok(page) => {
                    if cursor.is_none() {
                        self.session_usage(real_sid, &agent, &page, &mut row);
                    }
                    for i in page["items"].as_array().ok_or("invalid history page")? {
                        entries(i, &mut items)
                    }
                    row["next_cursor"] = page["next_cursor"].clone();
                }
                Err(e) if kind == "helper" && e.contains("rejected") => {
                    fallback = true;
                    row["error"] = e.into()
                }
                Err(e) => row["error"] = e.into(),
            }
            if !fallback {
                match self.live_context(real_sid, &agent) {
                    Ok(v) => row["context"] = v,
                    Err(e) => row["context_error"] = e.into(),
                }
            }
        }
        if fallback {
            match self.delegated_history(&row, &mut items) {
                Ok(()) if !items.is_empty() => {
                    let notice = "Delegated via Router — showing Router-captured prompt & result";
                    row["error"] = Value::Null;
                    row["source"] = "delegated_router".into();
                    row["notice"] = notice.into();
                    row["note"] = notice.into();
                }
                Ok(()) if row["error"].is_null() => {
                    row["error"] = "No delegated Router history available".into();
                }
                Ok(()) => {}
                Err(e) => row["error"] = e.into(),
            }
            row["next_cursor"] = Value::Null;
            row["context"] = Value::Null;
            row["history_source"] = "router".into();
            self.observations.lock().unwrap()["sessions"][sid]["direct_chat_capable"] =
                false.into();
        }
        let o = self.observations.lock().unwrap();
        let snap = &o["sessions"][real_sid];
        for k in [
            "host_status",
            "last_outcome",
            "live_activity",
            "turn_started_at",
            "direct_chat_capable",
        ] {
            row[k] = snap[k].clone()
        }
        row["tool_count"] = snap["turn_tool_count"].clone();
        row["items"] = Value::Array(items);
        row["kind"] = kind.into();
        row["observed_at"] = now().into();
        Ok(row)
    }
    fn send_agent(&self, kind: &str, target: &str, mid: &str, text: &str) -> Result<Value, String> {
        if !self.ready() {
            return Err("extension not ready".into());
        }
        let db = self.db();
        // Canonical UUID retries must address the same record even when the UI
        // switches between hyphenated and compact spelling.
        let compact = mid.replace('-', "");
        let canonical;
        let mid = if mid.len() <= 36
            && compact.len() == 32
            && compact.bytes().all(|b| b.is_ascii_hexdigit())
        {
            canonical = compact.to_ascii_lowercase();
            canonical.as_str()
        } else {
            mid
        };
        let row = match kind {
            "worker" => self.worker(target)?,
            "helper" if target == "new" => {
                if !self.helper_granted {
                    return Err("creating a memory Helper requires automation grant".into());
                }
                Value::Null
            }
            "helper" => {
                let h = db.get_helper(target)?;
                if h["session_id"] != target || h["agent_id"].as_str() != self.helper.as_deref() {
                    return Err("unknown Helper session".into());
                }
                h
            }
            _ => return Err("unknown target kind".into()),
        };
        let request = new_host_id()?;
        let mut record = db.register_direct_message(
            mid,
            kind,
            target,
            row["session_id"].as_str(),
            text,
            Some(&request),
        )?;
        if record["duplicate"] != true {
            let delivered = if kind == "worker" {
                self.deliver_worker(&row, mid, &request, text)
            } else {
                match self.deliver_helper(&row, mid, &request, text) {
                    Ok("via_router") => {
                        let sid = need(&row, "session_id").map_err(DirectDeliverErr::BeforeAccept);
                        let member = need(&row, "member").map_err(DirectDeliverErr::BeforeAccept);
                        let parent =
                            need(&row, "source_message_id").map_err(DirectDeliverErr::BeforeAccept);
                        match (sid, member, parent) {
                            (Ok(sid), Ok(member), Ok(parent)) => db
                                .route_helper(mid, sid, member, parent, text)
                                .map_err(DirectDeliverErr::BeforeAccept),
                            (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => Err(e),
                        }
                    }
                    Ok(delivery) => {
                        db.update_direct_message(mid, delivery, None)
                            .map_err(|error| DirectDeliverErr::AfterAccept {
                                target_state: delivery,
                                error,
                            })
                    }
                    Err(e) => Err(DirectDeliverErr::BeforeAccept(e)),
                }
            };
            match delivered {
                Ok(updated) => {
                    record = updated;
                    if kind == "helper" && record["state"] == "direct" {
                        self.observations.lock().unwrap()["direct_scan"] =
                            record["session_id"].clone();
                    } else if kind == "worker" && !record["session_id"].is_null() {
                        self.observations.lock().unwrap()["direct_worker_scan"] =
                            record["session_id"].clone();
                    }
                    self.wake()
                }
                Err(DirectDeliverErr::BeforeAccept(e)) => {
                    db.update_direct_message(
                        mid,
                        if uncertain(&e) { "unknown" } else { "failed" },
                        Some(&e),
                    )?;
                    return Err(e);
                }
                Err(DirectDeliverErr::AfterAccept {
                    target_state,
                    error,
                }) => {
                    record = handle_post_accept_failure(db, mid, target_state, error)?;
                    if kind == "helper" && record["state"] == "direct" {
                        self.observations.lock().unwrap()["direct_scan"] =
                            record["session_id"].clone();
                    } else if kind == "worker" && !record["session_id"].is_null() {
                        self.observations.lock().unwrap()["direct_worker_scan"] =
                            record["session_id"].clone();
                    }
                    self.wake();
                }
            }
        }
        match record["state"].as_str() {
            Some("queued_effect" | "via_router" | "direct" | "answered" | "turn_failed") => {
                record["delivery"] = record["state"].clone();
                record["message_id"] = mid.into();
                Ok(record)
            }
            _ => Err(record["error"]
                .as_str()
                .unwrap_or("delivery in progress or unconfirmed; no replay")
                .into()),
        }
    }
    fn cancel_target(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_revision: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        let target_id = target_id.trim();
        if target_id.is_empty() {
            return Err("target_id required".into());
        }
        match target_kind.trim() {
            "session" => {
                let agent = self.resolve_managed_session(target_id)?;
                let Some(outcome) = self.cancel_session_active_turn(target_id, &agent)? else {
                    return Err("no active turn running in session".into());
                };
                let cancel_note = (!outcome.cancel_claimed).then(|| {
                    let st = outcome.turn_state.as_deref().unwrap_or("unknown");
                    format!("turn {} already {st}; cancel not claimed", outcome.turn_id)
                });
                self.wake();
                Ok(json!({
                    "target_kind": "session",
                    "session_id": target_id,
                    "turn_id": outcome.turn_id,
                    "turn_cancelled": outcome.cancel_claimed,
                    "cancel_claimed": outcome.cancel_claimed,
                    "turn_state": outcome.turn_state,
                    "cancel_note": cancel_note,
                }))
            }
            "task" => {
                let db = self.db();
                // H5: Commit ledger cancellation atomically first (validating existence, terminal state,
                // and expected_revision) before dispatching any Host turn.cancel side effects.
                let ledger_res = db.cancel_task_ui(target_id, expected_revision, reason)?;
                let mut turn_cancelled = false;
                let mut cancel_claimed: Option<bool> = None;
                let mut turn_state: Option<String> = None;
                let mut notes: Vec<String> = Vec::new();
                if let Some(assignments) = ledger_res["cancelled_assignments"].as_array() {
                    for row in assignments {
                        let Some(sid) = row["session_id"].as_str().filter(|s| !s.trim().is_empty())
                        else {
                            continue;
                        };
                        let Some(profile) = row["worker_profile"]
                            .as_str()
                            .filter(|p| self.workers.contains(*p))
                        else {
                            continue;
                        };
                        match self.cancel_session_active_turn(sid, profile) {
                            Ok(Some(outcome)) => {
                                cancel_claimed =
                                    Some(cancel_claimed.unwrap_or(false) || outcome.cancel_claimed);
                                if outcome.turn_state.is_some() {
                                    turn_state = outcome.turn_state.clone();
                                }
                                if outcome.cancel_claimed {
                                    turn_cancelled = true;
                                } else {
                                    let st = outcome.turn_state.as_deref().unwrap_or("unknown");
                                    notes.push(format!(
                                        "session {sid}: turn {} already {st}; cancel not claimed",
                                        outcome.turn_id
                                    ));
                                }
                            }
                            Ok(None) => {}
                            Err(e) => notes.push(format!("session {sid}: {e}")),
                        }
                    }
                }
                let cancel_note = (!notes.is_empty()).then(|| notes.join("; "));
                self.wake();
                Ok(json!({
                    "target_kind": "task",
                    "ledger_cancelled": true,
                    "task": ledger_res["task"],
                    "cancelled_assignments": ledger_res["cancelled_assignments"],
                    "cancelled_session_ids": ledger_res["cancelled_session_ids"],
                    "skipped_effects": ledger_res["skipped_effects"],
                    "turn_cancelled": turn_cancelled,
                    "cancel_claimed": cancel_claimed,
                    "turn_state": turn_state,
                    "cancel_note": cancel_note,
                }))
            }
            _ => Err("invalid cancel target_kind".into()),
        }
    }
}
struct TurnCancelOutcome {
    turn_id: String,
    cancel_claimed: bool,
    turn_state: Option<String>,
}
impl App {
    fn resolve_managed_session(&self, sid: &str) -> Result<String, String> {
        if self.router_session.get().map(String::as_str) == Some(sid) {
            return Ok(self.router.clone());
        }
        let db = self.db();
        let workers = db.all(
            "SELECT worker_profile FROM assignments WHERE session_id=?1 ORDER BY updated_at DESC, rowid DESC LIMIT 1",
            [sid],
        )?;
        if let Some(row) = workers.first()
            && let Some(profile) = row["worker_profile"].as_str()
            && self.workers.contains(profile)
        {
            return Ok(profile.to_owned());
        }
        if let Some(helper) = self.helper.as_deref() {
            let helpers = db.all(
                "SELECT agent_id FROM chat_helpers WHERE session_id=?1 AND agent_id=?2 LIMIT 1",
                params![sid, helper],
            )?;
            if !helpers.is_empty() {
                return Ok(helper.to_owned());
            }
            let dispatches = db.all(
                "SELECT agent_id FROM helper_dispatches WHERE session_id=?1 AND agent_id=?2 LIMIT 1",
                params![sid, helper],
            )?;
            if !dispatches.is_empty() {
                return Ok(helper.to_owned());
            }
        }
        Err("unknown or unmanaged session".into())
    }
    pub(super) fn cancel_worker_turn(
        &self,
        ctx: &Value,
        args: &Value,
        chat_mode: bool,
    ) -> Result<Value, String> {
        let db = self.db();
        let a = db.cancel_assignment_target(ctx, args, chat_mode)?;
        let sid = need(&a, "session_id")?;
        let agent = need(&a, "worker_profile")?;
        if !self.workers.contains(agent) {
            return Err("unknown worker profile".into());
        }
        let keep_inbox = args["keep_inbox"].as_bool().unwrap_or(true);
        let mut row =
            json!({"assignment_id":a["id"],"session_id":sid,"cancelled":false,"status":"idle"});
        let outcome = self.cancel_with_inbox(sid, agent, keep_inbox, |turn, operation| {
            let pending = json!({"assignment_id":a["id"],"session_id":sid,"status":"unknown",
                "turn_id":turn,"operation_id":operation,"uncertain":true,"cancelled":null});
            db.record_cancel(ctx, args, chat_mode, &pending)?;
            row = pending;
            Ok(())
        });
        match outcome {
            Ok(None) => db.record_cancel(ctx, args, chat_mode, &row)?,
            Ok(Some(outcome)) => {
                row.as_object_mut().unwrap().remove("uncertain");
                row["cancelled"] = outcome.cancel_claimed.into();
                row["status"] = json!(outcome.turn_state);
                db.finish_cancel(ctx, &row)?;
                self.wake();
            }
            Err(e) if row["uncertain"] == true => {
                return Err(format!("turn.cancel delivery unknown: {e}"));
            }
            Err(e) => return Err(e),
        }
        Ok(row)
    }
    fn cancel_session_active_turn(
        &self,
        sid: &str,
        agent: &str,
    ) -> Result<Option<TurnCancelOutcome>, String> {
        self.cancel_with_inbox(sid, agent, true, |_, _| Ok(()))
    }
    fn cancel_with_inbox(
        &self,
        sid: &str,
        agent: &str,
        keep_inbox: bool,
        reserve: impl FnOnce(&str, &str) -> Result<(), String>,
    ) -> Result<Option<TurnCancelOutcome>, String> {
        let state = self.snapshot("session.state", sid, agent)?;
        let Some(turn_id) = state["active_turn_id"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        else {
            if state["status"] == "idle" && state["active_turn_id"].is_null() {
                return Ok(None);
            }
            return Err("session.state missing active_turn_id for non-idle Worker".into());
        };
        let binding_revision = if !state["binding_revision"].is_null() {
            state["binding_revision"].clone()
        } else {
            let info = self
                .rpc
                .call("session.get", json!({"target": {"session_id": sid}}))?;
            if info["id"] != sid
                || info["agent_id"] != agent
                || info
                    .get("host_id")
                    .is_some_and(|h| h != &self.host["host_id"])
            {
                return Err("Session binding changed; refusing cancel".into());
            }
            info["binding_revision"].clone()
        };
        if binding_revision.is_null() {
            return Err("missing session binding_revision".into());
        }
        let op_id = new_host_id()?;
        reserve(&turn_id, &op_id)?;
        let receipt = self.rpc.call(
            "turn.cancel",
            json!({
                "target": { "session_id": sid },
                "binding": { "mode": "revision", "binding_revision": binding_revision },
                "operation_id": op_id,
                "turn_id": turn_id,
                "keep_inbox": keep_inbox,
            }),
        )?;
        if receipt["host_id"] != self.host["host_id"]
            || receipt["session_id"] != sid
            || receipt["agent_id"] != agent
            || receipt["operation_id"] != op_id
            || receipt["turn_id"] != turn_id
        {
            return Err("invalid turn.cancel receipt".into());
        }
        let Some(cancel_claimed) = receipt["result"]["cancel_claimed"].as_bool() else {
            return Err("invalid turn.cancel receipt: missing boolean cancel_claimed".into());
        };
        let turn_state = receipt["result"]["turn_state"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Ok(Some(TurnCancelOutcome {
            turn_id,
            cancel_claimed,
            turn_state,
        }))
    }
    fn deliver_worker(
        &self,
        w: &Value,
        mid: &str,
        request: &str,
        text: &str,
    ) -> Result<Value, DirectDeliverErr> {
        let sid = need(w, "session_id").map_err(DirectDeliverErr::BeforeAccept)?;
        let db = self.db();
        match need(w, "worker_state").map_err(DirectDeliverErr::BeforeAccept)? {
            "bound" | "dispatched" | "waiting" | "send_rejected" => {
                let scope = need(w, "scope").map_err(DirectDeliverErr::BeforeAccept)?;
                tools::project(scope).map_err(DirectDeliverErr::BeforeAccept)?;
                let aid = need(w, "assignment_id").map_err(DirectDeliverErr::BeforeAccept)?;
                let src = json!({"session_id":sid,"turn_id":"direct","call_id":mid,"direct_message_id":mid});
                db.queue_direct_worker_send(mid, aid, text, &src)
                    .map_err(DirectDeliverErr::BeforeAccept)
            }
            "ended" | "cancelled" | "failed" => {
                let profile = need(w, "worker_profile").map_err(DirectDeliverErr::BeforeAccept)?;
                let info = self
                    .info(sid, profile, "persistent", &BACKGROUND)
                    .map_err(DirectDeliverErr::BeforeAccept)?;
                self.send(&info, request, text, &Value::Null)
                    .map_err(DirectDeliverErr::BeforeAccept)?;
                db.update_direct_message(mid, "direct", None)
                    .map_err(|error| DirectDeliverErr::AfterAccept {
                        target_state: "direct",
                        error,
                    })
            }
            _ => Err(DirectDeliverErr::BeforeAccept(
                "assignment not available".into(),
            )),
        }
    }
    fn deliver_helper(
        &self,
        row: &Value,
        mid: &str,
        request: &str,
        text: &str,
    ) -> Result<&'static str, String> {
        let db = self.db();
        let agent = self.helper.as_deref().ok_or("no Helper configured")?;
        let sid = if row.is_null() {
            let sid = self.create_session(agent, "memory", &new_host_id()?)?;
            let incarnation = self.host["host_incarnation"].as_str();
            db.with_db(|c|->Result<(),String>{
                let tx=c.unchecked_transaction().map_err(|e|e.to_string())?;
                tx.execute("INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,created_at,host_incarnation) VALUES(?,?,?,?,?,'dispatched',?,?)",params![sid,agent,request,format!("direct-{mid}"),format!("mem-{sid}"),now(),incarnation]).map_err(|e|e.to_string())?;
                tx.execute("UPDATE agent_direct_messages SET session_id=? WHERE id=?",[sid.as_str(),mid]).map_err(|e|e.to_string())?;
                tx.commit().map_err(|e|e.to_string())
            })?;
            sid
        } else {
            need(row, "session_id")?.to_owned()
        };
        let standalone = row.is_null()
            || row["source_message_id"]
                .as_str()
                .is_some_and(|s| s.starts_with("direct-"));
        if self.helper_granted {
            let result = self
                .info(&sid, agent, "memory", &BACKGROUND)
                .and_then(|info| self.send(&info, request, text, &Value::Null));
            match result {
                Ok(_) => {
                    self.observations.lock().unwrap()["sessions"][&sid]["direct_chat_capable"] =
                        true.into();
                    return Ok("direct");
                }
                Err(e) if !standalone && e.contains("forbidden") => {}
                Err(e) => return Err(e),
            }
        }
        if standalone {
            return Err("standalone Helper requires automation grant".into());
        }
        self.observations.lock().unwrap()["sessions"][&sid]["direct_chat_capable"] = false.into();
        Ok("via_router")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v123_audit_usage_empty_and_mixed_cache_coverage() {
        let mut usage = Usage::default();
        let item = |u: Value| json!({"kind":"assistant","response":{"usage":u}});
        usage.add(&item(json!({})));
        usage.add(&item(json!({"input_tokens":null,"cache_read_tokens":"0"})));
        assert!(usage.summary(true).is_null());
        usage.add(&item(
            json!({"provider_input_tokens":100,"cache_read_tokens":0}),
        ));
        assert_eq!(usage.summary(true)["cache_hit_pct"], 0.0);
        usage.add(&item(json!({"provider_input_tokens":100})));
        let summary = usage.summary(true);
        assert_eq!(summary["requests"], 2);
        assert_eq!(summary["total_input_tokens"], 200);
        assert!(summary["cache_hit_pct"].is_null());
        usage.add(&item(
            json!({"input_tokens":80,"cache_read_tokens":60,"provider_input_tokens":100}),
        ));
        assert_eq!(usage.summary(true)["total_input_tokens"], 300);
        for (cached, partial) in [
            (0, json!({"output_tokens":25})),
            (50, json!({"reasoning_tokens":10})),
            (50, json!({"cache_read_tokens":0})),
            (50, json!({"input_tokens":0})),
        ] {
            let mut mixed = Usage::default();
            mixed.add(&item(
                json!({"provider_input_tokens":100,"cache_read_tokens":cached}),
            ));
            mixed.add(&item(partial));
            let summary = mixed.summary(true);
            assert_eq!(summary["requests"], 2);
            assert!(summary["cache_hit_pct"].is_null(), "{summary}");
        }
    }

    #[test]
    fn context_keeps_unknown_counts_distinct_from_zero() {
        let actual = context(
            &json!({"occupancy":{"used_tokens":0},"active_turn":{"context_used_tokens":500,"model":{"model":"a","context_window":8000}},"history":{"latest_response":{"usage":{"provider_input_tokens":320,"input_tokens":220}}}}),
        );
        assert_eq!(actual["model"], "a");
        assert_eq!(actual["used_tokens"], 0);
        assert_eq!(actual["window_tokens"], 8000);
        assert_eq!(actual["latest_prompt_tokens"], 320);
        assert_eq!(actual["input_tokens"], 220);
        assert!(actual["output_tokens"].is_null());
    }

    #[test]
    fn inspector_normalizes_partial_tool_call_and_result() {
        let mut items = vec![];
        entries(
            &json!({"position":1,"kind":"partial","partial":{"model":"a","content":[{"type":"text","data":"中文"},{"type":"reasoning","data":{"summary":"checking"}},{"type":"tool_call","data":{"tool_call_id":"tool","name":"read","arguments":{"path":"/path/file"}}}]}}),
            &mut items,
        );
        entries(
            &json!({"position":2,"kind":"tool_result","name":"read","tool_call_id":"tool","result":{"outcome":"success","output":{"content":"file"}}}),
            &mut items,
        );
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["partial"], true);
        assert_eq!(items[0]["text"], "中文");
        assert_eq!(items[0]["reasoning"], "checking");
        assert_eq!(items[1]["kind"], "tool_call");
        assert!(
            items[1]["args_preview"]
                .as_str()
                .unwrap()
                .contains("/path/file")
        );
        assert_eq!(items[2]["output_preview"], "file");
        assert_eq!(
            helper_result_body("<delegation-result session=\"s\">\nreply\n</delegation-result>"),
            "reply"
        );
    }

    #[test]
    fn observe_tracks_router_and_worker_without_helper_and_clears_on_finish() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        let task = db
            .create_task("build", "ship", &json!([]), "core", &Value::Null, "todo")
            .unwrap();
        let assign = db
            .create_assignment(
                task["id"].as_str().unwrap(),
                "worker",
                &Value::Null,
                "implement",
            )
            .unwrap();
        db.bind_assignment(assign["id"].as_str().unwrap(), "worker-session", None, None)
            .unwrap();

        let store = OnceLock::new();
        assert!(store.set(db).is_ok());
        let app = App {
            path,
            rpc: Arc::new(Rpc::default()),
            host: json!({"host_id": "host"}),
            router: "router".into(),
            router_session: OnceLock::from(String::from("router-session")),
            workers: BTreeSet::from(["worker".to_string()]),
            helper: None,
            helper_granted: false,
            extension: "superagent".into(),
            owner: "owner".into(),
            ready: AtomicBool::new(true),
            store,
            mutation: Mutex::new(()),
            scheduler: OnceLock::new(),
            lease: OnceLock::new(),
            observations: Mutex::new(json!({
                "subscriptions": {"router": "sub-r", "worker": "sub-w"},
                "sessions": {}
            })),
        };

        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-r",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "kind": "session.state",
                    "data": {"status": "running", "active_turn_id": "t1"}
                }
            }),
        )
        .unwrap();
        let st = app.status().unwrap();
        assert_eq!(st["router_state"], "running");
        assert!(st["router_turn_started_at"].as_i64().is_some());
        assert_eq!(st["router_tool_count"], 0);

        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-r",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "t1",
                    "kind": "turn.state",
                    "data": {"phase": "model"}
                }
            }),
        )
        .unwrap();
        assert_eq!(
            app.status().unwrap()["router_live_activity"],
            "Model request"
        );

        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-r",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "t1",
                    "kind": "turn.state",
                    "data": {"phase": "tools"}
                }
            }),
        )
        .unwrap();
        assert_eq!(
            app.status().unwrap()["router_live_activity"],
            "Running tools"
        );

        for state in ["pending", "running"] {
            app.observe(
                "events.push",
                &json!({
                    "subscription_id": "sub-r",
                    "event": {
                        "host_id": "host",
                        "agent_id": "router",
                        "session_id": "router-session",
                        "turn_id": "t1",
                        "tool_call_id": "call-1",
                        "kind": "toolcall.state",
                        "data": {"name": "bash", "state": state}
                    }
                }),
            )
            .unwrap();
        }
        let st = app.status().unwrap();
        assert_eq!(st["router_live_activity"], "running bash");
        assert_eq!(st["router_tool_count"], 1);

        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-r",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "t1",
                    "tool_call_id": "call-1",
                    "kind": "toolcall.state",
                    "data": {"name": "bash", "state": "finished"}
                }
            }),
        )
        .unwrap();
        let st = app.status().unwrap();
        assert_eq!(st["router_live_activity"], "Running tools");
        assert_eq!(st["router_tool_count"], 1);

        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-r",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "t1",
                    "tool_call_id": "call-2",
                    "kind": "toolcall.state",
                    "data": {"name": "read", "state": "running"}
                }
            }),
        )
        .unwrap();
        let st = app.status().unwrap();
        assert_eq!(st["router_live_activity"], "running read");
        assert_eq!(st["router_tool_count"], 2);

        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-w",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker",
                    "session_id": "worker-session",
                    "turn_id": "wt1",
                    "kind": "turn.state",
                    "data": {"phase": "waiting_for_input"}
                }
            }),
        )
        .unwrap();
        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-w",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker",
                    "session_id": "worker-session",
                    "turn_id": "wt1",
                    "tool_call_id": "wc1",
                    "kind": "toolcall.state",
                    "data": {"name": "apply_patch", "state": "running"}
                }
            }),
        )
        .unwrap();
        let st = app.status().unwrap();
        assert_eq!(st["workers"][0]["live_activity"], "running apply_patch");
        assert!(st["workers"][0]["turn_started_at"].as_i64().is_some());
        assert_eq!(st["workers"][0]["tool_count"], 1);
        assert_eq!(st["workers"][0]["active_turn_id"], "wt1");
        assert_eq!(
            st["session_overlays"]["worker-session"]["active_turn_id"],
            "wt1"
        );

        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-r",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "t1",
                    "kind": "turn.finished",
                    "data": {"outcome": "completed"}
                }
            }),
        )
        .unwrap();
        app.observe(
            "events.push",
            &json!({
                "subscription_id": "sub-w",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker",
                    "session_id": "worker-session",
                    "turn_id": "wt1",
                    "kind": "turn.finished",
                    "data": {"outcome": "completed"}
                }
            }),
        )
        .unwrap();
        let st = app.status().unwrap();
        assert!(st["router_live_activity"].is_null());
        assert!(st["router_turn_started_at"].is_null());
        assert!(st["router_tool_count"].is_null());
        assert!(st["workers"][0]["live_activity"].is_null());
        assert!(st["workers"][0]["turn_started_at"].is_null());
        assert!(st["workers"][0]["tool_count"].is_null());
        assert!(st["workers"][0]["active_turn_id"].is_null());
        assert!(st["session_overlays"]["worker-session"]["active_turn_id"].is_null());
    }

    #[test]
    fn parse_agent_display_name_follows_priority_and_falls_back() {
        assert_eq!(
            parse_agent_display_name(
                &json!({"data":{"configuration":{"key":"sa-worker"}},"name":"Other"}),
                "raw-id"
            ),
            "sa-worker"
        );
        assert_eq!(
            parse_agent_display_name(
                &json!({"config":{"key":"cfg-key"},"name":"Other"}),
                "raw-id"
            ),
            "cfg-key"
        );
        assert_eq!(
            parse_agent_display_name(&json!({"name":"Named"}), "raw-id"),
            "Named"
        );
        assert_eq!(
            parse_agent_display_name(&json!({"key":"TopKey"}), "raw-id"),
            "TopKey"
        );
        assert_eq!(parse_agent_display_name(&json!({}), "raw-id"), "raw-id");
    }

    #[test]
    fn entries_parses_host_bash_apply_patch_and_automation_user() {
        let mut items = vec![];
        entries(
            &json!({
                "position": 0,
                "kind": "user",
                "text": "Superagent inbox wake",
                "source": {"kind": "automation", "automation_id": "superagent"}
            }),
            &mut items,
        );
        let multiline_cmd = "$ python3 -m pytest \\\n  tmp/demo-calc-1/test_calc.py";
        let patch_text = "*** Begin Patch\n*** Add File: tmp/demo-calc-1/calc.py\n+def add(a, b): return a + b\n*** Update File: tmp/demo-calc-1/test_calc.py\n@@\n+assert add(1, 2) == 3\n*** Update File: tmp/demo-calc-1/calc.py\n@@\n*** End Patch";
        entries(
            &json!({
                "position": 1,
                "kind": "assistant",
                "response": {
                    "model": "m",
                    "content": [
                        {
                            "type": "tool_call",
                            "data": {
                                "tool_call_id": "tc-bash",
                                "name": "bash",
                                "arguments": {"command": multiline_cmd}
                            }
                        },
                        {
                            "type": "tool_call",
                            "data": {
                                "tool_call_id": "tc-patch",
                                "name": "apply_patch",
                                "arguments": {"patch": patch_text}
                            }
                        },
                        {
                            "type": "tool_call",
                            "data": {
                                "tool_call_id": "tc-read",
                                "name": "read",
                                "arguments": {"path": "src/store.rs", "offset": 42, "limit": 20}
                            }
                        },
                        {
                            "type": "tool_call",
                            "data": {
                                "tool_call_id": "tc-agent",
                                "name": "agent",
                                "arguments": {"action": "send", "target": "helper-1", "text": "hi"}
                            }
                        }
                    ]
                }
            }),
            &mut items,
        );
        let host_bash_json = json!({
            "status": "exited",
            "pid": 123,
            "exit_code": 0,
            "stdout": {"output": {"encoding": "utf8", "data": "line 1\nline 2\n"}, "complete": true},
            "stderr": {"output": {"encoding": "utf8", "data": "warn 1\n"}, "complete": true}
        })
        .to_string();
        entries(
            &json!({
                "position": 2,
                "kind": "tool_result",
                "name": "bash",
                "tool_call_id": "tc-bash",
                "result": {
                    "outcome": "success",
                    "duration_ms": 250,
                    "output": {"content": host_bash_json}
                }
            }),
            &mut items,
        );
        let long_stdout = (0..220)
            .map(|i| format!("row-{i:03} abcdefghijklmnopqrstuvwxyz\n"))
            .collect::<String>();
        entries(
            &json!({
                "position": 3,
                "kind": "tool_result",
                "name": "bash",
                "tool_call_id": "tc-bash-long",
                "result": {
                    "outcome": "failed",
                    "error": {"message": "command failed"},
                    "output": {
                        "status": "exited",
                        "exit_code": 2,
                        "elapsed_ms": 910,
                        "stdout": {"output": {"data": long_stdout}},
                        "stderr": {"output": {"data": "err line\n"}}
                    }
                }
            }),
            &mut items,
        );
        entries(
            &json!({
                "position": 4,
                "kind": "tool_result",
                "name": "superagent_report",
                "tool_call_id": "tc-rep",
                "result": {
                    "outcome": "success",
                    "output": {"id": "r1", "kind": "completed", "summary": "All checks passed"}
                }
            }),
            &mut items,
        );

        assert_eq!(items[0]["kind"], "user");
        assert_eq!(items[0]["source"], "automation");
        assert_eq!(items[0]["automation_id"], "superagent");

        assert_eq!(items[2]["kind"], "tool_call");
        assert_eq!(
            items[2]["subject"],
            "python3 -m pytest \\ tmp/demo-calc-1/test_calc.py"
        );
        assert_eq!(items[2]["expanded_input"], multiline_cmd);

        assert_eq!(items[3]["kind"], "tool_call");
        assert_eq!(
            items[3]["subject"],
            "tmp/demo-calc-1/calc.py, tmp/demo-calc-1/test_calc.py"
        );
        assert_eq!(items[3]["expanded_input"], patch_text);

        assert_eq!(items[4]["subject"], "src/store.rs:42");
        assert_eq!(items[5]["subject"], "send helper-1");

        let bash_res = &items[6];
        assert_eq!(bash_res["stdout"], "line 1\nline 2\n");
        assert_eq!(bash_res["stderr"], "warn 1\n");
        assert_eq!(bash_res["exit_code"], 0);
        assert_eq!(bash_res["command_status"], "exited");
        assert_eq!(bash_res["output_lines"], 3);
        assert_eq!(bash_res["duration_ms"], 250);
        assert_eq!(bash_res["output_preview"], "line 1\nline 2\n");
        assert!(
            !bash_res["output_preview"]
                .as_str()
                .unwrap()
                .contains("\"stdout\"")
        );

        let long_res = &items[7];
        assert_eq!(long_res["exit_code"], 2);
        assert_eq!(long_res["command_status"], "exited");
        assert_eq!(long_res["error"], "command failed");
        assert_eq!(long_res["duration_ms"], 910);
        assert_eq!(long_res["output_lines"], 221);
        assert!(long_res["stdout"].as_str().unwrap().ends_with('…'));
        assert_eq!(long_res["stderr"], "err line\n");

        let report_res = &items[8];
        assert_eq!(report_res["output_preview"], "All checks passed");
        assert_eq!(report_res["stdout"], "All checks passed");
        assert_eq!(report_res["output_lines"], 1);
    }

    #[test]
    fn router_config_drift_handles_auto_case_default_and_mismatch() {
        assert!(
            router_config_drift(&Value::Null, &json!({"model": "gpt-5.4"}), &Value::Null).is_null()
        );
        assert!(
            router_config_drift(
                &json!({"model": "gpt-5.4", "reasoning": "auto"}),
                &json!({"model": "GPT-5.4", "reasoning": null}),
                &Value::Null
            )
            .is_null()
        );
        assert!(
            router_config_drift(
                &json!({"model": "default", "reasoning": "HIGH"}),
                &json!({"model": "gpt-5.4", "reasoning": "high"}),
                &Value::Null
            )
            .is_null()
        );
        let drift_model = router_config_drift(
            &json!({"model": "gpt-5.4", "reasoning": "high"}),
            &json!({"model": "gpt-4.1", "reasoning": "high"}),
            &Value::Null,
        );
        assert_eq!(drift_model["configured_model"], "gpt-5.4");
        assert_eq!(drift_model["session_model"], "gpt-4.1");

        let drift_reason = router_config_drift(
            &json!({"model": "gpt-5.4", "reasoning": "high"}),
            &json!({"model": "gpt-5.4", "reasoning": "low"}),
            &Value::Null,
        );
        assert_eq!(drift_reason["configured_reasoning"], "high");
        assert_eq!(drift_reason["session_reasoning"], "low");

        let mut items = vec![];
        entries(
            &json!({"position": 1, "turn_id": "turn-42", "kind": "user", "text": "hello", "source": {"kind": "user"}}),
            &mut items,
        );
        entries(
            &json!({"position": 2, "turn_id": "turn-42", "kind": "assistant", "response": {"model": "m", "content": [{"type": "text", "data": "ok"}, {"type": "tool_call", "data": {"tool_call_id": "tc1", "name": "read", "arguments": {"path": "a.rs"}}}]}}),
            &mut items,
        );
        entries(
            &json!({"position": 3, "turn_id": "turn-42", "kind": "tool_result", "name": "read", "tool_call_id": "tc1", "result": {"outcome": "success", "output": {"content": "ok"}}}),
            &mut items,
        );
        assert_eq!(items.len(), 4);
        assert!(items.iter().all(|it| it["turn_id"] == "turn-42"));
    }

    #[test]
    fn h4_post_accept_ledger_failure_never_marks_direct_worker_or_helper_failed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        db.bind_router("router-session").unwrap();

        // Seed an ended worker assignment & a helper session
        let task = db
            .create_task("W", "goal", &json!([]), "core", &Value::Null, "todo")
            .unwrap();
        let aid = db
            .create_assignment(task["id"].as_str().unwrap(), "worker", &Value::Null, "p")
            .unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned();
        db.bind_assignment(&aid, "w-sess-h4p", None, None).unwrap();
        db.transition_assignment(&aid, "ended", &Value::Null)
            .unwrap();
        db.with_db(|c| {
            c.execute(
                "INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,created_at,host_incarnation)
                 VALUES('h-sess-h4p','helper','tm-0','u-0','scout','returned',1,'inc-1')",
                [],
            )
            .map_err(|e| e.to_string())
        })
        .unwrap();

        // Case 1 (Worker direct): first post-accept update fails with transient lock, retry succeeds -> "direct"
        db.register_direct_message(
            "dm-w-retry",
            "worker",
            &aid,
            Some("w-sess-h4p"),
            "hi",
            Some("rq-w1"),
        )
        .unwrap();
        let mut attempts = 0usize;
        let ok = handle_post_accept_with(
            |state, err| {
                attempts += 1;
                db.update_direct_message("dm-w-retry", state, err)
            },
            "direct",
            "database is locked".into(),
        )
        .unwrap();
        assert_eq!(attempts, 1);
        assert_eq!(ok["state"], "direct");

        // Case 2 (Worker direct): retry ALSO fails due to lock, then DB recovers for fallback -> "unknown", NEVER "failed"!
        db.register_direct_message(
            "dm-w-unk",
            "worker",
            &aid,
            Some("w-sess-h4p"),
            "hi2",
            Some("rq-w2"),
        )
        .unwrap();
        let mut step = 0usize;
        let err = handle_post_accept_with(
            |state, err_msg| {
                step += 1;
                if step == 1 {
                    Err("database is locked".into())
                } else {
                    db.update_direct_message("dm-w-unk", state, err_msg)
                }
            },
            "direct",
            "database is locked".into(),
        )
        .unwrap_err();
        assert!(err.contains("post-acceptance"));
        let row_w = db
            .all(
                "SELECT state, error FROM agent_direct_messages WHERE id='dm-w-unk'",
                [],
            )
            .unwrap();
        assert_eq!(row_w[0]["state"], "unknown");
        assert_ne!(row_w[0]["state"], "failed");

        // Case 3 (Helper direct): retry fails, fallback marks "unknown" (and chat_helpers becomes "unknown"), NEVER "failed"!
        db.register_direct_message(
            "dm-h-unk",
            "helper",
            "h-sess-h4p",
            Some("h-sess-h4p"),
            "q",
            Some("rq-h1"),
        )
        .unwrap();
        let mut hstep = 0usize;
        let herr = handle_post_accept_with(
            |state, err_msg| {
                hstep += 1;
                if hstep == 1 {
                    Err("database is locked".into())
                } else {
                    db.update_direct_message("dm-h-unk", state, err_msg)
                }
            },
            "direct",
            "database is locked".into(),
        )
        .unwrap_err();
        assert!(herr.contains("post-acceptance"));
        let row_h = db
            .all(
                "SELECT state FROM agent_direct_messages WHERE id='dm-h-unk'",
                [],
            )
            .unwrap();
        assert_eq!(row_h[0]["state"], "unknown");
        assert_eq!(db.get_helper("h-sess-h4p").unwrap()["state"], "unknown");

        // Case 4 (Helper direct): DB stays completely unreachable -> row stays "dispatching", NEVER "failed"!
        db.register_direct_message(
            "dm-h-lock",
            "helper",
            "h-sess-h4p",
            Some("h-sess-h4p"),
            "q2",
            Some("rq-h2"),
        )
        .unwrap();
        let lerr = handle_post_accept_with(
            |_, _| Err("database is locked".into()),
            "direct",
            "database is locked".into(),
        )
        .unwrap_err();
        assert!(lerr.contains("do not replay"));
        let row_l = db
            .all(
                "SELECT state FROM agent_direct_messages WHERE id='dm-h-lock'",
                [],
            )
            .unwrap();
        assert_eq!(row_l[0]["state"], "dispatching");
        assert_ne!(row_l[0]["state"], "failed");
    }

    #[test]
    fn h4_via_router_uuid_collision_fails_cleanly_without_faking_via_router() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        db.bind_router("router-session").unwrap();

        let u1 = "9d000000000000000000000000000001";
        let uuid_x = "9d0000000000000000000000000000ff";
        db.submit(u1, "Initial helper question").unwrap();
        let ctx = |c: &str| {
            json!({
                "host_id": "host",
                "host_incarnation": "inc-1",
                "agent_id": "router",
                "session_id": "router-session",
                "turn_id": "t1",
                "call_id": c
            })
        };
        db.claim(&ctx("c1"), 4).unwrap();
        let src1 = db.source(&ctx("l1"), u1).unwrap();
        db.link_helper("h-vr-collide", "helper", "tm-vr-1", "scout", &src1)
            .unwrap();
        db.reply_and_finish(&ctx("r1"), u1, "Dispatched", "answer", None, None, None)
            .unwrap();

        // Submit an unrelated public chat message with UUID X
        db.submit(uuid_x, "Unrelated").unwrap();

        let store = OnceLock::new();
        assert!(store.set(db.clone()).is_ok());
        let app = App {
            path,
            rpc: Arc::new(Rpc::default()),
            host: json!({"host_id": "host", "host_incarnation": "inc-1"}),
            router: "router".into(),
            router_session: OnceLock::from(String::from("router-session")),
            workers: BTreeSet::new(),
            helper: Some("helper".into()),
            helper_granted: false,
            extension: "superagent".into(),
            owner: "owner".into(),
            ready: AtomicBool::new(true),
            store,
            mutation: Mutex::new(()),
            scheduler: OnceLock::new(),
            lease: OnceLock::new(),
            observations: Mutex::new(json!({"subscriptions": {}, "sessions": {}})),
        };

        // Reusing UUID X with different text for a via_router Helper follow-up MUST fail!
        let err = app
            .send_agent("helper", "h-vr-collide", uuid_x, "follow-up")
            .unwrap_err();
        assert!(
            err.contains("already used"),
            "expected UUID collision error, got: {err}"
        );
        let dm = db
            .all(
                "SELECT state, error FROM agent_direct_messages WHERE id=?",
                [uuid_x],
            )
            .unwrap();
        assert_eq!(dm.len(), 1);
        assert_eq!(dm[0]["state"], "failed");
        assert_ne!(dm[0]["state"], "via_router");

        // Original chat_messages(X) is completely untouched and no follow-up was queued for Router
        let orig = db.chat_get(uuid_x).unwrap();
        assert_eq!(orig["text"], "Unrelated");
        assert!(orig["reply_to"].is_null());
        let followups = db
            .all(
                "SELECT id FROM chat_messages WHERE text LIKE '%follow-up%'",
                [],
            )
            .unwrap();
        assert!(followups.is_empty());
    }
}
