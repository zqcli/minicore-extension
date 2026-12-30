//! IPC projections and Automation control. No ledger transaction spans a Host RPC.
use super::scheduler::{now, uncertain};
use super::*;
use crate::{ipc::ChatIpcBackend, recall::Recall, store};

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
    let raw = match name {
        "bash" => args["command"].as_str(),
        "apply_patch" => args["patch"].as_str(),
        _ => None,
    };
    if let Some(s) = raw.filter(|s| !s.is_empty()) {
        return Some(clipped(s, 4000));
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
            "source_detail": item["source"],
            "automation_id": item["source"]["automation_id"],
            "in_reply_to": item["in_reply_to"],
            "delegations": item["delegations"],
            "message_id": item["message_id"],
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
// The IPC client only echoes next_cursor. The Host cursor itself does not carry
// our per-Turn boundary, so keep the two together for the life of the page chain.
#[derive(serde::Deserialize, serde::Serialize)]
struct InspectorCursor {
    kind: String,
    session_id: String,
    run_id: Option<String>,
    anchor_turn_id: Option<String>,
    cursor: String,
}

fn history_request(cursor: Option<&str>, anchor: Option<&str>, limit: usize) -> Value {
    let direction = if anchor.is_some() {
        "forward"
    } else {
        "backward"
    };
    let mut req = json!({"direction":direction,"limit":limit});
    if let Some(c) = cursor {
        req["cursor"] = c.into();
    } else if let Some(tid) = anchor {
        req["anchor_turn_id"] = tid.into();
    }
    req
}

// Host anchors set a starting position, not the end of a Turn. Bound content,
// usage and pagination by the same frozen identity on every page.
fn project_history(
    row: &mut Value,
    page: &Value,
    anchor: Option<&str>,
    first: bool,
) -> Result<(), String> {
    let mut items = Vec::new();
    let mut usage = Usage::default();
    let mut next = page["next_cursor"].clone();
    for item in page["items"].as_array().ok_or("invalid history page")? {
        if let Some(tid) = anchor {
            let Some(actual) = item["turn_id"].as_str() else {
                continue;
            };
            if actual != tid {
                next = Value::Null;
                break;
            }
            if item["kind"] == "turn_finished" {
                row["turn_settled"] = true.into();
                next = Value::Null;
                break;
            }
        }
        entries(item, &mut items);
        usage.add(item);
    }
    row["items"] = Value::Array(items);
    row["usage_summary"] = usage.summary(first && next.is_null());
    row["next_cursor"] = next;
    Ok(())
}

fn router_config_drift(configured: &Value, ctx: &Value, session_cfg: &Value) -> Value {
    let cfg_model = str_field(configured, "model");
    let cfg_reasoning = str_field(configured, "reasoning");
    let sess_model = str_field(ctx, "model").or_else(|| str_field(session_cfg, "model"));
    let sess_reasoning =
        str_field(ctx, "reasoning").or_else(|| str_field(session_cfg, "reasoning"));
    let model_drift = match (cfg_model, sess_model) {
        (Some(cm), Some(sm)) if !cm.eq_ignore_ascii_case("default") => !cm.eq_ignore_ascii_case(sm),
        _ => false,
    };
    let reasoning_drift =
        matches!((cfg_reasoning, sess_reasoning), (Some(c), Some(s)) if !c.eq_ignore_ascii_case(s));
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

fn worker_drift(sid: &str, agent: &str, configured: &Value, actual: &Value) -> Option<Value> {
    let names = |tools: &Value| {
        tools.as_array().map(|tools| {
            tools
                .iter()
                .filter_map(|t| t.as_str().or_else(|| t["name"].as_str()))
                .map(str::to_owned)
                .collect::<BTreeSet<_>>()
        })
    };
    let (missing, extra) = match (names(&configured["tools"]), names(&actual["tools"])) {
        (Some(expected), Some(have)) => (
            expected.difference(&have).cloned().collect::<Vec<_>>(),
            have.difference(&expected).cloned().collect::<Vec<_>>(),
        ),
        _ => (vec![], vec![]),
    };
    let mut drift = router_config_drift(configured, &Value::Null, actual);
    if drift.is_null() && missing.is_empty() && extra.is_empty() {
        return None;
    }
    drift["session_id"] = sid.into();
    drift["agent_id"] = agent.into();
    drift["missing_tools"] = json!(missing);
    drift["extra_tools"] = json!(extra);
    Some(drift)
}

impl App {
    pub(super) fn snapshot(&self, method: &str, sid: &str, agent: &str) -> Result<Value, String> {
        self.snapshot_cancellable(method, sid, agent, &BACKGROUND)
    }

    pub(super) fn snapshot_cancellable(
        &self,
        method: &str,
        sid: &str,
        agent: &str,
        cancel: &AtomicBool,
    ) -> Result<Value, String> {
        let mut r =
            self.rpc
                .call_cancellable(method, json!({"target":{"session_id":sid}}), cancel)?;
        if r["host_id"] != self.host_id
            || r.get("host_incarnation")
                .is_some_and(|v| v != &self.host_incarnation)
            || r["session_id"] != sid
            || r["agent_id"] != agent
            || !r["data"].is_object()
        {
            return Err(format!("{method} identity or data mismatch"));
        }
        Ok(r["data"].take())
    }

    pub(super) fn refresh_agent_profiles(&self) {
        // Host 0.28 Automation permits agent.get for granted Agents only, not
        // agent.list. Read display names and drift baselines together.
        let mut configs = json!({});
        let mut errors = json!({});
        for agent in std::iter::once(&self.router)
            .chain(&self.workers)
            .chain(&self.helper)
        {
            let result = self.rpc.call("agent.get", json!({"target":{"host_id":self.host_id,"agent_id":agent}}))
                .and_then(|r| {
                    if r["host_id"] != self.host_id || r["id"] != *agent {
                        return Err("agent.get identity mismatch".into());
                    }
                    self.db().upsert_agent_profile(agent, need(&r,"name")?)?;
                    let cfg = &r["config"]["session_defaults"];
                    if !cfg.is_object() {
                        return Err("agent.get missing session defaults".into());
                    }
                    configs[agent] = json!({"model":cfg["model"],"reasoning":cfg["reasoning"],"tools":cfg["tools"],"workspace":cfg["workspace"]});
                    Ok(())
                });
            if let Err(e) = result {
                errors[agent] = e.into();
            }
        }
        let mut obs = self.observations.lock().unwrap();
        obs["configured"] = configs;
        obs["agent_profile_errors"] = errors;
    }

    fn helper_run(&self, sid: &str) -> Result<Value, String> {
        let run = self.db().find_helper_run_by_session(sid)?;
        if run.is_null() {
            return Err(
                "Unknown Helper session; start a Helper task through the Router first".into(),
            );
        }
        if !self.helper_granted
            || run["host_id"] != self.host_id
            || run["host_incarnation"] != self.host_incarnation
            || run["target_agent_id"].as_str() != self.helper.as_deref()
        {
            return Err("Helper does not belong to the current Host or profile".into());
        }
        Ok(run)
    }

    fn session_agent(
        &self,
        kind: &str,
        sid: &str,
        run: &Value,
    ) -> Result<(String, Option<u64>), String> {
        if !run.is_null()
            && (run["kind"] != kind
                || run["target_session_id"] != sid
                || run["host_id"] != self.host_id)
        {
            return Err("run does not belong to this Host, session and kind".into());
        }
        let mut revision = None;
        let agent = match kind {
            "router" if self.router_session().as_deref() == Some(sid) => self.router.clone(),
            "worker" => {
                let w = self.db().get_worker_session_by_host_session(sid)?;
                revision = w["binding_revision"].as_u64();
                let profile = if w.is_null() && !run.is_null() {
                    need(run, "target_agent_id")?
                } else if w["host_id"] == self.host_id {
                    need(&w, "worker_profile")?
                } else {
                    return Err("unknown Worker session".into());
                };
                self.workers
                    .get(profile)
                    .ok_or("Worker no longer configured")?
                    .clone()
            }
            "helper" => need(&self.helper_run(sid)?, "target_agent_id")?.to_owned(),
            _ => return Err("unknown session or session kind".into()),
        };
        if !run.is_null() && run["target_agent_id"] != agent {
            return Err("run target Agent mismatch".into());
        }
        Ok((agent, revision))
    }

    fn worker_target(&self, target: &str) -> Result<(Value, Value), String> {
        let db = self.db();
        let mut worker = db.find_worker_session(target)?;
        let by_assignment = worker.is_null();
        if by_assignment {
            let a = db.get_assignment(target)?;
            worker = db.get_worker_session(need(&a, "worker_session_id")?)?;
        }
        if worker["host_id"] != self.host_id
            || worker["lifecycle"] != "ready"
            || !self.workers.contains(need(&worker, "worker_profile")?)
        {
            return Err("Worker is not ready on this Host".into());
        }
        let active = db.active_assignment_for_host_session(need(&worker, "session_id")?)?;
        if (by_assignment && active["id"] != target)
            || (!active.is_null()
                && (active["worker_session_id"] != worker["id"]
                    || !store::rotation_eligible(
                        need(&active, "status")?,
                        need(&active, "task_status")?,
                    )))
        {
            return Err("Worker assignment changed or retiring".into());
        }
        Ok((worker, active))
    }

    fn check_idle(&self, sid: &str, agent: &str, info: &Value) -> Result<(), String> {
        let state = self.snapshot("session.state", sid, agent)?;
        let owned = &state["owned_work"];
        let queued = [
            "next_step",
            "next_turn",
            "agent_next_step",
            "agent_next_turn",
            "pending_interactions",
        ]
        .into_iter()
        .any(|k| !state[k].as_array().is_some_and(Vec::is_empty));
        if queued
            || state["status"] != "idle"
            || state["lifecycle"] != "open"
            || state["mode"] != "persistent"
            || !state["active_turn_id"].is_null()
            || !state["pending_reconcile_operation_id"].is_null()
            || !owned["compaction"].is_null()
            || !owned["tools"].as_array().is_some_and(Vec::is_empty)
            || ["model", "preparing", "tool_cleanup", "result_handoff"]
                .into_iter()
                .any(|k| owned[k] != false)
            || !info["binding_revision"].is_u64()
            || state["binding_revision"] != info["binding_revision"]
        {
            return Err("session busy, incomplete state or binding changed; cannot rotate".into());
        }
        let (run_sid, intent_sid) = if agent == self.router {
            ("router_session_id", "router_session_id")
        } else {
            ("target_session_id", "expected_session_id")
        };
        if self
            .db()
            .list_unsettled_runs(&self.host_id, None)?
            .iter()
            .any(|r| r[run_sid] == sid)
            || self
                .db()
                .list_unresolved_intents(&self.host_id, None)?
                .iter()
                .any(|i| i[intent_sid] == sid)
        {
            return Err("session has unsettled delegations".into());
        }
        Ok(())
    }

    fn control_receipt(
        &self,
        method: &str,
        sid: &str,
        agent: &str,
        mut params: Value,
    ) -> Result<Value, String> {
        let op = new_host_id()?;
        params["operation_id"] = json!(op);
        params["target"] = json!({"session_id":sid});
        let receipt = self.rpc.call(method, params)?;
        if receipt["host_id"] != self.host_id
            || receipt["host_incarnation"] != self.host_incarnation
            || receipt["operation_id"] != op
            || receipt["session_id"] != sid
            || receipt["agent_id"] != agent
        {
            return Err(format!("{method}: invalid receipt identity"));
        }
        Ok(receipt)
    }

    fn cancel_turn(
        &self,
        sid: &str,
        agent: &str,
        tid: &str,
        binding_revision: u64,
    ) -> Result<Value, String> {
        let receipt = self.control_receipt(
            "turn.cancel",
            sid,
            agent,
            json!({
                "turn_id":tid,"binding":{"mode":"revision","binding_revision":binding_revision},"keep_inbox":true
            }),
        )?;
        let result = &receipt["result"];
        if receipt["turn_id"] != tid
            || !result["cancel_claimed"].is_boolean()
            || !matches!(
                result["turn_state"].as_str(),
                Some("cancelling" | "finalizing" | "finished")
            )
        {
            return Err("turn.cancel: invalid receipt".into());
        }
        self.wake();
        Ok(
            json!({"session_id":sid,"turn_id":tid,"cancel_claimed":result["cancel_claimed"],
            "turn_state":result["turn_state"],"host_cancel":if result["cancel_claimed"] == true {"claimed"} else {"not_claimed"}}),
        )
    }

    // Never re-resolve the active Turn of a reused Worker after local commit.
    fn cancel_frozen(&self, target: &Value) -> Result<Value, String> {
        let Some(tid) = str_field(target, "execution_turn_id") else {
            return Ok(json!({"host_cancel":"pending_queued_no_turn"}));
        };
        let agent = need(target, "worker_profile")?;
        if target["host_id"] != self.host_id
            || target["host_incarnation"] != self.host_incarnation
            || !self.workers.contains(agent)
        {
            return Err(
                "frozen Worker target belongs to another Host incarnation or profile".into(),
            );
        }
        let rev = target["binding_revision"]
            .as_u64()
            .ok_or("invalid Worker binding_revision")?;
        self.cancel_turn(need(target, "host_session_id")?, agent, tid, rev)
    }

    fn cancel_task(
        &self,
        id: &str,
        revision: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        let mut result = {
            let _guard = self.mutation.lock().unwrap();
            self.db().cancel_task_ui(id, revision, reason)?
        };
        let mut states = BTreeSet::new();
        for target in result["cancel_targets"]
            .as_array_mut()
            .ok_or("invalid frozen cancel targets")?
        {
            let outcome = self.cancel_frozen(target).unwrap_or_else(|e| json!({
                "host_cancel":if !e.contains("rejected") && uncertain(&e) {"unknown"} else {"failed"},"error":e
            }));
            states.insert(need(&outcome, "host_cancel")?.to_owned());
            target
                .as_object_mut()
                .unwrap()
                .extend(outcome.as_object().unwrap().clone());
        }
        result["cancelled_locally"] = true.into();
        result["host_cancel"] = match states.len() {
            0 => "not_required".into(),
            1 => states.pop_first().unwrap().into(),
            _ => "mixed".into(),
        };
        self.wake();
        Ok(result)
    }
}

fn direct_outcome(mut row: Value) -> Result<Value, String> {
    let request = need(&row, "host_request_id")?;
    match row["state"].as_str() {
        Some("accepted" | "bound" | "answered") => {
            row["delivery"] = "accepted".into();
            row["message_id"] = row["id"].clone();
            Ok(row)
        }
        Some("failed") => Err(row["error"]
            .as_str()
            .unwrap_or("message.send failed")
            .to_owned()),
        _ => Err(format!(
            "Direct unconfirmed; host_request_id={request}; check Host before retrying"
        )),
    }
}

impl ChatIpcBackend for App {
    fn rotate_session(
        &self,
        kind: &str,
        target: &str,
        expected: Option<&str>,
    ) -> Result<Value, String> {
        if !self.ready() {
            return Err("extension not ready".into());
        }
        let db = self.db();
        if kind == "router" {
            let old = self.router_session().ok_or("Router not configured")?;
            if (!target.is_empty() && target != old) || expected.is_some_and(|sid| sid != old) {
                return Err("Router session changed".into());
            }
            let status = db.status()?;
            if status["pending"] != 0 || status["claimed"] != 0 {
                return Err("Router has pending or claimed inbox messages".into());
            }
            let info = self.router_info(&old, &BACKGROUND)?;
            self.check_idle(&old, &self.router, &info)?;
            let sid = self.create_session(&self.router, "persistent", &new_host_id()?)?;
            if sid == old {
                return Err("session.create returned the old Router".into());
            }
            self.router_info(&sid, &BACKGROUND)
                .and_then(|_| {
                    let _guard = self.mutation.lock().unwrap();
                    db.compare_and_set_router_session(&old, &sid)?;
                    self.set_router_session(sid.clone());
                    Ok(())
                })
                .map_err(|e| format!("Router {sid} created but not bound: {e}"))?;
            self.request_resync();
            return Ok(json!({"rotated":true,"old_session_id":old,"session_id":sid}));
        }
        if kind != "worker" {
            return Err("rotation requires worker or router".into());
        }
        let (worker, assignment) = self.worker_target(target)?;
        let sid = need(&worker, "session_id")?;
        if expected.is_some_and(|s| s != sid) {
            return Err("Worker session changed".into());
        }
        let agent = need(&worker, "worker_profile")?;
        let direct_watermark = db.direct_watermark_for_session(sid)?;
        let info = self.info(sid, agent, "persistent", &BACKGROUND)?;
        if info["binding_revision"] != worker["binding_revision"]
            || info["origin"]["kind"] != "automation"
            || info["origin"]["automation_id"] != self.extension
        {
            return Err("Worker ownership or binding changed".into());
        }
        self.check_idle(sid, agent, &info)?;
        let revision = info["binding_revision"]
            .as_i64()
            .ok_or("invalid Worker binding revision")?;
        {
            let _guard = self.mutation.lock().unwrap();
            let (current, active) = self.worker_target(target)?;
            if current["id"] != worker["id"] || active["id"] != assignment["id"] {
                return Err("Worker assignment changed during rotation".into());
            }
            db.retire_worker_session_checked(
                need(&worker, "id")?,
                sid,
                revision,
                direct_watermark,
            )?;
        }
        // The ledger transition is final even if closing the retired shell fails.
        let mut result = json!({"rotated":true,"old_session_id":sid,"assignment_id":assignment["id"],
            "note":"Worker retired; the next assignment creates a new persistent session"});
        match self.control_receipt(
            "session.close",
            sid,
            agent,
            json!({
                "binding":{"mode":"revision","binding_revision":info["binding_revision"]}
            }),
        ) {
            Ok(r)
                if matches!(
                    r["result"]["lifecycle"].as_str(),
                    Some("closing" | "closed")
                ) =>
            {
                result["host_close"] = r["result"]["lifecycle"].clone()
            }
            Ok(_) => result["close_error"] = "invalid session.close receipt".into(),
            Err(e) => result["close_error"] = e.into(),
        }
        self.request_resync();
        Ok(result)
    }

    fn send_agent(
        &self,
        kind: &str,
        target: &str,
        message_id: &str,
        body: &str,
        thread: Option<&str>,
        expected: Option<&str>,
    ) -> Result<Value, String> {
        if !self.ready() {
            return Err("extension not ready".into());
        }
        let mid = store::uuid(message_id).map_err(store::err)?;
        store::text(body, "text", 32768).map_err(store::err)?;
        let db = self.db();
        let (binding, source, mode) = match kind {
            "worker" => {
                let (worker, active) = self.worker_target(target)?;
                if expected.is_some_and(|aid| active["id"] != aid) {
                    return Err("Worker assignment changed; reload before sending".into());
                }
                (worker, active, "persistent")
            }
            "helper" if expected.is_none() => (Value::Null, self.helper_run(target)?, "memory"),
            _ => return Err("invalid Direct target or assignment".into()),
        };
        let (sid, agent, aid) = if kind == "worker" {
            (
                need(&binding, "session_id")?,
                need(&binding, "worker_profile")?,
                source["id"].as_str(),
            )
        } else {
            (target, need(&source, "target_agent_id")?, None)
        };
        let info = match self.info(sid, agent, mode, &BACKGROUND) {
            Err(e) if kind == "helper" && session_missing_error(&e) => {
                return Err(format!(
                    "Helper unavailable; start another task through the Router: {e}"
                ));
            }
            result => result?,
        };
        if !info["binding_revision"].is_u64()
            || (kind == "worker" && binding["binding_revision"] != info["binding_revision"])
        {
            return Err("Direct session binding changed".into());
        }
        let request = new_host_id()?;
        // A Host MessageId is not a deduplication key. Only the process that
        // durably reserved this UUID may dispatch, even after an unknown outcome.
        let mut reservation = db.reserve_direct_message(
            &mid,
            kind,
            target,
            sid,
            thread,
            source["source_user_message_id"].as_str(),
            aid,
            "follow_up",
            body,
            &request,
        )?;
        if reservation["existing"] == true {
            return direct_outcome(store::dupe(reservation["row"].take()));
        }
        let sent = self.send(&info, &request, body, &json!({"mode":"follow_up"}));
        let state = match &sent {
            Ok(_) => "accepted",
            Err(e) if e.starts_with("message.send rejected") => "failed",
            Err(_) => "unknown",
        };
        let row = db
            .finalize_direct_message(&mid, state, sent.as_ref().err().map(String::as_str))
            .map_err(|e| format!(
                "Direct unconfirmed; host_request_id={request}; Host {state}, ledger failed; no replay: {e}"
            ))?;
        direct_outcome(row)
    }

    fn status_extra(&self) -> Value {
        let router = self.router_session();
        let profiles = self.db().agent_profiles();
        let o = self.observations.lock().unwrap();
        let sessions = &o["sessions"];
        let r = &sessions[router.as_deref().unwrap_or_default()];
        let configured = &o["configured"];
        let drifts: Vec<_> = sessions
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(sid, s)| {
                let agent = self.workers.get(s["agent_id"].as_str()?)?;
                worker_drift(sid, agent, &configured[agent], &s["session_config"])
            })
            .collect();
        json!({
            "host_id":self.host_id,"host_incarnation":self.host_incarnation,"sessions":sessions,
            "router_session":router,"router_agent":self.router,"worker_agents":self.workers,"helper_agent":self.helper,
            "helper_automation":self.helper_granted,"router_info":r["session_config"],"router_context":r["context"],
            "message_events_granted":self.message_events_granted,"subscription_error":o["subscription_error"],
            "agent_profiles":profiles.as_ref().ok(),"status_error":profiles.as_ref().err(),
            "agent_profile_errors":o["agent_profile_errors"],"worker_config_drifts":drifts,
            "router_config_drift":router_config_drift(&configured[&self.router],&r["context"],&r["session_config"]),
            "scheduler_alive":self.ready(),"scheduler_ready":self.ready() && router.is_some() && o["scheduler_error"].is_null(),
            "scheduler_error":o["scheduler_error"],"wake_error":o["wake_error"],"observed_at":now()
        })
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
        anchor_turn_id: Option<&str>,
        run_id: Option<&str>,
        limit: usize,
    ) -> Result<Value, String> {
        if !(1..=60).contains(&limit)
            || sid.trim().is_empty()
            || [cursor, anchor_turn_id, run_id]
                .into_iter()
                .flatten()
                .any(|s| s.trim().is_empty())
        {
            return Err("invalid session inspection arguments".into());
        }
        let continuation = cursor
            .map(serde_json::from_str::<InspectorCursor>)
            .transpose()
            .map_err(|_| "invalid inspector cursor")?;
        let (cursor, anchor_turn_id, run_id) = if let Some(c) = &continuation {
            if c.kind != kind
                || c.session_id != sid
                || c.cursor.is_empty()
                || (anchor_turn_id.is_some() && anchor_turn_id != c.anchor_turn_id.as_deref())
                || (run_id.is_some() && run_id != c.run_id.as_deref())
            {
                return Err("inspector cursor target changed".into());
            }
            (
                Some(c.cursor.as_str()),
                c.anchor_turn_id.as_deref(),
                c.run_id.as_deref(),
            )
        } else {
            (None, anchor_turn_id, run_id)
        };
        let run = run_id
            .map(|id| self.db().get_run(id))
            .transpose()?
            .unwrap_or_default();
        let agent = self.session_agent(kind, sid, &run)?.0;
        let anchor = if run_id.is_some() {
            str_field(&run, "execution_turn_id")
        } else {
            anchor_turn_id
        };
        if anchor_turn_id.is_some() && anchor_turn_id != anchor {
            return Err("anchor_turn_id does not match run".into());
        }
        let mut row = json!({"kind":kind,"session_id":sid,"agent_id":agent,"run":run,
            "turn_id":anchor,"anchor_turn_id":anchor,"items":[],"next_cursor":null,"observed_at":now()});
        if run_id.is_some() && anchor.is_none() {
            return Ok(row);
        }
        let request = history_request(cursor, anchor, limit);
        let page = self.history_page(sid, &agent, request, &BACKGROUND)?;
        project_history(&mut row, &page, anchor, cursor.is_none())?;
        if !row["next_cursor"].is_null() {
            let next = InspectorCursor {
                kind: kind.into(),
                session_id: sid.into(),
                run_id: run_id.map(str::to_owned),
                anchor_turn_id: anchor.map(str::to_owned),
                cursor: need(&row, "next_cursor")?.into(),
            };
            row["next_cursor"] = serde_json::to_string(&next).map_err(store::err)?.into();
        }
        // Current context and activity may belong to a later assignment.
        if anchor.is_none() {
            match self.snapshot("session.context", sid, &agent) {
                Ok(v) => row["context"] = context(&v),
                Err(e) => row["context_error"] = e.into(),
            }
            let obs = self.observations.lock().unwrap();
            let snap = &obs["sessions"][sid];
            for k in [
                "host_status",
                "active_turn_id",
                "live_activity",
                "last_outcome",
                "turn_started_at",
            ] {
                row[k] = snap[k].clone();
            }
        }
        Ok(row)
    }

    fn cancel_target(
        &self,
        kind: &str,
        target: &str,
        expected_revision: Option<i64>,
        run_id: Option<&str>,
        expected_turn_id: Option<&str>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        if !self.ready() {
            return Err("extension not ready".into());
        }
        if kind == "task" {
            if run_id.is_some() || expected_turn_id.is_some() {
                return Err(
                    "task cancellation accepts expected_revision, not run_id or expected_turn_id"
                        .into(),
                );
            }
            return self.cancel_task(target, expected_revision, reason);
        }
        if kind == "router" {
            let sid = self.router_session().ok_or("Router not configured")?;
            if run_id.is_some() || (!target.is_empty() && target != sid) {
                return Err("Router target changed".into());
            }
            let state = self.snapshot("session.state", &sid, &self.router)?;
            let rev = state["binding_revision"]
                .as_u64()
                .ok_or("invalid Router binding_revision")?;
            let tid = match expected_turn_id {
                Some(tid) => tid,
                None => need(&state, "active_turn_id")?,
            };
            return self.cancel_turn(&sid, &self.router, tid, rev);
        }
        let run_id = if kind == "run" {
            if run_id.is_some_and(|id| id != target) {
                return Err("run_id mismatch".into());
            }
            Some(target)
        } else {
            run_id
        };
        let run;
        let (kind, sid, tid) = if let Some(id) = run_id {
            run = self.db().get_run(id)?;
            let sid = need(&run, "target_session_id")?;
            let tid = need(&run, "execution_turn_id")?;
            if (kind != "run" && (kind != run["kind"] || target != sid))
                || run["host_incarnation"] != self.host_incarnation
                || expected_turn_id.is_some_and(|expected| expected != tid)
            {
                return Err("run, session or expected Turn changed".into());
            }
            (need(&run, "kind")?, sid, tid)
        } else {
            run = Value::Null;
            let tid = expected_turn_id.ok_or("run_id or expected_turn_id required")?;
            (kind, target, tid)
        };
        let (agent, revision) = self.session_agent(kind, sid, &run)?;
        let rev = if kind == "helper" {
            self.info(sid, &agent, "memory", &BACKGROUND)?["binding_revision"]
                .as_u64()
                .ok_or("invalid Helper binding_revision")?
        } else {
            revision.ok_or("invalid Worker binding_revision")?
        };
        self.cancel_turn(sid, &agent, tid, rev)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inspector_keeps_agent_provenance_and_stops_at_the_next_turn() {
        let input = json!({
            "kind":"user", "turn_id":"t1", "message_id":"m", "in_reply_to":"task",
            "source":{"kind":"agent","source":{"agent_id":"a","session_id":"s"},
                "agent_name":"Worker", "role":"reviewer", "relation":"child", "message_kind":"result"},
            "delegations":[{"parent":{},"child":{},"origin":{},"task_message_id":"task","terminal":{}}]
        });
        let page = json!({"items":[input,
            {"kind":"assistant","turn_id":"t2","response":{"usage":{"input_tokens":99}}},
            {"kind":"user","turn_id":"t1","text":"past boundary"}], "next_cursor":"later"});
        let mut row = json!({});
        project_history(&mut row, &page, Some("t1"), false).unwrap();
        let [item] = row["items"].as_array().unwrap().as_slice() else {
            panic!("cross-Turn content")
        };
        assert_eq!(item["source"], "agent");
        assert_eq!(item["source_detail"], input["source"]);
        for k in ["message_id", "in_reply_to", "delegations"] {
            assert_eq!(item[k], input[k]);
        }
        assert!(row["usage_summary"].is_null());
        assert!(row["next_cursor"].is_null());
        assert_eq!(
            history_request(None, Some("t1"), 10),
            json!({"direction":"forward","limit":10,"anchor_turn_id":"t1"})
        );
        assert_eq!(
            history_request(Some("c"), Some("t1"), 10),
            json!({"direction":"forward","limit":10,"cursor":"c"})
        );
    }

    #[test]
    fn unconfirmed_direct_is_not_an_acceptance() {
        let row = json!({"state":"unknown","host_request_id":"host-mid"});
        assert!(
            direct_outcome(row)
                .unwrap_err()
                .contains("host_request_id=host-mid")
        );
    }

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
            store::helper_result_body(
                "<delegation-result session=\"s\">\nreply\n</delegation-result>"
            ),
            "reply"
        );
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
}
