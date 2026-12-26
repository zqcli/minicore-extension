//! Local IPC projections and direct delivery. Never hold the ledger across Host I/O.
use super::scheduler::{now, phase_label, uncertain};
use super::*;
use crate::{ipc::ChatIpcBackend, recall::Recall, store::helper_result_body};
use rusqlite::params;

const WORKERS: &str = "SELECT a.id assignment_id,a.worker_profile,a.session_id,a.status state,a.updated_at,t.id task_id,t.title,t.scope,t.status task_status,count(*) OVER() total FROM assignments a JOIN tasks t ON t.id=a.task_id";
const ACTIVE_SQL: &str = "(a.status IN ('bound','pending','dispatched','waiting','unknown') AND t.status NOT IN ('done','cancelled'))";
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
    match item["kind"].as_str().unwrap_or("") {
        "user" | "compaction" | "external_compaction" => out.push(json!({
            "kind": item["kind"],
            "position": pos,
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
                "tool_call_id": item["tool_call_id"],
            }));
        }
        _ => {}
    }
}
fn session_missing_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("not found")
        || lower.contains("missing")
        || lower.contains("unknown session")
        || lower.contains("no such session")
        || lower.contains("closed")
        || lower.contains("expired")
        || lower.contains("gone")
}
fn session_live_from_obs(session: &Value) -> bool {
    let host_status = session["host_status"].as_str().unwrap_or("");
    let ctx_err = session["context_error"].as_str();
    if ctx_err.is_some_and(session_missing_error) {
        return false;
    }
    if matches!(
        host_status,
        "closed" | "ended" | "expired" | "missing" | "deleted"
    ) {
        return false;
    }
    !host_status.is_empty() || (session["context"].is_object() && ctx_err.is_none())
}
impl App {
    pub(super) fn is_helper_session_live(&self, sid: &str, cancel: &AtomicBool) -> bool {
        if sid.trim().is_empty() {
            return false;
        }
        {
            let o = self.observations.lock().unwrap();
            let session = &o["sessions"][sid];
            if session["context_error"]
                .as_str()
                .is_some_and(session_missing_error)
            {
                return false;
            }
            if let Some(st) = session["host_status"].as_str() {
                return !matches!(st, "closed" | "ended" | "expired" | "missing" | "deleted");
            }
            if session["context"].is_object() && session["context_error"].is_null() {
                return true;
            }
        }
        if self.helper_granted
            && let Some(agent) = self.helper.as_deref()
        {
            match self.info(sid, agent, "memory", cancel) {
                Ok(info) => {
                    let st = info["status"].as_str().unwrap_or("idle");
                    let live =
                        !matches!(st, "closed" | "ended" | "expired" | "missing" | "deleted");
                    let mut o = self.observations.lock().unwrap();
                    let session = &mut o["sessions"][sid];
                    session["host_status"] = st.into();
                    session["context_error"] = Value::Null;
                    session["observed_at"] = now().into();
                    return live;
                }
                Err(e) => {
                    let mut o = self.observations.lock().unwrap();
                    let session = &mut o["sessions"][sid];
                    session["host_status"] = Value::Null;
                    session["context_error"] = e.into();
                    session["observed_at"] = now().into();
                    return false;
                }
            }
        }
        false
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
                if a.is_object() && session["live_activity"].is_null() {
                    session["live_activity"] = a["activity"]
                        .as_str()
                        .or_else(|| a["phase"].as_str().and_then(phase_label))
                        .or(a["status"].as_str())
                        .unwrap_or("running")
                        .into()
                }
                if Some(agent) == self.helper.as_deref() {
                    session["direct_chat_capable"] = true.into()
                }
                Ok(ctx)
            }
            Err(e) => {
                session["context"] = Value::Null;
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
        let rows=self.db().all("SELECT h.session_id,d.host_request_id FROM chat_helpers h
            JOIN agent_direct_messages d ON d.rowid=(SELECT x.rowid FROM agent_direct_messages x
                WHERE x.session_id=h.session_id AND x.target_kind='helper' AND x.state IN ('direct','dispatching','unknown') ORDER BY x.rowid DESC LIMIT 1)
            WHERE h.agent_id=?1 AND h.state IN ('dispatched','unknown') AND d.state='direct'
            ORDER BY h.session_id IS ?2 DESC,h.session_id>?3 DESC,h.session_id LIMIT 1",params![agent,hint,last.as_str()])?;
        let Some(row) = rows.first() else {
            return Ok(());
        };
        let sid = need(row, "session_id")?;
        *last = sid.to_owned();
        let request = need(row, "host_request_id")?;
        let state = self.snapshot("session.state", sid, agent)?;
        if state["status"] != "idle" || !state["active_turn_id"].is_null() {
            return Ok(());
        }
        let mut replies = HashMap::new();
        let mut finished = HashMap::new();
        let mut result = None;
        self.history(sid, agent, 64, &BACKGROUND, |item| {
            let Some(turn) = item["turn_id"].as_str() else {
                return Ok(false);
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
                    if item["message_id"] == request
                        && item["source"]["kind"] == "automation"
                        && item["source"]["automation_id"] == self.extension =>
                {
                    let outcome = finished.remove(turn);
                    result = match outcome.as_deref() {
                        Some(status) if !matches!(status, "completed" | "finished") => {
                            Some(format!("Helper turn: {status}"))
                        }
                        _ => replies
                            .remove(turn)
                            .or_else(|| outcome.map(|s| format!("Helper turn: {s} (no text)"))),
                    };
                    return Ok(true);
                }
                _ => {}
            }
            Ok(false)
        })?;
        if let Some(body) = result {
            self.db()
                .complete_direct_helper(sid, agent, request, &body)?;
        }
        Ok(())
    }
    pub(super) fn poll_contexts(&self, router: &str) -> Result<(), String> {
        let db = self.db();
        let mut targets=db.all(&format!("SELECT a.session_id,a.worker_profile agent_id FROM assignments a JOIN tasks t ON t.id=a.task_id WHERE a.session_id IS NOT NULL AND {ACTIVE_SQL} ORDER BY a.updated_at DESC LIMIT 16"),[])?;
        if self.helper_granted {
            targets.extend(db.all("SELECT session_id,agent_id FROM chat_helpers WHERE agent_id=? ORDER BY state IN ('dispatched','unknown') DESC,created_at DESC LIMIT 16",[self.helper.as_deref()])?)
        }
        let (poll_router, next) = {
            let o = self.observations.lock().unwrap();
            let sessions = &o["sessions"];
            (
                now() - sessions[router]["polled"].as_i64().unwrap_or(0) >= 10000,
                targets
                    .iter()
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
            &format!("{WORKERS} WHERE {ACTIVE_SQL} ORDER BY a.updated_at DESC,a.id LIMIT 16"),
            [],
        )?;
        let mut recent=db.all(&format!("{WORKERS} WHERE a.session_id IS NOT NULL AND NOT {ACTIVE_SQL} ORDER BY a.updated_at DESC,a.id LIMIT 8"),[])?;
        let mut helpers=db.all("SELECT h.member,h.session_id,h.agent_id,h.source_message_id,h.state,m.user_seq source_user_seq,count(*) OVER() total,sum(h.state IN ('dispatched','unknown')) OVER() active FROM chat_helpers h LEFT JOIN chat_messages m ON m.id=h.source_message_id ORDER BY h.state IN ('dispatched','unknown') DESC,h.created_at DESC LIMIT 16",[])?;
        let o = self.observations.lock().unwrap();
        let sessions = &o["sessions"];
        let router = self
            .router_session
            .as_deref()
            .ok_or("Router not configured")?;
        let r = &sessions[router];
        let ctx = &r["context"];
        for row in active.iter_mut().chain(&mut recent).chain(&mut helpers) {
            let session = &sessions[row["session_id"].as_str().unwrap_or("")];
            for k in [
                "host_status",
                "last_outcome",
                "observed_at",
                "context",
                "context_error",
                "live_activity",
                "turn_started_at",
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
                row["session_live"] = json!(session_live_from_obs(session));
            }
        }
        Ok(
            json!({"workers":active,"workers_total":active.first().map_or(0,|v|v["total"].as_i64().unwrap_or_default()),"recent_workers":recent,"helpers":helpers,"helpers_total":helpers.first().map_or(0,|v|v["total"].as_i64().unwrap_or_default()),"helpers_active":helpers.first().map_or(0,|v|v["active"].as_i64().unwrap_or_default()),"helper_error":o["direct_error"].as_str().or(o["helper_error"].as_str()),"helper_agent_id":self.helper,"helper_automation":self.helper_granted,
            "router_state":r["host_status"],"router_live_activity":r["live_activity"],"router_turn_started_at":r["turn_started_at"],"router_tool_count":r["turn_tool_count"],"router_info":{"session_id":router,"agent_id":self.router,"model":ctx["model"],"reasoning":ctx["reasoning"]},"router_context":ctx,"wake_error":o["wake_error"],"scheduler_alive":self.ready(),"scheduler_ready":self.ready(),"scheduler_error":o["scheduler_error"],"observed_at":now(),"context_error":o["context_error"],"subscription_error":o["subscription_error"]}),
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
        let scan=self.history(self.router_session.as_deref().ok_or("Router not configured")?,&self.router,32,&BACKGROUND,|i|{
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
    fn worker(&self, target: &str) -> Result<Value, String> {
        let rows=self.db().all("SELECT a.id assignment_id,a.worker_profile,a.status worker_state,a.session_id,t.id task_id,t.scope,t.title,t.status task_status FROM assignments a JOIN tasks t ON t.id=a.task_id WHERE a.id=?1 OR a.session_id=?1",[target])?;
        if rows.len() != 1 || !self.workers.contains(need(&rows[0], "worker_profile")?) {
            return Err("unknown worker session".into());
        }
        Ok(rows.into_iter().next().unwrap())
    }
}
impl ChatIpcBackend for App {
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
                .as_deref()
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
                let scan = self.history(router_sid, &self.router, 32, &BACKGROUND, |item| {
                    if item["turn_id"].as_str() == Some(tid) {
                        seen_turn = true;
                        matched.push(item.clone());
                    } else if seen_turn && item["turn_id"].is_string() {
                        return Ok(true);
                    }
                    Ok(false)
                });
                match scan {
                    Ok(()) => {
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
        let mut row = match kind {
            "worker" => {
                let mut w = self.worker(sid)?;
                if w["session_id"] != sid {
                    return Err("unknown worker session".into());
                }
                w["agent_id"] = w["worker_profile"].clone();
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
        if !fallback {
            match self.history_page(sid, &agent, req, &BACKGROUND) {
                Ok(page) => {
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
                match self.live_context(sid, &agent) {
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
        let snap = &o["sessions"][sid];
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
                self.deliver_helper(&row, mid, &request, text)
            };
            let delivered = match delivered {
                Ok("via_router") => db.route_helper(
                    mid,
                    need(&row, "session_id")?,
                    need(&row, "member")?,
                    need(&row, "source_message_id")?,
                    text,
                ),
                Ok(delivery) => Ok(db.update_direct_message(mid, delivery, None)?),
                Err(e) => Err(e),
            };
            match delivered {
                Ok(updated) => {
                    record = updated;
                    if kind == "helper" && record["state"] == "direct" {
                        self.observations.lock().unwrap()["direct_scan"] =
                            record["session_id"].clone();
                    }
                    self.wake()
                }
                Err(e) => {
                    db.update_direct_message(
                        mid,
                        if uncertain(&e) { "unknown" } else { "failed" },
                        Some(&e),
                    )?;
                    return Err(e);
                }
            }
        }
        match record["state"].as_str() {
            Some("queued_effect" | "via_router" | "direct") => {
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
}
impl App {
    fn deliver_worker(
        &self,
        w: &Value,
        mid: &str,
        request: &str,
        text: &str,
    ) -> Result<&'static str, String> {
        let sid = need(w, "session_id")?;
        let db = self.db();
        match need(w, "worker_state")? {
            "bound" | "dispatched" | "waiting" => {
                tools::project(need(w, "scope")?)?;
                let src = json!({"session_id":sid,"turn_id":"direct","call_id":mid,"direct_message_id":mid});
                let effect = db.queue_send(need(w, "assignment_id")?, text, &src)?;
                let actual = need(&effect["payload"], "host_request_id")?;
                db.with_db(|c| {
                    c.execute(
                        "UPDATE agent_direct_messages SET host_request_id=? WHERE id=?",
                        [actual, mid],
                    )
                    .map_err(|e| e.to_string())
                })?;
                Ok("queued_effect")
            }
            "ended" | "cancelled" | "failed" => {
                let info = self.info(sid, need(w, "worker_profile")?, "persistent", &BACKGROUND)?;
                self.send(&info, request, text, &Value::Null)?;
                Ok("direct")
            }
            _ => Err("assignment not available".into()),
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
            db.with_db(|c|->Result<(),String>{
                let tx=c.unchecked_transaction().map_err(|e|e.to_string())?;
                tx.execute("INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,created_at) VALUES(?,?,?,?,?,'dispatched',?)",params![sid,agent,request,format!("direct-{mid}"),format!("mem-{sid}"),now()]).map_err(|e|e.to_string())?;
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
            router_session: Some("router-session".into()),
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
}
