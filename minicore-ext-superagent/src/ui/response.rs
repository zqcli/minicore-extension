//! Apply correlated backend receipts; no optimistic changes to ledger state.
use super::model::*;
use crate::common::id;
use serde_json::{Value, json};
impl App {
    pub fn complete(&mut self, t: Route, data: Result<Value, String>) {
        self.dirty = true;
        match t {
            Route::Status => {
                self.status_loading = false;
                match data {
                    Ok(v) => {
                        self.status = Some(v);
                        self.offline = None
                    }
                    Err(e) => self.offline = Some(e),
                }
            }
            Route::Summary(a) => {
                self.summary_loading[a as usize] = false;
                let val = if a {
                    &mut self.attention
                } else {
                    &mut self.active
                };
                match data {
                    Ok(v) => *val = Some(v),
                    Err(_) => *val = None,
                }
            }
            Route::ExecutorSummary => {
                self.executors_loading = false;
                self.executors = data.ok();
            }
            Route::Around(_, v) if v != self.version => {}
            Route::ChatLatest | Route::ChatAfter(_) | Route::ChatBefore(_) | Route::Around(..) => {
                self.chat_loading = false;
                match data {
                    Err(e) => self.notices = e,
                    Ok(v) => {
                        let rr = rows(&v);
                        if !rr.is_empty() || matches!(t, Route::Around(..) | Route::ChatLatest) {
                            self.chat_epoch += 1;
                        }
                        if let Route::ChatBefore(b) = t
                            && rr.len() < LIMIT
                        {
                            self.exhausted_before =
                                rr.first().and_then(|r| r["seq"].as_i64()).or(Some(b))
                        }
                        if matches!(t, Route::ChatLatest | Route::Around(..)) {
                            self.events.clear()
                        }
                        for e in rr {
                            if let Some(s) = e["seq"].as_i64() {
                                self.tail_seq = self.tail_seq.max(s);
                                if matches!(t, Route::ChatAfter(_))
                                    && self.anchor.is_some()
                                    && !self.events.contains_key(&s)
                                {
                                    self.new_count += 1
                                }
                                self.events.insert(s, e);
                            }
                        }
                        self.chat_loaded = true;
                        if let Route::Around(s, _) = t {
                            if let Some(e) = self.events.get(&s) {
                                self.chat_pick = field(e, "event_id").into();
                                self.anchor = Some((self.chat_pick.clone(), 0));
                                self.chat_focus = true;
                                self.center_on = Some(self.chat_pick.clone());
                            } else {
                                self.notices = "Original message unavailable".into()
                            }
                        }
                        // Keep live/history windows bounded; no full transcript cache.
                        while self.events.len() > LIMIT * 4 {
                            if matches!(t, Route::ChatBefore(_)) {
                                self.events.pop_last();
                            } else if self.anchor.is_none() {
                                self.events.pop_first();
                            } else {
                                self.events.pop_last();
                            }
                        }
                    }
                }
            }
            Route::Page(n) => {
                if n != self.version {
                    return;
                }
                self.p.loading = false;
                match data {
                    Err(e) => self.p.fault = Some(e),
                    Ok(v) => {
                        self.p.fault = None;
                        self.p.rows = rows(&v);
                        self.p.next = v
                            .get("next_cursor")
                            .or_else(|| v.get("cursor"))
                            .cloned()
                            .unwrap_or_default();
                        self.p.detail = v;
                        if !self
                            .p
                            .rows
                            .iter()
                            .any(|row| identity(row) == self.p.selected)
                        {
                            self.p.select(0)
                        }
                    }
                }
            }
            Route::Send(op) | Route::Check(op) => {
                match data {
                    Ok(v)
                        if v["state"] != "unknown"
                            && self
                                .outbox
                                .iter()
                                .any(|d| d.op == op && v["event_id"] == d.msg) =>
                    {
                        self.outbox.retain(|d| d.op != op);
                        self.unknown.remove(&op);
                        self.notices = "Received by Super-agent".into();
                        self.refresh_chat()
                    }
                    v => {
                        let why = v.err().unwrap_or_else(|| {
                            "No receipt found. Retry only with the same ID.".into()
                        });
                        self.unknown.insert(op, why);
                        self.notices = "Send unconfirmed · open /outbox".into()
                    }
                }
                self.draft_dirty = true;
                if self.p.view == View::Outbox {
                    self.refresh()
                }
            }
            Route::Locate(token, ver) if token != self.latest_locate || ver != self.version => {}
            Route::Locate(..) => match data {
                Err(e) => self.notices = e,
                Ok(v) => {
                    if let Some(s) = v["seq"].as_i64() {
                        self.enter(View::Chat);
                        self.calls.retain(|r| {
                            !matches!(r.route, Route::ChatLatest | Route::ChatAfter(_))
                        });
                        self.chat_loading = true;
                        self.req(
                            Route::Around(s, self.version),
                            "chat_page",
                            json!({"after_seq":s.saturating_sub(1),"limit":LIMIT}),
                        );
                    } else if let Some(id) = v["task_id"].as_str() {
                        self.enter(View::Detail(id.into()))
                    } else {
                        self.overlay = Some(Overlay::Info(
                            "Locate".into(),
                            format!("{} {}", field(&v, "type"), strval(&v["status"])),
                        ))
                    }
                }
            },
            Route::Action => match data {
                Err(e) => {
                    self.notices = format!("Not applied: {e}");
                    self.refresh()
                }
                Ok(v) => {
                    if v["deleted"] == true
                        && let Some(row) = self
                            .events
                            .values_mut()
                            .find(|r| r["event_id"] == v["event_id"])
                    {
                        row["deleted"] = json!(true);
                        row["text"] = json!("");
                        self.chat_epoch += 1;
                    }
                    if v["status"] == "suggested" {
                        self.overlay = Some(Overlay::Info(
                            "Proposed diff · not applied".into(),
                            format!(
                                "Before:\n{}\n\nAfter:\n{}",
                                strval(&v["before"]),
                                strval(&v["after"])
                            ),
                        ))
                    };
                    self.notices = format!(
                        "Backend receipt · {}",
                        ["status", "turn_state", "state", "action", "operation_id"]
                            .iter()
                            .find_map(|k| v[k].as_str())
                            .unwrap_or("recorded")
                    );
                    if v["status"] == "stop_requested" || v["stop_requested"] == true {
                        self.notices = "Stop requested · cancellation not confirmed".into();
                    }
                    self.refresh()
                }
            },
            Route::DeletePreview(event) => match data {
                Err(e) => self.notices = e,
                Ok(v) => {
                    if let Some(token) = v["preview_token"].as_str() {
                        self.overlay = Some(Overlay::Confirm(
                            format!(
                                "Delete message {event}?\n{}\n\nScope: {}\nRelated data: {}",
                                field(&v, "text"),
                                field(&v, "scope"),
                                strval(&v["affected"])
                            ),
                            Call {
                                route: Route::Action,
                                method: "event_delete",
                                params: json!({"event_id":event,"preview_token":token,"operation_id":id()}),
                            },
                        ))
                    } else {
                        self.notices = "Delete preview unavailable".into()
                    }
                }
            },
        }
    }
}
