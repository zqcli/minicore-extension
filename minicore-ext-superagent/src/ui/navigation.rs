//! Preserve navigation, selected rows and the transcript reading position independently of drafts.
use super::model::*;
use serde_json::json;
impl App {
    pub fn enter(&mut self, view: View) {
        if self.p.view == view {
            return;
        }
        if self.p.view == View::Work {
            self.work_cache = Some(self.p.clone())
        }
        if self.stack.len() >= 24 {
            self.stack.remove(0);
        }
        self.stack.push(ViewFrame {
            page: self.p.clone(),
            seq: self.anchor.as_ref().and_then(|(id, _)| {
                self.events
                    .iter()
                    .find(|(_, e)| e["event_id"] == *id)
                    .map(|(seq, _)| *seq)
            }),
            anchor: self.anchor.clone(),
            selected: self.chat_pick.clone(),
            chat_focus: self.chat_focus,
        });
        self.p = if view == View::Work {
            self.work_cache.clone().unwrap_or_else(|| {
                let mut p = Page::new(view);
                if self.attention.as_ref().and_then(|v| v["total"].as_i64()) == Some(0) {
                    p.filter = Filter::Open
                }
                p
            })
        } else {
            Page::new(view)
        };
        self.chat_focus = false;
        self.version += 1;
        self.refresh();
        self.dirty = true;
    }
    pub fn back(&mut self) {
        if self.overlay.take().is_some() {
            return;
        }
        if let Some(frame) = self.stack.pop() {
            if self.p.view == View::Work {
                self.work_cache = Some(self.p.clone())
            }
            self.p = frame.page;
            self.anchor = frame.anchor;
            self.chat_pick = frame.selected;
            self.chat_focus = frame.chat_focus;
            self.version += 1;
            self.p.loading = false;
            if self.p.view == View::Chat && frame.seq.is_some_and(|s| !self.events.contains_key(&s))
            {
                let seq = frame.seq.unwrap();
                self.req(
                    Route::Around(seq, self.version),
                    "chat_page",
                    json!({"after_seq":seq.saturating_sub(1),"limit":LIMIT}),
                );
            } else if self.p.view == View::Chat
                && self.anchor.is_none()
                && self
                    .events
                    .keys()
                    .next_back()
                    .is_some_and(|s| *s < self.tail_seq)
            {
                self.req(Route::ChatLatest, "chat_page", json!({"limit":LIMIT}));
            } else {
                self.refresh()
            }
        } else if self.reference.take().is_some() {
            self.draft_dirty = true
        } else {
            self.chat_focus = false
        }
    }
    pub fn switch(&mut self) {
        let target = if self.p.view == View::Chat {
            View::Work
        } else {
            View::Chat
        };
        if self.stack.last().is_some_and(|f| f.page.view == target) {
            self.back()
        } else {
            self.enter(target)
        }
    }
}
