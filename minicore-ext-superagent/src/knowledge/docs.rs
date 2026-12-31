use super::doc_index::{document_scope, indexed, paused, register, rev};
use super::markdown::*;
use super::*;
impl Knowledge {
    pub(super) fn mutate_doc(&self, c: &Connection, p: &Value, autowrite: bool) -> Result<Value> {
        let action = s(p, "action")?;
        let sc = scope(p)?;
        if action == "refresh_notes" && p["doc_ref"].is_null() {
            let mut docs: Vec<String> = vec![];
            if sc == "owner" {
                docs.extend(["MEMORY.md", "LESSONS.md", "WORKFLOWS.md"].map(String::from));
            }
            let cursor = p["cursor"].as_str().unwrap_or("");
            let mut q =
                c.prepare("SELECT id FROM projects WHERE scope=? AND id>? ORDER BY id LIMIT 33")?;
            let ids = q
                .query_map(params![sc, cursor], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for project in ids.iter().take(32) {
                docs.extend(
                    ["PROJECT.md", "LESSONS.md", "WORKFLOWS.md"]
                        .map(|f| format!("projects/{project}/{f}")),
                );
            }
            let mut count = 0;
            for doc in docs {
                let path = real_path(&self.root, &doc)?;
                if path.exists()
                    || c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM k_docs WHERE doc=?)",
                        [&doc],
                        |r| r.get::<_, bool>(0),
                    )?
                {
                    self.mutate_doc(
                        c,
                        &json!({"scope":sc,"doc_ref":doc,"action":"refresh_notes"}),
                        false,
                    )?;
                    count += 1;
                }
            }
            return Ok(
                json!({"status":"refreshed","count":count,"cursor":if ids.len()>32{ids.get(31)}else{None}}),
            );
        }
        let doc = s(p, "doc_ref")?;
        register(c, doc, sc)?;
        if action == "pause_edit" {
            ensure!(self.managed, "suggest mode never writes");
            // The editor may read/write outside our process after this barrier.
            // Revoke every reusable maintenance context before permitting editing.
            let tx = c.unchecked_transaction()?;
            if !paused(&tx, doc)? {
                fence(&tx)?;
            }
            tx.execute("UPDATE k_docs SET paused=1 WHERE doc=?", [doc])?;
            tx.commit()?;
        }
        let _barrier = self
            .writer
            .lock()
            .map_err(|_| anyhow!("writer state unknown; restart before editing"))?;
        if action == "pause_edit" {
            ensure!(paused(c, doc)?, "pause superseded");
            return Ok(json!({"status":"safe_to_edit","paused":true}));
        }
        let path = real_path(&self.root, doc)?;
        let mut text = read_file(&path)?;
        // Reconcile under exactly the same barrier as ordinary writes. An ambiguous preimage is never replayed.
        self.recover_doc(c, doc, sc, &path, &mut text)?;
        if action == "resume_edit" || action == "refresh_notes" {
            indexed(c, sc, doc, &text, true)?;
            if action == "resume_edit" {
                ensure!(self.managed && paused(c, doc)?, "not paused");
                c.execute("UPDATE k_docs SET paused=0 WHERE doc=?", [doc])?;
            }
            return Ok(json!({"status":"refreshed","paused":paused(c,doc)?}));
        }
        let h = s(p, "heading_key")?;
        ensure!(
            h.len() <= 512 && !h.contains(['\r', '\n']),
            "invalid heading"
        );
        if let Some(v) = prior(c, p)? {
            return Ok(v);
        }
        if self.managed && paused(c, doc)? && !matches!(action, "doc_forget" | "suppress") {
            bail!("writer paused for editing");
        }
        let target = refid("doc", doc, h);
        let ss = sections(&text)?;
        let old = content(&text, unique(&ss, h)?);
        let reason = s(p, "reason")?;
        let source = p["source_event_id"].as_str().unwrap_or(logical_op(p)?);
        if p["source_event_id"].is_string() {
            credible(c, source, sc)?;
        }
        let changed = indexed(c, sc, doc, &text, true)?;
        ensure!(
            !autowrite || !changed,
            "file edited since maintenance context; read again"
        );
        let revision = rev(c, doc, h)?;
        ensure!(
            exact(p, "expected_revision")? == revision,
            "stale section; refresh"
        );
        if let Some(observed) = p.get("observed_section") {
            ensure!(
                (observed.is_string() || observed.is_null()) && observed.as_str() == old,
                "observed section changed"
            );
        }
        let held:Option<String>=c.query_row("SELECT kind FROM k_guard WHERE scope=? AND target=? AND active=1 ORDER BY kind DESC LIMIT 1",params![sc,target],|r|r.get(0)).optional()?;
        if action == "restore" {
            ensure!(
                held.as_deref() == Some("forget"),
                "only explicit restoration of a forgotten section is supported"
            );
        }
        let oldsource: String = c
            .query_row(
                "SELECT source FROM k_sections WHERE doc=? AND heading=?",
                params![doc, h],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_default();
        if action == "doc_forget" || action == "suppress" {
            let tx = c.unchecked_transaction()?;
            guard(
                &tx,
                sc,
                &target,
                &oldsource,
                old.unwrap_or(""),
                if action == "doc_forget" {
                    "forget"
                } else {
                    "correct"
                },
                source,
            )?;
            replace_index(&tx, "doc", &target, sc, None)?;
            tx.execute(
                "UPDATE k_sections SET body='',updated=?3 WHERE doc=?1 AND heading=?2",
                params![doc, h, now_ms()],
            )?;
            tx.execute(
                "DELETE FROM k_docs_op WHERE doc=? AND heading=?",
                params![doc, h],
            )?;
            if action == "doc_forget" {
                tx.execute(
                    "UPDATE k_guard SET kind='forget' WHERE scope=? AND target=?",
                    params![sc, target],
                )?;
                tx.execute("UPDATE k_candidates SET payload='{}',signature=id,proposal=NULL,status='forgotten' WHERE doc=? AND heading=?",params![doc,h])?;
            }
            tx.commit()?;
            if action == "suppress" || !self.managed || paused(c, doc)? {
                return receipt(
                    c,
                    p,
                    json!({"status":"suppressed","file_still_contains_section":old.is_some(),"scope":sc,"source_ref":target}),
                );
            }
        } else {
            ensure!(
                action == "restore" || held.as_deref() != Some("forget"),
                "explicit owner restore required"
            );
            ensure!(
                !autowrite || held.is_none(),
                "guarded knowledge requires new owner evidence"
            );
            ensure!(
                oldsource != source || held.is_none(),
                "same rejected source cannot restore knowledge"
            );
            let rejected:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM k_guard WHERE scope=? AND target=? AND source=? AND source<>'')",params![sc,target,source],|r|r.get(0))?;
            ensure!(!rejected, "source rejected");
        }
        let proposed = match action {
            "doc_forget" => None,
            "undo" => {
                let entry:Option<(Option<String>,Option<String>,i64)>=c.query_row("SELECT before,after,created FROM k_docs_op WHERE doc=? AND heading=? AND status='saved' AND kind!='doc_forget' ORDER BY created DESC,rowid DESC LIMIT 1",params![doc,h],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
                let (before, expected, at) = entry.ok_or_else(|| anyhow!("undo unavailable"))?;
                ensure!(
                    expected.as_deref() == old && now_ms() - at <= 7 * 86400000,
                    "undo expired or target changed"
                );
                before
            }
            "doc_put" | "restore" => Some(
                s(p, "value")
                    .or_else(|_| s(p, "target_section"))?
                    .to_string(),
            ),
            _ => bail!("unknown document action"),
        };
        let new = rewrite(&text, h, proposed.as_deref())?;
        if !self.managed {
            let result = json!({"status":"suggested","source_ref":target,"revision":revision,"file_changed":false});
            receipt(c, p, result.clone())?;
            let mut diff = result;
            diff["before"] = json!(old);
            diff["after"] = json!(proposed);
            return Ok(diff);
        }
        ensure!(!paused(c, doc)?, "writer paused");
        let op = logical_op(p)?;
        let forget = action == "doc_forget";
        let before = old.map(str::to_owned);
        // Fence before a real explicit write can reach disk (also across a crash).
        if !autowrite && !forget {
            fence(c)?;
        }
        c.execute(
            "DELETE FROM k_docs_op WHERE status='saved' AND (created<? OR (doc=? AND heading=?))",
            params![now_ms() - 7 * 86400000, doc, h],
        )?;
        c.execute(
            "INSERT INTO k_docs_op VALUES(?,?,?,?,?,?,?,?,?,?, 'prepared',?,?)",
            params![
                op,
                doc,
                h,
                sc,
                if forget { old.map(tag) } else { before },
                proposed,
                revision,
                source,
                if forget { "owner forget" } else { reason },
                action,
                now_ms(),
                canonical(p)
            ],
        )?;
        if new != text {
            atom(&path, &new)?;
        }
        self.settle_doc(c, (doc, h, sc), op, source, forget, &new)?;
        prior(c, p)?.ok_or_else(|| anyhow!("document receipt unavailable"))
    }
    fn settle_doc(
        &self,
        c: &Connection,
        loc: (&str, &str, &str),
        op: &str,
        source: &str,
        forget: bool,
        text: &str,
    ) -> Result<()> {
        let (doc, h, sc) = loc;
        let target = refid("doc", doc, h);
        if !forget {
            c.execute(
                "UPDATE k_guard SET active=0 WHERE target=? AND scope=?",
                params![target, sc],
            )?;
            c.execute(
                "UPDATE k_sections SET source=? WHERE doc=? AND heading=?",
                params![source, doc, h],
            )?;
        }
        indexed(c, sc, doc, text, false)?;
        c.execute(
            "UPDATE k_sections SET source=? WHERE doc=? AND heading=?",
            params![source, doc, h],
        )?;
        let args: String =
            c.query_row("SELECT args FROM k_docs_op WHERE id=?", [op], |r| r.get(0))?;
        let p: Value = serde_json::from_str(&args)?;
        let tx = c.unchecked_transaction()?;
        if prior(&tx, &p)?.is_none() {
            receipt(
                &tx,
                &p,
                json!({"status":if forget{"forgotten"}else{"saved"},"source_ref":target,"revision":rev(&tx,doc,h)?}),
            )?;
        }
        if forget {
            tx.execute("DELETE FROM k_docs_op WHERE id=?", [op])?;
        } else {
            tx.execute(
                "UPDATE k_docs_op SET status='saved',args=NULL WHERE id=?",
                [op],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
    // SQLite deletion already committed. Erase only a section known to derive solely from
    // that event and whose actual file still holds exactly the rejected text. Other sources survive.
    pub(super) fn clean_deleted_event(&self, c: &Connection, event: &str) -> Result<Value> {
        let _writer = self
            .writer
            .lock()
            .map_err(|_| anyhow!("writer state unknown"))?;
        let mut q=c.prepare("SELECT target,scope,rejected FROM k_guard WHERE source=?1 AND reason_ref=?1 AND kind='forget' AND active AND json_valid(target) AND json_extract(target,'$[0]')='doc'")?;
        let targets = q
            .query_map([event], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(q);
        let mut cleaned = vec![];
        let mut unresolved = vec![];
        for (target, sc, expected) in targets {
            let a: Value = serde_json::from_str(&target)?;
            let (doc, h) = (
                a[1].as_str().ok_or_else(|| anyhow!("invalid doc ref"))?,
                a[2].as_str().ok_or_else(|| anyhow!("invalid heading"))?,
            );
            let outcome = (|| -> Result<()> {
                ensure!(sc == document_scope(c, doc)?, "scope changed");
                let path = real_path(&self.root, doc)?;
                let text = read_file(&path)?;
                let ss = sections(&text)?;
                let Some(body) = content(&text, unique(&ss, h)?) else {
                    return Ok(());
                };
                ensure!(
                    self.managed && !paused(c, doc)?,
                    "suppressed; external/cooperative edit required"
                );
                ensure!(
                    tag(body) == expected,
                    "suppressed; target changed after preview"
                );
                let next = rewrite(&text, h, None)?;
                atom(&path, &next)?;
                indexed(c, &sc, doc, &next, false)?;
                Ok(())
            })();
            match outcome {
                Ok(()) => cleaned.push(target),
                Err(e) => unresolved.push(json!({"target":target,"reason":e.to_string()})),
            }
        }
        Ok(json!({"removed_or_absent":cleaned,"suppressed_pending_file_cleanup":unresolved}))
    }
    fn recover_doc(
        &self,
        c: &Connection,
        doc: &str,
        sc: &str,
        path: &Path,
        text: &mut String,
    ) -> Result<()> {
        let mut stmt=c.prepare("SELECT id,heading,before,after,source,kind FROM k_docs_op WHERE doc=? AND status='prepared' ORDER BY created,id")?;
        type Op = (
            String,
            String,
            Option<String>,
            Option<String>,
            String,
            String,
        );
        let pending = stmt
            .query_map([doc], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<Op>>>()?;
        drop(stmt);
        for (op, h, before, after, source, kind) in pending {
            let ss = sections(text)?;
            let actual = content(text, unique(&ss, &h)?);
            let forget = kind == "doc_forget";
            if let Some((eligible, current)) = batch::patch_recovery(c, &op, doc)?
                && (!eligible || (!current && actual != after.as_deref()))
            {
                // A stale auto patch cannot overwrite actual text. If the old
                // replace already happened and its proof was withdrawn, retain
                // that file for explicit review but suppress it from recall.
                if !eligible && actual == after.as_deref() {
                    guard(
                        c,
                        sc,
                        &refid("doc", doc, &h),
                        &source,
                        actual.unwrap_or(""),
                        "correct",
                        "maintenance evidence superseded",
                    )?;
                }
                c.execute("UPDATE k_docs_op SET status='conflict' WHERE id=?", [&op])?;
                continue;
            }
            if actual != after.as_deref() {
                if paused(c, doc)? {
                    continue;
                }
                let matches = if forget {
                    actual.map(tag) == before
                } else {
                    actual == before.as_deref()
                };
                if !matches
                    || !self.managed
                    || (!forget
                        && blocked(
                            c,
                            sc,
                            &refid("doc", doc, &h),
                            &source,
                            after.as_deref().unwrap_or(""),
                            false,
                        )?)
                {
                    c.execute("UPDATE k_docs_op SET status='conflict' WHERE id=?", [&op])?;
                    continue;
                }
                let repaired = rewrite(text, &h, after.as_deref())?;
                atom(path, &repaired)?;
                *text = repaired;
            }
            self.settle_doc(c, (doc, &h, sc), &op, &source, forget, text)?;
        }
        Ok(())
    }
}
