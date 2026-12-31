use super::markdown::*;
use super::*;
use std::collections::{HashMap, HashSet};
pub(super) fn document_scope(c: &Connection, doc: &str) -> Result<String> {
    if let Some(p) = safe_parts(doc)? {
        Ok(c.query_row("SELECT scope FROM projects WHERE id=?", [p], |r| r.get(0))?)
    } else {
        Ok("owner".into())
    }
}
pub(super) fn register(c: &Connection, doc: &str, sc: &str) -> Result<()> {
    ensure!(sc == document_scope(c, doc)?, "document outside scope");
    c.execute(
        "INSERT OR IGNORE INTO k_docs(doc,scope) VALUES(?,?)",
        params![doc, sc],
    )?;
    Ok(())
}
pub(super) fn paused(c: &Connection, doc: &str) -> Result<bool> {
    Ok(c.query_row("SELECT paused FROM k_docs WHERE doc=?", [doc], |r| r.get(0))?)
}
pub(super) fn rev(c: &Connection, doc: &str, h: &str) -> Result<i64> {
    Ok(c.query_row(
        "SELECT revision FROM k_sections WHERE doc=? AND heading=?",
        params![doc, h],
        |r| r.get(0),
    )
    .optional()?
    .unwrap_or(0))
}
pub(super) fn indexed(
    c: &Connection,
    sc: &str,
    doc: &str,
    text: &str,
    external: bool,
) -> Result<bool> {
    let tx = c.unchecked_transaction()?;
    let mut old = HashMap::<String, (String, i64, String)>::new();
    let mut changed = false;
    {
        let mut q =
            tx.prepare("SELECT heading,body,revision,source FROM k_sections WHERE doc=?")?;
        for row in q.query_map([doc], |r| {
            Ok((r.get(0)?, (r.get(1)?, r.get(2)?, r.get(3)?)))
        })? {
            let (k, v) = row?;
            old.insert(k, v);
        }
    }
    let ss = sections(text)?;
    let mut seen = HashSet::new();
    let mut dup = HashSet::new();
    for s in &ss {
        if !seen.insert(&s.key) {
            dup.insert(&s.key);
        }
    }
    for s in &ss {
        if dup.contains(&s.key) {
            continue;
        }
        let target = refid("doc", doc, &s.key);
        let raw = content(text, Some(s)).unwrap();
        let previous = old.remove(&s.key);
        let source = previous.as_ref().map(|v| v.2.as_str()).unwrap_or("");
        let hidden = blocked(&tx, sc, &target, source, raw, false)?;
        let body = if hidden { "" } else { raw };
        if previous.as_ref().is_none_or(|(b, _, _)| b != body) {
            changed |= previous.is_some();
            let r = previous.as_ref().map_or(1, |p| p.1 + 1);
            tx.execute("INSERT INTO k_sections VALUES(?,?,?,?,?,?) ON CONFLICT(doc,heading) DO UPDATE SET revision=excluded.revision,body=excluded.body,updated=excluded.updated",params![doc,s.key,r,body,source,now_ms()])?;
            let searchable = format!("{}\n{}", s.key, body);
            replace_index(&tx, "doc", &target, sc, (!hidden).then_some(&searchable))?;
        }
    }
    for (h, (b, _, _)) in old {
        if !b.is_empty() {
            changed = true;
            tx.execute("UPDATE k_sections SET revision=revision+1,body='',updated=? WHERE doc=? AND heading=?",params![now_ms(),doc,h])?;
            replace_index(&tx, "doc", &refid("doc", doc, &h), sc, None)?;
        }
    }
    if external && changed {
        fence(&tx)?;
    }
    tx.commit()?;
    Ok(changed)
}
impl Knowledge {
    /// Bounded discovery hint, not proof of freshness. Every retrieved section is still compared with disk.
    pub fn refresh_slice(&self, store: &mut Store) -> Result<usize> {
        use std::time::UNIX_EPOCH;
        let c = &store.conn;
        let mut cursor = self
            .scan_after
            .lock()
            .map_err(|_| anyhow!("refresh cursor unavailable"))?;
        let mut files = Vec::with_capacity(3);
        if let Some(last) = cursor.as_ref() {
            let next: Option<(String, String)> = c
                .query_row(
                    "SELECT id,scope FROM projects WHERE id>? ORDER BY id LIMIT 1",
                    [last],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((p, sc)) = next {
                for name in ["PROJECT.md", "LESSONS.md", "WORKFLOWS.md"] {
                    files.push((sc.clone(), format!("projects/{p}/{name}")));
                }
                *cursor = Some(p);
            } else {
                *cursor = None;
            }
        } else {
            for name in ["MEMORY.md", "LESSONS.md", "WORKFLOWS.md"] {
                files.push(("owner".to_owned(), name.to_owned()));
            }
            *cursor = Some(String::new());
        }
        drop(cursor);
        let mut refreshed = 0;
        for (sc, doc) in files {
            let path = real_path(&self.root, &doc)?;
            let mark = match std::fs::metadata(&path) {
                Ok(m) => format!(
                    "{}:{}",
                    m.len(),
                    m.modified()?.duration_since(UNIX_EPOCH)?.as_nanos()
                ),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => "absent".into(),
                Err(e) => return Err(e.into()),
            };
            let row: Option<(Option<String>, bool)> = c
                .query_row(
                    "SELECT scan_mark,paused FROM k_docs WHERE doc=?",
                    [&doc],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if matches!(row, Some((_, true)))
                || row
                    .as_ref()
                    .is_some_and(|(prev, _)| prev.as_deref() == Some(&mark))
                || row.is_none() && mark == "absent"
            {
                continue;
            }
            self.mutate_doc(
                c,
                &json!({"action":"refresh_notes","scope":sc,"doc_ref":doc}),
                false,
            )?;
            c.execute(
                "UPDATE k_docs SET scan_mark=? WHERE doc=?",
                params![mark, doc],
            )?;
            refreshed += 1;
        }
        Ok(refreshed)
    }
    pub(super) fn doc_value(
        &self,
        c: &Connection,
        doc: &str,
        h: &str,
        sc: &str,
    ) -> Result<Option<Value>> {
        if document_scope(c, doc)? != sc {
            return Ok(None);
        }
        let path = real_path(&self.root, doc)?;
        let text = read_file(&path)?;
        let ss = sections(&text)?;
        let Some(s) = unique(&ss, h)? else {
            return Ok(None);
        };
        let body = content(&text, Some(s)).unwrap();
        let target = refid("doc", doc, h);
        let row: Option<(String, i64, String, i64)> = c
            .query_row(
                "SELECT body,revision,source,updated FROM k_sections WHERE doc=? AND heading=?",
                params![doc, h],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((prior, revision, source, updated)) = row else {
            return Ok(None);
        };
        if body != prior || blocked(c, sc, &target, &source, body, false)? {
            return Ok(None);
        }
        Ok(Some(
            json!({"source_type":"doc","scope":sc,"source_ref":target,"doc_ref":doc,"heading_key":h,"revision":revision,"text":body,"source_event_id":source,"updated_at":updated,"mode":if self.managed{"managed"}else{"suggest"},"paused":paused(c,doc)?,"status":"current"}),
        ))
    }
}
