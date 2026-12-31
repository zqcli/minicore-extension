use super::batch::evidence_for_target;
use super::*;
/// Summary is a derived view, not another source of truth. Never return forgotten bodies.
pub(super) fn summary(c: &Connection, p: &Value) -> Result<Value> {
    let sc = p["scope"].as_str();
    let (pending,review):(i64,i64)=c.query_row("SELECT coalesce(sum(status IN ('pending','claimed','deferred') OR status LIKE 'deferred:%'),0),coalesce(sum(status='review_required'),0) FROM k_candidates WHERE (?1 IS NULL OR scope=?1)",[sc],|r|Ok((r.get(0)?,r.get(1)?)))?;
    type ChangeRow = (String, String, String, Option<i64>, bool, bool);
    let row:Option<ChangeRow>=c.query_row(
        "SELECT q.target,q.result,q.source,coalesce(m.updated,ds.updated),EXISTS(SELECT 1 FROM reports r WHERE r.id=q.source),EXISTS(SELECT 1 FROM events e WHERE e.id=q.source) FROM k_receipts q LEFT JOIN k_memory m ON json_extract(CASE WHEN json_valid(q.target) THEN q.target ELSE '[]' END,'$[0]')='memory' AND m.scope=json_extract(CASE WHEN json_valid(q.target) THEN q.target ELSE '[]' END,'$[1]') AND m.key=json_extract(CASE WHEN json_valid(q.target) THEN q.target ELSE '[]' END,'$[2]') LEFT JOIN k_sections ds ON json_extract(CASE WHEN json_valid(q.target) THEN q.target ELSE '[]' END,'$[0]')='doc' AND ds.doc=json_extract(CASE WHEN json_valid(q.target) THEN q.target ELSE '[]' END,'$[1]') AND ds.heading=json_extract(CASE WHEN json_valid(q.target) THEN q.target ELSE '[]' END,'$[2]') LEFT JOIN k_docs d ON d.doc=ds.doc WHERE json_valid(q.target) AND json_extract(CASE WHEN json_valid(q.target) THEN q.target ELSE '[]' END,'$[0]') IN ('memory','doc') AND json_extract(q.result,'$.status') IN ('saved','forgotten','suppressed') AND (?1 IS NULL OR coalesce(m.scope,d.scope,json_extract(q.result,'$.scope'))=?1) ORDER BY q.rowid DESC LIMIT 1",
        [sc],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    let change = row
        .map(
            |(target, result, source, at, report, event)| -> Result<Value> {
                let addr: Value = serde_json::from_str(&target)?;
                let result: Value = serde_json::from_str(&result)?;
                let mut change =
                    json!({"status":result["status"],"source_ref":target,"changed_at":at});
                if addr[0] == "doc" {
                    change["scope"] = json!(doc_index::document_scope(
                        c,
                        addr[1]
                            .as_str()
                            .ok_or_else(|| anyhow!("invalid receipt target"))?
                    )?);
                    change["doc_ref"] = addr[1].clone();
                    change["heading_key"] = addr[2].clone();
                } else {
                    change["scope"] = addr[1].clone();
                }
                if report {
                    change["report_id"] = json!(source)
                }
                if event {
                    change["source_event_id"] = json!(source)
                }
                Ok(change)
            },
        )
        .transpose()?;
    Ok(json!({"pending_count":pending,"review_count":review,"last_change":change}))
}
pub(super) fn page(c: &Connection, p: &Value) -> Result<Value> {
    let sc = p["scope"].as_str();
    let cur = p["cursor"].as_i64().unwrap_or(i64::MAX);
    let limit = p["limit"].as_i64().unwrap_or(40);
    ensure!((1..=100).contains(&limit), "invalid limit");
    let mut q=c.prepare("SELECT rowid,id,report,scope,doc,heading,payload,status FROM k_candidates WHERE (?1 IS NULL OR scope=?1) AND rowid<?2 ORDER BY rowid DESC LIMIT ?3")?;
    let mut rows = q.query(params![sc, cur, limit])?;
    let mut items = vec![];
    let mut last = None;
    while let Some(r) = rows.next()? {
        last = Some(r.get::<_, i64>(0)?);
        let v: Value = serde_json::from_str(&r.get::<_, String>(6)?)?;
        let (source, sc, doc, h, status): (String, String, String, String, String) =
            (r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(7)?);
        let hidden = status == "forgotten"
            || evidence_for_target(c, &source, &v, &sc, &doc).is_err()
            || blocked(
                c,
                &sc,
                &refid("doc", &doc, &h),
                &source,
                v["claim"].as_str().unwrap_or(""),
                false,
            )?;
        items.push(json!({"source_type":"candidate","source_ref":r.get::<_,String>(1)?,"report_id":source,"scope":sc,"doc_ref":doc,"heading_key":h,"snippet":if hidden{String::new()}else{v["claim"].as_str().unwrap_or("").chars().take(240).collect::<String>()},"status":if hidden{"suppressed"}else{&status}}));
    }
    Ok(json!({"items":items,"cursor":if items.len()==limit as usize{last}else{None}}))
}
impl Knowledge {
    // Owner-only explicit review. Never expose a candidate as an active fact or trust
    // a UI-supplied patch body. The same document writer enforces guards and section CAS.
    pub(super) fn candidate_detail(&self, c: &Connection, key: &str) -> Result<Value> {
        let (sc, r, doc, h, status, raw, patch): (
            String,
            String,
            String,
            String,
            String,
            String,
            Option<String>,
        ) = c.query_row(
            "SELECT scope,report,doc,heading,status,payload,proposal FROM k_candidates WHERE id=?",
            [key],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )?;
        let claim: Value = serde_json::from_str(&raw)?;
        let mut out = json!({"source_ref":key,"source_type":"candidate","scope":sc,"report_id":r,"doc_ref":doc,"heading_key":h,"status":status});
        if status == "forgotten"
            || evidence_for_target(c, &r, &claim, &sc, &doc).is_err()
            || blocked(
                c,
                &sc,
                &refid("doc", &doc, &h),
                &r,
                claim["claim"].as_str().unwrap_or(""),
                false,
            )?
        {
            out["status"] = json!("suppressed");
            return Ok(out);
        }
        out["candidate"] = claim;
        if let Some(p) = patch {
            out["proposal"] = serde_json::from_str(&p)?;
        }
        if status == "review_required" {
            self.mutate_doc(
                c,
                &json!({"action":"refresh_notes","scope":sc,"doc_ref":doc}),
                false,
            )?;
            let file = markdown::read_file(&markdown::real_path(&self.root, &doc)?)?;
            let ss = markdown::sections(&file)?;
            let body = markdown::content(&file, markdown::unique(&ss, &h)?);
            ensure!(
                !blocked(
                    c,
                    &sc,
                    &refid("doc", &doc, &h),
                    &r,
                    body.unwrap_or(""),
                    false
                )?,
                "section suppressed"
            );
            out["current_section"] = json!(body);
            out["current_revision"] = json!(doc_index::rev(c, &doc, &h)?);
        }
        Ok(out)
    }
    pub(super) fn review_candidate(&self, c: &Connection, p: &Value) -> Result<Value> {
        let key = s(p, "candidate_id")?;
        let decision = s(p, "decision")?;
        let op = logical_op(p)?;
        ensure!(
            matches!(decision, "apply" | "reject"),
            "invalid review decision"
        );
        let expected = exact(p, "expected_revision")?;
        ensure!(
            p.get("observed_section")
                .is_some_and(|v| v.is_null() || v.is_string()),
            "exact preview section is required"
        );
        let replay = prior(c, p)?;
        if let Some(v) = replay.as_ref().filter(|v| v["status"] != "suggested") {
            return Ok(v.clone());
        }
        let d = self.candidate_detail(c, key)?;
        ensure!(
            d["status"] == "review_required",
            "candidate is not awaiting review"
        );
        let sc = s(&d, "scope")?;
        let doc = s(&d, "doc_ref")?;
        let h = s(&d, "heading_key")?;
        let r = s(&d, "report_id")?;
        let proposal = &d["proposal"];
        let target = refid("doc", doc, h);
        let mut result = json!({"source_ref":target,"candidate_id":key,"file_changed":false,"status":"rejected"});
        if decision == "apply" {
            evidence_for_target(c, r, &d["candidate"], sc, doc)?;
            ensure!(
                p["observed_section"] == proposal["observed_section"]
                    && p["expected_revision"] == proposal["observed_revision"],
                "proposal no longer matches its reviewed base; request a new proposal"
            );
            let action = if proposal["change"] == "deprecate" {
                "suppress"
            } else {
                "doc_put"
            };
            let write = json!({"action":action,"operation_id":format!("candidate-review/{key}/{op}"),"source_event_id":r,"doc_ref":doc,"heading_key":h,"scope":sc,"expected_revision":expected,"observed_section":p["observed_section"],"reason":proposal["reason"],"value":proposal["target_section"]});
            // A crash after durable replace but before recording owner disposition reuses its exact receipt.
            if let Some(done) = prior(c, &write)? {
                result = done;
            } else {
                ensure!(
                    d["current_revision"] == expected
                        && d["current_section"] == p["observed_section"],
                    "preview is stale"
                );
                ensure!(
                    action != "suppress" || d["current_section"].is_string(),
                    "no current section to retire"
                );
                result = self.mutate_doc(c, &write, false)?;
            }
        } else {
            ensure!(
                d["current_revision"] == expected && d["current_section"] == p["observed_section"],
                "preview is stale"
            );
        }
        let status = s(&result, "status")?.to_owned();
        result["candidate_status"] = json!(if status == "suggested" {
            "review_required"
        } else {
            &status
        });
        result["candidate_id"] = json!(key);
        if status == "suggested" {
            if replay.is_none() {
                receipt(c, p, result.clone())?;
            }
            result["before"] = p["observed_section"].clone();
            result["after"] = proposal["target_section"].clone();
            return Ok(result);
        }
        let tx = c.unchecked_transaction()?;
        ensure!(
            tx.execute(
                "UPDATE k_candidates SET status=? WHERE id=? AND status='review_required'",
                params![status, key]
            )? == 1,
            "candidate changed"
        );
        receipt(&tx, p, result.clone())?;
        tx.commit()?;
        Ok(result)
    }
}
