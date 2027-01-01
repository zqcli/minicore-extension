use super::*;
fn plain_ref(r: &str) -> &str {
    r.strip_prefix("event:")
        .or_else(|| r.strip_prefix("report:"))
        .unwrap_or(r)
}
// Static publication has no file reader. A Markdown index hit alone is not proof
// of the current file, so only database-authoritative records can take this path.
fn base_citation(c: &Connection, sc: &str, r: &str) -> Result<Option<(String, Value)>> {
    let r = plain_ref(r);
    let mut citation = json!({"source_ref":r});
    let (kind,source,body)=if let Ok(key)=serde_json::from_str::<Value>(r) && key.is_array() {
        if key[0]!="memory" || key[1]!=sc || key[2].as_str().is_none_or(str::is_empty) || refid("memory",sc,key[2].as_str().unwrap())!=r {
            return Ok(None)
        }
        let Some((source,value,revision))=c.query_row("SELECT source,value,revision FROM k_memory WHERE scope=? AND key=? AND forgotten=0",params![sc,key[2].as_str()],|v|Ok((v.get::<_,String>(0)?,v.get::<_,String>(1)?,v.get::<_,i64>(2)?))).optional()? else {return Ok(None)};
        citation["revision"]=json!(revision);
        ("memory",source,value)
    } else if let Some(body)=c.query_row("SELECT text FROM events WHERE id=?1 AND visibility_scope=?2 AND deleted=0 AND (direction IN ('reply','user') OR (direction='external' AND kind='external_event')) AND NOT (thread_id='main' AND direction='user') AND kind NOT IN ('legacy_direct','legacy_memory','result_card') AND json_type(payload,'$.evidence_refs') IS NOT 'array' AND (SELECT count(*) FROM event_items WHERE event_id=?1)<=1",params![r,sc],|v|v.get::<_,String>(0)).optional()? {
        ("event",r.to_owned(),body)
    } else if let Some(body)=c.query_row("SELECT r.summary FROM reports r JOIN executions x ON x.id=r.execution_id JOIN assignments a ON a.id=x.assignment_id WHERE r.id=?1 AND a.scope=?2",params![r,sc],|v|v.get::<_,String>(0)).optional()? {
        ("report",r.to_owned(),body)
    } else {return Ok(None)};
    Ok((!blocked(c, sc, r, &source, &body, false)?).then_some((kind.to_owned(), citation)))
}
fn current_citation(
    c: &Connection,
    sc: &str,
    citation: &Value,
    depth: usize,
    budget: &mut usize,
) -> Result<bool> {
    if depth > 8 || *budget == 0 {
        return Ok(false);
    }
    *budget -= 1;
    let reference = s(citation, "source_ref")?;
    let Some((kind, actual)) = base_citation(c, sc, reference)? else {
        return Ok(false);
    };
    if actual != *citation {
        return Ok(false);
    }
    if kind == "report" {
        return report_current(c, sc, reference, depth + 1, budget);
    }
    Ok(true)
}
fn report_current(
    c: &Connection,
    sc: &str,
    report: &str,
    depth: usize,
    budget: &mut usize,
) -> Result<bool> {
    if depth > 8 || *budget == 0 {
        return Ok(false);
    }
    let Some((kind, _)) = base_citation(c, sc, report)? else {
        return Ok(false);
    };
    if kind != "report" {
        return Ok(false);
    }
    let Some((details,raw,contract,origin,text))=c.query_row("SELECT r.details,r.evidence,x.contract,e.id,e.text FROM reports r JOIN executions x ON x.id=r.execution_id JOIN assignments a ON a.id=x.assignment_id JOIN events e ON e.id=r.source_event_id AND e.deleted=0 WHERE r.id=?1 AND a.scope=?2",params![plain_ref(report),sc],|v|Ok((v.get::<_,String>(0)?,v.get::<_,String>(1)?,v.get::<_,String>(2)?,v.get::<_,String>(3)?,v.get::<_,String>(4)?))).optional()? else {return Ok(false)};
    if blocked(c, sc, &origin, &origin, &text, false)? {
        return Ok(false);
    }
    let details: Value = serde_json::from_str(&details)?;
    let contract: Value = serde_json::from_str(&contract)?;
    let raw: Value = serde_json::from_str(&raw)?;
    let refs = details["evidence_refs"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if !details["evidence_refs"].is_null() && !details["evidence_refs"].is_array()
        || refs.len() > 20
    {
        return Ok(false);
    }
    for r in refs {
        if !contract["evidence_snapshot"]
            .as_array()
            .is_some_and(|v| v.contains(r))
            || !current_citation(c, sc, r, depth, budget)?
        {
            return Ok(false);
        }
    }
    // Even an omitted citation does not remove a stale source the executor
    // was explicitly given in its frozen input context.
    if let Some(snapshot) = contract["evidence_snapshot"].as_array() {
        for r in snapshot.iter().filter(|r| !refs.contains(r)) {
            if !current_citation(c, sc, r, depth, budget)? {
                return Ok(false);
            }
        }
    }
    // Older reports and actual executor logs may have no versioned factual refs.
    // Their existence is historical evidence of the work reported, not an
    // invented certificate for a known revoked or unversioned mutable source.
    for e in raw
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        let key = plain_ref(e);
        let structured = serde_json::from_str::<Value>(key)
            .is_ok_and(|a| matches!(a[0].as_str(), Some("memory" | "doc")));
        let known = structured || contract["allowed_refs"].as_array().is_some_and(|a|a.iter().any(|v|v.as_str().is_some_and(|s|plain_ref(s)==key)))
            || c.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE id=?1 UNION ALL SELECT 1 FROM reports WHERE id=?1)",[key],|r|r.get::<_,bool>(0))?;
        if known && !refs.iter().any(|v| v["source_ref"] == key) {
            return Ok(false);
        }
    }
    Ok(true)
}
pub fn report_evidence_current(c: &Connection, sc: &str, report: &str) -> Result<bool> {
    report_current(c, sc, report, 0, &mut 128)
}
pub fn direct_ref_visible(c: &Connection, sc: &str, r: &str) -> Result<bool> {
    let Some((_, citation)) = base_citation(c, sc, r)? else {
        return Ok(false);
    };
    current_citation(c, sc, &citation, 0, &mut 128)
}
pub fn capture_evidence(c: &Connection, sc: &str, refs: &Value) -> Result<Value> {
    let refs = refs
        .as_array()
        .ok_or_else(|| anyhow!("expected evidence references"))?;
    ensure!(refs.len() <= 20, "too many evidence references");
    let mut captured = vec![];
    for r in refs {
        let Some(reference) = r.as_str() else {
            continue;
        };
        if let Some((_, citation)) = base_citation(c, sc, reference)?
            && !captured.contains(&citation)
            && current_citation(c, sc, &citation, 0, &mut 128)?
        {
            captured.push(citation);
        }
    }
    Ok(json!(captured))
}
pub fn evidence_current(c: &Connection, sc: &str, captured: &Value) -> Result<bool> {
    let Some(refs) = captured.as_array() else {
        return Ok(false);
    };
    if refs.len() > 20 {
        return Ok(false);
    }
    let mut budget = 128;
    for reference in refs {
        if !current_citation(c, sc, reference, 0, &mut budget)? {
            return Ok(false);
        }
    }
    Ok(true)
}
pub(super) fn allowed(c: &Connection, ctx: Option<&CallContext>) -> Result<Option<Vec<String>>> {
    let Some(ctx) = ctx.filter(|x| x.role != Role::Router) else {
        return Ok(None);
    };
    let mut refs: Vec<String> = vec![];
    if ctx.role == Role::Maintenance {
        let mut sql=c.prepare("SELECT v.id,v.report,v.payload,v.doc,v.heading FROM k_candidates v JOIN k_batches b ON b.id=v.batch JOIN k_maintenance_context m ON m.batch=b.id AND m.epoch=(SELECT epoch FROM k_maintenance_epoch WHERE id=1) WHERE b.status='active' AND b.session_id=? AND b.agent_id=? AND b.incarnation=? AND b.scope=? AND b.turn_id=?")?;
        for row in sql.query_map(
            params![
                ctx.session_id,
                ctx.agent_id,
                ctx.host_incarnation,
                ctx.scope,
                ctx.turn_id
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )? {
            let (_, report, p, doc, heading) = row?;
            refs.push(report);
            refs.push(refid("doc", &doc, &heading));
            let v: Value = serde_json::from_str(&p)?;
            refs.extend(
                v["evidence"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|e| e.as_str())
                    .map(str::to_owned),
            );
        }
    } else {
        let row:Option<String>=c.query_row("SELECT x.contract FROM executions x JOIN assignments a ON x.assignment_id=a.id WHERE a.scope=?1 AND x.target_session_id=?2 AND x.task_message_id=?3 AND x.host_incarnation=?4 AND x.execution_status NOT IN ('failed','cancelled','completed')",params![ctx.scope,ctx.session_id,ctx.task_message_id,ctx.host_incarnation],|r|r.get(0)).optional()?;
        if let Some(j) = row {
            let v: Value = serde_json::from_str(&j)?;
            refs.extend(
                v["allowed_refs"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|x| x.as_str())
                    .map(str::to_owned),
            );
        }
    }
    refs.retain(|s| !s.is_empty());
    for s in &mut refs {
        if let Some(v) = s
            .strip_prefix("report:")
            .or_else(|| s.strip_prefix("event:"))
        {
            *s = v.to_owned();
        }
    }
    let mut q=c.prepare_cached("SELECT NOT EXISTS(SELECT 1 FROM events WHERE id=?1 AND ((thread_id='main' AND direction='user') OR kind IN ('legacy_direct','legacy_memory') OR json_type(payload,'$.evidence_refs')='array' OR (SELECT count(*) FROM event_items WHERE event_id=?1)>1))")?;
    let mut permitted = Vec::with_capacity(refs.len());
    for r in refs {
        if q.query_row([&r], |v| v.get::<_, bool>(0))? {
            permitted.push(r);
        }
    }
    Ok(Some(permitted))
}
impl Knowledge {
    pub(super) fn get(
        &self,
        c: &Connection,
        ctx: Option<&CallContext>,
        p: &Value,
    ) -> Result<Value> {
        let reference = s(p, "source_ref")?;
        let r = reference
            .strip_prefix("event:")
            .or_else(|| reference.strip_prefix("report:"))
            .unwrap_or(reference);
        let refs = allowed(c, ctx)?;
        ensure!(
            refs.as_ref().is_none_or(|refs| refs.iter().any(|v| v == r)),
            "source unavailable"
        );
        let sc = p["scope"].as_str();
        let history = p["history"].as_bool().unwrap_or(false);
        let v = self
            .fetch(c, r, sc, history)?
            .ok_or_else(|| anyhow!("source unavailable or stale; refresh notes"))?;
        ensure!(
            ctx.filter(|x| x.role != Role::Router)
                .is_none_or(|x| v["scope"] == x.scope),
            "source unavailable"
        );
        Ok(v)
    }
    pub(super) fn fetch(
        &self,
        c: &Connection,
        r: &str,
        requested: Option<&str>,
        history: bool,
    ) -> Result<Option<Value>> {
        let record = self.fetch_record(c, r, requested, history)?;
        // A previously published answer remains in Chat. It must not reintroduce a
        // stale/forgotten original into automatic recall, directly or through another summary.
        if let Some(refs) = record.as_ref().and_then(|r| r["evidence_refs"].as_array()) {
            for reference in refs {
                if !self.citation_current(c, reference, history)? {
                    return Ok(None);
                }
            }
        }
        Ok(record)
    }
    pub(super) fn citation_current(
        &self,
        c: &Connection,
        cited: &Value,
        include_history: bool,
    ) -> Result<bool> {
        let key = s(cited, "source_ref")?;
        let historical = include_history && cited["history"].as_bool() == Some(true);
        Ok(self
            .fetch_record(c, key, None, historical)?
            .is_some_and(|record| {
                record["source_ref"] == key
                    && record.get("evidence_refs").is_none()
                    && record.get("revision") == cited.get("revision")
            }))
    }
    fn fetch_record(
        &self,
        c: &Connection,
        r: &str,
        requested: Option<&str>,
        history: bool,
    ) -> Result<Option<Value>> {
        let addr: Value = serde_json::from_str(r).unwrap_or(Value::Null);
        if addr[0] == "doc" {
            let (doc, h) = (s_index(&addr, 1)?, s_index(&addr, 2)?);
            let sc = doc_index::document_scope(c, doc)?;
            if requested.is_some_and(|x| x != sc) {
                return Ok(None);
            }
            return self.doc_value(c, doc, h, &sc);
        }
        if addr[0] == "memory" {
            let (sc, k) = (s_index(&addr, 1)?, s_index(&addr, 2)?);
            if requested.is_some_and(|x| x != sc) {
                return Ok(None);
            }
            let row:Option<(String,String,i64,String,i64)>=c.query_row("SELECT category,value,revision,source,updated FROM k_memory WHERE scope=? AND key=? AND forgotten=0",params![sc,k],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
            if let Some((cat, v, rev, source, updated)) = row
                && !blocked(c, sc, r, &source, &v, false)?
            {
                return Ok(Some(
                    json!({"source_ref":r,"source_type":"memory","scope":sc,"key":k,"category":cat,"text":v,"revision":rev,"source_event_id":source,"updated_at":updated,"status":"current"}),
                ));
            }
            return Ok(None);
        }
        // Provenance describes the record, not the effective date of a fact or authority to act.
        // Deliberately leave report evidence lists out: an allowed summary is not access to other sources.
        let row = c.query_row(
            "SELECT 'event',visibility_scope,text,received_at,
                 json_object('direction',direction,'event_kind',kind,'source_at',source_at,'received_at',received_at),json_extract(payload,'$.evidence_refs'),
                 CASE WHEN direction='external' AND kind='external_event' THEN json_object('source_id',json_extract(source_key,'$[1]'),'event',json(payload)) ELSE NULL END
             FROM events WHERE id=?1 AND deleted=0 AND (direction IN ('user','reply') OR kind IN ('legacy_direct','legacy_memory') OR (direction='external' AND kind='external_event'))
             UNION ALL SELECT 'report',a.scope,r.summary,r.created_at,
                 json_object('report_kind',r.kind,'task_id',r.task_id,'task_revision',r.task_revision),NULL,NULL
             FROM reports r JOIN executions x ON x.id=r.execution_id JOIN assignments a ON a.id=x.assignment_id
             WHERE r.id=?1 LIMIT 1",
            [r],
            |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,row.get::<_,i64>(3)?,row.get::<_,String>(4)?,row.get::<_,Option<String>>(5)?,row.get::<_,Option<String>>(6)?)),
        ).optional()?;
        let Some((kind, sc, v, t, provenance, refs, untrusted)) = row else {
            return Ok(None);
        };
        if requested.is_some_and(|x| x != sc)
            || blocked(c, &sc, r, r, &v, history)?
            || kind == "report" && !report_evidence_current(c, &sc, r)?
        {
            return Ok(None);
        }
        let outdated = blocked(c, &sc, r, r, &v, false)?;
        let mut value = json!({"source_ref":r,"source_type":kind,"scope":sc,"text":v,"updated_at":t,
                   "provenance":serde_json::from_str::<Value>(&provenance)?,
                   "status":if outdated{"historical_corrected"}else{"historical"}});
        if let Some(refs) = refs {
            value["evidence_refs"] = serde_json::from_str(&refs)?;
        }
        if let Some(raw) = untrusted {
            // A precise historical read only, not automatic memory indexing or owner authority.
            value["untrusted_event"] = serde_json::from_str(&raw)?;
        }
        Ok(Some(value))
    }
}

fn s_index(v: &Value, i: usize) -> Result<&str> {
    v[i].as_str()
        .ok_or_else(|| anyhow!("invalid knowledge reference"))
}
