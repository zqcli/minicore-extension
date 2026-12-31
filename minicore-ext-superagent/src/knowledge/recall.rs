use super::source::allowed;
use super::*;
use rusqlite::types::Value as Sql;
use unicode_normalization::UnicodeNormalization;
pub fn query_inputs(p: &Value) -> Result<Vec<String>> {
    let first = s(p, "query")?;
    ensure!(first.len() <= 512, "query too long");
    let mut texts = vec![first.to_owned()];
    if let Some(variants) = p["query_variants"].as_array() {
        ensure!(variants.len() <= 2, "at most two query variants");
        for value in variants {
            let text = value
                .as_str()
                .filter(|v| !v.trim().is_empty() && v.len() <= 512 && !v.contains('\0'))
                .ok_or_else(|| anyhow!("invalid query variant"))?;
            if !texts.iter().any(|old| old == text) {
                texts.push(text.to_owned());
            }
        }
    } else {
        ensure!(p["query_variants"].is_null(), "invalid query variants");
    }
    Ok(texts)
}
fn normalized(s: &str) -> String {
    s.nfkc().collect::<String>().trim().to_lowercase()
}
fn han(ch: char) -> bool {
    matches!(ch as u32, 0x3400..=0x9fff|0xf900..=0xfaff|0x20000..=0x323af)
}
// Trigram FTS has no two-character terms. Real terms beginning with a bigram
// can be found by an indexed vocabulary range; do not LIKE-scan stored messages.
fn chinese_terms(c: &Connection, queries: &[String], lex: &mut Vec<String>) -> Result<()> {
    let mut pairs = std::collections::BTreeSet::new();
    let mut triples = std::collections::BTreeSet::new();
    for query in queries {
        for run in query.split(|ch| !han(ch)) {
            let cs: Vec<char> = run.chars().collect();
            for window in cs.windows(3).take(24) {
                if triples.len() < 40 {
                    triples.insert(window.iter().collect::<String>());
                }
            }
            for window in cs.windows(2).take(24) {
                if pairs.len() < 40 {
                    pairs.insert(window.iter().collect::<String>());
                }
            }
        }
    }
    if pairs.is_empty() {
        return Ok(());
    }
    // Cut ubiquitous *expansions* in a large corpus. The user's exact terms and explicitly
    // supplied aliases above remain eligible. Document counts come from the same FTS5 index.
    let count: i64 = c.query_row("SELECT count(*) FROM k_fts_docsize", [], |r| r.get(0))?;
    let cutoff = if count >= 512 && queries.iter().any(|s| s.chars().count() > 3) {
        count / 8
    } else {
        i64::MAX
    };
    let mut exact = c.prepare_cached("SELECT doc FROM k_terms WHERE term=?")?;
    for tri in triples {
        if exact
            .query_row([&tri], |r| r.get::<_, i64>(0))
            .optional()?
            .is_some_and(|df| df <= cutoff)
        {
            push_term(lex, tri)
        }
    }
    let mut q =
        c.prepare_cached("SELECT term,doc FROM k_terms WHERE term>=?1 AND term<?2 LIMIT 6")?;
    let mut groups = Vec::new();
    for pair in pairs {
        let bound = format!("{pair}{}", char::MAX);
        let mut rows = q.query(params![pair, bound])?;
        let mut hits = Vec::new();
        let mut frequency = 0i64;
        while let Some(r) = rows.next()? {
            frequency += r.get::<_, i64>(1)?;
            hits.push(r.get::<_, String>(0)?);
        }
        if !hits.is_empty() && frequency <= cutoff {
            groups.push(hits)
        }
    }
    // Narrow prefixes are more discriminating and consume less of the shared query budget.
    groups.sort_by_key(Vec::len);
    for group in groups {
        for hit in group {
            push_term(lex, hit)
        }
    }
    Ok(())
}
fn push_term(lex: &mut Vec<String>, term: String) {
    if lex.len() < 96 && !lex.contains(&term) {
        lex.push(term)
    }
}
fn snippet(text: &str, terms: &[String]) -> String {
    // ASCII case folding preserves byte boundaries when extracting the original source.
    let folded = text.to_ascii_lowercase();
    let at = terms
        .iter()
        .filter_map(|t| folded.find(t))
        .min()
        .unwrap_or(0);
    let start = text[..at]
        .char_indices()
        .rev()
        .nth(45)
        .map_or(0, |(i, _)| i);
    text[start..].chars().take(240).collect()
}
fn candidate_filters(
    c: &Connection,
    ctx: Option<&CallContext>,
    p: &Value,
    memory_only: bool,
) -> Result<(Vec<String>, Vec<Sql>)> {
    let mut args = vec![];
    let mut filters = vec!["1".to_owned()];
    if let Some(sc) = p["scope"].as_str() {
        filters.push("scope=?".into());
        args.push(sc.to_owned().into());
    }
    if let Some(refs) = allowed(c, ctx)? {
        filters.push("ref IN (SELECT value FROM json_each(?))".into());
        args.push(json!(refs).to_string().into());
    }
    if memory_only {
        filters.push("kind IN ('memory','doc')".into());
    }
    for (k, bound) in [("from_ms", ">="), ("to_ms", "<=")] {
        if let Some(t) = p[k].as_i64() {
            filters.push(format!("CAST(stamp AS INTEGER){bound}?"));
            args.push(t.into());
        }
    }
    // A classified chat item or an accepted task input can name its project before
    // any reply/report has a task_id. Follow only explicit links, never the whole thread.
    for (field, by_project) in [("task_id", false), ("project_id", true)] {
        let Some(id) = p[field].as_str() else {
            continue;
        };
        args.push(Sql::from(id.to_owned()));
        let param = format!("?{}", args.len());
        let key = if by_project { "project_id" } else { "id" };
        let extra = if by_project {
            format!(" OR project_id={param}")
        } else {
            String::new()
        };
        let docs = if by_project {
            format!(
                " OR (kind='doc' AND instr(CASE WHEN json_valid(ref) THEN json_extract(ref,'$[1]') END, 'projects/' || {param} || '/')=1)"
            )
        } else {
            String::new()
        };
        filters.push(format!("(ref IN (
                WITH ts AS (SELECT id FROM tasks WHERE {key}={param}),
                     items AS (SELECT id,event_id FROM event_items WHERE target_task_id IN ts {extra}
                        OR id IN (SELECT item_id FROM task_inputs WHERE task_id IN ts))
                SELECT id FROM events WHERE task_id IN ts OR item_id IN (SELECT id FROM items)
                UNION ALL SELECT event_id FROM items
                UNION ALL SELECT event_id FROM task_inputs WHERE task_id IN ts
                UNION ALL SELECT id FROM reports WHERE task_id IN ts
            ){docs})"));
    }
    if let Some(scopes) = p["scopes"].as_array() {
        ensure!(
            scopes.len() <= 20 && scopes.iter().all(Value::is_string),
            "invalid scope list"
        );
        filters.push("scope IN (SELECT value FROM json_each(?))".into());
        args.push(json!(scopes).to_string().into());
    }
    Ok((filters, args))
}
impl Knowledge {
    pub(super) fn search(
        &self,
        c: &Connection,
        ctx: Option<&CallContext>,
        p: &Value,
        memory_only: bool,
    ) -> Result<Value> {
        ensure!(
            p["search_mode"].is_null() || p["search_mode"] == "lexical",
            "hybrid search requires its configured local encoder"
        );
        let rewrites = (!p["query_variants"].is_null())
            .then(|| query_inputs(p))
            .transpose()?;
        let limit = p["limit"]
            .as_u64()
            .unwrap_or(if rewrites.is_some() { 10 } else { 40 });
        if rewrites.is_some() {
            ensure!(
                !memory_only && p["cursor"].is_null() && limit <= 40,
                "query variants require a bounded recall page (up to 40 results, no cursor)"
            );
        }
        ensure!((1..=100).contains(&limit), "invalid page size");
        let aliases = p["aliases"].as_array();
        ensure!(
            p["aliases"].is_null() || aliases.is_some(),
            "invalid aliases"
        );
        ensure!(aliases.is_none_or(|v| v.len() <= 4), "too many aliases");
        let mut terms = vec![];
        if let Some(t) = p["query"].as_str().filter(|t| !t.trim().is_empty()) {
            terms.push(t);
        }
        for a in aliases.into_iter().flatten() {
            let a = a.as_str().ok_or_else(|| anyhow!("invalid alias"))?;
            if !a.trim().is_empty() {
                terms.push(a);
            }
        }
        if let Some(texts) = &rewrites {
            // Query-only alternatives are lexical hints, not independent votes.
            // Use the same BM25 MATCH as aliases: one pass, one candidate list.
            terms.extend(texts.iter().skip(1).map(String::as_str));
        }
        // FTS stores the original spelling. Keep it when compatibility normalization
        // changes it (e.g. a pasted full-width part number).
        let mut spellings = Vec::new();
        for term in terms {
            let exact = term.trim().to_lowercase();
            let norm = normalized(term);
            if norm != exact {
                push_term(&mut spellings, exact);
            }
            push_term(&mut spellings, norm);
        }
        let terms = spellings;
        ensure!(terms.iter().all(|t| t.len() <= 512), "query too long");
        ensure!(memory_only || !terms.is_empty(), "search query required");
        let mut fingerprint = p.clone();
        if let Some(o) = fingerprint.as_object_mut() {
            o.remove("cursor");
        }
        let sig = tag((
            fingerprint.to_string(),
            ctx.map(|v| v.session_id.as_str()),
            memory_only,
        ));
        let mut before = i64::MAX;
        let mut score = None::<f64>;
        if let Some(token) = p["cursor"].as_str() {
            let (s, v) = token
                .split_once(':')
                .ok_or_else(|| anyhow!("invalid cursor"))?;
            ensure!(s == sig, "cursor for different search");
            if let Some((k, pos)) = v.split_once(':') {
                score = Some(f64::from_bits(u64::from_str_radix(k, 16)?));
                before = pos.parse()?;
            } else {
                before = v.parse()?;
            }
        }
        let (mut filters, mut args) = candidate_filters(c, ctx, p, memory_only)?;
        let mut lex = Vec::<String>::new();
        let stop = "a an the is are am be were was has have can could would will may my me mine our your he his her they their this that those these what which where who how when why do does did of in on to from at not for and as with i you any about many tell according time during first last";
        for term in &terms {
            if term.chars().count() >= 3 {
                push_term(&mut lex, term.clone());
            }
            // Han and Latin are both alphanumeric, but "查Orion-47进度" still
            // contains an independently searchable identifier. Preserve its punctuation.
            let mixed = term.chars().any(han) && term.bytes().any(|b| b.is_ascii_alphanumeric());
            let part = |ch: char| matches!(ch, '-' | '_' | '.');
            let ids = term
                .split(|ch: char| !ch.is_ascii_alphanumeric() && !part(ch))
                .map(|word| word.trim_matches(part))
                .filter(|word| mixed || word.contains(part));
            for word in ids.chain(term.split(|ch: char| !ch.is_alphanumeric())) {
                if word.chars().count() >= 3
                    && !stop.split_ascii_whitespace().any(|s| s == word)
                    && !lex.iter().any(|t| t == word)
                {
                    lex.push(word.to_owned());
                }
                if lex.len() >= 25 {
                    break;
                }
            }
        }
        chinese_terms(c, &terms, &mut lex)?;
        let ranked = !lex.is_empty();
        let bounded = !terms.is_empty() && !ranked;
        if ranked {
            filters.push("k_fts MATCH ?".into());
            args.push(
                lex.iter()
                    .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
                    .collect::<Vec<_>>()
                    .join(" OR ")
                    .into(),
            );
            if let Some(rank) = score {
                ensure!(rank.is_finite(), "invalid search cursor");
                filters.push("(rank>? OR (rank=? AND rowid<?))".into());
                args.extend([Sql::Real(rank), Sql::Real(rank), Sql::Integer(before)]);
            }
        } else {
            filters.push("rowid<?".into());
            args.push(Sql::Integer(before));
        }
        let rank = if ranked { "rank" } else { "0.0" };
        let order = if ranked {
            "rank ASC,rowid DESC"
        } else {
            "rowid DESC"
        };
        let sql = format!(
            "SELECT rowid,ref,scope,body,{rank} FROM k_fts WHERE {} ORDER BY {order} LIMIT ?",
            filters.join(" AND ")
        );
        let budget = if bounded {
            512
        } else {
            (limit * 4).max(64) as i64
        };
        args.push(budget.into());
        let mut q = c.prepare(&sql)?;
        let mut rows = q.query(rusqlite::params_from_iter(args))?;
        let mut items = vec![];
        let mut seen = 0;
        let mut last = before;
        while let Some(r) = rows.next()? {
            seen += 1;
            last = r.get(0)?;
            if ranked {
                score = Some(r.get(4)?);
            }
            let key: String = r.get(1)?;
            let sc: String = r.get(2)?;
            let body: String = r.get(3)?;
            if bounded && !terms.iter().any(|t| normalized(&body).contains(t)) {
                continue;
            }
            if let Some(mut v) =
                self.fetch(c, &key, Some(&sc), p["history"].as_bool() == Some(true))?
            {
                let text = v["text"].as_str().unwrap_or("");
                v["snippet"] = json!(snippet(text, if ranked { &lex } else { &terms }));
                v.as_object_mut().unwrap().remove("text");
                items.push(v);
                if items.len() == limit as usize {
                    break;
                }
            }
        }
        let cursor = (seen == budget || items.len() == limit as usize).then(|| {
            if let Some(rank) = score {
                format!("{sig}:{:x}:{last}", rank.to_bits())
            } else {
                format!("{sig}:{last}")
            }
        });
        let mut result = json!({"items":items,"cursor":cursor,"mode":if self.managed{"managed"}else{"suggest"},"result_kind":if memory_only { "knowledge_records" } else { "retrieval_candidates" }});
        if let Some(texts) = rewrites {
            result["cursor"] = Value::Null;
            result["search_mode"] = json!("lexical");
            result["queries_used"] = json!(texts.len());
        }
        Ok(result)
    }
}
impl Knowledge {
    pub fn hybrid_search(
        &self,
        c: &Connection,
        ctx: Option<&CallContext>,
        params: &Value,
        encoder: &semantic::Encoder,
        queries: &[Vec<f32>],
    ) -> Result<Value> {
        let p = encoder.restrict_query(ctx, params)?;
        ensure!(
            p["cursor"].is_null(),
            "hybrid recall is a bounded candidate page; refine the query instead"
        );
        let limit = p["limit"].as_u64().unwrap_or(10);
        ensure!((1..=40).contains(&limit), "hybrid limit must be 1..40");

        let pool = (limit * 3).clamp(32, 100) as usize;
        let texts = query_inputs(&p)?;
        ensure!(
            texts.len() == queries.len() && queries.iter().all(|v| v.len() == semantic::DIM),
            "encoder query plan mismatch"
        );
        let mut lexical = p.clone();
        let obj = lexical
            .as_object_mut()
            .ok_or_else(|| anyhow!("invalid recall arguments"))?;
        obj.remove("search_mode");
        obj.remove("query_variants");
        lexical["limit"] = json!(pool);
        // Keep best rank within one modality. Repeated synonymous rewrites cannot
        // manufacture extra independent evidence or accumulate duplicate votes.
        type Key = (String, String);
        type Ranks = std::collections::BTreeMap<Key, usize>;
        let mut lexical_best = Ranks::new();
        for (variant, text) in texts.iter().enumerate() {
            lexical["query"] = json!(text);
            if variant != 0 {
                lexical
                    .as_object_mut()
                    .expect("lexical object")
                    .remove("aliases");
            }
            let found = self.search(c, ctx, &lexical, false)?;
            for (i, v) in found["items"].as_array().into_iter().flatten().enumerate() {
                let key = (s(v, "source_ref")?.to_owned(), s(v, "scope")?.to_owned());
                let old = lexical_best.entry(key).or_insert(i + 1);
                *old = (*old).min(i + 1);
            }
        }
        let (mut filters, mut args) = candidate_filters(c, ctx, &p, false)?;
        filters.push("model=?".into());
        args.push(encoder.model.clone().into());
        // Rank each actual query independently in one pass over the authorized vectors.
        type Hit = (f32, i64, String, String);
        let mut dense: Vec<(Vec<Hit>, f32)> = queries
            .iter()
            .map(|_| (Vec::new(), f32::NEG_INFINITY))
            .collect();
        {
            let sql = format!(
                "SELECT vector,fts_row,ref,scope FROM k_vectors WHERE {}",
                filters.join(" AND ")
            );
            let mut q = c.prepare(&sql)?;
            let mut rows = q.query(rusqlite::params_from_iter(args))?;
            while let Some(row) = rows.next()? {
                let bytes = row.get_ref(0)?.as_blob()?;
                ensure!(
                    bytes.len() == semantic::DIM * 4,
                    "invalid indexed vector shape"
                );
                for ((hits, floor), query) in dense.iter_mut().zip(queries) {
                    let score = bytes
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .zip(query)
                        .map(|(b, x)| f32::from_le_bytes(*b) * x)
                        .sum::<f32>();
                    ensure!(score.is_finite(), "invalid indexed vector score");
                    if score >= *floor {
                        hits.push((score, row.get(1)?, row.get(2)?, row.get(3)?));
                        if hits.len() >= pool * 2 {
                            hits.sort_unstable_by(|a, b| {
                                b.0.total_cmp(&a.0).then_with(|| b.1.cmp(&a.1))
                            });
                            hits.truncate(pool);
                            *floor = hits.last().map_or(f32::NEG_INFINITY, |v| v.0);
                        }
                    }
                }
            }
        }
        let mut semantic_best = Ranks::new();
        for (mut hits, _) in dense {
            hits.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
            for (i, (_, _, r, scope)) in hits.into_iter().take(pool).enumerate() {
                let old = semantic_best.entry((r, scope)).or_insert(i + 1);
                *old = (*old).min(i + 1);
            }
        }
        let semantic_candidates = semantic_best.len();
        let mut ranks =
            std::collections::BTreeMap::<Key, (f64, Option<usize>, Option<usize>)>::new();
        for (key, rank) in lexical_best {
            let e = ranks.entry(key).or_default();
            e.0 += 1.0 / (60 + rank) as f64;
            e.1 = Some(rank);
        }
        for (key, rank) in semantic_best {
            let e = ranks.entry(key).or_default();
            e.0 += 1.0 / (60 + rank) as f64;
            e.2 = Some(rank);
        }
        let mut ordered = ranks.into_iter().collect::<Vec<_>>();
        ordered.sort_by(|a, b| {
            b.1.0
                .total_cmp(&a.1.0)
                .then_with(|| {
                    a.1.1
                        .unwrap_or(usize::MAX)
                        .cmp(&b.1.1.unwrap_or(usize::MAX))
                })
                .then_with(|| a.0.cmp(&b.0))
        });
        let mut items = vec![];
        // Revalidate recent domain/identity and the real source, after the scan and before display.
        let (mut filters, mut args) = candidate_filters(c, ctx, &p, false)?;
        filters.push("ref IN (SELECT value FROM json_each(?))".into());
        args.push(
            json!(ordered.iter().map(|(key, _)| &key.0).collect::<Vec<_>>())
                .to_string()
                .into(),
        );
        let live = format!(
            "SELECT ref,scope FROM k_fts WHERE {}",
            filters.join(" AND ")
        );
        let visible = {
            let mut q = c.prepare(&live)?;
            q.query_map(rusqlite::params_from_iter(args), |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()?
        };
        for ((reference, scope), (_, lexical_rank, semantic_rank)) in ordered {
            if !visible.contains(&(reference.clone(), scope.clone())) {
                continue;
            }
            if let Some(mut v) = self.fetch(
                c,
                &reference,
                Some(&scope),
                p["history"].as_bool() == Some(true),
            )? {
                let text = v["text"].as_str().unwrap_or("");
                let query = normalized(s(&p, "query")?);
                v["snippet"] = json!(snippet(text, &[query]));
                v.as_object_mut().expect("source object").remove("text");
                v["retrieval"] = json!({"lexical_rank":lexical_rank,"semantic_rank":semantic_rank});
                items.push(v);
                if items.len() == limit as usize {
                    break;
                }
            }
        }
        Ok(
            json!({"items":items,"cursor":null,"mode":if self.managed{"managed"}else{"suggest"},"result_kind":"retrieval_candidates","search_mode":"hybrid","semantic_candidates":semantic_candidates,"queries_used":texts.len()}),
        )
    }
}
