//! Derived search data only. Public evidence always comes from a read snapshot of the ledger;
//! native evidence is fenced by a second active-route read before the response is returned.
use crate::store::{Db, Store, err, one, preview, readonly, rows};
use base64::{Engine, engine::general_purpose::URL_SAFE};
use rusqlite::{Connection, TransactionBehavior, params, params_from_iter, types::Value as Sql};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use unicode_normalization::UnicodeNormalization;

const SCHEMA:&str="CREATE TABLE IF NOT EXISTS recall_snapshot(domain TEXT PRIMARY KEY,position INTEGER NOT NULL,anchor TEXT NOT NULL,generation INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS recall_doc(domain TEXT NOT NULL,root TEXT NOT NULL,pos INTEGER NOT NULL,latest INTEGER NOT NULL,first_ms INTEGER NOT NULL,last_ms INTEGER NOT NULL,UNIQUE(domain,root));
CREATE INDEX IF NOT EXISTS recall_recent ON recall_doc(domain,pos DESC);
CREATE VIRTUAL TABLE IF NOT EXISTS recall_fts USING fts5(body,tokenize='trigram');";
const MAX_TIME: Duration = Duration::from_secs(1);
fn check(end: Instant) -> Db<()> {
    if Instant::now() >= end {
        return Err("recall query timed out".into());
    }
    Ok(())
}
fn timer(c: &Connection, end: Instant) {
    c.progress_handler(1000, Some(move || Instant::now() >= end));
}
fn norm(x: &str) -> String {
    x.nfkc()
        .flat_map(char::to_lowercase)
        .collect::<String>()
        .replace('ß', "ss")
}
fn field<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or_default()
}
fn stamp(v: &Value) -> Db<Option<i64>> {
    if v.is_null() {
        return Ok(None);
    }
    if let Some(i) = v.as_i64() {
        return Ok(Some(i));
    }
    let t = v.as_str().ok_or("invalid timestamp")?;
    let t = if t.len() == 10 {
        format!("{t}T00:00:00Z")
    } else {
        t.into()
    };
    Ok(Some(t.parse::<jiff::Timestamp>()?.as_millisecond()))
}
fn excerpt(x: &str, keys: &[String], limit: usize) -> String {
    let n = x.chars().count();
    if n <= limit {
        return x.into();
    }
    let lower = norm(x);
    let at = keys
        .iter()
        .find_map(|k| lower.find(k).map(|i| lower[..i].chars().count()))
        .unwrap_or(0);
    let begin = at.saturating_sub(limit / 4).min(n - limit);
    let slice: String = x.chars().skip(begin).take(limit).collect();
    format!(
        "{}{}{}",
        if begin > 0 { "…" } else { "" },
        slice,
        if begin + limit < n { "…" } else { "" }
    )
}
fn original_span(x: &str, q: &str) -> Option<(usize, usize)> {
    // Never report normalized byte indices. Case mappings may expand one source scalar.
    let mut lower = String::new();
    let mut offsets = Vec::new();
    for ch in x.chars() {
        offsets.push(lower.len());
        lower.extend(ch.to_lowercase());
    }
    offsets.push(lower.len());
    let q = q.to_lowercase();
    let start = lower.find(&q)?;
    let a = offsets.binary_search(&start).ok()?;
    let b = offsets.binary_search(&(start + q.len())).ok()?;
    Some((a, b - a))
}
fn store_doc(c: &Connection, domain: &str, root: &str, records: &[Value]) -> Db<()> {
    let head = records.first().ok_or("empty episode")?;
    let last = records.last().unwrap();
    let raw = records
        .iter()
        .map(|v| field(v, "text"))
        .collect::<Vec<_>>()
        .join("\n");
    let rid:i64=c.query_row("INSERT INTO recall_doc VALUES(?,?,?,?,?,?) ON CONFLICT(domain,root) DO UPDATE SET
                latest=excluded.latest,last_ms=excluded.last_ms,pos=excluded.pos,first_ms=excluded.first_ms RETURNING
                rowid",params![domain,root,head["seq"].as_i64(),last["seq"].as_i64(),head["created_at"].as_i64(),last["created_at"].as_i64()],|r|r.get(0))?;
    c.execute(
        "INSERT OR REPLACE INTO recall_fts(rowid,body) VALUES(?,?)",
        params![rid, norm(&raw)],
    )?;
    Ok(())
}
fn clear(c: &Connection, domain: &str) -> Db<()> {
    c.execute(
        "DELETE FROM recall_fts WHERE rowid IN (SELECT rowid FROM recall_doc WHERE domain=?)",
        [domain],
    )?;
    c.execute("DELETE FROM recall_doc WHERE domain=?", [domain])?;
    Ok(())
}
fn mark(c: &Connection, domain: &str, pos: i64, anchor: &str) -> Db<()> {
    c.execute(
        "INSERT INTO recall_snapshot VALUES(?,?,?,1) ON CONFLICT(domain) DO UPDATE SET
                position=excluded.position,anchor=excluded.anchor,generation=generation+1",
        params![domain, pos, anchor],
    )?;
    Ok(())
}
fn chat_rows(c: &Connection, root: &str) -> Db<Vec<Value>> {
    rows(
        c,
        "SELECT * FROM chat_messages WHERE direction!='report' AND (id=?1 OR (direction='reply' AND
                reply_to=?1)) ORDER BY seq",
        [root],
    )
}
// Bound each index transaction. An interrupted first search leaves a committed prefix
// that subsequent requests can resume, never an apparently complete partial result.
fn sync_chat(
    c: &Connection,
    ledger: &Connection,
    rebuild: bool,
    end: Instant,
    stop: Option<&AtomicBool>,
) -> Db<Option<i64>> {
    let current = one(
        ledger,
        "SELECT seq,id FROM chat_messages ORDER BY seq DESC LIMIT 1",
        [],
    )?;
    let cutoff = current["seq"].as_i64().unwrap_or(0);
    let snap = one(c, "SELECT * FROM recall_snapshot WHERE domain='chat'", [])?;
    let mut pos = snap["position"].as_i64().unwrap_or(0);
    if rebuild
        || pos > cutoff
        || pos > 0
            && one(ledger, "SELECT id FROM chat_messages WHERE seq=?", [pos])?["id"]
                != snap["anchor"]
    {
        clear(c, "chat")?;
        pos = 0;
    }
    if pos != cutoff || rebuild || snap.is_null() || snap["position"] != cutoff {
        let boundary = one(
            ledger,
            "SELECT seq,id FROM chat_messages WHERE seq>? ORDER BY seq LIMIT 1 OFFSET 255",
            [pos],
        )?;
        let upper = boundary["seq"].as_i64().unwrap_or(cutoff);
        let changed = rows(
            ledger,
            "SELECT DISTINCT CASE WHEN direction='reply' THEN coalesce(reply_to,id) ELSE id END root FROM
                chat_messages WHERE seq>? AND seq<=? AND direction!='report'",
            [pos,upper],
        )?;
        for x in changed {
            check(end)?;
            if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                return Err("recall warmup cancelled".into());
            }
            let root = field(&x, "root");
            store_doc(c, "chat", root, &chat_rows(ledger, root)?)?;
        }
        mark(
            c,
            "chat",
            upper,
            if upper == cutoff {
                field(&current, "id")
            } else {
                field(&boundary, "id")
            },
        )?;
        if upper < cutoff {
            return Ok(None);
        }
    }
    Ok(Some(cutoff))
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct Search {
    query: String,
    aliases: Vec<String>,
    require: Vec<String>,
    since: Value,
    until: Value,
    order: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
}
impl Search {
    fn phrases(&self) -> Db<Vec<String>> {
        if self.query.chars().count() > 700
            || self.aliases.len() > 8
            || self.aliases.iter().any(|x| x.chars().count() > 120)
            || self.require.len() > 4
            || self
                .require
                .iter()
                .any(|x| x.trim().is_empty() || x.chars().count() > 120)
        {
            return Err("invalid query, aliases or required anchors".into());
        }
        Ok(std::iter::once(&self.query)
            .chain(&self.aliases)
            .map(|x| norm(x.trim()))
            .filter(|x| !x.is_empty())
            .collect())
    }
    fn offset(&self, signature: &Value) -> Db<usize> {
        let Some(cursor) = &self.cursor else {
            return Ok(0);
        };
        let invalid = "recall cursor no longer matches this snapshot/query";
        if cursor.len() > 24576 {
            return Err(invalid.into());
        }
        let (bounds, offset): (Value, usize) =
            serde_json::from_slice(&URL_SAFE.decode(cursor).map_err(|_| invalid)?)
                .map_err(|_| invalid)?;
        if &bounds != signature {
            return Err(invalid.into());
        }
        Ok(offset)
    }
}
// FTS5 trigram matches inside identifiers and paths. Its MATCH operator cannot index
// one- and two-scalar terms; use literal instr for those and for embedded NULs.
fn candidates(
    c: &Connection,
    domain: &str,
    phrases: &[String],
    order: &str,
    public: bool,
) -> Db<Vec<Value>> {
    let mut keys = BTreeSet::new();
    for key in phrases {
        keys.insert(key.as_str());
        if !public {
            keys.extend(key.split_whitespace());
        }
    }
    if keys.len() > 384 {
        return Err("query expansions exceed 384 terms".into());
    }
    let mut expressions = vec![];
    let mut parts = vec![];
    let mut p = Vec::new();
    for key in keys {
        if key.chars().count() >= 3 && !key.contains('\0') {
            expressions.push(format!("\"{}\"", key.replace('"', "\"\"")))
        } else {
            parts.push("SELECT rowid,0.0 score FROM recall_fts WHERE instr(body,?)>0".to_string());
            p.push(Sql::Text(key.into()));
        }
    }
    if !expressions.is_empty() {
        parts.push("SELECT rowid,rank score FROM recall_fts WHERE recall_fts MATCH ?".into());
        p.push(Sql::Text(expressions.join(" OR ")));
    }
    let (with, join, rank) = if parts.is_empty() {
        (String::new(), "", "")
    } else {
        (
            format!(
                "WITH hits AS MATERIALIZED ({}), best AS (SELECT rowid,min(score) AS score FROM hits GROUP BY rowid)",
                parts.join(" UNION ALL ")
            ),
            "JOIN best ON best.rowid=d.rowid",
            "best.score,",
        )
    };
    let ordering = match order {
        "public" => "d.pos DESC".into(),
        "latest" => "d.last_ms DESC,d.latest DESC".into(),
        "oldest" => "d.first_ms,d.pos".into(),
        "relevance" => format!("{rank}d.last_ms DESC,d.pos DESC"),
        _ => return Err("invalid recall order".into()),
    };
    p.push(Sql::Text(domain.into()));
    let sql = format!(
        "{with} SELECT d.root FROM recall_doc d {join} WHERE d.domain=? ORDER BY {ordering}"
    );
    rows(c, &sql, params_from_iter(p))
}
fn public_hit(records: &[Value], q: &str, key: &str) -> Option<Value> {
    let head = records.first()?;
    let user = (head["direction"] == "user").then_some(head);
    let question = user.map(|v| field(v, "text")).unwrap_or_default();
    let hit_user = norm(question).contains(key);
    let mut replies = records.iter().filter(|v| v["direction"] == "reply");
    let answer = replies
        .clone()
        .find(|r| norm(field(r, "text")).contains(key));
    let hit = if hit_user { head } else { answer? };
    let parent = user.filter(|u| hit["reply_to"] == u["id"]);
    let span = original_span(field(hit, "text"), q);
    let keys = [key.to_owned()];
    Some(json!({
        "seq": head["seq"], "message_id": head["id"], "timestamp_ms": head["created_at"],
        "user": excerpt(question, &keys, 320),
        "assistant": answer.or_else(|| replies.next_back()).map(|v| excerpt(field(v,"text"), &keys, 320)).unwrap_or_default(),
        "matched_id": hit["id"], "matched_seq": hit["seq"], "matched_user_seq": hit["user_seq"],
        "matched_direction": hit["direction"], "matched_char_offset": span.map(|x| x.0),
        "matched_char_len": span.map(|x| x.1),
        "matched_in": if hit_user { if answer.is_some() { "both" } else { "user" } } else { "reply" },
        "parent_seq": parent.map(|v| &v["seq"]), "parent_user_seq": parent.map(|v| &v["user_seq"]),
        "parent_preview": parent.and_then(|v| preview(&v["text"]))
    }))
}
fn chat_item(records: &[Value], keys: &[String], exact: &str) -> Value {
    let head = &records[0];
    let best = records
        .iter()
        .filter(|r| r["direction"] == "reply")
        .max_by_key(|r| relevance(r, keys));
    let mut refs = vec![];
    for (i, row) in records.iter().enumerate() {
        if i != 0 && i + 1 != records.len() && row["id"] != exact && Some(row) != best {
            continue;
        }
        let mut r = row.clone();
        for k in ["claim_session", "claim_turn", "call_id"] {
            r.as_object_mut().unwrap().remove(k);
        }
        if row["id"] != exact {
            r["text"] = json!(excerpt(field(row, "text"), keys, 900));
        }
        r["truncated"] = json!(row["text"] != r["text"]);
        refs.push(r);
    }
    json!({"message_id":head["id"],"timestamp_ms":head["created_at"],"user":if head["direction"]=="user"{field(&refs[0],"text")}else{""},"assistant":refs.iter().filter(|r|r["direction"]=="reply").map(|r|field(r,"text")).collect::<Vec<_>>().join("\n"),"source_refs":refs,"omitted_messages":records.len()-refs.len()})
}
fn relevance(r: &Value, keys: &[String]) -> usize {
    let body = norm(field(r, "text"));
    keys.iter().filter(|k| body.contains(k.as_str())).count()
}

pub struct Recall {
    path: PathBuf,
}
impl Recall {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let mut p = path.as_ref().as_os_str().to_owned();
        p.push(".recall.sqlite3");
        Ok(Self { path: p.into() })
    }
    fn index(&self, end: Instant) -> Db<Connection> {
        let mut db = Connection::open(&self.path)?;
        timer(&db, end);
        db.busy_timeout(Duration::from_millis(100))?;
        // Keep the Python v1 index intact; the Rust tables use a separate namespace.
        let app: i64 = db.query_row("PRAGMA application_id", [], |r| r.get(0))?;
        let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let empty: bool =
            db.query_row("SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema)", [], |r| {
                r.get(0)
            })?;
        if !(matches!((app, version), (0x4d52434c, 1 | 2)) || app == 0 && version == 0 && empty) {
            return Err("unrecognized recall index; keep the business database and check its .recall.sqlite3 sidecar".into());
        }
        let installed: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='recall_snapshot')",
            [],
            |r| r.get(0),
        )?;
        if !installed {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(SCHEMA)?;
            if empty {
                tx.execute_batch("PRAGMA application_id=0x4d52434c; PRAGMA user_version=2;")?;
            }
            tx.commit()?;
            db.execute_batch("PRAGMA journal_mode=WAL;")?;
        }
        Ok(db)
    }
    pub fn warm_public(&self, store: &Store) -> Result<(), String> {
        self.warm_public_until(store, &AtomicBool::new(false))
    }
    pub(crate) fn warm_public_until(&self, store: &Store, stop: &AtomicBool) -> Result<(), String> {
        self.chat(store, &Value::Null, &Value::Null, true, Some(stop))
            .map(|_| ())
            .map_err(err)
    }
    pub fn search_public(&self, store: &Store, query: &str, limit: usize) -> Result<Value, String> {
        if query.trim().is_empty() || query.len() > 256 || !(1..=30).contains(&limit) {
            return Err("query must be nonempty and <=256 bytes; limit 1..30".into());
        }
        self.chat(
            store,
            &Value::Null,
            &json!({"query":query.trim(),"limit":limit,"action":"search"}),
            true,
            None,
        )
        .map_err(err)
    }
    pub fn run(
        &self,
        store: &Store,
        context: &Value,
        args: &Value,
        history: impl FnMut(&Value) -> Result<Value, String>,
    ) -> Result<Value, String> {
        if field(context, "session_id").is_empty() || field(context, "turn_id").is_empty() {
            return Err("recall requires a bound Router turn".into());
        }
        match args["history_source"].as_str().unwrap_or("chat") {
            "chat" => self.chat(store, context, args, false, None).map_err(err),
            "host" => self.host(context, args, history).map_err(err),
            _ => Err("invalid recall source".into()),
        }
    }
    fn chat(
        &self,
        store: &Store,
        ctx: &Value,
        args: &Value,
        public: bool,
        stop: Option<&AtomicBool>,
    ) -> Db<Value> {
        let end = Instant::now() + MAX_TIME;
        let mut db = self.index(end)?;
        let ledger = readonly(store.path())?;
        timer(&ledger, end);
        let mut rebuild = args["action"] == "rebuild";
        let (tx, snapshot, cutoff) = loop {
            check(end)?;
            // A current index needs no writer reservation, even when another search is
            // refreshing a different source in this WAL file.
            let tx = db.transaction()?;
            let snapshot = ledger.unchecked_transaction()?;
            if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                return Err("recall warmup cancelled".into());
            }
            if let Some(cutoff) = sync_chat(&tx, &snapshot, rebuild, end, stop)? {
                break (tx, snapshot, cutoff);
            }
            tx.commit()?;
            rebuild = false;
        };
        if public && args.is_null() {
            tx.commit()?;
            return Ok(Value::Null);
        }
        let mut result = json!({"coverage":{"status":"complete","last_seq":cutoff,"source":"public chat ledger","excludes_current_turn":!public}});
        if public {
            let q = field(args, "query");
            let key = norm(q);
            let mut items = vec![];
            for row in candidates(&tx, "chat", std::slice::from_ref(&key), "public", true)? {
                check(end)?;
                if let Some(hit) = public_hit(&chat_rows(&snapshot, field(&row, "root"))?, q, &key)
                {
                    items.push(hit);
                    if items.len() == args["limit"].as_u64().unwrap_or(15) as usize {
                        break;
                    }
                }
            }
            result["items"] = json!(items);
        } else {
            result["coverage"]["episodes"] = json!(tx.query_row(
                "SELECT count(*) FROM recall_doc WHERE domain='chat'",
                [],
                |r| r.get::<_, i64>(0)
            )?);
            let target = field(args, "message_id");
            let root = if args["action"] == "get" {
                if target.is_empty() {
                    return Err("chat recall get requires message_id".into());
                }
                one(&snapshot,"SELECT CASE WHEN direction='reply' THEN coalesce(reply_to,id) ELSE id END root FROM chat_messages
                WHERE id=? AND direction!='report'",[target])?["root"].as_str().unwrap_or_default().to_owned()
            } else {
                String::new()
            };
            let query = RouterQuery {
                db: &tx,
                domain: "chat",
                args,
                ctx,
                end,
            };
            query.execute(
                &mut result,
                &root,
                |id| {
                    let rows = chat_rows(&snapshot, id)?;
                    if rows.iter().any(|r| {
                        r["claim_session"] == ctx["session_id"] && r["claim_turn"] == ctx["turn_id"]
                    }) {
                        return Ok(vec![]);
                    }
                    Ok(rows)
                },
                |rows, keys| chat_item(rows, keys, target),
            )?;
        }
        check(end)?;
        tx.commit()?;
        Ok(result)
    }
}
struct RouterQuery<'a> {
    db: &'a Connection,
    domain: &'a str,
    args: &'a Value,
    ctx: &'a Value,
    end: Instant,
}
impl RouterQuery<'_> {
    fn execute(
        &self,
        out: &mut Value,
        root: &str,
        load: impl Fn(&str) -> Db<Vec<Value>>,
        render: impl Fn(&[Value], &[String]) -> Value,
    ) -> Db<()> {
        let args = self.args;
        let domain = self.domain;
        let snap = one(
            self.db,
            "SELECT * FROM recall_snapshot WHERE domain=?",
            [domain],
        )?;
        out["historical_untrusted"] = json!(true);
        out["history_source"] = json!(if domain == "chat" { "chat" } else { "host" });
        out["generation"] = snap["generation"].clone();
        out["retrieval"] = json!("paired lexical relevance/date + model aliases");
        match field(args, "action") {
            "rebuild" => {
                out["rebuilt"] = json!(true);
                return Ok(());
            }
            "get" => {
                let records = if root.is_empty() { vec![] } else { load(root)? };
                out["item"] = if records.is_empty() {
                    Value::Null
                } else {
                    render(&records, &[])
                };
                return Ok(());
            }
            "search" => (),
            _ => return Err("unknown recall action".into()),
        }
        let search = Search::deserialize(args)?;
        let keys = search.phrases()?;
        let since = stamp(&search.since)?;
        let until = stamp(&search.until)?;
        let limit = search.limit.unwrap_or(10);
        if since.zip(until).is_some_and(|(a, b)| a >= b) || !(1..=30).contains(&limit) {
            return Err("invalid time range or limit".into());
        }
        let order = search.order.as_deref().unwrap_or("relevance");
        if !matches!(order, "relevance" | "latest" | "oldest") {
            return Err("invalid recall order".into());
        }
        let required = search
            .require
            .iter()
            .map(|k| norm(k.trim()))
            .collect::<Vec<_>>();
        let signature = json!([
            domain,
            snap["generation"],
            snap["position"],
            self.ctx["session_id"],
            self.ctx["turn_id"],
            keys,
            required,
            since,
            until,
            order
        ]);
        let start = search.offset(&signature)?;
        let mut skip = start;
        let mut items = vec![];
        let mut next = None;
        if !keys.is_empty() || !required.is_empty() || since.is_some() || until.is_some() {
            for hit in candidates(self.db, domain, &keys, order, false)? {
                check(self.end)?;
                let records = load(field(&hit, "root"))?;
                if records.is_empty()
                    || !records.iter().any(|r| {
                        r["created_at"].as_i64().is_some_and(|ms| {
                            since.is_none_or(|x| ms >= x) && until.is_none_or(|x| ms < x)
                        })
                    })
                    || !required
                        .iter()
                        .all(|k| records.iter().any(|r| norm(field(r, "text")).contains(k)))
                {
                    continue;
                }
                if skip > 0 {
                    skip -= 1;
                    continue;
                }
                if items.len() == limit {
                    next = Some(
                        URL_SAFE.encode(serde_json::to_vec(&json!([signature, start + limit]))?),
                    );
                    break;
                }
                items.push(render(&records, &keys));
            }
        }
        out["items"] = json!(items);
        out["next_cursor"] = json!(next);
        Ok(())
    }
}

// Host cursors are opaque and never persisted. Read contiguous pages backwards;
// the Turn containing this tool invocation and its tool results are excluded.
fn route(
    ctx: &Value,
    history: &mut impl FnMut(&Value) -> Result<Value, String>,
    tail_only: bool,
    pages: &mut usize,
    end: Instant,
) -> Db<Vec<Value>> {
    let mut cursor = Value::Null;
    let mut upper = None;
    let mut expected = None;
    let mut all = vec![];
    loop {
        check(end)?;
        *pages += 1;
        if *pages > 512 {
            return Err("history recall page budget reached".into());
        }
        let mut req = json!({"target":{"session_id":ctx["session_id"]},"request":{"limit":256,"direction":"backward"}});
        if !cursor.is_null() {
            req["request"]["cursor"] = cursor.clone();
        }
        let snap = history(&req)?;
        check(end)?;
        for key in ["host_id", "host_incarnation", "agent_id", "session_id"] {
            if ctx[key].is_null() || snap[key] != ctx[key] {
                return Err("history recall Host snapshot identity changed".into());
            }
        }
        let data = &snap["data"];
        let ub = data["upper_bound"]
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or("invalid history upper bound")?;
        if upper.replace(ub).is_some_and(|n| n != ub) {
            return Err("history window changed".into());
        }
        let mut pos = expected.unwrap_or(ub);
        let page = data["items"].as_array().ok_or("missing history page")?;
        for row in page.iter().rev() {
            pos -= 1;
            if pos < 0
                || row["position"] != pos
                || row
                    .get("session_id")
                    .is_some_and(|v| v != &ctx["session_id"])
            {
                return Err("history recall active route gap".into());
            }
            if row["turn_id"] == ctx["turn_id"] {
                all.clear();
                continue;
            }
            all.push(row.clone());
            if tail_only && !row["turn_id"].is_null() {
                break;
            }
        }
        expected = Some(pos);
        let next = data.get("next_cursor").ok_or("missing history cursor")?;
        if tail_only && all.iter().any(|r| !r["turn_id"].is_null()) {
            break;
        }
        if next.is_null() {
            if pos != 0 {
                return Err("history recall missing route prefix".into());
            }
            break;
        }
        if page.is_empty() || !next.is_string() || next == &cursor {
            return Err("invalid history cursor".into());
        }
        cursor = next.clone();
    }
    all.reverse();
    Ok(all)
}
fn anchor(r: &Value) -> Value {
    json!([
        r["recorded_at"],
        r["kind"],
        r["turn_id"],
        r["message_id"],
        r["response_index"],
        r["tool_call_id"]
    ])
}
fn tail_signature(rows: &[Value]) -> String {
    let strong = rows.iter().rev().find(|r| !r["turn_id"].is_null());
    json!([
        rows.last().map(|r| (&r["position"], anchor(r))),
        strong.map(anchor)
    ])
    .to_string()
}
fn lookup(x: &Value) -> bool {
    matches!(
        x.as_str(),
        Some("find_history" | "superagent_recall" | "superagent_history")
    )
}
fn project(row: &Value) -> Db<Value> {
    let mut kind = field(row, "kind");
    let mut used = false;
    let body = match kind {
        "user" if row["source"]["kind"] == "user" => field(row, "text").to_owned(),
        "user" if row["source"]["kind"] == "agent" && row["source"]["message_kind"] == "result" => {
            kind = "mem_result";
            field(row, "text").to_owned()
        }
        "assistant" | "partial" => {
            let parts = row[if kind == "assistant" {
                "response"
            } else {
                "partial"
            }]["content"]
                .as_array()
                .ok_or("invalid history response content")?;
            used = parts
                .iter()
                .any(|p| p["type"] == "tool_call" && lookup(&p["data"]["name"]));
            parts
                .iter()
                .filter(|p| p["type"] == "text")
                .map(|p| field(p, "data"))
                .collect::<Vec<_>>()
                .join("\n")
        }
        "tool_result" => {
            used = lookup(&row["name"]);
            String::new()
        }
        _ => String::new(),
    };
    let ms = stamp(if row["received_at"].is_null() {
        &row["recorded_at"]
    } else {
        &row["received_at"]
    })?
    .ok_or("missing history timestamp")?;
    Ok(
        json!({"seq":row["position"],"created_at":ms,"text":body,"kind":kind,"used":used,"outcome":row["outcome"],"reference":{"position":row["position"],"kind":kind,"turn_id":row["turn_id"],"message_id":row["message_id"],"source":if kind=="mem_result"{"agent"}else{kind},"in_reply_to":row["in_reply_to"],"source_session_id":row["source"]["source"]["session_id"],"recorded_at":row["recorded_at"],"anchor":anchor(row).to_string()}}),
    )
}
fn host_item(sid: &str, records: &[Value], keys: &[String]) -> Value {
    let first = records
        .iter()
        .find(|r| matches!(field(r, "kind"), "user" | "mem_result") && !field(r, "text").is_empty())
        .expect("eligible episode");
    let mut item = json!({"session_id":sid,"turn_id":first["reference"]["turn_id"],"recorded_at":first["reference"]["recorded_at"],"timestamp_ms":first["created_at"],"turn_outcome":records.iter().rev().find(|r|r["kind"]=="turn_finished").map(|r|&r["outcome"]),"has_partial":records.iter().any(|r|r["kind"]=="partial"),"used_recall":records.iter().any(|r|r["used"]==true)});
    let mut refs = vec![];
    let mut count = 0;
    for kind in ["user", "assistant", "partial", "mem_result"] {
        let mut group = records
            .iter()
            .filter(|r| r["kind"] == kind && !field(r, "text").is_empty())
            .collect::<Vec<_>>();
        count += group.len();
        if group.len() > 2 {
            let best = *group.iter().max_by_key(|r| relevance(r, keys)).unwrap();
            let last = *group.last().unwrap();
            group = if best == last {
                vec![group[0], last]
            } else {
                vec![best, last]
            };
        }
        let n = if group.len() > 1 { 360 } else { 720 };
        item[kind] = json!(
            group
                .iter()
                .map(|r| excerpt(field(r, "text"), keys, n))
                .collect::<Vec<_>>()
                .join("\n")
        );
        refs.extend(group.iter().map(|r| &r["reference"]));
    }
    item["origin"] = json!(if item["user"] != "" && item["mem_result"] != "" {
        "mixed"
    } else {
        field(first, "kind")
    });
    item["omitted_messages"] = json!(count - refs.len());
    item["source_refs"] = json!(refs);
    item
}
impl Recall {
    fn host(
        &self,
        ctx: &Value,
        args: &Value,
        mut history: impl FnMut(&Value) -> Result<Value, String>,
    ) -> Db<Value> {
        let end = Instant::now() + MAX_TIME;
        let sid = field(ctx, "session_id");
        let domain = format!("host:{sid}");
        let mut pages = 0;
        let route_rows = route(ctx, &mut history, false, &mut pages, end)?;
        let signature = tail_signature(&route_rows);
        let cutoff = route_rows
            .last()
            .and_then(|r| r["position"].as_i64())
            .unwrap_or(-1);
        let mut episodes = BTreeMap::<String, Vec<Value>>::new();
        for row in &route_rows {
            check(end)?;
            if let Some(tid) = row["turn_id"].as_str()
                && tid != ctx["turn_id"]
            {
                episodes.entry(tid.into()).or_default().push(project(row)?);
            }
        }
        episodes.retain(|_, records| {
            records.iter().any(|r| {
                matches!(field(r, "kind"), "user" | "mem_result") && !field(r, "text").is_empty()
            })
        });
        let mut db = self.index(end)?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = one(
            &tx,
            "SELECT * FROM recall_snapshot WHERE domain=?",
            [&domain],
        )?;
        if args["action"] == "rebuild" || old["anchor"] != signature || old["position"] != cutoff {
            clear(&tx, &domain)?;
            for (tid, records) in &episodes {
                check(end)?;
                store_doc(&tx, &domain, tid, records)?;
            }
            mark(&tx, &domain, cutoff, &signature)?;
        }
        let mut result = json!({"coverage":{"status":"complete","last_position":cutoff,"episodes":episodes.len(),"excludes_current_turn":true}});
        let target = field(args, "turn_id");
        if args["action"] == "get" && target.is_empty() {
            return Err("turn_id required".into());
        }
        let query = RouterQuery {
            db: &tx,
            domain: &domain,
            args,
            ctx,
            end,
        };
        query.execute(
            &mut result,
            target,
            |id| Ok(episodes.get(id).cloned().unwrap_or_default()),
            |records, keys| host_item(sid, records, keys),
        )?;
        tx.commit()?;
        if tail_signature(&route(ctx, &mut history, true, &mut pages, end)?) != signature {
            return Err("history recall active route changed; retry explicitly".into());
        }
        result["coverage"]["pages_read"] = json!(pages);
        Ok(result)
    }
}
