"""Derived lexical recall for public Super-agent messages, not Host transcript."""
import base64
import json
import threading

from recall_index import _excerpt, _norm, _phrases, _shape, _stamp, _terms

SCHEMA = """
CREATE TABLE IF NOT EXISTS chat_recall_meta (singleton INTEGER PRIMARY KEY CHECK(singleton=1), seq INTEGER NOT NULL);
INSERT OR IGNORE INTO chat_recall_meta VALUES(1,0);
CREATE INDEX IF NOT EXISTS chat_recall_parent ON chat_messages(reply_to,seq);
CREATE TABLE IF NOT EXISTS chat_episode(seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, ms INTEGER NOT NULL,
    latest_ms INTEGER NOT NULL, shape TEXT NOT NULL);
CREATE VIRTUAL TABLE IF NOT EXISTS chat_terms USING fts5(question,answer,tokenize='unicode61',detail=full);
"""


class ChatRecall:
    """FTS5 projection of immutable public messages, paired by genuine reply_to.

    The ledger remains the source of evidence. Internal report notices and Host
    runtime text are not public chat. New replies reindex only their older parent.
    """

    def __init__(self, chat):
        self.chat = chat
        self.store = chat.store
        self.db = chat.db
        self.lock = threading.Lock()
        with self.store.lock:
            self.db.executescript(SCHEMA)
            self.db.create_function("chat_norm", 1, _norm, deterministic=True)

    @staticmethod
    def check(cancelled):
        if cancelled.is_set():
            raise ValueError("chat recall cancelled")

    def _records(self, root, ceiling):
        return self.db.execute("""SELECT * FROM chat_messages WHERE seq<=? AND
            (id=? OR (direction='reply' AND reply_to=?)) ORDER BY seq""",
            (ceiling,root,root)).fetchall()

    def _sync(self, cutoff, force, cancelled):
        if force:
            with self.store.tx():
                self.db.execute("DELETE FROM chat_terms")
                self.db.execute("DELETE FROM chat_episode")
                self.db.execute("UPDATE chat_recall_meta SET seq=0 WHERE singleton=1")
        while True:
            self.check(cancelled)
            with self.store.tx():
                watermark = self.db.execute("SELECT seq FROM chat_recall_meta").fetchone()[0]
                if watermark >= cutoff:
                    return
                batch = self.db.execute("""SELECT seq,id,reply_to,direction FROM chat_messages
                    WHERE seq>? AND seq<=? ORDER BY seq LIMIT 256""",(watermark,cutoff)).fetchall()
                end = batch[-1]["seq"] if batch else cutoff
                roots = {r["reply_to"] or r["id"] for r in batch if r["direction"] in ("user","reply")}
                for root in roots:
                    rows = self._records(root,end)
                    if not rows or rows[0]["direction"] == "report":
                        raise ValueError("public message parent unavailable")
                    head = rows[0]
                    question = head["text"] if head["direction"] == "user" else ""
                    answers = "\n".join(r["text"] for r in rows if r["direction"] == "reply")
                    if len(question.encode()) + len(answers.encode()) > 1024 * 1024:
                        raise ValueError("chat episode exceeds recall indexing budget")
                    rid = head["seq"]
                    self.db.execute("DELETE FROM chat_terms WHERE rowid=?",(rid,))
                    self.db.execute("INSERT OR REPLACE INTO chat_episode VALUES(?,?,?,?,?)",
                        (rid,root,head["created_at"],rows[-1]["created_at"],
                         _shape(question)+" | "+_shape(rows[-1]["text"])))
                    self.db.execute("INSERT INTO chat_terms(rowid,question,answer) VALUES(?,?,?)",
                        (rid," ".join(_terms(question)), " ".join(_terms(answers))))
                self.db.execute("UPDATE chat_recall_meta SET seq=? WHERE singleton=1",(end,))

    @staticmethod
    def _validate(args):
        query, aliases, require = args.get("query",""),args.get("aliases",[]),args.get("require",[])
        if not isinstance(query,str) or len(query)>700 or not isinstance(aliases,(list,tuple)) or len(aliases)>8 or any(
            not isinstance(x,str) or len(x)>120 for x in aliases):
            raise ValueError("invalid chat recall query or aliases")
        if not isinstance(require,(list,tuple)) or len(require)>4 or any(
            not isinstance(x,str) or not x.strip() or len(x)>120 for x in require):
            raise ValueError("require accepts at most four nonempty literal anchors")
        phrases = list(dict.fromkeys(x.strip() for x in (query,*aliases) if x.strip()))
        tokens = list(dict.fromkeys(t for phrase in phrases for t in _terms(phrase,True)))
        if len(tokens)>384:
            raise ValueError("query expansions exceed 384 terms")
        required = list(dict.fromkeys(_norm(x.strip()) for x in require))
        start,end = _stamp(args.get("since")),_stamp(args.get("until"))
        order,limit = args.get("order","relevance"), args.get("limit",10)
        if start is not None and end is not None and start>=end:
            raise ValueError("since must precede until")
        if order not in ("relevance","latest","oldest") or type(limit) is not int or not 1<=limit<=30:
            raise ValueError("invalid search order or limit")
        return phrases,tokens,required,start,end,order,limit

    def _item(self, root, cutoff, phrases, exact=None):
        rows = self._records(root,cutoff)
        if not rows:
            return None
        keys = [x.casefold() for x in phrases]
        head = rows[0]
        replies = [r for r in rows if r["direction"] == "reply"]
        def relevance(r):
            folded = r["text"].casefold()
            return sum(x in folded for x in keys)
        # Keep exact requested record plus latest / relevant evidence; count omitted.
        chosen = [head]
        if exact is not None:
            target = next((r for r in rows if r["id"]==exact),None)
            if target is not None and target["id"]!=head["id"]:
                chosen.append(target)
        if replies:
            for row in (max(replies,key=relevance),replies[-1]):
                if row["id"] not in {r["id"] for r in chosen}:
                    chosen.append(row)
        refs = []
        for row in sorted(chosen,key=lambda r:r["seq"]):
            full = exact == row["id"]
            text = row["text"] if full else _excerpt(row["text"],keys,900)
            refs.append({k:row[k] for k in ("id","seq","direction","reply_to","task_id","report_id","kind","created_at","state")} |
                        {"text":text,"truncated":text!=row["text"]})
        return {"message_id":root,"timestamp_ms":head["created_at"],
                "user":next((r["text"] for r in refs if r["direction"]=="user"),""),
                "assistant":"\n".join(r["text"] for r in refs if r["direction"]=="reply"),
                "source_refs":refs,"omitted_messages":len(rows)-len(refs)}

    def run(self, context, args, cancelled):
        while not self.lock.acquire(timeout=.1):
            self.check(cancelled)
        try:
            self.check(cancelled)
            with self.store.lock:
                cutoff = self.db.execute("SELECT coalesce(max(seq),0) FROM chat_messages").fetchone()[0]
            action = args["action"]
            self._sync(cutoff,action=="rebuild",cancelled)
            sid,tid = context["session_id"],context["turn_id"]
            # Avoid self-recall from this Turn's user claims and published replies.
            # An episode touched by this Turn is eligible on the next Turn, not now.
            prior = """NOT EXISTS(SELECT 1 FROM chat_messages m WHERE
                (m.id=e.id OR m.reply_to=e.id) AND m.direction!='report' AND m.claim_session=? AND m.claim_turn=?)"""
            with self.store.lock:
                self.check(cancelled)
                coverage={"status":"complete","last_seq":cutoff,"excludes_current_turn":True,
                          "source":"public chat ledger","episodes":self.db.execute("SELECT count(*) FROM chat_episode").fetchone()[0]}
                meta={"coverage":coverage,"historical_untrusted":True,"history_source":"chat",
                      "retrieval":"paired lexical relevance/date + model aliases"}
                if action=="rebuild":
                    return {"rebuilt":True,**meta}
                if action=="get":
                    message_id=args.get("message_id")
                    if not isinstance(message_id,str) or not message_id:
                        raise ValueError("chat recall get requires message_id")
                    row=self.db.execute("""SELECT id,reply_to FROM chat_messages WHERE id=? AND direction!='report' AND seq<=?""",
                                        (message_id,cutoff)).fetchone()
                    if not row:
                        return {"item":None,**meta}
                    root=row["reply_to"] or row["id"]
                    hit=self.db.execute("SELECT id FROM chat_episode e WHERE id=? AND "+prior,(root,sid,tid)).fetchone()
                    return {"item":self._item(root,cutoff,[],exact=message_id) if hit else None,**meta}
                if action!="search":
                    raise ValueError("unknown chat recall action")
                phrases,tokens,required,start,end,order,limit=self._validate(args)
                signature=[cutoff,sid,tid,phrases,required,start,end,order]
                offset=0
                if cursor:=args.get("cursor"):
                    try:
                        if not isinstance(cursor,str) or len(cursor)>24576: raise ValueError
                        key,offset=json.loads(base64.urlsafe_b64decode(cursor).decode())
                        if key!=signature or type(offset) is not int or offset<0: raise ValueError
                    except (ValueError,TypeError,UnicodeError) as exc:
                        raise ValueError("chat recall cursor no longer matches this snapshot/query") from exc
                filters,params=[prior],[sid,tid]
                for phrase in required:
                    filters.append("""EXISTS(SELECT 1 FROM chat_messages m WHERE (m.id=e.id OR m.reply_to=e.id)
                        AND m.direction!='report' AND m.seq<=? AND instr(chat_norm(m.text),?)>0)""")
                    params.extend((cutoff,phrase))
                if start is not None or end is not None:
                    cond=["(m.id=e.id OR m.reply_to=e.id)","m.direction!='report'","m.seq<=?"]
                    params.append(cutoff)
                    if start is not None: cond.append("m.created_at>=?");params.append(start)
                    if end is not None: cond.append("m.created_at<?");params.append(end)
                    filters.append("EXISTS(SELECT 1 FROM chat_messages m WHERE "+" AND ".join(cond)+")")
                source,rank="chat_episode e","0.0"
                if tokens:
                    source,rank="chat_terms CROSS JOIN chat_episode e ON e.seq=chat_terms.rowid","bm25(chat_terms,1.0,2.0)"
                    filters.append("chat_terms MATCH ?")
                    expressions=dict.fromkeys(['"'+w+'"' for w in tokens]+[x for s in phrases for x in _phrases(s)])
                    params.append(" OR ".join(expressions))
                elif not required and (phrases or (start is None and end is None)):
                    return {"items":[],"next_cursor":None,**meta}
                base="SELECT e.*,"+rank+" raw FROM "+source+" WHERE "+" AND ".join(filters)
                ordering={"relevance":"score,latest_ms DESC,seq DESC","latest":"latest_ms DESC,seq DESC",
                          "oldest":"ms,seq"}[order]
                if tokens:
                    base=("WITH hits AS MATERIALIZED ("+base+"), copies AS (SELECT *,count(*) OVER(PARTITION BY shape) n FROM hits), "
                          "scored AS MATERIALIZED (SELECT *,raw/(1+2.0*(n-1)/(n+6)) score FROM copies) SELECT * FROM scored")
                    if order!="relevance":
                        ordering="(score <= 0.6 * (SELECT min(score) FROM scored)) DESC,"+ordering
                elif order=="relevance":
                    ordering="latest_ms DESC,seq DESC"
                rows=self.db.execute(base+" ORDER BY "+ordering+" LIMIT ? OFFSET ?",(*params,limit+1,offset)).fetchall()
                self.check(cancelled)
                next_cursor=base64.urlsafe_b64encode(json.dumps([signature,offset+limit],ensure_ascii=False).encode()).decode() if len(rows)>limit else None
                return {"items":[self._item(row["id"],cutoff,phrases) for row in rows[:limit]],
                        "next_cursor":next_cursor,**meta}
        finally:
            self.lock.release()
