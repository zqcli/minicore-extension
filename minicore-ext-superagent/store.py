"""Durable business state for Superagent; Host remains authoritative for history."""
import base64
import json
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager

TASK_STATES = {"backlog", "todo", "in_progress", "review", "done"}
ACTIVE = {"pending", "bound", "dispatched", "waiting", "unknown"}
ACTIVE_SQL = "(" + ",".join(repr(x) for x in sorted(ACTIVE)) + ")"
ASSIGN_STATES = ACTIVE | {"ended", "cancelled", "failed"}
EFFECT_STATES = {"pending", "dispatching", "sent", "unknown", "done"}
REPORT_KINDS = {"progress", "ready", "blocked", "failed", "waiting", "completed", "question"}
JSON_FIELDS = {"acceptance", "source", "evidence", "payload", "result"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tasks (
 id TEXT PRIMARY KEY,title TEXT NOT NULL,goal TEXT NOT NULL,acceptance TEXT NOT NULL,
 scope TEXT NOT NULL,source TEXT,status TEXT NOT NULL,blocked_reason TEXT,
 created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS tasks_created ON tasks(created_at);
CREATE INDEX IF NOT EXISTS tasks_scope_created ON tasks(scope,created_at);
CREATE INDEX IF NOT EXISTS tasks_status ON tasks(status,updated_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS tasks_scope ON tasks(scope,updated_at DESC,id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS tasks_call ON tasks(json_extract(source,'$.session_id'),json_extract(source,'$.turn_id'),json_extract(source,'$.call_id'));
CREATE TABLE IF NOT EXISTS assignments (
 id TEXT PRIMARY KEY,task_id TEXT NOT NULL REFERENCES tasks(id),
 worker_profile TEXT NOT NULL,session_id TEXT UNIQUE,status TEXT NOT NULL,
 prompt TEXT NOT NULL,source TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS one_active ON assignments(task_id)
 WHERE status IN ('pending','bound','dispatched','waiting','unknown');
CREATE INDEX IF NOT EXISTS assignments_task ON assignments(task_id,created_at);
CREATE UNIQUE INDEX IF NOT EXISTS assignments_call ON assignments(json_extract(source,'$.session_id'),json_extract(source,'$.turn_id'),json_extract(source,'$.call_id'));
CREATE TABLE IF NOT EXISTS reports (
 id TEXT PRIMARY KEY,assignment_id TEXT NOT NULL REFERENCES assignments(id),
 session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,
 kind TEXT NOT NULL,summary TEXT NOT NULL,evidence TEXT,next_step TEXT,
 created_at INTEGER NOT NULL,UNIQUE(session_id,turn_id,call_id));
CREATE INDEX IF NOT EXISTS reports_assignment ON reports(assignment_id,created_at,id);
CREATE TABLE IF NOT EXISTS memory (
 scope TEXT NOT NULL,key TEXT NOT NULL,value TEXT NOT NULL,source TEXT,
 revision INTEGER NOT NULL,active INTEGER NOT NULL,updated_at INTEGER NOT NULL,
 PRIMARY KEY(scope,key));
CREATE INDEX IF NOT EXISTS memory_scope_updated ON memory(scope,updated_at) WHERE active=1;
CREATE TABLE IF NOT EXISTS effects (
 id TEXT PRIMARY KEY,kind TEXT NOT NULL,assignment_id TEXT NOT NULL REFERENCES assignments(id),
 payload TEXT NOT NULL,state TEXT NOT NULL,owner TEXT,result TEXT,
 created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS effects_pending ON effects(state,created_at,id);
CREATE INDEX IF NOT EXISTS effects_assignment ON effects(assignment_id);
CREATE INDEX IF NOT EXISTS effects_report ON effects(json_extract(payload,'$.report_id')) WHERE kind='notify';
CREATE UNIQUE INDEX IF NOT EXISTS effects_send_call ON effects(json_extract(payload,'$.source.session_id'),json_extract(payload,'$.source.turn_id'),json_extract(payload,'$.source.call_id')) WHERE kind='send';
CREATE TABLE IF NOT EXISTS task_revisions (
 task_id TEXT PRIMARY KEY REFERENCES tasks(id),revision INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS report_revisions (
 report_id TEXT PRIMARY KEY REFERENCES reports(id),revision INTEGER,source_message_id TEXT);
CREATE INDEX IF NOT EXISTS effects_host_request ON effects(json_extract(payload,'$.host_request_id')) WHERE kind='send';
CREATE TABLE IF NOT EXISTS chat_mutations (
 session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,
 source_message_id TEXT NOT NULL,op TEXT NOT NULL,args TEXT NOT NULL,
 PRIMARY KEY(session_id,turn_id,call_id));
CREATE TABLE IF NOT EXISTS chat_helpers (
 session_id TEXT PRIMARY KEY,agent_id TEXT NOT NULL,message_id TEXT NOT NULL UNIQUE,
 source_message_id TEXT NOT NULL,member TEXT NOT NULL,state TEXT NOT NULL,
 result_message_id TEXT UNIQUE,created_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS chat_helpers_active ON chat_helpers(created_at) WHERE state IN ('dispatched','unknown');
CREATE TABLE IF NOT EXISTS task_chat_sources (
 task_id TEXT NOT NULL REFERENCES tasks(id),message_id TEXT NOT NULL,
 PRIMARY KEY(task_id,message_id));

"""

def _now():
    return time.time_ns() // 1_000_000

def _id():
    return uuid.uuid4().hex

def new_host_id():
    return "".join(secrets.choice("0123456789abcdefghjkmnpqrstvwxyz") for _ in range(20))

def _json(value):
    if value is None:
        return None
    out = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if len(out.encode("utf-8")) > 32768:
        raise ValueError("JSON payload too large")
    return out

def _text(value, name, limit, *, empty=False):
    if not isinstance(value, str) or (not empty and not value.strip()) or len(value.encode("utf-8")) > limit:
        raise ValueError(f"invalid {name}")
    return value

def _row(row):
    if row is None:
        return None
    data = dict(row)
    for key in JSON_FIELDS & data.keys():
        if data[key] is not None:
            data[key] = json.loads(data[key])
    return data

def _limit(n):
    if not isinstance(n, int) or not 1 <= n <= 100:
        raise ValueError("limit must be 1..100")
    return n

class Store:
    def __init__(self, path):
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.executescript(SCHEMA)

    @contextmanager
    def tx(self):
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def close(self):
        with self.lock:
            self.db.close()

    def _one(self, sql, params=()):
        with self.lock:
            return _row(self.db.execute(sql,params).fetchone())

    def _all(self, sql, params=()):
        with self.lock:
            return [_row(r) for r in self.db.execute(sql,params)]

    def _required(self, table, id):
        row = self._one(f"SELECT * FROM {table} WHERE id=?", (id,))
        if row is None:
            raise ValueError(f"{table} not found")
        return row

    def get_router(self):
        with self.lock:
            row = self.db.execute("SELECT value FROM settings WHERE key='router_session'").fetchone()
            return row[0] if row else None

    def bind_router(self, session_id):
        _text(session_id,"session_id",512)
        with self.tx():
            old = self.get_router()
            if old not in (None,session_id):
                raise ValueError("Router already bound; refusing implicit rebind")
            self.db.execute("INSERT OR IGNORE INTO settings VALUES('router_session',?)",(session_id,))
        return session_id

    def _call_identity(self,source):
        if not isinstance(source,dict):
            return None
        keys=("session_id","turn_id","call_id")
        if all(isinstance(source.get(k),str) and source[k] for k in keys):
            return tuple(source[k] for k in keys)
        return None

    def _prior_call(self,table,source):
        identity=self._call_identity(source)
        if not identity:return None
        if table=="effects":
            return self._one("""SELECT * FROM effects WHERE kind='send' AND json_extract(payload,'$.source.session_id')=?
                AND json_extract(payload,'$.source.turn_id')=? AND json_extract(payload,'$.source.call_id')=?""",identity)
        if table not in {"assignments","tasks"}:raise ValueError("invalid call identity table")
        return self._one(f"""SELECT * FROM {table} WHERE json_extract(source,'$.session_id')=?
            AND json_extract(source,'$.turn_id')=? AND json_extract(source,'$.call_id')=?""",identity)


    def task_revision(self, task_id):
        row=self._one("SELECT revision FROM task_revisions WHERE task_id=?", (task_id,))
        return row["revision"] if row else 1

    def _chat_source(self, source):
        return source.get("chat_message_id") if isinstance(source,dict) else None

    def _chat_mutation(self, op, source, args):
        """Inside the mutation transaction. False means an exact previously committed call."""
        mid=self._chat_source(source)
        if not mid: return True
        identity=self._call_identity(source)
        if not identity: raise ValueError("missing trusted chat call identity")
        # Canonical arguments, not a lossy fingerprint.
        data=json.dumps(args,ensure_ascii=False,sort_keys=True,separators=(",",":"))
        old=self._one("SELECT * FROM chat_mutations WHERE session_id=? AND turn_id=? AND call_id=?",identity)
        if old:
            if (old["source_message_id"],old["op"],old["args"]) != (mid,op,data):
                raise ValueError("chat call identity reused with different arguments")
            return False
        self.db.execute("INSERT INTO chat_mutations VALUES(?,?,?,?,?,?)",(*identity,mid,op,data))
        return True

    def _link_chat(self, task_id, source):
        if self._chat_source(source):
            self.db.execute("INSERT OR IGNORE INTO task_chat_sources VALUES(?,?)",(task_id,self._chat_source(source)))

    def task_chat_source(self, task_id, message_id):
        row=self._one("SELECT 1 FROM task_chat_sources WHERE task_id=? AND message_id=?",(task_id,message_id))
        return row is not None or self._chat_source(self.get_task(task_id).get("source"))==message_id

    def link_helper(self,session_id,agent_id,message_id,member,source):
        with self.tx():
            self._chat_mutation("helper.link",source,[session_id,agent_id,message_id,member])
            old=self._one("SELECT * FROM chat_helpers WHERE session_id=?",(session_id,))
            if old:
                if (old["agent_id"],old["message_id"],old["source_message_id"],old["member"])!=(agent_id,message_id,self._chat_source(source),member):
                    raise ValueError("helper already linked to different input")
                return old
            self.db.execute("INSERT INTO chat_helpers VALUES(?,?,?,?,?,'dispatched',NULL,?)",
                (session_id,agent_id,message_id,self._chat_source(source),member,_now()))
            return self._one("SELECT * FROM chat_helpers WHERE session_id=?",(session_id,))

    def pending_helpers(self):
        return self._all("SELECT * FROM chat_helpers WHERE state IN ('dispatched','unknown') ORDER BY created_at DESC LIMIT 128")

    def pending_helper(self,session_id):
        return self._one("SELECT * FROM chat_helpers WHERE session_id=? AND state IN ('dispatched','unknown')",(session_id,))

    def helper_returned(self,session_id,result_message_id):
        with self.tx():
            row=self._one("SELECT * FROM chat_helpers WHERE session_id=?",(session_id,))
            if row is None or row["result_message_id"] not in (None,result_message_id):
                raise ValueError("helper result correlation mismatch")
            self.db.execute("UPDATE chat_helpers SET state='returned',result_message_id=? WHERE session_id=?",(result_message_id,session_id))

    def create_task(self,title,goal,*,acceptance=None,scope="global",source=None,status="todo"):
        _text(title,"title",512); _text(goal,"goal",16384); _text(scope,"scope",512)
        if status not in TASK_STATES:
            raise ValueError("invalid task status")
        id,t = _id(),_now()
        with self.tx():
            self._chat_mutation("task.create",source,[title,goal,acceptance,scope,status])
            prior=self._prior_call("tasks",source)
            if prior:
                # A task may have been edited since creation; current authoritative row wins.
                return {**prior,"duplicate":True}
            self.db.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?,?,?)",
                (id,title,goal,_json(acceptance if acceptance is not None else []),scope,_json(source),status,None,t,t))
            self._link_chat(id,source)
        return self.get_task(id)

    def get_task(self,task_id):
        row=self._one("SELECT t.*,coalesce(r.revision,1) AS revision FROM tasks t LEFT JOIN task_revisions r ON r.task_id=t.id WHERE t.id=?",(task_id,))
        if row is None: raise ValueError("tasks not found")
        return row

    def list_tasks(self,query=None,status=None,limit=30,scope=None):
        sql="SELECT * FROM tasks WHERE 1"; params=[]
        if status is not None:
            if status not in TASK_STATES: raise ValueError("invalid task status")
            sql+=" AND status=?"; params.append(status)
        if scope is not None: sql+=" AND scope=?"; params.append(scope)
        if query:
            _text(query,"query",1024)
            # Literal substring; works for short CJK, no wildcard interpretation.
            sql+=" AND (instr(lower(title),lower(?))>0 OR instr(lower(goal),lower(?))>0 OR id=?)"
            params.extend([query]*3)
        return self._all(sql+" ORDER BY updated_at DESC,id DESC LIMIT ?",(*params,_limit(limit)))

    def search_page(self,kind,*,query=None,scope=None,task_id=None,status=None,report_kind=None,
                    since=None,until=None,order="desc",cursor=None,limit=30,current_only=False):
        """Keyset pages by creation (memory: revision time). [since,until) uses UTC milliseconds.
        New rows never move an existing page; filters (e.g. task status) read current facts.
        A memory revision change invalidates its cursor rather than replaying stale rules.
        """
        if kind not in {"task","report","memory"} or order not in {"asc","desc"}:
            raise ValueError("invalid ledger kind or order")
        if (type(current_only) is not bool or status is not None and (kind!="task" or status not in TASK_STATES)
            or report_kind is not None and (kind!="report" or report_kind not in REPORT_KINDS)
            or current_only and kind!="report" or (task_id is not None)!=(kind=="report")):
            raise ValueError("invalid ledger filters (report requires task_id)")
        for name,value,size in (("query",query,1024),("scope",scope,512),("task_id",task_id,512)):
            if value is not None: _text(value,name,size)
        if any(t is not None and (type(t) is not int or not 0<=t<=2**63-1) for t in (since,until)) or (since is not None and until is not None and since>=until):
            raise ValueError("invalid ledger UTC milliseconds range")
        n=_limit(limit); filters=[kind,query,scope,task_id,status,report_kind,since,until,order,current_only]
        table={"task":"tasks","report":"reports","memory":"memory"}[kind]
        stamp="r.updated_at" if kind=="memory" else "r.created_at"
        select="r.*"; joins=""; parts=[]; params=[]
        def where(expr,*args):
            parts.append(expr); params.extend(args)
        if kind=="report":
            joins=" JOIN assignments a ON a.id=r.assignment_id JOIN tasks t ON t.id=a.task_id"
            active="(a.status IN "+ACTIVE_SQL+" AND (rr.report_id IS NULL OR rr.revision=coalesce(tr.revision,1)))"
            joins+=" LEFT JOIN report_revisions rr ON rr.report_id=r.id LEFT JOIN task_revisions tr ON tr.task_id=t.id"
            select+=", a.task_id, t.status AS task_status, a.status AS assignment_status, "+active+" AS current"
            where("a.task_id=?",task_id)
            if current_only: where(active)
            if report_kind: where("r.kind=?",report_kind)
        if scope is not None: where(("t" if kind=="report" else "r")+".scope=?",scope)
        if kind=="memory": where("r.active=1")
        if status is not None: where("r.status=?",status)
        if query:
            fields={"task":("id","title","goal","acceptance","blocked_reason"),
                    "report":("id","summary","evidence","next_step"),"memory":("key","value")}[kind]
            where("("+" OR ".join("instr(lower(r."+f+"),lower(?))>0" for f in fields)+")",*([query]*len(fields)))
        if since is not None: where(stamp+">=?",since)
        if until is not None: where(stamp+"<?",until)
        with self.lock:
            # One read snapshot across connections for revision check, watermark and actual rows.
            self.db.execute("BEGIN")
            try:
                version=(self.db.execute("SELECT value FROM settings WHERE key='memory_epoch'").fetchone() or (0,))[0] if kind=="memory" else 0
                if cursor is None:
                    top=self.db.execute("SELECT coalesce(max(rowid),0) FROM "+table).fetchone()[0]
                else:
                    try:
                        if not isinstance(cursor,str) or len(cursor)>24576: raise ValueError
                        bounds,top,gen,at,rid=json.loads(base64.b64decode(cursor.encode(),altchars=b"-_",validate=True))
                        if bounds!=filters or any(type(v) is not int or not 0<=v<=2**63-1 for v in (top,at,rid)): raise ValueError
                    except (ValueError,TypeError,AttributeError,UnicodeError) as e: raise ValueError("invalid or mismatched ledger cursor") from e
                    if gen!=version: raise ValueError("memory changed; restart pagination")
                    where("("+stamp+",r.rowid)"+("<" if order=="desc" else ">")+"(?,?)",at,rid)
                where("r.rowid<=?",top)
                rows=self._all("SELECT "+select+",r.rowid AS _rid FROM "+table+" r"+joins+" WHERE "+" AND ".join(parts)
                               +" ORDER BY "+stamp+" "+order+",r.rowid "+order+" LIMIT ?",(*params,n+1))
            finally:
                self.db.execute("ROLLBACK")
        more=len(rows)>n; rows=rows[:n]; next_cursor=None
        if more:
            last=rows[-1]
            next_cursor=base64.urlsafe_b64encode(_json([filters,top,version,last[stamp[2:]],last["_rid"]]).encode()).decode()
        for row in rows:
            del row["_rid"]
            if kind=="report": row["current"]=bool(row["current"])
        return {"items":rows,"next_cursor":next_cursor}

    def summarize_tasks(self,scope=None):
        sql="SELECT status,count(*) count,sum(blocked_reason IS NOT NULL) blocked FROM tasks"
        rows=self._all(sql+(" WHERE scope=?" if scope is not None else "")+" GROUP BY status",(() if scope is None else (scope,)))
        counts={k:0 for k in ("backlog","todo","in_progress","review","done")}
        blocked=0
        for row in rows:
            counts[row["status"]]=row["count"]
            blocked+=row["blocked"]
        return {"counts":counts,"total":sum(counts.values()),"committed":sum(counts.values())-counts["backlog"],"done":counts["done"],"blocked":blocked}

    def update_task(self,task_id,changes,source=None):
        if not changes or set(changes)-{"title","goal","acceptance","scope","status","blocked_reason"}:
            raise ValueError("invalid task changes")
        changes=dict(changes)
        for k,limit in (("title",512),("goal",16384),("scope",512),("blocked_reason",4096)):
            if k in changes and not(k=="blocked_reason" and changes[k] is None):
                _text(changes[k],k,limit)
        if "status" in changes and changes["status"] not in TASK_STATES: raise ValueError("invalid task status")
        if "acceptance" in changes: changes["acceptance"]=_json(changes["acceptance"] if changes["acceptance"] is not None else [])
        with self.tx():
            old=self.get_task(task_id)
            if not self._chat_mutation("task.update",source,[task_id,changes]):
                return {**old,"duplicate":True}
            material=any(k in changes and (changes[k] != (_json(old[k]) if k=="acceptance" else old[k])) for k in ("goal","acceptance","scope","status","blocked_reason"))
            if material:
                self.db.execute("INSERT INTO task_revisions VALUES(?,?) ON CONFLICT(task_id) DO UPDATE SET revision=excluded.revision",(task_id,old["revision"]+1))
            self._link_chat(task_id,source)
            changes["updated_at"]=_now()
            self.db.execute("UPDATE tasks SET "+",".join(k+"=?" for k in changes)+" WHERE id=?",(*changes.values(),task_id))
        return self.get_task(task_id)

    def get_assignment(self,assignment_id):
        return self._required("assignments",assignment_id)

    def assignment_for_session(self,session_id):
        return self._one("SELECT * FROM assignments WHERE session_id=?",(session_id,))

    def list_assignments(self,task_id,limit=30):
        return self._all("SELECT * FROM assignments WHERE task_id=? ORDER BY created_at DESC,id DESC LIMIT ?",(task_id,_limit(limit)))

    def _effect(self,kind,assignment_id,payload):
        id,t=_id(),_now()
        payload={**payload,"host_request_id":new_host_id()}
        self.db.execute("INSERT INTO effects VALUES(?,?,?,?,?,?,?,?,?)",(id,kind,assignment_id,_json(payload), "pending",None,None,t,t))
        return id

    def create_assignment(self,task_id,worker_profile,source=None,prompt=""):
        _text(worker_profile,"worker_profile",512); _text(prompt,"prompt",32768,empty=True)
        id,t=_id(),_now()
        with self.tx():
            self._chat_mutation("assign.create",source,[task_id,worker_profile,prompt])
            prior=self._prior_call("assignments",source)
            if prior:
                if (prior["task_id"],prior["worker_profile"],prior["prompt"])!=(task_id,worker_profile,prompt):
                    raise ValueError("assignment call identity reused with different arguments")
                return {**prior,"duplicate":True}
            task=self.get_task(task_id)
            if task["status"] in ("backlog","done"): raise ValueError("task not authorized to dispatch")
            try:
                self.db.execute("INSERT INTO assignments VALUES(?,?,?,?,?,?,?,?,?)",
                    (id,task_id,worker_profile,None,"pending",prompt,_json(source),t,t))
            except sqlite3.IntegrityError as e:
                raise ValueError("task already has active assignment") from e
            self._link_chat(task_id,source)
            self._effect("create",id,{"worker_profile":worker_profile,"task_id":task_id,"revision":task["revision"]})
        return self.get_assignment(id)

    def bind_assignment(self,assignment_id,session_id,effect_id=None,owner=None):
        _text(session_id,"session_id",512)
        with self.tx():
            a=self.get_assignment(assignment_id)
            if a["status"]!="pending" or a["session_id"] is not None:
                raise ValueError("assignment already bound or inactive")
            if effect_id is not None:
                e=self._required("effects",effect_id)
                if e["kind"]!="create" or e["assignment_id"]!=assignment_id or e["state"]!="dispatching" or e["owner"]!=owner:
                    raise ValueError("create effect ownership mismatch")
                self.db.execute("UPDATE effects SET state='done',result=?,updated_at=? WHERE id=?",(_json({"session_id":session_id}),_now(),effect_id))
            self.db.execute("UPDATE assignments SET session_id=?,status='bound',updated_at=? WHERE id=?",(session_id,_now(),assignment_id))
            revision=e["payload"].get("revision",1) if effect_id is not None else self.task_revision(a["task_id"])
            self._effect("send",assignment_id,{"session_id":session_id,"prompt":a["prompt"],"source":a["source"],"revision":revision})
            if revision==self.task_revision(a["task_id"]):
                self.db.execute("UPDATE tasks SET status='in_progress',updated_at=? WHERE id=? AND status='todo'",(_now(),a["task_id"]))
        return self.get_assignment(assignment_id)

    def queue_send(self,assignment_id,prompt,source=None):
        _text(prompt,"prompt",32768)
        with self.tx():
            self._chat_mutation("assign.send",source,[assignment_id,prompt])
            prior=self._prior_call("effects",source)
            if prior:
                if prior["assignment_id"]!=assignment_id or prior["payload"]["prompt"]!=prompt:
                    raise ValueError("send call identity reused with different arguments")
                return {**prior,"duplicate":True}
            a=self.get_assignment(assignment_id)
            if a["status"] not in {"bound","dispatched","waiting"} or not a["session_id"]:
                raise ValueError("assignment not available")
            task=self.get_task(a["task_id"])
            if task["status"] in {"backlog","done"}: raise ValueError("task not authorized to continue")
            self._link_chat(a["task_id"],source)
            id=self._effect("send",assignment_id,{"session_id":a["session_id"],"prompt":prompt,"source":source,"revision":task["revision"]})
        return self._required("effects",id)

    def transition_assignment(self,assignment_id,state,source=None):
        if state not in ASSIGN_STATES: raise ValueError("invalid assignment state")
        with self.tx():
            a=self.get_assignment(assignment_id)
            if not self._chat_mutation("assign.transition",source,[assignment_id,state]): return {**a,"duplicate":True}
            self._link_chat(a["task_id"],source)
            if a["status"] not in ACTIVE and state!=a["status"]: raise ValueError("terminal assignment")
            if state in {"bound","dispatched","waiting"} and not a["session_id"]: raise ValueError("assignment not bound")
            if state=="pending" and a["status"]!="pending": raise ValueError("cannot return to pending")
            self.db.execute("UPDATE assignments SET status=?,updated_at=? WHERE id=?",(state,_now(),assignment_id))
        return self.get_assignment(assignment_id)

    def report_binding(self, assignment_id, message_id):
        row=self._one("SELECT * FROM effects WHERE kind='send' AND assignment_id=? AND json_extract(payload,'$.host_request_id')=? AND state IN ('sent','dispatching','unknown')",(assignment_id,message_id))
        if row:
            return {"revision":row["payload"].get("revision"),"source_message_id":self._chat_source(row["payload"].get("source"))}
        return None

    def report_current(self, report_id):
        row=self._one("SELECT a.status,rr.report_id,rr.revision,coalesce(tr.revision,1) AS task_revision FROM reports r JOIN assignments a ON a.id=r.assignment_id LEFT JOIN report_revisions rr ON rr.report_id=r.id LEFT JOIN task_revisions tr ON tr.task_id=a.task_id WHERE r.id=?",(report_id,))
        return bool(row and row["status"] in ACTIVE and (row["report_id"] is None or row["revision"]==row["task_revision"]))

    def report_provenance(self, report_id):
        return self._one("SELECT revision,source_message_id FROM report_revisions WHERE report_id=?",(report_id,))

    def add_report(self,session_id,turn_id,call_id,kind,summary,evidence=None,next_step=None,*,binding=None,strict_revision=False):
        for k,v in (("session_id",session_id),("turn_id",turn_id),("call_id",call_id)):
            _text(v,k,512)
        if kind not in REPORT_KINDS: raise ValueError("invalid report kind")
        _text(summary,"summary",8192)
        if next_step is not None: _text(next_step,"next_step",4096)
        with self.tx():
            a=self.assignment_for_session(session_id)
            if a is None: raise ValueError("session has no assignment")
            existing=self._one("SELECT * FROM reports WHERE session_id=? AND turn_id=? AND call_id=?",(session_id,turn_id,call_id))
            if existing:
                if strict_revision and (existing["kind"],existing["summary"],existing["evidence"],existing["next_step"])!=(kind,summary,evidence,next_step):
                    raise ValueError("report call identity reused with different arguments")
                return {**existing,"duplicate":True,"current":self.report_current(existing["id"])}
            id,t=_id(),_now()
            self.db.execute("INSERT INTO reports VALUES(?,?,?,?,?,?,?,?,?,?)",(id,a["id"],session_id,turn_id,call_id,kind,summary,_json(evidence),next_step,t))
            task=self.get_task(a["task_id"])
            if strict_revision:
                rev=(binding or {}).get("revision")
                self.db.execute("INSERT INTO report_revisions VALUES(?,?,?)",(id,rev,(binding or {}).get("source_message_id")))
            current=self.report_current(id)
            if current and task["status"] not in {"backlog","done"}:
                if kind in {"ready","completed"}:
                    # A report is evidence to review, not acceptance.
                    self.db.execute("UPDATE tasks SET status='review',blocked_reason=NULL,updated_at=? WHERE id=?",(t,a["task_id"]))
                elif kind in {"blocked","failed","question"}:
                    self.db.execute("UPDATE tasks SET blocked_reason=?,updated_at=? WHERE id=?",(summary,t,a["task_id"]))
            if kind!="progress" and a["status"] in ACTIVE and (current and task["status"] not in {"backlog","done"} or strict_revision):
                self._effect("notify",a["id"],{"report_id":id,"task_id":a["task_id"],"assignment_id":a["id"]})
            return {**self._required("reports",id),"duplicate":False,"current":current,**(self.report_provenance(id) or {})}

    def get_report(self,report_id):
        r=self._required("reports",report_id)
        return {**r,"current":self.report_current(report_id),**(self.report_provenance(report_id) or {})}

    def list_reports(self,task_id,limit=30):
        return self._all("SELECT r.* FROM reports r JOIN assignments a ON a.id=r.assignment_id WHERE a.task_id=? ORDER BY r.created_at DESC,r.id DESC LIMIT ?",(task_id,_limit(limit)))

    def ack_report(self,report_id):
        """Confirm Router processed a known notification; not proof of user delivery."""
        with self.tx():
            self.get_report(report_id)
            e=self._one("SELECT * FROM effects WHERE kind='notify' AND json_extract(payload,'$.report_id')=?",(report_id,))
            if e is None:
                return {"report_id":report_id,"acknowledged":False,"state":None}
            if e["state"]=="sent":
                self.db.execute("UPDATE effects SET state='done',updated_at=? WHERE id=?",(_now(),e["id"]))
                return {"report_id":report_id,"acknowledged":True,"state":"done"}
            return {"report_id":report_id,"acknowledged":e["state"]=="done","state":e["state"]}

    def get_memory(self,scope,key):
        return self._one("SELECT * FROM memory WHERE scope=? AND key=?",(scope,key))

    def put_memory(self,scope,key,value,source,expected_revision=None,*,explicit=False):
        _text(scope,"scope",512);_text(key,"key",512);_text(value,"value",8192)
        if source is None: raise ValueError("memory source required")
        with self.tx():
            old=self.get_memory(scope,key)
            if not self._chat_mutation("memory.put",source,[scope,key,value,expected_revision]): return {**old,"duplicate":True}
            actual=old["revision"] if old else 0
            if expected_revision is not None and actual!=expected_revision: raise ValueError("memory revision conflict")
            if old and not old["active"] and not explicit: raise ValueError("forgotten memory cannot be automatically reinstated")
            self.db.execute("INSERT INTO memory VALUES(?,?,?,?,?,?,?) ON CONFLICT(scope,key) DO UPDATE SET value=excluded.value,source=excluded.source,revision=excluded.revision,active=1,updated_at=excluded.updated_at",(scope,key,value,_json(source),actual+1,1,_now()))
            self.db.execute("INSERT INTO settings VALUES('memory_epoch',1) ON CONFLICT(key) DO UPDATE SET value=cast(value AS INTEGER)+1")
        return self.get_memory(scope,key)

    def forget_memory(self,scope,key,expected_revision=None,source=None):
        with self.tx():
            old=self.get_memory(scope,key)
            if old is None: raise ValueError("memory not found")
            if not self._chat_mutation("memory.forget",source,[scope,key,expected_revision]): return {**old,"duplicate":True}
            if expected_revision is not None and old["revision"]!=expected_revision: raise ValueError("memory revision conflict")
            self.db.execute("UPDATE memory SET active=0,value='',source=NULL,revision=revision+1,updated_at=? WHERE scope=? AND key=?",(_now(),scope,key))
            self.db.execute("INSERT INTO settings VALUES('memory_epoch',1) ON CONFLICT(key) DO UPDATE SET value=cast(value AS INTEGER)+1")
        return self.get_memory(scope,key)

    def search_memory(self,query=None,scope=None,limit=30):
        sql="SELECT * FROM memory WHERE active=1"; params=[]
        if scope is not None: sql+=" AND scope=?";params.append(scope)
        if query:
            _text(query,"query",1024)
            sql+=" AND (instr(lower(key),lower(?))>0 OR instr(lower(value),lower(?))>0)";params.extend([query,query])
        return self._all(sql+" ORDER BY updated_at DESC,scope,key LIMIT ?",(*params,_limit(limit)))

    def claim_effect(self,owner):
        _text(owner,"owner",512)
        with self.tx():
            e=self._one("""SELECT e.*, a.status AS assignment_status, t.status AS task_status FROM effects e
                JOIN assignments a ON a.id=e.assignment_id JOIN tasks t ON t.id=a.task_id
                WHERE e.state='pending'
                  AND (e.kind='notify' OR (a.status<>'unknown' AND NOT EXISTS (
                    SELECT 1 FROM effects prior WHERE prior.assignment_id=e.assignment_id
                    AND prior.rowid<e.rowid AND prior.kind IN ('create','send')
                    AND prior.state IN ('pending','dispatching','unknown')
                  )))
                ORDER BY e.rowid LIMIT 1""")
            if e is None:return None
            assignment_status,task_status=e.pop("assignment_status"),e.pop("task_status")
            # Old/cancelled assignments must never launch new RPCs. Notifications may still be useful.
            t=_now()
            if e["kind"]!="notify" and (assignment_status not in ACTIVE or task_status in {"backlog","done"}):
                result={"skipped":"inactive"}
                self.db.execute("UPDATE effects SET state='done',result=?,updated_at=? WHERE id=?",(_json(result),t,e["id"]))
                return {**e,"state":"done","result":result,"updated_at":t,"skipped":True}
            self.db.execute("UPDATE effects SET state='dispatching',owner=?,updated_at=? WHERE id=?",(owner,t,e["id"]))
            return {**e,"state":"dispatching","owner":owner,"updated_at":t}

    def finish_effect(self,effect_id,owner,state,result=None):
        if state not in {"sent","unknown","done"}: raise ValueError("invalid effect terminal state")
        with self.tx():
            e=self._required("effects",effect_id)
            if e["state"]!="dispatching" or e["owner"]!=owner: raise ValueError("effect owner mismatch")
            self.db.execute("UPDATE effects SET state=?,result=?,updated_at=? WHERE id=?",(state,_json(result),_now(),effect_id))
            a=self.get_assignment(e["assignment_id"]) if e["kind"] in {"create","send"} else None
            if a and a["status"] in ACTIVE:
                if state=="unknown":
                    self.db.execute("UPDATE assignments SET status='unknown',updated_at=? WHERE id=?",(_now(),a["id"]))
                elif e["kind"]=="send" and state=="sent":
                    self.db.execute("UPDATE assignments SET status='dispatched',updated_at=? WHERE id=?",(_now(),a["id"]))
                    if e["payload"].get("revision",1)==self.task_revision(a["task_id"]):
                        self.db.execute("UPDATE tasks SET status='in_progress',updated_at=? WHERE id=? AND status='todo'",(_now(),a["task_id"]))
                elif state=="done" and isinstance(result,dict) and "rejected" in result:
                    status="failed" if e["kind"]=="create" else "waiting"
                    self.db.execute("UPDATE assignments SET status=?,updated_at=? WHERE id=?",(status,_now(),a["id"]))
                    if e["payload"].get("revision",1)==self.task_revision(a["task_id"]):
                        self.db.execute("UPDATE tasks SET blocked_reason=?,updated_at=? WHERE id=? AND status NOT IN ('backlog','done')",
                            (("Host rejected "+e["kind"]+": "+str(result["rejected"]))[:2048],_now(),a["task_id"]))
        return self._required("effects",effect_id)

    def resolve_send(self,effect_id,message_id,turn_id):
        """Caller must independently confirm the known session's saved/bound input."""
        _text(message_id,"message_id",512)
        _text(turn_id,"turn_id",512)
        with self.tx():
            e=self._required("effects",effect_id)
            if e["kind"]!="send" or e["state"]!="unknown" or e["payload"]["host_request_id"]!=message_id:
                raise ValueError("unknown send correlation mismatch")
            self.db.execute("UPDATE effects SET state='sent',result=?,updated_at=? WHERE id=?",
                (_json({"message_id":message_id,"turn_id":turn_id,"bound":True}),_now(),effect_id))
            a=self.get_assignment(e["assignment_id"])
            if a["status"]=="unknown":
                self.db.execute("UPDATE assignments SET status='dispatched',updated_at=? WHERE id=?",(_now(),a["id"]))
        return self._required("effects",effect_id)

    def recover_effects(self,owner):
        """Only call once preceding owner is confirmed stopped; never retry unknown."""
        with self.tx():
            t=_now()
            self.db.execute("UPDATE assignments SET status='unknown',updated_at=? WHERE status IN "+ACTIVE_SQL+
                " AND id IN (SELECT assignment_id FROM effects WHERE state='dispatching' AND owner<>? AND kind IN ('create','send'))",(t,owner))
            return self.db.execute("UPDATE effects SET state='unknown',updated_at=? WHERE state='dispatching' AND owner<>?",(t,owner)).rowcount

    def get_effect(self,effect_id):
        return self._required("effects",effect_id)

    def list_effects(self,state=None,limit=30):
        if state is not None and state not in EFFECT_STATES: raise ValueError("invalid effect state")
        return self._all("SELECT * FROM effects"+(" WHERE state=?" if state else "")+" ORDER BY created_at DESC,id DESC LIMIT ?",((state,) if state else ())+(_limit(limit),))
