"""Durable public chat + narrow local IPC. Host remains the execution owner."""
import json
import os
from pathlib import Path
import secrets
import socket
import socketserver
import struct
import tempfile
import threading
import time
import uuid

FRAME_MAX = 2 * 1024 * 1024
TEXT_MAX = 32768
IPC_TIMEOUT = 1.5
SCHEMA = """
CREATE TABLE IF NOT EXISTS chat_messages (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 id TEXT NOT NULL UNIQUE,
 direction TEXT NOT NULL CHECK(direction IN ('user','reply','report')),
 text TEXT NOT NULL,
 reply_to TEXT REFERENCES chat_messages(id),
 task_id TEXT, report_id TEXT, kind TEXT NOT NULL,
 created_at INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','claimed','handled','unknown')),
 claim_session TEXT, claim_turn TEXT, call_id TEXT
);
CREATE INDEX IF NOT EXISTS chat_pending ON chat_messages(state,seq) WHERE direction!='reply';
CREATE INDEX IF NOT EXISTS chat_claim ON chat_messages(claim_session,claim_turn,state,seq);
CREATE INDEX IF NOT EXISTS chat_reply_parent ON chat_messages(reply_to,claim_session,claim_turn) WHERE direction='reply';
CREATE UNIQUE INDEX IF NOT EXISTS chat_reply_call ON chat_messages(claim_session,claim_turn,call_id)
 WHERE direction='reply';
"""
PUBLIC_FIELDS = ("seq","id","direction","text","reply_to","task_id","report_id",
                 "kind","created_at","state")


def _now():
    return time.time_ns() // 1_000_000


def _text(value, name, maximum=TEXT_MAX):
    if not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > maximum:
        raise ValueError(f"invalid {name}")
    return value


def _uuid(value, name):
    # Canonicalize UUID spelling so the same retry cannot create two rows.
    try:
        return uuid.UUID(_text(value, name, 36)).hex
    except (ValueError, AttributeError) as exc:
        raise ValueError(f"invalid {name}: UUID required") from exc


def _identity(context, call=False):
    keys = ("session_id","turn_id","call_id") if call else ("session_id","turn_id")
    return tuple(_text(context.get(k), k, 512) for k in keys)


def _limit(value, maximum):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"limit must be 1..{maximum}")
    return value


def _encoded(value):
    return json.dumps(value, ensure_ascii=False, separators=(",",":")).encode("utf-8")


class ChatStore:
    def __init__(self, store):
        self.store = store
        self.db = store.db
        self.lock = store.lock
        with self.lock:
            self.db.executescript(SCHEMA)

    def _get(self, message_id):
        row = self.db.execute("SELECT * FROM chat_messages WHERE id=?", (message_id,)).fetchone()
        return dict(row) if row is not None else None

    def get(self, message_id):
        with self.lock:
            row = self._get(_text(message_id, "message_id", 512))
            if row is None:
                raise ValueError("chat message not found")
            return row

    @staticmethod
    def public(row):
        return {field:row[field] for field in PUBLIC_FIELDS}

    def submit(self, message_id, text):
        message_id = _uuid(message_id, "message_id")
        _text(text, "text")
        with self.store.tx():
            row = self._get(message_id)
            if row is None:
                self.db.execute("""INSERT INTO chat_messages(id,direction,text,kind,created_at,state)
                                   VALUES(?,'user',?,'input',?,'pending')""", (message_id,text,_now()))
                row = self._get(message_id)
            elif row["direction"] != "user" or row["text"] != text:
                raise ValueError("message id already used with different input")
            return self.public(row)

    def enqueue_report(self, report_id, text, reply_to=None, task_id=None, *, kind="report"):
        # Deterministic ID: reprocessing a stored outbox notification cannot
        # duplicate its pending inbox record.
        if kind not in ("report", "helper_result"):
            raise ValueError("invalid inbox event kind")
        mid = "report-" + _text(report_id, "report_id", 480)
        _text(text, "text")
        if task_id is not None:
            _text(task_id, "task_id", 512)
        with self.store.tx():
            if reply_to is not None:
                parent = self._get(reply_to)
                if parent is None or parent["direction"] != "user":
                    raise ValueError("report parent is not a chat user input")
            row = self._get(mid)
            if row is None:
                self.db.execute("""INSERT INTO chat_messages(id,direction,text,reply_to,task_id,
                    report_id,kind,created_at,state) VALUES(?,'report',?,?,?,?,?,?,'pending')""",
                    (mid,text,reply_to,task_id,report_id,kind,_now()))
                row = self._get(mid)
            elif (row["text"],row["reply_to"],row["task_id"],row["kind"]) != (text,reply_to,task_id,kind):
                raise ValueError("report id already used with different chat event")
            return self.public(row)

    def enqueue_helper(self, report_id, text, reply_to):
        return self.enqueue_report(report_id,text,reply_to,kind="helper_result")

    def claim(self, context, limit=8):
        sid,tid = _identity(context)
        limit = _limit(limit, 16)
        with self.store.tx():
            # A repeated read returns the same unacknowledged claim. Only
            # explicit completion advances to the next batch.
            rows = self.db.execute("""SELECT * FROM chat_messages WHERE claim_session=? AND claim_turn=?
                AND state='claimed' ORDER BY seq""", (sid,tid)).fetchall()
            if not rows:
                if self.db.execute("""SELECT 1 FROM chat_messages WHERE state='claimed' LIMIT 1""").fetchone():
                    raise ValueError("previous Router claim not resolved")
                rows = self.db.execute("""SELECT * FROM chat_messages WHERE state='pending'
                    AND direction!='reply' ORDER BY seq LIMIT ?""", (limit,)).fetchall()
                if rows:
                    self.db.executemany("""UPDATE chat_messages SET state='claimed',claim_session=?,claim_turn=?
                        WHERE id=?""", ((sid,tid,row["id"]) for row in rows))
                    rows = [self._get(row["id"]) for row in rows]
            return [self.public(row) for row in rows]

    def source(self, context, message_id):
        sid,tid,call = _identity(context, True)
        row = self.get(message_id)
        if (row["direction"],row["state"],row["claim_session"],row["claim_turn"]) != ("user","claimed",sid,tid):
            raise ValueError("chat user input is not claimed by this Router turn")
        return {"host_id":context.get("host_id"),"agent_id":context.get("agent_id"),
                "session_id":sid,"turn_id":tid,"call_id":call,
                "chat_message_id":row["id"],"received_at":row["created_at"]}

    def finish(self, context, message_id):
        sid,tid = _identity(context)
        with self.store.tx():
            row = self._get(message_id)
            if not row or row["direction"] == "reply" or (row["claim_session"],row["claim_turn"]) != (sid,tid) or row["state"] not in ("claimed","handled"):
                raise ValueError("chat message is not owned by this Router turn")
            if row["state"] == "claimed" and row["direction"] == "user" and not self.db.execute(
                    """SELECT 1 FROM chat_messages WHERE direction='reply' AND reply_to=?
                        AND claim_session=? AND claim_turn=? LIMIT 1""", (message_id,sid,tid)).fetchone():
                raise ValueError("user input requires a durable public reply before finish")
            self.db.execute("UPDATE chat_messages SET state='handled' WHERE id=?", (message_id,))
            return self.public(self._get(message_id))

    def finish_turn(self, context):
        """Unacknowledged claimed inputs are ambiguous, never replay automatically."""
        sid,tid = _identity(context)
        with self.store.tx():
            return self.db.execute("""UPDATE chat_messages SET state='unknown'
                WHERE state='claimed' AND claim_session=? AND claim_turn=?""", (sid,tid)).rowcount

    def claimed_turns(self, session_id):
        with self.lock:
            return [row[0] for row in self.db.execute("""SELECT DISTINCT claim_turn FROM chat_messages
                WHERE state='claimed' AND claim_session=?""", (_text(session_id,"session_id",512),))]

    def recover(self):
        # Caller must hold the existing single dispatcher process lease.
        with self.store.tx():
            return self.db.execute("UPDATE chat_messages SET state='unknown' WHERE state='claimed'").rowcount

    def reply(self, context, reply_to, text, kind="answer", task_id=None, report_id=None, reply_id=None):
        sid,tid,call = _identity(context, True)
        _text(text, "text")
        _text(kind, "kind", 64)
        if task_id is not None:
            _text(task_id, "task_id", 512)
        if report_id is not None:
            _text(report_id, "report_id", 480)
        mid = _uuid(reply_id, "reply_id") if reply_id is not None else uuid.uuid4().hex
        with self.store.tx():
            parent = self._get(reply_to)
            if parent is None or parent["direction"] not in ("user","report"):
                raise ValueError("reply target is not an input")
            # A report can be a standalone notification if an older task had
            # no chat origin. Its internal event is never a public user message.
            if parent["direction"] == "report":
                if report_id != parent["report_id"] or task_id != parent["task_id"]:
                    raise ValueError("report reply relation mismatch")
                visible_parent = parent["reply_to"]
            else:
                visible_parent = parent["id"]
            payload = (visible_parent,text,kind,task_id,report_id)
            prior = self.db.execute("""SELECT * FROM chat_messages WHERE direction='reply'
                AND claim_session=? AND claim_turn=? AND call_id=?""", (sid,tid,call)).fetchone()
            explicit = self._get(mid) if reply_id is not None else None
            if prior is not None or explicit is not None:
                existing = dict(prior) if prior is not None else explicit
                if ((prior is not None and reply_id is not None and existing["id"] != mid) or
                    existing["direction"] != "reply" or tuple(existing[key] for key in
                    ("reply_to","text","kind","task_id","report_id")) != payload):
                    raise ValueError("reply id or tool call reused with different arguments")
                return self.public(existing)
            authority = parent
            if report_id is not None:
                authority = self._get("report-"+report_id)
                if (not authority or authority["reply_to"] != visible_parent or
                    authority["task_id"] != task_id):
                    raise ValueError("matching report event required for report reply")
            if (authority["state"],authority["claim_session"],authority["claim_turn"]) not in (
                    ("claimed",sid,tid),("handled",sid,tid)):
                raise ValueError("reply input is not owned by this Router turn")
            self.db.execute("""INSERT INTO chat_messages(id,direction,text,reply_to,task_id,report_id,
                kind,created_at,state,claim_session,claim_turn,call_id)
                VALUES(?,'reply',?,?,?,?,?,?,'handled',?,?,?)""",
                (mid,text,visible_parent,task_id,report_id,kind,_now(),sid,tid,call))
            return self.public(self._get(mid))

    def history(self, after_seq=None, before_seq=None, limit=50):
        limit = _limit(limit, 50)
        if after_seq is not None and before_seq is not None:
            raise ValueError("choose one history cursor")
        for cursor in (after_seq,before_seq):
            if cursor is not None and (type(cursor) is not int or not 0 <= cursor <= 2**63-1):
                raise ValueError("invalid history cursor")
        direction = "ASC" if after_seq is not None else "DESC"
        select = "SELECT * FROM chat_messages WHERE direction!='report'"
        params = ()
        if after_seq is not None:
            select += " AND seq>?"
            params = (after_seq,)
        elif before_seq is not None:
            select += " AND seq<?"
            params = (before_seq,)
        with self.lock:
            rows = self.db.execute(select+" ORDER BY seq "+direction+" LIMIT ?", (*params,limit+1))
            items, size, more = [], 0, False
            for row in rows:
                item = self.public(row)
                size += len(_encoded(item))
                if len(items) >= limit or size > FRAME_MAX//2:
                    more = True
                    break
                items.append(item)
            if direction == "DESC":
                items.reverse()
            return {"items":items,"has_more":more}

    def pending_head(self):
        with self.lock:
            row = self.db.execute("""SELECT seq FROM chat_messages WHERE state='pending'
                AND direction!='reply' ORDER BY seq LIMIT 1""").fetchone()
            return row[0] if row is not None else None

    def has_pending(self):
        return self.pending_head() is not None

    def status(self):
        with self.lock:
            counts = dict.fromkeys(("pending","claimed","handled","unknown"), 0)
            for state,n in self.db.execute("""SELECT state,count(*) FROM chat_messages
                    WHERE direction!='reply' GROUP BY state"""):
                counts[state] = n
            counts["latest_seq"] = self.db.execute("""SELECT coalesce(max(seq),0) FROM chat_messages
                WHERE direction!='report'""").fetchone()[0]
            return counts


def _recv_exact(sock, n):
    out = bytearray()
    while len(out) < n:
        part = sock.recv(n-len(out))
        if not part:
            raise OSError("incomplete chat IPC frame")
        out.extend(part)
    return bytes(out)


def _recv(sock):
    n = struct.unpack("!I", _recv_exact(sock, 4))[0]
    if not 0 < n <= FRAME_MAX:
        raise ValueError("invalid chat IPC frame length")
    return json.loads(_recv_exact(sock, n))


def _send(sock, obj):
    raw = _encoded(obj)
    if not 0 < len(raw) <= FRAME_MAX:
        raise ValueError("chat IPC frame exceeds limit")
    sock.sendall(struct.pack("!I", len(raw))+raw)


class _Handler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(IPC_TIMEOUT)
        try:
            req = _recv(self.request)
            if not isinstance(req,dict) or set(req) != {"token","method","params"} or not isinstance(req["token"],str) or not secrets.compare_digest(req["token"],self.server.token):
                raise ValueError("chat IPC authentication failed")
            params = req["params"]
            methods = {"submit":self.server.chat.submit,"history":self.server.chat.history,"status":self.server.chat.status}
            method = req["method"]
            if not isinstance(method,str) or method not in methods or not isinstance(params,dict):
                raise ValueError("invalid chat IPC request")
            result = methods[method](**params)
            if method == "status":
                result.update(self.server.status_extra())
            if method == "submit":
                self.server.wake()
            _send(self.request, {"ok":True,"result":result})
        except (ValueError,TypeError,KeyError,UnicodeError,OSError) as exc:
            try:
                _send(self.request, {"ok":False,"error":str(exc)[:512]})
            except (ValueError,OSError):
                pass


class ChatIPC:
    """Private loopback transport. Same-OS-user processes are not sandboxed."""
    def __init__(self, chat, db_path, wake=lambda:None, status_extra=lambda:{}):
        self.path = Path(str(db_path)+".chat.json")
        self.server = socketserver.TCPServer(("127.0.0.1",0), _Handler)
        self.server.chat,self.server.token,self.server.wake = chat,secrets.token_hex(32),wake
        self.server.status_extra = status_extra
        self.thread = threading.Thread(target=self.server.serve_forever, args=(.1,), daemon=True)
        # The process lease must already be held. Descriptor scoped to that
        # process generation; parent directory must also be private on Windows.
        fd,tmp = tempfile.mkstemp(prefix=self.path.name+".", dir=self.path.parent)
        try:
            with os.fdopen(fd,"wb") as f:
                f.write(_encoded({"version":1,"port":self.server.server_address[1],"token":self.server.token}))
            os.replace(tmp,self.path)
            self.thread.start()
        except BaseException:
            self.server.server_close()
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise

    def close(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
        try:
            if json.loads(self.path.read_bytes()).get("token") == self.server.token:
                self.path.unlink()
        except (FileNotFoundError,ValueError):
            pass


class ChatClient:
    def __init__(self, db_path):
        self.path = Path(str(db_path)+".chat.json")

    def _call(self, method, params):
        # Re-read each time for reconnect after backend restart.
        endpoint = json.loads(self.path.read_bytes())
        port, token = endpoint.get("port"), endpoint.get("token")
        if endpoint.get("version") != 1 or type(port) is not int or not 1 <= port <= 65535 or not isinstance(token,str) or len(token) != 64:
            raise ValueError("invalid local chat endpoint")
        with socket.create_connection(("127.0.0.1",port), timeout=IPC_TIMEOUT) as sock:
            _send(sock, {"token":token,"method":method,"params":params})
            reply = _recv(sock)
        if reply.get("ok") is not True:
            raise ValueError(reply.get("error","chat IPC failed"))
        return reply["result"]

    def submit(self, message_id, text):
        return self._call("submit", {"message_id":message_id,"text":text})

    def history(self, after_seq=None, before_seq=None, limit=50):
        return self._call("history", {"after_seq":after_seq,"before_seq":before_seq,"limit":limit})

    def status(self):
        return self._call("status", {})
