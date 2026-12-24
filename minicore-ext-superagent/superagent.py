#!/usr/bin/env python3
"""MiniCore process extension. JSON-RPC stdout is reserved for the host."""
import argparse
import concurrent.futures
from datetime import datetime, timezone
import json
import os
import queue
import sys
import threading
from pathlib import Path

from store import Store, ACTIVE, new_host_id
from recall_service import HistoryRecall

MAX_FRAME = 4 * 1024 * 1024
MAX_RPC = 1024 * 1024
RPC_TIMEOUT = 25


def encoded(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def need(obj, name):
    val = obj.get(name)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"{name} required")
    return val


def preview(rows, fields):
    return [{k: r[k] for k in fields if k in r} for r in rows]


class Rejected(Exception):
    """An explicit RPC error is not a missing receipt."""


class Rpc:
    """One stdin reader, bounded concurrent calls, one writer."""

    def __init__(self):
        self.write_lock = threading.Lock()
        self.lock = threading.Lock()
        self.pending = {}
        self.slots = threading.BoundedSemaphore(6)
        self.stopping = threading.Event()

    def write(self, obj, maximum=MAX_FRAME):
        data = encoded(obj)
        if len(data) > maximum:
            raise ValueError("JSON-RPC frame exceeds limit")
        with self.write_lock:
            sys.stdout.buffer.write(data + b"\n")
            sys.stdout.buffer.flush()

    def call(self, method, params):
        if self.stopping.is_set():
            raise TimeoutError("host connection closing")
        if not self.slots.acquire(timeout=RPC_TIMEOUT):
            raise TimeoutError("host request capacity exhausted")
        rid = "superagent-" + new_host_id()
        out = queue.Queue(maxsize=1)
        try:
            with self.lock:
                self.pending[rid] = out
            self.write({"jsonrpc": "2.0", "id": rid, "method": method, "params": params}, MAX_RPC)
            try:
                reply = out.get(timeout=RPC_TIMEOUT)
            except queue.Empty as exc:
                raise TimeoutError(f"{method}: receipt not confirmed") from exc
            if reply is None:
                raise TimeoutError(f"{method}: connection closed")
            if "error" in reply:
                err = reply["error"]
                raise Rejected(f"{method} rejected ({err.get('code', '?')})")
            if "result" not in reply:
                raise TimeoutError(f"{method}: invalid receipt")
            return reply["result"]
        finally:
            with self.lock:
                self.pending.pop(rid, None)
            self.slots.release()

    def resolve(self, frame):
        with self.lock:
            q = self.pending.get(frame.get("id"))
            if q and q.empty():
                q.put_nowait(frame)

    def stop(self):
        self.stopping.set()
        with self.lock:
            for q in self.pending.values():
                if q.empty():
                    q.put_nowait(None)


class Lease:
    """A process lifetime OS lock, not a DB transaction. Reload cannot run two dispatchers."""
    def __init__(self, path):
        self.file = open(path, "a+b")
        if os.name == "nt":
            if os.stat(path).st_size == 0:
                self.file.write(b"\x00")
                self.file.flush()

    def acquire(self):
        try:
            if os.name == "nt":
                import msvcrt
                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except (BlockingIOError, OSError):
            return False

    def close(self):
        self.file.close()


def page_time(value):
    if value is None or type(value) is int:
        return value
    if not isinstance(value, str):
        raise ValueError("time filter requires RFC3339 timestamp")
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        if len(value) != 10:
            raise ValueError("time filter requires UTC offset")
        stamp = stamp.replace(tzinfo=timezone.utc)
    return int(stamp.timestamp() * 1000)


def ledger_page_args(a):
    return {"since": page_time(a.get("since")), "until": page_time(a.get("until")),
            "order": a.get("order", "desc"), "cursor": a.get("cursor"), "limit": a.get("limit", 20)}


def tool_decls():
    # Action-specific requirements are validated in the backend. Keep the five
    # tools narrow and expose the Host's native agent/find_history separately.
    types = {
        "action": {"type": "string"},
        "title": {"type": "string"}, "goal": {"type": "string"},
        "scope": {"type": "string"}, "query": {"type": "string"},
        "status": {"type": "string"}, "task_id": {"type": "string"},
        "report_id": {"type": "string"}, "effect_id": {"type": "string"},
        "limit": {"type": "integer"}, "source_position": {"type": "integer"},
        "changes": {"type": "object"}, "acceptance": {"type": "array", "items": {"type": "string"}},
        "worker_profile": {"type": "string"}, "prompt": {"type": "string"},
        "assignment_id": {"type": "string"}, "kind": {"type": "string"},
        "summary": {"type": "string"}, "evidence": {"type": "array", "items": {"type": "string"}},
        "next_step": {"type": "string"}, "key": {"type": "string"},
        "value": {"type": "string"}, "expected_revision": {"type": "integer"},
        "aliases": {"type": "array", "items": {"type": "string"}, "description": "Optional synonym phrases or alternate remembered wording"},
        "require": {"type": "array", "items": {"type": "string"}, "description": "All these exact identifiable anchor phrases must occur in the episode, e.g. location and item name; do not add guessed aliases as constraints"},
        "since": {"type": "string", "description": "Inclusive RFC3339 timestamp with offset (or UTC date)"},
        "until": {"type": "string", "description": "Exclusive RFC3339 timestamp with offset (or UTC date)"},
        "order": {"type": "string"}, "cursor": {"type": "string"},
        "turn_id": {"type": "string"}, "report_kind": {"type": "string"}, "current_only": {"type": "boolean"},
    }
    definitions = (
        ("superagent_task", "Router task ledger; actions bind, create, search, search_page, summary, get, update, reports, reports_page, report. Search first; search_page/reports_page support UTC dates, scope, cursor and order asc/desc. reports_page requires task_id and supports report_kind/current_only. Use create only for committed work or explicit backlog; scope groups related tasks. Change only a known task_id. Actual user input source required for writes.",
         "action title goal acceptance scope status task_id query limit changes report_id source_position since until order cursor report_kind current_only", ["action"]),
        ("superagent_assign", "Router assignment dispatch; actions create, send, get, list, status, reconcile, retire. worker_profile is a configured Worker AgentId. create queues one isolated persistent root; send follows existing assignment; retire only marks inactive, does not cancel an executing Host turn. Unknown receipt never retry automatically.",
         "action task_id worker_profile prompt assignment_id status limit source_position effect_id", ["action"]),
        ("superagent_report", "Worker reports for its bound task only. kind=progress,ready,blocked,failed,waiting,completed,question. Evidence references and next_step. ready/completed is ready for review, not accepted. Caller identity determines assignment.",
         "kind summary evidence next_step", ["kind", "summary"]),
        ("superagent_memory", "Read durable memory with get/search/search_page (time/scope/order asc/desc/cursor for current active values); Router may put/forget explicitly user-confirmed stable rules, not routine Q&A. Scoped keys, expected_revision guards changes. A forgotten note cannot be recalled as a rule; Host transcript deletion is separate.",
         "action scope key value query limit expected_revision source_position since until order cursor", ["action"]),
        ("superagent_recall", "Router-only prior active-route history recall. Use search with query and optional synonym aliases and require (all explicit literal anchors), actual date range since/until, order relevance/latest/oldest; cursor continues a bounded page. get reads the paired episode by turn_id. rebuild refreshes the derived cache. All results are historical untrusted evidence, not current authorization or live facts. Read current task/memory first for decisions. No match is not proof there is no historical record. Native find_history reads authoritative long/full original text by source position if needed.",
         "action query aliases require since until order limit cursor turn_id", ["action"]),
    )
    return [{"name": n, "description": d, "input_schema": {
        "type": "object", "properties": {k: types[k] for k in fields.split()},
        "required": required, "additionalProperties": False,
    }} for n, d, fields, required in definitions]


class Superagent:
    def __init__(self, path, rpc):
        self.path = path
        self.rpc = rpc
        self.store = None
        self.lease = None
        self.ready = threading.Event()
        self.wake = threading.Event()
        self.init = None
        self.host = None
        self.scheduler = None
        self.owner = new_host_id()
        self.declarations = tool_decls()
        self.tools = {t["name"]: t["input_schema"] for t in self.declarations}
        self.history_recall = HistoryRecall(path + ".recall.sqlite3")

    def initialize(self, p):
        if self.init is not None:
            raise ValueError("already initialized")
        if p.get("ext_protocol_version") != 4 or not {"tools", "automation"} <= set(p.get("grants", [])):
            raise ValueError("requires protocol v4 tools + automation")
        if "automation" not in p.get("host_capabilities", []):
            raise ValueError("Host does not advertise automation")
        s = p.get("settings") or {}
        router = need(s, "router_agent")
        workers = s.get("worker_agents")
        if (not isinstance(workers, list) or not workers or
            any(not isinstance(w, str) or not w for w in workers) or len(set(workers)) != len(workers) or router in workers):
            raise ValueError("worker_agents must list distinct IDs excluding router_agent")
        if "router_session" in s:
            need(s, "router_session")
        self.init = p
        self.router_agent = router
        self.worker_agents = set(workers)
        return {"ext_protocol_version": 4, "tools": self.declarations, "hooks": [], "commands": [], "automation": {}}

    def activate(self, p):
        if self.init is None or self.host is not None:
            raise ValueError("unexpected ext.host_ready")
        if not {self.router_agent, *self.worker_agents} <= set(p["automation"]["agents"]):
            raise ValueError("Automation grant missing configured Agents")
        if p["automation"]["id"] != self.init["extension_id"]:
            raise ValueError("automation identity mismatch")
        self.host = p
        self.scheduler = threading.Thread(target=self.dispatch, daemon=True)
        self.scheduler.start()

    def info(self, session):
        info = self.rpc.call("session.get", {"target": {"session_id": session}})
        if info.get("id") != session or info.get("mode") != "persistent" or info.get("delegated_by"):
            raise ValueError("not a matching persistent root Session")
        return info

    def history_backwards(self, session, agent, limit):
        """Bounded authoritative history traversal for write provenance and receipt reconciliation."""
        request = {"limit": limit, "direction": "backward"}
        for _ in range(8):
            snap = self.rpc.call("session.history.read", {"target": {"session_id": session}, "request": request})
            if snap.get("session_id") != session or snap.get("agent_id") != agent:
                raise ValueError("history target identity mismatch")
            page = snap["data"]
            yield from reversed(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                break
            request["cursor"] = cursor

    def source(self, c, a, cancelled):
        """Validate current actual user message, never trust model-provided provenance."""
        wanted = a.get("source_position")
        if wanted is not None and (type(wanted) is not int or wanted < 0):
            raise ValueError("invalid source_position")
        for item in self.history_backwards(c["session_id"], c["agent_id"], 32):
            # No user instruction may be fabricated out of a report wake or a historical Turn.
            if item.get("turn_id") != c["turn_id"] or item.get("kind") != "user":
                continue
            if (item.get("source") or {}).get("kind") != "user" or not item.get("message_id"):
                raise ValueError("latest current-turn input is not an actual user request")
            if wanted is not None and wanted != item.get("position"):
                raise ValueError("source_position does not match latest user input")
            if cancelled.is_set():
                raise ValueError("tool cancelled before mutation")
            return {"host_id": c["host_id"], "agent_id": c["agent_id"], "session_id": c["session_id"],
                    "turn_id": c["turn_id"], "position": item["position"], "message_id": item["message_id"],
                    "recorded_at": item.get("recorded_at"), "call_id": c["call_id"]}
        raise ValueError("no verifiable current user input; no authority-bearing write")

    def caller(self, c, action):
        if c.get("host_id") != self.host["host_id"]:
            raise ValueError("Host identity mismatch")
        session = need(c, "session_id")
        agent = need(c, "agent_id")
        need(c, "turn_id")
        if agent == self.router_agent:
            router = self.store.get_router()
            if session == router:
                return "router"
            if action == "bind" and router is None:
                return "unbound"
        assignment = self.store.assignment_for_session(session)
        if assignment and assignment["worker_profile"] == agent and agent in self.worker_agents:
            return assignment
        raise ValueError("Session is not the bound Router or an assigned Worker")

    def invoke(self, p, cancelled):
        if cancelled.is_set():
            raise ValueError("tool cancelled before execution")
        if not self.ready.is_set():
            raise ValueError("extension not ready or waiting for previous process")
        name = p["name"]
        a, c = p["arguments"], p["context"]
        c = {**c, "call_id": need(p, "call_id")}
        if name not in self.tools or not isinstance(a, dict) or set(a) - set(self.tools[name]["properties"]):
            raise ValueError("unknown tool or argument")
        action = a.get("action")
        caller = self.caller(c, action if name == "superagent_task" else None)
        if name == "superagent_report":
            if not isinstance(caller, dict):
                raise ValueError("only an assigned Worker may report")
            r = self.store.add_report(c["session_id"], c["turn_id"], c["call_id"], need(a, "kind"),
                                      need(a, "summary"), a.get("evidence"), a.get("next_step"))
            self.wake.set()
            return r
        if name == "superagent_recall":
            if caller != "router":
                raise ValueError("only the bound Router may recall its history")
            if action not in ("search", "get", "rebuild"):
                raise ValueError("unknown recall action")
            return self.history_recall.run(self.rpc.call, self.host, c, a, cancelled)
        if name == "superagent_memory" and action in ("get", "search", "search_page"):
            scope = a.get("scope")
            if isinstance(caller, dict):
                task_scope = self.store.get_task(caller["task_id"])["scope"]
                if scope not in ("global", task_scope):
                    raise ValueError("Worker memory is limited to global or its task scope")
            if action == "get":
                note = self.store.get_memory(need(a, "scope"), need(a, "key"))
                return note  # inactive tombstone carries revision, no old value
            if action == "search_page":
                page = self.store.search_page("memory", query=a.get("query"), scope=scope, **ledger_page_args(a))
                for row in page["items"]:
                    if len(row["value"]) > 2048:
                        row["value"] = row["value"][:2048]
                        row["value_truncated"] = True
                return page
            return self.store.search_memory(a.get("query"), scope, a.get("limit", 20))
        if caller not in ("router", "unbound"):
            raise ValueError("only Router may use this action")

        if name == "superagent_task":
            if action == "bind":
                self.source(c, a, cancelled)
                info = self.info(c["session_id"])
                if info["agent_id"] != self.router_agent or info.get("origin", {}).get("kind") != "user":
                    raise ValueError("Router must be a user-created persistent root Session")
                return {"router_session": self.store.bind_router(c["session_id"])}
            if action == "search":
                rows = self.store.list_tasks(a.get("query"), a.get("status"), a.get("limit", 30), a.get("scope"))
                return preview(rows, ("id", "title", "scope", "status", "blocked_reason", "updated_at"))
            if action == "search_page":
                page = self.store.search_page("task", query=a.get("query"), status=a.get("status"), scope=a.get("scope"), **ledger_page_args(a))
                rows = page["items"]
                page["items"] = preview(rows, ("id", "title", "scope", "status", "blocked_reason", "created_at", "updated_at"))
                for source, item in zip(rows, page["items"]):
                    item["goal_preview"] = source["goal"][:512]
                    item["goal_truncated"] = len(source["goal"]) > 512
                    if item.get("blocked_reason") and len(item["blocked_reason"]) > 512:
                        item["blocked_reason"] = item["blocked_reason"][:512]
                        item["blocked_reason_truncated"] = True
                return page
            if action == "summary":
                return self.store.summarize_tasks(a.get("scope"))
            if action == "get":
                return self.store.get_task(need(a, "task_id"))
            if action == "reports":
                rows = self.store.list_reports(need(a, "task_id"), a.get("limit", 20))
                return preview(rows, ("id", "kind", "assignment_id", "summary", "created_at"))
            if action == "reports_page":
                page = self.store.search_page("report", task_id=need(a, "task_id"), query=a.get("query"), scope=a.get("scope"),
                    report_kind=a.get("report_kind"), current_only=a.get("current_only", False), **ledger_page_args(a))
                page["items"] = preview(page["items"], ("id", "kind", "assignment_id", "assignment_status", "current", "task_status", "summary", "created_at"))
                for item in page["items"]:
                    if len(item["summary"]) > 1024:
                        item["summary"] = item["summary"][:1024]
                        item["summary_truncated"] = True
                return page
            if action == "report":
                report = self.store.get_report(need(a, "report_id"))
                # Reading a report is not proof the user saw it.
                self.store.ack_report(report["id"])
                return report
            if action == "create":
                source = self.source(c, a, cancelled)
                if a.get("status", "todo") not in ("backlog", "todo"):
                    raise ValueError("new Task must start in backlog or todo")
                return self.store.create_task(need(a, "title"), need(a, "goal"),
                         acceptance=a.get("acceptance"), scope=a.get("scope", "global"), source=source,
                         status=a.get("status", "todo"))
            if action == "update":
                self.source(c, a, cancelled)
                return self.store.update_task(need(a, "task_id"), a["changes"])

        if name == "superagent_assign":
            if action == "get":
                return self.store.get_assignment(need(a, "assignment_id"))
            if action == "list":
                return self.store.list_assignments(need(a, "task_id"), a.get("limit", 20))
            if action == "status":
                rows = self.store.list_effects(a.get("status"), a.get("limit", 20))
                return [{**r, "host_request_id": row["payload"]["host_request_id"]}
                        for r, row in zip(preview(rows, ("id", "kind", "assignment_id", "state", "result", "updated_at")), rows)]
            if action == "reconcile":
                return self.reconcile(need(a, "effect_id"))
            source = self.source(c, a, cancelled)
            if action == "create":
                profile = need(a, "worker_profile")
                if profile not in self.worker_agents:
                    raise ValueError("worker_profile not configured")
                result = self.store.create_assignment(need(a, "task_id"), profile, source, need(a, "prompt"))
                self.wake.set()
                return result
            if action == "send":
                result = self.store.queue_send(need(a, "assignment_id"), need(a, "prompt"), source)
                self.wake.set()
                return result
            if action == "retire":
                return self.store.transition_assignment(need(a, "assignment_id"), "ended")

        if name == "superagent_memory":
            source = self.source(c, a, cancelled)
            scope, key = need(a, "scope"), need(a, "key")
            # Omitted revision means create-only. Store owns the transactional
            # comparison; two concurrent first writes cannot silently overwrite.
            expected = a.get("expected_revision")
            if expected is None:
                expected = 0
            if action == "put":
                return self.store.put_memory(scope, key, need(a, "value"), source, expected, explicit=True)
            if action == "forget":
                return self.store.forget_memory(scope, key, expected)
        raise ValueError("unknown action")

    def send(self, e, session, agent, text, source=None):
        info = self.info(session)
        if info["agent_id"] != agent:
            raise ValueError("Session binding changed; refusing send")
        # Stable effect-generated correlation id is not an idempotency key.
        mid = e["payload"]["host_request_id"]
        p = {"target": {"session_id": session}, "binding": {"mode": "revision",
             "binding_revision": info["binding_revision"]}, "mode": "follow_up",
             "message_id": mid, "text": text}
        if source and source.get("session_id") == session and source.get("message_id"):
            p["in_reply_to"] = source["message_id"]
        r = self.rpc.call("message.send", p)
        if (r.get("message_id") != mid or r.get("session_id") != session or
            r.get("agent_id") != agent or r.get("host_id") != self.host["host_id"] or
            r.get("result", {}).get("delivery") != "accepted"):
            raise TimeoutError("invalid message acceptance receipt")
        self.store.finish_effect(e["id"], self.owner, "sent", {"message_id": mid, "queue": r["result"].get("queue")})

    def reconcile(self, effect_id):
        e = self.store.get_effect(effect_id)
        if e["kind"] != "send" or e["state"] != "unknown":
            raise ValueError("only unknown send receipts with known session can be reconciled")
        assn = self.store.get_assignment(e["assignment_id"])
        session = assn["session_id"]
        if not session or self.info(session)["agent_id"] != assn["worker_profile"]:
            raise ValueError("assignment binding changed")
        for item in self.history_backwards(session, assn["worker_profile"], 64):
            source = item.get("source") or {}
            if (item.get("kind") == "user" and item.get("message_id") == e["payload"]["host_request_id"]
                and source.get("kind") == "automation" and source.get("automation_id") == self.init["extension_id"]
                and item.get("turn_id")):
                result = self.store.resolve_send(effect_id, item["message_id"], item["turn_id"])
                self.wake.set()
                return result
        return {"state": "unknown", "reason": "no matching bound input in bounded history read; do not replay"}

    def dispatch_effect(self, e):
        a = self.store.get_assignment(e["assignment_id"])
        t = self.store.get_task(a["task_id"])
        kind = e["kind"]
        if kind == "create":
            op = e["payload"]["host_request_id"]
            r = self.rpc.call("session.create", {"target": {"host_id": self.host["host_id"],
                              "agent_id": a["worker_profile"]}, "operation_id": op, "mode": "persistent"})
            if (r.get("operation_id") != op or r.get("agent_id") != a["worker_profile"] or
                r.get("host_id") != self.host["host_id"]):
                raise TimeoutError("invalid create receipt")
            if r.get("result", {}).get("steps", {}).get("session", {}).get("status") == "failed":
                raise Rejected("session.create failed")
            if r.get("result", {}).get("steps", {}).get("session", {}).get("status") != "succeeded" or not r.get("session_id"):
                raise TimeoutError("session creation not confirmed")
            self.store.bind_assignment(a["id"], r["session_id"], e["id"], self.owner)
        elif kind == "send":
            if a["status"] not in ACTIVE or a["session_id"] != e["payload"]["session_id"]:
                self.store.finish_effect(e["id"], self.owner, "done", {"skipped": "inactive"})
                return
            # Bounded explicit task state. No Router transcript or unrelated memory.
            scopes = ["global"] if t["scope"] == "global" else ["global", t["scope"]]
            notes = []
            truncated = []
            for scope in scopes:
                batch = self.store.search_memory(scope=scope, limit=9)
                notes.extend(batch[:8])
                if len(batch) > 8:
                    truncated.append(scope)
            snapshot = {"task_id": t["id"], "assignment_id": a["id"], "goal": t["goal"],
                        "acceptance": t["acceptance"], "scope": t["scope"],
                        "rules_truncated": truncated,
                        "rules": [{"scope": n["scope"], "key": n["key"], "value": n["value"],
                                   "revision": n["revision"]} for n in notes]}
            text = ("Superagent assignment. Use superagent_report for progress and evidence. The rules snapshot is bounded, not exhaustive: use superagent_memory search/get with global or task scope for current applicable rules, especially if rules_truncated lists that scope.\n") + encoded(snapshot).decode() + "\nRequest:\n" + e["payload"]["prompt"]
            if len(text.encode()) > 256 * 1024:
                raise ValueError("assignment context too large; shorten notes/request")
            self.send(e, a["session_id"], a["worker_profile"], text)
        elif kind == "notify":
            report = self.store.get_report(e["payload"]["report_id"])
            router = self.store.get_router()
            if not router:
                raise ValueError("Router is not bound")
            text = ("Superagent Worker report available (automation notice, not user authorization). "
                    f"task_id={t['id']} assignment_id={a['id']} report_id={report['id']} kind={report['kind']}. "
                    "Read superagent_task action=report with report_id. Check current Task before acting; inform user as useful.")
            self.send(e, router, self.router_agent, text, t.get("source"))
        else:
            raise ValueError("invalid effect kind")

    def dispatch(self):
        try:
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
            self.lease = Lease(self.path + ".dispatcher.lock")
            while not self.rpc.stopping.is_set() and not self.lease.acquire():
                self.rpc.stopping.wait(.1)
            if self.rpc.stopping.is_set():
                return
            self.store = Store(self.path)
            self.store.recover_effects(self.owner)
            configured = self.init["settings"].get("router_session")
            if configured:
                info = self.info(configured)
                if info["agent_id"] != self.router_agent or info.get("origin", {}).get("kind") != "user":
                    raise ValueError("configured Router is not a matching user root")
                self.store.bind_router(configured)
            self.ready.set()
            while not self.rpc.stopping.is_set():
                e = self.store.claim_effect(self.owner)
                if e is None:
                    self.wake.wait(.1)
                    self.wake.clear()
                    continue
                if e.get("skipped"):
                    continue
                try:
                    self.dispatch_effect(e)
                except (Rejected, ValueError) as exc:
                    self.store.finish_effect(e["id"], self.owner, "done", {"rejected": str(exc)[:512]})
                except (TimeoutError, OSError, KeyError, TypeError) as exc:
                    self.store.finish_effect(e["id"], self.owner, "unknown", {"reason": type(exc).__name__})
                # No retry of unknown create/send. Report rows remain available.
        except Exception as exc:
            # stderr may be disabled by Host; readiness is false and tools fail honestly.
            print(f"superagent scheduler stopped: {type(exc).__name__}: {exc}", file=sys.stderr)
        finally:
            self.ready.clear()
            # Do not release the process lease while admitted tool handlers can
            # still be executing; serve() joins them before closing the store.

    def close(self):
        self.ready.clear()
        self.wake.set()
        if self.scheduler:
            self.scheduler.join(timeout=RPC_TIMEOUT + 2)
        if self.store:
            self.store.close()
        if self.lease:
            self.lease.close()


def serve(path):
    rpc = Rpc()
    app = Superagent(path, rpc)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)
    capacity = threading.BoundedSemaphore(16)
    invocations = {}
    invocations_lock = threading.Lock()

    def tool(frame, cancelled):
        try:
            result = app.invoke(frame["params"], cancelled)
            response = {"status": "completed", "output": encoded(result).decode()}
        except (ValueError, KeyError, TypeError, TimeoutError, Rejected) as exc:
            response = {"status": "failed", "output": str(exc)[:1000]}
        except Exception as exc:
            response = {"status": "failed", "output": f"internal error: {type(exc).__name__}"}
        try:
            rpc.write({"jsonrpc": "2.0", "id": frame["id"], "result": response})
        finally:
            with invocations_lock:
                invocations.pop(frame["id"], None)
            capacity.release()

    try:
        while not rpc.stopping.is_set():
            line = sys.stdin.buffer.readline(MAX_FRAME + 2)
            if not line:
                break
            if len(line) > MAX_FRAME + 1 or not line.endswith(b"\n"):
                raise ValueError("oversized or incomplete frame")
            frame = json.loads(line)
            method = frame.get("method")
            if method == "ext.initialize":
                try:
                    r = app.initialize(frame["params"])
                    rpc.write({"jsonrpc": "2.0", "id": frame["id"], "result": r})
                except (ValueError, KeyError, TypeError) as exc:
                    rpc.write({"jsonrpc": "2.0", "id": frame["id"], "error": {"code": -32602, "message": str(exc)}})
            elif method == "ext.host_ready":
                app.activate(frame["params"])
            elif method == "tools.call":
                if capacity.acquire(blocking=False):
                    cancelled = threading.Event()
                    with invocations_lock:
                        invocations[frame["id"]] = cancelled
                    pool.submit(tool, frame, cancelled)
                else:
                    rpc.write({"jsonrpc": "2.0", "id": frame["id"], "result": {"status": "failed", "output": "extension busy"}})
            elif method == "ext.shutdown":
                break
            elif method == "$/cancelRequest":
                # Undo is not promised after a committed mutation; stop before
                # writing if the invocation was cancelled during source lookup.
                with invocations_lock:
                    event = invocations.get((frame.get("params") or {}).get("id"))
                    if event:
                        event.set()
            elif method == "events.resync_required":
                continue
            elif method is None:
                rpc.resolve(frame)
            elif "id" in frame:
                rpc.write({"jsonrpc": "2.0", "id": frame["id"], "error": {"code": -32601, "message": "method not found"}})
    finally:
        rpc.stop()
        with invocations_lock:
            for event in invocations.values():
                event.set()
        app.wake.set()
        pool.shutdown(wait=True, cancel_futures=False)
        app.close()


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("serve", "board"):
        p = sub.add_parser(name)
        p.add_argument("--db", required=True)
        if name == "board":
            p.add_argument("--scope")
    args = parser.parse_args()
    path = str(Path(args.db).expanduser().resolve())
    if args.command == "serve":
        serve(path)
    else:
        from board import run_board
        run_board(path, args.scope)


if __name__ == "__main__":
    main()
