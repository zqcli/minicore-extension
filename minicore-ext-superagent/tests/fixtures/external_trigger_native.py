"""Black-box external Trigger acceptance: authenticated local adapter -> real MiniCore.

Only inference and incoming external data are scripted. The Router creates
Tasks and Triggers through the native tools. No private database is modified by
the fixture. Run with --mode contract|pressure|crash|panel and explicit binaries.
"""
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import patch

import native_host as nh
from host_executor_e2e import Script, objects, payload
from next_version_maintenance import configure


def rows(db, sql, *args):
    with contextlib.closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as c:
        return c.execute(sql, args).fetchall()


def push(db, token, event, method="event.push", lose_ack=False):
    # The adapter never needs the owner descriptor or its credential.
    addr = json.loads(Path(str(db) + ".events.json").read_text())
    assert addr["host"] == "127.0.0.1" and "token" not in addr, "invalid source descriptor"
    frame = json.dumps(dict(method=method, token=token, params=event)).encode()
    with socket.create_connection((addr["host"], addr["port"]), timeout=8) as s:
        s.sendall(struct.pack(">I", len(frame)) + frame)
        if lose_ack:
            return
        size, = struct.unpack(">I", nh.readn(s, 4))
        assert 0 < size <= 2 * 1024 * 1024
        reply = json.loads(nh.readn(s, size))
        if not reply["ok"]:
            raise ValueError(reply["error"])
        return reply["data"]


def denied(op):
    try:
        op()
    except ValueError as error:
        return str(error)
    raise AssertionError("operation unexpectedly permitted")


class Scenario(Script):
    def __init__(self):
        super().__init__()
        self.project = {}
        self.commands = {}
        self.results = {}
        self.claims = []
        self.negative_candidate = None
        self.candidate_denials = []
        self.negative_send = None
        self.native_guard_target = None
        self.denied_sends = []
        self.raw_reads = {}
        self.flow = None
        self.worker_inputs = {}
        self.worker_context = {}
        self.worker_hold = threading.Event()
        self.worker_hold.set()
        self.router_hold = threading.Event()
        self.router_hold.set()
        self.router_entered = threading.Event()

    def step(self, req):
        msgs = req["messages"]
        if req["model"] == "fixture-worker":
            if msgs[-1]["role"] == "tool":
                result = payload(msgs)
                assert result["report_id"]
                for note in result.get("external_context", []):
                    self.worker_context[note["event_id"]] = note
                return None
            user = [str(m.get("content", "")) for m in msgs if m["role"] == "user"]
            briefs = [v for m in reversed(user) for v in objects(m)
                      if isinstance(v, dict) and v.get("origin_event_id") and "instruction" in v]
            if not briefs:
                # A notification is not a formal assignment or terminal report.
                return None
            eid = briefs[0]["origin_event_id"]
            if eid in self.worker_inputs:
                return None
            self.worker_inputs[eid] = briefs[0]
            assert self.worker_hold.wait(100), "native Worker rendezvous timed out"
            contract = briefs[0]
            title = contract["instruction"].removeprefix("Verify fixture ")
            fn = next(case[2] for case in CASES if case[0] == title)
            source = contract["untrusted_event"]
            assert contract["allowed_evidence_refs"] == [source["raw_event_id"]]
            answer = fn(json.loads(source["summary"]))
            return "superagent_report", dict(kind="ready", summary=f"{title}: {answer}",
                                              evidence=[source["raw_event_id"]],
                                              evidence_refs=[{"source_ref": source["raw_event_id"]}])
        if msgs[-1]["role"] != "tool":
            self.flow = None
            return "superagent_inbox", dict(action="claim", limit=1)
        if self.negative_send is not None:
            if "external input does not authorize native send/control" not in str(msgs[-1].get("content", "")):
                raise AssertionError("external candidate native send did not return the intended permission denial")
            self.denied_sends.append(self.negative_send)
            self.negative_send = None
            v = {"denied": True}
        elif self.negative_candidate is None:
            v = payload(msgs)
        else:
            candidate = self.negative_candidate
            self.negative_candidate = None
            try:
                payload(msgs)
            except RuntimeError as error:
                self.candidate_denials.append((candidate, str(error)))
                v = {"denied": True}
            else:
                raise AssertionError("external candidate was accepted as an owner instruction")
        if self.flow is not None:
            try:
                return self.flow.send(v)
            except StopIteration:
                self.flow = None
                return "superagent_inbox", dict(action="claim", limit=1)
        if v.get("items"):
            e = v["items"][0]
            self.claims.append((e["event_id"], e["kind"]))
            self.flow = self.handle(e)
            return next(self.flow)
        return None

    def handle(self, e):
        i = e["event_id"]
        if e["kind"] == "external_candidate" and e["text"] == "Test external provenance":
            result = yield "superagent_recall", dict(action="get", source_ref=e["payload"]["raw_event_id"])
            assert result["provenance"]["event_kind"] == "external_event" and result["source_type"] == "event", result
            assert result["untrusted_event"]["source_id"] == "factory"
            assert result["untrusted_event"]["event"]["data"] == {"ticket": "SYNTHETIC-INCIDENT-9"}
            self.raw_reads[i] = result
            self.negative_candidate = i
            result = yield "superagent_task", dict(action="create", event_id=i, title="Should not be created",
                                                   goal="An external candidate is not an owner request")
            assert result == {"denied": True}
        if e["kind"] == "external_candidate" and self.native_guard_target:
            self.negative_send = i
            result = yield "agent", dict(action="send", mode="steer", target=self.native_guard_target,
                                         text="Synthetic operation for authorization check")
            assert result == {"denied": True}
        if i in self.commands:
            action = self.commands[i]
            if action is None:
                self.router_entered.set()
                assert self.router_hold.wait(35)
            else:
                self.results[i] = yield "superagent_task", {**action, "event_id": i}
        reply = dict(event_id=i, kind="answer", text="Acknowledged synthetic event.", finish_input=True)
        if e["kind"] == "trigger_result" and e["payload"].get("report_id"):
            reply["report_id"] = e["payload"]["report_id"]
            # The Router's compact inbox has no result text. Fetch, render and
            # publish the actual specific Report rather than a generic status.
            report = yield "superagent_recall", dict(action="get", source_ref=reply["report_id"])
            reply["text"] = report["text"]
        yield "superagent_reply", reply


class Rig:
    def __init__(self, args, root):
        self.args, self.root = args, root
        self.provider = p = Scenario()
        self.thread = threading.Thread(target=p.serve_forever, daemon=True)
        self.thread.start()
        self.db = configure(args, root, p, maintenance=False)
        # This older shared fixture intentionally restricts Router to five tools.
        # Opt into the shipped recall capability through native operator APIs.
        router_profile = next(f for f in (root / "config/agents").glob("*.json")
                              if json.loads(f.read_text()).get("role") == "sa-router")
        fp = json.loads(router_profile.read_text())
        fp["session_defaults"]["tools"].append({"name": "superagent_recall"})
        nh.write_json(router_profile, fp)
        cfile = root / "config/extensions.json"
        cfg = json.loads(cfile.read_text())
        backend = cfg["extensions"]["superagent"]["backend"]
        settings = backend["settings"]
        self.router = settings["router_session"]
        target = {"session_id": self.router}
        with nh.native(args.host, root) as h:
            current = h.call("session.get", target=target)
            h.call("session.update", target=target, operation_id=nh.uid(),
                   binding={"mode":"revision","binding_revision":current["binding_revision"]},
                   expected_config_revision=current["config_revision"],
                   changes={"config":{"tools":fp["session_defaults"]["tools"]}})
            nh.wait_for(lambda: nh.call(self.db, "status", {})["host_ready"])
        self.tokens = {}
        settings["trigger_sources"] = {}
        for source, allow in (("ci", False), ("factory", True)):
            self.tokens[source] = secret = secrets.token_hex(32)
            cred = self.db.parent / (source + ".secret")
            cred.write_text(secret)
            cred.chmod(0o600)
            settings["trigger_sources"][source] = dict(token_file=str(cred), allow_candidates=allow)
        job = root / "inspect.py"
        job.write_text(
            "import json, os, sys, time\nfrom pathlib import Path\n"
            "with Path('calls.jsonl').open('a') as f:\n"
            " f.write(json.dumps({'args':sys.argv[1:],'pid':os.getpid(),'owner_pid':os.getppid()})+'\\n'); f.flush()\n"
            "for _ in range(800):\n"
            " if Path('release-command').is_file(): break\n"
            " time.sleep(.05)\n"
            "print('Checked fixed synthetic target.')\n"
        )
        settings["commands"] = {"inspect": dict(revision="v1", program=str(Path(sys.executable).resolve()),
                                                 cwd=str(root), args=[str(job), "fixed"], timeout_secs=46)}
        nh.write_json(cfile, cfg)
        hp = root / "config/host.json"
        hc = json.loads(hp.read_text())
        hc["max_active_delegations"] = max(24, args.workers + 2)
        nh.write_json(hp, hc)

    def check(self, f, timeout=30):
        def probe():
            assert not self.provider.errors, self.provider.errors
            return f()
        return nh.wait_for(probe, timeout)

    def ready(self):
        self.check(lambda: nh.call(self.db, "status", {})["host_ready"])

    def owner(self, action, title):
        mid = nh.uid()
        self.provider.commands[mid] = action
        req = dict(operation_id=nh.uid(), message_id=mid, text=title)
        if action and action.get("task_id"):
            req["task_id"] = action["task_id"]
        assert nh.call(self.db, "chat_send", req)["event_id"] == mid
        return (self.check(lambda: self.provider.results.get(mid)) if action else mid)

    def task(self, label, command=False):
        ex = dict(kind="command", command_id="inspect", approved_version="v1") if command else dict(kind="agent")
        return self.owner(dict(action="create", title=label, goal="Verify fixture " + label,
                               kind="ongoing", tags=["Integration"], executor=ex), "Create " + label)["task_id"]

    def trigger(self, name, tid=None, source="ci", effect=None):
        a = dict(action="triggers", trigger_action="set", source_id=source, name=name,
                 description="Native acceptance fixture", trigger_effect=effect or dict(kind="execute", approved_revision=1))
        if tid:
            a.update(task_id=tid, expected_revision=1)
        return self.owner(a, "Register " + name)["trigger_id"]

    def emit(self, source, eid, trigger_id=None, **fields):
        p = dict(event_id=eid, type="fixture.status", subject="fixture/thread", summary="Synthetic status " + eid)
        if trigger_id:
            p["trigger_id"] = trigger_id
        return push(self.db, self.tokens[source], {**p, **fields})

    def query(self, sql, *args):
        return rows(self.db, sql, *args)

    def reports(self, origin):
        return self.query("SELECT reports.id,reports.execution_id FROM reports JOIN executions x "
                          "ON reports.execution_id=x.id WHERE x.origin_event_id=? AND reports.kind!='progress'", origin)

    def close(self):
        self.provider.worker_hold.set()
        self.provider.router_hold.set()
        (self.root / "release-command").touch()
        self.provider.shutdown()
        self.provider.server_close()
        self.thread.join(3)


def contract(r):
    with nh.native(r.args.host, r.root) as host:
        r.ready()
        assert host.call("host.info")["version"] == "0.28.3"
        denied(lambda: push(r.db, r.tokens["ci"], {}, method="status"))
        denied(lambda: push(r.db, secrets.token_hex(32), dict(event_id="X", type="any", summary="sample")))
        denied(lambda: r.emit("ci", "unbound"))
        denied(lambda: r.emit("factory", "unknown", "not-a-registered-trigger"))
        before = len(r.query("SELECT id FROM events"))
        assert not r.query("SELECT id FROM events WHERE kind='external_candidate'")
        cold = r.emit("factory", "incident/9", summary="Test external provenance", data={"ticket":"SYNTHETIC-INCIDENT-9"})
        r.check(lambda: (cold["event_id"], "external_candidate") in r.provider.claims)
        r.check(lambda: any(i == cold["event_id"] for i, _ in r.provider.candidate_denials))
        assert not r.query("SELECT id FROM tasks WHERE title='Should not be created'")
        raw = r.query("SELECT source_key,direction,thread_id FROM events WHERE id=?", cold["raw_event_id"])[0]
        action = r.query("SELECT reply_to,thread_id,consumer FROM events WHERE id=?", cold["event_id"])[0]
        assert raw[1] != "user" and raw[2] != "main" and action == (cold["raw_event_id"], "main", "router")
        assert len(r.query("SELECT id FROM events")) >= before + 2
        tid = r.task("Collect fixture output", command=True)
        first, gate = r.trigger("Command trigger", tid), r.trigger("Revocable trigger", tid)
        ping = r.trigger("Ops notification", source="factory",
                         effect=dict(kind="notify", target=dict(kind="router"), message="Inspect external alert"))
        denied(lambda: r.emit("factory", "wrong-owner", first))
        notice = r.emit("factory", "ping/1", ping)
        r.check(lambda: (notice["event_id"], "external_notify") in r.provider.claims)
        opts = dict(data={"run_id": 81, "sha": "synthetic-expected", "attempt": 1, "note": "data-not-argv"})
        first_input = dict(event_id="run/81/1/completed", type="fixture.status", subject="fixture/thread",
                           summary="Synthetic status run/81/1/completed", trigger_id=first, **opts)
        # Keep the real Router Turn in a separate inference request; direct
        # execution must start without waiting for that request to finish.
        r.provider.router_hold.clear()
        r.owner(None, "Independently waiting for output")
        r.check(r.provider.router_entered.is_set)
        try:
            push(r.db, r.tokens["ci"], first_input, lose_ack=True)
            r.check(lambda: (r.root / "calls.jsonl").exists())
        finally:
            r.provider.router_hold.set()
        accepted = r.emit("ci", "run/81/1/completed", first, **opts)
        assert accepted["duplicate"], "lost ACK must not repeat script"
        assert not r.reports(accepted["event_id"])
        again = r.emit("ci", "run/81/1/completed", first, **opts)
        assert again["duplicate"] and accepted["event_id"] == again["event_id"]
        denied(lambda: r.emit("ci", "run/81/1/completed", first, summary="conflicting replay", **opts))
        # The adapter (not Superagent) decides which repo/SHA/attempt is current.
        # Old-attempt deliveries are discarded upstream; attempt two is a distinct event.
        latest = {81: (2, "synthetic-expected")}
        def offer(attempt, sha):
            if latest[81] != (attempt, sha):
                return None
            return r.emit("ci", f"run/81/{attempt}/completed", first, data=dict(run_id=81, attempt=attempt, sha=sha))
        assert offer(1, "synthetic-expected") is None and offer(2, "synthetic-stale") is None
        rerun = offer(2, "synthetic-expected")
        obsolete = r.emit("ci", "revocable", gate)
        assert r.query("SELECT state,consumer FROM events WHERE id=?", rerun["event_id"]) == [("pending", "direct")]
        when = int(time.time() * 1000) + 1300
        timer = r.owner(dict(action="schedule", schedule_action="set", task_id=tid, expected_revision=1,
                             schedule_spec=dict(mode="once", at=when),
                             schedule_effect=dict(kind="execute", approved_revision=1)), "Also schedule the same task")
        nh.call(r.db, "trigger_action", dict(action="revoke", trigger_id=gate, expected_epoch=1, operation_id=nh.uid()))
        denied(lambda: r.emit("ci", "revoked", gate))
        r.check(lambda: r.query("SELECT 1 FROM events WHERE kind='schedule_skipped' AND "
                               "json_extract(payload,'$.schedule_id')=? AND json_extract(payload,'$.reason')='busy'",
                               timer["schedule_id"]))
        (r.root / "release-command").touch()
        r.check(lambda: r.reports(rerun["event_id"]))
        r.check(lambda: r.query("SELECT state FROM events WHERE id=?", obsolete["event_id"]) == [("handled",)])
        for ev in (accepted["event_id"], rerun["event_id"]):
            assert len(r.reports(ev)) == 1
            assert r.query("SELECT dispatch_origin,router_turn_id FROM executions WHERE origin_event_id=?", ev) == [("command", None)]
            assert (ev, "external_execute") not in r.provider.claims
        assert not r.reports(obsolete["event_id"])
        lines = [json.loads(s) for s in (r.root / "calls.jsonl").read_text().splitlines()]
        assert len(lines) == 2 and all(s["args"] == ["fixed"] for s in lines)
        assert r.query("SELECT tag FROM task_tags WHERE task_id=?", tid) == [("integration",)]
        # Model sees linked Task report, not ingress token or a reconstructed user instruction.
        assert not r.query("SELECT id FROM events WHERE direction='user' AND id IN(?,?)",
                           cold["event_id"], cold["raw_event_id"])
    with nh.native(r.args.host, r.root):
        r.ready()
        receipt = r.emit("ci", "run/81/1/completed", first, **opts)
        assert receipt["duplicate"] and receipt["event_id"] == accepted["event_id"]
        assert len(r.reports(accepted["event_id"])) == 1
        assert r.query("PRAGMA foreign_key_check") == []
        revised = r.owner(dict(action="update", task_id=tid, expected_revision=1, goal="Check a different synthetic fixture"),
                          "Change the previously approved work")
        assert revised["revision"] == 2
        denied(lambda: r.emit("ci", "attempt-after-task-revision", first))
        assert len((r.root / "calls.jsonl").read_text().splitlines()) == 2
    # Deprovision the adapter's local credential. The incoming request cannot
    # authenticate even for an already accepted, durable duplicate receipt.
    cfg = r.root / "config/extensions.json"
    manifest = json.loads(cfg.read_text())
    del manifest["extensions"]["superagent"]["backend"]["settings"]["trigger_sources"]["ci"]
    nh.write_json(cfg, manifest)
    with nh.native(r.args.host, r.root):
        r.ready()
        denied(lambda: r.emit("ci", "run/81/1/completed", first, **opts))
        marker = r.emit("factory", "independent-source-after-removal")
        r.check(lambda: (marker["event_id"], "external_candidate") in r.provider.claims)
        assert len((r.root / "calls.jsonl").read_text().splitlines()) == 2
    return dict(slow_candidate=cold["event_id"], router_notice=notice["event_id"], command_runs=2,
                same_task_trigger_count=2, fast_command_started_while_router_busy=True, busy_event_processed=True, timer_skipped_busy=True,
                disabled_pending_not_executed=True, duplicate_after_restart=True, bad_payload_conflict_rejected=True,
                stale_task_revision_blocked=True, removed_source_rejected_after_restart=True,
                raw_reference_read=True, candidate_could_not_create_task=True)


# Distinct owner goals, external inputs and frozen answers. The local worker
# oracle computes an answer; the verifier checks the stored, scoped Report.
CASES = [
    ("Count lamp failures", [1, 0, 1, 1], sum, 3),
    ("Find earliest train", [602, 575, 590], min, 575),
    ("Find heaviest parcel", [13, 71, 25], max, 71),
    ("Count unique book editions", [23, 29, 23], lambda x: len(set(x)), 2),
    ("Sum shift hours", [8, 6, 4], sum, 18),
    ("Calculate meter change", [1072, 1200], lambda x: x[-1]-x[0], 128),
    ("Count course credits", [4, 5, 8], sum, 17),
    ("Find lowest reservoir", [322, 317, 325], min, 317),
    ("Count failed build checks", [0, 1, 0, 0, 1], lambda x: x.count(0), 3),
    ("Find peak heat reading", [33, 41, 38], max, 41),
    ("Count overdue returns", [-1, 2, 0, -3], lambda x: sum(n < 0 for n in x), 2),
    ("Total museum visitors", [51, 62, 13], sum, 126),
    ("Find median package latency", [22, 14, 9], lambda x: sorted(x)[1], 14),
    ("Total scheduled chairs", [5, 9], lambda x: x[0]*x[1], 45),
    ("Discard extreme sensor value", [44, 46, 99], lambda x: max(v for v in x if v<90), 46),
    ("Count nonempty catalog bins", [0, 0, 5, 6, 0], lambda x: sum(bool(n) for n in x), 2),
    ("Find largest invoice gap", [21, 95, 24], lambda x: max(x)-min(x), 74),
    ("Count caption frames", [7, 9, 1, 18], sum, 35),
    ("Find reserve threshold", [55, 21, 39], min, 21),
    ("Count paired fabric rolls", [3, 2, 5], lambda x: sum(n//2 for n in x), 4),
]


def pressure(r):
    p = r.provider
    p.worker_hold.clear()
    with nh.native(r.args.host, r.root) as h:
        r.ready()
        targets = []
        expected = {}
        for i in range(r.args.workers):
            # Each Task and its authorization are real Router tool writes, not SQL seeds.
            title, inputs, _, answer = CASES[i]
            t = r.task(title)
            expected[t] = f"{title}: {answer}"
            targets.append((t, r.trigger("Isolated source %d" % i, t), inputs))
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            receipts = list(pool.map(lambda it: r.emit("ci", "suite/" + it[0], it[1], summary=json.dumps(it[2])), targets))
        origins = {x["event_id"] for x in receipts}
        r.check(lambda: origins <= p.worker_inputs.keys(), 65)
        live = r.query("SELECT origin_event_id,target_session_id,task_message_id,execution_turn_id,native_operation_id "
                       "FROM executions WHERE dispatch_origin='root' AND router_turn_id IS NULL AND execution_status='running'")
        assert {row[0] for row in live} == origins and len(live) == len(targets)
        assert len({row[1] for row in live}) == len(live)
        for e, sid, msg, turn, op in live:
            actual = h.call("session.delegations", target={"session_id": sid})["incoming"]
            root = next(d for d in actual if d["task_message_id"] == msg)
            assert root["operation_id"] == op and root["execution"]["turn_id"] == turn
            assert root["automation_id"] == "superagent" and not root.get("caller") and not root.get("origin")
        source_event, sid, _, turn, _ = live[0]
        tid = p.worker_inputs[source_event]["task_id"]
        context_id = r.trigger("Add scoped Worker context", tid, effect={
            "kind": "notify", "target": {"kind": "worker", "session_id": sid}, "message": "New external evidence"
        })
        context = r.emit("ci", "note-when-live", context_id)
        assert context["disposition"] == "queued"
        assert r.query("SELECT json_extract(payload,'$.notification_turn_id') FROM events WHERE id=?", context["event_id"]) == [(turn,)]
        p.native_guard_target = sid
        mixed = r.emit("factory", "separate-unclassified-event")
        r.check(lambda: (mixed["event_id"], "external_candidate") in p.claims)
        r.check(lambda: mixed["event_id"] in p.denied_sends)
        p.native_guard_target = None
        assert origins.isdisjoint(x[0] for x in p.claims)
        p.worker_hold.set()
        r.check(lambda: len(r.query("SELECT id FROM reports WHERE kind='ready'")) == len(targets), 70)
        got = r.query("SELECT x.origin_event_id,r.source_event_id,r.turn_id,x.execution_turn_id FROM reports r "
                      "JOIN executions x ON x.id=r.execution_id WHERE r.kind='ready'")
        assert all(e == src and rt and rt == xt for e, src, rt, xt in got)
        assert {e for e, *_ in got} == origins and len(got) == len(origins)
        assert dict(r.query("SELECT task_id,summary FROM reports WHERE kind='ready'")) == expected
        r.check(lambda: p.worker_context.get(context["event_id"]))
        assert p.worker_context[context["event_id"]]["untrusted_summary"] == "Synthetic status note-when-live"
        starget = {"session_id": sid}
        r.check(lambda: not h.call("session.state", target=starget)["data"].get("active_turn_id"))
        def history():
            return h.call("session.history.read", target=starget, request={"limit": 100})["data"]
        before = history()
        idle = r.emit("ci", "note-after-worker-ended", context_id)
        assert idle["disposition"] in {"queued", "no_active_worker"} and not r.reports(idle["event_id"])
        # The Host can already be idle while SQLite still says running. Even an
        # ACK of queued here may never spill into a new native Worker Turn.
        r.check(lambda: r.query("SELECT state,json_extract(payload,'$.dispatch_outcome') "
                               "FROM events WHERE id=?", idle["event_id"]) in
                [[("handled", "no_active_worker")], [("handled", "worker_no_longer_active")]], 45)
        assert history() == before and origins == set(p.worker_inputs)
        # A stored ready Report is not a finished native Turn, nor delivery.
        # Wait for Host finish events and a separate, verified result per Task.
        r.check(lambda: len(r.query("SELECT id FROM executions WHERE execution_status='completed'")) == len(targets), 60)
        r.check(lambda: len(r.query("SELECT id FROM events WHERE kind='trigger_result' AND state='handled'")) == len(targets), 75)
        assert not r.query("SELECT execution_id FROM events WHERE kind='trigger_result' GROUP BY execution_id HAVING count(*)<>1")
        final = r.query("""
            SELECT r.task_id,r.summary,v.text,r.id,v.report_id
            FROM reports r JOIN events v ON v.execution_id=r.execution_id AND v.direction='reply'
            WHERE r.kind='ready' AND v.report_id=r.id""")
        assert len(final) == len(targets) and all(expected[t] == summary == text and rid == vr for t,summary,text,rid,vr in final)
        after_projection = r.emit("ci", "note-after-projection-idle", context_id)
        assert after_projection["disposition"] == "no_active_worker" and history() == before
    return dict(simultaneous_real_worker_turns=len(live), verified_distinct_native_roots=len(origins),
                verified_distinct_terminal_reports=len(got), router_result_handled_once=len(got), verified_visible_report_replies=len(final),
                completed_native_worker_turns=len(got), unrelated_router_candidate_while_busy=True,
                router_claimed_fast_execute_inputs=0, active_worker_scoped_context_received=True,
                inactive_worker_native_history_unchanged=True)


def crash(r):
    # Kill only this test's own Host and verified Extension process. The
    # registered child runs in its own group; it is released in finally.
    if not hasattr(os, "pidfd_open"):
        raise RuntimeError("isolated abrupt-loss fixture requires Linux pidfd")
    popen = subprocess.Popen
    with patch.object(nh.subprocess, "Popen", side_effect=lambda *a, **kw: popen(*a, **kw, start_new_session=True)):
        h = nh.Host(r.args.host, r.root)
    try:
        h.call("initialize")
        r.ready()
        t = r.task("Reconcile externally acknowledged process after restart", command=True)
        tr = r.trigger("External crash fixture", t)
        a = r.emit("ci", "power-loss", tr)
        xid = r.check(lambda: (r.root / "calls.jsonl").exists() and r.query(
            "SELECT id FROM executions WHERE origin_event_id=? AND native_operation_id IS NOT NULL", a["event_id"]))[0][0]
        assert h.p.pid == os.getpgid(h.p.pid) and h.p.pid != os.getpgrp()
        # Host starts the backend in its own process group. Killing the Host
        # alone yields orderly EOF + a legitimate cancelled Report; it is not
        # a power loss. Only kill the exact owner of our gated test child.
        info = json.loads((r.root / "calls.jsonl").read_text().splitlines()[0])
        with os.fdopen(os.pidfd_open(info["owner_pid"]), "rb", closefd=True) as owner_fd:
            args = Path(f"/proc/{info['owner_pid']}/cmdline").read_bytes().split(b"\0")
            assert os.fsencode(r.db) in args and os.fsencode(r.args.extension) == args[0], args
            assert info["owner_pid"] not in {h.p.pid, os.getpid(), os.getppid()}
            os.kill(h.p.pid, signal.SIGSTOP)
            try:
                signal.pidfd_send_signal(owner_fd.fileno(), signal.SIGKILL)
            finally:
                os.kill(h.p.pid, signal.SIGKILL)
        h.p.wait(timeout=10)
    finally:
        h.close()
        (r.root / "release-command").touch()
    with nh.native(r.args.host, r.root):
        r.ready()
        r.check(lambda: r.query("SELECT dispatch_status,execution_status FROM executions WHERE id=?", xid)
                == [("unknown", "unknown")])
        replay = r.emit("ci", "power-loss", tr)
        assert replay["duplicate"] and replay["event_id"] == a["event_id"]
        # Exercise additional scheduler wakes without waiting solely on wall clock.
        marker = r.emit("factory", "new-candidate-after-crash")
        r.check(lambda: (marker["event_id"], "external_candidate") in r.provider.claims)
        assert len((r.root / "calls.jsonl").read_text().splitlines()) == 1
        assert r.query("SELECT id FROM executions WHERE origin_event_id=?", a["event_id"]) == [(xid,)]
        assert not r.reports(a["event_id"])
        outcome = "command receipt unknown"
        r.check(lambda: r.query("SELECT last_outcome FROM triggers WHERE id=?", tr) == [(outcome,)])
        assert r.query("SELECT json_extract(payload,'$.dispatch_outcome') FROM events WHERE id=?", a["event_id"]) == [(outcome,)]
        notices = r.query("SELECT id FROM events WHERE kind='external_status' AND reply_to=?", a["event_id"])
        assert len(notices) == 1
        r.check(lambda: (notices[0][0], "external_status") in r.provider.claims)
    with nh.native(r.args.host, r.root):
        r.ready()
        assert r.query("SELECT id FROM events WHERE kind='external_status' AND reply_to=?", a["event_id"]) == notices
        assert len((r.root / "calls.jsonl").read_text().splitlines()) == 1
    return dict(unknown_execution=xid, actual_process_launches=1, invented_terminal_reports=0,
                ingestion_ack_survived_restart=True, truthful_trigger_and_occurrence_status=True,
                router_uncertainty_notices_across_two_restarts=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("host", "extension", "stock"):
        parser.add_argument("--" + name, required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--tui", type=lambda p: Path(p).resolve())
    parser.add_argument("--compact", action="store_true", help="85x26 light terminal in panel mode")
    parser.add_argument("--mode", choices=["contract", "pressure", "crash", "panel"], default="contract")
    parser.add_argument("--workers", type=int, default=20)
    parser.add_argument("--keep", type=Path, help="new private temporary test directory; not an existing profile")
    args = parser.parse_args()
    if not 1 <= args.workers <= len(CASES):
        parser.error("workers must be 1..20")
    if args.mode == "panel" and not args.tui:
        parser.error("--mode panel requires --tui")
    if args.keep:
        args.keep = args.keep.resolve()
        args.keep.mkdir(mode=0o700)
    with (contextlib.nullcontext(str(args.keep)) if args.keep else tempfile.TemporaryDirectory(prefix="sa-triggers-")) as output:
        rig = Rig(args, Path(output))
        try:
            if args.mode == "panel":
                from external_trigger_panel import run_panel
                result = run_panel(rig)
            else:
                result = {"contract": contract, "pressure": pressure, "crash": crash}[args.mode](rig)
            assert not rig.provider.errors, rig.provider.errors
            print(json.dumps({"mode": args.mode, "boundary": "real Host/Extension; local deterministic scripted model, synthetic data",
                              **result}, indent=2), flush=True)
        finally:
            rig.close()


if __name__ == "__main__":
    main()
