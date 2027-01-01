"""Prove included observation pushes update live projection without exact-query repair."""
import argparse
import json
from pathlib import Path
import sys
import tempfile
import threading
import time

from host_executor_e2e import Script, accepted_dispatch, payload
from native_host import call, native, uid, wait_for, write_json
from next_version_maintenance import configure, rows
from push_filter_resubscribe import records


class Live(Script):
    def __init__(self):
        super().__init__()
        self.project = {}
        self.router_held = threading.Event()
        self.worker_held = threading.Event()
        self.release_router = threading.Event()
        self.release_worker = threading.Event()
        self.receipt = None
        self.worker_steps = 0

    def step(self, req):
        if req["model"] == "fixture-worker":
            self.worker_steps += 1
            if self.worker_steps == 1:
                self.worker_held.set()
                assert self.release_worker.wait(20), "fixture Worker not released"
                return "superagent_report", dict(kind="ready", summary="Verified actual live projection",
                                                  evidence=["fixture:observed"])
            assert payload(req["messages"])["report_id"]
            return None
        messages = req["messages"]
        if messages[-1]["role"] != "tool":
            return "superagent_inbox", dict(action="claim", limit=1)
        v = payload(messages)
        if "items" in v:
            if not v["items"]:
                return None
            ev = v["items"][0]
            if ev["kind"] == "trigger_result":
                return "superagent_reply", dict(event_id=ev["event_id"], report_id=ev["payload"]["report_id"],
                                               kind="answer", text="Actual formal report available.", finish_input=True)
            self.origin = ev["event_id"]
            return "superagent_task", dict(action="create", event_id=self.origin,
                                           title="Live observation", goal="Prove actual included push", scope="owner")
        if "task_message_id" in v:
            self.receipt = accepted_dispatch(v)
            assert v["execution_status"] == "queued" and v.get("execution_turn_id") is None, v
            self.router_held.set()
            assert self.release_router.wait(20), "fixture Router not released"
            return "superagent_inbox", dict(action="finish", event_id=self.origin)
        if "task_id" in v and "revision" in v and "execution_id" not in v:
            return "superagent_assign", dict(action="dispatch", task_id=v["task_id"], expected_revision=v["revision"],
                                             event_id=self.origin, executor_kind="worker", brief="Synthetic proof",
                                             delivery_mode="router")
        return "superagent_inbox", dict(action="claim", limit=1)


def run(args, base):
    srv = Live()
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    trace = base / "live.jsonl"
    try:
        db = configure(args, base, srv, maintenance=False)
        config = base / "config" / "extensions.json"
        settings = json.loads(config.read_text())
        backend = settings["extensions"]["superagent"]["backend"]
        original = backend["process"]
        backend["process"] = {**original, "command": sys.executable, "args": [
            str(Path(__file__).with_name("push_filter_resubscribe.py").resolve()), "--relay-live", str(trace),
            original["command"], *original["args"]]}
        write_json(config, settings)
        router = backend["settings"]["router_session"]

        def checked(fn, seconds=15):
            def probe():
                assert not srv.errors, srv.errors
                return fn()
            return wait_for(probe, seconds)

        def execution(eid):
            return rows(db, "SELECT execution_status,execution_turn_id,host_revision,delivery_status,task_message_id "
                            "FROM executions WHERE id=?", eid)[0]

        def between(begin, end):
            events = [r for r in records(trace) if begin <= r["observed_ns"] <= end]
            unexpected = [r for r in events if r["kind"] in ("session.delegations", "turn.result", "events.subscribe")
                          or r["kind"] == "session.state" and r["target"]["session_id"] == target["session_id"]]
            return events, unexpected

        with native(args.host, base) as h:
            checked(lambda: call(db, "status", {})["observation_ready"])
            origin = uid()
            call(db, "chat_send", dict(message_id=origin, operation_id=uid(), text="Verify live observation."))
            gate = checked(lambda: next((r for r in records(trace) if r["kind"] == "delegate_gate"), None), 9)
            target = gate["target"]
            h.call("session.pause", operation_id=uid(), target=target, binding={"mode": "current"})
            paused = checked(lambda: next((r for r in records(trace) if r.get("event") == "session.state"
                                           and r.get("session_id") == target["session_id"]
                                           and r.get("status") == "paused"), None), 5)
            trace.with_suffix(".release").touch()
            checked(srv.router_held.is_set)
            eid = srv.receipt["execution_id"]
            queued = execution(eid)
            assert queued[0] == "queued" and queued[1] is None and queued[4], queued
            root_turn = h.call("session.state", target={"session_id":router})["data"]["active_turn_id"]
            assert root_turn
            begin = time.monotonic_ns()
            h.call("session.resume", operation_id=uid(), target=target, binding={"mode": "current"})
            checked(srv.worker_held.is_set)

            def projected():
                ex = execution(eid)
                view = next((r for r in call(db, "active_executors", {})["rows"]
                             if r.get("execution_id") == eid), {})
                if ex[0] != "running" or view.get("state") != "running" or not view.get("native_available"):
                    return None
                pushes = records(trace)
                delegation = next((r for r in reversed(pushes) if r.get("event") == "delegation.state"
                                   and r.get("task_message_id") == ex[4] and r.get("revision") == ex[2]
                                   and r.get("turn_id") == ex[1] and r.get("status") == "running"), None)
                session = next((r for r in reversed(pushes) if r.get("event") == "session.state"
                                and r.get("session_id") == target["session_id"] and r.get("turn_id") == ex[1]
                                and r.get("status") == "running"), None)
                return (ex, view, delegation, session) if delegation and session else None

            ex, view, delegation, session = checked(projected)
            end = time.monotonic_ns()
            _, queried = between(begin, end)
            assert not queried, queried
            assert ex[2] > queued[2] and view["turn_id"] == ex[1] and view["is_live"]
            assert not rows(db, "SELECT id FROM reports WHERE execution_id=?", eid)
            assert srv.worker_steps == 1
            assert h.call("session.state", target={"session_id":router})["data"]["active_turn_id"] == root_turn

            srv.release_worker.set()
            checked(lambda: rows(db, "SELECT id FROM reports WHERE execution_id=? AND kind='ready'", eid))
            # A completed native execution is useful additional evidence if it arrives
            # before the still-held Router resumes. Do not synthesize a completion.
            try:
                terminal = checked(lambda: (r if (r := execution(eid))[0] == "completed" else None), 4)
            except TimeoutError:
                terminal = None
            terminal_end = time.monotonic_ns()
            terminal_events, terminal_queries = between(end, terminal_end)
            terminal_push = next((r for r in reversed(terminal_events) if r.get("event") == "delegation.state"
                                  and terminal and r.get("task_message_id") == terminal[4]
                                  and r.get("revision") == terminal[2] and r.get("status") == "completed"), None)
            srv.release_router.set()
            checked(lambda: rows(db, "SELECT id FROM events WHERE direction='reply' AND reply_to=?", origin))
            assert len(rows(db, "SELECT id FROM events WHERE direction='reply' AND reply_to=?", origin)) == 1
            print(json.dumps({
                "boundary": "actual native Host and Extension, scripted provider gates",
                "paused_push": paused, "queued_ledger": queued, "running_ledger": ex,
                "included_session_state": session, "included_delegation_state": delegation,
                "local_active_executor": view, "exact_queries_before_live_projection": queried,
                "router_still_in_original_turn": True, "worker_had_no_tool_call_before_running_proof": True,
                "terminal_ledger_before_router_release": terminal, "terminal_push": terminal_push,
                "queries_after_live_proof_before_router_release": terminal_queries,
                "one_linked_user_reply": True
            }, indent=2))
    finally:
        srv.release_worker.set()
        srv.release_router.set()
        srv.shutdown()
        srv.server_close()
        thread.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("host", "extension", "stock"):
        parser.add_argument("--" + key, required=True, type=lambda p: Path(p).resolve())
    with tempfile.TemporaryDirectory(prefix="sa-push-live-") as tmp:
        run(parser.parse_args(), Path(tmp))
