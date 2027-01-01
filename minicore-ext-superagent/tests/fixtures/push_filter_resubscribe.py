"""Actual Host/Extension, one explicitly injected observer fault, scripted inference.

The test-only JSON-line relay records requests and kinds, not message bodies.
It injects a single synthetic 1503 after an actual subscribe receipt to exercise
the ordinary unsubscribe/re-subscribe path without a production test hook.
"""
import argparse
import json
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

from native_host import call, native, prepare, uid, wait_for, write_json
from scripted_provider import serve_provider

KINDS = ["session.state", "delegation.state", "turn.finished", "message.bound"]
REASON = "synthetic fixture: observer continuity lost"


def relay(log_name, exe, *args, live=False):
    child = subprocess.Popen([exe, *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    log = Path(log_name)
    lock = threading.Lock()
    pending = {}
    injected = False
    gated = False

    def record(row):
        with lock, log.open("a", encoding="utf8") as f:
            f.write(json.dumps({**row, "observed_ns":time.monotonic_ns()}) + "\n")

    def to_child():
        nonlocal injected
        try:
            for line in sys.stdin.buffer:
                frame = json.loads(line)
                method = frame.get("method")
                if method == "events.push":
                    event = frame["params"]["event"]
                    row = {"kind": "push", "event": event["kind"],
                           "subscription_id": frame["params"]["subscription_id"]}
                    if live and event["kind"] == "session.state":
                        row.update(session_id=event["session_id"], status=event["data"]["status"],
                                   turn_id=event["data"]["active_turn_id"],
                                   controller_revision=event["data"]["controller_revision"],
                                   runner_revision=event["data"]["runner_revision"])
                    if live and event["kind"] == "delegation.state":
                        row.update(session_id=event["target"]["session_id"],
                                   task_message_id=event["task_message_id"], revision=event["revision"],
                                   status=event["execution"]["status"],
                                   turn_id=event["execution"].get("turn_id"),
                                   delivery_status=event["delivery"]["status"])
                    record(row)
                with lock:
                    request = pending.pop(frame.get("id"), None) if not method else None
                child.stdin.write(line)
                child.stdin.flush()
                if request == "events.unsubscribe" and "result" in frame:
                    record({"kind": "unsubscribed", "ended": frame["result"]["ended"]})
                if request == "events.subscribe" and "result" in frame:
                    sid = frame["result"]["subscription_id"]
                    record({"kind": "subscribed", "subscription_id": sid,
                            "initial_kinds": [v["kind"] for v in frame["result"]["initial_states"]]})
                    if not injected and not live:
                        injected = True
                        fault = {"jsonrpc": "2.0", "method": "events.resync_required",
                                 "params": {"subscription_id": sid, "fault": {
                                     "type": "HOST_OBSERVATION_RESYNC_REQUIRED",
                                     "code": 1503, "message": REASON}}}
                        child.stdin.write((json.dumps(fault) + "\n").encode())
                        child.stdin.flush()
                        record({"kind": "injected", "subscription_id": sid, "reason": REASON})
        finally:
            child.stdin.close()

    def terminate(*_):
        if child.poll() is None:
            child.terminate()

    signal.signal(signal.SIGTERM, terminate)
    threading.Thread(target=to_child, daemon=True).start()
    try:
        for line in child.stdout:
            frame = json.loads(line)
            method = frame.get("method")
            if method in ("events.subscribe", "events.unsubscribe"):
                with lock:
                    pending[frame["id"]] = method
                record({"kind": method, "params": frame["params"]})
            if live and method in ("session.delegations", "session.state", "turn.result"):
                p = frame["params"]
                record({"kind": method, **{k:p[k] for k in ("task_message_id", "target", "turn_id") if k in p}})
            if live and not gated and method == "session.delegate":
                gated = True
                record({"kind":"delegate_gate","target":frame["params"]["target"]})
                wait_for(log.with_suffix(".release").exists, 9)
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
        return child.wait(timeout=5)
    finally:
        if child.poll() is None:
            child.terminate()
        child.wait(timeout=5)


def records(log):
    if not log.exists():
        return []
    return [json.loads(line) for line in log.read_text().splitlines() if line]


def run(args, base):
    trace = base / "observer-relay.jsonl"
    with serve_provider() as provider:
        provider.release.set()
        db = prepare(args.host, args.extension, args.stock, base, provider.server_port, approval="auto")
        config = base / "config" / "extensions.json"
        settings = json.loads(config.read_text())
        backend = settings["extensions"]["superagent"]["backend"]
        original = backend["process"]
        backend["process"] = {**original, "command": sys.executable,
                              "args": [str(Path(__file__).resolve()), "--relay", str(trace),
                                       original["command"], *original["args"]]}
        write_json(config, settings)
        with native(args.host, base):
            def refreshed():
                status = call(db, "status", {})
                last = status["router"].get("last_observation_resync", {})
                subs = [r for r in records(trace) if r["kind"] == "subscribed"]
                return status if (status["host_ready"] and status["observation_ready"]
                                  and last.get("reason") == REASON and len(subs) >= 2) else None
            status = wait_for(refreshed, 25)
            event = uid()
            call(db, "chat_send", {"message_id": event, "operation_id": uid(),
                                   "text": "Confirm the observer test continues."})
            def finished():
                with sqlite3.connect("file:" + str(db) + "?mode=ro", uri=True) as c:
                    found = list(c.execute("SELECT reply_to FROM events WHERE direction='reply'"))
                pushed = {r["event"] for r in records(trace) if r["kind"] == "push"}
                return found == [(event,)] and "turn.finished" in pushed
            wait_for(finished, 25)
            assert provider.inputs == [event] and not provider.errors, provider.errors
            all_rows = records(trace)
            subscriptions = [r for r in all_rows if r["kind"] == "subscribed"]
            requests = [r["params"] for r in all_rows if r["kind"] == "events.subscribe"]
            removed = [r["params"]["subscription_id"] for r in all_rows if r["kind"] == "events.unsubscribe"]
            assert len(subscriptions) >= 2 and len(requests) >= 2
            assert subscriptions[0]["subscription_id"] != subscriptions[1]["subscription_id"]
            assert subscriptions[0]["subscription_id"] in removed
            assert any(r["kind"] == "unsubscribed" and r["ended"] for r in all_rows)
            assert all(r["push_kinds"] == KINDS and r["scope"]["kind"] == "host"
                       and r["categories"] == ["state", "completion", "message"] for r in requests)
            push_kinds = sorted({r["event"] for r in all_rows if r["kind"] == "push"})
            assert set(push_kinds) <= set(KINDS) and "session.state" in push_kinds
            assert sum(r["kind"] == "injected" for r in all_rows) == 1
            print(json.dumps({
                "actual_native_host_and_extension": True,
                "injected_1503": "synthetic test relay, not actual Host overflow",
                "subscriptions": subscriptions, "requests": requests,
                "actual_unsubscribe": removed, "actual_push_kinds": push_kinds,
                "last_observation_resync": status["router"]["last_observation_resync"],
                "one_linked_user_reply": True, "inference": "scripted local provider"
            }, indent=2))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in ("--relay", "--relay-live"):
        sys.exit(relay(*sys.argv[2:], live=sys.argv[1]=="--relay-live"))
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("host", "extension", "stock"):
        parser.add_argument("--" + key, required=True, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sa-push-filter-") as tmp:
        run(args, Path(tmp))
