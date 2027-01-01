"""Native authenticated chat -> Router's actual tools -> persistent Task tags.

Local deterministic scripted provider; no real model, API key, or network
service. The tool declarations, Host sessions, transport, ledger and replies
are real. Run with explicit Host and Extension binaries and Host stock config.
"""

import argparse
import json
import sqlite3
import tempfile
import threading
from pathlib import Path

from host_executor_e2e import Script, payload
from native_host import call, native, uid, wait_for
from next_version_maintenance import configure


class TagScript(Script):
    def __init__(self):
        super().__init__()
        self.project = {}
        self.stage = 0
        self.tids = []
        self.event = None
        self.expected = None

    def step(self, request):
        n = self.stage
        self.stage += 1
        if n in (0, 6, 10):
            functions = {t["function"]["name"]: t["function"] for t in request["tools"]}
            parameters = functions["superagent_task"]["parameters"]
            assert {"tags", "task_ids", "add", "remove"} <= set(parameters["properties"])
            return "superagent_inbox", {"action": "claim", "limit": 1}
        if n in (5, 9, 15):
            assert payload(request["messages"])["event_id"], request["messages"][-1]
            return None
        v = payload(request["messages"])
        if n in (1, 7):
            assert len(v["items"]) == 1 and v["items"][0]["event_id"] == self.expected
            self.event = self.expected
            return "superagent_task", {
                "action": "create", "event_id": self.event,
                "title": "CI fixture " + str(n), "goal": "Verify synthetic build",
                "tags": ["Windows", "ＣＩ", "windows"],
            }
        if n in (2, 8):
            assert v["revision"] == 1 and v["status"] == "todo"
            assert v["tags"] == ["ci", "windows"], v
            self.tids.append(v["task_id"])
            if n == 2:
                return "superagent_task", {"action": "list_tags", "query": "ＣＩ"}
            return "superagent_reply", {
                "event_id": self.event, "kind": "answer",
                "text": "Second task tagged.", "finish_input": True,
            }
        if n == 3:
            assert v["rows"] == [{"tag": "ci", "task_count": 1}], v
            return "superagent_task", {"action": "search", "tags": ["CI", "Windows"]}
        if n == 4:
            assert v["total"] == 1 and v["rows"][0]["task_id"] == self.tids[0], v
            return "superagent_reply", {
                "event_id": self.event, "kind": "answer",
                "text": "First task tagged.", "finish_input": True,
            }
        if n == 11:
            assert len(v["items"]) == 1 and v["items"][0]["event_id"] == self.expected
            self.event = self.expected
            return "superagent_task", {
                "action": "tags", "event_id": self.event, "task_ids": self.tids,
                "add": ["Build"], "remove": ["CI"],
            }
        if n == 12:
            assert {r["task_id"] for r in v["rows"]} == set(self.tids), v
            assert all(r["tags"] == ["build", "windows"] for r in v["rows"]), v
            return "superagent_task", {"action": "search", "tags": ["Build", "Windows"]}
        if n == 13:
            assert v["total"] == 2 and {r["task_id"] for r in v["rows"]} == set(self.tids), v
            return "superagent_task", {"action": "list_tags", "query": "CI"}
        if n == 14:
            assert v["total"] == 0, v
            return "superagent_reply", {
                "event_id": self.event, "kind": "answer",
                "text": "Both tasks relabeled.", "finish_input": True,
            }
        raise AssertionError(("unexpected native call", n))


def run(args, base):
    script = TagScript()
    thread = threading.Thread(target=script.serve_forever, daemon=True)
    thread.start()
    try:
        db = configure(args, base, script, maintenance=False)
        config = json.loads((base / "config/extensions.json").read_text())
        sid = config["extensions"]["superagent"]["backend"]["settings"]["router_session"]

        def sql(query, params=()):
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as c:
                return c.execute(query, params).fetchall()

        with native(args.host, base) as h:
            wait_for(lambda: call(db, "status", {})["host_ready"])

            def chat(text, target_stage):
                eid = uid()
                script.expected = eid
                call(db, "chat_send", {"operation_id": uid(), "message_id": eid, "text": text})

                def handled():
                    assert not script.errors, script.errors
                    return (
                        script.stage == target_stage
                        and sql("SELECT state FROM events WHERE id=?", (eid,)) == [("handled",)]
                        and h.call("session.state", target={"session_id": sid})["data"]["active_turn_id"] is None
                    )

                wait_for(handled, timeout=25)
                assert sql("SELECT count(*) FROM events WHERE reply_to=? AND kind='answer'", (eid,)) == [(1,)]
                return eid

            first = chat("Queue a Windows CI verification task with tags.", 6)
            second = chat("Queue another Windows CI verification task with tags.", 10)
            before = sql("SELECT * FROM tasks ORDER BY id")
            assert len(before) == 2
            third = chat("Replace CI with build on both previous tasks.", 16)
            assert sql("SELECT * FROM tasks ORDER BY id") == before
            assert sql("SELECT task_id,tag FROM task_tags ORDER BY task_id,tag") == [
                (tid, tag) for tid in sorted(script.tids) for tag in ["build", "windows"]
            ]
            assert sql("SELECT origin_event_id FROM tasks ORDER BY origin_event_id") == [(eid,) for eid in sorted([first, second])]
            assert sql("SELECT count(*) FROM executions") == [(0,)]
            page = call(db, "work_page", {"tags": ["build", "windows"], "status": "todo"})
            assert page["total"] == 2 and all(r["revision"] == 1 for r in page["rows"])
            assert all(r["tags"] == ["build", "windows"] for r in page["rows"])
            assert not script.errors, script.errors
            return {
                "boundary": "scripted inference; real Host Router tool declarations/transport, extension IPC and ledger",
                "user_inputs": 3, "public_replies": 3,
                "tool_calls": [list(item) for item in script.issued],
                "tasks": 2, "bulk_add_remove": True,
                "records_unchanged": True, "original_sources": 2,
                "same_task_ids": True, "tags": ["build", "windows"],
                "native_executions": 0, "last_input": third,
            }
    finally:
        script.shutdown()
        script.server_close()
        thread.join(2)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("host", "extension", "stock"):
        p.add_argument("--" + name, required=True, type=lambda s: Path(s).resolve())
    with tempfile.TemporaryDirectory(prefix="sa-router-tags-") as tmp:
        print(json.dumps(run(p.parse_args(), Path(tmp)), indent=2))
