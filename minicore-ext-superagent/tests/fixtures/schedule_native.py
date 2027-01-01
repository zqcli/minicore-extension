"""Real Host scheduler, two final recurring occurrences and a restart.

Only inference and the existing Task/plan seed are synthetic. The due events,
Router claims, replies and acknowledgement are produced by native processes.
"""
import argparse
import json
import sqlite3
import tempfile
import time
from pathlib import Path

from native_host import call, native, prepare, uid, wait_for
from scripted_provider import serve_provider


def exercise(args, root):
    with serve_provider() as provider:
        provider.release.set()
        db = prepare(args.host, args.extension, args.stock, root,
                     provider.server_port, "auto")
        with native(args.host, root):
            wait_for(lambda: call(db, "status", {})["host_ready"])
        task, source, plan_a, plan_b = (uid() for _ in range(4))
        now = int(time.time() * 1000)
        due_a, due_b = now + 1000, now + 10_000
        # Two existing recurring plans at their final scheduled time. The
        # previous occurrences/Task setup are intentionally not replayed.
        with sqlite3.connect(db) as conn:
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
                            VALUES(?,'main','user','user','Test previously authorized periodic reminders','owner','main_chat',?,'handled')""",
                         (source, now))
            conn.execute("""INSERT INTO tasks(id,scope,title,goal,acceptance,constraints,kind,status,revision,origin_event_id,created_at,updated_at)
                            VALUES(?,'owner','Periodic reminders','Remind at both agreed times','[]','[]','ongoing','todo',1,?,?,?)""",
                         (task, source, now, now))
            conn.executemany("""INSERT INTO schedules(id,task_id,spec,enabled,epoch,next_due_at,end_at)
                                VALUES(?,?,?,1,1,?,?)""",
                             [(plan_a, task, json.dumps({"mode": "interval", "interval_seconds": 60}), due_a, due_a),
                              (plan_b, task, json.dumps({"mode": "interval", "interval_seconds": 120}), due_b, due_b)])

        def events():
            with sqlite3.connect("file:" + str(db) + "?mode=ro", uri=True) as c:
                return c.execute("""SELECT id,json_extract(payload,'$.schedule_id'),state
                                    FROM events WHERE kind='scheduled' ORDER BY seq""").fetchall()

        def replies():
            with sqlite3.connect("file:" + str(db) + "?mode=ro", uri=True) as c:
                return c.execute("SELECT reply_to FROM events WHERE direction='reply' ORDER BY seq").fetchall()

        with native(args.host, root):
            wait_for(lambda: call(db, "status", {})["host_ready"])
            wait_for(lambda: len(events()) == 1 and events()[0][2] == "handled" and len(replies()) == 1)
            first = events()[0]
            assert first[1] == plan_a, first

        # The second deadline passes while Host is offline.
        time.sleep(max(0, (due_b - int(time.time() * 1000) + 500) / 1000))
        with native(args.host, root):
            wait_for(lambda: call(db, "status", {})["host_ready"])
            wait_for(lambda: len(events()) == 2 and all(e[2] == "handled" for e in events()) and len(replies()) == 2)
            final = events()
            assert final[0] == first and final[1][1] == plan_b
            assert replies() == [(e[0],) for e in final]
            assert provider.inputs == [e[0] for e in final] and not provider.errors, provider.errors
            with sqlite3.connect("file:" + str(db) + "?mode=ro", uri=True) as c:
                assert c.execute("SELECT enabled,epoch,next_due_at FROM schedules ORDER BY id").fetchall() == [(0,1,None),(0,1,None)]
        print(json.dumps({"actual_host": True, "scripted_provider": True,
                          "plans": 2, "unique_due_occurrences": 2, "unique_replies": 2,
                          "first_after_exhaustion": True, "second_due_while_offline": True}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for name in ("host", "extension", "stock"):
        parser.add_argument("--" + name, required=True, type=lambda p: Path(p).resolve())
    with tempfile.TemporaryDirectory(prefix="sa-scheduler-native-") as t:
        exercise(parser.parse_args(), Path(t))
