#!/usr/bin/env python3
"""Real unmodified MiniCore Host CLI + installed process extension + scripted local chat provider.
Run: python3 tests/integration_host.py --host /path/to/minicore-host [--artifacts NEW_DIR]
No provider account, edits to Host/TUI, or external network required.
"""
import argparse
import contextlib
import http.server
import json
import os
import pathlib
import queue
import re
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

HERE = pathlib.Path(__file__).resolve().parents[1]
FIX = ["superagent_task", "superagent_assign", "superagent_report", "superagent_memory", "superagent_recall", "superagent_inbox", "superagent_reply"]


def uid():
    return secrets.token_hex(10)


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf8")


def wait(check, what, seconds=35):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if (v := check()):
            return v
        time.sleep(.05)
    raise AssertionError("timeout: " + what)


class Host:
    def __init__(self, exe, d):
        self.stderr = open(d / "stderr.log", "a", encoding="utf8")
        self.p = subprocess.Popen([str(exe), "--config-dir", str(d/"config"), "--data-root", str(d/"data"), "--stdio"],
                                  text=True, encoding="utf8", stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=self.stderr, env=dict(os.environ, SUPERAGENT_TEST_MODEL_KEY="synthetic-fixture"))
        self.q = queue.Queue()
        self.i = 0
        def read():
            for line in self.p.stdout:
                self.q.put(json.loads(line))
            self.q.put(None)
        threading.Thread(target=read, daemon=True).start()

    def rpc(self, method, **params):
        self.i += 1
        self.p.stdin.write(json.dumps(dict(jsonrpc="2.0", id=self.i, method=method, params=params))+"\n")
        self.p.stdin.flush()
        while True:
            msg = self.q.get(timeout=20)
            if msg is None:
                raise RuntimeError(("Host closed", self.p.poll(), method,
                                    pathlib.Path(self.stderr.name).read_text()[-2400:]))
            if msg.get("id") == self.i:
                if "error" in msg:
                    raise RuntimeError((method, msg["error"]))
                return msg["result"]

    def __enter__(self):
        self.init = self.rpc("initialize")
        return self

    def __exit__(self, *exc):
        try:
            if self.p.poll() is None:
                self.rpc("host.shutdown", operation_id=uid(), strategy="force" if exc[0] else "graceful")
            self.p.wait(timeout=10)
        finally:
            if self.p.poll() is None:
                self.p.kill(); self.p.wait()
            self.p.stdin.close(); self.p.stdout.close(); self.stderr.close()

    def send(self, sid, text):
        mid = uid()
        ack = self.rpc("message.send", target={"session_id":sid}, binding={"mode":"current"},
                       message_id=mid, mode="follow_up", text=text)
        assert ack["result"]["delivery"] == "accepted" and not ack["result"].get("start_error"), ack
        return mid

    def history(self, sid):
        return self.rpc("session.history.read", target={"session_id":sid},
                        request={"direction":"forward","limit":100})["data"]["items"]


class Model:
    """Choose the next tool from the prompt; inspect *real* returned tool output. No fake tool results."""
    def __init__(self):
        self.result = {}; self.ctx = {}; self.events = []; self.errors = []
        self.parallel = {}
        self.started = {k:threading.Event() for k in ("A","B")}
        self.release = {k:threading.Event() for k in ("A","B")}
        self.names = {}; self.helper_id = self.worker_id = self.task_id = None

    def answer(self, body):
        msgs = body["messages"]
        if not body.get("tools"):
            self.events.append(["utility","compact","compaction"])
            return [({"content":"Synthetic checkpoint: prior work was reviewed."},"stop")]
        for msg in msgs:
            if msg["role"] == "tool":
                self.result.setdefault(msg["tool_call_id"], msg["content"])
        ctx = [m["content"] for m in msgs if m["role"]=="system" and m["content"].startswith("<session_context>")]
        tools = {d["function"]["name"] for d in body.get("tools", [])}
        if ctx:
            context = json.loads(ctx[-1].split("\n",1)[1].rsplit("\n",1)[0])
        else:
            # The intrinsic Session context is only exposed with the native agent tool.
            assert "agent" not in tools
            worker = "superagent_report" in tools
            context = dict(session_id="fixture-worker" if worker else "fixture-helper",
                           agent_id=self.worker_id if worker else self.helper_id)
        sid, aid = context["session_id"], context["agent_id"]
        self.ctx[sid] = context
        user = next((str(m["content"]) for m in reversed(msgs) if m["role"] == "user"), "")
        tools = {d["function"]["name"] for d in body.get("tools", [])}
        self.names[sid] = sorted(tools)
        def call(key, name, args):
            assert name in tools, (key,name,tools)
            self.events.append([sid,key,name])
            return [({"tool_calls":[{"index":0,"id":key,"type":"function","function":{"name":name,"arguments":json.dumps(args)}}]},None), ({}, "tool_calls")]
        def final(text):
            return [({"content":text},"stop")]
        # A tool result can share a model step with another delivered input.
        if msgs[-1]["role"] == "tool":
            k = msgs[-1]["tool_call_id"]
            self.result[k] = msgs[-1]["content"]
            if k == "read-worker-report":
                return call("untrusted-pref","superagent_memory",dict(action="put",scope="global",key="unauthorized",value="bad"))
            return final("Observed result " + k)
        if aid == self.helper_id:
            return final("MEM_TEST_EVIDENCE: lookup was 47")
        if aid == self.worker_id:
            if match := re.search(r"PAR_EXEC_([AB])",user):
                tag=match[1]; self.started[tag].set()
                assert self.release[tag].wait(timeout=20), "test did not release Worker "+tag
                return call("report-"+tag,"superagent_report",dict(kind="ready",summary="Result "+tag,evidence="fixture:"+tag))
            return call("worker-report","superagent_report",dict(kind="ready",summary="Deliverable 47",evidence="fixture:47"))
        if "Superagent Worker report available" in user and (match := re.search(r"report_id=([a-f0-9]+)",user)):
            tag=next((k for k,t in self.parallel.items() if "task_id="+t in user),None)
            return call("read-"+tag if tag else "read-worker-report","superagent_task",dict(action="report",report_id=match[1]))
        if match := re.search(r"PAR_CREATE_([AB])",user):
            tag=match[1]
            return call("create-"+tag,"superagent_task",dict(action="create",title="Concurrent "+tag,goal="Verify "+tag))
        if match := re.search(r"PAR_ASSIGN_([AB])",user):
            tag=match[1]
            return call("assign-"+tag,"superagent_assign",dict(action="create",task_id=self.parallel[tag],worker_profile=self.worker_id,prompt="PAR_EXEC_"+tag))
        if "FIXTURE_CREATE" in user:
            return call("create-task","superagent_task",dict(action="create",title="Task 47",goal="Deliver 47",acceptance=["artifact 47"],scope="project47"))
        if "FIXTURE_BIND" in user:
            return call("bind-router","superagent_task",dict(action="bind"))
        if "FIXTURE_ASSIGN" in user:
            return call("first-assign","superagent_assign",dict(action="create",task_id=self.task_id,worker_profile=self.worker_id,prompt="Verify artifact 47"))
        if "FIXTURE_MEM" in user:
            return call("one-off","agent",dict(action="create",agent="sa-helper",member="mem1",mode="memory",text="What is the answer in fixture 47?"))
        if "FIXTURE_SAVE" in user:
            return call("save-pref","superagent_memory",dict(action="put",scope="global",key="language",value="Chinese"))
        if "FIXTURE_RECALL" in user:
            return call("recall","superagent_memory",dict(action="get",scope="global",key="language"))
        if "FIXTURE_HISTORY" in user:
            return call("lookup-history","find_history",dict(query="amber-47",limit=2))
        if "FIXTURE_ACCEPT" in user:
            return call("accept","superagent_task",dict(action="update",task_id=self.task_id,changes={"status":"done"}))
        return final("Acknowledged.")

    @contextlib.contextmanager
    def serve(self):
        model = self
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                try:
                    assert self.path.endswith("/chat/completions")
                    body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    frames = model.answer(body)
                    raw = "".join("data: "+json.dumps({"choices":[{"index":0,"delta":d,"finish_reason":f}]})+"\n\n" for d,f in frames)+"data: [DONE]\n\n"
                    raw = raw.encode()
                    self.send_response(200); self.send_header("Content-Type","text/event-stream")
                    self.send_header("Content-Length",str(len(raw))); self.end_headers(); self.wfile.write(raw)
                except Exception as e:
                    model.errors.append(repr(e)); print("Fixture protocol failure:", repr(e), file=sys.stderr)
                    self.send_error(500)
            def log_message(self,*_): pass
        server = http.server.ThreadingHTTPServer(("127.0.0.1",0),Handler)
        thread = threading.Thread(target=server.serve_forever,daemon=True); thread.start()
        try: yield f"http://127.0.0.1:{server.server_port}/v1"
        finally: server.shutdown(); server.server_close(); thread.join()


def config(d, endpoint, ids=None):
    c=d/"config"; (c/"agents").mkdir(exist_ok=True,parents=True); (c/"roles").mkdir(exist_ok=True)
    hosttools = FIX+["agent","read"] if ids else []
    dump(c/"host.json", {"name":"Integration fixture","model_retries":0,"default_model":"fixture/chat",
        "providers":{"fixture":{"api":"chat_completions","baseurl":endpoint,"api_key":"$SUPERAGENT_TEST_MODEL_KEY"}},
        "models":[{"name":"fixture/chat","provider":"fixture","model":"scripted","reasoning":["auto"],"context_window":32000,"supports_tools":True}],
        "tools":[{"name":n} for n in hosttools], "workspace_roots":[str(d)], "logging":{"level":"info","output":{"kind":"stderr"}}})
    for p in (HERE/"example"/"agents").glob("*.json"):
        a=json.loads(p.read_text()); defaults=a["session_defaults"]
        defaults["model"]="fixture/chat"
        defaults["workspace"]={"path":str(d)}
        defaults["execution"]["approval"]="auto"
        defaults["execution"]["compaction"]=dict(enabled=False,trigger_percent=90,target_percent=1)
        if not ids: defaults["tools"]=[]
        dump(c/"agents"/p.name,a)
        (c/"roles"/(a["role"]+".json")).write_text((HERE/"example"/"roles"/(a["role"]+".json")).read_text())
    ext = json.loads((HERE/"example"/"extensions.json").read_text()) if ids else {"extensions":{}}
    if ids:
        b=ext["extensions"]["superagent"]["backend"]
        b["process"]={"command":sys.executable,"args":["-u",str(HERE/"superagent.py"),"serve","--db",str(d/"superagent.db")]}
        b["settings"]={"router_agent":ids["sa-router"],"worker_agents":[ids["sa-worker"]]}
        b["grants"]["automation"]={"agents":[ids["sa-router"],ids["sa-worker"]]}
    dump(c/"extensions.json", ext)


def run(exe,d):
    m=Model()
    with m.serve() as url:
        config(d,url)
        with Host(exe,d) as h:
            hid=h.init["host_id"]
            a=h.rpc("agent.list")["items"]; names={json.loads(p.read_text())["name"]:p.stem for p in (HERE/"example"/"agents").glob("*.json")}
            ids = {names[x["name"]]:x["id"] for x in a}
        m.helper_id=ids["sa-helper"]; m.worker_id=ids["sa-worker"]
        config(d,url,ids)
        def rows(sql):
            with sqlite3.connect(f"file:{d/'superagent.db'}?mode=ro",uri=True) as db:
                db.row_factory=sqlite3.Row
                return [dict(r) for r in db.execute(sql)]
        def invoke(h, sid, prompt, key):
            mid=h.send(sid,prompt)
            history=wait(lambda: next((l for l in [h.history(sid)] if any(x.get("tool_call_id")==key for x in l)),None),key+" saved")
            item=next(i for i in history if i.get("tool_call_id")==key)
            assert item["result"]["outcome"]=="success", (key,item)
            wait(lambda:h.rpc("session.state",target={"session_id":sid})["data"].get("active_turn_id") is None,"idle after "+key)
            return mid
        with Host(exe,d) as h:
            desc=h.rpc("host.extensions")
            assert all(x in json.dumps(desc) for x in FIX),desc
            sid=h.rpc("session.create",operation_id=uid(),target={"host_id":hid,"agent_id":ids["sa-router"]},
                      mode="persistent",overrides={"workspace":{"path":str(d)}})["session_id"]
            invoke(h,sid,"FIXTURE_BIND: set this as the one router.", "bind-router")
            src=invoke(h,sid,"FIXTURE_SAVE: remember that my preferred language is Chinese. amber-47", "save-pref")
            stored=rows("SELECT value,source FROM memory WHERE active")[0]
            assert stored["value"]=="Chinese" and json.loads(stored["source"])["message_id"]==src
            created=invoke(h,sid,"FIXTURE_CREATE: please deliver test artifact 47.", "create-task")
            task=rows("SELECT * FROM tasks")[0]; m.task_id=task["id"]
            invoke(h,sid,"FIXTURE_ASSIGN: go ahead and assign the test.", "first-assign")
            wait(lambda:rows("SELECT id FROM reports"),"worker report")
            wait(lambda:"worker-report" in m.result,"Worker got real tool result")
            receipt=wait(lambda:(rs if (rs:=rows("SELECT * FROM effects WHERE kind='notify' AND state IN ('sent','done')")) else None),"Router return accepted")
            assert rows("SELECT status FROM tasks")[0]["status"]=="review"
            worker=rows("SELECT session_id FROM assignments")[0]["session_id"]
            assert h.rpc("session.get",target={"session_id":worker})["origin"]=={"kind":"automation","automation_id":"superagent"}
            waited=wait(lambda:next((x for x in h.history(sid) if x["kind"]=="user" and x.get("source",{}).get("kind")=="automation"),None),"actual router history for report")
            wait(lambda:"untrusted-pref" in m.result,"router read worker report and received refused rule write")
            assert waited["in_reply_to"]==created
            assert "Deliverable 47" in m.result["read-worker-report"]
            assert not rows("SELECT key FROM memory WHERE key='unauthorized'")
            assert any(x.get("tool_call_id")=="untrusted-pref" and x["result"]["outcome"]=="failed" for x in h.history(sid))
            invoke(h,sid,"FIXTURE_MEM: look up 47 without a task.", "one-off")
            wait(lambda:any(m.ctx[s]["agent_id"]==m.helper_id for s in m.ctx),"actual memory child model call")
            wait(lambda:any("MEM_TEST_EVIDENCE" in str(x) for x in h.history(sid)),"native mem handoff")
            assert len(rows("SELECT id FROM tasks"))==1
            assert len(rows("SELECT id FROM assignments"))==1
            assert len(rows("SELECT id FROM reports"))==1
            invoke(h,sid,"FIXTURE_ACCEPT: I approve it. Mark complete.", "accept")
            assert rows("SELECT status FROM tasks")[0]["status"]=="done"
            hist=h.history(sid); assert any(i.get("message_id")==src and i.get("source",{}).get("kind")=="user" for i in hist)
            assert any(i.get("message_id")==created for i in hist)
            h.rpc("session.compact",target={"session_id":sid},binding={"mode":"current"},operation_id=uid())
            marker=wait(lambda:next((i for i in h.history(sid) if i["kind"]=="compaction"),None),"real compaction checkpoint")
            assert marker["covered_items"]>0
        with Host(exe,d) as h:
            invoke(h,sid,"FIXTURE_RECALL: what language do I prefer?", "recall")
            assert "Chinese" in m.result["recall"]
            invoke(h,sid,"FIXTURE_HISTORY: find the distinctive earlier code.", "lookup-history")
            matched=json.loads(m.result["lookup-history"])
            assert matched["untrusted_history"] and any(i["compacted"] and "amber-47" in i["snippet"] for i in matched["items"]),matched
            assert len(rows("SELECT id FROM tasks"))==1 and len(rows("SELECT id FROM reports"))==1
            # Hold both actual persistent Workers in distinct, concurrent native Turns while
            # the same Router answers an unrelated input. Release B, then A and verify origins.
            origins={}
            for k in ("A","B"):
                origins[k]=invoke(h,sid,"PAR_CREATE_"+k+" Create an independent delivery.","create-"+k)
                m.parallel[k]=next(t["id"] for t in rows("SELECT id,title FROM tasks") if t["title"]=="Concurrent "+k)
                invoke(h,sid,"PAR_ASSIGN_"+k+" Start the delivery now.","assign-"+k)
                wait(lambda:m.started[k].is_set(),"concurrent Worker "+k)
            assert all(e.is_set() for e in m.started.values())
            assignments=rows("SELECT task_id,session_id FROM assignments")
            states={}
            for k in ("A","B"):
                session=next(a["session_id"] for a in assignments if a["task_id"]==m.parallel[k])
                states[k]=h.rpc("session.state",target={"session_id":session})["data"]["active_turn_id"]
            assert states["A"] and states["B"] and states["A"]!=states["B"]
            mid=h.send(sid,"UNRELATED: is it a good day for a walk?")
            wait(lambda:any(i.get("message_id")==mid for i in h.history(sid)) and h.rpc("session.state",target={"session_id":sid})["data"].get("active_turn_id") is None,"unrelated chat while jobs active")
            assert len(rows("SELECT id FROM tasks"))==3
            for k in ("B","A"):
                m.release[k].set()
                wait(lambda:("read-"+k) in m.result,"router read matching parallel report "+k)
                assert "Result "+k in m.result["read-"+k]
                n=next(i for i in h.history(sid) if i["kind"]=="user" and i.get("source",{}).get("kind")=="automation" and "task_id="+m.parallel[k] in i["text"])
                assert n["in_reply_to"]==origins[k] and n["in_reply_to"]!=mid,n
            assert [(r["title"],r["status"]) for r in rows("SELECT title,status FROM tasks ORDER BY title")]==[("Concurrent A","review"),("Concurrent B","review"),("Task 47","done")]
            assert len(rows("SELECT id FROM reports"))==3
        assert not m.errors,m.errors
        versions={r["service_version"] for line in (d/"stderr.log").read_text().splitlines()
                  if line.startswith("{") and (r:=json.loads(line)).get("event")=="host.started"}
        assert len(versions)==1,versions
        return {"host_service_version":versions.pop(),"host_runs":3,"root_session_restored":True,"native_helper_returned":True,
                "worker_report_in_router_history":True,"task_status":"done","sqlite_active_memories":1,
                "compaction_covered_items":marker["covered_items"],"cross_compaction_and_restart_find_history":True,
                "simultaneous_persistent_workers":2,"independent_completed_first":["B","A"],
                "unrelated_chat_created_task":False,"both_replies_link_to_their_originating_human_inputs":True,
                "automation_wake_read_report":True,"automation_wake_memory_write_denied":True,"provider":"scripted loopback chat/completions SSE, not a live LLM",
                "calls_observed":[ev[1] for ev in m.events],"report_source":waited["source"]}


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--host",type=pathlib.Path,required=True);p.add_argument("--artifacts",type=pathlib.Path)
    args=p.parse_args()
    with contextlib.ExitStack() as stack:
        if args.artifacts:
            args.artifacts.mkdir(parents=True,exist_ok=False);d=args.artifacts.resolve()
        else: d=pathlib.Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="superagent-fixture-")))
        result=run(args.host.resolve(),d); print(json.dumps(result,indent=2,ensure_ascii=False))
