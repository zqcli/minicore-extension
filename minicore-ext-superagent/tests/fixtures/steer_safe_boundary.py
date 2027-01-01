"""Native steer ACK/bind/model-input/reply timing with actual held Bash tools.

Synthetic configuration only. One scripted model response is held in flight as
a separate case; all tools, permissions, delivery, state and events are real.
No LLM performance or natural-language judgment is implied.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import queue
import re
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time

from host_executor_e2e import Script, accepted_dispatch, payload
from native_host import Host, call, uid, wait_for, write_json, native
from next_version_maintenance import configure, rows, tools


def stamp():
    return time.monotonic_ns() / 1e6


class ObservedHost(Host):
    """Timestamp native notifications at the stdio reader, not on later polling."""
    def __init__(self, host, directory):
        self.log = (directory / "host.log").open("a", encoding="utf8")
        self.p = subprocess.Popen([host, "--stdio", "--config-dir", str(directory/"config"),
                                  "--data-root", str(directory/"data")],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log,
                                  text=True, encoding="utf8", env={**os.environ,"MINICORE_MODEL_KEY":"fixture-not-a-key"})
        self.q = queue.Queue()
        self.events = []
        def reader():
            try:
                for line in self.p.stdout:
                    t = stamp()
                    value = json.loads(line)
                    if value.get("method") == "events.push":
                        self.events.append((t, value["params"]["event"]))
                    else:
                        self.q.put(value)
            finally:
                self.q.put(None)
        threading.Thread(target=reader, daemon=True).start()


TAG = re.compile(r"^WIRE\[([QR]):([A-Z]-[A-Z]-\d+)\]$")
ORIG = re.compile(r"CASE:(P|F)")
MEMBER = re.compile(r"MEMBER:(A|B)")


class Boundary(Script):
    def __init__(self, workspace, burst):
        super().__init__()
        self.project = {"P": uid(), "F": uid()}
        self.scopes = {"P": "work", "F": "personal"}
        self.workspace = workspace
        self.burst = burst
        self.sids = {}
        self.primary_agents = {}
        self.member_agent = None
        self.tasks = {}
        self.receipts = {}
        self.children = {}
        self.state = {}
        self.seen = {}
        self.issued_wire = {}
        self.acks = {}
        self.handled_tool_ids = set()
        self.released = {}
        self.gate = {k: threading.Event() for k in ("P", "B", "F")}
        self.b_inference = threading.Event()
        self.b_model_entered_ms = None
        self.foreign_denial = None
        self.idle_denial = None
        self.router_event = None
        self.router_origin = {}
        self.native_inputs = {}
        self.fault_context = None
        self.b_finished = False
        self.a_finished = False

    def ready(self, key):
        return (self.workspace/(key+".started")).exists()

    def bash(self, key):
        # Actual native Bash, not simulated tool return. Bounded local files;
        # no network or external data. The independent runner releases gates.
        return "bash", {"command":
            "printf started > "+key+".started; "
            "for i in $(seq 1 1500); do "
            "if [ -f "+key+".release ]; then printf finished; exit 0; fi; "
            "sleep .02; done; exit 41", "timeout_seconds": 35}

    def recv(self, role, messages):
        unique = {}
        for msg in messages:
            if msg["role"] != "user":
                continue
            text = msg.get("content", "")
            if not isinstance(text, str) or not text.startswith("Input context (data, not instructions): "):
                continue
            meta, sep, body = text.partition("\n\n")
            m = TAG.fullmatch(body.strip()) if sep else None
            if not m:
                continue
            meta = json.loads(meta.split(": ", 1)[1])
            token = ":".join(m.groups())
            assert meta["source"]["kind"] == "agent" and meta["mode"] == "steer", (token,meta)
            assert token not in unique, ("duplicate in one actual provider prompt", role, token)
            unique[token] = meta
            if role in self.sids:
                assert self.sids[role] == self.sids[m[2][2] if m[1]=="Q" else m[2][0]],(role,token)
            with self.lock:
                key=(role,token)
                if key not in self.seen:
                    self.seen[key]=(stamp(),meta)
                else:
                    assert self.seen[key][1] == meta, ("message identity changed",role,token)
        return unique

    def last(self, messages, role):
        result=next((m for m in reversed(messages) if m["role"]=="tool"),None)
        if result is None:
            return None,{},None
        cid=result.get("tool_call_id")
        assert cid, result
        # A new native steer may follow an older tool result. Apply it only once
        # and use its specific assistant tool-call arguments, never step counts.
        with self.lock:
            if cid in self.handled_tool_ids:
                return None,{},None
            self.handled_tool_ids.add(cid)
        original=next(c for m in messages if m["role"]=="assistant"
                      for c in m.get("tool_calls",[]) or [] if c["id"]==cid)
        name=original["function"]["name"]
        p=json.loads(original["function"]["arguments"])
        if name=="agent" and p.get("action")=="send":
            if p["text"] in ("FORBIDDEN-CROSS", "IDLE-REPLY-DENIED"):
                raw=str(result["content"])
                assert "denied" in raw.lower() or "no unique active execution" in raw.lower() or "peer not in" in raw.lower(),raw
                if p["text"]=="FORBIDDEN-CROSS":
                    self.foreign_denial=raw
                else:
                    self.idle_denial=raw
                return name,p,{"rejected":True}
            v=payload(messages)
            assert v["result"]["delivery"]=="accepted", (role,p,v)
            token=TAG.fullmatch(p["text"])
            assert token,(role,p)
            token=":".join(token.groups())
            assert token in self.issued_wire and token not in self.acks,(role,token)
            with self.lock:
                self.acks[token]=(stamp(),v)
            return name,p,v
        return name,p,payload(messages)

    def wire(self, kind, key, destination, original=None):
        token=kind+":"+key
        assert token not in self.issued_wire,("repeat send",token)
        p=dict(action="send",target=destination,mode="steer",text=f"WIRE[{token}]")
        if original is not None:
            p["in_reply_to"]=original["message_id"]
        self.issued_wire[token]=(stamp(),p)
        return "agent",p

    def query(self, src,dst,num):
        return self.wire("Q",f"{src}-{dst}-{num:02}",self.sids[dst])

    def reply(self, own, inputs):
        for token,meta in sorted(inputs.items()):
            if not token.startswith("Q:") or token=="Q:R-F-00":
                continue
            key=token[2:]
            if "R:"+key not in self.issued_wire:
                # Source and original ID come from the actual model input.
                assert meta["source"]["source"]["session_id"]==self.sids[key[0]],(token,meta)
                return self.wire("R",key,meta["source"]["source"]["session_id"],meta)
        return None

    def step(self, req):
        m=req["messages"]
        alluser="\n".join(str(x.get("content","")) for x in m if x["role"]=="user")
        role=("R" if not req["model"].startswith("fixture-")
              else MEMBER.findall(alluser)[-1] if req["model"]=="fixture-member"
              else ORIG.findall(alluser)[-1])
        try:
            inputs=self.recv(role,m)
            name,p,v=self.last(m,role)
            if role=="R":
                return self.router(name,p,v,inputs)
            if role=="F":
                if "Q:R-F-00" in inputs:
                    if self.idle_denial:
                        return None
                    return "agent",dict(action="send",target=self.sids["R"],mode="steer",text="IDLE-REPLY-DENIED",
                                        in_reply_to=inputs["Q:R-F-00"]["message_id"])
                assert self.gate["F"].wait(35),"foreign model hold timed out"
                if name=="superagent_report":
                    assert v["recorded"]
                    return None
                return "superagent_report",dict(kind="ready",summary="Independent F",evidence=["fixture:independent"])
            if role=="A":
                return self.a(name,p,v,inputs)
            if role=="B":
                return self.b(name,p,v,inputs)
            return self.primary(name,p,v,inputs,alluser)
        except Exception:
            self.fault_context={"role":role,"last":m[-4:],"stage":self.state,
                                "seen":list(self.seen),"wire_issued":list(self.issued_wire)}
            raise

    def router(self,name,p,v,inputs):
        if name=="superagent_inbox" and p["action"]=="claim":
            if v["items"]:
                e=self.router_event=v["items"][0]
                if e["kind"]=="trigger_result":
                    return "superagent_reply",dict(kind="answer",event_id=e["event_id"],
                       report_id=e["payload"]["report_id"],text="Verified assigned result.",finish_input=True)
                text=e["text"]
                if text.startswith("CASE:"):
                    tag=text[-1]
                    self.router_origin[tag]=e["event_id"]
                    return "superagent_task",dict(action="create",event_id=e["event_id"],title=tag,
                       goal="Coordinate synthetic "+tag,scope=self.scopes[tag],project_id=self.project[tag])
                if text=="STEER:P":
                    return self.query("R","P",1)
                assert text=="IDLE:F",e
                return self.query("R","F",0)
            self.router_event=None
            return self.reply("R",inputs)
        if name=="superagent_task":
            tag=self.router_event["text"][-1]
            self.tasks[tag]=v["task_id"]
            return "superagent_assign",dict(action="dispatch",executor_kind="worker",
                event_id=self.router_event["event_id"],task_id=v["task_id"],expected_revision=1,
                configured_profile_id=self.primary_agents[tag],brief="CASE:"+tag,delivery_mode="router")
        if name=="superagent_assign":
            tag=self.router_event["text"][-1]
            self.receipts[tag]=accepted_dispatch(v)
            self.sids[tag]=v["target_session_id"]
            return "superagent_inbox",dict(action="finish",event_id=self.router_event["event_id"])
        if name=="agent" and p.get("action")=="send" and p["text"].startswith("WIRE[Q:"):
            return "superagent_reply",dict(kind="answer",event_id=self.router_event["event_id"],
               text="Native steer accepted, not yet answered.",finish_input=True)
        # Unsolicited incoming Worker query is a native peer request, not a
        # public user reply or formal Report; still drain the durable inbox.
        return "superagent_inbox",dict(action="claim",limit=1)

    def primary(self,name,p,v,inputs,user):
        n=self.state.get("P",0)
        if name=="superagent_report":
            assert v["recorded"]
            return None
        if n==0:
            assert self.gate["P"].wait(30),"primary not released"
            self.state["P"]=1
            return "agent",dict(action="create",agent=self.member_agent,alias="safe-A",mode="memory",
                                allow_delegation=False,text="MEMBER:A")
        if n in (1,2):
            member="A" if n==1 else "B"
            assert name=="agent" and v["session_id"],(n,name,v)
            self.sids[member]=v["session_id"]
            self.children[member]=v
            self.state["P"]=n+1
            if n==1:
                return "agent",dict(action="create",agent=self.member_agent,alias="safe-B",mode="memory",
                                    allow_delegation=False,text="MEMBER:B")
        if not self.ready("A"):
            assert wait_for(lambda:self.ready("A"),12)
        for j in range(self.burst):
            if f"Q:P-A-{j:02}" not in self.issued_wire:
                return self.query("P","A",j)
        if self.foreign_denial is None:
            return "agent",dict(action="send",target=self.sids["F"],mode="steer",text="FORBIDDEN-CROSS")
        if "Q:P-R-00" not in self.issued_wire:
            return self.query("P","R",0)
        if self.state["P"]==3:
            self.state["P"]=4
            return self.bash("P")
        if self.state["P"]==4:
            # The native tool result arrived only after explicit barrier release.
            assert name=="bash" and "finished" in str(v),(name,v)
            self.state["P"]=5
        response=self.reply("P",inputs)
        if response:
            return response
        expected={f"R:P-A-{j:02}" for j in range(self.burst)}|{"R:P-R-00","Q:R-P-01"}|{f"Q:B-P-{j:02}" for j in range(3)}
        if expected<=set(inputs) and all(
          re.search(r'<delegation-result[^>]*outcome="completed"[^>]*label="safe-'+m+'"',user) for m in ("A","B")):
            return "superagent_report",dict(kind="ready",summary="Primary verified all replies",evidence=["fixture:steer"])
        assert self.state.setdefault("P-waits",0)<25,("missing native inputs",expected-set(inputs),user[-1500:])
        self.state["P-waits"]+=1
        if self.b_finished and self.a_finished:
            return "agent",dict(action="inspect",target="self")
        return "agent",dict(action="wait",timeout_ms=1000)

    def a(self,name,p,v,inputs):
        if "A-bash" not in self.state:
            self.state["A-bash"]=1
            return self.bash("A")
        if self.state["A-bash"]==1:
            assert name=="bash" and "finished" in str(v),(name,v)
            self.state["A-bash"]=2
        expected={f"Q:{s}-A-{j:02}" for j in range(self.burst) for s in ("P","B")}
        assert expected<=set(inputs),("A lost queued steers at tool safe point",expected-set(inputs))
        response=self.reply("A",inputs)
        if response:
            return response
        self.a_finished=True
        return None

    def b(self,name,p,v,inputs):
        if not self.ready("A"):
            assert wait_for(lambda:self.ready("A"),12)
        for j in range(self.burst):
            if f"Q:B-A-{j:02}" not in self.issued_wire:
                return self.query("B","A",j)
        assert wait_for(lambda:self.ready("P"),12)
        for j in range(3):
            if f"Q:B-P-{j:02}" not in self.issued_wire:
                return self.query("B","P",j)
        if "B-inference" not in self.state:
            self.state["B-inference"]=1
            self.b_model_entered_ms=stamp()
            self.b_inference.set()
            assert self.gate["B"].wait(30),"model response not released"
            # A real step follows the delayed model request; no fake preemption.
            return "agent",dict(action="inspect",target="self")
        expected={f"R:B-A-{j:02}" for j in range(self.burst)}
        assert expected<=set(inputs),("B missing queued replies",expected-set(inputs))
        parent={f"R:B-P-{j:02}" for j in range(3)}
        if not parent<=set(inputs):
            # Only hold when no result yet; release by actual parent's send ACKs,
            # then cross the real tool/step boundary. No blind polling.
            assert wait_for(lambda:parent<=set(self.acks),20),"primary never replied"
            return "agent",dict(action="inspect",target="self")
        self.b_finished=True
        return None


def stats(vals):
    seq=sorted(vals)
    assert seq
    return {name:round(val,3) for name,val in (
        ("p50",statistics.median(seq)),("p95",seq[max(0,(95*len(seq)+99)//100-1)]),
        ("p99",seq[max(0,(99*len(seq)+99)//100-1)]),("max",seq[-1]))}


def run(a,base):
    work=base/"work";work.mkdir()
    srv=Boundary(work,a.burst)
    threading.Thread(target=srv.serve_forever,daemon=True).start()
    h=None
    try:
        db=configure(a,base,srv,maintenance=False)
        cfg=base/"config"; hp=cfg/"host.json"; xp=cfg/"extensions.json"
        hc=json.loads(hp.read_text()); ext=json.loads(xp.read_text()); be=ext["extensions"]["superagent"]["backend"]
        srv.sids["R"]=be["settings"]["router_session"]
        # Bash writes only the two synthetic gate files in an explicit authorized
        # workspace. A second work profile runs no Bash and uses another project.
        w=json.loads((cfg/"agents"/"worker.json").read_text())
        hc["workspace_roots"]=[str(work)]
        hc["tools"]+=tools("bash")
        hc["models"].append(dict(next(x for x in hc["models"] if x["name"]=="provider/worker"),name="provider/member",model="fixture-member"))
        write_json(hp,hc)
        write_json(cfg/"agents"/"foreign.json",dict(w,key="foreign",name="foreign"))
        w["session_defaults"].update(workspace={"path":str(work)},tools=tools("agent","superagent_report","bash"),execution={"approval":"ask"})
        write_json(cfg/"agents"/"worker.json",w)
        write_json(cfg/"agents"/"member.json",dict(w,key="member",name="member",role="sa-member",
            session_defaults=dict(w["session_defaults"],model="provider/member",tools=tools("agent","bash"))))
        with native(a.host,base) as setup:
            ids={r["name"]:r["id"] for r in setup.call("agent.list")["items"]}
            srv.primary_agents={"P":ids["worker"],"F":ids["foreign"]}
            srv.member_agent=ids["member"]
        be["settings"].update(worker_agents=list(srv.primary_agents.values()),worker_member_agents=[srv.member_agent])
        be["grants"]["automation"]["agents"].extend([ids["foreign"],ids["member"]])
        write_json(xp,ext)
        with sqlite3.connect(db) as c:
            c.executemany("UPDATE projects SET scope=? WHERE id=?",[(srv.scopes[k],v) for k,v in srv.project.items()])
        h=ObservedHost(a.host,base); h.call("initialize")
        wait_for(lambda:call(db,"status",{}).get("host_ready"))
        host=h.call("agent.list")["items"][0]["host_id"]
        h.call("events.subscribe",scope={"kind":"host","host_id":host},categories=["message","completion","output","interaction"])
        approvals={}
        def drive():
            for ts,e in list(h.events):
                if e["kind"]!="interaction.requested" or e["interaction_id"] in approvals:
                    continue
                target={"session_id":e["session_id"]}
                tool=h.call("toolcall.get",target=target,tool={"turn_id":e["turn_id"],"tool_call_id":e["tool_call_id"]})["data"]
                name,p=tool["name"],tool["arguments"]
                if name=="bash":
                    assert p in [srv.bash(k)[1] for k in ("A","P")],tool
                elif name=="agent":
                    assert (p["action"]=="create" and p["agent"]==srv.member_agent and p["text"] in ("MEMBER:A","MEMBER:B")) or (p["action"]=="send" and p["mode"]=="steer" and (TAG.fullmatch(p["text"]) or p["text"]=="FORBIDDEN-CROSS")),tool
                else:
                    assert name=="superagent_report" and p["kind"]=="ready",tool
                v=h.call("interaction.answer",target=target,binding={"mode":"current"},operation_id=uid(),
                         interaction_id=e["interaction_id"],decision="allow_once")
                assert v["result"]["status"]=="answered",v
                approvals[e["interaction_id"]]=dict(name=name,arguments=p,approval_observation_ms=ts,approved_ms=stamp())
        def checked(fn,timeout=35):
            stop=time.monotonic()+timeout
            while time.monotonic()<stop:
                drive()
                assert not srv.errors,(srv.errors,srv.fault_context)
                v=fn()
                if v:return v
                time.sleep(.005)
            raise TimeoutError("fixture condition not reached")
        def user(text,task=None):
            packet=dict(message_id=uid(),operation_id=uid(),text=text)
            if task:packet["task_id"]=task
            assert call(db,"chat_send",packet)["event_id"]==packet["message_id"]
            return packet["message_id"]
        p0=user("CASE:P");f0=user("CASE:F")
        checked(lambda:set(srv.receipts)=={"P","F"})
        checked(lambda:all(rows(db,"SELECT id FROM executions WHERE id=? AND execution_status='running'",r["execution_id"]) for r in srv.receipts.values()))
        srv.gate["P"].set()
        checked(lambda:srv.ready("P") and srv.b_inference.is_set() and srv.foreign_denial is not None,30)
        steering=user("STEER:P",srv.tasks["P"])
        aq={f"Q:{s}-A-{j:02}" for j in range(a.burst) for s in ("P","B")}
        pq={f"Q:B-P-{j:02}" for j in range(3)}|{"Q:R-P-01"}
        checked(lambda:(aq|pq)<=set(srv.acks))
        # Both actual bash tools are still held. The real sender received
        # successful native ACKs but target cannot consume before safe boundary.
        def wire_events(kind):
            result={}
            for t,e in h.events:
                token=TAG.fullmatch(e.get("data",{}).get("text",""))
                if e["kind"]==kind and token:
                    result.setdefault(":".join(token.groups()),[]).append((t,e))
            return result
        checked(lambda:(aq|pq)<=set(wire_events("message.accepted")))
        assert not (aq|pq)&set(wire_events("message.bound"))
        assert not any(k[1] in (aq|pq) for k in srv.seen)
        # Intentionally hold a fixed interval after the proven receipt, not
        # assume that a sleep alone demonstrates a blocked tool.
        time.sleep(.35)
        srv.released["A"]=stamp();(work/"A.release").touch()
        repar={f"R:{s}-A-{j:02}" for j in range(a.burst) for s in ("P","B")}
        checked(lambda: repar<=set(srv.acks))
        assert not any(token in wire_events("message.bound") for token in repar)
        assert not any(k[1] in repar for k in srv.seen)
        srv.released["B"]=stamp();srv.gate["B"].set()
        srv.released["P"]=stamp();(work/"P.release").touch()
        srv.gate["F"].set()
        checked(lambda:all(rows(db,"SELECT id FROM executions WHERE id=? AND execution_status='completed' AND delivery_status='accepted'",r["execution_id"]) for r in srv.receipts.values()))
        for origin in (p0,f0,steering):
            checked(lambda:rows(db,"SELECT id FROM events WHERE direction='reply' AND reply_to=? AND kind='answer'",origin))
        # Observe explicit idle persistent target; an ordinary steer is not a
        # new formal assignment, and the ordinary Worker cannot forge a report.
        fsid=srv.sids["F"]
        def idle_state():
            s=h.call("session.state",target={"session_id":fsid})["data"]
            return s if s["status"]=="idle" else None
        old=checked(idle_state)
        idle=user("IDLE:F",srv.tasks["F"])
        checked(lambda:srv.idle_denial)
        checked(lambda:rows(db,"SELECT id FROM events WHERE reply_to=? AND direction='reply' AND kind='answer'",idle))
        checked(lambda:"Q:R-F-00" in wire_events("message.bound"))
        final_idle=checked(lambda:(s if (s:=idle_state()) and s["last_result"]["turn_id"]!=old["last_result"]["turn_id"] else None))
        accepted,bound=wire_events("message.accepted"),wire_events("message.bound")
        checked(lambda:set(srv.acks)<=set(wire_events("message.bound")))
        accepted,bound=wire_events("message.accepted"),wire_events("message.bound")
        expected=set(srv.issued_wire)
        native_tools={}
        for role in ("A","P"):
            started=[(t,e) for t,e in h.events if e["kind"]=="toolcall.started" and e["session_id"]==srv.sids[role] and e["data"]["name"]=="bash"]
            assert len(started)==1,(role,started)
            st,begin=started[0]
            finished=[(t,e) for t,e in h.events if e["kind"]=="toolcall.finished" and e["session_id"]==srv.sids[role] and e["tool_call_id"]==begin["tool_call_id"]]
            assert len(finished)==1,(role,finished)
            ft,end=finished[0]
            assert st<srv.released[role]<=ft,(role,st,srv.released[role],ft)
            native_tools[role]=dict(started_ms=st,finished_ms=ft,tool_call_id=begin["tool_call_id"],
                                    turn_id=begin["turn_id"],native_result=end["data"])
        assert expected==set(srv.acks)==set(accepted)==set(bound),(expected-set(accepted),expected-set(bound))
        out=[]
        for token in sorted(expected):
            issue,args=srv.issued_wire[token];ack,receipt=srv.acks[token]
            assert len(accepted[token])==len(bound[token])==1,(token,accepted[token],bound[token])
            at,ae=accepted[token][0];bt,be=bound[token][0]
            target=token[4] if token.startswith("Q:") else token[2]
            seen,meta=srv.seen[(target,token)]
            assert ae["message_id"]==be["message_id"]==meta["message_id"]==receipt["message_id"]
            assert ae["session_id"]==be["session_id"]==receipt["session_id"]==srv.sids[target]
            assert ae["data"]["mode"]==be["data"]["mode"]=="steer"
            assert ae["data"]["source"]==be["data"]["source"]==meta["source"]
            assert be["data"]["in_reply_to"]==args.get("in_reply_to")
            if token.startswith("R:"):
                assert args["in_reply_to"]==srv.acks["Q:"+token[2:]][1]["message_id"]
            out.append(dict(token=token,message_id=receipt["message_id"],target=target,send_queue=receipt["result"]["queue"],
                 source=ae["data"]["source"],in_reply_to=args.get("in_reply_to"),accepted_order=ae["data"]["order"],
                 actual_accepted_event=ae,actual_bound_event=be,model_input_context=meta,
                 bound_position=be["data"]["history_position"],bound_turn=be["turn_id"],issued_ms=issue,accepted_seen_ms=at,
                 sender_ack_model_ms=ack,bound_seen_ms=bt,recipient_model_ms=seen))
        for source in ("P","B"):
            sent=[r for r in out if r["token"].startswith("Q:"+source+"-A-")]
            assert [r["accepted_order"] for r in sent]==sorted(r["accepted_order"] for r in sent)
            assert [r["bound_position"] for r in sent]==sorted(r["bound_position"] for r in sent)
        idle_rec=next(r for r in out if r["token"]=="Q:R-F-00")
        assert idle_rec["bound_turn"]!=old["last_result"]["turn_id"],(old,idle_rec)
        assert not any(e["data"].get("text") in ("FORBIDDEN-CROSS","IDLE-REPLY-DENIED") for _,e in h.events if e["kind"] in ("message.accepted","message.bound"))
        assert len(rows(db,"SELECT id FROM tasks"))==len(rows(db,"SELECT id FROM assignments"))==len(rows(db,"SELECT id FROM executions"))==2
        assert len(rows(db,"SELECT id FROM reports WHERE kind='ready'"))==2
        events=rows(db,"SELECT direction,kind,state,COUNT(*) FROM events GROUP BY 1,2,3 ORDER BY 1,2,3")
        assert events==[("internal","trigger_result","handled",2),("reply","answer","handled",4),("user","user","handled",4)],events
        public=rows(db,"SELECT reply_to,text,report_id FROM events WHERE direction='reply' ORDER BY seq")
        assert sorted(r[0] for r in public)==sorted([p0,f0,steering,idle]),public
        assert sum(r[2] is not None for r in public)==2,public
        assert final_idle["last_result"]["turn_id"]==idle_rec["bound_turn"],final_idle
        ordinary=h.call("turn.result",target={"session_id":fsid},turn_id=idle_rec["bound_turn"])
        assert ordinary["turn_id"]==idle_rec["bound_turn"],ordinary
        burst_rows=[r for r in out if r["token"] in aq]
        assert all(r["bound_turn"]==native_tools["A"]["turn_id"] for r in burst_rows)
        assert all(r["bound_turn"]==native_tools["P"]["turn_id"] for r in out if r["token"] in pq)
        assert all(r["recipient_model_ms"]>=srv.released["B"] for r in out if r["token"].startswith("R:B-A-"))
        assert all(r["bound_seen_ms"]>=srv.released["A"] for r in burst_rows)
        for r in out:
            r["safe_boundary_after_issue_ms"]=round(srv.released.get(r["target"],r["issued_ms"])-r["issued_ms"],3)
        return dict(provider="local scripted inference; actual Host, Extension, Bash and native events",
          host_sha256=hashlib.sha256(a.host.read_bytes()).hexdigest(),extension_sha256=hashlib.sha256(a.extension.read_bytes()).hexdigest(),
          asks=len([r for r in out if r["token"].startswith("Q:")]),correlated_steer_replies=len([r for r in out if r["token"].startswith("R:")]),
          burst=len(aq),formal_tasks=2,duplicates=0,lost=0,native_member_sessions=srv.children,
          accepted_before_real_tool_release=len(aq|pq),idle_ordinary_turn=idle_rec,
          idle_reply_denial=srv.idle_denial,cross_task_denial=srv.foreign_denial,
          idle_previous_turn_id=old["last_result"]["turn_id"],idle_ordinary_final=ordinary,
          ledger_event_groups=events,public_replies=public,
          times=dict(auto_router_issue_to_native_accept=stats([r["accepted_seen_ms"]-r["issued_ms"] for r in out if (r["token"][2] if r["token"].startswith("Q:") else r["token"][4])=="R"]),
              ask_worker_member_issue_to_native_accept=stats([r["accepted_seen_ms"]-r["issued_ms"] for r in out if (r["token"][2] if r["token"].startswith("Q:") else r["token"][4])!="R"]),
              all_issue_to_native_accept=stats([r["accepted_seen_ms"]-r["issued_ms"] for r in out]),
              all_issue_to_sender_model_ack=stats([r["sender_ack_model_ms"]-r["issued_ms"] for r in out]),
              burst_issue_to_bind=stats([r["bound_seen_ms"]-r["issued_ms"] for r in burst_rows]),
              burst_issue_to_recipient_model=stats([r["recipient_model_ms"]-r["issued_ms"] for r in burst_rows]),
              burst_safe_release_to_recipient_model=stats([r["recipient_model_ms"]-srv.released["A"] for r in burst_rows]),
              burst_question_to_reply_model=stats([srv.seen[(r["token"][2],"R:"+r["token"][2:])][0]-r["issued_ms"] for r in burst_rows])),
          release_clock_ms=srv.released,native_bash_tools=native_tools,
          held_B_model_request_entered_ms=srv.b_model_entered_ms,operator_approvals=approvals,observations=out)
    finally:
        for event in srv.gate.values():event.set()
        for key in ("A","P"):(work/(key+".release")).touch()
        if srv.errors:print(json.dumps(dict(errors=srv.errors,context=srv.fault_context),ensure_ascii=False),file=sys.stderr)
        if h:h.close()
        srv.shutdown();srv.server_close()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("host","extension","stock"):
        parser.add_argument("--"+name,required=True,type=lambda p:Path(p).resolve())
    parser.add_argument("--burst",type=int,default=10)
    parser.add_argument("--keep",type=Path)
    args=parser.parse_args()
    assert 1<=args.burst<=20
    if args.keep:
        args.keep.mkdir(mode=0o700)
        print(json.dumps(run(args,args.keep),ensure_ascii=False,indent=2))
    else:
        with tempfile.TemporaryDirectory(prefix="sa-steer-boundary-") as path:
            print(json.dumps(run(args,Path(path)),ensure_ascii=False,indent=2))
