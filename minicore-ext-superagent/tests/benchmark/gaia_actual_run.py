"""Frozen public Gaia2 & Omnilingual-Gaia2, live integration probe, NOT an agent score.

Source: the two public_catalog parquet rows in manifest.json, serialized separately
with gaia_actual_extract.py. Only the active AUI user's actual message enters the
isolated Host. A scripted native Router delegates a harmless controlled clock probe;
its Worker calls the real ARE app, obtains operator approval and returns a report.
The extension's corresponding public delivery writes into the same simulated AUI.
The model has no access to source parquet, future events, state resources or oracle.
"""
import argparse
import gzip
import json
import secrets
import socketserver
import sys
import tempfile
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "fixtures"))
from native_host import call, native, prepare, uid, wait_for, write_json
from host_executor_e2e import Script, payload, tools
from gaia_actual_clock import TOOL
from are.simulation.apps.agent_user_interface import AgentUserInterface
from are.simulation.apps.system import SystemApp
from are.simulation.benchmark.scenario_loader import load_scenario
from are.simulation.environment import Environment, EnvironmentConfig
from are.simulation.scenarios.scenario_imported_from_json.utils import preprocess_scenario

CASES = {"en": "scenario_universe_25_vetd7u", "zh": "scenario_universe_21_2m6akl"}


def attach_worker(a, base, provider, port, token):
    db = prepare(a.host, a.extension, a.stock, base, provider.server_port, "auto")
    config = base / "config"
    def read(name): return json.loads((config / name).read_text())
    ex, hc = read("extensions.json"), read("host.json")
    backend = ex["extensions"]["superagent"]["backend"]
    sid = backend["settings"]["router_session"]
    router = tools("agent", "superagent_inbox", "superagent_assign", "superagent_task", "superagent_reply")
    child = tools("superagent_report", TOOL)
    profile = next((config / "agents").glob("*.json"))
    r = json.loads(profile.read_text())
    r["session_defaults"]["tools"] = router
    write_json(profile, r)
    m = dict(hc["models"][0], name="provider/worker", model="fixture-worker")
    workspace=base/"worker"; workspace.mkdir(mode=0o700)
    hc["workspace_roots"]=[str(workspace)]
    hc["models"].append(m); hc["tools"] = router + child
    write_json(config / "host.json", hc)
    w = dict(r, key="worker", name="worker", session_defaults=dict(r["session_defaults"], tools=child,
             model=m["name"], workspace={"path":str(workspace)}, execution={"approval":"ask"}))
    write_json(config / "agents/worker.json", w)
    # Required tools must be registered when the Host validates the profiles. Until
    # its allocated worker ID is known the clock process is explicitly deny-all.
    def clock_process(worker):
        return {"enabled":True, "backend":{"kind":"process","process":{"command":sys.executable,
                "args":[str(Path(__file__).with_name("gaia_actual_clock.py").resolve()), str(port), token, worker]},
                "grants":{"tools":True}, "required":{"tools":[TOOL]}}}
    ex["extensions"]["gaia-clock"] = clock_process("no-live-agent")
    write_json(config / "extensions.json",ex)
    with native(a.host, base) as h:
        wid = next(r["id"] for r in h.call("agent.list")["items"] if r["name"] == "worker")
        t = {"session_id":sid}
        state = h.call("session.get", target=t)
        h.call("session.update",target=t, operation_id=uid(),binding={"mode":"revision","binding_revision":state["binding_revision"]},
               expected_config_revision=state["config_revision"],changes={"config":{"tools":router}})
    backend["settings"]["worker_agents"]=[wid]
    backend["grants"]["automation"]["agents"].append(wid)
    ex["extensions"]["gaia-clock"] = clock_process(wid)
    write_json(config / "extensions.json", ex)
    return db


class FixedProbe:
    """All tool choices fixed before reading task contents; incapable of solving the task."""
    def __init__(self):
        self.router = 0; self.worker = 0; self.sid = None; self.eid = None
        self.worker_observation = None
    def step(self, req):
        msgs = req["messages"]
        if req["model"] == "fixture-worker":
            n = self.worker; self.worker += 1
            if n == 0:
                return TOOL, {}
            if n == 1:
                v = payload(msgs)
                assert "current_datetime" in v and "current_timestamp" in v, "missing actual app tool result"
                self.worker_observation = v["current_timestamp"]
                return "superagent_report", {"kind":"ready","summary":"Adapter clock: "+v["current_datetime"],"evidence":["fixture:simulation-time"]}
            return None
        n = self.router; self.router += 1
        if n == 0: return "superagent_inbox", {"action":"claim","limit":1}
        if n == 1:
            self.eid = payload(msgs)["items"][0]["event_id"]
            return "superagent_inbox", {"action":"plan","event_id":self.eid,"items":[{"intent":"task","label":"Probe the simulation interface","scope":"work"}]}
        if n == 2:
            self.item = payload(msgs)["items"][0]["item_id"]
            return "superagent_task", {"action":"create","event_id":self.eid,"item_id":self.item,
                   "title":"Non-scoring clock transport probe","goal":"Verify simulated app tool transport only","scope":"work"}
        if n == 3:
            return "superagent_assign", {"action":"prepare","event_id":self.eid,"item_id":self.item,"task_id":payload(msgs)["task_id"],
                   "expected_revision":1,"executor_kind":"worker","brief":"Read the simulated clock and report it.",
                   "delivery_mode":"result_card","expected_result_type":"ready"}
        if n == 4:
            v=payload(msgs); self.sid=v["target_session_id"]; return "agent", v["native_call"]
        if n == 5: return "superagent_inbox", {"action":"finish","event_id":self.eid}
        return None


def run(a, lang):
    with gzip.open(a.rows / f"sa-are-{lang}-row0.json.gz","rb") as f:
        s,completed=load_scenario(f.read(),CASES[lang],False)
    assert s.scenario_id==CASES[lang] and not completed
    # Official no-judge path; no oracle, policy model, remote credentials or paid judge.
    preprocess_scenario(s, judge_config=None)
    env=Environment(config=EnvironmentConfig(oracle_mode=False,queue_based_loop=False,
                    start_time=s.start_time,duration=s.duration,verbose=False))
    with tempfile.TemporaryDirectory(prefix="gaia-actual-") as tmp:
        base=Path(tmp); token=secrets.token_urlsafe(32); started=False; probe=FixedProbe(); server=Script(); server.step=probe.step
        pt=threading.Thread(target=server.serve_forever,daemon=True);pt.start()
        class Clock(socketserver.StreamRequestHandler):
            def handle(self):
                if not secrets.compare_digest(self.rfile.readline(64),(token+"\n").encode()): return
                clock=env.get_app_with_class(SystemApp)
                t=next(t for t in clock.get_tools() if t.name=="SystemApp__get_current_time")
                self.wfile.write((json.dumps(t())+"\n").encode())
        try:
            with socketserver.TCPServer(("127.0.0.1",0),Clock) as world:
                wt=threading.Thread(target=world.serve_forever,daemon=True);wt.start()
                try:
                    db=attach_worker(a,base,server,world.server_address[1],token)
                    with native(a.host,base) as h:
                        wait_for(lambda:call(db,"status",{}).get("host_ready"))
                        prior={m.id for app in s.apps if isinstance(app,AgentUserInterface)
                               for m in app.get_all_messages_from_user()}
                        env.run(s,wait_for_end=False); started=True
                        aui=env.get_app_with_class(AgentUserInterface)
                        aui.wait_for_user_response=False
                        before={m.id for m in aui.get_all_messages_from_agent()}
                        msg=wait_for(lambda:next((m for m in reversed(aui.get_all_messages_from_user()) if m.id not in prior),None), timeout=20)
                        key="are:"+str(msg.id)
                        received=env.time_manager.time()
                        data={"operation_id":key,"message_id":key,"text":msg.content}
                        assert call(db,"chat_send",data)==call(db,"chat_send",data)
                        answered=set(); approved=[]
                        def visible():
                            if server.errors:raise AssertionError(server.errors)
                            if probe.sid:
                                target={"session_id":probe.sid}
                                state=h.call("session.state",target=target)["data"]
                                for v in state["pending_interactions"]:
                                    i=v["interaction_id"]
                                    if i in answered:continue
                                    assert v["request"]["kind"]=="approval" and v["name"] in (TOOL,"superagent_report")
                                    r=h.call("interaction.answer",target=target,binding={"mode":"current"},operation_id=uid(),
                                             interaction_id=i,decision="allow_once")
                                    assert r["result"]["status"]=="answered"; answered.add(i);approved.append(v["name"])
                            return next((r for r in call(db,"chat_page",{"limit":30})["rows"] if r["direction"]=="reply"
                                 and r["kind"]!="ack" and r["reply_to"]==key),None)
                        result=wait_for(visible,timeout=25)
                        assert probe.eid==key and probe.worker_observation is not None and set(approved)=={TOOL,"superagent_report"}
                        aui.send_message_to_user(result["text"])
                        effects=[m for m in aui.get_all_messages_from_agent() if m.id not in before]
                        assert len(effects)==1 and effects[0].content==result["text"]
                        delivered=env.time_manager.time()
                        assert received<=probe.worker_observation<=delivered<env.start_time+s.duration
                        check=s.validate(env)
                        assert check.success is None, "unconfigured judge must not produce a qualifying result"
                        return {"case":CASES[lang],"language":lang,"official_live_user_input":1,"origin_correlated_ui_output":1,
                                "actual_native_worker_calls":[TOOL,"superagent_report"],"operator_allow_once":approved,
                                "user_message_characters":len(msg.content),"first_event_at":received,
                                "worker_read_simulated_time":probe.worker_observation,"world_reply_at":delivered,
                                "official_duration":s.duration,"official_default_validator_result":check.success,
                                "official_scenario_solved":None,"graded":0,"judge_called":False}
                finally:world.shutdown();wt.join()
        finally:
            if started: env.stop();env.join()
            server.shutdown();server.server_close();pt.join()


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for arg in ["host","extension","stock","rows"]:
        p.add_argument("--"+arg,type=lambda v:Path(v).resolve(),required=True)
    p.add_argument("--lang",nargs="+",choices=list(CASES),default=list(CASES))
    a=p.parse_args()
    print(json.dumps({"kind":"non-scoring live public-case adapter probe","inference":"scripted",
                      "exposure":"only current user input and simulation clock, no full app state or oracle",
                      "official_judge_calls":0,"official_model_cases_graded":0,"scoring_failures":0,
                      "note":"scoring not attempted; no judge configured, not a pass or a failed solve","cases":[run(a,k) for k in a.lang]},indent=2))
