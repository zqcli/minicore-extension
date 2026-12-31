"""Pinned official ARE tutorial; tests adapter semantics, NOT a Gaia2 score.

A real MiniCore Router is gated at its model boundary. While busy, ARE produces its
actual user notification; pass that input through the live extension, retaining the
stable ARE message ID. A reply to the first matter must not end this simulator run.
Only the second, correctly correlated actual published answer may change the ARE world.
"""
import argparse
import json
from pathlib import Path
import sys
import tempfile
import time
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fixtures"))
from native_host import call,native,prepare,uid,wait_for
from scripted_provider import serve_provider
from are.simulation.environment import Environment, EnvironmentConfig
from are.simulation.scenarios.scenario_events_tutorial.scenario import ScenarioEventsTutorial

def reference():
    """Runner-only scripted arm: no Host, no claims of a same-model quality comparison."""
    s=ScenarioEventsTutorial();s.initialize();s.aui_app.wait_for_user_response=False
    env=Environment(config=EnvironmentConfig(oracle_mode=False,queue_based_loop=False,verbose=False,
                                               start_time=s.start_time,duration=s.duration))
    try:
        env.run(s,wait_for_end=False)
        deadline=env.start_time+s.duration
        sampled=first=effect=graded=None
        while env.time_manager.time()<deadline:
            msg=s.aui_app.get_last_message_from_user()
            if msg and sampled is None:
                sampled=env.time_manager.time()
                # A reply to an independent queued request must not be forwarded to this world or end the run.
                first=env.time_manager.time()
                assert len(s.aui_app.get_all_messages_from_agent())==0
                s.aui_app.send_message_to_user("Fixture handled: "+msg.content)
                effect=env.time_manager.time()
            if effect is not None and s.validate(env).success is True:
                graded=env.time_manager.time();break
            time.sleep(.025)
        assert None not in (sampled,first,effect,graded) and first<=effect<=graded<deadline
        assert len(s.aui_app.get_all_messages_from_agent())==1
        return dict(arm="official runner only; scripted echo; no MiniCore",notification_at=sampled,
                    independent_reply_at=first,world_write_at=effect,verified_at=graded,deadline=deadline,
                    scenario=s.scenario_id,oracle=False,graded_benchmark=0)
    finally:env.stop();env.join()

def run(args):
    with tempfile.TemporaryDirectory(prefix="sa-are-") as tmp, serve_provider() as provider:
        base=Path(tmp);db=prepare(args.host,args.extension,args.stock,base,provider.server_port,"auto")
        with native(args.host,base):
            wait_for(lambda:call(db,"status",{}).get("host_ready"))
            first=uid();call(db,"chat_send",dict(operation_id=uid(),message_id=first,text="Independent first matter"))
            if not provider.started.wait(10):raise AssertionError("real Router never reached its native model request")
            s=ScenarioEventsTutorial();s.initialize()
            # Do not allow oracle agent actions. Keep official task, events, deadline and validator intact.
            s.aui_app.wait_for_user_response=False
            env=Environment(config=EnvironmentConfig(oracle_mode=False,queue_based_loop=False,verbose=False,
                                                       start_time=s.start_time,duration=s.duration))
            try:
                env.run(s,wait_for_end=False)
                deadline=env.start_time+s.duration
                sampled=next_reply=None;world_time=None;first_time=None;last=None
                while env.time_manager.time() < deadline:
                    user=s.aui_app.get_last_message_from_user()
                    if user and sampled is None:
                        assert not provider.release.is_set() and user.id
                        sampled=env.time_manager.time()
                        key="are:"+str(user.id)
                        payload=dict(operation_id=key,message_id=key,text=user.content)
                        receipt=call(db,"chat_send",payload)
                        assert receipt==call(db,"chat_send",payload)  # duplicate delivery, stable source.
                        provider.release.set()
                    if sampled is not None:
                        rows=call(db,"chat_page",{"limit":20})["rows"]
                        for row in rows:
                            if row["direction"]!="reply" or row["kind"]!="answer":continue
                            if row["reply_to"]==first and first_time is None:
                                first_time=env.time_manager.time()
                            if row["reply_to"]==key and next_reply is None:
                                assert first_time is not None,"second effect without first user reply"
                                next_reply=row["text"];world_time=env.time_manager.time()
                                assert world_time < deadline
                                s.aui_app.send_message_to_user(next_reply)
                    if next_reply and s.validate(env).success is True:
                        last=env.time_manager.time();break
                    time.sleep(.025)
                assert sampled is not None and first_time is not None and next_reply
                assert last is not None and world_time<deadline and len(s.aui_app.get_all_messages_from_agent())==1
                result=s.validate(env)
                assert result.success is True and result.exception is None
                assert not provider.errors
                return dict(official_scenario=s.scenario_id,oracle=False,notification_at=sampled,
                   first_answer_at=first_time,world_write_at=world_time,verified_at=last,deadline=deadline,
                   native_tool_calls=provider.calls,model="local deterministic protocol fixture",graded_benchmark=0,
                   note="official tutorial verifier confirms response presence and inbox properties, not answer relevance")
            finally:
                provider.release.set();env.stop();env.join()
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("host","stock","extension"):p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
    args=p.parse_args();print(json.dumps({"reference":reference(),"product":run(args)},indent=2))
