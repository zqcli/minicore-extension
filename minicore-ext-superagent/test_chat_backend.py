"""Chat mode ownership and revision regression tests."""
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import threading
import unittest
from unittest.mock import patch
import uuid
from store import Store
from chat_store import ChatStore
from superagent import Superagent, ROUTER_HOOK, HELPER_HOOK, validate_public_router_config

class ChatBackendTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=str(Path(self.tmp.name)/"ledger.sqlite3")
        self.db=Store(self.path)
        self.addCleanup(self.db.close)
        self.db.bind_router("router-session")
        self.app=Superagent(self.path,None)
        self.app.store=self.db
        self.app.host={"host_id":"host"}
        self.app.router_agent="router"
        self.app.worker_agents={"worker"}
        self.app.init={"extension_id":"superagent"}
        self.app.chat_enabled=True
        self.app.helper_agent="0123456789abcdefghjk"
        self.app.chat=ChatStore(self.db)
        self.app.ready.set()
        self.ctx={"host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"R1"}
        self.mid=self.app.chat.submit(uuid.uuid4().hex,"make A")["id"]
        self.mid2=self.app.chat.submit(uuid.uuid4().hex,"make B")["id"]

    def call(self,name,args,call=None,ctx=None):
        return self.app.invoke({"name":name,"arguments":args,"call_id":call or uuid.uuid4().hex,"context":ctx or self.ctx},threading.Event())

    def claim(self):
        return self.call("superagent_inbox",{"action":"claim"})["items"]

    def task(self,mid=None,call=None,goal="goal"):
        return self.call("superagent_task",{"action":"create","goal":goal,"title":"A","scope":"Project A","source_message_id":mid or self.mid},call)

    def test_ownership_dedup_and_independent_replies(self):
        with self.assertRaisesRegex(ValueError,"not claimed"):self.task()
        self.assertEqual(len(self.claim()),2)
        with self.assertRaisesRegex(ValueError,"reply"):
            self.call("superagent_inbox",{"action":"finish","message_id":self.mid})
        a=self.task(call="create")
        self.assertEqual(self.task(call="create")["id"],a["id"])
        with self.assertRaisesRegex(ValueError,"identity"):self.task(self.mid2,call="create",goal="different")
        for mid,text in ((self.mid,"ack A"),(self.mid2,"ack B"),(self.mid,"result A")):
            result=self.call("superagent_reply",{"reply_to":mid,"text":text})
            self.assertEqual(result["reply_to"],mid)
        self.assertEqual([r["text"] for r in self.app.chat.history()["items"] if r["direction"]=="reply"],["ack A","ack B","result A"])
        self.call("superagent_inbox",{"action":"finish","message_id":self.mid})
        with self.assertRaisesRegex(ValueError,"not claimed"):self.task()
        with self.assertRaises(ValueError):self.call("superagent_task",{"action":"create","title":"bad","goal":"bad","source_message_id":self.mid2},ctx={**self.ctx,"turn_id":"other"})
        self.assertEqual(self.db.summarize_tasks()["total"],1)

    def worker(self,task):
        assn=self.call("superagent_assign",{"action":"create","task_id":task["id"],"worker_profile":"worker","prompt":"do","source_message_id":self.mid})
        e=self.db.claim_effect("owner")
        self.db.bind_assignment(assn["id"],"worker-session",e["id"],"owner")
        send=self.db.claim_effect("owner")
        self.db.finish_effect(send["id"],"owner","sent")
        return assn,send

    def report(self,send,turn,kind="ready",source_kind="automation"):
        c={**self.ctx,"agent_id":"worker","session_id":"worker-session","turn_id":turn}
        history=[{"kind":"user","turn_id":turn,"source":{"kind":source_kind,"automation_id":"superagent"},"message_id":send["payload"]["host_request_id"]}]
        with patch.object(self.app,"history_backwards",return_value=iter(history)):
            return self.call("superagent_report",{"kind":kind,"summary":"result"},ctx=c)

    def test_late_old_report_does_not_override_new_revision(self):
        self.claim()
        t=self.task()
        a,old=self.worker(t)
        up={"action":"update","task_id":t["id"],"changes":{"goal":"new","blocked_reason":"waiting for approved input"},"source_message_id":self.mid2}
        self.assertEqual(self.call("superagent_task",up,call="edit")["revision"],2)
        self.assertEqual(self.call("superagent_task",up,call="edit")["revision"],2)
        late=self.report(old,"W1")
        self.assertFalse(late["current"])
        self.assertEqual(self.db.get_task(t["id"])["blocked_reason"],"waiting for approved input")
        self.assertEqual(self.db.search_page("report",task_id=t["id"],current_only=True)["items"],[])
        # Old report notification is a durable private event; scheduler may
        # publish it, but it cannot grant authority to modify the new task.
        e=self.db.claim_effect("owner")
        self.assertEqual(e["kind"],"notify")
        self.db.finish_effect(e["id"],"owner","done")
        self.call("superagent_assign",{"action":"send","assignment_id":a["id"],"prompt":"updated","source_message_id":self.mid2})
        send=self.db.claim_effect("owner")
        self.assertEqual(send["payload"]["revision"],2)
        self.db.finish_effect(send["id"],"owner","sent")
        fabricated=self.report(send,"W2",source_kind="user")
        self.assertFalse(fabricated["current"])
        fresh=self.report(send,"W3")
        self.assertTrue(fresh["current"])
        self.assertEqual(self.db.get_task(t["id"])["status"],"review")
        self.assertIsNone(self.db.get_task(t["id"])["blocked_reason"])

    def test_stale_transport_rejection_and_create_receipt_are_not_new_state(self):
        self.claim()
        t=self.task()
        a=self.call("superagent_assign",{"action":"create","task_id":t["id"],"worker_profile":"worker","prompt":"v1","source_message_id":self.mid})
        effect=self.db.claim_effect("owner")
        self.call("superagent_task",{"action":"update","task_id":t["id"],"source_message_id":self.mid2,
            "changes":{"goal":"v2","blocked_reason":"new constraint"}})
        self.db.finish_effect(effect["id"],"owner","done",{"rejected":"old failure"})
        self.assertEqual(self.db.get_task(t["id"])["blocked_reason"],"new constraint")
        self.assertEqual(self.db.get_assignment(a["id"])["status"],"failed")
        a2=self.call("superagent_assign",{"action":"create","task_id":t["id"],"worker_profile":"worker","prompt":"v2","source_message_id":self.mid2})
        e2=self.db.claim_effect("owner")
        self.call("superagent_task",{"action":"update","task_id":t["id"],"source_message_id":self.mid2,"changes":{"goal":"v3"}})
        self.db.bind_assignment(a2["id"],"worker-new",e2["id"],"owner")
        self.assertEqual(self.db.get_task(t["id"])["status"],"todo")
        self.assertEqual(self.db.claim_effect("owner")["payload"]["revision"],2)

    def test_report_only_event_is_not_user_authority(self):
        self.claim()
        a=self.task()
        _,send=self.worker(a)
        r=self.report(send,"W1")
        event=self.app.chat.enqueue_report(r["id"],"worker result",self.mid,a["id"])
        for mid in (self.mid,self.mid2):
            self.call("superagent_reply",{"reply_to":mid,"text":"ack"})
            self.call("superagent_inbox",{"action":"finish","message_id":mid})
        self.ctx["turn_id"]="R2"
        self.assertEqual(self.claim()[0]["id"],event["id"])
        with self.assertRaisesRegex(ValueError,"not claimed"):self.task(event["id"])
        with self.assertRaises(ValueError):self.call("superagent_reply",{"reply_to":self.mid2,"text":"wrong topic","report_id":r["id"],"task_id":a["id"]})
        self.assertEqual(self.call("superagent_reply",{"reply_to":self.mid,"text":"complete","report_id":r["id"],"task_id":a["id"]})["reply_to"],self.mid)

    def test_helper_link_and_cross_turn_result_has_reply_not_write_authority(self):
        self.claim()
        args={"action":"link_helper","source_message_id":self.mid,"helper_session_id":"child","helper_message_id":"initial"}
        receipt={"host_id":"host","agent_id":self.app.helper_agent,"session_id":"child","message_id":"initial","member":"lookup",
                 "result":{"steps":{"session":{"status":"succeeded"},"message":{"status":"succeeded"}}}}
        native=[{"kind":"tool_result","turn_id":"R1","name":"agent","tool_call_id":"native-create",
                 "result":{"outcome":"success","output":{"content":json.dumps(receipt)}},
                 "delegations":[{"origin":{"turn_id":"R1","tool_call_id":"native-create"},
                   "child":{"agent_id":self.app.helper_agent,"session_id":"child"},"task_message_id":"initial"}]},
                {"kind":"assistant","turn_id":"R1","response":{"content":[{"type":"tool_call","data":{
                    "tool_call_id":"native-create","name":"agent","arguments":{"action":"create","mode":"memory","member":"lookup","agent":self.app.helper_agent,"allow_delegation":False,
                    "text":"Superagent helper "+self.mid+"\nlookup"}}}]}}]
        with patch.object(self.app,"history_backwards",side_effect=lambda *a:iter(native)):
            with self.assertRaisesRegex(ValueError,"does not match"):self.call("superagent_inbox",{**args,"source_message_id":self.mid2})
            self.assertEqual(self.call("superagent_inbox",args)["source_message_id"],self.mid)
        for mid in (self.mid,self.mid2):
            self.call("superagent_reply",{"reply_to":mid,"text":"ack"})
            self.call("superagent_inbox",{"action":"finish","message_id":mid})
        # The actual native result arrived in R2, but that Router turn
        # ended without inbox. A later turn R3 must recover it exactly once.
        self.ctx["turn_id"]="R3"
        item={"kind":"user","turn_id":"R2","message_id":"result-mid","in_reply_to":"initial","text":"lookup evidence",
              "source":{"kind":"agent","relation":"child","message_kind":"result","source":{"agent_id":self.app.helper_agent,"session_id":"child"}}}
        with patch.object(self.app,"history_backwards",return_value=iter([{**item,"in_reply_to":"unrelated"}])):
            self.assertEqual(self.claim(),[])
        with patch.object(self.app,"history_backwards",return_value=iter([item])):
            event=self.claim()[0]
        self.assertEqual(event["kind"],"helper_result")
        self.assertEqual(event["reply_to"],self.mid)
        with self.assertRaises(ValueError):self.task(event["id"])
        with self.assertRaises(ValueError):self.call("superagent_reply",{"reply_to":self.mid2,"text":"bad","report_id":event["report_id"]})
        self.assertEqual(self.call("superagent_reply",{"reply_to":self.mid,"text":"result","report_id":event["report_id"]})["reply_to"],self.mid)
        self.assertEqual(self.db.pending_helpers(),[])

    def test_scoped_hook_fail_closed_and_role_isolation(self):
        def gate(name,args,**extra):
            return self.app.before_toolcall({**self.ctx,"hook_id":ROUTER_HOOK,"source":"native",
                "tool_call_id":"gate-call","tool_name":name,"arguments":args,**extra})["decision"]
        helper={"action":"create","agent":self.app.helper_agent,"mode":"memory","allow_delegation":False,
                "member":"lookup","text":"Superagent helper "+self.mid+"\nread requested evidence"}
        self.assertEqual(gate("agent",helper),"deny") # not claimed
        self.claim()
        self.assertEqual(gate("agent",helper),"allow")
        for args in ({**helper,"agent":"worker"},{**helper,"mode":"persistent"},{**helper,"allow_delegation":True},
                     {**helper,"instructions":"override"},{**helper,"workspace":"elsewhere"},{**helper,"model":"some"},
                     {**helper,"reasoning":"high"},{**helper,"text":"Superagent helper fabricated\nwork"},
                     {**helper,"text":"Superagent helper "+self.mid}, {"action":"wait"}, {"action":"send"},
                     {"action":"inspect","target":"parent"},{"action":"control","command":"close","scope":True},
                     {"action":"control","command":"close","member":"lookup"}):
            self.assertEqual(gate("agent",args),"deny")
        for tool in ("read","write","bash","edit","apply_patch","web_search","mcp-server","superagent_report"):
            self.assertEqual(gate(tool,{}),"deny")
        for tool in ("superagent_task","superagent_assign","superagent_recall","superagent_inbox","superagent_reply","superagent_memory","find_history"):
            self.assertEqual(gate(tool,{}),"allow")
        self.assertEqual(gate("agent",{"action":"inspect","target":"team"}),"allow")
        self.assertEqual(gate("agent",helper,session_id="other"),"deny")
        self.assertEqual(gate("agent",helper,source="external"),"deny")
        for tool,result in (("read","allow"),("bash","allow"),("agent","deny"),("superagent_task","deny"),("superagent_assign","deny"),("superagent_memory","deny")):
            self.assertEqual(gate(tool,{},hook_id=HELPER_HOOK,agent_id=self.app.helper_agent,session_id="child"),result)
        self.call("superagent_reply",{"reply_to":self.mid,"text":"ack"})
        self.call("superagent_inbox",{"action":"finish","message_id":self.mid})
        self.assertEqual(gate("agent",helper),"deny")

    def test_named_project_scope_and_explicit_global_migration(self):
        self.claim()
        for scope in (None,"","  ","global","Global"):
            args={"action":"create","title":"Not project","goal":"query","source_message_id":self.mid}
            if scope is not None:args["scope"]=scope
            with self.assertRaisesRegex(ValueError,"named project"):
                self.call("superagent_task",args)
        old=self.db.create_task("Legacy","old") # prior native ledger
        self.assertEqual(self.call("superagent_task",{"action":"get","task_id":old["id"]})["id"],old["id"])
        with self.assertRaisesRegex(ValueError,"named project"):
            self.call("superagent_assign",{"action":"create","task_id":old["id"],"worker_profile":"worker","prompt":"x","source_message_id":self.mid})
        with self.assertRaisesRegex(ValueError,"named project"):
            self.call("superagent_task",{"action":"update","task_id":old["id"],"changes":{"goal":"new"},"source_message_id":self.mid})
        migrated=self.call("superagent_task",{"action":"update","task_id":old["id"],"changes":{"scope":"Project A"},"source_message_id":self.mid})
        self.assertEqual(migrated["scope"],"Project A")
        backlog=self.call("superagent_task",{"action":"create","scope":"Project A","title":"Future","goal":"plan only","status":"backlog","source_message_id":self.mid})
        with self.assertRaisesRegex(ValueError,"not authorized"):
            self.call("superagent_assign",{"action":"create","task_id":backlog["id"],"worker_profile":"worker","prompt":"x","source_message_id":self.mid})
        task=self.task()
        a,_=self.worker(task)
        self.assertEqual(self.db.get_assignment(a["id"])["status"],"dispatched")

    def test_strict_scheduler_cannot_launch_preexisting_global_effect(self):
        old=self.db.create_task("Legacy", "old")
        assn=self.db.create_assignment(old["id"],"worker",prompt="old")
        e=self.db.claim_effect(self.app.owner)
        self.app.dispatch_effect(e) # rpc=None: would fail if it attempted Host dispatch
        self.assertEqual(self.db.get_effect(e["id"])["result"],{"skipped":"named project scope required"})
        self.assertEqual(self.db.get_assignment(assn["id"])["status"],"failed")
        self.assertEqual(self.db.get_task(old["id"])["status"],"todo")
        self.assertIsNone(self.db.get_task(old["id"])["blocked_reason"])

    def test_strict_router_requires_explicit_provider_search_off(self):
        for cfg in ({},{"web_search":None},{"web_search":"live"},{"web_search":"cached"},{"source":"external","web_search":"off"}):
            with self.assertRaisesRegex(ValueError,"explicit web_search"):
                validate_public_router_config(cfg)
        validate_public_router_config({"web_search":"off"})
        validate_public_router_config({"source":"native","web_search":"off"})

    def test_wake_revalidates_effective_router_config_and_binding(self):
        state={"host_id":"host","session_id":"router-session","agent_id":"router",
               "data":{"active_turn_id":None,"status":"idle","binding_revision":7}}
        valid={"id":"router-session","mode":"persistent","agent_id":"router",
               "origin":{"kind":"user"},"binding_revision":7,"config":{"web_search":"off"}}
        for info,allow in (({**valid,"config":{}},False),
                           ({**valid,"config":{"web_search":"live"}},False),
                           ({**valid,"config":{"source":"other","web_search":"off"}},False),
                           ({**valid,"agent_id":"other"},False),
                           ({**valid,"binding_revision":8},False),(valid,True)):
            calls=[]
            def rpc(method,args):
                calls.append((method,args))
                if method=="session.state":return state
                if method=="session.get":return info
                if method=="message.send":
                    return {"host_id":"host","session_id":"router-session","agent_id":"router",
                            "message_id":args["message_id"],"result":{"delivery":"accepted"}}
                raise AssertionError(method)
            self.app.rpc=SimpleNamespace(call=rpc)
            self.app.last_chat_poll=0; self.app.next_wake=0
            self.app.wake_attempts=0; self.app.wake_head=None; self.app.wake_error=None
            with patch.object(self.app,"refresh_router_context"),patch.object(self.app,"subscribe_observers"):
                self.app.chat_tick()
            self.assertEqual([method for method,_ in calls],["session.state","session.get"]+(["message.send"] if allow else []))
            self.assertEqual(self.app.chat.status()["pending"],2)
            if allow:
                self.assertEqual(calls[-1][1]["binding"]["binding_revision"],7)
                self.assertIsNone(self.app.wake_error)
            else:self.assertTrue(self.app.wake_error)

    def test_strict_init_requires_actual_helper_id_and_hook_grant(self):
        base={"ext_protocol_version":4,"host_capabilities":["automation"],"grants":["tools","automation"],
              "settings":{"router_agent":"router","router_session":"router-session","worker_agents":["worker"],"chat_enabled":True}}
        for settings,grants in ((base["settings"],base["grants"]),
             ({**base["settings"],"helper_agent":"helper alias"},base["grants"]+["hooks.before_toolcall"]),
             ({**base["settings"],"helper_agent":self.app.helper_agent},base["grants"])):
            with self.assertRaises(ValueError):
                Superagent(self.path,None).initialize({**base,"settings":settings,"grants":grants})
        good=Superagent(self.path,None).initialize({**base,"settings":{**base["settings"],"helper_agent":self.app.helper_agent},
                                                   "grants":base["grants"]+["hooks.before_toolcall"]})
        self.assertEqual({h["hook_id"]:h["scope"] for h in good["hooks"]},
                         {ROUTER_HOOK:{"agent":"router"},HELPER_HOOK:{"agent":self.app.helper_agent}})
        legacy=Superagent(self.path,None).initialize({**base,"settings":{**base["settings"],"chat_enabled":False}})
        self.assertEqual(legacy["hooks"],[])

if __name__=="__main__": unittest.main()
