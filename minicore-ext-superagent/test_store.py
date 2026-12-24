import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from store import Store

class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "superagent.sqlite3"
        self.store = Store(self.path)
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.store.close)

    def make_worker(self, i=1):
        t = self.store.create_task(f"任务{i}", f"完成目标{i}", source={"position":i})
        a = self.store.create_assignment(t["id"],"worker",prompt=f"处理{i}")
        e = self.store.claim_effect("owner")
        self.assertEqual(e["kind"],"create")
        self.store.bind_assignment(a["id"],f"worker-{i}",e["id"],"owner")
        e = self.store.claim_effect("owner")
        self.assertEqual(e["kind"],"send")
        self.store.finish_effect(e["id"],"owner","sent",{"accepted":True})
        return t,a

    def test_router_binding(self):
        self.assertIsNone(self.store.get_router())
        self.assertEqual(self.store.bind_router("s1"),"s1")
        self.assertEqual(self.store.bind_router("s1"),"s1")
        with self.assertRaises(ValueError): self.store.bind_router("s2")

    def test_task_report_ownership_and_acceptance(self):
        t1,a1=self.make_worker(1)
        t2,a2=self.make_worker(2)
        r=self.store.add_report("worker-1","t1","c","ready","准备验收")
        self.assertEqual(self.store.get_task(t1["id"])["status"],"review")
        self.assertEqual(self.store.get_task(t2["id"])["status"],"in_progress")
        self.assertEqual(self.store.list_reports(t1["id"])[0]["id"],r["id"])
        r2=self.store.add_report("worker-1","t1","c","ready","重复")
        self.assertTrue(r2["duplicate"])
        self.assertEqual(r2["id"],r["id"])
        self.assertEqual(len(self.store.list_effects("pending")),1)
        self.store.transition_assignment(a1["id"],"ended")
        a3=self.store.create_assignment(t1["id"],"worker",prompt="复核")
        old=self.store.add_report("worker-1","t2","c","blocked","old assignment")
        self.assertFalse(old["current"])
        self.assertIsNone(self.store.get_task(t1["id"])["blocked_reason"])
        self.assertNotEqual(a3["id"],a1["id"])
        self.store.update_task(t1["id"],{"status":"done"})
        self.assertEqual(self.store.get_task(t1["id"])["status"],"done")
        with self.assertRaises(ValueError): self.store.add_report("unknown","t1","c","ready","fake")

    def test_unknown_effect_not_replayed(self):
        t=self.store.create_task("故障","恢复")
        a=self.store.create_assignment(t["id"],"worker",prompt="test")
        e=self.store.claim_effect("generation1")
        other=Store(self.path)
        self.addCleanup(other.close)
        self.assertEqual(other.recover_effects("generation2"),1)
        self.assertEqual(other.get_assignment(a["id"])["status"],"unknown")
        self.assertRegex(e["payload"]["host_request_id"],r"^[0123456789abcdefghjkmnpqrstvwxyz]{20}$")
        self.assertEqual(other.list_effects("unknown")[0]["payload"]["host_request_id"],e["payload"]["host_request_id"])
        self.assertIsNone(other.claim_effect("generation2"))
        with self.assertRaises(ValueError): self.store.finish_effect(e["id"],"generation1","done")
        with self.assertRaises(ValueError): other.create_assignment(t["id"],"new")

    def test_order_and_unknown_blocks_followup(self):
        t,a=self.make_worker(1)
        with patch("store._now",return_value=123456):
            e1=self.store.queue_send(a["id"],"first")
            e2=self.store.queue_send(a["id"],"second")
        self.assertEqual(e1["created_at"],e2["created_at"])
        self.assertEqual(self.store.claim_effect("owner")["id"],e1["id"])
        self.assertIsNone(self.store.claim_effect("owner2"))
        self.store.finish_effect(e1["id"],"owner","unknown")
        self.assertIsNone(self.store.claim_effect("owner2"))
        self.assertEqual(self.store.list_effects("pending")[0]["id"],e2["id"])
        t2=self.store.create_task("独立任务","独立工作")
        self.store.create_assignment(t2["id"],"worker",prompt="unrelated")
        self.assertEqual(self.store.claim_effect("owner2")["kind"],"create")

    def test_report_ack_does_not_drop_dispatch(self):
        t,a=self.make_worker(1)
        r=self.store.add_report("worker-1","t","c","ready","done")
        self.assertEqual(self.store.ack_report(r["id"])["state"],"pending")
        e=self.store.claim_effect("owner")
        self.assertEqual(e["kind"],"notify")
        self.assertEqual(self.store.ack_report(r["id"])["state"],"dispatching")
        self.store.finish_effect(e["id"],"owner","sent")
        self.assertTrue(self.store.ack_report(r["id"])["acknowledged"])
        self.assertEqual(self.store.ack_report(r["id"])["state"],"done")

    def test_confirmed_rejection_is_not_unknown(self):
        t=self.store.create_task("目标","创建失败")
        a=self.store.create_assignment(t["id"],"worker",prompt="run")
        e=self.store.claim_effect("owner")
        self.store.finish_effect(e["id"],"owner","done",{"rejected":"not allowed"})
        self.assertEqual(self.store.get_assignment(a["id"])["status"],"failed")
        self.assertIn("not allowed",self.store.get_task(t["id"])["blocked_reason"])
        self.assertIsNone(self.store.claim_effect("owner"))
        t2,a2=self.make_worker(2)
        self.store.queue_send(a2["id"],"follow-up")
        e=self.store.claim_effect("owner")
        self.store.finish_effect(e["id"],"owner","done",{"rejected":"queue full"})
        a2=self.store.get_assignment(a2["id"])
        self.assertEqual(a2["status"],"waiting")
        self.assertEqual(a2["session_id"],"worker-2")

    def test_resolve_only_correlated_unknown_send(self):
        t,a=self.make_worker(1)
        self.store.queue_send(a["id"],"first")
        self.store.queue_send(a["id"],"second")
        e=self.store.claim_effect("owner")
        self.store.finish_effect(e["id"],"owner","unknown")
        with self.assertRaises(ValueError):self.store.resolve_send(e["id"],"wrong-id","turn")
        self.assertIsNone(self.store.claim_effect("owner"))
        resolved=self.store.resolve_send(e["id"],e["payload"]["host_request_id"],"turn")
        self.assertEqual(resolved["state"],"sent")
        self.assertTrue(resolved["result"]["bound"])
        self.assertEqual(self.store.get_assignment(a["id"])["status"],"dispatched")
        self.assertEqual(self.store.claim_effect("owner")["payload"]["prompt"],"second")

    def test_user_call_idempotency(self):
        def src(call,turn="turn-a"):
            return {"session_id":"router","turn_id":turn,"call_id":call}
        t=self.store.create_task("任务","goal",source=src("task"))
        self.assertEqual(self.store.create_task("任务","goal",source=src("task"))["id"],t["id"])
        t2=self.store.create_task("任务","goal",source=src("task","turn-b"))
        self.assertNotEqual(t2["id"],t["id"])
        a=self.store.create_assignment(t["id"],"w",src("assign"),"prompt")
        self.assertEqual(self.store.create_assignment(t["id"],"w",src("assign"),"prompt")["id"],a["id"])
        with self.assertRaises(ValueError):self.store.create_assignment(t2["id"],"w",src("assign"),"prompt")
        e=self.store.claim_effect("owner")
        self.store.bind_assignment(a["id"],"w1",e["id"],"owner")
        e=self.store.claim_effect("owner")
        self.store.finish_effect(e["id"],"owner","sent")
        send=self.store.queue_send(a["id"],"follow-up",src("send"))
        self.assertEqual(self.store.queue_send(a["id"],"follow-up",src("send"))["id"],send["id"])
        with self.assertRaises(ValueError):self.store.queue_send(a["id"],"different",src("send"))
        self.assertNotEqual(self.store.queue_send(a["id"],"follow-up",src("send","turn-b"))["id"],send["id"])
        self.assertEqual(self.store.get_effect(send["id"])["id"],send["id"])

    def test_exact_summary(self):
        for status in ("backlog","todo","in_progress","review","done"):
            self.store.create_task(status,"goal",scope="project",status=status)
        t=self.store.create_task("other","goal",status="todo",scope="other")
        self.store.update_task(t["id"],{"blocked_reason":"wait"})
        summary=self.store.summarize_tasks()
        self.assertEqual(summary["counts"],{"backlog":1,"todo":2,"in_progress":1,"review":1,"done":1})
        self.assertEqual((summary["total"],summary["committed"],summary["done"],summary["blocked"]),(6,5,1,1))
        self.assertEqual(self.store.summarize_tasks("project")["total"],5)
        self.assertEqual(self.store.summarize_tasks("none")["total"],0)

    def test_memory_cjk_revision_forget(self):
        first=self.store.put_memory("global","推送规则","不推送",{"position":1},0)
        self.assertEqual(len(self.store.search_memory("推送")),1)
        second=self.store.put_memory("global","推送规则","等待确认",{"position":2},first["revision"])
        with self.assertRaises(ValueError):
            self.store.put_memory("global","推送规则","错误旧值",{"position":1},first["revision"])
        forgotten=self.store.forget_memory("global","推送规则",second["revision"])
        self.assertFalse(forgotten["active"])
        self.assertEqual(self.store.search_memory("推送"),[])
        with self.assertRaises(ValueError):
            self.store.put_memory("global","推送规则","旧值",{"position":1})
        restored=self.store.put_memory("global","推送规则","用户明确恢复",{"position":3},explicit=True)
        self.assertEqual(restored["revision"],4)

    def test_atomic_concurrent_claim(self):
        t=self.store.create_task("目标","并发领取")
        self.store.create_assignment(t["id"],"worker",prompt="run")
        def claim(i):
            other=Store(self.path)
            try: return other.claim_effect(f"owner-{i}")
            finally:other.close()
        with ThreadPoolExecutor(max_workers=8) as ex:
            results=list(ex.map(claim,range(20)))
        self.assertEqual(len([r for r in results if r]),1)

    def test_literal_and_bounded_results(self):
        for i in range(100):
            self.store.create_task(f"项目{i}%","目的",scope="one" if i%2 else "two")
        self.assertEqual(len(self.store.list_tasks(scope="one",limit=100)),50)
        self.assertEqual(len(self.store.list_tasks(query="%",limit=20)),20)
        self.assertEqual(self.store.list_tasks(query="不存在"),[])
        with self.assertRaises(ValueError):self.store.list_tasks(limit=101)
        with self.assertRaises(ValueError): self.store.create_task("x","a"*20000)

    def test_recover_only_previous_owner_and_active_assignments(self):
        _,live=self.make_worker(1)
        _,retired=self.make_worker(2)
        _,notified=self.make_worker(3)
        sends=[self.store.queue_send(a["id"],"follow-up") for a in (live,retired)]
        report=self.store.add_report("worker-3","report-turn","report","ready","ready")
        t=self.store.create_task("other","other")
        new=self.store.create_assignment(t["id"],"worker",prompt="new")
        for effect in sends:
            self.assertEqual(self.store.claim_effect("old")["id"],effect["id"])
        notification=self.store.claim_effect("old")
        self.assertEqual(notification["payload"]["report_id"],report["id"])
        newer=self.store.claim_effect("new")
        self.assertEqual(newer["assignment_id"],new["id"])
        self.store.transition_assignment(retired["id"],"ended")
        self.assertEqual(self.store.recover_effects("new"),3)
        self.assertEqual([self.store.get_effect(e["id"])["state"] for e in (*sends,notification)],["unknown"]*3)
        for a,status in ((live,"unknown"),(retired,"ended"),(notified,"dispatched"),(new,"pending")):
            self.assertEqual(self.store.get_assignment(a["id"])["status"],status)
        self.assertEqual(self.store.get_effect(newer["id"])["state"],"dispatching")
        self.assertEqual(self.store.recover_effects("new"),0)

    def test_implicit_revision_cannot_overwrite_memory(self):
        import threading
        from superagent import Superagent
        app=Superagent(str(self.path),None); app.store=self.store
        app.host={"host_id":"host"}; app.router_agent="router"; app.worker_agents=set()
        self.store.bind_router("router-session"); app.ready.set()
        def put(i):
            params={"name":"superagent_memory","call_id":str(i),
                    "context":{"host_id":"host","agent_id":"router","session_id":"router-session","turn_id":str(i)},
                    "arguments":{"action":"put","scope":"甲","key":"新规则","value":str(i)}}
            try: return app.invoke(params,threading.Event())["revision"]
            except ValueError as exc: return str(exc)
        with patch.object(app,"source",return_value={"position":1}), ThreadPoolExecutor(max_workers=2) as ex:
            values=list(ex.map(put,range(2)))
        self.assertCountEqual(values,[1,"memory revision conflict"])
        self.assertEqual(self.store.get_memory("甲","新规则")["revision"],1)

    def test_ledger_keyset_equal_time_scope_and_append(self):
        from unittest.mock import patch
        with patch("store._now",return_value=1000):
            items=[self.store.create_task("共同%", str(i),scope="甲")["id"] for i in range(9)]
            self.store.create_task("共同%","other",scope="乙")
            first=self.store.search_page("task",query="%",scope="甲",since=1000,until=1001,order="asc",limit=3)
            self.store.create_task("共同%","after page one",scope="甲")
        options=dict(query="%",scope="甲",since=1000,until=1001,order="asc",limit=3)
        for changes in ({"scope":"乙"},{"query":"共同"},{"order":"desc"},{"until":1002}):
            with self.assertRaises(ValueError): self.store.search_page("task",**(options|changes),cursor=first["next_cursor"])
        found=[r["id"] for r in first["items"]]; cursor=first["next_cursor"]
        while cursor:
            page=self.store.search_page("task",**options,cursor=cursor)
            found.extend(x["id"] for x in page["items"]); cursor=page["next_cursor"]
        self.assertEqual(found,items)
        self.assertFalse(self.store.search_page("task",scope="甲",since=1001)["items"])

    def test_ledger_memory_does_not_replay_old_revision(self):
        for i in range(4): self.store.put_memory("甲",str(i),"旧规则",{"position":i})
        self.store.put_memory("乙","0","不同",{"position":9})
        page=self.store.search_page("memory",scope="甲",query="规则",limit=1)
        other=Store(self.path)
        try:
            other.forget_memory("甲","0",1); other.put_memory("甲","1","新规则",{"position":10},1)
        finally: other.close()
        with self.assertRaisesRegex(ValueError,"memory changed"):
            self.store.search_page("memory",scope="甲",query="规则",limit=1,cursor=page["next_cursor"])
        values={r["key"]:r["value"] for r in self.store.search_page("memory",scope="甲",query="规则")["items"]}
        self.assertEqual(values,{"1":"新规则","2":"旧规则","3":"旧规则"})

    def test_ledger_reports_are_bound_to_task_and_current_assignment(self):
        ta=self.store.create_task("同名","A",scope="甲")["id"]
        tb=self.store.create_task("同名","B",scope="乙")["id"]
        def assigned(task,sid):
            a=self.store.create_assignment(task,"w",prompt="p")
            self.store.bind_assignment(a["id"],sid)
            return a["id"]
        old=assigned(ta,"old"); assigned(tb,"unrelated")
        self.store.transition_assignment(old,"ended"); assigned(ta,"new")
        for sid in ("old","new","unrelated"):
            self.store.add_report(sid,"T","C","progress","同名",{"ref":"来源链接"})
        args=dict(task_id=ta,scope="甲",query="来源链接",report_kind="progress")
        all_rows=self.store.search_page("report",**args)["items"]
        self.assertEqual({(r["session_id"],r["current"]) for r in all_rows},{("old",False),("new",True)})
        just=self.store.search_page("report",**args,current_only=True)["items"]
        self.assertEqual([r["session_id"] for r in just],["new"])
        self.assertFalse(self.store.search_page("report",**(args|{"scope":"乙"}))["items"])
        with self.assertRaises(ValueError): self.store.search_page("report",query="来源链接")
        with self.assertRaises(ValueError): self.store.search_page("memory",task_id=ta)

if __name__=="__main__":
    unittest.main()
