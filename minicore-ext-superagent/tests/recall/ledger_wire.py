"""Read the paginated business ledgers through a real installed-shape extension subprocess (scripted Host)."""
import json
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from regress import rpc_load

def run(path):
    h=rpc_load.Host(); h.human("input","user","设立独立项目，允许分派并记录各自规则。")
    c=rpc_load.Client(path,h); task=lambda **kw:c.call("task",**kw)
    try:
        ids=[task(action="create",title="值守",goal=f"项目跟踪 {n}",scope="甲")["id"] for n in range(117)]
        other=task(action="create",title="值守",goal="不相干事项",scope="乙")
        anchor=(datetime.fromtimestamp(other["created_at"]/1000,tz=timezone.utc)-timedelta(days=1)).date().isoformat()
        args=dict(action="search_page",query="值守",scope="甲",order="asc",since=anchor,limit=31)
        p=task(**args); pages=1
        task(expected="failed",**(args|{"scope":"乙"}),cursor=p["next_cursor"])
        observed=[r["id"] for r in p["items"]]
        while p["next_cursor"]:
            p=task(**args,cursor=p["next_cursor"]);observed.extend(r["id"] for r in p["items"]);pages+=1
        assert observed==ids and other["id"] not in observed
        mem=lambda **kw:c.call("memory",**kw)
        for scope,key,val in [("甲","颜色","红"),("甲","单位","米"),("甲","级别","零"),("乙","颜色","蓝")]:
            mem(action="put",scope=scope,key=key,value=val)
        p=mem(action="search_page",scope="甲",limit=1)
        mem(action="forget",scope="甲",key="颜色",expected_revision=1)
        mem(action="search_page",scope="甲",limit=1,cursor=p["next_cursor"],expected="failed")
        assert {x["key"] for x in mem(action="search_page",scope="甲")["items"]}=={"单位","级别"}
        for taskid,worker_sid in [(ids[0],"first"),(other["id"],"other")]:
            a=c.call("assign",action="create",task_id=taskid,worker_profile=rpc_load.WA,prompt=worker_sid)
            aid=a["id"]
            bound=rpc_load.until(lambda: (row if (row:=c.call("assign",action="get",assignment_id=aid))["status"]=="dispatched" else None))
            sid=bound["session_id"];c.call("report",sid=sid,kind="progress",summary="同名",evidence=["sample-ref"])
            if taskid==ids[0]: original=aid; old_sid=sid
        mem(action="search_page",sid=old_sid,scope="乙",expected="failed")
        assert len(mem(action="search_page",sid=old_sid,scope="甲")["items"])==2
        c.call("assign",action="retire",assignment_id=original)
        r=c.call("report",sid=old_sid,kind="failed",summary="迟到",evidence=["sample-ref"])
        assert not r["current"]
        allr=task(action="reports_page",scope="甲",task_id=ids[0],query="sample-ref")["items"]
        assert len(allr)==2 and all(x["assignment_id"]==original and not x["current"] for x in allr)
        assert not task(action="reports_page",task_id=ids[0],query="sample-ref",current_only=True)["items"]
        assert not task(action="reports_page",scope="乙",task_id=ids[0],query="sample-ref")["items"]
        task(action="reports_page",expected="failed")
        return {"mode":"real extension stdio process, scripted Host and tool decisions", "pages":pages,"distinct_scoped_tasks":len(observed),
          "cross_scope_cursor_rejected":True,"forgotten_value_omitted":True,"mutated_memory_cursor_rejected":True,
          "worker_foreign_scope_denied":True,"worker_own_scope_confirmed":True,
          "retired_report_noncurrent":True,"missing_task_rejected":True,"cross_scope_report_rows":0}
    finally: c.w.stop()
if __name__=="__main__":
    with tempfile.TemporaryDirectory() as d:print(json.dumps(run(Path(d)/"sa.db"),indent=2))
