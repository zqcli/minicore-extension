"""Offline representative business rows, followed by real Host/Extension projections.

Measures Work's actual page/attention/lookup costs and bounded result sizes. Does not
simulate 30,000 real delegates or claim that model throughput scales to this size.
"""
import argparse, json, sqlite3, sys, tempfile, time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fixtures"))
from native_host import call,native,prepare,wait_for

def populate(db):
 c=sqlite3.connect(db)
 with c:
    c.execute("PRAGMA foreign_keys=ON")
    c.executemany("INSERT INTO projects(id,name,scope,updated_at) VALUES(?,?,?,?)",
       [(f"p{i}",f"Project {i}","work" if i%2 else "home",i) for i in range(200)])
    c.execute("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
            VALUES('original','main','user','user','Synthetic fixture root','owner','main_chat',0,'handled')""")
    c.executemany("""INSERT INTO tasks(id,project_id,scope,title,goal,acceptance,constraints,kind,status,revision,origin_event_id,created_at,updated_at)
      VALUES(?,?,?,?,?,'delivery evidence','bounded experiment','one_shot',?,1,'original',?,?)""",
      ((f"t{i}",f"p{i%200}","work" if i%2 else "home",f"Fixture {i:06}",f"Track batch {i%13:02}",
        "active" if i<100 else "done",i,i) for i in range(30000)))
    c.executemany("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,task_id,state)
      VALUES(?,'main','internal','trigger_check','','owner','schedule',?,?,'handled')""",
      ((f"tick{i}",i,f"t{i%100}") for i in range(365000)))
    assert list(c.execute("PRAGMA foreign_key_check"))==[]
 c.close()

def run(args):
 with tempfile.TemporaryDirectory(prefix="sa-vol-") as t:
    base=Path(t);db=prepare(args.host,args.extension,args.stock,base)
    with native(args.host,base):wait_for(lambda:call(db,"status",{}))
    populate(db)
    with native(args.host,base):
        wait_for(lambda:call(db,"status",{})); samples=[]
        def read(i):
            p=dict(mode="tasks",project_id=f"p{i%200}",limit=10)
            start=time.perf_counter();r=call(db,"work_page",p);ms=(time.perf_counter()-start)*1000
            assert len(r["rows"])==10 and all(x["project_id"]==p["project_id"] for x in r["rows"])
            assert r.get("total",r.get("count"))==150,r.keys()
            return ms
        with ThreadPoolExecutor(max_workers=8) as workers:samples=list(workers.map(read,range(100)))
        state=call(db,"status",{});assert state["queue"]["p1"]==state["queue"]["p2"]==0
        page=call(db,"chat_page",{"limit":100});assert len(page["rows"])==1
        p=call(db,"work_page",{"mode":"tasks","view":"open","limit":10})
        return dict(projects=200,tasks=30000,no_change_background_events=365000,independent_queries=100,
               consumer_concurrency=8,public_messages=len(page["rows"]),open_count=p.get("total",p.get("count")),
               work_project_page_ms_p50=round(sorted(samples)[49],2),work_project_page_ms_p95=round(sorted(samples)[94],2),
               work_project_page_ms_max=round(max(samples),2))
if __name__=="__main__":
 p=argparse.ArgumentParser(description=__doc__)
 for k in ("host","stock","extension"):p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
 print(json.dumps(run(p.parse_args()),indent=2))
