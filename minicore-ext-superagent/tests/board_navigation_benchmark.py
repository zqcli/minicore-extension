"""Read-only viewport benchmark; 50K scopes + 50K tasks in a single busy scope.

Run: python tests/board_navigation_benchmark.py
Uses real SQLite, no model calls. Times include SQL + Python projection, not terminal I/O.
"""
import json
import random
import sqlite3
import statistics
import sys
import tempfile
import time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from board import Projects, View, STATES
from store import Store

N=50_000

def setup(db):
    Store(db).close()
    with sqlite3.connect(db) as c:
        sql="INSERT INTO tasks(id,title,goal,acceptance,scope,status,created_at,updated_at) VALUES(?,?,?,'[]',?,?,?,?)"
        c.executemany(sql,((f"project-{i}",f"Scope card {i}","Repeated title 中文",f"Project-{i:05d}",STATES[i%5][0],i,i) for i in range(N)))
        c.executemany(sql,((f"mega-{i}",f"Large task {i}","Shared goal 部门验收","Mega",STATES[i%5][0],i,i) for i in range(N)))
        c.execute(sql,("literal","Same title %_","goal","All projects","todo",1,N+1))
        c.execute(sql,("cn","Same title","验收 matched","中文项目-目标","in_progress",1,N+2))
    return N+3

def measure(results,key,operation):
    before=time.perf_counter()
    out=operation()
    results.setdefault(key,[]).append((time.perf_counter()-before)*1000)
    return out

def stats(values):
    ordered=sorted(values)
    return {"n":len(values),"p50_ms":round(statistics.median(values),3),
            "p95_ms":round(ordered[min(len(values)-1,int(.95*len(values)))],3),"max_ms":round(max(values),3)}

def main():
    with tempfile.TemporaryDirectory(prefix="sa-nav-scale-") as td:
        path=Path(td)/"scale.sqlite3"
        projects=setup(path)
        db=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)
        hashes=path.read_bytes()
        timings={}
        sql_count=[0]
        db.set_trace_callback(lambda _:sql_count.__setitem__(0,sql_count[0]+1))
        picker=measure(timings,"projects_open",lambda:Projects(db,"Project-49999"))
        assert picker.total==projects and picker.selected(20)=="Project-49999"
        # Same viewport arrows; no full-table SQL in each move, just data_version.
        count=sql_count[0]
        for i in range(500):
            picker.y=50000-(i%10)
            measure(timings,"project_cached_navigation",lambda:(picker.sync(),picker.page(20)))
        assert sql_count[0]-count <= 505,sql_count[0]-count
        rng=random.Random(904)
        for _ in range(100):
            target=rng.randrange(N)
            picker.y=target+3 # account for literal All project and Mega, plus sentinel
            rows,start=measure(timings,"project_random_page",lambda:(picker.sync(),picker.page(20))[1])
            assert len(rows)<=20
            assert picker.name==f"Project-{target:05d}", (target,picker.name)
        for query in ("中文项目","%_","project-49999","ALL PROJECTS","project-000","no such scope"):
            picker.query=query
            measure(timings,"project_search",picker.reload)
            measure(timings,"project_search_page",lambda:picker.page(12))
        view=measure(timings,"board_open_100k",lambda:View(db,None))
        assert view.total==2*N+2
        measure(timings,"project_enter_50k",lambda:view.set_scope("Mega"))
        assert view.total==N and len(view.page(12)[0])==5
        assert all(v==10_000 for v in view.counts.values())
        # deep pages across 10k tasks/column, exact selected ID and ordering.
        for _ in range(100):
            col=rng.randrange(5);target=rng.randrange(10_000)
            view.col=col;view.y=target
            rows,j=measure(timings,"task_random_page",lambda:(view.sync(),view.page(14,True))[1])
            expected=f"mega-{N-5+col-5*target}"
            assert rows[col][j][0]==expected,(rows[col][j][0],expected)
            assert all(len(r)<=14 for r in rows)
        view.col=1
        view.y=500
        view.page(14)
        count=sql_count[0]
        for i in range(500):
            view.y=504+(i%5)
            measure(timings,"task_cached_navigation",lambda:(view.sync(),view.page(14)))
        assert sql_count[0]-count<=505,sql_count[0]-count
        # Repeated project transition restores exact selected task, not a row number.
        expected=view.ids[view.col]
        for i in range(20):
            view.set_scope(f"Project-{i:05d}");view.page(12,False)
            assert view.total==1
            measure(timings,"project_return",lambda:view.set_scope("Mega"))
            view.page(12)
            assert view.ids[view.col]==expected
        for query in ("部门验收","large task 49999","%_","no such task","mega-49999","Mega"):
            measure(timings,"scoped_task_search",lambda:view.filter_tasks(query))
            view.page(12,False)
        view.set_scope(None)
        for q,want in (("%_",1),("中文项目",1),("no such task",0),("scope card 49999",1),("ALL PROJECTS",1)):
            measure(timings,"all_task_search",lambda:view.filter_tasks(q))
            assert view.total==want,(q,view.total,want)
        db.close()
        assert path.read_bytes()==hashes
        print(json.dumps({"projects":projects,"tasks":2*N+2,"sqlite":sqlite3.sqlite_version,"timings":{k:stats(v) for k,v in timings.items()},
                          "sql_statements":sql_count[0],"db_bytes_unchanged":True},indent=2))
if __name__=="__main__":main()
