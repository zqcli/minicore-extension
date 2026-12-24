"""Structured ledger replay. Synthetic dates; real Store/SQLite; no model or Host."""
import json
import sqlite3
import statistics
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from store import Store

BASE=int(datetime(2026,1,1,tzinfo=timezone.utc).timestamp()*1000)
DAY=86_400_000

def run(path):
    db=Store(path); rng=time.monotonic(); checks={}; created={}; note_targets={}; reps={}
    def bind(t,sid):
        a=db.create_assignment(t,"worker",prompt="记录本项目验证进度")
        db.bind_assignment(a["id"],sid); return a["id"]
    with patch("store._now",return_value=BASE-1):
        ta=db.create_task("入围项目","A",scope="甲")["id"]; tb=db.create_task("入围项目","B",scope="乙")["id"]
        a=bind(ta,"old"); bind(tb,"other")
    for day in range(180):
        ts=BASE+day*DAY
        with patch("store._now",return_value=ts):
            for j in range(42):
                scope=("甲","乙","丙")[j%3]
                t=db.create_task("设备校核",f"工作台 {day:03}/{j:02} 验收",scope=scope,source={"position":day*75+j,"received_at":ts})
                created[day,j]=t["id"]
            for j in range(12):
                sc="甲" if j%2 else "乙"
                k=f"配电 {day:03}-{j:02}"; val=f"门槛-{j:02}/{day:03}"
                db.put_memory(sc,k,val,{"position":day*75+42+j}); note_targets[day,j]=(sc,k,val)
            for j in range(15):
                sid=("old" if day<60 else "new") if j%2 else "other"
                r=db.add_report(sid,f"D{day:03}-R{j:02}","report","progress","现场记录",{"ref":f"电压记录-{day:03}-{j:02}"})
                reps[day,j]=r["id"]
            db.put_memory("甲","打印格式","黑白" if day%2 else "彩色",{"d":day},day)
            db.put_memory("乙","打印格式","等宽",{"d":day},day)
            target=created[day,2]; db.update_task(target,{"acceptance":["复核接线，验收"]})
            for col in ("甲","乙","丙"): assert db.summarize_tasks(col)["total"]>=14
            if day==59:
                db.transition_assignment(a,"ended"); bind(ta,"new")
                sc,k,_=note_targets[1,1]; db.forget_memory(sc,k,1)
        if (day+1)%30==0:
            db.close(); db=Store(path)
        if day+1 not in (90,180): continue
        d=day+1; checks[d]={}
        def page_all(kind,**kw):
            cursor=None; seen=[]; timing=[]; pages=0
            while True:
                before=time.perf_counter_ns()
                p=db.search_page(kind,**kw,limit=37,cursor=cursor)
                timing.append((time.perf_counter_ns()-before)/1e6)
                seen += p["items"]; pages+=1; cursor=p["next_cursor"]
                if not cursor:break
            keys=[r.get("id",r.get("key")) for r in seen]; assert len(keys)==len(set(keys))
            return keys,pages,round(statistics.quantiles(timing,n=100,method="inclusive")[94],3)
        ids,p,p95=page_all("task",query="设备",scope="甲")
        assert set(ids)=={v for (i,j),v in created.items() if j%3==0}
        assert created[0,0] in ids[-37:]
        first=db.search_page("task",query="设备",scope="甲",since=BASE,until=BASE+DAY,order="asc")
        assert [r["id"] for r in first["items"]]==[created[0,j] for j in range(0,42,3)]
        keys,mp,mt=page_all("memory",scope="甲",query="配电")
        assert note_targets[0,1][1] in keys and note_targets[1,1][1] not in keys
        assert [r["value"] for r in db.search_page("memory",scope="甲",query="打印格式")["items"]]==["黑白"]
        assert [r["value"] for r in db.search_page("memory",scope="乙",query="打印格式")["items"]]==["等宽"]
        assert not db.search_page("memory",query="彩色",scope="甲")["items"]
        assert db.get_memory("甲","打印格式")["revision"]==d
        result_ids,rp,rt=page_all("report",task_id=ta,scope="甲",query="电压",report_kind="progress")
        assert set(result_ids)=={v for (i,j),v in reps.items() if j%2}
        assert not db.search_page("report",task_id=ta,scope="乙")["items"]
        assert [r["id"] for r in db.search_page("report",task_id=ta,query="电压记录-000-01")["items"]]==[reps[0,1]]
        late=db.add_report("old","late-"+str(d),"report","failed","已退休 worker 的过期报告")
        assert not late["current"] and not db.search_page("report",task_id=ta,query="过期报告",current_only=True)["items"]
        historic=db.search_page("report",task_id=ta,query="过期报告")["items"]
        assert historic and not any(r["current"] for r in historic)
        assert db.get_task(ta)["blocked_reason"] is None
        checks[d]={"simulated_daily_operations":75,"routine_ledger_operations":75*d,"tasks_in_scope":len(ids),"task_pages":p,
            "scoped_memory_matches":len(keys),"memory_pages":mp,"task_report_matches":len(result_ids),"report_pages":rp,
            "task_page_p95_ms":p95,"memory_page_p95_ms":mt,"report_page_p95_ms":rt,
            "day1_date_query":{"hits":len(first["items"]),"first_id_matches":True},"current_memory_revision":d,
            "wrong_scope_or_stale_active":0,"reopens":d//30}
    counts={table:db.db.execute("SELECT COUNT(*) FROM "+table).fetchone()[0] for table in ("tasks","reports","memory","assignments")}
    integrity=db.db.execute("PRAGMA integrity_check").fetchone()[0]; assert integrity=="ok"
    db.close()
    return {"engine":"real SQLite Store, simulated dates/data, no Host no LLM","sqlite":sqlite3.sqlite_version,
       "seconds":round(time.monotonic()-rng,3),"db_bytes":path.stat().st_size,"counts":counts,"integrity":integrity,"checkpoints":checks}

if __name__=="__main__":
    with tempfile.TemporaryDirectory() as folder:
        print(json.dumps(run(Path(folder)/"ledger.db"),ensure_ascii=False,indent=2))
