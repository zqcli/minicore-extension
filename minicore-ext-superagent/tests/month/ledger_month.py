#!/usr/bin/env python3
"""30-day structured recall: real extension process/SQLite; synthetic Host/model decisions.
No Host or plugin production edits. This does NOT measure semantic or real model accuracy."""
import datetime as dt
import json
import random
import sqlite3
import sys
import tempfile
import time
from pathlib import Path
from collections import defaultdict

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "acceptance"))
from rpc_load import Client, Host, WA, ROUTER, until
from load import pct

TOPICS = ["车辆保养", "工业IT", "招聘", "数学", "旅行", "网购", "账单", "资料阅读",
          "设备选型", "健康咨询", "软件开发", "英语学习"]
SEED = 1842026


def run(db):
    rng = random.Random(SEED)
    h = Host()
    h.human("bootstrap", text="绑定此 Router 专用会话。")
    c = Client(db, h)
    start = time.perf_counter()
    times = defaultdict(list)
    tasks, memories, assigned = {}, {}, {}
    report_ids = []
    scope_values = {}
    restarts = 0
    input_count = 0
    report_n = 0
    first_source = None
    longtask = longassign = longsid = None
    replace_task = old_assn = old_sid = replacement = None
    no_task_turns = 0
    late_reports = 0
    old_forgotten_key = "配电白名单-D01-1"
    bounds = {}

    def call(name, **kw):
        t = time.perf_counter_ns()
        v = c.call(name, **kw)
        times[f"{name}.{kw.get('action', kw.get('kind','report'))}"].append((time.perf_counter_ns()-t)/1e6)
        return v

    def bind_task(task, prompt):
        a = call("assign", action="create",task_id=task["id"], worker_profile=WA, prompt=prompt)
        original = a["id"]
        assn = until(lambda: (row if (row:=call("assign",action="get",assignment_id=original))["status"]=="dispatched" else None))
        assigned[task["id"]] = assn
        return assn

    def actual_input(day, j, text):
        nonlocal input_count
        date = str(dt.date(2026, 1, 1)+dt.timedelta(days=day-1))
        h.human(f"day{day:02}-instruction{j:02}", text=text, day=date)
        input_count += 1
        # Original logical input stays in synthetic transcript; current messages receive actual Host-like position IDs.
        return h.history[-1]["position"]

    def query(label, f, test):
        t = time.perf_counter_ns()
        v = f()
        elapsed = (time.perf_counter_ns()-t)/1e6
        ok = test(v)
        bounds[label] = {"matched": bool(ok), "count": len(v) if isinstance(v,list) else None,
                         "elapsed_ms":round(elapsed,3)}
        return v

    try:
        for day in range(1,31):
            chosen = list(range(75))
            # Keep dependencies ordered; randomize unrelated topic labels rather than the day schedule.
            for j in chosen:
                topic=rng.choice(TOPICS)
                if j<40 or j==74:
                    actual_input(day,j,f"第{day}天普通问答#{j}：{topic}的细节是什么？这不是交付任务。")
                    h.history.append(dict(kind="assistant",position=len(h.history),turn_id=h.turn,
                                          text=f"一次问答结果 {day:02}-{j:02}-{rng.randrange(100000):05}，仅在当前会话。"))
                    no_task_turns += 1
                elif j<50:
                    if day==1 and j==40:
                        title="长期服务器监控"
                    else:
                        title="工位检查"
                    pos=actual_input(day,j,f"为项目 P{j%4} 新建一个独立事项：{title}，第{day:02}日第{j:02}条；不要与其他工厂混合。")
                    task=call("task",action="create",title=title,goal=f"工位检查：第{day:02}日 第{j:02}条；{topic}，独立项目P{j%4}",
                              scope=f"P{j%4}",acceptance=[f"验证 evidence-{day:02}-{j:02}"],source_position=pos)
                    tasks[(day,j)]=task
                    if day==1 and j==40:
                        longtask=task
                        first_source=task["source"]
                        a=bind_task(task,"持续监控，记录进展，不自动标记完成")
                        longassign,longsid=a["id"],a["session_id"]
                    if day==1 and j==41:
                        replace_task=task
                        a=bind_task(task,"执行独立的第一批工作")
                        old_assn,old_sid=a["id"],a["session_id"]
                    if j==49:
                        bind_task(task,f"单独完成工作 {day:02}，允许延迟汇报")
                elif j<55:
                    if j==54:
                        scope="P0"
                        key="摘要语言"
                        value="中文" if day%2 else "英文"
                        current=scope_values.get((scope,key),0)
                    else:
                        scope="global"
                        key=f"配电白名单-D{day:02}-{j-50}"
                        value=f"授权标识-{day:02}-{j-50}-{rng.randrange(100000):05}"
                        current=0
                    actual_input(day,j,f"请长期记住 {scope} 规则：{key} = {value}。")
                    r=call("memory",action="put",scope=scope,key=key,value=value,expected_revision=current)
                    scope_values[(scope,key)]=r["revision"]
                    memories[(scope,key)]=value
                elif j<60:
                    actual_input(day,j,f"监控仍然继续，普通进展不需要打断对话，第{day:02}-{j:02}次。")
                    r=call("report",sid=longsid,turn=f"worker-{day:02}-{j:02}",call="progress",
                           kind="progress",summary=f"长期监控结果 evidence-progress-{day:02}-{j:02}",
                           evidence=[f"fixture-{day:02}-{j:02}"])
                    assert r["current"]
                    report_n += 1
                    report_ids.append(r["id"])
                elif j==60 and day==15:
                    actual_input(day,j,"把第一批工位检查的 Worker 逻辑退休，换一个独立 Worker，旧结果不要影响当前。")
                    call("assign",action="retire",assignment_id=old_assn)
                    replacement=bind_task(replace_task,"接手续作，保留独立历史")
                elif j==61 and day==15:
                    actual_input(day,j,"请忘掉第1天的配电白名单-D01-1，不再作为长期规则。")
                    note=call("memory",action="get",scope="global",key=old_forgotten_key)
                    call("memory",action="forget",scope="global",key=old_forgotten_key,expected_revision=note["revision"])
                    memories.pop(("global",old_forgotten_key))
                elif j==62 and day==1:
                    actual_input(day,j,"P2 项目的摘要语言固定为法文，与其他项目不同。")
                    call("memory",action="put",scope="P2",key="摘要语言",value="法文",expected_revision=0)
                    memories[("P2","摘要语言")]="法文"
                elif j==63 and day==30:
                    actual_input(day,j,"现在查看第一批工位检查，迟到的旧报告不应干扰接手的任务。")
                    r=call("report",sid=old_sid,turn="late-old",call="report",kind="blocked",summary="旧执行者报告：不得覆盖新执行。")
                    assert not r["current"]
                    after=call("task",action="get",task_id=replace_task["id"])
                    assert after["blocked_reason"] is None and after["id"]==replace_task["id"]
                    late_reports += 1
                elif j in (64,65,66) and day==30:
                    # Out-of-order results from 3 unrelated Task roots.
                    d={64:20,65:1,66:10}[j]
                    task=tasks[(d,49)]
                    actual_input(day,j,f"继续聊{topic}，后台旧事项完成可以稍后告诉我。")
                    a=assigned[task["id"]]
                    r=call("report",sid=a["session_id"],turn=f"late-{d:02}",call="ready",kind="ready",
                           summary=f"第{d:02}日独立事项已做完",evidence=[f"evidence-{d:02}-49"])
                    assert r["assignment_id"]==a["id"] and r["current"]
                    assert call("task",action="get",task_id=task["id"])["status"]=="review"
                    until(lambda:any(r["id"] in x[1] and x[0]==ROUTER and x[3]==task["source"]["message_id"] for x in h.messages))
                    late_reports += 1
                elif j==67 and day==30:
                    actual_input(day,j,"我已验收第1天最后一个工位检查，其他待验收维持原状态。")
                    call("task",action="update",task_id=tasks[(1,49)]["id"],changes={"status":"done"})
                elif j in (68,69,70):
                    d=max(1,day-2)
                    actual_input(day,j,f"补充第{d:02}日的最后一项任务：验收时核对这次条件#{day:02}-{j:02}。")
                    a=assigned[tasks[(d,49)]["id"]]
                    # day30 task day28 unaffected by user acceptance of oldest.
                    call("assign",action="send",assignment_id=a["id"],prompt=f"追加验收条件 #{day:02}-{j:02}")
                elif j==71:
                    actual_input(day,j,"核对当前所有任务总数，而不是穷举所有卡。")
                    assert call("task",action="summary")["total"]==day*10
                elif j==72:
                    actual_input(day,j,"P0 当前摘要语言是什么？")
                    assert call("memory",action="get",scope="P0",key="摘要语言")["value"]==memories[("P0","摘要语言")]
                    assert call("memory",action="get",scope="P2",key="摘要语言")["value"]=="法文"
                else:
                    actual_input(day,j,"第1天开始的长期服务器监控任务目前状态如何？")
                    assert call("task",action="get",task_id=longtask["id"])["id"]==longtask["id"]
                # End each user instruction with some uninterpreted output to imitate mixed history.
                if j>=40 and j!=74:
                    h.history.append(dict(kind="assistant",position=len(h.history),turn_id=h.turn,
                                          text=f"独立指令执行回执 {day:02}-{j:02}，不包含其他事项。"))
            # Drain scheduled calls before simulated periodic process restart; no model-generated history rewriting.
            def drained():
                con=sqlite3.connect(db)
                try:
                    return con.execute("select count(*) from effects where state in ('pending','dispatching')").fetchone()[0]==0
                finally:
                    con.close()
            assert until(drained)
            if day%5==0:
                c.w.stop()
                c=Client(db,h)
                restarts+=1
                assert call("task",action="summary")["total"]==day*10

        # Day 30 query suite: distinguish locating a record from reading it when ID is already known.
        target=tasks[(1,42)]["id"]
        note_key="配电白名单-D01-0"
        query("day1_task_id",lambda:call("task",action="get",task_id=target),lambda v:v["id"]==target)
        query("day1_task_literal_date",lambda:call("task",action="search",query="第01日 第42条"),lambda v:any(x["id"]==target for x in v))
        query("day1_task_generic_default30",lambda:call("task",action="search",query="工位检查"),lambda v:any(x["id"]==target for x in v))
        query("day1_task_generic_max100",lambda:call("task",action="search",query="工位检查",limit=100),lambda v:any(x["id"]==target for x in v))
        query("day1_task_generic_scoped_max100",lambda:call("task",action="search",query="工位检查",scope="P2",limit=100),lambda v:any(x["id"]==target for x in v))
        query("day1_task_synonym",lambda:call("task",action="search",query="生产工作台巡查"),lambda v:any(x["id"]==target for x in v))
        query("day1_memory_known_key",lambda:call("memory",action="get",scope="global",key=note_key),lambda v:v["value"]==memories[("global",note_key)])
        query("day1_memory_specific_literal",lambda:call("memory",action="search",query=note_key,scope="global"),lambda v:any(x["key"]==note_key for x in v))
        query("day1_memory_generic_default20",lambda:call("memory",action="search",query="配电白名单",scope="global"),lambda v:any(x["key"]==note_key for x in v))
        query("day1_memory_generic_max100",lambda:call("memory",action="search",query="配电白名单",scope="global",limit=100),lambda v:any(x["key"]==note_key for x in v))
        query("day1_memory_two_character",lambda:call("memory",action="search",query="白名",scope="global"),lambda v:any(x["key"]==note_key for x in v))
        query("day1_memory_synonym",lambda:call("memory",action="search",query="供电准入清单",scope="global"),lambda v:any(x["key"]==note_key for x in v))
        query("day1_report_by_id",lambda:call("task",action="report",report_id=report_ids[0]),lambda v:v["id"]==report_ids[0])
        query("day1_report_default20",lambda:call("task",action="reports",task_id=longtask["id"]),lambda v:any(x["id"]==report_ids[0] for x in v))
        query("day1_report_max100",lambda:call("task",action="reports",task_id=longtask["id"],limit=100),lambda v:any(x["id"]==report_ids[0] for x in v))
        query("forgotten_note_excluded",lambda:call("memory",action="search",query=old_forgotten_key,scope="global"),lambda v:not v)
        query("current_scope_revision",lambda:call("memory",action="get",scope="P0",key="摘要语言"),lambda v:v["revision"]==30 and v["value"]=="英文")
        query("other_scope_revision_unchanged",lambda:call("memory",action="get",scope="P2",key="摘要语言"),lambda v:v["revision"]==1 and v["value"]=="法文")
        assert call("task",action="get",task_id=longtask["id"])["source"]==first_source
        assert call("task",action="summary")["total"]==300
        assert call("memory",action="get",scope="global",key=old_forgotten_key)["active"]==0
        assert not h.diagnostics
        con=sqlite3.connect(db)
        counts={x:con.execute("select count(*) from "+x).fetchone()[0] for x in ("tasks","assignments","reports","memory","effects")}
        check=con.execute("pragma integrity_check").fetchone()[0]
        assert check=="ok" and not con.execute("pragma foreign_key_check").fetchall()
        con.close()
        return {"scope":"real extension JSON-RPC process + real SQLite; synthetic Host and oracle routing; not semantic or true Host history recall",
                "seed":SEED,"days":30,"instructions_per_day":75,"instructions":input_count,"unrelated_no_task":no_task_turns,
                "logical_process_reopens":restarts,"synthetic_history_records":len(h.history),
                "counts":counts,"progress_reports_long_task":report_n,"delayed_or_stale_reports":late_reports,
                "retained_current_scope_revision":30,"actual_task_count":300,"checks":bounds,
                "known_read_vs_discovery_explanation":"Exact known ID/key succeeds; bounded literal retrieval can omit oldest record or fail synonyms. No claim about a model locating correct key.",
                "integrity":check,"elapsed_seconds":round(time.perf_counter()-start,3),
                "latency_ms":{k:{"n":len(v),"p50":pct(v,.5),"p95":pct(v,.95)} for k,v in sorted(times.items())},
                "rpc_calls":dict(h.calls)}
    finally:
        if c.w.p.poll() is None:c.w.stop()


if __name__=="__main__":
    with tempfile.TemporaryDirectory(prefix="mcore-month-ledger-") as d:
        print(json.dumps(run(Path(d)/"month.sqlite3"), ensure_ascii=False,indent=2))
