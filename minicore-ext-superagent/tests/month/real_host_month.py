#!/usr/bin/env python3
"""One-month load and actual find_history benchmark with synthetic model replies.
The day labels are logical: no modification of Host timestamps or stored history.
Example: python3 tests/month/real_host_month.py --host /path/minicore-host --data-dir /tmp/new-month
"""
import argparse
import collections
import contextlib
import hashlib
import json
import math
import pathlib
import re
import statistics
import sys
import time

TESTS=pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0,str(TESTS))
from integration_host import Host,Model,config,uid
from corpus import generate,queries,SEED

def compact_read(h,sid):
    return h.rpc("session.state",target={"session_id":sid})["data"]

def until(check,desc,seconds=45):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        if (r:=check()):
            return r
        time.sleep(.002)
    raise AssertionError("timeout: "+desc)

def quantiles(x):
    x=sorted(x)
    if not x:return {}
    return dict(n=len(x),p50_ms=round(statistics.median(x),3),p95_ms=round(x[math.ceil(len(x)*.95)-1],3),max_ms=round(x[-1],3))

def parse_tool(msg):
    raw=msg["content"]
    return json.loads(raw),len(raw.encode())

class MonthModel(Model):
    def __init__(self,entries):
        super().__init__()
        self.entries={e["question"]:e for e in entries}
        self.current=None
        self.last_request=None
        self.done=set()
        self.tool_start={}
        self.tool_results={}
        self.model_bytes=[]
        self.compact_count=0
        self.request_count=0
        self.current_find=None
        self.page_timings=[]
        self.special={}
        self.user_seen=set()

    def answer(self,body):
        self.request_count+=1
        msgs=body["messages"]
        tools=body.get("tools")
        if not tools:
            self.compact_count+=1
            # Scripted low-information summary deliberately loses detailed history.
            # Test raw recall independently rather than hiding target facts in summary.
            return [({"content":"合成检查点："+str(self.compact_count)+"。过去是很多不同主题的普通聊天和独立任务；具体事实需通过历史和业务工具查找。"},"stop")]
        k=max((i for i,m in enumerate(msgs) if m["role"]=="user"),default=-1)
        assert k>=0
        user=msgs[k]["content"]
        last=msgs[-1]
        def final(s,token):
            self.done.add(token)
            return [({"content":s},"stop")]
        def call(name,args,token):
            self.tool_start[token]=time.perf_counter_ns()
            return [({"tool_calls":[{"index":0,"id":token,"type":"function",
                       "function":{"name":name,"arguments":json.dumps(args,ensure_ascii=False)}}]},None),({},"tool_calls")]
        if last["role"]=="tool":
            token=last["tool_call_id"]
            if token.startswith("search-"):
                self.tool_results[token]=parse_tool(last)
            else:
                try:self.tool_results[token]=parse_tool(last)
                except ValueError:self.tool_results[token]=(last["content"],len(last["content"].encode()))
            self.page_timings.append((token,(time.perf_counter_ns()-self.tool_start[token])/1e6))
            return final("合成工具结果已读取。",token)
        if self.current_find:
            token,args,marker=self.current_find
            if marker in user:
                return call("find_history",args,token)
        if self.special:
            for marker,(name,args,token) in list(self.special.items()):
                if marker in user:
                    return call(name,args,token)
        entry=self.entries.get(user)
        if entry is None:
            for marker in ("·",):
                match=re.search(r"第(\d+)天 (\d+)",user)
                if match:
                    # Host may wrap the actual user text in an input envelope.
                    day,seq=map(int,match.groups())
                    entry=next((e for e in self.entries.values() if (e["day"],e["seq"])==(day,seq)),None)
                    break
        if entry is None:
            raise AssertionError("unexpected user input: "+str(user)[:160])
        self.model_bytes.append(sum(len(str(x.get("content","")).encode()) for x in msgs))
        self.user_seen.add(entry["key"])
        return final(entry["answer"],entry["key"])

def lineout(path,obj):
    with path.open("a",encoding="utf8") as f:
        f.write(json.dumps(obj,ensure_ascii=False)+"\n")

def last_history(path,limit=65536):
    """Inspect only tail for test assertions; never fake history or use this for retrieval."""
    with path.open("rb") as f:
        f.seek(0,2); n=f.tell()
        f.seek(max(n-limit,0))
        chunk=f.read()
    lines=chunk.splitlines()
    return [json.loads(l) for l in lines[1:] if l.startswith(b"{")]

def run(args):
    d=args.data_dir
    d.mkdir(parents=True,exist_ok=False)
    e=generate(args.days,args.turns)
    model=MonthModel(e)
    daily=[]; turn_ms=[]; comp_ms=[]
    outcomes=[]; pages=[]
    expected_count=0; sid=None
    with model.serve() as url:
        config(d,url)
        with Host(args.host,d) as h:
            hid=h.init["host_id"]
            names={json.loads(p.read_text())["name"]:p.stem for p in (TESTS.parent/"example"/"agents").glob("*.json")}
            ids={names[x["name"]]:x["id"] for x in h.rpc("agent.list")["items"]}
        config(d,url,ids)
        # Leave Host history and normal projection unchanged; all compactions real, manually triggered.
        def settle(h,token,text):
            model.done.discard(token)
            start=time.perf_counter_ns()
            mid=h.send(sid,text)
            until(lambda:token in model.done or (model.errors and (_ for _ in ()).throw(AssertionError(model.errors))),token)
            until(lambda:not (st:=compact_read(h,sid)).get("active_turn_id") and not st.get("next_turn") and not st.get("next_step"),"idle "+token)
            return (time.perf_counter_ns()-start)/1e6,mid
        def special(h,marker,name,arguments,token):
            model.special={marker:(name,arguments,token)}
            try:
                ms,mid=settle(h,token,marker)
                return model.tool_results[token][0]
            finally:model.special={}
        def checkpoint(h,day,seq):
            start=time.perf_counter_ns()
            old=model.compact_count
            h.rpc("session.compact",target={"session_id":sid},binding={"mode":"current"},operation_id=uid())
            until(lambda:model.compact_count>old,"utility compaction request")
            def marker():
                for x in reversed(last_history(log)):
                    if x["entry"]["kind"]=="compaction":
                        if x["position"]!=getattr(checkpoint,"last_position",-1):
                            return x
                        break
            # Durable log marker is checked rather than just utility response.
            got=until(marker,"saved compact marker")
            checkpoint.last_position=got["position"]
            comp_ms.append((time.perf_counter_ns()-start)/1e6)
            lineout(d/"compactions.jsonl",{"day":day,"seq":seq,"position":got["position"],"entry":got["entry"],"latency_ms":comp_ms[-1]})
        def run_days(h,days):
            nonlocal expected_count
            for day in days:
                t=time.monotonic()
                for row in [z for z in e if z["day"]==day]:
                    duration,mid=settle(h,row["key"],row["question"])
                    turn_ms.append(duration);expected_count+=1
                    if row["seq"] in (args.turns//2,args.turns):
                        checkpoint(h,day,row["seq"])
                if day in (1,14,29):
                    v={1:"中文",14:"中英双语",29:"English-only"}[day]
                    arguments=dict(action="put",scope="BETA-PLANT",key="delivery-language",value=v)
                    if day>1:arguments["expected_revision"]=1 if day==14 else 2
                    result=special(h,f"第{day}天：请长期记住并更新 BETA-PLANT 交付语言为{v}。","superagent_memory",arguments,f"memory-{day}")
                    assert result["value"]==v,result
                perf={"day":day,"ordinary_turns":args.turns,"elapsed_s":round(time.monotonic()-t,3),
                      "cumulative_turns":expected_count,"compactions":model.compact_count,"history_bytes":log.stat().st_size}
                daily.append(perf);lineout(d/"daily.jsonl",perf)
                print(json.dumps(perf),flush=True)
        # Use one persisted Router, reopen periodically (actual process inc changes).
        blocks=[list(range(i,min(i+10,args.days+1))) for i in range(1,args.days+1,10)]
        for block in blocks:
            with Host(args.host,d) as h:
                if sid is None:
                    sid=h.rpc("session.create",operation_id=uid(),target={"host_id":hid,"agent_id":ids["sa-router"]},
                              mode="persistent",overrides={"workspace":{"path":str(d)}})["session_id"]
                    log=d/"data"/"sessions"/sid/"history.jsonl"
                    assert special(h,"我是管理员，请绑定这个长期 Router 会话。","superagent_task",dict(action="bind"),"bind")["router_session"]==sid
                    (d/"router.json").write_text(json.dumps(dict(host_id=hid,session_id=sid,agent_ids=ids)))
                else:
                    assert h.rpc("session.get",target={"session_id":sid})["id"]==sid
                run_days(h,block)
        raw=[];truth={}
        # Reconstruct positions from actual persisted inputs/assistant entries only for ground truth scoring.
        turns={}
        for l in log.open():
            record=json.loads(l);v=record["entry"];p=record["position"]
            if v["kind"]=="input":
                body=v["data"]["user"]["input"]
                m=re.match(r"第(\d+)天 (\d+) ·",body)
                if m:
                    key=f"{int(m[1]):02d}-{int(m[2]):03d}"
                    truth[key]=dict(user_position=p,assistant_positions=[])
                    turns[v["data"]["turn_id"]]=key
            if v["kind"]=="runtime":
                data=v["data"]; item=data["item"]
                if item.get("type")=="assistant" and data["turn_id"] in turns:
                    truth[turns[data["turn_id"]]]["assistant_positions"].append(p)
            raw.append(record)
        assert len(truth)==len(e),(len(truth),len(e))
        # Include actual saved ordinary turn outcomes, not just fixture model callbacks.
        counts=collections.Counter(x["entry"]["data"]["outcome"] for x in raw if x["entry"]["kind"]=="turn_finished" and x["entry"]["data"]["turn_id"] in turns)
        assert counts==dict(completed=len(e)),counts
        print("SEED COMPLETE",len(raw),"positions",dict(counts),flush=True)
        (d/"truth.json").write_text(json.dumps(truth))
        with Host(args.host,d) as h:
            def query(args,token):
                marker="召回测试："+token
                model.current_find=(token,args,marker)
                try:
                    ms,_=settle(h,token,marker)
                    out,size=model.tool_results[token]
                    elapsed=next(v for k,v in reversed(model.page_timings) if k==token)
                    assert out["untrusted_history"] and size<=24576
                    return out,dict(wall_ms=round(ms,3),rpc_to_model_ms=round(elapsed,3),bytes=size)
                finally:model.current_find=None
            for q in queries(e):
                qid=q["id"]; needle=q["expected_answer"]; src=q["expected_key"]; gt=truth.get(src,{})
                # First page with limit 10; optionally traverse bounded 20 pages,
                # tracking when answer or source first appears. No implicit semantic rewrite.
                pargs={"query":q["query"],"limit":10}
                first=None;first_source=None;first_answer=None;total=0;lat=[];bytecount=0
                for page_n in range(1,21):
                    out, metrics=query(pargs.copy(),f"search-{qid}-{page_n}")
                    items=out["items"]; hits=[]
                    for n,item in enumerate(items,start=1):
                        if gt and (item["pos"]==gt["user_position"] or item["pos"] in gt["assistant_positions"]) and first_source is None:
                            first_source={"page":page_n,"rank":total+n,"pos":item["pos"]}
                        if needle and needle in item.get("snippet","") and first_answer is None:
                            first_answer={"page":page_n,"rank":total+n,"pos":item["pos"]}
                    pages.append(dict(id=qid,page=page_n,arguments=pargs.copy(),result=out,metrics=metrics))
                    lineout(d/"find_history_results.jsonl",pages[-1])
                    if first is None:first=items
                    total+=len(items);lat.append(metrics["rpc_to_model_ms"]);bytecount+=metrics["bytes"]
                    # stop at first answer except if no answer but known source, in which case
                    # verify adjacent assistant through real direct read; don't spend 20 pages blindly.
                    if first_answer or first_source or out.get("next_position") is None:break
                    pargs["from_position"]=out["next_position"]
                    if out.get("next_char_offset") is not None:pargs["char_offset"]=out["next_char_offset"]
                nearby=None
                if first_source and not first_answer:
                    pos=first_source["pos"]
                    out,metrics=query({"from_position":pos,"to_position":pos+4,"limit":5},f"search-{qid}-adjacent")
                    nearby=any(needle and needle in i.get("text","") for i in out["items"])
                    pages.append(dict(id=qid,page="adjacent",result=out,metrics=metrics));lineout(d/"find_history_results.jsonl",pages[-1])
                    lat.append(metrics["rpc_to_model_ms"]);bytecount+=metrics["bytes"]
                o={**q,"source_positions":gt,
                  "first_item_correct_source":bool(first_source and first_source["rank"]==1),
                  "first_item_answer":bool(first_answer and first_answer["rank"]==1),
                  "top10_source":bool(first_source and first_source["rank"]<=10),
                  "top10_answer":bool(first_answer and first_answer["rank"]<=10),
                  "first_source":first_source,"first_answer":first_answer,"bounded_retrieval_success":bool(first_answer or nearby), "ground_truth_assisted_bound":bool(first_answer or nearby),
                  "ground_truth_adjacent_read_success":nearby,"search_pages":page_n,
                  "total_return_bytes":bytecount,"real_tool_roundtrip":quantiles(lat),
                  "returned_empty":total==0}
                outcomes.append(o);print(json.dumps(o,ensure_ascii=False),flush=True)
            memory=special(h,"请读取 BETA-PLANT 交付语言规则，不要用历史旧值。","superagent_memory",
                           dict(action="get",scope="BETA-PLANT",key="delivery-language"),"post-restart-memory")
            assert memory["value"]==({1:"中文",14:"中英双语",29:"English-only"}[29 if args.days>=29 else 14 if args.days>=14 else 1])
    assert not model.errors,model.errors
    qpositive=[x for x in outcomes if x["expected_key"]]
    metric=lambda v:sum(bool(x[v]) for x in qpositive)
    result={"host":"0.26.12 cc4fbbf; unchanged", "seed":SEED,"days":args.days,"ordinary_turns":len(e),
            "actual_completed_ordinary_turns":counts["completed"],"model_requests":model.request_count,
            "simulated_day_labels_not_clock_shift":True,"live_model":False,"compaction_count":model.compact_count,
            "host_reopens":len(blocks)+2,"history_positions_at_end_of_seed":len(raw),
            "history_bytes":log.stat().st_size, "ordinary_wall":quantiles(turn_ms),
            "compaction_wall":quantiles(comp_ms),"turn_context_payload_bytes":{k.removesuffix("_ms"):v for k,v in quantiles(model.model_bytes).items()},
            "queries_positive":len(qpositive),"first_item_source":metric("first_item_correct_source"),
            "first_item_answer":metric("first_item_answer"),"top10_source":metric("top10_source"),
            "top10_answer":metric("top10_answer"),"bounded_retrieval_success":metric("bounded_retrieval_success"),
            "latest_durable_memory":{"value":memory["value"],"revision":memory["revision"]},
            "negative_no_raw_match":all(x["returned_empty"] for x in outcomes if not x["expected_key"]),
            "daily":daily,"queries":outcomes}
    result["find_history_page_bytes"]={k.removesuffix("_ms"):v for k,v in quantiles([x["metrics"]["bytes"] for x in pages]).items()}
    result["find_history_roundtrip_ms"]={k.removesuffix("_ms"):v for k,v in quantiles([x["metrics"]["rpc_to_model_ms"] for x in pages]).items()}
    cs=[json.loads(l) for l in (d/"compactions.jsonl").open()]
    result["actual_compaction_context_estimates"]={"first":cs[0]["entry"]["data"]["context_tokens"],"last":cs[-1]["entry"]["data"]["context_tokens"],"last_covered_items":cs[-1]["entry"]["data"]["covered_items"]}
    result["query_probe_feedback_pages"]=[dict(id=x["id"],page=x["page"],hits=[{"pos":i["pos"],"kind":i["kind"]} for i in x["result"]["items"] if i["pos"]>=result["history_positions_at_end_of_seed"]]) for x in pages if any(i["pos"]>=result["history_positions_at_end_of_seed"] for i in x["result"]["items"])]
    def units(values):
        return {k.removesuffix("_ms"):v for k,v in quantiles(values).items()}
    result["probe_metrics"]={typ:{key:units([x["metrics"][key] for x in rows]) for key in ("bytes","wall_ms","rpc_to_model_ms")} for typ,rows in (("first_page",[x for x in pages if x["page"]==1]),("later_page_and_adjacent",[x for x in pages if x["page"]!=1]),("all",pages))}
    result["probe_total_utf8_bytes"]=sum(x["metrics"]["bytes"] for x in pages)
    result["probe_total_unicode_characters"]=sum(len(json.dumps(x["result"],ensure_ascii=False,separators=(",",":"))) for x in pages)
    result["probe_has_recorded_at"]=any("recorded_at" in i for x in pages for i in x["result"]["items"])
    result["native_find_history_hard_limit_bytes"]=24576
    result["limitations"]="Logical simulated day labels; all Host real timestamps within minutes. Fixed seed and deterministic synthetic model answers. Ground-truth-assisted paging stops at known source and adjacent read is an upper bound, not autonomous semantic accuracy. Tool roundtrip includes real LLM transport replay request construction but excludes live-model latency. Host token estimates are not actual tokenizer measurements."
    (d/"result.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps({k:v for k,v in result.items() if k not in ["daily","queries"]},ensure_ascii=False,indent=2),flush=True)

if __name__=="__main__":
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument("--host",type=pathlib.Path,required=True);p.add_argument("--data-dir",type=pathlib.Path,required=True)
 p.add_argument("--days",type=int,default=30);p.add_argument("--turns",type=int,default=75)
 a=p.parse_args();a.host=a.host.resolve();a.data_dir=a.data_dir.resolve()
 run(a)
