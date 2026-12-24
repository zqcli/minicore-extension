#!/usr/bin/env python3
"""Run through real Host RPC → native Turn → extension tool, using a deterministic local SSE provider.
Requires the genuine minicore-host executable. A supplied long-history directory must be disposable;
probes append real turns. SQL is NOT used as proof of route correctness."""
import argparse, json, os, sqlite3, statistics, sys, tempfile, time
from pathlib import Path

TOP=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(TOP/'tests'),str(TOP/'tests/month')]
import integration_host as old
from real_host_month import MonthModel, compact_read, until

def install(d,url,ids=None):
    # Same original config helper, with strict expected inventory. New Router tool
    # must be registered by the shipped example, not quietly injected in the test.
    expected={"superagent_task","superagent_assign","superagent_report","superagent_memory","superagent_recall","superagent_inbox","superagent_reply"}
    actual=json.loads((TOP/'example/extensions.json').read_text())['extensions']['superagent']['backend']['required']['tools']
    assert set(actual)==expected,(actual,expected)
    old.FIX=list(actual)
    old.config(d,url,ids)

def send(h,m,sid,text,token=None,timeout=90):
    if token: m.done.discard(token)
    before=time.monotonic()
    mid=h.send(sid,text)
    if token:
        until(lambda:token in m.done or (m.errors and (_ for _ in ()).throw(AssertionError(m.errors))),"model "+token,timeout)
    until(lambda:not (s:=compact_read(h,sid)).get("active_turn_id") and not s.get("next_turn") and not s.get("next_step"),"idle "+str(token),timeout)
    return mid,round((time.monotonic()-before)*1000,2)

def call(h,m,sid,tool,args):
    tok="probe-"+old.uid();marker="运行验收指令 "+tok
    m.special={marker:(tool,args,tok)}
    try:
        _,ms=send(h,m,sid,marker,tok)
        return m.tool_results[tok][0],ms
    finally:m.special={}

def items(value):
    assert isinstance(value,dict) and isinstance(value.get("items"),list),str(value)[:1000]
    return value["items"]

def record(key, query, answer):
    return dict(key=key,question=query,answer=answer)

class ProbeModel(MonthModel):
    def __init__(self):
        super().__init__([
            record("base","BASE: fixture parent","The baseline was established. " + ("不相关的合成校验历史。"*900)),
            record("old","旧叶：晨光样本室的工牌校准号码是什么？","历史分支的校准号码是 ORCHID-281。"),
            record("new","新叶：晨光样本室的工牌校准号码是什么？","现行分支的校准号码是 EMBER-914。"),
            record("big","OVERSIZE: emit recorded benign synthetic text","G"*810000),
        ])
    def answer(self,b):
        if b.get("tools") and b["messages"][-1]["role"]=="user" and "PARTIAL_FIXTURE" in b["messages"][-1].get("content",""):
            return [({"content":"PARTIAL-UNFINISHED-730: incomplete evidence only."},None),({}, "length")]
        # A native model can see the received input envelope. The scripted provider
        # only needs the test phrase, not a fabricated Host/tool response.
        if b.get("tools") and b["messages"][-1]["role"]=="user":
            last=b["messages"][-1]
            phrase=last.get("content","").split("\n\n",1)[-1]
            if phrase in self.entries:
                b={**b,"messages":[*b["messages"][:-1],{**last,"content":phrase}]}
        return super().answer(b)

def setup_new(d,url,exe):
    install(d,url)
    with old.Host(exe,d) as h:
        hid=h.init["host_id"]
        names={json.loads(p.read_text())["name"]:p.stem for p in (TOP/"example/agents").glob("*.json")}
        ids={names[a["name"]]:a["id"] for a in h.rpc("agent.list")["items"]}
    install(d,url,ids)
    f=d/'config/host.json';c=json.loads(f.read_text());c['models'][0]['context_window']=32000;old.dump(f,c)
    return hid,ids

def sid_new(h,hid,aid,d):
    return h.rpc("session.create",target={"host_id":hid,"agent_id":aid},operation_id=old.uid(),mode="persistent",overrides={"workspace":{"path":str(d)}})["session_id"]

def migrate(h,sid,info,d):
    changes={}
    oldtools=info["config"]["tools"]
    if "superagent_recall" not in [x["name"] for x in oldtools]:
        changes["tools"]=oldtools+[{"name":"superagent_recall"}]
    if info["config"]["workspace"].get("path")!=str(d):
        changes["workspace"]={"path":str(d)}
    if changes:
        h.rpc("session.update",target={"session_id":sid},binding={"mode":"current"},operation_id=old.uid(),expected_config_revision=info["config_revision"],changes={"config":changes})
        def ready():
            cfg=h.rpc("session.get",target={"session_id":sid})["config"]
            return any(x["name"]=="superagent_recall" for x in cfg["tools"]) and cfg["workspace"].get("path")==str(d)
        until(ready,"old Router bindings/workspace explicitly moved to the test directory")
    return changes

def find_tool_item(h,sid,tool):
    return next(i for i in reversed(h.history(sid)) if i.get("name")==tool and i["kind"]=="tool_result")

def scenario(exe,d):
    m=ProbeModel();rec="superagent_recall";output={}
    with m.serve() as url:
        hid,ids=setup_new(d,url,exe)
        with old.Host(exe,d) as h:
            sid=sid_new(h,hid,ids['sa-router'],d)
            got,_=call(h,m,sid,"superagent_task",{"action":"bind"});assert got["router_session"]==sid,got
            send(h,m,sid,"BASE: fixture parent","base")
            base=h.rpc("session.tree.get",target={"session_id":sid},request={"limit":100})["data"]["selected"]
            assert base is not None
            oldmid,_=send(h,m,sid,m.entries[next(k for k in m.entries if k.startswith("旧叶"))]['question'],"old")
            raw=h.history(sid)
            histold=next(x for x in raw if x.get("message_id")==oldmid)
            oldturn=histold["turn_id"];oldpos=histold["position"]
            out,ms=call(h,m,sid,rec,{"action":"search","query":"晨光样本室","limit":10})
            assert "ORCHID-281" in str(items(out)),str(out)[:1250]
            output["before_switch"]={"source_message":oldmid,"source_turn":oldturn,"logical_position":oldpos,"wall_ms":ms,"coverage":out["coverage"]}
            h.rpc("session.compact",target={"session_id":sid},binding={"mode":"current"},operation_id=old.uid())
            until(lambda:any(x["kind"]=="compaction" and x["covered_items"]>0 for x in h.history(sid)),"compaction persisted")
        with old.Host(exe,d) as h:
            got,ms=call(h,m,sid,rec,{"action":"get","turn_id":oldturn})
            assert "ORCHID-281" in str(got) and "ORCHID-281" in str(h.history(sid))
            output["after_compact_and_real_restart"]={"wall_ms":ms,"source_restored":True}
            sel=h.rpc("session.tree.select",target={"session_id":sid},request={"binding":{"mode":"current"},"anchor":base})["data"]
            assert not sel["read_only"] and sel["selected"]==base,sel
            newmid,_=send(h,m,sid,next(k for k in m.entries if k.startswith("新叶")),"new")
            current=h.history(sid)
            assert oldmid not in str(current) and oldturn not in str(current),repr(current)[:1000]
            histnew=next(x for x in current if x.get('message_id')==newmid);newturn=histnew["turn_id"];newpos=histnew["position"]
            assert newpos==oldpos and newturn!=oldturn,(newpos,oldpos)
            out,ms=call(h,m,sid,rec,{"action":"search","query":"晨光样本室","limit":10})
            assert "EMBER-914" in str(items(out)) and "ORCHID-281" not in str(out) and oldturn not in str(out),str(out)[:1500]
            rejected,_=call(h,m,sid,rec,{"action":"get","turn_id":oldturn})
            assert "ORCHID-281" not in str(rejected) and "EMBER-914" not in str(rejected),rejected
            output["after_tree_select"]={"new_turn":newturn,"new_message":newmid,"logical_position":newpos,"wall_ms":ms,"coverage":out["coverage"],"former_turn_lookup":str(rejected)[:250]}
            other=sid_new(h,hid,ids["sa-router"],d)
            denied,_=call(h,m,other,rec,{"action":"search","query":"晨光样本室"})
            assert find_tool_item(h,other,rec)["result"]["outcome"]=="failed" and "EMBER-914" not in str(denied),denied
            output["other_router_session_denied"]=True
            mid,_=send(h,m,sid,"PARTIAL_FIXTURE: 故障暂态，模拟截断的模型回复")
            until(lambda:any(x.get("message_id")==mid for x in h.history(sid)),"actual partial user input")
            t=next(i['turn_id'] for i in h.history(sid) if i.get('message_id')==mid)
            evidence=[{k:v for k,v in i.items() if k in ("position","kind","outcome")} for i in h.history(sid) if i.get("turn_id")==t]
            assert any(i['kind']=='turn_finished' and i.get('outcome')!='completed' for i in evidence),evidence
            # Do not promote a partial as a successful answer. An explicit 'failed' label is permitted.
            out,_=call(h,m,sid,rec,{"action":"get","turn_id":t})
            labelled=isinstance(out,dict) and isinstance(out.get('item'),dict) and out['item']['turn_outcome']=='failed'
            assert labelled,(evidence,str(out)[:1250])
            output["failed_turn"]={"host_records":evidence,"recall_response":str(out)[:1050],"partial_not_mislabelled":labelled}
            send(h,m,sid,"OVERSIZE: emit recorded benign synthetic text","big")
            actual=h.history(sid)
            assert any(i.get('kind')=='assistant' and len(str(i))>768*1024 for i in actual)
            out,ms=call(h,m,sid,rec,{"action":"search","query":"晨光样本室"})
            assert "coverage" in str(out).lower() and ("incomplete" in str(out).lower() or "gap" in str(out).lower()) and "EMBER-914" not in str(out),str(out)[:1250]
            output['over_768KiB_single_record']={"scripted_ascii_bytes":810000,"actual_host_projected_record_bytes":max(len(json.dumps(x,ensure_ascii=False).encode()) for x in actual),"wall_ms":ms,"response":str(out)[:450],"no_stale_output":True}
    output["real_host"]=True;output['model']="scripted loopback via real native SSE";return output

def longprobe(exe,d):
    r=json.loads((d/'router.json').read_text());sid=r["session_id"];truth=json.loads((d/'truth.json').read_text());m=ProbeModel();out={}
    with m.serve() as url:
        install(d,url,r["agent_ids"])
        with old.Host(exe,d) as h:
            info=h.rpc("session.get",target={"session_id":sid})
            if migrate(h,sid,info,d):
                out["migration"]="session.update relocated the disposable workspace and/or added the new tool to this existing persistent Router"
            for lbl,pargs in [('cold',{"action":"search","query":"借用室白色门卡","limit":10}),('warm',{"action":"search","query":"借用室白色门卡","limit":10}),('explicit_rebuild',{"action":"rebuild"}),('after_rebuild',{"action":"search","query":"借用室白色门卡","limit":10})]:
                before=time.monotonic()
                data,ms=call(h,m,sid,'superagent_recall',pargs)
                ref=truth["01-002"]["user_position"]
                out[lbl]={"wall_ms":ms,"coverage":data.get('coverage') if isinstance(data,dict) else str(data)[:400],"result_bytes":len(json.dumps(data,ensure_ascii=False).encode())}
                if lbl!="explicit_rebuild":
                    x=items(data);matched=[i for i in x if "LANTERN-482" in str(i)];assert matched,(lbl, str(x)[:1250])
                    out[lbl]['day1_position_truth']=ref
                    assert any(r["position"] == ref and r["kind"] == "user" and r["turn_id"] == i["turn_id"] for i in matched for r in i["source_refs"]),matched[0]
                    out[lbl]['day1_exact_answer_verified']=True
        with old.Host(exe,d) as h:
            result,ms=call(h,m,sid,'superagent_recall',{'action':'search','query':'借用室白色门卡','limit':10})
            assert 'LANTERN-482' in str(items(result));out["warm_after_restart"]={"wall_ms":ms,"coverage":result["coverage"]}
    return out

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=["legacy","scenario","long"])
    p.add_argument("--host",type=Path,required=True)
    p.add_argument("--data-dir",type=Path)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();a.host=a.host.resolve()
    with tempfile.TemporaryDirectory(prefix="sa-host-e2e-") as temp:
        if a.mode=="long":o=longprobe(a.host,a.data_dir.resolve())
        else:
            d=a.data_dir.resolve() if a.data_dir else Path(temp);d.mkdir(exist_ok=True,parents=True)
            if a.mode=="scenario":o=scenario(a.host,d)
            else:
                old.FIX=list(json.loads((TOP/'example/extensions.json').read_text())['extensions']['superagent']['backend']['required']['tools'])
                assert len(old.FIX)==7
                o=old.run(a.host,d);o["expected_extension_tools"]=old.FIX
        a.output.write_text(json.dumps(o,ensure_ascii=False,indent=2)+"\n");print(a.output)
