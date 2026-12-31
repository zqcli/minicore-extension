"""Deterministic offline histories, actual Host/Extension query and intake on reopen.

No model is simulated: this measures real storage/FTS/IPC behavior at age and volume,
not semantic answer quality, tool execution, UI redraw, or months of elapsed wall time.
"""
import argparse
import json
from pathlib import Path
import sqlite3
import statistics
import sys
import tempfile
import time
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fixtures"))
from native_host import call,native,prepare,wait_for,stress

PROBES=json.loads(Path(__file__).with_name("zh_followups.json").read_text())
DAY=86400000
def seed(db,days):
    c=sqlite3.connect(db)
    start=int(time.time()*1000)-days*DAY
    anchors=["芦苇柜","紫杉板","珊瑚签","山茶盒","云雀台","白桦桥","琥珀架","海棠针","碧玉笛","苍松杯"]
    def messages():
        for d in range(days):
            for n in range(100):
                key=f"d{d}:m{n}"; timestamp=start+d*DAY+n*360000
                if d==0 and n<len(anchors):
                    q=f"家中 {anchors[n]} 的登记值是 ZZ-{n:02}，供下个月核查。"
                elif d==0 and 10<=n<10+len(PROBES):
                    q=PROBES[n-10][0]
                else:
                    q=f"{'工作' if n%2 else '生活'}项目 {n%17} 第 {d} 日查询 {n} 的进度；同名任务需要核对。"
                yield (key,"user","user",q,timestamp,None)
                yield ("r:"+key,"reply","answer",f"已收到第 {d} 日查询 {n} 的记录。",timestamp+10,key)
    with c:
        c.execute("PRAGMA foreign_keys=ON")
        c.executemany("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,reply_to,state)
                    VALUES(?,'main',?,?,?,'owner','main_chat',?,?,'handled')""",messages())
    count=c.execute("select count(*) from events").fetchone()[0]; c.close()
    assert count==200*days
    return anchors
def percentile(xs,p):return round(sorted(xs)[max(0,min(len(xs)-1,(p*len(xs)+99)//100-1))],3)
def run_case(args,days):
    with tempfile.TemporaryDirectory(prefix="sa-horizon-") as tmp:
        base=Path(tmp);db=prepare(args.host,args.extension,args.stock,base)
        with native(args.host,base):wait_for(lambda:call(db,"status",{}))
        anchors=seed(db,days)
        with native(args.host,base):
            wait_for(lambda:call(db,"status",{}));search_ms=[];references=0;hits=0
            for i,anchor in enumerate(anchors):
                before=time.perf_counter(); vals=call(db,"search",{"query":anchor,"limit":10})["items"]
                search_ms.append((time.perf_counter()-before)*1000)
                if any(v["source_ref"].removeprefix("event:")==f"d0:m{i}" for v in vals):hits+=1
                v=call(db,"locate",{"ref":{"type":"message","id":f"d0:m{i}"}})
                if v.get("id")==f"d0:m{i}" and v.get("thread_id")=="main":references+=1
            p95=percentile(search_ms,95)
            blind=[]
            for j,(_,q,kind) in enumerate(PROBES):
                found=call(db,"search",{"query":q,"limit":10})["items"]
                positions=[i+1 for i,row in enumerate(found) if row["source_ref"].removeprefix("event:")==f"d0:m{j+10}"]
                blind.append({"case":j,"type":kind,"rank":positions[0] if positions else None})
            _,ack=stress(db,100)
            return {"days":days,"public_history":days*200,"queries":len(anchors),
                    "literal_top10_hits":hits,"direct_refs":references,"retrieval_ms_p95":p95,
                    "ack":ack,"real_model":False,"qa":None,"zh_question_top10_hits":sum(x["rank"] is not None for x in blind),"zh_probes":blind}
if __name__=="__main__":
 p=argparse.ArgumentParser(description=__doc__)
 for k in ("host","stock","extension"):p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
 p.add_argument("--days",type=int,nargs="+",choices=[30,180,365],default=[30,180,365])
 args=p.parse_args()
 print(json.dumps([run_case(args,d) for d in args.days],indent=2))
