"""Independent fixed natural-language queries (manifest predates sources and first run).
Only query-side names are passed in the optional-alias arm. Relevance checks happen after retrieval.
No inference: candidates for unanswerable questions do NOT equal hallucinated answers/refusals.
"""
import argparse,json,sqlite3,sys,tempfile,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fixtures"))
from native_host import call,native,prepare,wait_for
from long_horizon import DAY,seed
SOURCES=[
 ("work",0,"海盐发版，签发用的数字证书只交付给网站可靠性主管保管。"),
 ("home",0,"海盐是家里备餐安排的名字。冷藏的预制蔬菜固定放在冰箱中层。"),
 ("work",334,"灯塔演练的旧款指示灯采用蓝色，这是上月方案。"),
 ("work",363,"灯塔演练在本月更新，现场信号全部调为黄色。"),
 ("work",7,"MNT 的防震运输箱由远舟物料配送，厂内一直简称它为远舟。"),
 ("home",14,"家属的车位通行证续办请到物业北柜，不到社区大厅。"),
 ("work",359,"南港网络连续性演练，双链路倒换时限为九十秒。"),
 ("work",45,"晶桥首轮投产验证至少要准备四批留样。"),
 ("home",12,"陪长辈去医院回访请到东厅排队，不走西门挂号点。"),
 ("home",0,"临时库房的第二把钥匙在房东手里。")
]
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("host","stock","extension"):p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
    p.add_argument("--blind-v2",action="store_true",help="Use the independent frozen 8-case manifest, unmodified.")
    args=p.parse_args();manifest_name="zh_blind_v2.json" if args.blind_v2 else "zh_holdout.json"
    manifest=json.loads(Path(__file__).with_name(manifest_name).read_text())
    sources={i:(r["day"],r["source"]) for i,r in enumerate(manifest) if "source" in r} if args.blind_v2 else {i:(day,line) for i,(_,day,line) in enumerate(SOURCES)}
    with tempfile.TemporaryDirectory(prefix="sa-zh-holdout-") as t:
        root=Path(t);db=prepare(args.host,args.extension,args.stock,root)
        with native(args.host,root):wait_for(lambda:call(db,"status",{}))
        seed(db,365)
        with sqlite3.connect(db) as c:
            now=int(time.time()*1000)
            for i,(day,line) in sources.items():
                c.execute("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
                     VALUES(?,'main','user','user',?,'owner','main_chat',?,'handled')""",
                     (f"hold:{i}",line,now-(365-day)*DAY))
        with native(args.host,root):
            wait_for(lambda:call(db,"status",{}));measured=[]
            for i,r in enumerate(manifest):
                row={"id":i,"kind":r["kind"],"evidence":r.get("evidence",True)}
                for arm in ("raw","query_only_aliases"):
                    data={"query":r["q"],"limit":10}
                    if arm!="raw":data["aliases"]=r["aliases"]
                    start=time.perf_counter();out=call(db,"search",data)["items"]
                    row[arm]={"rank":next((j+1 for j,x in enumerate(out) if x["source_ref"].removeprefix("event:")=="hold:"+str(i)),None),
                              "candidates":len(out),"ms":round((time.perf_counter()-start)*1000,2)}
                measured.append(row)
    denom=sum(x["evidence"] for x in measured)
    print(json.dumps({"days":365,"base_history":73000,"test_evidence_events":len(sources),"manifest":manifest_name,
                      "queries":len(manifest),"positive":denom,"no_evidence":len(manifest)-denom,
                      "hits_at_10":{a:sum(x["evidence"] and x[a]["rank"] is not None for x in measured) for a in ("raw","query_only_aliases")},
                      "top1":{a:sum(x["evidence"] and x[a]["rank"]==1 for x in measured) for a in ("raw","query_only_aliases")},
                      "qa_scored":0,"cases":measured},indent=2))
if __name__=="__main__":main()
