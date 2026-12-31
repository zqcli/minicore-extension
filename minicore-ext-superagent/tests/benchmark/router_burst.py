"""Real Host protocol with a deliberately slow first scripted model request and 100 concurrent inputs.

Record ack separately from eligible claim observed at the model boundary and correct publication
as seen at the actual Chat IPC. Scripted echo is not a meaningful-answer or semantic-routing score.
"""
import argparse,concurrent.futures,json,statistics,sys,tempfile,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fixtures"))
from native_host import call,prepare,native,wait_for,uid
from scripted_provider import serve_provider

def summary(ms):
    ms=sorted(ms)
    return {k:round(ms[min(len(ms)-1,int((v*len(ms)+99)//100)-1)],2) for k,v in (("p50",50),("p95",95),("p99",99),("max",100))} if ms else {}
def run(args):
    n=args.count
    with tempfile.TemporaryDirectory(prefix="sa-burst-") as td,serve_provider() as provider:
        root=Path(td);db=prepare(args.host,args.extension,args.stock,root,provider.server_port,"auto")
        with native(args.host,root):
            wait_for(lambda:call(db,"status",{}).get("host_ready"))
            ids=[uid() for _ in range(n)];start={};acked={};claims={};seen={};wrong_seen=set()
            phrases={key:f"{['工作','个人','临时查询'][i%3]}独立事项 {i:03d}" for i,key in enumerate(ids)}
            def send(key):
                start[key]=time.monotonic();call(db,"chat_send",dict(message_id=key,operation_id=key,text=phrases[key]));acked[key]=time.monotonic()
            send(ids[0]);assert provider.started.wait(10)
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as e:list(e.map(send,ids[1:]))
            provider.release.set()
            cutoff=time.monotonic()+args.timeout
            while len(seen)<n and time.monotonic()<cutoff:
                now=time.monotonic()
                for k in provider.inputs:claims.setdefault(k,now)
                rows=call(db,"chat_page",{"limit":100})["rows"]
                for r in rows:
                    k=r.get("reply_to")
                    if r["direction"]=="reply" and k in phrases:
                        if r["text"] != "Fixture handled: "+phrases[k]:wrong_seen.add(k)
                        seen.setdefault(k,now)
                time.sleep(.08)
            # Read-only post-hoc inspection verifies duplicate/wrong destinations even if UI page moved.
            import sqlite3
            with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                published=c.execute("select reply_to,text from events where direction='reply'").fetchall()
                tasks=c.execute("select count(*) from tasks").fetchone()[0]
            bad=[k for k,text in published if k not in phrases or text!="Fixture handled: "+phrases[k]]
            duplicate=len(published)-len(set(k for k,_ in published))
            ok=len(seen)==n and len(claims)==n and not bad and not duplicate and tasks==0 and not wrong_seen and not provider.errors
            return dict(inputs=n,concurrent_submitters=8,acknowledged=len(acked),claimed=len(claims),
                        visible_correctly_bound=len(seen)-len(wrong_seen),persisted_reply_slots=len(published),
                        duplicates=duplicate,wrong_destinations=len(bad),tasks=tasks,passed=ok,
                        submit_to_ack_ms=summary([(acked[k]-start[k])*1000 for k in ids]),
                        ack_to_observed_claim_ms=summary([max(0,claims[k]-acked[k])*1000 for k in claims]),
                        claim_to_observed_scripted_publication_ms=summary([max(0,seen[k]-claims[k])*1000 for k in claims if k in seen]),
                        submit_to_observed_scripted_publication_ms=summary([(seen[k]-start[k])*1000 for k in seen]),
                        provider_requests=provider.requests,model="local deterministic SSE; no paid inference or semantic latency")
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("host","stock","extension"):p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
    p.add_argument("--count",type=int,default=100);p.add_argument("--timeout",type=int,default=420)
    result=run(p.parse_args());print(json.dumps(result,indent=2));sys.exit(0 if result["passed"] else 1)
