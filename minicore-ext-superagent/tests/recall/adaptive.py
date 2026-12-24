"""Second-pass rewrites based only on evidence; combine revised and prior hits into 10 unique turns."""
import argparse, json, tempfile, time
from pathlib import Path
from wire_recall import *
def run(days,prior,tag,plfile,db,output=HERE):
 rows,qs,gs=fixtures(days); plans=json.loads(Path(plfile).read_text())
 before=json.loads((output/f'{prior}evidence_{days}.json').read_text())
 prev=json.loads((output/f'{prior}retrieval_{days}.json').read_text())
 h=FixtureHost(rows);w=rpc_load.Client(db,h);out=[];details=[];bytes_=0;elapsed=[];count=0
 try:
  warm=w.call('recall',action='search',query='初始化独立语料',limit=1);assert warm['coverage']['episodes']==len(rows)
  for old,q,g in zip(before,qs,gs):
   k=q['id'];assert old['id']==k;new=[]
   for p in plans.get(k,[]):
    st=time.perf_counter();r=w.call('recall',action='search',limit=10,**p);elapsed.append((time.perf_counter()-st)*1000);bytes_+=len(json.dumps(r,ensure_ascii=False,separators=(',',':')).encode());count+=1
    new.append([slim(x) for x in r['items']])
   # Revised queries explicitly prioritize missing evidence; <=10 unique evidence turns total.
   # Keep up to 2 old leads first (when multiple sources are needed).
   order=old['e'][:2] if new else []
   for i in range(10):
    for group in [*new,old['e']]:
     if i<len(group):order.append(group[i])
   keep={};[keep.setdefault(x['turn'],x) for x in order];ev=list(keep.values())[:10]
   want={'t'+z for z in g['keys']};found={x['turn'] for x in ev}
   out.append(dict(id=k,q=q['question'],e=ev))
   details.append(dict(id=k,positive=bool(g['values']),source_ids=sorted(want),category=g['category'],top10_all=bool(want and want<=found),top10_any=bool(want&found),top10=list(x['turn'] for x in ev)))
 finally:w.w.stop()
 pos=[x for x in details if x['positive']]
 res=dict(days=days,mode='real extension RPC plus synthetic Host; independent model search rewrites, per-question final evidence budget 10',questions=len(qs),positives=len(pos),negative=len(qs)-len(pos),top10_all_sources=sum(x['top10_all'] for x in pos),top10_any_source=sum(x['top10_any'] for x in pos),initial_calls=prev['logical_calls'],additional_calls=count,logical_calls=prev['logical_calls']+count,avg_calls=(prev['logical_calls']+count)/len(qs),additional_wire_bytes=bytes_,warm_p95_additional_ms=pct(elapsed,.95),warm_p50_additional_ms=pct(elapsed,.5))
 dump(tag+f'evidence_{days}.json',out,output);dump(tag+f'retrieval_details_{days}.json',details,output);dump(tag+f'retrieval_{days}.json',res,output);print(res)
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('days',type=int);p.add_argument('plans');p.add_argument('--prior',default='');p.add_argument('--tag',default='adaptive_');p.add_argument('--output',type=Path,default=HERE);a=p.parse_args()
 with tempfile.TemporaryDirectory(prefix='sa-adapt-') as t:run(a.days,a.prior,a.tag,a.plans,Path(t)/'sa.db',a.output)
