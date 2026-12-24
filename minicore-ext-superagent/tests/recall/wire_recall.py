"""Actual extension subprocess + synthetic paginated Host; independently frozen fixture and LLM query plans."""
import argparse, collections, datetime as dt, hashlib, json, tempfile,time,sys
from pathlib import Path
from fixtures import data,dump,HERE,START
from regress import rpc_load
from load import pct
from corpus import generate
from semantic_questions import data as prior_questions
class FixtureHost(rpc_load.Host):
 def __init__(self,rows):
  super().__init__();self.turn='probe';self.history=project(rows);self.gen=1;self.block=None;self.failpage=None
  self.tail=[]
 def handle(self,m):
  if m['method']!='session.history.read':return super().handle(m)
  p=m['params'];sid=p['target']['session_id'];assert sid==rpc_load.ROUTER
  self.calls[m['method']]+=1
  q=p['request'];direction=q['direction'];cur=q.get('cursor')
  if cur:
   g,upper,edge=map(int,cur.split('|'))
   if g!=self.gen:return {'error':{'code':-32000,'message':'session_history_cursor_invalid'}}
  else:
   upper=len(self.history);edge=upper if direction=='backward' else 0
  ln=min(q.get('limit',50),250)
  if direction=='backward':start=max(0,edge-ln);end=edge;nx=start if start else None
  else:start=edge;end=min(upper,edge+ln);nx=end if end<upper else None
  if self.failpage is not None and start<=self.failpage<end:
   return {'error':{'code':-32000,'message':'single history record exceeds automation byte budget'}}
  items=self.history[start:end];self.tail.append((start,end))
  return {'result':{'host_id':rpc_load.HOST,'host_incarnation':rpc_load.INC,'agent_id':rpc_load.RA,'session_id':sid,'data':{'items':items,'next_cursor':None if nx is None else f'{self.gen}|{upper}|{nx}','upper_bound':upper}}}
def project(rows):
 records=[]
 for r in rows:
  # UTC dates are synthetic for accelerated replay, unlike the actual 30-day Host test.
  stamp=(dt.datetime.combine(START+dt.timedelta(days=r['day']-1),dt.time(8,tzinfo=dt.timezone.utc))+dt.timedelta(minutes=r['seq'])).isoformat()
  tid='t'+r['key']
  def put(kind,**kw):records.append(dict(position=len(records),turn_id=tid,recorded_at=stamp,kind=kind,**kw))
  put('user',message_id='m'+r['key'],received_at=stamp,source={'kind':'user'},mode='follow_up',text=r['question'])
  put('assistant',response_index=1,response={'content':[{'type':'text','data':r['answer']}],'finish_reason':'stop','usage':{}})
  put('turn_finished',outcome='completed')
 return records
def fixtures(days):
 if days!=30:return data(days)
 qs,gold=prior_questions()
 return generate(),qs,[dict(id=x['id'],keys=x['keys'],values=[] if x['expected']=='UNKNOWN' else x['expected'].split('；'),category=x['category']) for x in gold]
def slim(x):
 return dict(turn=x['turn_id'],date=x['recorded_at'][:10],u=x['user'],a=x['assistant'])
def select(q,groups):
 # Interleave distinct planned searches, without looking at ids/titles/ground truth.
 seen=set();out=[]
 for i in range(10):
  for group in groups:
   if i>=len(group):continue
   x=group[i]
   if x['turn_id'] not in seen:seen.add(x['turn_id']);out.append(x)
 return out[:10]
def main(days,db,prefix='',edge=False,output=HERE):
 output.mkdir(parents=True,exist_ok=True)
 out_name=lambda n:f'{prefix}{n}_{days}'
 rows,qs,gold=fixtures(days);h=FixtureHost(rows);w=rpc_load.Client(db,h)
 plan=json.loads((HERE/'blind_plans.json').read_text())
 t=time.perf_counter();out=w.call('recall',action='search',query='预热查证',limit=1)
 build=time.perf_counter()-t
 assert out['coverage']['status']=='complete' and out['coverage']['episodes']==len(rows),out['coverage']
 lat=[];records=[];evi=[];failed=[];logical=0;ex_bytes=0
 try:
  for q,g in zip(qs,gold):
   assert q['id']==g['id'];obs=[]
   for args in plan[q['id']]:
    s=time.perf_counter(); res=w.call('recall',action='search',limit=10,**args);lat.append(1000*(time.perf_counter()-s));ex_bytes+=len(json.dumps(res,ensure_ascii=False,separators=(',',':')).encode());logical+=1
    obs.append(res['items'])
   chosen=select(q,obs);want={'t'+x for x in g['keys']};got={x['turn_id'] for x in chosen}
   first={x['turn_id'] for x in (obs[0] if obs else [])}
   records.append({'id':q['id'],'category':g['category'],'source_ids':sorted(want),'positive':bool(g['values']),'first_source_all':bool(want and want<=first),'top10_all':bool(want and want<=got),'top10_any':bool(want&got),'top10':[x['turn_id'] for x in chosen]})
   evi.append({'id':q['id'],'q':q['question'],'e':[slim(x) for x in chosen]})
  dump(out_name('retrieval_details')+'.json',records,output);dump(out_name('evidence')+'.json',evi,output)
  positive=[x for x in records if x['positive']]
  summary=dict(days=days,turns=len(rows),questions=len(qs),positives=len(positive),negative=len(qs)-len(positive),first_all_source=sum(x['first_source_all'] for x in positive),top10_all_sources=sum(x['top10_all'] for x in positive),top10_any_source=sum(x['top10_any'] for x in positive),logical_calls=logical,avg_calls=round(logical/len(qs),3),latency_ms={'p50':pct(lat,.5),'p95':pct(lat,.95),'max':round(max(lat),3)},counts=dict(h.calls),build_seconds=round(build,3),index_coverage=out['coverage'],wire_tool_bytes=ex_bytes,top10_blind_json_bytes=len(json.dumps(evi,ensure_ascii=False,separators=(',',':')).encode()),database_bytes=sum(p.stat().st_size for p in db.parent.iterdir() if p.is_file()),mode='real extension JSON-RPC and SQLite; synthetic Host/time; blinded LLM generated plans')
  dump(out_name('retrieval')+'.json',summary,output);print(summary,flush=True)
  if edge:
   # Replace suffix using identical logical positions, timestamps, and fresh trusted IDs.
   # Source-only removed, current branch same stem. Restart extension with old index.
   dead='t'+rows[-1]['key'];last=rows[-1].copy();last.update(key='switched',question='变道之后更新活动口令',answer='本线口令为NEW-721')
   assert w.call('recall',action='get',turn_id=dead).get('item',1) is not None
   h.history[-3:]=project([last]);p=len(h.history)-3
   for i,row in enumerate(h.history[-3:]):row['position']=p+i
   h.gen+=1;w.w.kill();w=rpc_load.Client(db,h)
   missing=w.call('recall',action='get',turn_id=dead,expected='either')
   assert 'NEW-721' in str(w.call('recall',action='search',query='NEW-721'))
   assert dead not in str(missing[1]) or 'not found' in str(missing).lower() or '"item":null' in str(missing).replace(' ','').lower(),missing
   w.call('recall',sid='unbound',action='search',query='NEW-721',expected='failed')
   # An unreadable leading block must prevent serving old cached evidence on rebuild.
   h.failpage=len(h.history)-1
   st,why=w.call('recall',action='rebuild',expected='either')
   assert st=='failed' or 'gap' in str(why).lower(),(st,why)
   st,why=w.call('recall',action='search',query='NEW-721',expected='either')
   assert (st=='failed' or 'gap' in str(why).lower()) and 'NEW-721' not in str(why),(st,why)
   h.failpage=None
   assert 'NEW-721' in str(w.call('recall',action='search',query='NEW-721'))
   dump(out_name('edges')+'.json',dict(stale_branch_not_returned=True,foreign_caller_denied=True,oversized_host_gap_visibly_failed_without_cached_answer=True,recovered_after_gap=True),output)
 finally:
  if w.w.p.poll() is None:w.w.stop()
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('days',type=int,choices=(30,90,180));p.add_argument('--prefix',default='');p.add_argument('--edge',action='store_true');p.add_argument('--db');p.add_argument('--output',type=Path,default=HERE);a=p.parse_args()
 if a.db:main(a.days,Path(a.db),a.prefix,a.edge,a.output)
 else:
  with tempfile.TemporaryDirectory(prefix='sa-recall-wire-') as t:main(a.days,Path(t)/'sa.db',a.prefix,a.edge,a.output)
