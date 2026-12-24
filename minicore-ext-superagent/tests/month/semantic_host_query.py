"""Fetch real Host find_history from the already-generated test history.
Requires exclusive access to DISPOSABLE synthetic data-dir. All reads bounded
at the pre-evaluation route position to prevent later tool results polluting answers.
No corpus/answer oracle loaded or passed to retrieval.
"""
import argparse,json,sys,time
from pathlib import Path
from real_host_month import MonthModel,Host,config,compact_read,until
ROOT=Path(__file__).resolve().parent
def readjson(p):return json.loads(p.read_text())
def questions():return [json.loads(l) for l in (ROOT/'semantic_questions.jsonl').read_text().splitlines()]
def records(mode):
 p=readjson(ROOT/'model_queries.json')
 if mode in ('first','second'):
  return {q['id']:[dict(query=x,limit=10) for x in p[q['id']][0:1 if mode=='first' else 2]] for q in questions()}
 if mode=='further':
  return readjson(ROOT/'model_followup_queries.json')
def run(d,exe,mode,upper,fresh=False):
 router=readjson(d/'router.json')
 model=MonthModel([]);sid=router['session_id']
 output={}
 seen={};times=[];metrics={'real_host':True,'cutoff_to_position':upper,'stages':mode}
 existing=ROOT/'model_query_cache.json'
 if existing.exists() and not fresh:seen=readjson(existing)
 with model.serve() as url:
  config(d,url,router['agent_ids'])
  with Host(exe,d) as h:
   assert h.rpc("session.get",target={"session_id":sid})["id"]==sid
   for qid,reqs in records(mode).items():
    for req in reqs:
     args={**req,'to_position':min(upper,req.get('to_position',upper))}
     if args.get('from_position',0)>upper:continue
     cachekey=json.dumps(args,ensure_ascii=False,sort_keys=True)
     if cachekey not in seen:
      m='sem-recall-'+mode+'-'+str(len(seen))
      token='search-'+m
      model.current_find=(token,args,m)
      start=time.monotonic();model.done.discard(token)
      h.send(sid,m)
      until(lambda:token in model.done or model.errors,token)
      assert not model.errors,model.errors
      until(lambda:not (st:=compact_read(h,sid)).get('active_turn_id') and not st.get('next_turn') and not st.get('next_step'),'idle '+m)
      raw,nbytes=model.tool_results[token]
      assert raw['untrusted_history'] and nbytes<=24576
      assert all(x['pos']<=upper for x in raw['items'])
      ms=(time.monotonic()-start)*1e3
      times.append(ms)
      seen[cachekey]={'args':args,'result':raw,'wall_ms':round(ms,3),'bytes':nbytes}
      model.current_find=None
     output.setdefault(qid,[]).append(seen[cachekey])
 # Only question's exact result pages, not global cache or oracle, go to model.
 qmap={q['id']:q['question'] for q in questions()}
 p=ROOT/f'model_evidence_{mode}.jsonl'
 p.write_text(''.join(json.dumps({'id':k,'question':qmap[k],'results':v},ensure_ascii=False)+'\n' for k,v in output.items()),encoding='utf8')
 existing.write_text(json.dumps(seen,ensure_ascii=False))
 metrics.update(requests=sum(map(len,output.values())),unique_new_queries=len(times),total_ms=round(sum(times),2),
   cache_entries=len(seen),returned_bytes=p.stat().st_size,logical_tool_bytes=sum(x['bytes'] for v in output.values() for x in v))
 print(json.dumps(metrics,ensure_ascii=False,indent=2))
if __name__=='__main__':
 a=argparse.ArgumentParser();a.add_argument('--host',type=Path,required=True);a.add_argument('--data-dir',type=Path,required=True);a.add_argument('--mode',choices=('first','second','further'),required=True);a.add_argument('--cutoff',type=int,required=True);a.add_argument('--fresh',action='store_true',help='ignore prior query-cache contents on first stage of a new dataset')
 args=a.parse_args();run(args.data_dir,args.host,args.mode,args.cutoff,args.fresh)
