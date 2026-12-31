"""Warm one real native Host on a copy of the full protected fixture. Do NOT mutate a primary result.
Start eight simultaneous lookups plus a burst of 100 distinct user inputs.
Hybrid uses the encoder, aliases exercises legacy flattened lexical query rewriting,
lexical exercises native query variants with the encoder disabled.
Timing includes loopback and encoder; a receipt is not a delivered useful answer. No online LLM."""
import argparse
import concurrent.futures as cf
import json
import shutil
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from run import filehash, load, percentile
from native_host import call, native, wait_for, uid
from slow_io import recall_call

def run(a):
    identity=Path(str(a.snapshot)+'.host')
    rows=load('queries.tsv')[:8]; variants={v['id']:v['aliases'] for l in a.aliases.read_text().splitlines() if (v:=json.loads(l))}
    payloads=[{'operation_id':uid(),'message_id':uid(),'text':f'Mixed load synthetic input #{i:03d}'} for i in range(100)]
    with tempfile.TemporaryDirectory(prefix='sa-mixed-load-') as d:
        root=Path(d);db=root/'private'/'sa.sqlite3';db.parent.mkdir(mode=0o700)
        for k in ('config','data'):shutil.copytree(identity/k,root/k)
        with sqlite3.connect('file:'+str(a.snapshot)+'?mode=ro',uri=True) as src,sqlite3.connect(db) as dest:
            assert list(src.execute('select host,router,session from sa_host_binding').fetchone())==json.loads((identity/'binding.json').read_text())
            assert src.execute('select count(*) from events').fetchone()[0]==73076
            src.backup(dest)
        config=root/'config'/'extensions.json';v=json.loads(config.read_text());b=v['extensions']['superagent']['backend']
        b['process']={'command':str(a.extension),'args':['serve','--db',str(db)]}
        if a.mode=='hybrid':
            assert b['settings']['semantic_recall']['scopes']==['work','home']
        else:
            b['settings'].pop('semantic_recall',None)
        config.write_text(json.dumps(v))
        assert all(x['baseurl']=='http://127.0.0.1:1/v1' for x in json.loads((root/'config'/'host.json').read_text())['providers'].values())
        with native(a.host,root):
            def ready():
                status=call(db,'status',{})
                if not status.get('host_ready'):return None
                s=status.get('semantic_recall',{})
                if a.mode!='hybrid':
                    return s if s.get('state')=='off' else None
                if s.get('error'):raise RuntimeError(str(s))
                return s if s.get('indexed')==s.get('source_rows')==73076 and s.get('state')=='scan_complete' else None
            initial=wait_for(ready,90)
            if a.mode!='hybrid':
                with sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True) as c:
                    assert c.execute('select count(*) from k_vectors').fetchone()[0]==0
            start=threading.Event();base=time.perf_counter()
            def measure(i,op,p):
                start.wait();begin=time.perf_counter();err=None;result=None
                try:
                    if op=='chat_send':
                        result=call(db,op,p)
                        assert result['event_id']==p['message_id']
                    else:
                        r=recall_call(db,p)
                        items=r['items'];refs=[(v['source_ref'],v['scope']) for v in items]
                        assert r['result_kind']=='retrieval_candidates' and len(refs)<=p['limit'] and len(set(refs))==len(refs)
                        assert 'scope' not in p or all(sc==p['scope'] for _,sc in refs)
                        result={'count':len(refs),'requested_scope':p.get('scope'),'requested_limit':p['limit']}
                        if a.mode=='aliases':
                            assert 'aliases' in p and 'query_variants' not in p
                            assert len(p['aliases'])==2
                            result['aliases_used']=len(p['aliases']) # request, not server inference
                        else:
                            assert p['search_mode']==a.mode and 'aliases' not in p
                            assert r['search_mode']==a.mode and r['queries_used']==len(set([p['query'],*p['query_variants']]))
                            assert r['cursor'] is None
                            result['queries_used']=r['queries_used']
                            if a.mode=='lexical':
                                assert all((x.get('retrieval') or {}).get('semantic_rank') is None for x in items)

                except (ConnectionError,TimeoutError,EOFError,ValueError,OSError,AssertionError) as e:err=f'{type(e).__name__}: {str(e)[:200]}'
                end=time.perf_counter()
                return dict(i=i,start_ms=round((begin-base)*1000,2),finish_ms=round((end-base)*1000,2),ms=round((end-begin)*1000,2),error=err,receipt=result)
            with cf.ThreadPoolExecutor(max_workers=8) as search_pool, cf.ThreadPoolExecutor(max_workers=8) as send_pool:
                sfs=[]
                for i,(qid,_,scope,q,_,_) in enumerate(rows):
                    p={'query':q,'limit':10}
                    if a.mode=='aliases':p.update(aliases=variants[qid])
                    else:p.update(search_mode=a.mode,query_variants=variants[qid])
                    if scope!='*':p['scope']=scope
                    sfs.append(search_pool.submit(measure,i,'search',p))
                ifs=[send_pool.submit(measure,i,'chat_send',p) for i,p in enumerate(payloads)]
                start.set();searches=[f.result() for f in sfs]; sends=[f.result() for f in ifs]
            persisted=0; lookup_err=[]
            for i,p in enumerate(payloads):
                try:
                    r=call(db,'message_status',{'message_id':p['message_id']})
                    if r['event_id']==p['message_id']:persisted+=1
                except (ValueError,TimeoutError,OSError) as e:lookup_err.append(str(e)[:200])
            with sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True) as c:
                counts=[c.execute('select count(*) from events where id=?',(p['message_id'],)).fetchone()[0] for p in payloads]
                vectors=c.execute('select count(*) from k_vectors').fetchone()[0]
            final_state=call(db,'status',{})['semantic_recall']['state']
            receipt_ids=[r['receipt']['event_id'] for r in sends if r['receipt'] and not r['error']]
            matched=sum(1 for i,r in enumerate(sends) if r['receipt'] and not r['error'] and r['receipt']['event_id']==payloads[i]['message_id'])
            passed=all(not r['error'] for r in searches+sends) and matched==len(set(receipt_ids))==100 and persisted==100 and all(n==1 for n in counts) and not lookup_err
            if a.mode!='hybrid':
                passed=passed and vectors==0 and final_state=='off'
        def summary(seq):
            ms=[r['ms'] for r in seq if not r['error']]
            return {'attempted':len(seq),'success':len(ms),'errors':len(seq)-len(ms),'p50':percentile(ms,.5) if ms else None,'p95':percentile(ms,.95) if ms else None,'max':max(ms) if ms else None}
        overlap=max(0,min(max(r['finish_ms'] for r in sends),max(r['finish_ms'] for r in searches))-max(min(r['start_ms'] for r in sends), min(r['start_ms'] for r in searches)))
        return {'extension_sha256':filehash(a.extension),'host_sha256':filehash(a.host),'mode':a.mode,'semantic_model':initial.get('model_id'),'vectors_after':vectors,'semantic_state_after':final_state,'assertions_passed':passed,'corpus_rows':73076,'search_concurrency':8,'send_concurrency':8,'overlap_ms':round(overlap,2),
                ('hybrid_times_ms' if a.mode=='hybrid' else 'lexical_times_ms'):summary(searches),'ingress_times_ms':summary(sends),'matched_receipts':matched,'unique_receipts':len(set(receipt_ids)),
                'independent_exactly_once_rows':sum(n==1 for n in counts),'verified_via_message_status':persisted,'status_errors':lookup_err,'search_samples':searches,
                'ingress_samples':[{k:v for k,v in r.items() if k!='receipt'} for r in sends],'note':'Actual simultaneous native Host IPC, all receipts are not model answers; provider disabled; failure retained; pXX over successes.'}

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('snapshot','host','extension','aliases'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    p.add_argument('--mode',choices=['hybrid','aliases','lexical'],default='hybrid')
    result=run(p.parse_args())
    print(json.dumps(result,indent=2,ensure_ascii=False))
    raise SystemExit(0 if result['assertions_passed'] else 1)
