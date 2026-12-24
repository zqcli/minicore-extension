"""Synthetic real SQLite store test, not a model/Host throughput benchmark."""
import argparse, concurrent.futures as cf, json, os, random, sqlite3, sys, tempfile, time
from pathlib import Path
from collections import defaultdict
from threading import Lock
from load import pct,prompt_for,report_for
sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from store import Store

def run(path,n,workers):
    rng=random.Random(16493); order=list(range(n)); rng.shuffle(order)
    store=Store(path); source=lambda i:{'session_id':'r','turn_id':str(i),'position':i}
    times=defaultdict(list); tail=Lock()
    def op(label,func,*a,**kw):
        t=time.perf_counter_ns();out=func(*a,**kw)
        with tail:times[label].append((time.perf_counter_ns()-t)/1e6)
        return out
    def parallel(func, inputs):
        with cf.ThreadPoolExecutor(workers) as p:return list(p.map(func,inputs))
    start=time.monotonic()
    tasks=dict(parallel(lambda i:(i,op('task_write',store.create_task,prompt_for(i),'run '+prompt_for(i),scope=f'project-{i%48}',acceptance=['verified'],source=source(i))['id']),order))
    dispatch=order[:n//4]
    assignments=dict(parallel(lambda i:(i,op('assignment_write',store.create_assignment,tasks[i],'worker',source(i),'perform '+prompt_for(i))['id']),dispatch))
    sessions={};owners={a:i for i,a in assignments.items()}; sid=lambda a:'S'+a
    def drain():
        sends=0;notifies=0
        while (e:=store.claim_effect('test')) is not None:
            a=e['assignment_id'];i=owners[a]
            if e['kind']=='create':
                sessions[a]=sid(a);store.bind_assignment(a,sid(a),e['id'],'test')
            elif e['kind']=='send':
                assert e['payload']['session_id']==sid(a) and prompt_for(i) in e['payload']['prompt']
                store.finish_effect(e['id'],'test','sent',{'receipt':'fixture'});sends+=1
            else:
                assert e['kind']=='notify' and e['payload']['task_id']==tasks[i] and e['payload']['assignment_id']==a
                assert store.get_report(e['payload']['report_id'])['assignment_id']==a
                store.finish_effect(e['id'],'test','sent',{'receipt':'fixture'});notifies+=1
        return sends,notifies
    assert drain()==(len(dispatch),0)
    stale={};replace=dispatch[:max(1,len(dispatch)//20)]
    for i in replace:
        a=assignments[i]; stale[i]=a
        store.transition_assignment(a,'cancelled')
        a=store.create_assignment(tasks[i],'worker',source(i),'new '+prompt_for(i))['id']
        owners[a]=i;assignments[i]=a
    assert drain()==(len(replace),0)
    def rep(i,a,j,kind):
        return op('report_write',store.add_report,sid(a),f'turn{j}',f'c{j}',kind,report_for(i,a),{'case':i,'ref':a})
    events=[(i,assignments[i],j,'progress') for i in dispatch for j in range(4)];rng.shuffle(events)
    ids=parallel(lambda args:rep(*args)['id'],events)
    assert len(set(ids))==len(events)
    dup=events[::19]; de=parallel(lambda args:rep(*args),dup)
    assert all(x['duplicate'] for x in de)
    rng.shuffle(dispatch)
    parallel(lambda i:rep(i,assignments[i],5,'ready'),dispatch)
    assert drain()==(0,len(dispatch))
    for i,a in stale.items():
        r=rep(i,a,8,'blocked')
        assert not r['current'] and store.get_task(tasks[i])['status']=='review' and not store.get_task(tasks[i])['blocked_reason']
    assert drain()==(0,0)
    for i in dispatch:
        rows=store.list_reports(tasks[i]);assert all(r['summary']==report_for(i,r['assignment_id']) for r in rows)
        assert len(rows)==5+(i in stale)
    queries=rng.sample(order,min(len(order),256))
    for i in queries:
        result=op('literal_search',store.list_tasks,prompt_for(i),scope=f'project-{i%48}')
        assert [r['id'] for r in result]==[tasks[i]]
    # Deterministic latency measurements separately from traffic correctness.
    seconds=time.monotonic()-start
    store.close()
    store=Store(path)
    with store.db:
        dbcheck=store.db.execute('PRAGMA integrity_check').fetchone()[0]
        assert dbcheck=='ok' and not list(store.db.execute('PRAGMA foreign_key_check'))
        counts={k:store.db.execute('select count(*) from '+k).fetchone()[0] for k in ('tasks','assignments','reports','effects')}
    assert counts['tasks']==n and counts['reports']==5*len(dispatch)+len(stale)
    store.close()
    return {'seed':16493,'subjects':12,'scopes':48,'threads':workers,'duplicate_calls':len(dup),'stale_reports':len(stale),'counts':counts,'seconds':round(seconds,3),'latency_ms':{k:{'n':len(v),'p50':pct(v,.5),'p95':pct(v,.95),'p99':pct(v,.99)} for k,v in times.items()},'db_bytes':os.path.getsize(path),'integrity_check':dbcheck,'literal_queries_matched':len(queries),'failures':0,'scope':'real store, synthetic oracle/receipts, no Host/LLM/network'}
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--count',type=int,default=10000);p.add_argument('--threads',type=int,default=12);args=p.parse_args()
    with tempfile.TemporaryDirectory() as d: print(json.dumps(run(str(Path(d)/'bench.db'),args.count,args.threads),indent=2))
