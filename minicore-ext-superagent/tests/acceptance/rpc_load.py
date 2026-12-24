"""Acceptance via the unchanged actual extension executable; only the MiniCore Host side is scripted."""
import argparse, concurrent.futures as cf, itertools, json, random, sqlite3, sys, tempfile, threading, time
from collections import Counter
from pathlib import Path
from load import Wire,pct,prompt_for
ROOT=Path(__file__).resolve().parents[2]
ROUTER='rs'; RA='router'; WA='worker'; HOST='host'; INC='generation1'
class Host:
    def __init__(self):
        self.sess={ROUTER: RA}; self.messages=[]; self.hold=False; self.hold_create=False; self.reached=threading.Event()
        self.history=[]; self.worker_history={}; self.calls=Counter(); self.diagnostics=[]; self.reads=[]
    def human(self,turn='u1',kind='user',text='Track this batch and the supplied scoped preferences.',day='2026-12-23'):
        self.turn=turn
        self.history.append(dict(kind='user',source=dict(kind=kind),position=len(self.history),recorded_at=day+'T08:00:00Z',turn_id=turn,message_id='m'+turn,text=text))
    def __call__(self,m):
        try:return self.handle(m)
        except Exception as e:
            self.diagnostics.append(repr(e));return {'error':{'code':-32602,'message':'mock contract: '+str(e)}}
    def handle(self,m):
        method=m['method'];p=m['params'];self.calls[method]+=1
        sid=p.get('target',{}).get('session_id'); agent=self.sess.get(sid)
        if method=='session.get':
            assert sid in self.sess
            return dict(result=dict(id=sid,agent_id=agent,origin={'kind':'user'} if sid==ROUTER else {'kind':'automation','automation_id':'superagent'},mode='persistent',binding_revision=2))
        if method=='session.history.read':
            assert sid in self.sess
            history=self.history if sid==ROUTER else self.worker_history.get(sid,[])
            # MiniCore's backwards window returns chronological items within a page.
            req=p['request'];assert req['direction']=='backward';self.reads.append((sid,req))
            end=int(req.get('cursor',len(history)));lo=max(0,end-req['limit'])
            return dict(result=dict(host_id=HOST,host_incarnation=INC,agent_id=agent,session_id=sid,
              data=dict(items=history[lo:end],next_cursor=(str(lo) if lo else None),upper_bound=len(history))))
        if method=='session.create':
            assert p['target']['agent_id']==WA and p['mode']=='persistent'
            sid=f'w{len(self.sess)}'; self.sess[sid]=WA
            if self.hold_create: self.reached.set();return None
            return dict(result=dict(host_id=HOST,host_incarnation=INC,agent_id=WA,session_id=sid,operation_id=p['operation_id'],
                 result=dict(steps=dict(session={'status':'succeeded'}))))
        if method=='message.send':
            assert p['mode']=='follow_up' and p['binding']=={'mode':'revision','binding_revision':2}
            assert agent and p['message_id'] not in {x[2] for x in self.messages}
            self.messages.append((sid,p['text'],p['message_id'],p.get('in_reply_to')))
            if self.hold and sid!=ROUTER: self.reached.set();return None
            return dict(result=dict(host_id=HOST,host_incarnation=INC,agent_id=agent,session_id=sid,message_id=p['message_id'],
                      result=dict(delivery='accepted',queue='next-turn')))
        raise AssertionError(method)
class Client:
    def __init__(self,db,h,autowait=True):
        self.h=h;self.seq=itertools.count();self.w=Wire([sys.executable,'superagent.py','serve','--db',str(db)],ROOT,h)
        r=self.w.ask('ext.initialize',dict(ext_protocol_version=4,extension_id='superagent',instance_id='fixture',logging='off',
          host_capabilities=['automation'],grants=['tools','automation'],settings={'router_agent':RA,'worker_agents':[WA],'router_session':ROUTER}))
        assert {x['name'] for x in r['result']['tools']}=={'superagent_task','superagent_assign','superagent_report','superagent_memory','superagent_recall','superagent_inbox','superagent_reply'}
        self.w.send(dict(method='ext.host_ready',params=dict(host_id=HOST,host_incarnation=INC,automation={'id':'superagent','agents':[RA,WA],'permissions':{}})))
        if autowait:self.waitready()
    def waitready(self):
        until(lambda: self.call('task',expected='either',action='search')[0]=='completed')
    def call(self,name,sid=ROUTER,turn=None,call=None,expected='completed',**args):
        r=self.w.ask('tools.call',{'name':'superagent_'+name,'arguments':args,'call_id':call or 'c'+str(next(self.seq)),'workspace':str(ROOT),
                    'context':{'session_id':sid,'turn_id':turn or self.h.turn,'host_id':HOST,'agent_id':self.h.sess.get(sid,WA)}})['result']
        status=r['status'];out=r['output']
        if expected=='either':return status,out
        assert status==expected,(name,args,status,expected,out)
        return json.loads(out) if status=='completed' else out
def until(f,timeout=20):
    t=time.monotonic()
    while True:
        r=f()
        if r:return r
        if time.monotonic()-t>timeout:raise AssertionError('timeout '+str(f))
        time.sleep(.02)
def run(db,n):
    h=Host();h.human();c=Client(db,h);t0=time.monotonic();times=[]; lock=threading.Lock()
    def do(i):
        t=time.perf_counter_ns(); row=c.call('task',action='create',title=prompt_for(i),goal=prompt_for(i),
                   acceptance=['fixture evidence'],scope='p'+str(i%17))
        assert row['source']['turn_id']=='u1' and row['source']['position']==0
        with lock:times.append((time.perf_counter_ns()-t)/1e6)
        return i,row['id']
    tasks=None
    try:
        rng=random.Random(937);order=list(range(n));rng.shuffle(order)
        with cf.ThreadPoolExecutor(8) as pool:tasks=dict(pool.map(do,order))
        task_ms=time.monotonic()-t0
        summary=c.call('task',action='summary')
        assert summary['total']==n and summary['counts']['todo']==n and summary['committed']==n,summary
        assert c.call('task',action='summary',scope='p1')['total']==sum(i%17==1 for i in order)
        s=lambda *a:dbq(db,*a)
        h.human('rules',text='以后分别把这两个不同项目的摘要语言设为中文与英文。')
        for scope,val in [('p1','中文'),('p2','英文')]:
            c.call('memory',action='put',scope=scope,key='语言',value=val,expected_revision=0)
        h.human('rule2',text='把p1的长期摘要改成法文。')
        assert c.call('memory',action='put',scope='p1',key='语言',value='法文',expected_revision=1)['revision']==2
        c.call('memory',expected='failed',action='put',scope='p1',key='语言',value='德文',expected_revision=1)
        h.human('automation','automation',text='Worker report is ready')
        c.call('memory',expected='failed',action='put',scope='p1',key='语言',value='自动改',expected_revision=2)
        h.human('dispatch',text='按批量创建独立 Worker 并发送这些请求。')
        sample=[i for i in order if i%17==1]+[i for i in order if i%17!=1]
        sample=sample[:min(max(3,n//5),80)]
        def assign(i):
            return i,c.call('assign',action='create',task_id=tasks[i],worker_profile=WA,prompt=prompt_for(i))['id']
        with cf.ThreadPoolExecutor(8) as pool:assigns=dict(pool.map(assign,sample))
        until(lambda:len([x for x in h.messages if x[0]!=ROUTER])==len(sample))
        sessions={i:c.call('assign',action='get',assignment_id=a)['session_id'] for i,a in assigns.items()}
        for i,sid in sessions.items():
            msg=next(m for m in h.messages if m[0]==sid)[1]
            snap=json.loads(msg.splitlines()[1]);assert snap['task_id']==tasks[i] and snap['assignment_id']==assigns[i] and snap['goal']==prompt_for(i)
            assert all(k['scope'] in ('global','p'+str(i%17)) for k in snap['rules'])
        i=next(i for i in sample if i%17==1)
        c.call('memory',sid=sessions[i],action='get',scope='p2',key='语言',expected='failed')
        assert c.call('memory',sid=sessions[i],action='get',scope='p1',key='语言')['value']=='法文'
        c.call('task',sid=sessions[i],action='get',task_id=tasks[i],expected='failed')
        c.call('report',sid='unbound',kind='ready',summary='unrelated caller',expected='failed')
        rng.shuffle(sample)
        def report(i,duplicate=False):
            r=c.call('report',sid=sessions[i],turn='workerturn',call='report1',kind='ready',summary=prompt_for(i),evidence=['fixture:'+str(i)])
            assert r['duplicate']==duplicate
            return i,r['id']
        with cf.ThreadPoolExecutor(8) as pool:reps=dict(pool.map(report,sample))
        for i in sample[::7]:assert report(i,True)[1]==reps[i]
        until(lambda:len([x for x in h.messages if x[0]==ROUTER])==len(sample))
        # Delivery acceptance is not proof of user delivery; reads ack only, never mark Task done.
        until(lambda:s("select count(*) from effects where kind='notify' and state='sent'")[0][0]==len(sample))
        for i in sample:
            row=c.call('task',action='report',report_id=reps[i]);assert row['summary']==prompt_for(i)
            assert c.call('task',action='get',task_id=tasks[i])['status']=='review'
            wake=next(x for x in h.messages if x[0]==ROUTER and reps[i] in x[1])
            assert assigns[i] in wake[1] and tasks[i] in wake[1] and wake[3]=='mu1'
        assert s("select count(*) from effects where kind='notify' and state='done'")[0][0]==len(sample)
        i=sample[0];old=sessions[i]
        c.call('assign',action='retire',assignment_id=assigns[i]);a=assign(i)[1]
        until(lambda:c.call('assign',action='get',assignment_id=a)['status']=='dispatched')
        stale=c.call('report',sid=old,turn='old-worker',kind='blocked',summary='late; must not disturb replacement')
        assert not stale['current'] and not c.call('task',action='get',task_id=tasks[i])['blocked_reason']
        # Host accepted bytes, simulated receipt lost before extension reads the return.
        h.hold=True;c.call('assign',action='send',assignment_id=a,prompt='one uncertain action after restart')
        assert h.reached.wait(8)
        c.w.kill(); h.hold=False
        copies=lambda:sum('one uncertain action' in x[1] for x in h.messages)
        assert copies()==1
        h.human('tomorrow',day='2026-12-24',text='禁用p1语言规则；昨天做的那项还在吗？')
        # Mock transcript eviction, not a real Host compact operation.
        h.history=h.history[-1:]
        c=Client(db,h)
        assert c.call('assign',action='get',assignment_id=a)['status']=='unknown'
        effects=c.call('assign',action='status',status='unknown')
        eid=next(e['id'] for e in effects if e['assignment_id']==a)
        assert c.call('assign',action='reconcile',effect_id=eid)['state']=='unknown'
        sid,text,mid,_=next(x for x in h.messages if 'one uncertain action' in x[1])
        h.worker_history[sid]=[dict(kind='user',source={'kind':'automation','automation_id':'another-ext'},turn_id='turn1',message_id=mid,position=0)]
        assert c.call('assign',action='reconcile',effect_id=eid)['state']=='unknown'
        h.worker_history[sid][0]['source']['automation_id']='superagent'
        c.call('assign',action='reconcile',effect_id=eid)
        assert c.call('assign',action='get',assignment_id=a)['status']=='dispatched'
        assert copies()==1
        assert c.call('task',action='search',query=prompt_for(i))[0]['id']==tasks[i]
        assert c.call('task',action='report',report_id=reps[i])['summary']==prompt_for(i)
        c.call('memory',action='forget',scope='p1',key='语言',expected_revision=2)
        assert not c.call('memory',action='search',scope='p1',query='语言')
        assert c.call('memory',action='get',scope='p2',key='语言')['value']=='英文'
        c.call('memory',action='put',scope='p3',key='unverified',value='x',turn='yesterday',expected='failed')
        assert copies()==1 and not h.diagnostics
        assert not s("pragma foreign_key_check") and s("pragma integrity_check")[0][0]=='ok'
        return dict(real='extension stdin/stdout process + SQLite; synthetic Host, user, worker and history eviction',seed=937,
            exact_chat_summary_count=summary['total'],tasks=n,subjects=12,simultaneous_clients=8,worker_sessions=len(sample)+1,ready_notifications=len(sample),
            duplicate_reports=len(sample[::7]),lost_receipt_to_unknown=1,accidental_resends=0,late_reports=1,reconciled_from_matching_bound_history=1,
            tested_scopes=17,verification='OK',task_create_seconds=round(task_ms,3),p95_create_ms=pct(times,.95),
            total_seconds=round(time.monotonic()-t0,3),host_calls=dict(h.calls))
    finally:
        if c.w.p.poll() is None:c.w.stop()
def dbq(db,sql):
    con=sqlite3.connect(db)
    try:return list(con.execute(sql))
    finally:con.close()
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--count',type=int,default=400);args=p.parse_args()
    with tempfile.TemporaryDirectory() as d:print(json.dumps(run(Path(d)/'accept.db',args.count),indent=2))
