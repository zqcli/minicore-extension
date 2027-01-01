"""Isolated native observation scale reproduction with genuine persistent Sessions.
The extra read-only profile is explicitly granted to the real Extension for
observation, not as a Superagent formal worker. No synthetic ledger writes.
"""
import argparse
import contextlib
import hashlib
import http.server
import json
import re
import sqlite3
import threading
import time
from pathlib import Path
from host_executor_e2e import accepted_dispatch, payload, tools
from native_host import native, prepare, call, uid, wait_for, write_json

class Provider(http.server.ThreadingHTTPServer):
    daemon_threads=True
    def __init__(self,fixture_file,toolcount):
        super().__init__(('127.0.0.1',0),Handler)
        self.fixture_file=fixture_file;self.toolcount=toolcount
        self.read_batches=0;self.read_finals=0;self.router_calls=0;self.errors=[]
        self.router_last=None;self.router_claim=None;self.route=None
        self.probes={};self.probe_receipts={};self.probe_tasks={}
        self.progress_seen={};self.probe_release={};self.probe_steps={}
    def add_probe(self,label):
        self.probe_release[label]=threading.Event()
    def release_all(self):
        for ev in self.probe_release.values():ev.set()
    def dispatch_probe(self,label,task,revision):
        self.route=('dispatch',label)
        return [('superagent_assign',dict(action='dispatch',executor_kind='worker',event_id=self.router_claim['event_id'],
            task_id=task,expected_revision=revision,brief='OBS_PROBE:'+label,delivery_mode='router'))]

    def step(self,d):
        messages=d['messages'];model=d['model']
        if model=='fixture-observation':
            if messages[-1]['role']=='user':
                self.read_batches+=1
                return [('read',dict(path=str(self.fixture_file),offset=1,limit=1)) for _ in range(self.toolcount)]
            results=[m for m in messages if m['role']=='tool']
            assert len(results)==self.toolcount,(len(results),self.toolcount)
            assert all('tiny-native-observation-fixture' in str(r.get('content','')) for r in results),str(results[0])[:300]
            self.read_finals+=1
            return []
        if model=='fixture-worker':
            user='\n'.join(str(m.get('content','')) for m in messages if m['role']=='user')
            label=re.findall(r'OBS_PROBE:([A-Z][12])',user)[-1]
            assert label in self.probe_release,(label,user[-500:])
            n=self.probe_steps.get(label,0);self.probe_steps[label]=n+1
            if n==0:
                return [('superagent_report',dict(kind='progress',summary='Live probe '+label,
                    evidence=['fixture:native-observation-overflow'],next_step='Finish after authorized isolated coordination.'))]
            if n==1:
                v=payload(messages);assert v.get('report_id'),(label,v)
                self.progress_seen[label]=v['report_id']
                assert self.probe_release[label].wait(30),('probe release timed out',label)
                return [('superagent_report',dict(kind='ready',summary='Completed exact probe '+label,evidence=['fixture:verified-native-turn']))]
            if n==2:
                assert payload(messages).get('report_id'),(label,payload(messages))
                return []
            raise AssertionError((label,n,'unexpected extra worker inference'))
        self.router_calls+=1
        last=next((m for m in reversed(messages) if m['role']=='tool'),None)
        if last and last.get('tool_call_id')==self.router_last:last=None
        if not last:return [('superagent_inbox',dict(action='claim',limit=1))]
        self.router_last=last['tool_call_id']
        v=payload(messages)
        if 'items' in v:
            if not v['items']:return []
            ev=self.router_claim=v['items'][0]
            if ev['kind']=='trigger_result':
                report=ev['payload'].get('report_id')
                if report and ev['payload'].get('report_available'):
                    return [('superagent_reply',dict(kind='answer',event_id=ev['event_id'],report_id=report,
                        text='Verified formal native Worker report '+report,finish_input=True))]
                return [('superagent_reply',dict(kind='answer',event_id=ev['event_id'],
                    text='Native execution cancelled or incomplete; no completed formal Report.',finish_input=True))]
            if ev['text'].startswith('PROBE_NEW:'):
                label=ev['text'].removeprefix('PROBE_NEW:')
                self.route=('task',label)
                return [('superagent_task',dict(action='create',event_id=ev['event_id'],title=label,goal='Authorized synthetic probe '+label,scope='owner'))]
            if ev['text'].startswith('PROBE_CONT:'):
                label=ev['text'].removeprefix('PROBE_CONT:')
                assert ev['task_id']==self.probe_tasks['B1']
                self.probe_tasks[label]=ev['task_id']
                return self.dispatch_probe(label,ev['task_id'],1)
            self.route=None
            return [('superagent_reply',dict(kind='answer',event_id=ev['event_id'],text='Independent synthetic question answered',finish_input=True))]
        if self.route and self.route[0]=='task':
            label=self.route[1];self.probe_tasks[label]=v['task_id']
            return self.dispatch_probe(label,v['task_id'],v['revision'])
        if self.route and self.route[0]=='dispatch':
            label=self.route[1];self.probe_receipts[label]=accepted_dispatch(v);self.route=None
            return [('superagent_inbox',dict(action='finish',event_id=self.router_claim['event_id']))]
        return [('superagent_inbox',dict(action='claim',limit=1))]

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def do_POST(self):
        req=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        try:calls=self.server.step(req)
        except Exception as e:self.server.errors.append(str(e));calls=[]
        chunks=[({'tool_calls':[dict(index=i,id='c'+uid(),type='function',function=dict(name=n,arguments=json.dumps(a))) for i,(n,a) in enumerate(calls)]},None),({},'tool_calls')] if calls else [({'content':'Fixture completed.'},None),({},'stop')]
        data=(''.join('data: '+json.dumps({'choices':[{'index':0,'delta':c,'finish_reason':r}]})+'\n\n' for c,r in chunks)+'data: [DONE]\n\n').encode()
        self.send_response(200);self.send_header('Content-Type','text/event-stream');self.send_header('Content-Length',str(len(data)));self.end_headers()
        with contextlib.suppress(BrokenPipeError,ConnectionResetError):self.wfile.write(data)

def sql(db,q,*args):
    with sqlite3.connect(f'file:{db}?mode=ro',uri=True) as c:return c.execute(q,args).fetchall()
def exercise(a,base):
    # Private synthetic input file; profile never reads real owner data.
    fixture_file=base/'tiny.txt';fixture_file.write_text('tiny-native-observation-fixture\n')
    srv=Provider(fixture_file,a.tools);worker=threading.Thread(target=srv.serve_forever,daemon=True);worker.start()
    evidence=[]
    try:
        db=prepare(a.host,a.extension,a.stock,base,srv.server_port,'auto')
        cfg=base/'config';hp=cfg/'host.json';ep=cfg/'extensions.json'
        conf=json.loads(hp.read_text()); ext=json.loads(ep.read_text()); opt=ext['extensions']['superagent']['backend']
        conf['tools']+=tools('read');conf['workspace_roots']=[str(base)]
        conf['models'].append(dict(conf['models'][0],name='provider/observation',model='fixture-observation'))
        profile_path=next((cfg/'agents').glob('*.json'))
        profile=json.loads(profile_path.read_text())
        if a.business_probe:
            root_tools=tools('agent','superagent_inbox','superagent_reply','superagent_recall','superagent_task','superagent_assign')
            conf['tools']=root_tools+tools('read','superagent_report')
            conf['models'].append(dict(conf['models'][0],name='provider/worker',model='fixture-worker'))
            profile['session_defaults']['tools']=root_tools;write_json(profile_path,profile)
            write_json(cfg/'agents'/'worker.json',dict(profile,key='worker',name='Overflow Primary QA',
                session_defaults=dict(profile['session_defaults'],model='provider/worker',tools=tools('agent','superagent_report'),
                    web_search='off',execution={'approval':'auto'})))
        write_json(hp,conf)
        write_json(cfg/'agents'/'observation.json',dict(profile,key='observation',name='Observation QA',session_defaults=dict(profile['session_defaults'],
            model='provider/observation',tools=tools('read'),workspace=dict(path=str(base)),web_search='off',execution={'approval':'auto'})))
        with native(a.host,base) as h:
            agent=next(r for r in h.call('agent.list')['items'] if r['name']=='Observation QA')
            read_agent=agent['id'];host_id=agent['host_id']
            if a.business_probe:
                formal_agent=next(r['id'] for r in h.call('agent.list')['items'] if r['name']=='Overflow Primary QA')
                opt['settings']['worker_agents']=[formal_agent]
                opt['grants']['automation']['agents'].append(formal_agent)
                target={'session_id':opt['settings']['router_session']}
                cur=h.call('session.get',target=target)
                h.call('session.update',target=target,operation_id=uid(),binding=dict(mode='revision',binding_revision=cur['binding_revision']),
                    expected_config_revision=cur['config_revision'],changes={'config':{'tools':root_tools}})
        opt['grants']['automation']['agents'].append(read_agent)
        write_json(ep,ext)
        router=opt['settings']['router_session']
        def checked(fn,timeout=20):
            def run():
                if srv.errors:raise AssertionError(srv.errors[:1])
                return fn()
            return wait_for(run,timeout)
        def status(h,label,question=None):
            try: ext_status=call(db,'status',{})
            except Exception as e:ext_status={'ipc_error':str(e)}
            s=h.call('session.state',target={'session_id':router})['data']
            state=dict(label=label,time_ms=int(time.time()*1000),ext_status=ext_status,native_router=s,
                read_batches=srv.read_batches,read_finals=srv.read_finals,router_calls=srv.router_calls)
            if question:
                state['question_state']=sql(db,"SELECT state,claim_turn,priority FROM events WHERE id=?",question)
                state['wake_effect']=sql(db,"SELECT slot,status,native_id FROM sa_host_effects WHERE slot LIKE ?",'router-wake/'+question+'%')
            evidence.append(state)
            print(json.dumps(state,ensure_ascii=False),flush=True)
            return state
        def question():
            q=uid();assert call(db,'chat_send',dict(message_id=q,operation_id=uid(),text='Independent synthetic question '+q))['event_id']==q
            return q
        def completed(q):return sql(db,"SELECT id FROM events WHERE direction='reply' AND reply_to=? AND kind='answer'",q)
        with native(a.host,base) as h:
            checked(lambda:call(db,'status',{})['host_ready'])
            q=question();checked(lambda:completed(q));status(h,'baseline_answered',q)
            sessions=[]
            for offset in range(0,a.sessions,a.wave):
                count=min(a.wave,a.sessions-offset)
                wave=[]
                for j in range(count):
                    r=h.call('session.create',target=dict(host_id=host_id,agent_id=read_agent),operation_id=uid(),mode='persistent',
                        initial_message=dict(message_id=uid(),mode='follow_up',text=f'Synthetic native read-only batch {offset+j}'))
                    sid=r.get('session_id') or r['result']['steps']['session']['session_id']
                    sessions.append(sid);wave.append(sid)
                checked(lambda: srv.read_finals>=len(sessions),timeout=35)
                # Observe each actual turn completion. Native operator baseline
                # (not Automation) allows full state; size measured for granted
                # profiles only. Actual Extension decides if/how to resubscribe.
                for sid in wave:
                    checked(lambda:(s:=h.call('session.state',target={'session_id':sid})['data'])['active_turn_id'] is None and s['last_result'] is not None)
                sub=h.call('events.subscribe',scope=dict(kind='host',host_id=host_id),categories=['state'])
                allowed=[s for s in sub['initial_states'] if s.get('agent_id') in opt['grants']['automation']['agents']]
                approx_bytes=len(json.dumps(dict(initial_states=allowed,output_positions=[],subscription_id=sub['subscription_id']),separators=(',',':'),ensure_ascii=False).encode())
                h.call('events.unsubscribe',subscription_id=sub['subscription_id'])
                print(json.dumps(dict(checkpoint=len(sessions),native_tool_states=sum(x['kind']=='toolcall.state' for x in allowed),observed_authorized_state_count=len(allowed),operator_state_bytes=approx_bytes)),flush=True)
                q=question()
                for i in range(6):
                    snap=status(h,f'sessions_{len(sessions)}_poll_{i}',q)
                    if completed(q):break
                    # Periodic scheduler polls every 3-5 seconds. Observe more
                    # than one scheduler interval, do not inject a wake/claim.
                    time.sleep(1.5)
                if not completed(q):
                    for i in range(5):
                        time.sleep(2);snap=status(h,f'stalled_{len(sessions)}_poll_{i}',q)
                        if completed(q):break
                    if not completed(q):
                        outcome=dict(outcome='actual_unanswered_pending',sessions=len(sessions),tool_calls=srv.read_finals*a.tools,
                            last_status=snap,actual_native_idle=snap['native_router'].get('active_turn_id') is None,question=q)
                        print(json.dumps(outcome),flush=True)
                        return outcome
                assert len(completed(q))==1,(q,completed(q))
            outcome=dict(outcome='no_stall_reproduced',sessions=len(sessions),tool_calls=srv.read_finals*a.tools)
            if a.business_probe:
                assert approx_bytes>1<<20,('probe requires oversized actual baseline',approx_bytes)
                outcome['business_probe']=business_probe(srv,db,h,status,checked,router)
            print(json.dumps(outcome),flush=True)
            return outcome
    finally:
        srv.release_all();srv.shutdown();srv.server_close();worker.join(2)

def business_probe(srv,db,h,status,checked,router):
    def start(label,continuation=False):
        srv.add_probe(label)
        mid=uid()
        params=dict(message_id=mid,operation_id=uid(),text=('PROBE_CONT:' if continuation else 'PROBE_NEW:')+label)
        if continuation:params['task_id']=srv.probe_tasks['B1']
        assert call(db,'chat_send',params)['event_id']==mid
        srv.probes[label]=mid
    def execution(label):
        if label not in srv.probe_receipts or label not in srv.progress_seen:return None
        r=sql(db,"SELECT id,task_id,target_session_id,execution_turn_id,task_message_id,execution_status,delivery_status FROM executions WHERE origin_event_id=?",srv.probes[label])
        if len(r)!=1 or not r[0][3] or r[0][5]!='running':return None
        return dict(zip(('execution_id','task_id','session_id','turn_id','task_message_id','execution_status','delivery_status'),r[0]))
    def native_delegation(e):
        return h.call('session.delegations',task_message_id=e['task_message_id'])['lookup']['delegation']
    def exact_inspect(e):
        actual=h.call('session.state',target={'session_id':e['session_id']})['data']
        assert actual['active_turn_id']==e['turn_id'],(e,actual)
        d=native_delegation(e);assert d['execution']['status']=='running' and d['execution']['turn_id']==e['turn_id'],d
        inspect=call(db,'inspect_execution',dict(execution_id=e['execution_id'],turn_id=e['turn_id']))
        assert inspect['execution_id']==e['execution_id'] and inspect['turn_id']==e['turn_id'] and inspect['session_id']==e['session_id'] and inspect['read_only'],inspect
        assert inspect['execution_status']=='running' and inspect['status']==actual['status'],(inspect,actual)
        assert inspect['records_available'] is False and inspect['rows']==[] and inspect['next_cursor'] is None,inspect
        assert abs(int(time.time()*1000)-inspect['checked_at'])<5000,inspect
        return dict(execution=e,native_state=actual,native_delegation=d,exact_inspect=inspect)
    def ready(e,label):
        state=sql(db,"SELECT execution_status,delivery_status FROM executions WHERE id=?",e['execution_id'])
        links=sql(db,"SELECT r.id,r.report_id,p.source_event_id,p.execution_id,p.summary FROM events r JOIN reports p ON p.id=r.report_id WHERE r.reply_to=? AND r.kind IN ('answer','result_card')",srv.probes[label])
        if state!=[('completed','accepted')] or not links:return None
        assert len(links)==1 and links[0][2]==srv.probes[label] and links[0][3]==e['execution_id'] and links[0][4]=='Completed exact probe '+label,links
        assert sql(db,"SELECT count(*) FROM events WHERE reply_to=? AND kind IN ('answer','result_card')",srv.probes[label])==[(1,)]
        terminal=call(db,'inspect_execution',dict(execution_id=e['execution_id'],turn_id=e['turn_id']))
        assert terminal['status']=='completed' and terminal['read_only'] and terminal['turn_id']==e['turn_id'] and terminal['rows'],terminal
        return dict(execution=e,settled_state=state[0],report_link=links[0],terminal_inspect=terminal)
    # Keep the broad projection degraded and verify independent root/real Turn
    # authority without ever manually sending a native wake.
    def degraded_observation():
        snapshot=call(db,'status',{})
        return snapshot if snapshot.get('host_ready') and not snapshot.get('observation_ready') and '1501' in str(snapshot.get('router',{}).get('observation_error')) else None
    degraded=checked(degraded_observation,timeout=15)
    start('A1');start('B1')
    a=checked(lambda:execution('A1'));b=checked(lambda:execution('B1'))
    observations=[exact_inspect(a),exact_inspect(b)]
    active=call(db,'active_executors',{})
    for e in (a,b):
        view=next(r for r in active['rows'] if r.get('execution_id')==e['execution_id'])
        assert view['state']=='unknown' and not view['is_live'],(view,active)
    try:call(db,'inspect_execution',dict(execution_id=a['execution_id'],turn_id=b['turn_id']))
    except ValueError as error:wrong_inspect=str(error)
    else:raise AssertionError('wrong Turn inspection unexpectedly accepted')
    op=uid()
    try:call(db,'stop_execution',dict(execution_id=a['execution_id'],expected_turn_id=b['turn_id'],operation_id=op))
    except ValueError as error:wrong_stop=str(error)
    else:raise AssertionError('wrong exact Turn stop unexpectedly accepted')
    assert native_delegation(a)['execution']['status']=='running' and native_delegation(b)['execution']['status']=='running'
    op=uid();stop_args=dict(execution_id=a['execution_id'],expected_turn_id=a['turn_id'],operation_id=op)
    stop=call(db,'stop_execution',stop_args);assert call(db,'stop_execution',stop_args)==stop
    checked(lambda:native_delegation(a)['execution']['status']=='cancelled')
    assert native_delegation(b)['execution']['status']=='running',(a,b)
    srv.probe_release['A1'].set();srv.probe_release['B1'].set()
    completed=[checked(lambda:ready(b,'B1'),timeout=30)]
    assert sql(db,"SELECT kind,summary FROM reports WHERE execution_id=?",a['execution_id'])==[('progress','Live probe A1')]
    assert not sql(db,"SELECT r.id FROM events r JOIN reports p ON p.id=r.report_id WHERE r.reply_to=? AND p.kind='ready'",srv.probes['A1'])
    cancelled_reply=checked(lambda:sql(db,"SELECT text,report_id FROM events WHERE reply_to=? AND kind='answer'",srv.probes['A1']))
    assert cancelled_reply==[('Native execution cancelled or incomplete; no completed formal Report.',None)],cancelled_reply
    checked(lambda:sql(db,"SELECT execution_status FROM executions WHERE id=?",a['execution_id'])==[('cancelled',)])
    # The same Task explicit continuation reuses a real persistent Session:
    # it must have distinct native delegation/Turn and not reuse its receipt.
    start('B2',True);start('C1')
    b2=checked(lambda:execution('B2'));c=checked(lambda:execution('C1'))
    assert b2['task_id']==b['task_id'] and b2['session_id']==b['session_id'] and b2['execution_id']!=b['execution_id'] and b2['turn_id']!=b['turn_id'] and b2['task_message_id']!=b['task_message_id'],(b,b2)
    assert c['task_id']!=b['task_id'] and c['session_id']!=b['session_id'],(b2,c)
    observations.extend([exact_inspect(b2),exact_inspect(c)])
    for x in ('B2','C1'):srv.probe_release[x].set()
    completed.extend([checked(lambda:ready(b2,'B2'),timeout=30),checked(lambda:ready(c,'C1'),timeout=30)])
    assert sql(db,'SELECT count(*) FROM tasks')==[(3,)] and sql(db,'SELECT count(*) FROM executions')==[(4,)]
    assert sql(db,"SELECT count(*) FROM reports WHERE kind='ready'")==[(3,)]
    assert not srv.errors,srv.errors
    tail=status(h,'after_business_probe')
    assert tail['ext_status']['host_ready'] and not tail['ext_status']['observation_ready'] and '1501' in str(tail['ext_status']['router']['observation_error']),tail
    def wake_count(label):
        return sql(db,"SELECT slot,status,native_id FROM sa_host_effects WHERE slot LIKE ?",'router-wake/'+srv.probes[label]+'%')
    return dict(degraded_status=degraded,active_executors_unknown=active,actual_native_exact_inspects=observations,
        wrong_turn_inspect_rejected=wrong_inspect,wrong_turn_stop_rejected=wrong_stop,exact_cancel_receipt=stop,other_execution_unaffected=True,stopped_execution=a,
        exact_cancelled_user_reply=cancelled_reply,
        correct_formal_final_reports=completed,one_primary_session_reused=True,new_task_distinct_session=True,
        legitimate_tasks=3,legitimate_executions=4,ready_reports=3,false_ready_after_cancel=0,
        native_wake_effects={k:wake_count(k) for k in srv.probes},final_degraded_status=tail)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for name in ['host','extension','stock','keep']:p.add_argument('--'+name,required=True,type=lambda s:Path(s).resolve())
    p.add_argument('--sessions',type=int,default=80);p.add_argument('--tools',type=int,default=56);p.add_argument('--wave',type=int,default=8)
    p.add_argument('--business-probe',action='store_true')
    p.add_argument('--expect',choices=('stalled','answered','observe'),default='observe')
    a=p.parse_args();a.keep.mkdir(mode=0o700)
    def digest(path):
        with path.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
    before={k:digest(getattr(a,k)) for k in ('host','extension')}
    print(json.dumps(dict(binary_sha256=before,expect=a.expect)),flush=True)
    result=exercise(a,a.keep)
    assert before=={k:digest(getattr(a,k)) for k in before}
    if a.expect=='stalled':
        z=result['last_status']
        assert result['outcome']=='actual_unanswered_pending' and result['actual_native_idle']
        assert z['ext_status']['router']['error']=='events.subscribe: Host fault 1501' and not z['ext_status']['host_ready']
        assert z['question_state']==[('pending',None,1)] and not z['wake_effect'],z
    elif a.expect=='answered':
        assert result['outcome']=='no_stall_reproduced',result
