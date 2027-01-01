"""Real primary Worker and native leaf Members under one business Task."""
import argparse
import json
import hashlib
import re
from pathlib import Path
import tempfile
import threading

from host_executor_e2e import Script, accepted_dispatch, payload
from native_host import call, native, uid, wait_for, write_json
from next_version_maintenance import configure, rows, tools

class Nested(Script):
    def __init__(self):
        super().__init__()
        self.project={'Nested synthetic project':uid()}
        self.canary='UNRELATED-PRIVATE-'+uid()
        self.primary=None
        self.member=None
        self.children={}
        self.child_send_done=set()
        self.child_send_barrier=threading.Barrier(2)
        self.parent_ready=threading.Event()
        self.go=threading.Event()
        self.parent_seen=set()
        self.member_seen={}
        self.model_bound={}
        self.negative=False;self.member_denied=[];self.primary_denied=False;self.router_sid=None
        self.primary_report=False
        self.primary_started=threading.Event();self.primary_receipt=threading.Event()
        self.c_started=threading.Event();self.c_release=threading.Event()
        self.router_seen=False;self.router_sent=False;self.repeat_receipt=None;self.wait_succeeded=False
    def evidence(self,req,label):
        text=json.dumps(req['messages'],ensure_ascii=False)
        assert self.canary not in text,(label,'unrelated owner raw input leaked')
        return text
    def seen_model(self,role,req,label):
        model=(req['model'],req.get('reasoning_effort'))
        owed={'primary':('fixture-primary-override','high'),'A':('fixture-member-alt','high'),'B':('fixture-member',None),'C':('fixture-member',None),'A-round2':('fixture-member',None)}[label]
        assert model==owed,(label,model,owed)
        self.model_bound[label]=model
        if label in ('A','B'):
            names={x['function']['name'] for x in req['tools']}
            assert 'agent' in names and not any(x.startswith('superagent_') for x in names),(label,names)
    def step(self,req):
        role=req['model'];messages=req['messages'];last=messages[-1]
        users='\n'.join(str(m.get('content','')) for m in messages if m['role']=='user')
        if role=='fixture-primary-override':
            label='primary'
        elif role in ('fixture-member-alt','fixture-member'):
            labels=re.findall(r'native-member-(A-round2|A|B|C)',users)
            assert labels,users[:300]
            label=labels[-1]
        else:
            label='router'
        with self.lock:
            n=self.stages.get(label,0);self.stages[label]=n+1
        if label=='C':
            self.seen_model(role,req,label);self.evidence(req,label)
            assert n==0
            self.c_started.set();self.c_release.wait(35)
            return None
        if label=='A-round2':
            self.seen_model(role,req,label);self.evidence(req,label)
            if n==0:return 'agent',dict(action='create',agent=self.member,alias='forbidden-grandchild',mode='memory',allow_delegation=False,text='forbidden-grandchild')
            if n in (1,2):
                result=next(m for m in reversed(messages) if m['role']=='tool')
                text=str(result['content']).lower()
                expected='native members are leaves' if n==1 else 'send only to your native parent or current sibling'
                assert expected in text,text
                self.member_denied.append('no_grandchild' if n==1 else 'no_direct_router')
                if n==1:return 'agent',dict(action='send',target=self.router_sid,mode='steer',text='forbidden member to Router')
                return 'agent',dict(action='inspect',target='self')
            if n==3:
                v=payload(messages);assert self.children['A']['session_id'] in json.dumps(v),v
                return 'agent',dict(action='send',target='parent',mode='steer',text='member A-round2 verified for primary')
            if n==4:
                v=payload(messages);assert v.get('result',{}).get('delivery')=='accepted',v
                self.member_seen[label]=True
                return None
            return None
        if label in ('A','B'):
            self.seen_model(role,req,label);self.evidence(req,label)
            other='B' if label=='A' else 'A'
            if n==0:
                assert self.go.wait(30),'primary did not finish native member setup'
                if label=='A':
                    return 'agent',dict(action='inspect',target=self.primary['target_session_id'])
                return 'agent',dict(action='send',target=self.children[other]['session_id'],mode='steer',text='sibling B to A')
            if label=='A' and n==1:
                result=next(m for m in reversed(messages) if m['role']=='tool')
                raw=str(result['content']).lower()
                assert any(t in raw for t in ('denied','forbidden','not permitted','not allowed','unauthorized','outside','scope','only','failed','not related')),raw
                self.negative=True
                return 'agent',dict(action='send',target=self.children[other]['session_id'],mode='steer',text='sibling A to B')
            sends=2 if label=='A' else 1
            if n==sends:
                v=payload(messages)
                assert v.get('result',{}).get('delivery')=='accepted',v
                with self.lock:self.child_send_done.add(label)
                self.child_send_barrier.wait(15)
                return 'agent',dict(action='send',target='parent',mode='steer',text='member '+label+' verified for primary')
            if n==sends+1:
                v=payload(messages)
                assert v.get('result',{}).get('delivery')=='accepted',v
                assert 'parent to '+label in users and 'sibling '+other+' to '+label in users,(label,users)
                self.member_seen[label]=True
                return None
            return None
        if label=='primary':
            self.seen_model(role,req,label);raw=self.evidence(req,label)
            if n==0:
                assert 'member_agents' in raw and self.member in raw,raw[:600]
                self.primary_started.set()
                assert self.primary_receipt.wait(15),'Router did not receive actual dispatch receipt'
                return 'agent',dict(action='create',agent=self.member,alias='forbidden-leaf-expansion',mode='memory',
                                    allow_delegation=True,text='forbidden-leaf-expansion')
            if n==1:
                result=next(m for m in reversed(messages) if m['role']=='tool')
                text=str(result['content']).lower()
                assert any(v in text for v in ('denied','forbidden','not permitted','not allowed','unauthorized','only','leaf','failed')),text
                self.primary_denied=True
                return 'agent',dict(action='send',target=self.router_sid,mode='steer',text='primary to Router verification')
            if n==2:
                v=payload(messages);assert v.get('result',{}).get('delivery')=='accepted',v
                return 'agent',dict(action='create',agent=self.member,alias='member-A',mode='memory',allow_delegation=False,
                    text='native-member-A',model='provider/member-alt',reasoning='high')
            if n in (3,4,5):
                v=payload(messages);assert v.get('task_message_id') and v.get('session_id'),v
                self.children[{3:'A',4:'B',5:'C'}[n]]=v
                if n<5:
                    m={3:'B',4:'C'}[n]
                    return 'agent',dict(action='create',agent=self.member,alias='member-'+m,mode='memory',allow_delegation=False,text='native-member-'+m)
                return 'agent',dict(action='inspect',target=self.children['A']['session_id'])
            if n==6:
                v=payload(messages);assert self.children['A']['session_id'] in json.dumps(v),v
                # Queue another true native task on still-live A before initial A is released.
                return 'agent',dict(action='delegate',target=self.children['A']['session_id'],alias='member-A-round2',
                    text='native-member-A-round2',model='provider/member',reasoning='auto',allow_delegation=False)
            if n==7:
                v=payload(messages);assert v['snapshot']['target']['session_id']==self.children['A']['session_id'] and v['task_message_id']!=self.children['A']['task_message_id'],v
                self.repeat_receipt=v
                return 'agent',dict(action='send',target=self.children['A']['session_id'],mode='steer',text='parent to A')
            if n in (8,9):
                v=payload(messages);assert v.get('result',{}).get('delivery')=='accepted',v
                if n==8:return 'agent',dict(action='send',target=self.children['B']['session_id'],mode='steer',text='parent to B')
                assert self.c_started.wait(10),'C did not enter actual active provider request'
                return 'agent',dict(action='control',command='cancel',target=self.children['C']['session_id'],task_message_id=self.children['C']['task_message_id'])
            if n==10:
                v=payload(messages)
                assert v.get('session_id')==self.children['C']['session_id'] and v.get('cancelled_task_message_ids')==[self.children['C']['task_message_id']],v
                self.parent_ready.set()
                return 'agent',dict(action='wait',targets=[self.children[m]['session_id'] for m in ('A','B')],timeout_ms=1200)
            if self.primary_report:
                assert payload(messages).get('report_id'),payload(messages)
                return None
            if n==11:
                v=payload(messages)
                assert v.get('status') in ('timed_out','input_available','delegation_settled','session_idle','session_closed'),v
                self.wait_succeeded=True
            expected=[('A',self.children['A']['session_id'],'member-A','completed'),
                      ('B',self.children['B']['session_id'],'member-B','completed'),
                      ('C',self.children['C']['session_id'],'member-C','cancelled'),
                      ('A-round2',self.children['A']['session_id'],'member-A-round2','completed')]
            for member,sid,alias,outcome in expected:
                if re.search(r'<delegation-result[^>]*outcome="'+outcome+r'"[^>]*label="'+alias+r'"[^>]*session_id="'+re.escape(sid)+r'"',users):
                    self.parent_seen.add(member)
            if self.parent_seen=={m[0] for m in expected} and all('member '+m+' verified for primary' in users for m in ('A','B','A-round2')):
                assert 'Router to primary verification' in users,users
                self.primary_report=True
                return 'superagent_report',dict(kind='ready',summary='Primary consolidated native member results with exact cancellation',evidence=['fixture:native-children'])
            assert n<28,(self.parent_seen,users)
            remaining=sorted({x[1] for x in expected if x[0] not in self.parent_seen and x[0]!='C'})
            return 'agent',dict(action='wait',targets=remaining,timeout_ms=3000) if remaining else ('agent',dict(action='inspect',target='self'))
        if role=='fixture-worker':
            raise AssertionError('primary model override did not apply; request used baseline')
        if 'primary to Router verification' in users:self.router_seen=True
        v=payload(messages)
        if n==0:return 'superagent_inbox',dict(action='claim',limit=1)
        if n==1:
            self.origin=v['items'][0]['event_id']
            return 'superagent_inbox',dict(action='plan',event_id=self.origin,items=[
                dict(intent='task',label='Synthetic project work',scope='owner'),
                dict(intent='ignore',label='Unrelated private data',scope='personal')])
        if n==2:
            self.item=v['items'][0]['item_id']
            return 'superagent_task',dict(action='create',event_id=self.origin,item_id=self.item,title='Native nested work',
                goal='Use native worker members',scope='owner',project_id=self.project['Nested synthetic project'])
        if n==3:
            self.task_id=v['task_id']
            return 'superagent_assign',dict(action='dispatch',executor_kind='worker',event_id=self.origin,item_id=self.item,task_id=self.task_id,
                expected_revision=1,brief='Coordinate native members and submit one primary report.',
                model='provider/primary-override',reasoning='high',delivery_mode='router',expected_result_type='ready')
        if n==4:
            self.primary=accepted_dispatch(v);self.primary_receipt.set()
            assert self.primary_started.wait(10)
            return 'agent',dict(action='send',target=self.primary['target_session_id'],mode='steer',text='Router to primary verification')
        if n==5:
            assert v.get('result',{}).get('delivery')=='accepted',v
            self.router_sent=True
            return 'superagent_inbox',dict(action='finish',event_id=self.origin)
        if last['role']!='tool':return 'superagent_inbox',dict(action='claim',limit=1)
        if 'items' in v:
            if not v['items']:return None
            event=v['items'][0];assert event['kind']=='trigger_result',event
            assert event['payload']['report_available'] and event['payload']['delivery_status']=='not_applicable',event
            return 'superagent_reply',dict(kind='answer',event_id=event['event_id'],report_id=event['payload']['report_id'],
                                           text='Primary completed exact native collaboration.',finish_input=True)
        if 'state' in v or 'direction' in v or 'published' in v or 'reply_event_id' in v:return 'superagent_inbox',dict(action='claim',limit=1)
        return None

def run(a,b):
    srv=Nested();thread=threading.Thread(target=srv.serve_forever,daemon=True);thread.start()
    try:
        db=configure(a,b,srv,maintenance=False)
        cfg=b/'config';hp=cfg/'host.json';xp=cfg/'extensions.json'
        hc=json.loads(hp.read_text());ext=json.loads(xp.read_text())
        opt=ext['extensions']['superagent']['backend']
        srv.router_sid=opt['settings']['router_session']
        # configure() installs shipped roles, and reads every real provider role.
        srv.role_text['primary-override']=srv.role_text['worker']
        srv.role_text['member-alt']=srv.role_text['member']
        primary=next(m for m in hc['models'] if m['name']=='provider/worker')
        primary['reasoning']=['auto','high'];primary['default_reasoning']='auto'
        for name,upstream in [('primary-override','fixture-primary-override'),('member','fixture-member'),('member-alt','fixture-member-alt')]:
            hc['models'].append(dict(primary,name='provider/'+name,model=upstream))
        write_json(hp,hc)
        wp=cfg/'agents'/'worker.json'
        worker=json.loads(wp.read_text())
        worker['session_defaults']['reasoning']='auto'
        write_json(wp,worker)
        member=dict(worker,key='member',name='member',role='sa-member',
                    session_defaults=dict(worker['session_defaults'],model='provider/member',reasoning='auto',
                                          tools=tools('agent'),execution={'approval':'auto'},web_search='off'))
        write_json(cfg/'agents'/'member.json',member)
        with native(a.host,b) as h:
            srv.member=next(x['id'] for x in h.call('agent.list')['items'] if x['name']=='member')
        opt['settings']['worker_member_agents']=[srv.member]
        opt['grants']['automation']['agents'].append(srv.member)
        write_json(xp,ext)
        def check(fn,timeout=30):
            def probe():
                if srv.errors:raise AssertionError((srv.errors,srv.stages,srv.issued[-10:]))
                return fn()
            return wait_for(probe,timeout)
        with native(a.host,b) as h:
            version=h.call('host.info')['version'];assert version.startswith('0.28.'),version
            check(lambda:call(db,'status',{}).get('host_ready'))
            origin=uid();call(db,'chat_send',dict(message_id=origin,operation_id=uid(),text='Synthetic project development. Unrelated private detail '+srv.canary))
            check(srv.parent_ready.is_set)
            assert srv.primary, 'primary was not actually dispatched'
            target={'session_id':srv.primary['target_session_id']}
            info=h.call('session.get',target=target)['config']
            assert info['model']=='provider/worker' and info['reasoning']=='auto',info
            delegation=h.call('session.delegations',target=target)
            assert len(delegation['incoming'])==1 and len(delegation['outgoing'])==4,delegation
            parent=delegation['incoming'][0]
            assert parent['task_message_id']==srv.primary['task_message_id'] and parent['automation_id']=='superagent' and not parent.get('origin') and not parent.get('caller'),parent
            for label,receipt in srv.children.items():
                child=next(x for x in delegation['outgoing'] if x['task_message_id']==receipt['task_message_id'])
                assert child['caller']['session_id']==target['session_id'] and child['parent_task_message_id']==parent['task_message_id'],child
                assert child['target']['session_id']==receipt['session_id'] and child['target']['agent_id']==srv.member,child
                original=h.call('toolcall.get',target=target,tool=child['origin'])['data']
                assert original['name']=='agent' and original['arguments']['action']=='create',original
                if label!='C':
                    child_info=h.call('session.get',target={'session_id':receipt['session_id']})
                    assert child_info['mode']=='memory',child_info
                    assert child_info['config']['model']==('provider/member-alt' if label=='A' else 'provider/member'),child_info
            repeat=next(x for x in delegation['outgoing'] if x['task_message_id']==srv.repeat_receipt['task_message_id'])
            assert repeat['target']['session_id']==srv.children['A']['session_id'] and repeat['parent_task_message_id']==parent['task_message_id'],repeat
            assert repeat['execution']['status']=='queued',repeat
            original=h.call('toolcall.get',target=target,tool=repeat['origin'])['data']
            assert original['name']=='agent' and original['arguments']['action']=='delegate',original
            cancelled=check(lambda:(d if (d:=h.call('session.delegations',task_message_id=srv.children['C']['task_message_id'])['lookup']['delegation'])['execution']['status']=='cancelled' else None))
            assert cancelled['target']['session_id']==srv.children['C']['session_id']
            active=h.call('session.delegations',target=target)['outgoing']
            assert all(x['execution']['status']=='running' for x in active if x['task_message_id'] in (srv.children['A']['task_message_id'],srv.children['B']['task_message_id'])),active
            srv.c_release.set()
            assert rows(db,"SELECT COUNT(*) FROM tasks")==[(1,)]
            assert rows(db,"SELECT COUNT(*) FROM assignments")==[(1,)]
            assert rows(db,"SELECT COUNT(*) FROM executions")==[(1,)]
            assert not rows(db,"SELECT id FROM reports"),'preliminary member output promoted to business report'
            srv.go.set()
            check(lambda:rows(db,"SELECT id FROM executions WHERE execution_status='completed' AND dispatch_origin='root' AND delivery_status='not_applicable'"))
            check(lambda:rows(db,"SELECT report_id FROM events WHERE reply_to=? AND kind='answer'",origin))
            assert srv.parent_seen=={'A','B','C','A-round2'} and srv.member_seen=={'A':True,'B':True,'A-round2':True} and srv.negative,(srv.parent_seen,srv.member_seen,srv.negative)
            assert srv.router_seen and srv.router_sent and srv.wait_succeeded
            assert srv.primary_denied and srv.member_denied==['no_grandchild','no_direct_router'],srv.member_denied
            commands={x[2] for x in srv.issued if x[0]=='fixture-primary-override' and x[1]=='agent'}
            assert commands=={'create','delegate','send','inspect','wait','control'},commands
            assert len(rows(db,"SELECT id FROM events WHERE reply_to=? AND kind='answer'",origin))==1
            reports=rows(db,"SELECT r.kind,x.id,r.summary FROM reports r JOIN executions x ON x.id=r.execution_id")
            assert reports==[('ready',srv.primary['execution_id'],'Primary consolidated native member results with exact cancellation')],reports
            assert rows(db,"SELECT COUNT(*) FROM tasks")==[(1,)] and rows(db,"SELECT COUNT(*) FROM assignments")==[(1,)] and rows(db,"SELECT COUNT(*) FROM executions")==[(1,)]
            after=h.call('session.get',target=target)['config']
            assert after==info,('turn override mutated Session config',info,after)
            result=h.call('session.delegations',target=target)['outgoing']
            assert len(result)==4 and all(x['delivery']['status']=='accepted' for x in result),result
            terminal={x['task_message_id']:x['execution']['status'] for x in result}
            assert terminal[srv.children['C']['task_message_id']]=='cancelled' and all(v=='completed' for k,v in terminal.items() if k!=srv.children['C']['task_message_id']),terminal
            initial_A=next(x for x in result if x['task_message_id']==srv.children['A']['task_message_id'])
            later_A=next(x for x in result if x['task_message_id']==srv.repeat_receipt['task_message_id'])
            assert initial_A['execution']['turn_id']!=later_A['execution']['turn_id'] and initial_A['target']['session_id']==later_A['target']['session_id']
            return dict(primary_model_override=srv.model_bound['primary'],member_models={k:srv.model_bound[k] for k in ('A','B','A-round2','C')},
                baseline_session_after=after['model'],baseline_reasoning_after=after['reasoning'],actual_child_delegations=4,
                actual_member_sessions=3,all_primary_native_agent_actions=sorted(commands),same_live_memory_member_redelegated=True,
                cancelled_only_C=True,native_ownership_and_child_results_verified=True,sibling_sends_delivered=2,
                primary_member_bidirectional_messages=4,primary_router_bidirectional_messages=2,
                member_inspection_of_parent_denied=True,member_superagent_tools_absent=True,
                member_grandchild_refused=True,member_direct_router_refused=True,primary_disabling_leaf_boundary_refused=True,
                business_tasks=1,business_assignments=1,business_executions=1,business_ready_reports=1,
                unrelated_raw_input_absent=True,actual_native_host=version,inference='scripted local provider')
    finally:
        srv.go.set();srv.c_release.set();srv.primary_receipt.set()
        srv.child_send_barrier.abort()
        srv.shutdown();srv.server_close();thread.join()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    a=p.parse_args()
    before={k:hashlib.sha256(getattr(a,k).read_bytes()).hexdigest() for k in ('host','extension')}
    with tempfile.TemporaryDirectory(prefix='sa281-nested-native-') as d:
        answer=run(a,Path(d))
    assert before=={k:hashlib.sha256(getattr(a,k).read_bytes()).hexdigest() for k in before}
    print(json.dumps(dict(binary_sha256=before,unchanged_binaries=True,**answer),indent=2))
