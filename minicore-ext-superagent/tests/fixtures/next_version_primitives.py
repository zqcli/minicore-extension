"""Real Host 0.28 agent actions via model tool protocol. All model decisions deterministic."""
import argparse
import json
import tempfile
import threading
from pathlib import Path

from host_executor_e2e import Script, accepted_dispatch, payload
from native_host import call, native, uid, wait_for
from next_version_maintenance import configure, rows


class Team(Script):
    def __init__(self):
        super().__init__();self.project={};self.stage=0;self.checks={};self.finish=threading.Event();self.child_seen=threading.Event()
        self.foreign=uid();self.runner=None
        self.dispatched=threading.Event();self.validate_bindings=threading.Event();self.receipts=[];self.denied_calls=[]
    def step(self,r):
        kind=r['model'];m=r['messages']; last=m[-1]
        if kind.startswith('fixture-'):
            if 'helper' in kind:self.child_seen.set()
            self.finish.wait(18)
            return None
        n=self.stage;self.stage+=1
        if n==0:return 'superagent_inbox',dict(action='claim',limit=1)
        refused={6:'router_native_delegate_blocked',8:'router_native_create_blocked',15:'unowned_target_refused'}
        if n in refused:
            raw=json.dumps(last['content'],ensure_ascii=False).lower()
            assert any(w in raw for w in ('denied','blocked','unknown','unavailable','not permitted','outside','scope','not owned','not found','failed','not authorized','unauthorized','no rows','dispatch','formal assignment')),raw[:400]
            self.checks[refused[n]]=True
            self.denied_calls.append(last['tool_call_id'])
            if n==6:
                return 'superagent_assign',dict(action='dispatch',event_id=self.origin,item_id=self.items[1],executor_kind='helper',brief='Synthetic lookup')
            if n==8:return 'agent',dict(action='inspect',target=self.child)
            self.finish.set()
            return 'superagent_inbox',dict(action='finish',event_id=self.origin)
        v=payload(m)
        if n==1:
            self.origin=v['items'][0]['event_id']
            return 'superagent_inbox',dict(action='plan',event_id=self.origin,items=[dict(intent='task',label='Build',scope='owner'),dict(intent='helper',label='Lookup',scope='owner')])
        if n==2:
            self.items=[a['item_id'] for a in v['items']]
            return 'superagent_task',dict(action='create',event_id=self.origin,item_id=self.items[0],title='Build',goal='Build',scope='owner')
        if n==3:
            self.request=dict(action='dispatch',event_id=self.origin,item_id=self.items[0],task_id=v['task_id'],expected_revision=1,executor_kind='worker',brief='Synthetic build')
            return 'superagent_assign',self.request
        if n==4:
            self.receipts.append(accepted_dispatch(v));self.worker=v['target_session_id']
            self.checks['delegate']=True
            # Repeating the entire business request in another real ToolCall must not spawn or send again.
            return 'superagent_assign',self.request
        if n==5:
            accepted_dispatch(v)
            keys=('execution_id','target_session_id','task_message_id')
            assert tuple(v[k] for k in keys)==tuple(self.receipts[0][k] for k in keys),v
            self.checks['dispatch_idempotent']=True
            return 'agent',dict(action='delegate',target=self.worker,text='Unapproved duplicate work')
        if n==7:
            self.receipts.append(accepted_dispatch(v));self.child=v['target_session_id']
            self.checks['create']=True
            assert self.child_seen.wait(8),'Helper never actually ran'
            self.dispatched.set()
            assert self.validate_bindings.wait(12),'fixture never verified native delegation origins'
            return 'agent',dict(action='create',agent=self.helper_agent,mode='memory',alias='forbidden',text='Unapproved extra work',allow_delegation=False)
        if n==9:
            assert self.child in json.dumps(v),v
            self.checks['inspect']=True
            return 'agent',dict(action='send',target=self.child,mode='steer',text='Additional synthetic verification.')
        if n==10:
            assert 'accepted' in str(v).lower(),v
            self.checks['send']=True
            return 'agent',dict(action='wait',targets=[self.child],timeout_ms=0)
        if n==11:
            assert v.get('status')=='timed_out',v
            self.checks['wait']=True
            return 'agent',dict(action='control',command='cancel',target=self.child)
        if n==12:
            assert self.child in json.dumps(v) and not any(x in str(v).lower() for x in ['denied','forbidden']),v
            self.checks['control']=True
            return 'agent',dict(action='inspect',target='self')
        if n==13:
            assert self.runner in json.dumps(v),v
            return 'agent',dict(action='inspect',target='overview')
        if n==14:
            assert self.runner in json.dumps(v),v
            # The unowned-session denial remains independent of any dispatch grant.
            return 'agent',dict(action='control',command='close',target=self.foreign)
        return None


def run(args,base):
    srv=Team();t=threading.Thread(target=srv.serve_forever,daemon=True);t.start()
    try:
        srv.db=configure(args,base,srv,maintenance=False)
        with native(args.host,base) as h:
            wait_for(lambda:call(srv.db,'status',{})['host_ready'])
            cfg=json.loads((base/'config/extensions.json').read_text())
            srv.runner=cfg['extensions']['superagent']['backend']['settings']['router_session']
            # A real native session not assigned to this Router is a better negative than a fictional ID.
            agents=h.call('agent.list')['items']
            a=next(a for a in agents if a['name']=='worker')
            srv.helper_agent=next(x['id'] for x in agents if x['name']=='helper')
            opt=h.call('session.create',operation_id=uid(),target=dict(host_id=a['host_id'],agent_id=a['id']),mode='persistent')
            srv.foreign=opt.get('session_id',opt.get('id')) or (opt.get('result') or {}).get('session_id')
            assert srv.foreign,opt
            before=h.call('session.state',target=dict(session_id=srv.foreign))
            call(srv.db,'chat_send',dict(message_id=uid(),operation_id=uid(),text='Coordinate synthetic team'))
            assert srv.dispatched.wait(12), (srv.errors,srv.stage)
            linked=h.call('session.delegations',target=dict(session_id=srv.runner))['outgoing']
            assert len(linked)==1,linked  # live Helper has Router caller; formal Worker is its own native root
            parent_turn=linked[0]['origin']['turn_id']
            for receipt in srv.receipts:
                task=h.call('session.delegations',task_message_id=receipt['task_message_id'])['lookup']['delegation']
                assert task['target']['session_id']==receipt['target_session_id'],task
                data=rows(srv.db,'SELECT router_turn_id,tool_call_id,native_call_id,dispatch_origin,native_operation_id FROM executions WHERE id=?',receipt['execution_id'])[0]
                assert data[0]==parent_turn
                origin=dict(turn_id=data[0],tool_call_id=data[1])
                call_data=h.call('toolcall.get',target=dict(session_id=srv.runner),tool=origin)['data']
                assert call_data['name']=='superagent_assign' and call_data['arguments']['action']=='dispatch',call_data
                if receipt['target_session_id']==srv.worker:
                    assert data[3:] == ('root',task['operation_id']) and data[2] is None
                    assert task.get('caller') is None and task.get('origin') is None and task['automation_id']=='superagent' and not call_data.get('delegations')
                else:
                    assert task['origin']==origin and data[3]=='live' and data[2]==data[1]
                    assert task['caller']['session_id']==srv.runner and any(x['task_message_id']==receipt['task_message_id'] for x in call_data['delegations'])
            srv.validate_bindings.set()
            def complete():
                if srv.errors:raise AssertionError((srv.errors,srv.stage,srv.checks,call(srv.db,'status',{})))
                return len(srv.checks)==10
            wait_for(complete,30)
            for tool_id in srv.denied_calls:
                rejected=h.call('toolcall.get',target=dict(session_id=srv.runner),tool=dict(turn_id=parent_turn,tool_call_id=tool_id))['data']
                assert rejected['result']['outcome'] in ('denied','failed') and not rejected.get('delegations'),rejected
            after=h.call('session.state',target=dict(session_id=srv.foreign))
            assert before['data']['lifecycle']==after['data']['lifecycle']=='open',(before,after)
            return dict(boundary='real Host native agent tool + Extension; scripted inference',actions=srv.checks,
                        native_origins_verified=True,actual_delegations=2,unrelated_session_unchanged=True,model_bound_role_checks=srv.prompt_checks)
    finally:
        srv.validate_bindings.set();srv.finish.set();srv.shutdown();srv.server_close();t.join()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    a=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='sa-next-prim-') as d: print(json.dumps(run(a,Path(d)),indent=2))
