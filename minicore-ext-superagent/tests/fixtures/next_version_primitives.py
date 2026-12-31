"""Real Host 0.28 agent actions via model tool protocol. All model decisions deterministic."""
import argparse
import json
import tempfile
import threading
from pathlib import Path

from host_executor_e2e import Script, payload
from native_host import call, native, uid, wait_for
from next_version_maintenance import configure, rows


class Team(Script):
    def __init__(self):
        super().__init__();self.project={};self.stage=0;self.checks={};self.finish=threading.Event();self.child_seen=threading.Event()
        self.foreign=uid();self.runner=None
    def step(self,r):
        kind=r['model'];m=r['messages']; last=m[-1]
        if kind.startswith('fixture-'):
            if 'helper' in kind:self.child_seen.set()
            self.finish.wait(18)
            return None
        n=self.stage;self.stage+=1
        if n==0:return 'superagent_inbox',dict(action='claim',limit=1)
        if n==14:
            raw=json.dumps(last['content'],ensure_ascii=False).lower()
            assert any(w in raw for w in ('denied','blocked','unknown','unavailable','not permitted','outside','scope','not owned','not found','failed','not authorized','unauthorized','no rows')),raw[:400]
            self.checks['unowned_target_refused']=True;self.finish.set()
            return 'superagent_inbox',dict(action='finish',event_id=self.origin)
        v=payload(m)
        if n==1:
            self.origin=v['items'][0]['event_id']
            return 'superagent_inbox',dict(action='plan',event_id=self.origin,items=[dict(intent='task',label='Build',scope='owner'),dict(intent='helper',label='Lookup',scope='owner')])
        if n==2:
            self.items=[a['item_id'] for a in v['items']]
            return 'superagent_task',dict(action='create',event_id=self.origin,item_id=self.items[0],title='Build',goal='Build',scope='owner')
        if n==3:
            return 'superagent_assign',dict(action='prepare',event_id=self.origin,item_id=self.items[0],task_id=v['task_id'],expected_revision=1,executor_kind='worker',brief='Synthetic build')
        if n==4:
            self.worker=v['target_session_id'];return 'agent',v['native_call']
        if n==5:
            assert v.get('task_message_id'),v
            self.checks['delegate']=True
            return 'superagent_assign',dict(action='prepare',event_id=self.origin,item_id=self.items[1],executor_kind='helper',brief='Synthetic lookup')
        if n==6: return 'agent',v['native_call']
        if n==7:
            assert v.get('task_message_id'),v
            self.checks['create']=True
            assert self.child_seen.wait(8),'Helper never actually ran'
            self.child=wait_for(lambda:(rows(self.db,"SELECT target_session_id FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE a.kind='helper' AND x.execution_status='running'") or [[None]])[0][0],8)
            return 'agent',dict(action='inspect',target=self.child)
        if n==8:
            assert self.child in json.dumps(v),v
            self.checks['inspect']=True
            return 'agent',dict(action='send',target=self.child,mode='steer',text='Additional synthetic verification.')
        if n==9:
            assert 'accepted' in str(v).lower(),v
            self.checks['send']=True
            return 'agent',dict(action='wait',targets=[self.child],timeout_ms=0)
        if n==10:
            assert v.get('status')=='timed_out',v
            self.checks['wait']=True
            return 'agent',dict(action='control',command='cancel',target=self.child)
        if n==11:
            assert self.child in json.dumps(v) and not any(x in str(v).lower() for x in ['denied','forbidden']),v
            self.checks['control']=True
            return 'agent',dict(action='inspect',target='self')
        if n==12:
            assert self.runner in json.dumps(v),v
            return 'agent',dict(action='inspect',target='overview')
        if n==13:
            assert self.runner in json.dumps(v),v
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
            opt=h.call('session.create',operation_id=uid(),target=dict(host_id=a['host_id'],agent_id=a['id']),mode='persistent')
            srv.foreign=opt.get('session_id',opt.get('id')) or (opt.get('result') or {}).get('session_id')
            assert srv.foreign,opt
            before=h.call('session.state',target=dict(session_id=srv.foreign))
            call(srv.db,'chat_send',dict(message_id=uid(),operation_id=uid(),text='Coordinate synthetic team'))
            def complete():
                if srv.errors:raise AssertionError((srv.errors,srv.stage,srv.checks,call(srv.db,'status',{})))
                return len(srv.checks)==7
            wait_for(complete,30)
            after=h.call('session.state',target=dict(session_id=srv.foreign))
            assert before['data']['lifecycle']==after['data']['lifecycle']=='open',(before,after)
            return dict(boundary='real Host native agent tool + Extension; scripted inference',actions=srv.checks,
                        unrelated_session_unchanged=True,model_bound_role_checks=srv.prompt_checks)
    finally:
        srv.finish.set();srv.shutdown();srv.server_close();t.join()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    a=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='sa-next-prim-') as d: print(json.dumps(run(a,Path(d)),indent=2))
