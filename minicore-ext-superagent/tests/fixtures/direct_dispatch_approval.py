"""Real operator approval of the one model-visible dispatch. No external account."""
import argparse
import json
from pathlib import Path
import tempfile
import threading

from host_executor_e2e import Script, accepted_dispatch, payload
from native_host import call, native, uid, wait_for, write_json
from next_version_maintenance import configure, rows

class Approval(Script):
    def __init__(self, decision):
        super().__init__()
        self.project={}
        self.decision=decision
        self.worker_started=threading.Event()
        self.release=threading.Event()
        self.router_received=threading.Event()
        self.receipt=None

    def step(self, req):
        messages=req['messages']
        role=req['model']
        n=self.stages.get(role,0)
        self.stages[role]=n+1
        if role=='fixture-worker':
            if n==0:
                self.worker_started.set()
                assert self.release.wait(18),'test did not release actual delegated Worker'
                return 'superagent_report',dict(kind='ready',summary='Verified after operator approval',evidence=['fixture:approval'])
            return None
        if n==3:
            if self.decision=='deny':
                raw=json.dumps(messages[-1]['content']).lower()
                assert any(w in raw for w in ('deny','denied','rejected','拒绝')),raw
                self.router_received.set()
                return None
            self.receipt=accepted_dispatch(payload(messages))
            self.router_received.set()
            return 'superagent_inbox',dict(action='finish',event_id=self.origin)
        v=payload(messages)
        if n==0:return 'superagent_inbox',dict(action='claim',limit=1)
        if n==1:
            self.origin=v['items'][0]['event_id']
            return 'superagent_task',dict(action='create',event_id=self.origin,title='Approval fixture',goal='Verify one dispatch approval',scope='owner')
        if n==2:return 'superagent_assign',dict(action='dispatch',event_id=self.origin,task_id=v['task_id'],expected_revision=1,executor_kind='worker',brief='Execute synthetic work only after approval.',delivery_mode='result_card',expected_result_type='ready')
        return None

def run(a, base, decision):
    srv=Approval(decision)
    thread=threading.Thread(target=srv.serve_forever,daemon=True);thread.start()
    try:
        db=configure(a,base,srv,maintenance=False)
        cfg=base/'config'
        ext=json.loads((cfg/'extensions.json').read_text())
        sid=ext['extensions']['superagent']['backend']['settings']['router_session']
        root=next(p for p in (cfg/'agents').glob('*.json') if json.loads(p.read_text())['role']=='sa-router')
        profile=json.loads(root.read_text())
        profile['session_defaults']['execution']['approval']='ask'
        write_json(root,profile)
        target={'session_id':sid}
        with native(a.host,base) as h:
            current=h.call('session.get',target=target)
            h.call('session.update',target=target,binding=dict(mode='revision',binding_revision=current['binding_revision']),
                   operation_id=uid(),expected_config_revision=current['config_revision'],changes={'config':{'execution':{'approval':'ask'}}})
            wait_for(lambda:call(db,'status',{})['host_ready'])
            def worker_sessions():
                return {r['id'] for x in h.call('agent.list')['items'] if x['name']=='worker' for r in x['sessions']}
            prior_sessions=worker_sessions()
            eid=uid()
            call(db,'chat_send',dict(message_id=eid,operation_id=uid(),text='Approval for one synthetic project dispatch.'))
            handled=set(); approvals=[]; call_ref=None
            def drive():
                nonlocal call_ref
                if srv.errors:raise AssertionError(srv.errors)
                state=h.call('session.state',target=target)['data']
                for interaction in state['pending_interactions']:
                    i=interaction['interaction_id']
                    if i in handled:continue
                    assert interaction['request']['kind']=='approval'
                    ref=dict(turn_id=state['active_turn_id'],tool_call_id=interaction['tool_call_id'])
                    data=h.call('toolcall.get',target=target,tool=ref)['data']
                    name=data['name']
                    assert name!='agent',('unexpected second native agent approval',data)
                    chosen='allow_once'
                    if name=='superagent_assign':
                        assert data['arguments']['action']=='dispatch'
                        assert rows(db,'SELECT id FROM executions')==[] and rows(db,'SELECT id FROM assignments')==[]
                        assert not srv.worker_started.is_set()
                        assert worker_sessions()==prior_sessions
                        assert call_ref is None,'more than one dispatch approval'
                        call_ref=ref
                        chosen=decision
                    result=h.call('interaction.answer',target=target,binding={'mode':'current'},operation_id=uid(),interaction_id=i,decision=chosen)
                    assert result['result']['status']=='answered',result
                    handled.add(i);approvals.append((name,chosen))
                return srv.router_received.is_set() and (decision=='deny' or srv.worker_started.is_set())
            wait_for(drive,timeout=25)
            assert call_ref and approvals.count(('superagent_assign',decision))==1,approvals
            original=h.call('toolcall.get',target=target,tool=call_ref)['data']
            if decision=='deny':
                assert original['result']['outcome']=='denied',original
                assert rows(db,'SELECT id FROM executions')==[] and rows(db,'SELECT id FROM assignments')==[]
                assert not srv.worker_started.is_set() and worker_sessions()==prior_sessions
                assert not h.call('session.delegations',target=target).get('outgoing')
            else:
                assert original['result']['outcome']=='success',original
                assert not original.get('delegations'),original
                dx=h.call('session.delegations',target={'session_id':srv.receipt['target_session_id']})['incoming']
                assert len(dx)==1 and dx[0]['task_message_id']==srv.receipt['task_message_id'] and dx[0]['automation_id']=='superagent',dx
                assert not dx[0].get('caller') and not dx[0].get('origin'),dx
                assert rows(db,'SELECT router_turn_id,tool_call_id,native_operation_id FROM executions WHERE id=?',srv.receipt['execution_id'])==[(call_ref['turn_id'],call_ref['tool_call_id'],dx[0]['operation_id'])]
                srv.release.set()
                def done():
                    drive()
                    return rows(db,"SELECT id,task_message_id FROM executions WHERE execution_status='completed' AND dispatch_origin='root' AND delivery_status='not_applicable'")
                actual=wait_for(done,timeout=20)
                assert actual==[(srv.receipt['execution_id'],srv.receipt['task_message_id'])],actual
            assert not srv.errors,srv.errors
            return dict(case=decision,original_dispatch_approval=1,second_native_agent_approval=0,
                        native_delegations=0 if decision=='deny' else 1,
                        preapproval_assignments=0,preapproval_executions=0,preapproval_new_worker_sessions=0,
                        actual_operator_interactions=approvals,inference='scripted local provider, real Host interaction.answer')
    finally:
        srv.release.set();srv.shutdown();srv.server_close();thread.join()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda x:Path(x).resolve(),required=True)
    p.add_argument('--decision',choices=['allow_once','deny','both'],default='both')
    a=p.parse_args()
    for decision in ('deny','allow_once') if a.decision=='both' else (a.decision,):
        with tempfile.TemporaryDirectory(prefix='sa-dispatch-approval-') as d:
            print(json.dumps(run(a,Path(d),decision)),flush=True)
