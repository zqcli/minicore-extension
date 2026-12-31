"""Race Helper's actual successful native Turn against the Router and an owner's correction.
Native Host, Extension, tool calls and IPC; synthetic values, local scripted decisions."""
import argparse
import json
import tempfile
import threading
import time
from pathlib import Path

from host_executor_e2e import Script, objects, payload
from native_host import call, native, uid, wait_for
from next_version_maintenance import configure, rows


class Delivery(Script):
    def __init__(self,mode):
        super().__init__();self.project={};self.mode=mode;self.old='synthetic-old-'+uid();self.read=threading.Event()
        self.go=threading.Event();self.early=threading.Event();self.slow=[];self.final='Observed: '+self.old;self.action=[]
    def step(self,req):
        m=req['messages'];last=m[-1]
        self.all_inputs.append((req['model'],last['role'],str(last.get('content',''))[:260]))
        if req['model']=='fixture-helper' and self.mode in ('helper_edit','no_grant'):
            n=self.stages.get('edit',0);self.stages['edit']=n+1
            negative=[{'key':'unapproved-destination'},{'value':'unapproved-value'},{'scope':'different'},{'expected_revision':7}]
            if n==0:
                actual=[v for msg in m if msg['role']=='user' for v in objects(str(msg['content'])) if isinstance(v,dict) and 'instruction' in v and 'origin_event_id' in v]
                assert actual and actual[-1].get('memory_mutation')==(self.change if self.mode=='helper_edit' else None),actual
            if n>0 and (n<=len(negative) or self.mode=='no_grant'):
                raw=json.dumps(last['content']).lower()
                assert any(w in raw for w in ('denied','mismatch','differs','unauthorized','not permitted','no exact','no entrusted','unavailable','no current','superseded')),raw
                if self.mode=='no_grant': self.early.set();return None
            if self.mode=='no_grant':return 'superagent_memory',self.change
            if n<len(negative):return 'superagent_memory',dict(self.change,**negative[n])
            if n==len(negative):return 'superagent_memory',self.change
            if n in (len(negative)+1,len(negative)+2):
                v=payload(m);assert v.get('status')=='forgotten' and v.get('revision')==2,v
                if n==len(negative)+1:return 'superagent_memory',self.change  # lost receipt, same mutation
                return 'superagent_report',dict(kind='helper_result',summary='Authorized exact memory removed.',evidence=[])
            return None
        if req['model']=='fixture-helper':
            if last['role']!='tool':return 'superagent_recall',dict(action='get',source_ref=self.ref)
            v=payload(m)
            if 'source_ref' in v:
                assert v['source_ref']==self.ref and v['revision']==1 and self.old in v['text'],v
                self.read.set();assert self.go.wait(18),'fixture did not release Helper'
                return 'superagent_report',dict(kind='helper_result',summary=self.final,evidence=[self.ref],
                       evidence_refs=[dict(source_ref=self.ref,revision=v['revision'])],user_facing_answer=self.final)
            self.action.append(str(last['content'])[:400]);return None
        if last['role']!='tool':return 'superagent_inbox',dict(action='claim',limit=1)
        if self.mode=='router_first' and self.action==['attempted premature final']:
            raw=json.dumps(last['content']).lower();assert 'delegated item requires its result' in raw,raw
            self.action.append('premature final denied');self.early.set()
            return 'superagent_inbox',dict(action='finish',event_id=self.origin)
        v=payload(m)
        if 'items' in v:
            if not v['items']:return None
            ev=v['items'][0];eid=ev['event_id']
            if ev['kind']=='trigger_result':
                self.slow.append(ev['payload']);assert self.old not in str(ev),ev
                if 'report_id' not in ev['payload'] or not ev['payload']['report_id']:
                    return 'superagent_reply',dict(kind='answer',event_id=eid,text='Source no longer verified.',finish_input=True)
                return 'superagent_reply',dict(kind='answer',event_id=eid,text='See current report.',report_id=ev['payload']['report_id'],finish_input=True)
            if ev['text']=='Please forget only code in owner memory.' and not ev['dispatches']:
                self.origin=eid;self.change=dict(action='forget',scope='owner',source_event_id=eid,expected_revision=1,key='code')
                return 'superagent_assign',dict(action='prepare',event_id=eid,executor_kind='helper',
                      brief='Handle the exact scoped fixture request.',allowed_refs=[self.ref],**({'memory_mutation':self.change} if self.mode=='helper_edit' else {}))
            if ev['text']=='Look up current fixture code.' and not ev['dispatches']:
                self.origin=eid
                return 'superagent_assign',dict(action='prepare',event_id=eid,executor_kind='helper',brief='Read the permitted fixture record.',
                        delivery_mode='user_facing_result',expected_result_type='text',allowed_refs=[self.ref])
            if ev['dispatches']:
                if self.mode=='router_first' and not self.action:
                    self.action.append('attempted premature final')
                    return 'superagent_reply',dict(kind='answer',event_id=eid,text='Premature routing answer.',finish_input=True)
                return 'superagent_inbox',dict(action='finish',event_id=eid)
            return 'superagent_reply',dict(kind='answer',event_id=eid,text='Acknowledged fixture input.',finish_input=True)
        if 'native_call' in v:return 'agent',v['native_call']
        if 'task_message_id' in v:
            if self.mode=='router_first':
                self.action.append('attempted premature final')
                return 'superagent_reply',dict(kind='answer',event_id=self.origin,text='Router final from explicit context.',finish_input=True)
            return 'superagent_inbox',dict(action='finish',event_id=self.origin)
        if v.get('state')=='handled' or 'direction' in v or 'reply_event_id' in v:return 'superagent_inbox',dict(action='claim',limit=1)
        return None


def run(args,b,mode):
    srv=Delivery(mode);t=threading.Thread(target=srv.serve_forever,daemon=True);t.start()
    try:
        db=configure(args,b,srv,maintenance=False)
        def chat(text,**extra):
            eid=uid();call(db,'chat_send',dict(message_id=eid,operation_id=uid(),text=text,**extra));return eid
        def finals(e):return rows(db,"SELECT text,payload,report_id FROM events WHERE reply_to=? AND kind IN ('answer','result_card') ORDER BY seq",e)
        def check(fn):
            def p():
                if srv.errors:raise AssertionError(srv.errors)
                return fn()
            return wait_for(p,15)
        with native(args.host,b):
            check(lambda:call(db,'status',{})['host_ready'])
            source=chat('Record a fixture fact.');check(lambda:finals(source))
            data=call(db,'memory_change',dict(action='put',scope='owner',key='code',category='fact',value=srv.old,
                      source_event_id=source,expected_revision=0,operation_id=uid()))
            srv.ref=data['source_ref']
            if mode in ('helper_edit','no_grant'):
                origin=chat('Please forget only code in owner memory.')
                if mode=='no_grant':
                    check(srv.early.is_set)
                    assert rows(db,"SELECT forgotten,revision FROM k_memory WHERE key='code'")==[(0,1)] and not srv.errors
                    return dict(case=mode,native_helper_received_no_contract=True,unapproved_mutation_rejected=True)
                check(lambda:rows(db,"SELECT id FROM reports WHERE source_event_id=? AND kind='helper_result'",origin))
                assert rows(db,"SELECT forgotten,revision FROM k_memory WHERE scope='owner' AND key='code'")==[(1,2)]
                assert not rows(db,"SELECT key FROM k_memory WHERE key='unapproved-destination'")
                return dict(case=mode,agent='delegated Helper via real Host',out_of_contract_denied=['key','value','scope','revision'],bound_mutation_exact=True,exact_target_forgotten_once=True)
            origin=chat('Look up current fixture code.');check(srv.read.is_set)
            if mode=='router_first':
                try: check(srv.early.is_set)
                except TimeoutError as e:raise AssertionError((srv.action,srv.all_inputs[-12:],srv.errors)) from e
                assert not finals(origin)
            if mode in ('correct','forget'):
                change=chat('Change the fixture fact.',reply_to=origin)
                op=dict(action='forget' if mode=='forget' else 'put',scope='owner',key='code',category='fact',
                        source_event_id=change,expected_revision=1,operation_id=uid())
                if mode=='correct':op['value']='synthetic-new-'+uid()
                call(db,'memory_change',op)
            if mode=='unrelated':
                other=chat('An unrelated inquiry.');check(lambda:finals(other))
            srv.go.set()
            check(lambda:rows(db,"SELECT id FROM executions WHERE origin_event_id=? AND execution_status='completed' AND delivery_status='accepted'",origin))
            if mode in ('direct','unrelated','router_first'):answer=check(lambda:finals(origin))
            else:
                check(lambda:finals(change))
                check(lambda:rows(db,"SELECT id FROM reports WHERE source_event_id=?",origin))
                answer=check(lambda:finals(origin))
                assert len(srv.slow)==1,('corrected evidence must route to Router exactly once',srv.slow)
            time.sleep(.30)
            answer=finals(origin)
            assert len(answer)<=1,(mode,answer)
            if mode in ('direct','unrelated','router_first'):
                assert answer[0][0]==srv.final and json.loads(answer[0][1])['evidence_refs']==[{'source_ref':srv.ref,'revision':1}],answer
            else:assert len(answer)==1 and not any(srv.old in json.dumps(a) for a in answer+[(v,) for v in srv.slow]),(mode,answer,srv.slow)
            assert not srv.errors,srv.errors
            return dict(case=mode,actual_native_execution='completed/accepted',final_count=len(answer),
                        stale_answer_published=False if mode in ('correct','forget') else None,router_wakes=len(srv.slow),
                        boundary='scripted decisions; real Host/Extension/publication')
    finally:srv.go.set();srv.shutdown();srv.server_close();t.join()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    p.add_argument('--case',choices=['all','direct','unrelated','router_first','correct','forget','helper_edit','no_grant'],default='all')
    a=p.parse_args()
    for m in (['direct','unrelated','router_first','correct','forget','helper_edit','no_grant'] if a.case=='all' else [a.case]):
        with tempfile.TemporaryDirectory(prefix='sa-next-delivery-') as d: print(json.dumps(run(a,Path(d),m)),flush=True)
