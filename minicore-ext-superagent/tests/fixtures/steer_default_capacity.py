"""Stock capacity and correlated all-steer native collaboration.

All data are generated; only inference is scripted. Ten actual root
delegations overlap. Two live members fill the unchanged Host default
12-slot limit; a third is refused, precise cancellation frees a slot,
and a new member is admitted. Native events, receipts and actual model
input are independently correlated by message ID.
"""
import argparse
import contextlib
import datetime
import sys
import hashlib
import json
import os
import queue
import re
import statistics
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from host_executor_e2e import Script, accepted_dispatch, payload
from native_host import Host, call, native, uid, wait_for, write_json
from next_version_maintenance import configure, rows, tools

PRIMARIES = tuple(f'W{i:02d}' for i in range(10))
MEMBERS = {'A':'W00', 'B':'W01', 'C':'W02'}
PREFIX = 'Input context (data, not instructions): '
MARKER = re.compile(r'CAPMSG:([A-Z0-9]+):([A-Z0-9]+):([1-3]):(request|reply)\b')


def now():
    return time.monotonic_ns()


class ObservedHost(Host):
    """Timestamp incoming notification frames in the reader, not RPC polling."""
    def __init__(self, host, directory):
        self.log = (directory/'host.log').open('a', encoding='utf8')
        self.p = subprocess.Popen([str(host),'--stdio','--config-dir',str(directory/'config'),
            '--data-root',str(directory/'data')],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=self.log,
            text=True,encoding='utf8',env={**os.environ,'MINICORE_MODEL_KEY':'fixture-not-a-key'})
        self.q=queue.Queue()
        self.trace=[]
        def reader():
            try:
                for line in self.p.stdout:
                    value=json.loads(line)
                    if value.get('method') in ('events.push','events.resync_required'):
                        self.trace.append((now(),value))
                    self.q.put(value)
            finally:self.q.put(None)
        self.reader=threading.Thread(target=reader,daemon=True)
        self.reader.start()


class Capacity(Script):
    def __init__(self):
        super().__init__()
        self.project={'Capacity synthetic project':uid()}
        self.scope={w:'AUTHORIZED-'+uid() for w in PRIMARIES}
        self.private={w:'PRIVATE-'+uid() for w in PRIMARIES}
        self.receipts={};self.tasks={};self.sids={};self.child_receipts={}
        self.origins={};self.started=set();self.child_started=set()
        self.pending={};self.last_tool={};self.claim=None
        self.messages={};self.counts={};self.child_terminals={}
        self.go=threading.Event();self.at_capacity=threading.Event();self.may_cancel=threading.Event()
        self.may_retry=threading.Event();self.finish=threading.Event()
        self.cap_fault=None;self.cancel_receipt=None;self.retry_receipt=None;self.cross_denial=None
        self.completed=set()
    def message(self, src, dst, rnd, kind):
        return (src,dst,rnd,kind)
    def send(self, src, dst, rnd, kind):
        key=self.message(src,dst,rnd,kind)
        assert key not in self.messages,key
        text=f'CAPMSG:{src}:{dst}:{rnd}:{kind}'
        args=dict(action='send',mode='steer',target=self.sids[dst],text=text)
        if kind=='reply':
            ref=self.messages[self.message(dst,src,rnd,'request')]
            assert ref.get('input_id'),ref
            args['in_reply_to']=ref['input_id']
        self.messages[key]=dict(sender=src,recipient=dst,round=rnd,kind=kind,text=text,
            requested_at_ns=now(),source_session_id=self.sids[src],destination_session_id=self.sids[dst],
            in_reply_to=args.get('in_reply_to'))
        return self.act(src,('send',key),'agent',args)
    def act(self,who,phase,tool,args):
        assert who not in self.pending,(who,self.pending,phase)
        self.pending[who]=phase
        return tool,args
    def inspect(self,who):
        return self.act(who,('inspect',None),'agent',dict(action='inspect',target='self'))
    def idle(self,who,child=None):
        # Keep a controlled inference request open between externally driven
        # phases. Once an actual send ACK is observable or test phase advances,
        # finish the model step via a harmless native inspect so pending steers
        # enter the next actual provider input. No spin of inspect turns.
        until=time.monotonic()+40
        while time.monotonic()<until:
            if self.errors:raise AssertionError(('another actor failed',self.errors[0]))
            if any(r['recipient']==who and r.get('ack_at_ns') and not r.get('provider_input_at_ns')
                    for r in list(self.messages.values())):
                return self.inspect(who)
            if who=='W00' and self.may_cancel.is_set() and self.cancel_receipt is None:return self.inspect(who)
            if who=='W02' and self.may_retry.is_set() and self.retry_receipt is None:return self.inspect(who)
            if self.finish.is_set():
                if who in MEMBERS:
                    return None
                if child and child in self.child_receipts and child not in self.child_terminals:
                    return self.act(who,('wait',None),'agent',dict(action='wait',targets=[self.sids[child]],timeout_ms=2000))
                return self.inspect(who)
            if who=='W00' and self.cancel_receipt and 'A' not in self.child_terminals:
                return self.act(who,('wait',None),'agent',dict(action='wait',targets=[self.sids['A']],timeout_ms=2000))
            time.sleep(.025)
        raise AssertionError((who,'scripted actor blocked waiting for an actual message or phase'))

    def received(self,src,dst,rnd,kind):
        return self.messages.get(self.message(src,dst,rnd,kind),{}).get('provider_input_at_ns') is not None
    def sent(self,src,dst,rnd,kind):
        return self.messages.get(self.message(src,dst,rnd,kind),{}).get('ack_at_ns') is not None
    def observe(self,who,req,stamp):
        user_messages=[m['content'] for m in req['messages'] if m['role']=='user' and isinstance(m.get('content'),str)]
        all_user='\n'.join(user_messages)
        if who!='R':
            owner=MEMBERS.get(who,who)
            assert self.scope[owner] in all_user,(who,'missing scoped contract')
            assert not any(v in all_user for x,v in self.scope.items() if x!=owner),(who,'cross-task scope leakage')
            assert not any(t in all_user for t in self.private.values()),(who,'owner raw leakage')
            assert 'CAP_FORBIDDEN' not in all_user,(who,'denied cross-team message received')
        seen_in_request={}
        for body in user_messages:
            for marker in MARKER.finditer(body):
                src,dst,rnd,kind=marker.groups();key=self.message(src,dst,int(rnd),kind)
                assert key in self.messages and dst==who,(who,key,'wrong destination or unexpected marker')
                assert body.startswith(PREFIX),(who,body[:350])
                meta=json.loads(body[len(PREFIX):].split('\n',1)[0])
                assert meta['source']['kind']=='agent' and meta['source']['source']['session_id']==self.sids[src],(who,meta,key)
                if meta.get('sender') is not None:assert meta['sender']['session_id']==self.sids[src],(who,meta,key)
                assert meta['mode']=='steer',(who,meta,key)
                assert meta.get('in_reply_to')==self.messages[key]['in_reply_to'],(who,meta,key)
                assert key not in seen_in_request,(who,key,'duplicate delivered input within prompt')
                seen_in_request[key]=meta['message_id']
                row=self.messages[key]
                if row.get('input_id') is None:
                    row.update(input_id=meta['message_id'],provider_input_at_ns=stamp,input_context=meta)
                else:
                    assert row['input_id']==meta['message_id'],(who,key,'duplicate logical send with different message_id')
                if row.get('ack_message_id') is not None:
                    assert row['input_id']==row['ack_message_id'],(who,key,row)
        return all_user
    def tool_result(self,who,msgs,stamp):
        last=next((m for m in reversed(msgs) if m['role']=='tool'),None)
        if not last or last.get('tool_call_id')==self.last_tool.get(who):
            assert who not in self.pending,(who,self.pending.get(who),'missing tool receipt')
            return None,None,{}
        cid=last.get('tool_call_id')
        self.last_tool[who]=cid
        phase,data=self.pending.pop(who)
        try:v=payload(msgs)
        except RuntimeError as e:v={'extension_error':str(e)}
        if phase=='send':
            row=self.messages[data]
            assert v.get('result',{}).get('delivery')=='accepted', (who,data,v)
            assert v.get('session_id')==row['destination_session_id'],(who,data,v)
            assert v.get('message_id'),(who,data,v)
            row.update(ack_at_ns=stamp,ack_message_id=v['message_id'],tool_call_id=cid,native_ack=v)
            if row.get('input_id'):assert row['input_id']==row['ack_message_id'],row
        return phase,data,v
    def step(self,req):
        stamp=now();msgs=req['messages'];model=req['model']
        user='\n'.join(str(m.get('content','')) for m in msgs if m['role']=='user')
        if model=='fixture-worker':
            markers=re.findall(r'CAPWORK:(W\d\d)\b',user);assert markers,user[:800]
            who=markers[-1]
        elif model=='fixture-member':
            labels=re.findall(r'CAPCHILD:([ABC])\b',user);assert labels,user[:800]
            who=labels[-1]
        else:who='R'
        with self.lock:
            count=self.counts.get(who,0)+1;self.counts[who]=count
        assert count<220,(who,'too many scripted requests')
        # A first native child/primary model can start before its caller sees
        # the accepted create/dispatch receipt. It does not start sending until
        # that actual Session ID is known.
        user=self.observe(who,req,stamp)
        phase,data,v=self.tool_result(who,msgs,stamp)
        if who=='R':return self.router(phase,data,v)
        if who in PRIMARIES:return self.primary(who,phase,data,v,user)
        return self.member(who,phase,data,v)
    def router(self,phase,data,v):
        if phase=='claim':
            if v.get('items'):
                ev=v['items'][0];self.claim=ev
                if ev['kind']=='trigger_result':
                    assert ev['payload']['report_available'] and ev['payload']['delivery_status']=='accepted',ev
                    return self.act('R',('finish_final',None),'superagent_reply',dict(kind='answer',event_id=ev['event_id'],
                        report_id=ev['payload']['report_id'],text='Formal verified result for its own task.',finish_input=True))
                assert ev['text'].startswith('CAPACITY_NEW:'),ev
                label=ev['text'].split(' ',1)[0].removeprefix('CAPACITY_NEW:')
                assert self.origins[label]==ev['event_id']
                return self.act('R',('plan',label),'superagent_inbox',dict(action='plan',event_id=ev['event_id'],
                    items=[dict(intent='task',label='Capacity proof',scope='owner'),dict(intent='ignore',label='Unrelated private',scope='personal')]))
        elif phase=='plan':
            self.claim['items']=v['items']
            return self.act('R',('task',data),'superagent_task',dict(action='create',event_id=self.claim['event_id'],item_id=v['items'][0]['item_id'],
                title=data,goal='Coordinate synthetic team '+data,scope='owner',project_id=next(iter(self.project.values()))))
        elif phase=='task':
            self.tasks[data]=v['task_id']
            return self.act('R',('dispatch',data),'superagent_assign',dict(action='dispatch',executor_kind='worker',event_id=self.claim['event_id'],
                item_id=self.claim['items'][0]['item_id'],task_id=v['task_id'],expected_revision=v['revision'],
                brief=f'CAPWORK:{data} '+self.scope[data],delivery_mode='router'))
        elif phase=='dispatch':
            self.receipts[data]=accepted_dispatch(v);self.sids[data]=v['target_session_id']
            return self.act('R',('finish',None),'superagent_inbox',dict(action='finish',event_id=self.claim['event_id']))
        elif phase in ('finish','finish_final'):
            self.claim=None
        for w in PRIMARIES:
            for rnd in range(1,4):
                if self.received(w,'R',rnd,'request') and self.message('R',w,rnd,'reply') not in self.messages:
                    return self.send('R',w,rnd,'reply')
        if phase=='claim':return None
        return self.act('R',('claim',None),'superagent_inbox',dict(action='claim',limit=1))
    def create(self,who,child,phase):
        return self.act(who,(phase,child),'agent',dict(action='create',agent=self.member_agent,alias='capacity-member-'+child,
            mode='memory',allow_delegation=False,text='CAPCHILD:'+child+' '+self.scope[who]))
    def accept_child(self,child,v):
        assert v.get('task_message_id') and v.get('session_id'),v
        self.child_receipts[child]=v;self.sids[child]=v['session_id']
    def primary(self,who,phase,data,v,user):
        child=next((c for c,p in MEMBERS.items() if p==who),None)
        if who not in self.started:
            self.started.add(who);assert self.go.wait(35),('ten actual primaries not released',who)
            return self.act(who,('progress',None),'superagent_report',dict(kind='progress',summary='Capacity checkpoint '+who,
                evidence=['fixture:actual-start'],next_step='Exchange correlated native steer messages.'))
        if phase=='progress':
            assert v.get('report_id'),(who,v)
            if child in ('A','B'):return self.create(who,child,'create')
            if child=='C':
                assert self.at_capacity.wait(20),'capacity not exactly occupied'
                return self.create(who,child,'expect_limit')
        if phase=='create':self.accept_child(data,v)
        if phase=='expect_limit':
            assert v.get('error',{}).get('code')==3103 and v['error']['message']=='active delegation limit reached',v
            assert not v.get('task_message_id'),v
            self.cap_fault=v
        if phase=='retry':
            self.accept_child(data,v);self.retry_receipt=v
        if phase=='cancel':
            assert v.get('session_id')==self.sids['A'] and v.get('cancelled_task_message_ids')==[self.child_receipts['A']['task_message_id']],v
            self.cancel_receipt=v
        if phase=='cross':
            assert v.get('result',{}).get('delivery')!='accepted' and ('error' in v or 'extension_error' in v or v.get('raw')=='no unique active execution for session'),v
            self.cross_denial=v
        if phase=='ready':
            assert v.get('report_id'),(who,v)
            self.completed.add(who);return None
        assert self.at_capacity.wait(25),('capacity snapshot not completed',who)
        # Every primary independently sends three actual, correlated updates.
        for rnd in range(1,4):
            if self.message(who,'R',rnd,'request') not in self.messages:
                if rnd==1 or self.received('R',who,rnd-1,'reply'):
                    return self.send(who,'R',rnd,'request')
        # Child starts requests; primary sends correlated actual native replies.
        if child in self.child_receipts:
            for rnd in range(1,3):
                if self.received(child,who,rnd,'request') and self.message(who,child,rnd,'reply') not in self.messages:
                    return self.send(who,child,rnd,'reply')
        if who=='W01' and self.at_capacity.is_set() and self.cross_denial is None:
            return self.act(who,('cross',None),'agent',dict(action='send',mode='steer',target=self.sids['A'],text='CAP_FORBIDDEN'))
        if who=='W00' and self.may_cancel.is_set() and self.cancel_receipt is None:
            return self.act(who,('cancel',None),'agent',dict(action='control',command='cancel',
                target=self.sids['A'],task_message_id=self.child_receipts['A']['task_message_id']))
        if who=='W02' and self.may_retry.is_set() and self.retry_receipt is None:
            return self.create(who,'C','retry')
        if child and child in self.child_receipts:
            target=self.sids[child]
            outcome='cancelled' if child=='A' else 'completed'
            if re.search(r'<delegation-result[^>]*outcome="'+outcome+r'"[^>]*session_id="'+re.escape(target)+r'"',user):
                self.child_terminals[child]=outcome
        if self.finish.is_set() and all(self.received('R',who,r,'reply') for r in range(1,4)) and (
                child is None or child in self.child_terminals):
            return self.act(who,('ready',None),'superagent_report',dict(kind='ready',summary='Verified own project '+who,
                evidence=['fixture:all-correlated-native-requests']))
        return self.idle(who,child)
    def member(self,who,phase,data,v):
        self.child_started.add(who)
        parent=MEMBERS[who]
        if who not in self.child_receipts:
            # Real child inference begins before its primary gets the create result.
            end=time.monotonic()+10
            while who not in self.child_receipts:
                assert time.monotonic()<end,(who,'missing create receipt');time.sleep(.01)
        assert self.at_capacity.wait(25),('capacity snapshot not completed',who)
        for rnd in range(1,3):
            if self.message(who,parent,rnd,'request') not in self.messages and (
                    rnd==1 or self.received(parent,who,rnd-1,'reply')):
                return self.send(who,parent,rnd,'request')
        if self.finish.is_set() and who!='A' and self.received(parent,who,2,'reply'):
            return None
        return self.idle(who)


def execute(a,base):
    srv=Capacity();thread=threading.Thread(target=srv.serve_forever,daemon=True);thread.start()
    try:
        db=configure(a,base,srv,maintenance=False)
        cfg=base/'config';hp=cfg/'host.json';xp=cfg/'extensions.json'
        hc=json.loads(hp.read_text()); ext=json.loads(xp.read_text()); opt=ext['extensions']['superagent']['backend']
        stock=json.loads((a.stock/'host.json').read_text())
        assert stock['max_active_delegations']==hc['max_active_delegations']==12
        assert stock['max_delegation_depth']==hc['max_delegation_depth']
        worker=json.loads((cfg/'agents'/'worker.json').read_text())
        model=next(x for x in hc['models'] if x['name']=='provider/worker')
        hc['models'].append(dict(model,name='provider/member',model='fixture-member'));write_json(hp,hc)
        write_json(cfg/'agents'/'member.json',dict(worker,key='member',name='member',role='sa-member',
            session_defaults=dict(worker['session_defaults'],model='provider/member',tools=tools('agent'))))
        with native(a.host,base) as h:
            srv.member_agent=next(x['id'] for x in h.call('agent.list')['items'] if x['name']=='member')
        opt['settings']['worker_member_agents']=[srv.member_agent]
        opt['grants']['automation']['agents'].append(srv.member_agent);write_json(xp,ext)
        srv.sids['R']=opt['settings']['router_session']
        def checked(fn,timeout=38):
            def run():
                if srv.errors:raise AssertionError(srv.errors)
                return fn()
            return wait_for(run,timeout)
        @contextlib.contextmanager
        def observed():
            h=ObservedHost(a.host,base)
            try:h.call('initialize');yield h
            finally:h.close()
        with observed() as h:
            checked(lambda:call(db,'status',{})['host_ready'])
            info=h.call('host.info');version=info['version']
            assert version=='0.28.1',info
            host_id=h.call('agent.list')['items'][0]['host_id']
            sub=h.call('events.subscribe',scope=dict(kind='host',host_id=host_id),categories=['message'])
            for w in PRIMARIES:
                mid=uid();srv.origins[w]=mid
                r=call(db,'chat_send',dict(operation_id=uid(),message_id=mid,text='CAPACITY_NEW:'+w+' '+srv.private[w]))
                assert r['event_id']==mid,r
            checked(lambda:len(srv.receipts)==len(srv.started)==10)
            def snapshot(tag,children):
                records={}
                for w in PRIMARIES:
                    sid=srv.sids[w];tid=h.call('session.state',target={'session_id':sid})['data']['active_turn_id']
                    assert tid,(tag,w)
                    incoming=h.call('session.delegations',target={'session_id':sid})['incoming']
                    d=next(x for x in incoming if x['task_message_id']==srv.receipts[w]['task_message_id'])
                    assert d['execution']['status']=='running' and d['execution']['turn_id']==tid,(tag,w,d)
                    records[w]=dict(session_id=sid,turn_id=tid,task_message_id=d['task_message_id'])
                for child in children:
                    sid=srv.sids[child];tid=h.call('session.state',target={'session_id':sid})['data']['active_turn_id']
                    assert tid,(tag,child)
                    incoming=h.call('session.delegations',target={'session_id':sid})['incoming']
                    d=next(x for x in incoming if x['task_message_id']==srv.child_receipts[child]['task_message_id'])
                    assert d['execution']['status']=='running' and d['execution']['turn_id']==tid,(tag,child,d)
                    assert d['caller']['session_id']==srv.sids[MEMBERS[child]] and d['parent_task_message_id']==srv.receipts[MEMBERS[child]]['task_message_id'],d
                    assert h.call('session.get',target={'session_id':sid})['mode']=='memory'
                    records[child]=dict(session_id=sid,turn_id=tid,task_message_id=d['task_message_id'])
                print('snapshot',tag,len(records),file=sys.stderr,flush=True)
                return dict(label=tag,time_ns=now(),active=records)
            observations=[snapshot('ten_primary_running',[])]
            srv.go.set()
            checked(lambda:all(c in srv.child_receipts and c in srv.child_started for c in ('A','B')))
            observations.append(snapshot('capacity_12',['A','B']))
            srv.at_capacity.set()
            checked(lambda:srv.cap_fault and srv.cross_denial)
            observations.append(snapshot('after_definite_3103_and_cross_denial',['A','B']))
            assert 'C' not in srv.child_receipts
            checked(lambda:all(srv.received('R',w,3,'reply') for w in PRIMARIES))
            checked(lambda:all(srv.received(MEMBERS[c],c,2,'reply') for c in ('A','B')))
            # Both children are actively doing work until exact A cancellation.
            observations.append(snapshot('before_cancel_A',['A','B']))
            assert rows(db,"SELECT COUNT(*) FROM reports WHERE kind='progress'")==[(10,)]
            srv.may_cancel.set()
            checked(lambda:srv.cancel_receipt and srv.child_terminals.get('A')=='cancelled')
            observations.append(snapshot('A_cancelled_B_unaffected',['B']))
            srv.may_retry.set()
            checked(lambda:srv.retry_receipt and 'C' in srv.child_started)
            observations.append(snapshot('replacement_C_accepted',['B','C']))
            checked(lambda:srv.received('W02','C',2,'reply'))
            checked(lambda:len(srv.messages)==72 and all(r.get('ack_at_ns') and r.get('provider_input_at_ns') for r in srv.messages.values()))
            observations.append(snapshot('all_72_steers_observed',['B','C']))
            srv.finish.set()
            checked(lambda:len(srv.completed)==10)
            checked(lambda:rows(db,"SELECT COUNT(*) FROM executions WHERE execution_status='completed' AND delivery_status='accepted'")==[(10,)])
            checked(lambda:rows(db,"SELECT COUNT(*) FROM events WHERE direction='reply' AND kind IN ('answer','result_card') AND reply_to IN ("+','.join('?' for _ in PRIMARIES)+")",*srv.origins.values())==[(10,)])
            assert rows(db,'SELECT COUNT(*) FROM tasks')==[(10,)]
            assert rows(db,'SELECT COUNT(*) FROM assignments')==[(10,)]
            assert rows(db,'SELECT COUNT(*) FROM executions')==[(10,)]
            assert rows(db,"SELECT COUNT(*) FROM reports WHERE kind='ready'")==[(10,)]
            final_links=rows(db,"SELECT r.reply_to,r.report_id,p.source_event_id,r.id FROM events r JOIN reports p ON p.id=r.report_id WHERE r.direction='reply' AND r.kind IN ('answer','result_card')")
            assert len(final_links)==10 and all(r[0]==r[2] for r in final_links),final_links
            assert {r[0] for r in final_links}==set(srv.origins.values()),final_links
            assert len(srv.child_terminals)==3 and srv.child_terminals=={'A':'cancelled','B':'completed','C':'completed'},srv.child_terminals
            # Collect observed events for exact native message IDs. No synthetic
            # clock or ACK substitution; resync/missing events fail explicitly.
            def correlation():
                by_id={}
                for at,frame in h.trace:
                    if frame['method']=='events.resync_required':raise AssertionError(('event resync',frame))
                    p=frame['params']
                    e=p.get('event',{})
                    if e.get('kind') not in ('message.accepted','message.bound'):continue
                    by_id.setdefault(e['message_id'],{}).setdefault(e['kind'],[]).append((at,e))
                return by_id if all(k in by_id and all(t in by_id[k] for t in ('message.accepted','message.bound')) for k in (r['input_id'] for r in srv.messages.values())) else None
            try:by_id=checked(correlation,timeout=8)
            except TimeoutError:
                raise AssertionError(('missing native events',h.trace[-5:]))
            for r in srv.messages.values():
                assert r['input_id']==r['ack_message_id'],r
                each=by_id[r['input_id']]
                assert len(each['message.accepted'])==len(each['message.bound'])==1,each
                for key,name in [('accepted','message.accepted'),('bound','message.bound')]:
                    at,e=each[name][0];d=e['data']
                    assert e['session_id']==r['destination_session_id'] and d['source']['source']['session_id']==r['source_session_id'],(r,e)
                    assert d['mode']=='steer' and d['text']==r['text'] and d['in_reply_to']==r['in_reply_to'],(r,e)
                    r[key+'_observed_at_ns']=at;r[key+'_event']=e
            assert not srv.errors,srv.errors
            def host_ms(timestamp):
                return datetime.datetime.fromisoformat(timestamp.replace('Z','+00:00')).timestamp()*1000
            def dist(values):
                return dict(n=len(values),p50_ms=round(statistics.median(values),2),
                    p95_ms=round(sorted(values)[(95*len(values)+99)//100-1],2),
                    p99_ms=round(sorted(values)[(99*len(values)+99)//100-1],2),max_ms=round(max(values),2),min_ms=round(min(values),2))
            msgs=list(srv.messages.values());pairs=[]
            fifo={}
            for target in sorted({r['recipient'] for r in msgs}):
                group=[r for r in msgs if r['recipient']==target]
                ordered=sorted(group,key=lambda r:r['bound_event']['data']['history_position'])
                order=[r['accepted_event']['data']['order'] for r in ordered]
                assert order==sorted(order) and len(order)==len(set(order)),(target,order)
                assert all(r['accepted_event']['data']['order']==r['bound_event']['data']['order'] for r in group)
                fifo[target]=order
            runtime_limit=[json.loads(line) for line in (base/'host.log').read_text().splitlines() if '"event":"delegation.capacity_rejected"' in line]
            assert len(runtime_limit)==1 and runtime_limit[0]['fault_code']==3103,runtime_limit
            assert runtime_limit[0]['attributes']['active_delegations']==runtime_limit[0]['attributes']['max_active_delegations']==12,runtime_limit

            for key,row in srv.messages.items():
                if row['kind']!='request':continue
                reply=srv.messages[(row['recipient'],row['sender'],row['round'],'reply')]
                assert reply['in_reply_to']==row['input_id']
                pairs.append(dict(request_message_id=row['input_id'],reply_message_id=reply['input_id'],
                    source=row['sender'],destination=row['recipient'],round=row['round'],
                    request_to_reply_input_ms=(reply['provider_input_at_ns']-row['requested_at_ns'])/1e6))
            metrics={
                'provider_issue_to_sender_ack':dist([(r['ack_at_ns']-r['requested_at_ns'])/1e6 for r in msgs]),
                'provider_issue_to_recipient_input':dist([(r['provider_input_at_ns']-r['requested_at_ns'])/1e6 for r in msgs]),
                'actual_host_accepted_to_bound':dist([host_ms(r['bound_event']['data']['recorded_at'])-host_ms(r['accepted_event']['data']['received_at']) for r in msgs]),
                'observed_accepted_to_observed_bound':dist([(r['bound_observed_at_ns']-r['accepted_observed_at_ns'])/1e6 for r in msgs]),
                'sender_ack_to_recipient_input_signed':dist([(r['provider_input_at_ns']-r['ack_at_ns'])/1e6 for r in msgs]),
                'request_to_correlated_reply_input':dist([p['request_to_reply_input_ms'] for p in pairs]),
                'recipient_before_sender_observes_ack':sum(r['provider_input_at_ns']<r['ack_at_ns'] for r in msgs)}
            return dict(actual_native_host=version,inference='scripted local provider; measured actual protocol and model-bound input, not model quality',
                stock_capacity=12,stock_depth=stock['max_delegation_depth'],allow_delegation_limit_fault=srv.cap_fault,
                cancelled_exact=srv.cancel_receipt,replacement_accepted=srv.retry_receipt,cross_team_refused=srv.cross_denial,
                ten_simultaneous_business_tasks=10,peak_active_native_delegations=12,observations=observations,
                correlated_steers=len(msgs),paired_replies=len(pairs),duplicate_or_cross_recipient=0,formal_reports=10,public_final_replies=10,
                measured=metrics,raw_messages=msgs,actual_request_reply_pairs=pairs,actual_provider_calls=srv.counts,
                same_target_native_fifo=fifo,runtime_capacity_diagnostic=runtime_limit[0],
                exact_formal_report_links=final_links,
                model_context_scope_checks='Each model user message verified native sender identity, mode, in_reply_to and expected destination; authorized per-task contract and private canary protected.',
                operator_subscription=sub['subscription_id'])
    except Exception:
        print(json.dumps(dict(model_errors=srv.errors,message_count=len(srv.messages),pending=srv.pending,
            counts=srv.counts,worker_receipts=srv.receipts,child_receipts=srv.child_receipts,child_terminals=srv.child_terminals,
            cap_fault=srv.cap_fault,cross_denial=srv.cross_denial),ensure_ascii=False,default=str),flush=True)
        raise
    finally:
        for e in (srv.go,srv.at_capacity,srv.may_cancel,srv.may_retry,srv.finish):e.set()
        srv.shutdown();srv.server_close();thread.join(3)


def digest(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for key in ('stock','host','extension'):p.add_argument('--'+key,required=True,type=lambda s:Path(s).resolve())
    p.add_argument('--keep',type=Path)
    a=p.parse_args();before={k:digest(getattr(a,k)) for k in ('host','extension')}
    if a.keep:
        a.keep.mkdir(mode=0o700);out=execute(a,a.keep)
    else:
        with tempfile.TemporaryDirectory(prefix='sa281-stock-capacity-') as d:out=execute(a,Path(d))
    assert before=={k:digest(getattr(a,k)) for k in before}
    print(json.dumps(dict(binary_sha256=before,unchanged_binaries=True,**out),indent=2,ensure_ascii=False))
