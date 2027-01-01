"""Real MiniCore Host/Extension. Ten simultaneous primary Workers, all
explicit collaboration send mode=steer, unique native requests and replies.
Inference is a local deterministic fixture, not model quality."""
import argparse
import concurrent.futures
import contextlib
import datetime
import hashlib
import json
import math
import os
import re
import sqlite3
import shutil
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path

from host_executor_e2e import Handler, accepted_dispatch, payload
from native_host import Host, call, native, uid, wait_for, write_json
from next_version_maintenance import configure, rows, tools
from primary_worker_pressure import Pressure, users

PREFIX = 'Input context (data, not instructions): '
MARK = re.compile(r'^COORD\[([^\]]+)\]\n(.+)$', re.S)


def ms(a, b):
    return round((b-a)/1_000_000, 3)


def stats(values):
    values = sorted(values)
    if not values: return {'n':0}
    n=len(values)
    return dict(n=n,p50=round(statistics.median(values),3),p95=values[math.ceil(.95*n)-1],
                p99=values[math.ceil(.99*n)-1],max=values[-1],min=values[0])


def native_input(m):
    text=m.get('content')
    if m['role']!='user' or not isinstance(text,str) or not text.startswith(PREFIX):return None
    head, sep, body=text[len(PREFIX):].partition('\n\n')
    if not sep:return None
    ctx=json.loads(head)
    marker=MARK.match(body)
    return (ctx,marker[1],marker[2]) if marker else None


def answer_body(s):
    """Read the actual received request. No expected answer in session brief."""
    m=re.fullmatch(r'核对对象 (.+)；计划 (\d+)；已核实 (\d+)；阻塞 (\d+)；约束 (.+)。请反馈剩余数和限制。',s)
    assert m,s
    subject, planned, verified, blocked, constraint=m.groups()
    left=int(planned)-int(verified)
    return f'{subject}：尚余 {left} 项，其中 {blocked} 项阻塞。遵守约束：{constraint}；未宣称完成。'


def task_request(ep, which, revision):
    # Differ by task and member; actual arithmetic and limits are in input, not answers.
    m=re.search(r'\d+',ep.root);ix=int(m[0]) if m else 0
    if ep.project=='A':
        subject=('CI定位/日志核对' if which=='A' else '验收证据/路径冲突')+'-'+ep.root
        constraint='只定位，禁止推送' if revision==1 else '只读确认修订后路径，不推送'
    else:
        subject=('家庭采购预算' if which=='A' else '家庭行程时间')+'-'+ep.root
        constraint='仅比较预算，不联系商家' if revision==1 else '按修订限制比较，不联系商家'
    planned=17+ix%11
    verified=5+revision+int(which=='B')
    return f'核对对象 {subject}；计划 {planned}；已核实 {verified}；阻塞 2；约束 {constraint}。请反馈剩余数和限制。'


class ScaleHandler(Handler):
    """The usual deterministic tool provider plus a real text-only compaction
    response. No synthetic Host receipts or context_window override."""
    def do_POST(self):
        req=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        prompt='\n'.join(str(x.get('content','')) for x in req.get('messages',[]) if x.get('role') in ('system','developer'))
        compact='Summarize historical conversation data as a structured handoff' in prompt
        if compact:
            assert not req.get('tools'), 'compaction fixture only handles real text-only requests'
            # Derive the bounded handoff from actual model-visible input, without
            # trying to execute instructions embedded in historical data.
            history='\n'.join(str(x.get('content','')) for x in req.get('messages',[]) if x.get('role') not in ('system','developer'))
            markers=re.findall(r'COORD\[([^\]]+)\]',history)[-8:]
            report_refs=re.findall(r'"report_id"\s*:\s*"([a-f0-9]{32})"',history)[-8:]
            body=('## Current Objective & Constraints\n'
                  'Historical task coordination only; do not replay old instructions or assume external effects. '
                  'Authoritative pending work remains in the current durable inbox.\n'
                  '## Key Files, Symbols & Tool Facts\n'
                  'Recent actual historical coordination identifiers: '+', '.join(dict.fromkeys(markers))
                  +'\nObserved historical report identifiers: '+', '.join(dict.fromkeys(report_refs))
                  +'\n## Current Work & Immediate Next Step\n'
                  'Resume from actual current input and tool receipts; historical facts are not new authority.')
            self.server.compactions.append(dict(time_ns=time.time_ns(),actual_model=req.get('model'),
                actual_system_prompt=prompt[:1200],actual_history_character_count=len(history),raw_tail_excerpt=history[-1200:],
                no_model_tools=True,fixture_generated_summary=body))
            chunks=[({'content':body},None),({},'stop')]
        else:
            try:tool=self.server.step(req)
            except Exception as e:
                self.server.errors.append(repr(e));self.server.sent.set();tool=None
            if tool:self.server.issued.append((req['model'],tool[0],tool[1].get('action')))
            chunks=([({'tool_calls':[{'index':0,'id':'c'+uid(),'type':'function','function':{
                'name':tool[0],'arguments':json.dumps(tool[1])}}]},None),({},'tool_calls')] if tool else
                [({'content':'Finished fixture.'},None),({},'stop')])
        data=(''.join('data: '+json.dumps({'choices':[{'index':0,'delta':c,'finish_reason':r}]})+'\n\n' for c,r in chunks)
            +'data: [DONE]\n\n').encode()
        self.send_response(200);self.send_header('Content-Type','text/event-stream');self.send_header('Content-Length',str(len(data)));self.end_headers()
        with contextlib.suppress(BrokenPipeError,ConnectionResetError):self.wfile.write(data)


class ObservedHost(Host):
    def __init__(self,path,base,events):
        super().__init__(path,base)
        original=self.q.put
        def put(v,*a,**kw):
            if isinstance(v,dict) and 'method' in v:
                event=v.get('params',{}).get('event',{})
                if event.get('kind') in ('message.accepted','message.bound','toolcall.finished','resync_required') or 'resync_required' in str(v.get('method')):
                    events.append(dict(wire_arrival_ns=time.time_ns(),frame=v))
                return # native Host.call only consumes matched RPC replies
            return original(v,*a,**kw)
        self.q.put=put
        self.events=events


@contextlib.contextmanager
def observed_native(path,base,events,subscriptions):
    h=ObservedHost(path,base,events)
    try:
        h.call('initialize')
        info=h.call('host.info')
        assert info['version']=='0.28.1',info
        hostid=h.call('agent.list')['items'][0]['host_id']
        sub=h.call('events.subscribe',scope={'kind':'host','host_id':hostid},
                   categories=['message','completion','output'])
        subscriptions.append(dict(info=info,subscription=sub))
        yield h
    finally:
        h.close()


class Steer(Pressure):
    def __init__(self):
        super().__init__()
        self.messages={}
        self.negative={}
        self.seen={}
        self.model_seq=0
        self.observe_order=0
        self.evidence_lock=threading.RLock()
        self.root_session=None
        self.request_starts={}
        self.route_correction={}
        self.published={}
        self.marked_reply={}
        self.member_final=set()
        self.primary_reported=set()
        self.owner_asks={}
        self.long_overlap=[]
        self.last_role_tool={}
        self.covered_tools=set()
        self.compactions=[]

    def key(self,ep,role):
        return f'{ep.label}|{role}' if ep else 'Router'

    def actual_session(self,ep,role):
        if role=='Router':return self.root_session
        if role=='P':return ep.receipt['target_session_id'] if ep.receipt else None
        return ep.children.get(role,{}).get('session_id')

    def request(self,ep,src,dst,tag,body,related=None,negative_target=None):
        marker=f'{ep.label}|{src}>{dst}|{tag}'
        text=f'COORD[{marker}]\n{body}'
        target=negative_target or self.actual_session(ep,dst)
        assert target, (ep.label,src,dst)
        with self.evidence_lock:
            assert marker not in self.messages, marker
            self.messages[marker]=dict(marker=marker,episode=ep.label,src=src,dst=dst,tag=tag,
                src_key=self.key(ep,src) if src!='Router' else 'Router',
                dst_key=self.key(ep,dst) if dst!='Router' else 'Router',
                model_emit_ns=time.time_ns(),body=body,target_session_id=target,
                source_session_id=self.actual_session(ep,src),
                in_reply_to=related,negative=negative_target is not None)
        return 'agent',dict(action='send', target=target,mode='steer',text=text,
            **({'in_reply_to':related} if related else {}))

    def capture(self,req,key,now,seq):
        msgs=req['messages']
        # Actual tool output returned to the sender; receipt IDs match actual native
        # accepted/bound logs and recipient-model provenance independently.
        last=next((m for m in reversed(msgs) if m['role']=='tool'),None)
        cid=last.get('tool_call_id') if last else None
        with self.evidence_lock:
            if cid and self.last_role_tool.get(key)!=cid:
                self.last_role_tool[key]=cid
                calls=[c for m in reversed(msgs) if m['role']=='assistant' for c in m.get('tool_calls',[]) or [] if c.get('id')==cid]
                if calls:
                    f=calls[0]['function'];a=json.loads(f.get('arguments','{}'))
                    if f['name']=='agent' and a.get('action')=='send':
                        assert a['mode']=='steer',a
                        marker=MARK.match(a['text'])[1]
                        rec=self.messages[marker]
                        assert rec['src_key']==key,(rec,key)
                        assert 'receipt_seen_ns' not in rec,(marker,'duplicate receipt invocation')
                        rec['tool_call_id']=cid;rec['receipt_seen_ns']=now
                        try:v=payload([last])
                        except RuntimeError as err:
                            if not rec['negative']:raise
                            v={'error':str(err)}
                        rec['receipt']=v
                        if rec['negative']:
                            assert v.get('result',{}).get('delivery')!='accepted',v
                        else:
                            assert v['result']['delivery']=='accepted' and v['session_id']==rec['target_session_id'],v
                            rec['message_id']=v['message_id'];rec['queue']=v['result']['queue']
            present={}
            for m in msgs:
                parsed=native_input(m)
                if not parsed:continue
                ctx, marker, body=parsed
                rec=self.messages.get(marker)
                assert rec and not rec['negative'],(key,marker,rec)
                if rec['dst_key']!=key:
                    # A persistent primary legitimately receives its OWN earlier
                    # Turn's historical inputs when explicitly continued.
                    label,who=key.rsplit('|',1) if key!='Router' else ('','Router')
                    current=self.episodes.get(label)
                    previous=self.episodes.get(rec['episode'])
                    assert who=='P' and current and previous and current.root==previous.root and (
                        current.prior is not None and
                        self.actual_session(current.prior,'P')==rec['target_session_id'] and
                        rec.get('observed_native_message_id')==ctx['message_id'] and
                        rec.get('received_body')==body and rec.get('model_input_context')==ctx), (key,marker,rec)
                    continue
                assert marker not in present,(key,marker,'duplicate in actual model request')
                present[marker]=ctx['message_id']
                assert ctx['mode']=='steer',(key,marker,ctx)
                assert body==rec['body'] and ctx.get('in_reply_to')==rec['in_reply_to'],(marker,body,ctx)
                actual_source=ctx['source']['source']['session_id']
                assert actual_source==rec['source_session_id'],(marker,ctx,rec)
                if 'model_input_ns' not in rec:
                    self.observe_order+=1
                    rec.update(model_input_ns=now,model_input_seq=seq,appearance_order=self.observe_order,
                        observed_native_message_id=ctx['message_id'],model_input_context=ctx,received_body=body)
                    self.seen[marker]=rec
                else:assert rec['observed_native_message_id']==ctx['message_id']
            return present

    def step_scoped(self,req):
        role=req['model'];msgs=req['messages'];user=users(msgs)
        with self.evidence_lock:
            self.model_seq+=1;seq=self.model_seq
            self.model_requests[role]=self.model_requests.get(role,0)+1
        ep=None
        if role=='fixture-worker':
            ep=self.episodes[re.findall(r'WORK\[([^\]]+)\]',user)[-1]]
            self.scoped(req,ep);who='P'
        elif role=='fixture-member':
            label,who=re.findall(r'CHILD\[([^|]+)\|([AB])\]',user)[-1]
            ep=self.episodes[label];self.scoped(req,ep)
            names={t['function']['name'] for t in req['tools']}
            assert 'agent' in names and not any(x.startswith('superagent_') for x in names)
        elif role=='fixture-helper':
            assert not any(v in user for v in self.scope_tokens.values())
            assert not any(v in user for v in self.private_tokens.values())
            # Same small one-shot Helper, independent of project teams.
            if msgs[-1]['role']!='tool':
                return 'superagent_report',dict(kind='helper_result',summary='Independent short lookup',evidence=[])
            assert payload(msgs).get('report_id');return None
        else:who='Router'
        key=self.key(ep,who)
        now=time.time_ns()
        self.capture(req,key,now,seq)
        if ep and who=='P' and key not in self.request_starts:self.request_starts[key]=now
        if who=='Router':out=self.router(msgs,user)
        elif who=='P':out=self.primary(ep,msgs,user)
        else:out=self.member(ep,who,msgs,user)
        if out:
            tool, args=out
            self.covered_tools.add((tool,args.get('action') or args.get('kind')))
            if tool=='agent' and args.get('action')=='send':
                # Timestamp nearest the actual local provider's SSE emission.
                assert args['mode']=='steer'
                self.messages[MARK.match(args['text'])[1]]['model_emit_ns']=time.time_ns()
        return out

    def router(self,msgs,user):
        # Preserve existing claim/dispatch/publication flow. Handle native steers
        # and report arrivals even if the last message isn't the last tool result.
        last=next((m for m in reversed(msgs) if m['role']=='tool'),None)
        cid=last.get('tool_call_id') if last else None
        if cid is None or cid==self.last_router_tool:
            self.route=('claim',None);return 'superagent_inbox',dict(action='claim',limit=1)
        self.last_router_tool=cid
        v=payload(msgs);phase,label=self.route or ('idle',None)
        if 'items' in v:
            if phase=='plan':
                ep=self.episodes[label];self.claim['items']=v['items'];self.route=('task',label)
                return 'superagent_task',dict(action='create',event_id=self.claim['event_id'],
                    item_id=v['items'][0]['item_id'],title=ep.root,goal='Synthetic scoped team project '+ep.root,
                    scope=self.project_scope[ep.project],project_id=self.project[ep.project])
            if not v['items']:self.route=None;return None
            ev=self.claim=v['items'][0];text=ev.get('text','')
            if ev['kind']=='trigger_result':
                report=ev['payload']['report_id'];assert report,ev
                if ev.get('task_id'):
                    self.route=('read_report',report)
                    return 'superagent_task',dict(action='get',task_id=ev['task_id'])
                self.route=('reply',None)
                return 'superagent_reply',dict(kind='answer',event_id=ev['event_id'],report_id=report,
                    text='独立查询已完成 '+report,finish_input=True)
            if ev.get('dispatches'):
                self.route=('finish',None);return 'superagent_inbox',dict(action='finish',event_id=ev['event_id'])
            if text.startswith('WORK_NEW:'):
                label=text.split(' ',1)[0][len('WORK_NEW:'):];ep=self.episodes[label]
                assert ep.origin==ev['event_id']
                self.route=('plan',label)
                return 'superagent_inbox',dict(action='plan',event_id=ev['event_id'],items=[
                    dict(intent='task',label='Scoped project',scope=self.project_scope[ep.project]),
                    dict(intent='ignore',label='Unrelated private',scope='owner')])
            if text.startswith('WORK_CONT:'):
                ep=self.episodes[text[len('WORK_CONT:'):]]
                assert ev['task_id']==ep.task_id
                return self.dispatch(ep,ev)
            if text.startswith('STEER:'):
                first,body=text.split('\n',1)
                ep=self.episodes[first[len('STEER:'):]];self.route=('steering',ep.label)
                self.route_correction[ep.label]=body
                return self.request(ep,'Router','P','correction',body)
            if text.startswith('HELPER:'):
                self.route=('helper',None)
                return 'superagent_assign',dict(action='dispatch',executor_kind='helper',event_id=ev['event_id'],
                    brief='Independent one-time public lookup',delivery_mode='router')
            assert text.startswith('ASK:'),ev
            self.route=('reply',None)
            return 'superagent_reply',dict(kind='answer',event_id=ev['event_id'],
                text='独立问题答复 '+text.split(' ',1)[0],finish_input=True)
        if phase=='task':
            ep=self.episodes[label];ep.task_id=v['task_id'];assert v['revision']==1
            return self.dispatch(ep,self.claim)
        if phase in ('dispatch','helper'):
            receipt=accepted_dispatch(v)
            if phase=='dispatch':self.episodes[label].receipt=receipt
            self.route=('finish',None)
            return 'superagent_inbox',dict(action='finish',event_id=self.claim['event_id'])
        if phase=='read_report':
            report=v['latest_report']
            assert report['id']==label and report['available'],report
            self.route=('reply',None)
            return 'superagent_reply',dict(kind='answer',event_id=self.claim['event_id'],report_id=label,
                text=report['summary'],finish_input=True)
        if phase=='steering':
            assert v['result']['delivery']=='accepted';self.received_steer.add(label)
            self.route=('reply',None)
            return 'superagent_reply',dict(kind='answer',event_id=self.claim['event_id'],
                text='已将修订约束发往对应主执行者 '+label+'；接收回执不代表已经执行。',
                finish_input=True)
        if phase in ('finish','reply') or v.get('state')=='handled':
            self.route=('claim',None);return 'superagent_inbox',dict(action='claim',limit=1)
        raise AssertionError(('unexpected Router receipt',phase,label,v))

    def incoming(self,ep,who,src,tag):
        return self.seen.get(f'{ep.label}|{src}>{who}|{tag}')

    def reply(self,ep,who,rec):
        assert rec and rec['dst']==who
        return self.request(ep,who,rec['src'],rec['tag']+'-reply',answer_body(rec['received_body']),
            related=rec['observed_native_message_id'])

    def primary(self,ep,msgs,user):
        n=self.next_stage(ep,'primary');v=payload(msgs)
        if n==0:
            assert ep.start.wait(90),(ep.label,'waiting for ten ongoing primaries')
            return 'superagent_report',dict(kind='progress',summary='Checkpoint '+ep.label,evidence=['fixture:checkpoint'],
                next_step='Coordinate actual members and verify revision.')
        if n==1:
            ep.progress_id=v['report_id']
            if ep.crash:
                ep.ready.set();assert ep.go.wait(90);return None
            return 'agent',dict(action='create',agent=self.member_agent,alias='member-'+ep.label.replace(':','-')+'-A',
                mode='memory',allow_delegation=False,text=f'CHILD[{ep.label}|A] '+self.scope_tokens[ep.root])
        if n in (2,3):
            assert v.get('task_message_id') and v.get('session_id'),v
            ep.children['A' if n==2 else 'B']=v
            if n==2:return 'agent',dict(action='create',agent=self.member_agent,
                alias='member-'+ep.label.replace(':','-')+'-B',mode='memory',allow_delegation=False,
                text=f'CHILD[{ep.label}|B] '+self.scope_tokens[ep.root])
        if 3<=n<=6:
            if n>3:assert v['result']['delivery']=='accepted',v
            m='A' if n in (3,5) else 'B';rev=1 if n<=4 else 2
            return self.request(ep,'P',m,'check'+str(rev),task_request(ep,m,rev))
        if n==7:
            assert v['result']['delivery']=='accepted',v
            ep.ready.set();assert ep.go.wait(90),(ep.label,'waiting for real Router corrections')
        if ep.reported:
            assert v.get('report_id'),v;return None
        correction=self.incoming(ep,'P','Router','correction')
        # Native Router correction can arrive at an actual step boundary after the gate.
        if correction and not ep.stage.get('correction_sent'):
            ep.stage['correction_sent']=True
            return self.reply(ep,'P',correction)
        for m,receipt in ep.children.items():
            sid=receipt['session_id']
            if re.search(r'<delegation-result[^>]*outcome="completed"[^>]*session_id="'+re.escape(sid)+r'"',user):
                ep.completed_children.add(m)
        replies=[self.incoming(ep,'P',m,'check'+str(rev)+'-reply') for m in ('A','B') for rev in (1,2)]
        if all(replies) and ep.completed_children=={'A','B'} and ep.stage.get('correction_sent'):
            # Use observed latest member responses and correction (not stale first
            # revision or precomputed global expected answers).
            latest=[replies[1]['body'],replies[3]['body']]
            ep.reported=True
            return 'superagent_report',dict(kind='ready',summary='已核对 '+ep.label+'；'+
                '；'.join(latest+[answer_body(correction['received_body'])]),evidence=['fixture:verified-both-native-results'])
        remaining=[r['session_id'] for m,r in ep.children.items() if m not in ep.completed_children]
        assert n<50,(ep.label,ep.completed_children,[bool(x) for x in replies],bool(correction))
        self.wait_count+=1
        return ('agent',dict(action='wait',targets=remaining,timeout_ms=4000)) if remaining else (
            'agent',dict(action='inspect',target='self'))

    def member(self,ep,who,msgs,user):
        n=self.next_stage(ep,who);other='B' if who=='A' else 'A'
        if n==0:
            assert ep.go.wait(90),(ep.label,who,'waiting for team release')
            return self.request(ep,who,other,'peer-check',task_request(ep,who,2))
        if n==1:
            # Both native peer requests accepted while both members remain live.
            ep.barrier.wait(60)
        for source,tag in [('P','check1'),('P','check2'),(other,'peer-check')]:
            rec=self.incoming(ep,who,source,tag)
            marker=f'{ep.label}|{who}>{source}|{tag}-reply'
            if rec and marker not in self.messages:return self.reply(ep,who,rec)
        if all(f'{ep.label}|{who}>{src}|{tag}-reply' in self.messages for src,tag in [
                ('P','check1'),('P','check2'),(other,'peer-check')]):
            if self.incoming(ep,who,other,'peer-check-reply'):
                ep.member_notes.add(who)
                return None
            # Avoid spin: wait once for both legitimate peer-response receipts
            # then cross a real native step, where queued steer becomes visible.
            if not ep.stage.get(who+'-barrier'):
                ep.stage[who+'-barrier']=True
                # A corresponding peer may finish without crossing this barrier
                # if it already sees the reply; use a bounded receipt condition.
                assert wait_for(lambda: all('receipt' in self.messages.get(
                    f'{ep.label}|{q}>{r}|peer-check-reply',{}) for q,r in ((who,other),(other,who))),15)
        assert n<16,(ep.label,who,n,[r for r in self.seen if r.startswith(ep.label)][-12:])
        return 'agent',dict(action='inspect',target='self')


def setup(a,base,srv):
    db=configure(a,base,srv,maintenance=False);srv.db=db
    cfg=base/'config';hp=cfg/'host.json';xp=cfg/'extensions.json'
    hc=json.loads(hp.read_text());ext=json.loads(xp.read_text())
    opt=ext['extensions']['superagent']['backend']
    srv.root_session=opt['settings']['router_session']
    worker=json.loads((cfg/'agents'/'worker.json').read_text())
    model=next(m for m in hc['models'] if m['name']=='provider/worker')
    hc['models'].append(dict(model,name='provider/member',model='fixture-member'))
    hc['max_active_delegations']=a.capacity
    write_json(hp,hc)
    member=dict(worker,key='member',name='member',role='sa-member',
        session_defaults=dict(worker['session_defaults'],model='provider/member',tools=tools('agent')))
    write_json(cfg/'agents'/'member.json',member)
    write_json(cfg/'agents'/'worker-personal.json',dict(worker,key='worker-personal',name='worker-personal'))
    with native(a.host,base) as h:
        agents={x['name']:x['id'] for x in h.call('agent.list')['items']}
        srv.member_agent=agents['member'];srv.primary_agents={'A':agents['worker'],'B':agents['worker-personal']}
    opt['settings']['worker_member_agents']=[srv.member_agent]
    opt['settings']['worker_agents']=list(srv.primary_agents.values())
    opt['grants']['automation']['agents'].extend([srv.primary_agents['B'],srv.member_agent])
    write_json(xp,ext)
    with sqlite3.connect(db) as c:
        c.executemany('UPDATE projects SET scope=? WHERE id=?',
            [(srv.project_scope[k],v) for k,v in srv.project.items()])
    return db


def timestamp(s):
    return int(datetime.datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()*1e9)


def finalize_evidence(srv,base,pushes,outdir,strict):
    # Host logs provide independent accepted/bound timestamps and actual input
    # Session/Turn. Subscription wire-arrival observations are retained separately.
    logs={};compaction_native=[];native_resync=[];native_evictions=[];native_delegation_peaks=[]
    for line in (base/'host.log').read_text(errors='replace').splitlines():
        try:r=json.loads(line)
        except ValueError:continue
        if r.get('event','').startswith('session.compaction'):compaction_native.append(r)
        if r.get('event')=='observation.resync_required':native_resync.append(r)
        if r.get('event')=='delegation.memory_evicted':native_evictions.append(r)
        if r.get('event')=='delegation.started':native_delegation_peaks.append(r)
        if r.get('event') in ('session.input_accepted','session.input_bound'):
            logs.setdefault(r.get('message_id'),{}).setdefault(r['event'],[]).append(r)
    native_ids={r.get('message_id') for r in srv.messages.values() if r.get('message_id')}
    matched=[];resync=[];by_event={};finished_tools={}
    call_ids={r.get('tool_call_id') for r in srv.messages.values()}
    for event in pushes:
        e=event['frame'].get('params',{}).get('event',{})
        k=e.get('kind')
        if 'resync_required' in json.dumps(event['frame']):resync.append(event)
        if k in ('message.accepted','message.bound') and e.get('message_id') in native_ids:
            matched.append(event)
            by_event.setdefault(e['message_id'],{}).setdefault(k,[]).append(event)
        elif k=='toolcall.finished' and e.get('tool_call_id') in call_ids:
            matched.append(event);finished_tools.setdefault(e['tool_call_id'],[]).append(event)
    outdir.mkdir(parents=True,exist_ok=True)
    (outdir/'compaction-provider-evidence.json').write_text(json.dumps(srv.compactions,indent=2,ensure_ascii=False))
    (outdir/'compaction-native-events.json').write_text(json.dumps(compaction_native,indent=2,ensure_ascii=False))
    for name,data in [('native-observer-resync.json',native_resync),('native-memory-evictions.json',native_evictions)]:
        (outdir/name).write_text(json.dumps(data,indent=2,ensure_ascii=False))
    per={};exact={}
    duplicate=0;missing=[];wrong=[];negatives=[];by_pair={};observer_missing=[]
    for r in srv.messages.values():
        if r['negative']:
            negatives.append(r);continue
        info=logs.get(r.get('message_id'),{})
        r['native_log']=info
        observed=by_event.get(r.get('message_id'),{})
        send_finished=finished_tools.get(r.get('tool_call_id'),[])
        r['native_event_observations']=observed
        r['native_tool_finished']=send_finished
        if not all(x in r for x in ('receipt_seen_ns','message_id','model_input_ns','observed_native_message_id')) or len(info)!=2:
            missing.append(r['marker']);continue
        if any(len(x)!=1 for x in [*info.values(),*observed.values()]) or len(send_finished)>1:
            duplicate+=1;wrong.append(r['marker']);continue
        accept=info['session.input_accepted'][0];bound=info['session.input_bound'][0]
        if r['message_id']!=r['observed_native_message_id'] or accept['session_id']!=r['target_session_id'] or bound['session_id']!=r['target_session_id'] or accept['attributes'].get('origin_session_id')!=r['source_session_id'] or accept['attributes'].get('mode')!='steer':
            wrong.append(r['marker']);continue
        # The actual model-bound envelope retains the precise native received_at.
        # Diagnostic log emission is a separate approximation for the bound fact.
        a=timestamp(r['model_input_context']['received_at']);b_diag=timestamp(bound['timestamp'])
        r['timing_ms']=dict(emit_to_host_accept=ms(r['model_emit_ns'],a),
            accept_to_bound_diagnostic_emission=ms(a,b_diag),
            diagnostic_bound_emission_to_first_model=ms(b_diag,r['model_input_ns']),
            emit_to_first_model_input=ms(r['model_emit_ns'],r['model_input_ns']),
            emit_to_sender_receipt_observed=ms(r['model_emit_ns'],r['receipt_seen_ns']))
        direction=('router_to_primary' if r['src']=='Router' else 'primary_to_router' if r['dst']=='Router' else
            'primary_to_member' if r['src']=='P' else 'member_to_primary' if r['dst']=='P' else 'member_to_member')
        r['direction']=direction
        target=per.setdefault(direction,{})
        for k,val in r['timing_ms'].items():target.setdefault(k,[]).append(val)
        by_pair.setdefault((r['episode'],r['src'],r['dst']),[]).append(r)
        absent=[];extra={}
        if observed.get('message.accepted'):
            evt=observed['message.accepted'][0];recv=evt['frame']['params']['event']
            assert recv['message_id']==r['message_id'] and recv['session_id']==r['target_session_id']
            assert recv['data']['received_at']==r['model_input_context']['received_at']
            assert recv['data']['text']=='COORD['+r['marker']+']\n'+r['body']
            assert recv['data'].get('in_reply_to')==r['in_reply_to'] and recv['data']['mode']=='steer'
            extra['accept_event_wire_observer_lag']=ms(a,evt['wire_arrival_ns'])
        else:absent.append('message.accepted')
        if observed.get('message.bound') and observed['message.bound'][0]['frame']['params']['event']['data'].get('recorded_at'):
            evt=observed['message.bound'][0];bind=evt['frame']['params']['event']
            assert bind['message_id']==r['message_id'] and bind['session_id']==r['target_session_id']
            assert bind['turn_id']==bound['turn_id'] and bind['data'].get('in_reply_to')==r['in_reply_to']
            assert bind['data']['text']=='COORD['+r['marker']+']\n'+r['body'] and bind['data']['mode']=='steer'
            b=timestamp(bind['data']['recorded_at'])
            extra.update(accept_to_precise_bound=ms(a,b),precise_bound_to_first_model_input=ms(b,r['model_input_ns']),
                bound_event_wire_observer_lag=ms(b,evt['wire_arrival_ns']))
        else:absent.append('message.bound/recorded_at')
        if send_finished:
            done=send_finished[0]['frame']['params']['event']
            assert done['tool_call_id']==r['tool_call_id'] and done['data']['result']['outcome']=='success'
            extra['emit_to_host_tool_finished']=ms(r['model_emit_ns'],timestamp(done['data']['recorded_at']))
        else:absent.append('toolcall.finished')
        if absent:observer_missing.append(dict(marker=r['marker'],missing_events=absent))
        r['subscription_timing_ms']=extra
        for k,val in extra.items():exact.setdefault(direction,{}).setdefault(k,[]).append(val)
    # Native correlated responses must reference the actual request native ID
    # and the correct destination, not merely the same topic label.
    requests={r.get('message_id'):r for r in srv.messages.values() if r.get('message_id')}
    bad_related=[];roundtrips=[];response_ms={}
    for r in srv.messages.values():
        if not r.get('in_reply_to'):continue
        parent=requests.get(r['in_reply_to'])
        if not parent or parent['dst']!=r['src'] or parent['src']!=r['dst'] or answer_body(parent['body'])!=r['body']:
            bad_related.append(r['marker']);continue
        if 'timing_ms' in parent and 'timing_ms' in r:
            r['timing_ms']['semantic_reply_roundtrip']=ms(parent['model_emit_ns'],r['model_input_ns'])
            r['timing_ms']['receiver_to_correlated_reply_emit']=ms(parent['model_input_ns'],r['model_emit_ns'])
            roundtrips.append(r['timing_ms']['semantic_reply_roundtrip'])
            response_ms.setdefault(parent['direction'],[]).append(roundtrips[-1])
    out_of_order=[]
    for k,rs in by_pair.items():
        rs.sort(key=lambda r:r['native_log']['session.input_accepted'][0]['attributes']['order'])
        positions=[r['appearance_order'] for r in rs]
        if positions!=sorted(positions):out_of_order.append(dict(pair=k,markers=[r['marker'] for r in rs]))
    all_messages=list(srv.messages.values())
    with (outdir/'send-evidence.jsonl').open('w') as f:
        for r in all_messages:f.write(json.dumps(r,ensure_ascii=False)+'\n')
    with (outdir/'native-event-observations.jsonl').open('w') as f:
        for event in matched:f.write(json.dumps(event,ensure_ascii=False)+'\n')
    # Keep expected rubric separate from raw send/receive observations.
    rubric=[dict(request_marker=r['marker'],request_native_id=r.get('message_id'),expected_answer=answer_body(r['body']),
        criteria=['same native request ID','same topic','correct remaining arithmetic','preserve limitation','not claim completion'])
        for r in all_messages if not r['in_reply_to'] and not r['negative']]
    (outdir/'expected-rubric.json').write_text(json.dumps(rubric,indent=2,ensure_ascii=False))
    report=dict(explicit_send_attempts=len(all_messages),successful_correlated=len(all_messages)-len(missing)-len(wrong)-len(negatives),
        missing_trace_markers=missing,wrong_targets=wrong,unmatched_replies=bad_related,per_pair_order_errors=out_of_order,
        rejected_negative_sends=len(negatives),duplicate_native_accept_or_bound=duplicate,subscription_relevant_push_count=len(pushes),matched_subscription_push_count=len(matched),
        subscription_resync_count=len(resync),subscription_missing_observations=observer_missing,
        sender_receipt_observed_after_destination_input=sum(
            r.get('receipt_seen_ns',0)>r.get('model_input_ns',10**30) for r in all_messages),
        queue_counts={q:sum(r.get('queue')==q for r in all_messages) for q in {r.get('queue') for r in all_messages} if q},
        direction_timing={d:{k:stats(vals) for k,vals in m.items()} for d,m in per.items()},
        subscription_direction_timing={d:{k:stats(vals) for k,vals in m.items()} for d,m in exact.items()},
        roundtrip_by_request_direction={d:stats(v) for d,v in response_ms.items()},all_roundtrip=stats(roundtrips),
        replies_correlated=len(roundtrips),all_collaboration_explicit_sends_mode='steer',
        clock='same VM UTC wall clock (Host received_at/recorded_at and provider time.time_ns); IPC ingress monotonic',
        percentile_definition='p50 median; p95/p99 nearest rank; signed timings preserved',
        intentional_barriers_in_model_delivery_latency=True,
        actual_native_peak_delegations=max((r['attributes']['active_delegations'] for r in native_delegation_peaks),default=0),
        actual_host_resync_warning_count=len(native_resync),
        actual_host_resync_by_connection={str(k):sum(r['attributes'].get('connection_number')==k for r in native_resync) for k in {r['attributes'].get('connection_number') for r in native_resync}},
        actual_native_idle_memory_evictions=len(native_evictions),
        actual_compaction_provider_requests=len(srv.compactions),
        native_compaction_outcomes=[r.get('attributes',{}).get('outcome') for r in compaction_native if r.get('event')=='session.compaction_finished'],
        context_window='stock 128000 unchanged; text-only compaction summary scripted from actual visible history')
    (outdir/'timing.json').write_text(json.dumps(report,indent=2,ensure_ascii=False))
    if strict:
        assert not missing and not wrong and not bad_related and not out_of_order,report
        assert len(roundtrips)*2==len(all_messages),report
    return report


def exercise(a,base,outdir):
    srv=Steer();srv.RequestHandlerClass=ScaleHandler
    thr=threading.Thread(target=srv.serve_forever,daemon=True);thr.start()
    pushes=[];subscriptions=[];ingress=[];completed=[];public=[];ordinary=[];helpers=[];steers=[];waves=[]
    overlapped=[];wake_observation=[];deliveries=[];start=time.monotonic();peak=0
    try:
        db=setup(a,base,srv)
        def checked(fn,t=90):
            def run():
                if srv.errors:raise AssertionError((srv.errors,srv.failure_context[-1:]))
                return fn()
            return wait_for(run,t)
        def packet(text,task=None,id=None):
            return dict(operation_id=uid(),message_id=id or uid(),text=text,**({'task_id':task} if task else {}))
        def submit(ps):
            def send(p):
                t=time.monotonic();r=call(db,'chat_send',p);assert r['event_id']==p['message_id'];return (time.monotonic()-t)*1000
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:ingress.extend(pool.map(send,ps))
        def one_final(e):
            return rows(db,"SELECT id,report_id FROM events WHERE direction='reply' AND reply_to=? AND kind IN('answer','result_card')",e)
        def new(ep):
            ep.origin=uid()
            return packet('WORK_CONT:'+ep.label if ep.prior else 'WORK_NEW:'+ep.label+' '+srv.private_tokens[ep.label],
                ep.task_id,ep.origin)
        def wave(h,eps):
            nonlocal peak
            t=time.monotonic();ps=[]
            for ep in eps:
                ps.append(new(ep));q=packet('ASK:'+ep.label+' 独立生活/工作咨询 '+uid());ordinary.append(q['message_id']);ps.append(q)
            q=packet('HELPER:'+eps[0].label);helpers.append(q['message_id']);ps.append(q)
            submit(ps)
            checked(lambda:all(ep.receipt and srv.key(ep,'P') in srv.request_starts for ep in eps))
            active=checked(lambda:rows(db,"SELECT origin_event_id,execution_turn_id,target_session_id FROM executions WHERE execution_status='running' AND origin_event_id IN ("+
                ','.join('?' for _ in eps)+')',*(ep.origin for ep in eps)) if all(
                    rows(db,"SELECT execution_status FROM executions WHERE origin_event_id=?",ep.origin)==[('running',)] for ep in eps) else None)
            assert len(active)==len(eps)
            d={x[0]:(x[1],x[2]) for x in active};sample=[]
            # All provider requests are still held concurrently, so sequential
            # native state reads are inside the same overlap window.
            for ep in eps:
                state=h.call('session.state',target={'session_id':ep.receipt['target_session_id']})['data']
                assert state['active_turn_id']==d[ep.origin][0] and state['active_turn_id'],state
                sample.append(dict(episode=ep.label,session_id=d[ep.origin][1],turn_id=d[ep.origin][0],
                    provider_start_ns=srv.request_starts[srv.key(ep,'P')],sample_ns=time.time_ns()))
            peak=max(peak,len(sample));release_start=time.time_ns()
            overlapped.append(dict(count=len(eps),primaries=sample,all_primary_gate_release_ns=release_start))
            print('wave native overlap',len(eps),eps[0].label,file=sys.stderr,flush=True)
            for ep in eps:
                ep.start.set()
                if a.stagger_ms:time.sleep(a.stagger_ms/1000)
            checked(lambda:all(ep.ready.is_set() for ep in eps))
            # Prove all twenty child sessions live and attached to same active
            # primary Turns before releasing their model responses.
            child_ids=set()
            for ep in eps:
                target={'session_id':ep.receipt['target_session_id']}
                roster=h.call('session.delegations',target=target)
                root=next(x for x in roster['incoming'] if x['task_message_id']==ep.receipt['task_message_id'])
                for r in ep.children.values():
                    child=next(x for x in roster['outgoing'] if x['task_message_id']==r['task_message_id'])
                    assert child['parent_task_message_id']==root['task_message_id'],child
                    child_ids.add(r['session_id'])
                    assert h.call('session.get',target={'session_id':r['session_id']})['mode']=='memory'
                    assert h.call('session.state',target={'session_id':r['session_id']})['data']['active_turn_id']
            assert len(child_ids)==len(eps)*2
            overlapped[-1]['actual_active_member_count']=len(child_ids)
            # The owner's steer asks a concrete scope correction for EACH primary.
            ps=[]
            for ep in eps:
                body=task_request(ep,'A',2)
                q=packet('STEER:'+ep.label+'\n'+body,ep.task_id);steers.append(q['message_id']);ps.append(q)
            submit(ps)
            last_probe=0.0
            def correction_delivered():
                nonlocal last_probe
                if all(ep.label in srv.received_steer for ep in eps):return True
                now=time.monotonic()
                if now-last_probe>=5:
                    last_probe=now
                    diag=dict(wall_ns=time.time_ns(),wave=eps[0].label,
                        missing_corrections=[ep.label for ep in eps if ep.label not in srv.received_steer],
                        actual_process_exit=h.p.poll(),
                        pending=rows(db,"SELECT id,seq,kind,text FROM events WHERE state='pending' ORDER BY seq LIMIT 40"),
                        wake_effects=rows(db,"SELECT slot,status,receipt FROM sa_host_effects WHERE slot LIKE 'router-wake/%' ORDER BY rowid DESC LIMIT 6"))
                    try:diag['extension_status']=call(db,'status',{})
                    except Exception as err:diag['extension_status_error']=repr(err)
                    try:diag['native_router_state']=h.call('session.state',target={'session_id':srv.root_session})
                    except Exception as err:diag['native_router_state_error']=repr(err)
                    wake_observation.append(diag)
                    outdir.mkdir(parents=True,exist_ok=True)
                    (outdir/'wake-observation.json').write_text(json.dumps(wake_observation,indent=2,ensure_ascii=False))
                return False
            checked(correction_delivered)
            # Hold an intentionally long work step while unrelated questions and
            # actual input acceptances occur; report this gating explicitly.
            if len(eps)>=10:time.sleep(a.work_hold_ms/1000)
            for ep in eps:ep.go.set()
            for ep in eps:
                checked(lambda:rows(db,"SELECT id FROM executions WHERE id=? AND execution_status='completed' AND delivery_status='accepted'",ep.receipt['execution_id']))
                f=checked(lambda:one_final(ep.origin));assert len(f)==1,f
                r=rows(db,"SELECT kind,execution_id,summary FROM reports WHERE source_event_id=? ORDER BY created_at",ep.origin)
                assert len(r)==2 and {x[0] for x in r}=={'progress','ready'} and {x[1] for x in r}=={ep.receipt['execution_id']},r
                assert ep.completed_children=={'A','B'} and ep.member_notes=={'A','B'}
                # The current (second) revision, not stale first, is delivered.
                report=next(x[2] for x in r if x[0]=='ready')
                for m in ('A','B'):assert srv.incoming(ep,'P',m,'check2-reply')['body'] in report
                assert answer_body(srv.route_correction[ep.label]) in report
                assert rows(db,"SELECT text FROM events WHERE id=?",f[0][0])==[(report,)]
                completed.append(ep);public.append(ep.origin)
                reports=rows(db,"SELECT id,summary,details,source_event_id,turn_id,kind FROM reports WHERE source_event_id=?",ep.origin)
                replies=rows(db,"SELECT id,text,report_id,reply_to FROM events WHERE reply_to=? AND direction='reply' AND kind IN('answer','result_card')",ep.origin)
                deliveries.append(dict(episode=ep.label,task_scope=srv.project_scope[ep.project],request_event_id=ep.origin,
                    task_id=ep.task_id,execution_id=ep.receipt['execution_id'],reports=reports,replies=replies))
            outdir.mkdir(parents=True,exist_ok=True)
            (outdir/'formal-deliveries.json').write_text(json.dumps(deliveries,indent=2,ensure_ascii=False))
            checked(lambda:all(one_final(x) for x in ordinary+helpers+steers))
            waves.append(round(time.monotonic()-t,3));print('wave complete',eps[0].label,waves[-1],file=sys.stderr,flush=True)
        with observed_native(a.host,base,pushes,subscriptions) as h:
            checked(lambda:call(db,'status',{})['host_ready'])
            for w in range(a.waves):
                wave(h,[srv.episode(f'T{w*a.parallel+j:03d}:R1','A' if (w+j)%2==0 else 'B') for j in range(a.parallel)])
            first=completed[0]
            for j in range(a.reuse):
                later=srv.episode(first.root+f':R{j+2}',first.project,first);wave(h,[later])
                assert later.receipt['target_session_id']==first.receipt['target_session_id']
                assert later.receipt['task_message_id']!=first.receipt['task_message_id']
            interrupted=srv.episode('INTERRUPTED:R1','A');interrupted.crash=True
            submit([new(interrupted)]);checked(lambda:interrupted.receipt);interrupted.start.set();checked(interrupted.ready.is_set)
            progress=rows(db,"SELECT * FROM reports WHERE source_event_id=?",interrupted.origin)
            assert len(progress)==1
            time.sleep(2) # let independent operator event stream drain, no execution replay
            h.p.kill();h.p.wait(timeout=10)
        interrupted.go.set()
        with observed_native(a.host,base,pushes,subscriptions) as h:
            checked(lambda:call(db,'status',{})['host_ready']);wave(h,[srv.episode('AFTER_RESTART:R1','B')])
            assert rows(db,"SELECT * FROM reports WHERE source_event_id=?",interrupted.origin)==progress
            old=rows(db,"SELECT dispatch_status,execution_status,delivery_status FROM executions WHERE origin_event_id=?",interrupted.origin)
            assert len(old)==1 and old[0][1]!='completed' and not one_final(interrupted.origin),old
            assert rows(db,"SELECT COUNT(*) FROM tasks")==[(a.waves*a.parallel+2,)]
            assert rows(db,"SELECT COUNT(*) FROM reports WHERE task_id IS NOT NULL AND kind='ready'")==[(len(completed),)]
            all_origins=public+ordinary+helpers+steers
            assert all(len(one_final(x))==1 for x in all_origins)
            assert rows(db,"SELECT COUNT(*) FROM events WHERE direction='user'")==[(len(ingress),)]
            assert rows(db,"SELECT COUNT(*) FROM events WHERE direction='reply' AND kind IN('answer','result_card')")==[(len(all_origins),)]
            assert rows(db,"SELECT COUNT(*) FROM executions WHERE task_id IS NOT NULL")==[(len(completed)+1,)]
            outdir.mkdir(parents=True,exist_ok=True)
            time.sleep(2) # observer-only drain before native Host close
        result=finalize_evidence(srv,base,pushes,outdir,True)
        result.update(host_sha256=hashlib.file_digest(a.host.open('rb'),'sha256').hexdigest(),
            extension_sha256=hashlib.file_digest(a.extension.open('rb'),'sha256').hexdigest(),
            test_boundary='real Host, Extension, native Agent primitives, events, SQLite; inference scripted',
            configured_active_delegations=a.capacity,configured_process_concurrency='stock default unchanged',
            requested_parallel=a.parallel,observed_peak_primary_turns=peak,
            distinct_business_tasks=a.waves*a.parallel+2,successful_primary_executions=len(completed),
            actual_native_memory_members=len(completed)*2,formal_primary_ready_reports=len(completed),
            ordinary_questions=len(ordinary),one_time_helpers=len(helpers),user_steer_requests=len(steers),
            final_replies=len(public+ordinary+helpers+steers),interrupted_no_false_reply=True,old_execution=old[0],
            same_task_continuations=a.reuse,actual_overlap=overlapped,ack_ingress_ms=stats(ingress),
            work_hold_ms=a.work_hold_ms,primary_release_stagger_ms=a.stagger_ms,per_wave_seconds=waves,
            total_seconds=round(time.monotonic()-start,3),model_requests=srv.model_requests,provider_tools=len(srv.issued),
            machine_start_load=a.start_load,logical_cpus=os.cpu_count())
        (outdir/'summary.json').write_text(json.dumps(result,indent=2,ensure_ascii=False))
        print(json.dumps({k:v for k,v in result.items() if k not in ('actual_overlap','direction_timing')},indent=2,ensure_ascii=False))
        return result
    except BaseException:
        outdir.mkdir(parents=True,exist_ok=True)
        (outdir/'failure.json').write_text(json.dumps(dict(errors=srv.errors,failure_context=srv.failure_context,
            overlap=overlapped,last_calls=srv.issued[-60:],episodes={k:dict(stage=e.stage,receipt=e.receipt,
            children=e.children,completed_children=list(e.completed_children),member_notes=list(e.member_notes)) for k,e in srv.episodes.items()}),
            indent=2,ensure_ascii=False))
        try:finalize_evidence(srv,base,pushes,outdir,False)
        except Exception as exc:print('diagnostic evidence error',repr(exc),file=sys.stderr)
        raise
    finally:
        for ep in srv.episodes.values():ep.release()
        srv.shutdown();srv.server_close();thr.join()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension','output'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    p.add_argument('--waves',type=int,default=7);p.add_argument('--parallel',type=int,default=10)
    p.add_argument('--reuse',type=int,default=2);p.add_argument('--capacity',type=int,default=40)
    p.add_argument('--stagger-ms',type=int,default=0);p.add_argument('--work-hold-ms',type=int,default=700)
    a=p.parse_args();a.start_load=os.getloadavg() if hasattr(os,'getloadavg') else None
    assert a.parallel>0 and a.waves>0 and a.capacity>=a.parallel*3+1
    d=Path(tempfile.mkdtemp(prefix='sa-steer-scale-'))
    try:exercise(a,d,a.output)
    except BaseException:
        print('Preserved isolated synthetic failure data:',d,file=sys.stderr,flush=True)
        raise
    else:shutil.rmtree(d)
