"""Actual native Host 0.28.1 & Extension: many primary-Worker teams, replies,
cross-project isolation, same-task continuation, and interrupted work.

Only inference is replaced by a deterministic local SSE provider. The provider
does not synthesize any native receipts, delegation result, or ledger entry.
"""
import argparse
import concurrent.futures
import hashlib
import json
import re
import statistics
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path

from host_executor_e2e import Script, accepted_dispatch, payload
from native_host import call, native, uid, wait_for, write_json
from next_version_maintenance import configure, rows, tools


def accepted_send(value):
    assert value.get('result', {}).get('delivery') == 'accepted', value


def users(messages):
    return '\n'.join(str(m.get('content', '')) for m in messages if m['role'] == 'user')


class Episode:
    def __init__(self, label, project, prior=None):
        self.label, self.project, self.prior = label, project, prior
        self.start = threading.Event()
        self.ready = threading.Event()
        self.go = threading.Event()
        self.barrier = threading.Barrier(2)
        self.children = {}
        self.parents_notes = set()
        self.member_notes = set()
        self.completed_children = set()
        self.stage = {}
        self.expected_steer = False
        self.crash = False
        self.reported = False
        self.foreign_child = None
        self.task_id = prior.task_id if prior else None
        self.receipt = None
        self.origin = None
        self.progress_id = None

    @property
    def root(self):
        return self.label.split(':')[0]

    @property
    def mark(self):
        return f'WORK[{self.label}]'

    def release(self):
        self.start.set()
        self.go.set()
        try:
            self.barrier.abort()
        except threading.BrokenBarrierError:
            pass


class Pressure(Script):
    def __init__(self):
        super().__init__()
        self.project = {k: uid() for k in ('A', 'B')}
        self.project_scope = {'A':'work','B':'personal'}
        self.primary_agents = {}
        self.episodes = {}
        self.scope_tokens = {}
        self.private_tokens = {}
        self.claim = None
        self.route = None
        self.last_router_tool = None
        self.received_status = set()
        self.received_steer = set()
        self.send_count = 0
        self.wait_count = 0
        self.model_requests = {}
        self.mem_count = 0
        self.scope_denials = 0
        self.capacity_only = False
        self.capacity_error = None
        self.db = None
        self.failure_context = []

    def episode(self, label, project, prior=None):
        ep = Episode(label, project, prior)
        self.episodes[label] = ep
        if ep.root not in self.scope_tokens:
            self.scope_tokens[ep.root] = 'SCOPED-' + uid()
        self.private_tokens[label] = 'OWNER-PRIVATE-' + uid()
        return ep

    def scoped(self, req, ep):
        text = json.dumps(req['messages'], ensure_ascii=False)
        assert self.scope_tokens[ep.root] in text, (ep.label, 'missing authorized scoped input')
        assert not any(tok in text for r, tok in self.scope_tokens.items() if r != ep.root), (
            ep.label, 'unrelated task scope leaked')
        assert not any(tok in text for tok in self.private_tokens.values()), (ep.label, 'raw owner private input leaked')
        assert not any('CROSS_DENIED['+label+']' in users(req['messages']) for label in self.episodes), (ep.label, 'denied cross-team input leaked')

    def next_stage(self, ep, role):
        with self.lock:
            n = ep.stage.get(role, 0)
            ep.stage[role] = n + 1
        return n

    def sent_receipt(self, v):
        accepted_send(v)
        with self.lock:
            self.send_count += 1

    def step(self, req):
        try:
            return self.step_scoped(req)
        except Exception as exc:
            msgs=req['messages']
            latest=next((m for m in reversed(msgs) if m['role']=='tool'),{})
            cid=latest.get('tool_call_id')
            calls=[c for m in msgs if m['role']=='assistant' for c in m.get('tool_calls',[]) or [] if c.get('id')==cid]
            details=dict(model=req['model'],error=repr(exc),actual_tool_result=latest,
                actual_tool_call=calls,router_phase=self.route,router_claim=self.claim,
                users_tail=users(msgs)[-2000:])
            if self.db:
                with sqlite3.connect(f'file:{self.db}?mode=ro',uri=True) as c:
                    for table in ('executions','assignments','events','reports'):
                        cur=c.execute(f'SELECT * FROM {table} ORDER BY rowid DESC LIMIT 12')
                        details[table]=[dict(zip([d[0] for d in cur.description],r)) for r in cur.fetchall()]
            self.failure_context.append(details)
            raise
    def step_scoped(self, req):
        role, msgs = req['model'], req['messages']
        with self.lock:
            self.model_requests[role] = self.model_requests.get(role, 0) + 1
        user = users(msgs)
        if role == 'fixture-worker':
            ep = self.episodes[re.findall(r'WORK\[([^\]]+)\]', user)[-1]]
            self.scoped(req, ep)
            return self.primary(ep, msgs, user)
        if role == 'fixture-member':
            label, member = re.findall(r'CHILD\[([^|]+)\|([AB])\]', user)[-1]
            ep = self.episodes[label]
            self.scoped(req, ep)
            names = {t['function']['name'] for t in req['tools']}
            assert 'agent' in names and not any(k.startswith('superagent_') for k in names), (label, names)
            return self.member(ep, member, msgs, user)
        if role == 'fixture-helper':
            # A separate short-lived, taskless ordinary lookup.
            assert not any(v in user for v in self.scope_tokens.values())
            assert not any(v in user for v in self.private_tokens.values())
            if msgs[-1]['role'] != 'tool':
                return 'superagent_report', dict(kind='helper_result', summary='Independent short lookup', evidence=[])
            assert payload(msgs).get('report_id')
            return None
        return self.router(msgs, user)

    def dispatch(self, ep, ev):
        self.route = ('dispatch', ep.label)
        return 'superagent_assign', dict(action='dispatch', executor_kind='worker',
            event_id=ev['event_id'], task_id=ep.task_id, expected_revision=1,
            configured_profile_id=self.primary_agents[ep.project],
            **({'item_id': ev['items'][0]['item_id']} if ev['items'] else {}),
            brief=ep.mark+' '+self.scope_tokens[ep.root]+' Coordinate two memory child agents; formal result from primary.',
            delivery_mode='router')

    def router(self, msgs, user):
        for label in re.findall(r'PRIMARY_STATUS\[([^\]]+)\]', user):
            self.received_status.add(label)
        last_tool=next((m for m in reversed(msgs) if m['role']=='tool'),None)
        tool_id=last_tool.get('tool_call_id') if last_tool else None
        if last_tool:
            assert tool_id, ('native tool response correlation missing',last_tool)
        if tool_id is None or tool_id==self.last_router_tool:
            self.route=('claim',None)
            return 'superagent_inbox', dict(action='claim', limit=1)
        self.last_router_tool=tool_id
        v = payload(msgs)
        phase, label = self.route or ('idle', None)
        if 'items' in v:
            if phase == 'plan':
                ep = self.episodes[label]
                self.claim['items'] = v['items']
                self.route = ('task', label)
                return 'superagent_task', dict(action='create', event_id=self.claim['event_id'],
                    item_id=v['items'][0]['item_id'], title=ep.root, goal='Coordinate synthetic workplace task '+ep.root,
                    scope=self.project_scope[ep.project], project_id=self.project[ep.project])
            if not v['items']:
                self.route = None
                return None
            ev = self.claim = v['items'][0]
            text = ev.get('text', '')
            if ev['kind'] == 'trigger_result':
                report = ev['payload']['report_id']
                self.route = ('reply', None)
                return 'superagent_reply', dict(kind='answer', event_id=ev['event_id'],
                    **({'report_id':report} if report else {}),
                    text='Formal result '+report if report else 'No usable final report; incomplete.',
                    finish_input=True)
            if ev.get('dispatches'):
                self.route = ('finish', None)
                return 'superagent_inbox', dict(action='finish', event_id=ev['event_id'])
            if text.startswith('WORK_NEW:'):
                label = text.split(' ', 1)[0][len('WORK_NEW:'):]
                ep = self.episodes[label]
                assert ep.origin == ev['event_id'], (ep.label, ev)
                self.route = ('plan', label)
                return 'superagent_inbox', dict(action='plan', event_id=ev['event_id'], items=[
                    dict(intent='task', label='Project work', scope=self.project_scope[ep.project]),
                    dict(intent='ignore', label='Unrelated private token', scope='owner')])
            if text.startswith('WORK_CONT:'):
                label = text[len('WORK_CONT:'):]
                ep = self.episodes[label]
                assert ev['task_id'] == ep.task_id, ev
                return self.dispatch(ep, ev)
            if text.startswith('STEER:'):
                label = text[len('STEER:'):]
                ep = self.episodes[label]
                self.route = ('steering', label)
                return 'agent', dict(action='send', target=ep.receipt['target_session_id'],
                    mode='steer', text='ROUTER_STEER['+label+']')
            if text.startswith('HELPER:'):
                self.route = ('helper', None)
                return 'superagent_assign', dict(action='dispatch', executor_kind='helper',
                    event_id=ev['event_id'], brief='Independent one-time public lookup', delivery_mode='router')
            assert text.startswith('ASK:'), ev
            self.route = ('reply', None)
            return 'superagent_reply', dict(kind='answer', event_id=ev['event_id'],
                text='Independent answer to '+text.split(' ',1)[0], finish_input=True)
        if phase == 'task':
            ep = self.episodes[label]
            ep.task_id = v['task_id']
            assert v['revision'] == 1, v
            return self.dispatch(ep, self.claim)
        if phase in ('dispatch', 'helper'):
            receipt = accepted_dispatch(v)
            if phase == 'dispatch':
                self.episodes[label].receipt = receipt
                print("receipt",label,receipt["dispatch_status"],file=sys.stderr,flush=True)
            self.route = ('finish', None)
            return 'superagent_inbox', dict(action='finish', event_id=self.claim['event_id'])
        if phase == 'steering':
            self.sent_receipt(v)
            self.received_steer.add(label)
            self.route = ('reply', None)
            return 'superagent_reply', dict(kind='answer', event_id=self.claim['event_id'],
                text='Steer accepted for '+label, finish_input=True)
        if phase in ('finish','reply') or v.get('state') == 'handled':
            self.route = ('claim',None)
            return 'superagent_inbox', dict(action='claim', limit=1)
        raise AssertionError(('unexpected Router receipt', phase, label, v))

    def primary(self, ep, msgs, user):
        n = self.next_stage(ep, 'primary')
        v = payload(msgs)
        if ep.reported:
            assert v.get('report_id'), v
            return None
        if self.capacity_only and n>=3:
            if n==3:
                assert v.get('error',{}).get('message')=='active delegation limit reached', v
                self.capacity_error=v['error']
                ep.ready.set()
                assert ep.go.wait(30),'capacity case did not release existing member'
            sid=ep.children['A']['session_id']
            if re.search(r'<delegation-result[^>]*outcome="completed"[^>]*session_id="'+re.escape(sid)+r'"', user):
                ep.completed_children.add('A')
                ep.reported=True
                return 'superagent_report', dict(kind='paused',summary='Native delegation capacity prevented the second member.',
                    evidence=['fixture:actual-limit-rejection'],next_step='Resume when native delegation capacity is available.')
            assert n<20,(ep.label,user[-2500:])
            return 'agent', dict(action='wait',targets=[sid],timeout_ms=4000)
        if n == 0:
            assert ep.start.wait(30), (ep.label, 'wave did not start')
            return 'superagent_report', dict(kind='progress', summary='Checkpoint '+ep.label,
                evidence=['fixture:checkpoint'], next_step='Coordinate the actual team, then verify.')
        if n == 1:
            ep.progress_id = v['report_id']
            if ep.crash:
                ep.ready.set()
                assert ep.go.wait(30), 'test did not interrupt checkpoint'
                # No completed result is claimed across SIGKILL.
                return None
            return 'agent', dict(action='create', agent=self.member_agent, alias='member-'+ep.label.replace(':','-')+'-A',
                mode='memory', allow_delegation=False, text=f'CHILD[{ep.label}|A] '+self.scope_tokens[ep.root])
        if n in (2, 3):
            assert v.get('task_message_id') and v.get('session_id'), v
            ep.children['A' if n == 2 else 'B'] = v
            if n == 2:
                return 'agent', dict(action='create', agent=self.member_agent, alias='member-'+ep.label.replace(':','-')+'-B',
                    mode='memory', allow_delegation=False, text=f'CHILD[{ep.label}|B] '+self.scope_tokens[ep.root])
        if 3 <= n <= 6:
            if n > 3:
                self.sent_receipt(v)
            m = 'A' if n in (3, 5) else 'B'
            j = 1 if n <= 4 else 2
            return 'agent', dict(action='send', target=ep.children[m]['session_id'],
                mode='steer', text=f'PARENT_NOTE[{ep.label}|{m}|{j}]')
        if n == 7:
            self.sent_receipt(v)
            ep.ready.set()
            assert ep.go.wait(30), (ep.label, 'did not release native team')
        if ep.expected_steer:
            if 'ROUTER_STEER['+ep.label+']' in user:
                ep.parents_notes.add('router')
        if ep.stage.get('status_sent'):
            self.sent_receipt(v)
            ep.reported = True
            return 'superagent_report', dict(kind='ready', summary='Consolidated '+ep.label,
                evidence=['fixture:two-verified-native-members'])
        for m, receipt in ep.children.items():
            sid = receipt['session_id']
            if re.search(r'<delegation-result[^>]*outcome="completed"[^>]*session_id="'+re.escape(sid)+r'"', user):
                ep.completed_children.add(m)
            for j in (1,2):
                if f'MEMBER_NOTE[{ep.label}|{m}|{j}]' in user:
                    ep.parents_notes.add(m+str(j))
        if ep.completed_children == {'A','B'} and {'A1','A2','B1','B2'} <= ep.parents_notes and (
                not ep.expected_steer or 'router' in ep.parents_notes):
            ep.stage['status_sent'] = True
            return 'agent', dict(action='send', target='parent', mode='follow_up',
                text='PRIMARY_STATUS['+ep.label+']')
        assert n < 32, (ep.label, ep.completed_children, ep.parents_notes, user[-3000:])
        remaining = [r['session_id'] for m,r in ep.children.items() if m not in ep.completed_children]
        with self.lock:
            self.wait_count += 1
        return ('agent', dict(action='wait', targets=remaining, timeout_ms=4000)) if remaining else (
            'agent', dict(action='inspect', target='self'))

    def member(self, ep, role, msgs, user):
        n = self.next_stage(ep, role)
        other = 'B' if role == 'A' else 'A'
        if n == 0:
            assert ep.go.wait(30), (ep.label, role, 'main did not release')
            if self.capacity_only:return None
        if role=='A' and ep.foreign_child:
            if n==0:
                return 'agent', dict(action='send',target=ep.foreign_child,mode='steer',text='CROSS_DENIED['+ep.label+']')
            if n==1:
                try: raw=payload(msgs)
                except RuntimeError as error: raw={'error':str(error)}
                assert raw.get('result',{}).get('delivery')!='accepted' and (
                    'error' in raw or any(w in str(raw).lower() for w in ('denied','forbidden','not allowed','not permitted','only','failed','scope'))
                ), (ep.label,raw)
                with self.lock: self.scope_denials+=1
            n-=1
        if n == 0:
            return 'agent', dict(action='send', target=ep.children[other]['session_id'],
                mode='steer', text=f'SIBLING_NOTE[{ep.label}|{role}|{other}]')
        if 1 <= n <= 3:
            self.sent_receipt(payload(msgs))
        if n == 1:
            ep.barrier.wait(30)
            return 'agent', dict(action='send', target='parent', mode='steer',
                text=f'MEMBER_NOTE[{ep.label}|{role}|1]')
        if n == 2:
            return 'agent', dict(action='send', target='parent', mode='steer',
                text=f'MEMBER_NOTE[{ep.label}|{role}|2]')
        if n == 3:
            assert all(f'PARENT_NOTE[{ep.label}|{role}|{j}]' in user for j in (1,2)), (ep.label, role, user[-1500:])
            assert f'SIBLING_NOTE[{ep.label}|{other}|{role}]' in user, (ep.label, role, user[-1500:])
            ep.member_notes.add(role)
            return None
        raise AssertionError((ep.label, role, 'unexpected extra native member turn', n))


def exercise(a, base):
    srv = Pressure()
    srv.capacity_only=a.capacity_only
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    start = time.monotonic()
    durations, wave_times, completed = [], [], []
    questions, helper_origins, steer_origins = [], [], []
    max_active = 0
    try:
        db = configure(a, base, srv, maintenance=False)
        srv.db=db
        cfg = base/'config'
        hp, xp = cfg/'host.json', cfg/'extensions.json'
        hc, ext = json.loads(hp.read_text()), json.loads(xp.read_text())
        opt = ext['extensions']['superagent']['backend']
        worker = json.loads((cfg/'agents'/'worker.json').read_text())
        primary_model = next(m for m in hc['models'] if m['name'] == 'provider/worker')
        hc['models'].append(dict(primary_model,name='provider/member',model='fixture-member'))
        if a.capacity_only:hc['max_active_delegations']=2
        write_json(hp,hc)
        member = dict(worker, key='member', name='member', role='sa-member',
            session_defaults=dict(worker['session_defaults'], model='provider/member', tools=tools('agent')))
        write_json(cfg/'agents'/'member.json',member)
        write_json(cfg/'agents'/'worker-personal.json',dict(worker,key='worker-personal',name='worker-personal'))
        with native(a.host,base) as h:
            agents = {x['name']:x['id'] for x in h.call('agent.list')['items']}
            srv.member_agent = agents['member']
            srv.primary_agents = {'A':agents['worker'],'B':agents['worker-personal']}
        opt['settings']['worker_member_agents'] = [srv.member_agent]
        opt['settings']['worker_agents'] = list(srv.primary_agents.values())
        opt['grants']['automation']['agents'].append(srv.primary_agents['B'])
        opt['grants']['automation']['agents'].append(srv.member_agent)
        write_json(xp,ext)
        # Only the test's synthetic project directory rows are seeded by configure().
        with sqlite3.connect(db) as c:
            c.executemany('UPDATE projects SET scope=? WHERE id=?',[(srv.project_scope[k],v) for k,v in srv.project.items()])

        def checked(fn, timeout=30):
            def run():
                if srv.errors:
                    raise AssertionError((srv.errors, srv.issued[-12:]))
                return fn()
            return wait_for(run, timeout)

        def send(p):
            begin = time.monotonic()
            ret = call(db,'chat_send',p)
            assert ret['event_id'] == p['message_id'], ret
            return (time.monotonic()-begin)*1000

        def packet(text,task_id=None,id=None):
            return dict(operation_id=uid(),message_id=id or uid(),text=text,
                **({'task_id':task_id} if task_id else {}))

        def submit(ps):
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                durations.extend(pool.map(send,ps))

        def finished(origin):
            return rows(db,"SELECT id,kind,report_id FROM events WHERE direction='reply' AND reply_to=? AND kind IN ('answer','result_card')",origin)

        def new_packet(ep):
            ep.origin = uid()
            text = ('WORK_CONT:'+ep.label if ep.prior else
                'WORK_NEW:'+ep.label+' '+srv.private_tokens[ep.label])
            return packet(text,ep.task_id,ep.origin)

        def wave(h, eps, mix=True):
            nonlocal max_active
            begin=time.monotonic()
            ps=[new_packet(ep) for ep in eps]
            if mix:
                for j in range(len(eps)):
                    q=packet('ASK:'+eps[j].label+' synthetic personal question '+uid())
                    questions.append(q['message_id'])
                    ps.insert(min(j*2+1,len(ps)),q)
                hpkt=packet('HELPER:'+eps[0].label)
                helper_origins.append(hpkt['message_id'])
                ps.append(hpkt)
            submit(ps)
            print("submitted wave",*[ep.label for ep in eps],file=sys.stderr,flush=True)
            checked(lambda:all(ep.receipt for ep in eps))
            print("wave accepted",*[ep.label for ep in eps],file=sys.stderr,flush=True)
            # Primary model requests held while Router drains unrelated input.
            # Observe simultaneous actual active delegations, not requested concurrency.
            def running():
                actual=rows(db,"SELECT COUNT(*) FROM executions WHERE origin_event_id IN ("+
                    ','.join('?' for _ in eps)+") AND execution_status='running'",*(ep.origin for ep in eps))[0][0]
                return actual if actual==len(eps) else None
            active=checked(running)
            print("wave active",active,file=sys.stderr,flush=True)
            max_active=max(max_active, active)
            for ep in eps: ep.start.set()
            checked(lambda:all(ep.ready.is_set() for ep in eps))
            print("team ready",*[ep.label for ep in eps],file=sys.stderr,flush=True)
            # Every child is a genuine native memory Session of this primary Turn.
            for ep in eps:
                target={'session_id':ep.receipt['target_session_id']}
                native_rows=h.call('session.delegations',target=target)
                parent=next(r for r in native_rows['incoming'] if r['task_message_id']==ep.receipt['task_message_id'])
                assert parent['target']['agent_id']==srv.primary_agents[ep.project],parent
                for m,r in ep.children.items():
                    child=next(x for x in native_rows['outgoing'] if x['task_message_id']==r['task_message_id'])
                    assert child['caller']['session_id']==target['session_id'] and child['parent_task_message_id']==parent['task_message_id'],child
                    assert child['target']['session_id']==r['session_id'] and child['target']['agent_id']==srv.member_agent,child
                    assert h.call('session.get',target={'session_id':r['session_id']})['mode']=='memory'
                    srv.mem_count+=1
                assert rows(db,"SELECT kind FROM reports WHERE source_event_id=?",ep.origin)==[('progress',)]
            if mix:
                ep=eps[0];ep.expected_steer=True
                foreign=next((x for x in eps if x.project!=ep.project),None)
                if foreign:ep.foreign_child=foreign.children['B']['session_id']
                p=packet('STEER:'+ep.label,ep.task_id);steer_origins.append(p['message_id'])
                submit([p])
                checked(lambda:ep.label in srv.received_steer and finished(p['message_id']))
            for ep in eps: ep.go.set()
            for ep in eps:
                checked(lambda:rows(db,"SELECT id FROM executions WHERE id=? AND execution_status='completed' AND delivery_status='accepted'",ep.receipt['execution_id']))
                f=checked(lambda:finished(ep.origin))
                assert len(f)==1, (ep.label, f)
                r=rows(db,"SELECT kind,execution_id,summary FROM reports WHERE source_event_id=? ORDER BY created_at",ep.origin)
                assert len(r)==2 and {x[0] for x in r}=={'progress','ready'} and {x[1] for x in r}=={ep.receipt['execution_id']},r
                assert ep.completed_children=={'A','B'} and ep.member_notes=={'A','B'},(ep.label,ep.completed_children, ep.member_notes)
                completed.append(ep)
                checked(lambda:ep.label in srv.received_status)
            if mix:
                checked(lambda:all(finished(q) for q in questions+helper_origins+steer_origins))
            wave_times.append(round(time.monotonic()-begin,3))
            print("wave completed",*[ep.label for ep in eps],wave_times[-1],file=sys.stderr,flush=True)

        # A successful mixed workload, followed by two explicit continuations
        # on the same Task; no automatic continuation or extra business Task.
        with native(a.host,base) as h:
            checked(lambda:call(db,'status',{})['host_ready'])
            if a.capacity_only:
                ep=srv.episode('CAPACITY:R1','A')
                submit([new_packet(ep)])
                checked(lambda:ep.receipt)
                ep.start.set()
                checked(ep.ready.is_set)
                assert list(ep.children)==['A'] and srv.capacity_error
                roster=h.call('session.delegations',target={'session_id':ep.receipt['target_session_id']})
                assert len(roster['incoming'])==1 and len(roster['outgoing'])==1,roster
                ep.go.set()
                checked(lambda:finished(ep.origin))
                progress=rows(db,'SELECT kind,summary FROM reports WHERE source_event_id=? ORDER BY created_at',ep.origin)
                assert len(progress)==2 and {k for k,_ in progress}=={'progress','paused'},progress
                assert rows(db,'SELECT status FROM tasks WHERE id=?',ep.task_id)==[('in_progress',)]
                assert len(finished(ep.origin))==1 and finished(ep.origin)[0][2] is None
                return dict(inference='scripted local', max_active_delegations=2,
                    host_sha256=hashlib.file_digest(a.host.open('rb'),'sha256').hexdigest(),
                    extension_sha256=hashlib.file_digest(a.extension.open('rb'),'sha256').hexdigest(),
                    active_primary_plus_memory_member=2, second_member_denied_by_actual_host=True,
                    native_fault=srv.capacity_error, native_child_count=1, reports=progress,
                    no_false_ready=True, user_message='No usable final report; incomplete.',
                    actual_primary_completed_child=True)
            for w in range(a.waves):
                eps=[srv.episode(f'T{w*a.parallel+j:03d}:R1','A' if (w+j)%2==0 else 'B')
                    for j in range(a.parallel)]
                wave(h,eps)
            first=completed[0]
            for j in range(a.reuse):
                later=srv.episode(f'{first.root}:R{j+2}',first.project,first)
                wave(h,[later],mix=False)
                assert later.receipt['target_session_id']==first.receipt['target_session_id'], (first.receipt,later.receipt)
                assert later.receipt['task_message_id']!=first.receipt['task_message_id']
            continued=[ep for ep in completed if ep.root==first.root]
            assert len({ep.receipt['task_message_id'] for ep in continued})==a.reuse+1
            assert len({rows(db,"SELECT execution_turn_id FROM executions WHERE id=?",ep.receipt['execution_id'])[0][0] for ep in continued})==a.reuse+1
            # Host owns memory retention. Hosts may keep idle memory Sessions
            # until their own finite retention budget is reached. Observe actual
            # readback without demanding immediate deletion of every member.
            members={child['session_id'] for ep in completed for child in ep.children.values()}
            helpers={r[0] for r in rows(db,"SELECT target_session_id FROM executions WHERE task_id IS NULL AND dispatch_status='accepted'")}
            def memory_observation():
                counts=dict(retained=0,reclaimed=0,member_reclaimed=0,helper_reclaimed=0)
                for sid in members|helpers:
                    try:
                        info=h.call('session.get',target={'session_id':sid})
                    except RuntimeError as err:
                        assert 'AGENT_SESSION_NOT_FOUND' in str(err),str(err)
                        counts['reclaimed']+=1
                        counts['member_reclaimed' if sid in members else 'helper_reclaimed']+=1
                    else:
                        assert info['mode']=='memory',info
                        counts['retained']+=1
                return counts
            m=memory_observation()
            if len(members|helpers)>64:
                def within_budget():
                    seen=memory_observation()
                    return seen if seen['retained']<=64 else None
                m=checked(within_budget,timeout=15)
            m.update(created_members=len(members),created_helpers=len(helpers),stock_retention_budget=64)

            interrupted=srv.episode('INTERRUPTED:R1','A')
            interrupted.crash=True
            submit([new_packet(interrupted)])
            checked(lambda:interrupted.receipt)
            interrupted.start.set()
            checked(interrupted.ready.is_set)
            checkpoint=rows(db,"SELECT id,task_id,execution_id,summary,evidence,details FROM reports WHERE source_event_id=?",interrupted.origin)
            assert len(checkpoint)==1 and json.loads(checkpoint[0][5])['kind']=='progress',checkpoint
            old_inc=rows(db,"SELECT host_incarnation FROM executions WHERE id=?",interrupted.receipt['execution_id'])[0][0]
            h.p.kill();h.p.wait(timeout=10)
        interrupted.go.set()
        with native(a.host,base) as h:
            checked(lambda:call(db,'status',{})['host_ready'])
            recovered=srv.episode('AFTER_RESTART:R1','B')
            wave(h,[recovered])
            assert rows(db,"SELECT id,task_id,execution_id,summary,evidence,details FROM reports WHERE source_event_id=?",interrupted.origin)==checkpoint
            old=rows(db,"SELECT id,dispatch_status,execution_status,delivery_status FROM executions WHERE origin_event_id=?",interrupted.origin)
            assert len(old)==1 and old[0][2]!='completed' and not finished(interrupted.origin),old
            new_inc=rows(db,"SELECT host_incarnation FROM executions WHERE id=?",recovered.receipt['execution_id'])[0][0]
            assert old_inc!=new_inc
            task_origins=a.waves*a.parallel+2
            assert rows(db,"SELECT COUNT(*) FROM tasks")==[(task_origins,)]
            # Assignments are per execution except eligible durable Worker reuse.
            native_execs=rows(db,"SELECT task_id,origin_event_id,id,target_session_id,execution_turn_id,task_message_id FROM executions WHERE task_id IS NOT NULL")
            assert len(native_execs)==len(completed)+1,native_execs
            assert len(set(x[2] for x in native_execs))==len(native_execs)
            assert set(x[2] for x in native_execs)=={ep.receipt['execution_id'] for ep in completed+[interrupted]}
            assert rows(db,"SELECT COUNT(*) FROM reports WHERE task_id IS NOT NULL AND kind='ready'")==[(len(completed),)]
            public_origins=[ep.origin for ep in completed]+questions+helper_origins+steer_origins
            assert all(len(finished(mid))==1 for mid in public_origins)
            distinct=rows(db,"SELECT COUNT(DISTINCT target_session_id) FROM executions WHERE task_id IS NOT NULL")[0][0]
            assert distinct==task_origins,distinct
            assert not srv.errors,srv.errors
            assert srv.scope_denials==sum(bool(ep.foreign_child) for ep in completed),srv.scope_denials
            steer_count=sum('router' in ep.parents_notes for ep in completed)
            assert srv.send_count==11*len(completed)+steer_count,srv.send_count
            def final_ms(origins):
                samples=[rows(db,"SELECT a.received_at-b.received_at FROM events a JOIN events b ON b.id=a.reply_to WHERE b.id=? AND a.direction='reply' AND a.kind IN ('answer','result_card')",e)[0][0] for e in origins]
                return dict(n=len(samples),p50=statistics.median(samples),
                    p95=sorted(samples)[(95*len(samples)+99)//100-1],max=max(samples))
            completion_ms=dict(project=final_ms([ep.origin for ep in completed]),
                ordinary_question=final_ms(questions),one_time_helper=final_ms(helper_origins),
                steer=final_ms(steer_origins))
            return dict(test_boundary='real Host, Extension process, native Agent tools, IPC and SQLite',
                inference='deterministic local scripted SSE; not autonomous model quality',
                host_sha256=hashlib.file_digest(a.host.open('rb'),'sha256').hexdigest(),
                extension_sha256=hashlib.file_digest(a.extension.open('rb'),'sha256').hexdigest(),
                waves=a.waves,wave_width=a.parallel,actual_peak_simultaneous_primary_executions=max_active,
                distinct_business_tasks=task_origins,completed_primary_executions=len(completed),
                completed_business_ready_reports=len(completed),native_memory_children_verified=srv.mem_count,
                actual_native_send_acceptances=srv.send_count,actual_worker_wait_or_inspect_attempts=srv.wait_count,
                primary_status_messages_seen_by_router=len(srv.received_status),steers_seen_by_primary=steer_count,
                send_breakdown=dict(primary_to_member=4*len(completed),member_to_primary=4*len(completed),
                    sibling_to_sibling=2*len(completed),primary_to_router=len(completed),router_to_primary=steer_count),
                unrelated_questions_answered=len(questions),one_time_helpers=len(helper_origins),
                user_ingress_count=len(durations),public_final_replies=len(public_origins),duplicate_finals=0,
                child_members_with_business_assignments=0,cross_team_send_rejections=srv.scope_denials,
                project_scopes=list(srv.project_scope.values()),distinct_native_primary_agent_profiles=len(set(srv.primary_agents.values())),
                scope_checks='Every actual Worker/member request checked against unrelated task & private canaries.',
                same_task_additional_continuations=a.reuse,all_same_worker_session=True,each_native_turn_and_delegation_distinct=True,
                interruption='real SIGKILL at committed progress before final',exact_progress_survived=True,
                post_restart_old_execution=old[0][1:],automatic_restarts=0,false_interrupted_final_replies=0,
                independent_new_project_and_question_after_restart=True,memory_retention_observed_before_restart=m,
                model_requests=srv.model_requests,model_requests_total=sum(srv.model_requests.values()),
                actual_provider_tool_calls=len(srv.issued),ack_ms_p50=round(statistics.median(durations),2),
                ack_ms_p95=round(sorted(durations)[(95*len(durations)+99)//100-1],2),ack_ms_max=round(max(durations),2),
                final_reply_latency_ms=completion_ms,per_wave_elapsed_s=wave_times,total_elapsed_s=round(time.monotonic()-start,3),
                shipped_roles_verified_at_model_boundary=srv.prompt_checks)
    except Exception:
        print(json.dumps(dict(errors=srv.errors, failure_context=srv.failure_context, last_calls=srv.issued[-30:],
            episodes={k:dict(stage=e.stage,receipt=e.receipt,children=list(e.children),
                parent_notes=list(e.parents_notes),member_notes=list(e.member_notes),completed_children=list(e.completed_children))
                for k,e in srv.episodes.items()}),ensure_ascii=False),flush=True)
        raise
    finally:
        for ep in srv.episodes.values():ep.release()
        srv.shutdown();srv.server_close();thread.join()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for key in ('stock','host','extension'): p.add_argument('--'+key,type=lambda s:Path(s).resolve(),required=True)
    p.add_argument('--waves',type=int,default=10)
    p.add_argument('--parallel',type=int,default=3,choices=(1,2,3))
    p.add_argument('--reuse',type=int,default=2)
    p.add_argument('--capacity-only',action='store_true')
    a=p.parse_args()
    assert a.waves>0 and a.reuse>=2
    with tempfile.TemporaryDirectory(prefix='sa281-primary-pressure-') as d:
        print(json.dumps(exercise(a,Path(d)),indent=2,ensure_ascii=False))
