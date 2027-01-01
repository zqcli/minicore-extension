"""T22: pinned real MiniCore, normal Automation + native delegation + actual files.
Only inference is a deterministic, single-slot local service. No accounts or network services.
"""
import argparse
import json
import sqlite3
import tempfile
import threading
import time
from pathlib import Path

from host_executor_e2e import accepted_dispatch, Script, objects, payload, tools
from native_host import call, native, prepare, uid, wait_for, write_json


class KnowledgeProvider(Script):
    def __init__(self):
        super().__init__()
        self.slot = threading.Lock()
        self.held = threading.Event()
        self.resume = threading.Event()

    def step(self, request):
        with self.slot:
            role, messages = request['model'], request['messages']
            last = messages[-1]
            v = payload(messages) if last['role'] == 'tool' else {}
            n = self.stages.get(role, 0)
            self.stages[role] = n + 1
            self.all_inputs.append((role,n,last['role'],str(last.get('content',''))[:250]))
            if n == 0 and role not in ('fixture-worker', 'fixture-maintenance'):
                # Actual Host-projected input; do not merely check a source string.
                assert any('Superagent 收件箱唤醒。使用 superagent_inbox 领取待处理输入。此次唤醒本身不授予任何操作权限。' in str(m.get('content',''))
                           for m in messages if m['role'] == 'user')
                spec = next(t['function'] for t in request['tools'] if t['function']['name'] == 'superagent_inbox')
                assert '仅 Router 可用；不要等待执行者完成。' in spec['description']

            if role == 'fixture-maintenance':
                if n == 0:
                    assert any('仅评估这批有限且有明确授权范围的知识候选项。' in str(m.get('content',''))
                               and '不得恢复已纠正或遗忘的事实。' in str(m.get('content',''))
                               for m in messages if m['role'] == 'user')
                    self.held.set()
                    assert self.resume.wait(8), 'test did not release shared model slot'
                    self.candidate = next(o for m in messages for o in objects(str(m.get('content',''))) if 'batch_id' in o and 'candidates' in o)['candidates'][0]
                    return 'superagent_recall', dict(action='get', source_ref=self.candidate['report_id'])
                if n == 1:
                    c = self.candidate
                    assert v['source_ref'] == c['report_id'] and 'Release finding' in v['text'], v
                    return 'superagent_memory', dict(action='propose_patch', scope=c['scope'], doc_ref=c['doc_ref'], heading_key=c['heading_key'],
                            candidate_refs=[c['candidate_id']], change='add', observed_revision=0, observed_section=None,
                            target_section='The fixture release passed from an isolated workspace.', reason='Supported by scoped report.', evidence=[c['report_id']])
                assert v['status'] == 'proposed' and v['authority_changed'] is False, v
                return None
            if role == 'fixture-worker':
                if n == 0:
                    return 'superagent_report', dict(kind='ready', summary='Release finding', evidence=['fixture:isolated-build'], knowledge_candidates=[
                        dict(candidate_kind='lesson',scope='owner',doc_ref='LESSONS.md',heading_key='Build isolation',
                             claim='Build from an isolated workspace.', reason='Observed on the release fixture.',evidence=['this_report'])])
                return None
            if last['role'] != 'tool':
                return 'superagent_inbox', dict(action='claim',limit=1)
            if 'items' in v:
                if not v['items']: return None
                incoming = v['items'][0]
                if incoming['kind']=='trigger_result':
                    self.shared['result_event'] = incoming['event_id']
                    self.shared['result_report'] = incoming['report_id'] if 'report_id' in incoming else incoming['payload']['report_id']
                    return 'superagent_recall',dict(action='get',source_ref=self.shared['result_report'])
                if incoming['dispatches']:
                    return 'superagent_inbox',dict(action='finish',event_id=incoming['event_id'])
                if incoming['text'] == 'Verify the release.':
                    self.shared['origin'] = incoming['event_id']
                    return 'superagent_task', dict(action='create',event_id=incoming['event_id'],title='Release check',goal='Verify the release.',scope='owner')
                return 'superagent_reply', dict(kind='answer',event_id=incoming['event_id'],text='Independent response: '+incoming['text'],finish_input=True)
            if v.get('source_type') == 'report' and v.get('source_ref') == self.shared.get('result_report'):
                return 'superagent_reply',dict(kind='answer',event_id=self.shared['result_event'],text=v['text'],report_id=v['source_ref'],finish_input=True)
            if 'task_message_id' in v:
                accepted_dispatch(v)
                return 'superagent_inbox',dict(action='finish',event_id=self.shared['origin'])
            if 'task_id' in v and 'execution_id' not in v and n==2:
                return 'superagent_assign',dict(action='dispatch',task_id=v['task_id'],expected_revision=1,event_id=self.shared['origin'],executor_kind='worker',brief='Verify build from the isolated workspace.')
            if v.get('state')=='handled' or 'direction' in v or 'kind' in v or 'reply_event_id' in v:
                return 'superagent_inbox',dict(action='claim',limit=1)
            return None


def exercise(args,base,approval):
    server=KnowledgeProvider()
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        db=prepare(args.host,args.extension,args.stock,base,server.server_port,'auto')
        cfg=base/'config'; hp=cfg/'host.json'; xp=cfg/'extensions.json'
        hc=json.loads(hp.read_text()); ext=json.loads(xp.read_text())
        backend=ext['extensions']['superagent']['backend']; opt=backend['settings']; router=opt['router_session']
        router_tools=tools('agent','superagent_task','superagent_assign','superagent_reply','superagent_inbox','superagent_recall')
        hc['tools']=router_tools+tools('superagent_report','superagent_memory')
        root_path=next((cfg/'agents').glob('*.json')); root=json.loads(root_path.read_text())
        root['session_defaults']['tools']=router_tools;write_json(root_path,root)
        for role, names in [('worker',['superagent_report']),('maintenance',['superagent_recall','superagent_memory'])]:
            model=dict(hc['models'][0],name='provider/'+role,model='fixture-'+role);hc['models'].append(model)
            child=dict(root,key=role,name=role,session_defaults=dict(root['session_defaults'],tools=tools(*names),model=model['name'],
                       execution={'approval':approval if role=='maintenance' else 'auto'},web_search='off'))
            write_json(cfg/'agents'/(role+'.json'),child)
        write_json(hp,hc)
        with native(args.host,base) as h:
            ag={r['name']:r['id'] for r in h.call('agent.list')['items']}
            opt.update(worker_agents=[ag['worker']],helper_agents=[ag['maintenance']],notes_write_mode='managed',
                       knowledge_maintenance=dict(mode='manual',helper_agent=ag['maintenance']))
            backend['grants']['automation']['agents'].extend([ag['worker'],ag['maintenance']])
            conf=h.call('session.get',target={'session_id':router})
            h.call('session.update',target={'session_id':router},operation_id=uid(),binding=dict(mode='revision',binding_revision=conf['binding_revision']),
                   expected_config_revision=conf['config_revision'],changes={'config':{'tools':router_tools,'web_search':'off','execution':{'approval':'auto'}}})
        write_json(xp,ext)
        def sql(q):
            with sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True) as c:return c.execute(q).fetchall()
        def checked(f):
            def check():
                if server.errors:raise AssertionError((server.errors,server.all_inputs[-5:]))
                return f()
            return wait_for(check,timeout=25)
        def chat(text):
            eid=uid()
            sent=time.monotonic()
            call(db,'chat_send',dict(message_id=eid,operation_id=uid(),text=text))
            return eid, sent, round(1000*(time.monotonic()-sent),1)
        with native(args.host,base) as h:
            wait_for(lambda:call(db,'status',{})['host_ready'])
            origin, start, _=chat('Verify the release.')
            case=lambda:call(db,'chat_page',{})['rows']
            def result(eid):
                return next((r for r in case() if r['reply_to']==eid and r['kind'] in ('answer','result_card')),None)
            checked(lambda:result(origin))
            rep_ms=round((time.monotonic()-start)*1000,1)
            rep_visible=sql("SELECT e.received_at-r.created_at FROM reports r JOIN events e ON e.report_id=r.id WHERE e.direction='reply'")[0][0]
            assert rep_visible>=0
            candidate=call(db,'memory_page',dict(view='candidates'))['items'][0]
            assert candidate['status']=='pending', candidate
            assert sql("select execution_status,delivery_status from executions")==[('completed','accepted')]
            call(db,'memory_change',dict(action='run_maintenance',operation_id=uid()))
            checked(server.held.is_set)
            sid=sql("select session_id from k_batches where status='active'")[0][0]
            info=h.call('session.get',target=dict(session_id=sid))
            assert info['agent_id']==ag['maintenance'] and info['origin']['kind']=='automation' and sid!=router and info['mode']=='persistent', info
            inputs=[chat('Separate foreground question '+str(i)) for i in range(3)]
            time.sleep(.35)
            assert not any(result(eid) for eid,_,_ in inputs)
            assert not (db.parent/'notes'/'LESSONS.md').exists()
            server.resume.set()
            approvals=[]; times={}
            def completed():
                if approval=='ask' and len(approvals)<2:
                    state=h.call('session.state',target=dict(session_id=sid))['data']
                    for interaction in state['pending_interactions']:
                        i=interaction['interaction_id']
                        if i not in approvals:
                            assert interaction['request']['kind']=='approval'
                            receipts=h.call('interaction.answer',target=dict(session_id=sid),operation_id=uid(),binding=dict(mode='current'),
                                            interaction_id=i,decision='allow_once')
                            assert receipts['result']['status']=='answered'
                            approvals.append(i)
                for eid,began,_ in inputs:
                    if eid not in times and result(eid): times[eid]=round(1000*(time.monotonic()-began),1)
                return (len(times)==len(inputs) and sql("select status from k_batches")==[('settled',)]
                        and h.call('session.state',target=dict(session_id=sid))['data']['status']=='idle')
            checked(completed)
            assert sql("select status from k_batches")==[('settled',)]
            assert sql("select status from k_candidates")==[('saved',)]
            assert len(approvals)==(2 if approval=='ask' else 0), approvals
            assert 'isolated workspace' in (db.parent/'notes'/'LESSONS.md').read_text()
            rows=call(db,'search',dict(query='isolated workspace'))['items']
            assert any(r['source_type']=='doc' for r in rows),rows
            print(json.dumps(dict(approval=approval,actual_host='v0.28.0',inference='scripted local single slot',native_maintenance=['persistent create','message.send','recall','propose_patch','turn.result','idle'],
                          operator_allow_once=len(approvals),foreground_receipt_ms=[entry[2] for entry in inputs],foreground_first_useful_ms=[times[id_] for id_,_,_ in inputs],
                          initial_project_result_ms=rep_ms,formal_report_recorded_to_visible_ms=rep_visible,simulated_nonpreemptible_ms=350,managed_md_searchable=True)),flush=True)
    except Exception:
        print('native knowledge diagnostic',server.stages,server.errors,server.all_inputs[-8:],flush=True)
        if 'db' in locals():
            for q in ["select status,note,session_id,turn_id from k_batches","select status from k_candidates","select slot,status from sa_host_effects","select kind,state from events"]:
                try:print(q,sql(q)[-8:])
                except sqlite3.Error:pass
        raise
    finally:
        server.resume.set();server.shutdown();server.server_close();thread.join()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    p.add_argument('--approval',choices=['auto','ask','both'],default='both');p.add_argument('--keep',type=Path)
    a=p.parse_args(); modes=['auto','ask'] if a.approval=='both' else [a.approval]
    with tempfile.TemporaryDirectory(prefix='sa-knowledge-') as tmp:
        for mode in modes:
            root=(a.keep.resolve() if a.keep else Path(tmp))/mode;root.mkdir(parents=True,mode=0o700)
            exercise(a,root,mode)
