"""Real Host/Extension boundary QA; inference runs against a loopback scripted provider.
All inputs are synthetic, no credentials. Inspect entire actual provider requests, not only prepared briefs.
Only project directory rows are preseeded; user events, Tasks, Reports, proposals and files use real APIs.
"""
import argparse
import contextlib
import json
import re
import shutil
import sqlite3
import tempfile
import threading
import time
from pathlib import Path

from host_executor_e2e import Script, accepted_dispatch, objects, payload, tools
from native_host import call, native, prepare, uid, wait_for, write_json


def rows(db, sql, *values):
    with contextlib.closing(sqlite3.connect("file:" + str(db) + "?mode=ro", uri=True)) as c:
        return c.execute(sql, values).fetchall()


class Trace(Script):
    def __init__(self):
        super().__init__()
        self.project = {p: uid() for p in ('A', 'B')}
        self.keys = {x: 'private-evidence-' + uid() for x in ('A1','A2','B1','A3','A4','A5')}
        self.by_batch = {}
        self.inputs = []
        self.checkpoint = threading.Event()
        self.continue_work = threading.Event()
        self.inflight = threading.Event(); self.continue_proposal = threading.Event(); self.stale_bid = None; self.stale_reply = None

    def step(self, req):
        messages, kind = req['messages'], req['model']
        last = messages[-1]
        try: response = payload(messages) if last['role'] == 'tool' else {}
        except RuntimeError as error:
            if kind!='fixture-maintenance' or not self.continue_proposal.is_set():raise
            response={'error':str(error)}
        if kind == 'fixture-maintenance':
            batches = [v for m in messages if m['role'] == 'user' for v in objects(str(m['content']))
                       if isinstance(v, dict) and v.get('batch_id') and v.get('candidates')]
            batch = batches[-1]
            candidate = batch['candidates'][0]
            bid = batch['batch_id']; section = candidate['heading_key']
            # Capture before producing any token; includes real system, user, tool and assistant history.
            transcript = json.dumps(messages, ensure_ascii=False)
            self.inputs.append((section, bid, [k for k,token in self.keys.items() if token in transcript]))
            stage = self.by_batch.get(bid, 0)
            self.by_batch[bid] = stage + 1
            if stage == 0:
                return 'superagent_recall', dict(action='get',source_ref=candidate['report_id'])
            if stage == 1:
                assert self.keys[section] in response.get('text',''), (section,'real_recall',response,'last_tool',last.get('content','')[:600])
                if section=='A5' and not self.inflight.is_set():
                    self.stale_bid=bid;self.inflight.set()
                    assert self.continue_proposal.wait(18),'test did not release old maintenance inference'
                return 'superagent_memory', dict(action='propose_patch',scope=candidate['scope'],
                      doc_ref=candidate['doc_ref'],heading_key=section,candidate_refs=[candidate['candidate_id']],
                      change='add',observed_revision=0,target_section=self.keys[section],
                      reason='Scoped synthetic evidence.',evidence=[candidate['report_id']])
            if bid==self.stale_bid:
                self.stale_reply=response
                return None
            assert response.get('status')=='proposed', response
            return None

        if kind == 'fixture-worker':
            matches = re.findall(r'case:([AB][1-5])', '\n'.join(str(m['content']) for m in messages if m['role']=='user'))
            label = matches[-1]
            if last['role'] != 'tool':
                return 'superagent_report', dict(kind='progress',summary='Milestone '+label,evidence=['fixture:stage'],
                                                   next_step='Verify and file the final report.')
            if any(r.get('role')=='assistant' and 'progress' in str(r.get('tool_calls','')) for r in messages):
                stage = self.stages.get(label, 0)
                self.stages[label] = stage + 1
                if stage == 0:
                    if label == 'A1':
                        self.checkpoint.set()
                        assert self.continue_work.wait(18), 'test did not release Worker'
                    token = self.keys[label]
                    return 'superagent_report', dict(kind='ready',summary=token,evidence=['fixture:build'],
                       knowledge_candidates=[dict(candidate_kind='lesson',scope='owner',doc_ref='projects/'+self.project[label[0]]+'/LESSONS.md',
                         heading_key=label,claim=token,reason='Observed synthetic evidence.',evidence=['this_report'])])
            return None

        if last['role']!='tool': return 'superagent_inbox', dict(action='claim',limit=1)
        v=response
        if 'items' in v:
            if not v['items']: return None
            ev=v['items'][0]; self.shared['event']=ev['event_id']
            if ev['kind']=='trigger_result':
                report=ev.get('payload',{}).get('report_id')
                if report:
                    return 'superagent_reply',dict(kind='answer',event_id=ev['event_id'],text='Fixture report available.',report_id=report,finish_input=True)
                return 'superagent_inbox',dict(action='finish',event_id=ev['event_id'])
            if ev['dispatches']: return 'superagent_inbox',dict(action='finish',event_id=ev['event_id'])
            if ev['text'].startswith('case:'):
                label=ev['text'][5:]; self.shared['label']=label
                return 'superagent_task',dict(action='create',event_id=ev['event_id'],title=label,goal='Verify '+label,
                                               scope='owner',project_id=self.project[label[0]])
            return 'superagent_reply',dict(kind='answer',event_id=ev['event_id'],text='Independent fixture answer.',finish_input=True)
        if 'task_message_id' in v:
            accepted_dispatch(v)
            return 'superagent_inbox',dict(action='finish',event_id=self.shared['event'])
        if 'task_id' in v and 'revision' in v and 'execution_id' not in v:
            return 'superagent_assign',dict(action='dispatch',task_id=v['task_id'],expected_revision=v['revision'],
                event_id=self.shared['event'],executor_kind='worker',brief='Verify case:'+self.shared['label'])
        if v.get('state')=='handled' or 'direction' in v or 'reply_event_id' in v:
            return 'superagent_inbox',dict(action='claim',limit=1)
        return None


def configure(args, base, provider, maintenance=True):
    db=prepare(args.host,args.extension,args.stock,base,provider.server_port,'auto')
    cfg=base/'config'; hp=cfg/'host.json'; xp=cfg/'extensions.json'
    hc=json.loads(hp.read_text()); ext=json.loads(xp.read_text())
    backend=ext['extensions']['superagent']['backend']; opt=backend['settings']; router=opt['router_session']
    # Install the shipped Extension roles without replacing the stock Host prompts.
    provider.prompt_checks={};provider.role_text={}
    for file in (Path(__file__).resolve().parents[2]/'example'/'roles').glob('sa-*.json'):
        role=file.stem[3:];role_spec=json.loads(file.read_text())
        provider.role_text[role]=role_spec['instructions'].strip();shutil.copyfile(file,cfg/'roles'/file.name)
    step=provider.step
    def with_roles(req):
        role=req['model'].removeprefix('fixture-') if req['model'].startswith('fixture-') else 'router'
        if role not in provider.prompt_checks:
            text='\n'.join(m['content'] for m in req['messages'] if m['role'] in ('system','developer') and isinstance(m['content'],str))
            tags=[k for k in ['host_instructions','role_instructions','session_context','subagent_protocol'] if '<'+k+'>' in text]
            assert provider.role_text[role] in text,(role,'shipped role missing at model boundary',tags)
            expected=('host_instructions','role_instructions') if role=='maintenance' else ('host_instructions','role_instructions','session_context','subagent_protocol')
            assert set(expected)<=set(tags),(role,'missing native tags',tags)
            provider.prompt_checks[role]=dict(native_tags=tags,complete_shipped_role_in_system=True)
        return step(req)
    provider.step=with_roles
    rt=tools('agent','superagent_task','superagent_assign','superagent_reply','superagent_inbox')
    hc['tools']=rt+tools('superagent_report','superagent_memory','superagent_recall')
    path=next((cfg/'agents').glob('*.json')); root=json.loads(path.read_text())
    root['role']='sa-router';root['session_defaults']['tools']=rt;write_json(path,root)
    secondary='maintenance' if maintenance else 'helper'
    for role, allow in [('worker',['agent','superagent_report']),(secondary,['superagent_recall','superagent_memory'] if maintenance else ['agent','superagent_report','superagent_recall','superagent_memory'])]:
        model=dict(hc['models'][0],name='provider/'+role,model='fixture-'+role); hc['models'].append(model)
        child=dict(root,key=role,name=role,role='sa-'+role,session_defaults=dict(root['session_defaults'],tools=tools(*allow),
                   model=model['name'],execution={'approval':'auto'},web_search='off'))
        write_json(cfg/'agents'/(role+'.json'),child)
    write_json(hp,hc)
    with native(args.host,base) as h:
        ag={r['name']:r['id'] for r in h.call('agent.list')['items']}
        template=json.loads((Path(__file__).resolve().parents[2]/'example/extensions.json').read_text())
        shipped=template['extensions']['superagent']['backend']['settings']
        opt['notes_write_mode']=shipped.get('notes_write_mode','suggest')  # install manifest, do not force managed
        opt.update(worker_agents=[ag['worker']],helper_agents=[ag[secondary]],
                   knowledge_maintenance=dict(mode='idle',helper_agent=ag[secondary]) if maintenance else dict(mode='off'))
        backend['grants']['automation']['agents'].extend([ag['worker'],ag[secondary]])
        s=h.call('session.get',target={'session_id':router})
        h.call('session.update',target={'session_id':router},operation_id=uid(),binding=dict(mode='revision',binding_revision=s['binding_revision']),
               expected_config_revision=s['config_revision'],changes={'config':dict(role=h.call('agent.get',target={'agent_id':opt['router_agent'],'host_id':h.call('agent.list')['items'][0]['host_id']})['config']['role'],tools=rt,web_search='off',execution={'approval':'auto'})})
        # Wait for real ledger initialization before stopping this fixture Host and seeding projects.
        wait_for(lambda: call(db,"status",{}).get("host_ready"))
    write_json(xp,ext)
    # Only synthetic project directory records are seeded, not candidate rows or native histories.
    with sqlite3.connect(db) as c:
        c.executemany("INSERT INTO projects(id,name,scope,updated_at) VALUES(?,?,'owner',1)",[(i,p) for p,i in provider.project.items()])
    return db


def exercise(args, base):
    srv=Trace();thread=threading.Thread(target=srv.serve_forever,daemon=True);thread.start()
    out=dict(inference='scripted local provider; not model quality',test_boundary='real native Host, Extension, IPC, SQLite and Markdown')
    try:
        db=configure(args,base,srv);notes=db.parent/'notes';batches={}
        def checked(fn, timeout=24):
            def run():
                if srv.errors:raise AssertionError(srv.errors)
                return fn()
            return wait_for(run,timeout)
        def chat(text):
            mid=uid();call(db,'chat_send',dict(message_id=mid,operation_id=uid(),text=text));return mid
        def saved(label):
            return rows(db,"SELECT b.session_id,b.id FROM k_candidates c JOIN k_batches b ON b.id=c.batch WHERE c.heading=? AND c.status='saved' AND b.status='settled'",label)
        def step(label):
            origin=chat('case:'+label)
            if label=='A1':
                checked(srv.checkpoint.is_set)
                # This is read from a distinct SQLite connection while worker is mid-turn.
                persisted=rows(db,"SELECT r.summary,r.details FROM reports r WHERE r.source_event_id=? AND r.kind='progress'",origin)
                assert len(persisted)==1 and json.loads(persisted[0][1])['next_step']=='Verify and file the final report.'
                assert not rows(db,"SELECT id FROM events WHERE reply_to=? AND kind IN ('answer','result_card')",origin)
                start=time.monotonic(); other=chat('Separate foreground question')
                out['ingress_ms_while_worker_active']=round((time.monotonic()-start)*1000,2)
                srv.continue_work.set()
                checked(lambda:rows(db,"SELECT id FROM events WHERE reply_to=? AND direction='reply'",other))
                out['progress_committed_before_worker_finished']=True
            try: batches[label]=checked(lambda:saved(label))[0]
            except Exception as exc:
                raise AssertionError((label,rows(db,"SELECT status,note FROM k_batches"),rows(db,"SELECT heading,status FROM k_candidates"),
                                      rows(db,"SELECT execution_status,delivery_status,diagnostic FROM executions"),call(db,'status',{}).get('maintenance'),srv.errors)) from exc
            actual=(notes/'projects'/srv.project[label[0]]/'LESSONS.md')
            assert srv.keys[label] in actual.read_text(), label
        def state(h):checked(lambda:call(db,'status',{})['host_ready'])
        with native(args.host,base) as h:
            state(h)
            assert not list(notes.rglob('*.md')) and not srv.inputs
            call(db,'memory_change',dict(action='run_maintenance',operation_id=uid()))
            time.sleep(.45)
            assert not list(notes.rglob('*.md')) and not srv.inputs
            out['empty_maintenance_no_model_or_md']=True
            step('A1');step('A2');step('B1')
            assert batches['A1'][0]==batches['A2'][0] and batches['A1'][0]!=batches['B1'][0],batches
            assert all('A1' not in keys and 'A2' not in keys for label,_,keys in srv.inputs if label=='B1'),srv.inputs
            out['same_project_reused_and_other_project_clean']=True
            def change(label, op, **extra):
                doc='projects/'+srv.project[label[0]]+'/LESSONS.md'
                rev=rows(db,"SELECT revision FROM k_sections WHERE doc=? AND heading=?",doc,label)[0][0]
                return call(db,'memory_change',dict(action=op,scope='owner',doc_ref=doc,heading_key=label,expected_revision=rev,
                            operation_id=uid(),reason='Explicit synthetic QA request.',**extra))
            change('A1','doc_forget')
            f=notes/'projects'/srv.project['A']/'LESSONS.md'
            assert srv.keys['A1'] not in f.read_text()
            change('A2','doc_put',value='Updated synthetic finding.')
            assert srv.keys['A2'] not in f.read_text()
        with native(args.host,base) as h:
            state(h);step('A3');step('A4')
            for label,_,keys in srv.inputs:
                if label in ('A3','A4'):
                    assert not {'A1','A2','B1'}.intersection(keys),(label,keys)
            assert batches['A3'][0]!=batches['A1'][0] and batches['A3'][0]==batches['A4'][0],batches
            assert all(t not in f.read_text() for t in (srv.keys['A1'],srv.keys['A2']))
            assert all('doc'!=row.get('source_type') for k in ('A1','A2') for row in call(db,'search',dict(query=srv.keys[k]))['items'] if srv.keys[k] in str(row))
            out['correct_forget_restart_model_bound_clean']=True
            chat('case:A5');checked(srv.inflight.is_set)
            change('A3','doc_forget')  # invalidate a live model-bound generation after recall but before proposal
            srv.continue_proposal.set()
            def finalized_old():
                result=rows(db,"SELECT status FROM k_batches WHERE id=?",srv.stale_bid)
                return result and result[0][0] not in ('active','prepared','settling')
            checked(finalized_old)
            assert not rows(db,"SELECT id FROM k_candidates WHERE batch=? AND status='saved'",srv.stale_bid),'late stale batch committed'
            assert srv.keys['A3'] not in f.read_text()
            out['inflight_invalidated_batch_no_saved_candidate']=True
            out['maintenance_observations']=[dict(section=s,batch=b,present_fixture_labels=k) for s,b,k in srv.inputs]
            out['session_by_section']={k:v[0] for k,v in batches.items()}
            out['progress_after_restart']=len(rows(db,"SELECT id FROM reports WHERE kind='progress'"))
        # An old external notes directory is not silently promoted to a writable installation.
        custom=base/'operator-notes';custom.mkdir(mode=0o700)
        original='# External note\n\nUntouched fixture.\n';(custom/'MEMORY.md').write_text(original)
        xp=base/'config/extensions.json';cfg=json.loads(xp.read_text());opt=cfg['extensions']['superagent']['backend']['settings']
        opt.update(notes_dir=str(custom),knowledge_maintenance={'mode':'off'})
        for explicit in (True,False):
            if explicit:opt['notes_write_mode']='suggest'
            else:opt.pop('notes_write_mode',None)
            write_json(xp,cfg)
            with native(args.host,base) as h:
                state(h)
                response=call(db,'memory_change',dict(action='doc_put',scope='owner',doc_ref='WORKFLOWS.md',heading_key='External test',
                              value='Would add a workflow.',expected_revision=0,operation_id=uid(),reason='Synthetic proposal'))
                assert response['status']=='suggested' and not response['file_changed'],response
                assert (custom/'MEMORY.md').read_text()==original and not (custom/'WORKFLOWS.md').exists()
        out['explicit_and_omitted_custom_root_stay_suggest']=True
        assert not srv.errors,srv.errors
        out['model_bound_role_checks']=srv.prompt_checks
        return out
    finally:
        srv.continue_work.set();srv.continue_proposal.set();srv.shutdown();srv.server_close();thread.join()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    p.add_argument('--keep',type=Path)
    args=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='sa-next-qa-') as d:
        base=args.keep or Path(d)
        if args.keep:base.mkdir(mode=0o700)
        print(json.dumps(exercise(args,base),indent=2))
