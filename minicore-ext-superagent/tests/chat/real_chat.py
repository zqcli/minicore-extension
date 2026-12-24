#!/usr/bin/env python3
"""Async chat using unmodified MiniCore Host + real extension + deterministic SSE model.
No provider credentials needed. Results validate transport and state, not natural-language understanding.
"""
import argparse
import collections
import json
import pathlib
import re
import sqlite3
import statistics
import sys
import tempfile
import threading
import uuid
import time

HERE = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(HERE / 'tests'))
sys.path.insert(0,str(HERE))
import integration_host as fixture


def decode(value):
    try:
        return json.loads(value)
    except (ValueError, TypeError):
        return value


class Model(fixture.Model):
    def __init__(self):
        super().__init__()
        self.calls = collections.Counter()
        self.seen = collections.Counter()
        self.tasks = {}
        self.assignments = {}
        self.worker_started = {tag: threading.Event() for tag in ('A','B','C','D')}
        self.worker_release = {tag: threading.Event() for tag in self.worker_started}
        self.worker_order = []
        self.router_started = threading.Event()
        self.router_release = threading.Event()
        self.crash_started = threading.Event()
        self.crash_release = threading.Event()
        self.replies = {}
        self.sources = {}
        self.processed = set()
        self.scheduled = {}
        self.counter = 0
        self.claimed = {}
        self.report_replies = []
        self.provider_tools = set()
        self.helper_runs=0
        self.helper_started=threading.Event()
        self.helper_release=threading.Event()
        self.helper_delivered=False
        self.skip_helper_claim_once=False
        self.skipped_helper_turn=False

    def tool(self, names, cid, name, arguments):
        assert name in names, (name, names)
        self.calls[name] += 1
        return [({'tool_calls': [{'index': 0, 'id': cid, 'type':'function', 'function':{'name':name,'arguments':json.dumps(arguments)}}]},None), ({},'tool_calls')]

    @staticmethod
    def final(text):
        return [({'content':text},'stop')]

    def answer(self, body):
        msgs=body['messages']; names={x['function']['name'] for x in body.get('tools',[])}
        if not names:
            return self.final('Synthetic checkpoint.')
        for msg in msgs:
            if msg['role']=='tool': self.result.setdefault(msg['tool_call_id'],decode(msg['content']))
        last=next((str(x['content']) for x in reversed(msgs) if x['role']=='user'),'')
        def call(cid,name,args):return self.tool(names,cid,name,args)
        if 'superagent_report' in names:
            if 'ROGUE_WORKER' in last:
                if 'rogue-report' not in self.result:return call('rogue-report','superagent_report',{'kind':'ready','summary':'ROGUE MUST NOT PERSIST'})
                return self.final('ROGUE DENIED')
            tag=re.search(r'CHAT_JOB\[([A-D])\]',last)
            assert tag, last[-1000:]
            tag=tag[1]; cid='worker-report-'+tag
            if cid in self.result:return self.final('WORKER FINISHED '+tag)
            self.worker_started[tag].set()
            assert self.worker_release[tag].wait(60), 'worker gate '+tag
            self.worker_order.append(tag)
            return call(cid,'superagent_report',{'kind':'ready','summary':'DELIVERED '+tag,'evidence':['fixture:'+tag]})
        if 'superagent_task' not in names:
            self.helper_runs+=1
            self.helper_started.set();assert self.helper_release.wait(120),'helper gate'
            return self.final('HELPER TEST ANSWER 47')
        self.provider_tools.update(names)
        if any('HELPER TEST ANSWER 47' in str(x.get('content')) for x in msgs): self.helper_delivered=True
        if self.skip_helper_claim_once and not self.skipped_helper_turn and self.helper_delivered:
            self.skipped_helper_turn=True
            return self.final('Simulated Router ends this turn without claiming Helper result')
        if 'superagent_inbox' not in names:
            return self.final('NATIVE CHAT OK')
        if not any('Superagent inbox wake' in str(x['content']) for x in msgs if x['role']=='user'):
            return self.final('OTHER EVENT ACK')
        for msg in msgs:
            if msg['role']=='tool' and msg['tool_call_id'].startswith('claim-'):
                value=decode(msg['content'])
                if isinstance(value,dict):
                    for row in value.get('items',[]): self.claimed[row['id']]=row
        for mid,row in list(self.claimed.items()):
            if mid in self.processed:continue
            if row['direction']=='report':
                cid='reportreply-'+mid
                if row.get('kind')=='helper_result':
                    if 'helper-illegal-write' not in self.result:
                        return call('helper-illegal-write','superagent_task',{'action':'create','title':'helper source forbidden','goal':'must not persist','source_message_id':mid})
                    if cid not in self.result:
                        return call(cid,'superagent_reply',{'reply_to':row['reply_to'],'text':'HELPER ASYNC RESULT 47','kind':'result','report_id':row['report_id']})
                elif 'bad-report-link' not in self.result:
                    return call('bad-report-link','superagent_reply',{'reply_to':row['id'],'text':'WRONG TASK MUST NOT PERSIST','kind':'result','report_id':row['report_id'],'task_id':uuid.uuid4().hex})
                if row.get('kind')!='helper_result' and cid not in self.result:
                    args={'reply_to':row['id'],'text':'REPORT '+row['report_id'],'kind':'result','report_id':row['report_id'],'task_id':row['task_id']}
                    return call(cid,'superagent_reply',args)
                self.report_replies.append(mid)
            else:
                key=re.search(r'CHAT_REQ\[([A-Z0-9-]+)\]',row['text'])[1]
                self.sources[key]=mid
                if key=='CRASH':
                    self.crash_started.set()
                    assert self.crash_release.wait(60),'crash gate'
                if key=='HOLD':
                    self.router_started.set()
                    assert self.router_release.wait(60),'router gate'
                if key in ('JOB-A','JOB-B','JOB-C','JOB-D'):
                    tag=key[-1];create='create-'+tag;assign='assign-'+tag
                    if create not in self.result:
                        return call(create,'superagent_task',{'action':'create','title':'Same title','goal':'Fixture '+tag,'scope':'Project '+tag,'source_message_id':mid})
                    assert isinstance(self.result[create],dict), (create,self.result[create]);self.tasks[tag]=self.result[create]['id']
                    if assign not in self.result:
                        return call(assign,'superagent_assign',{'action':'create','task_id':self.tasks[tag],'worker_profile':self.worker_id,'prompt':'CHAT_JOB['+tag+']','source_message_id':mid})
                    assert isinstance(self.result[assign],dict), (assign,self.result[assign]);self.assignments[tag]=self.result[assign]['id']
                if key=='EARLY-FINISH' and 'early-finish' not in self.result:
                    return call('early-finish','superagent_inbox',{'action':'finish','message_id':mid})
                if key=='RECALL' and 'recall-first' not in self.result:
                    return call('recall-first','superagent_recall',{'action':'get','message_id':self.sources['HOLD']})
                if key=='REV-A' and 'rev-a' not in self.result:
                    return call('rev-a','superagent_task',{'action':'update','task_id':self.tasks['A'],'changes':{'goal':'Updated local-only revision two','status':'in_progress'},'source_message_id':mid})
                if key=='WRONG-SOURCE' and 'wrong-source' not in self.result:
                    return call('wrong-source','superagent_task',{'action':'create','title':'unauthorized fixture','goal':'must not persist','source_message_id':uuid.uuid4().hex})
                if key=='HELP':
                    if 'helper-create' not in self.result:
                        return call('helper-create','agent',{'action':'create','agent':self.helper_id,'member':'chat-helper','mode':'memory','allow_delegation':False,'text':'Superagent helper '+mid+'\nLookup fixture fact'})
                    if 'helper-link' not in self.result:
                        receipt=self.result['helper-create'];assert isinstance(receipt,dict),receipt
                        return call('helper-link','superagent_inbox',{'action':'link_helper','source_message_id':mid,'helper_session_id':receipt['session_id'],'helper_message_id':receipt['message_id']})
                cid='reply-'+key
                if cid not in self.result:
                    return call(cid,'superagent_reply',{'reply_to':mid,'text':'ANSWER '+key,'kind':'answer'})
                if key=='HOLD' and 'reply-hold-two' not in self.result:
                    return call('reply-hold-two','superagent_reply',{'reply_to':mid,'text':'SECOND HOLD REPLY','kind':'progress'})
            cid='finish-'+mid
            if cid not in self.result:
                return call(cid,'superagent_inbox',{'action':'finish','message_id':mid})
            self.processed.add(mid)
        # Drain once per wake; a queued followup is valid as well. Avoid a busy loop.
        last_claim=next((msg for msg in reversed(msgs) if msg['role']=='tool' and msg['tool_call_id'].startswith('claim-')),None)
        if last_claim and not decode(last_claim['content']).get('items',[]) and msgs[-1] is last_claim:
            return self.final('Inbox drained')
        self.counter+=1
        return call('claim-'+str(self.counter),'superagent_inbox',{'action':'claim','limit':8})


def percentile(values,p):
    return sorted(values)[int(p*(len(values)-1))]


def read_db(path, sql, params=()):
    with sqlite3.connect(f'file:{path}?mode=ro',uri=True) as db:
        db.row_factory=sqlite3.Row
        return [dict(r) for r in db.execute(sql,params)]


def provision(d,endpoint,exe):
    fixture.config(d,endpoint)
    with fixture.Host(exe,d) as h:
        hid=h.init['host_id']
        names={json.loads(p.read_text())['name']:p.stem for p in (HERE/'example/agents').glob('*.json')}
        ids={names[x['name']]:x['id'] for x in h.rpc('agent.list')['items']}
    fixture.config(d,endpoint,ids)
    f=d/'config/host.json'; cfg=json.loads(f.read_text()); cfg['models'][0]['context_window']=1000000
    # integration_host fixture config is inherited from the older mode, so expose the
    # real manifest's registered tool declarations and do not edit the agent profile.
    cfg['tools']=[{'name':k} for k in dict.fromkeys([x['name'] for x in cfg['tools']]+['superagent_inbox','superagent_reply'])]
    fixture.dump(f,cfg)
    router=d/'config/agents/sa-router.json'; profile=json.loads(router.read_text())
    profile['session_defaults']['tools']=[{'name':k} for k in dict.fromkeys([x['name'] for x in profile['session_defaults']['tools']]+['superagent_inbox','superagent_reply'])]
    fixture.dump(router,profile)
    return hid,ids


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',required=True,type=pathlib.Path);p.add_argument('--output',required=True,type=pathlib.Path);args=p.parse_args()
    m=Model()
    from chat_store import ChatClient
    with tempfile.TemporaryDirectory(prefix='sa-async-real-') as temp, m.serve() as endpoint:
        d=pathlib.Path(temp);hid,ids=provision(d,endpoint,args.host);m.worker_id=ids['sa-worker'];m.helper_id=ids['sa-helper']
        p=d/'config/extensions.json'; ext=json.loads(p.read_text());settings=ext['extensions']['superagent']['backend']['settings']
        # Establish configured persistent Router before starting the async backend.
        settings.pop('chat_enabled',None);fixture.dump(p,ext)
        with fixture.Host(args.host,d) as h:
            sid=h.rpc('session.create',operation_id=fixture.uid(),target={'host_id':hid,'agent_id':ids['sa-router']},mode='persistent',overrides={'workspace':{'path':str(d)}})['session_id']
        settings.update(chat_enabled=True,router_session=sid,helper_agent=ids['sa-helper'])
        ext['extensions']['superagent']['backend']['grants']['hooks_before_toolcall']=True;fixture.dump(p,ext)
        client=ChatClient(d/'superagent.db')
        def wait(check,label,seconds=90):
            def guard():
                if m.errors:raise AssertionError(m.errors)
                return check()
            return fixture.wait(guard,label,seconds)
        def all_history():
            out=[];c=0
            while True:
                r=client.history(after_seq=c);out.extend(r['items'])
                if not r['has_more']:return out
                c=out[-1]['seq']
        submit_times=[];ids_by_key={}
        def submit(key):
            mid=uuid.uuid4().hex;ids_by_key[key]=mid;t=time.monotonic()
            row=client.submit(mid,'CHAT_REQ['+key+'] synthetic interleaved input')
            submit_times.append(1000*(time.monotonic()-t));assert row['id']==mid
        with fixture.Host(args.host,d) as h:
            wait(lambda:(d/'superagent.db.chat.json').exists(),'IPC live')
            effective=h.rpc('session.get',target={'session_id':sid})['config'];assert effective.get('web_search')=='off',effective
            submit('HOLD');wait(m.router_started.is_set,'Router claims first input')
            keys=['JOB-A','CHAT01','JOB-B','HELP','JOB-C','CHAT02','JOB-D']+[f'CHAT{i:02}' for i in range(3,61)]
            for key in keys:submit(key)
            repeat=client.submit(ids_by_key['CHAT01'],'CHAT_REQ[CHAT01] synthetic interleaved input')
            assert repeat['id']==ids_by_key['CHAT01']
            while_busy=all_history()
            assert sum(r['direction']=='user' for r in while_busy)==len(ids_by_key)
            assert not any(r['direction']=='reply' for r in while_busy)
            release_at=time.monotonic();m.router_release.set()
            wait(lambda:any(r['reply_to']==ids_by_key['HOLD'] for r in all_history()),'early independent reply while busy')
            first_reply_ms=1000*(time.monotonic()-release_at)
            assert client.status()['pending']+client.status()['claimed']>0,'test did not observe early reply while other pending work remained'
            wait(lambda:all(e.is_set() for e in m.worker_started.values()),'four workers actually enter model')
            active_before_release=sum(bool(r['active_turn_id']) for r in [h.rpc('session.state',target={'session_id':x['session_id']})['data'] for x in read_db(d/'superagent.db','SELECT session_id FROM assignments')])
            submit('REV-A');submit('WRONG-SOURCE');submit('EARLY-FINISH')
            wait(lambda:ids_by_key['REV-A'] in m.processed and ids_by_key['WRONG-SOURCE'] in m.processed,'revision and wrong-source handled')
            assert read_db(d/'superagent.db','SELECT goal FROM tasks WHERE id=?',(m.tasks['A'],))[0]['goal']=='Updated local-only revision two'
            for tag in 'DBCA':
                m.worker_release[tag].set();wait(lambda:tag in m.worker_order,'release '+tag)
            wait(lambda:client.status()['handled']>=len(ids_by_key)+4,'all inputs/reports handled')
            wait(m.helper_started.is_set,'helper actually entered provider')
            wait(lambda:not h.rpc('session.state',target={'session_id':sid})['data'].get('active_turn_id'),'first Router turn finished before helper returns')
            assert not m.helper_delivered
            helper_observation=client.status().get('helpers',[])
            if not helper_observation:
                out=[];cursor=None
                while True:
                    req={'direction':'forward','limit':100}
                    if cursor:req['cursor']=cursor
                    r=h.rpc('session.history.read',target={'session_id':sid},request=req)['data'];out+=r['items'];cursor=r['next_cursor']
                    if not cursor:break
                print('HELPER LINK HISTORY',json.dumps([x for x in out if 'helper-create' in str(x) or 'helper-link' in str(x)],ensure_ascii=False),file=sys.stderr)
            assert helper_observation, (m.result.get('helper-link'),m.result.get('helper-create'),client.status())
            m.skip_helper_claim_once=True;m.helper_release.set()
            wait(lambda:any(r['text']=='HELPER ASYNC RESULT 47' for r in all_history()),'late real helper result bubble')
            wait(lambda:client.status()['claimed']==0,'helper report handled')
            visible=all_history();by_id=collections.Counter(r['id'] for r in visible)
            users=[r for r in visible if r['direction']=='user'];replies=[r for r in visible if r['direction']=='reply']
            assert len(users)==len(ids_by_key) and all(v==1 for v in by_id.values())
            for key,mid in ids_by_key.items():assert any(r['reply_to']==mid and r['text']=='ANSWER '+key for r in replies),key
            rogue=h.rpc('session.create',operation_id=fixture.uid(),target={'host_id':hid,'agent_id':ids['sa-worker']},mode='persistent',overrides={'workspace':{'path':str(d)}})['session_id']
            h.send(rogue,'ROGUE_WORKER')
            wait(lambda:'rogue-report' in m.result,'unassigned worker report rejected')
            reports=read_db(d/'superagent.db','SELECT * FROM reports')
            assert len(reports)==4 and len(m.tasks)==4
            assert 'durable public reply' in str(m.result.get('early-finish')),m.result.get('early-finish')
            assert not any(r['text']=='WRONG TASK MUST NOT PERSIST' for r in replies)
            assert 'bad-report-link' in m.result and 'rogue-report' in m.result
            assert len(read_db(d/'superagent.db','SELECT id FROM tasks'))==4,'Unauthorized mutation persisted'
            stale=read_db(d/'superagent.db','SELECT goal,status FROM tasks WHERE id=?',(m.tasks['A'],))[0]
            assert stale['goal']=='Updated local-only revision two' and stale['status']=='in_progress',stale
            assert len([r for r in replies if r['reply_to']==ids_by_key['HOLD']])==2
            assert len([r for r in replies if r['report_id'] and not r['report_id'].startswith('helper-')])==4
            assert any(r['text']=='HELPER ASYNC RESULT 47' and r['reply_to']==ids_by_key['HELP'] for r in replies)
            assert 'helper-illegal-write' in m.result
            for tag,task in m.tasks.items():
                report=next(r for r in replies if r['task_id']==task and r['report_id'])
                assert report['reply_to']==ids_by_key['JOB-'+tag],(tag,report)
            assert m.skipped_helper_turn,'simulated first helper arrival Turn must deliberately end without claim'
            assert m.helper_runs and m.helper_delivered,'native memory result must reach Router'
            assert all('read' not in m.provider_tools for _ in [0])
            result={'model':'deterministic local SSE, NOT live natural-language model','effective_router_web_search':effective['web_search'],'input_count':len(users),'visible_replies':len(replies),'duplicate_rows':sum(v-1 for v in by_id.values()),'parallel_workers':active_before_release,'worker_report_order':m.worker_order,'task_count':len(m.tasks),'early_finish_without_reply_rejected':True,'rejected_cross_task_report':True,'rejected_unassigned_worker_report':True,'report_count':len(reports),'submit_p50_ms':statistics.median(submit_times),'submit_p95_ms':percentile(submit_times,.95),'router_tools':sorted(m.provider_tools),'native_helper_provider_calls':m.helper_runs,'native_helper_result_delivered':m.helper_delivered,'late_helper_separate_turn_linked':True,'helper_recovered_after_unclaimed_turn':True,'helper_authority_denied':True,'first_reply_after_release_ms':round(first_reply_ms,3),'status':client.status()}
            wait(lambda:not h.rpc('session.state',target={'session_id':sid})['data'].get('active_turn_id'),'Router idle before recall')
            submit('RECALL')
            wait(lambda:ids_by_key['RECALL'] in m.processed,'separate turn recall')
            recalled=m.result.get('recall-first')
            assert isinstance(recalled,dict) and recalled['history_source']=='chat' and 'SECOND HOLD REPLY' in json.dumps(recalled),recalled
            result['separate_turn_chat_recall']=True
            wait(lambda:not h.rpc('session.state',target={'session_id':sid})['data'].get('active_turn_id'),'Router idle before fault')
            # Fault injection: a confirmed claim followed by abrupt Host exit. The
            # following input must remain pending (newer than the claimed batch).
            submit('CRASH');wait(m.crash_started.is_set,'crash input actually claimed')
            submit('RECOVER');assert client.status()['claimed']==1
            assert client.status()['pending']>=1
            h.p.kill();h.p.wait()
            m.processed.add(ids_by_key['CRASH']) # simulated model loses interrupted conversation state
            m.crash_release.set()
        # Wait for the previous plugin generation to drop its descriptor and lease.
        fixture.wait(lambda:not (d/'superagent.db.chat.json').exists(),'old extension generation exited',20)
        # Broken pipe in the mock server is an expected consequence of injected host termination only.
        m.errors=[x for x in m.errors if 'BrokenPipeError' not in x and 'ConnectionResetError' not in x]
        with fixture.Host(args.host,d) as h:
            wait(lambda:(d/'superagent.db.chat.json').exists(),'IPC restored')
            wait(lambda:client.status()['pending']==0 and client.status()['claimed']==0,'pending recovered')
            recovered=all_history();by={r['id']:r for r in recovered}
            assert by[ids_by_key['CRASH']]['state']=='unknown',by[ids_by_key['CRASH']]
            assert by[ids_by_key['RECOVER']]['state']=='handled',by[ids_by_key['RECOVER']]
            assert not any(r['reply_to']==ids_by_key['CRASH'] for r in recovered)
            assert any(r['reply_to']==ids_by_key['RECOVER'] for r in recovered)
            result['restart']={'unknown_not_replayed':True,'pending_recovered':True,'actual_host_restart':True}
            args.output.write_text(json.dumps(result,indent=2)+'\n');print(result)

if __name__=='__main__':main()
