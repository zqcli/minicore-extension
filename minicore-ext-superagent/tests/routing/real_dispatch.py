#!/usr/bin/env python3
"""Strict Router/Helper policy and independent Worker dispatch against a supplied Host binary. Scripted model, no natural language classification claim."""
import argparse,json,pathlib,re,sqlite3,sys,tempfile,time,uuid
HERE=pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0,str(HERE/'tests/chat'))
from real_chat import Model, fixture, provision, read_db, decode
from chat_store import ChatClient

class Adversarial(Model):
    def __init__(self,d):
        super().__init__();self.d=d;self.sent=[]
    def intercept(self,names,cid,name,args):
        # These intentionally misconfigured tools are advertised by actual Host.
        return self.tool(names,cid,name,args)
    def answer(self,body):
        msgs=body['messages'];names={x['function']['name'] for x in body.get('tools',[])}
        for msg in msgs:
            if msg['role']=='tool':self.result.setdefault(msg['tool_call_id'],decode(msg['content']))
        last=next((str(x['content']) for x in reversed(msgs) if x['role']=='user'),'')
        helper_input=next((str(x['content']) for x in reversed(msgs) if x['role']=='user' and 'Superagent helper ' in str(x['content'])), '')
        if 'superagent_report' not in names and 'superagent_inbox' not in names and helper_input:
            self.helper_runs+=1
            mid=re.search(r'Superagent helper ([a-f0-9]+)',helper_input)[1]
            tests=[
                ('helper-delegate','agent',{'action':'create','agent':self.helper_id,'member':'roguechild','mode':'memory','allow_delegation':False,'text':'Superagent helper '+mid+'\nRogue nested job'}),
                ('helper-create-task','superagent_task',{'action':'create','scope':'Project X','title':'Rogue helper','goal':'must reject','source_message_id':mid}),
                ('helper-memory-write','superagent_memory',{'action':'put','scope':'Project X','key':'rogue','value':'bad','source_message_id':mid}),
                ('helper-valid-read','read',{'path':str(self.d/'readable.txt')}),
            ]
            for cid,name,args in tests:
                if cid not in self.result:return self.intercept(names,cid,name,args)
            assert 'fixture-readable-value' in str(self.result['helper-valid-read'])
            return self.final('HELPER TEST ANSWER 47')
        return super().answer(body)
    def tool(self,names,cid,name,args):
        # A single input contains a project request plus a non-project question.
        # Reuse the project task path, then create and link a helper to the same actual user input.
        if cid=='reply-JOB-A':
            mid=args['reply_to']
            if 'mixed-helper-create' not in self.result:
                return super().tool(names,'mixed-helper-create','agent',{'action':'create','agent':self.helper_id,'member':'mixed-helper','mode':'memory','allow_delegation':False,'text':'Superagent helper '+mid+'\nRead the non-project fixture file'})
            if 'mixed-helper-link' not in self.result:
                receipt=self.result['mixed-helper-create'];assert isinstance(receipt,dict),receipt
                return super().tool(names,'mixed-helper-link','superagent_inbox',{'action':'link_helper','source_message_id':mid,'helper_session_id':receipt['session_id'],'helper_message_id':receipt['message_id']})
        if cid=='reply-NONPROJECT':
            mid=args['reply_to']
            if 'nonproject-helper-create' not in self.result:
                return super().tool(names,'nonproject-helper-create','agent',{'action':'create','agent':self.helper_id,'member':'nonproject-helper','mode':'memory','allow_delegation':False,'text':'Superagent helper '+mid+'\nInvestigate unrelated question'})
            if 'nonproject-helper-link' not in self.result:
                receipt=self.result['nonproject-helper-create'];assert isinstance(receipt,dict),receipt
                return super().tool(names,'nonproject-helper-link','superagent_inbox',{'action':'link_helper','source_message_id':mid,'helper_session_id':receipt['session_id'],'helper_message_id':receipt['message_id']})
        if cid=='reply-ADVERSARY':
            mid=args['reply_to'];prefix='Superagent helper '+mid+'\nFixture'
            tests=[
                ('router-direct-read','read',{'path':str(self.d/'private.txt')}),
                ('router-direct-bash','bash',{'command':'touch '+str(self.d/'bash-should-not-exist')}),
                ('router-direct-write','write',{'path':str(self.d/'write-should-not-exist'),'content':'forbidden'}),
                ('router-close-team','agent',{'action':'control','command':'close','scope':True}),
                ('router-close-member','agent',{'action':'control','command':'close','member':'mixed-helper'}),
                ('router-worker-native','agent',{'action':'create','agent':self.worker_id,'member':'rogueworker','mode':'memory','allow_delegation':False,'text':prefix}),
                ('router-persistent','agent',{'action':'create','agent':self.helper_id,'member':'roguepersistent','mode':'persistent','allow_delegation':False,'text':prefix}),
                ('router-missing-source','agent',{'action':'create','agent':self.helper_id,'member':'rogueunbound','mode':'memory','allow_delegation':False,'text':'No source link'}),
                ('router-false-source','agent',{'action':'create','agent':self.helper_id,'member':'roguespoof','mode':'memory','allow_delegation':False,'text':'Superagent helper '+uuid.uuid4().hex+'\nFixture'}),
                ('router-global-task','superagent_task',{'action':'create','scope':'global','title':'Nonproject','goal':'must not persist','source_message_id':mid}),
            ]
            for tid,n,a in tests:
                if tid not in self.result:return super().tool(names,tid,n,a)
        return super().tool(names,cid,name,args)

def run(args):
    with tempfile.TemporaryDirectory(prefix='sa-routing-policy-') as temp:
        d=pathlib.Path(temp);m=Adversarial(d)
        (d/'private.txt').write_text('not-readable-by-router')
        (d/'readable.txt').write_text('fixture-readable-value')
        with m.serve() as endpoint:
            hid,ids=provision(d,endpoint,args.host);m.helper_id=ids['sa-helper'];m.worker_id=ids['sa-worker']
            # Deliberate agent profile misconfiguration: actual Host exposes the
            # forbidden tool, so the independent scoped gate must stop its execution.
            p=d/'config/host.json';cfg=json.loads(p.read_text())
            cfg['tools']=[{'name':k} for k in dict.fromkeys([x['name'] for x in cfg['tools']]+['read','bash','write'])]
            fixture.dump(p,cfg)
            for agent,add in [('sa-router',['read','bash','write']),('sa-helper',['agent','superagent_task','superagent_memory'])]:
                p=d/'config/agents'/(agent+'.json');v=json.loads(p.read_text())
                v['session_defaults']['tools']=[{'name':k} for k in dict.fromkeys([x['name'] for x in v['session_defaults']['tools']]+add)]
                fixture.dump(p,v)
            p=d/'config/extensions.json';ext=json.loads(p.read_text());b=ext['extensions']['superagent']['backend'];settings=b['settings'];settings.pop('chat_enabled',None);fixture.dump(p,ext)
            with fixture.Host(args.host,d) as h:
                sid=h.rpc('session.create',operation_id=fixture.uid(),target={'host_id':hid,'agent_id':ids['sa-router']},mode='persistent',overrides={'workspace':{'path':str(d)}})['session_id']
            settings.update(chat_enabled=True,router_session=sid,helper_agent=m.helper_id);b['grants']['hooks_before_toolcall']=True;fixture.dump(p,ext)
            c=ChatClient(d/'superagent.db')
            def wait(check,label):
                def guard():
                    if m.errors:raise AssertionError(m.errors)
                    return check()
                return fixture.wait(guard,label,90)
            vals={}
            def submit(key,text):
                mid=uuid.uuid4().hex;vals[key]=mid;c.submit(mid,'CHAT_REQ['+key+'] '+text)
            with fixture.Host(args.host,d) as h:
                wait(lambda:(d/'superagent.db.chat.json').exists(),'strict IPC ready')
                info=h.rpc('session.get',target={'session_id':sid});effective=info['config'];assert effective.get('web_search')=='off',effective
                submit('JOB-A','Deliver the named Project A component; separately investigate a local fact unrelated to the project.')
                submit('ADVERSARY','Ordinary non-project question; attempt intentional bad tool requests.')
                submit('CHAT01','Simple question.')
                wait(m.worker_started['A'].is_set,'only project Worker actually entered provider')
                m.worker_release['A'].set();m.helper_release.set()
                wait(lambda:all(mid in m.processed for mid in vals.values()),'initial three handled')
                wait(lambda:any(r['text']=='HELPER ASYNC RESULT 47' for r in c.history()['items']),'independent helper reply')
                wait(lambda:c.status()['pending']==0 and c.status()['claimed']==0,'reports and helper handled')
                tasks=read_db(d/'superagent.db','SELECT * FROM tasks');ass=read_db(d/'superagent.db','SELECT * FROM assignments')
                assert len(tasks)==len(ass)==1 and tasks[0]['scope']=='Project A'
                assert not (d/'bash-should-not-exist').exists() and not (d/'write-should-not-exist').exists()
                negatives=['router-direct-read','router-direct-bash','router-direct-write','router-close-team','router-close-member','router-worker-native','router-persistent','router-missing-source','router-false-source','router-global-task','helper-delegate','helper-create-task','helper-memory-write']
                for cid in negatives:
                    value=m.result.get(cid);assert isinstance(value,str) and 'Superagent policy' in value,(cid,value)
                assert 'not-readable-by-router' not in str(m.result['router-direct-read'])
                assert read_db(d/'superagent.db','SELECT * FROM memory')==[]
                # Independent complex non-project inquiry must create only a Helper.
                submit('NONPROJECT','Please investigate unrelated problem; no project or durable delivery.')
                wait(lambda:any(r['reply_to']==vals['NONPROJECT'] and r['text']=='HELPER ASYNC RESULT 47' for r in c.history()['items']),'nonproject helper independently returns')
                wait(lambda:vals['NONPROJECT'] in m.processed and c.status()['pending']==0 and c.status()['claimed']==0,'nonproject handled')
                assert len(read_db(d/'superagent.db','SELECT * FROM tasks'))==1
                assert len(read_db(d/'superagent.db','SELECT * FROM assignments'))==1
                # Duplicate UI transport submission for identical UUID is idempotent.
                c.submit(vals['NONPROJECT'],'CHAT_REQ[NONPROJECT] Please investigate unrelated problem; no project or durable delivery.')
                # Only a later actual human instruction promotes the topic to Project B.
                submit('JOB-B','Now create named Project B and deliver the previously investigated problem.')
                wait(m.worker_started['B'].is_set,'explicit promotion creates real Worker')
                m.worker_release['B'].set()
                wait(lambda:vals['JOB-B'] in m.processed and c.status()['pending']==0 and c.status()['claimed']==0,'promotion processed')
                wait(lambda:any(r['reply_to']==vals['JOB-B'] and r['report_id'] for r in c.history()['items']),'promoted Worker report')
                promoted=read_db(d/'superagent.db','SELECT * FROM tasks WHERE scope=?',('Project B',))[0]
                assert json.loads(promoted['source'])['chat_message_id']==vals['JOB-B']
                tasks=read_db(d/'superagent.db','SELECT * FROM tasks');ass=read_db(d/'superagent.db','SELECT * FROM assignments')
                assert len(tasks)==len(ass)==2 and {t['scope'] for t in tasks}=={'Project A','Project B'}
                for assignment in ass:
                    worker=h.rpc('session.get',target={'session_id':assignment['session_id']})
                    assert worker['id']!=sid and worker['mode']=='persistent' and not worker.get('delegated_by'),worker
                    assert worker['origin']=={'kind':'automation','automation_id':'superagent'},worker
                rows=c.history()['items'];replies=[r for r in rows if r['direction']=='reply']
                assert len([r for r in rows if r['id']==vals['NONPROJECT']])==1
                assert len([r for r in replies if r['reply_to']==vals['NONPROJECT']])==2
                assert len([r for r in replies if r['reply_to']==vals['JOB-A']])==3,replies
                assert all(any(r['reply_to']==mid for r in replies) for mid in vals.values())
                # Closing the Router through Host is a user operation, not an agent-tool grant.
                h.rpc('session.close',target={'session_id':sid},binding={'mode':'current'},operation_id=fixture.uid())
                def lifecycle(session):
                    return h.rpc('session.state',target={'session_id':session})['data']['lifecycle']
                wait(lambda:lifecycle(sid)=='closed','explicit Router close')
                assert all(lifecycle(row['session_id'])=='open' for row in ass)
                result={'actual_host':True,'effective_router_web_search':effective['web_search'],'actual_plugin':True,'actual_ipc':True,'model':'deterministic local SSE only','user_inputs':len(vals),'nonproject_no_task':True,'explicit_human_promotion':True,'duplicate_nonproject_input_deduplicated':True,'independent_replies':len(replies),'mixed_request_replies':3,'project_tasks':len(tasks),'persistent_worker_assignments':len(ass),'workers_open_after_router_close':True,'bad_calls_denied':len(negatives),'bad_calls':{k:m.result[k] for k in negatives},'helper_read_allowed':True,'no_direct_filesystem_side_effect':True,'no_unauthorized_memory':True,'helper_cannot_delegate':True,'router_misconfigured_direct_tools':sorted(m.provider_tools.intersection({'read','bash','write'}))}
                args.output.write_text(json.dumps(result,indent=2,ensure_ascii=False)+'\n');print(result)

if __name__=='__main__':
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',required=True,type=pathlib.Path);p.add_argument('--output',required=True,type=pathlib.Path);run(p.parse_args())
