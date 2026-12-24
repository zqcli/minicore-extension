#!/usr/bin/env python3
"""Full live Linux TUI -> actual IPC -> embedded Host -> actual extension -> scripted SSE.
Requires the unmodified Host and TUI binaries from 0.26.12.
"""
import argparse,fcntl,json,os,pty,signal,struct,sys,tempfile,termios,time
from pathlib import Path
from real_chat import Model, HERE, provision, fixture, read_db
import sqlite3
from chat_store import ChatClient

sys.path.insert(0,str(HERE/'example'))
from check_board_tui import read as capture,plain

class ActionModel(Model):
    def tool(self,names,cid,name,arguments):
        # Deliberately script tool choices; actual claims/source checks remain backend-owned.
        if cid=='reply-ACCEPT-A' and 'accept-a' not in self.result:
            return super().tool(names,'accept-a','superagent_task',{"action":"update","task_id":self.tasks["A"],"changes":{"status":"done"},"source_message_id":arguments["reply_to"]})
        if cid=='reply-SAVE' and 'save-pref' not in self.result:
            return super().tool(names,'save-pref','superagent_memory',{"action":"put","scope":"Project A","key":"language","value":"English","source_message_id":arguments["reply_to"]})
        if cid=='reply-CHECK' and 'get-pref' not in self.result:
            return super().tool(names,'get-pref','superagent_memory',{"action":"get","scope":"Project A","key":"language"})
        if cid.startswith('reportreply-report-') and 'report-illegal-task' not in self.result:
            return super().tool(names,'report-illegal-task','superagent_task',{"action":"update","task_id":self.tasks["A"],"changes":{"status":"done"},"source_message_id":arguments["reply_to"]})
        return super().tool(names,cid,name,arguments)

def run(args):
    m=ActionModel()
    with tempfile.TemporaryDirectory(prefix='sa-actual-chat-tui-') as temp,m.serve() as endpoint:
        d=Path(temp);hid,ids=provision(d,endpoint,args.host);m.worker_id=ids['sa-worker'];m.helper_id=ids['sa-helper']
        p=d/'config/extensions.json';cfg=json.loads(p.read_text());ext=cfg['extensions']['superagent'];settings=ext['backend']['settings'];settings.pop('chat_enabled',None)
        fixture.dump(p,cfg)
        with fixture.Host(args.host,d) as h:
            sid=h.rpc('session.create',operation_id=fixture.uid(),target={'host_id':hid,'agent_id':ids['sa-router']},mode='persistent',overrides={'workspace':{'path':str(d)}})['session_id']
        settings.update(chat_enabled=True,router_session=sid,helper_agent=ids['sa-helper'])
        ext['backend']['grants']['hooks_before_toolcall']=True
        ext['ui']={'tui':{'panels':[{'id':'chat','title':'Super-agent','slot':'workspace','requires_backend':True,'command':sys.executable,'args':[str(HERE/'superagent.py'),'chat','--db',str(d/'superagent.db')]}]}}
        fixture.dump(p,cfg)
        client=ChatClient(d/'superagent.db')
        env={'TERM':'xterm-256color','LANG':'C.UTF-8','PATH':os.defpath,'HOME':temp,'SUPERAGENT_TEST_MODEL_KEY':'fixture-only','PYTHONDONTWRITEBYTECODE':'1'}
        pid,fd=pty.fork()
        if pid==0:
            logfd=os.open(str(d/'tui.log'),os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600);os.dup2(logfd,2);os.close(logfd);os.chdir(temp)
            fcntl.ioctl(0,termios.TIOCSWINSZ,struct.pack('HHHH',46,140,0,0));os.execve(str(args.tui),[str(args.tui),'--config-dir',str(d/'config'),'--data-root',str(d/'data'),'--session',sid,'--theme','dark'],env)
        stream=bytearray()
        def send(raw,seconds=.3):
            if isinstance(raw,str):raw=raw.encode()
            os.write(fd,raw);stream.extend(capture(fd,seconds))
        def wait(pred,label,seconds=20):
            end=time.monotonic()+seconds
            while time.monotonic()<end:
                stream.extend(capture(fd,.1))
                if m.errors:raise AssertionError(m.errors)
                if pred():return
            raise AssertionError((label,plain(stream)[-4000:],(d/'tui.log').read_text()[-3000:]))
        try:
            stream.extend(capture(fd,1));send('/superagent:ui:chat');send(b'\r',.6)
            if 'Projects & Tasks' not in plain(stream):send(b'\r',.5)
            wait(lambda:'Projects & Tasks' in plain(stream),'chat workspace visible')
            send('CHAT_REQ[JOB-A]');send(b'\r',.2);wait(m.worker_started['A'].is_set,'actual Worker receives assignment')
            wait(lambda:'ANSWERJOB-A' in plain(stream).replace(' ',''),'actual dispatch reply')
            assignment=read_db(d/'superagent.db','SELECT * FROM assignments')[0]
            task=read_db(d/'superagent.db','SELECT * FROM tasks')[0]
            assert task['scope']=='Project A' and task['status']=='in_progress'
            user=next(x for x in client.history()['items'] if x['direction']=='user')
            assert json.loads(task['source'])['chat_message_id']==user['id']
            assert assignment['session_id'] and assignment['session_id']!=sid
            send('CHAT_REQ[SAVE] For Project A always respond in English');send(b'\r',.2)
            wait(lambda:'ANSWERSAVE' in plain(stream).replace(' ',''),'scoped memory persisted')
            memo=read_db(d/'superagent.db','SELECT * FROM memory WHERE key=?',('language',))[0]
            assert (memo['scope'],memo['value'])==('Project A','English')
            save_input=next(x for x in client.history()['items'] if x['text'].startswith('CHAT_REQ[SAVE]'))
            assert json.loads(memo['source'])['chat_message_id']==save_input['id']
            m.worker_release['A'].set();wait(lambda:any(r['report_id'] for r in client.history()['items']),'actual Worker report returned')
            current=read_db(d/'superagent.db','SELECT * FROM tasks')[0]
            assert current['status']=='review',current
            assert 'report-illegal-task' in m.result and isinstance(m.result['report-illegal-task'],str),m.result
            send('CHAT_REQ[ACCEPT-A] I accept the actual delivery');send(b'\r',.2)
            wait(lambda:read_db(d/'superagent.db','SELECT status FROM tasks')[0]['status']=='done','actual human accepts')
            send('CHAT_REQ[CHECK] Which language in Project A?');send(b'\r',.2)
            wait(lambda:'ANSWERCHECK' in plain(stream).replace(' ',''),'scoped recall reply')
            assert m.result['get-pref']['value']=='English',m.result['get-pref']
            rows=client.history()['items'];users=[r for r in rows if r['direction']=='user'];replies=[r for r in rows if r['direction']=='reply']
            assert len(users)==4 and len(replies)==5
            assert all(any(r['reply_to']==u['id'] for r in replies) for u in users)
            args.output.mkdir(parents=True,exist_ok=True);(args.output/'actual-actions.ansi').write_bytes(stream)
            send(b'\x1bOQ',.7);wait(lambda:'Task board' in plain(stream),'F2 actual completed-task board')
            (args.output/'actual-action-board.ansi').write_bytes(stream)
            send(b'\x1bOQ',.7);send(b'\x1b[17~',.7);send('/sessions');send(b'\r',.7)
            wait(lambda:'[auto:superagent]' in plain(stream),'Worker listed in native Sessions')
            (args.output/'native-sessions.ansi').write_bytes(stream)
            send(assignment['session_id'],.8)
            wait(lambda:'WORKERFINISHEDA' in plain(stream).replace(' ',''),'filter native Sessions by exact full Worker session ID')
            send(b'\x05',.6)
            (args.output/'native-worker-full.ansi').write_bytes(stream)
            result={'actual_tui':True,'actual_embedded_host':True,'actual_plugin':True,'actual_ipc':True,'model':'deterministic local SSE, not live LLM','keyboard_inputs':4,'independent_replies':5,'human_source_task':True,'human_source_scoped_memory':True,'worker_report_not_acceptance':True,'report_attempt_to_accept_denied':True,'actual_acceptance_done':True,'actual_scope_read':True,'worker_session_id':assignment['session_id'],'native_sessions_worker_visible':True,'native_worker_id_filter_opened':True}
            (args.output/'result.json').write_text(json.dumps(result,indent=2)+'\n');print(result)
        finally:
            m.router_release.set();m.worker_release['A'].set()
            try:os.kill(pid,signal.SIGTERM)
            except ProcessLookupError:pass
            os.waitpid(pid,0);os.close(fd)

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',required=True,type=Path);p.add_argument('--tui',required=True,type=Path);p.add_argument('--output',required=True,type=Path);run(p.parse_args())
