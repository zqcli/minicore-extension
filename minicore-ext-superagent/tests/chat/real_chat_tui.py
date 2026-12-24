#!/usr/bin/env python3
"""Full live Linux TUI -> actual IPC -> embedded Host -> actual extension -> scripted SSE.
Requires the unmodified Host and TUI binaries from 0.26.12.
"""
import argparse,fcntl,json,os,pty,signal,struct,sys,tempfile,termios,time
from pathlib import Path
from real_chat import Model, HERE, provision, fixture
from chat_store import ChatClient

sys.path.insert(0,str(HERE/'example'))
from check_board_tui import read as capture,plain

def run(args):
    m=Model()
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
            send('CHAT_REQ[HOLD]');send(b'\r',.3);wait(m.router_started.is_set,'embedded Host model gate')
            send('CHAT_REQ[UI2]');send(b'\r',.2);send('CHAT_REQ[UI3]');send(b'\r',.2)
            wait(lambda:client.status()['pending']==2,'two more inputs queued while Router busy')
            m.router_release.set();wait(lambda:'ANSWERUI3' in plain(stream).replace(' ',''),'actual embedded model reply rendered')
            rows=client.history()['items'];users=[r for r in rows if r['direction']=='user'];replies=[r for r in rows if r['direction']=='reply']
            assert len(users)==3 and len(replies)==4
            assert all(any(r['reply_to']==u['id'] for r in replies) for u in users)
            args.output.mkdir(parents=True,exist_ok=True);(args.output/'actual-chat.ansi').write_bytes(stream)
            send(b'\x1bOQ',.7);wait(lambda:'Task board' in plain(stream),'F2 real board')
            (args.output/'actual-board.ansi').write_bytes(stream)
            send(b'\x1bOQ',.7);send(b'\x1b[17~',.7);send('/superagent:ui:chat');send(b'\r',.7)
            send('CHAT_REQ[UI4]');send(b'\r',.3);wait(lambda:'ANSWERUI4' in plain(stream).replace(' ',''),'F6 and reopen actual backend')
            result={'actual_tui':True,'actual_embedded_host':True,'actual_plugin':True,'actual_ipc':True,'model':'deterministic local SSE, not live LLM','inputs':4,'independent_replies':5,'queued_while_running':2,'board_f2':True,'f6_reopen':True}
            (args.output/'result.json').write_text(json.dumps(result,indent=2)+'\n');print(result)
        finally:
            m.router_release.set()
            try:os.kill(pid,signal.SIGTERM)
            except ProcessLookupError:pass
            os.waitpid(pid,0);os.close(fd)

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',required=True,type=Path);p.add_argument('--tui',required=True,type=Path);p.add_argument('--output',required=True,type=Path);run(p.parse_args())
