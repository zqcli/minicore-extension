"""Capture matched native MiniCore TUI styling using a scripted local SSE model."""
import os,pty,fcntl,termios,struct,signal,sys,tempfile,time
from pathlib import Path
from ui_tui import fixture,smoke,REQUEST1,ANSWER1,REQUEST2,ANSWER2

class Native(fixture.Model):
    def __init__(self):super().__init__();self.done=set()
    def answer(self,body):
        user=next((str(m['content']) for m in reversed(body['messages']) if m['role']=='user'),'')
        if REQUEST1 in user:self.done.add(1)
        if REQUEST2 in user:self.done.add(2)
        return [({'content':ANSWER1 if REQUEST1 in user else ANSWER2},'stop')]

def run(binary,host,out):
    model=Native()
    with tempfile.TemporaryDirectory(prefix='sa-native-ref-') as tmp,model.serve() as url:
        d=Path(tmp);fixture.config(d,url)
        with fixture.Host(host,d) as h:
            agent=next((a for a in h.rpc("agent.list")["items"] if "coordinator" in a["name"].lower()),None)
            if agent is None:agent=h.rpc("agent.list")["items"][0]
            sid=h.rpc("session.create",operation_id=fixture.uid(),target={"host_id":h.init["host_id"],"agent_id":agent["id"]},mode="persistent",overrides={"workspace":{"path":str(d)}})["session_id"]
        env={'TERM':'xterm-256color','LANG':'C.UTF-8','PATH':os.defpath,'HOME':tmp,'SUPERAGENT_TEST_MODEL_KEY':'fixture','PYTHONDONTWRITEBYTECODE':'1'}
        pid,fd=pty.fork()
        if pid==0:
            logfd=os.open(str(d/'stderr.log'),os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600);os.dup2(logfd,2);os.close(logfd)
            os.chdir(tmp);fcntl.ioctl(0,termios.TIOCSWINSZ,struct.pack('HHHH',42,156,0,0));os.execve(str(binary),[str(binary),'--config-dir',str(d/'config'),'--data-root',str(d/'data'),'--session',sid,'--workspace',tmp,'--theme','dark'],env)
        try:
            stream=smoke.read(fd,1.2)
            for i,text in enumerate((REQUEST1,REQUEST2),1):
                os.write(fd,text.encode());stream+=smoke.read(fd,.3)
                os.write(fd,b'\r');deadline=time.monotonic()+8
                while i not in model.done and time.monotonic()<deadline:stream+=smoke.read(fd,.25)
                assert i in model.done,(model.done,model.errors,smoke.plain(stream)[-1800:])
                stream+=smoke.read(fd,.6)
            assert '现阶段结论' in smoke.plain(stream),smoke.plain(stream)[-2500:]
            (out/'native.ansi').write_bytes(stream)
            print('Native 0.26.12: two real typed messages, scripted local SSE Markdown responses captured.')
        finally:
            (out/'native-last.ansi').write_bytes(stream)
            try:os.kill(pid,signal.SIGTERM)
            except ProcessLookupError:pass
            os.waitpid(pid,0);os.close(fd)

if __name__=='__main__':
    out=Path(sys.argv[2]);out.mkdir(parents=True,exist_ok=True);run(Path(sys.argv[1]).resolve(strict=True),Path(sys.argv[3]).resolve(strict=True),out)
