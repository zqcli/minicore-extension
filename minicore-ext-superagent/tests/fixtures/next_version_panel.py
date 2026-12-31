"""Real unmodified MiniCore TUI > embedded Host > Superagent workspace; in-flight task."""
import argparse
import json
import os
import tempfile
import threading
import time
from pathlib import Path

import pexpect
import pyte

from native_host import call, wait_for, write_json
from next_version_maintenance import Trace, configure, rows


def run(a,b,light):
    svc=Trace();t=threading.Thread(target=svc.serve_forever,daemon=True);t.start();proc=None
    try:
        db=configure(a,b,svc,maintenance=False);cfg=b/'config';xp=cfg/'extensions.json';ext=json.loads(xp.read_text())
        entry=ext['extensions']['superagent']; sid=entry['backend']['settings']['router_session']
        entry['ui']=dict(tui=dict(panels=[dict(id='chat',title='Super-agent Chat',slot='workspace',requires_backend=True,
                command=str(a.extension),args=['chat','--db',str(db)])]))
        write_json(xp,ext)
        w,h=(64,22) if light else (120,35)
        def private_stderr():
            f=os.open(b/'stderr',os.O_WRONLY|os.O_CREAT,0o600);os.dup2(f,2);os.close(f)
        proc=pexpect.spawn(str(a.tui),['--config-dir',str(cfg),'--data-root',str(b/'data'),'--session',sid,'--theme','light' if light else 'dark'],
                 cwd=str(b),env={**os.environ,'HOME':str(b),'TERM':'xterm-256color','MINICORE_MODEL_KEY':'fixture-not-a-key'},
                 dimensions=(h,w),preexec_fn=private_stderr)
        screen=pyte.Screen(w,h);stream=pyte.ByteStream(screen)
        def until(*expected):
            end=time.monotonic()+12
            while time.monotonic()<end:
                if svc.errors:raise AssertionError(svc.errors)
                snapshot='\n'.join(''.join(screen.buffer[y][x].data for x in range(w)) for y in range(h))
                if all(s.lower() in snapshot.lower() for s in expected):return snapshot
                try:
                    data=proc.read_nonblocking(65535,.12);stream.feed(data)
                    if b'\x1b[6n' in data:proc.send(b'\x1b[1;1R')
                except pexpect.TIMEOUT:pass
            raise AssertionError((expected,snapshot))
        until('Message')
        proc.send(b'/superagent:ui:chat\r');until('Start a conversation')
        if not light:until('active executors')
        proc.send(b'\x1b[200~case:A1\x1b[201~');until('case:A1');proc.send(b'\r')
        assert svc.checkpoint.wait(9),svc.errors
        assert rows(db,"SELECT summary FROM reports WHERE kind='progress'")==[('Milestone A1',)]
        proc.send(b'\x1b[200~'+'qqdraft未发送'.encode()+b'\x1b[201~')
        until('qqdraft')
        proc.send(b'\x05');until('executor','Worker','A1')
        svc.continue_work.set();proc.send(b'\x1b');until('qqdraft')
        assert not rows(db,"SELECT id FROM events WHERE text LIKE '%qqdraft%'"),'draft accidentally sent'
        proc.send(b'\x1b[17~');until('Message')
        return dict(size=f'{w}x{h}',theme='light' if light else 'dark',entry='/superagent:ui:chat',active_native_worker='A1',
                    executor_keyboard='Ctrl+E',draft_restored_not_sent=True,native_f6=True,backend='real embedded Host & actual role, scripted model')
    finally:
        svc.continue_work.set()
        if proc is not None:
            if proc.isalive():proc.terminate(force=True)
            proc.close()
        svc.shutdown();svc.server_close();t.join()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension','tui'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    a=p.parse_args();out=[]
    for light in (False,True):
        with tempfile.TemporaryDirectory(prefix='sa-next-panel-') as d:out.append(run(a,Path(d),light))
    print(json.dumps(out,indent=2))
