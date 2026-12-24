"""Optional end-to-end Linux PTY smoke test: python3 example/check_board_tui.py /path/to/minicore-tui."""
import errno
import fcntl
import importlib.util
import json
import os
import pty
import re
import select
import signal
import sqlite3
import struct
import sys
import tempfile
import termios
import time
from pathlib import Path

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root))
from store import Store

def read(fd, seconds):
    end, chunks = time.monotonic() + seconds, []
    while (remaining := end - time.monotonic()) > 0 and select.select([fd], [], [], remaining)[0]:
        try:
            data = os.read(fd, 65536)
        except OSError as exc:
            if exc.errno == errno.EIO:
                break
            raise
        if not data:
            break
        chunks.append(data)
    return b"".join(chunks)

def plain(data):
    return re.sub(rb'\x1b\[[0-?]*[ -/]*[@-~]', b'', data).decode('utf-8','replace')

def main():
    binary = Path(sys.argv[1]).resolve(strict=True)
    spec = importlib.util.spec_from_file_location('host_fixture', root/'tests/integration_host.py')
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    with tempfile.TemporaryDirectory(prefix='superagent-tui-') as tmp:
        d=Path(tmp); conf=d/'config'; db=d/'project.sqlite3'
        fixture.config(d,'http://127.0.0.1:1/v1')
        config=json.loads((root/'example/extensions.json').read_text())
        ext=config['extensions']['superagent']; del ext['backend']
        panel=ext['ui']['tui']['panels'][0]; panel['command']=sys.executable
        panel['args']=[str(root/'superagent.py'),'board','--db',str(db)]
        (conf/'extensions.json').write_text(json.dumps(config))
        Store(db).close()
        with sqlite3.connect(db) as cx:
            cx.execute("INSERT INTO tasks(id,title,goal,acceptance,scope,status,created_at,updated_at) VALUES('t','BOARDMARKER','G','[]','UAT','backlog',0,0)")
        cx.close()
        env={'TERM':'xterm-256color','LANG':'C.UTF-8','PATH':os.defpath,
             'HOME':tmp,'SUPERAGENT_TEST_MODEL_KEY':'fixture-only'}
        pid, fd=pty.fork()
        if pid==0:
            logfd=os.open(str(d/'stderr.log'),os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600); os.dup2(logfd,2); os.close(logfd)
            os.chdir(tmp); fcntl.ioctl(0,termios.TIOCSWINSZ,struct.pack('HHHH',36,148,0,0))
            os.execve(str(binary),[str(binary),'--config-dir',str(conf),'--data-root',str(d/'data'),'--workspace',tmp],env)
        try:
            history=read(fd,1)
            os.write(fd,b'/superagent:ui:board'); history+=read(fd,.4)
            os.write(fd,b'\r'); shown=read(fd,.8)
            if 'BOARDMARKER' not in plain(shown):
                os.write(fd,b'\r'); shown+=read(fd,2)
            if 'BOARDMARKER' not in plain(shown):
                raise AssertionError('Panel content missing: '+repr(plain(history+shown)[-1800:])+' '+(d/'stderr.log').read_text()[-1200:])
            os.write(fd,b'\x1b[17~'); dismissed=plain(read(fd,1))
            if 'BOARDMARKER' in dismissed or not dismissed.strip():
                raise AssertionError('F6 did not redraw the composer: '+repr(dismissed[-1200:]))
            print('PASS: unmodified MiniCore TUI slash → modal → sentry task → F6 redraw. No model or network needed.')
        finally:
            try: os.kill(pid,signal.SIGTERM)
            except ProcessLookupError: pass
            os.waitpid(pid,0); os.close(fd)

if __name__=='__main__':
    main()
