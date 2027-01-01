"""Transparent JSON-line process relay with one explicit test-only transport fault.

Ordinary frames are forwarded unchanged. Pause one real delegate request before
Host acceptance (rather than time a former Router/prepare gap); optionally drop
its actual successful response to exercise reconciliation after receipt loss, or
exercise the Host invocation fence with actual reverse requests from this test process.
Only an isolated fixture launches this executable. Never use it for installation.
"""
import json
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

def main():
    mode, marker, exe, *args = sys.argv[1:]
    marker = Path(marker)
    assert mode in ('pause', 'drop_reply', 'fence')
    child = subprocess.Popen([exe, *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    captured = []
    original_invocation = []
    def to_child():
        try:
            for line in sys.stdin.buffer:
                frame = json.loads(line)
                if mode=='fence' and frame.get('id') in ('qa-duplicate','qa-forged','qa-stale') and 'method' not in frame:
                    marker.with_suffix('.'+frame['id']).write_text(json.dumps(frame),encoding='utf8')
                    continue
                if mode in ('drop_reply','fence') and captured and frame.get('id') == captured[0] and 'method' not in frame:
                    marker.with_suffix('.receipt').write_text(json.dumps(frame),encoding='utf8')
                    if mode=='drop_reply':continue
                child.stdin.write(line)
                child.stdin.flush()
        finally:
            child.stdin.close()
    def terminate(*_):
        if child.poll() is None:child.terminate()
    signal.signal(signal.SIGTERM, terminate)
    upstream=threading.Thread(target=to_child,daemon=True)
    upstream.start()
    def forward(line):
        sys.stdout.buffer.write(line)
        sys.stdout.buffer.flush()
    def reverse(method, ident, params):
        forward((json.dumps(dict(jsonrpc='2.0',id=ident,method=method,params=params))+'\n').encode())
    try:
        for line in child.stdout:
            frame=json.loads(line)
            if not captured and (frame.get('method')=='session.delegate' if mode!='fence' else
                    frame.get('method')=='turn.delegate' and frame['params']['action']=='create'):
                captured.append(frame['id'])
                original_invocation.append(frame['params'])
                marker.write_text(json.dumps(frame),encoding='utf8')
                if mode=='pause':
                    until=time.monotonic()+9
                    while not marker.with_suffix('.release').exists():
                        if time.monotonic()>=until:raise TimeoutError('fixture did not release delegate request')
                        time.sleep(.01)
                if mode=='fence':
                    forward(line)
                    # This process already holds the same approved invocation reference.
                    # A second reverse RPC identifier cannot mint another delegation.
                    params=frame['params']
                    reverse('turn.delegate','qa-duplicate',params)
                    reverse('turn.delegate','qa-forged',{**params,'invocation_id':(1<<64)-1})
                    continue
            forward(line)
            if (mode=='fence' and original_invocation and
                    frame.get('id')==original_invocation[0]['invocation_id'] and 'method' not in frame):
                reverse('turn.delegate','qa-stale',original_invocation[0])
        return child.wait(timeout=5)
    finally:
        if child.poll() is None:child.terminate()
        child.wait(timeout=5)
if __name__=='__main__':
    sys.exit(main())
