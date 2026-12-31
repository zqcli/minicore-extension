"""Wire parity with the operator-selectable deep search: only explicit hybrid gets a long read deadline.
Connection setup stays brief; other native calls keep their own fixture/default settings.
"""
import json
from pathlib import Path
import socket
import struct
from native_host import call,readn

def recall_call(db,p):
    if p.get("search_mode")!="hybrid":return call(db,'search',p)
    d=json.loads(Path(str(db)+'.chat.json').read_text())
    assert d["version"]==2 and d["host"]=="127.0.0.1"
    frame=json.dumps({'method':'search','params':p,'token':d['token']}).encode()
    with socket.create_connection((d['host'],d['port']),timeout=1.5) as s:
        s.sendall(struct.pack('>I',len(frame))+frame);s.settimeout(45)
        size=struct.unpack('>I',readn(s,4))[0]
        if not 0<size<=2*1024*1024:raise RuntimeError('invalid IPC frame length')
        reply=json.loads(readn(s,size))
    if reply.get('ok') is not True:raise ValueError(reply.get('error'))
    return reply['data']
