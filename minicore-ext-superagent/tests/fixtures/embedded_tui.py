"""Operator path: unmodified pinned MiniCore TUI -> embedded Host -> real PTY workspace.

Test-only requirements: pexpect, pyte. No network API keys, real user paths or credentials.
"""
import argparse
import json
import os
from pathlib import Path
import tempfile
import time

import pexpect
import pyte
from native_host import call,prepare,wait_for,write_json

def case(args,base,light):
    db=prepare(args.host,args.extension,args.stock,base)
    cfg=base/"config";path=cfg/"extensions.json";doc=json.loads(path.read_text())
    entry=doc["extensions"]["superagent"]
    sid=entry["backend"]["settings"]["router_session"]
    entry["ui"]={"tui":{"panels":[dict(id="chat",title="Super-agent Chat",slot="workspace",requires_backend=True,
                                         command=str(args.extension),args=["chat","--db",str(db)])]}}
    write_json(path,doc)
    width,height=(60,20) if light else (120,35)
    theme="light" if light else "dark";env={**os.environ,"HOME":str(base),"TERM":"xterm-256color","MINICORE_MODEL_KEY":"fixture-not-a-key"}
    # The stock Host logs to stderr. MiniCore deliberately refuses to run a fullscreen
    # TUI with diagnostic output sharing its terminal. Keep this launcher test local.
    def private_stderr():
        fd=os.open(base/"native-ui.stderr",os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600)
        os.dup2(fd,2);os.close(fd)
    process=pexpect.spawn(str(args.tui),["--config-dir",str(cfg),"--data-root",str(base/"data"),"--session",sid,"--theme",theme],
                         cwd=str(base),env=env,dimensions=(height,width),timeout=10,preexec_fn=private_stderr)
    screen=pyte.Screen(width,height);stream=pyte.ByteStream(screen)
    def until(text,timeout=18):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            # pyte.display indexes the first code point even for empty wide-character cells.
            snapshot="\n".join("".join(screen.buffer[y][x].data for x in range(width)) for y in range(height))
            if text in snapshot:return snapshot
            try:
                data=process.read_nonblocking(65535,timeout=.15)
                stream.feed(data)
                if b"\x1b[6n" in data: process.send(b"\x1b[1;1R")
            except pexpect.TIMEOUT:pass
            except pexpect.EOF: raise AssertionError(f"TUI exit before {text!r}: {snapshot}")
        raise AssertionError(f"Missing {text!r}:\n{snapshot}")
    try:
        until("Message")
        wait_for(lambda:call(db,"status",{}).get("host_ready"),10)
        # The command is typed in MiniCore's native composer, not by starting the panel ourselves.
        process.send(b"/superagent:ui:chat");process.send(b"\r")
        until("Start a conversation")
        message="跨语言独立任务" if light else "embedded native panel roundtrip"
        process.send(b"\x1b[200~"+message.encode()+b"\x1b[201~");until(message);process.send(b"\r")
        committed=wait_for(lambda:next((r for r in call(db,"chat_page",{"limit":5})["rows"] if r["text"]==message),None),10)
        until(message)
        process.send(b"\x1bOQ");until("Automations")
        process.send(b"\x1b");until(message)
        process.send(b"\x1b[17~");until("Message")
        return dict(size=f"{width}x{height}",theme=theme,via="actual pinned TUI,embedded Host,PTY CLI",
                    entrypoint="/superagent:ui:chat",input=committed["direction"],work=True,native_f6=True)
    finally:
        if process.isalive():process.terminate(force=True)
        process.close()
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("host","stock","extension","tui"):p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
    args=p.parse_args();results=[]
    for light in (False,True):
        with tempfile.TemporaryDirectory(prefix="minicore-sa-tui-") as path:results.append(case(args,Path(path),light))
    print(json.dumps(results,indent=2))
