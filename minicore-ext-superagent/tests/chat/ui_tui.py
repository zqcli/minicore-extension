"""Actual unmodified Linux MiniCore TUI workspace + real local chat IPC.

This uses an isolated synthetic chat ledger, not a real model inference.
Usage: python3 tests/chat/ui_tui.py /path/to/minicore-tui <output-dir>
"""
import importlib.util
import json
import os
import pty
import fcntl
import termios
import struct
import signal
import sys
import tempfile
import time
from pathlib import Path
import uuid

root=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(root))
from store import Store
from chat_store import ChatStore,ChatIPC

def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module

smoke=load('smoke',root/'example/check_board_tui.py')
fixture=load('fixture',root/'tests/integration_host.py')

REQUEST1="帮我检查 Host 请求重试策略，以及错误恢复需要注意什么。"
ANSWER1="""已安排 Worker 检查请求重试，当前不改动生产配置。

## 检查重点
- **超时 / 429**：先核对已有 retry policy，不使用固定重试次数兜底。
- 查看 `Retry-After` 是否被尊重，并区分请求失败与工具执行失败。
- 保留独立报告，验证后再决定是否修改。"""
REQUEST2="另一个问题：TUI 退出后键盘模式是否能正确恢复？"
ANSWER2="""## 现阶段结论
按原生终端生命周期核对，不把输入序列当作乱码进行过滤。

1. 进入备用屏幕后启用增强键盘协议。
2. 退出时恢复原有模式，分别验证 **Linux / macOS / Windows**。

```bash
cargo test -p minicore-tui terminal
printf '\\033[=0u'
```

> 这是验证步骤示例；尚未实际执行远端测试。"""

def run(binary,out):
    with tempfile.TemporaryDirectory(prefix='sa-chat-tui-') as tmp:
        d=Path(tmp);db=d/'ledger.sqlite3';conf=d/'config'
        fixture.config(d,'http://127.0.0.1:1/v1')
        cfg={'extensions':{'superagent':{'enabled':True,'ui':{'tui':{'panels':[{
            'id':'chat','title':'Super-agent','slot':'workspace','command':sys.executable,
            'args':[str(root/'superagent.py'),'chat','--db',str(db)]
        }]}}}}}
        (conf/'extensions.json').write_text(json.dumps(cfg))
        store=Store(db);ledger=ChatStore(store)
        a=store.create_task('Host: retry policy','Test retry and timeout',scope='MiniCore Host')
        b=store.create_task('TUI: Windows keyboard','Verify input recovery',scope='MiniCore TUI')
        store.create_task('TUI: markdown theme','Collect design examples',scope='MiniCore TUI',status='backlog')
        store.update_task(a['id'],{'status':'in_progress'})
        store.update_task(b['id'],{'status':'review'})
        assn=store.create_assignment(a['id'],'worker-code',prompt='Test only')
        # Bind synthetic assignment so the ledger can display a real state and ID.
        store.bind_assignment(assn['id'],'worker-session-abcdef')
        store.add_report('worker-session-abcdef','worker-turn','report-1','progress','Linux and Windows checks pending')
        origin=ledger.submit(uuid.uuid4().hex,REQUEST1)
        ctx={'session_id':'router','turn_id':'initial','call_id':'r1'}
        ledger.claim(ctx);ledger.reply(ctx,origin['id'],ANSWER1,kind='ack',task_id=a['id'])
        ledger.finish(ctx,origin['id'])
        origin2=ledger.submit(uuid.uuid4().hex,REQUEST2)
        ctx={'session_id':'router','turn_id':'initial2','call_id':'r2'}
        ledger.claim(ctx);ledger.reply(ctx,origin2['id'],ANSWER2,kind='answer',task_id=b['id']);ledger.finish(ctx,origin2['id'])
        ipc=ChatIPC(ledger,db,status_extra=lambda:{'router_state':'idle','router_context':{'used_tokens':12480,'window_tokens':128000,'source':'last_request','scope':'single_request','latest_prompt_tokens':12480,'latest_generated_tokens':480},'workers':[{'session_id':'worker-session-abcdef','host_status':'working'}],'mem_observation':'linked_receipts_and_results_only','helpers':[{'member':'lookup-helper','session_id':'helper-fixture','state':'returned'}]})
        env={'TERM':'xterm-256color','LANG':'C.UTF-8','PATH':os.defpath,'HOME':tmp,'SUPERAGENT_TEST_MODEL_KEY':'fixture','PYTHONDONTWRITEBYTECODE':'1'}
        pid,fd=pty.fork()
        if pid==0:
            logfd=os.open(str(d/'stderr.log'),os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600);os.dup2(logfd,2);os.close(logfd)
            os.chdir(tmp);fcntl.ioctl(0,termios.TIOCSWINSZ,struct.pack('HHHH',42,156,0,0));os.execve(str(binary),[str(binary),'--config-dir',str(conf),'--data-root',str(d/'data'),'--workspace',tmp,'--theme','dark'],env)
        try:
            stream=smoke.read(fd,.8)
            def send(raw,seconds=.5):
                nonlocal stream
                if isinstance(raw,str):raw=raw.encode()
                os.write(fd,raw);data=smoke.read(fd,seconds);stream+=data;return smoke.plain(data)
            def wait(predicate,seconds=6):
                nonlocal stream
                deadline=time.monotonic()+seconds
                while time.monotonic()<deadline:
                    if predicate():return
                    stream+=smoke.read(fd,.2)
                raise AssertionError((smoke.plain(stream)[-3000:],(d/'stderr.log').read_text()[-2000:]))
            send('/superagent:ui:chat',.3);send(b'\r',.9)
            if 'Usage  /  Router' not in smoke.plain(stream):send(b'\r',.5)
            wait(lambda:'Usage  /  Router' in smoke.plain(stream) and 'Host: retry policy' in smoke.plain(stream))
            (out/'representative.ansi').write_bytes(stream)
            fcntl.ioctl(fd,termios.TIOCSWINSZ,struct.pack('HHHH',29,48,0,0));os.kill(pid,signal.SIGWINCH)
            stream=smoke.read(fd,.7);send(b'\x07',.4)
            (out/'representative_narrow.ansi').write_bytes(stream)
            fcntl.ioctl(fd,termios.TIOCSWINSZ,struct.pack('HHHH',42,156,0,0));os.kill(pid,signal.SIGWINCH)
            stream=smoke.read(fd,.7);send(b'\x07',.4)
            send('快速A',.1);send(b'\r',.1);send('快速B',.1);send(b'\r',.1)
            wait(lambda:ledger.status()['pending']==2)
            pending=ledger.claim({'session_id':'router','turn_id':'batch'})
            assert [row['text'] for row in pending]==['快速A','快速B'],pending
            # Native mouse mode: a wheel moves the history; if a terminal
            # cannot deliver it, the same UI still supports PgUp.
            send(b'\x1b[<64;10;10M',.3)
            mouse_scrolled='Reading history' in smoke.plain(stream)
            if not mouse_scrolled:send(b'\x1b[5~',.3)
            wait(lambda:'Reading history' in smoke.plain(stream))
            send('尚未发送的草稿',.1);send(b'\x0e',.1);send('第二行仍在编辑',.1)
            for i,msg in enumerate(pending):
                context={'session_id':'router','turn_id':'batch','call_id':'reply-'+str(i)}
                ledger.reply(context,msg['id'],'独立结果'+str(i),kind='answer');ledger.finish(context,msg['id'])
            wait(lambda:'new messages' in smoke.plain(stream))
            (out/'history_unseen.ansi').write_bytes(stream)
            send(b'\x1bOQ',.5);send(b'\x1bOQ',.5)
            # Keep the same history view and multilingual multi-line draft after reflow.
            fcntl.ioctl(fd,termios.TIOCSWINSZ,struct.pack('HHHH',29,48,0,0));os.kill(pid,signal.SIGWINCH)
            stream=smoke.read(fd,.7);send(b'\x1b[D',.3);send(b'\x1b[C',.3)
            (out/'history_narrow.ansi').write_bytes(stream)
            send(b'\x07',.5)
            wait(lambda:'独立结果1' in smoke.plain(stream))
            fcntl.ioctl(fd,termios.TIOCSWINSZ,struct.pack('HHHH',42,156,0,0));os.kill(pid,signal.SIGWINCH)
            stream=smoke.read(fd,.7)
            send(b'\r',.25);wait(lambda:any(r['text']=='尚未发送的草稿\n第二行仍在编辑' for r in ledger.history()['items']))
            # Newlines through bracketed paste must stay in one draft/message.
            before=ledger.status()['latest_seq'];send(b'\x1b[200~'+ '多行粘贴\n第二行'.encode()+b'\x1b[201~',.3);send(b'\r',.3)
            wait(lambda:ledger.status()['latest_seq']>before)
            assert any(r['text']=='多行粘贴\n第二行' for r in ledger.history()['items']),ledger.history()
            # Open read-only full board in the same workspace, then return with draft.
            send('保留输入',.2);send(b'\x1bOQ',.8)
            wait(lambda:'Task board' in smoke.plain(stream) and 'Host: retry policy' in smoke.plain(stream))
            (out/'board.ansi').write_bytes(stream)
            send(b'\x1bOQ',.7);send(b'\r',.3)
            wait(lambda:any(r['text']=='保留输入' for r in ledger.history()['items']))
            # Wide screen capture from actual live TUI after work and reply.
            (out/'wide.ansi').write_bytes(stream)
            fcntl.ioctl(fd,termios.TIOCSWINSZ,struct.pack('HHHH',29,48,0,0));os.kill(pid,signal.SIGWINCH)
            stream=smoke.read(fd,.8);send('窄屏草稿',.3)
            wait(lambda:'屏草稿' in smoke.plain(stream))
            (out/'narrow.ansi').write_bytes(stream)
            # F6 leaves workspace; reopening same panel must preserve draft.
            send(b'\x1b[17~',.7);send('/superagent:ui:chat',.3);send(b'\r',.8)
            send(b'\r',.3);wait(lambda:any(r['text']=='窄屏草稿' for r in ledger.history()['items']))
            bodies=[row['text'] for row in ledger.history()['items'] if row['direction']=='user']
            assert len(bodies)==8 and len(set(bodies))==8,bodies
            # Additional rapid keyboard burst: every Enter is an independent,
            # durable message while the Router fixture intentionally remains idle.
            burst=[f"Rapid-{i:02d}" for i in range(50)]
            started=time.monotonic()
            for text in burst:send(text+"\r",.06)
            wait(lambda:ledger.status()['pending']>=54,seconds=12)
            elapsed=time.monotonic()-started
            received=[row['text'] for row in ledger.history(limit=50)['items'] if row['text'].startswith('Rapid-')]
            assert received==burst,(len(received),received)
            result={'tui':str(binary),'user_messages':len(bodies),'independent_replies':4,'busy_input_retained':True,'bracketed_multiline_paste':True,'board_round_trip':True,'wide_narrow_resize':True,'workspace_f6_resume':True,'mouse_scroll':mouse_scrolled,'history_unseen_and_multiline_draft':True,'rapid_keyboard_messages':len(received),'rapid_submission_test_seconds':round(elapsed,3),'model':'synthetic IPC fixture only'}
            (out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
        finally:
            try:os.kill(pid,signal.SIGTERM)
            except ProcessLookupError:pass
            os.waitpid(pid,0);os.close(fd);ipc.close();store.close()

if __name__=='__main__':
    out=Path(sys.argv[2]);out.mkdir(parents=True,exist_ok=True);run(Path(sys.argv[1]).resolve(strict=True),out)
