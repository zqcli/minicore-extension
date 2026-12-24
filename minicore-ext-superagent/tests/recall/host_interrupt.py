"""Linux-only true extension-process interruption during first indexing of existing synthetic Host history."""
import argparse, json, os, shutil, signal, sqlite3, tempfile, time
from pathlib import Path
from host_regression import old,install,call,until,ProbeModel,migrate

def run(exe,source):
    with tempfile.TemporaryDirectory(prefix="sa-index-recovery-") as tmp:
        d=Path(tmp)/'fixture'
        shutil.copytree(source,d,ignore=shutil.ignore_patterns("*.recall.sqlite3*","stderr.log","model_query_cache.json"))
        router=json.loads((d/"router.json").read_text());sid=router["session_id"];m=ProbeModel()
        idx=d/"superagent.db.recall.sqlite3"; stop=time.monotonic()+25
        with m.serve() as url:
            install(d,url,router["agent_ids"])
            with old.Host(exe,d) as h:
                info=h.rpc("session.get",target={"session_id":sid})
                migrate(h,sid,info,d)
                tok="probe-"+old.uid(); marker="运行验收指令 "+tok;m.special={marker:("superagent_recall",{"action":"rebuild"},tok)}
                h.send(sid,marker)
                def watermark():
                    if not idx.exists():return None
                    try:
                        with sqlite3.connect(f"file:{idx}?mode=ro",uri=True) as cx:
                            return cx.execute("SELECT max(pos) FROM record WHERE sid=?",(sid,)).fetchone()[0]
                    except sqlite3.OperationalError:return None
                mark=until(lambda: (p if (p:=watermark()) and p<6000 else None),"committed partial prefix",45)
                # Kill only the exact plugin children of the test Host and exact database.
                hits=[]
                for proc in Path('/proc').glob('[0-9]*'):
                    try:
                        argv=proc.joinpath('cmdline').read_bytes().split(b'\0')
                        ppid=int(next(x.split()[1] for x in proc.joinpath('status').read_text().splitlines() if x.startswith('PPid:')))
                    except (OSError,StopIteration,ValueError):continue
                    if ppid==h.p.pid and str(d/"superagent.db").encode() in argv and any(a.endswith(b'/superagent.py') for a in argv):
                        hits.append(int(proc.name))
                assert len(hits)==1,hits
                os.kill(hits[0],signal.SIGKILL)
                # A failed native turn may stop before another model request; then there is
                # deliberately no model receipt. Inspect the Host state, or force-stop
                # this disposable Host if it is still unwinding the killed process.
                end=time.monotonic()+3
                while time.monotonic()<end and tok not in m.done and h.p.poll() is None:
                    if not h.rpc("session.state",target={"session_id":sid})["data"].get("active_turn_id"):break
                    time.sleep(.05)
                if h.p.poll() is None:
                    h.rpc("host.shutdown",operation_id=old.uid(),strategy="force")
                    h.p.wait(timeout=12)
                # A cut-off call must not produce partial results presented as complete.
                observed=(m.tool_results.get(tok) or [None])[0]
                assert not (isinstance(observed,dict) and (observed.get("coverage") or {}).get("status")=="complete"),observed
            m.special={}
            with old.Host(exe,d) as h:
                data,ms=call(h,m,sid,"superagent_recall",{"action":"search","query":"借用室白色门卡","limit":10})
                assert data["coverage"]["status"]=="complete" and data["coverage"]["last_position"]>mark
                assert any("LANTERN-482" in row["assistant"] for row in data["items"])
            return {"real_host":True,"real_extension_sigkill":True,"source":"synthetic persistent active-route session","interrupted_after_committed_position":mark,"crashed_tool_result":str(observed)[:320],"restarted_host_and_extension":True,"recovered_coverage":data['coverage'],"day1_answer":"LANTERN-482","recovery_ms":ms}
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',type=Path,required=True);p.add_argument('--source',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    ans=run(a.host.resolve(),a.source.resolve());a.output.write_text(json.dumps(ans,ensure_ascii=False,indent=2)+'\n');print(a.output)
