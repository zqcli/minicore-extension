"""Independent storage boundary regression: delayed RPC rejection after new task revision."""
import pathlib
import tempfile
import sys
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parents[2]))
from store import Store

def run():
    for kind in ("create","send"):
        with tempfile.TemporaryDirectory(prefix="sa-revision-") as tmp:
            s=Store(pathlib.Path(tmp)/"ledger.sqlite")
            task=s.create_task("Goal","Version 1",status="todo")
            a=s.create_assignment(task["id"],"worker",prompt="Revision one")
            e=s.claim_effect("fixture")
            if kind=="send":
                s.bind_assignment(a["id"],"worker-session",e["id"],"fixture")
                e=s.claim_effect("fixture")
            assert e["kind"]==kind
            assert e["payload"]["revision"]==1
            t=s.update_task(task["id"],{"goal":"Version 2","blocked_reason":"New constraint","status":"in_progress"})
            assert t["revision"]==2
            s.finish_effect(e["id"],"fixture","done",{"rejected":"old Host rejection"})
            now=s.get_task(task["id"])
            assert (now["goal"],now["blocked_reason"],now["status"],now["revision"])==("Version 2","New constraint","in_progress",2),now
            assert s.get_effect(e["id"])["result"]["rejected"]=="old Host rejection"
            s.close()
            print(kind,"old rejection preserved V2 task and recorded factual old failure")
if __name__=="__main__":run()
