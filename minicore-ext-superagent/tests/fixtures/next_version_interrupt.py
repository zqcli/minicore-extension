"""Kill a test Host while a real worker is mid-turn, then restart against the same data.
The extension must retain recorded progress, not silently restart the task. No external API."""
import argparse
import json
import tempfile
import threading
from pathlib import Path

from native_host import call, native, uid, wait_for
from next_version_maintenance import Trace, configure, rows


def run(args,base):
    script=Trace();t=threading.Thread(target=script.serve_forever,daemon=True);t.start()
    try:
        db=configure(args,base,script)
        with native(args.host,base) as first:
            wait_for(lambda:call(db,'status',{})['host_ready'])
            eid=uid();call(db,'chat_send',dict(message_id=eid,operation_id=uid(),text='case:A1'))
            assert script.checkpoint.wait(18),script.errors
            state=rows(db,"SELECT r.id,r.task_id,r.execution_id,r.summary,r.evidence,r.details,x.execution_turn_id FROM reports r JOIN executions x ON x.id=r.execution_id WHERE r.source_event_id=?",eid)
            assert len(state)==1 and json.loads(state[0][5])['kind']=='progress' and state[0][6]
            first.p.kill();first.p.wait(timeout=10)
        script.continue_work.set()
        with native(args.host,base) as second:
            wait_for(lambda:call(db,'status',{})['host_ready'])
            qid=uid();call(db,'chat_send',dict(message_id=qid,operation_id=uid(),text='Independent after restart'))
            wait_for(lambda:rows(db,"SELECT id FROM events WHERE reply_to=? AND kind='answer'",qid),16)
            progressed=rows(db,"SELECT id,task_id,execution_id,summary,evidence,details FROM reports WHERE source_event_id=?",eid)
            assert progressed==[state[0][:6]],progressed
            execution=rows(db,"SELECT id,execution_status,delivery_status,dispatch_status FROM executions WHERE origin_event_id=?",eid)
            assert len(execution)==1 and execution[0][0]==state[0][2] and execution[0][1]!='completed',execution
            assert not rows(db,"SELECT id FROM events WHERE reply_to=? AND kind IN ('answer','result_card')",eid)
            assert not script.errors,script.errors
            return dict(process_interruption='SIGKILL of isolated Host during live worker model request',inference='loopback scripted provider',
                        persisted_before_crash=['report_id','task_id','execution_id','summary','evidence','next_step','native_turn_id'],
                        exact_progress_survived=True,post_restart_execution_state=execution[0][1:],
                        second_execution_rows=0,false_final_answers=0,unrelated_new_question_handled=True,
                        not_tested='No autonomous recovery or model resume decision is expected or claimed.')
    finally:
        script.continue_work.set();script.shutdown();script.server_close();t.join()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    a=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='sa-next-interrupt-') as d:
        print(json.dumps(run(a,Path(d)),indent=2))
