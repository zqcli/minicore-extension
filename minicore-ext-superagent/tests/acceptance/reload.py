"""Two real extension processes; local lock takeover and ambiguous create recovery."""
from rpc_load import Host,Client,WA,until,dbq
from pathlib import Path
import tempfile,time,json

def run(db):
    h=Host();h.human();active=Client(db,h);replacement=None
    try:
        x=active.call('task',action='create',title='uncertain',goal='Do once')
        h.hold_create=True
        a=active.call('assign',action='create',task_id=x['id'],worker_profile=WA,prompt='do once')
        assert h.reached.wait(5)
        replacement=Client(db,h,autowait=False)
        assert replacement.call('task',expected='either',action='search')[0]=='failed'
        assert h.calls['session.create']==1
        # Replacement must wait for guard release and must not replay an unbound create after crash.
        active.w.kill();h.hold_create=False;replacement.waitready()
        row=replacement.call('assign',action='get',assignment_id=a['id'])
        assert row['status']=='unknown' and not row['session_id']
        assert h.calls['session.create']==1 and len(h.messages)==0
        # Independent tasks still progress while the unreconciled create remains visible.
        y=replacement.call('task',action='create',title='independent',goal='separate')
        b=replacement.call('assign',action='create',task_id=y['id'],worker_profile=WA,prompt='unrelated')
        until(lambda:replacement.call('assign',action='get',assignment_id=b['id'])['status']=='dispatched')
        assert h.calls['session.create']==2 and len(h.messages)==1 and y['id'] in h.messages[0][1]
        assert replacement.call('assign',action='get',assignment_id=a['id'])['status']=='unknown'
        return {'processes':2,'second_owner_admitted_while_first_active':False,'unconfirmed_creates_replayed':0,'unrelated_assignments_after_takeover':1,'outcome':'passed'}
    finally:
        if replacement and replacement.w.p.poll() is None:replacement.w.stop()
        if active.w.p.poll() is None:active.w.stop()
if __name__=='__main__':
    with tempfile.TemporaryDirectory() as d:print(json.dumps(run(Path(d)/'test.db'),indent=2))
