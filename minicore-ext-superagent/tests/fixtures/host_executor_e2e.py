"""Actual Host v4, extension direct dispatch and native peer send; only inference scripted."""
import argparse
import contextlib
import http.server
import json
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path

from native_host import call, native, prepare, uid, wait_for, write_json

def objects(text):
    decoder = json.JSONDecoder()
    for i,ch in enumerate(text):
        if ch=="{":
            try: yield decoder.raw_decode(text[i:])[0]
            except ValueError: pass

def payload(messages):
    msg=next((m for m in reversed(messages) if m['role']=='tool'),None)
    if msg is None:return {}
    raw=msg.get('content','')
    if not isinstance(raw,str):raw=json.dumps(raw)
    vals=list(objects(raw))
    for v in vals:
        if isinstance(v,dict) and 'ok' in v:
            if not v['ok']:raise RuntimeError(str(v['error']))
            return v['data']
    return vals[0] if vals else {'raw':raw[:600]}

def accepted_dispatch(value):
    assert value.get('dispatch_status') == 'accepted', value
    assert value.get('execution_id') and value.get('task_message_id') and value.get('target_session_id'), value
    assert 'native_call' not in value, ('Router should receive a receipt, never a second dispatch instruction', value)
    return value

class Script(http.server.ThreadingHTTPServer):
    daemon_threads=True
    def __init__(self):
        super().__init__(('127.0.0.1',0),Handler)
        self.lock=threading.Lock();self.errors=[];self.stages={};self.shared={};self.sent=threading.Event();self.seen=threading.Event();self.all_inputs=[];self.issued=[]
    def step(self,d):
        role=d['model'];msgs=d['messages'];v=payload(msgs)
        with self.lock:
            n=self.stages.get(role,0);self.stages[role]=n+1
            self.all_inputs.append((role, n, msgs[-1]['role'],str(msgs[-1].get('content',''))[:250]))
        if role=='fixture-worker':
            assert 'PRIVATE HOUSEHOLD' not in str(msgs)
            if n==0:
                if not self.sent.wait(12):raise TimeoutError('no peer result while worker active')
                return ('superagent_report',{'kind':'ready','summary':'Verified project output','evidence':['fixture:artifact']})
            if any('peer evidence check' in str(m.get('content','')) for m in msgs):self.seen.set()
            return None
        if role=='fixture-helper':
            assert 'PRIVATE HOUSEHOLD' not in str(msgs)
            if n==0:return ('superagent_assign',{'action':'lookup','mode':'peers'})
            if n==1:
                assert self.shared['worker'] in [r['session_id'] for r in v['rows']],('lookup',v)
                return ('agent',{'action':'send','mode':'follow_up','text':'peer evidence check','target':self.shared['worker']})
            if n==2:
                assert 'accepted' in str(v).lower() and 'denied' not in str(v).lower(),v
                self.sent.set()
                return ('superagent_report',{'kind':'helper_result','summary':'Peer accepted evidence check','evidence':[]})
            return None
        if n==0:return ('superagent_inbox',{'action':'claim'})
        if n==1:
            self.shared['e']=v['items'][0]['event_id']
            return ('superagent_inbox',{'action':'plan','event_id':self.shared['e'],'items':[
                {'intent':'task','label':'Project deliverable','scope':'work'},{'intent':'helper','label':'Independent verification','scope':'work'},
                {'intent':'ignore','label':'Unrelated personal remark','scope':'personal'}]})
        if n==2:
            self.shared['items']=[r['item_id'] for r in v['items']]
            return ('superagent_task',{'action':'create','event_id':self.shared['e'],'item_id':self.shared['items'][0],'title':'Native fixture','goal':'Verify project output','scope':'work'})
        if n==3:
            self.shared['t']=v['task_id']
            return ('superagent_assign',{'action':'dispatch','event_id':self.shared['e'],'item_id':self.shared['items'][0],'task_id':v['task_id'],'expected_revision':1,'executor_kind':'worker','brief':'Check project output.'})
        if n==4:
            self.shared['worker']=accepted_dispatch(v)['target_session_id']
            return ('superagent_assign',{'action':'dispatch','event_id':self.shared['e'],'item_id':self.shared['items'][1],'executor_kind':'helper','brief':'Verify peer evidence.'})
        if n==5:
            accepted_dispatch(v)
            return ('superagent_inbox',{'action':'finish','event_id':self.shared['e']})
        return None
class Matrix:
    labels=("W1","W2","H1","H2")
    def __init__(self):
        self.n={};self.sid={};self.tasks={};self.lookup={};self.edges=set();self.seen=set()
        self.lock=threading.Lock();self.go=threading.Event();self.done=threading.Barrier(4)
    def step(self,req):
        msgs=req["messages"]
        if req["model"].startswith("fixture-"):
            user=" ".join(str(m.get("content","")) for m in msgs if m["role"]=="user")
            assert "PRIVATE HOUSEHOLD" not in str(msgs)
            label=next(label for label in self.labels if "matrix-role:"+label in user)
            with self.lock:
                self.seen.update((s,label) for s in self.labels if s!=label and "matrix-note:"+s+"->"+label in user)
        else:label="router"
        with self.lock:
            n=self.n.get(label,0);self.n[label]=n+1
        v=payload(msgs)
        if label=="router":
            if n==0:return ("superagent_inbox",{"action":"claim"})
            if n==1:
                self.e=v["items"][0]["event_id"]
                return ("superagent_inbox",{"action":"plan","event_id":self.e,"items":[{"intent":"task" if l[0]=="W" else "helper","label":l,"scope":"work"} for l in self.labels]})
            if n==2:self.items=[r["item_id"] for r in v["items"]]
            if n in (2,3):
                if n==3:self.tasks[0]=v["task_id"]
                return ("superagent_task",{"action":"create","event_id":self.e,"item_id":self.items[n-2],"title":self.labels[n-2],"goal":"verify peer delivery","scope":"work"})
            if n==4:self.tasks[1]=v["task_id"]
            if 4<=n<8:
                j=n-4;l=self.labels[j]
                if n>4:accepted_dispatch(v)
                return ("superagent_assign",dict(action="dispatch",event_id=self.e,item_id=self.items[j],executor_kind="worker" if j<2 else "helper",brief="matrix-role:"+l,**({"task_id":self.tasks[j],"expected_revision":1} if j<2 else {})))
            if n==8:
                accepted_dispatch(v)
                return ("superagent_inbox",{"action":"finish","event_id":self.e})
            return None
        if n==0:
            assert self.go.wait(15),"four active peers not seen"
            return ("superagent_assign",{"action":"lookup","mode":"peers"})
        others=[l for l in self.labels if l!=label]
        if n==1:
            assert {r["session_id"] for r in v["rows"]}=={self.sid[l] for l in others},(label,v)
        if 2<=n<=4:
            assert "accepted" in str(v).lower(),(label,v)
            with self.lock:self.edges.add((label,others[n-2]))
        if 1<=n<=3:
            dest=others[n-1]
            return ("agent",{"action":"send","mode":"steer","target":self.sid[dest],"text":"matrix-note:"+label+"->"+dest})
        if n==4:
            self.done.wait(15)
            return ("superagent_assign",{"action":"lookup","mode":"peers"})
        if n==5:return ("superagent_report",{"kind":"ready" if label[0]=="W" else "helper_result","summary":"matrix completed","evidence":["fixture:peer"]})
        return None

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def do_POST(self):
        d=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        try: tool=self.server.step(d)
        except Exception as e:
            self.server.errors.append(repr(e));self.server.sent.set();tool=None
        if tool:self.server.issued.append((d['model'],tool[0],tool[1].get('action')))
        chunks=([({'tool_calls':[{'index':0,'id':'c'+uid(),'type':'function','function':{'name':tool[0],'arguments':json.dumps(tool[1])}}]},None),({},'tool_calls')] if tool else [({'content':'Finished fixture.'},None),({},'stop')])
        body=(''.join('data: '+json.dumps({'choices':[{'index':0,'delta':c,'finish_reason':r}]})+'\n\n' for c,r in chunks)+'data: [DONE]\n\n').encode()
        self.send_response(200);self.send_header('Content-Type','text/event-stream');self.send_header('Content-Length',str(len(body)));self.end_headers()
        with contextlib.suppress(BrokenPipeError,ConnectionResetError): self.wfile.write(body)

def tools(*names):return [{'name':n} for n in names]

def run(a,base):
    server=Script();thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    prepared=threading.Event();allow_delegate=threading.Event();unrelated=threading.Event();allow_finish=threading.Event()
    if a.matrix:
        matrix=Matrix();server.step=matrix.step
    if a.reuse:
        regular=server.step;counter={"router":0,"worker":0}
        def twice(req):
            if req["model"]=="fixture-worker":
                counter["worker"]+=1
                return ("superagent_report",{"kind":"ready","summary":"Verified work","evidence":["fixture:verified"]}) if counter["worker"]%2 else None
            n=counter["router"];counter["router"]+=1
            if n<=3:
                out=regular(req)
                if n==1:out[1]["items"]=out[1]["items"][:1]
                if n==3:out[1].update(delivery_mode="result_card",expected_result_type="ready")
                return out
            if n==4:
                server.shared["worker"]=accepted_dispatch(payload(req["messages"]))["target_session_id"]
                return ("superagent_inbox",{"action":"finish","event_id":server.shared["e"]})
            if n==5:
                prepared.set();assert allow_delegate.wait(12);return ("superagent_inbox",{"action":"claim","limit":4})
            if n==6:
                items=payload(req["messages"])["items"];ev=next(q for q in items if q["event_id"]==server.shared["next"])
                return ("superagent_assign",{"action":"dispatch","event_id":ev["event_id"],"task_id":server.shared["t"],"expected_revision":1,"executor_kind":"worker","brief":"Continue the same accepted task","delivery_mode":"result_card","expected_result_type":"ready"})
            if n==7:
                v=accepted_dispatch(payload(req["messages"]));assert v["target_session_id"]==server.shared["worker"],("same task but not reused",v["target_session_id"],server.shared["worker"])
                return ("superagent_inbox",{"action":"finish","event_id":server.shared["next"]})
            return None
        server.step=twice
    if a.queued_stop or a.drop_reply or a.closed_target or a.callback_fence:
        regular=server.step
        def busy(request):
            role=request["model"]
            if role=="fixture-worker":
                if a.closed_target:raise AssertionError("closed target should not have executed")
                if a.drop_reply or a.callback_fence:
                    n=server.stages.get(role,0);server.stages[role]=n+1
                    return ('superagent_report',dict(kind='ready',summary='Verified despite receipt loss',evidence=['fixture:actual'])) if n==0 else None
                if not unrelated.is_set():
                    unrelated.set();allow_finish.wait(20)
                else:
                    server.sent.wait(20)
                return None
            n=server.stages.get(role,0)
            if n<4:
                result=regular(request)
                if n==1:result[1]["items"]=result[1]["items"][:1]
                if n==3:
                    result[1].update(delivery_mode='result_card',expected_result_type='ready')
                    server.shared['request']=result[1]
                return result
            server.stages[role]=n+1
            if n==4:
                v=payload(request['messages'])
                if a.closed_target:
                    assert v['dispatch_status']=='rejected' and v['task_message_id'] is None,v
                    server.shared['initial_receipt']=v
                    return ('superagent_assign',server.shared['request'])
                if a.drop_reply or a.callback_fence:
                    assert v.get('dispatch_status') in ('accepted','unknown') and v.get('execution_id'),v
                    server.shared['initial_receipt']=v
                    return ('superagent_assign',server.shared['request'])
                accepted_dispatch(v)
                return ('superagent_inbox',dict(action='finish',event_id=server.shared['e']))
            if n==5 and a.closed_target:
                v=payload(request['messages'])
                assert v['dispatch_status']=='rejected' and v['task_message_id'] is None,v
                assert v['execution_id']==server.shared['initial_receipt']['execution_id'],v
                server.shared['replayed_receipt']=v
                return None
            if n==5 and (a.drop_reply or a.callback_fence):
                v=accepted_dispatch(payload(request['messages']))
                assert v['execution_id']==server.shared['initial_receipt']['execution_id'],v
                server.shared['replayed_receipt']=v
                return ('superagent_inbox',dict(action='finish',event_id=server.shared['e']))
            return None
        server.step=busy
    if a.callback_fence:
        # Callback-lease semantics still apply to the live helper, not the independent worker root.
        def live_helper(req):
            role=req['model'];n=server.stages.get(role,0);server.stages[role]=n+1
            if role=='fixture-helper':
                return ('superagent_report',dict(kind='helper_result',summary='Verified by the actual helper.',evidence=[])) if n==0 else None
            if n==0:return ('superagent_inbox',dict(action='claim',limit=1))
            v=payload(req['messages'])
            if n==1:
                eid=v['items'][0]['event_id'];server.shared['e']=eid
                server.shared['request']=dict(action='dispatch',event_id=eid,executor_kind='helper',brief='Verify real callback lease.')
                return ('superagent_assign',server.shared['request'])
            if n==2:
                server.shared['initial_receipt']=accepted_dispatch(v)
                return ('superagent_assign',server.shared['request'])
            if n==3:
                server.shared['replayed_receipt']=accepted_dispatch(v)
                assert v['execution_id']==server.shared['initial_receipt']['execution_id']
                return ('superagent_inbox',dict(action='finish',event_id=server.shared['e']))
            return None
        server.step=live_helper
    try:
        db=prepare(a.host,a.extension,a.stock,base,server.server_port,'auto')
        cfg=base/'config'; f=cfg/'extensions.json'; ex=json.loads(f.read_text()); backend=ex['extensions']['superagent']['backend']; owner=backend['settings'];sid=owner['router_session']
        fhost=cfg/'host.json';hc=json.loads(fhost.read_text());router_tools=tools('agent','superagent_inbox','superagent_assign','superagent_task','superagent_reply')
        children_tools=tools('agent','superagent_assign','superagent_report')
        hc['tools']=router_tools+tools('superagent_report'); profile=next((cfg/'agents').glob('*.json')); root=json.loads(profile.read_text());root['session_defaults']['tools']=router_tools;write_json(profile,root)
        for role in ('helper','worker'):
            model=dict(hc['models'][0],name='provider/'+role,model='fixture-'+role);hc['models'].append(model)
            child=dict(root,key=role,name=role,session_defaults=dict(root['session_defaults'],tools=children_tools,model=model['name'],execution={'approval':'auto'}))
            write_json(cfg/'agents'/(role+'.json'),child)
        if a.with_members:
            assert a.matrix, "member-enabled formal peer coverage uses the matrix"
            member=dict(root,key='member',name='member',session_defaults=dict(root['session_defaults'],tools=tools('agent'),web_search='off',execution={'approval':'auto'}))
            write_json(cfg/'agents'/'member.json',member)
        write_json(fhost,hc)
        with native(a.host,base) as h:
            agents={r['name']:r['id'] for r in h.call('agent.list')['items']}
            for role in ('helper','worker'):owner[role+'_agents']=[agents[role]];backend['grants']['automation']['agents'].append(agents[role])
            if a.with_members:
                owner['worker_member_agents']=[agents['member']]
                backend['grants']['automation']['agents'].append(agents['member'])
            conf=h.call('session.get',target={'session_id':sid});h.call('session.update',target={'session_id':sid},operation_id=uid(),binding={'mode':'revision','binding_revision':conf['binding_revision']},expected_config_revision=conf['config_revision'],changes={'config':{'tools':router_tools,'web_search':'off','execution':{'approval':'auto'}}})
        if a.queued_stop or a.drop_reply or a.closed_target or a.callback_fence:
            marker=base/'delegate-gate.json'
            original=backend['process']
            backend['process']={**original,'command':sys.executable,
                'args':[str(Path(__file__).with_name('delegate_relay.py')),'fence' if a.callback_fence else 'drop_reply' if a.drop_reply else 'pause',
                    str(marker),original['command'],*original['args']]}
        write_json(f,ex)
        with native(a.host,base) as h:
            wait_for(lambda:call(db,'status',{})['host_ready'])
            eid=uid();call(db,'chat_send',dict(message_id=eid,operation_id=uid(),text='Project check + independent verification; PRIVATE HOUSEHOLD diary entry.'))
            if a.matrix:
                def live():
                    if server.errors:
                        st=call(db,'status',{});raise AssertionError((server.errors,matrix.n,st.get("host_ready"),st["router"].get("error"),st["router"].get("claim_recovery_error")))
                    with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                        rr=list(c.execute("select json_extract(contract,'$.brief'),target_session_id from executions where execution_status='running'"))
                    return rr if len(rr)==4 else None
                matrix.sid={brief.split(":")[1]:sid for brief,sid in wait_for(live)}
                if a.with_members:
                    with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                        policies=[json.loads(r[0])['native_policy']['member_agents'] for r in c.execute("SELECT contract FROM executions e JOIN assignments a ON a.id=e.assignment_id WHERE a.kind='worker'")]
                    assert policies==[[agents['member']],[agents['member']]],policies
                matrix.go.set()
                def settled():
                    if server.errors:
                        st=call(db,'status',{});raise AssertionError((server.errors,matrix.n,st.get("host_ready"),st["router"].get("error"),st["router"].get("claim_recovery_error")))
                    with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                        return c.execute("select count(*) from executions where execution_status='completed' AND ((dispatch_origin='root' AND delivery_status='not_applicable') OR (dispatch_origin='live' AND delivery_status='accepted'))").fetchone()[0]==4
                wait_for(settled,timeout=25)
                expected={(i,j) for i in matrix.labels for j in matrix.labels if i!=j}
                assert matrix.edges==expected and matrix.seen==expected,(matrix.edges,matrix.seen)
                dispatch_calls=[call for call in server.issued if not call[0].startswith('fixture-') and call[1:]==('superagent_assign','dispatch')]
                native_launch_calls=[call for call in server.issued if not call[0].startswith('fixture-') and call[1]=='agent' and call[2] in ('create','delegate')]
                assert len(dispatch_calls)==4 and not native_launch_calls,(dispatch_calls,native_launch_calls)
                print(json.dumps({"real_host":h.call("host.info")["version"],"active_workers":2,"active_helpers":2,"native_directed_sends":len(matrix.edges),"read_back_by_target":len(matrix.seen),"mixed_source_input_not_forwarded":True,"router_dispatch_toolcalls":len(dispatch_calls),"router_native_launch_toolcalls":len(native_launch_calls),"authorized_member_profile_configured":a.with_members}));return
            if a.reuse:
                assert prepared.wait(12),server.errors
                def receipts():
                    with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                        return list(c.execute("select target_session_id,task_message_id,execution_turn_id from executions where execution_status='completed' AND ((dispatch_origin='root' AND delivery_status='not_applicable') OR (dispatch_origin='live' AND delivery_status='accepted')) order by rowid"))
                wait_for(lambda:len(receipts())==1)
                info=h.call("session.state",target={"session_id":server.shared["worker"]})["data"]
                assert info["last_result"] and info["active_turn_id"] is None,info
                server.shared["next"]=uid()
                call(db,"chat_send",dict(message_id=server.shared["next"],operation_id=uid(),task_id=server.shared["t"],text="Continue the prior entrusted task."))
                allow_delegate.set()
                def completed_two():
                    if server.errors:raise AssertionError(server.errors)
                    rows=receipts();return rows if len(rows)==2 else None
                rows=wait_for(completed_two)
                assert rows[0][0]==rows[1][0] and rows[0][1]!=rows[1][1] and rows[0][2]!=rows[1][2]
                print(json.dumps({"real_host":h.call("host.info")["version"],"one_persistent_worker":True,"same_task":True,"distinct_delegations_and_turns":2}));return
            if a.queued_stop:
                frame=wait_for(lambda:json.loads(marker.read_text()),timeout=12)
                target=frame['params']['target']
                with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                    assert c.execute("SELECT target_session_id,task_message_id FROM executions").fetchall()==[(target['session_id'],None)]
                assert frame['params']['binding']['mode']=='revision'
                h.call("message.send",target=target,binding={"mode":"current"},message_id=uid(),mode="follow_up",text="Hold unrelated older Turn for edge test")
                assert unrelated.wait(8)
                other=h.call("session.state",target=target)["data"]["active_turn_id"];assert other
                marker.with_suffix('.release').touch()
                def execution():
                    with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                        return c.execute("select id,task_message_id,execution_turn_id,execution_status from executions order by rowid limit 1").fetchone()
                x=wait_for(lambda:(r if (r:=execution()) and r[3]=="queued" else None))
                assert x[1] and not x[2]
                req={"execution_id":x[0],"operation_id":uid(),"expected_turn_id":None}
                ack=call(db,"stop_execution",req);assert ack["status"]=="queued_stop_requested" and ack["turn_id"] is None
                assert call(db,"stop_execution",req)==ack
                assert h.call("session.state",target=target)["data"]["active_turn_id"]==other
                allow_finish.set()
                end=wait_for(lambda:(r if (r:=execution()) and r[3]=="cancelled" else None),timeout=15)
                assert end[2] and end[2]!=other
                good=h.call("turn.result",target=target,turn_id=other);assert good["info"]["outcome"]=="completed"
                print(json.dumps({"real_host":h.call("host.info")["version"],"queued_stop":"recorded before delegated Turn, then exact cancelled","prior_unrelated_turn":"completed","duplicate_request":"single receipt"}))
                return
            if a.closed_target:
                frame=wait_for(lambda:json.loads(marker.read_text()),timeout=12)
                target=frame['params']['target']
                close=h.call('session.close',target=target,operation_id=uid(),binding={'mode':'current'})
                assert close['result']['lifecycle'] in ('closing','closed'),close
                wait_for(lambda:h.call('session.state',target=target)['data']['lifecycle']=='closed',timeout=5)
                marker.with_suffix('.release').touch()
                def replayed_rejection():
                    if server.errors:raise AssertionError(server.errors)
                    return server.shared.get('replayed_receipt')
                replay=wait_for(replayed_rejection,timeout=15)
                with sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True) as c:
                    assert c.execute("SELECT id,dispatch_status,task_message_id FROM executions").fetchall()==[(replay['execution_id'],'rejected',None)]
                assert not h.call('session.delegations',target={'session_id':sid}).get('outgoing')
                assert server.stages.get('fixture-worker',0)==0
                print(json.dumps(dict(actual_target_closed_before_admission=True,dispatch='rejected',same_receipt_on_replay=True,native_delegations=0)))
                return
            if a.drop_reply or a.callback_fence:
                actual=wait_for(lambda:json.loads(marker.with_suffix('.receipt').read_text()),timeout=15)
                wire_result=actual['result'] if a.callback_fence else actual['result']['result']
                facts=wire_result['accepted']
                assert (facts.get('result') or facts).get('delivery')=='accepted',facts
                def replayed():
                    if server.errors:raise AssertionError(server.errors)
                    return server.shared.get('replayed_receipt')
                replay=wait_for(replayed,timeout=20)
                assert replay['task_message_id']==wire_result['task_message_id'],(replay,actual)
                def settled():
                    with sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True) as c:
                        return list(c.execute("SELECT id,task_message_id,execution_status,delivery_status FROM executions"))
                delivery='accepted' if a.callback_fence else 'not_applicable'
                records=wait_for(lambda:(r if (r:=settled()) and r[0][2:] == ('completed',delivery) else None))
                assert records==[(replay['execution_id'],replay['task_message_id'],'completed',delivery)],records
                ds=h.call('session.delegations',target={'session_id':replay['target_session_id']})['incoming']
                assert len(ds)==1 and ds[0]['task_message_id']==replay['task_message_id'],ds
                if a.callback_fence:
                    assert ds[0]['caller']['session_id']==sid and ds[0].get('origin') and not ds[0].get('automation_id'),ds
                    for key in ('qa-duplicate','qa-forged','qa-stale'):
                        denied=wait_for(lambda:json.loads(marker.with_suffix('.'+key).read_text()),timeout=10)
                        assert denied.get('result',{}).get('status')=='rejected',denied
                    print(json.dumps(dict(duplicate_invocation_rejected=True,forged_invocation_rejected=True,completed_invocation_rejected=True,native_live_helper_delegations=1)))
                else:
                    assert ds[0]['automation_id']=='superagent' and not ds[0].get('caller') and not ds[0].get('origin'),ds
                    print(json.dumps(dict(actual_host_receipt_dropped=True,receipt_reconciled=True,dispatch_replayed_same_execution=True,native_delegations=1)))
                return
            def complete():
                if server.errors:raise AssertionError((server.errors,server.stages,server.all_inputs[-6:]))
                with sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True) as c:
                    c.row_factory=sqlite3.Row
                    rec=[dict(r) for r in c.execute('select a.kind,e.dispatch_origin,e.target_session_id,e.execution_status,e.delivery_status,e.task_message_id,e.execution_turn_id,e.id from executions e join assignments a on a.id=e.assignment_id order by a.kind')]
                    return rec if len(rec)==2 and all(r['execution_status']=='completed' and (r['dispatch_origin'],r['delivery_status'])==({'worker':('root','not_applicable'),'helper':('live','accepted')}[r['kind']]) for r in rec) else False
            try: rec=wait_for(complete,timeout=30)
            except Exception:
                print('diagnostic:',server.stages,server.all_inputs[-10:],call(db,'status',{}),flush=True);raise
            with sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True) as c: reports=list(c.execute('select kind,summary from reports order by kind'))
            assert [r[0] for r in reports]==['helper_result','ready'],reports
            assert server.sent.is_set() and server.seen.wait(5),'peer input was not delivered'
            inspect=call(db,'inspect_execution',{'execution_id':rec[1]['id'],'limit':2})
            assert inspect['read_only'] and inspect['rows'],inspect
            dispatch_calls=[call for call in server.issued if not call[0].startswith('fixture-') and call[1:]==('superagent_assign','dispatch')]
            native_launch_calls=[call for call in server.issued if not call[0].startswith('fixture-') and call[1]=='agent' and call[2] in ('create','delegate')]
            assert len(dispatch_calls)==2 and not native_launch_calls,(dispatch_calls,native_launch_calls)
            print(json.dumps({'router_dispatch_toolcalls':len(dispatch_calls),'router_native_launch_toolcalls':len(native_launch_calls),'real_host':h.call('host.info')['version'],'native_actions':['session.delegate(root worker)','turn.delegate(helper)','agent.send(follow_up)'],'executions':rec,'reports':reports,'peer_received':True,'private_mixed_input_absent':True,'inspect_readonly':True,'inference':'scripted local provider'},ensure_ascii=False))
    finally:allow_delegate.set();allow_finish.set();server.sent.set();server.shutdown();server.server_close();thread.join()
# The fixture is the operator; a v4 Extension has no interaction.answer grant.
def ask_case(a,base):
    server=Script()
    calls=[]
    def claim_once(request):
        calls.append(request["messages"])
        return ("superagent_inbox",{"action":"claim"}) if len(calls)==1 else None
    server.step=claim_once
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        db=prepare(a.host,a.extension,a.stock,base,server.server_port,"ask")
        cfg=json.loads((base/"config"/"extensions.json").read_text())
        sid=cfg["extensions"]["superagent"]["backend"]["settings"]["router_session"];target={"session_id":sid}
        with native(a.host,base) as h:
            wait_for(lambda: call(db,"status",{})["host_ready"])
            eid=uid();call(db,"chat_send",{"operation_id":uid(),"message_id":eid,"text":"Test an actual operator approval"})
            st=wait_for(lambda:(st if (st:=h.call("session.state",target=target)["data"])["pending_interactions"] else None))
            turn=st["active_turn_id"];slot=st["pending_interactions"][0]
            assert slot["request"]["kind"]=="approval"
            with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as conn:
                assert conn.execute("select state from events where id=?",(eid,)).fetchone()==("pending",)
            ans=h.call("interaction.answer",target=target,binding={"mode":"current"},operation_id=uid(),interaction_id=slot["interaction_id"],decision="deny")
            assert ans["result"]["status"]=="answered" and ans["turn_id"]==turn
            ref={"turn_id":turn,"tool_call_id":slot["tool_call_id"]}
            tool=wait_for(lambda:(t if (t:=h.call("toolcall.get",target=target,tool=ref)["data"])["state"]=="finished" else None))
            assert tool["result"]["outcome"]=="denied",tool
            with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as conn:
                assert conn.execute("select state from events where id=?",(eid,)).fetchone()==("pending",)
                assert conn.execute("select count(*) from events where direction='reply' and kind!='ack'").fetchone()[0]==0
            print(json.dumps({"real_host":h.call("host.info")["version"],"native_ask":"pending→operator deny→Host toolcall denied","input_retained":True,"inference":"scripted local provider"}))
    finally:server.shutdown();server.server_close();thread.join()
def missing_turn_case(a,base):
    from scripted_provider import serve_provider
    for missing_first in (False, True):
        case=base/("missing-first" if missing_first else "retained-first")
        case.mkdir()
        with serve_provider() as p:
            db=prepare(a.host,a.extension,a.stock,case,p.server_port,"auto")
            sid=json.loads((case/"config/extensions.json").read_text())["extensions"]["superagent"]["backend"]["settings"]["router_session"]
            target={"session_id":sid}
            anchor,missing,recoverable,fresh=(uid() for _ in range(4))
            p.release.set()
            with native(a.host,case) as h:
                wait_for(lambda:call(db,"status",{})["host_ready"])
                call(db,"chat_send",dict(message_id=anchor,operation_id=uid(),text="Establish a genuine completed Turn."))
                wait_for(lambda:any(r["reply_to"]==anchor for r in call(db,"chat_page",{})["rows"]))
                last=wait_for(lambda:h.call("session.state",target=target)["data"]["last_result"])
                turn=last["turn_id"]
                live=h.call("turn.result",target=target,turn_id=turn)
                assert live["info"]["outcome"]=="completed"
            # Offline fault injection only. B references the real historical Router Turn;
            # A has no Host history. Exercise both orderings of the recovery scan.
            ordered=[(missing,uid()),(recoverable,turn)]
            if not missing_first:ordered.reverse()
            with sqlite3.connect(db) as c:
                c.executemany("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state,claim_host,claim_session,claim_turn) VALUES(?,'main','user','user','older intake','owner','main_chat',1,'claimed',?,?,?)",
                              [(eid,live["host_incarnation"],sid,tid) for eid,tid in ordered])
                assert [r[1] for r in c.execute("SELECT DISTINCT claim_host,claim_turn FROM events WHERE state='claimed' AND claim_session=?",(sid,))]==[tid for _,tid in ordered]
            with native(a.host,case) as h:
                saved=h.call("turn.result",target=target,turn_id=turn)
                assert saved["origin"]=="saved" and saved["terminal"]["outcome"]=="completed"
                wait_for(lambda:call(db,"status",{})["host_ready"])
                call(db,"chat_send",dict(message_id=fresh,operation_id=uid(),text="Independent new question."))
                def answered():
                    rows=call(db,"chat_page",{})["rows"]
                    return {recoverable,fresh}<={r["reply_to"] for r in rows if r["direction"]=="reply"}
                wait_for(answered)
                assert call(db,"status",{})["router"]["claim_recovery_error"]
                with sqlite3.connect("file:"+str(db)+"?mode=ro",uri=True) as c:
                    assert c.execute("SELECT state FROM events WHERE id=?",(missing,)).fetchone()==("claimed",)
                    assert sorted(r[0] for r in c.execute("SELECT reply_to FROM events WHERE direction='reply'"))==sorted([anchor,recoverable,fresh])
                # The reply tool commits before its model Turn ends. Do not kill
                # an in-flight provider request when shutting down the fixture.
                wait_for(lambda:(st:=h.call("session.state",target=target)["data"])["active_turn_id"] is None and st["last_result"])
            assert sorted(p.inputs)==sorted([anchor,recoverable,fresh]) and not p.errors
            print(json.dumps({"order":case.name,"unavailable":"still claimed, no reply","saved_terminal":"recovered and answered once","new_input":"answered once","old_claims":"offline seed","native_host":True,"inference":"scripted"}),flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    for k in ('stock','host','extension'):p.add_argument('--'+k,type=lambda s:Path(s).resolve(),required=True)
    p.add_argument('--keep',type=Path);p.add_argument('--matrix',action='store_true');p.add_argument('--with-members',action='store_true');p.add_argument('--reuse',action='store_true');p.add_argument('--queued-stop',action='store_true');p.add_argument('--drop-reply',action='store_true');p.add_argument('--closed-target',action='store_true');p.add_argument('--callback-fence',action='store_true');p.add_argument('--ask',action='store_true');p.add_argument('--missing-turn',action='store_true');a=p.parse_args();run=missing_turn_case if a.missing_turn else ask_case if a.ask else run
    if a.keep:a.keep.mkdir(mode=0o700);run(a,a.keep.resolve())
    else:
        with tempfile.TemporaryDirectory() as d:run(a,Path(d))
