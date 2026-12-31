"""Real native Router functional smoke (never supplies a scripted action/answer).
The proxy relays real llama.cpp streaming output unchanged; it caps requests/tokens and
records the model's previous native tool requests/results. Actual delivery is checked via IPC."""
import argparse, collections, contextlib, hashlib, http.server, json, shutil, sqlite3, threading
from pathlib import Path
import tempfile, time
from urllib.request import Request
from real_reader import HERE, HTTP, MODEL, GEN, engine, write, jdump
from native_host import call, native, prepare, wait_for, uid, write_json
class Relay(http.server.BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def do_POST(self):
        def fail(code,msg):self.send_error(code,msg)
        try:
            if self.path!="/v1/chat/completions":return fail(404,"unsupported eval endpoint")
            data=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            s=self.server
            with s.lock:
                if len(s.requests)>=8:return fail(429,"per-case request budget")
                msgs=data["messages"]
                calls={t.get("id"):t.get("function",{}) for m in msgs for t in m.get("tool_calls",[]) if m.get("role")=="assistant"}
                tool_log=[]
                for m in msgs:
                    if m.get("role")!="tool":continue
                    fn=calls.get(m.get("tool_call_id"),{});result=m.get("content","");raw=jdump(result) if not isinstance(result,str) else result
                    tool_log.append({"name":fn.get("name"),"args":fn.get("arguments"),"out":raw[:4200],"bytes":len(raw)})
                s.requests.append({"request":len(s.requests)+1,"last_tools":tool_log[-4:],"tools_seen":len(tool_log),
                    "last_user_role":msgs[-1].get("role"),"request_digest":hashlib.sha256(jdump(msgs).encode()).hexdigest()})
            data.update(s.generation,model=s.model,stream=True)
            req=Request(s.url+"/v1/chat/completions",data=jdump(data).encode(),headers={"Content-Type":"application/json"})
            with HTTP.open(req,timeout=45) as upstream:
                self.send_response(200);self.send_header("Content-Type","text/event-stream");self.send_header("Connection","close");self.end_headers()
                for chunk in upstream:
                    self.wfile.write(chunk);self.wfile.flush()
        except (BrokenPipeError,ConnectionResetError):pass
        except Exception as e:
            self.server.errors.append(f"{type(e).__name__}:{str(e)[:120]}")
            with contextlib.suppress(OSError):fail(502,"bounded inference relay failed")
def native_log_summary(data_root):
    tool_results=collections.Counter(); turns=[]
    for path in sorted(data_root.glob("sessions/*/history.jsonl")):
        for line in path.open():
            entry=json.loads(line)["entry"]; data=entry.get("data",{}); item=data.get("item",{})
            if item.get("type")=="tool_result":
                tool=item.get("data",{});tool_results[str(tool.get("tool_name") or tool.get("name") or "unknown")]+=1
            if "tool_rounds" in data and "turn_id" in data:
                turns.append({key:data.get(key) for key in ("requests","tool_rounds","outcome","reason")})
    return {"turns":turns,"tool_results":dict(tool_results)}
def run_case(a,d,url,suite,case):
    srv=http.server.ThreadingHTTPServer(("127.0.0.1",0),Relay);srv.daemon_threads=True
    srv.requests=[];srv.errors=[];srv.lock=threading.Lock();srv.url=url;srv.model=a.model;srv.generation=a.generation
    thr=threading.Thread(target=srv.serve_forever,daemon=True);thr.start()
    try:
        # The very first Host boot binds the role to its persistent root. Editing
        # the role file after prepare() would leave the stock coding role in use.
        stock=d/"fixture-stock";shutil.copytree(a.stock,stock)
        (stock/"roles"/"coding.json").write_text(a.role_text)
        c=json.loads((stock/"host.json").read_text());c["models"][0].update(model=a.model,context_window=8192);write_json(stock/"host.json",c)
        db=prepare(a.host,a.extension,stock,d,srv.server_port,"auto")
        cfgpath=d/"config"/"extensions.json";cfg=json.loads(cfgpath.read_text());settings=cfg["extensions"]["superagent"]["backend"]["settings"];sid=settings["router_session"]
        if a.encoder:
            settings["semantic_recall"]={"command":str(a.encoder),"args":[],"model_id":a.encoder_id,"scopes":["owner"]}
            write_json(cfgpath,cfg)
        with native(a.host,d) as h:
            wait_for(lambda:call(db,"status",{}).get("host_ready"))
            actual=h.call("session.get",target={"session_id":sid})["config"]["role"]
            if actual!=json.loads(a.role_text):raise RuntimeError("effective native Router role mismatch")
        with sqlite3.connect(db) as cx:
            cx.executemany("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state) VALUES(?,'main','user','user',?,?,'main_chat',?,'handled')",[(r[0],r[3],r[1],r[2]) for r in suite["records"]])
        with native(a.host,d):
            wait_for(lambda:call(db,"status",{}).get("host_ready"));event=uid()
            if a.encoder:
                def indexed():
                    s=call(db,"status",{}).get("semantic_recall") or {}
                    if s.get("error"):raise RuntimeError(str(s))
                    return s.get("state")=="scan_complete" and s.get("indexed")==sum(row[1]=="owner" for row in suite["records"])
                wait_for(indexed,timeout=90)
            call(db,"chat_send",{"operation_id":uid(),"message_id":event,"text":case["question"]})
            start=time.monotonic();visible=None
            while time.monotonic()-start<a.deadline:
                rows=call(db,"chat_page",{"limit":20})["rows"]
                visible=next((r for r in rows if r.get("reply_to")==event and r.get("kind")=="answer"),None)
                if visible or len(srv.requests)>=8 or srv.errors:break
                time.sleep(.2)
            # Wait for a short final pass so accepted native calls enter trace, never
            # synthesize a missing UI response from the model's final text.
            time.sleep(.3)
        return {"id":case["id"],"ingress":event,"visible":visible,"elapsed_s":round(time.monotonic()-start,2),"requests":srv.requests,
            "effective_role_verified":True,"host_execution":native_log_summary(d/"data"),"inference_errors":srv.errors,"deadline_s":a.deadline,"limit_requests":8}
    finally:srv.shutdown();srv.server_close();thr.join(2)
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("host","extension","stock","output"):p.add_argument("--"+name,type=lambda x:Path(x).resolve(),required=True)
    for name in ("weights","server"):p.add_argument("--"+name,type=lambda x:Path(x).resolve())
    p.add_argument("--endpoint",help="explicit operator-provided loopback OpenAI-compatible server; no credentials or remote discovery")
    p.add_argument("--max-output-tokens",type=int,default=120,help="explicit per-model-request budget; use the same number for both arms")
    p.add_argument("--encoder",type=lambda x:Path(x).resolve());p.add_argument("--encoder-id",default="intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx/model_qint8_avx512_vnni.onnx")
    p.add_argument("--weight-sha");p.add_argument("--threads",type=int,choices=range(1,9),default=2)
    p.add_argument("--model");p.add_argument("--deadline",type=int,default=45);p.add_argument("--cases",type=int,choices=range(1,5),default=4)
    p.add_argument("--role",type=Path,default=HERE.parent.parent/"example"/"roles"/"sa-router.json",help="fixed input role file; snapshotted once per run")
    a=p.parse_args()
    if a.endpoint:
        if a.weights or a.server or a.weight_sha or not a.model:p.error("--endpoint requires an explicit --model and no local weights/server flags")
    elif not (a.weights and a.server):p.error("supply both --weights and --server")
    if not 1<=a.max_output_tokens<=4096 or not 1<=a.deadline<=600:p.error("output cap must be 1..4096; per-case deadline 1..600 seconds")
    a.model=a.model or MODEL;a.generation={**GEN,"max_tokens":a.max_output_tokens};a.role_text=a.role.read_text();suite=json.loads((HERE/"cpu_smoke.json").read_text());rows=[]
    with tempfile.TemporaryDirectory(prefix="sa-native-real-qa-") as tmp,engine(a,Path(tmp)) as (url,info):
        for n,case in enumerate(suite["cases"][:a.cases]):
            base=Path(tmp)/f"case-{n}";base.mkdir()
            try:row=run_case(a,base,url,suite,case)
            except Exception as e:row={"id":case["id"],"error":f"{type(e).__name__}: {str(e)[:150]}"}
            rows.append(row);write(a.output,{"model":info,"encoder":a.encoder_id if a.encoder else None,"role_sha256":hashlib.sha256(a.role_text.encode()).hexdigest(),"generation":a.generation,"frozen":a.cases,"rows":rows})
            print(jdump({"case":n,"requests":len(row.get("requests",[])),"published":bool(row.get("visible")),"error":row.get("error")}),flush=True)
