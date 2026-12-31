"""OpenAI-compatible local fixture; only the neural provider is substituted."""
import contextlib
import http.server
import json
import threading
from native_host import uid

class Provider(http.server.ThreadingHTTPServer):
    daemon_threads=True
    def __init__(self):
        super().__init__(("127.0.0.1",0),Handler)
        self.started=threading.Event(); self.release=threading.Event()
        self.requests=0;self.calls=[];self.inputs=[];self.errors=[]
        self.lock=threading.Lock()
class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def do_POST(self):
        p=self.server
        data=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        try:
            with p.lock:
                n=p.requests;p.requests+=1
            if n==0:
                p.started.set()
                if not p.release.wait(40): raise TimeoutError("scripted provider gate timed out")
            msgs=data["messages"];last=msgs[-1];tool=None
            if last["role"]!="tool":
                tool=("superagent_inbox",{"action":"claim","limit":1})
            else:
                # Read actual tool result, never manufacture an event ID.
                raw=last["content"];raw=raw if isinstance(raw,str) else json.dumps(raw)
                decoder=json.JSONDecoder();parsed=None
                for i,c in enumerate(raw):
                    if c!="{":continue
                    try:o,_=decoder.raw_decode(raw[i:])
                    except ValueError:continue
                    if isinstance(o,dict) and "data" in o and isinstance(o["data"],dict):
                        parsed=o["data"];break
                if parsed is not None and parsed.get("items"):
                    item=parsed["items"][0];p.inputs.append(item["event_id"])
                    tool=("superagent_reply",{"event_id":item["event_id"],"kind":"answer",
                            "text":"Fixture handled: "+item["text"],"finish_input":True})
            chunks=[]
            if tool:
                p.calls.append(tool[0])
                chunks=[({"tool_calls":[{"index":0,"id":"c"+uid(),"type":"function",
                     "function":{"name":tool[0],"arguments":json.dumps(tool[1])}}]},None),({},"tool_calls")]
            else:chunks=[({"content":"Scripted native turn finished."},None),({},"stop")]
            body="".join("data: "+json.dumps({"choices":[{"index":0,"delta":d,"finish_reason":r}]})+"\n\n" for d,r in chunks)+"data: [DONE]\n\n"
            response=body.encode();self.send_response(200)
            self.send_header("Content-Type","text/event-stream");self.send_header("Content-Length",str(len(response)))
            self.end_headers();self.wfile.write(response)
        except Exception as e:
            p.errors.append(str(e));self.send_error(500)
@contextlib.contextmanager
def serve_provider():
    p=Provider();t=threading.Thread(target=p.serve_forever,daemon=True);t.start()
    try:yield p
    finally:p.release.set();p.shutdown();p.server_close();t.join()
