"""Actual HTTP SSE interruption mid-text while a real native Host turn is running."""
import argparse,contextlib,http.server,json,socket,sys,tempfile,threading,time,urllib.request
from pathlib import Path
from host_regression import old,install,call,until,ProbeModel,setup_new,sid_new
@contextlib.contextmanager
def transport_break(upstream):
    class Proxy(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            buf=self.rfile.read(int(self.headers['Content-Length']))
            data=json.loads(buf)
            last=data['messages'][-1]
            if last.get('role')=='user' and 'BREAK_STREAM_FIXTURE' in last['content']:
                partial='stream-fragment-lilac-930'
                frame=('data: '+json.dumps({'choices':[{'index':0,'delta':{'content':partial},'finish_reason':None}]})+'\n\n').encode()
                self.send_response(200);self.send_header('Content-Type','text/event-stream')
                self.send_header('Content-Length',str(len(frame)+9999));self.end_headers()
                self.wfile.write(frame);self.wfile.flush();time.sleep(.12)
                self.connection.shutdown(socket.SHUT_RDWR);self.close_connection=True;return
            req=urllib.request.Request(upstream+'/chat/completions',data=buf,headers={'Content-Type':'application/json'},method='POST')
            with urllib.request.urlopen(req,timeout=20) as r:
                b=r.read();self.send_response(r.status);self.send_header('Content-Type',r.headers['Content-Type'])
                self.send_header('Content-Length',str(len(b)));self.end_headers();self.wfile.write(b)
        def log_message(self,*_):pass
    s=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy); t=threading.Thread(target=s.serve_forever,daemon=True);t.start()
    try:yield 'http://127.0.0.1:'+str(s.server_port)+'/v1'
    finally:s.shutdown();s.server_close();t.join()
def run(exe,d):
    m=ProbeModel()
    with m.serve() as upstream, transport_break(upstream) as endpoint:
        hid,ids=setup_new(d,endpoint,exe)
        with old.Host(exe,d) as h:
            sid=sid_new(h,hid,ids['sa-router'],d)
            assert call(h,m,sid,'superagent_task',{'action':'bind'})[0]['router_session']==sid
            mid=h.send(sid,'BREAK_STREAM_FIXTURE：核对最后的传感器输出是否完整。')
            tid=until(lambda:next((i['turn_id'] for i in h.history(sid) if i.get('message_id')==mid),None),'record user')
            until(lambda:any(i['kind']=='turn_finished' and i.get('turn_id')==tid for i in h.history(sid)),'failed turn')
            actual=[i for i in h.history(sid) if i.get('turn_id')==tid]
            assert any(x['kind']=='partial' and 'stream-fragment-lilac-930' in str(x) for x in actual),str(actual)[:1750]
            assert any(x['kind']=='turn_finished' and x.get('outcome')=='failed' for x in actual),actual
            got,_=call(h,m,sid,'superagent_recall',{'action':'get','turn_id':tid})
            rr=got['item'];assert rr['turn_outcome']=='failed' and rr['has_partial'] and 'stream-fragment-lilac-930' not in rr['assistant'],got
            return {'real_interrupted_sse':True,'real_host_public_record_kinds':[x['kind'] for x in actual],
                    'true_native_turn':tid,'plugin_says_failed':True,'plugin_flags_partial':True,'unfinished_text_not_a_confirmed_answer':True}
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--host',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='real-partial-') as tmp:res=run(a.host,Path(tmp));a.output.write_text(json.dumps(res,ensure_ascii=False,indent=2)+'\n');print(res)
