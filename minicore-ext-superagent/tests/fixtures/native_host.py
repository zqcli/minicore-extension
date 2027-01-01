"""Isolated pinned MiniCore Host + actual extension process; no real user config/account.

Run: python tests/fixtures/native_host.py --host /abs/minicore-host
     --extension /abs/minicore-ext-superagent --stock /abs/pinned-host/example-config
"""
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import queue
import shutil
import socket
import statistics
import struct
import subprocess
import tempfile
import threading
import time
import secrets

def uid():
    return "".join(secrets.choice("0123456789abcdefghjkmnpqrstvwxyz") for _ in range(20))

def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf8")

class Host:
    def __init__(self, host, directory):
        self.log = (directory / "host.log").open("a", encoding="utf8")
        self.p = subprocess.Popen([host, "--stdio", "--config-dir", str(directory/"config"),
                                   "--data-root", str(directory/"data")],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log,
                                  text=True, encoding="utf8", env={**os.environ, "MINICORE_MODEL_KEY":"fixture-not-a-key"})
        self.q = queue.Queue()
        def reader():
            try:
                for line in self.p.stdout:
                    self.q.put(json.loads(line))
            finally:
                self.q.put(None)
        self.reader = threading.Thread(target=reader, daemon=True)
        self.reader.start()
    def call(self, method, **params):
        ident = uid()
        frame = dict(jsonrpc="2.0", id=ident, method=method, params=params)
        self.p.stdin.write(json.dumps(frame)+"\n")
        self.p.stdin.flush()
        deadline = time.monotonic()+20
        while True:
            value = self.q.get(timeout=max(.01, deadline-time.monotonic()))
            if value is None:
                raise RuntimeError(f"Host terminated during {method}; see private fixture log")
            if value.get("id") == ident:
                if "error" in value:
                    raise RuntimeError(f"{method}: {value['error']}")
                return value["result"]
    def close(self):
        try:
            if self.p.poll() is None:
                try:
                    self.call("host.shutdown", operation_id=uid(), strategy="force")
                except RuntimeError as err:
                    # Stock Host can finish a forced stdio shutdown before writing its final reply.
                    if str(err) != "Host terminated during host.shutdown; see private fixture log" or self.p.wait(timeout=5) != 0:
                        raise
                self.p.wait(timeout=15)
        finally:
            if self.p.poll() is None:
                self.p.kill()
            self.p.wait(timeout=5)
            self.p.stdin.close(); self.p.stdout.close(); self.log.close()

@contextlib.contextmanager
def native(host, directory):
    manager = Host(host, directory)
    try:
        manager.call("initialize")
        yield manager
    finally:
        manager.close()

def readn(sock, size):
    chunks = bytearray()
    while len(chunks) < size:
        data = sock.recv(size-len(chunks))
        if not data:
            raise EOFError("closed IPC frame")
        chunks.extend(data)
    return bytes(chunks)

def call(db, method, params, override_token=None):
    d = json.loads(Path(str(db)+".chat.json").read_text(encoding="utf8"))
    assert d["version"] == 2 and d["host"] == "127.0.0.1"
    frame = json.dumps(dict(method=method, params=params, token=override_token or d["token"])).encode()
    with socket.create_connection((d["host"],d["port"]), timeout=4) as s:
        s.sendall(struct.pack(">I",len(frame))+frame)
        n = struct.unpack(">I",readn(s,4))[0]
        if not 0 < n <= 2*1024*1024:
            raise RuntimeError("invalid IPC frame length")
        result = json.loads(readn(s,n))
    if result.get("ok") is not True:
        raise ValueError(result.get("error"))
    return result["data"]

def wait_for(probe, timeout=15):
    end = time.monotonic() + timeout
    while True:
        try:
            result = probe()
            if result: return result
        except (OSError,ValueError):
            pass
        if time.monotonic() >= end: raise TimeoutError("fixture condition not reached")
        time.sleep(.04)

def prepare(host, extension, stock, base, provider_port=None, approval="ask"):
    cfg = base/"config"
    shutil.copytree(stock, cfg)
    host_config = json.loads((cfg/"host.json").read_text())
    # No paid/external provider. A closed localhost port or explicit local scripted server.
    host_config["providers"]["provider"]["baseurl"] = f"http://127.0.0.1:{provider_port or 1}/v1"
    host_config["model_retries"] = 0
    write_json(cfg/"host.json",host_config)
    with native(host,base) as h:
        router = h.call("agent.list")["items"][0]
    aid,sid = router["id"],router["sessions"][0]["id"]
    db = base/"private"/"sa.sqlite3"
    db.parent.mkdir(mode=0o700)
    ext = {"kind":"process","process":{"command":str(extension),"args":["serve","--db",str(db)]},
           "settings":{"router_agent":aid,"router_session":sid,"worker_agents":[],"helper_agents":[],
                       "notes_write_mode":"suggest","knowledge_maintenance":{"mode":"off"}},
           "grants":{"tools":True,"hooks_before_toolcall":True,"automation":{"agents":[aid],
                    "allow_message_events":True,"allow_delegate":True,"allow_root_delegate":True}}}
    tools=[{"name":name} for name in ("agent","superagent_inbox","superagent_reply","superagent_recall")]
    host_config["tools"]=tools
    write_json(cfg/"host.json",host_config)
    profile_path=next((cfg/"agents").glob("*.json"))
    profile=json.loads(profile_path.read_text())
    profile["session_defaults"].update(tools=tools,web_search="off",execution={"approval":approval})
    write_json(profile_path,profile)
    ext["required"]={"tools":["superagent_inbox","superagent_reply"]}
    write_json(cfg/"extensions.json",{"extensions":{"superagent":{"enabled":True,"backend":ext}}})
    # The existing persistent root retains its bound settings across restarts. Ask
    # the native operator API to publish the restricted profile, then read it back.
    with native(host,base) as h:
        target={"session_id":sid}
        current=h.call("session.get",target=target)
        patch={"web_search":"off","tools":tools,"execution":{"approval":approval}}
        h.call("session.update",operation_id=uid(),target=target,
               binding={"mode":"revision","binding_revision":current["binding_revision"]},
               expected_config_revision=current["config_revision"],changes={"config":patch})
        def matches():
            config=h.call("session.get",target=target)["config"]
            return config.get("web_search")=="off" and config["execution"]["approval"]==approval and config["tools"]==tools
        wait_for(matches)
    return db

def stress(db, count):
    payloads = [{"operation_id":uid(),"message_id":uid(),"text":f"交叉问题 {i}: {'项目' if i%2 else '生活'}"} for i in range(count)]
    def send(p):
        start=time.perf_counter()
        value=call(db,"chat_send",p)
        assert value["event_id"] == p["message_id"]
        return (time.perf_counter()-start)*1000
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as workers:
        durations=list(workers.map(send,payloads))
    # Lost-response replay and conflicting reuse must be handled by the real service.
    original=call(db,"message_status",{"message_id":payloads[0]["message_id"]})
    again=call(db,"chat_send",payloads[0])
    assert original["seq"]==again["seq"]
    try:
        call(db,"chat_send",{**payloads[0],"text":"changed"})
    except ValueError:
        pass
    else:
        raise AssertionError("conflicting operation replay accepted")
    return payloads,{"ingress_count":count,"parallelism":8,"ack_ms_p50":round(statistics.median(durations),2),
      "ack_ms_p95":round(sorted(durations)[(95*count+99)//100-1],2),"ack_ms_max":round(max(durations),2)}

def run(args, base):
    db=prepare(args.host,args.extension,args.stock,base)
    with native(args.host,base) as h:
        status=wait_for(lambda: call(db,"status",{}))
        print("actual host/extension handshake; status fields:",sorted(status),flush=True)
        try: call(db,"status",{},"bogus")
        except (ValueError,EOFError,ConnectionError): pass
        else: raise AssertionError("wrong IPC token accepted")
        payloads,stats=stress(db,args.count)
        old_descriptor=json.loads(Path(str(db)+".chat.json").read_text())
    with native(args.host,base):
        wait_for(lambda: call(db,"status",{}))
        for p in payloads:
            row=call(db,"message_status",{"message_id":p["message_id"]})
            assert row["event_id"]==p["message_id"]
        new_descriptor=json.loads(Path(str(db)+".chat.json").read_text())
        assert old_descriptor["token"]!=new_descriptor["token"]
        try: call(db,"chat_page",{},old_descriptor["token"])
        except (ValueError,EOFError,ConnectionError): pass
        else: raise AssertionError("prior generation token accepted")
    print(json.dumps({**stats,"reopened_events":len(payloads),"provider":"disabled localhost",
        "scope":"native Host/Extension,IPC,ingress,idempotency,restart; not model quality or UI"},ensure_ascii=False))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("host","stock","extension"):
        p.add_argument("--"+name,type=lambda x:Path(x).resolve(),required=True)
    p.add_argument("--count",type=int,default=100)
    p.add_argument("--keep",type=Path,help="new isolated directory; retain on success or failure")
    args=p.parse_args()
    if not 1<=args.count<=10000:p.error("count outside allowed range")
    if args.keep:
        args.keep=args.keep.resolve();args.keep.mkdir(mode=0o700)
        run(args,args.keep)
    else:
        with tempfile.TemporaryDirectory(prefix="minicore-sa-native-") as base:run(args,Path(base))
if __name__=="__main__":main()
