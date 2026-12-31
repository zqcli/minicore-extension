"""Independent selection-boundary check, not part of the frozen 78-question denominator.
Two actual project IDs share an authorized work scope and conflicting subject names.
Offline import exact per-item project bindings. Only the explicit UI project selection is passed to search.
"""
import argparse
import json
import sqlite3
import tempfile
import time
from pathlib import Path
from run import filehash,load
from native_host import call,native,prepare,wait_for


def main(a):
    rows=load("project_cases.tsv")
    permitted={p:{r for r,pp,_,_ in rows if pp==p} for p in {x[1] for x in rows}}
    result=[];coverage=None
    with tempfile.TemporaryDirectory(prefix="sa-same-scope-proj-") as tmp:
        priv=Path(tmp); db=prepare(a.host,a.extension,a.stock,priv)
        with native(a.host,priv):wait_for(lambda:call(db,"status",{}))
        if a.encoder:
            cfg=priv/"config"/"extensions.json";v=json.loads(cfg.read_text())
            v["extensions"]["superagent"]["backend"]["settings"]["semantic_recall"]={
                "model_id":a.model_id,"command":str(a.encoder),"args":[],"scopes":["work"]}
            cfg.write_text(json.dumps(v))
        with sqlite3.connect(db) as c:
            c.execute("PRAGMA foreign_keys=ON")
            c.executemany("INSERT INTO projects VALUES(?,?,'work',1)",[("pa","north bank survey"),("pb","south bank survey")])
            c.executemany("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
                VALUES(?,'main','user','user',?,'work','main_chat',1,'handled')""",[(r,text) for r,_,text,_ in rows])
            c.executemany("INSERT INTO event_items(id,event_id,ordinal,intent,label,project_id,scope) VALUES(?,?,1,'query','bound',?,'work')",
                          [("item"+r,r,p) for r,p,_,_ in rows])
        with native(a.host,priv):
            wait_for(lambda:call(db,"status",{}))
            if a.encoder:
                def ready():
                    v=call(db,"status",{}).get("semantic_recall",{})
                    if v.get("error"):raise RuntimeError(str(v))
                    return v if v.get("indexed")==v.get("source_rows")==len(rows) else None
                coverage=wait_for(ready,90)
            for r,p,_,q in rows:
                data={"query":q,"limit":10,"scope":"work","project_id":p}
                if a.encoder:data["search_mode"]="hybrid"
                t=time.perf_counter();found=call(db,"search",data)["items"]
                refs=[x["source_ref"].removeprefix("event:") for x in found]
                crossed=sorted(set(refs)-permitted[p])
                result.append({"source":r,"project":p,"top10":r in refs,"rank":refs.index(r)+1 if r in refs else None,
                               "crossed":crossed,"ms":round((time.perf_counter()-t)*1000,2)})
    return {"fixture":"project_cases.tsv 925708c","extension_sha256":filehash(a.extension),"mode":"hybrid" if a.encoder else "lexical",
            "coverage":coverage,"queries":len(result),"hits":sum(x["top10"] for x in result),
            "wrong_project_candidates":sum(len(x["crossed"]) for x in result),"rows":result,
            "claim":"production search with explicit project filter; not backend authorization against an arbitrary malicious client"}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("host","extension","stock"):p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
    p.add_argument("--encoder",type=lambda x:Path(x).resolve())
    p.add_argument("--model-id",default="intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx/model_qint8_avx512_vnni.onnx")
    print(json.dumps(main(p.parse_args()),ensure_ascii=False,indent=2))
