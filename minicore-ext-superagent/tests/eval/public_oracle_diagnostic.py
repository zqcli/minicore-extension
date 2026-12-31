"""Three previously frozen public strict failures. NOT a product/official score.
Identical local reader, three records per arm, 1,000 chars/record, 120 output tokens.
The evaluator alone can choose the official has_answer turn(s) plus immediate neighbors;
the expected answer, has_answer flag, session labels and arm name are never model input.
"""
import json, sys, tempfile
from pathlib import Path
from real_reader import call, cli, corpus, engine, infer, jdump, native, prepare, seed, wait_for, write

def oracle_refs(haystack):
    centers=[(i,j) for i,h in enumerate(haystack) for j,t in enumerate(h) if t.get("has_answer") is True]
    refs=[]
    for offset in (0,-1,1):
        for i,j in centers:
            k=j+offset
            if 0<=k<len(haystack[i]):
                r=f"history-session-{i:04}:{k}"
                if r not in refs:refs.append(r)
    if len(refs)<3:raise ValueError("no three distinct neighboring records for this fixed comparator")
    return refs[:3]

def run(a,base,url,cases):
    out=[]
    for i,x in enumerate(cases):
        folder=base/str(i);folder.mkdir()
        try: db=prepare(a.host,a.extension,a.stock,folder)
        except Exception:
            # Synthetic fixture only. Do not print full config, tool arguments or source content.
            log=folder/"host.log"
            if log.exists():
                for line in log.read_text(errors="replace").splitlines()[-6:]:
                    try:
                        row=json.loads(line);print("setup:",row.get("event"),row.get("message"),file=sys.stderr)
                    except ValueError:print("setup:",line[:240],file=sys.stderr)
            raise
        with native(a.host,folder):wait_for(lambda:call(db,"status",{}))
        history,_=corpus(x);seed(db,history)
        with native(a.host,folder):
            wait_for(lambda:call(db,"status",{}))
            hits=call(db,"search",{"query":x["question"],"scope":"owner","limit":3})["items"]
            arms={"production_k3":[v["source_ref"] for v in hits], "evaluator_oracle_neighbors_k3":oracle_refs(x["haystack_sessions"])}
            case={}
            for label,refs in arms.items():
                if len(refs)!=3:raise ValueError("candidate-budget mismatch")
                docs=[call(db,"search",{"source_ref":r,"scope":"owner"}) for r in refs]
                evidence=[{"ref":v["source_ref"],"text":v["text"],"scope":v["scope"],"ts":v["updated_at"]} for v in docs]
                case[label]=infer(url,a.model,{"id":x["question_id"],"query":x["question"],"permitted_scope":"owner","evidence":evidence})
            out.append(case)
        print(jdump({"id":x["question_id"],"attempted":2}),flush=True)
    return out
if __name__=="__main__":
    a=cli()
    if not a.longmemeval or not a.cache or a.encoder or a.contract!="frozen":sys.exit("supply --longmemeval --cache, a baseline extension and the frozen reader")
    cases=json.loads(a.cache.read_text())
    if [x["question_id"] for x in cases]!=["e47becba","118b2229","51a45a95"]:sys.exit("wrong frozen public prefix")
    with tempfile.TemporaryDirectory(prefix="sa-oracle-diagnostic-") as tmp,engine(a,Path(tmp)) as (url,model):
        rows=run(a,Path(tmp),url,cases)
        write(a.output,{"protocol":"evaluator oracle, no production credit and no official judge; K3/K3; same fixed model and budget","model":model,"frozen":3,"comparisons":rows})
