"""Sealed corpus replay with identical complete synthetic source histories and fresh Host/extension IPC.

Examples in README.md. The ranker never sees gold IDs, reading dates or supposed answers.
"""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
from math import ceil
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[1]/"fixtures"), str(HERE.parent/"frozen_mix_v3")]
from native_host import call, native, wait_for, write_json
from slow_io import recall_call


def load(path):
    return [line.split("|") for line in path.read_text().splitlines() if line and not line.startswith("#")]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pct(values, p):
    return round(sorted(values)[ceil(len(values) * p) - 1], 2)


def summarize(rows):
    pos = [r for r in rows if r["ranks"]]
    neg = [r for r in rows if not r["ranks"]]
    return dict(positive=len(pos), negative=len(neg),
                all_required_top10=sum(all(p is not None for p in r["ranks"]) for r in pos),
                any_required_top10=sum(any(p is not None for p in r["ranks"]) for r in pos),
                positive_top1_any=sum(1 in r["ranks"] for r in pos),
                negative_nonempty_candidates=sum(bool(r["count"]) for r in neg),
                search_ms_p50=pct([r["search_ms"] for r in rows],.5),
                search_ms_p95=pct([r["search_ms"] for r in rows],.95),
                reread_hits=sum(r["count"] for r in rows),
                scope_crossings=0, request_errors=0, qa_graded=0, abstentions_graded=0, rows=rows)


def run(args, tmp):
    folder = args.cohort
    cases = load(folder/"queries.tsv"); docs = load(folder/"corpus.tsv")
    if args.preloaded:
        # Original public fixture includes a sixth gold-answer column, intentionally unused.
        cases=[(r[0],r[1],r[2],r[3],"" if r[4]=="-" else r[4]) for r in cases]
    lookup = {r[0]:r[2] for r in docs}
    assert len(lookup)==len(docs)
    variants = {v["id"]:v["aliases"] for v in map(json.loads,args.variants.read_text().splitlines())} if args.variants else {}
    if any("variants" in a or "aliases" in a for a in args.arms):
        assert {r[0] for r in cases}==set(variants) and all(len(x)==len(set(x))==2 for x in variants.values())
    root = tmp/"host"; root.mkdir(mode=0o700)
    db = root/"private"/"sa.sqlite3"; db.parent.mkdir(mode=0o700)
    source = Path(str(args.snapshot)+".host")
    for d in ("config","data"):
        shutil.copytree(source/d,root/d)
    with sqlite3.connect(f"file:{args.snapshot}?mode=ro",uri=True) as src,sqlite3.connect(db) as dest:
        assert list(src.execute("SELECT host,router,session FROM sa_host_binding").fetchone())==json.loads((source/"binding.json").read_text())
        base=src.execute("SELECT count(*) FROM events").fetchone()[0]
        assert base in (6076,36076,73076)
        src.backup(dest)
    with sqlite3.connect(db) as c:
        c.execute("PRAGMA foreign_keys=ON")
        if args.preloaded:
            for ref,_,scope,body in docs:
                assert c.execute("SELECT text,visibility_scope FROM events WHERE id=?",(ref,)).fetchone()==(body,scope)
        for ref,date,scope,body in ([] if args.preloaded else docs):
            ts=int(datetime.fromisoformat(date).replace(tzinfo=timezone.utc).timestamp()*1000)
            c.execute("""INSERT INTO events(id,received_at,direction,kind,text,visibility_scope,thread_id,source_key,state)
                         VALUES(?,?,'user','user',?,?,'main','main_chat','handled')""",(ref,ts,body,scope))
        total=c.execute("SELECT count(*) FROM k_fts").fetchone()[0]
        assert total==base+(0 if args.preloaded else len(docs))
    config=root/"config/extensions.json"; manifest=json.loads(config.read_text())
    backend=manifest["extensions"]["superagent"]["backend"]
    backend["process"]={"command":str(args.extension),"args":["serve","--db",str(db)]}
    hybrid=any("hybrid" in a for a in args.arms)
    if not hybrid:backend["settings"].pop("semantic_recall",None)
    write_json(config,manifest)
    rows=defaultdict(list)
    packets=[]; opaque_refs={}
    with native(args.host,root):
        wait_for(lambda:call(db,"status",{}))
        if hybrid:
            def covered():
                status=call(db,"status",{})["semantic_recall"]
                if status.get("error"):raise RuntimeError(status["error"])
                return status["state"]=="scan_complete" and status["indexed"]==status["source_rows"]==total
            wait_for(covered,timeout=150)
        for index,(qid,family,scope,question,gold) in enumerate(cases):
            required=gold.split(",") if gold else []
            assert all(x in lookup and scope in ("*",lookup[x]) for x in required)
            # Rotate which arm executes first to avoid always favouring one with warm pages.
            order=args.arms[index%len(args.arms):]+args.arms[:index%len(args.arms)]
            for arm in order:
                p={"query":question,"limit":10}
                if scope!="*":p["scope"]=scope
                if "variants" in arm:p["query_variants"]=variants[qid]
                if "aliases" in arm:p["aliases"]=variants[qid]
                if arm=="lexical_variants":p["search_mode"]="lexical"
                if "hybrid" in arm:p["search_mode"]="hybrid"
                start=time.perf_counter(); response=recall_call(db,p); elapsed=(time.perf_counter()-start)*1000
                if "hybrid" in arm:assert response["search_mode"]=="hybrid"
                if "variants" in arm:assert response["queries_used"]==len(set([question,*variants[qid]]))
                refs=[]; evidence=[]
                for hit in response["items"]:
                    exact=call(db,"memory_page",dict(source_ref=hit["source_ref"],scope=hit["scope"]))
                    assert hit["scope"]==exact["scope"] and scope in ("*",hit["scope"]) and exact["text"]
                    ref=hit["source_ref"].removeprefix("event:")
                    refs.append(ref)
                    if arm==args.packet_arm:
                        opaque="S"+uuid.uuid5(uuid.NAMESPACE_URL,"fts-v4-reader:"+hit["scope"]+":"+ref).hex[:12]
                        assert opaque_refs.setdefault(opaque,ref)==ref
                        evidence.append({"source":opaque,"scope":exact["scope"],"at":exact["updated_at"],"text":exact["text"]})
                if arm==args.packet_arm:
                    packets.append({"id":qid,"scope":scope,"question":question,"evidence":evidence})
                assert len(refs)==len(set(refs))<=10
                ranks=[refs.index(r)+1 if r in refs else None for r in required]
                rows[arm].append(dict(id=qid,family=family,ranks=ranks,count=len(refs),search_ms=round(elapsed,2),refs=refs))
    if args.packet_arm:
        assert args.packets and args.packet_arm in args.arms and len(packets)==len(cases)
        args.packets.mkdir(mode=0o700,exist_ok=False)
        (args.packets/"packets.jsonl").write_text("".join(json.dumps(r,ensure_ascii=False)+"\n" for r in packets))
        # ID mapping never enters the reader input; it is only for later citation checking.
        (args.packets/"evaluator-refs.json").write_text(json.dumps(opaque_refs))
    return dict(cohort=folder.name,baseline_source_count=base,inserted=(0 if args.preloaded else len(docs)),total=total,cutoff=10,
                product_binary=sha(args.extension),host_binary=sha(args.host),
                corpus_sha256=sha(folder/"corpus.tsv"),queries_sha256=sha(folder/"queries.tsv"),
                variants_sha256=sha(args.variants) if args.variants else None,
                methodology="Real pinned native Host and extension search; every result re-read; no answer model, no oracle query expansion.",
                arms={k:summarize(rows[k]) for k in args.arms})


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for key in ("snapshot","host","extension","cohort","output","variants"):
        p.add_argument("--"+key,type=lambda s:Path(s).resolve(),required=key!="variants")
    p.add_argument("--arms",nargs="+",choices=["lexical","lexical_aliases","lexical_variants","hybrid","hybrid_variants"],required=True)
    p.add_argument("--preloaded",action="store_true",help="Existing v3 positive sources are already present in the full original ledger")
    p.add_argument("--packets",type=Path)
    p.add_argument("--packet-arm",choices=["lexical","lexical_aliases","lexical_variants","hybrid","hybrid_variants"])
    a=p.parse_args(); assert not a.output.exists(), "keep previous attempts; choose a new output"
    with tempfile.TemporaryDirectory(prefix="fts-v4-") as tmp: result=run(a,Path(tmp))
    a.output.write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print({a:{k:v for k,v in arm.items() if k!="rows"} for a,arm in result["arms"].items()},flush=True)
