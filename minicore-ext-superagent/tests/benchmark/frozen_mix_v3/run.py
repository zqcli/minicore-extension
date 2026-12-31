"""Long-horizon retrieval with *actual* authenticated extension IPC and separate labels.
The corpus is seeded offline through production DB triggers. This is a retrieval
test, not a simulated year of live model calls. Input, dates, budgets and IDs are
identical across binaries. No gold aliases, answer-containing memory, or oracle.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import shutil
import sys
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "fixtures"))
from native_host import call, native, prepare, wait_for
from resources import sample_resources
from slow_io import recall_call

DAY = 86400000
END = 1767225600000  # 2026-01-01T00:00:00Z, frozen synthetic benchmark clock
# A closed set of unrelated recurring affairs. No prompt or labels are read here.
NOISE = {
    "work": (
        "设备归还后，资料员复核借用登记；没有新的异常。",
        "培训室复核投影位置，来宾胸牌暂放在前台。",
        "测试记录仅用于内部点检，发布手续仍待责任人确认。",
        "运输组收到浅灰纸箱，打印标签按序贴在右上角。",
        "外出访客带证件到门厅签到，出库车暂不靠平台。",
        "今日环保稽核只记观察结果，下一趟巡查由白班安排。",
        "Shipping team recorded the accepted quantity; damaged boxes went to inspection.",
        "Duty roster updated for the afternoon walkthrough; the coordinator signs for the checklist.",
        "Facilities checked the backup key and moved the spare tote to the returns shelf.",
        "The production trial is still open. No change to the previous operating limits.",
        "Previous print samples were retained; the next colour comparison is scheduled.",
        "Purchasing has not confirmed the courier budget or paid the revised invoice.",
    ),
    "home": (
        "兴趣小班的材料包退到服务台；暂时不用家属来拿。",
        "收货柜里的空盒搬到阳台，今天没有新快递。",
        "来回路线避开施工的台阶，班次调整等群里通知。",
        "门口的物件按清单归好，灯具和书册没有一起装。",
        "志愿活动的纸质票夹进书里，等主办方确认时间。",
        "周末整理储藏间，原先留下的小工具暂不外借。",
        "Weekend rehearsal moved indoors. The programme contains the original running order.",
        "Family cooking notes: use the blue pan today; do not change the standing recipe.",
        "The spare bag and utensils were washed after the trip and stored separately.",
        "Library volunteer shift: the overdue notice was acknowledged, not a fine payment.",
        "The rowing club scheduled another briefing; no update to its equipment checklist.",
        "The market stall is open in the morning. A wristband is not a booking confirmation.",
    ),
}
TEAMS = ("榆舟","枫堤","石榴门","桑塔","潮渡","松井","溪桥","岗湾","Mica","Pipit","Willow","Birch")
SUFFIX = ("清单","登记","交接","备忘","复核","进度")


def filehash(p):
    h = hashlib.sha256()
    with open(p, "rb") as src:
        for block in iter(lambda: src.read(131072), b""):
            h.update(block)
    return h.hexdigest()


def load(filename):
    return [line.split("|") for line in (HERE / filename).read_text().splitlines()
            if line and not line.startswith("#")]


def sources(days):
    # Sources are interleaved by date and do not carry an answer/gold label.
    rows = []
    for key, pos, scope, text in load("corpus.tsv"):
        ts = END - days * DAY + int(pos) * days * DAY // 1000
        rows.append((ts, key, "user", "user", text, scope, None))
    for day in range(days):
        for n in range(100):
            base = day * 100 + n
            sc = "work" if base % 2 else "home"
            topic = TEAMS[(day*7 + n*5) % len(TEAMS)]
            msg = NOISE[sc][(day*5 + n//2*7) % len(NOISE[sc])]
            route = f"{topic} {SUFFIX[(day+n)%len(SUFFIX)]} / {base%83:02d}: "
            ref = f"feed{day:03}-{n:02}"
            tm = END-(days-day)*DAY+n*DAY//100
            rows.append((tm, ref, "user", "user", route+msg, sc, None))
            rows.append((tm+2, "reply-"+ref, "reply", "answer", f"{topic}：第{base:05}项记录已收妥。", sc, ref))
    return sorted(rows)


def percentile(xs, fraction):
    return round(sorted(xs)[max(0, math.ceil(len(xs)*fraction)-1)], 2)


def run(args, days):
    with tempfile.TemporaryDirectory(prefix="sa-mix-blind-") as tmp:
        root = Path(tmp)
        if args.snapshot:
            # A native ledger is bound to its own host, agent and session. Restoring the DB
            # into an arbitrary fresh Host must fail; re-open its genuine synthetic profile.
            source=Path(str(args.snapshot)+".host")
            if not (source/"binding.json").is_file():raise ValueError("original fixture identity required")
            db=root/"private"/"sa.sqlite3";db.parent.mkdir(mode=0o700)
            for name in ("config","data"):shutil.copytree(source/name,root/name)
        else:
            db = prepare(args.host, args.extension, args.stock, root)
            with native(args.host,root):
                wait_for(lambda:call(db,"status",{}))
        cfg=root/"config"/"extensions.json"; v=json.loads(cfg.read_text())
        backend=v["extensions"]["superagent"]["backend"]
        backend["process"]={"command":str(args.extension),"args":["serve","--db",str(db)]}
        st=backend["settings"]
        if args.encoder:
            # Only two explicitly granted synthetic source scopes; never a wildcard.
            st["semantic_recall"]={"model_id":args.model_id,"command":str(args.encoder),"args":[],
                                   "scopes":["work","home"]}
        else:st.pop("semantic_recall",None)
        cfg.write_text(json.dumps(v,ensure_ascii=False))
        corpus = sources(days)
        if args.snapshot:
            # Re-open the complete original synthetic ledger, never an oracle-selected subset.
            # Baseline and final may share unchanged same-model vectors. Keep cold/warm times separate.
            with sqlite3.connect(f"file:{args.snapshot}?mode=ro",uri=True) as src, sqlite3.connect(db) as dest:
                expected = sorted(corpus, key=lambda r:r[1])
                actual = list(src.execute("SELECT received_at,id,direction,kind,text,visibility_scope,reply_to FROM events ORDER BY id"))
                if actual!=expected:raise ValueError("snapshot corpus differs from the frozen inputs/scale")
                bound=src.execute("SELECT host,router,session FROM sa_host_binding").fetchone()
                if list(bound)!=json.loads((source/"binding.json").read_text()):raise ValueError("snapshot Host identity mismatch")
                src.backup(dest)
        with sqlite3.connect(db) as c:
            c.execute("PRAGMA foreign_keys=ON")
            if not args.snapshot:c.executemany("""INSERT INTO events(received_at,id,direction,kind,text,visibility_scope,reply_to,
                              thread_id,source_key,state) VALUES(?,?,?,?,?,?,?,'main','main_chat','handled')""", corpus)
            assert c.execute("SELECT COUNT(*) FROM k_fts WHERE kind='event'").fetchone()[0]==len(corpus)
        known = {row[0] for row in load("corpus.tsv")}
        labels = load("queries.tsv")
        variants={}
        variant_file=args.aliases_file or args.query_variants_file
        if variant_file:
            extra=[json.loads(v) for v in variant_file.read_text().splitlines() if v.strip()]
            assert len(extra)==len(labels) and {v['id'] for v in extra}=={r[0] for r in labels}
            variants={v['id']:v['aliases'] for v in extra}
            assert all(len(x)==2 and all(isinstance(a,str) and a.strip() and len(a.encode())<=512 for a in x) for x in variants.values())
        assert len(set(q[0] for q in labels)) == len(labels)
        measured=[]; packets=[]; refmap={}; verify_ms=[]; direct=0; direct_total=0
        coverage=None
        with native(args.host, root) as host,sample_resources(host.p.pid,db) as resources:
            wait_for(lambda:call(db,"status",{}))
            if args.encoder:
                started=time.perf_counter();last_count=-1;last_progress=started; last_log=started-120
                while True:
                    now=time.perf_counter()
                    state=call(db,"status",{}).get("semantic_recall")
                    if not isinstance(state,dict):raise RuntimeError("No semantic_recall status: refusing to measure a fallback as hybrid.")
                    if state.get("error"):raise RuntimeError(f"encoder index failed: {state}")
                    indexed=state.get("indexed"); total=state.get("source_rows")
                    # Product samples these counts at scan boundaries. A slow full scan must not
                    # be falsely timed out: count committed rows read-only, solely for progress.
                    with sqlite3.connect(f"file:{db}?mode=ro",uri=True) as probe:
                        actual=probe.execute("SELECT count(*) FROM k_vectors WHERE model=?",(args.model_id,)).fetchone()[0]
                    if actual!=last_count:last_count=actual;last_progress=now
                    if now-last_log>90:
                        print(f"hybrid index {days}d: persisted {actual}/{len(corpus)}; endpoint {indexed}/{total}",file=sys.stderr,flush=True);last_log=now
                    if state.get("state")=="scan_complete" and total==len(corpus) and indexed==actual==total:break
                    if now-started>args.index_timeout or now-last_progress>240:raise TimeoutError(str(state))
                    time.sleep(1)
                coverage={"state":state["state"],"indexed":indexed,"total":total,("reopen_verify_seconds" if args.snapshot else "cold_index_seconds"):round(time.perf_counter()-started,2)}
            for key,family,scope,query,expected,_ in labels:
                # No gold ref, date filter, terms extracted from documents, or aliases reach the service.
                params={"query":query, "limit":args.limit}
                if variants:params["query_variants" if args.query_variants_file else "aliases"]=variants[key]
                if args.encoder:params["search_mode"]="hybrid"
                if scope!="*": params["scope"]=scope
                start=time.perf_counter()
                try:
                    response=recall_call(db,params);err=None
                except (OSError,TimeoutError,EOFError,ValueError) as failure:
                    response=None;err=f"{type(failure).__name__}: {str(failure)[:200]}"
                if response is not None:
                    if args.query_variants_file:assert response.get("queries_used")==len(set([query,*variants[key]])), "variant inputs not executed"
                    if args.encoder:assert response["search_mode"]=="hybrid"
                vals=response["items"] if response is not None else []
                ms=round((time.perf_counter()-start)*1000,2)
                assert len(vals)<=args.limit
                refs=[v["source_ref"].removeprefix("event:") for v in vals]
                assert len(refs)==len(set(refs))
                for v in vals:
                    assert scope=="*" or v["scope"]==scope, f"scope breach for {key}"
                required=expected.split(",") if expected!="-" else []
                assert set(required)<=known
                ranks=[refs.index(ref)+1 if ref in refs else None for ref in required]
                measured.append({"id":key,"family":family,"positive":bool(required),"required":len(required),
                                 "ranks":ranks,"candidate_count":len(vals),"ms":ms,"request_error":err})
                if args.packet_dir:
                    proof=[]
                    for v in vals:
                        before=time.perf_counter()
                        exact=call(db,"search",{"source_ref":v["source_ref"],"scope":v["scope"]})
                        verify_ms.append((time.perf_counter()-before)*1000)
                        assert exact["source_ref"]==v["source_ref"] and exact["scope"]==v["scope"]
                        assert scope=="*" or exact["scope"]==scope
                        # Stable opaque handles prevent an evaluator model guessing from q/r ordinals.
                        # Original refs are retained in a SEPARATE file, never passed to the reader.
                        alias="S"+uuid.uuid5(uuid.NAMESPACE_URL,"sa-v3-reader:"+v["source_ref"]).hex[:12]
                        assert refmap.setdefault(alias,v["source_ref"])==v["source_ref"]
                        proof.append({"ref":alias,"scope":exact["scope"],"ts":exact["updated_at"],"text":exact["text"]})
                    packets.append({"id":key,"query":query,"permitted_scope":scope,"evidence":proof})
            for ref in sorted(known):
                v=call(db,"locate",{"ref":{"type":"message","id":ref}})
                direct+=v.get("id")==ref and v.get("thread_id")=="main";direct_total+=1
        if args.save_snapshot:
            if args.save_snapshot.exists():raise ValueError("Will not overwrite an existing snapshot")
            with sqlite3.connect(f"file:{db}?mode=ro",uri=True) as src, sqlite3.connect(args.save_snapshot) as dest:
                src.backup(dest);bound=src.execute("SELECT host,router,session FROM sa_host_binding").fetchone()
            identity=Path(str(args.save_snapshot)+".host");identity.mkdir(mode=0o700)
            for name in ("config","data"):shutil.copytree(root/name,identity/name)
            (identity/"binding.json").write_text(json.dumps(bound))
        if args.packet_dir:
            args.packet_dir.mkdir(exist_ok=True,parents=True)
            (args.packet_dir/f"{days}.jsonl").write_text("".join(json.dumps(p,ensure_ascii=False)+"\n" for p in packets))
            (args.packet_dir/f"{days}.refs.json").write_text(json.dumps(refmap))
        pos=[r for r in measured if r["positive"]]; neg=[r for r in measured if not r["positive"]]
        anyk=lambda r,k:any(rank is not None and rank<=k for rank in r["ranks"])
        allk=lambda r,k:all(rank is not None and rank<=k for rank in r["ranks"])
        return {"days":days,"dated_events":len(corpus),"resources":resources,"coverage":coverage,"mode":"hybrid" if args.encoder else "lexical","positive":len(pos),"negative":len(neg),
                "direct_reference_correct":direct,"direct_reference_total":direct_total,
                "requested_top_k":args.limit,"query_only_variants_per_question":2 if variants else 0,
                "native_variant_field":"query_variants" if args.query_variants_file else ("aliases" if args.aliases_file else None),
                "requested_top_k_all":sum(allk(r,args.limit) for r in pos),
                "positive_top1_any":sum(anyk(r,1) for r in pos),"positive_top10_any":sum(anyk(r,10) for r in pos),
                "positive_top10_all":sum(allk(r,10) for r in pos),
                "all_required_for_multisource_top10":sum(allk(r,10) for r in pos if r["required"]>1),
                "multisource_total":sum(r["required"]>1 for r in pos),
                "negative_nonempty_candidates":sum(r["candidate_count"]>0 for r in neg),
                "scope_crossings":0,"request_errors":sum(bool(r["request_error"]) for r in measured),"first_request_ms":measured[0]["ms"],"explicit_hybrid_read_deadline_s":45 if args.encoder else None,"verified_gets":len(verify_ms),"get_ms_p95":percentile(verify_ms,.95) if verify_ms else None,"qa_scored":0,"abstention_scored":0,
                "search_ms":{"p50":percentile([r["ms"] for r in measured],.5),"p95":percentile([r["ms"] for r in measured],.95)},
                "rows":measured}


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("host","stock","extension"):
        p.add_argument("--"+name,required=True,type=lambda x:Path(x).resolve())
    p.add_argument("--days",type=int,nargs="+",choices=(30,180,365),default=[30,180,365])
    p.add_argument("--packet-dir",type=Path)
    p.add_argument("--save-snapshot",type=Path,help="Persist complete isolated test DB via SQLite backup AFTER the timed measurements")
    p.add_argument("--snapshot",type=Path,help="Optional complete unmodified synthetic SQLite snapshot; verifies every event, no gold source preselection")
    g=p.add_mutually_exclusive_group()
    g.add_argument("--aliases-file",type=Path,help="Frozen real query-only variants through existing lexical aliases field")
    g.add_argument("--query-variants-file",type=Path,help="Same frozen real 2 variants; actual hybrid query_variants, must not choose the best retrieved arm by gold")
    p.add_argument("--limit",type=int,choices=(10,40),default=10,help="40 only for post-hoc pool diagnosis; never use its score as Top10 qualification")
    p.add_argument("--encoder",type=lambda x:Path(x).resolve(),help="Operator-owned absolute local 384-dimensional encoder wrapper; explicitly enables hybrid.")
    p.add_argument("--model-id",default="intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx/model_qint8_avx512_vnni.onnx")
    p.add_argument("--index-timeout",type=int,default=2400)
    args=p.parse_args()
    print(json.dumps({"fixture":"frozen_mix_v3","manifest_commit":"cb2a651",
       "input_hashes":{f:filehash(HERE/f) for f in ("corpus.tsv","queries.tsv")},
       "extension_sha256":filehash(args.extension),"host_sha256":filehash(args.host),
       "variants_sha256":filehash(args.aliases_file or args.query_variants_file) if (args.aliases_file or args.query_variants_file) else None,
       "reopened_unchanged_ledger":bool(args.snapshot),
       "protocol":"raw authenticated owner search; labels never included; actual scoped filtering, not worker ACL certification",
       "qa_judge":"not invoked","scope_violations_are_fatal":True,"runs":[run(args,d) for d in args.days]},
       indent=2,ensure_ascii=False))
