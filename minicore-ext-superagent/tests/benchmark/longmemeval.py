"""Public retrieval smoke. Never feed evaluator-only labels/answers to the product.

Build a blank disposable DB from untouched pinned public S history (via normal SQLite event
schema and production indexing triggers), start the actual process extension with real Host,
and read only its public owner search IPC. No SDK/object mocking and no QA or judge calls.
"""
import argparse
import collections
import contextlib
import datetime as dt
import json
import re
import sqlite3
import sys
import tempfile
import urllib.request
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fixtures"))
from native_host import call, native, prepare, wait_for

H=Path(__file__).with_name("manifest.json")
STOP=set("a an and any are as at be been by can could did do does for from had has have how i in into is it me my of on or that the their them there these they this those to was were what when where which who why will with would you your asked during mentioned question".split())

def head_samples():
    m=json.loads(H.read_text())["longmemeval"]
    url=f"https://huggingface.co/datasets/{m['data_repo']}/resolve/{m['data_rev']}/{m['variant']}"
    with urllib.request.urlopen(urllib.request.Request(url,headers={"Range":"bytes=0-16777215"}),timeout=40) as r:
        # Never download the full 500-question file for a smoke.
        import codecs
        decoder=codecs.getincrementaldecoder("utf-8")()
        buffer="";started=False;n=0
        while n<=max(m["positions"]):
            b=r.read(65536)
            if not b:raise ValueError("incomplete public dataset prefix")
            buffer+=decoder.decode(b)
            if not started:
                buffer=buffer.lstrip().removeprefix("[");started=True
            while n<=max(m["positions"]):
                buffer=buffer.lstrip().removeprefix(",").lstrip()
                try: obj,end=json.JSONDecoder().raw_decode(buffer)
                except json.JSONDecodeError:break
                if n in m["positions"]:yield obj
                n+=1;buffer=buffer[end:]

def safe_session_id(n):
    # Official IDs can encode labels; the model/index must see unrelated opaque identifiers.
    return f"history-session-{n:04}"

def corpus(case):
    ids=case["haystack_session_ids"]; histories=case["haystack_sessions"]
    dates=case["haystack_dates"]
    assert len(ids)==len(histories)==len(dates)
    gold={safe_session_id(i) for i,x in enumerate(ids) if x in set(case["answer_session_ids"])}
    parts=[]
    for n,(history,date) in enumerate(zip(histories,dates)):
        sid=safe_session_id(n)
        t=dt.datetime.strptime(re.sub(r" \([A-Za-z]+\)", "", date), "%Y/%m/%d %H:%M")
        day=int(t.replace(tzinfo=dt.timezone.utc).timestamp()*1000)
        for j,turn in enumerate(history):
            assert turn["role"] in ("assistant","user")
            parts.append((sid,j,turn["role"],turn["content"],day+j))
    return parts,gold

def seed(db,rows):
    # Product was cleanly shut down; never touch a user's database.
    c=sqlite3.connect(db)
    with c:
        assert c.execute("SELECT count(*) FROM events").fetchone()[0]==0
        c.executemany("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
                       VALUES(?, 'main',?,?,?,'owner','main_chat',?,'handled')""",
          [(f"{sid}:{n}","user" if role=="user" else "reply","user" if role=="user" else "answer",txt,t) for sid,n,role,txt,t in rows])
    c.close()

def rank(db,question,mode):
    terms=[question] if mode=="raw" else sorted({t.casefold() for t in re.findall(r"[A-Za-z0-9][A-Za-z0-9'-]+",question) if t.casefold() not in STOP and len(t)>=3},key=lambda x:(-len(x),x))[:4]
    votes=collections.defaultdict(float)
    for term in terms:
        hits=call(db,"search",{"query":term,"scope":"owner","limit":100})["items"]
        seen=set()
        for h in hits:
            sid=h["source_ref"].removeprefix("event:").split(":")[0]
            if sid not in seen:
                seen.add(sid);votes[sid]+=1/(60+len(seen))
    return sorted(votes,key=lambda s:(-votes[s],s))

def metrics(ranked,gold):
    import math
    if not gold:return None
    def dcg(v):return sum(1/math.log2(i+2) for i,x in enumerate(v) if x)
    return {str(k):{"recall_all":int(gold<=set(ranked[:k])),"recall_any":int(bool(gold&set(ranked[:k]))),
        "ndcg_any":round(dcg([s in gold for s in ranked[:k]])/dcg([True]*min(k,len(gold))),6)} for k in (5,10)}

def run(args):
    cases=(json.loads(args.cache.read_text()) if args.cache else list(head_samples()))
    assert len(cases)==len(json.loads(H.read_text())["longmemeval"]["positions"])
    result=[]
    for case in cases:
        out={"id":case["question_id"],"type":case["question_type"],"runner_error":None,"graded":False,"qa":None}
        try:
            with tempfile.TemporaryDirectory(prefix="sa-public-s-") as tmp:
                base=Path(tmp)
                db=prepare(args.host,args.extension,args.stock,base)
                with native(args.host,base):wait_for(lambda:call(db,"status",{}))
                rows,gold=corpus(case);seed(db,rows)
                with native(args.host,base):
                    wait_for(lambda:call(db,"status",{}))
                    for protocol in ("raw","terms"):
                        ranked=rank(db,case["question"],protocol);out[protocol]=metrics(ranked,gold)
                    out.update(graded=bool(gold),n_sessions=len(case["haystack_sessions"]),turns=len(rows),abstention=not gold)
        except Exception as e:
            out["runner_error"]=str(e)
        result.append(out)
    summary={"suite":"LongMemEval-S; public non-oracle, offline history, actual extension/host, session retrieval only",
             "frozen":len(cases),"attempted":len(result),"graded_retrieval":sum(x["graded"] for x in result),
             "runner_errors":sum(x["runner_error"] is not None for x in result),"graded_qa":0,"judge_errors":0,"cases":result}
    print(json.dumps(summary,ensure_ascii=False,indent=2))
    return summary["runner_errors"]>0

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("host","stock","extension"):
        p.add_argument("--"+k,type=lambda x:Path(x).resolve(),required=True)
    p.add_argument("--cache",type=Path,help="optional exact public prefix downloaded by this script")
    sys.exit(run(p.parse_args()))
