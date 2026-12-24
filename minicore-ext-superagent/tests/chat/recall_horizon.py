"""Public chat recall regression with frozen historical questions/plans (not fresh LLM inference)."""
import argparse
import datetime as dt
import json
import statistics
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(ROOT))
sys.path.insert(0,str(ROOT/'tests/recall'))
sys.path.insert(0,str(ROOT/'tests/month'))
from fixtures import data
from corpus import generate
from semantic_questions import data as prior_questions
from store import Store
from chat_store import ChatStore
from chat_recall import ChatRecall

def uid(key):
    return uuid.uuid5(uuid.NAMESPACE_URL,"superagent:chat:fixture:"+key).hex

def run(days,root):
    if days==30:
        rows=generate()
        _,oracle=prior_questions()
    else:
        rows,_,oracle=data(days)
    plans=json.loads((ROOT/'tests/recall/blind_plans.json').read_text())
    followup_path=ROOT/f'tests/recall/fresh_followup_{days}.json'
    followups=json.loads(followup_path.read_text()) if followup_path.exists() else {}
    st=Store(root/'ledger.sqlite3'); chat=ChatStore(st); idx=ChatRecall(chat)
    start=time.monotonic(); stamp=dt.datetime(2026,1,1,tzinfo=dt.timezone.utc)
    # All content is the unchanged previous fixture. Only the simulated observation dates
    # are explicitly set; no claim that real months elapsed or a live model produced it.
    with st.tx():
        st.db.executemany("""INSERT INTO chat_messages(id,direction,text,kind,created_at,state,claim_session,claim_turn)
            VALUES(?,'user',?,'input',?,'handled','fixture-router',?)""",[
            (uid(r['key']),r['question'],int((stamp+dt.timedelta(days=r['day']-1,minutes=r['seq'])).timestamp()*1000),"seed-"+r['key']) for r in rows])
        st.db.executemany("""INSERT INTO chat_messages(id,direction,text,reply_to,kind,created_at,state,claim_session,claim_turn,call_id)
            VALUES(?,'reply',?,?,'answer',?,'handled','fixture-router',?,?)""",[
            (uid(r['key']+'-reply'),r['answer'],uid(r['key']),int((stamp+dt.timedelta(days=r['day']-1,minutes=r['seq'],seconds=1)).timestamp()*1000),"seed-"+r['key'],"reply-"+r['key']) for r in rows])
    inserted=time.monotonic()-start
    ctx={"session_id":"router","turn_id":"evaluation","call_id":"query"}
    cancelled=threading.Event(); queries=0
    start=time.monotonic(); build=idx.run(ctx,{"action":"rebuild"},cancelled); build_s=time.monotonic()-start
    samples=[]; full=partial=positive=0; misses=[]
    for q in oracle:
        if not q["keys"] or q.get("expected")=="UNKNOWN":
            continue # abstention is an inference metric, not a retrieval oracle
        positive+=1
        groups=[]
        def search(args):
            nonlocal queries
            start=time.monotonic()
            out=idx.run(ctx,{"action":"search","limit":10,**args},cancelled)
            samples.append((time.monotonic()-start)*1000)
            queries+=1
            return [hit['message_id'] for hit in out['items']]
        for args in plans[q['id']]:
            groups.append(search(args))
        # Same evidence budget as earlier: interleave planned queries, retaining max 10.
        original=list(dict.fromkeys(group[i] for i in range(10) for group in groups if i<len(group)))[:10]
        revised=[search(args) for args in followups.get(q['id'],[])]
        evidence=original
        if revised:
            merged=original[:2]+[group[i] for i in range(10) for group in [*revised,original] if i<len(group)]
            evidence=list(dict.fromkeys(merged))[:10]
        found=set(evidence)
        required={uid(k) for k in q["keys"]}
        full+=required<=found;partial+=bool(required&found)
        if not required<=found:misses.append(q["id"])
    # Verify the indexed source really is the documented public ledger after reopen.
    st.close(); st=Store(root/'ledger.sqlite3'); chat=ChatStore(st); idx=ChatRecall(chat)
    last=rows[0];res=idx.run(ctx,{"action":"get","message_id":uid(last['key'])},cancelled)
    assert res['item']['message_id']==uid(last['key']) and res['item']['source_refs'][0]['text']==last['question']
    # Add a real new submission/reply after reopen and ensure incremental search sees it.
    mid=uuid.uuid4().hex;turn={"session_id":"router","turn_id":"after-reopen","call_id":"after-reopen"}
    chat.submit(mid,"本轮增量验收唯一标记 BLUE-Ω-7812")
    chat.claim(turn);chat.reply(turn,mid,"实际记录完成");chat.finish(turn,mid)
    incremental=idx.run(ctx,{"action":"search","query":"BLUE-Ω-7812","require":["BLUE-Ω-7812"]},cancelled)
    assert incremental['items'][0]['message_id']==mid
    with st.lock:
        assert st.db.execute("PRAGMA quick_check").fetchone()[0]=='ok'
        size=st.db.execute("PRAGMA page_count").fetchone()[0]*st.db.execute("PRAGMA page_size").fetchone()[0]
    st.close()
    return {"days":days,"input_pairs":len(rows),"public_messages":2*len(rows),"index_build_s":round(build_s,3),
            "seed_time_s":round(inserted,3),"episodes":build['coverage']['episodes'],"positive":positive,"full_source_recall":full,
            "any_source_recall":partial,"misses":misses,"queries":queries,"query_p50_ms":round(statistics.median(samples),3),
            "query_p95_ms":round(sorted(samples)[int(.95*len(samples))-1],3),"db_bytes":size,"reopen_and_incremental":True,
            "model":"frozen previously independent query plans + archived adaptive rewrites, max 10 merged evidence, no new LLM inference"}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--days",type=int,choices=(30,90,180),nargs="+",default=[30,90,180]);p.add_argument("--output",type=Path);a=p.parse_args()
    results=[]
    for days in a.days:
        with tempfile.TemporaryDirectory(prefix="chat-recall-horizon-") as t:
            r=run(days,Path(t));results.append(r);print(json.dumps(r,ensure_ascii=False),flush=True)
    if a.output:a.output.write_text(json.dumps(results,ensure_ascii=False,indent=2)+"\n")
