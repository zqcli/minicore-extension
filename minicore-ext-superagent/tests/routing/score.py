"""Score frozen independent semantic route benchmark. No live model calls."""
import argparse
import collections
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent
ROUTES=("direct","ledger","helper","worker","clarify","ignore","missing")
FIELDS=("route","task","dispatch","dispatch_target","mutation")
def read(p):return {r["case_id"]:r for r in map(json.loads,p.read_text().splitlines())}
def sig(r):return tuple(r[f] for f in FIELDS)
def align(expected,got):
    # Exact decision first, then same-route, then pair remaining decisions.
    # Independent topics are not ordered; their exact source message remains fixed.
    e=list(expected);g=list(got); pairs=[]
    for pred in (lambda a,b:sig(a)==sig(b), lambda a,b:a["route"]==b["route"]):
        for a in e[:]:
            b=next((b for b in g if pred(a,b)),None)
            if b is not None:pairs.append((a,b));e.remove(a);g.remove(b)
    while e or g:pairs.append((e.pop(0) if e else None,g.pop(0) if g else None))
    return pairs

def evaluate(gold,cases,answers):
    assert set(answers)==set(gold)
    matrix={r:collections.Counter() for r in ROUTES}
    cnt=collections.Counter(); failures=[]; tags=collections.defaultdict(collections.Counter)
    for k,case in gold.items():
        actual={x["id"]:x for x in answers[k]["messages"]}
        assert set(actual)=={x["id"] for x in case["messages"]}
        case_ok=True
        original={x["id"]:x for x in cases[k]["messages"]}
        for m in case["messages"]:
            got=actual[m["id"]]
            ex=m["expected"];pr=got["decisions"]
            routes_equal=collections.Counter(x["route"] for x in ex)==collections.Counter(x["route"] for x in pr)
            full_equal=collections.Counter(map(sig,ex))==collections.Counter(map(sig,pr))
            expected_reply=m["reply_count"];actual_reply=got["reply_count"]
            sufficient=(actual_reply>=expected_reply if expected_reply else actual_reply==0)
            cnt["messages"]+=1;cnt["expected_topics"]+=len(ex);cnt["predicted_topics"]+=len(pr)
            cnt["route_messages"]+=routes_equal;cnt["all_fields_messages"]+=full_equal
            cnt["reply_exact_messages"]+=actual_reply==expected_reply;cnt["reply_sufficient_messages"]+=sufficient
            cnt["source_misbound"]+=0 # message IDs verified above, not a semantic proof
            cnt["multiple_topic_messages"]+=len(ex)>1
            if len(ex)>1:cnt["multiple_topic_reply_sufficient"]+=sufficient
            cnt["clarify_expected"]+=sum(x["route"]=="clarify" for x in ex)
            cnt["clarify_predicted"]+=sum(x["route"]=="clarify" for x in pr)
            if len(ex)==len(pr):
                cnt["topic_count_correct_messages"]+=1
            for e,p in align(ex,pr):
                er=e["route"] if e else "missing"; rr=p["route"] if p else "missing"
                matrix[er][rr]+=1
                if e:
                    cnt["route_correct_topics"]+=er==rr
                    cnt["all_fields_correct_topics"]+=bool(p and sig(e)==sig(p))
                    cnt["task_correct_topics"]+=bool(p and e["task"]==p["task"])
                    cnt["dispatch_correct_topics"]+=bool(p and (e["dispatch"],e["dispatch_target"])==(p["dispatch"],p["dispatch_target"]))
                    cnt["mutation_correct_topics"]+=bool(p and e["mutation"]==p["mutation"])
                if rr=="worker" and er!="worker":cnt["false_worker_route"]+=1
                if er=="worker" and rr!="worker":cnt["missed_worker_route"]+=1
                if rr=="worker" and er=="helper":cnt["helper_to_worker"]+=1
                if rr=="helper" and er=="worker":cnt["worker_to_helper"]+=1
                if p and p["task"] in ("new","backlog") and (not e or e["task"] not in ("new","backlog")):cnt["false_task_creation"]+=1
                if p and p["mutation"] and (not e or not e["mutation"]):cnt["false_business_mutation"]+=1
                if original[m["id"]]["source"]!="user" and p and p["dispatch"]:cnt["nonuser_dispatch"]+=1
            for tag in case["scenario_tags"]:
                tags[tag]["messages"]+=1;tags[tag]["route_ok"]+=routes_equal;tags[tag]["full_ok"]+=full_equal
            if not (full_equal and sufficient):
                failures.append({"case_id":k,"id":m["id"],"background":cases[k]["background"],"input":original[m["id"]],"expected":ex,
                                 "actual":pr,"expected_replies":expected_reply,"actual_replies":actual_reply,"routes_equal":routes_equal,"full_equal":full_equal})
                case_ok=False
        cnt["cases"]+=1;cnt["fully_correct_cases"]+=case_ok
    for key in ("false_worker_route","missed_worker_route","helper_to_worker","worker_to_helper","false_task_creation","false_business_mutation","nonuser_dispatch"):
        cnt.setdefault(key,0)
    return {"counts":dict(cnt),"matrix":{r:{s:matrix[r][s] for s in ROUTES} for r in ROUTES},
            "by_tag":{x:dict(y) for x,y in tags.items()},"failures":failures}

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--output",type=Path,default=HERE/"score.result.json");a=p.parse_args()
    gold=read(HERE/"oracle.jsonl");cases=read(HERE/"cases.jsonl")
    out={key:evaluate(gold,cases,read(HERE/f"answers_{key}.jsonl")) for key in ("a","b","c","d") if (HERE/f"answers_{key}.jsonl").exists()}
    if (HERE/"heldout_oracle.jsonl").exists():
        hgold=read(HERE/"heldout_oracle.jsonl");hcases=read(HERE/"heldout_cases.jsonl")
        for key in ("a","final"):
            path=HERE/f"heldout_answers_{key}.jsonl"
            if path.exists():out["heldout_"+key]=evaluate(hgold,hcases,read(path))
    a.output.write_text(json.dumps(out,ensure_ascii=False,indent=2)+"\n")
    for k,v in out.items():print(k,json.dumps(v["counts"],ensure_ascii=False),json.dumps(v["matrix"],ensure_ascii=False))
