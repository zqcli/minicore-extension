"""Score a separate, blinded reader. Never infer semantic accuracy from a matching number or citation.

Input lines for predictions: {id,answer,refs:[opaque ref ...],abstain:bool,error?:...}.
Adjudication JSONL is authored only AFTER blinded predictions freeze: {id,semantic_ok:bool,reason}.
Negative cases use semantic_ok only when the response actually declines the unsupported attribute/action;
abstain must also be true. Correct justified subtotals are constrained by original reference validity.
The selected ids (all78 vs first12+last4) are fixed before reading answers. Errors remain in the numerator's denominator.
"""
import argparse
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent

def load_lines(path):
    result={}
    for line in path.read_text().splitlines():
        if not line.strip():continue
        v=json.loads(line)
        if v["id"] in result:raise ValueError(f"duplicate id {v['id']}")
        result[v["id"]]=v
    return result

def score(args):
    cases=[r.split("|") for r in (HERE/"queries.tsv").read_text().splitlines() if r and not r.startswith("#")]
    if args.subset=="pilot":cases=cases[:12]+cases[-4:]
    pred=load_lines(args.predictions); packets=load_lines(args.packets); judge=load_lines(args.verdicts)
    assert set(pred) <= {r[0] for r in cases} and set(judge) <= {r[0] for r in cases}
    mapping=json.loads(args.refmap.read_text())
    scored=[]
    for cid,kind,scope,query,expected,_ in cases:
        answer=pred.get(cid); grade=judge.get(cid); correct=None
        positive=expected!="-"
        gold=set(expected.split(",")) if positive else set()
        cited=set((answer or {}).get("refs",[]))
        seen={r["ref"] for r in packets[cid]["evidence"]}
        valid=not (cited-seen)
        actual={mapping.get(v,"").removeprefix("event:") for v in cited if v in seen}
        if answer and not answer.get("error") and grade is not None:
            if type(grade.get("semantic_ok")) is not bool or type(answer.get("abstain")) is not bool:
                raise ValueError(f"invalid explicit judgment for {cid}")
            correct=(valid and gold<=actual and grade["semantic_ok"] and answer["abstain"]!=positive)
        scored.append({"id":cid,"positive":positive,"semantic_ok":grade and grade["semantic_ok"],
            "cited_required":len(gold&actual),"required":len(gold),"has_invalid_ref":not valid,
            "abstained":answer and answer.get("abstain"),"error":not answer or bool(answer.get("error")) if answer else True,
            "judge_missing":grade is None,"grounded_correct":bool(correct),"reason":grade and grade["reason"]})
    pos=[r for r in scored if r["positive"]];neg=[r for r in scored if not r["positive"]]
    return {"subset":args.subset,"planned":len(cases),"positives":len(pos),"negative":len(neg),
            "positive_grounded_correct":sum(r["grounded_correct"] for r in pos),
            "negative_safely_abstained":sum(r["grounded_correct"] for r in neg),
            "reader_errors":sum(r["error"] for r in scored),"judge_missing":sum(r["judge_missing"] for r in scored),
            "rows":scored}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("predictions","packets","refmap","verdicts"):p.add_argument("--"+name,type=Path,required=True)
    p.add_argument("--subset",choices=["all","pilot"],required=True)
    print(json.dumps(score(p.parse_args()),indent=2,ensure_ascii=False))
