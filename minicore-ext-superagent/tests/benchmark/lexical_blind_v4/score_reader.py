"""Check frozen reader content verdicts AND citations against its actual visible source packets."""
import argparse
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent

def lines(path):
    rows=[json.loads(l) for l in path.read_text().splitlines() if l.strip()]
    assert len(rows)==len({r["id"] for r in rows})
    return {r["id"]:r for r in rows}

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    for k in ["packets","refs","predictions","verdicts"]:ap.add_argument("--"+k,type=Path,required=True)
    a=ap.parse_args(); p=lines(a.packets); ans=lines(a.predictions); judge=lines(a.verdicts)
    mapping=json.loads(a.refs.read_text()); rows=[]
    cases=[l.split("|") for l in (HERE/"queries.tsv").read_text().splitlines() if l and not l.startswith("#")]
    assert {r[0] for r in cases}==set(p)
    for qid,_,_,_,expected in cases:
        pred=ans.get(qid) or {}; grade=judge.get(qid) or {}
        gold=set(expected.split(",")) if expected else set()
        seen={e["source"] for e in p[qid]["evidence"]}; cited=set(pred.get("refs",[]))
        invalid=bool(cited-seen); complete=gold<={mapping[s] for s in cited if s in seen}
        ok=grade.get("semantic_ok") is True and not invalid and complete and pred.get("abstain") is (not bool(gold))
        rows.append(dict(id=qid,positive=bool(gold),grounded_correct=ok,all_required_cited=complete,invalid_citation=invalid,
                         abstain=pred.get("abstain"),semantic_ok=grade.get("semantic_ok"),reader_error=not bool(pred),missing_grade=not bool(grade)))
    print(json.dumps(dict(model="gpt-6.2-astra",effort="ultra",location="external blind reader, not a MiniCore live model provider",
                          positives=40,negative=10,positive_grounded_correct=sum(r["grounded_correct"] for r in rows if r["positive"]),
                          safe_abstentions=sum(r["grounded_correct"] for r in rows if not r["positive"]),
                          invalid_citations=sum(r["invalid_citation"] for r in rows),reader_errors=sum(r["reader_error"] for r in rows),
                          missing_grade=sum(r["missing_grade"] for r in rows),rows=rows),ensure_ascii=False,indent=2))

if __name__=="__main__":main()
