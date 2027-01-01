"""Repeat the existing frozen retrieval and native engineering cases on one exact binary.

All history snapshots are synthetic and read-only. The existing benchmark runners
copy them before starting real scoped Host IPC. No provider/key/network is needed;
the hybrid arm uses the existing complete local E5 index and actual configured
local encoder. This wrapper does not evaluate generated answers or alter the fixtures.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
PY = sys.executable
BENCH = ROOT / "tests/benchmark"
FIXTURE = ROOT / "tests/fixtures"
OLD = ROOT / "docs/validation/results"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for n in ("host", "stock", "extension", "output", "snapshot30", "snapshot180", "snapshot365"):
        p.add_argument("--" + n, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--expected-sha", required=True)
    p.add_argument("--phase", choices=("native", "lexical", "hybrid", "all"), default="all")
    p.add_argument("--skip-knowledge", action="store_true", help="Separate assigned native maintenance check")
    a = p.parse_args()
    assert digest(a.extension) == a.expected_sha, "refusing different extension build"
    a.output.mkdir(parents=True, exist_ok=False)
    common = ["--host", str(a.host), "--extension", str(a.extension)]
    summary = dict(extension_sha256=digest(a.extension), host_sha256=digest(a.host),
                   data="Synthetic frozen original cohorts, no answer model or oracle, actual native Host and extension.",
                   phase=a.phase, runs=[])
    summary_path = a.output / "summary.json"

    def save():
        summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")

    def run(name, cmd, output=None, base=None, timeout=200):
        start = time.perf_counter()
        log = a.output / (name + ".log")
        result = dict(case=name, command=cmd, log=log.name)
        with log.open("wb") as f:
            try:
                ret = subprocess.run([PY, "-B", *cmd], cwd=ROOT, stdout=f,
                                     stderr=subprocess.STDOUT, timeout=timeout)
                result["returncode"] = ret.returncode
            except subprocess.TimeoutExpired:
                result["returncode"] = None
                result["error"] = "runner deadline exceeded"
        result["elapsed_seconds"] = round(time.perf_counter()-start, 2)
        if output is not None and output.exists() and result["returncode"] == 0:
            data = json.loads(output.read_text())
            assert data["product_binary"] == a.expected_sha and data["cutoff"] == 10
            result["result_file"] = output.name
            result["sources"] = data["total"]
            result["arms"] = {k:{q:v for q,v in arm.items() if q!="rows"}
                              for k,arm in data["arms"].items()}
            if base and base.exists():
                old = json.loads(base.read_text())
                assert old["queries_sha256"] == data["queries_sha256"]
                assert old["corpus_sha256"] == data["corpus_sha256"]
                assert old["variants_sha256"] == data["variants_sha256"]
                assert old["total"] == data["total"]
                comparisons = {}
                for k,new in data["arms"].items():
                    if k not in old["arms"]:
                        continue
                    before = old["arms"][k]
                    b = {r["id"]: r for r in before["rows"]}
                    n = {r["id"]: r for r in new["rows"]}
                    assert b.keys() == n.keys()
                    hit = lambda r: bool(r["ranks"]) and all(v is not None for v in r["ranks"])
                    comparisons[k] = {"old_all_required_top10": before["all_required_top10"],
                                      "new_all_required_top10": new["all_required_top10"],
                                      "gained": [i for i in b if not hit(b[i]) and hit(n[i])],
                                      "lost": [i for i in b if hit(b[i]) and not hit(n[i])],
                                      "identical_ranked_refs": sum(b[i]["refs"] == n[i]["refs"] for i in b),
                                      "cases":len(b)}
                result["prior_same_fixture"] = str(base.relative_to(ROOT))
                result["comparisons"] = comparisons
        summary["runs"].append(result)
        save()
        print(name, result["returncode"], result["elapsed_seconds"],
              {k:(v["all_required_top10"],v["positive"]) for k,v in result.get("arms",{}).items()},
              flush=True)

    if a.phase in ("native","all"):
        native_common = common + ["--stock",str(a.stock)]
        for name,file,args in [
            ("ingress_restart","native_host.py",["--count","100"]),
            ("worker_helper_followup","host_executor_e2e.py",[]),
            ("peer_steer_matrix","host_executor_e2e.py",["--matrix"]),
            ("queued_stop","host_executor_e2e.py",["--queued-stop"]),
            ("lost_dispatch_receipt","host_executor_e2e.py",["--drop-reply"]),
            ("closed_target_dispatch","host_executor_e2e.py",["--closed-target"]),
            ("native_callback_fence","host_executor_e2e.py",["--callback-fence"]),
            ("dispatch_approval_denied","direct_dispatch_approval.py",["--decision","deny"]),
            ("dispatch_approval_allowed","direct_dispatch_approval.py",["--decision","allow_once"]),
            ("same_task_reuse","host_executor_e2e.py",["--reuse"]),
            ("native_approval_denied","host_executor_e2e.py",["--ask"]),
            ("unretained_claim_restart","host_executor_e2e.py",["--missing-turn"]),
            *([] if a.skip_knowledge else [("knowledge_maintenance","knowledge_native.py",["--approval","both"])]),
            ("scoped_hybrid_guards","semantic_recall_e2e.py",[]),
        ]:
            run(name,[str(FIXTURE/file),*native_common,*args])
        run("router_burst",[str(BENCH/"router_burst.py"),*native_common,"--count","100","--timeout","160"])

    if a.phase in ("lexical","hybrid","all"):
        v4 = BENCH/"lexical_blind_v4"
        mix = BENCH/"frozen_mix_v3"
        cold = BENCH/"frozen_recall_cold"
        cases = [
            ("orig66-30",mix,a.snapshot30,"query_only_aliases.jsonl",True,None,"lex-v4-r3-e5-orig66-30.json"),
            ("orig66-180",mix,a.snapshot180,"query_only_aliases.jsonl",True,None,None),
            ("orig66-365",mix,a.snapshot365,"query_only_aliases.jsonl",True,"lex-v4-r3-orig66.json","lex-v4-r3-e5-orig66-365.json"),
            ("cold24-30",cold,a.snapshot30,"query_only_variants.jsonl",False,"lex-v4-r3-cold24.json","lex-v4-r3-e5-cold24-30.json"),
            ("fresh40-30",v4,a.snapshot30,"query_only_variants.jsonl",False,"lex-v4-r3-fresh40-30.json","lex-v4-r3-e5-fresh40-30.json"),
            ("fresh40-365",v4,a.snapshot365,"query_only_variants.jsonl",False,"lex-v4-r3-fresh40-365.json",None),
        ]
        for name,cohort,snapshot,variants,preloaded,base_lex,base_hybrid in cases:
            for mode in ("lexical","hybrid"):
                if a.phase not in (mode,"all"):
                    continue
                # Previous final report measured E5 on fresh40 only at 30 days.
                # Keep the same reference arm and avoid duplicated annual inference.
                if name=="fresh40-365" and mode=="hybrid":
                    continue
                arms=["lexical","lexical_variants"] if mode=="lexical" else ["hybrid_variants"]
                target=a.output/(name+"-"+mode+".json")
                cmd=[str(v4/"run.py"),*common,"--snapshot",str(snapshot),"--cohort",str(cohort),
                     "--variants",str(cohort/variants),"--arms",*arms,"--output",str(target)]
                if preloaded: cmd.append("--preloaded")
                prior=base_lex if mode=="lexical" else base_hybrid
                run(name+"-"+mode,cmd,target,OLD/prior if prior else None,timeout=400)
    summary["total"]=len(summary["runs"])
    summary["passed"]=sum(x["returncode"]==0 for x in summary["runs"])
    summary["qa_graded"]=0
    save()
    if summary["passed"] != summary["total"]:
        raise SystemExit(1)

if __name__=="__main__":
    main()
