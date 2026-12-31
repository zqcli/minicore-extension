"""Reproduce the frozen, unauthenticated first-row import sanity checks. Does not solve or grade tasks.

Use the pinned ARE environment (including pyarrow). Only the official scenario importer
sees the world description. Reference actions, grader answers and gold deliverables are
never forwarded to a model, plugin prompt or tool. No billable calls or remote actions.
"""
import argparse
import concurrent.futures
import json
from pathlib import Path
import tempfile
import urllib.request
import pyarrow.parquet as pq
from are.simulation.benchmark.scenario_loader import load_scenario

def sample(entry):
    repo,rev,path,n=entry
    assert n==0
    url=f"https://huggingface.co/datasets/{repo}/resolve/{rev}/{path}"
    with tempfile.TemporaryFile() as f,urllib.request.urlopen(url,timeout=120) as response:
        while data:=response.read(1024*1024):
            f.write(data)
            if f.tell()>240*1024*1024:raise RuntimeError("file exceeds predeclared input budget")
        file_bytes=f.tell();pf=pq.ParquetFile(f)
        names=pf.schema_arrow.names
        if repo=="openai/gdpval":
            cols=[k for k in ("task_id","sector","occupation","reference_files") if k in names]
            row=next(pf.iter_batches(batch_size=1,columns=cols)).to_pylist()[0]
            return dict(repo=repo,revision=rev,split_path=path,row=n,total_rows=pf.metadata.num_rows,file_bytes=file_bytes,
                        task_id=row.get("task_id"),occupation=row.get("occupation"),sector=row.get("sector"),
                        listed_references=len(row.get("reference_files") or []),graded=0,metadata_only=True)
        field="scenario" if repo=="facebook/omnilingual-gaia2" else "data"
        row=next(pf.iter_batches(batch_size=1,columns=["scenario_id",field])).to_pylist()[0]
        case_id=row["scenario_id"];scenario,completed=load_scenario(row[field],case_id,False)
        if scenario is None or completed is None:raise RuntimeError(f"official import failed for {case_id}")
        return dict(repo=repo,revision=rev,split_path=path,row=n,total_rows=pf.metadata.num_rows,file_bytes=file_bytes,
                    source_scenario_id=case_id,actual_imported_id=scenario.scenario_id,
                    official_runner_type=type(scenario).__name__,completed_events_requested=False,
                    official_validator_run=False,graded=0)
def main():
    mf=json.loads(Path(__file__).with_name("manifest.json").read_text())["public_catalog"]
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        futures=[pool.submit(sample,s) for s in mf["cases"]]
        cases=[]
        for spec,f in zip(mf["cases"],futures):
            try:cases.append(f.result())
            except Exception as exc:cases.append(dict(repo=spec[0],revision=spec[1],runner_error=f"{type(exc).__name__}: {exc}"))
    counts=dict(frozen=len(cases),imported=sum("official_runner_type" in s for s in cases),
                catalogued=sum(s.get("metadata_only",False) for s in cases),graded=0,
                runner_errors=sum("runner_error" in s for s in cases),judge_errors=0)
    print(json.dumps({"counts":counts,"cases":cases},indent=2));return bool(counts["runner_errors"])
if __name__=="__main__":raise SystemExit(main())
