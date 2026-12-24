"""Rerun original behavior/scale assertions; rpc_load enforces the exact current seven-tool manifest."""
from pathlib import Path
import argparse, json, sys, time, tempfile
HERE=Path(__file__).resolve().parent
sys.path[:0]=[str(HERE.parent/'acceptance'),str(HERE.parent/'month')]
import rpc_load
def main(output=HERE):
 output.mkdir(parents=True,exist_ok=True)
 import edges, reload, ledger_month
 failed=False
 for name,fn in [('rpc10k',lambda p:rpc_load.run(p,10000)),('edges',edges.run),('reload',reload.run),('month_ledger',ledger_month.run)]:
  with tempfile.TemporaryDirectory(prefix='sa-recall-regr-') as d:
   st=time.perf_counter()
   try:out=fn(Path(d)/'sa.db');result={'status':'PASS','result':out}
   except Exception as e:
    import traceback
    failed=True
    result={'status':'FAIL','error':str(e),'trace':traceback.format_exc()}
   result['seconds']=round(time.perf_counter()-st,3)
   (output/(name+'.regression.json')).write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(name,result['status'],result['seconds'],flush=True)
 return int(failed)
if __name__=='__main__':
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,default=HERE);args=p.parse_args();raise SystemExit(main(args.output))
