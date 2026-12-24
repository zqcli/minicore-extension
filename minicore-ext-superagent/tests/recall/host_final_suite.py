"""Repeat on a freshly built derived cache while preserving and never editing caller-supplied synthetic ledger/Host transcript.
Inputs are independent seeded data dirs from tests/month/real_host_month.py, e.g. --days 90 --turns 75.
Useful recompilation/regression instructions live in the report. Requires Linux for real PTY recovery scenario."""
import argparse, hashlib, json, shutil, subprocess, sys, tempfile,time
from pathlib import Path
HERE=Path(__file__).resolve().parent;TOP=HERE.parents[1]
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def run(exe,tui,sources,out,prior52=None,prior52_cache=None):
    out.mkdir(exist_ok=True,parents=True)
    proc=[sys.executable,str(HERE/'host_regression.py')]
    def runout(args,stem):
        with (out/(stem+'.result.log')).open('w') as f:
            subprocess.run([str(i) for i in args],check=True,stdout=f,stderr=subprocess.STDOUT)
    evidence={'unchanged_host_binary':sha(exe),'unchanged_tui_binary':sha(tui),'fixture':'real native Host and real Linux TUI; deterministic local SSE model, not live LLM','source_fingerprints':{p.name:sha(p) for p in [TOP/'superagent.py',TOP/'store.py',TOP/'recall_index.py',TOP/'recall_service.py']},'indexes':{}}
    for days,src in sources.items():
        with tempfile.TemporaryDirectory(prefix='sa-final-'+str(days)+'d-') as tmp:
            d=Path(tmp)/'fixture'
            shutil.copytree(src,d,ignore=shutil.ignore_patterns('*.recall.sqlite3*','stderr.log'))
            assert not (d/'superagent.db.recall.sqlite3').exists() and (d/'superagent.db').exists()
            result=out/f'host_index{days}.result.json'
            runout([*proc,'long','--host',exe,'--data-dir',d,'--output',result],f'host_index{days}')
            evidence['indexes'][days]={'file_bytes':(d/'superagent.db.recall.sqlite3').stat().st_size,
                                      'active_route_file_bytes':(d/'data/sessions'/json.loads((d/'router.json').read_text())['session_id']/'history.jsonl').stat().st_size,
                                      'final_tool':json.loads(result.read_text())['warm_after_restart']}
        print('final actual Host source verified:',days,flush=True)
    runout([*proc,'legacy','--host',exe,'--output',out/'host_legacy.result.json'],'host_legacy')
    runout([*proc,'scenario','--host',exe,'--output',out/'host_scenario.result.json'],'host_scenario')
    runout([sys.executable,HERE/'host_partial.py','--host',exe,'--output',out/'host_partial.result.json'],'host_partial')
    runout([sys.executable,HERE/'host_interrupt.py','--host',exe,'--source',sources[30],'--output',out/'host_interrupt.result.json'],'host_interrupt')
    # Exact historical model replay is optional and requires the original captured
    # synthetic transcript and query outputs. A fresh seed has different IDs/positions.
    if prior52:
        runout([sys.executable,HERE/'host_prior52.py','--host',exe,'--source',prior52,'--cache',prior52_cache,'--output',out/'host_prior52.result.json'],'host_prior52')
    else:
        print('prior captured 52-question replay: not requested (see tests/README.md)')
    runout([sys.executable,TOP/'example/check_board.py'],'host_board_50000')
    runout([sys.executable,TOP/'example/check_board_tui.py',tui],'host_tui_real')
    (out/'host_final_suite.result.json').write_text(json.dumps(evidence,ensure_ascii=False,indent=2)+'\n')
    print('final real host and TUI suite passed')
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',type=Path,required=True);p.add_argument('--tui',type=Path,required=True)
    for n in (30,90,180):p.add_argument('--days'+str(n),type=Path,required=True)
    p.add_argument('--output',type=Path,default=HERE);p.add_argument('--prior52',type=Path);p.add_argument('--prior52-cache',type=Path);a=p.parse_args()
    if bool(a.prior52)!=bool(a.prior52_cache):p.error('--prior52 and --prior52-cache must be supplied together')
    run(a.host.resolve(),a.tui.resolve(),{n:getattr(a,'days'+str(n)).resolve() for n in (30,90,180)},a.output.resolve(),a.prior52,a.prior52_cache)
