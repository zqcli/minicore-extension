"""Run independent local Host/Extension/TUI acceptance; no paid model or external data."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

def digest(path):
    with path.open('rb') as handle:
        return hashlib.file_digest(handle, 'sha256').hexdigest()

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ('stock', 'host', 'tui', 'extension', 'output'):
        parser.add_argument('--' + key, type=lambda value: Path(value).resolve(), required=True)
    arg = parser.parse_args()
    arg.output.mkdir(mode=0o700, parents=True)  # do not overwrite old evidence
    scripts = Path(__file__).resolve().parent
    cases = [
        ('maintenance', 'next_version_maintenance.py', []),
        ('native-cooperation', 'next_version_primitives.py', []),
        ('single-dispatch-approval', 'direct_dispatch_approval.py', []),
        ('lost-dispatch-receipt', 'host_executor_e2e.py', ['--drop-reply']),
        ('interrupt', 'next_version_interrupt.py', []),
        ('new-panel', 'next_version_panel.py', ['--tui', str(arg.tui)]),
        ('baseline-embedded', 'embedded_tui.py', ['--tui', str(arg.tui)]),
    ] + [(key, 'next_version_delivery.py', ['--case', key]) for key in
         ('direct','unrelated','router_first','correct','forget','helper_edit','no_grant')]
    hashes = {key: digest(getattr(arg,key)) for key in ('host','tui','extension')}
    args = ['--host',arg.host,'--stock',arg.stock,'--extension',arg.extension]
    results = []
    for case, fixture, extra in cases:
        started = time.monotonic()
        with (arg.output/(case+'.txt')).open('x') as log:
            try:
                code = subprocess.run([sys.executable,'-B',scripts/fixture,*args,*extra],
                       env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1'),stdout=log,stderr=subprocess.STDOUT,
                       timeout=140,check=False).returncode
            except subprocess.TimeoutExpired:
                code = 124
                print('Fixture timed out.',file=log)
        results.append(dict(case=case,fixture=fixture,returncode=code,seconds=round(time.monotonic()-started,2)))
        print(case,code,flush=True)
    unchanged = all(hashes[key]==digest(getattr(arg,key)) for key in hashes)
    summary = dict(binary_sha256=hashes,unchanged_binaries=unchanged,runs=results,
                   inference='Scripted local provider for actual tool/context boundaries; not a scored LLM or public benchmark.')
    (arg.output/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    return int(not unchanged or any(row['returncode'] for row in results))

if __name__=='__main__':
    sys.exit(main())
