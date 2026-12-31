"""Per-fixture low-rate Linux RSS/disk observation; no credentials, arguments or logs are read."""
import contextlib
from pathlib import Path
import threading


def children(pid):
    kids=set()
    for f in (Path('/proc')/str(pid)/'task').glob('*/children'):
        try:kids.update(int(v) for v in f.read_text().split())
        except (FileNotFoundError,PermissionError,ProcessLookupError):pass
    # Some Linux kernels omit CONFIG_PROC_CHILDREN. In that case derive the
    # direct-child relation using only numeric PPid metadata, not arguments or environment.
    if not kids:
        for proc in Path('/proc').glob('[0-9]*'):
            try:
                stat=(proc/'stat').read_text()
                if int(stat.rsplit(')',1)[1].split()[1])==pid:kids.add(int(proc.name))
            except (OSError,ValueError,IndexError):pass
    return kids

@contextlib.contextmanager
def sample_resources(host_pid,db):
    result={'samples':0,'process_high_water_kib':{},'max_sampled_tree_rss_kib':0,'max_sampled_db_wal_shm_bytes':0,'max_db_bytes':0,'max_wal_bytes':0,'sample_period_secs':1}
    stop=threading.Event()
    def sample():
        total=0;seen=set();todo=[host_pid]
        while todo:
            pid=todo.pop()
            if pid in seen:continue
            seen.add(pid)
            try:
                lines=(Path('/proc')/str(pid)/'status').read_text().splitlines()
                d={key:val.strip() for line in lines if ':' in line for key,val in [line.split(':',1)] if key in ('Name','VmRSS','VmHWM')}
                name=d['Name'];total+=int(d.get('VmRSS','0').split()[0]);h=int(d.get('VmHWM','0').split()[0])
                comp='host' if pid==host_pid else 'extension' if name.startswith('minicore-ext') else 'encoder' if 'python' in name else None
                if comp:result['process_high_water_kib'][comp]=max(result['process_high_water_kib'].get(comp,0),h)
                todo.extend(children(pid))
            except (OSError,KeyError):continue
        b=[]
        for suffix in ('','-wal','-shm'):
            try:b.append(Path(str(db)+suffix).stat().st_size)
            except OSError:b.append(0)
        result['samples']+=1
        result['max_sampled_tree_rss_kib']=max(result['max_sampled_tree_rss_kib'],total)
        result['max_sampled_db_wal_shm_bytes']=max(result['max_sampled_db_wal_shm_bytes'],sum(b))
        result['max_db_bytes']=max(result['max_db_bytes'],b[0]);result['max_wal_bytes']=max(result['max_wal_bytes'],b[1])
    def loop():
        while not stop.wait(1):sample()
    sample();t=threading.Thread(target=loop,daemon=True);t.start()
    try:yield result
    finally:stop.set();t.join();sample()
