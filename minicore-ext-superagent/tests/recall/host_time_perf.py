"""Post-optimization true Host quick-page/date measurements. Logical day labels are mapped to observed Host
hardware timestamps strictly for the fixture window. No change to dates or Host transcript; output assertions
use the original Host timestamps, not relabelled search results."""
import argparse,datetime as dt,hashlib,json,math,re,shutil,statistics,tempfile
from pathlib import Path
from host_regression import TOP,old,install,ProbeModel,call,migrate
def run(exe,source):
    with tempfile.TemporaryDirectory(prefix='sa-time-') as tmp:
        d=Path(tmp)/'case';shutil.copytree(source,d,ignore=shutil.ignore_patterns('*.recall.sqlite3*','stderr.log'))
        info=json.loads((d/'router.json').read_text());sid=info['session_id'];m=ProbeModel()
        first={}
        with (d/'data/sessions'/sid/'history.jsonl').open() as f:
            for l in f:
                obj=json.loads(l);e=obj['entry']
                if e['kind']=='input' and (hit:=re.match(r'^第(\d+)天 01 ·',e['data']['user']['input'])):
                    first[int(hit[1])]=e['data']['received_at']
        queries=[('借用室 白色门卡',1,31),('供应商 维护',20,40),('门卡',31,45),('软件测试',45,61),('BETA-PLANT',1,30)]
        def ms(s):return int(dt.datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()*1000)
        observed=[]
        with m.serve() as endpoint:
            install(d,endpoint,info['agent_ids'])
            with old.Host(exe,d) as h:
                migrate(h,sid,h.rpc('session.get',target={'session_id':sid}),d)
                warmed,cold=call(h,m,sid,'superagent_recall',{'action':'search','query':'借用室白色门卡'})
                assert 'LANTERN-482' in str(warmed)
                for _ in range(2):
                    for query,lo,hi in queries:
                        since,until=first[lo],first[hi]
                        data,elapsed=call(h,m,sid,'superagent_recall',{'action':'search','query':query,'since':since,'until':until,'limit':10})
                        assert data['coverage']['status']=='complete' and all(ms(since)<=r['timestamp_ms']<ms(until) for r in data['items'])
                        observed.append({'query':query,'day_start':lo,'day_end_exclusive':hi,'since':since,'until':until,'wall_ms':elapsed,'page_reads':data['coverage']['pages_read'],'returned':len(data['items']),'turn_ids':[x['turn_id'] for x in data['items']]})
        for x,y in zip(observed[:5],observed[5:]):assert x['turn_ids']==y['turn_ids'],(x,y)
        times=sorted(x['wall_ms'] for x in observed)
        return {'source_sha256':hashlib.sha256((TOP/'recall_index.py').read_bytes()).hexdigest(),'actual_host_turns_with_local_scripted_model':True,
                'cold_first_read_ms':cold,'warm_date_queries':len(times),'p50_ms':statistics.median(times),'p95_ms':times[math.ceil(.95*len(times))-1],
                'repeat_identical_top10':5,'all_items_within_actual_host_utc_range':True,'measurements':observed}
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',type=Path,required=True);p.add_argument('--source',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    r=run(a.host,a.source);a.output.write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print({k:v for k,v in r.items() if k!='measurements'})
