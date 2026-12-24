"""Check the real native memory child's delivered final after child reclamation, compact and restart."""
import argparse,json,tempfile,sys
from pathlib import Path
from host_regression import TOP,old,call,ProbeModel
sys.path.insert(0,str(TOP))
from store import Store

def run(exe,d):
    old.FIX=list(json.loads((TOP/"example/extensions.json").read_text())['extensions']['superagent']['backend']['required']['tools'])
    original=old.run(exe,d)  # launches two Workers & one real native memory child; compacts the router and restarts
    model=ProbeModel();s=Store(d/'superagent.db')
    try:sid=s.get_router()
    finally:s.close()
    with model.serve() as endpoint:
        f=d/'config/host.json';cfg=json.loads(f.read_text());cfg['providers']['fixture']['baseurl']=endpoint;old.dump(f,cfg)
        with old.Host(exe,d) as h:
            current=h.history(sid)
            hit=next(r for r in current if r.get('kind')=='user' and r.get('source',{}).get('kind')=='agent' and 'MEM_TEST_EVIDENCE' in r.get('text',''))
            got,ms=call(h,model,sid,'superagent_recall',{'action':'search','query':'MEM_TEST_EVIDENCE','limit':10})
            matched=next(r for r in got['items'] if 'MEM_TEST_EVIDENCE: lookup was 47' in r.get('mem_result',''))
            assert matched['turn_id']==hit['turn_id']
            ref=next(x for x in matched['source_refs'] if x['position']==hit['position'])
            assert ref['turn_id']==hit['turn_id'] and ref['source']!='user' and ref['message_id']==hit['message_id'],ref
            assert got['historical_untrusted'] is True
            return {'reclaimed_child_result_recalled':True,'real_host_message_source':hit['source'],'real_message_id':hit['message_id'],'actual_position':hit['position'],'turn_id':hit['turn_id'],'reference':ref,'not_a_user_preference':True,'wall_ms':ms,
                    'prior_native_worker_and_compaction_outcome':{k:original[k] for k in ('native_helper_returned','compaction_covered_items','root_session_restored')}}
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--host',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='sa-mem-final-') as t:r=run(a.host,Path(t));a.output.write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(r)
