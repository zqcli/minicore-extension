"""Replay every prior blind model lookup (old 52-question suite) against a real Host
and current plugin configuration. Existing captured model answers are NOT fresh model inference.
Test requires the original synthetic session to compare original IDs and positions. No writes
to the source fixture: --source is copied into a disposable directory."""
import argparse,json,time,shutil,tempfile,zipfile
from pathlib import Path
from host_regression import TOP,install,call,old,ProbeModel,until
def test(exe,src,cache):
    captured=json.loads(cache.read_text())
    with tempfile.TemporaryDirectory(prefix='sa-prior52-') as tmp:
        d=Path(tmp)/'case'
        if src.is_file():
            with zipfile.ZipFile(src) as z:
                for name in z.namelist():
                    if Path(name).is_absolute() or '..' in Path(name).parts:raise ValueError('invalid fixture member path')
                z.extractall(d)
        else:shutil.copytree(src,d)
        router=json.loads((d/'router.json').read_text());m=ProbeModel();sid=router["session_id"]
        checks=[]
        with m.serve() as url:
            install(d,url,router['agent_ids'])
            with old.Host(exe,d) as h:
                info=h.rpc("session.get",target={"session_id":sid})
                if info["config"]["workspace"].get("path")!=str(d):
                    h.rpc("session.update",target={"session_id":sid},binding={"mode":"current"},operation_id=old.uid(),expected_config_revision=info["config_revision"],changes={"config":{"workspace":{"path":str(d)}}})
                    until(lambda:h.rpc("session.get",target={"session_id":sid})["config"]["workspace"].get("path")==str(d),"relocate synthetic workspace")
                for key,previous in captured.items():
                    p=previous["args"];assert p.get('to_position',999999)<=6829
                    got,ms=call(h,m,sid,'find_history',p)
                    assert got.get('untrusted_history'),got
                    assert got["items"]==previous["result"]["items"],(p,got["items"],previous["result"]["items"])
                    for k in ("next_position","next_char_offset"):
                        assert got.get(k)==previous["result"].get(k),(k, p,got.get(k))
                    checks.append({"args":p,"hit_count":len(got["items"]),"wall_ms":ms})
    return {"real_host":True,"questions":52,"replayed_logical_queries":141,"unique_queries_tested":len(checks),"exact_items_and_continuation_equal":len(checks),"old_answer_inference":"No new LLM for this regression: comparing actual native tool results, including sources and positions, to previously captured outputs.","checks":checks}
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--host',type=Path,required=True);p.add_argument('--source',type=Path,required=True);p.add_argument('--cache',type=Path,required=True,help='previously captured model_query_cache.json (validation archive)');p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    r=test(a.host.resolve(),a.source.resolve(),a.cache.resolve());a.output.write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print('prior 52:',r['unique_queries_tested'],'distinct native tool outputs verified')
