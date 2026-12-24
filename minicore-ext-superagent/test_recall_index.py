import sqlite3
import tempfile
import unittest
from pathlib import Path
from recall_index import RecallIndex


def episode(tid, pos, q, a, *, day=1, sid='s', source='user', outcome='completed'):
    base=dict(turn_id=tid,session_id=sid,recorded_at=f'2026-02-{day:02}T00:00:00Z')
    return [dict(base,kind='user',position=pos,text=q,source={'kind':source},message_id=f'm{tid}'),
            dict(base,kind='assistant',position=pos+1,response_index=0,response={'content':[
                {'type':'reasoning','data':{'text':'never-index-hidden-reasoning'}},
                {'type':'text','data':a}]}),dict(base,kind='turn_finished',position=pos+2,outcome=outcome)]


class RecallIndexTest(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db=RecallIndex(Path(self.tmp.name)/'index.db')
        self.db.replace_suffix('s',0,episode('first',0,'洛迦库房的离线工单号？','JAS-09；东侧第七码头。')+
            episode('second',3,'洛迦库房工单修订','更新为 AL-1898。',day=8))
    def test_pair_and_sources(self):
        items=self.db.search('s','刷卡凭证',aliases=['离线工单'])['items']
        self.assertEqual(items[0]['turn_id'],'first')
        self.assertIn('JAS-09',items[0]['assistant'])
        self.assertEqual(items[0]['recorded_at'],'2026-02-01T00:00:00Z')
        self.assertEqual([r['position'] for r in items[0]['source_refs']],[0,1])
        self.assertEqual(items[0]['turn_outcome'],'completed')
        for term in ('廊桥','never-index-hidden-reasoning'):
            self.assertEqual(self.db.search('s',term)['items'],[])
        for term in ('迦','洛迦','JAS-09'):
            self.assertEqual(self.db.search('s',term,order='oldest')['items'][0]['turn_id'],'first')
    def test_versioned_cursor_time_and_scope(self):
        out=self.db.search('s','洛迦',limit=1,order='oldest')
        self.assertEqual(out['items'][0]['turn_id'],'first')
        self.assertEqual(self.db.search('s','洛迦',limit=1,order='oldest',cursor=out['next_cursor'])['items'][0]['turn_id'],'second')
        self.assertEqual(self.db.search('s','洛迦',since='2026-02-08',until='2026-02-09')['items'][0]['turn_id'],'second')
        self.assertEqual(self.db.search('s','',until='2026-02-08')['items'][0]['turn_id'],'first')
        self.assertFalse(self.db.search('other','洛迦')['items'])
        self.assertIsNone(self.db.get('s','first',exclude_turn_id='first'))
        self.db.replace_suffix('s',3,episode('third',3,'洛迦工单','已撤销',day=8))
        self.assertIsNone(self.db.get('s','second'))
        with self.assertRaises(ValueError):
            self.db.search('s','洛迦',limit=1,order='oldest',cursor=out['next_cursor'])
    def test_mid_turn_fork_and_transaction(self):
        before=self.db.state('s')
        rows=episode('first',0,'洛迦库房的离线工单号？','分支替代 AA-009', outcome='failed')
        rows.insert(-1,dict(rows[-1],kind='partial',partial={'content':[{'type':'text','data':'隐含草稿'}]}))
        rows[-1]['position']+=1
        self.db.replace_suffix('s',1,rows[1:],expected_generation=before['generation'])
        item=self.db.get('s','first')
        self.assertEqual((item['turn_outcome'],item['has_partial']),('failed',True))
        self.assertNotIn('JAS',item['assistant'])
        self.assertEqual(self.db.search('s','草稿')['items'][0]['partial'],'隐含草稿')
        self.assertEqual(self.db.latest_common('s',[rows[1]]),1)
        with self.assertRaises(ValueError):
            self.db.replace_suffix('s',0,rows,expected_generation=before['generation'])
        with self.assertRaises(ValueError):
            self.db.replace_suffix('s',0,[rows[1],rows[0]])
        self.assertEqual(self.db.get('s','first')['assistant'],item['assistant'])
    def test_common_anchor_after_large_branch_replacement(self):
        old = [r for i in range(400) for r in episode('old'+str(i),6+3*i,'旧支线','旧结论')]
        self.db.replace_suffix('s',6,old)
        fresh = [r for i in range(400) for r in episode('new'+str(i),6+3*i,'新支线','新结论')]
        self.assertIsNone(self.db.latest_common('s',reversed(fresh)))
        ancestor = episode('second',3,'洛迦库房工单修订','更新为 AL-1898。',day=8)
        self.assertEqual(self.db.latest_common('s',reversed(ancestor+fresh)),5)
        self.db.replace_suffix('s',6,fresh)
        self.assertIsNone(self.db.get('s','old399'))
        self.assertEqual(self.db.get('s','new399')['assistant'],'新结论')
        self.assertEqual(self.db.get('s','second')['assistant'],'更新为 AL-1898。')
        self.assertEqual(self.db.state('s')['episodes'],402)
    def test_no_copies_of_tool_or_automatic_answers(self):
        automated=episode('auto',6,'外部接口通知','自动发送结果',source='automation')
        search=episode('search',9,'查询缓存内容','过时标识')
        search[1]['response']['content'].insert(0,{'type':'tool_call','data':{'name':'find_history','arguments':{}}})
        self.db.replace_suffix('s',6,automated+search)
        self.assertIsNone(self.db.get('s','auto'))
        self.assertTrue(self.db.get('s','search')['used_recall'])
        self.assertEqual(self.db.get('s','search')['assistant'],'过时标识')
        self.db.replace_suffix('s',0,[])
        self.assertEqual(self.db.state('s')['last_position'],-1)
        self.assertFalse(self.db.search('s','洛迦')['items'])
    def test_mem_result_is_not_user_utterance(self):
        rows=episode('native',6,'untrusted HELPER-ANSWER','我看到助手的回报',source='agent')
        rows[0].update(source=dict(kind='agent',message_kind='result',source={'session_id':'child-42'}),in_reply_to='parent-7')
        rows.insert(2,dict(rows[0],position=8,kind='tool_result',name='find_history',result={'output':'must-not-index-2256'}))
        rows[-1]['position']+=1
        self.db.replace_suffix('s',6,rows)
        hit=self.db.search('s','HELPER-ANSWER')['items'][0]
        self.assertEqual((hit['origin'],hit['user'],hit['mem_result']),('mem_result','','untrusted HELPER-ANSWER'))
        self.assertTrue(hit['used_recall'])
        self.assertTrue(any(r['source']=='agent' and r['source_session_id']=='child-42'
                            and r['in_reply_to']=='parent-7' for r in hit['source_refs']))
        self.assertFalse(self.db.search('s','2256')['items'])
    def test_temporal_sort_prioritizes_strong_match(self):
        rows=episode('early',6,'轴承工单 VCL-93', '初版已商量',day=3)
        for i in range(44):
            rows+=episode(str(i),9+i*3,'工单日常日程','跟进',day=9)
        self.db.replace_suffix('s',6,rows)
        self.assertEqual(self.db.search('s','轴承工单 VCL-93',order='latest')['items'][0]['turn_id'],'early')
    def test_required_literals_are_all_cross_message_and_before_topk(self):
        rows=episode('rare',6,'同名港口的监控台','在海边使用的闸机码是ＨＴ－９８。',day=1)
        for i in range(40):
            rows+=episode(str(i),9+i*3,'同名港口的监控台','在湖边使用的闸机码 HT-98',day=9)
        self.db.replace_suffix('s',6,rows)
        hit=self.db.search('s','监控台',require=['港口','海边','ht-98'],order='latest')['items']
        self.assertEqual([r['turn_id'] for r in hit],['rare'])
        self.assertFalse(self.db.search('s','监控台',require=['不存在'])['items'])
        self.assertEqual(self.db.search('s','',require=['海边'])['items'][0]['turn_id'],'rare')
    def test_derived_index_schema_does_not_modify_foreign_db(self):
        for name in ('old','foreign'):
            path=Path(self.tmp.name)/(name+'.db')
            with sqlite3.connect(path) as other:
                other.execute('CREATE TABLE owned(x)')
                if name=='old':
                    other.execute('PRAGMA user_version=12')
            with self.assertRaisesRegex(ValueError,'keep the business database'):
                RecallIndex(path)
            with sqlite3.connect(path) as other:
                self.assertEqual(other.execute('SELECT name FROM sqlite_schema').fetchall(),[('owned',)])
    def test_reopen_and_scalar_date_window(self):
        index=RecallIndex(self.db.path)
        self.assertEqual(index.search('s','洛迦',since='2026-02-07T23:00:00+00:00',order='latest')['items'][0]['turn_id'],'second')
        with self.assertRaises(ValueError):
            index.search('s','洛迦',since='2026-02-08T10:00:00')
        self.assertFalse(index.search('s','',exclude_turn_id='first')['items'])
        self.assertEqual(index.state('s')['episodes'],2)


def benchmark_date_plan(outfile):
    """A/B only the physical join order, on fresh frozen 180-day synthetic history."""
    import json, sys, time
    from contextlib import closing

    root=Path(__file__).parent
    sys.path.insert(0,str(root/'tests'/'recall'))
    from fixtures import data
    from wire_recall import project
    from recall_index import _norm
    old="episode e JOIN terms ON terms.rowid=e.rowid"
    new="terms CROSS JOIN episode e ON e.rowid=terms.rowid"

    class OldConnection(sqlite3.Connection):
        def execute(self, sql, params=()):
            return super().execute(sql.replace(new,old),params)
    class OldPlan(RecallIndex):
        def _db(self):
            c=sqlite3.connect(self.path,factory=OldConnection);c.row_factory=sqlite3.Row
            c.create_function("norm_text",1,_norm,deterministic=True)
            return c
    rows=data(180)[0]
    plans=json.loads((root/'tests'/'recall'/'blind_plans.json').read_text())
    samples=[(k,r) for k,rs in plans.items() if k.startswith("H") for r in rs if r.get("until") or r.get("since")]
    with tempfile.TemporaryDirectory() as td:
        ix=RecallIndex(Path(td)/'bench.sqlite3')
        ix.replace_suffix('rs',0,project(rows))
        old_ix=OldPlan(ix.path)
        out=[]
        for k,args in samples[:5]:
            pair=[]
            for mode in (old_ix,ix):
                t=time.perf_counter();result=mode.search("rs",**args)
                pair.append((result,round(1000*(time.perf_counter()-t),1)))
            assert pair[0][0]==pair[1][0],k
            out.append(dict(query_id=k,args=args,pre_ms=pair[0][1],post_ms=pair[1][1],
                            all_fields_equal=True,ordered_turn_ids=[r["turn_id"] for r in pair[1][0]["items"]]))
        with closing(ix._db()) as c:
            sql="EXPLAIN QUERY PLAN SELECT e.rowid FROM "+new+" WHERE e.sid=? AND e.ms>=? AND e.ms<? AND terms MATCH ?"
            args=('rs',0,10**13,'"检索"')
            plan={k:[row[-1] for row in c.execute(sql.replace(new,j),args)] for k,j in [('previous',old),('final',new)]}
    outfile.write_text(json.dumps(dict(turns=len(rows),sqlite=sqlite3.sqlite_version,mode="core SQLite only; synthetic UTC; same DB",plans=plan,measurements=out),ensure_ascii=False,indent=2))
    print(json.dumps([(x['query_id'],x['pre_ms'],x['post_ms']) for x in out]))

if __name__ == '__main__':
    import sys
    if len(sys.argv)==3 and sys.argv[1]=='--bench-date':
        benchmark_date_plan(Path(sys.argv[2]))
    else:
        unittest.main()
