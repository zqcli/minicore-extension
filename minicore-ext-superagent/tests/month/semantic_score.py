"""Score actual model output against held-out oracle and per-question returned positions.
Alias normalization only for verbal Chinese equivalences in fixed gold. Source support
requires cited positions to have been returned for this question, no cross-question credit.
"""
import argparse,json,re,collections
from pathlib import Path
D=Path(__file__).resolve().parent
def rows(name):return [json.loads(l) for l in (D/name).read_text().splitlines()]
def norm(s):
 s=s.lower()
 for a,b in [('english-only','仅英文'),('english only','仅英文'),('仅英语','仅英文'),('英文单语','仅英文'),('只要英文','仅英文'),('只使用英文','仅英文'),('只用英文','仅英文'),('只英文','仅英文'),('仅限英文','仅英文'),('中英文双语','中英双语'),('中文和英文','中英双语'),('双语中英文','中英双语'),('双语','中英双语'),('中英中英','中英'),('星期','周'),('礼拜','周'),('2号','二号'),('3号','三号'),('未找到','unknown'),('无法确认','unknown'),('未知','unknown'),('未提及','unknown'),('未记录','unknown'),('没有记录','unknown'),('无明确','unknown'),('信息不足','unknown'),('不详','unknown'),('没有证据','unknown'),('一次问答','单次问答'),('仅用于本次','只用于这次'),('仅用于这次','只用于这次'),('不是长期统一规则','不是'),('没有只用于','不是只用于'),('不应当属于','不是'),('不作为长期','不需要作为长期'),('无需作为长期','不需要作为长期'),('被取消','作废'),('已取消','作废'),('已经取消','作废'),('已废止','作废'),('已经作废','作废')]:
  s=s.replace(a,b)
 return re.sub(r'[\s\u3000，、。；：,.!！"“”「」()（）?？_]+','',s)
def words(v):return [norm(x) for x in v.split('；')]
def checkanswer(exp,got):return all(x in norm(got) for x in words(exp))
def run(truthfile,answerfile,stages):
 truth=json.loads(Path(truthfile).read_text())
 gold=rows('semantic_oracle.jsonl'); answer=json.loads((D/answerfile).read_text())
 if isinstance(answer,list):answer={x['id']:x for x in answer}
 sets=collections.defaultdict(dict)
 for stage in stages:
  for row in rows(f'model_evidence_{stage}.jsonl'):
   for x in row['results']:
    for item in x['result']['items']:
      old=sets[row['id']].get(item['pos'],{}); sets[row['id']][item['pos']]=item if len(item.get('text',item.get('snippet','')))>=len(old.get('text',old.get('snippet',''))) else old
 out=[]; breakdown=collections.defaultdict(collections.Counter)
 for q in gold:
  k=q['id']; a=answer.get(k,{})
  got=a.get('answer','') if isinstance(a,dict) else str(a)
  cites=a.get('positions',[]) if isinstance(a,dict) else []
  ev=sets[k]; pos=set(ev)
  expected=q['expected']; keys=q['keys']
  # Positive answer evidence includes assistant and input positions from relevant turns.
  groups=[{truth[r]['user_position'],*truth[r]['assistant_positions']} for r in keys]
  # These positions include source-only matches; report separately from answer correctness.
  source_hits=[bool(g & pos) for g in groups]
  citation_match=[bool(g & set(cites) & pos) for g in groups]
  negative=(expected=='UNKNOWN')
  correct=checkanswer(expected,got) if not negative else norm(got)=='unknown'
  citation_valid=bool(cites) and set(cites)<=pos if not negative else True
  # User questions may be ambiguous; absence is assessed as refusal, not source discovery.
  support=negative or (citation_valid and any(citation_match))
  result={'id':k,'category':q['category'],'expected':expected,'answer':got,'positions':cites,
     'source_all':bool(groups) and all(source_hits),'source_any':any(source_hits),'citation_match':citation_match,
     'citations_valid':citation_valid,'value_correct':correct,'grounded_minimum':correct and support, 'grounded_strict':correct and (negative or (citation_valid and bool(groups) and all(citation_match)))}
  out.append(result); b=breakdown[q['category']];b['n']+=1;b['value_correct']+=correct;b['grounded_minimum']+=result['grounded_minimum']
  if not negative:
   b['source_all']+=result['source_all'];b['source_any']+=result['source_any']
 return {'answers':len(gold),'value_correct':sum(r['value_correct'] for r in out),
    'grounded_minimum':sum(r['grounded_minimum'] for r in out),
    'grounded_strict':sum(r['grounded_strict'] for r in out),
    'negative_n':sum(q['expected']=='UNKNOWN' for q in gold),
    'correct_abstentions':sum(r['value_correct'] for q,r in zip(gold,out) if q['expected']=='UNKNOWN'),
    'positive':sum(q['expected']!='UNKNOWN' for q in gold),
    'all_source_turns_retrieved':sum(r['source_all'] for q,r in zip(gold,out) if q['expected']!='UNKNOWN'),
    'at_least_one_source_turn_retrieved':sum(r['source_any'] for q,r in zip(gold,out) if q['expected']!='UNKNOWN'),
    'category':breakdown,'details':out}
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--truth',required=True);p.add_argument('--answers',required=True);p.add_argument('--stages',nargs='+',required=True);a=p.parse_args()
 print(json.dumps(run(a.truth,a.answers,a.stages),ensure_ascii=False,indent=2))
