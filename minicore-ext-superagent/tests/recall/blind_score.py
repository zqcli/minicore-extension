"""Predeclared metrics: exact gold values and every original source cited, retrieved, and no external citation."""
import json,sys,re,collections
from wire_recall import HERE,fixtures,dump
sys.path.insert(0,str(HERE.parent/'month'))
from semantic_score import norm
def score(days,prefix=''):
 a=json.loads((HERE/f'{prefix}blind_answers_{days}.json').read_text()); _,qs,gs=fixtures(days)
 if isinstance(a,list):a={x['id']:x for x in a}
 ev=json.loads((HERE/f'{prefix}evidence_{days}.json').read_text()); assert len(a)==len(qs)==len(ev)
 results=[];c=collections.Counter()
 for q,g,r in zip(qs,gs,ev):
  k=q['id'];x=a[k];txt=x['answer'];cit=set(x.get('turns',x.get('citations',[])))
  visible={t['turn'] for t in r['e']};required={'t'+v for v in g['keys']}
  neg=not g['values'];abstain=txt.strip().upper()=='UNKNOWN'
  val=abstain if neg else bool(not abstain and all(norm(sub) in norm(txt) for sub in g['values']))
  allsource=required<=visible
  if days!=30 and not neg:
   # Also reject any extra incorrect asset IDs, not just answers that happen to contain gold.
   extract=lambda t:re.findall(r'[柜箱套站盘罐盒畦夹架袋]-[A-Z]{3}\d{3}',t)
   val=val and extract(txt)==[v for st in g['values'] for v in extract(st)]
  grounded=val and ((not cit or cit<=visible) if neg else (required<=cit<=visible))
  c['negative' if neg else 'positive']+=1
  c['abstain_correct' if neg else 'values_correct']+=val
  if not neg:c['full_source_recall']+=allsource;c['grounded_positive']+=grounded
  c['strict_all']+=grounded
  results.append(dict(id=k,answer=txt,cites=sorted(cit),required=sorted(required),value_correct=val,grounded=grounded,all_source=allsource,category=g['category']))
 summary=dict(counts=dict(c),limitations='Strict = expected labels (fixed normalization) plus all oracle sources. Hand equivalence must be separately labelled; no oracle feedback to model.')
 dump(prefix+f'blind_score_{days}.json',dict(**summary,details=results));print(summary)
if __name__=='__main__':score(int(sys.argv[1]),sys.argv[2] if len(sys.argv)>2 else '')
