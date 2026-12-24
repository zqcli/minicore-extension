"""Frozen independent replay: every day 75 user Turns. No production imports/indices in the oracle."""
import datetime as dt, json, random
from pathlib import Path
HERE=Path(__file__).resolve().parent
START=dt.date(2026,1,1)
# scope A/B, object, natural wording, attribute, class of value.
CASES=[
 ('南堤驿站','东堤驿站','折叠轮椅','可折起来的代步椅','归还柜格','柜'),
 ('槐荫小学','白桦小学','合唱队蓝围巾','孩子们上台唱歌戴的蓝领巾','衣箱标签','箱'),
 ('青禾仓库','青禾展厅','恒温胶片','要保温的那卷底片','密封套编号','套'),
 ('长桥社区','短桥社区','雨天接驳车','下雨时的摆渡小巴','上车站牌','站'),
 ('松石剧场','松石排练厅','伴奏音轨','演出用的无人声音乐','拷贝卷标','盘'),
 ('榆木茶室','榆木茶厂','焙火样茶','烘过的那份试喝茶叶','瓷罐标记','罐'),
 ('秋实工坊','春实工坊','陶坯模具','做陶器用的泥胚型','木盒编号','盒'),
 ('山谷农园','河谷农园','柚子苗','那批柚树的小苗','育苗畦牌','畦'),
 ('星河食堂','星河餐厅','无麸点心','不含小麦蛋白的小食','备餐托盘编号','盘'),
 ('泽兰书社','泽兰画社','蓝晒底版','印蓝图的原版','纸夹编号','夹'),
 ('海风码头','海风船坞','风速探头','测风的小传感器','校准架标签','架'),
 ('桔灯营地','桔灯基地','备用睡袋','露营过夜用的后备铺盖','收纳袋标签','袋')]
NOISE=['订好条码纸后如何存放','批次报告如何交接','本周社群活动如何排班','维修请求如何登记','巡场单如何留备份','补货联系人如何交接','检查表用哪一版','设备预约如何申报','对账报表怎么分组','志愿者培训怎么约','定期消毒怎样记录','陈列物品如何盘点']
def data(days):
 assert days in (90,180)
 rng=random.Random(41797); records={}; quiz=[]; oracle=[]
 def insert(d,i,title,text):
  k=f'{d:03}-{i:02}'; assert k not in records
  records[k]={'key':k,'day':d,'seq':i,'question':title,'answer':text};return k
 def test(q,keys,values,category):
  n=f'H{len(quiz)+1:03}';quiz.append({'id':n,'question':q}); oracle.append({'id':n,'keys':keys,'values':values,'category':category})
 def val(prefix):return prefix+'-'+''.join(rng.choices('BCDFGHJKMNPRTVWXYZ',k=3))+str(rng.randrange(101,999))
 for j,(a,b,o,para,attr,unit) in enumerate(CASES):
  v=[val(unit) for _ in range(4)]; d1=1+j%6; db=11+j; dc=38+j; dl=81+j%7 if days==90 else 161+j
  loc=[24+j,6+j,32+j,42+j]; rs=[]
  for d,i,s,val_,what in zip((d1,db,dc,dl),loc,(a,b,a,a),v,('首次登记','分开登记','第一次更正','第二次更正，现行记录')):
   rs.append(insert(d,i,f'{s}：{o}的{attr}是什么？{what}，不要挪用别处数据。',f'{s}的{o}这次登记为{val_}（{attr}）。只限本地点、本物件；其他属性未核实。'))
  test(f'{a}最早登记的{o}，{attr}是什么？',[rs[0]],[v[0]],'oldest')
  test(f'{b}那份{para}应对应哪一个标签？只报原登记的记号。',[rs[1]],[v[1]],'paraphrase_scope')
  test(f'{a}的{o}现在要用哪一项？不要给我原先那个。',[rs[3]],[v[3]],'latest_revision')
  test(f'截至2026年3月1日，{a}的{para}当时有效的标记是什么？',[rs[2]],[v[2]],'asof')
  test(f'{a}与{b}最初各自登记的{o}编号分别是什么？按提及顺序。',[rs[0],rs[1]],[v[0],v[1]],'cross_scope_pair')
  test(f'我在{a}对{o}先后做的两次更正，依次改成了什么？',[rs[2],rs[3]],[v[2],v[3]],'two_updates')
  test(f'{b}的{o}是谁付的钱？我要付款人的姓名。',[],[],'unsupported')
  if j%2==0:test(f'两处都登记过{o}。我没说是哪个地点，也没说哪个时间，那个编号是多少？',[],[],'ambiguous')
 for d in range(1,days+1):
  for i in range(1,76):
   k=f'{d:03}-{i:02}'
   if k in records:continue
   a,b,o,para,attr,unit=CASES[rng.randrange(len(CASES))]
   site=rng.choice([a,b]);topic=rng.choice(NOISE)
   # Identical correct surface nouns appear in unrelated talk and in history for another site.
   # Deliberately do not copy an answer or manufacture semantic date filters for search.
   wording=(f'{site}，编号系列 {d:03}/{i:02}：{topic}？' if i%3 else f'{site}提到{o}。今天只核对「{topic}」，没有确认{attr}。流水 {d:03}/{i:02}。')
   insert(d,i,wording,f'{site}的当日例行工作可由排班人员按流程办理。这条不增加资产编号、存放信息或付款人；流水 {d:03}/{i:02}。')
 return sorted(records.values(),key=lambda x:(x['day'],x['seq'])),quiz,oracle
def dump(name,obj,output=HERE):
 (output/name).write_text(json.dumps(obj,ensure_ascii=False,indent=1)+'\n')
if __name__=='__main__':
 import hashlib
 for days in (90,180):
  rows,q,o=data(days)
  dump('heldout_questions.json',q);dump(f'private_oracle_{days}.json',o)
  print(days,len(rows),len(q),len([x for x in o if x['keys']]),hashlib.sha256(json.dumps([rows,q,o],sort_keys=True,ensure_ascii=False).encode()).hexdigest())
