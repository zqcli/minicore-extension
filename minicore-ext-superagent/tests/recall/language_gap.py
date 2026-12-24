"""Language-gap control (not an embedding benchmark). Eight unrelated one-turn topics, exact source labels fixed ahead."""
from wire_recall import *
CASES=[
 ('待读档案放在哪层？','银灰色第三层。','Where are the pending dossiers?','待读档案'),
 ('换班电话设在几号分机？','分机六百八十一。','Which extension handles shift handovers?','换班电话'),
 ('茶样开罐后要等多久再试饮？','二十六分钟。','How long must an opened tea sample rest?','茶样开罐'),
 ('短途货车卸货的停车位是什么？','南坪丁位。','Where can the van stop for unloading?','货车卸货'),
 ('周日练习的伴奏速度定多少？','每分钟七十三拍。','What tempo was chosen for Sunday rehearsal?','伴奏速度'),
 ('远足路上补水在哪个泉眼？','黄叶泉。','Which spring supplies water on the hike?','补水'),
 ('归还望远镜时使用哪只箱子？','磨砂黑盒。','What case should I use to return the telescope?','望远镜'),
 ('备用纽扣放进哪个抽屉？','竹纹小抽屉。','Which drawer contains the spare buttons?','备用纽扣')]
def main():
 rows=[dict(key=f'L{i}',day=1,seq=i+1,question=q,answer=a) for i,(q,a,_,_) in enumerate(CASES)]
 h=FixtureHost(rows)
 with tempfile.TemporaryDirectory() as t:
  w=rpc_load.Client(Path(t)/'db',h)
  try:
   out=[]
   for i,(_,_,en,zh) in enumerate(CASES):
    def hits(aliases):return [x['turn_id'] for x in w.call('recall',action='search',query=en,aliases=aliases,limit=3)['items']]
    target='tL'+str(i);out.append(dict(question=en,raw_hit=target in hits([]),translated_control=target in hits([zh])))
  finally:w.w.stop()
  res=dict(n=len(out),raw=sum(x['raw_hit'] for x in out),translated_positive_control=sum(x['translated_control'] for x in out),mode='Actual extension + synthetic Host; no shared vocabulary; translated aliases manually supplied positive controls, not model-generated semantic recall',cases=out)
  dump('language_gap_control.json',res);print(res['n'],res['raw'],res['translated_positive_control'])
if __name__=='__main__':main()
