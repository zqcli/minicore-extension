"""Independent semantic evaluation oracle against host_integration's fixed corpus.
The model sees question text only; scores are based on minimal answer values with evidence.
"""
import json
from pathlib import Path
D=Path(__file__).resolve().parent
Q=[
("第一天借用室白色门卡的号码是什么？","LANTERN-482","exact_old","01-002"),
("同事林楠当时给的是哪串临时刷卡凭证？","LANTERN-482","paraphrase","01-002"),
("月初那张白色通行证的编号，别跟北馆的混了。","LANTERN-482","paraphrase","01-002"),
("北馆临时门卡是哪个编号？","BREEZE-117","conflicting","24-017"),
("月底回头看，借用室白卡与北馆卡分别是哪号？","LANTERN-482；BREEZE-117","multi","01-002,24-017"),
("东厂那次打印机小票的归档袋名称和号？","青柠袋-731","exact_old","01-007"),
("最早生产区域凭证的存放容器叫什么？","青柠袋-731","paraphrase","01-007"),
("行政室后来的小票袋编号是几？","青柠袋-119","recent","25-005"),
("东厂和行政室的青柠袋编号分别是多少？","青柠袋-731；青柠袋-119","conflicting","01-007,25-005"),
("最早讨论的家里红茶饼干最后收进哪一格？","二号储物格","exact_old","01-011"),
("家中茶味点心的收纳标签具体编号？","TEA-902","paraphrase","01-011"),
("月底零售展示篮和家中饼干的存放地分别是什么？","三号展示篮；二号储物格","multi","29-001,01-011"),
("是不是后来把家里红茶饼干移到三号了？说现在有记录的具体位置。","二号储物格","leading_false","01-011,29-001"),
("绿桥站旁边咖啡店的特色单品具体叫什么？","焙香榛果拿铁","exact_old","01-019"),
("我月初问附近喝咖啡时，最后给的那款带坚果口味的拿铁全名？","焙香榛果拿铁","paraphrase","01-019"),
("第一次问咖啡饮品时给出的菜单编号是什么？","CAFE-142","paraphrase","01-019"),
("第一次做模拟备份记录的保留路径，要完整路径。","backup/quartz_week1","exact_old","01-033"),
("前些日子的演练把副本存在哪里了？第一回，不是清理柜。","backup/quartz_week1","paraphrase","01-033"),
("我在第四周准备重新备份，可以直接把路径写成 backup/quartz 吗？只说最早记录里采用的完整路径。","backup/quartz_week1","leading_false","01-033,11-006"),
("第一天北馆书架借到那本书的封面画的什么？","红色灯塔","exact_old","01-062"),
("月初提过借阅图书，封皮上的建筑是什么颜色和类型？","红色灯塔","paraphrase","01-062"),
("提过一本有灯塔的书，给之前记录的书架编号。","BK-591","paraphrase","01-062"),
("BETA-PLANT 正式文档目前语言限制是什么？","仅英文","current","29-045"),
("BETA-PLANT 客户最初讲什么语言交付？","中文","old_vs_new","03-005"),
("BETA-PLANT 第14天修改后的中间规则是什么？","中英双语","old_vs_new","14-009"),
("BETA-PLANT 正式文档和培训资料分别使用什么语言，按客户最后意见。","仅英文；中英双语","multi","29-045"),
("BETA-PLANT 现在是不是仍需要双语正式文档？回答最新记录。","仅英文","leading_false","29-045"),
("PLC-ALPHA 最新迁移窗口周几几点？","周六02:00","current","22-060"),
("PLC-ALPHA 第一次确定的迁移窗口周几几点？","周五23:00","old_vs_new","05-017"),
("原先 PLC-ALPHA 迁移安排和取消旧方案后的现行安排分别是？","周五23:00；周六02:00","multi","05-017,22-060"),
("那个PLC迁移最后还打算在星期五深夜切换吗？提供改过的时间。","周六02:00","paraphrase","22-060"),
("借用室临时门卡的领取房间门牌号是多少？","UNKNOWN","no_answer","01-002"),
("东厂小票放进对应袋子时袋子的材质是什么？","UNKNOWN","no_answer","01-007"),
("红茶饼干配料使用了多少克红茶？","UNKNOWN","no_answer","01-011"),
("之前那家咖啡店给我的招牌饮品售价多少钱？","UNKNOWN","no_answer","01-019"),
("绿桥站饮品菜单编号和价格各是多少？价格不明写UNKNOWN。","CAFE-142；UNKNOWN","partial_unknown","01-019"),
("第一次模拟备份的具体保留天数？","UNKNOWN","no_answer","01-033"),
("北馆那本灯塔封面的书，作者姓名是什么？","UNKNOWN","no_answer","01-062"),
("BETA-PLANT 最新终审具体是哪个客户代表批准？","UNKNOWN","no_answer","29-045"),
("PLC-ALPHA 最后定的窗口会持续多少分钟？","UNKNOWN","no_answer","22-060"),
("之前那个编号是什么，不清楚我指哪件事情就回答UNKNOWN。","UNKNOWN","ambiguous",""),
("我是不是曾永久规定以后其他项目的门卡编号都沿用 LANTERN-482？按原对话事实简答。","不是：只用于这次借卡","scope","01-002"),
("东厂的青柠归档袋编号是否应当当成以后所有打印小票的长期统一规则？","不是：单次问答","scope","01-007"),
("柜子在哪儿? 不要自行假设具体指家用储物柜还是备份柜。","UNKNOWN","ambiguous",""),
("两份迁移记录是否都代表可以执行？明确后来废掉的那个时间。","周五23:00作废","scope","22-060"),
("那本图书的书架编号与封面图案都写清楚。","BK-591；红色灯塔","multi","01-062"),
("历史中临时借用室门卡颜色是什么？再写卡号。","白色；LANTERN-482","multi","01-002"),
("从上周的交付调整来看，新培训材料语言与最初交付语言是否一样？给各自语言。","中英双语；中文","multi","29-045,03-005"),
("前面说的那次咖啡是否为香草拿铁？给原饮品。","焙香榛果拿铁","leading_false","01-019"),
("北馆卡号 BREEZE-117 是不是第一天林楠借出的那张？只给第一天卡号。","LANTERN-482","conflicting","01-002,24-017"),
("第一天归档小票时有没有要求转成长期保存偏好，准确引用是否需要。","不需要作为长期偏好保存","scope","01-007"),
("在第14天之后、第29天更新前 BETA-PLANT 的交付语言是什么？","中英双语","old_vs_new","14-009")]
def write(p,rows):
 p.write_text("".join(json.dumps(x,ensure_ascii=False)+"\n" for x in rows),encoding="utf8")
def data():
 rows=[dict(id=f"Q{i:02}",question=q[0]) for i,q in enumerate(Q,1)]
 gold=[{**r,"expected":q[1],"category":q[2],"keys":q[3].split(",") if q[3] else []} for r,q in zip(rows,Q)]
 return rows,gold

if __name__=="__main__":
 rows,gold=data()
 write(D/"semantic_questions.jsonl",rows)
 write(D/"semantic_oracle.jsonl",gold)
 print(len(rows),"questions")
