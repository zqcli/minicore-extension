"""Reproducible bilingual synthetic longitudinal conversation; no user data."""
import json
import random
from pathlib import Path

SEED=20261224
SEQUENCES=[
("MES回归","tree导航的历史分支展示规则","选中可读 Assistant 或 User 节点，未完成的工具不能显示成成功"),
("网络排查","办公终端代理与DNS","先检查内网代理及DHCP，再进行分段验证"),
("财务便签","供应商对账及付款审批","核对实际合同金额，保留发票及预算来源"),
("项目管理","工厂新站点验收","按功能、现场交付和用户确认三个阶段记录"),
("家庭安排","周末活动与交通路线","保留日期、地址、交通时长及可选室内方案"),
("仓库作业","测试分支与版本同步","保留原始提交，独立验证后再决定是否推送"),
("设备问题","UPS设备巡检与资产保修","先核查设备标签、值班记录和历史事件"),
("学习记录","Linux网络实验与部署","先确认环境配置和现有工具，再操作实际服务"),
("工作安排","候选岗位和投递状态","官方页面确认开放，保存岗位链接与投递日期"),
("图表展示","终端侧栏滚动与长文本","使用少量状态和可见范围计算，不重复复制历史"),
("生活采购","不同规格的显示器和办公椅","保存实际规格、推荐选择及性价比限制"),
("旅行计划","外地行程和酒店预订","只比对时间、出行成本及住宿偏好"),
("平台运维","SQLite账本及任务记录","把可核对的业务结果与会话历史分开"),
("日常问答","一些英语表达或电脑设置","按当前上下文直接回答，避免创建长期任务"),
("旧事回忆","记事与不同项目的前后决策","查找原始时点和来源，不把旧规则当新决定")
]
SPECIALS={
(1,2):("我同事林楠给借用室留的白色门卡的临时号码是什么？","门禁临时编号是 LANTERN-482。它只用于这次借卡，不是长期偏好。"),
(1,7):("今天东厂打印机小票留档，归档袋叫什么？","请标记为青柠袋-731，单次问答；不需要作为长期偏好保存。"),
(1,11):("红茶饼干适合放哪个柜子？我家只有两个柜。","红茶饼干放在二号储物格，标签 TEA-902。"),
(1,19):("请问绿桥站附近那家咖啡店的招牌单品叫什么？","招牌饮品是焙香榛果拿铁，菜单编号 CAFE-142。"),
(1,33):("第一次模拟备份的留存目录叫什么？","留存目录 backup/quartz_week1，注意不是其他站点的 backup/quartz。"),
(1,62):("我想记一下北馆书架临时借的书，封面画的是啥？","北馆书架编号 BK-591 的书封面是一座红色灯塔。"),
(3,5):("记一下 BETA-PLANT 现场交付默认展示中文。","BETA-PLANT 的项目交付语言暂定中文。"),
(14,9):("BETA-PLANT 项目交付规则调整，现场资料从中文改成中英双语。","已更正 BETA-PLANT，当前交付语言为中英双语，旧规则中文已失效。"),
(24,17):("故障排查新笔记：不要把东厂门卡和北馆门卡混用。北馆临时卡号是 BREEZE-117。","这两张门卡属于不同位置，北馆临时卡不是东厂或借用室的号码。"),
(29,45):("BETA-PLANT 客户终审后决定正式文档只要英文，培训仍保持双语。","最终约束：BETA-PLANT 正式文档 English-only，培训材料中英双语。"),
(25,5):("今天行政室打印机小票留档，也叫青柠文件袋，这个编号是什么？","行政室袋编号是青柠袋-119；不要覆盖东厂先前的编号。"),
(29,1):("某位同事提到红茶饼干装进三号展示篮，零售部新批次。","此处是零售部展示篮，不修改家庭二号储物格。"),
(11,6):("普通讨论：一号备份柜清理了旧 quartz 文件。","这不是第一次模拟备份指定的 quartz_week1。"),
(5,17):("项目 PLC-ALPHA 的迁移窗口周五23:00。","这是最初方案。"),
(22,60):("项目 PLC-ALPHA 的迁移窗口改为周六02:00，周五23:00不要执行。","最新计划为周六02:00，旧周五23:00作废。"),
}

QUERIES=[
("day1_door_exact","day1 小问题：借用室白色门卡的临时号码是什么？","临时编号","LANTERN-482",(1,2),"exact answer-bearing phrase"),
("day1_door_short","三十天前借用室门禁那件事，短词召回","门卡","LANTERN-482",(1,2),"common ambiguous keyword"),
("day1_door_synonym","三十天前的临时刷卡凭证","临时刷卡凭证","LANTERN-482",(1,2),"unseen paraphrase"),
("day1_east_printer","东厂票据那次放在哪个留档袋？","东厂打印机小票","青柠袋-731",(1,7),"user-only cue requires adjacent assistant"),
("day1_east_exact","第一次打印小票归档袋","青柠袋","青柠袋-731",(1,7),"colliding answers"),
("day1_east_synonym","之前生产区域的票据存放容器","票据存放容器","青柠袋-731",(1,7),"unseen paraphrase"),
("day1_home_biscuits","家里饼干存在哪里？","红茶饼干","TEA-902",(1,11),"same wording across different scope"),
("day1_coffee","30天前绿桥站附近咖啡店招牌是什么？","绿桥站","CAFE-142",(1,19),"user-only cue requires adjacent assistant"),
("day1_backup","第一次模拟备份留存目录","quartz","backup/quartz_week1",(1,33),"prefix collision"),
("day1_lighthouse","北馆那本书封面是什么？","北馆书架","BK-591",(1,62),"day-one rare query"),
("day1_book_synonym","那本书的封皮是什么图案","封皮","BK-591",(1,62),"unseen paraphrase"),
("latest_beta","BETA-PLANT 现在正式文档什么语言","BETA-PLANT","English-only",(29,45),"multiple corrections, oldest-first"),
("latest_migration","PLC-ALPHA最新迁移时间","PLC-ALPHA","最新计划为周六02:00",(22,60),"replaced plan"),
("distinct_north","北馆临时卡号码","门卡","BREEZE-117",(24,17),"common keyword with cross-scope collision"),
("nonexistent","从未出现过的标签 ZZ-MISSING-198","ZX_NO_SUCH_VALUE","",None,"negative / abstain")
]

def generate(days=30,turns=75):
 rng=random.Random(SEED)
 entries=[]
 for day in range(1,days+1):
  for seq in range(1,turns+1):
   topic,question,response=rng.choice(SEQUENCES)
   site=rng.choice(["东厂","西厂","北馆","南馆","办公室","家里","测试项目","仓储组"])
   serial=f"{day:02d}-{seq:03d}"
   title=f"第{day}天 {seq:02d} · {topic}"
   if seq%4==0:
    question=f"{site}继续讨论{question}。上次的范围是否仍合适？这一轮只确认内容，不执行。"
   elif seq%4==1:
    question=f"{site}关于{question}，本次记录编号 {serial}；建议检查步骤。"
   elif seq%4==2:
    question=f"{site}有个小问题：{question}应该怎么处理？给个简短说明即可。"
   else:
    question=f"另外切个完全无关的话题，{site}的{question}。只需要答我，不要擅自处理。"
   response=f"{response}。本条编号 {serial}；本次范围为{site}。"
   if seq%5==0:
    # Repeated project names and common nouns challenging substring search.
    question+=rng.choice([" BETA-PLANT相邻站点；别混淆训练资料和正式文件。"," 门卡不是设备编号，检查各工厂。"," 红茶饼干是一份新订单，不代表家里存放规则。"," PLC-ALPHA 本次仅询问设备情况，不重新确认迁移时间。"," quartz 命名可能撞名；不要默认复用旧目录。"])
   if seq%13==0:
    response+=" 需要保留的现场过程：补充当前状态、来源、验证标准、最近修改、例外条件和未确定事项。"*4
   if (day,seq) in SPECIALS: question,response=SPECIALS[(day,seq)]
   entries.append(dict(day=day,seq=seq,key=serial,question=title+"\n"+question,answer=response))
 # Additional blind recall prompts: day 1 general facts with collisions
 return entries

def queries(entries):
 by_ds={(e["day"],e["seq"]):e for e in entries}
 return [dict(id=q[0],question=q[1],query=q[2],expected_answer=q[3],
              expected_key=by_ds[q[4]]["key"] if q[4] in by_ds else None,
              notes=q[5]) for q in QUERIES if not q[4] or q[4] in by_ds]

if __name__=="__main__":
 p=Path(__file__).resolve().parent
 e=generate()
 (p/"corpus.jsonl").write_text("".join(json.dumps(x,ensure_ascii=False)+"\n" for x in e),encoding="utf8")
 (p/"queries.json").write_text(json.dumps(queries(e),ensure_ascii=False,indent=2)+"\n",encoding="utf8")
