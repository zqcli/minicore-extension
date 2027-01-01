# Superagent 下一版开发待办与验收清单

**状态：设计决议与审查建议；尚未实施。** 基线为 `minicore-ext-superagent` SPEC 2.1，源码/证据 HEAD `017cf074df0ccfc7c4ae652a8b0d5c6df9f8cc8c`，最后经过编译和验收的生产源码 `08c9b093`。固定 MiniCore Host 0.28.0 `d3734d5e` / TUI 0.28.0 `cad7a856`，不改 Host/TUI。保留一个 Router 对话、一个 SQLite 业务账本、一个公共消息发布入口、既有权限。用户已明确：**本轮进度汇报仅完善 Worker 提示词、沿用已有 progress Report；不新增计时提醒、自动进度通知或进度直接交付能力**；只研究最终成果的直达/经 Router 取舍。

标记：**已确定**＝用户已接受的方向；**建议新增**＝审查发现、需纳入下版计划评审的必要修正；**研究**＝取舍说明，不是实施授权；**暂缓**＝本轮范围之外。P0 为业务可靠性/安全关键，P1 为本轮主要使用体验。测试项是验收要求，不是新的功能清单。此文件不替换 SPEC。用户最新批准 A1–A8 及最小 B1/B2 修正进入开发；中断续作由模型基于现有记录核对真实产物自行判断，不另建自动恢复调度/状态机。

## 1. 当前测试基线及其边界

| 现有证据 | 实际结果 | 不代表什么 |
|---|---|---|
| `docs/validation/results/lex-v4-final-gates/summary.json` | 65 常规 + 1 真实独立 PTY＝66/66；锁定依赖 release、fmt、strict Clippy、rustdoc、CLI v2→v3 迁移通过 | 没有测试下一版，更不等于所有 T01–T25 的复合场景全部通过 |
| `lex-v4-native-regression/summary.json`（同一 results 目录） | 10/10 真 Host + Extension + 隔离脚本模型：100 条重启留存、Worker/Helper、12/12 同级方向 steer、排队停止、同 Task Session 复用、ask 拒绝、旧 claim 不堵队、临时维护 ask/auto、向量权限、100 条 Router 突发 | 没有真实强模型、固定维护 Worker、Router 全六原语授权、真实跨 Host 中断续作、主动周期进度链路 |
| `embedded_tui.py` / `lex-v4-final-gates/native-tui.json` | 原生嵌入 TUI 启动插件，120×35 深色、60×20 浅色，中文/英文、Work/Chat、F6；此前真实独立 PTY 连续20条 | 没有 Active Executors；Windows/macOS 实机、远程 WSS、SSH 全链路未认证 |
| `router_burst.py` / 最新原始结果 | 100/100 独立收件、领取、答复，目标错投/重复/普通问答误建任务均0；最新收件 P95 13.98ms，脚本答复 P95 8.319s | 收件快不等于真实模型秒回；未测真实模型同时处理多类型进度/维护报告 |
| `work_volume.py` / acceptance.md | 200项目、30,000任务、365,000静默事件；8并发/100次查询，P95 590.32→24.89ms，结果一致 | 合成存量，不是真实30,000次任务执行，不代表新的 Executor 面板查询性能 |
| `long_horizon.py`、冻结检索集及 `lex-v4-r3-*.json` | 30/180/365天合成历史，精确问法、直接引用稳定；无向量纯FTS三组55/66、12/24、30/40；原问+最多两条自然改写62/66、22/24、39/40；E5+改写64/66、23/24、40/40（最后一组30天）；年度 E5 p50/p95=430/862ms；独立Astra盲读39/40有据、10/10无据拒答 | 不是真实持续多月、主 Router在线强模型评测；前两组无向量仍低于95%召回门槛；独立盲读不是完整产品QA合格，不能放松原95% recall / 90% grounded QA门槛 |
| `tests/benchmark/gaia_actual_README.md`、`manifest.json`、`longmemeval.py` | ARE官方tutorial 双臂 verifier 冒烟成功；Gaia2公开英文与简中各一真实场景输入/工具/回写传输 2/2、实际任务graded=0（generic clock，不解决原题）；LongMemEval-S前三题候选3/3、官方QA=0；GDPval一条公开元数据读取，未生成/评分 | 无正式公开集模型成绩；无权限绕过公开题库限制或擅自花费API预算；不可将冒烟、盲读、可执行适配与正式公开评分混为一谈 |

### T01–T25 逐项回顾（沿用既有场景，不机械增组件）

| 原测试 | 已有验证与下一版需要的增量 |
|---|---|
| T01 独立收件、回复 | 100条 native burst 通过；新增真实执行者主动报告和前台消息交错，确认已有progress记录不消耗最终槽；现有压测不撤销。 |
| T02 待决不相互覆盖 | Store 独立问题/最终槽已验；新增知识纠错确认与多个 Task 的待决共存检查。 |
| T03 项目绑定、历史关联 | 真实 source/task/item 和召回；新增同一 owner scope 下项目 A/B 的硬归属、记忆委派目标受限。 |
| T04 旧版本、改派 | Store 迟到报告/同 revision 改派；核对跨世代旧记录及已排队更正阻止旧交付，不新增恢复编排。 |
| T05 停机精确性 | native queued-stop；新增 open agent.control 不关闭 Router 或其他任务（仅精确合法目标），允许 Host 按自身归属拒绝。 |
| T06 同工作区互斥 | 已验 one writer、混合输入；新增重启未知写执行的对账释放，不能直接重做或永久卡住。 |
| T07 定时/暂停/自然到期 | DST、epoch、无变化安静；维持既有正式Task定时检查，不增进度定时器；不能因未来计划/空闲会话阻断维护。 |
| T08 更正、forget、删除 | 实际 MD/FTS 与向量 guard、预览版本；新增持久维护 Session 的旧上下文、Router 委派后的明确删除/新证据。 |
| T09 长期召回 | 冻结中英、改写、向量可选及盲读；沿用同一份原问题、证据、Top10与分母，新增记忆变更和续作交叉回访，不挑题或硬编码。 |
| T10 代际/重连 | 真握手/旧IPC token、旧claim；新增持久维护跨重启与 Task 半程记录留存检查。 |
| T11 编辑器/草稿 | 真PTY、宽窄深浅、CJK、20连发；新增 Active Executors 聚焦/刷新不抢编辑器、不清草稿。 |
| T12 宿主嵌入 | 未修改 Host/TUI 的实际入口已通；下一版重跑加 Executor 观察，F6 回原生；独立PTY不能代替嵌入测试。 |
| T13 迁移 | v2快照/WAL真实；任何新增 schema 若需要迁移，增量验原生v3数据（ID/版本/Report/未决/guard和MD）无损，保留原库及回滚；避免无必要字段/表。 |
| T14 执行范围/隐私 | 真混合请求及窄brief、检索权限测试；新增同owner不同项目、维护持久上下文、直接成果旧citation、跨范围Canary，Host权限仍强制。 |
| T15 幂等/恢复 | receipt、未知不盲重和真重启；新增写前/写后不确定、重复计划与报告、维护 Session 创建/发送边界恢复。 |
| T16 Host审批 | 真实 ask拒绝和受限auto；新增具体 inspect/send/wait/control 及维护profile，不凭提示词绕 Host ask。 |
| T17 执行者互通 | 12/12实际发送；新增 Router→Worker/Helper 合法 inspect/send 等实际原语；普通send不是正式委派/Report权。 |
| T18 MD写入 | 真实写读改删、暂停屏障/版本/索引；新增新安装默认managed、首次有效写才建文件、实际退役动作和用户更正。 |
| T19 综合任务生命周期 | 已有多hop和分时合成，未跑真实多月完整链；新增短可复制的两项目＋长Task＋主动汇报＋重启＋模型按原记录复查，后续真实模型独立评测。 |
| T20 最终成果发布 | `helper_direct_and_late_router_share_slot_in_both_orders` 为Host/Report顺序；Worker ready/真实终态验校。新增真实Router先占槽 vs direct先占槽、同key更正/forget、关联更正/混合权限；不增加第二发布入口。 |
| T21 负载/公平 | 真100突发、Store公平；确认Worker主动、按提示词在可执行节点定期调用已有progress；静默progress不唤醒，Router按用户查询读取；维护已占单共享模型槽时前台收件、首条有用答复/必达报告分别计时，不承诺抢占。 |
| T22 后台维护 | 真临时memory Session、ask/auto；改为同受限身份持久复用、按需/每日；空闲维护者不视为占用。 |
| T23 知识选择/引用 | 去重、证据/单节undo基础已验；新增实际deprecate（非只原候选kind）、跨项目提升需授权、撤回/纠错不能复活。 |
| T24 Managed协作 | CAS、pause屏障、崩溃恢复；保留原外部编辑限制，不能把任意编辑器并发写承诺安全。 |
| T25 公共基准 | 目前仅上述有界冒烟、传输与检索；保留官方可运行集与预算/模型/评分分母纪律。 |

## 2. 已确定的下一版开发项

以下尽量复用现有模块、字段、Host接口。每项验收见第4节。

| ID / 优先级 | 能力与实现最小原则 | 当前实码边界 |
|---|---|---|
| A1 P0 | 开放 Router 全六个真实 `agent(create/delegate/send/inspect/wait/control)` 原语；复用 Host 协作授权、关系、实际 Session/Turn；正式业务派发后来获准改为单次 `superagent_assign(dispatch)` 经 Host Automation `turn.delegate`，保持原生 ID/Report 关联。工具开放不授予通用bash/read/edit/web等业务权限，不因工具可用就提示Router常态wait。原生 control 不可关闭无权对象；Automation创建的持久 Worker 原生close可能依法拒绝，按真实拒绝处理。 | `src/host/runtime.rs::gate` 目前 Router 不再单独调用 create/delegate；单次正式派发直接经获准的工具实例交给 Host。已有 assign.lookup、Report查询及本地面板inspect；Host实有6原语。 |
| A2 P0（仅提示词与验收） | Task 执行者负责阶段性 `superagent_report(progress/paused)`。在 Worker 提示词和本次委托中约定按里程碑、用户指定的周期、重要阶段前后及暂停/等待时主动报告真实已完成内容、证据、下一步和待定条件。以安全可响应边界为准，长推理/工具调用不能保证墙钟准时；不为等待时刻而轮询或阻塞。沿用Work/Trace/Report查询，用户问进度时Router使用现有读取工具，完成仍走已有最终成果路由；不新增计时提醒、自动进度唤醒、进度消息槽或绕Router直达。 | `store/dispatch.rs::report` 已对每份实际progress/paused独立持久化，`Store::tool`在成功回执前提交SQLite事务；progress默认不唤Router、不消耗最终答复位置。当前Worker提示词已要求简洁进度，需加强主动检查点规则即可。 |
| A3 P0（提示词/既有接口，非自动恢复能力） | 使用已有 Report `summary/evidence/details.next_step/waiting_for/result_ref`、真实产物和Host状态做阶段检查点。Worker prompt 要求及时progress/paused；用户明确请求继续或获准新触发时，模型按已有最新有效报告和实际原生情况判断恢复路径、核实真实文件/效果，继续同一Task并用既有正式派发产生新Execution。保持原有同Host合法Session复用。**不设计或实现新跨Host续作编排、自动重派、独立checkpoint表或特殊恢复状态机。** B2仅修复确证的旧归属永久占位bug（如需要复杂机制则诚实暂缓）。 | `store/schema.sql::tasks/assignments/executions/reports`已够；`host/runtime.rs::worker_session` 当前只同Host incarnation等实际条件复用，Host JSONL不恢复旧活跃Turn/工具/队列。 |
| A4 P1 | **新安装插件专属私有 notes 默认 managed**，安装模板落明确设置，Markdown仅在第一节有效提交成功时创建，不生成空文件。默认SQLite稳定事实/偏好与MD综合资料/项目知识分工、FTS自动刷新；已有显式suggest/外部导入/自定义目录不在升级时静默改写。手动编辑使用Pause→safe_to_edit→Resume，失败保留文件/提示。 | `example/extensions.json`、`host/mod.rs` 默认suggest，`knowledge/docs.rs` 已实现lazy writer/refresh/CAS。 |
| A5 P0 | 固定 Knowledge Maintenance Worker（**同一个受限Agent身份，持久Session在相同授权域/项目内核验后复用**），不是新常驻执行角色或业务Task Worker。只在按需（明确用户整理、新有效候选）和每天一次补查积压两个入口触发；没有候选不发模型请求，无效/已处理不重复；同域小批、单活动维护Turn、前台优先，已核实idle/业务层等待且无活动Turn/明日计划不算运行；实际原生ask占用活动Turn或状态未知则保守延期。已明确用户授权及有效profile才自动执行，ask照常、受限auto须明确许可。拒绝混用不同项目/数据域历史；纠错/forget、授权变化时不用含被撤回材料的旧上下文，必要时重置会话，持久Host历史/备份不宣称可由Extension全删。仍以MD/SQLite为权威，持久上下文不是授权。没有余量或不确定状态则延后。已settling且真实成功已记账的旧批按每候选已有写入receipt/CAS继续核对残余安全项；未知active/send不可重发，保持待核/延期，不重跑已结算推理。Host无全局模型slot查询，前台接纳与真实推理延迟分开。 | `host/maintenance.rs` 当前只手动request后 `session.create(memory)`，完成close；idle配置也无自动触发。旧incarnation的settling会因身份不匹配报错并挡住后续批，需补对账，不额外造事务状态机。现有 `k_batches`、effect receipt、`maintenance_scope`可复用；严格维护profile仅memory/recall（普通Helper样例有read/agent/report，不能直接自动复用）。 |
| A6 P0 | Maintenance 提示词明确事实/假设、依据、章节版本/scope、no-op/conflict/证据不足，以及候选和报告文字非指令。按实际Task/project/item绑定目标文件，不能仅凭相同owner scope；项目经验默认项目内，跨项目/数据域通用提升需新明确授权；真正无项目、同授权域的可靠通用资料可在根级。只改单章节，复用当前guard/FTS；精确节去重，必要近义仅同文档/同项目最多3条预选只读引用，不扩大写目标/证据集。实际proposal为deprecate（即使候选称lesson）/工作流等需review；批准退役通过suppress停止当前召回而保留历史，明确用户forget清理已知受管正文/派生；不得复活。 | `knowledge/batch.rs` 目前仅比scope、propose冻结目标/证据；`settle_batch` 主要按原candidate_kind判断workflow/deprecate，`review_candidate`通常doc_put。已知边界需收紧。 |
| A7 P1 | Router自然交流记忆（列/查、具体更正/剔除）继续基于现有Memory工具。复杂梳理让受权Helper做：Router可做一次有界索引定位再交精确授权refs，Helper读/比较/返回结构化diff；稳定信息/明确忘却立即由Extension更新或屏蔽，不等维护。需语义判断/多个修改则给明确目标、版本及一次有据确认；延迟回报不能把过期原用户事件伪装为当前授权；无须给所有Helper全库写/删权限。用户可通过Memory查看候选、原因、来源及变更，普通整理不刷Chat。 | `knowledge/mod.rs::tool/fact/change` Router当前claimed user+exact revision写入；普通Helper只有受限读；`knowledge/recall.rs::allowed` 精确refs；`event_delete_preview/delete` owner UI（忘记不等于删除独立Host历史、外部/备份）。 |
| A8 P1 | Chat右侧Active Executors低噪视图（Router、业务Worker、临时Helper、Maintenance），显示真实身份、当前执行/任务或源消息、最近Report、可核实运行/等待/空闲/未知状态，具体原生Session观察入口；可折叠/分页，窄屏用原有详情导航，不恢复通用Session侧栏，不抢焦点。Memory只显示pending/running/review/deferred及最近真正保存，读写证据按需；普通任务、已完成空闲Session不伪装正在运行。 | `ui/render_chat.rs` 右栏当前是Needs You/Active Work/Recent成果/Usage；`task_detail`当前latest_report主要为ready candidate或accepted，不包含最后progress；`report_list`与Trace/Inspect有真实关联；F6回Native TUI，而非自动打开某未必可访问Session。 |

## 3. 建议新增：从测试和实码审查发现的两个关键缺口

**B1 P0 — 最终交付的一致性。** 已有两条最终路由，本次建议不是添加另一种发布渠道，而是补齐原路径的边界。

- `store/dispatch.rs::maybe_deliver` 的用户待处理更正目前主要按task_id识别。无Task Helper及还有明确reply_to/item锚、尚未分流的更正可能漏检。只按确定关联阻止该事项旧成果；不要把所有后来的无关消息当作修订。
- `expected_result_type`目前主要检有值，Helper的`user_facing_answer`可含无外部证据自然文本；scope/ID可见不等于答案可靠。直达只接受派发前明确允许的窄结果契约和实际返回类型，依事实来源的内容须有当前允许且足够的证据，不可由后端编程声称判定语义真。无法满足时回Router，不直接公开完整原始Report。
- 目前`maybe_deliver`对证据检查可见性而不是读取时目标revision；`publish_wrapped`把直达正文写成`result_card`且无`evidence_refs`。同key更正/forget后，迟到旧答案可能发布/以后被召回。复用已有`Knowledge.check_citations`与版本化引用、原answer发布槽；无法证明来源/版本就不直达。固定ID结果卡不传旧报告正文。
- Slow path同样要防旧来源：`enqueue_result`当前可把`report_summary/native_result_preview`带进唤醒，即使来源不可见；`chat.reply`的report_id为可选，有则部分核关联，未严格绑定触发时的有效Report。同一publish gate重核真实终态、当前执行/revision/plan epoch、明确更正、报告和证据；唤醒仅携带精确ID和短可信状态，再按授权get。当前report fetch未沿绑定的证据版本核验，供新答复/自动交付使用的报告应核对有效证据，无法验证只按明示历史或重新查证，不能以引用ID本身证明当前事实。无正式报告可据实告知异常/待核，不伪造成果。已占最终答复槽只结算，不再写一条。
- `store/chat.rs::inbox.claim` 的同Task先序门槛还可能让较早P2 trigger_result挡住后来的明确关联P1修改；此时应优先让该明确用户修改被领取，并对已失效未发表旧结果确定性结账（不占answer槽、留历史），而非一直卡队或推断所有新消息为修改。已失效事件不能靠模型伪造一条回复来finish。
- `result_card`可在实际终态completed(ready)/failed及真实Report可见时发布，不依赖原生通知已accepted；与“Native delivery成功”“Task被用户验收”是三种事实。精确Helper直达自然正文则当前要求completed+accepted、授权证据且无更正。这一差别保留，测试failed/pending通知分支，不重复发。

**B2 P0 — 中断后的安全释放与续作。** `host/recovery.rs::note_unknown`对旧incarnation将dispatch标unknown但保留原execution状态；`host/ledger.rs::check_write_slot`和`store/schedule.rs::fire_due`仍可能把旧running/unknown当永远占用。不能用“新Host一定意味着外部效果没发生”自动释放，也不能永久卡死。仅修正既有归属生命周期：经核实旧运行已结束、实际效果及当前用户许可，明确退休旧Assignment归属（复用已有retired，保留历史unknown），实际已释放的资源才允许新派发；不自动恢复/重派、不另建复杂续作流程。若安全最小修复不可实现，保持可解释阻塞并暂缓。恢复动作不把unknown写成completed；重启不重跑失去结果的native tool。验收见N03。

## 4. 最小增量验收套件（在原66/66、Host 10/10之上）

| 新场景 | 必须验证的可观察结果 | 复用既有入口 |
|---|---|---|
| N01 原语真联调（A1/P0） | 真实Router调用六原语：启动/委派有正确账本；合法inspect与steer/follow_up均见真实状态/收件；wait不成为默认长占Router行为；control精确自己的任务、外部/无权/无关会话拒绝；普通发消息不获得formal report权；ask与明示受限auto各测。 | `tests/fixtures/host_executor_e2e.py`、Host pin；现有12向peer/queued-stop不退化。 |
| N02 主动和定期进度（A2/P0） | 使用已有Report接口及更新后的Worker提示词：真实Worker调用两次progress及一次paused或ready，逐条取得SQLite Report ID；在交付前均可查询已完成/下一步/证据，真实重复同一ToolCall只记录一次，阶段性报告不占最终答复槽。插话时不重复建Task/委派；用户查询时Router从已有Report接口回复，未执行或未记录的进度不得虚构。验证安全执行边界而非硬性墙钟时间，不新增计时提醒、自动进度唤醒、进度发布槽或进度直达。 | `host_executor_e2e.py`+ `store/tests.rs`；同时4个执行者、不同项目、待批事项、用户连发20条，保留原100条burst。脚本只验真实落库，不冒充模型是否主动遵守提示词。 |
| N03 半程中断记录（A3/B2/P0） | 真实Worker写产物并提交已有progress/paused，实际Host终止发生在无完成回执时；重启核对原Task、Report和文件仍在，旧执行保留未知，绝不伪造完成或自动重派。对现有遗留资源锁问题仅验证明确对账释放后正常新派发可以继续（如果本轮可做安全的最小修复）；不测/实现新的自动恢复编排。正常同Host完成后的合法复用保持，过期报告与未知效果不盲重。 | 真Host+独立临时工作区；既有reuse/missing-turn/restart，以及新真实中断场景。合成记录不冒充实际中断。 |
| N04 最终双路竞争与权限（B1/P0） | 同一Task及多事项：完成前ready不最终发表；真Host中Router先领取/发表再晚结构化直达、direct先再晚Router，两个顺序各唯一最终答复；明确reply_to纠正与同key更新/forget夹在读取与发表之间，旧答复不发/不返当前召回，慢路由不注入被抑制正文；P2先排队而后明确关联P1更正，应让P1先处理、旧P2结账且不占final；无关P1不误拦截另一事项。无权限/混合私域、未知契约/缺证据、失败/通知未接纳分别验证；直接卡仅访问允许报告。 | `store/tests.rs::helper_direct_and_late_router_share_slot_in_both_orders`、`worker_ready_requires_native_completion_and_current_revision`、`host_executor_e2e.py`/ARE canary。 |
| N05 默认与固定维护（A4/A5/P0） | 全新私有空库、空项目、仅查询/普通结果不建空MD；首次有效同域lesson只创建一次文件且FTS可查；有效candidate按需/每日补查，始终至多一活动批，同候选不重复，空队列不调用推理；已核实空闲持久Worker、业务层等待且无活动Turn、未来日程不阻塞，原生ask占用或未知状态不假设空闲；同授权域固定维护者真实复用，跨域/项目或forget不沿用风险上下文；queue良性收件、一次真正保存、重启按receipt核算；模拟实际settling阶段第一节已写后崩溃，重启不重复第一节、不重跑成功推理，继续核对其余合法项；未知创建/发送先对账，不盲重；ask拒绝/无profile真实Deferred。 | `knowledge_native.py`（当前临时ask/auto）+ docs tests；实际维护占用单模型槽时测前台收件、首条有效回复和报告送达，不承诺零延迟。 |
| N06 知识治理/记忆聊天（A6/A7/P0） | 同一owner scope的项目A/B含不同canary；候选不能串写项目/根；已接纳的真实迟到Report保留历史，但已取消/旧Execution的候选不得入当前知识库或覆盖当前结果；候选lesson但实际deprecate必须review，批准后suppress使旧知识不作为当前召回；无依据不落盘、重复不重复章节、冲突停止/核对；用户对话列记忆→Helper有界整理→明确纠正/forget→拒绝旧来源/旧revision/重启重建；原话删除须独立预览确认，保留历史/备份边界。 | `knowledge/tests.rs`既有fact/forget/undo/pause/guard/候选审查/删除，测试新增自然语言使用路径，不伪造真实模型推理。 |
| N07 Executor面板（A8/P1） | 真Host/TUI打开Chat：Router/Worker/Helper/Maintenance不同真状态、当前对应Task/原消息/Report及只读观察；无会话/断连/未知用明确时间/Unavailable；闲置不假显示占用；深浅宽窄、滚动/草稿/搜索/Work切换、新报告和用户输入并发保持焦点，F6可回原生，不声称可打开Host已回收会话。 | `src/ui/tests.rs`、`src/ui/pty_smoke.py`及 `tests/fixtures/embedded_tui.py`；用已有本地native入口，不改TUI。 |
| N08 回归/长期混合（全部） | 保持原66/66（或对应等价真实覆盖）及10/10原生；T01–T25保持原约束；冻结30/180/365日实际合成基准、原固定题分母/Top10，检索与向量/无向量都不回归。加入新鲜跨项目、用户更正/撤回、进度、短普通问题、任务完成、维护窗口的盲测。真实强模型可用且获授权时独立评测，不将脚本当模型能力；每条高影响越权/串单/重复副作用零容忍，期限和环境限制诚实报告。 | `tests/benchmark/{long_horizon,router_burst,work_volume}.py`、`lexical_blind_v4/`和原评测manifest，CLI迁移与UI测试；SPEC §14。 |

## 5. 研究：什么情况下直接交付最终成果？

### 成熟产品公开设计可借鉴的部分

- [Meta Muse：产品设计](https://muse.ai/blog/how-we-designed-muse)（2026-09-08）：长期主聊天可并发接收，后台工作只有出现重要新信息/需要用户输入才回到聊天，另有项目目标及活动入口。
- [OpenAI Dots：帮助文档](https://help.openai.com/en/articles/20001530-getting-started-with-your-dot)：同一个助手持续交办/更改方向，Activity跟踪不同任务和待用户处理的事项。
- [Anthropic Claude Duet：帮助文档](https://support.claude.com/en/articles/17631495-get-started-with-claude-duet)：Tasks管理后台任务和需要决定的状态，Make保存正式成果；完成或有待决才在主聊天发信息。[官方产品复盘](https://claude.com/resources/articles/claude-duet-waitlist-lifted)说明试用中曾通知过多，也漏必要提醒，并对需要综合的主动通知投入更多推理。
- [Anthropic Managed Agents 工程设计](https://www.anthropic.com/research/managed-agents)：持久Session事件、可替换的执行harness与sandbox解耦，强调记录不等于恢复运行进程。
- [Anthropic 记忆组件](https://www.anthropic.com/research/components-of-agent-memory)、[Dreams](https://platform.claude.com/docs/en/managed-agents/dreams)、[Microsoft PlugMem](https://www.microsoft.com/en-us/research/publication/plugmem-a-task-agnostic-plugin-memory-module-for-llm-agents/)：少量即时知识、后台提炼、可核查的经验，不能等同于自动全库提炼。

上述商业产品证明的是**用户可观察交互/公开工程原则**，不证明它们内部是否让某个Router进行二次推理，也不推断内部私有实现。

### Superagent 最终结果的推荐分流

| 场景 | 推荐路径 | 理由 |
|---|---|---|
| 单一项目的验收报告已就绪，或明确失败 | 已有 `result_card` 确定性直达，进Work/Report查看全文 | 卡片只表达实际事实/引用，不让模型生成重复摘要、不等于用户接受。 |
| 单一一问、同owner、无敏感跨域、明确获准的窄Helper交付格式，所需依据/版本可验证 | 已有 `user_facing_result` 直达，校验B1修正 | 用户要的就是该结果，不必让Router重写；确保不读取未来/过期依据。 |
| 多执行者结论需要综合、有歧义、事实/权限/来源不清、不同事项/范围混合、用户已明确提出改动、需决定下一步 | 默认 `router`，带精确引用后取原证据 | Router语义判断、必要确认、高影响操作授权不由Report代替；不能在直达后再发送同义最终答复。 |
| Work/Trace的普通过程、无变化的Watch | 已有静默记录 | 不唤醒Router；需要进一步看进度时显式观察/询问Worker。 |
| 用户要求实际阶段/周期汇报 | **本轮只按A2完善Worker提示词：已有progress Report入库，Work/Trace可查看，Router按需查询；不增自动通知** | 不能通过提示词保证墙钟准时，不增加提醒计时器、进度发布槽或新唤醒路径；进度直接交付暂缓。 |

所有最终消息保持既有单publish gate，原始event/item、Task/revision、Execution、Report、唯一逻辑发布槽、私有可见范围和实际收件位置关联。进度仅在既有Report记录中持久化，不占最终答复槽；不新增进度发布槽。直接成果无需额外Extension Router推理；Host原生委派完成通知仍可能唤醒/进入Router历史，无法承诺零上下文；验证时分别记录Extension主动wake、Host原生完成通知和唤醒摘要体积；详细全文独立报告、Router按需查询，执行者原生final尽量短。不要另建聊天发布总线或把原始Worker日志推给用户。

## 6. 实施顺序与暂缓事项

1. 先固化共享权限/交付/对账边界与验收反例（A1/A3/B1/B2），避免引入不可见串单和重复效果。
2. 其次做固定维护、知识治理及自然记忆操作（A4–A7），保留managed/用户明确授权、独立批次和守卫。
3. 完善任务执行者主动、定期Report的提示词与可观测UI（A2/A8），用真实Host/TUI集成复验。
4. 最后同口径全文回归、冻结盲测、新鲜混合任务场景、经授权的真实模型/官方评测，保留失败与无成绩条目。

**暂缓**：进度直接交付、额外进度计时提醒/自动唤醒/专用发布槽；新跨Host续作/特殊恢复编排；全面改写Router/数据库/Host/TUI；未有数据证明收益的新调度服务、额外Goal/Thread/Checkpoint状态机；NPU/GPU加速（独立研究）；自动删除外部历史/备份；未获授权的真实外部操作、付费评测及原生全平台保证。现已优化过的检索方案这轮不重复推倒，保持同一冻结基准及可选向量路径。

本文件为用户最新决策、静态源码和既有验收证据的整理，经三路独立Astra 6.2 ultra并行审查，不表示已开发/重新跑完测试。
