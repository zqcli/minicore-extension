# MiniCore Superagent 下一版研发与验收报告

## 结论

本地实现基于 SPEC 2.1、原生产 `017cf07` 与最新已批准的 A1–A8 / B1–B2，包名、Extension ID 和版本保持 `minicore-ext-superagent` / `superagent` / 0.28.0。固定原生 Host `d3734d5e`、TUI `cad7a856`，没有修改宿主、没有远端推送。最终 Linux release 的 SHA-256 为 `485cb43641e06add60ffef2210aafd687e70138cc225b5f6066ff2f93f70d89a`。开发及源码可恢复包保留每个本地提交。新增需求是开发和行为级验收，正式强模型／公开评测集完整评分仍是独立发布门槛，不能用脚本结果替代。

## 1. 这版真正修改了什么

| 能力 | 当前实现 | 提示词还是代码 |
|---|---|---|
| A1 Router 协作 | 原生 Agent 六项 create/delegate/inspect/send/wait/control 全开放给合规当前 Router。正式派发先准备精确账本关联再调用 Host，保留原生授权和父子/作用域；不开放 Router Bash/文件业务工具。| 复用 Host + 最小授权门禁、提示词 |
| A2 Progress | Worker 在真实阶段、用户约定的周期可执行节点、暂停前、长步骤前后，主动使用既有 progress/paused Report；写明实际证据及 next_step，报告成功即 SQLite 持久。普通进度不唤醒、不占 final、不公开新通知。| 提示词；原有 API，无新 timer |
| A3 中断继续 | 已提交阶段报告、Task/Assignment/Execution、宿主历史及实际产物仍为依据。重启不自动重派、不伪造成功。用户要求继续时模型核查真实效果，再按同 Task 的现有正式委派产生新 Execution。| 提示词和既有接口，无新恢复/Checkpoint 表 |
| A4 Markdown | 新安装示例显式 managed，首次真实有效节写入才创建 Markdown，不预建空文件。已存在自定义目录、旧未声明 mode 或显式 suggest 不自动接管。| 配置、既有作者写入器 |
| A5 固定维护 Worker | 专用受限 Agent，按需且每日补查；有候选才执行，一个活动批；前台优先，不把空闲持久 Worker/未来任务视为正在运行。同项目、有效 scope/epoch、Host 真实身份和状态才复用持久 Session；纠正/forget/域变化、过时原生结果拒用旧上下文。 | 简化调度、现有 native API、知识批次小量元数据与提示词 |
| A6 知识治理 | 项目经验严格绑定实际 Project/Task；公共 owner scope 不能越项目。候选先有实际已完成报告和可验证来源，维护提议 diff，无依据拒绝；废止需明确复核，停止当前召回但保留历史，forget 有独立的明确保护；旧引用/旧批次/被撤回提案不会重新成为当前知识。 | scope/revision/证据/guard + 提示词 |
| A7 记忆交流 | 用户可自然交流列、查、纠正、剔除；Router 可令普通 Helper 受限检索、梳理、比较。确切一次性 mutation 对象可随受权原生 brief 交给 Helper，作用域、原用户事件、目标、值、版本、真实会话和 Turn 全部精确核对；旧用户撤回后不能写，不能自行 restore 或全库改。明确的纠正/forget 直接屏蔽，不等后台分析。 | 复用原 Memory + 小量精确合同/门禁、提示词 |
| A8 可观测 | Chat 右侧 Active Executors、Ctrl+E 或 `/executors`；查看真实执行者、当前 Task/来源、最近 Report、原生 Session 身份、实际待定/未知信息。F6 回宿主；Memory 摘要列 pending/review、维护状态、最近真正修改来源。 | UI 真实投影，不设第二状态机 |
| B1 最终路由 | 继续复用现有同一 final 槽；可证明的窄 Helper 文本契约或固定 result_card 可直达，其余经 Router。必须有当前授权来源/版本及精确原始消息归属，明确关联更正先处理。旧/不可用依据不发旧结论，避免重复。 | 统一发布门禁修正，无新增发布器 |
| B2 Unknown | 只在真实旧执行不可确认且经用户明确确认后释放旧 Assignment 的资源占位；保留历史 unknown，不假称已完成或自动重派。 | 既有状态生命周期最小修正 |

## 2. 真实调度与提示词

详见独立文件 [`prompt-contract.md`](prompt-contract.md)，含四份实际角色 instructions 的逐字全文、派发数据模板、Host 真实规则链接及三轮交叉 Grill 取舍。所有关键权限由代码/宿主检查，不依赖模型“听话”。模型实际 provider 请求中的 Host+产品 Role 在端到端测试中核验；配置允许 native `agent` 才会出现 native collaboration protocol，专用 Maintenance 刻意只有 memory/recall，不为凑标签放权。

典型流程：

1. 用户连续发「检查项目 A」「查私人事务」「更新我之前的记忆」：程序独立持久收件，Router 每轮领一个真实事件并用 item ID 区分。同一 Task 关联不重复创建。Router 核对目标、权限、正式 dispatch 的真实回执，派 Worker 项目 A、Helper 私人一次性查询、Helper 受限整理记忆；明确纠正即通过原接口处理，然后结束这一短回合，不常态 wait。
2. 执行者可用 Host 原生 `send/inspect` 独立协作；send 是普通消息，delegate 是正式责任，Report 是真实交付。Worker 定期的 progress/paused 在调用成功前已提交 SQLite；用户用 Work/Trace 或询问 Router 观察。长工具调用/模型排队时无法保证墙钟上准点。原生 notify 即使到得晚，也仅触发 Router 查询实际 inbox；不是自动公共答复。普通阶段报告不推送。
3. 正式完成只按最终合同经唯一 publish gate：例如项目 A 成果卡是 Report 引用，用户可以进去查看，不把 ready 等同于验收；具体窄 Helper 答案有足够版本化来源才原样交付。混合 scope、需综合、旧证据或关联更正经 Router 核对；不为直达另造副本。已发布答案不等于当前知识；缺依据还是不能回答。Host 原生 completion 可能进入 Router 历史，不能承诺零上下文，原生 final 尽量短、全文独立保留。
4. 有实际有效可复用项目候选，维护调度在前台允许后创建或复用专用同域 Session，读取当前授权证据，提 patch/no-op/conflict/deprecate，由 Extension 唯一 writer 根据版本、来源、guard 校验实际写入或提交复核；每天只补查积压。没有候选不推理也不建 MD。结构化事实/偏好在 SQLite，深度知识在 Markdown，索引非事实权威。被纠正事实不再主动召回；明确删除和外部 Host 归档/备份的物理清理是不同事项。
5. Host 中途突然退出：已收到的 Report 在 DB；重启不自动恢复原生进程。模型继续时核对已有报告、历史、工作区和外部效果。实际未发生/未记录的阶段不能伪造。只有明确资源归属可安全释放才允许新 Execution 使用原 Task。

## 3. 实际验收

### 工程质量门槛

最终同一生产源码验证：

- `cargo test --release --locked --offline --all-targets`：**77/77 常规测试**，0失败；1项真实PTY按设计独立运行。真实独立PTY **1/1**（2.69s），合计 **78/78**，旧基线65常规+1PTY＝66/66。新增12项常规测试，不将 native 集成重复混入这个计数。
- `cargo build --release --locked --offline`：实际 Linux x86_64 release 链接成功。`cargo fmt --all -- --check`、strict `cargo clippy --release --locked --offline --all-targets -- -D warnings`、`RUSTDOCFLAGS=-D warnings cargo doc --release --locked --offline --no-deps` 与 `git diff --check` 全部通过。
- 真 CLI `tests/migration/check.py`：真实 v2 WAL 快照迁移到 v3，原库未改、已存在目标拒绝，原消息/任务/报告、1个未知执行及遗忘标记、FTS、外键与结构验证全部通过；已存 v3 冻结合成历史也被实际新版本读取和回归。未直接迁移真实个人库。
- 完整命令/编译测试输出和最终二进制哈希保存在 `docs/validation/results/next-engineering/`。

代码规模（`src/` 中生产 `.rs/.sql` 物理行数，排除 `tests.rs`）：11,729 → 13,639（+1,910，约 +16.3%）。新增围绕 scope/context、精确权限和发布、Active Executors/知识治理；拆分过长文件后最长生产 Rust 文件 578 行。没有新增 Cargo 依赖。完整测试夹具、冻结数据结果及日志独立计数，不计作生产代码。

### 使用真实宿主的验收

- **原有 native 10/10**：最终同一 release 一次完整通过，实际宿主握手/100收件重启、Worker/Helper 分派和双向 send、12 个有向 peer steer 全部真实收取、queued stop 只取消确切 Turn、同 Task 原生 Session 复用、真实 ask 拒绝、旧 claim 不堵队、维护 auto/ask、可选向量权限守卫、100 条高频 Router。证据 `docs/validation/results/next-regression/final-r3-native/summary.json`。
- **新增独立 12/12 + 并行复核 3/3**：最终同一 SHA。在实际 provider 请求中核对相同项目维护 Session 复用、同 owner 异项目不共享上下文；纠正/forget → 重启 → 新模型真实输入无被撤销资料；在途旧提案拒写、首次懒建、外部 suggest 不接管。真实 Helper exact mutation/错误 key/value/scope/revision 拒绝、无合同拒绝；重复原操作只得到原回执。真实 Router 六原语，未授权关闭无关原生会话被拒。真实 SIGKILL 时已经保存的报告证据、next_step、Task 与 Execution 保留，无自动新执行/假 final，其他问题仍可答。五种最终交付竞争/纠正路径、仅一次正确 final；真实双主题 native TUI + embedded Host、Ctrl+E 查看活动 Worker、草稿保留、F6。并行重复六原语/forget/无额外延迟维护 3/3。证据 `docs/validation/results/next-independent/{final,final-concurrent}/summary.json`。
- **真 PTY 范围**：Linux 宽深色120×35、窄浅色64×22 新面板，以及原生120×35/60×20；独立无 Host 的 PTY 双主题验收仍通过。Windows/macOS 真实设备及远程 WSS 未测试。
- **真实压力 vs 质量**：这里 Host/TUI/Extension/SQLite/MD 是真正执行；推理调度边界使用隔离 loopback scripted provider，不是自主强模型判断、更不是官方考试得分。

### 真实失败及修复（不把失败记录覆盖成成功）

1. 原候选高强度无延迟维护一进入实际工具就被拒绝，原因是异步 message.bound 投影还没处理。`a2099a3` 根据原生授权 `session.history.read` 的精确 Turn/Input/Automation 证据校验并绑定；不是猜测执行 ID 或延迟脚本伪造通过。最终无额外延迟完整通过。
2. 中间 release 在并行编译/检索/验收下偶发观察流 resync 临时拒绝已获原生授权的 callback；旧 native 一次8/10、独立一次9/12。低争用复查都通过；`aebe6a7` 复用原有 Host live root session/binding/permission 验证，观察缓存未 ready 时对实际 callback 一次真实验证，仍需要通过原授权/精确业务门禁，不置全局 ready、不自动重发。最终同 SHA10/10、12/12、并行3/3。新修复不保证任意未来负载故障不会发生。
3. 原生 fixture 在 stock Host force shutdown 可能先于回执关闭 stdout；只有 actual exit=0 且精确 EOF 时承认成功，任意其它错误照样失败。原日志保留。
4. Clippy、模块拆分编译诊断也按真实检查修正；未因失败降低权限或取消断言。

### 冻结检索/性能回归（非新增检索算法）

| 原冻结集 / 实际合成历史 | 纯 FTS | FTS + 原冻结自然查询改写 | E5 + 同一改写 |
|---|---:|---:|---:|
| 原66题，30/180/365天，6,076/36,076/73,076来源 | 55/66 (83.33%) 各档 | 62/66 (93.94%) 各档 | 64/66 (96.97%) 各档 |
| 独立 cold24（30天） | 12/24 (50.00%) | 22/24 (91.67%) | 23/24 (95.83%) |
| fresh40（30天） | 30/40 (75.00%) | 39/40 (97.50%) | 40/40 (100%) |
| fresh40（365天） | 30/40 | 39/40 | 未复跑 |

与原冻结题、Top10、分母、来源和改写一致，原排名逐题无回归，0已观察scope穿越/请求错误。各历史档共享同一问题，不把样本乘三当独立数据；样本点估计不是总体保证。E5 用实际本地 encoder，回归发生在前一候选 SHA（后续只修原生权限/绑定、机械拆文件）；最终 SHA 再测原66年度两臂，排名逐题一致。年度最终 FTS P95 50.43ms，+改写检索 P95 60.68ms。三档 E5 年度实际 P50/P95 681.33/1772.21ms，测时共享CPU与编译/QA，不声称相对旧数据存在可归因的速度变化，不包含改写生成或完整回答，也不是用户135U实测。无向量前两组仍未达到 SPEC 的≥95%召回门槛；此前40题独立盲读39/40、10/10无据拒答不是本轮真实原生模型评分。公开 Gaia2/LongMemEval/GDPval 先前仅有实际冒烟/小样本候选，正式官方成绩及本轮自主强模型≥90% grounded QA 未完成，不宣称发布全合格。

高频：中间 release 降低争用后真实100条，100独立答复、0错投/重复/误建Task，收件P95 16.30ms，脚本答复P95 9.372s。最终 release 同时编译/并发QA压力下100/100独立，0错投/重复/误建Task，收件P95 40.95ms，脚本答复P95 15.935s。两者是不同负载，不是强模型速度或硬QOS承诺。

管理面板负载（中间 release，代码后续只修身份/机械拆分）：200项目、30,000 Task、365,000静默事件，8并发100项目查询 P50 8.08ms、P95 20.16ms、max 27.94ms；旧同规格 P95 24.89ms，公聊仍只有实际1条，开放任务100。合成数据不是运行了3万业务工作。

## 4. 安装范围与后续

README / example 是完整安装说明：在实际 MiniCore Host/TUI 0.28 环境使用本包；将四份角色配置、profile、真正 Agent/Router Session ID、workspace、私有 DB/notes 路径和明确 Automation 授权配置进去。已有已绑定 root Session 必须核验当前实际 role 与有效 profile，编辑配置文件不自动改变旧生效会话。新安装采用专属 managed/idle 示例，不迁移个人库的权限和现有普通 Markdown。真实 ask 必须 native Operator 批准；自动维护仅专属窄 auto profile，普通成员不因维护而自动取得业务权限。

本轮不增加进度提醒、定期进度发消息、跨Router进度直达、新的自动恢复编排、专门 checkpoint 表、额外服务、GPU/NPU 模型技术栈。原生长期运行需要 Host/Extension 在线，原生归档/外部效果不是 SQLite 自己可物理删除/恢复的对象。无法验证的外部行为继续明确表示未知。

完整角色提示词/实际派发契约 [`prompt-contract.md`](prompt-contract.md)；原批准范围 [`next-version-backlog.md`](next-version-backlog.md)；原始独立QA `docs/validation/results/next-independent/`、回归/压力与冻结题实际数据 `docs/validation/results/next-regression/`；工程门禁日志与可重放入口随源代码包一起保存。没有远端提交。
