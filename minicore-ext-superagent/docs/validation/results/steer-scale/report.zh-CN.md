# MiniCore Superagent：10 个主 Worker 全 steer 并行压力与修复验收

日期：2027-01-01。开发及交叉审查采用 GPT-6.2 Astra ultra 多路并行。仅在隔离 Linux 环境运行真实 MiniCore Host/TUI 和 Superagent Extension，所有业务数据是合成测试资料。本报告的推理端使用本地确定性脚本；它验证真实原生工具、收发、队列、权限、持久化、进程和通信内容合同，不是商业模型自主推理质量、135U 实机性能或公开基准成绩。

## 1. 结论

最终修复候选实际通过 7 波×10 个主 Worker 的完整压力，以及同 Task 两次接续和故意中断后新任务。在同一实际未释放的工作屏障内，每波都观察到 10 个主 Worker 和 20 个子成员各自真实活跃的 native Turn，而非把排队或累计数当并发。最终完整业务压力共 211.877 秒；所有 1,022 条显式协作 send 都是 native `mode=steer`，1,022 条全部真实接纳、绑定、进入正确目标的模型请求，511 组问答真实反向关联完整。独立重算确认 219 个实际接收队列组无逆序、未观测到丢失、错投、重复绑定或重复交付。

在测试中发现并修复两处 Extension 旧问题。前一版本高强度运行到第七波时，Host 1 MiB 观测初始状态上限使后台观测订阅永久失败，从而连带阻塞 Router 的前台自动唤醒。另一方面，运行中 Inspector 调用了只支持终态的 Host `turn.result`，无法得到活动状态。最终版本没有提高任何 Host 限额、没有新增复杂调度器或兜底重派，也没有修改 Host 或 TUI。前台唤醒与观测解耦，业务执行对账、精准取消以及运行状态通过现有真实原生接口按身份验证；广域观测无法取得时仍诚实显示 stale/unknown。

## 2. 规模、独立任务及状态验收

| 指标 | 最终实测 |
|---|---:|
| 连续业务压力 | 7 波×10，70/70 完成 |
| 不同 Task | 72（70 首批、1 故意中断、1 重启后新任务） |
| 成功的主 Worker 执行/正式 ready Report | 73/73（含旧 Task 两次同一持久 Session 续作、重启后新 Task） |
| 原生 mem 子执行成员 | 146 |
| 主 Worker 同窗真实活动峰值 | 10 |
| 主 Worker 的两个成员同窗活动 | 20 |
| 原生活动 delegation 峰值 | 31（含独立 Helper） |
| 同一 Task 接续 | 2/2，复用原 Session、不同真实 delegation/Turn |
| 故意 SIGKILL | 1，原进度和 SQLite 记录保留、0 自动重派、0 假 ready |
| 重启后独立新 Task | 1/1 执行及最终交付 |
| User 输入 | 230（含故意中断），其余 229 独立公开 final，均与实际源事件关联 |
| 其中普通问答/一次性 Helper/用户修订 | 73/10/73；分别处理而不串入其他业务 |
| 正式 ready 报告对应公开内容 | 73/73 与实际 report 摘要逐字一致，保留最新两次成员 check2 和 Router 修订，0 混入旧 check1 |
| 原生自动 context compaction | 3/3 成功，4 次实际摘要模型调用；保持 stock context_window=128000 |
| 总用时 | 211.877 秒（包含受控工作等待、续作、真实 SIGKILL 与重启） |

每波10主实际用时（秒）：19.924、23.551、16.363、24.739、21.773、25.336、25.160；同 Task 两次续作 17.176、17.938，重启后新 Task 12.614。压力日志显示独立 work/personal 项目交叉活动；公开正式成果 37 work/36 personal。

中断任务保留既有 `dispatch_status=unknown, execution_status=running, delivery_status=not_applicable`，状态指最后已记录的事实，不宣称进程仍活或已自动继续。本轮未新增 checkpoint 表、墙钟进度定时器、主 Worker 强制单 owner 状态机。主 Worker 调度成员和最终 Report 原则继续由实际提示词及既有 Host 原语实现。

## 3. steer 接收、回复关联与实际延迟

以真正 Host native message_id、源/目标 Session、绑定 Turn、in_reply_to、实际模型收到的文本和原生 provenance 核对。所有 1,022 条显式 send 用 `mode=steer`，而 native 自动完成通知不是显式 send，因此不混入分母。所有已观察的真实目标队列 order/历史绑定位置一致（219 个目标/队列组）。接纳、绑定、模型读入、原生工具完成各有 1,022/1,022 条独立证据；511/511 原问与实际反向回复文本、数值、限制和对象匹配。42 次接收端已进入模型时，发送端尚未在下一次模型请求读到回执，这是正常异步，并非丢包/乱序。

时间口径：同一 VM 的真实 Host `received_at` / `recorded_at` 与本地模型脚本 UTC 时间一致。p50 为中位数，p95/p99 近邻秩；单位毫秒。首列发送到原生接纳使用精确 `received_at`，不是观测器读到事件的时间、网络线速或下一次模型调用。附后比较的所有模型/往返延迟包含实际测试中的受控工具/成员工作屏障，不代表真实商业模型推理速度。

| 指标 | n | p50 | p95 | p99 | 最大 |
|---|---:|---:|---:|---:|---:|
| 发出→Host 真正接纳 | 1022 | 133.262 | 411.226 | 620.757 | 726.053 |
| 发出→Host tool finished | 1022 | 134.976 | 416.304 | 622.617 | 730.373 |
| Host accepted→精确绑定 | 1022 | 326.971 | 4208.772 | 4794.846 | 5098.137 |
| 精确绑定→首次目标模型请求 | 1022 | 19.020 | 101.116 | 1042.147 | 2061.840 |
| 发出→首次目标模型请求 | 1022 | 784.909 | 4443.937 | 4943.300 | 5298.079 |
| 发出→发送端下一模型请求看到 ACK | 1022 | 175.587 | 715.663 | 1185.880 | 2173.045 |
| 原问→实际关联答复进入原发送者模型 | 511 | 3306.275 | 5441.876 | 6018.209 | 6349.162 |
| 用户 IPC 输入收件 | 230 | 22.811 | 54.670 | 63.847 | 89.592 |

五路协作的 p95：

| 方向 | 实际发送数量 | Host 入队 | 目标模型实际读入 |
|---|---:|---:|---:|
| 主→子成员 | 292 | 180ms | 4.883s |
| 主→Router | 73 | 353ms | 1.223s |
| 子成员→主 | 292 | 372ms | 1.175s |
| 子成员↔子成员 | 292 | 601ms | 1.302s |
| Router→主 | 73 | 28ms | 3.374s |

主→子和 Router→主在测试中被有意暂时阻塞的实际工作/模型步骤未释放前不能强制插入。793 个同一 wave/episode 内、相同实际接收队列相邻接纳间隔 p50/p95/p99/max=340.798/3856.388/4568.308/4664.022 ms，这是业务发信节奏，不是通信 API 延迟。

建议：steer 继续作为协作首选。Host 接纳快不等于正在执行的模型或长工具立刻被打断。必须依原生安全步骤边界领取输入；原生已 accepted 且未消费的队列也不是跨 SIGKILL 的持久恢复承诺。不要为了追求秒级展示而引入抢占、海量重试、复制进度或新的调度系统。

## 4. 默认容量与真正的长工具边界

未改变生产默认 `max_active_delegations=12`,`max_delegation_depth=4`。独立 stock 测试两轮各 10 主 Worker＋2 mem 子成员同期真实活动，第13个 native delegation 被真实 Host 以 3103 SESSION_BUSY 拒绝；取消 A 释放一槽，B 未受影响，C 正常填入 12。每轮各 72 条 explicit steer/36 问答，均正确关联。两轮分别 p95 发出→发送者下次模型读 ACK 为197.71ms/365.12ms，→目标模型368.23ms/499.42ms，→关联回复3.565s/3.101s。

另实际长工具/20 条 steer burst：两来源各10条送同一目标，51 条实际 steer 全部接纳/绑定/读取，25 双向问答；20 条在真正 Bash 工具运行期间接纳，工具解除后目标模型首次读入 p95 37.331ms，发送→读取这些20条 p95 1.410s。全部51条原生接纳观察 p95 87.224ms，发送方下一模型请求看到 ACK p95 110.885ms；25问答 p95 2.374s。活动 Router/Worker 并行与 Router idle 收到原生 steer 启动真实新 Turn 已实际验证；正在完成的 agent-only 消息也可按 Host 原生规则进入下一轮，不能误认为丢失。跨团队未授权访问确实拒绝。

扩容量主测试只在隔离测试配置采用如下 `host.json` 顶层字段（请按使用者机器模型资源和API额度选择）：

```json
{
  "max_active_delegations": 40,
  "max_delegation_depth": 4
}
```

它不是 Host 硬编码不可改。真实 Host CLI `--config-dir` 指向该目录，默认 `~/.minicore/config/host.json`。两个字段必须是正整数；配置的 `max_active_delegations` 包含全局已预留/正在运行的原生 delegation，包括主与子。idle 持久 Session 与普通 steer 不占；不意味着模型供应商也具有相同的物理并发能力。正常配置 reload 经 Host 确认 Applied 后新预留采用新的上限，旧活跃工作不会因降低上限而强制终止。Extension backend process 默认 `max_concurrency=4` 独立且未改；本轮没有为测试把该值或模型 context 调大。

## 5. 修复前失败、根因、最小修复和独立过限验证

保留全部失败证据，不缩减分母：

- 初轮 7×10 真实运行三波30个完成、已创建35 Task，遇到 14 个 Host3702 compaction failure。原因是原测试脚本不支持实际 text-only compaction 请求；只补测试端读取实际 history 的有界摘要，没调整真实生产上下文。下一轮三次真实自动 compaction 都成功。
- 第二轮连续60完成、70 Task已建立，第七波仍有10主 Worker 和20成员真实活跃，但10条用户修订一直未领取。880/880原生实际接纳；840/880进入目标模型，420对完成，40条未走到绑定/模型（因队列等 Router 的实际修订回执），不能把这些算作丢包或成功。Host 记录内 Extension Automation 真实 resync 1503至少70次。原失败状态保存在完整 trace。
- 独立于主压力测试的复现：真实创建48个历史 Session，每个执行64个合法 native read 工具（总3072工具；含 Router 的3084个保留 tool states）。约1,239,539字节是独立授权 operator 投影的测量值，并不等同于 Automation 线路精确 JSON 体积；真实 Host明确返回1501。旧 Extension `events.subscribe` 广域 state baseline 失败在 Router 真实验证/唤醒之前抛错。连续11个采样、19.184秒以后，新输入仍 pending、Router 原生 idle、没有 wake receipt。短暂1503重订阅可能恢复，但这个1 MiB超限是历史增长导致的持续问题。
- 本次修复 `7d35c40`：使用已存在的精确 Root Session 身份/state 与 SQLite inbox，独立执行原有 durable wake；广域订阅独立标 honest stale、保持原限额并节流（3秒观察刷新）；现有 exact native task_message_id 对账继续处理业务执行/正式报告及已有维护，不因为一次暂时无法读观测而否认确认过的 accepted 收据；旧Host incarnation/确实不存在仍 unknown、不自动重派。过限时不新启动缺乏可靠 foreground 状态的维护，现有维护可按明确身份结算。
- 在这个实测修复后的第一次验收又发现真实 active Inspector 3201，原因旧 Extension 查询 terminal-only `turn.result`。`cef0047` 最小分流：通过已接受且匹配 Host/Agent/Session/Task message/Turn 的实际 delegation 与 `session.state` 显示正在工作的身份/状态/时间，明确 `records_available=false`，不会伪造实时 transcript，终态保持原真实 `turn.result`。若两次精确查询之间执行已经结束，则继续核对原 Turn 的真实终态，不吞掉实际错误或泄露其他 Turn。

同一最终 candidate 独立严格重跑，48真实历史Session/3072真实read工具、约1,240,250B投影、实际1501仍持续。第一条用户问题初次观察 pending 时已有真实 accepted wake receipt，1,546ms 后的下一次采样为 handled；这是采样间隔而非精确响应时间。前台真实 `host_ready=true`，observer `observation_ready=false`，界面明确 stale。随后不手工唤醒，3真实Task/4次execution，在相同 observation 1501 条件下验证如下：4个 live inspect 与真实 native active Turn 匹配；错误 Turn 的 inspect/stop 均拒；精准取消 A、重复取消返回同一真实收据、不影响 B；3个正式 ready/真实终态记录/正确关联的公开最终；被取消 A 有独立 honest cancelled 回复且无 ready；B2 原 Task 复用同原生 Session、新 delegation/Turn；C 独立新 Task/不同 Session。完整验证结束仍真实1501、observer false，而 3 份正式提交全部成功。

主压力最终在原失败 **同一个第七波** 再次观察到原生1501、Router idle 和10条待修订，在保持 Host真实 ready 的情况下自动处理，最终七波70/70均完成，未降低数据量、不提升1 MiB阈值、不修改Host、不忽略错误。此次长负载内 Extension Automation 真实16次 resync 仍存在；独立 operator 观测器本轮无缺项/resync0，不能混同广域Extension观察健康。这个结果证明前台唤醒、正式执行和结算恢复可靠性，不意味着旧 Host 广域历史观测上限已经消失。

## 6. 独立内容盲审

原测试前已冻结24条抽样规则、类别和输入合同；从实际最终收发的工作/生活五类各2样本共20条，再每scope最慢2条共4条，逐条独立读取发送和真实接收内容，**24/24通过，缺答0**。包含原失败第七波、原Task continuation、重启后新Task、最慢6.349秒样本。检查对象、最新修订、剩余数、阻塞数、只比较/不外联、未完成不声称完成。与全量511对原生来源与绑定/反向in_reply_to机械检查分开，不把冻结题作真实产品分数，也不声称这足以评价Astra/其他强模型智能。

## 7. 验收边界和交付证据

最终生产代码相比上一版504cfc8只触及7个 Extension Rust 文件（+235/-51 行，包括41行新增测试；净184行）。两处实测问题使用现有 Host v4 原语修复，不改变 Host/TUI 默认配置，不增加数据库表、不加新的任务恢复编排、不强制主执行者所有权规则。

Host 0.28.1 真实发布固定 `56b51eb547e5c84314366f63ee76149053c3d924`；本地相同源码树 `f156b48`。Host二进制 SHA256 `d1c14599591fc8eb9f90d7031afbb7515b34b62cf892b3d29b848a546e78d1fa`。本次真实压力最终 Extension 生产修复 `cef0047b4d3b8a3cc0ea4902c03019866fb797a6`；二进制 SHA256 `d997842c37d6820fcf26b09672c0b009a45ebdba8db9027a70d8f3fb43dc0c81`。

TUI 0.28.1 上次已经推送 `5c570ef4d8837cf258a9dd64e1058b7f9c098f24`，准确 pin Host56b51eb；本轮不改 Host/TUI、不远端推送 Extension、不手动触发新 CI。此前 TUI 原 workflow 的 [run #177](https://github.com/zqcli/minicore-tui/actions/runs/53063534355) 全绿；此前 Host #179 的 macOS arm WSS 首次连接初始化夹具 errno54 已记录（发生在实际初始化之前；未把该失败冒充已修复），其他平台及最低 Rust 通过。本次可复现本地验收不是 Windows/macOS 实机或 135U 推理测试。

原始证据在代码仓库 `minicore-ext-superagent/docs/validation/results/primary-worker-steer-scale/`、`steer-default-capacity/`、`steer-safe-boundary/`、`observer-baseline-starvation/`、`steer-scale/`。包括实际 native tool events、接受/绑定/收件字段、真实模型请求脚本边界、实际用户报告对应、所有失败尝试和独立盲审。可用 `tests/fixtures/primary_worker_steer_scale.py --waves 7 --parallel 10 --reuse 2 --capacity 40 --stock <host-example-config> --host <pinned-host> --extension <pinned-extension> --output <private-result-folder>` 重跑；独立过限执行 `tests/fixtures/observer_baseline_repro.py --host <pinned-host> --extension <pinned-extension> --stock <host-example-config> --keep <new-private-test-dir> --sessions 48 --tools 64 --wave 12 --expect answered --business-probe`。

### 最终候选同一 SHA 的完整工程回归（已完成）

| 验收 | 实际结果 |
|---|---|
| Rust lib tests（含 accepted 派发真实收据不因短期读失败而变成 unknown、stale 状态） | 87/87 通过，0失败，1 opt-in 单列 |
| opt-in Linux PTY（真实 SQLite/认证 IPC、宽深色及窄浅色） | 1/1 通过；Rust+PTY 共88/88 |
| 严格 `cargo clippy --locked --all-targets -- -D warnings` | 通过 |
| 独立原生综合回归命令 | 35/35 通过（29 distinct scenarios＋6重复纠正测试，95.43s） |
| 此前 30 项原生验收 | 30/30；包括原生审批/身份、旧receipt、重复操作、取消/接续、四面协作、维护与记忆隔离、forget/纠正/越权、100条收件与重开 |
| 真实嵌入原生 TUI | 2/2 命令，共4个主题/尺寸真实 PTY 场景 |
| 无向量原生检索工具/证据回复保护 | 通过（非重复召回率/正式 LLM 基准） |
| Nested 主 Worker 原生六原语 | 通过 |
| 同最终版本再跑 stock12 default | 10主同时工作、12槽、72/72 steer、36/36 对回复全通过 |
| 同最终版本再次跑实际长工具与20连续 steer | 51/51 消息，25/25 回答，0错投/丢失/重复，真实 idle 终态与账本断言通过 |

最后补跑的默认12槽同版本功能回归的p95：发出→发送者模型读回执60.80ms、→目标模型实际读入89.73ms、精确accepted→bound62.56ms、往返679.25ms。最后实际长工具功能回归的p95：发送者模型读回执79.994ms、20条受控长工具目标读入1155.315ms、解除→读入11.687ms、往返2006.905ms。它们的机器负载、时序与最初独占计时不同，不能把所有数值差异归因于这两处修复，主要证明最后同一候选的功能不回归。

本轮代码与诊断已经完整本地 Git commit，保持 `zqcli` 既有作者格式。所有源代码和完整本地历史以恢复校验过的独立 Git bundle/源码归档备份离开虚拟机。未推送。
