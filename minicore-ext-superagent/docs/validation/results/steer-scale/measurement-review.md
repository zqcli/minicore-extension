# 独立验收复核：原生 steer 的并行、关联、顺序和时延

## 审查口径

本报告只复核实际冻结的 MiniCore Host 0.28.1 和 Superagent 代码基线。Host 远端 `56b51eb547e5c84314366f63ee76149053c3d924`（本地等价树 `f156b48`）；Extension 生产基线 `504cfc8`。实测 Host SHA256 `d1c14599591fc8eb9f90d7031afbb7515b34b62cf892b3d29b848a546e78d1fa`、Extension SHA256 `b8fb2bc5a6c7ac374c205a6efcf62faf6693506580b48fe328aa37ee14ff2de7`。新增测试和报告不改变这两个生产二进制。所有测试资料均为隔离虚构资料，只有模型推理由本地脚本代替；Host/Extension 进程、原生工具、队列、权限、历史、SQLite 均实际运行。**这是工程通信验收，不是商业模型自然语言质量评测、官方基准跑分或跨平台实机。** `content-rubric.json` 的24例是独立冻结的未来模型评测参考，不计入已通过用例。

本次判定必须同时满足以下条件：

1. 每个显式协作 `agent.send` 调用为 `mode=steer`；按原生 message_id、实际源/目标 Session、绑定 Turn 与输入 provenance 核对，不能只查文本中有一个 marker。回复须使用原生 `in_reply_to`，反向 Session 和真实请求一致。后续模型请求包含已读旧历史属正常，不算重复收取。
2. 每个目标的相同原生 lane（Agent，实际 next-step 或 next-turn，区分 Host incarnation/Load ID）按真实队内 `order` 对比 bound history position 和第一次模型观察顺序。并发不同发送者不按发起时间排序；不同接收会话/队列不要求全局 FIFO；同一模型请求可同时领取一批。
3. 在同一明确未释放的工作屏障内，观察实际 Host active Turn IDs 并证明彼此不同；十个累计或排队任务不算并行。区分十个业务 Task 主执行者和其内部原生子任务。默认 12 的上限包含已预留/活动委派，不是物理模型并发保证。
4. 单独核算被拒的越权请求、命中容量限制、未知状态、订阅覆盖缺口和未完成整轮测试；不能混为成功。不将 native 完成自动通知计算为显式 send——Host 对自动 handoff 选择 steer/follow_up 是另外的行为。
5. 验证无额外的业务原话/回复、报告关联、真正的未完成或拒绝状态。收件回执本身既不代表工作完成，也不保证仍在目标队列的消息跨崩溃恢复。

### 依据（实际源码，而非推测）

- Host [agent tool](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/collaboration/tool/mod.rs#L193-L213) 每次 send 生成真实 MessageId，保留 mode、in_reply_to，发送后返回实际回执；[wait](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/collaboration/tool/mod.rs#L410-L419) 对可消费输入回 `input_available`，不是伪造任务完成。
- Host [Session input](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/session/input.rs#L368-L421) 接收后发布事件和回执；[批领取](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/session/input.rs#L553-L604) 先 User lane 再 Agent lane；Automation 的 lane 与 User 共用但 provenance 不会变成人类。 [Native 安全边界](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/session/runner/native.rs#L222-L282) 在请求发出前领取 steer；无工具的 final 结束判断只在 User lane 可消费时延长，Agent-only steer 可以正当地交给下一 Turn。不能修改已在途模型请求或硬抢占普通长工具。
- [实际观测字段](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/observation.rs#L239-L334) 包括 accepted.received_at、bound.recorded_at（可选）、history_position、source、queue、order；工具完成还有自己的 recorded_at。 [真实模型投影](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/session/transcript/provenance.rs#L35-L61) 保留 message_id/source/in_reply_to 等元数据，不依赖于用户文本是否恰好含一个字符串。
- [Host SPEC](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/SPEC.md#L540-L563) 区分安全输入边界；L490 明确未被消费、仍排队的消息不作为重启恢复队列持久化；L1091 原生子完成通知由 Host 决定 mode。现有 native regression tests `tools_delegation_acceptance_fences.rs` L985、L1111、L1585 也明确覆盖 wait、用户/Agent lane、同/下一 Turn。Extension `src/host/team.rs` 仅允许叶子 Member send/inspect；主执行者可 wait，超出当前团队的权限不能靠 steer 增加。 `src/host/scheduler.rs` 的真实普通 message.bound 不直接创建业务事件；Router 只按实际 SQLite 待处理项领取，原生 peer 请求不是新用户授权。

### 时间定义

- 原生入队事实：Host `received_at`（来自真实 accepted/模型投影）；绑定事实：`recorded_at`（来自实际 bound 历史记录）。
- 本地脚本 emit -> Host 入队包含实际 SSE 出站、Host 原生执行和权限；不是网络线速。emit -> tool finished（若捕获）是 Host 工具完成；emit -> sender 下一模型请求看见 receipt 包含下一次模型请求准备和调度，不能冒充瞬时 ACK。
- emit -> first receiver model input 包含安全边界排队；request emit -> correlated reply first received by original requester 包含实际来回通信和脚本答题。人为持有工具、模型或队列的延迟必须在对应场景单列。
- 观测器过 stdio subscription 收到事件的时间另列，并非 Host 事实时间。观察器落后甚至在 provider 看到输入之后才读到 bound 事件都是可能的，不能据此推断数据乱序、网络丢失或 TUI 实际的绘制延迟。
- 所有下方独立重新计算的分位数用中位数（p50），p95/p99 用 nearest-rank `ceil(p*n)`；保留样本数 n 和最大值。跨时钟基准不直接相减：默认容量和 safe-boundary 的 Python monotonic 与 Host UTC 各自使用。没有原生事实而只有诊断 timestamp 的数列明确称诊断近似。

## 1. 默认容量：两次独立完整运行

复核 `tests/fixtures/steer_default_capacity.py` 的 r4/r5 两次输出。在每轮中独立读取 72 行真实 native message evidence、36 个 request/reply 关系，用原始的 accepted/bound 事件和模型 provenance 重建；确认 72/72 unique message ID、36/36 单次关联反向回复、14 个接收目标+load+lane 分组全发送者 FIFO，无错误。各次 overlap snapshot 中 10 个 distinct business Worker/turn 同时活动，两个子 Member 后 12 个实际不同的 native turn；第13项返回 Host 真实 SESSION_BUSY 3103（运行日志 `active_delegations=12,max_active_delegations=12`），精确取消 A 后下降至 11，B 与其余工作不被终止，再补 C 回到 12。这个场景用原默认 Host 容量12、depth4，不需要修改生产配置。

另以 SQLite `mode=ro` 并启用 query_only 读取真实完整 WAL 状态（不能使用 immutable=1 忽略仍存在的 WAL）：每次仅 10 条原用户消息、10 条业务 trigger_result、10 条公开 answer；每个原消息恰有一个公开 reply，Task、Assignment、Execution、正式 ready report 均为10。任何 `CAPMSG` 内部通信均未被写成用户/公开回复记录。报告关联没有额外中间 Task 或重复最终发布。

| 指标（ms） | r4 n / p50 / p95 / p99 / max | r5 n / p50 / p95 / p99 / max |
|---|---:|---:|
| emit→原生接纳事件被观测 | 72 / 101.290 / 163.560 / 241.022 / 241.022 | 72 / 84.658 / 352.448 / 481.147 / 481.147 |
| emit→sender 模型读取 receipt | 72 / 122.375 / 197.710 / 242.283 / 242.283 | 72 / 102.140 / 365.115 / 489.159 / 489.159 |
| Host 精确 received_at→recorded_at | 72 / 99.261 / 228.353 / 252.075 / 252.075 | 72 / 80.839 / 190.026 / 241.880 / 241.880 |
| emit→接收方首次模型输入 | 72 / 205.315 / 368.226 / 396.907 / 396.907 | 72 / 186.004 / 499.418 / 505.117 / 505.117 |
| 原问→原发送者收到对应 reply 模型输入 | 36 / 533.963 / 3564.966 / 3713.224 / 3713.224 | 36 / 419.273 / 3100.873 / 3162.620 / 3162.620 |
| 同目标同 lane 相邻实际接纳间隔（非请求延迟） | 58 / 299.600 / 713.612 / 3881.870 / 3881.870 | 58 / 218.244 / 546.274 / 3053.889 / 3053.889 |

原始证据归档：`../steer-default-capacity/run-1.json`、`../steer-default-capacity/run-2.json`；现场 `stock-capacity-r4/evidence.json` 和 `stock-capacity-r5/evidence.json`。上述值均重算自原始 `raw_messages`，不是读取对方汇总表。脚本标签 `CAPMSG` 的匹配仅说明消息和上下文关联可靠，不证明自然语言问题回答优秀。两次数据都存在发送方尚未在下一模型请求看到 ACK、接收方已收到 input 的正常情况；不是失序。

## 2. 真实长工具与模型安全边界：full1

复核 `tests/fixtures/steer_safe_boundary.py` 全量 `sa-steer-boundary-full1.json`（仓库归档 `../steer-safe-boundary/burst20.json`），实际 Host 日志和真实 SQLite：

- 51/51 unique native message_id，26个原问中25个按 in_reply_to 返回；另外1个向已经空闲、失去正式执行绑定的 Worker 发问，其尝试回业务消息被权限拒绝，不是假装完成。五组接收目标的所有发送者 accepted_order→bound_position 单调，日志中每一条真实 accepted/bound 各恰一次，另有跨独立 task 访问被拒绝。
- 20 条送往 A 的消息在真 Bash 尚未释放时均已 accepted、但未 bound；工具解除后才实际进入接收模型请求，未用 steer 假装立即终止 Bash。另验证主 Worker 的真 Bash 和 B 在途模型请求。
- 独立从真实数据库读得恰好4条 user、4条 answer（每次来源1条）、2条 trigger_result；Task/Assignment/Execution/ready 都2。内部 WIRE 标签在 user/reply 表出现0次。
- 独立检查 Host 日志排除 Router 旧 Turn 假回复：前一 Router Turn `brmddm8bc1z98jtdeh5g` 于 UTC 00:59:45.827 完成；主 Worker 的 steer `6q0z3dds1n955qpr2zqx` 于 00:59:46.565 接纳；其独立的新 Router Turn `xr3rm042zs4cv583wazn` 于 00:59:46.577 启动，00:59:46.583 绑定此原生消息，00:59:46.807 完成。此新 Turn 的唯一绑定输入就是该原生 peer 消息；实际 reply message `p14rywgt33pakg6swh5q` 带原 in_reply_to，未另造用户输入或业务最终回复。

| 指标（ms） | n | p50 | p95 | p99 / max |
|---|---:|---:|---:|---:|
| emit→接纳事件被观测 | 51 | 41.057 | 87.224 | 166.819 |
| emit→sender 下次模型读取 receipt | 51 | 49.125 | 110.885 | 169.828 |
| Host 精确 received_at→recorded_at（归档原生事件） | 51 | 868.910 | 1467.322 | 1543.528 |
| A 的20条 held Bash 消息 Host 精确 received_at→recorded_at | 20 | 1136.704 | 1347.129 | 1363.584 |
| emit→真实接收模型输入 | 51 | 929.629 | 1546.139 | 1600.305 |
| A 真工具解除→接收模型输入 | 20 | 37.256 | 37.331 | 37.336 |
| 原问→实际关联回复输入 | 25 | 2108.641 | 2373.620 | 2408.940 |
| 同目标相邻原生接纳间隔（非请求延迟） | 46 | 36.428 | 651.241 | 2143.748 |

返回 WIRE 的 payload 是标签型测试，不计真实模型自然语言质量。bound 事件被 operator 读到的时间可晚于 model input（51 条中位差为 -14.528ms）；不能从观察员读取顺序推断业务交付乱序。用户担心延迟时，应明确正常情况下大约几十/几百毫秒的接纳仍可能因正在执行的工具或模型工作表现为秒级真实收件/答复。不需要为消除此合理边界改变 Host/TUI，更不能宣传 steer 必定即时响应。

## 3. 扩容量长程压力：预跑及真实自动压缩边界

首轮二主 Worker 的小规模观察已完成 28 条真实原生通信与14轮问答，独立从实际收到的正文重算剩余数、阻塞数和限制，并核对反向 Session 及 in_reply_to；七个实际接收 target/lane 的顺序一致。不过后续同一任务复用遭到测试夹具把旧历史误当新输入的断言，不能称整轮通过。28个实际 Host/模型核心记录完整；独立 operator subscription 只保留27个 accepted 和25个 bound 观察（无已报告 resync），不属于业务消息丢失证据。其真正时间差从模型 provenance 的 received_at 和可用的原生 recorded_at 重算：诊断 accepted 比原生入队时间晚中位0.406ms、最大8.390ms；诊断 bound 比真实历史绑定时间晚中位0.958ms、最大4.454ms（25条）。观测到达晚于 Host 事实的中位数分别910.85/993.703ms，说明不能用观测到达时间替代通信耗时，也不证明 TUI 实际画面有相同延迟。第一次/第二次预跑失败保留在 `../primary-worker-steer-scale/smoke-preliminary` 和 `../primary-worker-steer-scale/smoke-continuation`，不能混入最终通过量。

扩容量整轮仍保留默认 stock context_window=128000 和 process max_concurrency 默认值4，仅测试配置把 Host 活动委派容量调40以实测10个业务主 Worker+20个内部 Member 同时工作。未支持 Host真实自动压缩的第一次脚本在完成3波30个项目后真实得到14次 SESSION_COMPACTION_FAILED (3702)，其源日志/checkpoint保留于 `../primary-worker-steer-scale/default-context-first`。这是默认模型上下文进入真实压缩的证据，而非证明此版本产品在真实模型上的压缩失败。修正仅 fixture 支持真正 no-tool text-only compaction 请求，生成摘要只以真实模型可见的旧 marker、报告ID作有界交接，不改变模型上下文窗口，不伪造Host结果，不预填后续问题答案。

### 7×10 正式长程压测第二次尝试：未通过整轮验收（已保存原始证据）

修正 text-only compaction fixture 后，实际连续六波每波10个主 Worker 完成：60个正式 ready report，70个业务 Task 已建立，第7波又有10个主 Worker＋20个成员真实在工作，Host log 峰值31个原生活动委派（含独立 Helper），3次真实自动压缩均成功；4次 text-summary provider 请求不是4次 Host compaction（后一次自动压缩期间存在额外摘要请求）。实时记录显示63次 memory eviction 全部关闭成功。**第7波等待超时，最后10条用户纠正仍在 SQLite pending（未 claim）；40个主→子成员 steer 已真实接纳但未 bind，也没有被接收模型看到。** 本轮 fixture 规定所有纠正先被实际 Router 处理才释放成员的工作屏障，因此40条未消费不能说成网络丢包；也不能因其曾有 Host accepted 回执而算端到端通过。实际失败日志必须与其余正向结果一并保留。

独立读取 `full-compaction/send-evidence.jsonl` 及 `native-event-observations.jsonl` 重算（不引用测试脚本自报结论或 expected-rubric）：

- 明确 send 尝试 **880**；880/880 实际原生接纳和工具完成事件，各 message_id 唯一。840/880 有完整 Host 日志、accepted/bound 事件、精确历史时间、接收 provider 实际正文和原生 provenance。其余40条有 accepted receipt 和 accepted 诊断，0/40 有 bound 诊断或首次模型输入。不能缩小分母为840来宣布全程通过。
- 完整样本中420/420来回问题的答案独立从实际收到的中文数值和限制重算，原生 in_reply_to 和反向 Session 均匹配，正文保持约束且不宣称未发生的完成。另40条原问没有走到回答（若按已尝试问题统计，420/460，有效答复不应被重算成460/460）。这是固定规则 scripted provider 的通信/内容正确性，不是生产模型生成质量。
- 完整840条共181组真实 target/incarnation/load/queue，所有来源按接纳 order→历史位置/首次 provider 出现顺序比对，无收到顺序逆转；全部880条接纳共201组，679个相邻接纳间隔，另保留40未消费边界。无重复原生接纳/绑定已观察；不能对未走到模型的40条声称已可靠交付。
- 另一个重要独立事实：运行中 Host 报告 Extension Automation 连接的 observation.resync_required（1503）至少70次（实时检查点）；同 incarnation 的 Host 连接日志区分 connection 0 为 can_operate=false 的 Extension Automation、connection 1 为 can_operate=true 的 Operator。外部测量的 Operator 观察 trace 对完整840条无缺项，不等于 Extension 自身没有发生真实 resync。后段10条用户纠正仍未领取与此负载同现，但**尚不能确定具体故障根因**。Host 有固定有界 Automation 观测队列，Extension scheduler 当前先重订阅、对账、再验证 Router 并按业务 pending 唤醒；持续 resync 确实值得单独定位，而不是盲目放大队列容量、绕过认证、重做调度器或把 gate 释放后补跑伪装成真实处理。

| 指标（ms） | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| 全部尝试 emit→精确 Host 入队 | 880 | 432.662 | 740.669 | 987.270 | 1059.736 |
| 全部尝试 emit→精确 Host tool finished | 880 | 434.017 | 741.570 | 987.546 | 1060.355 |
| 完整部分 Host received_at→recorded_at | 840 | 556.215 | 4707.414 | 5119.265 | 5596.706 |
| 完整部分 bound→首次接收模型输入 | 840 | 16.185 | 75.804 | 132.407 | 1038.955 |
| 完整部分 emit→首次接收模型输入 | 840 | 1162.207 | 4876.515 | 5314.656 | 5866.913 |
| 完整部分 emit→原发送者下次模型读回 receipt | 840 | 455.264 | 780.394 | 1057.202 | 1726.865 |
| 完整原问→关联答复首次到达原发送者模型 | 420 | 4762.647 | 6438.714 | 7522.690 | 7800.366 |
| 首次读到原问→reply脚本发出 | 420 | 468.797 | 1173.978 | 1401.009 | 2564.479 |
| 同目标同 lane 相邻实际接纳间隔（非API延迟） | 679 | 612.960 | 4377.268 | 4982.640 | 20605.184 |

上述完整样本数未隐瞒40条未完成数据。Operator 原生事件读取的自身延迟在完整840条接纳/绑定分别为中位49.756/58.560ms、最大600.217/790.062ms；先前小样该独立观察器落后约1秒。因此不能只拿观察读取延迟推导产品本身真实 send 性能，也不能据此宣布实际 TUI 面板有同样时延。默认容量试验、故意 held Bash 试验与扩容量长程压测不是同构 A/B（容量、人工屏障、并发量和测量时钟不同）。扩容量长压测在这一样本上出现秒级来回等待和真实未完成边界，需保留为当前验收缺口。

## 4. 独立定位大规模前台饥饿与最小修复源码复核

测试团队以另一条独立实际 Host/Extension 入口复现：`tests/fixtures/observer_baseline_repro.py`，证据 `../observer-baseline-starvation/before-under-limit.jsonl`、`before-over-limit.jsonl`，本地 commit 5ef5ae7。额外原生只读 profile 明确获得观测授权，但不是正式 Superagent Worker；创建真实持久 Session、执行真实 native read 工具，未注入 Host Fault、手工 wake 或伪造数据库行。独立逐条复核旧版实际数据：

- 36个 Session，获授权的 operator-state 投影近似935,279 B；原生 Router idle，问句短暂 pending，Extension返回 `events.subscribe: Host fault 1503`，host_ready=false，无 wake receipt；下一次1.5s采样，同问句已处理并有唯一实际 wake，表明暂态 resync。
- 48个 Session，共3,072次真实只读工具执行，保持实际原生已结束工具状态；operator-state 投影近似1,239,539 B。注意这是 operator 对获授权状态的大小估计，不当作 Automation 精确编码尺寸。Host 真实返回1501 (`HostObservationInvalid`)；11次采样跨19.184秒，Router始终实际idle，业务问句持久pending且无claim，`router-wake` 未建立。真实有界基线1MiB，明确复现了**观测订阅失败阻塞健康前台入口**。这与7×10整轮中的真实待处理症状一致，不能再当普通脚本断言问题处理。

最小本地修正 commit `7d35c40 fix(superagent): unblock inbox when observation baseline is unavailable`，独立源码复核（新二进制 SHA256 `6e81ac462ff04d82116491b38f87ef271f9f725e757dcb17b60c59ea30de21d3`）：
- `src/host/scheduler.rs` 前台先真实核验 root Session/绑定/idle，按旧持久收件箱与现有幂等 wake 投递；观测重建不作前台唤醒前置条件。失败保持 resync/stale，3秒限频避免每个 tick 重试昂贵基线。顶层及内部 observation_ready 一致，并明确保留 observation_error，不将 root 的健康等同完整实时观测。
- `src/host/recovery.rs` 继续复用现有确切原生 execution lookup 对账，独立于全量订阅成功；不会根据报告正文猜测 native terminal，不重派未知副作用。Host 读取暂错不撤销已有 current-incarnation accepted，确实失去历史保留/旧Host时标unknown。已有维护 batch 可凭原有精确机制收尾；观测过期时不得新启维护 batch。没有扩大任何协作权限、修改 Host/TUI 或添加新状态机。
- Extension 面板只将 Host root ready 与 observer unavailable 分开显示，过期 Executor cache 保持Unknown。单线程 scheduler 同步 RPC 仍可能影响后到输入，不宣称硬实时。未来长期全量挂载场景的实时观测需考虑 Host 的按需/当前可见状态投影；本次解决的是合法输入与正式结算不受超大历史观测基线阻塞，不把既有观察能力伪装为已完全恢复。

### 检查活动 Worker 的既有缺口

修正前台唤醒的二进制第一次业务 probe 已在48个真实 Session 的超限状态下验证合法用户问题得到独立回复（下一个约1.506s采样已 handled，root host_ready=true，observation_ready=false）；但进一步读取正在执行的 Worker 时，Extension 旧 `inspect_execution` 调用了 Host `turn.result` 并真实收到 SESSION_TURN_NOT_FOUND/3201。此失败在测试证据中保留。Host [retained_result_snapshot](https://github.com/zqcli/minicore-host/blob/56b51eb547e5c84314366f63ee76149053c3d924/crates/host-core/src/session/query/mod.rs#L32-L47) 明确活动 Turn 不提供 terminal result；因此这是过去已存在的 Extension Inspector 语义错误，不是1501唤醒修复引起的新回归，也不能为了让 fixture 绿而吞掉这个错误。

经批准最小修正 `cef0047 fix(superagent): inspect live native execution without terminal history`（44行新增）：独立源码评审确认其只对已有当前Host/incarnation且真实accepted的 execution，按原生 delegation 查询核对真实 caller Router、Session、Agent、task_message_id 和 exact Turn；再读取真实 session.state，只有实际 active_turn_id 等于目标 Turn 才返回实时状态摘要、审批数、核对时点和 `records_available=false`（明确 terminal 记录尚不可用，F6回原生观察）。不返回其他 Task 新 Turn 的历史，不编造过往记录，不直接暴露整份模型请求/工具参数。两次真实读取之间如果 Turn 已结束，仍由原 Turn 的既有 terminal result 或真实 fault 裁定，不使用最新会话中其他 Turn 的结果。无 Host/TUI 变更、权限放宽或新恢复机制；这是状态观察，不是实时token输出。是否实际修复仍以同一最终二进制的真实业务 probe 和完整70压力回测为准。

### 修正后独立同入口业务回测：已实际通过

最终两个修复 commit 的新二进制 SHA256 `d997842c37d6820fcf26b09672c0b009a45ebdba8db9027a70d8f3fb43dc0c81`，相同 Host d1c145…，实际 `observer-repro-final/result.jsonl`：

- 48 个真实持久 Session、3,072 个实际 read、约1,240,250 B 的授权 operator-state 投影，仍明确出现真实 Host 1501。旧版跨19.184秒仍 pending；新版第一个采样时刚收取的问句 pending，下一次采样间隔 **1,546ms** 后已 handled 并有唯一 actual wake receipt。该数是实测采样间隔而非精确 send 或模型响应耗时。结束时仍 `host_ready=true, observation_ready=false, events.subscribe: Host fault 1501`，没有假装完整观察基线恢复。
- 独立逐项核对4次真实正在运行的 exact Inspector：每次当前 Session/active Turn/原生 task_message_id 与正式执行绑定一致，read_only=true、records_available=false、rows=[]明确说明终态记录不存在。三次真实已完成 Inspector 返回各自终态，不假装实时记录。错误 Turn inspect 和 stop 均被拒；精确取消 A 的实际 Host receipt 只绑定 A，B仍运行。取消项只发表实际“已取消或未完成，无已完成正式报告”且没有 ready Report。B1/B2 明确续作复用同一主 Worker 的 Session，但 native task_message_id 与 Turn 均不同；C 为新 Task 使用另一 Session。
- 实际业务数据库只读（含 WAL）核验3个Task、4个Execution（1 cancelled、3 completed，均原生 accepted 确认）、4个 progress、3个 ready；9条原用户消息、9条公开 answer（每个原消息恰1）和4条正式结算 trigger_result，无额外未知副作用或虚假结案。广域 Active Executor 投影正确显示 Unknown/is_live=false；真实 exact native Inspector/stop 合法身份仍可直达；这不是绕过授权。
- 测试前序一次严格 probe 因既有 running turn.result 3201失败，保留该原始证据；允许继续测试其余路径的诊断副本又遇到 scripted Router 对取消 trigger_result 错调用空 finish（真实工具拒绝 `no persisted response or routing action`），修正测试脚本为诚实说明取消/未完成后才运行本最终业务 probe。拒绝本身为正确 guard，不当作可吞掉的异常或实际模型成功证据。生产代码只改前台与观测耦合、精确恢复及真实活动状态 Inspector。

## 5. 最终修正版：7×10 主业务压力与后续持续运行通过

冻结的 Host 仍为 d1c145…，Extension 为上节最终 d997842…（生产提交 7d35c40、cef0047），没有变更原生 steer 协议。完整真实压力脚本成功退出0；相同基线中原先暴露的两类失败均保留，不用小规模成功覆盖此前证据。最终原始证据在 [final-cef0047](../primary-worker-steer-scale/final-cef0047/)（send-evidence.jsonl、native-event-observations.jsonl、formal-deliveries.json、wake-observation.json、summary.json 等）。

### 并发、延续和完整性

- 7轮各10个同时活动的业务 Task 主 Worker，另有每 Task 两个原生 memory Member；每轮均有实际不同的十个主 Worker Session/Turn 和20个 Member，在同一未释放的模型请求屏障中重叠。十个主执行者共同等待的实测窗口下界分别落在42.525–83.524ms；这是实际重叠的证据，不是任务总时长或物理GPU并行保证。为此场景显式把 Host 原生委派容量提高到40（实际活动峰值31）；默认进程 max_concurrency=4 和原生 context_window=128000 都不变。默认容量12的真正第13项拒绝与两次完成十个主任务的测试见第1节，不能把扩容数字说成默认配置。
- 主波之后继续测试同一 Task 的两次明确续作及 SIGKILL 后新输入。共73次成功主执行，72个不同的业务 Task（含故意中断的一个和重启后的独立新工作），146个已核对的原生 memory Member、10个独立无Task Helper、73个交叉普通问题、73个用户变更约束。两次续作复用确切主 Worker Session、每次 native task_message_id 与 Turn 独立。共230条用户输入和229条公开 final，一条故意中断的任务未假装结案，也没有自动重派；旧执行保留 unknown dispatch / 最后观测 running / 无正式交付，不能解释为已确认仍在运行。全程211.877s。原生确证89次 memory 回收、3次自动压缩成功（另有4个真实摘要模型边界请求记录），不是模拟压缩或缩小 context_window。
- **1022/1022** 显式 Agent send 为 steer，真实 queue 均为 next-step。独立检查1022个不同原生 message_id 的 source/target/ToolCall/result、Host 精确入队和历史绑定、operator订阅实际 accepted/bound/toolcall.finished，以及首次真实目标模型 input 的 provenance 和正文，均相符。219个按接收Session、incarnation、load和实际lane分组的序列，所有发送者混合后的接受顺序与原生绑定顺序无逆转；不存在已测错投、丢失或重复绑定。42条收件者的模型先读到输入、发送者才在下一模型请求读到回执，符合异步，不是乱序。
- **511/511** 实际问题与回复一一关联（真实反向发件/收件 Session 与 in_reply_to），独立从收到的中文数据重算剩余数、阻塞数和现行约束，全量自洽。**73/73** 业务最终公开消息与实际正式 ready report 逐字对应、绑定正确 request/event/task/execution；均包含最新修订的成员回答及真实用户纠正，未采用过期初版答案。
- 另外，预先冻结实际抽样方法得到的24条真实回复逐条语义复核24/24通过，见 [content-review.md](content-review.md)；这里的全量算术及约束检查与其不是24个新的生产模型 benchmark。示例原请求 T000 中明确计划17项、已核实7项、阻塞2项及修订后只读不推送；实际成员回答“CI定位/日志核对-T000：尚余 10 项，其中 2 项阻塞。遵守约束：只读确认修订后路径，不推送；未宣称完成。”这一回答没有误把2项阻塞算作额外已完成，也没有说已经推送或全部完成。真实数据由受控脚本产生，不能据此宣称真实模型自主处理复杂语义的能力。
- 第7波原先停滞的位置 T060:R1 再次看到10个真实待处理纠正、Router空闲、Host确实1501，且观察状态仍不可用。最终原生全部处理、该波25.16s完成，并非通过降低容量或缩短测试跳过故障。前7波耗时分别为19.924、23.551、16.363、24.739、21.773、25.336、25.160秒。一条完整持续成功的运行证明该已测场景的修复有效，不提供统计稳定率保证。

### 精确分段时延（独立从原始时间重算）

使用同机UTC Host事实时点与模型回调时点。以下单位ms，P50为中位数、P95/P99为nearest-rank；表内使用真正 received_at 和 recorded_at，不把诊断日志生成时刻当入队事实。

|阶段|n|P50|P95|P99|最大|
|---|---:|---:|---:|---:|---:|
|发出 send→Host 真实接受入队|1022|133.262|411.226|620.757|726.053|
|发出 send→Host toolcall.finished|1022|134.976|416.304|622.617|730.373|
|Host 接受→实际绑定原生历史|1022|326.971|4208.772|4794.846|5098.137|
|绑定→目标模型首次实际读入|1022|19.020|101.116|1042.147|2061.840|
|发出→目标模型首次实际读入|1022|784.909|4443.937|4943.300|5298.079|
|发出→发送方下次模型请求看到回执|1022|175.587|715.663|1185.880|2173.045|
|发出问题→原发送方读到对应真实回复|511|3306.275|5441.876|6018.209|6349.162|
|目标模型读入问题→发出回复|511|170.879|1148.364|1266.692|2299.635|
|同一接收队列相邻实际入队间隔（跨波也计入）|803|346.191|3930.126|17474.346|156689.876|
|同一接收队列相邻实际入队间隔（仅同波/执行批次）|793|340.798|3856.388|4568.308|4664.022|
|用户 Chat IPC 持久受理（fixture summary）|230|22.811|54.670|63.847|89.592|

按实际角色方向：

|方向|n|发出→接受 P50/P95|发出→实际目标模型 P50/P95|
|---|---:|---:|---:|
|主Worker→Member|292|87.121 / 179.577|3508.638 / 4882.958|
|Member→主Worker|292|173.870 / 372.204|402.903 / 1175.344|
|同级Member→Member|292|190.473 / 601.442|406.904 / 1301.727|
|主Worker→Router|73|163.785 / 353.184|512.929 / 1222.528|
|Router→主Worker|73|13.772 / 27.845|1926.683 / 3374.185|

主Worker发起的292个成员问题来回 P50/P95 4437.909/5784.142ms、146个同级成员问题1572.535/2617.556ms、73个Router纠正2567.919/4256.708ms。表中同队列相邻接受的时间间隔含实际发出节奏、批间等待，并不代表单次 send 传输延迟；特意分别列出跨批和同批的完整样本。收件即刻被排队，不等于目标模型能立即收到：本场景明确持有700ms的模型工作步骤、连续工具及分组屏障，故接受到绑定的尾部达约5秒。先前安全边界测试的真实长Bash步骤亦证明不抢断普通在途工具。不能将实验的尾部直接外推到用户网络和真实推理模型。

### 广域观测尚存限制

operator订阅确实捕获1022条 accepted、1022条 bound、1022条 tool-finished，期间其自身未记录resync；这些**观测事件在接收端显示的时间**距实际 Host fact 有延迟。accepted观测到达滞后 P50/P95/P99/max 为185.887/944.263/1183.487/1345.608ms；bound相应287.123/1009.437/1323.631/1380.248ms。与此同时独立实际 Host trace 中 **Extension Automation连接的16次真实resync** 仍存在，超大广域基线仍可报1501；两者不是矛盾，也不该用operator完整事件流声称Extension观察流恢复。该数字不是TUI实际绘制时延，不能确定其瓶颈原因；如果实机面板更新滞后，应另做UI/观察投影测试。

**独立结论：**本轮目标中，真实十任务/主Worker同时工作、相互 steer 定向收发、各自报告、版本纠正、用户新消息及长历史观察超限下不阻塞业务均已通过所列工程场景。新代码没有把 wait 硬改成抢占或承诺重启重放未知副作用。真实LLM自主回答能力、真实API及网络成本、跨平台客户端和广域超长历史实时观测仍不能据本测试宣称通过。需发布时可区分这些边界；本轮未推送。
