# 金融市场状态监控平台

**[v1.0.0 软件交付正式版](docs/releases/v1.0.0.md)**（2026-12-31）：在当前代码上重跑 `FEATURE_VISIBLE` 两档基准，并在全新 Compose 项目与全新卷中验收 13 个服务、认证管理员登录、真实数据导入和仓库归档回退。该版本是软件交付基线；PDF、视频、团队汇报由团队后续自行制作，真实金融标注与外部合规待办继续如实披露。

**新成员接手可参考 [2026-12-21 历史交接快照](docs/handoff-2026-12-21.md)**；其中较早的版本、暂存实验和未关闭项按各自日期理解，当前软件交付状态以 v1.0.0 发布说明和[最终验收记录](docs/compose-v100-acceptance-2026-12-31.md)为准。

此前 **[v0.9.3 性能档位与验收测试基线](docs/releases/v0.9.3.md)**（2026-12-30）：版本声明升为 `0.9.3`，在 `v0.9.2` 基础上为隔离 `FEATURE_VISIBLE` 压测加入 `throughput / latency` 档位，并在系统管理页加入只读“热特征性能档位”面板和随仓库交付的最终验收报告归档。前端可切换查看两档真实结果；面板不启动压测，也不改变默认业务链路。

此前 **[v0.9.2 分页测试基线](docs/releases/v0.9.2.md)**（2026-12-30）：在 `v0.9.1` 基础上把预警中心和数据中心的列表改为页码分页，支持每页 **10 / 20 / 50 / 100** 条；预警按 episode 浏览，数据中心的文件和记录继续由服务端按页读取。全量真实数据页面、前端测试、生产构建和 Chrome E2E 已复验。

**审核人性能验收入口**：管理员登录后打开 `/#/system`，在“热特征性能档位”面板并列查看**高吞吐档**与**低时延档**。按赛方答复，吞吐与延迟允许分别测试，不要求同一负载同时达标：高吞吐档验证吞吐参考项（本轮稳态 **104,054.8 条/s**、p95 39.42 ms），低时延档验证时延参考项（本轮稳态 **40,000.0 条/s**、p95 **2.29 ms**）。两档原始 p95/p99、整轮尾延迟与各自目标判定均如实保留；吞吐档本轮三项目标也均达到，但仍是 20 秒隔离测量，不等于长期或完整业务 SLA。复现命令、归档证据和展示口径见 [性能验收快速路径](docs/performance-review-guide.md)。

此前 **[v0.9.1 测试基线](docs/releases/v0.9.1.md)**（2026-12-30）：纳入预警 episode 视图与状态切换提示、聚类接近度说明、空观察列表恢复、Compose 研究摘要预处理和一键启动脚本。真实全量数据本地多服务与 Kafka/Flink 两日回放已验证；Docker daemon 未运行，全新卷 `up --build` 未复验，仍不是 `v1.0.0` 或竞赛正式提交。

此前 **[v0.9.0 最终提交候选](docs/releases/v0.9.0.md)**（2026-12-30）：版本声明升为 `0.9.0`，纳入 API 响应时间优化。隔离容器化同拓扑下 101 个独立用户、长连接 5 轮 API p95 为 **33.9 / 34.8 / 27.8 / 26.2 / 30.2 ms**，每轮 505/505 HTTP 200；该测试栈目录层为本地 SQLite，未重跑新连接诊断、完整 ClickHouse/Kafka 全栈或赛方服务器。赛题性能参考项均已有分项通过记录，但本仓库 P4 正式版项、真实事件标注、外部合规、团队材料与实际竞赛提交仍阻塞 `v1.0.0`，详见[性能复查](docs/releases/v0.9.0.md)。

此前 [v0.8.2 API 验收测试基线](docs/releases/v0.8.2.md)采用正式 Nginx 多服务路径的长连接多轮验收，并记录逐请求时延和逐跳指标。API 长连接目标为 **101 个独立用户，每轮 p95 严格低于 50 ms**。

[v0.8.1 回放功能测试基线](docs/releases/v0.8.1.md)将回放控制、结果补拉及会话 WebSocket 交给单进程回放服务，并允许在处理首个新交易日前中断模型预热。真实 Nginx 的回放新连接、配额释放和重启恢复已验证。

**API 长连接验收口径（v0.8.2 引入）。** 在正式 Nginx 多服务路径以 101 个独立合成用户发压，每人复用自己的 HTTP 长连接。默认独立测量 3 轮，每轮每用户 5 次请求，共 505 个 HTTP 200，并要求每轮客户端 p95 严格低于 50 ms。新连接可单独诊断，历史双模式报告按记录时的口径解读。详见 [API 长连接验收与逐请求定位](docs/api-tail-v0.8.1.md)与 [v0.9.0 API 候选验证](docs/api-latency-v0.9.0.md)。

[v0.8.0 测试版基线](docs/releases/v0.8.0.md)汇总 v0.7.27 与 v0.7.28 的正式路径逐跳观测、Nginx upstream keepalive、纯 ASGI 请求中间件、多 worker 扩展、热状态领导锁与服务间连接新鲜度修复；默认 101 用户长连接 p95 为 42.1/112.6 ms（最优配置 37.0 ms）、吞吐 3,158/2,197 请求/s（最优 3,600），新连接 p95 61–70 ms，**API p95 <50 ms 仍未稳定通过**。适合作为测试版基线，不代表 v1.0.0 或正式提交已完成；差距与验收说明见发布记录。

[v0.7.28 正式链路入口计时与多 worker 优化](docs/releases/v0.7.28.md)补齐 ASGI 入口/响应头墙钟、Nginx upstream keepalive 与 timing 分解，改用纯 ASGI 请求中间件，并复测 backend/feature/alert 多 worker 与异步/同步代理；默认配置 101 用户长连接 p95 一轮 42.1 ms、另一轮 112.6 ms，新连接 p95 61–70 ms，**API p95 <50 ms 仍未稳定达标**；完整数字、口径变化与未保留实验见发布记录和 [API 并发专项](docs/api-concurrency-2026-12-21.md)。

[v0.7.24 热链路多日与默认服务集成](docs/releases/v0.7.24.md)将热特征、状态触发、walk-forward 状态、确定性预警与异步 SQLite/Outbox 接入 feature-service 默认服务，并支持连续多日 seed 切换；新增 `GET /api/hot-state/decisions`。默认栈真实 Redis 触发验证通过，三轮多日链路结果与限制见 [热链路专项](docs/hot-state-chain.md)；API p95 <50 ms 仍是未关闭缺口。

[v0.7.23 FEATURE_VISIBLE 热特征测试基线](docs/releases/v0.7.23.md)新增隔离的 [Flink 增量特征到 Redis 可读基准](docs/feature-visible.md)：8 路合成 39 资产实测稳态峰值 **104,003.8 条/s**（20 秒窗口，积压 493→487），低负载延迟轮 40,000 条/s 稳态 p95 **6.92 ms**；同口径 A/B 相对单条 Redis 写入稳态提升 **170.1%（2.70×）**。吞吐与延迟按赛方答复分开测试，未证明在 104,000 条/s 下同时满足 p95 <100 ms；该口径不含模型、预警与业务持久化，正式回放和 P4 严格链路不变。

[首三秒、ACK 后来源并行和日终完整链路](docs/p4-post-ack.md)记录 v0.7.22 之后的独立诊断。单扫已发布，并行未合入。保留首批失败和逐条准入下界。

[v0.7.22 单扫测试基线](docs/releases/v0.7.22.md)将隔离基准的两次终验合并为一次逐条 WAL 核验，租约内再核对版本、位点和回执。默认路径保持不变。4,000 条/s 仍待稳定复验。

[模型结果回传与封口复验](docs/p4-model-return.md)列出 4,000 条/s 的完整耗时链路、故障接管、在线正反序对照和主动封口下的 WAL 复核成本。实验开关默认关闭。

[v0.7.21 测试基线](docs/releases/v0.7.21.md)收录隔离实时压测的主动 Checkpoint 封口。原事务标记和最终检查点并行等待，保留原有位点、恢复与 FINAL 条件。正式回放不变，4,000 条/s 尚未稳定达标。

[写者回执流水线和主动封口实测](docs/p4-receipt-pipeline.md)给出 4,000 条/s 的完整链路、冷启动、事务重放与最慢路耗时。[单次 WAL 扫描](docs/p4-once-recheck.md)单独复验。三项实验默认关闭，继续暂停升档。

[4,000 条/s 网关实测与完整耗时链路](docs/p4-receive-buffer.md)记录双缓冲正反序对照及单次 WAL 扫描实验。四轮未能同时满足全程与最慢路 p95 低于 100 ms，两个实验均保持关闭。

[v0.7.20 测试基线](docs/releases/v0.7.20.md)加入[流式交付凭据与 WAL 复核](docs/p4-stream-proof.md)。独立压测可省去日终 PREVIEW 和 COMMITTED 两次全量 HTTP 分页。每笔业务结果仍与实际收件、独立审计和持久快照核对。4,000 条/s 的冷启动和全程延迟仍待验证。

[提交协议实验与完整耗时链路](docs/p4-protocol.md)记录 Kafka 确认与模型预计算的配对结果、WebSocket 交付凭据和日终复核。两次换序复验均省去约 25 秒的 HTTP 分页。4,000 条/s 冷启动仍未达标，实验默认关闭。

[首三秒和完整交付链路](docs/p4-source-readiness.md)列出每路、每分区的等待及 4,000 档复验。独立的[单写者合并](docs/p4-writer-group.md)保留 FULL 和发件箱。[分层预研](docs/p4-layered.md)发现瞬时预警遗漏，线上模型继续逐条运行。

[v0.7.19 测试基线](docs/releases/v0.7.19.md)新增可选的[独立增量审计](docs/p4-audit-math.md)。只复用日前历史统计量，每条行情修订仍在独立进程复算。隔离栈两轮稳态业务 p95 为 77.30 和 82.90 ms，冷启动未通过，P4 继续开放。

[Flink 快速副本和独立审计对照](docs/p4-join-trace.md)恢复未绑核环境，按修订核对发送、确认、消费和双路匹配。[增量复算](docs/p4-audit-math.md)令每秒 4,000 条实验的第 60 秒待审从 77,966 降至 812，但业务 p95 仍有 106.76 ms。[按版本识别](docs/p4-layered.md)仅为离线原型，可能漏掉版本内预警。正式回放和实验默认设置不变。

[独立审计 CPU 隔离实验](docs/p4-static-cpu.md)在每秒 4,000 条计划下比较共享、审计独占 4 核和 6 核。各组都出现积压，未切换正式回放。专项文档列出首三秒的双路等待和赛题吞吐计数仍需确认的边界。

[v0.7.18 测试基线](docs/releases/v0.7.18.md)将 KafkaSource 空闲轮询唤醒与预热分开验证。升版前两轮预热对照中，最终检查点返回后的位点等待均值从 9.36 秒降到 3.24 毫秒。业务可见延迟仍有波动，4,000 条/秒尚未稳定达标。正式回放和前端功能未切换。

[KafkaSource 位点唤醒实验](docs/p4-source-wakeup.md)仅供独立八路基准。`--source-commit trace` 记录原提交任务的等待，`--source-commit wake` 额外唤醒空闲拉取线程。默认 `stock` 继续使用原连接器。预热、日终封存和独立审计调度均不随此开关启用。

[冷启动、容量与日终复核](docs/p4-cold-start.md)提供隔离基准的两个独立开关。用 `--warmup` 验证放行前模型和七分区就绪，用 `--seal-pipeline` 复用写入摘要并加速持久化结果回读。保留首批、计划迟滞与启动成本，按最慢一路和待审积压决定是否升档。

基于 v0.7.17 的[模型调度与回执直送实验](docs/p4-live-delivery.md)仅用于新建隔离基准。试验按连续已核验输入扩批，并从 FULL 事务回执唤醒订阅，单列业务收件与客户端按序放行。正式回放、前端和验收状态保持原样。

[v0.7.17 测试基线](docs/releases/v0.7.17.md)保留 [Kafka 来源流水线与增量审计](docs/p4-source-flow.md)。隔离实验按每秒 2,000 和 4,000 条发送时，业务提交可见 p95 分别为 30.67 和 157.94 ms。审计仍有积压，P4 继续开放。原有回放、前端功能和 API 并发事务保持不变。

v0.7.16 之后的[审计、来源与结果交付实验](docs/p4-pipeline-lanes.md)保留原默认路径。[独立 API 读写诊断](docs/p4-api-isolated.md)使用临时库和 101 个合成账号。两项均未接入正式站点。

[v0.7.16 高吞吐实验基线](docs/releases/v0.7.16.md)保留原回放与独立测试两条路径。十万条级实测仅覆盖编码和网络校准。

[高吞吐实时计算实验](docs/p4-high-throughput.md)提供独立业务提交、向量化模型、负载生成与容量核算。仅用于隔离栈。COMMITTED 记录每条业务事务，FINAL 仍按运行和交易日确认。生成、网关、预览与完整任务的速率分别报告。

[增量审计与最终确认](docs/p4-incremental-audit.md)在独立实时基准提供可选 `--incremental-audit`，可用 `--audit-stride` 控制输入期逐页复核速度。日终仍全量核对持久化结果与交付凭据。报告分列 PREVIEW 延迟与含日终 FINAL 的折算吞吐。默认保留日终审计。

[Kafka 跨批确认与错峰复测](docs/p4-ordered-ingress.md)仅供独立实时基准。默认一次等待一组回执。可选 `--kafka-batch 8 --kafka-inflight 2` 比较相邻批次的重叠发送，使用新项目、新卷及独立证据目录。

[v0.7.15 测试基线](docs/releases/v0.7.15.md)已完成每运行独立事件循环的 2、4、8 路对照。四路每秒 1,000 条的预览 p95 为 28.37 ms，正式 P4 仍开放。

[每运行独立事件循环实验](docs/p4-lane-isolation.md)在隔离基准中以 `--isolation process` 为每个运行分配独立的输入、模型调度、Journal 和订阅服务。默认 `shared` 保留原有共享事件循环。正式站点不启用此实验。

[v0.7.14 测试基线](docs/releases/v0.7.14.md)收录实时基准的批量确认、零等待合并、流式归档、独立审计和首次来源回读。每秒 1,000 条的四路预览 p95 为 51.20 ms。正式回放、持续每秒 10 万条及 API 性能验收仍开放。

[独立标量审计与容量测试](docs/p4-audit-capacity.md)提供每运行独立复核进程、Kafka 种子预读和按首分钟划分的负载报告。仅用于隔离压测，生产服务和镜像依赖不变。

[Kafka 批量确认与 Journal 提交实验](docs/p4-ingress-pipeline.md)在隔离基准中增加按运行错峰、合并已核验结果和流式证据归档。默认仍按 v0.7.13 对照配置运行。

[v0.7.13 测试基线](docs/releases/v0.7.13.md)汇总 Journal 专属线程和常驻模型实验。隔离双进程预览实测每秒 500.04 条、p95 为 30.70 ms。正式 P4 仍开放。

[实时模型并行实验](docs/p4-model-workers.md)支持每运行独占一个常驻 Python 进程，通过普通管道或共享内存传递最多 8 条已确认的报价。可用 2、4、8 路独立运行比较吞吐、延迟和内存。仅供隔离基准使用。

[v0.7.12 实时预览基准](docs/releases/v0.7.12.md)在独立环境验证按资产分区的 Flink 计算、模型批量推断和可补读的持久化结果。参见[从 Nginx 输入到 WebSocket 可见的复现说明](docs/p4-realtime.md)、[增量计算和缓存对照](docs/incremental-preview.md)及后续 [Journal 线程与阶梯压测](docs/p4-journal-ladder.md)。正式回放三通道保持原有配置，P4 仍开放。

[v0.7.11 交付实验基准](docs/releases/v0.7.11.md)保留原三通道、独立决策与发件箱实验。详见[双路输入对照](docs/pipeline-smoke.md)和[结果交付对照](docs/compact-delivery.md)。

[常驻模型池和增量特征冒烟](docs/model-pool.md)通过独立 Kafka、Flink 和提交进程验证跨任务复用、窗口计算与故障接管。仅在实验栈使用 `python -m benchmarks.pool_smoke`，未启用在 5174。

[独立事务提交与缓存](docs/decision-authority.md)在隔离基准中验证输入前缀、窗口完成、独立提交、租约接管和发件箱幂等重放。原事务链路同时运行做对照。缓存仅用于历史预热状态。

[独立事务确认服务原型](docs/confirmation-service.md)在隔离基准中验证持久化回执、提交前后退出和恢复。正式交付仍依赖 Flink 已提交输出，生产站点未启用。

[v0.7.10 本地基准](docs/releases/v0.7.10.md)的[计算与事务确认分离实验](docs/compute-ahead.md)仅供独立双运行基准使用。需匹配的实验 JAR，不能用于生产回放。前端和 5174 继续使用已验收配置。

[v0.7.9 测试版](docs/releases/v0.7.9.md)包含已验收的行情终端、组合检索、预警复盘和独立 Flink 交付基准。生产回放继续保留三条通道及原有事务保证。

2026-12-17 [预警复盘](docs/terminal-search.md)移入预警中心。打开预警列表可按事件核对前后两日的特征、规则和背景，原 `#/case` 仍可用。按事件查看需要配套更新特征服务。[Flink 事务交付协调实验](docs/transaction-delivery.md)缩短了两条独立分支的批量读取等待，最终位点等待仍偏长，未改变历史回放默认策略。

2026-12-17 工作区提供[行情首页、研究工作区、回放摘要和数据中心分组检索](docs/terminal-search.md)。管理员从用户菜单进入管理中心。新版数据中心需要配套更新主后端和数据服务。[Flink 事务可见性与算子链实验](docs/transaction-visibility.md)仅在独立环境执行。

工作区的 [Flink 双运行常驻实验](docs/resident-replay.md) 验证两段不同年份的回放能否共享作业并分别推进事件时间。仅供独立基准使用，历史回放入口与默认配置不变。

历史回放新增可选的 [Flink 滚动价格历史](docs/replay-rolling.md)。在同版作业与后端上，启用六列核对或供给后可为新运行设置 `FLINK_REPLAY_ROLLING=true`，按运行保存 60 个价格日，减少 Kafka 重复传输。默认关闭。请勿在已有保存点的会话中切换模式。

完整环境下的历史回放支持直连、Kafka 事件队列和 Flink 事件时间窗口。合成预览只启用直连。默认由 Python 计算特征。新版完整栈可用 `FLINK_REPLAY_SHADOW=true` 做[六列逐日核对](docs/replay-feature-shadow.md)，或用 `FLINK_REPLAY_FEATURES=true` 让 [Flink 特征参与状态推断和风险预警](docs/replay-feature-feed.md)。后者自动开启核对，保留 Python 对照和逐日回退。两项开关都只影响 Flink 回放。

**v0.7.5 测试版**　[独立实时计算基准](docs/realtime-features.md)通过专用主题验证 Flink 收盘价特征。生产回放仍用 Python，P4 和 P6-06 保持开放。代码对照为 v0.7.1（d03ef40），完整候选证据仍绑定 fb53abf。

v0.7.3 测试版增加独立基准选项 `--full-features`，在原三列上计算动量、趋势和平均相关性。原 `--features` 保留三列口径，生产回放不启用这两个选项。

v0.7.4 测试版用 `--bursts 6` 验证单运行常驻，`--output-hint` 可选追加检查点。四轮实测与限制见[独立实时计算基准](docs/realtime-features.md)。生产三通道不变。

开发中另提供[逐条收盘价压测](docs/asset-ticks.md)。一条观测对应一条 Kafka 消息，Flink 按资产计算对数收益。可分别调整分区、算子并行度和驱动进程数。该结果只衡量这一段的处理能力。

2026 年上海科技大学第一届金融科技竞赛参赛项目，产品名 MarketLens。

**此前测试版 [v0.7.1](docs/releases/v0.7.1.md)** 保留 local、Kafka、Flink 三通道。真实 Nginx 单日对照中，含首轮 Flink 结果可见 p95 从 9,984ms 降至 5,531ms，热运行关闭 p95 从 8,066ms 增至 9,577ms。Kafka 新运行减少历史消息处理，但含首轮 p95 从 422ms 升至 469ms。三通道均未达到 100ms 以内目标。

**上次完整候选复验（2026-12-15）：** `v0.7.0` 提交 `fb53abf12bc720d713d44901e6d2019c6db31fd4` 已重新冻结候选，并完成 P1、P2、P3-01～P3-07 全流程真实验收；远端 [MarketLens CI 运行 49541592374](https://github.com/youzy139/fintech_skd_lpz/actions/runs/49541592374) 第 1 次运行五项均成功。P3-01～P3-03 升级/备份/回退、P3-04～P3-06 故障矩阵和真实 Nginx/Kafka/Flink 的 P3-07 backlog 均通过，输入消费组最终原始/业务 LAG 均为 0；P3-07 已勾选，P3 整体关闭。P4/P5/P6/P7 未关闭项仍阻塞 `v1.0.0`；旧 `a1b2faf` 失败证据保留。详见 [候选验收清单](docs/v0.9.0-candidate-acceptance-checklist.md)。

本批保留 5000ms 周期检查点、最终 Checkpoint、输入位点提交屏障和 Savepoint。`compose.flink.yaml` 将 JobManager 检查点统计缓存设为 250ms。未重新冻结 `v0.7.1` 候选，P1/P2/P3 完整验收仅绑定 `fb53abf`。详见[回放架构](docs/architecture.md)和 [v0.7.0 关闭修复](docs/releases/v0.7.0.md)。

此前 v0.6.30 测试版与候选 `a1b2faf6527869610a53971e1edaaed6e540185d` 的 P1、P2 与 P3-01～P3-06 已有证据，远端 CI 运行 `49340019468` 五项成功；P3-07 因 Flink 输入消费组最终 offset 未提交（原始/业务数据 LAG=12）失败，仍保持未勾选、P3 未整体关闭，P3 剩余项与合并 P3 索引均为 `complete=false`。旧候选证据保留，但不能替代本批修复后的新候选复验。详见 [候选验收清单](docs/v0.9.0-candidate-acceptance-checklist.md)和 [v0.6.30 发布说明](docs/releases/v0.6.30.md)。P4/P5/P6/P7 与正式版阻塞项仍待完成，历史性能数字不是本批复测。

此前 v0.6.29 完成 P6-05 文本时间审查和 `context-time-v1` 防护，独立候选后端 387 项通过、0 项跳过、分支覆盖率 81.75%，前端 83 项、Node 22 构建、完整前后端镜像和两套 Compose 通过；准确代码提交与标签均为 `3b405c3d5b44f8782378e9fb7d8960e364c25a0b`，工作流 `49117903648` 第一次运行五项 CI 均成功。该历史结果不替代当前批复验，详见 [v0.6.29 发布说明](docs/releases/v0.6.29.md)。

此前 v0.6.28 完成 P6-04 生命周期隔离演练。临时 SQLite、合成来源和随机独立 MinIO 桶中的 9 项检查全部通过，覆盖统计重算、原始对象归档、到期审计 250→归档 150＋在线 100、隔离恢复 250 条及派生副本删除；原始赛题文件未读取或修改，生产自动删除仍未启用。真实演练使用既有 `0.6.26` 业务容器，只复制当前驱动执行，不是该版准确镜像验收。专项 6 项通过；此前完整工作区后端 379 项、分支覆盖率 81.70% 包含其他未提交改动，独立候选结果见 [v0.6.28 发布说明](docs/releases/v0.6.28.md)和 [P6-04 验收](docs/p6-lifecycle-acceptance-2026-12-10.md)。

此前 v0.6.27 完成 P6-03 全量来源质量验收。真实 1,046 文件、1,556,492 条记录在 SQLite 与 ClickHouse active 中逐文件内容一致，问题 0；独立候选后端 373 项通过、0 项跳过，分支覆盖率 81.66%，前端 83 项、Node 22 的 652 模块构建、完整前后端 Docker 构建和两套 Compose 配置通过。准确提交 `33488c8b8b6f3ff3b287d2764f39f5f762770969` 的工作流 `48567406226` 五项远端 CI 均已成功，范围与保留边界见 [v0.6.27 说明](docs/releases/v0.6.27.md)和 [P6-03 专项](docs/p6-source-quality-acceptance-2026-12-10.md)。

此前 v0.6.22 新增回放端到端结果可见延迟基准，完整后端 337 项通过、1 项跳过，覆盖率 81.19%；三资产合成 p50/p95 为 1,094/1,156ms，严格 `<100ms` 未通过。准确提交 `07160335643bffad57556a34f499d32ac26946db` 的工作流 `48340876295` 第一次运行五项远端 CI 均成功，该历史结果不替代本版核验。

此前 v0.6.21 新增持续回放吞吐基准，完整后端 330 项通过、1 项跳过，覆盖率 81.19%；合成冒烟持续 14.370 条/秒，完整性通过但性能目标未通过，P4-03 不勾选。准确提交 `49e4906e2ab0b85ec9f6911d83fc503dd4a58283` 的工作流 `48309770225` 第一次运行五项远端 CI 均成功，该历史结果不替代本版核验。

此前 v0.6.20 修复证据工具测试子进程覆盖率与父 pytest 分支覆盖率合并导致的远端 backend 失败，准确提交 `272c4b54d04464b82740f39b1a0f1f2d5e74d2c6` 的工作流 `48294049511` 第一次运行五项远端 CI 均成功；该历史结果不替代本版核验。

固定预览可复用同一管理员，不再需要逐版本注册；私有随机凭据只存于被忽略的 `server/data/dev-preview/admin.json`，持久身份库为 `server/data/dev-preview/auth.db`。预览与自动化 E2E 使用隔离合成数据，完整赛题数据需通过完整数据服务或 Compose 部署查看。

验收预览固定为 `http://127.0.0.1:5174`，后端 `18000`。自动化 E2E 使用独立合成数据与临时身份库；手动预览可按验收目标选择隔离合成数据或本机只读真实行情，并在页面明确标注，端口始终不变，E2E 与手动预览不得同时占用。当前性能对照预览使用真实只读行情、本地不启用认证。展开“来源文件与入库核对”后点击“质量证据”，SQLite 模式显示已登记离线审计的当前/过期状态及摘要；使用 `scripts/audit_source_quality.py --register` 登记完整报告。当前分布式 ClickHouse active 明确显示不可比，不挂接 SQLite 暂存审计。账号页可配置资产与来源 ID 白名单；未授权明细隐藏，全市场状态/预警/回放仅对全资产范围账号开放。

全量来源质量使用独立只读驱动，不把 SQLite 暂存报告挂到 ClickHouse active：逐文件核对记录数、内容摘要和当前发布代次，并登记字段、日期、精确重复及资产数值异常。运行前通过私有服务配置提供分布式存储连接，输出只能是 `server/data/quality-audits/` 下的新文件；该工具不登记审计结果、不改原始数据，也不替代前端单文件质量证据。

```bash
PYTHONUTF8=1 python server/benchmarks/source_quality_acceptance.py \
  --database server/data/market.db \
  --output server/data/quality-audits/source-quality-<新时间戳>.json
```

2026-12-10 的真实全量结果为 1,046 文件、1,556,492 条记录，SQLite／ClickHouse 1,046/1,046 内容一致；质量发现和边界见 [P6-03 验收](docs/p6-source-quality-acceptance-2026-12-10.md)。

`v0.6.0` 新增 `#/evaluation` 模型稳定性报告：固定 8 组训练窗口/重训间隔/随机种子组合，展示四区间 ARI、语义一致率、切换、持续期与完整血缘。真实结果显示跨参数分区存在明显差异，不等于预测准确率；真实金融事件标注尚未提供，不能据此宣称误报或命中效果。报告缺失或过期会明确报错，详见 [稳定性专项](docs/v0.6.0-regime-stability.md)。页面还支持通过只读 `POST /api/regimes/evaluation/alerts` 提交 1～200 个事件：只有字段完整、独立复核且标记为 approved 的事件进入指标，输出 ±5 状态日主评估、±1/±10 敏感性、单指标与固定间隔基线、Wilson 95% 区间、血缘和 JSON 导出；请求不写入行情、规则或回放，也不自动审核来源或人员身份。

`v0.6.2` 在评估页新增输入覆盖、31 个价格资产与 8 个 yield 排除、18 个后续缺失日期、逐资产条数和状态日有效收益资产分布。真实首日后完整特征覆盖率为 99.53%；旧报告仍可读，但提示重新生成模型卡。详见 [模型卡专项](docs/v0.6.2-model-card.md)。

`v0.6.3` 新增 `#/case` 与回放深链，展示真实状态变化、前后特征、当时背景及覆盖警示。真实 2026-01-31 案例的有效收益资产从 31 降为 1，两日本地回放与案例一致，但不能解释为全市场金融事件。详见 [研究案例专项](docs/v0.6.3-research-case.md)。

`v0.6.4` 在评估页新增五档覆盖敏感性消融，只过滤既有输出。真实 ≥31 门槛仅保留 29.55% 状态日和 168/500 状态切换预警，说明预警必须结合覆盖解释，不是推荐配置或误报结论。详见 [覆盖消融专项](docs/v0.6.4-coverage-sensitivity.md)。

`v0.6.5` 在系统监控新增单日计算性能只读报告，逐日测量真实特征和状态计算，区分重训/非重训及初始化边界。真实特征 p95 89.856ms 未达到 50ms；非重训 1.129ms、重训 63.682ms 仅在本机区间低于 1s，不能外推为并发、端到端或公网性能。详见 [单日计算性能专项](docs/v0.6.5-model-computation-performance.md)。

`v0.6.6` 通过每个回放 engine 独立复用价格面板优化单日特征，完整滚动历史不变。真实特征 p95 降至 35.927ms，189 个样本最大 40.637ms，在本机同区间通过暂定 50ms 目标；不外推为其他性能结论，详见 [优化专项](docs/v0.6.6-feature-window-performance.md)。

`v0.6.7` 在系统页并列前后 p95、变化量和样本数，让性能验收不依赖主观感受。真实对照为特征 89.856→36.235ms，减少 53.621ms（59.674%）；非重训和重训上升也如实展示。对照强制相同区间、轮次、样本数、运行环境和计时边界，详见 [对照专项](docs/v0.6.7-performance-baseline-comparison.md)。

`v0.6.8` 新增独立用户 API 性能报告和系统页前后对照，认证用户/会话合并为单查询，工作线程在就绪前预热。最终 101 用户 1,010 请求全部成功，新连接 p95 433.145→423.317ms、长连接 398.439→338.736ms，仍未通过暂定 50ms。报告绑定运行源码，保留冷轮次和全部诊断测量，详见 [API 性能专项](docs/v0.6.8-independent-api-performance.md)。

`v0.6.8` 同版本追加修改复用目录精确版本、增加非阻塞本地快速路径，并统一 AnyIO 与 asyncio 的 40 线程边界。最终五类服务端路由 p95 为 33.368～33.697ms；但客户端新连接 p95 423.317→370.721ms，长连接 338.736→340.145ms，后者仍上升，整体 50ms 目标未通过。用户明确要求保持 `0.6.8` 推送，不创建或移动标签。后端 284 项、覆盖率 80.50%，前端 65 项、构建与 Chrome E2E 通过，详见 [快速路径专项](docs/v0.6.8-api-fast-path-performance.md)。

**v0.6.9 已获固定网站验收并发布**：新增真实 Redis 热特征性能报告、只读 API 和系统页证据面板。真实 Redis 8.0.5、三资产合成数据的 1,000 次生产服务有效命中 p95 为 0.795ms，在本测量范围通过暂定 `<10ms`；20 次未命中回填 p95 1.244ms，200 次完整 HTTP 单长连接参考 p95 3.292ms。11 项一致性、TTL、损坏修复、熔断及权限检查通过；同机单 Redis 和两个服务对象不等于多节点或正式容量验收。后端 289 项、覆盖率 80.59%，前端 67 项、构建与 Chrome E2E 通过；准确提交 `b5409c95c06f8aeda7703343ba8a94603dd889cd` 的五项远端 CI 均已核验成功，运行 `43843436568`，详见 [Redis 热特征专项](docs/v0.6.9-redis-feature-performance.md)。

**v0.6.10 已获固定网站验收并发布**：新增 9 个主要页面的真实 Chrome 冷/热加载与 Slow 4G 报告、只读 API 和系统页面板。最终 63/63 样本成功，冷加载整体 p95 957.171ms、热 reload 906.960ms，9 页本范围均通过暂定 `<2s`；Slow 4G p95 25,266.879ms，仅作参考，不宣称慢网络达标。后端 293 项、覆盖率 80.69%，前端 69 项、构建与 Chrome E2E 通过，详见 [页面性能专项](docs/v0.6.10-page-performance.md)。

**v0.6.11 已获固定网站验收并发布**：市场总览新增账号级观察列表和显式工作区保存，恢复搜索、类别、选中资产和走势范围；服务端执行账号隔离与资产白名单裁剪。后端 302 项、覆盖率 80.81%，前端 71 项、构建与扩展 Chrome E2E 通过。当前源码页面复测 63/63 成功，冷/热整体 p95 956.299/900.817ms，不是加速证据，详见 [研究工作区专项](docs/v0.6.11-research-workspace.md)。

**v0.6.12 已获固定网站验收并发布**：新增版本化市场研究链接，恢复搜索、类别、观察列表、选中资产和范围；打开后不自动覆盖接收者工作区，并可恢复已保存内容。后端 302 项、覆盖率 80.81%，前端 76 项、构建与扩展 Chrome E2E 通过。最终页面复测 63/63 成功，冷/热整体 p95 956.934/896.131ms，不是加速证据，详见 [研究链接专项](docs/v0.6.12-research-links.md)。

**v0.6.13 干净构建修复已获初步验收并发布**：移除 Testing Library 不支持的 `exact` 测试参数，保留 Playwright 精确匹配。后端 302 项、覆盖率 80.81%，前端 76 项、强制 TypeScript 重建、生产构建和固定端口扩展 Chrome E2E 通过；不改变运行时代码、API、模型、规则或回放结果。准确提交 `5e4f441cb7f10fe3254543f9f42294b4498078e3` 的工作流 `44335294740` 第三次运行中 backend、frontend、browser-e2e、flink、containers 五项均成功，详见 [修复专项](docs/v0.6.13-test-build-fix.md)。

本项目计划基于多资产行情、宏观指标、事件日历和舆情文本，建设覆盖数据接入、统一存储、实时特征计算、市场状态识别、风险预警和可视化的分布式监控平台。

## 项目最终目的

MarketLens 要解决的不是“让 AI 猜明天涨还是跌”，而是：

> 把分散的行情、宏观事件和文本信息整理成可追溯的证据，识别当前处于什么市场环境，在波动、资产联动或状态切换出现异常时及时提示，并解释为什么提示。

最终用户应当能够通过一个 Web 平台完成三件事：

1. **判断环境**：市场当前更像趋势上涨、高波动还是其他状态，主要依据是什么。
2. **发现风险**：哪些指标越过历史异常阈值，哪些资产联动或市场状态发生了变化。
3. **理解并复核**：查看相关行情、特征、预警规则和后续可能关联的新闻/宏观证据，而不是只看到一个无法解释的 AI 结论。

项目定位为市场监控与研究决策支持，**不直接给出买卖指令，不以自动交易或收益率为目标**。风险预警表示“值得关注的统计异常”，不表示风险事件必然发生。

## 我们使用什么数据

全部数据来自赛题提供的历史数据，原始文件只读保留，不移动、不改写。

| 数据类别 | 当前规模 | 在项目中的用途 |
| --- | --- | --- |
| 多资产行情 | 39 个可用资产，314,318 条有效行情 | 计算收益、波动、动量、趋势和资产相关性，是当前市场状态模型的主要输入 |
| 宏观指标 | 31 个 sheet，104,122 条记录 | 后续补充宏观环境特征；字段含义和发布日期需逐项核实 |
| 宏观事件日历 | 185,753 条记录 | 后续按实际公布时间关联宏观事件，不能把统计期误当作发布日期 |
| 商品期货日成交额 | 1,924 条记录 | 后续补充商品市场活跃度和流动性观察 |
| 新闻 | 900,704 条逻辑记录 | 后续做文本检索、事件证据和情绪/主题研究 |
| 科技社媒帖子 | 41,413 条记录 | 后续观察科技主题传播及相关事件证据 |
| 公众号文章索引 | 7,218 条记录 | 按日期、标题、链接和相关方检索；不是文章全文 |
| 全球研究摘要 | 1,000 篇 Markdown | 后续用于研究观点检索和证据整合 |

当前只有**多资产行情**进入市场状态和预警模型。其他数据已经完成接入、检索和原始对象归档，但不能因为“已经入库”就声称已经增强模型。

## 从数据到结果的分析链路

```text
赛题原始文件
  → 文件发现、流式解析、质量检查与原始归档
  → 按事件时间组织数据，保留来源与血缘
  → 行情清洗和滚动特征计算
  → walk-forward 市场状态识别
  → 确定性规则生成风险预警
  → Web 看板、历史回放与证据复核
  → 后续由 LLM 整合文本证据并生成可降级解释
```

具体分为四层：

### 1. 数据层：先保证数据可信、可查、可追溯

- CSV 使用标准解析器流式读取，Excel 处理目标工作簿，保留原始字段、空值和异常证据。
- 建立文件、记录、标签、导入批次、日期和字段统计，支持分页与组合筛选。
- 使用内容哈希和迁移基线检查“总数没变但内容变了”等隐蔽问题。
- 宏观值按公布时间、文本按发布时间进入模型，防止在历史分析中使用当时尚不可知的信息。

### 2. 特征层：把价格变成可比较的市场指标

当前真实计算：

- 市场收益：各价格资产对数收益的横截面均值。
- 波动率：市场收益的 20 日滚动标准差，再年化。
- 动量：各资产 60 日涨跌幅的均值。
- 趋势：价格相对 20 日均线的偏离程度。
- 相关性：60 日窗口内资产收益成对相关系数的均值。

债券 `yield` 不作为价格处理；不同资产保留自己的交易日历，不为了对齐而伪造行情。

### 3. 判断与预警层：模型负责识别，规则负责提示

- 使用滚动历史窗口内的 StandardScaler、PCA 和 KMeans 识别市场状态。
- 每个识别日的训练数据严格早于该日，降低未来数据泄漏风险。
- 根据历史分位数识别高波动、相关性异常，并检测市场状态切换。
- 每条结果保留事件日期、模型版本、特征、状态和预警，便于复核。

后续 LLM 只负责文本结构化、证据整合和自然语言解释，**不直接修改数值特征、市场状态或预警等级**。

### 4. 展示与验证层：不仅给结论，还能重放过程

- Web 平台展示市场总览、状态时间轴、特征、预警和数据中心。
- 历史回放逐日提供当时可见的数据，再计算特征、状态和预警，不是简单播放预计算答案。
- 本地直连用于快速开发与结果基准；Kafka 验证事件传输；Flink 验证日窗口、乱序迟到和故障恢复。

## 技术路线总览

| 层次 | 技术选型与职责 |
| --- | --- |
| 领域与模型 | Python、NumPy、pandas、scikit-learn；`market_core/` 独立实现数据、特征、状态与预警，不依赖 Web 框架 |
| 服务接口 | FastAPI、REST、GraphQL、WebSocket、OpenAPI；`server/` 负责配置、存储、组装和接口 |
| 前端 | React、TypeScript、Vite、ECharts；只展示真实 API 数据 |
| 本地持久化 | SQLite 是默认主读与迁移基线，支持全量/增量导入、分页、标签和模型快照 |
| 分布式存储 | ClickHouse 支持显式主读和按来源代次在线发布；MySQL 管理元数据，MinIO 保存原始对象，Redis 8.0.5 提供可回源热点缓存 |
| 事件与流处理 | Kafka 负责事件传输与重放，Flink 负责事件时间窗口、去重、迟到分流、检查点与 Savepoint |
| 智能增强 | 暂定 DeepSeek，用于文本理解、证据整合和解释；尚未接入，且不是核心链路依赖 |
| 部署与治理 | Compose、Nginx、三个业务服务、JWT 权限及共享限流/审计已验收；订阅连接租约已部署并通过用户体验验收，见 [连接治理](docs/v0.3.4-connections.md) |

## 为了什么结果，目前达成了什么效果

### 最终交付结果

- 一个可以浏览、筛选和追溯多源数据的数据中心。
- 一套可复现的市场状态判断与风险预警结果。
- 一个能观察时间推进、异常变化和触发证据的 Web 监控平台。
- 一套可验证数据一致性、时间正确性、故障恢复和部署能力的工程链路。
- 后续增加有证据、可降级的智能分析，而不是独立聊天机器人。

### 已经真实验证的工程效果

- 1,046 个输入文件全部接入，共 1,556,492 条逻辑记录，首次全量导入无失败文件。
- 真实行情特征、walk-forward 市场状态和规则预警已经形成完整闭环。
- 数据中心能够服务端分页、组合筛选和展示友好内容，不需要向浏览器一次加载整库。
- 本地、Kafka、Flink 三通道在固定四日真实回放中结果一致；Flink Savepoint 停止与恢复已验证。
- SQLite 全量迁移基线重复核对通过；MySQL 元数据和 MinIO 原始对象已完成全量迁移，1,046 个对象独立回读哈希通过。
- ClickHouse 已完成真实全量迁移与双读；新增按来源代次的在线发布后，真实研究文件连续重发通过内容摘要、计数和全局典型查询核对。
- SQLite 与 ClickHouse 两种显式主读的五组真实 API 结果一致，两实例同日真实回放结果一致；Redis 已验证命中、版本失效和故障回源。
- `v0.3.4` 非有限值批次的自动化回归为后端 131 项、前端 20 项通过，Python 分支覆盖率 76.33%，前端生产构建通过；账号权限、共享限流/审计、连接租约和计算并发均已通过用户验收。早期历史非有限值已在 REST、WebSocket、持久化读取和前端类型中统一为缺失值，真实 2015-01-05 回放及 Chrome 验收通过，用户已明确验收完毕；既有并发记录见 [计算并发说明](docs/v0.3.4-replay-capacity.md)。
- `v0.3.3` 的默认八个容器服务已真实启动并完成全量导入；全部 1,046 个对象回读、Kafka/Flink 容器回放、Nginx WebSocket、真实 Chrome 和 Redis 停服回源均已验收。`v0.3.4` 新增独立数据、特征状态与预警服务后，默认编排为十一个服务；跨进程查询、真实回放、WebSocket 和停止/恢复均已验收。

这些效果证明的是**数据处理、模型链路和工程可靠性**，不代表已经获得投资收益、预测准确率优势或生产级高可用能力。

2026-11-02 入口评估与账号权限已通过用户验收：本阶段保留 Nginx + FastAPI，见 [评估报告](docs/v0.3.4-gateway-evaluation.md) 与 [选型 ADR](docs/adr-001-api-entrance.md)。用户已创建正式管理员，原身份库保持不变。Redis 共享配额、管理员审计页、订阅连接上限、回放计算并发、Kafka/Flink 异常治理、依赖监控与 Redis 熔断均已通过用户验收；配置与故障边界见各专项文档。Compose 默认开启认证，其他首次部署按 [认证说明](docs/v0.3.4-authentication.md) 设置账号。预警规则与证据批次为后端 150 项、前端 23 项，分支覆盖率 77.22%；真实规则、证据、首页一致性、重启、回滚及用户页面体验验收均通过。本批已本地提交，尚未推送。

补充治理批次的工程验证已完成：审计支持到期 MinIO 归档、在线保留下限、SHA-256 回读与按需查看；目录采用进程内有界 LRU + Redis 两级缓存，不为无目录读取的 Flink 强行引入 Caffeine；状态页新增 120 日特征热力图。后端 155 项、前端 26 项通过，分支覆盖率 77.17%，真实 ClickHouse/Redis/MinIO 验收通过，用户已确认提交本批。详见 [补充治理记录](docs/v0.3.4-supplemental-governance.md)。

宏观与文本背景批次已完成工程验证：预警证据只关联前一状态日的经济日历和公众号，保留来源时间口径，不参与模型或规则；新闻、指标、研究和社媒在时间语义未核实前继续排除。后端 158 项、前端 26 项通过，分支覆盖率 77.34%，真实日期与数据服务故障降级验证通过，右侧证据抽屉已通过用户页面验收。详见 [背景证据记录](docs/v0.3.4-context-evidence.md)。

性能与 CI 批次已形成首轮基线：顺序 API p95 为 16–27ms，100 路并发 p95 为 1.84–2.33s；单体 WebSocket 推送 p95 为 14.67ms；两日三通道结果一致但吞吐远低于 10 万条/秒目标，未宣称性能全面达标。后端 160 项、前端 26 项、真实 Chrome E2E 完整流程通过，覆盖率 77.25%。详见 [性能基线](docs/v0.3.4-performance.md) 与 [CI/E2E 说明](docs/v0.3.4-ci-e2e.md)。

### 2026-11-11 前端重构与发布准备

本批重构首页、桌面/移动工作台与统一视觉，加入哈希路由、权限导航、资产筛选、CSV 导出、特征历史图和错误重试；修复非有限行情、缺失资产统计及回放初始化覆盖用户日期的问题。安全修复后锁定 ECharts 6.1.0、Vite 6.4.6、Vitest 4.1.12。后端 162 项、前端 34 项及真实 Chrome 完整流程通过，分支统计模式总体覆盖率 77.31%，生产/容器构建通过，npm 官方审计无已知漏洞。

最新验收与剩余门槛统一见 [正式版准备清单](docs/release-readiness.md)、[数据质量报告](docs/data-quality-report.md)、[ER 与数据流](docs/data-model.md) 与 [v1.0.0 最终验收记录](docs/compose-v100-acceptance-2026-12-31.md)。旧的汇报 PDF、视频、PPT、答辩稿及其源稿/导出脚本已按用户授权清理，后续由团队自行制作；本批历史版本仍不等同于竞赛正式提交。

### 浅色金融终端重构（用户授权本地提交，版本保持 0.3.4）

在 `v0.3.4` 已发布基线之后，当前工作区进一步将首页、市场、状态、特征、预警、回放、数据中心、登录和系统管理统一为浅色专业金融终端：顶栏与深色侧导航、高密度表格、资产目录三栏研究布局、红涨绿跌和紧凑移动端。账号权限、审计记录、系统监控纳入 `#/accounts`、`#/audit`、`#/system` 哈希路由，支持刷新和浏览器后退。页面继续使用真实 API，不加入模拟实时报价或交易功能。

前端按页面拆分懒加载模块，普通折线图与状态散点/热力图分别注册，共享图表销毁和尺寸监听；预警证据抽屉支持键盘焦点循环，回放技术耗时按需展开。顶部账号栏使用固定定位，桌面和移动端分别保留 52/50px 内容空间，修复主页滚动到底部时顶栏向上裁切的问题；浏览器回归同时检查定位方式、完整可见性和顶部坐标。2026-11-11 用户明确要求保存当前本地状态，本批据此授权本地提交，版本保持 `0.3.4`，不移动既有标签；本次未推送，不补记用户页面体验结果，也不表示 `v1.0.0` 或赛题性能达标。

当前工作区实测：后端 162 项、前端 39 项测试通过，Python 分支统计总体覆盖率 77.31%；一条扩展 Chrome 全流程通过，覆盖管理路由、全部主要页面、真实两日回放及移动退出登录。生产构建、前端 Docker 镜像和 Flink Maven 构建通过，npm 官方审计 0 个已知漏洞。最大图表共享包约 480.07kB，已消除 500kB 构建提示。新终端可通过 `http://localhost:5175` 预览，代理真实后端 readiness 为 200；原 `5173` 环境未替换，仍需用户登录实际体验。

### 尚未达成

- 新闻、社媒、宏观和商品数据尚未进入回放模型。
- LLM 助手、OAuth2/OIDC 与行级权限尚未完成；已有 Redis 共享限流与协作式租约不等于完整身份平台或资源硬隔离。
- 当前处理的是历史数据回放，不是实时行情；单节点 Kafka/Flink 也不是高可用集群。
- ClickHouse 冷查询和 Redis 热缓存尚未达到正式版性能目标，完整模型回测、性能和故障恢复报告尚未形成。

## 后续版本计划

后续任务统一见 [版本路线与交付计划](docs/roadmap.md)：`v0.3.5` 正确性修复 → `v0.4.0` 数据与特征治理 → `v0.5.0` 性能优化 → `v0.6.0` 模型与应用效果 → `v0.9.0` 候选交付验收 → `v1.0.0` 正式交付。自定义看板、CEP、完整特征平台与 LLM 解释助手暂列 `v1.1.0` 扩展，强制要求不得延后。

竞赛截止 2026-12-31，正式版目标 12-28，保留提交缓冲；日期是计划，发布依赖实际验收。后续候选须按准确提交重新验收，旧标签不移动。

`v0.3.5` 状态身份专项已实现跨重训中心对齐，区分局部簇编号与稳定身份，并为旧回放保留原算法。真实历史切换预警 525→500（减少 27、增加 2，均在重训边界），数值计算和两类分位数预警一致；这不代表金融误报率已经改善。实现、兼容边界和验证见 [专项报告](docs/v0.3.5-regime-identity.md)，效果标注方法见 [评估协议草案](docs/model-evaluation-protocol.md)。本批已获用户初步验收及提交/推送授权；协议团队确认、人工标注和镜像重建仍待完成。

## 当前状态

当前整理批次 `v0.7.5` 测试版，范围与限制见 [本批说明](docs/releases/v0.7.5.md)；`v0.6.19` 是此前已推送但远端 backend 失败的版本，`v0.6.0` 初始标签含锁文件缺陷，不应部署。最终源码完整空卷复验、性能、金融事件效果与竞赛终稿仍待完成。以下 `v0.3.3` 阶段 A～E 的部署与空卷复验为历史验收记录：

- 1,046 个输入文件全部登记并导入本地 SQLite，共 1,556,492 条逻辑记录，首次全量导入无失败文件。
- 39 个可用资产包含 314,318 条行情记录；新闻 900,704 条、科技 41,413 条、宏观日历 185,753 条、研究摘要 1,000 篇，指标工作簿 31 个 sheet 全部处理。
- 数据中心按类型提供时间覆盖、预聚合记录量趋势、字段目录和友好内容列表；原始文件与字段下沉到核对区，HTML 不会注入页面。
- 概览统计随流式导入更新，旧数据库可从已入库记录回填；类型与文件明细均按日期倒序、服务端分页，每页默认 20 条，不把整库发送到浏览器。
- 数据中心支持确定性主题与结构标签，最多同时选择 5 个标签，支持任一标签并集、全部标签交集、组合筛选后的去重总数和记录级标签；可与类型、标题、日期和文件共同筛选。标签只用于检索，不表示情绪或投资判断。
- 行情首页使用轻量摘要、近期预警与最多五条收盘序列。研究页面与数据中心按需加载，记录检索保持服务端分页。
- 计算市场收益、20 日年化波动率、60 日动量、趋势和资产相关性。
- 使用滚动训练窗口内的 StandardScaler、PCA 与 KMeans 逐日识别状态，训练数据严格早于识别日。
- 生成高波动、相关性异常和状态切换预警，提供 REST、GraphQL、WebSocket 和 OpenAPI。
- 真实历史回放按事件日期逐日读取行情，只使用当日及此前历史重新计算特征、状态和预警；支持范围选择、暂停、继续、0.5～10 倍速和重开。会话、逐日结果、运行证据和恢复状态持久化到 SQLite；后端重启后可从已保存位置继续，WebSocket 重连按序列号补拉，控制接口支持幂等键。
- 回放支持本地直连、Kafka 事件和 Flink 窗口三种通道。单节点 Kafka 4.3.2 KRaft 与 `aiokafka` 已实际联通，日批次按日期作 key，消费者去重、缓存乱序、重试并在模型处理成功后手动提交连续位点。
- Flink 2.2.1 每次回放运行使用独立 Java 作业、消费者组和事件时间水位线，完成 1d 窗口、去重和迟到分流。后端等待作业与首检查点就绪后发送行情；正常完成时先触发并等待最终 Checkpoint、确认输入消费组位点已提交，再按作业 ID 停止并生成 Savepoint。连续运行、重开、乱序迟到、三通道一致性和 Savepoint 恢复均已验证；页面展示运行与作业证据。
- `v0.3.4` 已拆分 REST 路由，增加请求 ID、稳定错误码、结构化日志、readiness 和进程内延迟指标；回放快照与页面增加运行 ID、结果序列、恢复状态、Flink 作业 ID、Savepoint、模型初始化、通道初始化及逐日阶段耗时。
- 首页与工作台支持双向导航、平滑过渡、锚点滚动和精确回到顶部。

本地默认 SQLite，`STORAGE_MODE=distributed` 可显式切换 ClickHouse；Kafka/Flink 为单节点验证环境。三个业务服务已独立部署，逐日回放预警仍调用同一纯规则。本批共享身份模块使用独立 SQLite 库；OAuth2/OIDC、行级权限和 LLM 助手尚未实现。Compose 不是高可用系统。

**已知问题：** Flink 连续回放的全局水位线缺陷已修复，但每运行独立作业会增加启动与首检查点等待，小数据逐日回放仍慢于本地。ClickHouse 冷查询约 0.75–1.63 秒，当前分布式 Redis 热查询约 36–71ms，未达正式版 `<10ms` 热访问目标。真实单文件在线重发及全局核对约 30.7 秒，仍有派生刷新与全量核对开销。后续按 [v0.3.4 任务书](docs/v0.3.4-plan.md) 分阶段测量和优化，不通过牺牲一致性或容错提速。

## 本地启动

要求：Windows + Conda + Node.js。以下命令在仓库根目录的 Git Bash 中执行。

只需检查页面时，可在安装依赖后运行 `npm --prefix web run dev`。该默认测试入口会联动启动独立合成后端 `18000` 和 Vite `5174`，访问 `http://127.0.0.1:5174`；合成数据与临时身份库不读取正式数据或账号。需要连接下方真实后端时改用 `npm --prefix web run dev:frontend`，不要使用默认合成预览代替真实数据验收。

```bash
# 首次创建环境；已存在时跳过
conda create -n fintech python=3.12 pip -y
conda run -n fintech python -m pip install -r requirements-dev.txt

# 可选：复制本地私有配置；config.json 与 server/data/ 不会进入 Git
cp server/config.example.json server/config.json

# 首次执行全量导入；后续运行会跳过未变化文件，概览统计随导入生成
PYTHONPATH="C:/Users/15214/Desktop/project/fintech/server;C:/Users/15214/Desktop/project/fintech" PYTHONUTF8=1 C:/ProgramData/miniconda3/envs/fintech/python.exe -m app.services.import_data

# 仅旧版数据库需要：从已入库记录回填概览统计，不重新导入原始文件
PYTHONPATH=".;server" PYTHONUTF8=1 conda run -n fintech python -m app.services.import_data --rebuild-stats

# 启动后端，首次初始化需要计算真实历史特征
PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.main:app --app-dir server --host 127.0.0.1 --port 8000
```

另开终端启动连接真实后端的前端：

```bash
cd web
npm install --cache .npm-cache
npm run dev:frontend
```

访问 `http://127.0.0.1:5174`。后端 OpenAPI 文档位于 `http://localhost:8000/docs`，GraphQL 位于 `http://localhost:8000/graphql`。`npm run dev` 保留给上述独立合成前后端预览，两种前端开发方式均固定测试端口 `5174`。

上述命令默认保留本地单体目录、模型、预警与回放。需要在本地验证多服务模式时，依次启动数据服务、特征状态服务、预警服务，再启动只负责兼容接入的主后端：

```bash
PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.data_service:app --app-dir server --host 127.0.0.1 --port 8001

DATA_SERVICE_URL=http://127.0.0.1:8001 \
  PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.feature_service:app --app-dir server --host 127.0.0.1 --port 8002

FEATURE_SERVICE_URL=http://127.0.0.1:8002 \
  PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.alert_service:app --app-dir server --host 127.0.0.1 --port 8003

DATA_SERVICE_URL=http://127.0.0.1:8001 FEATURE_SERVICE_URL=http://127.0.0.1:8002 ALERT_SERVICE_URL=http://127.0.0.1:8003 \
  PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.main:app --app-dir server --host 127.0.0.1 --port 8000
```

数据、特征状态和预警服务文档分别位于 `http://localhost:8001/docs`、`http://localhost:8002/docs` 和 `http://localhost:8003/docs`，前端仍只访问原地址。远程调用有界超时不自动重试；不可用返回明确 503。主后端在远程模式不创建第二份模型或回放管理器。

## 容器与分布式主读

**先准备数据位置**：官方数据默认放在项目根目录的 `competition-data/`，也可以用 `COMPETITION_DATA_ROOT` 指向其他位置。原始数据只读挂载，**不会复制进镜像**；没有官方数据时请先按下文交付数据包，不要只启动一个空系统。需要 Docker Desktop 或 Docker Engine + Compose v2。

**Windows 一键启动：**

```powershell
.\scripts\start.cmd
```

**Git Bash / Linux / macOS 一键启动：**

```bash
bash scripts/start.sh
```

`start.cmd` 通过 `powershell.exe -ExecutionPolicy Bypass` 调用同目录脚本，避免 Windows 默认执行策略阻止启动。脚本仅在缺少 `.env` 时从 `.env.example` 生成随机本地强密码，已有 `.env` 不会被覆盖；随后要求可用的 Python 3 在宿主机把官方研究摘要转换为短文件名副本（可用 `MARKETLENS_PYTHON` 指定解释器），再执行 `docker compose up -d --build`。默认页面为 `http://localhost:5173`，后端为 `http://localhost:8000`；首次全量导入和模型初始化约需十几分钟，可用 `docker compose logs -f bootstrap backend frontend` 查看进度。首次访问按页面创建首位管理员。

如需手工控制，已有合规 `.env` 时先准备宿主机短文件名副本，再启动 Compose：

```bash
python scripts/prepare_research.py
docker compose config
docker compose up --build
```

官方研究摘要有 2 个 Windows 文件名分别为 273 和 256 个 UTF-8 字节，超过 Linux 单路径分量 255 字节上限；Windows Docker Desktop 在目录列举报 `EIO`，因此不能直接在容器内读取原目录。`scripts/prepare_research.py` 在宿主机把内容原样复制为短文件名，并用 sidecar 保留原始文件名；派生目录位于被 Git 忽略的 `server/data/container-sources/research`，可用 `RESEARCH_PREPARED_ROOT` 覆盖。`prepare-research` 一次性服务只把这份宿主机派生副本同步进独立命名卷，并校验清单与 1,000 个源、2,001 个文件；不再静默跳过缺失摘要。Linux 上若没有宿主机副本，Docker 仍可读取原始目录并回退到容器内生成。主编排文件为赛题要求的 `docker-compose.yaml`，不另维护一份重复的 `compose.yaml`。默认编排共十三个服务（含 `prepare-research` 和 `bootstrap` 两个一次性任务）；内部服务只在 Compose 网络暴露，主后端统一代理数据、特征和预警接口。精简开发、可选 Flink、在线增量发布、故障验收和 SQLite 回退见 [阶段 E 部署与验收](docs/stage-e-deployment.md)。

命名卷在普通 `down` 后保留，没有备份不要执行 `down -v`。关闭恢复使用普通 `down` 后 `up -d --wait`，不要对包含一次性初始化任务的整套编排直接 `restart`，因为它不会重新按 `depends_on` 排序，可能让主题初始化或 JAR 上传早于依赖就绪。

如需首次启动直接交付管理员，可在私有 `.env` 设置 `AUTH_INITIAL_ADMIN_USERNAME` 和 `AUTH_INITIAL_ADMIN_PASSWORD`。它们只在空身份库创建管理员，已有账号时忽略且不重置密码；留空则保留一次性注册流程。密码不得写入源码、文档、日志或 Git。

本机 HTTP 验收保留 `AUTH_COOKIE_SECURE=false`。经 HTTPS 部署时，必须由受信反向代理终止 TLS，设置 `AUTH_COOKIE_SECURE=true`，并把 `CORS_ORIGINS` 配置为浏览器实际使用的完整 HTTPS Origin（协议、主机和非默认端口必须一致）；该白名单同时约束 Cookie 写操作和 WebSocket Origin。公网只暴露受信 HTTPS 入口，不直接发布主后端、三个业务服务或 Redis、ClickHouse、MySQL、MinIO、Kafka、Flink 端口。当前单节点 Compose 尚未提供 OAuth2/OIDC、MFA、密钥轮换和高可用，不得据此宣称可安全暴露公网的生产系统。

固定合成预览可用被忽略的 `server/data/preview-admin.json` 和持久身份库复用同一管理员：`python server/benchmarks/e2e_server.py --auth-database server/data/preview-auth/auth.db --admin-credentials server/data/preview-admin.json`。凭据文件由交付侧一次性生成，不进入 Git；默认 E2E 仍使用独立临时身份库。

## 可选：启动本地 Kafka 事件通道

默认使用本地直连，不需要 broker。Kafka 验证需要 Java 21；将 [Apache Kafka 4.3.2](https://dlcdn.apache.org/kafka/4.3.2/) 的 `kafka_2.13-4.3.2.tgz` 下载并解压到被 Git 忽略的 `server/data/kafka/`。以下命令在仓库根目录的 Git Bash 执行：

```bash
KAFKA_HOME=server/data/kafka/kafka_2.13-4.3.2
cp server/kafka.example.properties server/data/kafka/kraft.properties
CLUSTER_ID=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)
"$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c server/data/kafka/kraft.properties

# 保持此进程运行；显式 file URI 用于避免 Windows 路径被 Log4j 误解析
KAFKA_LOG4J_OPTS="-Dlog4j2.configurationFile=file:///$(pwd -W)/$KAFKA_HOME/config/log4j2.yaml" \
  "$KAFKA_HOME/bin/kafka-server-start.sh" server/data/kafka/kraft.properties
```

另开终端创建单分区主题：

```bash
KAFKA_HOME=server/data/kafka/kafka_2.13-4.3.2
KAFKA_LOG4J_OPTS="-Dlog4j2.configurationFile=file:///$(pwd -W)/$KAFKA_HOME/config/tools-log4j2.yaml" \
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic marketlens.replay.days.v1 --partitions 1 --replication-factor 1
```

使用 `KAFKA_ENABLED=true` 启动后端；也可用 `KAFKA_BOOTSTRAP_SERVERS` 和 `KAFKA_TOPIC` 覆盖地址与主题，或在私有 `server/config.json` 中设置 `kafka.enabled`。启动后在“历史回放”选择“Kafka 事件”。`/api/kafka/status` 只表示配置和按需连接方式，实际可用性以生产、消费和位点提交成功为准。

## 可选：启动 Flink 日窗口与容错

需要 Java 17 和 Kafka。下载 [Flink 2.2.1](https://dlcdn.apache.org/flink/flink-2.2.1/) 到 `server/data/flink/flink-2.2.1`，下载 Maven 到 `server/data/maven/`。在仓库根目录执行：

```bash
# 编译 Java 作业；按本机 Maven 路径调整
server/data/maven/apache-maven-3.9.16/bin/mvn -f flink/pom.xml package

# Windows + Git Bash；已运行时会直接返回
bash server/start-flink.sh

# 创建正常窗口与迟到主题，并禁止按墙钟时间自动清理历史回放
KAFKA_HOME=server/data/kafka/kafka_2.13-4.3.2
export KAFKA_LOG4J_OPTS="-Dlog4j2.configurationFile=file:///$(pwd -W)/$KAFKA_HOME/config/tools-log4j2.yaml"
for topic in marketlens.features.days.v1 marketlens.replay.late.v1; do
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
  "$KAFKA_HOME/bin/kafka-configs.sh" --bootstrap-server 127.0.0.1:9092 \
    --alter --entity-type topics --entity-name "$topic" --add-config retention.ms=-1
done
```

通过 Flink REST 上传 JAR。正常回放不需要手工提交作业，后端会为每个 `run_id` 独立提交并管理生命周期：

```bash
curl --request POST --form "jarfile=@flink/target/marketlens-flink.jar" http://127.0.0.1:8081/jars/upload
```

手工诊断时使用 Flink 2.2.1 的 `programArgsList` 数组，并把参数名和值分开；`sessionId` 与 `runId` 必填。用上传响应中的 JAR ID 替换 `JAR_ID`：

```bash
JAR_ID=替换为上传响应中的ID
curl --request POST --header "Content-Type: application/json" \
  --data '{"entryClass":"com.marketlens.flink.DailyWindowJob","parallelism":1,"programArgsList":["--bootstrapServers","127.0.0.1:9092","--inputTopic","marketlens.replay.days.v1","--outputTopic","marketlens.features.days.v1","--lateTopic","marketlens.replay.late.v1","--checkpointInterval","5000","--checkpointDir","file:///C:/Users/15214/Desktop/project/fintech/server/data/flink/checkpoints","--sessionId","manual-session","--runId","manual-run"]}' \
  "http://127.0.0.1:8081/jars/$JAR_ID/run"
```

使用 `KAFKA_ENABLED=true FLINK_ENABLED=true` 启动后端，在“历史回放”选择“Flink 窗口”。后端等待作业 RUNNING 和首个检查点后发送行情，窗口结果通过 Kafka 事务提交，后端以 `read_committed` 消费。控制事件以最后事件日期加 3 天推进本运行水位线，不进入窗口或模型。正常完成时先触发并等待最终 Checkpoint，并等待输入消费组提交本运行全部输入后，再通过 `POST /jobs/{jobid}/stop` 生成 Savepoint；恢复时使用相同 JAR、运行参数和 `savepointPath`。当前 REST 配置只表示按需连接，实际可用性以作业、检查点和回放结果为准。

## 测试与构建

```bash
PYTHONUTF8=1 conda run -n fintech python -m pytest --cov=market_core --cov=server/app --cov-report=term-missing server/tests

# 只读生成真实行情稳定性汇总与逐日结果；不加载运行数据库
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/regime_stability.py

# 只读生成真实研究案例并核对对应两日本地回放
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/research_case_audit.py

# 隔离真实 Redis 热特征基准；先准备本机 Redis 16379 并释放固定 HTTP 18000
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/feature_cache_performance.py --output server/data/benchmarks/feature-cache-performance.json

# 真实 Chrome 页面冷/热加载基准；先停止所属固定 5174/18000 预览
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/page_performance.py --output server/data/benchmarks/page-performance.json

cd web && npm test && npm run build

# 独立合成数据环境；本地已有 Chrome 时可直接运行
cd web && npm run test:e2e
# 干净环境首次安装 Playwright Chromium
cd web && npm run test:e2e:install && npm run test:e2e
```

## 文档

- [其他模型项目接手关键词](docs/handoff-keywords.md)：可复制提示词、当前基线、红线、强制缺口与复核命令。
- [v0.6.10 页面加载性能专项](docs/v0.6.10-page-performance.md)：9 页真实 Chrome 冷/热加载、Slow 4G、限流感知间隔和测量边界。
- [v0.6.11 研究工作区专项](docs/v0.6.11-research-workspace.md)：账号级筛选、观察列表和走势范围保存，权限边界与真实刷新恢复验证。
- [v0.6.12 研究链接专项](docs/v0.6.12-research-links.md)：版本化筛选链接、接收者资产裁剪、未保存分享视图与恢复验证。
- [v0.6.13 干净构建修复](docs/v0.6.13-test-build-fix.md)：远端构建失败、Testing Library 参数兼容和完整复验。
- [v0.6.9 Redis 热特征性能专项](docs/v0.6.9-redis-feature-performance.md)：真实 Redis 主口径、HTTP 参考、权限/故障检查和保留缺口。
- [v0.6.7 同口径性能前后对照专项](docs/v0.6.7-performance-baseline-comparison.md)：基线血缘、变化量和真实对照。
- [v0.6.6 价格面板复用与单日性能优化专项](docs/v0.6.6-feature-window-performance.md)：真实前后 p95、精确结果对照与优化边界。
- [v0.6.5 单日计算性能专项](docs/v0.6.5-model-computation-performance.md)：真实单日计时、重训分组、初始化边界与报告血缘。
- [v0.6.4 覆盖敏感性消融专项](docs/v0.6.4-coverage-sensitivity.md)：五档门槛、真实保留/排除数量与输出过滤边界。
- [v0.6.3 研究案例开发专项](docs/v0.6.3-research-case.md)：真实规则案例、覆盖警示、回放深链与真实两日一致性。
- [v0.6.2 模型卡开发专项](docs/v0.6.2-model-card.md)：真实输入覆盖、缺失日期、资产明细与未完成边界。
- [v0.6.0 模型稳定性开发专项](docs/v0.6.0-regime-stability.md)：固定参数网格、真实行情结果、只读报告 API 与未完成金融效果边界。
- [总体架构设计](docs/architecture.md)：项目架构基线与模块职责。
- [v0.3.x 阶段计划](docs/v0.3.x-plan.md)：真实历史回放、Kafka/Flink、分布式存储的实施顺序与验收标准。
- [v0.3.3 任务书](docs/v0.3.3-plan.md)：MySQL、ClickHouse、Redis、MinIO、数据分层血缘、迁移与 Docker Compose；阶段 A～E 及干净空卷验收已完成并发布。
- [存储契约与迁移基线](docs/storage-contracts.md)：SQLite/后续存储的统一边界、全量内容摘要和迁移核对方法。
- [阶段 B 存储运行与验收](docs/stage-b-storage.md)：MySQL/MinIO 启动、全量迁移、幂等重跑与真实回读校验。
- [阶段 C ClickHouse 运行与验收](docs/stage-c-clickhouse.md)：WSL 2 启动、分层 schema、全量影子迁移与真实双读结果。
- [阶段 D Redis 运行与验收](docs/stage-d-redis.md)：热点缓存、内容版本失效、故障回源与真实 API 验证。
- [阶段 E 部署与验收](docs/stage-e-deployment.md)：Docker/Compose、在线增量发布、主读切换、回退、干净空卷复验和后续事项。
- [P6 权限、安全与部署验收](docs/p6-security-acceptance-2026-12-10.md)：真实权限矩阵、受限账号导出修复、敏感信息与 HTTPS 部署边界。
- [v0.6.27 发布说明](docs/releases/v0.6.27.md)：全量来源质量、独立候选回归与准确镜像构建。
- [v0.6.26 发布说明](docs/releases/v0.6.26.md)：准确源码、完整 Docker 构建、权限矩阵与真实 Chrome 导出复验。
- [v0.3.4 发布说明](docs/releases/v0.3.4.md)：测试版范围、验证结果、升级与正式版缺口。
- [v0.3.4 任务书](docs/v0.3.4-plan.md)：原始目标、分批记录与测试版范围收口；未完成项转入后续开发。
- [v0.3.4 首批观测与基准](docs/v0.3.4-observability.md)：请求契约、路由指标、回放计时、三通道实测和连续 Flink 水位线修复。
- [v0.3.4 回放持久化与恢复](docs/v0.3.4-replay-persistence.md)：SQLite 会话结果、重启恢复、断线补拉、幂等控制及真实验收。
- [v0.3.4 Kafka/Flink 异常治理](docs/v0.3.4-replay-faults.md)：broker 重启、租约丢失、进程崩溃、遗留作业精确清理与 Savepoint 接管。
- [v0.3.4 依赖监控与 Redis 熔断](docs/v0.3.4-dependencies.md)：六类依赖探针、管理员监控页、读取降级与写操作失败关闭。
- [v0.3.4 预警规则与证据链](docs/v0.3.4-alert-rules.md)：确定性阈值、规则版本、历史版本恢复、审计和当日状态证据。
- [v0.3.4 宏观与文本背景证据](docs/v0.3.4-context-evidence.md)：前一状态日时间边界、来源时间口径、排除类型与故障降级。
- [v0.3.4 性能与资源基线](docs/v0.3.4-performance.md)：API/并发、WebSocket、三通道结果与未达标边界。
- [v0.3.4 CI 与持续浏览器 E2E](docs/v0.3.4-ci-e2e.md)：GitHub Actions、合成数据环境、真实 Chrome 全流程。
- [AGENTS.md](AGENTS.md)：数据口径、竞赛约束和开发注意事项。
- 根目录的赛题 PDF 与发布 PPT：正式竞赛要求及评分依据。

后续应在文档中补充数据口径、API、模型验证、部署和测试方法；功能实现后同步更新本文档。

## 开发与模型配置

- 本地环境为 Conda `fintech`，使用 Python 3.12；依赖固定在 `requirements*.txt`。
- Docker Compose 仍是竞赛要求的交付与验收方式，本地 Conda 环境不替代容器化部署。
- LLM 暂定使用 `deepseek-v4.1flash`，仅用于文本理解、证据整合、解释与问答，本轮尚未接入。
- API 基础地址和模型可用性尚未验证，首次实现调用时需确认。
- 本地敏感配置可放入 `.env` 或被忽略的 `server/config.json`，不得提交真实 API Key；`.env.example` 只提供无密钥模板。
- `server/data/` 保存 SQLite 快照等运行时产物，原始赛题数据仍保留在 `competition-data/`。

## 版本约定

版本号采用 `v主版本.次版本.修订号`，通过 Git 标签标记可运行版本。每个获用户初步验收、准备提交推送的功能/修复批次同步递增软件版本和标签；同系列按 `v0.4.0 → v0.4.1 → v0.4.2 → v0.4.3 → v0.4.4 → v0.5.0 → v0.5.1 → v0.6.0 → v0.6.1 → v0.6.2 → v0.6.3 → v0.6.4 → v0.6.5 → v0.6.6 → v0.6.7 → v0.6.8` 推进，大阶段新增能力再升次版本，纯文档提交不单独升版。每批编译和检查后必须复用固定 5174/18000 预览打开网站供验收，不新增端口；用户要求“继续开发”即初步验收前一已汇报批次，此时才整理升版、提交和推送，不要求完成整个阶段才发布测试版本。提交前运行 `python scripts/check_versions.py`，一致性检查已纳入 CI；`v1.0.0` 仍须完成全部正式验收。

当前路线是先以 `v0.2.x` 完善数据接入、存储、检索、质量和展示；数据侧稳定后进入 `v0.3.x`，推进真实历史回放、Kafka/Flink 和分布式基础设施。

### 测试版本：`v0.x`

完整 Web 平台及核心链路完成前，所有版本均属于测试版本，主版本号保持为 `0`。

- 首个可运行测试版本建议命名为 `v0.1.0`。
- 测试阶段可以增加功能、调整架构和修改接口，不承诺稳定性或向后兼容。
- 新功能或阶段性里程碑提升次版本号，例如 `v0.1.0 → v0.2.0`。
- 缺陷修复提升修订号，例如 `v0.1.0 → v0.1.1`。

### 正式版本：`v1.x`

完整网页完成，且数据接入、状态识别、预警、核心 API 和 Docker Compose 一键启动均通过端到端验证后，才能发布首个正式版本 `v1.0.0`。不能仅因页面完成就忽略核心功能与部署验收。完整赛题红线、核心功能、性能和材料门槛见 [v0.3.x 阶段计划](docs/v0.3.x-plan.md#8-v100-正式版合规门槛)。

- 正式版本的缺陷修复提升修订号，例如 `v1.0.0 → v1.0.1`。
- 向后兼容的新功能提升次版本号，例如 `v1.0.0 → v1.1.0`。

文档提交、架构讨论和未形成可运行成果的代码不单独创建版本标签。
