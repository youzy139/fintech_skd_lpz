# AGENTS.md

[v0.7.22 单次 WAL 扫描](docs/releases/v0.7.22.md)只在全新无端口隔离基准中使用 `MARKETLENS_P4_STREAM_PROOF=once`。最终任期固定写者连接与版本，逐条核对实际交付、独立审计、来源、Journal 和 Outbox。FINAL 必须复查租约、位点和页凭据根，恢复必须重新取证，失败保留全部轨迹。生产回放不切换，P4 仍开放。

[v0.7.21 主动封口](docs/releases/v0.7.21.md)只在全新无宿主端口的隔离项目中设置 `MARKETLENS_P4_SEAL_CHECKPOINT=1`。必须先收到七分区完整快速封口并复核来源，再并行等待原事务标记与原最终 Checkpoint。保留 5000 ms 周期、目标位点、Savepoint、尾部、逐条审计及 WAL 屏障。任何失败保留证据，P4 仍开放。

2026-12-19 [v0.7.20 流式终验基线](docs/releases/v0.7.20.md)仅用于独立隔离基准。驱动设置 MARKETLENS_P4_STREAM_PROOF=1 做 HTTP 双跑，设为 wal 在日终从同一只读快照逐行核对结果、发件箱和实际收件。恢复重审完整前缀，保留租约内复核、独立进程和所有 Flink 屏障。未设置时保留原路径。P4 开放。

2026-12-19 [v0.7.19 独立增量审计基线](docs/releases/v0.7.19.md)只在全新隔离基准中给驱动设置 MARKETLENS_P4_AUDIT_MATH=prefix，配合 --audit process --incremental-audit --audit-cache --audit-delta 使用。默认保留 scalar。独立核验每一笔、恢复时重审全部持久前缀、摘要与全部 Flink 屏障不变。4,000 档冷启动及最慢一路未稳定达标，P4 开放。

2026-12-19 [v0.7.18 隔离实验基线](docs/releases/v0.7.18.md)保留原 KafkaSource 默认值。验证单独唤醒时固定 `--prime --limit 16 --max-wait-ms 0 --direct-delivery`，只切换 trace 与 wake，预热和封存均关闭。反馈审计另在本地实验分支，不并入 main。日终位点等待从最终检查点 REST 返回后计，不能外推为整段提交或业务可读时间。4,000 档未稳定，暂停升档，P4 保持开放。

2026-12-19 [KafkaSource 位点唤醒实验](docs/p4-source-wakeup.md)只用于新隔离项目。保留默认 stock、10 秒 poll、5 秒检查点和所有原屏障。trace 与 wake 使用同一作业包，按运行、检查点、读者和完整位点向量核对。唤醒不能代替提交。再均衡探针仅允许本轮新建恢复运行的专属消费组，不得代提交。独立审计调度与位点实验分开运行。

2026-12-19 [冷启动与日终复核](docs/p4-cold-start.md)仅限新隔离实时基准。预热不得接触当日真实修订或推进正式游标，记录启动至发送耗时。保留全部首批、分路和计划时钟。独立审计、逐页回执、完整 WAL 快照、HTTP 与 WS 核对、Flink 事务、最终位点和 Savepoint 均不可跳过。写者遇到异常变更应回退全扫描。任一路超预算或积压持续增长时停止升档，单次结果不关闭 P4。

2026-12-19 [模型调度与回执直送实验](docs/p4-live-delivery.md)以 v0.7.17 为对照，仅限全新无宿主端口的独立基准。扩大批次须绑定模型进程、归档和完整提交组上限。直送仅限已核对的 FULL 发件箱回执，HTTP 和历史补读继续查库。区分原始收件与按序放行，保持 PREVIEW 持久化、逐条审计、Flink 事务副本、最终位点与 Savepoint。不能以隔离结果关闭 P4。

2026-12-19 [v0.7.17 隔离实验基线](docs/releases/v0.7.17.md)保留 [Kafka 来源流水线与增量审计](docs/p4-source-flow.md)。仅在全新隔离项目中使用，双消费者分别核对输入与输出尾部，模型入口按行有界，核验事务副本、全量结果、最终位点和 Savepoint。恢复从头核验持久化前缀。已删除按负载放行审计和 API 单写队列，历史对照不参与新版本验收。[API 诊断](docs/p4-api-isolated.md)只在合成库测量原并发事务。P4 仍开放。

2026-12-18 v0.7.16 后的[审计、来源与结果交付实验](docs/p4-pipeline-lanes.md)仅供全新隔离项目。审计只复用日前信息和私有工作区，每条仍执行独立标量核验。来源批次按确认顺序逐条核对原字节与物理位点，失败不能回退重读。读写分离只交付写进程已回执的前缀。[独立 API 专项](docs/p4-api-isolated.md)仅用合成账号与临时库，不和业务压测同时运行。上述结果不能关闭 P4。

2026-12-18 [v0.7.16 高吞吐实验基线](docs/releases/v0.7.16.md)封存跨批确认、增量审计、独立业务事务、向量化推断与负载校准。正式回放不切换。仅网络接入达到十万条级，P4 仍开放。

2026-12-18 [高吞吐实时计算实验](docs/p4-high-throughput.md)只在全新隔离项目使用。`--vector` 保留独立逐条审计；`--business-commit` 由单独进程租约内原子写入结果和发件箱。COMMITTED 是业务持久化修订，不能代替 Flink 事务对照或 FINAL。离线发生器与 Nginx 帧校准单列，不得作为 P4 吞吐。保留原始失败、全部检查点和恢复保证。

2026-12-18 [增量审计与最终确认](docs/p4-incremental-audit.md)仅供新建的独立 Nginx 基准。每页只读取已持久化且订阅可见的 PREVIEW。步长只影响审计放行时间，所有行仍须逐条核验。保留每个任期的逐页回执，恢复须由新进程从头核对持久前缀。校验完整快照、独立进程摘要与正常退出以及原有 Flink 屏障后才能发布 FINAL。对照与实验必须使用同一份快照，不能将 PREVIEW 算作正式 P4。

2026-12-18 [跨批确认与错峰复测](docs/p4-ordered-ingress.md)只在新隔离基准使用。按运行独占生产者，失败不得重投或改走逐条发送。独立进程错峰以最后到达发送屏障的时刻为共同起点，首批和调度迟滞计入。冷启动检查点失败的档次必须保留并判为不完整。原 5174 站点已随本机 Docker 数据清理移除。

2026-12-18 [v0.7.15 独立运行进程基线](docs/releases/v0.7.15.md)保留默认共享调度。清理后只能从新项目和新卷实测，隔离基准不能代替正式历史回放。

2026-12-18 [每运行独立事件循环实验](docs/p4-lane-isolation.md)仅在新隔离栈使用，所有请求均须经过该栈 Nginx，运行进程、模型和审计的身份及退出状态须核验。按路分开归档，失败保留全部轨迹及未知计数。不要用不完整运行或 PREVIEW 速率关闭 P4。

2026-12-18 [v0.7.14 测试基线](docs/releases/v0.7.14.md)收录已验证的输入、提交、独立审计和冷启动实验。每秒 4,000 和 8,000 条的计划未完整通过。后续进程隔离实验使用独立项目和新证据，正式回放和 5174 原站点不切换。

2026-12-18 [独立审计与阶梯容量](docs/p4-audit-capacity.md)在隔离实时基准增加可选 `--audit process` 和 `--prime`。审计进程只可使用本机可信输入，核对完整摘要及进程退出后才能发布 FINAL。预读限历史种子，所有业务首批必须计入统计。过载或超时档保留部分证据，不据此宣称持续吞吐达标。正式部署不切换。

2026-12-18 [实时输入与提交流水线](docs/p4-ingress-pipeline.md)为 v0.7.13 后的独立实验。默认保留原逐条确认。流式证据归档必须保留各运行的 samples.jsonl 与 report.json，按完整摘要、实际发送重叠、计划偏差和日终凭据核验。批量确认失败后不得重投同一运行。原 5174、身份及旧证据继续保留。

2026-12-18 [v0.7.13 常驻模型与 Journal 基线](docs/releases/v0.7.13.md)已获用户验收。后续仅在全新隔离项目对照 Kafka 批量确认、调度与提交实验，使用原有全部确认、顺序、持久化和恢复保证。保持正式环境、旧卷及候选证据不变。

2026-12-18 [实时模型并行实验](docs/p4-model-workers.md)仅适用于独立无宿主端口的基准。每项目只用一个 driver。默认双运行与线程对照，可选 `--model pipe|shm` 及 `--runs 2|4|8`，每运行需两个空闲 Flink 槽。仅本机可信父子进程可用该通信协议。恢复须更换模型进程并核验持久前缀。禁止将模型单测或 PREVIEW 的吞吐、延迟当作正式 P4 结果。

2026-12-18 [Journal 线程与实时阶梯压测](docs/p4-journal-ladder.md)在 v0.7.12 独立实验栈中比较 `--journal inline` 与 `--journal worker`。前者为默认，后者每运行一个有界线程。仅在新项目、新证据目录运行，不切换正式回放或 5174。按真实计划偏差、排空、最终屏障及业务摘要核验，PREVIEW 和 FINAL 分列，P4 仍开放。

2026-12-18 [v0.7.12 实时预览基准](docs/releases/v0.7.12.md)包含[独立 Nginx 压测](docs/p4-realtime.md)。仅在无宿主端口的新项目中依次叠加 compose.realtime、preview、preview-commit、p4，使用新卷、匹配的 JAR、唯一 driver 和新证据目录。独立订阅区分 PREVIEW 与单日 FINAL，不接入 5174 或正式回放。5000 ms 周期、最终 Checkpoint、全分区提交位点和 Savepoint 均须验证。P4 仍开放，旧候选证据不迁移。

2026-12-18 [增量预览实验](docs/incremental-preview.md)使用 compose.realtime.yaml 与 compose.preview.yaml、新项目、新卷和隔离 JAR。仅验证逐资产单日预览，保留正式事务与位点屏障。交付读取缓存未获稳定收益，不接入生产。v0.7.11 基准与 5174 未变。

2026-12-17 [v0.7.11 交付实验基准](docs/releases/v0.7.11.md)封存独立确认、提交、常驻增量模型、双路调度和交付对照。后续队列专项以 delivery_smoke --merge-only 为优先对照，保留旧交付、异步发布与全部失败记录。5174 不切换，P4 仍开放。

本地 v0.7.10 后续的[常驻模型池和增量窗口](docs/model-pool.md)仅用于隔离基准。两进程常驻起始日前的私有原型，禁止复用已推进游标。192 个日窗口与原链路逐位一致，模型耗时下降，送达 p95 未稳定下降。不能据此关闭 P4。5174 及生产均未改动。

基于本地 v0.7.10 的[独立事务提交实验](docs/decision-authority.md)只用于独立双运行主题。--authority 不读取原 out，--warm-authority 只传本次驱动内的起始日前引擎副本。原 Flink 事务、最终屏障、生产服务、前端与 5174 不切换。保留各次故障、浮点差异、SQLite 和原始日志。

2026-12-17 基于本地 v0.7.10（d9e7612）的[独立确认进程](docs/confirmation-service.md)仅供双运行隔离实验。仅在新目录使用 --confirm，--crash 只终止本轮隔离子进程。正式接纳需要 read_committed 和 out 回执。保留严格摘要差异、各轮账本和日志。未更新 5174 或生产交付路径。

2026-12-17 [v0.7.10 本地实验基准](docs/releases/v0.7.10.md)封存计算与事务确认分离实验。严格比对的差异保留，未部署到 5174。下一阶段的独立确认协议单独验证。

2026-12-17 本地与远端 v0.7.9 为 897a347，CI 50032633484 首次五项成功。随后[模型计算与事务确认分离](docs/compute-ahead.md)为独立工作区实验，只在专用主题使用 `--compute-ahead`，正式输出仍需 read_committed。两轮各有一个交易日置信度差一个浮点间隔，两份严格比对报告均为 complete=false。不要启用为默认或对外发布候选。前端维持验收状态。

2026-12-17 已验收工作区按用户要求同步为 [v0.7.9 测试版](docs/releases/v0.7.9.md)。前端保持现状。5174 仍运行验收时的独立镜像，不能用版本声明推断该站点已重新部署。下阶段的实时计算与事务持久化解耦单独验证，未纳入此版本。

2026-12-17 [预警复盘与终端细节](docs/terminal-search.md)已在 5174 的 ml-live076-d16 验证。本次仅 frontend、feature-service 更新至 review2-d17，主后端和数据服务保留 search-d17。沿用原编排文件顺序，在 search.yaml 之后叠加本地 server/data/delivery-ui-d17/review2.yaml。保留所有原卷、身份、历史和作业配置。[作业级事务交付协调器](docs/transaction-delivery.md)仅用于独立基准，未启用在 5174，P4 继续开放。当前工作区尚未发布。

2026-12-17 后续未发布工作区完成[行情终端和分组检索](docs/terminal-search.md)、[事务输出与算子链实验](docs/transaction-visibility.md)。5174 的 ml-live076-d16 已仅更新 frontend、backend、data-service 到 search-d17，保留供给版特征服务及原有卷。不要用基础编排覆盖。独立事务探针与新拓扑未用于站点。原始证据和标签不变。

2026-12-17 已按验收分批同步 v0.7.5 至 v0.7.8，main 和 origin/main 指向 3ccb603。四个标签的五项 CI 最终均通过，v0.7.8 首次 Maven 打包失败后仅重跑失败项和依赖任务。后续[双运行常驻实验](docs/resident-replay.md)只在隔离环境验证，未纳入标签。5174 保留原供给镜像与卷。P4、P6-06 仍开放。

2026-12-17 当前整理版本 [v0.7.8](docs/releases/v0.7.8.md)。5174 由隔离项目 ml-live076-d16 提供，保留历史、卷、身份和证据，不在已有回放期间替换作业包。不得清理 Docker 或迁往移动硬盘。

[滚动回放历史](docs/replay-rolling.md)仅供新会话、同版作业包及隔离验证，默认关闭。原站点沿用上一批供给版。

**v0.7.5 测试版**　[独立实时计算基准](docs/realtime-features.md)通过专用主题验证 Flink 收盘价特征。生产回放仍用 Python，P4 和 P6-06 保持开放。代码对照为 v0.7.1（d03ef40），完整候选证据仍绑定 fb53abf。

v0.7.3 测试版增加独立基准选项 `--full-features`，在原三列上计算动量、趋势和平均相关性。原 `--features` 保留三列口径，生产回放不启用这两个选项。

v0.7.4 测试版用 `--bursts 6` 验证单运行常驻，`--output-hint` 可选追加检查点。四轮实测与限制见[独立实时计算基准](docs/realtime-features.md)。生产三通道不变。

2026-12-16 v0.7.4 已推送，`54f960b` 对应 CI 49793393959 五项通过。后续开发中的[逐条行情基准](docs/asset-ticks.md)限定在独立 Compose 和专用主题。按资产分配分区和进程，核对所有输入位点及停止后各分区尾部。不可据此关闭 P4 或切换生产特征来源。

2026-12-16 **v0.7.1 三通道回放延迟专项已获初步验收**。保留全新 Kafka 运行按确认位点定位、Flink 250ms 检查点统计缓存和首输出等待超时时至多一次额外检查点。保持 5000ms 周期及最终位点屏障。含首轮 Flink p95 降低 44.6%，但收尾变慢，Kafka 整体 p95 未改善。用户接受保留本批并停止微调，随后要求继续开发，按约定整理升版、提交、新标签与推送。P4 仍开放，`fb53abf` 的完整候选证据不迁移。见 `docs/releases/v0.7.1.md`。

2026-12-15 **候选 fb53abf 复验完成**：`v0.7.0` 提交 `fb53abf12bc720d713d44901e6d2019c6db31fd4` 已完成候选重新冻结和 P1、P2、P3-01～P3-07 全流程真实验收；远端 `MarketLens CI` 运行 `49541592374` 第 1 次运行五项均成功。P3-01～P3-03 升级/备份/回退、P3-04～P3-06 故障矩阵和真实 Nginx/Kafka/Flink 的 P3-07 backlog 均通过，P3-07 输入消费组最终原始/业务 LAG 均为 0，P3-07 已勾选、P3 整体关闭；P1/P2/P3 证据索引 `complete=true`。旧 `a1b2faf` 失败证据和旧卷继续保留，不参与本次结论；P4/P5/P6/P7 未关闭项仍阻塞 `v1.0.0`。详见 `docs/v0.9.0-candidate-acceptance-checklist.md`。

2026-12-15 **v0.7.0 Flink 关闭位点提交修复已整理为本地测试批次**：用户要求升版并授权修改 Flink 作业关闭路径及服务端调用、新增回归测试。正常完成的 Flink 回放现在在 Savepoint 停止前触发并等待最终 Checkpoint，并等待输入消费组 `marketlens-flink-{run_id}` 的已提交位点覆盖本运行输入（含 end-of-input）；最终 Checkpoint 或位点提交失败会使回放关闭失败，但仍执行 Savepoint 停止以清理活动作业。暂停、租约丢失等未完成关闭保持原语义。与上游 FLINK-38617 描述的 stop-with-savepoint/异步位点提交竞态相符，不把 Savepoint 成功等同于消费组位点已提交。八处版本声明同步为 `0.7.0`。本批实际验证：Flink/Kafka 专项 22 项、完整后端 394 项通过、1 项跳过、分支覆盖率 81.81%，Node 22.14.0 前端 83 项与 652 模块构建、固定端口 Chrome E2E 1 项、两套 Compose、本地 Java 6 项和版本一致性通过；默认临时目录下 esbuild 清理失败已记录为环境问题。上述为 v0.7.0 开发批次的本地回归；2026-12-15 已在提交 `fb53abf` 上重新冻结候选并完成 P1/P2/P3 与 P3-07 真实复验，P3-07 已勾选、P3 整体关闭。详见 `docs/v0.9.0-candidate-acceptance-checklist.md` 与 `docs/releases/v0.7.0.md`。

2026-12-15 候选材料复核与重冻结完成：按原验收标准恢复 P7-02 要求，新增方案 ER 实体关系图、ODS/DWD/DWS/ADS 职责分层与应用效果边界，归档 2026-12-10 性能测量文档并修复 release-readiness 断链与文档状态滞后。`v0.6.30` 标签已创建于 `1772a834ffae283a70ab51904755eba71a141559` 并推送；候选准确提交 `a1b2faf6527869610a53971e1edaaed6e540185d` 的 P1 全量通过：完整后端 **389 项通过、1 项跳过、分支覆盖率 81.79%**，Node 22 前端 83 项、652 模块构建、审计 0 漏洞，固定端口 Chrome E2E 1 项，两套 Compose，项目 flink/Dockerfile 的 6 项 Java 测试与镜像构建通过；证据索引 `complete=true`。远端 `MarketLens CI` 运行 `49340019468` 第一次运行 backend、frontend、browser-e2e、flink、containers 五项均 `completed/success`。候选 P2 已于 2026-12-15 在唯一隔离项目 `marketlens-v090-a1b2faf` 的全新卷完成（证据索引 `complete=true`）；同日后续 P3-01～P3-03 在新隔离项目 `marketlens-v090-p3-a1b2faf` 的全新卷通过（v0.3.4 升级样本、v0.6.24/v0.6.25/a1b2faf 升级兼容、四类事实源冷备份与独立项目回退），P3-04～P3-06 沿用同提交候选子集证据；P3-07 经候选完整栈真实 Nginx 入口执行，慢消费者、连接租约和全局回放容量通过，但 Kafka/Flink backlog 因 Flink 输入消费组最终 offset 未提交（原始/业务数据 LAG=12）失败，P3-07 保持未勾选、P3 未整体关闭，P3 剩余项与合并 P3 索引均为 `complete=false`；P4 未达标性能、P5 真实标注、P6 外部合规确认与 MP4/团队信息继续阻塞 `v1.0.0`。详见 `docs/v0.9.0-candidate-acceptance-checklist.md`。

2026-12-14 当前版本为 **`v0.6.30` 测试版**，用户在批次 A 专项、完整后端与 Compose 复验后明确授权升版和本地提交，未授权推送或创建/移动标签。新增 `generate_latest_alerts` 与完整历史共用单状态规则，回放只在产生新状态时计算当日预警；`output_start` 只精确裁剪动量与相关性输入，市场收益、波动率、趋势和样本数保留完整索引。原工作区 1000ms 检查点与 `checkpoint_min_pause_ms=100` 调参已全部排除，恢复既有 5000ms 默认口径。当前复验为专项 43 项、Flink/Kafka 契约 17 项、完整后端 **389 项通过、1 项跳过、分支覆盖率 81.79%**，两套 Compose、八处版本声明和 `git diff --check` 通过。随后准确提交 `f095e38` 的 P1 已完成 Node 22 安装与 0 漏洞审计、前端 83 项、652 模块构建、固定端口 Chrome E2E 1 项和两套 Compose；Java/Dockerfile 因 Maven 依赖准备阻塞，证据索引 `complete=false`，未推送或运行远端 CI。2026-12-10 的性能数字仅为 v0.6.23 后续基线历史测量，不是本批复测。批次 B 候选 PDF 与 P1 记录已收口；下一步处理 Java 依赖阻塞并按清单推进后续候选验收。详见 `docs/releases/v0.6.30.md`。

2026-12-13 此前发布版本为 **`v0.6.29` 测试版**，用户回复“开始继续开发”，按项目约定构成对已汇报 P6-05 的初步验收，并授权整理升版、提交、创建新标签和推送。新增 `context-time-v1`：背景证据仍按预警日前一状态日精确查询，逐条复核规范 ISO 日期、来源类型和白名单，拒绝未来或违约记录；无效截止日不查询目录，来源时区显式标为未提供。新闻两个整数列继续原样保存，新闻、脱敏指标、研究摘要和社媒仍不进入模型；本批没有新增模型输入，不虚构消融结果，核心状态、预警、回放和前端交互不变。专项与预警集成 37 项通过。独立候选完整后端 **387 项通过、0 项跳过、分支覆盖率 81.75%**，前端 **20 文件／83 项**、Node 22 干净安装审计 0 漏洞、652 模块生产构建通过；完整前后端 Docker 构建、镜像内 `0.6.29` 版本、两套 Compose 和八处版本声明均通过。候选只纳入本批代码、测试、文档和版本声明，未混入其他回放、性能、Flink、配置或交付材料改动。准确代码提交与 `v0.6.29` 标签均为 `3b405c3d5b44f8782378e9fb7d8960e364c25a0b`，main 和新标签已推送；工作流 `49117903648` 第一次运行整体成功，backend、frontend、browser-e2e、flink、containers 五项均 `completed/success`。下一步 P6-06 Flink 职责确认。详见 `docs/releases/v0.6.29.md` 与 `docs/p6-text-time-acceptance-2026-12-13.md`。

2026-12-13 此前发布版本为 **`v0.6.28` 测试版**，用户回复“继续开发”，按项目约定授权已完成的 P6-04 整理升版、提交、创建新标签和推送。新增 `server/benchmarks/lifecycle_acceptance.py` 和专项测试，只在临时 SQLite、3 行合成来源与随机独立 MinIO 桶中演练保留、归档、重算、恢复和派生副本删除。真实 MinIO 九项检查全部通过：250 条合成审计到期归档 150、在线保留 100、隔离恢复 250 且逐行一致；统计重算、上传失败保护、重复归档 no-op、原始对象回读及原始合成文件 SHA-256 保全通过。报告为 `server/data/lifecycle-audits/p6-04-lifecycle-2026-12-10.json`，SHA-256 为 `baab1ce2f156e729d345803a362db2b12d5547665471ee9c482699ea951a8f66`。真实演练使用既有隔离 Compose 的 `0.6.26` 业务容器，只复制当前驱动执行，不是本版准确镜像验收。专项 6 项通过；此前完整工作区后端 379 项、分支覆盖率 81.70% 包含其他未提交改动，只作历史回归。独立候选后端 **376 项通过、0 项跳过、分支覆盖率 81.67%**，前端 **20 文件／83 项**、Node 22 干净安装审计 0 漏洞、652 模块生产构建和两套 Compose 配置通过，完整镜像结果见 `docs/releases/v0.6.28.md`。原始赛题文件未读取或修改，正式数据与身份库未删除，未启用生产自动删除。准确代码提交与 `v0.6.28` 标签均为 `238a342dd3f429b43061275ccf1fa5f79a5075a8`，main 和新标签已推送，工作流 `49113682473` 的 backend、frontend、browser-e2e、flink、containers 五项均成功。下一步 P6-05 文本时间审查，详见 `docs/p6-lifecycle-acceptance-2026-12-10.md`。

2026-12-10 **v0.6.27 全量来源质量验收已获初步验收并整理发布**：用户回复“进入”，按项目约定授权本批升版、提交、创建新标签和推送。扩展单文件 SQLite 审计的规范事件日期、资产 close/yield 数值与重复交易日检查，新增 `server/benchmarks/source_quality_acceptance.py`，流式核对全部 SQLite 暂存记录与 ClickHouse active 内容。三次真实全量扫描均为 1,046 文件、1,556,492 条记录、1,046/1,046 内容一致、问题 0；最终事务一致版复跑 119.660 秒，报告 SHA-256 为 `e4034afd415b99d3e0daf92b1041d0ea94c67f5e67dc40c6c4cdbb8a8a404e7d`。文件内精确重复、非法日期、资产重复日期、字段预聚合差异均为 0；40 条无日期及缺少 close/yield 记录全部是代码目录。WTI 原油 `2020-04-20` 的非正 close `-13.1` 保留原值，收益计算继续排除非正价格。专项 pytest 18/18 通过；整个开发工作区此前为 376 项、81.70%，独立候选最终为 **373 项通过、0 项跳过、分支覆盖率 81.66%**。前端 20 文件／83 项、Node 22 的 652 模块构建、干净安装审计 0 漏洞、完整前后端 Docker 构建及两套 Compose 配置通过。准确代码提交与 `v0.6.27` 标签均为 `33488c8b8b6f3ff3b287d2764f39f5f762770969`，main 和标签已推送；工作流 `48567406226` 的 backend、frontend、browser-e2e、flink、containers 五项最终均成功。P6-03 已勾选，保留原始字节、跨文件重复、文本时间与语义边界，后续 P6-04 已由 v0.6.28 完成。详见 `docs/releases/v0.6.27.md` 与 `docs/p6-source-quality-acceptance-2026-12-10.md`。

2026-12-10 **v0.6.26 权限与安全验收已获初步验收并整理发布**：用户回复“继续开发”，按项目约定授权本批升版、提交、创建新标签和推送。受限资产账号前端不再请求全市场聚合，只加载授权资产、研究工作区和序列，隐藏全市场入口；服务端权限策略未放宽。独立候选后端 363 项通过、1 项跳过、分支覆盖率 81.52%，前端 20 文件／83 项、Node 22 的 652 模块构建、完整前后端 Docker 源码构建及官方审计 0 漏洞通过。准确 `0.6.26` 业务镜像完成七组真实 API／存储检查和真实 Chrome 复验，受限账号 `SPX.GI-500.csv` 的 500 行与授权 API 序列逐行一致，临时账号禁用和会话撤销通过，P6-01／P6-02 已勾选。准确代码提交与 `v0.6.26` 标签均为 `36171898af0e66c18e03ede6ce5ec06b55bb2b77`，main 和标签已推送；工作流 `48554130306` 第一次运行中 backend、frontend、browser-e2e、containers 成功，flink 因 Maven Central HTTP 429 失败，仅重跑失败任务后第二次运行五项均成功，整体 `completed/success`。既有性能、Flink、配置和交付材料改动不得混入。详见 `docs/releases/v0.6.26.md` 与 `docs/p6-security-acceptance-2026-12-10.md`。

2026-12-10 此前发布版本为 **`v0.6.25` 测试版**，准确提交与本地标签为 `6c935172795d60245f400020380b0fa0b91e42e7`。本版修复 Kafka 事务控制/中止批次 offset 空洞导致的提交停滞；独立候选源码完整后端 356 项通过、1 项跳过，分支覆盖率 81.52%。发布后已完成 P3-01～P3-03 完整分布式验收：`v0.3.4 → v0.6.24 → v0.6.25` 保留旧账号、规则、白名单、工作区、四类存储和三日回放，旧快照按 `local-cluster-v1 / legacy-unpinned` 兼容；SQLite/MySQL/ClickHouse/MinIO 冷备份共 1,502,947,352 字节，隔离回退总恢复 138.000 秒，文件与业务结果丢失、重复均为 0。P3-04～P3-07 故障、存储、业务服务和背压矩阵此前也已通过。远端 main 和标签均已推送；工作流 `48541558067` 第一次运行中 backend、frontend、browser-e2e、containers 成功，flink 因 Maven Central HTTP 429 失败，仅重跑失败任务后第二次运行五项均成功，整体 `completed/success`；真实金融标注、权限/治理和未达标性能项继续阻塞正式版。PDF、视频继续暂缓，后续 P6-01/P6-02 由 v0.6.26 完成，详见 `docs/releases/v0.6.25.md` 与 `docs/v0.9.0-candidate-acceptance-checklist.md`。

2026-12-10 **v0.6.24 已复核事件集评估闭环已获初步验收并整理发布**：用户回复“继续开发”，按项目约定授权本批升版、提交、创建新标签和推送。新增 `alert-event-evaluation-v1`，复用 `alert-episode-v1`，只让字段完整、独立复核且 approved 的事件进入指标；提供 ±5 状态日主评估、±1/±10 敏感性、单指标与固定间隔基线、Wilson 95% 区间、当前输入/模型/规则/源码血缘及 JSON 导出。`POST /api/regimes/evaluation/alerts` 是只读查询类别接口，要求 market 功能域与全资产范围，观察者可使用，不写行情、模型、规则或回放；通用特征服务代理继续复用。评估页提供事件 JSON 输入和结果展示，默认仅为 draft 模板；没有真实标注时不生成金融效果。完整后端 357 项通过、1 项跳过，分支覆盖率 81.54%；前端 20 文件/81 项、Node 22 的 652 模块生产构建通过；固定 `5174/18000` Chrome E2E 1 项通过，覆盖真实评估 API、结果、导出及既有主要流程。宿主机 Node 24 esbuild 清理权限问题仍存在，Node 22 复验通过；真实标注、分布式升级回退和完整故障矩阵尚未完成。准确提交的干净空卷 Compose、1,046 文件与 1,556,492 条记录导入发布、Nginx、真实三通道、普通关闭恢复，以及 Kafka/Flink/租约三个故障场景已通过。存储与缓存矩阵也已通过：Redis 停止、真实特征缓存损坏/TTL、ClickHouse/MySQL/MinIO 不可用均符合读取和失败关闭契约，恢复后在线发布核对成功；MinIO 实测为不可用，不是对象损坏。data/feature/alert、主后端和 Nginx 五个业务服务故障子项也已通过：三项业务 503 与错误结构、WebSocket 1012、主后端 502、Nginx 停止时直连后端健康及恢复均实测；每次恢复后目录与已保存回放结果不变、重复为 0。上述结果不能外推为背压或分布式升级回退已通过。SQLite 子范围已验证 `v0.3.4` 账号、规则、审计和三日模型回放可由本版读取，不同预置密码不重置旧账号，升级前备份恢复后旧版读取一致；该结果不覆盖分布式存储或完整 Compose 升级回退。准确代码提交与 `v0.6.24` 标签均为 `a5764761ff22cc320058291bada50b7bcc46bc66`，远端 main 和标签已推送；工作流 `48499265573` 第一次运行整体为 `completed/success`，backend、frontend、browser-e2e、flink、containers 五项均 `completed/success`，详见 `docs/releases/v0.6.24.md`。

2026-12-10 **v0.6.23 回放预热原型缓存已获初步验收并整理发布**：用户要求“提交结果，下一步怎么办”，按项目约定授权已汇报批次升版、提交、创建新标签和推送。`ReplayDataCatalog` 新增容量 4 的进程内 LRU 预热缓存，键绑定开始日、历史输入、规范化模型与预警参数；每个会话均深拷贝独立副本，完整会话契约和未来输入校验保留。完整后端 340 项通过、1 项跳过，覆盖率 81.26%。同一端到端工具三资产合成 20 轮完整，输入到结果可见 p50/p95 从 1,094/1,156ms 降为 250/313ms，引擎初始化 p95 从 984ms 降为 16ms，19 轮命中口径相同；首轮冷缓存端到端 1,485ms，不能宣称冷启动改善。当日模型处理 p95 升至 250ms，原因未定位。20/20 推送与持久化一致，严格 `<100ms` 未通过，P4-02 不勾选。未覆盖真实数据、Nginx、Kafka/Flink、多进程/多节点或资源矩阵。八处版本声明已同步为 `0.6.23`，准确代码提交与 `v0.6.23` 标签均为 `31ebf5cb35f7ae0e11d67d8471b25feec84f400d`；工作流 `48355134703` 第一次运行整体为 `completed/success`，backend、frontend、browser-e2e、flink、containers 五项均 `completed/success`，详见 `docs/releases/v0.6.23.md` 与 `docs/v0.6.23-replay-prewarm-cache.md`。

2026-12-09 **v0.6.22 回放端到端可见延迟基准已获初步验收并整理发布**：用户回复“继续开发”，按项目约定授权本批升版、提交、创建新标签和推送。新增 `server/benchmarks/replay_e2e_latency.py`，以 start POST 发出前到收到 `replay_day` WebSocket 推送的 monotonic 差值为主指标，推送后读取持久化结果复核；不使用 HTTP 轮询，不把不含持久化/可见阶段的服务端 `total_ms` 当端到端。专项 7 项、完整后端 337 项通过、1 项跳过，覆盖率 81.19%。三资产 local 真实 FastAPI/模型/SQLite 冒烟 20/20 轮完整，主指标 p50/p95 为 1,094/1,156ms，引擎初始化 p95 984ms、当日模型 p95 141ms，严格 `<100ms` 目标未通过。首次第 11 轮 429 已保留，最终按现有 control/ws 配额轮间等待 6.5 秒，未关闭限流。未覆盖真实数据、Nginx、完整服务、Kafka/Flink、多进程/多节点或资源矩阵，P4-02 不勾选。八处版本声明已同步为 `0.6.22`，准确代码提交和 `v0.6.22` 标签均为 `07160335643bffad57556a34f499d32ac26946db`，详见 `docs/releases/v0.6.22.md` 与 `docs/v0.6.22-replay-e2e-latency.md`；该提交的工作流 `48340876295` 第一次运行整体为 `completed/success`，backend、frontend、browser-e2e、flink、containers 五项均 `completed/success`。

2026-12-09 **v0.6.21 持续回放吞吐基准已获初步验收并整理发布**：用户回复“继续开发”，按项目约定授权本批升版、提交、创建新标签和推送。新增 `server/benchmarks/sustained_replay_performance.py`，逐页读取全部持久化结果，分别报告整体/持续吞吐、业务积压、重复/丢失、逐日结果摘要和请求指标；默认 300ms 轮询避免触发读取配额，不改变业务 API、模型、规则、回放或前端。专项 9 项、完整后端 330 项通过、1 项跳过，覆盖率 81.19%。最终三资产本地合成冒烟 120 天/360 条完整，整体 25.797 秒/13.955 条每秒，持续 24.844 秒/14.370 条每秒，最终积压 0，目标未通过；冒烟最短窗口显式为 0，不是 60 秒候选验收，未覆盖真实数据、Nginx、Kafka/Flink、CPU/内存或多节点。P4-03 不勾选。准确提交 `49e4906e2ab0b85ec9f6911d83fc503dd4a58283` 的工作流 `48309770225` 第一次运行中 backend、frontend、browser-e2e、flink、containers 五项均成功，详见 `docs/releases/v0.6.21.md` 与 `docs/v0.6.21-sustained-replay-performance.md`。

2026-12-09 **v0.6.20 子进程覆盖率 CI 修复批次**：用户回复“继续开发”，按项目约定授权完成修复后升版、提交、创建新标签和推送。v0.6.19 工作流 `48290914142` 中 backend 的 326 项测试虽全部通过，但 pytest-cov 合并测试子进程语句覆盖率与主进程分支覆盖率时退出 3，containers 跳过；frontend、browser-e2e、flink 成功。本批在证据工具测试中清除子进程继承的 `COV_CORE_*` 与 `COVERAGE_PROCESS_START`，父 pytest 分支覆盖率和 30% 门槛保留，不删除或跳过业务测试，不改变运行时代码。专项 5 项通过、1 项跳过，专项分支覆盖率 72.22%，八处版本声明已同步为 0.6.20。准确修复提交 `272c4b54d04464b82740f39b1a0f1f2d5e74d2c6` 的完整后端 325 项通过、1 项跳过，覆盖率 81.19%，两套 Compose 通过，5 项本地证据索引完整；准确提交工作流 `48294049511` 第一次运行中 backend、frontend、browser-e2e、flink、containers 五项均成功，五个任务标注均为 0；旧失败历史不改写。详见 `docs/releases/v0.6.20.md` 与 `docs/v0.6.20-coverage-subprocess-ci.md`。

2026-12-09 **v0.6.19 候选证据索引与 P1 预演批次**：用户回复“继续开发”，按项目约定授权本批完成后升版、提交、创建新标签和推送。新增 `scripts/candidate_evidence.py` 的 `run`/`index`，保存命令、开始/结束时间、退出码、原始日志、源码提交及文件 SHA-256；失败重试不覆盖历史，索引只按各预期标签最后记录判断，缺失、失败或受跟踪工作区不干净均不通过。证据目录限制在被忽略的 `server/data`，不读取原始数据或私有身份库。专项 5 项通过、1 项 Windows 符号链接权限相关跳过。准确代码提交 `e7ac70a0438069826197f8022e5bf7639c4253cb` 的本地 P1 预演完成：后端 325 项通过、1 项跳过，覆盖率 81.19%；Node 22 离线干净安装、前端 19 文件/78 项、651 模块构建及单独在线审计 0 漏洞通过；Flink 6 项测试与镜像、两套 Compose 通过，8 项证据索引完整。固定 18000 由既有预览占用，本地未并行重跑浏览器；准确提交工作流 `48290914142` 第一次运行中 frontend、browser-e2e、flink 成功，backend 在 326 项测试通过后因子进程语句覆盖率与主进程分支覆盖率合并失败而退出 3，containers 跳过，不能宣称五项通过。子进程覆盖率隔离由 v0.6.20 修复，旧标签不移动。详见 `docs/releases/v0.6.19.md` 与 `docs/v0.6.19-candidate-evidence.md`。

2026-12-09 **v0.6.18 预警 episode 匹配算法已整理为测试批次**：用户回复“继续开发”，按项目约定授权本批完成后升版、提交、创建新标签和推送。新增 `alert-episode-v1` 纯 Python 算法，同规则连续状态日预警合并，事件按适用范围和窗口一对一关联，保留冲突、未匹配、不适用明细及输入 SHA-256；只关闭 P5-04 算法实现，不生成真实标注或金融效果，业务 API、规则、回放和前端页面不变。14 项专项、后端完整 320 项及覆盖率 81.19% 通过；Node 22 离线干净安装、前端 19 文件/78 项、651 模块构建和单独在线审计 0 漏洞通过，两次在线 npm ci 网络失败已如实保留。固定 18000 由既有预览占用，本地未并行重跑 Playwright；准确代码提交与 `v0.6.18` 标签均为 `95dd213558cacb5ea263c874ef0ddf7605f857f4`，工作流 `48283182352` 第一次运行中 backend、frontend、browser-e2e、flink、containers 五项均成功。详见 `docs/releases/v0.6.18.md` 与 `docs/v0.6.18-alert-episode-evaluation.md`。

2026-12-09 **v0.6.17 合成预览身份持久化与自动登录已获初步验收并整理发布**：用户回复“继续开发”，按项目约定授权上一已汇报批次升版、提交、创建新标签和推送。合成预览身份库固定到被 Git 忽略的 `server/data/dev-preview/auth.db`，随机凭据保存在同目录私有 `admin.json`，不得在回复、文档或日志中复述密码；首次创建后跨重启复用，凭据缺失时不重置已有账号。预览自动调用真实登录接口，显式退出后保持登录页；正式部署及 `dev:frontend` 不注入自动登录变量。来源校验随实际前端端口配置，默认仍为 `5174/18000`。后端 306 项、覆盖率 80.92%，前端 19 文件/78 项、Node 22 审计 0 漏洞和 651 模块生产构建通过；真实 Chrome 验证冷启动、重启、刷新、图表与显式退出，控制台错误、页面异常和 404 均为 0。未接入真实赛题数据，不改变业务 API、模型、规则或回放。准确代码提交与 `v0.6.17` 标签均为 `5a846a79f7f212ab82643e1c3ab8f71d910d30b1`，对应工作流 `48240854562`；第一次运行中 backend、frontend、browser-e2e、containers 成功、flink 失败，第二次重跑五项均成功。详见 `docs/releases/v0.6.17.md`。

2026-12-08 此前版本为 `v0.6.14` 测试版，用户明确要求“提交当前版本并更新版本号”，据此本地升版、提交并创建新标签，发布时未授权推送。主编排统一为 `docker-compose.yaml`，shell 脚本固定 LF，修复 Excel datetime 规范化摘要导致的空卷导入失败；新增 `AUTH_INITIAL_ADMIN_USERNAME/PASSWORD` 私有预置管理员，只在空身份库生效且不重置已有账号。完整空卷 `up --build`、1,046 文件与 1,556,492 条记录导入发布、十一个默认服务和 Nginx 已在预置管理员追加前通过；另一全新卷完成三通道、普通 `down` 后恢复和 Redis 故障恢复。预置管理员追加后完成固定预览登录/重启及独立 Docker 身份卷专项，没有重跑完整空卷。后端 306 项、覆盖率 80.92%，前端 76 项、固定端口 Chrome E2E 1 项及 Node 22 Docker 生产构建通过。宿主机 Node 24 的 esbuild 清理失败与 npm 测试依赖链 3 个无修复高危通告仍是工具链风险；后续远端 main 与 `v0.6.14` 标签均已指向 `fac6a07c683462bed3014d2f7d6ebcae7675607e`，工作流 `48054303109` 的 backend、browser-e2e、flink 成功，frontend 因完整 npm 审计失败，containers 跳过，不能宣称五项通过。性能、金融效果和竞赛终稿仍未关闭，详见 `docs/releases/v0.6.14.md`、`docs/clean-compose-acceptance-2026-12-06.md` 与 `docs/v0.9.0-candidate-acceptance-checklist.md`。

2026-12-08 **v0.6.15 前端审计与开发预览修复已获初步验收并整理发布**：锁文件仅将 `ws 8.22.0` 升为 `8.23.1`，未改 Vitest、jsdom 或业务代码；`npm run dev` 联动合成后端 `18000` 与前端 `5174`，`npm run dev:frontend` 保留真实后端 `8000` 的前端开发路径，CLI 主机和端口参数可覆盖。Node 22.14.0 干净安装、完整审计 0 漏洞、19 文件/76 项测试和 651 模块生产构建通过，固定端口 Chrome E2E 1 项及内置浏览器页面复核通过，临时服务已停止。旧提交工作流 `48054303109` 不被本批改写；准确提交 `3a903948342f91d96d1903a3751dadff2c7c528a` 的工作流 `48077010796` 五项远端 CI 均已核验成功，详见 `docs/releases/v0.6.15.md`、`docs/frontend-ws-audit-fix-2026-12-08.md` 与 `docs/frontend-dev-preview-2026-12-08.md`。

2026-12-09 **v0.6.16 Actions Node.js 24 升级已获初步验收并整理发布**：仅将 `.github/workflows/ci.yml` 中 checkout 升为 v6、setup-node/setup-python 升为 v6、setup-java 升为 v5、upload-artifact 升为 v6；官方 `action.yml` 均声明 `node24`。项目构建仍使用 Node 22、Python 3.12、Java 17，未改变业务 API、模型、规则或回放。Node 22.14.0 容器完整审计 0 漏洞、19 文件/76 项测试和 651 模块生产构建通过，固定 `5174/18000` Chrome E2E 1 项、真实页面与 `0.6.16` 健康版本、八处版本声明及两套 Compose 配置均通过，临时预览已停止。准确提交 `86490f9ed5353c0ffb4c19ff79ad28957fd3887d` 的工作流 `48227157755` 中 backend、frontend、browser-e2e、flink、containers 五项均成功，五个任务标注均为 0，旧 Node.js 20 与 setup-java v4 弃用警告已消失，P0-05 已关闭。详见 `docs/releases/v0.6.16.md` 与 `docs/actions-node24-2026-12-08.md`。

2026-11-19 此前版本为 `v0.6.13` 测试版，修复 Testing Library 测试参数导致的干净 TypeScript 构建失败，不改变运行时代码、API、模型、规则或回放结果。本批后端 302 项、覆盖率 80.81%，前端 76 项、强制 TypeScript 重建、生产构建与固定端口扩展 Chrome E2E 通过；准确提交 `5e4f441cb7f10fe3254543f9f42294b4498078e3` 的工作流 `44335294740` 第三次运行中 backend、frontend、browser-e2e、flink、containers 五项均成功，详见 `docs/releases/v0.6.13.md`。此前 v0.6.12 准确提交 `5f4d438a8197a50edd200534a6d95523c9d262fa` 的 backend、browser-e2e、flink 成功，frontend 构建失败、containers 跳过，运行 `43881001347`，不能宣称五项通过。

2026-11-25 **协作方式与效能平台已定（全项目范围）**：全队从未使用国元证券发放的赛事流量包，未登录亦未消耗其额度；按国元证券 2026-11-25 答复，只使用自己的模型且未使用流量包可以不绑定效能平台，对评分无影响。因此本项目 **从始至终不接入 TRAE、不绑定效能平台、不安装效能采集 Skill、不采集或上传对话、不提交效能报告**，该事项已从 `v0.9.0`/`v1.0.0` 缺口清单移除，不得再作为待办、阻塞项或验收项。AI 协作透明度以 Git 提交历史、`docs/releases/*` 发布记录和 CI 运行记录为准，不得生成虚假协作或使用凭据。若团队首次使用该流量包，本决定立即失效，须立即绑定并按平台要求采集、上传与提交报告。

2026-11-16 用户明确要求“推送至git，版本号依旧0.6.8”，当前目录快速路径与线程边界修改据此作为 **v0.6.8 同版本追加提交**推送，不创建或移动标签。复用目录精确版本、增加非阻塞本地快速路径，并将 AnyIO 与 asyncio 默认执行器统一为有界 40 线程。最终五类服务端路由 p95 为 33.368～33.697ms；但客户端新连接 p95 423.317→370.721ms，长连接 338.736→340.145ms，后者仍上升，整体 50ms 目标未通过。后端 284 项、覆盖率 80.50%，前端 65 项、构建与 Chrome E2E 通过，真实桌面/移动页面已复核。准确追加提交的远端 CI 须在推送后核验，详见 `docs/v0.6.8-api-fast-path-performance.md`。

2026-11-16 **v0.6.9 已获固定网站验收并发布**：新增真实 Redis 热性能报告、只读 API 与系统页面板。真实 Redis 8.0.5、三资产合成数据的 1,000 次生产服务有效命中 p95 0.795ms，本范围通过暂定 `<10ms`；未命中回填 p95 1.244ms，HTTP 单长连接参考 p95 3.292ms，11 项行为检查通过。后端 289 项、覆盖率 80.59%，前端 67 项、构建与 Chrome E2E 通过。合成单 Redis 和两个服务对象不等于多节点或正式容量验收，准确提交 `b5409c95c06f8aeda7703343ba8a94603dd889cd` 的五项远端 CI 均已核验成功，运行 `43843436568`，详见 `docs/v0.6.9-redis-feature-performance.md`。

2026-11-16 **v0.6.10 已获固定网站验收并发布**：新增 9 个主要页面的真实 Chrome 冷/热加载与 Slow 4G 报告、只读 API 和系统页面板。最终 63/63 样本成功，冷加载整体 p95 957.171ms、热 reload 906.960ms，9 页本范围均通过暂定 `<2s`；Slow 4G p95 25,266.879ms，仅作参考。后端 293 项、覆盖率 80.69%，前端 69 项、构建与 Chrome E2E 通过，详见 `docs/v0.6.10-page-performance.md`。

2026-11-16 **v0.6.11 已获固定网站验收并发布**：市场总览可保存搜索、类别、观察列表、选中资产和走势范围，刷新后按当前账号恢复；服务端执行账号隔离和资产白名单裁剪。后端 302 项、覆盖率 80.81%，前端 71 项、构建与扩展 Chrome E2E 通过，真实桌面/移动页面已复核。当前源码页面复测 63/63 成功，冷/热 p95 956.299/900.817ms，不是加速证据，详见 `docs/v0.6.11-research-workspace.md`。

2026-11-16 **v0.6.12 已获固定网站验收并发布**：版本化链接恢复搜索、类别、观察列表、选中资产和范围；打开后不自动覆盖接收者工作区，并可恢复已保存内容。后端 302 项、覆盖率 80.81%，前端 76 项、构建与扩展 Chrome E2E 通过，真实桌面/移动页面已复核。最终页面复测 63/63 成功，冷/热 p95 956.934/896.131ms，不是加速证据，详见 `docs/v0.6.12-research-links.md`。

2026-11-18 **v0.6.13 干净构建修复已获初步验收并发布**：移除 Testing Library 不支持的 `exact` 参数，保留 Playwright 精确匹配；后端 302 项、覆盖率 80.81%，前端 76 项、强制 TypeScript 重建、生产构建和固定端口扩展 Chrome E2E 通过。准确提交 `5e4f441cb7f10fe3254543f9f42294b4498078e3` 的工作流 `44335294740` 第三次运行中 backend、frontend、browser-e2e、flink、containers 五项均成功，详见 `docs/v0.6.13-test-build-fix.md`。

此前 `v0.6.7` 同口径对照、`v0.6.6` 价格面板优化、`v0.6.5` 单日性能报告、`v0.6.4` 覆盖消融、`v0.6.3` 研究案例与 `v0.6.2` 模型卡的准确提交五项远端 CI 均已核验成功。稳定性和性能均不是金融预测效果，局部结果不能外推为生产 SLA。

此前 `v0.5.1` 完成 101 独立用户 WebSocket 推送、断线补拉和慢消费者验证，推送 p95 22.59ms，仅限单机单进程本地租约，详见 `docs/releases/v0.5.1.md`。

## v0.4.1 发布记录

2026-11-13 当前版本：`v0.4.1` 测试里程碑，用户明确要求“提交推送”，本批据此初步验收并整理提交/标签/推送。本批修复全空字段导入/回填，新增 SQLite 单文件只读快照审计，页面显示本次字段/全空数。后端 231 项、覆盖率 79.03%，前端 52、构建/Chrome E2E、Flink 打包和版本一致性通过；真实隔离日历 185,753、公众号 7,218 条按整条解析记录核查重复余量均 0，不能外推全量或代表 ClickHouse active。见 `docs/v0.4.1-source-quality-audit.md`。远端 CI 必须按本版准确提交核验，不能用 v0.4.0 的五项成功替代。每批已汇报并获初步验收的功能/修复提交推送时同步递增版本和标签，旧标签不移动，纯文档不升版。

此前 v0.4.0 纳入特征/回放契约、Redis 当前特征热读、来源类型与逐文件质量证据；其升版后后端 223 项、覆盖率 78.71%，前端 51、构建/Chrome E2E 通过，Git/CI 历史见 `docs/releases/v0.4.0.md`。预览复用 5177/18040，原始数据只读，隔离目录仅含日历/公众号。本版本空卷、实机 ClickHouse 逐文件功能、正式性能、金融效果和竞赛材料仍未完成。

## 1. 项目定位与当前状态

本目录是 **2026 年上海科技大学第一届金融科技竞赛参赛项目**，产品名 **MarketLens**。项目使用多资产行情、宏观指标、事件日历和舆情文本，建设市场状态（Market Regime）监控与历史研究平台。

核心业务链路：

> 原始数据按事件时间进入 → 数学模型计算特征与市场状态 → 确定性规则生成预警 → Web 展示、证据复核与历史回放

项目用于市场监控和研究决策支持，不直接给出买卖指令，不以自动交易或收益率为目标。数值特征和状态必须由数学模型计算，预警必须由确定性规则产生。规划中的 LLM 只负责文本理解、证据整合与解释，不能决定状态、预警等级、回放结果或自动交易，也不能成为核心链路的单点依赖。

当前源码/API、前端包、Compose 镜像声明和 Flink 工件统一为 **`v0.7.5` 测试版**。此前 v0.7.1 升版前延迟专项使用 0.7.0 基础镜像与挂载源码，数据范围为 40 个回放输入文件；此前全量验收数字不是本批数据量。

- 已接入 1,046 个赛题输入文件，共 1,556,492 条逻辑记录；资产目录 40 项，39 个资产有有效行情，共 314,318 条有效行情，“全球高收益债”缺少行情文件。文件数、逻辑记录数和有效行情数不得混用。
- 已实现行情特征、walk-forward 状态识别、可配置确定性预警规则、规则版本恢复、统计证据和最近 120 日特征热力图。
- 已实现本地直连、Kafka 事件、Flink 窗口三种真实历史回放通道，以及会话、逐日结果、幂等操作、恢复状态持久化和 WebSocket 断线补拉。
- 已有 React 首页与工作台，覆盖市场、状态、稳定性评估、特征、预警、回放、数据中心和系统管理；使用哈希路由、权限导航、懒加载、服务端分页、CSV 导出及错误重试。
- 数据、特征状态/回放、历史预警三个业务服务可独立部署；主后端保留兼容代理，Nginx + FastAPI 仍是对外单入口。默认 Compose 为十一个服务。
- JWT、角色/功能域权限、账号级资产/来源白名单、REST/GraphQL 资源过滤、Redis 共享限流、WebSocket 连接租约、回放计算并发、审计查询与 MinIO 归档、依赖监控和 Redis 熔断已实现；本地开发仍保留无认证单体模式。范围受限账号不能查询全局来源统计或全市场模型/预警/回放；账号裁剪结果不进入共享缓存。
- 当前只有多资产行情进入状态模型和回放。经济日历与公众号只按前一状态日提供背景证据，不参与模型或规则；新闻、隐名指标、研究摘要和社媒在时间语义核实前不得接入核心判断。

`v0.3.4` 发布记录载明：后端 162 项、前端 34 项测试通过，Python 分支统计总体覆盖率 77.31%，生产构建和一条完整 Chrome E2E 通过。它们是发布时的历史验收结果，不是后续修改或本次文档整理重新执行的结果；工作后必须重新复验。

2026-11-11 当前工作区终端化重构已复验：后端 162 项、前端 39 项测试通过，Python 分支统计总体覆盖率 77.31%；一条扩展 Chrome E2E 通过，覆盖全部主要页面、管理路由、真实两日回放和移动退出登录。生产构建、前端 Docker 镜像、Flink Maven 构建及 npm 官方审计通过。最大图表共享包约 480.07kB，不再有 500kB 体积提示。真实后端预览为 `http://localhost:5175`，此前代理 readiness 200。用户随后明确要求提交当前本地状态、版本保持 `0.3.4`，本批据此授权本地提交；不补记用户页面体验结果，未推送、不移动既有标签。Docker、Maven 和审计结果为本批先前记录，提交前重新执行的检查见 `docs/releases/v0.3.4.md`。

**当前不是实时行情、高可用或完整生产安全系统。** Kafka/Flink 是单节点验证环境，兼容代理不是独立通用 API Gateway；OAuth2/OIDC、逐条/行级规则、全市场共享分析下的细粒度状态重算、LLM 助手尚未实现。正式性能目标、最终源码完整空卷复验、完整模型效果与故障报告、竞赛终稿和演示视频仍有缺口。不要把历史回放称为实时流，不要把局部查询耗时当成端到端性能。

`v0.3.5` 状态身份专项已获用户初步验收及提交/推送授权，软件/工件声明同步为 `0.3.5`。新状态采用 `centroid-alignment-v1`：原始特征单位的中心经前次训练尺度归一化后作全局一对一匹配；`cluster` 是局部编号，`regime_id` 是匹配身份，标签后缀使用后者。旧回放快照缺少 `model_identity` 时沿用 `local-cluster-v1`，不得重写已保存逐日结果。最终后端 177 项、前端 39 项、生产构建、Chrome 和四日真实三通道对照通过，分支统计总体覆盖率 77.44%。工程证据、历史差异及限制见 `docs/v0.3.5-regime-identity.md`，事件标注尚未完成。用户要求整理推送本版后继续开发；镜像重建、评估协议团队确认和人工标注继续列为缺口，不能补造验收。

状态与验收以以下文档为准：

`v0.4.0` 已实现特征定义/回放契约、Redis 当前快照热读、来源类型和逐文件治理。缓存只读已计算当前快照，历史回放仍读持久化结果；损坏/TTL/熔断回同一权威快照。既有真实 Redis 8.0.5 合成验证含命中、TTL、损坏修复、拒绝连接、熔断恢复及 20 次认证 API，不是正式性能验收。目录证据不扫描原始大文件，字段空缺不是必填缺失，重复/语义异常未评估，无生命周期执行器。详细验证与保留缺口见 `docs/releases/v0.4.0.md` 及三份 v0.4.0 专项报告。

- `README.md`：项目定位、完整启动方式、实测结果和已知限制。
- `docs/releases/v0.7.0.md`：当前 Flink 关闭位点提交修复与本地验证；`docs/releases/v0.6.30.md` 保留上一批次范围与候选复核，`docs/releases/v0.6.29.md` 保留文本时间审查和准确发布证据，`docs/v0.9.0-candidate-acceptance-checklist.md` 记录候选执行清单。
- `docs/handoff-keywords.md`：供其他模型接手的可复制提示词、当前性能基线、红线、强制缺口与复核命令。
- `docs/release-readiness.md`：最新验收记录和 `v1.0.0` 未完成门槛。
- `docs/roadmap.md`：后续任务、目标版本与版本出口；当前开发版 v0.7.0，后续候选复验、v1.0.0 正式交付。规划不等于实现。
- `docs/data-quality-report.md`：数据计数、缺失、时间和字段口径；`docs/p6-source-quality-acceptance-2026-12-10.md` 记录 v0.6.27 的全量 SQLite／ClickHouse 内容核对与质量异常。
- `docs/data-model.md`：当前实装实体、存储与数据流。
- `docs/architecture.md`：同时包含早期目标架构和历史演进，阅读时必须区分目标、历史状态与当前实现。

## 2. 技术栈与关键配置

- **领域与后端**：Python 3.12、FastAPI、Uvicorn、Strawberry GraphQL、NumPy、pandas、scikit-learn、PyJWT；SQLite 使用标准库 `sqlite3`，不使用 ORM。Kafka、ClickHouse、Redis、MySQL、MinIO 分别使用已固定的客户端依赖。
- **前端**：React 19、TypeScript 5.7（`strict: true`）、Vite 6.4.6、ECharts 6.1.0、Vitest 4.1.12、Testing Library、Playwright 1.65。使用函数组件和 Hooks，没有路由库、状态管理库或独立 CSS 框架。CI 和前端 Docker 构建使用 Node 22。
- **流处理**：Java 17、Flink 2.2.1、Kafka Connector `5.0.0-2.2`、Caffeine 3.2.0、Maven Shade；Kafka 为 4.3.2 单节点 KRaft。Java 作业只处理事件、窗口、热点去重缓存和容错，不实现另一套金融算法；持久化去重仍以 Flink `ValueState` 为准。
- **部署**：Docker Compose、非特权 Nginx、MySQL 8.4.13、ClickHouse 25.8.4.13、Redis 8.0.5、固定版本源码构建的 MinIO。后端容器以非 root 用户运行。

关键文件：

| 文件 | 作用 |
| --- | --- |
| `environment.yml` | 最小 Conda 环境：Python 3.12 和 pip |
| `requirements.txt`、`requirements-dev.txt` | 固定 Python 运行与测试依赖 |
| `pyproject.toml` | pytest 路径和 branch coverage 配置；不是完整 Python 包构建配置 |
| `web/package.json`、`web/package-lock.json` | 前端脚本与锁定依赖 |
| `web/vite.config.ts` | Vite 开发代理和 Vitest jsdom 配置 |
| `web/playwright.config.ts` | 真实浏览器、合成后端与 Vite 测试服务编排 |
| `web/tsconfig.json` | TypeScript 严格编译选项 |
| `flink/pom.xml` | Java 17/Flink 依赖和可执行 Shade JAR |
| `server/config.example.json` | 本地无密钥默认配置 |
| `deploy/config/container.json` | Compose 的分布式无密钥配置 |
| `docker-compose.yaml`、`compose.dev.yaml`、`compose.flink.yaml` | 完整、精简开发、可选 Flink 编排 |
| `.github/workflows/ci.yml` | 后端、前端、浏览器、Flink 和容器 CI |

不要假设未声明的库或工具已经存在。当前没有配置 Ruff、Black、mypy、ESLint 或 Prettier，也没有前端覆盖率脚本；不要声称这些检查已存在或已通过。

## 3. 代码组织与模块边界

```text
market_core/
  domain/                  # 资产、事件、回放、来源、标签等领域结构
  ingestion/               # 行情、CSV、Excel、新闻和 Markdown 解析
  models/                  # 特征、状态、稳定性评估、模型卡、覆盖消融、研究案例与回放
server/
  app/
    api/                   # auth、system、market、data、replay 路由与请求契约
    core/                  # 配置、认证、限流/租约、熔断、序列化、日志与指标
    services/              # 目录、存储、缓存、远程客户端、回放、发布与迁移
    main.py                # 单体或兼容代理，组合 GraphQL/OpenAPI/WebSocket
    data_service.py        # 独立数据目录服务，不加载模型或回放
    feature_service.py     # 独立特征状态与回放服务
    alert_service.py       # 独立历史预警、规则与证据服务
  tests/                   # pytest 行为、接口和服务契约测试
  benchmarks/              # 独立合成数据 E2E 后端等验收工具
  migrations/              # MySQL、ClickHouse SQL
  config.example.json      # 无密钥模板
  data/                    # 私有身份库、SQLite、运行和验收产物，Git 忽略
web/
  src/                     # React 页面、API 类型、图表、样式和 Vitest
  e2e/                     # Playwright 真实浏览器流程
  scripts/                 # 竞赛方案 PDF 草稿导出
  nginx.conf               # 静态站点及 REST/GraphQL/WebSocket 同源代理
flink/                     # Java 事件时间窗口、去重、迟到与容错作业
clickhouse/、minio/        # 固定版本镜像构建
deploy/config/             # 容器配置
docs/                      # 架构、质量、部署、专项验收、发布和交付材料
.github/workflows/         # 持续集成
上科大数据合集/             # 原始竞赛输入，Git 忽略
```

职责约束：

- 核心领域、解析和算法放在 `market_core`，禁止反向依赖 `server` 或 `web`。
- `server` 负责配置、运行存储、服务组装、治理和接口，不承接新的领域算法。
- 前端只通过 API 获取真实状态，不硬编码市场判断。ECharts 按需注册图表/组件，处理 `ResizeObserver`、窗口尺寸变化、事件解绑和 `dispose()`。
- 终端在 `Workspace` 内按权限分别渲染主导航、研究二级导航或管理中心，使用 `--bar` 预留固定顶栏高度。账号、审计和系统监控分别使用 `#/accounts`、`#/audit`、`#/system`。普通折线图通过 `Chart` 加载，状态散点和热力图通过 `RegimeChart` 加载，共享 `EChartsCanvas` 生命周期。红涨绿跌，缺失值不附加涨跌颜色。
- 数据服务拥有文件、记录、标签、导入批次和目录缓存；特征服务拥有模型、状态历史、回放会话、逐日回放预警、只读稳定性报告及研究案例；预警服务从特征服务读取状态，用同一纯规则重建当前历史预警视图。
- 回放预警仍在特征服务内调用 `market_core.models.alerts.generate_alerts`，不增加逐日网络依赖。修改或恢复规则版本会重建当前历史预警视图，不改写已保存的回放结果。
- 主后端设置 `FEATURE_SERVICE_URL` 后不得再创建第二份模型或回放管理器。前端与 Nginx 只访问主后端；REST 代理须保留查询、正文、幂等键、状态码、控制响应头和错误结构，WebSocket 中继须保留上游关闭码。
- 不配置远程服务 URL 时保留本地单体模式，用于开发、算法回归和回退。

## 4. 配置、运行模式与存储事实源

`server/app/core/config.py` 按以下顺序选择配置文件：

1. `MARKETLENS_CONFIG` 指定文件；
2. 被 Git 忽略的 `server/config.json`；
3. `server/config.example.json`。

相对路径基于所选配置文件目录。`DATA_ROOT`、`DATABASE_PATH`、`CORS_ORIGINS`、存储/服务地址和组件开关可由环境变量覆盖；密码优先从环境变量注入。认证、限流、连接和审计保留策略的部分设置由对应模块直接读取环境变量，详见 `server/app/core/`、`docker-compose.yaml` 和专项文档。

关键模式：

- `STORAGE_MODE=local|distributed`：默认本地 SQLite；`distributed` 必须同时 `CLICKHOUSE_ENABLED=true`，目录主读为 ClickHouse，不会静默切换事实源。
- `KAFKA_ENABLED=true` 开启 Kafka；Flink 通道依赖 Kafka，使用 `FLINK_ENABLED=true` 时必须同时配置可用的 Kafka 与 Flink REST。
- MySQL、MinIO、ClickHouse、Redis 在本地示例配置中默认关闭；Compose 显式开启。Redis 缓存故障可回到同一显式主存储，普通读取可按既定路径降级；管理、写入和租约操作失败关闭，不能承诺所有查询在 Redis 消失后仍可用。
- `DATA_SERVICE_URL` 为空时使用本地/分布式目录；设置后通过 `RemoteCatalogClient` 调用数据服务。
- `FEATURE_SERVICE_URL` 为空时使用本地模型与回放；设置后主后端通过远程客户端、REST 代理和 WebSocket 中继调用特征服务。特征服务自身不得设置该变量形成自调用。
- 独立预警服务必须设置 `FEATURE_SERVICE_URL`，需要背景证据时同时设置 `DATA_SERVICE_URL`。主后端的 `ALERT_SERVICE_URL` 在远程特征模式下启用预警代理和 readiness 检查。
- `RATE_LIMIT_MODE=local|redis`：本地默认进程内限制，Compose 使用 Redis Lua 共享配额。WebSocket 与回放计算还使用带续租和过期时间的连接/计算租约，默认每账号 3 个订阅、每服务 128 个连接、最多 2 个运行中回放。
- 远程 HTTP 调用必须有界超时，不做无界自动重试。非有限数值以 `null` 传输，规则按缺失值处理，不得输出非法 JSON `NaN`。

存储职责不能混淆：

- **SQLite**：本地目录主读和迁移基线；即使 distributed 模式也仍承担原始导入暂存、模型快照、回放、身份和规则等运行状态，不能描述为已完全移除。
- **ClickHouse**：distributed 模式的目录主读，按来源代次在线发布。新代次通过内容摘要、计数等核对后才切换发布指针；多文件发布不是跨库单一事务，失败保留旧代次。
- **MySQL**：文件和导入批次等元数据。
- **MinIO**：原始对象和到期审计归档；对象写入/核对与在线记录处理不是跨库原子事务，未启用对象锁，不宣称防管理员篡改。
- **Redis**：跨实例目录缓存、共享限流和租约；Python 数据服务另用有界 LRU 作进程内一级缓存。缓存键必须包含数据版本和查询参数，不得让 Redis 成为另一个事实源。Flink 没有目录热点，不引入无实际用途的 Caffeine。

## 5. 数据、模型、规则与回放口径

### 原始数据与解析

- 原始文件只读；除非任务明确要求，不得重写、覆盖或批量移动。保留原始 payload、来源文件、记录序号和事件时间，派生数据与原始层分开。
- 资产目录为 40 项，有效行情为 39 项；不得补造“全球高收益债”数据。行情加载剔除 NaN 和正负无穷，空序列不计入已加载资产。
- `指标集1_数据.xlsx` 有 31 个 sheet，字段经过脱敏；不得编造指标含义、赋予经济解释或强制转成日频。Excel 第一行是表头，目标工作簿处理全部 sheet。
- 新闻 CSV 约 1.83 GiB、900,704 条逻辑记录，无表头且正文含 HTML、链接和嵌入换行；当前只校验 11 列并以 `column_N` 保存。必须使用标准 CSV 解析器流式读取，不能按物理行解析或擅自命名字段。
- CSV 使用 UTF-8/UTF-8-SIG；大型文件分批读取和写入。科技帖子、公众号、日历、商品成交额和研究摘要保留原始字段、来源和事件日期；研究摘要从文件名提取日期、机构与标题。
- Windows 原始研究摘要可能超过 Linux 文件名长度限制。容器部署前用 `prepare_container_data` 在 `server/data/container-sources/research/` 生成短文件名副本及名称元数据，不改原文件。
- 标签由确定性关键词和结构字段生成，只用于检索，不代表情绪、因果或投资判断。目录最多组合 5 个标签，支持任一标签并集和全部标签交集。

### 特征与状态

- 只有 `field == "close"` 的资产进入价格收益与相关性计算；`yield` 是百分数，不是价格或小数。
- 不同资产按日期外连接，不统一填充交易日。收益为正价格的一阶对数差分，市场收益为当日资产收益横截面均值。
- 波动率为市场收益 20 日滚动标准差乘 `sqrt(252)`；动量为各资产 60 日涨跌幅均值；趋势为价格相对 20 日均线的偏离均值；相关性为 60 日资产收益成对相关系数均值，相关计算最少 20 个观测。
- 当前 StandardScaler + PCA + KMeans 只使用 `market_return`、`volatility`、`momentum`、`correlation`；`trend` 和 `sample_count` 只展示，不参与拟合。
- 默认模型参数：分析起点 2015-01-01，最少 504 个有效特征日，训练窗口 756 日，每 63 日重训，20 日波动窗口，60 日动量窗口，3 个聚类，随机种子 42。
- 每个识别日的训练切片必须排除当日，模型版本记录训练截止日；追加未来数据不得改变既有历史结果。状态名称由聚类中心确定性映射。本批新模型跨重训继承匹配身份，不能把局部 `cluster` 与 `regime_id` 混用；同名不同中心仍保留各自身份，跨独立训练的编号不保证可比。
- `confidence` 是聚类距离经指数权重归一化得到的相对值，不是预测正确率；贡献值是标准化偏离，不是因果贡献。

### 预警与证据

- 三类规则为 `HIGH_VOLATILITY`、`HIGH_CORRELATION` 和 `REGIME_CHANGE`。前两类使用此前状态日的历史分位数，默认至少 60 个历史状态日；状态标签变化生成切换预警。
- 可配置分位数范围为 0.50～0.99，历史窗口为 10～1000 个状态日，可开关状态切换规则。规则版本由规范化配置的 SHA-256 确定性生成。
- 统计证据保留当日/前一状态、实际值、阈值、历史日数、模型版本和训练截止日，不表示因果关系。
- 背景证据只关联前一状态日及此前的经济日历和公众号，保留来源时间口径；目录故障不应破坏核心统计证据。其他文本和宏观类型在时间语义未核实前继续排除。

### 历史回放

- 当前回放输入只有资产行情。完整入库不等于模型可见未来；任何一天只能读取当前事件时间及此前已发布的数据。
- 区分 `event_time` 与实际处理时间。宏观必须按核实后的公布时间、文本按自身发布时间进入，不得把统计期当成发布日期。
- 回放首日之前的历史只用于滚动窗口和模型预热；输入按事件日期递增，不为无观测资产伪造行情。相同输入与配置的特征、状态和预警必须与 walk-forward 基准一致。
- 三种通道共用 Python 模型。Kafka 负责事件传输，Flink 负责 1 日事件时间窗口、去重、乱序/迟到、检查点、Savepoint 和 Kafka 事务输出；不得另写 Java 金融算法或跳过必要容错提速。
- 会话、结果、运行 ID、Flink 作业/Savepoint、恢复状态和幂等操作持久化。恢复会重建模型内部状态，不是瞬时高可用切换。
- `/ws/replay/{session_id}` 推送真实快照和增量结果；断线通过会话 ID 与序列号从 REST 补拉，不重复执行模型。旧 `/ws/replay` 仅播放预计算状态作回归对照，两者都不是实时行情流。
- Flink 小数据逐日回放慢于本地是已知现象。优化须先测阶段耗时，不能恢复共享全局水位线、跳过窗口、关闭必要容错或读取未来数据。

## 6. 接口、前端与安全约定

### 接口和前端

- 主要 REST 覆盖健康/就绪、首页摘要、资产、状态、只读稳定性评估、研究案例、特征、预警/规则/证据、数据质量与目录、回放日历/会话/控制/结果、Kafka/Flink 状态、账号/审计、系统指标和依赖监控。
- GraphQL `/graphql` 当前只有 `assets`、`latestState`、`sourceSummary`，resolver 同样执行功能域鉴权。OpenAPI 由 FastAPI 在 `/docs` 和 `/openapi.json` 提供。
- HTTP 响应带 `X-Request-ID`；错误保留 `detail` 并增加 `error.code/message/request_id`。请求日志只记录路由模板、状态、耗时、请求 ID 等，不记录查询正文、敏感配置或密钥；内部异常和上游地址不得泄露给客户端。
- 仅行情首页加载摘要、近期预警与最多五条收盘序列，研究及管理模块按需加载。数据中心使用分组字段和独立主题，禁止一次加载全部记录。受限账号仅查询授权来源。
- 新闻、帖子、研究文本和原始字段均是不可信输入。React 按文本渲染，不使用 `dangerouslySetInnerHTML` 展示原始 HTML；缺失值显示为缺失，不填零。
- 前端使用自实现哈希路由和权限导航。`npm run dev` 是固定 `5174/18000` 的合成前后端联动测试入口；`npm run dev:frontend` 才只启动 Vite，并将 `/api`、`/graphql`、`/ws` 代理到 `VITE_API_TARGET`（默认 `http://localhost:8000`）。生产由 Nginx 同源代理，测试端口约定不改变容器入口。

### 认证、授权和限流

- `AUTH_ENABLED` 本地默认 `false`，Compose 固定 `true`。不要在不同进程间混用认证开关、身份库或签名信任域。
- 角色为 `observer`、`analyst`、`admin`；功能域为 `market`、`catalog`。观察者只读，分析员可控制回放，管理员管理账号、规则和系统功能。首页聚合和回放需要两个功能域，功能域不是行级或资产级数据权限。
- 用户 JWT 通过 HttpOnly、SameSite=Strict Cookie 或 Bearer 进入；密码使用随机盐 scrypt。直接业务服务也必须鉴权，内部预警状态接口只允许 alert 服务身份。
- 未配置预置管理员时，首次启用认证没有默认账号密码。运行时生成一次性初始化凭据 `auth-bootstrap.txt`，创建首位管理员后失效；不得提交、截图、记录或在回复中复述其内容。若通过私有环境设置 `AUTH_INITIAL_ADMIN_USERNAME` 和 `AUTH_INITIAL_ADMIN_PASSWORD`，只在空身份库直接创建管理员；已有账号时忽略这些变量，不重置密码。
- WebSocket 连接中持续复核账号、会话和期限；未认证/撤销、权限不足、会话不存在、限流等使用既定关闭码，修改代理时不得破坏这些契约。
- 当前已是 Redis 共享限流和连接/计算租约，不再只是旧的单进程 IP 限制；但它仍不是完整身份平台、资源硬隔离或高可用。OAuth2/OIDC、MFA、行级权限、TLS 部署和密钥轮换工具尚未完成。
- HTTPS 部署应设置 `AUTH_COOKIE_SECURE=true`。当前系统不得描述为可安全暴露公网的生产系统。

### 通用安全红线

- 密钥只能通过环境变量或被 Git 忽略的私有配置注入。严禁把真实凭据写入源码、文档、命令、日志、测试夹具或 Git 历史。
- SQL 必须参数化；动态查询只能组合代码内固定片段、白名单标识符和占位符，用户输入只能作为参数。
- 原始赛题数据、`server/config.json`、`server/data/`、`.env`、运行数据库和构建/测试产物不得进入 Git。赛题 PDF/PPT 等未跟踪资料不要擅自纳入。
- 不用真实赛题账号、身份库或运行卷做自动化测试；E2E 使用独立合成数据和临时身份库。不要为验收生成虚假 AI 协作或性能证据。
- 不接入 TRAE、不绑定效能平台、不安装效能采集 Skill（全队未使用赛事流量包，见上文 2026-11-25 决定）；仓库根目录的 `效能平台绑定教程/` 仅作归档，不执行其中脚本、不向其接口上传数据；AI 协作证据只使用真实提交、发布记录和 CI 运行记录。

## 7. 安装、运行、构建与部署

本地命令以 **Windows + Git Bash + Conda + Node.js** 为基准。除特别说明外，在仓库根目录执行；不要假设 Conda 环境可替代容器化验收。

首次安装：

```bash
conda env create -f environment.yml
conda run -n fintech python -m pip install -r requirements-dev.txt
cp server/config.example.json server/config.json  # 可选私有配置

cd web
npm ci --cache .npm-cache
cd ..
```

已有 `fintech` 环境时跳过创建。导入原始数据并启动本地单体：

```bash
PYTHONPATH=".;server" PYTHONUTF8=1 conda run -n fintech python -m app.services.import_data
PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.main:app --app-dir server --host 127.0.0.1 --port 8000
```

仅旧数据库需要回填目录统计时执行：

```bash
PYTHONPATH=".;server" PYTHONUTF8=1 conda run -n fintech python -m app.services.import_data --rebuild-stats
```

另开终端启动连接真实后端的前端：

```bash
cd web
npm run dev:frontend
```

访问 `http://127.0.0.1:5174`；OpenAPI 为 `http://localhost:8000/docs`，GraphQL 为 `http://localhost:8000/graphql`。首次后端初始化会计算真实历史特征。无需真实数据的完整合成预览在仓库根目录运行 `npm --prefix web run dev`，自动联动 `18000` 测试后端与 `5174` 前端；两种开发方式不得同时占用固定端口。

本地多服务模式按依赖顺序启动：

```bash
PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.data_service:app --app-dir server --host 127.0.0.1 --port 8001

DATA_SERVICE_URL=http://127.0.0.1:8001 \
  PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.feature_service:app --app-dir server --host 127.0.0.1 --port 8002

DATA_SERVICE_URL=http://127.0.0.1:8001 FEATURE_SERVICE_URL=http://127.0.0.1:8002 \
  PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.alert_service:app --app-dir server --host 127.0.0.1 --port 8003

DATA_SERVICE_URL=http://127.0.0.1:8001 FEATURE_SERVICE_URL=http://127.0.0.1:8002 ALERT_SERVICE_URL=http://127.0.0.1:8003 \
  PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech uvicorn app.main:app --app-dir server --host 127.0.0.1 --port 8000
```

三个业务服务文档端口分别为 8001、8002、8003，前端开发仍只访问 8000/5174。启用认证时还需保持一致的身份配置，具体见 `docs/v0.3.4-authentication.md`。

容器部署：

```bash
cp .env.example .env
# 在 .env 设置本地强密码，不提交、不打印该文件

PYTHONPATH=".;server" PYTHONUTF8=1 python -m app.services.prepare_container_data
docker compose config
docker compose up --build
```

`bootstrap` 完成导入和发布后才启动 Web；首次全量初始化可能需要十几分钟。默认页面为 `http://localhost:5173`，后端为 `http://localhost:8000`。原始目录只读挂载，命名卷在普通 `down` 后保留；**没有备份不要执行 `docker compose down -v`**。关闭恢复使用普通 `down` 后 `up -d --wait`，不要对包含一次性初始化任务的整套编排直接 `restart`，因为它不会重新按 `depends_on` 排序，可能让主题初始化或 JAR 上传早于依赖就绪。

其他编排和构建：

```bash
# 仅基础设施，业务应用继续本地运行
docker compose -f docker-compose.yaml -f compose.dev.yaml up --build

# 默认系统加可选 Flink
docker compose -f docker-compose.yaml -f compose.flink.yaml up --build

# 在仓库根目录构建 Flink JAR
mvn -B -ntp -f flink/pom.xml package

# 重建方案 PDF 草稿；输出到 Git 忽略的 server/data/release/
cd web
npm run docs:submission
```

本地 Kafka/Flink 下载、主题、JAR 上传和 Savepoint 操作见 `README.md`。在线发布、主读切换、回退和故障验收见 `docs/stage-e-deployment.md`；回退必须显式选择原主读，不得让两套 API 同时接受管理写操作。

## 8. 测试、CI 与验收要求

完整本地回归：

```bash
PYTHONUTF8=1 conda run -n fintech python -m pytest --cov=market_core --cov=server/app --cov-report=term-missing --cov-fail-under=30 server/tests

cd web
npm test
npm run build
```

真实浏览器 E2E：

```bash
cd web
npm run test:e2e:install  # 本机已有可用 Chrome 时可跳过
npm run test:e2e
```

- pytest 通过 `pyproject.toml` 设置 `pythonpath = [".", "server"]`、默认测试目录和分支覆盖率；30% 是最低下限，不代表发布时实际覆盖率。
- Vitest 使用 jsdom 和 Testing Library，排除 `e2e/**`。前端行为测试中的 mock fetch、图表替身和后端 fake service 只验证组件/契约，不能代替真实 API、存储、broker、Flink、重启、容器和 Chrome 验收。
- Playwright 启动 `server/benchmarks/e2e_server.py` 和独立 Vite 端口；后者代理到真实 FastAPI 单体。测试后端生成 3 个合成资产、1,000 个工作日和独立身份库，不读取正式数据或账号。本地默认使用已安装 Chrome，CI 使用 Playwright Chromium。
- 修改解析、模型、接口、权限或服务边界时必须增加对应行为测试，特别是时间无未来泄漏、历史结果稳定、非有限值、错误契约和跨服务一致性；不能只验证导入或编译。
- 性能、正确性、恢复、真实数据和页面验收分别记录。小样本两日回放、单进程指标和合成 E2E 页面耗时不能外推为持续吞吐、独立用户并发或公网冷启动性能。

`.github/workflows/ci.yml` 在 main 推送和 Pull Request 时运行：

1. Python 3.12 后端完整 pytest 和 30% 分支覆盖率门槛；
2. Node 22 前端 `npm ci`、官方 registry 高危/严重漏洞审计、Vitest 和生产构建；
3. Playwright Chromium E2E，失败上传报告；
4. Java 17 Maven Flink 包构建；
5. 默认 + Flink Compose 配置校验及 backend/frontend 镜像构建。

CI 不使用真实赛题数据，也不替代 Kafka/Flink 实机、真实卷恢复和用户页面验收。本地通过不等于远端 CI 通过，发布后必须核对实际运行状态。

## 9. 开发风格、文档与 Git 约定

- Python 沿用 `from __future__ import annotations`、类型标注、数据类、`pathlib.Path` 和现有模块结构；使用 4 空格缩进，默认不写解释性噪声注释。
- TypeScript 保持严格类型、函数组件/Hooks、现有单引号和无分号风格；避免新增路由、状态管理或 CSS 框架，除非任务明确要求并同步依赖与文档。
- 沿用中文领域术语和现有 API 错误文本；文档使用项目主要语言中文，提交说明沿用仓库现有 Conventional Commits 风格。
- 修改模块边界、启动命令、配置、接口或数据口径时，同步更新 `README.md`、`docs/architecture.md`、相关专项文档和本文件；修改发布状态或验收数字时更新对应发布记录，不能靠旧文档推断新结果。
- 项目未采用 OpenSpec；培训材料中的流程不代表仓库现状。
- 版本号为 `v主版本.次版本.修订号`。每批已获初步验收、准备提交推送的可运行功能或修复须同步递增软件版本及标签，同系列按 v0.4.1、v0.4.2 递进，不能为等待整阶段完成而长期停在旧版；新大阶段升次版本。纯文档提交不单独升版。提交前运行 `python scripts/check_versions.py`，后端从 `app.version`、页面从前端包取版本；包/锁文件/镜像/Flink 一致性纳入 CI。v1.0.0 仍须满足全部正式门槛。
- **每批功能完成编译和检查后，必须复用固定网址打开网站供用户验收。当前合成预览固定前端 `5174`、后端 `18000`，统一运行 `npm --prefix web run dev`，不得为每次验收新增端口；先确认进程归属，E2E 与手动预览不得同时占用。用户已授权停止经命令行核实属于本项目、由我们启动的预览进程以完成检查，随后同端口重启。启动脚本直接调用 Vite 的 Node 入口并透传 `--host`、`--port` 等参数，退出时清理自身前后端子进程；不要结束归属不明的 Kimi 预览进程。用户明确验收后，下一次“继续开发”才表示该批可升版、提交和推送。**
- **每批功能修改须经用户初步验收后提交/推送。用户明确约定：要求“继续开发”即表示前面已完成并汇报的批次已初步验收，可整理提交和推送；不重复索要确认。此授权不代表后续尚未完成的新批次自动验收，也不等于竞赛正式提交或生产部署授权。**
- 正式交付包括 40 页以内产品技术方案 PDF、含 Dockerfile/Compose/README 和覆盖率大于 30% 测试的 Git 仓库，以及 5 分钟以内 1080p MP4。方案草稿生成器和演示脚本已经存在，不等于终稿或视频已完成。
