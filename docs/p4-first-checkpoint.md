# 新栈首次 Checkpoint 部署门控

基线为 [v0.7.22](releases/v0.7.22.md) / `b140f0e`。本阶段针对独立 P4 栈。Flink 2.2.1 在作业状态进入 `RUNNING` 后即可调度周期 Checkpoint。此时部分 ExecutionVertex 可能还在 `DEPLOYING` 或 `INITIALIZING`，在计算 Checkpoint plan 时出现 `Not all required tasks are currently running`。

## 门控与时间戳

1. 隔离驱动提交作业后并行观察部署。每个 Kafka fetcher 完成分区分配和实际初始位点定位后，在共享卷以原子替换写入本 reader 的位点和 UTC 毫秒时间。新主题检查位点 0，Savepoint 恢复检查上阶段已核对的精确位点。两个 reader 必须共同覆盖七个分区，每个分区只出现一次。
2. JobManager REST 提供各 ExecutionVertex 的 `INITIALIZING` 和 `RUNNING` 时间。Flink 的 task 在 state initialization、恢复以及整个算子链的 open 返回后才转为 `RUNNING`，因此聚合和两个 Sink 链以同一个子任务的 `RUNNING` 作为部署就绪证据。保留各顶点原始时间戳和最晚 Sink 就绪时刻，另存 driver 汇总得出就绪的时刻。Kafka 三个专用 topic 按分区核对 leader、ISR 和离线副本。
3. 同轮全部作业就绪后才能各自释放。释放前复查作业和所有子任务，检查首次 Checkpoint 尚未触发且 REST 配置仍为 5,000 ms、可容忍失败数为 0。JobManager 先检查当前作业的就绪凭据，再进入原生 Checkpoint 请求队列。等待期间每 100 ms 检查一次凭据。首次真正触发后，后续用原生 5,000 ms 周期、最小间隔和失败处理。
4. 记录门控释放、首次触发、每个子任务的确认及首个 Nginx 入站帧批的时间。等待就绪模式在首个 Checkpoint 完成后才发业务。部署中来流模式在提交后走原有 Nginx 接入，实验中在八路均出现首帧后才启动第二个 TaskManager，以产生实际的部署重叠。两种模式各用独立项目和新卷。启动证据缺失、作业在部署期重启、超时和真实 Checkpoint 失败都会使该次运行失败。

隔离镜像从 Flink 2.2.1 源码编译替换一个调度器类，构建时固定源码归档的 SHA-256。只在额外 Compose 文件上给 JobManager 注入门控目录，TaskManager 使用原 Flink 镜像。正常作业包不带部署参数时沿用原启动路径。共享卷上的凭据限于单机可信隔离环境。

## 新栈实测

四个独立八路新栈各核对 244,096 条。**32 个初始 Checkpoint 全部完成，失败为 0**，每个都收到三个 ExecutionVertex 的确认。首检到下一次正常触发的实测间隔为 4,996～5,002 ms。两轮部署中来流各有四路在本路 Sink `RUNNING` 前收到业务，最早提前约 6.48～6.52 秒。独立 Savepoint 恢复另外核对 31 条，两个作业阶段的首检均通过，恢复 SourceReader 的位点与上一阶段终点一致。

| 模式 | 新栈 | 首检通过 | 首检距本路最慢 Sink 就绪 | 实发至 COMMITTED p95 | 最慢路 p95 | 计划至 COMMITTED p95 |
| --- | --- | --- | --- | --- | --- | --- |
| 就绪后发 | ready1 | 8/8 | 2.207～3.871 s | 267.91 ms | 283.97 ms | 409.72 ms |
| 就绪后发 | ready2 | 8/8 | 1.853～2.184 s | 278.23 ms | 289.73 ms | 1,044.81 ms |
| 部署中来流 | early2 | 8/8 | 0.966～8.363 s | 240.82 ms | 266.32 ms | 6,020.89 ms |
| 部署中来流 | early3 | 8/8 | 1.071～8.506 s | 217.75 ms | 246.17 ms | 5,746.94 ms |

阶段结论依据首检和完整性。两轮等待就绪的前 128 条实发至额度释放 p95 为 302.40 和 525.01 ms，最慢路为 352.29 和 553.03 ms，均超过 500 条/s/路下的约 256 ms。首十秒 COMMITTED p95 为 310.58 和 409.74 ms，最慢路为 340.63 和 425.00 ms。ready1 的启动和最初约 12 秒输入与 early2 的收尾重叠，保留为带同机背景负载的轮次。两轮提前来流的计划迟滞包含人为推迟第二 TaskManager 的等待，单独用于启动正确性。4,000 档发布门槛仍开放。

前置冒烟有两次未进入首检实测。两路参数误带八路主动封口开关，因配置校验退出。首次提前来流驱动被原有 16 个空闲槽预检拒绝，随后只允许显式 `early` 在隔离调度诊断中等待外部补槽。两路复验另完整核对 61,024 条，保留其日志。全部轮次保留 Kafka 元数据暂不可用时的原始重试。

### 八路实际链路与慢段

以 ready2 等待就绪后发送轮的前十秒样本为例。单位为 ms，均为 p95。各累计时间和分段 p95 不相加。

```text
计划发送
  → 等每路 128 条额度及发送调度                  【慢】计划至实发 1,013
  → Nginx WebSocket → 网关校验 → 写入 Kafka
     ├─ 等生产全部 ACK                           【慢】实发至 ACK 217
     │    → Kafka 来源回读与证明                  ACK 后 73
     │    → Python 模型排队                       99
     │    → 推断 33 → 结果返回 25
     └─ Flink Source → 特征计算 → 快速副本       【慢】实发至副本 294
                                                      算子计算约 0.03
  → 来源 / 模型 / 快速副本齐套并双路核验
  → 等写者 62 → SQLite FULL + Journal + Outbox 22
  → PREVIEW / COMMITTED WebSocket 实收           FULL 至 COMMITTED 36
  → 两路通知核对、按序释放额度
     【超 100 ms】实发至 COMMITTED 410，最慢路 425
     【超 256 ms】该轮前 128 条实发至额度释放 525，最慢路 553

独立旁路：Flink 原事务副本实收约 5 s（受周期 Checkpoint 影响）
日终封口：快速标记 → 最终 Checkpoint 与事务标记 → 位点 / Savepoint
        → 独立审计 → 单次 WAL 复核 → FINAL（该轮最慢约 6.64 s）
```

## 与赛事性能指标对照

赛事附件 PDF 第 8、9 页列出以下阈值。附件未指定延迟分位、吞吐计数终点、持续时间或冷启动纳入方式。项目使用 p95 及逐条业务 COMMITTED 实收作为严格在线对照，另保留计划时钟和 FINAL 的独立时钟。

| 赛题阈值 | 项目现有证据 | 缺口 |
| --- | --- | --- |
| 端到端 <100 ms | 本轮就绪后发两轮全程 p95 267.91～278.23 ms，稳态 125.83～238.83 ms。 | 全程超 167.91～178.23 ms。首十秒和最慢路也超过阈值。 |
| 吞吐 >100,000 条/s | 完整路径本轮为 4,000 条/s 档，等待就绪两轮首 60 秒实收约 3,998 条 COMMITTED/s，四轮均完整核对。旧四核 L0 可重复完成 10,000 档，15,000 档计划口径有波动，25,000 档均欠发。历史纯 Nginx WebSocket 接入约 103,997 条/s。 | 完整路径与门槛相差约 96,000 条/s，延迟门槛也未通过。纯接入、L0 与完整结果是不同统计终点。 [接入证据](p4-high-throughput.md) |
| 特征计算 <50 ms | 本轮 Flink 增量算子全程约 0.02 ms；历史单日全特征 p95 36.235 ms。 | 已测计算范围低于阈值。待明确是否从输入算到特征可见，ready2 首十秒的快速副本实收已达 294 ms。 [全特征计算](v0.6.7-performance-baseline-comparison.md) |
| 状态识别 <1 s | 本轮模型推断全程 p95 15.68～20.51 ms。历史单日非重训/重训 p95 1.347/77.150 ms，重训仅 3 个样本。 | 已测计算范围低于阈值。完整冷启动、重训分布及状态可见仍单独验证。 [状态识别专项](v0.6.7-performance-baseline-comparison.md) |
| Redis 热特征 <10 ms | 历史单 Redis 热命中 p95 0.795 ms。 | 当前完整分布式和真实业务负载待复测。 [Redis 专项](v0.6.9-redis-feature-performance.md) |
| API 响应 <50 ms | 101 用户混合读写 p95 为 830.53～866.28 ms，1,212 请求成功。 | 约为 50 ms 的 16.6～17.3 倍。工作区 PUT 的 UPSERT 段最慢，经真实 Nginx 和完整依赖仍需复验。 [API 专项](p4-api-isolated.md#v0717-并发事务复测) |
| WebSocket 推送 <100 ms | 101 用户单机专项推送 p95 22.59 ms。 | 已测推送范围低于阈值。多实例、真实入口和慢网络待复测。 [WebSocket 专项](v0.5.1-websocket-users.md) |
| 页面加载 <2 s | 历史本机冷/热 p95 0.957/0.896 s，模拟 Slow 4G 约 25.76 s。 | 本机范围低于阈值，模拟弱网超过阈值约 23.76 s。 [页面复验](releases/v0.6.12.md) |
| 并发用户 >100 | 101 独立用户能连接，混合读写请求核对完整。 | 已测用户数超过阈值，混合负载的 API 延迟仍超标。 [并发实测](p4-api-isolated.md) |

## 回归结果

后端 1,872 项通过、1 项跳过，分支覆盖率 82.01%。Java 40 项、前端 105 项、生产构建、Chrome E2E、两套默认 Compose 配置、独立前后端镜像和八处版本声明均通过。Windows 默认临时目录导致前端单测和 E2E 首次失败，使用隔离可写目录重跑通过。E2E 使用本机独立端口 15274 和 18229。`npm audit --audit-level=high` 通过阈值，报告中保留 7 项中危依赖记录。本阶段本地回归，远端 CI 留待发布验收。

## 复现

先核对磁盘空间，再使用 [v0.7.22 的隔离栈](releases/v0.7.22.md#运行与回退) 和唯一 driver。构建本分支 JAR、后端和隔离 JobManager 镜像。

```powershell
Get-PSDrive C,D
mvn -B -ntp -f flink/pom.xml package
docker build -f server/Dockerfile -t marketlens-p4-driver:first-checkpoint .
docker build -f deploy/p4-first-checkpoint/Dockerfile -t marketlens-flink:first-checkpoint .
```

在既有四个 P4 Compose 文件后附加 `deploy/p4-first-checkpoint/compose.yaml`。设置 `RT_FLINK_IMAGE=apache/flink:2.2.1-scala_2.12-java17`、`P4_FIRST_CHECKPOINT_IMAGE=marketlens-flink:first-checkpoint`、`PREVIEW_DRIVER_IMAGE=marketlens-p4-driver:first-checkpoint` 和本次打包的 `PREVIEW_JAR`。启动前在新 Checkpoint 卷初始化 `/opt/flink/checkpoints/p4-deployment` 和子目录 `released`，均使用 1777 权限。驱动沿用原八路参数，分别添加 `--checkpoint-startup ready` 或 `--checkpoint-startup early`。保留 `once`、`prefix`、主动封口、`--source-commit wake`、Savepoint、七分区最终位点、独立审计和 FINAL 证明。

有意延迟注册第二个 TaskManager 的来流实验先启动一个八槽 TaskManager，保存八路首个 `ML_FIRST_INGRESS` 后再扩为两个。在等待就绪模式下从一开始启用两个 TaskManager。隔离栈与本地复验脚本、逐轮原始日志、时间线及清单位于 `D:/MarketLens-P4/rt37-first-checkpoint-b140f0e`。
